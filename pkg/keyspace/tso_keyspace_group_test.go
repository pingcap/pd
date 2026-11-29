// Copyright 2023 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package keyspace

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/mock/mockid"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
)

var errSaveKeyspaceGroup = errors.New("save keyspace group error")

type errorKeyspaceGroupStorage struct {
	*endpoint.StorageEndpoint
	failOnSaveID uint32
}

type countingKeyspaceGroupStorage struct {
	*endpoint.StorageEndpoint
	loadCount      int
	saveGroupCount int
	loadGroupErr   error
	runInTxnCount  atomic.Int32
}

type ambiguousCommitKeyspaceGroupStorage struct {
	*endpoint.StorageEndpoint
	failNextRun     atomic.Bool
	failNextRefresh atomic.Bool
}

type observingKeyspaceGroupStorage struct {
	*endpoint.StorageEndpoint
	results chan error
}

func (s *observingKeyspaceGroupStorage) RunInTxn(ctx context.Context, f func(kv.Txn) error) error {
	return s.RunInTxnWithConditions(ctx, nil, f)
}

func (s *observingKeyspaceGroupStorage) RunInTxnWithConditions(ctx context.Context, conditions []clientv3.Cmp, f func(kv.Txn) error) error {
	err := s.StorageEndpoint.RunInTxnWithConditions(ctx, conditions, f)
	select {
	case s.results <- err:
	default:
	}
	return err
}

func (s *countingKeyspaceGroupStorage) LoadKeyspaceGroup(txn kv.Txn, id uint32) (*endpoint.KeyspaceGroup, error) {
	s.loadCount++
	if s.loadGroupErr != nil {
		return nil, s.loadGroupErr
	}
	return s.StorageEndpoint.LoadKeyspaceGroup(txn, id)
}

func (s *countingKeyspaceGroupStorage) SaveKeyspaceGroup(txn kv.Txn, kg *endpoint.KeyspaceGroup) error {
	s.saveGroupCount++
	return s.StorageEndpoint.SaveKeyspaceGroup(txn, kg)
}

func (s *countingKeyspaceGroupStorage) RunInTxn(ctx context.Context, f func(txn kv.Txn) error) error {
	s.runInTxnCount.Add(1)
	return s.StorageEndpoint.RunInTxn(ctx, f)
}

func (s *ambiguousCommitKeyspaceGroupStorage) RunInTxn(ctx context.Context, f func(txn kv.Txn) error) error {
	if s.failNextRun.CompareAndSwap(true, false) {
		if err := s.StorageEndpoint.RunInTxn(ctx, f); err != nil {
			return err
		}
		return context.DeadlineExceeded
	}
	if s.failNextRefresh.CompareAndSwap(true, false) {
		return context.DeadlineExceeded
	}
	return s.StorageEndpoint.RunInTxn(ctx, f)
}

func (s *errorKeyspaceGroupStorage) SaveKeyspaceGroup(txn kv.Txn, kg *endpoint.KeyspaceGroup) error {
	if s.failOnSaveID != 0 && kg.ID == s.failOnSaveID {
		return errSaveKeyspaceGroup
	}
	return s.StorageEndpoint.SaveKeyspaceGroup(txn, kg)
}

func getKeyspaceGroupReconcileEntry(
	state *keyspaceGroupReconcileState,
	groupID uint32,
) (keyspaceGroupReconcileEntry, bool) {
	state.RLock()
	defer state.RUnlock()
	entry, ok := state.groups[groupID]
	return entry, ok
}

func TestGroupsNeedingAllocationReturnsSortedIDs(t *testing.T) {
	state := newKeyspaceGroupReconcileState(func() {})
	state.apply(map[uint32]*keyspaceGroupReconcileEntry{
		3: {id: 3},
		1: {id: 1},
		2: {id: 2},
	})
	require.Equal(t, []uint32{1, 2, 3}, state.groupsNeedingAllocation(nil))
}

func BenchmarkKeyspaceGroupReconcileHealthyPath(b *testing.B) {
	const keyspaceCount = 1_000_000

	group := &endpoint.KeyspaceGroup{
		ID:       1,
		UserKind: endpoint.Standard.String(),
		Members: []endpoint.KeyspaceGroupMember{
			{Address: "http://tso-1"},
			{Address: "http://tso-2"},
		},
		Keyspaces: make([]uint32, keyspaceCount),
	}
	for i := range group.Keyspaces {
		group.Keyspaces[i] = uint32(i)
	}
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	require.NoError(b, store.RunInTxn(b.Context(), func(txn kv.Txn) error {
		return store.SaveKeyspaceGroup(txn, group)
	}))

	state := newKeyspaceGroupReconcileState(func() {})
	state.apply(map[uint32]*keyspaceGroupReconcileEntry{
		group.ID: {id: group.ID, members: group.Members},
	})
	manager := NewKeyspaceGroupManager(b.Context(), store, nil)
	defer manager.Close()
	manager.nodesBalancer.Put("http://tso-1")
	manager.nodesBalancer.Put("http://tso-2")

	b.Run("legacy-full-storage-load", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			groups, err := store.LoadKeyspaceGroups(constant.DefaultKeyspaceGroupID, 0)
			if err != nil || len(groups) != 1 {
				b.Fatalf("unexpected load result: groups=%d, err=%v", len(groups), err)
			}
		}
	})
	b.Run("indexed-healthy-selection", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			tsoNodes := uniqueTSONodes(manager.nodesBalancer.GetAll())
			if groupIDs := state.groupsNeedingAllocation(tsoNodes); len(groupIDs) != 0 {
				b.Fatalf("healthy group needs allocation: %v", groupIDs)
			}
		}
	})
}

func BenchmarkKeyspaceGroupReconcileSelection4096(b *testing.B) {
	manager := NewKeyspaceGroupManager(
		b.Context(), endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil), nil,
	)
	defer manager.Close()
	manager.nodesBalancer.Put("http://tso-1")
	manager.nodesBalancer.Put("http://tso-2")

	members := []endpoint.KeyspaceGroupMember{
		{Address: "http://tso-1"},
		{Address: "http://tso-2"},
	}
	healthyGroups := make(map[uint32]keyspaceGroupReconcileEntry, mcs.MaxKeyspaceGroupCountInUse)
	candidateGroups := make(map[uint32]keyspaceGroupReconcileEntry, mcs.MaxKeyspaceGroupCountInUse)
	for groupID := range mcs.MaxKeyspaceGroupCountInUse {
		healthyGroups[groupID] = keyspaceGroupReconcileEntry{id: groupID, members: members}
		candidateGroups[groupID] = keyspaceGroupReconcileEntry{id: groupID}
	}
	healthyState := newKeyspaceGroupReconcileState(func() {})
	healthyState.replace(healthyGroups)
	candidateState := newKeyspaceGroupReconcileState(func() {})
	candidateState.replace(candidateGroups)

	run := func(b *testing.B, state *keyspaceGroupReconcileState, expected int) {
		b.ReportAllocs()
		for b.Loop() {
			tsoNodes := uniqueTSONodes(manager.nodesBalancer.GetAll())
			groupIDs := state.groupsNeedingAllocation(tsoNodes)
			if len(groupIDs) != expected {
				b.Fatalf("unexpected candidate count: got %d, want %d", len(groupIDs), expected)
			}
		}
	}
	b.Run("all-healthy", func(b *testing.B) {
		run(b, healthyState, 0)
	})
	b.Run("all-candidates", func(b *testing.B) {
		run(b, candidateState, int(mcs.MaxKeyspaceGroupCountInUse))
	})
}

func TestReconcileKeyspaceGroupsUsesIndexAndRevalidates(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	baseStore := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	store := &countingKeyspaceGroupStorage{StorageEndpoint: baseStore}
	manager := NewKeyspaceGroupManager(ctx, store, nil)
	defer manager.Close()
	manager.nodesBalancer.Put("http://tso-1")
	manager.nodesBalancer.Put("http://tso-2")
	tsoNodes := uniqueTSONodes(manager.nodesBalancer.GetAll())
	state := newKeyspaceGroupReconcileState(func() {})
	healthy := keyspaceGroupReconcileEntry{
		id: 1, members: []endpoint.KeyspaceGroupMember{{Address: "http://tso-1"}, {Address: "http://tso-2"}},
	}
	state.apply(map[uint32]*keyspaceGroupReconcileEntry{healthy.id: &healthy})
	manager.reconcileKeyspaceGroupIDs(ctx, state.groupsNeedingAllocation(tsoNodes))
	re.Zero(store.loadCount)

	storedGroup := &endpoint.KeyspaceGroup{
		ID:       2,
		UserKind: endpoint.Standard.String(),
		Members:  []endpoint.KeyspaceGroupMember{{Address: "http://tso-1"}, {Address: "http://tso-2"}},
	}
	re.NoError(baseStore.RunInTxn(ctx, func(txn kv.Txn) error {
		return baseStore.SaveKeyspaceGroup(txn, storedGroup)
	}))

	stale := keyspaceGroupReconcileEntry{
		id: storedGroup.ID, members: []endpoint.KeyspaceGroupMember{{Address: "http://tso-1"}},
	}
	state.apply(map[uint32]*keyspaceGroupReconcileEntry{stale.id: &stale})
	manager.reconcileKeyspaceGroupIDs(ctx, state.groupsNeedingAllocation(tsoNodes))
	re.Equal(1, store.loadCount)
	re.Zero(store.saveGroupCount)
	re.Equal(storedGroup.Members, manager.groups[endpoint.Standard].Get(storedGroup.ID).Members)
}

func TestReconcileKeyspaceGroupsScopesErrors(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	re.True(shouldAbortKeyspaceGroupReconcile(fmt.Errorf("wrapped: %w", rpctypes.ErrNoLeader)))
	re.True(shouldAbortKeyspaceGroupReconcile(fmt.Errorf("wrapped: %w", rpctypes.ErrNoSpace)))
	re.False(shouldAbortKeyspaceGroupReconcile(fmt.Errorf("wrapped: %w", rpctypes.ErrRequestTooLarge)))

	store := &countingKeyspaceGroupStorage{
		StorageEndpoint: endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil),
		loadGroupErr:    errs.ErrEtcdKVGet.Wrap(errors.New("load keyspace group error")).GenWithStackByCause(),
	}
	manager := NewKeyspaceGroupManager(ctx, store, nil)
	defer manager.Close()
	manager.nodesBalancer.Put("http://tso-1")
	manager.nodesBalancer.Put("http://tso-2")
	groupIDs := []uint32{1, 2}
	manager.reconcileKeyspaceGroupIDs(ctx, groupIDs)
	re.Equal(1, store.loadCount)

	store.loadCount = 0
	store.loadGroupErr = errors.New("group error")
	manager.reconcileKeyspaceGroupIDs(ctx, groupIDs)
	re.Equal(2, store.loadCount)
}

func TestAutoSplitPatrolReconcilesLoadedGroups(t *testing.T) {
	re := require.New(t)
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	group := &endpoint.KeyspaceGroup{
		ID:        1,
		UserKind:  endpoint.Standard.String(),
		Members:   []endpoint.KeyspaceGroupMember{{Address: "http://tso-1"}},
		Keyspaces: []uint32{42},
	}
	re.NoError(store.RunInTxn(t.Context(), func(txn kv.Txn) error {
		return store.SaveKeyspaceGroup(txn, group)
	}))

	manager := NewKeyspaceGroupManager(t.Context(), store, nil)
	defer manager.Close()
	manager.nodesBalancer.Put("http://tso-1")
	manager.nodesBalancer.Put("https://tso-1")
	re.Equal(1, manager.GetNodesCount())
	_, err := manager.AllocNodesForKeyspaceGroup(
		group.ID, map[string]struct{}{"http://tso-1": {}}, mcs.DefaultKeyspaceGroupReplicaCount)
	re.ErrorIs(err, errs.ErrNoAvailableNode)

	manager.nodesBalancer.Put("http://tso-2")
	re.Equal(2, manager.GetNodesCount())
	manager.doPatrolKeyspaceGroupSizeForAutoSplit(t.Context())

	got := manager.groups[endpoint.Standard].Get(group.ID)
	re.Len(got.Members, mcs.DefaultKeyspaceGroupReplicaCount)
	re.NotEqual(typeutil.TrimScheme(got.Members[0].Address), typeutil.TrimScheme(got.Members[1].Address))
}

func TestKeyspaceGroupReconcileWatcherTracksExternalChanges(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	store := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil)
	initialGroup := &endpoint.KeyspaceGroup{
		ID:        1,
		UserKind:  endpoint.Standard.String(),
		Members:   []endpoint.KeyspaceGroupMember{{Address: "http://initial-tso"}},
		Keyspaces: []uint32{41},
	}
	re.NoError(store.RunInTxn(t.Context(), func(txn kv.Txn) error {
		return store.SaveKeyspaceGroup(txn, initialGroup)
	}))
	manager := NewKeyspaceGroupManager(t.Context(), store, client)
	defer manager.Close()
	re.NoError(manager.Bootstrap(t.Context()))
	manager.RLock()
	state := manager.reconcileState
	manager.RUnlock()
	re.NotNil(state)
	findEntry := func(groupID uint32) (keyspaceGroupReconcileEntry, bool) {
		return getKeyspaceGroupReconcileEntry(state, groupID)
	}
	entry, ok := findEntry(initialGroup.ID)
	re.True(ok)
	re.Equal(initialGroup.Members, entry.members)
	manager.RLock()
	re.Equal(initialGroup, manager.groups[endpoint.Standard].Get(initialGroup.ID))
	manager.RUnlock()

	group := &endpoint.KeyspaceGroup{
		ID:        2,
		UserKind:  endpoint.Standard.String(),
		Members:   []endpoint.KeyspaceGroupMember{{Address: "http://tso-1"}},
		Keyspaces: []uint32{42},
	}
	re.NoError(store.RunInTxn(t.Context(), func(txn kv.Txn) error {
		return store.SaveKeyspaceGroup(txn, group)
	}))
	re.Eventually(func() bool {
		entry, ok := findEntry(group.ID)
		return ok && len(entry.members) == 1 && entry.members[0].Address == "http://tso-1"
	}, 5*time.Second, 10*time.Millisecond)
	manager.RLock()
	re.Nil(manager.groups[endpoint.Standard].Get(group.ID))
	manager.RUnlock()

	group.UserKind = endpoint.Enterprise.String()
	group.SplitState = &endpoint.SplitState{SplitSource: group.ID}
	group.Members = []endpoint.KeyspaceGroupMember{{Address: "http://tso-2"}}
	group.Keyspaces = []uint32{42, 43}
	re.NoError(store.RunInTxn(t.Context(), func(txn kv.Txn) error {
		return store.SaveKeyspaceGroup(txn, group)
	}))
	re.Eventually(func() bool {
		entry, ok := findEntry(group.ID)
		return ok && entry.transitioning &&
			len(entry.members) == 1 && entry.members[0].Address == "http://tso-2"
	}, 5*time.Second, 10*time.Millisecond)

	re.NoError(store.RunInTxn(t.Context(), func(txn kv.Txn) error {
		return store.DeleteKeyspaceGroup(txn, group.ID)
	}))
	re.Eventually(func() bool {
		_, ok := findEntry(group.ID)
		return !ok
	}, 5*time.Second, 10*time.Millisecond)
}

func TestDeleteDefaultKeyspaceGroupIsRejected(t *testing.T) {
	re := require.New(t)
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	manager := NewKeyspaceGroupManager(t.Context(), store, nil)
	defer manager.Close()
	re.NoError(manager.Bootstrap(t.Context()))

	group, err := manager.DeleteKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.Nil(group)
	re.ErrorIs(err, errs.ErrModifyDefaultKeyspaceGroup)

	err = store.RunInTxn(t.Context(), func(txn kv.Txn) error {
		return store.DeleteKeyspaceGroup(txn, constant.DefaultKeyspaceGroupID)
	})
	re.ErrorIs(err, errs.ErrModifyDefaultKeyspaceGroup)
	group, err = manager.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(group)
}

func TestKeyspaceGroupReconcileStateIsTermLocal(t *testing.T) {
	re := require.New(t)
	manager := NewKeyspaceGroupManager(t.Context(), endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil), nil)
	defer manager.Close()

	previousCtx, previousState := manager.beginKeyspaceGroupReconcileTerm(t.Context())
	_, currentState := manager.beginKeyspaceGroupReconcileTerm(t.Context())
	select {
	case <-previousCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("previous reconciliation term was not canceled")
	}

	entry := keyspaceGroupReconcileEntry{
		id: 1, members: []endpoint.KeyspaceGroupMember{{Address: "http://tso-1"}},
	}
	previousState.apply(map[uint32]*keyspaceGroupReconcileEntry{entry.id: &entry})
	_, ok := getKeyspaceGroupReconcileEntry(currentState, entry.id)
	re.False(ok)

	currentState.apply(map[uint32]*keyspaceGroupReconcileEntry{entry.id: &entry})
	got, ok := getKeyspaceGroupReconcileEntry(currentState, entry.id)
	re.True(ok)
	re.Equal(entry, got)
}

func TestDecodeKeyspaceGroupReconcileEntry(t *testing.T) {
	re := require.New(t)
	entry, err := decodeKeyspaceGroupReconcileEntry([]byte(
		`{"id":7,"members":[{"address":"http://tso-1","priority":1}],"keyspaces":[1,2,3]}`,
	))
	re.NoError(err)
	re.Equal(uint32(7), entry.id)
	re.Equal([]endpoint.KeyspaceGroupMember{{Address: "http://tso-1", Priority: 1}}, entry.members)
	re.False(entry.transitioning)
}

func TestKeyspaceGroupOverwriteDoesNotRecreateDeletedGroup(t *testing.T) {
	re := require.New(t)
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	manager := NewKeyspaceGroupManager(t.Context(), store, nil)
	defer manager.Close()
	group := &endpoint.KeyspaceGroup{
		ID:        1,
		UserKind:  endpoint.Standard.String(),
		Keyspaces: []uint32{42},
	}
	manager.groups[endpoint.Standard].Put(group)

	err := manager.UpdateKeyspaceForGroup(endpoint.Standard, "1", 43, opAdd)
	re.ErrorContains(err, errs.ErrKeyspaceGroupNotExists.FastGenByArgs(group.ID).Error())
	stored, err := manager.GetKeyspaceGroupByID(group.ID)
	re.NoError(err)
	re.Nil(stored)
}

func TestKeyspaceGroupUpdatesRebaseOnStorage(t *testing.T) {
	t.Run("update one group", func(t *testing.T) {
		re := require.New(t)
		store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
		manager := NewKeyspaceGroupManager(t.Context(), store, nil)
		defer manager.Close()

		storedGroup := &endpoint.KeyspaceGroup{
			ID:        1,
			UserKind:  endpoint.Standard.String(),
			Members:   []endpoint.KeyspaceGroupMember{{Address: "http://latest-tso", Priority: 1}},
			Keyspaces: []uint32{42, 43},
		}
		re.NoError(store.RunInTxn(t.Context(), func(txn kv.Txn) error {
			return store.SaveKeyspaceGroup(txn, storedGroup)
		}))
		manager.groups[endpoint.Standard].Put(&endpoint.KeyspaceGroup{
			ID:        storedGroup.ID,
			UserKind:  storedGroup.UserKind,
			Keyspaces: []uint32{42},
		})

		re.NoError(manager.UpdateKeyspaceForGroup(endpoint.Standard, "1", 44, opAdd))
		got, err := manager.GetKeyspaceGroupByID(storedGroup.ID)
		re.NoError(err)
		re.Equal([]uint32{42, 43, 44}, got.Keyspaces)
		re.Equal(storedGroup.Members, got.Members)
		re.Equal(got, manager.groups[endpoint.Standard].Get(storedGroup.ID))
	})

	t.Run("move between groups", func(t *testing.T) {
		re := require.New(t)
		store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
		manager := NewKeyspaceGroupManager(t.Context(), store, nil)
		defer manager.Close()

		oldGroup := &endpoint.KeyspaceGroup{
			ID:        1,
			UserKind:  endpoint.Standard.String(),
			Members:   []endpoint.KeyspaceGroupMember{{Address: "http://old-tso", Priority: 1}},
			Keyspaces: []uint32{42, 43},
		}
		newGroup := &endpoint.KeyspaceGroup{
			ID:        2,
			UserKind:  endpoint.Standard.String(),
			Members:   []endpoint.KeyspaceGroupMember{{Address: "http://new-tso", Priority: 2}},
			Keyspaces: []uint32{44, 45},
		}
		re.NoError(store.RunInTxn(t.Context(), func(txn kv.Txn) error {
			if err := store.SaveKeyspaceGroup(txn, oldGroup); err != nil {
				return err
			}
			return store.SaveKeyspaceGroup(txn, newGroup)
		}))
		manager.groups[endpoint.Standard].Put(&endpoint.KeyspaceGroup{
			ID: oldGroup.ID, UserKind: oldGroup.UserKind, Keyspaces: []uint32{42},
		})
		manager.groups[endpoint.Standard].Put(&endpoint.KeyspaceGroup{
			ID: newGroup.ID, UserKind: newGroup.UserKind, Keyspaces: []uint32{44},
		})

		re.NoError(manager.UpdateKeyspaceGroup("1", "2", endpoint.Standard, endpoint.Standard, 42))
		gotOld, err := manager.GetKeyspaceGroupByID(oldGroup.ID)
		re.NoError(err)
		gotNew, err := manager.GetKeyspaceGroupByID(newGroup.ID)
		re.NoError(err)
		re.Equal([]uint32{43}, gotOld.Keyspaces)
		re.Equal([]uint32{42, 44, 45}, gotNew.Keyspaces)
		re.Equal(oldGroup.Members, gotOld.Members)
		re.Equal(newGroup.Members, gotNew.Members)
		re.Equal(gotOld, manager.groups[endpoint.Standard].Get(oldGroup.ID))
		re.Equal(gotNew, manager.groups[endpoint.Standard].Get(newGroup.ID))
	})
}

type keyspaceGroupTestSuite struct {
	suite.Suite
	ctx    context.Context
	cancel context.CancelFunc
	kgm    *GroupManager
	kg     *Manager
}

func TestKeyspaceGroupTestSuite(t *testing.T) {
	suite.Run(t, new(keyspaceGroupTestSuite))
}

func (suite *keyspaceGroupTestSuite) SetupTest() {
	re := suite.Require()
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	suite.kgm = NewKeyspaceGroupManager(suite.ctx, store, nil)
	idAllocator := mockid.NewIDAllocator()
	cluster := mockcluster.NewCluster(suite.ctx, mockconfig.NewTestOptions())
	suite.kg = NewKeyspaceManager(suite.ctx, store, cluster, idAllocator, &mockConfig{}, suite.kgm, nil)
	re.NoError(suite.kgm.Bootstrap(suite.ctx))
}

func (suite *keyspaceGroupTestSuite) TearDownTest() {
	suite.cancel()
}

func (suite *keyspaceGroupTestSuite) createArchivedKeyspaces(count int) []uint32 {
	re := suite.Require()
	keyspaceIDs := make([]uint32, 0, count)
	for i := range count {
		meta, err := suite.kg.CreateKeyspace(&CreateKeyspaceRequest{
			Name:       fmt.Sprintf("remove-batch-%d", i),
			Config:     map[string]string{},
			CreateTime: time.Now().Unix(),
		})
		re.NoError(err)
		_, err = suite.kg.UpdateKeyspaceStateByID(meta.GetId(), keyspacepb.KeyspaceState_DISABLED, time.Now().Unix())
		re.NoError(err)
		_, err = suite.kg.UpdateKeyspaceStateByID(meta.GetId(), keyspacepb.KeyspaceState_ARCHIVED, time.Now().Unix())
		re.NoError(err)
		keyspaceIDs = append(keyspaceIDs, meta.GetId())
	}
	return keyspaceIDs
}

func TestBootstrapKeyspaceGroupIsFencedByLeadershipTerm(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	store := storage.NewCoreStorage(storage.NewStorageWithEtcdBackend(client), nil)
	manager := NewKeyspaceGroupManager(ctx, store, nil)
	defer manager.Close()
	leadership := election.NewLeadership(client, "/test/keyspace-bootstrap-leader", "bootstrap test", "bootstrap test")
	re.NoError(leadership.Campaign(60, "same-leader"))
	defer leadership.Reset()
	oldTerm, ok := leadership.CaptureTerm()
	re.True(ok)
	leadership.Reset()
	re.NoError(leadership.Campaign(60, "same-leader"))
	term, ok := leadership.CaptureTerm()
	re.True(ok)
	re.Equal(oldTerm.LeaderValue(), term.LeaderValue())
	re.NotEqual(oldTerm.LeaseID(), term.LeaseID())
	re.ErrorIs(manager.BootstrapWithLeadership(ctx, oldTerm), errs.ErrEtcdTxnConflict)
	groups, err := store.LoadKeyspaceGroups(constant.DefaultKeyspaceGroupID, 0)
	re.NoError(err)
	re.Empty(groups)
	re.NoError(manager.BootstrapWithLeadership(ctx, term))
	re.NoError(manager.BootstrapWithLeadership(ctx, term))
	group, err := manager.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.Equal([]uint32{GetBootstrapKeyspaceID()}, group.Keyspaces)
}

func TestBootstrapKeyspaceGroupWorkerIsFencedByLeadershipTerm(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(fmt.Sprintf("existing=%t", existing), func(t *testing.T) {
			re := require.New(t)
			_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
			defer clean()
			store := &observingKeyspaceGroupStorage{
				StorageEndpoint: endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil),
				results:         make(chan error, 10),
			}
			manager := NewKeyspaceGroupManager(t.Context(), store, client)
			defer manager.Close()
			leadership := election.NewLeadership(client, "/test/keyspace-worker-leader", "worker test", "worker test")
			re.NoError(leadership.Campaign(60, "same-leader"))
			defer leadership.Reset()
			term, ok := leadership.CaptureTerm()
			re.True(ok)
			if existing {
				re.NoError(manager.saveKeyspaceGroups([]*endpoint.KeyspaceGroup{{
					ID: constant.DefaultKeyspaceGroupID, UserKind: endpoint.Basic.String(), Keyspaces: []uint32{GetBootstrapKeyspaceID()},
				}}))
			}
			re.NoError(manager.BootstrapWithLeadership(t.Context(), term))
			for len(store.results) > 0 {
				<-store.results
			}
			// Replace the lease at the actual worker's commit boundary without
			// canceling its context. Only a commit-time term fence can reject it.
			const hook = "github.com/tikv/pd/pkg/storage/kv/beforeTxnCommit"
			var replaced sync.Once
			re.NoError(failpoint.EnableCall(hook, func(ops []clientv3.Op) {
				for _, op := range ops {
					if op.IsPut() && string(op.KeyBytes()) == keypath.KeyspaceGroupIDPath(constant.DefaultKeyspaceGroupID) {
						replaced.Do(func() {
							leadership.Reset()
							re.NoError(leadership.Campaign(60, "same-leader"))
						})
					}
				}
			}))
			defer func() { re.NoError(failpoint.Disable(hook)) }()
			manager.nodesBalancer.Put("http://tso-1")
			select {
			case err := <-store.results:
				re.ErrorIs(err, errs.ErrEtcdTxnConflict)
			case <-time.After(10 * time.Second):
				t.Fatal("keyspace group allocation did not attempt a transaction")
			}
			groups, err := store.LoadKeyspaceGroups(constant.DefaultKeyspaceGroupID, 0)
			re.NoError(err)
			re.Len(groups, 1)
			re.Empty(groups[0].Members)
			currentTerm, ok := leadership.CaptureTerm()
			re.True(ok)
			re.NotEqual(term.LeaseID(), currentTerm.LeaseID())
			re.NoError(manager.BootstrapWithLeadership(t.Context(), currentTerm))
			testutil.Eventually(re, func() bool {
				groups, err := store.LoadKeyspaceGroups(constant.DefaultKeyspaceGroupID, 0)
				re.NoError(err)
				return len(groups) == 1 && len(groups[0].Members) == 1
			})
		})
	}
}

func TestKeyspaceGroupAutoSplitIsFencedByLeadershipTerm(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	store := storage.NewStorageWithEtcdBackend(client)
	manager := NewKeyspaceGroupManager(t.Context(), store, nil)
	defer manager.Close()
	leadership := election.NewLeadership(client, "/test/keyspace-split-leader", "split test", "split test")
	re.NoError(leadership.Campaign(60, "same-leader"))
	defer leadership.Reset()
	term, ok := leadership.CaptureTerm()
	re.True(ok)
	group := &endpoint.KeyspaceGroup{
		ID: constant.DefaultKeyspaceGroupID, UserKind: endpoint.Basic.String(),
		Keyspaces: buildSequentialKeyspaces(0, defaultKeyspaceCountSplitThreshold+1),
		Members:   testKeyspaceGroupMembers(),
	}
	re.NoError(manager.saveKeyspaceGroups([]*endpoint.KeyspaceGroup{group}))
	re.NoError(manager.BootstrapWithLeadership(t.Context(), term))
	const hook = "github.com/tikv/pd/pkg/storage/kv/beforeTxnCommit"
	var replaced sync.Once
	re.NoError(failpoint.EnableCall(hook, func(ops []clientv3.Op) {
		for _, op := range ops {
			if op.IsPut() && string(op.KeyBytes()) == keypath.KeyspaceGroupIDPath(1) {
				replaced.Do(func() {
					leadership.Reset()
					re.NoError(leadership.Campaign(60, "same-leader"))
				})
			}
		}
	}))
	defer func() { re.NoError(failpoint.Disable(hook)) }()
	manager.doPatrolKeyspaceGroupSizeForAutoSplit(t.Context(), term.Comparisons()...)
	currentTerm, ok := leadership.CaptureTerm()
	re.True(ok)
	re.NotEqual(term.LeaseID(), currentTerm.LeaseID(), "auto-split did not reach its commit boundary")
	groups, err := store.LoadKeyspaceGroups(constant.DefaultKeyspaceGroupID, 0)
	re.NoError(err)
	re.Equal([]*endpoint.KeyspaceGroup{group}, groups)
	manager.doPatrolKeyspaceGroupSizeForAutoSplit(t.Context(), currentTerm.Comparisons()...)
	groups, err = store.LoadKeyspaceGroups(constant.DefaultKeyspaceGroupID, 0)
	re.NoError(err)
	re.Len(groups, 2)
	re.True(groups[1].IsSplitTarget())
}

func TestRemoveKeyspacesFromGroupIsFencedByLeadershipTerm(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()

	store := storage.NewCoreStorage(storage.NewStorageWithEtcdBackend(client), nil)
	groupManager := NewKeyspaceGroupManager(ctx, store, nil)
	defer groupManager.Close()
	cluster := mockcluster.NewCluster(ctx, mockconfig.NewTestOptions())
	keyspaceManager := NewKeyspaceManager(
		ctx, store, cluster, mockid.NewIDAllocator(), &mockConfig{}, groupManager, nil)
	re.NoError(groupManager.Bootstrap(ctx))

	leadership := election.NewLeadership(
		client, "/test/keyspace-removal-leader", "keyspace removal test", "keyspace removal test")
	re.NoError(leadership.Campaign(60, "same-leader"))
	defer leadership.Reset()

	keyspaceIDs := make([]uint32, 0, maxKeyspaceRemovalBatchSize+1)
	for i := range maxKeyspaceRemovalBatchSize + 1 {
		meta, err := keyspaceManager.CreateKeyspace(&CreateKeyspaceRequest{
			Name:       fmt.Sprintf("term-fence-%d", i),
			Config:     map[string]string{},
			CreateTime: time.Now().Unix(),
		})
		re.NoError(err)
		_, err = keyspaceManager.UpdateKeyspaceStateByID(
			meta.GetId(), keyspacepb.KeyspaceState_DISABLED, time.Now().Unix())
		re.NoError(err)
		_, err = keyspaceManager.UpdateKeyspaceStateByID(
			meta.GetId(), keyspacepb.KeyspaceState_ARCHIVED, time.Now().Unix())
		re.NoError(err)
		keyspaceIDs = append(keyspaceIDs, meta.GetId())
	}

	batchBoundaryCh := make(chan struct{}, 1)
	continueCh := make(chan struct{})
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/keyspace/afterRemoveKeyspacesFromGroupBatch", func() {
		batchBoundaryCh <- struct{}{}
		select {
		case <-continueCh:
		case <-ctx.Done():
		}
	}))
	defer func() {
		cancel()
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/afterRemoveKeyspacesFromGroupBatch"))
	}()

	resultCh := make(chan error, 1)
	go func() {
		_, err := groupManager.RemoveKeyspacesFromGroup(
			ctx, constant.DefaultKeyspaceGroupID, keyspaceManager, leadership, keyspaceIDs)
		resultCh <- err
	}()
	select {
	case <-batchBoundaryCh:
	case <-time.After(5 * time.Second):
		re.FailNow("timed out waiting for a keyspace removal batch boundary")
	}

	oldTerm, ok := leadership.CaptureTerm()
	re.True(ok)
	leadership.Reset()
	re.NoError(leadership.Campaign(60, "same-leader"))
	newTerm, ok := leadership.CaptureTerm()
	re.True(ok)
	re.Equal(oldTerm.LeaderValue(), newTerm.LeaderValue())
	re.NotEqual(oldTerm.LeaseID(), newTerm.LeaseID())
	close(continueCh)

	select {
	case err := <-resultCh:
		re.ErrorIs(err, errs.ErrEtcdTxnConflict)
	case <-time.After(5 * time.Second):
		re.FailNow("timed out waiting for keyspace removal to stop")
	}

	group, err := groupManager.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	removed := 0
	for _, keyspaceID := range keyspaceIDs {
		_, err := keyspaceManager.LoadKeyspaceByID(keyspaceID)
		if errors.Is(err, errs.ErrKeyspaceNotFound) {
			removed++
			re.NotContains(group.Keyspaces, keyspaceID)
			continue
		}
		re.NoError(err)
		re.Contains(group.Keyspaces, keyspaceID)
	}
	re.Equal(maxKeyspaceRemovalBatchSize, removed)
}

func TestRemoveKeyspacesFromGroupRejectsInvalidExecutionContext(t *testing.T) {
	re := require.New(t)
	groupManager := &GroupManager{}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := groupManager.RemoveKeyspacesFromGroup(canceledCtx, 0, nil, nil, nil)
	re.ErrorIs(err, context.Canceled)

	uninitializedLeadership := election.NewLeadership(nil, "/uninitialized", "test", "test")
	_, err = groupManager.RemoveKeyspacesFromGroup(
		context.Background(), 0, nil, uninitializedLeadership, nil)
	re.ErrorContains(err, errs.NotLeaderErr)
}

func TestRemoveKeyspacesFromGroupStaysWithinEtcdLimits(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, &etcdutil.TestEtcdClusterOptions{
		ServerCfgModifier: func(cfg *embed.Config) {
			cfg.MaxTxnOps = etcdutil.MaxEtcdTxnOps
		},
	})
	defer clean()

	store := storage.NewCoreStorage(storage.NewStorageWithEtcdBackend(client), nil)
	groupManager := NewKeyspaceGroupManager(ctx, store, nil)
	defer groupManager.Close()
	cluster := mockcluster.NewCluster(ctx, mockconfig.NewTestOptions())
	keyspaceManager := NewKeyspaceManager(
		ctx, store, cluster, mockid.NewIDAllocator(), &mockConfig{}, groupManager, nil)
	re.NoError(groupManager.Bootstrap(ctx))

	largeConfigValue := strings.Repeat("x", 32*1024)
	keyspaceIDs := make([]uint32, 0, maxKeyspaceRemovalBatchSize)
	for i := range maxKeyspaceRemovalBatchSize {
		meta, err := keyspaceManager.CreateKeyspace(&CreateKeyspaceRequest{
			Name:       fmt.Sprintf("etcd-limit-%d", i),
			Config:     map[string]string{"large": largeConfigValue},
			CreateTime: time.Now().Unix(),
		})
		re.NoError(err)
		_, err = keyspaceManager.UpdateKeyspaceStateByID(
			meta.GetId(), keyspacepb.KeyspaceState_DISABLED, time.Now().Unix())
		re.NoError(err)
		_, err = keyspaceManager.UpdateKeyspaceStateByID(
			meta.GetId(), keyspacepb.KeyspaceState_ARCHIVED, time.Now().Unix())
		re.NoError(err)
		keyspaceIDs = append(keyspaceIDs, meta.GetId())
	}

	group, err := groupManager.removeKeyspacesFromGroupWithConditions(
		ctx, constant.DefaultKeyspaceGroupID, keyspaceManager, keyspaceIDs, nil)
	re.NoError(err)
	for _, keyspaceID := range keyspaceIDs {
		re.NotContains(group.Keyspaces, keyspaceID)
		_, err := keyspaceManager.LoadKeyspaceByID(keyspaceID)
		re.ErrorIs(err, errs.ErrKeyspaceNotFound)
	}
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroupUsesBoundedTransactions() {
	re := suite.Require()
	keyspaceCount := maxKeyspaceRemovalBatchSize*2 + 1
	keyspaceIDs := suite.createArchivedKeyspaces(keyspaceCount)
	batchBoundaryCh := make(chan struct{}, 2)
	continueCh := make(chan struct{})
	stopCh := make(chan struct{})
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/keyspace/afterRemoveKeyspacesFromGroupBatch", func() {
		batchBoundaryCh <- struct{}{}
		select {
		case <-continueCh:
		case <-stopCh:
		}
	}))
	defer func() {
		close(stopCh)
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/afterRemoveKeyspacesFromGroupBatch"))
	}()

	store, ok := suite.kg.store.(*endpoint.StorageEndpoint)
	re.True(ok)
	countingStore := &countingKeyspaceGroupStorage{StorageEndpoint: store}
	suite.kgm.store = countingStore

	type removalResult struct {
		group *endpoint.KeyspaceGroup
		err   error
	}
	resultCh := make(chan removalResult, 1)
	go func() {
		group, err := suite.kgm.removeKeyspacesFromGroupWithConditions(
			suite.ctx, constant.DefaultKeyspaceGroupID, suite.kg, keyspaceIDs, nil)
		resultCh <- removalResult{group: group, err: err}
	}()

	createdKeyspaceIDs := make([]uint32, 0, 2)
	for i := range 2 {
		select {
		case <-batchBoundaryCh:
		case <-time.After(5 * time.Second):
			re.FailNow("timed out waiting for a keyspace removal batch boundary")
		}

		// The manager lock is released between batches so an unrelated keyspace
		// can be created, while relocation of existing keyspaces remains blocked.
		managerLocked := suite.kgm.TryLock()
		re.True(managerLocked)
		if managerLocked {
			suite.kgm.Unlock()
		}
		membershipMutationLocked := suite.kgm.membershipMutationLock.TryLock()
		re.False(membershipMutationLocked)
		if membershipMutationLocked {
			suite.kgm.membershipMutationLock.Unlock()
		}

		type createResult struct {
			meta *keyspacepb.KeyspaceMeta
			err  error
		}
		createResultCh := make(chan createResult, 1)
		go func() {
			meta, err := suite.kg.CreateKeyspace(&CreateKeyspaceRequest{
				Name:       fmt.Sprintf("concurrent-create-%d", i),
				Config:     map[string]string{},
				CreateTime: time.Now().Unix(),
			})
			createResultCh <- createResult{meta: meta, err: err}
		}()
		select {
		case result := <-createResultCh:
			re.NoError(result.err)
			createdKeyspaceIDs = append(createdKeyspaceIDs, result.meta.GetId())
		case <-time.After(5 * time.Second):
			re.FailNow("creating a keyspace was blocked between removal batches")
		}
		continueCh <- struct{}{}
	}

	result := <-resultCh
	re.NoError(result.err)
	// Three removal transactions run through the group store. The two
	// concurrent creates save the group in their keyspace transactions.
	re.Equal(int32(3), countingStore.runInTxnCount.Load())
	re.Equal(5, countingStore.saveGroupCount)
	for _, keyspaceID := range keyspaceIDs {
		re.NotContains(result.group.Keyspaces, keyspaceID)
		_, err := suite.kg.LoadKeyspaceByID(keyspaceID)
		re.ErrorIs(err, errs.ErrKeyspaceNotFound)
	}
	for _, keyspaceID := range createdKeyspaceIDs {
		re.Contains(result.group.Keyspaces, keyspaceID)
		meta, err := suite.kg.LoadKeyspaceByID(keyspaceID)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_ENABLED, meta.GetState())
	}
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroupRefreshesCachesAfterAmbiguousCommit() {
	re := suite.Require()
	keyspaceIDs := suite.createArchivedKeyspaces(maxKeyspaceRemovalBatchSize + 1)
	for _, keyspaceID := range keyspaceIDs {
		keyspaceName, err := suite.kg.GetKeyspaceNameByID(keyspaceID)
		re.NoError(err)
		re.NotEmpty(keyspaceName)
	}
	re.NoError(suite.kgm.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{{
		ID:        1,
		UserKind:  endpoint.Basic.String(),
		Keyspaces: []uint32{1_000_001, 1_000_002, 1_000_003},
	}}))

	store, ok := suite.kgm.store.(*endpoint.StorageEndpoint)
	re.True(ok)
	ambiguousStore := &ambiguousCommitKeyspaceGroupStorage{StorageEndpoint: store}
	ambiguousStore.failNextRun.Store(true)
	suite.kgm.store = ambiguousStore

	_, err := suite.kgm.removeKeyspacesFromGroupWithConditions(
		suite.ctx, constant.DefaultKeyspaceGroupID, suite.kg, keyspaceIDs, nil)
	re.ErrorIs(err, context.DeadlineExceeded)
	removedIDs := make([]uint32, 0, maxKeyspaceRemovalBatchSize)
	for _, keyspaceID := range keyspaceIDs {
		_, err = suite.kg.LoadKeyspaceByID(keyspaceID)
		if errors.Is(err, errs.ErrKeyspaceNotFound) {
			removedIDs = append(removedIDs, keyspaceID)
			continue
		}
		re.NoError(err)
	}
	re.Len(removedIDs, maxKeyspaceRemovalBatchSize)
	for _, keyspaceID := range removedIDs {
		_, err = suite.kgm.GetGroupByKeyspaceID(keyspaceID)
		re.ErrorIs(err, errs.ErrKeyspaceNotInAnyKeyspaceGroup)
	}
	config, err := suite.kgm.GetKeyspaceConfigByKind(endpoint.Basic)
	re.NoError(err)
	re.Equal("0", config[TSOKeyspaceGroupIDKey])

	// A retry cannot rediscover the already-removed IDs from group membership,
	// so the first ambiguous batch must have invalidated their warmed caches.
	_, err = suite.kgm.removeKeyspacesFromGroupWithConditions(
		suite.ctx, constant.DefaultKeyspaceGroupID, suite.kg, keyspaceIDs, nil)
	re.NoError(err)
	for _, keyspaceID := range keyspaceIDs {
		name, err := suite.kg.GetKeyspaceNameByID(keyspaceID)
		re.Empty(name)
		re.ErrorIs(err, errs.ErrKeyspaceNotFound)
	}
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroupRetainsCacheWhenRefreshFails() {
	re := suite.Require()
	keyspaceID := suite.createArchivedKeyspaces(1)[0]

	store, ok := suite.kgm.store.(*endpoint.StorageEndpoint)
	re.True(ok)
	ambiguousStore := &ambiguousCommitKeyspaceGroupStorage{StorageEndpoint: store}
	ambiguousStore.failNextRun.Store(true)
	ambiguousStore.failNextRefresh.Store(true)
	suite.kgm.store = ambiguousStore

	_, err := suite.kgm.removeKeyspacesFromGroupWithConditions(
		suite.ctx, constant.DefaultKeyspaceGroupID, suite.kg, []uint32{keyspaceID}, nil)
	re.ErrorIs(err, context.DeadlineExceeded)

	// The authoritative refresh also failed, so keep the previous cache usable
	// until a later retry can reconcile it from storage.
	groupID, err := suite.kgm.GetGroupByKeyspaceID(keyspaceID)
	re.NoError(err)
	re.Equal(constant.DefaultKeyspaceGroupID, groupID)
	config, err := suite.kgm.GetKeyspaceConfigByKind(endpoint.Basic)
	re.NoError(err)
	re.Equal("0", config[TSOKeyspaceGroupIDKey])

	group, err := suite.kgm.removeKeyspacesFromGroupWithConditions(
		suite.ctx, constant.DefaultKeyspaceGroupID, suite.kg, []uint32{keyspaceID}, nil)
	re.NoError(err)
	re.NotContains(group.Keyspaces, keyspaceID)
	_, err = suite.kgm.GetGroupByKeyspaceID(keyspaceID)
	re.ErrorIs(err, errs.ErrKeyspaceNotInAnyKeyspaceGroup)
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroupKeepsSingleTransactionFastPath() {
	re := suite.Require()
	keyspaceIDs := suite.createArchivedKeyspaces(maxKeyspaceRemovalBatchSize)
	store, ok := suite.kg.store.(*endpoint.StorageEndpoint)
	re.True(ok)
	countingStore := &countingKeyspaceGroupStorage{StorageEndpoint: store}
	suite.kgm.store = countingStore

	_, err := suite.kgm.removeKeyspacesFromGroupWithConditions(
		suite.ctx, constant.DefaultKeyspaceGroupID, suite.kg, keyspaceIDs, nil)
	re.NoError(err)
	re.Equal(int32(1), countingStore.runInTxnCount.Load())
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroupFiltersProtectedAndDuplicateIDs() {
	re := suite.Require()
	archivedID := suite.createArchivedKeyspaces(1)[0]
	enabled, err := suite.kg.CreateKeyspace(&CreateKeyspaceRequest{
		Name:       "filter_enabled2",
		Config:     map[string]string{},
		CreateTime: time.Now().Unix(),
	})
	re.NoError(err)
	bootstrapID := GetBootstrapKeyspaceID()
	missingID := uint32(1_000_000)
	// Model a stale membership left by older or manually repaired metadata.
	// Removal must not turn a missing metadata record into a hard failure.
	re.NoError(suite.kgm.UpdateKeyspaceForGroup(
		endpoint.Basic, "0", missingID, opAdd))

	group, err := suite.kgm.removeKeyspacesFromGroupWithConditions(
		suite.ctx,
		constant.DefaultKeyspaceGroupID,
		suite.kg,
		[]uint32{bootstrapID, archivedID, archivedID, enabled.GetId(), missingID},
		nil,
	)
	re.NoError(err)
	re.Contains(group.Keyspaces, bootstrapID)
	re.NotContains(group.Keyspaces, archivedID)
	re.Contains(group.Keyspaces, enabled.GetId())
	re.Contains(group.Keyspaces, missingID)
	_, err = suite.kg.LoadKeyspaceByID(archivedID)
	re.ErrorIs(err, errs.ErrKeyspaceNotFound)

	// Retrying the same mixed request is a no-op: protected, already removed,
	// enabled, and unknown keyspaces are all preserved or skipped.
	retryGroup, err := suite.kgm.removeKeyspacesFromGroupWithConditions(
		suite.ctx,
		constant.DefaultKeyspaceGroupID,
		suite.kg,
		[]uint32{bootstrapID, archivedID, enabled.GetId(), missingID},
		nil,
	)
	re.NoError(err)
	re.Equal(group.Keyspaces, retryGroup.Keyspaces)
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroupRejectsTransitionalGroups() {
	re := suite.Require()
	_, err := suite.kgm.removeKeyspacesFromGroupWithConditions(
		suite.ctx, 99, suite.kg, []uint32{1000}, nil)
	re.True(errs.ErrKeyspaceGroupNotExists.Equal(err), err)

	testCases := []struct {
		name       string
		group      *endpoint.KeyspaceGroup
		isExpected func(error) bool
	}{
		{
			name: "splitting",
			group: &endpoint.KeyspaceGroup{
				ID:         100,
				UserKind:   endpoint.Standard.String(),
				SplitState: &endpoint.SplitState{SplitSource: 100},
			},
			isExpected: errs.ErrKeyspaceGroupInSplit.Equal,
		},
		{
			name: "merging",
			group: &endpoint.KeyspaceGroup{
				ID:         101,
				UserKind:   endpoint.Standard.String(),
				MergeState: &endpoint.MergeState{MergeList: []uint32{102}},
			},
			isExpected: errs.ErrKeyspaceGroupInMerging.Equal,
		},
	}
	for _, testCase := range testCases {
		suite.Run(testCase.name, func() {
			re := suite.Require()
			re.NoError(suite.kgm.store.RunInTxn(suite.ctx, func(txn kv.Txn) error {
				return suite.kgm.store.SaveKeyspaceGroup(txn, testCase.group)
			}))
			_, err := suite.kgm.removeKeyspacesFromGroupWithConditions(
				suite.ctx, testCase.group.ID, suite.kg, []uint32{1000}, nil)
			re.True(testCase.isExpected(err), err)
		})
	}
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroupPropagatesLoadFailure() {
	store, ok := suite.kg.store.(*endpoint.StorageEndpoint)
	suite.Require().True(ok)
	testCases := []struct {
		name  string
		count int
	}{
		{name: "single transaction", count: 1},
		{name: "small batch", count: maxKeyspaceRemovalGuaranteedSingleTxnSize + 1},
		{name: "large batch", count: maxKeyspaceRemovalBatchSize + 1},
	}
	for _, testCase := range testCases {
		suite.Run(testCase.name, func() {
			re := suite.Require()
			loadErr := errors.New("load keyspace group")
			suite.kgm.store = &countingKeyspaceGroupStorage{
				StorageEndpoint: store,
				loadGroupErr:    loadErr,
			}
			keyspaceIDs := make([]uint32, testCase.count)
			for i := range keyspaceIDs {
				keyspaceIDs[i] = uint32(1000 + i)
			}
			_, err := suite.kgm.removeKeyspacesFromGroupWithConditions(
				suite.ctx, constant.DefaultKeyspaceGroupID, suite.kg, keyspaceIDs, nil)
			re.ErrorIs(err, loadErr)
		})
	}
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroupBoundsDistinctAssignmentUpdates() {
	re := suite.Require()
	keyspaceCount := (maxKeyspaceRemovalTxnOps-1)/3 + 1
	keyspaceIDs := suite.createArchivedKeyspaces(keyspaceCount)
	for _, keyspaceID := range keyspaceIDs {
		re.NoError(suite.kg.store.RunInTxn(suite.ctx, func(txn kv.Txn) error {
			meta, err := suite.kg.store.LoadKeyspaceMeta(txn, keyspaceID)
			if err != nil {
				return err
			}
			meta.Config[MetaServiceGroupIDKey] = strconv.FormatUint(uint64(keyspaceID), 10)
			return suite.kg.store.SaveKeyspaceMeta(txn, meta)
		}))
	}
	store, ok := suite.kg.store.(*endpoint.StorageEndpoint)
	re.True(ok)
	countingStore := &countingKeyspaceGroupStorage{StorageEndpoint: store}
	suite.kgm.store = countingStore

	_, err := suite.kgm.removeKeyspacesFromGroupWithConditions(
		suite.ctx, constant.DefaultKeyspaceGroupID, suite.kg, keyspaceIDs, nil)
	re.NoError(err)
	re.Equal(int32(2), countingStore.runInTxnCount.Load())
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroupFiltersInBatch() {
	re := suite.Require()
	archivedID := suite.createArchivedKeyspaces(1)[0]
	enabled, err := suite.kg.CreateKeyspace(&CreateKeyspaceRequest{
		Name:       "filter_enabled",
		Config:     map[string]string{},
		CreateTime: time.Now().Unix(),
	})
	re.NoError(err)
	bootstrapID := GetBootstrapKeyspaceID()
	staleMemberID := uint32(100_000)
	re.NoError(suite.kgm.UpdateKeyspaceForGroup(
		endpoint.Basic, "0", staleMemberID, opAdd))

	store, ok := suite.kg.store.(*endpoint.StorageEndpoint)
	re.True(ok)
	countingStore := &countingKeyspaceGroupStorage{StorageEndpoint: store}
	suite.kgm.store = countingStore
	suite.kg.store = countingStore

	keyspaceIDs := make([]uint32, 0, 104)
	keyspaceIDs = append(keyspaceIDs, bootstrapID, archivedID, enabled.GetId(), archivedID)
	for i := range 100 {
		keyspaceIDs = append(keyspaceIDs, uint32(100_000+i))
	}

	group, err := suite.kgm.removeKeyspacesFromGroupWithConditions(
		suite.ctx, constant.DefaultKeyspaceGroupID, suite.kg, keyspaceIDs, nil)
	re.NoError(err)
	re.Equal(int32(1), countingStore.runInTxnCount.Load())
	re.Contains(group.Keyspaces, bootstrapID)
	re.NotContains(group.Keyspaces, archivedID)
	re.Contains(group.Keyspaces, enabled.GetId())
	re.Contains(group.Keyspaces, staleMemberID)
	_, err = suite.kg.LoadKeyspaceByID(archivedID)
	re.ErrorIs(err, errs.ErrKeyspaceNotFound)
	_, err = suite.kg.LoadKeyspaceByID(enabled.GetId())
	re.NoError(err)
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroupDoesNotDeadlockConfigGroupMove() {
	re := suite.Require()
	enabled, err := suite.kg.CreateKeyspace(&CreateKeyspaceRequest{
		Name:       "concurrent_cfg_move",
		Config:     map[string]string{},
		CreateTime: time.Now().Unix(),
	})
	re.NoError(err)
	re.NoError(suite.kgm.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{{
		ID:       1,
		UserKind: endpoint.Basic.String(),
	}}))

	// Hold the per-keyspace metadata lock so the config update and removal reach
	// their manager-lock boundaries in a deterministic order.
	suite.kg.metaLock.Lock(enabled.GetId())
	metaLocked := true
	defer func() {
		if metaLocked {
			suite.kg.metaLock.Unlock(enabled.GetId())
		}
	}()

	configResultCh := make(chan error, 1)
	go func() {
		_, err := suite.kg.UpdateKeyspaceConfig(enabled.GetName(), []*Mutation{{
			Op:    OpPut,
			Key:   TSOKeyspaceGroupIDKey,
			Value: "1",
		}})
		configResultCh <- err
	}()

	// A group-moving config update must acquire the membership write lock before
	// waiting for metaLock.
	re.Eventually(func() bool {
		locked := suite.kgm.membershipMutationLock.TryLock()
		if locked {
			suite.kgm.membershipMutationLock.Unlock()
		}
		return !locked
	}, 5*time.Second, 10*time.Millisecond)

	removalResultCh := make(chan error, 1)
	go func() {
		_, err := suite.kgm.removeKeyspacesFromGroupWithConditions(
			suite.ctx, constant.DefaultKeyspaceGroupID, suite.kg, []uint32{enabled.GetId()}, nil)
		removalResultCh <- err
	}()

	// Removal is blocked by the membership lock and therefore cannot hold the
	// manager lock while waiting for the same keyspace metadata lock.
	managerLocked := suite.kgm.TryLock()
	re.True(managerLocked)
	if managerLocked {
		suite.kgm.Unlock()
	}

	suite.kg.metaLock.Unlock(enabled.GetId())
	metaLocked = false
	select {
	case err := <-configResultCh:
		re.NoError(err)
	case <-time.After(5 * time.Second):
		re.FailNow("timed out waiting for the keyspace group config move")
	}
	select {
	case err := <-removalResultCh:
		re.NoError(err)
	case <-time.After(5 * time.Second):
		re.FailNow("timed out waiting for keyspace removal")
	}

	defaultGroup, err := suite.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotContains(defaultGroup.Keyspaces, enabled.GetId())
	targetGroup, err := suite.kgm.GetKeyspaceGroupByID(1)
	re.NoError(err)
	re.Contains(targetGroup.Keyspaces, enabled.GetId())
	meta, err := suite.kg.LoadKeyspaceByID(enabled.GetId())
	re.NoError(err)
	re.Equal("1", meta.GetConfig()[TSOKeyspaceGroupIDKey])
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroupStopsAfterCancellation() {
	re := suite.Require()
	keyspaceIDs := suite.createArchivedKeyspaces(maxKeyspaceRemovalBatchSize*2 + 1)
	ctx, cancel := context.WithCancel(suite.ctx)
	defer cancel()
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/keyspace/afterRemoveKeyspacesFromGroupBatch", cancel))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/afterRemoveKeyspacesFromGroupBatch"))
	}()

	store, ok := suite.kg.store.(*endpoint.StorageEndpoint)
	re.True(ok)
	countingStore := &countingKeyspaceGroupStorage{StorageEndpoint: store}
	suite.kgm.store = countingStore

	_, err := suite.kgm.removeKeyspacesFromGroupWithConditions(
		ctx, constant.DefaultKeyspaceGroupID, suite.kg, keyspaceIDs, nil)
	re.ErrorIs(err, context.Canceled)
	re.Equal(int32(1), countingStore.runInTxnCount.Load())

	group, err := suite.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	removed := 0
	for _, keyspaceID := range keyspaceIDs {
		_, err := suite.kg.LoadKeyspaceByID(keyspaceID)
		if errors.Is(err, errs.ErrKeyspaceNotFound) {
			removed++
			re.NotContains(group.Keyspaces, keyspaceID)
			continue
		}
		re.NoError(err)
		re.Contains(group.Keyspaces, keyspaceID)
	}
	re.Equal(maxKeyspaceRemovalBatchSize, removed)
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroupAggregatesMetaServiceAssignments() {
	re := suite.Require()
	store, ok := suite.kg.store.(*endpoint.StorageEndpoint)
	re.True(ok)
	mgm := NewMetaServiceGroupManager(store, map[string]string{"meta-group-1": "127.0.0.1:12379"}, nil)
	enabled := true
	re.NoError(mgm.PatchStatus(suite.ctx, "meta-group-1", &MetaServiceGroupStatusPatch{Enabled: &enabled}))
	suite.kg.mgm = mgm

	keyspaceIDs := suite.createArchivedKeyspaces(2)
	counts, err := mgm.GetAssignmentCounts(suite.ctx)
	re.NoError(err)
	re.Equal(2, counts["meta-group-1"])

	_, err = suite.kgm.removeKeyspacesFromGroupWithConditions(
		suite.ctx, constant.DefaultKeyspaceGroupID, suite.kg, keyspaceIDs, nil)
	re.NoError(err)
	counts, err = mgm.GetAssignmentCounts(suite.ctx)
	re.NoError(err)
	re.Zero(counts["meta-group-1"])

	// A manual status reset can make the persisted count lower than the number
	// of assigned keyspaces. Bulk removal must still clamp the count at zero.
	keyspaceIDs = suite.createArchivedKeyspaces(2)
	zero := 0
	re.NoError(mgm.PatchStatus(
		suite.ctx, "meta-group-1", &MetaServiceGroupStatusPatch{AssignmentCount: &zero}))
	_, err = suite.kgm.removeKeyspacesFromGroupWithConditions(
		suite.ctx, constant.DefaultKeyspaceGroupID, suite.kg, keyspaceIDs, nil)
	re.NoError(err)
	counts, err = mgm.GetAssignmentCounts(suite.ctx)
	re.NoError(err)
	re.Zero(counts["meta-group-1"])
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroupDoesNotDoubleDecrementDuplicateMember() {
	re := suite.Require()
	store, ok := suite.kg.store.(*endpoint.StorageEndpoint)
	re.True(ok)
	mgm := NewMetaServiceGroupManager(store, map[string]string{"meta-group-1": "127.0.0.1:12379"}, nil)
	enabled := true
	re.NoError(mgm.PatchStatus(suite.ctx, "meta-group-1", &MetaServiceGroupStatusPatch{Enabled: &enabled}))
	suite.kg.mgm = mgm

	keyspaceIDs := suite.createArchivedKeyspaces(maxKeyspaceRemovalBatchSize + 2)
	counts, err := mgm.GetAssignmentCounts(suite.ctx)
	re.NoError(err)
	re.Equal(maxKeyspaceRemovalBatchSize+2, counts["meta-group-1"])

	requestedIDs := keyspaceIDs[:maxKeyspaceRemovalBatchSize+1]
	duplicateMembers := make([]uint32, 0, len(requestedIDs)+1)
	duplicateMembers = append(duplicateMembers, requestedIDs[0])
	duplicateMembers = append(duplicateMembers, requestedIDs...)
	re.NoError(suite.kgm.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{{
		ID:        1,
		UserKind:  endpoint.Basic.String(),
		Keyspaces: duplicateMembers,
	}}))

	group, err := suite.kgm.removeKeyspacesFromGroupWithConditions(
		suite.ctx, 1, suite.kg, requestedIDs, nil)
	re.NoError(err)
	re.Empty(group.Keyspaces)
	counts, err = mgm.GetAssignmentCounts(suite.ctx)
	re.NoError(err)
	re.Equal(1, counts["meta-group-1"])
}

func (suite *keyspaceGroupTestSuite) TestKeyspaceGroupOperations() {
	re := suite.Require()

	keyspaceGroups := []*endpoint.KeyspaceGroup{
		{
			ID:       uint32(1),
			UserKind: endpoint.Standard.String(),
		},
		{
			ID:        uint32(2),
			UserKind:  endpoint.Standard.String(),
			Keyspaces: []uint32{111, 222, 333},
		},
		{
			ID:       uint32(3),
			UserKind: endpoint.Standard.String(),
		},
	}
	err := suite.kgm.CreateKeyspaceGroups(keyspaceGroups)
	re.NoError(err)
	// list all keyspace groups
	kgs, err := suite.kgm.GetKeyspaceGroups(uint32(0), 0)
	re.NoError(err)
	re.Len(kgs, 4)
	// list part of keyspace groups
	kgs, err = suite.kgm.GetKeyspaceGroups(uint32(1), 2)
	re.NoError(err)
	re.Len(kgs, 2)
	// get the default keyspace group
	kg, err := suite.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.Equal(uint32(0), kg.ID)
	re.Equal(endpoint.Basic.String(), kg.UserKind)
	re.False(kg.IsSplitting())
	// get the keyspace group 3
	kg, err = suite.kgm.GetKeyspaceGroupByID(3)
	re.NoError(err)
	re.Equal(uint32(3), kg.ID)
	re.Equal(endpoint.Standard.String(), kg.UserKind)
	re.False(kg.IsSplitting())
	// remove the keyspace group 3
	kg, err = suite.kgm.DeleteKeyspaceGroupByID(3)
	re.NoError(err)
	re.Equal(uint32(3), kg.ID)
	// get non-existing keyspace group
	kg, err = suite.kgm.GetKeyspaceGroupByID(3)
	re.NoError(err)
	re.Empty(kg)
	// create an existing keyspace group
	keyspaceGroups = []*endpoint.KeyspaceGroup{{ID: uint32(1), UserKind: endpoint.Standard.String()}}
	err = suite.kgm.CreateKeyspaceGroups(keyspaceGroups)
	re.Error(err)
}

func (suite *keyspaceGroupTestSuite) TestKeyspaceAssignment() {
	re := suite.Require()

	keyspaceGroups := []*endpoint.KeyspaceGroup{
		{
			ID:       uint32(1),
			UserKind: endpoint.Standard.String(),
		},
		{
			ID:       uint32(2),
			UserKind: endpoint.Standard.String(),
		},
		{
			ID:       uint32(3),
			UserKind: endpoint.Standard.String(),
		},
	}
	err := suite.kgm.CreateKeyspaceGroups(keyspaceGroups)
	re.NoError(err)
	// list all keyspace groups
	kgs, err := suite.kgm.GetKeyspaceGroups(uint32(0), 0)
	re.NoError(err)
	re.Len(kgs, 4)

	for i := range 99 {
		_, err := suite.kg.CreateKeyspace(&CreateKeyspaceRequest{
			Name: fmt.Sprintf("test%d", i),
			Config: map[string]string{
				UserKindKey: endpoint.Standard.String(),
			},
			CreateTime: time.Now().Unix(),
		})
		re.NoError(err)
	}

	for i := 1; i <= 3; i++ {
		kg, err := suite.kgm.GetKeyspaceGroupByID(uint32(i))
		re.NoError(err)
		re.Len(kg.Keyspaces, 33)
	}
}

func (suite *keyspaceGroupTestSuite) TestUpdateKeyspace() {
	re := suite.Require()

	keyspaceGroups := []*endpoint.KeyspaceGroup{
		{
			ID:       uint32(1),
			UserKind: endpoint.Basic.String(),
		},
		{
			ID:       uint32(2),
			UserKind: endpoint.Standard.String(),
		},
		{
			ID:       uint32(3),
			UserKind: endpoint.Enterprise.String(),
		},
	}
	err := suite.kgm.CreateKeyspaceGroups(keyspaceGroups)
	re.NoError(err)
	// list all keyspace groups
	_, err = suite.kgm.GetKeyspaceGroups(uint32(0), 0)
	re.NoError(err)
	re.Equal(2, suite.kgm.groups[endpoint.Basic].Len())
	re.Equal(1, suite.kgm.groups[endpoint.Standard].Len())
	re.Equal(1, suite.kgm.groups[endpoint.Enterprise].Len())

	_, err = suite.kg.CreateKeyspace(&CreateKeyspaceRequest{
		Name: "test",
		Config: map[string]string{
			UserKindKey: endpoint.Standard.String(),
		},
		CreateTime: time.Now().Unix(),
	})
	re.NoError(err)
	kg2, err := suite.kgm.GetKeyspaceGroupByID(2)
	re.NoError(err)
	re.Len(kg2.Keyspaces, 1)
	kg3, err := suite.kgm.GetKeyspaceGroupByID(3)
	re.NoError(err)
	re.Empty(kg3.Keyspaces)

	_, err = suite.kg.UpdateKeyspaceConfig("test", []*Mutation{
		{
			Op:    OpPut,
			Key:   UserKindKey,
			Value: endpoint.Enterprise.String(),
		},
		{
			Op:    OpPut,
			Key:   TSOKeyspaceGroupIDKey,
			Value: "2",
		},
	})
	re.Error(err)
	kg2, err = suite.kgm.GetKeyspaceGroupByID(2)
	re.NoError(err)
	re.Len(kg2.Keyspaces, 1)
	kg3, err = suite.kgm.GetKeyspaceGroupByID(3)
	re.NoError(err)
	re.Empty(kg3.Keyspaces)
	_, err = suite.kg.UpdateKeyspaceConfig("test", []*Mutation{
		{
			Op:    OpPut,
			Key:   UserKindKey,
			Value: endpoint.Enterprise.String(),
		},
		{
			Op:    OpPut,
			Key:   TSOKeyspaceGroupIDKey,
			Value: "3",
		},
	})
	re.NoError(err)
	kg2, err = suite.kgm.GetKeyspaceGroupByID(2)
	re.NoError(err)
	re.Empty(kg2.Keyspaces)
	kg3, err = suite.kgm.GetKeyspaceGroupByID(3)
	re.NoError(err)
	re.Len(kg3.Keyspaces, 1)
}

func (suite *keyspaceGroupTestSuite) TestUpdateKeyspaceGroupRollbackOnSaveError() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	errorStore := &errorKeyspaceGroupStorage{StorageEndpoint: store}
	kgm := NewKeyspaceGroupManager(ctx, errorStore, nil)
	re.NoError(kgm.Bootstrap(ctx))

	keyspaceID := uint32(111)
	keyspaceGroups := []*endpoint.KeyspaceGroup{
		{
			ID:        uint32(1),
			UserKind:  endpoint.Standard.String(),
			Keyspaces: []uint32{keyspaceID},
		},
		{
			ID:        uint32(2),
			UserKind:  endpoint.Standard.String(),
			Keyspaces: []uint32{222},
		},
	}
	re.NoError(kgm.CreateKeyspaceGroups(keyspaceGroups))

	errorStore.failOnSaveID = 2
	err := kgm.UpdateKeyspaceGroup("1", "2", endpoint.Standard, endpoint.Standard, keyspaceID)
	re.ErrorIs(err, errSaveKeyspaceGroup)

	oldKG := kgm.groups[endpoint.Standard].Get(1)
	newKG := kgm.groups[endpoint.Standard].Get(2)
	re.NotNil(oldKG)
	re.NotNil(newKG)
	re.Equal([]uint32{keyspaceID}, oldKG.Keyspaces)
	re.Equal([]uint32{222}, newKG.Keyspaces)

	storedOld, err := kgm.GetKeyspaceGroupByID(1)
	re.NoError(err)
	re.Equal([]uint32{keyspaceID}, storedOld.Keyspaces)
	storedNew, err := kgm.GetKeyspaceGroupByID(2)
	re.NoError(err)
	re.Equal([]uint32{222}, storedNew.Keyspaces)
}

// TestUpdateKeyspaceGroupSaveErrorPreservesSortedCache verifies that a failed
// storage transaction does not mutate the cached keyspace group.
func (suite *keyspaceGroupTestSuite) TestUpdateKeyspaceGroupSaveErrorPreservesSortedCache() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	errorStore := &errorKeyspaceGroupStorage{StorageEndpoint: store}
	kgm := NewKeyspaceGroupManager(ctx, errorStore, nil)
	re.NoError(kgm.Bootstrap(ctx))

	keyspaceID := uint32(222)
	keyspaceGroups := []*endpoint.KeyspaceGroup{
		{
			ID:        uint32(1),
			UserKind:  endpoint.Standard.String(),
			Keyspaces: []uint32{100, keyspaceID, 300},
		},
		{
			ID:        uint32(2),
			UserKind:  endpoint.Standard.String(),
			Keyspaces: []uint32{10, 500},
		},
	}
	re.NoError(kgm.CreateKeyspaceGroups(keyspaceGroups))

	errorStore.failOnSaveID = 2
	err := kgm.UpdateKeyspaceGroup("1", "2", endpoint.Standard, endpoint.Standard, keyspaceID)
	re.ErrorIs(err, errSaveKeyspaceGroup)

	oldKG := kgm.groups[endpoint.Standard].Get(1)
	re.NotNil(oldKG)
	re.Equal([]uint32{100, keyspaceID, 300}, oldKG.Keyspaces)

	newKG := kgm.groups[endpoint.Standard].Get(2)
	re.NotNil(newKG)
	re.Equal([]uint32{10, 500}, newKG.Keyspaces)
}

func (suite *keyspaceGroupTestSuite) TestKeyspaceGroupSplit() {
	re := suite.Require()

	keyspaceGroups := []*endpoint.KeyspaceGroup{
		{
			ID:        uint32(1),
			UserKind:  endpoint.Basic.String(),
			Keyspaces: []uint32{444},
		},
		{
			ID:        uint32(2),
			UserKind:  endpoint.Standard.String(),
			Keyspaces: []uint32{111, 222, 333},
			Members:   make([]endpoint.KeyspaceGroupMember, mcs.DefaultKeyspaceGroupReplicaCount),
		},
	}
	err := suite.kgm.CreateKeyspaceGroups(keyspaceGroups)
	re.NoError(err)
	// split the bootstrap keyspace
	bootstrapKeyspaceID := GetBootstrapKeyspaceID()
	err = suite.kgm.SplitKeyspaceGroupByID(0, 4, []uint32{bootstrapKeyspaceID})
	re.ErrorIs(err, newModifyProtectedKeyspaceError())
	// split the keyspace group 1 to 4
	err = suite.kgm.SplitKeyspaceGroupByID(1, 4, []uint32{444})
	re.ErrorIs(err, errs.ErrKeyspaceGroupNotEnoughReplicas)
	// split the keyspace group 2 to 4 without giving any keyspace
	err = suite.kgm.SplitKeyspaceGroupByID(2, 4, []uint32{})
	re.ErrorIs(err, errs.ErrKeyspaceNotInKeyspaceGroup)
	// split the keyspace group 2 to 4
	err = suite.kgm.SplitKeyspaceGroupByID(2, 4, []uint32{333})
	re.NoError(err)
	kg2, err := suite.kgm.GetKeyspaceGroupByID(2)
	re.NoError(err)
	re.Equal(uint32(2), kg2.ID)
	re.Equal([]uint32{111, 222}, kg2.Keyspaces)
	re.True(kg2.IsSplitSource())
	re.Equal(kg2.ID, kg2.SplitSource())
	kg4, err := suite.kgm.GetKeyspaceGroupByID(4)
	re.NoError(err)
	re.Equal(uint32(4), kg4.ID)
	re.Equal([]uint32{333}, kg4.Keyspaces)
	re.True(kg4.IsSplitTarget())
	re.Equal(kg2.ID, kg4.SplitSource())
	re.Equal(kg2.UserKind, kg4.UserKind)
	re.Equal(kg2.Members, kg4.Members)

	// finish the split of the keyspace group 2
	err = suite.kgm.FinishSplitKeyspaceByID(2)
	re.ErrorContains(err, errs.ErrKeyspaceGroupNotInSplit.FastGenByArgs(2).Error())
	// finish the split of a non-existing keyspace group
	err = suite.kgm.FinishSplitKeyspaceByID(5)
	re.ErrorContains(err, errs.ErrKeyspaceGroupNotExists.FastGenByArgs(5).Error())
	// split the in-split keyspace group
	err = suite.kgm.SplitKeyspaceGroupByID(2, 4, []uint32{333})
	re.ErrorContains(err, errs.ErrKeyspaceGroupInSplit.FastGenByArgs(2).Error())
	// remove the in-split keyspace group
	kg2, err = suite.kgm.DeleteKeyspaceGroupByID(2)
	re.Nil(kg2)
	re.ErrorContains(err, errs.ErrKeyspaceGroupInSplit.FastGenByArgs(2).Error())
	kg4, err = suite.kgm.DeleteKeyspaceGroupByID(4)
	re.Nil(kg4)
	re.ErrorContains(err, errs.ErrKeyspaceGroupInSplit.FastGenByArgs(4).Error())
	// update the in-split keyspace group
	err = suite.kg.kgm.UpdateKeyspaceForGroup(endpoint.Standard, "2", 444, opAdd)
	re.ErrorContains(err, errs.ErrKeyspaceGroupInSplit.FastGenByArgs(2).Error())
	err = suite.kg.kgm.UpdateKeyspaceForGroup(endpoint.Standard, "4", 444, opAdd)
	re.ErrorContains(err, errs.ErrKeyspaceGroupInSplit.FastGenByArgs(4).Error())

	// finish the split of keyspace group 4
	err = suite.kgm.FinishSplitKeyspaceByID(4)
	re.NoError(err)
	kg2, err = suite.kgm.GetKeyspaceGroupByID(2)
	re.NoError(err)
	re.Equal(uint32(2), kg2.ID)
	re.Equal([]uint32{111, 222}, kg2.Keyspaces)
	re.False(kg2.IsSplitting())
	kg4, err = suite.kgm.GetKeyspaceGroupByID(4)
	re.NoError(err)
	re.Equal(uint32(4), kg4.ID)
	re.Equal([]uint32{333}, kg4.Keyspaces)
	re.False(kg4.IsSplitting())
	re.Equal(kg2.UserKind, kg4.UserKind)
	re.Equal(kg2.Members, kg4.Members)

	// split a non-existing keyspace group
	err = suite.kgm.SplitKeyspaceGroupByID(3, 5, nil)
	re.ErrorContains(err, errs.ErrKeyspaceGroupNotExists.FastGenByArgs(3).Error())
	// split into an existing keyspace group
	err = suite.kgm.SplitKeyspaceGroupByID(2, 4, []uint32{111})
	re.ErrorIs(err, errs.ErrKeyspaceGroupExists)
	// split with the wrong keyspaces.
	err = suite.kgm.SplitKeyspaceGroupByID(2, 5, []uint32{111, 222, 444})
	re.ErrorIs(err, errs.ErrKeyspaceNotInKeyspaceGroup)
}

func (suite *keyspaceGroupTestSuite) TestKeyspaceGroupSplitRange() {
	re := suite.Require()

	keyspaceGroups := []*endpoint.KeyspaceGroup{
		{
			ID:       uint32(1),
			UserKind: endpoint.Basic.String(),
		},
		{
			ID:        uint32(2),
			UserKind:  endpoint.Standard.String(),
			Keyspaces: []uint32{111, 333, 444, 555, 666},
			Members:   make([]endpoint.KeyspaceGroupMember, mcs.DefaultKeyspaceGroupReplicaCount),
		},
	}
	err := suite.kgm.CreateKeyspaceGroups(keyspaceGroups)
	re.NoError(err)
	// split the keyspace group 2 to 4 with keyspace range [222, 555]
	err = suite.kgm.SplitKeyspaceGroupByID(2, 4, nil, 222, 555)
	re.NoError(err)
	kg2, err := suite.kgm.GetKeyspaceGroupByID(2)
	re.NoError(err)
	re.Equal(uint32(2), kg2.ID)
	re.Equal([]uint32{111, 666}, kg2.Keyspaces)
	re.True(kg2.IsSplitSource())
	re.Equal(kg2.ID, kg2.SplitSource())
	kg4, err := suite.kgm.GetKeyspaceGroupByID(4)
	re.NoError(err)
	re.Equal(uint32(4), kg4.ID)
	re.Equal([]uint32{333, 444, 555}, kg4.Keyspaces)
	re.True(kg4.IsSplitTarget())
	re.Equal(kg2.ID, kg4.SplitSource())
	re.Equal(kg2.UserKind, kg4.UserKind)
	re.Equal(kg2.Members, kg4.Members)
	// finish the split of keyspace group 4
	err = suite.kgm.FinishSplitKeyspaceByID(4)
	re.NoError(err)
	kg2, err = suite.kgm.GetKeyspaceGroupByID(2)
	re.NoError(err)
	re.Equal(uint32(2), kg2.ID)
	re.Equal([]uint32{111, 666}, kg2.Keyspaces)
	re.False(kg2.IsSplitting())
	kg4, err = suite.kgm.GetKeyspaceGroupByID(4)
	re.NoError(err)
	re.Equal(uint32(4), kg4.ID)
	re.Equal([]uint32{333, 444, 555}, kg4.Keyspaces)
	re.False(kg4.IsSplitting())
	re.Equal(kg2.UserKind, kg4.UserKind)
	re.Equal(kg2.Members, kg4.Members)
}

func (suite *keyspaceGroupTestSuite) TestKeyspaceGroupMerge() {
	re := suite.Require()

	keyspaceGroups := []*endpoint.KeyspaceGroup{
		{
			ID:        uint32(1),
			UserKind:  endpoint.Basic.String(),
			Keyspaces: []uint32{111, 222, 333},
			Members:   make([]endpoint.KeyspaceGroupMember, mcs.DefaultKeyspaceGroupReplicaCount),
		},
		{
			ID:        uint32(3),
			UserKind:  endpoint.Basic.String(),
			Keyspaces: []uint32{444, 555},
		},
	}
	err := suite.kgm.CreateKeyspaceGroups(keyspaceGroups)
	re.NoError(err)
	// split the keyspace group 1 to 2
	err = suite.kgm.SplitKeyspaceGroupByID(1, 2, []uint32{333})
	re.NoError(err)
	// finish the split of the keyspace group 2
	err = suite.kgm.FinishSplitKeyspaceByID(2)
	re.NoError(err)
	// check the keyspace group 1 and 2
	kg1, err := suite.kgm.GetKeyspaceGroupByID(1)
	re.NoError(err)
	re.Equal(uint32(1), kg1.ID)
	re.Equal([]uint32{111, 222}, kg1.Keyspaces)
	re.False(kg1.IsSplitting())
	re.False(kg1.IsMerging())
	kg2, err := suite.kgm.GetKeyspaceGroupByID(2)
	re.NoError(err)
	re.Equal(uint32(2), kg2.ID)
	re.Equal([]uint32{333}, kg2.Keyspaces)
	re.False(kg2.IsSplitting())
	re.False(kg2.IsMerging())
	re.Equal(kg1.UserKind, kg2.UserKind)
	re.Equal(kg1.Members, kg2.Members)
	// merge the keyspace group 2 and 3 back into 1
	err = suite.kgm.MergeKeyspaceGroups(1, []uint32{2, 3})
	re.NoError(err)
	// check the keyspace group 2 and 3
	kg2, err = suite.kgm.GetKeyspaceGroupByID(2)
	re.NoError(err)
	re.Nil(kg2)
	kg3, err := suite.kgm.GetKeyspaceGroupByID(3)
	re.NoError(err)
	re.Nil(kg3)
	// check the keyspace group 1
	kg1, err = suite.kgm.GetKeyspaceGroupByID(1)
	re.NoError(err)
	re.Equal(uint32(1), kg1.ID)
	re.Equal([]uint32{111, 222, 333, 444, 555}, kg1.Keyspaces)
	re.False(kg1.IsSplitting())
	re.True(kg1.IsMerging())
	deleted, err := suite.kgm.DeleteKeyspaceGroupByID(1)
	re.Nil(deleted)
	re.ErrorIs(err, errs.ErrKeyspaceGroupInMerging)
	// finish the merging
	err = suite.kgm.FinishMergeKeyspaceByID(1)
	re.NoError(err)
	kg1, err = suite.kgm.GetKeyspaceGroupByID(1)
	re.NoError(err)
	re.Equal(uint32(1), kg1.ID)
	re.Equal([]uint32{111, 222, 333, 444, 555}, kg1.Keyspaces)
	re.False(kg1.IsSplitting())
	re.False(kg1.IsMerging())
	deleted, err = suite.kgm.DeleteKeyspaceGroupByID(1)
	re.Nil(deleted)
	re.ErrorIs(err, errs.ErrKeyspaceGroupNotEmpty)
	persisted, err := suite.kgm.GetKeyspaceGroupByID(1)
	re.NoError(err)
	re.Equal(kg1, persisted)

	// merge a non-existing keyspace group
	err = suite.kgm.MergeKeyspaceGroups(4, []uint32{5})
	re.ErrorContains(err, errs.ErrKeyspaceGroupNotExists.FastGenByArgs(5).Error())
	// merge with the number of keyspace groups exceeds the limit
	err = suite.kgm.MergeKeyspaceGroups(1, make([]uint32, etcdutil.MaxEtcdTxnOps/2))
	re.ErrorIs(err, errs.ErrExceedMaxEtcdTxnOps)
	// merge the default keyspace group
	err = suite.kgm.MergeKeyspaceGroups(1, []uint32{constant.DefaultKeyspaceGroupID})
	re.ErrorIs(err, errs.ErrModifyDefaultKeyspaceGroup)
}

func (suite *keyspaceGroupTestSuite) TestMergingSourceIDReuse() {
	re := suite.Require()
	group := func(id uint32) *endpoint.KeyspaceGroup {
		return &endpoint.KeyspaceGroup{ID: id, UserKind: endpoint.Basic.String()}
	}
	splitSource := group(3)
	splitSource.Keyspaces = []uint32{111, 222}
	splitSource.Members = make([]endpoint.KeyspaceGroupMember, mcs.DefaultKeyspaceGroupReplicaCount)
	re.NoError(suite.kgm.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{group(1), group(2), splitSource}))
	re.NoError(suite.kgm.MergeKeyspaceGroups(constant.DefaultKeyspaceGroupID, []uint32{1, 2}))

	suite.Run("create", func() {
		re := suite.Require()
		err := suite.kgm.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{group(4), group(1)})
		re.True(errs.ErrKeyspaceGroupInMerging.Equal(err), "got %v", err)
		kg, err := suite.kgm.GetKeyspaceGroupByID(4)
		re.NoError(err)
		re.Nil(kg)
	})
	suite.Run("split", func() {
		err := suite.kgm.SplitKeyspaceGroupByID(splitSource.ID, 2, []uint32{222})
		suite.Require().True(errs.ErrKeyspaceGroupInMerging.Equal(err), "got %v", err)
	})

	re.NoError(suite.kgm.FinishMergeKeyspaceByID(constant.DefaultKeyspaceGroupID))
	re.NoError(suite.kgm.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{group(1)}))
	re.NoError(suite.kgm.SplitKeyspaceGroupByID(splitSource.ID, 2, []uint32{222}))
}

func TestFinishMergeKeyspaceGroupRejectsStaleRevision(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	store := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil)
	manager := NewKeyspaceGroupManager(ctx, store, nil)
	defer manager.Close()

	const targetID uint32 = 1
	re.NoError(manager.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{
		{
			ID:       targetID,
			UserKind: endpoint.Basic.String(),
			Members:  []endpoint.KeyspaceGroupMember{{Address: "http://127.0.0.1:2379"}},
		},
		{ID: 2, UserKind: endpoint.Basic.String()},
		{ID: 3, UserKind: endpoint.Basic.String()},
	}))
	re.ErrorIs(manager.MergeKeyspaceGroups(targetID, []uint32{targetID}), errs.ErrInvalidKeyspaceGroupMergeList)
	re.ErrorIs(manager.MergeKeyspaceGroups(targetID, []uint32{2, 2}), errs.ErrInvalidKeyspaceGroupMergeList)

	re.NoError(manager.MergeKeyspaceGroups(targetID, []uint32{2}))
	first, err := manager.GetKeyspaceGroupByID(targetID)
	re.NoError(err)
	re.Positive(first.ModRevision)
	re.NoError(manager.FinishMergeKeyspaceByID(targetID))

	re.NoError(manager.MergeKeyspaceGroups(targetID, []uint32{3}))
	second, err := manager.GetKeyspaceGroupByID(targetID)
	re.NoError(err)
	re.Greater(second.ModRevision, first.ModRevision)
	_, err = manager.AllocNodesForKeyspaceGroup(targetID, nil, mcs.DefaultKeyspaceGroupReplicaCount)
	re.ErrorIs(err, errs.ErrKeyspaceGroupInMerging)
	re.ErrorIs(manager.FinishMergeKeyspaceByIDWithRevision(targetID, first.ModRevision), errs.ErrKeyspaceGroupModRevisionStale)
	current, err := manager.GetKeyspaceGroupByID(targetID)
	re.NoError(err)
	re.Equal(second.ModRevision, current.ModRevision)
	re.Equal([]uint32{3}, current.MergeState.MergeList)
	re.NoError(manager.FinishMergeKeyspaceByIDWithRevision(targetID, second.ModRevision))
	current, err = manager.GetKeyspaceGroupByID(targetID)
	re.NoError(err)
	re.Nil(current.MergeState)
}

func TestBuildSplitKeyspaces(t *testing.T) {
	re := require.New(t)
	testCases := []struct {
		old             []uint32
		new             []uint32
		startKeyspaceID uint32
		endKeyspaceID   uint32
		expectedOld     []uint32
		expectedNew     []uint32
		err             error
	}{
		{
			old:         []uint32{1, 2, 3, 4, 5},
			new:         []uint32{1, 2, 3, 4, 5},
			expectedOld: []uint32{},
			expectedNew: []uint32{1, 2, 3, 4, 5},
		},
		{
			old:         []uint32{1, 2, 3, 4, 5},
			new:         []uint32{1},
			expectedOld: []uint32{2, 3, 4, 5},
			expectedNew: []uint32{1},
		},
		{
			old: []uint32{1, 2, 3, 4, 5},
			new: []uint32{6},
			err: errs.ErrKeyspaceNotInKeyspaceGroup,
		},
		{
			old:         []uint32{1, 2},
			new:         []uint32{2, 2},
			expectedOld: []uint32{1},
			expectedNew: []uint32{2},
		},
		{
			old:             []uint32{0, 1, 2, 3, 4, 5},
			startKeyspaceID: 2,
			endKeyspaceID:   4,
			expectedOld:     []uint32{0, 1, 5},
			expectedNew:     []uint32{2, 3, 4},
		},
		{
			old:             []uint32{0, 1, 2, 3, 4, 5},
			startKeyspaceID: 0,
			endKeyspaceID:   4,
			expectedOld:     []uint32{0, 5},
			expectedNew:     []uint32{1, 2, 3, 4},
		},
		{
			old:             []uint32{1, 2, 3, 4, 5},
			startKeyspaceID: 2,
			endKeyspaceID:   4,
			expectedOld:     []uint32{1, 5},
			expectedNew:     []uint32{2, 3, 4},
		},
		{
			old:             []uint32{1, 2, 3, 4, 5},
			startKeyspaceID: 5,
			endKeyspaceID:   6,
			expectedOld:     []uint32{1, 2, 3, 4},
			expectedNew:     []uint32{5},
		},
		{
			old:             []uint32{1, 2, 3, 4, 5},
			startKeyspaceID: 2,
			endKeyspaceID:   6,
			expectedOld:     []uint32{1},
			expectedNew:     []uint32{2, 3, 4, 5},
		},
		{
			old:             []uint32{1, 2, 3, 4, 5},
			startKeyspaceID: 1,
			endKeyspaceID:   1,
			expectedOld:     []uint32{2, 3, 4, 5},
			expectedNew:     []uint32{1},
		},
		{
			old:             []uint32{1, 2, 3, 4, 5},
			startKeyspaceID: 0,
			endKeyspaceID:   6,
			expectedOld:     []uint32{},
			expectedNew:     []uint32{1, 2, 3, 4, 5},
		},
		{
			old:             []uint32{1, 2, 3, 4, 5},
			startKeyspaceID: 7,
			endKeyspaceID:   10,
			err:             errs.ErrKeyspaceGroupWithEmptyKeyspace,
		},
		{
			old: []uint32{1, 2, 3, 4, 5},
			err: errs.ErrKeyspaceNotInKeyspaceGroup,
		},
	}
	for idx, testCase := range testCases {
		old, new, err := buildSplitKeyspaces(testCase.old, testCase.new, testCase.startKeyspaceID, testCase.endKeyspaceID)
		if testCase.err != nil {
			re.ErrorIs(testCase.err, err, "test case %d", idx)
		} else {
			re.NoError(err, "test case %d", idx)

			// Special handling for test case 5 which involves keyspace 0 protection
			expectedOld := testCase.expectedOld
			expectedNew := testCase.expectedNew
			if idx == 5 {
				// Test case 5: old=[0,1,2,3,4,5], start=0, end=4
				// In Classic mode: keyspace 0 is protected, so it stays in old group
				// In NextGen mode: keyspace 0 can move, so it goes to new group
				if kerneltype.IsNextGen() {
					// NextGen: keyspace 0 can move to new group
					expectedOld = []uint32{5}
					expectedNew = []uint32{0, 1, 2, 3, 4}
				} else {
					// Classic: keyspace 0 is protected, stays in old group
					expectedOld = []uint32{0, 5}
					expectedNew = []uint32{1, 2, 3, 4}
				}
			}

			re.Equal(expectedOld, old, "test case %d", idx)
			re.Equal(expectedNew, new, "test case %d", idx)
		}
	}
}

func savePatrolTestKeyspaceGroups(
	ctx context.Context,
	t require.TestingT,
	store *endpoint.StorageEndpoint,
	groups ...*endpoint.KeyspaceGroup,
) {
	require.NoError(t, store.RunInTxn(ctx, func(txn kv.Txn) error {
		for _, group := range groups {
			if err := store.SaveKeyspaceGroup(txn, group); err != nil {
				return err
			}
		}
		return nil
	}))
}

func testKeyspaceGroupMembers() []endpoint.KeyspaceGroupMember {
	return make([]endpoint.KeyspaceGroupMember, mcs.DefaultKeyspaceGroupReplicaCount)
}

func buildSequentialKeyspaces(start uint32, count int) []uint32 {
	keyspaces := make([]uint32, 0, count)
	for i := range count {
		keyspaces = append(keyspaces, start+uint32(i))
	}
	return keyspaces
}

// TestDoPatrolKeyspaceGroupSizeForAutoSplit tests the auto-split patrol logic:
// when a group's keyspace count exceeds the default threshold (40k),
// it splits about half of the keyspaces into a new group.
func (suite *keyspaceGroupTestSuite) TestDoPatrolKeyspaceGroupSizeForAutoSplit() {
	re := suite.Require()
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	kgm := NewKeyspaceGroupManager(suite.ctx, store, nil)
	// Bootstrap the manager so the in-memory group index is initialized before the patrol
	// calls SplitKeyspaceGroupByID.
	re.NoError(kgm.Bootstrap(suite.ctx))
	// Build a keyspace list that is exactly one element above the default split threshold,
	// so this test validates the current production default instead of a failpoint override.
	keyspaces := make([]uint32, 0, defaultKeyspaceCountSplitThreshold+1)
	for i := 0; i <= defaultKeyspaceCountSplitThreshold; i++ {
		keyspaces = append(keyspaces, uint32(i))
	}

	// Overwrite the default keyspace group with enough keyspaces to trigger auto-split.
	err := store.RunInTxn(suite.ctx, func(txn kv.Txn) error {
		kg := &endpoint.KeyspaceGroup{
			ID:        constant.DefaultKeyspaceGroupID,
			UserKind:  endpoint.Basic.String(),
			Keyspaces: keyspaces,
			Members:   make([]endpoint.KeyspaceGroupMember, mcs.DefaultKeyspaceGroupReplicaCount),
		}
		return store.SaveKeyspaceGroup(txn, kg)
	})
	re.NoError(err)

	// Run one round of patrol; should split group 0 into 0 and 1.
	kgm.doPatrolKeyspaceGroupSizeForAutoSplit(suite.ctx)
	kg0, err := kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(kg0)
	// The patrol uses splitIdx := count / 2, so with 40001 keyspaces the source keeps 20000
	// and the target receives the remaining 20001.
	re.Len(kg0.Keyspaces, defaultKeyspaceCountSplitThreshold/2)
	kg1, err := kgm.GetKeyspaceGroupByID(1)
	re.NoError(err)
	re.NotNil(kg1)
	// Assert exact ordering as well, to verify the patrol moves the tail half of the slice.
	re.Len(kg1.Keyspaces, defaultKeyspaceCountSplitThreshold/2+1)
	re.Equal(keyspaces[:defaultKeyspaceCountSplitThreshold/2], kg0.Keyspaces)
	re.Equal(keyspaces[defaultKeyspaceCountSplitThreshold/2:], kg1.Keyspaces)
	re.True(kg1.IsSplitTarget())
	re.Equal(constant.DefaultKeyspaceGroupID, kg1.SplitSource())
}

func (suite *keyspaceGroupTestSuite) TestDoPatrolKeyspaceGroupSizeForAutoSplitBelowThreshold() {
	re := suite.Require()
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	keyspaces := buildSequentialKeyspaces(0, defaultKeyspaceCountSplitThreshold)
	savePatrolTestKeyspaceGroups(suite.ctx, suite.T(), store, &endpoint.KeyspaceGroup{
		ID:        constant.DefaultKeyspaceGroupID,
		UserKind:  endpoint.Basic.String(),
		Keyspaces: keyspaces,
		Members:   testKeyspaceGroupMembers(),
	})

	kgm := NewKeyspaceGroupManager(suite.ctx, store, nil)
	re.NoError(kgm.Bootstrap(suite.ctx))

	kgm.doPatrolKeyspaceGroupSizeForAutoSplit(suite.ctx)

	kg0, err := kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(kg0)
	re.Equal(keyspaces, kg0.Keyspaces)
	kg1, err := kgm.GetKeyspaceGroupByID(1)
	re.NoError(err)
	re.Nil(kg1)
}

func (suite *keyspaceGroupTestSuite) TestDoPatrolKeyspaceGroupSizeForAutoSplitSkipsSplittingAndMergingGroups() {
	re := suite.Require()
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	splittingKeyspaces := buildSequentialKeyspaces(0, defaultKeyspaceCountSplitThreshold+1)
	mergingKeyspaces := buildSequentialKeyspaces(100000, defaultKeyspaceCountSplitThreshold+1)
	eligibleKeyspaces := buildSequentialKeyspaces(200000, defaultKeyspaceCountSplitThreshold+1)
	savePatrolTestKeyspaceGroups(
		suite.ctx,
		suite.T(),
		store,
		&endpoint.KeyspaceGroup{
			ID:         constant.DefaultKeyspaceGroupID,
			UserKind:   endpoint.Basic.String(),
			Keyspaces:  splittingKeyspaces,
			Members:    testKeyspaceGroupMembers(),
			SplitState: &endpoint.SplitState{SplitSource: constant.DefaultKeyspaceGroupID},
		},
		&endpoint.KeyspaceGroup{
			ID:         1,
			UserKind:   endpoint.Standard.String(),
			Keyspaces:  mergingKeyspaces,
			Members:    testKeyspaceGroupMembers(),
			MergeState: &endpoint.MergeState{MergeList: []uint32{1}},
		},
		&endpoint.KeyspaceGroup{
			ID:        2,
			UserKind:  endpoint.Standard.String(),
			Keyspaces: eligibleKeyspaces,
			Members:   testKeyspaceGroupMembers(),
		},
	)

	kgm := NewKeyspaceGroupManager(suite.ctx, store, nil)
	re.NoError(kgm.Bootstrap(suite.ctx))

	kgm.doPatrolKeyspaceGroupSizeForAutoSplit(suite.ctx)

	kg0, err := kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(kg0)
	re.Equal(splittingKeyspaces, kg0.Keyspaces)
	re.True(kg0.IsSplitting())

	kg1, err := kgm.GetKeyspaceGroupByID(1)
	re.NoError(err)
	re.NotNil(kg1)
	re.Equal(mergingKeyspaces, kg1.Keyspaces)
	re.True(kg1.IsMerging())

	kg2, err := kgm.GetKeyspaceGroupByID(2)
	re.NoError(err)
	re.NotNil(kg2)
	re.Equal(eligibleKeyspaces[:defaultKeyspaceCountSplitThreshold/2], kg2.Keyspaces)
	re.True(kg2.IsSplitSource())

	kg3, err := kgm.GetKeyspaceGroupByID(3)
	re.NoError(err)
	re.NotNil(kg3)
	re.Equal(eligibleKeyspaces[defaultKeyspaceCountSplitThreshold/2:], kg3.Keyspaces)
	re.True(kg3.IsSplitTarget())
	re.Equal(uint32(2), kg3.SplitSource())
}

func (suite *keyspaceGroupTestSuite) TestDoPatrolKeyspaceGroupSizeForAutoSplitPrefersLargerGroups() {
	re := suite.Require()
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	// Arrange two eligible groups in ascending ID order, but make the larger one
	// sit behind the smaller one in storage so the patrol has to sort by size first.
	smallerKeyspaces := buildSequentialKeyspaces(0, defaultKeyspaceCountSplitThreshold+1)
	largerKeyspaces := buildSequentialKeyspaces(100000, defaultKeyspaceCountSplitThreshold+2)
	savePatrolTestKeyspaceGroups(
		suite.ctx,
		suite.T(),
		store,
		&endpoint.KeyspaceGroup{
			ID:        constant.DefaultKeyspaceGroupID,
			UserKind:  endpoint.Basic.String(),
			Keyspaces: smallerKeyspaces,
			Members:   testKeyspaceGroupMembers(),
		},
		&endpoint.KeyspaceGroup{
			ID:        1,
			UserKind:  endpoint.Standard.String(),
			Keyspaces: largerKeyspaces,
			Members:   testKeyspaceGroupMembers(),
		},
	)

	kgm := NewKeyspaceGroupManager(suite.ctx, store, nil)
	re.NoError(kgm.Bootstrap(suite.ctx))

	kgm.doPatrolKeyspaceGroupSizeForAutoSplit(suite.ctx)

	// The smaller group should remain untouched because the larger group is split first.
	kg0, err := kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(kg0)
	re.Equal(smallerKeyspaces, kg0.Keyspaces)
	re.False(kg0.IsSplitting())

	// The larger group is the one that gets split in this patrol round.
	kg1, err := kgm.GetKeyspaceGroupByID(1)
	re.NoError(err)
	re.NotNil(kg1)
	expectedSplitIdx := (defaultKeyspaceCountSplitThreshold + 2) / 2
	re.Equal(largerKeyspaces[:expectedSplitIdx], kg1.Keyspaces)
	re.True(kg1.IsSplitSource())

	kg2, err := kgm.GetKeyspaceGroupByID(2)
	re.NoError(err)
	re.NotNil(kg2)
	re.Equal(largerKeyspaces[expectedSplitIdx:], kg2.Keyspaces)
	re.True(kg2.IsSplitTarget())
	re.Equal(uint32(1), kg2.SplitSource())
}

func TestFindNextAvailableKeyspaceGroupID(t *testing.T) {
	cases := []struct {
		name     string
		maxCount uint32
		groupIDs []uint32
		mergeIDs []uint32
		wantID   uint32
		wantOK   bool
	}{
		{
			name:     "first gap after sequential ids",
			maxCount: 4096,
			groupIDs: []uint32{0, 1, 2, 3, 4, 4095},
			wantID:   5,
			wantOK:   true,
		},
		{
			name:     "smallest gap in sparse ids",
			maxCount: 4096,
			groupIDs: []uint32{0, 1, 2, 5},
			wantID:   3,
			wantOK:   true,
		},
		{
			name:     "next after max sequential id",
			maxCount: 6,
			groupIDs: []uint32{0, 1, 2},
			wantID:   3,
			wantOK:   true,
		},
		{
			name:     "skip merging source ids",
			maxCount: 6,
			groupIDs: []uint32{0, 3},
			mergeIDs: []uint32{1, 2},
			wantID:   4,
			wantOK:   true,
		},
		{
			name:     "all ids taken",
			maxCount: 6,
			groupIDs: []uint32{0, 1, 2, 3, 4, 5},
			wantOK:   false,
		},
		{
			name:     "invalid max count",
			maxCount: 1,
			groupIDs: []uint32{0},
			wantOK:   false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			groups := make([]*endpoint.KeyspaceGroup, 0, len(tc.groupIDs))
			for _, id := range tc.groupIDs {
				groups = append(groups, &endpoint.KeyspaceGroup{ID: id})
			}
			if len(tc.mergeIDs) > 0 {
				groups[0].MergeState = &endpoint.MergeState{MergeList: tc.mergeIDs}
			}
			gotID, gotOK := findNextAvailableKeyspaceGroupID(groups, tc.maxCount)
			require.Equal(t, tc.wantOK, gotOK)
			if tc.wantOK {
				require.Equal(t, tc.wantID, gotID)
			}
		})
	}
}

func (suite *keyspaceGroupTestSuite) TestDoPatrolKeyspaceGroupSizeForAutoSplitUsesSmallestAvailableTargetID() {
	re := suite.Require()
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	keyspaces := buildSequentialKeyspaces(0, defaultKeyspaceCountSplitThreshold+1)
	savePatrolTestKeyspaceGroups(
		suite.ctx,
		suite.T(),
		store,
		&endpoint.KeyspaceGroup{
			ID:        constant.DefaultKeyspaceGroupID,
			UserKind:  endpoint.Basic.String(),
			Keyspaces: keyspaces,
			Members:   testKeyspaceGroupMembers(),
		},
		&endpoint.KeyspaceGroup{
			ID:        2,
			UserKind:  endpoint.Standard.String(),
			Keyspaces: []uint32{102},
			Members:   testKeyspaceGroupMembers(),
			MergeState: &endpoint.MergeState{
				MergeList: []uint32{1},
			},
		},
		&endpoint.KeyspaceGroup{
			ID:        3,
			UserKind:  endpoint.Standard.String(),
			Keyspaces: []uint32{103},
			Members:   testKeyspaceGroupMembers(),
		},
		&endpoint.KeyspaceGroup{
			ID:        4,
			UserKind:  endpoint.Standard.String(),
			Keyspaces: []uint32{104},
			Members:   testKeyspaceGroupMembers(),
		},
		&endpoint.KeyspaceGroup{
			ID:        mcs.MaxKeyspaceGroupCountInUse - 1,
			UserKind:  endpoint.Standard.String(),
			Keyspaces: []uint32{105},
			Members:   testKeyspaceGroupMembers(),
		},
	)

	kgm := NewKeyspaceGroupManager(suite.ctx, store, nil)
	re.NoError(kgm.Bootstrap(suite.ctx))

	kgm.doPatrolKeyspaceGroupSizeForAutoSplit(suite.ctx)

	kg1, err := kgm.GetKeyspaceGroupByID(1)
	re.NoError(err)
	re.Nil(kg1)
	kg5, err := kgm.GetKeyspaceGroupByID(5)
	re.NoError(err)
	re.NotNil(kg5)
	re.True(kg5.IsSplitTarget())
	re.Equal(constant.DefaultKeyspaceGroupID, kg5.SplitSource())
}

func (suite *keyspaceGroupTestSuite) TestDoPatrolKeyspaceGroupSizeForAutoSplitSkipsWhenNoAvailableTargetID() {
	re := suite.Require()
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	keyspaces := buildSequentialKeyspaces(0, defaultKeyspaceCountSplitThreshold+1)
	groups := make([]*endpoint.KeyspaceGroup, 0, mcs.MaxKeyspaceGroupCountInUse)
	groups = append(groups, &endpoint.KeyspaceGroup{
		ID:        constant.DefaultKeyspaceGroupID,
		UserKind:  endpoint.Basic.String(),
		Keyspaces: keyspaces,
		Members:   testKeyspaceGroupMembers(),
	})
	for id := uint32(1); id < mcs.MaxKeyspaceGroupCountInUse; id++ {
		groups = append(groups, &endpoint.KeyspaceGroup{
			ID:        id,
			UserKind:  endpoint.Standard.String(),
			Keyspaces: []uint32{id + 1000},
			Members:   testKeyspaceGroupMembers(),
		})
	}
	savePatrolTestKeyspaceGroups(suite.ctx, suite.T(), store, groups...)

	kgm := NewKeyspaceGroupManager(suite.ctx, store, nil)
	re.NoError(kgm.Bootstrap(suite.ctx))

	kgm.doPatrolKeyspaceGroupSizeForAutoSplit(suite.ctx)

	kg0, err := kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(kg0)
	re.Equal(keyspaces, kg0.Keyspaces)
	re.False(kg0.IsSplitting())
}

func (suite *keyspaceGroupTestSuite) TestDoPatrolKeyspaceGroupSizeForAutoSplitSkipsWhenNoKeyspacesToMove() {
	re := suite.Require()
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	// Use a synthetic malformed state to cover the defensive branch where the tail half
	// contains only protected bootstrap/system keyspace entries, so there is nothing valid to move.
	keyspaces := make([]uint32, 0, defaultKeyspaceCountSplitThreshold+1)
	keyspaces = append(keyspaces, buildSequentialKeyspaces(1, defaultKeyspaceCountSplitThreshold/2)...)
	tail := make([]uint32, defaultKeyspaceCountSplitThreshold/2+1)
	for i := range tail {
		tail[i] = GetBootstrapKeyspaceID()
	}
	keyspaces = append(keyspaces, tail...)
	savePatrolTestKeyspaceGroups(suite.ctx, suite.T(), store, &endpoint.KeyspaceGroup{
		ID:        constant.DefaultKeyspaceGroupID,
		UserKind:  endpoint.Basic.String(),
		Keyspaces: keyspaces,
		Members:   testKeyspaceGroupMembers(),
	})

	kgm := NewKeyspaceGroupManager(suite.ctx, store, nil)
	re.NoError(kgm.Bootstrap(suite.ctx))

	kgm.doPatrolKeyspaceGroupSizeForAutoSplit(suite.ctx)

	kg0, err := kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(kg0)
	re.Equal(keyspaces, kg0.Keyspaces)
	kg1, err := kgm.GetKeyspaceGroupByID(1)
	re.NoError(err)
	re.Nil(kg1)
}

func (suite *keyspaceGroupTestSuite) TestDoPatrolKeyspaceGroupSizeForAutoSplitSkipsUnderReplicatedGroups() {
	re := suite.Require()
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	// The first group exceeds the split threshold but is intentionally short on replicas.
	// The second group is eligible, so the patrol should skip the first and continue.
	underReplicatedKeyspaces := buildSequentialKeyspaces(0, defaultKeyspaceCountSplitThreshold+1)
	eligibleKeyspaces := buildSequentialKeyspaces(100000, defaultKeyspaceCountSplitThreshold+1)
	savePatrolTestKeyspaceGroups(
		suite.ctx,
		suite.T(),
		store,
		&endpoint.KeyspaceGroup{
			ID:        constant.DefaultKeyspaceGroupID,
			UserKind:  endpoint.Basic.String(),
			Keyspaces: underReplicatedKeyspaces,
			Members:   make([]endpoint.KeyspaceGroupMember, mcs.DefaultKeyspaceGroupReplicaCount-1),
		},
		&endpoint.KeyspaceGroup{
			ID:        1,
			UserKind:  endpoint.Standard.String(),
			Keyspaces: eligibleKeyspaces,
			Members:   testKeyspaceGroupMembers(),
		},
	)

	kgm := NewKeyspaceGroupManager(suite.ctx, store, nil)
	re.NoError(kgm.Bootstrap(suite.ctx))

	kgm.doPatrolKeyspaceGroupSizeForAutoSplit(suite.ctx)

	// The under-replicated source group must be left untouched.
	kg0, err := kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(kg0)
	re.Equal(underReplicatedKeyspaces, kg0.Keyspaces)
	re.False(kg0.IsSplitting())

	// A later eligible group should still be auto-split in the same patrol round.
	kg1, err := kgm.GetKeyspaceGroupByID(1)
	re.NoError(err)
	re.NotNil(kg1)
	expectedSplitIdx := (defaultKeyspaceCountSplitThreshold + 1) / 2
	re.Equal(eligibleKeyspaces[:expectedSplitIdx], kg1.Keyspaces)
	re.True(kg1.IsSplitSource())

	kg2, err := kgm.GetKeyspaceGroupByID(2)
	re.NoError(err)
	re.NotNil(kg2)
	re.Equal(eligibleKeyspaces[expectedSplitIdx:], kg2.Keyspaces)
	re.True(kg2.IsSplitTarget())
	re.Equal(uint32(1), kg2.SplitSource())
}

func (suite *keyspaceGroupTestSuite) TestDoPatrolKeyspaceGroupSizeForAutoSplitRespectsCanceledContext() {
	re := suite.Require()
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	keyspaces := buildSequentialKeyspaces(0, defaultKeyspaceCountSplitThreshold+1)
	savePatrolTestKeyspaceGroups(suite.ctx, suite.T(), store, &endpoint.KeyspaceGroup{
		ID:        constant.DefaultKeyspaceGroupID,
		UserKind:  endpoint.Basic.String(),
		Keyspaces: keyspaces,
		Members:   testKeyspaceGroupMembers(),
	})

	kgm := NewKeyspaceGroupManager(suite.ctx, store, nil)
	re.NoError(kgm.Bootstrap(suite.ctx))

	ctx, cancel := context.WithCancel(suite.ctx)
	cancel()

	kgm.doPatrolKeyspaceGroupSizeForAutoSplit(ctx)

	kg0, err := kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(kg0)
	re.Equal(keyspaces, kg0.Keyspaces)
	kg1, err := kgm.GetKeyspaceGroupByID(1)
	re.NoError(err)
	re.Nil(kg1)
}

func TestParsePrimaryName(t *testing.T) {
	re := require.New(t)
	testCases := []struct {
		name     string
		expected string
	}{
		{"127.0.0.1:2379-00000", "127.0.0.1:2379"},
		{"http://127.0.0.1:2379-10000", "http://127.0.0.1:2379"},
		{"https://127.0.0.1:2379-00001", "https://127.0.0.1:2379"},
		{"http://[::1]:2379-00002", "http://[::1]:2379"},
		{"https://[::1]:2379-00003", "https://[::1]:2379"},
		{"https://a-b-c-d-e-f-g:2379-00004", "https://a-b-c-d-e-f-g:2379"},
		{"https://pd-tso-server-0.tso-service.tidb-serverless.svc:2379-00002", "https://pd-tso-server-0.tso-service.tidb-serverless.svc:2379"},
		{"http://pd-tso-server-0.tso-service.tidb-serverless.svc:2379-00002", "http://pd-tso-server-0.tso-service.tidb-serverless.svc:2379"},
		{"pd-tso-server-0.tso-service.tidb-serverless.svc:2379-00000", "pd-tso-server-0.tso-service.tidb-serverless.svc:2379"},
	}
	for _, tc := range testCases {
		re.Equal(tc.expected, parsePrimaryName(tc.name))
	}
}
