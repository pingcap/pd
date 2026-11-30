// Copyright 2022 TiKV Project Authors.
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
	"maps"
	"math"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"
	"google.golang.org/grpc"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/mock/mockid"
	sc "github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

const (
	testConfig  = "test config"
	testConfig1 = "config_entry_1"
	testConfig2 = "config_entry_2"
)

type keyspaceTestSuite struct {
	suite.Suite
	ctx     context.Context
	cancel  context.CancelFunc
	manager *Manager
}

func TestKeyspaceTestSuite(t *testing.T) {
	suite.Run(t, new(keyspaceTestSuite))
}

type mockConfig struct {
	PreAlloc                 []string
	WaitRegionSplit          bool
	WaitRegionSplitTimeout   typeutil.Duration
	CheckRegionSplitInterval typeutil.Duration
	// MetaServiceGroups is used to mock the meta-service groups for keyspace assignment.
	MetaServiceGroups map[string]string
}

func (m *mockConfig) GetPreAlloc() []string {
	return m.PreAlloc
}

func (m *mockConfig) ToWaitRegionSplit() bool {
	return m.WaitRegionSplit
}

func (m *mockConfig) GetWaitRegionSplitTimeout() time.Duration {
	return m.WaitRegionSplitTimeout.Duration
}

func (m *mockConfig) GetCheckRegionSplitInterval() time.Duration {
	return m.CheckRegionSplitInterval.Duration
}

func (m *mockConfig) SetMetaServiceGroups(metaServiceGroups map[string]string) {
	m.MetaServiceGroups = metaServiceGroups
}

func (m *mockConfig) GetMetaServiceGroups() map[string]string {
	return m.MetaServiceGroups
}

func (suite *keyspaceTestSuite) SetupTest() {
	re := suite.Require()
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	allocator := mockid.NewIDAllocator()
	kgm := NewKeyspaceGroupManager(suite.ctx, store, nil)
	suite.manager = NewKeyspaceManager(suite.ctx, store, nil, allocator, &mockConfig{}, kgm, nil)
	re.NoError(kgm.Bootstrap(suite.ctx))
	re.NoError(suite.manager.Bootstrap())
}

func (suite *keyspaceTestSuite) TearDownTest() {
	suite.cancel()
}

func (suite *keyspaceTestSuite) SetupSuite() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
}

func (suite *keyspaceTestSuite) TearDownSuite() {
	re := suite.Require()
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion"))
}

func makeCreateKeyspaceRequests(count int) []*CreateKeyspaceRequest {
	now := time.Now().Unix()
	requests := make([]*CreateKeyspaceRequest, count)
	for i := range count {
		requests[i] = &CreateKeyspaceRequest{
			Name: fmt.Sprintf("test_keyspace_%d", i),
			Config: map[string]string{
				testConfig1: "100",
				testConfig2: "200",
			},
			CreateTime: now,
		}
	}
	return requests
}

func (suite *keyspaceTestSuite) TestCreateKeyspace() {
	re := suite.Require()
	manager := suite.manager
	requests := makeCreateKeyspaceRequests(10)

	for i, request := range requests {
		created, err := manager.CreateKeyspace(request)
		re.NoError(err)
		re.Equal(uint32(i+1), created.GetId())
		checkCreateRequest(re, request, created)

		name, err := manager.GetKeyspaceNameByID(created.GetId())
		re.NoError(err)
		re.Equal(created.Name, name)

		name, err = manager.GetEnabledKeyspaceNameByID(created.GetId())
		re.NoError(err)
		re.Equal(created.Name, name)

		loaded, err := manager.LoadKeyspace(request.Name)
		re.NoError(err)
		re.Equal(uint32(i+1), loaded.GetId())
		checkCreateRequest(re, request, loaded)

		loaded, err = manager.LoadKeyspaceByID(created.GetId())
		re.NoError(err)
		re.Equal(loaded.Name, request.Name)
		checkCreateRequest(re, request, loaded)
	}

	// Create a keyspace with existing name must return error.
	_, err := manager.CreateKeyspace(requests[0])
	re.Error(err)

	// Create a keyspace with empty name must return error.
	_, err = manager.CreateKeyspace(&CreateKeyspaceRequest{Name: ""})
	re.Error(err)
}

// getCreateKeyspaceStepCounts gathers metrics and returns the observation count per step
// for the create_keyspace_step_duration_seconds histogram.
func getCreateKeyspaceStepCounts(re *require.Assertions) map[string]uint64 {
	metrics, err := prometheus.DefaultGatherer.Gather()
	re.NoError(err)
	const countMetricName = "pd_keyspace_create_keyspace_step_duration_seconds"
	counts := make(map[string]uint64)
	for _, mf := range metrics {
		if mf.GetName() != countMetricName {
			continue
		}
		for _, m := range mf.GetMetric() {
			var step string
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "step" {
					step = lp.GetValue()
					break
				}
			}
			if step != "" && m.GetHistogram() != nil {
				counts[step] = m.GetHistogram().GetSampleCount()
			}
		}
		break
	}
	return counts
}

// expectedCreateKeyspaceSteps returns the ordered list of step names that recordStep should record
// for one successful CreateKeyspace. Must match metrics.go and keyspace.go CreateKeyspace flow.
func expectedCreateKeyspaceSteps() []string {
	return []string{
		StepAllocateID,
		StepGetConfig,
		StepSaveKeyspaceMeta,
		StepSplitRegion,
		StepEnableKeyspace,
		StepTotal,
	}
}

func (suite *keyspaceTestSuite) TestCreateKeyspaceMetrics() {
	re := suite.Require()
	manager := suite.manager
	expectedSteps := expectedCreateKeyspaceSteps()

	before := getCreateKeyspaceStepCounts(re)

	req := &CreateKeyspaceRequest{
		Name:       "test_ks_metrics",
		CreateTime: time.Now().Unix(),
		Config: map[string]string{
			testConfig1: "100",
			testConfig2: "200",
		},
	}
	_, err := manager.CreateKeyspace(req)
	re.NoError(err)

	after := getCreateKeyspaceStepCounts(re)
	for _, step := range expectedSteps {
		re.Contains(after, step, "metric should have step %q", step)
		re.Equal(before[step]+1, after[step], "step %q should be observed once", step)
	}
	re.NotContains(after, StepUpdateKeyspaceGroup)
}

func makeCreateKeyspaceByIDRequests(count int) []*CreateKeyspaceByIDRequest {
	now := time.Now().Unix()
	requests := make([]*CreateKeyspaceByIDRequest, count)
	for i := range count {
		id := uint32(i + 1)
		requests[i] = &CreateKeyspaceByIDRequest{
			ID:   &id,
			Name: strconv.FormatUint(uint64(id), 10),
			Config: map[string]string{
				testConfig1: "100",
				testConfig2: "200",
			},
			CreateTime: now,
		}
	}
	return requests
}

func (suite *keyspaceTestSuite) TestCreateKeyspaceByID() {
	re := suite.Require()
	manager := suite.manager
	requests := makeCreateKeyspaceByIDRequests(10)

	for i, request := range requests {
		created, err := manager.CreateKeyspaceByID(request)
		re.NoError(err)
		id := i + 1
		re.Equal(uint32(id), created.GetId())
		re.Equal(strconv.Itoa(id), created.Name)
		checkCreateByIDRequest(re, request, created)

		loaded, err := manager.LoadKeyspaceByID(*request.ID)
		re.NoError(err)
		checkCreateByIDRequest(re, request, loaded)

		loaded, err = manager.LoadKeyspaceByID(created.GetId())
		re.NoError(err)
		checkCreateByIDRequest(re, request, loaded)
	}

	// Create a keyspace with existing ID must return error.
	_, err := manager.CreateKeyspaceByID(requests[0])
	re.Error(err)

	// Create a keyspace with existing name must return error.
	*requests[0].ID = 100
	_, err = manager.CreateKeyspaceByID(requests[0])
	re.Error(err)

	// Create a keyspace with empty id must return error.
	_, err = manager.CreateKeyspaceByID(&CreateKeyspaceByIDRequest{})
	re.Error(err)

	// Create a keyspace with empty name must return error.
	id := uint32(100)
	_, err = manager.CreateKeyspaceByID(&CreateKeyspaceByIDRequest{ID: &id, Name: ""})
	re.Error(err)
}

type keyspaceLabelerCluster struct {
	core.ClusterInformer
	*labeler.RegionLabeler
	onGetRegionLabeler func()
}

func (*keyspaceLabelerCluster) GetSharedConfig() sc.SharedConfigProvider { return nil }

func (c *keyspaceLabelerCluster) GetRegionLabeler() *labeler.RegionLabeler {
	if c.onGetRegionLabeler != nil {
		c.onGetRegionLabeler()
	}
	return c.RegionLabeler
}

func (suite *keyspaceTestSuite) TestCreateKeyspaceCommitTimeout() {
	const skipSplit = "github.com/tikv/pd/pkg/keyspace/skipSplitRegion"
	suite.Require().NoError(failpoint.Disable(skipSplit))
	suite.T().Cleanup(func() { suite.Require().NoError(failpoint.Enable(skipSplit, "return(true)")) })

	for i, tc := range []struct {
		name         string
		splitWait    bool
		pointReadErr bool
		beforeErr    error
		conflicts    int
		wantErr      error
	}{
		{name: "enablement", wantErr: context.DeadlineExceeded},
		{name: "enablement-confirmed-by-rollback", pointReadErr: true, wantErr: context.DeadlineExceeded},
		{name: "rollback", splitWait: true, wantErr: errs.ErrRegionSplitTimeout},
		{name: "rollback-with-failed-confirmation", splitWait: true, pointReadErr: true, wantErr: errs.ErrRegionSplitTimeout},
		{name: "rollback-before-commit", splitWait: true, beforeErr: context.DeadlineExceeded, wantErr: errs.ErrRegionSplitTimeout},
		{name: "rollback-conflict", splitWait: true, conflicts: 1, wantErr: errs.ErrRegionSplitTimeout},
		{name: "rollback-conflicts-exhausted", splitWait: true, conflicts: 3, wantErr: errs.ErrRegionSplitTimeout},
	} {
		suite.Run(tc.name, func() {
			re, ctx, manager := suite.Require(), suite.ctx, suite.manager
			storage := manager.store.(*endpoint.StorageEndpoint)
			pointReads := 0
			store := &keyspaceStorageWithCommitHook{KeyspaceStorage: &revisionedKeyspaceStorage{
				KeyspaceStorage: storage,
				load: func(_ context.Context, id uint32) (*keyspacepb.KeyspaceMeta, int64, error) {
					pointReads++
					if tc.pointReadErr {
						return nil, 0, context.DeadlineExceeded
					}
					// The in-memory test store does not expose revisions.
					meta, err := storage.LoadKeyspaceMeta(storage.Base, id)
					return meta, 0, err
				},
			}}
			manager.store = store
			defer func() { manager.store = storage }()
			metaGroup := tc.name
			manager.mgm = NewMetaServiceGroupManager(storage, map[string]string{metaGroup: "addr1"}, nil)
			defer func() { re.NoError(manager.mgm.Close()); manager.mgm = nil }()
			re.NoError(manager.mgm.PatchStatus(ctx, metaGroup, &MetaServiceGroupStatusPatch{Enabled: new(true)}))

			regionLabeler, err := labeler.NewRegionLabeler(ctx, storage, time.Hour)
			re.NoError(err)
			manager.config = &mockConfig{
				WaitRegionSplit:          tc.splitWait,
				CheckRegionSplitInterval: typeutil.NewDuration(time.Hour),
			}
			id := uint32(i + 1)
			ruleID := getRegionLabelID(id)
			attempts := 0
			manager.cluster = &keyspaceLabelerCluster{
				RegionLabeler: regionLabeler,
				onGetRegionLabeler: func() {
					state, err := manager.GetKeyspaceStateByID(id)
					re.NoError(err)
					re.Equal(keyspacepb.KeyspaceState_DISABLED, state)
					_, cached := manager.cache.getKeyspaceByID(id)
					re.True(cached)
					if tc.conflicts > 0 || tc.beforeErr != nil {
						store.beforeCommit = func() error {
							attempts++
							re.NotNil(regionLabeler.GetLabelRule(ruleID))
							if attempts <= tc.conflicts {
								return errs.ErrEtcdTxnConflict.FastGenByArgs()
							}
							return tc.beforeErr
						}
						return
					}
					store.afterCommit = func() error {
						re.NotNil(regionLabeler.GetLabelRule(ruleID))
						// A secondary commit RPC would also time out. Recovery must use a point read.
						store.beforeCommit = func() error {
							attempts++
							if tc.pointReadErr && !tc.splitWait {
								re.Equal(1, pointReads)
								return nil
							}
							return context.DeadlineExceeded
						}
						return context.DeadlineExceeded
					}
				},
			}

			request := &CreateKeyspaceRequest{Name: fmt.Sprintf("timeout_%d", id)}
			_, err = manager.CreateKeyspace(request)
			re.ErrorIs(err, tc.wantErr)
			re.Nil(store.afterCommit)
			store.beforeCommit = nil
			switch {
			case tc.pointReadErr && !tc.splitWait:
				re.Equal(1, attempts)
			case tc.beforeErr != nil:
				re.Equal(1, attempts)
			case tc.conflicts == 1:
				re.Equal(2, attempts)
			default:
				re.Equal(tc.conflicts, attempts)
			}
			if tc.conflicts == 0 {
				re.Equal(1, pointReads)
			} else {
				re.Zero(pointReads)
			}
			stored, err := storage.LoadKeyspaceMeta(storage.Base, id)
			re.NoError(err)
			label, err := storage.Load(keypath.RegionLabelKeyPath(ruleID))
			re.NoError(err)
			counts, err := manager.mgm.GetAssignmentCounts(ctx)
			re.NoError(err)
			state, cached := manager.keyspaceStateLookup.Load(id)
			switch {
			case tc.beforeErr != nil || tc.conflicts == 3:
				re.True(cached)
				re.Equal(keyspacepb.KeyspaceState_DISABLED, state)
				re.NotNil(stored)
				re.Equal(keyspacepb.KeyspaceState_DISABLED, stored.GetState())
				loaded, err := manager.LoadKeyspace(request.Name)
				re.NoError(err)
				re.Equal(id, loaded.GetId())
				re.NotNil(regionLabeler.GetLabelRule(ruleID))
				re.NotEmpty(label)
				re.Equal(1, counts[metaGroup])
			case tc.splitWait:
				re.False(cached)
				_, cached = manager.cache.getKeyspaceByID(id)
				re.False(cached)
				_, err = manager.GetKeyspaceNameByID(id)
				re.ErrorIs(err, errs.ErrKeyspaceNotFound)
				if tc.pointReadErr {
					re.NotNil(regionLabeler.GetLabelRule(ruleID))
					re.NotEmpty(label)
				} else {
					re.Nil(regionLabeler.GetLabelRule(ruleID))
					re.Empty(label)
				}
				re.Nil(stored)
				_, err = manager.LoadKeyspace(request.Name)
				re.ErrorIs(err, errs.ErrKeyspaceNotFound)
				re.Zero(counts[metaGroup])
			default:
				re.True(cached)
				re.Equal(keyspacepb.KeyspaceState_ENABLED, state)
				loaded, ok := manager.cache.getKeyspaceByID(id)
				re.True(ok)
				re.Equal(keyspacepb.KeyspaceState_ENABLED, loaded.state)
				re.NotNil(stored)
				re.Equal(keyspacepb.KeyspaceState_ENABLED, stored.GetState())
				groupID, err := manager.kgm.GetGroupByKeyspaceID(id)
				re.NoError(err)
				re.Equal(constant.DefaultKeyspaceGroupID, groupID)
				group, err := manager.kgm.GetKeyspaceGroupByID(groupID)
				re.NoError(err)
				re.Contains(group.Keyspaces, id)
				re.Equal(1, counts[metaGroup])
				name, err := manager.GetEnabledKeyspaceNameByID(id)
				re.NoError(err)
				re.Equal(request.Name, name)
				re.NotNil(regionLabeler.GetLabelRule(ruleID))
				_, err = manager.CreateKeyspace(request)
				re.ErrorIs(err, errs.ErrKeyspaceExists)
			}
		})
	}
}

func (suite *keyspaceTestSuite) TestCreateKeyspaceWithTransitioningGroup() {
	re, ctx, manager := suite.Require(), suite.ctx, suite.manager
	kgm, store := manager.kgm, manager.store.(*endpoint.StorageEndpoint)
	regionLabeler, err := labeler.NewRegionLabeler(ctx, store, time.Hour)
	re.NoError(err)
	manager.cluster = &keyspaceLabelerCluster{RegionLabeler: regionLabeler}
	const skipSplit = "github.com/tikv/pd/pkg/keyspace/skipSplitRegion"
	re.NoError(failpoint.Disable(skipSplit))
	suite.T().Cleanup(func() { re.NoError(failpoint.Enable(skipSplit, "return(true)")) })
	const metaGroup, address = "meta-group", "addr1"
	manager.mgm = NewMetaServiceGroupManager(store, map[string]string{metaGroup: address}, nil)
	re.NoError(manager.mgm.PatchStatus(ctx, metaGroup, &MetaServiceGroupStatusPatch{Enabled: new(true)}))

	checkAssignments := func(want int) {
		counts, err := manager.mgm.GetAssignmentCounts(ctx)
		re.NoError(err)
		re.Equal(want, counts[metaGroup])
	}
	checkRemoved := func(name string, id uint32, assignments int) {
		rule := getRegionLabelID(id)
		re.Nil(regionLabeler.GetLabelRule(rule))
		for _, key := range []string{keypath.RegionLabelKeyPath(rule), keypath.KeyspaceIDPath(name), keypath.KeyspaceMetaPath(id)} {
			value, err := store.Load(key)
			re.NoError(err)
			re.Empty(value, key)
		}
		_, found := manager.cache.getKeyspaceByID(id)
		re.False(found)
		checkAssignments(assignments)
	}
	checkMembers := func(id uint32, members ...uint32) {
		group, err := kgm.GetKeyspaceGroupByID(id)
		re.NoError(err)
		re.ElementsMatch(members, group.Keyspaces)
	}
	saveGroup := func(group *endpoint.KeyspaceGroup) {
		kgm.Lock()
		defer kgm.Unlock()
		re.NoError(store.RunInTxn(ctx, func(txn kv.Txn) error { return store.SaveKeyspaceGroup(txn, group) }))
		kgm.putKeyspaceGroupToCacheLocked(group)
	}
	for i, tc := range []struct {
		name  string
		group *endpoint.KeyspaceGroup
		err   error
	}{
		{"split", &endpoint.KeyspaceGroup{ID: 10, UserKind: endpoint.Standard.String(), SplitState: &endpoint.SplitState{SplitSource: 10}}, errs.ErrKeyspaceGroupInSplit},
		{"merge", &endpoint.KeyspaceGroup{ID: 20, UserKind: endpoint.Enterprise.String(), MergeState: &endpoint.MergeState{MergeList: []uint32{21}}}, errs.ErrKeyspaceGroupInMerging},
	} {
		id, kind, before := tc.group.ID, tc.group.UserKind, 3*i
		saveGroup(tc.group)
		request := &CreateKeyspaceRequest{Name: "auto-" + tc.name, Config: map[string]string{UserKindKey: kind}, CreateTime: 123}
		explicitID := uint32(100 + i)
		byID := &CreateKeyspaceByIDRequest{ID: &explicitID, Name: "explicit-" + tc.name, Config: maps.Clone(request.Config), CreateTime: request.CreateTime}
		_, err := manager.CreateKeyspace(request)
		re.ErrorIs(err, tc.err)
		checkRemoved(request.Name, uint32(3*i+1), before)
		_, err = manager.CreateKeyspaceByID(byID)
		re.ErrorIs(err, tc.err)
		checkRemoved(byID.Name, explicitID, before)

		// Choose the smallest healthy group and break ties by group ID.
		healthyID := id + 2
		members := []uint32{id + 203, id + 204}
		re.NoError(kgm.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{
			{ID: id + 3, UserKind: kind, Keyspaces: []uint32{id + 205, id + 206}},
			{ID: id + 1, UserKind: kind, Keyspaces: []uint32{id + 200, id + 201, id + 202}},
			{ID: healthyID, UserKind: kind, Keyspaces: members},
		}))
		healthyRequest := &CreateKeyspaceRequest{Name: "healthy-" + tc.name, Config: map[string]string{UserKindKey: kind}, CreateTime: request.CreateTime}
		healthy, err := manager.CreateKeyspace(healthyRequest)
		re.NoError(err)
		checkCreateRequest(re, healthyRequest, healthy)
		re.Equal(strconv.Itoa(int(healthyID)), healthy.GetConfig()[TSOKeyspaceGroupIDKey])
		checkMembers(healthyID, append([]uint32{healthy.GetId()}, members...)...)
		checkAssignments(before + 1)

		saveGroup(&endpoint.KeyspaceGroup{ID: id, UserKind: kind})
		created, err := manager.CreateKeyspace(request)
		re.NoError(err)
		manager.rollbackKeyspaceCreation(created, regionLabeler)
		checkCreateRequest(re, request, created)
		createdByID, err := manager.CreateKeyspaceByID(byID)
		re.NoError(err)
		checkCreateByIDRequest(re, byID, createdByID)
		for _, meta := range []*keyspacepb.KeyspaceMeta{created, createdByID} {
			re.Equal(strconv.Itoa(int(id)), meta.GetConfig()[TSOKeyspaceGroupIDKey])
			re.NotNil(regionLabeler.GetLabelRule(getRegionLabelID(meta.GetId())))
			re.Equal(address, meta.GetConfig()[MetaServiceGroupAddressesKey])
			loaded, err := manager.LoadKeyspace(meta.GetName())
			re.NoError(err)
			re.Equal(meta, loaded)
		}
		checkMembers(id, created.GetId(), explicitID)
		checkAssignments(before + 3)
	}
}

func (suite *keyspaceTestSuite) TestCreateKeyspaceConcurrentWithGroupConfigUpdates() {
	re := suite.Require()
	manager := suite.manager
	moving, err := manager.CreateKeyspace(&CreateKeyspaceRequest{Name: "moving"})
	re.NoError(err)
	initialGroup := moving.GetConfig()[TSOKeyspaceGroupIDKey]
	re.NoError(manager.kgm.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{{ID: 10, UserKind: endpoint.Basic.String()}}))

	check := suite.Assert()
	var workers sync.WaitGroup
	defer workers.Wait()
	workers.Go(func() {
		for range 100 {
			for _, groupID := range []string{"10", initialGroup} {
				check.NoError(suite.updateTSOGroup(moving.GetName(), groupID))
			}
		}
	})
	for _, req := range makeCreateKeyspaceRequests(100) {
		_, err := manager.CreateKeyspace(req)
		re.NoError(err)
	}
	workers.Wait()
	groupID, err := manager.kgm.GetGroupByKeyspaceID(moving.GetId())
	re.NoError(err)
	re.Equal(initialGroup, strconv.FormatUint(uint64(groupID), 10))
}

// TestCreateKeyspaceNoIDLeak tests that repeated failed creation attempts
// do not waste IDs for both CreateKeyspace and CreateKeyspaceByID.
func (suite *keyspaceTestSuite) TestCreateKeyspaceNoIDLeak() {
	re := suite.Require()
	manager := suite.manager
	now := time.Now().Unix()

	// Test CreateKeyspace: repeated attempts with same name should not waste IDs.
	req := &CreateKeyspaceRequest{
		Name:       "test_no_leak",
		CreateTime: now,
		Config:     map[string]string{testConfig1: "100"},
	}
	first, err := manager.CreateKeyspace(req)
	re.NoError(err)
	re.Equal(uint32(1), first.GetId())

	// Attempt to create the same keyspace 5 times - should all fail without allocating IDs.
	config := map[string]string{testConfig1: "100"}
	duplicate := &CreateKeyspaceRequest{Name: req.Name, CreateTime: now, Config: maps.Clone(config)}
	for range 5 {
		_, err := manager.CreateKeyspace(duplicate)
		re.ErrorIs(err, errs.ErrKeyspaceExists)
		re.Equal(config, duplicate.Config)
	}

	// Next successful creation should get ID 2, not 7 (proving no ID leak).
	second, err := manager.CreateKeyspace(&CreateKeyspaceRequest{
		Name:       "test_no_leak_2",
		CreateTime: now,
		Config:     map[string]string{testConfig1: "100"},
	})
	re.NoError(err)
	re.Equal(uint32(2), second.GetId())

	// Test CreateKeyspaceByID: should reject duplicate name or ID early.
	id10 := uint32(10)
	_, err = manager.CreateKeyspaceByID(&CreateKeyspaceByIDRequest{
		ID:         &id10,
		Name:       "test_by_id",
		CreateTime: now,
		Config:     map[string]string{testConfig1: "100"},
	})
	re.NoError(err)

	// Duplicate name with different ID should fail.
	id11 := uint32(11)
	byName := &CreateKeyspaceByIDRequest{ID: &id11, Name: "test_by_id", CreateTime: now}
	for range 3 {
		_, err := manager.CreateKeyspaceByID(byName)
		re.ErrorIs(err, errs.ErrKeyspaceExists)
		re.Nil(byName.Config)
	}

	// Duplicate ID with different name should also fail.
	byID := &CreateKeyspaceByIDRequest{ID: &id10, Name: "test_different", CreateTime: now, Config: maps.Clone(config)}
	for range 3 {
		_, err := manager.CreateKeyspaceByID(byID)
		re.ErrorIs(err, errs.ErrKeyspaceExists)
		re.Equal(config, byID.Config)
	}

	// Next successful creation should get ID 3, not 14 (proving no ID leak).
	third, err := manager.CreateKeyspace(&CreateKeyspaceRequest{
		Name:       "test_no_leak_3",
		CreateTime: now,
		Config:     map[string]string{testConfig1: "100"},
	})
	re.NoError(err)
	re.Equal(uint32(3), third.GetId())
}

func makeMutations() []*Mutation {
	return []*Mutation{
		{
			Op:    OpPut,
			Key:   testConfig1,
			Value: "new val",
		},
		{
			Op:    OpPut,
			Key:   "new config",
			Value: "new val",
		},
		{
			Op:  OpDel,
			Key: testConfig2,
		},
	}
}

func (suite *keyspaceTestSuite) TestUpdateKeyspaceConfig() {
	re := suite.Require()
	manager := suite.manager
	requests := makeCreateKeyspaceRequests(5)
	mutations := makeMutations()
	for _, createRequest := range requests {
		_, err := manager.CreateKeyspace(createRequest)
		re.NoError(err)
		updated, err := manager.UpdateKeyspaceConfig(createRequest.Name, mutations)
		re.NoError(err)
		checkMutations(re, createRequest.Config, updated.Config, mutations)
		// Changing config of a ARCHIVED keyspace is not allowed.
		_, err = manager.UpdateKeyspaceState(createRequest.Name, keyspacepb.KeyspaceState_DISABLED, time.Now().Unix())
		re.NoError(err)
		_, err = manager.UpdateKeyspaceState(createRequest.Name, keyspacepb.KeyspaceState_ARCHIVED, time.Now().Unix())
		re.NoError(err)
		_, err = manager.UpdateKeyspaceConfig(createRequest.Name, mutations)
		re.Error(err)
	}
	// Changing config of bootstrap keyspace is allowed.
	bootstrapKeyspaceName := GetBootstrapKeyspaceName()
	updated, err := manager.UpdateKeyspaceConfig(bootstrapKeyspaceName, mutations)
	re.NoError(err)
	// remove auto filled fields
	delete(updated.Config, TSOKeyspaceGroupIDKey)
	delete(updated.Config, UserKindKey)
	delete(updated.Config, GCManagementType)
	delete(updated.Config, RegionBoundType)
	checkMutations(re, nil, updated.Config, mutations)
	// Normalizing a decimal group ID preserves membership, even after a split.
	kgm := manager.kgm
	kind := endpoint.Standard.String()
	re.NoError(kgm.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{{
		ID: 8, UserKind: kind,
		Members: make([]endpoint.KeyspaceGroupMember, mcs.DefaultKeyspaceGroupReplicaCount),
	}}))
	meta, err := manager.CreateKeyspace(&CreateKeyspaceRequest{Name: "split_keyspace", Config: map[string]string{UserKindKey: kind}})
	re.NoError(err)
	re.Equal("8", meta.GetConfig()[TSOKeyspaceGroupIDKey])
	id := meta.GetId()
	for _, memberships := range []map[uint32][]uint32{{8: {id}}, {8: nil, 9: {id}}} {
		meta.Config[TSOKeyspaceGroupIDKey] = "0008"
		re.NoError(manager.store.RunInTxn(suite.ctx, func(txn kv.Txn) error { return manager.store.SaveKeyspaceMeta(txn, meta) }))
		if len(memberships) > 1 {
			re.NoError(kgm.SplitKeyspaceGroupByID(8, 9, []uint32{id}))
			re.NoError(kgm.FinishSplitKeyspaceByID(9))
		}
		re.NoError(suite.updateTSOGroup(meta.GetName(), "0008"))
		loaded, err := manager.LoadKeyspace(meta.GetName())
		re.NoError(err)
		meta.Config[TSOKeyspaceGroupIDKey] = "8"
		re.Equal(meta, loaded)
		for groupID, keyspaces := range memberships {
			group, err := kgm.GetKeyspaceGroupByID(groupID)
			re.NoError(err)
			re.ElementsMatch(keyspaces, group.Keyspaces)
		}
	}
}

func (suite *keyspaceTestSuite) updateTSOGroup(name, groupID string) error {
	_, err := suite.manager.UpdateKeyspaceConfig(name, []*Mutation{{Op: OpPut, Key: TSOKeyspaceGroupIDKey, Value: groupID}})
	return err
}

func (suite *keyspaceTestSuite) TestUpdateKeyspaceConfigWithPreconditions() {
	re := suite.Require()
	manager := suite.manager

	ksName := "precond_test"
	_, err := manager.CreateKeyspace(&CreateKeyspaceRequest{
		Name:       ksName,
		Config:     map[string]string{},
		CreateTime: time.Now().Unix(),
	})
	re.NoError(err)

	currentKey := "current_file_id"
	nextKey := "next_file_id"

	// Expecting a missing key to exist should fail.
	expectedMissing := "1"
	_, err = manager.UpdateKeyspaceConfigWithPreconditions(ksName, []*Mutation{
		{Op: OpPut, Key: currentKey, Value: expectedMissing},
	}, map[string]*string{
		currentKey: &expectedMissing,
	})
	re.Error(err)
	re.ErrorIs(err, errs.ErrKeyspaceConfigPreconditionFailed)

	// 1) only set next_file_id if it doesn't exist already.
	nextV1 := "1000"
	meta, err := manager.UpdateKeyspaceConfigWithPreconditions(ksName, []*Mutation{
		{Op: OpPut, Key: nextKey, Value: nextV1},
	}, map[string]*string{
		nextKey: nil,
	})
	re.NoError(err)
	re.Equal(nextV1, meta.Config[nextKey])

	nextV2 := "2000"
	_, err = manager.UpdateKeyspaceConfigWithPreconditions(ksName, []*Mutation{
		{Op: OpPut, Key: nextKey, Value: nextV2},
	}, map[string]*string{
		nextKey: nil,
	})
	re.Error(err)
	re.ErrorIs(err, errs.ErrKeyspaceConfigPreconditionFailed)

	// 2) Update current_file_id to the next_file_id (guarded by next_file_id == expected).
	meta, err = manager.UpdateKeyspaceConfigWithPreconditions(ksName, []*Mutation{
		{Op: OpPut, Key: currentKey, Value: nextV1},
	}, map[string]*string{
		nextKey: &nextV1,
	})
	re.NoError(err)
	re.Equal(nextV1, meta.Config[currentKey])

	// 3) Delete next_file_id if it matches my expected value.
	wrongExpected := "999"
	_, err = manager.UpdateKeyspaceConfigWithPreconditions(ksName, []*Mutation{
		{Op: OpDel, Key: nextKey},
	}, map[string]*string{
		nextKey: &wrongExpected,
	})
	re.Error(err)
	re.ErrorIs(err, errs.ErrKeyspaceConfigPreconditionFailed)

	meta, err = manager.UpdateKeyspaceConfigWithPreconditions(ksName, []*Mutation{
		{Op: OpDel, Key: nextKey},
	}, map[string]*string{
		nextKey: &nextV1,
	})
	re.NoError(err)
	re.NotContains(meta.GetConfig(), nextKey)

	// Empty preconditions should behave like a normal update.
	meta, err = manager.UpdateKeyspaceConfigWithPreconditions(ksName, []*Mutation{
		{Op: OpPut, Key: currentKey, Value: "3000"},
	}, map[string]*string{})
	re.NoError(err)
	re.Equal("3000", meta.Config[currentKey])
}

func (suite *keyspaceTestSuite) TestUpdateKeyspaceState() {
	re := suite.Require()
	manager := suite.manager
	store := &keyspaceStorageWithCommitHook{KeyspaceStorage: manager.store}
	manager.store = store
	requests := makeCreateKeyspaceRequests(5)
	for i, createRequest := range requests {
		_, err := manager.CreateKeyspace(createRequest)
		re.NoError(err)
		meta, err := manager.LoadKeyspace(createRequest.Name)
		re.NoError(err)
		re.Equal(createRequest.Name, meta.GetName())
		re.Equal(keyspacepb.KeyspaceState_ENABLED, meta.GetState())
		id := meta.GetId()

		oldTime := time.Now().Unix()
		// Archiving an ENABLED keyspace is not allowed.
		_, err = manager.UpdateKeyspaceState(createRequest.Name, keyspacepb.KeyspaceState_ARCHIVED, oldTime)
		re.Error(err)
		state, err := manager.GetKeyspaceStateByID(id)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_ENABLED, state)
		name, err := manager.GetEnabledKeyspaceNameByID(id)
		re.NoError(err)
		re.Equal(createRequest.Name, name)
		// Disabling an ENABLED keyspace is allowed. Should update StateChangedAt.
		updated, err := manager.UpdateKeyspaceState(createRequest.Name, keyspacepb.KeyspaceState_DISABLED, oldTime)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_DISABLED, updated.State)
		re.Equal(oldTime, updated.StateChangedAt)
		state, err = manager.GetKeyspaceStateByID(id)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_DISABLED, state)
		name, err = manager.GetEnabledKeyspaceNameByID(id)
		re.Error(err)
		re.Empty(name)

		newTime := time.Now().Unix()
		// Disabling an DISABLED keyspace is allowed. Should NOT update StateChangedAt.
		updated, err = manager.UpdateKeyspaceState(createRequest.Name, keyspacepb.KeyspaceState_DISABLED, newTime)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_DISABLED, updated.State)
		re.Equal(oldTime, updated.StateChangedAt)
		state, err = manager.GetKeyspaceStateByID(id)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_DISABLED, state)
		name, err = manager.GetEnabledKeyspaceNameByID(id)
		re.Error(err)
		re.Empty(name)
		// Archiving a DISABLED keyspace is allowed. Should update StateChangeAt.
		updated, err = manager.UpdateKeyspaceState(createRequest.Name, keyspacepb.KeyspaceState_ARCHIVED, newTime)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_ARCHIVED, updated.State)
		re.Equal(newTime, updated.StateChangedAt)
		state, err = manager.GetKeyspaceStateByID(id)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_ARCHIVED, state)
		name, err = manager.GetEnabledKeyspaceNameByID(id)
		re.Error(err)
		re.Empty(name)
		// Changing state of an ARCHIVED keyspace is not allowed.
		_, err = manager.UpdateKeyspaceState(createRequest.Name, keyspacepb.KeyspaceState_ENABLED, newTime)
		re.Error(err)
		state, err = manager.GetKeyspaceStateByID(id)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_ARCHIVED, state)
		name, err = manager.GetEnabledKeyspaceNameByID(id)
		re.Error(err)
		re.Empty(name)
		if i == 0 {
			const replacement = "replacement"
			store.afterCommit = func() error {
				_, err := manager.kgm.RemoveKeyspacesFromGroup(suite.ctx, constant.DefaultKeyspaceGroupID, manager, nil, []uint32{id})
				re.NoError(err)
				_, err = manager.CreateKeyspaceByID(&CreateKeyspaceByIDRequest{ID: &id, Name: replacement, Config: maps.Clone(createRequest.Config), CreateTime: newTime})
				return err
			}
			failed, err := manager.UpdateKeyspaceState(createRequest.Name, keyspacepb.KeyspaceState_DISABLED, newTime+1)
			re.ErrorIs(err, errs.ErrKeyspaceNotFound)
			re.Nil(failed)
			loaded, err := manager.LoadKeyspaceByID(id)
			re.NoError(err)
			updated.Name, updated.CreatedAt, updated.State = replacement, newTime, keyspacepb.KeyspaceState_ENABLED
			re.Equal(updated, loaded)
		}
		// Changing state of bootstrap keyspace is not allowed.
		bootstrapKeyspaceName := GetBootstrapKeyspaceName()
		_, err = manager.UpdateKeyspaceState(bootstrapKeyspaceName, keyspacepb.KeyspaceState_DISABLED, newTime)
		re.Error(err)
		id = GetBootstrapKeyspaceID()
		state, err = manager.GetKeyspaceStateByID(id)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_ENABLED, state)
		name, err = manager.GetEnabledKeyspaceNameByID(id)
		re.NoError(err)
		re.Equal(bootstrapKeyspaceName, name)
	}
}

func (suite *keyspaceTestSuite) TestUpdateKeyspaceStateAfterCommitTimeout() {
	re, manager := suite.Require(), suite.manager
	request := makeCreateKeyspaceRequests(1)[0]
	meta, err := manager.CreateKeyspace(request)
	re.NoError(err)
	id := meta.GetId()
	name, err := manager.GetEnabledKeyspaceNameByID(id)
	re.NoError(err)
	re.Equal(request.Name, name)

	store := &keyspaceStorageWithCommitHook{KeyspaceStorage: manager.store}
	manager.store = store
	store.afterCommit = func() error {
		// The name lookup commits first, followed by the state update.
		store.afterCommit = func() error { return context.DeadlineExceeded }
		return nil
	}
	updated, err := manager.UpdateKeyspaceState(request.Name, keyspacepb.KeyspaceState_DISABLED, request.CreateTime+1)
	re.ErrorIs(err, context.DeadlineExceeded)
	re.Nil(updated)
	_, cached := manager.keyspaceNameLookup.Load(id)
	re.False(cached)
	_, cached = manager.cache.getKeyspaceByID(id)
	re.False(cached)
	state, err := manager.GetKeyspaceStateByID(id)
	re.NoError(err)
	re.Equal(keyspacepb.KeyspaceState_DISABLED, state)
	name, err = manager.GetEnabledKeyspaceNameByID(id)
	re.ErrorContains(err, "current state is DISABLED")
	re.Empty(name)
}

type keyspaceStorageWithCommitHook struct {
	endpoint.KeyspaceStorage
	beforeCommit func() error
	afterCommit  func() error
}

func (s *keyspaceStorageWithCommitHook) RunInTxn(ctx context.Context, f func(kv.Txn) error) error {
	if err := s.KeyspaceStorage.RunInTxn(ctx, func(txn kv.Txn) error {
		if err := f(txn); err != nil {
			return err
		}
		if s.beforeCommit != nil {
			return s.beforeCommit()
		}
		return nil
	}); err != nil {
		return err
	}
	if hook := s.afterCommit; hook != nil {
		s.afterCommit = nil
		return hook()
	}
	return nil
}

func (suite *keyspaceTestSuite) TestLoadRangeKeyspace() {
	re := suite.Require()
	manager := suite.manager
	// Test with 100 keyspaces.
	// Created keyspace ids are 1 - 100.
	total := 100
	requests := makeCreateKeyspaceRequests(total)

	for _, createRequest := range requests {
		_, err := manager.CreateKeyspace(createRequest)
		re.NoError(err)
	}

	// Load all keyspaces including the bootstrap keyspace.
	keyspaces, err := manager.LoadRangeKeyspace(0, 0)
	re.NoError(err)
	re.Len(keyspaces, total+1)

	// In next-gen mode, the bootstrap keyspace has SystemKeyspaceID instead of DefaultKeyspaceID (0).
	// So the keyspaces will be ordered as: [1, 2, 3, ..., 100, SystemKeyspaceID]
	// In legacy mode, they will be ordered as: [0, 1, 2, 3, ..., 100]
	if kerneltype.IsNextGen() {
		// For next-gen: expect keyspaces [1, 2, ..., 100, SystemKeyspaceID]
		for i := range keyspaces {
			if i < total {
				// User-created keyspaces with IDs 1-100
				re.Equal(uint32(i+1), keyspaces[i].GetId())
				checkCreateRequest(re, requests[i], keyspaces[i])
			} else {
				// Bootstrap keyspace with SystemKeyspaceID
				re.Equal(constant.SystemKeyspaceID, keyspaces[i].GetId())
			}
		}
	} else {
		// For classic: expect keyspaces [0, 1, 2, ..., 100]
		for i := range keyspaces {
			re.Equal(uint32(i), keyspaces[i].GetId())
			if i != 0 {
				checkCreateRequest(re, requests[i-1], keyspaces[i])
			}
		}
	}

	// Load first 50 keyspaces.
	keyspaces, err = manager.LoadRangeKeyspace(0, 50)
	re.NoError(err)

	if kerneltype.IsNextGen() {
		// In next-gen mode, result should be keyspaces with id 1 - 50.
		re.Len(keyspaces, 50)
		for i := range keyspaces {
			re.Equal(uint32(i+1), keyspaces[i].GetId())
			checkCreateRequest(re, requests[i], keyspaces[i])
		}
	} else {
		// In legacy mode, result should be keyspaces with id 0 - 49.
		re.Len(keyspaces, 50)
		for i := range keyspaces {
			re.Equal(uint32(i), keyspaces[i].GetId())
			if i != 0 {
				checkCreateRequest(re, requests[i-1], keyspaces[i])
			}
		}
	}

	// Load 20 keyspaces starting from keyspace with id 33.
	// Result should be keyspaces with id 33 - 52.
	loadStart := 33
	keyspaces, err = manager.LoadRangeKeyspace(uint32(loadStart), 20)
	re.NoError(err)
	re.Len(keyspaces, 20)
	for i := range keyspaces {
		re.Equal(uint32(loadStart+i), keyspaces[i].GetId())
		checkCreateRequest(re, requests[i+loadStart-1], keyspaces[i])
	}

	// Attempts to load 30 keyspaces starting from keyspace with id 90.
	loadStart = 90
	keyspaces, err = manager.LoadRangeKeyspace(uint32(loadStart), 30)
	re.NoError(err)

	if kerneltype.IsNextGen() {
		// In next-gen mode, scan result should be keyspaces with id 90-100 plus SystemKeyspaceID.
		re.Len(keyspaces, 12)
		for i := range keyspaces {
			if i < 11 {
				// User-created keyspaces with IDs 90-100
				re.Equal(uint32(loadStart+i), keyspaces[i].GetId())
				checkCreateRequest(re, requests[i+loadStart-1], keyspaces[i])
			} else {
				// System keyspace with SystemKeyspaceID
				re.Equal(constant.SystemKeyspaceID, keyspaces[i].GetId())
			}
		}
	} else {
		// In legacy mode, scan result should be keyspaces with id 90-100.
		re.Len(keyspaces, 11)
		for i := range keyspaces {
			re.Equal(uint32(loadStart+i), keyspaces[i].GetId())
			checkCreateRequest(re, requests[i+loadStart-1], keyspaces[i])
		}
	}

	// Loading starting from non-existing keyspace ID should result in empty result.
	loadStart = 900
	keyspaces, err = manager.LoadRangeKeyspace(uint32(loadStart), 0)
	re.NoError(err)
	if kerneltype.IsNextGen() {
		// In next-gen mode, only SystemKeyspaceID is greater than 900.
		re.Len(keyspaces, 1)
		re.Equal(constant.SystemKeyspaceID, keyspaces[0].GetId())
	} else {
		re.Empty(keyspaces)
	}

	// Scanning starting from a non-zero illegal index should result in error.
	loadStart = math.MaxUint32
	_, err = manager.LoadRangeKeyspace(uint32(loadStart), 0)
	re.Error(err)
}

// TestUpdateMultipleKeyspace checks that updating multiple keyspace's config simultaneously
// will be successful.
func (suite *keyspaceTestSuite) TestUpdateMultipleKeyspace() {
	re := suite.Require()
	manager := suite.manager
	requests := makeCreateKeyspaceRequests(50)
	for _, createRequest := range requests {
		_, err := manager.CreateKeyspace(createRequest)
		re.NoError(err)
	}

	// Concurrently update all keyspaces' testConfig sequentially.
	end := 100
	wg := sync.WaitGroup{}
	for _, request := range requests {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			updateKeyspaceConfig(re, manager, name, end)
		}(request.Name)
	}
	wg.Wait()

	// Check that eventually all test keyspaces' test config reaches end
	for _, request := range requests {
		keyspace, err := manager.LoadKeyspace(request.Name)
		re.NoError(err)
		re.Equal(keyspace.Config[testConfig], strconv.Itoa(end))
	}
}

// checkCreateRequest verifies a keyspace meta matches a create request.
func checkCreateRequest(re *require.Assertions, request *CreateKeyspaceRequest, meta *keyspacepb.KeyspaceMeta) {
	re.Equal(request.Name, meta.GetName())
	re.Equal(request.CreateTime, meta.GetCreatedAt())
	re.Equal(request.CreateTime, meta.GetStateChangedAt())
	re.Equal(keyspacepb.KeyspaceState_ENABLED, meta.GetState())
	re.Equal(request.Config, meta.GetConfig())
}

// checkCreateByIDRequest verifies a keyspace meta matches a create request.
func checkCreateByIDRequest(re *require.Assertions, request *CreateKeyspaceByIDRequest, meta *keyspacepb.KeyspaceMeta) {
	re.Equal(*request.ID, meta.GetId())
	re.Equal(request.CreateTime, meta.GetCreatedAt())
	re.Equal(request.CreateTime, meta.GetStateChangedAt())
	re.Equal(keyspacepb.KeyspaceState_ENABLED, meta.GetState())
	re.Equal(request.Config, meta.GetConfig())
}

// checkMutations verifies that performing mutations on old config would result in new config.
func checkMutations(re *require.Assertions, oldConfig, newConfig map[string]string, mutations []*Mutation) {
	// Copy oldConfig to expected to avoid modifying its content.
	expected := map[string]string{}
	maps.Copy(expected, oldConfig)
	for _, mutation := range mutations {
		switch mutation.Op {
		case OpPut:
			expected[mutation.Key] = mutation.Value
		case OpDel:
			delete(expected, mutation.Key)
		}
	}
	re.Equal(expected, newConfig)
}

// updateKeyspaceConfig sequentially updates given keyspace's entry.
func updateKeyspaceConfig(re *require.Assertions, manager *Manager, name string, end int) {
	oldMeta, err := manager.LoadKeyspace(name)
	re.NoError(err)
	for i := 0; i <= end; i++ {
		mutations := []*Mutation{
			{
				Op:    OpPut,
				Key:   testConfig,
				Value: strconv.Itoa(i),
			},
		}
		updatedMeta, err := manager.UpdateKeyspaceConfig(name, mutations)
		re.NoError(err)
		checkMutations(re, oldMeta.GetConfig(), updatedMeta.GetConfig(), mutations)
		oldMeta = updatedMeta
	}
}

func (suite *keyspaceTestSuite) TestPatrolKeyspaceAssignment() {
	re := suite.Require()
	manager := suite.manager
	// Create a keyspace without any keyspace group.
	now := time.Now().Unix()
	err := manager.saveNewKeyspace(&keyspacepb.KeyspaceMeta{
		Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: 111},
		Name:           "111",
		State:          keyspacepb.KeyspaceState_ENABLED,
		CreatedAt:      now,
		StateChangedAt: now,
	})
	re.NoError(err)
	const creatingID uint32 = 110
	manager.creatingKeyspaces.Store(creatingID, struct{}{})
	defer manager.creatingKeyspaces.Delete(creatingID)
	re.NoError(manager.saveNewKeyspace(&keyspacepb.KeyspaceMeta{
		Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: creatingID},
		Name:           "creating",
		State:          keyspacepb.KeyspaceState_DISABLED,
		CreatedAt:      now,
		StateChangedAt: now,
	}))
	// Check if the keyspace is not attached to the default group.
	defaultKeyspaceGroup, err := manager.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(defaultKeyspaceGroup)
	re.NotContains(defaultKeyspaceGroup.Keyspaces, uint32(111))
	// Patrol the keyspace assignment.
	err = manager.PatrolKeyspaceAssignment(0, 0)
	re.NoError(err)
	// Check if the keyspace is attached to the default group.
	defaultKeyspaceGroup, err = manager.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(defaultKeyspaceGroup)
	re.Contains(defaultKeyspaceGroup.Keyspaces, uint32(111))
	re.NotContains(defaultKeyspaceGroup.Keyspaces, creatingID)
	creating, err := manager.LoadKeyspaceByID(creatingID)
	re.NoError(err)
	re.NotContains(creating.GetConfig(), TSOKeyspaceGroupIDKey)
	_, err = manager.UpdateKeyspaceConfig(creating.GetName(), []*Mutation{{Op: OpPut, Key: "test", Value: "new"}})
	re.ErrorIs(err, errs.ErrIllegalOperation)
}

func (suite *keyspaceTestSuite) TestPatrolRepairsLegacyOrphan() {
	re, manager := suite.Require(), suite.manager
	kgm := manager.kgm
	const source, target, orphan, splitMember = uint32(1), uint32(2), uint32(111), uint32(112)
	re.NoError(kgm.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{{
		ID: source, UserKind: endpoint.Standard.String(), Keyspaces: []uint32{splitMember},
		Members: make([]endpoint.KeyspaceGroupMember, mcs.DefaultKeyspaceGroupReplicaCount),
	}}))
	for _, id := range []uint32{orphan, splitMember} {
		re.NoError(manager.saveNewKeyspace(&keyspacepb.KeyspaceMeta{
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id},
			Name:     strconv.FormatUint(uint64(id), 10),
			State:    keyspacepb.KeyspaceState_ENABLED,
			Config:   map[string]string{TSOKeyspaceGroupIDKey: "1", UserKindKey: endpoint.Standard.String()},
		}))
	}
	re.NoError(kgm.SplitKeyspaceGroupByID(source, target, []uint32{splitMember}))
	start := manager.nextPatrolStartID
	re.ErrorIs(manager.EnsureKeyspaceAssignmentPatrolled(suite.ctx), errs.ErrKeyspaceGroupInSplit)
	re.False(manager.patrolled)
	re.Equal(start, manager.nextPatrolStartID)
	re.NoError(kgm.FinishSplitKeyspaceByID(target))
	_, err := kgm.GetGroupByKeyspaceID(orphan)
	re.ErrorIs(err, errs.ErrKeyspaceNotInAnyKeyspaceGroup)
	meta, err := manager.LoadKeyspaceByID(splitMember)
	re.NoError(err)
	re.Equal("1", meta.GetConfig()[TSOKeyspaceGroupIDKey])
	groupID, err := kgm.GetGroupByKeyspaceID(splitMember)
	re.NoError(err)
	re.Equal(target, groupID)
	// Exercise the storage check with a split target missing from the cache.
	kgm.Lock()
	kgm.removeKeyspaceGroupFromCacheLocked(target)
	kgm.Unlock()
	store := &keyspaceStorageWithCommitHook{KeyspaceStorage: manager.store}
	manager.store = store
	store.afterCommit = func() error {
		// The batch scan commits first, followed by the orphan repair transaction.
		store.afterCommit = func() error { return context.DeadlineExceeded }
		return nil
	}
	re.ErrorIs(manager.PatrolKeyspaceAssignment(0, 0), context.DeadlineExceeded)
	persisted, err := kgm.GetKeyspaceGroupByID(source)
	re.NoError(err)
	re.Equal([]uint32{orphan}, persisted.Keyspaces)
	_, err = kgm.GetGroupByKeyspaceID(orphan)
	re.ErrorIs(err, errs.ErrKeyspaceNotInAnyKeyspaceGroup)

	re.NoError(manager.EnsureKeyspaceAssignmentPatrolled(suite.ctx))
	re.True(manager.patrolled)
	groupID, err = kgm.GetGroupByKeyspaceID(orphan)
	re.NoError(err)
	re.Equal(source, groupID)
	groupID, err = kgm.GetGroupByKeyspaceID(splitMember)
	re.NoError(err)
	re.Equal(target, groupID)
	for id, member := range map[uint32]uint32{source: orphan, target: splitMember} {
		group, err := kgm.GetKeyspaceGroupByID(id)
		re.NoError(err)
		re.Equal([]uint32{member}, group.Keyspaces)
	}
}

func (suite *keyspaceTestSuite) TestPatrolRepairsLegacyOrphanAfterMerge() {
	re, manager := suite.Require(), suite.manager
	kgm := manager.kgm
	const target, source, orphan = uint32(1), uint32(2), uint32(111)
	re.NoError(kgm.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{
		{ID: target, UserKind: endpoint.Standard.String()},
		{ID: source, UserKind: endpoint.Standard.String()},
	}))
	re.NoError(manager.saveNewKeyspace(&keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: orphan},
		Name:     "orphan",
		State:    keyspacepb.KeyspaceState_ENABLED,
		Config:   map[string]string{TSOKeyspaceGroupIDKey: "1", UserKindKey: endpoint.Standard.String()},
	}))
	re.NoError(kgm.MergeKeyspaceGroups(target, []uint32{source}))
	start := manager.nextPatrolStartID
	re.ErrorIs(manager.EnsureKeyspaceAssignmentPatrolled(suite.ctx), errs.ErrKeyspaceGroupInMerging)
	re.False(manager.patrolled)
	re.Equal(start, manager.nextPatrolStartID)

	re.NoError(kgm.FinishMergeKeyspaceByID(target))
	re.NoError(manager.EnsureKeyspaceAssignmentPatrolled(suite.ctx))
	re.True(manager.patrolled)
	groupID, err := kgm.GetGroupByKeyspaceID(orphan)
	re.NoError(err)
	re.Equal(target, groupID)
}

func (suite *keyspaceTestSuite) TestPatrolKeyspaceAssignmentInBatch() {
	re := suite.Require()
	// Create some keyspaces without any keyspace group.
	for i := 1; i < etcdutil.MaxEtcdTxnOps*2+1; i++ {
		now := time.Now().Unix()
		err := suite.manager.saveNewKeyspace(&keyspacepb.KeyspaceMeta{
			Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: uint32(i)},
			Name:           strconv.Itoa(i),
			State:          keyspacepb.KeyspaceState_ENABLED,
			CreatedAt:      now,
			StateChangedAt: now,
		})
		re.NoError(err)
	}
	// Check if all the keyspaces are not attached to the default group.
	defaultKeyspaceGroup, err := suite.manager.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(defaultKeyspaceGroup)
	for i := 1; i < etcdutil.MaxEtcdTxnOps*2+1; i++ {
		re.NotContains(defaultKeyspaceGroup.Keyspaces, uint32(i))
	}
	// Patrol the keyspace assignment.
	err = suite.manager.PatrolKeyspaceAssignment(0, 0)
	re.NoError(err)
	// Check if all the keyspaces are attached to the default group.
	defaultKeyspaceGroup, err = suite.manager.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(defaultKeyspaceGroup)
	for i := 1; i < etcdutil.MaxEtcdTxnOps*2+1; i++ {
		re.Contains(defaultKeyspaceGroup.Keyspaces, uint32(i))
	}
}

func (suite *keyspaceTestSuite) TestPatrolKeyspaceAssignmentWithRange() {
	re := suite.Require()
	// Create some keyspaces without any keyspace group.
	for i := 1; i < etcdutil.MaxEtcdTxnOps*2+1; i++ {
		now := time.Now().Unix()
		err := suite.manager.saveNewKeyspace(&keyspacepb.KeyspaceMeta{
			Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: uint32(i)},
			Name:           strconv.Itoa(i),
			State:          keyspacepb.KeyspaceState_ENABLED,
			CreatedAt:      now,
			StateChangedAt: now,
		})
		re.NoError(err)
	}
	// Check if all the keyspaces are not attached to the default group.
	defaultKeyspaceGroup, err := suite.manager.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(defaultKeyspaceGroup)
	for i := 1; i < etcdutil.MaxEtcdTxnOps*2+1; i++ {
		re.NotContains(defaultKeyspaceGroup.Keyspaces, uint32(i))
	}
	// Patrol the keyspace assignment with range [ etcdutil.MaxEtcdTxnOps/2,  etcdutil.MaxEtcdTxnOps/2+ etcdutil.MaxEtcdTxnOps+1]
	// to make sure the range crossing the boundary of etcd transaction operation limit.
	var (
		startKeyspaceID = uint32(etcdutil.MaxEtcdTxnOps / 2)
		endKeyspaceID   = startKeyspaceID + etcdutil.MaxEtcdTxnOps + 1
	)
	err = suite.manager.PatrolKeyspaceAssignment(startKeyspaceID, endKeyspaceID)
	re.NoError(err)
	// Check if only the keyspaces within the range are attached to the default group.
	defaultKeyspaceGroup, err = suite.manager.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(defaultKeyspaceGroup)
	for i := 1; i < etcdutil.MaxEtcdTxnOps*2+1; i++ {
		keyspaceID := uint32(i)
		if keyspaceID >= startKeyspaceID && keyspaceID <= endKeyspaceID {
			re.Contains(defaultKeyspaceGroup.Keyspaces, keyspaceID)
		} else {
			re.NotContains(defaultKeyspaceGroup.Keyspaces, keyspaceID)
		}
	}
	re.NoError(suite.manager.EnsureKeyspaceAssignmentPatrolled(suite.ctx))
	defaultKeyspaceGroup, err = suite.manager.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	for i := 1; i < etcdutil.MaxEtcdTxnOps*2+1; i++ {
		re.Contains(defaultKeyspaceGroup.Keyspaces, uint32(i))
	}
}

func TestKeyspaceScansUseLinearizableRanges(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, writer, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()

	first := &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 1},
		Name:     "first",
		Config:   map[string]string{MetaServiceGroupIDKey: "group"},
	}
	second := &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 3},
		Name:     "second",
	}
	third := &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 5},
		Name:     "third",
		Config:   map[string]string{MetaServiceGroupIDKey: "group"},
	}
	writeStore := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(writer), nil)
	re.NoError(writeStore.RunInTxn(ctx, func(txn kv.Txn) error {
		for _, meta := range []*keyspacepb.KeyspaceMeta{first, second, third} {
			if err := writeStore.SaveKeyspaceMeta(txn, meta); err != nil {
				return err
			}
		}
		return nil
	}))

	const rangeMethod = "/etcdserverpb.KV/Range"
	const cancelStartID = uint32(99)
	var methods []string
	reader, err := clientv3.New(clientv3.Config{
		Endpoints: writer.Endpoints(),
		DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(
			func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
				invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				methods = append(methods, method)
				if request, ok := req.(*etcdserverpb.RangeRequest); ok {
					re.False(request.Serializable)
					if string(request.Key) == keypath.KeyspaceMetaPath(cancelStartID) {
						cancel()
					}
				}
				return invoke(ctx, method, req, reply, cc, opts...)
			},
		)},
	})
	re.NoError(err)
	defer func() { re.NoError(reader.Close()) }()
	store := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(reader), nil)
	manager := NewKeyspaceManager(ctx, store, nil, nil, &mockConfig{}, nil, nil)

	page, err := manager.LoadRangeKeyspace(2, 1)
	re.NoError(err)
	re.Equal([]*keyspacepb.KeyspaceMeta{second}, page)
	re.Equal([]string{rangeMethod}, methods)

	methods = nil
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/keyspaceIteratorLoadingBatchSize", "return(2)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/keyspaceIteratorLoadingBatchSize"))
	}()
	iter := manager.IterateKeyspaces()
	for _, expected := range []*keyspacepb.KeyspaceMeta{first, second, third} {
		meta, ok, err := iter.Next()
		re.NoError(err)
		re.True(ok)
		re.Equal(expected, meta)
	}
	meta, ok, err := iter.Next()
	re.NoError(err)
	re.False(ok)
	re.Nil(meta)
	re.Equal([]string{rangeMethod, rangeMethod, rangeMethod}, methods)

	methods = nil
	counts, err := manager.CountKeyspacesByMetaServiceGroup(map[string]struct{}{"group": {}})
	re.NoError(err)
	re.Equal(map[string]int{"group": 2}, counts)
	re.Equal([]string{rangeMethod}, methods)

	methods = nil
	page, err = manager.LoadRangeKeyspace(cancelStartID, 1)
	re.ErrorIs(err, context.Canceled)
	re.Nil(page)
	re.Equal([]string{rangeMethod}, methods)

	meta, ok, err = manager.IterateKeyspaces().Next()
	re.ErrorIs(err, context.Canceled)
	re.False(ok)
	re.Nil(meta)
}

func TestIterateKeyspaces(t *testing.T) {
	re := require.New(t)

	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion"))
	}()

	testWithKeyspaces := func(keyspaceIDs []uint32, keyspaceNames []string, expectedLoadRangeCount int) {
		re.Len(keyspaceNames, len(keyspaceIDs))

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
		allocator := mockid.NewIDAllocator()
		kgm := NewKeyspaceGroupManager(ctx, store, nil)
		manager := NewKeyspaceManager(ctx, store, nil, allocator, &mockConfig{}, kgm, nil)

		re.NoError(kgm.Bootstrap(ctx))
		re.NoError(manager.Bootstrap())

		now := time.Now().Unix()
		for i, id := range keyspaceIDs {
			name := keyspaceNames[i]
			_, err := manager.CreateKeyspaceByID(&CreateKeyspaceByIDRequest{
				ID:   &id,
				Name: name,
				Config: map[string]string{
					"test_cfg": strconv.FormatUint(uint64(id), 10),
				},
				CreateTime: now,
			})
			re.NoError(err)
		}

		// Add the reserved keyspace to the keyspace list for later check.
		if kerneltype.IsNextGen() {
			keyspaceIDs = append(keyspaceIDs, constant.SystemKeyspaceID)
			keyspaceNames = append(keyspaceNames, constant.SystemKeyspaceName)
		} else {
			keyspaceIDs = append([]uint32{constant.DefaultKeyspaceID}, keyspaceIDs...)
			keyspaceNames = append([]string{constant.DefaultKeyspaceName}, keyspaceNames...)
		}

		loadRangeCounter := 0
		re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/keyspace/keyspaceIteratorOnLoadRange", func() {
			loadRangeCounter++
		}))
		defer func() {
			re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/keyspaceIteratorOnLoadRange"))
		}()

		it := manager.IterateKeyspaces()
		i := 0
		for ; ; i++ {
			meta, ok, err := it.Next()
			re.NoError(err)
			if !ok {
				break
			}
			re.Equal(keyspaceIDs[i], meta.GetId())
			re.Equal(keyspaceNames[i], meta.Name)
			if meta.GetId() != constant.DefaultKeyspaceID && meta.GetId() != constant.SystemKeyspaceID {
				re.Equal(strconv.FormatUint(uint64(meta.GetId()), 10), meta.Config["test_cfg"])
			}
		}
		re.Equal(len(keyspaceIDs), i)
		re.Equal(expectedLoadRangeCount, loadRangeCounter)
	}

	testWithNKeyspaces := func(idStart int, n int, idStep int, expectedLoadRangeCount int) {
		keyspaceIDs := make([]uint32, n)
		keyspaceNames := make([]string, n)
		for i := range n {
			id := uint32(idStart + i*idStep)
			keyspaceIDs[i] = id
			keyspaceNames[i] = fmt.Sprintf("ks%d", id)
		}
		testWithKeyspaces(keyspaceIDs, keyspaceNames, expectedLoadRangeCount)
	}

	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/keyspaceIteratorLoadingBatchSize", "return(5)"))

	testWithKeyspaces([]uint32{}, []string{}, 2)
	testWithKeyspaces([]uint32{1, 2}, []string{"ks1", "ks2"}, 2)
	testWithKeyspaces([]uint32{1, 2, 3, 4, 5, 6}, []string{"ks1", "ks2", "ks3", "ks4", "ks5", "ks6"}, 3)
	testWithKeyspaces([]uint32{10, 20, 30, 40, 50, 60}, []string{"ks10", "ks20", "ks30", "ks40", "ks50", "ks60"}, 3)
	testWithNKeyspaces(1, 18, 1, 5)
	testWithNKeyspaces(1, 19, 2, 5)
	testWithNKeyspaces(100, 20, 2, 6)

	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/keyspaceIteratorLoadingBatchSize"))

	testWithNKeyspaces(1, 999, 1, 11)
	testWithNKeyspaces(1, 1000, 10, 12)
}

// Benchmark the keyspace assignment patrol.
func BenchmarkPatrolKeyspaceAssignment1000(b *testing.B) {
	benchmarkPatrolKeyspaceAssignmentN(1000, b)
}

func BenchmarkPatrolKeyspaceAssignment10000(b *testing.B) {
	benchmarkPatrolKeyspaceAssignmentN(10000, b)
}

func BenchmarkPatrolKeyspaceAssignment100000(b *testing.B) {
	benchmarkPatrolKeyspaceAssignmentN(100000, b)
}

func benchmarkPatrolKeyspaceAssignmentN(
	n int, b *testing.B,
) {
	suite := new(keyspaceTestSuite)
	suite.SetT(&testing.T{})
	suite.SetupSuite()
	suite.SetupTest()
	re := suite.Require()
	// Create some keyspaces without any keyspace group.
	for i := 1; i <= n; i++ {
		now := time.Now().Unix()
		err := suite.manager.saveNewKeyspace(&keyspacepb.KeyspaceMeta{
			Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: uint32(i)},
			Name:           strconv.Itoa(i),
			State:          keyspacepb.KeyspaceState_ENABLED,
			CreatedAt:      now,
			StateChangedAt: now,
		})
		re.NoError(err)
	}
	// Benchmark the keyspace assignment patrol.

	for b.Loop() {
		err := suite.manager.PatrolKeyspaceAssignment(0, 0)
		re.NoError(err)
	}
	b.StopTimer()
	suite.TearDownTest()
	suite.TearDownSuite()
}

func (suite *keyspaceTestSuite) TestChecker() {
	re := suite.Require()
	meta := &keyspacepb.KeyspaceMeta{
		Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: 10000},
		Name:           "1",
		State:          keyspacepb.KeyspaceState_ENABLED,
		CreatedAt:      time.Now().Unix(),
		StateChangedAt: time.Now().Unix(),
	}
	re.NoError(suite.manager.saveNewKeyspace(meta))

	meta = &keyspacepb.KeyspaceMeta{
		Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: 10001},
		Name:           "2",
		State:          keyspacepb.KeyspaceState_TOMBSTONE,
		CreatedAt:      time.Now().Unix(),
		StateChangedAt: time.Now().Unix(),
	}
	re.NoError(suite.manager.saveNewKeyspace(meta))

	// keyspace exist check.
	re.True(suite.manager.KeyspaceExist(10000))
	re.False(suite.manager.KeyspaceExist(10001))
	re.False(suite.manager.KeyspaceExist(10002))

	// keyspace id in range check.
	arr, exist := suite.manager.GetKeyspaceIDInRange(10000, 10010, 1)
	re.True(exist)
	re.Equal([]uint32{10000}, arr)
	arr, exist = suite.manager.GetKeyspaceIDInRange(10005, 10010, 1)
	re.False(exist)
	re.Empty(arr)
}

func (suite *keyspaceTestSuite) TestGCBarrierRemovalInvalidationAfterCommit() {
	re := suite.Require()
	m := suite.manager
	meta := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 20000}, Name: "barrier-remove", State: keyspacepb.KeyspaceState_TOMBSTONE}
	re.NoError(m.saveNewKeyspace(meta))
	re.NoError(m.kgm.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{{ID: 101, UserKind: endpoint.Standard.String(), Keyspaces: []uint32{20000}}}))
	calls := 0
	m.SetGCBarrierInvalidator(func(id uint32) {
		calls++
		m.metaLock.Lock(id)
		defer m.metaLock.Unlock(id)
		_, err := m.LoadKeyspaceByID(id)
		re.Error(err)
		// A group operation takes the group lock, detecting lock-order regression.
		_, err = m.kgm.GetKeyspaceGroups(101, 1)
		re.NoError(err)
	})
	base := m.kgm.store
	m.kgm.store = &errorKeyspaceGroupStorage{StorageEndpoint: m.store.(*endpoint.StorageEndpoint), failOnSaveID: 101}
	_, err := m.kgm.removeKeyspacesFromGroupWithConditions(suite.ctx, 101, m, []uint32{20000}, nil)
	re.Error(err)
	re.Zero(calls)
	m.kgm.store = base
	_, err = m.kgm.removeKeyspacesFromGroupWithConditions(suite.ctx, 101, m, []uint32{20000}, nil)
	re.NoError(err)
	re.Equal(1, calls)
}

// TestRemoveKeyspaceCleansCache verifies that RemoveKeyspace deletes the
// keyspace's entry from the in-memory cache, not just from the legacy
// keyspaceNameLookup/keyspaceStateLookup maps, so a fully removed keyspace
// does not leak a stale cache entry forever.
func (suite *keyspaceTestSuite) TestRemoveKeyspaceCleansCache() {
	re := suite.Require()
	meta := &keyspacepb.KeyspaceMeta{
		Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: 20000},
		Name:           "to-be-removed",
		State:          keyspacepb.KeyspaceState_TOMBSTONE,
		CreatedAt:      time.Now().Unix(),
		StateChangedAt: time.Now().Unix(),
	}
	re.NoError(suite.manager.saveNewKeyspace(meta))
	_, found := suite.manager.cache.getKeyspaceByID(meta.GetId())
	re.True(found)

	re.NoError(suite.manager.store.RunInTxn(suite.ctx, func(txn kv.Txn) error {
		return suite.manager.RemoveKeyspace(txn, meta.GetId())
	}))
	_, found = suite.manager.cache.getKeyspaceByID(meta.GetId())
	re.False(found)
}

// TestAssignGroupAndSaveKeyspace verifies that keyspace creation tolerates a
// stale pre-lock group check: if all meta-service groups are gone by the time
// the lock is held, the keyspace is created without an assignment instead of
// failing, while a present group is still assigned normally.
func TestAssignGroupAndSaveKeyspace(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	kgm := NewKeyspaceGroupManager(ctx, store, nil)

	// No groups available: assign=true (stale pre-check) must not fail creation.
	emptyMgm := NewMetaServiceGroupManager(store, map[string]string{}, nil)
	managerNoGroup := NewKeyspaceManager(ctx, store, nil, mockid.NewIDAllocator(), &mockConfig{}, kgm, emptyMgm)
	ks := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 100}, Name: "ks-stale-precheck", Config: map[string]string{}}
	re.NoError(managerNoGroup.assignGroupAndSaveKeyspace(true, ks))
	re.NotContains(ks.GetConfig(), MetaServiceGroupIDKey)
	loaded, err := managerNoGroup.LoadKeyspace("ks-stale-precheck")
	re.NoError(err)
	re.Empty(loaded.GetConfig()[MetaServiceGroupIDKey])

	// A present, enabled group is still assigned. Groups are disabled by
	// default, so it must be enabled before it is eligible for assignment.
	mgm := NewMetaServiceGroupManager(store, map[string]string{"g1": "addr1"}, nil)
	enabled := true
	re.NoError(mgm.PatchStatus(ctx, "g1", &MetaServiceGroupStatusPatch{Enabled: &enabled}))
	managerWithGroup := NewKeyspaceManager(ctx, store, nil, mockid.NewIDAllocator(), &mockConfig{}, kgm, mgm)
	ks2 := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 101}, Name: "ks-with-group", Config: map[string]string{}}
	re.NoError(managerWithGroup.assignGroupAndSaveKeyspace(true, ks2))
	re.Equal("g1", ks2.GetConfig()[MetaServiceGroupIDKey])

	// A group that exists but is disabled must not fail creation: the keyspace is
	// created without a meta-service group assignment instead.
	disabledMgm := NewMetaServiceGroupManager(store, map[string]string{"g2": "addr2"}, nil)
	managerDisabled := NewKeyspaceManager(ctx, store, nil, mockid.NewIDAllocator(), &mockConfig{}, kgm, disabledMgm)
	ks3 := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 102}, Name: "ks-disabled-group", Config: map[string]string{}}
	re.NoError(managerDisabled.assignGroupAndSaveKeyspace(true, ks3))
	re.NotContains(ks3.GetConfig(), MetaServiceGroupIDKey)
}

func (suite *keyspaceTestSuite) TestTombstoneKeyspaceUnassignsMetaServiceGroup() {
	re := suite.Require()
	manager := suite.manager
	groupID := "etcd-group-0"
	groupEndpoint := "etcd-group-0.tidb-serverless.cluster.svc.local"
	metaServiceGroupStore, ok := manager.store.(endpoint.MetaServiceGroupStorage)
	re.True(ok)
	// Start without any group so creation never auto-assigns: meta-service groups
	// are disabled by default, and this keeps the test independent of that.
	manager.mgm = NewMetaServiceGroupManager(metaServiceGroupStore, map[string]string{}, nil)
	manager.mgm.SetKeyspaceAssignmentCounter(manager.CountKeyspacesByMetaServiceGroup)

	created, err := manager.CreateKeyspace(&CreateKeyspaceRequest{
		Name:       "test_ks_msg",
		Config:     map[string]string{},
		CreateTime: time.Now().Unix(),
	})
	re.NoError(err)
	re.NotContains(created.GetConfig(), MetaServiceGroupIDKey)

	// Make the group available and assign the keyspace to it explicitly, mirroring
	// what a meta-service-group-enabled cluster persists.
	assignKeyspaceToGroup := func(id uint32) {
		re.NoError(manager.store.RunInTxn(suite.ctx, func(txn kv.Txn) error {
			meta, err := manager.store.LoadKeyspaceMeta(txn, id)
			if err != nil {
				return err
			}
			if meta.Config == nil {
				meta.Config = map[string]string{}
			}
			meta.Config[MetaServiceGroupIDKey] = groupID
			if err := manager.store.SaveKeyspaceMeta(txn, meta); err != nil {
				return err
			}
			return manager.mgm.updateAssignmentTxn(txn, "", groupID)
		}))
	}
	manager.mgm.updateGroups(map[string]string{groupID: groupEndpoint})
	assignKeyspaceToGroup(created.GetId())

	counts, err := manager.mgm.GetAssignmentCounts(suite.ctx)
	re.NoError(err)
	re.Equal(1, counts[groupID])

	_, err = manager.UpdateKeyspaceState(created.GetName(), keyspacepb.KeyspaceState_DISABLED, time.Now().Unix())
	re.NoError(err)
	_, err = manager.UpdateKeyspaceState(created.GetName(), keyspacepb.KeyspaceState_ARCHIVED, time.Now().Unix())
	re.NoError(err)
	updated, err := manager.UpdateKeyspaceState(created.GetName(), keyspacepb.KeyspaceState_TOMBSTONE, time.Now().Unix())
	re.NoError(err)
	re.NotContains(updated.GetConfig(), MetaServiceGroupIDKey)

	loaded, err := manager.LoadKeyspace(created.GetName())
	re.NoError(err)
	re.NotContains(loaded.GetConfig(), MetaServiceGroupIDKey)
	counts, err = manager.mgm.GetAssignmentCounts(suite.ctx)
	re.NoError(err)
	re.Equal(0, counts[groupID])

	// A keyspace tombstoned before this cleanup existed still carries the group
	// binding and an inflated counter. Re-applying the TOMBSTONE state (a
	// same-state update) must repair it rather than being skipped.
	assignKeyspaceToGroup(updated.GetId())
	counts, err = manager.mgm.GetAssignmentCounts(suite.ctx)
	re.NoError(err)
	re.Equal(1, counts[groupID])
	repaired, err := manager.UpdateKeyspaceState(created.GetName(), keyspacepb.KeyspaceState_TOMBSTONE, time.Now().Unix())
	re.NoError(err)
	re.NotContains(repaired.GetConfig(), MetaServiceGroupIDKey)
	counts, err = manager.mgm.GetAssignmentCounts(suite.ctx)
	re.NoError(err)
	re.Equal(0, counts[groupID])

	// Removing the already-tombstoned keyspace must not decrement the counter
	// again: the group binding was cleared and persisted during the tombstone
	// transition, so unassignment is a no-op and the count stays at zero.
	re.NoError(manager.store.RunInTxn(suite.ctx, func(txn kv.Txn) error {
		return manager.RemoveKeyspace(txn, updated.GetId())
	}))
	counts, err = manager.mgm.GetAssignmentCounts(suite.ctx)
	re.NoError(err)
	re.Equal(0, counts[groupID])
}

func TestLoadKeyspaceByIDWithRevision(t *testing.T) {
	re := require.New(t)
	ctx := context.Background()
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	store := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil)
	groups := NewMetaServiceGroupManager(store, map[string]string{"group1": "http://127.0.0.1:2379"}, nil)
	defer func() { re.NoError(groups.Close()) }()
	manager := &Manager{ctx: ctx, store: store, mgm: groups}
	meta := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 1}, Name: "revision-keyspace", Config: map[string]string{MetaServiceGroupIDKey: "group1"}}
	re.NoError(store.RunInTxn(ctx, func(txn kv.Txn) error { return store.SaveKeyspaceMeta(txn, meta) }))
	stored, err := client.Get(ctx, keypath.KeyspaceMetaPath(1))
	re.NoError(err)
	loaded, revision, err := manager.LoadKeyspaceByIDWithRevision(ctx, 1)
	re.NoError(err)
	re.Equal(meta.GetId(), loaded.GetId())
	re.Equal(meta.Name, loaded.Name)
	re.Equal("group1", loaded.Config[MetaServiceGroupIDKey])
	re.Equal("http://127.0.0.1:2379", loaded.Config[MetaServiceGroupAddressesKey])
	re.Equal(stored.Kvs[0].ModRevision, revision)
	loaded, _, err = manager.LoadKeyspaceByIDWithRevision(ctx, 2)
	re.ErrorIs(err, errs.ErrKeyspaceNotFound)
	re.Nil(loaded)
}

type revisionedKeyspaceStorage struct {
	endpoint.KeyspaceStorage
	load func(context.Context, uint32) (*keyspacepb.KeyspaceMeta, int64, error)
}

func (s *revisionedKeyspaceStorage) LoadKeyspaceMetaWithRevision(ctx context.Context, id uint32) (*keyspacepb.KeyspaceMeta, int64, error) {
	return s.load(ctx, id)
}

func TestLoadKeyspaceByIDWithRevisionCancellation(t *testing.T) {
	for _, tc := range []struct {
		name          string
		cancelManager bool
		cancelBefore  bool
	}{
		{name: "caller-before", cancelBefore: true},
		{name: "manager-before", cancelManager: true, cancelBefore: true},
		{name: "caller-in-flight"},
		{name: "manager-in-flight", cancelManager: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			callerCtx, cancelCaller := context.WithCancel(context.Background())
			managerCtx, cancelManager := context.WithCancel(context.Background())
			cancel := cancelCaller
			if tc.cancelManager {
				cancel = cancelManager
			}
			if tc.cancelBefore {
				cancel()
			}
			started := make(chan error, 1)
			abort := make(chan struct{})
			manager := &Manager{
				ctx: managerCtx,
				store: &revisionedKeyspaceStorage{load: func(ctx context.Context, _ uint32) (*keyspacepb.KeyspaceMeta, int64, error) {
					started <- ctx.Err()
					select {
					case <-ctx.Done():
						return nil, 0, ctx.Err()
					case <-abort:
						return nil, 0, context.DeadlineExceeded
					}
				}},
			}
			var (
				loaded   *keyspacepb.KeyspaceMeta
				revision int64
				err      error
			)
			done := make(chan struct{})
			go func() {
				loaded, revision, err = manager.LoadKeyspaceByIDWithRevision(callerCtx, 1)
				close(done)
			}()
			t.Cleanup(func() {
				cancelCaller()
				cancelManager()
				close(abort)
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("metadata lookup did not stop during cleanup")
				}
			})
			select {
			case errAtEntry := <-started:
				if tc.cancelBefore {
					re.ErrorIs(errAtEntry, context.Canceled)
				} else {
					re.NoError(errAtEntry)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("metadata lookup did not reach storage")
			}
			cancel()
			select {
			case <-done:
				re.ErrorIs(err, context.Canceled)
				re.Nil(loaded)
				re.Zero(revision)
			case <-time.After(5 * time.Second):
				t.Fatal("metadata lookup did not stop after cancellation")
			}
		})
	}
}

func TestLoadKeyspaceByIDWithRevisionContextCleanup(t *testing.T) {
	meta := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 1}, Name: "revision-keyspace"}
	for _, tc := range []struct {
		name       string
		meta       *keyspacepb.KeyspaceMeta
		storageErr error
		wantErr    error
	}{
		{name: "success", meta: meta},
		{name: "storage-error", storageErr: context.DeadlineExceeded, wantErr: context.DeadlineExceeded},
		{name: "not-found", wantErr: errs.ErrKeyspaceNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			type valueKey struct{}
			deadline := time.Now().Add(time.Minute)
			callerCtx, cancelCaller := context.WithDeadline(context.WithValue(context.Background(), valueKey{}, "caller-value"), deadline)
			defer cancelCaller()
			managerCtx, cancelManager := context.WithCancel(context.Background())
			defer cancelManager()
			var loadCtx context.Context
			manager := &Manager{
				ctx: managerCtx,
				store: &revisionedKeyspaceStorage{load: func(ctx context.Context, _ uint32) (*keyspacepb.KeyspaceMeta, int64, error) {
					loadCtx = ctx
					return tc.meta, 42, tc.storageErr
				}},
			}
			loaded, revision, err := manager.LoadKeyspaceByIDWithRevision(callerCtx, 1)
			if tc.wantErr != nil {
				re.ErrorIs(err, tc.wantErr)
				re.Nil(loaded)
				re.Zero(revision)
			} else {
				re.NoError(err)
				re.Equal(meta, loaded)
				re.Equal(int64(42), revision)
			}
			re.NotNil(loadCtx)
			re.Equal("caller-value", loadCtx.Value(valueKey{}))
			loadDeadline, ok := loadCtx.Deadline()
			re.True(ok)
			re.Equal(deadline, loadDeadline)
			re.ErrorIs(loadCtx.Err(), context.Canceled)
			re.NoError(callerCtx.Err())
			re.NoError(managerCtx.Err())
		})
	}
}

func TestEffectiveGCManagementType(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config map[string]string
		want   string
	}{
		{"nil", nil, UnifiedGC},
		{"empty", map[string]string{}, UnifiedGC},
		{"legacy-v1", map[string]string{"safe_point_version": "v1"}, UnifiedGC},
		{"legacy-v2", map[string]string{"safe_point_version": "v2"}, KeyspaceLevelGC},
		{"legacy-unknown", map[string]string{"safe_point_version": "unknown"}, UnifiedGC},
		{"new-unified", map[string]string{GCManagementType: UnifiedGC}, UnifiedGC},
		{"new-keyspace", map[string]string{GCManagementType: KeyspaceLevelGC}, KeyspaceLevelGC},
		{"unified-overrides-legacy", map[string]string{GCManagementType: UnifiedGC, "safe_point_version": "v2"}, UnifiedGC},
		{"keyspace-overrides-legacy", map[string]string{GCManagementType: KeyspaceLevelGC, "safe_point_version": "v1"}, KeyspaceLevelGC},
		{"empty-suppresses-legacy", map[string]string{GCManagementType: "", "safe_point_version": "v2"}, UnifiedGC},
		{"unknown-suppresses-legacy", map[string]string{GCManagementType: "unknown", "safe_point_version": "v2"}, UnifiedGC},
		{"empty-new", map[string]string{GCManagementType: ""}, UnifiedGC},
		{"unknown-new", map[string]string{GCManagementType: "unknown"}, UnifiedGC},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := maps.Clone(tc.config)
			require.Equal(t, tc.want, EffectiveGCManagementType(tc.config))
			require.Equal(t, original, tc.config)
		})
	}
}

// saveHistoricalGCConfig constructs persisted history without using a creation API.
func (suite *keyspaceTestSuite) saveHistoricalGCConfig(id uint32, config map[string]string) *keyspacepb.KeyspaceMeta {
	meta := &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id},
		Name:     fmt.Sprintf("gc-history-%d", id),
		State:    keyspacepb.KeyspaceState_ENABLED,
		Config:   maps.Clone(config),
	}
	suite.Require().NoError(suite.manager.store.RunInTxn(suite.ctx, func(txn kv.Txn) error {
		if err := suite.manager.store.SaveKeyspaceID(txn, id, meta.Name); err != nil {
			return err
		}
		return suite.manager.store.SaveKeyspaceMeta(txn, meta)
	}))
	return meta
}

func (suite *keyspaceTestSuite) TestGCConfigCreationPolicy() {
	const kernelFlag = "github.com/tikv/pd/pkg/versioninfo/kerneltype/mockNextGenBuildFlag"
	suite.T().Cleanup(func() { suite.Require().NoError(failpoint.Disable(kernelFlag)) })
	allocated := uint32(0)
	for _, nextGen := range []bool{false, true} {
		suite.Require().NoError(failpoint.Enable(kernelFlag, fmt.Sprintf("return(%t)", nextGen)))
		mode, incompatible := UnifiedGC, KeyspaceLevelGC
		if nextGen {
			mode, incompatible = KeyspaceLevelGC, UnifiedGC
		}
		for _, byID := range []bool{false, true} {
			cases := []struct {
				name    string
				config  map[string]string
				wantErr error
			}{
				{"mismatched", map[string]string{GCManagementType: incompatible}, errs.ErrKeyspaceGCModeMismatch},
				{"empty", map[string]string{GCManagementType: ""}, errs.ErrKeyspaceGCConfigInvalid},
				{"unknown", map[string]string{GCManagementType: "other"}, errs.ErrKeyspaceGCConfigInvalid},
				{"legacy-v2", map[string]string{"safe_point_version": "v2", "unrelated": "retained"}, errs.ErrKeyspaceLegacyGCConfigUnsupported},
				{"legacy-empty", map[string]string{"safe_point_version": ""}, errs.ErrKeyspaceLegacyGCConfigUnsupported},
				{"legacy-v1", map[string]string{GCManagementType: mode, "safe_point_version": "v1"}, errs.ErrKeyspaceLegacyGCConfigUnsupported},
				// Successful requests also check that preceding rejections did not allocate IDs.
				{"nil", nil, nil},
				{"absent", map[string]string{"unrelated": "retained"}, nil},
				{"matching", map[string]string{GCManagementType: mode}, nil},
			}
			for i, tc := range cases {
				suite.Run(fmt.Sprintf("nextgen=%t/by-id=%t/%s", nextGen, byID, tc.name), func() {
					re := suite.Require()
					name := fmt.Sprintf("gc_%t_%t_%d", nextGen, byID, i)
					var meta *keyspacepb.KeyspaceMeta
					var err error
					if byID {
						id := uint32(1000 + i)
						if nextGen {
							id += 100
						}
						req := &CreateKeyspaceByIDRequest{ID: &id, Name: name, Config: maps.Clone(tc.config)}
						meta, err = suite.manager.CreateKeyspaceByID(req)
						if tc.wantErr != nil {
							re.ErrorIs(err, tc.wantErr)
							re.Equal(tc.config, req.Config)
							_, err = suite.manager.CreateKeyspaceByID(req)
						}
					} else {
						req := &CreateKeyspaceRequest{Name: name, Config: maps.Clone(tc.config)}
						meta, err = suite.manager.CreateKeyspace(req)
						if tc.wantErr != nil {
							re.ErrorIs(err, tc.wantErr)
							re.Equal(tc.config, req.Config)
							_, err = suite.manager.CreateKeyspace(req)
						}
					}
					if tc.wantErr != nil {
						re.ErrorIs(err, tc.wantErr)
						_, err = suite.manager.LoadKeyspace(name)
						re.ErrorIs(err, errs.ErrKeyspaceNotFound)
						return
					}
					re.NoError(err)
					re.Equal(mode, meta.Config[GCManagementType])
					loaded, err := suite.manager.LoadKeyspaceByID(meta.GetId())
					re.NoError(err)
					re.Equal(meta.Config, loaded.Config)
					if !byID {
						allocated++
						re.Equal(allocated, meta.GetId(), "rejected requests must not allocate IDs")
					}
				})
			}
		}
	}
}

func (suite *keyspaceTestSuite) TestGCConfigUpdates() {
	put := func(value string) []*Mutation { return []*Mutation{{Op: OpPut, Key: GCManagementType, Value: value}} }
	del := []*Mutation{{Op: OpDel, Key: GCManagementType}}
	cases := []struct {
		name      string
		stored    map[string]string
		mutations []*Mutation
		want      string
		wantErr   error
	}{
		{"nil", nil, nil, UnifiedGC, nil},
		{"missing", map[string]string{}, nil, UnifiedGC, nil},
		{"legacy-v2", map[string]string{"safe_point_version": "v2"}, nil, KeyspaceLevelGC, nil},
		{"legacy-v1", map[string]string{"safe_point_version": "v1"}, nil, UnifiedGC, nil},
		{"legacy-explicit", map[string]string{"safe_point_version": "v2"}, put(KeyspaceLevelGC), KeyspaceLevelGC, nil},
		{"legacy-conversion", map[string]string{"safe_point_version": "v2"}, put(UnifiedGC), "", errs.ErrKeyspaceGCModeImmutable},
		{"repeat-keyspace", map[string]string{GCManagementType: KeyspaceLevelGC}, put(KeyspaceLevelGC), KeyspaceLevelGC, nil},
		{"repeat-unified", map[string]string{GCManagementType: UnifiedGC}, put(UnifiedGC), UnifiedGC, nil},
		{"unified-to-keyspace", map[string]string{GCManagementType: UnifiedGC}, put(KeyspaceLevelGC), "", errs.ErrKeyspaceGCModeImmutable},
		{"keyspace-to-unified", map[string]string{GCManagementType: KeyspaceLevelGC}, put(UnifiedGC), "", errs.ErrKeyspaceGCModeImmutable},
		{"delete-keyspace", map[string]string{GCManagementType: KeyspaceLevelGC}, del, "", errs.ErrKeyspaceGCModeImmutable},
		{"delete-both-keyspace", map[string]string{GCManagementType: KeyspaceLevelGC, "safe_point_version": "v2"}, del, KeyspaceLevelGC, nil},
		{"delete-activates-legacy", map[string]string{GCManagementType: UnifiedGC, "safe_point_version": "v2"}, del, "", errs.ErrKeyspaceGCModeImmutable},
		{"delete-unified", map[string]string{GCManagementType: UnifiedGC}, del, UnifiedGC, nil},
		{"delete-missing-legacy", map[string]string{"safe_point_version": "v2"}, del, KeyspaceLevelGC, nil},
		{"empty-history", map[string]string{GCManagementType: "", "safe_point_version": "v2"}, nil, "", nil},
		{"unknown-history", map[string]string{GCManagementType: "unknown", "safe_point_version": "v2"}, nil, "unknown", nil},
		{"repair-empty", map[string]string{GCManagementType: "", "safe_point_version": "v2"}, put(UnifiedGC), UnifiedGC, nil},
		{"repair-unknown", map[string]string{GCManagementType: "unknown"}, put(UnifiedGC), UnifiedGC, nil},
		{"delete-empty-activates-legacy", map[string]string{GCManagementType: "", "safe_point_version": "v2"}, del, "", errs.ErrKeyspaceGCModeImmutable},
		{"delete-unknown", map[string]string{GCManagementType: "unknown"}, del, UnifiedGC, nil},
		{"put-empty", nil, put(""), "", errs.ErrKeyspaceGCConfigInvalid},
		{"put-unknown", nil, put("unknown"), "", errs.ErrKeyspaceGCConfigInvalid},
		{"put-invalid-then-valid", nil, append(put("unknown"), put(UnifiedGC)...), "", errs.ErrKeyspaceGCConfigInvalid},
		{"put-legacy-same", map[string]string{"safe_point_version": "v2"}, []*Mutation{{Op: OpPut, Key: "safe_point_version", Value: "v2"}}, "", errs.ErrKeyspaceLegacyGCConfigUnsupported},
		{"put-legacy-empty", nil, []*Mutation{{Op: OpPut, Key: "safe_point_version"}}, "", errs.ErrKeyspaceLegacyGCConfigUnsupported},
		{"delete-legacy", map[string]string{"safe_point_version": "v2"}, []*Mutation{{Op: OpDel, Key: "safe_point_version"}}, "", errs.ErrKeyspaceLegacyGCConfigUnsupported},
		{"delete-legacy-absent", nil, []*Mutation{{Op: OpDel, Key: "safe_point_version"}}, "", errs.ErrKeyspaceLegacyGCConfigUnsupported},
	}
	for i, tc := range cases {
		suite.Run(tc.name, func() {
			re := suite.Require()
			original := suite.saveHistoricalGCConfig(uint32(2000+i), tc.stored)
			mutations := append([]*Mutation{{Op: OpPut, Key: "unrelated", Value: "updated"}}, tc.mutations...)
			updated, err := suite.manager.UpdateKeyspaceConfig(original.Name, mutations)
			if tc.wantErr != nil {
				re.ErrorIs(err, tc.wantErr)
				stored, err := suite.manager.LoadKeyspace(original.Name)
				re.NoError(err)
				re.Equal(original.Config, stored.Config, "rejection must not persist any mutation or normalization")
				return
			}
			re.NoError(err)
			want := maps.Clone(tc.stored)
			if want == nil {
				want = map[string]string{}
			}
			want[GCManagementType] = tc.want
			want["unrelated"] = "updated"
			re.Equal(want, updated.Config)
			stored, err := suite.manager.LoadKeyspace(original.Name)
			re.NoError(err)
			re.Equal(want, stored.Config)
		})
	}
}

func (suite *keyspaceTestSuite) TestGCConfigOriginalPreconditionsAndAtomicity() {
	re := suite.Require()
	meta := suite.saveHistoricalGCConfig(3000, map[string]string{"safe_point_version": "v2"})
	unified := UnifiedGC
	_, err := suite.manager.UpdateKeyspaceConfigWithPreconditions(meta.Name, nil, map[string]*string{GCManagementType: &unified})
	re.ErrorIs(err, errs.ErrKeyspaceConfigPreconditionFailed)
	stored, err := suite.manager.LoadKeyspace(meta.Name)
	re.NoError(err)
	re.Equal(meta.Config, stored.Config)
	_, err = suite.manager.UpdateKeyspaceConfig(meta.Name, []*Mutation{{Op: OpPut, Key: "partial", Value: "no"}, {Op: OpType(99)}})
	re.ErrorIs(err, errs.ErrIllegalOperation)
	stored, err = suite.manager.LoadKeyspace(meta.Name)
	re.NoError(err)
	re.Equal(meta.Config, stored.Config)
	updated, err := suite.manager.UpdateKeyspaceConfigWithPreconditions(meta.Name, nil, map[string]*string{GCManagementType: nil})
	re.NoError(err)
	re.Equal(KeyspaceLevelGC, updated.Config[GCManagementType])
	_, err = suite.manager.UpdateKeyspaceConfigWithPreconditions(meta.Name, nil, map[string]*string{GCManagementType: nil})
	re.ErrorIs(err, errs.ErrKeyspaceConfigPreconditionFailed)
}

func (suite *keyspaceTestSuite) TestGCConfigEmptyUpdateNormalizes() {
	re := suite.Require()
	meta := suite.saveHistoricalGCConfig(3001, nil)
	updated, err := suite.manager.UpdateKeyspaceConfig(meta.Name, nil)
	re.NoError(err)
	re.Equal(map[string]string{GCManagementType: UnifiedGC}, updated.Config)
}

func (suite *keyspaceTestSuite) TestGCConfigReadsAndStateChangesPreserveHistory() {
	re := suite.Require()
	for i, config := range []map[string]string{nil, {"safe_point_version": "v2"}, {GCManagementType: "unknown", "safe_point_version": "v2"}} {
		meta := suite.saveHistoricalGCConfig(uint32(3100+i), config)
		byName, err := suite.manager.LoadKeyspace(meta.Name)
		re.NoError(err)
		re.Equal(meta.Config, byName.Config)
		byID, err := suite.manager.LoadKeyspaceByID(meta.GetId())
		re.NoError(err)
		re.Equal(meta.Config, byID.Config)
		_, err = suite.manager.UpdateKeyspaceState(meta.Name, keyspacepb.KeyspaceState_DISABLED, 1)
		re.NoError(err)
		updated, err := suite.manager.UpdateKeyspaceStateByID(meta.GetId(), keyspacepb.KeyspaceState_ARCHIVED, 2)
		re.NoError(err)
		re.Equal(meta.Config, updated.Config)
	}
}

func (suite *keyspaceTestSuite) TestGCConfigReservedAndPreallocatedDefaults() {
	re := suite.Require()
	mode := UnifiedGC
	if kerneltype.IsNextGen() {
		mode = KeyspaceLevelGC
	}
	reserved, err := suite.manager.LoadKeyspaceByID(GetBootstrapKeyspaceID())
	re.NoError(err)
	re.Equal(mode, reserved.Config[GCManagementType])
	delete(reserved.Config, GCManagementType)
	reserved.Config["safe_point_version"] = "v2"
	re.NoError(suite.manager.store.RunInTxn(suite.ctx, func(txn kv.Txn) error { return suite.manager.store.SaveKeyspaceMeta(txn, reserved) }))
	suite.manager.config.(*mockConfig).PreAlloc = []string{"gc_preallocated"}
	re.NoError(suite.manager.Bootstrap())
	loaded, err := suite.manager.LoadKeyspaceByID(reserved.GetId())
	re.NoError(err)
	re.Equal(reserved.Config, loaded.Config, "restart must retain existing reserved metadata")
	re.Eventually(func() bool {
		meta, err := suite.manager.LoadKeyspace("gc_preallocated")
		return err == nil && meta.Config[GCManagementType] == mode && meta.State == keyspacepb.KeyspaceState_ENABLED
	}, time.Second, time.Millisecond)
}

func (suite *keyspaceTestSuite) TestGCConfigPolicyBeforeGroupChanges() {
	re := suite.Require()
	m := suite.manager
	created, err := m.CreateKeyspace(&CreateKeyspaceRequest{Name: "gc_group_policy"})
	re.NoError(err)
	re.NoError(m.kgm.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{{ID: 123, UserKind: endpoint.Basic.String()}}))
	oldGroups, err := m.kgm.GetKeyspaceGroups(0, 0)
	re.NoError(err)
	opposite := KeyspaceLevelGC
	if kerneltype.IsNextGen() {
		opposite = UnifiedGC
	}
	_, err = m.UpdateKeyspaceConfig(created.Name, []*Mutation{
		{Op: OpPut, Key: TSOKeyspaceGroupIDKey, Value: "123"},
		{Op: OpPut, Key: MetaServiceGroupIDKey, Value: "missing"},
		{Op: OpPut, Key: GCManagementType, Value: opposite},
	})
	re.ErrorIs(err, errs.ErrKeyspaceGCModeImmutable)
	groups, err := m.kgm.GetKeyspaceGroups(0, 0)
	re.NoError(err)
	re.Equal(oldGroups, groups)
	loaded, err := m.LoadKeyspace(created.Name)
	re.NoError(err)
	re.Equal(created.Config, loaded.Config)
	// A group validation failure must not persist successful normalization.
	history := suite.saveHistoricalGCConfig(3300, map[string]string{TSOKeyspaceGroupIDKey: "0", UserKindKey: endpoint.Basic.String()})
	for _, id := range []string{"999", "missing", "4294967296"} {
		err := suite.updateTSOGroup(history.Name, id)
		if id == "999" {
			re.ErrorContains(err, "keyspace group 999 not found")
		} else {
			re.ErrorIs(err, errs.ErrKeyspaceGroupIDInvalid)
		}
		loaded, err := m.LoadKeyspace(history.Name)
		re.NoError(err)
		re.Equal(history.Config, loaded.Config)
	}
}

type rejectedGCConfigTransaction struct{ endpoint.KeyspaceStorage }

func (s *rejectedGCConfigTransaction) RunInTxn(ctx context.Context, f func(kv.Txn) error) error {
	return s.KeyspaceStorage.RunInTxn(ctx, func(txn kv.Txn) error {
		if err := f(txn); err != nil {
			return err
		}
		return errors.New("injected transaction rejection")
	})
}

func (suite *keyspaceTestSuite) TestGCConfigTransactionFailureDoesNotNormalize() {
	re := suite.Require()
	meta := suite.saveHistoricalGCConfig(3301, map[string]string{"safe_point_version": "v2"})
	base := suite.manager.store
	suite.manager.store = &rejectedGCConfigTransaction{base}
	_, err := suite.manager.UpdateKeyspaceConfig(meta.Name, []*Mutation{{Op: OpPut, Key: "partial", Value: "no"}})
	suite.manager.store = base
	re.ErrorContains(err, "injected transaction rejection")
	loaded, err := suite.manager.LoadKeyspace(meta.Name)
	re.NoError(err)
	re.Equal(meta.Config, loaded.Config)
}
