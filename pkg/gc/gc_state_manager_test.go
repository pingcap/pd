// Copyright 2025 TiKV Project Authors.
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

package gc

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sasha-s/go-deadlock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/goleak"
	"go.uber.org/zap/zapcore"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/id"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
	"github.com/tikv/pd/server/config"
)

func TestMain(m *testing.M) {
	// Deadlock detection stays enabled, but pooled timers cannot cross synctest
	// bubble boundaries. Set this once before any tests start acquiring locks.
	deadlock.Opts.TimerPool = deadlock.TimerPoolDisabled
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

type gcStateManagerTestSuite struct {
	suite.Suite

	storage  *endpoint.StorageEndpoint
	provider endpoint.GCStateProvider
	manager  *GCStateManager
	clean    func()
	cancel   context.CancelFunc

	keyspacePresets struct {
		// A set of shortcuts for different kinds of keyspaces. Initialized in SetupTest.
		// Tests are suggested to iterate over all these possibilities.

		// All valid keyspaces.
		all []uint32
		// Subset of `all` that can manage their own GC. Includes NullKeyspace and keyspaces configured keyspace-level GC.
		manageable []uint32
		// all - manageable.
		unmanageable []uint32
		// Subset of `all` that uses unified GC (equals to unmanageable + NullKeyspace).
		unifiedGC []uint32
		// A set of not existing keyspace IDs. GC methods are mostly expected to fail on them.
		notExisting []uint32
		// A set of different keyspaceIDs that are expected to be regarded the same as NullKeyspaceID (0xffffffff).
		// NullKeyspaceID is included.
		nullSynonyms []uint32
	}
}

func TestGCStateManager(t *testing.T) {
	suite.Run(t, new(gcStateManagerTestSuite))
}

type newGCStateManagerForTestOptions struct {
	// Nil for generating initial keyspaces by the default preset
	// Non-nil (including empty) for generating specified keyspaces
	specifyInitialKeyspaces []*keyspace.CreateKeyspaceByIDRequest
	serverNodes             int
	etcdServerCfgModifier   func(cfg *embed.Config)
	etcdClientCfgModifier   etcdutil.CreateEtcdClientOpt
	useEnabledKeyspaceIndex bool
	disableWarmupWorkers    bool
	beforeLeader            func(*clientv3.Client)
	metaServiceGroups       map[string]string
}

func (opt *newGCStateManagerForTestOptions) generateKeyspacesByCount(count int) {
	createTime := time.Now().Unix()
	for i := range count {
		id := new(uint32)
		*id = uint32(i + 1)
		opt.specifyInitialKeyspaces = append(opt.specifyInitialKeyspaces, &keyspace.CreateKeyspaceByIDRequest{
			ID:         id,
			Name:       fmt.Sprintf("ks%d", *id),
			Config:     map[string]string{keyspace.GCManagementType: keyspace.KeyspaceLevelGC},
			CreateTime: createTime,
		})
	}
}

func newGCStateManagerForTest(t testing.TB, opt newGCStateManagerForTestOptions) (storage *endpoint.StorageEndpoint, provider endpoint.GCStateProvider, gcStateManager *GCStateManager, clean func(), cancel context.CancelFunc) {
	cfg := config.NewConfig()
	re := require.New(t)
	re.NoError(cfg.Adjust(nil, false))

	var etcdClusterOpt etcdutil.TestEtcdClusterOptions
	etcdClusterOpt.ServerCfgModifier = opt.etcdServerCfgModifier
	etcdClusterOpt.ClientCfgModifier = opt.etcdClientCfgModifier

	numNodes := opt.serverNodes
	if numNodes <= 0 {
		numNodes = 1
	}
	_, client, closeEtcd := etcdutil.NewTestEtcdCluster(t, numNodes, &etcdClusterOpt)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		// The caller only takes ownership after setup succeeds.
		if clean == nil {
			cancel()
			closeEtcd()
		}
	}()
	kvBase := kv.NewEtcdKVBase(client)

	// Simulate a member which id.Allocator may need to check.
	err := kvBase.Save(keypath.ElectionPath(nil), "member1")
	re.NoError(err)

	s := endpoint.NewStorageEndpoint(kvBase, nil)
	allocator := id.NewAllocator(&id.AllocatorParams{
		Client: client,
		Label:  id.KeyspaceLabel,
		Member: "member1",
		Step:   keyspace.AllocStep,
	})
	kgm := keyspace.NewKeyspaceGroupManager(ctx, s, client)
	var mgm *keyspace.MetaServiceGroupManager
	if len(opt.metaServiceGroups) > 0 {
		mgm = keyspace.NewMetaServiceGroupManager(s, opt.metaServiceGroups, nil)
		t.Cleanup(func() { re.NoError(mgm.Close()) })
		for groupID := range opt.metaServiceGroups {
			enabled := true
			re.NoError(mgm.PatchStatus(ctx, groupID, &keyspace.MetaServiceGroupStatusPatch{Enabled: &enabled}))
		}
	}
	keyspaceManager := keyspace.NewKeyspaceManager(ctx, s, mockcluster.NewCluster(ctx, config.NewPersistOptions(cfg)), allocator, &config.KeyspaceConfig{}, kgm, mgm)
	err = kgm.Bootstrap(ctx)
	re.NoError(err)
	err = keyspaceManager.Bootstrap()
	re.NoError(err)

	// The bootstrap keyspace (DefaultKeyspaceID or SystemKeyspaceID) exists automatically after bootstrapping.
	if opt.specifyInitialKeyspaces == nil {
		id := new(uint32)
		*id = 1
		ks1, err := keyspaceManager.CreateKeyspaceByID(&keyspace.CreateKeyspaceByIDRequest{
			ID:         id,
			Name:       "ks1",
			CreateTime: time.Now().Unix(),
		})
		re.NoError(err)
		re.Equal(uint32(1), ks1.GetId())

		*id = 2
		ks2, err := createHistoricalGCKeyspaceByID(t, s, keyspaceManager, &keyspace.CreateKeyspaceByIDRequest{
			ID:         id,
			Name:       "ks2",
			Config:     map[string]string{"gc_management_type": "keyspace_level"},
			CreateTime: time.Now().Unix(),
		})
		re.NoError(err)
		re.Equal(uint32(2), ks2.GetId())

		*id = 3
		ks3, err := keyspaceManager.CreateKeyspaceByID(&keyspace.CreateKeyspaceByIDRequest{
			ID:         id,
			Name:       "ks3",
			CreateTime: time.Now().Unix(),
		})
		re.NoError(err)
		re.Equal(uint32(3), ks3.GetId())

		*id = 4
		ks4, err := keyspaceManager.CreateKeyspaceByID(&keyspace.CreateKeyspaceByIDRequest{
			ID:         id,
			Name:       "ks4",
			CreateTime: time.Now().Unix(),
		})
		re.NoError(err)
		_, err = keyspaceManager.UpdateKeyspaceState("ks4", keyspacepb.KeyspaceState_DISABLED, time.Now().Unix())
		re.NoError(err)
		re.Equal(uint32(4), ks4.GetId())
	} else {
		for _, req := range opt.specifyInitialKeyspaces {
			_, err := createHistoricalGCKeyspaceByID(t, s, keyspaceManager, req)
			re.NoError(err)
		}
	}

	if opt.beforeLeader != nil {
		opt.beforeLeader(client)
	}
	var gcClient *clientv3.Client
	var cutoff int64
	if opt.useEnabledKeyspaceIndex {
		gcClient = client
		cutoff, err = LoadMigrationCutoff(ctx, client)
		re.NoError(err)
	}
	if opt.disableWarmupWorkers {
		cfg.PDServerCfg.GCStateCacheWarmupConcurrency = 0
	}
	gcStateManager = NewGCStateManager(s.GetGCStateProvider(), cfg.PDServerCfg, keyspaceManager, mgm, gcClient, cutoff)
	t.Cleanup(gcStateManager.CloseBarrierMetrics)
	stopGCStateManager := gcStateManager.OnNodeBecomesLeader()
	clean = func() {
		stopGCStateManager()
		closeEtcd()
	}

	return s, s.GetGCStateProvider(), gcStateManager, clean, cancel
}

// createHistoricalGCKeyspaceByID preserves mixed-mode fixtures without weakening public creation.
func createHistoricalGCKeyspaceByID(t testing.TB, storage endpoint.KeyspaceStorage, manager *keyspace.Manager, req *keyspace.CreateKeyspaceByIDRequest) (*keyspacepb.KeyspaceMeta, error) {
	t.Helper()
	original := req.Config
	requestCopy := *req
	requestCopy.Config = maps.Clone(original)
	delete(requestCopy.Config, keyspace.GCManagementType)
	delete(requestCopy.Config, "safe_point_version")
	meta, err := manager.CreateKeyspaceByID(&requestCopy)
	if err != nil {
		return nil, err
	}
	if mode, ok := original[keyspace.GCManagementType]; ok {
		meta.Config[keyspace.GCManagementType] = mode
	}
	if legacy, ok := original["safe_point_version"]; ok {
		if _, present := original[keyspace.GCManagementType]; !present {
			delete(meta.Config, keyspace.GCManagementType)
		}
		meta.Config["safe_point_version"] = legacy
	}
	err = storage.RunInTxn(t.Context(), func(txn kv.Txn) error { return storage.SaveKeyspaceMeta(txn, meta) })
	return meta, err
}

// persistHistoricalGCKeyspace models metadata written before GC mode validation.
func persistHistoricalGCKeyspace(t testing.TB, storage endpoint.KeyspaceStorage, meta *keyspacepb.KeyspaceMeta) {
	t.Helper()
	require.NoError(t, storage.RunInTxn(context.Background(), func(txn kv.Txn) error {
		if err := storage.SaveKeyspaceID(txn, meta.GetId(), meta.Name); err != nil {
			return err
		}
		return storage.SaveKeyspaceMeta(txn, meta)
	}))
}

func TestLegacyGCModeRouting(t *testing.T) {
	storage, _, m, clean, cancel := newGCStateManagerForTest(t, newGCStateManagerForTestOptions{specifyInitialKeyspaces: []*keyspace.CreateKeyspaceByIDRequest{}})
	defer clean()
	defer cancel()
	meta := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42}, Name: "legacy", State: keyspacepb.KeyspaceState_ENABLED, Config: map[string]string{"safe_point_version": "v2"}}
	persistHistoricalGCKeyspace(t, storage, meta)
	// Historical v2 paths must be reused without copying or changing unified state.
	provider := storage.GetGCStateProvider()
	require.NoError(t, provider.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
		if err := wb.SetTxnSafePoint(constant.NullKeyspaceID, 100); err != nil {
			return err
		}
		if err := wb.SetGCSafePoint(constant.NullKeyspaceID, 90); err != nil {
			return err
		}
		if err := wb.SetGCBarrier(constant.NullKeyspaceID, endpoint.NewGCBarrier("unified-barrier", 120, nil)); err != nil {
			return err
		}
		if err := wb.SetTxnSafePoint(42, 20); err != nil {
			return err
		}
		if err := wb.SetGCSafePoint(42, 15); err != nil {
			return err
		}
		return wb.SetGCBarrier(42, endpoint.NewGCBarrier("legacy-barrier", 25, nil))
	}))
	state, err := m.GetGCState(42, false)
	require.NoError(t, err)
	require.Equal(t, uint64(20), state.TxnSafePoint)
	require.Equal(t, uint64(15), state.GCSafePoint)
	require.Len(t, state.GCBarriers, 1)
	require.Equal(t, "legacy-barrier", state.GCBarriers[0].BarrierID)

	for _, exclude := range []bool{false, true} {
		states, err := m.GetAllKeyspacesGCStates(context.Background(), exclude)
		require.NoError(t, err)
		require.True(t, states[42].IsKeyspaceLevel)
		require.Equal(t, uint64(20), states[42].TxnSafePoint)
		if !exclude {
			require.Len(t, states[42].GCBarriers, 1)
		}
	}
	scope, _, source, err := m.loadTxnSafePointKeyspace(context.Background(), 42, true)
	require.NoError(t, err)
	require.Equal(t, uint32(42), scope)
	require.Equal(t, uint32(42), source.sourceID)
	result, err := m.AdvanceTxnSafePoint(42, 22, time.Now())
	require.NoError(t, err)
	require.Equal(t, uint64(22), result.NewTxnSafePoint)
	unified, err := m.GetGCState(constant.NullKeyspaceID, false)
	require.NoError(t, err)
	require.Equal(t, uint64(100), unified.TxnSafePoint)
	require.Equal(t, uint64(90), unified.GCSafePoint)
	require.Len(t, unified.GCBarriers, 1)
	require.Equal(t, "unified-barrier", unified.GCBarriers[0].BarrierID)

	// A legacy keyspace without state keeps the existing zero/empty defaults.
	meta.Keyspace = &keyspacepb.KeyspaceMeta_Id{Id: 43}
	meta.Name = "legacy-empty"
	persistHistoricalGCKeyspace(t, storage, meta)
	empty, err := m.GetGCState(43, false)
	require.NoError(t, err)
	require.True(t, empty.IsKeyspaceLevel)
	require.Zero(t, empty.TxnSafePoint)
	require.Zero(t, empty.GCSafePoint)
	require.Empty(t, empty.GCBarriers)
}

func TestGCNormalizationRejectsStaleMetadataRevision(t *testing.T) {
	for _, legacy := range []string{"v1", "v2"} {
		t.Run(legacy, func(t *testing.T) {
			storage, _, m, clean, cancel := newGCStateManagerForTest(t, newGCStateManagerForTestOptions{specifyInitialKeyspaces: []*keyspace.CreateKeyspaceByIDRequest{}})
			defer clean()
			defer cancel()
			meta := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42}, Name: "legacy", State: keyspacepb.KeyspaceState_ENABLED, Config: map[string]string{"safe_point_version": legacy}}
			persistHistoricalGCKeyspace(t, storage, meta)
			scope, _, source, err := m.loadTxnSafePointKeyspace(context.Background(), 42, true)
			require.NoError(t, err)
			require.Equal(t, uint32(42), source.sourceID)
			if legacy == "v1" {
				require.Equal(t, constant.NullKeyspaceID, scope)
			} else {
				require.Equal(t, uint32(42), scope)
			}
			// Normalize metadata while the GC transaction is in flight, after scope selection.
			hook := "github.com/tikv/pd/pkg/gc/txnSafePointMinStartTSLoaded"
			mutated := false
			require.NoError(t, failpoint.EnableCall(hook, func() {
				mutated = true
				_, err := m.keyspaceManager.UpdateKeyspaceConfig("legacy", []*keyspace.Mutation{{Op: keyspace.OpPut, Key: "unrelated", Value: "value"}})
				require.NoError(t, err)
			}))
			defer func() { require.NoError(t, failpoint.Disable(hook)) }()
			_, updated, err := m.CompatibleUpdateServiceGCSafePoint(42, keypath.GCWorkerServiceSafePointID, 100, math.MaxInt64, time.Now())
			require.True(t, mutated)
			require.False(t, updated)
			require.ErrorIs(t, err, errs.ErrEtcdTxnConflict)
			require.NoError(t, failpoint.Disable(hook))
			_, revision, err := m.keyspaceManager.LoadKeyspaceByIDWithRevision(context.Background(), 42)
			require.NoError(t, err)
			require.Greater(t, revision, source.revision)
			current, err := m.gcMetaStorage.LoadTxnSafePoint(scope)
			require.NoError(t, err)
			require.Zero(t, current)
			_, updated, err = m.CompatibleUpdateServiceGCSafePoint(42, keypath.GCWorkerServiceSafePointID, 100, math.MaxInt64, time.Now())
			require.NoError(t, err)
			require.True(t, updated)
			current, err = m.gcMetaStorage.LoadTxnSafePoint(scope)
			require.NoError(t, err)
			require.Equal(t, uint64(100), current)
		})
	}
}

func (s *gcStateManagerTestSuite) SetupTest() {
	s.storage, s.provider, s.manager, s.clean, s.cancel = newGCStateManagerForTest(s.T(), newGCStateManagerForTestOptions{})

	bootstrapKeyspaceID := keyspace.GetBootstrapKeyspaceID()
	s.keyspacePresets.all = []uint32{constant.NullKeyspaceID, bootstrapKeyspaceID, 1, 2, 3}

	// In NextGen builds, bootstrapKeyspaceID is SystemKeyspaceID (0xFFFFFE) with KeyspaceLevelGC config, so it's manageable.
	// In Classic builds, bootstrapKeyspaceID is DefaultKeyspaceID (0) without KeyspaceLevelGC config, so it's unmanageable.
	if kerneltype.IsNextGen() {
		// NextGen: all keyspaces default to KeyspaceLevelGC
		s.keyspacePresets.manageable = []uint32{constant.NullKeyspaceID, bootstrapKeyspaceID, 1, 2, 3}
		s.keyspacePresets.unmanageable = []uint32{}
		s.keyspacePresets.unifiedGC = []uint32{} // NextGen has no unified GC
	} else {
		s.keyspacePresets.manageable = []uint32{constant.NullKeyspaceID, 2}
		s.keyspacePresets.unmanageable = []uint32{bootstrapKeyspaceID, 1, 3}
		s.keyspacePresets.unifiedGC = []uint32{constant.NullKeyspaceID, bootstrapKeyspaceID, 1, 3}
	}
	s.keyspacePresets.notExisting = []uint32{5, 0xffffff}
	s.keyspacePresets.nullSynonyms = []uint32{constant.NullKeyspaceID, 0x1000000, 0xfffffffe}
}

func (s *gcStateManagerTestSuite) TearDownTest() {
	s.cancel()
	s.clean()
}

type gcStateCacheAccessCount struct {
	hit     int
	slowHit int
	miss    int
}

type gcStateCacheAccessCounters struct {
	sync.Mutex
	gcStateCacheAccessCount
}

type gcStateCacheAccessCounterSnapshot struct {
	gcStateCacheAccessCount
}

func (s *gcStateManagerTestSuite) ensureMarkedLeader() {
	if !s.manager.nodeIsLeader() {
		stopGCStateManager := s.manager.OnNodeBecomesLeader()
		s.T().Cleanup(stopGCStateManager)
	}
}

func (s *gcStateManagerTestSuite) TestGCStateWatchRequiresActiveLeadership() {
	follower := NewGCStateManager(s.provider, s.manager.cfg, s.manager.keyspaceManager, nil, nil, 0)
	_, err := follower.WatchGCStates(context.Background(), true)
	s.Require().ErrorIs(err, errs.ErrNotLeader)
}

func (s *gcStateManagerTestSuite) TestGCStateWatchLeadershipGeneration() {
	re := s.Require()
	stopFirst := s.manager.OnNodeBecomesLeader()
	first, err := s.manager.WatchGCStates(context.Background(), true)
	re.NoError(err)

	stopSecond := s.manager.OnNodeBecomesLeader()
	re.ErrorIs(first.Err(), errs.ErrNotLeader)
	second, err := s.manager.WatchGCStates(context.Background(), true)
	re.NoError(err)

	stopFirst()
	re.NoError(second.Err())
	stopSecond()
	re.ErrorIs(second.Err(), errs.ErrNotLeader)
}

func TestGCStateLeadershipClearsCacheBeforeEnablingReads(t *testing.T) {
	for _, replacingLeader := range []bool{false, true} {
		name := "follower-promotion"
		if replacingLeader {
			name = "leader-replacement"
		}
		t.Run(name, func(t *testing.T) {
			re := require.New(t)
			_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
			defer clean()
			provider := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil).GetGCStateProvider()
			manager := NewGCStateManager(provider, config.PDServerConfig{}, nil, nil, nil, 0)
			defer manager.CloseBarrierMetrics()
			if replacingLeader {
				stop := manager.OnNodeBecomesLeader()
				defer stop()
			}

			writeSafePoint := func(safePoint uint64) {
				re.NoError(provider.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
					return wb.SetGCSafePoint(constant.NullKeyspaceID, safePoint)
				}))
			}
			writeSafePoint(100)
			// Reads can populate the cache even while this manager is a follower.
			state, err := manager.GetGCState(constant.NullKeyspaceID, true)
			re.NoError(err)
			re.Equal(uint64(100), state.GCSafePoint)
			// Another leader advances storage after the cached read.
			writeSafePoint(200)

			resetReached := make(chan struct{})
			releaseReset := make(chan struct{})
			release := sync.OnceFunc(func() { close(releaseReset) })
			const hook = "github.com/tikv/pd/pkg/gc/beforeLeaderGCStateCacheReset"
			re.NoError(failpoint.EnableCall(hook, func() {
				close(resetReached)
				<-releaseReset
			}))
			defer func() { re.NoError(failpoint.Disable(hook)) }()
			leaderReady := make(chan struct{})
			var stopLeader func()
			go func() {
				stopLeader = manager.OnNodeBecomesLeader()
				close(leaderReady)
			}()
			defer func() {
				release()
				select {
				case <-leaderReady:
					stopLeader()
				case <-time.After(5 * time.Second):
					t.Error("leadership initialization did not stop")
				}
			}()
			select {
			case <-resetReached:
			case <-time.After(5 * time.Second):
				t.Fatal("leadership initialization did not reach the cache reset")
			}

			// Cache reads must remain disabled while the stale snapshot is present.
			safePoint, err := manager.CompatibleLoadGCSafePoint(constant.NullKeyspaceID)
			re.NoError(err)
			re.Equal(uint64(200), safePoint)
			release()
			select {
			case <-leaderReady:
			case <-time.After(5 * time.Second):
				t.Fatal("leadership initialization did not finish")
			}
			re.True(manager.nodeIsLeader())
			safePoint, err = manager.CompatibleLoadGCSafePoint(constant.NullKeyspaceID)
			re.NoError(err)
			re.Equal(uint64(200), safePoint)
		})
	}
}

func (s *gcStateManagerTestSuite) TestGCStateWatchLoadsInitialStatesIncrementally() {
	re := s.Require()
	w, err := s.manager.registerGCStateWatcher(context.Background(), false, gcStateWatchConfig{
		initialBatchSize:    2,
		initChannelCapacity: 1,
		liveChannelCapacity: 1,
	})
	re.NoError(err)
	defer w.Close()

	want := make(map[uint32]struct{}, len(s.keyspacePresets.all))
	for _, keyspaceID := range s.keyspacePresets.all {
		want[keyspaceID] = struct{}{}
	}
	got := make(map[uint32]struct{}, len(want))
	var batchSizes []int
	for len(got) < len(want) {
		changes, err := w.RecvBatch(2)
		re.NoError(err)
		batchSizes = append(batchSizes, len(changes))
		for _, change := range changes {
			state := mustUpsert(s.T(), change)
			re.Nil(state.GCBarriers)
			got[state.KeyspaceID] = struct{}{}
		}
	}
	re.Equal([]int{2, 2, 1}, batchSizes)
	re.Equal(want, got)
}

func (s *gcStateManagerTestSuite) TestGCStateWatchSkipsInitialLoading() {
	re := s.Require()
	w, err := s.manager.WatchGCStates(context.Background(), true)
	re.NoError(err)
	defer w.Close()
	re.True(w.initDone)
	select {
	case batch := <-w.initCh:
		re.Fail("initial channel was used", "batch: %+v", batch)
	default:
	}
}

func (s *gcStateManagerTestSuite) TestGCStateWatchCanceledBeforeInitialLoaderDoesNotIterate() {
	re := s.Require()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var iterationStarted atomic.Bool
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesStart", func() {
		iterationStarted.Store(true)
	}))
	defer func() { re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesStart")) }()
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/gc/watchGCStatesRegistered", cancel))
	defer func() { re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/watchGCStatesRegistered")) }()

	// Suppress the automatic loader so this test can model a loader goroutine that
	// starts only after registration has synchronously canceled its watcher.
	w, err := s.manager.registerGCStateWatcher(ctx, true, gcStateWatchConfig{initialBatchSize: 1, liveChannelCapacity: 1})
	re.NoError(err)
	defer w.Close()
	re.ErrorIs(w.Err(), context.Canceled)

	s.manager.loadInitialGCStates(w, 1)
	re.False(iterationStarted.Load())
}

func (s *gcStateManagerTestSuite) TestGCStateWatchLiveSuppressesPausedInitial() {
	re := s.Require()
	const keyspaceID = uint32(2)
	_, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 10, time.Now())
	re.NoError(err)

	reached := make(chan struct{})
	release := make(chan struct{})
	var reachedOnce, releaseOnce sync.Once
	releaseLoader := func() { releaseOnce.Do(func() { close(release) }) }
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/gc/watchGCStatesInitialStateLoaded", func(id uint32) {
		if id == keyspaceID {
			reachedOnce.Do(func() { close(reached) })
			<-release
		}
	}))
	defer func() { re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/watchGCStatesInitialStateLoaded")) }()
	defer releaseLoader()

	w, err := s.manager.registerGCStateWatcher(context.Background(), false, gcStateWatchConfig{initialBatchSize: 1, initChannelCapacity: 16, liveChannelCapacity: 4})
	re.NoError(err)
	defer w.Close()
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		re.FailNow("initial loader did not reach keyspace 2")
	}

	_, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 20, time.Now())
	re.NoError(err)
	for {
		changes, err := w.RecvBatch(1)
		re.NoError(err)
		state, ok := changes[0].Upsert()
		if ok && state.KeyspaceID == keyspaceID && state.TxnSafePoint == 20 {
			break
		}
	}
	releaseLoader()

	re.Eventually(func() bool {
		for {
			change, ok, err := w.receiveOne(false)
			re.NoError(err)
			if !ok {
				return w.initDone
			}
			state, upsert := change.Upsert()
			re.False(upsert && state.KeyspaceID == keyspaceID && state.TxnSafePoint == 10)
		}
	}, 5*time.Second, 10*time.Millisecond)
}

func (s *gcStateManagerTestSuite) TestGCStateWatchInitialFailureTerminatesWatcher() {
	re := s.Require()
	const errorMessage = "injected initial watch failure"
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/gc/iterateAllKeyspacesGCStatesError", fmt.Sprintf(`return(%q)`, errorMessage)))
	defer func() { re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/iterateAllKeyspacesGCStatesError")) }()

	w, err := s.manager.WatchGCStates(context.Background(), false)
	re.NoError(err)
	_, err = w.RecvBatch(1)
	re.ErrorContains(err, errorMessage)
	re.Eventually(func() bool {
		s.manager.mu.RLock()
		defer s.manager.mu.RUnlock()
		_, ok := s.manager.watchers[w.id]
		return !ok
	}, 5*time.Second, 10*time.Millisecond)
}

func (s *gcStateManagerTestSuite) TestGCStateWatchFullInitChannelDoesNotHoldManagerMutex() {
	re := s.Require()
	stop := s.manager.OnNodeBecomesLeader()
	w, err := s.manager.registerGCStateWatcher(context.Background(), false, gcStateWatchConfig{
		initialBatchSize:    1,
		initChannelCapacity: 1,
		liveChannelCapacity: 1,
	})
	re.NoError(err)
	re.Eventually(func() bool { return len(w.initCh) == cap(w.initCh) }, 5*time.Second, 10*time.Millisecond)

	mutationDone := make(chan error, 1)
	go func() {
		_, err := s.manager.AdvanceTxnSafePoint(2, 1, time.Now())
		mutationDone <- err
	}()
	select {
	case err := <-mutationDone:
		re.NoError(err)
	case <-time.After(5 * time.Second):
		re.FailNow("manager mutation blocked behind the initial state loader")
	}

	teardownDone := make(chan struct{})
	go func() {
		stop()
		close(teardownDone)
	}()
	select {
	case <-teardownDone:
	case <-time.After(5 * time.Second):
		re.FailNow("leadership teardown blocked behind the initial state loader")
	}
	w.Close()
	re.Eventually(func() bool {
		s.manager.mu.RLock()
		defer s.manager.mu.RUnlock()
		_, ok := s.manager.watchers[w.id]
		return !ok
	}, 5*time.Second, 10*time.Millisecond)
}

func (s *gcStateManagerTestSuite) TestGCStateWatchConcurrentCloseIsIdempotent() {
	re := s.Require()
	stop := s.manager.OnNodeBecomesLeader()
	w, err := s.manager.WatchGCStates(context.Background(), false)
	re.NoError(err)

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		w.Close()
	}()
	go func() {
		defer wg.Done()
		s.manager.terminateGCStateWatcher(w, errors.New("initial load failed"), watcherTerminationInitError)
	}()
	go func() {
		defer wg.Done()
		stop()
	}()
	wg.Wait()
	re.Error(w.Err())
	s.manager.mu.RLock()
	_, ok := s.manager.watchers[w.id]
	s.manager.mu.RUnlock()
	re.False(ok)
}

func (s *gcStateManagerTestSuite) trackGCStateCacheAccessCounters() *gcStateCacheAccessCounters {
	tracker := &gcStateCacheAccessCounters{}
	failpointName := "github.com/tikv/pd/pkg/gc/getGCStateCacheAccess"
	// Track cache access through a failpoint instead of reading Prometheus metrics directly.
	// This keeps the test local to this suite and avoids adding a direct go.mod dependency
	// on Prometheus' client_model package just for test assertions.
	s.Require().NoError(failpoint.EnableCall(failpointName, func(result string) {
		tracker.Lock()
		defer tracker.Unlock()
		switch result {
		case "hit":
			tracker.hit++
		case "slow_hit":
			tracker.slowHit++
		case "miss":
			tracker.miss++
		default:
			s.Require().FailNowf("unexpected GC state cache access result", "result: %s", result)
		}
	}))
	s.T().Cleanup(func() {
		s.Require().NoError(failpoint.Disable(failpointName))
	})
	return tracker
}

func (c *gcStateCacheAccessCounters) snapshot() gcStateCacheAccessCounterSnapshot {
	c.Lock()
	defer c.Unlock()
	return gcStateCacheAccessCounterSnapshot{
		gcStateCacheAccessCount: c.gcStateCacheAccessCount,
	}
}

func (s *gcStateManagerTestSuite) checkTxnSafePoint(keyspaceID uint32, expectedTxnSafePoint uint64) {
	re := s.Require()
	state, err := s.manager.GetGCState(keyspaceID, true)
	re.NoError(err)
	re.Equal(expectedTxnSafePoint, state.TxnSafePoint)
}

func (s *gcStateManagerTestSuite) setTiDBMinStartTS(keyspaceID uint32, instance string, ts uint64) {
	re := s.Require()
	keyspaceID, _, err := s.manager.redirectKeyspace(keyspaceID, true)
	re.NoError(err)
	prefix := keypath.CompatibleTiDBMinStartTSPrefix(keyspaceID)
	key := prefix + instance
	err = s.storage.Save(key, strconv.FormatUint(ts, 10))
	re.NoError(err)
}

func (s *gcStateManagerTestSuite) deleteTiDBMinStartTS(keyspaceID uint32, instance string) {
	re := s.Require()
	keyspaceID, _, err := s.manager.redirectKeyspace(keyspaceID, true)
	re.NoError(err)
	prefix := keypath.CompatibleTiDBMinStartTSPrefix(keyspaceID)
	key := prefix + instance
	err = s.storage.Remove(key)
	re.NoError(err)
}

func (s *gcStateManagerTestSuite) putLegacyGCWorkerServiceSafePoint(keyspaceID uint32, initialValue uint64) {
	re := s.Require()
	redirectedKeyspaceID, _, err := s.manager.redirectKeyspace(keyspaceID, false)
	re.NoError(err)
	re.Equal(keyspaceID, redirectedKeyspaceID, "legacy service safe point is not applicable for non-null keyspaces configured in unified GC mode")
	key := keypath.ServiceGCSafePointPath(keypath.GCWorkerServiceSafePointID)
	if keyspaceID != constant.NullKeyspaceID {
		key = keypath.ServiceSafePointV2Path(keyspaceID, keypath.GCWorkerServiceSafePointID)
	}
	ssp := &endpoint.ServiceSafePoint{
		ServiceID:  keypath.GCWorkerServiceSafePointID,
		ExpiredAt:  math.MaxInt64,
		SafePoint:  initialValue,
		KeyspaceID: keyspaceID,
	}
	sspStr, err := json.Marshal(ssp)
	re.NoError(err)
	err = s.storage.Save(key, string(sspStr))
	re.NoError(err)
}

func (s *gcStateManagerTestSuite) getLegacyGCWorkerServiceSafePoint(keyspaceID uint32) *endpoint.ServiceSafePoint {
	re := s.Require()
	// Use the reading method provided in GCStateProvider instead of reading etcd directly to avoid the potential
	// mistake to read different path from that should actually be read.
	_, ssps, err := s.provider.CompatibleLoadAllServiceGCSafePoints(keyspaceID)
	re.NoError(err)
	for _, ssp := range ssps {
		if ssp.ServiceID == keypath.GCWorkerServiceSafePointID {
			return ssp
		}
	}
	return nil
}

func (s *gcStateManagerTestSuite) TestAdvanceTxnSafePointBasic() {
	re := s.Require()
	now := time.Now()

	for _, keyspaceID := range s.keyspacePresets.all {
		s.checkTxnSafePoint(keyspaceID, 0)
	}

	for _, keyspaceID := range s.keyspacePresets.manageable {
		res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 10, now)
		re.NoError(err)
		re.Equal(uint64(0), res.OldTxnSafePoint)
		re.Equal(uint64(10), res.NewTxnSafePoint)
		re.Equal(uint64(10), res.Target)
		re.Empty(res.BlockerDescription)

		s.checkTxnSafePoint(keyspaceID, 10)

		// Allows updating with the same value (no effect).
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 10, now)
		re.NoError(err)
		re.Equal(uint64(10), res.OldTxnSafePoint)
		re.Equal(uint64(10), res.NewTxnSafePoint)
		re.Equal(uint64(10), res.Target)
		re.Empty(res.BlockerDescription)

		// Does not allow decreasing.
		_, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 9, now)
		re.Error(err)
		re.ErrorIs(err, errs.ErrDecreasingTxnSafePoint)

		// Does not test blocking by GC barriers here. It will be separated in another test case.
	}

	for _, keyspaceID := range s.keyspacePresets.unmanageable {
		_, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 20, now)
		re.Error(err)
		re.ErrorIs(err, errs.ErrGCOnInvalidKeyspace)
		// Updated in previous loop when updating NullKeyspaceID.
		s.checkTxnSafePoint(keyspaceID, 10)
	}

	for _, keyspaceID := range s.keyspacePresets.notExisting {
		_, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 30, now)
		re.Error(err)
		re.ErrorIs(err, errs.ErrKeyspaceNotFound)
	}

	for i, keyspaceID := range s.keyspacePresets.nullSynonyms {
		// Previously updated to 10. Update to 10+i+1 in i-th loop.
		res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, uint64(10+i+1), now)
		re.NoError(err)
		re.Equal(uint64(10+i), res.OldTxnSafePoint)
		re.Equal(uint64(10+i+1), res.NewTxnSafePoint)

		for _, checkingKeyspaceID := range s.keyspacePresets.unifiedGC {
			s.checkTxnSafePoint(checkingKeyspaceID, uint64(10+i+1))
		}
		for _, checkingKeyspaceID := range s.keyspacePresets.nullSynonyms {
			s.checkTxnSafePoint(checkingKeyspaceID, uint64(10+i+1))
		}
	}
}

func (s *gcStateManagerTestSuite) TestAdvanceGCSafePointBasic() {
	re := s.Require()

	checkGCSafePoint := func(keyspaceID uint32, expectedGCSafePoint uint64) {
		state, err := s.manager.GetGCState(keyspaceID, true)
		re.NoError(err)
		re.Equal(expectedGCSafePoint, state.GCSafePoint)
	}

	for _, keyspaceID := range s.keyspacePresets.all {
		checkGCSafePoint(keyspaceID, 0)
	}

	for _, keyspaceID := range slices.Concat(s.keyspacePresets.manageable, s.keyspacePresets.nullSynonyms) {
		// Txn safe point is not set yet. It should fail first.
		_, _, err := s.manager.AdvanceGCSafePoint(keyspaceID, 10)
		re.Error(err)
		re.ErrorIs(err, errs.ErrGCSafePointExceedsTxnSafePoint)

		// Check there's no effect.
		checkGCSafePoint(keyspaceID, 0)
	}

	for _, keyspaceID := range s.keyspacePresets.unmanageable {
		// Keyspace check is prior to all other errors.
		_, _, err := s.manager.AdvanceGCSafePoint(keyspaceID, 10)
		re.Error(err)
		re.ErrorIs(err, errs.ErrGCOnInvalidKeyspace)
	}

	for _, keyspaceID := range s.keyspacePresets.notExisting {
		_, _, err := s.manager.AdvanceGCSafePoint(keyspaceID, 10)
		re.Error(err)
		re.ErrorIs(err, errs.ErrKeyspaceNotFound)
	}

	for _, keyspaceID := range s.keyspacePresets.manageable {
		_, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 10, time.Now())
		re.NoError(err)

		oldValue, newValue, err := s.manager.AdvanceGCSafePoint(keyspaceID, 5)
		re.NoError(err)
		re.Equal(uint64(0), oldValue)
		re.Equal(uint64(5), newValue)
		checkGCSafePoint(keyspaceID, 5)

		oldValue, newValue, err = s.manager.AdvanceGCSafePoint(keyspaceID, 10)
		re.NoError(err)
		re.Equal(uint64(5), oldValue)
		re.Equal(uint64(10), newValue)
		checkGCSafePoint(keyspaceID, 10)

		_, _, err = s.manager.AdvanceGCSafePoint(keyspaceID, 11)
		re.Error(err)
		re.ErrorIs(err, errs.ErrGCSafePointExceedsTxnSafePoint)

		// Allows updating with the same value (no effect).
		oldValue, newValue, err = s.manager.AdvanceGCSafePoint(keyspaceID, 10)
		re.NoError(err)
		re.Equal(uint64(10), oldValue)
		re.Equal(uint64(10), newValue)

		// Does not allow decreasing.
		_, _, err = s.manager.AdvanceGCSafePoint(keyspaceID, 9)
		re.Error(err)
		re.ErrorIs(err, errs.ErrDecreasingGCSafePoint)
	}

	_, err := s.manager.AdvanceTxnSafePoint(constant.NullKeyspaceID, 30, time.Now())
	re.NoError(err)
	for i, keyspaceID := range s.keyspacePresets.nullSynonyms {
		// The GC safe point in Already updated to 10 in previous check. So in i-th loop here, we update from 10+i to
		// 10+i+1.
		oldValue, newValue, err := s.manager.AdvanceGCSafePoint(keyspaceID, uint64(10+i+1))
		re.NoError(err)
		re.Equal(uint64(10+i), oldValue)
		re.Equal(uint64(10+i+1), newValue)
		for _, checkingKeyspaceID := range slices.Concat(s.keyspacePresets.unifiedGC, s.keyspacePresets.nullSynonyms) {
			checkGCSafePoint(checkingKeyspaceID, uint64(10+i+1))
		}
	}
}

func (s *gcStateManagerTestSuite) testCompatibleGCSafePointUpdateSequentiallyImpl(keyspaceID uint32, loadFunc func(keyspaceID uint32) (uint64, error)) {
	re := s.Require()
	curGCSafePoint := uint64(0)
	// Update GC safe point with asc value.
	for id := 10; id < 20; id++ {
		safePoint, err := loadFunc(keyspaceID)
		re.NoError(err)
		re.Equal(curGCSafePoint, safePoint)
		previousGCSafePoint := curGCSafePoint
		curGCSafePoint = uint64(id)
		// Blocked by txn safe point.
		_, _, err = s.manager.CompatibleUpdateGCSafePoint(keyspaceID, curGCSafePoint)
		re.Error(err)
		re.ErrorIs(err, errs.ErrGCSafePointExceedsTxnSafePoint)
		_, err = s.manager.AdvanceTxnSafePoint(keyspaceID, curGCSafePoint, time.Now())
		re.NoError(err)
		oldGCSafePoint, newGCSafePoint, err := s.manager.CompatibleUpdateGCSafePoint(keyspaceID, curGCSafePoint)
		re.NoError(err)
		re.Equal(previousGCSafePoint, oldGCSafePoint)
		re.Equal(curGCSafePoint, newGCSafePoint)
	}

	gcSafePoint, err := s.manager.CompatibleLoadGCSafePoint(keyspaceID)
	re.NoError(err)
	re.Equal(curGCSafePoint, gcSafePoint)
	// Update with smaller value should be failed.
	oldGCSafePoint, newGCSafePoint, err := s.manager.CompatibleUpdateGCSafePoint(keyspaceID, gcSafePoint-5)
	re.NoError(err)
	re.Equal(gcSafePoint, oldGCSafePoint)
	re.Equal(gcSafePoint, newGCSafePoint)
	curGCSafePoint, err = s.manager.CompatibleLoadGCSafePoint(keyspaceID)
	re.NoError(err)
	// Current GC safe point should not change since the update value was smaller
	re.Equal(gcSafePoint, curGCSafePoint)
}

func (s *gcStateManagerTestSuite) TestCompatibleUpdateGCSafePointSequentiallyWithLegacyLoad() {
	re := s.Require()

	for _, keyspaceID := range s.keyspacePresets.manageable {
		s.testCompatibleGCSafePointUpdateSequentiallyImpl(keyspaceID, func(keyspaceID uint32) (uint64, error) {
			return s.manager.CompatibleLoadGCSafePoint(keyspaceID)
		})
	}

	// Legacy load must bypass the local cache once this PD node is no longer leader.
	const keyspaceID = uint32(2)
	_, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 200, time.Now())
	re.NoError(err)
	_, newGCSafePoint, err := s.manager.CompatibleUpdateGCSafePoint(keyspaceID, 100)
	re.NoError(err)
	re.Equal(uint64(100), newGCSafePoint)

	gcSafePoint, err := s.manager.CompatibleLoadGCSafePoint(keyspaceID)
	re.NoError(err)
	re.Equal(uint64(100), gcSafePoint)

	cachedState, ok := s.manager.gcStateCache.load(keyspaceID)
	re.True(ok)
	re.Equal(uint64(100), cachedState.GCSafePoint)

	err = s.provider.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
		return wb.SetGCSafePoint(keyspaceID, 101)
	})
	re.NoError(err)
	oldGeneration := s.manager.activeGeneration.Swap(nil)
	defer s.manager.activeGeneration.Store(oldGeneration)

	gcSafePoint, err = s.manager.CompatibleLoadGCSafePoint(keyspaceID)
	re.NoError(err)
	re.Equal(uint64(101), gcSafePoint)
}

func (s *gcStateManagerTestSuite) TestCompatibleUpdateGCSafePointSequentiallyWithNewLoad() {
	for _, keyspaceID := range s.keyspacePresets.manageable {
		s.testCompatibleGCSafePointUpdateSequentiallyImpl(keyspaceID, func(keyspaceID uint32) (uint64, error) {
			state, err := s.manager.GetGCState(keyspaceID, true)
			if err != nil {
				return 0, err
			}
			return state.GCSafePoint, nil
		})
	}
}

func (s *gcStateManagerTestSuite) testCompatibleGCSafePointUpdateConcurrentlyImpl(keyspaceID uint32) {
	maxGCSafePoint := uint64(1000)
	wg := sync.WaitGroup{}
	re := s.Require()

	// Advance txn safe point first, otherwise the GC safe point can't be advanced.
	_, err := s.manager.AdvanceTxnSafePoint(keyspaceID, maxGCSafePoint, time.Now())
	re.NoError(err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 20)

	// Update GC safe point concurrently
	for id := range 20 {
		wg.Add(1)
		go func(step uint64) {
		loop:
			for gcSafePoint := step; gcSafePoint <= maxGCSafePoint; gcSafePoint += step {
				select {
				case <-ctx.Done():
					break loop
				default:
				}

				// Mix using new and legacy API
				var err error
				if (gcSafePoint/step)%2 == 0 {
					_, _, err = s.manager.AdvanceGCSafePoint(keyspaceID, gcSafePoint)
					if err != nil && errors.ErrorEqual(err, errs.ErrDecreasingGCSafePoint) {
						err = nil
					}
				} else {
					_, _, err = s.manager.CompatibleUpdateGCSafePoint(keyspaceID, gcSafePoint)
				}
				if err != nil {
					errCh <- err
					cancel()
					break
				}
			}
			wg.Done()
		}(uint64(id + 1))
	}
	wg.Wait()
	select {
	case err := <-errCh:
		re.NoError(err)
	default:
	}
	gcSafePoint, err := s.manager.CompatibleLoadGCSafePoint(keyspaceID)
	re.NoError(err)
	re.Equal(maxGCSafePoint, gcSafePoint)
}

func (s *gcStateManagerTestSuite) TestCompatibleGCSafePointUpdateConcurrently() {
	for _, keyspaceID := range s.keyspacePresets.manageable {
		s.testCompatibleGCSafePointUpdateConcurrentlyImpl(keyspaceID)
	}
}

func (s *gcStateManagerTestSuite) TestCompatibleServiceGCSafePointUpdateNullKeyspace() {
	keyspaceID := constant.NullKeyspaceID
	as := assert.New(s.T())
	re := s.Require()
	gcWorkerServiceID := "gc_worker"
	cdcServiceID := "cdc"
	brServiceID := "br"
	nativeBRServiceID := "native_br"
	cdcServiceSafePoint := uint64(10)
	gcWorkerSafePoint := uint64(8)
	nativeBRSafePoint := uint64(14)
	brSafePoint := uint64(15)

	wg := sync.WaitGroup{}
	wg.Add(6)
	// Updating the service safe point for cdc to 10 should success
	go func() {
		defer wg.Done()
		min, updated, err := s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, cdcServiceID, cdcServiceSafePoint, 10000, time.Now())
		if !as.NoError(err) || !as.True(updated) || !as.NotNil(min) {
			return
		}
		// The service will init the service safepoint to 0(<10 for cdc) for gc_worker.
		as.Equal(gcWorkerServiceID, min.ServiceID)
	}()

	// Updating the service safe point for br to 15 should success
	go func() {
		defer wg.Done()
		min, updated, err := s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, brServiceID, brSafePoint, 10000, time.Now())
		if !as.NoError(err) || !as.True(updated) || !as.NotNil(min) {
			return
		}
		// the service will init the service safepoint to 0(<10 for cdc) for gc_worker.
		as.Equal(gcWorkerServiceID, min.ServiceID)
	}()

	// Updating the service safe point to 8 for gc_worker should be success
	go func() {
		defer wg.Done()
		// update with valid ttl for gc_worker should be success.
		min, updated, err := s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, gcWorkerServiceID, gcWorkerSafePoint, math.MaxInt64, time.Now())
		if !as.NoError(err) || !as.True(updated) || !as.NotNil(min) {
			return
		}
		// the current min safepoint should be 8 for gc_worker(cdc 10)
		as.Equal(gcWorkerSafePoint, min.SafePoint)
		as.Equal(gcWorkerServiceID, min.ServiceID)
	}()

	// Updating the service safe point to 14 for native_br should succeed
	go func() {
		defer wg.Done()
		// update with valid ttl for native_br should succeed
		min, updated, err := s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, nativeBRServiceID, nativeBRSafePoint, math.MaxInt64, time.Now())
		if !as.NoError(err) || !as.True(updated) || !as.NotNil(min) {
			return
		}
		// the current min safepoint should be 8 for gc_worker(cdc 10)
		as.Equal(gcWorkerServiceID, min.ServiceID)
	}()

	go func() {
		defer wg.Done()
		// Updating the service safe point of gc_worker's service with ttl not infinity should be failed.
		_, updated, err := s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, gcWorkerServiceID, 10000, 10, time.Now())
		if !as.Error(err) {
			return
		}
		as.False(updated)
	}()

	// Updating the service safe point with negative ttl should be failed.
	go func() {
		defer wg.Done()
		brTTL := int64(-100)
		_, updated, err := s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, brServiceID, uint64(10000), brTTL, time.Now())
		if !as.NoError(err) {
			return
		}
		as.False(updated)
	}()

	wg.Wait()
	// Updating the service safe point to 15(>10 for cdc) for gc_worker
	gcWorkerSafePoint = uint64(15)
	min, updated, err := s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, gcWorkerServiceID, gcWorkerSafePoint, math.MaxInt64, time.Now())
	re.NoError(err)
	re.True(updated)
	re.Equal(cdcServiceID, min.ServiceID)
	re.Equal(cdcServiceSafePoint, min.SafePoint)

	// The value shouldn't be updated with current service safe point smaller than the min safe point.
	brTTL := int64(100)
	brSafePoint = min.SafePoint - 5
	min, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, brServiceID, brSafePoint, brTTL, time.Now())
	re.NoError(err)
	re.False(updated)

	brSafePoint = min.SafePoint + 10
	_, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, brServiceID, brSafePoint, brTTL, time.Now())
	re.NoError(err)
	re.True(updated)
}

func (s *gcStateManagerTestSuite) TestCompatibleServiceGCSafePointRoundingTTL() {
	re := s.Require()

	var maxTTL int64 = 9223372036

	for _, keyspaceID := range s.keyspacePresets.manageable {
		_, updated, err := s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, "svc1", 10, maxTTL, time.Now())
		re.NoError(err)
		re.True(updated)

		state, err := s.manager.GetGCState(keyspaceID, false)
		re.NoError(err)
		re.Len(state.GCBarriers, 1)
		re.Equal("svc1", state.GCBarriers[0].BarrierID)
		re.NotNil(state.GCBarriers[0].ExpirationTime)
		// The given `maxTTL` is valid but super large.
		re.True(state.GCBarriers[0].ExpirationTime.After(time.Now().Add(time.Hour*24*365*10)), state.GCBarriers[0].ExpirationTime)

		_, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, "svc1", 10, maxTTL+1, time.Now())
		re.NoError(err)
		re.True(updated)

		state, err = s.manager.GetGCState(keyspaceID, false)
		re.NoError(err)
		re.Len(state.GCBarriers, 1)
		re.Equal("svc1", state.GCBarriers[0].BarrierID)
		re.Nil(state.GCBarriers[0].ExpirationTime)
		// Nil in GCBarrier.ExpirationTime represents never expires.
		re.False(state.GCBarriers[0].IsExpired(time.Now().Add(time.Hour*24*365*10)), state.GCBarriers[0])
	}
}

func (s *gcStateManagerTestSuite) getGCBarrier(keyspaceID uint32, barrierID string) *endpoint.GCBarrier {
	re := s.Require()
	state, err := s.manager.GetGCState(keyspaceID, false)
	re.NoError(err)
	idx := slices.IndexFunc(state.GCBarriers, func(b *endpoint.GCBarrier) bool {
		return b.BarrierID == barrierID
	})
	if idx == -1 {
		return nil
	}
	return state.GCBarriers[idx]
}

func (s *gcStateManagerTestSuite) getAllGCBarriers(keyspaceID uint32) []*endpoint.GCBarrier {
	re := s.Require()
	state, err := s.manager.GetGCState(keyspaceID, false)
	re.NoError(err)
	return state.GCBarriers
}

func (s *gcStateManagerTestSuite) getGlobalGCBarrier(barrierID string) *endpoint.GlobalGCBarrier {
	re := s.Require()
	barrier, err := s.manager.gcMetaStorage.LoadGlobalGCBarrier(barrierID)
	re.NoError(err)
	return barrier
}

func (s *gcStateManagerTestSuite) getAllGlobalGCBarriers() []*endpoint.GlobalGCBarrier {
	re := s.Require()
	barriers, err := s.manager.gcMetaStorage.LoadAllGlobalGCBarriers()
	re.NoError(err)
	return barriers
}

// ptime is a helper for getting pointer of time.
func ptime(t time.Time) *time.Time {
	return &t
}

func (s *gcStateManagerTestSuite) TestGCBarriers() {
	re := s.Require()

	now := time.Date(2025, 03, 06, 11, 50, 30, 0, time.Local)

	for _, keyspaceID := range s.keyspacePresets.all {
		re.Empty(s.getAllGCBarriers(keyspaceID))
	}

	// Test basic functionality within a single keyspace.
	for _, keyspaceID := range s.keyspacePresets.manageable {
		b, err := s.manager.SetGCBarrier(keyspaceID, "b1", 10, time.Hour, now)
		re.NoError(err)
		expected := endpoint.NewGCBarrier("b1", 10, ptime(now.Add(time.Hour)))
		re.Equal(expected, b)
		re.Len(s.getAllGCBarriers(keyspaceID), 1)
		re.Equal(expected, s.getGCBarrier(keyspaceID, "b1"))

		// Empty barrierID is forbidden.
		_, err = s.manager.SetGCBarrier(keyspaceID, "", 10, time.Hour, now)
		re.Error(err)
		re.ErrorIs(err, errs.ErrInvalidArgument)
		_, err = s.manager.DeleteGCBarrier(keyspaceID, "")
		re.Error(err)
		re.ErrorIs(err, errs.ErrInvalidArgument)

		// Non-positive TTL is forbidden.
		_, err = s.manager.SetGCBarrier(keyspaceID, "b1", 10, 0, now)
		re.Error(err)
		re.ErrorIs(err, errs.ErrInvalidArgument)
		_, err = s.manager.SetGCBarrier(keyspaceID, "b2", 10, 0, now)
		re.Error(err)
		re.ErrorIs(err, errs.ErrInvalidArgument)
		// b1 is not changed.
		re.Equal(expected, s.getGCBarrier(keyspaceID, "b1"))
		// b2 still doesn't exist.
		re.Nil(s.getGCBarrier(keyspaceID, "b2"))

		// Updating the value of the existing GC barrier
		b, err = s.manager.SetGCBarrier(keyspaceID, "b1", 15, time.Hour, now)
		re.NoError(err)
		expected = endpoint.NewGCBarrier("b1", 15, ptime(now.Add(time.Hour)))
		re.Equal(expected, b)
		re.Len(s.getAllGCBarriers(keyspaceID), 1)
		re.Equal(expected, s.getGCBarrier(keyspaceID, "b1"))

		b, err = s.manager.SetGCBarrier(keyspaceID, "b1", 15, time.Hour*2, now)
		re.NoError(err)
		expected = endpoint.NewGCBarrier("b1", 15, ptime(now.Add(time.Hour*2)))
		re.Equal(expected, b)
		re.Len(s.getAllGCBarriers(keyspaceID), 1)
		re.Equal(expected, s.getGCBarrier(keyspaceID, "b1"))

		// Allows shrinking the barrier ts.
		b, err = s.manager.SetGCBarrier(keyspaceID, "b1", 10, time.Hour, now)
		re.NoError(err)
		expected = endpoint.NewGCBarrier("b1", 10, ptime(now.Add(time.Hour)))
		re.Equal(expected, b)
		re.Len(s.getAllGCBarriers(keyspaceID), 1)
		re.Equal(expected, s.getGCBarrier(keyspaceID, "b1"))

		// Never expiring
		b, err = s.manager.SetGCBarrier(keyspaceID, "b1", 10, time.Duration(math.MaxInt64), now)
		re.NoError(err)
		expected = endpoint.NewGCBarrier("b1", 10, nil)
		re.Equal(expected, b)
		re.Len(s.getAllGCBarriers(keyspaceID), 1)
		re.Equal(expected, s.getGCBarrier(keyspaceID, "b1"))

		// GC barriers blocks the txn safe point.
		res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 5, now)
		re.NoError(err)
		re.Equal(uint64(0), res.OldTxnSafePoint)
		re.Equal(uint64(5), res.NewTxnSafePoint)
		re.Empty(res.BlockerDescription)
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 10, now)
		re.NoError(err)
		re.Equal(uint64(5), res.OldTxnSafePoint)
		re.Equal(uint64(10), res.NewTxnSafePoint)
		re.Empty(res.BlockerDescription)
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 15, now)
		re.NoError(err)
		re.Equal(uint64(10), res.OldTxnSafePoint)
		re.Equal(uint64(10), res.NewTxnSafePoint)
		re.Equal(uint64(15), res.Target)
		re.Contains(res.BlockerDescription, "BarrierID: \"b1\"")
		s.checkTxnSafePoint(keyspaceID, 10)

		_, err = s.manager.SetGCBarrier(keyspaceID, "b1", 15, time.Hour, now)
		re.NoError(err)
		// AdvanceTxnSafePoint advances the txn safe point as much as possible.
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 20, now)
		re.NoError(err)
		re.Equal(uint64(10), res.OldTxnSafePoint)
		re.Equal(uint64(15), res.NewTxnSafePoint)
		re.Equal(uint64(20), res.Target)
		re.Contains(res.BlockerDescription, "BarrierID: \"b1\"")

		// Multiple GC barriers
		_, err = s.manager.SetGCBarrier(keyspaceID, "b1", 20, time.Hour, now)
		re.NoError(err)
		_, err = s.manager.SetGCBarrier(keyspaceID, "b2", 20, time.Hour, now)
		re.NoError(err)
		re.Len(s.getAllGCBarriers(keyspaceID), 2)
		expected = endpoint.NewGCBarrier("b1", 20, ptime(now.Add(time.Hour)))
		re.Equal(expected, s.getGCBarrier(keyspaceID, "b1"))
		expected = endpoint.NewGCBarrier("b2", 20, ptime(now.Add(time.Hour)))
		re.Equal(expected, s.getGCBarrier(keyspaceID, "b2"))

		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 25, now)
		re.NoError(err)
		re.Equal(uint64(15), res.OldTxnSafePoint)
		re.Equal(uint64(20), res.NewTxnSafePoint)
		re.Equal(uint64(25), res.Target)
		re.NotEmpty(res.BlockerDescription)

		// When there are different GC barriers, block with the minimum one.
		_, err = s.manager.SetGCBarrier(keyspaceID, "b1", 25, time.Hour, now)
		re.NoError(err)
		_, err = s.manager.SetGCBarrier(keyspaceID, "b2", 27, time.Hour, now)
		re.NoError(err)
		re.Len(s.getAllGCBarriers(keyspaceID), 2)
		expected = endpoint.NewGCBarrier("b1", 25, ptime(now.Add(time.Hour)))
		re.Equal(expected, s.getGCBarrier(keyspaceID, "b1"))
		expected = endpoint.NewGCBarrier("b2", 27, ptime(now.Add(time.Hour)))
		re.Equal(expected, s.getGCBarrier(keyspaceID, "b2"))

		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 30, now)
		re.NoError(err)
		re.Equal(uint64(20), res.OldTxnSafePoint)
		re.Equal(uint64(25), res.NewTxnSafePoint)
		re.Equal(uint64(30), res.Target)
		re.Contains(res.BlockerDescription, "BarrierID: \"b1\"")

		// Deleting GC barriers
		b, err = s.manager.DeleteGCBarrier(keyspaceID, "b1")
		re.NoError(err)
		expected = endpoint.NewGCBarrier("b1", 25, ptime(now.Add(time.Hour)))
		re.Equal(expected, b)
		re.Len(s.getAllGCBarriers(keyspaceID), 1)

		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 30, now)
		re.NoError(err)
		re.Equal(uint64(25), res.OldTxnSafePoint)
		re.Equal(uint64(27), res.NewTxnSafePoint)
		re.Equal(uint64(30), res.Target)
		re.Contains(res.BlockerDescription, "BarrierID: \"b2\"")

		b, err = s.manager.DeleteGCBarrier(keyspaceID, "b2")
		re.NoError(err)
		expected = endpoint.NewGCBarrier("b2", 27, ptime(now.Add(time.Hour)))
		re.Equal(expected, b)
		re.Empty(s.getAllGCBarriers(keyspaceID))

		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 30, now)
		re.NoError(err)
		re.Equal(uint64(27), res.OldTxnSafePoint)
		re.Equal(uint64(30), res.NewTxnSafePoint)
		re.Equal(uint64(30), res.Target)
		re.Empty(res.BlockerDescription)

		// Deleting non-existing GC barrier.
		b, err = s.manager.DeleteGCBarrier(keyspaceID, "b1")
		re.NoError(err)
		re.Nil(b)

		// Test TTL
		_, err = s.manager.SetGCBarrier(keyspaceID, "b3", 40, time.Minute, now)
		re.NoError(err)
		_, err = s.manager.SetGCBarrier(keyspaceID, "b4", 45, time.Minute*2, now)
		re.NoError(err)
		_, err = s.manager.SetGCBarrier(keyspaceID, "b5", 50, time.Duration(math.MaxInt64), now)
		re.NoError(err)

		// Not expiring
		for _, t := range []time.Time{now, now.Add(time.Second * 59), now.Add(time.Minute)} {
			res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 60, t)
			re.NoError(err)
			re.Equal(uint64(40), res.NewTxnSafePoint)
			re.Contains(res.BlockerDescription, "BarrierID: \"b3\"")
			s.checkTxnSafePoint(keyspaceID, 40)
			re.Len(s.getAllGCBarriers(keyspaceID), 3)
		}

		// b3 expires
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 60, now.Add(time.Minute*2))
		re.NoError(err)
		re.Equal(uint64(45), res.NewTxnSafePoint)
		re.Contains(res.BlockerDescription, "BarrierID: \"b4\"")
		s.checkTxnSafePoint(keyspaceID, 45)
		re.Len(s.getAllGCBarriers(keyspaceID), 2)

		// b4 expires, but b5 never expires.
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 60, now.Add(time.Hour*24*365*100))
		re.NoError(err)
		re.Equal(uint64(50), res.NewTxnSafePoint)
		re.Contains(res.BlockerDescription, "BarrierID: \"b5\"")
		s.checkTxnSafePoint(keyspaceID, 50)
		re.Len(s.getAllGCBarriers(keyspaceID), 1)

		// Manually delete b5
		b, err = s.manager.DeleteGCBarrier(keyspaceID, "b5")
		re.NoError(err)
		re.Equal("b5", b.BarrierID)

		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 60, now.Add(time.Hour*24*365*100))
		re.NoError(err)
		re.Equal(uint64(60), res.NewTxnSafePoint)
		s.checkTxnSafePoint(keyspaceID, 60)

		re.Empty(s.getAllGCBarriers(keyspaceID))

		// Disallows setting GC barrier before txn safe point.
		_, err = s.manager.SetGCBarrier(keyspaceID, "b6", 50, time.Hour, now)
		re.Error(err)
		re.ErrorIs(err, errs.ErrGCBarrierTSBehindTxnSafePoint)
		re.Empty(s.getAllGCBarriers(keyspaceID))
		// BarrierTS exactly equals to txn safe point is allowed.
		b, err = s.manager.SetGCBarrier(keyspaceID, "b6", 60, time.Hour, now)
		re.NoError(err)
		expected = endpoint.NewGCBarrier("b6", 60, ptime(now.Add(time.Hour)))
		re.Equal(expected, b)
		re.Len(s.getAllGCBarriers(keyspaceID), 1)
		re.Equal(expected, s.getGCBarrier(keyspaceID, "b6"))

		// Clear.
		_, err = s.manager.DeleteGCBarrier(keyspaceID, "b6")
		re.NoError(err)
	}

	// As a user API, it's allowed to be called in keyspaces without enabling keyspace-level GC, and it actually takes
	// effect to the NullKeyspace.
	for _, keyspaceID := range slices.Concat(s.keyspacePresets.unifiedGC, s.keyspacePresets.nullSynonyms) {
		b, err := s.manager.SetGCBarrier(keyspaceID, "b1", 100, time.Hour, now)
		re.NoError(err)
		expected := endpoint.NewGCBarrier("b1", 100, ptime(now.Add(time.Hour)))
		re.Equal(expected, b)
		for _, checkingKeyspaceID := range slices.Concat(s.keyspacePresets.unifiedGC, s.keyspacePresets.nullSynonyms) {
			re.Len(s.getAllGCBarriers(checkingKeyspaceID), 1)
			re.Equal(expected, s.getGCBarrier(checkingKeyspaceID, "b1"))
		}

		_, err = s.manager.DeleteGCBarrier(keyspaceID, "b1")
		re.NoError(err)
		re.Empty(s.getAllGCBarriers(keyspaceID))
	}

	// Fail when trying to set not-existing keyspace.
	for _, keyspaceID := range s.keyspacePresets.notExisting {
		_, err := s.manager.SetGCBarrier(keyspaceID, "b1", 100, time.Hour, now)
		re.Error(err)
		re.ErrorIs(err, errs.ErrKeyspaceNotFound)
	}

	// Rejects reserved barrier ID: rejects "gc_worker".
	for _, keyspaceID := range s.keyspacePresets.all {
		_, err := s.manager.SetGCBarrier(keyspaceID, "gc_worker", 100, time.Hour, now)
		re.Error(err)
		re.ErrorIs(err, errs.ErrReservedGCBarrierID)
		re.Nil(s.getGCBarrier(keyspaceID, "gc_worker"))
		_, err = s.manager.DeleteGCBarrier(keyspaceID, "gc_worker")
		re.Error(err)
		re.ErrorIs(err, errs.ErrReservedGCBarrierID)
	}

	// Isolated between different keyspaces.
	ks1 := s.keyspacePresets.manageable[0]
	ks2 := s.keyspacePresets.manageable[1]
	_, err := s.manager.SetGCBarrier(ks1, "b1", 200, time.Hour, now)
	re.NoError(err)
	expected := endpoint.NewGCBarrier("b1", 200, ptime(now.Add(time.Hour)))
	re.Equal(expected, s.getGCBarrier(ks1, "b1"))
	re.Nil(s.getGCBarrier(ks2, "b1"))
	res, err := s.manager.AdvanceTxnSafePoint(ks2, 300, now)
	re.NoError(err)
	re.Equal(uint64(300), res.NewTxnSafePoint)
	re.Empty(res.BlockerDescription)
}

func (s *gcStateManagerTestSuite) TestGlobalGCBarriers() {
	re := s.Require()

	now := time.Date(2025, 03, 06, 11, 50, 30, 0, time.Local)
	re.Empty(s.getAllGlobalGCBarriers())

	// Set global GC barrier and read back.
	b, err := s.manager.SetGlobalGCBarrier(context.Background(), "b1", 10, time.Hour, now)
	re.NoError(err)
	expected := endpoint.NewGlobalGCBarrier("b1", 10, ptime(now.Add(time.Hour)))
	re.Equal(expected, b)
	bs := s.getAllGlobalGCBarriers()
	re.Len(bs, 1)
	re.Equal(expected, bs[0])

	// Empty barrierID is forbidden.
	_, err = s.manager.SetGlobalGCBarrier(context.Background(), "", 10, time.Hour, now)
	re.Error(err)
	re.ErrorIs(err, errs.ErrInvalidArgument)
	_, err = s.manager.DeleteGlobalGCBarrier(context.Background(), "")
	re.Error(err)
	re.ErrorIs(err, errs.ErrInvalidArgument)

	// Non-positive TTL is forbidden.
	_, err = s.manager.SetGlobalGCBarrier(context.Background(), "b1", 10, 0, now)
	re.Error(err)
	re.ErrorIs(err, errs.ErrInvalidArgument)
	_, err = s.manager.SetGlobalGCBarrier(context.Background(), "b2", 10, 0, now)
	re.Error(err)
	re.ErrorIs(err, errs.ErrInvalidArgument)
	// b1 is not changed.
	re.Equal(expected, s.getGlobalGCBarrier("b1"))
	// b2 still doesn't exist.
	re.Nil(s.getGlobalGCBarrier("b2"))

	// Updating the value of the existing GC barrier
	b, err = s.manager.SetGlobalGCBarrier(context.Background(), "b1", 15, time.Hour, now)
	re.NoError(err)
	expected = endpoint.NewGlobalGCBarrier("b1", 15, ptime(now.Add(time.Hour)))
	re.Equal(expected, b)
	re.Len(s.getAllGlobalGCBarriers(), 1)
	re.Equal(expected, s.getGlobalGCBarrier("b1"))

	b, err = s.manager.SetGlobalGCBarrier(context.Background(), "b1", 15, time.Hour*2, now)
	re.NoError(err)
	expected = endpoint.NewGlobalGCBarrier("b1", 15, ptime(now.Add(time.Hour*2)))
	re.Equal(expected, b)
	re.Len(s.getAllGlobalGCBarriers(), 1)
	re.Equal(expected, s.getGlobalGCBarrier("b1"))

	// Allows shrinking the barrier ts.
	b, err = s.manager.SetGlobalGCBarrier(context.Background(), "b1", 10, time.Hour, now)
	re.NoError(err)
	expected = endpoint.NewGlobalGCBarrier("b1", 10, ptime(now.Add(time.Hour)))
	re.Equal(expected, b)
	re.Len(s.getAllGlobalGCBarriers(), 1)
	re.Equal(expected, s.getGlobalGCBarrier("b1"))

	// Never expiring
	b, err = s.manager.SetGlobalGCBarrier(context.Background(), "b1", 10, time.Duration(math.MaxInt64), now)
	re.NoError(err)
	expected = endpoint.NewGlobalGCBarrier("b1", 10, nil)
	re.Equal(expected, b)
	re.Len(s.getAllGlobalGCBarriers(), 1)
	re.Equal(expected, s.getGlobalGCBarrier("b1"))

	// global GC barriers blocks the txn safe point.
	for _, keyspaceID := range s.keyspacePresets.manageable {
		res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 5, now)
		re.NoError(err)
		re.Equal(uint64(0), res.OldTxnSafePoint)
		re.Equal(uint64(5), res.NewTxnSafePoint)
		re.Empty(res.BlockerDescription)
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 10, now)
		re.NoError(err)
		re.Equal(uint64(5), res.OldTxnSafePoint)
		re.Equal(uint64(10), res.NewTxnSafePoint)
		re.Empty(res.BlockerDescription)
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 15, now)
		re.NoError(err)
		re.Equal(uint64(10), res.OldTxnSafePoint)
		re.Equal(uint64(10), res.NewTxnSafePoint)
		re.Equal(uint64(15), res.Target)
		re.Contains(res.BlockerDescription, "GlobalGCBarrier { BarrierID: \"b1\"")
		s.checkTxnSafePoint(keyspaceID, 10)
	}

	_, err = s.manager.SetGlobalGCBarrier(context.Background(), "b1", 15, time.Hour, now)
	re.NoError(err)
<<<<<<< HEAD
	for _, keyspaceID := range s.keyspacePresets.manageable {
		// AdvanceTxnSafePoint advances the txn safe point as much as possible.
		res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 20, now)
		re.NoError(err)
		re.Equal(uint64(10), res.OldTxnSafePoint)
		re.Equal(uint64(15), res.NewTxnSafePoint)
		re.Equal(uint64(20), res.Target)
		re.Contains(res.BlockerDescription, "BarrierID: \"b1\"")
=======
	res, err = s.manager.AdvanceTxnSafePoint(id, gcTestTS(160), now)
	re.NoError(err)
	re.Equal(b.BarrierTS, res.NewTxnSafePoint)
}

func (s *gcStateManagerTestSuite) TestGlobalGCBarrierSkipsKeyspaces() {
	re := s.Require()
	ctx := context.Background()
	now := time.Now()

	// Registration must work even when an individual safe point cannot be decoded.
	re.NoError(s.storage.Save(keypath.TxnSafePointPath(2), "malformed"))
	// A manager with only GC storage cannot enumerate keyspace metadata.
	manager := NewGCStateManager(s.provider, s.manager.cfg, nil, nil, nil, 0)
	s.T().Cleanup(manager.CloseBarrierMetrics)
	b, err := manager.SetGlobalGCBarrier(ctx, "backup", 0, time.Hour, now)
	re.NoError(err)
	re.Equal(gcTestTS(1), b.BarrierTS)
	// The active minimum also avoids reading the TSO window.
	re.NoError(s.storage.Remove(keypath.TimestampPath(constant.DefaultKeyspaceGroupID)))
	renewed, err := manager.SetGlobalGCBarrier(ctx, "backup", b.BarrierTS, 2*time.Hour, now)
	re.NoError(err)
	re.Equal(b.BarrierTS, renewed.BarrierTS)
	inherited, err := manager.SetGlobalGCBarrier(ctx, "other", 0, time.Hour, now)
	re.NoError(err)
	re.Equal(b.BarrierTS, inherited.BarrierTS)
}

func (s *gcStateManagerTestSuite) prepareGlobalGCBarrierRevisionConflict(ctx context.Context, now time.Time) {
	s.T().Helper()
	re := s.Require()
	initial, err := s.manager.SetGlobalGCBarrier(ctx, "source", 0, time.Hour, now)
	re.NoError(err)
	re.Equal(gcTestTS(1), initial.BarrierTS)
	setTestTSOWindow(s.T(), s.storage, 2)

	// Remove the last active barrier after the request reads it and before its first commit.
	store := &barrierMetricsTestKV{Base: s.storage.Base}
	store.beforeCommit = sync.OnceFunc(func() {
		re.NoError(s.provider.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
			return wb.DeleteGlobalGCBarrier("source")
		}))
	})
	s.manager.gcMetaStorage = endpoint.NewStorageEndpoint(store, nil).GetGCStateProvider()
}

func (s *gcStateManagerTestSuite) TestGlobalGCBarrierRechecksFloorOnRevisionConflict() {
	re := s.Require()
	ctx := context.Background()
	now := time.Now()
	s.prepareGlobalGCBarrierRevisionConflict(ctx, now)

	_, err := s.manager.SetGlobalGCBarrier(ctx, "copy", gcTestTS(1), time.Hour, now)
	re.ErrorIs(err, errs.ErrGlobalGCBarrierTSUnsafe)
	re.Nil(s.getGlobalGCBarrier("copy"))
}

func (s *gcStateManagerTestSuite) TestLegacyNativeBRReturnsFloorAfterRevisionConflict() {
	re := s.Require()
	ctx := s.T().Context()
	now := time.Now()
	s.prepareGlobalGCBarrierRevisionConflict(ctx, now)

	// The rejection at the old floor conflicts with the removal of the last active barrier.
	minimum, updated, err := s.manager.UpdateServiceSafePointV1(ctx, keypath.NativeBRServiceSafePointID, gcTestTS(1)-1, 60, now)
	re.NoError(err)
	re.False(updated)
	re.Equal(gcTestTS(2), minimum.SafePoint)
	re.Nil(s.getGlobalGCBarrier(keypath.NativeBRServiceSafePointID))
}

func (s *gcStateManagerTestSuite) TestGlobalGCBarrierReselectsTSOnRevisionConflict() {
	re := s.Require()
	ctx := context.Background()
	now := time.Now()
	s.prepareGlobalGCBarrierRevisionConflict(ctx, now)

	b, err := s.manager.SetGlobalGCBarrier(ctx, "copy", 0, time.Hour, now)
	re.NoError(err)
	re.Equal(gcTestTS(2), b.BarrierTS)
	re.Equal(b, s.getGlobalGCBarrier("copy"))
}

func (s *gcStateManagerTestSuite) TestQueuedGlobalGCBarrierUsesCurrentTime() {
	re := s.Require()
	ctx := context.Background()
	old, err := s.manager.SetGlobalGCBarrier(ctx, "backup", 0, 2*time.Second, time.Now())
	re.NoError(err)
	setTestTSOWindow(s.T(), s.storage, 2)

	const hook = "github.com/tikv/pd/pkg/gc/beforeSetGlobalGCBarrierLock"
	atLock := make(chan time.Time, 1)
	re.NoError(failpoint.EnableCall(hook, func() { atLock <- time.Now() }))
	defer func() { re.NoError(failpoint.Disable(hook)) }()

	s.manager.mu.Lock()
	type result struct {
		barrier *endpoint.GlobalGCBarrier
		err     error
>>>>>>> aac8cfd3a8 (gc: migrate transaction safe points on demand during Starter upgrades (#11648))
	}

	// Multiple GC barriers
	_, err = s.manager.SetGlobalGCBarrier(context.Background(), "b1", 20, time.Hour, now)
	re.NoError(err)
	_, err = s.manager.SetGlobalGCBarrier(context.Background(), "b2", 20, time.Hour, now)
	re.NoError(err)
	re.Len(s.getAllGlobalGCBarriers(), 2)
	expected = endpoint.NewGlobalGCBarrier("b1", 20, ptime(now.Add(time.Hour)))
	re.Equal(expected, s.getGlobalGCBarrier("b1"))
	expected = endpoint.NewGlobalGCBarrier("b2", 20, ptime(now.Add(time.Hour)))
	re.Equal(expected, s.getGlobalGCBarrier("b2"))

	for _, keyspaceID := range s.keyspacePresets.manageable {
		res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 25, now)
		re.NoError(err)
		re.Equal(uint64(15), res.OldTxnSafePoint)
		re.Equal(uint64(20), res.NewTxnSafePoint)
		re.Equal(uint64(25), res.Target)
		re.NotEmpty(res.BlockerDescription)
	}

	// When there are different GC barriers, block with the minimum one.
	_, err = s.manager.SetGlobalGCBarrier(context.Background(), "b1", 25, time.Hour, now)
	re.NoError(err)
	_, err = s.manager.SetGlobalGCBarrier(context.Background(), "b2", 27, time.Hour, now)
	re.NoError(err)
	re.Len(s.getAllGlobalGCBarriers(), 2)
	expected = endpoint.NewGlobalGCBarrier("b1", 25, ptime(now.Add(time.Hour)))
	re.Equal(expected, s.getGlobalGCBarrier("b1"))
	expected = endpoint.NewGlobalGCBarrier("b2", 27, ptime(now.Add(time.Hour)))
	re.Equal(expected, s.getGlobalGCBarrier("b2"))

	for _, keyspaceID := range s.keyspacePresets.manageable {
		res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 30, now)
		re.NoError(err)
		re.Equal(uint64(20), res.OldTxnSafePoint)
		re.Equal(uint64(25), res.NewTxnSafePoint)
		re.Equal(uint64(30), res.Target)
		re.Contains(res.BlockerDescription, "BarrierID: \"b1\"")
	}

	// Deleting GC barriers
	b, err = s.manager.DeleteGlobalGCBarrier(context.Background(), "b1")
	re.NoError(err)
	expected = endpoint.NewGlobalGCBarrier("b1", 25, ptime(now.Add(time.Hour)))
	re.Equal(expected, b)
	re.Len(s.getAllGlobalGCBarriers(), 1)

	for _, keyspaceID := range s.keyspacePresets.manageable {
		res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 30, now)
		re.NoError(err)
		re.Equal(uint64(25), res.OldTxnSafePoint)
		re.Equal(uint64(27), res.NewTxnSafePoint)
		re.Equal(uint64(30), res.Target)
		re.Contains(res.BlockerDescription, "BarrierID: \"b2\"")
	}

	b, err = s.manager.DeleteGlobalGCBarrier(context.Background(), "b2")
	re.NoError(err)
	expected = endpoint.NewGlobalGCBarrier("b2", 27, ptime(now.Add(time.Hour)))
	re.Equal(expected, b)
	re.Empty(s.getAllGlobalGCBarriers())

	for _, keyspaceID := range s.keyspacePresets.manageable {
		res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 30, now)
		re.NoError(err)
		re.Equal(uint64(27), res.OldTxnSafePoint)
		re.Equal(uint64(30), res.NewTxnSafePoint)
		re.Equal(uint64(30), res.Target)
		re.Empty(res.BlockerDescription)
	}

	// Deleting non-existing GC barrier.
	b, err = s.manager.DeleteGlobalGCBarrier(context.Background(), "b1")
	re.NoError(err)
	re.Nil(b)

	// Test TTL
	_, err = s.manager.SetGlobalGCBarrier(context.Background(), "b3", 40, time.Minute, now)
	re.NoError(err)
	_, err = s.manager.SetGlobalGCBarrier(context.Background(), "b4", 45, time.Minute*2, now)
	re.NoError(err)
	_, err = s.manager.SetGlobalGCBarrier(context.Background(), "b5", 50, time.Duration(math.MaxInt64), now)
	re.NoError(err)

	// Not expiring
	for _, t := range []time.Time{now, now.Add(time.Second * 59), now.Add(time.Minute)} {
		for _, keyspaceID := range s.keyspacePresets.manageable {
			res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 60, t)
			re.NoError(err)
			re.Equal(uint64(40), res.NewTxnSafePoint)
			re.Contains(res.BlockerDescription, "BarrierID: \"b3\"")
			s.checkTxnSafePoint(keyspaceID, 40)
		}
	}
	re.Len(s.getAllGlobalGCBarriers(), 3)

	// b3 expires
	for _, keyspaceID := range s.keyspacePresets.manageable {
		res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 60, now.Add(time.Minute*2))
		re.NoError(err)
		re.Equal(uint64(45), res.NewTxnSafePoint)
		re.Contains(res.BlockerDescription, "BarrierID: \"b4\"")
		s.checkTxnSafePoint(keyspaceID, 45)
	}
	re.Len(s.getAllGlobalGCBarriers(), 2)

	// b4 expires, but b5 never expires.
	for _, keyspaceID := range s.keyspacePresets.manageable {
		res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 60, now.Add(time.Hour*24*365*100))
		re.NoError(err)
		re.Equal(uint64(50), res.NewTxnSafePoint)
		re.Contains(res.BlockerDescription, "BarrierID: \"b5\"")
		s.checkTxnSafePoint(keyspaceID, 50)
	}
	re.Len(s.getAllGlobalGCBarriers(), 1)

	// Manually delete b5
	b, err = s.manager.DeleteGlobalGCBarrier(context.Background(), "b5")
	re.NoError(err)
	re.Equal("b5", b.BarrierID)

	for _, keyspaceID := range s.keyspacePresets.manageable {
		res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 60, now.Add(time.Hour*24*365*100))
		re.NoError(err)
		re.Equal(uint64(60), res.NewTxnSafePoint)
		s.checkTxnSafePoint(keyspaceID, 60)
	}

	re.Empty(s.getAllGlobalGCBarriers())

	// Disallows setting GC barrier before txn safe point.
	_, err = s.manager.SetGlobalGCBarrier(context.Background(), "b6", 50, time.Hour, now)
	re.Error(err)
	re.ErrorIs(err, errs.ErrGlobalGCBarrierTSBehindTxnSafePoint)
	re.Empty(s.getAllGlobalGCBarriers())
	// BarrierTS exactly equals to txn safe point is allowed.
	b, err = s.manager.SetGlobalGCBarrier(context.Background(), "b6", 60, time.Hour, now)
	re.NoError(err)
	expected = endpoint.NewGlobalGCBarrier("b6", 60, ptime(now.Add(time.Hour)))
	re.Equal(expected, b)
	re.Len(s.getAllGlobalGCBarriers(), 1)
	re.Equal(expected, s.getGlobalGCBarrier("b6"))

	// Clear.
	_, err = s.manager.DeleteGlobalGCBarrier(context.Background(), "b6")
	re.NoError(err)

	// Global GC barriers take effect on all keyspaces.
	// When global GC barriers and non-global GC barriers co-exist, txn safe point blocks on the minimal one
	ks1 := s.keyspacePresets.manageable[0]
	ks2 := s.keyspacePresets.manageable[1]
	_, err = s.manager.SetGlobalGCBarrier(context.Background(), "b1", 200, time.Hour, time.Now())
	re.NoError(err)
	re.Empty(s.getAllGCBarriers(ks1))
	re.Empty(s.getAllGCBarriers(ks2))
	re.Len(s.getAllGlobalGCBarriers(), 1)
	_, err = s.manager.SetGCBarrier(ks1, "b2", 210, time.Hour, time.Now())
	re.NoError(err)
	_, err = s.manager.SetGCBarrier(ks2, "b3", 220, time.Hour, time.Now())
	re.NoError(err)

	res, err := s.manager.AdvanceTxnSafePoint(ks1, 300, time.Now())
	re.NoError(err)
	re.Equal(uint64(200), res.NewTxnSafePoint)
	re.Contains(res.BlockerDescription, "BarrierID: \"b1\"")
	res, err = s.manager.AdvanceTxnSafePoint(ks2, 300, now)
	re.NoError(err)
	re.Equal(uint64(200), res.NewTxnSafePoint)
	re.Contains(res.BlockerDescription, "BarrierID: \"b1\"")

	_, err = s.manager.SetGlobalGCBarrier(context.Background(), "b1", 211, time.Hour, time.Now())
	re.NoError(err)
	res, err = s.manager.AdvanceTxnSafePoint(ks1, 300, now)
	re.NoError(err)
	re.Equal(uint64(210), res.NewTxnSafePoint)
	re.Contains(res.BlockerDescription, "BarrierID: \"b2\"")
	res, err = s.manager.AdvanceTxnSafePoint(ks2, 300, now)
	re.NoError(err)
	re.Equal(uint64(211), res.NewTxnSafePoint)
	re.Contains(res.BlockerDescription, "BarrierID: \"b1\"")

	_, err = s.manager.SetGlobalGCBarrier(context.Background(), "b1", 221, time.Hour, time.Now())
	re.NoError(err)
	res, err = s.manager.AdvanceTxnSafePoint(ks1, 300, now)
	re.NoError(err)
	re.Equal(uint64(210), res.NewTxnSafePoint)
	re.Contains(res.BlockerDescription, "BarrierID: \"b2\"")
	res, err = s.manager.AdvanceTxnSafePoint(ks2, 300, now)
	re.NoError(err)
	re.Equal(uint64(220), res.NewTxnSafePoint)
	re.Contains(res.BlockerDescription, "BarrierID: \"b3\"")
}

func (s *gcStateManagerTestSuite) TestTiDBMinStartTS() {
	re := s.Require()

	iter := func(ith int, v uint64) uint64 {
		return uint64(ith*100) + v
	}

	for ith, keyspaceID := range s.keyspacePresets.manageable {
		s.setTiDBMinStartTS(keyspaceID, "instance1", iter(ith, 10))
		res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, iter(ith, 5), time.Now())
		re.NoError(err)
		re.Equal(uint64(0), res.OldTxnSafePoint)
		re.Equal(iter(ith, 5), res.NewTxnSafePoint)
		re.Empty(res.BlockerDescription)
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, iter(ith, 10), time.Now())
		re.NoError(err)
		re.Equal(iter(ith, 5), res.OldTxnSafePoint)
		re.Equal(iter(ith, 10), res.NewTxnSafePoint)
		re.Empty(res.BlockerDescription)
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, iter(ith, 15), time.Now())
		re.NoError(err)
		re.Equal(iter(ith, 10), res.OldTxnSafePoint)
		re.Equal(iter(ith, 10), res.NewTxnSafePoint)
		re.Equal(iter(ith, 15), res.Target)
		re.Regexp("TiDBMinStartTS.*instance1", res.BlockerDescription)

		s.checkTxnSafePoint(keyspaceID, iter(ith, 10))

		// Mixing multiple TiDB min start ts and GC barriers, global GC barriers.
		s.setTiDBMinStartTS(keyspaceID, "instance1", iter(ith, 20))
		s.setTiDBMinStartTS(keyspaceID, "instance2", iter(ith, 22))
		s.setTiDBMinStartTS(keyspaceID, "instance3", iter(ith, 28))
		_, err = s.manager.SetGCBarrier(keyspaceID, "b1", iter(ith, 24), time.Hour, time.Now())
		re.NoError(err)
		_, err = s.manager.SetGCBarrier(keyspaceID, "b3", iter(ith, 30), time.Hour, time.Now())
		re.NoError(err)
		_, err = s.manager.SetGlobalGCBarrier(context.Background(), "b2", iter(ith, 26), time.Hour, time.Now())
		re.NoError(err)

		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, iter(ith, 32), time.Now())
		re.NoError(err)
		re.Equal(iter(ith, 10), res.OldTxnSafePoint)
		re.Equal(iter(ith, 20), res.NewTxnSafePoint)
		re.Regexp("TiDBMinStartTS.*instance1", res.BlockerDescription)

		s.deleteTiDBMinStartTS(keyspaceID, "instance1")
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, iter(ith, 32), time.Now())
		re.NoError(err)
		re.Equal(iter(ith, 20), res.OldTxnSafePoint)
		re.Equal(iter(ith, 22), res.NewTxnSafePoint)
		re.Regexp("TiDBMinStartTS.*instance2", res.BlockerDescription)

		s.deleteTiDBMinStartTS(keyspaceID, "instance2")
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, iter(ith, 32), time.Now())
		re.NoError(err)
		re.Equal(iter(ith, 22), res.OldTxnSafePoint)
		re.Equal(iter(ith, 24), res.NewTxnSafePoint)
		re.Contains(res.BlockerDescription, `BarrierID: "b1"`)

		_, err = s.manager.DeleteGCBarrier(keyspaceID, "b1")
		re.NoError(err)
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, iter(ith, 32), time.Now())
		re.NoError(err)
		re.Equal(iter(ith, 24), res.OldTxnSafePoint)
		re.Equal(iter(ith, 26), res.NewTxnSafePoint)
		re.Contains(res.BlockerDescription, `BarrierID: "b2"`)

		_, err = s.manager.DeleteGlobalGCBarrier(context.Background(), "b2")
		re.NoError(err)
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, iter(ith, 32), time.Now())
		re.NoError(err)
		re.Equal(iter(ith, 26), res.OldTxnSafePoint)
		re.Equal(iter(ith, 28), res.NewTxnSafePoint)
		re.Regexp("TiDBMinStartTS.*instance3", res.BlockerDescription)

		s.deleteTiDBMinStartTS(keyspaceID, "instance3")
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, iter(ith, 32), time.Now())
		re.NoError(err)
		re.Equal(iter(ith, 28), res.OldTxnSafePoint)
		re.Equal(iter(ith, 30), res.NewTxnSafePoint)
		re.Contains(res.BlockerDescription, `BarrierID: "b3"`)

		_, err = s.manager.DeleteGCBarrier(keyspaceID, "b3")
		re.NoError(err)
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, iter(ith, 32), time.Now())
		re.NoError(err)
		re.Equal(iter(ith, 30), res.OldTxnSafePoint)
		re.Equal(iter(ith, 32), res.NewTxnSafePoint)
		re.Empty(res.BlockerDescription)

		// If there's a TiDB node in old version that writes the TiDBMinStartTS, it's possible that TiDBMinStartTS become
		// lower than txn safe point (as it writes directly to etcd instead of checking constraints in a transaction).
		// In this case, the txn safe point should neither be pushed nor go backward.
		s.setTiDBMinStartTS(keyspaceID, "instance1", iter(ith, 25))
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, iter(ith, 35), time.Now())
		re.NoError(err)
		re.Equal(iter(ith, 32), res.OldTxnSafePoint)
		re.Equal(iter(ith, 32), res.NewTxnSafePoint)
		re.Equal(iter(ith, 35), res.Target)
		re.Regexp("TiDBMinStartTS.*instance1", res.BlockerDescription)

		s.deleteTiDBMinStartTS(keyspaceID, "instance1")
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, iter(ith, 35), time.Now())
		re.NoError(err)
		re.Equal(iter(ith, 32), res.OldTxnSafePoint)
		re.Equal(iter(ith, 35), res.NewTxnSafePoint)
		re.Empty(res.BlockerDescription)
	}
}

func (s *gcStateManagerTestSuite) testServiceGCSafePointCompatibilityImpl(keyspaceID uint32) {
	re := s.Require()

	var nowUnix int64 = 1741584577
	now := time.Unix(nowUnix, 0)

	// Service safe points & GC barriers shares the same data storage and are mutually convertable.
	minSsp, updated, err := s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, "svc1", 10, math.MaxInt64, now)
	re.NoError(err)
	re.True(updated)
	re.Equal(uint64(0), minSsp.SafePoint)
	re.Equal("gc_worker", minSsp.ServiceID)

	res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 15, now)
	re.NoError(err)
	re.Equal(uint64(10), res.NewTxnSafePoint)

	expected := endpoint.NewGCBarrier("svc1", 10, nil)
	re.Equal(expected, s.getGCBarrier(keyspaceID, "svc1"))

	// SetGCBarrier can also affect service safe points.
	_, err = s.manager.SetGCBarrier(keyspaceID, "svc1", 15, time.Hour, now)
	re.NoError(err)
	_, allSsp, err := s.provider.CompatibleLoadAllServiceGCSafePoints(keyspaceID)
	re.NoError(err)
	re.Len(allSsp, 1)
	re.Equal("svc1", allSsp[0].ServiceID)
	re.Equal(uint64(15), allSsp[0].SafePoint)
	re.Equal(nowUnix+3600, allSsp[0].ExpiredAt)

	// Disallow decreasing behind the txn safe point. But it doesn't return error.
	minSsp, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, "svc1", 8, math.MaxInt64, now)
	re.NoError(err)
	re.False(updated)
	re.Equal(uint64(10), minSsp.SafePoint)
	expected = endpoint.NewGCBarrier("svc1", 15, ptime(now.Add(time.Hour)))
	re.Equal(expected, s.getGCBarrier(keyspaceID, "svc1"))

	// Disallow inserting new service safe point before the txn safe point.
	minSsp, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, "svc2", 8, math.MaxInt64, now)
	re.NoError(err)
	re.False(updated)
	re.Equal(uint64(10), minSsp.SafePoint)
	re.Nil(s.getGCBarrier(keyspaceID, "svc2"))

	// But decreasing a service safe point to a value larger than the current txn safe point is allowed. Note that this
	// behavior is not completely the same as old versions.
	minSsp, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, "svc1", 12, math.MaxInt64, now)
	re.NoError(err)
	re.True(updated)
	re.Equal(uint64(10), minSsp.SafePoint)
	expected = endpoint.NewGCBarrier("svc1", 12, nil)
	re.Equal(expected, s.getGCBarrier(keyspaceID, "svc1"))

	// Allows setting different TTL.
	_, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, "svc1", 12, 3600, now)
	re.NoError(err)
	re.True(updated)
	_, allSsp, err = s.provider.CompatibleLoadAllServiceGCSafePoints(keyspaceID)
	re.NoError(err)
	re.Len(allSsp, 1)
	re.Equal("svc1", allSsp[0].ServiceID)
	re.Equal(uint64(12), allSsp[0].SafePoint)
	re.Equal(nowUnix+3600, allSsp[0].ExpiredAt)
	_, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, "svc1", 12, 3600, now.Add(time.Hour))
	re.NoError(err)
	re.True(updated)
	_, allSsp, err = s.provider.CompatibleLoadAllServiceGCSafePoints(keyspaceID)
	re.NoError(err)
	re.Len(allSsp, 1)
	re.Equal(nowUnix+7200, allSsp[0].ExpiredAt)

	// Internally calls AdvanceTxnSafePoint when simulating updating "gc_worker".
	_, _, err = s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, "gc_worker", 20, 3600, now)
	// Cannot use finite TTL for "gc_worker".
	re.Error(err)
	minSsp, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, "gc_worker", 20, math.MaxInt64, now)
	re.NoError(err)
	re.True(updated)
	re.Equal(uint64(12), minSsp.SafePoint)
	re.Equal("svc1", minSsp.ServiceID)
	s.checkTxnSafePoint(keyspaceID, 12)

	// Deleting service safe point by passing zero TTL
	_, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, "svc1", 12, 0, now)
	re.NoError(err)
	// Deleting is regarded as not-updating. This is consistent with the behavior of the old UpdateServiceGCSafePoint API.
	re.False(updated)
	// And add a TiDBMinStartTS. Then it should also block updating "gc_worker".
	// This behavior doesn't exist in old UpdateServiceGCSafePoint API, and is new here. In this case, it returns a
	// simulated service safe point which doesn't actually exist.
	s.setTiDBMinStartTS(keyspaceID, "instance1", 14)
	minSsp, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, "gc_worker", 20, math.MaxInt64, now)
	re.NoError(err)
	re.True(updated)
	re.Equal(uint64(14), minSsp.SafePoint)
	re.Equal("tidb_min_start_ts_instance1", minSsp.ServiceID)
	s.checkTxnSafePoint(keyspaceID, 14)

	// Delete the TiDBMinStartTS.
	s.deleteTiDBMinStartTS(keyspaceID, "instance1")

	// Then updating "gc_worker" won't be blocked.
	minSsp, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, "gc_worker", 20, math.MaxInt64, now)
	re.NoError(err)
	re.True(updated)
	re.Equal(uint64(20), minSsp.SafePoint)
	re.Equal("gc_worker", minSsp.ServiceID)
	s.checkTxnSafePoint(keyspaceID, 20)

	// If there's already old data written by the old version, there will exist a persisted "gc_worker" service safe
	// point, in which case AdvanceTxnSafePoint needs to update it as well for guaranteeing the safety of
	// rolling-upgrading and downgrading the cluster. Everytime AdvanceTxnSafePoint is called, the service safe point
	// of "gc_worker" is updated to the same value as the txn safe point.
	// This behavior only exist in the NullKeyspace.
	re.NoError(s.provider.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
		return wb.SetGCBarrier(keyspaceID, endpoint.NewGCBarrier("gc_worker", 20, nil))
	}))
	minSsp, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, "svc1", 25, math.MaxInt64, now)
	re.NoError(err)
	re.True(updated)
	re.Equal(uint64(20), minSsp.SafePoint)
	re.Equal("gc_worker", minSsp.ServiceID)

	minSsp, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(keyspaceID, "gc_worker", 28, math.MaxInt64, now)
	re.NoError(err)
	re.True(updated)
	re.Equal(uint64(25), minSsp.SafePoint)
	re.NotEqual("gc_worker", minSsp.ServiceID)
	_, allSsp, err = s.provider.CompatibleLoadAllServiceGCSafePoints(keyspaceID)
	re.NoError(err)
	re.Len(allSsp, 2)
	re.Equal("gc_worker", allSsp[0].ServiceID)
	re.Equal(uint64(25), allSsp[0].SafePoint)
	re.Equal("svc1", allSsp[1].ServiceID)
	re.Equal(uint64(25), allSsp[1].SafePoint)

	res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 29, now)
	re.NoError(err)
	re.Equal(uint64(25), res.NewTxnSafePoint)
	re.Contains(res.BlockerDescription, `BarrierID: "svc1"`)
	_, allSsp, err = s.provider.CompatibleLoadAllServiceGCSafePoints(keyspaceID)
	re.NoError(err)
	re.Len(allSsp, 2)
	re.Equal("gc_worker", allSsp[0].ServiceID)
	re.Equal(uint64(25), allSsp[0].SafePoint)

	// The service safe point "gc_worker" is ignored by GetGCState.
	allBarriers := s.getAllGCBarriers(keyspaceID)
	re.Len(allBarriers, 1)
	re.Equal("svc1", allBarriers[0].BarrierID)

	// The service safe point can't be controlled by SetGCBarrier and DeleteGCBarrier.
	_, err = s.manager.SetGCBarrier(keyspaceID, "gc_worker", 30, time.Duration(math.MaxInt64), now)
	re.Error(err)
	re.ErrorIs(err, errs.ErrReservedGCBarrierID)
	_, err = s.manager.DeleteGCBarrier(keyspaceID, "gc_worker")
	re.Error(err)
	re.ErrorIs(err, errs.ErrReservedGCBarrierID)

	// It does not affect other self-manageable keyspaces.
	for _, anotherKeyspaceID := range s.keyspacePresets.manageable {
		if anotherKeyspaceID == keyspaceID {
			continue
		}
		re.Equal(uint64(25), s.getGCBarrier(keyspaceID, "svc1").BarrierTS)
		res, err = s.manager.AdvanceTxnSafePoint(anotherKeyspaceID, 30, now)
		re.NoError(err)
		re.Equal(uint64(30), res.NewTxnSafePoint)
		minSsp, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(anotherKeyspaceID, "gc_worker", 35, math.MaxInt64, now)
		re.NoError(err)
		re.True(updated)
		re.Equal(uint64(35), minSsp.SafePoint)
	}
}

func (s *gcStateManagerTestSuite) TestServiceGCSafePointCompatibilityForNullKeyspace() {
	s.testServiceGCSafePointCompatibilityImpl(constant.NullKeyspaceID)
}

func (s *gcStateManagerTestSuite) TestServiceGCSafePointCompatibilityForNonNullKeyspace() {
	s.testServiceGCSafePointCompatibilityImpl(2)
}

func (s *gcStateManagerTestSuite) TestServiceGCSafePointCompatibilityForNativeBR() {
	re := s.Require()
	now := time.Now()

	// CompatibleUpdateServiceGCSafePoint on native_br nullkeyspace cannot succeed if
	// any of the keyspace has larger txn safe point than the given service safe point value
	res, err := s.manager.AdvanceTxnSafePoint(2, 25, time.Now())
	re.NoError(err)
	re.Equal(uint64(25), res.NewTxnSafePoint)

	minSsp, updated, err := s.manager.CompatibleUpdateServiceGCSafePoint(constant.NullKeyspaceID, "native_br", 16, math.MaxInt64, now)
	re.NoError(err)
	re.False(updated) // the call failed, but this is not an error
	re.Equal(uint64(25), minSsp.SafePoint)

	minSsp, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(constant.NullKeyspaceID, "native_br", 32, math.MaxInt64, now)
	re.NoError(err)
	re.True(updated)
	re.Equal("gc_worker", minSsp.ServiceID)
	re.Equal(uint64(25), minSsp.SafePoint)

	// native_br on NullKeyspace should block all keyspaces
	for _, keyspaceID := range s.keyspacePresets.manageable {
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 33, now)
		re.NoError(err)
		re.Equal(uint64(32), res.NewTxnSafePoint)
		re.Contains(res.BlockerDescription, `BarrierID: "native_br"`)

		// native_br is not transformed into barrier
		re.Nil(s.getGCBarrier(keyspaceID, "native_br"))
		allBarriers := s.getAllGCBarriers(keyspaceID)
		re.Empty(allBarriers)

		// CompatibleLoadAllServiceGCSafePoints will not found native_br service safe point.
		_, allSsp, err := s.provider.CompatibleLoadAllServiceGCSafePoints(keyspaceID)
		re.NoError(err)
		re.Empty(allSsp)
	}

	// "native_br" on NullKeyspace is transformed into global GC barrier
	gbr := s.getGlobalGCBarrier("native_br")
	re.Equal("native_br", gbr.BarrierID)
	re.Equal(uint64(32), gbr.BarrierTS)

	// delete it and check
	_, _, err = s.manager.CompatibleUpdateServiceGCSafePoint(constant.NullKeyspaceID, "native_br", 32, -1, now)
	re.NoError(err)
	gbrs := s.getAllGlobalGCBarriers()
	re.Empty(gbrs)
	_, allSsp, err := s.provider.CompatibleLoadAllServiceGCSafePoints(constant.NullKeyspaceID)
	re.NoError(err)
	re.Empty(allSsp)

	// "native_br" on other keyspaces is transformed into GC barriers
	// Unlike on NullKeyspace, it has different behavior
	// txn safe point has been bump to 32, and the barrier ts cannot below it.
	minSsp, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(2, "native_br", 16, math.MaxInt64, now)
	re.NoError(err)
	re.False(updated)
	re.Equal(uint64(32), minSsp.SafePoint)

	minSsp, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(2, "native_br", 64, math.MaxInt64, now)
	re.NoError(err)
	re.True(updated)
	re.Equal("gc_worker", minSsp.ServiceID)
	re.Equal(uint64(32), minSsp.SafePoint)

	// CompatibleLoadAllServiceGCSafePoints will found the native_br service safe point.
	barrier := s.getGCBarrier(2, "native_br")
	re.Equal("native_br", barrier.BarrierID)
	re.Equal(uint64(64), barrier.BarrierTS)
	_, allSsp, err = s.provider.CompatibleLoadAllServiceGCSafePoints(2)
	re.NoError(err)
	re.Len(allSsp, 1)
	re.Equal("native_br", allSsp[0].ServiceID)
	re.Equal(uint64(64), allSsp[0].SafePoint)

	// It blocks the specified keyspace, but not all keyspaces.
	for _, tc := range []struct {
		keyspaceID uint32
		block      bool
	}{
		{2, true},
		{constant.NullKeyspaceID, false},
	} {
		res, err = s.manager.AdvanceTxnSafePoint(tc.keyspaceID, 100, now)
		re.NoError(err)
		if tc.block {
			re.Equal(uint64(64), res.NewTxnSafePoint)
			re.Contains(res.BlockerDescription, `BarrierID: "native_br"`)
		} else {
			re.Equal(uint64(100), res.NewTxnSafePoint)
		}
	}
}

func (s *gcStateManagerTestSuite) TestRedirectKeyspace() {
	re := s.Require()

	for _, keyspaceID := range s.keyspacePresets.manageable {
		for _, isUserAPI := range []bool{true, false} {
			redirected, keyspaceName, err := s.manager.redirectKeyspace(keyspaceID, isUserAPI)
			re.NoError(err, "keyspaceID: %d, isUserAPI: %v", keyspaceID, isUserAPI)
			re.Equal(keyspaceID, redirected, "keyspaceID: %d, isUserAPI: %v", keyspaceID, isUserAPI)
			switch keyspaceID {
			case constant.NullKeyspaceID:
				re.Equal("<null_keyspace>", keyspaceName)
			case constant.SystemKeyspaceID:
				re.Equal("SYSTEM", keyspaceName)
			default:
				re.Equal(fmt.Sprintf("ks%d", keyspaceID), keyspaceName)
			}
		}
	}

	for _, keyspaceID := range s.keyspacePresets.unmanageable {
		redirected, keyspaceName, err := s.manager.redirectKeyspace(keyspaceID, true)
		re.NoError(err, "keyspaceID: %d", keyspaceID)
		re.Equal(constant.NullKeyspaceID, redirected, "keyspaceID: %d", keyspaceID)
		re.Equal("<null_keyspace>", keyspaceName)

		_, _, err = s.manager.redirectKeyspace(keyspaceID, false)
		re.Error(err, "keyspaceID: %d", keyspaceID)
		re.ErrorIs(err, errs.ErrGCOnInvalidKeyspace, "keyspaceID: %d", keyspaceID)
	}

	for _, keyspaceID := range s.keyspacePresets.notExisting {
		for _, isUserAPI := range []bool{true, false} {
			_, _, err := s.manager.redirectKeyspace(keyspaceID, isUserAPI)
			re.Error(err, "keyspaceID: %d, isUserAPI: %v", keyspaceID, isUserAPI)
			re.ErrorIs(err, errs.ErrKeyspaceNotFound, "keyspaceID: %d, isUserAPI: %v", keyspaceID, isUserAPI)
		}
	}

	for _, keyspaceID := range s.keyspacePresets.nullSynonyms {
		for _, isUserAPI := range []bool{true, false} {
			redirected, keyspaceName, err := s.manager.redirectKeyspace(keyspaceID, isUserAPI)
			re.NoError(err)
			re.Equal(constant.NullKeyspaceID, redirected)
			re.Equal("<null_keyspace>", keyspaceName)
		}
	}

	// Check all public methods that accepts keyspaceID are all correctly redirected.
	testedFunc := []func(keyspaceID uint32) error{
		func(keyspaceID uint32) error {
			_, err1 := s.manager.GetGCState(keyspaceID, false)
			return errors.AddStack(err1)
		},
		func(keyspaceID uint32) error {
			_, err1 := s.manager.AdvanceTxnSafePoint(keyspaceID, 10, time.Now())
			return errors.AddStack(err1)
		},
		func(keyspaceID uint32) error {
			_, _, err1 := s.manager.AdvanceGCSafePoint(keyspaceID, 10)
			return errors.AddStack(err1)
		},
		func(keyspaceID uint32) error {
			_, err1 := s.manager.SetGCBarrier(keyspaceID, "b", 15, time.Hour, time.Now())
			return errors.AddStack(err1)
		},
		func(keyspaceID uint32) error {
			_, err1 := s.manager.DeleteGCBarrier(keyspaceID, "b")
			return errors.AddStack(err1)
		},
	}
	isUserAPI := []bool{true, false, false, true, true}

	for funcIndex, f := range testedFunc {
		for _, keyspaceID := range s.keyspacePresets.manageable {
			err := f(keyspaceID)
			re.NoError(err)
		}

		for _, keyspaceID := range s.keyspacePresets.unmanageable {
			err := f(keyspaceID)
			if isUserAPI[funcIndex] {
				re.NoError(err)
			} else {
				re.Error(err)
				re.ErrorIs(err, errs.ErrGCOnInvalidKeyspace)
			}
		}

		for _, keyspaceID := range s.keyspacePresets.notExisting {
			err := f(keyspaceID)
			re.Error(err)
			re.ErrorIs(err, errs.ErrKeyspaceNotFound)
		}

		for _, keyspaceID := range s.keyspacePresets.nullSynonyms {
			err := f(keyspaceID)
			re.NoError(err)
		}
	}
}

func globalGCBarrierIDs(barriers []*endpoint.GlobalGCBarrier) []string {
	ids := make([]string, 0, len(barriers))
	for _, barrier := range barriers {
		ids = append(ids, barrier.BarrierID)
	}
	return ids
}

func (s *gcStateManagerTestSuite) TestGetGCStateWithGlobalGCBarriers() {
	re := s.Require()
	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	state, barriers, err := s.manager.GetGCStateWithGlobalGCBarriers(
		constant.NullKeyspaceID,
		true,
	)
	re.NoError(err)
	re.Equal(constant.NullKeyspaceID, state.KeyspaceID)
	re.Zero(state.TxnSafePoint)
	re.Zero(state.GCSafePoint)
	re.Empty(state.GCBarriers)
	re.Empty(barriers)

	_, err = s.manager.SetGlobalGCBarrier(
		ctx,
		"active",
		20,
		time.Hour,
		now,
	)
	re.NoError(err)
	_, err = s.manager.SetGlobalGCBarrier(
		ctx,
		"expired",
		15,
		time.Second,
		now.Add(-2*time.Second),
	)
	re.NoError(err)
	_, err = s.manager.SetGCBarrier(
		constant.NullKeyspaceID,
		"local",
		25,
		time.Hour,
		now,
	)
	re.NoError(err)

	state, barriers, err = s.manager.GetGCStateWithGlobalGCBarriers(
		constant.NullKeyspaceID,
		true,
	)
	re.NoError(err)
	re.Empty(state.GCBarriers)
	re.ElementsMatch(
		[]string{"active", "expired"},
		globalGCBarrierIDs(barriers),
	)

	state, barriers, err = s.manager.GetGCStateWithGlobalGCBarriers(
		constant.NullKeyspaceID,
		false,
	)
	re.NoError(err)
	re.Len(state.GCBarriers, 1)
	re.Equal("local", state.GCBarriers[0].BarrierID)
	re.ElementsMatch(
		[]string{"active", "expired"},
		globalGCBarrierIDs(barriers),
	)

	if !kerneltype.IsNextGen() {
		state, barriers, err =
			s.manager.GetGCStateWithGlobalGCBarriers(1, true)
		re.NoError(err)
		re.Equal(constant.NullKeyspaceID, state.KeyspaceID)
		re.ElementsMatch(
			[]string{"active", "expired"},
			globalGCBarrierIDs(barriers),
		)
	}

	s.manager.gcStateCache.remove(constant.NullKeyspaceID)
	tracker := s.trackGCStateCacheAccessCounters()
	_, _, err = s.manager.GetGCStateWithGlobalGCBarriers(
		constant.NullKeyspaceID,
		true,
	)
	re.NoError(err)
	re.Equal(gcStateCacheAccessCounterSnapshot{}, tracker.snapshot())

	_, err = s.manager.GetGCState(constant.NullKeyspaceID, true)
	re.NoError(err)
	re.Equal(1, tracker.snapshot().hit)
	re.Zero(tracker.snapshot().miss)
}

func (s *gcStateManagerTestSuite) TestGetGCStateWithGlobalGCBarriersReturnsNoPartialResult() {
	re := s.Require()
	re.NoError(s.storage.Save(
		keypath.GlobalGCBarrierPath("corrupt"),
		"{",
	))

	state, barriers, err :=
		s.manager.GetGCStateWithGlobalGCBarriers(
			constant.NullKeyspaceID,
			true,
		)
	re.Error(err)
	re.Equal(GCState{}, state)
	re.Nil(barriers)
}

func (s *gcStateManagerTestSuite) TestGetGCStateWithGlobalGCBarriersRejectsRevisionConflict() {
	re := s.Require()
	ctx := context.Background()
	now := time.Now().Truncate(time.Second)
	_, err := s.manager.SetGlobalGCBarrier(
		ctx,
		"snapshot",
		100,
		time.Hour,
		now,
	)
	re.NoError(err)

	failpointName :=
		"github.com/tikv/pd/pkg/gc/" +
			"getGCStateWithGlobalGCBarriersAfterRead"
	readDone := make(chan struct{})
	continueRead := make(chan struct{})
	var (
		readDoneOnce sync.Once
		releaseOnce  sync.Once
		enabled      = true
	)
	re.NoError(failpoint.EnableCall(failpointName, func() {
		readDoneOnce.Do(func() {
			close(readDone)
		})
		<-continueRead
	}))
	defer func() {
		releaseOnce.Do(func() {
			close(continueRead)
		})
		if enabled {
			re.NoError(failpoint.Disable(failpointName))
		}
	}()

	type result struct {
		state    GCState
		barriers []*endpoint.GlobalGCBarrier
		err      error
	}
	resultCh := make(chan result, 1)
	go func() {
		state, barriers, err :=
			s.manager.GetGCStateWithGlobalGCBarriers(
				constant.NullKeyspaceID,
				true,
			)
		resultCh <- result{
			state:    state,
			barriers: barriers,
			err:      err,
		}
	}()

	select {
	case <-readDone:
	case <-time.After(5 * time.Second):
		re.FailNow(
			"combined GC state read did not reach the failpoint",
		)
	}

	otherManager := NewGCStateManager(
		s.provider,
		s.manager.cfg,
		s.manager.keyspaceManager,
		nil,
		nil,
		0,
	)
	s.T().Cleanup(otherManager.CloseBarrierMetrics)
	stopOtherManager := otherManager.OnNodeBecomesLeader()
	defer stopOtherManager()
	_, err = otherManager.SetGlobalGCBarrier(
		ctx,
		"snapshot",
		200,
		time.Hour,
		now,
	)
	re.NoError(err)

	releaseOnce.Do(func() {
		close(continueRead)
	})
	var first result
	select {
	case first = <-resultCh:
	case <-time.After(5 * time.Second):
		re.FailNow("combined GC state read did not return")
	}
	re.True(errors.ErrorEqual(first.err, errs.ErrEtcdTxnConflict))
	re.Equal(GCState{}, first.state)
	re.Nil(first.barriers)

	re.NoError(failpoint.Disable(failpointName))
	enabled = false

	_, barriers, err :=
		s.manager.GetGCStateWithGlobalGCBarriers(
			constant.NullKeyspaceID,
			true,
		)
	re.NoError(err)
	re.Len(barriers, 1)
	re.Equal(uint64(200), barriers[0].BarrierTS)
}

func (s *gcStateManagerTestSuite) TestGetGCState() {
	re := s.Require()

	// Check the result of GetAllKeyspaceGCStates and GetGCState are matching.
	checkAllKeyspaceGCStates := func() {
		allStates, err := s.manager.GetAllKeyspacesGCStates(context.Background(), false)
		re.NoError(err)
		re.Len(allStates, len(s.keyspacePresets.all))
		for keyspaceID, state := range allStates {
			if slices.Contains(s.keyspacePresets.manageable, keyspaceID) {
				re.Equal(keyspaceID, state.KeyspaceID)

				s, err := s.manager.GetGCState(keyspaceID, false)
				re.NoError(err)
				re.Equal(s, state)
			} else {
				re.Contains(s.keyspacePresets.unmanageable, keyspaceID)
				re.Equal(keyspaceID, state.KeyspaceID)
				re.False(state.IsKeyspaceLevel)
			}
		}
	}

	for _, keyspaceID := range s.keyspacePresets.manageable {
		state, err := s.manager.GetGCState(keyspaceID, false)
		re.NoError(err)
		re.Equal(keyspaceID, state.KeyspaceID)
		if keyspaceID == constant.NullKeyspaceID {
			re.False(state.IsKeyspaceLevel)
		} else {
			re.True(state.IsKeyspaceLevel)
		}
		re.Equal(uint64(0), state.TxnSafePoint)
		re.Equal(uint64(0), state.GCSafePoint)
		re.Empty(state.GCBarriers)
	}

	for _, keyspaceID := range slices.Concat(s.keyspacePresets.unmanageable, s.keyspacePresets.nullSynonyms) {
		state, err := s.manager.GetGCState(keyspaceID, false)
		re.NoError(err)
		re.Equal(constant.NullKeyspaceID, state.KeyspaceID)
		re.False(state.IsKeyspaceLevel)
		re.Equal(uint64(0), state.TxnSafePoint)
		re.Equal(uint64(0), state.GCSafePoint)
		re.Empty(state.GCBarriers)
	}

	for _, keyspaceID := range s.keyspacePresets.notExisting {
		_, err := s.manager.GetGCState(keyspaceID, false)
		re.Error(err)
		re.ErrorIs(err, errs.ErrKeyspaceNotFound)
	}

	checkAllKeyspaceGCStates()

	now := time.Now().Truncate(time.Second)

	// Do some operations to change their states.
	_, err := s.manager.AdvanceTxnSafePoint(constant.NullKeyspaceID, 20, now)
	re.NoError(err)
	_, _, err = s.manager.AdvanceGCSafePoint(constant.NullKeyspaceID, 15)
	re.NoError(err)
	_, err = s.manager.SetGCBarrier(constant.NullKeyspaceID, "b1", 25, time.Hour, now)
	re.NoError(err)
	_, err = s.manager.SetGCBarrier(constant.NullKeyspaceID, "b2", 25, time.Hour*2, now)
	re.NoError(err)
	_, err = s.manager.AdvanceTxnSafePoint(2, 50, now)
	re.NoError(err)
	_, _, err = s.manager.AdvanceGCSafePoint(2, 45)
	re.NoError(err)
	_, err = s.manager.SetGCBarrier(2, "b1", 55, time.Hour, now)
	re.NoError(err)
	_, err = s.manager.SetGCBarrier(2, "b3", 60, time.Duration(math.MaxInt64), now)
	re.NoError(err)

	state, err := s.manager.GetGCState(constant.NullKeyspaceID, false)
	re.NoError(err)
	re.Equal(constant.NullKeyspaceID, state.KeyspaceID)
	re.False(state.IsKeyspaceLevel)
	re.Equal(uint64(20), state.TxnSafePoint)
	re.Equal(uint64(15), state.GCSafePoint)
	re.Equal([]*endpoint.GCBarrier{
		endpoint.NewGCBarrier("b1", 25, ptime(now.Add(time.Hour))),
		endpoint.NewGCBarrier("b2", 25, ptime(now.Add(time.Hour*2))),
	}, state.GCBarriers)

	state, err = s.manager.GetGCState(2, false)
	re.NoError(err)
	re.Equal(uint32(2), state.KeyspaceID)
	re.True(state.IsKeyspaceLevel)
	re.Equal(uint64(50), state.TxnSafePoint)
	re.Equal(uint64(45), state.GCSafePoint)
	re.Equal([]*endpoint.GCBarrier{
		endpoint.NewGCBarrier("b1", 55, ptime(now.Add(time.Hour))),
		endpoint.NewGCBarrier("b3", 60, nil),
	}, state.GCBarriers)

	// Check excluding GC barriers
	state, err = s.manager.GetGCState(2, true)
	re.NoError(err)
	re.Equal(uint32(2), state.KeyspaceID)
	re.True(state.IsKeyspaceLevel)
	re.Equal(uint64(50), state.TxnSafePoint)
	re.Equal(uint64(45), state.GCSafePoint)
	re.Empty(state.GCBarriers)

	checkAllKeyspaceGCStates()
}

func (s *gcStateManagerTestSuite) TestGetAllKeyspacesGCStatesExcludingGCBarriers() {
	re := s.Require()

	for _, keyspaceID := range s.keyspacePresets.manageable {
		_, err := s.manager.SetGCBarrier(keyspaceID, fmt.Sprintf("b1-%d", keyspaceID), 25, time.Hour, time.Now())
		re.NoError(err)
	}

	allStates, err := s.manager.GetAllKeyspacesGCStates(context.Background(), false)
	re.NoError(err)
	re.Len(allStates, len(s.keyspacePresets.all))

	for _, keyspaceID := range s.keyspacePresets.manageable {
		state, ok := allStates[keyspaceID]
		re.True(ok)
		re.Len(state.GCBarriers, 1)
		re.Equal(fmt.Sprintf("b1-%d", keyspaceID), state.GCBarriers[0].BarrierID)
		re.Equal(uint64(25), state.GCBarriers[0].BarrierTS)
	}

	allStates, err = s.manager.GetAllKeyspacesGCStates(context.Background(), true)
	re.NoError(err)
	re.Len(allStates, len(s.keyspacePresets.all))

	for _, keyspaceID := range s.keyspacePresets.manageable {
		state, ok := allStates[keyspaceID]
		re.True(ok)
		re.Empty(state.GCBarriers)
	}
}

func (s *gcStateManagerTestSuite) TestGetAllKeyspacesGCStatesExcludingGCBarriersFiltersArchivedCachedState() {
	re := s.Require()

	const keyspaceIDArchived = uint32(2)
	_, err := s.manager.AdvanceTxnSafePoint(keyspaceIDArchived, 20, time.Now())
	re.NoError(err)
	cachedState, ok := s.manager.gcStateCache.load(keyspaceIDArchived)
	re.True(ok)
	re.Equal(uint64(20), cachedState.TxnSafePoint)

	_, err = s.manager.keyspaceManager.UpdateKeyspaceState("ks2", keyspacepb.KeyspaceState_DISABLED, time.Now().Unix())
	re.NoError(err)
	_, err = s.manager.keyspaceManager.UpdateKeyspaceState("ks2", keyspacepb.KeyspaceState_ARCHIVED, time.Now().Unix())
	re.NoError(err)

	// The keyspace state change itself does not invalidate GCStateManager's local cache.
	_, ok = s.manager.gcStateCache.load(keyspaceIDArchived)
	re.True(ok)

	allStates, err := s.manager.GetAllKeyspacesGCStates(context.Background(), false)
	re.NoError(err)
	re.Len(allStates, len(s.keyspacePresets.all)-1)
	_, ok = allStates[keyspaceIDArchived]
	re.False(ok)
	_, ok = s.manager.gcStateCache.load(keyspaceIDArchived)
	re.True(ok)

	allStates, err = s.manager.GetAllKeyspacesGCStates(context.Background(), true)
	re.NoError(err)
	re.Len(allStates, len(s.keyspacePresets.all)-1)
	_, ok = allStates[keyspaceIDArchived]
	re.False(ok)
	_, ok = s.manager.gcStateCache.load(keyspaceIDArchived)
	re.False(ok)
}

func (s *gcStateManagerTestSuite) TestGetGCStateCacheMissConcurrent() {
	re := s.Require()
	s.ensureMarkedLeader()
	tracker := s.trackGCStateCacheAccessCounters()

	const keyspaceID = uint32(2)
	before := tracker.snapshot()

	// Make every worker stop after the fast-path cache miss but before it can
	// continue the slow path. Once released, every request is already past the
	// fast-path cache lookup, so each request can only end up as either a
	// slow-path miss or a slow-path cache hit, depending on scheduler
	// interleaving around the cache update.
	reachedSlowPath := make(chan struct{})
	releaseSlowPath := make(chan struct{})
	var releaseOnce sync.Once
	releaseWorkers := func() {
		releaseOnce.Do(func() {
			close(releaseSlowPath)
		})
	}
	defer releaseWorkers()

	const concurrency = 6
	var reachedCount atomic.Int32
	failpointName := "github.com/tikv/pd/pkg/gc/getGCStateBeforeSlowPath"
	re.NoError(failpoint.EnableCall(failpointName, func() {
		if reachedCount.Add(1) == concurrency {
			close(reachedSlowPath)
		}
		<-releaseSlowPath
	}))
	defer func() {
		re.NoError(failpoint.Disable(failpointName))
	}()

	type result struct {
		state GCState
		err   error
	}
	results := make(chan result, concurrency)
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for range concurrency {
		go func() {
			defer wg.Done()
			state, err := s.manager.GetGCState(keyspaceID, true)
			results <- result{state: state, err: err}
		}()
	}

	select {
	case <-reachedSlowPath:
	case <-time.After(5 * time.Second):
		re.FailNow("not all concurrent GetGCState calls reached the slow path")
	}
	releaseWorkers()

	wg.Wait()
	close(results)

	var first GCState
	for i := range concurrency {
		res := <-results
		re.NoError(res.err)
		if i == 0 {
			first = res.state
			continue
		}
		re.Equal(first, res.state)
	}

	after := tracker.snapshot()
	re.Equal(before.hit, after.hit)
	re.Greater(after.miss, before.miss)
	re.Equal(
		before.miss+before.slowHit+concurrency,
		after.miss+after.slowHit,
	)

	cachedState, ok := s.manager.gcStateCache.load(keyspaceID)
	re.True(ok)
	re.Equal(first.TxnSafePoint, cachedState.TxnSafePoint)
	re.Equal(first.GCSafePoint, cachedState.GCSafePoint)
}

func (s *gcStateManagerTestSuite) TestGetGCStateCacheHitConcurrent() {
	re := s.Require()
	s.ensureMarkedLeader()
	tracker := s.trackGCStateCacheAccessCounters()

	const keyspaceID = uint32(2)
	// Warm the cache once. Every concurrent request below should then stay on
	// the read-lock-protected fast path and avoid both slow hits and storage reads.
	expected, err := s.manager.GetGCState(keyspaceID, true)
	re.NoError(err)

	before := tracker.snapshot()

	const concurrency = 6
	type result struct {
		state GCState
		err   error
	}
	results := make(chan result, concurrency)
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for range concurrency {
		go func() {
			defer wg.Done()
			state, err := s.manager.GetGCState(keyspaceID, true)
			results <- result{state: state, err: err}
		}()
	}
	wg.Wait()
	close(results)

	for res := range results {
		re.NoError(res.err)
		re.Equal(expected, res.state)
	}

	after := tracker.snapshot()
	re.Equal(before.hit+concurrency, after.hit)
	re.Equal(before.slowHit, after.slowHit)
	re.Equal(before.miss, after.miss)
}

func (s *gcStateManagerTestSuite) TestGetGCStateReadFailureDoesNotPopulateCache() {
	re := s.Require()
	s.ensureMarkedLeader()
	tracker := s.trackGCStateCacheAccessCounters()

	const keyspaceID = uint32(2)
	before := tracker.snapshot()

	// Corrupt only the persisted txn safe point. A failed load must return an
	// error and, more importantly, must not install a zero-valued partial state
	// into the cache.
	re.NoError(s.storage.Save(keypath.TxnSafePointPath(keyspaceID), "invalid-txn-safe-point"))

	_, err := s.manager.GetGCState(keyspaceID, true)
	re.Error(err)
	re.Contains(err.Error(), "invalid syntax")
	_, ok := s.manager.gcStateCache.load(keyspaceID)
	re.False(ok)

	afterFailure := tracker.snapshot()
	re.Equal(before.miss+1, afterFailure.miss)
	re.Equal(before.hit, afterFailure.hit)
	re.Equal(before.slowHit, afterFailure.slowHit)

	re.NoError(s.storage.Save(keypath.TxnSafePointPath(keyspaceID), "123"))

	// After repairing storage, GetGCState must go back to storage again instead
	// of returning a stale/empty cached value from the previous failed attempt.
	state, err := s.manager.GetGCState(keyspaceID, true)
	re.NoError(err)
	re.Equal(uint64(123), state.TxnSafePoint)
	re.Empty(state.GCBarriers)

	cachedState, ok := s.manager.gcStateCache.load(keyspaceID)
	re.True(ok)
	re.Equal(uint64(123), cachedState.TxnSafePoint)

	afterRecovery := tracker.snapshot()
	re.Equal(before.miss+2, afterRecovery.miss)
	re.Equal(before.hit, afterRecovery.hit)
	re.Equal(before.slowHit, afterRecovery.slowHit)
}

func (s *gcStateManagerTestSuite) TestDeleteGCBarrierWithoutCacheTriggersFreshRead() {
	re := s.Require()
	s.ensureMarkedLeader()
	tracker := s.trackGCStateCacheAccessCounters()

	const keyspaceID = uint32(2)
	now := time.Now().Truncate(time.Second)
	_, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 20, now)
	re.NoError(err)
	s.manager.gcStateCache.remove(keyspaceID)
	_, err = s.manager.SetGCBarrier(keyspaceID, "b1", 30, time.Hour, now)
	re.NoError(err)

	// GC barrier mutations do not populate the safe-point cache.
	_, ok := s.manager.gcStateCache.load(keyspaceID)
	re.False(ok)

	_, err = s.manager.DeleteGCBarrier(keyspaceID, "b1")
	re.NoError(err)
	_, ok = s.manager.gcStateCache.load(keyspaceID)
	re.False(ok)

	before := tracker.snapshot()

	// Since no cache exists, the first excludeGCBarriers read after deletion
	// must miss and reload the safe points from storage.
	state, err := s.manager.GetGCState(keyspaceID, true)
	re.NoError(err)
	re.Equal(uint64(20), state.TxnSafePoint)

	after := tracker.snapshot()
	re.Equal(before.miss+1, after.miss)
	re.Equal(before.hit, after.hit)
	re.Equal(before.slowHit, after.slowHit)
}

func (s *gcStateManagerTestSuite) TestDeleteGCBarrierKeepsWarmSafePointCacheUsable() {
	re := s.Require()
	s.ensureMarkedLeader()
	tracker := s.trackGCStateCacheAccessCounters()

	const keyspaceID = uint32(2)
	now := time.Now().Truncate(time.Second)
	_, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 20, now)
	re.NoError(err)
	_, err = s.manager.SetGCBarrier(keyspaceID, "b1", 30, time.Hour, now)
	re.NoError(err)

	_, err = s.manager.GetGCState(keyspaceID, true)
	re.NoError(err)

	// The cache only stores safe points. Deleting a barrier does not change
	// those values, so a warmed excludeGCBarriers cache should stay reusable.
	beforeDelete := tracker.snapshot()
	_, err = s.manager.DeleteGCBarrier(keyspaceID, "b1")
	re.NoError(err)

	cachedState, ok := s.manager.gcStateCache.load(keyspaceID)
	re.True(ok)
	re.Equal(uint64(20), cachedState.TxnSafePoint)

	state, err := s.manager.GetGCState(keyspaceID, true)
	re.NoError(err)
	re.Equal(uint64(20), state.TxnSafePoint)

	afterRead := tracker.snapshot()
	re.Equal(beforeDelete.hit+1, afterRead.hit)
	re.Equal(beforeDelete.slowHit, afterRead.slowHit)
	re.Equal(beforeDelete.miss, afterRead.miss)
}

func (s *gcStateManagerTestSuite) TestAdvanceGCSafePointUpdatesWarmCache() {
	re := s.Require()
	s.ensureMarkedLeader()
	tracker := s.trackGCStateCacheAccessCounters()

	const keyspaceID = uint32(2)
	_, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 50, time.Now())
	re.NoError(err)

	state, err := s.manager.GetGCState(keyspaceID, true)
	re.NoError(err)
	re.Equal(uint64(0), state.GCSafePoint)

	beforeAdvance := tracker.snapshot()
	oldGCSafePoint, newGCSafePoint, err := s.manager.AdvanceGCSafePoint(keyspaceID, 40)
	re.NoError(err)
	re.Equal(uint64(0), oldGCSafePoint)
	re.Equal(uint64(40), newGCSafePoint)

	state, err = s.manager.GetGCState(keyspaceID, true)
	re.NoError(err)
	re.Equal(uint64(40), state.GCSafePoint)

	// AdvanceGCSafePoint is expected to patch an existing cache entry rather
	// than invalidate it or force the next read through storage.
	afterRead := tracker.snapshot()
	re.Equal(beforeAdvance.hit+1, afterRead.hit)
	re.Equal(beforeAdvance.slowHit, afterRead.slowHit)
	re.Equal(beforeAdvance.miss, afterRead.miss)
}

func (s *gcStateManagerTestSuite) TestCompatibleUpdateGCSafePointSmallerTargetKeepsWarmCacheUsable() {
	re := s.Require()
	s.ensureMarkedLeader()
	tracker := s.trackGCStateCacheAccessCounters()

	const keyspaceID = uint32(2)
	_, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 50, time.Now())
	re.NoError(err)
	_, _, err = s.manager.AdvanceGCSafePoint(keyspaceID, 40)
	re.NoError(err)

	state, err := s.manager.GetGCState(keyspaceID, true)
	re.NoError(err)
	re.Equal(uint64(50), state.TxnSafePoint)
	re.Equal(uint64(40), state.GCSafePoint)

	beforeUpdate := tracker.snapshot()
	oldGCSafePoint, newGCSafePoint, err := s.manager.CompatibleUpdateGCSafePoint(keyspaceID, 35)
	re.NoError(err)
	re.Equal(uint64(40), oldGCSafePoint)
	re.Equal(uint64(40), newGCSafePoint)

	cachedState, ok := s.manager.gcStateCache.load(keyspaceID)
	re.True(ok)
	re.Equal(uint64(50), cachedState.TxnSafePoint)
	re.Equal(uint64(40), cachedState.GCSafePoint)

	state, err = s.manager.GetGCState(keyspaceID, true)
	re.NoError(err)
	re.Equal(uint64(50), state.TxnSafePoint)
	re.Equal(uint64(40), state.GCSafePoint)

	afterRead := tracker.snapshot()
	re.Equal(beforeUpdate.hit+1, afterRead.hit)
	re.Equal(beforeUpdate.slowHit, afterRead.slowHit)
	re.Equal(beforeUpdate.miss, afterRead.miss)
}

func (s *gcStateManagerTestSuite) TestSetGCBarrierKeepsWarmSafePointCacheUsable() {
	re := s.Require()
	s.ensureMarkedLeader()
	tracker := s.trackGCStateCacheAccessCounters()

	const keyspaceID = uint32(2)
	now := time.Now().Truncate(time.Second)

	_, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 25, now)
	re.NoError(err)
	_, _, err = s.manager.AdvanceGCSafePoint(keyspaceID, 10)
	re.NoError(err)

	state, err := s.manager.GetGCState(keyspaceID, true)
	re.NoError(err)
	re.Equal(uint64(25), state.TxnSafePoint)
	re.Equal(uint64(10), state.GCSafePoint)

	// Setting a barrier should not invalidate or mutate the safe-point-only
	// cache entry. excludeGCBarriers reads should keep hitting the warmed cache.
	beforeSet := tracker.snapshot()
	_, err = s.manager.SetGCBarrier(keyspaceID, "b1", 30, time.Hour, now)
	re.NoError(err)

	state, err = s.manager.GetGCState(keyspaceID, true)
	re.NoError(err)
	re.Equal(uint64(25), state.TxnSafePoint)
	re.Equal(uint64(10), state.GCSafePoint)

	afterFirstRead := tracker.snapshot()
	re.Equal(beforeSet.hit+1, afterFirstRead.hit)
	re.Equal(beforeSet.slowHit, afterFirstRead.slowHit)
	re.Equal(beforeSet.miss, afterFirstRead.miss)

	// A full read still sees the barrier from storage, showing that the cache
	// remains intentionally limited to safe points.
	state, err = s.manager.GetGCState(keyspaceID, false)
	re.NoError(err)
	re.Equal([]*endpoint.GCBarrier{
		endpoint.NewGCBarrier("b1", 30, ptime(now.Add(time.Hour))),
	}, state.GCBarriers)
}

func (s *gcStateManagerTestSuite) TestGetAllKeyspacesMaxTxnSafePoint() {
	re := s.Require()

	var txnSafePoint uint64
	var keyspaceName string
	var keyspaceID uint32
	err := s.provider.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
		var err1 error
		txnSafePoint, keyspaceName, keyspaceID, err1 = s.manager.getMaxTxnSafePointAmongAllKeyspaces(wb)
		return err1
	})
	re.NoError(err)
	re.Equal(uint64(0), txnSafePoint)
	re.Empty(keyspaceName)
	re.Equal(uint32(0), keyspaceID)

	// change the value and check again
	for i, keyspaceID := range s.keyspacePresets.manageable {
		_, err = s.manager.AdvanceTxnSafePoint(keyspaceID, uint64(i+1), time.Now())
		re.NoError(err)
	}
	err = s.provider.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
		var err1 error
		txnSafePoint, keyspaceName, keyspaceID, err1 = s.manager.getMaxTxnSafePointAmongAllKeyspaces(wb)
		return err1
	})
	re.NoError(err)
	re.Equal(uint64(len(s.keyspacePresets.manageable)), txnSafePoint)

	// In NextGen, all keyspaces are manageable, so the max should be ks3
	// In Classic, only certain keyspaces are manageable, so the max should be ks2
	if kerneltype.IsNextGen() {
		re.Equal("ks3", keyspaceName)
		re.Equal(uint32(3), keyspaceID)
	} else {
		re.Equal("ks2", keyspaceName)
		re.Equal(uint32(2), keyspaceID)
	}
}

func (s *gcStateManagerTestSuite) TestWeakenedConstraints() {
	re := s.Require()

	// In some cases the constraints to GC barrier can be violated. Test that the GCStateManager handles these case in
	// proper way.
	for _, keyspaceID := range s.keyspacePresets.manageable {
		_, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 20, time.Now())
		re.NoError(err)
		// Force writing a GC barrier with a barrierTS that is smaller than the current txn safe point.
		err = s.provider.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
			return wb.SetGCBarrier(keyspaceID, endpoint.NewGCBarrier("b1", 10, nil))
		})
		re.NoError(err)
		// Further advancement of txn safe point takes no effect, and the txn safe point neither goes forward nor
		// backward.
		res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 30, time.Now())
		re.NoError(err)
		re.Equal(uint64(20), res.OldTxnSafePoint)
		re.Equal(uint64(20), res.NewTxnSafePoint)
		re.Equal(uint64(30), res.Target)
		re.Contains(res.BlockerDescription, "BarrierID: \"b1\"")
		s.checkTxnSafePoint(keyspaceID, 20)

		// DeleteGCBarrier can be used to remove the barrier as usual.
		_, err = s.manager.DeleteGCBarrier(keyspaceID, "b1")
		re.NoError(err)
		// The txn safe point can be advanced then.
		res, err = s.manager.AdvanceTxnSafePoint(keyspaceID, 30, time.Now())
		re.NoError(err)
		re.Equal(uint64(20), res.OldTxnSafePoint)
		re.Equal(uint64(30), res.NewTxnSafePoint)
		re.Empty(res.BlockerDescription)
		s.checkTxnSafePoint(keyspaceID, 30)
	}
}

func (s *gcStateManagerTestSuite) testDowngradeCompatibility(keyspaceID uint32) {
	re := s.Require()
	now := time.Now()

	// When downgrade compatible mode of AdvanceTxnSafePoint is triggered, the "gc_worker"'s service safe point
	// will be updated synchronized with the txn safe point.
	s.putLegacyGCWorkerServiceSafePoint(keyspaceID, 0)
	for _, target := range []uint64{10, 20} {
		res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, target, now)
		re.NoError(err)
		re.Equal(target-10, res.OldTxnSafePoint)
		re.Equal(target, res.NewTxnSafePoint)
		re.Empty(res.BlockerDescription)
		re.Equal(target, s.getLegacyGCWorkerServiceSafePoint(keyspaceID).SafePoint)
	}

	// Allow decreasing.
	s.putLegacyGCWorkerServiceSafePoint(keyspaceID, 30)
	res, err := s.manager.AdvanceTxnSafePoint(keyspaceID, 25, now)
	re.NoError(err)
	re.Equal(uint64(20), res.OldTxnSafePoint)
	re.Equal(uint64(25), res.NewTxnSafePoint)
	re.Empty(res.BlockerDescription)
	re.Equal(uint64(25), s.getLegacyGCWorkerServiceSafePoint(keyspaceID).SafePoint)

	// Not visible by GetGCStates or GetAllKeyspacesGCStates.
	gcState, err := s.manager.GetGCState(keyspaceID, false)
	re.NoError(err)
	re.Empty(gcState.GCBarriers)
	allGCStates, err := s.manager.GetAllKeyspacesGCStates(context.Background(), false)
	re.NoError(err)
	re.Empty(allGCStates[keyspaceID].GCBarriers)

	// And it works correctly when there are other valid GC barriers.
	_, err = s.manager.SetGCBarrier(keyspaceID, "b1", 40, time.Hour, now)
	re.NoError(err)
	gcState, err = s.manager.GetGCState(keyspaceID, false)
	re.NoError(err)
	re.Len(gcState.GCBarriers, 1)
	re.Equal("b1", gcState.GCBarriers[0].BarrierID)
	re.Equal(uint64(40), gcState.GCBarriers[0].BarrierTS)
	allGCStates, err = s.manager.GetAllKeyspacesGCStates(context.Background(), false)
	re.NoError(err)
	re.Len(allGCStates[keyspaceID].GCBarriers, 1)
	re.Equal("b1", allGCStates[keyspaceID].GCBarriers[0].BarrierID)
	re.Equal(uint64(40), allGCStates[keyspaceID].GCBarriers[0].BarrierTS)
}

func (s *gcStateManagerTestSuite) TestDowngradeCompatibilityForNullKeyspace() {
	s.testDowngradeCompatibility(constant.NullKeyspaceID)
}

func (s *gcStateManagerTestSuite) TestDowngradeCompatibilityForNonNullKeyspace() {
	s.testDowngradeCompatibility(2)
}

func (s *gcStateManagerTestSuite) TestGetAllKeyspacesGCStatesConcurrentCallSharingResult() {
	re := s.Require()

	var executionCount atomic.Int64

	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesFinish", "pause"))
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesStart", func() {
		executionCount.Add(1)
	}))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesStart"))
	}()

	type result struct {
		gcStates map[uint32]GCState
		err      error
	}
	ch := make(chan result, 10)

	callOnce := func() {
		gcStates, err := s.manager.GetAllKeyspacesGCStates(context.Background(), false)
		ch <- result{gcStates: gcStates, err: err}
	}

	go callOnce()

	// Blocked
	select {
	case res := <-ch:
		re.FailNowf("failpoint not taking effect to block the invocation to GetAllKeyspacesGCStates", "result: %v, %v", res.gcStates, res.err)
	case <-time.After(time.Millisecond * 200):
	}

	re.Equal(int64(1), executionCount.Load())

	_, err := s.manager.AdvanceTxnSafePoint(constant.NullKeyspaceID, 100, time.Now())
	re.NoError(err)
	// Start another several calls
	const concurrency = 5
	for range concurrency {
		go callOnce()
	}
	// Still blocked
	select {
	case <-ch:
		re.FailNow("expects GetAllKeyspacesGCStates to be blocked but returned")
	case <-time.After(time.Millisecond * 100):
	}

	// Resume execution
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesFinish"))
	// The first call finishes with the old result
	var res result
	select {
	case res = <-ch:
	case <-time.After(time.Second):
		re.FailNow("GetAllKeyspacesGCStates blocked while expected to return")
	}
	re.NoError(res.err)
	re.Equal(uint64(0), res.gcStates[constant.NullKeyspaceID].TxnSafePoint)
	// Following calls started strictly after the first finishes (thus also strictly after the updating), and return
	// the updated result.
	for range concurrency {
		select {
		case res = <-ch:
		case <-time.After(time.Second):
			re.FailNow("GetAllKeyspacesGCStates blocked while expected to return")
		}
		re.NoError(res.err)
		re.Equal(uint64(100), res.gcStates[constant.NullKeyspaceID].TxnSafePoint)
	}

	re.Equal(int64(2), executionCount.Load())
}

func (s *gcStateManagerTestSuite) TestGetAllKeyspacesGCStatesDifferentParametersCallsDoNotShareResult() {
	re := s.Require()

	const keyspaceID = uint32(2)
	_, err := s.manager.SetGCBarrier(keyspaceID, "b1", 25, time.Hour, time.Now())
	re.NoError(err)

	type result struct {
		caller            string
		excludeGCBarriers bool
		gcStates          map[uint32]GCState
		err               error
	}

	runScenario := func(firstExcludeGCBarriers bool) {
		var executionCount atomic.Int64
		finishFailpointEnabled := true

		fullExecBefore := s.manager.allKeyspacesGCStatesSingleFlight.ExecCount()
		excludeExecBefore := s.manager.allKeyspacesGCStatesExcludeGCBarriersSingleFlight.ExecCount()

		re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesFinish", "pause"))
		re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesStart", func() {
			executionCount.Add(1)
		}))
		defer func() {
			re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesStart"))
			if finishFailpointEnabled {
				re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesFinish"))
			}
		}()

		ch := make(chan result, 3)
		callOnce := func(caller string, excludeGCBarriers bool) {
			gcStates, err := s.manager.GetAllKeyspacesGCStates(context.Background(), excludeGCBarriers)
			ch <- result{
				caller:            caller,
				excludeGCBarriers: excludeGCBarriers,
				gcStates:          gcStates,
				err:               err,
			}
		}

		go callOnce("first", firstExcludeGCBarriers)

		select {
		case res := <-ch:
			re.FailNowf("failpoint not taking effect to block the first invocation to GetAllKeyspacesGCStates", "caller: %s, excludeGCBarriers: %v, result: %v, err: %v", res.caller, res.excludeGCBarriers, res.gcStates, res.err)
		case <-time.After(200 * time.Millisecond):
		}
		re.Equal(int64(1), executionCount.Load())

		// The second call uses the other excludeGCBarriers value, so with the
		// correct implementation it must start a separate execution immediately.
		go callOnce("second", !firstExcludeGCBarriers)

		// The third call uses the same parameter as the first one. If the two
		// parameter variants were incorrectly routed to a single OrderedSingleFlight
		// instance, this third call could be merged into the second call's pending
		// batch and receive a result for the wrong parameter.
		go callOnce("third", firstExcludeGCBarriers)

		deadline := time.Now().Add(time.Second)
		for executionCount.Load() < 2 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		re.Equal(
			int64(2),
			executionCount.Load(),
			"calls with different excludeGCBarriers values should use different OrderedSingleFlight instances",
		)

		select {
		case res := <-ch:
			re.FailNowf("expected all invocations to stay blocked before finish failpoint is released", "caller: %s, excludeGCBarriers: %v, result: %v, err: %v", res.caller, res.excludeGCBarriers, res.gcStates, res.err)
		case <-time.After(100 * time.Millisecond):
		}

		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesFinish"))
		finishFailpointEnabled = false

		fullCallCount := 0
		excludeCallCount := 0
		for range 3 {
			var res result
			select {
			case res = <-ch:
			case <-time.After(time.Second):
				re.FailNow("GetAllKeyspacesGCStates blocked while expected to return")
			}
			re.NoError(res.err)
			if res.excludeGCBarriers {
				excludeCallCount++
				re.Empty(res.gcStates[keyspaceID].GCBarriers)
			} else {
				fullCallCount++
				re.Len(res.gcStates[keyspaceID].GCBarriers, 1)
				re.Equal("b1", res.gcStates[keyspaceID].GCBarriers[0].BarrierID)
				re.Equal(uint64(25), res.gcStates[keyspaceID].GCBarriers[0].BarrierTS)
			}
		}

		expectedFullCalls := 1
		expectedExcludeCalls := 2
		expectedFullExecs := fullExecBefore + 1
		expectedExcludeExecs := excludeExecBefore + 2
		if !firstExcludeGCBarriers {
			expectedFullCalls = 2
			expectedExcludeCalls = 1
			expectedFullExecs = fullExecBefore + 2
			expectedExcludeExecs = excludeExecBefore + 1
		}
		re.Equal(expectedFullCalls, fullCallCount)
		re.Equal(expectedExcludeCalls, excludeCallCount)
		re.Equal(expectedFullExecs, s.manager.allKeyspacesGCStatesSingleFlight.ExecCount())
		re.Equal(expectedExcludeExecs, s.manager.allKeyspacesGCStatesExcludeGCBarriersSingleFlight.ExecCount())
	}

	runScenario(false)
	runScenario(true)
}

func TestGetAllKeysapcesGCStatesOnTooManyKeyspaces(t *testing.T) {
	re := require.New(t)

	const totalKeyspaces = keyspace.IteratorLoadingBatchSize * 3

	opt := newGCStateManagerForTestOptions{
		specifyInitialKeyspaces: make([]*keyspace.CreateKeyspaceByIDRequest, 0, totalKeyspaces),
	}
	opt.generateKeyspacesByCount(totalKeyspaces)

	_, _, gcStateManager, clean, cancel := newGCStateManagerForTest(t, opt)
	defer func() {
		cancel()
		clean()
	}()

	gcStates, err := gcStateManager.GetAllKeyspacesGCStates(context.Background(), false)
	re.Len(gcStates, totalKeyspaces+2) // Including the null keyspace, the default keyspace or the system keyspace.

	re.NoError(err)
	keyspaceIDs := make([]uint32, 0, len(gcStates))
	for keyspaceID, gcState := range gcStates {
		re.Equal(keyspaceID, gcState.KeyspaceID)
		keyspaceIDs = append(keyspaceIDs, keyspaceID)
	}
	slices.Sort(keyspaceIDs)

	expectedKeyspaceIDs := make([]uint32, 0, len(gcStates))
	if !kerneltype.IsNextGen() {
		expectedKeyspaceIDs = append(expectedKeyspaceIDs, constant.DefaultKeyspaceID)
	}
	for i := range totalKeyspaces {
		expectedKeyspaceIDs = append(expectedKeyspaceIDs, uint32(i+1))
	}
	if kerneltype.IsNextGen() {
		expectedKeyspaceIDs = append(expectedKeyspaceIDs, constant.SystemKeyspaceID)
	}
	expectedKeyspaceIDs = append(expectedKeyspaceIDs, constant.NullKeyspaceID)
	re.Equal(expectedKeyspaceIDs, keyspaceIDs)
}

func TestGetMaxTxnSafePointAmongAllKeyspacesOnTooManyKeyspaces(t *testing.T) {
	re := require.New(t)

	const totalKeyspaces = keyspace.IteratorLoadingBatchSize * 2

	opt := newGCStateManagerForTestOptions{
		specifyInitialKeyspaces: make([]*keyspace.CreateKeyspaceByIDRequest, 0, totalKeyspaces),
	}
	opt.generateKeyspacesByCount(totalKeyspaces)

	_, _, gcStateManager, clean, cancel := newGCStateManagerForTest(t, opt)
	defer func() {
		cancel()
		clean()
	}()

	now := time.Now()
	// Test around the boundary of two loading batches, so that it's likely to detect incorrectness when loading
	// multiple batches.
	for i := keyspace.IteratorLoadingBatchSize - 5; i <= keyspace.IteratorLoadingBatchSize+5; i++ {
		keyspaceID := uint32(i)
		newTxnSafePoint := uint64(i)
		res, err := gcStateManager.AdvanceTxnSafePoint(keyspaceID, newTxnSafePoint, now)
		re.NoError(err)
		re.Equal(newTxnSafePoint, res.NewTxnSafePoint)

		var maxTxnSafePoint uint64
		var keyspaceIDWithMaxTxnSafePoint uint32
		var keyspaceNameWithMaxTxnSafePoint string
		err = gcStateManager.gcMetaStorage.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
			var err1 error
			maxTxnSafePoint, keyspaceNameWithMaxTxnSafePoint, keyspaceIDWithMaxTxnSafePoint, err1 = gcStateManager.getMaxTxnSafePointAmongAllKeyspaces(wb)
			return err1
		})
		re.NoError(err)
		re.Equal(newTxnSafePoint, maxTxnSafePoint)
		re.Equal(keyspaceID, keyspaceIDWithMaxTxnSafePoint)
		re.Equal(fmt.Sprintf("ks%d", keyspaceID), keyspaceNameWithMaxTxnSafePoint)
	}
}

func benchmarkGetAllKeyspacesGCStatesImpl(b *testing.B, excludeGCBarriers bool, keyspacesCount int, parallelism int) {
	re := require.New(b)
	fname := testutil.InitTempFileLogger(b, "info")

	opt := newGCStateManagerForTestOptions{
		specifyInitialKeyspaces: make([]*keyspace.CreateKeyspaceByIDRequest, 0, keyspacesCount),
		serverNodes:             1,
		etcdServerCfgModifier: func(cfg *embed.Config) {
			cfg.LogOutputs = []string{fname}
			cfg.LogLevel = "error"
		},
		etcdClientCfgModifier: func(cfg *clientv3.Config) {
			cfg.LogConfig.Level.SetLevel(zapcore.ErrorLevel)
		},
	}
	createTime := time.Now().Unix()
	for i := range keyspacesCount {
		id := new(uint32)
		*id = uint32(i + 1)
		opt.specifyInitialKeyspaces = append(opt.specifyInitialKeyspaces, &keyspace.CreateKeyspaceByIDRequest{
			ID:         id,
			Name:       fmt.Sprintf("ks%d", *id),
			Config:     map[string]string{keyspace.GCManagementType: keyspace.KeyspaceLevelGC},
			CreateTime: createTime,
		})
	}

	_, _, gcStateManager, clean, cancel := newGCStateManagerForTest(b, opt)
	defer func() {
		b.StopTimer()
		cancel()
		clean()
	}()

	b.ResetTimer()
	if parallelism == 0 {
		for range b.N {
			_, err := gcStateManager.GetAllKeyspacesGCStates(context.Background(), excludeGCBarriers)
			re.NoError(err)
		}
	} else {
		b.SetParallelism(parallelism)
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_, err := gcStateManager.GetAllKeyspacesGCStates(context.Background(), excludeGCBarriers)
				re.NoError(err)
			}
		})
	}
	b.StopTimer()
	execCount := gcStateManager.allKeyspacesGCStatesSingleFlight.ExecCount()
	if excludeGCBarriers {
		execCount = gcStateManager.allKeyspacesGCStatesExcludeGCBarriersSingleFlight.ExecCount()
	}
	b.ReportMetric(float64(execCount), "exec/op")
	b.ReportMetric(1-float64(execCount)/float64(b.N), "reusing_rate")
}

func BenchmarkGetAllKeyspacesGCStates_KS1_SingleThread(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, false, 1, 0)
}

func BenchmarkGetAllKeyspacesGCStates_KS1_P1(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, false, 1, 1)
}

func BenchmarkGetAllKeyspacesGCStates_KS1_P8(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, false, 1, 8)
}

func BenchmarkGetAllKeyspacesGCStates_KS1_P128(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, false, 1, 128)
}

func BenchmarkGetAllKeyspacesGCStates_KS100_SingleThread(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, false, 100, 0)
}

func BenchmarkGetAllKeyspacesGCStates_KS100_P1(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, false, 100, 1)
}

func BenchmarkGetAllKeyspacesGCStates_KS100_P8(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, false, 100, 8)
}

func BenchmarkGetAllKeyspacesGCStates_KS100_P128(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, false, 100, 128)
}

func BenchmarkGetAllKeyspacesGCStates_ExcludeGCBarriers_KS1_SingleThread(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, true, 1, 0)
}

func BenchmarkGetAllKeyspacesGCStates_ExcludeGCBarriers_KS1_P1(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, true, 1, 1)
}

func BenchmarkGetAllKeyspacesGCStates_ExcludeGCBarriers_KS1_P8(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, true, 1, 8)
}

func BenchmarkGetAllKeyspacesGCStates_ExcludeGCBarriers_KS1_P128(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, true, 1, 128)
}

func BenchmarkGetAllKeyspacesGCStates_ExcludeGCBarriers_KS100_SingleThread(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, true, 100, 0)
}

func BenchmarkGetAllKeyspacesGCStates_ExcludeGCBarriers_KS100_P1(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, true, 100, 1)
}

func BenchmarkGetAllKeyspacesGCStates_ExcludeGCBarriers_KS100_P8(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, true, 100, 8)
}

func BenchmarkGetAllKeyspacesGCStates_ExcludeGCBarriers_KS100_P128(b *testing.B) {
	benchmarkGetAllKeyspacesGCStatesImpl(b, true, 100, 128)
}

func benchmarkGetGCStateImpl(b *testing.B, excludeGCBarriers bool, keyspacesCount int, parallelism int, concurrentWriteThreads int) {
	re := require.New(b)

	fname := testutil.InitTempFileLogger(b, "info")

	opt := newGCStateManagerForTestOptions{
		specifyInitialKeyspaces: make([]*keyspace.CreateKeyspaceByIDRequest, 0, keyspacesCount),
		serverNodes:             1,
		etcdServerCfgModifier: func(cfg *embed.Config) {
			cfg.LogOutputs = []string{fname}
			cfg.LogLevel = "error"
		},
		etcdClientCfgModifier: func(cfg *clientv3.Config) {
			cfg.LogConfig.Level.SetLevel(zapcore.ErrorLevel)
		},
	}
	createTime := time.Now().Unix()
	for i := range keyspacesCount {
		id := new(uint32)
		*id = uint32(i + 1)
		opt.specifyInitialKeyspaces = append(opt.specifyInitialKeyspaces, &keyspace.CreateKeyspaceByIDRequest{
			ID:         id,
			Name:       fmt.Sprintf("ks%d", *id),
			Config:     map[string]string{keyspace.GCManagementType: keyspace.KeyspaceLevelGC},
			CreateTime: createTime,
		})
	}

	_, _, gcStateManager, clean, cancel := newGCStateManagerForTest(b, opt)
	defer func() {
		b.StopTimer()
		cancel()
		clean()
	}()

	stopWriteCh := make(chan struct{}, 1)
	var txnSafePointAlloc atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(concurrentWriteThreads)
	for range concurrentWriteThreads {
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopWriteCh:
					return
				default:
				}
				nextTxnSafePoint := txnSafePointAlloc.Add(1)
				keyspaceID := rand.Uint32N(uint32(keyspacesCount)) + 1
				_, err := gcStateManager.AdvanceTxnSafePoint(keyspaceID, nextTxnSafePoint, time.Now())
				if err != nil {
					if errors.ErrorEqual(err, errs.ErrDecreasingTxnSafePoint) || errors.ErrorEqual(err, errs.ErrEtcdTxnConflict) {
						continue
					}
					b.Error(err)
					return
				}
			}
		}()
	}
	defer func() {
		close(stopWriteCh)
		wg.Wait()
	}()

	b.ResetTimer()
	if parallelism == 0 {
		for range b.N {
			keyspaceID := rand.Uint32N(uint32(keyspacesCount)) + 1
			_, err := gcStateManager.GetGCState(keyspaceID, excludeGCBarriers)
			re.NoError(err)
		}
	} else {
		b.SetParallelism(parallelism)
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				keyspaceID := rand.Uint32N(uint32(keyspacesCount)) + 1
				_, err := gcStateManager.GetGCState(keyspaceID, excludeGCBarriers)
				re.NoError(err)
			}
		})
	}
	b.StopTimer()
}

func BenchmarkGetGCState_ExcludeGCBarriers_KS1_SingleThread(b *testing.B) {
	benchmarkGetGCStateImpl(b, true, 1, 0, 0)
}

func BenchmarkGetGCState_KS1_SingleThread(b *testing.B) {
	benchmarkGetGCStateImpl(b, false, 1, 0, 0)
}

func BenchmarkGetGCState_ExcludeGCBarriers_KS1_W10_SingleThread(b *testing.B) {
	benchmarkGetGCStateImpl(b, true, 1, 0, 10)
}

func BenchmarkGetGCState_KS1_W10_SingleThread(b *testing.B) {
	benchmarkGetGCStateImpl(b, false, 1, 0, 10)
}

func BenchmarkGetGCState_ExcludeGCBarriers_KS1_P64(b *testing.B) {
	benchmarkGetGCStateImpl(b, true, 1, 64, 0)
}

func BenchmarkGetGCState_KS1_P64(b *testing.B) {
	benchmarkGetGCStateImpl(b, false, 1, 64, 0)
}

func BenchmarkGetGCState_ExcludeGCBarriers_KS1_P64_W10(b *testing.B) {
	benchmarkGetGCStateImpl(b, true, 1, 64, 10)
}

func BenchmarkGetGCState_KS1_P64_W10(b *testing.B) {
	benchmarkGetGCStateImpl(b, false, 1, 64, 10)
}

func BenchmarkGetGCState_ExcludeGCBarriers_KS128_SingleThread(b *testing.B) {
	benchmarkGetGCStateImpl(b, true, 128, 0, 0)
}

func BenchmarkGetGCState_KS128_SingleThread(b *testing.B) {
	benchmarkGetGCStateImpl(b, false, 128, 0, 0)
}

func BenchmarkGetGCState_ExcludeGCBarriers_KS128_W10_SingleThread(b *testing.B) {
	benchmarkGetGCStateImpl(b, true, 128, 0, 10)
}

func BenchmarkGetGCState_KS128_W10_SingleThread(b *testing.B) {
	benchmarkGetGCStateImpl(b, false, 128, 0, 10)
}

func BenchmarkGetGCState_ExcludeGCBarriers_KS128_P64(b *testing.B) {
	benchmarkGetGCStateImpl(b, true, 128, 64, 0)
}

func BenchmarkGetGCState_KS128_P64(b *testing.B) {
	benchmarkGetGCStateImpl(b, false, 128, 64, 0)
}

func BenchmarkGetGCState_ExcludeGCBarriers_KS128_P64_W10(b *testing.B) {
	benchmarkGetGCStateImpl(b, true, 128, 64, 10)
}

func BenchmarkGetGCState_KS128_P64_W10(b *testing.B) {
	benchmarkGetGCStateImpl(b, false, 128, 64, 10)
}

func TestLegacyGCModeWarmupAndIndexedWatch(t *testing.T) {
	id := uint32(42)
	_, _, m, clean, cancel := newGCStateManagerForTest(t, newGCStateManagerForTestOptions{
		specifyInitialKeyspaces: []*keyspace.CreateKeyspaceByIDRequest{{ID: &id, Name: "legacy", Config: map[string]string{"safe_point_version": "v2"}}},
		useEnabledKeyspaceIndex: true,
		beforeLeader: func(client *clientv3.Client) {
			provider := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil).GetGCStateProvider()
			require.NoError(t, provider.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
				if err := wb.SetTxnSafePoint(42, 20); err != nil {
					return err
				}
				return wb.SetGCSafePoint(42, 15)
			}))
		},
	})
	defer clean()
	defer cancel()
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	select {
	case <-m.generation.warmup.done:
	case <-ctx.Done():
		t.Fatal("legacy GC warmup timed out")
	}
	cached, ok := m.gcStateCache.load(42)
	require.True(t, ok, "warmup must recognize the legacy independent scope")
	require.Equal(t, uint64(20), cached.TxnSafePoint)
	require.Equal(t, uint64(15), cached.GCSafePoint)
	watcher, err := m.WatchGCStates(ctx, false)
	require.NoError(t, err)
	defer watcher.Close()
	found := false
	for !found {
		changes, err := watcher.RecvBatch(16)
		require.NoError(t, err)
		for _, change := range changes {
			state := mustUpsert(t, change)
			if state.KeyspaceID == 42 {
				require.True(t, state.IsKeyspaceLevel)
				require.Equal(t, uint64(20), state.TxnSafePoint)
				require.Equal(t, uint64(15), state.GCSafePoint)
				found = true
			}
		}
	}
}
