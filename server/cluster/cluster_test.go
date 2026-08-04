// Copyright 2016 TiKV Project Authors.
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

package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/docker/go-units"
	"github.com/prometheus/client_golang/prometheus"
	prometheus_testutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sasha-s/go-deadlock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/eraftpb"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/cluster"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/id"
	"github.com/tikv/pd/pkg/keyspace"
	keyspaceconstant "github.com/tikv/pd/pkg/keyspace/constant"
	mcsconstant "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/mock/mockhbstream"
	"github.com/tikv/pd/pkg/mock/mockid"
	"github.com/tikv/pd/pkg/progress"
	"github.com/tikv/pd/pkg/ratelimit"
	"github.com/tikv/pd/pkg/schedule"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/checker"
	sc "github.com/tikv/pd/pkg/schedule/config"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/filter"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/statistics"
	"github.com/tikv/pd/pkg/statistics/utils"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/operatorutil"
	"github.com/tikv/pd/pkg/utils/syncutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/pkg/versioninfo"
	"github.com/tikv/pd/server/config"
)

func TestMain(m *testing.M) {
	// Pooled timers cannot cross synctest bubble boundaries.
	deadlock.Opts.TimerPool = deadlock.TimerPoolDisabled
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

func TestRunKeyspaceAssignmentPatrol(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		store := storage.NewStorageWithMemoryBackend()
		groups := keyspace.NewKeyspaceGroupManager(ctx, store, nil)
		re.NoError(groups.Bootstrap(ctx))
		manager := keyspace.NewKeyspaceManager(ctx, store, nil, nil, nil, groups, nil)
		const source, orphan = uint32(1), uint32(111)
		re.NoError(groups.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{{ID: source}}))
		re.NoError(store.RunInTxn(ctx, func(txn kv.Txn) error {
			return store.SaveKeyspaceMeta(txn, &keyspacepb.KeyspaceMeta{
				Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: orphan}, Name: "orphan", State: keyspacepb.KeyspaceState_ENABLED,
			})
		}))
		const target = keyspaceconstant.DefaultKeyspaceGroupID
		re.NoError(groups.MergeKeyspaceGroups(target, []uint32{source}))
		c := &RaftCluster{ctx: ctx}
		c.wg.Add(1)
		go c.runKeyspaceAssignmentPatrol(manager)
		synctest.Wait()
		re.NoError(groups.FinishMergeKeyspaceByID(target))
		c.wg.Wait()
		groupID, err := groups.GetGroupByKeyspaceID(orphan)
		re.NoError(err)
		re.Equal(target, groupID)
	})
}

func TestStoreHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		_, opt, err := newTestScheduleConfig()
		opt.GetScheduleConfig().StoreLimitVersion = "v2"
		re.NoError(err)
		cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())

		n, np := uint64(3), uint64(3)
		stores := newTestStores(n, "2.0.0")
		storeMetasAfterHeartbeat := make([]*metapb.Store, 0, n)
		regions := newTestRegions(n, n, np)

		for _, region := range regions {
			re.NoError(cluster.putRegion(region))
		}
		re.Equal(int(n), cluster.GetTotalRegionCount())

		for i, store := range stores {
			req := &pdpb.StoreHeartbeatRequest{}
			resp := &pdpb.StoreHeartbeatResponse{}
			req.Stats = &pdpb.StoreStats{
				StoreId:     store.GetID(),
				Capacity:    100,
				Available:   50,
				RegionCount: 1,
			}
			re.Error(cluster.HandleStoreHeartbeat(req, resp))

			re.NoError(cluster.setStore(store))
			re.Equal(i+1, cluster.GetStoreCount())

			re.Equal(int64(0), store.GetLastHeartbeatTS().UnixNano())

			re.NoError(cluster.HandleStoreHeartbeat(req, resp))

			s := cluster.GetStore(store.GetID())
			re.NotEqual(int64(0), s.GetLastHeartbeatTS().UnixNano())
			re.Equal(req.GetStats(), s.GetStoreStats())
			re.Equal("v2", cluster.GetStore(1).GetStoreLimit().Version())
			re.Equal(s.GetMeta().GetNodeState(), resp.GetState())

			storeMetasAfterHeartbeat = append(storeMetasAfterHeartbeat, s.GetMeta())
		}

		re.Equal(int(n), cluster.GetStoreCount())

		for i, store := range stores {
			tmp := &metapb.Store{}
			ok, err := cluster.storage.LoadStoreMeta(store.GetID(), tmp)
			re.True(ok)
			re.NoError(err)
			re.Equal(storeMetasAfterHeartbeat[i], tmp)
		}
		hotReq := &pdpb.StoreHeartbeatRequest{}
		hotResp := &pdpb.StoreHeartbeatResponse{}
		hotReq.Stats = &pdpb.StoreStats{
			StoreId:     1,
			RegionCount: 1,
			Interval: &pdpb.TimeInterval{
				StartTimestamp: 0,
				EndTimestamp:   10,
			},
			PeerStats: []*pdpb.PeerStat{
				{
					RegionId:  1,
					ReadKeys:  9999999,
					ReadBytes: 9999998,
					QueryStats: &pdpb.QueryStats{
						Get: 9999997,
					},
				},
			},
		}
		hotHeartBeat := hotReq.GetStats()
		coldReq := &pdpb.StoreHeartbeatRequest{}
		coldResp := &pdpb.StoreHeartbeatResponse{}
		coldReq.Stats = &pdpb.StoreStats{
			StoreId:     1,
			RegionCount: 1,
			Interval: &pdpb.TimeInterval{
				StartTimestamp: 0,
				EndTimestamp:   10,
			},
			PeerStats: []*pdpb.PeerStat{},
		}
		scheCfg := cluster.opt.GetScheduleConfig().Clone()
		scheCfg.StoreLimitVersion = "v1"
		cluster.opt.SetScheduleConfig(scheCfg)
		re.NoError(cluster.HandleStoreHeartbeat(hotReq, hotResp))
		re.NoError(cluster.HandleStoreHeartbeat(hotReq, hotResp))
		re.NoError(cluster.HandleStoreHeartbeat(hotReq, hotResp))
		re.Equal("v1", cluster.GetStore(1).GetStoreLimit().Version())
		synctest.Sleep(20 * time.Millisecond)
		storeStats := cluster.hotStat.GetHotPeerStats(utils.Read, 3)
		re.Len(storeStats[1], 1)
		re.Equal(uint64(1), storeStats[1][0].RegionID)
		interval := float64(hotHeartBeat.Interval.EndTimestamp - hotHeartBeat.Interval.StartTimestamp)
		re.Len(storeStats[1][0].Loads, utils.DimLen)
		re.Equal(float64(hotHeartBeat.PeerStats[0].ReadBytes)/interval, storeStats[1][0].Loads[utils.ByteDim])
		re.Equal(float64(hotHeartBeat.PeerStats[0].ReadKeys)/interval, storeStats[1][0].Loads[utils.KeyDim])
		re.Equal(float64(hotHeartBeat.PeerStats[0].QueryStats.Get)/interval, storeStats[1][0].Loads[utils.QueryDim])
		// After cold heartbeat, we won't find region 1 peer in HotPeerStats
		re.NoError(cluster.HandleStoreHeartbeat(coldReq, coldResp))
		synctest.Sleep(20 * time.Millisecond)
		storeStats = cluster.hotStat.GetHotPeerStats(utils.Read, 1)
		re.Empty(storeStats[1])
		// After hot heartbeat, we can find region 1 peer again
		re.NoError(cluster.HandleStoreHeartbeat(hotReq, hotResp))
		synctest.Sleep(20 * time.Millisecond)
		storeStats = cluster.hotStat.GetHotPeerStats(utils.Read, 3)
		re.Len(storeStats[1], 1)
		re.Equal(uint64(1), storeStats[1][0].RegionID)
		//  after several cold heartbeats, and one hot heartbeat, we also can't find region 1 peer
		re.NoError(cluster.HandleStoreHeartbeat(coldReq, coldResp))
		re.NoError(cluster.HandleStoreHeartbeat(coldReq, coldResp))
		re.NoError(cluster.HandleStoreHeartbeat(coldReq, coldResp))
		synctest.Sleep(20 * time.Millisecond)
		storeStats = cluster.hotStat.GetHotPeerStats(utils.Read, 0)
		re.Empty(storeStats[1])
		re.NoError(cluster.HandleStoreHeartbeat(hotReq, hotResp))
		synctest.Sleep(20 * time.Millisecond)
		storeStats = cluster.hotStat.GetHotPeerStats(utils.Read, 1)
		re.Empty(storeStats[1])
		storeStats = cluster.hotStat.GetHotPeerStats(utils.Read, 3)
		re.Empty(storeStats[1])
		// after 2 hot heartbeats, wo can find region 1 peer again
		re.NoError(cluster.HandleStoreHeartbeat(hotReq, hotResp))
		re.NoError(cluster.HandleStoreHeartbeat(hotReq, hotResp))
		synctest.Sleep(20 * time.Millisecond)
		storeStats = cluster.hotStat.GetHotPeerStats(utils.Read, 3)
		re.Len(storeStats[1], 1)
		re.Equal(uint64(1), storeStats[1][0].RegionID)
	})
}

func TestStoreHeartbeatPreserveConcurrentTxnProtocolVersionRange(t *testing.T) {
	for _, versionRange := range []struct {
		name  string
		value *metapb.TxnProtocolVersionRange
	}{
		{name: "lower", value: &metapb.TxnProtocolVersionRange{Max: 1}},
		{name: "clear"},
		{name: "empty", value: &metapb.TxnProtocolVersionRange{}},
	} {
		t.Run(versionRange.name, func(t *testing.T) {
			re := require.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
			defer clean()
			_, opt, err := newTestScheduleConfig()
			re.NoError(err)
			cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithEtcdBackend(client))
			stores := newTestStores(2, "2.0.0")
			meta := stores[0].GetMeta()
			meta.TxnProtocolVersionRange = &metapb.TxnProtocolVersionRange{Max: 2}
			re.NoError(cluster.PutMetaStore(meta))
			stores[1].GetMeta().NodeState = metapb.NodeState_Preparing
			re.NoError(cluster.PutMetaStore(stores[1].GetMeta()))

			// Stop the heartbeat after its transaction reads the persisted record.
			// Registration, resolved-TS reports and the entire store scan must
			// complete while persistence is still blocked.
			reached := make(chan struct{})
			resume := make(chan struct{})
			resumeHeartbeat := sync.OnceFunc(func() { close(resume) })
			const name = "github.com/tikv/pd/server/cluster/beforePersistStoreHeartbeat"
			re.NoError(failpoint.EnableCall(name, func() {
				close(reached)
				select {
				case <-resume:
				case <-ctx.Done():
				}
			}))
			t.Cleanup(func() { re.NoError(failpoint.Disable(name)) })

			wg := &sync.WaitGroup{}
			defer wg.Wait()
			defer resumeHeartbeat()
			wait := func(done <-chan error) {
				t.Helper()
				select {
				case err := <-done:
					re.NoError(err)
				case <-ctx.Done():
					t.Fatal("store operation blocked on heartbeat persistence")
				}
				re.NoError(ctx.Err())
			}
			heartbeat := func() error {
				return cluster.HandleStoreHeartbeat(&pdpb.StoreHeartbeatRequest{
					Stats: &pdpb.StoreStats{StoreId: 1, Capacity: 100, Available: 50},
				}, &pdpb.StoreHeartbeatResponse{})
			}
			heartbeatDone := make(chan error, 1)
			wg.Go(func() { heartbeatDone <- heartbeat() })
			select {
			case <-reached:
			case <-ctx.Done():
				t.Fatal("heartbeat did not reach persistence")
			}

			progressDone := make(chan error, 1)
			wg.Go(func() {
				if err := cluster.SetMinResolvedTS(1, 123); err != nil {
					progressDone <- err
					return
				}
				cluster.checkStores()
				registration := typeutil.DeepClone(meta, core.StoreFactory)
				registration.TxnProtocolVersionRange = versionRange.value
				progressDone <- cluster.PutMetaStore(registration)
			})
			wait(progressDone)
			re.Equal(uint64(123), cluster.GetStore(1).GetMinResolvedTS())
			re.True(cluster.GetStore(2).IsServing())

			resumeHeartbeat()
			wait(heartbeatDone)

			persisted := &metapb.Store{}
			ok, err := cluster.storage.LoadStoreMeta(1, persisted)
			re.NoError(err)
			re.True(ok)
			for _, store := range []*metapb.Store{cluster.GetStore(1).GetMeta(), persisted} {
				re.Equal(versionRange.value, store.GetTxnProtocolVersionRange())
				re.Positive(store.GetLastHeartbeat())
			}
		})
	}
}

func TestStoreHeartbeatPersistenceProgress(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(t.Context(), mockid.NewIDAllocator(), opt, storage.NewStorageWithEtcdBackend(client))
	re.NoError(cluster.PutMetaStore(newTestStores(1, "2.0.0")[0].GetMeta()))

	var firstHeartbeat, newerHeartbeat time.Time
	const name = "github.com/tikv/pd/server/cluster/beforePersistStoreHeartbeat"
	re.NoError(failpoint.EnableCall(name, sync.OnceFunc(func() {
		// Simulate a newer heartbeat reaching the cache before the first
		// heartbeat's transaction commits, without changing the stored record.
		cluster.storeStateLock.Lock(1)
		defer cluster.storeStateLock.Unlock(1)
		store := cluster.GetStore(1)
		firstHeartbeat = store.GetLastHeartbeatTS()
		newerHeartbeat = firstHeartbeat.Add(time.Second)
		cluster.PutStore(store, core.SetLastHeartbeatTS(newerHeartbeat))
	})))
	t.Cleanup(func() { re.NoError(failpoint.Disable(name)) })
	re.NoError(cluster.HandleStoreHeartbeat(&pdpb.StoreHeartbeatRequest{
		Stats: &pdpb.StoreStats{StoreId: 1, Capacity: 100, Available: 50},
	}, &pdpb.StoreHeartbeatResponse{}))

	persisted := &metapb.Store{}
	ok, err := cluster.storage.LoadStoreMeta(1, persisted)
	re.NoError(err)
	re.True(ok)
	re.Equal(firstHeartbeat.UnixNano(), persisted.GetLastHeartbeat())
	store := cluster.GetStore(1)
	re.Equal(newerHeartbeat, store.GetLastHeartbeatTS())
	re.False(store.NeedPersist(), "a successful commit must advance the persistence interval")
	// Only the first heartbeat was persisted, so the interval starts there.
	re.True(store.Clone(core.SetLastHeartbeatTS(firstHeartbeat.Add(5*time.Minute + time.Nanosecond))).NeedPersist())

	// A successful older attempt must not undo a newer attempt's progress.
	cluster.persistStoreHeartbeat(1, newerHeartbeat)
	cluster.persistStoreHeartbeat(1, firstHeartbeat)
	store = cluster.GetStore(1)
	re.False(store.Clone(core.SetLastHeartbeatTS(newerHeartbeat.Add(5 * time.Minute))).NeedPersist())
	re.True(store.Clone(core.SetLastHeartbeatTS(newerHeartbeat.Add(5*time.Minute + time.Nanosecond))).NeedPersist())
}

func TestStoreHeartbeatDoesNotRestoreDeletedStore(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(t.Context(), mockid.NewIDAllocator(), opt, storage.NewStorageWithEtcdBackend(client))
	re.NoError(cluster.PutMetaStore(newTestStores(1, "2.0.0")[0].GetMeta()))
	const name = "github.com/tikv/pd/server/cluster/beforePersistStoreHeartbeat"
	re.NoError(failpoint.EnableCall(name, func() {
		re.NoError(cluster.RemoveStore(1, true))
		re.NoError(cluster.BuryStore(1, false))
		re.NoError(cluster.RemoveTombStoneRecords())
	}))
	t.Cleanup(func() { re.NoError(failpoint.Disable(name)) })
	re.NoError(cluster.HandleStoreHeartbeat(&pdpb.StoreHeartbeatRequest{
		Stats: &pdpb.StoreStats{StoreId: 1, Capacity: 100, Available: 50},
	}, &pdpb.StoreHeartbeatResponse{}))
	re.Nil(cluster.GetStore(1))
	ok, err := cluster.storage.LoadStoreMeta(1, &metapb.Store{})
	re.NoError(err)
	re.False(ok)
}

func TestStoreMutationsRejectTombstoneStore(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	rc := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	store := newTestStores(1, "2.0.0")[0].Clone(core.SetStoreState(metapb.StoreState_Tombstone))
	rc.PutStore(store)

	// Unlike the mutation methods below, a heartbeat isn't a request a caller
	// can retry or react to an error from -- TiKV just keeps sending them.
	// Matching master's long-standing contract, it's treated as routine and
	// silently no-op'd rather than rejected (see TestFilterUnhealthyStore).
	request := &pdpb.StoreHeartbeatRequest{
		Stats: &pdpb.StoreStats{StoreId: store.GetID()},
	}
	re.NoError(rc.HandleStoreHeartbeat(request, &pdpb.StoreHeartbeatResponse{}))
	re.Error(rc.SetMinResolvedTS(store.GetID(), 1))
}

func TestFilterUnhealthyStore(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())

	stores := newTestStores(3, "2.0.0")
	req := &pdpb.StoreHeartbeatRequest{}
	resp := &pdpb.StoreHeartbeatResponse{}
	for _, store := range stores {
		req.Stats = &pdpb.StoreStats{
			StoreId:     store.GetID(),
			Capacity:    100,
			Available:   50,
			RegionCount: 1,
		}
		re.NoError(cluster.setStore(store))
		re.NoError(cluster.HandleStoreHeartbeat(req, resp))
		re.NotNil(cluster.hotStat.GetRollingStoreStats(store.GetID()))
	}

	for _, store := range stores {
		req.Stats = &pdpb.StoreStats{
			StoreId:     store.GetID(),
			Capacity:    100,
			Available:   50,
			RegionCount: 1,
		}
		newStore := store.Clone(core.SetStoreState(metapb.StoreState_Tombstone))
		re.NoError(cluster.setStore(newStore))
		re.NoError(cluster.HandleStoreHeartbeat(req, resp))
		re.Nil(cluster.hotStat.GetRollingStoreStats(store.GetID()))
	}
}

func TestSetOfflineStore(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
	cluster.ruleManager = placement.NewRuleManager(ctx, storage.NewStorageWithMemoryBackend(), cluster, cluster.GetOpts())
	if opt.IsPlacementRulesEnabled() {
		err := cluster.ruleManager.Initialize(opt.GetMaxReplicas(), opt.GetLocationLabels(), opt.GetIsolationLevel(), false)
		if err != nil {
			panic(err)
		}
	}

	// Put 6 stores.
	for _, store := range newTestStores(6, "2.0.0") {
		re.NoError(cluster.PutMetaStore(store.GetMeta()))
	}

	// store 1: up -> offline
	re.NoError(cluster.RemoveStore(1, false))
	store := cluster.GetStore(1)
	re.True(store.IsRemoving())
	re.False(store.IsPhysicallyDestroyed())

	// store 1: set physically to true success
	re.NoError(cluster.RemoveStore(1, true))
	store = cluster.GetStore(1)
	re.True(store.IsRemoving())
	re.True(store.IsPhysicallyDestroyed())

	// store 2:up -> offline & physically destroyed
	re.NoError(cluster.RemoveStore(2, true))
	// store 2: set physically destroyed to false failed
	re.Error(cluster.RemoveStore(2, false))
	re.NoError(cluster.RemoveStore(2, true))

	// store 3: up to offline
	re.NoError(cluster.RemoveStore(3, false))
	re.NoError(cluster.RemoveStore(3, false))

	cluster.checkStores()
	// store 1,2,3 should be to tombstone
	for storeID := uint64(1); storeID <= 3; storeID++ {
		re.True(cluster.GetStore(storeID).IsRemoved())
	}
	// test bury store
	for storeID := range uint64(5) {
		store := cluster.GetStore(storeID)
		if store == nil || store.IsUp() {
			re.Error(cluster.BuryStore(storeID, false))
		} else {
			re.NoError(cluster.BuryStore(storeID, false))
		}
	}
	// test clean up tombstone store
	toCleanStore := cluster.GetStore(1).Clone().GetMeta()
	toCleanStore.LastHeartbeat = time.Now().Add(-40 * 24 * time.Hour).UnixNano()
	err = cluster.PutMetaStore(toCleanStore)
	re.NoError(err)
	cluster.checkStores()
	re.Nil(cluster.GetStore(1))
}

func TestRemovingStoreWithZeroRegionSize(t *testing.T) {
	for _, tc := range []struct {
		name        string
		source      core.RegionSource
		leaderStore uint64
		role        metapb.PeerRole
	}{
		{name: "storage", source: core.Storage},
		{name: "synced leader", source: core.Sync, leaderStore: 1},
		{name: "synced follower", source: core.Sync, leaderStore: 2},
		{name: "synced learner", source: core.Sync, leaderStore: 2, role: metapb.PeerRole_Learner},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			_, opt, err := newTestScheduleConfig()
			re.NoError(err)
			cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
			cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
			for _, store := range newTestStores(4, "5.0.0") {
				re.NoError(cluster.PutMetaStore(store.GetMeta()))
			}
			meta := &metapb.Region{
				Id:          1,
				RegionEpoch: &metapb.RegionEpoch{Version: 1, ConfVer: 1},
				Peers: []*metapb.Peer{
					{Id: 1, StoreId: 1, Role: tc.role},
					{Id: 2, StoreId: 2},
					{Id: 3, StoreId: 3},
				},
			}
			if tc.source == core.Storage {
				re.NoError(cluster.storage.SaveRegion(meta))
				re.NoError(cluster.storage.LoadRegions(ctx, cluster.CheckAndPutRegion))
			} else {
				cluster.PutRegion(core.NewRegionInfo(meta, meta.Peers[tc.leaderStore-1], core.SetSource(tc.source)))
			}
			re.NoError(cluster.RemoveStore(1, false))

			// The Region index is populated before the asynchronous store statistics refresh.
			re.Equal(1, cluster.GetStoreRegionCount(1))
			re.Zero(cluster.GetStore(1).GetRegionCount())
			cluster.checkStores()
			re.True(cluster.GetStore(1).IsRemoving())

			cluster.UpdateAllStoreStatus()
			re.Equal(1, cluster.GetStore(1).GetRegionCount())
			re.Zero(cluster.GetStore(1).GetRegionSize())
			cluster.checkStores()
			re.True(cluster.GetStore(1).IsRemoving())

			// Preparation can finish while synced Regions still have no size statistics.
			cluster.SetPrepared()
			cluster.checkStores()
			re.True(cluster.GetStore(1).IsRemoving())

			region := cluster.GetRegion(1).Clone(core.WithRemoveStorePeer(1), core.WithLeader(meta.Peers[1]), core.WithIncConfVer())
			cluster.PutRegion(region)
			re.Zero(cluster.GetStoreRegionCount(1))
			re.Equal(1, cluster.GetStore(1).GetRegionCount())
			cluster.checkStores()
			re.True(cluster.GetStore(1).IsRemoving())

			cluster.UpdateAllStoreStatus()
			cluster.checkStores()
			re.True(cluster.GetStore(1).IsRemoved())
			re.Zero(cluster.GetStore(1).GetRegionCount())
			re.Zero(cluster.GetStore(1).GetRegionSize())
		})
	}
}

func TestSetOfflineWithReplica(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)

	// Put 4 stores.
	for _, store := range newTestStores(4, "2.0.0") {
		re.NoError(cluster.PutMetaStore(store.GetMeta()))
	}

	re.NoError(cluster.RemoveStore(2, false))
	// should be failed since no enough store to accommodate the extra replica.
	err = cluster.RemoveStore(3, false)
	re.Contains(err.Error(), string(errs.ErrStoresNotEnough.RFCCode()))
	re.Error(cluster.RemoveStore(3, false))
	// should be success since physically-destroyed is true.
	re.NoError(cluster.RemoveStore(3, true))
}

func addEvictLeaderScheduler(cluster *RaftCluster, storeID uint64) (evictScheduler schedulers.Scheduler, err error) {
	args := []string{strconv.FormatUint(storeID, 10)}
	evictScheduler, err = schedulers.CreateScheduler(types.EvictLeaderScheduler, cluster.GetOperatorController(), cluster.storage, schedulers.ConfigSliceDecoder(types.EvictLeaderScheduler, args), cluster.GetCoordinator().GetSchedulersController().RemoveScheduler)
	if err != nil {
		return
	}
	if err = cluster.AddScheduler(evictScheduler, args...); err != nil {
		return
	} else if err = cluster.opt.Persist(cluster.GetStorage()); err != nil {
		return
	}
	return
}

func TestSetOfflineStoreWithEvictLeader(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	opt.SetMaxReplicas(1)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)

	// Put 3 stores.
	for _, store := range newTestStores(3, "2.0.0") {
		re.NoError(cluster.PutMetaStore(store.GetMeta()))
	}
	_, err = addEvictLeaderScheduler(cluster, 1)

	re.NoError(err)
	re.NoError(cluster.RemoveStore(2, false))

	// should be failed since there is only 1 store left and it is the evict-leader store.
	err = cluster.RemoveStore(3, false)
	re.Error(err)
	re.Contains(err.Error(), string(errs.ErrNoStoreForRegionLeader.RFCCode()))
	re.NoError(cluster.RemoveScheduler(types.EvictLeaderScheduler.String()))
	re.NoError(cluster.RemoveStore(3, false))
}

type evictLeaderWithBlockedLoop struct {
	schedulers.Scheduler
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *evictLeaderWithBlockedLoop) IsScheduleAllowed(sche.SchedulerCluster) bool {
	s.once.Do(func() { close(s.entered) })
	<-s.release
	return false
}

func (s *evictLeaderWithBlockedLoop) EvictStoreIDs() []uint64 {
	return s.Scheduler.(interface{ EvictStoreIDs() []uint64 }).EvictStoreIDs()
}

func TestOfflineStoreDuringEvictLeaderRemoval(t *testing.T) {
	newCluster := func(t *testing.T) (*RaftCluster, *schedulers.Controller) {
		t.Helper()
		ctx := t.Context()
		_, opt, err := newTestScheduleConfig()
		require.NoError(t, err)
		opt.SetMaxReplicas(1)
		cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
		cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
		controller := cluster.GetCoordinator().GetSchedulersController()
		t.Cleanup(func() {
			controller.Wait()
			controller.WaitForRemovals()
		})
		for _, store := range newTestStores(2, "2.0.0") {
			require.NoError(t, cluster.PutMetaStore(store.GetMeta()))
		}
		return cluster, controller
	}

	t.Run("running scheduler", func(t *testing.T) {
		re := require.New(t)
		cluster, controller := newCluster(t)
		args := []string{"1"}
		evict, err := schedulers.CreateScheduler(types.EvictLeaderScheduler, cluster.GetOperatorController(), cluster.storage,
			schedulers.ConfigSliceDecoder(types.EvictLeaderScheduler, args), controller.RemoveScheduler)
		re.NoError(err)
		scheduler := &evictLeaderWithBlockedLoop{Scheduler: evict, entered: make(chan struct{}), release: make(chan struct{})}
		release := sync.OnceFunc(func() { close(scheduler.release) })
		t.Cleanup(release)
		re.NoError(cluster.AddScheduler(scheduler, args...))
		name := scheduler.GetName()
		instance := controller.GetScheduler(name)
		re.NotNil(instance)
		select {
		case <-scheduler.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("scheduler loop did not start")
		}
		re.ErrorIs(cluster.RemoveStore(2, false), errs.ErrNoStoreForRegionLeader)

		removed := make(chan error, 1)
		go func() { removed <- cluster.RemoveScheduler(name) }()
		select {
		case <-instance.Ctx().Done():
		case <-time.After(5 * time.Second):
			t.Fatal("scheduler did not stop")
		}
		re.NotContains(controller.GetSchedulerHandlers(), name)
		re.False(cluster.GetStore(1).AllowLeaderTransferIn())
		re.ErrorIs(cluster.RemoveStore(2, false), errs.ErrNoStoreForRegionLeader)

		release()
		select {
		case err := <-removed:
			re.NoError(err)
		case <-time.After(5 * time.Second):
			t.Fatal("scheduler removal did not finish")
		}
		re.True(cluster.GetStore(1).AllowLeaderTransferIn())
		re.NoError(cluster.RemoveStore(2, false))
	})

	t.Run("handler only", func(t *testing.T) {
		re := require.New(t)
		cluster, controller := newCluster(t)
		args := []string{"1"}
		evict, err := schedulers.CreateScheduler(types.EvictLeaderScheduler, cluster.GetOperatorController(), cluster.storage,
			schedulers.ConfigSliceDecoder(types.EvictLeaderScheduler, args), controller.RemoveSchedulerHandler)
		re.NoError(err)
		re.NoError(cluster.AddSchedulerHandler(evict, args...))
		re.Nil(controller.GetScheduler(evict.GetName()))
		re.ErrorIs(cluster.RemoveStore(2, false), errs.ErrNoStoreForRegionLeader)
		re.NoError(cluster.RemoveSchedulerHandler(evict.GetName()))
		re.NoError(cluster.RemoveStore(2, false))
	})
}

func TestRemoveTiFlashStore(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)

	// Put 3 TiKV stores (minimum for max-replicas=3)
	for i := uint64(1); i <= 3; i++ {
		store := &metapb.Store{
			Id:            i,
			Address:       fmt.Sprintf("mock://tikv-%d:%d", i, i),
			StatusAddress: fmt.Sprintf("mock://tikv-%d:%d", i, i+1),
			State:         metapb.StoreState_Up,
			Version:       "5.0.0",
			DeployPath:    getTestDeployPath(i),
			NodeState:     metapb.NodeState_Serving,
		}
		re.NoError(cluster.PutMetaStore(store))
	}

	// Add 2 TiFlash write stores and 1 TiFlash compute store
	tiflashStores := []*metapb.Store{
		{
			Id:            100,
			Address:       "mock://tiflash-1:3930",
			StatusAddress: "mock://tiflash-1:20292",
			State:         metapb.StoreState_Up,
			Version:       "5.0.0",
			DeployPath:    "/tiflash",
			NodeState:     metapb.NodeState_Serving,
			Labels: []*metapb.StoreLabel{
				{Key: "engine", Value: "tiflash"},
			},
		},
		{
			Id:            101,
			Address:       "mock://tiflash-2:3930",
			StatusAddress: "mock://tiflash-2:20292",
			State:         metapb.StoreState_Up,
			Version:       "5.0.0",
			DeployPath:    "/tiflash",
			NodeState:     metapb.NodeState_Serving,
			Labels: []*metapb.StoreLabel{
				{Key: "engine", Value: "tiflash"},
			},
		},
		{
			Id:            102,
			Address:       "mock://tiflash-compute-1:3930",
			StatusAddress: "mock://tiflash-compute-1:20292",
			State:         metapb.StoreState_Up,
			Version:       "5.0.0",
			DeployPath:    "/tiflash_compute",
			NodeState:     metapb.NodeState_Serving,
			Labels: []*metapb.StoreLabel{
				{Key: "engine", Value: "tiflash_compute"},
			},
		},
	}

	for _, store := range tiflashStores {
		re.NoError(cluster.PutMetaStore(store))
	}

	// Should be able to remove TiFlash write store 100 even with only 3 TiKV stores
	// (which equals max-replicas=3)
	err = cluster.RemoveStore(100, false)
	re.NoError(err, "should be able to remove TiFlash write store with 3 TiKV stores")

	store := cluster.GetStore(100)
	re.True(store.IsRemoving(), "TiFlash write store should be in removing state")

	// Should also be able to remove TiFlash compute store 102
	err = cluster.RemoveStore(102, false)
	re.NoError(err, "should be able to remove TiFlash compute store with 3 TiKV stores")

	store = cluster.GetStore(102)
	re.True(store.IsRemoving(), "TiFlash compute store should be in removing state")
}

func TestForceBuryStore(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	// Put 2 stores.
	stores := newTestStores(2, "5.3.0")
	stores[1] = stores[1].Clone(core.SetLastHeartbeatTS(time.Now()))
	for _, store := range stores {
		re.NoError(cluster.PutMetaStore(store.GetMeta()))
	}
	re.NoError(cluster.BuryStore(uint64(1), true))
	re.Error(cluster.BuryStore(uint64(2), true))
	re.True(errors.ErrorEqual(cluster.BuryStore(uint64(3), true), errs.ErrStoreNotFound.FastGenByArgs(uint64(3))))
}

func TestPutMetaStoreInvalidStore(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	for _, store := range []*metapb.Store{nil, {}} {
		re.ErrorContains(cluster.PutMetaStore(store), "invalid put store")
	}
	re.Zero(cluster.GetStoreCount())
}

func TestStoreLabelsPreserveConcurrentTxnProtocolVersionRange(t *testing.T) {
	for _, operation := range []struct {
		name   string
		update func(*RaftCluster) error
		labels []*metapb.StoreLabel
	}{
		{
			name: "merge",
			update: func(c *RaftCluster) error {
				return c.UpdateStoreLabels(1, []*metapb.StoreLabel{{Key: "zone", Value: "z2"}}, false)
			},
			labels: []*metapb.StoreLabel{{Key: "zone", Value: "z2"}, {Key: "host", Value: "h1"}},
		},
		{
			name: "replace",
			update: func(c *RaftCluster) error {
				return c.UpdateStoreLabels(1, []*metapb.StoreLabel{{Key: "zone", Value: "z2"}}, true)
			},
			labels: []*metapb.StoreLabel{{Key: "zone", Value: "z2"}},
		},
		{
			name: "delete",
			update: func(c *RaftCluster) error {
				return c.DeleteStoreLabel(1, "zone")
			},
			labels: []*metapb.StoreLabel{{Key: "host", Value: "h1"}},
		},
	} {
		for _, versionRange := range []struct {
			name  string
			value *metapb.TxnProtocolVersionRange
		}{
			{name: "lower", value: &metapb.TxnProtocolVersionRange{Max: 1}},
			{name: "clear"},
			{name: "empty", value: &metapb.TxnProtocolVersionRange{}},
		} {
			t.Run(operation.name+"/"+versionRange.name, func(t *testing.T) {
				re := require.New(t)
				ctx := t.Context()
				_, opt, err := newTestScheduleConfig()
				re.NoError(err)
				cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
				meta := newTestStores(1, "2.0.0")[0].GetMeta()
				meta.Labels = []*metapb.StoreLabel{{Key: "zone", Value: "z1"}, {Key: "host", Value: "h1"}}
				meta.TxnProtocolVersionRange = &metapb.TxnProtocolVersionRange{Max: 2}
				re.NoError(cluster.PutMetaStore(meta))

				// Complete a registration while the label operation is pending,
				// before it takes the store lock. The label snapshot must be read
				// under that lock so it includes the latest reported range.
				injected := false
				const name = "github.com/tikv/pd/server/cluster/beforeStoreLabelsUpdate"
				re.NoError(failpoint.EnableCall(name, func() {
					injected = true
					registration := typeutil.DeepClone(meta, core.StoreFactory)
					registration.TxnProtocolVersionRange = versionRange.value
					re.NoError(cluster.PutMetaStore(registration))
				}))
				t.Cleanup(func() { re.NoError(failpoint.Disable(name)) })
				re.NoError(operation.update(cluster))
				re.True(injected, "the test must exercise the registration interleaving")

				persisted := &metapb.Store{}
				ok, err := cluster.storage.LoadStoreMeta(1, persisted)
				re.NoError(err)
				re.True(ok)
				for _, store := range []*metapb.Store{cluster.GetStore(1).GetMeta(), persisted} {
					re.Equal(versionRange.value, store.GetTxnProtocolVersionRange())
					re.Equal(operation.labels, store.GetLabels())
				}
			})
		}
	}
}

func TestStoreLabelsSerializeRegistration(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	meta := newTestStores(1, "2.0.0")[0].GetMeta()
	meta.TxnProtocolVersionRange = &metapb.TxnProtocolVersionRange{Max: 2}
	re.NoError(cluster.PutMetaStore(meta))

	// Pause the label update after it has read the current range, but before
	// persistence. A registration must wait until both storage and cache have
	// been updated; otherwise the label update could persist the old range.
	reached := make(chan struct{})
	resume := make(chan struct{})
	var pauseOnce, resumeOnce sync.Once
	resumeLabelUpdate := func() { resumeOnce.Do(func() { close(resume) }) }
	const persistName = "github.com/tikv/pd/server/cluster/beforePersistStore"
	re.NoError(failpoint.EnableCall(persistName, func() {
		pause := false
		pauseOnce.Do(func() { pause = true })
		if pause {
			close(reached)
			select {
			case <-resume:
			case <-ctx.Done():
			}
		}
	}))
	t.Cleanup(func() { re.NoError(failpoint.Disable(persistName)) })

	wg := &sync.WaitGroup{}
	defer wg.Wait()
	defer resumeLabelUpdate()
	labelDone := make(chan error, 1)
	wg.Go(func() {
		labelDone <- cluster.UpdateStoreLabels(1, []*metapb.StoreLabel{{Key: "zone", Value: "z2"}}, false)
	})
	select {
	case <-reached:
	case <-ctx.Done():
		t.Fatal("label update did not reach persistence")
	}

	started := make(chan struct{})
	const putName = "github.com/tikv/pd/server/cluster/beforePutStore"
	re.NoError(failpoint.EnableCall(putName, func() { close(started) }))
	t.Cleanup(func() { re.NoError(failpoint.Disable(putName)) })
	registrationDone := make(chan error, 1)
	wg.Go(func() {
		registration := typeutil.DeepClone(meta, core.StoreFactory)
		registration.TxnProtocolVersionRange = nil
		registrationDone <- cluster.PutMetaStore(registration)
	})
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("registration did not start")
	}
	select {
	case err := <-registrationDone:
		t.Fatalf("registration completed before the label update was released: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	resumeLabelUpdate()
	for _, done := range []<-chan error{labelDone, registrationDone} {
		select {
		case err := <-done:
			re.NoError(err)
		case <-ctx.Done():
			t.Fatal("store update did not finish")
		}
	}

	persisted := &metapb.Store{}
	ok, err := cluster.storage.LoadStoreMeta(1, persisted)
	re.NoError(err)
	re.True(ok)
	for _, store := range []*metapb.Store{cluster.GetStore(1).GetMeta(), persisted} {
		re.Nil(store.GetTxnProtocolVersionRange())
		re.Equal([]*metapb.StoreLabel{{Key: "zone", Value: "z2"}}, store.GetLabels())
	}
}

func TestReuseAddress(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
	// Put 4 stores.
	for _, store := range newTestStores(4, "2.0.0") {
		re.NoError(cluster.PutMetaStore(store.GetMeta()))
	}
	// store 1: up
	// store 2: offline
	re.NoError(cluster.RemoveStore(2, false))
	// store 3: offline and physically destroyed
	re.NoError(cluster.RemoveStore(3, true))
	// store 4: tombstone
	re.NoError(cluster.RemoveStore(4, true))
	re.NoError(cluster.BuryStore(4, false))

	for id := uint64(1); id <= 4; id++ {
		storeInfo := cluster.GetStore(id)
		storeID := storeInfo.GetID() + 1000
		newStore := &metapb.Store{
			Id:         storeID,
			Address:    storeInfo.GetAddress(),
			State:      metapb.StoreState_Up,
			Version:    storeInfo.GetVersion(),
			DeployPath: getTestDeployPath(storeID),
		}

		if storeInfo.IsPhysicallyDestroyed() || storeInfo.IsRemoved() {
			// try to start a new store with the same address with store which is physically destroyed or tombstone should be success
			re.NoError(cluster.PutMetaStore(newStore))
		} else {
			re.Error(cluster.PutMetaStore(newStore))
		}
	}
}

func getTestDeployPath(storeID uint64) string {
	return fmt.Sprintf("test/store%d", storeID)
}

func TestReusePeerAddress(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)

	// Put 4 stores with unique main addresses but the same non-empty peer address pattern per store.
	for _, store := range newTestStores(4, "2.0.0") {
		meta := store.GetMeta()
		meta.PeerAddress = fmt.Sprintf("mock://tiflash-peer-%d:20170", store.GetID())
		re.NoError(cluster.PutMetaStore(meta))
	}

	// Empty peer addresses should not conflict with each other.
	re.NoError(cluster.PutMetaStore(&metapb.Store{
		Id:         100,
		Address:    "mock://tikv-1:20160",
		State:      metapb.StoreState_Up,
		Version:    "2.0.0",
		DeployPath: getTestDeployPath(100),
	}))
	re.NoError(cluster.PutMetaStore(&metapb.Store{
		Id:         101,
		Address:    "mock://tikv-2:20160",
		State:      metapb.StoreState_Up,
		Version:    "2.0.0",
		DeployPath: getTestDeployPath(101),
	}))

	// Same store ID updating with the same peer address should succeed.
	store1 := cluster.GetStore(1).GetMeta()
	re.NoError(cluster.PutMetaStore(&metapb.Store{
		Id:          store1.GetId(),
		Address:     store1.GetAddress(),
		PeerAddress: store1.GetPeerAddress(),
		State:       metapb.StoreState_Up,
		Version:     store1.GetVersion(),
		DeployPath:  getTestDeployPath(store1.GetId()),
	}))

	// Different main address with a duplicated peer address should fail when old store is up.
	re.Error(cluster.PutMetaStore(&metapb.Store{
		Id:          2001,
		Address:     "mock://tikv-new-1:20160",
		PeerAddress: cluster.GetStore(1).GetMeta().GetPeerAddress(),
		State:       metapb.StoreState_Up,
		Version:     "2.0.0",
		DeployPath:  getTestDeployPath(2001),
	}))

	// store 2: offline — duplicated peer address should still fail.
	re.NoError(cluster.RemoveStore(2, false))
	re.Error(cluster.PutMetaStore(&metapb.Store{
		Id:          2002,
		Address:     "mock://tikv-new-2:20160",
		PeerAddress: cluster.GetStore(2).GetMeta().GetPeerAddress(),
		State:       metapb.StoreState_Up,
		Version:     "2.0.0",
		DeployPath:  getTestDeployPath(2002),
	}))

	// store 3: offline and physically destroyed — reuse peer address should succeed.
	re.NoError(cluster.RemoveStore(3, true))
	re.NoError(cluster.PutMetaStore(&metapb.Store{
		Id:          2003,
		Address:     "mock://tikv-new-3:20160",
		PeerAddress: cluster.GetStore(3).GetMeta().GetPeerAddress(),
		State:       metapb.StoreState_Up,
		Version:     "2.0.0",
		DeployPath:  getTestDeployPath(2003),
	}))

	// store 4: tombstone — reuse peer address should succeed.
	re.NoError(cluster.RemoveStore(4, true))
	re.NoError(cluster.BuryStore(4, false))
	re.NoError(cluster.PutMetaStore(&metapb.Store{
		Id:          2004,
		Address:     "mock://tikv-new-4:20160",
		PeerAddress: cluster.GetStore(4).GetMeta().GetPeerAddress(),
		State:       metapb.StoreState_Up,
		Version:     "2.0.0",
		DeployPath:  getTestDeployPath(2004),
	}))

	// Two stores with different main addresses but the same non-empty peer address.
	const peerAddress = "mock://tiflash-peer:20170"
	re.NoError(cluster.PutMetaStore(&metapb.Store{
		Id:          3001,
		Address:     "mock://tiflash-a:3930",
		PeerAddress: peerAddress,
		State:       metapb.StoreState_Up,
		Version:     "2.0.0",
		DeployPath:  getTestDeployPath(3001),
	}))
	re.Error(cluster.PutMetaStore(&metapb.Store{
		Id:          3002,
		Address:     "mock://tiflash-b:3930",
		PeerAddress: peerAddress,
		State:       metapb.StoreState_Up,
		Version:     "2.0.0",
		DeployPath:  getTestDeployPath(3002),
	}))

	// Cross collision: new peer address equals an existing store address.
	re.Error(cluster.PutMetaStore(&metapb.Store{
		Id:          4001,
		Address:     "mock://tiflash-c:3930",
		PeerAddress: cluster.GetStore(100).GetAddress(),
		State:       metapb.StoreState_Up,
		Version:     "2.0.0",
		DeployPath:  getTestDeployPath(4001),
	}))

	// Cross collision: new address equals an existing non-empty peer address.
	re.Error(cluster.PutMetaStore(&metapb.Store{
		Id:         4002,
		Address:    cluster.GetStore(1).GetMeta().GetPeerAddress(),
		State:      metapb.StoreState_Up,
		Version:    "2.0.0",
		DeployPath: getTestDeployPath(4002),
	}))

	// Cross reuse is allowed after the conflicting store is physically destroyed.
	re.NoError(cluster.RemoveStore(100, true))
	re.NoError(cluster.PutMetaStore(&metapb.Store{
		Id:          4003,
		Address:     "mock://tiflash-d:3930",
		PeerAddress: "mock://tikv-1:20160",
		State:       metapb.StoreState_Up,
		Version:     "2.0.0",
		DeployPath:  getTestDeployPath(4003),
	}))
}

func TestUpStore(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
	cluster.ruleManager = placement.NewRuleManager(ctx, storage.NewStorageWithMemoryBackend(), cluster, cluster.GetOpts())
	if opt.IsPlacementRulesEnabled() {
		err := cluster.ruleManager.Initialize(opt.GetMaxReplicas(), opt.GetLocationLabels(), opt.GetIsolationLevel(), false)
		if err != nil {
			panic(err)
		}
	}

	// Put 5 stores.
	for _, store := range newTestStores(5, "5.0.0") {
		re.NoError(cluster.PutMetaStore(store.GetMeta()))
	}

	// set store 1 offline
	re.NoError(cluster.RemoveStore(1, false))
	// up a offline store should be success.
	re.NoError(cluster.UpStore(1))

	// set store 2 offline and physically destroyed
	re.NoError(cluster.RemoveStore(2, true))
	re.Error(cluster.UpStore(2))

	// bury store 2
	cluster.checkStores()
	// store is tombstone
	err = cluster.UpStore(2)
	re.True(errors.ErrorEqual(err, errs.ErrStoreRemoved.FastGenByArgs(2)))

	// store 3 is up
	re.NoError(cluster.UpStore(3))

	// store 4 not exist
	err = cluster.UpStore(10)
	re.True(errors.ErrorEqual(err, errs.ErrStoreNotFound.FastGenByArgs(4)))
}

func TestRemovingProcess(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
	cluster.SetPrepared()

	// Put 5 stores.
	stores := newTestStores(5, "5.0.0")
	for _, store := range stores {
		re.NoError(cluster.PutMetaStore(store.GetMeta()))
	}
	regions := newTestRegions(100, 5, 1)
	var regionInStore1 []*core.RegionInfo
	for _, region := range regions {
		if region.GetPeers()[0].GetStoreId() == 1 {
			region = region.Clone(core.SetApproximateSize(100))
			regionInStore1 = append(regionInStore1, region)
		}
		re.NoError(cluster.putRegion(region))
	}
	re.Len(regionInStore1, 20)
	cluster.progressManager = progress.NewManager(cluster.GetCoordinator().GetCheckerController(),
		nodeStateCheckJobInterval)
	err = cluster.RemoveStore(1, false)
	re.NoError(err)
	cluster.UpdateAllStoreStatus()
	cluster.checkStores()
	storeID := uint64(1)
	// no region moving
	p := cluster.progressManager.GetProgressByStoreID(storeID)
	re.NotNil(p)
	re.Equal(0.0, p.ProgressPercent)
	re.Equal(math.MaxFloat64, p.LeftSecond)
	re.Equal(0.0, p.CurrentSpeed)
	i := 0
	// simulate region moving by deleting region from store 1
	for _, region := range regionInStore1 {
		if i >= 5 {
			break
		}
		cluster.RemoveRegionIfExist(region.GetID())
		i++
	}
	cluster.UpdateAllStoreStatus()
	cluster.checkStores()
	p = cluster.progressManager.GetProgressByStoreID(storeID)
	re.NotNil(p)
	// In above we delete 5 region from store 1, the total count of region in store 1 is 20.
	// process = 5 / 20 = 0.25
	re.Equal(0.25, p.ProgressPercent)
	// Each region is 100MB, we use more than 1s to move 5 region.
	// speed = 5 * 100MB / 10s = 50MB/s
	re.Equal(50.0, p.CurrentSpeed)
	// left second = 15 * 100 / 50 = 60s
	re.Equal(30.0, p.LeftSecond)

	// The Region index can become empty before cached store statistics are refreshed.
	for _, region := range regionInStore1[5:] {
		cluster.RemoveRegionIfExist(region.GetID())
	}
	re.Zero(cluster.GetStoreRegionCount(storeID))
	re.Positive(cluster.GetStore(storeID).GetRegionCount())
	re.Positive(cluster.GetStore(storeID).GetRegionSize())
	cluster.checkStores()
	re.True(cluster.GetStore(storeID).IsRemoving())

	cluster.UpdateAllStoreStatus()
	cluster.checkStores()
	re.True(cluster.GetStore(storeID).IsRemoved())
	re.Zero(cluster.GetStore(storeID).GetRegionCount())
	re.Zero(cluster.GetStore(storeID).GetRegionSize())
}

func TestDeleteStoreUpdatesClusterVersion(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
	cluster.ruleManager = placement.NewRuleManager(ctx, storage.NewStorageWithMemoryBackend(), cluster, cluster.GetOpts())
	if opt.IsPlacementRulesEnabled() {
		err := cluster.ruleManager.Initialize(opt.GetMaxReplicas(), opt.GetLocationLabels(), opt.GetIsolationLevel(), false)
		if err != nil {
			panic(err)
		}
	}

	// Put 3 new 4.0.9 stores.
	for _, store := range newTestStores(3, "4.0.9") {
		re.NoError(cluster.PutMetaStore(store.GetMeta()))
	}
	re.Equal("4.0.9", cluster.GetClusterVersion())

	// Upgrade 2 stores to 5.0.0.
	for _, store := range newTestStores(2, "5.0.0") {
		re.NoError(cluster.PutMetaStore(store.GetMeta()))
	}
	re.Equal("4.0.9", cluster.GetClusterVersion())

	// Bury the other store.
	re.NoError(cluster.RemoveStore(3, true))
	cluster.UpdateAllStoreStatus()
	cluster.checkStores()
	re.Equal("5.0.0", cluster.GetClusterVersion())
}

func TestStoreClusterVersion(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	stores := newTestStores(3, "5.0.0")
	s1, s2, s3 := stores[0].GetMeta(), stores[1].GetMeta(), stores[2].GetMeta()
	s1.Version = "5.0.1"
	s2.Version = "5.0.3"
	s3.Version = "5.0.5"
	re.NoError(cluster.PutMetaStore(s2))
	re.Equal(s2.Version, cluster.GetClusterVersion())

	re.NoError(cluster.PutMetaStore(s1))
	// the cluster version should be 5.0.1(the min one)
	re.Equal(s1.Version, cluster.GetClusterVersion())

	re.NoError(cluster.PutMetaStore(s3))
	// the cluster version should be 5.0.1(the min one)
	re.Equal(s1.Version, cluster.GetClusterVersion())
}

func TestBucketCompatibility(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	opt.SetRegionBucketEnabled(true)
	defer func() {
		opt.SetRegionBucketEnabled(false)
	}()
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)

	// tikv carry bucket meta first, pd update region's bucket by region heartbeat
	region := core.NewTestRegionInfo(1, 1, []byte{'a'}, []byte{'d'})
	bucket1 := &metapb.Buckets{
		RegionId: 1,
		Version:  2,
		Keys:     [][]byte{{'a'}, {'d'}},
	}
	region1 := region.Clone()
	re.True(region1.UpdateBuckets(bucket1, nil))
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region1))
	re.Equal(bucket1, cluster.GetRegion(1).GetBuckets())

	// tikv downgrade, send region heartbeat without bucket meta, pd should keep region's bucket with report buckets.
	region2 := region.Clone(core.WithIncVersion())
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region2))
	re.Equal(bucket1, cluster.GetRegion(1).GetBuckets())
	bucket2 := &metapb.Buckets{
		RegionId: 1,
		Version:  3,
		Keys:     [][]byte{{'a'}, {'d'}},
	}
	_, err = cluster.processRegionBuckets(bucket2)
	re.NoError(err)
	re.Equal(bucket2, cluster.GetRegion(1).GetBuckets())

	region3 := region2.Clone(core.WithIncVersion())
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region3))
	re.Equal(bucket2, cluster.GetRegion(1).GetBuckets())

	// tikv upgrade, send region heartbeat with bucket meta and report bucket stream enabled
	bucket3 := &metapb.Buckets{
		RegionId: 1,
		Version:  4,
		Keys:     [][]byte{{'a'}, {'e'}},
	}
	region4 := region3.Clone(core.WithIncVersion(), core.SetBuckets(bucket3))
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region4))
	re.Equal(bucket3, cluster.GetRegion(1).GetBuckets())
	bucket4 := &metapb.Buckets{
		RegionId: 1,
		Version:  5,
		Keys:     [][]byte{{'a'}, {'e'}},
	}
	_, err = cluster.processRegionBuckets(bucket4)
	re.NoError(err)
	re.Equal(bucket3, cluster.GetRegion(1).GetBuckets())
	re.Equal(bucket4, cluster.GetRegion(1).GetReportBuckets())
}

func TestStaleBucketMeta(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	opt.SetRegionBucketEnabled(true)
	defer func() {
		opt.SetRegionBucketEnabled(false)
	}()
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)

	region := core.NewTestRegionInfo(1, 1, []byte{'a'}, []byte{'d'})
	bucket1 := &metapb.Buckets{
		RegionId: 1,
		Version:  2,
		Keys:     [][]byte{{'a'}, {'d'}},
	}
	re.True(region.UpdateBuckets(bucket1, nil))
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
	re.Equal(bucket1, cluster.GetRegion(1).GetBuckets())

	// region split
	newRegion := region.Clone(core.WithIncVersion(), core.WithStartKey([]byte{'c'}), core.WithEndKey([]byte{'d'}))
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), newRegion))
	re.Equal(bucket1, cluster.GetRegion(1).GetBuckets())

	// region heartbeat with bucket meta
	bucket2 := &metapb.Buckets{
		RegionId: 1,
		Version:  3,
		Keys:     [][]byte{{'c'}, {'d'}},
	}
	region2 := newRegion.Clone(core.WithIncVersion(), core.SetBuckets(bucket2))
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region2))
	region1 := cluster.GetRegion(1)
	re.Equal(bucket2, region1.GetBuckets())
}

func TestRegionHeartbeatHotStat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		_, opt, err := newTestScheduleConfig()
		re.NoError(err)
		cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
		cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
		stores := newTestStores(4, "2.0.0")
		for _, store := range stores {
			cluster.PutStore(store)
		}
		peers := []*metapb.Peer{
			{
				Id:      1,
				StoreId: 1,
			},
			{
				Id:      2,
				StoreId: 2,
			},
			{
				Id:      3,
				StoreId: 3,
			},
		}
		leader := &metapb.Peer{
			Id:      1,
			StoreId: 1,
		}
		regionMeta := &metapb.Region{
			Id:          1,
			Peers:       peers,
			StartKey:    []byte{byte(1)},
			EndKey:      []byte{byte(1 + 1)},
			RegionEpoch: &metapb.RegionEpoch{ConfVer: 2, Version: 2},
		}
		region := core.NewRegionInfo(regionMeta, leader, core.WithInterval(&pdpb.TimeInterval{StartTimestamp: 0, EndTimestamp: utils.RegionHeartBeatReportInterval}),
			core.SetWrittenBytes(30000*10),
			core.SetWrittenKeys(300000*10))
		err = cluster.processRegionHeartbeat(core.ContextTODO(), region)
		re.NoError(err)
		// wait HotStat to update items
		synctest.Sleep(time.Second)
		stats := cluster.hotStat.GetHotPeerStats(utils.Write, 0)
		re.Len(stats[1], 1)
		re.Len(stats[2], 1)
		re.Len(stats[3], 1)
		newPeer := &metapb.Peer{
			Id:      4,
			StoreId: 4,
		}
		region = region.Clone(core.WithRemoveStorePeer(2), core.WithAddPeer(newPeer))
		err = cluster.processRegionHeartbeat(core.ContextTODO(), region)
		re.NoError(err)
		// wait HotStat to update items
		synctest.Sleep(time.Second)
		stats = cluster.hotStat.GetHotPeerStats(utils.Write, 0)
		re.Len(stats[1], 1)
		re.Empty(stats[2])
		re.Len(stats[3], 1)
		re.Len(stats[4], 1)
	})
}

func TestBucketHeartbeat(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)

	// case1: region is not exist
	buckets := &metapb.Buckets{
		RegionId: 1,
		Version:  1,
		Keys:     [][]byte{{'1'}, {'2'}},
	}
	_, err = cluster.processRegionBuckets(buckets)
	re.Error(err)

	// case2: bucket can be processed after the region update.
	stores := newTestStores(3, "2.0.0")
	n, np := uint64(2), uint64(2)
	regions := newTestRegions(n, n, np)
	for _, store := range stores {
		re.NoError(cluster.setStore(store))
	}

	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), regions[0].Clone()))
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), regions[1].Clone()))
	re.Nil(cluster.GetRegion(uint64(1)).GetBuckets())
	_, err = cluster.processRegionBuckets(buckets)
	re.NoError(err)
	re.Equal(buckets, cluster.GetRegion(uint64(1)).GetBuckets())

	// case3: the bucket version is same.
	_, err = cluster.processRegionBuckets(buckets)
	re.NoError(err)
	// case4: the bucket version is changed.
	newBuckets := &metapb.Buckets{
		RegionId: 1,
		Version:  3,
		Keys:     [][]byte{{'1'}, {'2'}},
	}
	_, err = cluster.processRegionBuckets(newBuckets)
	re.NoError(err)
	re.Equal(newBuckets, cluster.GetRegion(uint64(1)).GetBuckets())

	// case5: region update should inherit buckets.
	newRegion := regions[1].Clone(core.WithIncConfVer(), core.SetBuckets(nil))
	opt.SetRegionBucketEnabled(true)
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), newRegion))
	re.Len(cluster.GetRegion(uint64(1)).GetBuckets().GetKeys(), 2)

	// case6: disable region bucket
	opt.SetRegionBucketEnabled(false)
	newRegion2 := regions[1].Clone(core.WithIncConfVer(), core.SetBuckets(nil))
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), newRegion2))
	re.Nil(cluster.GetRegion(uint64(1)).GetBuckets())
	re.Empty(cluster.GetRegion(uint64(1)).GetBuckets().GetKeys())
}

func TestRegionHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		_, opt, err := newTestScheduleConfig()
		re.NoError(err)
		cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
		cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
		n, np := uint64(3), uint64(3)
		cluster.wg.Add(1)
		go cluster.runUpdateStoreStats()
		stores := newTestStores(3, "2.0.0")
		regions := newTestRegions(n, n, np)

		for _, store := range stores {
			re.NoError(cluster.setStore(store))
		}

		for i, region := range regions {
			// region does not exist.
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])
			checkRegionsKV(re, cluster.storage, regions[:i+1])

			// region is the same, not updated.
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])
			checkRegionsKV(re, cluster.storage, regions[:i+1])
			origin := region
			// region is updated.
			region = origin.Clone(core.WithIncVersion())
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])
			checkRegionsKV(re, cluster.storage, regions[:i+1])

			// region is stale (Version).
			stale := origin.Clone(core.WithIncConfVer())
			re.Error(cluster.processRegionHeartbeat(core.ContextTODO(), stale))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])
			checkRegionsKV(re, cluster.storage, regions[:i+1])

			// region is updated
			region = origin.Clone(
				core.WithIncVersion(),
				core.WithIncConfVer(),
			)
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])
			checkRegionsKV(re, cluster.storage, regions[:i+1])

			// region is stale (ConfVer).
			stale = origin.Clone(core.WithIncConfVer())
			re.Error(cluster.processRegionHeartbeat(core.ContextTODO(), stale))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])
			checkRegionsKV(re, cluster.storage, regions[:i+1])

			// Add a down peer.
			region = region.Clone(core.WithDownPeers([]*pdpb.PeerStats{
				{
					Peer:        region.GetPeers()[rand.IntN(len(region.GetPeers()))],
					DownSeconds: 42,
				},
			}))
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])

			// Add a pending peer.
			region = region.Clone(core.WithPendingPeers([]*metapb.Peer{region.GetPeers()[rand.IntN(len(region.GetPeers()))]}))
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])

			// Clear down peers.
			region = region.Clone(core.WithDownPeers(nil))
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])

			// Clear pending peers.
			region = region.Clone(core.WithPendingPeers(nil))
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])

			// Remove peers.
			origin = region
			region = origin.Clone(core.SetPeers(region.GetPeers()[:1]))
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])
			checkRegionsKV(re, cluster.storage, regions[:i+1])
			// Add peers.
			region = origin
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])
			checkRegionsKV(re, cluster.storage, regions[:i+1])

			// Change one peer to witness
			region = region.Clone(
				core.WithWitnesses([]*metapb.Peer{region.GetPeers()[rand.IntN(len(region.GetPeers()))]}),
				core.WithIncConfVer(),
			)
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])

			// Change leader.
			region = region.Clone(core.WithLeader(region.GetPeers()[1]))
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])

			// Change ApproximateSize.
			region = region.Clone(core.SetApproximateSize(144))
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])

			// Change ApproximateKeys.
			region = region.Clone(core.SetApproximateKeys(144000))
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])

			// Change only the IA row-based logical storage size.
			region = region.Clone(core.SetApproximateIAKvSize(40))
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			re.Equal(int64(40), cluster.GetRegion(region.GetID()).GetApproximateIAKvSize())
			checkRegions(re, cluster.BasicCluster, regions[:i+1])

			// Change bytes written.
			region = region.Clone(core.SetWrittenBytes(24000))
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])

			// Change bytes read.
			region = region.Clone(core.SetReadBytes(1080000))
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])

			// Flashback
			region = region.Clone(core.WithFlashback(true, 1))
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])
			region = region.Clone(core.WithFlashback(false, 0))
			regions[i] = region
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			checkRegions(re, cluster.BasicCluster, regions[:i+1])
		}

		regionCounts := make(map[uint64]int)
		for _, region := range regions {
			for _, peer := range region.GetPeers() {
				regionCounts[peer.GetStoreId()]++
			}
		}
		for id, count := range regionCounts {
			re.Equal(count, cluster.GetStoreRegionCount(id))
		}

		for _, region := range cluster.GetRegions() {
			checkRegion(re, region, regions[region.GetID()])
		}
		for _, region := range cluster.GetMetaRegions() {
			re.Equal(regions[region.GetId()].GetMeta(), region)
		}

		for _, region := range regions {
			for _, store := range cluster.GetRegionStores(region) {
				re.NotNil(region.GetStorePeer(store.GetID()))
			}
			for _, store := range cluster.GetFollowerStores(region) {
				peer := region.GetStorePeer(store.GetID())
				re.NotEqual(region.GetLeader().GetId(), peer.GetId())
			}
		}

		synctest.Sleep(50 * time.Millisecond)
		for _, store := range cluster.GetStores() {
			re.Equal(cluster.GetStoreLeaderCount(store.GetID()), store.GetLeaderCount())
			re.Equal(cluster.GetStoreRegionCount(store.GetID()), store.GetRegionCount())
			re.Equal(cluster.GetStoreLeaderRegionSize(store.GetID()), store.GetLeaderSize())
			re.Equal(cluster.GetStoreRegionSize(store.GetID()), store.GetRegionSize())
		}

		// Test with storage.
		if storage := cluster.storage; storage != nil {
			for _, region := range regions {
				tmp := &metapb.Region{}
				ok, err := storage.LoadRegion(region.GetID(), tmp)
				re.True(ok)
				re.NoError(err)
				re.Equal(region.GetMeta(), tmp)
			}

			// Check overlap with stale version
			overlapRegion := regions[n-1].Clone(
				core.WithStartKey([]byte("")),
				core.WithEndKey([]byte("")),
				core.WithNewRegionID(10000),
				core.WithDecVersion(),
			)
			re.Error(cluster.processRegionHeartbeat(core.ContextTODO(), overlapRegion))
			region := &metapb.Region{}
			ok, err := storage.LoadRegion(regions[n-1].GetID(), region)
			re.True(ok)
			re.NoError(err)
			re.Equal(regions[n-1].GetMeta(), region)
			ok, err = storage.LoadRegion(regions[n-2].GetID(), region)
			re.True(ok)
			re.NoError(err)
			re.Equal(regions[n-2].GetMeta(), region)
			ok, err = storage.LoadRegion(overlapRegion.GetID(), region)
			re.False(ok)
			re.NoError(err)

			// Check overlap
			rm := cluster.GetRuleManager()
			rm.SetPlaceholderRegionFitCache(regions[n-1])
			rm.SetPlaceholderRegionFitCache(regions[n-2])
			re.True(rm.CheckIsCachedDirectly(regions[n-1].GetID()))
			re.True(rm.CheckIsCachedDirectly(regions[n-2].GetID()))
			overlapRegion = regions[n-1].Clone(
				core.WithStartKey(regions[n-2].GetStartKey()),
				core.WithNewRegionID(regions[n-1].GetID()+1),
			)
			tracer := core.NewHeartbeatProcessTracer()
			tracer.Begin()
			ctx := core.ContextTODO()
			ctx.Tracer = tracer
			re.NoError(cluster.processRegionHeartbeat(ctx, overlapRegion))
			tracer.OnAllStageFinished()
			region = &metapb.Region{}
			ok, err = storage.LoadRegion(regions[n-1].GetID(), region)
			re.False(ok)
			re.NoError(err)
			re.False(rm.CheckIsCachedDirectly(regions[n-1].GetID()))
			ok, err = storage.LoadRegion(regions[n-2].GetID(), region)
			re.False(ok)
			re.NoError(err)
			re.False(rm.CheckIsCachedDirectly(regions[n-2].GetID()))
			ok, err = storage.LoadRegion(overlapRegion.GetID(), region)
			re.True(ok)
			re.NoError(err)
			re.Equal(overlapRegion.GetMeta(), region)
		}
	})
}

func TestRegionFlowChanged(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
	regions := []*core.RegionInfo{core.NewTestRegionInfo(1, 1, []byte{}, []byte{})}
	processRegions := func(regions []*core.RegionInfo) {
		for _, r := range regions {
			mctx := core.ContextTODO()
			mctx.Context = ctx
			err = cluster.processRegionHeartbeat(mctx, r)
			re.NoError(err)
		}
	}
	regions = core.SplitRegions(regions)
	processRegions(regions)
	// update region
	region := regions[0]
	regions[0] = region.Clone(core.SetReadBytes(1000))
	processRegions(regions)
	newRegion := cluster.GetRegion(region.GetID())
	re.Equal(uint64(1000), newRegion.GetBytesRead())
}

func TestRegionReadCPUChanged(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
	region := core.NewTestRegionInfo(1, 1, []byte("a"), []byte("b"))

	for _, readCPU := range []uint64{0, 300, 150, 0} {
		heartbeat := &pdpb.RegionHeartbeatRequest{
			Region:   region.GetMeta(),
			Leader:   region.GetLeader(),
			CpuStats: &pdpb.CPUStats{UnifiedRead: readCPU},
		}
		re.NoError(cluster.HandleRegionHeartbeat(core.RegionFromHeartbeat(heartbeat, 0)))
		re.Equal(readCPU, cluster.GetRegion(region.GetID()).GetReadCPUUsage())
	}
	// Only the initial heartbeat adds region metadata to the follower sync queue.
	re.Len(cluster.changedRegions, 1)
}

func TestRegionSizeChanged(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
	cluster.regionStats = statistics.NewRegionStatistics(
		cluster.GetBasicCluster(),
		cluster.GetOpts(),
		cluster.ruleManager)
	region := newTestRegions(1, 3, 3)[0]
	cluster.opt.GetMaxMergeRegionKeys()
	curMaxMergeSize := int64(cluster.opt.GetMaxMergeRegionSize())
	curMaxMergeKeys := int64(cluster.opt.GetMaxMergeRegionKeys())
	region = region.Clone(
		core.WithLeader(region.GetPeers()[2]),
		core.SetApproximateSize(curMaxMergeSize-1),
		core.SetApproximateKeys(curMaxMergeKeys-1),
		core.SetSource(core.Heartbeat),
	)
	err = cluster.processRegionHeartbeat(core.ContextTODO(), region)
	re.NoError(err)
	regionID := region.GetID()
	re.True(cluster.regionStats.IsRegionStatsType(regionID, statistics.UndersizedRegion))
	// Test ApproximateSize and ApproximateKeys change.
	region = region.Clone(
		core.WithLeader(region.GetPeers()[2]),
		core.SetApproximateSize(curMaxMergeSize+1),
		core.SetApproximateKeys(curMaxMergeKeys+1),
		core.SetSource(core.Heartbeat),
	)
	err = cluster.processRegionHeartbeat(core.ContextTODO(), region)
	re.NoError(err)
	re.False(cluster.regionStats.IsRegionStatsType(regionID, statistics.UndersizedRegion))
	// Test MaxMergeRegionSize and MaxMergeRegionKeys change.
	cluster.opt.SetMaxMergeRegionSize(uint64(curMaxMergeSize + 2))
	cluster.opt.SetMaxMergeRegionKeys(uint64(curMaxMergeKeys + 2))
	err = cluster.processRegionHeartbeat(core.ContextTODO(), region)
	re.NoError(err)
	re.True(cluster.regionStats.IsRegionStatsType(regionID, statistics.UndersizedRegion))
	cluster.opt.SetMaxMergeRegionSize(uint64(curMaxMergeSize))
	cluster.opt.SetMaxMergeRegionKeys(uint64(curMaxMergeKeys))
	err = cluster.processRegionHeartbeat(core.ContextTODO(), region)
	re.NoError(err)
	re.False(cluster.regionStats.IsRegionStatsType(regionID, statistics.UndersizedRegion))
}

func TestRegionStatisticsExternalChanges(t *testing.T) {
	for _, placementRules := range []bool{false, true} {
		t.Run(fmt.Sprintf("placement-rules=%t", placementRules), func(t *testing.T) {
			re := require.New(t)
			_, opt, err := newTestScheduleConfig()
			re.NoError(err)
			opt.SetPlacementRuleEnabled(placementRules)
			cluster := newTestRaftCluster(t.Context(), mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
			cluster.coordinator = schedule.NewCoordinator(t.Context(), cluster, nil)
			for _, store := range newTestStores(6, "5.0.0") {
				re.NoError(cluster.PutMetaStore(store.GetMeta()))
			}
			peers := []*metapb.Peer{{Id: 11, StoreId: 1}, {Id: 12, StoreId: 2}, {Id: 13, StoreId: 3}}
			region := core.NewRegionInfo(&metapb.Region{
				Id:          1,
				Peers:       peers,
				RegionEpoch: &metapb.RegionEpoch{Version: 1, ConfVer: 1},
			}, peers[0], core.SetSource(core.Heartbeat), core.SetApproximateSize(100), core.SetApproximateKeys(1000))
			re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region))
			assertStats := func(t *testing.T, missing, extra, offline bool) {
				t.Helper()
				re := require.New(t)
				// External changes must not turn this into a cache-update heartbeat.
				saveKV, saveCache, _, _ := regionGuide(core.ContextTODO(), region, cluster.GetRegion(region.GetID()))
				re.False(saveKV)
				re.False(saveCache)
				re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region.Clone()))
				re.Equal(missing, cluster.regionStats.IsRegionStatsType(region.GetID(), statistics.MissPeer))
				re.Equal(extra, cluster.regionStats.IsRegionStatsType(region.GetID(), statistics.ExtraPeer))
				re.Equal(offline, cluster.regionStats.IsRegionStatsType(region.GetID(), statistics.OfflinePeer))
			}
			assertStats(t, false, false, false)
			setReplicas := func(replicas int) {
				if placementRules {
					rule := cluster.ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
					rule.Count = replicas
					re.NoError(cluster.ruleManager.SetRule(rule))
				} else {
					opt.SetMaxReplicas(replicas)
				}
			}
			t.Run("replicas", func(t *testing.T) {
				t.Cleanup(func() { setReplicas(3) })
				for _, replicas := range []int{4, 2, 3} {
					setReplicas(replicas)
					assertStats(t, replicas > len(peers), replicas < len(peers), false)
				}
			})
			t.Run("store-state", func(t *testing.T) {
				re := require.New(t)
				re.NoError(cluster.RemoveStore(1, false))
				assertStats(t, false, false, true)
				re.NoError(cluster.RemoveStore(2, false))
				assertStats(t, false, false, true)
				re.NoError(cluster.UpStore(1))
				assertStats(t, false, false, true)
				re.NoError(cluster.UpStore(2))
				assertStats(t, false, false, false)
			})
			if placementRules {
				t.Run("rule-boundary", func(t *testing.T) {
					re := require.New(t)
					rule := cluster.ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
					rule.ID = "left"
					rule.Index++
					rule.Override = true
					rule.EndKeyHex = "6d" // "m"
					re.NoError(cluster.ruleManager.SetRule(rule))
					t.Cleanup(func() { re.NoError(cluster.ruleManager.DeleteRule(placement.DefaultGroupID, "left")) })
					re.Empty(cluster.ruleManager.GetRulesForApplyRegion(region))
					assertStats(t, false, false, false)
					re.NoError(cluster.RemoveStore(1, false))
					assertStats(t, false, false, true)
					re.NoError(cluster.UpStore(1))
					assertStats(t, false, false, false)
				})
			}
			if placementRules {
				t.Run("rule-update", func(t *testing.T) {
					re := require.New(t)
					var workers sync.WaitGroup
					cluster.ruleManager.Lock()
					t.Cleanup(func() {
						cluster.ruleManager.Unlock()
						workers.Wait()
					})
					done := make(chan error, 1)
					workers.Go(func() { done <- cluster.processRegionHeartbeat(core.ContextTODO(), region.Clone()) })
					select {
					case err := <-done:
						re.NoError(err)
					case <-time.After(5 * time.Second):
						t.Fatal("unchanged heartbeat waited for the rule update lock")
					}
				})
			}
			t.Run("queued-store-state", func(t *testing.T) {
				re := require.New(t)
				limiter := ratelimit.NewConcurrencyLimiter(1)
				runner := ratelimit.NewConcurrentRunner("region-statistics-test", limiter, time.Minute)
				runner.Start(t.Context())
				release := make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				t.Cleanup(func() {
					unblock()
					runner.Stop()
				})
				t.Cleanup(func() { setReplicas(3) })
				re.NoError(runner.RunTask(0, "block", func(context.Context) { <-release }))
				testutil.Eventually(re, func() bool { return limiter.GetRunningTasksNum() == 1 })

				re.NoError(cluster.RemoveStore(1, false))
				ctx := core.ContextTODO()
				ctx.MiscRunner = runner
				saveKV, saveCache, _, _ := regionGuide(ctx, region, cluster.GetRegion(region.GetID()))
				re.False(saveKV)
				re.False(saveCache)
				re.NoError(cluster.processRegionHeartbeat(ctx, region.Clone()))
				testutil.Eventually(re, func() bool { return limiter.GetWaitingTasksNum() == 1 })
				re.False(cluster.regionStats.IsRegionStatsType(region.GetID(), statistics.OfflinePeer))

				// Recover before collection. The replica change also proves that
				// the queued observation ran.
				re.NoError(cluster.UpStore(1))
				setReplicas(4)
				unblock()
				testutil.Eventually(re, func() bool {
					return cluster.regionStats.IsRegionStatsType(region.GetID(), statistics.MissPeer) &&
						!cluster.regionStats.IsRegionStatsType(region.GetID(), statistics.OfflinePeer)
				})
			})
		})
	}
}

func TestConcurrentReportBucket(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)

	regions := []*core.RegionInfo{core.NewTestRegionInfo(1, 1, []byte{}, []byte{})}
	heartbeatRegions(re, cluster, regions)
	re.NotNil(cluster.GetRegion(1))

	bucket1 := &metapb.Buckets{RegionId: 1, Version: 3}
	bucket2 := &metapb.Buckets{RegionId: 1, Version: 2}
	var wg sync.WaitGroup
	wg.Add(1)
	entered := make(chan struct{})
	unblock := make(chan struct{})
	release := sync.OnceFunc(func() { close(unblock) })
	var blocked atomic.Bool
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/core/concurrentBucketHeartbeat", func() {
		if blocked.CompareAndSwap(false, true) {
			close(entered)
			<-unblock
		}
	}))
	go func() {
		defer wg.Done()
		_, err := cluster.processRegionBuckets(bucket1)
		assert.NoError(t, err)
	}()
	t.Cleanup(func() {
		release()
		wg.Wait()
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/core/concurrentBucketHeartbeat"))
	})
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("heartbeat did not reach the concurrent update hook")
	}
	_, err = cluster.processRegionBuckets(bucket2)
	re.NoError(err)
	release()
	wg.Wait()
	re.Equal(bucket1, cluster.GetRegion(1).GetBuckets())
}

func TestConcurrentRegionHeartbeat(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)

	regions := []*core.RegionInfo{core.NewTestRegionInfo(1, 1, []byte{}, []byte{})}
	regions = core.SplitRegions(regions)
	heartbeatRegions(re, cluster, regions)

	// Clone incoming updates so changing their epochs does not also change the cache.
	source, target := regions[0].Clone(), regions[1].Clone()
	target.GetMeta().StartKey = []byte{}
	target.GetMeta().EndKey = []byte{}
	source.GetMeta().GetRegionEpoch().Version++
	if source.GetMeta().GetRegionEpoch().GetVersion() > target.GetMeta().GetRegionEpoch().GetVersion() {
		target.GetMeta().GetRegionEpoch().Version = source.GetMeta().GetRegionEpoch().GetVersion()
	}
	target.GetMeta().GetRegionEpoch().Version++

	var wg sync.WaitGroup
	wg.Add(1)
	entered := make(chan struct{})
	unblock := make(chan struct{})
	release := sync.OnceFunc(func() { close(unblock) })
	var blocked atomic.Bool
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/server/cluster/concurrentRegionHeartbeat", func() {
		if blocked.CompareAndSwap(false, true) {
			close(entered)
			<-unblock
		}
	}))
	go func() {
		defer wg.Done()
		err := cluster.processRegionHeartbeat(core.ContextTODO(), source)
		// The newer overlapping heartbeat wins before this update resumes.
		assert.ErrorContains(t, err, "region is stale")
	}()
	t.Cleanup(func() {
		release()
		wg.Wait()
		re.NoError(failpoint.Disable("github.com/tikv/pd/server/cluster/concurrentRegionHeartbeat"))
	})
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("heartbeat did not reach the concurrent update hook")
	}
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), target))
	release()
	wg.Wait()
	checkRegion(re, cluster.GetRegionByKey([]byte{}), target)
}

func TestRegionLabelIsolationLevel(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	cfg := opt.GetReplicationConfig()
	cfg.LocationLabels = []string{"zone"}
	opt.SetReplicationConfig(cfg)
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)

	for i := uint64(1); i <= 4; i++ {
		var labels []*metapb.StoreLabel
		if i == 4 {
			labels = []*metapb.StoreLabel{{Key: "zone", Value: strconv.Itoa(3)}, {Key: "engine", Value: "tiflash"}}
		} else {
			labels = []*metapb.StoreLabel{{Key: "zone", Value: strconv.FormatUint(i, 10)}}
		}
		store := &metapb.Store{
			Id:      i,
			Address: fmt.Sprintf("mock://tikv-%d:%d", i, i),
			State:   metapb.StoreState_Up,
			Labels:  labels,
		}
		re.NoError(cluster.setStore(core.NewStoreInfo(store)))
	}

	peers := make([]*metapb.Peer, 0, 4)
	for i := uint64(1); i <= 4; i++ {
		peer := &metapb.Peer{
			Id: i + 4,
		}
		peer.StoreId = i
		if i == 8 {
			peer.Role = metapb.PeerRole_Learner
		}
		peers = append(peers, peer)
	}
	region := &metapb.Region{
		Id:       9,
		Peers:    peers,
		StartKey: []byte{byte(1)},
		EndKey:   []byte{byte(2)},
	}
	r1 := core.NewRegionInfo(region, peers[0])
	re.NoError(cluster.putRegion(r1))

	cluster.UpdateRegionsLabelLevelStats([]*core.RegionInfo{r1})
	counter := cluster.labelStats.GetLabelCounter()
	re.Equal(0, counter["none"])
	re.Equal(1, counter["zone"])

	region = &metapb.Region{
		Id:       10,
		Peers:    peers,
		StartKey: []byte{byte(2)},
		EndKey:   []byte{byte(3)},
	}
	r2 := core.NewRegionInfo(region, peers[0])
	re.NoError(cluster.putRegion(r2))

	cluster.UpdateRegionsLabelLevelStats([]*core.RegionInfo{r2})
	counter = cluster.labelStats.GetLabelCounter()
	re.Equal(0, counter["none"])
	re.Equal(2, counter["zone"])

	// issue: https://github.com/tikv/pd/issues/8700
	// step1: heartbeat a overlap region, which is used to simulate the case that the region is merged.
	// step2: update region 9 and region 10, which is used to simulate the case that patrol is triggered.
	// We should only count region 9.
	overlapRegion := r1.Clone(
		core.WithStartKey(r1.GetStartKey()),
		core.WithEndKey(r2.GetEndKey()),
		core.WithLeader(r2.GetPeer(8)),
	)
	re.NoError(cluster.HandleRegionHeartbeat(overlapRegion))
	cluster.UpdateRegionsLabelLevelStats([]*core.RegionInfo{r1, r2})
	counter = cluster.labelStats.GetLabelCounter()
	re.Equal(0, counter["none"])
	re.Equal(1, counter["zone"])
}

func heartbeatRegions(re *require.Assertions, cluster *RaftCluster, regions []*core.RegionInfo) {
	// Heartbeat and check region one by one.
	for _, r := range regions {
		re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), r))

		checkRegion(re, cluster.GetRegion(r.GetID()), r)
		checkRegion(re, cluster.GetRegionByKey(r.GetStartKey()), r)

		if len(r.GetEndKey()) > 0 {
			end := r.GetEndKey()[0]
			checkRegion(re, cluster.GetRegionByKey([]byte{end - 1}), r)
		}
	}

	// Check all regions after handling all heartbeats.
	for _, r := range regions {
		checkRegion(re, cluster.GetRegion(r.GetID()), r)
		checkRegion(re, cluster.GetRegionByKey(r.GetStartKey()), r)

		if len(r.GetEndKey()) > 0 {
			end := r.GetEndKey()[0]
			checkRegion(re, cluster.GetRegionByKey([]byte{end - 1}), r)
			result := cluster.GetRegionByKey([]byte{end + 1})
			re.NotEqual(r.GetID(), result.GetID())
		}
	}
}

func TestHeartbeatSplit(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)

	// 1: [nil, nil)
	region1 := core.NewRegionInfo(&metapb.Region{Id: 1, RegionEpoch: &metapb.RegionEpoch{Version: 1, ConfVer: 1}}, nil)
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region1))
	checkRegion(re, cluster.GetRegionByKey([]byte("foo")), region1)

	// split 1 to 2: [nil, m) 1: [m, nil), sync 2 first.
	region1 = region1.Clone(
		core.WithStartKey([]byte("m")),
		core.WithIncVersion(),
	)
	region2 := core.NewRegionInfo(&metapb.Region{Id: 2, EndKey: []byte("m"), RegionEpoch: &metapb.RegionEpoch{Version: 1, ConfVer: 1}}, nil)
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region2))
	checkRegion(re, cluster.GetRegionByKey([]byte("a")), region2)
	// [m, nil) is missing before r1's heartbeat.
	re.Nil(cluster.GetRegionByKey([]byte("z")))

	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region1))
	checkRegion(re, cluster.GetRegionByKey([]byte("z")), region1)

	// split 1 to 3: [m, q) 1: [q, nil), sync 1 first.
	region1 = region1.Clone(
		core.WithStartKey([]byte("q")),
		core.WithIncVersion(),
	)
	region3 := core.NewRegionInfo(&metapb.Region{Id: 3, StartKey: []byte("m"), EndKey: []byte("q"), RegionEpoch: &metapb.RegionEpoch{Version: 1, ConfVer: 1}}, nil)
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region1))
	checkRegion(re, cluster.GetRegionByKey([]byte("z")), region1)
	checkRegion(re, cluster.GetRegionByKey([]byte("a")), region2)
	// [m, q) is missing before r3's heartbeat.
	re.Nil(cluster.GetRegionByKey([]byte("n")))
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), region3))
	checkRegion(re, cluster.GetRegionByKey([]byte("n")), region3)
}

func TestRegionSplitAndMerge(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)

	regions := []*core.RegionInfo{core.NewTestRegionInfo(1, 1, []byte{}, []byte{})}

	// Byte will underflow/overflow if n > 7.
	n := 7

	// Split.
	for range n {
		regions = core.SplitRegions(regions)
		heartbeatRegions(re, cluster, regions)
	}

	// Merge.
	for range n {
		regions = core.MergeRegions(regions)
		heartbeatRegions(re, cluster, regions)
	}

	// Split twice and merge once.
	for i := range n * 2 {
		if (i+1)%3 == 0 {
			regions = core.MergeRegions(regions)
		} else {
			regions = core.SplitRegions(regions)
		}
		heartbeatRegions(re, cluster, regions)
	}
}

func TestOfflineAndMerge(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
	cluster.ruleManager = placement.NewRuleManager(ctx, storage.NewStorageWithMemoryBackend(), cluster, cluster.GetOpts())
	if opt.IsPlacementRulesEnabled() {
		err := cluster.ruleManager.Initialize(opt.GetMaxReplicas(), opt.GetLocationLabels(), opt.GetIsolationLevel(), false)
		if err != nil {
			panic(err)
		}
	}
	cluster.regionStats = statistics.NewRegionStatistics(
		cluster.GetBasicCluster(),
		cluster.GetOpts(),
		cluster.ruleManager)
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)

	// Put 4 stores.
	for _, store := range newTestStores(4, "5.0.0") {
		re.NoError(cluster.PutMetaStore(store.GetMeta()))
	}

	peers := []*metapb.Peer{
		{
			Id:      4,
			StoreId: 1,
		}, {
			Id:      5,
			StoreId: 2,
		}, {
			Id:      6,
			StoreId: 3,
		},
	}
	origin := core.NewRegionInfo(
		&metapb.Region{
			StartKey:    []byte{},
			EndKey:      []byte{},
			RegionEpoch: &metapb.RegionEpoch{ConfVer: 2, Version: 2},
			Id:          1,
			Peers:       peers}, peers[0])
	regions := []*core.RegionInfo{origin}

	// store 1: up -> offline
	re.NoError(cluster.RemoveStore(1, false))
	store := cluster.GetStore(1)
	re.True(store.IsRemoving())

	// Split.
	n := 7
	for range n {
		regions = core.SplitRegions(regions)
	}
	heartbeatRegions(re, cluster, regions)
	re.Len(cluster.GetRegionStatsByType(statistics.OfflinePeer), len(regions))

	// Merge.
	for range n {
		regions = core.MergeRegions(regions)
		heartbeatRegions(re, cluster, regions)
		re.Len(cluster.GetRegionStatsByType(statistics.OfflinePeer), len(regions))
	}
}

func TestStoreConfigUpdate(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	tc := newTestCluster(ctx, re, opt)
	stores := newTestStores(5, "2.0.0")
	for _, s := range stores {
		re.NoError(tc.setStore(s))
	}
	re.Len(tc.getUpTikvStores(), 5)
	// Case1: big region.
	{
		body := `{ "coprocessor": {
        "split-region-on-table": false,
        "batch-split-limit": 2,
        "region-max-size": "15GiB",
        "region-split-size": "10GiB",
        "region-max-keys": 144000000,
        "region-split-keys": 96000000,
        "consistency-check-method": "mvcc",
        "perf-level": 2
    	}}`
		var config sc.StoreConfig
		re.NoError(json.Unmarshal([]byte(body), &config))
		tc.updateStoreConfig(opt.GetStoreConfig(), &config)
		re.Equal(uint64(144000000), opt.GetRegionMaxKeys())
		re.Equal(uint64(96000000), opt.GetRegionSplitKeys())
		re.Equal(uint64(15*units.GiB/units.MiB), opt.GetRegionMaxSize())
		re.Equal(uint64(10*units.GiB/units.MiB), opt.GetRegionSplitSize())
	}
	// Case2: empty config.
	{
		body := `{}`
		var config sc.StoreConfig
		re.NoError(json.Unmarshal([]byte(body), &config))
		tc.updateStoreConfig(opt.GetStoreConfig(), &config)
		re.Equal(uint64(1440000), opt.GetRegionMaxKeys())
		re.Equal(uint64(960000), opt.GetRegionSplitKeys())
		re.Equal(uint64(144), opt.GetRegionMaxSize())
		re.Equal(uint64(96), opt.GetRegionSplitSize())
	}
	// Case3: raft-kv2 config.
	{
		body := `{ "coprocessor": {
		"split-region-on-table":false,
		"batch-split-limit":10,
		"region-max-size":"384MiB",
		"region-split-size":"256MiB",
		"region-max-keys":3840000,
		"region-split-keys":2560000,
		"consistency-check-method":"mvcc",
		"enable-region-bucket":true,
		"region-bucket-size":"96MiB",
		"region-size-threshold-for-approximate":"384MiB",
		"region-bucket-merge-size-ratio":0.33
		},
		"storage":{
			"engine":"raft-kv2"
		}}`
		var config sc.StoreConfig
		re.NoError(json.Unmarshal([]byte(body), &config))
		tc.updateStoreConfig(opt.GetStoreConfig(), &config)
		re.Equal(uint64(96), opt.GetRegionBucketSize())
		re.True(opt.IsRaftKV2())
	}
}

func TestSyncConfigContext(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	tc := newTestCluster(ctx, re, opt)
	tc.httpClient = &http.Client{}

	server := httptest.NewServer(http.HandlerFunc(func(res http.ResponseWriter, req *http.Request) {
		// Use the request context to handle cancellation
		ctx := req.Context()
		select {
		case <-time.After(time.Second * 100):
			// This should not happen in normal test execution
		case <-ctx.Done():
			// Client cancelled the request, return immediately
			return
		}

		cfg := &sc.StoreConfig{}
		b, err := json.Marshal(cfg)
		if err != nil {
			res.WriteHeader(http.StatusInternalServerError)
			fmt.Fprintf(res, "failed setting up test server: %s", err)
			return
		}

		res.WriteHeader(http.StatusOK)
		res.Write(b)
	}))
	defer server.Close()
	stores := newTestStores(1, "2.0.0")
	for _, s := range stores {
		re.NoError(tc.setStore(s))
	}
	// trip schema header
	now := time.Now()
	stores[0].GetMeta().StatusAddress = server.URL[7:]
	synced, switchRaftV2, needPersist := tc.syncStoreConfig(tc.GetStores())
	re.False(synced)
	re.False(switchRaftV2)
	re.False(needPersist)
	re.Less(time.Since(now), clientTimeout*2)
}

func TestStoreConfigSyncRetainsStoresAcrossFailures(t *testing.T) {
	re := require.New(t)
	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	tc := newTestCluster(t.Context(), re, opt)

	unavailable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "store unavailable", http.StatusServiceUnavailable)
	}))
	defer unavailable.Close()

	var available atomic.Bool
	available.Store(true)
	fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !available.Load() {
			http.Error(w, "store unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("{}"))
	}))
	defer fallback.Close()
	tc.httpClient = fallback.Client()

	stores := newTestStores(2, "2.0.0")
	stores[0].GetMeta().StatusAddress = unavailable.Listener.Addr().String()
	stores[1].GetMeta().StatusAddress = fallback.Listener.Addr().String()

	synced, _, _ := tc.syncStoreConfig(stores)
	re.True(synced)

	// The worker reuses this slice after a successful fallback.
	available.Store(false)
	re.NotPanics(func() {
		synced, _, _ = tc.syncStoreConfig(stores)
	})
	re.False(synced)

	available.Store(true)
	synced, _, _ = tc.syncStoreConfig(stores)
	re.True(synced)
}

func TestStoreConfigSync(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	tc := newTestCluster(ctx, re, opt)
	stores := newTestStores(5, "2.0.0")
	for _, s := range stores {
		re.NoError(tc.setStore(s))
	}
	re.Len(tc.getUpTikvStores(), 5)

	re.Equal(uint64(144), tc.GetStoreConfig().GetRegionMaxSize())
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/cluster/mockFetchStoreConfigFromTiKV", `return("10MiB")`))
	// switchRaftV2 will be true.
	synced, switchRaftV2, needPersist := tc.syncStoreConfig(tc.GetStores())
	re.True(synced)
	re.True(switchRaftV2)
	re.True(needPersist)
	re.EqualValues(512, tc.opt.GetMaxMovableHotPeerSize())
	re.Equal(uint64(10), tc.GetStoreConfig().GetRegionMaxSize())
	// switchRaftV2 will be false this time.
	synced, switchRaftV2, needPersist = tc.syncStoreConfig(tc.GetStores())
	re.True(synced)
	re.False(switchRaftV2)
	re.False(needPersist)
	re.Equal(uint64(10), tc.GetStoreConfig().GetRegionMaxSize())
	re.NoError(opt.Persist(tc.GetStorage()))
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/cluster/mockFetchStoreConfigFromTiKV"))

	// Check the persistence of the store config.
	opt = config.NewPersistOptions(&config.Config{})
	re.Empty(opt.GetStoreConfig())
	err = opt.Reload(tc.GetStorage())
	re.NoError(err)
	re.Equal(tc.GetOpts().(*config.PersistOptions).GetStoreConfig(), opt.GetStoreConfig())

	re.Equal("v1", opt.GetScheduleConfig().StoreLimitVersion)
	re.NoError(opt.SwitchRaftV2(tc.GetStorage()))
	re.Equal("v2", opt.GetScheduleConfig().StoreLimitVersion)
}

func TestUpdateStorePendingPeerCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		_, opt, err := newTestScheduleConfig()
		re.NoError(err)
		tc := newTestCluster(ctx, re, opt)
		tc.coordinator = schedule.NewCoordinator(ctx, tc.RaftCluster, nil)
		stores := newTestStores(5, "2.0.0")
		for _, s := range stores {
			re.NoError(tc.setStore(s))
		}
		tc.wg.Add(1)
		go tc.runUpdateStoreStats()
		peers := []*metapb.Peer{
			{
				Id:      2,
				StoreId: 1,
			},
			{
				Id:      3,
				StoreId: 2,
			},
			{
				Id:      3,
				StoreId: 3,
			},
			{
				Id:      4,
				StoreId: 4,
			},
		}
		origin := core.NewRegionInfo(&metapb.Region{Id: 1, Peers: peers[:3]}, peers[0], core.WithPendingPeers(peers[1:3]))
		re.NoError(tc.processRegionHeartbeat(core.ContextTODO(), origin))
		synctest.Sleep(50 * time.Millisecond)
		checkPendingPeerCount([]int{0, 1, 1, 0}, tc.RaftCluster, re)
		newRegion := core.NewRegionInfo(&metapb.Region{Id: 1, Peers: peers[1:]}, peers[1], core.WithPendingPeers(peers[3:4]))
		re.NoError(tc.processRegionHeartbeat(core.ContextTODO(), newRegion))
		synctest.Sleep(50 * time.Millisecond)
		checkPendingPeerCount([]int{0, 0, 0, 1}, tc.RaftCluster, re)
	})
}

func TestCalculateStoreSize1(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cfg := opt.GetReplicationConfig()
	cfg.EnablePlacementRules = true
	opt.SetReplicationConfig(cfg)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
	cluster.regionStats = statistics.NewRegionStatistics(
		cluster.GetBasicCluster(),
		cluster.GetOpts(),
		cluster.ruleManager)

	// Put 10 stores.
	for i, store := range newTestStores(10, "6.0.0") {
		var labels []*metapb.StoreLabel
		switch i % 3 {
		case 0:
			// zone 1 has 1, 4, 7, 10
			labels = append(labels, &metapb.StoreLabel{Key: "zone", Value: "zone1"})
		case 1:
			// zone 2 has 2, 5, 8
			labels = append(labels, &metapb.StoreLabel{Key: "zone", Value: "zone2"})
		default:
			// zone 3 has 3, 6, 9
			labels = append(labels, &metapb.StoreLabel{Key: "zone", Value: "zone3"})
		}
		labels = append(labels, []*metapb.StoreLabel{
			{
				Key:   "rack",
				Value: fmt.Sprintf("rack-%d", i%2+1),
			},
			{
				Key:   "host",
				Value: fmt.Sprintf("host-%d", i),
			},
		}...)
		s := store.Clone(core.SetStoreLabels(labels))
		re.NoError(cluster.PutMetaStore(s.GetMeta()))
	}

	err = cluster.ruleManager.SetRule(
		&placement.Rule{GroupID: placement.DefaultGroupID, ID: "zone1", StartKey: []byte(""), EndKey: []byte(""), Role: placement.Voter, Count: 2,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "zone", Op: "in", Values: []string{"zone1"}},
			},
			LocationLabels: []string{"rack", "host"}},
	)
	re.NoError(err)

	err = cluster.ruleManager.SetRule(
		&placement.Rule{GroupID: placement.DefaultGroupID, ID: "zone2", StartKey: []byte(""), EndKey: []byte(""), Role: placement.Voter, Count: 2,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "zone", Op: "in", Values: []string{"zone2"}},
			},
			LocationLabels: []string{"rack", "host"}},
	)
	re.NoError(err)

	err = cluster.ruleManager.SetRule(
		&placement.Rule{GroupID: placement.DefaultGroupID, ID: "zone3", StartKey: []byte(""), EndKey: []byte(""), Role: placement.Follower, Count: 1,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "zone", Op: "in", Values: []string{"zone3"}},
			},
			LocationLabels: []string{"rack", "host"}},
	)
	re.NoError(err)
	err = cluster.ruleManager.DeleteRule(placement.DefaultGroupID, placement.DefaultRuleID)
	re.NoError(err)

	regions := newTestRegions(100, 10, 5)
	for _, region := range regions {
		re.NoError(cluster.putRegion(region))
	}

	stores := cluster.GetStores()
	store := cluster.GetStore(1)
	kr := keyutil.NewKeyRange("", "")
	regionSizes := newRegionSizeCache(cluster.GetRegionSizeByRange)
	// 100 * 100 * 2 (placement rule) / 4 (host) * 0.9 = 4500
	re.Equal(4500.0, cluster.getThreshold(stores, store, &kr, regionSizes))

	cluster.opt.SetPlacementRuleEnabled(false)
	cluster.opt.SetLocationLabels([]string{"zone", "rack", "host"})
	regionSizes = newRegionSizeCache(cluster.GetRegionSizeByRange)
	// 30000 (total region size) / 3 (zone) / 4 (host) * 0.9 = 2250
	re.Equal(2250.0, cluster.getThreshold(stores, store, &kr, regionSizes))
}

func TestRegionSizeCacheAcrossStoresAndRules(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cfg := opt.GetReplicationConfig()
	cfg.EnablePlacementRules = true
	opt.SetReplicationConfig(cfg)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())

	for _, store := range newTestStores(2, "6.0.0") {
		re.NoError(cluster.PutMetaStore(store.GetMeta()))
	}
	re.NoError(cluster.ruleManager.SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      "learner",
		Role:    placement.Learner,
		Count:   1,
	}))

	kr := keyutil.NewKeyRange("a", "m")
	otherKR := keyutil.NewKeyRange("m", "z")
	re.Len(cluster.ruleManager.GetRulesForApplyRange(kr.StartKey, kr.EndKey), 2)
	loadCounts := make(map[regionSizeCacheKey]int)
	loader := func(startKey, endKey []byte) int64 {
		key := regionSizeCacheKey{startKey: string(startKey), endKey: string(endKey)}
		loadCounts[key]++
		switch key {
		case regionSizeCacheKey{startKey: "a", endKey: "m"}:
			return 100
		case regionSizeCacheKey{startKey: "m", endKey: "z"}:
			return 200
		default:
			re.FailNow("unexpected range", "start-key: %q, end-key: %q", startKey, endKey)
			return 0
		}
	}
	regionSizes := newRegionSizeCache(loader)

	stores := cluster.GetStores()
	threshold1 := cluster.getThreshold(stores, cluster.GetStore(1), &kr, regionSizes)
	threshold2 := cluster.getThreshold(stores, cluster.GetStore(2), &kr, regionSizes)
	// (100 * 3 replicas / 2 stores + 100 * 1 learner / 2 stores) * 0.9 = 180.
	re.Equal(180.0, threshold1)
	re.Equal(180.0, threshold2)
	re.Equal(1, loadCounts[regionSizeCacheKey{startKey: "a", endKey: "m"}])

	// A different range is loaded separately, then shared by all rules.
	re.Equal(360.0, cluster.getThreshold(stores, cluster.GetStore(1), &otherKR, regionSizes))
	re.Equal(1, loadCounts[regionSizeCacheKey{startKey: "m", endKey: "z"}])

	nextRoundRegionSizes := newRegionSizeCache(loader)
	re.Equal(threshold1, cluster.getThreshold(stores, cluster.GetStore(1), &kr, nextRoundRegionSizes))
	re.Equal(2, loadCounts[regionSizeCacheKey{startKey: "a", endKey: "m"}])
}

func TestCalculateRangeLogRedact(t *testing.T) {
	for _, mode := range []struct {
		name string
		typ  logutil.RedactInfoLogType
	}{
		{"off", logutil.RedactInfoLogOFF},
		{"on", logutil.RedactInfoLogON},
		{"marker", logutil.RedactInfoLogMarker},
	} {
		t.Run(mode.name, func(t *testing.T) {
			re := require.New(t)
			manager := placement.NewRuleManager(context.Background(), storage.NewStorageWithMemoryBackend(), nil, mockconfig.NewTestOptions())
			re.NoError(manager.Initialize(1, nil, "", false))
			rule := &placement.Rule{
				GroupID: placement.DefaultGroupID, ID: "range", Index: 1, Override: true,
				StartKeyHex: "6161", EndKeyHex: "7a7a", Role: placement.Voter, Count: 1,
			}
			re.NoError(manager.SetRule(rule))
			cluster := &RaftCluster{ruleManager: manager}
			store := core.NewStoreInfo(&metapb.Store{Id: 1})
			regionSizes := newRegionSizeCache(func(startKey, endKey []byte) int64 {
				re.Equal([]byte("ab"), startKey)
				re.Equal([]byte("zy"), endKey)
				return 100
			})

			fname := testutil.InitTempFileLogger(t, "debug")
			var (
				lg    *zap.Logger
				props *log.ZapProperties
			)
			re.NoError(logutil.SetupLogger(&log.Config{}, &lg, &props, mode.typ))
			t.Cleanup(func() {
				re.NoError(logutil.SetupLogger(&log.Config{}, &lg, &props, logutil.RedactInfoLogOFF))
			})
			// Use a subrange so unredacted rule boundaries cannot hide behind range fields.
			re.Equal(100.0, cluster.calculateRange([]*core.StoreInfo{store}, store, []byte("ab"), []byte("zy"), regionSizes))

			output, err := os.ReadFile(fname)
			re.NoError(err)
			re.Contains(string(output), "calculate range result")
			if mode.typ == logutil.RedactInfoLogON {
				re.Contains(string(output), "[rule=?]")
				re.NotContains(string(output), rule.StartKeyHex)
				re.NotContains(string(output), rule.EndKeyHex)
			} else {
				re.Contains(string(output), rule.StartKeyHex)
				re.Contains(string(output), rule.EndKeyHex)
				if mode.typ == logutil.RedactInfoLogMarker {
					re.Contains(string(output), `[rule="‹{`)
				}
			}
			re.Equal("6161", rule.StartKeyHex)
			re.Equal("7a7a", rule.EndKeyHex)
		})
	}
}

func TestPreparingRegionSizeLazilyStartsSizeTree(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cluster := &RaftCluster{ctx: ctx, BasicCluster: core.NewBasicCluster()}
	defer cluster.StopRegionSizeTree()
	peer := &metapb.Peer{Id: 1, StoreId: 1}
	region := core.NewRegionInfo(&metapb.Region{
		Id:       1,
		StartKey: []byte("a"),
		EndKey:   []byte("z"),
		Peers:    []*metapb.Peer{peer},
	}, peer, core.SetApproximateSize(10))
	cluster.PutRegion(region)
	rootSizes := newRegionSizeCache(cluster.GetRegionSizeByRange)
	_, ready := cluster.GetRegionSizeByRangeFromSizeTree([]byte("a"), []byte("z"))
	re.False(ready)
	result := cluster.getPreparingRegionSize(nil, nil, rootSizes)
	re.Equal(int64(10), result.size)
	re.True(result.available)
	re.False(result.needsConfirmation)
	_, ready = cluster.GetRegionSizeByRangeFromSizeTree([]byte("a"), []byte("z"))
	re.False(ready)

	// The first bounded query starts the index and defers the decision instead of
	// scanning the root tree while the full rebuild is doing the same work.
	result = cluster.getPreparingRegionSize([]byte("a"), []byte("z"), rootSizes)
	re.False(result.available)
	re.Eventually(func() bool {
		_, ready := cluster.GetRegionSizeByRangeFromSizeTree([]byte("a"), []byte("z"))
		return ready
	}, 5*time.Second, 10*time.Millisecond)

	updated := region.Clone(core.SetApproximateSize(40))
	_, err := cluster.CheckAndPutRootTree(core.ContextTODO(), updated)
	re.NoError(err)
	re.Equal(int64(40), cluster.GetRegionSizeByRange(nil, nil))
	rootSizes = newRegionSizeCache(cluster.GetRegionSizeByRange)
	result = cluster.getPreparingRegionSize(nil, nil, rootSizes)
	re.Equal(int64(40), result.size)
	re.True(result.available)
	re.False(result.needsConfirmation)
	re.Eventually(func() bool {
		result := cluster.getPreparingRegionSize([]byte("a"), []byte("z"), rootSizes)
		return result.size == 40 && result.available && result.needsConfirmation
	}, 5*time.Second, 10*time.Millisecond)
}

func TestPreparingRegionSizeDoesNotFallbackWhileIndexBuilds(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cluster := &RaftCluster{ctx: ctx, BasicCluster: core.NewBasicCluster()}
	defer cluster.StopRegionSizeTree()
	cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
		Id:       1,
		StartKey: []byte("a"),
		EndKey:   []byte("z"),
	}, nil, core.SetApproximateSize(10)))

	loadCount := 0
	rootSizes := newRegionSizeCache(func(startKey, endKey []byte) int64 {
		loadCount++
		return cluster.GetRegionSizeByRange(startKey, endKey)
	})
	approxSizes := newRegionSizeCacheWithResult(func(startKey, endKey []byte) regionSizeCacheValue {
		return cluster.getPreparingRegionSize(startKey, endKey, rootSizes)
	})

	// A canceled context keeps the lazy index unready. The approximate lookup
	// must not scan the root while an initial rebuild would normally be running.
	result := approxSizes.getRegionSizeResult([]byte("a"), []byte("z"))
	re.False(result.available)
	re.False(result.needsConfirmation)
	re.Zero(loadCount)
}

func TestCheckStoreOnlyConfirmsAsyncPreparingThresholdWithRootTree(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	opt.SetPlacementRuleEnabled(true)
	opt.SetMaxReplicas(1)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	re.NoError(cluster.ruleManager.SetRule(&placement.Rule{
		GroupID:     placement.DefaultGroupID,
		ID:          "bounded",
		StartKeyHex: "00",
		EndKeyHex:   "ff",
		Role:        placement.Voter,
		Count:       1,
	}))
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
	cluster.SetPrepared()
	cluster.progressManager = progress.NewManager(cluster.GetCoordinator().GetCheckerController(),
		nodeStateCheckJobInterval)

	const confirmedStoreCount = 50
	now := time.Now()
	// Keep one additional Preparing store below the approximate threshold so it
	// can verify that the next check round reloads root sizes.
	stores := newTestStores(confirmedStoreCount+2, "8.5.0")
	for i, store := range stores {
		if i <= confirmedStoreCount {
			store = store.Clone(
				core.SetNodeState(metapb.NodeState_Preparing),
				core.SetStoreStartTime(now.Unix()),
			)
		}
		re.NoError(cluster.PutMetaStore(store.GetMeta()))
		regionSize := int64(15)
		if i == confirmedStoreCount {
			regionSize = 5
		}
		cluster.PutStore(cluster.GetStore(store.GetID()).Clone(
			core.SetLastHeartbeatTS(now),
			core.SetRegionCount(10),
			core.SetRegionSize(regionSize),
		))
	}

	for i := range core.InitClusterRegionThreshold {
		peer := &metapb.Peer{Id: uint64(i + 1), StoreId: stores[len(stores)-1].GetID()}
		region := core.NewRegionInfo(&metapb.Region{
			Id:       uint64(i + 1),
			StartKey: []byte(fmt.Sprintf("%04d", i)),
			EndKey:   []byte(fmt.Sprintf("%04d", i+1)),
			Peers:    []*metapb.Peer{peer},
		}, peer, core.SetApproximateSize(3))
		cluster.PutRegion(region)
	}

	loadedRanges := make(map[regionSizeCacheKey]int)
	staleSizes := newRegionSizeCacheWithResult(func(startKey, endKey []byte) regionSizeCacheValue {
		key := regionSizeCacheKey{startKey: string(startKey), endKey: string(endKey)}
		loadedRanges[key]++
		size := int64(0)
		if key == (regionSizeCacheKey{startKey: "\x00", endKey: "\xff"}) {
			size = 300
		}
		return regionSizeCacheValue{size: size, available: true, needsConfirmation: true}
	})
	rootLoadedRanges := make(map[regionSizeCacheKey]int)
	rootSizes := newRegionSizeCache(func(startKey, endKey []byte) int64 {
		key := regionSizeCacheKey{startKey: string(startKey), endKey: string(endKey)}
		rootLoadedRanges[key]++
		return cluster.GetRegionSizeByRange(startKey, endKey)
	})

	// An unavailable lazy index defers both the state decision and this round's
	// progress sample instead of treating an unknown threshold as zero.
	unavailableSizes := newRegionSizeCacheWithResult(func([]byte, []byte) regionSizeCacheValue {
		return regionSizeCacheValue{}
	})
	cluster.checkStore(stores[0].GetID(), unavailableSizes, rootSizes)
	re.Equal(metapb.NodeState_Preparing, cluster.GetStore(stores[0].GetID()).GetNodeState())
	re.Nil(cluster.progressManager.GetProgressByStoreID(stores[0].GetID()))

	// Both the default and bounded rules contribute. All 50 candidates share
	// the same root cache, so each placement interval is scanned only once.
	for i := range confirmedStoreCount {
		cluster.checkStore(stores[i].GetID(), staleSizes, rootSizes)
		re.Equal(metapb.NodeState_Serving, cluster.GetStore(stores[i].GetID()).GetNodeState())
	}
	re.Len(rootLoadedRanges, 3)
	for _, count := range rootLoadedRanges {
		re.Equal(1, count)
	}
	re.Len(loadedRanges, 3)
	for _, count := range loadedRanges {
		re.Equal(1, count)
	}

	// Grow the authoritative range to 600 while the asynchronous value remains
	// 300. The next round uses a new root cache and keeps the remaining store in
	// Preparing because its current size is below the refreshed threshold.
	region := cluster.GetRegion(1).Clone(core.SetApproximateSize(303))
	cluster.PutRegion(region)
	remainingStoreID := stores[confirmedStoreCount].GetID()
	cluster.PutStore(cluster.GetStore(remainingStoreID).Clone(core.SetRegionSize(15)))
	nextRoundRootLoadedRanges := make(map[regionSizeCacheKey]int)
	nextRoundRootSizes := newRegionSizeCache(func(startKey, endKey []byte) int64 {
		key := regionSizeCacheKey{startKey: string(startKey), endKey: string(endKey)}
		nextRoundRootLoadedRanges[key]++
		return cluster.GetRegionSizeByRange(startKey, endKey)
	})
	cluster.checkStore(remainingStoreID, staleSizes, nextRoundRootSizes)
	re.Equal(metapb.NodeState_Preparing, cluster.GetStore(remainingStoreID).GetNodeState())
	re.Len(nextRoundRootLoadedRanges, 3)
	for _, count := range nextRoundRootLoadedRanges {
		re.Equal(1, count)
	}
	re.Zero(loadedRanges[regionSizeCacheKey{}])

	// The same stale value marked exact skips root confirmation and is used
	// directly, proving confirmation is limited to asynchronous results.
	exactSizes := newRegionSizeCache(func(startKey, endKey []byte) int64 {
		if string(startKey) == "\x00" && string(endKey) == "\xff" {
			return 300
		}
		return 0
	})
	cluster.checkStore(remainingStoreID, exactSizes, nextRoundRootSizes)
	re.Equal(metapb.NodeState_Serving, cluster.GetStore(remainingStoreID).GetNodeState())
}

func TestClusterMetricsCollectRegionSizeTreeInIndependentSchedulingMode(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cluster := &RaftCluster{BasicCluster: core.NewBasicCluster()}
	cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
		Id:       1,
		StartKey: []byte("a"),
		EndKey:   []byte("z"),
	}, nil, core.SetApproximateSize(10)))
	cluster.StartRegionSizeTree(ctx)
	t.Cleanup(cluster.StopRegionSizeTree)
	require.Eventually(t, func() bool {
		_, ready := cluster.GetRegionSizeByRangeFromSizeTree([]byte("a"), []byte("z"))
		return ready
	}, 5*time.Second, 10*time.Millisecond)

	cluster.SetServiceIndependent(mcsconstant.SchedulingServiceName)
	cluster.collectMetrics()
	require.NoError(t, prometheus_testutil.GatherAndCompare(
		prometheus.DefaultGatherer,
		strings.NewReader(`# HELP pd_core_region_size_tree_ready Whether the eventually consistent Region size tree is ready for queries.
# TYPE pd_core_region_size_tree_ready gauge
pd_core_region_size_tree_ready 1
`),
		"pd_core_region_size_tree_ready",
	))
}

func TestStatsRegions(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	tc := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	count := 10000
	regions := newTestRegions(uint64(count), 3, 3)
	for _, region := range regions {
		err = tc.putRegion(region)
		re.NoError(err)
	}

	stats := tc.GetRegionStatsByRange([]byte(""), []byte(""))
	re.Equal(count, stats.Count)
	stats = tc.GetHotRegionStatusByRange([]byte(""), []byte(""), "tikv")
	re.Equal(count, stats.Count)

	midKey := regions[count/2].GetStartKey()
	stats = tc.GetRegionStatsByRange(midKey, []byte(""))
	re.Equal(count/2, stats.Count)
	stats = tc.GetHotRegionStatusByRange(midKey, []byte(""), "tikv")
	re.Equal(count/2, stats.Count)
}

func TestCalculateStoreSize2(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cfg := opt.GetReplicationConfig()
	cfg.EnablePlacementRules = true
	opt.SetReplicationConfig(cfg)
	opt.SetMaxReplicas(3)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
	cluster.regionStats = statistics.NewRegionStatistics(
		cluster.GetBasicCluster(),
		cluster.GetOpts(),
		cluster.ruleManager)

	// Put 10 stores.
	for i, store := range newTestStores(10, "6.0.0") {
		var labels []*metapb.StoreLabel
		if i%2 == 0 {
			// dc 1 has 1, 3, 5, 7, 9
			labels = append(labels, &metapb.StoreLabel{Key: "dc", Value: "dc1"})
			if i%4 == 0 {
				labels = append(labels, &metapb.StoreLabel{Key: "logic", Value: "logic1"})
			} else {
				labels = append(labels, &metapb.StoreLabel{Key: "logic", Value: "logic2"})
			}
		} else {
			// dc 2 has 2, 4, 6, 8, 10
			labels = append(labels, &metapb.StoreLabel{Key: "dc", Value: "dc2"})
			if i%3 == 0 {
				labels = append(labels, &metapb.StoreLabel{Key: "logic", Value: "logic3"})
			} else {
				labels = append(labels, &metapb.StoreLabel{Key: "logic", Value: "logic4"})
			}
		}
		labels = append(labels, []*metapb.StoreLabel{{Key: "rack", Value: "r1"}, {Key: "host", Value: "h1"}}...)
		s := store.Clone(core.SetStoreLabels(labels))
		re.NoError(cluster.PutMetaStore(s.GetMeta()))
	}

	err = cluster.ruleManager.SetRule(
		&placement.Rule{GroupID: placement.DefaultGroupID, ID: "dc1", StartKey: []byte(""), EndKey: []byte(""), Role: placement.Voter, Count: 2,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "dc", Op: "in", Values: []string{"dc1"}},
			},
			LocationLabels: []string{"dc", "logic", "rack", "host"}},
	)
	re.NoError(err)

	err = cluster.ruleManager.SetRule(
		&placement.Rule{GroupID: placement.DefaultGroupID, ID: "logic3", StartKey: []byte(""), EndKey: []byte(""), Role: placement.Voter, Count: 1,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "logic", Op: "in", Values: []string{"logic3"}},
			},
			LocationLabels: []string{"dc", "logic", "rack", "host"}},
	)
	re.NoError(err)

	err = cluster.ruleManager.SetRule(
		&placement.Rule{GroupID: placement.DefaultGroupID, ID: "logic4", StartKey: []byte(""), EndKey: []byte(""), Role: placement.Learner, Count: 1,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "logic", Op: "in", Values: []string{"logic4"}},
			},
			LocationLabels: []string{"dc", "logic", "rack", "host"}},
	)
	re.NoError(err)
	err = cluster.ruleManager.DeleteRule(placement.DefaultGroupID, placement.DefaultRuleID)
	re.NoError(err)

	regions := newTestRegions(100, 10, 5)
	for _, region := range regions {
		re.NoError(cluster.putRegion(region))
	}

	stores := cluster.GetStores()
	store := cluster.GetStore(1)
	kr := keyutil.NewKeyRange("", "")
	regionSizes := newRegionSizeCache(cluster.GetRegionSizeByRange)
	// 100 * 100 * 4 (total region size) / 2 (dc) / 2 (logic) / 3 (host) * 0.9 = 3000
	re.Equal(3000.0, cluster.getThreshold(stores, store, &kr, regionSizes))
}

func TestStores(t *testing.T) {
	re := require.New(t)
	n := uint64(10)
	cache := core.NewStoresInfo()
	stores := newTestStores(n, "2.0.0")

	for i, store := range stores {
		id := store.GetID()
		re.Nil(cache.GetStore(id))
		re.Error(cache.PauseLeaderTransfer(id, constant.In))
		cache.PutStore(store)
		re.Equal(store, cache.GetStore(id))
		re.Equal(i+1, cache.GetStoreCount())
		re.NoError(cache.PauseLeaderTransfer(id, constant.In))
		re.False(cache.GetStore(id).AllowLeaderTransferIn())
		cache.ResumeLeaderTransfer(id, constant.In)
		re.True(cache.GetStore(id).AllowLeaderTransferIn())
	}
	re.Equal(int(n), cache.GetStoreCount())

	for _, store := range cache.GetStores() {
		re.Equal(stores[store.GetID()-1], store)
	}
	for _, store := range cache.GetMetaStores() {
		re.Equal(stores[store.GetId()-1].GetMeta(), store)
	}

	re.Equal(int(n), cache.GetStoreCount())
}

func Test(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	n, np := uint64(10), uint64(3)
	regions := newTestRegions(n, n, np)
	_, opts, err := newTestScheduleConfig()
	re.NoError(err)
	tc := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opts, storage.NewStorageWithMemoryBackend())
	cache := tc.BasicCluster

	for i := range n {
		region := regions[i]
		regionKey := fmt.Appendf(nil, "a%20d", i+1)

		re.Nil(cache.GetRegion(i))
		re.Nil(cache.GetRegionByKey(regionKey))
		checkRegions(re, cache, regions[0:i])

		origin, overlaps, rangeChanged := cache.SetRegion(region)
		cache.UpdateSubTree(region, origin, overlaps, rangeChanged)
		checkRegion(re, cache.GetRegion(i), region)
		checkRegion(re, cache.GetRegionByKey(regionKey), region)
		checkRegions(re, cache, regions[0:(i+1)])
		// previous region
		if i == 0 {
			re.Nil(cache.GetPrevRegionByKey(regionKey))
		} else {
			checkRegion(re, cache.GetPrevRegionByKey(regionKey), regions[i-1])
		}
		// Update leader to peer np-1.
		newRegion := region.Clone(core.WithLeader(region.GetPeers()[np-1]))
		regions[i] = newRegion
		origin, overlaps, rangeChanged = cache.SetRegion(newRegion)
		cache.UpdateSubTree(newRegion, origin, overlaps, rangeChanged)
		checkRegion(re, cache.GetRegion(i), newRegion)
		checkRegion(re, cache.GetRegionByKey(regionKey), newRegion)
		checkRegions(re, cache, regions[0:(i+1)])

		cache.RemoveRegion(region)
		cache.RemoveRegionFromSubTree(region)
		re.Nil(cache.GetRegion(i))
		re.Nil(cache.GetRegionByKey(regionKey))
		checkRegions(re, cache, regions[0:i])

		// Reset leader to peer 0.
		newRegion = region.Clone(core.WithLeader(region.GetPeers()[0]))
		regions[i] = newRegion
		origin, overlaps, rangeChanged = cache.SetRegion(newRegion)
		cache.UpdateSubTree(newRegion, origin, overlaps, rangeChanged)
		checkRegion(re, cache.GetRegion(i), newRegion)
		checkRegions(re, cache, regions[0:(i+1)])
		checkRegion(re, cache.GetRegionByKey(regionKey), newRegion)
	}

	pendingFilter := filter.NewRegionPendingFilter()
	downFilter := filter.NewRegionDownFilter()
	for i := range n {
		region := filter.SelectOneRegion(tc.RandLeaderRegions(i, []keyutil.KeyRange{keyutil.NewKeyRange("", "")}), nil, pendingFilter, downFilter)
		re.Equal(i, region.GetLeader().GetStoreId())

		region = filter.SelectOneRegion(tc.RandFollowerRegions(i, []keyutil.KeyRange{keyutil.NewKeyRange("", "")}), nil, pendingFilter, downFilter)
		re.NotEqual(i, region.GetLeader().GetStoreId())

		re.NotNil(region.GetStorePeer(i))
	}

	// check overlaps
	// clone it otherwise there are two items with the same key in the tree
	overlapRegion := regions[n-1].Clone(core.WithStartKey(regions[n-2].GetStartKey()))
	origin, overlaps, rangeChanged := cache.SetRegion(overlapRegion)
	cache.UpdateSubTree(overlapRegion, origin, overlaps, rangeChanged)
	re.Nil(cache.GetRegion(n - 2))
	re.NotNil(cache.GetRegion(n - 1))

	// All regions will be filtered out if they have pending peers.
	for i := range n {
		for range cache.GetStoreLeaderCount(i) {
			region := filter.SelectOneRegion(tc.RandLeaderRegions(i, []keyutil.KeyRange{keyutil.NewKeyRange("", "")}), nil, pendingFilter, downFilter)
			newRegion := region.Clone(core.WithPendingPeers(region.GetPeers()))
			origin, overlaps, rangeChanged = cache.SetRegion(newRegion)
			cache.UpdateSubTree(newRegion, origin, overlaps, rangeChanged)
		}
		re.Nil(filter.SelectOneRegion(tc.RandLeaderRegions(i, []keyutil.KeyRange{keyutil.NewKeyRange("", "")}), nil, pendingFilter, downFilter))
	}
	for i := range n {
		re.Nil(filter.SelectOneRegion(tc.RandFollowerRegions(i, []keyutil.KeyRange{keyutil.NewKeyRange("", "")}), nil, pendingFilter, downFilter))
	}
}

func TestCheckStaleRegion(t *testing.T) {
	re := require.New(t)

	// (0, 0) v.s. (0, 0)
	region := core.NewTestRegionInfo(1, 1, []byte{}, []byte{})
	origin := core.NewTestRegionInfo(1, 1, []byte{}, []byte{})
	re.NoError(checkStaleRegion(region.GetMeta(), origin.GetMeta()))
	re.NoError(checkStaleRegion(origin.GetMeta(), region.GetMeta()))

	// (1, 0) v.s. (0, 0)
	region.GetRegionEpoch().Version++
	re.NoError(checkStaleRegion(origin.GetMeta(), region.GetMeta()))
	re.Error(checkStaleRegion(region.GetMeta(), origin.GetMeta()))

	// (1, 1) v.s. (0, 0)
	region.GetRegionEpoch().ConfVer++
	re.NoError(checkStaleRegion(origin.GetMeta(), region.GetMeta()))
	re.Error(checkStaleRegion(region.GetMeta(), origin.GetMeta()))

	// (0, 1) v.s. (0, 0)
	region.GetRegionEpoch().Version--
	re.NoError(checkStaleRegion(origin.GetMeta(), region.GetMeta()))
	re.Error(checkStaleRegion(region.GetMeta(), origin.GetMeta()))
}

func TestAwakenStore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		_, opt, err := newTestScheduleConfig()
		re.NoError(err)
		cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
		n := uint64(3)
		stores := newTestStores(n, "6.5.0")
		re.True(stores[0].NeedAwakenStore())
		for _, store := range stores {
			re.NoError(cluster.PutMetaStore(store.GetMeta()))
		}
		for i := uint64(1); i <= n; i++ {
			re.False(cluster.slowStat.ExistsSlowStores())
			needAwaken, _ := cluster.NeedAwakenAllRegionsInStore(i)
			re.False(needAwaken)
		}

		now := time.Now()
		store4 := stores[0].Clone(core.SetLastHeartbeatTS(now), core.SetLastAwakenTime(now.Add(-11*time.Minute)))
		re.NoError(cluster.setStore(store4))
		store1 := cluster.GetStore(1)
		re.True(store1.NeedAwakenStore())

		// Test slowStore heartbeat by marking Store-1 already slow.
		slowStoreReq := &pdpb.StoreHeartbeatRequest{}
		slowStoreResp := &pdpb.StoreHeartbeatResponse{}
		slowStoreReq.Stats = &pdpb.StoreStats{
			StoreId:     1,
			RegionCount: 1,
			Interval: &pdpb.TimeInterval{
				StartTimestamp: 0,
				EndTimestamp:   10,
			},
			PeerStats: []*pdpb.PeerStat{},
			SlowScore: 80,
		}
		re.NoError(cluster.HandleStoreHeartbeat(slowStoreReq, slowStoreResp))
		synctest.Sleep(20 * time.Millisecond)
		re.True(cluster.slowStat.ExistsSlowStores())
		{
			// Store 1 cannot be awaken.
			needAwaken, _ := cluster.NeedAwakenAllRegionsInStore(1)
			re.False(needAwaken)
		}
		{
			// Other stores can be awaken.
			needAwaken, _ := cluster.NeedAwakenAllRegionsInStore(2)
			re.True(needAwaken)
		}
	})
}

func TestUpdateAndDeleteLabel(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	stores := newTestStores(1, "6.5.1")
	for _, store := range stores {
		re.NoError(cluster.PutMetaStore(store.GetMeta()))
	}
	re.Empty(cluster.GetStore(1).GetLabels())
	// Update label.
	err = cluster.UpdateStoreLabels(
		1,
		[]*metapb.StoreLabel{
			{Key: "zone", Value: "zone1"},
			{Key: "host", Value: "host1"},
		},
		false,
	)
	re.NoError(err)
	re.Equal(
		[]*metapb.StoreLabel{
			{Key: "zone", Value: "zone1"},
			{Key: "host", Value: "host1"},
		},
		cluster.GetStore(1).GetLabels(),
	)
	// Update label again.
	err = cluster.UpdateStoreLabels(
		1,
		[]*metapb.StoreLabel{
			{Key: "mode", Value: "readonly"},
		},
		false,
	)
	re.NoError(err)
	// Update label with empty value.
	err = cluster.UpdateStoreLabels(
		1,
		[]*metapb.StoreLabel{},
		false,
	)
	re.NoError(err)
	re.Equal(
		[]*metapb.StoreLabel{
			{Key: "zone", Value: "zone1"},
			{Key: "host", Value: "host1"},
			{Key: "mode", Value: "readonly"},
		},
		cluster.GetStore(1).GetLabels(),
	)
	// Delete label.
	err = cluster.DeleteStoreLabel(1, "mode")
	re.NoError(err)
	re.Equal(
		[]*metapb.StoreLabel{
			{Key: "zone", Value: "zone1"},
			{Key: "host", Value: "host1"},
		},
		cluster.GetStore(1).GetLabels(),
	)
	// Delete a non-exist label.
	err = cluster.DeleteStoreLabel(1, "mode")
	re.Error(err)
	re.Equal(
		[]*metapb.StoreLabel{
			{Key: "zone", Value: "zone1"},
			{Key: "host", Value: "host1"},
		},
		cluster.GetStore(1).GetLabels(),
	)
	// Update label without force.
	err = cluster.UpdateStoreLabels(
		1,
		[]*metapb.StoreLabel{},
		false,
	)
	re.NoError(err)
	re.Equal(
		[]*metapb.StoreLabel{
			{Key: "zone", Value: "zone1"},
			{Key: "host", Value: "host1"},
		},
		cluster.GetStore(1).GetLabels(),
	)
	// Update label with force.
	err = cluster.UpdateStoreLabels(
		1,
		[]*metapb.StoreLabel{},
		true,
	)
	re.NoError(err)
	re.Empty(cluster.GetStore(1).GetLabels())
	// Update label first and then reboot the store.
	err = cluster.UpdateStoreLabels(
		1,
		[]*metapb.StoreLabel{{Key: "mode", Value: "readonly"}},
		false,
	)
	re.NoError(err)
	re.Equal([]*metapb.StoreLabel{{Key: "mode", Value: "readonly"}}, cluster.GetStore(1).GetLabels())
	// Mock the store doesn't have any label configured.
	newStore := typeutil.DeepClone(cluster.GetStore(1).GetMeta(), core.StoreFactory)
	newStore.Labels = nil
	// Store rebooting will call PutStore.
	err = cluster.PutMetaStore(newStore)
	re.NoError(err)
	// Check the label after rebooting.
	re.Equal([]*metapb.StoreLabel{{Key: "mode", Value: "readonly"}}, cluster.GetStore(1).GetLabels())
}

type testCluster struct {
	*RaftCluster
}

func newTestScheduleConfig() (*sc.ScheduleConfig, *config.PersistOptions, error) {
	schedulers.Register()
	cfg := config.NewConfig()
	cfg.Schedule.TolerantSizeRatio = 5
	if err := cfg.Adjust(nil, false); err != nil {
		return nil, nil, err
	}
	opt := config.NewPersistOptions(cfg)
	opt.SetClusterVersion(versioninfo.MinSupportedVersion(versioninfo.Version2_0))
	return &cfg.Schedule, opt, nil
}

func newTestCluster(ctx context.Context, re *require.Assertions, opt *config.PersistOptions) *testCluster {
	var err error
	rc := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	storage := storage.NewStorageWithMemoryBackend()
	rc.regionLabeler, err = labeler.NewRegionLabeler(ctx, storage, time.Second*5)
	re.NoError(err)

	return &testCluster{RaftCluster: rc}
}

func newTestRaftCluster(
	ctx context.Context,
	id id.Allocator,
	opt *config.PersistOptions,
	s storage.Storage,
) *RaftCluster {
	opt.GetScheduleConfig().EnableHeartbeatConcurrentRunner = false
	rc := &RaftCluster{
		serverCtx:      ctx,
		BasicCluster:   core.NewBasicCluster(),
		storage:        s,
		storeStateLock: syncutil.NewLockGroup(syncutil.WithRemoveEntryOnUnlock(true)),
	}
	err := rc.InitCluster(id, opt, nil, nil)
	if err != nil {
		panic(err)
	}
	rc.ruleManager = placement.NewRuleManager(ctx, storage.NewStorageWithMemoryBackend(), rc, opt)
	if opt.IsPlacementRulesEnabled() {
		err := rc.ruleManager.Initialize(opt.GetMaxReplicas(), opt.GetLocationLabels(), opt.GetIsolationLevel(), false)
		if err != nil {
			panic(err)
		}
	}
	rc.schedulingController = newSchedulingController(rc.ctx, rc.BasicCluster, rc.opt, rc.ruleManager)
	return rc
}

// Create n stores (0..n).
func newTestStores(n uint64, version string) []*core.StoreInfo {
	stores := make([]*core.StoreInfo, 0, n)
	for i := uint64(1); i <= n; i++ {
		store := &metapb.Store{
			Id:            i,
			Address:       fmt.Sprintf("mock://tikv-%d:%d", i, i),
			StatusAddress: fmt.Sprintf("mock://tikv-%d:%d", i, i+1),
			State:         metapb.StoreState_Up,
			Version:       version,
			DeployPath:    getTestDeployPath(i),
			NodeState:     metapb.NodeState_Serving,
		}
		stores = append(stores, core.NewStoreInfo(store))
	}
	return stores
}

// Create n regions (0..n) of m stores (0..m).
// Each region contains np peers, the first peer is the leader.
func newTestRegions(n, m, np uint64) []*core.RegionInfo {
	regions := make([]*core.RegionInfo, 0, n)
	for i := range n {
		peers := make([]*metapb.Peer, 0, np)
		for j := range np {
			peer := &metapb.Peer{
				Id: 100000000 + i*np + j,
			}
			peer.StoreId = (i + j) % m
			peers = append(peers, peer)
		}
		region := &metapb.Region{
			Id:          i,
			Peers:       peers,
			StartKey:    fmt.Appendf(nil, "a%20d", i+1),
			EndKey:      fmt.Appendf(nil, "a%20d", i+2),
			RegionEpoch: &metapb.RegionEpoch{ConfVer: 2, Version: 2},
		}
		regions = append(regions, core.NewRegionInfo(region, peers[0], core.SetApproximateSize(100), core.SetApproximateKeys(1000)))
	}
	return regions
}

func newTestRegionMeta(regionID uint64) *metapb.Region {
	return &metapb.Region{
		Id:          regionID,
		StartKey:    fmt.Appendf(nil, "%20d", regionID),
		EndKey:      fmt.Appendf(nil, "%20d", regionID+1),
		RegionEpoch: &metapb.RegionEpoch{Version: 1, ConfVer: 1},
	}
}

func checkRegion(re *require.Assertions, a *core.RegionInfo, b *core.RegionInfo) {
	re.Equal(b, a)
	re.Equal(b.GetMeta(), a.GetMeta())
	re.Equal(b.GetLeader(), a.GetLeader())
	re.Equal(b.GetPeers(), a.GetPeers())
	if len(a.GetDownPeers()) > 0 || len(b.GetDownPeers()) > 0 {
		re.Equal(b.GetDownPeers(), a.GetDownPeers())
	}
	if len(a.GetPendingPeers()) > 0 || len(b.GetPendingPeers()) > 0 {
		re.Equal(b.GetPendingPeers(), a.GetPendingPeers())
	}
}

func checkRegionsKV(re *require.Assertions, s storage.Storage, regions []*core.RegionInfo) {
	if s != nil {
		for _, region := range regions {
			var meta metapb.Region
			ok, err := s.LoadRegion(region.GetID(), &meta)
			re.True(ok)
			re.NoError(err)
			re.Equal(region.GetMeta(), &meta)
		}
	}
}

func checkRegions(re *require.Assertions, cache *core.BasicCluster, regions []*core.RegionInfo) {
	regionCount := make(map[uint64]int)
	leaderCount := make(map[uint64]int)
	followerCount := make(map[uint64]int)
	witnessCount := make(map[uint64]int)
	for _, region := range regions {
		for _, peer := range region.GetPeers() {
			regionCount[peer.StoreId]++
			if peer.Id == region.GetLeader().Id {
				leaderCount[peer.StoreId]++
				checkRegion(re, cache.GetLeader(peer.StoreId, region), region)
			} else {
				followerCount[peer.StoreId]++
				checkRegion(re, cache.GetFollower(peer.StoreId, region), region)
			}
			if peer.IsWitness {
				witnessCount[peer.StoreId]++
			}
		}
	}

	re.Len(regions, cache.GetTotalRegionCount())
	for id, count := range regionCount {
		re.Equal(count, cache.GetStoreRegionCount(id))
	}
	for id, count := range leaderCount {
		re.Equal(count, cache.GetStoreLeaderCount(id))
	}
	for id, count := range followerCount {
		re.Equal(count, cache.GetStoreFollowerCount(id))
	}
	for id, count := range witnessCount {
		re.Equal(count, cache.GetStoreWitnessCount(id))
	}

	for _, region := range cache.GetRegions() {
		checkRegion(re, region, regions[region.GetID()])
	}
	for _, region := range cache.GetMetaRegions() {
		re.Equal(regions[region.GetId()].GetMeta(), region)
	}
}

func checkPendingPeerCount(expect []int, cluster *RaftCluster, re *require.Assertions) {
	for i, e := range expect {
		s := cluster.GetStore(uint64(i + 1))
		re.Equal(e, s.GetPendingPeerCount())
	}
}

func checkStaleRegion(origin *metapb.Region, region *metapb.Region) error {
	o := origin.GetRegionEpoch()
	e := region.GetRegionEpoch()

	if e.GetVersion() < o.GetVersion() || e.GetConfVer() < o.GetConfVer() {
		return errors.Errorf("region is stale: region %v origin %v", region, origin)
	}

	return nil
}

func (c *testCluster) AllocPeer(storeID uint64) (*metapb.Peer, error) {
	id, _, err := c.AllocID(1)
	if err != nil {
		return nil, err
	}
	return &metapb.Peer{Id: id, StoreId: storeID}, nil
}

func (c *testCluster) addRegionStore(storeID uint64, regionCount int, regionSizes ...uint64) error {
	var regionSize uint64
	if len(regionSizes) == 0 {
		regionSize = uint64(regionCount) * 10
	} else {
		regionSize = regionSizes[0]
	}

	stats := &pdpb.StoreStats{}
	stats.Capacity = 100 * units.GiB
	stats.UsedSize = regionSize * units.MiB
	stats.Available = stats.Capacity - stats.UsedSize
	newStore := core.NewStoreInfo(&metapb.Store{Id: storeID},
		core.SetStoreStats(stats),
		core.SetRegionCount(regionCount),
		core.SetRegionSize(int64(regionSize)),
		core.SetLastHeartbeatTS(time.Now()),
	)

	err := c.SetStoreLimit(storeID, storelimit.AddPeer, 60)
	if err != nil {
		return err
	}
	err = c.SetStoreLimit(storeID, storelimit.RemovePeer, 60)
	if err != nil {
		return err
	}
	c.Lock()
	defer c.Unlock()
	return c.setStore(newStore)
}

func (c *testCluster) addLeaderRegion(regionID uint64, leaderStoreID uint64, followerStoreIDs ...uint64) error {
	region := newTestRegionMeta(regionID)
	leader, err := c.AllocPeer(leaderStoreID)
	if err != nil {
		return err
	}
	region.Peers = []*metapb.Peer{leader}
	for _, followerStoreID := range followerStoreIDs {
		peer, err := c.AllocPeer(followerStoreID)
		if err != nil {
			return err
		}
		region.Peers = append(region.Peers, peer)
	}
	regionInfo := core.NewRegionInfo(region, leader, core.SetApproximateSize(10), core.SetApproximateKeys(10))
	return c.putRegion(regionInfo)
}

func (c *testCluster) updateLeaderCount(storeID uint64, leaderCount int) error {
	store := c.GetStore(storeID)
	newStore := store.Clone(
		core.SetLeaderCount(leaderCount),
		core.SetLeaderSize(int64(leaderCount)*10),
	)
	c.Lock()
	defer c.Unlock()
	return c.setStore(newStore)
}

func (c *testCluster) addLeaderStore(storeID uint64, leaderCount int) error {
	stats := &pdpb.StoreStats{}
	newStore := core.NewStoreInfo(&metapb.Store{Id: storeID},
		core.SetStoreStats(stats),
		core.SetLeaderCount(leaderCount),
		core.SetLeaderSize(int64(leaderCount)*10),
		core.SetLastHeartbeatTS(time.Now()),
	)

	err := c.SetStoreLimit(storeID, storelimit.AddPeer, 60)
	if err != nil {
		return err
	}
	err = c.SetStoreLimit(storeID, storelimit.RemovePeer, 60)
	if err != nil {
		return err
	}
	c.Lock()
	defer c.Unlock()
	return c.setStore(newStore)
}

func (c *testCluster) addLabelsStore(storeID uint64, labels map[string]string) error {
	storeLabels := make([]*metapb.StoreLabel, 0, len(labels))
	for k, v := range labels {
		storeLabels = append(storeLabels, &metapb.StoreLabel{Key: k, Value: v})
	}
	newStore := core.NewStoreInfo(&metapb.Store{Id: storeID, Labels: storeLabels, NodeState: metapb.NodeState_Serving},
		core.SetStoreStats(&pdpb.StoreStats{}),
		core.SetLastHeartbeatTS(time.Now()),
	)
	if err := c.SetStoreLimit(storeID, storelimit.AddPeer, 60); err != nil {
		return err
	}
	if err := c.SetStoreLimit(storeID, storelimit.RemovePeer, 60); err != nil {
		return err
	}
	c.Lock()
	defer c.Unlock()
	return c.setStore(newStore)
}

func (c *testCluster) setStoreDown(storeID uint64) error {
	store := c.GetStore(storeID)
	newStore := store.Clone(
		core.SetStoreState(metapb.StoreState_Up),
		core.SetLastHeartbeatTS(typeutil.ZeroTime),
	)
	c.Lock()
	defer c.Unlock()
	return c.setStore(newStore)
}

func (c *testCluster) setStoreOffline(storeID uint64) error {
	store := c.GetStore(storeID)
	newStore := store.Clone(core.SetStoreState(metapb.StoreState_Offline, false))
	c.Lock()
	defer c.Unlock()
	return c.setStore(newStore)
}

func (c *testCluster) LoadRegion(regionID uint64, followerStoreIDs ...uint64) error {
	//  regions load from etcd will have no leader
	region := newTestRegionMeta(regionID)
	region.Peers = []*metapb.Peer{}
	for _, id := range followerStoreIDs {
		peer, err := c.AllocPeer(id)
		if err != nil {
			return err
		}
		region.Peers = append(region.Peers, peer)
	}
	return c.putRegion(core.NewRegionInfo(region, nil, core.SetSource(core.Storage)))
}

func TestBasic(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(nil, nil, nil, re)
	defer cleanup()
	oc := co.GetOperatorController()

	re.NoError(tc.addLeaderRegion(1, 1))

	op1 := operator.NewTestOperator(1, tc.GetRegion(1).GetRegionEpoch(), operator.OpLeader)
	oc.AddWaitingOperator(op1)
	re.Equal(uint64(1), oc.OperatorCount(operator.OpLeader))
	re.Equal(op1.RegionID(), oc.GetOperator(1).RegionID())

	// Region 1 already has an operator, cannot add another one.
	op2 := operator.NewTestOperator(1, tc.GetRegion(1).GetRegionEpoch(), operator.OpRegion)
	oc.AddWaitingOperator(op2)
	re.Equal(uint64(0), oc.OperatorCount(operator.OpRegion))

	// Remove the operator manually, then we can add a new operator.
	re.True(oc.RemoveOperator(op1))
	op3 := operator.NewTestOperator(1, tc.GetRegion(1).GetRegionEpoch(), operator.OpRegion)
	oc.AddWaitingOperator(op3)
	re.Equal(uint64(1), oc.OperatorCount(operator.OpRegion))
	re.Equal(op3.RegionID(), oc.GetOperator(1).RegionID())
}

func TestDispatch(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(nil, nil, nil, re)
	defer cleanup()
	co.GetPrepareChecker().SetPrepared()
	// Transfer peer from store 4 to store 1.
	re.NoError(tc.addRegionStore(4, 40))
	re.NoError(tc.addRegionStore(3, 30))
	re.NoError(tc.addRegionStore(2, 20))
	re.NoError(tc.addRegionStore(1, 10))
	re.NoError(tc.addLeaderRegion(1, 2, 3, 4))

	// Transfer leader from store 4 to store 2.
	re.NoError(tc.updateLeaderCount(4, 50))
	re.NoError(tc.updateLeaderCount(3, 50))
	re.NoError(tc.updateLeaderCount(2, 20))
	re.NoError(tc.updateLeaderCount(1, 10))
	re.NoError(tc.addLeaderRegion(2, 4, 3, 2))

	go co.RunUntilStop()

	// Wait for schedule and turn off balance.
	waitOperator(re, co, 1)
	controller := co.GetSchedulersController()
	operatorutil.CheckTransferPeer(re, co.GetOperatorController().GetOperator(1), operator.OpKind(0), 4, 1)
	re.NoError(controller.RemoveScheduler(types.BalanceRegionScheduler.String()))
	waitOperator(re, co, 2)
	operatorutil.CheckTransferLeader(re, co.GetOperatorController().GetOperator(2), operator.OpKind(0), 4, 2)
	re.NoError(controller.RemoveScheduler(types.BalanceLeaderScheduler.String()))

	stream := mockhbstream.NewHeartbeatStream()

	// Transfer peer.
	region := tc.GetRegion(1).Clone()
	re.NoError(dispatchHeartbeat(co, region, stream))
	region = waitAddLearner(re, stream, region, 1)
	re.NoError(dispatchHeartbeat(co, region, stream))
	region = waitPromoteLearner(re, stream, region, 1)
	re.NoError(dispatchHeartbeat(co, region, stream))
	region = waitRemovePeer(re, stream, region, 4)
	re.NoError(dispatchHeartbeat(co, region, stream))
	re.NoError(dispatchHeartbeat(co, region, stream))
	waitNoResponse(re, stream)

	// Transfer leader.
	region = tc.GetRegion(2).Clone()
	re.NoError(dispatchHeartbeat(co, region, stream))
	waitTransferLeader(re, stream, region, 2)
	re.NoError(dispatchHeartbeat(co, region, stream))
	waitNoResponse(re, stream)
}

func dispatchHeartbeat(co *schedule.Coordinator, region *core.RegionInfo, stream hbstream.HeartbeatStream) error {
	co.GetHeartbeatStreams().BindStream(region.GetLeader().GetStoreId(), stream)
	if err := co.GetCluster().(*RaftCluster).putRegion(region.Clone(core.SetSource(core.Heartbeat))); err != nil {
		return err
	}
	co.GetOperatorController().Dispatch(region, operator.DispatchFromHeartBeat, nil)
	return nil
}

func TestCollectMetricsConcurrent(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(nil, func(tc *testCluster) {
		tc.regionStats = statistics.NewRegionStatistics(
			tc.GetBasicCluster(),
			tc.GetOpts(),
			nil)
	}, func(co *schedule.Coordinator) { co.Run() }, re)
	defer cleanup()
	rc := co.GetCluster().(*RaftCluster)
	rc.schedulingController = newSchedulingController(rc.serverCtx, rc.GetBasicCluster(), rc.GetOpts(), rc.GetRuleManager())
	rc.coordinator = co
	controller := co.GetSchedulersController()
	// Make sure there are no problem when concurrent write and read
	var wg sync.WaitGroup
	count := 10
	wg.Add(count + 1)
	for i := 0; i <= count; i++ {
		go func(i int) {
			defer wg.Done()
			for range 1000 {
				if !assert.NoError(t, tc.addRegionStore(uint64(i%5), rand.IntN(200))) {
					return
				}
			}
		}(i)
	}
	for range 1000 {
		co.CollectHotSpotMetrics()
		controller.CollectSchedulerMetrics()
		rc.collectSchedulingMetrics()
	}
	schedule.ResetHotSpotMetrics()
	schedulers.ResetSchedulerMetrics()
	resetSchedulingMetrics()
	wg.Wait()
}

func TestCollectMetrics(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(nil, func(tc *testCluster) {
		tc.regionStats = statistics.NewRegionStatistics(
			tc.GetBasicCluster(),
			tc.GetOpts(),
			nil)
	}, func(co *schedule.Coordinator) { co.Run() }, re)
	defer cleanup()

	rc := co.GetCluster().(*RaftCluster)
	rc.schedulingController = newSchedulingController(rc.serverCtx, rc.GetBasicCluster(), rc.GetOpts(), rc.GetRuleManager())
	rc.coordinator = co
	controller := co.GetSchedulersController()
	count := 10
	for i := 0; i <= count; i++ {
		for k := range 200 {
			item := &statistics.HotPeerStat{
				StoreID:   uint64(i % 5),
				RegionID:  uint64(i*1000 + k),
				Loads:     []float64{10, 20, 30, 0},
				HotDegree: 10,
				AntiCount: utils.HotRegionAntiCount, // for write
			}
			tc.hotStat.Update(item, utils.Write)
		}
	}

	for range 1000 {
		co.CollectHotSpotMetrics()
		controller.CollectSchedulerMetrics()
		rc.collectSchedulingMetrics()
	}
	stores := co.GetCluster().GetStores()
	regionStats := co.GetCluster().GetHotPeerStats(utils.Write)
	status1 := statistics.CollectHotPeerInfos(stores, regionStats)
	status2 := statistics.GetHotStatus(stores, co.GetCluster().GetStoresLoads(), regionStats, utils.Write, co.GetCluster().GetSchedulerConfig().IsTraceRegionFlow())
	for _, s := range status2.AsLeader {
		s.Stats = nil
	}
	for _, s := range status2.AsPeer {
		s.Stats = nil
	}
	re.Equal(status1, status2)
	schedule.ResetHotSpotMetrics()
	schedulers.ResetSchedulerMetrics()
	resetSchedulingMetrics()
}

func prepare(setCfg func(*sc.ScheduleConfig), setTc func(*testCluster), run func(*schedule.Coordinator), re *require.Assertions) (*testCluster, *schedule.Coordinator, func()) {
	ctx, cancel := context.WithCancel(context.Background())
	cfg, opt, err := newTestScheduleConfig()
	re.NoError(err)
	if setCfg != nil {
		setCfg(cfg)
	}
	tc := newTestCluster(ctx, re, opt)
	hbStreams := hbstream.NewTestHeartbeatStreams(ctx, tc, true /* need to run */)
	if setTc != nil {
		setTc(tc)
	}
	co := schedule.NewCoordinator(ctx, tc.RaftCluster, hbStreams)
	if run != nil {
		run(co)
	}
	return tc, co, func() {
		co.Stop()
		co.GetSchedulersController().Wait()
		co.GetWaitGroup().Wait()
		hbStreams.Close()
		cancel()
	}
}

func checkRegionAndOperator(re *require.Assertions, tc *testCluster, co *schedule.Coordinator, regionID uint64, expectAddOperator int) {
	ops := co.GetCheckerController().CheckRegion(tc.GetRegion(regionID))
	if ops == nil {
		re.Equal(0, expectAddOperator)
	} else {
		re.Equal(expectAddOperator, co.GetOperatorController().AddWaitingOperator(ops...))
	}
}

func TestCheckRegion(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	tc, co, cleanup := prepare(nil, nil, nil, re)
	hbStreams, opt := co.GetHeartbeatStreams(), tc.opt
	defer cleanup()

	re.NoError(tc.addRegionStore(4, 4))
	re.NoError(tc.addRegionStore(3, 3))
	re.NoError(tc.addRegionStore(2, 2))
	re.NoError(tc.addRegionStore(1, 1))
	re.NoError(tc.addLeaderRegion(1, 2, 3))
	checkRegionAndOperator(re, tc, co, 1, 1)
	operatorutil.CheckAddPeer(re, co.GetOperatorController().GetOperator(1), operator.OpReplica, 1)
	checkRegionAndOperator(re, tc, co, 1, 0)

	r := tc.GetRegion(1)
	p := &metapb.Peer{Id: 1, StoreId: 1, Role: metapb.PeerRole_Learner}
	r = r.Clone(
		core.WithAddPeer(p),
		core.WithPendingPeers(append(r.GetPendingPeers(), p)),
	)
	re.NoError(tc.putRegion(r))
	checkRegionAndOperator(re, tc, co, 1, 0)

	tc = newTestCluster(ctx, re, opt)
	co = schedule.NewCoordinator(ctx, tc.RaftCluster, hbStreams)

	re.NoError(tc.addRegionStore(4, 4))
	re.NoError(tc.addRegionStore(3, 3))
	re.NoError(tc.addRegionStore(2, 2))
	re.NoError(tc.addRegionStore(1, 1))
	re.NoError(tc.putRegion(r))
	checkRegionAndOperator(re, tc, co, 1, 0)
	r = r.Clone(core.WithPendingPeers(nil))
	re.NoError(tc.putRegion(r))
	checkRegionAndOperator(re, tc, co, 1, 1)
	op := co.GetOperatorController().GetOperator(1)
	re.Equal(1, op.Len())
	re.Equal(uint64(1), op.Step(0).(operator.PromoteLearner).ToStore)
	checkRegionAndOperator(re, tc, co, 1, 0)
}

func TestCheckRegionWithScheduleDeny(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(nil, nil, nil, re)
	defer cleanup()

	re.NoError(tc.addRegionStore(4, 4))
	re.NoError(tc.addRegionStore(3, 3))
	re.NoError(tc.addRegionStore(2, 2))
	re.NoError(tc.addRegionStore(1, 1))
	re.NoError(tc.addLeaderRegion(1, 2, 3))
	region := tc.GetRegion(1)
	re.NotNil(region)
	// test with label schedule=deny
	labelerManager := tc.GetRegionLabeler()
	err := labelerManager.SetLabelRule(&labeler.LabelRule{
		ID:       "schedulelabel",
		Labels:   []labeler.RegionLabel{{Key: "schedule", Value: "deny"}},
		RuleType: labeler.KeyRange,
		Data:     []any{map[string]any{"start_key": "", "end_key": ""}},
	})
	re.NoError(err)

	// should allow to do rule checker
	re.True(labelerManager.ScheduleDisabled(region))
	checkRegionAndOperator(re, tc, co, 1, 1)

	// should not allow to merge
	tc.opt.SetSplitMergeInterval(time.Duration(0))
	re.NoError(tc.addLeaderRegion(2, 2, 3, 4))
	re.NoError(tc.addLeaderRegion(3, 2, 3, 4))
	region = tc.GetRegion(2)
	re.True(labelerManager.ScheduleDisabled(region))
	checkRegionAndOperator(re, tc, co, 2, 0)
	// delete label rule, should allow to do merge
	err = labelerManager.DeleteLabelRule("schedulelabel")
	re.NoError(err)
	re.False(labelerManager.ScheduleDisabled(region))
	checkRegionAndOperator(re, tc, co, 2, 2)
}

func TestCheckerIsBusy(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(func(cfg *sc.ScheduleConfig) {
		cfg.ReplicaScheduleLimit = 0 // ensure replica checker is busy
		cfg.MergeScheduleLimit = 10
	}, nil, nil, re)
	defer cleanup()

	re.NoError(tc.addRegionStore(1, 0))
	num := 1 + typeutil.MaxUint64(tc.opt.GetReplicaScheduleLimit(), tc.opt.GetMergeScheduleLimit())
	var operatorKinds = []operator.OpKind{
		operator.OpReplica, operator.OpRegion | operator.OpMerge,
	}
	for i, operatorKind := range operatorKinds {
		for j := range num {
			regionID := j + uint64(i+1)*num
			re.NoError(tc.addLeaderRegion(regionID, 1))
			switch operatorKind {
			case operator.OpReplica:
				op := operator.NewTestOperator(regionID, tc.GetRegion(regionID).GetRegionEpoch(), operatorKind)
				re.Equal(1, co.GetOperatorController().AddWaitingOperator(op))
			case operator.OpRegion | operator.OpMerge:
				if regionID%2 == 1 {
					ops, err := operator.CreateMergeRegionOperator("merge-region", co.GetCluster(), tc.GetRegion(regionID), tc.GetRegion(regionID-1), operator.OpMerge)
					re.NoError(err)
					re.Len(ops, co.GetOperatorController().AddWaitingOperator(ops...))
				}
			}
		}
	}
	checkRegionAndOperator(re, tc, co, num, 0)
}

func TestMergeRegionCancelOneOperator(t *testing.T) {
	re := require.New(t)
	tc, co, cleanup := prepare(nil, nil, nil, re)
	defer cleanup()

	source := core.NewRegionInfo(
		&metapb.Region{
			Id:       1,
			StartKey: []byte(""),
			EndKey:   []byte("a"),
		},
		nil,
	)
	target := core.NewRegionInfo(
		&metapb.Region{
			Id:       2,
			StartKey: []byte("a"),
			EndKey:   []byte("t"),
		},
		nil,
	)
	re.NoError(tc.putRegion(source))
	re.NoError(tc.putRegion(target))

	// Cancel source region.
	ops, err := operator.CreateMergeRegionOperator("merge-region", tc, source, target, operator.OpMerge)
	re.NoError(err)
	re.Len(ops, co.GetOperatorController().AddWaitingOperator(ops...))
	// Cancel source operator.
	co.GetOperatorController().RemoveOperator(co.GetOperatorController().GetOperator(source.GetID()))
	re.Empty(co.GetOperatorController().GetOperators())

	// Cancel target region.
	ops, err = operator.CreateMergeRegionOperator("merge-region", tc, source, target, operator.OpMerge)
	re.NoError(err)
	re.Len(ops, co.GetOperatorController().AddWaitingOperator(ops...))
	// Cancel target operator.
	co.GetOperatorController().RemoveOperator(co.GetOperatorController().GetOperator(target.GetID()))
	re.Empty(co.GetOperatorController().GetOperators())
}

func TestReplica(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(func(cfg *sc.ScheduleConfig) {
		// Turn off balance.
		cfg.LeaderScheduleLimit = 0
		cfg.RegionScheduleLimit = 0
	}, nil, func(co *schedule.Coordinator) { co.Run() }, re)
	defer cleanup()

	re.NoError(tc.addRegionStore(1, 1))
	re.NoError(tc.addRegionStore(2, 2))
	re.NoError(tc.addRegionStore(3, 3))
	re.NoError(tc.addRegionStore(4, 4))

	stream := mockhbstream.NewHeartbeatStream()

	// Add peer to store 1.
	re.NoError(tc.addLeaderRegion(1, 2, 3))
	region := tc.GetRegion(1)
	re.NoError(dispatchHeartbeat(co, region, stream))
	region = waitAddLearner(re, stream, region, 1)
	re.NoError(dispatchHeartbeat(co, region, stream))
	region = waitPromoteLearner(re, stream, region, 1)
	re.NoError(dispatchHeartbeat(co, region, stream))
	waitNoResponse(re, stream)

	// Peer in store 3 is down, remove peer in store 3 and add peer to store 4.
	re.NoError(tc.setStoreDown(3))
	downPeer := &pdpb.PeerStats{
		Peer:        region.GetStorePeer(3),
		DownSeconds: 24 * 60 * 60,
	}
	region = region.Clone(
		core.WithDownPeers(append(region.GetDownPeers(), downPeer)),
	)
	re.NoError(dispatchHeartbeat(co, region, stream))
	region = waitAddLearner(re, stream, region, 4)
	re.NoError(dispatchHeartbeat(co, region, stream))
	region = waitPromoteLearner(re, stream, region, 4)
	region = region.Clone(core.WithDownPeers(nil))
	re.NoError(dispatchHeartbeat(co, region, stream))
	waitNoResponse(re, stream)

	// Remove peer from store 3.
	re.NoError(tc.addLeaderRegion(2, 1, 2, 3, 4))
	region = tc.GetRegion(2)
	re.NoError(dispatchHeartbeat(co, region, stream))
	region = waitRemovePeer(re, stream, region, 3) // store3 is down, we should remove it firstly.
	re.NoError(dispatchHeartbeat(co, region, stream))
	waitNoResponse(re, stream)

	// Remove offline peer directly when it's pending.
	re.NoError(tc.addLeaderRegion(3, 1, 2, 3))
	re.NoError(tc.setStoreOffline(3))
	region = tc.GetRegion(3)
	region = region.Clone(core.WithPendingPeers([]*metapb.Peer{region.GetStorePeer(3)}))
	re.NoError(dispatchHeartbeat(co, region, stream))
	waitNoResponse(re, stream)
}

func TestCheckCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)

		tc, co, cleanup := prepare(func(cfg *sc.ScheduleConfig) {
			// Turn off replica scheduling.
			cfg.ReplicaScheduleLimit = 0
		}, nil, nil, re)
		defer cleanup()
		oc := co.GetOperatorController()
		checker := co.GetCheckerController()

		re.NoError(tc.addRegionStore(1, 0))
		re.NoError(tc.addRegionStore(2, 0))
		re.NoError(tc.addRegionStore(3, 0))

		// Add a peer with two replicas.
		re.NoError(tc.addLeaderRegion(1, 2, 3))
		re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/checker/breakPatrol", `return`))

		// case 1: operator cannot be created due to replica-schedule-limit restriction
		checker.PatrolRegions()
		re.Empty(oc.GetOperators())
		re.Len(checker.GetPendingProcessedRegions(), 1)

		// cancel the replica-schedule-limit restriction
		cfg := tc.GetScheduleConfig()
		cfg.ReplicaScheduleLimit = 10
		tc.SetScheduleConfig(cfg)
		checker.PatrolRegions()
		re.Len(oc.GetOperators(), 1)
		re.Empty(checker.GetPendingProcessedRegions())

		// case 2: operator cannot be created due to store limit restriction
		oc.RemoveOperator(oc.GetOperator(1))
		err := tc.SetStoreLimit(1, storelimit.AddPeer, 0.0001)
		re.NoError(err)
		// StoreRateLimit treats rate=0 as unlimited. To simulate a throttled store,
		// we set a small positive rate and exhaust the initial tokens.
		store := tc.GetStore(1)
		re.NotNil(store)
		re.True(store.GetStoreLimit().Take(storelimit.RegionInfluence[storelimit.AddPeer], storelimit.AddPeer, constant.Low))
		re.False(store.IsAvailable(storelimit.AddPeer, constant.Low))
		checker.PatrolRegions()
		re.Len(checker.GetPendingProcessedRegions(), 1)

		// cancel the store limit restriction
		err = tc.SetStoreLimit(1, storelimit.AddPeer, 10)
		re.NoError(err)
		synctest.Sleep(time.Second)
		checker.PatrolRegions()
		re.Len(oc.GetOperators(), 1)
		re.Empty(checker.GetPendingProcessedRegions())

		co.GetSchedulersController().Wait()
		co.GetWaitGroup().Wait()
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/checker/breakPatrol"))
	})
}

func TestStoreLimitChangeRefreshLimiter(t *testing.T) {
	for _, limitType := range []storelimit.Type{storelimit.AddPeer, storelimit.TransferLeaderIn} {
		t.Run(limitType.String(), func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()

			_, opt, err := newTestScheduleConfig()
			re.NoError(err)
			// StoreRateLimit (v1) participates in scheduler filters.
			opt.GetScheduleConfig().StoreLimitVersion = storelimit.VersionV1

			rc := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
			storeID := uint64(1)
			store := core.NewStoreInfo(&metapb.Store{Id: storeID}, core.SetLastHeartbeatTS(time.Now()))
			rc.PutStore(store)

			// Simulate an exhausted limiter that would make scheduler filters throttle this store.
			lowRatePerSec := float64(0.0001) / time.Minute.Seconds()
			rc.ResetStoreLimit(storeID, limitType, lowRatePerSec)
			store = rc.GetStore(storeID)
			re.NotNil(store)
			re.True(store.GetStoreLimit().Take(storelimit.RegionInfluence[limitType], limitType, constant.Low))
			re.False(store.IsAvailable(limitType, constant.Low))

			// Increasing the persisted limit must also refresh the in-memory limiter.
			re.NoError(rc.SetStoreLimit(storeID, limitType, 30))
			store = rc.GetStore(storeID)
			re.NotNil(store)
			re.True(store.IsAvailable(limitType, constant.Low))
		})
	}
}

func TestAddStoreLimitUsesPersistedDefaultStoreLimit(t *testing.T) {
	re := require.New(t)
	oldAddPeer := sc.DefaultStoreLimit.GetDefaultStoreLimit(storelimit.AddPeer)
	oldRemovePeer := sc.DefaultStoreLimit.GetDefaultStoreLimit(storelimit.RemovePeer)
	oldTransferLeaderIn := sc.DefaultStoreLimit.GetDefaultStoreLimit(storelimit.TransferLeaderIn)
	defer func() {
		sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.AddPeer, oldAddPeer)
		sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.RemovePeer, oldRemovePeer)
		sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.TransferLeaderIn, oldTransferLeaderIn)
	}()

	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.AddPeer, 15)
	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.RemovePeer, 15)
	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.TransferLeaderIn, storelimit.Unlimited)

	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	rc := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	opt.SetAllStoresLimit(storelimit.AddPeer, 60)
	opt.SetAllStoresLimit(storelimit.TransferLeaderIn, 90)

	// Simulate a restarted process whose package-level default goes back to the built-in value.
	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.AddPeer, 15)
	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.RemovePeer, 15)
	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.TransferLeaderIn, storelimit.Unlimited)

	rc.AddStoreLimit(&metapb.Store{Id: 1})
	re.Equal(sc.StoreLimitConfig{AddPeer: 60, RemovePeer: 15, TransferLeaderIn: 90}, opt.GetScheduleConfig().StoreLimit[1])

	opt.SetStoreLimit(2, storelimit.RemovePeer, 80)
	rc.AddStoreLimit(&metapb.Store{Id: 2})
	re.Equal(sc.StoreLimitConfig{AddPeer: 60, RemovePeer: 80, TransferLeaderIn: 90}, opt.GetScheduleConfig().StoreLimit[2])

	rc.AddStoreLimit(&metapb.Store{
		Id:     3,
		Labels: []*metapb.StoreLabel{{Key: core.EngineKey, Value: core.EngineTiFlash}},
	})
	re.Equal(sc.StoreLimitConfig{AddPeer: 30, RemovePeer: 30, TransferLeaderIn: storelimit.Unlimited}, opt.GetScheduleConfig().StoreLimit[3])
}

func TestRemoveTombstoneRecordsKeepsStoreWhenLimitRemovalFails(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	storeStorage := storage.NewStorageWithMemoryBackend()
	rc := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storeStorage)
	store := newTestStores(1, "2.0.0")[0]
	re.NoError(rc.setStore(store))
	rc.AddStoreLimit(store.GetMeta())
	tombstone := store.Clone(core.SetStoreState(metapb.StoreState_Tombstone))
	re.NoError(rc.setStore(tombstone))

	rc.storage = &failingSaveConfigStorage{Storage: storeStorage}

	re.Error(rc.RemoveTombStoneRecords())
	re.NotNil(rc.GetStore(store.GetID()))
	_, ok := opt.GetScheduleConfig().StoreLimit[store.GetID()]
	re.True(ok)
	loaded := &metapb.Store{}
	loadedOK, err := storeStorage.LoadStoreMeta(store.GetID(), loaded)
	re.NoError(err)
	re.True(loadedOK)
	re.Equal(metapb.StoreState_Tombstone, loaded.GetState())

	rc.storage = storeStorage
	re.NoError(rc.RemoveTombStoneRecords())
	re.Nil(rc.GetStore(store.GetID()))
	_, ok = opt.GetScheduleConfig().StoreLimit[store.GetID()]
	re.False(ok)
	loadedOK, err = storeStorage.LoadStoreMeta(store.GetID(), loaded)
	re.NoError(err)
	re.False(loadedOK)
}

// TestSetStoreLimitCannotRaceStoreDeletion guards against SetStoreLimit
// racing deleteStore for the same store: pins deleteStore right after the
// store's durable metadata and config-limit entries are gone but before it's
// removed from StoresInfo, the exact window in which SetStoreLimit's guard
// (store != nil && store.IsRemoved()) can still correctly reject it. This
// deliberately never lets the race reach full removal (GetStore returning
// nil) -- that's a separate, already-documented gap (the guard can't tell
// "never registered" from "already gone" once nil), not what storeStateLock
// closes here. Racing all the way to nil would make this test flaky in
// exactly the way it's meant to rule out: the outcome would depend on
// whether SetStoreLimit's check happens to run before or after
// c.DeleteStore(store) actually executes.
func TestSetStoreLimitCannotRaceStoreDeletion(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	storeStorage := storage.NewStorageWithMemoryBackend()
	rc := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storeStorage)
	store := newTestStores(1, "2.0.0")[0]
	re.NoError(rc.setStore(store))
	rc.AddStoreLimit(store.GetMeta())
	tombstone := store.Clone(core.SetStoreState(metapb.StoreState_Tombstone))
	re.NoError(rc.setStore(tombstone))

	storeID := store.GetID()
	rc.storeStateLock.Lock(uint32(storeID))

	beforeRemove := make(chan struct{})
	releaseRemove := make(chan struct{})
	const beforeRemoveFP = "github.com/tikv/pd/server/cluster/deleteStoreBeforeRemoveFromMap"
	re.NoError(failpoint.EnableCall(beforeRemoveFP, func() {
		close(beforeRemove)
		<-releaseRemove
	}))
	defer func() { re.NoError(failpoint.Disable(beforeRemoveFP)) }()

	deleteDone := make(chan error, 1)
	go func() {
		deleteDone <- rc.deleteStore(tombstone)
	}()

	select {
	case <-beforeRemove:
	case <-time.After(2 * time.Second):
		t.Fatal("deleteStore did not reach the pre-removal barrier")
	}

	// SetStoreLimit's own storeStateLock.Lock() is the very next statement
	// after this failpoint, with no test-side setup code in between, so
	// waiting for it first absorbs all scheduling uncertainty -- the
	// subsequent short window only needs to rule out "blocked on the lock",
	// not "not yet scheduled" (see assertBlockedThenReleased's doc comment
	// for the same reasoning).
	beforeLock := make(chan struct{})
	const beforeLockFP = "github.com/tikv/pd/server/cluster/setStoreLimitBeforeStateLock"
	re.NoError(failpoint.EnableCall(beforeLockFP, func() { close(beforeLock) }))
	defer func() { re.NoError(failpoint.Disable(beforeLockFP)) }()

	setLimitDone := make(chan error, 1)
	go func() {
		setLimitDone <- rc.SetStoreLimit(storeID, storelimit.AddPeer, 60)
	}()

	select {
	case <-beforeLock:
	case <-time.After(2 * time.Second):
		t.Fatal("SetStoreLimit did not reach its lock attempt")
	}

	select {
	case err := <-setLimitDone:
		t.Fatalf("setting a store limit completed before storeStateLock should have been available: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	// deleteStore is still parked at the barrier here (releaseRemove isn't
	// closed yet), so the store is guaranteed to still be tombstoned-but-
	// present in StoresInfo when SetStoreLimit's guard runs below -- not a
	// race against when c.DeleteStore(store) happens to execute.
	rc.storeStateLock.Unlock(uint32(storeID))
	re.Error(<-setLimitDone)

	close(releaseRemove)
	re.NoError(<-deleteDone)

	_, ok := opt.GetScheduleConfig().StoreLimit[storeID]
	re.False(ok)
}

type failingSaveConfigStorage struct {
	storage.Storage
}

func (*failingSaveConfigStorage) SaveConfig(any) error {
	return errors.New("save config failed")
}

type blockingSaveConfigStorage struct {
	storage.Storage
	saveStarted chan struct{}
	releaseSave chan struct{}
	mu          sync.Mutex
	saveCount   int
}

type blockingSaveSchedulerConfigStorage struct {
	storage.Storage
	saveStarted chan struct{}
	releaseSave chan struct{}
	mu          sync.Mutex
	saveCount   int
}

func (s *blockingSaveSchedulerConfigStorage) SaveSchedulerConfig(name string, data []byte) error {
	s.mu.Lock()
	s.saveCount++
	isFirstSave := s.saveCount == 1
	s.mu.Unlock()
	if isFirstSave {
		close(s.saveStarted)
		<-s.releaseSave
	}
	return s.Storage.SaveSchedulerConfig(name, data)
}

func (s *blockingSaveConfigStorage) SaveConfig(cfg any) error {
	s.mu.Lock()
	s.saveCount++
	isFirstSave := s.saveCount == 1
	s.mu.Unlock()
	if isFirstSave {
		close(s.saveStarted)
		<-s.releaseSave
	}
	return s.Storage.SaveConfig(cfg)
}

func TestScheduleConfigPersistenceIsSerialized(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	storage := &blockingSaveConfigStorage{
		Storage:     storage.NewStorageWithMemoryBackend(),
		saveStarted: make(chan struct{}),
		releaseSave: make(chan struct{}),
	}
	rc := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage)

	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(storage.releaseSave) })
	}
	t.Cleanup(release)

	persistDone := make(chan error, 1)
	go func() {
		persistDone <- opt.Persist(storage)
	}()

	select {
	case <-storage.saveStarted:
	case <-time.After(time.Second):
		t.Fatal("the initial config persistence did not start")
	}

	setAllDone := make(chan error, 1)
	go func() {
		setAllDone <- rc.SetAllStoresLimit(storelimit.AddPeer, 60)
	}()

	select {
	case err := <-setAllDone:
		re.NoError(err)
		t.Fatal("SetAllStoresLimit was not serialized with an in-flight full-config persistence")
	case <-time.After(100 * time.Millisecond):
	}

	release()
	select {
	case err := <-persistDone:
		re.NoError(err)
	case <-time.After(time.Second):
		t.Fatal("the initial config persistence did not finish")
	}
	select {
	case err := <-setAllDone:
		re.NoError(err)
	case <-time.After(time.Second):
		t.Fatal("SetAllStoresLimit did not finish")
	}

	cfg := opt.GetScheduleConfig()
	re.Equal(float64(60), cfg.DefaultStoreLimit.AddPeer)

	_, reloadedOpt, err := newTestScheduleConfig()
	re.NoError(err)
	re.NoError(reloadedOpt.Reload(storage))
	re.Equal(float64(60), reloadedOpt.GetScheduleConfig().DefaultStoreLimit.AddPeer)
}

func TestInitSchedulersRestoresLegacyFallback(t *testing.T) {
	for _, needRun := range []bool{true, false} {
		for _, test := range []struct {
			name     string
			typ      types.CheckerSchedulerType
			config   string
			disabled bool
			batch    int
		}{
			{"malformed leader", types.BalanceLeaderScheduler, `{"batch":`, false, schedulers.BalanceLeaderBatchSize},
			{"invalid leader field", types.BalanceLeaderScheduler, `{"batch":"invalid"}`, false, schedulers.BalanceLeaderBatchSize},
			{"invalid region field", types.BalanceRegionScheduler, `{"ranges":false}`, false, 0},
			{"valid leader tuning", types.BalanceLeaderScheduler, `{"batch":17}`, false, 17},
			{"disabled leader", types.BalanceLeaderScheduler, `{"batch":"invalid"}`, true, 0},
		} {
			t.Run(fmt.Sprintf("run=%t/%s", needRun, test.name), func(t *testing.T) {
				re := require.New(t)
				tc, co, cleanup := prepare(func(cfg *sc.ScheduleConfig) {
					for i := range cfg.Schedulers {
						if cfg.Schedulers[i].Type == types.SchedulerTypeCompatibleMap[test.typ] {
							cfg.Schedulers[i].Disable = test.disabled
						}
					}
				}, nil, nil, re)
				defer cleanup()
				name := test.typ.String()
				re.NoError(tc.storage.SaveSchedulerConfig(name, []byte(test.config)))
				expectedSchedulers := tc.GetScheduleConfig().Clone().Schedulers
				for range 2 {
					co.InitSchedulers(needRun)
					handlers := co.GetSchedulersController().GetSchedulerHandlers()
					saved, err := tc.storage.LoadSchedulerConfig(name)
					re.NoError(err)
					re.Equal(expectedSchedulers, tc.GetScheduleConfig().Schedulers)
					if test.disabled {
						re.NotContains(handlers, name)
						re.Nil(co.GetSchedulersController().GetScheduler(name))
						re.Equal(test.config, saved)
						continue
					}
					restored, ok := handlers[name].(schedulers.Scheduler)
					re.True(ok, "scheduler must be registered after restoration")
					if needRun {
						re.NotNil(co.GetSchedulersController().GetScheduler(name))
					}
					active, err := restored.EncodeConfig()
					re.NoError(err)
					re.JSONEq(string(active), saved)
					_, err = schedulers.CreateScheduler(test.typ, co.GetOperatorController(),
						tc.storage, schedulers.ConfigJSONDecoder([]byte(saved)))
					re.NoError(err)
					if test.batch != 0 {
						var config struct {
							Batch int `json:"batch"`
						}
						re.NoError(json.Unmarshal([]byte(saved), &config))
						re.Equal(test.batch, config.Batch)
					}
				}
			})
		}
	}
}

func TestInitSchedulersNormalizesLegacyConfig(t *testing.T) {
	for _, needRun := range []bool{true, false} {
		for _, legacy := range []string{
			`"history-sample-duration":"1h","history-sample-interval":"1s"`,
			`"history-sample-duration":"-1m"`,
			`"max-peer-number":0`,
			`"max-peer-number":-1`,
			`"max-zombie-rounds":-1`,
			`"byte-rate-rank-step-ratio":0`,
		} {
			t.Run(fmt.Sprintf("run=%t/%s", needRun, legacy), func(t *testing.T) {
				re := require.New(t)
				tc, co, cleanup := prepare(nil, nil, nil, re)
				defer cleanup()
				name := types.BalanceHotRegionScheduler.String()
				payload := []byte(`{"min-hot-byte-rate":321,"read-priorities":["key","byte"],` + legacy + `}`)
				re.NoError(tc.storage.SaveSchedulerConfig(name, payload))
				expectedSchedulers := tc.GetScheduleConfig().Clone().Schedulers
				var normalized string
				for range 2 {
					co.InitSchedulers(needRun)
					handlers := co.GetSchedulersController().GetSchedulerHandlers()
					restored, ok := handlers[name].(schedulers.Scheduler)
					re.True(ok)
					if needRun {
						re.NotNil(co.GetSchedulersController().GetScheduler(name))
					}
					active, err := restored.EncodeConfig()
					re.NoError(err)
					saved, err := tc.storage.LoadSchedulerConfig(name)
					re.NoError(err)
					re.JSONEq(string(active), saved)
					if normalized != "" {
						re.JSONEq(normalized, saved)
					}
					normalized = saved
					// The saved result must also satisfy strict validation.
					_, err = schedulers.CreateScheduler(types.BalanceHotRegionScheduler, co.GetOperatorController(),
						tc.storage, schedulers.ConfigJSONDecoder([]byte(saved)))
					re.NoError(err)
					var config struct {
						MaxPeerNum            int      `json:"max-peer-number"`
						MinHotByteRate        float64  `json:"min-hot-byte-rate"`
						ReadPriorities        []string `json:"read-priorities"`
						HistorySampleDuration string   `json:"history-sample-duration"`
						HistorySampleInterval string   `json:"history-sample-interval"`
					}
					re.NoError(json.Unmarshal([]byte(saved), &config))
					re.Equal(float64(321), config.MinHotByteRate)
					if strings.Contains(legacy, `"max-peer-number":0`) {
						re.Equal(0, config.MaxPeerNum)
					} else {
						re.Equal(1000, config.MaxPeerNum)
					}
					re.Equal([]string{"key", "byte"}, config.ReadPriorities)
					if strings.Contains(legacy, `"history-sample-interval":"1s"`) {
						re.Equal("1h0m0s", config.HistorySampleDuration)
						re.Equal("1s", config.HistorySampleInterval)
					}
					re.Equal(expectedSchedulers, tc.GetScheduleConfig().Schedulers)
					_, reloadedOpt, err := newTestScheduleConfig()
					re.NoError(err)
					re.NoError(reloadedOpt.Reload(tc.storage))
					re.Equal(expectedSchedulers, reloadedOpt.GetSchedulers())
					re.Contains(handlers, types.BalanceRegionScheduler.String())
				}
			})
		}
	}
}

func TestInitSchedulersRestoresLegacyV2GreatDecRatio(t *testing.T) {
	for _, needRun := range []bool{true, false} {
		for _, ratio := range []float64{-1, 0, 2} {
			t.Run(fmt.Sprintf("run=%t/ratio=%g", needRun, ratio), func(t *testing.T) {
				re := require.New(t)
				tc, co, cleanup := prepare(nil, nil, nil, re)
				defer cleanup()
				name := types.BalanceHotRegionScheduler.String()
				payload := fmt.Appendf(nil,
					`{"rank-formula-version":"v2","great-dec-ratio":%g,"min-hot-byte-rate":321,"read-priorities":["key","byte"]}`, ratio)
				re.NoError(tc.storage.SaveSchedulerConfig(name, payload))
				co.InitSchedulers(needRun)
				handlers := co.GetSchedulersController().GetSchedulerHandlers()
				re.Contains(handlers, name)
				if needRun {
					re.NotNil(co.GetSchedulersController().GetScheduler(name))
				}
				restored, ok := handlers[name].(schedulers.Scheduler)
				re.True(ok)
				active, err := restored.EncodeConfig()
				re.NoError(err)
				saved, err := tc.storage.LoadSchedulerConfig(name)
				re.NoError(err)
				for _, data := range [][]byte{active, []byte(saved)} {
					var config struct {
						GreatDecRatio  float64  `json:"great-dec-ratio"`
						MinHotByteRate float64  `json:"min-hot-byte-rate"`
						ReadPriorities []string `json:"read-priorities"`
					}
					re.NoError(json.Unmarshal(data, &config))
					re.InDelta(ratio, config.GreatDecRatio, 1e-12)
					re.Equal(float64(321), config.MinHotByteRate)
					re.Equal([]string{"key", "byte"}, config.ReadPriorities)
				}
			})
		}
	}
}

func TestInitSchedulersPreservesConcurrentScheduleUpdate(t *testing.T) {
	re := require.New(t)
	oldAddPeer := sc.DefaultStoreLimit.GetDefaultStoreLimit(storelimit.AddPeer)
	defer sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.AddPeer, oldAddPeer)

	blockingStorage := &blockingSaveSchedulerConfigStorage{
		saveStarted: make(chan struct{}),
		releaseSave: make(chan struct{}),
	}
	tc, co, cleanup := prepare(nil, func(tc *testCluster) {
		blockingStorage.Storage = tc.storage
		tc.storage = blockingStorage
	}, nil, re)
	defer cleanup()

	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(blockingStorage.releaseSave) })
	}
	defer release()

	initDone := make(chan struct{})
	go func() {
		co.InitSchedulers(false)
		close(initDone)
	}()

	select {
	case <-blockingStorage.saveStarted:
	case <-time.After(time.Second):
		t.Fatal("InitSchedulers did not start saving scheduler config")
	}

	re.NoError(tc.SetAllStoresLimit(storelimit.AddPeer, 60))
	release()
	select {
	case <-initDone:
	case <-time.After(time.Second):
		t.Fatal("InitSchedulers did not finish")
	}

	re.Equal(float64(60), tc.GetScheduleConfig().DefaultStoreLimit.AddPeer)
	_, reloadedOpt, err := newTestScheduleConfig()
	re.NoError(err)
	re.NoError(reloadedOpt.Reload(tc.GetStorage()))
	re.Equal(float64(60), reloadedOpt.GetScheduleConfig().DefaultStoreLimit.AddPeer)
}

// TestSetAllStoresLimitDoesNotRestoreRemovedStoreLimit guards against
// PersistOptions.GetStoreLimit's create-on-miss side effect leaking into
// SetAllStoresLimit's refreshStoreRateLimit loop. A tombstoned store stays in
// GetStoreIDs() until its final removal, so that loop still visits it after
// RemoveStoreLimit has deliberately deleted its config entry; a mutating
// lookup there would resurrect the entry. No concurrency is needed to trigger
// this -- it's deterministic within a single goroutine.
func TestSetAllStoresLimitDoesNotRestoreRemovedStoreLimit(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	backend := storage.NewStorageWithMemoryBackend()
	rc := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, backend)

	const storeID = uint64(1)
	store := core.NewStoreInfo(&metapb.Store{Id: storeID, State: metapb.StoreState_Up})
	rc.PutStore(store)
	rc.AddStoreLimit(store.GetMeta())

	rc.PutStore(store.Clone(core.SetStoreState(metapb.StoreState_Tombstone)))
	re.NoError(rc.RemoveStoreLimit(storeID))
	_, ok := opt.GetScheduleConfig().StoreLimit[storeID]
	re.False(ok)

	re.NoError(rc.SetAllStoresLimit(storelimit.AddPeer, 60))
	_, ok = opt.GetScheduleConfig().StoreLimit[storeID]
	re.False(ok)

	re.NoError(opt.Persist(backend))
	_, reloaded, err := newTestScheduleConfig()
	re.NoError(err)
	re.NoError(reloaded.Reload(backend))
	_, ok = reloaded.GetScheduleConfig().StoreLimit[storeID]
	re.False(ok)
}

// TestPutMetaStoreDoesNotRestoreRemovedStoreLimit guards against
// AddStoreLimit recreating a StoreLimit entry for an already-tombstoned
// store. PutMetaStore calls AddStoreLimit unconditionally after
// putStoreImpl, and putStoreImpl never resurrects an existing store's
// State/NodeState -- so a PutStore whose gRPC preflight raced a concurrent
// BuryStore still lands on a store that's tombstoned by the time
// AddStoreLimit runs. AddStoreLimit's own `store` argument is the caller's
// request payload, not the authoritative post-putStoreImpl state, so it
// can't be used to detect this; the fix re-fetches instead.
func TestPutMetaStoreDoesNotRestoreRemovedStoreLimit(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	backend := storage.NewStorageWithMemoryBackend()
	rc := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, backend)

	store := newTestStores(1, "2.0.0")[0]
	rc.PutStore(store)
	rc.AddStoreLimit(store.GetMeta())
	rc.PutStore(store.Clone(core.SetStoreState(metapb.StoreState_Offline, true)))
	re.NoError(rc.BuryStore(store.GetID(), false))
	_, ok := opt.GetScheduleConfig().StoreLimit[store.GetID()]
	re.False(ok)

	re.NoError(rc.PutMetaStore(store.GetMeta()))
	re.True(rc.GetStore(store.GetID()).IsRemoved())
	_, ok = opt.GetScheduleConfig().StoreLimit[store.GetID()]
	re.False(ok)

	_, reloaded, err := newTestScheduleConfig()
	re.NoError(err)
	re.NoError(reloaded.Reload(backend))
	_, ok = reloaded.GetScheduleConfig().StoreLimit[store.GetID()]
	re.False(ok)
}

// assertBlockedThenReleased proves that contend (run in its own goroutine)
// cannot pass the point instrumented by acquiredFP until release is closed,
// using only channel ordering -- never wall-clock duration math, which a
// slow or delayed CI worker can throw off in either direction (see the
// PutMetaStore/BuryStore race test's history). An earlier version added an
// intermediate "goroutine has started" signal before this check, but that
// only proves the goroutine ran its first statement -- it can still be
// descheduled immediately afterward, before reaching contend's actual lock
// attempt, reintroducing the same "blocked vs. not-yet-scheduled" ambiguity
// one step later. There's no channel-based way to prove a goroutine is
// blocked rather than merely slow, so instead this ties the wait directly to
// acquiredFP itself with a generous window, matching this package's own
// established precedent for the same problem
// (TestScheduleConfigPersistenceIsSerialized's saveStarted wait): any
// goroutine+channel+timeout test on a preemptible scheduler has some
// irreducible residual risk, and the accepted way to make it negligible is a
// generous wait tied to the exact signal of interest, not more intermediate
// proxy signals. Returns the channel contend's result will arrive on.
// assertBlockedThenReleased proves that contend (run in its own goroutine)
// cannot pass the point instrumented by acquiredFP until release is closed,
// using only channel ordering -- never wall-clock duration math, which a
// slow or delayed CI worker can throw off in either direction (see the
// PutMetaStore/BuryStore race test's history). A prior version tied the
// "is it blocked" check to a generous wait on acquiredFP alone: sound in
// principle, but the wait had to cover contend's own setup code (e.g. this
// package's PutStore calls before BuryStore is even entered) as well as
// ordinary scheduling delay, leaving a wide window where "not yet acquired"
// could mean "not yet scheduled" rather than "genuinely blocked".
// beforeLockFP -- a failpoint placed in production code immediately before
// the storeStateLock.Lock() call itself, with no test-side setup code
// between the two -- absorbs all of that setup/scheduling uncertainty: once
// it fires, the only thing separating the goroutine from attempting the lock
// is the Lock() call itself, so the subsequent "acquiredFP hasn't fired"
// check only needs a short window, not one sized to cover arbitrary contend
// setup work. Returns the channel contend's result will arrive on.
func assertBlockedThenReleased(t *testing.T, re *require.Assertions, beforeLockFP, acquiredFP string, release chan struct{}, contend func() error) <-chan error {
	t.Helper()
	beforeLock := make(chan struct{})
	re.NoError(failpoint.EnableCall(beforeLockFP, func() { close(beforeLock) }))
	t.Cleanup(func() { re.NoError(failpoint.Disable(beforeLockFP)) })

	acquired := make(chan struct{})
	re.NoError(failpoint.EnableCall(acquiredFP, func() { close(acquired) }))
	t.Cleanup(func() { re.NoError(failpoint.Disable(acquiredFP)) })

	done := make(chan error, 1)
	go func() {
		done <- contend()
	}()

	select {
	case <-beforeLock:
	case <-time.After(2 * time.Second):
		t.Fatal(beforeLockFP + " did not fire -- contender did not reach its lock attempt")
	}

	select {
	case <-acquired:
		re.Fail(acquiredFP + " fired before storeStateLock should have been available")
	case <-time.After(200 * time.Millisecond):
	}

	close(release)

	select {
	case <-acquired:
	case <-time.After(2 * time.Second):
		t.Fatal(acquiredFP + " did not fire after release")
	}

	return done
}

// TestPutMetaStoreCannotRaceConcurrentRegistrationAndBury guards against
// PutMetaStore's wasKnown snapshot going stale: a request that reads
// wasKnown=false, then pauses before putStoreImpl runs, can't let a second,
// fully-completed register-then-bury of the same store ID land in between --
// storeStateLock must serialize the whole thing.
func TestPutMetaStoreCannotRaceConcurrentRegistrationAndBury(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	backend := storage.NewStorageWithMemoryBackend()
	rc := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, backend)

	const storeID = uint64(1)
	meta := &metapb.Store{
		Id:      storeID,
		Address: "mock://tikv-1:1",
		State:   metapb.StoreState_Up,
		Version: "2.0.0",
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	const putFP = "github.com/tikv/pd/server/cluster/putMetaStoreAfterWasKnownRead"
	re.NoError(failpoint.EnableCall(putFP, func() {
		close(entered)
		<-release
	}))
	defer func() { re.NoError(failpoint.Disable(putFP)) }()

	putDone := make(chan error, 1)
	go func() {
		putDone <- rc.PutMetaStore(meta)
	}()

	// Wait for PutMetaStore to reach the point right after reading wasKnown --
	// proof it already holds storeStateLock.
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("PutMetaStore did not reach the wasKnown-read barrier")
	}

	// A full register-then-bury of the same ID must not be able to acquire
	// storeStateLock while PutMetaStore holds it.
	const buryBeforeLockFP = "github.com/tikv/pd/server/cluster/buryStoreBeforeStateLock"
	const buryFP = "github.com/tikv/pd/server/cluster/buryStoreAfterStateLock"
	buryDone := assertBlockedThenReleased(t, re, buryBeforeLockFP, buryFP, release, func() error {
		store := core.NewStoreInfo(&metapb.Store{Id: storeID, State: metapb.StoreState_Up})
		rc.PutStore(store)
		rc.PutStore(store.Clone(core.SetStoreState(metapb.StoreState_Offline, true)))
		return rc.BuryStore(storeID, false)
	})

	re.NoError(<-putDone)
	re.NoError(<-buryDone)

	re.True(rc.GetStore(storeID).IsRemoved())
	_, ok := opt.GetScheduleConfig().StoreLimit[storeID]
	re.False(ok, "the bury that ran after PutMetaStore released the lock must be the final word on this store's limit")
}

// TestPutMetaStoreCannotRaceConcurrentManualTombstoneRemoval guards against
// RemoveTombStoneRecords' deleteStore call resurrecting a store PutMetaStore
// is mid-flight on: PutMetaStore can correctly read wasKnown=true (the store
// is still tombstoned at that instant), but if RemoveTombStoneRecords then
// deletes it before PutMetaStore reaches putStoreImpl, putStoreImpl observes
// nil and takes the brand-new-store path anyway, durably recreating both the
// store and its limit despite wasKnown having been read correctly.
// storeStateLock must serialize the whole thing.
func TestPutMetaStoreCannotRaceConcurrentManualTombstoneRemoval(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	backend := storage.NewStorageWithMemoryBackend()
	rc := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, backend)

	store := newTestStores(1, "2.0.0")[0]
	rc.PutStore(store)
	rc.AddStoreLimit(store.GetMeta())
	rc.PutStore(store.Clone(core.SetStoreState(metapb.StoreState_Offline, true)))
	re.NoError(rc.BuryStore(store.GetID(), false))
	_, ok := opt.GetScheduleConfig().StoreLimit[store.GetID()]
	re.False(ok)

	entered := make(chan struct{})
	release := make(chan struct{})
	const putFP = "github.com/tikv/pd/server/cluster/putMetaStoreAfterWasKnownRead"
	re.NoError(failpoint.EnableCall(putFP, func() {
		close(entered)
		<-release
	}))
	defer func() { re.NoError(failpoint.Disable(putFP)) }()

	// Models a request whose gRPC preflight saw this store as known (it still
	// is -- tombstoned, but not yet manually removed).
	putDone := make(chan error, 1)
	go func() {
		putDone <- rc.PutMetaStore(store.GetMeta())
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("PutMetaStore did not reach the wasKnown-read barrier")
	}

	// A manual remove-tombstone for the same store must not be able to
	// acquire storeStateLock while PutMetaStore holds it.
	const removeBeforeLockFP = "github.com/tikv/pd/server/cluster/removeTombStoneRecordsBeforeStateLock"
	const removeFP = "github.com/tikv/pd/server/cluster/removeTombStoneRecordsAfterStateLock"
	removeDone := assertBlockedThenReleased(t, re, removeBeforeLockFP, removeFP, release, rc.RemoveTombStoneRecords)

	re.NoError(<-putDone)
	re.NoError(<-removeDone)

	// The manual removal that ran after PutMetaStore released the lock must
	// be the final word: the store is gone for good, not resurrected.
	re.Nil(rc.GetStore(store.GetID()))
	_, ok = opt.GetScheduleConfig().StoreLimit[store.GetID()]
	re.False(ok)
}

// TestAdjustNetworkSlowStoreCannotRepublishAfterBury guards against
// adjustNetworkSlowStore's metric write resurrecting storeTriggerNetworkSlowEvict
// after a bury that lands between the pre-write removed-store check and the
// write. This must model a bury that is *not* followed by final deletion in
// the same call: GetAvgNetworkSlowScore already happens to fall back to 0
// (and so trips the pre-existing "recovering" branch's own cleanup a few
// lines down) once a store is fully gone from StoresInfo, which would mask
// this test from ever exercising the fix under test -- confirmed by running
// this test with the fix reverted using a bury+delete scenario instead: it
// still passed, because that unrelated branch cleaned up the series on its
// own. A tombstoned-but-not-yet-deleted store keeps reporting its last
// (frozen) score, which stays above the recovery threshold, so nothing else
// cleans up the write; only the fix's own post-write recheck (which keys off
// IsRemoved(), not mere absence) does.
func TestAdjustNetworkSlowStoreCannotRepublishAfterBury(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	defer storeTriggerNetworkSlowEvict.Reset()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	backend := storage.NewStorageWithMemoryBackend()
	rc := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, backend)

	stores := newTestStores(2, "2.0.0")
	for _, s := range stores {
		rc.PutStore(s)
	}
	targetID := stores[0].GetID()
	// The only other store reports targetID's network as fully problematic,
	// so its average score alone clears the evict threshold.
	rc.PutStore(stores[0].Clone(func(s *core.StoreInfo) {
		s.GetStoreStats().NetworkSlowScores = map[uint64]uint64{stores[1].GetID(): 100}
	}))
	re.GreaterOrEqual(rc.GetAvgNetworkSlowScore(targetID), uint64(networkSlowStoreEvictThreshold))
	rc.PutStore(rc.GetStore(targetID).Clone(core.SetStoreState(metapb.StoreState_Offline, true)))

	const fp = "github.com/tikv/pd/server/cluster/adjustNetworkSlowStoreBeforeWrite"
	re.NoError(failpoint.EnableCall(fp, func() {
		// Bury completes entirely within this window, between the pre-write
		// removed-store check and the write, but final deletion does not --
		// the store stays in StoresInfo, tombstoned, still reporting its
		// frozen (high) score.
		re.NoError(rc.BuryStore(targetID, false))
	}))
	defer func() { re.NoError(failpoint.Disable(fp)) }()

	rc.adjustNetworkSlowStore(targetID)

	re.True(rc.GetStore(targetID).IsRemoved())
	re.GreaterOrEqual(rc.GetAvgNetworkSlowScore(targetID), uint64(networkSlowStoreEvictThreshold),
		"the store's frozen score must still be high -- otherwise this test isn't exercising the fix, see the unrelated recovering-branch note above")
	// DeleteLabelValues returns whether it found and removed a series, so a
	// false return here proves no series exists -- unlike checking
	// WithLabelValues' value, which would recreate a fresh (zero-valued)
	// series regardless of whether the old one was ever cleaned up.
	re.False(storeTriggerNetworkSlowEvict.DeleteLabelValues(strconv.FormatUint(targetID, 10)))
}

func TestPatrolRegionConcurrency(t *testing.T) {
	re := require.New(t)

	regionNum := 10000
	mergeScheduleLimit := 15

	tc, co, cleanup := prepare(func(cfg *sc.ScheduleConfig) {
		cfg.PatrolRegionWorkerCount = 8
		cfg.MergeScheduleLimit = uint64(mergeScheduleLimit)
	}, nil, nil, re)
	defer cleanup()
	oc := co.GetOperatorController()
	checker := co.GetCheckerController()

	tc.opt.SetSplitMergeInterval(time.Duration(0))
	for i := range 3 {
		if err := tc.addRegionStore(uint64(i+1), regionNum); err != nil {
			return
		}
	}
	for i := range regionNum {
		if err := tc.addLeaderRegion(uint64(i), 1, 2, 3); err != nil {
			return
		}
	}

	// test patrol region concurrency
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/checker/breakPatrol", `return`))
	checker.PatrolRegions()
	testutil.Eventually(re, func() bool {
		return len(oc.GetOperators()) >= mergeScheduleLimit
	})
	checkOperatorDuplicate(re, oc.GetOperators())

	// test patrol region concurrency with suspect regions
	suspectRegions := make([]uint64, 0)
	for i := range 10 {
		suspectRegions = append(suspectRegions, uint64(i))
	}
	checker.AddPendingProcessedRegions(false, suspectRegions...)
	checker.PatrolRegions()
	testutil.Eventually(re, func() bool {
		return len(oc.GetOperators()) >= mergeScheduleLimit
	})
	checkOperatorDuplicate(re, oc.GetOperators())
	co.GetSchedulersController().Wait()
	co.GetWaitGroup().Wait()
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/checker/breakPatrol"))
}

func checkOperatorDuplicate(re *require.Assertions, ops []*operator.Operator) {
	regionMap := make(map[uint64]struct{})
	for _, op := range ops {
		if _, ok := regionMap[op.RegionID()]; ok {
			re.Fail("duplicate operator")
		}
		regionMap[op.RegionID()] = struct{}{}
	}
}

func TestScanLimit(t *testing.T) {
	re := require.New(t)

	checkScanLimit(re, 1000, checker.MinPatrolRegionScanLimit)
	checkScanLimit(re, 10000)
	checkScanLimit(re, 100000)
	checkScanLimit(re, 1000000)
	checkScanLimit(re, 10000000, checker.MaxPatrolScanRegionLimit)
}

func checkScanLimit(re *require.Assertions, regionCount int, expectScanLimit ...int) {
	tc, co, cleanup := prepare(nil, nil, nil, re)
	defer cleanup()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/checker/breakPatrol", `return`))
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/checker/regionCount", fmt.Sprintf("return(\"%d\")", regionCount)))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/checker/breakPatrol"))
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/checker/regionCount"))
	}()

	re.NoError(tc.addRegionStore(1, 0))
	re.NoError(tc.addRegionStore(2, 0))
	re.NoError(tc.addRegionStore(3, 0))
	regions := newTestRegions(10, 3, 3)
	for i, region := range regions {
		if i == 0 {
			region.GetMeta().StartKey = []byte("")
		}
		if i == len(regions)-1 {
			region.GetMeta().EndKey = []byte("")
		}
		re.NoError(tc.putRegion(region))
	}

	co.GetCheckerController().PatrolRegions()
	defer func() {
		co.GetSchedulersController().Wait()
		co.GetWaitGroup().Wait()
	}()

	limit := co.GetCheckerController().GetPatrolRegionScanLimit()
	re.LessOrEqual(checker.MinPatrolRegionScanLimit, limit)
	re.GreaterOrEqual(checker.MaxPatrolScanRegionLimit, limit)
	if len(expectScanLimit) > 0 {
		re.Equal(expectScanLimit[0], limit)
	}
}

func TestPeerState(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(nil, nil, func(co *schedule.Coordinator) { co.Run() }, re)
	defer cleanup()

	// Transfer peer from store 4 to store 1.
	re.NoError(tc.addRegionStore(1, 10))
	re.NoError(tc.addRegionStore(2, 10))
	re.NoError(tc.addRegionStore(3, 10))
	re.NoError(tc.addRegionStore(4, 40))
	re.NoError(tc.addLeaderRegion(1, 2, 3, 4))

	stream := mockhbstream.NewHeartbeatStream()

	// Wait for schedule.
	waitOperator(re, co, 1)
	operatorutil.CheckTransferPeer(re, co.GetOperatorController().GetOperator(1), operator.OpKind(0), 4, 1)

	region := tc.GetRegion(1).Clone()

	// Add new peer.
	re.NoError(dispatchHeartbeat(co, region, stream))
	region = waitAddLearner(re, stream, region, 1)
	re.NoError(dispatchHeartbeat(co, region, stream))
	region = waitPromoteLearner(re, stream, region, 1)

	// If the new peer is pending, the operator will not finish.
	region = region.Clone(core.WithPendingPeers(append(region.GetPendingPeers(), region.GetStorePeer(1))))
	re.NoError(dispatchHeartbeat(co, region, stream))
	waitNoResponse(re, stream)
	re.NotNil(co.GetOperatorController().GetOperator(region.GetID()))

	// The new peer is not pending now, the operator will finish.
	// And we will proceed to remove peer in store 4.
	region = region.Clone(core.WithPendingPeers(nil))
	re.NoError(dispatchHeartbeat(co, region, stream))
	waitRemovePeer(re, stream, region, 4)
	re.NoError(tc.addLeaderRegion(1, 1, 2, 3))
	region = tc.GetRegion(1).Clone()
	re.NoError(dispatchHeartbeat(co, region, stream))
	waitNoResponse(re, stream)
}

func TestShouldRun(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(nil, nil, nil, re)
	tc.coordinator = co
	defer cleanup()

	re.NoError(tc.addLeaderStore(1, 5))
	re.NoError(tc.addLeaderStore(2, 2))
	re.NoError(tc.addLeaderStore(3, 0))
	re.NoError(tc.addLeaderStore(4, 0))
	re.NoError(tc.LoadRegion(1, 1, 2, 3))
	re.NoError(tc.LoadRegion(2, 1, 2, 3))
	re.NoError(tc.LoadRegion(3, 1, 2, 3))
	re.NoError(tc.LoadRegion(4, 1, 2, 3))
	re.NoError(tc.LoadRegion(5, 1, 2, 3))
	re.NoError(tc.LoadRegion(6, 2, 1, 4))
	re.NoError(tc.LoadRegion(7, 2, 1, 4))
	re.False(co.ShouldRun())
	re.Equal(2, tc.GetStoreRegionCount(4))

	testCases := []struct {
		regionID  uint64
		ShouldRun bool
	}{
		{1, false},
		{2, false},
		{3, false},
		{4, false},
		{5, false},
		// store4 needs Collect two region
		{6, false},
		{7, true},
	}

	for _, testCase := range testCases {
		r := tc.GetRegion(testCase.regionID)
		nr := r.Clone(core.WithLeader(r.GetPeers()[0]), core.SetSource(core.Heartbeat))
		re.NoError(tc.processRegionHeartbeat(core.ContextTODO(), nr))
		tc.UpdateAllStoreStatus()
		re.Equal(testCase.ShouldRun, co.ShouldRun())
	}
	nr := &metapb.Region{Id: 6, Peers: []*metapb.Peer{}}
	newRegion := core.NewRegionInfo(nr, nil, core.SetSource(core.Heartbeat))
	re.Error(tc.processRegionHeartbeat(core.ContextTODO(), newRegion))
	re.Equal(7, tc.GetNotFromStorageRegionsCnt())
}

func TestShouldRunWithNonLeaderRegions(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(nil, nil, nil, re)
	tc.coordinator = co
	defer cleanup()

	re.NoError(tc.addLeaderStore(1, 10))
	re.NoError(tc.addLeaderStore(2, 0))
	re.NoError(tc.addLeaderStore(3, 0))
	for i := range 10 {
		re.NoError(tc.LoadRegion(uint64(i+1), 1, 2, 3))
	}
	re.False(co.ShouldRun())
	re.Equal(10, tc.GetStoreRegionCount(1))

	testCases := []struct {
		regionID  uint64
		ShouldRun bool
	}{
		{1, false},
		{2, false},
		{3, false},
		{4, false},
		{5, false},
		{6, false},
		{7, false},
		{8, false},
		{9, false},
		{10, true},
	}

	for _, testCase := range testCases {
		r := tc.GetRegion(testCase.regionID)
		nr := r.Clone(core.WithLeader(r.GetPeers()[0]), core.SetSource(core.Heartbeat))
		re.NoError(tc.processRegionHeartbeat(core.ContextTODO(), nr))
		tc.UpdateAllStoreStatus()
		re.Equal(testCase.ShouldRun, co.ShouldRun())
	}
	nr := &metapb.Region{Id: 9, Peers: []*metapb.Peer{}}
	newRegion := core.NewRegionInfo(nr, nil, core.SetSource(core.Heartbeat))
	re.Error(tc.processRegionHeartbeat(core.ContextTODO(), newRegion))
	re.Equal(10, tc.GetNotFromStorageRegionsCnt())

	// Scheduling starts only after the last stored region has been collected.
	re.Equal(uint64(1), tc.GetRegion(10).GetLeader().GetStoreId())
}

func TestAddScheduler(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(nil, nil, func(co *schedule.Coordinator) { co.Run() }, re)
	defer cleanup()
	controller := co.GetSchedulersController()
	re.Len(controller.GetSchedulerNames(), len(sc.DefaultSchedulers))
	// Remove all default schedulers (dynamically adjusts for NextGen vs Classic)
	for _, schedulerConfig := range sc.DefaultSchedulers {
		schedulerType := types.ConvertOldStrToType[schedulerConfig.Type]
		re.NoError(controller.RemoveScheduler(schedulerType.String()))
	}
	re.Empty(controller.GetSchedulerNames())

	stream := mockhbstream.NewHeartbeatStream()

	// Add stores 1,2,3
	re.NoError(tc.addLeaderStore(1, 1))
	re.NoError(tc.addLeaderStore(2, 1))
	re.NoError(tc.addLeaderStore(3, 1))
	// Add regions 1 with leader in store 1 and followers in stores 2,3
	re.NoError(tc.addLeaderRegion(1, 1, 2, 3))
	// Add regions 2 with leader in store 2 and followers in stores 1,3
	re.NoError(tc.addLeaderRegion(2, 2, 1, 3))
	// Add regions 3 with leader in store 3 and followers in stores 1,2
	re.NoError(tc.addLeaderRegion(3, 3, 1, 2))

	oc := co.GetOperatorController()

	// test ConfigJSONDecoder create
	bl, err := schedulers.CreateScheduler(types.BalanceLeaderScheduler, oc, storage.NewStorageWithMemoryBackend(), schedulers.ConfigJSONDecoder([]byte("{}")))
	re.NoError(err)
	conf, err := bl.EncodeConfig()
	re.NoError(err)
	data := make(map[string]any)
	err = json.Unmarshal(conf, &data)
	re.NoError(err)
	batch := data["batch"].(float64)
	re.Equal(4, int(batch))
	gls, err := schedulers.CreateScheduler(types.GrantLeaderScheduler, oc, storage.NewStorageWithMemoryBackend(), schedulers.ConfigSliceDecoder(types.GrantLeaderScheduler, []string{"0"}), controller.RemoveScheduler)
	re.NoError(err)
	re.Error(controller.AddScheduler(gls))
	re.Error(controller.RemoveScheduler(gls.GetName()))

	gls, err = schedulers.CreateScheduler(types.GrantLeaderScheduler, oc, storage.NewStorageWithMemoryBackend(), schedulers.ConfigSliceDecoder(types.GrantLeaderScheduler, []string{"1"}), controller.RemoveScheduler)
	re.NoError(err)
	re.NoError(controller.AddScheduler(gls))

	_, err = schedulers.CreateScheduler(types.BalanceRangeScheduler, oc, storage.NewStorageWithMemoryBackend(), schedulers.ConfigSliceDecoder(types.BalanceRangeScheduler, []string{}), controller.RemoveScheduler)
	re.Error(err)

	gls, err = schedulers.CreateScheduler(types.BalanceRangeScheduler, oc, storage.NewStorageWithMemoryBackend(), schedulers.ConfigSliceDecoder(types.BalanceRangeScheduler, []string{"learner-scatter", "tiflash", "1h", "test", "100", "200"}), controller.RemoveScheduler)
	re.NoError(err)
	re.NoError(controller.AddScheduler(gls))
	conf, err = gls.EncodeConfig()
	re.NoError(err)
	var cfg []map[string]any

	re.NoError(json.Unmarshal(conf, &cfg))
	re.Equal("learner-scatter", cfg[0]["rule"])
	re.Equal("tiflash", cfg[0]["engine"])
	re.Equal("test", cfg[0]["alias"])
	re.Equal(float64(time.Hour.Nanoseconds()), cfg[0]["timeout"])

	hb, err := schedulers.CreateScheduler(types.BalanceHotRegionScheduler, oc, storage.NewStorageWithMemoryBackend(), schedulers.ConfigJSONDecoder([]byte("{}")))
	re.NoError(err)
	conf, err = hb.EncodeConfig()
	re.NoError(err)
	data = make(map[string]any)
	re.NoError(json.Unmarshal(conf, &data))
	re.Contains(data, "enable-for-tiflash")
	re.Equal("true", data["enable-for-tiflash"].(string))

	// Transfer all leaders to store 1.
	waitOperator(re, co, 2)
	region2 := tc.GetRegion(2)
	re.NoError(dispatchHeartbeat(co, region2, stream))
	region2 = waitTransferLeader(re, stream, region2, 1)
	re.NoError(dispatchHeartbeat(co, region2, stream))
	waitNoResponse(re, stream)

	waitOperator(re, co, 3)
	region3 := tc.GetRegion(3)
	re.NoError(dispatchHeartbeat(co, region3, stream))
	region3 = waitTransferLeader(re, stream, region3, 1)
	re.NoError(dispatchHeartbeat(co, region3, stream))
	waitNoResponse(re, stream)
}

// updateSchedulerConfig reconfigures a running scheduler in place through its HTTP config
// handler — the same path pd-ctl and the API use — and asserts the update was accepted.
func updateSchedulerConfig(re *require.Assertions, controller *schedulers.Controller, name, config string) {
	handler := controller.GetSchedulerHandlers()[name]
	re.NotNil(handler)
	req := httptest.NewRequest(http.MethodPost, "/config", strings.NewReader(config))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	re.Equal(http.StatusOK, recorder.Code)
}

// TestEvictSlowStoreGroupEviction is an end-to-end test driving the real coordinator:
// when several stores in the same isolation domain (zone) report a high disk slow score and
// the placement rules uniformly enforce zone isolation, the scheduler evicts leaders from all
// of them, leaves other zones untouched, and releases the whole group on recovery.
func TestEvictSlowStoreGroupEviction(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(nil, nil, func(co *schedule.Coordinator) { co.Run() }, re)
	defer cleanup()
	controller := co.GetSchedulersController()

	// Reconfigure the already-running evict-slow-store scheduler in place with instant
	// recovery (recovery-duration:0) so the test need not wait out the window. Group
	// eviction stays at its disabled default, so the single-store behavior comes first.
	updateSchedulerConfig(re, controller, types.EvictSlowStoreScheduler.String(),
		`{"recovery-duration":0}`)

	// Every rule enforces zone isolation, so a whole zone is a drainable domain.
	re.NoError(tc.GetRuleManager().SetRule(&placement.Rule{
		GroupID:        placement.DefaultGroupID,
		ID:             placement.DefaultRuleID,
		Role:           placement.Voter,
		Count:          3,
		LocationLabels: []string{"zone", "host"},
		IsolationLevel: "zone",
	}))

	// Topology: zone z1 = {1,2,3}, z2 = {4,5}, z3 = {6}. Leaders on the z1 stores.
	re.NoError(tc.addLabelsStore(1, map[string]string{"zone": "z1"}))
	re.NoError(tc.addLabelsStore(2, map[string]string{"zone": "z1"}))
	re.NoError(tc.addLabelsStore(3, map[string]string{"zone": "z1"}))
	re.NoError(tc.addLabelsStore(10, map[string]string{"zone": "z2"}))
	re.NoError(tc.addLabelsStore(20, map[string]string{"zone": "z2"}))
	re.NoError(tc.addLabelsStore(100, map[string]string{"zone": "z3"}))

	// markSlow feeds a disk slow score through the real store-heartbeat path.
	var interval uint64
	markSlow := func(storeID, score uint64) {
		interval += 10
		req := &pdpb.StoreHeartbeatRequest{Stats: &pdpb.StoreStats{
			StoreId:     storeID,
			Capacity:    100 * units.GiB,
			Available:   50 * units.GiB,
			RegionCount: 1,
			PeerStats:   []*pdpb.PeerStat{},
			Interval:    &pdpb.TimeInterval{StartTimestamp: interval - 10, EndTimestamp: interval},
			SlowScore:   score,
		}}
		re.NoError(tc.HandleStoreHeartbeat(req, &pdpb.StoreHeartbeatResponse{}))
	}

	// one node in zone 1 becomes slow
	markSlow(1, 100)
	testutil.Eventually(re, func() bool {
		return tc.GetStore(1).EvictedAsSlowStore()
	})
	// second node in zone 1 becomes slow
	markSlow(2, 100)
	re.Never(func() bool { // group eviction is disabled by default
		return tc.GetStore(2).EvictedAsSlowStore()
	}, time.Second, time.Millisecond*100)

	// enabling group eviction
	updateSchedulerConfig(re, controller, types.EvictSlowStoreScheduler.String(),
		`{"enable-group-eviction":true, "recovery-duration":0}`)
	// now second store gets evicted as well
	testutil.Eventually(re, func() bool {
		return tc.GetStore(1).EvictedAsSlowStore() && tc.GetStore(2).EvictedAsSlowStore()
	})

	// a node outside the first zone becomes slow
	markSlow(10, 100)
	// then node in the first zone becomes slow
	markSlow(3, 100)
	re.Never(func() bool { // default behavior
		return tc.GetStore(10).EvictedAsSlowStore() || tc.GetStore(3).EvictedAsSlowStore()
	}, time.Second, time.Millisecond*100)

	// a node outside the first zone recovers
	markSlow(10, 0)
	// third node in the first zone is evicted
	testutil.Eventually(re, func() bool {
		return tc.GetStore(1).EvictedAsSlowStore() && tc.GetStore(2).EvictedAsSlowStore() && tc.GetStore(3).EvictedAsSlowStore()
	})

	// Stores in other zones are never evicted.
	re.False(tc.GetStore(10).EvictedAsSlowStore())
	re.False(tc.GetStore(20).EvictedAsSlowStore())
	re.False(tc.GetStore(100).EvictedAsSlowStore())

	// A full groups should recover before leaders are back
	markSlow(1, 0)
	re.Never(func() bool { // default behavior
		return !tc.GetStore(1).EvictedAsSlowStore()
	}, time.Second, time.Millisecond*100)
	// the rest is recovered
	markSlow(2, 0)
	markSlow(3, 0)
	testutil.Eventually(re, func() bool {
		return !tc.GetStore(1).EvictedAsSlowStore() && !tc.GetStore(2).EvictedAsSlowStore() && !tc.GetStore(3).EvictedAsSlowStore()
	})
}

func TestPersistScheduler(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	tc, co, cleanup := prepare(nil, nil, func(co *schedule.Coordinator) { co.Run() }, re)
	hbStreams := co.GetHeartbeatStreams()
	defer cleanup()
	defaultCount := len(sc.DefaultSchedulers)
	// Add stores 1,2
	re.NoError(tc.addLeaderStore(1, 1))
	re.NoError(tc.addLeaderStore(2, 1))

	controller := co.GetSchedulersController()
	re.Len(controller.GetSchedulerNames(), defaultCount)
	oc := co.GetOperatorController()
	storage := tc.storage

	gls1, err := schedulers.CreateScheduler(types.GrantLeaderScheduler, oc, storage, schedulers.ConfigSliceDecoder(types.GrantLeaderScheduler, []string{"1"}), controller.RemoveScheduler)
	re.NoError(err)
	re.NoError(controller.AddScheduler(gls1, "1"))
	evict, err := schedulers.CreateScheduler(types.EvictLeaderScheduler, oc, storage, schedulers.ConfigSliceDecoder(types.EvictLeaderScheduler, []string{"2"}), controller.RemoveScheduler)
	re.NoError(err)
	re.NoError(controller.AddScheduler(evict, "2"))
	re.Len(controller.GetSchedulerNames(), defaultCount+2)
	sches, _, err := storage.LoadAllSchedulerConfigs()
	re.NoError(err)
	re.Len(sches, defaultCount+2)

	// remove all default schedulers
	for _, schedulerConfig := range sc.DefaultSchedulers {
		schedulerType := types.ConvertOldStrToType[schedulerConfig.Type]
		re.NoError(controller.RemoveScheduler(schedulerType.String()))
	}
	// only remains 2 items with independent config.
	re.Len(controller.GetSchedulerNames(), 2)
	re.NoError(co.GetCluster().GetSchedulerConfig().Persist(storage))
	co.Stop()
	co.GetSchedulersController().Wait()
	co.GetWaitGroup().Wait()
	// make a new coordinator for testing
	// whether the schedulers added or removed in dynamic way are recorded in opt
	_, newOpt, err := newTestScheduleConfig()
	re.NoError(err)
	shuffle, err := schedulers.CreateScheduler(types.ShuffleRegionScheduler, oc, storage, schedulers.ConfigJSONDecoder([]byte("null")))
	re.NoError(err)
	re.NoError(controller.AddScheduler(shuffle))
	// suppose we add a new default enable scheduler
	sc.DefaultSchedulers = append(sc.DefaultSchedulers, sc.SchedulerConfig{
		Type: types.SchedulerTypeCompatibleMap[types.ShuffleRegionScheduler],
	})
	defer func() {
		sc.DefaultSchedulers = sc.DefaultSchedulers[:len(sc.DefaultSchedulers)-1]
	}()
	re.Len(newOpt.GetSchedulers(), defaultCount)
	re.NoError(newOpt.Reload(storage))
	// only remains 3 items with independent config.
	sches, _, err = storage.LoadAllSchedulerConfigs()
	re.NoError(err)
	re.Len(sches, 3)

	// option have 9 items because the default scheduler do not remove.
	re.Len(newOpt.GetSchedulers(), defaultCount+3)
	re.NoError(newOpt.Persist(storage))
	tc.SetScheduleConfig(newOpt.GetScheduleConfig())

	tc.UpdateAllStoreStatus()
	co = schedule.NewCoordinator(ctx, tc.RaftCluster, hbStreams)
	co.Run()
	controller = co.GetSchedulersController()
	re.Len(controller.GetSchedulerNames(), 3)
	co.Stop()
	co.GetSchedulersController().Wait()
	co.GetWaitGroup().Wait()
	// suppose restart PD again
	_, newOpt, err = newTestScheduleConfig()
	re.NoError(err)
	re.NoError(newOpt.Reload(storage))
	tc.SetScheduleConfig(newOpt.GetScheduleConfig())
	co = schedule.NewCoordinator(ctx, tc.RaftCluster, hbStreams)
	co.Run()
	controller = co.GetSchedulersController()
	re.Len(controller.GetSchedulerNames(), 3)
	bls, err := schedulers.CreateScheduler(types.BalanceLeaderScheduler, oc, storage, schedulers.ConfigSliceDecoder(types.BalanceLeaderScheduler, []string{"", ""}))
	re.NoError(err)
	re.NoError(controller.AddScheduler(bls))
	brs, err := schedulers.CreateScheduler(types.BalanceRegionScheduler, oc, storage, schedulers.ConfigSliceDecoder(types.BalanceRegionScheduler, []string{"", ""}))
	re.NoError(err)
	re.NoError(controller.AddScheduler(brs))
	re.Len(controller.GetSchedulerNames(), 5)

	// the scheduler option should contain 9 items
	// the `hot scheduler` are disabled
	re.Len(co.GetCluster().GetSchedulerConfig().(*config.PersistOptions).GetSchedulers(), defaultCount+3)
	re.NoError(controller.RemoveScheduler(types.GrantLeaderScheduler.String()))
	// the scheduler that is not enable by default will be completely deleted
	re.Len(co.GetCluster().GetSchedulerConfig().(*config.PersistOptions).GetSchedulers(), defaultCount+2)
	re.Len(controller.GetSchedulerNames(), 4)
	re.NoError(co.GetCluster().GetSchedulerConfig().Persist(co.GetCluster().GetStorage()))
	co.Stop()
	co.GetSchedulersController().Wait()
	co.GetWaitGroup().Wait()
	_, newOpt, err = newTestScheduleConfig()
	re.NoError(err)
	re.NoError(newOpt.Reload(co.GetCluster().GetStorage()))
	tc.SetScheduleConfig(newOpt.GetScheduleConfig())
	co = schedule.NewCoordinator(ctx, tc.RaftCluster, hbStreams)

	co.Run()
	controller = co.GetSchedulersController()
	re.Len(controller.GetSchedulerNames(), 4)
	re.NoError(controller.RemoveScheduler(types.EvictLeaderScheduler.String()))
	re.Len(controller.GetSchedulerNames(), 3)
}

func TestRemoveScheduler(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	tc, co, cleanup := prepare(func(cfg *sc.ScheduleConfig) {
		cfg.ReplicaScheduleLimit = 0
	}, nil, func(co *schedule.Coordinator) { co.Run() }, re)
	hbStreams := co.GetHeartbeatStreams()
	defer cleanup()

	// Add stores 1,2
	re.NoError(tc.addLeaderStore(1, 1))
	re.NoError(tc.addLeaderStore(2, 1))
	defaultCount := len(sc.DefaultSchedulers)
	controller := co.GetSchedulersController()
	re.Len(controller.GetSchedulerNames(), defaultCount)
	oc := co.GetOperatorController()
	storage := tc.storage

	gls1, err := schedulers.CreateScheduler(types.GrantLeaderScheduler, oc, storage, schedulers.ConfigSliceDecoder(types.GrantLeaderScheduler, []string{"1"}), controller.RemoveScheduler)
	re.NoError(err)
	re.NoError(controller.AddScheduler(gls1, "1"))
	re.Len(controller.GetSchedulerNames(), defaultCount+1)
	sches, _, err := storage.LoadAllSchedulerConfigs()
	re.NoError(err)
	re.Len(sches, defaultCount+1)

	// remove all schedulers
	re.NoError(controller.RemoveScheduler(types.GrantLeaderScheduler.String()))
	for _, schedulerType := range types.DefaultSchedulers {
		re.NoError(controller.RemoveScheduler(schedulerType.String()))
	}
	// all removed
	sches, _, err = storage.LoadAllSchedulerConfigs()
	re.NoError(err)
	re.Empty(sches)
	re.Empty(controller.GetSchedulerNames())
	re.NoError(co.GetCluster().GetSchedulerConfig().Persist(co.GetCluster().GetStorage()))
	co.Stop()
	co.GetSchedulersController().Wait()
	co.GetWaitGroup().Wait()

	// suppose restart PD again
	_, newOpt, err := newTestScheduleConfig()
	re.NoError(err)
	re.NoError(newOpt.Reload(tc.storage))
	tc.SetScheduleConfig(newOpt.GetScheduleConfig())
	tc.UpdateAllStoreStatus()
	co = schedule.NewCoordinator(ctx, tc.RaftCluster, hbStreams)
	co.Run()
	re.Empty(controller.GetSchedulerNames())
	// the option remains default scheduler
	re.Len(co.GetCluster().GetSchedulerConfig().(*config.PersistOptions).GetSchedulers(), defaultCount)
	co.Stop()
	co.GetSchedulersController().Wait()
	co.GetWaitGroup().Wait()
}

func TestRestart(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	tc, co, cleanup := prepare(func(cfg *sc.ScheduleConfig) {
		// Turn off balance, we test add replica only.
		cfg.LeaderScheduleLimit = 0
		cfg.RegionScheduleLimit = 0
	}, nil, func(co *schedule.Coordinator) { co.Run() }, re)
	hbStreams := co.GetHeartbeatStreams()
	defer cleanup()

	// Add 3 stores (1, 2, 3) and a region with 1 replica on store 1.
	re.NoError(tc.addRegionStore(1, 1))
	re.NoError(tc.addRegionStore(2, 2))
	re.NoError(tc.addRegionStore(3, 3))
	re.NoError(tc.addLeaderRegion(1, 1))
	region := tc.GetRegion(1)

	// Add 1 replica on store 2.
	stream := mockhbstream.NewHeartbeatStream()
	re.NoError(dispatchHeartbeat(co, region, stream))
	region = waitAddLearner(re, stream, region, 2)
	re.NoError(dispatchHeartbeat(co, region, stream))
	region = waitPromoteLearner(re, stream, region, 2)
	co.Stop()
	co.GetSchedulersController().Wait()
	co.GetWaitGroup().Wait()

	// Recreate coordinator then add another replica on store 3.
	tc.UpdateAllStoreStatus()
	co = schedule.NewCoordinator(ctx, tc.RaftCluster, hbStreams)
	co.Run()
	re.NoError(dispatchHeartbeat(co, region, stream))
	region = waitAddLearner(re, stream, region, 3)
	re.NoError(dispatchHeartbeat(co, region, stream))
	waitPromoteLearner(re, stream, region, 3)
}

func TestPauseScheduler(t *testing.T) {
	re := require.New(t)

	_, co, cleanup := prepare(nil, nil, func(co *schedule.Coordinator) { co.Run() }, re)
	defer cleanup()
	controller := co.GetSchedulersController()
	_, err := controller.IsSchedulerAllowed("test")
	re.Error(err)
	err = controller.PauseOrResumeScheduler(types.BalanceLeaderScheduler.String(), 60)
	re.NoError(err)
	paused, err := controller.IsSchedulerPaused(types.BalanceLeaderScheduler.String())
	re.NoError(err)
	re.True(paused)
	pausedAt, err := controller.GetPausedSchedulerDelayAt(types.BalanceLeaderScheduler.String())
	re.NoError(err)
	resumeAt, err := controller.GetPausedSchedulerDelayUntil(types.BalanceLeaderScheduler.String())
	re.NoError(err)
	re.Equal(int64(60), resumeAt-pausedAt)
	allowed, err := controller.IsSchedulerAllowed(types.BalanceLeaderScheduler.String())
	re.NoError(err)
	re.False(allowed)
}

func BenchmarkPatrolRegion(b *testing.B) {
	re := require.New(b)

	mergeLimit := uint64(4100)
	regionNum := 10000

	tc, co, cleanup := prepare(func(cfg *sc.ScheduleConfig) {
		cfg.MergeScheduleLimit = mergeLimit
	}, nil, nil, re)
	defer cleanup()

	tc.opt.SetSplitMergeInterval(time.Duration(0))
	for i := 1; i < 4; i++ {
		if err := tc.addRegionStore(uint64(i), regionNum, 96); err != nil {
			return
		}
	}
	for i := range regionNum {
		if err := tc.addLeaderRegion(uint64(i), 1, 2, 3); err != nil {
			return
		}
	}

	listen := make(chan int)
	go func() {
		oc := co.GetOperatorController()
		listen <- 0
		for {
			if oc.OperatorCount(operator.OpMerge) == mergeLimit {
				co.Stop()
				return
			}
		}
	}()
	<-listen

	b.ResetTimer()
	checker := co.GetCheckerController()
	checker.PatrolRegions()
}

func waitOperator(re *require.Assertions, co *schedule.Coordinator, regionID uint64) {
	testutil.Eventually(re, func() bool {
		return co.GetOperatorController().GetOperator(regionID) != nil
	})
}

func TestOperatorCount(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(nil, nil, nil, re)
	defer cleanup()
	oc := co.GetOperatorController()
	re.Equal(uint64(0), oc.OperatorCount(operator.OpLeader))
	re.Equal(uint64(0), oc.OperatorCount(operator.OpRegion))

	re.NoError(tc.addLeaderRegion(1, 1))
	re.NoError(tc.addLeaderRegion(2, 2))
	{
		op1 := operator.NewTestOperator(1, tc.GetRegion(1).GetRegionEpoch(), operator.OpLeader)
		oc.AddWaitingOperator(op1)
		re.Equal(uint64(1), oc.OperatorCount(operator.OpLeader)) // 1:leader
		op2 := operator.NewTestOperator(2, tc.GetRegion(2).GetRegionEpoch(), operator.OpLeader)
		oc.AddWaitingOperator(op2)
		re.Equal(uint64(2), oc.OperatorCount(operator.OpLeader)) // 1:leader, 2:leader
		re.True(oc.RemoveOperator(op1))
		re.Equal(uint64(1), oc.OperatorCount(operator.OpLeader)) // 2:leader
	}

	{
		op1 := operator.NewTestOperator(1, tc.GetRegion(1).GetRegionEpoch(), operator.OpRegion)
		oc.AddWaitingOperator(op1)
		re.Equal(uint64(1), oc.OperatorCount(operator.OpRegion)) // 1:region 2:leader
		re.Equal(uint64(1), oc.OperatorCount(operator.OpLeader))
		op2 := operator.NewTestOperator(2, tc.GetRegion(2).GetRegionEpoch(), operator.OpRegion)
		op2.SetPriorityLevel(constant.High)
		oc.AddWaitingOperator(op2)
		re.Equal(uint64(2), oc.OperatorCount(operator.OpRegion)) // 1:region 2:region
		re.Equal(uint64(0), oc.OperatorCount(operator.OpLeader))
	}
}

func TestStoreOverloaded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)

		tc, co, cleanup := prepare(nil, nil, nil, re)
		defer cleanup()
		oc := co.GetOperatorController()
		lb, err := schedulers.CreateScheduler(types.BalanceRegionScheduler, oc, tc.storage, schedulers.ConfigSliceDecoder(types.BalanceRegionScheduler, []string{"", ""}))
		re.NoError(err)
		opt := tc.GetOpts()
		re.NoError(tc.addRegionStore(4, 100))
		re.NoError(tc.addRegionStore(3, 100))
		re.NoError(tc.addRegionStore(2, 100))
		re.NoError(tc.addRegionStore(1, 10))
		re.NoError(tc.addLeaderRegion(1, 2, 3, 4))
		region := tc.GetRegion(1).Clone(core.SetApproximateSize(60))
		err = tc.putRegion(region)
		re.NoError(err)
		start := time.Now()
		{
			ops, _ := lb.Schedule(tc, false /* dryRun */)
			re.Len(ops, 1)
			op1 := ops[0]
			re.NotNil(op1)
			re.True(oc.AddOperator(op1))
			re.True(oc.RemoveOperator(op1))
		}
		// Sample just beyond each interval so the final sample is past the refill deadline.
		synctest.Sleep(time.Nanosecond)
		for {
			synctest.Sleep(time.Millisecond * 10)
			ops, _ := lb.Schedule(tc, false /* dryRun */)
			if time.Since(start) > time.Second {
				break
			}
			re.Empty(ops)
		}

		// reset all stores' limit
		// scheduling one time needs 1/10 seconds
		opt.SetAllStoresLimit(storelimit.AddPeer, 600)
		opt.SetAllStoresLimit(storelimit.RemovePeer, 600)
		synctest.Sleep(time.Second)
		for range 10 {
			ops, _ := lb.Schedule(tc, false /* dryRun */)
			re.Len(ops, 1)
			op := ops[0]
			re.True(oc.AddOperator(op))
			re.True(oc.RemoveOperator(op))
		}
		// sleep 1 seconds to make sure that the token is filled up
		synctest.Sleep(time.Second)
		for range 100 {
			ops, _ := lb.Schedule(tc, false /* dryRun */)
			re.NotEmpty(ops)
		}
	})
}

func TestStoreOverloadedWithReplace(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(nil, nil, nil, re)
	defer cleanup()
	oc := co.GetOperatorController()
	lb, err := schedulers.CreateScheduler(types.BalanceRegionScheduler, oc, tc.storage, schedulers.ConfigSliceDecoder(types.BalanceRegionScheduler, []string{"", ""}))
	re.NoError(err)

	re.NoError(tc.addRegionStore(4, 100))
	re.NoError(tc.addRegionStore(3, 100))
	re.NoError(tc.addRegionStore(2, 100))
	re.NoError(tc.addRegionStore(1, 10))
	re.NoError(tc.addLeaderRegion(1, 2, 3, 4))
	re.NoError(tc.addLeaderRegion(2, 1, 3, 4))
	region := tc.GetRegion(1).Clone(core.SetApproximateSize(60))
	err = tc.putRegion(region)
	re.NoError(err)
	region = tc.GetRegion(2).Clone(core.SetApproximateSize(60))
	err = tc.putRegion(region)
	re.NoError(err)
	op1 := operator.NewTestOperator(1, tc.GetRegion(1).GetRegionEpoch(), operator.OpRegion, operator.AddPeer{ToStore: 1, PeerID: 1})
	re.True(oc.AddOperator(op1))
	op2 := operator.NewTestOperator(1, tc.GetRegion(1).GetRegionEpoch(), operator.OpRegion, operator.AddPeer{ToStore: 2, PeerID: 2})
	op2.SetPriorityLevel(constant.High)
	re.True(oc.AddOperator(op2))
	op3 := operator.NewTestOperator(1, tc.GetRegion(2).GetRegionEpoch(), operator.OpRegion, operator.AddPeer{ToStore: 1, PeerID: 3})
	re.False(oc.AddOperator(op3))
	ops, _ := lb.Schedule(tc, false /* dryRun */)
	re.Empty(ops)
	// make sure that token is filled up
	testutil.Eventually(re, func() bool {
		ops, _ = lb.Schedule(tc, false /* dryRun */)
		return len(ops) != 0
	})
}

func TestDownStoreLimit(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(nil, nil, nil, re)
	defer cleanup()
	oc := co.GetOperatorController()
	rc := co.GetCheckerController().GetRuleChecker()

	err := tc.addRegionStore(1, 100)
	re.NoError(err)
	err = tc.addRegionStore(2, 100)
	re.NoError(err)
	err = tc.addRegionStore(3, 100)
	re.NoError(err)
	err = tc.addLeaderRegion(1, 1, 2, 3)
	re.NoError(err)

	region := tc.GetRegion(1)
	err = tc.setStoreDown(1)
	re.NoError(err)
	err = tc.SetStoreLimit(1, storelimit.RemovePeer, 1)
	re.NoError(err)

	region = region.Clone(core.WithDownPeers([]*pdpb.PeerStats{
		{
			Peer:        region.GetStorePeer(1),
			DownSeconds: 24 * 60 * 60,
		},
	}), core.SetApproximateSize(1), core.SetApproximateKeys(0))
	err = tc.putRegion(region)
	re.NoError(err)
	for i := uint64(1); i < 20; i++ {
		err = tc.addRegionStore(i+3, 100)
		re.NoError(err)
		op := rc.Check(region)
		re.NotNil(op)
		re.True(oc.AddOperator(op))
		oc.RemoveOperator(op)
	}

	region = region.Clone(core.SetApproximateSize(100))
	err = tc.putRegion(region)
	re.NoError(err)
	for i := uint64(20); i < 25; i++ {
		err = tc.addRegionStore(i+3, 100)
		re.NoError(err)
		op := rc.Check(region)
		re.NotNil(op)
		re.True(oc.AddOperator(op))
		oc.RemoveOperator(op)
	}
}

// FIXME: remove after move into schedulers package
type mockLimitScheduler struct {
	schedulers.Scheduler
	limit   uint64
	counter *operator.Controller
	kind    operator.OpKind
}

func (s *mockLimitScheduler) IsScheduleAllowed(sche.SchedulerCluster) bool {
	return s.counter.OperatorCount(s.kind) < s.limit
}

func TestController(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(nil, nil, nil, re)
	defer cleanup()
	oc := co.GetOperatorController()

	re.NoError(tc.addLeaderRegion(1, 1))
	re.NoError(tc.addLeaderRegion(2, 2))
	scheduler, err := schedulers.CreateScheduler(types.BalanceLeaderScheduler, oc, storage.NewStorageWithMemoryBackend(), schedulers.ConfigSliceDecoder(types.BalanceLeaderScheduler, []string{"", ""}))
	re.NoError(err)
	lb := &mockLimitScheduler{
		Scheduler: scheduler,
		counter:   oc,
		kind:      operator.OpLeader,
	}

	sc := schedulers.NewScheduleController(tc.ctx, co.GetCluster(), co.GetOperatorController(), lb)

	for i := schedulers.MinScheduleInterval; sc.GetInterval() != schedulers.MaxScheduleInterval; i = sc.GetNextInterval(i) {
		re.Equal(i, sc.GetInterval())
		re.Empty(sc.Schedule(false))
	}
	// limit = 2
	lb.limit = 2
	// count = 0
	{
		re.True(sc.AllowSchedule(false))
		op1 := operator.NewTestOperator(1, tc.GetRegion(1).GetRegionEpoch(), operator.OpLeader)
		re.Equal(1, oc.AddWaitingOperator(op1))
		// count = 1
		re.True(sc.AllowSchedule(false))
		op2 := operator.NewTestOperator(2, tc.GetRegion(2).GetRegionEpoch(), operator.OpLeader)
		re.Equal(1, oc.AddWaitingOperator(op2))
		// count = 2
		re.False(sc.AllowSchedule(false))
		re.True(oc.RemoveOperator(op1))
		// count = 1
		re.True(sc.AllowSchedule(false))
	}

	op11 := operator.NewTestOperator(1, tc.GetRegion(1).GetRegionEpoch(), operator.OpLeader)
	// add a PriorityKind operator will remove old operator
	{
		op3 := operator.NewTestOperator(2, tc.GetRegion(2).GetRegionEpoch(), operator.OpHotRegion)
		op3.SetPriorityLevel(constant.High)
		re.Equal(1, oc.AddWaitingOperator(op11))
		re.False(sc.AllowSchedule(false))
		re.Equal(1, oc.AddWaitingOperator(op3))
		re.True(sc.AllowSchedule(false))
		re.True(oc.RemoveOperator(op3))
	}

	// add a admin operator will remove old operator
	{
		op2 := operator.NewTestOperator(2, tc.GetRegion(2).GetRegionEpoch(), operator.OpLeader)
		re.Equal(1, oc.AddWaitingOperator(op2))
		re.False(sc.AllowSchedule(false))
		op4 := operator.NewTestOperator(2, tc.GetRegion(2).GetRegionEpoch(), operator.OpAdmin)
		op4.SetPriorityLevel(constant.High)
		re.Equal(1, oc.AddWaitingOperator(op4))
		re.True(sc.AllowSchedule(false))
		re.True(oc.RemoveOperator(op4))
	}

	// test wrong region id.
	{
		op5 := operator.NewTestOperator(3, &metapb.RegionEpoch{}, operator.OpHotRegion)
		re.Equal(0, oc.AddWaitingOperator(op5))
	}

	// test wrong region epoch.
	re.True(oc.RemoveOperator(op11))
	epoch := &metapb.RegionEpoch{
		Version: tc.GetRegion(1).GetRegionEpoch().GetVersion() + 1,
		ConfVer: tc.GetRegion(1).GetRegionEpoch().GetConfVer(),
	}
	{
		op6 := operator.NewTestOperator(1, epoch, operator.OpLeader)
		re.Equal(0, oc.AddWaitingOperator(op6))
	}
	epoch.Version--
	{
		op6 := operator.NewTestOperator(1, epoch, operator.OpLeader)
		re.Equal(1, oc.AddWaitingOperator(op6))
		re.True(oc.RemoveOperator(op6))
	}
}

func TestInterval(t *testing.T) {
	re := require.New(t)

	tc, co, cleanup := prepare(nil, nil, nil, re)
	defer cleanup()

	lb, err := schedulers.CreateScheduler(types.BalanceLeaderScheduler, co.GetOperatorController(), storage.NewStorageWithMemoryBackend(), schedulers.ConfigSliceDecoder(types.BalanceLeaderScheduler, []string{"", ""}))
	re.NoError(err)
	sc := schedulers.NewScheduleController(tc.ctx, co.GetCluster(), co.GetOperatorController(), lb)

	// If no operator for x seconds, the next check should be in x/2 seconds.
	idleSeconds := []int{5, 10, 20, 30, 60}
	for _, n := range idleSeconds {
		sc.SetInterval(schedulers.MinScheduleInterval)
		for totalSleep := time.Duration(0); totalSleep <= time.Second*time.Duration(n); totalSleep += sc.GetInterval() {
			re.Empty(sc.Schedule(false))
		}
		re.Less(sc.GetInterval(), time.Second*time.Duration(n/2))
	}
}

func TestCheckStoresWithPartialRegionCollection(t *testing.T) {
	for _, mode := range []struct {
		name        string
		independent bool
	}{
		{name: "integrated"},
		{name: "independent", independent: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			for _, tc := range []struct {
				name              string
				collected         int
				reported          uint32
				unassigned        int
				schedulerPrepared bool
				recheck           bool
				integratedState   metapb.NodeState
				independentState  metapb.NodeState
			}{
				{name: "89 percent", collected: 89},
				{name: "90 percent", collected: 90, integratedState: metapb.NodeState_Serving, independentState: metapb.NodeState_Serving},
				{name: "99 percent", collected: 99, integratedState: metapb.NodeState_Serving, independentState: metapb.NodeState_Serving},
				{name: "all collected", collected: 100, integratedState: metapb.NodeState_Serving, independentState: metapb.NodeState_Serving},
				{name: "reported count incomplete", collected: 90, reported: 101, independentState: metapb.NodeState_Serving},
				{name: "global count incomplete", collected: 90, unassigned: 12, independentState: metapb.NodeState_Serving},
				{name: "collection drops after preparation", collected: 90, recheck: true, integratedState: metapb.NodeState_Serving, independentState: metapb.NodeState_Serving},
				{name: "scheduler already prepared", collected: 89, schedulerPrepared: true, integratedState: metapb.NodeState_Serving, independentState: metapb.NodeState_Serving},
			} {
				t.Run(tc.name, func(t *testing.T) {
					re := require.New(t)
					ctx := t.Context()
					_, opt, err := newTestScheduleConfig()
					re.NoError(err)
					cfg := opt.GetReplicationConfig()
					cfg.EnablePlacementRules = false
					cfg.MaxReplicas = 1
					opt.SetReplicationConfig(cfg)
					cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
					cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
					if mode.independent {
						cluster.SetServiceIndependent(mcsconstant.SchedulingServiceName)
					}
					if tc.schedulerPrepared {
						cluster.SetPrepared()
					}
					now := time.Now()
					for _, store := range newTestStores(2, "6.0.0") {
						meta := store.GetMeta()
						meta.StartTimestamp = now.Add(-time.Hour).Unix()
						reported := uint32(100)
						if meta.GetId() == 1 && tc.reported != 0 {
							reported = tc.reported
						}
						if meta.GetId() == 2 {
							meta.NodeState = metapb.NodeState_Preparing
						}
						cluster.PutStore(core.NewStoreInfo(meta,
							core.SetLastHeartbeatTS(now), core.SetRegionSize(1000),
							core.SetStoreStats(&pdpb.StoreStats{RegionCount: reported})))
					}
					for i := range 200 {
						storeID := uint64(i/100 + 1)
						peer := &metapb.Peer{Id: uint64(i + 1), StoreId: storeID}
						meta := newTestRegionMeta(uint64(i + 1))
						meta.Peers = []*metapb.Peer{peer}
						source := core.Storage
						if storeID == 2 || i < tc.collected {
							source = core.Heartbeat
						}
						cluster.PutRegion(core.NewRegionInfo(meta, peer, core.SetSource(source), core.SetApproximateSize(10)))
					}
					for i := range tc.unassigned {
						cluster.PutRegion(core.NewRegionInfo(newTestRegionMeta(uint64(201+i)), nil, core.SetSource(core.Storage)))
					}

					// Store preparation must retain its thresholds without lowering the scheduler's 100% gate.
					re.Equal(100, cluster.GetStoreRegionCount(1))
					re.Equal(tc.collected, cluster.GetNotFromStorageRegionsCntByStore(1))
					schedulerPrepared := tc.schedulerPrepared || tc.collected == 100
					cluster.UpdateAllStoreStatus()
					re.Equal(schedulerPrepared, cluster.coordinator.ShouldRun())
					re.Less(cluster.GetStore(2).GetUptime(), opt.GetMaxStorePreparingTime())
					cluster.checkStores()
					state := tc.integratedState
					if mode.independent {
						state = tc.independentState
					}
					re.Equal(state, cluster.GetStore(2).GetNodeState())
					re.Equal(schedulerPrepared, cluster.IsPrepared())
					if tc.recheck {
						cluster.PutStore(cluster.GetStore(1).Clone(core.SetStoreStats(&pdpb.StoreStats{RegionCount: 200})))
						for _, storeID := range []uint64{3, 4} {
							if storeID == 4 {
								// A new coordinator must collect its own preparation evidence.
								cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
							}
							meta := newTestStores(storeID, "6.0.0")[storeID-1].GetMeta()
							meta.NodeState = metapb.NodeState_Preparing
							meta.StartTimestamp = now.Add(-time.Hour).Unix()
							cluster.PutStore(core.NewStoreInfo(meta,
								core.SetLastHeartbeatTS(now), core.SetRegionSize(1000),
								core.SetStoreStats(&pdpb.StoreStats{RegionCount: 100})))
							for i := range uint64(100) {
								id := (storeID-1)*100 + i + 1
								peer := &metapb.Peer{Id: id, StoreId: storeID}
								region := newTestRegionMeta(id)
								region.Peers = []*metapb.Peer{peer}
								cluster.PutRegion(core.NewRegionInfo(region, peer, core.SetSource(core.Heartbeat), core.SetApproximateSize(10)))
							}
							re.False(cluster.coordinator.ShouldRun())
							cluster.checkStores()
							state := metapb.NodeState_Serving
							if storeID == 4 && !mode.independent {
								state = metapb.NodeState_Preparing
							}
							re.Equal(state, cluster.GetStore(storeID).GetNodeState())
						}
					}
				})
			}
		})
	}
}

func TestConcurrentStoreStats(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
	cluster.ruleManager = placement.NewRuleManager(ctx, storage.NewStorageWithMemoryBackend(), cluster, cluster.GetOpts())
	if opt.IsPlacementRulesEnabled() {
		err := cluster.ruleManager.Initialize(opt.GetMaxReplicas(), opt.GetLocationLabels(), opt.GetIsolationLevel(), false)
		if err != nil {
			panic(err)
		}
	}

	storeCount := uint64(100)
	replica := cluster.GetReplicationConfig().MaxReplicas

	// Add regions to the cluster.
	regions := newTestRegions(storeCount+1, storeCount+1, replica)
	for _, region := range regions {
		re.NoError(cluster.putRegion(region))
	}
	for i := range storeCount {
		re.NotZero(cluster.GetStoreRegionCount(i + 1))
	}

	// Add stores to the cluster.
	for i := uint64(1); i <= storeCount; i++ {
		store := &metapb.Store{
			Id:            i,
			Address:       fmt.Sprintf("mock://tikv-%d:%d", i, i),
			StatusAddress: fmt.Sprintf("mock://tikv-%d:%d", i, i+1),
			Version:       "2.0.0",
			DeployPath:    getTestDeployPath(i),
			NodeState:     metapb.NodeState_Preparing,
		}
		err = cluster.PutMetaStore(store)
		re.NoError(err)
		// avoid store is buried
		req := &pdpb.StoreHeartbeatRequest{}
		resp := &pdpb.StoreHeartbeatResponse{}
		req.Stats = &pdpb.StoreStats{
			StoreId:     i,
			Capacity:    100,
			Available:   50,
			RegionCount: 1,
		}
		re.NoError(cluster.HandleStoreHeartbeat(req, resp))
	}
	re.Equal(int(storeCount), cluster.GetStoreCount())

	// Try to remove store and check store state at the same time.
	// If we remove store first, the store state will be in removing state.
	// If we check store state first, the store state will be changed to state serving and then removing.
	wg := sync.WaitGroup{}
	for i := range storeCount {
		if len(cluster.getUpTikvStores()) == int(replica) {
			// it means we can't remove store anymore
			break
		}
		storeID := i + 1
		wg.Go(func() {
			cluster.UpdateAllStoreStatus()
			cluster.checkStores()
		})
		re.NoError(cluster.RemoveStore(storeID, false))
		testutil.Eventually(re, func() bool {
			return metapb.NodeState_Removing == cluster.GetStore(storeID).GetNodeState()
		})
	}
	wg.Wait()
}

func TestCheckStoresUpCountWithLowSpace(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.coordinator = schedule.NewCoordinator(ctx, cluster, nil)
	cluster.ruleManager = placement.NewRuleManager(ctx, storage.NewStorageWithMemoryBackend(), cluster, cluster.GetOpts())
	if opt.IsPlacementRulesEnabled() {
		err := cluster.ruleManager.Initialize(opt.GetMaxReplicas(), opt.GetLocationLabels(), opt.GetIsolationLevel(), false)
		if err != nil {
			panic(err)
		}
	}

	// Add stores with low space to the cluster.
	storeCount := uint64(3)
	for i := uint64(1); i <= storeCount; i++ {
		store := &metapb.Store{
			Id:            i,
			Address:       fmt.Sprintf("mock://tikv-%d:%d", i, i),
			StatusAddress: fmt.Sprintf("mock://tikv-%d:%d", i, i+1),
			Version:       "2.0.0",
			DeployPath:    getTestDeployPath(i),
			NodeState:     metapb.NodeState_Preparing,
		}
		err = cluster.PutMetaStore(store)
		re.NoError(err)
		req := &pdpb.StoreHeartbeatRequest{}
		resp := &pdpb.StoreHeartbeatResponse{}
		req.Stats = &pdpb.StoreStats{
			StoreId:     i,
			Capacity:    100 * 1024, // 100 GiB
			Available:   1 * 1024,   // 1 GiB
			RegionCount: 1,
		}
		re.NoError(cluster.HandleStoreHeartbeat(req, resp))
	}
	re.Equal(int(storeCount), cluster.GetStoreCount())

	upStoreCount := 0
	regionSizes := newRegionSizeCache(cluster.GetRegionSizeByRange)
	for _, s := range cluster.GetStores() {
		isUp, _ := cluster.checkStore(s.GetID(), regionSizes, regionSizes)
		if isUp {
			upStoreCount++
		}
	}
	re.Equal(0, upStoreCount, "upStoreCount should be 0 when store is low space")

	// Add stores to the cluster.
	for i := uint64(1); i <= storeCount; i++ {
		req := &pdpb.StoreHeartbeatRequest{}
		resp := &pdpb.StoreHeartbeatResponse{}
		req.Stats = &pdpb.StoreStats{
			StoreId:     i,
			Capacity:    100 * 1024, // 100 GiB
			Available:   50 * 1024,  // 50 GiB
			RegionCount: 1,
		}
		re.NoError(cluster.HandleStoreHeartbeat(req, resp))
	}
	regionSizes = newRegionSizeCache(cluster.GetRegionSizeByRange)
	for _, s := range cluster.GetStores() {
		isUp, _ := cluster.checkStore(s.GetID(), regionSizes, regionSizes)
		if isUp {
			upStoreCount++
		}
	}
	re.Equal(int(storeCount), upStoreCount, "upStoreCount should be 3 when store is not low space")
}

func waitAddLearner(re *require.Assertions, stream mockhbstream.HeartbeatStream, region *core.RegionInfo, storeID uint64) *core.RegionInfo {
	var res *pdpb.RegionHeartbeatResponse
	testutil.Eventually(re, func() bool {
		if r := stream.Recv(); r != nil {
			res = r.(*pdpb.RegionHeartbeatResponse)
			return res.GetRegionId() == region.GetID() &&
				res.GetChangePeer().GetChangeType() == eraftpb.ConfChangeType_AddLearnerNode &&
				res.GetChangePeer().GetPeer().GetStoreId() == storeID
		}
		return false
	})
	return region.Clone(
		core.WithAddPeer(res.GetChangePeer().GetPeer()),
		core.WithIncConfVer(),
	)
}

func waitPromoteLearner(re *require.Assertions, stream mockhbstream.HeartbeatStream, region *core.RegionInfo, storeID uint64) *core.RegionInfo {
	var res *pdpb.RegionHeartbeatResponse
	testutil.Eventually(re, func() bool {
		if r := stream.Recv(); r != nil {
			res = r.(*pdpb.RegionHeartbeatResponse)
			return res.GetRegionId() == region.GetID() &&
				res.GetChangePeer().GetChangeType() == eraftpb.ConfChangeType_AddNode &&
				res.GetChangePeer().GetPeer().GetStoreId() == storeID
		}
		return false
	})
	// Remove learner than add voter.
	return region.Clone(
		core.WithRemoveStorePeer(storeID),
		core.WithAddPeer(res.GetChangePeer().GetPeer()),
	)
}

func waitRemovePeer(re *require.Assertions, stream mockhbstream.HeartbeatStream, region *core.RegionInfo, storeID uint64) *core.RegionInfo {
	var res *pdpb.RegionHeartbeatResponse
	testutil.Eventually(re, func() bool {
		if r := stream.Recv(); r != nil {
			res = r.(*pdpb.RegionHeartbeatResponse)
			return res.GetRegionId() == region.GetID() &&
				res.GetChangePeer().GetChangeType() == eraftpb.ConfChangeType_RemoveNode &&
				res.GetChangePeer().GetPeer().GetStoreId() == storeID
		}
		return false
	})
	return region.Clone(
		core.WithRemoveStorePeer(storeID),
		core.WithIncConfVer(),
	)
}

func waitTransferLeader(re *require.Assertions, stream mockhbstream.HeartbeatStream, region *core.RegionInfo, storeID uint64) *core.RegionInfo {
	var res *pdpb.RegionHeartbeatResponse
	testutil.Eventually(re, func() bool {
		if r := stream.Recv(); r != nil {
			res = r.(*pdpb.RegionHeartbeatResponse)
			if res.GetRegionId() == region.GetID() {
				for _, peer := range append(res.GetTransferLeader().GetPeers(), res.GetTransferLeader().GetPeer()) {
					if peer.GetStoreId() == storeID {
						return true
					}
				}
			}
		}
		return false
	})
	return region.Clone(
		core.WithLeader(region.GetStorePeer(storeID)),
	)
}

func waitNoResponse(re *require.Assertions, stream mockhbstream.HeartbeatStream) {
	testutil.Eventually(re, func() bool {
		res := stream.Recv()
		return res == nil
	})
}

// affinityLimitBlocker blocks the first read of the affinity schedule limit.
// Without Regions, only the affinity balancer reads it.
type affinityLimitBlocker struct {
	sc.CheckerConfigProvider
	once             sync.Once
	entered, release chan struct{}
}

func (c *affinityLimitBlocker) GetAffinityScheduleLimit() uint64 {
	c.once.Do(func() {
		close(c.entered)
		<-c.release
	})
	return c.CheckerConfigProvider.GetAffinityScheduleLimit()
}

type affinityLimitCluster struct {
	*RaftCluster
	limit *affinityLimitBlocker
}

func (c *affinityLimitCluster) GetCheckerConfig() sc.CheckerConfigProvider { return c.limit }

// TestSchedulingCoordinatorAndAffinityBalancerLifecycle checks that taking
// scheduling jobs back cancels the inactive coordinator and that stopping
// scheduling jobs waits for the affinity balancer before re-election.
func TestSchedulingCoordinatorAndAffinityBalancerLifecycle(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.regionLabeler, err = labeler.NewRegionLabeler(ctx, cluster.storage, 5*time.Second)
	re.NoError(err)
	cluster.affinityManager, err = affinity.NewManager(ctx, cluster.storage, cluster, cluster.GetOpts(), cluster.regionLabeler)
	re.NoError(err)
	hbStreams := hbstream.NewTestHeartbeatStreams(ctx, cluster.BasicCluster, false)
	t.Cleanup(hbStreams.Close)

	cluster.initCoordinator(cluster.ctx, cluster, hbStreams)
	inactive := cluster.GetCoordinator()

	limit := &affinityLimitBlocker{
		CheckerConfigProvider: cluster.GetCheckerConfig(),
		entered:               make(chan struct{}),
		release:               make(chan struct{}),
	}
	release := sync.OnceFunc(func() { close(limit.release) })
	defer release()
	cluster.startSchedulingJobs(&affinityLimitCluster{RaftCluster: cluster, limit: limit}, hbStreams)
	re.NotSame(inactive, cluster.GetCoordinator())
	re.ErrorIs(inactive.GetOperatorController().Ctx().Err(), context.Canceled)

	select {
	case <-limit.entered:
	case <-time.After(10 * time.Second):
		re.FailNow("the affinity balancer did not run")
	}

	stopped := make(chan bool, 1)
	go func() {
		stopped <- cluster.stopSchedulingJobs()
	}()
	select {
	case <-stopped:
		re.FailNow("the scheduling jobs stopped while the affinity balancer was running")
	case <-time.After(100 * time.Millisecond):
	}
	release()
	re.True(<-stopped)
	re.NoError(cluster.InitCluster(cluster.id, cluster.opt, nil, nil))
}

func TestStopDoesNotHoldClusterLockWhileWaitingSchedulingJobs(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)

	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.heartbeatRunner = ratelimit.NewSyncRunner()
	cluster.miscRunner = ratelimit.NewSyncRunner()
	cluster.logRunner = ratelimit.NewSyncRunner()
	cluster.syncRegionRunner = ratelimit.NewSyncRunner()
	cluster.tsoAllocator = nil
	cluster.running = true

	cluster.coordinator = schedule.NewCoordinator(cluster.ctx, cluster, nil)
	cluster.schedulingController.running = true

	blockedOnClusterLock := make(chan struct{})
	cluster.schedulingController.wg.Go(func() {
		<-cluster.schedulingController.ctx.Done()
		cluster.RLock()
		close(blockedOnClusterLock)
		cluster.RUnlock()
	})

	stopped := make(chan struct{})
	go func() {
		cluster.Stop()
		close(stopped)
	}()

	select {
	case <-blockedOnClusterLock:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for scheduling job shutdown")
	}

	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("raft cluster stop blocked on scheduling jobs while holding cluster lock")
	}
}

func TestBoundaryLookupDuringSchedulingControllerReinit(t *testing.T) {
	re := require.New(t)
	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	allocator := mockid.NewIDAllocator()
	cluster := newTestRaftCluster(t.Context(), allocator, opt, storage.NewStorageWithMemoryBackend())

	// The old session has no watcher. Keep lookups running while the next
	// session replaces the controller to catch unsynchronized controller reads.
	started := make(chan struct{})
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		const id = keyspaceconstant.StartKeyspaceID
		ids := &keyspace.IDRange{Start: id, End: id}
		lookup := func() {
			_, _, ready := cluster.GetKeyspaceBoundaryIDs(nil, ids, 1, true)
			assert.False(t, ready)
		}
		lookup()
		close(started)
		for {
			lookup()
			select {
			case <-stop:
				return
			default:
			}
		}
	})
	<-started
	cluster.Lock()
	err = cluster.InitCluster(allocator, opt, nil, nil)
	cluster.Unlock()
	close(stop)
	wg.Wait()
	re.NoError(err)
}

func BenchmarkHandleStatsAsync(b *testing.B) {
	re := require.New(b)
	// Setup: create a new instance of Cluster
	ctx := b.Context()
	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	c := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	c.coordinator = schedule.NewCoordinator(ctx, c, nil)
	c.SetPrepared()
	region := core.NewRegionInfo(&metapb.Region{
		Id: 1,
		RegionEpoch: &metapb.RegionEpoch{
			ConfVer: 1,
			Version: 1,
		},
		StartKey: []byte{byte(2)},
		EndKey:   []byte{byte(3)},
		Peers:    []*metapb.Peer{{Id: 11, StoreId: uint64(1)}},
	}, nil,
		core.SetApproximateSize(10),
		core.SetReportInterval(0, 10),
	)
	// Reset timer after setup

	// Run HandleStatsAsync b.N times
	for b.Loop() {
		cluster.HandleStatsAsync(c, region)
	}
}

func BenchmarkHandleRegionHeartbeat(b *testing.B) {
	re := require.New(b)
	// Setup: create a new instance of Cluster
	ctx := b.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	c := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	c.coordinator = schedule.NewCoordinator(ctx, c, nil)
	c.SetPrepared()
	log.SetLevel(logutil.StringToZapLogLevel("fatal"))
	peers := []*metapb.Peer{
		{Id: 11, StoreId: 1},
		{Id: 22, StoreId: 2},
		{Id: 33, StoreId: 3},
	}
	queryStats := &pdpb.QueryStats{
		Get:                    5,
		Coprocessor:            6,
		Scan:                   7,
		Put:                    8,
		Delete:                 9,
		DeleteRange:            10,
		AcquirePessimisticLock: 11,
		Rollback:               12,
		Prewrite:               13,
		Commit:                 14,
	}
	interval := &pdpb.TimeInterval{StartTimestamp: 0, EndTimestamp: 10}
	downPeers := []*pdpb.PeerStats{{Peer: peers[1], DownSeconds: 100}, {Peer: peers[2], DownSeconds: 100}}
	pendingPeers := []*metapb.Peer{peers[1], peers[2]}

	var requests []*pdpb.RegionHeartbeatRequest
	for i := range 1000000 {
		request := &pdpb.RegionHeartbeatRequest{
			Region:          &metapb.Region{Id: 10, Peers: peers, StartKey: []byte{byte(i)}, EndKey: []byte{byte(i + 1)}},
			Leader:          peers[0],
			DownPeers:       downPeers,
			PendingPeers:    pendingPeers,
			BytesWritten:    10,
			BytesRead:       20,
			KeysWritten:     100,
			KeysRead:        200,
			ApproximateSize: 30 * units.MiB,
			ApproximateKeys: 300,
			Interval:        interval,
			QueryStats:      queryStats,
			Term:            1,
			CpuUsage:        100,
		}
		requests = append(requests, request)
	}
	flowRoundDivisor := core.GetFlowRoundDivisorByDigit(opt.GetPDServerConfig().FlowRoundByDigit)

	// Reset timer after setup
	b.ResetTimer()
	// Run HandleRegionHeartbeat b.N times
	for i := range b.N {
		region := core.RegionFromHeartbeat(requests[i], flowRoundDivisor)
		err := c.HandleRegionHeartbeat(region)
		re.NoError(err)
	}
}
