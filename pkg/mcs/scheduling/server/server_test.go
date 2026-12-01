// Copyright 2026 TiKV Project Authors.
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

package server

import (
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc/metadata"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/schedulingpb"

	"github.com/tikv/pd/pkg/core"
	coreconstant "github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/mcs/scheduling/server/config"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/ratelimit"
	sc "github.com/tikv/pd/pkg/schedule/config"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/statistics"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestStopCluster(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	hbStreams := hbstream.NewHeartbeatStreams(ctx, constant.SchedulingServiceName, core.NewBasicCluster())
	storage := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	cluster := &Cluster{hbStreams: hbStreams, storage: storage}

	s := &Server{}
	s.cluster.Store(cluster)

	s.stopCluster()

	re.Nil(s.GetCluster())
	re.Nil(cluster.GetHeartbeatStreams())
	re.Nil(cluster.GetStorage())
}

func TestRegionStatisticsExternalChanges(t *testing.T) {
	for _, placementRules := range []bool{false, true} {
		t.Run(fmt.Sprintf("placement-rules=%t", placementRules), func(t *testing.T) {
			re := require.New(t)
			cfg, err := GenerateConfig(&config.Config{})
			re.NoError(err)
			cfg.Replication.EnablePlacementRules = placementRules
			persistConfig := config.NewPersistConfig(cfg, nil)
			basicCluster := core.NewBasicCluster()
			hbStreams := hbstream.NewHeartbeatStreams(t.Context(), constant.SchedulingServiceName, basicCluster)
			store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
			cluster, err := NewCluster(t.Context(), persistConfig, store, basicCluster, hbStreams, nil, nil, "")
			re.NoError(err)
			t.Cleanup(func() {
				cluster.cancel()
				cluster.cleanupRuntimeResources()
			})
			if placementRules {
				re.NoError(cluster.ruleManager.SetRule(&placement.Rule{
					GroupID: placement.DefaultGroupID,
					ID:      placement.DefaultRuleID,
					Role:    placement.Voter,
					Count:   persistConfig.GetMaxReplicas(),
				}))
			}
			for id := uint64(1); id <= 3; id++ {
				basicCluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: id, NodeState: metapb.NodeState_Serving}))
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
				saveKV, saveCache, _, _ := core.GenerateRegionGuideFunc(false)(core.ContextTODO(), region, cluster.GetRegion(region.GetID()))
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
					persistConfig.SetMaxReplicas(replicas)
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
				for _, state := range []metapb.StoreState{metapb.StoreState_Offline, metapb.StoreState_Up} {
					basicCluster.PutStore(basicCluster.GetStore(1).Clone(core.SetStoreState(state, false)))
					assertStats(t, false, false, state == metapb.StoreState_Offline)
				}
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
					basicCluster.PutStore(basicCluster.GetStore(1).Clone(core.SetStoreState(metapb.StoreState_Offline, false)))
					assertStats(t, false, false, true)
					basicCluster.PutStore(basicCluster.GetStore(1).Clone(core.SetStoreState(metapb.StoreState_Up)))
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

				basicCluster.PutStore(basicCluster.GetStore(1).Clone(core.SetStoreState(metapb.StoreState_Offline, false)))
				ctx := core.ContextTODO()
				ctx.TaskRunner = runner
				saveKV, saveCache, _, _ := core.GenerateRegionGuideFunc(false)(ctx, region, cluster.GetRegion(region.GetID()))
				re.False(saveKV)
				re.False(saveCache)
				re.NoError(cluster.processRegionHeartbeat(ctx, region.Clone()))
				testutil.Eventually(re, func() bool { return limiter.GetWaitingTasksNum() == 1 })
				re.False(cluster.regionStats.IsRegionStatsType(region.GetID(), statistics.OfflinePeer))

				// Recover before collection. The replica change also proves that
				// the queued observation ran.
				basicCluster.PutStore(basicCluster.GetStore(1).Clone(core.SetStoreState(metapb.StoreState_Up)))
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

type schedulerWithBlockingCleanup struct {
	schedulers.Scheduler
	cleanupEntered chan struct{}
	resumeCleanup  <-chan struct{}
}

func (s *schedulerWithBlockingCleanup) CleanConfig(cluster sche.SchedulerCluster) {
	close(s.cleanupEntered)
	<-s.resumeCleanup
	s.Scheduler.CleanConfig(cluster)
}

func TestSchedulerReconciliationDoesNotWaitForRemoval(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	schedulers.Register()
	cfg, err := GenerateConfig(&config.Config{})
	re.NoError(err)
	a := sc.SchedulerConfig{Type: types.SchedulerTypeCompatibleMap[types.ShuffleLeaderScheduler]}
	b := sc.SchedulerConfig{Type: types.SchedulerTypeCompatibleMap[types.BalanceLeaderScheduler]}
	cfg.Schedule.Schedulers = sc.SchedulerConfigs{a, b}
	persistConfig := config.NewPersistConfig(cfg, nil)
	basicCluster := core.NewBasicCluster()
	hbStreams := hbstream.NewHeartbeatStreams(ctx, constant.SchedulingServiceName, basicCluster)
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	cluster, err := NewCluster(ctx, persistConfig, store, basicCluster, hbStreams, nil, nil, "")
	re.NoError(err)
	coordinator := cluster.GetCoordinator()
	controller := coordinator.GetSchedulersController()
	t.Cleanup(func() {
		cluster.StopBackgroundJobs()
		controller.Wait()
		cluster.cleanupRuntimeResources()
	})

	addBlockingScheduler := func(typ types.CheckerSchedulerType) (<-chan struct{}, func()) {
		t.Helper()
		scheduler, err := schedulers.CreateScheduler(typ, coordinator.GetOperatorController(), store,
			schedulers.ConfigSliceDecoder(typ, nil))
		re.NoError(err)
		cleanupEntered, resumeCleanup := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(resumeCleanup) })
		t.Cleanup(release)
		re.NoError(controller.AddScheduler(&schedulerWithBlockingCleanup{
			Scheduler:      scheduler,
			cleanupEntered: cleanupEntered,
			resumeCleanup:  resumeCleanup,
		}))
		return cleanupEntered, release
	}
	aCleaning, releaseA := addBlockingScheduler(types.ShuffleLeaderScheduler)
	bCleaning, releaseB := addBlockingScheduler(types.BalanceLeaderScheduler)
	coordinator.InitSchedulers(true)
	// Let the initial reconciliation observe A's disable without queuing a
	// second config notification.
	a.Disable = true
	persistConfig.SetSchedulers(sc.SchedulerConfigs{a, b})
	cluster.heartbeatRunner.Start(ctx)
	cluster.miscRunner.Start(ctx)
	cluster.logRunner.Start(ctx)
	cluster.running.Store(true)
	cluster.wg.Add(1)
	go cluster.updateScheduler()

	aName := types.ShuffleLeaderScheduler.String()
	oldA := controller.GetScheduler(aName)
	re.NotNil(oldA)
	waitForCleanup := func(entered <-chan struct{}, name string) {
		t.Helper()
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatalf("scheduler %s did not start cleanup", name)
		}
	}

	waitForCleanup(aCleaning, aName)

	// Reconciliation must see A's re-enable before starting B's removal.
	// Keep B's cleanup blocked too so only A's completion can wake the next pass.
	a.Disable, b.Disable = false, true
	persistConfig.SetSchedulers(sc.SchedulerConfigs{a, b})
	waitForCleanup(bCleaning, types.BalanceLeaderScheduler.String())
	re.Same(oldA, controller.GetScheduler(aName))

	// As with the RaftKV2 auto-enable path, this scheduler is added locally
	// after the removal scan takes its snapshot, without changing PD config.
	localType := types.EvictSlowTrendScheduler
	local, err := schedulers.CreateScheduler(localType, coordinator.GetOperatorController(), store,
		schedulers.ConfigSliceDecoder(localType, nil))
	re.NoError(err)
	re.NoError(controller.AddScheduler(local))

	releaseA()
	testutil.Eventually(re, func() bool {
		current := controller.GetScheduler(aName)
		return current != nil && current != oldA
	}, testutil.WithWaitFor(5*time.Second))

	// Run shutdown without a coordinator job in the cluster's WaitGroup:
	// the config loop can exit even though B has not finished removal.
	stopped := make(chan struct{})
	go func() {
		cluster.StopBackgroundJobs()
		close(stopped)
	}()
	t.Cleanup(func() {
		releaseB()
		<-stopped
	})
	<-cluster.ctx.Done()
	cluster.wg.Wait()

	// The pass that rebuilt A did not start removing the local scheduler.
	handler, exists := controller.GetSchedulerHandlers()[local.GetName()]
	re.True(exists, "another scheduler's removal completion must not remove the local scheduler")
	re.Same(local, handler)

	select {
	case <-stopped:
		t.Fatal("shutdown returned before B finished removal")
	case <-time.After(100 * time.Millisecond):
	}
	releaseB()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not return after B finished removal")
	}
	re.Nil(controller.GetScheduler(types.BalanceLeaderScheduler.String()))
}

func TestGetClusterBeforeStoredDoesNotPanic(t *testing.T) {
	re := require.New(t)
	s := &Server{}

	re.NotPanics(func() {
		re.Nil(s.GetCluster())
		re.Nil(s.GetBasicCluster())
	})
}

// TestMultipleLeaderTermsNoHbStreamGoroutineLeak is a regression test for the
// production memory leak where each leader→follower transition left behind a
// leaked hbstream.run() goroutine. The leaked goroutines held a strong GC root
// to their term's BasicCluster via the storeInformer field, preventing the
// full region tree (~400 MB/term) from being collected. Four leaked goroutines
// were confirmed in the follower heap profile (IDs 11227, 1829530, 3823982,
// 9489109) with a total inuse heap of 1641 MB.
//
// The fix: stopCluster() calls cleanupRuntimeResources() which calls
// hbStreams.Close(). Close() cancels hbStreamCtx and waits (wg.Wait) for
// run() to exit before returning. The test exploits the LIFO ordering of
// deferred calls — goleak fires before cancel() — so any goroutine still
// blocking on ctx.Done() (instead of having been stopped by Close()) is
// detected as a leak.
func TestMultipleLeaderTermsNoHbStreamGoroutineLeak(t *testing.T) {
	// Simulate the server-level root context shared across all leadership terms.
	ctx := t.Context() // executes LAST (registered first)
	// goleak executes FIRST (registered second, LIFO), before cancel().
	// Goroutines that have not yet exited via Close() are still blocked on
	// ctx.Done() at this point and will be detected as leaks.
	defer goleak.VerifyNone(t, testutil.LeakOptions...)

	s := &Server{}

	// Simulate 4 leader→follower transitions on the same server instance,
	// matching the 4 leaked goroutines observed in the production profile.
	for range 4 {
		hbStreams := hbstream.NewHeartbeatStreams(ctx, constant.SchedulingServiceName, core.NewBasicCluster())
		s.cluster.Store(&Cluster{
			hbStreams: hbStreams,
			storage:   endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil),
		})
		s.stopCluster()
	}

	// After all terms, GetCluster() must return nil so incoming heartbeat
	// requests are rejected rather than processed by a stale cluster.
	require.Nil(t, s.GetCluster())
}

func TestRegionHeartbeatReturnsNotBootstrappedWhenHeartbeatStreamsMissing(t *testing.T) {
	re := require.New(t)
	cluster := &Cluster{BasicCluster: core.NewBasicCluster()}
	cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1, Address: "store-1"}))
	service := &Service{Server: &Server{service: &Service{}}}
	service.service = service
	service.cluster.Store(cluster)

	stream := &mockRegionHeartbeatStream{
		recvs: []*schedulingpb.RegionHeartbeatRequest{{
			Leader: &metapb.Peer{StoreId: 1},
			Region: &metapb.Region{Id: 1},
		}},
	}

	err := service.RegionHeartbeat(stream)
	re.NoError(err)
	re.Len(stream.sent, 1)
	re.Equal(schedulingpb.ErrorType_NOT_BOOTSTRAPPED, stream.sent[0].GetHeader().GetError().GetType())
}

func TestStoreHeartbeatReturnsNotBootstrappedWhenMetaWatcherMissing(t *testing.T) {
	re := require.New(t)
	service := &Service{Server: &Server{service: &Service{}}}
	service.service = service
	service.cluster.Store(&Cluster{BasicCluster: core.NewBasicCluster()})

	resp, err := service.StoreHeartbeat(context.Background(), &schedulingpb.StoreHeartbeatRequest{
		Stats: &pdpb.StoreStats{StoreId: 1},
	})
	re.NoError(err)
	re.Equal(schedulingpb.ErrorType_NOT_BOOTSTRAPPED, resp.GetHeader().GetError().GetType())
}

func TestRegionHeartbeatDuringCleanupDoesNotPanic(t *testing.T) {
	re := require.New(t)

	basicCluster := core.NewBasicCluster()
	basicCluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1, Address: "store-1"}))

	s := &Server{}
	s.cluster.Store(&Cluster{BasicCluster: basicCluster})

	stream := &mockRegionHeartbeatStream{
		recvs: []*schedulingpb.RegionHeartbeatRequest{
			{
				Region: &metapb.Region{
					Id:    1,
					Peers: []*metapb.Peer{{Id: 1, StoreId: 1}},
				},
				Leader: &metapb.Peer{Id: 1, StoreId: 1},
			},
		},
	}

	re.NotPanics(func() {
		_ = (&Service{Server: s}).RegionHeartbeat(stream)
	})
	re.Nil(s.GetCluster().GetHeartbeatStreams())
}

func TestStoreHeartbeatDuringCleanupDoesNotPanic(t *testing.T) {
	re := require.New(t)

	basicCluster := core.NewBasicCluster()
	s := &Server{}
	s.cluster.Store(&Cluster{BasicCluster: basicCluster})

	re.NotPanics(func() {
		_, _ = (&Service{Server: s}).StoreHeartbeat(context.Background(), &schedulingpb.StoreHeartbeatRequest{
			Stats: &pdpb.StoreStats{StoreId: 1},
		})
	})
	re.Nil(s.GetCluster().GetMetaWatcher())
}

func TestClusterResourceGettersHandleNilReceiver(t *testing.T) {
	re := require.New(t)

	var cluster *Cluster
	re.Nil(cluster.GetHeartbeatStreams())
	re.Nil(cluster.GetMetaWatcher())
	re.Nil(cluster.GetStorage())
}

func TestHandleStoreHeartbeatV2LimiterAndFeedback(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	basicCluster := core.NewBasicCluster()
	basicCluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1, Address: "store-1"}))
	persistConfig := config.NewPersistConfig(&config.Config{
		Schedule: sc.ScheduleConfig{
			StoreLimitVersion: storelimit.VersionV2,
			DefaultStoreLimit: sc.StoreLimitConfig{
				AddPeer:          60,
				RemovePeer:       120,
				TransferLeaderIn: 180,
			},
		},
	}, nil)
	c := &Cluster{
		BasicCluster:  basicCluster,
		persistConfig: persistConfig,
		hotStat:       statistics.NewHotStat(ctx, basicCluster),
	}

	// First heartbeat switches the v1 store limiter to v2 SlidingWindows.
	re.NoError(c.HandleStoreHeartbeat(&schedulingpb.StoreHeartbeatRequest{
		Stats: &pdpb.StoreStats{StoreId: 1},
	}))
	sw, ok := c.GetStore(1).GetStoreLimit().(*storelimit.SlidingWindows)
	re.True(ok, "store 1 should switch to v2 SlidingWindows on heartbeat")
	re.Equal(int64(100), sw.GetCap())

	// Saturate the low-priority window so SnapshotStats feedback adjusts capacity.
	re.True(sw.Take(100, storelimit.SendSnapshot, coreconstant.Low))
	re.False(sw.Available(10, storelimit.SendSnapshot, coreconstant.Low))

	// dur = max(4+6, 5) = 10, e = 2*10 - 12 = 8 -> lastSum = 8, cap = 20*8 + 10*8 = 240.
	re.NoError(c.HandleStoreHeartbeat(&schedulingpb.StoreHeartbeatRequest{
		Stats: &pdpb.StoreStats{
			StoreId: 1,
			SnapshotStats: []*pdpb.SnapshotStat{
				{
					GenerateDurationSec: 4,
					SendDurationSec:     6,
					TotalDurationSec:    12,
				},
			},
		},
	}))
	re.Same(sw, c.GetStore(1).GetStoreLimit(), "heartbeat while staying on v2 must preserve SlidingWindows")
	re.Equal(int64(240), sw.GetCap())

	// Saturate again and verify minSnapshotDurationSec (5s) floor is applied:
	// dur = max(1+1, 5) = 5, e = 2*5 - 2 = 8 -> lastSum = 16, cap = 20*8 + 10*16 = 320.
	re.True(sw.Take(150, storelimit.SendSnapshot, coreconstant.Low))
	re.NoError(c.HandleStoreHeartbeat(&schedulingpb.StoreHeartbeatRequest{
		Stats: &pdpb.StoreStats{
			StoreId: 1,
			SnapshotStats: []*pdpb.SnapshotStat{
				{
					GenerateDurationSec: 1,
					SendDurationSec:     1,
					TotalDurationSec:    2,
				},
			},
		},
	}))
	re.Equal(int64(320), sw.GetCap())

	// Negative error shrinks capacity back down to the floor (defaultWindowSize = 100):
	// dur = max(2+3, 5) = 5, e = 2*5 - 30 = -20 -> lastSum = -4, cap = max(-440, 100) = 100.
	re.True(sw.Take(80, storelimit.SendSnapshot, coreconstant.Low))
	re.NoError(c.HandleStoreHeartbeat(&schedulingpb.StoreHeartbeatRequest{
		Stats: &pdpb.StoreStats{
			StoreId: 1,
			SnapshotStats: []*pdpb.SnapshotStat{
				{
					GenerateDurationSec: 2,
					SendDurationSec:     3,
					TotalDurationSec:    30,
				},
			},
		},
	}))
	re.Equal(int64(100), sw.GetCap())

	// Switching config back to v1 switches the store back to StoreRateLimit on heartbeat.
	v1Cfg := persistConfig.GetScheduleConfig().Clone()
	v1Cfg.StoreLimitVersion = storelimit.VersionV1
	persistConfig.SetScheduleConfig(v1Cfg)
	re.NoError(c.HandleStoreHeartbeat(&schedulingpb.StoreHeartbeatRequest{
		Stats: &pdpb.StoreStats{StoreId: 1},
	}))
	v1Limit, ok := c.GetStore(1).GetStoreLimit().(*storelimit.StoreRateLimit)
	re.True(ok, "store 1 should switch back to v1 StoreRateLimit on heartbeat")
	re.Equal(float64(60)/60, v1Limit.Rate(storelimit.AddPeer))
	re.Equal(float64(120)/60, v1Limit.Rate(storelimit.RemovePeer))
	re.Equal(float64(180)/60, v1Limit.Rate(storelimit.TransferLeaderIn))
}

type mockRegionHeartbeatStream struct {
	schedulingpb.Scheduling_RegionHeartbeatServer
	recvs []*schedulingpb.RegionHeartbeatRequest
	sent  []*schedulingpb.RegionHeartbeatResponse
}

func (m *mockRegionHeartbeatStream) Send(resp *schedulingpb.RegionHeartbeatResponse) error {
	m.sent = append(m.sent, resp)
	return nil
}

func (m *mockRegionHeartbeatStream) Recv() (*schedulingpb.RegionHeartbeatRequest, error) {
	if len(m.recvs) == 0 {
		return nil, io.EOF
	}
	req := m.recvs[0]
	m.recvs = m.recvs[1:]
	return req, nil
}

func (*mockRegionHeartbeatStream) SetHeader(metadata.MD) error  { return nil }
func (*mockRegionHeartbeatStream) SendHeader(metadata.MD) error { return nil }
func (*mockRegionHeartbeatStream) SetTrailer(metadata.MD)       {}
func (*mockRegionHeartbeatStream) Context() context.Context     { return context.Background() }
func (*mockRegionHeartbeatStream) SendMsg(any) error            { return nil }
func (*mockRegionHeartbeatStream) RecvMsg(any) error            { return nil }
