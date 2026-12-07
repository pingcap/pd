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

package schedule

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sasha-s/go-deadlock"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/config"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
)

func TestPushOperatorsWaitsForPreparation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		cluster := mockcluster.NewCluster(t.Context(), mockconfig.NewTestOptions())
		cluster.AddLeaderStore(1, 0)
		cluster.AddLeaderStore(2, 0)
		region := cluster.AddLeaderRegion(1, 1, 2)
		streams := hbstream.NewTestHeartbeatStreams(t.Context(), cluster, false)
		defer streams.Close()
		coordinator := NewCoordinator(t.Context(), cluster, streams)
		defer coordinator.Stop()
		coordinator.GetPrepareChecker().SetPrepared()
		op := operator.NewTestOperator(region.GetID(), region.GetRegionEpoch(), operator.OpLeader,
			operator.TransferLeader{FromStore: 1, ToStore: 2})
		re.True(coordinator.GetOperatorController().AddOperator(op))
		re.NotNil(streams.PopMsg())

		coordinator.GetPrepareChecker().ResetPreparedAndRun(cluster.ResetRegionCache)
		// Make the existing operator eligible for its next periodic push.
		time.Sleep(3 * time.Second)
		coordinator.GetOperatorController().PushOperators(coordinator.RecordOpStepWithTTL)
		re.Same(op, coordinator.GetOperatorController().GetOperator(region.GetID()))
		re.Nil(streams.PopMsg())
		cluster.PutRegion(region)
		coordinator.GetOperatorController().PushOperators(coordinator.RecordOpStepWithTTL)
		re.Nil(streams.PopMsg())

		coordinator.GetPrepareChecker().SetPrepared()
		coordinator.GetOperatorController().PushOperators(coordinator.RecordOpStepWithTTL)
		re.NotNil(streams.PopMsg(), "a due operator must resume after preparation")
	})
}

func TestOperatorAdmissionDuringPreparation(t *testing.T) {
	for _, waiting := range []bool{false, true} {
		t.Run(fmt.Sprintf("waiting_%t", waiting), func(t *testing.T) {
			re := require.New(t)
			cluster := mockcluster.NewCluster(t.Context(), mockconfig.NewTestOptions())
			cluster.AddLeaderStore(1, 0)
			cluster.AddLeaderStore(2, 0)
			region := cluster.AddLeaderRegion(1, 1, 2)
			streams := hbstream.NewTestHeartbeatStreams(t.Context(), cluster, false)
			defer streams.Close()
			co := NewCoordinator(t.Context(), cluster, streams)
			defer co.Stop()
			oc := co.GetOperatorController()
			add := func(op *operator.Operator) bool {
				if waiting {
					return oc.AddWaitingOperator(op) == 1
				}
				return oc.AddOperator(op)
			}
			for _, kind := range []operator.OpKind{operator.OpLeader, operator.OpAdmin} {
				op := operator.NewTestOperator(region.GetID(), region.GetRegionEpoch(), kind,
					operator.TransferLeader{FromStore: 1, ToStore: 2})
				re.Equal(kind == operator.OpAdmin, add(op))
				if kind == operator.OpAdmin {
					re.NotNil(streams.PopMsg())
					re.Same(op, oc.GetOperator(region.GetID()))
				} else {
					re.Nil(streams.PopMsg())
					re.Nil(oc.GetOperator(region.GetID()))
					re.False(op.HasStarted())
				}
			}
		})
	}
}

func TestOperatorTimeoutExcludesPreparation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		cluster := mockcluster.NewCluster(t.Context(), mockconfig.NewTestOptions())
		cluster.AddLeaderStore(1, 0)
		cluster.AddLeaderStore(2, 0)
		region := cluster.AddLeaderRegion(1, 1, 2)
		streams := hbstream.NewTestHeartbeatStreams(t.Context(), cluster, false)
		defer streams.Close()
		co := NewCoordinator(t.Context(), cluster, streams)
		defer co.Stop()
		prepared := co.GetPrepareChecker()
		prepared.SetPrepared()
		op := operator.NewTestOperator(region.GetID(), region.GetRegionEpoch(), operator.OpLeader,
			operator.TransferLeader{FromStore: 1, ToStore: 2})
		op.LimitTimeout(3 * time.Second)
		re.True(co.GetOperatorController().AddOperator(op))
		started := op.GetStartTime()
		re.NotNil(streams.PopMsg())
		for range 2 {
			time.Sleep(time.Second)
			elapsed := op.RunningTime()
			prepared.ResetPrepared()
			time.Sleep(time.Minute)
			re.Equal(elapsed+time.Minute, op.RunningTime(), "wall-time diagnostics still include the pause")
			re.False(op.CheckTimeout())
			re.Equal(started, op.GetStartTime(), "status timestamps retain their wall time")
			prepared.SetPrepared()
			prepared.SetPrepared()
			co.GetOperatorController().PushOperators(co.RecordOpStepWithTTL)
			re.NotNil(streams.PopMsg(), "a due operator can retry immediately after preparation")
		}
		time.Sleep(time.Second)
		re.Equal(2*time.Minute+3*time.Second, op.RunningTime())
		re.True(op.CheckTimeout(), "the active execution timeout remains bounded")
	})
}

func TestAffinitySplitResumesAfterCacheRecollection(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("affinity pre-splitting is only used in Classic")
	}
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		cluster := mockcluster.NewCluster(t.Context(), mockconfig.NewTestOptions())
		cluster.SetAffinityScheduleLimit(4)
		cluster.SetEnableUseJointConsensus(false)
		cluster.SetMaxMergeRegionSize(0)
		cluster.SetMaxAffinityMergeRegionSize(0)
		for id := uint64(1); id <= 5; id++ {
			cluster.AddRegionStore(id, 10)
			cluster.SetStoreUp(id)
		}
		storeConfig := &config.StoreConfig{RegionMaxSize: "24MiB", RegionSplitSize: "16MiB", RegionSplitKeys: 160000}
		storeConfig.Adjust()
		cluster.SetStoreConfig(storeConfig)
		region := cluster.AddLeaderRegion(1, 1, 2, 3).Clone(
			core.WithStartKey([]byte("a")), core.WithEndKey([]byte("z")),
			core.WithReplacePeerStore(3, 4), core.SetApproximateSize(64), core.SetSource(core.Heartbeat))
		cluster.PutRegion(region)
		manager := cluster.GetAffinityManager()
		re.NoError(manager.CreateAffinityGroups([]affinity.GroupKeyRanges{{GroupID: "split",
			KeyRanges: []keyutil.KeyRange{{StartKey: []byte("a"), EndKey: []byte("z")}},
		}}))
		_, err := manager.UpdateAffinityGroupPeers("split", 1, []uint64{1, 2, 3})
		re.NoError(err)
		streams := hbstream.NewTestHeartbeatStreams(t.Context(), cluster, false)
		defer streams.Close()
		co := NewCoordinator(t.Context(), cluster, streams)
		defer co.Stop()
		co.GetPrepareChecker().SetPrepared()
		advance := func(duration time.Duration) {
			for duration > 0 {
				interval := min(duration, 5*time.Second)
				time.Sleep(interval)
				for _, store := range cluster.GetStores() {
					cluster.SetStoreLastHeartbeatInterval(store.GetID(), 0)
				}
				duration -= interval
			}
		}
		advance(2 * time.Minute)
		ops := co.GetCheckerController().CheckRegion(region)
		re.Len(ops, 1)
		split := ops[0]
		re.Equal("affinity-split-region", split.Desc())
		re.Equal(1, co.GetOperatorController().AddWaitingOperator(split))
		re.NotNil(streams.PopMsg(), "simulate the first SCAN being lost")
		co.GetPrepareChecker().ResetPreparedAndRun(cluster.ResetRegionCache)
		cluster.PutRegion(region)
		cluster.UpdateAllStoreStatus()
		advance(35 * time.Second)
		re.False(co.ShouldRun(), "the remaining key ranges have not reported")
		co.GetOperatorController().Dispatch(region, operator.DispatchFromHeartBeat, co.RecordOpStepWithTTL)
		co.GetOperatorController().PushOperators(co.RecordOpStepWithTTL)
		re.Nil(streams.PopMsg())
		re.False(split.CheckTimeout())
		for _, bounds := range []struct {
			id         uint64
			start, end []byte
		}{
			{2, nil, []byte("a")}, {3, []byte("z"), nil},
		} {
			peers := []*metapb.Peer{{Id: bounds.id*10 + 1, StoreId: 1},
				{Id: bounds.id*10 + 2, StoreId: 2}, {Id: bounds.id*10 + 4, StoreId: 4}}
			cluster.PutRegion(core.NewRegionInfo(&metapb.Region{Id: bounds.id, StartKey: bounds.start,
				EndKey: bounds.end, Peers: peers}, peers[0], core.SetSource(core.Heartbeat)))
		}
		cluster.UpdateAllStoreStatus()
		re.True(co.ShouldRun())
		co.GetOperatorController().PushOperators(co.RecordOpStepWithTTL)
		re.NotNil(streams.PopMsg(), "retry the SCAN after recollection instead of timing it out")
		re.Equal(operator.STARTED, split.Status())
		re.Empty(co.GetCheckerController().CheckRegion(region))
		advance(29 * time.Second)
		co.GetOperatorController().PushOperators(co.RecordOpStepWithTTL)
		re.Equal(operator.STARTED, split.Status())
		re.NotNil(streams.PopMsg())
		advance(time.Second)
		co.GetOperatorController().PushOperators(co.RecordOpStepWithTTL)
		re.Equal(operator.TIMEOUT, split.Status())
		re.Nil(streams.PopMsg())
		ops = co.GetCheckerController().CheckRegion(region)
		re.Len(ops, 1)
		re.Equal("affinity-move-region", ops[0].Desc(), "fallback remains available after 30 active seconds")
	})
}

func TestMain(m *testing.M) {
	// Pooled timers cannot cross synctest bubble boundaries.
	deadlock.Opts.TimerPool = deadlock.TimerPoolDisabled
	goleak.VerifyTestMain(m)
}

func TestPrepareCheckerRequiresAllRegions(t *testing.T) {
	for _, tc := range []struct {
		name          string
		total         int
		cached        int
		collected     int
		storeReported int
		prepared      bool
	}{
		{name: "global 90 percent", total: 100, cached: 90, collected: 90, storeReported: 90},
		{name: "global 99 percent", total: 100, cached: 99, collected: 99, storeReported: 99},
		{name: "store reported 99 percent", total: 99, cached: 99, collected: 99, storeReported: 100},
		{name: "store cached 99 percent", total: 99, cached: 100, collected: 99, storeReported: 99},
		{name: "all collected", total: 100, cached: 100, collected: 100, storeReported: 100, prepared: true},
		{name: "exceeds upstream count", total: 99, cached: 100, collected: 100, storeReported: 100, prepared: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			cluster := core.NewBasicCluster()
			peer := &metapb.Peer{Id: 1, StoreId: 1}
			cluster.PutStore(core.NewStoreInfo(
				&metapb.Store{Id: 1, NodeState: metapb.NodeState_Serving},
				core.SetStoreStats(&pdpb.StoreStats{RegionCount: uint32(tc.storeReported)}),
			))
			for i := range tc.cached {
				source := core.Storage
				if i < tc.collected {
					source = core.Heartbeat
				}
				cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
					Id:       uint64(i + 1),
					StartKey: []byte(fmt.Sprintf("%03d", i)),
					EndKey:   []byte(fmt.Sprintf("%03d", i+1)),
					Peers:    []*metapb.Peer{peer},
				}, peer, core.SetSource(source)))
			}
			checker := newPrepareChecker(func() (int, error) { return tc.total, nil })
			cluster.UpdateAllStoreStatus()
			re.Equal(tc.prepared, checker.check(cluster))
			re.Equal(tc.prepared, checker.IsPrepared())
		})
	}
}

func TestPrepareCheckerRequiresRegionLeaders(t *testing.T) {
	for _, tc := range []struct {
		name           string
		missingLeader  *metapb.Peer
		recoverySource core.RegionSource
		total          int
	}{
		{name: "synced nil leader", recoverySource: core.Sync, total: 100},
		{name: "synced empty leader", missingLeader: &metapb.Peer{}, recoverySource: core.Sync, total: 100},
		{name: "heartbeat recovery", recoverySource: core.Heartbeat, total: 100},
		{name: "upstream count behind cache", recoverySource: core.Sync, total: 99},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			cluster := core.NewBasicCluster()
			for storeID := uint64(1); storeID <= 2; storeID++ {
				cluster.PutStore(core.NewStoreInfo(
					&metapb.Store{Id: storeID, NodeState: metapb.NodeState_Serving},
					core.SetStoreStats(&pdpb.StoreStats{RegionCount: 100}),
				))
			}
			for i := range 100 {
				peers := []*metapb.Peer{{Id: uint64(2*i + 1), StoreId: 1}, {Id: uint64(2*i + 2), StoreId: 2}}
				leader := tc.missingLeader
				if i < 90 {
					leader = peers[i/50]
				}
				cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
					Id:       uint64(i + 1),
					StartKey: fmt.Appendf(nil, "%03d", i),
					EndKey:   fmt.Appendf(nil, "%03d", i+1),
					Peers:    peers,
				}, leader, core.SetSource(core.Sync)))
			}
			// Metadata is complete, but the missing leaders skew the store counts.
			re.Equal(100, cluster.GetNotFromStorageRegionsCnt())
			re.Equal(50, cluster.GetStoreLeaderCount(1))
			re.Equal(40, cluster.GetStoreLeaderCount(2))
			checker := newPrepareChecker(func() (int, error) { return tc.total, nil })
			cluster.UpdateAllStoreStatus()
			re.False(checker.check(cluster))
			re.False(checker.IsPrepared())

			for i := uint64(91); i <= 100; i++ {
				region := cluster.GetRegion(i)
				cluster.PutRegion(region.Clone(core.WithLeader(region.GetPeers()[1]), core.SetSource(tc.recoverySource)))
				cluster.UpdateAllStoreStatus()
				re.Equal(i == 100, checker.check(cluster))
				re.Equal(i == 100, checker.IsPrepared())
			}
		})
	}
}

func TestPrepareCheckerRequiresRegionLeadersDuringMerge(t *testing.T) {
	re := require.New(t)
	cluster := core.NewBasicCluster()
	cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1, NodeState: metapb.NodeState_Serving}))
	regions := make([]*core.RegionInfo, 0, 3)
	for i := range 3 {
		peer := &metapb.Peer{Id: uint64(i + 1), StoreId: 1}
		var leader *metapb.Peer
		if i < 2 {
			leader = peer
		}
		region := core.NewRegionInfo(&metapb.Region{
			Id:          uint64(i + 1),
			StartKey:    []byte{byte(i)},
			EndKey:      []byte{byte(i + 1)},
			RegionEpoch: &metapb.RegionEpoch{Version: 1},
			Peers:       []*metapb.Peer{peer},
		}, leader, core.SetSource(core.Sync))
		cluster.PutRegion(region)
		regions = append(regions, region)
	}
	checker := newPrepareChecker(func() (int, error) { return cluster.GetTotalRegionCount(), nil })
	cluster.UpdateAllStoreStatus()
	re.False(checker.check(cluster))
	merged := regions[0].Clone(core.WithEndKey([]byte{2}), core.WithIncVersion(), core.SetSource(core.Heartbeat))
	origin, overlaps, rangeChanged := cluster.SetRegion(merged)
	// Two old leader entries remain while the root tree has already shrunk to two regions.
	re.Equal(2, cluster.GetTotalRegionCount())
	re.Equal(2, cluster.GetStoreLeaderCount(1))
	cluster.UpdateAllStoreStatus()
	re.False(checker.check(cluster))
	cluster.UpdateSubTree(merged, origin, overlaps, rangeChanged)
	cluster.UpdateAllStoreStatus()
	re.False(checker.check(cluster))
	cluster.PutRegion(regions[2].Clone(core.WithLeader(regions[2].GetPeers()[0]), core.SetSource(core.Heartbeat)))
	cluster.UpdateAllStoreStatus()
	re.True(checker.check(cluster))
}

func TestPrepareCheckerWaitsForSchedulerStatistics(t *testing.T) {
	schedulers.Register()
	for _, policy := range []string{"count", "size"} {
		t.Run(policy, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			cluster := mockcluster.NewCluster(ctx, mockconfig.NewTestOptions())
			cluster.SetLeaderSchedulePolicy(policy)
			for id := uint64(1); id <= 2; id++ {
				cluster.AddLeaderStore(id, 0)
				cluster.PutStore(cluster.GetStore(id).Clone(core.SetNodeState(metapb.NodeState_Serving)))
			}
			for i := range 100 {
				peers := []*metapb.Peer{{Id: uint64(2*i + 1), StoreId: 1}, {Id: uint64(2*i + 2), StoreId: 2}}
				var leader *metapb.Peer
				if i < 80 {
					leader = peers[i/50]
				}
				cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
					Id: uint64(i + 1), StartKey: fmt.Appendf(nil, "%03d", i),
					EndKey: fmt.Appendf(nil, "%03d", i+1), Peers: peers,
				}, leader, core.SetSource(core.Sync), core.SetApproximateSize(1)))
			}
			cluster.UpdateAllStoreStatus()
			re.Equal(50, cluster.GetStore(1).GetLeaderCount())
			re.Equal(30, cluster.GetStore(2).GetLeaderCount())
			checker := newPrepareChecker(func() (int, error) { return 100, nil })
			re.False(checker.check(cluster.GetBasicCluster()))
			for id := uint64(81); id <= 100; id++ {
				region := cluster.GetRegion(id)
				cluster.PutRegion(region.Clone(core.WithLeader(region.GetPeers()[1]), core.SetSource(core.Sync)))
			}
			re.Equal(50, cluster.GetStoreLeaderCount(2))
			re.Equal(30, cluster.GetStore(2).GetLeaderCount())

			oc := operator.NewController(ctx, cluster.GetBasicCluster(), cluster.GetSharedConfig(), nil)
			lb, err := schedulers.CreateScheduler(types.BalanceLeaderScheduler, oc, cluster.GetStorage(),
				schedulers.ConfigSliceDecoder(types.BalanceLeaderScheduler, []string{"", ""}))
			re.NoError(err)
			controller := schedulers.NewScheduleController(ctx, cluster, oc, lb)
			defer controller.Stop()
			// Establish that the stale snapshot can trigger real scheduling.
			re.NotEmpty(controller.Schedule(false))
			re.False(checker.check(cluster.GetBasicCluster()))
			re.Equal(30, cluster.GetStore(2).GetLeaderCount(), "preparation must not publish statistics")
			cluster.UpdateAllStoreStatus()
			re.True(checker.check(cluster.GetBasicCluster()))
			re.Equal(50, cluster.GetStore(2).GetLeaderCount())
			re.Equal(int64(50), cluster.GetStore(2).GetLeaderSize())
			re.Empty(controller.Schedule(false))
		})
	}
}

func TestPrepareCheckerCollectionTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		cluster := core.NewBasicCluster()
		checker := newPrepareChecker(func() (int, error) { return 100, nil })
		re.False(checker.check(cluster))
		time.Sleep(CollectTimeout)
		re.False(checker.check(cluster))
		time.Sleep(time.Nanosecond)
		re.True(checker.check(cluster))
		re.True(checker.IsPrepared())
		re.True(checker.AreStoresPrepared())
	})

	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		checker := newPrepareChecker(func() (int, error) { return 100, nil })
		time.Sleep(CollectTimeout + time.Nanosecond)
		checker.ResetPrepared()
		re.False(checker.check(core.NewBasicCluster()))
		time.Sleep(CollectTimeout + time.Nanosecond)
		re.True(checker.check(core.NewBasicCluster()))
	})
}

func TestPrepareCheckerLeaderCollectionTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		cluster := core.NewBasicCluster()
		cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1, NodeState: metapb.NodeState_Serving}))
		cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
			Id:    1,
			Peers: []*metapb.Peer{{Id: 1, StoreId: 1}},
		}, nil, core.SetSource(core.Sync)))
		checker := newPrepareChecker(func() (int, error) { return 1, nil })
		re.False(checker.check(cluster))
		time.Sleep(CollectTimeout)
		re.False(checker.check(cluster))
		time.Sleep(time.Nanosecond)
		re.True(checker.check(cluster))
		re.True(checker.IsPrepared())
		re.True(checker.AreStoresPrepared())
	})
}

func TestPrepareCheckerStatisticsTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		cluster := core.NewBasicCluster()
		cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1, NodeState: metapb.NodeState_Serving}))
		cluster.PutRegion(core.NewTestRegionInfo(1, 1, nil, nil, core.SetSource(core.Heartbeat)))
		checker := newPrepareChecker(func() (int, error) { return 1, nil })
		re.False(checker.check(cluster))
		time.Sleep(CollectTimeout)
		re.False(checker.check(cluster))
		time.Sleep(time.Nanosecond)
		re.True(checker.check(cluster))
		re.True(checker.AreStoresPrepared())
		re.Zero(cluster.GetStore(1).GetLeaderCount(), "the timeout must not depend on a statistics refresh")
	})
}

func TestPrepareCheckerAllowsStatisticsLag(t *testing.T) {
	re := require.New(t)
	cluster := core.NewBasicCluster()
	cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1, NodeState: metapb.NodeState_Serving}))
	region := core.NewTestRegionInfo(1, 1, nil, nil, core.SetSource(core.Heartbeat), core.SetApproximateSize(10))
	cluster.PutRegion(region)
	cluster.UpdateAllStoreStatus()
	cluster.PutRegion(region.Clone(core.SetSource(core.Heartbeat), core.SetApproximateSize(20)))
	checker := newPrepareChecker(func() (int, error) { return 1, nil })
	re.True(checker.check(cluster))
	re.Equal(int64(10), cluster.GetStore(1).GetLeaderSize())
	re.Equal(int64(20), cluster.GetStoreLeaderRegionSize(1))
}

func TestRunIfPreparedDoesNotWaitForReset(t *testing.T) {
	checker := newPrepareChecker(func() (int, error) { return 0, nil })
	checker.SetPrepared()
	resetStarted := make(chan struct{})
	finishReset := make(chan struct{})
	resetDone := make(chan struct{})
	go func() {
		checker.ResetPreparedAndRun(func() {
			close(resetStarted)
			<-finishReset
		})
		close(resetDone)
	}()
	<-resetStarted

	result := make(chan bool, 1)
	finished := make(chan struct{})
	go func() {
		result <- checker.RunIfPrepared(func() {})
		close(finished)
	}()
	defer func() {
		close(finishReset)
		<-resetDone
		<-finished
	}()
	select {
	case ran := <-result:
		require.False(t, ran)
	case <-time.After(time.Second):
		t.Fatal("dispatch waited for the cache reset")
	}
}

func TestResetPreparedAndRunFencesPrepareCheck(t *testing.T) {
	re := require.New(t)
	var resetFinished atomic.Bool
	var checkedBeforeResetFinished atomic.Bool
	checker := newPrepareChecker(func() (int, error) {
		if !resetFinished.Load() {
			checkedBeforeResetFinished.Store(true)
		}
		return 0, nil
	})
	checker.SetPrepared()

	resetStarted := make(chan struct{})
	finishReset := make(chan struct{})
	resetDone := make(chan struct{})
	go func() {
		checker.ResetPreparedAndRun(func() {
			close(resetStarted)
			<-finishReset
			resetFinished.Store(true)
		})
		close(resetDone)
	}()
	<-resetStarted

	checkStarted := make(chan struct{})
	checkDone := make(chan bool, 1)
	go func() {
		close(checkStarted)
		cluster := core.NewBasicCluster()
		cluster.PutRegion(core.NewTestRegionInfo(1, 1, nil, nil, core.SetSource(core.Heartbeat)))
		checkDone <- checker.check(cluster)
	}()
	<-checkStarted
	time.Sleep(50 * time.Millisecond)
	completedEarly := false
	select {
	case <-checkDone:
		completedEarly = true
	default:
	}

	close(finishReset)
	<-resetDone
	if completedEarly {
		re.Fail("prepare check completed before reset callback")
		return
	}
	re.True(<-checkDone)
	re.False(checkedBeforeResetFinished.Load())
}

func TestResetPreparedClearsStorePreparation(t *testing.T) {
	for _, collected := range []int{9, 10} {
		t.Run(fmt.Sprintf("%d regions collected", collected), func(t *testing.T) {
			re := require.New(t)
			cluster := core.NewBasicCluster()
			cluster.PutStore(core.NewStoreInfo(
				&metapb.Store{Id: 1, NodeState: metapb.NodeState_Serving},
				core.SetStoreStats(&pdpb.StoreStats{RegionCount: 10}),
			))
			regions := make([]*core.RegionInfo, 0, 10)
			for i := range 10 {
				start, end := []byte{byte(i)}, []byte{byte(i + 1)}
				if i == 0 {
					start = nil
				}
				if i == 9 {
					end = nil
				}
				region := core.NewTestRegionInfo(uint64(i+1), 1, start, end, core.SetSource(core.Heartbeat))
				regions = append(regions, region)
				if i < collected {
					cluster.PutRegion(region)
				}
			}
			cluster.UpdateAllStoreStatus()
			checker := newPrepareChecker(func() (int, error) { return 10, nil })
			re.Equal(collected == 10, checker.check(cluster))
			re.True(checker.AreStoresPrepared())

			checker.ResetPreparedAndRun(cluster.ResetRegionCache)
			re.False(checker.IsPrepared())
			re.False(checker.AreStoresPrepared())
			re.False(checker.check(cluster))
			re.False(checker.AreStoresPrepared())

			for _, region := range regions {
				cluster.PutRegion(region)
			}
			cluster.UpdateAllStoreStatus()
			re.True(checker.check(cluster))
			re.True(checker.AreStoresPrepared())
		})
	}
}

func TestStorePreparationPreservesStoreStates(t *testing.T) {
	for _, state := range []metapb.NodeState{
		metapb.NodeState_Preparing,
		metapb.NodeState_Serving,
		metapb.NodeState_Removing,
		metapb.NodeState_Removed,
	} {
		t.Run(state.String(), func(t *testing.T) {
			re := require.New(t)
			cluster := core.NewBasicCluster()
			cluster.PutStore(core.NewStoreInfo(
				&metapb.Store{Id: 1, NodeState: metapb.NodeState_Serving},
				core.SetStoreStats(&pdpb.StoreStats{RegionCount: 9}),
			))
			cluster.PutStore(core.NewStoreInfo(
				&metapb.Store{Id: 2, NodeState: state},
				core.SetStoreStats(&pdpb.StoreStats{RegionCount: 1}),
			))
			regions := make([]*core.RegionInfo, 0, 10)
			for i := range 10 {
				storeID := uint64(1)
				if i == 9 {
					storeID = 2
				}
				regions = append(regions, core.NewTestRegionInfo(
					uint64(i+1), storeID, []byte{byte(i)}, []byte{byte(i + 1)}, core.SetSource(core.Heartbeat),
				))
			}
			checker := newPrepareChecker(func() (int, error) { return 10, nil })
			for range 2 {
				for _, region := range regions[:9] {
					cluster.PutRegion(region)
				}
				cluster.UpdateAllStoreStatus()
				re.False(checker.check(cluster))
				re.Equal(state == metapb.NodeState_Removing || state == metapb.NodeState_Removed, checker.AreStoresPrepared())
				checker.ResetPreparedAndRun(cluster.ResetRegionCache)
				re.False(checker.AreStoresPrepared())
			}
		})
	}
}

func TestResetPreparedWithStaleStoreReport(t *testing.T) {
	for _, state := range []metapb.NodeState{
		metapb.NodeState_Preparing,
		metapb.NodeState_Serving,
		metapb.NodeState_Removing,
	} {
		for _, disconnected := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s_disconnected_%t", state, disconnected), func(t *testing.T) {
				re := require.New(t)
				cluster := core.NewBasicCluster()
				for i, reported := range []uint32{2, 2, 2, 1} {
					cluster.PutStore(core.NewStoreInfo(
						&metapb.Store{Id: uint64(i + 1), NodeState: metapb.NodeState_Serving},
						core.SetStoreStats(&pdpb.StoreStats{RegionCount: reported}),
						core.SetLastHeartbeatTS(time.Now()),
					))
				}
				store := cluster.GetStore(2).Clone(core.SetNodeState(state))
				if disconnected {
					store = store.Clone(core.SetLastHeartbeatTS(time.Now().Add(-time.Hour)))
				}
				cluster.PutStore(store)
				checker := newPrepareChecker(func() (int, error) { return cluster.GetTotalRegionCount(), nil })
				checker.SetPrepared()
				checker.ResetPreparedAndRun(cluster.ResetRegionCache)

				leader := &metapb.Peer{Id: 11, StoreId: 1}
				cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
					Id: 1, EndKey: []byte("m"),
					Peers: []*metapb.Peer{leader, {Id: 12, StoreId: 2}, {Id: 13, StoreId: 3}},
				}, leader, core.SetSource(core.Heartbeat)))
				cluster.UpdateAllStoreStatus()
				re.False(checker.check(cluster), "a missing range must keep scheduling paused")

				leader = &metapb.Peer{Id: 21, StoreId: 1}
				cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
					Id: 2, StartKey: []byte("m"),
					Peers: []*metapb.Peer{leader, {Id: 23, StoreId: 3}, {Id: 24, StoreId: 4}},
				}, leader, core.SetSource(core.Heartbeat)))
				cluster.UpdateAllStoreStatus()
				re.Empty(cluster.GetRangeHoles())
				re.Equal(1, cluster.GetStoreRegionCount(2))
				re.Equal(uint32(2), cluster.GetStore(2).GetStoreStats().GetRegionCount())
				// Relax full scheduling readiness without changing the original
				// Preparing/Serving store-preparation threshold.
				re.Equal(state == metapb.NodeState_Removing,
					areStoreRegionsCollected(cluster, core.CollectFactor, false))
				re.Equal(state == metapb.NodeState_Removing || disconnected, checker.check(cluster))
			})
		}
	}
}

func TestResetPreparedWaitsForRegionIndexes(t *testing.T) {
	re := require.New(t)
	cluster := core.NewBasicCluster()
	for i, state := range []metapb.NodeState{metapb.NodeState_Serving, metapb.NodeState_Removing} {
		cluster.PutStore(core.NewStoreInfo(
			&metapb.Store{Id: uint64(i + 1), NodeState: state},
			core.SetStoreStats(&pdpb.StoreStats{RegionCount: 1}),
		))
	}
	checker := newPrepareChecker(func() (int, error) { return cluster.GetTotalRegionCount(), nil })
	checker.ResetPreparedAndRun(cluster.ResetRegionCache)
	leader := &metapb.Peer{Id: 11, StoreId: 1}
	cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
		Id: 1, EndKey: []byte("m"), Peers: []*metapb.Peer{leader},
	}, leader, core.SetSource(core.Heartbeat)))
	cluster.UpdateAllStoreStatus()
	re.False(checker.check(cluster), "a missing range must keep scheduling paused")

	leader = &metapb.Peer{Id: 21, StoreId: 2}
	region := core.NewRegionInfo(&metapb.Region{
		Id: 2, StartKey: []byte("m"), Peers: []*metapb.Peer{leader},
	}, leader, core.SetSource(core.Heartbeat))
	ctx := &core.MetaProcessContext{Tracer: core.NewNoopHeartbeatProcessTracer()}
	_, err := cluster.CheckAndPutRootTree(ctx, region)
	re.NoError(err)
	re.Empty(cluster.GetRangeHoles())
	re.False(checker.check(cluster), "full ranges without the leader index are insufficient")

	cluster.CheckAndPutSubTree(region)
	re.True(cluster.IsRegionLeaderPrepared())
	re.Zero(cluster.GetStore(2).GetRegionCount())
	re.False(checker.check(cluster), "collected indexes without published store counts are insufficient")
	cluster.UpdateAllStoreStatus()
	re.True(checker.check(cluster))
}

func TestPrepareCheckerPreservesStartupStoreRules(t *testing.T) {
	for _, state := range []metapb.NodeState{metapb.NodeState_Preparing, metapb.NodeState_Serving,
		metapb.NodeState_Removing, metapb.NodeState_Removed} {
		for _, disconnected := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s_disconnected_%t", state, disconnected), func(t *testing.T) {
				re := require.New(t)
				cluster := core.NewBasicCluster()
				heartbeat := time.Now()
				if disconnected {
					heartbeat = heartbeat.Add(-time.Hour)
				}
				cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1, NodeState: state},
					core.SetStoreStats(&pdpb.StoreStats{RegionCount: 2}), core.SetLastHeartbeatTS(heartbeat)))
				region := core.NewTestRegionInfo(1, 1, nil, nil, core.SetSource(core.Heartbeat))
				cluster.PutRegion(region)
				cluster.UpdateAllStoreStatus()
				checker := newPrepareChecker(func() (int, error) { return cluster.GetTotalRegionCount(), nil })
				re.Equal(state == metapb.NodeState_Removing || state == metapb.NodeState_Removed,
					checker.check(cluster), "startup must retain master's reported-count rules")
			})
		}
	}
}

type preparationTestScheduler struct {
	schedulers.Scheduler
	allow func() bool
	clean func()
}

func (s *preparationTestScheduler) IsScheduleAllowed(sche.SchedulerCluster) bool { return s.allow() }
func (s *preparationTestScheduler) CleanConfig(sche.SchedulerCluster)            { s.clean() }

type haltCheckCluster struct {
	sche.SchedulerCluster
	checkHalt func() bool
}

func (c *haltCheckCluster) IsSchedulingHalted() bool {
	return c.checkHalt()
}

func TestSchedulerHaltCheckDoesNotBlockPreparationReset(t *testing.T) {
	re := require.New(t)
	tc := mockcluster.NewCluster(t.Context(), mockconfig.NewTestOptions())
	tc.AddLeaderStore(1, 1)
	tc.AddLeaderRegion(1, 1)
	streams := hbstream.NewTestHeartbeatStreams(t.Context(), tc, false)
	t.Cleanup(streams.Close)
	co := NewCoordinator(t.Context(), tc, streams)
	t.Cleanup(co.Stop)
	co.GetPrepareChecker().SetPrepared()
	oc := co.GetOperatorController()
	ctx, cancel := context.WithCancel(t.Context())
	store := storage.NewStorageWithMemoryBackend()
	haltEntered, resumeHalt := make(chan struct{}), make(chan struct{})
	releaseHalt := sync.OnceFunc(func() { close(resumeHalt) })
	blockHalt := sync.OnceFunc(func() {
		close(haltEntered)
		<-resumeHalt
	})
	cluster := &haltCheckCluster{
		SchedulerCluster: tc,
		checkHalt: func() bool {
			blockHalt()
			return false
		},
	}
	c := schedulers.NewController(ctx, cluster, store, oc)
	resetDone := make(chan struct{})
	resetStarted := false
	t.Cleanup(func() {
		cancel()
		releaseHalt()
		c.Wait()
		if resetStarted {
			<-resetDone
		}
	})
	scheduler, err := schedulers.CreateScheduler(types.ShuffleLeaderScheduler, oc, store,
		schedulers.ConfigSliceDecoder(types.ShuffleLeaderScheduler, []string{"", ""}))
	re.NoError(err)
	re.NoError(c.AddScheduler(&preparationTestScheduler{
		Scheduler: scheduler,
		allow:     func() bool { return true },
		clean:     func() {},
	}))
	select {
	case <-haltEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("scheduler did not reach the halt check")
	}

	// Model recovery holding its lock until cache invalidation completes.
	resetStarted = true
	go func() {
		co.GetPrepareChecker().ResetPreparedAndRun(tc.ResetRegionCache)
		close(resetDone)
	}()
	select {
	case <-resetDone:
		re.False(co.GetPrepareChecker().IsPrepared())
		re.Zero(tc.GetTotalRegionCount())
	case <-time.After(5 * time.Second):
		t.Fatal("cache reset blocked on the scheduler's halt check")
	}
}

func TestDispatchWithStaleRegionSnapshotAfterReset(t *testing.T) {
	for _, scenario := range []string{"add learner", "transfer leader", "new operator"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				re := require.New(t)
				cluster := mockcluster.NewCluster(t.Context(), mockconfig.NewTestOptions())
				cluster.AddLeaderStore(1, 1)
				cluster.AddRegionStore(2, 0)
				cluster.AddRegionStore(3, 0)
				region := cluster.AddLeaderRegion(1, 1).Clone(
					core.SetRegionConfVer(5), core.SetRegionVersion(5),
				)
				region = core.RegionFromHeartbeat(&pdpb.RegionHeartbeatRequest{
					Region: region.GetMeta(), Leader: region.GetLeader(), Term: 1,
				}, 0)
				steps := []operator.OpStep{
					operator.AddLearner{ToStore: 2, PeerID: 42},
					operator.PromoteLearner{ToStore: 2, PeerID: 42},
					operator.TransferLeader{FromStore: 1, ToStore: 2},
				}
				updated := region.Clone(
					core.WithAddPeer(&metapb.Peer{Id: 42, StoreId: 2, Role: metapb.PeerRole_Learner}),
					core.WithIncConfVer(),
				)
				if scenario == "transfer leader" {
					region = region.Clone(core.WithAddPeer(&metapb.Peer{Id: 42, StoreId: 2}))
					updated = core.RegionFromHeartbeat(&pdpb.RegionHeartbeatRequest{
						Region: region.GetMeta(), Leader: region.GetStorePeer(2), Term: 2,
					}, 0)
					steps = []operator.OpStep{
						operator.TransferLeader{FromStore: 1, ToStore: 2},
						operator.RemovePeer{FromStore: 1, PeerID: region.GetStorePeer(1).GetId()},
					}
				}
				cluster.PutRegion(region)
				stream := hbstream.NewTestHeartbeatStreams(t.Context(), cluster, false)
				defer stream.Close()
				co := NewCoordinator(t.Context(), cluster, stream)
				t.Cleanup(co.Stop)
				co.GetPrepareChecker().SetPrepared()
				controller := co.GetOperatorController()
				op := operator.NewTestOperator(region.GetID(), region.GetRegionEpoch(), operator.OpRegion, steps...)
				re.True(controller.AddOperator(op))

				co.GetPrepareChecker().ResetPreparedAndRun(cluster.ResetRegionCache)
				cluster.PutRegion(region)
				co.GetPrepareChecker().SetPrepared()
				snapshot := region

				// A heartbeat advances progress after the notifier has read its snapshot.
				cluster.PutRegion(updated)
				controller.Dispatch(updated, operator.DispatchFromHeartBeat, nil)
				re.Equal(operator.STARTED, op.Status())
				if scenario == "new operator" {
					re.True(controller.RemoveOperator(op))
					op = operator.NewTestOperator(updated.GetID(), updated.GetRegionEpoch(), operator.OpRegion,
						operator.AddLearner{ToStore: 3, PeerID: 43})
					re.True(controller.AddOperator(op))
				}
				messages := stream.MsgLength()
				controller.Dispatch(snapshot, operator.DispatchFromNotifierQueue, nil)
				re.Same(op, controller.GetOperator(region.GetID()), "an obsolete snapshot must not cancel the current operator")
				re.Equal(operator.STARTED, op.Status())
				re.Equal(messages, stream.MsgLength(), "an obsolete snapshot must not send a command")

				controller.Dispatch(updated, operator.DispatchFromNotifierQueue, nil)
				re.Same(op, controller.GetOperator(region.GetID()))
				re.Equal(messages+1, stream.MsgLength(), "current metadata must still allow dispatch")
			})
		})
	}
}
