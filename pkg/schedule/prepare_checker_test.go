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
	"github.com/tikv/pd/pkg/schedule/checker"
	"github.com/tikv/pd/pkg/schedule/config"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/preparecheck"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
)

// Preserve the public constructors, including assignments to function values.
var (
	_ func(context.Context, sche.CheckerCluster, config.CheckerConfigProvider, *operator.Controller) *checker.Controller = checker.NewController
	_ func(context.Context, sche.SchedulerCluster, endpoint.ConfigStorage, *operator.Controller) *schedulers.Controller  = schedulers.NewController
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
				core.SetLastHeartbeatTS(time.Now()),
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
			checker := preparecheck.NewChecker(func() (int, error) { return tc.total, nil })
			cluster.UpdateAllStoreStatus()
			re.Equal(tc.prepared, checker.Check(cluster))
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
			checker := preparecheck.NewChecker(func() (int, error) { return tc.total, nil })
			cluster.UpdateAllStoreStatus()
			re.False(checker.Check(cluster))
			re.False(checker.IsPrepared())

			for i := uint64(91); i <= 100; i++ {
				region := cluster.GetRegion(i)
				cluster.PutRegion(region.Clone(core.WithLeader(region.GetPeers()[1]), core.SetSource(tc.recoverySource)))
				cluster.UpdateAllStoreStatus()
				re.Equal(i == 100, checker.Check(cluster))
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
	checker := preparecheck.NewChecker(func() (int, error) { return cluster.GetTotalRegionCount(), nil })
	cluster.UpdateAllStoreStatus()
	re.False(checker.Check(cluster))
	merged := regions[0].Clone(core.WithEndKey([]byte{2}), core.WithIncVersion(), core.SetSource(core.Heartbeat))
	origin, overlaps, rangeChanged := cluster.SetRegion(merged)
	// Two old leader entries remain while the root tree has already shrunk to two regions.
	re.Equal(2, cluster.GetTotalRegionCount())
	re.Equal(2, cluster.GetStoreLeaderCount(1))
	cluster.UpdateAllStoreStatus()
	re.False(checker.Check(cluster))
	cluster.UpdateSubTree(merged, origin, overlaps, rangeChanged)
	cluster.UpdateAllStoreStatus()
	re.False(checker.Check(cluster))
	cluster.PutRegion(regions[2].Clone(core.WithLeader(regions[2].GetPeers()[0]), core.SetSource(core.Heartbeat)))
	cluster.UpdateAllStoreStatus()
	re.True(checker.Check(cluster))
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
			checker := preparecheck.NewChecker(func() (int, error) { return 100, nil })
			re.False(checker.Check(cluster.GetBasicCluster()))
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
			re.False(checker.Check(cluster.GetBasicCluster()))
			re.Equal(30, cluster.GetStore(2).GetLeaderCount(), "preparation must not publish statistics")
			cluster.UpdateAllStoreStatus()
			re.True(checker.Check(cluster.GetBasicCluster()))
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
		checker := preparecheck.NewChecker(func() (int, error) { return 100, nil })
		re.False(checker.Check(cluster))
		time.Sleep(CollectTimeout)
		re.False(checker.Check(cluster))
		time.Sleep(time.Nanosecond)
		re.True(checker.Check(cluster))
		re.True(checker.IsPrepared())
		re.True(checker.AreStoresPrepared())

		checker.ResetPrepared()
		re.False(checker.Check(cluster))
		time.Sleep(CollectTimeout)
		re.False(checker.Check(cluster))
		time.Sleep(time.Nanosecond)
		re.True(checker.Check(cluster))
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
		checker := preparecheck.NewChecker(func() (int, error) { return 1, nil })
		re.False(checker.Check(cluster))
		time.Sleep(CollectTimeout)
		re.False(checker.Check(cluster))
		time.Sleep(time.Nanosecond)
		re.True(checker.Check(cluster))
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
		checker := preparecheck.NewChecker(func() (int, error) { return 1, nil })
		re.False(checker.Check(cluster))
		time.Sleep(CollectTimeout)
		re.False(checker.Check(cluster))
		time.Sleep(time.Nanosecond)
		re.True(checker.Check(cluster))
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
	checker := preparecheck.NewChecker(func() (int, error) { return 1, nil })
	re.True(checker.Check(cluster))
	re.Equal(int64(10), cluster.GetStore(1).GetLeaderSize())
	re.Equal(int64(20), cluster.GetStoreLeaderRegionSize(1))
}
