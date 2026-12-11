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

package checker

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/affinity"
	scheconfig "github.com/tikv/pd/pkg/schedule/config"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/filter"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
	"github.com/tikv/pd/server/config"
)

func newAffinityTestOptions() *config.PersistOptions {
	opt := mockconfig.NewTestOptions()
	cfg := opt.GetScheduleConfig().Clone()
	cfg.AffinityScheduleLimit = 4 // Set affinity schedule limit to enable affinity scheduling
	opt.SetScheduleConfig(cfg)
	return opt
}

func newTestAffinityChecker(ctx context.Context, cluster sche.CheckerCluster, conf scheconfig.CheckerConfigProvider) *AffinityChecker {
	checker := NewAffinityChecker(ctx, cluster, conf)
	// Set startTime to 2 minutes ago to bypass startup TTL check
	checker.startTime = time.Now().Add(-2 * time.Minute)
	return checker
}

// createAffinityGroupForTest creates an affinity group with the given ranges and peers.
func createAffinityGroupForTest(manager *affinity.Manager, group *affinity.Group, ranges ...keyutil.KeyRange) error {
	keyRanges := []affinity.GroupKeyRanges{{GroupID: group.ID, KeyRanges: ranges}}

	if err := manager.CreateAffinityGroups(keyRanges); err != nil {
		return err
	}
	if group.LeaderStoreID != 0 || len(group.VoterStoreIDs) > 0 {
		_, err := manager.UpdateAffinityGroupPeers(group.ID, group.LeaderStoreID, group.VoterStoreIDs)
		return err
	}
	return nil
}

func addAffinityTestRegion(tc *mockcluster.Cluster, regionID, leaderStoreID uint64, followers ...uint64) {
	region := tc.AddLeaderRegion(regionID, leaderStoreID, followers...)
	if kerneltype.IsNextGen() {
		tc.PutRegion(region.Clone(withAffinityTestRange(string(region.GetStartKey()), string(region.GetEndKey()))))
	}
}

func affinityTestRange(start, end string) keyutil.KeyRange {
	return testutil.TxnKeyspaceRange([]byte(start), []byte(end))
}

func withAffinityTestRange(start, end string) core.RegionCreateOption {
	r := affinityTestRange(start, end)
	return func(region *core.RegionInfo) {
		core.WithStartKey(r.StartKey)(region)
		core.WithEndKey(r.EndKey)(region)
	}
}

func TestAffinityCheckerInvalidCache(t *testing.T) {
	for _, name := range []string{
		"valid", "abnormal-replica", "temporary", "specialUse", "rejected-target", "first-win",
		"stale-leader", "stale-version", "stale-confver", "stale-rejected-target",
	} {
		t.Run(name, func(t *testing.T) {
			re := require.New(t)
			f := newAffinityBalanceTest(t, 4)
			manager := f.affinityManager
			id := balanceTestGroupID("_tidb_pt_100_p1")
			f.group(id, 1, 1, []uint64{1, 2, 3}, "a", "b", "c")
			f.AddLeaderRegionWithRange(2, balanceTestKey("b"), balanceTestKey("c"), 4, 1, 3)
			stale := f.GetRegion(2)
			var advance core.RegionCreateOption
			switch name {
			case "abnormal-replica":
				stale = stale.Clone(core.WithRemoveStorePeer(3))
				f.PutRegion(stale)
			case "temporary":
				for i, zone := range []string{"a", "a", "b", "c"} {
					f.SetStoreLabel(uint64(i+1), map[string]string{"zone": zone})
				}
				rule := f.ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
				rule.LocationLabels = []string{"zone"}
				f.setRules(rule)
				f.SetStoreBusy(4, true)
			case "specialUse":
				f.SetStoreLabel(4, map[string]string{filter.SpecialUseKey: filter.SpecialUseHotRegion})
				manager.ExpireAffinityGroup(id)
			case "rejected-target", "stale-rejected-target":
				f.SetStoreLabel(2, map[string]string{"zone": "excluded"})
				rule := f.ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
				rule.LabelConstraints = []placement.LabelConstraint{{Key: "zone", Op: placement.NotIn, Values: []string{"excluded"}}}
				f.setRules(rule)
				if name == "stale-rejected-target" {
					advance = core.WithIncConfVer()
				}
			case "first-win":
				manager.ExpireAffinityGroup(id)
			case "stale-leader":
				advance = core.WithLeader(stale.GetStoreVoter(1))
				manager.ExpireAffinityGroup(id)
			case "stale-version":
				advance = core.WithIncVersion()
				manager.ExpireAffinityGroup(id)
			case "stale-confver":
				advance = core.WithIncConfVer()
				manager.ExpireAffinityGroup(id)
			}

			wantRegionCount := 1
			if advance == nil {
				survivor := f.GetRegion(1)
				f.PutRegion(survivor.Clone(core.WithEndKey(stale.GetEndKey()), core.WithIncVersion()))
				manager.InvalidCache(stale.GetID()) // The overlap handler has already run.
				re.Nil(f.GetRegion(stale.GetID()))
			} else {
				f.PutRegion(stale.Clone(advance))
				manager.GetAndCacheRegionAffinityGroupState(f.GetRegion(stale.GetID()))
				wantRegionCount = 2
			}

			before := manager.GetAffinityGroupState(id)
			re.Equal(wantRegionCount, before.RegionCount)
			if name == "valid" {
				re.Equal(1, before.AffinityRegionCount)
			}
			if before.AffinitySchedulingAllowed {
				wantPhase := affinity.PhaseStable
				if name == "stale-rejected-target" {
					wantPhase = affinity.PhasePreparing
				}
				re.Equal(wantPhase, before.Phase)
			}
			saved, err := f.GetStorage().LoadAffinityGroup(id)
			re.NoError(err)

			re.Empty(f.Check(stale))
			after := manager.GetAffinityGroupState(id)
			re.Equal(before.RegionCount, after.RegionCount)
			re.Equal(before.AffinityRegionCount, after.AffinityRegionCount)
			re.Equal(before.Phase, after.Phase)
			re.True(before.MatchesTarget(after))
			persisted, err := f.GetStorage().LoadAffinityGroup(id)
			re.NoError(err)
			re.Equal(saved, persisted)
		})
	}
}

func TestAffinityCheckerPatrolSnapshotAfterPriorityRangeChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		f := newAffinityBalanceTest(t, 3)
		groupID := balanceTestGroupID("_tidb_pt_100_p1")
		start, end, nextEnd := balanceTestKey("a"), balanceTestKey("b"), balanceTestKey("c")
		group := &affinity.Group{ID: groupID, LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 3}}
		re.NoError(createAffinityGroupForTest(f.affinityManager, group, keyutil.NewKeyRange(start, end)))
		f.AddLeaderRegionWithRange(1, start, end, 1, 2, 3)
		old := f.GetRegion(1)
		current := old.Clone(core.WithEndKey([]byte(nextEnd)), core.WithIncVersion())
		re.NotEmpty(f.GetRegionLabeler().GetSplitKeys(current.GetStartKey(), current.GetEndKey()))

		ctx := t.Context()
		ops := operator.NewController(ctx, f.BasicCluster, f.GetSharedConfig(), nil)
		controller := NewController(ctx, f.Cluster, f.PersistOptions, ops)
		controller.splitChecker.PauseOrResume(60)
		controller.workerCount = 1
		patrol := controller.patrolRegionContext
		patrol.init(ctx)
		patrol.startPatrolRegionWorkers(controller)
		defer patrol.stop()

		parked, resume := make(chan struct{}), make(chan struct{})
		resumePatrol := sync.OnceFunc(func() { close(resume) })
		defer resumePatrol()
		const lookupHook = "github.com/tikv/pd/pkg/schedule/affinity/afterRegionLabelLookup"
		re.NoError(failpoint.EnableCall(lookupHook, func() {
			select {
			case <-parked:
			default:
				close(parked)
				<-resume
			}
		}))
		t.Cleanup(func() { re.NoError(failpoint.Disable(lookupHook)) })

		patrol.regionChan <- old
		synctest.Wait()
		select {
		case <-parked:
		default:
			t.Fatal("patrol did not reach the affinity lookup")
		}
		re.Zero(f.affinityManager.GetAffinityGroupState(groupID).RegionCount)

		f.PutRegion(current)
		controller.priorityInspector.addOrRemoveRegion(-1, current.GetID())
		synctest.Sleep(f.GetCheckerConfig().GetPatrolRegionInterval()*10 + time.Nanosecond)
		re.Equal([]uint64{current.GetID()}, controller.GetPriorityRegions())
		checks := promtestutil.ToFloat64(affinityCheckerCounter)
		controller.checkPriorityRegions()
		re.Equal(checks+1, promtestutil.ToFloat64(affinityCheckerCounter))

		resumePatrol()
		synctest.Wait()
		state := f.affinityManager.GetAffinityGroupState(groupID)
		re.Zero(state.RegionCount)
		re.Zero(state.AffinityRegionCount)
	})
}

func newAffinityCheckerTest(t *testing.T, stores uint64) (*mockcluster.Cluster, *AffinityChecker) {
	t.Helper()
	opt := newAffinityTestOptions()
	cluster := mockcluster.NewCluster(t.Context(), opt)
	for id := uint64(1); id <= stores; id++ {
		cluster.AddRegionStore(id, 10)
	}
	return cluster, newTestAffinityChecker(t.Context(), cluster, opt)
}

func requireAffinityTestGroup(t *testing.T, cluster *mockcluster.Cluster, id string, leader uint64, voters []uint64, ranges ...keyutil.KeyRange) {
	t.Helper()
	require.NoError(t, createAffinityGroupForTest(cluster.GetAffinityManager(),
		&affinity.Group{ID: id, LeaderStoreID: leader, VoterStoreIDs: voters}, ranges...))
}

func TestAffinityCheckerGates(t *testing.T) {
	for _, tt := range []struct {
		name          string
		regionOptions []core.RegionCreateOption
		run           func(*testing.T, *mockcluster.Cluster, *AffinityChecker, *core.RegionInfo)
	}{
		{name: "pause and resume", run: func(t *testing.T, _ *mockcluster.Cluster, checker *AffinityChecker, region *core.RegionInfo) {
			checker.PauseOrResume(60)
			require.Nil(t, checker.Check(region))
			checker.PauseOrResume(0)
			requireAffinityMove(t, checker.Check(region))
		}},
		{name: "multiple groups", run: func(t *testing.T, cluster *mockcluster.Cluster, checker *AffinityChecker, _ *core.RegionInfo) {
			cluster.PutRegion(cluster.GetRegion(1).Clone(withAffinityTestRange("", "m")))
			region := cluster.MockRegionInfo(2, 2, []uint64{3, 4}, nil, nil)
			cluster.PutRegion(region.Clone(withAffinityTestRange("m", "")))
			requireAffinityTestGroup(t, cluster, "test_group", 2, []uint64{1, 2, 3}, affinityTestRange("", "m"))
			requireAffinityTestGroup(t, cluster, "other", 2, []uint64{2, 3, 4}, affinityTestRange("m", ""))
			requireAffinityMove(t, checker.Check(cluster.GetRegion(1)))
			require.Nil(t, checker.Check(cluster.GetRegion(2)))
		}},
		{name: "outside group", run: func(t *testing.T, cluster *mockcluster.Cluster, checker *AffinityChecker, region *core.RegionInfo) {
			require.False(t, checker.hasAffinityGroups())
			requireAffinityTestGroup(t, cluster, "test_group", 2, []uint64{1, 2, 3}, affinityTestRange("z", ""))
			require.True(t, checker.hasAffinityGroups())
			require.Nil(t, checker.Check(region))
		}},
		{name: "concurrent group deletion", run: func(t *testing.T, cluster *mockcluster.Cluster, checker *AffinityChecker, region *core.RegionInfo) {
			require.NotNil(t, checker.Check(region))
			barrier := &getStoreBarrierCluster{CheckerCluster: cluster, entered: make(chan struct{}), release: make(chan struct{})}
			checker.cluster = barrier
			done := make(chan struct{})
			go func() {
				defer close(done)
				checker.Check(region)
			}()
			select {
			case <-barrier.entered:
			case <-time.After(3 * time.Second):
				close(barrier.release)
				<-done
				t.Fatal("checker did not reach store lookup")
			}
			err := cluster.GetAffinityManager().DeleteAffinityGroups([]string{"test_group"}, true)
			close(barrier.release)
			<-done
			require.NoError(t, err)
			require.Nil(t, checker.Check(region))
		}},
		{name: "no leader", regionOptions: []core.RegionCreateOption{core.WithLeader(nil)}},
		{name: "unhealthy", regionOptions: []core.RegionCreateOption{func(region *core.RegionInfo) {
			core.WithDownPeers([]*pdpb.PeerStats{{Peer: region.GetStorePeer(2)}})(region)
		}}},
		{name: "group unavailable", run: func(t *testing.T, cluster *mockcluster.Cluster, checker *AffinityChecker, region *core.RegionInfo) {
			cluster.SetStoreEvictLeader(2, true)
			state := waitAffinityAvailability(t, cluster.GetAffinityManager(), false)
			require.Equal(t, affinity.PhasePending, state.Phase)
			require.Nil(t, checker.Check(region))
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.name == "group unavailable" {
				enableFastAffinityAvailabilityCheck(t)
			}
			cluster, checker := newAffinityCheckerTest(t, 4)
			addAffinityTestRegion(cluster, 1, 1, 2, 3)
			region := cluster.GetRegion(1).Clone(tt.regionOptions...)
			cluster.PutRegion(region)
			if tt.name != "multiple groups" && tt.name != "outside group" {
				requireAffinityTestGroup(t, cluster, "test_group", 2, []uint64{1, 2, 3}, affinityTestRange("", ""))
			}
			if tt.run != nil {
				tt.run(t, cluster, checker, region)
			} else {
				require.Nil(t, checker.Check(region))
			}
		})
	}

	t.Run("target layout", checkAffinityTargetLayouts)
	t.Run("leader transfer restrictions", checkAffinityLeaderTransferRestrictions)
}

func waitAffinityAvailability(t *testing.T, manager *affinity.Manager, allowed bool) *affinity.GroupState {
	t.Helper()
	var state *affinity.GroupState
	testutil.Eventually(require.New(t), func() bool {
		state = manager.GetAffinityGroupState("test_group")
		return state != nil && state.AffinitySchedulingAllowed == allowed
	})
	require.NotNil(t, state)
	require.Equal(t, allowed, state.AffinitySchedulingAllowed)
	return state
}

func TestAffinityAvailabilityCheck(t *testing.T) {
	for _, tt := range []struct {
		name  string
		check func(*testing.T, *mockcluster.Cluster, *AffinityChecker)
	}{
		{"offline", func(t *testing.T, cluster *mockcluster.Cluster, _ *AffinityChecker) {
			cluster.SetStoreOffline(2)
			state := waitAffinityAvailability(t, cluster.GetAffinityManager(), false)
			require.Equal(t, affinity.PhasePending, state.Phase)
		}},
		{"unhealthy", func(t *testing.T, cluster *mockcluster.Cluster, _ *AffinityChecker) {
			manager := cluster.GetAffinityManager()
			cluster.SetStoreDisconnect(2)
			cluster.SetStoreDisconnect(3)
			require.Equal(t, affinity.PhasePending, waitAffinityAvailability(t, manager, false).Phase)
			cluster.SetStoreUp(2)
			cluster.SetStoreUp(3)
			require.Equal(t, affinity.PhasePreparing, waitAffinityAvailability(t, manager, true).Phase)

			cluster.SetStoreDown(3)
			require.Equal(t, affinity.PhasePending, waitAffinityAvailability(t, manager, false).Phase)
			cluster.SetStoreUp(3)
			synctest.Sleep(2 * time.Second)
			state := manager.GetAffinityGroupState("test_group")
			require.NotNil(t, state)
			require.True(t, state.RegularSchedulingAllowed)
			require.Equal(t, affinity.PhasePending, state.Phase)

			testutil.Eventually(require.New(t), func() bool {
				region := cluster.GetRegion(1)
				manager.ObserveAvailableRegion(region, manager.GetAffinityGroupState("test_group"))
				_, aligned := manager.GetAndCacheRegionAffinityGroupState(region)
				return aligned
			})
			state = manager.GetAffinityGroupState("test_group")
			require.NotNil(t, state)
			require.True(t, state.AffinitySchedulingAllowed)
			require.Equal(t, affinity.PhaseStable, state.Phase)
		}},
		{"degraded and restored", func(t *testing.T, cluster *mockcluster.Cluster, checker *AffinityChecker) {
			addAffinityTestRegion(cluster, 100, 4, 2, 3)
			region := cluster.GetRegion(100)
			manager := cluster.GetAffinityManager()
			manager.DegradeAffinityGroup("test_group")
			synctest.Sleep(100 * time.Millisecond)
			synctest.Wait()
			require.True(t, manager.GetAffinityGroupState("test_group").AffinitySchedulingAllowed)

			requireAffinityMove(t, checker.Check(region))
			manager.DegradeAffinityGroup("test_group")
			require.Nil(t, checker.Check(region))
			manager.RestoreAffinityGroup("test_group")
			requireAffinityMove(t, checker.Check(region))
		}},
		{"recovery with same voters", func(t *testing.T, cluster *mockcluster.Cluster, checker *AffinityChecker) {
			region := cluster.GetRegion(1)
			manager := cluster.GetAffinityManager()
			// Establish the store availability snapshot before asking the
			// checker to learn a new leader from the existing voters.
			synctest.Sleep(100 * time.Millisecond)
			synctest.Wait()
			requireAffinityMove(t, checker.Check(region))
			manager.DegradeAffinityGroup("test_group")
			require.Nil(t, checker.Check(region))
			state := manager.GetAffinityGroupState("test_group")
			require.True(t, state.AffinitySchedulingAllowed)
			require.Equal(t, uint64(1), state.LeaderStoreID)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				enableFastAffinityAvailabilityCheck(t)
				cluster, checker := newAffinityCheckerTest(t, 4)
				leader := uint64(1)
				if tt.name == "degraded and restored" || tt.name == "recovery with same voters" {
					leader = 2
				}
				addAffinityTestRegion(cluster, 1, 1, 2, 3)
				requireAffinityTestGroup(t, cluster, "test_group", leader, []uint64{1, 2, 3}, affinityTestRange("", ""))
				state := cluster.GetAffinityManager().GetAffinityGroupState("test_group")
				require.NotNil(t, state)
				require.True(t, state.AffinitySchedulingAllowed)
				require.Equal(t, affinity.PhasePreparing, state.Phase)
				tt.check(t, cluster, checker)
			})
		})
	}
}

func TestAffinityMergeCheck(t *testing.T) {
	down := func(r *core.RegionInfo) *core.RegionInfo {
		return r.Clone(core.WithDownPeers([]*pdpb.PeerStats{{Peer: r.GetStorePeer(2)}}))
	}
	otherLeader := func(r *core.RegionInfo) *core.RegionInfo {
		return r.Clone(core.WithLeader(r.GetStorePeer(2)))
	}
	extraLearner := func(r *core.RegionInfo) *core.RegionInfo {
		return r.Clone(core.WithAddPeer(&metapb.Peer{Id: 104, StoreId: 4, Role: metapb.PeerRole_Learner}))
	}
	b, c := hex.EncodeToString(testutil.TxnKeyspaceKey([]byte("b"))),
		hex.EncodeToString(testutil.TxnKeyspaceKey([]byte("c")))
	for _, tt := range []struct {
		name                                                   string
		size, neighborSize                                     int64
		affinityMax                                            int
		configure                                              func(*testing.T, *mockcluster.Cluster)
		source, neighbor                                       func(*core.RegionInfo) *core.RegionInfo
		noNeighbor, differentGroups, bothDirections, fromCheck bool
		rejections                                             prometheus.Counter
		wantMove, wantMerge                                    bool
	}{
		{name: "same group", wantMerge: true},
		{name: "through checker", fromCheck: true, size: 5, neighborSize: 5, wantMerge: true},
		{name: "no neighbor", noNeighbor: true},
		{name: "different groups", differentGroups: true},
		{name: "oversized source", size: 70, affinityMax: 60},
		{name: "oversized result", size: 45, neighborSize: 25, affinityMax: 60},
		{name: "stricter affinity limit", size: 15, neighborSize: 6},
		{name: "affinity size zero", configure: func(_ *testing.T, cluster *mockcluster.Cluster) {
			cluster.SetMaxAffinityMergeRegionSize(0)
		}},
		{name: "global size zero", configure: func(_ *testing.T, cluster *mockcluster.Cluster) {
			cluster.SetMaxMergeRegionSize(0)
		}},
		{name: "merge limit zero", configure: func(_ *testing.T, cluster *mockcluster.Cluster) {
			cluster.SetMergeScheduleLimit(0)
		}},
		{name: "neighbor not aligned", neighbor: otherLeader},
		{name: "source not aligned", source: otherLeader, fromCheck: true, size: 5, neighborSize: 5, wantMove: true},
		{name: "unhealthy source", source: down, fromCheck: true, size: 5, neighborSize: 5, rejections: affinityCheckerUnhealthyRegionCounter},
		{name: "unhealthy neighbor", neighbor: down},
		{name: "both directions", bothDirections: true, wantMerge: true},
		{name: "peer store mismatch", neighbor: extraLearner, rejections: affinityMergeCheckerAdjAbnormalPeerStoreCounter},
		{name: "abnormal replica", neighbor: extraLearner, rejections: affinityMergeCheckerAdjAbnormalReplicaCounter,
			configure: func(_ *testing.T, cluster *mockcluster.Cluster) {
				cluster.AddRegionStore(4, 100)
				cluster.SetMaxReplicasWithLabel(true, 3)
			}},
		{name: "placement split key", configure: func(t *testing.T, cluster *mockcluster.Cluster) {
			cluster.SetMaxReplicasWithLabel(true, 3)
			require.NoError(t, cluster.GetRuleManager().SetRule(&placement.Rule{
				GroupID: "test", ID: "test_rule", Role: placement.Voter, Count: 3, StartKeyHex: b, EndKeyHex: c,
			}))
		}},
		{name: "labeler split key", configure: func(t *testing.T, cluster *mockcluster.Cluster) {
			require.NoError(t, cluster.GetRegionLabeler().SetLabelRule(&labeler.LabelRule{
				ID: "test_rule", Labels: []labeler.RegionLabel{{Key: "test", Value: "value"}},
				RuleType: labeler.KeyRange, Data: labeler.MakeKeyRanges(b, c),
			}))
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			re := require.New(t)
			cluster, checker := newAffinityCheckerTest(t, 3)
			cluster.SetMaxAffinityMergeRegionSize(20)
			cluster.SetMaxMergeRegionSize(54)
			cluster.SetMergeScheduleLimit(1)
			if tt.affinityMax != 0 {
				cluster.SetMaxAffinityMergeRegionSize(tt.affinityMax)
			}
			if tt.configure != nil {
				tt.configure(t, cluster)
			}
			put := func(id uint64, start, end string, size int64, change func(*core.RegionInfo) *core.RegionInfo) *core.RegionInfo {
				if size == 0 {
					size = 10
				}
				return putAffinityMergeRegion(cluster, id, start, end, size, change)
			}
			source := put(1, "a", "b", tt.size, tt.source)
			if !tt.noNeighbor {
				put(2, "b", "c", tt.neighborSize, tt.neighbor)
			}
			if tt.bothDirections {
				put(3, "0", "a", 5, nil)
			}

			manager := cluster.GetAffinityManager()
			groupRange := affinityTestRange("", "")
			if tt.differentGroups {
				groupRange = affinityTestRange("a", "b")
				requireAffinityTestGroup(t, cluster, "other", 1, []uint64{1, 2, 3}, affinityTestRange("b", "c"))
			}
			requireAffinityTestGroup(t, cluster, "test_group", 1, []uint64{1, 2, 3}, groupRange)
			state, _ := manager.GetRegionAffinityGroupState(source)
			re.NotNil(state)
			var before float64
			if tt.rejections != nil {
				before = promtestutil.ToFloat64(tt.rejections)
			}
			var ops []*operator.Operator
			if tt.fromCheck {
				ops = checker.Check(source)
			} else {
				ops = checker.mergeCheck(source, state)
			}
			if tt.wantMove {
				requireAffinityMove(t, ops)
				return
			}
			if !tt.wantMerge {
				re.Nil(ops)
				if tt.rejections != nil {
					re.Equal(1.0, promtestutil.ToFloat64(tt.rejections)-before)
				}
				return
			}
			re.Len(ops, 2)
			re.Contains(ops[0].Desc(), "merge")
			re.Zero(ops[0].Kind() & operator.OpMerge)
			for _, op := range ops {
				re.Equal(operator.OpAffinity, op.Kind()&operator.OpAffinity)
				re.Equal(operator.OpAffinity, op.SchedulerKind())
			}
			switch tt.name {
			case "same group":
				// The source can hold a stale target while its neighbor has already aligned.
				_, err := manager.UpdateAffinityGroupPeers("test_group", 2, []uint64{1, 2, 3})
				re.NoError(err)
				neighbor := otherLeader(cluster.GetRegion(2))
				cluster.PutRegion(neighbor)
				_, aligned := manager.GetRegionAffinityGroupState(neighbor)
				re.True(aligned)
				re.Empty(checker.mergeCheck(source, state))
			case "both directions":
				re.Equal(uint64(3), ops[0].GetRelatedMergeRegion())
			}
		})
	}

	t.Run("keyspace metadata", func(t *testing.T) {
		const modeFlag = "github.com/tikv/pd/pkg/versioninfo/kerneltype/mockNextGenBuildFlag"
		for _, mode := range []struct{ name, value string }{
			{"classic", "return(false)"}, {"nextgen", "return(true)"},
		} {
			t.Run(mode.name, func(t *testing.T) {
				require.NoError(t, failpoint.Enable(modeFlag, mode.value))
				t.Cleanup(func() { require.NoError(t, failpoint.Disable(modeFlag)) })
				require.Equal(t, mode.name == "nextgen", kerneltype.IsNextGen())
				checkAffinityMergeKeyspaceMetadata(t)
			})
		}
	})
	t.Run("operator controller", checkAffinityMergeOperatorSuccess)
}

func putAffinityMergeRegion(cluster *mockcluster.Cluster, id uint64, start, end string, size int64, change func(*core.RegionInfo) *core.RegionInfo) *core.RegionInfo {
	region := cluster.AddLeaderRegion(id, 1, 2, 3).Clone(withAffinityTestRange(start, end),
		core.SetApproximateSize(size), core.SetApproximateKeys(size*10000))
	if change != nil {
		region = change(region)
	}
	cluster.PutRegion(region)
	return region
}

func checkAffinityMergeOperatorSuccess(t *testing.T) {
	re := require.New(t)
	cluster, checker := newAffinityCheckerTest(t, 3)
	cluster.SetMaxAffinityMergeRegionSize(30)
	for i, start := range []string{"a", "b", "c"} {
		putAffinityMergeRegion(cluster, uint64(i+1), start, []string{"b", "c", "d"}[i], 10, nil)
	}
	requireAffinityTestGroup(t, cluster, "test_group", 1, []uint64{1, 2, 3}, affinityTestRange("", ""))
	source, target, neighbor := cluster.GetRegion(1), cluster.GetRegion(2), cluster.GetRegion(3)
	ops := checker.Check(source)
	re.Len(ops, 2)

	stream := hbstream.NewTestHeartbeatStreams(t.Context(), cluster, false)
	t.Cleanup(stream.Close)
	controller := operator.NewController(t.Context(), cluster.GetBasicCluster(), cluster.GetSharedConfig(), stream)
	controller.SetSuccessCallbacks(checker.RecordOpSuccess)
	re.True(controller.AddOperator(ops...))

	// A passive merge completes when its region replaces the source range.
	merged := target.Clone(core.WithStartKey(source.GetStartKey()), core.WithIncVersion(),
		core.SetApproximateSize(20), core.SetApproximateKeys(20))
	cluster.PutRegion(merged)
	re.False(checker.recentMergeCache.Exists(source.GetID()))
	re.False(checker.recentMergeCache.Exists(target.GetID()))
	re.Len(checker.Check(merged), 2)
	controller.Dispatch(merged, operator.DispatchFromHeartBeat, func(uint64) {})
	re.Equal(operator.SUCCESS, ops[1].Status())
	re.True(checker.recentMergeCache.Exists(source.GetID()))
	re.True(checker.recentMergeCache.Exists(target.GetID()))
	re.Nil(checker.Check(merged))
	re.Nil(checker.Check(neighbor))
}

type affinityBoundaryCluster struct {
	*mockcluster.Cluster
	txnBoundaryID *uint32
}

func (c *affinityBoundaryCluster) GetKeyspaceBoundaryIDs(_, txn *keyspace.IDRange, _ int, _ bool) (rawIDs, txnIDs []uint32, ready bool) {
	if c.txnBoundaryID != nil && txn != nil && txn.Start <= *c.txnBoundaryID && *c.txnBoundaryID <= txn.End {
		return nil, []uint32{*c.txnBoundaryID}, true
	}
	return nil, nil, true
}

func checkAffinityMergeKeyspaceMetadata(t *testing.T) {
	re := require.New(t)
	opt := newAffinityTestOptions()
	opt.SetMaxAffinityMergeRegionSize(20)
	cluster := &affinityBoundaryCluster{Cluster: mockcluster.NewCluster(t.Context(), opt)}
	for id := uint64(1); id <= 3; id++ {
		cluster.AddRegionStore(id, 100)
	}

	const id = 42
	left, right := keyspace.MakeRegionBound(id), keyspace.MakeRegionBound(id+1)
	region := func(id uint64, start, end []byte) *core.RegionInfo {
		r := cluster.AddLeaderRegion(id, 1, 2, 3).Clone(
			core.WithStartKey(start), core.WithEndKey(end), core.SetApproximateSize(5), core.SetApproximateKeys(5),
		)
		cluster.PutRegion(r)
		return r
	}
	source := region(1, left.TxnLeftBound, left.TxnRightBound)
	region(2, right.TxnLeftBound, right.TxnRightBound)

	// Persist a legacy group spanning both keyspaces before replaying its watch events.
	manager, regionLabeler := cluster.GetAffinityManager(), cluster.GetRegionLabeler()
	group := &affinity.Group{ID: "legacy-group", LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 3}}
	store := cluster.GetStorage()
	re.NoError(store.SaveAffinityGroup(store, group.ID, group))
	rule := affinity.MakeLabelRule(affinity.GroupKeyRanges{
		GroupID:   group.ID,
		KeyRanges: []keyutil.KeyRange{{StartKey: left.TxnLeftBound, EndKey: right.TxnRightBound}},
	})
	manager.SyncGroupFromEtcd(group)
	re.NoError(regionLabeler.SetLabelRule(rule))
	manager.SyncKeyRangesBatch([]affinity.LabelRuleChange{affinity.NewLabelRuleChange(rule.ID, rule)})
	re.Empty(regionLabeler.GetSplitKeys(left.TxnLeftBound, right.TxnRightBound))
	_, err := manager.UpdateAffinityGroupPeers(group.ID, group.LeaderStoreID, group.VoterStoreIDs)
	re.NoError(err)
	groupState, aligned := manager.GetRegionAffinityGroupState(source)
	re.True(aligned)

	checker := newTestAffinityChecker(t.Context(), cluster, opt)
	boundaryID := uint32(id + 1)
	cluster.txnBoundaryID = &boundaryID
	re.Empty(checker.mergeCheck(source, groupState))

	cluster.txnBoundaryID = nil
	ops := checker.mergeCheck(source, groupState)
	re.Len(ops, 2)
	re.Equal("affinity-merge-region", ops[0].Desc())
}

func checkAffinityTargetLayouts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		peers  []uint64
		leader uint64
		voters []uint64
		kind   operator.OpKind
	}{
		{"aligned", []uint64{1, 2, 3}, 1, []uint64{1, 2, 3}, 0},
		{"unordered voters", []uint64{1, 2, 3}, 1, []uint64{3, 1, 2}, 0},
		{"leader only", []uint64{1, 2, 3}, 3, []uint64{1, 2, 3}, operator.OpLeader},
		{"voters only", []uint64{1, 2, 4}, 1, []uint64{1, 2, 3}, operator.OpRegion},
		{"leader without peer", []uint64{1, 2, 4}, 3, []uint64{1, 2, 3}, operator.OpLeader | operator.OpRegion},
		{"partial overlap", []uint64{1, 2, 3}, 4, []uint64{1, 4, 5}, operator.OpLeader | operator.OpRegion},
		{"disjoint voters", []uint64{1, 2, 4}, 5, []uint64{3, 5, 6}, operator.OpLeader | operator.OpRegion},
		{"one replica", []uint64{1}, 2, []uint64{2}, operator.OpLeader | operator.OpRegion},
		{"five replicas", []uint64{1, 2, 3, 4, 5}, 8, []uint64{6, 7, 8, 9, 10}, operator.OpLeader | operator.OpRegion},
		{"different replica counts", []uint64{1, 2, 3}, 8, []uint64{6, 7, 8, 9, 10}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAffinityBalanceTest(t, 10)
			f.SetMaxReplicasWithLabel(true, len(tc.peers))
			addAffinityTestRegion(f.Cluster, 1, tc.peers[0], tc.peers[1:]...)
			target := &affinity.Group{ID: "test_group", LeaderStoreID: tc.leader, VoterStoreIDs: tc.voters}
			require.NoError(t, createAffinityGroupForTest(f.affinityManager, target, affinityTestRange("", "")))
			region := f.GetRegion(1)
			group, _ := f.affinityManager.GetRegionAffinityGroupState(region)
			require.NotNil(t, group)
			require.Equal(t, target.ID, group.ID)

			ops := f.Check(region)
			if tc.kind == 0 {
				require.Nil(t, ops)
				return
			}
			require.Len(t, ops, 1)
			require.Equal(t, "affinity-move-region", ops[0].Desc())
			require.Equal(t, operator.OpAffinity|tc.kind, ops[0].Kind())
			require.Equal(t, operator.OpAffinity, ops[0].SchedulerKind())
		})
	}
}

func TestAffinityCheckerPreserveLearners(t *testing.T) {
	for _, tt := range []struct {
		name                           string
		lastVoter, leader, targetVoter uint64
		learners                       []uint64
	}{
		{"transfer leader", 3, 2, 3, []uint64{4}},
		{"replace voter", 4, 1, 3, []uint64{5}},
		{"move with multiple learners", 3, 2, 6, []uint64{4, 5}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cluster, checker := newAffinityCheckerTest(t, 6)
			cluster.SetMaxReplicasWithLabel(true, 3)
			rule := newLearnerRule()
			rule.Count = len(tt.learners)
			require.NoError(t, cluster.GetRuleManager().SetRule(rule))
			addAffinityTestRegion(cluster, 1, 1, 2, tt.lastVoter)
			region := putLearners(cluster, 1, tt.learners...)
			requireAffinityTestGroup(t, cluster, "test_group", tt.leader, []uint64{1, 2, tt.targetVoter}, affinityTestRange("", ""))
			op := requireAffinityMove(t, checker.Check(region))
			require.Positive(t, op.Len())
			verifyLearnersPreserved(require.New(t), op, tt.learners)
		})
	}
}

// verifyLearnersPreserved checks that the operator does not remove or modify any learner peers.
// It uses type assertions to check specific step types rather than string matching for better robustness.
func verifyLearnersPreserved(re *require.Assertions, op *operator.Operator, learnerStores []uint64) {
	learnerStoreSet := make(map[uint64]bool)
	for _, store := range learnerStores {
		learnerStoreSet[store] = true
	}

	// Check that no step removes or modifies any of the learner stores
	for i := range op.Len() {
		step := op.Step(i)
		re.False(func() bool {
			switch s := step.(type) {
			case operator.RemovePeer:
				// Check if removing a learner peer
				return learnerStoreSet[s.FromStore]
			case operator.PromoteLearner:
				// Check if promoting a learner to voter (this changes the learner)
				return learnerStoreSet[s.ToStore]
			case operator.ChangePeerV2Enter:
				// Check PromoteLearners in joint consensus enter
				for _, pl := range s.PromoteLearners {
					if learnerStoreSet[pl.ToStore] {
						return true
					}
				}
			case operator.ChangePeerV2Leave:
				// Check PromoteLearners in joint consensus leave
				for _, pl := range s.PromoteLearners {
					if learnerStoreSet[pl.ToStore] {
						return true
					}
				}
			}
			return false
		}())
	}
}

// TestAffinityCheckerNormalizeGroupWhenPlacementRuleMismatch verifies that when the affinity group peers
// don't satisfy placement rules, the checker keeps the group schedulable by normalizing it to the valid Region peers.
func TestAffinityCheckerNormalizeGroupWhenPlacementRuleMismatch(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := newAffinityTestOptions()
	tc := mockcluster.NewCluster(ctx, opt)
	tc.SetMaxReplicasWithLabel(true, 3) // enable placement rules

	// Add stores with zone labels. Only stores 1 and 4 satisfy zone=z1.
	tc.AddLabelsStore(1, 10, map[string]string{"zone": "z1"})
	tc.AddLabelsStore(2, 10, map[string]string{"zone": "z2"})
	tc.AddLabelsStore(3, 10, map[string]string{"zone": "z3"})
	tc.AddLabelsStore(4, 10, map[string]string{"zone": "z1"})

	// Region currently on stores [1,2,3]; not in affinity state for the group below.
	addAffinityTestRegion(tc, 1, 1, 2, 3)

	affinityManager := tc.GetAffinityManager()
	checker := newTestAffinityChecker(ctx, tc, opt)

	// Affinity group expects 4 voters while placement rules (and the region) only allow 3.
	// The checker should normalize the group to the valid Region peers and keep it schedulable.
	group := &affinity.Group{
		ID:            "test_group",
		LeaderStoreID: 1,
		VoterStoreIDs: []uint64{1, 2, 3, 4},
	}
	err := createAffinityGroupForTest(affinityManager, group, affinityTestRange("", ""))
	re.NoError(err)

	ops := checker.Check(tc.GetRegion(1))
	re.Nil(ops, "Group should not schedule when expected peers violate placement rules; it should refetch state instead")

	groupState := affinityManager.GetAffinityGroupState("test_group")
	re.NotNil(groupState)
	re.True(groupState.AffinitySchedulingAllowed)
	re.Equal(affinity.PhaseStable, groupState.Phase)
	re.Equal([]uint64{1, 2, 3}, groupState.VoterStoreIDs)
}

func TestAffinityCheckerLearnsVotersWithoutSpecialUse(t *testing.T) {
	for _, scenario := range []string{"empty", "stored auto", "stored fixed"} {
		t.Run(scenario, func(t *testing.T) {
			re := require.New(t)
			f := newAffinityBalanceTestWithFastStoreScan(t, 4)
			f.SetMaxAffinityMergeRegionSize(0)
			f.SetStoreLabel(4, map[string]string{filter.SpecialUseKey: filter.SpecialUseHotRegion})
			id := balanceTestGroupID("_tidb_pt_100_p1")
			group := &affinity.Group{ID: id}
			if scenario != "empty" {
				group.LeaderStoreID, group.VoterStoreIDs = 1, []uint64{1, 2, 4}
			}
			re.NoError(createAffinityGroupForTest(f.affinityManager, group, keyutil.KeyRange{
				StartKey: []byte(balanceTestKey("a")), EndKey: []byte(balanceTestKey("c")),
			}))
			f.AddLeaderRegionWithRange(1, balanceTestKey("a"), balanceTestKey("b"), 1, 2, 4)
			f.AddLeaderRegionWithRange(2, balanceTestKey("b"), balanceTestKey("c"), 1, 2, 3)
			for _, region := range f.GetRegions() {
				f.PutRegion(region.Clone(core.SetApproximateSize(1)))
			}
			if scenario != "empty" {
				f.waitForStoreScan(id)
			}
			if scenario == "stored fixed" {
				f.policy(affinity.BalancePolicyFixed, id)
			}

			re.Empty(f.Check(f.GetRegion(1)))
			re.Equal(group.VoterStoreIDs, f.affinityManager.GetAffinityGroupState(id).VoterStoreIDs)
			re.Empty(f.Check(f.GetRegion(2)))
			if scenario == "stored fixed" {
				re.Equal(group.VoterStoreIDs, f.affinityManager.GetAffinityGroupState(id).VoterStoreIDs)
				return
			}
			re.Equal([]uint64{1, 2, 3}, f.affinityManager.GetAffinityGroupState(id).VoterStoreIDs)
			ops := f.Check(f.GetRegion(1))
			re.Len(ops, 1)
			re.Empty(f.Check(applyLearnerOperator(t, f.Cluster, ops[0])))
			re.Empty(f.Check(f.GetRegion(2)))
			re.Equal(affinity.PhaseStable, f.affinityManager.GetAffinityGroupState(id).Phase)
		})
	}
}

func checkAffinityLeaderTransferRestrictions(t *testing.T) {
	for _, condition := range []string{"grant-leader", "evict-leader", "reject-leader"} {
		t.Run(condition, func(t *testing.T) {
			f := newAffinityBalanceTest(t, 3)
			id := f.seed("100", 1, 1)[0]
			_, err := f.affinityManager.UpdateAffinityGroupPeers(id, 2, []uint64{1, 2, 3})
			require.NoError(t, err)
			region := f.GetRegion(1)
			require.Len(t, f.Check(region), 1)
			switch condition {
			case "grant-leader":
				require.NoError(t, f.PauseLeaderTransfer(1, constant.Out))
			case "evict-leader":
				f.SetStoreEvictLeader(2, true)
			case "reject-leader":
				f.SetLabelProperty("reject-leader", "reject", "leader")
				f.SetStoreLabel(2, map[string]string{"reject": "leader"})
			}
			require.Nil(t, f.Check(region))
			require.Equal(t, uint64(2), f.affinityManager.GetAffinityGroupState(id).LeaderStoreID)
			if condition == "grant-leader" {
				f.ResumeLeaderTransfer(1, constant.Out)
				require.Len(t, f.Check(region), 1)
			}
		})
	}
}

// TestAffinityCheckerRegionHasBetterLocation tests how the checker handles a Region where isRegionPlacementRuleSatisfiedWithBestLocation returns false.
func TestAffinityCheckerRegionHasBetterLocation(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := newAffinityTestOptions()
	opt.SetLocationLabels([]string{"region", "zone", "host"})
	tc := mockcluster.NewCluster(ctx, opt)

	tc.AddLabelsStore(1, 0, map[string]string{"region": "r1", "zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"region": "r1", "zone": "z1", "host": "h1"})
	tc.AddLabelsStore(3, 0, map[string]string{"region": "r1", "zone": "z1", "host": "h2"})
	tc.AddLabelsStore(4, 0, map[string]string{"region": "r1", "zone": "z2", "host": "h1"})
	tc.AddLabelsStore(5, 0, map[string]string{"region": "r1", "zone": "z3", "host": "h1"})
	tc.AddLabelsStore(6, 0, map[string]string{"region": "r1", "zone": "z3", "host": "h2"})

	affinityManager := tc.GetAffinityManager()
	checker := newTestAffinityChecker(ctx, tc, opt)

	// Create affinity group without best location
	group := &affinity.Group{
		ID:            "test_group",
		LeaderStoreID: 2,
		VoterStoreIDs: []uint64{1, 2, 3},
	}
	err := createAffinityGroupForTest(affinityManager, group, affinityTestRange("", ""))
	re.NoError(err)

	// No scheduling is generated because the source Region is not at the best location.
	addAffinityTestRegion(tc, 100, 1, 3, 4)
	region := tc.GetRegion(100)
	re.False(checker.isRegionPlacementRuleSatisfiedWithBestLocation(region, true))
	ops := checker.Check(region)
	re.Nil(ops)
	groupState := affinityManager.GetAffinityGroupState("test_group")
	re.NotNil(groupState)
	re.Equal([]uint64{1, 2, 3}, groupState.VoterStoreIDs)

	// Because the Group’s currently specified Peers are not at the best location,
	// they are cleared and replaced with the source Region’s Peers.
	// In this case, no scheduling is generated, but the Peers are updated.
	addAffinityTestRegion(tc, 200, 1, 4, 5)
	region = tc.GetRegion(200)
	re.True(checker.isRegionPlacementRuleSatisfiedWithBestLocation(region, false))
	ops = checker.Check(region)
	re.Nil(ops)
	groupState = affinityManager.GetAffinityGroupState("test_group")
	re.NotNil(groupState)
	re.Equal([]uint64{1, 4, 5}, groupState.VoterStoreIDs)

	// When both the source Region and the target Region are at the best location, scheduling is generated.
	addAffinityTestRegion(tc, 300, 1, 4, 6)
	region = tc.GetRegion(300)
	re.True(checker.isRegionPlacementRuleSatisfiedWithBestLocation(region, true))
	ops = checker.Check(region)
	re.NotNil(ops)
	re.Len(ops, 1)

	// No scheduling is generated when Placement Rules are disabled.
	tc.SetEnablePlacementRules(false)
	ops = checker.Check(region)
	re.Nil(ops)

	// If an IsolationLevel is configured, no scheduling is generated when the required isolation level cannot be met.
	tc.SetEnablePlacementRules(true)
	rule := tc.GetRuleManager().GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
	re.NotNil(rule)
	rule.IsolationLevel = "region"
	re.NoError(tc.GetRuleManager().SetRule(rule))
	ops = checker.Check(region)
	re.Nil(ops)
}

func TestAffinityBestLocationFilteredByTemporarySourceState(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := newAffinityTestOptions()
	opt.SetLocationLabels([]string{"region", "zone", "host"})
	tc := mockcluster.NewCluster(ctx, opt)

	tc.AddLabelsStore(1, 0, map[string]string{"region": "r1", "zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"region": "r1", "zone": "z1", "host": "h1"})
	tc.AddLabelsStore(3, 0, map[string]string{"region": "r1", "zone": "z1", "host": "h2"})
	tc.AddLabelsStore(4, 0, map[string]string{"region": "r1", "zone": "z2", "host": "h1"})
	tc.AddLabelsStore(5, 0, map[string]string{"region": "r1", "zone": "z3", "host": "h1"})
	tc.AddLabelsStore(6, 0, map[string]string{"region": "r1", "zone": "z3", "host": "h2"})

	checker := newTestAffinityChecker(ctx, tc, opt)
	tc.AddLeaderRegion(1, 1, 3, 4)
	region := tc.GetRegion(1)

	fit := checker.ruleManager.FitRegion(tc, region)
	re.NotNil(fit)
	re.True(fit.IsSatisfied())
	re.NotEmpty(fit.RuleFits)
	strategy := checker.strategy(region, fit.RuleFits[0].Rule, false)
	oldStoreID, newStoreID, filterByTempState := strategy.getBetterLocation(tc, region, fit, fit.RuleFits[0])
	re.NotZero(oldStoreID)
	re.NotZero(newStoreID)
	re.False(filterByTempState)

	tc.SetStoreBusy(1, true)
	tc.SetStoreBusy(3, true)
	oldStoreID, newStoreID, filterByTempState = strategy.getBetterLocation(tc, region, fit, fit.RuleFits[0])
	re.Zero(oldStoreID)
	re.Zero(newStoreID)
	re.True(filterByTempState)
	re.False(checker.isRegionPlacementRuleSatisfiedWithBestLocation(region, true))
}

// TestAffinityStrictCheckDivergesFromIsRegionReplicated documents the intended
// semantic split: affinity scheduling may reject a region that is already
// placement-rule replicated when a strictly better location still exists.
func TestAffinityStrictCheckDivergesFromIsRegionReplicated(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	opt.SetLocationLabels([]string{"zone", "host"})
	tc := mockcluster.NewCluster(ctx, opt)
	tc.SetEnablePlacementRules(true)
	tc.SetMaxReplicas(3)

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h2"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h3"})

	checker := newTestAffinityChecker(ctx, tc, opt)

	tc.AddLeaderRegion(1, 1, 2, 3)
	region := tc.GetRegion(1)

	re.True(filter.IsRegionReplicated(tc, region))
	re.False(checker.isRegionPlacementRuleSatisfiedWithBestLocation(region, true))
}

func TestCloneRegionWithPeerStores(t *testing.T) {
	for _, tt := range []struct {
		name             string
		leader           uint64
		voters           []uint64
		invalid, witness bool
	}{
		{name: "too few voters", leader: 1, voters: []uint64{1, 2}, invalid: true},
		{name: "too many voters", leader: 1, voters: []uint64{1, 2, 3, 4}, invalid: true},
		{name: "missing leader", leader: 4, voters: []uint64{1, 2, 3}, invalid: true},
		{name: "reordered voters", leader: 3, voters: []uint64{3, 2, 1}},
		{name: "new voter", leader: 2, voters: []uint64{4, 1, 2}},
		{name: "all new voters", leader: 4, voters: []uint64{4, 5, 6}},
		{name: "retained witness", leader: 4, voters: []uint64{4, 2, 5}, witness: true},
		{name: "removed witness", leader: 4, voters: []uint64{4, 5, 3}, witness: true},
		{name: "removed witness with retained leader", leader: 1, voters: []uint64{1, 4, 5}, witness: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			re := require.New(t)
			_, cluster, _ := newLearnerConflictController(t)
			region := cluster.GetRegion(1)
			if tt.witness {
				cluster.SetEnablePlacementRules(false)
				cluster.AddRegionStore(10, 10)
				region = cluster.AddRegionWithLearner(1, 1, []uint64{2, 3}, []uint64{10})
				region = region.Clone(core.WithWitness(region.GetStorePeer(2).GetId()))
			}
			target := cloneRegionWithReplacePeerStores(region, tt.leader, tt.voters...)
			if tt.invalid {
				re.Nil(target)
				return
			}
			re.NotNil(target)
			re.Equal(tt.leader, target.GetLeader().GetStoreId())
			re.Same(target.GetStorePeer(tt.leader), target.GetLeader())
			re.False(target.GetLeader().GetIsWitness())
			re.Equal(region.GetLearners(), target.GetLearners())
			storeIDsEq(re, slices.Clone(tt.voters), target.GetVoters())
			if tt.witness {
				checkWitnessCloneMove(t, cluster, region, target, tt.voters)
			}
		})
	}
}

func checkWitnessCloneMove(t *testing.T, cluster *mockcluster.Cluster, region, target *core.RegionInfo, voters []uint64) {
	t.Helper()
	re := require.New(t)
	roles := map[uint64]placement.PeerRoleType{10: placement.Learner}
	for _, store := range voters {
		roles[store] = placement.Voter
		peer := target.GetStoreVoter(store)
		re.Equal(metapb.PeerRole_Voter, peer.GetRole())
		if old := region.GetStoreVoter(store); old != nil {
			re.Equal(old, peer)
		} else {
			re.False(peer.GetIsWitness(), "new voter on store %d", store)
		}
	}
	roles[target.GetLeader().GetStoreId()] = placement.Leader
	op, err := operator.CreateMoveRegionOperator("test", cluster, region, operator.OpAffinity, roles)
	re.NoError(err)
	cluster.PutRegion(region)
	moved := applyLearnerOperator(t, cluster, op)
	for _, peer := range target.GetPeers() {
		actual := moved.GetStorePeer(peer.GetStoreId())
		re.NotNil(actual)
		re.Equal(peer.GetRole(), actual.GetRole())
		re.Equal(peer.GetIsWitness(), actual.GetIsWitness())
	}
	re.True(region.GetStorePeer(2).GetIsWitness())
	re.Equal(uint64(1), region.GetLeader().GetStoreId())
}

func storeIDsEq(re *require.Assertions, expectedStoreIDs []uint64, peers []*metapb.Peer) {
	storeIDs := make([]uint64, len(peers))
	for i, peer := range peers {
		storeIDs[i] = peer.GetStoreId()
	}
	slices.Sort(storeIDs)
	slices.Sort(expectedStoreIDs)
	re.True(slices.Equal(expectedStoreIDs, storeIDs))
}

// Unschedulable target stores cannot receive affinity operators.
func TestAffinityTargetStoreConditions(t *testing.T) {
	for _, tc := range []struct {
		name      string
		leader    bool
		policy    affinity.BalancePolicy
		special   string
		temporary bool
		relearn   bool
	}{
		{name: "removing"},
		{name: "down"},
		{name: "special use", policy: affinity.BalancePolicyAuto, relearn: true},
		{name: "special use", policy: affinity.BalancePolicyFixed},
		{name: "low space"},
		{name: "busy"},
		{name: "busy", special: "same store", temporary: true},
		{name: "disconnect", special: "same store", temporary: true},
		{name: "preparing", special: "same store", temporary: true},
		{name: "removing", special: "same store"},
		{name: "busy", special: "another store", temporary: true},
		{name: "store limit"},
		{name: "store limit and snapshots"},
		{name: "removing", leader: true},
		{name: "busy", leader: true},
		{name: "reject-leader", leader: true},
		{name: "evict-leader", leader: true},
	} {
		check := func(t *testing.T) {
			re := require.New(t)
			f := newAffinityBalanceTestWithFastStoreScan(t, 5)
			ids := f.seed("100", 1, 1)
			// Move a voter from store 3 to store 4, or the leader to store 2.
			leader, voters, store := uint64(1), []uint64{1, 2, 4}, uint64(4)
			if tc.leader {
				leader, voters, store = 2, []uint64{1, 2, 3}, 2
			}
			if tc.special == "another store" {
				voters = []uint64{1, 4, 5}
			}
			_, err := f.affinityManager.UpdateAffinityGroupPeers(ids[0], leader, voters)
			re.NoError(err)
			if tc.policy != "" {
				f.policy(tc.policy, ids[0])
			}
			f.waitForStoreScan(ids[0])
			// Finish the initial scan with the clock fixed for the store-condition checks.
			synctest.Wait()
			region, group := f.GetRegion(1), f.affinityManager.GetAffinityGroupState(ids[0])
			re.Len(f.Check(region), 1)
			if tc.special != "" {
				specialStore := store
				if tc.special == "another store" {
					specialStore = 5
				}
				f.blockStore(specialStore, "special use")
			}

			var blocked bool
			switch tc.name {
			case "disconnect":
				f.SetStoreDisconnect(store)
				blocked = true
			case "preparing":
				f.PutStore(f.GetStore(store).Clone(core.SetNodeState(metapb.NodeState_Preparing)))
				blocked = true
			default:
				blocked = f.blockStore(store, tc.name) == balanceTemporarilyBlocked
			}
			counter := affinityCheckerTargetStoreRejectedCounter
			if blocked {
				counter = affinityCheckerTargetStoreBlockedCounter
			}
			status, specialUseOnly := f.affinityTargetStoreStatus(region, group)
			re.Equal(tc.name == "special use", specialUseOnly)
			if tc.temporary {
				re.Equal(balanceTemporarilyBlocked, status)
			}
			before := promtestutil.ToFloat64(counter)
			ops := f.Check(region)
			re.Equal(!tc.relearn, group.MatchesTarget(f.affinityManager.GetAffinityGroupState(group.ID)))
			if tc.name == "store limit" {
				re.Len(ops, 1)
				re.Equal(before, promtestutil.ToFloat64(counter))
				return
			}
			re.Empty(ops)
			re.Equal(1.0, promtestutil.ToFloat64(counter)-before)
		}
		t.Run(fmt.Sprintf("%s/leader=%t/policy=%s/special=%s", tc.name, tc.leader, tc.policy, tc.special), func(t *testing.T) {
			synctest.Test(t, check)
		})
	}
}

func TestAffinityPreparingVoterTarget(t *testing.T) {
	re := require.New(t)
	f := newAffinityBalanceTest(t, 4)
	id := f.seed("100", 1, 1)[0]
	f.policy(affinity.BalancePolicyAuto, id)
	_, err := f.affinityManager.UpdateAffinityGroupPeers(id, 1, []uint64{1, 2, 4})
	re.NoError(err)
	region, group := f.GetRegion(1), f.affinityManager.GetAffinityGroupState(id)
	re.True(group.AffinitySchedulingAllowed)
	f.PutStore(f.GetStore(4).Clone(core.SetNodeState(metapb.NodeState_Preparing)))

	re.Equal(balanceAllowed, f.balanceStoreActionChecker()(balanceStoreAction{id: 4}))
	status, specialUseOnly := f.affinityTargetStoreStatus(region, group)
	re.Equal(balanceAllowed, status)
	re.False(specialUseOnly)
	re.Len(f.Check(region), 1)

	f.blockStore(4, "special use")
	re.True(f.GetStore(4).IsPreparing())
	re.Equal(balanceTemporarilyBlocked, f.balanceStoreActionChecker()(balanceStoreAction{id: 4}))
	status, specialUseOnly = f.affinityTargetStoreStatus(region, group)
	re.Equal(balanceTemporarilyBlocked, status)
	re.False(specialUseOnly)
	before := promtestutil.ToFloat64(affinityCheckerTargetStoreBlockedCounter)
	re.Empty(f.Check(region))
	re.Equal(before+1, promtestutil.ToFloat64(affinityCheckerTargetStoreBlockedCounter))
	re.Equal(group, f.affinityManager.GetAffinityGroupState(id))
}

func TestAffinityCheckConvergesDifferentLeadersOnSameVoters(t *testing.T) {
	re := require.New(t)
	f := newAffinityBalanceTestWithFastStoreScan(t, 4, "a", "b", "a", "c")
	f.setRules(
		&placement.Rule{ID: "primary", Index: 1, Override: true, Role: placement.Voter, Count: 2, LocationLabels: []string{"zone"},
			LabelConstraints: []placement.LabelConstraint{{Key: "id", Op: placement.In, Values: []string{"1", "2", "4"}}}},
		&placement.Rule{ID: "secondary", Index: 2, Role: placement.Voter, Count: 1, LocationLabels: []string{"zone"},
			LabelConstraints: []placement.LabelConstraint{{Key: "id", Op: placement.In, Values: []string{"3"}}}},
	)
	f.UpdateRegionCount(2, 100)
	id := balanceTestGroupID("_tidb_pt_100_p1")
	f.group(id, 1, 1, []uint64{1, 2, 3}, "a", "b", "c")
	f.waitForStoreScan(id)
	f.PutRegion(f.GetRegion(2).Clone(core.WithLeader(f.GetRegion(2).GetStoreVoter(2))))
	group := f.affinityManager.GetAffinityGroupState(id)
	region := f.GetRegion(1)
	current, aligned := f.affinityManager.GetRegionAffinityGroupState(region)
	re.Equal(group, current)
	re.True(aligned)
	re.Equal(affinityPlacementReady, f.checkRegionPlacement(region, f.ruleManager.FitRegion(f.Cluster, region)))
	ops := f.Check(f.GetRegion(2))
	re.Len(ops, 1)
	step, ok := ops[0].Step(0).(operator.TransferLeader)
	re.True(ok)
	re.Equal(uint64(2), step.FromStore)
	re.Equal(uint64(1), step.ToStore)
	f.applyBalanceMove(ops[0], 1)
	for _, regionID := range []uint64{1, 2} {
		_, aligned := f.affinityManager.GetAndCacheRegionAffinityGroupState(f.GetRegion(regionID))
		re.True(aligned)
	}
	re.True(group.MatchesTarget(f.affinityManager.GetAffinityGroupState(id)))
}

// Hard isolation rejects the layout even when its improvement is busy, and
// takes precedence over temporary blockers in either rule order.
func TestAffinityCheckerPlacementTemporaryIsolation(t *testing.T) {
	re := require.New(t)
	c, tc, _ := newLearnerConflictController(t)
	tc.AddRegionStore(6, 10)
	for i, zone := range []string{"v", "v", "v", "a", "a", "b"} {
		tc.SetStoreLabel(uint64(i+1), map[string]string{"ID": strconv.Itoa(i + 1), "zone": zone})
	}
	rule := newLearnerRule("4", "5", "6")
	rule.Count, rule.LocationLabels, rule.IsolationLevel = 2, []string{"zone"}, "zone"
	re.NoError(tc.GetRuleManager().SetRule(rule))
	region := putLearners(tc, 1, 4, 5)
	tc.SetStoreBusy(6, true)
	fit := tc.GetRuleManager().FitRegionWithoutCache(tc, region)
	re.True(fit.IsSatisfied())
	re.Equal(affinityPlacementRejected, c.affinityChecker.checkRegionPlacement(region, fit))
	tc.SetStoreBusy(6, false)
	re.Equal(affinityPlacementRejected, c.affinityChecker.checkRegionPlacement(region, fit), "the improvement is now available")
	moved := region.Clone(core.WithRemoveStorePeer(5), core.WithAddPeer(&metapb.Peer{Id: 202, StoreId: 6, Role: metapb.PeerRole_Learner}))
	re.True(c.affinityChecker.isRegionPlacementRuleSatisfiedWithBestLocation(moved, false))

	voterRule := tc.GetRuleManager().GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
	voterRule.LabelConstraints = []placement.LabelConstraint{{Key: "ID", Op: placement.In, Values: []string{"1", "2", "3"}}}
	voterRule.LocationLabels, voterRule.IsolationLevel = []string{"zone"}, "zone"
	re.NoError(tc.GetRuleManager().SetRule(voterRule))
	tc.SetStoreBusy(6, true)
	fit = tc.GetRuleManager().FitRegionWithoutCache(tc, region)
	re.True(fit.IsSatisfied())
	for range 2 {
		re.Equal(affinityPlacementRejected, c.affinityChecker.checkRegionPlacement(region, fit))
		slices.Reverse(fit.RuleFits)
	}
}

type getStoreBarrierCluster struct {
	sche.CheckerCluster
	once             sync.Once
	entered, release chan struct{}
}

func (b *getStoreBarrierCluster) GetStore(id uint64) *core.StoreInfo {
	b.once.Do(func() {
		close(b.entered)
		<-b.release
	})
	return b.CheckerCluster.GetStore(id)
}

func assertCommittedAffinityTarget(re *require.Assertions, tc *mockcluster.Cluster, groupID string, leader uint64, voters []uint64) {
	state := tc.GetAffinityManager().GetAffinityGroupState(groupID)
	re.NotNil(state)
	re.True(state.AffinitySchedulingAllowed)
	re.False(state.RegularSchedulingAllowed)
	re.Equal(leader, state.LeaderStoreID)
	re.Equal(voters, state.VoterStoreIDs)

	raw, err := tc.GetStorage().LoadAffinityGroup(groupID)
	re.NoError(err)
	var saved affinity.Group
	re.NoError(json.Unmarshal([]byte(raw), &saved))
	re.Equal(leader, saved.LeaderStoreID)
	re.Equal(voters, saved.VoterStoreIDs)
}

func TestAffinityCheckerStaleExpireRace(t *testing.T) {
	for _, tt := range []struct {
		name        string
		initial     []uint64
		pinnedStore uint64
	}{
		{name: "unreachable-target", initial: []uint64{1, 2}},
		{name: "conflicting-learner-relearn", initial: []uint64{1, 2, 5}, pinnedStore: 5},
	} {
		t.Run(tt.name, func(t *testing.T) {
			re := require.New(t)
			c, tc, _ := newLearnerConflictController(t)
			region := tc.GetRegion(1)
			if tt.pinnedStore != 0 {
				re.NoError(tc.GetRuleManager().SetRule(newLearnerRule(strconv.FormatUint(tt.pinnedStore, 10))))
				region = putLearners(tc, 1, tt.pinnedStore)
			}
			manager := tc.GetAffinityManager()
			const id = "stale-expire-race"
			re.NoError(createAffinityGroupForTest(manager, &affinity.Group{
				ID: id, LeaderStoreID: 1, VoterStoreIDs: tt.initial,
			}, keyutil.KeyRange{StartKey: region.GetStartKey(), EndKey: region.GetEndKey()}))

			barrier := &getStoreBarrierCluster{
				CheckerCluster: tc,
				entered:        make(chan struct{}),
				release:        make(chan struct{}),
			}
			c.affinityChecker.cluster = barrier
			conflicts := promtestutil.ToFloat64(affinityCheckerLearnerPeerConflictCounter)

			done := make(chan struct{})
			go func() {
				defer close(done)
				c.affinityChecker.Check(region)
			}()
			select {
			case <-barrier.entered:
			case <-time.After(3 * time.Second):
				close(barrier.release)
				t.Fatal("checker did not reach store lookup after reading group snapshot")
			}

			desired := []uint64{1, 2, 4}
			fresh, err := manager.UpdateAffinityGroupPeers(id, 2, desired)
			close(barrier.release)
			<-done

			re.NoError(err)
			re.Equal(uint64(2), fresh.LeaderStoreID)
			re.Equal(desired, fresh.VoterStoreIDs)
			assertCommittedAffinityTarget(re, tc, id, 2, desired)
			re.Equal(conflicts, promtestutil.ToFloat64(affinityCheckerLearnerPeerConflictCounter))
		})
	}
}
