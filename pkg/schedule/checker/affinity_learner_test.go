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

package checker

import (
	"maps"
	"slices"
	"strconv"
	"testing"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/utils/keyutil"
)

func newLearnerConflictController(t *testing.T) (*Controller, *mockcluster.Cluster, *operator.Controller) {
	t.Helper()
	tc := mockcluster.NewCluster(t.Context(), newAffinityTestOptions())
	tc.SetEnableUseJointConsensus(true)
	tc.SetMaxMergeRegionSize(0)
	tc.SetMaxAffinityMergeRegionSize(0)
	for id := uint64(1); id <= 5; id++ {
		tc.AddRegionStore(id, 10)
	}
	region := tc.AddLeaderRegion(1, 1, 2, 3)
	tc.PutRegion(region.Clone(withAffinityTestRange("a", "b"), core.SetApproximateSize(1)))
	stream := hbstream.NewTestHeartbeatStreams(t.Context(), tc, false)
	t.Cleanup(stream.Close)
	oc := operator.NewController(t.Context(), tc.GetBasicCluster(), tc.GetSharedConfig(), stream)
	c := NewController(t.Context(), tc, tc.GetCheckerConfig(), oc)
	c.affinityChecker.startTime = time.Now().Add(-2 * recentMergeTTL)
	return c, tc, oc
}

// newLearnerRule returns a rule that requires one learner, on one of stores if any.
func newLearnerRule(stores ...string) *placement.Rule {
	rule := &placement.Rule{GroupID: placement.DefaultGroupID, ID: "learner", Role: placement.Learner, Count: 1}
	if len(stores) > 0 {
		rule.LabelConstraints = []placement.LabelConstraint{{Key: "ID", Op: placement.In, Values: stores}}
	}
	return rule
}

func putLearners(tc *mockcluster.Cluster, regionID uint64, storeIDs ...uint64) *core.RegionInfo {
	region := tc.GetRegion(regionID).Clone(core.SetApproximateSize(1))
	for _, storeID := range storeIDs {
		region = region.Clone(core.WithAddPeer(&metapb.Peer{
			Id: 100*uint64(len(region.GetLearners())+1) + regionID, StoreId: storeID, Role: metapb.PeerRole_Learner,
		}))
	}
	tc.PutRegion(region)
	return region
}

// Apply the generated steps, including joint states, instead of supplying an
// expected final layout that could hide an invalid intermediate transition.
func applyLearnerOperator(t *testing.T, tc *mockcluster.Cluster, op *operator.Operator) *core.RegionInfo {
	t.Helper()
	re := require.New(t)
	region := tc.GetRegion(op.RegionID())
	original := region
	re.True(op.Start())
	for n := 0; n <= op.Len(); n++ {
		step := op.Check(region)
		if step == nil {
			re.True(op.IsEnd())
			tc.PutRegion(region)
			stores := original.GetStoreIDs()
			maps.Copy(stores, region.GetStoreIDs())
			for id := range stores {
				futureHeartbeat := tc.GetStore(id).GetLastHeartbeatTS().After(time.Now())
				tc.UpdateStoreStatus(id)
				if futureHeartbeat {
					tc.SetStoreLastHeartbeatInterval(id, -time.Hour)
				}
			}
			return region
		}
		re.NoError(step.CheckInProgress(tc.GetBasicCluster(), tc.GetSharedConfig(), region, false), "%s", step)
		re.NotNil(step.GetCmd(region, true), "%s", step)
		switch s := step.(type) {
		case operator.AddLearner:
			re.Nil(region.GetStorePeer(s.ToStore))
			region = region.Clone(core.WithAddPeer(&metapb.Peer{Id: s.PeerID, StoreId: s.ToStore, Role: metapb.PeerRole_Learner, IsWitness: s.IsWitness}))
		case operator.PromoteLearner:
			re.Equal(s.PeerID, region.GetStoreLearner(s.ToStore).GetId())
			region = region.Clone(core.WithRole(s.PeerID, metapb.PeerRole_Voter))
		case operator.ChangePeerV2Enter:
			var opts []core.RegionCreateOption
			for _, p := range s.PromoteLearners {
				re.Equal(p.PeerID, region.GetStoreLearner(p.ToStore).GetId())
				opts = append(opts, core.WithRole(p.PeerID, metapb.PeerRole_IncomingVoter))
			}
			for _, p := range s.DemoteVoters {
				re.Equal(p.PeerID, region.GetStoreVoter(p.ToStore).GetId())
				opts = append(opts, core.WithRole(p.PeerID, metapb.PeerRole_DemotingVoter))
			}
			region = region.Clone(opts...)
		case operator.ChangePeerV2Leave:
			var opts []core.RegionCreateOption
			for _, p := range s.PromoteLearners {
				opts = append(opts, core.WithRole(p.PeerID, metapb.PeerRole_Voter))
			}
			for _, p := range s.DemoteVoters {
				re.NotEqual(p.ToStore, region.GetLeader().GetStoreId())
				opts = append(opts, core.WithRole(p.PeerID, metapb.PeerRole_Learner))
			}
			region = region.Clone(opts...)
		case operator.TransferLeader:
			re.NotNil(region.GetStoreVoter(s.ToStore))
			re.NotEqual(metapb.PeerRole_DemotingVoter, region.GetStoreVoter(s.ToStore).GetRole())
			region = region.Clone(core.WithLeader(region.GetStorePeer(s.ToStore)))
		case operator.RemovePeer:
			re.NotNil(region.GetStorePeer(s.FromStore))
			re.NotEqual(s.FromStore, region.GetLeader().GetStoreId())
			region = region.Clone(core.WithRemoveStorePeer(s.FromStore))
		default:
			t.Fatalf("unexpected step %T: %s", step, step)
		}
		re.True(step.IsFinish(region), "%s", step)
	}
	t.Fatal("operator did not finish")
	return nil
}

func TestAffinityLearnerSwap(t *testing.T) {
	for _, tt := range []struct {
		name         string
		leader       uint64
		removeTarget bool
	}{
		{"retain leader", 1, false},
		{"promote learner to leader", 4, false},
		{"reject removing store", 1, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, cluster, _ := newLearnerConflictController(t)
			rule := newLearnerRule()
			if tt.removeTarget {
				c.ruleChecker.PauseOrResume(60)
				rule = newLearnerRule("3", "4")
			}
			require.NoError(t, cluster.GetRuleManager().SetRule(rule))
			region := putLearners(cluster, 1, 4)
			target := []uint64{1, 2, 4}
			requireAffinityTestGroup(t, cluster, "learner-swap", tt.leader, target, affinityTestRange("a", "b"))
			ops := c.CheckRegion(region)
			require.Len(t, ops, 1)
			manager := cluster.GetAffinityManager()
			if tt.removeTarget {
				cluster.SetStoreOffline(4)
				require.True(t, cluster.GetStore(4).IsRemoving())
				require.Empty(t, c.CheckRegion(region))
				require.Equal(t, target, manager.GetAffinityGroupState("learner-swap").VoterStoreIDs)
				return
			}
			moved := applyAffinityLearnerRoleSwap(t, cluster, region, ops[0])
			require.Equal(t, tt.leader, moved.GetLeader().GetStoreId())
			require.Empty(t, c.CheckRegion(moved))
			require.Equal(t, affinity.PhaseStable, manager.GetAffinityGroupState("learner-swap").Phase)
		})
	}

	t.Run("location and isolation", checkAffinityLearnerSwapIsolation)
	t.Run("rule reassignment", checkAffinityLearnerReassignment)
	t.Run("overlapping constraints", checkAffinityLearnerOverlappingConstraints)
}

func applyAffinityLearnerRoleSwap(t *testing.T, cluster *mockcluster.Cluster, region *core.RegionInfo, op *operator.Operator) *core.RegionInfo {
	t.Helper()
	require.Zero(t, op.Kind()&operator.OpRegion, "a swap adds or removes no peer")
	moved := applyLearnerOperator(t, cluster, op)
	require.Equal(t, region.GetStoreVoter(3).GetId(), moved.GetStoreLearner(3).GetId())
	require.Equal(t, region.GetStoreLearner(4).GetId(), moved.GetStoreVoter(4).GetId())
	return moved
}

func checkAffinityLearnerSwapIsolation(t *testing.T) {
	for _, tt := range []struct {
		name, isolation                                                   string
		zones, constraints                                                []string
		voters, learners                                                  []uint64
		leader, addedLearner, retainedLearner, excludedStore, reusedVoter uint64
	}{
		{name: "soft zone swap", zones: []string{"z1", "z2", "z3", "z4", "z1", "z3"},
			voters: []uint64{2, 4, 6}, learners: []uint64{4, 5}, leader: 2, addedLearner: 3, retainedLearner: 5, excludedStore: 1, reusedVoter: 3},
		{name: "hard zone swap", isolation: "zone", zones: []string{"z1", "z2", "z3", "z4", "z1", "z3"},
			voters: []uint64{2, 4, 6}, learners: []uint64{4, 5}, leader: 2, addedLearner: 3, retainedLearner: 5, excludedStore: 1, reusedVoter: 3},
		{name: "soft zone add", zones: []string{"z1", "z2", "z3", "z4", "z1", "z5"},
			voters: []uint64{2, 3, 4}, learners: []uint64{4, 5}, leader: 2, addedLearner: 6, retainedLearner: 5, excludedStore: 1},
		{name: "swap and add", isolation: "zone", zones: []string{"a", "b", "c", "e", "f", "a", "d", "a"},
			constraints: []string{"2", "4", "5", "6", "7", "8"}, voters: []uint64{1, 4, 5}, learners: []uint64{4, 5, 8},
			leader: 1, addedLearner: 7, retainedLearner: 8, excludedStore: 6, reusedVoter: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, cluster, _ := newLearnerConflictController(t)
			for i, zone := range tt.zones {
				id := uint64(i + 1)
				if id > 5 {
					cluster.AddRegionStore(id, 10)
				}
				cluster.SetStoreLabel(id, map[string]string{"ID": strconv.Itoa(i + 1), "zone": zone})
			}
			rule := newLearnerRule(tt.constraints...)
			rule.Count, rule.LocationLabels, rule.IsolationLevel = len(tt.learners), []string{"zone"}, tt.isolation
			require.NoError(t, cluster.GetRuleManager().SetRule(rule))
			region := putLearners(cluster, 1, tt.learners...)
			requireAffinityTestGroup(t, cluster, "learner-isolation", tt.leader, tt.voters, affinityTestRange("a", "b"))
			ops := c.CheckRegion(region)
			require.Len(t, ops, 1)
			moved := applyLearnerOperator(t, cluster, ops[0])
			require.Nil(t, moved.GetStorePeer(tt.excludedStore), "store shares a zone with the retained learner")
			require.NotNil(t, moved.GetStoreLearner(tt.addedLearner))
			require.Equal(t, region.GetStoreLearner(tt.retainedLearner), moved.GetStoreLearner(tt.retainedLearner))
			if tt.reusedVoter != 0 {
				require.Equal(t, region.GetStoreVoter(tt.reusedVoter).GetId(), moved.GetStoreLearner(tt.reusedVoter).GetId())
			}
			require.True(t, c.affinityChecker.isRegionPlacementRuleSatisfiedWithBestLocation(moved, false))
		})
	}
}

func checkAffinityLearnerReassignment(t *testing.T) {
	for _, tt := range []struct {
		name          string
		disjoint      bool
		before, after [3]string // Rules for stores (4, 5, 6) before and (3, 5, 6) after.
	}{
		{"zone isolation", false, [3]string{"a", "a", "b"}, [3]string{"b", "a", "a"}},
		{"disjoint rules", true, [3]string{"a", "c", "b"}, [3]string{"b", "a", "c"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, cluster, _ := newLearnerConflictController(t)
			cluster.AddRegionStore(6, 10)
			ruleA, ruleB := newLearnerRule("3", "4", "5", "6"), newLearnerRule("3", "6")
			ruleA.ID, ruleB.ID = "learner-a", "learner-b"
			rules := cluster.GetRuleManager()
			if tt.disjoint {
				ruleA.LabelConstraints = newLearnerRule("4", "5").LabelConstraints
				ruleC := newLearnerRule("5", "6")
				ruleC.ID = "learner-c"
				require.NoError(t, rules.SetRule(ruleC))
			} else {
				ruleA.Count, ruleA.LocationLabels, ruleA.IsolationLevel = 2, []string{"zone"}, "zone"
				for id, zone := range map[uint64]string{3: "z1", 4: "z2", 5: "z1", 6: "z2"} {
					cluster.SetStoreLabel(id, map[string]string{"ID": strconv.FormatUint(id, 10), "zone": zone})
				}
			}
			require.NoError(t, rules.SetRule(ruleA))
			require.NoError(t, rules.SetRule(ruleB))
			checkFit := func(region *core.RegionInfo, firstStore uint64, want [3]string) *placement.RegionFit {
				fit := rules.FitRegionWithoutCache(cluster, region)
				require.True(t, fit.IsSatisfied())
				for i, store := range []uint64{firstStore, 5, 6} {
					require.Equal(t, "learner-"+want[i], fit.GetRuleFit(region.GetStoreLearner(store).GetId()).Rule.ID)
				}
				return fit
			}
			region := putLearners(cluster, 1, 4, 5, 6)
			fit := checkFit(region, 4, tt.before)
			if tt.disjoint {
				// Without learner 5, no remaining learner can cover rule A.
				withoutMatch := region.Clone(core.WithRemoveStorePeer(5))
				roles := map[uint64]placement.PeerRoleType{1: placement.Leader, 2: placement.Voter, 4: placement.Voter, 6: placement.Learner}
				require.Empty(t, c.affinityChecker.learnerSwapStores(withoutMatch, fit, ruleA, region.GetStoreLearner(4), cluster.GetStore(4), roles))
			}

			target := []uint64{1, 2, 4}
			requireAffinityTestGroup(t, cluster, "learner-reassignment", 1, target, affinityTestRange("a", "b"))
			ops := c.CheckRegion(region)
			require.Len(t, ops, 1)
			moved := applyAffinityLearnerRoleSwap(t, cluster, region, ops[0])
			checkFit(moved, 3, tt.after)
			require.Empty(t, c.CheckRegion(moved))
			state := cluster.GetAffinityManager().GetAffinityGroupState("learner-reassignment")
			require.Equal(t, target, state.VoterStoreIDs)
			require.Equal(t, affinity.PhaseStable, state.Phase)
		})
	}
}

func checkAffinityLearnerOverlappingConstraints(t *testing.T) {
	for _, test := range []struct {
		name string
		a, b uint64
		add  bool
	}{
		{name: "swap", a: 2, b: 3},
		{name: "add", a: 8, b: 7, add: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			re := require.New(t)
			c, tc, _ := newLearnerConflictController(t)
			tc.AddRegionStore(6, 10)
			if test.add {
				// Prefer store 7 for the first learner by giving it a lower score.
				tc.AddRegionStore(7, 10)
				tc.AddRegionStore(8, 20)
			}
			tc.SetStoreLabel(6, map[string]string{"a": "yes"})
			tc.SetStoreLabel(4, map[string]string{"a": "yes", "b": "yes"})
			tc.SetStoreLabel(test.a, map[string]string{"a": "yes"})
			tc.SetStoreLabel(test.b, map[string]string{"a": "yes", "b": "yes"})
			for _, label := range []string{"a", "b"} {
				rule := newLearnerRule()
				rule.ID = "learner-" + label
				rule.LabelConstraints = []placement.LabelConstraint{{Key: label, Op: placement.In, Values: []string{"yes"}}}
				re.NoError(tc.GetRuleManager().SetRule(rule))
			}
			regionA := tc.MockRegionInfo(1, 1, []uint64{4, 6}, []uint64{test.a, test.b}, nil).Clone(withAffinityTestRange("a", "b"), core.SetApproximateSize(1))
			// The first candidate (store 3 or 7) matches both rules and is
			// the only destination for the second learner, which requires b=yes.
			regionB := tc.MockRegionInfo(2, 1, []uint64{3, 2}, []uint64{6, 4}, nil).Clone(withAffinityTestRange("b", "c"), core.SetApproximateSize(1))
			tc.PutRegion(regionA)
			tc.PutRegion(regionB)
			manager := tc.GetAffinityManager()
			const id = "learner-overlap"
			target := []uint64{1, 4, 6}
			re.NoError(createAffinityGroupForTest(manager, &affinity.Group{
				ID: id, LeaderStoreID: 1, VoterStoreIDs: target,
			}, affinityTestRange("a", "c")))

			re.Empty(c.CheckRegion(regionA))
			ops := c.CheckRegion(regionB)
			re.Len(ops, 1)
			re.Equal(target, manager.GetAffinityGroupState(id).VoterStoreIDs)
			moved := applyLearnerOperator(t, tc, ops[0])
			re.NotNil(moved.GetStoreLearner(test.a))
			re.NotNil(moved.GetStoreLearner(test.b))
			if test.add {
				re.NotZero(ops[0].Kind() & operator.OpRegion)
			} else {
				re.Zero(ops[0].Kind()&operator.OpRegion, "both conflicts can reuse existing peers")
				re.Equal(regionB.GetStoreVoter(test.a).GetId(), moved.GetStoreLearner(test.a).GetId())
				re.Equal(regionB.GetStoreVoter(test.b).GetId(), moved.GetStoreLearner(test.b).GetId())
			}
			re.Empty(c.CheckRegion(moved))
			state := manager.GetAffinityGroupState(id)
			re.Equal(target, state.VoterStoreIDs)
			re.Equal(affinity.PhaseStable, state.Phase)
		})
	}
}

func newLearnerBudgetRegion(t *testing.T, rule *placement.Rule) (*Controller, *mockcluster.Cluster, *core.RegionInfo, []uint64) {
	t.Helper()
	c, tc, _ := newLearnerConflictController(t)
	voters := []uint64{6, 7, 8, 9, 10}
	for storeID := uint64(6); storeID <= 11; storeID++ {
		tc.AddRegionStore(storeID, 10)
	}
	rules := tc.GetRuleManager()
	voterRule := rules.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
	voterRule.Count = len(voters)
	require.NoError(t, rules.SetRule(voterRule))
	rule.Count = len(voters)
	require.NoError(t, rules.SetRule(rule))
	region := tc.MockRegionInfo(1, 1, []uint64{2, 3, 4, 5}, voters, nil).
		Clone(withAffinityTestRange("a", "b"), core.SetApproximateSize(1))
	tc.PutRegion(region)
	return c, tc, region, voters
}

func TestAffinityLearnerBudget(t *testing.T) {
	for _, tt := range []struct {
		name      string
		stores    []string
		temporary bool
	}{
		// Five learners compete for three swaps and one addition, producing
		// 65 partial states and no complete layout.
		{name: "incomplete layouts", stores: []string{"1", "2", "3", "6", "7", "8", "9", "10", "11"}},
		{name: "temporary block", temporary: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const busyStore = 11
			const id = "learner-budget"
			rule := newLearnerRule(tt.stores...)
			if tt.temporary {
				rule.LocationLabels = []string{"zone"}
			}
			c, cluster, region, voters := newLearnerBudgetRegion(t, rule)
			checker, manager := c.affinityChecker, cluster.GetAffinityManager()
			group := &affinity.GroupState{}
			group.LeaderStoreID, group.VoterStoreIDs = voters[0], voters
			if tt.temporary {
				// All swap layouts put the learners in one zone. The only
				// addition that improves isolation is temporarily blocked.
				for store := uint64(1); store <= 11; store++ {
					zone := "old"
					if store > 5 {
						zone = strconv.FormatUint(store, 10)
					}
					cluster.SetStoreLabel(store, map[string]string{"zone": zone})
				}
				cluster.SetStoreBusy(busyStore, true)
				requireAffinityTestGroup(t, cluster, id, voters[0], voters, affinityTestRange("a", "b"))
				group = manager.GetAffinityGroupState(id)
			}
			rules := cluster.GetRuleManager()
			fit := rules.FitRegionWithoutCache(cluster, region)
			require.True(t, fit.IsSatisfied())
			if tt.temporary {
				require.Equal(t, affinityPlacementReady, checker.checkRegionPlacement(region, fit))
			}
			remaining, complete := 64, 0
			target, temporary := checker.placeLearners(region, fit, affinityRoles(region, group),
				map[*placement.Rule][]*core.StoreInfo{}, region.GetLearners(), &remaining,
				func(roles map[uint64]placement.PeerRoleType) affinityPlacementStatus {
					complete++
					if !tt.temporary {
						return affinityPlacementReady
					}
					layout := regionWithRoles(region, group.LeaderStoreID, roles)
					return checker.checkRegionPlacement(layout, rules.FitRegionWithoutCache(cluster, layout))
				})
			require.Zero(t, remaining, "partial states count toward the search budget")
			require.Nil(t, target)
			require.Equal(t, tt.temporary, temporary)
			if !tt.temporary {
				require.Zero(t, complete)
				return
			}

			require.Empty(t, c.CheckRegion(region))
			state := manager.GetAffinityGroupState(id)
			require.True(t, state.AffinitySchedulingAllowed)
			require.Equal(t, voters, state.VoterStoreIDs)
			cluster.SetStoreBusy(busyStore, false)
			ops := c.CheckRegion(region)
			require.Len(t, ops, 1)
			moved := applyLearnerOperator(t, cluster, ops[0])
			require.NotNil(t, moved.GetStoreLearner(busyStore))
			require.True(t, checker.isRegionPlacementRuleSatisfiedWithBestLocation(moved, false))
		})
	}
}

func TestAffinityCheckerLearnerBlockedOrRejected(t *testing.T) {
	for _, kind := range []string{"busy", "store limit", "busy before permanent rejection"} {
		t.Run(kind, func(t *testing.T) {
			re := require.New(t)
			c, tc, _ := newLearnerConflictController(t)
			tc.AddRegionStore(6, 10)
			tc.AddRegionStore(7, 10)
			re.NoError(tc.GetRuleManager().SetRule(newLearnerRule("4", "6")))
			rule := newLearnerRule("5", "7")
			permanent := kind == "busy before permanent rejection"
			if permanent {
				rule = newLearnerRule("5")
			}
			rule.ID = "learner-second"
			re.NoError(tc.GetRuleManager().SetRule(rule))
			region := putLearners(tc, 1, 4, 5)
			re.Equal(uint64(4), region.GetLearners()[0].GetStoreId())
			manager := tc.GetAffinityManager()
			const id = "learner-blocked"
			target := []uint64{1, 4, 5}
			re.NoError(createAffinityGroupForTest(manager, &affinity.Group{
				ID: id, LeaderStoreID: 1, VoterStoreIDs: target,
			}, affinityTestRange("a", "b")))

			if kind == "store limit" {
				tc.SetStoreLimit(6, storelimit.AddPeer, 0.00006)
				tc.ResetStoreLimit(6, storelimit.AddPeer, 0.000001)
				re.True(tc.GetStore(6).GetStoreLimit().Take(storelimit.RegionInfluence[storelimit.AddPeer], storelimit.AddPeer, constant.Medium))
			} else {
				tc.SetStoreBusy(6, true)
			}
			re.Empty(c.CheckRegion(region))
			if permanent {
				re.Equal([]uint64{1, 2, 3}, manager.GetAffinityGroupState(id).VoterStoreIDs)
				return
			}
			re.Equal(target, manager.GetAffinityGroupState(id).VoterStoreIDs)
			tc.SetStoreBusy(6, false)
			tc.ResetStoreLimit(6, storelimit.AddPeer, 60)
			ops := c.CheckRegion(region)
			re.Len(ops, 1)
			moved := applyLearnerOperator(t, tc, ops[0])
			re.NotNil(moved.GetStoreLearner(6))
			re.NotNil(moved.GetStoreLearner(7))
			re.Empty(c.CheckRegion(moved))
			re.Equal(affinity.PhaseStable, manager.GetAffinityGroupState(id).Phase)
		})
	}
}

func TestAffinityCheckerLearnerSwapKeepsTiFlash(t *testing.T) {
	re := require.New(t)
	c, tc, _ := newLearnerConflictController(t)
	tc.SetStoreLabel(4, map[string]string{core.EngineKey: core.EngineTiKV})
	tc.SetStoreLabel(5, map[string]string{"engine": "tiflash"})
	voter := tc.GetRuleManager().GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
	rowStore := placement.LabelConstraint{Key: "engine", Op: placement.NotIn, Values: []string{"tiflash"}}
	voter.LabelConstraints = []placement.LabelConstraint{rowStore}
	rowLearner := newLearnerRule()
	rowLearner.LabelConstraints = []placement.LabelConstraint{rowStore}
	tiflash := newLearnerRule()
	tiflash.GroupID = "tiflash"
	tiflash.LabelConstraints = []placement.LabelConstraint{{Key: "engine", Op: placement.In, Values: []string{"tiflash"}}}
	for _, rule := range []*placement.Rule{voter, rowLearner, tiflash} {
		re.NoError(tc.GetRuleManager().SetRule(rule))
	}
	region := putLearners(tc, 1, 4, 5)
	re.NoError(createAffinityGroupForTest(tc.GetAffinityManager(), &affinity.Group{
		ID: "keep-tiflash", LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 4},
	}, affinityTestRange("a", "b")))

	ops := c.CheckRegion(region)
	re.Len(ops, 1)
	re.Zero(ops[0].Kind()&operator.OpRegion, "explicit and implicit TiKV engines can swap")
	moved := applyLearnerOperator(t, tc, ops[0])
	re.Equal(region.GetStoreVoter(3).GetId(), moved.GetStoreLearner(3).GetId())
	re.Equal(region.GetStoreLearner(5), moved.GetStoreLearner(5))
	re.Empty(c.CheckRegion(moved))
}

func TestAffinityCheckerUnpinnedWitness(t *testing.T) {
	for _, tt := range []struct {
		name    string
		leader  uint64
		voter   uint64
		witness uint64
		learner bool
	}{
		{"removed-witness", 1, 2, 4, false},
		{"witness-on-target-leader", 2, 3, 2, false},
		{"conflicting-learner", 1, 2, 4, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			re := require.New(t)
			c, tc, _ := newLearnerConflictController(t)
			tc.SetEnableWitness(true)
			rule := tc.GetRuleManager().GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
			rule.Count = 2
			re.NoError(tc.GetRuleManager().SetRule(rule))
			re.NoError(tc.GetRuleManager().SetRule(&placement.Rule{
				GroupID: placement.DefaultGroupID, ID: "witness", Role: placement.Voter, Count: 1, IsWitness: true,
			}))
			r1Range, r2Range := affinityTestRange("a", "b"), affinityTestRange("b", "c")
			tc.AddLeaderRegionWithRange(1, string(r1Range.StartKey), string(r1Range.EndKey), tt.leader, 3-tt.leader, 3)
			r1 := tc.GetRegion(1)
			r1 = r1.Clone(core.WithWitness(r1.GetStorePeer(3).GetId()))
			tc.PutRegion(r1)
			tc.AddLeaderRegionWithRange(2, string(r2Range.StartKey), string(r2Range.EndKey), 1, tt.voter, tt.witness)
			r2 := tc.GetRegion(2)
			r2 = r2.Clone(core.WithWitness(r2.GetStorePeer(tt.witness).GetId()))
			tc.PutRegion(r2)
			if tt.learner {
				re.NoError(tc.GetRuleManager().SetRule(newLearnerRule("3", "5")))
				r1 = putLearners(tc, 1, 5)
				r2 = putLearners(tc, 2, 3)
			}
			checker := c.affinityChecker
			manager := tc.GetAffinityManager()
			const id = "unpinned-witness"
			re.NoError(createAffinityGroupForTest(manager, &affinity.Group{
				ID: id, LeaderStoreID: tt.leader, VoterStoreIDs: []uint64{1, 2, 3},
			}, affinityTestRange("a", "c")))
			failed := promtestutil.ToFloat64(affinityCheckerCreateOpFailedCounter)
			for range 5 {
				for _, region := range []*core.RegionInfo{r2, r1} {
					re.True(checker.isRegionPlacementRuleSatisfiedWithBestLocation(region, true))
					re.Empty(checker.Check(region))
					state := manager.GetAffinityGroupState(id)
					re.True(state.AffinitySchedulingAllowed)
					re.Equal(tt.leader, state.LeaderStoreID)
					re.Equal([]uint64{1, 2, 3}, state.VoterStoreIDs)
				}
			}
			re.Equal(failed, promtestutil.ToFloat64(affinityCheckerCreateOpFailedCounter))

			// A changed voter count still invalidates the old target.
			rule.Count = 3
			re.NoError(tc.GetRuleManager().SetRule(rule))
			r2 = r2.Clone(core.WithAddPeer(&metapb.Peer{Id: 200, StoreId: 5}))
			tc.PutRegion(r2)
			re.True(checker.isRegionPlacementRuleSatisfiedWithBestLocation(r2, true))
			re.Empty(checker.Check(r2))
			state := manager.GetAffinityGroupState(id)
			re.True(state.AffinitySchedulingAllowed)
			re.Equal(uint64(1), state.LeaderStoreID)
			storeIDsEq(re, slices.Clone(state.VoterStoreIDs), r2.GetVoters())
		})
	}
}

func TestAffinityCheckerWitnessRuleChange(t *testing.T) {
	re := require.New(t)
	c, tc, _ := newLearnerConflictController(t)
	tc.SetEnableWitness(true)
	rule := tc.GetRuleManager().GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
	rule.Count = 2
	re.NoError(tc.GetRuleManager().SetRule(rule))
	re.NoError(tc.GetRuleManager().SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID, ID: "witness", Role: placement.Voter, Count: 1, IsWitness: true,
	}))
	region := tc.GetRegion(1)
	region = region.Clone(core.WithWitness(region.GetStorePeer(3).GetId()))
	tc.PutRegion(region)
	manager := tc.GetAffinityManager()
	const id = "witness-rule-change"
	re.NoError(createAffinityGroupForTest(manager, &affinity.Group{
		ID: id, LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 3},
	}, keyutil.KeyRange{StartKey: region.GetStartKey(), EndKey: region.GetEndKey()}))
	re.Empty(c.affinityChecker.Check(region))
	rule.LabelConstraints = []placement.LabelConstraint{{Key: "ID", Op: placement.In, Values: []string{"1", "4"}}}
	re.NoError(tc.GetRuleManager().SetRule(rule))
	region = region.Clone(core.WithRemoveStorePeer(2), core.WithAddPeer(&metapb.Peer{Id: 200, StoreId: 4}))
	tc.PutRegion(region)
	re.True(c.affinityChecker.isRegionPlacementRuleSatisfiedWithBestLocation(region, true))
	re.Empty(c.affinityChecker.Check(region))
	state := manager.GetAffinityGroupState(id)
	re.True(state.AffinitySchedulingAllowed)
	re.Equal(uint64(1), state.LeaderStoreID)
	re.Equal([]uint64{1, 3, 4}, state.VoterStoreIDs)
}

func TestAffinityCheckerWitnessProbeBudget(t *testing.T) {
	for _, tt := range []struct {
		name          string
		voters        int
		wantPreserved bool
	}{
		{"viable-on-probe-17", 18, true},
		{"invalid-after-16-probes", 17, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			re := require.New(t)
			c, tc, _ := newLearnerConflictController(t)
			tc.SetEnableWitness(true)
			for id := uint64(6); id <= 19; id++ {
				tc.AddRegionStore(id, 10)
			}
			rules := tc.GetRuleManager()
			voter := rules.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
			voter.Count = tt.voters - 1
			re.NoError(rules.SetRule(voter))
			// Store 19 hosts the source witness. Store 18 is the only target
			// candidate that can host a witness and is visited on probe 17.
			re.NoError(rules.SetRule(&placement.Rule{
				GroupID: placement.DefaultGroupID, ID: "witness", Role: placement.Voter, Count: 1, IsWitness: true,
				LabelConstraints: []placement.LabelConstraint{{Key: "ID", Op: placement.In, Values: []string{"18", "19"}}},
			}))
			voters := make([]uint64, tt.voters)
			for i := range voters {
				voters[i] = uint64(i + 1)
			}
			followers := append(slices.Clone(voters[1:len(voters)-1]), 19)
			region := tc.AddLeaderRegionWithWitness(1, 1, followers, 19)
			fit := rules.FitRegionWithoutCache(tc, region)
			re.True(fit.IsSatisfied())
			group := &affinity.GroupState{}
			group.LeaderStoreID = 1
			group.VoterStoreIDs = voters
			target := cloneRegionWithReplacePeerStores(region, group.LeaderStoreID, group.VoterStoreIDs...)
			checker := c.affinityChecker
			if tt.wantPreserved {
				viable := target.Clone(core.WithWitness(target.GetStoreVoter(18).GetId()))
				re.True(checker.isRegionPlacementRuleSatisfiedWithBestLocation(viable, false))
			}
			re.Equal(tt.wantPreserved, checker.witnessTargetMayBeValid(region, group, fit, target))
		})
	}
}
