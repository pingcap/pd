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

package affinity

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/codec"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
	serverconfig "github.com/tikv/pd/server/config"
)

func (m *Manager) applyStoreConditions(unavailableStores map[uint64]storeCondition) bool {
	m.RLock()
	generation := m.storeConditionsGeneration
	m.RUnlock()
	return m.applyStoreScan(unavailableStores, generation)
}

func TestCollectUnavailableStores(t *testing.T) {
	test := newTargetTest(t)
	conf := test.conf.(*serverconfig.PersistOptions)
	conf.SetLabelProperty("reject-leader", "reject", "leader")
	disconnected := core.SetLastHeartbeatTS(time.Now().Add(-2 * time.Minute))
	busy := core.SetNewStoreStats(&pdpb.StoreStats{IsBusy: true})
	for _, tc := range []struct {
		name    string
		want    storeCondition
		options []core.StoreCreateOption
	}{
		{"healthy", storeAvailable, nil},
		{"paused", storeLeaderEvicted, []core.StoreCreateOption{core.PauseLeaderTransfer(constant.In)}},
		{"label", storeLeaderEvicted, []core.StoreCreateOption{core.SetStoreLabels([]*metapb.StoreLabel{{Key: "reject", Value: "leader"}})}},
		{"slow", storeLeaderEvicted, []core.StoreCreateOption{core.SlowStoreEvicted()}},
		{"stopping", storeLeaderEvicted, []core.StoreCreateOption{core.StoppingStoreEvicted()}},
		{"slow trend", storeLeaderEvicted, []core.StoreCreateOption{core.SlowTrendEvicted()}},
		{"busy", storeBusy, []core.StoreCreateOption{busy}},
		{"disconnected", storeDisconnected, []core.StoreCreateOption{disconnected}},
		{"preparing", storeAvailable, []core.StoreCreateOption{core.SetNodeState(metapb.NodeState_Preparing)}},
		{"down", storeDown, []core.StoreCreateOption{core.SetLastHeartbeatTS(time.Now().Add(-2 * time.Hour))}},
		{"removing", storeRemoving, []core.StoreCreateOption{core.SetStoreState(metapb.StoreState_Offline, false)}},
		{"removed", storeRemoved, []core.StoreCreateOption{core.SetStoreState(metapb.StoreState_Tombstone)}},
		{"busy and evicted", storeBusy, []core.StoreCreateOption{core.StoppingStoreEvicted(), busy}},
		{"disconnected and busy", storeDisconnected, []core.StoreCreateOption{core.StoppingStoreEvicted(), busy, disconnected}},
		{"low space and disconnected", storeLowSpace, []core.StoreCreateOption{core.StoppingStoreEvicted(), disconnected,
			core.SetNewStoreStats(&pdpb.StoreStats{Capacity: 100, Available: 1, IsBusy: true})}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stores := test.storeSetInformer.(*core.StoresInfo)
			store := core.NewStoreInfo(&metapb.Store{Id: 1, NodeState: metapb.NodeState_Serving}, core.SetLastHeartbeatTS(time.Now()))
			stores.PutStore(store.Clone(tc.options...))
			want := map[uint64]storeCondition{}
			if tc.want != storeAvailable {
				want[1] = tc.want
			}
			require.Equal(t, want, test.collectUnavailableStores())
		})
	}
}
func TestObserveAvailableRegion(t *testing.T) {
	for _, mcs := range []bool{false, true} {
		t.Run(fmt.Sprintf("mcs=%t", mcs), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pd := newTargetTest(t, "g")
				test := pd
				if mcs {
					test = newTargetTestWithStorage(t, t.Context(), pd.store)
					test.useWriter(pd.UpdateAffinityGroupTargets)
				}
				stores := test.storeSetInformer.(*core.StoresInfo)
				stores.PutStore(stores.GetStore(1).Clone(core.SetNodeState(metapb.NodeState_Preparing)))
				test.checkGroupsAvailability()
				for _, step := range []struct {
					policy     BalancePolicy
					before     string
					voters     []uint64
					wantLeader uint64
					wantVoters []uint64
					allowed    bool
				}{
					{BalancePolicyFixed, "", []uint64{1, 2}, 1, []uint64{1, 2}, true},
					{"", "", []uint64{2, 1}, 1, []uint64{1, 2}, true},
					{"", "degrade", []uint64{2, 1}, 1, []uint64{1, 2}, false},
					{"", "", []uint64{1, 2}, 1, []uint64{1, 2}, true},
					{BalancePolicyAuto, "degrade", []uint64{3, 4}, 1, []uint64{1, 2}, false},
					{"", "", []uint64{2, 1}, 2, []uint64{1, 2}, true},
					{BalancePolicyFixed, "expire", []uint64{1, 3}, 1, []uint64{1, 3}, true},
					{BalancePolicyAuto, "degrade then pin", []uint64{3, 1}, 1, []uint64{1, 3}, false},
				} {
					setPolicy := func(policy BalancePolicy) {
						_, err := pd.UpdateAffinityGroupPolicy("g", policy)
						pd.NoError(err)
						if mcs {
							test.SyncGroupFromEtcd(pd.stored("g"))
						}
					}
					if step.policy != "" {
						setPolicy(step.policy)
					}
					switch step.before {
					case "degrade", "degrade then pin":
						test.DegradeAffinityGroup("g")
						test.False(test.GetAffinityGroupState("g").RegularSchedulingAllowed)
					case "expire":
						test.ExpireAffinityGroup("g")
						test.True(test.GetAffinityGroupState("g").RegularSchedulingAllowed)
					}
					observed := test.GetAffinityGroupState("g")
					if step.before == "degrade then pin" {
						test.Equal(BalancePolicyAuto, observed.BalancePolicy)
						test.Equal(step.wantLeader, observed.LeaderStoreID)
						test.Equal(step.wantVoters, observed.VoterStoreIDs)
						setPolicy(BalancePolicyFixed)
						pinned := test.GetAffinityGroupState("g")
						test.Equal(BalancePolicyFixed, pinned.BalancePolicy)
						test.Equal(observed.affinityVer, pinned.affinityVer)
					}
					calls := len(test.observedWrites())
					test.ObserveAvailableRegion(targetRegion(step.voters...), observed)
					synctest.Wait()
					if !step.allowed {
						test.Len(test.observedWrites(), calls)
					}
					if mcs {
						test.SyncGroupFromEtcd(pd.stored("g"))
					}
					state := test.GetAffinityGroupState("g")
					test.Equal(step.allowed, state.AffinitySchedulingAllowed)
					test.Equal(step.wantLeader, state.LeaderStoreID)
					test.Equal(step.wantVoters, state.VoterStoreIDs)
					test.Equal(state.Group, *pd.stored("g"))
					synctest.Sleep(time.Second)
				}
			})
		})
	}
	t.Run("recreated in the same second", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			test := newTargetTest(t)
			ranges := createGroupForTest(test.Assertions, test.Manager, "g", 1)
			before, err := test.UpdateAffinityGroupPeers("g", 1, []uint64{1, 2, 4})
			test.NoError(err)
			expired, ok := test.ExpireAffinityGroupIf(before, false)
			test.True(ok)
			test.NoError(test.DeleteAffinityGroups([]string{"g"}, true))
			createGroupForTest(test.Assertions, test.Manager, "g", 1)
			after, err := test.UpdateAffinityGroupPeers("g", 2, []uint64{1, 2, 3})
			test.NoError(err)
			// Expiring both instances allows the observation to change the leader if its snapshot is current.
			current, ok := test.ExpireAffinityGroupIf(after, false)
			test.True(ok)
			test.Equal(expired.CreateTimestamp, current.CreateTimestamp)
			test.Equal(expired.affinityVer, current.affinityVer)
			test.Equal(expired.modRevision, current.modRevision)
			test.NotSame(expired.groupInfoPtr, current.groupInfoPtr)
			region := generateRegionForTest(1, []uint64{1, 2, 3}, ranges[0])
			test.ObserveAvailableRegion(region, expired)
			test.Equal(current, test.GetAffinityGroupState("g"))
			test.Equal(current.Group, *test.stored("g"))

			test.ObserveAvailableRegion(region, current)
			want := current.Group
			want.LeaderStoreID = 1
			state := test.GetAffinityGroupState("g")
			test.Equal(want, state.Group)
			test.True(state.AffinitySchedulingAllowed)
			test.Equal(want, *test.stored("g"))
		})
	})
}

func TestRangeConflictPreservesTarget(t *testing.T) {
	test := newTargetTest(t, "b")
	test.NoError(test.CreateAffinityGroups([]GroupKeyRanges{{GroupID: "a", KeyRanges: testKeyRanges("a", "d")}}))
	before, err := test.UpdateAffinityGroupPeers("a", 1, []uint64{1, 2, 3})
	test.NoError(err)
	ranges := testKeyRanges("b", "c")
	rule := MakeLabelRule(GroupKeyRanges{GroupID: "b", KeyRanges: ranges})
	test.NoError(test.regionLabeler.SetLabelRule(rule))
	test.SyncKeyRangesBatch([]LabelRuleChange{NewLabelRuleChange(rule.ID, rule)})
	test.ReconcileRangeConflicts()
	conflicted := test.GetAffinityGroupState("a")
	check := func(want Group, allowed bool) {
		t.Helper()
		state := test.GetAffinityGroupState("a")
		test.Equal(want, state.Group)
		test.Equal(want, *test.stored("a"))
		test.Equal(allowed, state.AffinitySchedulingAllowed)
		test.Equal(!allowed, state.RegularSchedulingAllowed)
	}
	voters := []uint64{2, 3, 4}
	test.ObserveAvailableRegion(generateRegionForTest(1, voters, ranges[0]), conflicted)
	check(before.Group, false)
	_, err = test.updateAffinityGroupPeersWithState("a", before, 2, voters)
	test.NoError(err)
	check(before.Group, false)
	_, err = test.updateAffinityGroupPeersWithState("a", conflicted, 2, before.VoterStoreIDs)
	test.NoError(err)
	check(before.Group, false)
	want := before.Group
	want.LeaderStoreID = 2
	want.VoterStoreIDs = []uint64{2, 3, 4}
	after, err := test.UpdateAffinityGroupPeers("a", 2, voters)
	test.NoError(err)
	test.Equal(want, after.Group)
	check(want, false)
	test.NoError(test.regionLabeler.DeleteLabelRule(rule.ID))
	test.SyncKeyRangesBatch([]LabelRuleChange{{ID: rule.ID}})
	test.ReconcileRangeConflicts()
	check(want, true)
}
func TestStoreHealthCheck(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  core.StoreCreateOption
		expires bool
	}{
		{"disconnected", core.SetLastHeartbeatTS(time.Now().Add(-2 * time.Minute)), false},
		{"down", core.SetLastHeartbeatTS(time.Now().Add(-2 * time.Hour)), true},
		{"removing", core.SetNodeState(metapb.NodeState_Removing), true},
		{"tombstone", core.SetStoreState(metapb.StoreState_Tombstone), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newTargetTest(t, "healthy", "affected")
			stores := test.storeSetInformer.(*core.StoresInfo)
			follower := stores.GetStore(3).Clone(core.StoppingStoreEvicted())
			stores.PutStore(follower)
			for _, id := range []string{"healthy", "affected"} {
				voters := []uint64{1, 2}
				if id == "affected" {
					voters = []uint64{1, 3}
				}
				_, err := test.UpdateAffinityGroupPeers(id, 1, voters)
				test.NoError(err)
				state := test.GetAffinityGroupState(id)
				test.Equal(uint64(1), state.LeaderStoreID)
				test.Equal(voters, state.VoterStoreIDs)
				test.Equal(state.Group, *test.stored(id))
				test.True(state.AffinitySchedulingAllowed)
			}
			stores.PutStore(follower.Clone(tc.change))
			test.checkGroupsAvailability()
			test.True(test.GetAffinityGroupState("healthy").AffinitySchedulingAllowed)
			state := test.GetAffinityGroupState("affected")
			test.False(state.AffinitySchedulingAllowed)
			test.Equal(tc.expires, state.RegularSchedulingAllowed)
			stores.PutStore(follower)
			test.checkGroupsAvailability()
			test.Equal(!tc.expires, test.GetAffinityGroupState("affected").AffinitySchedulingAllowed)
		})
	}

	t.Run("empty generation", testStoreScanWithoutGroups)
	t.Run("unchanged tombstone", testUnchangedTombstone)
}
func testUnchangedTombstone(t *testing.T) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		test := newTargetTest(t, "seed")
		stores := test.storeSetInformer.(*core.StoresInfo)
		stores.PutStore(stores.GetStore(2).Clone(core.SetStoreState(metapb.StoreState_Tombstone)))
		test.checkGroupsAvailability()
		sync := func(leader uint64, voters ...uint64) *GroupState {
			test.SyncGroupFromEtcd(&Group{ID: "g", LeaderStoreID: leader, VoterStoreIDs: voters})
			return test.GetAffinityGroupState("g")
		}
		test.True(sync(1, 1, 3).AffinitySchedulingAllowed)
		test.False(test.applyStoreConditions(test.collectUnavailableStores()))
		test.True(sync(3, 1, 3).AffinitySchedulingAllowed)

		for _, id := range []uint64{1, 3, 4} {
			stores.PutStore(stores.GetStore(id).Clone(core.SetLastHeartbeatTS(time.Now().Add(2 * time.Hour))))
		}
		healthy := stores.GetStore(4)
		stores.PutStore(healthy.Clone(core.SetNewStoreStats(&pdpb.StoreStats{IsBusy: true})))
		test.checkGroupsAvailability()
		test.Equal(storeBusy, test.unavailableStores[4])
		initial := sync(4, 1, 4)
		test.False(initial.AffinitySchedulingAllowed)
		test.False(initial.RegularSchedulingAllowed)
		window := time.Duration(defaultDegradedExpirationSeconds) * time.Second
		time.Sleep(window / 2)
		// A fresh degraded target gets a full window even if the scan has not changed.
		replacement := sync(4, 3, 4)
		test.Equal([]uint64{3, 4}, replacement.VoterStoreIDs)
		test.False(replacement.RegularSchedulingAllowed)
		time.Sleep(window)
		synctest.Wait()
		test.Equal(map[uint64]storeCondition{2: storeRemoved, 4: storeBusy}, test.unavailableStores)
		atDeadline := test.GetAffinityGroupState("g")
		test.False(atDeadline.AffinitySchedulingAllowed)
		test.False(atDeadline.RegularSchedulingAllowed)
		stores.PutStore(healthy.Clone(core.SetLastHeartbeatTS(time.Now().Add(-2 * time.Hour))))
		test.checkGroupsAvailability()
		test.Equal(storeDown, test.unavailableStores[4])
		test.True(test.GetAffinityGroupState("g").RegularSchedulingAllowed)
		stores.PutStore(healthy)
		test.checkGroupsAvailability()
		test.NotContains(test.unavailableStores, uint64(4))
		test.True(test.GetAffinityGroupState("g").RegularSchedulingAllowed)

		test.True(sync(1, 1, 3).AffinitySchedulingAllowed)
		test.True(sync(1, 1, 2).RegularSchedulingAllowed)
		test.False(test.applyStoreConditions(test.collectUnavailableStores()))
	})
}
func testStoreScanWithoutGroups(t *testing.T) {
	t.Helper()
	test := newTargetTest(t, "old")
	stores := test.storeSetInformer.(*core.StoresInfo)
	healthy := stores.GetStore(1)
	stores.PutStore(healthy.Clone(core.PauseLeaderTransfer(constant.In)))
	test.checkGroupsAvailability()
	test.Equal(1.0, promtestutil.ToFloat64(groupCount))
	_, err := test.UpdateAffinityGroupPeers("old", 1, []uint64{1})
	test.ErrorContains(err, "store 1 is leader-evicted")
	generation := test.storeConditionsGeneration
	previous := test.collectUnavailableStores()
	test.NoError(test.DeleteAffinityGroups([]string{"old"}, false))
	stores.PutStore(healthy)
	test.checkGroupsAvailability()
	test.Zero(promtestutil.ToFloat64(groupCount))

	test.NoError(test.CreateAffinityGroups([]GroupKeyRanges{{GroupID: "new"}}))
	_, err = test.UpdateAffinityGroupPeers("new", 1, []uint64{1})
	test.NoError(err)
	test.False(test.applyStoreScan(previous, generation))
	test.True(test.GetAffinityGroupState("new").AffinitySchedulingAllowed)

	test.NoError(test.DeleteAffinityGroups([]string{"new"}, false))
	stores.PutStore(healthy.Clone(core.SetLastHeartbeatTS(time.Now().Add(-2 * time.Hour))))
	test.checkGroupsAvailability()
	test.SyncGroupFromEtcd(&Group{ID: "synced", LeaderStoreID: 1, VoterStoreIDs: []uint64{1}})
	state := test.GetAffinityGroupState("synced")
	test.False(state.AffinitySchedulingAllowed)
	test.False(state.RegularSchedulingAllowed)
	test.checkGroupsAvailability()
	test.True(test.GetAffinityGroupState("synced").RegularSchedulingAllowed)
}

// TestDegradedGroupShouldExpire verifies a degraded group should move to expired even when
// the set of unavailable stores does not change.
func TestDegradedGroupShouldExpire(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newTargetTest(t, "g")
		_, err := test.UpdateAffinityGroupPeers("g", 1, []uint64{1, 2})
		test.NoError(err)
		stores := test.storeSetInformer.(*core.StoresInfo)
		for _, store := range stores.GetStores() {
			stores.PutStore(store.Clone(core.SetLastHeartbeatTS(time.Now().Add(2 * time.Hour))))
		}
		stores.PutStore(stores.GetStore(2).Clone(core.PauseLeaderTransfer(constant.In)))
		stores.PutStore(stores.GetStore(1).Clone(core.PauseLeaderTransfer(constant.In)))
		test.checkGroupsAvailability()
		wantUnavailable := map[uint64]storeCondition{1: storeLeaderEvicted, 2: storeLeaderEvicted}
		test.Equal(wantUnavailable, test.unavailableStores)
		degraded := test.GetAffinityGroupState("g")
		test.False(degraded.AffinitySchedulingAllowed)
		test.False(degraded.RegularSchedulingAllowed)
		time.Sleep(time.Duration(defaultDegradedExpirationSeconds) * time.Second)
		test.False(test.GetAffinityGroupState("g").RegularSchedulingAllowed)
		time.Sleep(time.Second)
		synctest.Wait()
		test.Equal(wantUnavailable, test.unavailableStores)
		test.True(test.GetAffinityGroupState("g").RegularSchedulingAllowed)
	})
}

// TestGroupAvailabilityPriority verifies availability picks the strongest condition
// and respects leader-only constraints.
func TestGroupAvailabilityPriority(t *testing.T) {
	for _, tc := range []struct {
		condition    storeCondition
		availability groupAvailability
		leaderOnly   bool
	}{
		{storeLeaderEvicted, groupDegraded, true},
		{storeBusy, groupDegraded, true},
		{storeDisconnected, groupDegraded, false},
		{storeLowSpace, groupDegraded, false},
		{storeDown, groupExpired, false},
		{storeRemoving, groupExpired, false},
		{storeRemoved, groupExpired, false},
	} {
		t.Run(tc.condition.String(), func(t *testing.T) {
			require.Equal(t, tc.availability, calcGroupAvailability(map[uint64]storeCondition{1: tc.condition}, 1, []uint64{1, 2}))
			want := tc.availability
			if tc.leaderOnly {
				want = groupAvailable
			}
			require.Equal(t, want, calcGroupAvailability(map[uint64]storeCondition{2: tc.condition}, 1, []uint64{1, 2}))
		})
	}
	require.Equal(t, groupExpired, calcGroupAvailability(map[uint64]storeCondition{1: storeDisconnected, 2: storeRemoved}, 1, []uint64{1, 2}))
}
func TestPolicyInheritanceScope(t *testing.T) {
	t.Run("persisted policies", testPolicyInheritancePersistence)
	test := newTargetTest(t, "custom-source", "_tidb_ks1_t_1", "_tidb_ks2_t_1")
	sources := []string{"custom-source", "_tidb_ks1_t_1", "_tidb_ks2_t_1"}
	if !kerneltype.IsNextGen() {
		sources = append(sources, "_tidb_t_1")
		test.NoError(test.CreateAffinityGroups([]GroupKeyRanges{{GroupID: "_tidb_t_1"}}))
	}
	_, err := test.UpdateAffinityGroupPolicies(sources, BalancePolicyFixed)
	test.NoError(err)
	// Even ranges proving membership cannot authorize a custom ID.
	lower := codec.EncodeKeyspaceBoundary(codec.TxnKeyspaceModePrefix, 1)
	upper := codec.EncodeKeyspaceBoundary(codec.TxnKeyspaceModePrefix, 2)
	keyspace2Upper := codec.EncodeKeyspaceBoundary(codec.TxnKeyspaceModePrefix, 3)
	for _, pair := range [][2]string{
		{"custom-target", "custom-source"},
		{"custom-target", "_tidb_ks1_t_1"},
		{"custom-target", "_tidb_ks2_t_1"},
		{"custom-target", "_tidb_t_1"},
		{"_tidb_ks1_t_2", "custom-source"},
		{"_tidb_ks2_t_2", "_tidb_ks1_t_1"},
		{"_tidb_ks1_t_2", "_tidb_ks1_t_1"},
	} {
		t.Run(pair[1]+"-to-"+pair[0], func(t *testing.T) {
			re := require.New(t)
			ranges := []keyutil.KeyRange{{StartKey: lower[:], EndKey: upper[:]}}
			crossKeyspace := pair[0] == "_tidb_ks2_t_2"
			if crossKeyspace {
				ranges[0] = keyutil.KeyRange{StartKey: upper[:], EndKey: keyspace2Upper[:]}
			}
			_, err := test.CreateAffinityGroupsWithContext(t.Context(), []GroupKeyRanges{{GroupID: pair[0], InheritPolicyFrom: pair[1], KeyRanges: ranges}}, true)
			if kerneltype.IsNextGen() && (pair[0] != "_tidb_ks1_t_2" || pair[1] != "_tidb_ks1_t_1") {
				re.ErrorIs(err, errs.ErrAffinityGroupContent)
				if crossKeyspace {
					re.ErrorContains(err, "policy inheritance requires scoped TiDB groups in the same keyspace")
				}
				re.False(test.IsGroupExist(pair[0]))
				val, loadErr := test.store.LoadAffinityGroup(pair[0])
				re.NoError(loadErr)
				re.Empty(val)
			} else {
				re.NoError(err)
				re.Equal(BalancePolicyFixed, test.GetAffinityGroupState(pair[0]).BalancePolicy)
				re.Equal(BalancePolicyFixed, test.stored(pair[0]).BalancePolicy)
				re.NoError(test.DeleteAffinityGroups([]string{pair[0]}, true))
			}
		})
	}
}

func TestPolicyInheritanceRejectsSameRequestSource(t *testing.T) {
	const original = "_tidb_ks1_t_999"
	test := newTargetTest(t, original)
	_, err := test.UpdateAffinityGroupPolicy(original, BalancePolicyFixed)
	test.NoError(err)
	_, base := makeTestGroupBatch(etcdutil.MaxEtcdTxnOps+2, "", false)
	for _, skipExisting := range []bool{false, true} {
		for _, sourceIndex := range []int{0, 1, etcdutil.MaxEtcdTxnOps} {
			t.Run(fmt.Sprintf("skip-%t-source-%d", skipExisting, sourceIndex), func(t *testing.T) {
				re := require.New(t)
				changes := slices.Clone(base)
				source := changes[sourceIndex].GroupID
				changes[sourceIndex].InheritPolicyFrom = original
				// Source after destination, same chunk, cross-chunk and multi-hop.
				changes[0].InheritPolicyFrom = source
				changes[len(changes)-1].InheritPolicyFrom = source
				expected := []string{original}
				if skipExisting {
					re.NoError(test.CreateAffinityGroups([]GroupKeyRanges{{GroupID: source}}))
					t.Cleanup(func() { re.NoError(test.DeleteAffinityGroups([]string{source}, true)) })
					expected = append(expected, source)
				}
				_, err := test.createGroupsWithSkipExisting(t.Context(), changes, skipExisting, false)
				re.ErrorIs(err, errs.ErrAffinityGroupContent)
				re.Equal(len(expected), test.GetAffinityGroupCount())
				re.ElementsMatch(expected, slices.Collect(maps.Keys(test.GetAffinityGroupStates(nil, ""))))
				var stored []string
				re.NoError(test.store.LoadAllAffinityGroups(func(id, _ string) { stored = append(stored, id) }))
				re.ElementsMatch(expected, stored, "validation must precede all chunk writes")
			})
		}
	}
}

func testPolicyInheritancePersistence(t *testing.T) {
	t.Helper()
	re := require.New(t)
	ctx := t.Context()
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	store := storage.NewStorageWithEtcdBackend(client)
	test := newTargetTestWithStorage(t, ctx, store, "_tidb_ks1_t_1", "_tidb_ks1_t_9")
	manager := test.Manager

	_, err := manager.UpdateAffinityGroupPolicy("_tidb_ks1_t_1", BalancePolicyFixed)
	re.NoError(err)
	// A policy that this version does not know is copied as stored.
	future := &Group{ID: "_tidb_ks1_t_2", CreateTimestamp: 1, BalancePolicy: BalancePolicy("future")}
	re.NoError(store.RunInTxn(ctx, func(txn kv.Txn) error { return store.SaveAffinityGroup(txn, future.ID, future) }))
	manager.SyncGroupFromEtcd(future)
	re.Equal(BalancePolicy("future"), manager.GetAffinityGroupState("_tidb_ks1_t_2").BalancePolicy)

	// The batch spans multiple transactions.
	_, batch := makeTestGroupBatch(130, "_tidb_ks1_t_2", true)
	changes := append([]GroupKeyRanges{
		{GroupID: "_tidb_ks1_t_4", KeyRanges: []keyutil.KeyRange{transactionRangeForTest(1, 1004)}, InheritPolicyFrom: "_tidb_ks1_t_1"},
		{GroupID: "_tidb_ks1_t_5", KeyRanges: []keyutil.KeyRange{transactionRangeForTest(1, 1005)}, InheritPolicyFrom: "_tidb_ks1_t_2"},
		{GroupID: "_tidb_ks1_t_6", KeyRanges: []keyutil.KeyRange{transactionRangeForTest(1, 1006)}, InheritPolicyFrom: "_tidb_ks1_t_3"},
		{GroupID: "_tidb_ks1_t_7", KeyRanges: []keyutil.KeyRange{transactionRangeForTest(1, 1007)}},
	}, batch...)
	_, err = manager.CreateAffinityGroupsWithContext(ctx, changes, true)
	re.NoError(err)
	for _, change := range batch {
		re.Equal(BalancePolicy("future"), manager.GetAffinityGroupState(change.GroupID).BalancePolicy)
		re.Equal(BalancePolicy("future"), test.stored(change.GroupID).BalancePolicy)
	}
	for id, want := range map[string]BalancePolicy{
		"_tidb_ks1_t_4": BalancePolicyFixed,
		"_tidb_ks1_t_5": BalancePolicy("future"),
		"_tidb_ks1_t_6": "",
		"_tidb_ks1_t_7": "",
	} {
		re.Equal(want, manager.GetAffinityGroupState(id).BalancePolicy, id)
		re.Equal(want, test.stored(id).BalancePolicy, id)
	}

	// A group that already exists keeps its policy, as a retried request finds it.
	_, err = manager.CreateAffinityGroupsWithContext(ctx, []GroupKeyRanges{{
		GroupID: "_tidb_ks1_t_7", KeyRanges: changes[3].KeyRanges, InheritPolicyFrom: "_tidb_ks1_t_1",
	}}, true)
	re.NoError(err)
	re.Empty(manager.GetAffinityGroupState("_tidb_ks1_t_7").BalancePolicy)
	re.Empty(test.stored("_tidb_ks1_t_7").BalancePolicy)

	// The source must be a valid group ID.
	re.ErrorIs(manager.CreateAffinityGroups([]GroupKeyRanges{{GroupID: "_tidb_ks1_t_8", InheritPolicyFrom: "bad id"}}), errs.ErrInvalidGroupID)
	re.False(manager.IsGroupExist("_tidb_ks1_t_8"))

	// Inheritance reads the committed source policy from storage even after a lost policy reply.
	test.loseNextTxnReply()
	_, err = manager.UpdateAffinityGroupPolicy("_tidb_ks1_t_9", BalancePolicyFixed)
	re.ErrorIs(err, errAffinityTxn)
	re.Equal(BalancePolicyFixed, test.stored("_tidb_ks1_t_9").BalancePolicy)
	re.Empty(manager.GetAffinityGroupState("_tidb_ks1_t_9").BalancePolicy)
	_, err = manager.CreateAffinityGroupsWithContext(ctx, []GroupKeyRanges{{GroupID: "_tidb_ks1_t_10", InheritPolicyFrom: "_tidb_ks1_t_9", KeyRanges: []keyutil.KeyRange{transactionRangeForTest(1, 1010)}}}, true)
	re.NoError(err)
	re.Equal(BalancePolicyFixed, test.stored("_tidb_ks1_t_10").BalancePolicy)
	re.Equal(BalancePolicyFixed, manager.GetAffinityGroupState("_tidb_ks1_t_10").BalancePolicy)
}
