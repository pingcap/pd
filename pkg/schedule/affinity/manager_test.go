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
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/keyutil"
)

// TestGetRegionAffinityGroupState tests the GetRegionAffinityGroupState method of Manager.
func TestGetRegionAffinityGroupState(t *testing.T) {
	test := newTargetTest(t)
	ranges := createGroupForTest(test.Assertions, test.Manager, "g", 1)
	state, err := test.UpdateAffinityGroupPeers("g", 1, []uint64{3, 2, 1})
	test.NoError(err)
	test.Equal([]uint64{1, 2, 3}, state.VoterStoreIDs)
	for _, tc := range []struct {
		name                                  string
		voters                                []uint64
		outside, leaderless, expired, matches bool
	}{
		{name: "aligned", voters: []uint64{1, 2, 3}, matches: true},
		{name: "outside", voters: []uint64{1, 2, 3}, outside: true},
		{name: "wrong leader", voters: []uint64{2, 1, 3}},
		{name: "wrong voters", voters: []uint64{1, 2, 4}},
		{name: "too few voters", voters: []uint64{1, 2}},
		{name: "no leader", voters: []uint64{1, 2, 3}, leaderless: true},
		{name: "expired", voters: []uint64{1, 2, 3}, expired: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bounds := ranges[0]
			if tc.outside {
				bounds = targetTestRange
			}
			region := generateRegionForTest(1, tc.voters, bounds)
			if tc.leaderless {
				region = region.Clone(core.WithLeader(nil))
			}
			if tc.expired {
				test.ExpireAffinityGroup("g")
			}
			_, aligned := test.GetRegionAffinityGroupState(region)
			require.Equal(t, tc.matches, aligned)
		})
	}
}

func TestRegionAffinityCacheWhileAwaitingTarget(t *testing.T) {
	test := newTargetTest(t)
	ranges := createGroupForTest(test.Assertions, test.Manager, "g", 1)
	voters := []uint64{1, 2, 3}
	_, err := test.UpdateAffinityGroupPeers("g", 1, voters)
	test.NoError(err)
	region := generateRegionForTest(1, voters, ranges[0])
	state, aligned := test.GetAndCacheRegionAffinityGroupState(region)
	test.True(aligned)
	test.Lock()
	startTargetProposal(observedTarget{groupInfoPtr: state.groupInfoPtr, affinityVer: state.affinityVer})
	test.Unlock()

	uncached, want := test.GetRegionAffinityGroupState(region)
	cached, got := test.GetAndCacheRegionAffinityGroupState(region)
	test.False(uncached.AffinitySchedulingAllowed)
	test.False(want)
	test.Equal(uncached, cached)
	test.Equal(want, got)
}

func TestCollectGroupStatesByQuery(t *testing.T) {
	re := require.New(t)
	manager := newTargetTest(t, "p-1", "p-10", "q-1").Manager
	_, err := manager.UpdateAffinityGroupPeers("p-1", 1, []uint64{1, 2, 3})
	re.NoError(err)

	for _, tc := range []struct {
		ids    []string
		prefix string
		want   []string
	}{
		{nil, "", []string{"p-1", "p-10", "q-1"}},
		{nil, "p-", []string{"p-1", "p-10"}},
		{nil, "p-1", []string{"p-1", "p-10"}},
		{nil, "r", []string{}},
		{[]string{"p-10", "q-1", "missing"}, "p-", []string{"p-10"}},
		{[]string{"q-1"}, "", []string{"q-1"}},
		{[]string{" p-1 ", "p-1", "", "q-1"}, "p-", []string{"p-1"}},
		{[]string{""}, "", []string{}},
	} {
		states, err := CollectGroupStatesByQuery(manager, tc.ids, tc.prefix)
		re.NoError(err)
		re.ElementsMatch(tc.want, slices.Collect(maps.Keys(states)), "%v %q", tc.ids, tc.prefix)
	}
	states, err := CollectGroupStatesByQuery(manager, nil, "p-")
	re.NoError(err)
	states["p-1"].VoterStoreIDs[0] = 99
	re.Equal([]uint64{1, 2, 3}, manager.GetAffinityGroupState("p-1").VoterStoreIDs)
	for _, prefix := range []string{"bad prefix", strings.Repeat("a", 65)} {
		_, err := CollectGroupStatesByQuery(manager, nil, prefix)
		re.ErrorIs(err, errs.ErrAffinityGroupContent)
	}
}

func TestSyncGroupFromEtcdUpdatesBalancePolicy(t *testing.T) {
	re := require.New(t)
	m := newTargetTest(t).Manager
	ranges := createGroupForTest(re, m, "policy", 1)
	m.checkGroupsAvailability()

	_, err := m.UpdateAffinityGroupPeers("policy", 1, []uint64{1, 2, 3})
	re.NoError(err)
	_, isAffinity := m.GetAndCacheRegionAffinityGroupState(generateRegionForTest(1, []uint64{1, 2, 3}, ranges[0]))
	re.True(isAffinity)
	before := m.GetAffinityGroupState("policy")
	re.Equal(PhaseStable, before.Phase)

	// A policy update must neither mutate watcher input nor recompute availability from newly known conditions.
	m.Lock()
	m.unavailableStores[1] = storeDown
	m.Unlock()
	input := &Group{ID: "policy", CreateTimestamp: before.CreateTimestamp, BalancePolicy: BalancePolicyFixed, LeaderStoreID: 1, VoterStoreIDs: []uint64{3, 1, 2}}
	m.SyncGroupFromEtcd(input)
	re.Equal([]uint64{1, 2, 3}, m.GetAffinityGroupState("policy").VoterStoreIDs)
	re.Equal([]uint64{3, 1, 2}, input.VoterStoreIDs, "watcher input must not be mutated")
	for _, policy := range []BalancePolicy{BalancePolicyFixed, BalancePolicyAuto} {
		updated := *input
		updated.BalancePolicy = policy
		m.SyncGroupFromEtcd(&updated)
		after := m.GetAffinityGroupState("policy")
		re.Equal(policy, after.BalancePolicy)
		re.Equal(PhaseStable, after.Phase)
		re.Equal(before.affinityVer, after.affinityVer)
		re.Equal(before.AffinityRegionCount, after.AffinityRegionCount)
		re.Equal(before.RegionCount, after.RegionCount)
		re.Equal(before.AffinitySchedulingAllowed, after.AffinitySchedulingAllowed)
		m.RLock()
		alignedCount := m.affinityRegionCount
		m.RUnlock()
		re.Equal(1, alignedCount)
	}

	m.applyStoreConditions(map[uint64]storeCondition{})
	m.DegradeAffinityGroup("policy")
	observed := m.GetAffinityGroupState("policy")
	m.SyncGroupFromEtcd(input)
	auto := *input
	auto.BalancePolicy = BalancePolicyAuto
	m.SyncGroupFromEtcd(&auto)
	updatedPeers, err := m.updateAffinityGroupPeersWithState("policy", observed, 2, observed.VoterStoreIDs)
	re.NoError(err)
	re.Equal(uint64(2), updatedPeers.LeaderStoreID, "policy-only updates must not discard an in-flight peer update")

	// Changing the target still resets Region affinity and applies the conditions.
	m.Lock()
	m.unavailableStores[3] = storeDown
	m.Unlock()
	changed := updatedPeers.Group
	changed.LeaderStoreID = 3
	m.SyncGroupFromEtcd(&changed)
	after := m.GetAffinityGroupState("policy")
	re.Greater(after.affinityVer, updatedPeers.affinityVer)
	re.Zero(after.AffinityRegionCount)
	re.False(after.AffinitySchedulingAllowed)
}

func TestGroupLifecycle(t *testing.T) {
	re := require.New(t)
	test := newTargetTest(t)
	manager := test.Manager
	ranges := createGroupForTest(re, manager, "policy", 1)
	manager.checkGroupsAvailability()

	_, err := manager.UpdateAffinityGroupPeers("policy", 1, []uint64{1, 2, 3})
	re.NoError(err)
	_, isAffinity := manager.GetAndCacheRegionAffinityGroupState(generateRegionForTest(1, []uint64{1, 2, 3}, ranges[0]))
	re.True(isAffinity)
	before := manager.GetAffinityGroupState("policy")
	re.Equal(PhaseStable, before.Phase)

	for _, policy := range []BalancePolicy{BalancePolicyFixed, BalancePolicyFixed, BalancePolicyAuto} {
		state, err := manager.UpdateAffinityGroupPolicy("policy", policy)
		re.NoError(err)
		re.Equal(policy, state.BalancePolicy)
		expected := before.Group
		expected.BalancePolicy = policy
		re.Equal(expected, state.Group)
		re.Equal(expected, *test.stored("policy"))
		re.Equal(PhaseStable, state.Phase)
		re.Equal(before.affinityVer, state.affinityVer)
		re.Equal(before.AffinityRegionCount, state.AffinityRegionCount)
	}

	for _, policy := range []BalancePolicy{"", BalancePolicy("manual")} {
		_, err = manager.UpdateAffinityGroupPolicy("policy", policy)
		re.ErrorIs(err, errs.ErrAffinityGroupContent)
		re.Equal(BalancePolicyAuto, manager.GetAffinityGroupState("policy").BalancePolicy)
	}
	_, err = manager.UpdateAffinityGroupPolicy("missing", BalancePolicyFixed)
	re.ErrorIs(err, errs.ErrAffinityGroupNotFound)
	_, err = manager.UpdateAffinityGroupPolicy("invalid/id", BalancePolicyFixed)
	re.ErrorIs(err, errs.ErrInvalidGroupID)

	// A commit that returned an error leaves memory behind storage; subsequent updates preserve stored fields.
	lost := &lostReplyStorage{AffinityStorage: test.store, lose: true}
	manager.storage = lost
	_, err = manager.UpdateAffinityGroupPeers("policy", 2, []uint64{1, 2, 3})
	re.Error(err)
	manager.Lock()
	manager.unavailableStores = map[uint64]storeCondition{2: storeLeaderEvicted}
	manager.Unlock()
	_, err = manager.UpdateAffinityGroupPolicy("policy", BalancePolicyFixed)
	re.NoError(err)
	re.Equal(uint64(2), test.stored("policy").LeaderStoreID)
	re.Equal(uint64(2), manager.GetAffinityGroupState("policy").LeaderStoreID)
	re.False(manager.GetAffinityGroupState("policy").AffinitySchedulingAllowed)
	manager.Lock()
	manager.unavailableStores = map[uint64]storeCondition{}
	manager.Unlock()

	lost.lose = true
	_, err = manager.UpdateAffinityGroupPolicy("policy", BalancePolicyAuto)
	re.Error(err)
	_, err = manager.UpdateAffinityGroupPeers("policy", 3, []uint64{1, 2, 3})
	re.NoError(err)
	re.Equal(BalancePolicyAuto, test.stored("policy").BalancePolicy)
	re.Equal(BalancePolicyAuto, manager.GetAffinityGroupState("policy").BalancePolicy)

	lost.lose = true
	_, err = manager.UpdateAffinityGroupPolicy("policy", BalancePolicyFixed)
	re.Error(err)
	_, err = manager.UpdateAffinityGroupPolicy("policy", BalancePolicyAuto)
	re.NoError(err)
	re.Equal(BalancePolicyAuto, test.stored("policy").BalancePolicy)
	test.NoError(manager.CreateAffinityGroups([]GroupKeyRanges{{GroupID: "unranged"}}))
	_, err = manager.UpdateAffinityGroupPeers("unranged", 1, []uint64{1})
	test.NoError(err)
	test.True(manager.IsGroupExist("unranged"))
	test.NoError(manager.DeleteAffinityGroups([]string{"unranged"}, false))
	test.False(manager.IsGroupExist("unranged"))
}

// lostReplyStorage returns an error after a transaction commits, like a reply
// lost on its way back.
type lostReplyStorage struct {
	endpoint.AffinityStorage
	lose bool
}

func (s *lostReplyStorage) RunInTxn(ctx context.Context, f func(kv.Txn) error) error {
	if err := s.AffinityStorage.RunInTxn(ctx, f); err != nil || !s.lose {
		return err
	}
	s.lose = false
	return errors.New("reply lost")
}

// TestAffinityRegionCountStaleCache covers how cached Regions are counted and evicted.
func TestAffinityRegionCountStaleCache(t *testing.T) {
	for _, scenario := range []string{"range exit", "exit while advancing", "exit after newer cached",
		"exit while uncached", "removed while uncached", "unrelated invalidation", "target and range updates"} {
		t.Run(scenario, func(t *testing.T) {
			re := require.New(t)
			cluster := core.NewBasicCluster()
			for id := uint64(1); id <= 4; id++ {
				cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: id}, core.SetLastHeartbeatTS(time.Now())))
			}
			store := storage.NewStorageWithMemoryBackend()
			labels, err := labeler.NewRegionLabeler(t.Context(), store, 5*time.Second)
			re.NoError(err)
			m, err := NewManager(t.Context(), store, cluster, mockconfig.NewTestOptions(), labels)
			re.NoError(err)
			ranges := createGroupForTest(re, m, "g", 2)
			_, err = m.UpdateAffinityGroupPeers("g", 1, []uint64{1, 2, 3})
			re.NoError(err)
			count := func(regions, aligned int) {
				t.Helper()
				state := m.GetAffinityGroupState("g")
				re.Equal(regions, state.RegionCount)
				re.Equal(aligned, state.AffinityRegionCount)
			}
			cache := func(region *core.RegionInfo, inGroup, aligned bool) {
				t.Helper()
				state, matched := m.GetAndCacheRegionAffinityGroupState(region)
				re.Equal(inGroup, state != nil)
				re.Equal(aligned, matched)
			}
			anchor := generateRegionForTest(1, []uint64{1, 2, 3}, ranges[0])
			cluster.PutRegion(anchor)
			_, matched := m.GetRegionAffinityGroupState(anchor)
			re.True(matched)
			count(0, 0)
			cache(anchor, true, true)
			count(1, 1)
			old := generateRegionForTest(2, []uint64{1, 2, 3}, ranges[1]).Clone(core.WithIncVersion())
			cluster.PutRegion(old)
			newer := old.Clone(core.WithIncVersion(), core.WithIncConfVer())
			outside := newer.Clone(core.WithIncVersion(),
				core.WithStartKey(targetTestRange.StartKey), core.WithEndKey(targetTestRange.EndKey))
			if scenario == "target and range updates" {
				cache(old, true, true)
				_, err := m.UpdateAffinityGroupPeers("g", 4, []uint64{1, 2, 4})
				re.NoError(err)
				count(2, 0)
				cache(anchor, true, false)
				anchor = generateRegionForTest(1, []uint64{4, 1, 2}, ranges[0]).Clone(core.WithIncConfVer())
				cluster.PutRegion(anchor)
				cache(anchor, true, true)
				count(2, 1)
				change := []GroupKeyRanges{{GroupID: "g", KeyRanges: ranges[1:]}}
				re.NoError(m.UpdateAffinityGroupKeyRanges(nil, change))
				count(0, 0)
				cache(anchor, true, true)
				re.NoError(m.UpdateAffinityGroupKeyRanges(change, nil))
				count(1, 0)
				return
			}
			lookup := old
			var hook func()
			switch scenario {
			case "range exit":
				cache(old, true, true)
				state, aligned := m.GetRegionAffinityGroupState(outside)
				re.Nil(state)
				re.False(aligned)
				count(2, 2)
				lookup = outside.Clone(core.WithDecVersion(), core.WithDecVersion(), core.WithIncConfVer())
				hook = func() {
					cluster.PutRegion(newer)
					cache(newer, true, true)
				}
			case "exit while advancing":
				cache(old, true, true)
				cluster.PutRegion(outside)
				lookup = outside
				hook = func() { cluster.PutRegion(outside.Clone(core.WithIncVersion())) }
			case "exit after newer cached", "exit while uncached":
				hook = func() {
					if scenario == "exit after newer cached" {
						cluster.PutRegion(newer)
						cache(newer, true, true)
						count(2, 2)
					}
					cluster.PutRegion(outside)
					cache(outside, false, false)
				}
			case "removed while uncached":
				hook = func() {
					cluster.RemoveRegion(old)
					m.InvalidCache(old.GetID())
				}
			case "unrelated invalidation":
				hook = func() { m.InvalidCache(old.GetID() + 1) }
			}
			const lookupHook = "github.com/tikv/pd/pkg/schedule/affinity/afterRegionLabelLookup"
			called := false
			re.NoError(failpoint.EnableCall(lookupHook, func() {
				if !called {
					called = true
					hook()
				}
			}))
			t.Cleanup(func() { re.NoError(failpoint.Disable(lookupHook)) })
			unrelated := scenario == "unrelated invalidation"
			cache(lookup, unrelated, unrelated)
			re.True(called)
			switch scenario {
			case "range exit":
				cachedRegion := func() *core.RegionInfo {
					m.RLock()
					defer m.RUnlock()
					return m.regions[old.GetID()].region
				}
				count(2, 2)
				re.Same(newer, cachedRegion())
				cache(newer.Clone(core.WithDecConfVer()), true, true)
				count(2, 2)
				re.Same(newer, cachedRegion())
				cluster.PutRegion(outside)
				cache(outside, false, false)
				count(1, 1)
				re.Equal(PhaseStable, m.GetAffinityGroupState("g").Phase)

				live := anchor.Clone(core.WithIncConfVer())
				cluster.PutRegion(live)
				cache(live, true, true)
				stale := anchor.Clone(core.WithReplacePeerStore(3, 4))
				cache(stale, true, false)
				count(1, 1)
				re.Equal(PhaseStable, m.GetAffinityGroupState("g").Phase)
			case "unrelated invalidation":
				count(2, 2)
			default:
				count(1, 1)
			}
			reentered := old.Clone(core.WithIncVersion(), core.WithIncVersion(), core.WithIncVersion())
			cluster.PutRegion(reentered)
			cache(reentered, true, true)
			count(2, 2)
		})
	}
}
func TestSyncOverlappingAffinityRanges(t *testing.T) {
	for _, labelFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("rule-first=%t", labelFirst), func(t *testing.T) {
			test := newTargetTest(t)
			test.NoError(test.CreateAffinityGroups([]GroupKeyRanges{{GroupID: "a", KeyRanges: testKeyRanges("a", "d")}}))
			_, err := test.UpdateAffinityGroupPeers("a", 1, []uint64{1})
			test.NoError(err)
			overlap := testKeyRanges("b", "c")
			region := generateRegionForTest(1, []uint64{1}, overlap[0])
			state, aligned := test.GetAndCacheRegionAffinityGroupState(region)
			test.True(aligned)
			test.Equal("a", state.ID)
			syncRule := func(ranges []keyutil.KeyRange) {
				rule := MakeLabelRule(GroupKeyRanges{GroupID: "b", KeyRanges: ranges})
				test.NoError(test.regionLabeler.SetLabelRule(rule))
				test.SyncKeyRangesBatch([]LabelRuleChange{NewLabelRuleChange(rule.ID, rule)})
			}
			const lookupHook = "github.com/tikv/pd/pkg/schedule/affinity/afterRegionLabelLookup"
			called := false
			test.NoError(failpoint.EnableCall(lookupHook, func() {
				if called {
					return
				}
				called = true
				if labelFirst {
					syncRule(overlap)
				}
				test.SyncGroupFromEtcd(&Group{ID: "b", LeaderStoreID: 1, VoterStoreIDs: []uint64{1}})
				test.RestoreAffinityGroup("b")
				if !labelFirst {
					syncRule(overlap)
				}
				test.ReconcileRangeConflicts()
			}))
			t.Cleanup(func() { test.NoError(failpoint.Disable(lookupHook)) })
			state, aligned = test.GetAndCacheRegionAffinityGroupState(region.Clone())
			test.True(called)
			test.Nil(state)
			test.False(aligned)
			check := func(allowed bool) {
				t.Helper()
				test.ReconcileRangeConflicts()
				for _, id := range []string{"a", "b"} {
					state := test.GetAffinityGroupState(id)
					test.Equal(allowed, state.AffinitySchedulingAllowed, id)
					test.Equal(!allowed, state.RegularSchedulingAllowed, id)
					test.Zero(state.RegionCount)
					test.Zero(state.AffinityRegionCount)
				}
			}
			check(false)
			syncRule(testKeyRanges("x", "y"))
			check(true)
			syncRule(overlap)
			check(false)

			ruleID := GetLabelRuleID("b")
			test.NoError(test.regionLabeler.DeleteLabelRule(ruleID))
			deleteGroup := func() { test.SyncGroupDeleteFromEtcd("b") }
			deleteRule := func() { test.SyncKeyRangesBatch([]LabelRuleChange{{ID: ruleID}}) }
			if labelFirst {
				deleteGroup, deleteRule = deleteRule, deleteGroup
			}
			deleteGroup()
			test.Equal(labelFirst, test.GetAffinityGroupState("a").AffinitySchedulingAllowed)
			test.ReconcileRangeConflicts()
			test.True(test.GetAffinityGroupState("a").AffinitySchedulingAllowed)
			deleteRule()
			test.ReconcileRangeConflicts()
			test.Nil(test.GetAffinityGroupState("b"))
			state, aligned = test.GetAndCacheRegionAffinityGroupState(region)
			test.True(aligned)
			test.Equal("a", state.ID)
		})
	}
}
func seedOverlappingGroupsForTest(t *testing.T) *Manager {
	t.Helper()
	store, stores := storage.NewStorageWithMemoryBackend(), core.NewStoresInfo()
	stores.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1}, core.SetLastHeartbeatTS(time.Now())))
	saveTestAffinityGroups(t, store, []GroupKeyRanges{
		{GroupID: "conflict-a", KeyRanges: testKeyRanges("a", "d")},
		{GroupID: "conflict-b", KeyRanges: testKeyRanges("b", "c")},
	})
	manager := newTestAffinityManager(t, store, stores)
	manager.RestoreAffinityGroup("conflict-a")
	manager.RestoreAffinityGroup("conflict-b")
	return manager
}

func TestRangeConflictMatrix(t *testing.T) {
	const hook = "github.com/tikv/pd/pkg/schedule/affinity/beforeRangeConflictScan"
	re := require.New(t)
	manager := seedOverlappingGroupsForTest(t)
	region := generateRegionForTest(1, []uint64{1}, createGroupForTest(re, manager, "unrelated", 1)[0])
	scans := 0
	re.NoError(failpoint.EnableCall(hook, func() {
		scans++
		re.True(manager.TryRLock(), "unrelated Region lookups must not block during a conflict scan")
		manager.RUnlock()
		group, _ := manager.GetRegionAffinityGroupState(region)
		re.Equal("unrelated", group.ID)
	}))
	t.Cleanup(func() { re.NoError(failpoint.Disable(hook)) })

	createGroupForTest(re, manager, "unrelated-create", 1)
	re.Zero(scans, "a validated creation cannot change existing conflicts")
	manager.SyncGroupFromEtcd(&Group{ID: "changed"})
	manager.ReconcileRangeConflicts()
	re.Equal(1, scans)
	re.False(manager.GetAffinityGroupState("conflict-a").AffinitySchedulingAllowed)

	overlap := GroupKeyRanges{GroupID: "conflict-b", KeyRanges: testKeyRanges("b", "c")}
	re.NoError(manager.UpdateAffinityGroupKeyRanges(nil, []GroupKeyRanges{overlap}))
	re.Equal(2, scans)
	re.True(manager.GetAffinityGroupState("conflict-a").AffinitySchedulingAllowed)

	rule := MakeLabelRule(overlap)
	re.NoError(manager.regionLabeler.SetLabelRule(rule))
	manager.SyncKeyRangesBatch([]LabelRuleChange{NewLabelRuleChange(rule.ID, rule)})
	manager.ReconcileRangeConflicts()
	re.NoError(manager.DeleteAffinityGroups([]string{"conflict-b"}, true))
	re.Equal(4, scans)
	re.True(manager.GetAffinityGroupState("conflict-a").AffinitySchedulingAllowed)
}

func TestRangeConflictOperationsConcurrentWithLookups(t *testing.T) {
	re := require.New(t)
	manager := seedOverlappingGroupsForTest(t)
	ranges := createGroupForTest(re, manager, "unrelated", 1)
	_, err := manager.UpdateAffinityGroupPeers("unrelated", 1, []uint64{1})
	re.NoError(err)

	unrelatedRegion := generateRegionForTest(1, []uint64{1}, ranges[0])
	conflictRegion := generateRegionForTest(2, []uint64{1}, testKeyRanges("b", "c")[0])

	// Populate the unrelated cache entry before concurrent label updates begin.
	unrelatedGroup, isAffinity := manager.GetAndCacheRegionAffinityGroupState(unrelatedRegion)
	re.True(isAffinity)
	re.NotNil(unrelatedGroup)
	re.Equal("unrelated", unrelatedGroup.ID)

	done := make(chan struct{})
	var wg sync.WaitGroup
	for _, lookup := range []func(*core.RegionInfo) (*GroupState, bool){
		manager.GetRegionAffinityGroupState, manager.GetAndCacheRegionAffinityGroupState,
	} {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				group, isAffinity := lookup(unrelatedRegion)
				if group == nil || group.ID != "unrelated" || !isAffinity {
					t.Errorf("unexpected unrelated lookup result: group=%v isAffinity=%t", group, isAffinity)
					return
				}
				_, _ = lookup(conflictRegion)
			}
		})
	}
	var stopOnce sync.Once
	stopWorkers := func() {
		stopOnce.Do(func() {
			close(done)
			wg.Wait()
		})
	}
	defer stopWorkers()

	for range 20 {
		const id = "temporary"
		first := createGroupForTest(re, manager, id, 1)
		second := testKeyRanges("x", "y")
		re.NoError(manager.UpdateAffinityGroupKeyRanges([]GroupKeyRanges{{GroupID: id, KeyRanges: second}}, nil))
		re.NoError(manager.UpdateAffinityGroupKeyRanges(nil, []GroupKeyRanges{{GroupID: id, KeyRanges: first}}))
		re.NoError(manager.DeleteAffinityGroups([]string{id}, true))
	}
	re.NoError(manager.DeleteAffinityGroups([]string{"conflict-b"}, true))

	stopWorkers()
	group, isAffinity := manager.GetRegionAffinityGroupState(conflictRegion)
	re.True(isAffinity)
	re.Equal("conflict-a", group.ID)
}

func TestRegionCacheLifecycle(t *testing.T) {
	for _, action := range []string{"invalidate", "delete", "store down"} {
		t.Run(action, func(t *testing.T) {
			test := newTargetTest(t)
			ranges := createGroupForTest(test.Assertions, test.Manager, "g", 1)
			_, err := test.UpdateAffinityGroupPeers("g", 1, []uint64{1, 2, 3})
			test.NoError(err)
			regions := []*core.RegionInfo{
				generateRegionForTest(100, []uint64{1, 2, 3}, ranges[0]),
				generateRegionForTest(200, []uint64{1, 2, 3}, ranges[0]),
			}
			for _, region := range regions {
				_, aligned := test.GetAndCacheRegionAffinityGroupState(region)
				test.True(aligned)
			}
			state := test.GetAffinityGroupState("g")
			test.Equal(2, state.RegionCount)
			test.Equal(2, state.AffinityRegionCount)
			switch action {
			case "delete":
				checkEmptyCache := func() {
					test.RLock()
					defer test.RUnlock()
					test.Empty(test.regions)
					test.Zero(test.affinityRegionCount)
				}
				test.Error(test.DeleteAffinityGroups([]string{"g"}, false))
				test.NotNil(test.GetAffinityGroupState("g"))
				test.NoError(test.DeleteAffinityGroups([]string{"g"}, true))
				test.Nil(test.GetAffinityGroupState("g"))
				checkEmptyCache()
				for _, region := range regions {
					group, aligned := test.GetAndCacheRegionAffinityGroupState(region)
					test.Nil(group)
					test.False(aligned)
				}
				// Reusing the ID must start with empty counts.
				createGroupForTest(test.Assertions, test.Manager, "g", 1)
				test.Zero(test.GetAffinityGroupState("g").RegionCount)
				checkEmptyCache()
			case "invalidate":
				for range 2 {
					test.InvalidCache(100)
					state := test.GetAffinityGroupState("g")
					test.Equal(1, state.RegionCount)
					test.Equal(1, state.AffinityRegionCount)
					test.RLock()
					_, cached := test.regions[100]
					test.RUnlock()
					test.False(cached)
				}
				for _, id := range []uint64{200, 999} {
					test.InvalidCache(id)
					state := test.GetAffinityGroupState("g")
					test.Zero(state.RegionCount)
					test.Zero(state.AffinityRegionCount)
				}
			case "store down":
				globalCount := func() int {
					test.RLock()
					defer test.RUnlock()
					return test.affinityRegionCount
				}
				test.Equal(len(regions), globalCount())
				stores := test.storeSetInformer.(*core.StoresInfo)
				store := stores.GetStore(2)
				stores.PutStore(store.Clone(core.SetLastHeartbeatTS(time.Now().Add(-2 * time.Hour))))
				test.checkGroupsAvailability()
				test.False(test.GetAffinityGroupState("g").AffinitySchedulingAllowed)
				test.Zero(test.GetAffinityGroupState("g").AffinityRegionCount)
				test.Zero(globalCount())

				stores.PutStore(store.Clone(core.SetLastHeartbeatTS(time.Now())))
				test.checkGroupsAvailability()
				test.ObserveAvailableRegion(regions[0], test.GetAffinityGroupState("g"))
				test.True(test.GetAffinityGroupState("g").AffinitySchedulingAllowed)
				for _, region := range regions {
					_, aligned := test.GetAndCacheRegionAffinityGroupState(region)
					test.True(aligned)
				}
				test.Equal(len(regions), globalCount())
				return
			}
			test.Zero(test.GetAffinityGroupState("g").AffinityRegionCount)
		})
	}
}

func TestLookupRacingWithLabelRuleChange(t *testing.T) {
	const id = "g"
	old, other := testKeyRanges("a", "b"), testKeyRanges("c", "d")
	for _, change := range []string{"remove", "recreate", "watch"} {
		t.Run(change, func(t *testing.T) {
			test := newTargetTest(t)
			test.NoError(test.CreateAffinityGroups([]GroupKeyRanges{{GroupID: id, KeyRanges: slices.Concat(old, other)}}))
			_, err := test.UpdateAffinityGroupPeers(id, 1, []uint64{1})
			test.NoError(err)
			const lookupHook = "github.com/tikv/pd/pkg/schedule/affinity/afterRegionLabelLookup"
			called := false
			test.NoError(failpoint.EnableCall(lookupHook, func() {
				if called {
					return
				}
				called = true
				switch change {
				case "remove":
					test.NoError(test.UpdateAffinityGroupKeyRanges(nil, []GroupKeyRanges{{GroupID: id, KeyRanges: old}}))
				case "recreate":
					test.NoError(test.DeleteAffinityGroups([]string{id}, true))
					test.NoError(test.CreateAffinityGroups([]GroupKeyRanges{{GroupID: id, KeyRanges: other}}))
				case "watch":
					rule := MakeLabelRule(GroupKeyRanges{GroupID: id, KeyRanges: other})
					test.NoError(test.regionLabeler.SetLabelRule(rule))
					test.SyncKeyRangesBatch([]LabelRuleChange{NewLabelRuleChange(rule.ID, rule)})
				}
			}))
			t.Cleanup(func() { test.NoError(failpoint.Disable(lookupHook)) })
			region := generateRegionForTest(100, []uint64{1}, old[0])
			state, aligned := test.GetAndCacheRegionAffinityGroupState(region)
			test.True(called)
			test.Nil(state)
			test.False(aligned)
			test.Zero(test.GetAffinityGroupState(id).RegionCount)
			test.Zero(test.GetAffinityGroupState(id).AffinityRegionCount)
			state, _ = test.GetAndCacheRegionAffinityGroupState(region)
			test.Nil(state)
		})
	}
}

// TestConcurrentOperations verifies concurrent operations don't cause race conditions.
// Run with: go test -race
func TestConcurrentOperations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const id = "concurrent"
		test := newTargetTest(t)
		bounds := createGroupForTest(test.Assertions, test.Manager, id, 1)[0]
		region := generateRegionForTest(1, []uint64{1, 2, 3}, bounds)
		errs := make(chan error, 20)
		var wg sync.WaitGroup
		for _, action := range []func(int){
			func(int) {
				test.GetRegionAffinityGroupState(region)
				test.GetAndCacheRegionAffinityGroupState(region)
				test.IsGroupExist(id)
			},
			func(i int) {
				_, err := test.UpdateAffinityGroupPeers(id, uint64(i%3+1), []uint64{1, 2, 3})
				errs <- err
			},
			func(int) { test.InvalidCache(region.GetID()) },
			func(int) { test.checkGroupsAvailability() },
		} {
			wg.Go(func() {
				for i := range 20 {
					action(i)
					time.Sleep(time.Millisecond)
				}
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			test.NoError(err)
		}
		test.NotNil(test.GetAffinityGroupState(id))
	})
}

// TestSyncOrderMatrix applies the events of the affinity group
// watcher and the affinity label watcher in every order the two watchers can
// deliver them. The region labeler, which another watcher syncs, still holds
// the old rule. The group must end up with the ranges of the latest rule.
func TestSyncOrderMatrix(t *testing.T) {
	const id = "g"
	old := GroupKeyRanges{GroupID: id, KeyRanges: testKeyRanges("a", "b")}
	newer := GroupKeyRanges{GroupID: id, KeyRanges: testKeyRanges("c", "d")}
	for _, tc := range []struct {
		name, initial, groups, rules string
		want                         *GroupKeyRanges
	}{
		{"create and replay", "", "gg", "rr", &old},
		{"create then remove range", "", "g", "rR", &GroupKeyRanges{GroupID: id}},
		{"recreate with new range", "gr", "Gg", "Rn", &newer},
		{"delete group", "gr", "G", "R", nil},
	} {
		for _, order := range interleave([]rune(tc.groups), []rune(tc.rules)) {
			t.Run(tc.name+"/"+string(order), func(t *testing.T) {
				test := newTargetTest(t)
				test.NoError(test.regionLabeler.SetLabelRule(MakeLabelRule(old)))
				for _, event := range tc.initial + string(order) {
					switch event {
					case 'g':
						test.SyncGroupFromEtcd(&Group{ID: id, LeaderStoreID: 1, VoterStoreIDs: []uint64{1}})
					case 'G':
						test.SyncGroupDeleteFromEtcd(id)
					case 'R':
						test.SyncKeyRangesBatch([]LabelRuleChange{{ID: GetLabelRuleID(id)}})
					case 'r', 'n':
						change := old
						if event == 'n' {
							change = newer
						}
						data, err := json.Marshal(MakeLabelRule(change))
						test.NoError(err)
						rule, err := labeler.NewLabelRuleFromJSON(data)
						test.NoError(err)
						test.SyncKeyRangesBatch([]LabelRuleChange{NewLabelRuleChange(rule.ID, rule)})
					}
				}
				test.ReconcileRangeConflicts()
				test.NotContains(test.labelRuleBuffer, id)
				state := test.GetAffinityGroupState(id)
				if tc.want == nil {
					test.Nil(state)
					test.NotContains(test.keyRanges, id)
					return
				}
				test.Equal(len(tc.want.KeyRanges), state.RangeCount)
				if len(tc.want.KeyRanges) > 0 {
					test.ErrorContains(test.CreateAffinityGroups([]GroupKeyRanges{{GroupID: "probe", KeyRanges: tc.want.KeyRanges}}), "overlap")
				}
			})
		}
	}
}

// interleave returns every merge of a and b that keeps the order within each.
func interleave[T any](a, b []T) [][]T {
	if len(a) == 0 || len(b) == 0 {
		return [][]T{slices.Concat(a, b)}
	}
	var result [][]T
	for _, rest := range interleave(a[1:], b) {
		result = append(result, slices.Concat([]T{a[0]}, rest))
	}
	for _, rest := range interleave(a, b[1:]) {
		result = append(result, slices.Concat([]T{b[0]}, rest))
	}
	return result
}

func TestExpireAffinityGroupIf(t *testing.T) {
	re := require.New(t)
	manager := newTargetTest(t).Manager

	const groupID = "conditional-expire"
	createGroupForTest(re, manager, groupID, 1)
	snapshot, err := manager.UpdateAffinityGroupPeers(groupID, 1, []uint64{1, 2, 3})
	re.NoError(err)
	re.True(snapshot.AffinitySchedulingAllowed)

	expired, ok := manager.ExpireAffinityGroupIf(nil, false)
	re.False(ok)
	re.Nil(expired)

	// A concurrent peer update invalidates the stale snapshot.
	_, err = manager.UpdateAffinityGroupPeers(groupID, 1, []uint64{1, 2, 4})
	re.NoError(err)
	expired, ok = manager.ExpireAffinityGroupIf(snapshot, false)
	re.False(ok)
	re.Nil(expired)
	current := manager.GetAffinityGroupState(groupID)
	re.True(current.AffinitySchedulingAllowed)
	re.Equal([]uint64{1, 2, 4}, current.VoterStoreIDs)

	// A same-peers write also invalidates a snapshot used to expire and relearn a target.
	manager.SyncGroupFromEtcdWithRevision(&current.Group, 1)
	watched := manager.GetAffinityGroupState(groupID)
	re.Equal(current.affinityVer, watched.affinityVer)
	expired, ok = manager.ExpireAffinityGroupIf(current, false)
	re.False(ok)
	re.Nil(expired)
	re.Equal(watched, manager.GetAffinityGroupState(groupID))

	// Matching snapshot expires atomically and yields the new version for relearning.
	expired, ok = manager.ExpireAffinityGroupIf(watched, false)
	re.True(ok)
	re.NotNil(expired)
	re.False(expired.AffinitySchedulingAllowed)
	re.True(expired.RegularSchedulingAllowed)
	peers := []*metapb.Peer{
		{Id: 11, StoreId: 1, Role: metapb.PeerRole_Voter},
		{Id: 12, StoreId: 2, Role: metapb.PeerRole_Voter},
		{Id: 13, StoreId: 3, Role: metapb.PeerRole_Voter},
	}
	region := core.NewRegionInfo(&metapb.Region{Id: 100, Peers: peers}, peers[0])
	manager.checkGroupsAvailability()
	manager.ObserveAvailableRegion(region, expired)
	relearned := manager.GetAffinityGroupState(groupID)
	re.True(relearned.AffinitySchedulingAllowed)
	re.Equal([]uint64{1, 2, 3}, relearned.VoterStoreIDs)

	// Deleting and recreating a group with the same ID must also reject an old snapshot.
	re.NoError(manager.DeleteAffinityGroups([]string{groupID}, true))
	createGroupForTest(re, manager, groupID, 1)
	_, err = manager.UpdateAffinityGroupPeers(groupID, 1, []uint64{1, 2, 3})
	re.NoError(err)
	expired, ok = manager.ExpireAffinityGroupIf(relearned, false)
	re.False(ok)
	re.Nil(expired)
	re.True(manager.GetAffinityGroupState(groupID).AffinitySchedulingAllowed)
}

func TestUpdateAffinityGroupPolicies(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	store := storage.NewStorageWithEtcdBackend(client)
	test := newTargetTestWithStorage(t, t.Context(), store)
	manager := test.Manager

	ranges := createGroupForTest(re, manager, "a", 1)
	createGroupForTest(re, manager, "b", 1)
	manager.checkGroupsAvailability()
	_, err := manager.UpdateAffinityGroupPeers("a", 1, []uint64{1, 2, 3})
	re.NoError(err)
	_, isAffinity := manager.GetAndCacheRegionAffinityGroupState(generateRegionForTest(1, []uint64{1, 2, 3}, ranges[0]))
	re.True(isAffinity)
	before := manager.GetAffinityGroupState("a")

	// Duplicates are written once, and writing the same policy again keeps the stored groups.
	revisions := make(map[string]int64, 2)
	for attempt := range 2 {
		states, err := manager.UpdateAffinityGroupPolicies([]string{"a", "b", "a"}, BalancePolicyFixed)
		re.NoError(err)
		re.Len(states, 2)
		for _, state := range states {
			re.Equal(BalancePolicyFixed, state.BalancePolicy)
			re.Equal(BalancePolicyFixed, test.stored(state.ID).BalancePolicy)
			resp, err := client.Get(t.Context(), keypath.AffinityGroupPath(state.ID))
			re.NoError(err)
			re.Len(resp.Kvs, 1)
			if attempt == 0 {
				revisions[state.ID] = resp.Kvs[0].ModRevision
			} else {
				re.Equal(revisions[state.ID], resp.Kvs[0].ModRevision)
			}
		}
	}
	// The target and the runtime state are kept.
	after := manager.GetAffinityGroupState("a")
	re.Equal(before.LeaderStoreID, after.LeaderStoreID)
	re.Equal(before.VoterStoreIDs, after.VoterStoreIDs)
	re.Equal(before.CreateTimestamp, after.CreateTimestamp)
	re.Equal(PhaseStable, after.Phase)
	re.Equal(before.affinityVer, after.affinityVer)
	re.Equal(before.AffinityRegionCount, after.AffinityRegionCount)
	re.Equal(before.LeaderStoreID, test.stored("a").LeaderStoreID)

	// Invalid or missing requests fail before anything is written.
	_, err = manager.UpdateAffinityGroupPolicies([]string{"a", "missing"}, BalancePolicyAuto)
	re.ErrorIs(err, errs.ErrAffinityGroupNotFound)
	for _, policy := range []BalancePolicy{"", BalancePolicy("manual")} {
		_, err = manager.UpdateAffinityGroupPolicies([]string{"a"}, policy)
		re.ErrorIs(err, errs.ErrAffinityGroupContent)
	}
	_, err = manager.UpdateAffinityGroupPolicies(nil, BalancePolicyAuto)
	re.ErrorIs(err, errs.ErrEmptyRequest)
	_, err = manager.UpdateAffinityGroupPolicies([]string{"bad id"}, BalancePolicyAuto)
	re.ErrorIs(err, errs.ErrInvalidGroupID)
	for _, id := range []string{"a", "b"} {
		re.Equal(BalancePolicyFixed, test.stored(id).BalancePolicy)
		re.Equal(BalancePolicyFixed, manager.GetAffinityGroupState(id).BalancePolicy)
	}
	re.NoError(manager.DeleteAffinityGroups([]string{"a", "b"}, true))

	// More groups than one etcd transaction can hold.
	ids, changes := makeTestGroupBatch(130, "", false)
	re.NoError(manager.CreateAffinityGroups(changes))
	states, err := manager.UpdateAffinityGroupPolicies(ids, BalancePolicyFixed)
	re.NoError(err)
	re.Len(states, len(ids))
	for _, id := range ids {
		re.Equal(BalancePolicyFixed, test.stored(id).BalancePolicy)
	}

	// A failed chunk keeps the chunks written before it.
	remaining := 2
	test.interceptTxns(func(ctx context.Context, f func(kv.Txn) error) error {
		remaining--
		if remaining == 0 {
			return errAffinityTxn
		}
		return store.RunInTxn(ctx, f)
	})
	_, err = manager.UpdateAffinityGroupPolicies(ids, BalancePolicyAuto)
	re.ErrorContains(err, fmt.Sprintf("updated the balance policy of %d of %d affinity groups before the failure", maxAffinityTxnOps, len(ids)))
	for i, id := range ids {
		want := BalancePolicyAuto
		if i >= maxAffinityTxnOps {
			want = BalancePolicyFixed
		}
		re.Equal(want, test.stored(id).BalancePolicy, id)
		re.Equal(want, manager.GetAffinityGroupState(id).BalancePolicy, id)
	}
	// Repeating the request finishes it.
	_, err = manager.UpdateAffinityGroupPolicies(ids, BalancePolicyAuto)
	re.NoError(err)
	for _, id := range ids {
		re.Equal(BalancePolicyAuto, test.stored(id).BalancePolicy, id)
	}
}
