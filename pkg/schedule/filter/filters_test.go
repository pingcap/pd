// Copyright 2018 TiKV Project Authors.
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

package filter

import (
	"testing"
	"time"

	"github.com/docker/go-units"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/schedule/plan"
)

func TestDistinctScoreFilter(t *testing.T) {
	re := require.New(t)
	labels := []string{"zone", "rack", "host"}
	allStores := []*core.StoreInfo{
		core.NewStoreInfoWithLabel(1, map[string]string{"zone": "z1", "rack": "r1", "host": "h1"}),
		core.NewStoreInfoWithLabel(2, map[string]string{"zone": "z1", "rack": "r1", "host": "h2"}),
		core.NewStoreInfoWithLabel(3, map[string]string{"zone": "z1", "rack": "r2", "host": "h1"}),
		core.NewStoreInfoWithLabel(4, map[string]string{"zone": "z2", "rack": "r1", "host": "h1"}),
		core.NewStoreInfoWithLabel(5, map[string]string{"zone": "z2", "rack": "r2", "host": "h1"}),
		core.NewStoreInfoWithLabel(6, map[string]string{"zone": "z3", "rack": "r1", "host": "h1"}),
	}

	testCases := []struct {
		stores       []uint64
		source       uint64
		target       uint64
		safeGuardRes plan.StatusCode
		improverRes  plan.StatusCode
	}{
		{[]uint64{1, 2, 3}, 1, 4, plan.StatusOK, plan.StatusOK},
		{[]uint64{1, 3, 4}, 1, 2, plan.StatusOK, plan.StatusStoreNotMatchIsolation},
		{[]uint64{1, 4, 6}, 4, 2, plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation},
	}
	for _, testCase := range testCases {
		var stores []*core.StoreInfo
		for _, id := range testCase.stores {
			stores = append(stores, allStores[id-1])
		}
		ls := NewLocationSafeguard("", labels, stores, allStores[testCase.source-1])
		li := NewLocationImprover("", labels, stores, allStores[testCase.source-1])
		re.Equal(testCase.safeGuardRes, ls.Target(mockconfig.NewTestOptions(), allStores[testCase.target-1]).StatusCode)
		re.Equal(testCase.improverRes, li.Target(mockconfig.NewTestOptions(), allStores[testCase.target-1]).StatusCode)
	}
}

func TestLabelConstraintsFilter(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	testCluster := mockcluster.NewCluster(ctx, opt)
	store := core.NewStoreInfoWithLabel(1, map[string]string{"id": "1"})

	testCases := []struct {
		key    string
		op     string
		values []string
		res    plan.StatusCode
	}{
		{"id", "in", []string{"1"}, plan.StatusOK},
		{"id", "in", []string{"2"}, plan.StatusStoreNotMatchRule},
		{"id", "in", []string{"1", "2"}, plan.StatusOK},
		{"id", "notIn", []string{"2", "3"}, plan.StatusOK},
		{"id", "notIn", []string{"1", "2"}, plan.StatusStoreNotMatchRule},
		{"id", "exists", []string{}, plan.StatusOK},
		{"_id", "exists", []string{}, plan.StatusStoreNotMatchRule},
		{"id", "notExists", []string{}, plan.StatusStoreNotMatchRule},
		{"_id", "notExists", []string{}, plan.StatusOK},
	}
	for _, testCase := range testCases {
		filter := NewLabelConstraintFilter("", []placement.LabelConstraint{{Key: testCase.key, Op: placement.LabelConstraintOp(testCase.op), Values: testCase.values}})
		re.Equal(testCase.res, filter.Source(testCluster.GetSharedConfig(), store).StatusCode)
	}
}

func TestRuleFitFilter(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	opt.SetPlacementRuleEnabled(false)
	testCluster := mockcluster.NewCluster(ctx, opt)
	testCluster.SetLocationLabels([]string{"zone"})
	testCluster.SetEnablePlacementRules(true)
	region := core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
		{StoreId: 1, Id: 1},
		{StoreId: 3, Id: 3},
		{StoreId: 5, Id: 5},
		{StoreId: 7, Id: 7, IsWitness: true},
	}}, &metapb.Peer{StoreId: 1, Id: 1})

	testCases := []struct {
		storeID     uint64
		regionCount int
		labels      map[string]string
		sourceRes   plan.StatusCode
		targetRes   plan.StatusCode
	}{
		{1, 1, map[string]string{"zone": "z1"}, plan.StatusOK, plan.StatusOK},
		{2, 1, map[string]string{"zone": "z1"}, plan.StatusOK, plan.StatusOK},
		// store 3 and store 1 is the peers of this region, so it will allow transferring leader to store 3.
		{3, 1, map[string]string{"zone": "z2"}, plan.StatusOK, plan.StatusOK},
		// the labels of store 4 and store 3 are same, so the isolation score will decrease.
		{4, 1, map[string]string{"zone": "z2"}, plan.StatusOK, plan.StatusStoreNotMatchRule},
		// store 5 and store 1 is the peers of this region, so it will allow transferring leader to store 3.
		{5, 1, map[string]string{"zone": "z3"}, plan.StatusOK, plan.StatusOK},
		{6, 1, map[string]string{"zone": "z4"}, plan.StatusOK, plan.StatusOK},
		// store 7 and store 1 is the peers of this region, but it's a witness, so it won't allow transferring leader to store 7.
		{7, 1, map[string]string{"zone": "z2"}, plan.StatusOK, plan.StatusStoreNotMatchRule},
	}
	// Init cluster
	for _, testCase := range testCases {
		testCluster.AddLabelsStore(testCase.storeID, testCase.regionCount, testCase.labels)
	}
	for _, testCase := range testCases {
		filter := newRuleFitFilter("", testCluster.GetBasicCluster(), testCluster.GetRuleManager(), region, nil, 1)
		re.Equal(testCase.sourceRes, filter.Source(testCluster.GetSharedConfig(), testCluster.GetStore(testCase.storeID)).StatusCode)
		re.Equal(testCase.targetRes, filter.Target(testCluster.GetSharedConfig(), testCluster.GetStore(testCase.storeID)).StatusCode)
		leaderFilter := newRuleLeaderFitFilter("", testCluster.GetBasicCluster(), testCluster.GetRuleManager(), region, nil, 1, true)
		re.Equal(testCase.targetRes, leaderFilter.Target(testCluster.GetSharedConfig(), testCluster.GetStore(testCase.storeID)).StatusCode)
	}

	// store-6 is not exist in the peers, so it will not allow transferring leader to store 6.
	leaderFilter := newRuleLeaderFitFilter("", testCluster.GetBasicCluster(), testCluster.GetRuleManager(), region, nil, 1, false)
	re.False(leaderFilter.Target(testCluster.GetSharedConfig(), testCluster.GetStore(6)).IsOK())
}

func TestRuleFitFilterWithPlacementRule(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	testCluster := mockcluster.NewCluster(ctx, opt)
	testCluster.SetEnablePlacementRules(true)
	ruleManager := testCluster.RuleManager
	err := ruleManager.SetRules([]*placement.Rule{
		{
			GroupID: "test",
			ID:      "r1",
			Index:   100,
			Role:    placement.Leader,
			Count:   1,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "dc", Op: "in", Values: []string{"dc1"}},
			},
			LocationLabels: []string{"dc", "zone", "host"},
		},
		{
			GroupID: "test",
			ID:      "r2",
			Index:   100,
			Role:    placement.Voter,
			Count:   2,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "dc", Op: "in", Values: []string{"dc1"}},
			},
			LocationLabels: []string{"dc", "zone", "host"},
		},
		{
			GroupID: "test",
			ID:      "r3",
			Index:   100,
			Role:    placement.Voter,
			Count:   2,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "dc", Op: "in", Values: []string{"dc2"}},
			},
			LocationLabels: []string{"dc", "zone", "host"},
		},
	})
	re.NoError(err)
	err = ruleManager.DeleteRule(placement.DefaultGroupID, placement.DefaultRuleID)
	re.NoError(err)
	stores := []struct {
		storeID     uint64
		regionCount int
		labels      map[string]string
	}{
		{1, 1, map[string]string{"dc": "dc1", "zone": "z1", "host": "h1"}},
		{2, 1, map[string]string{"dc": "dc1", "zone": "z2", "host": "h2"}},
		{3, 1, map[string]string{"dc": "dc1", "zone": "z3", "host": "h3"}},
		{4, 1, map[string]string{"dc": "dc1", "zone": "z4", "host": "h4"}},
		{5, 1, map[string]string{"dc": "dc2", "zone": "z5", "host": "h5"}},
		{6, 1, map[string]string{"dc": "dc2", "zone": "z6", "host": "h6"}},
	}
	// Init cluster
	for _, store := range stores {
		testCluster.AddLabelsStore(store.storeID, store.regionCount, store.labels)
	}
	region := core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
		{StoreId: 1, Id: 1},
		{StoreId: 2, Id: 2},
		{StoreId: 3, Id: 3},
		{StoreId: 5, Id: 4},
		{StoreId: 6, Id: 5},
	}}, &metapb.Peer{StoreId: 1, Id: 1})
	leaderFilter := newRuleLeaderFitFilter("", testCluster.GetBasicCluster(), testCluster.GetRuleManager(), region, nil, 1, true)
	re.Equal(plan.StatusText(plan.StatusStoreNotMatchRule), leaderFilter.Target(testCluster.GetSharedConfig(), testCluster.GetStore(6)).String())
}

func TestRuleLeaderFitFilterWithOrderedRules(t *testing.T) {
	re := require.New(t)
	conf := mockconfig.NewTestOptions()
	cluster := mockcluster.NewCluster(t.Context(), conf)
	cluster.SetEnablePlacementRules(true)
	for i, name := range []string{"a", "b", "c", "d"} {
		cluster.AddLabelsStore(uint64(i+1), 1, map[string]string{"store": name})
	}
	manager := cluster.GetRuleManager()
	re.NoError(manager.SetGroupBundle(placement.GroupBundle{
		ID: placement.DefaultGroupID,
		Rules: []*placement.Rule{
			{
				ID: "first-voter", Role: placement.Voter, Count: 1,
				LabelConstraints: []placement.LabelConstraint{{Key: "store", Op: placement.In, Values: []string{"c"}}},
			},
			{ID: "leader", Index: 1, Role: placement.Leader, Count: 1},
			{ID: "last-voter", Index: 2, Role: placement.Voter, Count: 1},
		},
	}))
	peers := []*metapb.Peer{{Id: 1, StoreId: 1}, {Id: 2, StoreId: 2}, {Id: 3, StoreId: 3}}
	region := core.NewRegionInfo(&metapb.Region{Id: 1, Peers: peers}, peers[1])
	fit := manager.FitRegion(cluster, region)
	re.True(fit.IsSatisfied())
	re.False(manager.FitRegionWithoutCache(cluster, region.Clone(core.WithLeader(peers[2]))).RuleFits[1].IsSatisfied())

	for _, tc := range []struct {
		name      string
		target    uint64
		allowMove bool
		want      plan.StatusCode
	}{
		{name: "transfer preserves all rules", target: 1, want: plan.StatusOK},
		{name: "earlier voter rule consumes target", target: 3, want: plan.StatusStoreNotMatchRule},
		{name: "move enabled still checks transfers", target: 3, allowMove: true, want: plan.StatusStoreNotMatchRule},
		{name: "move to external store disabled", target: 4, want: plan.StatusStoreNotMatchRule},
		{name: "move to external store enabled", target: 4, allowMove: true, want: plan.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			safeguard := NewPlacementLeaderSafeguardWithFit("", conf, cluster.GetBasicCluster(), manager, region,
				cluster.GetStore(2), fit, tc.allowMove)
			require.Equal(t, tc.want, safeguard.Target(conf, cluster.GetStore(tc.target)).StatusCode)
		})
	}
}

func TestRuleLeaderFitFilterPreservesHealthyPeers(t *testing.T) {
	re := require.New(t)
	conf := mockconfig.NewTestOptions()
	cluster := mockcluster.NewCluster(t.Context(), conf)
	cluster.SetEnablePlacementRules(true)
	cluster.AddLabelsStore(1, 1, map[string]string{"store": "original"})
	cluster.AddLabelsStore(2, 1, map[string]string{"store": "target"})
	cluster.AddLabelsStore(3, 1, map[string]string{"store": "other"})
	manager := cluster.GetRuleManager()
	re.NoError(manager.SetGroupBundle(placement.GroupBundle{
		ID: placement.DefaultGroupID,
		Rules: []*placement.Rule{
			{
				ID: "leader", Role: placement.Leader, Count: 1,
				LabelConstraints: []placement.LabelConstraint{{Key: "store", Op: placement.In, Values: []string{"original", "target"}}},
			},
			{
				ID: "first-follower", Index: 1, Role: placement.Follower, Count: 1,
				LabelConstraints: []placement.LabelConstraint{{Key: "store", Op: placement.In, Values: []string{"target", "other"}}},
			},
			{ID: "second-follower", Index: 2, Role: placement.Follower, Count: 1},
		},
	}))
	peers := []*metapb.Peer{{Id: 1, StoreId: 1}, {Id: 2, StoreId: 2}, {Id: 3, StoreId: 3}}
	baseRegion := core.NewRegionInfo(&metapb.Region{Id: 1, Peers: peers}, peers[0])
	otherStore := cluster.GetStore(3)
	for _, tc := range []struct {
		name         string
		storeOption  core.StoreCreateOption
		regionOption core.RegionCreateOption
		want         plan.StatusCode
	}{
		{name: "healthy", want: plan.StatusOK},
		{name: "removing", storeOption: core.SetStoreState(metapb.StoreState_Offline, false), want: plan.StatusStoreNotMatchRule},
		{name: "disconnected", storeOption: core.SetLastHeartbeatTS(time.Now().Add(-time.Minute)), want: plan.StatusStoreNotMatchRule},
		{name: "down", regionOption: core.WithDownPeers([]*pdpb.PeerStats{{Peer: peers[2]}}), want: plan.StatusStoreNotMatchRule},
		{name: "pending", regionOption: core.WithPendingPeers(peers[2:]), want: plan.StatusStoreNotMatchRule},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			if tc.storeOption != nil {
				cluster.PutStore(otherStore.Clone(tc.storeOption))
				defer cluster.PutStore(otherStore)
			}
			region := baseRegion
			if tc.regionOption != nil {
				region = region.Clone(tc.regionOption)
			}
			fit := manager.FitRegionWithoutCache(cluster, region)
			re.True(fit.IsSatisfied())
			re.Equal(peers[1:2], fit.RuleFits[1].Peers)
			newFit := manager.FitRegionWithoutCache(cluster, region.Clone(core.WithLeader(peers[1])))
			re.True(newFit.IsSatisfied())
			re.Equal(peers[2:], newFit.RuleFits[1].Peers)

			safeguard := NewPlacementLeaderSafeguardWithFit("", conf, cluster.GetBasicCluster(), manager, region,
				cluster.GetStore(1), fit, false)
			re.Equal(tc.want, safeguard.Target(conf, cluster.GetStore(2)).StatusCode)
		})
	}
}

func TestRuleLeaderFitFilterWithStaleCachedWitnessScore(t *testing.T) {
	re := require.New(t)
	conf := mockconfig.NewTestOptions()
	cluster := mockcluster.NewCluster(t.Context(), conf)
	cluster.SetEnablePlacementRules(true)
	cluster.SetEnableWitness(true)
	cluster.SetPlacementRulesCacheEnabled(true)
	cluster.AddLeaderStore(1, 1)
	cluster.AddLeaderStore(2, 1)
	cluster.AddWitnessStore(3, 2)
	manager := cluster.GetRuleManager()
	re.NoError(manager.SetGroupBundle(placement.GroupBundle{
		ID: placement.DefaultGroupID,
		Rules: []*placement.Rule{
			{ID: "leader", Role: placement.Leader, Count: 1},
			{ID: "follower", Index: 1, Role: placement.Follower, Count: 1},
			{ID: "witness", Index: 2, Role: placement.Follower, Count: 1, IsWitness: true},
		},
	}))
	peers := []*metapb.Peer{{Id: 1, StoreId: 1}, {Id: 2, StoreId: 2}, {Id: 3, StoreId: 3, IsWitness: true}}
	region := core.NewRegionInfo(&metapb.Region{Id: 1, Peers: peers, RegionEpoch: &metapb.RegionEpoch{}}, peers[0])
	cluster.PutRegion(region)
	fit := manager.FitRegion(cluster, region)
	re.True(fit.IsSatisfied())
	manager.SetRegionFitCache(cluster, region, fit)
	for range 12 {
		fit = manager.FitRegion(cluster, region)
	}
	re.Equal(2, fit.RuleFits[2].WitnessScore)

	cluster.UpdateWitnessCount(3, 9)
	re.Same(fit, manager.FitRegion(cluster, region))
	re.Equal(9, manager.FitRegionWithoutCache(cluster, region).RuleFits[2].WitnessScore)
	safeguard := NewPlacementLeaderSafeguardWithFit("", conf, cluster.GetBasicCluster(), manager, region,
		cluster.GetStore(1), fit, false)
	re.Equal(plan.StatusOK, safeguard.Target(conf, cluster.GetStore(2)).StatusCode)
}

func TestSendStateFilter(t *testing.T) {
	re := require.New(t)
	store := core.NewStoreInfoWithLabel(1, map[string]string{}).Clone(core.SetStoreLimit(storelimit.NewSlidingWindows()))
	region := core.NewTestRegionInfo(1, 1, []byte(""), []byte(""))
	snapshotFilter := NewSnapshotSendFilter([]*core.StoreInfo{store}, constant.Medium)
	re.NotNil(SelectOneRegion([]*core.RegionInfo{region}, nil, snapshotFilter))
	re.True(store.GetStoreLimit().Take(1000, storelimit.SendSnapshot, constant.Medium))
	re.True(store.GetStoreLimit().Take(1000, storelimit.SendSnapshot, constant.Medium))
	snapshotFilter = NewSnapshotSendFilter([]*core.StoreInfo{store}, constant.Medium)
	re.Nil(SelectOneRegion([]*core.RegionInfo{region}, nil, snapshotFilter))
}

func TestStoreStateFilter(t *testing.T) {
	re := require.New(t)
	filters := []Filter{
		&StoreStateFilter{TransferLeader: true},
		&StoreStateFilter{MoveRegion: true},
		&StoreStateFilter{TransferLeader: true, MoveRegion: true},
		&StoreStateFilter{MoveRegion: true, AllowTemporaryStates: true},
		&StoreStateFilter{TransferLeader: true, AllowTemporaryStates: true},
		&StoreStateFilter{TransferLeader: true, OperatorLevel: constant.Urgent},
	}
	opt := mockconfig.NewTestOptions()
	store := core.NewStoreInfoWithLabel(1, map[string]string{})

	type testCase struct {
		filterIdx int
		sourceRes plan.StatusCode
		targetRes plan.StatusCode
	}

	check := func(store *core.StoreInfo, testCases []testCase) {
		for _, testCase := range testCases {
			re.Equal(testCase.sourceRes, filters[testCase.filterIdx].Source(opt, store).StatusCode)
			re.Equal(testCase.targetRes, filters[testCase.filterIdx].Target(opt, store).StatusCode)
		}
	}

	store = store.Clone(core.SetLastHeartbeatTS(time.Now()))
	testCases := []testCase{
		{2, plan.StatusOK, plan.StatusOK},
	}
	check(store, testCases)

	limiter := storelimit.NewStoreRateLimit(0.000001)
	limitedStore := store.Clone(core.SetStoreLimit(limiter))
	// Selection observes the budget without reserving it.
	for range 2 {
		check(limitedStore, []testCase{{0, plan.StatusOK, plan.StatusOK}})
	}
	re.True(limiter.Take(storelimit.RegionInfluence[storelimit.TransferLeaderIn], storelimit.TransferLeaderIn, constant.Medium))
	check(limitedStore, []testCase{
		{0, plan.StatusOK, plan.StatusStoreTransferLeaderInLimitThrottled},
		{1, plan.StatusOK, plan.StatusOK},
		{2, plan.StatusOK, plan.StatusStoreTransferLeaderInLimitThrottled},
		{4, plan.StatusOK, plan.StatusOK},
		{5, plan.StatusOK, plan.StatusStoreTransferLeaderInLimitThrottled},
	})
	re.Equal("store-state-exceed-transfer-leader-in-limit-filter", filters[0].Type().String())

	// Disconnected
	store = store.Clone(core.SetLastHeartbeatTS(time.Now().Add(-5 * time.Minute)))
	testCases = []testCase{
		{0, plan.StatusStoreDisconnected, plan.StatusStoreDisconnected},
		{1, plan.StatusOK, plan.StatusStoreDisconnected},
		{2, plan.StatusStoreDisconnected, plan.StatusStoreDisconnected},
		{3, plan.StatusOK, plan.StatusOK},
	}
	check(store, testCases)

	// Busy
	store = store.Clone(core.SetLastHeartbeatTS(time.Now())).
		Clone(core.SetStoreStats(&pdpb.StoreStats{IsBusy: true}))
	testCases = []testCase{
		{0, plan.StatusOK, plan.StatusStoreBusy},
		{1, plan.StatusStoreBusy, plan.StatusStoreBusy},
		{2, plan.StatusStoreBusy, plan.StatusStoreBusy},
		{3, plan.StatusOK, plan.StatusOK},
	}
	check(store, testCases)

	// Removed
	store = store.Clone(core.SetStoreState(metapb.StoreState_Tombstone))
	testCases = []testCase{
		{0, plan.StatusStoreRemoved, plan.StatusStoreRemoved},
		{1, plan.StatusStoreBusy, plan.StatusStoreRemoved},
		{2, plan.StatusStoreRemoved, plan.StatusStoreRemoved},
		{3, plan.StatusOK, plan.StatusStoreRemoved},
	}
	check(store, testCases)
}

func TestHotRegionEvictedTargetFilter(t *testing.T) {
	re := require.New(t)
	filter := NewHotRegionEvictedTargetFilter("")
	opt := mockconfig.NewTestOptions()

	testCases := []struct {
		name      string
		store     *core.StoreInfo
		targetRes plan.StatusCode
	}{
		{name: "normal", store: core.NewStoreInfoWithLabel(1, map[string]string{}), targetRes: plan.StatusOK},
		{name: "slow-store", store: core.NewStoreInfoWithLabel(1, map[string]string{}).Clone(core.SlowStoreEvicted()), targetRes: plan.StatusStoreRejectLeader},
		{name: "stopping-store", store: core.NewStoreInfoWithLabel(1, map[string]string{}).Clone(core.StoppingStoreEvicted()), targetRes: plan.StatusStoreRejectLeader},
		{name: "slow-trend", store: core.NewStoreInfoWithLabel(1, map[string]string{}).Clone(core.SlowTrendEvicted()), targetRes: plan.StatusStoreRejectLeader},
	}

	for _, testCase := range testCases {
		re.Equal(plan.StatusOK, filter.Source(opt, testCase.store).StatusCode, testCase.name)
		re.Equal(testCase.targetRes, filter.Target(opt, testCase.store).StatusCode, testCase.name)
	}
}

func TestStoreStateFilterReason(t *testing.T) {
	re := require.New(t)
	filters := []Filter{
		&StoreStateFilter{TransferLeader: true},
		&StoreStateFilter{MoveRegion: true},
		&StoreStateFilter{TransferLeader: true, MoveRegion: true},
		&StoreStateFilter{MoveRegion: true, AllowTemporaryStates: true},
	}
	opt := mockconfig.NewTestOptions()
	store := core.NewStoreInfoWithLabel(1, map[string]string{})

	type testCase struct {
		filterIdx    int
		sourceReason string
		targetReason string
	}

	check := func(store *core.StoreInfo, testCases []testCase) {
		for _, testCase := range testCases {
			filters[testCase.filterIdx].Source(opt, store)
			re.Equal(testCase.sourceReason, filters[testCase.filterIdx].(*StoreStateFilter).Reason.String())
			filters[testCase.filterIdx].Source(opt, store)
			re.Equal(testCase.targetReason, filters[testCase.filterIdx].(*StoreStateFilter).Reason.String())
		}
	}

	// No reason caught
	store = store.Clone(core.SetLastHeartbeatTS(time.Now()))
	testCases := []testCase{
		{2, "store-state-ok-filter", "store-state-ok-filter"},
	}
	check(store, testCases)

	// Disconnected
	store = store.Clone(core.SetLastHeartbeatTS(time.Now().Add(-5 * time.Minute)))
	testCases = []testCase{
		{0, "store-state-disconnect-filter", "store-state-disconnect-filter"},
		{1, "store-state-ok-filter", "store-state-ok-filter"},
		{2, "store-state-disconnect-filter", "store-state-disconnect-filter"},
		{3, "store-state-ok-filter", "store-state-ok-filter"},
	}
	check(store, testCases)

	// Busy
	store = store.Clone(core.SetLastHeartbeatTS(time.Now())).
		Clone(core.SetStoreStats(&pdpb.StoreStats{IsBusy: true}))
	testCases = []testCase{
		{0, "store-state-ok-filter", "store-state-ok-filter"},
		{1, "store-state-busy-filter", "store-state-busy-filter"},
		{2, "store-state-busy-filter", "store-state-busy-filter"},
		{3, "store-state-ok-filter", "store-state-ok-filter"},
	}
	check(store, testCases)
}

func TestIsolationFilter(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	testCluster := mockcluster.NewCluster(ctx, opt)
	testCluster.SetLocationLabels([]string{"zone", "rack", "host"})
	allStores := []struct {
		storeID     uint64
		regionCount int
		labels      map[string]string
	}{
		{1, 1, map[string]string{"zone": "z1", "rack": "r1", "host": "h1"}},
		{2, 1, map[string]string{"zone": "z1", "rack": "r1", "host": "h1"}},
		{3, 1, map[string]string{"zone": "z1", "rack": "r1", "host": "h2"}},
		{4, 1, map[string]string{"zone": "z1", "rack": "r2", "host": "h1"}},
		{5, 1, map[string]string{"zone": "z1", "rack": "r3", "host": "h1"}},
		{6, 1, map[string]string{"zone": "z2", "rack": "r1", "host": "h1"}},
		{7, 1, map[string]string{"zone": "z3", "rack": "r3", "host": "h1"}},
	}
	for _, store := range allStores {
		testCluster.AddLabelsStore(store.storeID, store.regionCount, store.labels)
	}

	testCases := []struct {
		region         *core.RegionInfo
		isolationLevel string
		sourceRes      []plan.StatusCode
		targetRes      []plan.StatusCode
	}{
		{
			core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
				{Id: 1, StoreId: 1},
				{Id: 2, StoreId: 6},
			}}, &metapb.Peer{StoreId: 1, Id: 1}),
			"zone",
			[]plan.StatusCode{plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK},
			[]plan.StatusCode{plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusOK},
		},
		{
			core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
				{Id: 1, StoreId: 1},
				{Id: 2, StoreId: 4},
				{Id: 3, StoreId: 7},
			}}, &metapb.Peer{StoreId: 1, Id: 1}),
			"rack",
			[]plan.StatusCode{plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK},
			[]plan.StatusCode{plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusOK, plan.StatusOK, plan.StatusStoreNotMatchIsolation},
		},
		{
			core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
				{Id: 1, StoreId: 1},
				{Id: 2, StoreId: 4},
				{Id: 3, StoreId: 6},
			}}, &metapb.Peer{StoreId: 1, Id: 1}),
			"host",
			[]plan.StatusCode{plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK, plan.StatusOK},
			[]plan.StatusCode{plan.StatusStoreNotMatchIsolation, plan.StatusStoreNotMatchIsolation, plan.StatusOK, plan.StatusStoreNotMatchIsolation, plan.StatusOK, plan.StatusStoreNotMatchIsolation, plan.StatusOK},
		},
	}

	for _, testCase := range testCases {
		filter := NewIsolationFilter("", testCase.isolationLevel, testCluster.GetLocationLabels(), testCluster.GetRegionStores(testCase.region))
		for idx, store := range allStores {
			re.Equal(testCase.sourceRes[idx], filter.Source(testCluster.GetSharedConfig(), testCluster.GetStore(store.storeID)).StatusCode)
			re.Equal(testCase.targetRes[idx], filter.Target(testCluster.GetSharedConfig(), testCluster.GetStore(store.storeID)).StatusCode)
		}
	}
}

func TestIsolationFilterCaseInsensitive(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	testCluster := mockcluster.NewCluster(ctx, opt)
	testCluster.SetLocationLabels([]string{"zone", "host"})
	testCluster.AddLabelsStore(1, 1, map[string]string{"zone": "Z1", "host": "h1"})
	testCluster.AddLabelsStore(2, 1, map[string]string{"zone": "z1", "host": "h2"})
	testCluster.AddLabelsStore(3, 1, map[string]string{"zone": "z2", "host": "H1"})
	testCluster.AddLabelsStore(4, 1, map[string]string{"zone": "z2", "host": "h2"})
	testCluster.AddLabelsStore(5, 1, map[string]string{"zone": "Z2", "host": "h1"})

	regionStores := []*core.StoreInfo{testCluster.GetStore(1)}
	conf := testCluster.GetSharedConfig()
	zoneFilter := NewIsolationFilter("", "zone", testCluster.GetLocationLabels(), regionStores)
	re.False(zoneFilter.Target(conf, testCluster.GetStore(2)).IsOK())
	re.True(zoneFilter.Target(conf, testCluster.GetStore(3)).IsOK())

	regionStores = []*core.StoreInfo{testCluster.GetStore(3)}
	hostFilter := NewIsolationFilter("", "host", testCluster.GetLocationLabels(), regionStores)
	re.False(hostFilter.Target(conf, testCluster.GetStore(5)).IsOK())
	re.True(hostFilter.Target(conf, testCluster.GetStore(4)).IsOK())
}

func TestPlacementGuard(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	opt.SetPlacementRuleEnabled(false)
	testCluster := mockcluster.NewCluster(ctx, opt)
	testCluster.SetLocationLabels([]string{"zone"})
	testCluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1"})
	testCluster.AddLabelsStore(2, 1, map[string]string{"zone": "z1"})
	testCluster.AddLabelsStore(3, 1, map[string]string{"zone": "z2"})
	testCluster.AddLabelsStore(4, 1, map[string]string{"zone": "z2"})
	testCluster.AddLabelsStore(5, 1, map[string]string{"zone": "z3"})
	region := core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
		{StoreId: 1, Id: 1},
		{StoreId: 3, Id: 3},
		{StoreId: 5, Id: 5},
	}}, &metapb.Peer{StoreId: 1, Id: 1})
	store := testCluster.GetStore(1)

	re.IsType(NewLocationSafeguard("", []string{"zone"}, testCluster.GetRegionStores(region), store),
		NewPlacementSafeguard("", testCluster.GetSharedConfig(), testCluster.GetBasicCluster(), testCluster.GetRuleManager(), region, store, nil))
	testCluster.SetEnablePlacementRules(true)
	re.IsType(newRuleFitFilter("", testCluster.GetBasicCluster(), testCluster.GetRuleManager(), region, nil, 1),
		NewPlacementSafeguard("", testCluster.GetSharedConfig(), testCluster.GetBasicCluster(), testCluster.GetRuleManager(), region, store, nil))
}

func TestSpecialUseFilter(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	testCluster := mockcluster.NewCluster(ctx, opt)

	testCases := []struct {
		label     map[string]string
		allowUse  []string
		sourceRes plan.StatusCode
		targetRes plan.StatusCode
	}{
		{nil, []string{""}, plan.StatusOK, plan.StatusOK},
		{map[string]string{SpecialUseKey: SpecialUseHotRegion}, []string{""}, plan.StatusStoreNotMatchRule, plan.StatusStoreNotMatchRule},
		{map[string]string{SpecialUseKey: SpecialUseReserved}, []string{""}, plan.StatusStoreNotMatchRule, plan.StatusStoreNotMatchRule},
		{map[string]string{SpecialUseKey: SpecialUseReserved}, []string{SpecialUseReserved}, plan.StatusOK, plan.StatusOK},
		{map[string]string{core.EngineKey: core.EngineTiFlash}, []string{""}, plan.StatusOK, plan.StatusOK},
		{map[string]string{core.EngineKey: core.EngineTiKV}, []string{""}, plan.StatusOK, plan.StatusOK},
	}
	for _, testCase := range testCases {
		store := core.NewStoreInfoWithLabel(1, testCase.label)
		store = store.Clone(core.SetStoreStats(&pdpb.StoreStats{StoreId: 1, Capacity: 100 * units.GiB, Available: 100 * units.GiB}))
		filter := NewSpecialUseFilter("", testCase.allowUse...)
		re.Equal(testCase.sourceRes, filter.Source(testCluster.GetSharedConfig(), store).StatusCode)
		re.Equal(testCase.targetRes, filter.Target(testCluster.GetSharedConfig(), store).StatusCode)
	}
}

func TestSpecialEngine(t *testing.T) {
	re := require.New(t)
	tiflash := core.NewStoreInfoWithLabel(1, map[string]string{core.EngineKey: core.EngineTiFlash})
	tikv := core.NewStoreInfoWithLabel(2, map[string]string{core.EngineKey: core.EngineTiKV})
	re.True(SpecialEngines.MatchStore(tiflash))
	re.False(SpecialEngines.MatchStore(tikv))
	re.True(NotSpecialEngines.MatchStore(tikv))
	re.False(NotSpecialEngines.MatchStore(tiflash))
}

func BenchmarkCloneRegionTest(b *testing.B) {
	epoch := &metapb.RegionEpoch{
		ConfVer: 1,
		Version: 1,
	}
	region := core.NewRegionInfo(
		&metapb.Region{
			Id:       4,
			StartKey: []byte("x"),
			EndKey:   []byte(""),
			Peers: []*metapb.Peer{
				{Id: 108, StoreId: 4},
			},
			RegionEpoch: epoch,
		},
		&metapb.Peer{Id: 108, StoreId: 4},
		core.SetApproximateSize(50),
		core.SetApproximateKeys(20),
	)

	for b.Loop() {
		_ = createRegionForRuleFit(region.GetStartKey(), region.GetEndKey(), region.GetPeers(), region.GetLeader())
	}
}
