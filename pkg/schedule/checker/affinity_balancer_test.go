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
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/codec"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
)

const balanceTestTable = "_tidb_pt_100"

func (f *affinityBalanceTest) snapshot() *affinity.BalanceSnapshot {
	return f.affinityManager.GetBalanceSnapshot(affinity.TableID(balanceTestGroupID(balanceTestTable)), f.affinityManager.GetBalanceCounts())
}

func (f *affinityBalanceTest) step() bool {
	f.tb.Helper()
	id := affinity.TableID(balanceTestGroupID(balanceTestTable))
	written, err := newAffinityBalancer(f.AffinityChecker).step(f.tb.Context(), id, f.affinityManager.GetBalanceCounts())
	require.NoError(f.tb, err)
	return written
}

func (f *affinityBalanceTest) settle(t *testing.T) {
	f.tb.Helper()
	re := require.New(f.tb)
	for _, region := range f.GetRegions() {
		_, aligned := f.affinityManager.GetRegionAffinityGroupState(region)
		if !aligned {
			ops := f.Check(region)
			re.Len(ops, 1)
			moved := applyLearnerOperator(t, f.Cluster, ops[0])
			re.Equal(region.GetLearners(), moved.GetLearners())
			re.True(f.ruleManager.FitRegionWithoutCache(f.Cluster, moved).IsSatisfied())
			f.affinityManager.GetAndCacheRegionAffinityGroupState(moved)
		}
	}
	for _, group := range f.snapshot().Groups {
		re.Equal(affinity.PhaseStable, group.Phase)
	}
	freshUntil := time.Now().Add(20 * time.Second)
	for _, store := range f.GetStores() {
		re.True(store.GetLastHeartbeatTS().After(freshUntil), "store %d lost its future heartbeat", store.GetID())
	}
}

func (f *affinityBalanceTest) score() [2]int {
	counts := f.affinityManager.GetBalanceCounts()
	var score [2]int
	for i, loads := range []map[uint64]int{counts.Voter, counts.Leader} {
		for _, load := range loads {
			score[i] += load * load
		}
	}
	return score
}

func TestAffinityBalanceConvergence(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		stores, groups, size int
		voters               []uint64
		want                 [2]int
	}{
		{name: "capacity expansion around a fixed group", stores: 4, groups: 12, size: 2, voters: []uint64{1, 2, 3}, want: [2]int{324, 36}},
		{name: "120 partitions across 300 stores", stores: 300, groups: 120, size: 1, voters: []uint64{1, 61, 121}, want: [2]int{480, 240}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			f := newAffinityBalanceTestWithFastStoreScan(t, uint64(tc.stores))
			if tc.stores == 300 {
				for i := range tc.stores {
					f.SetStoreLabel(uint64(i+1), map[string]string{"zone": strconv.Itoa(i / 60)})
				}
				f.setRules(
					&placement.Rule{ID: "leader", Index: 1, Override: true, Role: placement.Leader, Count: 1, LocationLabels: []string{"zone"},
						LabelConstraints: []placement.LabelConstraint{{Key: "zone", Op: placement.In, Values: []string{"0"}}}},
					&placement.Rule{ID: "voter", Index: 2, Role: placement.Voter, Count: 2, LocationLabels: []string{"zone"}},
				)
			}
			ids := f.seedRegions("100", 1, tc.size, tc.voters, slices.Repeat([]uint64{1}, tc.groups)...)
			f.waitForStoreScan(ids[0])
			f.policy(affinity.BalancePolicyFixed, ids[0])
			fixed := f.snapshot().Group(ids[0]).Group
			re.True(f.step())
			re.Equal(tc.want, f.score())
			f.settle(t)
			re.False(f.step())
			re.Equal(fixed, f.snapshot().Group(ids[0]).Group)
			if tc.stores == 4 {
				for _, id := range []uint64{5, 6} {
					f.AddRegionStore(id, 10)
					f.SetStoreUp(id)
					f.SetStoreLastHeartbeatInterval(id, -time.Hour)
				}
				re.True(f.step())
				re.Equal([2]int{216, 24}, f.score())
				f.settle(t)
				re.False(f.step())
				re.Equal(fixed, f.snapshot().Group(ids[0]).Group)
			}
		})
	}
}

func TestAffinityBalancerPartitionsOnly(t *testing.T) {
	re := require.New(t)
	f := newAffinityBalanceTestWithFastStoreScan(t, 3)
	ids := f.seed("100", 1, 1, 1, 1)
	f.seed("200", 4, 1, 1, 1)
	f.waitForStoreScan(ids[0])
	unpartitioned := []string{"custom", balanceTestGroupID("_tidb_t_100")}
	for _, id := range unpartitioned {
		re.NoError(createAffinityGroupForTest(f.affinityManager, &affinity.Group{
			ID: id, LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 3},
		}))
	}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() { f.RunBalancer(ctx) })
	defer func() {
		cancel()
		wg.Wait()
	}()
	re.Eventually(func() bool { return f.score() == [2]int{192, 24} }, 10*time.Second, 10*time.Millisecond)
	f.settle(t)
	for _, id := range unpartitioned {
		re.Equal(uint64(1), f.affinityManager.GetAffinityGroupState(id).LeaderStoreID)
	}
	re.Len(f.affinityManager.GetEligibleBalanceTables(), 2)
}

type balanceTestTargetWriter func(context.Context, []affinity.GroupTarget) (affinity.GroupTargetsResponse, error)

func (write balanceTestTargetWriter) WriteGroupTargets(ctx context.Context, targets []affinity.GroupTarget) (affinity.GroupTargetsResponse, error) {
	return write(ctx, targets)
}

func TestAffinityBalancerPartialWriteAcrossTables(t *testing.T) {
	re := require.New(t)
	f := newAffinityBalanceTestWithFastStoreScan(t, 3)
	first := f.seed("100", 1, 1, 1, 1, 1)
	second := f.seed("200", 5, 1, 1)
	f.waitForStoreScan(first[0])

	var writes [][]affinity.GroupTarget
	f.affinityManager.SetTargetWriter(balanceTestTargetWriter(func(_ context.Context, targets []affinity.GroupTarget) (affinity.GroupTargetsResponse, error) {
		writes = append(writes, targets)
		if len(writes) == 1 {
			re.Len(targets, 2)
			// PD confirms the first target before the second write fails.
			return affinity.GroupTargetsResponse{WrittenGroupIDs: []string{targets[0].Expected.ID}}, errors.New("second target write failed")
		}
		re.Len(targets, 1)
		return affinity.GroupTargetsResponse{WrittenGroupIDs: []string{targets[0].Expected.ID}}, nil
	}))

	failures := affinityBalancePlanCounters[affinityBalanceError]
	before := testutil.ToFloat64(failures)
	re.True(newAffinityBalancer(f.AffinityChecker).balance(t.Context()))
	re.Equal(before+1, testutil.ToFloat64(failures))
	re.Len(writes, 2)
	re.Equal(first[0], writes[0][0].Expected.ID)
	re.Equal(uint64(2), writes[0][0].LeaderStoreID)
	re.Equal(first[1], writes[0][1].Expected.ID)
	re.Equal(uint64(3), writes[0][1].LeaderStoreID)
	// Store 2 gains the confirmed leader. Counting both moves or neither
	// would leave stores 2 and 3 tied, and the lower ID would win.
	re.Equal(second[0], writes[1][0].Expected.ID)
	re.Equal(uint64(3), writes[1][0].LeaderStoreID)
}

func TestAffinityBalanceStoreAndGroupGates(t *testing.T) {
	for _, condition := range []string{
		"busy", "low space", "offline", "store limit", "special use", "preparing special use busy",
		"serving special use busy", "schedule denied", "preparing", "pending",
	} {
		t.Run(condition, func(t *testing.T) {
			re := require.New(t)
			f := newAffinityBalanceTest(t, 4)
			ids := f.seed("100", 1, 1, 2)
			f.policy(affinity.BalancePolicyFixed, ids[1])
			region := f.GetRegion(1)
			store := uint64(4)
			switch condition {
			case "offline":
				f.SetStoreOffline(store)
			case "preparing special use busy", "serving special use busy":
				if condition == "preparing special use busy" {
					f.PutStore(f.GetStore(store).Clone(core.SetNodeState(metapb.NodeState_Preparing)))
				}
				f.blockStore(store, "special use")
				f.SetStoreBusy(store, true)
			case "schedule denied":
				re.NoError(f.GetRegionLabeler().SetLabelRule(&labeler.LabelRule{
					ID: "deny", Labels: []labeler.RegionLabel{{Key: "schedule", Value: "deny"}}, RuleType: "key-range",
					Data: []any{map[string]any{"start_key": hex.EncodeToString(region.GetStartKey()), "end_key": hex.EncodeToString(region.GetEndKey())}},
				}))
			case "preparing":
				_, err := f.affinityManager.UpdateAffinityGroupPeers(ids[0], 3, []uint64{1, 2, 3})
				re.NoError(err)
				re.Equal(affinity.PhasePreparing, f.snapshot().Group(ids[0]).Phase)
			case "pending":
				f.PutRegion(region.Clone(core.WithPendingPeers([]*metapb.Peer{region.GetStorePeer(2)})))
			default:
				f.blockStore(store, condition)
			}
			before := f.snapshot()
			blocked := testutil.ToFloat64(affinityBalancePlanCounters[affinityBalanceBlocked])
			noImprovement := testutil.ToFloat64(affinityBalancePlanCounters[affinityBalanceNoImprovement])
			re.False(f.step())
			re.Equal(before.Groups, f.snapshot().Groups)
			switch condition {
			case "busy", "store limit", "preparing special use busy", "schedule denied", "preparing", "pending":
				re.Equal(blocked+1, testutil.ToFloat64(affinityBalancePlanCounters[affinityBalanceBlocked]))
			case "serving special use busy":
				re.Equal(blocked, testutil.ToFloat64(affinityBalancePlanCounters[affinityBalanceBlocked]))
				re.Equal(noImprovement+1, testutil.ToFloat64(affinityBalancePlanCounters[affinityBalanceNoImprovement]))
			}
			if condition == "preparing" {
				f.settle(t)
				re.True(f.step())
				re.Contains(f.snapshot().Group(ids[0]).VoterStoreIDs, store)
			}
		})
	}
}

func TestAffinityBalanceWriteGates(t *testing.T) {
	for _, gate := range []string{"creating", "revision", "pause", "limit", "cancellation"} {
		t.Run(gate, func(t *testing.T) {
			re := require.New(t)
			f := newAffinityBalanceTest(t, 4)
			f.seed("100", 1, 1, 1)
			before, revision := f.snapshot(), f.ruleManager.GetRevision()
			targets, _ := f.planBalanceTargets(t.Context(), before)
			re.NotEmpty(targets)
			ctx := t.Context()
			switch gate {
			case "creating":
				id := balanceTestGroupID(balanceTestTable + "_p3")
				re.NoError(f.affinityManager.CreateAffinityGroups([]affinity.GroupKeyRanges{{GroupID: id}}))
				counter := affinityBalancePlanCounters[affinityBalanceCreating]
				initial := testutil.ToFloat64(counter)
				re.False(f.step())
				re.Equal(initial+1, testutil.ToFloat64(counter))
				for _, group := range before.Groups {
					re.Equal(group.Group, f.snapshot().Group(group.ID).Group)
				}
				return
			case "revision":
				rule := f.ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
				rule.LocationLabels = []string{"zone"}
				f.setRules(rule)
				re.Greater(f.ruleManager.GetRevision(), revision)
			case "pause":
				f.PauseOrResume(60)
			case "limit":
				f.SetAffinityScheduleLimit(0)
			case "cancellation":
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = canceled
			}
			written, _, err := f.commitBalancePlan(ctx, before, targets, revision)
			if gate == "cancellation" {
				re.ErrorIs(err, context.Canceled)
			} else {
				re.NoError(err)
			}
			re.Empty(written)
			re.Equal(before.Groups, f.snapshot().Groups)
		})
	}
}

func TestAffinityBalanceLeaderPath(t *testing.T) {
	for _, gate := range []string{"available", "evict-leader", "fixed", "no live Region"} {
		t.Run(gate, func(t *testing.T) {
			re := require.New(t)
			f := newAffinityBalanceTest(t, 4, "a", "b", "c", "d")
			rule := f.ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
			rule.Count = 2
			f.setRules(rule)
			// Leader loads 2, 1, 0 need a transfer through store 2.
			// Fixed groups contribute voters and leave no improving voter swap.
			for i, voters := range [][]uint64{{1, 2}, {1, 2}, {2, 3}, {3, 4}, {3, 4}, {1, 4}} {
				id := balanceTestGroupID(fmt.Sprintf("%s_p%d", balanceTestTable, i+1))
				f.group(id, uint64(i+1), []uint64{1, 1, 2, 4, 4, 4}[i], voters, strconv.Itoa(i), strconv.Itoa(i+1))
				if i >= 3 || gate == "fixed" && i == 2 {
					f.policy(affinity.BalancePolicyFixed, id)
				}
			}
			if gate == "evict-leader" {
				f.blockStore(3, gate)
			}
			if gate == "no live Region" {
				snapshot := f.snapshot()
				id := balanceTestGroupID(balanceTestTable + "_p3")
				re.Equal(affinity.PhaseStable, snapshot.Group(id).Phase)
				f.RemoveRegion(f.GetRegion(3))
				fits, status := f.balanceRegionFits(t.Context(), snapshot.Group(id), snapshot.Ranges[id])
				re.Equal(balanceUnready, status)
				re.Empty(fits)
				f.affinityManager.InvalidCache(3)
			}
			before := f.snapshot()
			if gate == "available" {
				re.True(f.step())
				re.Equal(map[uint64]int{1: 1, 2: 1, 3: 1, 4: 3}, f.affinityManager.GetBalanceCounts().Leader)
			} else {
				blocked := affinityBalancePlanCounters[affinityBalanceBlocked]
				initial := testutil.ToFloat64(blocked)
				re.False(f.step())
				re.Equal(before.Groups, f.snapshot().Groups)
				if gate == "no live Region" {
					id := balanceTestGroupID(balanceTestTable + "_p3")
					re.Equal(affinity.PhasePreparing, before.Group(id).Phase)
					re.Equal(initial+1, testutil.ToFloat64(blocked))
				}
			}
			for _, group := range before.Groups {
				re.Equal(group.VoterStoreIDs, f.snapshot().Group(group.ID).VoterStoreIDs)
			}
		})
	}
}

func TestAffinityBalanceLeaderBudget(t *testing.T) {
	// The improving edge is just beyond the path budget.
	re := require.New(t)
	p := balanceSearch{ctx: t.Context(), leaderBudget: maxLeaderFitBudget}
	group := &balancePartition{target: affinity.Group{LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2}}, leaders: []uint64{2}}
	p.groups = []*balancePartition{
		{target: affinity.Group{LeaderStoreID: 1}, leaders: slices.Repeat([]uint64{1}, maxLeaderPathBudget)},
		group,
	}
	p.load.Leader = map[uint64]int{1: 2}
	pathBudget := maxLeaderPathBudget
	re.Equal(60_000, pathBudget)
	re.False(p.augmentLeaderPath(&pathBudget, 0))
	re.Zero(pathBudget)
	p.balanceLeaders()
	re.True(p.retry)
	re.Equal(maxLeaderFitBudget, p.leaderBudget)
	re.Equal(uint64(1), group.target.LeaderStoreID)

	t.Run("disconnected balanced component", func(t *testing.T) {
		re := require.New(t)
		p := balanceSearch{ctx: t.Context()}
		p.load.Leader = map[uint64]int{1: 3, 2: 3, 3: 2}
		p.groups = []*balancePartition{
			{target: affinity.Group{LeaderStoreID: 1}, leaders: []uint64{2}},
			{target: affinity.Group{LeaderStoreID: 2}, leaders: []uint64{1}},
			{target: affinity.Group{LeaderStoreID: 3}, leaders: []uint64{4}},
		}
		pathBudget := 3
		re.True(p.augmentLeaderPath(&pathBudget, 0))
		re.Equal(map[uint64]int{1: 3, 2: 3, 3: 1, 4: 1}, p.load.Leader)
		re.Equal(uint64(4), p.groups[2].target.LeaderStoreID)
	})
	t.Run("8192 seven-voter partitions with suffix skew", func(t *testing.T) {
		re := require.New(t)
		f := newAffinityBalanceTestWithFastStoreScan(t, 7)
		rule := f.ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
		rule.Count = 7
		f.setRules(rule)
		voters := []uint64{1, 2, 3, 4, 5, 6, 7}
		leaders := slices.Repeat([]uint64{1}, 8192)
		for i := range leaders[:5000] {
			leaders[i] = voters[1+i%6]
		}
		ids := f.seedPartitions("100", 200000, 1, 2, voters, leaders...)
		// Change the second Region's peer order so each group has two fits.
		for i := range leaders {
			region := f.GetRegion(uint64(2*i + 2))
			peers := region.GetPeers()
			ids := make([]uint64, len(peers))
			for j := range ids {
				ids[j] = peers[len(peers)-1-j].GetId()
			}
			f.PutRegion(region.Clone(core.WithNewPeerIDs(ids...), core.WithReplaceLeaderStore(leaders[i])))
		}
		f.waitForStoreScan(ids[0])
		snapshot := f.snapshot()
		re.Equal(3192, snapshot.Counts.Leader[1])
		for _, group := range snapshot.Groups {
			fits, status := f.balanceRegionFits(t.Context(), group, snapshot.Ranges[group.ID])
			re.Equal(balanceAllowed, status)
			re.Len(fits, 2)
		}
		targets, retry := f.planBalanceTargets(t.Context(), snapshot)
		re.False(retry)
		re.NotEmpty(targets)
		for _, target := range targets {
			original := snapshot.Group(target.ID)
			re.Equal(voters, target.VoterStoreIDs)
			snapshot.Counts.Leader[original.LeaderStoreID]--
			snapshot.Counts.Leader[target.LeaderStoreID]++
		}
		for _, id := range voters {
			re.GreaterOrEqual(snapshot.Counts.Leader[id], 1170)
			re.LessOrEqual(snapshot.Counts.Leader[id], 1171)
		}
	})
	t.Run("8192 nine-voter partitions with pinned prefix", func(t *testing.T) {
		re := require.New(t)
		f := newAffinityBalanceTestWithFastStoreScan(t, 9)
		f.SetStoreLabel(1, map[string]string{"region": "east"})
		rule := f.ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
		rule.Count = 9
		f.setRules(rule)
		voters := []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9}
		ids := f.seedPartitions("100", 200000, 1, 1, voters, slices.Repeat([]uint64{1}, 8192)...)
		last := balanceTestGroupID(balanceTestTable + "_p208191")
		end := hex.EncodeToString(f.GetRegion(8192).GetStartKey())
		f.setRules(
			&placement.Rule{ID: "east-leader", Index: 1, Override: true, EndKeyHex: end, Role: placement.Leader, Count: 1,
				LabelConstraints: []placement.LabelConstraint{{Key: "region", Op: placement.In, Values: []string{"east"}}}},
			&placement.Rule{ID: "voters", Index: 2, EndKeyHex: end, Role: placement.Voter, Count: 8},
		)
		f.waitForStoreScan(ids[0])
		snapshot := f.snapshot()
		re.Len(snapshot.Groups, 8192)
		re.Equal(last, snapshot.Groups[8191].ID)
		re.Equal(8192, snapshot.Counts.Leader[1])
		re.Zero(snapshot.Counts.Leader[2])
		targets, retry := f.planBalanceTargets(t.Context(), snapshot)
		re.True(retry)
		re.Empty(targets)
		re.True(f.step())
		re.Equal(uint64(2), f.snapshot().Group(last).LeaderStoreID)
		re.Equal(map[uint64]int{1: 8191, 2: 1}, f.affinityManager.GetBalanceCounts().Leader)
	})
}

func TestAffinityBalanceVoterBudget(t *testing.T) {
	re := require.New(t)
	f := newAffinityBalanceTest(t, 3)
	f.SetStoreLabel(1, map[string]string{"region": "primary"})
	f.setRules(
		&placement.Rule{ID: "leader", Index: 1, Override: true, Role: placement.Leader, Count: 1,
			LabelConstraints: []placement.LabelConstraint{{Key: "region", Op: placement.In, Values: []string{"primary"}}}},
		&placement.Rule{ID: "voter", Index: 2, Role: placement.Voter, Count: 1},
	)
	region := f.MockRegionInfo(1, 1, []uint64{2}, nil, nil)
	fit := f.ruleManager.FitRegionWithoutCache(f.Cluster, region)
	re.True(fit.IsSatisfied())
	group := affinity.Group{LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2}}
	partition := &balancePartition{
		original: &affinity.GroupState{Group: group}, target: group,
		regions: []balanceRegionFit{{region: region, fit: fit}},
	}
	p := balanceSearch{
		checker: f.AffinityChecker, ctx: t.Context(), budget: 2,
		load:   affinity.BalanceCounts{Voter: map[uint64]int{1: 4, 2: 3}, Leader: map[uint64]int{1: 4}},
		stores: []uint64{1, 2, 3}, groups: []*balancePartition{partition},
		storeAction: f.balanceStoreActionChecker(),
	}
	// Store 1 cannot move. Its share leaves one check for store 2.
	re.True(p.smoothVoters())
	re.Equal([]uint64{1, 3}, partition.target.VoterStoreIDs)
	re.Zero(p.budget)
}

func TestAffinityBalanceSQLPlacement(t *testing.T) {
	t.Run("primary region", func(t *testing.T) {
		re := require.New(t)
		f := newAffinityBalanceTestWithFastStoreScan(t, 5)
		for i, location := range [][2]string{{"east", "a"}, {"east", "a"}, {"east", "a"}, {"east", "b"}, {"west", "c"}} {
			f.SetStoreLabel(uint64(i+1), map[string]string{"region": location[0], "zone": location[1]})
		}
		// PRIMARY_REGION='east' and SURVIVAL_PREFERENCES='[region,zone]'.
		for i, region := range []string{"east", "east", "west"} {
			role := placement.Voter
			if i == 0 {
				role = placement.Leader
			}
			f.setRules(&placement.Rule{ID: fmt.Sprintf("replica-%d", i), Index: i + 1, Override: i == 0, Role: role, Count: 1,
				LocationLabels: []string{"region", "zone"}, LabelConstraints: []placement.LabelConstraint{{Key: "region", Op: placement.In, Values: []string{region}}}})
		}
		ids := f.seedRegions("100", 1, 1, []uint64{1, 4, 5}, 1, 1, 1, 1)
		f.waitForStoreScan(ids[0])
		re.True(f.step())
		re.Equal([2]int{38, 4}, f.score())
		f.settle(t)
	})
	t.Run("immovable primary store", func(t *testing.T) {
		re := require.New(t)
		f := newAffinityBalanceTestWithFastStoreScan(t, 32)
		for i, region := range append([]string{"e", "w", "p"}, slices.Repeat([]string{"n"}, 29)...) {
			f.SetStoreLabel(uint64(i+1), map[string]string{"region": region})
		}
		f.setRules(
			&placement.Rule{ID: "leader", Index: 1, Override: true, Role: placement.Leader, Count: 1,
				LabelConstraints: []placement.LabelConstraint{{Key: "region", Op: placement.In, Values: []string{"p"}}}},
			&placement.Rule{ID: "voters", Index: 2, Role: placement.Voter, Count: 2,
				LabelConstraints: []placement.LabelConstraint{{Key: "region", Op: placement.In, Values: []string{"p", "e", "w", "n"}}}},
		)
		ids := f.seedRegions("100", 1, 1, []uint64{1, 2, 3}, slices.Repeat([]uint64{3}, 4096)...)
		f.waitForStoreScan(ids[0])
		re.True(f.step())
		counts := f.affinityManager.GetBalanceCounts()
		re.Equal(len(ids), counts.Leader[3])
		re.Positive(counts.Voter[4])
	})
	t.Run("voter isolation", func(t *testing.T) {
		re := require.New(t)
		f := newAffinityBalanceTest(t, 4, "a", "b", "c", "a")
		ids := f.seed("100", 1, 1, 2, 3)
		f.policy(affinity.BalancePolicyFixed, ids[1:]...)
		before := f.snapshot().Group(ids[0])
		target := before.Group
		target.VoterStoreIDs = []uint64{1, 2, 4}
		region := f.GetRegion(1)
		fit := f.ruleManager.FitRegionWithoutCache(f.Cluster, region)
		worse := cloneRegionWithReplacePeerStores(region, 1, target.VoterStoreIDs...)
		re.True(f.ruleManager.FitRegionWithoutCache(f.Cluster, worse).IsSatisfied())
		re.Equal(balanceRejected, f.validateBalanceTarget(&target, region, fit))
		re.True(f.step())
		re.Equal([]uint64{2, 3, 4}, f.snapshot().Group(ids[0]).VoterStoreIDs)
	})
}

func TestAffinityBalanceRegionFits(t *testing.T) {
	t.Run("peer order across rules", func(t *testing.T) {
		re := require.New(t)
		f := newAffinityBalanceTestWithFastStoreScan(t, 6)
		for i, location := range [][2]string{{"e", "a"}, {"e", "b"}, {"e", "c"}, {"w", "a"}, {"w", "d"}, {"e", "f"}} {
			f.SetStoreLabel(uint64(i+1), map[string]string{"region": location[0], "zone": location[1]})
		}
		// With leader 3, both Regions prioritize store 2 for the location check.
		f.UpdateStoreRegionWeight(2, 0.5)
		for i, region := range []string{"e", "e", "w"} {
			role, count := placement.Voter, 2
			if i == 0 {
				role, count = placement.Leader, 1
			}
			f.setRules(&placement.Rule{ID: fmt.Sprintf("replica-%d", i), Index: i + 1, Override: i == 0, Role: role, Count: count,
				LocationLabels: []string{"zone"}, LabelConstraints: []placement.LabelConstraint{{Key: "region", Op: placement.In, Values: []string{region}}}})
		}
		id := balanceTestGroupID(balanceTestTable + "_p1")
		f.group(id, 1, 1, []uint64{1, 2, 3, 4, 5}, "a", "b", "c")
		region := f.GetRegion(1)
		peers := region.GetPeers()
		f.PutRegion(region.Clone(core.WithNewPeerIDs(peers[2].GetId(), peers[0].GetId(), peers[1].GetId(), peers[3].GetId(), peers[4].GetId()),
			core.WithReplaceLeaderStore(1)))
		f.group(balanceTestGroupID(balanceTestTable+"_p2"), 3, 1, []uint64{1, 2, 4, 5, 6}, "c", "d")
		f.waitForStoreScan(id)

		snapshot := f.snapshot()
		fits, status := f.balanceRegionFits(t.Context(), snapshot.Group(id), snapshot.Ranges[id])
		re.Equal(balanceAllowed, status)
		re.Len(fits, 2)
		re.Equal([]uint64{2, 3, 1, 4, 5}, fits[0].peerStores)
		re.Equal([]uint64{1, 2, 3, 4, 5}, fits[1].peerStores)
		target := snapshot.Group(id).Group
		target.LeaderStoreID = 2
		re.Equal(balanceAllowed, f.validateBalanceTarget(&target, fits[0].region, fits[0].fit))
		re.Equal(balanceRejected, f.validateBalanceTarget(&target, fits[1].region, fits[1].fit))
		re.True(f.step())
		first, second := f.Check(f.GetRegion(1)), f.Check(f.GetRegion(2))
		re.Len(first, 1)
		re.Len(second, 1)
		f.applyBalanceMove(first[0], 3)
		f.applyBalanceMove(second[0], 3)
		re.EqualValues(3, f.snapshot().Group(id).LeaderStoreID)
	})
	t.Run("overlapping voter rules", func(t *testing.T) {
		re := require.New(t)
		f := newAffinityBalanceTest(t, 3)
		f.setRules(
			&placement.Rule{ID: "leader", Index: 1, Override: true, Role: placement.Leader, Count: 1},
			&placement.Rule{ID: "voter-a", Index: 2, Role: placement.Voter, Count: 1},
			&placement.Rule{ID: "voter-b", Index: 3, Role: placement.Voter, Count: 1},
		)
		id := balanceTestGroupID(balanceTestTable + "_p1")
		f.group(id, 1, 1, []uint64{1, 2, 3}, "a", "b", "c", "d")
		f.AddLeaderRegionWithRange(3, balanceTestKey("c"), balanceTestKey("d"), 1, 3, 2)

		snapshot := f.snapshot()
		fits, status := f.balanceRegionFits(t.Context(), snapshot.Group(id), snapshot.Ranges[id])
		re.Equal(balanceAllowed, status)
		re.Len(fits, 2)
		re.Equal(uint64(1), fits[0].region.GetID())
		re.Equal(uint64(3), fits[1].region.GetID())
	})
	for _, flash := range []bool{false, true} {
		t.Run(fmt.Sprintf("tiflash=%t", flash), func(t *testing.T) {
			re := require.New(t)
			f := newAffinityBalanceTestWithFastStoreScan(t, 5)
			f.SetEnableUseJointConsensus(true)
			encode := func(key []byte) []byte {
				if kerneltype.IsNextGen() {
					key = append(codec.MakeKeyspacePrefix(codec.TxnKeyspaceModePrefix, 42), key...)
				}
				return codec.EncodeBytes(key)
			}
			learnerStore := uint64(4)
			if flash {
				learnerStore = 5
				f.SetStoreLabel(5, map[string]string{"engine": "tiflash"})
			}
			voters := []uint64{1, 2, 3}
			var firstID string
			for i := range 3 {
				table := int64(101 + i)
				start, record, end := encode(codec.GenerateTableKey(table)), encode(codec.GenerateRecordKeyPrefix(table)), encode(codec.GenerateTableKey(table+1))
				id := balanceTestGroupID(fmt.Sprintf("%s_p%d", balanceTestTable, table))
				if i == 0 {
					firstID = id
				}
				engine := placement.LabelConstraint{Key: "engine", Op: placement.NotIn, Values: []string{"other"}}
				if flash {
					engine = placement.LabelConstraint{Key: "engine", Op: placement.In, Values: []string{"tiflash"}}
				}
				f.setRules(&placement.Rule{GroupID: "tiflash", ID: fmt.Sprintf("table-%d_r", table), Role: placement.Learner, Count: 1,
					StartKeyHex: hex.EncodeToString(record), EndKeyHex: hex.EncodeToString(end), LabelConstraints: []placement.LabelConstraint{engine}})
				re.NoError(createAffinityGroupForTest(f.affinityManager, &affinity.Group{ID: id, LeaderStoreID: 1, VoterStoreIDs: voters},
					keyutil.KeyRange{StartKey: start, EndKey: end}))
				mid := append(slices.Clone(start), 0)
				base := uint64(3*i + 1)
				f.putAlignedRegions(base, 1, voters, string(start), string(mid), string(record), string(end))
				region := f.GetRegion(base + 2)
				f.PutRegion(region.Clone(core.WithAddPeer(&metapb.Peer{Id: 100 + region.GetID(), StoreId: learnerStore, Role: metapb.PeerRole_Learner})))
			}
			f.waitForStoreScan(firstID)
			snapshot := f.snapshot()
			fits, status := f.balanceRegionFits(t.Context(), snapshot.Group(firstID), snapshot.Ranges[firstID])
			re.Equal(balanceAllowed, status)
			re.Len(fits, 2)
			re.Empty(fits[0].learnerStores)
			re.Equal([]uint64{learnerStore}, fits[1].learnerStores)
			re.True(f.step())
			for _, group := range f.snapshot().Groups {
				re.NotContains(group.VoterStoreIDs, learnerStore)
			}
			re.Equal([2]int{21, 3}, f.score())
			f.settle(t)
		})
	}
}
