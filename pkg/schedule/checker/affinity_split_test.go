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
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/versioninfo"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
)

type affinitySplitFixture struct {
	cluster    *mockcluster.Cluster
	controller *Controller
	ops        *operator.Controller
	checker    *AffinityChecker
	manager    *affinity.Manager
	region     *core.RegionInfo
}

func newAffinitySplitTest(t *testing.T) *affinitySplitFixture {
	t.Helper()
	controller, cluster, ops := newLearnerConflictController(t)
	for _, store := range cluster.GetStores() {
		cluster.SetStoreUp(store.GetID())
	}
	setAffinitySplitStoreConfig(cluster)
	region := cluster.GetRegion(1).Clone(withAffinitySplitTestRange("a", "z"), core.WithReplacePeerStore(3, 4),
		core.SetApproximateSize(64), core.SetSource(core.Heartbeat))
	group := &affinity.Group{ID: "split", LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 3}}
	createAffinitySplitTestGroup(t, cluster.GetAffinityManager(), group, region)
	cluster.PutRegion(region)
	return &affinitySplitFixture{
		cluster: cluster, controller: controller, ops: ops, checker: controller.GetAffinityChecker(),
		manager: cluster.GetAffinityManager(), region: region,
	}
}

func withAffinitySplitTestRange(start, end string) core.RegionCreateOption {
	startKey, endKey := []byte(start), []byte(end)
	if kerneltype.IsNextGen() {
		const keyspaceID = 1
		startKey = encodeKeyspaceRawKey(keyspaceID, startKey)
		endKey = encodeKeyspaceRawKey(keyspaceID, endKey)
	}
	return func(region *core.RegionInfo) {
		core.WithStartKey(startKey)(region)
		core.WithEndKey(endKey)(region)
	}
}

func createAffinitySplitTestGroup(t *testing.T, manager *affinity.Manager, group *affinity.Group, region *core.RegionInfo) {
	t.Helper()
	require.NoError(t, manager.CreateAffinityGroups([]affinity.GroupKeyRanges{{
		GroupID:   group.ID,
		KeyRanges: []keyutil.KeyRange{{StartKey: region.GetStartKey(), EndKey: region.GetEndKey()}},
	}}))
	_, err := manager.UpdateAffinityGroupPeers(group.ID, group.LeaderStoreID, group.VoterStoreIDs)
	require.NoError(t, err)
}

func setAffinitySplitStoreConfig(cluster *mockcluster.Cluster) {
	cfg := &config.StoreConfig{RegionMaxSize: "24MiB", RegionSplitSize: "16MiB", RegionSplitKeys: 160000}
	cfg.Adjust()
	cluster.SetStoreConfig(cfg)
}

// advanceAffinitySplitTime advances the synctest clock while keeping mock
// stores connected, so the affinity manager keeps the same target.
func advanceAffinitySplitTime(cluster *mockcluster.Cluster, wait time.Duration) {
	for wait > 0 {
		step := min(wait, 5*time.Second)
		time.Sleep(step)
		for _, store := range cluster.GetStores() {
			cluster.SetStoreLastHeartbeatInterval(store.GetID(), 0)
		}
		wait -= step
	}
}

func requireAffinitySplit(t *testing.T, ops []*operator.Operator) *operator.Operator {
	t.Helper()
	require.Len(t, ops, 1)
	op := ops[0]
	require.NotNil(t, op)
	require.Equal(t, "affinity-split-region", op.Desc())
	require.Equal(t, operator.OpAffinity, op.SchedulerKind())
	require.Equal(t, operator.OpAffinity|operator.OpSplit, op.Kind())
	require.Equal(t, 1, op.Len())
	step, ok := op.Step(0).(operator.SplitRegion)
	require.True(t, ok)
	require.Equal(t, pdpb.CheckPolicy_SCAN, step.Policy)
	require.Empty(t, step.SplitKeys)
	return op
}

func requireAffinityMove(t *testing.T, ops []*operator.Operator) *operator.Operator {
	t.Helper()
	require.Len(t, ops, 1)
	require.NotNil(t, ops[0])
	require.Equal(t, "affinity-move-region", ops[0].Desc())
	require.Equal(t, operator.OpAffinity, ops[0].SchedulerKind())
	require.Zero(t, ops[0].Kind()&operator.OpSplit)
	return ops[0]
}

func requireClassicAffinitySplit(t *testing.T) {
	t.Helper()
	if kerneltype.IsNextGen() {
		t.Skip("affinity pre-splitting is only used in Classic")
	}
}

func TestAffinityMoveWithoutSplitOnNextGen(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("NextGen skips affinity pre-splitting")
	}
	for _, test := range []struct {
		name string
		size int64
	}{
		{name: "oversized", size: 64},
		{name: "unknown size", size: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newAffinitySplitTest(t)
			f.checker.startTime = time.Now()
			region := f.region.Clone(core.SetApproximateSize(test.size))
			f.cluster.PutRegion(region)
			requireAffinityMove(t, f.controller.CheckRegion(region))
			require.Empty(t, f.checker.splitAttempts)
		})
	}
}

func TestAffinitySplitBeforeMoveFallback(t *testing.T) {
	requireClassicAffinitySplit(t)
	for _, test := range []struct {
		name       string
		size, keys int64
		retry      bool
	}{
		{name: "unsubmitted split over size threshold", size: 17},
		{name: "retry over keys threshold", size: 1, keys: 160001, retry: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newAffinitySplitTest(t)

				regions := putOversizedAffinityRegions(f.cluster)
				region := regions[0].Clone(core.SetApproximateSize(test.size), core.SetApproximateKeys(test.keys))
				f.cluster.PutRegion(region)
				first := requireAffinitySplit(t, f.checker.Check(region))
				remaining := affinitySplitTimeout
				if test.retry {
					require.Equal(t, 1, f.ops.AddWaitingOperator(first))
					advanceAffinitySplitTime(f.cluster, 2*time.Second)
					require.True(t, f.ops.RemoveOperator(first))
					remaining -= 2 * time.Second
				} else {
					original := f.cluster.GetScheduleConfig().Clone()
					blocked := original.Clone()
					blocked.SchedulerMaxWaitingOperator = 0
					f.cluster.SetScheduleConfig(blocked)
					require.Zero(t, f.ops.AddWaitingOperator(first))
					require.Equal(t, operator.CANCELED, first.Status())
					require.False(t, first.HasStarted())
					f.cluster.SetScheduleConfig(original)
					first = requireAffinitySplit(t, f.checker.Check(region))
					require.Empty(t, f.checker.Check(region))
					advanceAffinitySplitTime(f.cluster, affinitySplitTimeout)
				}
				// Concurrent checks can produce only one replacement.
				results := make(chan []*operator.Operator, 1)
				go func() { results <- f.checker.Check(region) }()
				split := requireAffinitySplit(t, append(f.checker.Check(region), <-results...))
				if !test.retry {
					require.Equal(t, operator.CREATED, first.Status())
				}
				require.Equal(t, 1, f.ops.AddWaitingOperator(split))
				require.Equal(t, uint64(1), f.ops.OperatorCount(operator.OpAffinity))
				f.cluster.SetAffinityScheduleLimit(1)
				require.Empty(t, f.controller.CheckRegion(regions[1]))
				startedAt := split.GetStartTime().Add(remaining - affinitySplitTimeout)
				advanceAffinitySplitTime(f.cluster, remaining-time.Second)
				f.dispatch(region)
				require.Same(t, split, f.ops.GetOperator(1))
				require.Empty(t, f.checker.Check(region))
				require.Equal(t, startedAt, f.checker.splitAttempts[1].startedAt)
				require.Equal(t, time.Now().Add(affinitySplitAttemptTTL), f.checker.splitAttempts[1].expiresAt)

				advanceAffinitySplitTime(f.cluster, time.Second)
				f.dispatch(region)
				require.Equal(t, operator.TIMEOUT, split.Status())
				region = region.Clone(core.WithIncConfVer())
				f.cluster.PutRegion(region)
				fallbacks := promtestutil.ToFloat64(affinityCheckerSplitTimeoutCounter)
				if test.retry {
					f.checker.startTime = time.Now()
				} else {
					f.checker.recentMergeCache.PutWithTTL(1, nil, recentMergeTTL)
				}
				waits := checkerCounter.WithLabelValues(affinityChecker, "wait-recent-merge-or-startup")
				before := promtestutil.ToFloat64(waits)
				small := region.Clone(core.SetApproximateSize(1), core.SetApproximateKeys(1))
				f.cluster.PutRegion(small)
				require.Empty(t, f.checker.Check(small))
				f.cluster.PutRegion(region)
				require.Empty(t, f.checker.Check(region))
				require.Equal(t, before+2, promtestutil.ToFloat64(waits))
				require.Equal(t, fallbacks, promtestutil.ToFloat64(affinityCheckerSplitTimeoutCounter))
				f.checker.startTime = time.Now().Add(-recentMergeTTL)
				f.checker.recentMergeCache.Remove(1)
				requireAffinityMove(t, f.checker.Check(small))
				requireAffinityMove(t, f.checker.Check(region))
				advanceAffinitySplitTime(f.cluster, time.Second)
				f.controller.tryAddOperators(region)
				requireAffinityMove(t, []*operator.Operator{f.ops.GetOperator(1)})
				require.Equal(t, fallbacks+1, promtestutil.ToFloat64(affinityCheckerSplitTimeoutCounter))
			})
		})
	}
}

func (f *affinitySplitFixture) replaceTarget(t *testing.T, leader, voter uint64) {
	t.Helper()
	_, err := f.manager.UpdateAffinityGroupPeers("split", leader, []uint64{1, 2, voter})
	require.NoError(t, err)
}

func (f *affinitySplitFixture) dispatch(region *core.RegionInfo) {
	f.ops.Dispatch(region, operator.DispatchFromHeartBeat, func(uint64) {})
}

func TestAffinitySplitAttemptCases(t *testing.T) {
	requireClassicAffinitySplit(t)
	for _, tt := range []struct {
		name   string
		run    func(*testing.T, *affinitySplitFixture, string)
		inputs []string
	}{
		{"fallback transitions", checkAffinitySplitFallbackTransitions, []string{
			"new epoch", "expired attempt", "new target", "reached target", "canceled move", "children",
		}},
		{"unknown size", checkAffinitySplitUnknownSize, nil},
		{"attempt limit", checkAffinitySplitAttemptLimit, []string{"started", "idle", "rejected", "expired"}},
		{"prune stale attempts", checkAffinitySplitPruning, []string{
			"deleted Region", "new epoch", "deleted group", "degraded group", "expired group", "retargeted group",
			"aligned Region", "known small Region",
		}},
		{"release for leader transfer", checkAffinitySplitLeaderTransfer, nil},
		{"controller expiry", checkAffinitySplitControllerExpiry, nil},
		{"zero threshold", checkAffinitySplitZeroThreshold, []string{"512KiB", "0B"}},
		{"readmission", checkAffinitySplitReadmission, []string{"rejected", "version", "target voters"}},
		{"fallback expires at store limit", checkAffinitySplitStoreLimit, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			run := func(t *testing.T, input string) {
				synctest.Test(t, func(t *testing.T) { tt.run(t, newAffinitySplitTest(t), input) })
			}
			if len(tt.inputs) == 0 {
				run(t, "")
			}
			for _, input := range tt.inputs {
				t.Run(input, func(t *testing.T) { run(t, input) })
			}
		})
	}
	t.Run("before learner move", checkAffinitySplitLearnerMove)
}

func checkAffinitySplitFallbackTransitions(t *testing.T, f *affinitySplitFixture, change string) {
	region := f.region

	split := requireAffinitySplit(t, f.checker.Check(region))
	if change != "children" {
		timeoutAffinitySplit(t, split)
		requireAffinityMove(t, f.checker.Check(region))
	}
	atTarget := region.Clone(core.WithReplacePeerStore(4, 3), core.WithIncConfVer())
	switch change {
	case "children":
		children := putOversizedAffinityRegions(f.cluster)
		small := children[0].Clone(core.SetApproximateSize(16), core.SetApproximateKeys(160000))
		unreported := children[2].Clone(core.WithLeader(nil), core.SetSource(core.Storage), core.SetApproximateSize(0))
		f.cluster.PutRegion(small)
		f.cluster.PutRegion(unreported)
		requireAffinityMove(t, f.checker.Check(small))
		require.NotContains(t, f.checker.splitAttempts, uint64(1))
		requireAffinitySplit(t, f.checker.Check(children[1]))
		require.Empty(t, f.checker.Check(unreported))
		f.replaceTarget(t, 2, 4)
		requireAffinityMove(t, f.checker.Check(children[1]))
		return
	case "new epoch":
		region = region.Clone(core.WithIncVersion())
	case "expired attempt":
		attempt := f.checker.splitAttempts[1]
		attempt.expiresAt = time.Now()
		f.checker.splitAttempts[1] = attempt
	case "new target":
		region = atTarget
		f.replaceTarget(t, 1, 4)
	case "reached target":
		f.cluster.PutRegion(atTarget)
		require.Empty(t, f.checker.Check(atTarget))
		region = atTarget.Clone(core.WithReplacePeerStore(3, 4), core.WithIncConfVer())
	case "canceled move":
		f.replaceTarget(t, 1, 4)
		require.Empty(t, f.checker.Check(region))
		f.replaceTarget(t, 1, 3)
	}

	f.cluster.PutRegion(region)
	requireAffinitySplit(t, f.checker.Check(region))
	attempt := f.checker.splitAttempts[1]
	require.Equal(t, region.GetRegionEpoch().GetVersion(), attempt.version)
	require.True(t, attempt.startedAt.IsZero())
	require.False(t, attempt.fallbackRecorded)
	require.NoError(t, f.manager.DeleteAffinityGroups([]string{"split"}, true))
	require.Empty(t, f.checker.Check(region))
}

func timeoutAffinitySplit(t *testing.T, split *operator.Operator) {
	t.Helper()
	require.True(t, split.Start())
	split.SetStatusReachTime(operator.STARTED, time.Now().Add(-affinitySplitTimeout))
	require.True(t, split.CheckTimeout())
}

func checkAffinitySplitUnknownSize(t *testing.T, f *affinitySplitFixture, _ string) {
	large := f.region
	region := core.RegionFromHeartbeat(&pdpb.RegionHeartbeatRequest{Region: large.GetMeta(), Leader: large.GetLeader()}, 0)
	region.Inherit(large.Clone(core.SetApproximateSize(0), core.SetSource(core.Storage)), false)
	require.Zero(t, region.GetApproximateSize())
	f.cluster.PutRegion(region)
	waits := checkerCounter.WithLabelValues(affinityChecker, "wait-unknown-size")
	before := promtestutil.ToFloat64(waits)
	f.controller.tryAddOperators(region)
	require.Equal(t, before+1, promtestutil.ToFloat64(waits))
	small := region.Clone(core.SetApproximateSize(16))
	f.cluster.PutRegion(small)
	requireAffinityMove(t, f.checker.Check(region))
	require.NotContains(t, f.checker.splitAttempts, uint64(1))

	fallbacks := promtestutil.ToFloat64(affinityCheckerSplitTimeoutCounter)
	f.cluster.PutRegion(region)
	f.controller.tryAddOperators(region)
	advanceAffinitySplitTime(f.cluster, 5*time.Minute-time.Second)
	f.controller.tryAddOperators(region)
	require.Zero(t, f.ops.OperatorCount(operator.OpAffinity))
	require.Nil(t, f.checker.splitAttempts[1].split)
	require.Equal(t, fallbacks, promtestutil.ToFloat64(affinityCheckerSplitTimeoutCounter))

	advanceAffinitySplitTime(f.cluster, time.Second)
	requireAffinityMove(t, f.controller.CheckRegion(region))
	requireAffinityMove(t, f.controller.CheckRegion(region))
	require.Equal(t, fallbacks+1, promtestutil.ToFloat64(affinityCheckerSplitTimeoutCounter))
	f.cluster.PutRegion(large)
	split := requireAffinitySplit(t, f.controller.CheckRegion(large))
	require.Equal(t, affinitySplitWaitNone, f.checker.splitAttempts[1].waitKind)
	require.True(t, f.ops.AddOperator(split))

	// An unknown size after admission uses the longer timeout, measured
	// from the SCAN start rather than from the first unknown-size check.
	f.cluster.PutRegion(region)
	advanceAffinitySplitTime(f.cluster, affinitySplitTimeout)
	f.dispatch(region)
	require.Equal(t, operator.TIMEOUT, split.Status())
	require.Empty(t, f.checker.Check(region))
	advanceAffinitySplitTime(f.cluster, defaultAffinityUnknownSizeWait-affinitySplitTimeout-time.Second)
	require.Empty(t, f.checker.Check(region))
	advanceAffinitySplitTime(f.cluster, time.Second)
	requireAffinityMove(t, f.checker.Check(region))
}

func putOversizedAffinityRegions(cluster *mockcluster.Cluster) []*core.RegionInfo {
	parent := cluster.GetRegion(1)
	keys := []string{"a", "g", "m", "z"}
	regions := make([]*core.RegionInfo, 0, len(keys)-1)
	for i := range len(keys) - 1 {
		region := parent.Clone(core.WithNewRegionID(uint64(i+1)), withAffinitySplitTestRange(keys[i], keys[i+1]),
			core.WithIncVersion())
		cluster.PutRegion(region)
		regions = append(regions, region)
	}
	return regions
}

func checkAffinitySplitAttemptLimit(t *testing.T, f *affinitySplitFixture, state string) {
	f.checker.maxSplitAttempts = 2
	regions := putOversizedAffinityRegions(f.cluster)
	first := requireAffinitySplit(t, f.checker.Check(regions[0]))
	second := requireAffinitySplit(t, f.checker.Check(regions[1]))
	next := regions[2]
	limitWaits := checkerCounter.WithLabelValues(affinityChecker, "wait-split-attempt-limit")
	before := promtestutil.ToFloat64(limitWaits)
	require.Empty(t, f.checker.Check(next), "pending splits can still start")
	require.Equal(t, before+1, promtestutil.ToFloat64(limitWaits))
	attempts := f.checker.splitAttempts
	if state == "started" {
		require.True(t, first.Start())
		time.Sleep(time.Second)
		require.True(t, second.Start())
		for i, split := range []*operator.Operator{first, second} {
			advanceAffinitySplitTime(f.cluster, time.Until(split.GetStartTime().Add(affinitySplitTimeout)))
			require.True(t, split.CheckTimeout())
			require.Empty(t, f.checker.Check(next), "keep even a timed-out split's original budget")
			move := requireAffinityMove(t, f.checker.Check(regions[i]))
			require.Equal(t, split.GetStartTime(), attempts[regions[i].GetID()].startedAt)
			if i == 1 {
				require.Empty(t, f.checker.Check(applyLearnerOperator(t, f.cluster, move)))
			}
		}
		require.NotContains(t, attempts, uint64(2))
		requireAffinitySplit(t, f.checker.Check(next))
		return
	}

	switch state {
	case "idle":
		attempt := attempts[1]
		attempt.expiresAt = time.Now()
		attempts[1] = attempt
	case "rejected":
		require.True(t, first.Cancel())
	case "expired":
		first.SetStatusReachTime(operator.CREATED, time.Now().Add(-operator.OperatorExpireTime))
	}
	time.Sleep(affinitySplitPruneInterval - time.Nanosecond)
	require.Empty(t, f.checker.Check(next))
	time.Sleep(time.Nanosecond)
	requireAffinitySplit(t, f.checker.Check(next))
	require.NotContains(t, attempts, uint64(1))
	require.Same(t, second, attempts[2].split)
	if state == "expired" {
		require.Equal(t, operator.CREATED, first.Status())
	}

	require.True(t, second.Cancel())
	require.Empty(t, f.checker.Check(regions[0]), "a successful sweep also starts the cooldown")
	time.Sleep(affinitySplitPruneInterval)
	requireAffinitySplit(t, f.checker.Check(regions[0]))
	require.NotContains(t, attempts, uint64(2))
}

func checkAffinitySplitPruning(t *testing.T, f *affinitySplitFixture, change string) {
	f.checker.maxSplitAttempts = 1
	region := f.region
	next := region.Clone(core.WithNewRegionID(2), withAffinitySplitTestRange("za", "zz"))
	createAffinitySplitTestGroup(t, f.manager, &affinity.Group{
		ID: "next", LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 3},
	}, next)
	f.cluster.PutRegion(next)
	if change == "degraded group" || change == "expired group" || change == "known small Region" {
		region = region.Clone(core.SetApproximateSize(0))
		f.cluster.PutRegion(region)
		require.Empty(t, f.checker.Check(region))
	} else {
		requireAffinitySplit(t, f.checker.Check(region))
	}
	require.Len(t, f.checker.splitAttempts, 1)
	require.Empty(t, f.checker.Check(next))
	require.Contains(t, f.checker.splitAttempts, region.GetID())

	switch change {
	case "deleted Region":
		f.cluster.RemoveRegion(region)
		require.Nil(t, f.cluster.GetRegion(region.GetID()))
	case "new epoch":
		f.cluster.PutRegion(region.Clone(core.WithIncVersion()))
	case "deleted group":
		require.NoError(t, f.manager.DeleteAffinityGroups([]string{"split"}, true))
	case "degraded group":
		started := f.checker.splitAttempts[region.GetID()].startedAt
		advanceAffinitySplitTime(f.cluster, defaultAffinityUnknownSizeWait-2*time.Second)
		f.manager.DegradeAffinityGroup("split")
		group := f.manager.GetAffinityGroupState("split")
		require.False(t, group.AffinitySchedulingAllowed)
		require.False(t, group.RegularSchedulingAllowed)
		advanceAffinitySplitTime(f.cluster, time.Second)
		require.Empty(t, f.checker.Check(next), "a degraded group keeps its slot")
		require.Equal(t, started, f.checker.splitAttempts[region.GetID()].startedAt)
		f.manager.RestoreAffinityGroup("split")
		require.Empty(t, f.checker.Check(region))
		advanceAffinitySplitTime(f.cluster, time.Second)
		requireAffinityMove(t, f.checker.Check(region))
		return
	case "expired group":
		f.manager.ExpireAffinityGroup("split")
	case "retargeted group":
		f.replaceTarget(t, 1, 5)
	case "aligned Region":
		require.NotNil(t, f.checker.splitAttempts[region.GetID()].split)
		region = region.Clone(core.WithIncConfVer(), core.WithReplacePeerStore(4, 3))
		f.cluster.PutRegion(region)
		_, aligned := f.manager.GetRegionAffinityGroupState(region)
		require.True(t, aligned)
	case "known small Region":
		require.Nil(t, f.checker.splitAttempts[region.GetID()].split)
		region = region.Clone(core.SetApproximateSize(1), core.SetApproximateKeys(1))
		f.cluster.PutRegion(region)
		_, aligned := f.manager.GetRegionAffinityGroupState(region)
		require.False(t, aligned)
		require.False(t, f.checker.needsSplitAttempt(region))
	}
	if change != "deleted Region" && change != "new epoch" {
		require.Same(t, region, f.cluster.GetRegion(region.GetID()))
	}
	time.Sleep(affinitySplitPruneInterval)
	requireAffinitySplit(t, f.checker.Check(next))
	require.NotContains(t, f.checker.splitAttempts, region.GetID())
}

func checkAffinitySplitLeaderTransfer(t *testing.T, f *affinitySplitFixture, _ string) {
	region := f.region
	requireAffinitySplit(t, f.checker.Check(region))

	f.replaceTarget(t, 2, 4)
	move := requireAffinityMove(t, f.checker.Check(region))
	require.Zero(t, move.Kind()&operator.OpRegion)
	require.NotContains(t, f.checker.splitAttempts, region.GetID())
}

func checkAffinitySplitControllerExpiry(t *testing.T, f *affinitySplitFixture, _ string) {
	region := f.region
	first := requireAffinitySplit(t, f.checker.Check(region))
	advanceAffinitySplitTime(f.cluster, operator.OperatorExpireTime)

	requireAffinitySplit(t, f.checker.Check(region))
	require.Equal(t, operator.CREATED, first.Status())
	require.Zero(t, f.ops.AddWaitingOperator(first))
	require.Equal(t, operator.EXPIRED, first.Status())
	reason, ok := first.GetAdditionalInfo("cancel-reason")
	require.True(t, ok)
	require.Equal(t, string(operator.Expired), reason)
}

func checkAffinitySplitZeroThreshold(t *testing.T, f *affinitySplitFixture, splitSize string) {
	f.checker.startTime = time.Now().Add(-recentMergeTTL)
	cfg := &config.StoreConfig{RegionSplitSize: splitSize}
	cfg.Adjust()
	require.Zero(t, cfg.GetRegionSplitSize())
	f.cluster.SetStoreConfig(cfg)
	region := f.region.Clone(core.SetApproximateSize(1), core.SetApproximateKeys(1))
	f.cluster.PutRegion(region)

	requireAffinityMove(t, f.checker.Check(region))
	require.Empty(t, f.checker.splitAttempts)
}

func checkAffinitySplitReadmission(t *testing.T, f *affinitySplitFixture, change string) {
	f.checker.maxSplitAttempts = 1
	regions := putOversizedAffinityRegions(f.cluster)
	first, waiter := regions[0], regions[1]
	split := requireAffinitySplit(t, f.checker.Check(first))
	require.Empty(t, f.checker.Check(waiter))

	switch change {
	case "rejected":
		require.True(t, split.Cancel())
		require.Zero(t, split.GetStartTime())
	case "version":
		first = first.Clone(core.WithIncVersion())
		f.cluster.PutRegion(first)
	case "target voters":
		f.replaceTarget(t, 1, 5)
	}

	requireAffinitySplit(t, f.checker.Check(first))
	require.Contains(t, f.checker.splitAttempts, first.GetID())
	require.Empty(t, f.checker.Check(waiter))
}

func checkAffinitySplitStoreLimit(t *testing.T, f *affinitySplitFixture, _ string) {
	f.checker.maxSplitAttempts = 2
	regions := putOversizedAffinityRegions(f.cluster)
	blocked := regions[:2]
	healthyParent := regions[2].Clone(withAffinitySplitTestRange("z", "zz"))
	group := &affinity.Group{ID: "healthy", LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 5}}
	createAffinitySplitTestGroup(t, f.manager, group, healthyParent)
	healthy := []*core.RegionInfo{
		healthyParent.Clone(core.WithNewRegionID(4), withAffinitySplitTestRange("z", "zm")),
		healthyParent.Clone(core.WithNewRegionID(5), withAffinitySplitTestRange("zm", "zz")),
	}
	for _, region := range healthy {
		f.cluster.PutRegion(region)
	}

	for _, region := range blocked {
		f.controller.tryAddOperators(region)
		requireAffinitySplit(t, []*operator.Operator{f.ops.GetOperator(region.GetID())})
	}
	advanceAffinitySplitTime(f.cluster, affinitySplitTimeout)
	for _, region := range blocked {
		split := f.ops.GetOperator(region.GetID())
		f.dispatch(region)
		require.Equal(t, operator.TIMEOUT, split.Status())
	}

	// Use up the target store's add-peer budget at a refill rate too low
	// to admit another move during the test.
	f.cluster.SetStoreLimit(3, storelimit.AddPeer, 0.00006)
	move := requireAffinityMove(t, f.controller.CheckRegion(blocked[0]))
	require.True(t, f.ops.AddOperator(move))
	require.True(t, f.ops.RemoveOperator(move))

	limitRejections := operator.OperatorExceededStoreLimitCounter.WithLabelValues("affinity-move-region")
	revisit := func() {
		before := promtestutil.ToFloat64(limitRejections)
		for _, region := range blocked {
			f.controller.tryAddOperators(region)
			require.Nil(t, f.ops.GetOperator(region.GetID()))
		}
		require.Equal(t, before+float64(len(blocked)), promtestutil.ToFloat64(limitRejections))
	}
	revisit()
	limitWaits := checkerCounter.WithLabelValues(affinityChecker, "wait-split-attempt-limit")
	before := promtestutil.ToFloat64(limitWaits)
	for _, region := range healthy {
		require.Empty(t, f.controller.CheckRegion(region))
	}
	require.Equal(t, before+float64(len(healthy)), promtestutil.ToFloat64(limitWaits))
	for range 3 {
		advanceAffinitySplitTime(f.cluster, affinitySplitAttemptTTL/4)
		revisit()
	}
	advanceAffinitySplitTime(f.cluster, affinitySplitAttemptTTL/4)

	for _, region := range healthy {
		requireAffinitySplit(t, f.controller.CheckRegion(region))
	}
}

func checkAffinitySplitLearnerMove(t *testing.T) {
	for _, test := range []struct {
		name        string
		stores      []string
		joint       bool
		version4    bool
		copyToStore uint64
	}{
		{name: "copy to another store", stores: []string{"4", "5"}, joint: true, copyToStore: 5},
		{name: "swap roles with joint consensus", joint: true},
		{name: "swap roles without joint consensus", copyToStore: 3},
		{name: "swap roles with joint consensus enabled on 4.0", joint: true, version4: true, copyToStore: 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			controller, cluster, _ := newLearnerConflictController(t)
			setAffinitySplitStoreConfig(cluster)
			cluster.SetEnableUseJointConsensus(test.joint)
			if test.version4 {
				cluster.SetClusterVersion(versioninfo.MinSupportedVersion(versioninfo.Version4_0))
			}
			require.NoError(t, cluster.GetRuleManager().SetRule(newLearnerRule(test.stores...)))
			region := putLearners(cluster, 1, 4).Clone(withAffinitySplitTestRange("a", "b"),
				core.SetApproximateSize(64), core.SetSource(core.Heartbeat))
			cluster.PutRegion(region)
			manager := cluster.GetAffinityManager()
			group := &affinity.Group{ID: "large", LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 4}}
			createAffinitySplitTestGroup(t, manager, group, region)
			moves := promtestutil.ToFloat64(affinityCheckerLearnerMoveCounter)
			conflicts := promtestutil.ToFloat64(affinityCheckerLearnerPeerConflictCounter)
			if test.copyToStore != 0 {
				split := requireAffinitySplit(t, controller.CheckRegion(region))
				require.Equal(t, moves, promtestutil.ToFloat64(affinityCheckerLearnerMoveCounter))
				require.Equal(t, group.VoterStoreIDs, manager.GetAffinityGroupState(group.ID).VoterStoreIDs)
				timeoutAffinitySplit(t, split)
				requireAffinityMove(t, controller.CheckRegion(region))
				moves++
				region = region.Clone(core.WithIncVersion(), core.SetApproximateSize(16))
				cluster.PutRegion(region)
			}
			move := requireAffinityMove(t, controller.CheckRegion(region))
			var addedStores []uint64
			for i := range move.Len() {
				if step, ok := move.Step(i).(operator.AddLearner); ok {
					addedStores = append(addedStores, step.ToStore)
				}
			}
			if test.copyToStore != 0 {
				require.Equal(t, []uint64{test.copyToStore}, addedStores)
			} else {
				require.Empty(t, addedStores)
			}
			require.Equal(t, moves+1, promtestutil.ToFloat64(affinityCheckerLearnerMoveCounter))
			require.Equal(t, conflicts, promtestutil.ToFloat64(affinityCheckerLearnerPeerConflictCounter))
			require.Empty(t, controller.CheckRegion(applyLearnerOperator(t, cluster, move)))
		})
	}
}

type affinitySplitTestCluster struct {
	*mockcluster.Cluster
	region1Reads atomic.Int32
	hookRead     int32
	onGetRegion1 func()
}

func (cluster *affinitySplitTestCluster) GetRegion(regionID uint64) *core.RegionInfo {
	if regionID == 1 && cluster.region1Reads.Add(1) == cluster.hookRead {
		cluster.onGetRegion1()
	}
	return cluster.Cluster.GetRegion(regionID)
}

func TestAffinitySplitBeforeMoveStaleHealth(t *testing.T) {
	requireClassicAffinitySplit(t)
	for _, name := range []string{"down peer", "pending peer", "no leader", "leader changed"} {
		t.Run(name, func(t *testing.T) {
			f := newAffinitySplitTest(t)
			f.checker.startTime = time.Now().Add(-recentMergeTTL)
			patrol := f.region
			var latest *core.RegionInfo
			switch name {
			case "down peer":
				patrol = patrol.Clone(core.SetApproximateSize(1))
				latest = patrol.Clone(core.WithDownPeers([]*pdpb.PeerStats{{Peer: patrol.GetStorePeer(4)}}))
			case "pending peer":
				patrol = patrol.Clone(core.SetApproximateSize(1))
				latest = patrol.Clone(core.WithPendingPeers([]*metapb.Peer{patrol.GetStorePeer(4)}))
			case "no leader":
				latest = patrol.Clone(core.WithLeader(nil))
			case "leader changed":
				latest = patrol.Clone(core.WithLeader(patrol.GetStorePeer(2)))
			}
			f.cluster.PutRegion(latest)
			require.Same(t, latest, f.cluster.GetRegion(patrol.GetID()))
			require.Equal(t, patrol.GetRegionEpoch(), latest.GetRegionEpoch())

			require.Empty(t, f.checker.Check(patrol))
			require.Empty(t, f.checker.splitAttempts)
		})
	}
}

func TestAffinitySplitBeforeMoveStaleSize(t *testing.T) {
	requireClassicAffinitySplit(t)
	t.Run("scan split", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newAffinitySplitTest(t)
			previous := f.region
			atTarget := previous.Clone(core.WithIncVersion(), core.WithReplacePeerStore(4, 3))
			large := atTarget.Clone(core.WithIncConfVer(), core.WithReplacePeerStore(3, 4))
			small := large.Clone(core.SetApproximateSize(1))
			f.cluster.PutRegion(small)
			f.cluster.PutRegion(large)
			// Patrol still holds the smaller snapshot when the heartbeat has
			// published a larger estimate at the same epoch.
			f.controller.tryAddOperators(small)
			split := requireAffinitySplit(t, []*operator.Operator{f.ops.GetOperator(1)})
			require.Empty(t, f.checker.Check(small))
			require.Same(t, split, f.checker.splitAttempts[1].split)
			staleVersion := core.SetRegionVersion(previous.GetRegionEpoch().GetVersion())
			staleConfVer := core.SetRegionConfVer(atTarget.GetRegionEpoch().GetConfVer())
			require.Empty(t, f.checker.Check(small.Clone(staleVersion)))
			require.Empty(t, f.checker.Check(small.Clone(staleConfVer)))
			require.Same(t, split, f.checker.splitAttempts[1].split)
			require.Empty(t, f.checker.Check(atTarget))
			require.Same(t, split, f.checker.splitAttempts[1].split)

			require.Empty(t, f.checker.Check(large))
			attempt := f.checker.splitAttempts[1]
			require.Equal(t, split.GetStartTime(), attempt.startedAt)
			advanceAffinitySplitTime(f.cluster, affinitySplitTimeout)
			f.dispatch(large)
			require.Equal(t, operator.TIMEOUT, split.Status())
			require.Empty(t, f.checker.Check(large.Clone(staleVersion)))
			require.Equal(t, attempt, f.checker.splitAttempts[1])
			move := requireAffinityMove(t, f.checker.Check(small))
			require.Equal(t, large.GetApproximateSize(), move.ApproximateSize)
			requireAffinityMove(t, f.controller.CheckRegion(large))
		})
	})
	t.Run("target update during cleanup", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newAffinitySplitTest(t)
			previous := requireAffinitySplit(t, f.checker.Check(f.region))

			atTargetA := f.region.Clone(core.WithIncConfVer(), core.WithReplacePeerStore(4, 3))
			f.cluster.PutRegion(atTargetA)
			_, aligned := f.manager.GetRegionAffinityGroupState(atTargetA)
			require.True(t, aligned)

			cluster := &affinitySplitTestCluster{
				Cluster:  f.cluster,
				hookRead: 3, // Two reads in Check, then the unlocked read in cleanup.
			}
			var readsAfterUpdate int32
			cluster.onGetRegion1 = func() {
				require.Same(t, previous, f.checker.splitAttempts[1].split)
				f.replaceTarget(t, 1, 4)
				f.controller.tryAddOperators(atTargetA)
				// Restore alignment so cleanup must compare attempts before deleting.
				f.replaceTarget(t, 1, 3)
				readsAfterUpdate = cluster.region1Reads.Load()
			}
			f.checker.cluster = cluster
			require.Empty(t, f.checker.Check(atTargetA))
			require.GreaterOrEqual(t, readsAfterUpdate, cluster.hookRead)
			require.Equal(t, readsAfterUpdate+1, cluster.region1Reads.Load(), "cleanup must reach its final comparison")
			split := requireAffinitySplit(t, []*operator.Operator{f.ops.GetOperator(1)})
			require.NotSame(t, previous, split)
			require.Same(t, split, f.checker.splitAttempts[1].split)

			f.replaceTarget(t, 1, 4)
			advanceAffinitySplitTime(f.cluster, affinitySplitTimeout)
			f.dispatch(atTargetA)
			require.Equal(t, operator.TIMEOUT, split.Status())
			requireAffinityMove(t, f.controller.CheckRegion(atTargetA))
			require.Contains(t, f.checker.splitAttempts, uint64(1))

			atTargetB := atTargetA.Clone(core.WithIncConfVer(), core.WithReplacePeerStore(3, 4))
			f.cluster.PutRegion(atTargetB)
			require.Empty(t, f.checker.Check(atTargetB))
			require.NotContains(t, f.checker.splitAttempts, uint64(1))
		})
	})
	t.Run("unknown size", func(t *testing.T) {
		f := newAffinitySplitTest(t)
		previous := f.region
		unknown := previous.Clone(core.WithIncVersion(), core.SetApproximateSize(0))
		f.cluster.PutRegion(unknown)
		require.Empty(t, f.checker.Check(unknown))
		attempt := f.checker.splitAttempts[1]
		require.Equal(t, unknown.GetRegionEpoch().GetVersion(), attempt.version)
		require.Nil(t, attempt.split)

		require.Empty(t, f.checker.Check(previous.Clone(core.SetApproximateSize(1))))
		require.Equal(t, attempt, f.checker.splitAttempts[1])
	})
}

func TestAffinitySplitBeforeMoveStaleTarget(t *testing.T) {
	requireClassicAffinitySplit(t)
	synctest.Test(t, func(t *testing.T) {
		f := newAffinitySplitTest(t)

		region := f.region
		oldTarget, _ := f.manager.GetRegionAffinityGroupState(region)
		var attempt affinitySplitAttempt
		f.checker.cluster = &affinitySplitTestCluster{
			Cluster:  f.cluster,
			hookRead: 1,
			onGetRegion1: func() {
				// The outer check has already captured target {1, 2, 3}.
				f.replaceTarget(t, 1, 5)
				f.controller.tryAddOperators(region)
				split := requireAffinitySplit(t, []*operator.Operator{f.ops.GetOperator(region.GetID())})
				require.Empty(t, f.checker.Check(region))
				attempt = f.checker.splitAttempts[region.GetID()]
				require.Equal(t, split.GetStartTime(), attempt.startedAt)
			},
		}
		require.Empty(t, f.checker.Check(region))
		require.Equal(t, attempt, f.checker.splitAttempts[region.GetID()])

		f.checker.cluster = &affinitySplitTestCluster{
			Cluster:  f.cluster,
			hookRead: 1,
			onGetRegion1: func() {
				// Probe from another goroutine so deadlock builds can check lock ordering.
				acquired := make(chan bool, 1)
				go func() {
					locked := f.checker.splitMu.TryLock()
					if locked {
						f.checker.splitMu.Unlock()
					}
					acquired <- locked
				}()
				require.False(t, <-acquired, "stale target validation must run under splitMu")
			},
		}
		// A patrol that captured A enters preparation after B has started its SCAN.
		split, latest, ready := f.checker.prepareAffinityPeerMove(region, oldTarget, affinityRoles(region, oldTarget))
		require.Nil(t, split)
		require.Nil(t, latest)
		require.False(t, ready)
		require.Equal(t, attempt, f.checker.splitAttempts[region.GetID()])

		advanceAffinitySplitTime(f.cluster, affinitySplitTimeout-time.Second)
		f.dispatch(region)
		require.Same(t, attempt.split, f.ops.GetOperator(region.GetID()))
		advanceAffinitySplitTime(f.cluster, time.Second)
		f.dispatch(region)
		require.Equal(t, operator.TIMEOUT, attempt.split.Status())
		requireAffinityMove(t, f.controller.CheckRegion(region))
	})
}
