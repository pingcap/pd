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
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/codec"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/filter"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
)

func balanceTestGroupID(id string) string {
	if kerneltype.IsNextGen() {
		return strings.Replace(id, "_tidb_", "_tidb_ks42_", 1)
	}
	return id
}

func balanceTestKey(key string) string {
	if !kerneltype.IsNextGen() {
		return key
	}
	prefix := codec.MakeKeyspacePrefix(codec.TxnKeyspaceModePrefix, 42)
	return string(codec.EncodeBytes(append(prefix, []byte(key)...)))
}

type affinityBalanceTest struct {
	*mockcluster.Cluster
	*AffinityChecker
	tb testing.TB
}

func enableFastAffinityAvailabilityCheck(t testing.TB) {
	t.Helper()
	const fp = "github.com/tikv/pd/pkg/schedule/affinity/changeAvailabilityCheckInterval"
	require.NoError(t, failpoint.Enable(fp, "return(true)"))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(fp)) })
}

func newAffinityBalanceTestWithFastStoreScan(t testing.TB, stores uint64, zones ...string) *affinityBalanceTest {
	t.Helper()
	enableFastAffinityAvailabilityCheck(t)
	return newAffinityBalanceTest(t, stores, zones...)
}

func (f *affinityBalanceTest) waitForStoreScan(id string) {
	f.tb.Helper()
	leader := f.affinityManager.GetAffinityGroupState(id).LeaderStoreID
	for _, busy := range []bool{true, false} {
		f.SetStoreBusy(leader, busy)
		require.Eventually(f.tb, func() bool {
			return f.affinityManager.GetAffinityGroupState(id).AffinitySchedulingAllowed != busy
		}, 2*time.Second, 10*time.Millisecond)
	}
	f.SetStoreLastHeartbeatInterval(leader, -time.Hour)
	for _, region := range f.GetRegions() {
		f.affinityManager.GetAndCacheRegionAffinityGroupState(region)
	}
}

func newAffinityBalanceTest(t testing.TB, stores uint64, zones ...string) *affinityBalanceTest {
	t.Helper()
	re := require.New(t)
	tc := mockcluster.NewCluster(t.Context(), newAffinityTestOptions())
	for id := uint64(1); id <= stores; id++ {
		tc.AddRegionStore(id, 10)
		tc.SetStoreUp(id)
		// Keep stores connected however long a test runs.
		tc.SetStoreLastHeartbeatInterval(id, -time.Hour)
	}
	c := newTestAffinityChecker(t.Context(), tc, tc.PersistOptions)
	if len(zones) > 0 {
		for id := uint64(1); id <= stores; id++ {
			tc.SetStoreLabel(id, map[string]string{"zone": zones[(id-1)%uint64(len(zones))], "id": strconv.FormatUint(id, 10)})
		}
		rule := c.ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
		rule.LocationLabels = []string{"zone"}
		re.NoError(c.ruleManager.SetRule(rule))
	}
	return &affinityBalanceTest{Cluster: tc, AffinityChecker: c, tb: t}
}

func (f *affinityBalanceTest) group(id string, firstRegion, leader uint64, voters []uint64, keys ...string) {
	f.tb.Helper()
	keys = slices.Clone(keys)
	for i := range keys {
		keys[i] = balanceTestKey(keys[i])
	}
	group := &affinity.Group{ID: id, LeaderStoreID: leader, VoterStoreIDs: voters}
	require.NoError(f.tb, createAffinityGroupForTest(f.affinityManager, group, keyutil.KeyRange{
		StartKey: []byte(keys[0]),
		EndKey:   []byte(keys[len(keys)-1]),
	}))
	f.putAlignedRegions(firstRegion, leader, voters, keys...)
}

func (f *affinityBalanceTest) putAlignedRegions(firstRegion, leader uint64, voters []uint64, encodedKeys ...string) {
	f.tb.Helper()
	followers := slices.DeleteFunc(slices.Clone(voters), func(id uint64) bool { return id == leader })
	for i := 0; i+1 < len(encodedKeys); i++ {
		regionID := firstRegion + uint64(i)
		f.AddLeaderRegionWithRange(regionID, encodedKeys[i], encodedKeys[i+1], leader, followers...)
		f.PutRegion(f.GetRegion(regionID).Clone(core.SetApproximateSize(1)))
		_, aligned := f.affinityManager.GetAndCacheRegionAffinityGroupState(f.GetRegion(regionID))
		require.True(f.tb, aligned)
	}
}

func (f *affinityBalanceTest) seed(table string, firstRegion uint64, leaders ...uint64) []string {
	f.tb.Helper()
	return f.seedRegions(table, firstRegion, 1, []uint64{1, 2, 3}, leaders...)
}

func (f *affinityBalanceTest) seedRegions(table string, firstRegion uint64, regions int, voters []uint64, leaders ...uint64) []string {
	f.tb.Helper()
	return f.seedPartitions(table, 1, firstRegion, regions, voters, leaders...)
}

func (f *affinityBalanceTest) seedPartitions(table string, firstPartition int, firstRegion uint64, regions int, voters []uint64, leaders ...uint64) []string {
	f.tb.Helper()
	re := require.New(f.tb)
	ids := make([]string, len(leaders))
	changes := make([]affinity.GroupKeyRanges, len(leaders))
	keyAt := func(g, r int) string { return balanceTestKey(fmt.Sprintf("%s-%04d-%05d", table, g, r)) }
	for i := range leaders {
		ids[i] = balanceTestGroupID(fmt.Sprintf("_tidb_pt_%s_p%d", table, firstPartition+i))
		changes[i] = affinity.GroupKeyRanges{
			GroupID:   ids[i],
			KeyRanges: []keyutil.KeyRange{{StartKey: []byte(keyAt(i, 0)), EndKey: []byte(keyAt(i+1, 0))}},
		}
	}
	re.NoError(f.affinityManager.CreateAffinityGroups(changes))
	keys := make([]string, regions+1)
	for i, leader := range leaders {
		_, err := f.affinityManager.UpdateAffinityGroupPeers(ids[i], leader, voters)
		re.NoError(err)
		for r := range regions {
			keys[r] = keyAt(i, r)
		}
		keys[regions] = keyAt(i+1, 0)
		f.putAlignedRegions(firstRegion+uint64(i*regions), leader, voters, keys...)
	}
	return ids
}

func (f *affinityBalanceTest) policy(policy affinity.BalancePolicy, ids ...string) {
	f.tb.Helper()
	for _, id := range ids {
		_, err := f.affinityManager.UpdateAffinityGroupPolicy(id, policy)
		require.NoError(f.tb, err)
	}
}

func (f *affinityBalanceTest) setRules(rules ...*placement.Rule) {
	f.tb.Helper()
	for _, rule := range rules {
		if rule.GroupID == "" {
			rule.GroupID = placement.DefaultGroupID
		}
		require.NoError(f.tb, f.ruleManager.SetRule(rule))
	}
}

func (f *affinityBalanceTest) targetOperator(region *core.RegionInfo, group *affinity.GroupState) (*operator.Operator, affinityRelearnReason) {
	return f.createAffinityOperator(region, group, f.ruleManager.FitRegionWithoutCache(f.Cluster, region))
}

func (f *affinityBalanceTest) applyBalanceMove(op *operator.Operator, leader uint64) {
	f.tb.Helper()
	operator.ApplyOperator(f.Cluster, op)
	moved := f.GetRegion(op.RegionID())
	require.Equal(f.tb, leader, moved.GetLeader().GetStoreId())
	require.True(f.tb, f.ruleManager.FitRegionWithoutCache(f.Cluster, moved).IsSatisfied())
}

func (f *affinityBalanceTest) blockStore(id uint64, condition string) balanceStatus {
	f.tb.Helper()
	switch condition {
	case "removing":
		f.PutStore(f.GetStore(id).Clone(core.SetNodeState(metapb.NodeState_Removing)))
	case "down":
		f.SetStoreDown(id)
	case "special use":
		f.SetStoreLabel(id, map[string]string{filter.SpecialUseKey: filter.SpecialUseReserved})
	case "low space":
		f.UpdateRegionCount(id, core.InitClusterRegionThreshold)
		f.UpdateStorageRatio(id, 0.9, 0.1)
		require.True(f.tb, f.GetStore(id).IsLowSpace(f.GetLowSpaceRatio()))
	case "reject-leader":
		f.SetStoreLabel(id, map[string]string{"leader": "reject"})
		f.SetLabelProperty("reject-leader", "leader", "reject")
	case "evict-leader":
		require.NoError(f.tb, f.PauseLeaderTransfer(id, constant.In))
	case "busy":
		f.SetStoreBusy(id, true)
		return balanceTemporarilyBlocked
	case "store limit", "store limit and snapshots":
		f.SetStoreLimit(id, storelimit.AddPeer, 0.00006)
		f.ResetStoreLimit(id, storelimit.AddPeer, 0.000001)
		require.True(f.tb, f.GetStore(id).GetStoreLimit().Take(storelimit.RegionInfluence[storelimit.AddPeer], storelimit.AddPeer, constant.Medium))
		require.False(f.tb, f.GetStore(id).IsAvailable(storelimit.AddPeer, constant.Medium))
		if condition == "store limit and snapshots" {
			f.SetMaxSnapshotCount(1)
			f.UpdateSnapshotCount(id, 2)
		}
		return balanceTemporarilyBlocked
	default:
		f.tb.Fatalf("unknown store condition: %s", condition)
	}
	return balanceRejected
}
