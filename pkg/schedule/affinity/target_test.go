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

package affinity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/keyutil"
	pdtestutil "github.com/tikv/pd/pkg/utils/testutil"
)

var targetTestRange = pdtestutil.TxnKeyspaceRange(nonOverlappingRange.StartKey, nonOverlappingRange.EndKey)

type targetTest struct {
	*require.Assertions
	*Manager
	store   storage.Storage
	callsMu sync.Mutex
	calls   []GroupTarget
	reply   func(context.Context, []GroupTarget) (GroupTargetsResponse, error)
}

func newTargetTest(t *testing.T, ids ...string) *targetTest {
	return newTargetTestWithStorage(t, t.Context(), storage.NewStorageWithMemoryBackend(), ids...)
}

func newTargetTestWithStorage(t *testing.T, ctx context.Context, store storage.Storage, ids ...string) *targetTest {
	stores := core.NewStoresInfo()
	for id := uint64(1); id <= 4; id++ {
		stores.PutStore(core.NewStoreInfo(&metapb.Store{Id: id, NodeState: metapb.NodeState_Serving}, core.SetLastHeartbeatTS(time.Now())))
	}
	labels, err := labeler.NewRegionLabeler(ctx, store, 5*time.Second)
	require.NoError(t, err)
	manager, err := NewManager(ctx, store, stores, mockconfig.NewTestOptions(), labels)
	require.NoError(t, err)
	test := &targetTest{Assertions: require.New(t), Manager: manager, store: store}
	ranges := make([]GroupKeyRanges, len(ids))
	for i, id := range ids {
		ranges[i].GroupID = id
	}
	if len(ranges) > 0 {
		test.NoError(test.CreateAffinityGroups(ranges))
	}
	return test
}

func (test *targetTest) target(id string, leader uint64, voters ...uint64) GroupTarget {
	return GroupTarget{Expected: test.GetAffinityGroupState(id).Group, LeaderStoreID: leader, VoterStoreIDs: voters}
}

func (test *targetTest) stored(id string) *Group {
	value, err := test.store.LoadAffinityGroup(id)
	test.NoError(err)
	group := &Group{}
	test.NoError(json.Unmarshal([]byte(value), group))
	return group
}

func (test *targetTest) write(want []string, targets ...GroupTarget) {
	written, err := test.UpdateAffinityGroupTargets(test.ctx, targets)
	test.NoError(err)
	test.Equal(want, written.WrittenGroupIDs)
}

func (test *targetTest) useWriter(reply func(context.Context, []GroupTarget) (GroupTargetsResponse, error)) {
	test.reply = reply
	test.SetTargetWriter(test)
}

func (test *targetTest) WriteGroupTargets(ctx context.Context, targets []GroupTarget) (GroupTargetsResponse, error) {
	test.callsMu.Lock()
	test.calls = append(test.calls, targets...)
	test.callsMu.Unlock()
	return test.reply(ctx, targets)
}

func (test *targetTest) observedWrites() []GroupTarget {
	test.callsMu.Lock()
	defer test.callsMu.Unlock()
	return slices.Clone(test.calls)
}

func (test *targetTest) observe(id string, voters ...uint64) {
	test.ObserveAvailableRegion(targetRegion(voters...), test.GetAffinityGroupState(id))
	synctest.Wait()
}

func targetRegion(voters ...uint64) *core.RegionInfo {
	return generateRegionForTest(10, voters, targetTestRange)
}

func TestTargetPolicyMismatchClassification(t *testing.T) {
	for _, tc := range []struct {
		name         string
		expectedRev  int64
		recreated    bool
		policy       BalancePolicy
		wantMismatch bool
	}{
		{name: "policy changed without revision", policy: BalancePolicyFixed, wantMismatch: true},
		{name: "same group and policy with stale revision", expectedRev: 1},
		{name: "recreated with same policy", expectedRev: 1, recreated: true},
		{name: "recreated with different policy", expectedRev: 1, recreated: true, policy: BalancePolicyAuto},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newTargetTest(t, "g")
			target := test.target("g", 1, 1, 2)
			target.ExpectedModRevision = tc.expectedRev
			stored := test.stored("g")
			if tc.recreated {
				stored.CreateTimestamp++
			}
			stored.BalancePolicy = tc.policy
			test.NoError(test.store.RunInTxn(t.Context(), func(txn kv.Txn) error {
				return test.store.SaveAffinityGroup(txn, "g", stored)
			}))
			test.storage = &revisionedTargetStorage{AffinityStorage: test.store, revision: 2}

			reply, err := test.UpdateAffinityGroupTargets(t.Context(), []GroupTarget{target})
			test.NoError(err)
			test.Empty(reply.WrittenGroupIDs)
			if tc.wantMismatch {
				test.Equal([]string{"g"}, reply.PolicyMismatchGroupIDs)
			} else {
				test.Empty(reply.PolicyMismatchGroupIDs)
			}
			test.Zero(test.stored("g").LeaderStoreID)
			test.Equal(tc.policy, test.GetAffinityGroupState("g").BalancePolicy)
		})
	}
}

func TestTargetCASRejectsSameSecondRecreationWithMatchingPeers(t *testing.T) {
	test := newTargetTest(t, "g")
	target := test.target("g", 2, 1, 2, 3)
	target.ExpectedModRevision = 10
	recreated := target.result()
	test.NoError(test.store.DeleteAffinityGroup(test.store, "g"))
	test.NoError(test.store.SaveAffinityGroup(test.store, "g", recreated))
	test.storage = &revisionedTargetStorage{AffinityStorage: test.store, revision: 13}

	for _, revision := range []int64{10, 13, 0} {
		target.ExpectedModRevision = revision
		response, err := test.UpdateAffinityGroupTargets(t.Context(), []GroupTarget{target})
		test.NoError(err)
		switch revision {
		case 10:
			test.Empty(response.WrittenGroupIDs)
			test.Empty(response.WrittenRevisions)
			test.Equal([]string{"g"}, response.StaleGroupIDs)
		case 13, 0:
			test.Equal([]string{"g"}, response.WrittenGroupIDs)
			test.Equal(map[string]int64{"g": 13}, response.WrittenRevisions)
		}
		test.Equal(recreated, test.stored("g"))
	}
}

func TestClassicFirstWinMatrix(t *testing.T) {
	for _, tc := range []struct {
		name      string
		policy    BalancePolicy
		hasTarget bool
	}{
		{"implicit auto", "", false},
		{"explicit auto", BalancePolicyAuto, false},
		{"fixed and empty", BalancePolicyFixed, false},
		{"fixed and placed", BalancePolicyFixed, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				test := newTargetTest(t)
				ranges := createGroupForTest(test.Assertions, test.Manager, "g", 1)
				if tc.hasTarget {
					_, err := test.UpdateAffinityGroupPeers("g", 1, []uint64{1, 2})
					test.NoError(err)
				}
				if tc.policy != "" {
					test.loseNextTxnReply()
					_, err := test.UpdateAffinityGroupPolicy("g", tc.policy)
					test.ErrorIs(err, errAffinityTxn)
				}
				test.ExpireAffinityGroup("g")
				region := generateRegionForTest(1, []uint64{2, 1}, ranges[0])
				before, aligned := test.GetAndCacheRegionAffinityGroupState(region)
				test.False(aligned)
				test.Empty(before.BalancePolicy)
				test.ObserveAvailableRegion(region, before)
				if tc.policy.IsFixed() {
					test.Equal(tc.policy, test.GetAffinityGroupState("g").BalancePolicy)
					test.Equal(tc.hasTarget, test.stored("g").LeaderStoreID == 1)
					test.ObserveAvailableRegion(region, test.GetAffinityGroupState("g"))
				}
				state, aligned := test.GetAndCacheRegionAffinityGroupState(region)
				test.True(aligned)
				test.Equal(tc.policy, state.BalancePolicy)
				test.Equal(uint64(2), state.LeaderStoreID)
				test.Equal(state.Group, *test.stored("g"))
			})
		})
	}
	t.Run("leader switch", testClassicLeaderSwitch)
	t.Run("leader evicted during replay", testClassicLeaderEviction)
}

func testClassicLeaderSwitch(t *testing.T) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		previous := newTargetTest(t, "loaded", "empty")
		previous.write([]string{"loaded"}, previous.target("loaded", 1, 1, 2, 3))
		persisted := previous.stored("loaded")
		test := newTargetTestWithStorage(t, t.Context(), previous.store)
		state := test.GetAffinityGroupState
		test.False(state("loaded").AffinitySchedulingAllowed)
		test.False(state("loaded").RegularSchedulingAllowed)
		test.observe("loaded", 3, 1, 2)
		test.Equal(persisted, test.stored("loaded"))
		test.False(state("loaded").AffinitySchedulingAllowed)

		stores := test.storeSetInformer.(*core.StoresInfo)
		healthy := stores.GetStore(1)
		stores.PutStore(healthy.Clone(core.SetLastHeartbeatTS(time.Now().Add(-time.Minute))))
		test.observe("loaded", 1, 2, 3)
		test.False(state("loaded").AffinitySchedulingAllowed)
		stores.PutStore(healthy)
		test.observe("loaded", 1, 2, 3)
		test.True(state("loaded").AffinitySchedulingAllowed)
		test.Equal(*persisted, state("loaded").Group)

		test.observe("empty", 3, 1, 2)
		test.True(state("empty").AffinitySchedulingAllowed)
		test.Equal(uint64(3), test.stored("empty").LeaderStoreID)
		test.ExpireAffinityGroup("empty")
		test.observe("empty", 1, 2, 4)
		test.True(state("empty").AffinitySchedulingAllowed)
		test.Equal([]uint64{1, 2, 4}, test.stored("empty").VoterStoreIDs)

		test.DegradeAffinityGroup("loaded")
		stale := state("loaded")
		test.checkGroupsAvailability()
		test.True(state("loaded").AffinitySchedulingAllowed)
		test.ObserveAvailableRegion(targetRegion(3, 1, 2), stale)
		test.Equal(persisted, test.stored("loaded"))

		test.DegradeAffinityGroup("loaded")
		test.interceptTxns(func(ctx context.Context, apply func(kv.Txn) error) error {
			stores.PutStore(stores.GetStore(4).Clone(core.SetLastHeartbeatTS(time.Now().Add(-time.Minute))))
			test.checkGroupsAvailability()
			return test.store.RunInTxn(ctx, apply)
		})
		test.observe("loaded", 3, 1, 2)
		test.True(state("loaded").AffinitySchedulingAllowed)
		test.Equal(persisted, test.stored("loaded"))
	})
}

func testClassicLeaderEviction(t *testing.T) {
	t.Helper()
	test := newTargetTest(t, "g")
	test.checkGroupsAvailability()
	test.write([]string{"g"}, test.target("g", 1, 1, 2, 3))
	test.ExpireAffinityGroup("g")
	expired := test.GetAffinityGroupState("g")
	transactions := 0
	test.interceptTxns(func(ctx context.Context, apply func(kv.Txn) error) error {
		transactions++
		err := test.store.RunInTxn(ctx, apply)
		test.applyStoreConditions(map[uint64]storeCondition{1: storeLeaderEvicted})
		return err
	})
	test.ObserveAvailableRegion(targetRegion(1, 2, 3), expired)
	test.Equal(1, transactions)
	test.Equal(expired, test.GetAffinityGroupState("g"))
}

func TestUpdateAffinityGroupTargetsValidation(t *testing.T) {
	test := newTargetTest(t, "g", "h")
	valid := test.target("g", 1, 1, 2)
	negativeRevision, invalidID := valid, valid
	negativeRevision.ExpectedModRevision = -1
	invalidID.Expected.ID = "bad id"
	for reason, targets := range map[string][]GroupTarget{
		"no targets provided":             nil,
		"duplicate group":                 {valid, test.target("g", 2, 1, 2)},
		"leader store ID and voter store": {test.target("g", 0)},
		"revision must be non-negative":   {negativeRevision},
		"bad id":                          {test.target("h", 1, 1, 2), invalidID},
	} {
		_, err := test.UpdateAffinityGroupTargets(t.Context(), targets)
		test.ErrorContains(err, reason)
	}
	test.Zero(test.stored("g").LeaderStoreID)
	test.Zero(test.stored("h").LeaderStoreID, "validation must precede all writes")
	test.applyStoreConditions(map[uint64]storeCondition{4: storeDown})
	valid.Expected.CreateTimestamp++
	success := test.target("h", 2, 3, 2, 1)
	for _, skipped := range []GroupTarget{
		{Expected: Group{ID: "missing"}, LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2}},
		valid,
		test.target("g", 1, 1, 4),
	} {
		test.write([]string{"h"}, skipped, success)
	}
	test.Zero(test.stored("g").LeaderStoreID)
	test.Equal([]uint64{1, 2, 3}, test.GetAffinityGroupState(success.Expected.ID).VoterStoreIDs)
}

func testAdminTargetUsesStoreConditionsAtCommit(t *testing.T) {
	t.Helper()
	test := newTargetTest(t, "g")
	test.checkGroupsAvailability()
	test.interceptTxns(func(ctx context.Context, apply func(kv.Txn) error) error {
		err := test.store.RunInTxn(ctx, apply)
		test.applyStoreConditions(map[uint64]storeCondition{2: storeRemoving})
		return err
	})

	state, err := test.UpdateAffinityGroupPeers("g", 1, []uint64{1, 2, 3})
	test.NoError(err)
	test.False(state.AffinitySchedulingAllowed)
	test.applyStoreConditions(map[uint64]storeCondition{2: storeRemoving})
	test.False(test.GetAffinityGroupState("g").AffinitySchedulingAllowed)
}

func TestAdminTargetRecreatesGroup(t *testing.T) {
	for _, tc := range []struct {
		name           string
		scan, recreate bool
	}{
		{"recreate before scan", false, true},
		{"recreate after scan", true, true},
		{"same peers before scan", false, false},
		{"same peers after scan", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				test := newTargetTest(t)
				ranges := createGroupForTest(test.Assertions, test.Manager, "g", 1)
				if tc.scan {
					test.checkGroupsAvailability()
				}
				voters := []uint64{1, 2, 3}
				_, err := test.UpdateAffinityGroupPeers("g", 1, voters)
				test.NoError(err)
				for _, change := range []func(string){nil, test.DegradeAffinityGroup, test.ExpireAffinityGroup} {
					_, aligned := test.GetAndCacheRegionAffinityGroupState(generateRegionForTest(1, voters, ranges[0]))
					test.True(aligned)
					before := test.GetAffinityGroupState("g")
					test.Equal(1, before.AffinityRegionCount)
					want := before.Group
					if tc.recreate {
						test.RLock()
						cached, aligned := len(test.regions), test.affinityRegionCount
						test.RUnlock()
						test.Equal(1, cached)
						test.Equal(1, aligned)
						want.CreateTimestamp++
						want.BalancePolicy = BalancePolicyFixed
						test.interceptTxns(func(ctx context.Context, apply func(kv.Txn) error) error {
							if err := test.store.SaveAffinityGroup(test.store, "g", &want); err != nil {
								return err
							}
							if tc.scan {
								test.applyStoreConditions(map[uint64]storeCondition{2: storeLeaderEvicted})
							}
							return test.store.RunInTxn(ctx, apply)
						})
					} else if change != nil {
						change("g")
						before = test.GetAffinityGroupState("g")
					}
					leader := uint64(1)
					if tc.recreate {
						leader = 2
					}
					state, err := test.UpdateAffinityGroupPeers("g", leader, []uint64{3, 2, 1})
					test.NoError(err)
					want.LeaderStoreID = leader
					test.Equal(want, state.Group)
					test.Equal(&want, test.stored("g"))
					test.Equal(1, state.RangeCount)
					test.Zero(state.AffinityRegionCount)
					test.Equal(!tc.recreate || !tc.scan, state.AffinitySchedulingAllowed)
					test.False(state.RegularSchedulingAllowed)
					if tc.recreate {
						test.NotSame(before.groupInfoPtr, state.groupInfoPtr)
						test.Equal(uint64(2), state.affinityVer)
						test.Zero(state.RegionCount)
						test.RLock()
						cached, aligned := len(test.regions), test.affinityRegionCount
						test.RUnlock()
						test.Zero(cached)
						test.Zero(aligned)
						break
					}
					test.Same(before.groupInfoPtr, state.groupInfoPtr)
					test.Equal(before.affinityVer+1, state.affinityVer)
				}
			})
		})
	}
}
func testFirstGroupRejectsRemovingStoreBeforeScan(t *testing.T) {
	t.Helper()
	test := newTargetTest(t)
	stores := test.storeSetInformer.(*core.StoresInfo)
	stores.PutStore(stores.GetStore(2).Clone(core.SetNodeState(metapb.NodeState_Removing)))
	test.checkGroupsAvailability()
	test.NoError(test.CreateAffinityGroups([]GroupKeyRanges{{GroupID: "g"}}))

	_, err := test.UpdateAffinityGroupPeers("g", 1, []uint64{1, 2})
	test.ErrorContains(err, "store 2 is removing")
	test.write([]string{}, test.target("g", 1, 1, 2))
	test.Zero(test.stored("g").LeaderStoreID)
}

func testUpdateAffinityGroupTargetsReplayPreservesConcurrentExpiration(t *testing.T) {
	t.Helper()
	test := newTargetTest(t, "g")
	test.checkGroupsAvailability()
	target := test.target("g", 1, 1, 2)
	test.write([]string{"g"}, target)
	before := test.GetAffinityGroupState("g")
	var expired *GroupState
	test.interceptTxns(func(ctx context.Context, apply func(kv.Txn) error) error {
		err := test.store.RunInTxn(ctx, apply)
		var ok bool
		expired, ok = test.ExpireAffinityGroupIf(before, false)
		test.True(ok)
		return err
	})

	test.write([]string{"g"}, target)
	test.Equal(expired, test.GetAffinityGroupState("g"))
}

func TestUpdateAffinityGroupTargetsContextCancellation(t *testing.T) {
	t.Run("canceled after locking metadata", func(t *testing.T) {
		test := newTargetTest(t, "g")
		targets := []GroupTarget{test.target("g", 1, 1, 2)}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		transactions := 0
		test.interceptTxns(func(txnCtx context.Context, apply func(kv.Txn) error) error {
			transactions++
			return test.store.RunInTxn(txnCtx, apply)
		})
		const hook = "github.com/tikv/pd/pkg/schedule/affinity/afterLockGroupTarget"
		test.NoError(failpoint.EnableCall(hook, func() { cancel() }))
		defer func() { test.NoError(failpoint.Disable(hook)) }()
		written, err := test.UpdateAffinityGroupTargets(ctx, targets)
		test.Zero(transactions)
		test.ErrorIs(err, context.Canceled)
		test.Empty(written.WrittenGroupIDs)
	})

	synctest.Test(t, func(t *testing.T) {
		managerCtx, stopManager := context.WithCancel(t.Context())
		defer stopManager()
		test := newTargetTestWithStorage(t, managerCtx, storage.NewStorageWithMemoryBackend(), "first", "second")
		targets := []GroupTarget{test.target("first", 1, 1, 2), test.target("second", 1, 1, 2)}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		transactions := 0
		test.interceptTxns(func(txnCtx context.Context, apply func(kv.Txn) error) error {
			transactions++
			err := test.store.RunInTxn(txnCtx, apply)
			cancel()
			return err
		})
		written, err := test.UpdateAffinityGroupTargets(ctx, targets)
		test.ErrorIs(err, context.Canceled)
		test.Equal([]string{"first"}, written.WrittenGroupIDs)
		test.Equal(1, transactions)
		test.Equal(targets[0].result(), test.stored("first"))
		test.Zero(test.stored("second").LeaderStoreID)

		test.interceptTxns(func(txnCtx context.Context, _ func(kv.Txn) error) error {
			stopManager()
			<-txnCtx.Done()
			return txnCtx.Err()
		})
		var writerErr error
		test.useWriter(func(writerCtx context.Context, targets []GroupTarget) (GroupTargetsResponse, error) {
			requestCtx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			written, err = test.UpdateAffinityGroupTargets(requestCtx, targets)
			writerErr = writerCtx.Err()
			return written, err
		})
		test.observe("second", 1, 2)
		test.ErrorIs(err, context.Canceled, "the Manager cancels the in-flight transaction")
		test.ErrorIs(writerErr, context.Canceled)
		test.Empty(written.WrittenGroupIDs)
		synctest.Sleep(time.Second)
		test.observe("second", 1, 2)
		test.Equal(targets[1:], test.calls, "a stopped Manager sends no further requests")
	})
}

func TestRecreatedGroupKeepsRangeConflict(t *testing.T) {
	for _, scenario := range []string{"watch", "stale write", "new write", "conflicting watch", "conflicting policy"} {
		t.Run(scenario, func(t *testing.T) {
			test := newTargetTest(t, "g", "h")
			test.write([]string{"g"}, test.target("g", 1, 1, 2, 3))
			test.checkGroupsAvailability()
			test.NoError(test.UpdateAffinityGroupKeyRanges([]GroupKeyRanges{{GroupID: "g", KeyRanges: []keyutil.KeyRange{targetTestRange}}}, nil))
			_, hit := test.GetAndCacheRegionAffinityGroupState(targetRegion(1, 2, 3))
			test.True(hit)
			conflict := strings.HasPrefix(scenario, "conflicting")
			if conflict {
				ranges := GroupKeyRanges{GroupID: "h", KeyRanges: []keyutil.KeyRange{targetTestRange}}
				data, err := json.Marshal(MakeLabelRule(ranges))
				test.NoError(err)
				rule, err := labeler.NewLabelRuleFromJSON(data)
				test.NoError(err)
				test.SyncKeyRangesBatch([]LabelRuleChange{NewLabelRuleChange(rule.ID, rule)})
				test.ReconcileRangeConflicts()
				test.False(test.GetAffinityGroupState("g").AffinitySchedulingAllowed)
			}
			old := test.GetAffinityGroupState("g").Group
			recreated := old
			recreated.CreateTimestamp++
			if conflict {
				test.SyncGroupFromEtcdWithRevision(&old, 1)
			}
			test.NoError(test.store.SaveAffinityGroup(test.store, "g", &recreated))
			target := test.target("g", 2, 1, 2, 3)
			switch scenario {
			case "watch", "conflicting watch":
				test.SyncGroupFromEtcdWithRevision(&recreated, 2)
				test.SyncGroupFromEtcdWithRevision(&old, 1)
			case "stale write":
				test.write([]string{}, target)
			case "new write":
				target.Expected = recreated
				test.write([]string{"g"}, target)
				recreated.LeaderStoreID = 2
			case "conflicting policy":
				_, err := test.UpdateAffinityGroupPolicy("g", BalancePolicyFixed)
				test.NoError(err)
				recreated.BalancePolicy = BalancePolicyFixed
			}
			state := test.GetAffinityGroupState("g")
			test.Equal(recreated, state.Group)
			test.Zero(state.RegionCount)
			test.Equal(1, state.RangeCount)
			test.Equal(conflict, state.RegularSchedulingAllowed)
			test.Equal(!conflict, state.AffinitySchedulingAllowed)
			if conflict {
				test.SyncKeyRangesBatch([]LabelRuleChange{{ID: GetLabelRuleID("h")}})
				test.ReconcileRangeConflicts()
				test.True(test.GetAffinityGroupState("g").AffinitySchedulingAllowed)
			}
		})
	}
}
func TestFirstWinStoreConditions(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"write eligibility", testTargetWriteStoreConditions},
		{"before scan and on watch", testFirstWinBeforeStoreScanAndWatch},
		{"admin store change at commit", testAdminTargetUsesStoreConditionsAtCommit},
		{"removing store before scan", testFirstGroupRejectsRemovingStoreBeforeScan},
		{"replay after concurrent expiry", testUpdateAffinityGroupTargetsReplayPreservesConcurrentExpiration},
		{"purged voter", testFirstWinDoesNotRestoreTargetWithPurgedVoter},
	} {
		t.Run(tc.name, tc.run)
	}
}

func testTargetWriteStoreConditions(t *testing.T) {
	t.Helper()
	for _, change := range []string{"busy", "deleted"} {
		t.Run(change, func(t *testing.T) {
			test := newTargetTest(t, "replay", "change", "healthy")
			test.checkGroupsAvailability()
			replay := test.target("replay", 1, 1, 2)
			test.write([]string{"replay", "change"}, replay, test.target("change", 3, 1, 3))
			test.ExpireAffinityGroup("replay")
			changeTarget := test.target("change", 1, 1, 2)
			healthy := test.target("healthy", 3, 1, 3)
			if change == "busy" {
				test.applyStoreConditions(map[uint64]storeCondition{1: storeBusy})
			} else {
				stores := test.storeSetInformer.(*core.StoresInfo)
				stores.DeleteStore(stores.GetStore(2))
			}
			test.storage = &revisionedTargetStorage{AffinityStorage: test.store, revision: 13}
			response, err := test.UpdateAffinityGroupTargets(t.Context(), []GroupTarget{replay, changeTarget, healthy})
			test.NoError(err)
			test.Equal([]string{"replay", "healthy"}, response.WrittenGroupIDs)
			test.Equal(map[string]int64{"replay": 13, "healthy": 14}, response.WrittenRevisions)
			test.False(test.GetAffinityGroupState("replay").AffinitySchedulingAllowed)
			test.True(test.GetAffinityGroupState("replay").RegularSchedulingAllowed)
			test.Equal(&changeTarget.Expected, test.stored("change"))
			test.Equal(healthy.result(), test.stored("healthy"))
			if change == "deleted" {
				replay.ExpectedModRevision = 13
				response, err = test.UpdateAffinityGroupTargets(t.Context(), []GroupTarget{replay})
				test.NoError(err)
				test.Equal([]string{"replay"}, response.WrittenGroupIDs)
				test.Equal(map[string]int64{"replay": 13}, response.WrittenRevisions)
				test.False(test.GetAffinityGroupState("replay").AffinitySchedulingAllowed)
			}
		})
	}
}

func testFirstWinBeforeStoreScanAndWatch(t *testing.T) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		store := storage.NewStorageWithMemoryBackend()
		loaded := &Group{ID: "loaded", LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 3}}
		require.NoError(t, store.SaveAffinityGroup(store, loaded.ID, loaded))
		test := newTargetTestWithStorage(t, t.Context(), store, "empty")
		state := test.GetAffinityGroupState
		test.useWriter(test.UpdateAffinityGroupTargets)
		test.False(state("loaded").AffinitySchedulingAllowed)
		test.observe("loaded", 2, 1, 3)
		test.Empty(test.calls, "a loaded target waits for the first store check")
		test.Equal(loaded, test.stored("loaded"))

		empty := test.target("empty", 2, 1, 2, 3)
		test.observe("empty", 2, 1, 3)
		test.Equal([]GroupTarget{empty}, test.calls)
		test.Equal(empty.result(), test.stored("empty"))
		test.checkGroupsAvailability()
		test.True(state("loaded").AffinitySchedulingAllowed)
		test.False(state("empty").AffinitySchedulingAllowed, "the confirmed write waits for the watcher")

		test.ExpireAffinityGroup("loaded")
		stores := test.storeSetInformer.(*core.StoresInfo)
		for _, id := range []uint64{1, 2, 3} {
			stores.PutStore(stores.GetStore(id).Clone(core.SetLastHeartbeatTS(time.Now().Add(time.Hour))))
		}
		stores.PutStore(stores.GetStore(2).Clone(core.SetStoreStats(&pdpb.StoreStats{IsBusy: true})))
		test.checkGroupsAvailability()
		loaded.LeaderStoreID = 2
		test.SyncGroupFromEtcdWithRevision(loaded, 2)
		degraded := state(loaded.ID)
		test.Equal(*loaded, degraded.Group)
		test.False(degraded.RegularSchedulingAllowed)
		test.False(degraded.AffinitySchedulingAllowed)
		time.Sleep(time.Second)
		test.SyncGroupFromEtcdWithRevision(loaded, 3)
		test.False(state(loaded.ID).RegularSchedulingAllowed)
		time.Sleep(time.Duration(defaultDegradedExpirationSeconds) * time.Second)
		test.True(state(loaded.ID).RegularSchedulingAllowed)
		test.SyncGroupFromEtcdWithRevision(loaded, 4)
		test.True(state(loaded.ID).RegularSchedulingAllowed)
	})
}

func TestFirstWinSingleFlightAndGlobalBackoff(t *testing.T) {
	writeErr := errors.New("404 Not Found")
	for _, tc := range []struct {
		name         string
		response     GroupTargetsResponse
		err          error
		wantFailures float64
	}{
		{name: "failed", err: writeErr, wantFailures: 2},
		{name: "not ready", err: fmt.Errorf("PD leader is not found: %w", ErrTargetWriterNotReady)},
		{
			name:         "partial stale",
			response:     GroupTargetsResponse{StaleGroupIDs: []string{"h"}},
			err:          writeErr,
			wantFailures: 1,
		},
		{
			name: "partial stale and policy mismatch",
			response: GroupTargetsResponse{
				StaleGroupIDs:          []string{"h"},
				PolicyMismatchGroupIDs: []string{"h"},
			},
			err:          writeErr,
			wantFailures: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				test := newTargetTest(t, "g", "h", "i", "j")
				failures := testutil.ToFloat64(targetWriteFailureCounter)
				release := make(chan struct{})
				defer close(release)
				test.useWriter(func(_ context.Context, targets []GroupTarget) (GroupTargetsResponse, error) {
					count := len(test.observedWrites())
					if count <= 3 {
						<-release
					}
					if count == 3 {
						return tc.response, tc.err
					}
					written := make([]string, 0, len(targets))
					for _, target := range targets {
						written = append(written, target.Expected.ID)
					}
					return GroupTargetsResponse{WrittenGroupIDs: written}, nil
				})
				g, h := test.target("g", 1, 1, 2), test.target("h", 1, 1, 2)
				i, j := test.target("i", 1, 1, 2), test.target("j", 1, 1, 2)
				test.observe("g", 1, 2)
				test.observe("h", 1, 2)
				test.observe("i", 1, 2)
				test.Equal([]GroupTarget{g}, test.calls, "only one request can be in flight")
				release <- struct{}{}
				synctest.Wait()
				test.Equal([]GroupTarget{g, h, i}, test.calls, "queued groups are sent together")
				test.observe("j", 1, 2)
				release <- struct{}{}
				synctest.Wait()
				test.Len(test.calls, 3, "failure drops pending observations")
				test.observe("j", 1, 2)
				test.Len(test.calls, 3, "failure delays all groups")
				for _, id := range []string{"h", "i", "j"} {
					test.Zero(test.GetAffinityGroupState(id).LeaderStoreID, "failed and queued candidates must not install targets")
				}
				test.Equal(failures+tc.wantFailures, testutil.ToFloat64(targetWriteFailureCounter))

				synctest.Sleep(time.Second - time.Millisecond)
				test.Equal([]GroupTarget{g, h, i}, test.observedWrites())
				synctest.Sleep(time.Millisecond)
				want := []GroupTarget{g, h, i, h, i}
				switch {
				case errors.Is(tc.err, ErrTargetWriterNotReady):
					test.Equal([]GroupTarget{g, h, i}, test.calls, "a request that was never sent need not be retried")
					test.observe("h", 1, 2)
					want = []GroupTarget{g, h, i, h}
				case len(tc.response.StaleGroupIDs) > 0:
					want = []GroupTarget{g, h, i, i}
				}
				test.Equal(want, test.calls, "j's unsent observation was dropped")
				test.Zero(test.GetAffinityGroupState("h").LeaderStoreID, "HTTP success waits for the watcher")
				test.observe("j", 1, 2)
				test.Equal(append(want, j), test.calls, "success does not delay other groups")
			})
		})
	}
}

func TestFirstWinSkippedGroupDoesNotBlockPatrol(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		skipped := make([]string, 0, 1024)
		for index := range 1024 {
			skipped = append(skipped, fmt.Sprintf("a%04d", index))
		}
		first := skipped[0]
		pd := newTargetTest(t, append(skipped, "b", "c")...)
		pd.applyStoreConditions(map[uint64]storeCondition{1: storeDown})
		test := newTargetTestWithStorage(t, t.Context(), pd.store)
		failures := testutil.ToFloat64(targetWriteFailureCounter)
		release := make(chan struct{})
		defer close(release)
		var written []string
		test.useWriter(func(ctx context.Context, targets []GroupTarget) (GroupTargetsResponse, error) {
			test.LessOrEqual(len(targets), 128)
			if targets[0].Expected.ID == first {
				<-release
			}
			ids, err := pd.UpdateAffinityGroupTargets(ctx, targets)
			written = append(written, ids.WrittenGroupIDs...)
			return ids, err
		})

		b := test.target("b", 2, 2, 3)
		c := test.target("c", 3, 3, 4)
		want := make([]GroupTarget, 0, len(skipped)+2)
		for _, id := range skipped {
			want = append(want, test.target(id, 1, 1, 2))
		}
		want = append(want, b, c)
		region := targetRegion(1, 2)
		firstPatrol := time.Now()
		for patrol := range 3 {
			start := firstPatrol.Add(time.Duration(patrol) * time.Second)
			before := len(test.calls)
			expected := want
			if patrol > 0 {
				// b and c are confirmed and still waiting for the watcher.
				expected = want[:len(skipped)]
			}
			test.observe(first, 1, 2)
			for _, id := range skipped[1:] {
				test.ObserveAvailableRegion(region, test.GetAffinityGroupState(id))
			}
			test.observe("b", 2, 3)
			test.observe("c", 3, 4)
			test.observe(first, 1, 2) // Queue a repeat of the in-flight request.
			test.Equal(want[:1], test.calls[before:])
			release <- struct{}{}
			synctest.Wait()

			test.Equal(start, time.Now(), "the queued groups drain without waiting for a cooldown")
			test.Equal([]string{"b", "c"}, written)
			test.Equal(expected, test.calls[before:])
			test.Zero(pd.stored(first).LeaderStoreID)
			test.Equal(b.result(), pd.stored("b"))
			test.Equal(c.result(), pd.stored("c"))

			time.Sleep(time.Second - time.Millisecond)
			for _, target := range []GroupTarget{want[0], b, c} {
				test.observe(target.Expected.ID, target.VoterStoreIDs...)
			}
			test.Len(test.calls, before+len(expected), "reobserved groups are cooling down or awaiting the watcher")
			time.Sleep(time.Millisecond)
		}
		test.Equal(failures+float64(3*len(skipped)), testutil.ToFloat64(targetWriteFailureCounter))
	})
}

func TestObserveAvailableRegionRejectsStaleRevision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newTargetTest(t, "g")
		before, err := test.UpdateAffinityGroupPeers("g", 2, []uint64{1, 2})
		test.NoError(err)
		test.applyStoreConditions(map[uint64]storeCondition{2: storeDown})
		test.SyncGroupFromEtcdWithRevision(&before.Group, 1)
		observed := test.GetAffinityGroupState("g")
		// Deliver the watch event for an admin PUT that kept the same peers.
		test.SyncGroupFromEtcdWithRevision(&before.Group, 2)
		current := test.GetAffinityGroupState("g")
		test.Equal(observed.affinityVer, current.affinityVer)
		test.Equal(observed.Group, current.Group)
		test.useWriter(func(context.Context, []GroupTarget) (GroupTargetsResponse, error) {
			return GroupTargetsResponse{WrittenGroupIDs: []string{"g"}, WrittenRevisions: map[string]int64{"g": 3}}, nil
		})

		region := targetRegion(1, 3)
		test.ObserveAvailableRegion(region, observed)
		synctest.Wait()
		test.Empty(test.calls)
		test.Equal(current, test.GetAffinityGroupState("g"))

		test.observe("g", 1, 3)
		test.Len(test.calls, 1)
		test.Equal(int64(2), test.calls[0].ExpectedModRevision)
		test.Equal(current.Group, test.GetAffinityGroupState("g").Group, "the reply leaves the target unchanged until the watch event")
		test.SyncGroupFromEtcdWithRevision(test.calls[0].result(), 3)
		test.Equal(*test.calls[0].result(), test.GetAffinityGroupState("g").Group)
	})
}

func TestFirstWinPatrolOrder(t *testing.T) {
	t.Run("store recovery waits for watch", testFirstWinStoreRecoveryWaitsForReconciliation)
	t.Run("confirmation waits for watch", testFirstWinConfirmationWaitsForReconciliation)
	type expectedWrite struct {
		groupID string
		leader  uint64
	}
	for _, tc := range []struct {
		name                              string
		queued                            []uint64
		writes                            []expectedWrite
		replyErr                          error
		blocker, confirmed, full, expires bool
	}{
		{name: "skipped", queued: []uint64{1}, writes: []expectedWrite{{groupID: "g", leader: 2}}},
		{name: "confirmed", queued: []uint64{1}, writes: []expectedWrite{{groupID: "g", leader: 2}}, confirmed: true, expires: true},
		{name: "unrelated failure", writes: []expectedWrite{{groupID: "h", leader: 4}}, blocker: true, replyErr: errors.New("PD unavailable")},
		{
			name:      "queued relearn first",
			queued:    []uint64{2, 1},
			writes:    []expectedWrite{{groupID: "h", leader: 4}, {groupID: "g", leader: 2}},
			blocker:   true,
			confirmed: true,
			expires:   true,
		},
		{name: "stored before second", queued: []uint64{1, 3}, writes: []expectedWrite{{groupID: "g", leader: 2}}},
		{name: "stored after second", queued: []uint64{3, 1}, writes: []expectedWrite{{groupID: "g", leader: 2}, {groupID: "g", leader: 3}}},
		{name: "not ready", queued: []uint64{3, 1}, writes: []expectedWrite{{groupID: "g", leader: 2}}, replyErr: ErrTargetWriterNotReady},
		{name: "ambiguous failure", queued: []uint64{3, 1}, writes: []expectedWrite{{groupID: "g", leader: 2}}, replyErr: errors.New("HTTP 500"), expires: true},
		{name: "unavailable queued candidate", queued: []uint64{2, 1}, writes: []expectedWrite{{groupID: "h", leader: 4}}, blocker: true},
		{name: "full queue", queued: []uint64{1}, writes: []expectedWrite{{groupID: "g", leader: 2}}, full: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				test := newTargetTest(t, "g", "h")
				stored := test.target("g", 1, 1, 2).result()
				test.SyncGroupFromEtcdWithRevision(stored, 1)
				test.checkGroupsAvailability()
				test.ExpireAffinityGroup("g")
				release := make(chan struct{})
				defer close(release)
				test.useWriter(func(_ context.Context, batch []GroupTarget) (GroupTargetsResponse, error) {
					if len(test.calls) == 1 {
						<-release
						if tc.replyErr != nil {
							return GroupTargetsResponse{}, tc.replyErr
						}
					}
					if tc.confirmed {
						return GroupTargetsResponse{WrittenGroupIDs: []string{batch[0].Expected.ID}}, nil
					}
					return GroupTargetsResponse{}, nil
				})
				want := make([]GroupTarget, 0, len(tc.writes))
				for _, write := range tc.writes {
					if write.groupID == "h" {
						want = append(want, test.target(write.groupID, write.leader, 1, write.leader))
					} else {
						target := test.target(write.groupID, write.leader, write.leader, write.leader+1)
						target.ExpectedModRevision = 1
						want = append(want, target)
					}
				}
				if tc.blocker {
					test.observe("h", 4, 1)
				} else {
					test.observe("g", 2, 3)
				}
				unavailable := map[uint64]storeCondition{}
				if tc.blocker && len(tc.queued) > 0 && !tc.confirmed {
					unavailable[3] = storeDown
				}
				if tc.full {
					stores := test.storeSetInformer.(*core.StoresInfo)
					for i := range maxPendingTargetsPerGroup {
						id := uint64(i + 5)
						stores.PutStore(core.NewStoreInfo(&metapb.Store{Id: id}, core.SetLastHeartbeatTS(time.Now())))
						test.observe("g", id, 1)
						unavailable[id] = storeDown
					}
				}
				for _, leader := range tc.queued {
					test.observe("g", leader, leader+1)
				}
				if len(unavailable) > 0 {
					test.applyStoreConditions(unavailable)
				}
				test.Equal(want[:1], test.calls)
				test.False(test.GetAffinityGroupState("g").AffinitySchedulingAllowed)
				release <- struct{}{}
				synctest.Wait()
				if !tc.blocker && len(want) > 1 {
					test.Equal(want[:1], test.calls, "earlier candidate waits for cooldown")
					test.False(test.GetAffinityGroupState("g").AffinitySchedulingAllowed)
				}
				if tc.blocker && tc.replyErr != nil {
					test.observe("g", 1, 2)
				}
				if tc.replyErr != nil && !errors.Is(tc.replyErr, ErrTargetWriterNotReady) {
					test.Equal(want, test.observedWrites(), "ambiguous failure waits for cooldown")
					test.Equal(!tc.expires, test.GetAffinityGroupState("g").AffinitySchedulingAllowed)
					want = append(want, want[0])
				}
				synctest.Sleep(2 * time.Second)
				test.Equal(want, test.calls)
				state := test.GetAffinityGroupState("g")
				test.Equal(!tc.expires, state.AffinitySchedulingAllowed)
				test.Equal(*stored, state.Group)
			})
		})
	}
}
func testFirstWinStoreRecoveryWaitsForReconciliation(t *testing.T) {
	t.Helper()
	for _, samePeers := range []bool{true, false} {
		t.Run(fmt.Sprintf("same-peers=%t", samePeers), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pd := newTargetTest(t, "g")
				pd.write([]string{"g"}, pd.target("g", 1, 1, 2))
				test := newTargetTestWithStorage(t, t.Context(), pd.store)
				test.checkGroupsAvailability()
				stored := pd.stored("g")
				test.applyStoreConditions(map[uint64]storeCondition{1: storeBusy})
				release := make(chan struct{})
				defer close(release)
				test.useWriter(func(ctx context.Context, targets []GroupTarget) (GroupTargetsResponse, error) {
					<-release
					return pd.UpdateAffinityGroupTargets(ctx, targets)
				})
				test.observe("g", 2, 1)
				test.checkGroupsAvailability()
				test.observe("g", 1, 2)
				test.Len(test.calls, 1, "recovery cannot race the blocked writer")
				test.False(test.GetAffinityGroupState("g").AffinitySchedulingAllowed)
				release <- struct{}{}
				synctest.Wait()
				persisted := pd.stored("g")
				test.Equal(uint64(2), persisted.LeaderStoreID)
				test.Equal(uint64(1), test.GetAffinityGroupState("g").LeaderStoreID)
				test.False(test.GetAffinityGroupState("g").AffinitySchedulingAllowed)
				if samePeers {
					persisted = stored
				}
				test.SyncGroupFromEtcdWithRevision(persisted, 2)
				test.Equal(*persisted, test.GetAffinityGroupState("g").Group)
				test.True(test.GetAffinityGroupState("g").AffinitySchedulingAllowed)
			})
		})
	}
}
func TestRemoteTargetWatchAndReplyOrdering(t *testing.T) {
	for _, path := range []string{"first-win", "balance"} {
		for _, event := range []string{"after reply", "put before reply", "superseded", "recreate before reply", "delete before reply"} {
			t.Run(path+"/"+event, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					test := newTargetTest(t)
					const id = balanceTestGroupID
					initial := Group{ID: id, CreateTimestamp: 1, LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 3}}
					test.SyncGroupFromEtcdWithRevision(&initial, 10)
					test.checkGroupsAvailability()
					if path == "first-win" {
						test.ExpireAffinityGroup(id)
					}
					target := initial
					target.LeaderStoreID = 2
					superseding := initial
					superseding.LeaderStoreID = 3
					test.useWriter(func(_ context.Context, targets []GroupTarget) (GroupTargetsResponse, error) {
						test.Len(targets, 1)
						test.Equal(int64(10), targets[0].ExpectedModRevision)
						test.False(test.GetAffinityGroupState(id).AffinitySchedulingAllowed)
						switch event {
						case "put before reply":
							test.SyncGroupFromEtcdWithRevision(&target, 11)
						case "superseded":
							test.SyncGroupFromEtcdWithRevision(&superseding, 11)
						case "recreate before reply", "delete before reply":
							test.SyncGroupFromEtcdWithRevision(&target, 11)
							test.SyncGroupDeleteFromEtcdWithRevision(id, 12)
							if event == "recreate before reply" {
								test.SyncGroupFromEtcdWithRevision(&initial, 13)
								test.checkGroupsAvailability()
							}
						}
						return GroupTargetsResponse{WrittenGroupIDs: []string{id}}, nil
					})
					if path == "first-win" {
						test.observe(id, 2, 1, 3)
					} else {
						written, err := test.CommitBalanceTargets(t.Context(), test.balanceSnapshot(), []*Group{&target})
						test.NoError(err)
						test.Equal([]string{id}, written)
					}
					test.Len(test.calls, 1)
					state := test.GetAffinityGroupState(id)
					switch event {
					case "after reply":
						test.Equal(initial, state.Group)
						test.False(state.AffinitySchedulingAllowed)
						test.observe(id, 1, 2, 3)
						test.False(test.GetAffinityGroupState(id).AffinitySchedulingAllowed)
						test.SyncGroupFromEtcdWithRevision(&target, 11)
						test.True(test.GetAffinityGroupState(id).AffinitySchedulingAllowed)
					case "put before reply":
						test.Equal(target, state.Group)
						test.True(state.AffinitySchedulingAllowed)
					case "superseded":
						test.Equal(superseding, state.Group)
						test.True(state.AffinitySchedulingAllowed)
					case "recreate before reply":
						test.Equal(initial, state.Group)
						test.True(state.AffinitySchedulingAllowed)
					case "delete before reply":
						test.Nil(state)
					}
				})
			})
		}
	}

	t.Run("balance/unchanged revision without watch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const id, revision = balanceTestGroupID, int64(10)
			pd, test, initial := newRemoteTargetTest(t, t.Context(), id, revision, 1, 2, 3)
			test.NoError(test.UpdateAffinityGroupKeyRanges([]GroupKeyRanges{{GroupID: id, KeyRanges: []keyutil.KeyRange{targetTestRange}}}, nil))
			region := targetRegion(1, 2, 3)
			cachedState, isAffinity := test.GetAndCacheRegionAffinityGroupState(region)
			test.True(isAffinity)
			affinityVer := cachedState.affinityVer

			assertCachedAffinity := func(want bool) {
				t.Helper()
				// The same Region pointer and affinity version keep the lookup on the cache hit path.
				cached, ok := test.regions[region.GetID()]
				test.True(ok)
				test.Same(region, cached.region)
				test.Equal(affinityVer, cached.affinityVer)
				test.True(cached.isAffinity)
				state, isAffinity := test.GetAndCacheRegionAffinityGroupState(region)
				test.NotNil(state)
				test.Same(cached.groupInfo, state.groupInfoPtr)
				test.Equal(affinityVer, state.affinityVer)
				test.Equal(want, state.AffinitySchedulingAllowed)
				test.Equal(want, isAffinity)
				entry, ok := test.regions[region.GetID()]
				test.True(ok)
				test.Same(cached.region, entry.region)
				test.Same(cached.groupInfo, entry.groupInfo)
				test.Equal(cached.affinityVer, entry.affinityVer)
				test.Equal(cached.isAffinity, entry.isAffinity)

				readOnlyState, isAffinity := test.GetRegionAffinityGroupState(region)
				test.Equal(state, readOnlyState)
				test.Same(cached.groupInfo, readOnlyState.groupInfoPtr)
				test.Equal(want, isAffinity)
			}
			assertCachedAffinity(true)

			changed := *initial
			changed.LeaderStoreID = 2
			test.useWriter(func(ctx context.Context, targets []GroupTarget) (GroupTargetsResponse, error) {
				test.Len(targets, 1)
				test.Equal(revision, targets[0].ExpectedModRevision)
				test.False(test.GetAffinityGroupState(id).AffinitySchedulingAllowed)
				test.RLock()
				awaiting := test.groups[id].awaitingTarget
				test.RUnlock()
				test.NotNil(awaiting)
				assertCachedAffinity(false)
				result, err := pd.UpdateAffinityGroupTargets(ctx, targets)
				if len(test.calls) == 1 {
					test.Equal(initial, targets[0].result())
					test.Equal(revision, result.WrittenRevisions[id])
				} else {
					test.Equal(&changed, targets[0].result())
				}
				return result, err
			})

			written, err := test.CommitBalanceTargets(t.Context(), test.balanceSnapshot(), []*Group{initial})
			test.NoError(err)
			test.Equal([]string{id}, written)
			test.Len(test.calls, 1)
			state := test.GetAffinityGroupState(id)
			test.Equal(*initial, state.Group)
			test.Equal(revision, state.modRevision)
			test.RLock()
			awaiting := test.groups[id].awaitingTarget
			test.RUnlock()
			test.Nil(awaiting)
			test.True(state.AffinitySchedulingAllowed)
			assertCachedAffinity(true)

			written, err = test.CommitBalanceTargets(t.Context(), test.balanceSnapshot(), []*Group{&changed})
			test.NoError(err)
			test.Equal([]string{id}, written)
			test.Len(test.calls, 2)
			state = test.GetAffinityGroupState(id)
			test.Equal(*initial, state.Group)
			test.Equal(revision, state.modRevision)
			test.False(state.AffinitySchedulingAllowed)

			test.SyncGroupFromEtcdWithRevision(&changed, revision+1)
			state = test.GetAffinityGroupState(id)
			test.Equal(changed, state.Group)
			test.Equal(revision+1, state.modRevision)
			test.True(state.AffinitySchedulingAllowed)
		})
	})
}

func (test *targetTest) assertWatchedTarget(group Group, revision int64, available bool) *GroupState {
	state := test.GetAffinityGroupState(group.ID)
	test.Equal(group, state.Group)
	test.Equal(revision, state.modRevision)
	test.Equal(available, state.AffinitySchedulingAllowed)
	return state
}

func newRemoteTargetTest(t *testing.T, ctx context.Context, id string, revision int64, voters ...uint64) (pd, mcs *targetTest, initial *Group) {
	t.Helper()
	pd = newTargetTest(t, id)
	pd.write([]string{id}, pd.target(id, 1, voters...))
	pd.storage = &revisionedTargetStorage{AffinityStorage: pd.store, revision: revision}
	mcs = newTargetTestWithStorage(t, ctx, pd.store)
	initial = pd.stored(id)
	mcs.SyncGroupFromEtcdWithRevision(initial, revision)
	mcs.checkGroupsAvailability()
	return pd, mcs, initial
}

func (test *targetTest) degradeAndRecoverTarget(id string) {
	test.applyStoreConditions(map[uint64]storeCondition{1: storeBusy})
	test.applyStoreConditions(nil)
	test.Equal(groupDegraded, test.groups[id].GetAvailability())
}

func TestAffinityBalanceRetriesWithoutPatrol(t *testing.T) {
	for _, outcome := range []string{
		"written", "skipped", "skipped after degradation", "rejected", "superseded", "canceled",
		"unchanged after expiration", "unchanged after degradation deadline",
	} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const id, revision = balanceTestGroupID, int64(10)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				pd, test, initial := newRemoteTargetTest(t, ctx, id, revision, 1, 2, 3)
				test.True(test.GetAffinityGroupState(id).AffinitySchedulingAllowed)
				target := test.target(id, 2, 2, 3, 4)
				unchanged := strings.HasPrefix(outcome, "unchanged")
				if unchanged {
					target = test.target(id, 1, 1, 2, 3)
				}
				target.ExpectedModRevision = revision

				const degradationWindow = (defaultDegradedExpirationSeconds + 1) * time.Second
				attempts := test.recordTargetAttempts(func(ctx context.Context, targets []GroupTarget) (GroupTargetsResponse, error) {
					switch {
					case len(test.calls) == 1:
						return GroupTargetsResponse{}, context.DeadlineExceeded
					case outcome == "rejected":
						return GroupTargetsResponse{}, ErrTargetWriteRejected
					case outcome == "unchanged after expiration":
						test.ExpireAffinityGroup(id)
					case outcome == "unchanged after degradation deadline":
						test.degradeAndRecoverTarget(id)
						time.Sleep(degradationWindow)
						test.applyStoreConditions(nil)
					}
					result, err := pd.UpdateAffinityGroupTargets(ctx, targets)
					if unchanged {
						test.True(test.GetAffinityGroupState(id).RegularSchedulingAllowed)
						test.Equal(revision, result.WrittenRevisions[id])
					}
					return result, err
				})
				start := time.Now()
				snapshot, proposed := test.balanceSnapshot(), target.result()
				proposed.VoterStoreIDs = slices.Clone(proposed.VoterStoreIDs)
				written, err := test.CommitBalanceTargets(ctx, snapshot, []*Group{proposed})
				test.ErrorIs(err, context.DeadlineExceeded)
				test.Empty(written)
				test.expectTargetAttempt(attempts, start, target)
				test.Equal(initial, pd.stored(id))
				test.False(test.assertWatchedTarget(*initial, revision, false).RegularSchedulingAllowed)
				test.Equal(targetRetryable, test.groups[id].awaitingTarget.state)
				test.observe(id, 1, 2, 4)
				test.observe(id, 2, 1, 3)
				synctest.Sleep(time.Second - time.Millisecond)
				test.Empty(attempts)
				retryAt := start.Add(time.Second)
				switch outcome {
				case "written":
					// Both caller-owned slices can change before the CAS is retried.
					proposed.VoterStoreIDs[2] = 1
					snapshot.Group(id).VoterStoreIDs[0] = 4
				case "rejected":
					test.metaMutex.Lock()
					queued := len(test.pendingTargets[id])
					test.metaMutex.Unlock()
					test.Zero(queued)
				case "skipped after degradation":
					test.degradeAndRecoverTarget(id)
					fallthrough
				case "skipped":
					pd.applyStoreConditions(map[uint64]storeCondition{4: storeDown})
				case "superseded":
					test.SyncGroupFromEtcdWithRevision(initial, revision+1)
				case "canceled":
					cancel()
				case "unchanged after degradation deadline":
					retryAt = retryAt.Add(degradationWindow)
				}
				synctest.Sleep(time.Until(retryAt))
				if outcome != "superseded" && outcome != "canceled" {
					test.expectTargetAttempt(attempts, start.Add(time.Second), target)
				}
				if outcome == "written" {
					test.Equal(targetAwaitingWatch, test.groups[id].awaitingTarget.state)
					test.assertWatchedTarget(*initial, revision, false)
					persisted := pd.stored(id)
					test.Equal(target.result(), persisted)
					test.SyncGroupFromEtcdWithRevision(persisted, revision+1)
				} else if outcome != "superseded" && outcome != "canceled" {
					test.Equal(initial, pd.stored(id))
					test.assertWatchedTarget(*initial, revision, true)
				}
				synctest.Sleep(2 * time.Second)
				if outcome == "skipped" || outcome == "rejected" {
					test.Equal(initial, pd.stored(id))
					test.Equal(*initial, test.GetAffinityGroupState(id).Group)
				}
				test.Empty(attempts)
				test.False(test.targetDrainRunning)
				if outcome != "canceled" {
					test.Nil(test.groups[id].awaitingTarget)
					test.True(test.GetAffinityGroupState(id).AffinitySchedulingAllowed)
				}
			})
		})
	}
}

func testFirstWinConfirmationWaitsForReconciliation(t *testing.T) {
	t.Helper()
	for _, mode := range []string{"new revision", "changed peers without revision", "replacement", "local update"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				test := newTargetTest(t, "g")
				initial := test.target("g", 1, 1, 2)
				stored := initial.result()
				test.SyncGroupFromEtcdWithRevision(stored, 1)
				test.checkGroupsAvailability()
				test.ExpireAffinityGroup("g")
				test.useWriter(func(context.Context, []GroupTarget) (GroupTargetsResponse, error) {
					if len(test.calls) == 1 {
						return GroupTargetsResponse{WrittenGroupIDs: []string{"g"}}, nil
					}
					return GroupTargetsResponse{}, nil
				})
				test.observe("g", 2, 3)
				synctest.Sleep(time.Second + time.Millisecond)
				test.SyncGroupFromEtcd(stored)
				test.SyncGroupFromEtcdWithRevision(stored, 1)
				test.ExpireAffinityGroup("g") // Availability can change without reconciling metadata.

				test.observe("g", 3, 4)
				test.observe("g", 1, 2)
				test.False(test.GetAffinityGroupState("g").AffinitySchedulingAllowed)
				test.Len(test.calls, 1, "PD already confirmed a write for this group revision")

				persisted := test.calls[0].result()
				switch mode {
				case "new revision":
					test.SyncGroupFromEtcdWithRevision(persisted, 2)
				case "changed peers without revision":
					test.SyncGroupFromEtcd(persisted)
				case "replacement":
					persisted.CreateTimestamp++
					test.SyncGroupFromEtcdWithRevision(persisted, 2)
				case "local update":
					_, err := test.UpdateAffinityGroupPeers("g", persisted.LeaderStoreID, persisted.VoterStoreIDs)
					test.NoError(err)
				}
				test.ExpireAffinityGroup("g")
				test.observe("g", 2, 3)
				test.True(test.GetAffinityGroupState("g").AffinitySchedulingAllowed)
				test.Len(test.calls, 1, "the reconciled target recovers locally")
			})
		})
	}
}

func testFirstWinDoesNotRestoreTargetWithPurgedVoter(t *testing.T) {
	t.Helper()
	for _, mode := range []string{"same target replay", "changed target"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				test := newTargetTest(t, "g")
				initial := test.target("g", 1, 1, 2)
				stored := initial.result()
				test.SyncGroupFromEtcdWithRevision(stored, 1)
				test.checkGroupsAvailability()
				stores := test.storeSetInformer.(*core.StoresInfo)
				stores.PutStore(stores.GetStore(2).Clone(core.SetStoreState(metapb.StoreState_Tombstone)))
				test.checkGroupsAvailability()
				test.Equal(storeRemoved, test.unavailableStores[2])
				stores.DeleteStore(stores.GetStore(2))
				test.checkGroupsAvailability()
				test.NotContains(test.unavailableStores, uint64(2))

				if mode == "changed target" {
					stored.LeaderStoreID = 2
				}
				test.SyncGroupFromEtcdWithRevision(stored, 2)
				reverted := test.GetAffinityGroupState("g")
				test.Equal(*stored, reverted.Group)
				test.False(reverted.AffinitySchedulingAllowed)
				test.True(reverted.RegularSchedulingAllowed)
			})
		})
	}
}

func TestFirstWinRetriesDifferentQueuedTargetAfterCooldown(t *testing.T) {
	for _, scenario := range []string{"duplicate only", "different peers", "stale revision", "slow other group", "observed during cooldown", "queued store becomes unavailable"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pd := newTargetTest(t, "g", "h")
				pd.applyStoreConditions(map[uint64]storeCondition{1: storeDown})
				test := newTargetTestWithStorage(t, t.Context(), pd.store)
				release := make(chan struct{})
				defer close(release)
				var lastSendAt time.Time
				test.useWriter(func(ctx context.Context, targets []GroupTarget) (GroupTargetsResponse, error) {
					lastSendAt = time.Now()
					if len(test.calls) == 1 || (scenario == "slow other group" && targets[0].Expected.ID == "h") {
						<-release
					}
					return pd.UpdateAffinityGroupTargets(ctx, targets)
				})
				if scenario == "queued store becomes unavailable" {
					test.checkGroupsAvailability()
					test.observe("h", 3, 4)
					test.observe("g", 1, 2)
					test.observe("g", 2, 3)
					test.applyStoreConditions(map[uint64]storeCondition{1: storeDown})
					other, healthy := test.target("h", 3, 3, 4), test.target("g", 2, 2, 3)
					test.Equal([]GroupTarget{other}, test.calls)
					release <- struct{}{}
					synctest.Wait()
					test.Equal([]GroupTarget{other, healthy}, test.calls)
					test.Equal(healthy.result(), pd.stored("g"))
					return
				}
				first, second := test.target("g", 1, 1, 2), test.target("g", 2, 2, 3)
				other := test.target("h", 3, 3, 4)
				test.observe("g", 1, 2)
				if scenario != "duplicate only" && scenario != "observed during cooldown" {
					test.observe("g", 2, 3)
				}
				if scenario == "slow other group" {
					test.observe("h", 3, 4)
				}
				test.observe("g", 1, 2)
				test.Equal([]GroupTarget{first}, test.calls)
				release <- struct{}{}
				synctest.Wait()
				test.Zero(pd.stored("g").LeaderStoreID)

				if scenario == "slow other group" {
					test.Equal([]GroupTarget{first, other}, test.observedWrites())
					time.Sleep(1100 * time.Millisecond)
					test.observe("g", 1, 2)
					test.Zero(pd.stored("h").LeaderStoreID, "h is still in flight after g's cooldown")
					release <- struct{}{}
					synctest.Wait()
					test.Equal([]GroupTarget{first, other, second}, test.calls)
					test.Equal(other.result(), pd.stored("h"))
					test.Equal(second.result(), pd.stored("g"))
					return
				}
				if scenario == "observed during cooldown" {
					readyAt := time.Now().Add(time.Second)
					time.Sleep(100 * time.Millisecond)
					test.observe("g", 2, 3)
					test.observe("g", 1, 2)
					time.Sleep(time.Until(readyAt))
					synctest.Wait()
					test.Equal([]GroupTarget{first, second}, test.calls)
					test.Equal(readyAt, lastSendAt, "g sends the queued target when its cooldown ends")
					test.Equal(second.result(), pd.stored("g"))
					return
				}

				// A different group can wake the sender during g's cooldown.
				time.Sleep(time.Second - time.Millisecond)
				test.observe("h", 3, 4)
				test.Equal([]GroupTarget{first, other}, test.observedWrites())
				test.Equal(other.result(), pd.stored("h"))
				if scenario == "stale revision" {
					test.SyncGroupFromEtcdWithRevision(&second.Expected, 1)
				}
				time.Sleep(time.Millisecond)
				synctest.Wait()
				if scenario == "different peers" {
					test.Equal([]GroupTarget{first, other, second}, test.calls)
					test.Equal(second.result(), pd.stored("g"))
				} else {
					test.Equal([]GroupTarget{first, other}, test.observedWrites())
					test.Zero(pd.stored("g").LeaderStoreID)
					if scenario == "duplicate only" {
						pd.applyStoreConditions(nil)
						test.observe("g", 1, 2)
						test.Equal([]GroupTarget{first, other, first}, test.calls)
						test.Equal(first.result(), pd.stored("g"))
					}
				}
			})
		})
	}
}

type targetAttempt struct {
	at      time.Time
	targets []GroupTarget
}

func (test *targetTest) recordTargetAttempts(reply func(context.Context, []GroupTarget) (GroupTargetsResponse, error)) <-chan targetAttempt {
	attempts := make(chan targetAttempt, maxPendingTargetsPerGroup+2)
	test.useWriter(func(ctx context.Context, targets []GroupTarget) (GroupTargetsResponse, error) {
		at := time.Now()
		written, err := reply(ctx, targets)
		attempts <- targetAttempt{at: at, targets: targets}
		return written, err
	})
	return attempts
}

func (test *targetTest) expectTargetAttempt(attempts <-chan targetAttempt, at time.Time, target GroupTarget) {
	select {
	case attempt := <-attempts:
		test.Equal(at, attempt.at)
		test.Equal([]GroupTarget{target}, attempt.targets)
	case <-time.After(time.Millisecond):
		test.FailNow("expected a target attempt at the cooldown deadline")
	}
}

func TestFirstWinTriesDistinctCandidatesInPatrolOrder(t *testing.T) {
	for name, scenario := range map[string]struct {
		patrolOrder []uint64
		sendOrder   []uint64
	}{
		"healthy candidate second": {patrolOrder: []uint64{1, 2, 3}, sendOrder: []uint64{1, 2}},
		"healthy candidate third":  {patrolOrder: []uint64{1, 3, 2}, sendOrder: []uint64{1, 3, 2}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pd := newTargetTest(t, "g")
				pd.applyStoreConditions(map[uint64]storeCondition{1: storeBusy, 3: storeBusy})
				test := newTargetTestWithStorage(t, t.Context(), pd.store)
				attempts := test.recordTargetAttempts(pd.UpdateAffinityGroupTargets)
				healthy := test.target("g", 2, 1, 2, 3)

				keys := []string{"a", "b", "c", "d"}
				regions := make([]*core.RegionInfo, 0, len(scenario.patrolOrder))
				for i, leader := range scenario.patrolOrder {
					voters := []uint64{1, 2, 3}
					voters[0], voters[leader-1] = voters[leader-1], voters[0]
					keyRange := pdtestutil.TxnKeyspaceRange([]byte(keys[i]), []byte(keys[i+1]))
					regions = append(regions, generateRegionForTest(uint64(i+1), voters, keyRange))
				}
				want := make([]GroupTarget, 0, len(scenario.sendOrder))
				for _, leader := range scenario.sendOrder {
					want = append(want, test.target("g", leader, 1, 2, 3))
				}
				patrol := func() {
					for _, region := range regions {
						test.ObserveAvailableRegion(region, test.GetAffinityGroupState("g"))
						synctest.Wait()
					}
				}

				start := time.Now()
				patrol()
				test.expectTargetAttempt(attempts, start, want[0])
				for i := 1; i < len(want); i++ {
					test.Zero(pd.stored("g").LeaderStoreID)
					time.Sleep(time.Second - time.Millisecond)
					patrol()
					test.Empty(attempts, "patrol observations cannot bypass cooldown")
					time.Sleep(time.Millisecond)
					test.expectTargetAttempt(attempts, start.Add(time.Duration(i)*time.Second), want[i])
					synctest.Wait()
				}
				persisted := pd.stored("g")
				test.Equal(healthy.result(), persisted)
				test.SyncGroupFromEtcdWithRevision(persisted, 1)
				synctest.Sleep(time.Second + time.Millisecond)
				test.Empty(attempts, "the watch update invalidates remaining candidates")
			})
		})
	}
}

func TestFirstWinPendingTargetLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newTargetTest(t, "g")
		// Establish store conditions before queuing targets so the first periodic
		// scan does not change the group's affinity version while the queue drains.
		test.checkGroupsAvailability()
		attempts := test.recordTargetAttempts(func(context.Context, []GroupTarget) (GroupTargetsResponse, error) { return GroupTargetsResponse{}, nil })
		start := time.Now()
		test.observe("g", 1, 2)
		test.expectTargetAttempt(attempts, start, test.target("g", 1, 1, 2))
		// Submit one more candidate than fits while the first candidate cools down.
		stores := test.storeSetInformer.(*core.StoresInfo)
		for i := range maxPendingTargetsPerGroup + 1 {
			leader := uint64(i + 2)
			stores.PutStore(core.NewStoreInfo(&metapb.Store{Id: leader, NodeState: metapb.NodeState_Serving}, core.SetLastHeartbeatTS(time.Now())))
			test.observe("g", leader, 1)
		}
		test.Empty(attempts)
		for i := range maxPendingTargetsPerGroup {
			leader := uint64(i + 2)
			time.Sleep(time.Second)
			test.expectTargetAttempt(attempts, start.Add(time.Duration(i+1)*time.Second), test.target("g", leader, 1, leader))
		}
		synctest.Sleep(time.Second + time.Millisecond)
		test.Empty(attempts, "the overflow candidate was dropped")
	})
}

type targetTxnStorage struct {
	endpoint.AffinityStorage
	run func(context.Context, func(kv.Txn) error) error
}

func (store targetTxnStorage) RunInTxn(ctx context.Context, apply func(kv.Txn) error) error {
	return store.run(ctx, apply)
}

func (test *targetTest) interceptTxns(run func(context.Context, func(kv.Txn) error) error) {
	test.storage = targetTxnStorage{test.store, run}
}

func (test *targetTest) loseNextTxnReply() {
	test.interceptTxns(func(ctx context.Context, apply func(kv.Txn) error) error {
		if err := test.store.RunInTxn(ctx, apply); err != nil {
			return err
		}
		test.storage = test.store
		return errAffinityTxn
	})
}

// Memory transactions do not track revisions, so supply the revision at each
// storage update to exercise the same checks as an etcd transaction.
type revisionedTargetStorage struct {
	endpoint.AffinityStorage
	revision int64
}

func (store *revisionedTargetStorage) LoadAffinityGroupInTxn(txn kv.Txn, id string) (string, int64, error) {
	value, _, err := store.AffinityStorage.LoadAffinityGroupInTxn(txn, id)
	return value, store.revision, err
}

func TestPolicyMismatchKeepsPendingGroupIndexed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pd := newTargetTest(t, "g", "blocker", "skipped")
		store := &revisionedTargetStorage{AffinityStorage: pd.store, revision: 1}
		pd.storage = store
		pd.applyStoreConditions(map[uint64]storeCondition{4: storeDown})
		test := newTargetTestWithStorage(t, t.Context(), pd.store)
		test.checkGroupsAvailability()
		for _, id := range []string{"g", "blocker"} {
			test.SyncGroupFromEtcdWithRevision(pd.stored(id), 1)
		}
		// The mock storage uses one revision for all groups. Match its next
		// revision so the unavailable store produces an ordinary skip.
		test.SyncGroupFromEtcdWithRevision(pd.stored("skipped"), 2)

		release := make(chan struct{})
		defer close(release)
		var batches [][]GroupTarget
		var replies []GroupTargetsResponse
		var writeErrors []error
		test.useWriter(func(ctx context.Context, targets []GroupTarget) (GroupTargetsResponse, error) {
			batches = append(batches, targets)
			if len(batches) <= 2 {
				<-release
			}
			reply, err := pd.UpdateAffinityGroupTargets(ctx, targets)
			replies = append(replies, reply)
			writeErrors = append(writeErrors, err)
			return reply, err
		})

		test.observe("blocker", 1, 2)
		test.observe("g", 1, 2)
		test.observe("skipped", 4, 3)
		release <- struct{}{}
		synctest.Wait()
		test.Len(batches, 2)
		test.Len(batches[1], 2)
		test.Equal("g", batches[1][0].Expected.ID)
		test.observe("g", 2, 3)

		_, err := pd.UpdateAffinityGroupPolicy("g", BalancePolicyFixed)
		test.NoError(err)
		store.revision++
		stored := pd.stored("g")
		// The ordinary skip in this batch gives the watch and new observations
		// a chance to run after the mismatch is handled and before the next pop.
		logCore, _ := observer.New(zapcore.WarnLevel)
		restore := log.ReplaceGlobals(zap.New(logCore, zap.Hooks(func(entry zapcore.Entry) error {
			if entry.Message == "skipped affinity group target writes" {
				test.SyncGroupFromEtcdWithRevision(stored, 2)
				state := test.GetAffinityGroupState("g")
				test.ObserveAvailableRegion(targetRegion(3, 2), state)
				test.ObserveAvailableRegion(targetRegion(2, 1), state)
			}
			return nil
		})), nil)
		defer restore()
		release <- struct{}{}
		synctest.Wait()

		test.Len(writeErrors, 3)
		test.NoError(writeErrors[2])
		test.Equal([]string{"g"}, replies[1].PolicyMismatchGroupIDs)
		test.Len(batches[2], 1)
		test.Equal(int64(2), batches[2][0].ExpectedModRevision)
		test.Equal([]string{"g"}, replies[2].WrittenGroupIDs)
		test.Equal(uint64(3), pd.stored("g").LeaderStoreID)
	})
}

func TestFirstWinDroppedResponseRetry(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprintf("committed=%t", committed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				test := newTargetTest(t, "g")
				initial := test.target("g", 1, 1, 2).result()
				test.SyncGroupFromEtcdWithRevision(initial, 10)
				test.checkGroupsAvailability()
				test.ExpireAffinityGroup("g")
				failures := testutil.ToFloat64(targetWriteFailureCounter)
				test.useWriter(func(_ context.Context, targets []GroupTarget) (GroupTargetsResponse, error) {
					test.Equal(int64(10), targets[0].ExpectedModRevision)
					switch len(test.calls) {
					case 1:
						return GroupTargetsResponse{}, context.DeadlineExceeded
					case 2:
						return GroupTargetsResponse{}, ErrTargetWriterNotReady
					default:
						if committed {
							return GroupTargetsResponse{StaleGroupIDs: []string{"g"}}, nil
						}
						return GroupTargetsResponse{}, nil
					}
				})

				test.observe("g", 2, 3)
				for attempt := 1; attempt <= 2; attempt++ {
					test.Len(test.observedWrites(), attempt)
					state := test.GetAffinityGroupState("g")
					test.Equal(*initial, state.Group)
					test.Equal(int64(10), state.modRevision)
					test.False(state.AffinitySchedulingAllowed)
					synctest.Sleep(time.Second - time.Millisecond)
					test.Len(test.observedWrites(), attempt, "retry respects global backoff")
					synctest.Sleep(time.Millisecond)
				}
				test.Len(test.observedWrites(), 3)
				failures++ // The first write timed out.
				if !committed {
					failures++ // The last response skipped the group without a stale revision.
				}
				test.Equal(failures, testutil.ToFloat64(targetWriteFailureCounter))
				state := test.GetAffinityGroupState("g")
				test.Equal(*initial, state.Group)
				test.Equal(int64(10), state.modRevision)
				test.False(state.AffinitySchedulingAllowed)
				test.observe("g", 1, 2)
				test.Equal(!committed, test.GetAffinityGroupState("g").AffinitySchedulingAllowed)
				if committed {
					test.SyncGroupFromEtcdWithRevision(test.calls[0].result(), 11)
					state := test.GetAffinityGroupState("g")
					test.Equal(uint64(2), state.LeaderStoreID)
					test.True(state.AffinitySchedulingAllowed)
				}
			})
		})
	}
}
