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
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/codec"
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
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
)

func newTxnTestManager(t *testing.T) *Manager {
	t.Helper()
	return newTestAffinityManager(t, storage.NewStorageWithMemoryBackend(), core.NewStoresInfo())
}

func transactionRangeForTest(keyspaceID uint32, tableID int64) keyutil.KeyRange {
	key := func(id int64) []byte {
		return codec.EncodeBytes(append(codec.MakeKeyspacePrefix(codec.TxnKeyspaceModePrefix, keyspaceID), codec.GenerateTableKey(id)...))
	}
	return keyutil.KeyRange{StartKey: key(tableID), EndKey: key(tableID + 1)}
}

func makeTestGroupBatch(count int, inheritFrom string, withRanges bool) ([]string, []GroupKeyRanges) {
	ids := make([]string, count)
	changes := make([]GroupKeyRanges, count)
	for i := range count {
		ids[i] = fmt.Sprintf("_tidb_ks1_tg_%d", i+1)
		changes[i] = GroupKeyRanges{GroupID: ids[i], InheritPolicyFrom: inheritFrom}
		if withRanges {
			changes[i].KeyRanges = []keyutil.KeyRange{transactionRangeForTest(1, int64(i+1))}
		}
	}
	return ids, changes
}

func TestNextGenTiDBGroupOperations(t *testing.T) {
	re := require.New(t)
	test := newTargetTest(t)
	manager, store, regionLabeler := test.Manager, test.store, test.regionLabeler
	const modeFlag = "github.com/tikv/pd/pkg/versioninfo/kerneltype/mockNextGenBuildFlag"
	re.NoError(failpoint.Enable(modeFlag, "return(true)"))
	t.Cleanup(func() { re.NoError(failpoint.Disable(modeFlag)) })
	snapshot := func() string {
		persisted := make(map[string]string)
		re.NoError(store.LoadAllAffinityGroups(func(k, v string) { persisted[k] = v }))
		data, err := json.Marshal([]any{persisted, manager.keyRanges})
		re.NoError(err)
		return string(data)
	}
	before := snapshot()
	createSkipping := func(changes []GroupKeyRanges) error {
		_, err := manager.CreateAffinityGroupsWithContext(t.Context(), changes, true)
		return err
	}
	for _, id := range []string{"_tidb_t_1001", "_tidb_pt_1001_p3", "_tidb_tg_100"} {
		for _, create := range []func([]GroupKeyRanges) error{manager.CreateAffinityGroups, createSkipping} {
			re.ErrorContains(create([]GroupKeyRanges{{GroupID: "new_group"}, {GroupID: id}}), "pd-ctl --keyspace-id")
			re.False(manager.IsGroupExist("new_group"))
		}
		_, err := manager.UpdateAffinityGroupPeers(id, 1, []uint64{1})
		re.ErrorIs(err, errs.ErrAffinityGroupContent)
		_, err = manager.CheckAndGetAffinityGroupState(id)
		re.ErrorIs(err, errs.ErrAffinityGroupContent)
		_, err = CollectGroupStatesByQuery(manager, []string{"custom_group", id}, "")
		re.ErrorIs(err, errs.ErrAffinityGroupContent)
		op := []GroupKeyRanges{{GroupID: id}}
		re.ErrorIs(manager.UpdateAffinityGroupKeyRanges(op, nil), errs.ErrAffinityGroupContent)
		re.ErrorIs(manager.UpdateAffinityGroupKeyRanges(nil, op), errs.ErrAffinityGroupContent)
		re.ErrorIs(createSkipping([]GroupKeyRanges{
			{GroupID: "_tidb_ks42_t_2001", InheritPolicyFrom: id},
		}), errs.ErrAffinityGroupContent)
		re.ErrorIs(manager.DeleteAffinityGroups([]string{id}, true), errs.ErrAffinityGroupContent)
	}
	re.Equal(before, snapshot())
	orphan := GroupKeyRanges{GroupID: "_tidb_ks1_t_9999", KeyRanges: []keyutil.KeyRange{transactionRangeForTest(1, 9999)}}
	re.NoError(regionLabeler.SetLabelRule(MakeLabelRule(orphan)))
	_, err := manager.CheckAndGetAffinityGroupState(orphan.GroupID)
	re.ErrorIs(err, errs.ErrAffinityGroupNotFound)
	for range 2 {
		re.NoError(manager.DeleteAffinityGroups([]string{orphan.GroupID}, true))
		re.Nil(regionLabeler.GetLabelRule(GetLabelRuleID(orphan.GroupID)))
	}
	const tableGroupID = "_tidb_ks42_tg_100"
	re.NoError(manager.CreateAffinityGroups([]GroupKeyRanges{{GroupID: tableGroupID}}))
	state, err := manager.UpdateAffinityGroupPolicy(tableGroupID, BalancePolicyFixed)
	re.NoError(err)
	re.Equal(BalancePolicyFixed, state.BalancePolicy)
	re.NoError(manager.CreateAffinityGroups([]GroupKeyRanges{{GroupID: "_tidb_ks42_t_2001", InheritPolicyFrom: tableGroupID}}))
	re.Equal(BalancePolicyFixed, manager.GetAffinityGroupState("_tidb_ks42_t_2001").BalancePolicy)
	// Identical table IDs remain independent across keyspaces, including both bounds.
	for _, keyspaceID := range []uint32{0, 42, 43, 16777215} {
		id := fmt.Sprintf("_tidb_ks%d_t_1001", keyspaceID)
		group := GroupKeyRanges{GroupID: id, KeyRanges: []keyutil.KeyRange{transactionRangeForTest(keyspaceID, 1001)}}
		re.NoError(manager.CreateAffinityGroups([]GroupKeyRanges{group}))
		_, err := manager.UpdateAffinityGroupPeers(id, 1, []uint64{1})
		re.NoError(err)
		state, err := manager.CheckAndGetAffinityGroupState(id)
		re.NoError(err)
		re.Equal(uint64(1), state.LeaderStoreID)
		op := []GroupKeyRanges{{GroupID: id, KeyRanges: []keyutil.KeyRange{transactionRangeForTest(keyspaceID, 1002)}}}
		re.NoError(manager.UpdateAffinityGroupKeyRanges(op, nil))
		re.NoError(manager.UpdateAffinityGroupKeyRanges(nil, op))
	}
	wrongRange := GroupKeyRanges{GroupID: "_tidb_ks42_t_1001", KeyRanges: []keyutil.KeyRange{{StartKey: []byte("a"), EndKey: []byte("b")}}}
	before = snapshot()
	re.Error(createSkipping([]GroupKeyRanges{wrongRange}))
	re.Error(manager.UpdateAffinityGroupKeyRanges([]GroupKeyRanges{wrongRange}, nil))
	re.Error(manager.UpdateAffinityGroupKeyRanges(nil, []GroupKeyRanges{wrongRange}))
	re.Equal(before, snapshot())
	re.NoError(manager.DeleteAffinityGroups([]string{"_tidb_ks42_t_1001"}, true))
	for _, id := range []string{"_tidb_ks0_t_1001", "_tidb_ks43_t_1001", "_tidb_ks16777215_t_1001"} {
		state, err := manager.CheckAndGetAffinityGroupState(id)
		re.NoError(err)
		re.Equal(uint64(1), state.LeaderStoreID)
		re.Len(manager.keyRanges[id].KeyRanges, 1)
	}
	t.Run("custom group cannot span keyspaces", testNextGenCustomGroupMergedRanges)
}

func TestGroupValidationMatrix(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"skipped inputs", testCreateAffinityGroupsValidatesSkippedInputs},
		{"invalid range in later chunk", testCreateAffinityGroupsValidatesRangesBeforeWritingChunks},
		{"duplicate IDs", testCreateAffinityGroupsDuplicateIDs},
		{"empty and duplicate updates", testUpdateAffinityGroupKeyRangesEmptyOperations},
	} {
		t.Run(tc.name, tc.run)
	}
}

func testCreateAffinityGroupsValidatesSkippedInputs(t *testing.T) {
	t.Helper()
	const id = "_tidb_ks1_tg_1"
	test := newTargetTest(t, id)
	kr := transactionRangeForTest(1, 1)
	_, err := test.CreateAffinityGroupsWithContext(t.Context(), []GroupKeyRanges{{
		GroupID:   id,
		KeyRanges: []keyutil.KeyRange{{StartKey: kr.EndKey, EndKey: kr.StartKey}},
	}}, true)
	test.ErrorContains(err, "start_key must be less than end_key")
	_, err = test.CreateAffinityGroupsWithContext(t.Context(), []GroupKeyRanges{{
		GroupID: id, InheritPolicyFrom: "invalid source",
	}}, true)
	test.ErrorIs(err, errs.ErrInvalidGroupID)
}

func TestCreateAffinityGroupsAfterLostReply(t *testing.T) {
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	store := storage.NewStorageWithEtcdBackend(client)
	for _, mode := range []string{"skip", "reverse", "omit ranges", "conflict", "across chunks"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			const source = "_tidb_ks1_t_1"
			test := newTargetTestWithStorage(t, ctx, store, source)
			n := 2
			if mode == "across chunks" {
				n = 65
			}
			ids, changes := makeTestGroupBatch(n, source, true)
			defer func() { test.NoError(test.DeleteAffinityGroups(append(ids, source), true)) }()
			_, err := test.UpdateAffinityGroupPolicy(source, BalancePolicyFixed)
			test.NoError(err)
			lost := changes
			if mode == "across chunks" {
				last := changes[n-1]
				last.KeyRanges = changes[0].KeyRanges
				lost = []GroupKeyRanges{last}
			}
			skip := mode != "conflict"
			test.loseNextTxnReply()
			_, err = test.CreateAffinityGroupsWithContext(ctx, lost, skip)
			test.ErrorIs(err, errAffinityTxn)
			before := make(map[string]*mvccpb.KeyValue)
			for _, change := range lost {
				id := change.GroupID
				test.Nil(test.GetAffinityGroupState(id))
				test.Nil(test.regionLabeler.GetLabelRule(GetLabelRuleID(id)))
				for _, key := range []string{keypath.AffinityGroupPath(id), keypath.RegionLabelKeyPath(GetLabelRuleID(id))} {
					resp, err := client.Get(ctx, key)
					test.NoError(err)
					test.Len(resp.Kvs, 1)
					before[key] = resp.Kvs[0]
				}
			}
			_, err = test.UpdateAffinityGroupPolicy(source, BalancePolicyAuto)
			test.NoError(err)
			retry := slices.Clone(changes)
			switch mode {
			case "omit ranges":
				for i := range retry {
					retry[i].KeyRanges = nil
				}
			case "skip", "reverse":
				retry[0].KeyRanges = changes[1].KeyRanges
				if mode == "reverse" {
					slices.Reverse(retry)
				}
			case "conflict":
				retry = append(retry, GroupKeyRanges{GroupID: "new-group", KeyRanges: testKeyRanges("a", "b")})
			}
			states, err := test.CreateAffinityGroupsWithContext(ctx, retry, skip)
			switch mode {
			case "across chunks":
				test.ErrorContains(err, "key range overlaps between groups")
				test.Nil(test.GetAffinityGroupState(ids[0]))
				test.emptyValueInStorage(ids[0])
			case "conflict":
				test.ErrorIs(err, errs.ErrAffinityGroupExist)
				test.Nil(states)
				test.emptyValueInStorage("new-group")
			default:
				test.NoError(err)
				test.Len(states, len(ids))
			}
			for _, change := range lost {
				state := test.GetAffinityGroupState(change.GroupID)
				test.Equal(BalancePolicyFixed, state.BalancePolicy)
				test.Equal(1, state.RangeCount)
				test.Equal(change.KeyRanges, test.keyRanges[change.GroupID].KeyRanges)
				if err == nil {
					test.Equal(state, states[change.GroupID])
				}
				rule := test.regionLabeler.GetLabelRule(GetLabelRuleID(change.GroupID))
				ranges, err := extractKeyRangesFromLabelRule(rule)
				test.NoError(err)
				test.Equal(change.KeyRanges, ranges.KeyRanges)
			}
			for key, value := range before {
				resp, err := client.Get(ctx, key)
				test.NoError(err)
				test.Equal([]*mvccpb.KeyValue{value}, resp.Kvs)
			}
		})
	}
}

func (test *targetTest) emptyValueInStorage(id string) {
	value, err := test.store.LoadAffinityGroup(id)
	test.NoError(err)
	test.Empty(value)
}

func testCreateAffinityGroupsValidatesRangesBeforeWritingChunks(t *testing.T) {
	t.Helper()
	re := require.New(t)
	test := newTargetTest(t)
	_, changes := makeTestGroupBatch(61, "", true)
	changes[60].KeyRanges[0].StartKey = changes[60].KeyRanges[0].EndKey

	wantErr := "endKey should be greater than startKey"
	if kerneltype.IsNextGen() {
		wantErr = "affinity group _tidb_ks1_tg_61 key ranges must belong to transaction keyspace 1"
	}
	re.ErrorContains(test.CreateAffinityGroups(changes), wantErr)
	value, err := test.store.LoadAffinityGroup(changes[0].GroupID)
	re.NoError(err)
	re.Empty(value)
}

func TestAffinityAdministrativeCancellation(t *testing.T) {
	source := GroupKeyRanges{GroupID: "_tidb_ks1_tg_1", KeyRanges: []keyutil.KeyRange{transactionRangeForTest(1, 1)}}
	target := GroupKeyRanges{GroupID: "_tidb_ks1_tg_2", KeyRanges: []keyutil.KeyRange{transactionRangeForTest(1, 2)}}
	test := newTargetTest(t, source.GroupID)
	test.NoError(test.UpdateAffinityGroupKeyRanges([]GroupKeyRanges{source}, nil))
	test.interceptTxns(func(context.Context, func(kv.Txn) error) error { return errAffinityTxn })
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := test.CreateAffinityGroupsWithContext(canceledCtx, []GroupKeyRanges{target}, true)
	test.ErrorIs(err, context.Canceled)
	test.ErrorIs(test.DeleteAffinityGroupsWithContext(canceledCtx, []string{source.GroupID}, true), context.Canceled)
	test.ErrorIs(test.UpdateAffinityGroupKeyRangesWithContext(canceledCtx, nil, []GroupKeyRanges{source}), context.Canceled)
	_, err = test.UpdateAffinityGroupPeersWithContext(canceledCtx, source.GroupID, 1, []uint64{1})
	test.ErrorIs(err, context.Canceled)
	_, err = test.UpdateAffinityGroupPolicyWithContext(canceledCtx, source.GroupID, BalancePolicyFixed)
	test.ErrorIs(err, context.Canceled)
	_, err = test.UpdateAffinityGroupPoliciesWithContext(canceledCtx, []string{source.GroupID}, BalancePolicyFixed)
	test.ErrorIs(err, context.Canceled)

	t.Run("while waiting to skip existing groups", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		func() {
			test.metaMutex.Lock()
			defer test.metaMutex.Unlock()
			go func() {
				_, err := test.CreateAffinityGroupsWithContext(ctx, []GroupKeyRanges{source}, true)
				result <- err
			}()

			// Mutex waits do not unblock synctest.Wait. Observe the create
			// goroutine waiting for the lock before canceling its request.
			stacks := make([]byte, 64<<10)
			require.Eventually(t, func() bool {
				n := runtime.Stack(stacks, true)
				if n == len(stacks) {
					stacks = make([]byte, 2*len(stacks))
					return false
				}
				for stack := range strings.SplitSeq(string(stacks[:n]), "\n\n") {
					header, _, _ := strings.Cut(stack, "\n")
					if strings.Contains(header, "[sync.Mutex.Lock]") &&
						strings.Contains(stack, ".(*Manager).CreateAffinityGroupsWithContext(") {
						return true
					}
				}
				return false
			}, 5*time.Second, time.Millisecond, "create did not block on metaMutex")
			cancel()
		}()
		require.ErrorIs(t, <-result, context.Canceled)
	})

	t.Run("between batches", func(t *testing.T) {
		batchTest := newTargetTest(t)
		ids, changes := makeTestGroupBatch(etcdutil.MaxEtcdTxnOps+1, "", false)
		batchTest.NoError(batchTest.CreateAffinityGroups(changes))
		ctx, cancelBatch := context.WithCancel(t.Context())
		defer cancelBatch()
		calls := 0
		batchTest.interceptTxns(func(txnCtx context.Context, apply func(kv.Txn) error) error {
			calls++
			cancelBatch()
			batchTest.Equal(batchTest.ctx, txnCtx)
			batchTest.NoError(txnCtx.Err())
			return batchTest.store.RunInTxn(txnCtx, apply)
		})
		_, err := batchTest.UpdateAffinityGroupPoliciesWithContext(ctx, ids, BalancePolicyFixed)
		batchTest.ErrorIs(err, context.Canceled)
		batchTest.Equal(1, calls)
		batchTest.Equal(BalancePolicyFixed, batchTest.GetAffinityGroupState(ids[0]).BalancePolicy)
		batchTest.Empty(batchTest.GetAffinityGroupState(ids[len(ids)-1]).BalancePolicy)
		batchTest.Equal(BalancePolicyFixed, batchTest.stored(ids[0]).BalancePolicy)
		batchTest.Empty(batchTest.stored(ids[len(ids)-1]).BalancePolicy)
	})
}

func testKeyRanges(bounds ...string) []keyutil.KeyRange {
	ranges := make([]keyutil.KeyRange, 0, len(bounds)/2)
	for pair := range slices.Chunk(bounds, 2) {
		ranges = append(ranges, keyutil.KeyRange{StartKey: keyForTest([]byte(pair[0])), EndKey: keyForTest([]byte(pair[1]))})
	}
	return ranges
}

func newTestAffinityManager(t *testing.T, store storage.Storage, stores *core.StoresInfo) *Manager {
	t.Helper()
	regionLabeler, err := labeler.NewRegionLabeler(t.Context(), store, 5*time.Second)
	require.NoError(t, err)
	manager, err := NewManager(t.Context(), store, stores, mockconfig.NewTestOptions(), regionLabeler)
	require.NoError(t, err)
	return manager
}

func TestTargetCASAndLostReplyWithEtcd(t *testing.T) {
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	ctx := t.Context()
	test := newTargetTestWithStorage(t, ctx, storage.NewStorageWithEtcdBackend(client), "g", "h")
	store, state := test.store, test.GetAffinityGroupState
	other := newTestAffinityManager(t, store, test.storeSetInformer.(*core.StoresInfo))
	adminWrite := func(leader uint64) {
		_, err := other.UpdateAffinityGroupPeers("g", leader, []uint64{1, 2, 3})
		test.NoError(err)
	}
	read := func() *mvccpb.KeyValue {
		resp, err := client.Get(ctx, keypath.AffinityGroupPath("g"))
		test.NoError(err)
		test.Len(resp.Kvs, 1)
		return resp.Kvs[0]
	}
	test.checkGroupsAvailability()
	first, stale := test.target("h", 1, 1, 2, 3), test.target("g", 1, 1, 2, 3)
	version := state("h").affinityVer
	writes := 0
	test.interceptTxns(func(ctx context.Context, apply func(kv.Txn) error) error {
		return store.RunInTxn(ctx, func(txn kv.Txn) error {
			err := apply(txn)
			writes++
			if writes == 2 {
				adminWrite(2)
			}
			return err
		})
	})
	written, err := test.UpdateAffinityGroupTargets(ctx, []GroupTarget{first, stale})
	test.ErrorIs(err, errs.ErrEtcdTxnConflict, "another Manager wrote between the read and commit")
	test.Equal([]string{"h"}, written.WrittenGroupIDs)
	test.Equal(first.result(), test.stored("h"), "earlier commits survive a later error")
	test.True(state("h").AffinitySchedulingAllowed)
	test.Equal(version+1, state("h").affinityVer)
	test.Equal(uint64(2), test.stored("g").LeaderStoreID)
	test.Zero(state("g").LeaderStoreID)

	test.storage = store
	test.ExpireAffinityGroup("g")
	test.applyStoreConditions(map[uint64]storeCondition{2: storeBusy})
	test.write([]string{}, stale)
	degraded := state("g")
	test.Equal(uint64(2), degraded.LeaderStoreID)
	test.False(degraded.AffinitySchedulingAllowed)
	test.False(degraded.RegularSchedulingAllowed, "the reconciled target gets a degraded window")
	test.applyStoreConditions(nil)

	target, original := test.target("g", 3, 1, 2, 3), read()
	target.ExpectedModRevision = original.ModRevision
	adminWrite(1)
	adminWrite(2)
	restored := read()
	test.Equal(original.Value, restored.Value)
	test.Greater(restored.ModRevision, original.ModRevision)
	test.write([]string{}, target)
	test.Equal(restored.ModRevision, read().ModRevision, "a stale revision must reject ABA even when the group matches")

	target.ExpectedModRevision = restored.ModRevision
	test.loseNextTxnReply()
	_, err = test.UpdateAffinityGroupTargets(ctx, []GroupTarget{target})
	test.ErrorIs(err, errAffinityTxn)
	test.Equal(uint64(2), state("g").LeaderStoreID)
	test.Equal(target.result(), test.stored("g"))
	beforeRetry := read().ModRevision
	target.Expected.VoterStoreIDs = []uint64{3, 2, 1}
	retried, err := test.UpdateAffinityGroupTargets(ctx, []GroupTarget{target})
	test.NoError(err)
	test.Empty(retried.WrittenGroupIDs)
	test.Equal([]string{"g"}, retried.StaleGroupIDs)
	test.Equal(*target.result(), state("g").Group)
	test.Equal(beforeRetry, read().ModRevision, "stale retries do not put again")
	target.ExpectedModRevision = beforeRetry

	test.NoError(test.UpdateAffinityGroupKeyRanges([]GroupKeyRanges{{GroupID: "g", KeyRanges: []keyutil.KeyRange{targetTestRange}}}, nil))
	test.GetAndCacheRegionAffinityGroupState(targetRegion(3, 1, 2))
	stable := state("g")
	test.Equal(1, stable.AffinityRegionCount)
	test.Equal(PhaseStable, stable.Phase)
	test.write([]string{"g"}, target)
	test.Equal(stable, state("g"))
}

func testUpdateAffinityGroupTargetsSkipsRangeConflict(t *testing.T) {
	t.Helper()
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	test := newTargetTestWithStorage(t, t.Context(), storage.NewStorageWithEtcdBackend(client), "g", "h")
	readGroupRevision := func() int64 {
		resp, err := client.Get(t.Context(), keypath.AffinityGroupPath("g"))
		test.NoError(err)
		test.Len(resp.Kvs, 1)
		return resp.Kvs[0].ModRevision
	}

	_, err := test.UpdateAffinityGroupPeers("g", 1, []uint64{1, 2})
	test.NoError(err)
	test.NoError(test.UpdateAffinityGroupKeyRanges([]GroupKeyRanges{{GroupID: "g", KeyRanges: testKeyRanges("a", "d")}}, nil))
	revision := readGroupRevision()
	changed, unchanged := test.target("g", 2, 1, 2), test.target("g", 1, 1, 2)
	changed.ExpectedModRevision, unchanged.ExpectedModRevision = revision, revision

	rule := MakeLabelRule(GroupKeyRanges{GroupID: "h", KeyRanges: testKeyRanges("b", "c")})
	test.NoError(test.regionLabeler.SetLabelRule(rule))
	test.SyncKeyRangesBatch([]LabelRuleChange{NewLabelRuleChange(rule.ID, rule)})
	test.ReconcileRangeConflicts()
	test.True(test.GetAffinityGroupState("g").rangeConflict)
	test.Equal(revision, readGroupRevision(), "only the label rule changed")
	test.write([]string{}, changed)
	test.write([]string{"g"}, unchanged)
	test.Equal(revision, readGroupRevision(), "neither skipping nor confirming writes a new value")
	test.Equal(unchanged.result(), test.stored("g"))

	test.NoError(test.regionLabeler.DeleteLabelRule(rule.ID))
	test.SyncKeyRangesBatch([]LabelRuleChange{{ID: rule.ID}})
	test.ReconcileRangeConflicts()
	test.False(test.GetAffinityGroupState("g").rangeConflict)
	test.write([]string{"g"}, changed)
	test.Equal(changed.result(), test.stored("g"))
}

// Persist pairs directly to model legacy data that would fail write validation.
func saveTestAffinityGroups(t *testing.T, store storage.Storage, groups []GroupKeyRanges) {
	t.Helper()
	require.NoError(t, store.RunInTxn(t.Context(), func(txn kv.Txn) error {
		for _, group := range groups {
			id := group.GroupID
			require.NoError(t, store.SaveAffinityGroup(txn, id, &Group{ID: id, LeaderStoreID: 1, VoterStoreIDs: []uint64{1}}))
			require.NoError(t, store.SaveRegionRule(txn, GetLabelRuleID(id), MakeLabelRule(group)))
		}
		return nil
	}))
}

func TestRangeOverlapMatrix(t *testing.T) {
	t.Run("restart with overlaps", testLoadOverlappingAffinityRanges)
	t.Run("conflicting target writes", testUpdateAffinityGroupTargetsSkipsRangeConflict)
	t.Run("orphan rules", testLoadRegionLabelIgnoreUnknownGroup)

	for _, tc := range []struct {
		name, operation, group string
		bounds                 []string
		wantError              string
	}{
		{"separated ranges", "create", "new", []string{"d", "e", "f", "g"}, ""},
		{"overlapping new ranges", "create", "new", []string{"d", "f", "e", "g"}, "overlap"},
		{"duplicate new ranges", "create", "new", []string{"d", "f", "d", "f"}, "overlap"},
		{"overlapping new group", "create", "new", []string{"b", "d"}, "overlap"},
		{"whole keyspace", "create", "new", []string{"", ""}, "overlap"},
		{"adjacent addition", "add", "existing", []string{"c", "d"}, ""},
		{"disjoint addition", "add", "existing", []string{"e", "f"}, ""},
		{"duplicate addition", "add", "existing", []string{"a", "c"}, "overlap"},
		{"partially overlapping addition", "add", "existing", []string{"b", "d"}, "overlap"},
		{"cross-group addition", "add", "other", []string{"b", "d"}, "overlap"},
		{"range migration", "migrate", "other", []string{"a", "c"}, "overlap"},
		{"same-group mixed update", "migrate", "existing", []string{"a", "b"}, "already exists"},
		{"duplicate removal", "remove", "existing", []string{"a", "c", "a", "c"}, "already exists"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			m := newTxnTestManager(t)
			existing := GroupKeyRanges{GroupID: "existing", KeyRanges: testKeyRanges("a", "c")}
			re.NoError(m.CreateAffinityGroups([]GroupKeyRanges{existing, {GroupID: "other"}}))
			change := []GroupKeyRanges{{GroupID: tc.group, KeyRanges: testKeyRanges(tc.bounds...)}}
			var err error
			switch tc.operation {
			case "create":
				err = m.CreateAffinityGroups(change)
			case "add":
				err = m.UpdateAffinityGroupKeyRanges(change, nil)
			case "remove":
				err = m.UpdateAffinityGroupKeyRanges(nil, change)
			case "migrate":
				err = m.UpdateAffinityGroupKeyRanges(change, []GroupKeyRanges{existing})
			}
			if tc.wantError != "" {
				want := tc.wantError
				if tc.name == "whole keyspace" && kerneltype.IsNextGen() {
					want = "must belong to one transaction keyspace"
				}
				re.ErrorContains(err, want)
				re.Equal(1, m.GetAffinityGroupState(existing.GroupID).RangeCount)
				re.Zero(m.GetAffinityGroupState("other").RangeCount)
				re.Nil(m.GetAffinityGroupState("new"))
			} else {
				re.NoError(err)
				re.Equal(2, m.GetAffinityGroupState(tc.group).RangeCount)
			}
		})
	}

	t.Run("atomic batch validation", func(t *testing.T) {
		test := newTargetTest(t, "a", "b")
		createGroupForTest(test.Assertions, test.Manager, "unrelated", 1)
		test.NoError(test.UpdateAffinityGroupKeyRanges([]GroupKeyRanges{{GroupID: "unrelated", KeyRanges: testKeyRanges("d", "f")}}, nil))
		test.ErrorContains(test.UpdateAffinityGroupKeyRanges([]GroupKeyRanges{
			{GroupID: "a", KeyRanges: testKeyRanges("a", "b")},
			{GroupID: "b", KeyRanges: testKeyRanges("e", "g")},
		}, nil), "overlap")
		for _, id := range []string{"a", "b"} {
			test.Zero(test.GetAffinityGroupState(id).RangeCount)
		}
	})
}

func testLoadOverlappingAffinityRanges(t *testing.T) {
	t.Helper()
	group := func(id string, bounds ...string) GroupKeyRanges {
		return GroupKeyRanges{GroupID: id, KeyRanges: testKeyRanges(bounds...)}
	}
	for _, tc := range []struct {
		name   string
		groups []GroupKeyRanges
	}{
		{"within group", []GroupKeyRanges{group("self", "a", "d", "b", "c")}},
		{"same start", []GroupKeyRanges{group("self", "a", "z", "a", "b")}},
		{"nested ranges", []GroupKeyRanges{group("outer", "a", "g", "m", "n"), group("inner", "b", "c"), group("later", "d", "e")}},
		{"unbounded ranges", []GroupKeyRanges{group("whole", "", ""), group("inner", "b", "c")}},
		{"later unbounded range", []GroupKeyRanges{group("unbounded", "b", ""), group("earlier", "a", "c"), group("later", "d", "e")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			store := storage.NewStorageWithMemoryBackend()
			saveTestAffinityGroups(t, store, tc.groups)
			keys, values, err := store.LoadRange("", "\xff", 0)
			re.NoError(err)
			logFile := testutil.InitTempFileLogger(t, "warn")
			manager := newTestAffinityManager(t, store, core.NewStoresInfo())
			afterKeys, afterValues, err := store.LoadRange("", "\xff", 0)
			re.NoError(err)
			re.Equal(keys, afterKeys)
			re.Equal(values, afterValues, "loading must not repair persisted data")
			logs, err := os.ReadFile(logFile)
			re.NoError(err)
			const warning = "overlapping affinity key ranges"
			re.Equal(1, strings.Count(string(logs), warning))
			re.Regexp(`\[WARN\][^\n]*`+warning, string(logs))
			for _, change := range tc.groups {
				re.Contains(string(logs), change.GroupID)
				manager.RestoreAffinityGroup(change.GroupID)
				state := manager.GetAffinityGroupState(change.GroupID)
				re.Equal(PhasePending, state.Phase)
				re.False(state.AffinitySchedulingAllowed)
				re.True(state.RegularSchedulingAllowed)
				re.Equal(len(change.KeyRanges), state.RangeCount)
				for _, kr := range change.KeyRanges {
					group, _ := manager.GetAndCacheRegionAffinityGroupState(generateRegionForTest(1, []uint64{1}, kr))
					re.Nil(group)
				}
			}
			probe := testKeyRanges("b", "c")
			re.ErrorContains(manager.CreateAffinityGroups([]GroupKeyRanges{{GroupID: "new-overlap", KeyRanges: probe}}), "overlap")
			first := tc.groups[0]
			if len(tc.groups) == 1 {
				re.NoError(manager.UpdateAffinityGroupKeyRanges(nil, []GroupKeyRanges{{GroupID: first.GroupID, KeyRanges: first.KeyRanges[1:]}}))
				re.Equal(first.KeyRanges[:1], manager.keyRanges[first.GroupID].KeyRanges)
				rule := manager.regionLabeler.GetLabelRule(GetLabelRuleID(first.GroupID))
				stored, err := extractKeyRangesFromLabelRule(rule)
				re.NoError(err)
				re.Equal(first.KeyRanges[:1], stored.KeyRanges)
			} else {
				re.NoError(manager.DeleteAffinityGroups([]string{first.GroupID}, true))
			}
			_, isAffinity := manager.GetRegionAffinityGroupState(generateRegionForTest(1, []uint64{1}, probe[0]))
			re.True(isAffinity)
		})
	}
}

func TestAffinityPersistenceWithLabeler(t *testing.T) {
	test := newTargetTest(t)
	ranges := createGroupForTest(test.Assertions, test.Manager, "persist", 10)
	_, err := test.UpdateAffinityGroupPeers("persist", 1, []uint64{1})
	test.NoError(err)
	reloaded := newTargetTestWithStorage(t, t.Context(), test.store)
	for _, m := range []*targetTest{test, reloaded} {
		m.Equal(10, m.GetAffinityGroupState("persist").RangeCount)
		m.NotNil(m.regionLabeler.GetLabelRule(GetLabelRuleID("persist")))
	}
	for i, removed := range [][]keyutil.KeyRange{ranges[:3], ranges[3:]} {
		reloaded.NoError(reloaded.UpdateAffinityGroupKeyRanges(nil, []GroupKeyRanges{{GroupID: "persist", KeyRanges: removed}}))
		want := []int{7, 0}[i]
		reloaded.Equal(want, reloaded.GetAffinityGroupState("persist").RangeCount)
		reloaded.Equal(want > 0, reloaded.regionLabeler.GetLabelRule(GetLabelRuleID("persist")) != nil)
	}
}
func testLoadRegionLabelIgnoreUnknownGroup(t *testing.T) {
	t.Helper()
	test := newTargetTest(t)
	ghost := GroupKeyRanges{GroupID: "ghost", KeyRanges: testKeyRanges("a", "b")}
	plan := test.regionLabeler.NewPlan()
	for _, ranges := range []GroupKeyRanges{ghost, {GroupID: "ghost-2", KeyRanges: testKeyRanges("c", "d")}} {
		test.NoError(plan.SetLabelRule(MakeLabelRule(ranges)))
	}
	test.NoError(endpoint.RunBatchOpInTxn(t.Context(), test.store, plan.CommitOps()))

	logCore, logs := observer.New(zapcore.WarnLevel)
	restore := log.ReplaceGlobals(zap.New(logCore), nil)
	loaded := newTargetTestWithStorage(t, t.Context(), test.store)
	restore()
	test.False(loaded.IsGroupExist("ghost"))
	warnings := logs.FilterMessageSnippet("found affinity label rules without affinity groups").All()
	test.Len(warnings, 1)
	fields := warnings[0].ContextMap()
	test.Equal(int64(2), fields["count"])
	test.Equal([]any{"ghost", "ghost-2"}, fields["group-ids"])

	ruleID := GetLabelRuleID(ghost.GroupID)
	rule := loaded.regionLabeler.GetLabelRule(ruleID)
	test.NotNil(rule)
	before, err := json.Marshal(rule)
	test.NoError(err)
	for _, id := range []string{"missing", "ghost"} {
		op := []GroupKeyRanges{{GroupID: id, KeyRanges: ghost.KeyRanges}}
		test.ErrorIs(loaded.UpdateAffinityGroupKeyRanges(op, nil), errs.ErrAffinityGroupNotFound)
		test.ErrorIs(loaded.UpdateAffinityGroupKeyRanges(nil, op), errs.ErrAffinityGroupNotFound)
	}
	test.Empty(loaded.keyRanges)
	loaded.keyRanges[ghost.GroupID] = ghost
	test.ErrorIs(loaded.UpdateAffinityGroupKeyRanges([]GroupKeyRanges{ghost}, nil), errs.ErrAffinityGroupNotFound)
	delete(loaded.keyRanges, ghost.GroupID)
	after, err := json.Marshal(loaded.regionLabeler.GetLabelRule(ruleID))
	test.NoError(err)
	test.Equal(before, after)
	ghost.GroupID = "real"
	test.NoError(loaded.CreateAffinityGroups([]GroupKeyRanges{ghost}))
}

// TestLabelRuleIntegration tests basic label rule creation and deletion
// Note: Full integration with JSON serialization requires additional handling
func TestLabelRuleIntegration(t *testing.T) {
	t.Run("invalid hex", func(t *testing.T) {
		rule := MakeLabelRule(GroupKeyRanges{GroupID: "g"})
		rule.Data = labeler.MakeKeyRanges("zz", "10")
		data, err := json.Marshal(rule)
		require.NoError(t, err)
		_, err = labeler.LoadLabelRuleFromJSON(data)
		require.ErrorIs(t, err, errs.ErrHexDecodingString)
	})
	t.Run("group without a rule", func(t *testing.T) {
		test := newTargetTest(t, "g")
		_, err := test.UpdateAffinityGroupPeers("g", 1, []uint64{1})
		test.NoError(err)
		test.Nil(test.regionLabeler.GetLabelRule(GetLabelRuleID("g")))
		test.NoError(test.DeleteAffinityGroups([]string{"g"}, false))
		test.False(test.IsGroupExist("g"))
	})
}

type failingAffinityStorage struct {
	storage.Storage
	remaining int
}

var errAffinityTxn = errors.New("injected affinity transaction failure")

func (s *failingAffinityStorage) RunInTxn(ctx context.Context, f func(kv.Txn) error) error {
	s.remaining--
	if s.remaining == 0 {
		return errAffinityTxn
	}
	return s.Storage.RunInTxn(ctx, f)
}

func TestAffinityGroupsBatchFailure(t *testing.T) {
	const limit = maxAffinityTxnOps
	for _, tc := range []struct {
		name string
		adds int
	}{{"create and delete", 0}, {"update adds", limit + 1}, {"update removes", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			store := storage.NewStorageWithMemoryBackend()
			failing := &failingAffinityStorage{Storage: store}
			test := newTargetTestWithStorage(t, t.Context(), failing)
			manager := test.Manager
			changes := make([]GroupKeyRanges, limit+3)
			ids := make([]string, len(changes))
			for i := range changes {
				ids[i] = fmt.Sprintf("batch-%04d", i)
				changes[i] = GroupKeyRanges{GroupID: ids[i], KeyRanges: testKeyRanges(ids[i]+"a", ids[i]+"b")}
			}
			verify := func(want []GroupKeyRanges) {
				t.Helper()
				reloaded := newTargetTestWithStorage(t, t.Context(), store).Manager
				re.Equal(reloaded.keyRanges, manager.keyRanges)
				re.ElementsMatch(reloaded.regionLabeler.GetAllLabelRules(), manager.regionLabeler.GetAllLabelRules())
				for i, id := range ids {
					state := manager.GetAffinityGroupState(id)
					loaded := reloaded.GetAffinityGroupState(id)
					if want[i].GroupID == "" {
						re.Nil(state, id)
						re.Nil(loaded, id)
					} else {
						re.Equal(len(want[i].KeyRanges), state.RangeCount, id)
						re.Equal(state.RangeCount, loaded.RangeCount, id)
					}
					re.Equal(len(want[i].KeyRanges) > 0, reloaded.regionLabeler.GetLabelRule(GetLabelRuleID(id)) != nil, id)
				}
			}
			if tc.adds == 0 {
				// The first group has no rule, so cutting exactly at the limit
				// would separate the last group in the transaction from its rule.
				changes[0].KeyRanges = nil
				want := slices.Clone(changes)
				probe := []GroupKeyRanges{{GroupID: "overlap", KeyRanges: changes[1].KeyRanges}}
				// Fail the second write after scanning all candidate groups.
				failing.remaining = (len(changes)+limit/2-1)/(limit/2) + 2
				re.ErrorIs(manager.CreateAffinityGroups(changes), errAffinityTxn)
				clear(want[limit/2:])
				verify(want)
				re.ErrorContains(manager.CreateAffinityGroups(probe), "overlap")
				re.ErrorContains(manager.CreateAffinityGroups(changes), "already exists")
				_, err := manager.CreateAffinityGroupsWithContext(t.Context(), changes, true)
				re.NoError(err)
				failing.remaining = 2
				re.ErrorIs(manager.DeleteAffinityGroups(ids, true), errAffinityTxn)
				clear(want[:limit/2])
				copy(want[limit/2:], changes[limit/2:])
				verify(want)
				re.NoError(manager.CreateAffinityGroups(probe))
				return
			}
			adds := tc.adds
			initial := slices.Clone(changes)
			for i := range initial {
				if i < adds {
					initial[i].KeyRanges = nil
				} else if i%2 == 0 {
					initial[i].KeyRanges = testKeyRanges(ids[i]+"a", ids[i]+"b", ids[i]+"b", ids[i]+"c")
				}
			}
			re.NoError(manager.CreateAffinityGroups(initial))
			last := len(changes) - 1
			for _, i := range []int{adds, last} {
				_, err := manager.UpdateAffinityGroupPeers(ids[i], 1, []uint64{1})
				re.NoError(err)
				_, matched := manager.GetAndCacheRegionAffinityGroupState(generateRegionForTest(uint64(i+1), []uint64{1}, changes[i].KeyRanges[0]))
				re.True(matched)
			}
			failing.remaining = 1
			re.NoError(manager.UpdateAffinityGroupKeyRanges(initial[:1], []GroupKeyRanges{{GroupID: ids[last]}}))
			re.ErrorIs(manager.UpdateAffinityGroupKeyRanges(changes[:adds], changes[adds:]), errAffinityTxn)
			verify(initial)
			failing.remaining = 2
			re.ErrorIs(manager.UpdateAffinityGroupKeyRanges(changes[:adds], changes[adds:]), errAffinityTxn)
			copy(initial[:min(limit, adds)], changes)
			for i := min(limit, adds); i < limit; i++ {
				initial[i].KeyRanges = initial[i].KeyRanges[1:]
			}
			verify(initial)
			if adds < limit {
				re.Zero(manager.GetAffinityGroupState(ids[adds]).RegionCount)
			}
			re.Equal(1, manager.GetAffinityGroupState(ids[last]).RegionCount)
			re.ErrorContains(manager.CreateAffinityGroups([]GroupKeyRanges{{GroupID: "overlap", KeyRanges: changes[0].KeyRanges}}), "overlap")
		})
	}
}

func testCreateAffinityGroupsDuplicateIDs(t *testing.T) {
	t.Helper()
	re := require.New(t)
	manager := newTxnTestManager(t)
	group := GroupKeyRanges{GroupID: "duplicate", KeyRanges: []keyutil.KeyRange{transactionRangeForTest(1, 1)}}
	// Put the duplicate beyond the first transaction to catch partial creation.
	batch := []GroupKeyRanges{group}
	for i := range etcdutil.MaxEtcdTxnOps {
		batch = append(batch, GroupKeyRanges{GroupID: fmt.Sprintf("padding_%d", i)})
	}
	batch = append(batch, GroupKeyRanges{GroupID: group.GroupID})
	assertRejected := func(want int) {
		for _, skipExisting := range []bool{false, true} {
			_, err := manager.CreateAffinityGroupsWithContext(t.Context(), batch, skipExisting)
			re.ErrorIs(err, errs.ErrAffinityGroupContent)
			var ids []string
			re.NoError(manager.storage.LoadAllAffinityGroups(func(id, _ string) { ids = append(ids, id) }))
			re.Len(ids, want)
			re.Equal(want, manager.GetAffinityGroupCount())
		}
	}
	assertRejected(0)
	re.Empty(manager.keyRanges)
	re.Nil(manager.regionLabeler.GetLabelRule(GetLabelRuleID(group.GroupID)))
	re.NoError(manager.CreateAffinityGroups([]GroupKeyRanges{group}))
	assertRejected(1)
	re.Equal(group, manager.keyRanges[group.GroupID])
}

func testUpdateAffinityGroupKeyRangesEmptyOperations(t *testing.T) {
	t.Helper()
	re := require.New(t)
	manager := newTxnTestManager(t)
	id := "group"
	empty := GroupKeyRanges{GroupID: id}
	re.NoError(manager.CreateAffinityGroups([]GroupKeyRanges{empty}))
	op := GroupKeyRanges{GroupID: id, KeyRanges: []keyutil.KeyRange{transactionRangeForTest(1, 1)}}
	for _, ops := range [][]GroupKeyRanges{{empty, op}, {op, empty}} {
		re.NoError(manager.UpdateAffinityGroupKeyRanges(ops, []GroupKeyRanges{{GroupID: "missing"}}))
		re.Equal(op, manager.keyRanges[id])
		other := GroupKeyRanges{GroupID: id, KeyRanges: []keyutil.KeyRange{transactionRangeForTest(1, 2)}}
		for _, duplicate := range []struct{ add, remove []GroupKeyRanges }{
			{add: []GroupKeyRanges{other, other}},
			{remove: []GroupKeyRanges{op, op}},
			{add: []GroupKeyRanges{other}, remove: []GroupKeyRanges{op}},
		} {
			re.ErrorIs(manager.UpdateAffinityGroupKeyRanges(duplicate.add, duplicate.remove), errs.ErrAffinityGroupExist)
			re.Equal(op, manager.keyRanges[id])
		}
		re.NoError(manager.UpdateAffinityGroupKeyRanges([]GroupKeyRanges{empty}, []GroupKeyRanges{empty, op}))
		re.Zero(manager.GetAffinityGroupState(id).RangeCount)
		re.Nil(manager.regionLabeler.GetLabelRule(GetLabelRuleID(id)))
	}
	re.NoError(manager.UpdateAffinityGroupKeyRanges([]GroupKeyRanges{empty, empty, {GroupID: "missing"}}, nil))
}

func testNextGenCustomGroupMergedRanges(t *testing.T) {
	t.Helper()
	re := require.New(t)
	manager := newTxnTestManager(t)
	group := GroupKeyRanges{GroupID: "custom", KeyRanges: []keyutil.KeyRange{transactionRangeForTest(1, 1)}}
	re.NoError(manager.CreateAffinityGroups([]GroupKeyRanges{group}))
	add := GroupKeyRanges{GroupID: group.GroupID, KeyRanges: []keyutil.KeyRange{transactionRangeForTest(4, 1)}}
	re.NoError(validateGroupKeyRanges(add))
	re.ErrorIs(manager.UpdateAffinityGroupKeyRanges([]GroupKeyRanges{add}, nil), errs.ErrAffinityGroupContent)
	re.Equal(group, manager.keyRanges[group.GroupID])
}

type rangeOrderStorage struct {
	storage.Storage
	operations []string
	failSaveID string
}

func (s *rangeOrderStorage) SaveRegionRule(txn kv.Txn, id string, rule any) error {
	s.operations = append(s.operations, id)
	if id == s.failSaveID {
		return errors.New("injected range storage failure")
	}
	return s.Storage.SaveRegionRule(txn, id, rule)
}

func (s *rangeOrderStorage) DeleteRegionRule(txn kv.Txn, id string) error {
	s.operations = append(s.operations, id)
	return s.Storage.DeleteRegionRule(txn, id)
}

func TestUpdateAffinityGroupKeyRangesPartialCommit(t *testing.T) {
	re := require.New(t)
	store := &rangeOrderStorage{Storage: storage.NewStorageWithMemoryBackend()}
	manager := newTestAffinityManager(t, store, core.NewStoresInfo())
	regionLabeler := manager.regionLabeler

	// Empty operations consume no transaction slots. The first transaction
	// commits every nonempty add and the first two nonempty removes.
	const addCount = maxAffinityTxnOps - 2
	add := make([]GroupKeyRanges, 1, addCount+1)
	add[0].GroupID = "empty-add"
	initial := make([]GroupKeyRanges, 0, addCount+4)
	expected := make(map[string]GroupKeyRanges, addCount+3)
	for i := range addCount {
		id := fmt.Sprintf("add-%03d", addCount-i)
		op := GroupKeyRanges{GroupID: id, KeyRanges: []keyutil.KeyRange{transactionRangeForTest(1, int64(i+1))}}
		initial = append(initial, GroupKeyRanges{GroupID: id})
		add = append(add, op)
		expected[id] = op
	}
	remove := []GroupKeyRanges{{GroupID: "empty-remove"}}
	for i, tc := range []struct {
		id        string
		removeAll bool
		committed bool
	}{
		{id: "z-remove", committed: true},
		{id: "a-remove", removeAll: true, committed: true},
		{id: "m-remove", removeAll: true},
		{id: "b-remove"},
	} {
		tableID := int64(1000 + 2*i)
		removed := transactionRangeForTest(1, tableID)
		ranges := []keyutil.KeyRange{removed}
		if !tc.removeAll {
			ranges = append(ranges, transactionRangeForTest(1, tableID+1))
		}
		initial = append(initial, GroupKeyRanges{GroupID: tc.id, KeyRanges: ranges})
		remove = append(remove, GroupKeyRanges{GroupID: tc.id, KeyRanges: []keyutil.KeyRange{removed}})
		if tc.committed {
			ranges = ranges[1:]
		}
		if len(ranges) > 0 {
			expected[tc.id] = GroupKeyRanges{GroupID: tc.id, KeyRanges: ranges}
		}
	}
	re.NoError(manager.CreateAffinityGroups(initial))
	store.operations = nil
	// Fail the second transaction after it has staged its first removal.
	store.failSaveID = GetLabelRuleID("b-remove")
	re.ErrorContains(manager.UpdateAffinityGroupKeyRanges(add, remove), "injected range storage failure")

	var order []string
	for _, ops := range [][]GroupKeyRanges{add[1:], remove[1:]} {
		for _, op := range ops {
			order = append(order, GetLabelRuleID(op.GroupID))
		}
	}
	re.Equal(order, store.operations, "storage must follow request order, with all adds before removes")

	reloaded := newTestAffinityManager(t, store, core.NewStoresInfo())
	reloadedLabeler := reloaded.regionLabeler
	re.Equal(expected, reloaded.keyRanges, "storage should contain only the committed updates")
	re.Equal(expected, manager.keyRanges, "cached key ranges should match storage")
	for _, group := range initial {
		id := group.GroupID
		re.Equal(len(expected[id].KeyRanges), manager.GetAffinityGroupState(id).RangeCount, id)
		ruleID := GetLabelRuleID(id)
		re.Equal(reloadedLabeler.GetLabelRule(ruleID), regionLabeler.GetLabelRule(ruleID), id)
	}
}

// TestDeleteAffinityGroupsForceMissing verifies force deletion tolerates missing IDs.
func TestDeleteAffinityGroupsForceMissing(t *testing.T) {
	test := newTargetTest(t)
	createGroupForTest(test.Assertions, test.Manager, "g", 1)
	test.NoError(test.DeleteAffinityGroups([]string{"missing", "g"}, true))
	test.Nil(test.GetAffinityGroupState("g"))
	test.Nil(test.regionLabeler.GetLabelRule(GetLabelRuleID("g")))
}
