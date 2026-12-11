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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/codec"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/keyutil"
)

func TestTiDBGroupIDValidation(t *testing.T) {
	const modeFlag = "github.com/tikv/pd/pkg/versioninfo/kerneltype/mockNextGenBuildFlag"
	for _, nextGen := range []bool{false, true} {
		t.Run(fmt.Sprintf("nextgen=%t", nextGen), func(t *testing.T) {
			require.NoError(t, failpoint.Enable(modeFlag, fmt.Sprintf("return(%t)", nextGen)))
			t.Cleanup(func() { require.NoError(t, failpoint.Disable(modeFlag)) })
			for _, id := range []string{"custom_group", "_tidb_ks0_t_1", "_tidb_ks42_pt_1001_p3", "_tidb_ks16777215_t_9223372036854775807", "_tidb_ks0_tg_1", "_tidb_ks42_tg_100", "_tidb_ks16777215_tg_9223372036854775807", "_tidb_ks42_tg_100_i0", "_tidb_ks42_tg_100_i1"} {
				require.NoError(t, ValidateGroupID(id), id)
			}
			for _, id := range []string{"_tidb_t_1001", "_tidb_pt_1001_p3", "_tidb_tg_100", "_tidb_tg_100_i0", "_tidb_ks16777216_t_1", "_tidb_ks42_t_0", "_tidb_ks42_pt_1_p0", "_tidb_ks42_t_9223372036854775808", "_tidb_ks42_pt_1_p9223372036854775808", "_tidb_ks042_t_1", "_tidb_ks42_t_01", "_tidb_ks42", "_tidb_ks42_t_1_extra", "_tidb_ks16777216_tg_1", "_tidb_ks01_tg_1", "_tidb_ks1_tg_0", "_tidb_ks1_tg_01", "_tidb_ks1_tg_9223372036854775808", "_tidb_ks1_tg_1_extra", "_tidb_ks1_tg_1_i01", "_tidb_ks1_tg_1_i9223372036854775808"} {
				if nextGen {
					require.Error(t, ValidateGroupID(id), id)
				} else {
					require.NoError(t, ValidateGroupID(id), id)
				}
			}
			for _, keyspaceID := range []uint32{0, 42, 43, 16777215} {
				lower := codec.EncodeKeyspaceBoundary(codec.TxnKeyspaceModePrefix, keyspaceID)
				upper := codec.EncodeKeyspaceBoundary(codec.TxnKeyspaceModePrefix, keyspaceID+1)
				for _, id := range []string{fmt.Sprintf("_tidb_ks%d_pt_1001_p3", keyspaceID), fmt.Sprintf("_tidb_ks%d_tg_100", keyspaceID), "custom_group"} {
					group := GroupKeyRanges{
						GroupID:   id,
						KeyRanges: []keyutil.KeyRange{{StartKey: lower[:], EndKey: upper[:]}},
					}
					require.NoError(t, validateGroupKeyRanges(group))
					for _, kr := range []keyutil.KeyRange{
						{},
						{StartKey: []byte("a"), EndKey: []byte("b")},
						{StartKey: lower[:], EndKey: nil},
						{StartKey: upper[:], EndKey: upper[:]},
						{StartKey: upper[:], EndKey: []byte("z")},
					} {
						group.KeyRanges = []keyutil.KeyRange{kr}
						if nextGen {
							require.Error(t, validateGroupKeyRanges(group))
						} else {
							require.NoError(t, validateGroupKeyRanges(group))
						}
					}
				}
			}
		})
	}
	t.Run("NextGen range boundaries", testNextGenRangeBoundaries)
}

func testNextGenRangeBoundaries(t *testing.T) {
	t.Helper()
	re := require.New(t)
	const modeFlag = "github.com/tikv/pd/pkg/versioninfo/kerneltype/mockNextGenBuildFlag"
	re.NoError(failpoint.Enable(modeFlag, "return(true)"))
	t.Cleanup(func() { re.NoError(failpoint.Disable(modeFlag)) })
	upper := codec.EncodeKeyspaceBoundary(codec.TxnKeyspaceModePrefix, 1<<24)
	for _, id := range []string{"custom", "_tidb_ks16777215_t_1"} {
		for _, start := range [][]byte{codec.EncodeBytes([]byte("y")), codec.EncodeBytes([]byte("y\x00")), {'x', 0xff, 0xff, 0xff, 't'}} {
			re.ErrorIs(validateGroupKeyRanges(GroupKeyRanges{GroupID: id, KeyRanges: []keyutil.KeyRange{{StartKey: start, EndKey: upper[:]}}}), errs.ErrAffinityGroupContent)
		}
	}

	// A short encoded x-prefix below boundary(2) still belongs to keyspace 1.
	end := codec.EncodeKeyspaceBoundary(codec.TxnKeyspaceModePrefix, 2)
	beforeTwo := append([]byte(nil), end[:]...)
	beforeTwo[len(beforeTwo)-1]--
	re.NoError(validateGroupKeyRanges(GroupKeyRanges{GroupID: "custom", KeyRanges: []keyutil.KeyRange{{StartKey: beforeTwo, EndKey: end[:]}}}))
}

func TestGroupState(t *testing.T) {
	re := require.New(t)
	group := &GroupState{
		ID:                        "group1",
		LeaderStoreID:             1,
		VoterStoreIDs:             []uint64{1, 2, 3},
		AffinitySchedulingAllowed: true,
	}
	// keyRange is unused in this test.
	region := generateRegionForTest(100, []uint64{1, 2, 3}, nonOverlappingRange)
	re.True(group.isRegionAffinity(region))
	region = generateRegionForTest(100, []uint64{2, 1, 3}, nonOverlappingRange)
	re.False(group.isRegionAffinity(region))
	region = generateRegionForTest(100, []uint64{1, 2, 4}, nonOverlappingRange)
	re.False(group.isRegionAffinity(region))

	group.AffinitySchedulingAllowed = false
	region = generateRegionForTest(100, []uint64{1, 2, 3}, nonOverlappingRange)
	re.False(group.isRegionAffinity(region))
}

func TestAdjustGroup(t *testing.T) {
	test := newTargetTest(t)
	for _, tc := range []struct {
		name, id string
		leader   uint64
		voters   []uint64
		valid    bool
	}{
		{"valid", "TEST-group_1", 1, []uint64{1, 2, 3}, true},
		{"empty ID", "", 1, []uint64{1}, false},
		{"long ID", strings.Repeat("a", 65), 1, []uint64{1}, false},
		{"invalid character", "TEST-group@2", 1, []uint64{1}, false},
		{"missing leader", "g", 0, []uint64{1}, false},
		{"missing voters", "g", 1, nil, false},
		{"leader outside voters", "g", 1, []uint64{2, 3}, false},
		{"duplicate voters", "g", 1, []uint64{1, 1, 3}, false},
		{"missing store", "g", 1, []uint64{1, 5}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := test.AdjustGroup(&Group{ID: tc.id, LeaderStoreID: tc.leader, VoterStoreIDs: tc.voters})
			require.Equal(t, tc.valid, err == nil, "%v", err)
		})
	}
}
func TestPolicyValidationMatrix(t *testing.T) {
	re := require.New(t)
	store := storage.NewStorageWithMemoryBackend()
	for _, group := range []*Group{
		{ID: "empty"},
		{ID: "auto", BalancePolicy: BalancePolicyAuto},
		{ID: "fixed", BalancePolicy: BalancePolicyFixed},
		{ID: "invalid", BalancePolicy: BalancePolicy("manual")},
	} {
		re.NoError(store.RunInTxn(t.Context(), func(txn kv.Txn) error {
			return store.SaveAffinityGroup(txn, group.ID, group)
		}))
	}
	manager := newTargetTestWithStorage(t, t.Context(), store).Manager
	// A group with an unknown policy written by a newer version is still loaded and keeps its target.
	re.Equal(4, manager.GetAffinityGroupCount())
	for id, fixed := range map[string]bool{"empty": false, "auto": false, "fixed": true, "invalid": true} {
		re.Equal(fixed, manager.GetAffinityGroupState(id).BalancePolicy.IsFixed(), id)
	}
	for _, policy := range []BalancePolicy{"", BalancePolicyAuto, BalancePolicyFixed, BalancePolicy("manual")} {
		group := &Group{ID: "watch", BalancePolicy: policy}
		manager.SyncGroupFromEtcd(group)
		re.Equal(policy, manager.GetAffinityGroupState("watch").BalancePolicy)
		if policy == "manual" {
			re.ErrorIs(manager.AdjustGroup(group), errs.ErrAffinityGroupContent)
		} else {
			re.NoError(manager.AdjustGroup(group))
		}
	}
}
