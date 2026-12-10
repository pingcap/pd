// Copyright 2022 TiKV Project Authors.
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

package schedulers

import (
	"fmt"
	"testing"

	"github.com/docker/go-units"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/statistics"
	"github.com/tikv/pd/pkg/statistics/utils"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/operatorutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/versioninfo"
)

func TestHotWriteRegionScheduleWithRevertRegionsDimSecond(t *testing.T) {
	// This is a test that searchRevertRegions finds a solution of rank 1.
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	sche, err := CreateScheduler(writeType, oc, storage.NewStorageWithMemoryBackend(), nil, nil)
	re.NoError(err)
	hb := sche.(*hotScheduler)
	hb.types = []resourceType{writePeer}
	hb.conf.setDstToleranceRatio(0.0)
	hb.conf.setSrcToleranceRatio(0.0)
	hb.conf.setRankFormulaVersion("v1")
	hb.conf.setHistorySampleDuration(0)
	tc.SetClusterVersion(versioninfo.MinSupportedVersion(versioninfo.Version4_0))
	tc.AddRegionStore(1, 20)
	tc.AddRegionStore(2, 20)
	tc.AddRegionStore(3, 20)
	tc.AddRegionStore(4, 20)
	tc.AddRegionStore(5, 20)
	hb.conf.WritePeerPriorities = []string{utils.BytePriority, utils.KeyPriority}

	tc.UpdateStorageWrittenStats(1, 15*units.MiB*utils.StoreHeartBeatReportInterval, 15*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageWrittenStats(2, 16*units.MiB*utils.StoreHeartBeatReportInterval, 20*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageWrittenStats(3, 15*units.MiB*utils.StoreHeartBeatReportInterval, 15*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageWrittenStats(4, 15*units.MiB*utils.StoreHeartBeatReportInterval, 15*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageWrittenStats(5, 14*units.MiB*utils.StoreHeartBeatReportInterval, 10*units.MiB*utils.StoreHeartBeatReportInterval)
	addRegionInfo(tc, utils.Write, []testRegionInfo{
		{6, []uint64{3, 2, 4}, 2 * units.MiB, 3 * units.MiB, 0},
		{7, []uint64{1, 4, 5}, 2 * units.MiB, 0.1 * units.MiB, 0},
	})
	// No operators can be generated when RankFormulaVersion == "v1".
	ops, _ := hb.Schedule(tc, false)
	re.Empty(ops)
	re.False(hb.searchRevertRegions[writePeer])

	hb.conf.setRankFormulaVersion("v2")
	// searchRevertRegions becomes true after the first `Schedule`.
	ops, _ = hb.Schedule(tc, false)
	re.Empty(ops)
	re.True(hb.searchRevertRegions[writePeer])
	// Two operators can be generated when RankFormulaVersion == "v2".
	ops, _ = hb.Schedule(tc, false)
	/* The revert region is currently disabled for the rank 1 case.
	re.Len(ops, 2)
	operatorutil.CheckTransferPeer(re, ops[0], operator.OpHotRegion, 2, 5)
	operatorutil.CheckTransferPeer(re, ops[1], operator.OpHotRegion, 5, 2)
	*/
	re.Empty(ops)
	re.True(hb.searchRevertRegions[writePeer])
	clearPendingInfluence(hb)
	// When there is a better solution, there will only be one operator.
	addRegionInfo(tc, utils.Write, []testRegionInfo{
		{8, []uint64{3, 2, 4}, 0.5 * units.MiB, 3 * units.MiB, 0},
	})
	ops, _ = hb.Schedule(tc, false)
	re.Len(ops, 1)
	operatorutil.CheckTransferPeer(re, ops[0], operator.OpHotRegion, 2, 5)
	re.False(hb.searchRevertRegions[writePeer])
	clearPendingInfluence(hb)
}

func TestHotWriteRegionScheduleWithRevertRegionsDimFirst(t *testing.T) {
	// This is a test that searchRevertRegions finds a solution of rank 3.
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	sche, err := CreateScheduler(writeType, oc, storage.NewStorageWithMemoryBackend(), nil, nil)
	re.NoError(err)
	hb := sche.(*hotScheduler)
	hb.types = []resourceType{writePeer}
	hb.conf.setDstToleranceRatio(0.0)
	hb.conf.setSrcToleranceRatio(0.0)
	hb.conf.setRankFormulaVersion("v1")
	hb.conf.setHistorySampleDuration(0)
	tc.SetClusterVersion(versioninfo.MinSupportedVersion(versioninfo.Version4_0))
	tc.AddRegionStore(1, 20)
	tc.AddRegionStore(2, 20)
	tc.AddRegionStore(3, 20)
	tc.AddRegionStore(4, 20)
	tc.AddRegionStore(5, 20)
	hb.conf.WritePeerPriorities = []string{utils.BytePriority, utils.KeyPriority}

	tc.UpdateStorageWrittenStats(1, 15*units.MiB*utils.StoreHeartBeatReportInterval, 15*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageWrittenStats(2, 20*units.MiB*utils.StoreHeartBeatReportInterval, 14*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageWrittenStats(3, 15*units.MiB*utils.StoreHeartBeatReportInterval, 15*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageWrittenStats(4, 15*units.MiB*utils.StoreHeartBeatReportInterval, 15*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageWrittenStats(5, 10*units.MiB*utils.StoreHeartBeatReportInterval, 16*units.MiB*utils.StoreHeartBeatReportInterval)
	addRegionInfo(tc, utils.Write, []testRegionInfo{
		{6, []uint64{3, 2, 4}, 3 * units.MiB, 1.8 * units.MiB, 0},
		{7, []uint64{1, 4, 5}, 0.1 * units.MiB, 2 * units.MiB, 0},
	})
	// One operator can be generated when RankFormulaVersion == "v1".
	ops, _ := hb.Schedule(tc, false)
	re.Len(ops, 1)
	operatorutil.CheckTransferPeer(re, ops[0], operator.OpHotRegion, 2, 5)
	re.False(hb.searchRevertRegions[writePeer])
	clearPendingInfluence(hb)

	hb.conf.setRankFormulaVersion("v2")
	// searchRevertRegions becomes true after the first `Schedule`.
	ops, _ = hb.Schedule(tc, false)
	re.Len(ops, 1)
	re.True(hb.searchRevertRegions[writePeer])
	clearPendingInfluence(hb)
	// Two operators can be generated when RankFormulaVersion == "v2".
	ops, _ = hb.Schedule(tc, false)
	re.Len(ops, 2)
	operatorutil.CheckTransferPeer(re, ops[0], operator.OpHotRegion, 2, 5)
	operatorutil.CheckTransferPeer(re, ops[1], operator.OpHotRegion, 5, 2)
	re.True(hb.searchRevertRegions[writePeer])

	re.Len(hb.regionPendings, 2)
	mainPending := hb.regionPendings[ops[0].RegionID()]
	re.NotNil(mainPending)
	re.Equal([]uint64{2}, mainPending.froms)
	re.Equal(uint64(5), mainPending.to)
	revertPending := hb.regionPendings[ops[1].RegionID()]
	re.NotNil(revertPending)
	re.Equal([]uint64{5}, revertPending.froms)
	re.Equal(uint64(2), revertPending.to)

	// The reverse move offsets the main move's pending load and peer count.
	storeInfos := statistics.SummaryStoreInfos(tc.GetStores())
	hb.summaryPendingInfluence(tc, storeInfos)
	re.NotNil(storeInfos[2].PendingSum)
	re.NotNil(storeInfos[5].PendingSum)
	re.InDelta(-2.9*units.MiB, storeInfos[2].PendingSum.Loads[utils.RegionWriteBytes], 1)
	re.InDelta(0.2*units.MiB, storeInfos[2].PendingSum.Loads[utils.RegionWriteKeys], 1)
	re.InDelta(2.9*units.MiB, storeInfos[5].PendingSum.Loads[utils.RegionWriteBytes], 1)
	re.InDelta(-0.2*units.MiB, storeInfos[5].PendingSum.Loads[utils.RegionWriteKeys], 1)
	re.Zero(storeInfos[2].PendingSum.HotPeerCount)
	re.Zero(storeInfos[5].PendingSum.HotPeerCount)
	for _, storeID := range []uint64{1, 3, 4} {
		re.Nil(storeInfos[storeID].PendingSum)
	}
	clearPendingInfluence(hb)
}

func TestHotRegionRevertAffinity(t *testing.T) {
	for _, testCase := range []struct {
		name     string
		resource resourceType
		buckets  bool
		expired  bool
	}{
		{name: "move-peer", resource: writePeer},
		{name: "transfer-leader", resource: readLeader},
		{name: "split-buckets", resource: writePeer, buckets: true},
		{name: "expired-group", resource: writePeer, expired: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			re := require.New(t)
			cancel, _, tc, oc := prepareSchedulersTest()
			defer cancel()
			hb := newHotScheduler(oc, initHotRegionScheduleConfig())
			hb.types = []resourceType{testCase.resource}
			hb.conf.setRankFormulaVersion("v2")
			hb.conf.setHistorySampleDuration(0)
			hb.conf.setSrcToleranceRatio(0)
			hb.conf.setDstToleranceRatio(0)
			hb.conf.WritePeerPriorities = []string{utils.BytePriority, utils.KeyPriority}
			hb.conf.ReadPriorities = []string{utils.BytePriority, utils.KeyPriority}
			hb.searchRevertRegions[testCase.resource] = true
			tc.SetClusterVersion(versioninfo.MinSupportedVersion(versioninfo.Version4_0))
			// Loads from TestHotWriteRegionScheduleWithRevertRegionsDimFirst: Region 6 goes from
			// store 2 to 5, and reverting Region 7, which the group covers, from 5 to 2 improves it.
			rwTy, updateStats, checkTransfer := utils.Write, tc.UpdateStorageWrittenStats, operatorutil.CheckTransferPeer
			regions := []testRegionInfo{
				{6, []uint64{3, 2, 4}, 3 * units.MiB, 1.8 * units.MiB, 0},
				{7, []uint64{1, 4, 5}, 0.1 * units.MiB, 2 * units.MiB, 0},
			}
			if testCase.resource == readLeader {
				rwTy, updateStats, checkTransfer = utils.Read, tc.UpdateStorageReadStats, operatorutil.CheckTransferLeader
				regions[0].peers, regions[1].peers = []uint64{2, 1, 5}, []uint64{5, 4, 2}
			}
			for id := uint64(1); id <= 5; id++ {
				tc.AddRegionStore(id, 20)
				updateStats(id, 15*units.MiB*utils.StoreHeartBeatReportInterval, 15*units.MiB*utils.StoreHeartBeatReportInterval)
			}
			updateStats(2, 20*units.MiB*utils.StoreHeartBeatReportInterval, 14*units.MiB*utils.StoreHeartBeatReportInterval)
			updateStats(5, 10*units.MiB*utils.StoreHeartBeatReportInterval, 16*units.MiB*utils.StoreHeartBeatReportInterval)
			addRegionInfo(tc, rwTy, regions)
			revertRegion := tc.GetRegion(7)
			keyRange := testutil.TxnKeyspaceRange(revertRegion.GetStartKey(), revertRegion.GetEndKey())
			revertRegion = revertRegion.Clone(core.WithStartKey(keyRange.StartKey), core.WithEndKey(keyRange.EndKey))
			if testCase.buckets {
				// An oversized revert Region with buckets gets a USEKEY split instead of a move.
				tc.SetRegionBucketEnabled(true)
				revertRegion = revertRegion.Clone(core.SetApproximateSize(1024))
				re.True(revertRegion.UpdateBuckets(&metapb.Buckets{
					RegionId: 7, PeriodInMs: 1000,
					Keys: [][]byte{keyRange.StartKey, testutil.TxnKeyspaceKey(fmt.Appendf(nil, "%20d5", 7)), keyRange.EndKey},
				}, revertRegion.GetBuckets()))
			}
			tc.PutRegion(revertRegion)
			mgr := tc.GetAffinityManager()
			re.NoError(mgr.CreateAffinityGroups([]affinity.GroupKeyRanges{{
				GroupID: "hot-revert", KeyRanges: []keyutil.KeyRange{keyRange},
			}}))
			_, err := mgr.UpdateAffinityGroupPeers("hot-revert", regions[1].peers[0], regions[1].peers)
			re.NoError(err)
			if testCase.expired {
				// An expired group allows regular scheduling, so the revert is kept.
				mgr.ExpireAffinityGroup("hot-revert")
			}
			ops, _ := hb.Schedule(tc, false)
			if testCase.expired {
				re.Len(ops, 2)
				re.Equal(uint64(7), ops[1].RegionID())
				checkTransfer(re, ops[1], operator.OpHotRegion, 5, 2)
			} else {
				re.Len(ops, 1)
			}
			re.Equal(uint64(6), ops[0].RegionID())
			checkTransfer(re, ops[0], operator.OpHotRegion, 2, 5)
		})
	}
}

func TestHotWriteRegionScheduleWithRevertRegionsAndPlacementV2(t *testing.T) {
	for _, testCase := range []struct {
		name                  string
		revertTargetMatchesB  bool
		historyRejectsRevert  bool
		locationLabelsOnly    bool
		disablePlacementRules bool
		validLocationRevert   bool
		expectedOperatorCount int
	}{
		{name: "valid revert", revertTargetMatchesB: true, expectedOperatorCount: 2},
		{name: "invalid revert", expectedOperatorCount: 1},
		{name: "revert rejected by scoped history", revertTargetMatchesB: true, historyRejectsRevert: true, expectedOperatorCount: 1},
		{name: "revert rejected by location labels", locationLabelsOnly: true, expectedOperatorCount: 1},
		{name: "revert rejected without placement rules", locationLabelsOnly: true, disablePlacementRules: true, expectedOperatorCount: 1},
		{name: "valid revert without placement rules", locationLabelsOnly: true, disablePlacementRules: true, validLocationRevert: true, expectedOperatorCount: 2},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			re := require.New(t)
			cancel, _, tc, oc := prepareSchedulersTest()
			defer cancel()
			tc.SetEnablePlacementRules(!testCase.disablePlacementRules)
			sche, err := CreateScheduler(writeType, oc, storage.NewStorageWithMemoryBackend(), nil, nil)
			re.NoError(err)
			hb := sche.(*hotScheduler)
			hb.types = []resourceType{writePeer}
			hb.conf.setRankFormulaVersion("v2")
			hb.conf.WritePeerPriorities = []string{utils.BytePriority, utils.KeyPriority}
			// Retain one complete history sample so both current and historical
			// placement-scoped safeguards are active without waiting in the test.
			historyInterval := hb.conf.getHistorySampleInterval()
			hb.conf.setHistorySampleDuration(historyInterval)
			hb.updateHistoryLoadConfig(historyInterval, historyInterval)
			tc.SetClusterVersion(versioninfo.MinSupportedVersion(versioninfo.Version4_0))

			storeLabels := map[uint64]map[string]string{
				1: {"b": "yes"},
				2: {"a": "yes"},
				3: {"b": "yes"},
				4: {"a": "yes"},
				5: {"a": "yes", "b": "yes"},
			}
			if testCase.locationLabelsOnly {
				storeLabels = map[uint64]map[string]string{
					1: {"zone": "a"},
					2: {"zone": "a"},
					3: {"zone": "b"},
					4: {"zone": "b"},
					5: {"zone": "c"},
				}
				if testCase.validLocationRevert {
					storeLabels[2]["zone"] = "c"
				}
			} else if testCase.revertTargetMatchesB {
				storeLabels[2]["b"] = "yes"
			}
			for id, labels := range storeLabels {
				tc.AddLabelsStore(id, 20, labels)
			}
			tc.SetStoreBusy(4, true)
			if testCase.locationLabelsOnly {
				tc.SetMaxReplicasWithLabel(!testCase.disablePlacementRules, 3, "zone")
				re.False(getPlacementLoadState(tc, "v2").enabled)
			} else {
				re.NoError(tc.SetRule(&placement.Rule{
					GroupID: placement.DefaultGroupID, ID: placement.DefaultRuleID,
					Role: placement.Voter, Count: 1,
					LabelConstraints: []placement.LabelConstraint{{Key: "a", Op: placement.In, Values: []string{"yes"}}},
				}))
				re.NoError(tc.SetRule(&placement.Rule{
					GroupID: placement.DefaultGroupID, ID: "voter-b",
					Role: placement.Voter, Count: 2,
					LabelConstraints: []placement.LabelConstraint{{Key: "b", Op: placement.In, Values: []string{"yes"}}},
				}))
			}

			storeLoads := map[uint64]statistics.Loads{
				1: {utils.ByteDim: 15 * units.MiB, utils.KeyDim: 15 * units.MiB},
				2: {utils.ByteDim: 20 * units.MiB, utils.KeyDim: 14 * units.MiB},
				3: {utils.ByteDim: 15 * units.MiB, utils.KeyDim: 15 * units.MiB},
				4: {utils.ByteDim: 15 * units.MiB, utils.KeyDim: 15 * units.MiB},
				5: {utils.ByteDim: 10 * units.MiB, utils.KeyDim: 16 * units.MiB},
			}
			for id, loads := range storeLoads {
				tc.UpdateStorageWrittenStats(
					id,
					uint64(loads[utils.ByteDim]*utils.StoreHeartBeatReportInterval),
					uint64(loads[utils.KeyDim]*utils.StoreHeartBeatReportInterval),
				)
				historyLoads := loads
				if testCase.historyRejectsRevert {
					// The main move still passes by byte load, while the revert
					// source and target no longer straddle their scoped key history.
					historyLoads[utils.KeyDim] = 15 * units.MiB
				}
				hb.stHistoryLoads.Add(id, utils.Write, constant.RegionKind, historyLoads)
			}
			addRegionInfo(tc, utils.Write, []testRegionInfo{
				{6, []uint64{3, 2, 1}, 3 * units.MiB, 1.8 * units.MiB, 0},
				{7, []uint64{1, 4, 5}, 0.1 * units.MiB, 2 * units.MiB, 0},
			})
			if testCase.locationLabelsOnly && !testCase.disablePlacementRules {
				revertFit := tc.GetRuleManager().FitRegion(tc.GetBasicCluster(), tc.GetRegion(7))
				re.True(revertFit.IsSatisfied())
				re.False(revertFit.Replace(5, tc.GetStore(2)))
			}
			mainRegion := tc.GetRegion(6)
			sourcePeers := append(mainRegion.GetPeers()[:0:0], mainRegion.GetStorePeer(2))
			for _, item := range tc.ExpiredWriteItems(mainRegion.Clone(core.SetPeers(sourcePeers))) {
				tc.Update(item, utils.Write)
			}

			ops, _ := hb.Schedule(tc, false)
			re.Len(ops, 1)
			re.True(hb.searchRevertRegions[writePeer])
			clearPendingInfluence(hb)

			ops, _ = hb.Schedule(tc, false)
			re.Len(ops, testCase.expectedOperatorCount)
			operatorutil.CheckTransferPeer(re, ops[0], operator.OpHotRegion, 2, 5)
			if testCase.expectedOperatorCount == 2 {
				operatorutil.CheckTransferPeer(re, ops[1], operator.OpHotRegion, 5, 2)
			}
			re.True(hb.searchRevertRegions[writePeer])
			clearPendingInfluence(hb)
		})
	}
}

func TestHotWriteRegionScheduleWithRevertRegionsInSamePlacementScope(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	tc.SetEnablePlacementRules(true)
	sche, err := CreateScheduler(writeType, oc, storage.NewStorageWithMemoryBackend(), nil, nil)
	re.NoError(err)
	hb := sche.(*hotScheduler)
	hb.types = []resourceType{writePeer}
	hb.conf.setRankFormulaVersion("v2")
	hb.conf.setHistorySampleDuration(0)
	hb.conf.WritePeerPriorities = []string{utils.BytePriority, utils.KeyPriority}
	tc.SetClusterVersion(versioninfo.MinSupportedVersion(versioninfo.Version4_0))

	for id := uint64(1); id <= 6; id++ {
		pool := "target"
		if id == 6 {
			pool = "other"
		}
		tc.AddLabelsStore(id, 20, map[string]string{"pool": pool})
	}
	// Leave store 5 as the only legal destination for the main Region.
	tc.SetStoreBusy(1, true)
	tc.SetStoreBusy(6, true)
	re.NoError(tc.SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      placement.DefaultRuleID,
		Role:    placement.Voter,
		Count:   3,
		LabelConstraints: []placement.LabelConstraint{
			{Key: "pool", Op: placement.In, Values: []string{"target"}},
		},
	}))

	storeLoads := map[uint64]statistics.Loads{
		1: {utils.ByteDim: 15 * units.MiB},
		2: {utils.ByteDim: 20 * units.MiB, utils.KeyDim: 14 * units.MiB},
		3: {utils.ByteDim: 15 * units.MiB},
		4: {utils.ByteDim: 15 * units.MiB},
		5: {utils.ByteDim: 10 * units.MiB, utils.KeyDim: 16 * units.MiB},
		6: {utils.ByteDim: 15 * units.MiB, utils.KeyDim: 6 * units.MiB},
	}
	for id, loads := range storeLoads {
		tc.UpdateStorageWrittenStats(
			id,
			uint64(loads[utils.ByteDim]*utils.StoreHeartBeatReportInterval),
			uint64(loads[utils.KeyDim]*utils.StoreHeartBeatReportInterval),
		)
	}
	addRegionInfo(tc, utils.Write, []testRegionInfo{
		{6, []uint64{3, 2, 4}, 3 * units.MiB, 1.8 * units.MiB, 0},
		{7, []uint64{1, 4, 5}, 0.1 * units.MiB, 2 * units.MiB, 0},
	})

	hb.searchRevertRegions[writePeer] = true
	ops, _ := hb.Schedule(tc, false)
	re.Len(ops, 2)
	operatorutil.CheckTransferPeer(re, ops[0], operator.OpHotRegion, 2, 5)
	operatorutil.CheckTransferPeer(re, ops[1], operator.OpHotRegion, 5, 2)
}

func TestHotWriteRegionScheduleSkipsRevertIntoCPUOverloadedStore(t *testing.T) {
	re := require.New(t)
	for _, maxDstCPUUsage := range []float64{0, 1000} {
		cancel, _, tc, oc := prepareSchedulersTest()
		sche, err := CreateScheduler(writeType, oc, storage.NewStorageWithMemoryBackend(), nil, nil)
		re.NoError(err)
		hb := sche.(*hotScheduler)
		hb.types = []resourceType{writePeer}
		hb.conf.setDstToleranceRatio(0.0)
		hb.conf.setSrcToleranceRatio(0.0)
		hb.conf.setRankFormulaVersion("v2")
		hb.conf.setHistorySampleDuration(0)
		hb.conf.MaxDstStoreCPUUsage = maxDstCPUUsage
		tc.SetClusterVersion(versioninfo.MinSupportedVersion(versioninfo.Version4_0))
		for storeID := uint64(1); storeID <= 5; storeID++ {
			tc.AddRegionStore(storeID, 20)
		}
		hb.conf.WritePeerPriorities = []string{utils.BytePriority, utils.KeyPriority}

		tc.UpdateStorageWrittenStats(1, 15*units.MiB*utils.StoreHeartBeatReportInterval, 15*units.MiB*utils.StoreHeartBeatReportInterval)
		tc.UpdateStorageWrittenStats(2, 20*units.MiB*utils.StoreHeartBeatReportInterval, 14*units.MiB*utils.StoreHeartBeatReportInterval)
		tc.UpdateStorageWrittenStats(3, 15*units.MiB*utils.StoreHeartBeatReportInterval, 15*units.MiB*utils.StoreHeartBeatReportInterval)
		tc.UpdateStorageWrittenStats(4, 15*units.MiB*utils.StoreHeartBeatReportInterval, 15*units.MiB*utils.StoreHeartBeatReportInterval)
		tc.UpdateStorageWrittenStats(5, 10*units.MiB*utils.StoreHeartBeatReportInterval, 16*units.MiB*utils.StoreHeartBeatReportInterval)
		// Store 2 is the source of the main operator and the destination of
		// the revert one.
		for _, storeID := range []uint64{1, 3, 4, 5} {
			tc.UpdateStorageCPUUsage(storeID, 500)
		}
		tc.UpdateStorageCPUUsage(2, 1400)
		addRegionInfo(tc, utils.Write, []testRegionInfo{
			{6, []uint64{3, 2, 4}, 3 * units.MiB, 1.8 * units.MiB, 0},
			{7, []uint64{1, 4, 5}, 0.1 * units.MiB, 2 * units.MiB, 0},
		})
		// searchRevertRegions becomes true after the first `Schedule`.
		ops, _ := hb.Schedule(tc, false)
		re.Len(ops, 1)
		re.True(hb.searchRevertRegions[writePeer])
		clearPendingInfluence(hb)

		ops, _ = hb.Schedule(tc, false)
		re.Len(ops, 2)
		if maxDstCPUUsage == 0 {
			operatorutil.CheckTransferPeer(re, ops[0], operator.OpHotRegion, 2, 5)
			operatorutil.CheckTransferPeer(re, ops[1], operator.OpHotRegion, 5, 2)
		} else {
			// Reverting into store 2 is rejected, so the solver pairs store 3
			// with store 5 instead.
			operatorutil.CheckTransferPeer(re, ops[0], operator.OpHotRegion, 3, 5)
			operatorutil.CheckTransferPeer(re, ops[1], operator.OpHotRegion, 5, 3)
		}
		cancel()
	}
}

func TestHotWriteRegionScheduleSkipsCPUOverloadedStoreInPlacementScope(t *testing.T) {
	re := require.New(t)
	for _, maxDstCPUUsage := range []float64{0, 1000} {
		cancel, _, tc, oc := prepareSchedulersTest()
		tc.SetEnablePlacementRules(true)
		sche, err := CreateScheduler(writeType, oc, storage.NewStorageWithMemoryBackend(), nil, nil)
		re.NoError(err)
		hb := sche.(*hotScheduler)
		hb.types = []resourceType{writePeer}
		hb.conf.setRankFormulaVersion("v2")
		hb.conf.setHistorySampleDuration(0)
		hb.conf.WritePeerPriorities = []string{utils.BytePriority, utils.KeyPriority}
		hb.conf.MaxDstStoreCPUUsage = maxDstCPUUsage
		tc.SetClusterVersion(versioninfo.MinSupportedVersion(versioninfo.Version4_0))

		for id := uint64(1); id <= 6; id++ {
			pool := "target"
			if id == 6 {
				pool = "other"
			}
			tc.AddLabelsStore(id, 20, map[string]string{"pool": pool})
			tc.UpdateStorageCPUUsage(id, 500)
		}
		// Store 5 is the only legal destination for the main Region.
		tc.UpdateStorageCPUUsage(5, 1400)
		tc.SetStoreBusy(1, true)
		tc.SetStoreBusy(6, true)
		re.NoError(tc.SetRule(&placement.Rule{
			GroupID: placement.DefaultGroupID,
			ID:      placement.DefaultRuleID,
			Role:    placement.Voter,
			Count:   3,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "pool", Op: placement.In, Values: []string{"target"}},
			},
		}))
		// The destinations are picked with placement-scoped load statistics.
		re.True(getPlacementLoadState(tc, "v2").enabled)

		storeLoads := map[uint64]statistics.Loads{
			1: {utils.ByteDim: 15 * units.MiB},
			2: {utils.ByteDim: 20 * units.MiB, utils.KeyDim: 14 * units.MiB},
			3: {utils.ByteDim: 15 * units.MiB},
			4: {utils.ByteDim: 15 * units.MiB},
			5: {utils.ByteDim: 10 * units.MiB, utils.KeyDim: 16 * units.MiB},
			6: {utils.ByteDim: 15 * units.MiB, utils.KeyDim: 6 * units.MiB},
		}
		for id, loads := range storeLoads {
			tc.UpdateStorageWrittenStats(
				id,
				uint64(loads[utils.ByteDim]*utils.StoreHeartBeatReportInterval),
				uint64(loads[utils.KeyDim]*utils.StoreHeartBeatReportInterval),
			)
		}
		addRegionInfo(tc, utils.Write, []testRegionInfo{
			{6, []uint64{3, 2, 4}, 3 * units.MiB, 1.8 * units.MiB, 0},
			{7, []uint64{1, 4, 5}, 0.1 * units.MiB, 2 * units.MiB, 0},
		})

		ops, _ := hb.Schedule(tc, false)
		if maxDstCPUUsage == 0 {
			re.Len(ops, 1)
			operatorutil.CheckTransferPeer(re, ops[0], operator.OpHotRegion, 2, 5)
		} else {
			re.Empty(ops)
		}
		cancel()
	}
}

func TestHotWriteRegionScheduleWithRevertRegionsDimFirstOnly(t *testing.T) {
	// This is a test that searchRevertRegions finds a solution of rank 2.
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	sche, err := CreateScheduler(writeType, oc, storage.NewStorageWithMemoryBackend(), nil, nil)
	re.NoError(err)
	hb := sche.(*hotScheduler)
	hb.types = []resourceType{writePeer}
	hb.conf.setDstToleranceRatio(0.0)
	hb.conf.setSrcToleranceRatio(0.0)
	hb.conf.setRankFormulaVersion("v1")
	hb.conf.setHistorySampleDuration(0)
	tc.SetClusterVersion(versioninfo.MinSupportedVersion(versioninfo.Version4_0))
	tc.AddRegionStore(1, 20)
	tc.AddRegionStore(2, 20)
	tc.AddRegionStore(3, 20)
	tc.AddRegionStore(4, 20)
	tc.AddRegionStore(5, 20)
	hb.conf.WritePeerPriorities = []string{utils.BytePriority, utils.KeyPriority}

	tc.UpdateStorageWrittenStats(1, 15*units.MiB*utils.StoreHeartBeatReportInterval, 15*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageWrittenStats(2, 20*units.MiB*utils.StoreHeartBeatReportInterval, 14*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageWrittenStats(3, 15*units.MiB*utils.StoreHeartBeatReportInterval, 15*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageWrittenStats(4, 15*units.MiB*utils.StoreHeartBeatReportInterval, 16*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageWrittenStats(5, 10*units.MiB*utils.StoreHeartBeatReportInterval, 18*units.MiB*utils.StoreHeartBeatReportInterval)
	addRegionInfo(tc, utils.Write, []testRegionInfo{
		{6, []uint64{3, 2, 4}, 3 * units.MiB, 3 * units.MiB, 0},
		{7, []uint64{1, 4, 5}, 0.1 * units.MiB, 0.1 * units.MiB, 0},
	})
	// One operator can be generated when RankFormulaVersion == "v1".
	ops, _ := hb.Schedule(tc, false)
	re.Len(ops, 1)
	operatorutil.CheckTransferPeer(re, ops[0], operator.OpHotRegion, 2, 5)
	re.False(hb.searchRevertRegions[writePeer])
	clearPendingInfluence(hb)

	hb.conf.setRankFormulaVersion("v2")
	// searchRevertRegions becomes true after the first `Schedule`.
	ops, _ = hb.Schedule(tc, false)
	re.Len(ops, 1)
	re.True(hb.searchRevertRegions[writePeer])
	clearPendingInfluence(hb)
	// There is still the solution with one operator after that.
	ops, _ = hb.Schedule(tc, false)
	re.Len(ops, 1)
	operatorutil.CheckTransferPeer(re, ops[0], operator.OpHotRegion, 2, 5)
	re.True(hb.searchRevertRegions[writePeer])
	clearPendingInfluence(hb)
	// Two operators can be generated when there is a better solution
	addRegionInfo(tc, utils.Write, []testRegionInfo{
		{8, []uint64{1, 4, 5}, 0.1 * units.MiB, 3 * units.MiB, 0},
	})
	ops, _ = hb.Schedule(tc, false)
	re.Len(ops, 2)
	operatorutil.CheckTransferPeer(re, ops[0], operator.OpHotRegion, 2, 5)
	operatorutil.CheckTransferPeer(re, ops[1], operator.OpHotRegion, 5, 2)
	re.True(hb.searchRevertRegions[writePeer])
	clearPendingInfluence(hb)
}

func TestHotReadRegionScheduleWithRevertRegionsDimSecond(t *testing.T) {
	// This is a test that searchRevertRegions finds a solution of rank -1.
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	sche, err := CreateScheduler(readType, oc, storage.NewStorageWithMemoryBackend(), nil, nil)
	re.NoError(err)
	hb := sche.(*hotScheduler)
	hb.conf.setDstToleranceRatio(0.0)
	hb.conf.setSrcToleranceRatio(0.0)
	hb.conf.setRankFormulaVersion("v1")
	hb.conf.setHistorySampleDuration(0)
	tc.SetClusterVersion(versioninfo.MinSupportedVersion(versioninfo.Version4_0))
	tc.AddRegionStore(1, 20)
	tc.AddRegionStore(2, 20)
	tc.AddRegionStore(3, 20)
	tc.AddRegionStore(4, 20)
	tc.AddRegionStore(5, 20)
	hb.conf.ReadPriorities = []string{utils.BytePriority, utils.KeyPriority}

	tc.UpdateStorageReadStats(1, 15*units.MiB*utils.StoreHeartBeatReportInterval, 15*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageReadStats(2, 16*units.MiB*utils.StoreHeartBeatReportInterval, 20*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageReadStats(3, 15*units.MiB*utils.StoreHeartBeatReportInterval, 15*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageReadStats(4, 15*units.MiB*utils.StoreHeartBeatReportInterval, 15*units.MiB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageReadStats(5, 14*units.MiB*utils.StoreHeartBeatReportInterval, 10*units.MiB*utils.StoreHeartBeatReportInterval)
	addRegionInfo(tc, utils.Read, []testRegionInfo{
		{6, []uint64{2, 1, 5}, 2 * units.MiB, 3 * units.MiB, 0},
		{7, []uint64{5, 4, 2}, 2 * units.MiB, 0.1 * units.MiB, 0},
	})
	// No operators can be generated when RankFormulaVersion == "v1".
	ops, _ := hb.Schedule(tc, false)
	re.Empty(ops)
	re.False(hb.searchRevertRegions[readLeader])

	hb.conf.setRankFormulaVersion("v2")
	// searchRevertRegions becomes true after the first `Schedule`.
	ops, _ = hb.Schedule(tc, false)
	re.Empty(ops)
	re.True(hb.searchRevertRegions[readLeader])
	// Two operators can be generated when RankFormulaVersion == "v2".
	ops, _ = hb.Schedule(tc, false)
	/* The revert region is currently disabled for the rank 1 case.
	re.Len(ops, 2)
	operatorutil.CheckTransferLeader(re, ops[0], operator.OpHotRegion, 2, 5)
	operatorutil.CheckTransferLeader(re, ops[1], operator.OpHotRegion, 5, 2)
	*/
	re.Empty(ops)
	re.True(hb.searchRevertRegions[readLeader])
	clearPendingInfluence(hb)
	// When there is a better solution, there will only be one operator.
	addRegionInfo(tc, utils.Read, []testRegionInfo{
		{8, []uint64{2, 1, 5}, 0.5 * units.MiB, 3 * units.MiB, 0},
	})
	ops, _ = hb.Schedule(tc, false)
	re.Len(ops, 1)
	operatorutil.CheckTransferLeader(re, ops[0], operator.OpHotRegion, 2, 5)
	re.False(hb.searchRevertRegions[readLeader])
	clearPendingInfluence(hb)
}

func TestSkipUniformStore(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	hb, err := CreateScheduler(readType, oc, storage.NewStorageWithMemoryBackend(), nil, nil)
	re.NoError(err)
	hb.(*hotScheduler).conf.setSrcToleranceRatio(1)
	hb.(*hotScheduler).conf.setDstToleranceRatio(1)
	hb.(*hotScheduler).conf.setRankFormulaVersion("v2")
	hb.(*hotScheduler).conf.ReadPriorities = []string{utils.BytePriority, utils.KeyPriority}
	hb.(*hotScheduler).conf.setHistorySampleDuration(0)
	tc.AddRegionStore(1, 20)
	tc.AddRegionStore(2, 20)
	tc.AddRegionStore(3, 20)
	tc.AddRegionStore(4, 20)
	tc.AddRegionStore(5, 20)

	// Case1: two dim are both enough uniform
	tc.UpdateStorageReadStats(1, 10.05*units.MB*utils.StoreHeartBeatReportInterval, 10.05*units.MB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageReadStats(2, 9.15*units.MB*utils.StoreHeartBeatReportInterval, 9.15*units.MB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageReadStats(3, 10.0*units.MB*utils.StoreHeartBeatReportInterval, 10.0*units.MB*utils.StoreHeartBeatReportInterval)
	addRegionInfo(tc, utils.Read, []testRegionInfo{
		{1, []uint64{1, 2, 3}, 0.3 * units.MB, 0.3 * units.MB, 0},
	})
	// when there is no uniform store filter, still schedule although the cluster is enough uniform
	stddevThreshold = 0.0
	ops, _ := hb.Schedule(tc, false)
	re.Len(ops, 1)
	operatorutil.CheckTransferLeader(re, ops[0], operator.OpHotRegion, 1, 2)
	clearPendingInfluence(hb.(*hotScheduler))
	// when there is uniform store filter, not schedule
	stddevThreshold = 0.1
	ops, _ = hb.Schedule(tc, false)
	re.Empty(ops)
	clearPendingInfluence(hb.(*hotScheduler))

	// Case2: the first dim is enough uniform, we should schedule the second dim
	tc.UpdateStorageReadStats(1, 10.15*units.MB*utils.StoreHeartBeatReportInterval, 10.05*units.MB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageReadStats(2, 9.25*units.MB*utils.StoreHeartBeatReportInterval, 9.85*units.MB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageReadStats(3, 9.85*units.MB*utils.StoreHeartBeatReportInterval, 16.0*units.MB*utils.StoreHeartBeatReportInterval)
	addRegionInfo(tc, utils.Read, []testRegionInfo{
		{1, []uint64{1, 2, 3}, 0.3 * units.MB, 0.3 * units.MB, 0},
		{2, []uint64{3, 2, 1}, 0.3 * units.MB, 2 * units.MB, 0},
	})
	// when there is no uniform store filter, still schedule although the first dim is enough uniform
	stddevThreshold = 0.0
	ops, _ = hb.Schedule(tc, false)
	re.Len(ops, 1)
	operatorutil.CheckTransferLeader(re, ops[0], operator.OpHotRegion, 1, 2)
	clearPendingInfluence(hb.(*hotScheduler))
	// when there is uniform store filter, schedule the second dim, which is no uniform
	stddevThreshold = 0.1
	ops, _ = hb.Schedule(tc, false)
	re.Len(ops, 1)
	operatorutil.CheckTransferLeader(re, ops[0], operator.OpHotRegion, 3, 2)
	clearPendingInfluence(hb.(*hotScheduler))

	// Case3: the second dim is enough uniform, we should schedule the first dim, although its rank is higher than the second dim
	tc.UpdateStorageReadStats(1, 10.05*units.MB*utils.StoreHeartBeatReportInterval, 10.05*units.MB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageReadStats(2, 9.85*units.MB*utils.StoreHeartBeatReportInterval, 9.45*units.MB*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageReadStats(3, 16*units.MB*utils.StoreHeartBeatReportInterval, 9.85*units.MB*utils.StoreHeartBeatReportInterval)
	addRegionInfo(tc, utils.Read, []testRegionInfo{
		{1, []uint64{1, 2, 3}, 0.3 * units.MB, 0.3 * units.MB, 0},
		{2, []uint64{3, 2, 1}, 2 * units.MB, 0.3 * units.MB, 0},
	})
	// when there is no uniform store filter, schedule the first dim, which is no uniform
	stddevThreshold = 0.0
	ops, _ = hb.Schedule(tc, false)
	re.Len(ops, 1)
	operatorutil.CheckTransferLeader(re, ops[0], operator.OpHotRegion, 3, 2)
	clearPendingInfluence(hb.(*hotScheduler))
	// when there is uniform store filter, schedule the first dim, which is no uniform
	stddevThreshold = 0.1
	ops, _ = hb.Schedule(tc, false)
	re.Len(ops, 1)
	operatorutil.CheckTransferLeader(re, ops[0], operator.OpHotRegion, 3, 2)
	clearPendingInfluence(hb.(*hotScheduler))
}

func TestHotReadRegionScheduleWithSmallHotRegion(t *testing.T) {
	// This is a test that we can schedule small hot region,
	// which is smaller than 20% of diff or 2% of low node. (#6645)
	// 20% is from `firstPriorityPerceivedRatio`, 2% is from `firstPriorityMinHotRatio`.
	// The byte of high node is 2000MB/s, the low node is 200MB/s.
	// The query of high node is 2000qps, the low node is 200qps.
	// There are all small hot regions in the cluster, which are smaller than 20% of diff or 2% of low node.
	re := require.New(t)
	emptyFunc := func(*mockcluster.Cluster, *hotScheduler) {}
	highLoad, lowLoad := uint64(2000), uint64(200)
	bigHotRegionByte := uint64(float64(lowLoad) * firstPriorityMinHotRatio * 10 * units.MiB * utils.StoreHeartBeatReportInterval)
	bigHotRegionQuery := uint64(float64(lowLoad) * firstPriorityMinHotRatio * 10 * utils.StoreHeartBeatReportInterval)

	// Case1: Before #6827, we only use minHotRatio, so cannot schedule small hot region in this case.
	// Because 10000 is larger than the length of hotRegions, so `filterHotPeers` will skip the topn calculation.
	topnPosition = 10000
	ops := checkHotReadRegionScheduleWithSmallHotRegion(re, highLoad, lowLoad, emptyFunc)
	re.Empty(ops)

	// Case2: After #6827, we use top10 as the threshold of minHotPeer.
	ops = checkHotReadRegionScheduleWithSmallHotRegion(re, highLoad, lowLoad, emptyFunc)
	re.Len(ops, 1)
	ops = checkHotReadRegionScheduleWithSmallHotRegion(re, lowLoad, highLoad, emptyFunc)
	re.Empty(ops)

	// Case3: If there is larger hot region, we will schedule it.
	hotRegionID := uint64(100)
	ops = checkHotReadRegionScheduleWithSmallHotRegion(re, highLoad, lowLoad, func(tc *mockcluster.Cluster, _ *hotScheduler) {
		tc.AddRegionWithReadInfo(hotRegionID, 1, bigHotRegionByte, 0, bigHotRegionQuery, utils.StoreHeartBeatReportInterval, []uint64{2, 3})
	})
	re.Len(ops, 1)
	re.Equal(hotRegionID, ops[0].RegionID())

	// Case4: If there is larger hot region, but it need to cool down, we will schedule small hot region.
	ops = checkHotReadRegionScheduleWithSmallHotRegion(re, highLoad, lowLoad, func(tc *mockcluster.Cluster, _ *hotScheduler) {
		// just transfer leader
		tc.AddRegionWithReadInfo(hotRegionID, 2, bigHotRegionByte, 0, bigHotRegionQuery, utils.StoreHeartBeatReportInterval, []uint64{1, 3})
		tc.AddRegionWithReadInfo(hotRegionID, 1, bigHotRegionByte, 0, bigHotRegionQuery, utils.StoreHeartBeatReportInterval, []uint64{2, 3})
	})
	re.Len(ops, 1)
	re.NotEqual(hotRegionID, ops[0].RegionID())

	// Case5: If there is larger hot region, but it is pending, we will schedule small hot region.
	ops = checkHotReadRegionScheduleWithSmallHotRegion(re, highLoad, lowLoad, func(tc *mockcluster.Cluster, hb *hotScheduler) {
		tc.AddRegionWithReadInfo(hotRegionID, 1, bigHotRegionByte, 0, bigHotRegionQuery, utils.StoreHeartBeatReportInterval, []uint64{2, 3})
		hb.regionPendings[hotRegionID] = &pendingInfluence{}
	})
	re.Len(ops, 1)
	re.NotEqual(hotRegionID, ops[0].RegionID())

	// Case6: If there are more than topnPosition hot regions, but them need to cool down,
	// we will schedule large hot region rather than small hot region, so there is no operator.
	topnPosition = 2
	ops = checkHotReadRegionScheduleWithSmallHotRegion(re, highLoad, lowLoad, func(tc *mockcluster.Cluster, _ *hotScheduler) {
		// just transfer leader
		tc.AddRegionWithReadInfo(hotRegionID, 2, bigHotRegionByte, 0, bigHotRegionQuery, utils.StoreHeartBeatReportInterval, []uint64{1, 3})
		tc.AddRegionWithReadInfo(hotRegionID, 1, bigHotRegionByte, 0, bigHotRegionQuery, utils.StoreHeartBeatReportInterval, []uint64{2, 3})
		// just transfer leader
		tc.AddRegionWithReadInfo(hotRegionID+1, 2, bigHotRegionByte, 0, bigHotRegionQuery, utils.StoreHeartBeatReportInterval, []uint64{1, 3})
		tc.AddRegionWithReadInfo(hotRegionID+1, 1, bigHotRegionByte, 0, bigHotRegionQuery, utils.StoreHeartBeatReportInterval, []uint64{2, 3})
	})
	re.Empty(ops)

	// Case7: If there are more than topnPosition hot regions, but them are pending,
	// we will schedule large hot region rather than small hot region, so there is no operator.
	topnPosition = 2
	ops = checkHotReadRegionScheduleWithSmallHotRegion(re, highLoad, lowLoad, func(tc *mockcluster.Cluster, hb *hotScheduler) {
		tc.AddRegionWithReadInfo(hotRegionID, 1, bigHotRegionByte, 0, bigHotRegionQuery, utils.StoreHeartBeatReportInterval, []uint64{2, 3})
		hb.regionPendings[hotRegionID] = &pendingInfluence{}
		tc.AddRegionWithReadInfo(hotRegionID+1, 1, bigHotRegionByte, 0, bigHotRegionQuery, utils.StoreHeartBeatReportInterval, []uint64{2, 3})
		hb.regionPendings[hotRegionID+1] = &pendingInfluence{}
	})
	re.Empty(ops)
}

func checkHotReadRegionScheduleWithSmallHotRegion(re *require.Assertions, highLoad, lowLoad uint64,
	addOtherRegions func(*mockcluster.Cluster, *hotScheduler)) []*operator.Operator {
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	sche, err := CreateScheduler(readType, oc, storage.NewStorageWithMemoryBackend(), nil, nil)
	re.NoError(err)
	hb := sche.(*hotScheduler)
	hb.conf.setSrcToleranceRatio(1)
	hb.conf.setDstToleranceRatio(1)
	hb.conf.setRankFormulaVersion("v2")
	hb.conf.ReadPriorities = []string{utils.QueryPriority, utils.BytePriority}
	tc.AddRegionStore(1, 40)
	tc.AddRegionStore(2, 10)
	tc.AddRegionStore(3, 10)

	tc.UpdateStorageReadQuery(1, highLoad*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageReadQuery(2, lowLoad*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageReadQuery(3, (highLoad+lowLoad)/2*utils.StoreHeartBeatReportInterval)
	tc.UpdateStorageReadStats(1, highLoad*units.MiB*utils.StoreHeartBeatReportInterval, 0)
	tc.UpdateStorageReadStats(2, lowLoad*units.MiB*utils.StoreHeartBeatReportInterval, 0)
	tc.UpdateStorageReadStats(3, (highLoad+lowLoad)/2*units.MiB*utils.StoreHeartBeatReportInterval, 0)

	smallHotPeerQuery := float64(lowLoad) * firstPriorityMinHotRatio * 0.9             // it's a small hot region than the firstPriorityMinHotRatio
	smallHotPeerByte := float64(lowLoad) * secondPriorityMinHotRatio * 0.9 * units.MiB // it's a small hot region than the secondPriorityMinHotRatio
	regions := make([]testRegionInfo, 0)
	for i := 10; i < 50; i++ {
		regions = append(regions, testRegionInfo{uint64(i), []uint64{1, 2, 3}, smallHotPeerByte, 0, smallHotPeerQuery})
		if i < 20 {
			regions = append(regions, testRegionInfo{uint64(i), []uint64{2, 1, 3}, smallHotPeerByte, 0, smallHotPeerQuery})
			regions = append(regions, testRegionInfo{uint64(i), []uint64{3, 1, 2}, smallHotPeerByte, 0, smallHotPeerQuery})
		}
	}
	addRegionInfo(tc, utils.Read, regions)
	addOtherRegions(tc, hb)
	ops, _ := hb.Schedule(tc, false)
	return ops
}
