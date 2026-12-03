// Copyright 2024 TiKV Project Authors.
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
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/versioninfo"
)

func TestScatterRangeBalance(t *testing.T) {
	re := require.New(t)
	checkScatterRangeBalance(re, false /* disable placement rules */)
	checkScatterRangeBalance(re, true /* enable placement rules */)
}

func TestScatterRangeRegionSelectionStaysInRange(t *testing.T) {
	for _, pending := range []bool{false, true} {
		t.Run(fmt.Sprintf("pending=%t", pending), func(t *testing.T) {
			re := require.New(t)
			cancel, _, tc, oc := prepareSchedulersTest(false)
			defer cancel()
			tc.SetEnablePlacementRules(true)
			tc.SetMaxReplicasWithLabel(true, 1)
			tc.SetLeaderScheduleLimit(0)
			re.NoError(tc.SetRule(&placement.Rule{
				GroupID: placement.DefaultGroupID,
				ID:      "learner",
				Role:    placement.Learner,
				Count:   1,
			}))
			for id := uint64(1); id <= 5; id++ {
				tc.AddRegionStore(id, 0)
			}
			region := tc.AddRegionWithLearner(1, 1, nil, []uint64{2})
			tc.PutRegion(region.Clone(core.WithStartKey([]byte("a")), core.WithEndKey([]byte("b")),
				core.SetApproximateSize(100), core.SetApproximateKeys(2000)))
			// Small in-range Regions lower the tolerance; the large Region cannot move.
			for id := uint64(2); id <= 21; id++ {
				region = tc.AddRegionWithLearner(id, 3, nil, []uint64{4})
				tc.PutRegion(region.Clone(
					core.WithStartKey(fmt.Appendf(nil, "b%02d", id)),
					core.WithEndKey(fmt.Appendf(nil, "b%02d", id+1)),
					core.SetApproximateSize(1), core.SetApproximateKeys(2000)))
			}
			outside := tc.AddRegionWithLearner(100, 4, nil, []uint64{1})
			outside = outside.Clone(core.WithStartKey([]byte("x")), core.WithEndKey([]byte("y")),
				core.SetApproximateSize(1), core.SetApproximateKeys(2000))
			if pending {
				outside = outside.Clone(core.WithPendingPeers([]*metapb.Peer{outside.GetStorePeer(1)}))
			}
			tc.PutRegion(outside)
			for id := uint64(1); id <= 5; id++ {
				tc.UpdateStoreStatus(id)
			}
			scheduler, err := CreateScheduler(types.ScatterRangeScheduler, oc, storage.NewStorageWithMemoryBackend(),
				ConfigSliceDecoder(types.ScatterRangeScheduler, []string{"a", "c", "bounded"}))
			re.NoError(err)
			ops, _ := scheduler.Schedule(tc, false)
			re.Len(ops, 1)
			re.Less(ops[0].RegionID(), outside.GetID(), "scatter-range selected an out-of-range Region")
		})
	}
}

func checkScatterRangeBalance(re *require.Assertions, enablePlacementRules bool) {
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	tc.SetClusterVersion(versioninfo.MinSupportedVersion(versioninfo.Version4_0))
	tc.SetEnablePlacementRules(enablePlacementRules)
	tc.SetMaxReplicasWithLabel(enablePlacementRules, 3)
	// range cluster use a special tolerant ratio, cluster opt take no impact
	tc.SetTolerantSizeRatio(10000)
	// Add stores 1,2,3,4,5.
	tc.AddRegionStore(1, 0)
	tc.AddRegionStore(2, 0)
	tc.AddRegionStore(3, 0)
	tc.AddRegionStore(4, 0)
	tc.AddRegionStore(5, 0)
	var (
		id      uint64
		regions []*metapb.Region
	)
	for i := range 50 {
		peers := []*metapb.Peer{
			{Id: id + 1, StoreId: 1},
			{Id: id + 2, StoreId: 2},
			{Id: id + 3, StoreId: 3},
		}
		regions = append(regions, &metapb.Region{
			Id:       id + 4,
			Peers:    peers,
			StartKey: fmt.Appendf(nil, "s_%02d", i),
			EndKey:   fmt.Appendf(nil, "s_%02d", i+1),
		})
		id += 4
	}
	// empty region case
	regions[49].EndKey = []byte("")
	for _, meta := range regions {
		leader := rand.IntN(4) % 3
		regionInfo := core.NewRegionInfo(
			meta,
			meta.Peers[leader],
			core.SetApproximateKeys(1),
			core.SetApproximateSize(1),
		)
		origin, overlaps, rangeChanged := tc.SetRegion(regionInfo)
		tc.UpdateSubTree(regionInfo, origin, overlaps, rangeChanged)
	}
	for range 100 {
		_, err := tc.AllocPeer(1)
		re.NoError(err)
	}
	for i := 1; i <= 5; i++ {
		tc.UpdateStoreStatus(uint64(i))
	}

	hb, err := CreateScheduler(types.ScatterRangeScheduler, oc, storage.NewStorageWithMemoryBackend(), ConfigSliceDecoder(types.ScatterRangeScheduler, []string{"s_00", "s_50", "t"}))
	re.NoError(err)

	scheduleAndApplyOperator(tc, hb, 100)
	for i := 1; i <= 5; i++ {
		leaderCount := tc.GetStoreLeaderCount(uint64(i))
		re.LessOrEqual(leaderCount, 12)
		regionCount = tc.GetStoreRegionCount(uint64(i))
		re.LessOrEqual(regionCount, 32)
	}
}
