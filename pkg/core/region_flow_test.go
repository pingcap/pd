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

package core

import (
	"cmp"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/pdpb"
)

func TestTopRegionsByFlow(t *testing.T) {
	re := require.New(t)
	regions := NewRegionsInfo()
	// Compare counter values rather than IDs: ties have no API ordering contract.
	check := func() {
		for kind := range regionFlowKindCount {
			all := regions.GetRegions()
			slices.SortFunc(all, func(a, b *RegionInfo) int {
				return cmp.Compare(b.flowValues()[kind], a.flowValues()[kind])
			})
			for _, limit := range []int{-1, 0, 1, 3, 10, len(all) + 1} {
				got := regions.GetTopRegionsByFlow(kind, limit)
				re.Len(got, min(max(limit, 0), len(all)))
				seen := make(map[uint64]struct{}, len(got))
				for i, region := range got {
					re.NotNil(region)
					re.Same(regions.GetRegion(region.GetID()), region)
					re.Equal(all[i].flowValues()[kind], region.flowValues()[kind])
					_, duplicate := seen[region.GetID()]
					re.False(duplicate)
					seen[region.GetID()] = struct{}{}
				}
			}
		}
	}
	check()
	for id := uint64(1); id <= 8; id++ {
		region := NewTestRegionInfo(id, 1, fmt.Appendf(nil, "%02d", id), fmt.Appendf(nil, "%02d", id+1))
		regions.SetRegion(region)
	}
	check() // All-zero Regions must still fill the requested limit.
	for id := uint64(1); id <= 4; id++ {
		region := regions.GetRegion(id).Clone(
			SetReadBytes(id*100), SetWrittenBytes((5-id)*200),
			SetQueryStats(&pdpb.QueryStats{Get: id * 3, Prewrite: (5 - id) * 7}),
		)
		regions.SetRegion(region)
	}
	check() // Includes both nonzero and zero counters.
	original := regions.GetRegion(1)
	regions.SetRegion(original.Clone(SetCPUUsage(123)))
	check() // Unchanged ranking keys must return the current metadata.
	regions.SetRegion(regions.GetRegion(2).Clone(
		SetReadBytes(math.MaxUint64), SetWrittenBytes(math.MaxUint64),
		SetQueryStats(&pdpb.QueryStats{Get: math.MaxUint64, Prewrite: math.MaxUint64}),
	))
	check()
	regions.SetRegion(regions.GetRegion(2).Clone(SetReadBytes(0), SetWrittenBytes(0), SetQueryStats(nil)))
	check() // A former maximum cools to zero and must be replaced in every ranking.
	regions.RemoveRegion(original)
	check() // Removal uses the current counters even with an older RegionInfo.
	// Expanding an existing Region removes its neighbors, as in merge handling.
	merged := regions.GetRegion(3).Clone(WithEndKey([]byte("06")))
	regions.SetRegion(merged)
	check()
	// Replace the merged Region with two different IDs, as in split handling.
	regions.SetRegion(merged.Clone(WithNewRegionID(30), WithEndKey([]byte("04"))))
	regions.SetRegion(merged.Clone(WithNewRegionID(31), WithStartKey([]byte("04"))))
	check()
	rng := rand.New(rand.NewPCG(1, 2))
	for range 100 {
		all := regions.GetRegions()
		region := all[rng.IntN(len(all))]
		regions.SetRegion(region.Clone(
			SetReadBytes(rng.Uint64N(10)), SetWrittenBytes(rng.Uint64N(10)),
			SetQueryStats(&pdpb.QueryStats{Get: rng.Uint64N(10), Prewrite: rng.Uint64N(10)}),
		))
		check()
	}
	regions.ResetRegionCache()
	check()
	regions.SetRegion(original)
	check()
}

func TestTopRegionsByFlowConcurrent(t *testing.T) {
	regions := NewRegionsInfo()
	for id := uint64(1); id <= 32; id++ {
		regions.SetRegion(NewTestRegionInfo(id, 1, fmt.Appendf(nil, "%02d", id), fmt.Appendf(nil, "%02d", id+1)))
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 200 {
			id := uint64(i%32 + 1)
			region := regions.GetRegion(id)
			regions.SetRegion(region.Clone(SetReadBytes(uint64(i)), SetWrittenBytes(uint64(200-i))))
		}
	})
	for kind := range regionFlowKindCount {
		wg.Go(func() {
			for range 200 {
				got := regions.GetTopRegionsByFlow(kind, 16)
				for i, region := range got {
					if region == nil || (i > 0 && got[i-1].flowValues()[kind] < region.flowValues()[kind]) {
						t.Error("concurrent update returned an invalid ranking")
						return
					}
				}
			}
		})
	}
	wg.Wait()
}
