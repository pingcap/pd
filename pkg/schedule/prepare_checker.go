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

package schedule

import (
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
)

type prepareChecker struct {
	*core.RegionCacheState
	generation         *core.RegionCacheGeneration
	totalRegionCountFn func() (int, error)
	storesPrepared     bool
}

func newPrepareChecker(c *core.BasicCluster, totalRegionCountFn func() (int, error)) *prepareChecker {
	state := &c.RegionCacheState
	state.ResetAndRun(false, nil)
	return &prepareChecker{
		RegionCacheState:   state,
		generation:         state.Generation(),
		totalRegionCountFn: totalRegionCountFn,
	}
}

// check reports whether cluster information has been collected.
func (checker *prepareChecker) check(c *core.BasicCluster) bool {
	return checker.Check(func(generation *core.RegionCacheGeneration) bool {
		if checker.generation != generation {
			checker.generation = generation
			checker.storesPrepared = false
		}
		return checker.checkCollected(c, generation)
	})
}

// checkCollected runs under the preparation lock.
func (checker *prepareChecker) checkCollected(c *core.BasicCluster, generation *core.RegionCacheGeneration) bool {
	if time.Since(generation.StartedAt) > CollectTimeout {
		return true
	}
	notLoadedFromRegionsCnt := c.GetNotFromStorageRegionsCnt()
	totalRegionCount, err := checker.totalRegionCountFn()
	if err != nil {
		return false
	}
	// Store preparation retains its Preparing/Serving filter and 90% latch.
	if !checker.storesPrepared && float64(totalRegionCount)*core.CollectFactor <= float64(notLoadedFromRegionsCnt) {
		checker.storesPrepared = areStoreRegionsCollected(c, core.CollectFactor, false)
	}
	// Wait for all regions so incomplete leader counts do not trigger premature balancing.
	if notLoadedFromRegionsCnt < totalRegionCount {
		return false
	}
	if !areStoreRegionsCollected(c, 1, generation.AfterReset) {
		return false
	}
	// Establish full key coverage before checking its leaders and store counts.
	if generation.AfterReset && (notLoadedFromRegionsCnt == 0 || c.HasRangeHoles()) {
		return false
	}
	// Synced metadata can be complete while some leaders are still unknown.
	if !c.IsRegionLeaderPrepared() {
		return false
	}
	// Wait for the background refresher to publish the collected Region and
	// leader counts. Size and flow updates can continue during preparation.
	for _, store := range c.GetStores() {
		if store.IsRemoved() {
			continue
		}
		leaders, regions, _, _, _, _, _ := c.GetStoreStats(store.GetID())
		if store.GetLeaderCount() != leaders || store.GetRegionCount() != regions {
			return false
		}
	}
	log.Info("not loaded from storage region number is satisfied, finish prepare checker", zap.Int("not-from-storage-region", notLoadedFromRegionsCnt), zap.Int("total-region", totalRegionCount))
	return true
}

func areStoreRegionsCollected(c *core.BasicCluster, factor float64, includeRemoving bool) bool {
	for _, store := range c.GetStores() {
		if store.IsRemoved() || (!includeRemoving && !store.IsUp()) {
			continue
		}
		storeID := store.GetID()
		collected := c.GetNotFromStorageRegionsCntByStore(storeID)
		// Unavailable stores can retain obsolete counts while their peers are
		// removed. Full scheduling readiness uses their current membership;
		// the original store-preparation threshold still uses reported counts.
		useReportedCount := !store.IsRemoving() && (!includeRemoving || !store.IsDisconnected())
		if float64(collected) < float64(c.GetStoreRegionCount(storeID))*factor ||
			(useReportedCount && float64(collected) < float64(store.GetStoreStats().GetRegionCount())*factor) {
			return false
		}
	}
	return true
}

// AreStoresPrepared reports whether the original collection thresholds have been met.
func (checker *prepareChecker) AreStoresPrepared() bool {
	if checker == nil {
		return false
	}
	checker.RLock()
	defer checker.RUnlock()
	return checker.RegionCacheState.IsPrepared() || checker.generation == checker.Generation() && checker.storesPrepared
}

// IsPrepared reports whether the coordinator is prepared.
func (checker *prepareChecker) IsPrepared() bool {
	return checker != nil && checker.RegionCacheState.IsPrepared()
}
