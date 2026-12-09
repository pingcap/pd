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
	"github.com/tikv/pd/pkg/schedule/operator"
)

// PrepareChecker tracks whether the Region cache is ready for scheduling.
// Its owner retains it across coordinator replacements.
type PrepareChecker struct {
	operator.Preparation
	start              time.Time
	totalRegionCountFn func() (int, error)
	storesPrepared     bool
}

// NewPrepareChecker creates preparation state for a Region cache.
func NewPrepareChecker(totalRegionCountFn func() (int, error)) *PrepareChecker {
	return &PrepareChecker{
		start:              time.Now(),
		totalRegionCountFn: totalRegionCountFn,
	}
}

// check reports whether cluster information has been collected.
func (checker *PrepareChecker) check(c *core.BasicCluster) bool {
	return checker.Check(func(afterReset bool) bool { return checker.checkCollected(c, afterReset) })
}

// checkCollected runs under the preparation lock.
func (checker *PrepareChecker) checkCollected(c *core.BasicCluster, afterReset bool) bool {
	if time.Since(checker.start) > CollectTimeout {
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
	if !areStoreRegionsCollected(c, 1, afterReset) {
		return false
	}
	// Establish full key coverage before checking its leaders and store counts.
	if afterReset && (notLoadedFromRegionsCnt == 0 || c.HasRangeHoles()) {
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
func (checker *PrepareChecker) AreStoresPrepared() bool {
	if checker == nil {
		return false
	}
	checker.RLock()
	defer checker.RUnlock()
	return checker.Preparation.IsPrepared() || checker.storesPrepared
}

// IsPrepared reports whether the coordinator is prepared.
func (checker *PrepareChecker) IsPrepared() bool {
	return checker != nil && checker.Preparation.IsPrepared()
}

// RunIfPrepared runs fn while readiness remains valid.
func (checker *PrepareChecker) RunIfPrepared(fn func()) bool {
	return checker != nil && checker.Preparation.RunIfPrepared(fn)
}

// Restart starts a new collection period while retaining the cache's reset policy.
// The previous coordinator must be stopped first.
func (checker *PrepareChecker) Restart() {
	checker.RestartAndRun(func() {
		checker.storesPrepared = false
		checker.start = time.Now()
	})
}

// ResetPrepared pauses scheduling until cluster information is collected again.
func (checker *PrepareChecker) ResetPrepared() {
	checker.ResetPreparedAndRun(nil)
}

// ResetPreparedAndRun resets collection state and runs fn while scheduling is fenced.
func (checker *PrepareChecker) ResetPreparedAndRun(fn func()) {
	checker.ResetAndRun(func() {
		checker.storesPrepared = false
		checker.start = time.Now()
		if fn != nil {
			fn()
		}
	})
}
