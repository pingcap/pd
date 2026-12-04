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

package preparecheck

import (
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

// CollectTimeout is the timeout for collecting regions.
const CollectTimeout = 5 * time.Minute

// Checker is used to check if the coordinator has finished cluster information preparation.
type Checker struct {
	syncutil.RWMutex
	// executionMu fences operator side effects against cache reset. It is
	// separate from the metadata lock held while producing automatic decisions.
	executionMu        syncutil.RWMutex
	start              time.Time
	totalRegionCountFn func() (int, error)
	state              atomic.Pointer[preparationState]
	storesPrepared     bool
	requireFullRange   bool
}

type preparationState struct {
	prepared bool
	since    time.Time
	elapsed  time.Duration
}

func (checker *Checker) readPrepared() bool {
	state := checker.state.Load()
	return state != nil && state.prepared
}

// updatePreparedState updates readiness and its execution clock together under the write lock.
func (checker *Checker) updatePreparedState(prepared bool) {
	previous := checker.state.Load()
	if previous == nil && !prepared || previous != nil && previous.prepared == prepared {
		return
	}
	now := time.Now()
	state := &preparationState{prepared: prepared, since: now}
	if previous != nil {
		state.elapsed = previous.elapsed
		if previous.prepared {
			state.elapsed += now.Sub(previous.since)
		}
	}
	checker.state.Store(state)
}

// ActiveTime returns elapsed scheduling time, excluding preparation intervals.
// It does not take the readiness lock and can be read from guarded callbacks.
func (checker *Checker) ActiveTime() time.Duration {
	for {
		state := checker.state.Load()
		if state == nil {
			return 0
		}
		if !state.prepared {
			return state.elapsed
		}
		now := time.Now()
		if checker.state.Load() == state {
			return state.elapsed + now.Sub(state.since)
		}
	}
}

// NewChecker creates a new Checker.
func NewChecker(totalRegionCountFn func() (int, error)) *Checker {
	return &Checker{
		start:              time.Now(),
		totalRegionCountFn: totalRegionCountFn,
	}
}

// Check is used to check if the coordinator has finished cluster information preparation.
func (checker *Checker) Check(c *core.BasicCluster) bool {
	checker.Lock()
	defer checker.Unlock()
	if checker.readPrepared() {
		return true
	}
	if time.Since(checker.start) > CollectTimeout {
		checker.updatePreparedState(true)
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
	if !areStoreRegionsCollected(c, 1, true) {
		return false
	}
	// Establish full key coverage before checking its leaders and store counts.
	if checker.requireFullRange && (notLoadedFromRegionsCnt == 0 || c.HasRangeHoles()) {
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
	checker.updatePreparedState(true)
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
func (checker *Checker) AreStoresPrepared() bool {
	if checker == nil {
		return false
	}
	checker.RLock()
	defer checker.RUnlock()
	return checker.readPrepared() || checker.storesPrepared
}

// IsPrepared returns whether the coordinator is prepared.
func (checker *Checker) IsPrepared() bool {
	if checker == nil {
		return false
	}
	checker.RLock()
	defer checker.RUnlock()
	return checker.readPrepared()
}

// RunIfPrepared runs fn while the checker remains prepared, skipping work if a
// preparation check or reset holds the write lock.
// fn runs under the read lock and must not re-enter locking methods on this checker.
func (checker *Checker) RunIfPrepared(fn func()) bool {
	if checker == nil || !checker.TryRLock() {
		return false
	}
	defer checker.RUnlock()
	if !checker.readPrepared() {
		return false
	}
	fn()
	return true
}

// RunWithPreparedState runs fn with a readiness snapshot while excluding cache reset.
// It skips work if a reset holds or is waiting for the execution write lock.
// fn must not acquire the checker's metadata lock.
func (checker *Checker) RunWithPreparedState(fn func(prepared bool)) bool {
	if checker == nil || !checker.executionMu.TryRLock() {
		return false
	}
	defer checker.executionMu.RUnlock()
	fn(checker.readPrepared())
	return true
}

// SetPrepared is for test purpose
func (checker *Checker) SetPrepared() {
	checker.Lock()
	defer checker.Unlock()
	checker.updatePreparedState(true)
}

// ResetPrepared resets the checker so scheduling pauses until cluster
// information is collected again after the region cache is reset.
func (checker *Checker) ResetPrepared() {
	checker.ResetPreparedAndRun(nil)
}

// ResetPreparedAndRun resets the checker and runs fn while scheduling is
// fenced. It is used to keep the prepared state and the region cache reset
// atomic with respect to prepare checks and scheduling.
// fn runs under the write lock and must not re-enter locking methods on this checker.
func (checker *Checker) ResetPreparedAndRun(fn func()) {
	checker.Lock()
	defer checker.Unlock()
	checker.executionMu.Lock()
	defer checker.executionMu.Unlock()
	checker.updatePreparedState(false)
	checker.storesPrepared = false
	checker.requireFullRange = true
	checker.start = time.Now()
	if fn != nil {
		fn()
	}
}
