// Copyright 2016 TiKV Project Authors.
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

package tso

import (
	"context"
	"fmt"
	"runtime/trace"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/syncutil"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/server/config"
)

const (
	// updateTimestampGuard is the min timestamp interval.
	updateTimestampGuard = time.Millisecond
	// maxLogical is the max upper limit for logical time.
	// When a TSO's logical time reaches this limit,
	// the physical time will be forced to increase.
	maxLogical = int64(1 << 18)
	// jetLagWarningThreshold is the warning threshold of jetLag in `timestampOracle.UpdateTimestamp`.
	// In case of small `updatePhysicalInterval`, the `3 * updatePhysicalInterval` would also is small,
	// and trigger unnecessary warnings about clock offset.
	// It's an empirical value.
	jetLagWarningThreshold = 150 * time.Millisecond
)

// tsoObject is used to store the current TSO in memory with a RWMutex lock.
type tsoObject struct {
	syncutil.RWMutex
	physical time.Time
	logical  int64
}

// tsoSlot is an immutable-physical slot with an atomically incremented logical counter.
// Wait-free TSO allocation reads currentSlot and uses atomic.AddInt64(&slot.logical, count),
// avoiding mutex contention on the hot path while preserving strict linearizability.
// Padding isolates the write-heavy logical counter onto its own cache line so read-only
// physicalMs stays shared in L1 caches across cores.
type tsoSlot struct {
	physical   time.Time
	physicalMs int64
	_          [64]byte
	logical    int64 // accessed via sync/atomic
}

// timestampOracle is used to maintain the logic of TSO.
type timestampOracle struct {
	keyspaceGroupID uint32
	member          member.Election
	storage         endpoint.TSOStorage
	// TODO: remove saveInterval
	saveInterval           time.Duration
	updatePhysicalInterval time.Duration
	maxResetTSGap          func() time.Duration
	// tsoMux serializes rare physical-time writers (setTSOPhysical, resetUserTimestamp, resetTimestamp).
	tsoMux *tsoObject
	// currentSlot holds the active lock-free allocation slot; nil when uninitialized or reset.
	currentSlot atomic.Pointer[tsoSlot]
	// last timestamp window stored in etcd
	lastSavedTime atomic.Value // stored as time.Time

	// pre-initialized metrics
	metrics *tsoMetrics
}

func (t *timestampOracle) getStorageTimeout() time.Duration {
	timeout := t.saveInterval
	if timeout < config.DefaultTSOSaveInterval {
		return config.DefaultTSOSaveInterval - time.Second
	}
	return timeout - time.Second
}

func (t *timestampOracle) saveTimestamp(ts time.Time) error {
	ctx, cancel := context.WithTimeout(context.Background(), t.getStorageTimeout())
	defer cancel()
	return t.storage.SaveTimestamp(ctx, t.keyspaceGroupID, ts, t.member.GetLeadership())
}

// setTSOCondition is the condition for updating physical time.
// if it returns false, the physical time will not be updated.
type setTSOCondition func(t *timestampOracle) bool

// mustInitialized is used to check whether the TSO in memory has been initialized before updating physical time.
func mustInitialized() setTSOCondition {
	return func(t *timestampOracle) bool {
		return !t.tsoMux.physical.Equal(typeutil.ZeroTime)
	}
}

// mustOverflowed is used to check whether the TSO in memory has been overflowed before updating physical time.
func mustOverflowed() setTSOCondition {
	return func(t *timestampOracle) bool {
		return overflowedLogical(t.tsoMux.logical)
	}
}

// Pre-allocated condition slices avoid per-tick/per-overflow slice & closure allocations.
var (
	condMustInitialized            = []setTSOCondition{mustInitialized()}
	condMustInitializedAndOverflow = []setTSOCondition{mustInitialized(), mustOverflowed()}
)

// loadOrInitSlot returns the active lock-free slot, lazily publishing one if a test
// initialized tsoMux.physical directly without going through setTSOPhysical.
func (t *timestampOracle) loadOrInitSlot() *tsoSlot {
	if slot := t.currentSlot.Load(); slot != nil {
		return slot
	}
	t.tsoMux.Lock()
	defer t.tsoMux.Unlock()
	if slot := t.currentSlot.Load(); slot != nil {
		return slot
	}
	if t.tsoMux.physical.Equal(typeutil.ZeroTime) {
		return nil
	}
	slot := &tsoSlot{
		physical:   t.tsoMux.physical,
		physicalMs: t.tsoMux.physical.UnixNano() / int64(time.Millisecond),
		logical:    t.tsoMux.logical,
	}
	t.currentSlot.Store(slot)
	return slot
}

// syncSlotLogicalLocked synchronizes t.tsoMux.logical from the active slot. Caller must hold t.tsoMux.Lock().
func (t *timestampOracle) syncSlotLogicalLocked() *tsoSlot {
	slot := t.currentSlot.Load()
	if slot != nil {
		t.tsoMux.logical = atomic.LoadInt64(&slot.logical)
	}
	return slot
}

// setTSOPhysical sets the TSO's physical part with the given time.
// It returns true if the TSO's logical part is overflowed, the caller should wait for the next physical tick.
// It must satisfy all the following conditions before updating physical time.
// If not met, it will skip updating physical time and return whether the logical part is overflowed.
func (t *timestampOracle) setTSOPhysical(next time.Time, conditions ...setTSOCondition) bool {
	t.tsoMux.Lock()
	defer t.tsoMux.Unlock()
	t.syncSlotLogicalLocked()
	// check all conditions before updating physical time, if any condition is not met,
	// skip updating physical time and return whether the logical part is overflowed.
	for _, condition := range conditions {
		if !condition(t) {
			return overflowedLogical(t.tsoMux.logical)
		}
	}
	// make sure the ts won't fall back
	if typeutil.SubTSOPhysicalByWallClock(next, t.tsoMux.physical) > 0 {
		t.tsoMux.physical = next
		t.tsoMux.logical = 0
		t.currentSlot.Store(&tsoSlot{
			physical:   next,
			physicalMs: next.UnixNano() / int64(time.Millisecond),
		})
		t.metrics.saveEvent.Inc()
	}
	return overflowedLogical(t.tsoMux.logical)
}

func (t *timestampOracle) getTSO() (time.Time, int64) {
	slot := t.currentSlot.Load()
	if slot == nil {
		slot = t.loadOrInitSlot()
		if slot == nil {
			return typeutil.ZeroTime, 0
		}
	}
	return slot.physical, atomic.LoadInt64(&slot.logical)
}

// generateTSO will add the TSO's logical part with the given count and returns the new TSO result
// together with the slot that served it.
func (t *timestampOracle) generateTSO(ctx context.Context, count int64) (physical int64, logical int64, slot *tsoSlot) {
	if trace.IsEnabled() {
		defer trace.StartRegion(ctx, "timestampOracle.generateTSO").End()
	}
	slot = t.currentSlot.Load()
	if slot == nil {
		slot = t.loadOrInitSlot()
		if slot == nil {
			return 0, 0, nil
		}
	}
	physical = slot.physicalMs
	fpBefore := atomic.LoadInt64(&slot.logical)
	fpLogical := fpBefore
	failpoint.InjectCall("beforeGenerateTSO", physical, &fpLogical, count)
	if fpLogical != fpBefore {
		atomic.StoreInt64(&slot.logical, fpLogical)
	}
	logical = atomic.AddInt64(&slot.logical, count)
	return physical, logical, slot
}

func (t *timestampOracle) getLastSavedTime() time.Time {
	last := t.lastSavedTime.Load()
	if last == nil {
		return typeutil.ZeroTime
	}
	return last.(time.Time)
}

func (t *timestampOracle) syncTimestamp() error {
	log.Info("start to sync timestamp", logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0))
	t.metrics.syncEvent.Inc()

	failpoint.Inject("delaySyncTimestamp", func() {
		time.Sleep(time.Second)
	})

	last, err := t.storage.LoadTimestamp(t.keyspaceGroupID)
	if err != nil {
		return err
	}
	lastSavedTime := t.getLastSavedTime()
	// We could skip the synchronization if the following conditions are met:
	//   1. The timestamp in memory has been initialized.
	//   2. The last saved timestamp in etcd is not zero.
	//   3. The last saved timestamp in memory is not zero.
	//   4. The last saved timestamp in etcd is equal to the last saved timestamp in memory.
	// 1 is to ensure the timestamp in memory could always be initialized. 2-4 are to ensure
	// the synchronization could be skipped safely.
	if t.isInitialized() &&
		last != typeutil.ZeroTime &&
		lastSavedTime != typeutil.ZeroTime &&
		typeutil.SubRealTimeByWallClock(last, lastSavedTime) == 0 {
		log.Info("skip sync timestamp",
			logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
			zap.Time("last", last), zap.Time("last-saved", lastSavedTime))
		t.metrics.skipSyncEvent.Inc()
		return nil
	}

	next := time.Now()
	failpoint.Inject("fallBackSync", func() {
		next = next.Add(time.Hour)
	})
	failpoint.Inject("systemTimeSlow", func() {
		next = next.Add(-time.Hour)
	})
	// If the current system time minus the saved etcd timestamp is less than `UpdateTimestampGuard`,
	// the timestamp allocation will start from the saved etcd timestamp temporarily.
	if typeutil.SubRealTimeByWallClock(next, last) < updateTimestampGuard {
		log.Warn("system time may be incorrect",
			logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
			zap.Time("last", last), zap.Time("last-saved", lastSavedTime),
			zap.Time("next", next),
			errs.ZapError(errs.ErrIncorrectSystemTime))
		next = last.Add(updateTimestampGuard)
	}
	failpoint.Inject("failedToSaveTimestamp", func() {
		failpoint.Return(errs.ErrEtcdTxnInternal)
	})
	save := next.Add(t.saveInterval)
	start := time.Now()
	if err = t.saveTimestamp(save); err != nil {
		t.metrics.errSaveSyncTSEvent.Inc()
		return err
	}
	t.lastSavedTime.Store(save)
	t.metrics.syncSaveDuration.Observe(time.Since(start).Seconds())

	t.metrics.syncOKEvent.Inc()
	// "last" is the etcd value, "last-saved" is the in-memory window, "save" is the
	// newly persisted window, and "next" is the physical time loaded into memory
	log.Info("sync and save timestamp",
		logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
		zap.Time("last", last), zap.Time("last-saved", lastSavedTime),
		zap.Time("save", save), zap.Time("next", next),
		zap.String("member-name", t.member.Name()))
	// save into memory
	t.setTSOPhysical(next)
	return nil
}

// isInitialized is used to check whether the timestampOracle is initialized.
// There are two situations we have an uninitialized timestampOracle:
// 1. When the SyncTimestamp has not been called yet.
// 2. When the ResetUserTimestamp has been called already.
func (t *timestampOracle) isInitialized() bool {
	if t.currentSlot.Load() != nil {
		return true
	}
	return t.loadOrInitSlot() != nil
}

// resetUserTimestamp update the TSO in memory with specified TSO by an atomically way.
// When ignoreSmaller is true, a smaller tso resetting error will be ignored and do nothing.
// The TSO in memory can only be set to one which is smaller than current TSO + `maxResetTSGap`.
func (t *timestampOracle) resetUserTimestamp(tso uint64, ignoreSmaller, skipUpperBoundCheck bool) error {
	t.tsoMux.Lock()
	defer t.tsoMux.Unlock()
	if !t.member.IsServing() {
		t.metrics.errLeaseResetTSEvent.Inc()
		return errs.ErrResetUserTimestamp.FastGenByArgs(errs.NotLeaderErr)
	}
	curSlot := t.syncSlotLogicalLocked()
	var (
		nextPhysical, nextLogical = tsoutil.ParseTS(tso)
		logicalDifference         = int64(nextLogical) - t.tsoMux.logical
		physicalDifference        = typeutil.SubTSOPhysicalByWallClock(nextPhysical, t.tsoMux.physical)
	)
	// check if the TSO is initialized.
	if t.tsoMux.physical.Equal(typeutil.ZeroTime) {
		return errs.ErrResetUserTimestamp.FastGenByArgs("timestamp in memory has not been initialized")
	}
	// do not update if next physical time is less/before than prev
	if physicalDifference < 0 {
		t.metrics.errResetSmallPhysicalTSEvent.Inc()
		if ignoreSmaller {
			return nil
		}
		return errs.ErrResetUserTimestamp.FastGenByArgs("the specified ts is smaller than now")
	}
	// do not update if next logical time is less/before/equal than prev
	if physicalDifference == 0 && logicalDifference <= 0 {
		t.metrics.errResetSmallLogicalTSEvent.Inc()
		if ignoreSmaller {
			return nil
		}
		return errs.ErrResetUserTimestamp.FastGenByArgs("the specified counter is smaller than now")
	}
	// do not update if physical time is too greater than prev
	if !skipUpperBoundCheck && physicalDifference >= t.maxResetTSGap().Milliseconds() {
		t.metrics.errResetLargeTSEvent.Inc()
		return errs.ErrResetUserTimestamp.FastGenByArgs("the specified ts is too larger than now")
	}
	// save into etcd only if nextPhysical is close to lastSavedTime
	if typeutil.SubRealTimeByWallClock(t.getLastSavedTime(), nextPhysical) <= updateTimestampGuard {
		save := nextPhysical.Add(t.saveInterval)
		start := time.Now()
		if err := t.saveTimestamp(save); err != nil {
			t.metrics.errSaveResetTSEvent.Inc()
			return err
		}
		t.lastSavedTime.Store(save)
		t.metrics.resetSaveDuration.Observe(time.Since(start).Seconds())
		log.Info("persisted tso window to etcd (user-reset)",
			logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
			zap.Time("save", save), zap.Time("next", nextPhysical),
			zap.String("member-name", t.member.Name()),
		)
	}
	// save into memory only if nextPhysical or nextLogical is greater.
	if physicalDifference == 0 && curSlot != nil {
		// Advance logical in place via CAS so no in-flight allocation on curSlot can collide.
		targetLogical := int64(nextLogical)
		for {
			cur := atomic.LoadInt64(&curSlot.logical)
			if targetLogical <= cur {
				t.metrics.errResetSmallLogicalTSEvent.Inc()
				if ignoreSmaller {
					return nil
				}
				return errs.ErrResetUserTimestamp.FastGenByArgs("the specified counter is smaller than now")
			}
			if atomic.CompareAndSwapInt64(&curSlot.logical, cur, targetLogical) {
				break
			}
		}
		t.tsoMux.logical = targetLogical
	} else {
		t.tsoMux.physical = nextPhysical
		t.tsoMux.logical = int64(nextLogical)
		t.currentSlot.Store(&tsoSlot{
			physical:   nextPhysical,
			physicalMs: nextPhysical.UnixNano() / int64(time.Millisecond),
			logical:    int64(nextLogical),
		})
	}
	t.metrics.resetTSOOKEvent.Inc()
	return nil
}

type updatePurpose int

const (
	intervalUpdate updatePurpose = iota
	overflowUpdate
)

// updateTimestamp is used to update the timestamp.
// updatePurpose indicates the purpose of this update:
//   - intervalUpdate: update timestamp due to the periodic interval.
//   - overflowUpdate: update timestamp due to the logical overflow.
//
// This function will do two things:
//  1. When the logical time is going to be used up, increase the current physical time.
//  2. When the time window is not big enough, which means the saved etcd time minus the next physical time
//     will be less than or equal to `UpdateTimestampGuard`, then the time window needs to be updated and
//     we also need to save the next physical time plus `TSOSaveInterval` into etcd.
//
// Here is some constraints that this function must satisfy:
// 1. The saved time is monotonically increasing.
// 2. The physical time is monotonically increasing.
// 3. The physical time is always less than the saved timestamp.
//
// The first returns a boolean indicates whether the logical time is overflowed, and the second returns an error if any error occurs.
// When met logical overflow, the caller should wait for the next physical tick to retry allocating TSO, which may cause more clock offset issues and etcd load,
// so we want to avoid it as much as possible by updating physical time in advance.
//
// NOTICE: this function should be called after the TSO in memory has been initialized
// and should not be called when the TSO in memory has been reset anymore.
func (t *timestampOracle) updateTimestamp(purpose updatePurpose) (bool, error) {
	if !t.isInitialized() {
		return false, errs.ErrUpdateTimestamp.FastGenByArgs("timestamp in memory has not been initialized")
	}
	prevPhysical, prevLogical := t.getTSO()

	failpoint.Inject("failedToUpdateTimestamp", func() {
		failpoint.Return(false, errs.ErrEtcdTxnInternal)
	})
	now := time.Now()
	failpoint.Inject("fallBackUpdate", func() {
		now = now.Add(time.Hour)
	})
	failpoint.Inject("systemTimeSlow", func() {
		now = now.Add(-time.Hour)
	})
	jetLag := typeutil.SubRealTimeByWallClock(now, prevPhysical)

	t.metrics.tsoPhysicalGauge.Set(float64(prevPhysical.UnixNano() / int64(time.Millisecond)))
	t.metrics.tsoPhysicalGapGauge.Set(float64(jetLag.Milliseconds()))

	if jetLag > 3*t.updatePhysicalInterval && jetLag > jetLagWarningThreshold {
		log.Warn("clock offset",
			logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
			zap.Duration("jet-lag", jetLag),
			zap.Time("prev-physical", prevPhysical),
			zap.Time("now", now),
			zap.Duration("update-physical-interval", t.updatePhysicalInterval))
		t.metrics.slowSaveEvent.Inc()
	}

	if jetLag < 0 {
		t.metrics.systemTimeSlowEvent.Inc()
	}

	var next time.Time
	// If the system time is greater, it will be synchronized with the system time.
	if jetLag > updateTimestampGuard {
		next = now
	} else if prevLogical > maxLogical/2 {
		// The reason choosing maxLogical/2 here is that it's big enough for common cases.
		// Because there is enough timestamp can be allocated before next update.
		log.Warn("the logical time may be not enough",
			logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
			zap.Int64("prev-logical", prevLogical))
		next = prevPhysical.Add(time.Millisecond)
	} else {
		// It will still use the previous physical time to alloc the timestamp.
		t.metrics.skipSaveEvent.Inc()
		return false, nil
	}

	// It is not safe to increase the physical time to `next`.
	// The time window needs to be updated and saved to etcd.
	if typeutil.SubRealTimeByWallClock(t.getLastSavedTime(), next) <= updateTimestampGuard {
		// Only IntervalUpdate is allowed to save timestamp into etcd.
		// It would be dangerous to save timestamp into etcd when handling overflowUpdate.
		// We don't want to update the physical time too frequently because of logical overflow, which may cause more clock offset issues and etcd load.
		if purpose != intervalUpdate {
			t.metrics.notAllowedSaveTimestampEvent.Inc()
			return true, nil
		}
		save := next.Add(t.saveInterval)
		start := time.Now()
		if err := t.saveTimestamp(save); err != nil {
			log.Warn("save timestamp failed",
				logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
				zap.Error(err))
			t.metrics.errSaveUpdateTSEvent.Inc()
			return false, err
		}
		t.lastSavedTime.Store(save)
		t.metrics.updateSaveDuration.Observe(time.Since(start).Seconds())
		log.Debug("persisted tso window to etcd (update)",
			logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
			zap.Time("save", save), zap.Time("next", next),
			zap.String("member-name", t.member.Name()),
		)
	}
	// If it's an IntervalUpdate, we don't need to check logical overflow, just update physical time directly.
	// Otherwise, the caller met logical overflow, so it will allocate physical time to alloc more timestamp in concurrent.
	// So we need to check logical overflow before updating physical time to avoid allocating too much physical time due to logical overflow.
	conditions := condMustInitialized
	if purpose != intervalUpdate {
		conditions = condMustInitializedAndOverflow
	}
	return t.setTSOPhysical(next, conditions...), nil
}

var maxRetryCount = 10

func (t *timestampOracle) getTS(ctx context.Context, count uint32) (pdpb.Timestamp, error) {
	if trace.IsEnabled() {
		defer trace.StartRegion(ctx, "timestampOracle.getTS").End()
	}
	var resp pdpb.Timestamp
	if err := tsoutil.ValidateTSOCount(uint64(count)); err != nil {
		return resp, err
	}
	for i := range maxRetryCount {
		// Get a new TSO result with the given count (lock-free hot path).
		var slot *tsoSlot
		resp.Physical, resp.Logical, slot = t.generateTSO(ctx, int64(count))
		if resp.Physical == 0 {
			// If it's leader, maybe SyncTimestamp hasn't completed yet.
			if t.member.IsServing() {
				time.Sleep(200 * time.Millisecond)
				continue
			}
			t.metrics.notLeaderAnymoreEvent.Inc()
			return pdpb.Timestamp{}, errs.ErrGenerateTimestamp.FastGenByArgs("timestamp in memory isn't initialized")
		}
		if overflowedLogical(resp.Logical) {
			failpoint.InjectCall("onLogicalOverflow", count)
			t.metrics.logicalOverflowEvent.Inc()
			// Fast path: if another goroutine already advanced the active slot (or reset it),
			// retry immediately without redundant updateTimestamp lock contention or log spam.
			if t.currentSlot.Load() != slot {
				continue
			}
			overflowed, err := t.updateTimestamp(overflowUpdate)
			if err != nil {
				log.Warn("update timestamp failed",
					logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
					zap.Bool("overflowed", overflowed),
					zap.Error(err))
				time.Sleep(t.updatePhysicalInterval)
			} else if overflowed {
				log.Warn("logical part outside of max logical interval, please check ntp time, or adjust config item `tso-update-physical-interval`",
					logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0),
					zap.Int64("physical", resp.Physical),
					zap.Int64("logical", resp.Logical),
					zap.Int("retry-count", i), errs.ZapError(errs.ErrLogicOverflow))
				time.Sleep(t.updatePhysicalInterval)
			}
			continue
		}
		// In case lease expired after the first check.
		if !t.member.IsServing() {
			return pdpb.Timestamp{}, errs.ErrGenerateTimestamp.FastGenByArgs(fmt.Sprintf("requested %s anymore", errs.NotLeaderErr))
		}
		return resp, nil
	}
	t.metrics.exceededMaxRetryEvent.Inc()
	return resp, errs.ErrGenerateTimestamp.FastGenByArgs("generate tso maximum number of retries exceeded")
}

func (t *timestampOracle) resetTimestamp() {
	t.tsoMux.Lock()
	defer t.tsoMux.Unlock()
	log.Info("reset the timestamp in memory", logutil.CondUint32("keyspace-group-id", t.keyspaceGroupID, t.keyspaceGroupID > 0))
	if old := t.currentSlot.Swap(nil); old != nil {
		// Seal the retired slot so any concurrent allocation still holding old
		// observes overflowedLogical and retries against the reset state.
		atomic.AddInt64(&old.logical, maxLogical)
	}
	t.tsoMux.physical = typeutil.ZeroTime
	t.tsoMux.logical = 0
	t.lastSavedTime.Store(typeutil.ZeroTime)
}

func overflowedLogical(logical int64) bool {
	return logical >= maxLogical
}
