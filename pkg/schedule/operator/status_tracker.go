// Copyright 2019 TiKV Project Authors.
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

package operator

import (
	"encoding/json"
	"strconv"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

// Only record non-end status and one end status.
type statusTimes [firstEndStatus + 1]time.Time

// OpStatusTracker represents the status of an operator.
type OpStatusTracker struct {
	rw         syncutil.RWMutex
	current    OpStatus    // Current status
	reachTimes statusTimes // Time when reach the current status
	clock      func() time.Duration
	startedAt  time.Duration
}

// NewOpStatusTracker creates an OpStatus.
func NewOpStatusTracker() OpStatusTracker {
	return OpStatusTracker{
		current:    CREATED,
		reachTimes: statusTimes{CREATED: time.Now()},
	}
}

// Status returns current status.
func (trk *OpStatusTracker) Status() OpStatus {
	trk.rw.RLock()
	defer trk.rw.RUnlock()
	return trk.current
}

// ReachTime returns the reach time of current status.
func (trk *OpStatusTracker) ReachTime() time.Time {
	trk.rw.RLock()
	defer trk.rw.RUnlock()
	return trk.getTime(trk.current)
}

// ReachTimeOf returns the time when reached given status. If didn't reached the given status, return zero.
func (trk *OpStatusTracker) ReachTimeOf(s OpStatus) time.Time {
	trk.rw.RLock()
	defer trk.rw.RUnlock()
	return trk.getTime(s)
}

func (trk *OpStatusTracker) getTime(s OpStatus) time.Time {
	if s < firstEndStatus {
		return trk.reachTimes[s]
	} else if trk.current == s {
		return trk.reachTimes[firstEndStatus]
	}
	return time.Time{}
}

// To transfer the current status to dst if this transition is valid,
// returns whether transferred.
func (trk *OpStatusTracker) To(dst OpStatus) bool {
	trk.rw.Lock()
	defer trk.rw.Unlock()
	return trk.toLocked(dst)
}

func (trk *OpStatusTracker) toLocked(dst OpStatus) bool {
	if dst < statusCount && validTrans[trk.current][dst] {
		if dst == STARTED && trk.clock != nil {
			trk.startedAt = trk.clock()
		}
		trk.current = dst
		trk.setTime(trk.current, time.Now())
		return true
	}
	return false
}

// setClock binds execution time before admission without changing status timestamps.
func (trk *OpStatusTracker) setClock(clock func() time.Duration) {
	trk.rw.Lock()
	defer trk.rw.Unlock()
	if trk.current == CREATED {
		trk.clock = clock
	}
}

func (trk *OpStatusTracker) runningTime() time.Duration {
	trk.rw.RLock()
	defer trk.rw.RUnlock()
	return trk.runningTimeLocked()
}

func (trk *OpStatusTracker) runningTimeLocked() time.Duration {
	start := trk.getTime(STARTED)
	if start.IsZero() {
		return 0
	}
	if trk.clock != nil {
		return trk.clock() - trk.startedAt
	}
	return time.Since(start)
}

func (trk *OpStatusTracker) setTime(st OpStatus, t time.Time) {
	if st < firstEndStatus {
		trk.reachTimes[st] = t
	} else {
		trk.reachTimes[firstEndStatus] = t
	}
}

// IsEnd checks whether the current status is an end status.
func (trk *OpStatusTracker) IsEnd() bool {
	trk.rw.RLock()
	defer trk.rw.RUnlock()
	return IsEndStatus(trk.current)
}

// CheckExpired checks if expired, and update the current status.
func (trk *OpStatusTracker) CheckExpired(exp time.Duration) bool {
	trk.rw.Lock()
	defer trk.rw.Unlock()
	if trk.current == CREATED {
		if time.Since(trk.reachTimes[CREATED]) < exp {
			return false
		}
		_ = trk.toLocked(EXPIRED)
		return true
	}
	return trk.current == EXPIRED
}

// CheckTimeout returns true if timeout, and update the current status.
func (trk *OpStatusTracker) CheckTimeout(duration time.Duration) bool {
	trk.rw.Lock()
	defer trk.rw.Unlock()
	if trk.current == STARTED {
		if trk.runningTimeLocked() < duration {
			return false
		}
		_ = trk.toLocked(TIMEOUT)
		return true
	}
	return trk.current == TIMEOUT
}

// String implements fmt.Stringer.
func (trk *OpStatusTracker) String() string {
	trk.rw.RLock()
	defer trk.rw.RUnlock()
	return OpStatusToString(trk.current)
}

type opAdditionalInfo struct {
	syncutil.RWMutex
	value map[string]string
}

// SetAdditionalInfo sets additional info with key and value.
func (o *Operator) SetAdditionalInfo(key string, value string) {
	o.additionalInfos.Lock()
	defer o.additionalInfos.Unlock()
	o.additionalInfos.value[key] = value
}

// GetAdditionalInfo returns additional info value with key.
func (o *Operator) GetAdditionalInfo(key string) (string, bool) {
	o.additionalInfos.RLock()
	defer o.additionalInfos.RUnlock()
	val, exist := o.additionalInfos.value[key]
	return val, exist
}

// LogAdditionalInfo returns additional info with string
func (o *Operator) LogAdditionalInfo() string {
	o.additionalInfos.RLock()
	defer o.additionalInfos.RUnlock()
	if len(o.additionalInfos.value) != 0 {
		additionalInfo, err := json.Marshal(o.additionalInfos.value)
		if err == nil {
			return string(additionalInfo)
		}
	}
	return ""
}

// HasRelatedMergeRegion checks if the operator has a related merge region.
// All merge operators (OpMerge and OpAffinity) have this info set.
func (o *Operator) HasRelatedMergeRegion() bool {
	if o == nil {
		return false
	}
	val, exist := o.GetAdditionalInfo(string(RelatedMergeRegion))
	return exist && val != ""
}

// GetRelatedMergeRegion returns the related merge region ID.
func (o *Operator) GetRelatedMergeRegion() uint64 {
	if !o.HasRelatedMergeRegion() {
		return 0
	}
	str, exist := o.GetAdditionalInfo(string(RelatedMergeRegion))
	if !exist {
		log.Debug("not found related merge region ID")
		return 0
	}
	relatedID, err := strconv.ParseUint(str, 10, 64)
	if err != nil {
		log.Warn("invalid related merge region ID",
			zap.Uint64("region-id", o.RegionID()),
			zap.String("operator", o.String()),
			zap.String("related-merge-region", str),
			errs.ZapError(err))
		return 0
	}
	return relatedID
}
