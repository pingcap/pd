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

package cluster

import (
	"context"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/metering"
)

var _ metering.Collector = (*columnarSyncCollector)(nil)

const (
	columnarSyncCollectorCategory = "columnar-sync"
	columnarSyncMeteringVersion   = "1"
	columnarSyncBytesField        = "column_write_bytes"
	// columnarSyncLargeDelta is the delta, not the cumulative total, that is
	// logged and still recorded. 1 TB.
	columnarSyncLargeDelta = uint64(1_000_000_000_000)
)

// keyspaceNamer resolves a keyspace id without holding the collector lock.
// Classification uses the state first. GetEnabledKeyspaceNameByID hides a
// disabled keyspace, a missing keyspace, and a storage failure behind one error.
type keyspaceNamer interface {
	GetKeyspaceStateByID(id uint32) (keyspacepb.KeyspaceState, error)
	GetKeyspaceNameByID(id uint32) (string, error)
}

func keyspaceNamerFrom(manager *keyspace.Manager) keyspaceNamer {
	if manager == nil {
		return nil
	}
	return manager
}

// columnarSyncWatermarkKey is one store's cumulative total for one keyspace.
// A store keeps a single generation, so the start time is not part of the key.
type columnarSyncWatermarkKey struct {
	storeID    uint64
	keyspaceID uint32
}

// columnarSyncCollector turns per-store cumulative totals into per-minute deltas.
// Aggregate takes pending and leaves the watermark. Leadership loss flushes
// pending and then clears the term.
type columnarSyncCollector struct {
	// mu guards accepting, pending, watermark, and tracked.
	mu sync.Mutex
	// accepting is false after this term stops, until the next term begins.
	// Heartbeats and put-back both observe it.
	accepting bool
	// keyspaces resolves names outside mu. Nil means there is no keyspace manager.
	keyspaces keyspaceNamer
	// pending holds deltas not yet written, summed by keyspace across stores.
	pending map[uint32]uint64
	// watermark is the cumulative total already seen for one store and keyspace.
	watermark map[columnarSyncWatermarkKey]uint64
	// tracked is the start time of the generation this term bills for a store.
	// A missing store has not been seen. A different start time is a new process.
	tracked map[uint64]uint32
	// warnNoName logs the missing keyspace manager once.
	warnNoName sync.Once
}

func newColumnarSyncCollector(keyspaces keyspaceNamer) *columnarSyncCollector {
	collector := &columnarSyncCollector{keyspaces: keyspaces}
	collector.resetLocked()
	collector.accepting = true
	return collector
}

func (c *columnarSyncCollector) resetLocked() {
	c.pending = make(map[uint32]uint64)
	c.watermark = make(map[columnarSyncWatermarkKey]uint64)
	c.tracked = make(map[uint64]uint32)
}

// Category implements metering.Collector.
func (*columnarSyncCollector) Category() string { return columnarSyncCollectorCategory }

// Collect implements metering.Collector. Heartbeats call Accept instead.
// The writer interface requires this method, and this collector has nothing
// to take from a periodic scan.
func (*columnarSyncCollector) Collect(any) {}

// ensureColumnarSyncCollector registers the collector the first time this
// process becomes leader. A later campaign keeps the registered value and
// starts it from an empty watermark. RegisterCollector replaces the collector
// for a category, so constructing a new one here would drop deltas that have
// not been flushed.
func ensureColumnarSyncCollector(writer *metering.Writer, keyspaces keyspaceNamer) {
	if writer == nil {
		log.Info("no metering writer provided, the columnar sync collector will not be registered")
		return
	}
	if collector, ok := writer.GetCollectors()[columnarSyncCollectorCategory].(*columnarSyncCollector); ok {
		log.Info("reuse the registered columnar sync collector")
		collector.beginTerm()
		return
	}
	log.Info("register the columnar sync collector")
	writer.RegisterCollector(newColumnarSyncCollector(keyspaces))
}

// finishColumnarSyncTerm publishes this term's pending deltas and drops the
// watermark. The collector object stays registered. A follower's minute loop
// then aggregates an empty pending map.
func finishColumnarSyncTerm(writer *metering.Writer) {
	if writer == nil {
		return
	}
	collector, ok := writer.GetCollectors()[columnarSyncCollectorCategory].(*columnarSyncCollector)
	if !ok || collector == nil {
		return
	}
	collector.stopAccepting()
	writer.FlushCategory(context.Background(), columnarSyncCollectorCategory, time.Now().Unix())
	collector.clearTerm()
}

// HandleColumnarSyncReport records one store heartbeat's cumulative totals.
// A nil report is a heartbeat with nothing to send. An empty report or a zero
// start time is counted and ignored. The caller still returns a successful
// heartbeat. No writer, or no collector on this process, also leaves the
// watermark unchanged.
func HandleColumnarSyncReport(writer *metering.Writer, storeID uint64, startTime uint32, report *pdpb.ColumnarSyncReport) {
	if report == nil {
		return
	}
	merged, duplicated := mergeColumnarSyncStats(report.GetStats())
	if startTime == 0 || len(report.GetStats()) == 0 || len(merged) == 0 {
		columnarSyncRejectedTotal.WithLabelValues("invalid").Inc()
		return
	}
	if writer == nil {
		return
	}
	collector, ok := writer.GetCollectors()[columnarSyncCollectorCategory].(*columnarSyncCollector)
	if !ok || collector == nil {
		return
	}
	collector.accept(storeID, startTime, merged, duplicated)
}

// mergeColumnarSyncStats keeps the larger value when one report repeats a keyspace.
// The returned count is the number of extra occurrences, not the number of keyspaces.
func mergeColumnarSyncStats(stats []*pdpb.ColumnarSyncStat) (map[uint32]uint64, int) {
	merged := make(map[uint32]uint64, len(stats))
	duplicated := 0
	for _, stat := range stats {
		if stat == nil {
			continue
		}
		id := stat.GetKeyspaceId()
		bytes := stat.GetColumnWriteBytes()
		if prev, ok := merged[id]; ok {
			duplicated++
			if bytes > prev {
				merged[id] = bytes
			}
			continue
		}
		merged[id] = bytes
	}
	return merged, duplicated
}

func (c *columnarSyncCollector) accept(storeID uint64, startTime uint32, stats map[uint32]uint64, duplicated int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.accepting {
		return
	}
	if duplicated > 0 {
		columnarSyncDuplicateKeyspaceTotal.Add(float64(duplicated))
	}
	prevStart, tracked := c.tracked[storeID]
	if !tracked {
		// First time this term sees the store. Record the baseline only.
		for id, bytes := range stats {
			c.watermark[columnarSyncWatermarkKey{storeID, id}] = bytes
		}
		c.tracked[storeID] = startTime
		return
	}
	if prevStart != startTime {
		// The store restarted. The new counter has not been billed before.
		c.deleteStoreLocked(storeID)
		for id, bytes := range stats {
			c.addDeltaLocked(storeID, startTime, id, bytes)
		}
		c.tracked[storeID] = startTime
		return
	}
	for id, bytes := range stats {
		key := columnarSyncWatermarkKey{storeID, id}
		prev, ok := c.watermark[key]
		if !ok {
			c.addDeltaLocked(storeID, startTime, id, bytes)
			continue
		}
		if bytes <= prev {
			continue
		}
		c.addDeltaLocked(storeID, startTime, id, bytes-prev)
	}
}

func (c *columnarSyncCollector) addDeltaLocked(storeID uint64, startTime, keyspaceID uint32, delta uint64) {
	if delta >= columnarSyncLargeDelta {
		log.Warn("columnar sync delta is at least 1TB",
			zap.Uint64("store-id", storeID),
			zap.Uint32("start-time", startTime),
			zap.Uint32("keyspace-id", keyspaceID),
			zap.Uint64("delta-bytes", delta))
	}
	if delta > 0 {
		c.pending[keyspaceID] += delta
	}
	c.watermark[columnarSyncWatermarkKey{storeID, keyspaceID}] += delta
}

func (c *columnarSyncCollector) deleteStoreLocked(storeID uint64) {
	for key := range c.watermark {
		if key.storeID == storeID {
			delete(c.watermark, key)
		}
	}
}

// forgetColumnarSyncStore drops one store's watermark when its record is
// deleted. Pending deltas already calculated stay. A later heartbeat for the
// same ID starts a new baseline.
func forgetColumnarSyncStore(writer *metering.Writer, storeID uint64) {
	if writer == nil {
		return
	}
	collector, ok := writer.GetCollectors()[columnarSyncCollectorCategory].(*columnarSyncCollector)
	if !ok || collector == nil {
		return
	}
	collector.forgetStore(storeID)
}

func (c *columnarSyncCollector) forgetStore(storeID uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deleteStoreLocked(storeID)
	delete(c.tracked, storeID)
}

func (c *columnarSyncCollector) stopAccepting() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.accepting = false
}

func (c *columnarSyncCollector) clearTerm() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.resetLocked()
	c.accepting = false
}

func (c *columnarSyncCollector) beginTerm() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.resetLocked()
	c.accepting = true
}

// Aggregate implements metering.Collector. It takes the pending map, resolves
// names outside the lock, and puts unresolved bytes back with +=.
// The watermark stays.
func (c *columnarSyncCollector) Aggregate() []map[string]any {
	c.mu.Lock()
	pending := c.pending
	c.pending = make(map[uint32]uint64)
	accepting := c.accepting
	c.mu.Unlock()

	if len(pending) == 0 {
		return nil
	}
	if c.keyspaces == nil {
		c.warnNoName.Do(func() {
			log.Warn("columnar sync collector has no keyspace manager, bytes stay pending")
		})
		c.putBack(pending, accepting)
		return nil
	}

	records := make([]map[string]any, 0, len(pending))
	putBack := make(map[uint32]uint64)
	for id, bytes := range pending {
		record, retry := c.classify(id, bytes)
		if retry {
			putBack[id] += bytes
			continue
		}
		if record != nil {
			records = append(records, record)
		}
	}
	c.putBack(putBack, accepting)
	return records
}

func (c *columnarSyncCollector) putBack(bytesByKeyspace map[uint32]uint64, accepting bool) {
	if len(bytesByKeyspace) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	// The term ended while names were resolving. Do not restore deltas that
	// this term already decided to drop.
	if !accepting || !c.accepting {
		return
	}
	for id, bytes := range bytesByKeyspace {
		if bytes == 0 {
			continue
		}
		c.pending[id] += bytes
	}
}

// classify returns a metering record, or asks the caller to put the bytes back.
// A false retry with a nil record means the bytes are dropped on purpose.
// The watermark is not moved here; Accept already advanced it.
func (c *columnarSyncCollector) classify(id uint32, bytes uint64) (map[string]any, bool) {
	state, err := c.keyspaces.GetKeyspaceStateByID(id)
	if err != nil {
		if errors.ErrorEqual(err, errs.ErrKeyspaceNotFound) {
			columnarSyncRejectedTotal.WithLabelValues("keyspace_not_found").Inc()
			return nil, false
		}
		return nil, true
	}
	switch state {
	case keyspacepb.KeyspaceState_ENABLED:
		name, nameErr := c.keyspaces.GetKeyspaceNameByID(id)
		if nameErr != nil || name == "" {
			return nil, true
		}
		return map[string]any{
			metering.DataVersionField:    columnarSyncMeteringVersion,
			metering.DataClusterIDField:  name,
			metering.DataSourceNameField: metering.SourceNamePD,
			columnarSyncBytesField:       metering.NewBytesValue(bytes),
		}, false
	case keyspacepb.KeyspaceState_DISABLED:
		// Keyspace 0 is reported as disabled by GetKeyspaceStateByID.
		columnarSyncRejectedTotal.WithLabelValues("keyspace_disabled").Inc()
		return nil, false
	default:
		// ARCHIVED and TOMBSTONE are deleted keyspaces. Any other state is
		// not billed until it is enabled.
		log.Debug("drop columnar sync bytes for a keyspace that is not enabled",
			zap.Uint32("keyspace-id", id),
			zap.Stringer("state", state),
			zap.Uint64("bytes", bytes))
		columnarSyncRejectedTotal.WithLabelValues("keyspace_inactive").Inc()
		return nil, false
	}
}

func (c *columnarSyncCollector) pendingBytes(id uint32) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pending[id]
}

func (c *columnarSyncCollector) watermarkBytes(storeID uint64, keyspaceID uint32) (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	bytes, ok := c.watermark[columnarSyncWatermarkKey{storeID, keyspaceID}]
	return bytes, ok
}
