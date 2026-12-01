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
	// columnarSyncReportRetention is how long a seen (store, report) stays
	// accepted after the last time this process saw it. Aggregate does not
	// clear it. A replay after this quiet period is added again.
	columnarSyncReportRetention = 15 * time.Minute
	columnarSyncReportIDLen     = 16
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

type columnarSyncReportKey struct {
	storeID  uint64
	reportID [columnarSyncReportIDLen]byte
}

// columnarSyncCollector sums row-to-columnar bytes into the current minute.
// The metering writer calls Aggregate. Name lookup happens after the lock is
// released. The accepted set lives across Aggregate.
type columnarSyncCollector struct {
	mu         sync.Mutex
	keyspaces  keyspaceNamer
	pending    map[uint32]uint64
	accepted   map[columnarSyncReportKey]time.Time
	now        func() time.Time
	warnNoName sync.Once
}

func newColumnarSyncCollector(keyspaces keyspaceNamer) *columnarSyncCollector {
	return &columnarSyncCollector{
		keyspaces: keyspaces,
		pending:   make(map[uint32]uint64),
		accepted:  make(map[columnarSyncReportKey]time.Time),
		now:       time.Now,
	}
}

// Category implements metering.Collector.
func (*columnarSyncCollector) Category() string { return columnarSyncCollectorCategory }

// Collect implements metering.Collector. Heartbeats call Accept instead.
// The writer interface requires this method, and this collector has nothing
// to take from a periodic scan.
func (*columnarSyncCollector) Collect(any) {}

// ensureColumnarSyncCollector registers the collector the first time this
// process becomes leader. A later campaign keeps the registered value.
// RegisterCollector replaces the collector for a category, so constructing a
// new one here would drop bytes that have not been flushed.
func ensureColumnarSyncCollector(writer *metering.Writer, keyspaces keyspaceNamer) {
	if writer == nil {
		log.Info("no metering writer provided, the columnar sync collector will not be registered")
		return
	}
	if _, ok := writer.GetCollectors()[columnarSyncCollectorCategory].(*columnarSyncCollector); ok {
		log.Info("reuse the registered columnar sync collector")
		return
	}
	log.Info("register the columnar sync collector")
	writer.RegisterCollector(newColumnarSyncCollector(keyspaces))
}

// HandleColumnarSyncReport records one store heartbeat snapshot.
// A nil report is a heartbeat with nothing to send. An invalid report is
// counted and ignored. The caller still returns a successful heartbeat.
// No writer, or no collector on this process, also leaves the bytes unrecorded.
func HandleColumnarSyncReport(writer *metering.Writer, storeID uint64, report *pdpb.ColumnarSyncReport) {
	if report == nil {
		return
	}
	reportID, ok := columnarSyncReportID(report.GetReportId())
	merged, duplicated := mergeColumnarSyncStats(report.GetStats())
	if !ok || len(report.GetStats()) == 0 || len(merged) == 0 {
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
	collector.accept(storeID, reportID, merged, duplicated)
}

func columnarSyncReportID(raw []byte) ([columnarSyncReportIDLen]byte, bool) {
	var id [columnarSyncReportIDLen]byte
	if len(raw) != columnarSyncReportIDLen {
		return id, false
	}
	copy(id[:], raw)
	return id, id != [columnarSyncReportIDLen]byte{}
}

// mergeColumnarSyncStats sums repeated keyspaces in one snapshot.
// The returned count is the number of extra occurrences, not the number of keyspaces.
func mergeColumnarSyncStats(stats []*pdpb.ColumnarSyncStat) (map[uint32]uint64, int) {
	merged := make(map[uint32]uint64, len(stats))
	seen := make(map[uint32]struct{}, len(stats))
	duplicated := 0
	for _, stat := range stats {
		if stat == nil {
			continue
		}
		id := stat.GetKeyspaceId()
		if _, ok := seen[id]; ok {
			duplicated++
		} else {
			seen[id] = struct{}{}
		}
		merged[id] += stat.GetColumnWriteBytes()
	}
	return merged, duplicated
}

func (c *columnarSyncCollector) accept(storeID uint64, reportID [columnarSyncReportIDLen]byte, stats map[uint32]uint64, duplicated int) {
	now := c.now()
	key := columnarSyncReportKey{storeID: storeID, reportID: reportID}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gcAcceptedLocked(now)
	if _, exists := c.accepted[key]; exists {
		c.accepted[key] = now.Add(columnarSyncReportRetention)
		return
	}
	if duplicated > 0 {
		columnarSyncDuplicateKeyspaceTotal.Add(float64(duplicated))
	}
	for id, bytes := range stats {
		if bytes == 0 {
			continue
		}
		c.pending[id] += bytes
	}
	c.accepted[key] = now.Add(columnarSyncReportRetention)
}

func (c *columnarSyncCollector) gcAcceptedLocked(now time.Time) {
	for key, expireAt := range c.accepted {
		if !expireAt.After(now) {
			delete(c.accepted, key)
		}
	}
}

// Aggregate implements metering.Collector. It takes the pending map, resolves
// names outside the lock, and puts unresolved bytes back with +=.
func (c *columnarSyncCollector) Aggregate() []map[string]any {
	c.mu.Lock()
	pending := c.pending
	c.pending = make(map[uint32]uint64)
	c.gcAcceptedLocked(c.now())
	c.mu.Unlock()

	if len(pending) == 0 {
		return nil
	}
	if c.keyspaces == nil {
		c.warnNoName.Do(func() {
			log.Warn("columnar sync collector has no keyspace manager, bytes stay pending")
		})
		c.putBack(pending)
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
	c.putBack(putBack)
	return records
}

func (c *columnarSyncCollector) putBack(bytesByKeyspace map[uint32]uint64) {
	if len(bytesByKeyspace) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, bytes := range bytesByKeyspace {
		if bytes == 0 {
			continue
		}
		c.pending[id] += bytes
	}
}

// classify returns a metering record, or asks the caller to put the bytes back.
// A false retry with a nil record means the bytes are dropped on purpose.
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

func (c *columnarSyncCollector) acceptedUntil(storeID uint64, reportID [columnarSyncReportIDLen]byte) (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	expireAt, ok := c.accepted[columnarSyncReportKey{storeID: storeID, reportID: reportID}]
	return expireAt, ok
}
