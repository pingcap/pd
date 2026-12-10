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
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/metering_sdk/common"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/metering"
)

func TestColumnarSyncFirstReportIsBaselineAndLaterReportsAddDelta(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(&fakeKeyspaceNamer{
		states: map[uint32]keyspacepb.KeyspaceState{
			7: keyspacepb.KeyspaceState_ENABLED,
			9: keyspacepb.KeyspaceState_ENABLED,
		},
		names: map[uint32]string{7: "ks_seven", 9: "ks_nine"},
	})
	writer := registerCollector(collector)

	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1000), columnarStat(9, 500)))
	HandleColumnarSyncReport(writer, 2, 10, columnarReport(columnarStat(7, 20)))
	re.Empty(collector.Aggregate())
	re.Equal(uint64(1000), mustWatermark(t, collector, 1, 7))
	re.Equal(uint64(20), mustWatermark(t, collector, 2, 7))

	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1100), columnarStat(9, 500)))
	HandleColumnarSyncReport(writer, 2, 10, columnarReport(columnarStat(7, 70)))
	// A replay of the previous cumulative total adds nothing.
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1100), columnarStat(9, 500)))
	// A lower value is ignored, and a keyspace missing from this beat stays put.
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1000)))

	records := collector.Aggregate()
	re.Equal(uint64(150), recordBytes(t, records, "ks_seven"))
	re.Zero(recordBytesOrZero(records, "ks_nine"))
	re.Equal(uint64(1100), mustWatermark(t, collector, 1, 7))
	re.Equal(uint64(500), mustWatermark(t, collector, 1, 9))
	re.Equal(uint64(70), mustWatermark(t, collector, 2, 7))
}

func TestColumnarSyncNewKeyspaceAfterBaselineIsFullyCounted(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(enabledNamer(7, 9))
	writer := registerCollector(collector)
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1000)))
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1000), columnarStat(9, 40)))
	re.Equal(uint64(40), recordBytes(t, collector.Aggregate(), "ks_9"))
	re.Equal(uint64(40), mustWatermark(t, collector, 1, 9))
}

func TestColumnarSyncRestartAddsTheNewCounterAndDropsTheOldWatermark(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(enabledNamer(7))
	writer := registerCollector(collector)
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1000)))
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1100)))
	re.Equal(uint64(100), recordBytes(t, collector.Aggregate(), "ks_7"))

	HandleColumnarSyncReport(writer, 1, 20, columnarReport(columnarStat(7, 50)))
	re.Equal(uint64(50), recordBytes(t, collector.Aggregate(), "ks_7"))
	re.Equal(uint64(50), mustWatermark(t, collector, 1, 7))
	re.Equal(uint32(20), mustTracked(t, collector, 1))
	// Another store is left alone.
	HandleColumnarSyncReport(writer, 2, 10, columnarReport(columnarStat(7, 5)))
	re.Equal(uint64(5), mustWatermark(t, collector, 2, 7))
}

func TestColumnarSyncOlderStartTimeDoesNotRebill(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(enabledNamer(7))
	writer := registerCollector(collector)

	HandleColumnarSyncReport(writer, 1, 100, columnarReport(columnarStat(7, 1000)))
	HandleColumnarSyncReport(writer, 1, 200, columnarReport(columnarStat(7, 10)))
	// The first generation arrives again after the restart.
	HandleColumnarSyncReport(writer, 1, 100, columnarReport(columnarStat(7, 1000)))
	HandleColumnarSyncReport(writer, 1, 200, columnarReport(columnarStat(7, 20)))

	re.Equal(uint64(20), recordBytes(t, collector.Aggregate(), "ks_7"))
	re.Equal(uint64(20), mustWatermark(t, collector, 1, 7))
	re.Equal(uint32(200), mustTracked(t, collector, 1))
}

func TestColumnarSyncEmptyTermTreatsRestartAsBaseline(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(enabledNamer(7))
	writer := registerCollector(collector)
	// No previous generation in this term, so the whole total is only a watermark.
	HandleColumnarSyncReport(writer, 1, 99, columnarReport(columnarStat(7, 800)))
	re.Empty(collector.Aggregate())
	re.Equal(uint64(800), mustWatermark(t, collector, 1, 7))
}

func TestColumnarSyncInvalidReportDoesNotChangeWatermark(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(enabledNamer(7))
	writer := registerCollector(collector)
	before := testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("invalid"))

	HandleColumnarSyncReport(writer, 1, 10, nil)
	HandleColumnarSyncReport(writer, 1, 0, columnarReport(columnarStat(7, 10)))
	HandleColumnarSyncReport(writer, 1, 10, &pdpb.ColumnarSyncReport{})
	HandleColumnarSyncReport(writer, 1, 10, &pdpb.ColumnarSyncReport{Stats: []*pdpb.ColumnarSyncStat{nil}})

	re.Equal(before+3, testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("invalid")))
	_, ok := collector.watermarkBytes(1, 7)
	re.False(ok)
	re.Empty(collector.Aggregate())
	HandleColumnarSyncReport(nil, 1, 10, columnarReport(columnarStat(7, 10)))
	HandleColumnarSyncReport(&metering.Writer{}, 1, 10, columnarReport(columnarStat(7, 10)))
	_, ok = collector.watermarkBytes(1, 7)
	re.False(ok)
}

func TestColumnarSyncDuplicateKeyspaceKeepsTheLargerValue(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(enabledNamer(7))
	writer := registerCollector(collector)
	before := testutil.ToFloat64(columnarSyncDuplicateKeyspaceTotal)

	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 10)))
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(
		columnarStat(7, 40),
		columnarStat(7, 15),
		columnarStat(7, 80),
	))

	re.Equal(before+2, testutil.ToFloat64(columnarSyncDuplicateKeyspaceTotal))
	re.Equal(uint64(70), recordBytes(t, collector.Aggregate(), "ks_7"))
	re.Equal(uint64(80), mustWatermark(t, collector, 1, 7))
}

func TestColumnarSyncDropsDisabledMissingAndKeyspaceZero(t *testing.T) {
	re := require.New(t)
	namer := &fakeKeyspaceNamer{
		states: map[uint32]keyspacepb.KeyspaceState{
			0:  keyspacepb.KeyspaceState_DISABLED,
			4:  keyspacepb.KeyspaceState_DISABLED,
			8:  keyspacepb.KeyspaceState_ENABLED,
			11: keyspacepb.KeyspaceState_TOMBSTONE,
			12: keyspacepb.KeyspaceState_ARCHIVED,
		},
		names:  map[uint32]string{8: "ks_live"},
		absent: map[uint32]bool{15: true},
	}
	collector := newColumnarSyncCollector(namer)
	writer := registerCollector(collector)
	disabledBefore := testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("keyspace_disabled"))
	missingBefore := testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("keyspace_not_found"))
	inactiveBefore := testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("keyspace_inactive"))

	HandleColumnarSyncReport(writer, 1, 10, columnarReport(
		columnarStat(0, 1),
		columnarStat(4, 1),
		columnarStat(8, 1),
		columnarStat(11, 1),
		columnarStat(12, 1),
		columnarStat(15, 1),
	))
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(
		columnarStat(0, 6),
		columnarStat(4, 8),
		columnarStat(8, 31),
		columnarStat(11, 10),
		columnarStat(12, 4),
		columnarStat(15, 12),
	))
	records := collector.Aggregate()
	re.Equal(uint64(30), recordBytes(t, records, "ks_live"))
	re.Len(records, 1)
	re.Equal(disabledBefore+2, testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("keyspace_disabled")))
	re.Equal(missingBefore+1, testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("keyspace_not_found")))
	re.Equal(inactiveBefore+2, testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("keyspace_inactive")))
	// The watermark moved before classification, so a later enabled period does
	// not include the bytes that were dropped.
	namer.states[4] = keyspacepb.KeyspaceState_ENABLED
	namer.names[4] = "ks_back"
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(4, 10)))
	re.Equal(uint64(2), recordBytes(t, collector.Aggregate(), "ks_back"))
	re.Equal(uint64(10), mustWatermark(t, collector, 1, 4))
}

func TestColumnarSyncLargeDeltaIsRecorded(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(enabledNamer(7))
	writer := registerCollector(collector)
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 10)))
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 10+columnarSyncLargeDelta)))
	re.Equal(columnarSyncLargeDelta, recordBytes(t, collector.Aggregate(), "ks_7"))
	re.Equal(10+columnarSyncLargeDelta, mustWatermark(t, collector, 1, 7))
}

func TestColumnarSyncNameFailurePutsBytesBack(t *testing.T) {
	re := require.New(t)
	namer := &fakeKeyspaceNamer{
		states: map[uint32]keyspacepb.KeyspaceState{
			7: keyspacepb.KeyspaceState_ENABLED,
			9: keyspacepb.KeyspaceState_ENABLED,
		},
		names:    map[uint32]string{9: "ks_nine"},
		nameErrs: map[uint32]error{7: errors.New("storage unavailable")},
	}
	collector := newColumnarSyncCollector(namer)
	writer := registerCollector(collector)
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1000), columnarStat(9, 50)))
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1100), columnarStat(9, 80)))

	records := collector.Aggregate()
	re.Equal(uint64(30), recordBytes(t, records, "ks_nine"))
	re.Equal(uint64(100), collector.pendingBytes(7))

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	namer.onName = func(id uint32) {
		if id != 7 {
			return
		}
		once.Do(func() { close(entered) })
		<-release
	}
	done := make(chan []map[string]any, 1)
	go func() {
		done <- collector.Aggregate()
	}()
	<-entered
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1130)))
	close(release)

	re.Empty(<-done)
	re.Equal(uint64(130), collector.pendingBytes(7))
	re.Equal(uint64(1130), mustWatermark(t, collector, 1, 7))

	namer.onName = nil
	namer.nameErrs = nil
	namer.names[7] = "ks_seven"
	re.Equal(uint64(130), recordBytes(t, collector.Aggregate(), "ks_seven"))
	re.Zero(collector.pendingBytes(7))
	re.Equal(uint64(1130), mustWatermark(t, collector, 1, 7))
}

func TestColumnarSyncStorageErrorPutsBytesBack(t *testing.T) {
	re := require.New(t)
	namer := &fakeKeyspaceNamer{
		stateErrs: map[uint32]error{7: errors.New("etcd timeout")},
	}
	collector := newColumnarSyncCollector(namer)
	writer := registerCollector(collector)
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 20)))
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 100)))
	re.Empty(collector.Aggregate())
	re.Equal(uint64(80), collector.pendingBytes(7))

	namer.stateErrs = nil
	namer.states = map[uint32]keyspacepb.KeyspaceState{7: keyspacepb.KeyspaceState_ENABLED}
	namer.names = map[uint32]string{7: "ks"}
	re.Equal(uint64(80), recordBytes(t, collector.Aggregate(), "ks"))
}

func TestColumnarSyncNilKeyspaceManagerKeepsBytes(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(nil)
	writer := registerCollector(collector)
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 2)))
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 14)))
	re.Empty(collector.Aggregate())
	re.Equal(uint64(12), collector.pendingBytes(7))
}

func TestColumnarSyncTermEndClearsWatermarkAndNextTermBaselines(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(enabledNamer(7))
	writer := registerCollector(collector)
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 100)))
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 140)))
	re.Equal(uint64(40), collector.pendingBytes(7))

	finishColumnarSyncTerm(writer)
	re.Zero(collector.pendingBytes(7))
	_, ok := collector.watermarkBytes(1, 7)
	re.False(ok)
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 999)))
	re.Zero(collector.pendingBytes(7))

	ensureColumnarSyncCollector(writer, enabledNamer(7))
	re.Same(collector, writer.GetCollectors()[columnarSyncCollectorCategory])
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 999)))
	re.Empty(collector.Aggregate())
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1010)))
	re.Equal(uint64(11), recordBytes(t, collector.Aggregate(), "ks_7"))
}

func TestColumnarSyncFlushTimestampIsTheNextMinute(t *testing.T) {
	re := require.New(t)
	now := time.Unix(1_700_000_001, 0)
	got := columnarSyncFlushTimestamp(now)
	re.Zero(got % 60)
	re.Equal(now.Truncate(time.Minute).Add(time.Minute).Unix(), got)
	re.Equal(int64(1_700_000_100), columnarSyncFlushTimestamp(time.Unix(1_700_000_040, 0)))
}

func TestColumnarSyncPutBackDoesNotCrossPDLeaderTerm(t *testing.T) {
	re := require.New(t)
	namer := &fakeKeyspaceNamer{
		states:   map[uint32]keyspacepb.KeyspaceState{7: keyspacepb.KeyspaceState_ENABLED},
		nameErrs: map[uint32]error{7: errors.New("storage unavailable")},
	}
	collector := newColumnarSyncCollector(namer)
	writer := registerCollector(collector)
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1000)))
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1100)))
	re.Equal(uint64(100), collector.pendingBytes(7))

	entered := make(chan struct{})
	release := make(chan struct{})
	namer.onName = func(uint32) {
		close(entered)
		<-release
	}
	done := make(chan []map[string]any, 1)
	go func() {
		done <- collector.Aggregate()
	}()
	<-entered
	collector.clearTerm()
	collector.beginTerm()
	close(release)

	re.Empty(<-done)
	re.Zero(collector.pendingBytes(7))
}

func TestColumnarSyncForgetStoreDropsWatermarkAndKeepsPending(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(enabledNamer(7))
	writer := registerCollector(collector)
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1000)))
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 1100)))
	HandleColumnarSyncReport(writer, 2, 10, columnarReport(columnarStat(7, 50)))
	re.Equal(uint64(100), collector.pendingBytes(7))

	forgetColumnarSyncStore(writer, 1)
	_, ok := collector.watermarkBytes(1, 7)
	re.False(ok)
	re.Equal(uint64(50), mustWatermark(t, collector, 2, 7))
	re.Equal(uint64(100), collector.pendingBytes(7))

	// The same ID is a new store. This report only sets a baseline.
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 5000)))
	re.Equal(uint64(100), recordBytes(t, collector.Aggregate(), "ks_7"))
	re.Equal(uint64(5000), mustWatermark(t, collector, 1, 7))
	re.Equal(uint64(50), mustWatermark(t, collector, 2, 7))
}

func TestColumnarSyncReusesCollectorAcrossCampaigns(t *testing.T) {
	re := require.New(t)
	writer := &metering.Writer{}
	ensureColumnarSyncCollector(writer, enabledNamer(7))
	first := writer.GetCollectors()[columnarSyncCollectorCategory].(*columnarSyncCollector)
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 40)))
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 55)))

	ensureColumnarSyncCollector(writer, enabledNamer(7))
	second := writer.GetCollectors()[columnarSyncCollectorCategory].(*columnarSyncCollector)
	re.Same(first, second)
	re.Zero(second.pendingBytes(7))
	_, ok := second.watermarkBytes(1, 7)
	re.False(ok)

	// Replacing the category is the loss the registration path avoids.
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 15)))
	HandleColumnarSyncReport(writer, 1, 10, columnarReport(columnarStat(7, 30)))
	replacement := newColumnarSyncCollector(enabledNamer(7))
	writer.RegisterCollector(replacement)
	re.NotSame(first, writer.GetCollectors()[columnarSyncCollectorCategory])
	re.Empty(replacement.Aggregate())
	re.Equal(uint64(15), first.pendingBytes(7))
}

type fakeKeyspaceNamer struct {
	states    map[uint32]keyspacepb.KeyspaceState
	names     map[uint32]string
	absent    map[uint32]bool
	stateErrs map[uint32]error
	nameErrs  map[uint32]error
	onName    func(uint32)
}

func (f *fakeKeyspaceNamer) GetKeyspaceStateByID(id uint32) (keyspacepb.KeyspaceState, error) {
	if err := f.stateErrs[id]; err != nil {
		return keyspacepb.KeyspaceState_DISABLED, err
	}
	if f.absent[id] {
		return keyspacepb.KeyspaceState_DISABLED, errs.ErrKeyspaceNotFound
	}
	state, ok := f.states[id]
	if !ok {
		return keyspacepb.KeyspaceState_DISABLED, errs.ErrKeyspaceNotFound
	}
	return state, nil
}

func (f *fakeKeyspaceNamer) GetKeyspaceNameByID(id uint32) (string, error) {
	if f.onName != nil {
		f.onName(id)
	}
	if err := f.nameErrs[id]; err != nil {
		return "", err
	}
	name := f.names[id]
	if name == "" {
		return "", errors.New("missing keyspace name")
	}
	return name, nil
}

func enabledNamer(ids ...uint32) *fakeKeyspaceNamer {
	namer := &fakeKeyspaceNamer{
		states: make(map[uint32]keyspacepb.KeyspaceState, len(ids)),
		names:  make(map[uint32]string, len(ids)),
	}
	for _, id := range ids {
		namer.states[id] = keyspacepb.KeyspaceState_ENABLED
		namer.names[id] = "ks_" + itoa(id)
	}
	return namer
}

func itoa(id uint32) string {
	if id == 0 {
		return "0"
	}
	var buf [10]byte
	i := len(buf)
	for id > 0 {
		i--
		buf[i] = byte('0' + id%10)
		id /= 10
	}
	return string(buf[i:])
}

func registerCollector(collector *columnarSyncCollector) *metering.Writer {
	writer := &metering.Writer{}
	writer.RegisterCollector(collector)
	return writer
}

func columnarReport(stats ...*pdpb.ColumnarSyncStat) *pdpb.ColumnarSyncReport {
	return &pdpb.ColumnarSyncReport{Stats: stats}
}

func columnarStat(id uint32, bytes uint64) *pdpb.ColumnarSyncStat {
	return &pdpb.ColumnarSyncStat{KeyspaceId: id, ColumnWriteBytes: bytes}
}

func mustWatermark(t *testing.T, collector *columnarSyncCollector, storeID uint64, keyspaceID uint32) uint64 {
	t.Helper()
	bytes, ok := collector.watermarkBytes(storeID, keyspaceID)
	require.True(t, ok)
	return bytes
}

func mustTracked(t *testing.T, collector *columnarSyncCollector, storeID uint64) uint32 {
	t.Helper()
	collector.mu.Lock()
	defer collector.mu.Unlock()
	start, ok := collector.tracked[storeID]
	require.True(t, ok)
	return start
}

func recordBytesOrZero(records []map[string]any, name string) uint64 {
	for _, record := range records {
		if record[metering.DataClusterIDField] != name {
			continue
		}
		value, ok := record[columnarSyncBytesField].(common.MeteringValue)
		if !ok {
			return 0
		}
		return value.Value
	}
	return 0
}

func recordBytes(t *testing.T, records []map[string]any, name string) uint64 {
	t.Helper()
	for _, record := range records {
		if record[metering.DataClusterIDField] != name {
			continue
		}
		value, ok := record[columnarSyncBytesField].(common.MeteringValue)
		require.True(t, ok)
		require.Equal(t, metering.UnitBytes, value.Unit)
		return value.Value
	}
	require.Failf(t, "missing metering record", "keyspace %s", name)
	return 0
}
