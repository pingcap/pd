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

func TestColumnarSyncAggregateSumsStoresAndDedupsReport(t *testing.T) {
	re := require.New(t)
	now := time.Unix(1_700_000_000, 0)
	collector := newColumnarSyncCollector(&fakeKeyspaceNamer{
		states: map[uint32]keyspacepb.KeyspaceState{
			7: keyspacepb.KeyspaceState_ENABLED,
			9: keyspacepb.KeyspaceState_ENABLED,
		},
		names: map[uint32]string{7: "ks_seven", 9: "ks_nine"},
	})
	collector.now = func() time.Time { return now }
	writer := &metering.Writer{}
	writer.RegisterCollector(collector)

	HandleColumnarSyncReport(writer, 1, columnarReport(1, columnarStat(7, 100), columnarStat(9, 50)))
	HandleColumnarSyncReport(writer, 2, columnarReport(2, columnarStat(7, 20)))
	// The same store and report is still inside the retention window.
	HandleColumnarSyncReport(writer, 1, columnarReport(1, columnarStat(7, 100), columnarStat(9, 50)))

	records := collector.Aggregate()
	re.Equal(uint64(120), recordBytes(t, records, "ks_seven"))
	re.Equal(uint64(50), recordBytes(t, records, "ks_nine"))
	re.Equal(metering.SourceNamePD, records[0][metering.DataSourceNameField])
	re.Equal(columnarSyncMeteringVersion, records[0][metering.DataVersionField])

	_, stillAccepted := collector.acceptedUntil(1, reportID(1))
	re.True(stillAccepted)
	// A retry after the flush uses the same id and must not add the bytes again.
	HandleColumnarSyncReport(writer, 1, columnarReport(1, columnarStat(7, 100), columnarStat(9, 50)))
	re.Empty(collector.Aggregate())
}

func TestColumnarSyncLateOldReportIsDeduped(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(enabledNamer(7))
	writer := &metering.Writer{}
	writer.RegisterCollector(collector)

	HandleColumnarSyncReport(writer, 1, columnarReport(1, columnarStat(7, 100)))
	HandleColumnarSyncReport(writer, 1, columnarReport(2, columnarStat(7, 20)))
	// Report 1 arrives after report 2. Remembering only the latest id would add it twice.
	HandleColumnarSyncReport(writer, 1, columnarReport(1, columnarStat(7, 100)))

	re.Equal(uint64(120), recordBytes(t, collector.Aggregate(), "ks"))
}

func TestColumnarSyncRetentionRefreshesFromLastSight(t *testing.T) {
	re := require.New(t)
	start := time.Unix(1_700_000_000, 0)
	now := start
	collector := newColumnarSyncCollector(enabledNamer(7))
	collector.now = func() time.Time { return now }
	writer := &metering.Writer{}
	writer.RegisterCollector(collector)

	HandleColumnarSyncReport(writer, 1, columnarReport(1, columnarStat(7, 100)))
	now = start.Add(columnarSyncReportRetention / 2)
	HandleColumnarSyncReport(writer, 1, columnarReport(1, columnarStat(7, 100)))
	expireAt, ok := collector.acceptedUntil(1, reportID(1))
	re.True(ok)
	re.Equal(now.Add(columnarSyncReportRetention), expireAt)

	// Still inside the refreshed window, so this is not a second add.
	now = now.Add(columnarSyncReportRetention / 2)
	HandleColumnarSyncReport(writer, 1, columnarReport(1, columnarStat(7, 100)))
	re.Equal(uint64(100), recordBytes(t, collector.Aggregate(), "ks"))

	// Quiet for the full retention after the last sight. The same id is charged
	// again. A replay that late is accepted; exactly-once across that gap is
	// not what this retention window provides.
	now = now.Add(columnarSyncReportRetention)
	HandleColumnarSyncReport(writer, 1, columnarReport(1, columnarStat(7, 100)))
	re.Equal(uint64(100), recordBytes(t, collector.Aggregate(), "ks"))
}

func TestColumnarSyncInvalidReportDoesNotFailOrRecord(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(enabledNamer(7))
	writer := &metering.Writer{}
	writer.RegisterCollector(collector)
	before := testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("invalid"))

	validID := reportID(1)
	HandleColumnarSyncReport(writer, 1, nil)
	HandleColumnarSyncReport(writer, 1, &pdpb.ColumnarSyncReport{ReportId: validID[:]})
	HandleColumnarSyncReport(writer, 1, &pdpb.ColumnarSyncReport{
		ReportId: make([]byte, columnarSyncReportIDLen),
		Stats:    []*pdpb.ColumnarSyncStat{columnarStat(7, 10)},
	})
	shortID := reportID(1)
	longID := reportID(1)
	HandleColumnarSyncReport(writer, 1, &pdpb.ColumnarSyncReport{
		ReportId: shortID[:15],
		Stats:    []*pdpb.ColumnarSyncStat{columnarStat(7, 10)},
	})
	HandleColumnarSyncReport(writer, 1, &pdpb.ColumnarSyncReport{
		ReportId: append(longID[:], 0),
		Stats:    []*pdpb.ColumnarSyncStat{columnarStat(7, 10)},
	})

	re.Equal(before+4, testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("invalid")))
	re.Empty(collector.Aggregate())
	// No writer, and a writer that never became leader, both ignore a valid snapshot.
	HandleColumnarSyncReport(nil, 1, columnarReport(1, columnarStat(7, 10)))
	HandleColumnarSyncReport(&metering.Writer{}, 1, columnarReport(1, columnarStat(7, 10)))
}

func TestColumnarSyncDuplicateKeyspaceInOneSnapshotIsSummed(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(enabledNamer(7))
	writer := &metering.Writer{}
	writer.RegisterCollector(collector)
	before := testutil.ToFloat64(columnarSyncDuplicateKeyspaceTotal)
	// One stat per keyspace is the expected snapshot. Repeats are counted and summed.

	HandleColumnarSyncReport(writer, 1, columnarReport(1,
		columnarStat(7, 40),
		columnarStat(7, 15),
		columnarStat(7, 5),
	))

	re.Equal(before+2, testutil.ToFloat64(columnarSyncDuplicateKeyspaceTotal))
	re.Equal(uint64(60), recordBytes(t, collector.Aggregate(), "ks"))
}

func TestColumnarSyncDropsDisabledMissingAndKeyspaceZero(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(&fakeKeyspaceNamer{
		states: map[uint32]keyspacepb.KeyspaceState{
			0:  keyspacepb.KeyspaceState_DISABLED,
			4:  keyspacepb.KeyspaceState_DISABLED,
			8:  keyspacepb.KeyspaceState_ENABLED,
			11: keyspacepb.KeyspaceState_TOMBSTONE,
		},
		names:  map[uint32]string{8: "ks_live"},
		absent: map[uint32]bool{15: true},
	})
	writer := &metering.Writer{}
	writer.RegisterCollector(collector)
	disabledBefore := testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("keyspace_disabled"))
	missingBefore := testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("keyspace_not_found"))
	inactiveBefore := testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("keyspace_inactive"))

	HandleColumnarSyncReport(writer, 1, columnarReport(1,
		columnarStat(0, 5),
		columnarStat(4, 7),
		columnarStat(8, 30),
		columnarStat(11, 9),
		columnarStat(15, 11),
	))
	records := collector.Aggregate()
	re.Equal(uint64(30), recordBytes(t, records, "ks_live"))
	re.Len(records, 1)
	re.Equal(disabledBefore+2, testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("keyspace_disabled")))
	re.Equal(missingBefore+1, testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("keyspace_not_found")))
	re.Equal(inactiveBefore+1, testutil.ToFloat64(columnarSyncRejectedTotal.WithLabelValues("keyspace_inactive")))
	re.Zero(collector.pendingBytes(0))
	re.Zero(collector.pendingBytes(15))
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
	HandleColumnarSyncReport(writer, 1, columnarReport(1, columnarStat(7, 100), columnarStat(9, 50)))

	records := collector.Aggregate()
	re.Equal(uint64(50), recordBytes(t, records, "ks_nine"))
	re.Equal(uint64(100), collector.pendingBytes(7))

	// Bytes accepted while the name lookup is in progress stay with the bytes
	// put back after that lookup fails. The next flush writes them together.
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
	HandleColumnarSyncReport(writer, 1, columnarReport(2, columnarStat(7, 30)))
	close(release)

	re.Empty(<-done)
	re.Equal(uint64(130), collector.pendingBytes(7))

	namer.onName = nil
	namer.nameErrs = nil
	namer.names[7] = "ks_seven"
	re.Equal(uint64(130), recordBytes(t, collector.Aggregate(), "ks_seven"))
	re.Zero(collector.pendingBytes(7))
}

func TestColumnarSyncStorageErrorPutsBytesBack(t *testing.T) {
	re := require.New(t)
	namer := &fakeKeyspaceNamer{
		stateErrs: map[uint32]error{7: errors.New("etcd timeout")},
	}
	collector := newColumnarSyncCollector(namer)
	HandleColumnarSyncReport(registerCollector(collector), 1, columnarReport(1, columnarStat(7, 80)))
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
	HandleColumnarSyncReport(registerCollector(collector), 1, columnarReport(1, columnarStat(7, 12)))
	re.Empty(collector.Aggregate())
	re.Equal(uint64(12), collector.pendingBytes(7))
}

func TestColumnarSyncReusesCollectorAcrossCampaigns(t *testing.T) {
	re := require.New(t)
	writer := &metering.Writer{}
	ensureColumnarSyncCollector(writer, enabledNamer(7))
	first := writer.GetCollectors()[columnarSyncCollectorCategory].(*columnarSyncCollector)
	HandleColumnarSyncReport(writer, 1, columnarReport(1, columnarStat(7, 40)))

	ensureColumnarSyncCollector(writer, enabledNamer(7))
	second := writer.GetCollectors()[columnarSyncCollectorCategory].(*columnarSyncCollector)
	re.Same(first, second)
	// A later campaign starts a new term. Stop publishes the previous term
	// before that campaign; beginTerm does not carry the old pending bytes.
	re.Zero(second.pendingBytes(7))
	_, stillAccepted := second.acceptedUntil(1, reportID(1))
	re.False(stillAccepted)

	// Replacing the category with a new collector is the loss this registration
	// path has to avoid. The new collector does not see the unflushed bytes.
	HandleColumnarSyncReport(writer, 1, columnarReport(2, columnarStat(7, 15)))
	replacement := newColumnarSyncCollector(enabledNamer(7))
	writer.RegisterCollector(replacement)
	re.NotSame(first, writer.GetCollectors()[columnarSyncCollectorCategory])
	re.Empty(replacement.Aggregate())
	re.Equal(uint64(15), first.pendingBytes(7))
}

func TestColumnarSyncTermEndClearsPendingAndNextTermStartsEmpty(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(enabledNamer(7))
	writer := registerCollector(collector)
	HandleColumnarSyncReport(writer, 1, columnarReport(1, columnarStat(7, 40)))
	re.Equal(uint64(40), collector.pendingBytes(7))

	finishColumnarSyncTerm(writer)
	re.Zero(collector.pendingBytes(7))
	_, ok := collector.acceptedUntil(1, reportID(1))
	re.False(ok)
	// Heartbeats after resign are ignored until the next term begins.
	HandleColumnarSyncReport(writer, 1, columnarReport(2, columnarStat(7, 999)))
	re.Zero(collector.pendingBytes(7))

	ensureColumnarSyncCollector(writer, enabledNamer(7))
	re.Same(collector, writer.GetCollectors()[columnarSyncCollectorCategory])
	// The same report id is new in the next term.
	HandleColumnarSyncReport(writer, 1, columnarReport(1, columnarStat(7, 40)))
	re.Equal(uint64(40), recordBytes(t, collector.Aggregate(), "ks"))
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
	HandleColumnarSyncReport(writer, 1, columnarReport(1, columnarStat(7, 100)))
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

func TestColumnarSyncLargeDeltaIsRecorded(t *testing.T) {
	re := require.New(t)
	collector := newColumnarSyncCollector(enabledNamer(7))
	HandleColumnarSyncReport(registerCollector(collector), 1, columnarReport(1, columnarStat(7, columnarSyncLargeDelta)))
	re.Equal(columnarSyncLargeDelta, recordBytes(t, collector.Aggregate(), "ks"))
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
		namer.names[id] = "ks"
	}
	return namer
}

func registerCollector(collector *columnarSyncCollector) *metering.Writer {
	writer := &metering.Writer{}
	writer.RegisterCollector(collector)
	return writer
}

func reportID(mark byte) [columnarSyncReportIDLen]byte {
	var id [columnarSyncReportIDLen]byte
	id[0] = mark
	if mark == 0 {
		id[1] = 1
	}
	return id
}

func columnarReport(mark byte, stats ...*pdpb.ColumnarSyncStat) *pdpb.ColumnarSyncReport {
	id := reportID(mark)
	return &pdpb.ColumnarSyncReport{ReportId: id[:], Stats: stats}
}

func columnarStat(id uint32, bytes uint64) *pdpb.ColumnarSyncStat {
	return &pdpb.ColumnarSyncStat{KeyspaceId: id, ColumnWriteBytes: bytes}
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
