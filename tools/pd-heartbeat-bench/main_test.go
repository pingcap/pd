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

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/pingcap/kvproto/pkg/eraftpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	pdHttp "github.com/tikv/pd/client/http"
	"github.com/tikv/pd/pkg/codec"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/statistics"
	statutils "github.com/tikv/pd/pkg/statistics/utils"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/tools/pd-heartbeat-bench/config"
	"github.com/tikv/pd/tools/pd-heartbeat-bench/metrics"
)

func testWorkload(t *testing.T, n, replicas int, p config.WorkloadOptions) *workload {
	t.Helper()
	cfg := config.NewConfig()
	require.NoError(t, cfg.Parse(nil))
	cfg.RegionCount = n
	cfg.StoreCount = 4
	cfg.Replica = replicas
	cfg.WorkloadOptions = p
	ids := make(chan uint64, 1024)
	for i := uint64(100000); i < 101024; i++ {
		ids <- i
	}
	return newWorkload(cfg, &pdpb.RequestHeader{ClusterId: 1}, 100, 3, ids, metrics.New(prometheus.NewRegistry()), time.Unix(1000, 0))
}
func takeHeartbeat(w *workload, store uint64) *heartbeat {
	reply := make(chan *heartbeat, 1)
	w.stores[store].waiter = reply
	w.dispatch(store)
	select {
	case p := <-reply:
		w.metrics.InFlight.Add(-1)
		return p
	default:
		w.stores[store].waiter = nil
		return nil
	}
}
func drainHeartbeats(w *workload) []*heartbeat {
	var result []*heartbeat
	for store := uint64(1); store < uint64(len(w.stores)); store++ {
		for {
			p := takeHeartbeat(w, store)
			if p == nil {
				break
			}
			result = append(result, p)
		}
	}
	return result
}
func controlFor(r *regionState) *pdpb.RegionHeartbeatResponse {
	return &pdpb.RegionHeartbeatResponse{RegionId: r.meta.Id, RegionEpoch: r.meta.RegionEpoch, TargetPeer: r.leader}
}

func TestInitialKeyRanges(t *testing.T) {
	for _, n := range []int{1, 2, 3, 100} {
		w := testWorkload(t, n, 3, config.WorkloadOptions{})
		require.Empty(t, w.regions[0].meta.StartKey)
		require.Empty(t, w.regions[n-1].meta.EndKey)
		for i := range n - 1 {
			require.Equal(t, w.regions[i].meta.EndKey, w.regions[i+1].meta.StartKey)
			require.Negative(t, bytes.Compare(w.regions[i].meta.StartKey, w.regions[i].meta.EndKey))
		}
		if n >= 3 {
			start := codec.EncodeKeyspaceBoundary(codec.TxnKeyspaceModePrefix, 0)
			end := codec.EncodeKeyspaceBoundary(codec.TxnKeyspaceModePrefix, 1)
			require.Equal(t, start[:], w.regions[n-2].meta.StartKey)
			require.Equal(t, end[:], w.regions[n-2].meta.EndKey)
		}
	}
}

func TestIdleWakeAndCompleteInventory(t *testing.T) {
	w := testWorkload(t, 60, 3, config.WorkloadOptions{})
	require.NoError(t, w.step(context.Background(), 60, preloading))
	initial := drainHeartbeats(w)
	require.Len(t, initial, 60)
	var count uint32
	var used uint64
	for id := uint64(1); id < uint64(len(w.stores)); id++ {
		s := w.storeHeartbeat(id)
		count += s.RegionCount
		used += s.UsedSize
		require.Zero(t, s.BytesRead)
	}
	require.Equal(t, uint32(180), count)
	require.Equal(t, uint64(180)*uint64(w.cfg.RegionSize), used)
	require.NoError(t, w.step(context.Background(), 100, preloading))
	require.Empty(t, drainHeartbeats(w))
	w.wake(0)
	p := takeHeartbeat(w, w.regions[0].leader.StoreId)
	require.NotNil(t, p)
	require.Zero(t, p.request.BytesRead)
	require.NoError(t, w.step(context.Background(), 160, preloading))
	packets := drainHeartbeats(w)
	require.Len(t, packets, 1)
	require.Zero(t, packets[0].request.BytesRead)
	require.Equal(t, uint64(1100), packets[0].request.Interval.StartTimestamp)
	require.Equal(t, uint64(1160), packets[0].request.Interval.EndTimestamp)
	require.NoError(t, w.step(context.Background(), 360, preloading))
	// Other idle regions still refresh, even though they have never been awakened.
	require.Len(t, drainHeartbeats(w), 59)
}

func TestFlowIntervalsAndLeaderTransfer(t *testing.T) {
	const read = uint64(32768)
	const write = uint64(65536)
	w := testWorkload(t, 1, 3, config.WorkloadOptions{ReportRatio: 1, HotReadRatio: 1, HotWriteRatio: 1, ReadBytes: read, WriteBytes: write})
	require.NoError(t, w.step(context.Background(), 20, preloading))
	var totalRead, totalWrite uint64
	for id := uint64(1); id < uint64(len(w.stores)); id++ {
		stats := w.storeHeartbeat(id)
		require.Equal(t, uint64(20), stats.Interval.EndTimestamp-stats.Interval.StartTimestamp)
		totalRead += stats.BytesRead
		totalWrite += stats.BytesWritten
	}
	require.Equal(t, 20*read, totalRead)
	require.Equal(t, 20*write*3, totalWrite)
	r := &w.regions[0]
	old := r.leader.StoreId
	require.True(t, w.transfer(0, r.meta.Peers[1]))
	require.NoError(t, w.step(context.Background(), 40, preloading))
	require.Zero(t, w.storeHeartbeat(old).BytesRead)
	require.Equal(t, 20*read, w.storeHeartbeat(r.leader.StoreId).BytesRead)
	// Moving the leader does not make the hot region cold.
	require.Equal(t, read, r.readRate)
	require.NoError(t, w.step(context.Background(), 45, preloading))
	require.Equal(t, 5*read, w.storeHeartbeat(r.leader.StoreId).BytesRead)
}

func TestPeerLifecycleJointConsensusAndImmutableSnapshots(t *testing.T) {
	w := testWorkload(t, 1, 2, config.WorkloadOptions{ReportRatio: 1})
	r := &w.regions[0]
	oldSnapshot := w.heartbeat(0).request
	target := uint64(1)
	for contains := true; contains; {
		contains = false
		for _, p := range r.meta.Peers {
			if p.StoreId == target {
				target++
				contains = true
				break
			}
		}
	}
	learner := &metapb.Peer{Id: 9999, StoreId: target}
	add := controlFor(r)
	add.ChangePeer = &pdpb.ChangePeer{Peer: learner, ChangeType: eraftpb.ConfChangeType_AddLearnerNode}
	require.NoError(t, w.control(add))
	require.Len(t, r.meta.Peers, 3)
	require.NotNil(t, r.pending)
	require.Equal(t, uint64(3), r.meta.RegionEpoch.ConfVer)
	require.Equal(t, uint32(1), w.storeHeartbeat(target).ReceivingSnapCount)
	require.Len(t, oldSnapshot.Region.Peers, 2)
	require.Equal(t, uint64(2), oldSnapshot.Region.RegionEpoch.ConfVer)
	require.NoError(t, w.control(add))
	require.Len(t, r.meta.Peers, 3) // repeated old command is stale
	require.NoError(t, w.step(context.Background(), peerDelay, preloading))
	require.Nil(t, r.pending)
	require.Equal(t, uint32(0), w.storeHeartbeat(target).ReceivingSnapCount)
	oldPeer := r.meta.Peers[1]
	require.True(t, w.transfer(0, oldPeer))
	enter := controlFor(r)
	enter.ChangePeerV2 = &pdpb.ChangePeerV2{Changes: []*pdpb.ChangePeer{
		{Peer: learner, ChangeType: eraftpb.ConfChangeType_AddNode},
		{Peer: oldPeer, ChangeType: eraftpb.ConfChangeType_AddLearnerNode},
	}}
	require.NoError(t, w.control(enter))
	roles := map[uint64]metapb.PeerRole{}
	for _, p := range r.meta.Peers {
		roles[p.Id] = p.Role
	}
	require.Equal(t, metapb.PeerRole_IncomingVoter, roles[learner.Id])
	require.Equal(t, metapb.PeerRole_DemotingVoter, roles[oldPeer.Id])
	require.Equal(t, metapb.PeerRole_DemotingVoter, r.leader.Role)
	jointEpoch := r.meta.RegionEpoch.ConfVer
	rejectedLeave := controlFor(r)
	rejectedLeave.ChangePeerV2 = &pdpb.ChangePeerV2{}
	require.NoError(t, w.control(rejectedLeave))
	require.Equal(t, jointEpoch, r.meta.RegionEpoch.ConfVer)
	// Synthetic peer moves cannot overlap joint consensus.
	profile := w.profile
	profile.PeerRate = 10
	w.setProfile(profile, 0, false)
	require.NoError(t, w.step(context.Background(), w.now+1, measuring))
	require.Nil(t, r.pending)
	require.Len(t, r.meta.Peers, 3)
	require.True(t, w.transfer(0, learner))
	leave := controlFor(r)
	leave.ChangePeerV2 = &pdpb.ChangePeerV2{}
	require.NoError(t, w.control(leave))
	remove := controlFor(r)
	remove.ChangePeer = &pdpb.ChangePeer{Peer: oldPeer, ChangeType: eraftpb.ConfChangeType_RemoveNode}
	require.NoError(t, w.control(remove))
	require.Len(t, r.meta.Peers, 2)
	require.Equal(t, uint64(8), r.meta.RegionEpoch.ConfVer)
}

func TestSingleReplicaSyntheticMoveAndLeaderUpdates(t *testing.T) {
	w := testWorkload(t, 1, 1, config.WorkloadOptions{ReportRatio: 1, LeaderRate: 10})
	require.NoError(t, w.step(context.Background(), 1, measuring))
	require.Equal(t, uint64(1), w.regions[0].term)
	p := w.profile
	p.LeaderRate = 0
	p.PeerRate = 1
	w.setProfile(p, 0, false)
	require.NoError(t, w.step(context.Background(), 2, measuring))
	r := &w.regions[0]
	require.NotNil(t, r.pending)
	oldLeader := r.leader.Id
	require.NoError(t, w.step(context.Background(), 7, preloading))
	require.Nil(t, r.pending)
	require.Len(t, r.meta.Peers, 2)
	require.NoError(t, w.step(context.Background(), 8, preloading))
	require.Len(t, r.meta.Peers, 1)
	require.NotEqual(t, oldLeader, r.leader.Id)
	require.Equal(t, r.meta.Peers[0].Id, r.leader.Id)
	var count uint32
	for id := uint64(1); id < uint64(len(w.stores)); id++ {
		count += w.storeHeartbeat(id).RegionCount
	}
	require.Equal(t, uint32(1), count)
}

func TestBackpressurePreservesEveryHeartbeat(t *testing.T) {
	const rate = uint64(65536)
	w := testWorkload(t, 1, 3, config.WorkloadOptions{HotReadRatio: 1, HotWriteRatio: 1, ReadBytes: rate, WriteBytes: rate})
	r := &w.regions[0]
	first, second := r.leader, r.meta.Peers[1]
	w.now = 1
	w.wake(0)
	w.now = 2
	w.wake(0)
	w.now = 3
	require.True(t, w.transfer(0, second))
	w.now = 4
	w.wake(0)
	w.now = 5
	require.True(t, w.transfer(0, first))
	require.Equal(t, 5, w.queued)
	for _, expected := range []struct {
		store, leader, term, start, end, read, write, queries uint64
	}{
		{first.StoreId, first.Id, 1, 0, 1, rate, rate, rate / 128},
		{first.StoreId, first.Id, 1, 1, 2, rate, rate, rate / 128},
		{first.StoreId, first.Id, 3, 2, 5, rate, 3 * rate, rate / 128},
		{second.StoreId, second.Id, 2, 0, 3, 0, 3 * rate, 0},
		{second.StoreId, second.Id, 2, 3, 4, rate, rate, rate / 128},
	} {
		packet := takeHeartbeat(w, expected.store)
		require.NotNil(t, packet)
		heartbeat := packet.request
		require.Equal(t, expected.leader, heartbeat.Leader.Id)
		require.Equal(t, expected.term, heartbeat.Term)
		require.Equal(t, uint64(w.start.Unix())+expected.start, heartbeat.Interval.StartTimestamp)
		require.Equal(t, uint64(w.start.Unix())+expected.end, heartbeat.Interval.EndTimestamp)
		require.Equal(t, expected.read, heartbeat.BytesRead)
		require.Equal(t, expected.write, heartbeat.BytesWritten)
		require.Equal(t, expected.queries, heartbeat.QueryStats.Put)
		require.Equal(t, w.start.Add(time.Duration(expected.end)*time.Second), packet.due)
	}
	require.Zero(t, w.queued)
	require.Empty(t, drainHeartbeats(w))
}

func TestReadPeerReportsPreserveFullStoreFlow(t *testing.T) {
	w := testWorkload(t, 1, 1, config.WorkloadOptions{})
	cfg := w.cfg.Clone()
	cfg.RegionCount = 4000
	cfg.StoreCount = 1
	cfg.WorkloadOptions = config.WorkloadOptions{ReportRatio: 1, HotReadRatio: 1, ReadBytes: 32768}
	w = newWorkload(cfg, w.header, 100, 3, nil, metrics.New(prometheus.NewRegistry()), w.start)
	require.NoError(t, w.step(context.Background(), 20, preloading))
	stats := w.storeHeartbeat(1)
	require.Len(t, stats.PeerStats, 4000)
	require.Equal(t, uint64(4000*32768*20), stats.BytesRead)
	for _, p := range stats.PeerStats {
		require.Equal(t, uint64(32768*20), p.ReadBytes)
	}
}

func BenchmarkSteadyWorkload(b *testing.B) {
	cfg := config.NewConfig()
	if err := cfg.Parse(nil); err != nil {
		b.Fatal(err)
	}
	cfg.RegionCount = 1_000_000
	cfg.StoreCount = 1000
	cfg.WorkloadOptions = config.WorkloadOptions{ReportRatio: 0.1, HotReadRatio: 0.01, HotWriteRatio: 0.01, WakeRate: 100, LeaderRate: 100}
	w := newWorkload(cfg, &pdpb.RequestHeader{ClusterId: 1}, 10000, 3, nil, metrics.New(prometheus.NewRegistry()), time.Unix(1000, 0))
	replies := make([]chan *heartbeat, len(w.stores))
	for i := 1; i < len(replies); i++ {
		replies[i] = make(chan *heartbeat, 1)
	}
	drain := func() {
		for i := 1; i < len(w.stores); i++ {
			for w.stores[i].head != nil {
				w.stores[i].waiter = replies[i]
				w.dispatch(uint64(i))
				<-replies[i]
				w.metrics.InFlight.Add(-1)
			}
		}
	}
	if err := w.step(context.Background(), regionInterval, preloading); err != nil {
		b.Fatal(err)
	}
	drain()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := w.step(context.Background(), w.now+1, measuring); err != nil {
			b.Fatal(err)
		}
		drain()
	}
}

func TestTimedPhasesDurationCapAndDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := testWorkload(t, 2, 3, config.WorkloadOptions{})
		w.start = time.Now().Add(-time.Minute)
		w.cfg.Duration = typeutil.NewDuration(2 * time.Second)
		w.cfg.Phases = []config.Phase{
			{Duration: typeutil.NewDuration(time.Second), ReportRatio: 0.1},
			{Duration: typeutil.NewDuration(time.Second), ReportRatio: 0.2, WakeRatio: 1, PeerRate: 1},
			{Duration: typeutil.NewDuration(time.Hour), ReportRatio: 0.9},
		}
		opts := config.NewOptions(w.cfg)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		pulls := make(chan heartbeatPull, 4)
		workers := &sync.WaitGroup{}
		for id := uint64(1); id <= 4; id++ {
			workers.Go(func() {
				reply := make(chan *heartbeat, 1)
				for {
					select {
					case pulls <- heartbeatPull{id, reply}:
					case <-ctx.Done():
						return
					}
					select {
					case packet := <-reply:
						w.metrics.InFlight.Add(-1)
						w.metrics.Sent.Add(1)
						if packet.initial {
							w.metrics.InitialSent.Add(1)
						}
					case <-ctx.Done():
						return
					}
				}
			})
		}
		sent, ready := make(chan struct{}), make(chan struct{})
		var readyAt time.Time
		workers.Go(func() {
			<-sent
			// Model a slow readiness scan without consuming measured duration.
			time.Sleep(3 * time.Second)
			readyAt = time.Now()
			close(ready)
		})
		err := drive(ctx, w, opts, sent, ready, pulls, make(chan storePull), make(chan *pdpb.RegionHeartbeatResponse))
		require.NoError(t, err)
		require.NoError(t, ctx.Err())
		cancel()
		workers.Wait()
		require.GreaterOrEqual(t, time.Since(readyAt), 2*time.Second+time.Duration(peerDelay)*time.Second)
		require.Equal(t, 0.2, opts.Snapshot().ReportRatio)
		require.Zero(t, w.queued)
		require.Zero(t, w.metrics.InFlight.Load())
		for _, r := range w.regions {
			require.False(t, r.transitioning())
			require.Len(t, r.meta.Peers, w.cfg.Replica)
		}
	})
}

func TestHotPopulationMovesIndependentlyOfBackground(t *testing.T) {
	w := testWorkload(t, 1000, 3, config.WorkloadOptions{HotReadRatio: 0.1, ReadBytes: 32768})
	before := map[uint64]bool{}
	for i := range w.regions {
		r := &w.regions[i]
		if r.hotRead {
			before[r.meta.Id] = true
			require.True(t, w.awake(r))
			require.Equal(t, uint64(32768), r.readRate)
		}
	}
	p := w.profile
	p.HotSeed = 2
	w.setProfile(p, 0, true)
	changed := 0
	for i := range w.regions {
		r := &w.regions[i]
		if before[r.meta.Id] != r.hotRead {
			changed++
		}
	}
	require.Greater(t, changed, 100)
}

func TestStaleHeartbeatRejections(t *testing.T) {
	require.True(t, isStaleHeartbeat(&pdpb.Error{Type: pdpb.ErrorType_UNKNOWN, Message: "region is stale: region id:1 origin id:1"}))
	require.False(t, isStaleHeartbeat(nil))
	require.False(t, isStaleHeartbeat(&pdpb.Error{Type: pdpb.ErrorType_UNKNOWN, Message: "invalid cluster id"}))
	require.False(t, isStaleHeartbeat(&pdpb.Error{Type: pdpb.ErrorType_NOT_BOOTSTRAPPED, Message: "region is stale: invalid"}))
}

// scanPD exposes the same ordered inventory as BatchScanRegions, including its
// page limit, without hiding previous-run IDs behind a matching count.
type scanPD struct {
	pdpb.PDClient
	regions []*pdpb.Region
	calls   int
}

func (p *scanPD) BatchScanRegions(_ context.Context, req *pdpb.BatchScanRegionsRequest, _ ...grpc.CallOption) (*pdpb.BatchScanRegionsResponse, error) {
	p.calls++
	start := req.Ranges[0].StartKey
	first := 0
	for first < len(p.regions) && bytes.Compare(p.regions[first].Region.StartKey, start) < 0 {
		first++
	}
	last := min(first+int(req.Limit), len(p.regions))
	return &pdpb.BatchScanRegionsResponse{Regions: p.regions[first:last]}, nil
}

func TestPreloadRequiresCurrentInventory(t *testing.T) {
	w := testWorkload(t, 4100, 3, config.WorkloadOptions{})
	pd := &scanPD{}
	for _, r := range w.regions {
		pd.regions = append(pd.regions, &pdpb.Region{Region: r.meta})
	}
	check := func(expected bool) {
		t.Helper()
		ready, err := inventoryReady(context.Background(), pd, w.header, w.firstID, 3, len(w.regions), w.cfg.Replica)
		require.NoError(t, err)
		require.Equal(t, expected, ready)
	}
	check(true)
	require.Equal(t, 2, pd.calls)
	original := pd.regions[4096].Region
	old := *original
	old.Id = 1
	pd.regions[4096].Region = &old
	check(false) // Same count and ranges, but the second page still has an old ID.
	old = *original
	old.RegionEpoch = &metapb.RegionEpoch{Version: 2}
	check(false)
	pd.regions[4096].Region = original
	pd.regions = pd.regions[:len(pd.regions)-1]
	check(false)
}

func TestMetadataReportsUseTiKVSampling(t *testing.T) {
	const rate = uint64(65536)
	w := testWorkload(t, 1, 3, config.WorkloadOptions{HotWriteRatio: 1, WriteBytes: rate})
	cache := statistics.NewHotPeerCache(t.Context(), core.NewBasicCluster(), statutils.Write)
	var written uint64
	for second := uint64(1); second <= 9; second++ {
		w.now = int64(second)
		w.wake(0)
		packet := takeHeartbeat(w, w.regions[0].leader.StoreId)
		require.NotNil(t, packet)
		r := packet.request
		interval := r.Interval.EndTimestamp - r.Interval.StartTimestamp
		require.Equal(t, uint64(1), interval)
		require.Equal(t, uint64(w.start.Unix())+second, r.Interval.EndTimestamp)
		require.Equal(t, rate, r.BytesWritten)
		region := core.RegionFromHeartbeat(r, 0)
		loads := make([]float64, statutils.RegionStatCount)
		loads[statutils.RegionWriteBytes] = float64(r.BytesWritten)
		loads[statutils.RegionWriteKeys] = float64(r.KeysWritten)
		loads[statutils.RegionWriteQueryNum] = float64(r.QueryStats.GetPut())
		require.Empty(t, cache.CheckPeerFlow(region, r.Region.Peers, loads, interval))
		written += r.BytesWritten
	}
	require.Equal(t, uint64(9)*rate, written)
}

type deletingPD struct {
	pdHttp.Client
	delete func(context.Context) error
}

func (p deletingPD) DeleteOperators(ctx context.Context) error { return p.delete(ctx) }

func TestOperatorDeletionCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ticks := make(chan time.Time, 1)
	ticks <- time.Now()
	started := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- deleteOperators(ctx, deletingPD{delete: func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return fmt.Errorf("request failed: %w", ctx.Err())
		}}, ticks)
	}()
	<-started
	cancel()
	require.NoError(t, <-result)
	failure := errors.New("PD rejected request")
	ticks <- time.Now()
	require.ErrorIs(t, deleteOperators(context.Background(), deletingPD{delete: func(context.Context) error { return failure }}, ticks), failure)
}

func TestReadPeerSelectionMatchesFullSort(t *testing.T) {
	for _, count := range []int{2999, 3000, 4000, 4999, 5000, 5001, 10000} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			w := testWorkload(t, 1, 1, config.WorkloadOptions{})
			s := &w.stores[1]
			var candidates []readSample
			for i := range count {
				id, rate := uint64(i+1), uint64(8192+(i*17)%10000)
				s.reads[id] = &readPeer{rate: rate}
				s.readRate += rate
				candidates = append(candidates, readSample{region: id, bytes: rate * 10})
			}
			w.now = 10
			stats := w.storeHeartbeat(1)
			require.Equal(t, 10*s.readRate, stats.BytesRead)
			expected := candidates
			if count >= 5000 {
				selected := make(map[uint64]readSample)
				for dimension := range 5 {
					loads := func(sample readSample) uint64 {
						return [5]uint64{sample.bytes / 64, sample.bytes, sample.bytes / 128, 0, 0}[dimension]
					}
					slices.SortFunc(candidates, func(a, b readSample) int {
						if loads(a) > loads(b) {
							return -1
						}
						if loads(a) < loads(b) {
							return 1
						}
						if dimension < 3 && a.bytes != b.bytes {
							if a.bytes > b.bytes {
								return -1
							}
							return 1
						}
						if a.region < b.region {
							return -1
						}
						if a == b {
							return 0
						}
						return 1
					})
					for _, sample := range candidates[:1000] {
						selected[sample.region] = sample
					}
				}
				expected = nil
				for _, sample := range selected {
					expected = append(expected, sample)
				}
			}
			slices.SortFunc(expected, compareReadSamples)
			actual := make([]readSample, 0, len(stats.PeerStats))
			for _, peer := range stats.PeerStats {
				actual = append(actual, readSample{region: peer.RegionId, bytes: peer.ReadBytes})
			}
			slices.SortFunc(actual, compareReadSamples)
			require.Equal(t, expected, actual)
		})
	}
}

func TestReadPeerAdmissionUsesFixedTiKVThreshold(t *testing.T) {
	w := testWorkload(t, 1, 1, config.WorkloadOptions{HotReadRatio: 1, ReadBytes: 8192})
	store := w.regions[0].leader.StoreId
	w.now = 9
	require.Empty(t, w.storeHeartbeat(store).PeerStats)
	w.now = 20
	stats := w.storeHeartbeat(store)
	require.Len(t, stats.PeerStats, 1)
	require.Equal(t, uint64(11*8192), stats.PeerStats[0].ReadBytes)
}

func BenchmarkReadPeerReports(b *testing.B) {
	cfg := config.NewConfig()
	if err := cfg.Parse(nil); err != nil {
		b.Fatal(err)
	}
	cfg.RegionCount, cfg.StoreCount, cfg.Replica = 10000, 1, 1
	cfg.WorkloadOptions = config.WorkloadOptions{HotReadRatio: 1, ReadBytes: 32768}
	w := newWorkload(cfg, &pdpb.RequestHeader{}, 100, 3, nil, metrics.New(prometheus.NewRegistry()), time.Unix(1000, 0))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		w.now += 10
		w.storeHeartbeat(1)
	}
}

func TestFractionalEventRate(t *testing.T) {
	w := testWorkload(t, 1, 1, config.WorkloadOptions{WakeRate: 0.25})
	require.NoError(t, w.step(context.Background(), 7, measuring))
	require.Equal(t, 1.0, testutil.ToFloat64(w.metrics.Events.WithLabelValues("wake")))
	require.NoError(t, w.step(context.Background(), 8, measuring))
	require.Equal(t, 2.0, testutil.ToFloat64(w.metrics.Events.WithLabelValues("wake")))
}

func TestDrainCompletesJointExit(t *testing.T) {
	w := testWorkload(t, 1, 2, config.WorkloadOptions{})
	r := &w.regions[0]
	w.change(0, func(r *regionState) {
		cloneMeta(r)
		r.leader.Role = metapb.PeerRole_DemotingVoter
		r.meta.Peers[1].Role = metapb.PeerRole_IncomingVoter
	})
	progress := runProgress{stage: draining, transitions: []int{0}}
	require.False(t, progress.drained(w))
	newPeer := controlFor(r)
	newPeer.ChangePeer = &pdpb.ChangePeer{ChangeType: eraftpb.ConfChangeType_AddLearnerNode}
	require.False(t, w.continuesJoint(newPeer))
	transfer := controlFor(r)
	transfer.TransferLeader = &pdpb.TransferLeader{Peer: r.meta.Peers[1]}
	require.True(t, w.continuesJoint(transfer))
	require.NoError(t, w.control(transfer))
	leave := controlFor(r)
	leave.ChangePeerV2 = &pdpb.ChangePeerV2{}
	require.True(t, w.continuesJoint(leave))
	require.NoError(t, w.control(leave))
	require.False(t, r.joint())
	require.False(t, progress.drained(w)) // The final state still needs sending.
	drainHeartbeats(w)
	require.True(t, progress.drained(w))
	require.NoError(t, w.step(context.Background(), 600, draining))
	require.Zero(t, w.queued) // Periodic reports must not extend drain.
}
