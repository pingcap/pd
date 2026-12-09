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
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/eraftpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	pdHttp "github.com/tikv/pd/client/http"
	"github.com/tikv/pd/pkg/codec"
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
	require.NoError(t, w.step(context.Background(), 60, false))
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
	require.NoError(t, w.step(context.Background(), 100, false))
	require.Empty(t, drainHeartbeats(w))
	w.wake(0)
	p := takeHeartbeat(w, w.regions[0].leader.StoreId)
	require.NotNil(t, p)
	require.Zero(t, p.request.BytesRead)
	require.NoError(t, w.step(context.Background(), 160, false))
	packets := drainHeartbeats(w)
	require.Len(t, packets, 1)
	require.Zero(t, packets[0].request.BytesRead)
	require.Equal(t, uint64(1100), packets[0].request.Interval.StartTimestamp)
	require.Equal(t, uint64(1160), packets[0].request.Interval.EndTimestamp)
	require.NoError(t, w.step(context.Background(), 360, false))
	// Other idle regions still refresh, even though they have never been awakened.
	require.Len(t, drainHeartbeats(w), 59)
}

func TestFlowIntervalsAndLeaderTransfer(t *testing.T) {
	const read = uint64(32768)
	const write = uint64(65536)
	w := testWorkload(t, 1, 3, config.WorkloadOptions{ReportRatio: 1, HotReadRatio: 1, HotWriteRatio: 1, ReadBytes: read, WriteBytes: write})
	require.NoError(t, w.step(context.Background(), 20, false))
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
	require.NoError(t, w.step(context.Background(), 40, false))
	require.Zero(t, w.storeHeartbeat(old).BytesRead)
	require.Equal(t, 20*read, w.storeHeartbeat(r.leader.StoreId).BytesRead)
	// Moving the leader does not make the hot region cold.
	require.Equal(t, read, r.readRate)
	require.NoError(t, w.step(context.Background(), 45, false))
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
	require.NoError(t, w.step(context.Background(), peerDelay, false))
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
	require.NoError(t, w.step(context.Background(), w.now+1, true))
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
	require.NoError(t, w.step(context.Background(), 1, true))
	require.Equal(t, uint64(1), w.regions[0].term)
	p := w.profile
	p.LeaderRate = 0
	p.PeerRate = 1
	w.setProfile(p, 0, false)
	require.NoError(t, w.step(context.Background(), 2, true))
	r := &w.regions[0]
	require.NotNil(t, r.pending)
	oldLeader := r.leader.Id
	require.NoError(t, w.step(context.Background(), 7, false))
	require.Nil(t, r.pending)
	require.Len(t, r.meta.Peers, 2)
	require.NoError(t, w.step(context.Background(), 8, false))
	require.Len(t, r.meta.Peers, 1)
	require.NotEqual(t, oldLeader, r.leader.Id)
	require.Equal(t, r.meta.Peers[0].Id, r.leader.Id)
	var count uint32
	for id := uint64(1); id < uint64(len(w.stores)); id++ {
		count += w.storeHeartbeat(id).RegionCount
	}
	require.Equal(t, uint32(1), count)
}

func TestBackpressureKeepsOneLatestStatePerRegion(t *testing.T) {
	w := testWorkload(t, 100, 3, config.WorkloadOptions{ReportRatio: 1})
	require.NoError(t, w.step(context.Background(), 60, false))
	require.Equal(t, 100, w.queued)
	r := &w.regions[0]
	for range 1000 {
		w.enqueue(0)
		for _, p := range r.meta.Peers {
			if w.transfer(0, p) {
				break
			}
		}
	}
	require.Equal(t, 100, w.queued)
	seen := map[int]bool{}
	for id := 1; id < len(w.stores); id++ {
		for i := w.stores[id].head; i >= 0; i = w.regions[i].next {
			require.False(t, seen[i])
			seen[i] = true
			require.Equal(t, uint64(id), w.regions[i].queuedStore)
		}
	}
	require.Len(t, seen, 100)
	packets := drainHeartbeats(w)
	require.Len(t, packets, 100)
	require.Zero(t, w.queued)
	for _, p := range packets {
		if p.request.Region.Id == r.meta.Id {
			require.Equal(t, r.leader.Id, p.request.Leader.Id)
			require.Equal(t, r.term, p.request.Term)
		}
	}
	require.Positive(t, w.metrics.Coalesced.Load())
}

func TestReadPeerReportsPreserveFullStoreFlow(t *testing.T) {
	w := testWorkload(t, 1, 1, config.WorkloadOptions{})
	cfg := w.cfg.Clone()
	cfg.RegionCount = 4000
	cfg.StoreCount = 1
	cfg.WorkloadOptions = config.WorkloadOptions{ReportRatio: 1, HotReadRatio: 1, ReadBytes: 32768}
	w = newWorkload(cfg, w.header, 100, 3, nil, metrics.New(prometheus.NewRegistry()), w.start)
	require.NoError(t, w.step(context.Background(), 20, false))
	stats := w.storeHeartbeat(1)
	require.Len(t, stats.PeerStats, hotPeerCapacity)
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
			for w.stores[i].head >= 0 {
				w.stores[i].waiter = replies[i]
				w.dispatch(uint64(i))
				<-replies[i]
				w.metrics.InFlight.Add(-1)
			}
		}
	}
	if err := w.step(context.Background(), regionInterval, false); err != nil {
		b.Fatal(err)
	}
	drain()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := w.step(context.Background(), w.now+1, true); err != nil {
			b.Fatal(err)
		}
		drain()
	}
}

type readyPD struct {
	pdHttp.Client
	count int
}

func (p readyPD) GetRegionStatusByKeyRange(context.Context, *pdHttp.KeyRange, bool) (*pdHttp.RegionStats, error) {
	return &pdHttp.RegionStats{Count: p.count}, nil
}

func TestTimedPhasesDurationCapAndDrain(t *testing.T) {
	w := testWorkload(t, 2, 3, config.WorkloadOptions{})
	w.start = time.Now().Add(-time.Minute)
	w.cfg.Duration = typeutil.NewDuration(2 * time.Second)
	w.cfg.Phases = []config.Phase{
		{Duration: typeutil.NewDuration(time.Second), WorkloadOptions: config.WorkloadOptions{ReportRatio: 0.1}},
		{Duration: typeutil.NewDuration(time.Second), WorkloadOptions: config.WorkloadOptions{ReportRatio: 0.2}, WakeRatio: 1},
		{Duration: typeutil.NewDuration(time.Hour), WorkloadOptions: config.WorkloadOptions{ReportRatio: 0.9}},
	}
	opts := config.NewOptions(w.cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pulls := make(chan heartbeatPull, 4)
	workers := &sync.WaitGroup{}
	for id := uint64(1); id <= 4; id++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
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
		}()
	}
	err := drive(ctx, w, opts, readyPD{count: 2}, pulls, make(chan storePull), make(chan *pdpb.RegionHeartbeatResponse))
	require.NoError(t, err)
	require.NoError(t, ctx.Err())
	cancel()
	workers.Wait()
	require.Equal(t, 0.2, opts.Snapshot().ReportRatio)
	require.Zero(t, w.queued)
	require.Zero(t, w.metrics.InFlight.Load())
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
