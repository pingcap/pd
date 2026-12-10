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
	"cmp"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/pingcap/kvproto/pkg/eraftpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/codec"
	"github.com/tikv/pd/tools/pd-heartbeat-bench/config"
	"github.com/tikv/pd/tools/pd-heartbeat-bench/metrics"
)

const (
	regionInterval  = int64(60)
	idleInterval    = int64(300)
	peerDelay       = int64(5)
	hotPeerCapacity = 1000
	hotPeerMetrics  = 5
)

type regionState struct {
	// Published metadata is immutable: queued/in-flight requests may reference it.
	meta                                *metapb.Region
	leader                              *metapb.Peer
	term                                uint64
	size, keys                          uint64
	baseline, hotRead, hotWrite         bool
	initialStore                        uint64
	awakeUntil, nextHeartbeat, finishAt int64
	pending                             *metapb.Peer
	removeAfter                         uint64
	flowAt                              int64
	readRate, writeRate, writeBytes     uint64
	reports                             []peerReport
	registered                          bool
}

// peerReport follows the lifetime and sampling baseline of one local TiKV peer.
type peerReport struct {
	readBytes, logicalWriteBytes                    uint64
	lastReadBytes, lastWrittenBytes, lastWriteBytes uint64
	lastReport                                      int64
}

type readPeer struct {
	rate, bytes uint64
	at          int64
}
type storeState struct {
	regions                                    uint32
	sending, receiving                         uint32
	used                                       uint64
	readRate, writeRate, readBytes, writeBytes uint64
	logicalWriteRate, logicalWriteBytes        uint64
	flowAt, lastHeartbeat                      int64
	reads                                      map[uint64]*readPeer
	head, tail                                 *heartbeat
	waiter                                     chan *heartbeat
}

type timedEvent struct {
	region int
	kind   uint8
	at     int64
}

const (
	reportEvent uint8 = iota
	sleepEvent
	finishEvent
)

type heartbeat struct {
	request *pdpb.RegionHeartbeatRequest
	due     time.Time
	initial bool
	next    *heartbeat
}
type heartbeatPull struct {
	store uint64
	reply chan *heartbeat
}
type storePull struct {
	store uint64
	reply chan *pdpb.StoreStats
}

// workload has a single owner. Network workers exchange immutable snapshots.
type workload struct {
	cfg               *config.Config
	header            *pdpb.RequestHeader
	regions           []regionState
	stores            []storeState
	firstID, idStride uint64
	rng               *rand.Rand
	now               int64
	start             time.Time
	wheel             [idleInterval + 1][]timedEvent
	profile           config.WorkloadOptions
	budgets           [4]float64
	ids               <-chan uint64
	metrics           *metrics.Metrics
	queued            int
}

func newWorkload(cfg *config.Config, h *pdpb.RequestHeader, firstID, version uint64, ids <-chan uint64, m *metrics.Metrics, start time.Time) *workload {
	w := &workload{cfg: cfg, header: h, firstID: firstID, idStride: uint64(cfg.Replica + 1), rng: rand.New(rand.NewPCG(cfg.RandomSeed, cfg.RandomSeed^0x9e3779b97f4a7c15)), start: start, ids: ids, metrics: m}
	w.regions = make([]regionState, cfg.RegionCount)
	w.stores = make([]storeState, cfg.StoreCount+1)
	for i := 1; i < len(w.stores); i++ {
		w.stores[i].reads = make(map[uint64]*readPeer)
	}
	keyspaceStart := codec.EncodeKeyspaceBoundary(codec.TxnKeyspaceModePrefix, 0)
	keyspaceEnd := codec.EncodeKeyspaceBoundary(codec.TxnKeyspaceModePrefix, 1)
	// IDs occupy a reserved block; the arithmetic index avoids a million-entry map.
	for i := range w.regions {
		id := firstID + uint64(i)*w.idStride
		meta := &metapb.Region{Id: id, StartKey: codec.EncodeBytes(codec.GenerateTableKey(int64(i))), EndKey: codec.EncodeBytes(codec.GenerateTableKey(int64(i + 1))), RegionEpoch: &metapb.RegionEpoch{Version: version, ConfVer: 2}}
		// Reserve the last two ranges for default APIv2 keyspace boundaries;
		// otherwise PD's labeler immediately asks to split the final range.
		if cfg.RegionCount >= 3 {
			switch i {
			case cfg.RegionCount - 3:
				meta.EndKey = keyspaceStart[:]
			case cfg.RegionCount - 2:
				meta.StartKey, meta.EndKey = keyspaceStart[:], keyspaceEnd[:]
			case cfg.RegionCount - 1:
				meta.StartKey = keyspaceEnd[:]
			}
		}
		if i == 0 {
			meta.StartKey = nil
		}
		if i == cfg.RegionCount-1 {
			meta.EndKey = nil
		}
		for j := range cfg.Replica {
			store := uint64(w.rng.IntN(cfg.StoreCount) + 1)
			for slices.ContainsFunc(meta.Peers, func(p *metapb.Peer) bool { return p.StoreId == store }) {
				store = uint64(w.rng.IntN(cfg.StoreCount) + 1)
			}
			meta.Peers = append(meta.Peers, &metapb.Peer{Id: id + uint64(j) + 1, StoreId: store})
		}
		r := &w.regions[i]
		*r = regionState{meta: meta, leader: meta.Peers[0], term: 1, size: uint64(cfg.RegionSize), keys: cfg.RegionKeys, initialStore: meta.Peers[0].StoreId, nextHeartbeat: -1, reports: make([]peerReport, len(meta.Peers))}
		w.contribute(r, true)
		w.schedule(i, reportEvent, 1+int64(w.hash(i, 0)%uint64(regionInterval)))
	}
	w.setProfile(cfg.WorkloadOptions, 0, false)
	return w
}

func (w *workload) hash(index int, salt uint64) uint64 {
	x := uint64(index) ^ w.cfg.RandomSeed ^ salt
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
func (w *workload) selected(i int, salt uint64, ratio float64) bool {
	return float64(w.hash(i, salt)>>11)/float64(uint64(1)<<53) < ratio
}
func (w *workload) index(id uint64) (int, bool) {
	if id < w.firstID || (id-w.firstID)%w.idStride != 0 {
		return 0, false
	}
	i := (id - w.firstID) / w.idStride
	return int(i), i < uint64(len(w.regions))
}
func (w *workload) schedule(i int, kind uint8, at int64) {
	r := &w.regions[i]
	switch kind {
	case reportEvent:
		if r.nextHeartbeat == at {
			return
		}
		r.nextHeartbeat = at
	case sleepEvent:
		if r.awakeUntil == at {
			return
		}
		r.awakeUntil = at
	case finishEvent:
		if r.finishAt == at {
			return
		}
		r.finishAt = at
	}
	w.wheel[at%int64(len(w.wheel))] = append(w.wheel[at%int64(len(w.wheel))], timedEvent{i, kind, at})
}

func (r *regionState) leaderReport() *peerReport {
	for i, p := range r.meta.Peers {
		if p.Id == r.leader.Id {
			return &r.reports[i]
		}
	}
	panic("region leader is not a peer")
}
func (r *regionState) advance(now int64) {
	dt := uint64(now - r.flowAt)
	if dt > 0 {
		report := r.leaderReport()
		report.readBytes += dt * r.readRate
		report.logicalWriteBytes += dt * r.writeRate
		r.writeBytes += dt * r.writeRate
		r.flowAt = now
	}
}
func (s *storeState) advance(now int64) {
	dt := uint64(now - s.flowAt)
	s.readBytes += dt * s.readRate
	s.writeBytes += dt * s.writeRate
	s.logicalWriteBytes += dt * s.logicalWriteRate
	s.flowAt = now
}
func (w *workload) contribute(r *regionState, add bool) {
	for _, p := range r.meta.Peers {
		s := &w.stores[p.StoreId]
		s.advance(w.now)
		if add {
			s.regions++
			s.used += r.size
			s.writeRate += r.writeRate
		} else {
			s.regions--
			s.used -= r.size
			s.writeRate -= r.writeRate
		}
	}
	s := &w.stores[r.leader.StoreId]
	s.advance(w.now)
	p := s.reads[r.meta.Id]
	if p == nil && r.readRate > 0 {
		p = &readPeer{at: w.now}
		s.reads[r.meta.Id] = p
	}
	if p != nil {
		p.bytes += uint64(w.now-p.at) * p.rate
		p.at = w.now
		if add {
			p.rate += r.readRate
		} else {
			p.rate -= r.readRate
		}
	}
	if add {
		s.readRate += r.readRate
		s.logicalWriteRate += r.writeRate
	} else {
		s.readRate -= r.readRate
		s.logicalWriteRate -= r.writeRate
	}
	if r.pending != nil {
		target := &w.stores[r.pending.StoreId]
		if add {
			s.sending++
			target.receiving++
		} else {
			s.sending--
			target.receiving--
		}
	}
}
func (w *workload) rates(r *regionState) {
	r.readRate = 0
	r.writeRate = 0
	if !w.awake(r) {
		return
	}
	if r.hotRead {
		r.readRate = w.profile.ReadBytes
		if r.readRate == 0 {
			r.readRate = 16 * 1024
		}
	}
	if r.hotWrite {
		r.writeRate = w.profile.WriteBytes
		if r.writeRate == 0 {
			r.writeRate = 16 * 1024
		}
	}
}
func (w *workload) awake(r *regionState) bool {
	return r.baseline || r.hotRead || r.hotWrite || r.awakeUntil > w.now || r.pending != nil || r.removeAfter != 0
}
func (w *workload) change(i int, fn func(*regionState)) {
	r := &w.regions[i]
	r.advance(w.now)
	w.contribute(r, false)
	fn(r)
	w.rates(r)
	w.contribute(r, true)
}
func (w *workload) setProfile(p config.WorkloadOptions, burst float64, report bool) {
	w.profile = p
	w.budgets = [4]float64{}
	for i := range w.regions {
		wasAwake := w.awake(&w.regions[i])
		w.change(i, func(r *regionState) {
			r.baseline = w.selected(i, 1, p.ReportRatio)
			r.hotRead = w.selected(i, 2^(p.HotSeed*0xd6e8feb86659fd93), p.HotReadRatio)
			r.hotWrite = w.selected(i, 3^(p.HotSeed*0xd6e8feb86659fd93), p.HotWriteRatio)
			if p.HotReadRatio == 0 && p.HotWriteRatio == 0 && p.FlowUpdateRatio > 0 {
				hot := w.selected(i, 2, p.FlowUpdateRatio) && r.initialStore <= uint64(p.HotStoreCount)
				r.hotRead = hot
				r.hotWrite = hot
			}
		})
		if report && w.selected(i, 4, burst) {
			w.wake(i)
		} else if report && !wasAwake && w.awake(&w.regions[i]) {
			w.awaken(i)
		}
	}
}
func (w *workload) wake(i int) {
	w.change(i, func(*regionState) { w.schedule(i, sleepEvent, w.now+regionInterval) })
	w.awaken(i)
	w.metrics.Events.WithLabelValues("wake").Inc()
}
func (w *workload) awaken(i int) {
	if w.regions[i].nextHeartbeat > w.now+regionInterval {
		w.schedule(i, reportEvent, w.now+regionInterval)
	}
	w.enqueue(i)
}
func (w *workload) enqueue(i int) {
	w.metrics.Planned.Add(1)
	packet := w.heartbeat(i)
	s := &w.stores[packet.request.Leader.StoreId]
	if s.tail == nil {
		s.head = packet
	} else {
		s.tail.next = packet
	}
	s.tail = packet
	w.queued++
	w.dispatch(packet.request.Leader.StoreId)
}
func (w *workload) dispatch(store uint64) {
	s := &w.stores[store]
	if s.waiter == nil || s.head == nil {
		return
	}
	packet := s.head
	s.head = packet.next
	packet.next = nil
	if s.head == nil {
		s.tail = nil
	}
	w.queued--
	w.metrics.InFlight.Add(1)
	s.waiter <- packet
	s.waiter = nil
}
func (w *workload) heartbeat(i int) *heartbeat {
	r := &w.regions[i]
	r.advance(w.now)
	report := r.leaderReport()
	request := &pdpb.RegionHeartbeatRequest{
		Header: w.header, Region: r.meta, Leader: r.leader, Term: r.term,
		ApproximateSize: r.size, ApproximateKeys: r.keys,
		Interval:  &pdpb.TimeInterval{StartTimestamp: uint64(w.start.Unix() + report.lastReport), EndTimestamp: uint64(w.start.Unix() + w.now)},
		BytesRead: report.readBytes - report.lastReadBytes, BytesWritten: r.writeBytes - report.lastWrittenBytes,
		KeysRead: report.readBytes/64 - report.lastReadBytes/64, KeysWritten: r.writeBytes/64 - report.lastWrittenBytes/64,
		QueryStats: &pdpb.QueryStats{Get: report.readBytes/128 - report.lastReadBytes/128, Put: report.logicalWriteBytes/128 - report.lastWriteBytes/128},
	}
	// TiKV advances the local peer's baseline whenever it generates a report,
	// including short intervals that PD may discard from its hot cache.
	report.lastReadBytes, report.lastWrittenBytes = report.readBytes, r.writeBytes
	report.lastWriteBytes, report.lastReport = report.logicalWriteBytes, w.now
	if r.pending != nil {
		request.PendingPeers = []*metapb.Peer{r.pending}
	}
	packet := &heartbeat{request: request, due: w.start.Add(time.Duration(w.now) * time.Second), initial: !r.registered}
	r.registered = true
	return packet
}
func (w *workload) storeHeartbeat(id uint64) *pdpb.StoreStats {
	s := &w.stores[id]
	s.advance(w.now)
	stats := &pdpb.StoreStats{StoreId: id, Capacity: uint64(w.cfg.StoreCapacity), UsedSize: s.used, Available: uint64(w.cfg.StoreCapacity) - min(uint64(w.cfg.StoreCapacity), s.used), RegionCount: s.regions, SendingSnapCount: s.sending, ReceivingSnapCount: s.receiving,
		BytesRead: s.readBytes, BytesWritten: s.writeBytes, KeysRead: s.readBytes / 64, KeysWritten: s.writeBytes / 64,
		QueryStats: &pdpb.QueryStats{Get: s.readBytes / 128, Put: s.logicalWriteBytes / 128},
		Interval:   &pdpb.TimeInterval{StartTimestamp: uint64(w.start.Unix() + s.lastHeartbeat), EndTimestamp: uint64(w.start.Unix() + w.now)}}
	var candidates []readSample
	if len(s.reads) > 0 {
		candidates = make([]readSample, 0, min(len(s.reads), hotPeerMetrics*hotPeerCapacity))
	}
	var rankings *[2]readSamples
	bounded := false
	for region, p := range s.reads {
		p.bytes += uint64(w.now-p.at) * p.rate
		p.at = w.now
		// TiKV applies fixed ten-second admission thresholds. With this
		// profile's proportional keys/queries and zero CPU, bytes suffice.
		if p.bytes >= 8*1024*10 {
			sample := readSample{region: region, bytes: p.bytes}
			if !bounded {
				candidates = append(candidates, sample)
				if len(candidates) == hotPeerMetrics*hotPeerCapacity {
					// Byte order is a valid common TopN for proportional keys
					// and queries. Both zero-CPU rankings use region ID order.
					rankings = new([2]readSamples)
					rankings[1].byRegion = true
					for dim := range rankings {
						rankings[dim].values = make([]readSample, 0, hotPeerCapacity)
						for _, candidate := range candidates {
							rankings[dim].retain(candidate)
						}
					}
					candidates = candidates[:0]
					bounded = true
				}
			} else {
				for dim := range rankings {
					rankings[dim].retain(sample)
				}
			}
		}
		p.bytes = 0
		if p.rate == 0 {
			delete(s.reads, region)
		}
	}
	if bounded {
		seen := make(map[uint64]struct{}, hotPeerCapacity)
		for dim := range rankings {
			for _, sample := range rankings[dim].values {
				if _, ok := seen[sample.region]; !ok {
					seen[sample.region] = struct{}{}
					candidates = append(candidates, sample)
				}
			}
		}
	}
	// TiKV leaves ties and output order unspecified; use region IDs for
	// reproducible ties and sort only the bounded selection.
	if bounded {
		slices.SortFunc(candidates, compareReadSamples)
	}
	stats.PeerStats = make([]*pdpb.PeerStat, 0, len(candidates))
	for _, sample := range candidates {
		stats.PeerStats = append(stats.PeerStats, sample.peerStat())
	}
	s.readBytes = 0
	s.writeBytes = 0
	s.logicalWriteBytes = 0
	s.lastHeartbeat = w.now
	return stats
}

// readSamples keeps the worst retained sample at the heap root.
type readSample struct{ region, bytes uint64 }
type readSamples struct {
	values   []readSample
	byRegion bool
}

func (s readSample) peerStat() *pdpb.PeerStat {
	return &pdpb.PeerStat{RegionId: s.region, ReadBytes: s.bytes, ReadKeys: s.bytes / 64, QueryStats: &pdpb.QueryStats{Get: s.bytes / 128}}
}

func compareReadSamples(a, b readSample) int {
	if n := cmp.Compare(b.bytes, a.bytes); n != 0 {
		return n
	}
	return cmp.Compare(a.region, b.region)
}
func (s *readSamples) compare(a, b readSample) int {
	if !s.byRegion {
		if n := cmp.Compare(b.bytes, a.bytes); n != 0 {
			return n
		}
	}
	return cmp.Compare(a.region, b.region)
}
func (s *readSamples) retain(sample readSample) {
	if len(s.values) < hotPeerCapacity {
		s.values = append(s.values, sample)
		if len(s.values) == hotPeerCapacity {
			heap.Init(s)
		}
	} else if s.compare(sample, s.values[0]) < 0 {
		s.values[0] = sample
		heap.Fix(s, 0)
	}
}
func (s *readSamples) Len() int           { return len(s.values) }
func (s *readSamples) Less(i, j int) bool { return s.compare(s.values[i], s.values[j]) > 0 }
func (s *readSamples) Swap(i, j int)      { s.values[i], s.values[j] = s.values[j], s.values[i] }
func (s *readSamples) Push(v any)         { s.values = append(s.values, v.(readSample)) }
func (s *readSamples) Pop() any {
	last := len(s.values) - 1
	v := s.values[last]
	s.values = s.values[:last]
	return v
}

func (r *regionState) joint() bool {
	return slices.ContainsFunc(r.meta.Peers, func(p *metapb.Peer) bool {
		return p.Role == metapb.PeerRole_IncomingVoter || p.Role == metapb.PeerRole_DemotingVoter
	})
}

func (r *regionState) transitioning() bool {
	return r.pending != nil || r.removeAfter != 0 || r.joint()
}

// During drain, only leadership transfer and joint exit may continue an accepted
// joint transition. Snapshot completion and injected moves use finish events.
func (w *workload) continuesJoint(resp *pdpb.RegionHeartbeatResponse) bool {
	i, ok := w.index(resp.RegionId)
	return ok && w.regions[i].joint() && resp.ChangePeer == nil &&
		(resp.ChangePeerV2 == nil || len(resp.ChangePeerV2.Changes) == 0) &&
		resp.Merge == nil && resp.SplitRegion == nil && resp.SwitchWitnesses == nil
}

func cloneMeta(r *regionState) {
	meta := *r.meta
	epoch := *r.meta.RegionEpoch
	meta.RegionEpoch = &epoch
	meta.Peers = make([]*metapb.Peer, len(r.meta.Peers))
	for i, p := range r.meta.Peers {
		peer := *p
		meta.Peers[i] = &peer
		if peer.Id == r.leader.Id {
			r.leader = &peer
		}
		if r.pending != nil && peer.Id == r.pending.Id {
			r.pending = &peer
		}
	}
	r.meta = &meta
}
func (w *workload) transfer(i int, to *metapb.Peer) bool {
	r := &w.regions[i]
	for _, p := range r.meta.Peers {
		if p.Id == to.GetId() && p.StoreId == to.GetStoreId() && (p.Role == metapb.PeerRole_Voter || p.Role == metapb.PeerRole_IncomingVoter) && (r.pending == nil || r.pending.Id != p.Id) && p.Id != r.leader.Id {
			w.change(i, func(r *regionState) { r.leader = p; r.term++; w.schedule(i, sleepEvent, w.now+regionInterval) })
			w.awaken(i)
			w.metrics.Events.WithLabelValues("leader").Inc()
			return true
		}
	}
	return false
}
func (w *workload) applyPeer(i int, cp *pdpb.ChangePeer) error {
	r := &w.regions[i]
	peer := cp.GetPeer()
	if peer.GetId() == 0 || peer.GetStoreId() == 0 || peer.GetStoreId() >= uint64(len(w.stores)) || peer.GetIsWitness() {
		return fmt.Errorf("unsupported peer target %v", peer)
	}
	existing := -1
	for j, p := range r.meta.Peers {
		if p.Id == peer.Id {
			existing = j
		} else if p.StoreId == peer.StoreId {
			return fmt.Errorf("conflicting peer on store %d", peer.StoreId)
		}
	}
	if existing < 0 && cp.ChangeType == eraftpb.ConfChangeType_RemoveNode {
		return nil
	}
	if existing >= 0 && r.meta.Peers[existing].StoreId != peer.StoreId {
		return fmt.Errorf("peer %d changed store", peer.Id)
	}
	switch cp.ChangeType {
	case eraftpb.ConfChangeType_AddNode, eraftpb.ConfChangeType_AddLearnerNode:
		role := metapb.PeerRole_Voter
		if cp.ChangeType == eraftpb.ConfChangeType_AddLearnerNode {
			role = metapb.PeerRole_Learner
		}
		if existing >= 0 {
			old := r.meta.Peers[existing].Role
			if old == role {
				return nil
			}
			if r.pending != nil || r.leader.Id == peer.Id {
				return nil
			}
		} else if r.pending != nil {
			return nil
		}
		w.change(i, func(r *regionState) {
			cloneMeta(r)
			if existing < 0 {
				p := *peer
				p.Role = role
				r.meta.Peers = append(r.meta.Peers, &p)
				r.reports = append(r.reports, peerReport{lastWrittenBytes: r.writeBytes})
				r.pending = &p
				w.schedule(i, finishEvent, w.now+peerDelay)
			} else {
				r.meta.Peers[existing].Role = role
			}
			r.meta.RegionEpoch.ConfVer++
		})
	case eraftpb.ConfChangeType_RemoveNode:
		if r.leader.Id == peer.Id {
			return nil
		}
		w.change(i, func(r *regionState) {
			cloneMeta(r)
			r.meta.Peers = slices.Delete(r.meta.Peers, existing, existing+1)
			r.reports = slices.Delete(r.reports, existing, existing+1)
			r.meta.RegionEpoch.ConfVer++
			if r.pending != nil && r.pending.Id == peer.Id {
				r.pending = nil
				r.finishAt = 0
			}
		})
	default:
		return fmt.Errorf("unsupported conf change %s", cp.ChangeType)
	}
	w.wake(i)
	w.metrics.Events.WithLabelValues("peer").Inc()
	return nil
}
func (w *workload) control(resp *pdpb.RegionHeartbeatResponse) error {
	i, ok := w.index(resp.RegionId)
	if !ok {
		return nil
	}
	r := &w.regions[i]
	epoch := resp.GetRegionEpoch()
	if epoch == nil || epoch.Version != r.meta.RegionEpoch.Version || epoch.ConfVer != r.meta.RegionEpoch.ConfVer || (resp.TargetPeer != nil && resp.TargetPeer.Id != r.leader.Id) {
		w.metrics.Events.WithLabelValues("stale-control").Inc()
		return nil
	}
	if r.removeAfter != 0 {
		w.metrics.Events.WithLabelValues("busy-control").Inc()
		return nil
	}
	previousMeta, previousLeader := r.meta, r.leader.Id
	defer func() {
		if r.meta != previousMeta || r.leader.Id != previousLeader {
			w.metrics.Events.WithLabelValues("control").Inc()
		}
	}()
	if resp.Merge != nil || resp.SplitRegion != nil || resp.SwitchWitnesses != nil {
		return fmt.Errorf("unsupported split/merge/witness operator for region %d", resp.RegionId)
	}
	if resp.TransferLeader != nil {
		peers := resp.TransferLeader.Peers
		if len(peers) == 0 {
			peers = []*metapb.Peer{resp.TransferLeader.Peer}
		}
		for _, p := range peers {
			if w.transfer(i, p) {
				break
			}
		}
	}
	if resp.ChangePeer != nil {
		return w.applyPeer(i, resp.ChangePeer)
	}
	if cp := resp.ChangePeerV2; cp != nil {
		if len(cp.Changes) == 1 {
			return w.applyPeer(i, cp.Changes[0])
		}
		if r.pending != nil {
			return nil
		}
		roles := make(map[uint64]metapb.PeerRole, len(cp.Changes))
		for _, change := range cp.Changes {
			peer := change.GetPeer()
			found := false
			for _, existing := range r.meta.Peers {
				if existing.Id != peer.GetId() || existing.StoreId != peer.GetStoreId() {
					continue
				}
				found = true
				switch {
				case change.ChangeType == eraftpb.ConfChangeType_AddNode && existing.Role == metapb.PeerRole_Learner:
					roles[peer.Id] = metapb.PeerRole_IncomingVoter
				case change.ChangeType == eraftpb.ConfChangeType_AddLearnerNode && existing.Role == metapb.PeerRole_Voter:
					roles[peer.Id] = metapb.PeerRole_DemotingVoter
				default:
					return fmt.Errorf("invalid joint consensus change for peer %d", peer.Id)
				}
			}
			if !found {
				return fmt.Errorf("unknown joint consensus peer %d", peer.GetId())
			}
		}
		if len(cp.Changes) == 0 {
			// TiKV allows a demoting leader when entering joint state, but
			// rejects leaving it until leadership moves to an eligible voter.
			if r.leader.Role == metapb.PeerRole_DemotingVoter {
				w.metrics.Events.WithLabelValues("busy-control").Inc()
				return nil
			}
			for _, p := range r.meta.Peers {
				switch p.Role {
				case metapb.PeerRole_IncomingVoter:
					roles[p.Id] = metapb.PeerRole_Voter
				case metapb.PeerRole_DemotingVoter:
					roles[p.Id] = metapb.PeerRole_Learner
				}
			}
		}
		if len(roles) > 0 {
			w.change(i, func(r *regionState) {
				cloneMeta(r)
				for _, p := range r.meta.Peers {
					if role, ok := roles[p.Id]; ok {
						p.Role = role
						r.meta.RegionEpoch.ConfVer++
					}
				}
			})
			w.enqueue(i)
			w.metrics.Events.WithLabelValues("peer").Add(float64(len(roles)))
		}
	}
	return nil
}

func (w *workload) finish(i int) {
	r := &w.regions[i]
	if r.pending != nil {
		w.change(i, func(r *regionState) {
			if r.removeAfter != 0 {
				cloneMeta(r)
				r.pending.Role = metapb.PeerRole_Voter
				r.meta.RegionEpoch.ConfVer++
			}
			r.pending = nil
			r.finishAt = 0
		})
		if r.removeAfter != 0 {
			w.schedule(i, finishEvent, w.now+1)
		}
	} else if r.removeAfter != 0 {
		old := r.removeAfter
		r.removeAfter = 0
		if r.leader.Id == old {
			for _, p := range r.meta.Peers {
				if p.Id != old && w.transfer(i, p) {
					break
				}
			}
		}
		for _, p := range r.meta.Peers {
			if p.Id == old {
				if err := w.applyPeer(i, &pdpb.ChangePeer{Peer: p, ChangeType: eraftpb.ConfChangeType_RemoveNode}); err != nil {
					panic(err)
				}
				break
			}
		}
		r.finishAt = 0
	}
	w.enqueue(i)
}
func (w *workload) step(ctx context.Context, now int64, stage runStage) error {
	for w.now < now {
		w.now++
		slot := w.now % int64(len(w.wheel))
		events := w.wheel[slot]
		w.wheel[slot] = nil
		for _, e := range events {
			if e.at != w.now {
				w.wheel[slot] = append(w.wheel[slot], e)
				continue
			}
			r := &w.regions[e.region]
			switch e.kind {
			case reportEvent:
				if stage == draining || r.nextHeartbeat != e.at {
					continue
				}
				w.enqueue(e.region)
				interval := regionInterval
				if !w.awake(r) {
					interval = idleInterval
				}
				w.schedule(e.region, reportEvent, w.now+interval)
			case sleepEvent:
				if r.awakeUntil == e.at {
					w.change(e.region, func(r *regionState) { r.awakeUntil = 0 })
				}
			case finishEvent:
				if r.finishAt == e.at {
					w.finish(e.region)
				}
			}
		}
		if stage == measuring {
			if err := w.inject(ctx); err != nil {
				return err
			}
		}
	}
	w.metrics.Queued.Set(float64(w.queued))
	return nil
}
func (w *workload) inject(ctx context.Context) error {
	p := w.profile
	n := float64(len(w.regions))
	rates := [4]float64{p.WakeRate, p.LeaderRate + n*p.LeaderUpdateRatio/60, p.PeerRate + n*p.EpochUpdateRatio/60, n * p.SpaceUpdateRatio / 60}
	for kind, rate := range rates {
		w.budgets[kind] += rate
		attempts := uint64(w.budgets[kind])
		w.budgets[kind] -= float64(attempts)
		for count := range attempts {
			if count%1024 == 0 {
				select {
				case <-ctx.Done():
					return ctx.Err()
				default:
				}
			}
			i := w.rng.IntN(len(w.regions))
			r := &w.regions[i]
			switch kind {
			case 0:
				w.wake(i)
			case 1:
				if len(r.meta.Peers) > 1 {
					for _, p := range r.meta.Peers {
						if w.transfer(i, p) {
							break
						}
					}
				}
			case 2:
				if r.pending != nil || r.removeAfter != 0 || len(r.meta.Peers) >= w.cfg.StoreCount || slices.ContainsFunc(r.meta.Peers, func(p *metapb.Peer) bool {
					return p.Role == metapb.PeerRole_IncomingVoter || p.Role == metapb.PeerRole_DemotingVoter
				}) {
					continue
				}
				store := uint64(w.rng.IntN(w.cfg.StoreCount) + 1)
				for slices.ContainsFunc(r.meta.Peers, func(p *metapb.Peer) bool { return p.StoreId == store }) {
					store = uint64(w.rng.IntN(w.cfg.StoreCount) + 1)
				}
				var id uint64
				select {
				case id = <-w.ids:
				default:
					return errors.New("peer-rate exceeds ID allocation throughput")
				}
				old := r.meta.Peers[len(r.meta.Peers)-1].Id
				if err := w.applyPeer(i, &pdpb.ChangePeer{ChangeType: eraftpb.ConfChangeType_AddLearnerNode, Peer: &metapb.Peer{Id: id, StoreId: store}}); err != nil {
					return err
				}
				r.removeAfter = old
			case 3:
				w.change(i, func(r *regionState) {
					r.size = uint64(float64(w.cfg.RegionSize) * (0.9 + w.rng.Float64()*0.2))
					r.keys = uint64(float64(w.cfg.RegionKeys) * float64(r.size) / float64(w.cfg.RegionSize))
				})
				w.wake(i)
				w.metrics.Events.WithLabelValues("size").Inc()
			}
		}
	}
	return nil
}
