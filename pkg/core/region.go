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

package core

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/docker/go-units"
	"github.com/gogo/protobuf/proto"
	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/replication_modepb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/slice"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/syncutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

const (
	randomRegionMaxRetry = 10
	// ScanRegionLimit is the default limit for the number of regions to scan in a region scan request.
	ScanRegionLimit = 1000
	// batchSearchSize is the default size for the number of IDs/keys/prevKeys to search in a batch.
	batchSearchSize = 128
	// CollectFactor is the factor to collect the count of region.
	CollectFactor = 0.9
	// MaxBatchSplitCount bounds per-region allocations and bookkeeping, including
	// requests with few peers whose encoded responses would allow more splits.
	// This is a work budget, independent of the TSO logical capacity.
	// ValidateBatchSplitRequest also applies a peer-dependent response size limit.
	MaxBatchSplitCount = 1 << 17
	// MaxBatchSplitResponseSize bounds the encoded response and the region/peer
	// ID work needed to construct it. Forwarding RPCs must accept this size.
	// It accommodates MaxBatchSplitCount splits with the default three peers,
	// even when every ID needs its maximum encoded width.
	// Clients must also configure a receive limit of at least this size. The Go
	// gRPC default and older PD forwarders may still limit responses to 4 MiB;
	// upgrade forwarding PD nodes before issuing larger batches through them.
	MaxBatchSplitResponseSize = 8 * units.MiB
)

// Derive fixed wire sizes once from generated messages. Validation only sizes
// the variable packed payload and length prefixes, without allocating slices.
var (
	batchSplitHeaderSize = (&pdpb.AskBatchSplitResponse{Header: &pdpb.ResponseHeader{ClusterId: math.MaxUint64}}).Size()
	splitRegionIDSize    = (&pdpb.SplitID{NewRegionId: math.MaxUint64}).Size()
	// A packed field consists of its tag, length prefix, and payload.
	splitPeerIDsTagSize = (&pdpb.SplitID{NewPeerIds: []uint64{math.MaxUint64}}).Size() - proto.SizeVarint(binary.MaxVarintLen64) - binary.MaxVarintLen64
	// An empty SplitID contributes only its tag and a zero-length prefix.
	splitEntryTagSize = (&pdpb.AskBatchSplitResponse{Ids: []*pdpb.SplitID{{}}}).Size() - proto.SizeVarint(0)
)

// ValidateBatchSplitRequest bounds response construction using the requested peer count.
func ValidateBatchSplitRequest(splitCount uint32, region *metapb.Region) error {
	if splitCount > MaxBatchSplitCount {
		return errors.Errorf("split count %d exceeds maximum %d", splitCount, MaxBatchSplitCount)
	}
	if splitCount == 0 {
		return nil
	}
	peers := len(region.GetPeers())
	if peers > MaxBatchSplitResponseSize/binary.MaxVarintLen64 {
		return errors.Errorf("split response exceeds maximum %d bytes", MaxBatchSplitResponseSize)
	}
	// IDs are unknown until allocation, so budget their maximum varint width.
	splitSize := splitRegionIDSize
	if peers > 0 {
		peerIDsSize := peers * binary.MaxVarintLen64
		splitSize += splitPeerIDsTagSize + proto.SizeVarint(uint64(peerIDsSize)) + peerIDsSize
	}
	entrySize := splitEntryTagSize + proto.SizeVarint(uint64(splitSize)) + splitSize
	if uint64(splitCount) > uint64((MaxBatchSplitResponseSize-batchSplitHeaderSize)/entrySize) {
		return errors.Errorf("split response exceeds maximum %d bytes", MaxBatchSplitResponseSize)
	}

	return nil
}

// errRegionIsStale is error info for region is stale.
func errRegionIsStale(region *metapb.Region, origin *metapb.Region) error {
	return errors.Errorf("region is stale: region %v origin %v", region, origin)
}

// RegionInfo records detail region info.
// the properties are Read-Only once created except buckets.
// the `buckets` could be modified by the request `report buckets` with greater version.
type RegionInfo struct {
	meta         *metapb.Region
	learners     []*metapb.Peer
	witnesses    []*metapb.Peer
	voters       []*metapb.Peer
	leader       *metapb.Peer
	downPeers    []*pdpb.PeerStats
	pendingPeers []*metapb.Peer
	term         uint64
	// cpuUsage is deprecated and will be removed in the future.
	// We should use `cpuStats` instead.
	cpuUsage                  uint64
	cpuStats                  *pdpb.CPUStats
	writtenBytes              uint64
	writtenKeys               uint64
	readBytes                 uint64
	readKeys                  uint64
	approximateSize           int64
	approximateKvSize         int64 // Unit: MiB
	approximateIAKvSize       int64 // Unit: MiB
	approximateColumnarKvSize int64 // Unit: MiB
	approximateKeys           int64
	interval                  *pdpb.TimeInterval
	replicationStatus         *replication_modepb.RegionReplicationStatus
	queryStats                *pdpb.QueryStats
	flowRoundDivisor          uint64
	// reportBuckets is not thread unsafe, it should be accessed by the request `report reportBuckets` with greater version.
	// todo: keep it compatible with previous design, we can remove it later.
	reportBuckets unsafe.Pointer
	// source is used to indicate region's source, such as Storage/Sync/Heartbeat.
	source RegionSource
	// ref is used to indicate the reference count of the region in root-tree and sub-tree.
	ref atomic.Int32
	// bucketMeta is used to store the bucket meta reported by tikv.
	bucketMeta *metapb.BucketMeta
}

// RegionSource is the source of region.
type RegionSource uint32

const (
	// Storage means this region's meta info might be stale.
	Storage RegionSource = iota
	// Sync means this region's meta info is relatively fresher.
	Sync
	// Heartbeat means this region's meta info is relatively fresher.
	Heartbeat
)

// LoadedFromStorage means this region's meta info loaded from storage.
func (r *RegionInfo) LoadedFromStorage() bool {
	return r.source == Storage
}

// LoadedFromSync means this region's meta info loaded from region syncer.
// Only used for test.
func (r *RegionInfo) LoadedFromSync() bool {
	return r.source == Sync
}

// IncRef increases the reference count.
func (r *RegionInfo) IncRef() {
	r.ref.Add(1)
}

// DecRef decreases the reference count.
func (r *RegionInfo) DecRef() {
	r.ref.Add(-1)
}

// GetRef returns the reference count.
func (r *RegionInfo) GetRef() int32 {
	return r.ref.Load()
}

// NewRegionInfo creates RegionInfo with region's meta and leader peer.
func NewRegionInfo(region *metapb.Region, leader *metapb.Peer, opts ...RegionCreateOption) *RegionInfo {
	regionInfo := &RegionInfo{
		meta:   region,
		leader: leader,
	}
	for _, opt := range opts {
		opt(regionInfo)
	}
	classifyVoterAndLearner(regionInfo)
	return regionInfo
}

// classifyVoterAndLearner sorts out voter and learner from peers into different slice.
func classifyVoterAndLearner(region *RegionInfo) {
	region.learners = make([]*metapb.Peer, 0, 1)
	region.voters = make([]*metapb.Peer, 0, len(region.meta.Peers))
	region.witnesses = make([]*metapb.Peer, 0, 1)
	for _, p := range region.meta.Peers {
		if IsLearner(p) {
			region.learners = append(region.learners, p)
		} else {
			region.voters = append(region.voters, p)
		}
		if IsWitness(p) {
			region.witnesses = append(region.witnesses, p)
		}
	}
	sort.Sort(peerSlice(region.learners))
	sort.Sort(peerSlice(region.voters))
	sort.Sort(peerSlice(region.witnesses))
}

// peersEqualTo returns true when the peers are not changed, which may caused by: the region leader not changed,
// peer transferred, new peer was created, learners changed, pendingPeers changed.
func (r *RegionInfo) peersEqualTo(region *RegionInfo) bool {
	return r.leader.GetId() == region.leader.GetId() &&
		SortedPeersEqual(r.GetVoters(), region.GetVoters()) &&
		SortedPeersEqual(r.GetLearners(), region.GetLearners()) &&
		SortedPeersEqual(r.GetWitnesses(), region.GetWitnesses()) &&
		SortedPeersEqual(r.GetPendingPeers(), region.GetPendingPeers())
}

// rangeEqualsTo returns true when the start_key and end_key are the same.
func (r *RegionInfo) rangeEqualsTo(region *RegionInfo) bool {
	return bytes.Equal(r.GetStartKey(), region.GetStartKey()) && bytes.Equal(r.GetEndKey(), region.GetEndKey())
}

const (
	// EmptyRegionApproximateSize is the region approximate size of an empty region
	// (heartbeat size <= 1MB).
	EmptyRegionApproximateSize = 1
	// EmptyRegionApproximateKeys is the approximate key count of an empty region.
	EmptyRegionApproximateKeys = 0
	// ImpossibleFlowSize is an impossible flow size (such as written_bytes, read_keys, etc.)
	// It may be caused by overflow, refer to https://github.com/tikv/pd/issues/3379.
	// They need to be filtered so as not to affect downstream.
	// (flow size >= 1024TB)
	ImpossibleFlowSize = 1 << 50
	// Only statistics within this interval limit are valid.
	statsReportMinInterval = 3      // 3s
	statsReportMaxInterval = 5 * 60 // 5min
	// InitClusterRegionThreshold is a threshold which represent a new cluster.
	InitClusterRegionThreshold = 100
)

// IsEmptyRegion returns whether a region has no meaningful data according to its approximate size and keys.
func IsEmptyRegion(size, keys int64) bool {
	return size <= EmptyRegionApproximateSize && keys == EmptyRegionApproximateKeys
}

// RegionHeartbeatResponse is the interface for region heartbeat response.
type RegionHeartbeatResponse interface {
	GetTargetPeer() *metapb.Peer
	GetRegionId() uint64
}

// RegionHeartbeatRequest is the interface for region heartbeat request.
type RegionHeartbeatRequest interface {
	GetTerm() uint64
	GetRegion() *metapb.Region
	GetLeader() *metapb.Peer
	GetDownPeers() []*pdpb.PeerStats
	GetPendingPeers() []*metapb.Peer
	GetBytesWritten() uint64
	GetKeysWritten() uint64
	GetBytesRead() uint64
	GetKeysRead() uint64
	GetInterval() *pdpb.TimeInterval
	GetQueryStats() *pdpb.QueryStats
	GetApproximateSize() uint64
	GetApproximateKeys() uint64
	GetBucketMeta() *metapb.BucketMeta
}

// RegionFromHeartbeat constructs a Region from region heartbeat.
func RegionFromHeartbeat(heartbeat RegionHeartbeatRequest, flowRoundDivisor uint64) *RegionInfo {
	// Convert unit to MB.
	// If region isn't empty and less than 1MB, use 1MB instead.
	// The size and keys of empty region will be corrected by the previous RegionInfo.
	regionSize := heartbeat.GetApproximateSize() / units.MiB
	if heartbeat.GetApproximateSize() > 0 && regionSize < EmptyRegionApproximateSize {
		regionSize = EmptyRegionApproximateSize
	}

	region := &RegionInfo{
		term:             heartbeat.GetTerm(),
		meta:             heartbeat.GetRegion(),
		leader:           heartbeat.GetLeader(),
		downPeers:        heartbeat.GetDownPeers(),
		pendingPeers:     heartbeat.GetPendingPeers(),
		writtenBytes:     heartbeat.GetBytesWritten(),
		writtenKeys:      heartbeat.GetKeysWritten(),
		readBytes:        heartbeat.GetBytesRead(),
		readKeys:         heartbeat.GetKeysRead(),
		approximateSize:  int64(regionSize),
		approximateKeys:  int64(heartbeat.GetApproximateKeys()),
		interval:         heartbeat.GetInterval(),
		queryStats:       heartbeat.GetQueryStats(),
		source:           Heartbeat,
		flowRoundDivisor: flowRoundDivisor,
		bucketMeta:       heartbeat.GetBucketMeta(),
	}

	// scheduling service doesn't need the following fields.
	if h, ok := heartbeat.(*pdpb.RegionHeartbeatRequest); ok {
		region.approximateKvSize = int64(h.GetApproximateKvSize() / units.MiB)
		region.approximateIAKvSize = int64(h.GetApproximateIaKvSize() / units.MiB)
		region.approximateColumnarKvSize = int64(h.GetApproximateColumnarKvSize() / units.MiB)
		region.replicationStatus = h.GetReplicationStatus()
		region.cpuStats = h.GetCpuStats()
		region.cpuUsage = h.CpuUsage
	}

	if region.writtenKeys >= ImpossibleFlowSize || region.writtenBytes >= ImpossibleFlowSize {
		region.writtenKeys = 0
		region.writtenBytes = 0
	}
	if region.readKeys >= ImpossibleFlowSize || region.readBytes >= ImpossibleFlowSize {
		region.readKeys = 0
		region.readBytes = 0
	}

	sort.Sort(peerStatsSlice(region.downPeers))
	sort.Sort(peerSlice(region.pendingPeers))

	classifyVoterAndLearner(region)
	return region
}

// Inherit inherits the buckets and region size from the parent region if bucket enabled.
// correct approximate size, keys and buckets by the previous size if here exists a reported RegionInfo.
// See https://github.com/tikv/tikv/issues/11114
func (r *RegionInfo) Inherit(origin *RegionInfo, bucketEnable bool) {
	// Background:
	// There are scenarios where TiKV reports size=0 and keys=0, which doesn't necessarily mean
	// the region is empty, but rather that the statistics haven't been calculated yet:
	//  1. After a leader transfer: When the new leader sends its first heartbeat, the statistics
	//     (keys/size) might not have been recalculated yet, so it returns 0.
	//  2. After an unsafe destroy range: Statistics are temporarily unavailable.
	//
	// To distinguish between "truly empty region" and "uninitialized statistics", TiKV uses:
	// - size=0, keys=0: Uninitialized (need to inherit from previous values)
	// - size=1, keys=0: Truly empty region
	// - size=1, keys>0 or size>1: Region has data
	// Ref: https://github.com/tikv/tikv/pull/19181
	if r.GetApproximateSize() == 0 {
		if origin != nil {
			r.approximateSize = origin.approximateSize
			r.approximateKeys = origin.approximateKeys
		} else {
			r.approximateSize = EmptyRegionApproximateSize
		}
	}
	if bucketEnable && origin != nil && atomic.LoadPointer(&r.reportBuckets) == nil {
		inherited := atomic.LoadPointer(&origin.reportBuckets)
		atomic.StorePointer(&r.reportBuckets, inherited)
	}
}

// Clone returns a copy of current regionInfo.
func (r *RegionInfo) Clone(opts ...RegionCreateOption) *RegionInfo {
	downPeers := make([]*pdpb.PeerStats, 0, len(r.downPeers))
	for _, peer := range r.downPeers {
		downPeers = append(downPeers, typeutil.DeepClone(peer, PeerStatsFactory))
	}
	pendingPeers := make([]*metapb.Peer, 0, len(r.pendingPeers))
	for _, peer := range r.pendingPeers {
		pendingPeers = append(pendingPeers, typeutil.DeepClone(peer, RegionPeerFactory))
	}

	region := &RegionInfo{
		term:                      r.term,
		meta:                      typeutil.DeepClone(r.meta, RegionFactory),
		leader:                    typeutil.DeepClone(r.leader, RegionPeerFactory),
		downPeers:                 downPeers,
		pendingPeers:              pendingPeers,
		cpuUsage:                  r.cpuUsage,
		cpuStats:                  typeutil.DeepClone(r.cpuStats, CPUStatsFactory),
		writtenBytes:              r.writtenBytes,
		writtenKeys:               r.writtenKeys,
		readBytes:                 r.readBytes,
		readKeys:                  r.readKeys,
		approximateSize:           r.approximateSize,
		approximateKvSize:         r.approximateKvSize,
		approximateIAKvSize:       r.approximateIAKvSize,
		approximateColumnarKvSize: r.approximateColumnarKvSize,
		approximateKeys:           r.approximateKeys,
		interval:                  typeutil.DeepClone(r.interval, TimeIntervalFactory),
		replicationStatus:         r.replicationStatus,
		reportBuckets:             atomic.LoadPointer(&r.reportBuckets),
		queryStats:                typeutil.DeepClone(r.queryStats, QueryStatsFactory),
		bucketMeta:                r.bucketMeta,
	}

	for _, opt := range opts {
		opt(region)
	}
	classifyVoterAndLearner(region)
	return region
}

// NeedMerge returns true if size is less than merge size and keys is less than mergeKeys.
func (r *RegionInfo) NeedMerge(mergeSize int64, mergeKeys int64) bool {
	return r.GetApproximateSize() <= mergeSize && r.GetApproximateKeys() <= mergeKeys
}

// IsOversized indicates whether the region is oversized.
func (r *RegionInfo) IsOversized(maxSize int64, maxKeys int64) bool {
	return r.GetApproximateSize() >= maxSize || r.GetApproximateKeys() >= maxKeys
}

// GetTerm returns the current term of the region
func (r *RegionInfo) GetTerm() uint64 {
	return r.term
}

// GetLearners returns the learners.
func (r *RegionInfo) GetLearners() []*metapb.Peer {
	return r.learners
}

// GetVoters returns the voters.
func (r *RegionInfo) GetVoters() []*metapb.Peer {
	return r.voters
}

// GetWitnesses returns the witnesses.
func (r *RegionInfo) GetWitnesses() []*metapb.Peer {
	return r.witnesses
}

// GetPeer returns the peer with specified peer id.
func (r *RegionInfo) GetPeer(peerID uint64) *metapb.Peer {
	for _, peer := range r.meta.GetPeers() {
		if peer.GetId() == peerID {
			return peer
		}
	}
	return nil
}

// Rule is the rule for balance range scheduler
type Rule int

const (
	// LeaderScatter scatter the leader of the region.
	LeaderScatter Rule = iota
	// PeerScatter scatter all the peers of the region.
	PeerScatter
	// LearnerScatter is the learner of the region.
	LearnerScatter
	// Unknown is the unknown rule of the region include witness.
	Unknown
)

// String returns the string value of the rule.
func (r *Rule) String() string {
	switch *r {
	case LeaderScatter:
		return "leader-scatter"
	case PeerScatter:
		return "peer-scatter"
	case LearnerScatter:
		return "learner-scatter"
	default:
		return "unknown"
	}
}

// NewRule creates a new rule.
func NewRule(rule string) Rule {
	switch rule {
	case "leader-scatter":
		return LeaderScatter
	case "peer-scatter":
		return PeerScatter
	case "learner-scatter":
		return LearnerScatter
	default:
		return Unknown
	}
}

// MarshalJSON returns the JSON encoding of rule.
func (r *Rule) MarshalJSON() ([]byte, error) {
	return []byte(`"` + r.String() + `"`), nil
}

// UnmarshalJSON parses the JSON-encoded data and stores the result in rule.
func (r *Rule) UnmarshalJSON(data []byte) error {
	s := string(data)
	switch s {
	case `"leader-scatter"`:
		*r = LeaderScatter
	case `"peer-scatter"`:
		*r = PeerScatter
	case `"learner-scatter"`:
		*r = LearnerScatter
	default:
		*r = Unknown
	}
	return nil
}

// GetDownPeer returns the down peer with specified peer id.
func (r *RegionInfo) GetDownPeer(peerID uint64) *metapb.Peer {
	for _, down := range r.downPeers {
		if down.GetPeer().GetId() == peerID {
			return down.GetPeer()
		}
	}
	return nil
}

// GetDownVoter returns the down voter with specified peer id.
func (r *RegionInfo) GetDownVoter(peerID uint64) *metapb.Peer {
	for _, down := range r.downPeers {
		if down.GetPeer().GetId() == peerID && !IsLearner(down.GetPeer()) {
			return down.GetPeer()
		}
	}
	return nil
}

// GetDownLearner returns the down learner with specified peer id.
func (r *RegionInfo) GetDownLearner(peerID uint64) *metapb.Peer {
	for _, down := range r.downPeers {
		if down.GetPeer().GetId() == peerID && IsLearner(down.GetPeer()) {
			return down.GetPeer()
		}
	}
	return nil
}

// GetPendingPeer returns the pending peer with specified peer id.
func (r *RegionInfo) GetPendingPeer(peerID uint64) *metapb.Peer {
	for _, peer := range r.pendingPeers {
		if peer.GetId() == peerID {
			return peer
		}
	}
	return nil
}

// GetPendingVoter returns the pending voter with specified peer id.
func (r *RegionInfo) GetPendingVoter(peerID uint64) *metapb.Peer {
	for _, peer := range r.pendingPeers {
		if peer.GetId() == peerID && !IsLearner(peer) {
			return peer
		}
	}
	return nil
}

// GetPendingLearner returns the pending learner peer with specified peer id.
func (r *RegionInfo) GetPendingLearner(peerID uint64) *metapb.Peer {
	for _, peer := range r.pendingPeers {
		if peer.GetId() == peerID && IsLearner(peer) {
			return peer
		}
	}
	return nil
}

// GetStorePeer returns the peer in specified store.
func (r *RegionInfo) GetStorePeer(storeID uint64) *metapb.Peer {
	for _, peer := range r.meta.GetPeers() {
		if peer.GetStoreId() == storeID {
			return peer
		}
	}
	return nil
}

// GetStoreVoter returns the voter in specified store.
func (r *RegionInfo) GetStoreVoter(storeID uint64) *metapb.Peer {
	for _, peer := range r.voters {
		if peer.GetStoreId() == storeID {
			return peer
		}
	}
	return nil
}

// GetStoreLearner returns the learner peer in specified store.
func (r *RegionInfo) GetStoreLearner(storeID uint64) *metapb.Peer {
	for _, peer := range r.learners {
		if peer.GetStoreId() == storeID {
			return peer
		}
	}
	return nil
}

// GetStoreWitness returns the witness peer in specified store.
func (r *RegionInfo) GetStoreWitness(storeID uint64) *metapb.Peer {
	for _, peer := range r.witnesses {
		if peer.GetStoreId() == storeID {
			return peer
		}
	}
	return nil
}

// GetStoreIDs returns a map indicate the region distributed.
func (r *RegionInfo) GetStoreIDs() map[uint64]struct{} {
	peers := r.meta.GetPeers()
	stores := make(map[uint64]struct{}, len(peers))
	for _, peer := range peers {
		stores[peer.GetStoreId()] = struct{}{}
	}
	return stores
}

// GetFollowers returns a map indicate the follow peers distributed.
func (r *RegionInfo) GetFollowers() map[uint64]*metapb.Peer {
	peers := r.GetVoters()
	followers := make(map[uint64]*metapb.Peer, len(peers))
	for _, peer := range peers {
		if r.leader == nil || r.leader.GetId() != peer.GetId() {
			followers[peer.GetStoreId()] = peer
		}
	}
	return followers
}

// GetNonWitnessVoters returns a map indicate the non-witness voter peers distributed.
func (r *RegionInfo) GetNonWitnessVoters() map[uint64]*metapb.Peer {
	peers := r.GetVoters()
	nonWitnesses := make(map[uint64]*metapb.Peer, len(peers))
	for _, peer := range peers {
		if !peer.IsWitness {
			nonWitnesses[peer.GetStoreId()] = peer
		}
	}
	return nonWitnesses
}

// GetDiffFollowers returns the followers which is not located in the same
// store as any other followers of the another specified region.
func (r *RegionInfo) GetDiffFollowers(other *RegionInfo) []*metapb.Peer {
	res := make([]*metapb.Peer, 0, len(r.meta.Peers))
	for _, p := range r.GetFollowers() {
		diff := true
		for _, o := range other.GetFollowers() {
			if p.GetStoreId() == o.GetStoreId() {
				diff = false
				break
			}
		}
		if diff {
			res = append(res, p)
		}
	}
	return res
}

// GetID returns the ID of the region.
func (r *RegionInfo) GetID() uint64 {
	return r.meta.GetId()
}

// GetMeta returns the meta information of the region.
func (r *RegionInfo) GetMeta() *metapb.Region {
	if r == nil {
		return nil
	}
	return r.meta
}

// GetStat returns the statistics of the region.
func (r *RegionInfo) GetStat() *pdpb.RegionStat {
	if r == nil {
		return nil
	}
	return &pdpb.RegionStat{
		BytesWritten: r.writtenBytes,
		BytesRead:    r.readBytes,
		KeysWritten:  r.writtenKeys,
		KeysRead:     r.readKeys,
	}
}

// UpdateBuckets sets the buckets of the region, only use by tests.
func (r *RegionInfo) UpdateBuckets(buckets, old *metapb.Buckets) bool {
	if buckets == nil {
		atomic.StorePointer(&r.reportBuckets, nil)
		return true
	}
	// only need to update bucket keys, versions.
	newBuckets := &metapb.Buckets{
		RegionId: buckets.GetRegionId(),
		Version:  buckets.GetVersion(),
		Keys:     buckets.GetKeys(),
	}
	return atomic.CompareAndSwapPointer(&r.reportBuckets, unsafe.Pointer(old), unsafe.Pointer(newBuckets))
}

// GetReportBuckets returns the buckets of the region, only use by tests.
func (r *RegionInfo) GetReportBuckets() *metapb.Buckets {
	return (*metapb.Buckets)(atomic.LoadPointer(&r.reportBuckets))
}

// CompareAndSetReportBuckets compares and sets the report buckets of the region.
func (r *RegionInfo) CompareAndSetReportBuckets(buckets *metapb.Buckets) bool {
	old := (*metapb.Buckets)(atomic.LoadPointer(&r.reportBuckets))
	// region should not update if the version of the buckets is less than the old one.
	if old != nil {
		reportVersion := buckets.GetVersion()
		if reportVersion < old.GetVersion() {
			versionStaleCounter.Inc()
			return true
		} else if reportVersion == old.GetVersion() {
			versionNotChangeCounter.Inc()
			return true
		}
	}
	failpoint.InjectCall("concurrentBucketHeartbeat")
	return atomic.CompareAndSwapPointer(&r.reportBuckets, unsafe.Pointer(old), unsafe.Pointer(buckets))
}

// GetBuckets returns the buckets of the region.
func (r *RegionInfo) GetBuckets() *metapb.Buckets {
	if r == nil {
		return nil
	}
	if meta := r.bucketMeta; meta != nil {
		return &metapb.Buckets{
			RegionId: r.GetID(),
			Version:  meta.GetVersion(),
			Keys:     meta.GetKeys(),
		}
	}
	buckets := atomic.LoadPointer(&r.reportBuckets)
	return (*metapb.Buckets)(buckets)
}

// GetStorePeerApproximateSize returns the approximate size of the peer on the specified store.
func (r *RegionInfo) GetStorePeerApproximateSize(storeID uint64) int64 {
	peer := r.GetStorePeer(storeID)
	if storeID != 0 && peer != nil && peer.IsWitness {
		return 0
	}
	return r.approximateSize
}

// GetApproximateSize returns the approximate size of the region.
func (r *RegionInfo) GetApproximateSize() int64 {
	return r.approximateSize
}

// GetStorePeerApproximateKeys returns the approximate keys of the peer on the specified store.
func (r *RegionInfo) GetStorePeerApproximateKeys(storeID uint64) int64 {
	peer := r.GetStorePeer(storeID)
	if storeID != 0 && peer != nil && peer.IsWitness {
		return 0
	}
	return r.approximateKeys
}

// GetApproximateKvSize returns the approximate kv size of the region.
func (r *RegionInfo) GetApproximateKvSize() int64 {
	return r.approximateKvSize
}

// GetApproximateIAKvSize returns the approximate IA row-based logical KV size in MiB.
func (r *RegionInfo) GetApproximateIAKvSize() int64 {
	return r.approximateIAKvSize
}

// GetApproximateColumnarKvSize returns the approximate columnar kv size of the region.
func (r *RegionInfo) GetApproximateColumnarKvSize() int64 {
	return r.approximateColumnarKvSize
}

// GetApproximateKeys returns the approximate keys of the region.
func (r *RegionInfo) GetApproximateKeys() int64 {
	return r.approximateKeys
}

// GetInterval returns the interval information of the region.
func (r *RegionInfo) GetInterval() *pdpb.TimeInterval {
	return r.interval
}

// GetDownPeers returns the down peers of the region.
func (r *RegionInfo) GetDownPeers() []*pdpb.PeerStats {
	return r.downPeers
}

// GetPendingPeers returns the pending peers of the region.
func (r *RegionInfo) GetPendingPeers() []*metapb.Peer {
	return r.pendingPeers
}

// GetCPUUsage returns the CPU usage of the region since the last heartbeat.
// The number range is [0, N * 100], where N is the number of CPU cores.
// This is kept for compatibility with the legacy region heartbeat cpu_usage field.
func (r *RegionInfo) GetCPUUsage() uint64 {
	return r.cpuUsage
}

// GetReadCPUUsage returns the region-level unified-read CPU usage reported in cpu_stats.
func (r *RegionInfo) GetReadCPUUsage() uint64 {
	if r.cpuStats == nil {
		return 0
	}
	return r.cpuStats.GetUnifiedRead()
}

// GetBytesRead returns the read bytes of the region.
func (r *RegionInfo) GetBytesRead() uint64 {
	return r.readBytes
}

// GetRoundBytesRead returns the read bytes of the region.
func (r *RegionInfo) GetRoundBytesRead() uint64 {
	if r.flowRoundDivisor == 0 {
		return r.readBytes
	}
	return ((r.readBytes + r.flowRoundDivisor/2) / r.flowRoundDivisor) * r.flowRoundDivisor
}

// GetBytesWritten returns the written bytes of the region.
func (r *RegionInfo) GetBytesWritten() uint64 {
	return r.writtenBytes
}

// GetRoundBytesWritten returns the written bytes of the region.
func (r *RegionInfo) GetRoundBytesWritten() uint64 {
	if r.flowRoundDivisor == 0 {
		return r.writtenBytes
	}
	return ((r.writtenBytes + r.flowRoundDivisor/2) / r.flowRoundDivisor) * r.flowRoundDivisor
}

// GetKeysWritten returns the written keys of the region.
func (r *RegionInfo) GetKeysWritten() uint64 {
	return r.writtenKeys
}

// GetKeysRead returns the read keys of the region.
func (r *RegionInfo) GetKeysRead() uint64 {
	return r.readKeys
}

// GetWriteRate returns the write rate of the region.
func (r *RegionInfo) GetWriteRate() (bytesRate, keysRate float64) {
	reportInterval := r.GetInterval()
	interval := reportInterval.GetEndTimestamp() - reportInterval.GetStartTimestamp()
	if interval >= statsReportMinInterval && interval <= statsReportMaxInterval {
		return float64(r.writtenBytes) / float64(interval), float64(r.writtenKeys) / float64(interval)
	}
	return 0, 0
}

// GetLeader returns the leader of the region.
func (r *RegionInfo) GetLeader() *metapb.Peer {
	return r.leader
}

// GetStartKey returns the start key of the region.
func (r *RegionInfo) GetStartKey() []byte {
	return r.meta.StartKey
}

// GetFlowRoundDivisor returns the flow round divisor of the region.
func (r *RegionInfo) GetFlowRoundDivisor() uint64 {
	return r.flowRoundDivisor
}

// GetEndKey returns the end key of the region.
func (r *RegionInfo) GetEndKey() []byte {
	return r.meta.EndKey
}

// GetPeers returns the peers of the region.
func (r *RegionInfo) GetPeers() []*metapb.Peer {
	return r.meta.GetPeers()
}

// GetRegionEpoch returns the region epoch of the region.
func (r *RegionInfo) GetRegionEpoch() *metapb.RegionEpoch {
	return r.meta.RegionEpoch
}

// GetReplicationStatus returns the region's replication status.
func (r *RegionInfo) GetReplicationStatus() *replication_modepb.RegionReplicationStatus {
	return r.replicationStatus
}

// IsFlashbackChanged returns true if flashback changes.
func (r *RegionInfo) IsFlashbackChanged(l *RegionInfo) bool {
	return r.meta.FlashbackStartTs != l.meta.FlashbackStartTs || r.meta.IsInFlashback != l.meta.IsInFlashback
}

func (r *RegionInfo) isInvolved(startKey, endKey []byte) bool {
	return bytes.Compare(r.GetStartKey(), startKey) >= 0 && (len(endKey) == 0 || (len(r.GetEndKey()) > 0 && bytes.Compare(r.GetEndKey(), endKey) <= 0))
}

func (r *RegionInfo) isRegionRecreated() bool {
	// Regions recreated by online unsafe recover have both ver and conf ver equal to 1. To
	// prevent stale bootstrap region (first region in a cluster which covers the entire key
	// range) from reporting stale info, we exclude regions that covers the entire key range
	// here. Technically, it is possible for unsafe recover to recreate such region, but that
	// means the entire key range is unavailable, and we don't expect unsafe recover to perform
	// better than recreating the cluster.
	return r.GetRegionEpoch().GetVersion() == 1 && r.GetRegionEpoch().GetConfVer() == 1 && (len(r.GetStartKey()) != 0 || len(r.GetEndKey()) != 0)
}

func (r *RegionInfo) contain(key []byte) bool {
	start, end := r.GetStartKey(), r.GetEndKey()
	return bytes.Compare(key, start) >= 0 && (len(end) == 0 || bytes.Compare(key, end) < 0)
}

// RegionGuideFunc is a function that determines which follow-up operations need to be performed based on the origin
// and new region information.
type RegionGuideFunc func(ctx *MetaProcessContext, region, origin *RegionInfo) (saveKV, saveCache, needSync, retained bool)

// GenerateRegionGuideFunc is used to generate a RegionGuideFunc. Control the log output by specifying the log function.
// nil means do not print the log.
func GenerateRegionGuideFunc(enableLog bool) RegionGuideFunc {
	noLog := func(string, ...zap.Field) {}
	d, i := noLog, noLog
	if enableLog {
		d = log.Debug
		i = log.Info
	}
	// Save to storage if meta is updated.
	// Save to cache if meta or leader is updated, or contains any down/pending peer.
	return func(ctx *MetaProcessContext, region, origin *RegionInfo) (saveKV, saveCache, needSync, retained bool) {
		logRunner := ctx.LogRunner
		// print log asynchronously
		debug, info := d, i
		regionID := region.GetID()
		if logRunner != nil {
			debug = func(msg string, fields ...zap.Field) {
				logRunner.RunTask(
					regionID,
					"DebugLog",
					func(context.Context) {
						d(msg, fields...)
					},
				)
			}
			info = func(msg string, fields ...zap.Field) {
				logRunner.RunTask(
					regionID,
					"InfoLog",
					func(context.Context) {
						i(msg, fields...)
					},
				)
			}
		}
		if origin == nil {
			if log.GetLevel() <= zap.DebugLevel {
				debug("insert new region",
					zap.Uint64("region-id", region.GetID()),
					logutil.ZapRedactStringer("meta-region", RegionToHexMeta(region.GetMeta())))
			}
			saveKV, saveCache, retained = true, true, true
		} else {
			r := region.GetRegionEpoch()
			o := origin.GetRegionEpoch()
			if r.GetVersion() > o.GetVersion() {
				if log.GetLevel() <= zap.InfoLevel {
					info("region Version changed",
						zap.Uint64("region-id", region.GetID()),
						logutil.ZapRedactString("detail", DiffRegionKeyInfo(origin, region)),
						zap.Uint64("old-version", o.GetVersion()),
						zap.Uint64("new-version", r.GetVersion()),
					)
				}
				saveKV, saveCache, retained = true, true, true
			}
			if r.GetConfVer() > o.GetConfVer() {
				if log.GetLevel() <= zap.InfoLevel {
					info("region ConfVer changed",
						zap.Uint64("region-id", region.GetID()),
						zap.String("detail", DiffRegionPeersInfo(origin, region)),
						zap.Uint64("old-confver", o.GetConfVer()),
						zap.Uint64("new-confver", r.GetConfVer()),
					)
				}
				saveKV, saveCache, retained = true, true, true
			}
			if region.GetLeader().GetId() != origin.GetLeader().GetId() {
				if origin.GetLeader().GetId() != 0 && log.GetLevel() <= zap.InfoLevel {
					info("leader changed",
						zap.Uint64("region-id", region.GetID()),
						zap.Uint64("from", origin.GetLeader().GetStoreId()),
						zap.Uint64("to", region.GetLeader().GetStoreId()),
					)
				}
				// We check it first and do not return because the log is important for us to investigate,
				saveCache, needSync = true, true
			}
			// Remember elections even when the leader and rounded flow are unchanged.
			if region.GetTerm() > origin.GetTerm() {
				saveCache = true
			}
			if len(region.GetPeers()) != len(origin.GetPeers()) {
				saveKV, saveCache = true, true
				return
			}
			// If bucket version increased, will update both kv and cache.
			// If bucket version is 0 but previously is not, which means tikv has disabled bucket, will also update both kv and cache to be compatible.
			newBucketVersion := region.GetBuckets().GetVersion()
			oldBucketVersion := origin.GetBuckets().GetVersion()
			if newBucketVersion > oldBucketVersion || (newBucketVersion == 0 && oldBucketVersion > 0) {
				if log.GetLevel() <= zap.DebugLevel {
					debug("bucket key changed",
						zap.Uint64("region-id", region.GetID()),
						zap.Uint64("old-bucket-version", oldBucketVersion),
						zap.Uint64("new-bucket-version", newBucketVersion))
				}
				saveKV, saveCache = true, true
				return
			}
			// Once flow has changed, will update the cache.
			// Because keys and bytes are strongly related, only bytes are judged.
			if region.GetRoundBytesWritten() != origin.GetRoundBytesWritten() ||
				region.GetRoundBytesRead() != origin.GetRoundBytesRead() ||
				region.flowRoundDivisor < origin.flowRoundDivisor {
				saveCache, needSync = true, true
				return
			}
			if !SortedPeersStatsEqual(region.GetDownPeers(), origin.GetDownPeers()) {
				if log.GetLevel() <= zap.DebugLevel {
					debug("down-peers changed", zap.Uint64("region-id", region.GetID()), zap.Reflect("before", origin.GetDownPeers()), zap.Reflect("after", region.GetDownPeers()))
				}
				saveCache, needSync = true, true
				return
			}
			if !SortedPeersEqual(region.GetPendingPeers(), origin.GetPendingPeers()) {
				if log.GetLevel() <= zap.DebugLevel {
					debug("pending-peers changed", zap.Uint64("region-id", region.GetID()))
				}
				saveCache, needSync = true, true
				return
			}
			if region.GetApproximateSize() != origin.GetApproximateSize() ||
				region.GetApproximateKeys() != origin.GetApproximateKeys() ||
				region.GetApproximateKvSize() != origin.GetApproximateKvSize() ||
				region.GetApproximateIAKvSize() != origin.GetApproximateIAKvSize() ||
				region.GetApproximateColumnarKvSize() != origin.GetApproximateColumnarKvSize() {
				saveCache = true
				return
			}
			if region.GetReplicationStatus().GetState() != replication_modepb.RegionReplicationState_UNKNOWN &&
				(region.GetReplicationStatus().GetState() != origin.GetReplicationStatus().GetState() ||
					region.GetReplicationStatus().GetStateId() != origin.GetReplicationStatus().GetStateId()) {
				saveCache = true
				return
			}
			// Do not save to kv, because 1) flashback will be eventually set to
			// false, 2) flashback changes almost all regions in a cluster.
			// Saving kv may downgrade PD performance when there are many regions.
			if region.IsFlashbackChanged(origin) {
				saveCache = true
				return
			}
		}
		return
	}
}

// RWLockStats is a read-write lock with statistics.
type RWLockStats struct {
	syncutil.RWMutex
	totalWaitTime     atomic.Int64
	lockCount         atomic.Int64
	lastLockCount     atomic.Int64
	lastTotalWaitTime atomic.Int64
}

// Lock locks the lock and records the waiting time.
func (l *RWLockStats) Lock() {
	startTime := time.Now()
	l.RWMutex.Lock()
	elapsed := time.Since(startTime).Nanoseconds()
	l.totalWaitTime.Add(elapsed)
	l.lockCount.Add(1)
}

// Unlock unlocks the lock.
func (l *RWLockStats) Unlock() {
	l.RWMutex.Unlock()
}

// RLock locks the lock for reading and records the waiting time.
func (l *RWLockStats) RLock() {
	startTime := time.Now()
	l.RWMutex.RLock()
	elapsed := time.Since(startTime).Nanoseconds()
	l.totalWaitTime.Add(elapsed)
	l.lockCount.Add(1)
}

// RUnlock unlocks the lock for reading.
func (l *RWLockStats) RUnlock() {
	l.RWMutex.RUnlock()
}

// RegionCacheGeneration is an immutable collection cycle for a Region cache.
type RegionCacheGeneration struct {
	StartedAt  time.Time
	AfterReset bool
}

// RegionCacheState fences cache invalidation against readiness checks and decisions.
type RegionCacheState struct {
	syncutil.RWMutex
	prepared   atomic.Bool
	generation atomic.Pointer[RegionCacheGeneration]
}

// Generation returns the current collection cycle.
func (s *RegionCacheState) Generation() *RegionCacheGeneration {
	return s.generation.Load()
}

// Check evaluates readiness while excluding reset and scheduling decisions.
func (s *RegionCacheState) Check(check func(*RegionCacheGeneration) bool) bool {
	s.Lock()
	defer s.Unlock()
	if !s.prepared.Load() && check(s.Generation()) {
		s.prepared.Store(true)
	}
	return s.prepared.Load()
}

// IsPrepared reports the published readiness state.
func (s *RegionCacheState) IsPrepared() bool {
	return s != nil && s.prepared.Load()
}

// RunIfPrepared runs fn while readiness remains valid, skipping busy checks or resets.
// fn must not re-enter methods that acquire the preparation lock.
func (s *RegionCacheState) RunIfPrepared(fn func()) bool {
	if s == nil || !s.TryRLock() {
		return false
	}
	defer s.RUnlock()
	if !s.prepared.Load() {
		return false
	}
	fn()
	return true
}

// SetPrepared marks cache readiness.
func (s *RegionCacheState) SetPrepared() {
	s.Lock()
	defer s.Unlock()
	s.prepared.Store(true)
}

// WasReset reports whether the cache has been reset.
func (s *RegionCacheState) WasReset() bool {
	generation := s.Generation()
	return generation != nil && generation.AfterReset
}

// ResetAndRun starts collection while fencing decisions and checks.
// afterReset marks cache invalidation; false retains the existing reset policy.
func (s *RegionCacheState) ResetAndRun(afterReset bool, fn func()) {
	s.Lock()
	defer s.Unlock()
	s.prepared.Store(false)
	s.generation.Store(&RegionCacheGeneration{StartedAt: time.Now(), AfterReset: afterReset || s.WasReset()})
	if fn != nil {
		fn()
	}
}

// RegionsInfo for export
type RegionsInfo struct {
	RegionCacheState RegionCacheState

	t            RWLockStats
	tree         *regionTree
	rangeHoles   int                    // uncovered intervals in the root tree, guarded by t
	regions      map[uint64]*regionItem // regionID -> regionInfo
	st           RWLockStats
	subRegions   map[uint64]*regionItem // regionID -> regionInfo
	leaders      map[uint64]*regionTree // storeID -> sub regionTree
	followers    map[uint64]*regionTree // storeID -> sub regionTree
	learners     map[uint64]*regionTree // storeID -> sub regionTree
	witnesses    map[uint64]*regionTree // storeID -> sub regionTree
	pendingPeers map[uint64]*regionTree // storeID -> sub regionTree
	// This tree is used to check the overlaps among all the subtrees.
	overlapTree *regionTree
}

// NewRegionsInfo creates RegionsInfo with tree, regions, leaders and followers
func NewRegionsInfo() *RegionsInfo {
	return &RegionsInfo{
		tree:         newRegionTreeWithCountRef(),
		rangeHoles:   1,
		regions:      make(map[uint64]*regionItem),
		subRegions:   make(map[uint64]*regionItem),
		leaders:      make(map[uint64]*regionTree),
		followers:    make(map[uint64]*regionTree),
		learners:     make(map[uint64]*regionTree),
		witnesses:    make(map[uint64]*regionTree),
		pendingPeers: make(map[uint64]*regionTree),
		overlapTree:  newRegionTreeWithCountRef(),
	}
}

// GetRegion returns the RegionInfo with regionID
func (r *RegionsInfo) GetRegion(regionID uint64) *RegionInfo {
	r.t.RLock()
	defer r.t.RUnlock()

	return r.getRegionLocked(regionID)
}

func (r *RegionsInfo) getRegionLocked(regionID uint64) *RegionInfo {
	if item := r.regions[regionID]; item != nil {
		return item.RegionInfo
	}
	return nil
}

// CheckAndPutRegion checks if the region is valid to put, if valid then put.
func (r *RegionsInfo) CheckAndPutRegion(region *RegionInfo) []*RegionInfo {
	r.t.Lock()
	origin := r.getRegionLocked(region.GetID())
	var ols rootRegionOverlaps
	if origin == nil || !bytes.Equal(origin.GetStartKey(), region.GetStartKey()) || !bytes.Equal(origin.GetEndKey(), region.GetEndKey()) {
		ols = r.getRootOverlapsLocked(region)
	}
	err := check(region, origin, ols.regions)
	if err != nil {
		log.Debug("region is stale", zap.Stringer("origin", origin.GetMeta()), errs.ZapError(err))
		// return the state region to delete.
		r.t.Unlock()
		return []*RegionInfo{region}
	}
	origin, overlaps, rangeChanged := r.setRegionLocked(region, &ols)
	r.t.Unlock()
	r.UpdateSubTree(region, origin, overlaps, rangeChanged)
	return overlaps
}

// PutRegion put a region.
func (r *RegionsInfo) PutRegion(region *RegionInfo) []*RegionInfo {
	origin, overlaps, rangeChanged := r.SetRegion(region)
	r.UpdateSubTree(region, origin, overlaps, rangeChanged)
	return overlaps
}

// PreCheckPutRegion checks if the region is valid to put.
func (r *RegionsInfo) PreCheckPutRegion(region *RegionInfo) (*RegionInfo, []*RegionInfo, error) {
	origin, overlaps := r.GetRelevantRegions(region)
	err := check(region, origin, overlaps)
	return origin, overlaps, err
}

// AtomicCheckAndPutRegion checks if the region is valid to put, if valid then put.
func (r *RegionsInfo) AtomicCheckAndPutRegion(ctx *MetaProcessContext, region *RegionInfo) ([]*RegionInfo, error) {
	tracer := ctx.Tracer
	r.t.Lock()
	var ols rootRegionOverlaps
	origin := r.getRegionLocked(region.GetID())
	if origin == nil || !bytes.Equal(origin.GetStartKey(), region.GetStartKey()) || !bytes.Equal(origin.GetEndKey(), region.GetEndKey()) {
		ols = r.getRootOverlapsLocked(region)
	}
	tracer.OnCheckOverlapsFinished()
	err := check(region, origin, ols.regions)
	if err != nil {
		r.t.Unlock()
		tracer.OnValidateRegionFinished()
		return nil, err
	}
	tracer.OnValidateRegionFinished()
	origin, overlaps, rangeChanged := r.setRegionLocked(region, &ols)
	r.t.Unlock()
	tracer.OnSetRegionFinished()
	r.UpdateSubTree(region, origin, overlaps, rangeChanged)
	tracer.OnUpdateSubTreeFinished()
	return overlaps, nil
}

// CheckAndPutRootTree checks if the region is valid to put to the root, if valid then return error.
// Usually used with CheckAndPutSubTree together.
func (r *RegionsInfo) CheckAndPutRootTree(ctx *MetaProcessContext, region *RegionInfo) ([]*RegionInfo, error) {
	tracer := ctx.Tracer
	r.t.Lock()
	var ols rootRegionOverlaps
	origin := r.getRegionLocked(region.GetID())
	if origin == nil || !bytes.Equal(origin.GetStartKey(), region.GetStartKey()) || !bytes.Equal(origin.GetEndKey(), region.GetEndKey()) {
		ols = r.getRootOverlapsLocked(region)
	}
	tracer.OnCheckOverlapsFinished()
	err := check(region, origin, ols.regions)
	if err != nil {
		r.t.Unlock()
		tracer.OnValidateRegionFinished()
		return nil, err
	}
	tracer.OnValidateRegionFinished()
	_, overlaps, _ := r.setRegionLocked(region, &ols)
	r.t.Unlock()
	tracer.OnSetRegionFinished()
	return overlaps, nil
}

// CheckAndPutSubTree checks if the region is valid to put to the sub tree, if valid then return error.
// Usually used with CheckAndPutRootTree together.
func (r *RegionsInfo) CheckAndPutSubTree(region *RegionInfo) {
	// new region get from root tree again
	newRegion := r.GetRegion(region.GetID())
	if newRegion == nil {
		// Make sure there is this region in the root tree, so as to ensure the correctness of reference count
		return
	}
	r.UpdateSubTreeOrderInsensitive(newRegion)
}

// UpdateSubTreeOrderInsensitive updates the subtree.
// It's can used to update the subtree concurrently.
// because it can use concurrently, check region version to make sure the order.
//  1. if the version is stale, drop this update.
//  2. if the version is same, then only some statistic info need to be updated.
//     in this situation, the order of update is not important.
//
// in another hand, the overlap regions need re-check, because the region tree and the subtree update is not atomic.
func (r *RegionsInfo) UpdateSubTreeOrderInsensitive(region *RegionInfo) {
	var origin *RegionInfo
	r.st.Lock()
	defer r.st.Unlock()
	originItem, ok := r.subRegions[region.GetID()]
	if ok {
		origin = originItem.RegionInfo
	}
	rangeChanged := true
	if origin != nil {
		rangeChanged = !origin.rangeEqualsTo(region)
		if r.preUpdateSubTreeLocked(rangeChanged, !origin.peersEqualTo(region), true, origin, region) {
			return
		}
	}
	r.updateSubTreeLocked(rangeChanged, nil, region)
}

func (r *RegionsInfo) preUpdateSubTreeLocked(
	rangeChanged, peerChanged, orderInsensitive bool,
	origin, region *RegionInfo,
) (done bool) {
	if orderInsensitive {
		re := region.GetRegionEpoch()
		oe := origin.GetRegionEpoch()
		isTermBehind := region.GetTerm() > 0 && region.GetTerm() < origin.GetTerm()
		if (isTermBehind || re.GetVersion() < oe.GetVersion() || re.GetConfVer() < oe.GetConfVer()) && !region.isRegionRecreated() {
			// Region meta is stale, skip.
			return true
		}
	}
	if rangeChanged || peerChanged {
		// If the range or peers have changed, clean up the subtrees before updating them.
		// TODO: improve performance by deleting only the different peers.
		r.removeRegionFromSubTreeLocked(origin)
	} else {
		// The region tree and the subtree update is not atomic and the region tree is updated first.
		// If there are two thread needs to update region tree,
		// t1: thread-A  update region tree
		// 										t2: thread-B: update region tree again
		//										t3: thread-B: update subtree
		// t4: thread-A: update region subtree
		// to keep region tree consistent with subtree, we need to drop this update.
		if tree, ok := r.subRegions[region.GetID()]; ok {
			// Fetch the origin region info from the subtree again to ensure it is up-to-date.
			origin := tree.RegionInfo
			r.updateSubTreeStat(origin, region)
			// overlapTree is the only ref-counted subtree and the shared item is
			// repointed to region below, so transfer its reference here. Otherwise
			// a flow-only update leaves the live region stuck at ref 1 while it is
			// still present in the subtree.
			r.overlapTree.updateRef(origin, region)
			tree.RegionInfo = region
		}
		return true
	}
	return false
}

func (r *RegionsInfo) updateSubTreeLocked(rangeChanged bool, overlaps []*RegionInfo, region *RegionInfo) {
	if rangeChanged {
		// TODO: only perform the remove operation on the overlapped peer.
		if len(overlaps) == 0 {
			// If the range has changed but the overlapped regions are not provided, collect them by `[]*regionItem`.
			for _, item := range r.getOverlapRegionFromOverlapTreeLocked(region) {
				r.removeRegionFromSubTreeLocked(item)
			}
		} else {
			// Remove all provided overlapped regions from the subtrees.
			for _, overlap := range overlaps {
				r.removeRegionFromSubTreeLocked(overlap)
			}
		}
	}
	// Reinsert the region into all subtrees.
	item := &regionItem{region}
	r.subRegions[region.GetID()] = item
	r.overlapTree.update(item, false)
	// Add leaders and followers.
	setPeer := func(peersMap map[uint64]*regionTree, storeID uint64) {
		store, ok := peersMap[storeID]
		if !ok {
			store = newRegionTree()
			peersMap[storeID] = store
		}
		store.update(item, false)
	}
	for _, peer := range region.GetVoters() {
		storeID := peer.GetStoreId()
		if peer.GetId() == region.leader.GetId() {
			setPeer(r.leaders, storeID)
		} else {
			setPeer(r.followers, storeID)
		}
	}
	// Add other peers.
	setPeers := func(peersMap map[uint64]*regionTree, peers []*metapb.Peer) {
		for _, peer := range peers {
			setPeer(peersMap, peer.GetStoreId())
		}
	}
	setPeers(r.learners, region.GetLearners())
	setPeers(r.witnesses, region.GetWitnesses())
	setPeers(r.pendingPeers, region.GetPendingPeers())
}

func (r *RegionsInfo) getOverlapRegionFromOverlapTreeLocked(region *RegionInfo) []*RegionInfo {
	return r.overlapTree.overlaps(&regionItem{RegionInfo: region})
}

// GetRelevantRegions returns the relevant regions for a given region.
func (r *RegionsInfo) GetRelevantRegions(region *RegionInfo) (origin *RegionInfo, overlaps []*RegionInfo) {
	r.t.RLock()
	defer r.t.RUnlock()
	origin = r.getRegionLocked(region.GetID())
	if origin == nil || !bytes.Equal(origin.GetStartKey(), region.GetStartKey()) || !bytes.Equal(origin.GetEndKey(), region.GetEndKey()) {
		return origin, r.tree.overlaps(&regionItem{RegionInfo: region})
	}
	return
}

func check(region, origin *RegionInfo, overlaps []*RegionInfo) error {
	for _, item := range overlaps {
		// PD ignores stale regions' heartbeats, unless it is recreated recently by unsafe recover operation.
		if region.GetRegionEpoch().GetVersion() < item.GetRegionEpoch().GetVersion() && !region.isRegionRecreated() {
			return errRegionIsStale(region.GetMeta(), item.GetMeta())
		}
	}
	if origin == nil {
		return nil
	}

	r := region.GetRegionEpoch()
	o := origin.GetRegionEpoch()
	// TiKV reports term after v3.0
	isTermBehind := region.GetTerm() > 0 && region.GetTerm() < origin.GetTerm()
	// Region meta is stale, return an error.
	if (isTermBehind || r.GetVersion() < o.GetVersion() || r.GetConfVer() < o.GetConfVer()) && !region.isRegionRecreated() {
		return errRegionIsStale(region.GetMeta(), origin.GetMeta())
	}

	return nil
}

// SetRegion sets the RegionInfo to regionTree and regionMap and return the update info of subtree.
func (r *RegionsInfo) SetRegion(region *RegionInfo) (*RegionInfo, []*RegionInfo, bool) {
	r.t.Lock()
	defer r.t.Unlock()
	return r.setRegionLocked(region, nil)
}

type rootRegionOverlaps struct {
	regions    []*RegionInfo
	prev, next *RegionInfo
}

// getRootOverlapsLocked reuses neighboring bounds for coverage and avoids a
// forward scan when they already bound the entire overlap.
func (r *RegionsInfo) getRootOverlapsLocked(region *RegionInfo) (overlaps rootRegionOverlaps) {
	item := &regionItem{RegionInfo: region}
	start, prev, next, found := r.tree.tree.GetFloorWithNeighbors(item)
	containsStart := found && start.contain(region.GetStartKey())
	if containsStart {
		if prev != nil {
			overlaps.prev = prev.RegionInfo
		}
	} else {
		if found {
			overlaps.prev = start.RegionInfo
		}
		start = next
	}
	if start == nil {
		return overlaps
	}
	endKey := region.GetEndKey()
	if len(endKey) > 0 && bytes.Compare(endKey, start.GetStartKey()) <= 0 {
		overlaps.next = start.RegionInfo
		return overlaps
	}
	if containsStart && (next == nil || len(endKey) > 0 && bytes.Compare(endKey, next.GetStartKey()) <= 0) {
		overlaps.regions = []*RegionInfo{start.RegionInfo}
		if next != nil {
			overlaps.next = next.RegionInfo
		}
		return overlaps
	}
	r.tree.tree.AscendGreaterOrEqual(start, func(i *regionItem) bool {
		if len(endKey) > 0 && bytes.Compare(endKey, i.GetStartKey()) <= 0 {
			overlaps.next = i.RegionInfo
			return false
		}
		overlaps.regions = append(overlaps.regions, i.RegionInfo)
		return true
	})
	return overlaps
}

func rangeGap(left, right *RegionInfo) int {
	if left == nil && right == nil {
		return 1
	}
	var end, start []byte
	if left != nil {
		end = left.GetEndKey()
	}
	if right != nil {
		start = right.GetStartKey()
	}
	if !bytes.Equal(end, start) {
		return 1
	}
	return 0
}

func (overlaps *rootRegionOverlaps) holeDelta(region *RegionInfo) int {
	delta := rangeGap(overlaps.prev, region) + rangeGap(region, overlaps.next)
	prev := overlaps.prev
	for _, old := range overlaps.regions {
		delta -= rangeGap(prev, old)
		prev = old
	}
	return delta - rangeGap(prev, overlaps.next)
}

// removeRootRegionLocked also updates a pending replacement's overlap bounds.
func (r *RegionsInfo) removeRootRegionLocked(key *regionItem, overlaps *rootRegionOverlaps) {
	var prev, next *RegionInfo
	item, p, n, found := r.tree.tree.GetFloorWithNeighbors(key)
	if !found || item.GetID() != key.GetID() || !bytes.Equal(item.GetStartKey(), key.GetStartKey()) {
		return
	}
	if p != nil {
		prev = p.RegionInfo
	}
	if n != nil {
		next = n.RegionInfo
	}
	removed := item.RegionInfo
	r.tree.removeItem(item, key)
	r.rangeHoles += rangeGap(prev, next) - rangeGap(prev, removed) - rangeGap(removed, next)
	if overlaps != nil {
		if overlaps.prev == removed {
			overlaps.prev = prev
		}
		if overlaps.next == removed {
			overlaps.next = next
		}
	}
}

func (r *RegionsInfo) setRegionLocked(region *RegionInfo, overlaps *rootRegionOverlaps) (*RegionInfo, []*RegionInfo, bool) {
	var (
		item   *regionItem // Pointer to the *RegionInfo of this ID.
		origin *RegionInfo
	)
	rangeChanged := true // This Region is new, or its range has changed.
	if item = r.regions[region.GetID()]; item != nil {
		origin = item.RegionInfo
		rangeChanged = !origin.rangeEqualsTo(region)
		if !rangeChanged {
			// Preserve the statistics-only heartbeat fast path.
			r.tree.updateStat(origin, region)
			item.RegionInfo = region
			return origin, nil, rangeChanged
		}
	}
	if overlaps == nil {
		found := r.getRootOverlapsLocked(region)
		overlaps = &found
	}
	index := -1
	if origin != nil {
		for i, old := range overlaps.regions {
			if old.GetID() == origin.GetID() {
				index = i
				break
			}
		}
		if index < 0 {
			r.removeRootRegionLocked(item, overlaps)
		}
	}
	// Account for a replacement once, including its old range when it overlaps.
	r.rangeHoles += overlaps.holeDelta(region)
	if origin != nil {
		// Remove the old range before repointing the shared tree item.
		if index >= 0 {
			r.tree.removeItem(item, item)
			overlaps.regions = slices.Delete(overlaps.regions, index, index+1)
		}
		item.RegionInfo = region
	} else {
		item = &regionItem{RegionInfo: region}
		r.regions[region.GetID()] = item
	}
	removed := r.tree.update(item, true, overlaps.regions...)
	for _, old := range removed {
		delete(r.regions, old.GetID())
	}
	return origin, removed, rangeChanged
}

// UpdateSubTree updates the subtree.
func (r *RegionsInfo) UpdateSubTree(region, origin *RegionInfo, overlaps []*RegionInfo, rangeChanged bool) {
	failpoint.Inject("UpdateSubTree", func() {
		if origin == nil {
			time.Sleep(time.Second)
		}
	})
	r.st.Lock()
	defer r.st.Unlock()
	if origin != nil {
		if r.preUpdateSubTreeLocked(rangeChanged, !origin.peersEqualTo(region), false, origin, region) {
			return
		}
	}
	r.updateSubTreeLocked(rangeChanged, overlaps, region)
}

func (r *RegionsInfo) updateSubTreeStat(origin *RegionInfo, region *RegionInfo) {
	updatePeerStat := func(peersMap map[uint64]*regionTree, storeID uint64) {
		if tree, ok := peersMap[storeID]; ok {
			tree.updateStat(origin, region)
		}
	}
	for _, peer := range region.GetVoters() {
		storeID := peer.GetStoreId()
		if peer.GetId() == region.leader.GetId() {
			updatePeerStat(r.leaders, storeID)
		} else {
			updatePeerStat(r.followers, storeID)
		}
	}

	updatePeersStat := func(peersMap map[uint64]*regionTree, peers []*metapb.Peer) {
		for _, peer := range peers {
			updatePeerStat(peersMap, peer.GetStoreId())
		}
	}
	updatePeersStat(r.learners, region.GetLearners())
	updatePeersStat(r.witnesses, region.GetWitnesses())
	updatePeersStat(r.pendingPeers, region.GetPendingPeers())
}

// TreeLen returns the RegionsInfo tree length(now only used in test)
func (r *RegionsInfo) TreeLen() int {
	r.t.RLock()
	defer r.t.RUnlock()
	return r.tree.length()
}

// GetOverlaps returns the regions which are overlapped with the specified region range.
func (r *RegionsInfo) GetOverlaps(region *RegionInfo) []*RegionInfo {
	r.t.RLock()
	defer r.t.RUnlock()
	return r.tree.overlaps(&regionItem{RegionInfo: region})
}

// RemoveRegion removes RegionInfo from regionTree and regionMap
func (r *RegionsInfo) RemoveRegion(region *RegionInfo) {
	r.t.Lock()
	defer r.t.Unlock()
	// Remove from tree and regions.
	if r.tree.length() > 0 {
		r.removeRootRegionLocked(&regionItem{RegionInfo: region}, nil)
	}
	delete(r.regions, region.GetID())
}

// ResetRegionCache resets the regions info.
func (r *RegionsInfo) ResetRegionCache() {
	r.t.Lock()
	defer r.t.Unlock()
	r.st.Lock()
	defer r.st.Unlock()
	r.tree = newRegionTreeWithCountRef()
	r.rangeHoles = 1
	r.regions = make(map[uint64]*regionItem)
	failpoint.InjectCall("afterResetRegionRoot")
	r.subRegions = make(map[uint64]*regionItem)
	r.leaders = make(map[uint64]*regionTree)
	r.followers = make(map[uint64]*regionTree)
	r.learners = make(map[uint64]*regionTree)
	r.witnesses = make(map[uint64]*regionTree)
	r.pendingPeers = make(map[uint64]*regionTree)
	r.overlapTree = newRegionTreeWithCountRef()
}

// RemoveRegionFromSubTree removes RegionInfo from regionSubTrees
func (r *RegionsInfo) RemoveRegionFromSubTree(region *RegionInfo) {
	r.st.Lock()
	defer r.st.Unlock()
	// Remove from leaders and followers.
	r.removeRegionFromSubTreeLocked(region)
}

// removeRegionFromSubTreeLocked removes RegionInfo from regionSubTrees
func (r *RegionsInfo) removeRegionFromSubTreeLocked(region *RegionInfo) {
	for _, peer := range region.GetMeta().GetPeers() {
		storeID := peer.GetStoreId()
		r.leaders[storeID].remove(region)
		r.followers[storeID].remove(region)
		r.learners[storeID].remove(region)
		r.witnesses[storeID].remove(region)
		r.pendingPeers[storeID].remove(region)
	}
	r.overlapTree.remove(region)
	delete(r.subRegions, region.GetMeta().GetId())
}

// RemoveRegionIfExist removes RegionInfo from regionTree and regionMap if exists.
func (r *RegionsInfo) RemoveRegionIfExist(id uint64) {
	if region := r.GetRegion(id); region != nil {
		r.RemoveRegion(region)
		r.RemoveRegionFromSubTree(region)
	}
}

type peerSlice []*metapb.Peer

func (s peerSlice) Len() int {
	return len(s)
}
func (s peerSlice) Swap(i, j int) {
	s[i], s[j] = s[j], s[i]
}
func (s peerSlice) Less(i, j int) bool {
	return s[i].GetId() < s[j].GetId()
}

// SortedPeersEqual judges whether two sorted `peerSlice` are equal
func SortedPeersEqual(peersA, peersB []*metapb.Peer) bool {
	if len(peersA) != len(peersB) {
		return false
	}
	for i, peerA := range peersA {
		peerB := peersB[i]
		if peerA.GetStoreId() != peerB.GetStoreId() || peerA.GetId() != peerB.GetId() {
			return false
		}
	}
	return true
}

type peerStatsSlice []*pdpb.PeerStats

func (s peerStatsSlice) Len() int {
	return len(s)
}
func (s peerStatsSlice) Swap(i, j int) {
	s[i], s[j] = s[j], s[i]
}
func (s peerStatsSlice) Less(i, j int) bool {
	return s[i].GetPeer().GetId() < s[j].GetPeer().GetId()
}

// SortedPeersStatsEqual judges whether two sorted `peerStatsSlice` are equal
func SortedPeersStatsEqual(peersA, peersB []*pdpb.PeerStats) bool {
	if len(peersA) != len(peersB) {
		return false
	}
	for i, peerStatsA := range peersA {
		peerA := peerStatsA.GetPeer()
		peerB := peersB[i].GetPeer()
		if peerA.GetStoreId() != peerB.GetStoreId() || peerA.GetId() != peerB.GetId() {
			return false
		}
	}
	return true
}

// GetRegionByKey searches RegionInfo from regionTree
func (r *RegionsInfo) GetRegionByKey(regionKey []byte) *RegionInfo {
	r.t.RLock()
	defer r.t.RUnlock()
	return r.tree.search(regionKey)
}

// GetPrevRegionByKey searches previous RegionInfo from regionTree
func (r *RegionsInfo) GetPrevRegionByKey(regionKey []byte) *RegionInfo {
	r.t.RLock()
	defer r.t.RUnlock()
	return r.tree.searchPrev(regionKey)
}

// GetRegions gets all RegionInfo from regionMap
func (r *RegionsInfo) GetRegions() []*RegionInfo {
	r.t.RLock()
	defer r.t.RUnlock()
	regions := make([]*RegionInfo, 0, len(r.regions))
	for _, item := range r.regions {
		regions = append(regions, item.RegionInfo)
	}
	return regions
}

// GetStoreRegions gets all RegionInfo with a given storeID
func (r *RegionsInfo) GetStoreRegions(storeID uint64) []*RegionInfo {
	r.st.RLock()
	defer r.st.RUnlock()
	regions := make([]*RegionInfo, 0, r.getStoreRegionCountLocked(storeID))
	if leaders, ok := r.leaders[storeID]; ok {
		regions = append(regions, leaders.scanRanges()...)
	}
	if followers, ok := r.followers[storeID]; ok {
		regions = append(regions, followers.scanRanges()...)
	}
	if learners, ok := r.learners[storeID]; ok {
		regions = append(regions, learners.scanRanges()...)
	}
	// no need to consider witness, as it is already included in leaders, followers and learners
	return regions
}

// QueryRegions searches RegionInfo from regionTree by keys and IDs in batch.
// TODO: benchmark the performance of `QueryRegions`.
func (r *RegionsInfo) QueryRegions(
	keys, prevKeys [][]byte, ids []uint64, needBuckets bool,
) (keyIDMap, prevKeyIDMap []uint64, regionsByID map[uint64]*pdpb.RegionResponse) {
	var (
		start                time.Time
		regions, prevRegions []*RegionInfo
	)

	// Iterate the region keys to find the regions.
	if len(keys) > 0 {
		queryRegionKeysCount.Add(float64(len(keys)))
		start = time.Now()
		regions = r.getRegionsByKeys(keys)
		queryRegionByKeysDuration.Observe(time.Since(start).Seconds())
	}

	// Iterate the prevKeys to find the regions.
	if len(prevKeys) > 0 {
		queryRegionPrevKeysCount.Add(float64(len(prevKeys)))
		start = time.Now()
		prevRegions = r.getRegionsByPrevKeys(prevKeys)
		queryRegionByPrevKeysDuration.Observe(time.Since(start).Seconds())
	}

	// Build the key -> ID map for the final results.
	regionsByID = make(map[uint64]*pdpb.RegionResponse, len(regions)+len(prevRegions)+len(ids))
	keyIDMap = sortOutKeyIDMap(regionsByID, regions, needBuckets)
	prevKeyIDMap = sortOutKeyIDMap(regionsByID, prevRegions, needBuckets)

	// Iterate the region IDs to find the regions.
	if len(ids) > 0 {
		queryRegionIDsCount.Add(float64(len(ids)))
		start = time.Now()
		// Filter out IDs that have already been found or are invalid.
		idsToQuery := make([]uint64, 0, len(ids))
		for _, id := range ids {
			// Check if the region has been found.
			if regionFound, ok := regionsByID[id]; (ok && regionFound != nil) || id == 0 {
				continue
			}
			idsToQuery = append(idsToQuery, id)
		}
		// Batch query the regions by IDs to reduce lock contention.
		regions := r.getRegionsByIDs(idsToQuery)
		for i, id := range idsToQuery {
			region := regions[i]
			if region == nil {
				regionsByID[id] = nil
			} else {
				regionResp := &pdpb.RegionResponse{
					Region:       region.GetMeta(),
					Leader:       region.GetLeader(),
					DownPeers:    region.GetDownPeers(),
					PendingPeers: region.GetPendingPeers(),
				}
				if needBuckets {
					regionResp.Buckets = region.GetBuckets()
				}
				regionsByID[id] = regionResp
			}
		}
		queryRegionByIDsDuration.Observe(time.Since(start).Seconds())
	}

	return keyIDMap, prevKeyIDMap, regionsByID
}

// getRegionsByKeys searches RegionInfo from regionTree by keys.
func (r *RegionsInfo) getRegionsByKeys(keys [][]byte) []*RegionInfo {
	regions := make([]*RegionInfo, 0, len(keys))
	// Split the keys into multiple batches, and search each batch separately.
	// This is to avoid the lock contention on the `regionTree`.
	for _, batch := range slice.SplitIntoBatches(keys, batchSearchSize) {
		r.t.RLock()
		results := r.tree.searchByKeys(batch)
		r.t.RUnlock()
		regions = append(regions, results...)
	}
	return regions
}

func (r *RegionsInfo) getRegionsByPrevKeys(prevKeys [][]byte) []*RegionInfo {
	regions := make([]*RegionInfo, 0, len(prevKeys))
	for _, batch := range slice.SplitIntoBatches(prevKeys, batchSearchSize) {
		r.t.RLock()
		results := r.tree.searchByPrevKeys(batch)
		r.t.RUnlock()
		regions = append(regions, results...)
	}
	return regions
}

// getRegionsByIDs searches RegionInfo from regionMap by IDs in batch.
func (r *RegionsInfo) getRegionsByIDs(ids []uint64) []*RegionInfo {
	regions := make([]*RegionInfo, 0, len(ids))
	for _, batch := range slice.SplitIntoBatches(ids, batchSearchSize) {
		r.t.RLock()
		for _, id := range batch {
			regions = append(regions, r.getRegionLocked(id))
		}
		r.t.RUnlock()
	}
	return regions
}

// sortOutKeyIDMap will iterate the regions, convert it to a slice of regionID that corresponds to the input regions.
// It will also update `regionsByID` with the regionID and regionResponse.
func sortOutKeyIDMap(
	regionsByID map[uint64]*pdpb.RegionResponse, regions []*RegionInfo, needBuckets bool,
) []uint64 {
	keyIDMap := make([]uint64, len(regions))
	for idx, region := range regions {
		regionID := region.GetMeta().GetId()
		keyIDMap[idx] = regionID
		// Check if the region has been found.
		if regionFound, ok := regionsByID[regionID]; (ok && regionFound != nil) || regionID == 0 {
			continue
		}
		// If the given key is not found in the region tree, set the region to nil.
		if region == nil {
			regionsByID[regionID] = nil
		} else {
			regionResp := &pdpb.RegionResponse{
				Region:       region.GetMeta(),
				Leader:       region.GetLeader(),
				DownPeers:    region.GetDownPeers(),
				PendingPeers: region.GetPendingPeers(),
			}
			if needBuckets {
				regionResp.Buckets = region.GetBuckets()
			}
			regionsByID[regionID] = regionResp
		}
	}
	return keyIDMap
}

// SubTreeRegionType is the type of sub tree region.
type SubTreeRegionType string

const (
	// AllInSubTree is all sub trees.
	AllInSubTree SubTreeRegionType = "all"
	// LeaderInSubTree is the leader sub tree.
	LeaderInSubTree SubTreeRegionType = "leader"
	// FollowerInSubTree is the follower sub tree.
	FollowerInSubTree SubTreeRegionType = "follower"
	// LearnerInSubTree is the learner sub tree.
	LearnerInSubTree SubTreeRegionType = "learner"
	// WitnessInSubTree is the witness sub tree.
	WitnessInSubTree SubTreeRegionType = "witness"
	// PendingPeerInSubTree is the pending peer sub tree.
	PendingPeerInSubTree SubTreeRegionType = "pending"
)

// GetStoreRegionsByTypeInSubTree gets all RegionInfo with a given storeID
func (r *RegionsInfo) GetStoreRegionsByTypeInSubTree(storeID uint64, typ SubTreeRegionType) ([]*RegionInfo, error) {
	r.st.RLock()
	var regions []*RegionInfo
	switch typ {
	case LeaderInSubTree:
		if leaders, ok := r.leaders[storeID]; ok {
			regions = leaders.scanRanges()
		}
	case FollowerInSubTree:
		if followers, ok := r.followers[storeID]; ok {
			regions = followers.scanRanges()
		}
	case LearnerInSubTree:
		if learners, ok := r.learners[storeID]; ok {
			regions = learners.scanRanges()
		}
	case WitnessInSubTree:
		if witnesses, ok := r.witnesses[storeID]; ok {
			regions = witnesses.scanRanges()
		}
	case PendingPeerInSubTree:
		if pendingPeers, ok := r.pendingPeers[storeID]; ok {
			regions = pendingPeers.scanRanges()
		}
	case AllInSubTree:
		r.st.RUnlock()
		return r.GetStoreRegions(storeID), nil
	default:
		return nil, errors.Errorf("unknown sub tree region type %v", typ)
	}

	r.st.RUnlock()
	return regions, nil
}

// GetStoreLeaderRegionSize get total size of store's leader regions
func (r *RegionsInfo) GetStoreLeaderRegionSize(storeID uint64) int64 {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.leaders[storeID].TotalSize()
}

// GetStoreFollowerRegionSize get total size of store's follower regions
func (r *RegionsInfo) GetStoreFollowerRegionSize(storeID uint64) int64 {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.followers[storeID].TotalSize()
}

// GetStoreLearnerRegionSize get total size of store's learner regions
func (r *RegionsInfo) GetStoreLearnerRegionSize(storeID uint64) int64 {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.learners[storeID].TotalSize()
}

// GetStoreRegionSize get total size of store's regions
func (r *RegionsInfo) GetStoreRegionSize(storeID uint64) int64 {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.getStoreRegionSizeLocked(storeID)
}

// getStoreRegionSizeLocked get total size of store's regions
func (r *RegionsInfo) getStoreRegionSizeLocked(storeID uint64) int64 {
	return r.leaders[storeID].TotalSize() + r.followers[storeID].TotalSize() + r.learners[storeID].TotalSize()
}

// GetStoreLeaderWriteRate get total write rate of store's leaders
func (r *RegionsInfo) GetStoreLeaderWriteRate(storeID uint64) (bytesRate, keysRate float64) {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.leaders[storeID].TotalWriteRate()
}

// GetStoreWriteRate get total write rate of store's regions
func (r *RegionsInfo) GetStoreWriteRate(storeID uint64) (bytesRate, keysRate float64) {
	r.st.RLock()
	defer r.st.RUnlock()
	storeBytesRate, storeKeysRate := r.leaders[storeID].TotalWriteRate()
	bytesRate += storeBytesRate
	keysRate += storeKeysRate
	storeBytesRate, storeKeysRate = r.followers[storeID].TotalWriteRate()
	bytesRate += storeBytesRate
	keysRate += storeKeysRate
	storeBytesRate, storeKeysRate = r.learners[storeID].TotalWriteRate()
	bytesRate += storeBytesRate
	keysRate += storeKeysRate
	return
}

// GetNotFromStorageRegionsCnt gets the `NotFromStorageRegionsCnt` count of regions that not loaded from storage anymore.
func (r *RegionsInfo) GetNotFromStorageRegionsCnt() int {
	r.t.RLock()
	defer r.t.RUnlock()
	return r.tree.notFromStorageRegionsCount()
}

// GetNotFromStorageRegionsCntByStore gets the `NotFromStorageRegionsCnt` count of a store's leader, follower and learner by storeID.
func (r *RegionsInfo) GetNotFromStorageRegionsCntByStore(storeID uint64) int {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.getNotFromStorageRegionsCntByStoreLocked(storeID)
}

// IsStorePrepared checks if a store is prepared.
// For each store, the number of active regions should be more than total region of the store * CollectFactor
func (r *RegionsInfo) IsStorePrepared(storeID uint64) bool {
	return float64(r.GetNotFromStorageRegionsCntByStore(storeID)) >= float64(r.GetStoreRegionCount(storeID))*CollectFactor
}

// getNotFromStorageRegionsCntByStoreLocked gets the `NotFromStorageRegionsCnt` count of a store's leader, follower and learner by storeID.
func (r *RegionsInfo) getNotFromStorageRegionsCntByStoreLocked(storeID uint64) int {
	return r.leaders[storeID].notFromStorageRegionsCount() + r.followers[storeID].notFromStorageRegionsCount() + r.learners[storeID].notFromStorageRegionsCount()
}

// GetMetaRegions gets a set of metapb.Region from regionMap
func (r *RegionsInfo) GetMetaRegions() []*metapb.Region {
	r.t.RLock()
	defer r.t.RUnlock()
	regions := make([]*metapb.Region, 0, len(r.regions))
	for _, item := range r.regions {
		regions = append(regions, typeutil.DeepClone(item.meta, RegionFactory))
	}
	return regions
}

// GetStoreStats returns the store stats.
func (r *RegionsInfo) GetStoreStats(storeID uint64) (leader, region, witness, learner, pending int, leaderSize, regionSize int64) {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.leaders[storeID].length(), r.getStoreRegionCountLocked(storeID), r.witnesses[storeID].length(),
		r.learners[storeID].length(), r.pendingPeers[storeID].length(), r.leaders[storeID].TotalSize(), r.getStoreRegionSizeLocked(storeID)
}

// GetTotalRegionCount gets the total count of RegionInfo of regionMap
func (r *RegionsInfo) GetTotalRegionCount() int {
	r.t.RLock()
	defer r.t.RUnlock()
	return len(r.regions)
}

// GetStoreRegionCount gets the total count of a store's leader, follower and learner RegionInfo by storeID
func (r *RegionsInfo) GetStoreRegionCount(storeID uint64) int {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.getStoreRegionCountLocked(storeID)
}

// getStoreRegionCountLocked gets the total count of a store's leader, follower and learner RegionInfo by storeID
func (r *RegionsInfo) getStoreRegionCountLocked(storeID uint64) int {
	return r.leaders[storeID].length() + r.followers[storeID].length() + r.learners[storeID].length()
}

// GetStorePendingPeerCount gets the total count of a store's region that includes pending peer
func (r *RegionsInfo) GetStorePendingPeerCount(storeID uint64) int {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.pendingPeers[storeID].length()
}

// GetStoreLeaderCount get the total count of a store's leader RegionInfo
func (r *RegionsInfo) GetStoreLeaderCount(storeID uint64) int {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.leaders[storeID].length()
}

// IsRegionLeaderPrepared checks that the root and subtree counts agree and
// every subtree Region has a leader. Cache updates remain asynchronous.
func (r *RegionsInfo) IsRegionLeaderPrepared() bool {
	r.t.RLock()
	defer r.t.RUnlock()
	r.st.RLock()
	defer r.st.RUnlock()
	count := 0
	for _, leaders := range r.leaders {
		count += leaders.length()
	}
	return count == len(r.regions) && count == len(r.subRegions)
}

// GetStoreFollowerCount get the total count of a store's follower RegionInfo
func (r *RegionsInfo) GetStoreFollowerCount(storeID uint64) int {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.followers[storeID].length()
}

// GetStoreLearnerCount get the total count of a store's learner RegionInfo
func (r *RegionsInfo) GetStoreLearnerCount(storeID uint64) int {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.learners[storeID].length()
}

// GetStoreWitnessCount get the total count of a store's witness RegionInfo
func (r *RegionsInfo) GetStoreWitnessCount(storeID uint64) int {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.witnesses[storeID].length()
}

// RandPendingRegions randomly gets a store's n regions with a pending peer.
func (r *RegionsInfo) RandPendingRegions(storeID uint64, ranges []keyutil.KeyRange) []*RegionInfo {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.pendingPeers[storeID].RandomRegions(randomRegionMaxRetry, ranges)
}

// This function is used for test only.
func (r *RegionsInfo) randLeaderRegion(storeID uint64, ranges []keyutil.KeyRange) {
	r.st.RLock()
	defer r.st.RUnlock()
	_ = r.leaders[storeID].randomRegion(ranges)
}

// RandLeaderRegions randomly gets a store's n leader regions.
func (r *RegionsInfo) RandLeaderRegions(storeID uint64, ranges []keyutil.KeyRange) []*RegionInfo {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.leaders[storeID].RandomRegions(randomRegionMaxRetry, ranges)
}

// RandFollowerRegions randomly gets a store's n follower regions.
func (r *RegionsInfo) RandFollowerRegions(storeID uint64, ranges []keyutil.KeyRange) []*RegionInfo {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.followers[storeID].RandomRegions(randomRegionMaxRetry, ranges)
}

// RandLearnerRegions randomly gets a store's n learner regions.
func (r *RegionsInfo) RandLearnerRegions(storeID uint64, ranges []keyutil.KeyRange) []*RegionInfo {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.learners[storeID].RandomRegions(randomRegionMaxRetry, ranges)
}

// RandWitnessRegions randomly gets a store's n witness regions.
func (r *RegionsInfo) RandWitnessRegions(storeID uint64, ranges []keyutil.KeyRange) []*RegionInfo {
	r.st.RLock()
	defer r.st.RUnlock()
	return r.witnesses[storeID].RandomRegions(randomRegionMaxRetry, ranges)
}

// GetLeader returns leader RegionInfo by storeID and regionID (now only used in test)
func (r *RegionsInfo) GetLeader(storeID uint64, region *RegionInfo) *RegionInfo {
	r.st.RLock()
	defer r.st.RUnlock()
	if leaders, ok := r.leaders[storeID]; ok {
		return leaders.find(&regionItem{RegionInfo: region}).RegionInfo
	}
	return nil
}

// GetFollower returns follower RegionInfo by storeID and regionID (now only used in test)
func (r *RegionsInfo) GetFollower(storeID uint64, region *RegionInfo) *RegionInfo {
	r.st.RLock()
	defer r.st.RUnlock()
	if followers, ok := r.followers[storeID]; ok {
		return followers.find(&regionItem{RegionInfo: region}).RegionInfo
	}
	return nil
}

// GetReadQueryNum returns read query num from this region
func (r *RegionInfo) GetReadQueryNum() uint64 {
	return GetReadQueryNum(r.queryStats)
}

// GetWriteQueryNum returns write query num from this region
func (r *RegionInfo) GetWriteQueryNum() uint64 {
	return GetWriteQueryNum(r.queryStats)
}

// GetReadQueryNum returns read query num from this QueryStats
func GetReadQueryNum(stats *pdpb.QueryStats) uint64 {
	if stats == nil {
		return 0
	}
	return stats.Coprocessor + stats.Get + stats.Scan
}

// GetWriteQueryNum returns write query num from this QueryStats
func GetWriteQueryNum(stats *pdpb.QueryStats) uint64 {
	if stats == nil {
		return 0
	}
	return stats.Put + stats.Delete + stats.DeleteRange + // raw
		stats.AcquirePessimisticLock + stats.Commit + stats.Prewrite + stats.Rollback // txn
}

// GetLoads returns loads from region
func (r *RegionInfo) GetLoads() []float64 {
	return []float64{
		float64(r.GetBytesRead()),
		float64(r.GetKeysRead()),
		float64(r.GetReadQueryNum()),
		float64(r.GetBytesWritten()),
		float64(r.GetKeysWritten()),
		float64(r.GetWriteQueryNum()),
		float64(r.GetReadCPUUsage()),
		0, // RegionWriteCPU: reserved, not yet reported by TiKV
	}
}

// GetWriteLoads returns write loads from region
func (r *RegionInfo) GetWriteLoads() []float64 {
	return []float64{
		0,
		0,
		0,
		float64(r.GetBytesWritten()),
		float64(r.GetKeysWritten()),
		float64(r.GetWriteQueryNum()),
		0,
		0, // RegionWriteCPU: reserved, not yet reported by TiKV
	}
}

// GetStoreLeaderCountByRange returns the number of leader regions that overlap with the range [startKey, endKey).
func (r *RegionsInfo) GetStoreLeaderCountByRange(storeID uint64, startKey, endKey []byte) int {
	r.st.RLock()
	defer r.st.RUnlock()
	if leaders, ok := r.leaders[storeID]; ok {
		return leaders.GetCountByRange(startKey, endKey)
	}
	return 0
}

// GetStorePeerCountByRange returns the number of regions that overlap with the range [startKey, endKey).
func (r *RegionsInfo) GetStorePeerCountByRange(storeID uint64, startKey, endKey []byte) int {
	r.st.RLock()
	defer r.st.RUnlock()
	sum := 0
	if leaders, ok := r.leaders[storeID]; ok {
		sum += leaders.GetCountByRange(startKey, endKey)
	}
	if followers, ok := r.followers[storeID]; ok {
		sum += followers.GetCountByRange(startKey, endKey)
	}
	if learners, ok := r.learners[storeID]; ok {
		sum += learners.GetCountByRange(startKey, endKey)
	}
	return sum
}

// GetStoreLearnerCountByRange returns the number of learner regions that overlap with the range [startKey, endKey).
func (r *RegionsInfo) GetStoreLearnerCountByRange(storeID uint64, startKey, endKey []byte) int {
	r.st.RLock()
	defer r.st.RUnlock()
	if learners, ok := r.learners[storeID]; ok {
		return learners.GetCountByRange(startKey, endKey)
	}
	return 0
}

// GetRegionCount returns the number of regions that overlap with the range [startKey, endKey).
func (r *RegionsInfo) GetRegionCount(startKey, endKey []byte) int {
	r.t.RLock()
	defer r.t.RUnlock()
	return r.tree.GetCountByRange(startKey, endKey)
}

// ScanRegions scans regions intersecting [start key, end key), returns at most
// `limit` regions. limit <= 0 means no limit.
func (r *RegionsInfo) ScanRegions(startKey, endKey []byte, limit int) []*RegionInfo {
	r.t.RLock()
	defer r.t.RUnlock()
	var res []*RegionInfo
	r.tree.scanRange(startKey, func(region *RegionInfo) bool {
		if len(endKey) > 0 && bytes.Compare(region.GetStartKey(), endKey) >= 0 {
			return false
		}
		if limit > 0 && len(res) >= limit {
			return false
		}
		res = append(res, region)
		return true
	})
	return res
}

// BatchScanRegions scans regions in given key pairs, returns at most `limit` regions.
// limit <= 0 means no limit.
// The given key pairs should be non-overlapping.
func (r *RegionsInfo) BatchScanRegions(keyRanges *keyutil.KeyRanges, opts ...BatchScanRegionsOptionFunc) ([]*RegionInfo, error) {
	keyRanges.Merge()
	krs := keyRanges.Ranges()
	res := make([]*RegionInfo, 0, len(krs))

	scanOptions := &batchScanRegionsOptions{}
	for _, opt := range opts {
		opt(scanOptions)
	}

	r.t.RLock()
	defer r.t.RUnlock()
	for _, keyRange := range krs {
		regions, err := scanRegion(r.tree, keyRange, scanOptions.limit, scanOptions.outputMustContainAllKeyRange)
		if err != nil {
			return nil, err
		}
		if len(res) > 0 && len(regions) > 0 && res[len(res)-1].meta.Id == regions[0].meta.Id {
			// skip the region that has been scanned
			regions = regions[1:]
		}
		res = append(res, regions...)
		if scanOptions.limit > 0 && len(res) >= scanOptions.limit {
			res = res[:scanOptions.limit]
			return res, nil
		}
	}
	return res, nil
}

func scanRegion(regionTree *regionTree, keyRange *keyutil.KeyRange, limit int, outputMustContainAllKeyRange bool) ([]*RegionInfo, error) {
	var (
		res        []*RegionInfo
		lastRegion = &RegionInfo{
			meta: &metapb.Region{EndKey: keyRange.StartKey},
		}
		exceedLimit = func() bool { return limit > 0 && len(res) >= limit }
		err         error
	)
	regionTree.scanRange(keyRange.StartKey, func(region *RegionInfo) bool {
		if len(keyRange.EndKey) > 0 && len(region.GetStartKey()) > 0 &&
			bytes.Compare(region.GetStartKey(), keyRange.EndKey) >= 0 {
			return false
		}
		if exceedLimit() {
			return false
		}
		if len(lastRegion.GetEndKey()) > 0 && len(region.GetStartKey()) > 0 &&
			bytes.Compare(region.GetStartKey(), lastRegion.GetEndKey()) > 0 {
			err = errs.ErrRegionNotAdjacent.FastGen(
				"key range[%x, %x) found a hole region between region[%x, %x) and region[%x, %x)",
				keyRange.StartKey, keyRange.EndKey,
				lastRegion.GetStartKey(), lastRegion.GetEndKey(),
				region.GetStartKey(), region.GetEndKey())
			log.Warn("scan regions failed", zap.Bool("contain-all-key-range",
				outputMustContainAllKeyRange), zap.Error(err))
			if outputMustContainAllKeyRange {
				return false
			}
		}

		lastRegion = region
		res = append(res, region)
		return true
	})
	if outputMustContainAllKeyRange && err != nil {
		return nil, err
	}

	if !(exceedLimit()) && len(keyRange.EndKey) > 0 && len(lastRegion.GetEndKey()) > 0 &&
		bytes.Compare(lastRegion.GetEndKey(), keyRange.EndKey) < 0 {
		err = errs.ErrRegionNotAdjacent.FastGen(
			"key range[%x, %x) found a hole region in the last, the last scanned region is [%x, %x), [%x, %x) is missing",
			keyRange.StartKey, keyRange.EndKey,
			lastRegion.GetStartKey(), lastRegion.GetEndKey(),
			lastRegion.GetEndKey(), keyRange.EndKey)
		log.Warn("scan regions failed", zap.Bool("contain-all-key-range",
			outputMustContainAllKeyRange), zap.Error(err))
		if outputMustContainAllKeyRange {
			return nil, err
		}
	}

	return res, nil
}

// ScanRegionWithIterator scans from the first region containing or behind start key,
// until iterator returns false.
func (r *RegionsInfo) ScanRegionWithIterator(startKey []byte, iterator func(region *RegionInfo) bool) {
	r.t.RLock()
	defer r.t.RUnlock()
	r.tree.scanRange(startKey, iterator)
}

// GetRegionSizeByRange scans regions intersecting [start key, end key), returns the total region size of this range.
func (r *RegionsInfo) GetRegionSizeByRange(startKey, endKey []byte) int64 {
	if len(startKey) == 0 && len(endKey) == 0 {
		r.t.RLock()
		defer r.t.RUnlock()
		return r.tree.totalSize
	}
	var size int64
	for {
		r.t.RLock()
		var cnt int
		r.tree.scanRange(startKey, func(region *RegionInfo) bool {
			if len(endKey) > 0 && bytes.Compare(region.GetStartKey(), endKey) >= 0 {
				return false
			}
			if cnt >= ScanRegionLimit {
				return false
			}
			cnt++
			startKey = region.GetEndKey()
			size += region.GetApproximateSize()
			return true
		})
		r.t.RUnlock()
		if cnt == 0 {
			break
		}
		if len(startKey) == 0 {
			break
		}
	}

	return size
}

// metrics default poll interval
const defaultPollInterval = 15 * time.Second

// CollectWaitLockMetrics collects the metrics of waiting time for lock
func (r *RegionsInfo) CollectWaitLockMetrics() {
	regionsLockTotalWaitTime := r.t.totalWaitTime.Load()
	regionsLockCount := r.t.lockCount.Load()

	lastRegionsLockTotalWaitTime := r.t.lastTotalWaitTime.Load()
	lastsRegionsLockCount := r.t.lastLockCount.Load()

	subRegionsLockTotalWaitTime := r.st.totalWaitTime.Load()
	subRegionsLockCount := r.st.lockCount.Load()

	lastSubRegionsLockTotalWaitTime := r.st.lastTotalWaitTime.Load()
	lastSubRegionsLockCount := r.st.lastLockCount.Load()

	// update last metrics
	r.t.lastTotalWaitTime.Store(regionsLockTotalWaitTime)
	r.t.lastLockCount.Store(regionsLockCount)
	r.st.lastTotalWaitTime.Store(subRegionsLockTotalWaitTime)
	r.st.lastLockCount.Store(subRegionsLockCount)

	// skip invalid situation like initial status
	if lastRegionsLockTotalWaitTime == 0 || lastsRegionsLockCount == 0 || lastSubRegionsLockTotalWaitTime == 0 || lastSubRegionsLockCount == 0 ||
		regionsLockTotalWaitTime-lastRegionsLockTotalWaitTime < 0 || regionsLockTotalWaitTime-lastRegionsLockTotalWaitTime > int64(defaultPollInterval) ||
		subRegionsLockTotalWaitTime-lastSubRegionsLockTotalWaitTime < 0 || subRegionsLockTotalWaitTime-lastSubRegionsLockTotalWaitTime > int64(defaultPollInterval) {
		return
	}

	waitRegionsLockDurationSum.Add(time.Duration(regionsLockTotalWaitTime - lastRegionsLockTotalWaitTime).Seconds())
	waitRegionsLockCount.Add(float64(regionsLockCount - lastsRegionsLockCount))
	waitSubRegionsLockDurationSum.Add(time.Duration(subRegionsLockTotalWaitTime - lastSubRegionsLockTotalWaitTime).Seconds())
	waitSubRegionsLockCount.Add(float64(subRegionsLockCount - lastSubRegionsLockCount))
}

// GetAdjacentRegions returns region's info that is adjacent with specific region
func (r *RegionsInfo) GetAdjacentRegions(region *RegionInfo) (prev, next *RegionInfo) {
	r.t.RLock()
	defer r.t.RUnlock()
	p, n := r.tree.getAdjacentRegions(region)
	// check key to avoid key range hole
	if p != nil && bytes.Equal(p.GetEndKey(), region.GetStartKey()) {
		prev = p.RegionInfo
	}
	if n != nil && bytes.Equal(region.GetEndKey(), n.GetStartKey()) {
		next = n.RegionInfo
	}
	return prev, next
}

// HasRangeHoles reports whether the cached Regions leave any key range uncovered.
func (r *RegionsInfo) HasRangeHoles() bool {
	r.t.RLock()
	defer r.t.RUnlock()
	return r.tree.length() == 0 || r.rangeHoles > 0
}

// GetRangeHoles returns all range holes, i.e the key ranges without any region info.
func (r *RegionsInfo) GetRangeHoles() [][]string {
	r.t.RLock()
	defer r.t.RUnlock()
	var (
		rangeHoles = make([][]string, 0)
		lastEndKey = []byte("")
	)
	// Start from the zero byte.
	r.tree.scanRange(lastEndKey, func(region *RegionInfo) bool {
		startKey := region.GetStartKey()
		// The last end key should equal to the next start key.
		// Otherwise it would mean there is a range hole between them.
		if !bytes.Equal(lastEndKey, startKey) {
			rangeHoles = append(rangeHoles, []string{HexRegionKeyStr(lastEndKey), HexRegionKeyStr(startKey)})
		}
		lastEndKey = region.GetEndKey()
		return true
	})
	// If the last end key is not empty, it means there is a range hole at the end.
	if len(lastEndKey) > 0 {
		rangeHoles = append(rangeHoles, []string{HexRegionKeyStr(lastEndKey), ""})
	}
	return rangeHoles
}

// GetAverageRegionSize returns the average region approximate size.
func (r *RegionsInfo) GetAverageRegionSize() int64 {
	r.t.RLock()
	defer r.t.RUnlock()
	if r.tree.length() == 0 {
		return 0
	}
	return r.tree.TotalSize() / int64(r.tree.length())
}

// ValidRegion is used to decide if the region is valid.
func (r *RegionsInfo) ValidRegion(region *metapb.Region) error {
	startKey := region.GetStartKey()
	currentRegion := r.GetRegionByKey(startKey)
	if currentRegion == nil {
		return errors.Errorf("region not found, request region: %v", logutil.RedactStringer(RegionToHexMeta(region)))
	}
	// If the request epoch is less than current region epoch, then returns an error.
	regionEpoch := region.GetRegionEpoch()
	currentEpoch := currentRegion.GetMeta().GetRegionEpoch()
	if regionEpoch.GetVersion() < currentEpoch.GetVersion() ||
		regionEpoch.GetConfVer() < currentEpoch.GetConfVer() {
		return errors.Errorf("invalid region epoch, request: %v, current: %v", regionEpoch, currentEpoch)
	}
	return nil
}

// DiffRegionPeersInfo return the difference of peers info  between two RegionInfo
func DiffRegionPeersInfo(origin *RegionInfo, other *RegionInfo) string {
	var ret []string
	for _, a := range origin.meta.Peers {
		both := false
		for _, b := range other.meta.Peers {
			if reflect.DeepEqual(a, b) {
				both = true
				break
			}
		}
		if !both {
			ret = append(ret, fmt.Sprintf("Remove peer:{%v}", a))
		}
	}
	for _, b := range other.meta.Peers {
		both := false
		for _, a := range origin.meta.Peers {
			if reflect.DeepEqual(a, b) {
				both = true
				break
			}
		}
		if !both {
			ret = append(ret, fmt.Sprintf("Add peer:{%v}", b))
		}
	}
	return strings.Join(ret, ",")
}

// DiffRegionKeyInfo return the difference of key info between two RegionInfo
func DiffRegionKeyInfo(origin *RegionInfo, other *RegionInfo) string {
	var ret []string
	if !bytes.Equal(origin.meta.StartKey, other.meta.StartKey) {
		ret = append(ret, fmt.Sprintf("StartKey Changed:{%s} -> {%s}", HexRegionKey(origin.meta.StartKey), HexRegionKey(other.meta.StartKey)))
	} else {
		ret = append(ret, fmt.Sprintf("StartKey:{%s}", HexRegionKey(origin.meta.StartKey)))
	}
	if !bytes.Equal(origin.meta.EndKey, other.meta.EndKey) {
		ret = append(ret, fmt.Sprintf("EndKey Changed:{%s} -> {%s}", HexRegionKey(origin.meta.EndKey), HexRegionKey(other.meta.EndKey)))
	} else {
		ret = append(ret, fmt.Sprintf("EndKey:{%s}", HexRegionKey(origin.meta.EndKey)))
	}

	return strings.Join(ret, ", ")
}

// ToUpperASCIIInplace bytes.ToUpper but zero-cost
func ToUpperASCIIInplace(s []byte) []byte {
	hasLower := false
	for i := range s {
		c := s[i]
		hasLower = hasLower || ('a' <= c && c <= 'z')
	}

	if !hasLower {
		return s
	}
	var c byte
	for i := range s {
		c = s[i]
		if 'a' <= c && c <= 'z' {
			c -= 'a' - 'A'
		}
		s[i] = c
	}
	return s
}

// EncodeToString overrides hex.EncodeToString implementation. Difference: returns []byte, not string
func EncodeToString(src []byte) []byte {
	dst := make([]byte, hex.EncodedLen(len(src)))
	hex.Encode(dst, src)
	return dst
}

// HexRegionKey converts region key to hex format. Used for formatting region in
// logs.
func HexRegionKey(key []byte) []byte {
	return ToUpperASCIIInplace(EncodeToString(key))
}

// HexRegionKeyStr converts region key to hex format. Used for formatting region in
// logs.
func HexRegionKeyStr(key []byte) string {
	return string(HexRegionKey(key))
}

// RegionToHexMeta converts a region meta's keys to hex format. Used for formatting
// region in logs.
func RegionToHexMeta(meta *metapb.Region) HexRegionMeta {
	if meta == nil {
		return HexRegionMeta{}
	}
	return HexRegionMeta{meta}
}

// HexRegionMeta is a region meta in the hex format. Used for formatting region in logs.
type HexRegionMeta struct {
	*metapb.Region
}

func (h HexRegionMeta) String() string {
	meta := typeutil.DeepClone(h.Region, RegionFactory)
	meta.StartKey = HexRegionKey(meta.StartKey)
	meta.EndKey = HexRegionKey(meta.EndKey)
	return strings.TrimSpace(proto.CompactTextString(meta))
}

// RegionsToHexMeta converts regions' meta keys to hex format. Used for formatting
// region in logs.
func RegionsToHexMeta(regions []*metapb.Region) HexRegionsMeta {
	hexRegionMetas := make([]*metapb.Region, len(regions))
	copy(hexRegionMetas, regions)
	return hexRegionMetas
}

// HexRegionsMeta is a slice of regions' meta in the hex format. Used for formatting
// region in logs.
type HexRegionsMeta []*metapb.Region

func (h HexRegionsMeta) String() string {
	var b strings.Builder
	for _, r := range h {
		meta := typeutil.DeepClone(r, RegionFactory)
		meta.StartKey = HexRegionKey(meta.StartKey)
		meta.EndKey = HexRegionKey(meta.EndKey)
		b.WriteString(proto.CompactTextString(meta))
	}
	return strings.TrimSpace(b.String())
}

// NeedTransferWitnessLeader is used to judge if the region's leader is a witness
func NeedTransferWitnessLeader(region *RegionInfo) bool {
	if region == nil || region.GetLeader() == nil {
		return false
	}
	return region.GetLeader().IsWitness
}

// SplitRegions split a set of RegionInfo by the middle of regionKey. Only for test purpose.
func SplitRegions(regions []*RegionInfo) []*RegionInfo {
	results := make([]*RegionInfo, 0, len(regions)*2)
	for _, region := range regions {
		start, end := byte(0), byte(math.MaxUint8)
		if len(region.GetStartKey()) > 0 {
			start = region.GetStartKey()[0]
		}
		if len(region.GetEndKey()) > 0 {
			end = region.GetEndKey()[0]
		}
		middle := []byte{start/2 + end/2}
		left := region.Clone()
		left.meta.Id = region.GetID() + uint64(len(regions))
		left.meta.EndKey = middle
		left.meta.RegionEpoch.Version++
		right := region.Clone()
		right.meta.Id = region.GetID() + uint64(len(regions)*2)
		right.meta.StartKey = middle
		right.meta.RegionEpoch.Version++
		results = append(results, left, right)
	}
	return results
}

// MergeRegions merge a set of RegionInfo by regionKey. Only for test purpose.
func MergeRegions(regions []*RegionInfo) []*RegionInfo {
	results := make([]*RegionInfo, 0, len(regions)/2)
	for i := 0; i < len(regions); i += 2 {
		left := regions[i]
		right := regions[i]
		if i+1 < len(regions) {
			right = regions[i+1]
		}
		region := &RegionInfo{meta: &metapb.Region{
			Id:       left.GetID(),
			StartKey: left.GetStartKey(),
			EndKey:   right.GetEndKey(),
			Peers:    left.meta.Peers,
		}}
		if left.GetRegionEpoch().GetVersion() > right.GetRegionEpoch().GetVersion() {
			region.meta.RegionEpoch = left.GetRegionEpoch()
		} else {
			region.meta.RegionEpoch = right.GetRegionEpoch()
		}
		region.meta.RegionEpoch.Version++
		region.leader = left.leader
		results = append(results, region)
	}
	return results
}

// NewTestRegionInfo creates a new RegionInfo for test purpose.
func NewTestRegionInfo(regionID, storeID uint64, start, end []byte, opts ...RegionCreateOption) *RegionInfo {
	leader := &metapb.Peer{
		Id:      regionID,
		StoreId: storeID,
	}
	metaRegion := &metapb.Region{
		Id:          regionID,
		StartKey:    start,
		EndKey:      end,
		Peers:       []*metapb.Peer{leader},
		RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 1},
	}
	return NewRegionInfo(metaRegion, leader, opts...)
}
