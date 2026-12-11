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

package statistics

import (
	"container/list"
	"context"
	"fmt"
	"math"
	"slices"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/smallnest/chanx"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/slice"
	"github.com/tikv/pd/pkg/statistics/utils"
)

const (
	// TopNN is the threshold which means we can get hot threshold from store.
	TopNN = 60
	// HotThresholdRatio is used to calculate hot thresholds
	HotThresholdRatio = 0.8

	rollingWindowsSize = 5

	// gcColdPeerSweepBatch bounds region lookups performed by one read-cache GC.
	gcColdPeerSweepBatch = 10000

	// HotRegionReportMinInterval is used for the simulator and test
	HotRegionReportMinInterval = 3

	queueCap = 20000
)

// ThresholdsUpdateInterval is the default interval to update thresholds.
// the refresh interval should be less than store heartbeat interval to keep the next calculate must use the latest threshold.
var ThresholdsUpdateInterval = 8 * time.Second

// denoising is an option to calculate flow base on the real heartbeats.
var denoising uint32 = 1

func isDenoisingEnabled() bool {
	return atomic.LoadUint32(&denoising) == 1
}

// DisableDenoising disables the denoising feature.
// It is used for the simulator and test.
func DisableDenoising() {
	atomic.CompareAndSwapUint32(&denoising, 1, 0)
}

type thresholds struct {
	updatedTime time.Time
	rates       []float64
	topNLen     int
	metrics     [utils.DimLen + 1]prometheus.Gauge // 0 is for byte, 1 is for key, 2 is for query, 3 is for cpu, 4 is for total length.
}

// hotRegionInfo references only the immutable region metadata used by
// HotPeerCache. Asynchronous tasks can retain it without keeping the much
// larger RegionInfo and its heartbeat statistics alive.
type hotRegionInfo struct {
	meta          *metapb.Region
	leaderStoreID uint64
	// leaderTransferred is captured before the region heartbeat is published.
	leaderTransferred bool
}

type coldPeerKey struct {
	storeID  uint64
	regionID uint64
}

// readRegionMeta identifies immutable metadata already matched by cached samples.
type readRegionMeta struct {
	meta          *metapb.Region
	leaderStoreID uint64
}

func newHotRegionInfo(region *core.RegionInfo) *hotRegionInfo {
	return &hotRegionInfo{
		meta:          region.GetMeta(),
		leaderStoreID: region.GetLeader().GetStoreId(),
	}
}

func (r *hotRegionInfo) id() uint64 {
	return r.meta.GetId()
}

func (r *hotRegionInfo) storeCount() int {
	return len(r.meta.GetPeers())
}

func (r *hotRegionInfo) containsStore(storeID uint64) bool {
	for _, peer := range r.meta.GetPeers() {
		if peer.GetStoreId() == storeID {
			return true
		}
	}
	return false
}

func (r *hotRegionInfo) storeID(i int) uint64 {
	return r.meta.GetPeers()[i].GetStoreId()
}

// HotPeerCache saves the hot peer's statistics.
type HotPeerCache struct {
	kind           utils.RWType
	cluster        *core.BasicCluster
	peersOfStore   map[uint64]*utils.TopN         // storeID -> hot peers
	peersOfRegion  map[uint64][]*HotPeerStat      // regionID -> cached peers
	regionsOfStore map[uint64]map[uint64]struct{} // storeID -> regionIDs
	// coldPeersOfStore indexes cold peers by store and keeps each candidate's
	// position in coldPeerSweepQueue. This lets gc() visit a bounded batch
	// without scanning or copying a store's full TopN.
	coldPeersOfStore   map[uint64]map[uint64]*list.Element // storeID -> regionID -> sweep queue element
	coldPeerSweepQueue list.List
	topNTTL            time.Duration
	taskQueue          *chanx.UnboundedChan[func(*HotPeerCache)]
	thresholdsOfStore  map[uint64]*thresholds                           // storeID -> thresholds
	metrics            map[uint64][utils.ActionTypeLen]prometheus.Gauge // storeID -> metrics
	lastGCTime         time.Time
	// Sample updates invalidate this read-cache-owned metadata index.
	readRegions map[uint64]readRegionMeta
	// Only HotCache-managed read caches reconcile accepted routing metadata.
	managedRead bool
	// The read owner reuses lookup buffers across metadata refreshes. Region
	// pointers are cleared after use so the buffers do not retain snapshots.
	readMetadataIDs     []uint64
	readMetadataRegions []*core.RegionInfo
}

// NewHotPeerCache creates a HotPeerCache
func NewHotPeerCache(ctx context.Context, cluster *core.BasicCluster, kind utils.RWType) *HotPeerCache {
	return &HotPeerCache{
		kind:              kind,
		cluster:           cluster,
		peersOfStore:      make(map[uint64]*utils.TopN),
		peersOfRegion:     make(map[uint64][]*HotPeerStat),
		regionsOfStore:    make(map[uint64]map[uint64]struct{}),
		coldPeersOfStore:  make(map[uint64]map[uint64]*list.Element),
		taskQueue:         chanx.NewUnboundedChan[func(*HotPeerCache)](ctx, queueCap),
		thresholdsOfStore: make(map[uint64]*thresholds),
		topNTTL:           time.Duration(3*kind.ReportInterval()) * time.Second,
		metrics:           make(map[uint64][utils.ActionTypeLen]prometheus.Gauge),
	}
}

// GetHotPeerStats returns the read or write statistics for hot regions.
// It returns a map where the keys are store IDs and the values are slices of HotPeerStat.
func (f *HotPeerCache) GetHotPeerStats(minHotDegree int) map[uint64][]*HotPeerStat {
	res := make(map[uint64][]*HotPeerStat, len(f.peersOfStore))
	defaultAntiCount := f.kind.DefaultAntiCount()
	for storeID, peers := range f.peersOfStore {
		stat := make([]*HotPeerStat, 0, peers.Len())
		peers.Range(func(v utils.TopNItem) bool {
			if peer := v.(*HotPeerStat); peer.HotDegree >= minHotDegree && !peer.inCold && peer.AntiCount == defaultAntiCount && peer.readRole != readRoleInvalid {
				stat = append(stat, peer)
			}
			return true
		})
		res[storeID] = stat
	}
	return res
}

// UpdateStat updates the stat cache.
func (f *HotPeerCache) UpdateStat(item *HotPeerStat) {
	switch item.actionType {
	case utils.Remove:
		f.removeItem(item)
		item.Log("region heartbeat remove from cache")
	case utils.Add, utils.Update:
		f.putItem(item)
		item.Log("region heartbeat update")
	default:
		return
	}
	f.incMetrics(item.actionType, item.StoreID)
	f.gc()
}

func (f *HotPeerCache) incMetrics(action utils.ActionType, storeID uint64) {
	if _, ok := f.metrics[storeID]; !ok {
		store := storeTag(storeID)
		kind := f.kind.String()
		f.metrics[storeID] = [utils.ActionTypeLen]prometheus.Gauge{
			utils.Add:    hotCacheStatusGauge.WithLabelValues("add_item", store, kind),
			utils.Remove: hotCacheStatusGauge.WithLabelValues("remove_item", store, kind),
			utils.Update: hotCacheStatusGauge.WithLabelValues("update_item", store, kind),
		}
	}
	f.metrics[storeID][action].Inc()
}

// CollectExpiredItems returns removal descriptors for peers no longer in the region.
func (f *HotPeerCache) CollectExpiredItems(region *core.RegionInfo) []*HotPeerStat {
	regionInfo := newHotRegionInfo(region)
	return f.collectExpiredItemsForRegion(regionInfo)
}

func (f *HotPeerCache) collectExpiredItemsForRegion(region *hotRegionInfo) []*HotPeerStat {
	regionID := region.id()
	items := make([]*HotPeerStat, 0)
	for _, item := range f.peersOfRegion[regionID] {
		if !region.containsStore(item.StoreID) {
			removed := *item
			removed.actionType = utils.Remove
			items = append(items, &removed)
		}
	}
	return items
}

// CheckPeerFlow checks the flow information of a peer.
// Notice: CheckPeerFlow couldn't be used concurrently.
// CheckPeerFlow will update oldItem's rollingLoads into newItem, thus we should use write lock here.
func (f *HotPeerCache) CheckPeerFlow(region *core.RegionInfo, peers []*metapb.Peer, deltaLoads []float64, interval uint64) []*HotPeerStat {
	if isDenoisingEnabled() && interval < HotRegionReportMinInterval { // for test or simulator purpose
		return nil
	}
	peerStoreIDs := make([]uint64, len(peers))
	for i, peer := range peers {
		peerStoreIDs[i] = peer.GetStoreId()
	}
	regionInfo := newHotRegionInfo(region)
	metadata := f.refreshReadMetadataForStores(peerStoreIDs, []uint64{region.GetID()})
	return f.checkPeerFlowForRegion(regionInfo, peerStoreIDs, deltaLoads, interval, metadata)
}

func (f *HotPeerCache) checkPeerFlowForRegion(region *hotRegionInfo, peerStoreIDs []uint64, deltaLoads []float64, interval uint64, metadata map[uint64]*core.RegionInfo) []*HotPeerStat {
	if isDenoisingEnabled() && interval < HotRegionReportMinInterval { // for test or simulator purpose
		return nil
	}
	regionID := region.id()

	peerCount := len(peerStoreIDs)
	if peerStoreIDs == nil {
		peerCount = region.storeCount()
	}
	stats := make([]*HotPeerStat, 0, peerCount)
	for i := range peerCount {
		var storeID uint64
		if i < len(peerStoreIDs) {
			storeID = peerStoreIDs[i]
		} else {
			storeID = region.storeID(i)
		}
		// A tombstoned store can still show up as a peer here: the leader reporting
		// this region may not have caught up with a raft config change removing it
		// yet. Skip it so gc() cleaning up its entries at bury time doesn't get
		// undone by the very next heartbeat from this region's (live) leader. A
		// store the cluster doesn't know about yet is a different case (e.g. a
		// target store for an in-flight add-peer) and isn't skipped here.
		if store := f.cluster.GetStore(storeID); store != nil && store.IsRemoved() {
			continue
		}
		oldItem := f.getOldHotPeerStat(regionID, storeID)
		directOldItem := oldItem
		var peerID uint64
		if f.managedRead {
			for _, peer := range region.meta.GetPeers() {
				if peer.GetStoreId() == storeID {
					peerID = peer.GetId()
					break
				}
			}
		}
		replaced := peerID != 0 && oldItem != nil && oldItem.peerID != 0 && oldItem.peerID != peerID
		if replaced {
			oldItem = nil
		}

		// check whether the peer is allowed to be inherited
		source := utils.Direct
		if oldItem == nil && !replaced {
			oldItem, source = f.findOldHotPeerStatForInheritance(region)
		}
		// check new item whether is hot
		if oldItem == nil {
			// The first write sample after a transfer can contain historical
			// writes. Do not admit it or let it influence adaptive thresholds.
			if f.kind == utils.Write && region.leaderTransferred {
				continue
			}
			regionStats := f.kind.RegionStats()
			thresholds := f.calcHotThresholdsWithMetadata(storeID, metadata)
			isHot := slice.AnyOf(regionStats, func(i int) bool {
				return deltaLoads[regionStats[i]]/float64(interval) >= thresholds[i]
			})
			if !isHot {
				continue
			}
		}
		sampledLeader := region.leaderStoreID == storeID
		role := readRoleSampled
		if f.managedRead {
			role = readRoleForRegion(sampledLeader, peerID, storeID, metadata[regionID])
			if role == readRoleInvalid {
				continue
			}
		}
		if replaced {
			removed := *directOldItem
			removed.actionType = utils.Remove
			stats = append(stats, &removed)
		}

		newItem := &HotPeerStat{
			StoreID:       storeID,
			RegionID:      regionID,
			Loads:         f.kind.GetLoadRates(deltaLoads, interval),
			sampledLeader: sampledLeader,
			readRole:      role,
			peerID:        peerID,
			actionType:    utils.Update,
			stores:        make([]uint64, region.storeCount()),
		}
		for i := range region.storeCount() {
			newItem.stores[i] = region.storeID(i)
		}
		if oldItem == nil {
			stats = append(stats, f.updateNewHotPeerStat(newItem, deltaLoads, time.Duration(interval)*time.Second))
			continue
		}
		stats = append(stats, f.updateHotPeerStat(region, newItem, oldItem, deltaLoads, time.Duration(interval)*time.Second, source, metadata))
	}
	return stats
}

// CheckColdPeer checks the collect the un-heartbeat peer and maintain it.
func (f *HotPeerCache) CheckColdPeer(storeID uint64, reportRegions map[uint64]*core.RegionInfo, interval uint64) (ret []*HotPeerStat) {
	return checkColdPeerForReportedRegions(f, storeID, reportRegions, interval)
}

func (f *HotPeerCache) checkColdPeerByRegionIDs(storeID uint64, reportedRegions map[uint64]struct{}, interval uint64) (ret []*HotPeerStat) {
	return checkColdPeerForReportedRegions(f, storeID, reportedRegions, interval)
}

func checkColdPeerForReportedRegions[T any](f *HotPeerCache, storeID uint64, reportedRegions map[uint64]T, interval uint64) (ret []*HotPeerStat) {
	// for test or simulator purpose
	if isDenoisingEnabled() && interval < HotRegionReportMinInterval {
		return
	}
	previousHotStat, ok := f.regionsOfStore[storeID]
	// There is no need to continue since the store doesn't have any hot regions.
	if !ok {
		return
	}
	var metadata map[uint64]*core.RegionInfo
	if f.managedRead {
		var missing []uint64
		for regionID := range previousHotStat {
			if _, reported := reportedRegions[regionID]; !reported {
				missing = append(missing, regionID)
			}
		}
		if len(missing) == 0 {
			return
		}
		// Cold samples must validate every affected peer, including peers
		// outside the threshold frontier, before renewing sample history.
		metadata = f.refreshReadMetadataForStores([]uint64{storeID}, missing)
	}
	// Check if the original hot regions are still reported by the store heartbeat.
	for regionID := range previousHotStat {
		// If it's not reported, we need to update the original information.
		if _, ok := reportedRegions[regionID]; !ok {
			oldItem := f.getOldHotPeerStat(regionID, storeID)
			// The region is not hot in the store, do nothing.
			if oldItem == nil || oldItem.readRole == readRoleInvalid {
				continue
			}

			// update the original hot peer, and mark it as cold.
			newItem := &HotPeerStat{
				StoreID:  storeID,
				RegionID: regionID,
				// use 0 to make the cold newItem won't affect the loads.
				Loads:         make([]float64, len(oldItem.Loads)),
				sampledLeader: oldItem.sampledLeader,
				readRole:      oldItem.readRole,
				peerID:        oldItem.peerID,
				actionType:    utils.Update,
				inCold:        true,
				stores:        oldItem.stores,
			}
			deltaLoads := make([]float64, utils.RegionStatCount)
			thresholds := f.calcHotThresholdsWithMetadata(storeID, metadata)
			source := utils.Direct
			for dim, kind := range f.kind.RegionStats() {
				deltaLoads[kind] = thresholds[dim] * float64(interval)
			}
			stat := f.updateHotPeerStat(nil, newItem, oldItem, deltaLoads, time.Duration(interval)*time.Second, source, metadata)
			if stat != nil {
				ret = append(ret, stat)
			}
		}
	}
	return
}

func (f *HotPeerCache) collectMetrics() {
	for _, thresholds := range f.thresholdsOfStore {
		thresholds.metrics[utils.ByteDim].Set(thresholds.rates[utils.ByteDim])
		thresholds.metrics[utils.KeyDim].Set(thresholds.rates[utils.KeyDim])
		thresholds.metrics[utils.QueryDim].Set(thresholds.rates[utils.QueryDim])
		thresholds.metrics[utils.CPUDim].Set(thresholds.rates[utils.CPUDim])
		thresholds.metrics[utils.DimLen].Set(float64(thresholds.topNLen))
	}
}

func (f *HotPeerCache) getOldHotPeerStat(regionID, storeID uint64) *HotPeerStat {
	if hotPeers, ok := f.peersOfStore[storeID]; ok {
		if v := hotPeers.Get(regionID); v != nil {
			return v.(*HotPeerStat)
		}
	}
	return nil
}

func (f *HotPeerCache) calcHotThresholds(storeID uint64) []float64 {
	return f.calcHotThresholdsWithMetadata(storeID, nil)
}

func (f *HotPeerCache) calcHotThresholdsWithMetadata(storeID uint64, metadata map[uint64]*core.RegionInfo) []float64 {
	// check whether the thresholds is updated recently
	t, ok := f.thresholdsOfStore[storeID]
	if ok && time.Since(t.updatedTime) <= ThresholdsUpdateInterval {
		return t.rates
	}
	if f.managedRead {
		f.refreshReadThresholds(storeID, metadata)
	}
	// if no exist, or the thresholds is outdated, we need to update it.
	if !ok {
		store := storeTag(storeID)
		kind := f.kind.String()
		t = &thresholds{
			rates: make([]float64, utils.DimLen),
			metrics: [utils.DimLen + 1]prometheus.Gauge{
				utils.ByteDim:  hotCacheStatusGauge.WithLabelValues("byte-rate-threshold", store, kind),
				utils.KeyDim:   hotCacheStatusGauge.WithLabelValues("key-rate-threshold", store, kind),
				utils.QueryDim: hotCacheStatusGauge.WithLabelValues("query-rate-threshold", store, kind),
				utils.CPUDim:   hotCacheStatusGauge.WithLabelValues("cpu-rate-threshold", store, kind),
				utils.DimLen:   hotCacheStatusGauge.WithLabelValues("total_length", store, kind),
			},
		}
	}
	// update the thresholds
	f.thresholdsOfStore[storeID] = t
	t.updatedTime = time.Now()
	statKinds := f.kind.RegionStats()
	for dim, kind := range statKinds {
		t.rates[dim] = utils.MinHotThresholds[kind]
	}
	if tn, ok := f.peersOfStore[storeID]; ok {
		t.topNLen = tn.Len()
		if t.topNLen < TopNN {
			return t.rates
		}
		for i := range t.rates {
			if peer := tn.GetTopNMin(i).(*HotPeerStat); peer.readRole != readRoleInvalid {
				t.rates[i] = math.Max(peer.GetLoad(i)*HotThresholdRatio, t.rates[i])
			}
		}
	}
	return t.rates
}

// findOldHotPeerStatForInheritance checks cached peers before incoming peers.
func (f *HotPeerCache) findOldHotPeerStatForInheritance(region *hotRegionInfo) (*HotPeerStat, utils.SourceKind) {
	oldPeers := f.peersOfRegion[region.id()]
	var oldItem *HotPeerStat
	for _, peer := range oldPeers {
		oldItem = peer
		if oldItem != nil && oldItem.readRole != readRoleInvalid && oldItem.allowInherited {
			return oldItem, utils.Inherit
		}
	}
	peers := region.meta.GetPeers()
	for i, peer := range peers {
		storeID := peer.GetStoreId()
		if f.getRegionPeer(region.id(), storeID) != nil {
			continue
		}
		seen := false
		for _, previousPeer := range peers[:i] {
			if previousPeer.GetStoreId() == storeID {
				seen = true
				break
			}
		}
		if seen {
			continue
		}
		oldItem = f.getOldHotPeerStat(region.id(), storeID)
		if oldItem != nil && oldItem.readRole != readRoleInvalid && oldItem.allowInherited {
			return oldItem, utils.Inherit
		}
	}
	if oldItem != nil && oldItem.readRole == readRoleInvalid {
		oldItem = nil
	}
	return oldItem, utils.Direct
}

func (f *HotPeerCache) isOldColdPeer(oldItem *HotPeerStat, storeID uint64) bool {
	isOldPeer := func() bool {
		return slices.Contains(oldItem.stores, storeID)
	}
	isInHotCache := func() bool {
		return f.getRegionPeer(oldItem.RegionID, storeID) != nil
	}
	return isOldPeer() && !isInHotCache()
}

func (f *HotPeerCache) justTransferLeader(region *hotRegionInfo, oldItem *HotPeerStat) bool {
	if region == nil {
		return false
	}
	if f.kind == utils.Write && region.leaderTransferred {
		return true
	}
	if oldItem.sampledLeader { // old item is not nil according to the function
		return oldItem.StoreID != region.leaderStoreID
	}
	for _, oldItem := range f.peersOfRegion[region.id()] {
		if oldItem.readRole != readRoleInvalid && oldItem.sampledLeader {
			return oldItem.StoreID != region.leaderStoreID
		}
	}
	return false
}

func (f *HotPeerCache) isRegionHotWithAnyPeers(region *core.RegionInfo, hotDegree int) bool {
	for _, peer := range region.GetPeers() {
		if f.isRegionHotWithPeer(region, peer, hotDegree) {
			return true
		}
	}
	return false
}

func (f *HotPeerCache) isRegionHotWithPeer(region *core.RegionInfo, peer *metapb.Peer, hotDegree int) bool {
	if peer == nil {
		return false
	}
	if stat := f.getHotPeerStat(region.GetID(), peer.GetStoreId()); stat != nil {
		return stat.readRole != readRoleInvalid &&
			(!f.managedRead || stat.peerID == 0 || stat.peerID == peer.GetId()) && stat.HotDegree >= hotDegree
	}
	return false
}

func (f *HotPeerCache) getHotPeerStat(regionID, storeID uint64) *HotPeerStat {
	if peers, ok := f.peersOfStore[storeID]; ok {
		if stat := peers.Get(regionID); stat != nil {
			return stat.(*HotPeerStat)
		}
	}
	return nil
}

func (f *HotPeerCache) updateHotPeerStat(region *hotRegionInfo, newItem, oldItem *HotPeerStat, deltaLoads []float64, interval time.Duration, source utils.SourceKind, metadata map[uint64]*core.RegionInfo) *HotPeerStat {
	regionStats := f.kind.RegionStats()

	if source == utils.Inherit {
		for _, dim := range oldItem.rollingLoads {
			if dim != nil {
				newItem.rollingLoads = append(newItem.rollingLoads, dim.clone())
			} else {
				newItem.rollingLoads = append(newItem.rollingLoads, nil)
			}
		}
		newItem.allowInherited = false
	} else {
		newItem.rollingLoads = oldItem.rollingLoads
		newItem.allowInherited = oldItem.allowInherited
	}

	if f.justTransferLeader(region, oldItem) {
		newItem.lastTransferLeaderTime = time.Now()
		// skip the first heartbeat flow statistic after transfer leader, because its statistics are calculated by the last leader in this store and are inaccurate
		// maintain anticount and hotdegree to avoid store threshold and hot peer are unstable.
		// For write stat, as the stat is send by region heartbeat, the first heartbeat will be skipped.
		// For read stat, as the stat is send by store heartbeat, the first heartbeat won't be skipped.
		if f.kind == utils.Write {
			inheritItem(newItem, oldItem)
			return newItem
		}
	} else {
		newItem.lastTransferLeaderTime = oldItem.lastTransferLeaderTime
	}

	for i, k := range regionStats {
		newItem.rollingLoads[i].add(deltaLoads[k], interval)
	}

	isFull := newItem.rollingLoads[0].isFull(f.interval()) // The intervals of dims are the same, so it is only necessary to determine whether any of them
	if !isFull {
		// not update hot degree and anti count
		inheritItem(newItem, oldItem)
	} else {
		// If item is inCold, it means the pd didn't recv this item in the store heartbeat,
		// thus we make it colder
		if newItem.inCold {
			coldItem(newItem, oldItem)
		} else {
			thresholds := f.calcHotThresholdsWithMetadata(newItem.StoreID, metadata)
			if f.isOldColdPeer(oldItem, newItem.StoreID) {
				if newItem.isHot(thresholds) {
					initItem(newItem, f.kind.DefaultAntiCount())
				} else {
					newItem.actionType = utils.Remove
				}
			} else {
				if newItem.isHot(thresholds) {
					hotItem(newItem, oldItem, f.kind.DefaultAntiCount())
				} else {
					coldItem(newItem, oldItem)
				}
			}
		}
		newItem.clearLastAverage()
	}
	return newItem
}

func (f *HotPeerCache) updateNewHotPeerStat(newItem *HotPeerStat, deltaLoads []float64, interval time.Duration) *HotPeerStat {
	regionStats := f.kind.RegionStats()
	// interval is not 0 which is guaranteed by the caller.
	if interval.Seconds() >= float64(f.kind.ReportInterval()) {
		initItem(newItem, f.kind.DefaultAntiCount())
	}
	newItem.actionType = utils.Add
	newItem.rollingLoads = make([]*dimStat, utils.DimLen)
	for i, k := range regionStats {
		ds := newDimStat(f.interval())
		ds.add(deltaLoads[k], interval)
		if ds.isFull(f.interval()) {
			ds.clearLastAverage()
		}
		newItem.rollingLoads[i] = ds
	}
	return newItem
}

func (f *HotPeerCache) getRegionPeer(regionID, storeID uint64) *HotPeerStat {
	for _, peer := range f.peersOfRegion[regionID] {
		if peer.StoreID == storeID {
			return peer
		}
	}
	return nil
}

func (f *HotPeerCache) invalidateReadRegion(regionID uint64) {
	if !f.managedRead {
		return
	}
	delete(f.readRegions, regionID)
}

func (f *HotPeerCache) updateRegionPeer(item *HotPeerStat) {
	f.invalidateReadRegion(item.RegionID)
	peers := f.peersOfRegion[item.RegionID]
	for i, peer := range peers {
		if peer.StoreID == item.StoreID {
			peers[i] = item
			return
		}
	}
	f.peersOfRegion[item.RegionID] = append(peers, item)
}

func (f *HotPeerCache) removeRegionPeer(regionID, storeID uint64) {
	f.invalidateReadRegion(regionID)
	peers := f.peersOfRegion[regionID]
	for i, peer := range peers {
		if peer.StoreID != storeID {
			continue
		}
		copy(peers[i:], peers[i+1:])
		peers[len(peers)-1] = nil
		peers = peers[:len(peers)-1]
		if len(peers) == 0 {
			delete(f.peersOfRegion, regionID)
		} else {
			f.peersOfRegion[regionID] = peers
		}
		return
	}
}

func (f *HotPeerCache) putItem(item *HotPeerStat) {
	peers, ok := f.peersOfStore[item.StoreID]
	if !ok {
		peers = utils.NewTopN(utils.DimLen, TopNN, f.topNTTL)
		f.peersOfStore[item.StoreID] = peers
	}
	peers.Put(item)
	f.updateRegionPeer(item)
	regions, ok := f.regionsOfStore[item.StoreID]
	if !ok {
		regions = make(map[uint64]struct{})
		f.regionsOfStore[item.StoreID] = regions
	}
	regions[item.RegionID] = struct{}{}
	// Track cold peers in the sweep queue so gc() neither copies a store's
	// entire TopN heap nor walks every cold peer in one call.
	if item.inCold {
		f.addColdPeer(item.StoreID, item.RegionID)
	} else {
		f.removeColdPeer(item.StoreID, item.RegionID)
	}
}

func (f *HotPeerCache) addColdPeer(storeID, regionID uint64) {
	cold := f.coldPeersOfStore[storeID]
	if cold == nil {
		cold = make(map[uint64]*list.Element)
		f.coldPeersOfStore[storeID] = cold
	}
	if _, ok := cold[regionID]; ok {
		return
	}
	key := coldPeerKey{storeID: storeID, regionID: regionID}
	cold[regionID] = f.coldPeerSweepQueue.PushBack(key)
}

func (f *HotPeerCache) removeColdPeer(storeID, regionID uint64) {
	cold := f.coldPeersOfStore[storeID]
	if cold == nil {
		return
	}
	if element, ok := cold[regionID]; ok {
		f.coldPeerSweepQueue.Remove(element)
		delete(cold, regionID)
	}
	if len(cold) == 0 {
		delete(f.coldPeersOfStore, storeID)
	}
}

func (f *HotPeerCache) removeItem(item *HotPeerStat) {
	if peers, ok := f.peersOfStore[item.StoreID]; ok {
		peers.Remove(item.RegionID)
	}
	f.removeRegionPeer(item.RegionID, item.StoreID)
	if regions, ok := f.regionsOfStore[item.StoreID]; ok {
		delete(regions, item.RegionID)
	}
	f.removeColdPeer(item.StoreID, item.RegionID)
}

func (f *HotPeerCache) gc() {
	if time.Since(f.lastGCTime) < f.topNTTL {
		return
	}
	f.lastGCTime = time.Now()
	// remove tombstone stores. GetStores() still returns a tombstoned store
	// until it's fully removed, so treat IsRemoved() the same as absent here
	// -- nothing writes region heartbeats for it anymore, so there's no
	// reason to wait for full removal before cleaning it up.
	stores := make(map[uint64]struct{})
	for _, store := range f.cluster.GetStores() {
		if store.IsRemoved() {
			continue
		}
		stores[store.GetID()] = struct{}{}
	}
	// calcHotThresholds can populate thresholdsOfStore for a store that never becomes
	// hot enough to enter peersOfStore, so peersOfStore alone can miss it; check the
	// union of both.
	removed := make(map[uint64]struct{})
	for storeID := range f.peersOfStore {
		if _, ok := stores[storeID]; !ok {
			removed[storeID] = struct{}{}
		}
	}
	for storeID := range f.thresholdsOfStore {
		if _, ok := stores[storeID]; !ok {
			removed[storeID] = struct{}{}
		}
	}
	for storeID := range removed {
		// regionsOfStore[storeID] is the exact set of regions this store is still
		// referenced from in peersOfRegion; read it before deleting so the reverse
		// index doesn't keep a stale storeID around for regions that are still active.
		for regionID := range f.regionsOfStore[storeID] {
			f.removeRegionPeer(regionID, storeID)
			f.removeColdPeer(storeID, regionID)
		}
		// regionsOfStore can already have been cleared by another store's TTL
		// cleanup, while this store's cold candidate remains queued. Remove any
		// such orphaned entries directly from the cold index as well.
		for regionID := range f.coldPeersOfStore[storeID] {
			f.removeColdPeer(storeID, regionID)
		}
		delete(f.peersOfStore, storeID)
		delete(f.regionsOfStore, storeID)
		delete(f.thresholdsOfStore, storeID)
		delete(f.metrics, storeID)
		hotCacheStatusGauge.DeletePartialMatch(prometheus.Labels{"store": storeTag(storeID), "type": f.kind.String()})
	}
	// Clean up cold peers that no longer belong to any live region. These are the
	// residual entries from #5713/#8698: after a region is merged/split away, its
	// old peer keeps being re-colded (and thus its TopN TTL re-armed) by the
	// store's next heartbeat, so RemoveExpired alone never reclaims it and only
	// gc() can. Only the read cache receives these cold-peer updates, and only
	// inCold items whose region metadata is already gone are candidates. Live
	// regions and non-cold items are left to their normal heartbeat and TopN TTL
	// lifecycle.
	if f.kind == utils.Read {
		f.sweepColdPeers(gcColdPeerSweepBatch)
	}
	// remove expired items
	for storeID, peers := range f.peersOfStore {
		regions := peers.RemoveExpired()
		for _, regionID := range regions {
			f.removeRegionPeer(regionID, storeID)
			delete(f.regionsOfStore[storeID], regionID)
			// A region reclaimed by the TopN TTL is no longer a cold candidate;
			// drop it from the cold index for the owning store.
			f.removeColdPeer(storeID, regionID)
		}
	}
}

// sweepColdPeers checks at most limit cold peers per call. Live candidates are
// appended to the queue tail, so every candidate is revisited even as stores
// and cold peers enter or leave the cache.
func (f *HotPeerCache) sweepColdPeers(limit int) {
	for range limit {
		element := f.coldPeerSweepQueue.Front()
		if element == nil {
			return
		}
		key := element.Value.(coldPeerKey)
		cold := f.coldPeersOfStore[key.storeID]
		if cold == nil {
			f.coldPeerSweepQueue.Remove(element)
			continue
		}
		if _, ok := cold[key.regionID]; !ok {
			f.coldPeerSweepQueue.Remove(element)
			continue
		}
		// A live region must not be evicted even if its peer was marked cold.
		if f.cluster.LoadRegion(key.regionID) != nil {
			f.coldPeerSweepQueue.MoveToBack(element)
			continue
		}
		if peers := f.peersOfStore[key.storeID]; peers != nil {
			_ = peers.Remove(key.regionID)
		}
		f.removeRegionPeer(key.regionID, key.storeID)
		if regions, ok := f.regionsOfStore[key.storeID]; ok {
			delete(regions, key.regionID)
		}
		f.removeColdPeer(key.storeID, key.regionID)
	}
}

// removeAllItem removes all items of the cache.
// It is used for test.
func (f *HotPeerCache) removeAllItem() {
	for _, peers := range f.peersOfStore {
		for _, peer := range peers.GetAll() {
			removed := *peer.(*HotPeerStat)
			removed.actionType = utils.Remove
			f.UpdateStat(&removed)
		}
	}
}

func coldItem(newItem, oldItem *HotPeerStat) {
	newItem.HotDegree = oldItem.HotDegree - 1
	newItem.AntiCount = oldItem.AntiCount - 1
	if newItem.AntiCount <= 0 {
		newItem.actionType = utils.Remove
	} else {
		newItem.allowInherited = true
	}
}

func hotItem(newItem, oldItem *HotPeerStat, defaultAntiCount int) {
	newItem.HotDegree = oldItem.HotDegree + 1
	if oldItem.AntiCount < defaultAntiCount {
		newItem.AntiCount = oldItem.AntiCount + 1
	} else {
		newItem.AntiCount = oldItem.AntiCount
	}
	newItem.allowInherited = true
}

func initItem(item *HotPeerStat, defaultAntiCount int) {
	item.HotDegree = 1
	item.AntiCount = defaultAntiCount
	item.allowInherited = true
}

func inheritItem(newItem, oldItem *HotPeerStat) {
	newItem.HotDegree = oldItem.HotDegree
	newItem.AntiCount = oldItem.AntiCount
}

func (f *HotPeerCache) interval() time.Duration {
	return time.Duration(f.kind.ReportInterval()) * time.Second
}

func storeTag(id uint64) string {
	return fmt.Sprintf("store-%d", id)
}
