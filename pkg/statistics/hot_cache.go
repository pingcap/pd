// Copyright 2018 TiKV Project Authors.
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
	"context"
	"sync/atomic"
	"time"

	"github.com/smallnest/chanx"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/statistics/utils"
	"github.com/tikv/pd/pkg/utils/logutil"
)

const chanMaxLength = 6000000

// ReadPeerSample captures the metadata and loads reported by one store without
// retaining the RegionInfo and its heartbeat statistics in the task queue.
type ReadPeerSample struct {
	region hotRegionInfo
	loads  []float64
}

// NewReadPeerSample captures a read sample. The caller must not modify loads
// after submitting the sample to CheckReadPeersAsync.
func NewReadPeerSample(region *core.RegionInfo, loads []float64) ReadPeerSample {
	return ReadPeerSample{region: *newHotRegionInfo(region), loads: loads}
}

// HotCache is a cache hold hot regions.
type HotCache struct {
	ctx        context.Context
	writeCache *HotPeerCache
	readCache  *HotPeerCache
	// Count peer samples rather than queue entries when admitting store batches.
	pendingReadTasks atomic.Int64
}

// NewHotCache creates a new hot spot cache.
func NewHotCache(ctx context.Context, cluster *core.BasicCluster) *HotCache {
	w := &HotCache{
		ctx:        ctx,
		writeCache: NewHotPeerCache(ctx, cluster, utils.Write),
		readCache:  NewHotPeerCache(ctx, cluster, utils.Read),
	}
	w.readCache.managedRead = true
	go w.updateItems(w.readCache.taskQueue, w.runReadTask)
	go w.updateItems(w.writeCache.taskQueue, w.runWriteTask)
	return w
}

// CheckWriteAsync puts the flowItem into queue, and check it asynchronously
func (w *HotCache) CheckWriteAsync(task func(cache *HotPeerCache)) bool {
	return w.enqueueWriteTask(task, chanMaxLength)
}

func (w *HotCache) enqueueWriteTask(task func(cache *HotPeerCache), limit int) bool {
	if w.writeCache.taskQueue.Len() > limit {
		return false
	}
	select {
	case w.writeCache.taskQueue.In <- task:
		return true
	default:
		return false
	}
}

// CheckReadAsync puts the flowItem into queue, and check it asynchronously
func (w *HotCache) CheckReadAsync(task func(cache *HotPeerCache)) bool {
	return w.enqueueReadTask(task, 1)
}

func (w *HotCache) enqueueReadTask(task func(cache *HotPeerCache), cost int64) bool {
	if w.ctx.Err() != nil {
		return false
	}
	if w.pendingReadTasks.Add(cost) > chanMaxLength {
		w.pendingReadTasks.Add(-cost)
		return false
	}
	select {
	case w.readCache.taskQueue.In <- func(cache *HotPeerCache) {
		defer w.pendingReadTasks.Add(-cost)
		if task != nil {
			task(cache)
		}
	}:
		return true
	default:
		w.pendingReadTasks.Add(-cost)
		return false
	}
}

// CheckRegionFlowAsync checks expired write items and write flow asynchronously.
// Read-cache consumers refresh metadata from the accepted root cache.
func (w *HotCache) CheckRegionFlowAsync(region *core.RegionInfo) {
	w.CheckRegionFlowWithOriginAsync(region, w.writeCache.cluster.GetRegion(region.GetID()))
}

// CheckRegionFlowWithOriginAsync uses the previous region snapshot from heartbeat
// validation. The snapshot must precede publication of the new region metadata.
func (w *HotCache) CheckRegionFlowWithOriginAsync(region, origin *core.RegionInfo) {
	// One task replaces the two previously queued per heartbeat. Preserve the
	// pending-heartbeat bound while keeping cleanup and sampling in order.
	w.enqueueWriteTask(newRegionFlowTask(region, origin), chanMaxLength/2)
}

func newRegionFlowTask(region, origin *core.RegionInfo) func(*HotPeerCache) {
	regionInfo := hotRegionInfo{
		meta:          region.GetMeta(),
		leaderStoreID: region.GetLeader().GetStoreId(),
	}
	if origin != nil {
		previousLeader := origin.GetLeader().GetStoreId()
		// A leader can leave and return between heartbeats observed by PD.
		termIncreased := origin.GetTerm() != 0 && region.GetTerm() > origin.GetTerm()
		regionInfo.leaderTransferred = previousLeader != 0 && regionInfo.leaderStoreID != 0 &&
			(previousLeader != regionInfo.leaderStoreID || termIncreased)
	}
	reportInterval := region.GetInterval()
	interval := reportInterval.GetEndTimestamp() - reportInterval.GetStartTimestamp()
	writtenBytes := region.GetBytesWritten()
	writtenKeys := region.GetKeysWritten()
	writeQueryNum := region.GetWriteQueryNum()
	return func(cache *HotPeerCache) {
		// Keep the captured snapshot by value to avoid an allocation per heartbeat.
		region := regionInfo
		for _, stat := range cache.collectExpiredItemsForRegion(&region) {
			cache.UpdateStat(stat)
		}
		var loads [utils.RegionStatCount]float64
		loads[utils.RegionWriteBytes] = float64(writtenBytes)
		loads[utils.RegionWriteKeys] = float64(writtenKeys)
		loads[utils.RegionWriteQueryNum] = float64(writeQueryNum)
		stats := cache.checkPeerFlowForRegion(&region, nil, loads[:], interval, nil)
		for _, stat := range stats {
			cache.UpdateStat(stat)
		}
	}
}

// CheckReadPeerAsync checks the read flow for one peer asynchronously without
// retaining the complete RegionInfo or Peer in the pending task.
func (w *HotCache) CheckReadPeerAsync(region *core.RegionInfo, peer *metapb.Peer, loads []float64, interval uint64) bool {
	return w.enqueueReadTask(newReadPeerTask(region, peer, loads, interval), 1)
}

func newReadPeerTask(region *core.RegionInfo, peer *metapb.Peer, loads []float64, interval uint64) func(*HotPeerCache) {
	return newReadPeersTask(peer.GetStoreId(), []ReadPeerSample{NewReadPeerSample(region, loads)}, interval)
}

// CheckReadPeersAsync processes one store heartbeat with a shared metadata view.
// Metadata reconciliation runs on the read-cache owner, after routing updates.
func (w *HotCache) CheckReadPeersAsync(storeID uint64, samples []ReadPeerSample, interval uint64) bool {
	if len(samples) == 0 {
		return true
	}
	return w.enqueueReadTask(newReadPeersTask(storeID, samples, interval), int64(len(samples)))
}

func newReadPeersTask(storeID uint64, samples []ReadPeerSample, interval uint64) func(*HotPeerCache) {
	return func(cache *HotPeerCache) {
		regionIDs := make([]uint64, len(samples))
		for i := range samples {
			regionIDs[i] = samples[i].region.id()
		}
		stores := []uint64{storeID}
		metadata := cache.refreshReadMetadataForStores(stores, regionIDs)
		for i := range samples {
			sample := &samples[i]
			stats := cache.checkPeerFlowForRegion(&sample.region, stores, sample.loads, interval, metadata)
			for _, stat := range stats {
				cache.UpdateStat(stat)
			}
		}
	}
}

// CheckColdPeerAsync checks peers missing from a store heartbeat
// asynchronously. The pending task only keeps the reported region IDs.
func (w *HotCache) CheckColdPeerAsync(storeID uint64, reportedRegions map[uint64]struct{}, interval uint64) bool {
	checkColdPeerTask := func(cache *HotPeerCache) {
		stats := cache.checkColdPeerByRegionIDs(storeID, reportedRegions, interval)
		for _, stat := range stats {
			cache.UpdateStat(stat)
		}
	}
	return w.CheckReadAsync(checkColdPeerTask)
}

// GetHotPeerStats returns hot peer stats for the specified kind (read/write).
// It returns a map where the keys are store IDs and the values are slices of HotPeerStat.
func (w *HotCache) GetHotPeerStats(kind utils.RWType, minHotDegree int) map[uint64][]*HotPeerStat {
	ret := make(chan map[uint64][]*HotPeerStat, 1)
	collectRegionStatsTask := func(cache *HotPeerCache) {
		if kind == utils.Read {
			ret <- cache.getReadHotPeerStats(minHotDegree)
			return
		}
		ret <- cache.GetHotPeerStats(minHotDegree)
	}
	var succ bool
	switch kind {
	case utils.Write:
		succ = w.CheckWriteAsync(collectRegionStatsTask)
	case utils.Read:
		succ = w.CheckReadAsync(collectRegionStatsTask)
	}
	if !succ {
		return nil
	}
	select {
	case <-w.ctx.Done():
		return nil
	case stats := <-ret:
		return stats
	}
}

// IsRegionHot checks if the region is hot.
func (w *HotCache) IsRegionHot(region *core.RegionInfo, minHotDegree int) bool {
	retWrite := make(chan bool, 1)
	retRead := make(chan bool, 1)
	checkRegionHotWriteTask := func(cache *HotPeerCache) {
		retWrite <- cache.isRegionHotWithAnyPeers(region, minHotDegree)
	}
	checkRegionHotReadTask := func(cache *HotPeerCache) {
		cache.refreshReadRegion(region.GetID(), cache.cluster.GetRegion(region.GetID()))
		retRead <- cache.isRegionHotWithAnyPeers(region, minHotDegree)
	}
	succ1 := w.CheckWriteAsync(checkRegionHotWriteTask)
	succ2 := w.CheckReadAsync(checkRegionHotReadTask)
	if succ1 && succ2 {
		return waitRet(w.ctx, retWrite) || waitRet(w.ctx, retRead)
	}
	return false
}

func waitRet(ctx context.Context, ret chan bool) bool {
	select {
	case <-ctx.Done():
		return false
	case r := <-ret:
		return r
	}
}

// GetHotPeerStat returns hot peer stat with specified regionID and storeID.
func (w *HotCache) GetHotPeerStat(kind utils.RWType, regionID, storeID uint64) *HotPeerStat {
	ret := make(chan *HotPeerStat, 1)
	getHotPeerStatTask := func(cache *HotPeerCache) {
		if kind == utils.Read {
			cache.refreshReadRegion(regionID, cache.cluster.GetRegion(regionID))
		}
		ret <- cache.getHotPeerStat(regionID, storeID)
	}

	var succ bool
	switch kind {
	case utils.Read:
		succ = w.CheckReadAsync(getHotPeerStatTask)
	case utils.Write:
		succ = w.CheckWriteAsync(getHotPeerStatTask)
	}
	if !succ {
		return nil
	}
	select {
	case <-w.ctx.Done():
		return nil
	case stat := <-ret:
		if kind == utils.Read && stat != nil && stat.readRole == readRoleInvalid {
			return nil
		}
		return stat
	}
}

// getReadHotPeerStats validates the current accepted metadata before collecting
// results. Samples already matching unchanged immutable metadata need no further
// role validation. Role projections are local to this query.
func (f *HotPeerCache) getReadHotPeerStats(minHotDegree int) map[uint64][]*HotPeerStat {
	regionIDs := make([]uint64, 0, len(f.peersOfRegion))
	for regionID := range f.peersOfRegion {
		regionIDs = append(regionIDs, regionID)
	}
	var projected map[*HotPeerStat]*HotPeerStat
	defaultAntiCount := f.kind.DefaultAntiCount()
	for i, region := range f.cluster.GetRegionsByIDs(regionIDs) {
		regionID := regionIDs[i]
		previous := f.readRegions[regionID]
		if region != nil && previous.meta != nil && previous.meta == region.GetMeta() && previous.leaderStoreID == region.GetLeader().GetStoreId() {
			continue
		}
		peers := f.peersOfRegion[regionID]
		matched := true
		for j, peer := range peers {
			role := readRoleForRegion(peer.sampledLeader, peer.peerID, peer.StoreID, region)
			if (peer.readRole == readRoleInvalid) != (role == readRoleInvalid) {
				peer = f.refreshReadPeer(peer, role)
				peers[j] = peer
			}
			if peer.readRole != role {
				matched = false
				if role == readRoleInvalid || peer.HotDegree < minHotDegree || peer.inCold || peer.AntiCount != defaultAntiCount {
					continue
				}
				updated := *peer
				updated.readRole = role
				if projected == nil {
					projected = make(map[*HotPeerStat]*HotPeerStat)
				}
				projected[peer] = &updated
			}
		}
		if region == nil || !matched {
			delete(f.readRegions, regionID)
		} else {
			if f.readRegions == nil {
				f.readRegions = make(map[uint64]readRegionMeta, len(f.peersOfRegion))
			}
			f.readRegions[regionID] = readRegionMeta{meta: region.GetMeta(), leaderStoreID: region.GetLeader().GetStoreId()}
		}
	}
	res := f.GetHotPeerStats(minHotDegree)
	if len(projected) > 0 {
		for _, peers := range res {
			for i, peer := range peers {
				if view := projected[peer]; view != nil {
					peers[i] = view
				}
			}
		}
	}
	return res
}

// refreshReadMetadataForStores restores invalid descriptors before validating
// the threshold frontier. Valid peers outside TopN cannot affect the threshold
// until promoted; calcHotThresholds checks that frontier again before rebuilding.
func (f *HotPeerCache) refreshReadMetadataForStores(storeIDs, extraIDs []uint64) map[uint64]*core.RegionInfo {
	if !f.managedRead {
		return nil
	}
	metadata := make(map[uint64]*core.RegionInfo, len(extraIDs))
	for _, storeID := range storeIDs {
		if topN := f.peersOfStore[storeID]; topN != nil {
			topN.Range(func(item utils.TopNItem) bool {
				peer := item.(*HotPeerStat)
				if peer.readRole == readRoleInvalid {
					metadata[peer.RegionID] = nil
				}
				return true
			})
		}
	}
	for _, regionID := range extraIDs {
		metadata[regionID] = nil
	}
	regionIDs := make([]uint64, 0, len(metadata))
	for regionID := range metadata {
		regionIDs = append(regionIDs, regionID)
	}
	for i, region := range f.cluster.GetRegionsByIDs(regionIDs) {
		regionID := regionIDs[i]
		metadata[regionID] = region
		f.refreshReadRegion(regionID, region)
	}
	for _, storeID := range storeIDs {
		f.refreshReadThresholds(storeID, metadata)
	}
	return metadata
}

// refreshReadThresholds validates the candidates in every load dimension.
// Invalidating a candidate can promote another unchecked peer, so continue
// until the frontier contains only peers already checked by this refresh.
// refreshed contains Regions already reconciled in the current batch only.
func (f *HotPeerCache) refreshReadThresholds(storeID uint64, refreshed map[uint64]*core.RegionInfo) {
	topN := f.peersOfStore[storeID]
	if topN == nil {
		return
	}
	seen := make(map[uint64]struct{}, TopNN*utils.DimLen)
	for {
		var regionIDs []uint64
		for dim := range utils.DimLen {
			for _, item := range topN.GetAllTopN(dim) {
				regionID := item.ID()
				if _, ok := seen[regionID]; !ok {
					seen[regionID] = struct{}{}
					if _, ok := refreshed[regionID]; !ok {
						regionIDs = append(regionIDs, regionID)
					}
				}
			}
		}
		if len(regionIDs) == 0 {
			return
		}
		for i, region := range f.cluster.GetRegionsByIDs(regionIDs) {
			stat := f.getOldHotPeerStat(regionIDs[i], storeID)
			role := readRoleForRegion(stat.sampledLeader, stat.peerID, storeID, region)
			if (stat.readRole == readRoleInvalid) != (role == readRoleInvalid) {
				f.updateRegionPeer(f.refreshReadPeer(stat, role))
			}
		}
	}
}

func (f *HotPeerCache) refreshReadRegion(regionID uint64, region *core.RegionInfo) {
	f.invalidateReadRegion(regionID)
	peers := f.peersOfRegion[regionID]
	for i, stat := range peers {
		peers[i] = f.refreshReadPeer(stat, readRoleForRegion(stat.sampledLeader, stat.peerID, stat.StoreID, region))
	}
}

func (f *HotPeerCache) refreshReadPeer(stat *HotPeerStat, role readPeerRole) *HotPeerStat {
	if stat.readRole == role {
		return stat
	}
	// Invalid entries retain physical provenance until replacement or expiry,
	// but are excluded from queries and cold-sample renewal.
	updated := *stat
	updated.readRole = role
	rankChanged := (stat.readRole == readRoleInvalid) != (role == readRoleInvalid)
	// A leader change preserves the load and rank. Reheapifying would
	// needlessly read rolling loads and acquire their locks.
	f.peersOfStore[stat.StoreID].Replace(&updated, rankChanged)
	if rankChanged {
		if thresholds := f.thresholdsOfStore[stat.StoreID]; thresholds != nil {
			thresholds.updatedTime = time.Time{}
		}
	}
	return &updated
}

func readRoleForRegion(sampledLeader bool, peerID, storeID uint64, region *core.RegionInfo) readPeerRole {
	if region == nil {
		return readRoleInvalid
	}
	peer := region.GetStorePeer(storeID)
	if peer == nil || peerID != 0 && peer.GetId() != peerID {
		return readRoleInvalid
	}
	isLeader := region.GetLeader().GetStoreId() == storeID
	if sampledLeader == isLeader {
		return readRoleSampled
	}
	if isLeader {
		return readRoleLeader
	}
	return readRoleFollower
}

// CollectMetrics collects the hot cache metrics.
func (w *HotCache) CollectMetrics() {
	w.CheckWriteAsync(func(cache *HotPeerCache) {
		cache.collectMetrics()
		// gc() is otherwise only triggered from UpdateStat, so a store removed while
		// the cluster is idle (or was the only store still receiving updates) would
		// never have its hotCacheStatusGauge series cleaned up. Piggyback on this
		// periodic, activity-independent tick instead; gc() already self-throttles
		// via topNTTL, so calling it every tick is cheap.
		cache.gc()
	})
	w.CheckReadAsync(func(cache *HotPeerCache) {
		cache.collectMetrics()
		cache.gc()
	})
}

// ResetHotCacheStatusMetrics resets the hot cache metrics.
func ResetHotCacheStatusMetrics() {
	hotCacheStatusGauge.Reset()
}

func (w *HotCache) updateItems(queue *chanx.UnboundedChan[func(*HotPeerCache)], runTask func(task func(*HotPeerCache))) {
	defer logutil.LogPanic()

	for {
		select {
		case <-w.ctx.Done():
			return
		case task, ok := <-queue.Out:
			if !ok {
				return
			}
			runTask(task)
		}
	}
}

func (w *HotCache) runReadTask(task func(cache *HotPeerCache)) {
	if task != nil {
		// TODO: do we need a run-task timeout to protect the queue won't be stuck by a task?
		task(w.readCache)
	}
}

func (w *HotCache) runWriteTask(task func(cache *HotPeerCache)) {
	if task != nil {
		// TODO: do we need a run-task timeout to protect the queue won't be stuck by a task?
		task(w.writeCache)
	}
}

// Update updates the cache.
// This is used for mockcluster, for test purpose.
func (w *HotCache) Update(item *HotPeerStat, kind utils.RWType) {
	switch kind {
	case utils.Write:
		w.writeCache.UpdateStat(item)
	case utils.Read:
		w.readCache.UpdateStat(item)
	}
}

// CheckWritePeerSync checks the write status, returns update items.
// This is used for mockcluster, for test purpose.
func (w *HotCache) CheckWritePeerSync(region *core.RegionInfo, peers []*metapb.Peer, loads []float64, interval uint64) []*HotPeerStat {
	return w.writeCache.CheckPeerFlow(region, peers, loads, interval)
}

// CheckReadPeerSync checks the read status, returns update items.
// This is used for mockcluster, for test purpose.
func (w *HotCache) CheckReadPeerSync(region *core.RegionInfo, peers []*metapb.Peer, loads []float64, interval uint64) []*HotPeerStat {
	return w.readCache.CheckPeerFlow(region, peers, loads, interval)
}

// ExpiredReadItems returns the read items which are already expired.
// This is used for mockcluster, for test purpose.
func (w *HotCache) ExpiredReadItems(region *core.RegionInfo) []*HotPeerStat {
	return w.readCache.CollectExpiredItems(region)
}

// ExpiredWriteItems returns the write items which are already expired.
// This is used for mockcluster, for test purpose.
func (w *HotCache) ExpiredWriteItems(region *core.RegionInfo) []*HotPeerStat {
	return w.writeCache.CollectExpiredItems(region)
}

// GetThresholds returns thresholds.
// This is used for test purpose.
func (w *HotCache) GetThresholds(kind utils.RWType, storeID uint64) []float64 {
	switch kind {
	case utils.Write:
		return w.writeCache.calcHotThresholds(storeID)
	case utils.Read:
		w.readCache.refreshReadMetadataForStores([]uint64{storeID}, nil)
		return w.readCache.calcHotThresholds(storeID)
	}
	return nil
}

// CleanCache cleans the cache.
// This is used for test purpose.
func (w *HotCache) CleanCache() {
	w.writeCache.removeAllItem()
	w.readCache.removeAllItem()
}
