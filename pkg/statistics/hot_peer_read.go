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

package statistics

import (
	"time"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/statistics/utils"
)

// getReadHotPeerStats validates the current accepted metadata before collecting
// results. Samples already matching unchanged immutable metadata need no further
// role validation. Role projections are local to this query.
func (f *HotPeerCache) getReadHotPeerStats(minHotDegree int) map[uint64][]*HotPeerStat {
	var idBuffer [core.RegionQueryBatchSize]uint64
	var regionBuffer [core.RegionQueryBatchSize]*core.RegionInfo
	regionIDs := idBuffer[:0]
	var projected map[*HotPeerStat]*HotPeerStat
	defaultAntiCount := f.kind.DefaultAntiCount()
	reconcile := func() {
		for i, region := range f.cluster.GetRegionsByIDsInto(regionIDs, regionBuffer[:0]) {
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
	}
	for regionID := range f.peersOfRegion {
		regionIDs = append(regionIDs, regionID)
		if len(regionIDs) == len(idBuffer) {
			reconcile()
			regionIDs = regionIDs[:0]
		}
	}
	if len(regionIDs) > 0 {
		reconcile()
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
	regionIDs := f.readMetadataIDs[:0]
	if cap(regionIDs) < len(metadata) {
		regionIDs = make([]uint64, 0, len(metadata))
	}
	for regionID := range metadata {
		regionIDs = append(regionIDs, regionID)
	}
	f.readMetadataIDs = regionIDs[:0]
	regions := f.cluster.GetRegionsByIDsInto(regionIDs, f.readMetadataRegions)
	f.readMetadataRegions = regions[:0]
	defer clear(regions)
	for i, region := range regions {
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
// refreshed contains Regions already reconciled in the current batch. Newly
// queried Regions are added so later threshold calculations reuse the same view.
func (f *HotPeerCache) refreshReadThresholds(storeID uint64, refreshed map[uint64]*core.RegionInfo) {
	topN := f.peersOfStore[storeID]
	if topN == nil {
		return
	}
	var seen map[uint64]struct{}
	for {
		var regionIDs []uint64
		for dim := range utils.DimLen {
			for _, item := range topN.GetAllTopN(dim) {
				regionID := item.ID()
				if _, ok := refreshed[regionID]; ok {
					continue
				}
				if _, ok := seen[regionID]; !ok {
					if seen == nil {
						seen = make(map[uint64]struct{}, TopNN*utils.DimLen)
					}
					seen[regionID] = struct{}{}
					regionIDs = append(regionIDs, regionID)
				}
			}
		}
		if len(regionIDs) == 0 {
			return
		}
		for i, region := range f.cluster.GetRegionsByIDs(regionIDs) {
			if refreshed != nil {
				refreshed[regionIDs[i]] = region
			}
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
