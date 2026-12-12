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

package core

import "github.com/tikv/pd/pkg/btree"

// RegionFlowKind selects the heartbeat counter used to rank Regions.
type RegionFlowKind int

const (
	// RegionReadBytes ranks Regions by bytes read.
	RegionReadBytes RegionFlowKind = iota
	// RegionWriteBytes ranks Regions by bytes written.
	RegionWriteBytes
	// RegionReadQuery ranks Regions by read query count.
	RegionReadQuery
	// RegionWriteQuery ranks Regions by write query count.
	RegionWriteQuery
	regionFlowKindCount
)

func (r *RegionInfo) flowValues() [regionFlowKindCount]uint64 {
	return [regionFlowKindCount]uint64{
		r.GetBytesRead(), r.GetBytesWritten(), r.GetReadQueryNum(), r.GetWriteQueryNum(),
	}
}

type regionFlowEntry struct {
	value uint64
	id    uint64
}

// Less orders ranking keys by counter, using Region ID to distinguish ties.
func (e regionFlowEntry) Less(other regionFlowEntry) bool {
	if e.value == other.value {
		return e.id < other.id
	}
	return e.value < other.value
}

// regionFlowIndex shares the root Region lock. Entries contain only ranking
// keys; returned RegionInfo pointers always come from the canonical Region map.
type regionFlowIndex [regionFlowKindCount]*btree.BTreeG[regionFlowEntry]

func (index *regionFlowIndex) update(origin, region *RegionInfo) {
	var oldValues, newValues [regionFlowKindCount]uint64
	if origin != nil {
		oldValues = origin.flowValues()
	}
	if region != nil {
		newValues = region.flowValues()
	}
	for kind, oldValue := range oldValues {
		newValue := newValues[kind]
		if oldValue == newValue {
			continue
		}
		if oldValue != 0 {
			index[kind].Delete(regionFlowEntry{value: oldValue, id: origin.GetID()})
		}
		if newValue != 0 {
			if index[kind] == nil {
				index[kind] = btree.NewG[regionFlowEntry](defaultBTreeDegree)
			}
			index[kind].ReplaceOrInsert(regionFlowEntry{value: newValue, id: region.GetID()})
		}
	}
}

// GetTopRegionsByFlow returns up to limit Regions in descending counter order.
// It preserves the raw heartbeat counter semantics of the Region inspection APIs.
func (r *RegionsInfo) GetTopRegionsByFlow(kind RegionFlowKind, limit int) []*RegionInfo {
	if limit <= 0 {
		return nil
	}
	r.t.RLock()
	defer r.t.RUnlock()
	limit = min(limit, len(r.regions))
	regions := make([]*RegionInfo, 0, limit)
	if index := r.flowIndex[kind]; index != nil {
		index.Descend(func(entry regionFlowEntry) bool {
			regions = append(regions, r.getRegionLocked(entry.id))
			return len(regions) < limit
		})
	}
	if len(regions) < limit {
		// Zero counters need no ranking entries. If fewer than limit nonzero
		// Regions exist, this visits at most limit Regions to fill the result.
		r.tree.tree.Ascend(func(item *regionItem) bool {
			if item.flowValues()[kind] == 0 {
				regions = append(regions, item.RegionInfo)
			}
			return len(regions) < limit
		})
	}
	return regions
}
