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

import (
	"hash/maphash"
	"sync/atomic"
)

const (
	regionIndexBits       = 4
	regionIndexFanout     = 1 << regionIndexBits
	regionIndexMaxDepth   = 64 / regionIndexBits
	regionIndexBucketSize = 8
)

// regionIndex has one writer, protected by RegionsInfo.t. Readers only load
// atomic links and immutable buckets, so they cannot block root publication.
// Buckets pack keys and entry pointers together to avoid a heap object per key.
type regionIndex struct {
	root atomic.Pointer[regionIndexNode]
	seed maphash.Seed
}

type regionIndexNode struct {
	children *[regionIndexFanout]atomic.Pointer[regionIndexNode]
	items    []regionIndexItem
}

type regionIndexItem struct {
	id    uint64
	entry *regionEntry
}

func newRegionIndex() *regionIndex {
	return &regionIndex{seed: maphash.MakeSeed()}
}

func regionIndexSlot(hash uint64, depth int) uint64 {
	return (hash >> (64 - regionIndexBits*(depth+1))) & (regionIndexFanout - 1)
}

func (index *regionIndex) load(id uint64) (*regionEntry, bool) {
	hash := maphash.Comparable(index.seed, id)
	node := index.root.Load()
	for depth := 0; node != nil; depth++ {
		if node.children != nil {
			node = node.children[regionIndexSlot(hash, depth)].Load()
			continue
		}
		for _, item := range node.items {
			if item.id == id {
				return item.entry, true
			}
		}
		break
	}
	return nil, false
}

func (index *regionIndex) store(id uint64, entry *regionEntry) {
	hash := maphash.Comparable(index.seed, id)
	slot := &index.root
	for depth := 0; ; depth++ {
		node := slot.Load()
		if node != nil && node.children != nil {
			slot = &node.children[regionIndexSlot(hash, depth)]
			continue
		}
		var items []regionIndexItem
		if node != nil {
			items = node.items
		}
		position := len(items)
		for i, item := range items {
			if item.id == id {
				position = i
				break
			}
		}
		length := len(items)
		if position == length {
			length++
		}
		updated := make([]regionIndexItem, length)
		copy(updated, items)
		updated[position] = regionIndexItem{id: id, entry: entry}
		slot.Store(index.buildNode(updated, depth))
		return
	}
}

func (index *regionIndex) buildNode(items []regionIndexItem, depth int) *regionIndexNode {
	// Full-hash collisions remain in a bucket after all hash bits are consumed.
	if len(items) <= regionIndexBucketSize || depth == regionIndexMaxDepth {
		return &regionIndexNode{items: items}
	}
	children := new([regionIndexFanout]atomic.Pointer[regionIndexNode])
	var groups [regionIndexFanout][]regionIndexItem
	for _, item := range items {
		hash := maphash.Comparable(index.seed, item.id)
		slot := regionIndexSlot(hash, depth)
		groups[slot] = append(groups[slot], item)
	}
	for i, group := range groups {
		if len(group) > 0 {
			children[i].Store(index.buildNode(group, depth+1))
		}
	}
	return &regionIndexNode{children: children}
}

func (index *regionIndex) delete(id uint64) {
	index.deleteAt(&index.root, maphash.Comparable(index.seed, id), id, 0)
}

func (index *regionIndex) deleteAt(slot *atomic.Pointer[regionIndexNode], hash, id uint64, depth int) bool {
	node := slot.Load()
	if node == nil {
		return false
	}
	if node.children != nil {
		if !index.deleteAt(&node.children[regionIndexSlot(hash, depth)], hash, id, depth+1) {
			return false
		}
		for i := range node.children {
			if node.children[i].Load() != nil {
				return true
			}
		}
		slot.Store(nil)
		return true
	}
	for i, item := range node.items {
		if item.id != id {
			continue
		}
		if len(node.items) == 1 {
			slot.Store(nil)
		} else {
			items := make([]regionIndexItem, len(node.items)-1)
			copy(items, node.items[:i])
			copy(items[i:], node.items[i+1:])
			slot.Store(&regionIndexNode{items: items})
		}
		return true
	}
	return false
}
