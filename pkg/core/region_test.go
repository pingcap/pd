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
	"crypto/rand"
	"encoding/json"
	"fmt"
	"math"
	mrand "math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/docker/go-units"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/schedulingpb"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/utils/keyutil"
)

func TestNeedMerge(t *testing.T) {
	re := require.New(t)
	mererSize, mergeKeys := int64(20), int64(200000)
	testdata := []struct {
		size   int64
		keys   int64
		expect bool
	}{{
		size:   20,
		keys:   200000,
		expect: true,
	}, {
		size:   20 - 1,
		keys:   200000 - 1,
		expect: true,
	}, {
		size:   20,
		keys:   200000 - 1,
		expect: true,
	}, {
		size:   20,
		keys:   200000 + 1,
		expect: false,
	}, {
		size:   20 + 1,
		keys:   200000 + 1,
		expect: false,
	}}
	for _, v := range testdata {
		r := RegionInfo{
			approximateSize: v.size,
			approximateKeys: v.keys,
		}
		re.Equal(v.expect, r.NeedMerge(mererSize, mergeKeys))
	}
}

func TestIsEmptyRegion(t *testing.T) {
	tests := []struct {
		size  int64
		keys  int64
		empty bool
	}{
		{size: 1, keys: 0, empty: true},
		{size: 1, keys: 1, empty: false},
		{size: 1, keys: 2, empty: false},
		{size: 2, keys: 1, empty: false},
		{size: 2, keys: 0, empty: false},
		{size: 0, keys: 0, empty: true},
	}
	for _, tt := range tests {
		require.Equal(t, tt.empty, IsEmptyRegion(tt.size, tt.keys))
	}
}

func TestRegionFromHeartbeatIAKVSize(t *testing.T) {
	re := require.New(t)
	heartbeat := &pdpb.RegionHeartbeatRequest{
		Region:              &metapb.Region{},
		ApproximateKvSize:   100 * units.MiB,
		ApproximateIaKvSize: 40 * units.MiB,
	}

	region := RegionFromHeartbeat(heartbeat, 1)
	re.Equal(int64(100), region.GetApproximateKvSize())
	re.Equal(int64(40), region.GetApproximateIAKvSize())
	re.Equal(int64(40), region.Clone().GetApproximateIAKvSize())

	oldHeartbeat := &pdpb.RegionHeartbeatRequest{
		Region:            &metapb.Region{},
		ApproximateKvSize: 100 * units.MiB,
	}
	re.Zero(RegionFromHeartbeat(oldHeartbeat, 1).GetApproximateIAKvSize())
}

func TestSortedEqual(t *testing.T) {
	re := require.New(t)
	testCases := []struct {
		idsA    []int
		idsB    []int
		isEqual bool
	}{
		{
			[]int{},
			[]int{},
			true,
		},
		{
			[]int{},
			[]int{1, 2},
			false,
		},
		{
			[]int{1, 2},
			[]int{1, 2},
			true,
		},
		{
			[]int{1, 2},
			[]int{2, 1},
			true,
		},
		{
			[]int{1, 2},
			[]int{1, 2, 3},
			false,
		},
		{
			[]int{1, 2, 3},
			[]int{2, 3, 1},
			true,
		},
		{
			[]int{1, 3},
			[]int{1, 2},
			false,
		},
	}
	meta := &metapb.Region{
		Id: 100,
		Peers: []*metapb.Peer{
			{
				Id:      1,
				StoreId: 10,
			},
			{
				Id:      3,
				StoreId: 30,
			},
			{
				Id:      2,
				StoreId: 20,
				Role:    metapb.PeerRole_Learner,
			},
			{
				Id:      4,
				StoreId: 40,
				Role:    metapb.PeerRole_IncomingVoter,
			},
		},
	}
	pickPeers := func(ids []int) []*metapb.Peer {
		peers := make([]*metapb.Peer, 0, len(ids))
		for _, i := range ids {
			peers = append(peers, meta.Peers[i])
		}
		return peers
	}
	pickPeerStats := func(ids []int) []*pdpb.PeerStats {
		peers := make([]*pdpb.PeerStats, 0, len(ids))
		for _, i := range ids {
			peers = append(peers, &pdpb.PeerStats{Peer: meta.Peers[i]})
		}
		return peers
	}
	// test NewRegionInfo
	for _, testCase := range testCases {
		regionA := NewRegionInfo(&metapb.Region{Id: 100, Peers: pickPeers(testCase.idsA)}, nil)
		regionB := NewRegionInfo(&metapb.Region{Id: 100, Peers: pickPeers(testCase.idsB)}, nil)
		re.Equal(testCase.isEqual, SortedPeersEqual(regionA.GetVoters(), regionB.GetVoters()))
		re.Equal(testCase.isEqual, SortedPeersEqual(regionA.GetVoters(), regionB.GetVoters()))
	}

	flowRoundDivisor := uint64(3)
	// test RegionFromHeartbeat
	for _, testCase := range testCases {
		regionA := RegionFromHeartbeat(&pdpb.RegionHeartbeatRequest{
			Region:       &metapb.Region{Id: 100, Peers: pickPeers(testCase.idsA)},
			DownPeers:    pickPeerStats(testCase.idsA),
			PendingPeers: pickPeers(testCase.idsA),
		}, flowRoundDivisor)
		regionB := RegionFromHeartbeat(&pdpb.RegionHeartbeatRequest{
			Region:       &metapb.Region{Id: 100, Peers: pickPeers(testCase.idsB)},
			DownPeers:    pickPeerStats(testCase.idsB),
			PendingPeers: pickPeers(testCase.idsB),
		}, flowRoundDivisor)
		re.Equal(testCase.isEqual, SortedPeersEqual(regionA.GetVoters(), regionB.GetVoters()))
		re.Equal(testCase.isEqual, SortedPeersEqual(regionA.GetVoters(), regionB.GetVoters()))
		re.Equal(testCase.isEqual, SortedPeersEqual(regionA.GetPendingPeers(), regionB.GetPendingPeers()))
		re.Equal(testCase.isEqual, SortedPeersStatsEqual(regionA.GetDownPeers(), regionB.GetDownPeers()))
	}

	// test Clone
	region := NewRegionInfo(meta, meta.Peers[0])
	for _, testCase := range testCases {
		downPeersA := pickPeerStats(testCase.idsA)
		downPeersB := pickPeerStats(testCase.idsB)
		pendingPeersA := pickPeers(testCase.idsA)
		pendingPeersB := pickPeers(testCase.idsB)

		regionA := region.Clone(WithDownPeers(downPeersA), WithPendingPeers(pendingPeersA))
		regionB := region.Clone(WithDownPeers(downPeersB), WithPendingPeers(pendingPeersB))
		re.Equal(testCase.isEqual, SortedPeersStatsEqual(regionA.GetDownPeers(), regionB.GetDownPeers()))
		re.Equal(testCase.isEqual, SortedPeersEqual(regionA.GetPendingPeers(), regionB.GetPendingPeers()))
	}
}

func TestRegionPeerClassification(t *testing.T) {
	peers := []*metapb.Peer{
		{Id: 1, StoreId: 10},
		{Id: 2, StoreId: 20},
		{Id: 3, StoreId: 30, Role: metapb.PeerRole_Learner},
		{Id: 4, StoreId: 40, IsWitness: true},
		{Id: 5, StoreId: 50, Role: metapb.PeerRole_IncomingVoter},
		{Id: 6, StoreId: 60, Role: metapb.PeerRole_DemotingVoter},
		{Id: 7, StoreId: 70, Role: metapb.PeerRole_Learner, IsWitness: true},
	}
	tests := []struct {
		name      string
		order     []int
		voters    []uint64
		learners  []uint64
		witnesses []uint64
	}{
		{name: "empty"},
		{name: "single voter", order: []int{0}, voters: []uint64{1}},
		{name: "sorted voters", order: []int{0, 1, 4, 5}, voters: []uint64{1, 2, 5, 6}},
		{name: "unsorted voters", order: []int{5, 1, 4, 0}, voters: []uint64{1, 2, 5, 6}},
		{name: "voter witness", order: []int{0, 1, 3}, voters: []uint64{1, 2, 4}, witnesses: []uint64{4}},
		{name: "learners", order: []int{6, 2}, learners: []uint64{3, 7}, witnesses: []uint64{7}},
		{name: "mixed roles", order: []int{6, 5, 4, 3, 2, 1, 0}, voters: []uint64{1, 2, 4, 5, 6}, learners: []uint64{3, 7}, witnesses: []uint64{4, 7}},
	}
	constructors := []struct {
		name string
		new  func(*metapb.Region) *RegionInfo
	}{
		{name: "new", new: func(meta *metapb.Region) *RegionInfo { return NewRegionInfo(meta, nil) }},
		{name: "heartbeat", new: func(meta *metapb.Region) *RegionInfo {
			return RegionFromHeartbeat(&pdpb.RegionHeartbeatRequest{Region: meta}, 1)
		}},
		{name: "clone", new: func(meta *metapb.Region) *RegionInfo { return NewRegionInfo(meta, nil).Clone() }},
	}
	peerIDs := func(peers []*metapb.Peer) []uint64 {
		var ids []uint64
		for _, peer := range peers {
			ids = append(ids, peer.GetId())
		}
		return ids
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, constructor := range constructors {
				t.Run(constructor.name, func(t *testing.T) {
					re := require.New(t)
					meta := &metapb.Region{Id: 1}
					for _, index := range tt.order {
						meta.Peers = append(meta.Peers, peers[index])
					}
					originalOrder := peerIDs(meta.Peers)
					region := constructor.new(meta)
					re.Equal(tt.voters, peerIDs(region.GetVoters()))
					re.Equal(tt.learners, peerIDs(region.GetLearners()))
					re.Equal(tt.witnesses, peerIDs(region.GetWitnesses()))
					re.Equal(originalOrder, peerIDs(meta.Peers))
					re.Equal(originalOrder, peerIDs(region.GetPeers()))
					re.NotNil(region.GetVoters())
					re.NotNil(region.GetLearners())
					re.NotNil(region.GetWitnesses())
				})
			}
		})
	}
	t.Run("clone role changes", func(t *testing.T) {
		re := require.New(t)
		region := NewRegionInfo(&metapb.Region{Id: 1, Peers: []*metapb.Peer{peers[0], peers[1]}}, peers[0])
		clone := region.Clone(WithRole(2, metapb.PeerRole_Learner), WithWitness(1))
		re.Equal([]uint64{1}, peerIDs(clone.GetVoters()))
		re.Equal([]uint64{2}, peerIDs(clone.GetLearners()))
		re.Equal([]uint64{1}, peerIDs(clone.GetWitnesses()))
		re.Equal([]uint64{1, 2}, peerIDs(region.GetVoters()))
		re.Equal(metapb.PeerRole_Voter, region.GetPeer(2).GetRole())
		re.False(region.GetPeer(1).GetIsWitness())
		re.Empty(region.GetLearners())
		re.Empty(region.GetWitnesses())
	})
}

func TestInherit(t *testing.T) {
	re := require.New(t)
	// size in MB
	// case for approximateSize
	testCases := []struct {
		originExists bool
		originSize   uint64
		size         uint64
		expect       uint64
	}{
		{false, 0, 0, 1},
		{false, 0, 2, 2},
		{true, 0, 2, 2},
		{true, 1, 2, 2},
		{true, 2, 0, 2},
	}
	for _, testCase := range testCases {
		var origin *RegionInfo
		if testCase.originExists {
			origin = NewRegionInfo(&metapb.Region{Id: 100}, nil)
			origin.approximateSize = int64(testCase.originSize)
			origin.approximateKeys = 1
		}
		r := NewRegionInfo(&metapb.Region{Id: 100}, nil)
		r.approximateSize = int64(testCase.size)
		r.approximateKeys = 1
		r.Inherit(origin, false)
		re.Equal(int64(testCase.expect), r.approximateSize)
	}

	// case for approximateKeys
	// New logic: keys are only inherited when size==0
	keysTestCases := []struct {
		originExists bool
		originSize   int64
		originKeys   int64
		size         int64
		keys         int64
		expectKeys   int64
	}{
		{false, 0, 0, 0, 0, 0},     // no origin, size=0, keys=0 -> keys remain 0 (size set to 1 only)
		{false, 0, 0, 1, 0, 0},     // no origin, size=1, keys=0 -> keys remain 0 (no inheritance)
		{false, 0, 0, 1, 100, 100}, // no origin, size=1, keys=100 -> keys remain 100
		{true, 1, 50, 1, 100, 100}, // origin exists, size=1, keys=100 -> keys remain 100
		{true, 10, 100, 0, 0, 100}, // origin exists, size=0, keys=0 -> inherit both (size=10, keys=100)
		{true, 5, 200, 0, 0, 200},  // origin exists, size=0, keys=0 -> inherit both (size=5, keys=200)
	}
	for _, testCase := range keysTestCases {
		var origin *RegionInfo
		if testCase.originExists {
			origin = NewRegionInfo(&metapb.Region{Id: 100}, nil)
			origin.approximateSize = testCase.originSize
			origin.approximateKeys = testCase.originKeys
		}
		r := NewRegionInfo(&metapb.Region{Id: 100}, nil)
		r.approximateSize = testCase.size
		r.approximateKeys = testCase.keys
		r.Inherit(origin, false)
		re.Equal(testCase.expectKeys, r.approximateKeys)
	}

	// bucket
	data := []struct {
		originBuckets *metapb.Buckets
		buckets       *metapb.Buckets
	}{
		{nil, nil},
		{nil, &metapb.Buckets{RegionId: 100, Version: 2}},
		{&metapb.Buckets{RegionId: 100, Version: 2}, &metapb.Buckets{RegionId: 100, Version: 3}},
		{&metapb.Buckets{RegionId: 100, Version: 2}, nil},
	}
	for _, d := range data {
		origin := NewRegionInfo(&metapb.Region{Id: 100}, nil)
		origin.UpdateBuckets(d.originBuckets, nil)
		r := NewRegionInfo(&metapb.Region{Id: 100}, nil)
		r.Inherit(origin, true)
		re.Equal(d.originBuckets, r.GetBuckets())
		// region will not inherit bucket keys.
		if origin.GetBuckets() != nil {
			newRegion := NewRegionInfo(&metapb.Region{Id: 100}, nil)
			newRegion.Inherit(origin, false)
			re.NotEqual(d.originBuckets, newRegion.GetBuckets())
		}
	}

	origin := NewRegionInfo(&metapb.Region{Id: 100}, nil, SetBuckets(&metapb.Buckets{
		Version: 2,
		Keys:    [][]byte{{'a'}, {'b'}},
	}))
	origin.reportBuckets = unsafe.Pointer(&metapb.Buckets{
		Version: 1,
		Keys:    [][]byte{{'a'}, {'b'}},
	})

	// region hasn't bucket meta, report buckets should be inherited.
	new := NewRegionInfo(&metapb.Region{Id: 100}, nil)
	new.Inherit(origin, true)
	re.Equal(uint64(1), new.GetReportBuckets().Version)

	// region has bucket meta, report buckets should be inherited also.
	new1 := NewRegionInfo(&metapb.Region{Id: 100}, nil, SetBuckets(&metapb.Buckets{
		Version: 2,
		Keys:    [][]byte{{'a'}, {'b'}},
	}))
	new1.Inherit(origin, true)
	re.Equal(uint64(1), new1.GetReportBuckets().Version)
}

func TestRegionRoundingFlow(t *testing.T) {
	re := require.New(t)
	testCases := []struct {
		flow   uint64
		digit  int
		expect uint64
	}{
		{10, 0, 10},
		{13, 1, 10},
		{11807, 3, 12000},
		{252623, 4, 250000},
		{258623, 4, 260000},
		{258623, 64, 0},
		{252623, math.MaxInt64, 0},
		{252623, math.MinInt64, 252623},
	}
	for _, testCase := range testCases {
		r := NewRegionInfo(&metapb.Region{Id: 100}, nil, WithFlowRoundByDigit(testCase.digit))
		r.readBytes = testCase.flow
		r.writtenBytes = testCase.flow
		re.Equal(testCase.expect, r.GetRoundBytesRead())
	}
}

func TestRegionWriteRate(t *testing.T) {
	re := require.New(t)
	testCases := []struct {
		bytes           uint64
		keys            uint64
		interval        uint64
		expectBytesRate float64
		expectKeysRate  float64
	}{
		{0, 0, 0, 0, 0},
		{10, 3, 0, 0, 0},
		{0, 0, 1, 0, 0},
		{10, 3, 1, 0, 0},
		{0, 0, 5, 0, 0},
		{10, 3, 5, 2, 0.6},
		{0, 0, 500, 0, 0},
		{10, 3, 500, 0, 0},
	}
	for _, testCase := range testCases {
		r := NewRegionInfo(&metapb.Region{Id: 100}, nil, SetWrittenBytes(testCase.bytes), SetWrittenKeys(testCase.keys), SetReportInterval(0, testCase.interval))
		bytesRate, keysRate := r.GetWriteRate()
		re.Equal(testCase.expectBytesRate, bytesRate)
		re.Equal(testCase.expectKeysRate, keysRate)
	}
}

func TestNeedSync(t *testing.T) {
	re := require.New(t)
	RegionGuide := GenerateRegionGuideFunc(false)
	meta := &metapb.Region{
		Id:          1000,
		StartKey:    []byte("a"),
		EndKey:      []byte("z"),
		RegionEpoch: &metapb.RegionEpoch{ConfVer: 100, Version: 100},
		Peers: []*metapb.Peer{
			{Id: 11, StoreId: 1, Role: metapb.PeerRole_Voter},
			{Id: 12, StoreId: 1, Role: metapb.PeerRole_Voter},
			{Id: 13, StoreId: 1, Role: metapb.PeerRole_Voter},
		},
	}
	region := NewRegionInfo(meta, meta.Peers[0])

	testCases := []struct {
		optionsA []RegionCreateOption
		optionsB []RegionCreateOption
		needSync bool
	}{
		{
			optionsB: []RegionCreateOption{WithLeader(nil)},
			needSync: true,
		},
		{
			optionsB: []RegionCreateOption{WithLeader(meta.Peers[1])},
			needSync: true,
		},
		{
			optionsB: []RegionCreateOption{WithPendingPeers(meta.Peers[1:2])},
			needSync: true,
		},
		{
			optionsB: []RegionCreateOption{WithDownPeers([]*pdpb.PeerStats{{Peer: meta.Peers[1], DownSeconds: 600}})},
			needSync: true,
		},
		{
			optionsA: []RegionCreateOption{SetWrittenBytes(200), WithFlowRoundByDigit(2)},
			optionsB: []RegionCreateOption{SetWrittenBytes(300), WithFlowRoundByDigit(2)},
			needSync: true,
		},
		{
			optionsA: []RegionCreateOption{SetWrittenBytes(250), WithFlowRoundByDigit(2)},
			optionsB: []RegionCreateOption{SetWrittenBytes(349), WithFlowRoundByDigit(2)},
			needSync: false,
		},
		{
			optionsA: []RegionCreateOption{SetWrittenBytes(200), WithFlowRoundByDigit(4)},
			optionsB: []RegionCreateOption{SetWrittenBytes(300), WithFlowRoundByDigit(4)},
			needSync: false,
		},
		{
			optionsA: []RegionCreateOption{SetWrittenBytes(100000), WithFlowRoundByDigit(4)},
			optionsB: []RegionCreateOption{SetWrittenBytes(200), WithFlowRoundByDigit(2)},
			needSync: true,
		},
		{
			optionsA: []RegionCreateOption{SetWrittenBytes(100000), WithFlowRoundByDigit(127)},
			optionsB: []RegionCreateOption{SetWrittenBytes(0), WithFlowRoundByDigit(2)},
			needSync: false,
		},
		{
			optionsA: []RegionCreateOption{SetWrittenBytes(0), WithFlowRoundByDigit(2)},
			optionsB: []RegionCreateOption{SetWrittenBytes(100000), WithFlowRoundByDigit(127)},
			needSync: true,
		},
	}

	for _, testCase := range testCases {
		regionA := region.Clone(testCase.optionsA...)
		regionB := region.Clone(testCase.optionsB...)
		_, _, needSync, _ := RegionGuide(ContextTODO(), regionA, regionB)
		re.Equal(testCase.needSync, needSync)
	}
}

func TestRegionGuideTermChanged(t *testing.T) {
	regionGuide := GenerateRegionGuideFunc(false)
	for _, tc := range []struct {
		name             string
		originTerm, term uint64
		saveCache        bool
	}{
		{name: "unknown-terms"},
		{name: "first-known-term", term: 10, saveCache: true},
		{name: "unchanged-term", originTerm: 10, term: 10},
		{name: "new-term", originTerm: 10, term: 12, saveCache: true},
		{name: "unknown-current-term", originTerm: 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origin := NewRegionInfo(&metapb.Region{Id: 1}, &metapb.Peer{Id: 1, StoreId: 1})
			origin.term = tc.originTerm
			region := origin.Clone()
			region.term = tc.term
			saveKV, saveCache, needSync, retained := regionGuide(ContextTODO(), region, origin)
			require.False(t, saveKV)
			require.Equal(t, tc.saveCache, saveCache)
			require.False(t, needSync)
			require.False(t, retained)
		})
	}
}

func TestRegionGuideLogicalStorageSizeChanged(t *testing.T) {
	regionGuide := GenerateRegionGuideFunc(false)
	origin := NewRegionInfo(&metapb.Region{Id: 1}, nil)
	testCases := []struct {
		name   string
		update func(*RegionInfo)
	}{
		{
			name: "row-based storage size",
			update: func(region *RegionInfo) {
				region.approximateKvSize = 1
			},
		},
		{
			name: "IA row-based storage size",
			update: func(region *RegionInfo) {
				region.approximateIAKvSize = 1
			},
		},
		{
			name: "columnar storage size",
			update: func(region *RegionInfo) {
				region.approximateColumnarKvSize = 1
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			region := origin.Clone()
			testCase.update(region)
			saveKV, saveCache, needSync, _ := regionGuide(ContextTODO(), region, origin)
			require.False(t, saveKV)
			require.True(t, saveCache)
			require.False(t, needSync)
		})
	}
}

func TestRegionMap(t *testing.T) {
	re := require.New(t)
	rm := make(map[uint64]*regionItem)
	checkMap(re, rm)
	rm[1] = &regionItem{RegionInfo: regionInfo(1)}
	checkMap(re, rm, 1)

	rm[2] = &regionItem{RegionInfo: regionInfo(2)}
	rm[3] = &regionItem{RegionInfo: regionInfo(3)}
	checkMap(re, rm, 1, 2, 3)

	rm[3] = &regionItem{RegionInfo: regionInfo(3)}
	delete(rm, 4)
	checkMap(re, rm, 1, 2, 3)

	delete(rm, 3)
	delete(rm, 1)
	checkMap(re, rm, 2)

	rm[3] = &regionItem{RegionInfo: regionInfo(3)}
	checkMap(re, rm, 2, 3)
}

func regionInfo(id uint64) *RegionInfo {
	return &RegionInfo{
		meta: &metapb.Region{
			Id: id,
		},
		approximateSize: int64(id),
		approximateKeys: int64(id),
	}
}

func checkMap(re *require.Assertions, rm map[uint64]*regionItem, ids ...uint64) {
	// Check Get.
	for _, id := range ids {
		re.Equal(id, rm[id].GetID())
	}
	// Check Len.
	re.Len(ids, len(rm))
	// Check id set.
	expect := make(map[uint64]struct{})
	for _, id := range ids {
		expect[id] = struct{}{}
	}
	set1 := make(map[uint64]struct{})
	for _, r := range rm {
		set1[r.GetID()] = struct{}{}
	}
	re.Equal(expect, set1)
}

func TestRegionKey(t *testing.T) {
	re := require.New(t)
	testCase := []struct {
		key    string
		expect string
	}{
		{`"t\x80\x00\x00\x00\x00\x00\x00\xff!_r\x80\x00\x00\x00\x00\xff\x02\u007fY\x00\x00\x00\x00\x00\xfa"`,
			`7480000000000000FF215F728000000000FF027F590000000000FA`},
		{"\"\\x80\\x00\\x00\\x00\\x00\\x00\\x00\\xff\\x05\\x00\\x00\\x00\\x00\\x00\\x00\\x00\\xf8\"",
			`80000000000000FF0500000000000000F8`},
	}
	for _, test := range testCase {
		got, err := strconv.Unquote(test.key)
		re.NoError(err)
		s := fmt.Sprintln(RegionToHexMeta(&metapb.Region{StartKey: []byte(got)}))
		re.Contains(s, test.expect)

		// start key changed
		origin := NewRegionInfo(&metapb.Region{EndKey: []byte(got)}, nil)
		region := NewRegionInfo(&metapb.Region{StartKey: []byte(got), EndKey: []byte(got)}, nil)
		s = DiffRegionKeyInfo(origin, region)
		re.Regexp(".*StartKey Changed.*", s)
		re.Contains(s, test.expect)

		// end key changed
		origin = NewRegionInfo(&metapb.Region{StartKey: []byte(got)}, nil)
		region = NewRegionInfo(&metapb.Region{StartKey: []byte(got), EndKey: []byte(got)}, nil)
		s = DiffRegionKeyInfo(origin, region)
		re.Regexp(".*EndKey Changed.*", s)
		re.Contains(s, test.expect)
	}
}

func TestSetRegionConcurrence(t *testing.T) {
	re := require.New(t)
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/core/UpdateSubTree", `return()`))
	regions := NewRegionsInfo()
	region := NewTestRegionInfo(1, 1, []byte("a"), []byte("b"))
	wg := &sync.WaitGroup{}
	wg.Go(func() {
		_, err := regions.AtomicCheckAndPutRegion(ContextTODO(), region)
		assert.NoError(t, err)
	})
	_, err := regions.AtomicCheckAndPutRegion(ContextTODO(), region)
	re.NoError(err)
	wg.Wait()
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/core/UpdateSubTree"))
}

func TestSetRegion(t *testing.T) {
	re := require.New(t)
	regions := NewRegionsInfo()
	for i := range 100 {
		peer1 := &metapb.Peer{StoreId: uint64(i%5 + 1), Id: uint64(i*5 + 1)}
		peer2 := &metapb.Peer{StoreId: uint64((i+1)%5 + 1), Id: uint64(i*5 + 2)}
		peer3 := &metapb.Peer{StoreId: uint64((i+2)%5 + 1), Id: uint64(i*5 + 3)}
		if i%3 == 0 {
			peer2.IsWitness = true
		}
		region := NewRegionInfo(&metapb.Region{
			Id:       uint64(i + 1),
			Peers:    []*metapb.Peer{peer1, peer2, peer3},
			StartKey: fmt.Appendf(nil, "%20d", i*10),
			EndKey:   fmt.Appendf(nil, "%20d", (i+1)*10),
		}, peer1)
		origin, overlaps, rangeChanged := regions.SetRegion(region)
		regions.UpdateSubTree(region, origin, overlaps, rangeChanged)
	}

	peer1 := &metapb.Peer{StoreId: uint64(4), Id: uint64(101)}
	peer2 := &metapb.Peer{StoreId: uint64(5), Id: uint64(102), Role: metapb.PeerRole_Learner}
	peer3 := &metapb.Peer{StoreId: uint64(1), Id: uint64(103)}
	region := NewRegionInfo(&metapb.Region{
		Id:       uint64(21),
		Peers:    []*metapb.Peer{peer1, peer2, peer3},
		StartKey: fmt.Appendf(nil, "%20d", 184),
		EndKey:   fmt.Appendf(nil, "%20d", 211),
	}, peer1)
	region.pendingPeers = append(region.pendingPeers, peer3)
	origin, overlaps, rangeChanged := regions.SetRegion(region)
	regions.UpdateSubTree(region, origin, overlaps, rangeChanged)
	checkRegions(re, regions)
	re.Equal(97, regions.tree.length())
	re.Len(regions.GetRegions(), 97)

	origin, overlaps, rangeChanged = regions.SetRegion(region)
	regions.UpdateSubTree(region, origin, overlaps, rangeChanged)
	peer1 = &metapb.Peer{StoreId: uint64(2), Id: uint64(101)}
	peer2 = &metapb.Peer{StoreId: uint64(3), Id: uint64(102), Role: metapb.PeerRole_Learner}
	peer3 = &metapb.Peer{StoreId: uint64(1), Id: uint64(103)}
	region = NewRegionInfo(&metapb.Region{
		Id:       uint64(21),
		Peers:    []*metapb.Peer{peer1, peer2, peer3},
		StartKey: fmt.Appendf(nil, "%20d", 184),
		EndKey:   fmt.Appendf(nil, "%20d", 212),
	}, peer1)
	region.pendingPeers = append(region.pendingPeers, peer3)
	origin, overlaps, rangeChanged = regions.SetRegion(region)
	regions.UpdateSubTree(region, origin, overlaps, rangeChanged)
	checkRegions(re, regions)
	re.Equal(97, regions.tree.length())
	re.Len(regions.GetRegions(), 97)

	// Test remove overlaps.
	region = region.Clone(WithStartKey(fmt.Appendf(nil, "%20d", 175)), WithNewRegionID(201))
	re.NotNil(regions.GetRegion(21))
	re.NotNil(regions.GetRegion(18))
	origin, overlaps, rangeChanged = regions.SetRegion(region)
	regions.UpdateSubTree(region, origin, overlaps, rangeChanged)
	checkRegions(re, regions)
	re.Equal(96, regions.tree.length())
	re.Len(regions.GetRegions(), 96)
	re.NotNil(regions.GetRegion(201))
	re.Nil(regions.GetRegion(21))
	re.Nil(regions.GetRegion(18))

	// Test update keys and size of region.
	region = region.Clone(
		SetApproximateKeys(20),
		SetApproximateSize(30),
		SetWrittenBytes(40),
		SetWrittenKeys(10),
		SetReportInterval(0, 5))
	origin, overlaps, rangeChanged = regions.SetRegion(region)
	regions.UpdateSubTree(region, origin, overlaps, rangeChanged)
	checkRegions(re, regions)
	re.Equal(96, regions.tree.length())
	re.Len(regions.GetRegions(), 96)
	re.NotNil(regions.GetRegion(201))
	re.Equal(int64(30), regions.tree.TotalSize())
	bytesRate, keysRate := regions.tree.TotalWriteRate()
	re.Equal(float64(8), bytesRate)
	re.Equal(float64(2), keysRate)
}

func TestShouldRemoveFromSubTree(t *testing.T) {
	re := require.New(t)
	peer1 := &metapb.Peer{StoreId: uint64(1), Id: uint64(1)}
	peer2 := &metapb.Peer{StoreId: uint64(2), Id: uint64(2)}
	peer3 := &metapb.Peer{StoreId: uint64(3), Id: uint64(3)}
	peer4 := &metapb.Peer{StoreId: uint64(3), Id: uint64(3)}
	region := NewRegionInfo(&metapb.Region{
		Id:       uint64(1),
		Peers:    []*metapb.Peer{peer1, peer2, peer4},
		StartKey: fmt.Appendf(nil, "%20d", 10),
		EndKey:   fmt.Appendf(nil, "%20d", 20),
	}, peer1)

	origin := NewRegionInfo(&metapb.Region{
		Id:       uint64(1),
		Peers:    []*metapb.Peer{peer1, peer2, peer3},
		StartKey: fmt.Appendf(nil, "%20d", 10),
		EndKey:   fmt.Appendf(nil, "%20d", 20),
	}, peer1)
	re.True(region.peersEqualTo(origin))

	region.leader = peer2
	re.False(region.peersEqualTo(origin))

	region.leader = peer1
	region.pendingPeers = append(region.pendingPeers, peer4)
	re.False(region.peersEqualTo(origin))

	region.pendingPeers = nil
	region.learners = append(region.learners, peer2)
	re.False(region.peersEqualTo(origin))

	origin.learners = append(origin.learners, peer2, peer3)
	region.learners = append(region.learners, peer4)
	re.True(region.peersEqualTo(origin))

	region.voters[2].StoreId = 4
	re.False(region.peersEqualTo(origin))
}

func checkRegions(re *require.Assertions, regions *RegionsInfo) {
	leaderMap := make(map[uint64]uint64)
	followerMap := make(map[uint64]uint64)
	learnerMap := make(map[uint64]uint64)
	witnessMap := make(map[uint64]uint64)
	pendingPeerMap := make(map[uint64]uint64)
	for _, item := range regions.GetRegions() {
		leaderMap[item.leader.StoreId]++
		for _, follower := range item.GetFollowers() {
			followerMap[follower.StoreId]++
		}
		for _, learner := range item.GetLearners() {
			learnerMap[learner.StoreId]++
		}
		for _, witness := range item.GetWitnesses() {
			witnessMap[witness.StoreId]++
		}
		for _, pendingPeer := range item.GetPendingPeers() {
			pendingPeerMap[pendingPeer.StoreId]++
		}
	}
	for key, value := range regions.leaders {
		re.Equal(int(leaderMap[key]), value.length())
	}
	for key, value := range regions.followers {
		re.Equal(int(followerMap[key]), value.length())
	}
	for key, value := range regions.learners {
		re.Equal(int(learnerMap[key]), value.length())
	}
	for key, value := range regions.witnesses {
		re.Equal(int(witnessMap[key]), value.length())
	}
	for key, value := range regions.pendingPeers {
		re.Equal(int(pendingPeerMap[key]), value.length())
	}
}

func BenchmarkUpdateBuckets(b *testing.B) {
	region := NewTestRegionInfo(1, 1, []byte{}, []byte{})
	b.ResetTimer()
	for i := range b.N {
		buckets := &metapb.Buckets{RegionId: 0, Version: uint64(i)}
		region.UpdateBuckets(buckets, nil)
	}
	if region.GetBuckets().GetVersion() != uint64(b.N-1) {
		b.Fatal("update buckets failed")
	}
}

func BenchmarkRandomRegion(b *testing.B) {
	for _, size := range []int{10, 100, 1000, 10000, 100000, 1000000, 10000000} {
		regions := NewRegionsInfo()
		for i := range size {
			peer := &metapb.Peer{StoreId: 1, Id: uint64(i + 1)}
			region := NewRegionInfo(&metapb.Region{
				Id:       uint64(i + 1),
				Peers:    []*metapb.Peer{peer},
				StartKey: fmt.Appendf(nil, "%20d", i),
				EndKey:   fmt.Appendf(nil, "%20d", i+1),
			}, peer)
			origin, overlaps, rangeChanged := regions.SetRegion(region)
			regions.UpdateSubTree(region, origin, overlaps, rangeChanged)
		}
		b.Run(fmt.Sprintf("random region whole range with size %d", size), func(b *testing.B) {
			b.ResetTimer()
			for b.Loop() {
				regions.randLeaderRegion(1, nil)
			}
		})
		b.Run(fmt.Sprintf("random regions whole range with size %d", size), func(b *testing.B) {
			b.ResetTimer()
			for b.Loop() {
				regions.RandLeaderRegions(1, nil)
			}
		})
		ranges := []keyutil.KeyRange{
			keyutil.NewKeyRange(fmt.Sprintf("%20d", size/4), fmt.Sprintf("%20d", size*3/4)),
		}
		b.Run(fmt.Sprintf("random region single range with size %d", size), func(b *testing.B) {
			b.ResetTimer()
			for b.Loop() {
				regions.randLeaderRegion(1, ranges)
			}
		})
		b.Run(fmt.Sprintf("random regions single range with size %d", size), func(b *testing.B) {
			b.ResetTimer()
			for b.Loop() {
				regions.RandLeaderRegions(1, ranges)
			}
		})
		ranges = []keyutil.KeyRange{
			keyutil.NewKeyRange(fmt.Sprintf("%20d", 0), fmt.Sprintf("%20d", size/4)),
			keyutil.NewKeyRange(fmt.Sprintf("%20d", size/4), fmt.Sprintf("%20d", size/2)),
			keyutil.NewKeyRange(fmt.Sprintf("%20d", size/2), fmt.Sprintf("%20d", size*3/4)),
			keyutil.NewKeyRange(fmt.Sprintf("%20d", size*3/4), fmt.Sprintf("%20d", size)),
		}
		b.Run(fmt.Sprintf("random region multiple ranges with size %d", size), func(b *testing.B) {
			b.ResetTimer()
			for b.Loop() {
				regions.randLeaderRegion(1, ranges)
			}
		})
		b.Run(fmt.Sprintf("random regions multiple ranges with size %d", size), func(b *testing.B) {
			b.ResetTimer()
			for b.Loop() {
				regions.RandLeaderRegions(1, ranges)
			}
		})
	}
}

func BenchmarkRandomSetRegion(b *testing.B) {
	regions := NewRegionsInfo()
	var items []*RegionInfo
	for i := range 1000000 {
		peer := &metapb.Peer{StoreId: 1, Id: uint64(i + 1)}
		region := NewRegionInfo(&metapb.Region{
			Id:       uint64(i + 1),
			Peers:    []*metapb.Peer{peer},
			StartKey: fmt.Appendf(nil, "%20d", i),
			EndKey:   fmt.Appendf(nil, "%20d", i+1),
		}, peer)
		origin, overlaps, rangeChanged := regions.SetRegion(region)
		regions.UpdateSubTree(region, origin, overlaps, rangeChanged)
		items = append(items, region)
	}
	b.ResetTimer()
	for i := range b.N {
		item := items[i%len(items)]
		item.approximateKeys = int64(200000)
		item.approximateSize = int64(20)
		origin, overlaps, rangeChanged := regions.SetRegion(item)
		regions.UpdateSubTree(item, origin, overlaps, rangeChanged)
	}
}

func TestGetRegionSizeByRange(t *testing.T) {
	regions := NewRegionsInfo()
	nums := 100001
	for i := range nums {
		peer := &metapb.Peer{StoreId: 1, Id: uint64(i + 1)}
		endKey := fmt.Appendf(nil, "%20d", i+1)
		if i == nums-1 {
			endKey = []byte("")
		}
		region := NewRegionInfo(&metapb.Region{
			Id:       uint64(i + 1),
			Peers:    []*metapb.Peer{peer},
			StartKey: fmt.Appendf(nil, "%20d", i),
			EndKey:   endKey,
		}, peer, SetApproximateSize(10))
		origin, overlaps, rangeChanged := regions.SetRegion(region)
		regions.UpdateSubTree(region, origin, overlaps, rangeChanged)
	}
	totalSize := regions.GetRegionSizeByRange([]byte(""), []byte(""))
	require.Equal(t, int64(nums*10), totalSize)
	for i := 1; i < 10; i++ {
		verifyNum := nums / i
		endKey := fmt.Sprintf("%20d", verifyNum)
		totalSize := regions.GetRegionSizeByRange([]byte(""), []byte(endKey))
		require.Equal(t, int64(verifyNum*10), totalSize)
	}
}

func BenchmarkRandomSetRegionWithGetRegionSizeByRange(b *testing.B) {
	regions := NewRegionsInfo()
	var items []*RegionInfo
	for i := range 1000000 {
		peer := &metapb.Peer{StoreId: 1, Id: uint64(i + 1)}
		region := NewRegionInfo(&metapb.Region{
			Id:       uint64(i + 1),
			Peers:    []*metapb.Peer{peer},
			StartKey: fmt.Appendf(nil, "%20d", i),
			EndKey:   fmt.Appendf(nil, "%20d", i+1),
		}, peer, SetApproximateSize(10))
		origin, overlaps, rangeChanged := regions.SetRegion(region)
		regions.UpdateSubTree(region, origin, overlaps, rangeChanged)
		items = append(items, region)
	}
	b.ResetTimer()
	go func() {
		for {
			regions.GetRegionSizeByRange([]byte(""), []byte(""))
			time.Sleep(time.Millisecond)
		}
	}()
	for i := range b.N {
		item := items[i%len(items)]
		item.approximateKeys = int64(200000)
		origin, overlaps, rangeChanged := regions.SetRegion(item)
		regions.UpdateSubTree(item, origin, overlaps, rangeChanged)
	}
}

func BenchmarkRandomSetRegionWithGetRegionSizeByRangeParallel(b *testing.B) {
	regions := NewRegionsInfo()
	var items []*RegionInfo
	for i := range 1000000 {
		peer := &metapb.Peer{StoreId: 1, Id: uint64(i + 1)}
		region := NewRegionInfo(&metapb.Region{
			Id:       uint64(i + 1),
			Peers:    []*metapb.Peer{peer},
			StartKey: fmt.Appendf(nil, "%20d", i),
			EndKey:   fmt.Appendf(nil, "%20d", i+1),
		}, peer)
		origin, overlaps, rangeChanged := regions.SetRegion(region)
		regions.UpdateSubTree(region, origin, overlaps, rangeChanged)
		items = append(items, region)
	}
	b.ResetTimer()
	go func() {
		for {
			regions.GetRegionSizeByRange([]byte(""), []byte(""))
			time.Sleep(time.Millisecond)
		}
	}()

	b.RunParallel(
		func(pb *testing.PB) {
			for pb.Next() {
				item := items[mrand.IntN(len(items))]
				n := item.Clone(SetApproximateSize(20))
				origin, overlaps, rangeChanged := regions.SetRegion(n)
				regions.UpdateSubTree(item, origin, overlaps, rangeChanged)
			}
		},
	)
}

const (
	peerNum   = 3
	storeNum  = 10
	keyLength = 100
)

var baseID = atomic.Uint64{}

func newRegionInfoIDRandom() *RegionInfo {
	var (
		peers  []*metapb.Peer
		leader *metapb.Peer
	)
	// Randomly select a peer as the leader.
	leaderIdx := mrand.IntN(peerNum)
	for i := range peerNum {
		id := baseID.Add(1)
		// Randomly distribute the peers to different stores.
		p := &metapb.Peer{Id: id, StoreId: uint64(mrand.IntN(storeNum) + 1)}
		if i == leaderIdx {
			leader = p
		}
		peers = append(peers, p)
	}
	regionID := baseID.Add(1)
	return NewRegionInfo(
		&metapb.Region{
			Id:       regionID,
			StartKey: randomBytes(keyLength),
			EndKey:   randomBytes(keyLength),
			Peers:    peers,
		},
		leader,
		SetApproximateSize(10),
		SetApproximateKeys(10),
	)
}

func randomBytes(n int) []byte {
	bytes := make([]byte, n)
	_, err := rand.Read(bytes)
	if err != nil {
		panic(err)
	}
	return bytes
}

func BenchmarkAddRegion(b *testing.B) {
	regions := NewRegionsInfo()
	items := generateRegionItems(10000000)
	b.ResetTimer()
	for i := range b.N {
		origin, overlaps, rangeChanged := regions.SetRegion(items[i])
		regions.UpdateSubTree(items[i], origin, overlaps, rangeChanged)
	}
}

func BenchmarkUpdateSubTreeOrderInsensitive(b *testing.B) {
	for _, size := range []int{10, 100, 1000, 10000, 100000, 1000000, 10000000} {
		regions := NewRegionsInfo()
		items := generateRegionItems(size)
		// Update the subtrees from an empty `*RegionsInfo`.
		b.Run(fmt.Sprintf("from empty with size %d", size), func(b *testing.B) {
			b.ResetTimer()
			for b.Loop() {
				for idx := range items {
					regions.UpdateSubTreeOrderInsensitive(items[idx])
				}
			}
		})

		// Update the subtrees from a non-empty `*RegionsInfo` with the same regions,
		// which means the regions are completely non-overlapped.
		b.Run(fmt.Sprintf("from non-overlapped regions with size %d", size), func(b *testing.B) {
			b.ResetTimer()
			for b.Loop() {
				for idx := range items {
					regions.UpdateSubTreeOrderInsensitive(items[idx])
				}
			}
		})

		// Update the subtrees from a non-empty `*RegionsInfo` with different regions,
		// which means the regions are most likely overlapped.
		b.Run(fmt.Sprintf("from overlapped regions with size %d", size), func(b *testing.B) {
			items = generateRegionItems(size)
			b.ResetTimer()
			for b.Loop() {
				for idx := range items {
					regions.UpdateSubTreeOrderInsensitive(items[idx])
				}
			}
		})
	}
}

func generateRegionItems(size int) []*RegionInfo {
	items := make([]*RegionInfo, size)
	for i := range size {
		items[i] = newRegionInfoIDRandom()
	}
	return items
}

func BenchmarkRegionFromHeartbeat(b *testing.B) {
	for _, tt := range []struct {
		name    string
		order   []uint64
		learner bool
		witness bool
	}{
		{name: "sorted-voters", order: []uint64{1, 2, 3}},
		{name: "unsorted-voters", order: []uint64{3, 1, 2}},
		{name: "learner", order: []uint64{1, 2, 3}, learner: true},
		{name: "witness", order: []uint64{1, 2, 3}, witness: true},
	} {
		b.Run(tt.name, func(b *testing.B) {
			peers := make([]*metapb.Peer, 0, len(tt.order))
			for _, id := range tt.order {
				peer := &metapb.Peer{Id: id, StoreId: id}
				if tt.learner && id == 3 {
					peer.Role = metapb.PeerRole_Learner
				}
				peer.IsWitness = tt.witness && id == 2
				peers = append(peers, peer)
			}
			regionReq := &pdpb.RegionHeartbeatRequest{
				Region: &metapb.Region{
					Id:       1,
					Peers:    peers,
					StartKey: []byte{byte(2)},
					EndKey:   []byte{byte(3)},
					RegionEpoch: &metapb.RegionEpoch{
						ConfVer: 2,
						Version: 1,
					},
				},
				Leader:          peers[0],
				Term:            5,
				ApproximateSize: 10,
				PendingPeers:    []*metapb.Peer{peers[1]},
				DownPeers:       []*pdpb.PeerStats{{Peer: peers[2], DownSeconds: 100}},
			}
			flowRoundDivisor := uint64(3)
			b.ReportAllocs()
			for b.Loop() {
				RegionFromHeartbeat(regionReq, flowRoundDivisor)
			}
		})
	}
}

func TestUpdateRegionEquivalence(t *testing.T) {
	re := require.New(t)
	regionsOld := NewRegionsInfo()
	regionsNew := NewRegionsInfo()
	storeNums := 5
	items := generateTestRegions(1000, storeNums)

	updateRegion := func(item *RegionInfo) {
		// old way
		ctx := ContextTODO()
		_, err := regionsOld.AtomicCheckAndPutRegion(ctx, item)
		re.NoError(err)
		// new way
		newItem := item.Clone()
		ctx = ContextTODO()
		_, err = regionsNew.CheckAndPutRootTree(ctx, newItem)
		re.NoError(err)
		regionsNew.CheckAndPutSubTree(newItem)
	}
	checksEquivalence := func() {
		re.Equal(regionsOld.GetRegionCount([]byte(""), []byte("")), regionsNew.GetRegionCount([]byte(""), []byte("")))
		re.Equal(regionsOld.GetRegionSizeByRange([]byte(""), []byte("")), regionsNew.GetRegionSizeByRange([]byte(""), []byte("")))
		checkRegions(re, regionsOld)
		checkRegions(re, regionsNew)

		for _, r := range regionsOld.GetRegions() {
			re.Equalf(int32(2), r.GetRef(), "inconsistent region %d", r.GetID())
		}
		for _, r := range regionsNew.GetRegions() {
			re.Equalf(int32(2), r.GetRef(), "inconsistent region %d", r.GetID())
		}

		for i := 1; i <= storeNums; i++ {
			re.Equal(regionsOld.GetStoreRegionCount(uint64(i)), regionsNew.GetStoreRegionCount(uint64(i)))
			re.Equal(regionsOld.GetStoreLeaderCount(uint64(i)), regionsNew.GetStoreLeaderCount(uint64(i)))
			re.Equal(regionsOld.GetStorePendingPeerCount(uint64(i)), regionsNew.GetStorePendingPeerCount(uint64(i)))
			re.Equal(regionsOld.GetStoreLearnerRegionSize(uint64(i)), regionsNew.GetStoreLearnerRegionSize(uint64(i)))
			re.Equal(regionsOld.GetStoreRegionSize(uint64(i)), regionsNew.GetStoreRegionSize(uint64(i)))
			re.Equal(regionsOld.GetStoreLeaderRegionSize(uint64(i)), regionsNew.GetStoreLeaderRegionSize(uint64(i)))
			re.Equal(regionsOld.GetStoreFollowerRegionSize(uint64(i)), regionsNew.GetStoreFollowerRegionSize(uint64(i)))
		}
	}

	// Add a region.
	for _, item := range items {
		updateRegion(item)
	}
	checksEquivalence()

	// Merge regions.
	itemA, itemB := items[10], items[11]
	itemMergedAB := itemA.Clone(WithEndKey(itemB.GetEndKey()), WithIncVersion())
	updateRegion(itemMergedAB)
	checksEquivalence()

	// Split
	itemA = itemA.Clone(WithIncVersion(), WithIncVersion())
	itemB = itemB.Clone(WithIncVersion(), WithIncVersion())
	updateRegion(itemA)
	updateRegion(itemB)
	checksEquivalence()
}

func generateTestRegions(count int, storeNum int) []*RegionInfo {
	var items []*RegionInfo
	for i := range count {
		peer1 := &metapb.Peer{StoreId: uint64(i%storeNum + 1), Id: uint64(i*storeNum + 1)}
		peer2 := &metapb.Peer{StoreId: uint64((i+1)%storeNum + 1), Id: uint64(i*storeNum + 2)}
		peer3 := &metapb.Peer{StoreId: uint64((i+2)%storeNum + 1), Id: uint64(i*storeNum + 3)}
		if i%3 == 0 {
			peer2.IsWitness = true
		}
		region := NewRegionInfo(&metapb.Region{
			Id:          uint64(i + 1),
			Peers:       []*metapb.Peer{peer1, peer2, peer3},
			StartKey:    fmt.Appendf(nil, "%20d", i*10),
			EndKey:      fmt.Appendf(nil, "%20d", (i+1)*10),
			RegionEpoch: &metapb.RegionEpoch{ConfVer: 100, Version: 100},
		},
			peer1,
			SetApproximateKeys(10),
			SetApproximateSize(10))
		items = append(items, region)
	}
	return items
}

func TestUpdateRegionEventualConsistency(t *testing.T) {
	re := require.New(t)
	regionsOld := NewRegionsInfo()
	regionsNew := NewRegionsInfo()
	i := 1
	storeNum := 5
	peer1 := &metapb.Peer{StoreId: uint64(i%storeNum + 1), Id: uint64(i*storeNum + 1)}
	peer2 := &metapb.Peer{StoreId: uint64((i+1)%storeNum + 1), Id: uint64(i*storeNum + 2)}
	peer3 := &metapb.Peer{StoreId: uint64((i+2)%storeNum + 1), Id: uint64(i*storeNum + 3)}
	item := NewRegionInfo(&metapb.Region{
		Id:          uint64(i + 1),
		Peers:       []*metapb.Peer{peer1, peer2, peer3},
		StartKey:    fmt.Appendf(nil, "%20d", i*10),
		EndKey:      fmt.Appendf(nil, "%20d", (i+1)*10),
		RegionEpoch: &metapb.RegionEpoch{ConfVer: 100, Version: 100},
	},
		peer1,
		SetApproximateKeys(10),
		SetApproximateSize(10),
	)
	regionItemA := item
	regionPendingItemA := regionItemA.Clone(WithPendingPeers([]*metapb.Peer{peer3}))

	regionItemB := regionItemA.Clone()
	regionPendingItemB := regionItemB.Clone(WithPendingPeers([]*metapb.Peer{peer3}))
	regionGuide := GenerateRegionGuideFunc(true)

	// Old way
	{
		ctx := ContextTODO()
		_, err := regionsOld.AtomicCheckAndPutRegion(ctx, regionPendingItemA)
		re.NoError(err)
		re.Equal(int32(2), regionPendingItemA.GetRef())
		// check new item
		saveKV, saveCache, needSync, _ := regionGuide(ctx, regionItemA, regionPendingItemA)
		re.True(needSync)
		re.True(saveCache)
		re.False(saveKV)
		// update cache
		_, err = regionsOld.AtomicCheckAndPutRegion(ctx, regionItemA)
		re.NoError(err)
		re.Equal(int32(2), regionItemA.GetRef())
	}

	// New way
	{
		// root tree part in order, and updated in order, updated regionPendingItemB first, then regionItemB
		ctx := ContextTODO()
		_, err := regionsNew.CheckAndPutRootTree(ctx, regionPendingItemB)
		re.NoError(err)
		re.Equal(int32(1), regionPendingItemB.GetRef())
		ctx = ContextTODO()
		_, err = regionsNew.CheckAndPutRootTree(ctx, regionItemB)
		re.NoError(err)
		re.Equal(int32(1), regionItemB.GetRef())
		re.Equal(int32(0), regionPendingItemB.GetRef())

		// subtree part missing order, updated regionItemB first, then regionPendingItemB
		regionsNew.CheckAndPutSubTree(regionItemB)
		re.Equal(int32(2), regionItemB.GetRef())
		re.Equal(int32(0), regionPendingItemB.GetRef())
		regionsNew.UpdateSubTreeOrderInsensitive(regionPendingItemB)
		re.Equal(int32(1), regionItemB.GetRef())
		re.Equal(int32(1), regionPendingItemB.GetRef())

		// heartbeat again, no need updates root tree
		saveKV, saveCache, needSync, _ := regionGuide(ctx, regionItemB, regionItemB)
		re.False(needSync)
		re.False(saveCache)
		re.False(saveKV)

		// but need update sub tree again
		item := regionsNew.GetRegion(regionItemB.GetID())
		re.Equal(int32(1), item.GetRef())
		regionsNew.CheckAndPutSubTree(item)
		re.Equal(int32(2), item.GetRef())
	}
}

func TestCheckAndPutSubTree(t *testing.T) {
	re := require.New(t)
	regions := NewRegionsInfo()
	region := NewTestRegionInfo(1, 1, []byte("a"), []byte("b"))
	regions.CheckAndPutSubTree(region)
	// should failed to put because the root tree is missing
	re.Equal(0, regions.tree.length())
}

func TestRegionPreparationWithSharedRegionInfo(t *testing.T) {
	re := require.New(t)
	region := NewTestRegionInfo(1, 1, []byte("a"), []byte("b"))
	left, right := NewRegionsInfo(), NewRegionsInfo()
	left.PutRegion(region)
	right.SetRegion(region)
	re.True(left.IsRegionLeaderPrepared())
	re.False(right.IsRegionLeaderPrepared())
	right.CheckAndPutSubTree(region)
	re.True(right.IsRegionLeaderPrepared())
}

func TestRegionPreparationWithPendingBatch(t *testing.T) {
	re := require.New(t)
	regions := NewRegionsInfo()
	batch := make([]*RegionInfo, 1024)
	for i := range batch {
		peer := &metapb.Peer{Id: uint64(i + 1), StoreId: 1}
		batch[i] = NewRegionInfo(&metapb.Region{
			Id: uint64(i + 1), StartKey: fmt.Appendf(nil, "%04d", i),
			EndKey: fmt.Appendf(nil, "%04d", i+1), Peers: []*metapb.Peer{peer},
		}, peer, SetSource(Heartbeat))
		regions.SetRegion(batch[i])
	}
	re.False(regions.IsRegionLeaderPrepared())
	for i, region := range slices.Backward(batch) {
		regions.CheckAndPutSubTree(region)
		re.Equal(i == 0, regions.IsRegionLeaderPrepared())
	}
}

func TestCntRefAfterResetRegionCache(t *testing.T) {
	re := require.New(t)
	regions := NewRegionsInfo()
	// Put the region first.
	region := NewTestRegionInfo(1, 1, []byte("a"), []byte("b"))
	regions.CheckAndPutRegion(region)
	re.Equal(int32(2), region.GetRef())
	regions.ResetRegionCache()
	// Put the region after reset.
	region = NewTestRegionInfo(1, 1, []byte("a"), []byte("b"))
	re.Zero(region.GetRef())
	regions.CheckAndPutRegion(region)
	re.Equal(int32(2), region.GetRef())
}

func TestCntRefAfterFlowOnlyUpdate(t *testing.T) {
	re := require.New(t)
	ctx := ContextTODO()
	regions := NewRegionsInfo()

	// Initial put: the region lives in both the root tree and the subtree, so ref == 2.
	region := NewTestRegionInfo(1, 1, []byte("a"), []byte("b"), SetWrittenBytes(100))
	regions.CheckAndPutRegion(region)
	re.Equal(int32(2), region.GetRef())
	re.Equal(1, regions.GetStoreLeaderCount(1))

	// Flow-only heartbeat: same range and peers, only the flow differs. This mirrors
	// processRegionHeartbeat: a synchronous root tree update plus an async subtree update.
	flowOnly := region.Clone(SetWrittenBytes(999))
	re.True(region.rangeEqualsTo(flowOnly))
	re.True(region.peersEqualTo(flowOnly))
	_, err := regions.CheckAndPutRootTree(ctx, flowOnly)
	re.NoError(err)
	regions.CheckAndPutSubTree(flowOnly)

	// The region is still present in the subtree and is the live cached object,
	// so its ref must stay at 2 (root tree + overlapTree).
	re.Equal(1, regions.GetStoreLeaderCount(1))
	re.Same(flowOnly, regions.GetRegion(1))
	re.Equal(int32(2), flowOnly.GetRef())

	// A redundant subtree update (the origin.GetRef() < 2 repair path) must not break the count.
	regions.CheckAndPutSubTree(regions.GetRegion(1))
	re.Equal(int32(2), regions.GetRegion(1).GetRef())
}

func TestScanRegion(t *testing.T) {
	var (
		re                   = require.New(t)
		tree                 = newRegionTree()
		needContainAllRanges = true
		regions              []*RegionInfo
		err                  error
	)
	scanError := func(startKey, endKey []byte, limit int) {
		regions, err = scanRegion(tree, &keyutil.KeyRange{StartKey: startKey, EndKey: endKey}, limit, needContainAllRanges)
		re.Error(err)
	}
	scanNoError := func(startKey, endKey []byte, limit int) []*RegionInfo {
		regions, err = scanRegion(tree, &keyutil.KeyRange{StartKey: startKey, EndKey: endKey}, limit, needContainAllRanges)
		re.NoError(err)
		return regions
	}
	// region1
	// [a, b)
	updateNewItem(tree, NewTestRegionInfo(1, 1, []byte("a"), []byte("b")))
	re.Len(scanNoError([]byte("a"), []byte("b"), 0), 1)
	scanError([]byte("a"), []byte("c"), 0)
	re.Len(scanNoError([]byte("a"), []byte("c"), 1), 1)

	// region1 | region2
	// [a, b)  | [b, c)
	updateNewItem(tree, NewTestRegionInfo(2, 1, []byte("b"), []byte("c")))
	re.Len(scanNoError([]byte("a"), []byte("c"), 0), 2)
	re.Len(scanNoError([]byte("a"), []byte("c"), 1), 1)

	// region1 | region2 | region3
	// [a, b)  | [b, c)  | [d, f)
	updateNewItem(tree, NewTestRegionInfo(3, 1, []byte("d"), []byte("f")))
	scanError([]byte("a"), []byte("e"), 0)
	scanError([]byte("c"), []byte("e"), 0)

	// region1 | region2 | region3 | region4
	// [a, b)  | [b, c)  | [d, f)  | [f, i)
	updateNewItem(tree, NewTestRegionInfo(4, 1, []byte("f"), []byte("i")))
	scanError([]byte("c"), []byte("g"), 0)
	re.Len(scanNoError([]byte("g"), []byte("h"), 0), 1)
	re.Equal(uint64(4), regions[0].GetID())
	// test error type
	scanError([]byte(string('a'-1)), []byte("g"), 0)
	re.True(errs.ErrRegionNotAdjacent.Equal(err))

	// region1 | region2 | region3 | region4 | region5 | region6
	// [a, b)  | [b, c)  | [d, f)  | [f, i)  | [j, k)  | [l, +∞)]
	updateNewItem(tree, NewTestRegionInfo(6, 1, []byte("l"), nil))
	// test boundless
	re.Len(scanNoError([]byte("m"), nil, 0), 1)

	// ********** needContainAllRanges = false **********
	// Tests that previously reported errors will no longer report errors.
	needContainAllRanges = false
	re.Len(scanNoError([]byte("a"), []byte("e"), 0), 3)
	re.Len(scanNoError([]byte("c"), []byte("e"), 0), 1)
}

func TestScanRegionLimit(t *testing.T) {
	re := require.New(t)
	regions := NewRegionsInfo()
	// Put 18 regions.
	// [a0, a1) [a1, a2) [a2, a3) [a3, a4) [a4, a5) [a5, a6) [a6, a7) [a7, a8) [a8, a9)
	// [b0, b1) [b1, b2) [b2, b3) [b3, b4) [b4, b5) [b5, b6) [b6, b7) [b7, b8) [b8, b9)
	for i := range 9 {
		aStart := fmt.Appendf(nil, "a%d", i)
		aEnd := fmt.Appendf(nil, "a%d", i+1)
		regions.CheckAndPutRegion(NewTestRegionInfo(uint64(i), 1, aStart, aEnd))

		bStart := fmt.Appendf(nil, "b%d", i)
		bEnd := fmt.Appendf(nil, "b%d", i+1)
		regions.CheckAndPutRegion(NewTestRegionInfo(uint64(i+9), 1, bStart, bEnd))
	}

	for limit := 1; limit <= 18; limit++ {
		KeyRanges := keyutil.NewKeyRanges([]keyutil.KeyRange{
			keyutil.NewKeyRange("a", "b"),
			keyutil.NewKeyRange("b0", ""), // ensure the key ranges are not merged
		})
		resp, err := regions.BatchScanRegions(KeyRanges, WithLimit(limit))
		re.NoError(err)
		re.Len(resp, limit)
	}
}

func TestGetRegionsByIDs(t *testing.T) {
	re := require.New(t)
	regions := NewRegionsInfo()
	byID := map[uint64]*RegionInfo{
		1: NewTestRegionInfo(1, 1, []byte("a"), []byte("b")),
		2: NewTestRegionInfo(2, 1, []byte("b"), []byte("c")),
		3: NewTestRegionInfo(3, 1, []byte("c"), []byte("d")),
	}
	for _, region := range byID {
		regions.CheckAndPutRegion(region)
	}
	re.Empty(regions.GetRegionsByIDs(nil))

	// Preserve input positions, including duplicate and missing IDs, across batches.
	pattern := []uint64{3, 99, 1, 3, 2}
	ids := make([]uint64, RegionQueryBatchSize+len(pattern))
	for i := range ids {
		ids[i] = pattern[i%len(pattern)]
	}
	got := regions.GetRegionsByIDs(ids)
	re.Len(got, len(ids))
	for i, id := range ids {
		if expected := byID[id]; expected != nil {
			re.Same(expected, got[i], "input position %d", i)
		} else {
			re.Nil(got[i], "input position %d", i)
		}
	}

	// Reuse a populated destination across batches, including missing IDs.
	buffer := make([]*RegionInfo, len(ids)+1)
	for i := range buffer {
		buffer[i] = byID[1]
	}
	for _, size := range []int{len(ids), 3, 0, len(ids)} {
		reused := regions.GetRegionsByIDsInto(ids[:size], buffer)
		re.Equal(got[:size], reused)
		if size > 0 {
			re.Same(&buffer[0], &reused[0], "reuse the destination backing array")
		}
	}
	re.Equal(got, regions.GetRegionsByIDsInto(ids, buffer[:1:1]), "grow an undersized destination")
	for _, size := range []int{len(ids), 3, 0, len(ids)} {
		loaded := regions.LoadRegionsByIDsInto(ids[:size], buffer)
		re.Equal(got[:size], loaded)
		if size > 0 {
			re.Same(&buffer[0], &loaded[0])
		}
	}
	re.Equal(got, regions.LoadRegionsByIDsInto(ids, nil))
	re.Equal([]*RegionInfo{nil, nil}, new(RegionsInfo).LoadRegionsByIDsInto(ids[:2], buffer),
		"an uninitialized cache must clear reused results")
}

func TestLoadRegionLifecycle(t *testing.T) {
	re := require.New(t)
	regions, other := NewRegionsInfo(), NewRegionsInfo()
	first := NewTestRegionInfo(1, 1, []byte("a"), []byte("b"), WithIncVersion())
	regions.CheckAndPutRegion(first)
	other.CheckAndPutRegion(first)
	re.Same(first, regions.LoadRegion(1))
	re.Nil(regions.LoadRegion(99))
	re.Nil(new(RegionsInfo).LoadRegion(1))
	updated := first.Clone(SetApproximateSize(20), WithIncVersion())
	regions.CheckAndPutRegion(updated)
	re.Same(updated, regions.LoadRegion(1))
	re.Same(first, other.LoadRegion(1))
	re.NotEqual(first.GetApproximateSize(), updated.GetApproximateSize())
	re.Equal([]*RegionInfo{first}, regions.CheckAndPutRegion(first))
	re.Same(updated, regions.LoadRegion(1), "rejected stale updates must not be published")

	// Readers must finish even while the publication root lock is held.
	regions.t.Lock()
	got := regions.LoadRegion(1)
	batch := regions.LoadRegionsByIDsInto([]uint64{1, 99, 1}, nil)
	regions.t.Unlock()
	re.Same(updated, got)
	re.Equal([]*RegionInfo{updated, nil, updated}, batch)

	regions.RemoveRegion(updated)
	regions.RemoveRegion(updated)
	re.Zero(regions.GetTotalRegionCount(), "repeated removal must not change the ID count")
	re.Nil(regions.LoadRegion(1))
	regions.CheckAndPutRegion(first)
	re.Same(first, regions.LoadRegion(1))
	regions.ResetRegionCache()
	re.Zero(regions.GetTotalRegionCount())
	re.Nil(regions.LoadRegion(1))
	re.Empty(regions.GetRegions())
	regions.CheckAndPutRegion(updated)
	re.Same(updated, regions.LoadRegion(1))
	re.Same(first, other.LoadRegion(1))
}

func TestLoadRegionOverlapAndConcurrentPublication(t *testing.T) {
	re := require.New(t)
	regions := NewRegionsInfo()
	first := NewTestRegionInfo(1, 1, []byte("a"), []byte("b"))
	second := NewTestRegionInfo(2, 1, []byte("b"), []byte("c"))
	regions.CheckAndPutRegion(first)
	regions.CheckAndPutRegion(second)
	merged := NewTestRegionInfo(3, 1, []byte("a"), []byte("c"), WithIncVersion())
	regions.CheckAndPutRegion(merged)
	re.Nil(regions.LoadRegion(1))
	re.Nil(regions.LoadRegion(2))
	re.Same(merged, regions.LoadRegion(3))
	re.Equal(1, regions.GetTotalRegionCount())
	re.Len(regions.GetRegions(), 1)
	re.Len(regions.GetMetaRegions(), 1)
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 1000 {
			regions.SetRegion(merged.Clone(SetApproximateSize(int64(i))))
		}
	})
	wg.Go(func() {
		for range 1000 {
			region := regions.LoadRegion(3)
			if region == nil || region.GetID() != 3 || region.GetApproximateSize() < 0 || region.GetApproximateSize() > 999 {
				t.Errorf("invalid published region: %v", region)
				return
			}
		}
	})
	wg.Wait()
	re.Equal(int64(999), regions.LoadRegion(3).GetApproximateSize())
}

func TestRegionIndex(t *testing.T) {
	index := newRegionIndex()
	expected := make(map[uint64]*regionEntry)
	rng := mrand.New(mrand.NewPCG(11431, 1))
	ids := make([]uint64, 1024)
	for i := range ids {
		ids[i] = rng.Uint64()
	}
	ids[0], ids[1] = 0, math.MaxUint64
	for step := range 8192 {
		id := ids[rng.IntN(len(ids))]
		if step%3 == 0 {
			index.delete(id)
			delete(expected, id)
		} else {
			entry := new(regionEntry)
			index.store(id, entry)
			expected[id] = entry
		}
		for _, key := range []uint64{id, ids[rng.IntN(len(ids))]} {
			want, exists := expected[key]
			got, found := index.load(key)
			require.Equal(t, exists, found)
			require.Same(t, want, got)
		}
	}
	for _, id := range ids {
		want, exists := expected[id]
		got, found := index.load(id)
		require.Equal(t, exists, found)
		require.Same(t, want, got)
		index.delete(id)
		got, found = index.load(id)
		require.False(t, found)
		require.Nil(t, got)
	}
	require.Nil(t, index.root.Load(), "empty membership must release its index nodes")
}

func TestLoadRegionConcurrentMembership(t *testing.T) {
	regions := NewRegionsInfo()
	const count = 1024
	items := make([]*RegionInfo, count)
	for i := range items {
		// Spread IDs across the uint64 range while keeping ranges adjacent.
		id := uint64(i+1) * 0x9e3779b97f4a7c15
		items[i] = NewTestRegionInfo(id, 1, fmt.Appendf(nil, "%020d", i), fmt.Appendf(nil, "%020d", i+1))
		regions.PutRegion(items[i])
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		<-start
		for _, item := range items {
			regions.RemoveRegion(item)
		}
		for _, item := range items {
			regions.PutRegion(item.Clone(SetApproximateSize(20)))
		}
	})
	wg.Go(func() {
		<-start
		for range 8 {
			for _, item := range items {
				if got := regions.LoadRegion(item.GetID()); got != nil && got.GetID() != item.GetID() {
					t.Errorf("loaded Region %d for ID %d", got.GetID(), item.GetID())
					return
				}
			}
		}
	})
	close(start)
	wg.Wait()
	for _, item := range items {
		got := regions.LoadRegion(item.GetID())
		require.NotNil(t, got)
		require.Equal(t, int64(20), got.GetApproximateSize())
		regions.RemoveRegion(got)
		require.Nil(t, regions.LoadRegion(item.GetID()))
	}
	require.Nil(t, regions.regionReadIndex.Load().root.Load(), "empty membership must release its index nodes")
}

func TestQueryRegions(t *testing.T) {
	re := require.New(t)
	regions := NewRegionsInfo()
	regions.CheckAndPutRegion(NewTestRegionInfo(1, 1, []byte("a"), []byte("b")))
	regions.CheckAndPutRegion(NewTestRegionInfo(2, 1, []byte("b"), []byte("c")))
	regions.CheckAndPutRegion(NewTestRegionInfo(3, 1, []byte("d"), []byte("e")))
	// Query regions by keys.
	keyIDMap, prevKeyIDMap, regionsByID := regions.QueryRegions(
		[][]byte{[]byte("a"), []byte("b"), []byte("c")},
		nil,
		nil,
		false,
	)
	re.Len(keyIDMap, 3)
	re.Empty(prevKeyIDMap)
	re.Equal(uint64(1), keyIDMap[0])
	re.Equal(uint64(2), keyIDMap[1])
	re.Zero(keyIDMap[2]) // The key is not in the region tree, so its ID should be 0.
	re.Len(regionsByID, 2)
	re.Equal(uint64(1), regionsByID[1].GetRegion().GetId())
	re.Equal(uint64(2), regionsByID[2].GetRegion().GetId())
	// Query regions by IDs.
	keyIDMap, prevKeyIDMap, regionsByID = regions.QueryRegions(
		nil,
		nil,
		[]uint64{1, 2, 3},
		false,
	)
	re.Empty(keyIDMap)
	re.Empty(prevKeyIDMap)
	re.Len(regionsByID, 3)
	re.Equal(uint64(1), regionsByID[1].GetRegion().GetId())
	re.Equal(uint64(2), regionsByID[2].GetRegion().GetId())
	re.Equal(uint64(3), regionsByID[3].GetRegion().GetId())
	// Query the region that does not exist.
	keyIDMap, prevKeyIDMap, regionsByID = regions.QueryRegions(
		nil,
		nil,
		[]uint64{4},
		false,
	)
	re.Empty(keyIDMap)
	re.Empty(prevKeyIDMap)
	re.Len(regionsByID, 1)
	re.Nil(regionsByID[4])
	keyIDMap, prevKeyIDMap, regionsByID = regions.QueryRegions(
		[][]byte{[]byte("c")},
		nil,
		nil,
		false,
	)
	re.Len(keyIDMap, 1)
	re.Empty(prevKeyIDMap)
	re.Zero(keyIDMap[0])
	re.Empty(regionsByID)
	keyIDMap, prevKeyIDMap, regionsByID = regions.QueryRegions(
		[][]byte{[]byte("c")},
		nil,
		[]uint64{4},
		false,
	)
	re.Len(keyIDMap, 1)
	re.Empty(prevKeyIDMap)
	re.Zero(keyIDMap[0])
	re.Nil(regionsByID[4])
	// Query regions by keys, previous keys and IDs.
	keyIDMap, prevKeyIDMap, regionsByID = regions.QueryRegions(
		[][]byte{[]byte("b"), []byte("c")},
		[][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d"), []byte("e"), []byte("f")},
		[]uint64{1, 3},
		false,
	)
	re.Len(keyIDMap, 2)
	re.Len(prevKeyIDMap, 6)
	re.Equal(uint64(2), keyIDMap[0])
	re.Zero(keyIDMap[1])
	re.Zero(prevKeyIDMap[0])
	re.Equal(uint64(1), prevKeyIDMap[1])
	re.Zero(prevKeyIDMap[2])
	re.Zero(prevKeyIDMap[3])
	re.Zero(prevKeyIDMap[4])
	re.Zero(prevKeyIDMap[5])
	re.Len(regionsByID, 3)
	re.Equal(uint64(1), regionsByID[1].GetRegion().GetId())
	re.Equal(uint64(2), regionsByID[2].GetRegion().GetId())
	re.Equal(uint64(3), regionsByID[3].GetRegion().GetId())
}

func TestCodecRule(t *testing.T) {
	re := require.New(t)
	for _, v := range []string{"leader", "peer", "learner", "witness"} {
		rule := NewRule(v)
		if rule != Unknown {
			re.Equal(rule.String(), v)
		}
		body, err := json.Marshal(&rule)
		re.NoError(err)
		re.Equal(strings.Join([]string{"\"", rule.String(), "\""}, ""), string(body))
		var rule2 Rule
		re.NoError(json.Unmarshal(body, &rule2))
		re.Equal(rule.String(), rule2.String())
	}
}

func TestRegionCount(t *testing.T) {
	re := require.New(t)
	regions := NewRegionsInfo()

	regions.CheckAndPutRegion(NewTestRegionInfo(1, 1, []byte("a"), []byte("c")))
	regions.CheckAndPutRegion(NewTestRegionInfo(2, 1, []byte("e"), []byte("g")))
	regions.CheckAndPutRegion(NewTestRegionInfo(3, 1, []byte("g"), []byte("i")))
	for _, key := range [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d"), []byte("e"), []byte("f"), []byte("g"), []byte("h"), []byte("")} {
		count := regions.GetRegionCount([]byte("a"), key)
		scanCount := len(regions.ScanRegions([]byte("a"), key, 100))
		re.Equal(count, scanCount, "endKey: %s", key)

		count = regions.GetRegionCount([]byte(""), key)
		scanCount = len(regions.ScanRegions([]byte(""), key, 100))
		re.Equal(count, scanCount, "endKey: %s", key)

		count = regions.GetRegionCount(key, []byte("i"))
		scanCount = len(regions.ScanRegions(key, []byte("i"), 100))
		re.Equal(count, scanCount, "startKey: %s", key)

		count = regions.GetRegionCount(key, []byte(""))
		scanCount = len(regions.ScanRegions(key, []byte(""), 100))
		re.Equal(count, scanCount, "startKey: %s", key)
	}
}

func TestResetRegionCache(t *testing.T) {
	re := require.New(t)
	regions := NewRegionsInfo()

	// Create and add some regions
	region1 := NewTestRegionInfo(1, 1, []byte("a"), []byte("b"))
	region2 := NewTestRegionInfo(2, 1, []byte("b"), []byte("c"))
	region3 := NewTestRegionInfo(3, 1, []byte("c"), []byte("d"))

	// Put regions to populate all the maps and trees
	regions.CheckAndPutRegion(region1)
	regions.CheckAndPutRegion(region2)
	regions.CheckAndPutRegion(region3)

	// Verify that regions are populated
	re.Equal(3, regions.GetTotalRegionCount())
	re.NotNil(regions.GetRegion(1))
	re.NotNil(regions.GetRegion(2))
	re.NotNil(regions.GetRegion(3))

	// Verify that subRegions is populated
	re.NotEmpty(regions.subRegions)

	// Reset the cache
	regions.ResetRegionCache()

	// Verify that all fields are properly reset
	re.Equal(0, regions.GetTotalRegionCount())
	re.Nil(regions.GetRegion(1))
	re.Nil(regions.GetRegion(2))
	re.Nil(regions.GetRegion(3))

	// Verify that subRegions is properly reset
	re.Empty(regions.subRegions)

	// Verify that all other maps are reset
	re.Empty(regions.leaders)
	re.Empty(regions.followers)
	re.Empty(regions.learners)
	re.Empty(regions.witnesses)
	re.Empty(regions.pendingPeers)

	// Verify that trees are reset
	re.Equal(0, regions.tree.length())
	re.Equal(0, regions.overlapTree.length())

	// Verify that we can add new regions after reset
	newRegion := NewTestRegionInfo(4, 1, []byte("d"), []byte("e"))
	regions.CheckAndPutRegion(newRegion)
	re.Equal(1, regions.GetTotalRegionCount())
	re.NotNil(regions.GetRegion(4))
}

func TestResetRegionCacheWithHeartbeat(t *testing.T) {
	re := require.New(t)
	regions := NewRegionsInfo()
	region := NewTestRegionInfo(1, 1, []byte("a"), []byte("b"), SetSource(Heartbeat))
	rootReset, resumeReset, resetDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(resumeReset) })
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/core/afterResetRegionRoot", func() {
		close(rootReset)
		<-resumeReset
	}))
	t.Cleanup(func() {
		resume()
		<-resetDone
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/core/afterResetRegionRoot"))
	})
	go func() {
		regions.ResetRegionCache()
		close(resetDone)
	}()
	<-rootReset

	heartbeatDone := make(chan error, 1)
	heartbeat := func() {
		_, err := regions.CheckAndPutRootTree(ContextTODO(), region)
		if err == nil {
			regions.CheckAndPutSubTree(region)
		}
		heartbeatDone <- err
	}
	// If the root is writable between clears, finish the heartbeat before the
	// subtree reset. Otherwise, let the heartbeat resume after the reset.
	if regions.t.TryRLock() {
		regions.t.RUnlock()
		heartbeat()
	} else {
		go heartbeat()
	}
	resume()
	<-resetDone
	re.NoError(<-heartbeatDone)
	re.Same(region, regions.GetRegion(1))
	re.Equal(1, regions.GetStoreLeaderCount(1))
	re.Equal(1, regions.GetStoreRegionCount(1))
	re.Equal(int32(2), region.GetRef())
	re.True(regions.IsRegionLeaderPrepared())
}

func TestResetRegionCacheWithPendingSubTree(t *testing.T) {
	re := require.New(t)
	regions := NewRegionsInfo()
	region := NewTestRegionInfo(1, 1, []byte("a"), []byte("b"), SetSource(Heartbeat))
	_, err := regions.CheckAndPutRootTree(ContextTODO(), region)
	re.NoError(err)
	regions.ResetRegionCache()
	regions.CheckAndPutSubTree(region)
	re.Zero(regions.GetTotalRegionCount())
	re.Zero(regions.GetStoreRegionCount(1))

	region = NewTestRegionInfo(1, 1, []byte("a"), []byte("b"), SetSource(Heartbeat))
	_, err = regions.CheckAndPutRootTree(ContextTODO(), region)
	re.NoError(err)
	regions.CheckAndPutSubTree(region)
	re.Equal(1, regions.GetStoreLeaderCount(1))
	re.Equal(int32(2), region.GetRef())
	re.True(regions.IsRegionLeaderPrepared())
}

func TestResetRegionCacheConcurrentAccess(t *testing.T) {
	regions := NewRegionsInfo()
	const count = 64
	start := make(chan struct{})
	errors := make(chan error, count)
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		<-start
		for range count {
			regions.ResetRegionCache()
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for i := range count {
			region := NewTestRegionInfo(uint64(i+1), 1, []byte{byte(i)}, []byte{byte(i + 1)}, SetSource(Heartbeat))
			if _, err := regions.CheckAndPutRootTree(ContextTODO(), region); err != nil {
				errors <- err
				continue
			}
			regions.CheckAndPutSubTree(region)
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for i := range count {
			id := uint64(i + 1)
			if region := regions.LoadRegion(id); region != nil && region.GetID() != id {
				t.Errorf("loaded Region %d for ID %d", region.GetID(), id)
			}
			regions.IsRegionLeaderPrepared()
			regions.GetStoreStats(1)
		}
	}()
	close(start)
	wg.Wait()
	close(errors)
	for err := range errors {
		require.NoError(t, err)
	}

	regions.ResetRegionCache()
	region := NewTestRegionInfo(1, 1, []byte("a"), []byte("b"), SetSource(Heartbeat))
	_, err := regions.CheckAndPutRootTree(ContextTODO(), region)
	require.NoError(t, err)
	regions.CheckAndPutSubTree(region)
	require.Equal(t, 1, regions.GetStoreLeaderCount(1))
	require.True(t, regions.IsRegionLeaderPrepared())
	require.Same(t, region, regions.LoadRegion(1))
}

func TestGetBucketMeta(t *testing.T) {
	re := require.New(t)
	region := NewTestRegionInfo(1, 1, []byte("a"), []byte("d"))
	re.Nil(region.GetBuckets())
	origin := NewTestRegionInfo(1, 2, []byte("a"), []byte("d"))
	bucket := &metapb.Buckets{
		RegionId: 100,
		Version:  1,
		Keys:     [][]byte{[]byte("a"), []byte("b"), []byte("d")},
	}
	origin.UpdateBuckets(bucket, nil)
	re.Equal(uint64(1), origin.GetBuckets().GetVersion())
	region.Inherit(origin, true)
	re.Equal(uint64(1), region.GetBuckets().GetVersion())

	// Inherit false if region has bucket meta
	bucket1 := &metapb.Buckets{
		RegionId: 100,
		Version:  2,
		Keys:     [][]byte{[]byte("a"), []byte("b"), []byte("d")},
	}
	re.True(origin.UpdateBuckets(bucket1, origin.GetBuckets()))
	re.Equal(uint64(2), origin.GetBuckets().GetVersion())
	region.bucketMeta = &metapb.BucketMeta{
		Version: 1,
		Keys:    [][]byte{[]byte("a"), []byte("b"), []byte("d")},
	}
	region.Inherit(origin, true)
	// Inherit false if region
	re.Equal(uint64(1), region.GetBuckets().GetVersion())
}

func BenchmarkQueryRegions(b *testing.B) {
	regionSizes := []int{100, 1000, 10000, 100000}
	querySizes := []int{10, 50, 100, 500, 1000}

	for _, regionSize := range regionSizes {
		regions := NewRegionsInfo()
		var regionIDs []uint64
		var keys [][]byte
		var prevKeys [][]byte

		for i := range regionSize {
			peer := &metapb.Peer{StoreId: 1, Id: uint64(i + 1)}
			startKey := fmt.Appendf(nil, "%20d", i*10)
			endKey := fmt.Appendf(nil, "%20d", (i+1)*10)
			region := NewRegionInfo(&metapb.Region{
				Id:       uint64(i + 1),
				Peers:    []*metapb.Peer{peer},
				StartKey: startKey,
				EndKey:   endKey,
			}, peer)
			regions.CheckAndPutRegion(region)
			regionIDs = append(regionIDs, uint64(i+1))
			keys = append(keys, startKey)
			prevKeys = append(prevKeys, endKey)
		}

		for _, querySize := range querySizes {
			if querySize > regionSize {
				continue
			}

			queryIDs := make([]uint64, querySize)
			queryKeys := make([][]byte, querySize)
			queryPrevKeys := make([][]byte, querySize)
			step := regionSize / querySize
			for i := range querySize {
				idx := i * step
				queryIDs[i] = regionIDs[idx]
				queryKeys[i] = keys[idx]
				queryPrevKeys[i] = prevKeys[idx]
			}

			b.Run(fmt.Sprintf("QueryByKeys_regions=%d_queries=%d", regionSize, querySize), func(b *testing.B) {
				b.ResetTimer()
				for b.Loop() {
					regions.QueryRegions(queryKeys, nil, nil, false)
				}
			})

			b.Run(fmt.Sprintf("QueryByPrevKeys_regions=%d_queries=%d", regionSize, querySize), func(b *testing.B) {
				b.ResetTimer()
				for b.Loop() {
					regions.QueryRegions(nil, queryPrevKeys, nil, false)
				}
			})

			b.Run(fmt.Sprintf("QueryByIDs_regions=%d_queries=%d", regionSize, querySize), func(b *testing.B) {
				b.ResetTimer()
				for b.Loop() {
					regions.QueryRegions(nil, nil, queryIDs, false)
				}
			})

			b.Run(fmt.Sprintf("QueryMixed_regions=%d_queries=%d", regionSize, querySize), func(b *testing.B) {
				halfSize := querySize / 2
				mixedKeys := queryKeys[:halfSize]
				mixedPrevKeys := queryPrevKeys[:halfSize]
				mixedIDs := queryIDs[:halfSize]
				b.ResetTimer()
				for b.Loop() {
					regions.QueryRegions(mixedKeys, mixedPrevKeys, mixedIDs, false)
				}
			})
		}
	}
}

func TestValidateBatchSplitRequest(t *testing.T) {
	region := &metapb.Region{Id: 1, RegionEpoch: &metapb.RegionEpoch{ConfVer: 1}, Peers: []*metapb.Peer{{Id: 1, StoreId: 1}, {Id: 2, StoreId: 2}, {Id: 3, StoreId: 3}}}
	require.NoError(t, ValidateBatchSplitRequest(MaxBatchSplitCount, region))
	require.NoError(t, ValidateBatchSplitRequest(0, region))
	for _, test := range []struct {
		peers int
		count uint32
		valid bool
	}{
		{0, MaxBatchSplitCount, true},
		{1, MaxBatchSplitCount, true},
		{3, MaxBatchSplitCount, true},
		{3, MaxBatchSplitCount + 1, false},
		{5, 100000, true},
		{5, MaxBatchSplitCount, false},
		{9, 50000, true},
		{9, 100000, false},
		{100, 8000, true},
		{32766, 0, true},
		{32766, 25, true},
		{32766, 26, false},
	} {
		t.Run(fmt.Sprintf("peers-%d-splits-%d", test.peers, test.count), func(t *testing.T) {
			peers := make([]*metapb.Peer, test.peers)
			ids := make([]uint64, test.peers)
			for i := range peers {
				peers[i] = &metapb.Peer{Id: uint64(i + 1)}
				ids[i] = math.MaxUint64
			}
			request := &metapb.Region{Peers: peers}
			err := ValidateBatchSplitRequest(test.count, request)
			if !test.valid {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			split := &pdpb.SplitID{NewRegionId: math.MaxUint64, NewPeerIds: ids}
			response := &pdpb.AskBatchSplitResponse{Header: &pdpb.ResponseHeader{ClusterId: math.MaxUint64}, Ids: make([]*pdpb.SplitID, test.count)}
			for i := range response.Ids {
				response.Ids[i] = split
			}
			require.LessOrEqual(t, response.Size(), MaxBatchSplitResponseSize)
		})
	}
	// Exercise packed-peer and enclosing-message length prefix transitions as
	// well as regions where the split count cap is stricter than the byte budget.
	for _, peerCount := range []int{0, 1, 3, 5, 6, 7, 11, 12, 13, 1636, 1637, 1638, 1639, 32766} {
		t.Run(fmt.Sprintf("wire-size-boundary-peers-%d", peerCount), func(t *testing.T) {
			ids := make([]uint64, peerCount)
			for i := range ids {
				ids[i] = math.MaxUint64
			}
			region := &metapb.Region{Peers: make([]*metapb.Peer, peerCount)}
			split := &pdpb.SplitID{NewRegionId: math.MaxUint64, NewPeerIds: ids}
			response := &pdpb.AskBatchSplitResponse{Header: &pdpb.ResponseHeader{ClusterId: math.MaxUint64}}
			headerSize := response.Size()
			response.Ids = []*pdpb.SplitID{split}
			splitSize := response.Size() - headerSize
			limit := min(MaxBatchSplitCount, (MaxBatchSplitResponseSize-headerSize)/splitSize)
			response.Ids = make([]*pdpb.SplitID, limit)
			for i := range response.Ids {
				response.Ids[i] = split
			}
			require.NoError(t, ValidateBatchSplitRequest(uint32(limit), region))
			encoded, err := response.Marshal()
			require.NoError(t, err)
			require.LessOrEqual(t, len(encoded), MaxBatchSplitResponseSize)
			schedulingResponse := &schedulingpb.AskBatchSplitResponse{
				Header: &schedulingpb.ResponseHeader{ClusterId: math.MaxUint64},
				Ids:    response.Ids,
			}
			encodedScheduling, err := schedulingResponse.Marshal()
			require.NoError(t, err)
			require.Len(t, encodedScheduling, len(encoded))
			require.Error(t, ValidateBatchSplitRequest(uint32(limit+1), region))
			if limit < MaxBatchSplitCount {
				response.Ids = append(response.Ids, split)
				require.Greater(t, response.Size(), MaxBatchSplitResponseSize)
			}
		})
	}
}
