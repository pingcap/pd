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
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/storage"
)

func TestRegionStatsObserveIAKVSize(t *testing.T) {
	re := require.New(t)
	region := core.NewRegionInfo(
		&metapb.Region{Id: 1},
		nil,
		core.SetApproximateKvSize(100),
		core.SetApproximateIAKvSize(40),
	)

	stats := GetRegionStats([]*core.RegionInfo{region}, nil)
	re.Equal(int64(100), stats.UserStorageSize)
	re.Equal(int64(40), stats.UserIAStorageSize)
	data, err := json.Marshal(stats)
	re.NoError(err)
	var response map[string]any
	re.NoError(json.Unmarshal(data, &response))
	re.Equal(float64(40), response["user_ia_storage_size"])

	region = region.Clone(core.SetApproximateIAKvSize(120))
	stats = GetRegionStats([]*core.RegionInfo{region}, nil)
	re.Equal(int64(100), stats.UserIAStorageSize)
}

func TestRegionStatsEmptyCountUsesKeys(t *testing.T) {
	regions := []*core.RegionInfo{
		core.NewRegionInfo(&metapb.Region{Id: 1}, nil,
			core.SetApproximateSize(1),
			core.SetApproximateKeys(0)),
		core.NewRegionInfo(&metapb.Region{Id: 2}, nil,
			core.SetApproximateSize(1),
			core.SetApproximateKeys(1)),
	}

	require.Equal(t, 1, GetRegionStats(regions, nil).EmptyCount)
}

func TestRegionStatistics(t *testing.T) {
	re := require.New(t)
	store := storage.NewStorageWithMemoryBackend()
	manager := placement.NewRuleManager(context.Background(), store, nil, nil)
	err := manager.Initialize(3, []string{"zone", "rack", "host"}, "", false)
	re.NoError(err)
	opt := mockconfig.NewTestOptions()
	opt.SetPlacementRuleEnabled(false)
	peers := []*metapb.Peer{
		{Id: 5, StoreId: 1},
		{Id: 6, StoreId: 2},
		{Id: 4, StoreId: 3},
		{Id: 8, StoreId: 7, Role: metapb.PeerRole_Learner},
	}

	metaStores := []*metapb.Store{
		{Id: 1, Address: "mock://tikv-1:1"},
		{Id: 2, Address: "mock://tikv-2:2"},
		{Id: 3, Address: "mock://tikv-3:3"},
		{Id: 7, Address: "mock://tikv-7:7"},
	}

	basicCluster := core.NewBasicCluster()
	stores := make([]*core.StoreInfo, 0, len(metaStores))
	for _, m := range metaStores {
		s := core.NewStoreInfo(m)
		stores = append(stores, s)
		basicCluster.PutStore(s)
	}

	downPeers := []*pdpb.PeerStats{
		{Peer: peers[0], DownSeconds: 3608},
		{Peer: peers[1], DownSeconds: 3608},
	}

	store3 := stores[3].Clone(core.SetStoreState(metapb.StoreState_Offline, false))
	stores[3] = store3
	basicCluster.PutStore(store3)
	r1 := &metapb.Region{Id: 1, Peers: peers, StartKey: []byte("aa"), EndKey: []byte("bb")}
	r2 := &metapb.Region{Id: 2, Peers: peers[0:2], StartKey: []byte("cc"), EndKey: []byte("dd")}
	region1 := core.NewRegionInfo(r1, peers[0])
	region2 := core.NewRegionInfo(r2, peers[0])
	regionStats := NewRegionStatistics(basicCluster, opt, manager)
	regionStats.Observe(region1, stores)
	re.False(regionStats.RegionStatsNeedUpdate(region1))
	re.Len(regionStats.stats[ExtraPeer], 1)
	re.Len(regionStats.stats[LearnerPeer], 1)
	re.Len(regionStats.stats[EmptyRegion], 1)
	re.Len(regionStats.stats[UndersizedRegion], 1)
	re.Len(regionStats.stats[OfflinePeer], 1)

	regionWithKeys := region1.Clone(core.SetApproximateSize(1), core.SetApproximateKeys(2))
	re.True(regionStats.RegionStatsNeedUpdate(regionWithKeys))
	regionStats.Observe(regionWithKeys, stores)
	re.Empty(regionStats.stats[EmptyRegion])

	region1 = region1.Clone(
		core.WithDownPeers(downPeers),
		core.WithPendingPeers(peers[0:1]),
		core.SetApproximateSize(144),
	)
	regionStats.Observe(region1, stores)
	re.Len(regionStats.stats[ExtraPeer], 1)
	re.Empty(regionStats.stats[MissPeer])
	re.Len(regionStats.stats[DownPeer], 1)
	re.Len(regionStats.stats[PendingPeer], 1)
	re.Len(regionStats.stats[LearnerPeer], 1)
	re.Empty(regionStats.stats[EmptyRegion])
	re.Len(regionStats.stats[OversizedRegion], 1)
	re.Empty(regionStats.stats[UndersizedRegion])
	re.Len(regionStats.stats[OfflinePeer], 1)

	region2 = region2.Clone(core.WithDownPeers(downPeers[0:1]))
	regionStats.Observe(region2, stores[0:2])
	re.Len(regionStats.stats[ExtraPeer], 1)
	re.Len(regionStats.stats[MissPeer], 1)
	re.Len(regionStats.stats[DownPeer], 2)
	re.Len(regionStats.stats[PendingPeer], 1)
	re.Len(regionStats.stats[LearnerPeer], 1)
	re.Len(regionStats.stats[OversizedRegion], 1)
	re.Len(regionStats.stats[UndersizedRegion], 1)
	re.Len(regionStats.stats[OfflinePeer], 1)

	region1 = region1.Clone(core.WithRemoveStorePeer(7))
	regionStats.Observe(region1, stores[0:3])
	re.Empty(regionStats.stats[ExtraPeer])
	re.Len(regionStats.stats[MissPeer], 1)
	re.Len(regionStats.stats[DownPeer], 2)
	re.Len(regionStats.stats[PendingPeer], 1)
	re.Empty(regionStats.stats[LearnerPeer])
	re.Empty(regionStats.stats[OfflinePeer])

	store3 = stores[3].Clone(core.SetStoreState(metapb.StoreState_Up))
	stores[3] = store3
	basicCluster.PutStore(store3)
	regionStats.Observe(region1, stores)
	re.Empty(regionStats.stats[OfflinePeer])
}

func TestRegionStatisticsWithPlacementRule(t *testing.T) {
	re := require.New(t)
	store := storage.NewStorageWithMemoryBackend()
	manager := placement.NewRuleManager(context.Background(), store, nil, nil)
	err := manager.Initialize(3, []string{"zone", "rack", "host"}, "", false)
	re.NoError(err)
	opt := mockconfig.NewTestOptions()
	opt.SetPlacementRuleEnabled(true)
	peers := []*metapb.Peer{
		{Id: 5, StoreId: 1},
		{Id: 6, StoreId: 2},
		{Id: 4, StoreId: 3},
		{Id: 8, StoreId: 7, Role: metapb.PeerRole_Learner},
		{Id: 9, StoreId: 8, IsWitness: true},
	}
	metaStores := []*metapb.Store{
		{Id: 1, Address: "mock://tikv-1:1"},
		{Id: 2, Address: "mock://tikv-2:2"},
		{Id: 3, Address: "mock://tikv-3:3"},
		{Id: 7, Address: "mock://tikv-7:7"},
	}

	basicCluster := core.NewBasicCluster()
	stores := make([]*core.StoreInfo, 0, len(metaStores))
	for _, m := range metaStores {
		s := core.NewStoreInfo(m)
		stores = append(stores, s)
		basicCluster.PutStore(s)
	}
	r2 := &metapb.Region{Id: 0, Peers: peers[0:1], StartKey: []byte("aa"), EndKey: []byte("bb")}
	r3 := &metapb.Region{Id: 1, Peers: peers, StartKey: []byte("ee"), EndKey: []byte("ff")}
	r4 := &metapb.Region{Id: 2, Peers: peers[0:3], StartKey: []byte("gg"), EndKey: []byte("hh")}
	r5 := &metapb.Region{Id: 0, Peers: peers[2:], StartKey: []byte("aa"), EndKey: []byte("bb")}
	region2 := core.NewRegionInfo(r2, peers[0])
	region3 := core.NewRegionInfo(r3, peers[0])
	region4 := core.NewRegionInfo(r4, peers[0])
	region5 := core.NewRegionInfo(r5, peers[4])
	regionStats := NewRegionStatistics(basicCluster, opt, manager)
	// r2 didn't match the rules
	regionStats.Observe(region2, stores)
	re.Len(regionStats.stats[MissPeer], 1)
	regionStats.Observe(region3, stores)
	// r3 didn't match the rules
	re.Len(regionStats.stats[ExtraPeer], 1)
	regionStats.Observe(region4, stores)
	// r4 match the rules
	re.Len(regionStats.stats[MissPeer], 1)
	re.Len(regionStats.stats[ExtraPeer], 1)
	regionStats.Observe(region5, stores)
	// r5 match the rule
	re.Len(regionStats.stats[WitnessLeader], 1)
}

func TestRegionLabelIsolationLevel(t *testing.T) {
	re := require.New(t)
	locationLabels := []string{"zone", "rack", "host"}
	labelLevelStats := NewLabelStatistics()
	labelsSet := [][]map[string]string{
		{
			// isolated by rack
			{"zone": "z1", "rack": "r1", "host": "h1"},
			{"zone": "z2", "rack": "r1", "host": "h2"},
			{"zone": "z2", "rack": "r2", "host": "h3"},
		},
		{
			// isolated by host when location labels is ["zone", "rack", "host"]
			// cannot be isolated when location labels is ["zone", "rack"]
			{"zone": "z1", "rack": "r1", "host": "h1"},
			{"zone": "z2", "rack": "r2", "host": "h2"},
			{"zone": "z2", "rack": "r2", "host": "h3"},
		},
		{
			// isolated by zone
			{"zone": "z1", "rack": "r1", "host": "h1"},
			{"zone": "z2", "rack": "r2", "host": "h2"},
			{"zone": "z3", "rack": "r2", "host": "h3"},
		},
		{
			// isolated by rack
			{"zone": "z1", "rack": "r1", "host": "h1"},
			{"zone": "z1", "rack": "r2", "host": "h2"},
			{"zone": "z1", "rack": "r3", "host": "h3"},
		},
		{
			// cannot be isolated
			{"zone": "z1", "rack": "r1", "host": "h1"},
			{"zone": "z1", "rack": "r2", "host": "h2"},
			{"zone": "z1", "rack": "r2", "host": "h2"},
		},
		{
			// isolated by rack
			{"rack": "r1", "host": "h1"},
			{"rack": "r2", "host": "h2"},
			{"rack": "r3", "host": "h3"},
		},
		{
			// isolated by host
			{"zone": "z1", "rack": "r1", "host": "h1"},
			{"zone": "z1", "rack": "r2", "host": "h2"},
			{"zone": "z1", "host": "h3"},
		},
	}
	isolationResSet := []string{"rack", "host", "zone", "rack", "none", "rack", "host"}
	levelResSet := []int{1, 2, 0, 1, -1, 1, 2}
	satisfiedResSet := []map[string]bool{
		{"zone": false, "rack": true, "host": true, "bar": false, "none": true, "": true},
		{"zone": false, "rack": false, "host": true, "bar": false, "none": true, "": true},
		{"zone": true, "rack": true, "host": true, "bar": false, "none": true, "": true},
		{"zone": false, "rack": true, "host": true, "bar": false, "none": true, "": true},
		{"zone": false, "rack": false, "host": false, "bar": false, "none": true, "": true},
		{"zone": false, "rack": true, "host": true, "bar": false, "none": true, "": true},
		{"zone": false, "rack": false, "host": true, "bar": false, "none": true, "": true},
	}
	counter := map[string]int{"none": 1, "host": 2, "rack": 3, "zone": 1}
	regionID := 1
	f := func(locationLabels []string, storeLabels []map[string]string, isolationRes string, levelRes int, satisfiedRes map[string]bool) {
		metaStores := []*metapb.Store{
			{Id: 1, Address: "mock://tikv-1:1"},
			{Id: 2, Address: "mock://tikv-2:2"},
			{Id: 3, Address: "mock://tikv-3:3"},
		}
		stores := make([]*core.StoreInfo, 0, len(storeLabels))
		for i, m := range metaStores {
			var newLabels []*metapb.StoreLabel
			for k, v := range storeLabels[i] {
				newLabels = append(newLabels, &metapb.StoreLabel{Key: k, Value: v})
			}
			s := core.NewStoreInfo(m, core.SetStoreLabels(newLabels))

			stores = append(stores, s)
		}
		region := core.NewRegionInfo(&metapb.Region{Id: uint64(regionID)}, nil)
		label, level := GetRegionLabelIsolation(stores, locationLabels)
		labelLevelStats.Observe(region, stores, locationLabels)
		re.Equal(isolationRes, label)
		re.Equal(levelRes, level)
		for isolationLevel, res := range satisfiedRes {
			re.Equal(res, IsRegionLabelIsolationSatisfied(stores, locationLabels, isolationLevel))
		}
		regionID++
	}

	for i, labels := range labelsSet {
		f(locationLabels, labels, isolationResSet[i], levelResSet[i], satisfiedResSet[i])
	}
	for i, res := range counter {
		re.Equal(res, labelLevelStats.labelCounter[i])
	}

	label, level := GetRegionLabelIsolation(nil, locationLabels)
	re.Equal(nonIsolation, label)
	re.Equal(-1, level)
	label, level = GetRegionLabelIsolation(nil, nil)
	re.Equal(nonIsolation, label)
	re.Equal(-1, level)
	store := core.NewStoreInfo(&metapb.Store{Id: 1, Address: "mock://tikv-1:1"}, core.SetStoreLabels([]*metapb.StoreLabel{{Key: "foo", Value: "bar"}}))
	label, level = GetRegionLabelIsolation([]*core.StoreInfo{store}, locationLabels)
	re.Equal("zone", label)
	re.Equal(0, level)

	regionID = 1
	locationLabels = []string{"zone", "rack"}
	isolationResSet = []string{"rack", "none", "zone", "rack", "none", "rack", "none"}
	levelResSet = []int{1, -1, 0, 1, -1, 1, -1}
	satisfiedResSet = []map[string]bool{
		{"zone": false, "rack": true, "bar": false, "none": true, "": true},
		{"zone": false, "rack": false, "bar": false, "none": true, "": true},
		{"zone": true, "rack": true, "bar": false, "none": true, "": true},
		{"zone": false, "rack": true, "bar": false, "none": true, "": true},
		{"zone": false, "rack": false, "bar": false, "none": true, "": true},
		{"zone": false, "rack": true, "bar": false, "none": true, "": true},
		{"zone": false, "rack": false, "bar": false, "none": true, "": true},
	}
	counter = map[string]int{"none": 3, "host": 0, "rack": 3, "zone": 1}

	for i, labels := range labelsSet {
		f(locationLabels, labels, isolationResSet[i], levelResSet[i], satisfiedResSet[i])
	}
	for i, res := range counter {
		re.Equal(res, labelLevelStats.labelCounter[i])
	}
}

func TestRegionLabelIsolationCaseInsensitive(t *testing.T) {
	labels := []string{"zone", "rack", "host"}
	for _, tt := range []struct {
		name  string
		paths [][]string
		label string
		level int
	}{
		{"distinct-dotted-i", [][]string{{"z1", "r1", "İ"}, {"z1", "r1", "i"}, {"z1", "r1", "b"}}, "host", 2},
		{"distinct-dotless-i", [][]string{{"z1", "r1", "ı"}, {"z1", "r1", "i"}, {"z1", "r1", "b"}}, "host", 2},
		{"unicode-fold", [][]string{{"z1", "r1", "ς"}, {"z1", "r1", "σ"}, {"z1", "r1", "b"}}, nonIsolation, -1},
		{"unicode-long-s", [][]string{{"z1", "r1", "ſ"}, {"z1", "r1", "s"}, {"z1", "r1", "b"}}, nonIsolation, -1},
		{"mixed-ascii-kelvin", [][]string{{"z1", "r1", "K8S"}, {"z1", "r1", "K8s"}, {"z1", "r1", "b"}}, nonIsolation, -1},
		{"mixed-ascii-long-s", [][]string{{"z1", "r1", "h-s"}, {"z1", "r1", "H-ſ"}, {"z1", "r1", "b"}}, nonIsolation, -1},
		{"distinct-unicode-values", [][]string{{"z1", "r1", "ß"}, {"z1", "r1", "ss"}, {"z1", "r1", "b"}}, "host", 2},
		{"host", [][]string{{"z1", "r1", "A"}, {"z1", "r1", "a"}, {"z1", "r1", "B"}}, nonIsolation, -1},
		{"rack", [][]string{{"z1", "R1", "h1"}, {"z1", "r1", "h2"}, {"z1", "r2", "h3"}}, "host", 2},
		{"zone", [][]string{{"Z1", "r1", "h1"}, {"z1", "r2", "h1"}, {"z2", "r1", "h1"}}, "rack", 1},
		{"missing-label", [][]string{{"Z1", "r1", "h1"}, {"z1", "R1", ""}, {"z2", "r1", "h3"}}, nonIsolation, -1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			stores := make([]*core.StoreInfo, 0, len(tt.paths))
			for i, path := range tt.paths {
				storeLabels := make([]*metapb.StoreLabel, 0, len(labels))
				for j, label := range labels {
					storeLabels = append(storeLabels, &metapb.StoreLabel{Key: label, Value: path[j]})
				}
				stores = append(stores, core.NewStoreInfo(&metapb.Store{Id: uint64(i + 1), Labels: storeLabels}))
			}
			label, level := GetRegionLabelIsolation(stores, labels)
			require.Equal(t, tt.label, label)
			require.Equal(t, tt.level, level)
			for i, isolationLevel := range labels {
				require.Equal(t, tt.level >= 0 && tt.level <= i, IsRegionLabelIsolationSatisfied(stores, labels, isolationLevel))
			}
			stats := NewLabelStatistics()
			stats.Observe(core.NewRegionInfo(&metapb.Region{Id: 1}, nil), stores, labels)
			require.Equal(t, map[string]int{tt.label: 1}, stats.GetLabelCounter())
		})
	}
}

func BenchmarkObserve(b *testing.B) {
	re := require.New(b)
	// Setup
	store := storage.NewStorageWithMemoryBackend()
	manager := placement.NewRuleManager(context.Background(), store, nil, nil)
	err := manager.Initialize(3, []string{"zone", "rack", "host"}, "", false)
	re.NoError(err)
	opt := mockconfig.NewTestOptions()
	opt.SetPlacementRuleEnabled(false)
	peers := []*metapb.Peer{
		{Id: 4, StoreId: 1},
		{Id: 5, StoreId: 2},
		{Id: 6, StoreId: 3},
	}

	metaStores := []*metapb.Store{
		{Id: 1, Address: "mock://tikv-1:1"},
		{Id: 2, Address: "mock://tikv-2:2"},
		{Id: 3, Address: "mock://tikv-3:3"},
	}

	basicCluster := core.NewBasicCluster()
	stores := make([]*core.StoreInfo, 0, len(metaStores))
	for _, m := range metaStores {
		s := core.NewStoreInfo(m)
		stores = append(stores, s)
		basicCluster.PutStore(s)
	}

	regionNum := uint64(1000000)
	regions := make([]*core.RegionInfo, 0, regionNum)
	leader := peers[0]
	for i := uint64(1); i <= regionNum; i++ {
		r := &metapb.Region{Id: i, Peers: peers, StartKey: []byte{byte(i)}, EndKey: []byte{byte(i + 1)}}
		regions = append(regions, core.NewRegionInfo(r, leader))
	}
	regionStats := NewRegionStatistics(basicCluster, opt, manager)

	b.ResetTimer()
	// Run the Observe function b.N times
	for i := range b.N {
		regionStats.Observe(regions[i%int(regionNum)], stores)
	}
}
