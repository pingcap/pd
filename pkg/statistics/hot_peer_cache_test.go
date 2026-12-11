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
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/docker/go-units"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mock/mockid"
	"github.com/tikv/pd/pkg/movingaverage"
	"github.com/tikv/pd/pkg/statistics/utils"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

type operator int

const (
	transferLeader operator = iota
	movePeer
	addReplica
	removeReplica
)

type testCacheCase struct {
	kind       utils.RWType
	operator   operator
	expect     int
	actionType utils.ActionType
}

func TestCache(t *testing.T) {
	re := require.New(t)
	tests := []*testCacheCase{
		{utils.Read, transferLeader, 3, utils.Update},
		{utils.Read, movePeer, 4, utils.Remove},
		{utils.Read, addReplica, 4, utils.Update},
		{utils.Write, transferLeader, 3, utils.Remove},
		{utils.Write, movePeer, 4, utils.Remove},
		{utils.Write, addReplica, 4, utils.Remove},
	}
	for _, test := range tests {
		defaultSize := map[utils.RWType]int{
			utils.Read:  3, // all peers
			utils.Write: 3, // all peers
		}
		cluster := core.NewBasicCluster()
		ctx, cancel := context.WithCancel(context.Background())
		cache := NewHotPeerCache(ctx, cluster, test.kind)
		region, err := buildRegion(cluster, test.kind, 3, 60)
		re.NoError(err)
		checkAndUpdate(re, cache, region, defaultSize[test.kind])
		checkHit(re, cache, region, test.kind, utils.Add) // all peers are new

		srcStore, region := schedule(re, test.operator, region, 10)
		res := checkAndUpdate(re, cache, region, test.expect)
		checkHit(re, cache, region, test.kind, utils.Update) // hit cache
		if test.expect != defaultSize[test.kind] {
			checkOp(re, res, srcStore, test.actionType)
		}
		cancel()
	}
}

func TestCheckPeerFlowWithMoreExplicitPeersThanRegionPeers(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster := core.NewBasicCluster()
	cache := NewHotPeerCache(ctx, cluster, utils.Write)
	region, err := buildRegion(cluster, utils.Write, 3, 60)
	re.NoError(err)

	peerID, _, err := getIDAllocator().Alloc(1)
	re.NoError(err)
	storeID, _, err := getIDAllocator().Alloc(1)
	re.NoError(err)
	re.Nil(region.GetStorePeer(storeID))
	peers := slices.Clone(region.GetPeers())
	peers = append(peers, &metapb.Peer{Id: peerID, StoreId: storeID})
	stats := cache.CheckPeerFlow(region, peers, region.GetLoads(), 60)
	re.Len(stats, len(peers))
	re.Equal(storeID, stats[len(stats)-1].StoreID)
}

func TestFindOldHotPeerStatForInheritance(t *testing.T) {
	const regionID uint64 = 100
	newCache := func() *HotPeerCache {
		return &HotPeerCache{
			peersOfStore:  make(map[uint64]*utils.TopN),
			peersOfRegion: make(map[uint64][]*HotPeerStat),
		}
	}
	putPeer := func(cache *HotPeerCache, storeID uint64, allowInherited bool) *HotPeerStat {
		stat := &HotPeerStat{
			StoreID:        storeID,
			RegionID:       regionID,
			Loads:          make([]float64, utils.DimLen),
			allowInherited: allowInherited,
		}
		peers := utils.NewTopN(utils.DimLen, TopNN, time.Minute)
		peers.Put(stat)
		cache.peersOfStore[storeID] = peers
		return stat
	}
	newRegion := func(storeIDs ...uint64) *hotRegionInfo {
		peers := make([]*metapb.Peer, len(storeIDs))
		for i, storeID := range storeIDs {
			peers[i] = &metapb.Peer{StoreId: storeID}
		}
		return &hotRegionInfo{meta: &metapb.Region{Id: regionID, Peers: peers}}
	}

	t.Run("inherit-from-old-store", func(t *testing.T) {
		cache := newCache()
		want := putPeer(cache, 1, true)
		cache.peersOfRegion[regionID] = []*HotPeerStat{cache.getOldHotPeerStat(regionID, 1)}
		got, source := cache.findOldHotPeerStatForInheritance(newRegion(2))
		require.Same(t, want, got)
		require.Equal(t, utils.Inherit, source)
	})

	t.Run("inherit-from-new-store", func(t *testing.T) {
		cache := newCache()
		putPeer(cache, 1, false)
		want := putPeer(cache, 2, true)
		cache.peersOfRegion[regionID] = []*HotPeerStat{cache.getOldHotPeerStat(regionID, 1)}
		got, source := cache.findOldHotPeerStatForInheritance(newRegion(2))
		require.Same(t, want, got)
		require.Equal(t, utils.Inherit, source)
	})

	t.Run("preserve-last-direct-item", func(t *testing.T) {
		cache := newCache()
		want := putPeer(cache, 1, false)
		cache.peersOfRegion[regionID] = []*HotPeerStat{cache.getOldHotPeerStat(regionID, 1)}
		got, source := cache.findOldHotPeerStatForInheritance(newRegion(1))
		require.Same(t, want, got)
		require.Equal(t, utils.Direct, source)
	})

	t.Run("preserve-final-miss", func(t *testing.T) {
		cache := newCache()
		putPeer(cache, 1, false)
		cache.peersOfRegion[regionID] = []*HotPeerStat{cache.getOldHotPeerStat(regionID, 1)}
		got, source := cache.findOldHotPeerStatForInheritance(newRegion(2))
		require.Nil(t, got)
		require.Equal(t, utils.Direct, source)
	})

	t.Run("deduplicate-new-stores", func(t *testing.T) {
		cache := newCache()
		putPeer(cache, 2, false)
		got, source := cache.findOldHotPeerStatForInheritance(newRegion(2, 3, 2))
		require.Nil(t, got)
		require.Equal(t, utils.Direct, source)
	})
}

func orderingPeers(cache *HotPeerCache, region *core.RegionInfo) []*metapb.Peer {
	var peers []*metapb.Peer
	for _, peer := range region.GetPeers() {
		if cache.getOldHotPeerStat(region.GetID(), peer.StoreId) != nil {
			peers = append([]*metapb.Peer{peer}, peers...)
		} else {
			peers = append(peers, peer)
		}
	}
	return peers
}

func checkFlow(cache *HotPeerCache, region *core.RegionInfo, peers []*metapb.Peer) (res []*HotPeerStat) {
	reportInterval := region.GetInterval()
	interval := reportInterval.GetEndTimestamp() - reportInterval.GetStartTimestamp()
	res = append(res, cache.CollectExpiredItems(region)...)
	return append(res, cache.CheckPeerFlow(region, peers, region.GetLoads(), interval)...)
}

func updateFlow(cache *HotPeerCache, res []*HotPeerStat) []*HotPeerStat {
	for _, p := range res {
		cache.UpdateStat(p)
	}
	return res
}

type check func(re *require.Assertions, cache *HotPeerCache, region *core.RegionInfo, expect ...int) (res []*HotPeerStat)

func checkAndUpdate(re *require.Assertions, cache *HotPeerCache, region *core.RegionInfo, expect ...int) (res []*HotPeerStat) {
	res = checkFlow(cache, region, region.GetPeers())
	if len(expect) != 0 {
		re.Len(res, expect[0])
	}
	return updateFlow(cache, res)
}

// Check and update peers in the specified order that old item that he items that have not expired come first, and the items that have expired come second.
// This order is also similar to the previous version. By the way the order in now version is random.
func checkAndUpdateWithOrdering(re *require.Assertions, cache *HotPeerCache, region *core.RegionInfo, expect ...int) (res []*HotPeerStat) {
	res = checkFlow(cache, region, orderingPeers(cache, region))
	if len(expect) != 0 {
		re.Len(res, expect[0])
	}
	return updateFlow(cache, res)
}

func checkAndUpdateSkipOne(re *require.Assertions, cache *HotPeerCache, region *core.RegionInfo, expect ...int) (res []*HotPeerStat) {
	res = checkFlow(cache, region, region.GetPeers()[1:])
	if len(expect) != 0 {
		re.Len(res, expect[0])
	}
	return updateFlow(cache, res)
}

func checkHit(re *require.Assertions, cache *HotPeerCache, region *core.RegionInfo, kind utils.RWType, actionType utils.ActionType) {
	var peers []*metapb.Peer
	if kind == utils.Read {
		peers = []*metapb.Peer{region.GetLeader()}
	} else {
		peers = region.GetPeers()
	}
	for _, peer := range peers {
		item := cache.getOldHotPeerStat(region.GetID(), peer.StoreId)
		re.NotNil(item)
		re.Equal(actionType, item.actionType)
	}
}

func checkOp(re *require.Assertions, ret []*HotPeerStat, storeID uint64, actionType utils.ActionType) {
	for _, item := range ret {
		if item.StoreID == storeID {
			re.Equal(actionType, item.actionType)
			return
		}
	}
}

// checkIntervalSum checks whether the interval sum of the peers are different.
func checkIntervalSum(cache *HotPeerCache, region *core.RegionInfo) bool {
	var intervalSums []int
	for _, peer := range region.GetPeers() {
		oldItem := cache.getOldHotPeerStat(region.GetID(), peer.StoreId)
		if oldItem != nil {
			intervalSums = append(intervalSums, int(oldItem.getIntervalSum()))
		}
	}
	sort.Ints(intervalSums)
	return intervalSums[0] != intervalSums[len(intervalSums)-1]
}

// checkIntervalSumContinuous checks whether the interval sum of the peer is continuous.
func checkIntervalSumContinuous(re *require.Assertions, intervalSums map[uint64]int, rets []*HotPeerStat, interval uint64) {
	for _, ret := range rets {
		if ret.actionType == utils.Remove {
			delete(intervalSums, ret.StoreID)
			continue
		}
		new := int(ret.getIntervalSum() / 1000000000)
		if old, ok := intervalSums[ret.StoreID]; ok {
			re.Equal((old+int(interval))%utils.RegionHeartBeatReportInterval, new)
		}
		intervalSums[ret.StoreID] = new
	}
}

func schedule(re *require.Assertions, operator operator, region *core.RegionInfo, targets ...uint64) (srcStore uint64, _ *core.RegionInfo) {
	switch operator {
	case transferLeader:
		_, newLeader := pickFollower(region)
		return region.GetLeader().StoreId, region.Clone(core.WithLeader(newLeader))
	case movePeer:
		if len(targets) == 0 {
			re.Fail("no target provided")
			return 0, nil
		}
		re.Len(targets, 1)
		index, _ := pickFollower(region)
		srcStore := region.GetPeers()[index].StoreId
		target := targets[0]
		region := region.Clone(core.WithAddPeer(&metapb.Peer{Id: target*10 + 1, StoreId: target}))
		region = region.Clone(core.WithRemoveStorePeer(srcStore))
		return srcStore, region
	case addReplica:
		if len(targets) == 0 {
			re.Fail("no target provided")
			return 0, nil
		}
		re.Len(targets, 1)
		target := targets[0]
		region := region.Clone(core.WithAddPeer(&metapb.Peer{Id: target*10 + 1, StoreId: target}))
		return 0, region
	case removeReplica:
		if len(targets) == 0 {
			index, _ := pickFollower(region)
			srcStore = region.GetPeers()[index].StoreId
		} else {
			srcStore = targets[0]
		}
		region = region.Clone(core.WithRemoveStorePeer(srcStore))
		return srcStore, region

	default:
		return 0, nil
	}
}

func pickFollower(region *core.RegionInfo) (index int, peer *metapb.Peer) {
	var dst int
	meta := region.GetMeta()

	for index, peer := range meta.Peers {
		if peer.StoreId == region.GetLeader().StoreId {
			continue
		}
		dst = index
		if rand.IntN(2) == 0 {
			break
		}
	}
	return dst, meta.Peers[dst]
}

var (
	idAllocator *mockid.IDAllocator
	once        sync.Once
)

func getIDAllocator() *mockid.IDAllocator {
	once.Do(func() {
		idAllocator = mockid.NewIDAllocator()
	})
	return idAllocator
}

func buildRegion(cluster *core.BasicCluster, kind utils.RWType, peerCount int, interval uint64) (region *core.RegionInfo, err error) {
	peers := make([]*metapb.Peer, 0, peerCount)
	for range peerCount {
		id, _, err := getIDAllocator().Alloc(1)
		if err != nil {
			return nil, err
		}
		storeID, _, err := getIDAllocator().Alloc(1)
		if err != nil {
			return nil, err
		}
		peers = append(peers, &metapb.Peer{
			Id:      id,
			StoreId: storeID,
		})
	}
	id, _, err := getIDAllocator().Alloc(1)
	if err != nil {
		return nil, err
	}
	meta := &metapb.Region{
		Id:          id,
		Peers:       peers,
		StartKey:    []byte(""),
		EndKey:      []byte(""),
		RegionEpoch: &metapb.RegionEpoch{ConfVer: 6, Version: 6},
	}

	leader := meta.Peers[rand.IntN(3)]

	switch kind {
	case utils.Read:
		region = core.NewRegionInfo(
			meta,
			leader,
			core.SetReportInterval(0, interval),
			core.SetReadBytes(10*units.MiB*interval),
			core.SetReadKeys(10*units.MiB*interval),
			core.SetReadQuery(1024*interval),
		)
	case utils.Write:
		region = core.NewRegionInfo(
			meta,
			leader,
			core.SetReportInterval(0, interval),
			core.SetWrittenBytes(10*units.MiB*interval),
			core.SetWrittenKeys(10*units.MiB*interval),
			core.SetWrittenQuery(1024*interval),
		)
	}
	for _, peer := range region.GetPeers() {
		cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: peer.GetStoreId()}, core.SetLastHeartbeatTS(time.Now())))
	}
	return region, nil
}

func TestUpdateHotPeerStat(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster := core.NewBasicCluster()
	cache := NewHotPeerCache(ctx, cluster, utils.Read)
	storeID, regionID := uint64(1), uint64(2)
	peer := &metapb.Peer{StoreId: storeID}
	region := core.NewRegionInfo(&metapb.Region{Id: regionID, Peers: []*metapb.Peer{peer}}, peer)
	cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: storeID}, core.SetLastHeartbeatTS(time.Now())))
	// we statistic read peer info from store heartbeat rather than region heartbeat
	m := utils.RegionHeartBeatReportInterval / utils.StoreHeartBeatReportInterval
	ThresholdsUpdateInterval = 0
	defer func() {
		ThresholdsUpdateInterval = 8 * time.Second
	}()
	makeReadDeltaLoads := func(bytes, keys, query float64) []float64 {
		loads := make([]float64, utils.RegionStatCount)
		loads[utils.RegionReadBytes] = bytes
		loads[utils.RegionReadKeys] = keys
		loads[utils.RegionReadQueryNum] = query
		return loads
	}

	// skip interval=0
	interval := uint64(0)
	deltaLoads := makeReadDeltaLoads(0.0, 0.0, 0.0)
	utils.MinHotThresholds[utils.RegionReadBytes] = 0.0
	utils.MinHotThresholds[utils.RegionReadKeys] = 0.0
	utils.MinHotThresholds[utils.RegionReadQueryNum] = 0.0

	newItem := cache.CheckPeerFlow(region, []*metapb.Peer{peer}, deltaLoads, interval)
	re.Nil(newItem)

	// new peer, interval is larger than report interval, but no hot
	interval = 10
	deltaLoads = makeReadDeltaLoads(0.0, 0.0, 0.0)
	utils.MinHotThresholds[utils.RegionReadBytes] = 1.0
	utils.MinHotThresholds[utils.RegionReadKeys] = 1.0
	utils.MinHotThresholds[utils.RegionReadQueryNum] = 1.0
	newItem = cache.CheckPeerFlow(region, []*metapb.Peer{peer}, deltaLoads, interval)
	re.Empty(newItem)

	// new peer, interval is less than report interval
	interval = 4
	deltaLoads = makeReadDeltaLoads(60.0, 60.0, 60.0)
	utils.MinHotThresholds[utils.RegionReadBytes] = 0.0
	utils.MinHotThresholds[utils.RegionReadKeys] = 0.0
	utils.MinHotThresholds[utils.RegionReadQueryNum] = 0.0
	newItem = cache.CheckPeerFlow(region, []*metapb.Peer{peer}, deltaLoads, interval)
	re.NotNil(newItem)
	re.Equal(0, newItem[0].HotDegree)
	re.Equal(0, newItem[0].AntiCount)
	// sum of interval is less than report interval
	deltaLoads = makeReadDeltaLoads(60.0, 60.0, 60.0)
	cache.UpdateStat(newItem[0])
	newItem = cache.CheckPeerFlow(region, []*metapb.Peer{peer}, deltaLoads, interval)
	re.Equal(0, newItem[0].HotDegree)
	re.Equal(0, newItem[0].AntiCount)
	// sum of interval is larger than report interval, and hot
	newItem[0].AntiCount = utils.Read.DefaultAntiCount()
	cache.UpdateStat(newItem[0])
	newItem = cache.CheckPeerFlow(region, []*metapb.Peer{peer}, deltaLoads, interval)
	re.Equal(1, newItem[0].HotDegree)
	re.Equal(2*m, newItem[0].AntiCount)
	// sum of interval is less than report interval
	cache.UpdateStat(newItem[0])
	newItem = cache.CheckPeerFlow(region, []*metapb.Peer{peer}, deltaLoads, interval)
	re.Equal(1, newItem[0].HotDegree)
	re.Equal(2*m, newItem[0].AntiCount)
	// sum of interval is larger than report interval, and hot
	interval = 10
	cache.UpdateStat(newItem[0])
	newItem = cache.CheckPeerFlow(region, []*metapb.Peer{peer}, deltaLoads, interval)
	re.Equal(2, newItem[0].HotDegree)
	re.Equal(2*m, newItem[0].AntiCount)
	// sum of interval is larger than report interval, and cold
	utils.MinHotThresholds[utils.RegionReadBytes] = 10.0
	utils.MinHotThresholds[utils.RegionReadKeys] = 10.0
	utils.MinHotThresholds[utils.RegionReadQueryNum] = 10.0
	cache.UpdateStat(newItem[0])
	newItem = cache.CheckPeerFlow(region, []*metapb.Peer{peer}, deltaLoads, interval)
	re.Equal(1, newItem[0].HotDegree)
	re.Equal(2*m-1, newItem[0].AntiCount)
	// sum of interval is larger than report interval, and cold
	for range 2*m - 1 {
		cache.UpdateStat(newItem[0])
		newItem = cache.CheckPeerFlow(region, []*metapb.Peer{peer}, deltaLoads, interval)
	}
	re.Negative(newItem[0].HotDegree)
	re.Equal(0, newItem[0].AntiCount)
	re.Equal(utils.Remove, newItem[0].actionType)
}

func TestThresholdWithUpdateHotPeerStat(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	byteRate := utils.MinHotThresholds[utils.RegionReadBytes] * 2
	expectThreshold := byteRate * HotThresholdRatio
	testMetrics(ctx, re, 120., byteRate, expectThreshold)
	testMetrics(ctx, re, 60., byteRate, expectThreshold)
	testMetrics(ctx, re, 30., byteRate, expectThreshold)
	testMetrics(ctx, re, 17., byteRate, expectThreshold)
	testMetrics(ctx, re, 1., byteRate, expectThreshold)
}

func TestHotPeerStatIsHotUsesCPULastAverage(t *testing.T) {
	re := require.New(t)
	interval := time.Duration(utils.StoreHeartBeatReportInterval) * time.Second
	threshold := 10.0
	highDelta := threshold * interval.Seconds()

	// CPU dim uses isLastAverageHot, same as other dims.
	cpuStat := newDimStat(interval)
	cpuStat.add(highDelta, interval)
	re.True(cpuStat.isLastAverageHot(threshold))

	lowStat := newDimStat(interval)
	lowStat.add(0, interval)

	stat := &HotPeerStat{
		rollingLoads: []*dimStat{
			lowStat,
			lowStat.clone(),
			lowStat.clone(),
			cpuStat,
		},
	}
	thresholds := []float64{threshold, threshold, threshold, threshold}
	re.True(stat.isHot(thresholds))

	// When CPU last average is below threshold, it should not be hot.
	coldCPU := newDimStat(interval)
	coldCPU.add(0, interval)
	stat2 := &HotPeerStat{
		rollingLoads: []*dimStat{
			lowStat.clone(),
			lowStat.clone(),
			lowStat.clone(),
			coldCPU,
		},
	}
	re.False(stat2.isHot(thresholds))
}

func testMetrics(ctx context.Context, re *require.Assertions, interval, byteRate, expectThreshold float64) {
	cluster := core.NewBasicCluster()
	cache := NewHotPeerCache(ctx, cluster, utils.Read)
	storeID := uint64(1)
	cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: storeID}, core.SetLastHeartbeatTS(time.Now())))
	re.GreaterOrEqual(byteRate, utils.MinHotThresholds[utils.RegionReadBytes])
	ThresholdsUpdateInterval = 0
	defer func() {
		ThresholdsUpdateInterval = 8 * time.Second
	}()
	for i := uint64(1); i < TopNN+10; i++ {
		var oldItem *HotPeerStat
		var item *HotPeerStat
		for {
			thresholds := cache.calcHotThresholds(storeID)
			newItem := &HotPeerStat{
				StoreID:    storeID,
				RegionID:   i,
				actionType: utils.Update,
				Loads:      make([]float64, utils.DimLen),
			}
			newItem.Loads[utils.ByteDim] = byteRate
			newItem.Loads[utils.KeyDim] = 0
			oldItem = cache.getOldHotPeerStat(i, storeID)
			if oldItem != nil && oldItem.rollingLoads[utils.ByteDim].isHot(thresholds[utils.ByteDim]) == true {
				break
			}
			loads := make([]float64, utils.RegionStatCount)
			loads[utils.RegionReadBytes] = byteRate * interval
			if oldItem == nil {
				item = cache.updateNewHotPeerStat(newItem, loads, time.Duration(interval)*time.Second)
			} else {
				item = cache.updateHotPeerStat(nil, newItem, oldItem, loads, time.Duration(interval)*time.Second, utils.Direct, nil)
			}
			cache.UpdateStat(item)
		}
		thresholds := cache.calcHotThresholds(storeID)
		if i < TopNN {
			re.Equal(utils.MinHotThresholds[utils.RegionReadBytes], thresholds[utils.ByteDim])
		} else {
			re.Equal(expectThreshold, thresholds[utils.ByteDim])
		}
	}
}

func TestCheckColdPeerLoadDimensions(t *testing.T) {
	for _, kind := range []utils.RWType{utils.Read, utils.Write} {
		t.Run(kind.String(), func(t *testing.T) {
			re := require.New(t)
			cluster := core.NewBasicCluster()
			cache := NewHotPeerCache(t.Context(), cluster, kind)
			interval := uint64(kind.ReportInterval())
			region, err := buildRegion(cluster, kind, 3, interval)
			re.NoError(err)
			cluster.PutRegion(region)
			checkAndUpdate(re, cache, region, 3)
			storeID := region.GetLeader().GetStoreId()
			old := cache.getHotPeerStat(region.GetID(), storeID)
			thresholds := cache.calcHotThresholds(storeID)

			// A partial report retains each synthetic threshold sample until the window fills.
			stats := cache.CheckColdPeer(storeID, nil, interval/2)
			re.Len(stats, 1)
			cold := stats[0]
			re.True(cold.inCold)
			re.Equal(old.HotDegree, cold.HotDegree)
			re.Equal(old.AntiCount, cold.AntiCount)
			re.Equal(make([]float64, utils.DimLen), cold.Loads)
			for dim, threshold := range thresholds {
				re.Equal(threshold*float64(interval/2), cold.rollingLoads[dim].lastDelta)
				re.Equal(threshold, cold.rollingLoads[dim].rolling.GetInstantaneous())
			}
		})
	}
}

func TestCheckColdPeerCPULifecycle(t *testing.T) {
	for _, useRegionIDs := range []bool{false, true} {
		t.Run(fmt.Sprintf("region-ids=%t", useRegionIDs), func(t *testing.T) {
			re := require.New(t)
			cluster := core.NewBasicCluster()
			cache := NewHotPeerCache(t.Context(), cluster, utils.Read)
			interval := uint64(utils.Read.ReportInterval())
			region, err := buildRegion(cluster, utils.Read, 3, interval)
			re.NoError(err)
			cluster.PutRegion(region)
			storeID := region.GetLeader().GetStoreId()
			regionID := region.GetID()
			cpuThreshold := cache.calcHotThresholds(storeID)[utils.CPUDim]
			reportCPU := func(rate float64) *HotPeerStat {
				loads := make([]float64, utils.RegionStatCount)
				loads[utils.RegionReadCPU] = rate * float64(interval)
				stats := cache.CheckPeerFlow(region, []*metapb.Peer{region.GetLeader()}, loads, interval)
				re.Len(stats, 1)
				cache.UpdateStat(stats[0])
				return stats[0]
			}
			omitPeer := func() *HotPeerStat {
				var stats []*HotPeerStat
				if useRegionIDs {
					stats = cache.checkColdPeerByRegionIDs(storeID, nil, interval)
				} else {
					stats = cache.CheckColdPeer(storeID, nil, interval)
				}
				re.Len(stats, 1)
				cache.UpdateStat(stats[0])
				return stats[0]
			}

			for range rollingWindowsSize {
				reportCPU(10 * cpuThreshold)
			}
			re.Len(cache.GetHotPeerStats(0)[storeID], 1)
			re.Empty(cache.CheckColdPeer(storeID, map[uint64]*core.RegionInfo{regionID: region}, interval))

			cold := omitPeer()
			re.True(cold.inCold)
			re.Equal(utils.Read.DefaultAntiCount()-1, cold.AntiCount)
			re.Equal(cpuThreshold, cold.rollingLoads[utils.CPUDim].rolling.GetInstantaneous())
			re.Empty(cache.GetHotPeerStats(0)[storeID])

			// A CPU-only report can restore the peer before it leaves the cache.
			recovered := reportCPU(2 * cpuThreshold)
			re.False(recovered.inCold)
			re.Equal(utils.Update, recovered.actionType)
			re.Equal(utils.Read.DefaultAntiCount(), recovered.AntiCount)
			re.Len(cache.GetHotPeerStats(0)[storeID], 1)
			re.NotContains(cache.coldPeersOfStore[storeID], regionID)

			// Continued omissions cool the rolling CPU load and eventually evict the peer.
			for remaining := utils.Read.DefaultAntiCount() - 1; remaining >= 0; remaining-- {
				cold = omitPeer()
				re.True(cold.inCold)
				re.Equal(remaining, cold.AntiCount)
				if remaining == 0 {
					re.Equal(utils.Remove, cold.actionType)
				} else {
					re.Equal(utils.Update, cold.actionType)
				}
				if remaining <= utils.Read.DefaultAntiCount()-rollingWindowsSize {
					re.Equal(cpuThreshold, cold.GetLoad(utils.CPUDim))
				}
			}
			re.Nil(cache.getHotPeerStat(regionID, storeID))
			re.Nil(cache.getRegionPeer(regionID, storeID))
			re.NotContains(cache.regionsOfStore[storeID], regionID)
			re.NotContains(cache.coldPeersOfStore[storeID], regionID)
			re.Zero(cache.coldPeerSweepQueue.Len())

			// Reappearance after eviction starts with fresh CPU statistics and hotness.
			reappeared := reportCPU(2 * cpuThreshold)
			re.Equal(utils.Add, reappeared.actionType)
			re.Equal(1, reappeared.HotDegree)
			re.Equal(utils.Read.DefaultAntiCount(), reappeared.AntiCount)
			re.Equal(2*cpuThreshold, reappeared.GetLoad(utils.CPUDim))
			re.NotSame(cold.rollingLoads[utils.CPUDim], reappeared.rollingLoads[utils.CPUDim])
			re.Len(cache.GetHotPeerStats(0)[storeID], 1)
		})
	}
}

func TestRemoveFromCache(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	peerCount := 3
	interval := uint64(5)
	checkers := []check{checkAndUpdate, checkAndUpdateWithOrdering}
	for _, checker := range checkers {
		cluster := core.NewBasicCluster()
		cache := NewHotPeerCache(ctx, cluster, utils.Write)
		region, err := buildRegion(cluster, utils.Write, peerCount, interval)
		re.NoError(err)
		// prepare
		intervalSums := make(map[uint64]int)
		for i := 1; i <= 200; i++ {
			rets := checker(re, cache, region)
			checkIntervalSumContinuous(re, intervalSums, rets, interval)
		}
		// make the interval sum of peers are different
		checkAndUpdateSkipOne(re, cache, region)
		checkIntervalSum(cache, region)
		// check whether cold cache is cleared
		var isClear bool
		intervalSums = make(map[uint64]int)
		region = region.Clone(core.SetWrittenBytes(0), core.SetWrittenKeys(0), core.SetWrittenQuery(0))
		for i := 1; i <= 200; i++ {
			rets := checker(re, cache, region)
			checkIntervalSumContinuous(re, intervalSums, rets, interval)
			if len(cache.peersOfRegion[region.GetID()]) == 0 {
				isClear = true
				break
			}
		}
		re.True(isClear)
		re.NotContains(cache.peersOfRegion, region.GetID())
	}
}

func TestRemoveLastHotPeerClearsRegionIndex(t *testing.T) {
	for _, kind := range []utils.RWType{utils.Read, utils.Write} {
		t.Run(kind.String(), func(t *testing.T) {
			re := require.New(t)
			cluster := core.NewBasicCluster()
			for storeID := uint64(1); storeID <= 2; storeID++ {
				cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: storeID}))
			}
			cache := NewHotPeerCache(t.Context(), cluster, kind)
			regionID := uint64(1)
			for storeID := uint64(1); storeID <= 2; storeID++ {
				cache.UpdateStat(&HotPeerStat{
					RegionID: regionID, StoreID: storeID,
					Loads: make([]float64, utils.DimLen), actionType: utils.Add,
				})
			}
			backing := cache.peersOfRegion[regionID]
			cache.UpdateStat(&HotPeerStat{RegionID: regionID, StoreID: 1, actionType: utils.Remove})
			re.Nil(backing[1], "unused index slots must release cached peer headers")
			re.Len(cache.peersOfRegion[regionID], 1)
			re.Same(cache.getHotPeerStat(regionID, 2), cache.getRegionPeer(regionID, 2))
			re.NotNil(cache.getHotPeerStat(regionID, 2))
			cache.UpdateStat(&HotPeerStat{RegionID: regionID, StoreID: 2, actionType: utils.Remove})
			re.Nil(backing[0])
			re.NotContains(cache.peersOfRegion, regionID)
			cache.lastGCTime = time.Time{}
			cache.gc()
			re.Empty(cache.peersOfRegion)
			for storeID := uint64(1); storeID <= 2; storeID++ {
				re.Empty(cache.regionsOfStore[storeID])
				re.Zero(cache.peersOfStore[storeID].Len())
			}
		})
	}
}

// TestGcClearsColdItemsOfRemovedRegion: when a region is removed from the
// cluster (merged or split away), its cold peers must be reclaimed by gc()
// from all stores, with reverse indexes kept consistent.
func TestGcClearsColdItemsOfRemovedRegion(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster := core.NewBasicCluster()
	cache := NewHotPeerCache(ctx, cluster, utils.Read)
	region, err := buildRegion(cluster, utils.Read, 3, uint64(utils.StoreHeartBeatReportInterval))
	re.NoError(err)
	cluster.PutRegion(region)
	// Make the region hot so its peers enter peersOfStore.
	checkAndUpdate(re, cache, region, 3)

	// Simulate the region being merged away: the old region never heartbeats
	// again, so it is removed from the cluster.
	cluster.RemoveRegion(region)

	// Mark the retained peers as cold through the same helper used by store
	// heartbeats after the region stopped being reported.
	reportedRegions := map[uint64]struct{}{}
	for _, peer := range region.GetPeers() {
		storeID := peer.GetStoreId()
		stats := cache.checkColdPeerByRegionIDs(storeID, reportedRegions, uint64(utils.StoreHeartBeatReportInterval))
		re.Len(stats, 1)
		updateFlow(cache, stats)
		item := cache.getOldHotPeerStat(region.GetID(), storeID)
		re.NotNil(item)
		re.True(item.inCold)
	}

	// gc() is throttled by topNTTL; force it to run.
	cache.lastGCTime = time.Time{}
	cache.gc()

	// The cold items of the removed region must be reclaimed from every store,
	// and the reverse indexes must be consistent.
	re.NotContains(cache.peersOfRegion, region.GetID())
	re.Zero(cache.coldPeerSweepQueue.Len())
	for _, peer := range region.GetPeers() {
		storeID := peer.GetStoreId()
		peers := cache.peersOfStore[storeID]
		re.NotNil(peers)
		re.Nil(peers.Get(region.GetID()), "store %d still holds removed region %d", storeID, region.GetID())
		re.NotContains(cache.regionsOfStore[storeID], region.GetID())
	}
}

// TestGcClearsOrphanedColdItemsOfRemovedStore covers a cold candidate whose
// reverse index was cleared by another store's TTL cleanup before this store
// was removed from the cluster.
func TestGcClearsOrphanedColdItemsOfRemovedStore(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster := core.NewBasicCluster()
	cache := NewHotPeerCache(ctx, cluster, utils.Read)
	const storeID, regionID uint64 = 1001, 2001
	peer := &metapb.Peer{Id: 3001, StoreId: storeID}
	region := core.NewRegionInfo(
		&metapb.Region{
			Id:          regionID,
			Peers:       []*metapb.Peer{peer},
			RegionEpoch: &metapb.RegionEpoch{ConfVer: 6, Version: 6},
		},
		peer,
		core.SetReportInterval(0, uint64(utils.StoreHeartBeatReportInterval)),
		core.SetReadBytes(10*units.MiB*uint64(utils.StoreHeartBeatReportInterval)),
		core.SetReadKeys(10*units.MiB*uint64(utils.StoreHeartBeatReportInterval)),
		core.SetReadQuery(1024*uint64(utils.StoreHeartBeatReportInterval)),
	)
	cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: storeID}, core.SetLastHeartbeatTS(time.Now())))
	cluster.PutRegion(region)
	checkAndUpdate(re, cache, region, 1)
	reported := map[uint64]struct{}{}
	stats := cache.checkColdPeerByRegionIDs(storeID, reported, uint64(utils.StoreHeartBeatReportInterval))
	re.Len(stats, 1)
	updateFlow(cache, stats)
	re.Contains(cache.coldPeersOfStore[storeID], regionID)

	// A peer expiring from another store removes the region from both reverse
	// indexes, but does not remove this store's still-present cold peer.
	delete(cache.regionsOfStore[storeID], regionID)
	delete(cache.peersOfRegion, regionID)
	cluster.DeleteStore(cluster.GetStore(storeID))

	cache.lastGCTime = time.Time{}
	cache.gc()

	re.NotContains(cache.peersOfStore, storeID)
	re.NotContains(cache.coldPeersOfStore, storeID)
	re.Zero(cache.coldPeerSweepQueue.Len())
}

// TestGcKeepsColdItemsOfLiveRegion: a cold item whose region is still present
// in the cluster's region table must never be evicted by gc().
func TestGcKeepsColdItemsOfLiveRegion(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster := core.NewBasicCluster()
	cache := NewHotPeerCache(ctx, cluster, utils.Read)
	region, err := buildRegion(cluster, utils.Read, 3, uint64(utils.StoreHeartBeatReportInterval))
	re.NoError(err)
	// Keep the region registered in the cluster so GetRegion still hits.
	cluster.PutRegion(region)
	checkAndUpdate(re, cache, region, 3)
	reportedRegions := map[uint64]struct{}{}
	for _, peer := range region.GetPeers() {
		storeID := peer.GetStoreId()
		stats := cache.checkColdPeerByRegionIDs(storeID, reportedRegions, uint64(utils.StoreHeartBeatReportInterval))
		re.Len(stats, 1)
		updateFlow(cache, stats)
		item := cache.getOldHotPeerStat(region.GetID(), storeID)
		re.NotNil(item)
		re.True(item.inCold)
	}

	// Two gc() cycles; because the region is live, every store's copy must
	// survive.
	cache.lastGCTime = time.Time{}
	cache.gc()
	cache.lastGCTime = time.Time{}
	cache.gc()
	re.Equal(len(region.GetPeers()), cache.coldPeerSweepQueue.Len())
	for _, peer := range region.GetPeers() {
		storeID := peer.GetStoreId()
		peers := cache.peersOfStore[storeID]
		re.NotNil(peers)
		re.NotNil(peers.Get(region.GetID()), "live region's cold item was wrongly evicted")
		re.NotNil(cache.getRegionPeer(region.GetID(), storeID))
		re.Contains(cache.regionsOfStore[storeID], region.GetID())
	}
}

// TestGcColdSweepWithStoreChurn verifies that unprocessed cold candidates stay
// queued and are reclaimed after stores are removed and added.
func TestGcColdSweepWithStoreChurn(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster := core.NewBasicCluster()
	cache := NewHotPeerCache(ctx, cluster, utils.Read)

	const storeCount = 40 // many stores, including a gap in IDs
	storeIDs := make([]uint64, 0, storeCount)
	regionIDs := make([]uint64, 0, storeCount)
	// makeCold adds a store+region to the cluster, makes its peer hot and
	// cold, then removes the region so the cold peer is a GC candidate.
	makeCold := func(storeID, regionID uint64) {
		peer := &metapb.Peer{Id: 3000 + regionID, StoreId: storeID}
		region := core.NewRegionInfo(
			&metapb.Region{
				Id:          regionID,
				Peers:       []*metapb.Peer{peer},
				RegionEpoch: &metapb.RegionEpoch{ConfVer: 6, Version: 6},
			},
			peer,
			core.SetReportInterval(0, uint64(utils.StoreHeartBeatReportInterval)),
			core.SetReadBytes(10*units.MiB*uint64(utils.StoreHeartBeatReportInterval)),
			core.SetReadKeys(10*units.MiB*uint64(utils.StoreHeartBeatReportInterval)),
			core.SetReadQuery(1024*uint64(utils.StoreHeartBeatReportInterval)),
		)
		cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: storeID}, core.SetLastHeartbeatTS(time.Now())))
		cluster.PutRegion(region)
		checkAndUpdate(re, cache, region, 1)
		cluster.RemoveRegion(region)
		reported := map[uint64]struct{}{}
		stats := cache.checkColdPeerByRegionIDs(storeID, reported, uint64(utils.StoreHeartBeatReportInterval))
		re.Len(stats, 1)
		updateFlow(cache, stats)
	}
	gc := func() {
		cache.lastGCTime = time.Time{}
		cache.gc()
	}
	// Keep automatic UpdateStat GC calls throttled while setting up the cold
	// candidates; the test explicitly controls the partial sweep below.
	cache.lastGCTime = time.Now().Add(time.Hour)

	for i := range storeCount {
		storeID := uint64(1000 + i)
		regionID := uint64(2000 + i)
		makeCold(storeID, regionID)
		storeIDs = append(storeIDs, storeID)
		regionIDs = append(regionIDs, regionID)
	}
	// Process only one candidate so cold peers remain queued across the store
	// changes below. This exercises the same bounded sweep used by gc().
	cache.sweepColdPeers(1)
	re.Equal(storeCount-1, cache.coldPeerSweepQueue.Len())
	re.Contains(cache.coldPeersOfStore[storeIDs[storeCount-1]], regionIDs[storeCount-1])

	// Remove half the stores from the cluster to simulate store churn.
	// gc() will detect them as "removed" (absent from GetStores()) and clean
	// their cache entries.
	for i := range storeCount / 2 {
		if store := cluster.GetStore(storeIDs[i]); store != nil {
			cluster.DeleteStore(store)
		}
	}
	// While stores are missing, a new store with an interleaved ID joins.
	const newStoreID uint64 = 1500
	const newRegionID uint64 = 3000
	makeCold(newStoreID, newRegionID)
	// The survivor's candidate was not consumed by the initial one-item
	// sweep, and both it and the newcomer are still queued before GC.
	re.Contains(cache.coldPeersOfStore[storeIDs[storeCount-1]], regionIDs[storeCount-1])
	re.Contains(cache.coldPeersOfStore[newStoreID], newRegionID)
	gc()
	re.Empty(cache.coldPeersOfStore, "one bounded batch should reclaim these candidates")
	re.Zero(cache.coldPeerSweepQueue.Len())

	// A second pass should be a no-op after the first batch drained the queue.
	gc()
	re.Empty(cache.coldPeersOfStore, "all cold entries should be reclaimed")
	re.Zero(cache.coldPeerSweepQueue.Len(), "all candidates should leave the sweep queue")
	for i := range storeCount {
		storeID := storeIDs[i]
		regionID := regionIDs[i]
		if i < storeCount/2 {
			// Removed store: the region should have been cleaned regardless.
			_, inColdIdx := cache.coldPeersOfStore[storeID]
			re.False(inColdIdx, "removed store %d should have no cold index entry", storeID)
			_, inRegions := cache.regionsOfStore[storeID]
			re.False(inRegions, "removed store %d should have no regionsOfStore entry", storeID)
		} else {
			// Surviving store: the cold peer must be gone from the TopN and
			// from the cold index.
			peers := cache.peersOfStore[storeID]
			re.NotNil(peers, "surviving store %d missing from peersOfStore", storeID)
			re.Nil(peers.Get(regionID),
				"store %d should have reclaimed cold region %d", storeID, regionID)
			_, inColdIdx := cache.coldPeersOfStore[storeID]
			re.False(inColdIdx, "store %d should have no residual cold index entry", storeID)
		}
	}
	// The store added during churn must have its cold peer reclaimed too.
	re.NotNil(cache.peersOfStore[newStoreID])
	re.Nil(cache.peersOfStore[newStoreID].Get(newRegionID),
		"store %d added during churn should have reclaimed cold region %d", newStoreID, newRegionID)
}

// TestGcColdSweepUsesBoundedIndex: a single store holding many non-cold peers
// must not make gc() copy or scan that store's entire TopN heap.
func TestGcColdSweepUsesBoundedIndex(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster := core.NewBasicCluster()
	cache := NewHotPeerCache(ctx, cluster, utils.Read)

	const storeID uint64 = 1
	const hotPeers = 100
	const coldRegionID uint64 = 5000

	newRegion := func(regionID uint64) *core.RegionInfo {
		peer := &metapb.Peer{Id: regionID + 10000, StoreId: storeID}
		return core.NewRegionInfo(
			&metapb.Region{
				Id:          regionID,
				Peers:       []*metapb.Peer{peer},
				RegionEpoch: &metapb.RegionEpoch{ConfVer: 6, Version: 6},
			},
			peer,
			core.SetReportInterval(0, uint64(utils.StoreHeartBeatReportInterval)),
			core.SetReadBytes(10*units.MiB*uint64(utils.StoreHeartBeatReportInterval)),
			core.SetReadKeys(10*units.MiB*uint64(utils.StoreHeartBeatReportInterval)),
			core.SetReadQuery(1024*uint64(utils.StoreHeartBeatReportInterval)),
		)
	}
	cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: storeID}, core.SetLastHeartbeatTS(time.Now())))

	// Fill the TopN with hotPeers non-cold hot regions; keep them live.
	for r := range hotPeers {
		region := newRegion(uint64(4000 + r))
		cluster.PutRegion(region)
		checkAndUpdate(re, cache, region, 1)
	}

	// Add one region that will become the cold peer, then remove it so it is
	// a GC candidate.
	coldRegion := newRegion(coldRegionID)
	cluster.PutRegion(coldRegion)
	checkAndUpdate(re, cache, coldRegion, 1)
	cluster.RemoveRegion(coldRegion)

	// Mark the peer cold via the same path a store heartbeat would. The
	// reported set holds the 100 live "hot" regions, so only coldRegionID
	// (which was removed from the cluster and is not reported) gets marked
	// cold, and the cold index should hold exactly that one region.
	reported := make(map[uint64]struct{}, hotPeers)
	for r := range hotPeers {
		reported[uint64(4000+r)] = struct{}{}
	}
	stats := cache.checkColdPeerByRegionIDs(storeID, reported, uint64(utils.StoreHeartBeatReportInterval))
	re.NotEmpty(stats)
	updateFlow(cache, stats)

	// The cold index for this store should hold only the one cold region,
	// not all hotPeers+1 entries.
	re.Contains(cache.coldPeersOfStore[storeID], coldRegionID)
	re.LessOrEqual(len(cache.coldPeersOfStore[storeID]), 1,
		"cold index should only contain cold peers, not hot ones")

	// gc() must evict the cold region while leaving the hot ones intact.
	cache.lastGCTime = time.Time{}
	cache.gc()
	re.Zero(cache.coldPeerSweepQueue.Len())
	re.Nil(cache.peersOfStore[storeID].Get(coldRegionID),
		"cold region %d should be evicted by gc()", coldRegionID)
	// Hot peers remain.
	hotPeersRemaining := 0
	for _, v := range cache.peersOfStore[storeID].GetAll() {
		if v.(*HotPeerStat).RegionID != coldRegionID {
			hotPeersRemaining++
		}
	}
	re.Equal(hotPeers, hotPeersRemaining, "hot peers should not be evicted by gc()")
}

func TestRemoveFromCacheRandom(t *testing.T) {
	re := require.New(t)
	peerCounts := []int{3, 5}
	intervals := []uint64{120, 60, 10, 5}
	checkers := []check{checkAndUpdate, checkAndUpdateWithOrdering}
	for _, peerCount := range peerCounts {
		for _, interval := range intervals {
			for _, checker := range checkers {
				cluster := core.NewBasicCluster()
				ctx, cancel := context.WithCancel(context.Background())
				cache := NewHotPeerCache(ctx, cluster, utils.Write)
				region, err := buildRegion(cluster, utils.Write, peerCount, interval)
				re.NoError(err)

				target := uint64(10)
				intervalSums := make(map[uint64]int)
				step := func(i int) {
					tmp := uint64(0)
					if i%5 == 0 {
						tmp, region = schedule(re, removeReplica, region)
					}
					rets := checker(re, cache, region)
					checkIntervalSumContinuous(re, intervalSums, rets, interval)
					if i%5 == 0 {
						_, region = schedule(re, addReplica, region, target)
						target = tmp
					}
				}

				// prepare with random move peer to make the interval sum of peers are different
				for i := 1; i < 150; i++ {
					step(i)
					if i > 150 && checkIntervalSum(cache, region) {
						break
					}
				}
				if interval < utils.RegionHeartBeatReportInterval {
					re.True(checkIntervalSum(cache, region))
				}
				re.Len(cache.peersOfRegion[region.GetID()], peerCount)

				// check whether cold cache is cleared
				var isClear bool
				intervalSums = make(map[uint64]int)
				region = region.Clone(core.SetWrittenBytes(0), core.SetWrittenKeys(0), core.SetWrittenQuery(0))
				for i := 1; i < 200; i++ {
					step(i)
					if len(cache.peersOfRegion[region.GetID()]) == 0 {
						isClear = true
						break
					}
				}
				re.True(isClear)
				cancel()
			}
		}
	}
}

func checkCoolDown(re *require.Assertions, cache *HotPeerCache, region *core.RegionInfo, expect bool) {
	item := cache.getOldHotPeerStat(region.GetID(), region.GetLeader().GetStoreId())
	re.Equal(expect, item.IsNeedCoolDownTransferLeader(3, cache.kind))
}

func TestCoolDownTransferLeader(t *testing.T) {
	re := require.New(t)
	cluster := core.NewBasicCluster()
	ctx := t.Context()
	cache := NewHotPeerCache(ctx, cluster, utils.Read)
	region, err := buildRegion(cluster, utils.Read, 3, 60)
	re.NoError(err)

	moveLeader := func() {
		_, region = schedule(re, movePeer, region, 10)
		checkAndUpdate(re, cache, region)
		checkCoolDown(re, cache, region, false)
		_, region = schedule(re, transferLeader, region, 10)
		checkAndUpdate(re, cache, region)
		checkCoolDown(re, cache, region, true)
	}
	transferLeader := func() {
		_, region = schedule(re, transferLeader, region)
		checkAndUpdate(re, cache, region)
		checkCoolDown(re, cache, region, true)
	}
	movePeer := func() {
		_, region = schedule(re, movePeer, region, 10)
		checkAndUpdate(re, cache, region)
		checkCoolDown(re, cache, region, false)
	}
	addReplica := func() {
		_, region = schedule(re, addReplica, region, 10)
		checkAndUpdate(re, cache, region)
		checkCoolDown(re, cache, region, false)
	}
	removeReplica := func() {
		_, region = schedule(re, removeReplica, region, 10)
		checkAndUpdate(re, cache, region)
		checkCoolDown(re, cache, region, false)
	}
	testCases := []func(){moveLeader, transferLeader, movePeer, addReplica, removeReplica}
	for _, testCase := range testCases {
		cluster = core.NewBasicCluster()
		cctx, ccancel := context.WithCancel(ctx)
		cache = NewHotPeerCache(cctx, cluster, utils.Read)
		region, err = buildRegion(cluster, utils.Read, 3, 60)
		re.NoError(err)
		for i := 1; i <= 200; i++ {
			checkAndUpdate(re, cache, region)
		}
		checkCoolDown(re, cache, region, false)
		testCase()
		ccancel()
	}
}

// See issue #4510
func TestCacheInherit(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster := core.NewBasicCluster()
	cache := NewHotPeerCache(ctx, cluster, utils.Read)
	region, err := buildRegion(cluster, utils.Read, 3, 10)
	re.NoError(err)
	// prepare
	for i := 1; i <= 200; i++ {
		checkAndUpdate(re, cache, region)
	}
	// move peer
	newStoreID := uint64(10)
	_, region = schedule(re, addReplica, region, newStoreID)
	checkAndUpdate(re, cache, region)
	newStoreID, region = schedule(re, removeReplica, region)
	rets := checkAndUpdate(re, cache, region)
	for _, ret := range rets {
		if ret.actionType != utils.Remove {
			flow := ret.Loads[utils.ByteDim]
			re.Equal(float64(region.GetBytesRead()/utils.StoreHeartBeatReportInterval), flow)
		}
	}
	// new flow
	newFlow := region.GetBytesRead() * 10
	region = region.Clone(core.SetReadBytes(newFlow))
	for i := 1; i <= 200; i++ {
		checkAndUpdate(re, cache, region)
	}
	// move peer
	_, region = schedule(re, addReplica, region, newStoreID)
	checkAndUpdate(re, cache, region)
	_, region = schedule(re, removeReplica, region)
	rets = checkAndUpdate(re, cache, region)
	for _, ret := range rets {
		if ret.actionType != utils.Remove {
			flow := ret.Loads[utils.ByteDim]
			re.Equal(float64(newFlow/utils.StoreHeartBeatReportInterval), flow)
		}
	}
}

type testMovingAverageCase struct {
	report []float64
	expect []float64
}

func checkMovingAverage(re *require.Assertions, testCase *testMovingAverageCase) {
	interval := time.Second
	tm := movingaverage.NewTimeMedian(utils.DefaultAotSize, utils.DefaultWriteMfSize, interval)
	var results []float64
	for _, data := range testCase.report {
		tm.Add(data, interval)
		results = append(results, tm.Get())
	}
	re.Equal(testCase.expect, results)
}

func TestUnstableData(t *testing.T) {
	re := require.New(t)
	testCases := []*testMovingAverageCase{
		{
			report: []float64{1, 1, 1, 1, 1, 1, 1, 1, 1, 1},
			expect: []float64{1, 1, 1, 1, 1, 1, 1, 1, 1, 1},
		},
		{
			report: []float64{0, 0, 0, 0, 0, 1, 0, 0, 0, 0},
			expect: []float64{0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
		},
		{
			report: []float64{0, 0, 0, 0, 0, 1, 1, 0, 0, 0},
			expect: []float64{0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
		},
		{
			report: []float64{0, 0, 0, 0, 1, 1, 1, 0, 0, 0},
			expect: []float64{0, 0, 0, 0, 0, 0, 1, 1, 1, 0},
		},
		{
			report: []float64{0, 0, 0, 0, 0, 1, 0, 1, 0, 0},
			expect: []float64{0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
		},
		{
			report: []float64{0, 0, 0, 0, 0, 1, 0, 1, 0, 1},
			expect: []float64{0, 0, 0, 0, 0, 0, 0, 0, 0, 1},
		},
	}
	for _, testCase := range testCases {
		checkMovingAverage(re, testCase)
	}
}

// Previously, there was a mixed use of dim and kind, which caused inconsistencies in write-related statistics.
func TestHotPeerCacheTopNThreshold(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	testWithUpdateInterval := func(interval time.Duration) {
		ThresholdsUpdateInterval = interval
		cluster := core.NewBasicCluster()
		cache := NewHotPeerCache(ctx, cluster, utils.Write)
		now := time.Now()
		storeID := uint64(1)
		for id := range uint64(100) {
			meta := &metapb.Region{
				Id:    id,
				Peers: []*metapb.Peer{{Id: id, StoreId: storeID}},
			}
			cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: storeID}, core.SetLastHeartbeatTS(time.Now())))
			region := core.NewRegionInfo(meta, meta.Peers[0], core.SetWrittenBytes(id*6000), core.SetWrittenKeys(id*6000), core.SetWrittenQuery(id*6000))
			for i := range 10 {
				start := uint64(now.Add(time.Minute * time.Duration(i)).Unix())
				end := uint64(now.Add(time.Minute * time.Duration(i+1)).Unix())
				newRegion := region.Clone(core.WithInterval(&pdpb.TimeInterval{
					StartTimestamp: start,
					EndTimestamp:   end,
				}))
				stats := cache.CheckPeerFlow(newRegion, newRegion.GetPeers(), newRegion.GetLoads(), end-start)
				for _, stat := range stats {
					cache.UpdateStat(stat)
				}
			}
			if ThresholdsUpdateInterval == 0 {
				if id < 60 {
					re.Equal(utils.MinHotThresholds[utils.RegionWriteKeys], cache.calcHotThresholds(1)[utils.KeyDim]) // num<topN, threshold still be default
				}
				re.Equal(int(id), cache.thresholdsOfStore[1].topNLen)
			}
		}
		if ThresholdsUpdateInterval != 0 {
			re.Contains(cache.peersOfStore, uint64(1))
			re.True(typeutil.Float64Equal(4000, cache.peersOfStore[1].GetTopNMin(utils.ByteDim).(*HotPeerStat).GetLoad(utils.ByteDim)))
			re.Equal(32.0, cache.calcHotThresholds(1)[utils.KeyDim]) // no update, threshold still be the value at first times.
			ThresholdsUpdateInterval = 0
			re.Equal(3200.0, cache.calcHotThresholds(1)[utils.KeyDim])
		}
		ThresholdsUpdateInterval = 8 * time.Second
	}
	testWithUpdateInterval(8 * time.Second)
	testWithUpdateInterval(0)
}

func TestRemoveExpireItems(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		cluster := core.NewBasicCluster()
		cache := NewHotPeerCache(ctx, cluster, utils.Write)
		cache.topNTTL = 100 * time.Millisecond
		// case1: remove expired items
		region1, err := buildRegion(cluster, utils.Write, 3, 10)
		re.NoError(err)
		checkAndUpdate(re, cache, region1)
		re.NotEmpty(cache.peersOfRegion[region1.GetID()])
		synctest.Sleep(cache.topNTTL)
		region2, err := buildRegion(cluster, utils.Write, 3, 10)
		re.NoError(err)
		checkAndUpdate(re, cache, region2)
		re.Empty(cache.peersOfRegion[region1.GetID()])
		re.NotEmpty(cache.peersOfRegion[region2.GetID()])
		synctest.Sleep(cache.topNTTL)
		// case2: remove items when the store is not exist
		store1ID := region1.GetLeader().GetStoreId()
		store2ID := region2.GetLeader().GetStoreId()
		re.NotNil(cache.peersOfStore[store1ID])
		re.NotNil(cache.peersOfStore[store2ID])
		// the hotcache status gauge should be populated for the removed stores before gc.
		re.NotZero(testutil.ToFloat64(hotCacheStatusGauge.WithLabelValues("add_item", storeTag(store1ID), cache.kind.String())))
		re.NotZero(testutil.ToFloat64(hotCacheStatusGauge.WithLabelValues("add_item", storeTag(store2ID), cache.kind.String())))
		cluster.ResetStores()
		re.Empty(cluster.GetStores())
		region3, err := buildRegion(cluster, utils.Write, 3, 10)
		re.NoError(err)
		checkAndUpdate(re, cache, region3)
		re.Nil(cache.peersOfStore[store1ID])
		re.Nil(cache.peersOfStore[store2ID])
		re.NotEmpty(cache.regionsOfStore[region3.GetLeader().GetStoreId()])
		// gc should also delete the hotcache status gauge series of the removed stores, not
		// just the in-memory map entries. DeletePartialMatch returns how many series it
		// found and removed, so a zero return proves nothing is left -- unlike checking
		// WithLabelValues' value, which would recreate a fresh (zero-valued) series on
		// every call regardless of whether gc() actually deleted the old one.
		re.Zero(hotCacheStatusGauge.DeletePartialMatch(prometheus.Labels{"store": storeTag(store1ID), "type": cache.kind.String()}))
		re.Zero(hotCacheStatusGauge.DeletePartialMatch(prometheus.Labels{"store": storeTag(store2ID), "type": cache.kind.String()}))
	})
}

func TestRemoveExpiredPeerPreservesOtherStores(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster := core.NewBasicCluster()
	cache := NewHotPeerCache(ctx, cluster, utils.Read)
	cache.topNTTL = time.Hour
	interval := uint64(utils.Read.ReportInterval())
	region, err := buildRegion(cluster, utils.Read, 3, interval)
	re.NoError(err)
	regionID := region.GetID()
	expiredStoreID := region.GetPeers()[0].GetStoreId()
	// Different TTLs make only the first peer expire without relying on sleeps.
	cache.peersOfStore[expiredStoreID] = utils.NewTopN(utils.DimLen, TopNN, -time.Second)
	stats := cache.CheckPeerFlow(region, region.GetPeers(), region.GetLoads(), interval)
	re.Len(stats, 3)
	for _, stat := range stats {
		cache.putItem(stat)
		re.Same(stat, cache.getHotPeerStat(regionID, stat.StoreID))
		re.NotNil(cache.getRegionPeer(regionID, stat.StoreID))
		re.Contains(cache.regionsOfStore[stat.StoreID], regionID)
	}

	cache.gc()
	re.Contains(cache.peersOfStore, expiredStoreID)
	re.Nil(cache.getHotPeerStat(regionID, expiredStoreID))
	re.Nil(cache.getRegionPeer(regionID, expiredStoreID))
	re.NotContains(cache.regionsOfStore[expiredStoreID], regionID)
	re.Len(cache.peersOfRegion[regionID], 2)
	for _, stat := range stats[1:] {
		re.Same(stat, cache.getHotPeerStat(regionID, stat.StoreID))
		re.NotNil(cache.getRegionPeer(regionID, stat.StoreID))
		re.Contains(cache.regionsOfStore[stat.StoreID], regionID)
	}

	// A surviving peer omitted from the next store heartbeat must still cool down.
	storeID := stats[1].StoreID
	cold := cache.CheckColdPeer(storeID, map[uint64]*core.RegionInfo{}, interval)
	re.Len(cold, 1)
	re.Equal(regionID, cold[0].RegionID)
	re.Equal(storeID, cold[0].StoreID)
	re.True(cold[0].inCold)
	re.Equal(stats[1].AntiCount-1, cold[0].AntiCount)
	cache.UpdateStat(cold[0])
	re.True(cache.getHotPeerStat(regionID, storeID).inCold)

	// Region peer removal must also find the surviving peer through the reverse index.
	removed := cache.CollectExpiredItems(region.Clone(core.WithRemoveStorePeer(storeID)))
	re.Len(removed, 1)
	re.Equal(storeID, removed[0].StoreID)
	re.Equal(utils.Remove, removed[0].actionType)
	cache.UpdateStat(removed[0])
	re.Nil(cache.getHotPeerStat(regionID, storeID))
	re.Nil(cache.getRegionPeer(regionID, storeID))
	re.NotContains(cache.regionsOfStore[storeID], regionID)
}

func TestDifferentReportInterval(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster := core.NewBasicCluster()
	cache := NewHotPeerCache(ctx, cluster, utils.Write)
	region, err := buildRegion(cluster, utils.Write, 3, 5)
	re.NoError(err)
	for _, interval := range []uint64{120, 60, 30} {
		region = region.Clone(core.SetReportInterval(0, interval))
		checkAndUpdate(re, cache, region, 3)
		stats := cache.GetHotPeerStats(0)
		re.Len(stats, 3)
		for _, s := range stats {
			re.Len(s, 1)
		}
	}
}

func BenchmarkCheckRegionFlow(b *testing.B) {
	re := require.New(b)
	cluster := core.NewBasicCluster()
	cache := NewHotPeerCache(context.Background(), cluster, utils.Read)
	region, err := buildRegion(cluster, utils.Read, 3, 10)
	re.NoError(err)

	for b.Loop() {
		stats := cache.CheckPeerFlow(region, region.GetPeers(), region.GetLoads(), 10)
		for _, stat := range stats {
			cache.UpdateStat(stat)
		}
	}
}

func TestGetHotPeerStatsFiltersAllPeers(t *testing.T) {
	cache := &HotPeerCache{kind: utils.Read, peersOfStore: make(map[uint64]*utils.TopN)}
	peers := utils.NewTopN(utils.DimLen, 2, time.Hour)
	cache.peersOfStore[1] = peers
	cache.peersOfStore[2] = utils.NewTopN(utils.DimLen, 2, time.Hour)
	for i := range 20 {
		peer := &HotPeerStat{
			RegionID: uint64(i + 1), StoreID: 1, HotDegree: 4,
			AntiCount: utils.Read.DefaultAntiCount(), Loads: []float64{float64(i), 1, 1, 1},
		}
		switch i % 4 {
		case 1:
			peer.HotDegree = 3
		case 2:
			peer.inCold = true
		case 3:
			peer.AntiCount--
		}
		peers.Put(peer)
	}
	stats := cache.GetHotPeerStats(4)
	require.Len(t, stats, 2)
	require.Empty(t, stats[2])
	var ids []uint64
	for _, peer := range stats[1] {
		ids = append(ids, peer.RegionID)
		require.Same(t, peers.Get(peer.RegionID), peer)
	}
	require.ElementsMatch(t, []uint64{1, 5, 9, 13, 17}, ids)
}

var benchmarkHotPeerStats map[uint64][]*HotPeerStat

func BenchmarkHotPeerStats(b *testing.B) {
	for _, stores := range []int{1, 16} {
		for _, peers := range []int{100, 10000} {
			for _, eligiblePercent := range []int{10, 100} {
				b.Run(fmt.Sprintf("stores=%d/peers=%d/eligible=%d", stores, peers, eligiblePercent), func(b *testing.B) {
					cache := &HotPeerCache{kind: utils.Read, peersOfStore: make(map[uint64]*utils.TopN)}
					for storeID := uint64(1); storeID <= uint64(stores); storeID++ {
						top := utils.NewTopN(utils.DimLen, TopNN, time.Hour)
						cache.peersOfStore[storeID] = top
						for i := range peers {
							peer := &HotPeerStat{
								RegionID: uint64(i), StoreID: storeID, HotDegree: 4,
								AntiCount: utils.Read.DefaultAntiCount(), inCold: i%100 >= eligiblePercent,
								Loads: []float64{float64(i), 1, 1, 1},
							}
							top.Put(peer)
						}
					}
					b.ReportAllocs()
					for b.Loop() {
						benchmarkHotPeerStats = cache.GetHotPeerStats(4)
					}
				})
			}
		}
	}
}
