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

package preparecheck

import (
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sasha-s/go-deadlock"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestMain(m *testing.M) {
	// Pooled timers cannot cross synctest bubble boundaries.
	deadlock.Opts.TimerPool = deadlock.TimerPoolDisabled
	goleak.VerifyTestMain(m, testutil.LeakOptions...)
}

func TestRunIfPrepared(t *testing.T) {
	re := require.New(t)
	checker := NewChecker(func() (int, error) {
		return 0, nil
	})

	ran := false
	re.False(checker.RunIfPrepared(func() {
		ran = true
	}))
	re.False(ran)

	checker.SetPrepared()
	re.True(checker.RunIfPrepared(func() {
		ran = true
	}))
	re.True(ran)

	ran = false
	checker.ResetPrepared()
	re.False(checker.RunIfPrepared(func() {
		ran = true
	}))
	re.False(ran)
}

func TestResetPreparedAndRunFencesPrepareCheck(t *testing.T) {
	re := require.New(t)
	var resetFinished atomic.Bool
	var checkedBeforeResetFinished atomic.Bool
	checker := NewChecker(func() (int, error) {
		if !resetFinished.Load() {
			checkedBeforeResetFinished.Store(true)
		}
		return 0, nil
	})
	checker.SetPrepared()

	resetStarted := make(chan struct{})
	finishReset := make(chan struct{})
	resetDone := make(chan struct{})
	go func() {
		checker.ResetPreparedAndRun(func() {
			close(resetStarted)
			<-finishReset
			resetFinished.Store(true)
		})
		close(resetDone)
	}()
	<-resetStarted

	checkStarted := make(chan struct{})
	checkDone := make(chan bool, 1)
	go func() {
		close(checkStarted)
		checkDone <- checker.Check(core.NewBasicCluster())
	}()
	<-checkStarted
	time.Sleep(50 * time.Millisecond)
	completedEarly := false
	select {
	case <-checkDone:
		completedEarly = true
	default:
	}

	close(finishReset)
	<-resetDone
	if completedEarly {
		re.Fail("prepare check completed before reset callback")
		return
	}
	re.True(<-checkDone)
	re.False(checkedBeforeResetFinished.Load())
}

func TestResetPreparedClearsStorePreparation(t *testing.T) {
	for _, collected := range []int{9, 10} {
		t.Run(fmt.Sprintf("%d regions collected", collected), func(t *testing.T) {
			re := require.New(t)
			cluster := core.NewBasicCluster()
			cluster.PutStore(core.NewStoreInfo(
				&metapb.Store{Id: 1, NodeState: metapb.NodeState_Serving},
				core.SetStoreStats(&pdpb.StoreStats{RegionCount: 10}),
			))
			regions := make([]*core.RegionInfo, 0, 10)
			for i := range 10 {
				region := core.NewTestRegionInfo(uint64(i+1), 1, []byte{byte(i)}, []byte{byte(i + 1)}, core.SetSource(core.Heartbeat))
				regions = append(regions, region)
				if i < collected {
					cluster.PutRegion(region)
				}
			}
			cluster.UpdateAllStoreStatus()
			checker := NewChecker(func() (int, error) { return 10, nil })
			re.Equal(collected == 10, checker.Check(cluster))
			re.True(checker.AreStoresPrepared())

			checker.ResetPreparedAndRun(cluster.ResetRegionCache)
			re.False(checker.IsPrepared())
			re.False(checker.AreStoresPrepared())
			re.False(checker.Check(cluster))
			re.False(checker.AreStoresPrepared())

			for _, region := range regions {
				cluster.PutRegion(region)
			}
			cluster.UpdateAllStoreStatus()
			re.True(checker.Check(cluster))
			re.True(checker.AreStoresPrepared())
		})
	}
}

func TestPrepareCheckerRequiresAllRegions(t *testing.T) {
	for _, tc := range []struct {
		name          string
		total         int
		cached        int
		collected     int
		storeReported int
		prepared      bool
	}{
		{name: "global 90 percent", total: 100, cached: 90, collected: 90, storeReported: 90},
		{name: "global 99 percent", total: 100, cached: 99, collected: 99, storeReported: 99},
		{name: "store reported 99 percent", total: 99, cached: 99, collected: 99, storeReported: 100},
		{name: "store cached 99 percent", total: 99, cached: 100, collected: 99, storeReported: 99},
		{name: "all collected", total: 100, cached: 100, collected: 100, storeReported: 100, prepared: true},
		{name: "exceeds upstream count", total: 99, cached: 100, collected: 100, storeReported: 100, prepared: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			cluster := core.NewBasicCluster()
			peer := &metapb.Peer{Id: 1, StoreId: 1}
			cluster.PutStore(core.NewStoreInfo(
				&metapb.Store{Id: 1, NodeState: metapb.NodeState_Serving},
				core.SetStoreStats(&pdpb.StoreStats{RegionCount: uint32(tc.storeReported)}),
			))
			for i := range tc.cached {
				source := core.Storage
				if i < tc.collected {
					source = core.Heartbeat
				}
				cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
					Id:       uint64(i + 1),
					StartKey: []byte(fmt.Sprintf("%03d", i)),
					EndKey:   []byte(fmt.Sprintf("%03d", i+1)),
					Peers:    []*metapb.Peer{peer},
				}, peer, core.SetSource(source)))
			}
			checker := NewChecker(func() (int, error) { return tc.total, nil })
			cluster.UpdateAllStoreStatus()
			re.Equal(tc.prepared, checker.Check(cluster))
			re.Equal(tc.prepared, checker.IsPrepared())
		})
	}
}

func TestPrepareCheckerRequiresRegionLeaders(t *testing.T) {
	for _, tc := range []struct {
		name           string
		missingLeader  *metapb.Peer
		recoverySource core.RegionSource
		total          int
	}{
		{name: "synced nil leader", recoverySource: core.Sync, total: 100},
		{name: "synced empty leader", missingLeader: &metapb.Peer{}, recoverySource: core.Sync, total: 100},
		{name: "heartbeat recovery", recoverySource: core.Heartbeat, total: 100},
		{name: "upstream count behind cache", recoverySource: core.Sync, total: 99},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			cluster := core.NewBasicCluster()
			for storeID := uint64(1); storeID <= 2; storeID++ {
				cluster.PutStore(core.NewStoreInfo(
					&metapb.Store{Id: storeID, NodeState: metapb.NodeState_Serving},
					core.SetStoreStats(&pdpb.StoreStats{RegionCount: 100}),
				))
			}
			for i := range 100 {
				peers := []*metapb.Peer{{Id: uint64(2*i + 1), StoreId: 1}, {Id: uint64(2*i + 2), StoreId: 2}}
				leader := tc.missingLeader
				if i < 90 {
					leader = peers[i/50]
				}
				cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
					Id:       uint64(i + 1),
					StartKey: fmt.Appendf(nil, "%03d", i),
					EndKey:   fmt.Appendf(nil, "%03d", i+1),
					Peers:    peers,
				}, leader, core.SetSource(core.Sync)))
			}
			// Metadata is complete, but the missing leaders skew the store counts.
			re.Equal(100, cluster.GetNotFromStorageRegionsCnt())
			re.Equal(50, cluster.GetStoreLeaderCount(1))
			re.Equal(40, cluster.GetStoreLeaderCount(2))
			checker := NewChecker(func() (int, error) { return tc.total, nil })
			cluster.UpdateAllStoreStatus()
			re.False(checker.Check(cluster))
			re.False(checker.IsPrepared())

			for i := uint64(91); i <= 100; i++ {
				region := cluster.GetRegion(i)
				cluster.PutRegion(region.Clone(core.WithLeader(region.GetPeers()[1]), core.SetSource(tc.recoverySource)))
				cluster.UpdateAllStoreStatus()
				re.Equal(i == 100, checker.Check(cluster))
				re.Equal(i == 100, checker.IsPrepared())
			}
		})
	}
}

func TestPrepareCheckerRequiresRegionLeadersDuringMerge(t *testing.T) {
	re := require.New(t)
	cluster := core.NewBasicCluster()
	cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1, NodeState: metapb.NodeState_Serving}))
	regions := make([]*core.RegionInfo, 0, 3)
	for i := range 3 {
		peer := &metapb.Peer{Id: uint64(i + 1), StoreId: 1}
		var leader *metapb.Peer
		if i < 2 {
			leader = peer
		}
		region := core.NewRegionInfo(&metapb.Region{
			Id:          uint64(i + 1),
			StartKey:    []byte{byte(i)},
			EndKey:      []byte{byte(i + 1)},
			RegionEpoch: &metapb.RegionEpoch{Version: 1},
			Peers:       []*metapb.Peer{peer},
		}, leader, core.SetSource(core.Sync))
		cluster.PutRegion(region)
		regions = append(regions, region)
	}
	checker := NewChecker(func() (int, error) { return cluster.GetTotalRegionCount(), nil })
	cluster.UpdateAllStoreStatus()
	re.False(checker.Check(cluster))
	merged := regions[0].Clone(core.WithEndKey([]byte{2}), core.WithIncVersion(), core.SetSource(core.Heartbeat))
	origin, overlaps, rangeChanged := cluster.SetRegion(merged)
	// Two old leader entries remain while the root tree has already shrunk to two regions.
	re.Equal(2, cluster.GetTotalRegionCount())
	re.Equal(2, cluster.GetStoreLeaderCount(1))
	cluster.UpdateAllStoreStatus()
	re.False(checker.Check(cluster))
	cluster.UpdateSubTree(merged, origin, overlaps, rangeChanged)
	cluster.UpdateAllStoreStatus()
	re.False(checker.Check(cluster))
	cluster.PutRegion(regions[2].Clone(core.WithLeader(regions[2].GetPeers()[0]), core.SetSource(core.Heartbeat)))
	cluster.UpdateAllStoreStatus()
	re.True(checker.Check(cluster))
}

func TestPrepareCheckerCollectionTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		cluster := core.NewBasicCluster()
		checker := NewChecker(func() (int, error) { return 100, nil })
		re.False(checker.Check(cluster))
		time.Sleep(collectTimeout)
		re.False(checker.Check(cluster))
		time.Sleep(time.Nanosecond)
		re.True(checker.Check(cluster))
		re.True(checker.IsPrepared())
		re.True(checker.AreStoresPrepared())
	})
}

func TestPrepareCheckerLeaderCollectionTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		cluster := core.NewBasicCluster()
		cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1, NodeState: metapb.NodeState_Serving}))
		cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
			Id:    1,
			Peers: []*metapb.Peer{{Id: 1, StoreId: 1}},
		}, nil, core.SetSource(core.Sync)))
		checker := NewChecker(func() (int, error) { return 1, nil })
		re.False(checker.Check(cluster))
		time.Sleep(collectTimeout)
		re.False(checker.Check(cluster))
		time.Sleep(time.Nanosecond)
		re.True(checker.Check(cluster))
		re.True(checker.IsPrepared())
		re.True(checker.AreStoresPrepared())
	})
}

func TestPrepareCheckerStatisticsTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		cluster := core.NewBasicCluster()
		cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1, NodeState: metapb.NodeState_Serving}))
		cluster.PutRegion(core.NewTestRegionInfo(1, 1, nil, nil, core.SetSource(core.Heartbeat)))
		checker := NewChecker(func() (int, error) { return 1, nil })
		re.False(checker.Check(cluster))
		time.Sleep(collectTimeout)
		re.False(checker.Check(cluster))
		time.Sleep(time.Nanosecond)
		re.True(checker.Check(cluster))
		re.True(checker.AreStoresPrepared())
		re.Zero(cluster.GetStore(1).GetLeaderCount(), "the timeout must not depend on a statistics refresh")
	})
}

func TestPrepareCheckerAllowsStatisticsLag(t *testing.T) {
	re := require.New(t)
	cluster := core.NewBasicCluster()
	cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1, NodeState: metapb.NodeState_Serving}))
	region := core.NewTestRegionInfo(1, 1, nil, nil, core.SetSource(core.Heartbeat), core.SetApproximateSize(10))
	cluster.PutRegion(region)
	cluster.UpdateAllStoreStatus()
	cluster.PutRegion(region.Clone(core.SetSource(core.Heartbeat), core.SetApproximateSize(20)))
	checker := NewChecker(func() (int, error) { return 1, nil })
	re.True(checker.Check(cluster))
	re.Equal(int64(10), cluster.GetStore(1).GetLeaderSize())
	re.Equal(int64(20), cluster.GetStoreLeaderRegionSize(1))
}
