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
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestMain(m *testing.M) {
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

func TestRunIfPreparedDoesNotWaitForReset(t *testing.T) {
	checker := NewChecker(func() (int, error) { return 0, nil })
	checker.SetPrepared()
	resetStarted := make(chan struct{})
	finishReset := make(chan struct{})
	resetDone := make(chan struct{})
	go func() {
		checker.ResetPreparedAndRun(func() {
			close(resetStarted)
			<-finishReset
		})
		close(resetDone)
	}()
	<-resetStarted

	result := make(chan bool, 1)
	finished := make(chan struct{})
	go func() {
		result <- checker.RunIfPrepared(func() {})
		close(finished)
	}()
	defer func() {
		close(finishReset)
		<-resetDone
		<-finished
	}()
	select {
	case ran := <-result:
		require.False(t, ran)
	case <-time.After(time.Second):
		t.Fatal("dispatch waited for the cache reset")
	}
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
		cluster := core.NewBasicCluster()
		cluster.PutRegion(core.NewTestRegionInfo(1, 1, nil, nil, core.SetSource(core.Heartbeat)))
		checkDone <- checker.Check(cluster)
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
				start, end := []byte{byte(i)}, []byte{byte(i + 1)}
				if i == 0 {
					start = nil
				}
				if i == 9 {
					end = nil
				}
				region := core.NewTestRegionInfo(uint64(i+1), 1, start, end, core.SetSource(core.Heartbeat))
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

func TestStorePreparationPreservesStoreStates(t *testing.T) {
	for _, state := range []metapb.NodeState{
		metapb.NodeState_Preparing,
		metapb.NodeState_Serving,
		metapb.NodeState_Removing,
		metapb.NodeState_Removed,
	} {
		t.Run(state.String(), func(t *testing.T) {
			re := require.New(t)
			cluster := core.NewBasicCluster()
			cluster.PutStore(core.NewStoreInfo(
				&metapb.Store{Id: 1, NodeState: metapb.NodeState_Serving},
				core.SetStoreStats(&pdpb.StoreStats{RegionCount: 9}),
			))
			cluster.PutStore(core.NewStoreInfo(
				&metapb.Store{Id: 2, NodeState: state},
				core.SetStoreStats(&pdpb.StoreStats{RegionCount: 1}),
			))
			regions := make([]*core.RegionInfo, 0, 10)
			for i := range 10 {
				storeID := uint64(1)
				if i == 9 {
					storeID = 2
				}
				regions = append(regions, core.NewTestRegionInfo(
					uint64(i+1), storeID, []byte{byte(i)}, []byte{byte(i + 1)}, core.SetSource(core.Heartbeat),
				))
			}
			checker := NewChecker(func() (int, error) { return 10, nil })
			for range 2 {
				for _, region := range regions[:9] {
					cluster.PutRegion(region)
				}
				cluster.UpdateAllStoreStatus()
				re.False(checker.Check(cluster))
				re.Equal(state == metapb.NodeState_Removing || state == metapb.NodeState_Removed, checker.AreStoresPrepared())
				checker.ResetPreparedAndRun(cluster.ResetRegionCache)
				re.False(checker.AreStoresPrepared())
			}
		})
	}
}

func TestResetPreparedWithStaleStoreReport(t *testing.T) {
	for _, state := range []metapb.NodeState{
		metapb.NodeState_Preparing,
		metapb.NodeState_Serving,
		metapb.NodeState_Removing,
	} {
		for _, disconnected := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s_disconnected_%t", state, disconnected), func(t *testing.T) {
				re := require.New(t)
				cluster := core.NewBasicCluster()
				for i, reported := range []uint32{2, 2, 2, 1} {
					cluster.PutStore(core.NewStoreInfo(
						&metapb.Store{Id: uint64(i + 1), NodeState: metapb.NodeState_Serving},
						core.SetStoreStats(&pdpb.StoreStats{RegionCount: reported}),
						core.SetLastHeartbeatTS(time.Now()),
					))
				}
				store := cluster.GetStore(2).Clone(core.SetNodeState(state))
				if disconnected {
					store = store.Clone(core.SetLastHeartbeatTS(time.Now().Add(-time.Hour)))
				}
				cluster.PutStore(store)
				checker := NewChecker(func() (int, error) { return cluster.GetTotalRegionCount(), nil })
				checker.SetPrepared()
				checker.ResetPreparedAndRun(cluster.ResetRegionCache)

				leader := &metapb.Peer{Id: 11, StoreId: 1}
				cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
					Id: 1, EndKey: []byte("m"),
					Peers: []*metapb.Peer{leader, {Id: 12, StoreId: 2}, {Id: 13, StoreId: 3}},
				}, leader, core.SetSource(core.Heartbeat)))
				cluster.UpdateAllStoreStatus()
				re.False(checker.Check(cluster), "a missing range must keep scheduling paused")

				leader = &metapb.Peer{Id: 21, StoreId: 1}
				cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
					Id: 2, StartKey: []byte("m"),
					Peers: []*metapb.Peer{leader, {Id: 23, StoreId: 3}, {Id: 24, StoreId: 4}},
				}, leader, core.SetSource(core.Heartbeat)))
				cluster.UpdateAllStoreStatus()
				re.Empty(cluster.GetRangeHoles())
				re.Equal(1, cluster.GetStoreRegionCount(2))
				re.Equal(uint32(2), cluster.GetStore(2).GetStoreStats().GetRegionCount())
				// Relax full scheduling readiness without changing the original
				// Preparing/Serving store-preparation threshold.
				re.Equal(state == metapb.NodeState_Removing,
					areStoreRegionsCollected(cluster, core.CollectFactor, false))
				re.Equal(state == metapb.NodeState_Removing || disconnected, checker.Check(cluster))
			})
		}
	}
}

func TestResetPreparedWaitsForRegionIndexes(t *testing.T) {
	re := require.New(t)
	cluster := core.NewBasicCluster()
	for i, state := range []metapb.NodeState{metapb.NodeState_Serving, metapb.NodeState_Removing} {
		cluster.PutStore(core.NewStoreInfo(
			&metapb.Store{Id: uint64(i + 1), NodeState: state},
			core.SetStoreStats(&pdpb.StoreStats{RegionCount: 1}),
		))
	}
	checker := NewChecker(func() (int, error) { return cluster.GetTotalRegionCount(), nil })
	checker.ResetPreparedAndRun(cluster.ResetRegionCache)
	leader := &metapb.Peer{Id: 11, StoreId: 1}
	cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
		Id: 1, EndKey: []byte("m"), Peers: []*metapb.Peer{leader},
	}, leader, core.SetSource(core.Heartbeat)))
	cluster.UpdateAllStoreStatus()
	re.False(checker.Check(cluster), "a missing range must keep scheduling paused")

	leader = &metapb.Peer{Id: 21, StoreId: 2}
	region := core.NewRegionInfo(&metapb.Region{
		Id: 2, StartKey: []byte("m"), Peers: []*metapb.Peer{leader},
	}, leader, core.SetSource(core.Heartbeat))
	ctx := &core.MetaProcessContext{Tracer: core.NewNoopHeartbeatProcessTracer()}
	_, err := cluster.CheckAndPutRootTree(ctx, region)
	re.NoError(err)
	re.Empty(cluster.GetRangeHoles())
	re.False(checker.Check(cluster), "full ranges without the leader index are insufficient")

	cluster.CheckAndPutSubTree(region)
	re.True(cluster.IsRegionLeaderPrepared())
	re.Zero(cluster.GetStore(2).GetRegionCount())
	re.False(checker.Check(cluster), "collected indexes without published store counts are insufficient")
	cluster.UpdateAllStoreStatus()
	re.True(checker.Check(cluster))
}
