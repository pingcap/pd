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

package cluster

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/codec"
	"github.com/tikv/pd/pkg/core"
	coreconstant "github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/mock/mockid"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/handler"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/scatter"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/utils/testutil"
)

type adminOperatorTestServer struct{ *RaftCluster }

func (s adminOperatorTestServer) GetCluster() sche.SchedulerCluster { return s.RaftCluster }

func TestAdminOperatorProgressDuringCacheRecollection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		cluster, _ := newSplitScatterTestCluster(t)
		co := cluster.GetCoordinator()
		region := cluster.GetRegion(100)
		other := newSplitScatterRegion(101, []byte("m"), nil, 0)
		re.NoError(cluster.putRegion(other))
		automatic := operator.NewTestOperator(other.GetID(), other.GetRegionEpoch(), operator.OpLeader,
			operator.TransferLeader{FromStore: 1, ToStore: 2})
		re.True(co.GetOperatorController().AddOperator(automatic))
		streams := co.GetHeartbeatStreams()
		re.NotNil(streams.PopMsg())
		cluster.ResetRegionCache()
		re.NoError(cluster.HandleRegionHeartbeat(region))
		cluster.UpdateAllStoreStatus()
		re.False(co.ShouldRun())
		h := handler.NewHandler(adminOperatorTestServer{cluster})
		status, _, err := h.HandleOperatorCreation(map[string]any{"name": "transfer-peer",
			"region_id": float64(region.GetID()), "from_store_id": float64(2), "to_store_id": float64(4)})
		re.NoError(err)
		re.Equal(200, status)
		op := co.GetOperatorController().GetOperator(region.GetID())
		re.NotNil(op)
		add, ok := op.Step(0).(operator.AddLearner)
		re.True(ok)
		re.NotNil(streams.PopMsg())
		time.Sleep(6 * time.Second)
		co.GetOperatorController().PushOperators(co.RecordOpStepWithTTL)
		re.NotNil(streams.PopMsg(), "manual notifier retries must pass a paused automatic operator")
		re.Same(automatic, co.GetOperatorController().GetOperator(other.GetID()),
			"an unrecollected automatic Region must not cancel its operator")
		re.Nil(streams.PopMsg())
		updated := region.Clone(core.WithAddPeer(&metapb.Peer{Id: add.PeerID, StoreId: add.ToStore,
			Role: metapb.PeerRole_Learner}), core.WithIncConfVer(), core.SetSource(core.Heartbeat))
		re.NoError(cluster.HandleRegionHeartbeat(updated))
		message, ok := streams.PopMsg().(*pdpb.RegionHeartbeatResponse)
		re.True(ok)
		re.NotNil(message.GetChangePeer(), "the admitted manual operation must advance immediately")
		re.Equal(add.PeerID, message.GetChangePeer().GetPeer().GetId())
		re.Equal(metapb.PeerRole_Voter, message.GetChangePeer().GetPeer().GetRole())
		re.False(co.GetPrepareChecker().IsPrepared())
	})
}

func TestBulkSplitProgressDuringCacheRecollection(t *testing.T) {
	for _, prepared := range []bool{true, false} {
		t.Run(fmt.Sprintf("prepared_%t", prepared), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				re := require.New(t)
				cluster, _ := newSplitScatterTestCluster(t)
				co := cluster.GetCoordinator()
				region := cluster.GetRegion(100)
				if !prepared {
					cluster.ResetRegionCache()
					re.NoError(cluster.HandleRegionHeartbeat(region))
					cluster.UpdateAllStoreStatus()
					re.False(co.ShouldRun())
				}
				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan struct{})
				type splitResult struct {
					response *handler.SplitRegionsResponse
					err      error
				}
				results := make(chan splitResult, 1)
				defer func() {
					cancel()
					<-done
				}()
				go func() {
					defer close(done)
					h := handler.NewHandler(adminOperatorTestServer{cluster})
					response, err := h.SplitRegions(ctx, []string{"67"}, 0)
					results <- splitResult{response, err}
				}()
				synctest.Wait()
				op := co.GetOperatorController().GetOperator(region.GetID())
				re.NotNil(op, "the bulk split API must admit a recollected target Region")
				re.Equal(coreconstant.Medium, op.GetPriorityLevel(), "bulk splitting must retain its original priority")
				re.NotZero(op.Kind() & operator.OpSplit)
				streams := co.GetHeartbeatStreams()
				message, ok := streams.PopMsg().(*pdpb.RegionHeartbeatResponse)
				re.True(ok)
				re.Equal(pdpb.CheckPolicy_USEKEY, message.GetSplitRegion().GetPolicy())
				re.Equal([][]byte{[]byte("g")}, message.GetSplitRegion().GetKeys())
				time.Sleep(6 * time.Second)
				co.GetOperatorController().PushOperators(co.RecordOpStepWithTTL)
				re.NotNil(streams.PopMsg(), "a lost bulk split command must be retried")
				co.GetOperatorController().Dispatch(region, operator.DispatchFromHeartBeat, co.RecordOpStepWithTTL)
				re.NotNil(streams.PopMsg(), "a heartbeat must also retry the manual split")
				re.NoError(cluster.HandleRegionHeartbeat(region.Clone(core.WithEndKey([]byte("g")), core.WithIncVersion())))
				re.NoError(cluster.HandleRegionHeartbeat(newSplitScatterRegion(102, []byte("g"), []byte("m"), 0)))
				result := <-results
				re.NoError(result.err)
				re.Equal(100, result.response.ProcessedPercentage)
				re.Contains(result.response.NewRegionsID, uint64(102))
				re.Equal(prepared, co.GetPrepareChecker().IsPrepared())
			})
		})
	}
}

type rejectedSplitIDAllocator struct {
	*mockid.IDAllocator
	calls int
}

func (a *rejectedSplitIDAllocator) Alloc(uint32) (uint64, uint32, error) {
	a.calls++
	return 0, 0, errors.New("unexpected split ID allocation")
}

func TestHandleAskBatchSplitRejectsInvalidRequestBeforeAllocation(t *testing.T) {
	for _, test := range []struct {
		name    string
		count   uint32
		peers   int
		newer   bool
		message string
	}{
		{"count limit", core.MaxBatchSplitCount + 1, 0, false, "exceeds maximum"},
		{"count overflow", math.MaxUint32, 0, false, "exceeds maximum"},
		{"peer product", core.MaxBatchSplitCount, 32766, true, "split response exceeds maximum"},
	} {
		t.Run(test.name, func(t *testing.T) {
			cluster, _ := newSplitScatterTestCluster(t)
			original := cluster.id
			allocator := &rejectedSplitIDAllocator{IDAllocator: mockid.NewIDAllocator()}
			cluster.id = allocator
			region := cluster.GetRegion(100)
			meta := region.GetMeta()
			if test.peers != 0 {
				peers := make([]*metapb.Peer, test.peers)
				for i := range peers {
					peers[i] = &metapb.Peer{Id: uint64(i + 1), StoreId: uint64(i + 1)}
				}
				meta = region.Clone(core.SetPeers(peers)).GetMeta()
				if test.newer {
					meta.RegionEpoch.ConfVer++
				}
			}
			request := &pdpb.AskBatchSplitRequest{Region: meta, SplitCount: test.count}
			require.Less(t, request.Size(), 1<<20)
			resp, err := cluster.HandleAskBatchSplit(request)
			require.Zero(t, allocator.calls, "invalid requests must not reach the allocator")
			require.ErrorContains(t, err, test.message)
			require.Nil(t, resp)

			request.Region = region.Clone(core.SetRegionVersion(0)).GetMeta()
			resp, err = cluster.HandleAskBatchSplit(request)
			require.ErrorContains(t, err, "invalid region epoch")
			require.Nil(t, resp)
			require.Zero(t, allocator.calls, "region validation must precede count validation and allocation")

			cluster.id = original
			request.Region = region.GetMeta()
			request.SplitCount = 1
			resp, err = cluster.HandleAskBatchSplit(request)
			require.NoError(t, err)
			require.Len(t, resp.GetIds(), 1)
		})
	}
}

const (
	// CPU usage is only populated to mimic load-split region heartbeat data.
	// Current split-scatter dispatch does not rank pending regions by CPU.
	splitScatterNoCPUUsage       uint64 = 0
	splitScatterReportedCPUUsage uint64 = 1
)

func TestResetPreparedAndResetRegionCacheForwardsToScheduling(t *testing.T) {
	re := require.New(t)
	cluster, _ := newSplitScatterTestCluster(t)
	cluster.SetServiceIndependent(constant.SchedulingServiceName)

	forwarded := 0
	cluster.SetResetSchedulingCacheFunc(func(context.Context) error {
		forwarded++
		return nil
	})
	re.NoError(cluster.ResetPreparedAndResetRegionCache(context.Background()))

	re.Equal(1, forwarded)
	re.False(cluster.GetCoordinator().GetPrepareChecker().IsPrepared())
	re.Zero(cluster.GetTotalRegionCount())
}

func TestResetRegionCacheResetsPrepared(t *testing.T) {
	t.Run("before coordinator initialization", func(t *testing.T) {
		sc := &schedulingController{BasicCluster: core.NewBasicCluster()}
		sc.PutRegion(core.NewTestRegionInfo(1, 1, nil, nil))
		sc.ResetRegionCache()
		require.Zero(t, sc.GetTotalRegionCount())
	})
	t.Run("prepared coordinator", func(t *testing.T) {
		cluster, _ := newSplitScatterTestCluster(t)
		checker := cluster.GetCoordinator().GetPrepareChecker()
		require.True(t, checker.IsPrepared())
		require.Positive(t, cluster.GetTotalRegionCount())
		cluster.ResetRegionCache()
		require.False(t, checker.IsPrepared())
		require.Zero(t, cluster.GetTotalRegionCount())
	})
	t.Run("while lifecycle lock is held", func(t *testing.T) {
		cluster, _ := newSplitScatterTestCluster(t)
		checker := cluster.GetCoordinator().GetPrepareChecker()
		resetDone := make(chan struct{})
		t.Cleanup(func() { <-resetDone })
		// Shutdown holds mu while waiting for scheduling loops to exit.
		// Recovery cache cleanup must finish without waiting for that lock.
		cluster.mu.Lock()
		defer cluster.mu.Unlock()
		go func() {
			cluster.ResetRegionCache()
			close(resetDone)
		}()
		select {
		case <-resetDone:
			require.False(t, checker.IsPrepared())
			require.Zero(t, cluster.GetTotalRegionCount())
		case <-time.After(5 * time.Second):
			t.Fatal("cache reset blocked on the scheduling lifecycle lock")
		}
	})
}

func TestResetPreparedWaitsForAllRegionRanges(t *testing.T) {
	for _, reported := range []uint32{0, 1, 3} {
		for _, missing := range []int{0, 1, 2} {
			t.Run(fmt.Sprintf("reported_%d_missing_%d", reported, missing), func(t *testing.T) {
				re := require.New(t)
				cluster, _ := newSplitScatterTestCluster(t)
				cluster.RemoveRegion(cluster.GetRegion(100))
				regions := []*core.RegionInfo{
					newSplitScatterRegion(100, nil, []byte("g"), 0),
					newSplitScatterRegion(101, []byte("g"), []byte("n"), 0),
					newSplitScatterRegion(102, []byte("n"), nil, 0),
				}
				for _, region := range regions {
					re.NoError(cluster.HandleRegionHeartbeat(region))
				}
				for _, storeID := range []uint64{1, 2, 3} {
					re.NoError(cluster.setStore(cluster.GetStore(storeID).Clone(
						core.SetStoreStats(&pdpb.StoreStats{RegionCount: reported}),
					)))
				}
				checker := cluster.GetCoordinator().GetPrepareChecker()
				checker.ResetPrepared()
				cluster.UpdateAllStoreStatus()
				re.Equal(len(regions), cluster.GetTotalRegionCount())
				re.True(cluster.GetCoordinator().ShouldRun())

				for range 2 {
					cluster.ResetRegionCache()
					cluster.UpdateAllStoreStatus()
					re.False(cluster.GetCoordinator().ShouldRun(), "an empty cache must remain unprepared")
					for i, region := range regions {
						if i != missing {
							re.NoError(cluster.HandleRegionHeartbeat(region))
						}
					}
					cluster.UpdateAllStoreStatus()
					re.False(cluster.GetCoordinator().ShouldRun(), "a missing key range must keep scheduling paused")
					re.False(checker.RunIfPrepared(func() { t.Error("scheduling ran with a range hole") }))
				}
				re.NoError(cluster.HandleRegionHeartbeat(regions[missing]))
				cluster.UpdateAllStoreStatus()
				re.True(cluster.GetCoordinator().ShouldRun())
			})
		}
	}
}

func TestResetPreparedAllowsMergedRegionRanges(t *testing.T) {
	re := require.New(t)
	cluster, _ := newSplitScatterTestCluster(t)
	re.NoError(cluster.HandleRegionHeartbeat(newSplitScatterRegion(101, []byte("m"), nil, 0)))
	for _, storeID := range []uint64{1, 2, 3} {
		re.NoError(cluster.setStore(cluster.GetStore(storeID).Clone(core.SetStoreStats(&pdpb.StoreStats{RegionCount: 1}))))
	}
	checker := cluster.GetCoordinator().GetPrepareChecker()
	checker.ResetPrepared()
	cluster.UpdateAllStoreStatus()
	re.True(cluster.GetCoordinator().ShouldRun())
	re.Equal(2, cluster.GetTotalRegionCount())
	cluster.ResetRegionCache()
	re.NoError(cluster.HandleRegionHeartbeat(newSplitScatterRegion(102, nil, nil, 0)))
	cluster.UpdateAllStoreStatus()
	re.True(cluster.GetCoordinator().ShouldRun(), "a complete merged range must not wait for the old Region count")
}

func TestResetPreparedWaitsForRemovingStoreRegions(t *testing.T) {
	re := require.New(t)
	cluster, _ := newSplitScatterTestCluster(t)
	cluster.opt.SetMaxReplicas(1)
	cluster.RemoveRegion(cluster.GetRegion(100))
	first := newSplitScatterRegionWithStores(100, nil, []byte("m"), 0, 1)
	second := newSplitScatterRegionWithStores(101, []byte("m"), nil, 0, 1)
	re.NoError(cluster.putRegion(first))
	re.NoError(cluster.putRegion(second))
	re.NoError(cluster.setStore(cluster.GetStore(1).Clone(core.SetStoreStats(&pdpb.StoreStats{RegionCount: 2}))))
	cluster.UpdateAllStoreStatus()
	re.NoError(cluster.RemoveStore(1, false))
	re.True(cluster.GetStore(1).IsRemoving())
	re.NoError(cluster.ResetPreparedAndResetRegionCache(t.Context()))

	re.NoError(cluster.HandleRegionHeartbeat(first))
	cluster.UpdateAllStoreStatus()
	re.False(cluster.GetCoordinator().ShouldRun())
	re.Nil(cluster.GetRegion(second.GetID()))
	re.NoError(cluster.HandleRegionHeartbeat(second))
	cluster.UpdateAllStoreStatus()
	re.True(cluster.GetCoordinator().ShouldRun())
}

func TestResetPreparedPausesExistingOperatorHeartbeatDispatch(t *testing.T) {
	re := require.New(t)
	cluster, _ := newSplitScatterTestCluster(t)
	region := cluster.GetRegion(100)
	coordinator := cluster.GetCoordinator()
	streams := coordinator.GetHeartbeatStreams()
	op := operator.NewTestOperator(region.GetID(), region.GetRegionEpoch(), operator.OpLeader,
		operator.TransferLeader{FromStore: 1, ToStore: 2})
	re.True(cluster.GetOperatorController().AddOperator(op))
	re.NotNil(streams.PopMsg())
	re.NoError(cluster.ResetPreparedAndResetRegionCache(t.Context()))

	re.NoError(cluster.HandleRegionHeartbeat(region))
	re.False(coordinator.GetPrepareChecker().IsPrepared())
	re.Nil(streams.PopMsg())
	re.Same(op, cluster.GetOperatorController().GetOperator(region.GetID()))

	cluster.SetPrepared()
	re.NoError(cluster.HandleRegionHeartbeat(region))
	re.NotNil(streams.PopMsg())
}

func TestResetPreparedRevalidatesRetainedOperators(t *testing.T) {
	for _, changed := range []bool{false, true} {
		t.Run(fmt.Sprintf("metadata_changed_%t", changed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				re := require.New(t)
				cluster, _ := newSplitScatterTestCluster(t)
				region := newSplitScatterRegion(100, nil, nil, 0)
				re.NoError(cluster.HandleRegionHeartbeat(region))
				coordinator := cluster.GetCoordinator()
				streams := coordinator.GetHeartbeatStreams()
				op := operator.NewTestOperator(region.GetID(), region.GetRegionEpoch(), operator.OpReplica,
					operator.RemovePeer{FromStore: 2, PeerID: region.GetStorePeer(2).GetId()})
				re.True(cluster.GetOperatorController().AddOperator(op))
				re.NotNil(streams.PopMsg())

				cluster.ResetRegionCache()
				synctest.Sleep(6 * time.Second)
				coordinator.GetOperatorController().PushOperators(coordinator.RecordOpStepWithTTL)
				re.Same(op, cluster.GetOperatorController().GetOperator(region.GetID()))
				re.Nil(streams.PopMsg())

				if changed {
					region = region.Clone(core.WithIncConfVer(),
						core.WithRole(region.GetStorePeer(3).GetId(), metapb.PeerRole_Learner),
						core.SetSource(core.Heartbeat))
				}
				re.NoError(cluster.HandleRegionHeartbeat(region))
				re.Nil(streams.PopMsg())
				cluster.UpdateAllStoreStatus()
				re.True(coordinator.ShouldRun())
				coordinator.GetOperatorController().PushOperators(coordinator.RecordOpStepWithTTL)
				if changed {
					re.Nil(streams.PopMsg(), "an unrelated confver change must cancel the retained command")
					re.Nil(cluster.GetOperatorController().GetOperator(region.GetID()))
					re.Equal(operator.CANCELED, op.Status())
					return
				}
				message, ok := streams.PopMsg().(*pdpb.RegionHeartbeatResponse)
				re.True(ok)
				re.NotNil(message.GetChangePeer())
				re.Equal(region.GetStorePeer(2), message.GetChangePeer().GetPeer())
				re.Same(op, cluster.GetOperatorController().GetOperator(region.GetID()))
			})
		})
	}
}

func TestHandleAskBatchSplitSchedulesSplitScatterInPatrol(t *testing.T) {
	re := require.New(t)
	cluster, cancelPatrol := newSplitScatterTestCluster(t)

	request := &pdpb.AskBatchSplitRequest{
		Region:     cluster.GetRegion(100).GetMeta(),
		SplitCount: 2,
		Reason:     pdpb.SplitReason_LOAD,
	}
	resp, err := cluster.HandleAskBatchSplit(request)
	re.NoError(err)
	re.Len(resp.GetIds(), 2)

	splitRegionIDs := []uint64{
		resp.GetIds()[0].GetNewRegionId(),
		resp.GetIds()[1].GetNewRegionId(),
	}
	// TiKV sets source and both children to oldVersion+2.
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), newSplitScatterRegion(100, []byte(""), []byte("m"), splitScatterNoCPUUsage).Clone(core.SetRegionVersion(3))))
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), newSplitScatterRegion(splitRegionIDs[0], []byte("m"), []byte("t"), splitScatterReportedCPUUsage).Clone(core.SetRegionVersion(3))))
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), newSplitScatterRegion(splitRegionIDs[1], []byte("t"), []byte(""), splitScatterReportedCPUUsage).Clone(core.SetRegionVersion(3))))

	dispatchSplitScatterInPatrol(t, cluster, cancelPatrol, func() bool {
		return cluster.GetOperatorController().GetOperator(splitRegionIDs[0]) != nil &&
			cluster.GetOperatorController().GetOperator(splitRegionIDs[1]) != nil
	})

	group := ""
	for _, regionID := range splitRegionIDs {
		op := cluster.GetOperatorController().GetOperator(regionID)
		re.NotNil(op)
		re.Equal(scatter.InternalScatterOperatorDesc, op.Desc())
		opGroup, ok := op.GetAdditionalInfo("group")
		re.True(ok)
		if group == "" {
			group = opGroup
			re.True(strings.HasPrefix(group, "split-scatter-100-"))
			continue
		}
		re.Equal(group, opGroup)
	}
	re.NotEmpty(group)
}

func TestHandleAskBatchSplitSeedsIndexBaselineForFirstSplitRegion(t *testing.T) {
	re := require.New(t)
	cluster, cancelPatrol := newSplitScatterTestCluster(t)

	re.NoError(cluster.putRegion(newSplitScatterRegion(90, newSplitScatterIndexKey("a"), newSplitScatterIndexKey("j"), splitScatterNoCPUUsage)))
	re.NoError(cluster.putRegion(newSplitScatterRegion(91, newSplitScatterIndexKey("j"), newSplitScatterIndexKey("t"), splitScatterNoCPUUsage)))
	re.NoError(cluster.putRegion(newSplitScatterRegion(100, newSplitScatterIndexKey("t"), newSplitScatterIndexKey("z"), splitScatterNoCPUUsage)))

	request := &pdpb.AskBatchSplitRequest{
		Region:     cluster.GetRegion(100).GetMeta(),
		SplitCount: 1,
		Reason:     pdpb.SplitReason_LOAD,
	}
	resp, err := cluster.HandleAskBatchSplit(request)
	re.NoError(err)
	re.Len(resp.GetIds(), 1)

	splitRegionID := resp.GetIds()[0].GetNewRegionId()
	re.NoError(cluster.processRegionHeartbeat(core.ContextTODO(), newSplitScatterRegion(100, newSplitScatterIndexKey("w"), newSplitScatterIndexKey("z"), splitScatterNoCPUUsage).Clone(core.WithIncVersion())))
	re.NoError(cluster.processRegionHeartbeat(
		core.ContextTODO(),
		newSplitScatterRegion(splitRegionID, newSplitScatterIndexKey("t"), newSplitScatterIndexKey("w"), splitScatterReportedCPUUsage).Clone(core.WithIncVersion()),
	))

	dispatchSplitScatterInPatrol(t, cluster, cancelPatrol, func() bool {
		return cluster.GetOperatorController().GetOperator(splitRegionID) != nil
	})

	op := cluster.GetOperatorController().GetOperator(splitRegionID)
	re.NotNil(op)
	re.Equal(scatter.InternalScatterOperatorDesc, op.Desc())
	opGroup, ok := op.GetAdditionalInfo("group")
	re.True(ok)
	re.Equal("split-scatter-index-42-7", opGroup)
	batchGroup, ok := op.GetAdditionalInfo("batch-group")
	re.True(ok)
	re.Equal(fmt.Sprintf("split-scatter-100-%d", splitRegionID), batchGroup)
}

func TestHandleAskBatchSplitSkipsSplitScatterForSizeReason(t *testing.T) {
	re := require.New(t)
	cluster, cancelPatrol := newSplitScatterTestCluster(t)

	request := &pdpb.AskBatchSplitRequest{
		Region:     cluster.GetRegion(100).GetMeta(),
		SplitCount: 1,
		Reason:     pdpb.SplitReason_SIZE,
	}
	resp, err := cluster.HandleAskBatchSplit(request)
	re.NoError(err)
	re.Len(resp.GetIds(), 1)

	splitRegionID := resp.GetIds()[0].GetNewRegionId()
	re.NoError(cluster.processRegionHeartbeat(
		core.ContextTODO(),
		newSplitScatterRegion(splitRegionID, []byte("m"), []byte(""), splitScatterReportedCPUUsage),
	))

	dispatched := make(chan struct{})
	notifyDispatched := sync.OnceFunc(func() { close(dispatched) })
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/schedule/checker/afterSplitScatterDispatch", notifyDispatched))
	t.Cleanup(func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/checker/afterSplitScatterDispatch"))
	})
	dispatchSplitScatterInPatrol(t, cluster, cancelPatrol, func() bool {
		select {
		case <-dispatched:
			return true
		default:
			return false
		}
	})

	re.Nil(cluster.GetOperatorController().GetOperator(splitRegionID))
	re.Nil(cluster.GetOperatorController().GetOperator(100))
}

func newSplitScatterTestCluster(t *testing.T) (*RaftCluster, context.CancelFunc) {
	t.Helper()
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	cluster.regionLabeler, err = labeler.NewRegionLabeler(ctx, cluster.storage, time.Second*5)
	re.NoError(err)
	hbStreams := hbstream.NewTestHeartbeatStreams(ctx, cluster.BasicCluster, false)
	cluster.initCoordinator(ctx, cluster, hbStreams)
	cluster.GetCoordinator().GetPrepareChecker().SetPrepared()
	t.Cleanup(func() {
		hbStreams.Close()
	})

	now := time.Now()
	for _, store := range newTestStores(4, "6.0.0") {
		re.NoError(cluster.setStore(store.Clone(core.SetLastHeartbeatTS(now))))
	}

	re.NoError(cluster.putRegion(newSplitScatterRegion(100, []byte(""), []byte("m"), splitScatterNoCPUUsage)))
	return cluster, cancel
}

func dispatchSplitScatterInPatrol(t *testing.T, cluster *RaftCluster, cancelPatrol context.CancelFunc, wait func() bool) {
	t.Helper()
	checkerController := cluster.GetCoordinator().GetCheckerController()
	done := make(chan struct{})
	go func() {
		defer close(done)
		checkerController.PatrolRegions()
	}()
	testutil.Eventually(require.New(t), wait)
	cancelPatrol()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("patrol regions did not exit after cancel")
	}
}

func newSplitScatterRegion(regionID uint64, start, end []byte, cpuUsage uint64) *core.RegionInfo {
	return newSplitScatterRegionWithStores(regionID, start, end, cpuUsage, 1, 2, 3)
}

func newSplitScatterRegionWithStores(regionID uint64, start, end []byte, cpuUsage uint64, stores ...uint64) *core.RegionInfo {
	peers := []*metapb.Peer{}
	for i, storeID := range stores {
		peers = append(peers, &metapb.Peer{
			Id:      regionID*10 + uint64(i) + 1,
			StoreId: storeID,
		})
	}
	region := &metapb.Region{
		Id:       regionID,
		StartKey: start,
		EndKey:   end,
		Peers:    peers,
		RegionEpoch: &metapb.RegionEpoch{
			ConfVer: 1,
			Version: 1,
		},
	}
	return core.RegionFromHeartbeat(&pdpb.RegionHeartbeatRequest{
		Region:   region,
		Leader:   peers[0],
		CpuStats: &pdpb.CPUStats{UnifiedRead: cpuUsage},
	}, 0)
}

func newSplitScatterIndexKey(suffix string) []byte {
	key := codec.GenerateIndexKey(42, 7)
	key = append(key, suffix...)
	return codec.EncodeBytes(key)
}
