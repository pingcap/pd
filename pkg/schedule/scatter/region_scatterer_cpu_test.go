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

package scatter

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/schedule/operator"
)

func TestInternalScatterReservesPendingReadCPU(t *testing.T) {
	for _, group := range []string{"pending-cpu", "another-group"} {
		t.Run(group, func(t *testing.T) {
			re := require.New(t)
			scatterer, cluster, first := newPendingReadCPUFixture(t, 300, 300)
			secondRegion := cluster.GetRegion(2)
			// Each move alone fits below 840, but 450 + 300 + 300 does not.
			for range 3 {
				second, err := scatterer.ScatterInternal(secondRegion, group, []byte("a"), []byte("z"))
				re.Error(err)
				re.Nil(second)
			}
			re.Equal(uint64(1), scatterer.opController.OperatorCount(operator.OpSplitScatter))

			re.True(scatterer.opController.RemoveOperator(first))
			// Planning without accepting an operator must not retain a reservation.
			for range 2 {
				second, err := scatterer.ScatterInternal(secondRegion, group, []byte("a"), []byte("z"))
				re.NoError(err)
				re.NotNil(second)
				_, target := finalPlacementAfterOperator(secondRegion, second)
				re.Equal(uint64(4), target)
			}
		})
	}
}

func TestInternalScatterPendingReadCPUBalance(t *testing.T) {
	re := require.New(t)
	scatterer, cluster, _ := newPendingReadCPUFixture(t, 200, 150)
	setStoreReadCPU(cluster, 1, 900)

	// The target stays below the pressure limit (450 + 200 + 150 = 800),
	// but moving another leader would reverse the source/target CPU imbalance.
	op, err := scatterer.ScatterInternal(cluster.GetRegion(2), "another-group", []byte("a"), []byte("z"))
	re.ErrorIs(err, ErrInternalScatterBalancedReadCPU)
	re.Nil(op)
}

func TestInternalScatterKeepsPendingReadCPUEstimate(t *testing.T) {
	for _, test := range []struct {
		name                           string
		firstCPU, secondCPU, latestCPU uint64
		sourceCPU                      uint64
		balanced                       bool
	}{
		{name: "pressure-zero-cpu", firstCPU: 300, secondCPU: 300, sourceCPU: 1200},
		{name: "balance-zero-cpu", firstCPU: 200, secondCPU: 150, sourceCPU: 900, balanced: true},
		{name: "higher-latest-cpu", firstCPU: 50, secondCPU: 200, latestCPU: 200, sourceCPU: 1200},
	} {
		t.Run(test.name, func(t *testing.T) {
			re := require.New(t)
			scatterer, cluster, first := newPendingReadCPUFixture(t, test.firstCPU, test.secondCPU)
			setStoreReadCPU(cluster, 1, test.sourceCPU)
			region := cluster.GetRegion(first.RegionID())
			_, targetLeader := finalPlacementAfterOperator(region, first)
			var targetPeer *metapb.Peer
			for i := range first.Len() {
				if step, ok := first.Step(i).(operator.AddLearner); ok && step.ToStore == targetLeader {
					targetPeer = &metapb.Peer{Id: step.PeerID, StoreId: targetLeader, Role: metapb.PeerRole_Learner}
					break
				}
			}
			re.NotNil(targetPeer)
			intermediate := region.Clone(
				core.WithAddPeer(targetPeer),
				core.SetRegionConfVer(region.GetRegionEpoch().GetConfVer()+1),
			)
			// TiKV can report a configuration change in the same second as its
			// preceding heartbeat, with zero CPU while the leader is still busy.
			heartbeat := core.RegionFromHeartbeat(&pdpb.RegionHeartbeatRequest{
				Region:       intermediate.GetMeta(),
				Leader:       intermediate.GetLeader(),
				PendingPeers: []*metapb.Peer{targetPeer},
				CpuStats:     &pdpb.CPUStats{UnifiedRead: test.latestCPU},
			}, 0)
			cluster.PutRegion(heartbeat)
			re.Equal(test.latestCPU, cluster.GetRegion(first.RegionID()).GetReadCPUUsage())
			re.Equal(region.GetLeader().GetStoreId(), heartbeat.GetLeader().GetStoreId())
			re.IsType(operator.AddLearner{}, first.Check(heartbeat))
			re.False(first.IsEnd())

			second, err := scatterer.ScatterInternal(cluster.GetRegion(2), "another-group", []byte("a"), []byte("z"))
			if test.balanced {
				re.ErrorIs(err, ErrInternalScatterBalancedReadCPU)
			} else {
				re.Error(err)
			}
			re.Nil(second)
		})
	}
}

func TestInternalScatterCanceledReadCPUReservation(t *testing.T) {
	re := require.New(t)
	scatterer, cluster, first := newPendingReadCPUFixture(t, 300, 300)
	// An ended operator can still be present until the controller removes it.
	re.True(first.Cancel())
	re.NotEmpty(scatterer.opController.GetOperators())

	op, err := scatterer.ScatterInternal(cluster.GetRegion(2), "another-group", []byte("a"), []byte("z"))
	re.NoError(err)
	re.NotNil(op)
	_, target := finalPlacementAfterOperator(cluster.GetRegion(2), op)
	re.Equal(uint64(4), target)
}

func TestInternalScatterKeepsReadCPUReservationUntilLeaderArrives(t *testing.T) {
	re := require.New(t)
	scatterer, cluster, first := newPendingReadCPUFixture(t, 250, 100)
	region := cluster.GetRegion(first.RegionID())
	_, targetLeader := finalPlacementAfterOperator(region, first)
	setStoreReadCPU(cluster, targetLeader, 700)
	// Store CPU alone cannot confirm that the first leader has arrived.
	op, err := scatterer.ScatterInternal(cluster.GetRegion(2), "another-group", []byte("a"), []byte("z"))
	re.Error(err)
	re.Nil(op)

	for i := range first.Len() {
		if step, ok := first.Step(i).(operator.AddLearner); ok && step.ToStore == targetLeader {
			peer := &metapb.Peer{Id: step.PeerID, StoreId: targetLeader}
			region = region.Clone(core.WithAddPeer(peer), core.WithLeader(peer))
			break
		}
	}
	re.Equal(targetLeader, region.GetLeader().GetStoreId())
	re.False(first.IsEnd())
	cluster.PutRegion(region)

	// The first leader is already on the target; its CPU is included in 700.
	// Adding it again would incorrectly reject the second move (700 + 100 < 840).
	op, err = scatterer.ScatterInternal(cluster.GetRegion(2), "another-group", []byte("a"), []byte("z"))
	re.NoError(err)
	re.NotNil(op)
	_, target := finalPlacementAfterOperator(cluster.GetRegion(2), op)
	re.Equal(targetLeader, target)
}

func TestInternalScatterSkipsReadCPUStatsWithoutCapacity(t *testing.T) {
	re := require.New(t)
	scatterer, cluster, region := newInternalScatterReadCPUTestFixture(t)
	re.Zero(cluster.GetStoreConfig().GetUnifiedReadPoolMaxThreadCount())
	countingCluster := &readCPUCountingCluster{Cluster: cluster}
	scatterer.cluster = countingCluster

	op, err := scatterer.ScatterInternal(region, "unknown-read-pool-capacity", []byte("a"), []byte("z"))
	re.NoError(err)
	re.NotNil(op)
	re.Zero(countingCluster.readCPULookups)
}

type readCPUCountingCluster struct {
	*mockcluster.Cluster
	readCPULookups int
}

func (c *readCPUCountingCluster) GetStoreReadCPURecentMax(storeID uint64) float64 {
	c.readCPULookups++
	return c.Cluster.GetStoreReadCPURecentMax(storeID)
}

func newPendingReadCPUFixture(t *testing.T, firstCPU, secondCPU uint64) (*RegionScatterer, *mockcluster.Cluster, *operator.Operator) {
	t.Helper()
	re := require.New(t)
	scatterer, cluster, _ := newInternalScatterReadCPUTestFixture(t)
	setUnifiedReadPoolThreadCount(cluster)
	for _, id := range []uint64{1, 2, 3} {
		setStoreReadCPU(cluster, id, 1200)
	}
	setStoreReadCPU(cluster, 4, 450)
	for id, cpu := range map[uint64]uint64{2: secondCPU, 3: firstCPU} {
		region := cluster.GetRegion(id)
		cluster.PutRegion(core.RegionFromHeartbeat(&pdpb.RegionHeartbeatRequest{
			Region:   region.GetMeta(),
			Leader:   region.GetLeader(),
			CpuStats: &pdpb.CPUStats{UnifiedRead: cpu},
		}, 0))
	}
	region := cluster.GetRegion(3)
	op, err := scatterer.ScatterInternal(region, "pending-cpu", []byte("a"), []byte("z"))
	re.NoError(err)
	re.NotNil(op)
	_, target := finalPlacementAfterOperator(region, op)
	re.Equal(uint64(4), target)
	re.True(scatterer.opController.AddOperator(op))
	return scatterer, cluster, op
}
