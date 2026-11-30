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

package schedule

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/preparecheck"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/schedule/types"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestPrepareCheckerWaitsForSchedulerStatistics(t *testing.T) {
	schedulers.Register()
	for _, policy := range []string{"count", "size"} {
		t.Run(policy, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			cluster := mockcluster.NewCluster(ctx, mockconfig.NewTestOptions())
			cluster.SetLeaderSchedulePolicy(policy)
			for id := uint64(1); id <= 2; id++ {
				cluster.AddLeaderStore(id, 0)
				cluster.PutStore(cluster.GetStore(id).Clone(core.SetNodeState(metapb.NodeState_Serving)))
			}
			for i := range 100 {
				peers := []*metapb.Peer{{Id: uint64(2*i + 1), StoreId: 1}, {Id: uint64(2*i + 2), StoreId: 2}}
				var leader *metapb.Peer
				if i < 80 {
					leader = peers[i/50]
				}
				cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
					Id: uint64(i + 1), StartKey: fmt.Appendf(nil, "%03d", i),
					EndKey: fmt.Appendf(nil, "%03d", i+1), Peers: peers,
				}, leader, core.SetSource(core.Sync), core.SetApproximateSize(1)))
			}
			cluster.UpdateAllStoreStatus()
			re.Equal(50, cluster.GetStore(1).GetLeaderCount())
			re.Equal(30, cluster.GetStore(2).GetLeaderCount())
			checker := preparecheck.NewChecker(func() (int, error) { return 100, nil })
			re.False(checker.Check(cluster.GetBasicCluster()))
			for id := uint64(81); id <= 100; id++ {
				region := cluster.GetRegion(id)
				cluster.PutRegion(region.Clone(core.WithLeader(region.GetPeers()[1]), core.SetSource(core.Sync)))
			}
			re.Equal(50, cluster.GetStoreLeaderCount(2))
			re.Equal(30, cluster.GetStore(2).GetLeaderCount())

			oc := operator.NewController(ctx, cluster.GetBasicCluster(), cluster.GetSharedConfig(), nil)
			lb, err := schedulers.CreateScheduler(types.BalanceLeaderScheduler, oc, cluster.GetStorage(),
				schedulers.ConfigSliceDecoder(types.BalanceLeaderScheduler, []string{"", ""}))
			re.NoError(err)
			controller := schedulers.NewScheduleController(ctx, cluster, oc, lb)
			defer controller.Stop()
			// Establish that the stale snapshot can trigger real scheduling.
			re.NotEmpty(controller.Schedule(false))
			re.False(checker.Check(cluster.GetBasicCluster()))
			re.Equal(30, cluster.GetStore(2).GetLeaderCount(), "preparation must not publish statistics")
			cluster.UpdateAllStoreStatus()
			re.True(checker.Check(cluster.GetBasicCluster()))
			re.Equal(50, cluster.GetStore(2).GetLeaderCount())
			re.Equal(int64(50), cluster.GetStore(2).GetLeaderSize())
			re.Empty(controller.Schedule(false))
		})
	}
}
