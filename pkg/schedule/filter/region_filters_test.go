// Copyright 2022 TiKV Project Authors.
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

package filter

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/plan"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestRegionPendingFilter(t *testing.T) {
	re := require.New(t)

	filter := NewRegionPendingFilter()
	region := core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
		{StoreId: 1, Id: 1},
		{StoreId: 2, Id: 2},
		{StoreId: 3, Id: 3},
	}}, &metapb.Peer{StoreId: 1, Id: 1})
	re.Equal(filter.Select(region), statusOK)
	region = region.Clone(core.WithPendingPeers([]*metapb.Peer{{StoreId: 2, Id: 2}}))
	re.Equal(filter.Select(region), statusRegionPendingPeer)
}

func TestRegionDownFilter(t *testing.T) {
	re := require.New(t)

	filter := NewRegionDownFilter()
	region := core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
		{StoreId: 1, Id: 1},
		{StoreId: 2, Id: 2},
		{StoreId: 3, Id: 3},
	}}, &metapb.Peer{StoreId: 1, Id: 1})
	re.Equal(filter.Select(region), statusOK)
	downPeer := &pdpb.PeerStats{
		Peer:        region.GetStorePeer(3),
		DownSeconds: 24 * 60 * 60,
	}
	region = region.Clone(core.WithDownPeers(append(region.GetDownPeers(), downPeer)))
	re.Equal(filter.Select(region), statusRegionDownPeer)
}

func TestRegionLeaderBalanceFilter(t *testing.T) {
	for _, unhealthy := range []struct {
		name   string
		option func(...*metapb.Peer) core.RegionCreateOption
		status *plan.Status
	}{
		{
			name: "pending",
			option: func(peers ...*metapb.Peer) core.RegionCreateOption {
				return core.WithPendingPeers(peers)
			},
			status: statusRegionPendingPeer,
		},
		{
			name: "down",
			option: func(peers ...*metapb.Peer) core.RegionCreateOption {
				stats := make([]*pdpb.PeerStats, 0, len(peers))
				for _, peer := range peers {
					stats = append(stats, &pdpb.PeerStats{Peer: peer})
				}
				return core.WithDownPeers(stats)
			},
			status: statusRegionDownPeer,
		},
	} {
		t.Run(unhealthy.name, func(t *testing.T) {
			re := require.New(t)
			tc := mockcluster.NewCluster(t.Context(), mockconfig.NewTestOptions())
			for id := uint64(1); id <= 3; id++ {
				tc.AddRegionStore(id, 1)
			}
			region := tc.AddLeaderRegion(1, 1, 2, 3)
			peer2, peer3 := region.GetStorePeer(2), region.GetStorePeer(3)
			filter := NewRegionLeaderBalanceFilter(tc)
			re.Equal(statusOK, filter.Select(region))

			region = region.Clone(unhealthy.option(peer3))
			re.Equal(unhealthy.status, filter.Select(region))
			tc.SetStoreLastHeartbeatInterval(3, time.Minute)
			re.Equal(statusOK, filter.Select(region))
			tc.SetStoreLastHeartbeatInterval(3, 0)
			re.Equal(unhealthy.status, filter.Select(region))

			tc.SetStoreLastHeartbeatInterval(3, time.Minute)
			region = region.Clone(unhealthy.option(peer2, peer3))
			re.Equal(unhealthy.status, filter.Select(region))
			tc.SetStoreLastHeartbeatInterval(2, time.Minute)
			re.Equal(statusOK, filter.Select(region))

			// Unknown stores must not qualify for the disconnected-store exception.
			region = region.Clone(unhealthy.option(&metapb.Peer{Id: 4, StoreId: 4}))
			re.Equal(unhealthy.status, filter.Select(region))

			// An unhealthy peer on a connected store still rejects a mixed Region.
			tc.SetStoreLastHeartbeatInterval(2, 0)
			region = region.Clone(
				core.WithPendingPeers([]*metapb.Peer{peer3}),
				core.WithDownPeers([]*pdpb.PeerStats{{Peer: peer2}}),
			)
			re.Equal(statusRegionDownPeer, filter.Select(region))
			tc.SetStoreLastHeartbeatInterval(2, time.Minute)
			re.Equal(statusOK, filter.Select(region))
		})
	}
}

func TestRegionReplicatedFilter(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	opt := mockconfig.NewTestOptions()
	opt.SetPlacementRuleEnabled(false)
	opt.SetMaxReplicas(3)
	testCluster := mockcluster.NewCluster(ctx, opt)
	filter := NewRegionReplicatedFilter(testCluster)
	region := core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
		{StoreId: 1, Id: 1},
		{StoreId: 2, Id: 2},
		{StoreId: 3, Id: 3},
	}}, &metapb.Peer{StoreId: 1, Id: 1})
	re.Equal(filter.Select(region), statusOK)
	region = core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
		{StoreId: 1, Id: 1},
		{StoreId: 2, Id: 2},
	}}, &metapb.Peer{StoreId: 1, Id: 1})
	re.Equal(filter.Select(region), statusRegionNotReplicated)
}

func TestRegionEmptyFilter(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	opt := mockconfig.NewTestOptions()
	opt.SetPlacementRuleEnabled(false)
	opt.SetMaxReplicas(3)
	testCluster := mockcluster.NewCluster(ctx, opt)
	filter := NewRegionEmptyFilter(testCluster)
	region := core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
		{StoreId: 1, Id: 1},
		{StoreId: 2, Id: 2},
		{StoreId: 3, Id: 3},
	}}, &metapb.Peer{StoreId: 1, Id: 1}, core.SetApproximateSize(30))
	re.Equal(filter.Select(region), statusOK)

	region = region.Clone(core.SetApproximateSize(0))
	for i := range uint64(100) {
		testCluster.PutRegion(core.NewRegionInfo(&metapb.Region{
			Id: i,
			Peers: []*metapb.Peer{
				{StoreId: i + 1, Id: i + 1}},
			StartKey: fmt.Appendf(nil, "%3da", i+1),
			EndKey:   fmt.Appendf(nil, "%3dz", i+1),
		}, &metapb.Peer{StoreId: i + 1, Id: i + 1}))
	}
	re.Equal(filter.Select(region), statusRegionEmpty)

	// balance-region only considers the size, so a small region with keys is still filtered.
	region = region.Clone(core.SetApproximateSize(1), core.SetApproximateKeys(2))
	re.Equal(filter.Select(region), statusRegionEmpty)
}

func TestRegionWitnessFilter(t *testing.T) {
	re := require.New(t)

	filter := NewRegionWitnessFilter(2)
	region := core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
		{StoreId: 1, Id: 1},
		{StoreId: 2, Id: 2, IsWitness: true},
		{StoreId: 3, Id: 3},
	}}, &metapb.Peer{StoreId: 1, Id: 1})
	re.Equal(filter.Select(region), statusRegionWitnessPeer)
	region = core.NewRegionInfo(&metapb.Region{Peers: []*metapb.Peer{
		{StoreId: 1, Id: 1},
		{StoreId: 2, Id: 2},
		{StoreId: 3, Id: 3, IsWitness: true},
	}}, &metapb.Peer{StoreId: 1, Id: 1})
	re.Equal(filter.Select(region), statusOK)
}

func TestAffinitySelect(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	opt := mockconfig.NewTestOptions()
	cfg := opt.GetScheduleConfig().Clone()
	cfg.AffinityScheduleLimit = 4
	opt.SetScheduleConfig(cfg)

	cluster := mockcluster.NewCluster(ctx, opt)
	for i := 1; i <= 3; i++ {
		cluster.AddRegionStore(uint64(i), 1)
	}
	filter := NewAffinityFilter(cluster)

	groupID := "g1"
	createAffinityGroup(re, cluster, groupID, "a", "z")
	defer func() {
		err := cluster.GetAffinityManager().DeleteAffinityGroups([]string{groupID}, true)
		re.NoError(err)
	}()

	affinityRegion := newRegionWithPeers(1, "b", "y", []uint64{1, 2, 3})
	re.Equal(statusRegionAffinity, filter.Select(affinityRegion))

	nonAffinityRegion := newRegionWithPeers(2, "za", "zz", []uint64{1, 2, 3})
	re.Equal(statusOK, filter.Select(nonAffinityRegion))
}

func createAffinityGroup(re *require.Assertions, cluster *mockcluster.Cluster, groupID string, startKey, endKey string) {
	manager := cluster.GetAffinityManager()
	re.NoError(manager.CreateAffinityGroups([]affinity.GroupKeyRanges{{
		GroupID:   groupID,
		KeyRanges: []keyutil.KeyRange{testutil.TxnKeyspaceRange([]byte(startKey), []byte(endKey))},
	}}))
	_, err := manager.UpdateAffinityGroupPeers(groupID, 1, []uint64{1, 2, 3})
	re.NoError(err)
}

func newRegionWithPeers(id uint64, startKey, endKey string, peers []uint64, opts ...core.RegionCreateOption) *core.RegionInfo {
	metaPeers := make([]*metapb.Peer, len(peers))
	for i, storeID := range peers {
		metaPeers[i] = &metapb.Peer{Id: id*10 + uint64(i), StoreId: storeID}
	}
	keyRange := testutil.TxnKeyspaceRange([]byte(startKey), []byte(endKey))
	return core.NewRegionInfo(&metapb.Region{
		Id:       id,
		StartKey: keyRange.StartKey,
		EndKey:   keyRange.EndKey,
		Peers:    metaPeers,
	}, metaPeers[0], opts...)
}
