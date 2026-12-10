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
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestRegionLabelFilter(t *testing.T) {
	re := require.New(t)
	denied := core.NewTestRegionInfo(1, 1, []byte("a"), []byte("b"))
	allowed := core.NewTestRegionInfo(2, 1, []byte("c"), []byte("d"))
	regions := []*core.RegionInfo{denied, allowed}
	re.Same(denied, SelectOneRegion(regions, nil, NewRegionLabelFilter(nil)))

	cluster := mockcluster.NewCluster(t.Context(), mockconfig.NewTestOptions())
	regionLabeler := cluster.GetRegionLabeler()
	filter := NewRegionLabelFilter(regionLabeler)
	re.Same(denied, SelectOneRegion(regions, nil, filter))
	re.NoError(regionLabeler.SetLabelRule(&labeler.LabelRule{
		ID:       "denied-region",
		Labels:   []labeler.RegionLabel{{Key: "schedule", Value: "deny"}},
		RuleType: labeler.KeyRange,
		Data: []any{map[string]any{
			"start_key": hex.EncodeToString(denied.GetStartKey()),
			"end_key":   hex.EncodeToString(denied.GetEndKey()),
		}},
	}))
	re.Same(statusRegionLabelReject, filter.Select(denied))
	re.Same(allowed, SelectOneRegion(regions, nil, filter))
	re.Nil(SelectOneRegion(regions[:1], nil, filter))

	re.NoError(regionLabeler.DeleteLabelRule("denied-region"))
	re.Same(denied, SelectOneRegion(regions, nil, filter))
}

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

// TestRegionEmptyFilter checks key-aware empty detection and the cluster initialization exception.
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
	re.Equal(statusOK, filter.Select(region))
	for i := range uint64(100) {
		testCluster.PutRegion(core.NewRegionInfo(&metapb.Region{
			Id: i,
			Peers: []*metapb.Peer{
				{StoreId: i + 1, Id: i + 1}},
			StartKey: fmt.Appendf(nil, "%3da", i+1),
			EndKey:   fmt.Appendf(nil, "%3dz", i+1),
		}, &metapb.Peer{StoreId: i + 1, Id: i + 1}))
	}
	for _, test := range []struct {
		name    string
		size    int64
		keys    int64
		allowed bool
	}{
		{"empty", 0, 0, false},
		{"empty with minimum size", 1, 0, false},
		{"keys without size", 0, 1, true},
		{"small with one key", 1, 1, true},
		{"small with many keys", 1, 2000, true},
		{"larger without keys", 2, 0, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			region := region.Clone(core.SetApproximateSize(test.size), core.SetApproximateKeys(test.keys))
			require.Equal(t, test.allowed, filter.Select(region).IsOK())
		})
	}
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
