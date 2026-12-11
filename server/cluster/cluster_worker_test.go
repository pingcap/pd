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

package cluster

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mock/mockid"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestHandleAskBatchSplitRejectsExpiredAffinity(t *testing.T) {
	re := require.New(t)
	cluster, _ := newSplitScatterTestCluster(t)
	cluster.opt.SetAffinityScheduleLimit(4)
	var err error
	cluster.affinityManager, err = affinity.NewManager(t.Context(), cluster.storage, cluster, cluster.opt, cluster.regionLabeler)
	re.NoError(err)
	cluster.hbstreams = cluster.GetCoordinator().GetHeartbeatStreams()
	region := cluster.GetRegion(100)
	keyRange := testutil.TxnKeyspaceRange(region.GetStartKey(), region.GetEndKey())
	region = region.Clone(core.WithStartKey(keyRange.StartKey), core.WithEndKey(keyRange.EndKey))
	re.NoError(cluster.putRegion(region))
	re.NoError(cluster.affinityManager.CreateAffinityGroups([]affinity.GroupKeyRanges{{
		GroupID: "g1", KeyRanges: []keyutil.KeyRange{keyRange},
	}}))
	_, err = cluster.affinityManager.UpdateAffinityGroupPeers("g1", 1, []uint64{1, 2, 3})
	re.NoError(err)
	// The group keeps its target after expiration, so the split is still rejected.
	cluster.affinityManager.ExpireAffinityGroup("g1")
	_, err = cluster.HandleAskBatchSplit(&pdpb.AskBatchSplitRequest{
		Region: region.GetMeta(), SplitCount: 1, Reason: pdpb.SplitReason_LOAD,
	})
	re.ErrorContains(err, "cannot split affinity region")
	re.Equal(1, cluster.hbstreams.MsgLength())
}

func TestHandleAskBatchSplitChecksAffinityBeforeChildHeartbeat(t *testing.T) {
	re := require.New(t)
	cluster, _ := newSplitScatterTestCluster(t)
	cluster.opt.SetAffinityScheduleLimit(4)
	manager, err := affinity.NewManager(t.Context(), cluster.storage, cluster, cluster.opt, cluster.regionLabeler)
	re.NoError(err)
	cluster.affinityManager = manager
	cluster.hbstreams = cluster.GetCoordinator().GetHeartbeatStreams()

	parentRange := testutil.TxnKeyspaceRange([]byte("a"), []byte("z"))
	parent := cluster.GetRegion(100).Clone(core.WithStartKey(parentRange.StartKey), core.WithEndKey(parentRange.EndKey))
	re.NoError(cluster.putRegion(parent))
	groupRange := testutil.TxnKeyspaceRange([]byte("b"), []byte("y"))
	largeRange := testutil.TxnKeyspaceRange([]byte("za"), []byte("zz"))
	re.NoError(manager.CreateAffinityGroups([]affinity.GroupKeyRanges{{
		GroupID: "g1", KeyRanges: []keyutil.KeyRange{groupRange, largeRange},
	}}))
	_, err = manager.UpdateAffinityGroupPeers("g1", 1, []uint64{1, 2, 3})
	re.NoError(err)

	retained := parent.Clone(core.WithIncVersion(), core.WithStartKey(groupRange.StartKey), core.WithEndKey(groupRange.EndKey))
	inside := retained.Clone(core.WithNewRegionID(101))
	outside := parent.Clone(core.WithNewRegionID(102), core.WithIncVersion(), core.WithEndKey(groupRange.StartKey))
	crossing := retained.Clone(core.WithNewRegionID(103), core.WithEndKey(parent.GetEndKey()))
	large := parent.Clone(core.WithNewRegionID(104), core.WithStartKey(largeRange.StartKey), core.WithEndKey(largeRange.EndKey),
		core.SetApproximateSize(2048))
	re.NoError(cluster.putRegion(large))
	for _, tc := range []struct {
		name   string
		child  *core.RegionInfo
		cached *core.RegionInfo
		reason pdpb.SplitReason
		denied bool
	}{
		{"size", inside, nil, pdpb.SplitReason_SIZE, true},
		{"load", inside, nil, pdpb.SplitReason_LOAD, true},
		{"admin", inside, nil, pdpb.SplitReason_ADMIN, false},
		{"outside", outside, nil, pdpb.SplitReason_SIZE, false},
		{"crosses group end", crossing, nil, pdpb.SplitReason_LOAD, false},
		{"retained ID size", retained, parent, pdpb.SplitReason_SIZE, true},
		{"retained ID load", retained, parent, pdpb.SplitReason_LOAD, true},
		{"retained ID admin", retained, parent, pdpb.SplitReason_ADMIN, false},
		{"large with newer confver", large.Clone(core.WithIncConfVer()), large, pdpb.SplitReason_SIZE, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			if tc.cached != nil {
				re.Same(tc.cached, cluster.GetRegion(tc.child.GetID()))
			} else {
				re.Nil(cluster.GetRegion(tc.child.GetID()))
			}
			resp, err := cluster.HandleAskBatchSplit(&pdpb.AskBatchSplitRequest{
				Region: tc.child.GetMeta(), SplitCount: 1, Reason: tc.reason,
			})
			if tc.denied {
				re.ErrorContains(err, "cannot split affinity region")
				re.Nil(resp)
			} else {
				re.NoError(err)
				re.Len(resp.GetIds(), 1)
			}
			re.Zero(cluster.hbstreams.MsgLength())
			re.Zero(manager.GetAffinityGroupState("g1").RegionCount)
		})
	}
}

func TestReportSplit(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	left := &metapb.Region{Id: 1, StartKey: []byte("a"), EndKey: []byte("b")}
	right := &metapb.Region{Id: 2, StartKey: []byte("b"), EndKey: []byte("c")}
	_, err = cluster.HandleReportSplit(&pdpb.ReportSplitRequest{Left: left, Right: right})
	re.NoError(err)
	_, err = cluster.HandleReportSplit(&pdpb.ReportSplitRequest{Left: right, Right: left})
	re.Error(err)
}

func TestReportBatchSplit(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	_, opt, err := newTestScheduleConfig()
	re.NoError(err)
	cluster := newTestRaftCluster(ctx, mockid.NewIDAllocator(), opt, storage.NewStorageWithMemoryBackend())
	regions := []*metapb.Region{
		{Id: 1, StartKey: []byte(""), EndKey: []byte("a")},
		{Id: 2, StartKey: []byte("a"), EndKey: []byte("b")},
		{Id: 3, StartKey: []byte("b"), EndKey: []byte("c")},
		{Id: 3, StartKey: []byte("c"), EndKey: []byte("")},
	}
	_, err = cluster.HandleBatchReportSplit(&pdpb.ReportBatchSplitRequest{Regions: regions})
	re.NoError(err)
}

// TestHandleRegionHeartbeatAfterAffinitySplitDenial recovers on unchanged heartbeats.
func TestHandleRegionHeartbeatAfterAffinitySplitDenial(t *testing.T) {
	re := require.New(t)
	cluster, _ := newSplitScatterTestCluster(t)
	cluster.opt.SetAffinityScheduleLimit(4)
	var err error
	cluster.affinityManager, err = affinity.NewManager(t.Context(), cluster.storage, cluster, cluster.opt, cluster.regionLabeler)
	re.NoError(err)
	// The test streams do not run, so sent messages stay queued. The Region has
	// no operator, so a heartbeat can only queue a ChangeSplit message.
	cluster.hbstreams = cluster.GetCoordinator().GetHeartbeatStreams()
	region := cluster.GetRegion(100)
	keyRange := testutil.TxnKeyspaceRange(region.GetStartKey(), region.GetEndKey())
	region = region.Clone(core.WithStartKey(keyRange.StartKey), core.WithEndKey(keyRange.EndKey))
	re.NoError(cluster.putRegion(region))
	manager := cluster.GetAffinityManager()
	re.NoError(manager.CreateAffinityGroups([]affinity.GroupKeyRanges{{
		GroupID: "g1", KeyRanges: []keyutil.KeyRange{keyRange},
	}}))
	_, err = manager.UpdateAffinityGroupPeers("g1", 1, []uint64{1, 2, 3})
	re.NoError(err)

	_, err = cluster.HandleAskBatchSplit(&pdpb.AskBatchSplitRequest{
		Region: region.GetMeta(), SplitCount: 1, Reason: pdpb.SplitReason_SIZE,
	})
	re.ErrorContains(err, "cannot split affinity region")
	re.Equal(1, cluster.hbstreams.MsgLength(), "ChangeSplit(false)")
	denial, ok := cluster.hbstreams.PopMsg().(*pdpb.RegionHeartbeatResponse)
	re.True(ok)
	re.NotNil(denial.GetChangeSplit())
	re.False(denial.GetChangeSplit().GetAutoSplitEnabled())
	re.Equal(region.GetLeader(), denial.GetTargetPeer())

	re.NoError(cluster.HandleRegionHeartbeat(region.Clone()))
	re.Zero(cluster.hbstreams.MsgLength(), "still denied")

	re.NoError(manager.DeleteAffinityGroups([]string{"g1"}, true))
	re.NoError(cluster.HandleRegionHeartbeat(region.Clone()))
	re.Equal(1, cluster.hbstreams.MsgLength(), "ChangeSplit(true)")
	recovery, ok := cluster.hbstreams.PopMsg().(*pdpb.RegionHeartbeatResponse)
	re.True(ok)
	re.True(recovery.GetChangeSplit().GetAutoSplitEnabled())
	re.Equal(region.GetLeader(), recovery.GetTargetPeer())
}
