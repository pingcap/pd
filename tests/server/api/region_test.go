// Copyright 2023 TiKV Project Authors.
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

package api

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/docker/go-units"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/response"
	"github.com/tikv/pd/pkg/schedule/checker"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/utils/apiutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/server/api"
	"github.com/tikv/pd/tests"
)

type regionTestSuite struct {
	suite.Suite
	env *tests.SchedulingTestEnvironment
}

func TestRegionTestSuite(t *testing.T) {
	suite.Run(t, new(regionTestSuite))
}

func (suite *regionTestSuite) SetupSuite() {
	suite.env = tests.NewSchedulingTestEnvironment(suite.T())
}

func (suite *regionTestSuite) TearDownSuite() {
	suite.env.Cleanup()
}

func (suite *regionTestSuite) TearDownTest() {
	re := suite.Require()
	suite.env.Reset(re)
}

func (suite *regionTestSuite) TestAccelerateRegionsScheduleInRanges() {
	re := suite.Require()
	// Ensure the pending processed regions are not added or removed during the test.
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/checker/skipCheckSuspectRanges", "return(true)"))
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/checker/skipPatrolRegions", "return(true)"))
	suite.env.RunTest(suite.checkAccelerateRegionsScheduleInRanges)
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/checker/skipPatrolRegions"))
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/checker/skipCheckSuspectRanges"))
}

func (suite *regionTestSuite) checkAccelerateRegionsScheduleInRanges(cluster *tests.TestCluster) {
	leader := cluster.GetLeaderServer()
	re := suite.Require()
	for i := 1; i <= 6; i++ {
		s1 := &metapb.Store{
			Id:        uint64(i),
			State:     metapb.StoreState_Up,
			NodeState: metapb.NodeState_Serving,
		}
		tests.MustPutStore(re, cluster, s1)
	}
	regionCount := uint64(6)
	for i := uint64(1); i <= regionCount; i++ {
		r1 := core.NewTestRegionInfo(550+i, 1, []byte("a"+strconv.FormatUint(i, 10)), []byte("a"+strconv.FormatUint(i+1, 10)))
		r1.GetMeta().Peers = append(r1.GetMeta().Peers, &metapb.Peer{Id: 100 + i, StoreId: (i + 1) % regionCount}, &metapb.Peer{Id: 200 + i, StoreId: (i + 2) % regionCount})
		tests.MustPutRegionInfo(re, cluster, r1)
	}
	checkRegionCount(re, cluster, regionCount)

	var checkerController *checker.Controller
	if sche := cluster.GetSchedulingPrimaryServer(); sche == nil {
		checkerController = leader.GetRaftCluster().GetCoordinator().GetCheckerController()
	} else {
		checkerController = sche.GetCluster().GetCoordinator().GetCheckerController()
	}

	checkerController.ClearPendingProcessedRegions()
	re.Empty(checkerController.GetPendingProcessedRegions())

	urlPrefix := leader.GetAddr() + "/pd/api/v1"
	// Test accelerate schedule in ranges.
	body := fmt.Sprintf(`[{"start_key":"%s", "end_key": "%s"}, {"start_key":"%s", "end_key": "%s"}]`,
		hex.EncodeToString([]byte("a1")), hex.EncodeToString([]byte("a3")), hex.EncodeToString([]byte("a4")), hex.EncodeToString([]byte("a6")))
	err := testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/regions/accelerate-schedule/batch", urlPrefix), []byte(body),
		testutil.StatusOK(re))
	re.NoError(err)

	testutil.Eventually(re, func() bool {
		return len(checkerController.GetPendingProcessedRegions()) == 4
	})

	checkerController.ClearPendingProcessedRegions()
	re.Empty(checkerController.GetPendingProcessedRegions())

	// Test accelerate schedule in range.
	body = fmt.Sprintf(`{"start_key":"%s", "end_key": "%s"}`, hex.EncodeToString([]byte("a1")), hex.EncodeToString([]byte("a3")))
	err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/regions/accelerate-schedule", urlPrefix), []byte(body),
		testutil.StatusOK(re))
	re.NoError(err)

	testutil.Eventually(re, func() bool {
		return len(checkerController.GetPendingProcessedRegions()) == 2
	})
}

func (suite *regionTestSuite) TestCheckRegionsReplicated() {
	suite.env.RunTest(suite.checkRegionsReplicated)
}

func (suite *regionTestSuite) checkRegionsReplicated(cluster *tests.TestCluster) {
	re := suite.Require()
	pauseAllCheckers(re, cluster)
	leader := cluster.GetLeaderServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1"

	// add test region
	s1 := &metapb.Store{
		Id:        1,
		State:     metapb.StoreState_Up,
		NodeState: metapb.NodeState_Serving,
	}
	tests.MustPutStore(re, cluster, s1)
	r1 := core.NewTestRegionInfo(2, 1, []byte("a"), []byte("b"))
	tests.MustPutRegionInfo(re, cluster, r1)
	checkRegionCount(re, cluster, 1)

	// set the bundle
	bundle := []placement.GroupBundle{
		{
			ID:    "5",
			Index: 5,
			Rules: []*placement.Rule{
				{
					ID: "foo", Index: 1, Role: placement.Voter, Count: 1,
				},
			},
		},
	}

	status := ""

	// invalid url
	url := fmt.Sprintf(`%s/regions/replicated?startKey=%s&endKey=%s`, urlPrefix, "_", "t")
	err := testutil.CheckGetJSON(tests.TestDialClient, url, nil, testutil.Status(re, http.StatusBadRequest))
	re.NoError(err)

	url = fmt.Sprintf(`%s/regions/replicated?startKey=%s&endKey=%s`, urlPrefix, hex.EncodeToString(r1.GetStartKey()), "_")
	err = testutil.CheckGetJSON(tests.TestDialClient, url, nil, testutil.Status(re, http.StatusBadRequest))
	re.NoError(err)

	// correct test
	url = fmt.Sprintf(`%s/regions/replicated?startKey=%s&endKey=%s`, urlPrefix, hex.EncodeToString(r1.GetStartKey()), hex.EncodeToString(r1.GetEndKey()))
	err = testutil.CheckGetJSON(tests.TestDialClient, url, nil, testutil.StatusOK(re))
	re.NoError(err)

	// test one rule
	data, err := json.Marshal(bundle)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, urlPrefix+"/config/placement-rule", data, testutil.StatusOK(re))
	re.NoError(err)

	testutil.Eventually(re, func() bool {
		respBundle := make([]placement.GroupBundle, 0)
		err = testutil.CheckGetJSON(tests.TestDialClient, urlPrefix+"/config/placement-rule", nil,
			testutil.StatusOK(re), testutil.ExtractJSON(re, &respBundle))
		re.NoError(err)
		return len(respBundle) == 1 && respBundle[0].ID == "5"
	})

	testutil.Eventually(re, func() bool {
		err = testutil.ReadGetJSON(re, tests.TestDialClient, url, &status)
		re.NoError(err)
		return status == "REPLICATED"
	})

	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/handler/mockPending", "return(true)"))
	err = testutil.ReadGetJSON(re, tests.TestDialClient, url, &status)
	re.NoError(err)
	re.Equal("PENDING", status)
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/handler/mockPending"))
	// test multiple rules
	r1 = core.NewTestRegionInfo(2, 1, []byte("a"), []byte("b"))
	r1.GetMeta().Peers = append(r1.GetMeta().Peers, &metapb.Peer{Id: 5, StoreId: 1})
	tests.MustPutRegionInfo(re, cluster, r1)

	bundle[0].Rules = append(bundle[0].Rules, &placement.Rule{
		ID: "bar", Index: 1, Role: placement.Voter, Count: 1,
	})
	data, err = json.Marshal(bundle)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, urlPrefix+"/config/placement-rule", data, testutil.StatusOK(re))
	re.NoError(err)

	testutil.Eventually(re, func() bool {
		respBundle := make([]placement.GroupBundle, 0)
		err = testutil.CheckGetJSON(tests.TestDialClient, urlPrefix+"/config/placement-rule", nil,
			testutil.StatusOK(re), testutil.ExtractJSON(re, &respBundle))
		re.NoError(err)
		return len(respBundle) == 1 && len(respBundle[0].Rules) == 2
	})

	testutil.Eventually(re, func() bool {
		err = testutil.ReadGetJSON(re, tests.TestDialClient, url, &status)
		re.NoError(err)
		return status == "REPLICATED"
	})

	// test multiple bundles
	bundle = append(bundle, placement.GroupBundle{
		ID:    "6",
		Index: 6,
		Rules: []*placement.Rule{
			{
				ID: "foo", Index: 1, Role: placement.Voter, Count: 2,
			},
		},
	})
	data, err = json.Marshal(bundle)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, urlPrefix+"/config/placement-rule", data, testutil.StatusOK(re))
	re.NoError(err)

	testutil.Eventually(re, func() bool {
		respBundle := make([]placement.GroupBundle, 0)
		err = testutil.CheckGetJSON(tests.TestDialClient, urlPrefix+"/config/placement-rule", nil,
			testutil.StatusOK(re), testutil.ExtractJSON(re, &respBundle))
		re.NoError(err)
		if len(respBundle) != 2 {
			return false
		}
		s1 := respBundle[0].ID == "5" && respBundle[1].ID == "6"
		s2 := respBundle[0].ID == "6" && respBundle[1].ID == "5"
		return s1 || s2
	})

	testutil.Eventually(re, func() bool {
		err = testutil.ReadGetJSON(re, tests.TestDialClient, url, &status)
		re.NoError(err)
		return status == "INPROGRESS"
	})

	r1 = core.NewTestRegionInfo(2, 1, []byte("a"), []byte("b"))
	r1.GetMeta().Peers = append(r1.GetMeta().Peers, &metapb.Peer{Id: 5, StoreId: 1}, &metapb.Peer{Id: 6, StoreId: 1}, &metapb.Peer{Id: 7, StoreId: 1})
	tests.MustPutRegionInfo(re, cluster, r1)

	testutil.Eventually(re, func() bool {
		err = testutil.ReadGetJSON(re, tests.TestDialClient, url, &status)
		re.NoError(err)
		return status == "REPLICATED"
	})
}

func checkRegionCount(re *require.Assertions, cluster *tests.TestCluster, count uint64) {
	leader := cluster.GetLeaderServer()
	testutil.Eventually(re, func() bool {
		return leader.GetRaftCluster().GetRegionCount([]byte{}, []byte{}) == int(count)
	})
	if sche := cluster.GetSchedulingPrimaryServer(); sche != nil {
		testutil.Eventually(re, func() bool {
			return sche.GetCluster().GetRegionCount([]byte{}, []byte{}) == int(count)
		})
	}
}

func (suite *regionTestSuite) TestRegion() {
	suite.env.RunTest(suite.checkRegion)
}

func (suite *regionTestSuite) checkRegion(cluster *tests.TestCluster) {
	re := suite.Require()
	leader := cluster.GetLeaderServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1"
	r := core.NewTestRegionInfo(2, 1, []byte("a"), []byte("b"),
		core.SetWrittenBytes(100*units.MiB),
		core.SetWrittenKeys(1*units.MiB),
		core.SetReadBytes(200*units.MiB),
		core.SetReadKeys(2*units.MiB),
		core.SetApproximateKvSize(4*units.MiB),
	)
	buckets := &metapb.Buckets{
		RegionId: 2,
		Keys:     [][]byte{[]byte("a"), []byte("b")},
		Version:  1,
	}
	r.UpdateBuckets(buckets, r.GetBuckets())
	tests.MustPutRegionInfo(re, cluster, r)
	url := fmt.Sprintf("%s/region/id/%d", urlPrefix, 0)
	re.NoError(testutil.CheckGetJSON(tests.TestDialClient, url, nil, testutil.Status(re, http.StatusBadRequest)))
	url = fmt.Sprintf("%s/region/id/%d", urlPrefix, 2333)
	re.NoError(testutil.CheckGetJSON(tests.TestDialClient, url, nil, testutil.Status(re, http.StatusNotFound)))
	url = fmt.Sprintf("%s/region/id/%d", urlPrefix, r.GetID())
	r1 := &response.RegionInfo{}
	r1m := make(map[string]any)
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, r1))
	re.Equal(uint64(1), r1.BucketVersion)
	re.Equal(int64(4*units.MiB), r1.ApproximateKvSize)
	r1.Adjust()
	re.Equal(response.NewAPIRegionInfo(r), r1)
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, &r1m))
	re.Equal(float64(r.GetBytesWritten()), r1m["written_bytes"].(float64))
	re.Equal(float64(r.GetKeysWritten()), r1m["written_keys"].(float64))
	re.Equal(float64(r.GetBytesRead()), r1m["read_bytes"].(float64))
	re.Equal(float64(r.GetKeysRead()), r1m["read_keys"].(float64))
	keys := r1m["buckets"].([]any)
	re.Len(keys, 2)
	re.Equal(core.HexRegionKeyStr([]byte("a")), keys[0].(string))
	re.Equal(core.HexRegionKeyStr([]byte("b")), keys[1].(string))

	url = fmt.Sprintf("%s/region/key/%s", urlPrefix, "c")
	re.NoError(testutil.CheckGetJSON(tests.TestDialClient, url, nil, testutil.Status(re, http.StatusNotFound)))
	url = fmt.Sprintf("%s/region/key/%s", urlPrefix, "a")
	r2 := &response.RegionInfo{}
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, r2))
	r2.Adjust()
	re.Equal(response.NewAPIRegionInfo(r), r2)

	url = fmt.Sprintf("%s/region/key/%s?format=hex", urlPrefix, hex.EncodeToString([]byte("a")))
	r2 = &response.RegionInfo{}
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, r2))
	r2.Adjust()
	re.Equal(response.NewAPIRegionInfo(r), r2)
}

func (suite *regionTestSuite) TestRegionCheck() {
	suite.env.RunTest(suite.checkRegionCheck)
}

func (suite *regionTestSuite) checkRegionCheck(cluster *tests.TestCluster) {
	re := suite.Require()
	leader := cluster.GetLeaderServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1"
	r := core.NewTestRegionInfo(2, 1, []byte("a"), []byte("b"),
		core.SetApproximateKeys(10),
		core.SetApproximateSize(10))
	downPeer := &metapb.Peer{Id: 13, StoreId: 2}
	r = r.Clone(
		core.WithAddPeer(downPeer),
		core.WithDownPeers([]*pdpb.PeerStats{{Peer: downPeer, DownSeconds: 3600}}),
		core.WithPendingPeers([]*metapb.Peer{downPeer}))
	tests.MustPutRegionInfo(re, cluster, r)
	url := fmt.Sprintf("%s/region/id/%d", urlPrefix, r.GetID())
	r1 := &response.RegionInfo{}
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, r1))
	r1.Adjust()
	re.Equal(response.NewAPIRegionInfo(r), r1)

	url = fmt.Sprintf("%s/regions/check/%s", urlPrefix, "down-peer")
	r2 := &response.RegionsInfo{}
	expected := &response.RegionsInfo{Count: 1, Regions: []response.RegionInfo{*response.NewAPIRegionInfo(r)}}
	testutil.Eventually(re, func() bool {
		if err := testutil.ReadGetJSON(re, tests.TestDialClient, url, r2); err != nil {
			return false
		}
		r2.Adjust()
		return reflect.DeepEqual(expected, r2)
	})

	url = fmt.Sprintf("%s/regions/check/%s", urlPrefix, "pending-peer")
	r3 := &response.RegionsInfo{}
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, r3))
	r3.Adjust()
	re.Equal(&response.RegionsInfo{Count: 1, Regions: []response.RegionInfo{*response.NewAPIRegionInfo(r)}}, r3)

	url = fmt.Sprintf("%s/regions/check/%s", urlPrefix, "offline-peer")
	r4 := &response.RegionsInfo{}
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, r4))
	r4.Adjust()
	re.Equal(&response.RegionsInfo{Count: 0, Regions: []response.RegionInfo{}}, r4)

	r = r.Clone(core.SetApproximateSize(1), core.SetApproximateKeys(0))
	tests.MustPutRegionInfo(re, cluster, r)
	url = fmt.Sprintf("%s/regions/check/%s", urlPrefix, "empty-region")
	r5 := &response.RegionsInfo{}
	expected = &response.RegionsInfo{Count: 1, Regions: []response.RegionInfo{*response.NewAPIRegionInfo(r)}}
	testutil.Eventually(re, func() bool {
		if err := testutil.ReadGetJSON(re, tests.TestDialClient, url, r5); err != nil {
			return false
		}
		r5.Adjust()
		return reflect.DeepEqual(expected, r5)
	})

	r = r.Clone(core.SetApproximateSize(1))
	tests.MustPutRegionInfo(re, cluster, r)
	url = fmt.Sprintf("%s/regions/check/%s", urlPrefix, "hist-size")
	r6 := make([]*api.HistItem, 1)
	histSizes := []*api.HistItem{{Start: 1, End: 1, Count: 1}}
	testutil.Eventually(re, func() bool {
		if err := testutil.ReadGetJSON(re, tests.TestDialClient, url, &r6); err != nil {
			return false
		}
		return reflect.DeepEqual(histSizes, r6)
	})

	r = r.Clone(core.SetApproximateKeys(1000))
	tests.MustPutRegionInfo(re, cluster, r)
	url = fmt.Sprintf("%s/regions/check/%s", urlPrefix, "hist-keys")
	r7 := make([]*api.HistItem, 1)
	histKeys := []*api.HistItem{{Start: 1000, End: 1999, Count: 1}}
	testutil.Eventually(re, func() bool {
		if err := testutil.ReadGetJSON(re, tests.TestDialClient, url, &r7); err != nil {
			return false
		}
		return reflect.DeepEqual(histKeys, r7)
	})

	// ref https://github.com/tikv/pd/issues/3558, we should change size to pass `NeedUpdate` for observing.
	r = r.Clone(core.SetApproximateKeys(0))
	s := &metapb.Store{
		Id:        2,
		State:     metapb.StoreState_Offline,
		NodeState: metapb.NodeState_Removing,
	}
	tests.MustPutStore(re, cluster, s)
	tests.MustPutRegionInfo(re, cluster, r)
	url = fmt.Sprintf("%s/regions/check/%s", urlPrefix, "offline-peer")
	r8 := &response.RegionsInfo{}
	testutil.Eventually(re, func() bool {
		if err := testutil.ReadGetJSON(re, tests.TestDialClient, url, r8); err != nil {
			return false
		}
		r8.Adjust()
		return r8.Count == 1 && len(r8.Regions) > 0 && r.GetID() == r8.Regions[0].ID
	})
}

func (suite *regionTestSuite) TestRegions() {
	suite.env.RunTest(suite.checkRegions)
}

func (suite *regionTestSuite) checkRegions(cluster *tests.TestCluster) {
	re := suite.Require()
	leader := cluster.GetLeaderServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1"
	r := response.NewAPIRegionInfo(core.NewRegionInfo(&metapb.Region{Id: 1}, nil))
	re.Nil(r.Leader.Peer)
	re.Empty(r.Leader.RoleName)

	rs := []*core.RegionInfo{
		core.NewTestRegionInfo(2, 1, []byte("a"), []byte("b"), core.SetApproximateKeys(10), core.SetApproximateSize(10)),
		core.NewTestRegionInfo(3, 1, []byte("b"), []byte("c"), core.SetApproximateKeys(10), core.SetApproximateSize(10)),
		core.NewTestRegionInfo(4, 2, []byte("c"), []byte("d"), core.SetApproximateKeys(10), core.SetApproximateSize(10)),
	}
	regions := make([]response.RegionInfo, 0, len(rs))
	for _, r := range rs {
		regions = append(regions, *response.NewAPIRegionInfo(r))
		tests.MustPutRegionInfo(re, cluster, r)
	}
	url := fmt.Sprintf("%s/regions", urlPrefix)
	regionsInfo := &response.RegionsInfo{}
	err := testutil.ReadGetJSON(re, tests.TestDialClient, url, regionsInfo)
	re.NoError(err)
	re.Len(regions, regionsInfo.Count)
	sort.Slice(regionsInfo.Regions, func(i, j int) bool {
		return regionsInfo.Regions[i].ID < regionsInfo.Regions[j].ID
	})
	for i, r := range regionsInfo.Regions {
		re.Equal(regions[i].ID, r.ID)
		re.Equal(regions[i].ApproximateSize, r.ApproximateSize)
		re.Equal(regions[i].ApproximateKeys, r.ApproximateKeys)
	}
}

func (suite *regionTestSuite) TestStoreRegions() {
	suite.env.RunTest(suite.checkStoreRegions)
}

func (suite *regionTestSuite) checkStoreRegions(cluster *tests.TestCluster) {
	re := suite.Require()
	leader := cluster.GetLeaderServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1"
	r1 := core.NewTestRegionInfo(2, 1, []byte("a"), []byte("b"))
	r2 := core.NewTestRegionInfo(3, 1, []byte("b"), []byte("c"))
	r3 := core.NewTestRegionInfo(4, 2, []byte("c"), []byte("d"))
	tests.MustPutRegionInfo(re, cluster, r1)
	tests.MustPutRegionInfo(re, cluster, r2)
	tests.MustPutRegionInfo(re, cluster, r3)

	regionIDs := []uint64{2, 3}
	url := fmt.Sprintf("%s/regions/store/%d", urlPrefix, 1)
	r4 := &response.RegionsInfo{}
	err := testutil.ReadGetJSON(re, tests.TestDialClient, url, r4)
	re.NoError(err)
	re.Len(regionIDs, r4.Count)
	sort.Slice(r4.Regions, func(i, j int) bool { return r4.Regions[i].ID < r4.Regions[j].ID })
	for i, r := range r4.Regions {
		re.Equal(regionIDs[i], r.ID)
	}

	url = fmt.Sprintf("%s/regions/store/%d", urlPrefix, 2)
	r5 := &response.RegionsInfo{}
	err = testutil.ReadGetJSON(re, tests.TestDialClient, url, r5)
	re.NoError(err)
	re.Equal(1, r5.Count)
	re.Len(r5.Regions, 1)
	re.Equal(uint64(4), r5.Regions[0].ID)

	regionIDs = []uint64{}
	url = fmt.Sprintf("%s/regions/store/%d", urlPrefix, 3)
	r6 := &response.RegionsInfo{}
	err = testutil.ReadGetJSON(re, tests.TestDialClient, url, r6)
	re.NoError(err)
	re.Len(regionIDs, r6.Count)
}

func (suite *regionTestSuite) TestTop() {
	suite.env.RunTest(suite.checkTop)
}

func (suite *regionTestSuite) checkTop(cluster *tests.TestCluster) {
	re := suite.Require()
	leader := cluster.GetLeaderServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1"
	r1 := core.NewTestRegionInfo(1, 1, []byte("a"), []byte("b"), core.SetWrittenBytes(1000), core.SetReadBytes(1000), core.SetRegionConfVer(1), core.SetRegionVersion(1))
	r1 = r1.Clone(core.SetQueryStats(&pdpb.QueryStats{Get: 20, Prewrite: 30}))
	tests.MustPutRegionInfo(re, cluster, r1)
	r2 := core.NewTestRegionInfo(2, 1, []byte("b"), []byte("c"), core.SetWrittenBytes(2000), core.SetReadBytes(0), core.SetRegionConfVer(2), core.SetRegionVersion(3))
	r2 = r2.Clone(core.SetQueryStats(&pdpb.QueryStats{Get: 30, Prewrite: 10}))
	tests.MustPutRegionInfo(re, cluster, r2)
	r3 := core.NewTestRegionInfo(3, 1, []byte("c"), []byte("d"), core.SetWrittenBytes(500), core.SetReadBytes(800), core.SetRegionConfVer(3), core.SetRegionVersion(2))
	r3 = r3.Clone(core.SetQueryStats(&pdpb.QueryStats{Get: 10, Prewrite: 20}))
	tests.MustPutRegionInfo(re, cluster, r3)
	checkTopRegions(re, fmt.Sprintf("%s/regions/writeflow", urlPrefix), []uint64{2, 1, 3})
	checkTopRegions(re, fmt.Sprintf("%s/regions/readflow", urlPrefix), []uint64{1, 3, 2})
	checkTopRegions(re, fmt.Sprintf("%s/regions/writeflow?limit=2", urlPrefix), []uint64{2, 1})
	checkTopRegions(re, fmt.Sprintf("%s/regions/readquery", urlPrefix), []uint64{2, 1, 3})
	checkTopRegions(re, fmt.Sprintf("%s/regions/writequery?limit=2", urlPrefix), []uint64{1, 3})
	for _, path := range []string{"readflow", "writeflow", "readquery", "writequery"} {
		checkTopRegions(re, fmt.Sprintf("%s/regions/%s?limit=0", urlPrefix, path), nil)
	}
	checkTopRegions(re, fmt.Sprintf("%s/regions/confver", urlPrefix), []uint64{3, 2, 1})
	checkTopRegions(re, fmt.Sprintf("%s/regions/confver?limit=2", urlPrefix), []uint64{3, 2})
	checkTopRegions(re, fmt.Sprintf("%s/regions/version", urlPrefix), []uint64{2, 3, 1})
	checkTopRegions(re, fmt.Sprintf("%s/regions/version?limit=2", urlPrefix), []uint64{2, 3})
	// Top size.
	baseOpt := []core.RegionCreateOption{core.SetRegionConfVer(3), core.SetRegionVersion(3)}
	opt := core.SetApproximateSize(1000)
	r1 = core.NewTestRegionInfo(1, 1, []byte("a"), []byte("b"), append(baseOpt, opt)...)
	tests.MustPutRegionInfo(re, cluster, r1)
	opt = core.SetApproximateSize(900)
	r2 = core.NewTestRegionInfo(2, 1, []byte("b"), []byte("c"), append(baseOpt, opt)...)
	tests.MustPutRegionInfo(re, cluster, r2)
	opt = core.SetApproximateSize(800)
	r3 = core.NewTestRegionInfo(3, 1, []byte("c"), []byte("d"), append(baseOpt, opt)...)
	tests.MustPutRegionInfo(re, cluster, r3)
	checkTopRegions(re, fmt.Sprintf("%s/regions/size?limit=2", urlPrefix), []uint64{1, 2})
	checkTopRegions(re, fmt.Sprintf("%s/regions/size", urlPrefix), []uint64{1, 2, 3})
	// Top CPU usage.
	baseOpt = []core.RegionCreateOption{core.SetRegionConfVer(4), core.SetRegionVersion(4)}
	opt = core.SetCPUUsage(100)
	r1 = core.NewTestRegionInfo(1, 1, []byte("a"), []byte("b"), append(baseOpt, opt)...)
	tests.MustPutRegionInfo(re, cluster, r1)
	opt = core.SetCPUUsage(300)
	r2 = core.NewTestRegionInfo(2, 1, []byte("b"), []byte("c"), append(baseOpt, opt)...)
	tests.MustPutRegionInfo(re, cluster, r2)
	opt = core.SetCPUUsage(500)
	r3 = core.NewTestRegionInfo(3, 1, []byte("c"), []byte("d"), append(baseOpt, opt)...)
	tests.MustPutRegionInfo(re, cluster, r3)
	checkTopRegions(re, fmt.Sprintf("%s/regions/cpu?limit=2", urlPrefix), []uint64{3, 2})
	checkTopRegions(re, fmt.Sprintf("%s/regions/cpu", urlPrefix), []uint64{3, 2, 1})
}

func checkTopRegions(re *require.Assertions, url string, regionIDs []uint64) {
	regions := &response.RegionsInfo{}
	err := testutil.ReadGetJSON(re, tests.TestDialClient, url, regions)
	re.NoError(err)
	re.Len(regionIDs, regions.Count)
	for i, r := range regions.Regions {
		re.Equal(regionIDs[i], r.ID)
	}
}

func (suite *regionTestSuite) TestRegionsWithKillRequest() {
	suite.env.RunTest(suite.checkRegionsWithKillRequest)
}

func (suite *regionTestSuite) checkRegionsWithKillRequest(cluster *tests.TestCluster) {
	as := assert.New(suite.T())
	re := suite.Require()
	leader := cluster.GetLeaderServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1"
	url := fmt.Sprintf("%s/regions", urlPrefix)

	regionCount := 100
	testutil.GenerateTestDataConcurrently(regionCount, func(i int) {
		r := core.NewTestRegionInfo(uint64(i+2), 1,
			fmt.Appendf(nil, "%09d", i),
			fmt.Appendf(nil, "%09d", i+1),
			core.SetApproximateKeys(10), core.SetApproximateSize(10))
		tests.MustPutRegionInfo(re, cluster, r)
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	re.NoError(err)
	doneCh := make(chan struct{}, 1)
	requestStarted := make(chan struct{})
	notifyStarted := sync.OnceFunc(func() { close(requestStarted) })
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/server/api/slowRequest", func(ctx context.Context) {
		notifyStarted()
		<-ctx.Done()
	}))
	defer func() { re.NoError(failpoint.Disable("github.com/tikv/pd/server/api/slowRequest")) }()
	go func() {
		resp, err := tests.TestDialClient.Do(req)
		defer func() {
			if resp != nil {
				resp.Body.Close()
			}
		}()
		if err == nil {
			as.Fail("An error is expected but got nil")
			doneCh <- struct{}{}
			return
		}
		as.Contains(err.Error(), "context canceled")
		as.Nil(resp)
		doneCh <- struct{}{}
	}()
	select {
	case <-requestStarted:
	case <-time.After(5 * time.Second):
		re.FailNow("request did not reach the server")
	}
	cancel()
	<-doneCh
	close(doneCh)
}

func (suite *regionTestSuite) TestRegionKey() {
	suite.env.RunTest(suite.checkRegionKey)
}

func (suite *regionTestSuite) checkRegionKey(cluster *tests.TestCluster) {
	re := suite.Require()
	leader := cluster.GetLeaderServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1"
	r := core.NewTestRegionInfo(99, 1, []byte{0xFF, 0xFF, 0xAA}, []byte{0xFF, 0xFF, 0xCC}, core.SetWrittenBytes(500), core.SetReadBytes(800), core.SetRegionConfVer(3), core.SetRegionVersion(2))
	tests.MustPutRegionInfo(re, cluster, r)
	url := fmt.Sprintf("%s/region/key/%s", urlPrefix, url.QueryEscape(string([]byte{0xFF, 0xFF, 0xBB})))
	RegionInfo := &response.RegionInfo{}
	err := testutil.ReadGetJSON(re, tests.TestDialClient, url, RegionInfo)
	re.NoError(err)
	re.Equal(RegionInfo.ID, r.GetID())
}

func (suite *regionTestSuite) TestScanRegionByKeys() {
	suite.env.RunTest(suite.checkScanRegionByKeys)
}

func (suite *regionTestSuite) checkScanRegionByKeys(cluster *tests.TestCluster) {
	re := suite.Require()
	leader := cluster.GetLeaderServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1"
	r1 := core.NewTestRegionInfo(2, 1, []byte("a"), []byte("b"))
	r2 := core.NewTestRegionInfo(3, 1, []byte("b"), []byte("c"))
	r3 := core.NewTestRegionInfo(4, 2, []byte("c"), []byte("e"))
	r4 := core.NewTestRegionInfo(5, 2, []byte("x"), []byte("z"))
	r := core.NewTestRegionInfo(99, 1, []byte{0xFF, 0xFF, 0xAA}, []byte{0xFF, 0xFF, 0xCC}, core.SetWrittenBytes(500), core.SetReadBytes(800), core.SetRegionConfVer(3), core.SetRegionVersion(2))
	tests.MustPutRegionInfo(re, cluster, r1)
	tests.MustPutRegionInfo(re, cluster, r2)
	tests.MustPutRegionInfo(re, cluster, r3)
	tests.MustPutRegionInfo(re, cluster, r4)
	tests.MustPutRegionInfo(re, cluster, r)

	url := fmt.Sprintf("%s/regions/key?key=%s", urlPrefix, "b")
	regionIDs := []uint64{3, 4, 5, 99}
	regions := &response.RegionsInfo{}
	err := testutil.ReadGetJSON(re, tests.TestDialClient, url, regions)
	re.NoError(err)
	re.Len(regionIDs, regions.Count)
	for i, v := range regionIDs {
		re.Equal(regions.Regions[i].ID, v)
	}
	url = fmt.Sprintf("%s/regions/key?key=%s", urlPrefix, "d")
	regionIDs = []uint64{4, 5, 99}
	regions = &response.RegionsInfo{}
	err = testutil.ReadGetJSON(re, tests.TestDialClient, url, regions)
	re.NoError(err)
	re.Len(regionIDs, regions.Count)
	for i, v := range regionIDs {
		re.Equal(regions.Regions[i].ID, v)
	}
	url = fmt.Sprintf("%s/regions/key?key=%s", urlPrefix, "g")
	regionIDs = []uint64{5, 99}
	regions = &response.RegionsInfo{}
	err = testutil.ReadGetJSON(re, tests.TestDialClient, url, regions)
	re.NoError(err)
	re.Len(regionIDs, regions.Count)
	for i, v := range regionIDs {
		re.Equal(regions.Regions[i].ID, v)
	}
	url = fmt.Sprintf("%s/regions/key?end_key=%s", urlPrefix, "e")
	regionIDs = []uint64{2, 3, 4}
	regions = &response.RegionsInfo{}
	err = testutil.ReadGetJSON(re, tests.TestDialClient, url, regions)
	re.NoError(err)
	re.Len(regionIDs, regions.Count)
	for i, v := range regionIDs {
		re.Equal(regions.Regions[i].ID, v)
	}
	url = fmt.Sprintf("%s/regions/key?key=%s&end_key=%s", urlPrefix, "b", "g")
	regionIDs = []uint64{3, 4}
	regions = &response.RegionsInfo{}
	err = testutil.ReadGetJSON(re, tests.TestDialClient, url, regions)
	re.NoError(err)
	re.Len(regionIDs, regions.Count)
	for i, v := range regionIDs {
		re.Equal(regions.Regions[i].ID, v)
	}
	url = fmt.Sprintf("%s/regions/key?key=%s&end_key=%s", urlPrefix, "b", []byte{0xFF, 0xFF, 0xCC})
	regionIDs = []uint64{3, 4, 5, 99}
	regions = &response.RegionsInfo{}
	err = testutil.ReadGetJSON(re, tests.TestDialClient, url, regions)
	re.NoError(err)
	re.Len(regionIDs, regions.Count)
	for i, v := range regionIDs {
		re.Equal(regions.Regions[i].ID, v)
	}
	url = fmt.Sprintf("%s/regions/key?key=%s&format=hex", urlPrefix, hex.EncodeToString([]byte("b")))
	regionIDs = []uint64{3, 4, 5, 99}
	regions = &response.RegionsInfo{}
	err = testutil.ReadGetJSON(re, tests.TestDialClient, url, regions)
	re.NoError(err)
	re.Len(regionIDs, regions.Count)
	for i, v := range regionIDs {
		re.Equal(regions.Regions[i].ID, v)
	}
	url = fmt.Sprintf("%s/regions/key?key=%s&end_key=%s&format=hex",
		urlPrefix, hex.EncodeToString([]byte("b")), hex.EncodeToString([]byte("g")))
	regionIDs = []uint64{3, 4}
	regions = &response.RegionsInfo{}
	err = testutil.ReadGetJSON(re, tests.TestDialClient, url, regions)
	re.NoError(err)
	re.Len(regionIDs, regions.Count)
	for i, v := range regionIDs {
		re.Equal(regions.Regions[i].ID, v)
	}
	url = fmt.Sprintf("%s/regions/key?key=%s&end_key=%s&format=hex",
		urlPrefix, hex.EncodeToString([]byte("b")), hex.EncodeToString([]byte{0xFF, 0xFF, 0xCC}))
	regionIDs = []uint64{3, 4, 5, 99}
	regions = &response.RegionsInfo{}
	err = testutil.ReadGetJSON(re, tests.TestDialClient, url, regions)
	re.NoError(err)
	re.Len(regionIDs, regions.Count)
	for i, v := range regionIDs {
		re.Equal(regions.Regions[i].ID, v)
	}
	// test invalid key
	url = fmt.Sprintf("%s/regions/key?key=%s&format=hex", urlPrefix, "invalid")
	err = testutil.CheckGetJSON(tests.TestDialClient, url, nil,
		testutil.Status(re, http.StatusBadRequest),
		testutil.StringEqual(re, "\"encoding/hex: invalid byte: U+0069 'i'\"\n"))
	re.NoError(err)
}

func (suite *regionTestSuite) TestRegionRangeHoles() {
	suite.env.RunTest(suite.checkRegionRangeHoles)
}

func (suite *regionTestSuite) checkRegionRangeHoles(cluster *tests.TestCluster) {
	re := suite.Require()
	leader := cluster.GetLeaderServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1"
	// Missing r0 with range [0, 0xEA]
	r1 := core.NewTestRegionInfo(2, 1, []byte{0xEA}, []byte{0xEB})
	// Missing r2 with range [0xEB, 0xEC]
	r3 := core.NewTestRegionInfo(3, 1, []byte{0xEC}, []byte{0xED})
	r4 := core.NewTestRegionInfo(4, 2, []byte{0xED}, []byte{0xEE})
	// Missing r5 with range [0xEE, 0xFE]
	r6 := core.NewTestRegionInfo(5, 2, []byte{0xFE}, []byte{0xFF})
	tests.MustPutRegionInfo(re, cluster, r1)
	tests.MustPutRegionInfo(re, cluster, r3)
	tests.MustPutRegionInfo(re, cluster, r4)
	tests.MustPutRegionInfo(re, cluster, r6)

	url := fmt.Sprintf("%s/regions/range-holes", urlPrefix)
	rangeHoles := new([][]string)
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, rangeHoles))
	re.Equal([][]string{
		{"", core.HexRegionKeyStr(r1.GetStartKey())},
		{core.HexRegionKeyStr(r1.GetEndKey()), core.HexRegionKeyStr(r3.GetStartKey())},
		{core.HexRegionKeyStr(r4.GetEndKey()), core.HexRegionKeyStr(r6.GetStartKey())},
		{core.HexRegionKeyStr(r6.GetEndKey()), ""},
	}, *rangeHoles)
}

func BenchmarkGetRegions(b *testing.B) {
	re := require.New(b)
	ctx := b.Context()
	cluster, err := tests.NewTestCluster(ctx, 1)
	re.NoError(err)
	defer cluster.Destroy()

	err = cluster.RunInitialServers()
	re.NoError(err)
	re.NotEmpty(cluster.WaitLeader())
	leaderServer := cluster.GetLeaderServer()
	re.NoError(leaderServer.BootstrapCluster())
	url := fmt.Sprintf("%s/pd/api/v1/regions", leaderServer.GetAddr())
	regionCount := 1000000
	for i := range regionCount {
		r := core.NewTestRegionInfo(uint64(i+2), 1,
			fmt.Appendf(nil, "%09d", i),
			fmt.Appendf(nil, "%09d", i+1),
			core.SetApproximateKeys(10), core.SetApproximateSize(10))
		tests.MustPutRegionInfo(re, cluster, r)
	}
	resp, err := apiutil.GetJSON(tests.TestDialClient, url, nil)
	re.NoError(err)
	regions := &response.RegionsInfo{}
	err = json.NewDecoder(resp.Body).Decode(regions)
	re.NoError(err)
	re.Equal(regionCount, regions.Count)
	resp.Body.Close()

	for b.Loop() {
		resp, err := apiutil.GetJSON(tests.TestDialClient, url, nil)
		re.NoError(err)
		resp.Body.Close()
	}
}

// BenchmarkTopRegionsByFlow compares the existing scan selector with indexed
// selection on the same immutable Region population. Setup is outside timing.
func BenchmarkTopRegionsByFlow(b *testing.B) {
	for _, count := range []int{10000, 100000, 1000000} {
		for _, active := range []bool{false, true} {
			b.Run(fmt.Sprintf("regions=%d/active=%t", count, active), func(b *testing.B) {
				regions := core.NewRegionsInfo()
				for i := range count {
					value := uint64(0)
					if active {
						value = uint64(i + 1)
					}
					regions.SetRegion(core.NewTestRegionInfo(uint64(i+1), 1,
						fmt.Appendf(nil, "%09d", i), fmt.Appendf(nil, "%09d", i+1),
						core.SetReadBytes(value), core.SetWrittenBytes(value),
						core.SetQueryStats(&pdpb.QueryStats{Get: value, Prewrite: value}),
					))
				}
				selectors := []struct {
					name          string
					selectRegions func() []*core.RegionInfo
				}{
					{"scan", func() []*core.RegionInfo {
						return api.TopNRegions(regions.GetRegions(), func(a, b *core.RegionInfo) bool {
							return a.GetBytesWritten() < b.GetBytesWritten()
						}, 16)
					}},
					{"indexed", func() []*core.RegionInfo {
						return regions.GetTopRegionsByFlow(core.RegionWriteBytes, 16)
					}},
				}
				for _, selector := range selectors {
					b.Run(selector.name, func(b *testing.B) {
						require.Len(b, selector.selectRegions(), 16)
						b.ReportAllocs()
						for b.Loop() {
							_ = selector.selectRegions()
						}
					})
				}
			})
		}
	}
}
