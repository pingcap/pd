// Copyright 2017 TiKV Project Authors.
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
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/codec"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/tests"
)

type operatorTestSuite struct {
	suite.Suite
	env *tests.SchedulingTestEnvironment
}

func TestOperatorTestSuite(t *testing.T) {
	suite.Run(t, new(operatorTestSuite))
}

func (suite *operatorTestSuite) SetupSuite() {
	suite.env = tests.NewSchedulingTestEnvironment(suite.T())
}

func (suite *operatorTestSuite) TearDownSuite() {
	suite.env.Cleanup()
}

func (suite *operatorTestSuite) SetupTest() {
	re := suite.Require()
	suite.env.RunFunc(func(cluster *tests.TestCluster) {
		pauseAllCheckers(re, cluster)
		stores := []*metapb.Store{
			{
				Id:        1,
				State:     metapb.StoreState_Up,
				NodeState: metapb.NodeState_Serving,
				Labels:    []*metapb.StoreLabel{{Key: "key", Value: "1"}},
			},
			{
				Id:        2,
				State:     metapb.StoreState_Up,
				NodeState: metapb.NodeState_Serving,
				Labels:    []*metapb.StoreLabel{{Key: "key", Value: "2"}},
			},
			{
				Id:        3,
				State:     metapb.StoreState_Up,
				NodeState: metapb.NodeState_Serving,
				Labels:    []*metapb.StoreLabel{{Key: "key", Value: "3"}},
			},
		}
		for _, store := range stores {
			tests.MustPutStore(re, cluster, store)
		}
	})
}

func (suite *operatorTestSuite) TearDownTest() {
	re := suite.Require()
	suite.env.Reset(re)
}

func (suite *operatorTestSuite) TestAddRemovePeer() {
	suite.env.RunTest(suite.checkAddRemovePeer)
}

func (suite *operatorTestSuite) checkAddRemovePeer(cluster *tests.TestCluster) {
	re := suite.Require()
	peer1 := &metapb.Peer{Id: 1, StoreId: 1}
	peer2 := &metapb.Peer{Id: 2, StoreId: 2}
	region := &metapb.Region{
		Id:    1,
		Peers: []*metapb.Peer{peer1, peer2},
		RegionEpoch: &metapb.RegionEpoch{
			ConfVer: 1,
			Version: 1,
		},
		StartKey: []byte("a"),
		EndKey:   []byte("b"),
	}
	regionInfo := core.NewRegionInfo(region, peer1)
	tests.MustPutRegionInfo(re, cluster, regionInfo)

	urlPrefix := fmt.Sprintf("%s/pd/api/v1", cluster.GetLeaderServer().GetAddr())
	regionURL := fmt.Sprintf("%s/operators/%d", urlPrefix, region.GetId())
	err := testutil.CheckGetJSON(tests.TestDialClient, regionURL, nil,
		testutil.StatusNotOK(re), testutil.StringContain(re, "operator not found"))
	re.NoError(err)
	recordURL := fmt.Sprintf("%s/operators/records?from=%s", urlPrefix, strconv.FormatInt(time.Now().Unix(), 10))
	err = testutil.CheckGetJSON(tests.TestDialClient, recordURL, nil,
		testutil.StatusNotOK(re), testutil.StringContain(re, "operator not found"))
	re.NoError(err)

	err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), []byte(`{"name":"add-peer", "region_id": 1, "store_id": 3}`), testutil.StatusOK(re))
	re.NoError(err)
	err = testutil.CheckGetJSON(tests.TestDialClient, regionURL, nil,
		testutil.StatusOK(re), testutil.StringContain(re, "add learner peer 1 on store 3"), testutil.StringContain(re, "RUNNING"))
	re.NoError(err)

	err = testutil.CheckDelete(tests.TestDialClient, regionURL, testutil.StatusOK(re))
	re.NoError(err)
	err = testutil.CheckGetJSON(tests.TestDialClient, recordURL, nil,
		testutil.StatusOK(re), testutil.StringContain(re, "admin-add-peer {add peer: store [3]}"))
	re.NoError(err)

	err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), []byte(`{"name":"remove-peer", "region_id": 1, "store_id": 2}`), testutil.StatusOK(re))
	re.NoError(err)
	err = testutil.CheckGetJSON(tests.TestDialClient, regionURL, nil,
		testutil.StatusOK(re), testutil.StringContain(re, "remove peer on store 2"), testutil.StringContain(re, "RUNNING"))
	re.NoError(err)

	err = testutil.CheckDelete(tests.TestDialClient, regionURL, testutil.StatusOK(re))
	re.NoError(err)
	err = testutil.CheckGetJSON(tests.TestDialClient, recordURL, nil,
		testutil.StatusOK(re), testutil.StringContain(re, "admin-remove-peer {rm peer: store [2]}"))
	re.NoError(err)

	tests.MustPutStore(re, cluster, &metapb.Store{
		Id:            4,
		State:         metapb.StoreState_Up,
		NodeState:     metapb.NodeState_Serving,
		LastHeartbeat: time.Now().UnixNano(),
	})
	err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), []byte(`{"name":"add-learner", "region_id": 1, "store_id": 4}`), testutil.StatusOK(re))
	re.NoError(err)
	err = testutil.CheckGetJSON(tests.TestDialClient, regionURL, nil,
		testutil.StatusOK(re), testutil.StringContain(re, "add learner peer 2 on store 4"))
	re.NoError(err)

	// Fail to add peer to tombstone store.
	err = cluster.GetLeaderServer().GetRaftCluster().RemoveStore(3, true)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), []byte(`{"name":"add-peer", "region_id": 1, "store_id": 3}`), testutil.StatusNotOK(re))
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), []byte(`{"name":"transfer-peer", "region_id": 1, "from_store_id": 1, "to_store_id": 3}`), testutil.StatusNotOK(re))
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), []byte(`{"name":"transfer-region", "region_id": 1, "to_store_ids": [1, 2, 3]}`), testutil.StatusNotOK(re))
	re.NoError(err)

	// A query starting after the existing records must return no operators.
	from := time.Now().Unix() + 1
	url := fmt.Sprintf("%s/operators/records?from=%s", urlPrefix, strconv.FormatInt(from, 10))
	err = testutil.CheckGetJSON(tests.TestDialClient, url, nil,
		testutil.StatusNotOK(re), testutil.StringContain(re, "operator not found"))
	re.NoError(err)
}

func (suite *operatorTestSuite) TestMergeRegionOperator() {
	suite.env.RunTest(suite.checkMergeRegionOperator)
}

func (suite *operatorTestSuite) checkMergeRegionOperator(cluster *tests.TestCluster) {
	re := suite.Require()
	r1 := core.NewTestRegionInfo(10, 1, []byte(""), []byte("b"),
		core.SetPeers([]*metapb.Peer{{Id: 11, StoreId: 1}, {Id: 12, StoreId: 2}, {Id: 13, StoreId: 3}}),
		core.SetWrittenBytes(1000), core.SetReadBytes(1000), core.SetRegionConfVer(1), core.SetRegionVersion(1))
	tests.MustPutRegionInfo(re, cluster, r1)
	r2 := core.NewTestRegionInfo(20, 1, []byte("b"), []byte("c"),
		core.SetPeers([]*metapb.Peer{{Id: 21, StoreId: 1}, {Id: 22, StoreId: 2}, {Id: 23, StoreId: 3}}),
		core.SetWrittenBytes(2000), core.SetReadBytes(0), core.SetRegionConfVer(2), core.SetRegionVersion(3))
	tests.MustPutRegionInfo(re, cluster, r2)
	r3 := core.NewTestRegionInfo(30, 1, []byte("c"), []byte(""),
		core.SetPeers([]*metapb.Peer{{Id: 31, StoreId: 1}, {Id: 32, StoreId: 2}, {Id: 33, StoreId: 3}}),
		core.SetWrittenBytes(500), core.SetReadBytes(800), core.SetRegionConfVer(3), core.SetRegionVersion(2))
	tests.MustPutRegionInfo(re, cluster, r3)

	urlPrefix := fmt.Sprintf("%s/pd/api/v1", cluster.GetLeaderServer().GetAddr())
	err := testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), []byte(`{"name":"merge-region", "source_region_id": 10, "target_region_id": 20}`), testutil.StatusOK(re))
	re.NoError(err)

	err = testutil.CheckDelete(tests.TestDialClient, fmt.Sprintf("%s/operators/%d", urlPrefix, 10), testutil.StatusOK(re))
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), []byte(`{"name":"merge-region", "source_region_id": 20, "target_region_id": 10}`), testutil.StatusOK(re))
	re.NoError(err)
	err = testutil.CheckDelete(tests.TestDialClient, fmt.Sprintf("%s/operators/%d", urlPrefix, 10), testutil.StatusOK(re))
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), []byte(`{"name":"merge-region", "source_region_id": 10, "target_region_id": 30}`),
		testutil.StatusNotOK(re), testutil.StringContain(re, "not adjacent"))
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), []byte(`{"name":"merge-region", "source_region_id": 30, "target_region_id": 10}`),
		testutil.StatusNotOK(re), testutil.StringContain(re, "not adjacent"))
	re.NoError(err)
}

func (suite *operatorTestSuite) TestAdminMergeKeyspaceBoundaries() {
	suite.env.RunTest(func(cluster *tests.TestCluster) {
		re := suite.Require()
		ctx := suite.T().Context()
		leader := cluster.GetLeaderServer()
		client := leader.GetServer().GetClient()
		var finder keyspace.BoundaryFinder = leader.GetRaftCluster()
		if scheduling := cluster.GetSchedulingPrimaryServer(); scheduling != nil {
			finder = scheduling.GetCluster()
		}

		const (
			knownID   uint32 = 7001
			unknownID uint32 = 7005
			insideID  uint32 = 7010
		)
		putMeta := func(id uint32, boundType string) {
			meta := &keyspacepb.KeyspaceMeta{
				Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id},
				Name:     fmt.Sprintf("merge-boundary-%d", id),
				Config:   map[string]string{keyspace.RegionBoundType: boundType},
			}
			value, err := meta.Marshal()
			re.NoError(err)
			_, err = client.Put(ctx, keypath.KeyspaceMetaPath(id), string(value))
			re.NoError(err)
		}
		// Use metadata only, so a compatibility label cannot mask a missing guard.
		putMeta(knownID, "txn")
		putMeta(insideID, "txn")
		_, err := client.Put(ctx, keypath.KeyspaceMetaPath(unknownID), "\xff")
		re.NoError(err)
		defer func() {
			for _, id := range []uint32{knownID, unknownID, insideID} {
				_, err := client.Delete(ctx, keypath.KeyspaceMetaPath(id))
				re.NoError(err)
			}
		}()
		ids := &keyspace.IDRange{Start: knownID, End: insideID}
		testutil.Eventually(re, func() bool {
			_, txnIDs, ready := finder.GetKeyspaceBoundaryIDs(nil, ids, 3, true)
			return ready && slices.Equal(txnIDs, []uint32{insideID, unknownID, knownID})
		})

		fence := func(id uint32) []byte { return keyspace.MakeRegionBound(id).TxnLeftBound }
		addRegion := func(id uint64, start, end []byte) {
			tests.MustPutRegion(re, cluster, id, 1, start, end,
				core.SetPeers([]*metapb.Peer{
					{Id: id, StoreId: 1}, {Id: id + 1000, StoreId: 2}, {Id: id + 2000, StoreId: 3},
				}))
		}
		// Each side of the rejected merges contains a complete keyspace, so
		// NextGen's structural rule alone would allow both of these merges.
		addRegion(100, fence(knownID), fence(knownID+1))
		addRegion(101, fence(knownID+1), fence(knownID+2))
		addRegion(102, fence(unknownID-1), fence(unknownID))
		addRegion(103, fence(unknownID), fence(unknownID+1))
		inside := codec.EncodeBytes(append(codec.MakeKeyspacePrefix(codec.TxnKeyspaceModePrefix, insideID), 'm'))
		addRegion(104, fence(insideID), inside)
		addRegion(105, inside, fence(insideID+1))

		url := fmt.Sprintf("%s/pd/api/v1/operators", leader.GetAddr())
		mergeBody := func(source, target uint64) []byte {
			return fmt.Appendf(nil, `{"name":"merge-region","source_region_id":%d,"target_region_id":%d}`, source, target)
		}
		checkMergeError := func(source, target uint64, message string) {
			suite.T().Helper()
			re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, mergeBody(source, target),
				testutil.Status(re, http.StatusInternalServerError),
				testutil.StringContain(re, "[PD:schedule:ErrMergeOperator]"),
				testutil.StringContain(re, message)))
		}
		for _, pair := range [][2]uint64{{100, 101}, {101, 100}, {102, 103}} {
			checkMergeError(pair[0], pair[1], "keyspace boundaries do not permit the merge")
		}

		invalidKey := keypath.KeyspaceMetaPrefix() + "invalid-id"
		defer func() {
			_, err := client.Delete(ctx, invalidKey)
			re.NoError(err)
		}()
		func() {
			const failSnapshot = "github.com/tikv/pd/pkg/keyspace/failBoundarySnapshotLoad"
			re.NoError(failpoint.Enable(failSnapshot, "return(true)"))
			defer func() { re.NoError(failpoint.Disable(failSnapshot)) }()

			// Trigger a reload and keep its snapshot unavailable. Leave the
			// noncanonical key in etcd to check that it does not block recovery.
			_, err := client.Put(ctx, invalidKey, "\xff")
			re.NoError(err)
			testutil.Eventually(re, func() bool {
				_, _, ready := finder.GetKeyspaceBoundaryIDs(nil, ids, 3, true)
				return !ready
			})
			checkMergeError(100, 101, "keyspace boundary metadata is unavailable, retry later")
			re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, mergeBody(104, 105), testutil.StatusOK(re)))
			re.NoError(testutil.CheckDelete(tests.TestDialClient, url+"/104", testutil.StatusOK(re)))
		}()

		// Repairing the metadata as raw keeps its guard in raw mode only.
		putMeta(unknownID, "raw")
		testutil.Eventually(re, func() bool {
			rawIDs, txnIDs, ready := finder.GetKeyspaceBoundaryIDs(ids, ids, 3, true)
			return ready && slices.Equal(rawIDs, []uint32{unknownID}) &&
				slices.Equal(txnIDs, []uint32{insideID, knownID})
		})
		re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, mergeBody(102, 103), testutil.StatusOK(re)))
		re.NoError(testutil.CheckDelete(tests.TestDialClient, url+"/102", testutil.StatusOK(re)))
	})
}

func (suite *operatorTestSuite) TestTransferRegionWithPlacementRule() {
	suite.env.RunTest(suite.checkTransferRegionWithPlacementRule)
}

func (suite *operatorTestSuite) checkTransferRegionWithPlacementRule(cluster *tests.TestCluster) {
	re := suite.Require()
	peer1 := &metapb.Peer{Id: 1, StoreId: 1}
	peer2 := &metapb.Peer{Id: 2, StoreId: 2}

	region := &metapb.Region{
		Id:    1,
		Peers: []*metapb.Peer{peer1, peer2},
		RegionEpoch: &metapb.RegionEpoch{
			ConfVer: 1,
			Version: 1,
		},
		StartKey: []byte("a"),
		EndKey:   []byte("b"),
	}
	tests.MustPutRegionInfo(re, cluster, core.NewRegionInfo(region, peer1))

	urlPrefix := fmt.Sprintf("%s/pd/api/v1", cluster.GetLeaderServer().GetAddr())
	operatorURL := fmt.Sprintf("%s/operators/%d", urlPrefix, region.GetId())
	err := testutil.CheckGetJSON(tests.TestDialClient, operatorURL, nil,
		testutil.StatusNotOK(re), testutil.StringContain(re, "operator not found"))
	re.NoError(err)
	convertStepsToStr := func(steps []string) string {
		stepStrs := make([]string, len(steps))
		for i := range steps {
			stepStrs[i] = fmt.Sprintf("%d:{%s}", i, steps[i])
		}
		return strings.Join(stepStrs, ", ")
	}
	testCases := []struct {
		name                string
		placementRuleEnable bool
		rules               []*placement.Rule
		input               []byte
		expectedError       error
		expectSteps         string
	}{
		{
			name:                "placement rule disable without peer role",
			placementRuleEnable: false,
			input:               []byte(`{"name":"transfer-region", "region_id": 1, "to_store_ids": [2, 3]}`),
			expectedError:       nil,
			expectSteps: convertStepsToStr([]string{
				operator.AddLearner{ToStore: 3, PeerID: 1}.String(),
				operator.PromoteLearner{ToStore: 3, PeerID: 1}.String(),
				operator.TransferLeader{FromStore: 1, ToStore: 2}.String(),
				operator.RemovePeer{FromStore: 1, PeerID: 1}.String(),
			}),
		},
		{
			name:                "placement rule disable with peer role",
			placementRuleEnable: false,
			input:               []byte(`{"name":"transfer-region", "region_id": 1, "to_store_ids": [2, 3], "peer_roles":["follower", "leader"]}`),
			expectedError:       nil,
			expectSteps: convertStepsToStr([]string{
				operator.AddLearner{ToStore: 3, PeerID: 2}.String(),
				operator.PromoteLearner{ToStore: 3, PeerID: 2}.String(),
				operator.TransferLeader{FromStore: 1, ToStore: 2}.String(),
				operator.RemovePeer{FromStore: 1, PeerID: 2}.String(),
				operator.TransferLeader{FromStore: 2, ToStore: 3}.String(),
			}),
		},
		{
			name:                "default placement rule without peer role",
			placementRuleEnable: true,
			input:               []byte(`{"name":"transfer-region", "region_id": 1, "to_store_ids": [2, 3]}`),
			expectedError:       errors.New("transfer region without peer role is not supported when placement rules enabled"),
			expectSteps:         "",
		},
		{
			name:                "default placement rule with peer role",
			placementRuleEnable: true,
			input:               []byte(`{"name":"transfer-region", "region_id": 1, "to_store_ids": [2, 3], "peer_roles":["follower", "leader"]}`),
			expectSteps: convertStepsToStr([]string{
				operator.AddLearner{ToStore: 3, PeerID: 3}.String(),
				operator.PromoteLearner{ToStore: 3, PeerID: 3}.String(),
				operator.TransferLeader{FromStore: 1, ToStore: 2}.String(),
				operator.RemovePeer{FromStore: 1, PeerID: 1}.String(),
				operator.TransferLeader{FromStore: 2, ToStore: 3}.String(),
			}),
		},
		{
			name:                "default placement rule with invalid input",
			placementRuleEnable: true,
			input:               []byte(`{"name":"transfer-region", "region_id": 1, "to_store_ids": [2, 3], "peer_roles":["leader"]}`),
			expectedError:       errors.New("transfer region without peer role is not supported when placement rules enabled"),
			expectSteps:         "",
		},
		{
			name:                "customized placement rule with invalid peer role",
			placementRuleEnable: true,
			rules: []*placement.Rule{
				{
					GroupID:  "pd1",
					ID:       "test1",
					Index:    1,
					Override: true,
					Role:     placement.Leader,
					Count:    1,
					LabelConstraints: []placement.LabelConstraint{
						{
							Key:    "key",
							Op:     placement.In,
							Values: []string{"3"},
						},
					},
				},
			},
			input:         []byte(`{"name":"transfer-region", "region_id": 1, "to_store_ids": [2, 3], "peer_roles":["leader", "follower"]}`),
			expectedError: errors.New("cannot create operator"),
			expectSteps:   "",
		},
		{
			name:                "customized placement rule with valid peer role1",
			placementRuleEnable: true,
			rules: []*placement.Rule{
				{
					GroupID:  "pd1",
					ID:       "test1",
					Index:    1,
					Override: true,
					Role:     placement.Leader,
					Count:    1,
					LabelConstraints: []placement.LabelConstraint{
						{
							Key:    "key",
							Op:     placement.In,
							Values: []string{"3"},
						},
					},
				},
			},
			input:         []byte(`{"name":"transfer-region", "region_id": 1, "to_store_ids": [2, 3], "peer_roles":["follower", "leader"]}`),
			expectedError: nil,
			expectSteps: convertStepsToStr([]string{
				operator.AddLearner{ToStore: 3, PeerID: 5}.String(),
				operator.PromoteLearner{ToStore: 3, PeerID: 5}.String(),
				operator.TransferLeader{FromStore: 1, ToStore: 3}.String(),
				operator.RemovePeer{FromStore: 1, PeerID: 1}.String(),
			}),
		},
		{
			name:                "customized placement rule with valid peer role2",
			placementRuleEnable: true,
			rules: []*placement.Rule{
				{
					GroupID: "pd1",
					ID:      "test1",
					Role:    placement.Voter,
					Count:   1,
					LabelConstraints: []placement.LabelConstraint{
						{
							Key:    "key",
							Op:     placement.In,
							Values: []string{"1", "2"},
						},
					},
				},
				{
					GroupID: "pd1",
					ID:      "test2",
					Role:    placement.Follower,
					Count:   1,
					LabelConstraints: []placement.LabelConstraint{
						{
							Key:    "key",
							Op:     placement.In,
							Values: []string{"3"},
						},
					},
				},
			},
			input:         []byte(`{"name":"transfer-region", "region_id": 1, "to_store_ids": [2, 3], "peer_roles":["leader", "follower"]}`),
			expectedError: nil,
			expectSteps: convertStepsToStr([]string{
				operator.AddLearner{ToStore: 3, PeerID: 6}.String(),
				operator.PromoteLearner{ToStore: 3, PeerID: 6}.String(),
				operator.TransferLeader{FromStore: 1, ToStore: 2}.String(),
				operator.RemovePeer{FromStore: 1, PeerID: 1}.String(),
			}),
		},
	}
	configURL := fmt.Sprintf("%s/config", urlPrefix)
	for _, testCase := range testCases {
		suite.T().Log(testCase.name)
		data := make(map[string]any)
		if testCase.placementRuleEnable {
			data["enable-placement-rules"] = "true"
		} else {
			data["enable-placement-rules"] = "false"
		}
		reqData, e := json.Marshal(data)
		re.NoError(e)
		err := testutil.CheckPostJSON(tests.TestDialClient, configURL, reqData, testutil.StatusOK(re))
		re.NoError(err)
		// Wait for the leader server to update the config
		testutil.Eventually(re, func() bool {
			return cluster.GetLeaderServer().GetRaftCluster().GetCheckerConfig().IsPlacementRulesEnabled() == testCase.placementRuleEnable
		})
		if sche := cluster.GetSchedulingPrimaryServer(); sche != nil {
			// wait for the scheduling server to update the config
			testutil.Eventually(re, func() bool {
				return sche.GetCluster().GetCheckerConfig().IsPlacementRulesEnabled() == testCase.placementRuleEnable
			})
		}

		if testCase.placementRuleEnable && len(testCase.rules) > 0 {
			// add customized rule
			bundles := placement.GroupBundle{
				ID:    testCase.rules[0].GroupID, // suppose the group id is the same in all rules
				Rules: testCase.rules,
			}
			data, err := json.Marshal([]placement.GroupBundle{bundles})
			re.NoError(err)
			ruleURL := fmt.Sprintf("%s/config/placement-rule", urlPrefix)
			err = testutil.CheckPostJSON(tests.TestDialClient, ruleURL, data, testutil.StatusOK(re))
			re.NoError(err)
		}
		if testCase.expectedError == nil {
			err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), testCase.input, testutil.StatusOK(re))
		} else {
			err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), testCase.input,
				testutil.StatusNotOK(re), testutil.StringContain(re, testCase.expectedError.Error()))
		}
		re.NoError(err)
		if len(testCase.expectSteps) > 0 {
			err = testutil.CheckGetJSON(tests.TestDialClient, operatorURL, nil,
				testutil.StatusOK(re), testutil.StringContain(re, testCase.expectSteps))
			re.NoError(err)
			err = testutil.CheckDelete(tests.TestDialClient, operatorURL, testutil.StatusOK(re))
		} else {
			err = testutil.CheckDelete(tests.TestDialClient, operatorURL, testutil.StatusNotOK(re))
		}
		re.NoError(err)
	}
}

func (suite *operatorTestSuite) TestGetOperatorsAsObject() {
	suite.env.RunTest(suite.checkGetOperatorsAsObject)
}

func (suite *operatorTestSuite) checkGetOperatorsAsObject(cluster *tests.TestCluster) {
	re := suite.Require()
	r1 := core.NewTestRegionInfo(10, 1, []byte(""), []byte("b"),
		core.SetPeers([]*metapb.Peer{{Id: 11, StoreId: 1}, {Id: 12, StoreId: 2}, {Id: 13, StoreId: 3}}),
		core.SetWrittenBytes(1000), core.SetReadBytes(1000), core.SetRegionConfVer(1), core.SetRegionVersion(1))
	tests.MustPutRegionInfo(re, cluster, r1)
	r2 := core.NewTestRegionInfo(20, 1, []byte("b"), []byte("c"),
		core.SetPeers([]*metapb.Peer{{Id: 21, StoreId: 1}, {Id: 22, StoreId: 2}, {Id: 23, StoreId: 3}}),
		core.SetWrittenBytes(2000), core.SetReadBytes(0), core.SetRegionConfVer(2), core.SetRegionVersion(3))
	tests.MustPutRegionInfo(re, cluster, r2)
	r3 := core.NewTestRegionInfo(30, 1, []byte("c"), []byte(""),
		core.SetPeers([]*metapb.Peer{{Id: 31, StoreId: 1}, {Id: 32, StoreId: 2}, {Id: 33, StoreId: 3}}),
		core.SetWrittenBytes(500), core.SetReadBytes(800), core.SetRegionConfVer(3), core.SetRegionVersion(2))
	tests.MustPutRegionInfo(re, cluster, r3)

	urlPrefix := fmt.Sprintf("%s/pd/api/v1", cluster.GetLeaderServer().GetAddr())
	objURL := fmt.Sprintf("%s/operators?object=1", urlPrefix)
	resp := make([]operator.OpObject, 0)

	// No operator.
	err := testutil.ReadGetJSON(re, tests.TestDialClient, objURL, &resp)
	re.NoError(err)
	re.Empty(resp)

	// Merge operator.
	err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), []byte(`{"name":"merge-region", "source_region_id": 10, "target_region_id": 20}`), testutil.StatusOK(re))
	re.NoError(err)
	err = testutil.ReadGetJSON(re, tests.TestDialClient, objURL, &resp)
	re.NoError(err)
	re.Len(resp, 2)
	less := func(i, j int) bool {
		return resp[i].RegionID < resp[j].RegionID
	}
	sort.Slice(resp, less)
	re.Equal(uint64(10), resp[0].RegionID)
	re.Equal("admin-merge-region", resp[0].Desc)
	re.Equal("merge: region 10 to 20", resp[0].Brief)
	re.Equal("10m0s", resp[0].Timeout)
	re.Equal(&metapb.RegionEpoch{
		ConfVer: 1,
		Version: 1,
	}, resp[0].RegionEpoch)
	re.Equal(operator.OpAdmin, resp[0].Kind)
	re.Truef(resp[0].Status == operator.CREATED || resp[0].Status == operator.STARTED, "unexpected status %s", resp[0].Status)
	re.Equal(uint64(20), resp[1].RegionID)
	re.Equal("admin-merge-region", resp[1].Desc)

	// Add peer operator.
	peer1 := &metapb.Peer{Id: 100, StoreId: 1}
	peer2 := &metapb.Peer{Id: 200, StoreId: 2}
	region := &metapb.Region{
		Id:    40,
		Peers: []*metapb.Peer{peer1, peer2},
		RegionEpoch: &metapb.RegionEpoch{
			ConfVer: 1,
			Version: 1,
		},
		StartKey: []byte("d"),
		EndKey:   []byte(""),
	}
	regionInfo := core.NewRegionInfo(region, peer1)
	tests.MustPutRegionInfo(re, cluster, regionInfo)
	err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), []byte(`{"name":"add-peer", "region_id": 40, "store_id": 3}`), testutil.StatusOK(re))
	re.NoError(err)
	err = testutil.ReadGetJSON(re, tests.TestDialClient, objURL, &resp)
	re.NoError(err)
	re.Len(resp, 3)
	sort.Slice(resp, less)
	re.Equal(uint64(40), resp[2].RegionID)
	re.Equal("admin-add-peer", resp[2].Desc)
}

func (suite *operatorTestSuite) TestRemoveOperators() {
	suite.env.RunTest(suite.checkRemoveOperators)
}

func (suite *operatorTestSuite) checkRemoveOperators(cluster *tests.TestCluster) {
	re := suite.Require()

	r1 := core.NewTestRegionInfo(10, 1, []byte(""), []byte("b"),
		core.SetPeers([]*metapb.Peer{{Id: 11, StoreId: 1}, {Id: 12, StoreId: 2}, {Id: 13, StoreId: 3}}),
		core.SetWrittenBytes(1000), core.SetReadBytes(1000), core.SetRegionConfVer(1), core.SetRegionVersion(1))
	tests.MustPutRegionInfo(re, cluster, r1)
	r2 := core.NewTestRegionInfo(20, 1, []byte("b"), []byte("c"),
		core.SetPeers([]*metapb.Peer{{Id: 21, StoreId: 1}, {Id: 22, StoreId: 2}, {Id: 23, StoreId: 3}}),
		core.SetWrittenBytes(2000), core.SetReadBytes(0), core.SetRegionConfVer(2), core.SetRegionVersion(3))
	tests.MustPutRegionInfo(re, cluster, r2)
	r3 := core.NewTestRegionInfo(30, 1, []byte("c"), []byte(""),
		core.SetPeers([]*metapb.Peer{{Id: 31, StoreId: 1}, {Id: 32, StoreId: 2}, {Id: 33, StoreId: 3}}),
		core.SetWrittenBytes(500), core.SetReadBytes(800), core.SetRegionConfVer(3), core.SetRegionVersion(2))
	tests.MustPutRegionInfo(re, cluster, r3)

	urlPrefix := fmt.Sprintf("%s/pd/api/v1", cluster.GetLeaderServer().GetAddr())
	err := testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), []byte(`{"name":"merge-region", "source_region_id": 10, "target_region_id": 20}`), testutil.StatusOK(re))
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, fmt.Sprintf("%s/operators", urlPrefix), []byte(`{"name":"remove-peer", "region_id": 30, "store_id": 3}`), testutil.StatusOK(re))
	re.NoError(err)
	url := fmt.Sprintf("%s/operators", urlPrefix)
	err = testutil.CheckGetJSON(tests.TestDialClient, url, nil, testutil.StatusOK(re), testutil.StringContain(re, "merge: region 10 to 20"), testutil.StringContain(re, "rm peer: store [3]"))
	re.NoError(err)
	err = testutil.CheckDelete(tests.TestDialClient, url, testutil.StatusOK(re))
	re.NoError(err)
	err = testutil.CheckGetJSON(tests.TestDialClient, url, nil, testutil.StatusOK(re), testutil.StringNotContain(re, "merge: region 10 to 20"), testutil.StringNotContain(re, "rm peer: store [3]"))
	re.NoError(err)
}
