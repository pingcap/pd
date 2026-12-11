// Copyright 2019 TiKV Project Authors.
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

package checker

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/cache"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/utils/operatorutil"
	"github.com/tikv/pd/pkg/versioninfo"
)

func TestRuleCheckerTestSuite(t *testing.T) {
	suite.Run(t, new(ruleCheckerTestSuite))
	suite.Run(t, new(ruleCheckerTestAdvancedSuite))
}

type ruleCheckerTestSuite struct {
	suite.Suite
	cluster     *mockcluster.Cluster
	ruleManager *placement.RuleManager
	rc          *RuleChecker
	ctx         context.Context
	cancel      context.CancelFunc
}

func (suite *ruleCheckerTestSuite) SetupTest() {
	cfg := mockconfig.NewTestOptions()
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	suite.cluster = mockcluster.NewCluster(suite.ctx, cfg)
	suite.cluster.SetClusterVersion(versioninfo.MinSupportedVersion(versioninfo.SwitchWitness))
	suite.cluster.SetEnablePlacementRules(true)
	suite.cluster.SetEnableWitness(true)
	suite.cluster.SetEnableUseJointConsensus(false)
	suite.ruleManager = suite.cluster.RuleManager
	suite.rc = NewRuleChecker(suite.ctx, suite.cluster, suite.ruleManager, cache.NewIDTTL(suite.ctx, time.Minute, 3*time.Minute))
}

func (suite *ruleCheckerTestSuite) TearDownTest() {
	suite.cancel()
}

func (suite *ruleCheckerTestSuite) TestAddRulePeer() {
	re := suite.Require()
	suite.cluster.AddLeaderStore(1, 1)
	suite.cluster.AddLeaderStore(2, 1)
	suite.cluster.AddLeaderStore(3, 1)
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc())
	re.Equal(constant.High, op.GetPriorityLevel())
	re.Equal(uint64(3), op.Step(0).(operator.AddLearner).ToStore)
}

func (suite *ruleCheckerTestSuite) TestAddRulePeerWithIsolationLevel() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1", "rack": "r1", "host": "h1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z1", "rack": "r1", "host": "h2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z1", "rack": "r2", "host": "h1"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"zone": "z1", "rack": "r3", "host": "h1"})
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2)
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID:        placement.DefaultGroupID,
		ID:             "test",
		Index:          100,
		Override:       true,
		Role:           placement.Voter,
		Count:          3,
		LocationLabels: []string{"zone", "rack", "host"},
		IsolationLevel: "zone",
	})
	re.NoError(err)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.Nil(op)
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 3)
	err = suite.ruleManager.SetRule(&placement.Rule{
		GroupID:        placement.DefaultGroupID,
		ID:             "test",
		Index:          100,
		Override:       true,
		Role:           placement.Voter,
		Count:          3,
		LocationLabels: []string{"zone", "rack", "host"},
		IsolationLevel: "rack",
	})
	re.NoError(err)
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc())
	re.Equal(uint64(4), op.Step(0).(operator.AddLearner).ToStore)
}

func (suite *ruleCheckerTestSuite) TestAddRulePeerWithIsolationLevelCaseInsensitive() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "Z1", "host": "h1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z2", "host": "h2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z1", "host": "h3"})
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2)
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID:        placement.DefaultGroupID,
		ID:             "test",
		Index:          100,
		Override:       true,
		Role:           placement.Voter,
		Count:          3,
		LocationLabels: []string{"zone", "host"},
		IsolationLevel: "zone",
	})
	re.NoError(err)
	// Store 3 is in the same zone as store 1, so no store satisfies zone isolation.
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.Nil(op)
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"zone": "z3", "host": "h4"})
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc())
	re.Equal(uint64(4), op.Step(0).(operator.AddLearner).ToStore)
}

func TestReplaceDownPeerWithIsolationLevel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		suite := new(ruleCheckerTestSuite)
		suite.SetT(t)
		suite.SetupTest()
		defer suite.TearDownTest()

		re := suite.Require()
		suite.cluster.SetMaxStoreDownTime(100 * time.Millisecond)
		suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1", "host": "h1"})
		suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z1", "host": "h2"})
		suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z2", "host": "h3"})
		suite.cluster.AddLabelsStore(4, 1, map[string]string{"zone": "z2", "host": "h4"})
		suite.cluster.AddLabelsStore(5, 1, map[string]string{"zone": "z3", "host": "h5"})
		suite.cluster.AddLabelsStore(6, 1, map[string]string{"zone": "z3", "host": "h6"})
		suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 3, 5)
		err := suite.ruleManager.SetRule(&placement.Rule{
			GroupID:        placement.DefaultGroupID,
			ID:             "test",
			Index:          100,
			Override:       true,
			Role:           placement.Voter,
			Count:          3,
			LocationLabels: []string{"zone", "host"},
			IsolationLevel: "zone",
		})
		re.NoError(err)
		err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, placement.DefaultRuleID)
		re.NoError(err)
		op := suite.rc.Check(suite.cluster.GetRegion(1))
		re.Nil(op)
		region := suite.cluster.GetRegion(1)
		downPeer := []*pdpb.PeerStats{
			{Peer: region.GetStorePeer(5), DownSeconds: 6000},
		}
		region = region.Clone(core.WithDownPeers(downPeer))
		suite.cluster.PutRegion(region)
		suite.cluster.SetStoreDown(5)
		suite.cluster.SetStoreDown(6)
		synctest.Sleep(200 * time.Millisecond)
		op = suite.rc.Check(suite.cluster.GetRegion(1))
		re.Nil(op)
	})
}

func (suite *ruleCheckerTestSuite) TestFixPeer() {
	re := suite.Require()
	suite.cluster.AddLeaderStore(1, 1)
	suite.cluster.AddLeaderStore(2, 1)
	suite.cluster.AddLeaderStore(3, 1)
	suite.cluster.AddLeaderStore(4, 1)
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2, 3)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.Nil(op)
	suite.cluster.SetStoreDown(2)
	r := suite.cluster.GetRegion(1)
	r = r.Clone(core.WithDownPeers([]*pdpb.PeerStats{{Peer: r.GetStorePeer(2), DownSeconds: 60000}}))
	op = suite.rc.Check(r)
	re.NotNil(op)
	re.Equal("fast-replace-rule-down-peer", op.Desc())
	re.Equal(constant.Urgent, op.GetPriorityLevel())
	var add operator.AddLearner
	re.IsType(add, op.Step(0))
	suite.cluster.SetStoreUp(2)
	suite.cluster.SetStoreOffline(2)
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("replace-rule-offline-peer", op.Desc())
	re.Equal(constant.High, op.GetPriorityLevel())
	re.IsType(add, op.Step(0))

	suite.cluster.SetStoreUp(2)
	// leader store offline
	suite.cluster.SetStoreOffline(1)
	r1 := suite.cluster.GetRegion(1)
	nr1 := r1.Clone(core.WithPendingPeers([]*metapb.Peer{r1.GetStorePeer(3)}))
	suite.cluster.PutRegion(nr1)
	hasTransferLeader := false
	for range 100 {
		op = suite.rc.Check(suite.cluster.GetRegion(1))
		re.NotNil(op)
		if step, ok := op.Step(0).(operator.TransferLeader); ok {
			re.Equal(uint64(1), step.FromStore)
			re.NotEqual(uint64(3), step.ToStore)
			hasTransferLeader = true
		}
	}
	re.True(hasTransferLeader)
}

func (suite *ruleCheckerTestSuite) TestFixOrphanPeers() {
	re := suite.Require()
	suite.cluster.AddLeaderStore(1, 1)
	suite.cluster.AddLeaderStore(2, 1)
	suite.cluster.AddLeaderStore(3, 1)
	suite.cluster.AddLeaderStore(4, 1)
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2, 3, 4)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("remove-orphan-peer", op.Desc())
	re.Equal(uint64(4), op.Step(0).(operator.RemovePeer).FromStore)
}

func (suite *ruleCheckerTestSuite) TestFixManyMisplacedLearners() {
	re := suite.Require()
	const peerCount = 36
	var learners []uint64
	for id := uint64(1); id <= peerCount; id++ {
		labels := map[string]string{
			"zone": fmt.Sprintf("z%d", (id-1)%3),
			"host": strconv.FormatUint(id, 10),
		}
		if id >= 4 && id <= 6 {
			labels["engine"] = "tiflash"
		}
		suite.cluster.AddLabelsStore(id, 1, labels)
		if id > 3 {
			learners = append(learners, id)
		}
	}
	re.NoError(suite.ruleManager.SetRule(&placement.Rule{
		GroupID:        placement.DefaultGroupID,
		ID:             placement.DefaultRuleID,
		Role:           placement.Voter,
		Count:          3,
		LocationLabels: []string{"zone", "host"},
	}))
	re.NoError(suite.ruleManager.SetRule(&placement.Rule{
		GroupID: "tiflash",
		ID:      "learner",
		Role:    placement.Learner,
		Count:   3,
		LabelConstraints: []placement.LabelConstraint{
			{Key: "engine", Op: placement.In, Values: []string{"tiflash"}},
		},
		LocationLabels: []string{"zone", "host"},
	}))
	// Model the redundant TiKV learners left by #6662. Distinct hosts keep the
	// candidates from being pruned as equivalent during placement fitting.
	region := suite.cluster.AddRegionWithLearner(1, 1, []uint64{2, 3}, learners)
	re.Len(region.GetPeers(), peerCount)
	retainedPeers := make([]*metapb.Peer, 0, 6)
	for id := uint64(1); id <= 6; id++ {
		retainedPeers = append(retainedPeers, region.GetStorePeer(id))
	}
	leader := region.GetLeader()
	for remaining := peerCount; remaining > len(retainedPeers); remaining-- {
		op := suite.rc.Check(region)
		re.NotNil(op)
		re.Equal("remove-orphan-peer", op.Desc())
		re.Equal(1, op.Len())
		var remove operator.RemovePeer
		re.IsType(remove, op.Step(0))
		remove = op.Step(0).(operator.RemovePeer)
		re.Greater(remove.FromStore, uint64(6))
		re.NotNil(region.GetStorePeer(remove.FromStore))
		region = region.Clone(core.WithRemoveStorePeer(remove.FromStore), core.WithIncConfVer())
		suite.cluster.PutRegion(region)
		re.Len(region.GetPeers(), remaining-1)
		for _, peer := range retainedPeers {
			re.Equal(peer, region.GetStorePeer(peer.GetStoreId()))
		}
		re.Equal(leader, region.GetLeader())
	}
	re.ElementsMatch(retainedPeers, region.GetPeers())
	re.Nil(suite.rc.Check(region))
}

func (suite *ruleCheckerTestSuite) TestFixToManyOrphanPeers() {
	re := suite.Require()
	suite.cluster.AddLeaderStore(1, 1)
	suite.cluster.AddLeaderStore(2, 1)
	suite.cluster.AddLeaderStore(3, 1)
	suite.cluster.AddLeaderStore(4, 1)
	suite.cluster.AddLeaderStore(5, 1)
	suite.cluster.AddLeaderStore(6, 1)
	suite.cluster.AddRegionWithLearner(1, 1, []uint64{2, 3}, []uint64{4, 5, 6})
	// Case1:
	// store 4, 5, 6 are orphan peers, and peer on store 3 is pending and down peer.
	region := suite.cluster.GetRegion(1)
	region = region.Clone(
		core.WithDownPeers([]*pdpb.PeerStats{{Peer: region.GetStorePeer(3), DownSeconds: 60000}}),
		core.WithPendingPeers([]*metapb.Peer{region.GetStorePeer(3)}))
	suite.cluster.PutRegion(region)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("remove-orphan-peer", op.Desc())
	re.Equal(uint64(5), op.Step(0).(operator.RemovePeer).FromStore)
	// Case2:
	// store 4, 5, 6 are orphan peers, and peer on store 3 is down peer. and peer on store 4, 5 are pending.
	region = suite.cluster.GetRegion(1)
	region = region.Clone(
		core.WithDownPeers([]*pdpb.PeerStats{{Peer: region.GetStorePeer(3), DownSeconds: 60000}}),
		core.WithPendingPeers([]*metapb.Peer{region.GetStorePeer(4), region.GetStorePeer(5)}))
	suite.cluster.PutRegion(region)
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("remove-unhealthy-orphan-peer", op.Desc())
	re.Equal(uint64(4), op.Step(0).(operator.RemovePeer).FromStore)
	// Case3:
	// store 4, 5, 6 are orphan peers, and peer on one of stores is disconnect peer
	// we should remove disconnect peer first.
	for i := uint64(4); i <= 6; i++ {
		region = suite.cluster.GetRegion(1)
		suite.cluster.SetStoreDisconnect(i)
		region = region.Clone(
			core.WithDownPeers([]*pdpb.PeerStats{{Peer: region.GetStorePeer(3), DownSeconds: 60000}}),
			core.WithPendingPeers([]*metapb.Peer{region.GetStorePeer(3)}))
		suite.cluster.PutRegion(region)
		op = suite.rc.Check(suite.cluster.GetRegion(1))
		re.NotNil(op)
		re.Equal("remove-orphan-peer", op.Desc())
		re.Equal(i, op.Step(0).(operator.RemovePeer).FromStore)
		suite.cluster.SetStoreUp(i)
	}
	// Case4:
	// store 4, 5, 6 are orphan peers, and peer on two of stores is disconnect peer
	// we should remove disconnect peer first.
	for i := uint64(4); i <= 6; i++ {
		region = suite.cluster.GetRegion(1)
		suite.cluster.SetStoreDisconnect(4)
		suite.cluster.SetStoreDisconnect(5)
		suite.cluster.SetStoreDisconnect(6)
		suite.cluster.SetStoreUp(i)
		region = region.Clone(
			core.WithDownPeers([]*pdpb.PeerStats{{Peer: region.GetStorePeer(3), DownSeconds: 60000}}),
			core.WithPendingPeers([]*metapb.Peer{region.GetStorePeer(3)}))
		suite.cluster.PutRegion(region)
		op = suite.rc.Check(suite.cluster.GetRegion(1))
		re.NotNil(op)
		re.Equal("remove-orphan-peer", op.Desc())
		removedPeerStoreID := op.Step(0).(operator.RemovePeer).FromStore
		re.NotEqual(i, removedPeerStoreID)
		region = suite.cluster.GetRegion(1)
		newRegion := region.Clone(core.WithRemoveStorePeer(removedPeerStoreID))
		suite.cluster.PutRegion(newRegion)
		op = suite.rc.Check(suite.cluster.GetRegion(1))
		re.NotNil(op)
		re.Equal("remove-orphan-peer", op.Desc())
		removedPeerStoreID = op.Step(0).(operator.RemovePeer).FromStore
		re.NotEqual(i, removedPeerStoreID)
		suite.cluster.PutRegion(region)
	}
}

func (suite *ruleCheckerTestSuite) TestFixToManyOrphanPeers2() {
	re := suite.Require()
	suite.cluster.AddLeaderStore(1, 1)
	suite.cluster.AddLeaderStore(2, 1)
	suite.cluster.AddLeaderStore(3, 1)
	suite.cluster.AddLeaderStore(4, 1)
	suite.cluster.AddLeaderStore(5, 1)
	suite.cluster.AddRegionWithLearner(1, 1, []uint64{2, 3}, []uint64{4, 5})

	// Case1:
	// store 4, 5 are orphan peers, and peer on one of stores is disconnect peer
	// we should remove disconnect peer first.
	for i := uint64(4); i <= 5; i++ {
		region := suite.cluster.GetRegion(1)
		suite.cluster.SetStoreDisconnect(i)
		region = region.Clone(
			core.WithDownPeers([]*pdpb.PeerStats{{Peer: region.GetStorePeer(3), DownSeconds: 60000}}),
			core.WithPendingPeers([]*metapb.Peer{region.GetStorePeer(3)}))
		suite.cluster.PutRegion(region)
		op := suite.rc.Check(suite.cluster.GetRegion(1))
		re.NotNil(op)
		re.Equal("remove-orphan-peer", op.Desc())
		re.Equal(i, op.Step(0).(operator.RemovePeer).FromStore)
		suite.cluster.SetStoreUp(i)
	}

	// Case2:
	// store 4, 5 are orphan peers, and they are disconnect peers
	// we should remove the peer on disconnect stores at least.
	region := suite.cluster.GetRegion(1)
	suite.cluster.SetStoreDisconnect(4)
	suite.cluster.SetStoreDisconnect(5)
	region = region.Clone(
		core.WithDownPeers([]*pdpb.PeerStats{{Peer: region.GetStorePeer(3), DownSeconds: 60000}}),
		core.WithPendingPeers([]*metapb.Peer{region.GetStorePeer(3)}))
	suite.cluster.PutRegion(region)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("remove-orphan-peer", op.Desc())
	re.Equal(uint64(4), op.Step(0).(operator.RemovePeer).FromStore)
}

func (suite *ruleCheckerTestSuite) TestFixOrphanPeers2() {
	re := suite.Require()
	// check orphan peers can only be handled when all rules are satisfied.
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"foo": "bar"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"foo": "bar"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"foo": "baz"})
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 3)
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID:  placement.DefaultGroupID,
		ID:       "r1",
		Index:    100,
		Override: true,
		Role:     placement.Voter,
		Count:    2,
		LabelConstraints: []placement.LabelConstraint{
			{Key: "foo", Op: "in", Values: []string{"baz"}},
		},
	})
	re.NoError(err)
	suite.cluster.SetStoreDown(2)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.Nil(op)
}

func (suite *ruleCheckerTestSuite) TestFixRole() {
	re := suite.Require()
	suite.cluster.AddLeaderStore(1, 1)
	suite.cluster.AddLeaderStore(2, 1)
	suite.cluster.AddLeaderStore(3, 1)
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 2, 1, 3)
	r := suite.cluster.GetRegion(1)
	p := r.GetStorePeer(1)
	p.Role = metapb.PeerRole_Learner
	r = r.Clone(core.WithLearners([]*metapb.Peer{p}))
	op := suite.rc.Check(r)
	re.NotNil(op)
	re.Equal("fix-peer-role", op.Desc())
	re.Equal(uint64(1), op.Step(0).(operator.PromoteLearner).ToStore)
}

func (suite *ruleCheckerTestSuite) TestFixRoleLeader() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"role": "follower"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"role": "follower"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"role": "voter"})
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2, 3)
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID:  placement.DefaultGroupID,
		ID:       "r1",
		Index:    100,
		Override: true,
		Role:     placement.Voter,
		Count:    1,
		LabelConstraints: []placement.LabelConstraint{
			{Key: "role", Op: "in", Values: []string{"voter"}},
		},
	})
	re.NoError(err)
	err = suite.ruleManager.SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      "r2",
		Index:   101,
		Role:    placement.Follower,
		Count:   2,
		LabelConstraints: []placement.LabelConstraint{
			{Key: "role", Op: "in", Values: []string{"follower"}},
		},
	})
	re.NoError(err)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("fix-follower-role", op.Desc())
	re.Equal(uint64(3), op.Step(0).(operator.TransferLeader).ToStore)

	suite.cluster.SetStoreLimit(3, storelimit.TransferLeaderIn, 0.00006)
	suite.cluster.ResetStoreLimit(3, storelimit.TransferLeaderIn, 0.000001)
	limiter := suite.cluster.GetStore(3).GetStoreLimit()
	re.True(limiter.Take(storelimit.RegionInfluence[storelimit.TransferLeaderIn], storelimit.TransferLeaderIn, constant.Medium))
	re.Nil(suite.rc.Check(suite.cluster.GetRegion(1)))

	suite.cluster.SetStoreLimit(3, storelimit.TransferLeaderIn, storelimit.Unlimited)
	suite.cluster.ResetStoreLimit(3, storelimit.TransferLeaderIn, storelimit.Unlimited/time.Minute.Seconds())
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal(uint64(3), op.Step(0).(operator.TransferLeader).ToStore)
}

func (suite *ruleCheckerTestSuite) TestFixRoleLeaderIssue3130() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"role": "follower"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"role": "leader"})
	suite.cluster.AddLeaderRegion(1, 1, 2)
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID:  placement.DefaultGroupID,
		ID:       "r1",
		Index:    100,
		Override: true,
		Role:     placement.Leader,
		Count:    1,
		LabelConstraints: []placement.LabelConstraint{
			{Key: "role", Op: "in", Values: []string{"leader"}},
		},
	})
	re.NoError(err)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("fix-leader-role", op.Desc())
	re.Equal(uint64(2), op.Step(0).(operator.TransferLeader).ToStore)

	suite.cluster.SetStoreBusy(2, true)
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.Nil(op)
	suite.cluster.SetStoreBusy(2, false)

	suite.cluster.AddLeaderRegion(1, 2, 1)
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("remove-orphan-peer", op.Desc())
	re.Equal(uint64(1), op.Step(0).(operator.RemovePeer).FromStore)
}

func (suite *ruleCheckerTestSuite) TestFixLeaderRoleWithUnhealthyRegion() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"rule": "follower"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"rule": "follower"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"rule": "leader"})
	err := suite.ruleManager.SetRuleGroup(&placement.RuleGroup{
		ID:       "cluster",
		Index:    2,
		Override: true,
	})
	re.NoError(err)
	err = suite.ruleManager.SetRules([]*placement.Rule{
		{
			GroupID: "cluster",
			ID:      "r1",
			Index:   100,
			Role:    placement.Follower,
			Count:   2,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "rule", Op: "in", Values: []string{"follower"}},
			},
		},
		{
			GroupID: "cluster",
			ID:      "r2",
			Index:   100,
			Role:    placement.Leader,
			Count:   1,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "rule", Op: "in", Values: []string{"leader"}},
			},
		},
	})
	re.NoError(err)
	// no Leader
	suite.cluster.AddNoLeaderRegion(1, 1, 2, 3)
	r := suite.cluster.GetRegion(1)
	op := suite.rc.Check(r)
	re.Nil(op)
}

func (suite *ruleCheckerTestSuite) TestFixRuleWitness() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"A": "leader"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"B": "follower"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"C": "voter"})
	suite.cluster.AddLeaderRegion(1, 1)

	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID:   placement.DefaultGroupID,
		ID:        "r1",
		Index:     100,
		Override:  true,
		Role:      placement.Voter,
		Count:     1,
		IsWitness: true,
		LabelConstraints: []placement.LabelConstraint{
			{Key: "C", Op: "in", Values: []string{"voter"}},
		},
	})
	re.NoError(err)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc())
	re.Equal(uint64(3), op.Step(0).(operator.AddLearner).ToStore)
	re.True(op.Step(0).(operator.AddLearner).IsWitness)
}

func (suite *ruleCheckerTestSuite) TestFixRuleWitness2() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"A": "leader"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"B": "voter"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"C": "voter"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"D": "voter"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3, 4)

	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID:   placement.DefaultGroupID,
		ID:        "r1",
		Index:     100,
		Override:  false,
		Role:      placement.Voter,
		Count:     1,
		IsWitness: true,
		LabelConstraints: []placement.LabelConstraint{
			{Key: "D", Op: "in", Values: []string{"voter"}},
		},
	})
	re.NoError(err)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("fix-witness-peer", op.Desc())
	re.Equal(uint64(4), op.Step(0).(operator.BecomeWitness).StoreID)
}

func (suite *ruleCheckerTestSuite) TestFixRuleWitness3() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"A": "leader"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"B": "voter"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"C": "voter"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)

	r := suite.cluster.GetRegion(1)
	// set peer3 to witness
	r = r.Clone(core.WithWitnesses([]*metapb.Peer{r.GetPeer(3)}))
	suite.cluster.PutRegion(r)
	op := suite.rc.Check(r)
	re.NotNil(op)
	re.Equal("fix-non-witness-peer", op.Desc())
	re.Equal(uint64(3), op.Step(0).(operator.RemovePeer).FromStore)
	re.Equal(uint64(3), op.Step(1).(operator.AddLearner).ToStore)
}

func (suite *ruleCheckerTestSuite) TestFixRuleWitness4() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"A": "leader"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"B": "voter"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"C": "learner"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)

	r := suite.cluster.GetRegion(1)
	// set peer3 to witness learner
	r = r.Clone(core.WithLearners([]*metapb.Peer{r.GetPeer(3)}))
	r = r.Clone(core.WithWitnesses([]*metapb.Peer{r.GetPeer(3)}))

	err := suite.ruleManager.SetRules([]*placement.Rule{
		{
			GroupID:   placement.DefaultGroupID,
			ID:        placement.DefaultRuleID,
			Index:     100,
			Override:  true,
			Role:      placement.Voter,
			Count:     2,
			IsWitness: false,
		},
		{
			GroupID:   placement.DefaultGroupID,
			ID:        "r1",
			Index:     100,
			Override:  false,
			Role:      placement.Learner,
			Count:     1,
			IsWitness: false,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "C", Op: "in", Values: []string{"learner"}},
			},
		},
	})
	re.NoError(err)

	op := suite.rc.Check(r)
	re.NotNil(op)
	re.Equal("fix-non-witness-peer", op.Desc())
	re.Equal(uint64(3), op.Step(0).(operator.BecomeNonWitness).StoreID)
}

func (suite *ruleCheckerTestSuite) TestFixRuleWitness5() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"A": "leader"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"B": "voter"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"C": "voter"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)

	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID:   placement.DefaultGroupID,
		ID:        "r1",
		Index:     100,
		Override:  true,
		Role:      placement.Voter,
		Count:     2,
		IsWitness: true,
		LabelConstraints: []placement.LabelConstraint{
			{Key: "A", Op: "In", Values: []string{"leader"}},
		},
	})
	re.Error(err)
	re.Equal(errs.ErrRuleContent.FastGenByArgs(fmt.Sprintf("define too many witness by count %d", 2)).Error(), err.Error())
}

func (suite *ruleCheckerTestSuite) TestFixRuleWitness6() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"A": "leader"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"B": "voter"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"C": "voter"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)

	err := suite.ruleManager.SetRules([]*placement.Rule{
		{
			GroupID:   placement.DefaultGroupID,
			ID:        placement.DefaultRuleID,
			Index:     100,
			Role:      placement.Voter,
			IsWitness: false,
			Count:     2,
		},
		{
			GroupID:   placement.DefaultGroupID,
			ID:        "r1",
			Index:     100,
			Role:      placement.Voter,
			Count:     1,
			IsWitness: true,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "C", Op: "in", Values: []string{"voter"}},
			},
		},
	})
	re.NoError(err)

	suite.rc.RecordRegionPromoteToNonWitness(1)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.Nil(op)

	suite.rc.switchWitnessCache.Remove(1)
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
}

func (suite *ruleCheckerTestSuite) TestDisableWitness() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"A": "leader"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"B": "voter"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"C": "voter"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)

	err := suite.ruleManager.SetRules([]*placement.Rule{
		{
			GroupID:   placement.DefaultGroupID,
			ID:        placement.DefaultRuleID,
			Index:     100,
			Role:      placement.Voter,
			IsWitness: false,
			Count:     2,
		},
		{
			GroupID:   placement.DefaultGroupID,
			ID:        "r1",
			Index:     100,
			Role:      placement.Voter,
			Count:     1,
			IsWitness: true,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "C", Op: "in", Values: []string{"voter"}},
			},
		},
	})
	re.NoError(err)

	r := suite.cluster.GetRegion(1)
	r = r.Clone(core.WithWitnesses([]*metapb.Peer{r.GetPeer(3)}))

	op := suite.rc.Check(r)
	re.Nil(op)

	suite.cluster.SetEnableWitness(false)
	op = suite.rc.Check(r)
	re.NotNil(op)
}

func (suite *ruleCheckerTestSuite) TestBetterReplacement() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host2"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host3"})
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2, 3)
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID:        placement.DefaultGroupID,
		ID:             "test",
		Index:          100,
		Override:       true,
		Role:           placement.Voter,
		Count:          3,
		LocationLabels: []string{"host"},
	})
	re.NoError(err)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("move-to-better-location", op.Desc())
	re.Equal(uint64(4), op.Step(0).(operator.AddLearner).ToStore)
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 3, 4)
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.Nil(op)
}

func (suite *ruleCheckerTestSuite) TestBetterReplacement2() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1", "host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z1", "host": "host2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z1", "host": "host3"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"zone": "z2", "host": "host1"})
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2, 3)
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID:  placement.DefaultGroupID,
		ID:       "test",
		Index:    100,
		Override: true,
		Role:     placement.Voter,
		Count:    3,
		LabelConstraints: []placement.LabelConstraint{
			{Key: core.EngineKey, Op: placement.NotIn, Values: []string{core.EngineTiFlash}},
		},
		LocationLabels: []string{"zone", "host"},
	})
	re.NoError(err)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("move-to-better-location", op.Desc())
	re.Equal(uint64(4), op.Step(0).(operator.AddLearner).ToStore)

	// The higher region score makes the explicitly labeled TiKV store the source.
	suite.cluster.AddLabelsStore(2, 2, map[string]string{"zone": "z1", "host": "host2", core.EngineKey: core.EngineTiKV})
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("move-to-better-location", op.Desc())
	re.Equal(uint64(4), op.Step(0).(operator.AddLearner).ToStore)
	re.Equal(uint64(2), op.Step(2).(operator.RemovePeer).FromStore)

	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 3, 4)
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.Nil(op)
}

func (suite *ruleCheckerTestSuite) TestBetterReplacement3() {
	re := suite.Require()
	cfg := suite.cluster.GetReplicationConfig().Clone()
	cfg.LocationLabels = []string{"region", "zone", "host"}
	suite.cluster.SetReplicationConfig(cfg)
	suite.cluster.AddLabelsStore(1, 10, map[string]string{"region": "R1", "host": "host-1", "zone": "z1", "type": "ap"})
	suite.cluster.AddLabelsStore(2, 10, map[string]string{"region": "R1", "host": "host-2", "zone": "z1", "type": "ap"})
	suite.cluster.AddLabelsStore(3, 10, map[string]string{"region": "R1", "host": "host-3", "zone": "z2", "type": "ap"})
	suite.cluster.AddLabelsStore(4, 10, map[string]string{"region": "R1", "host": "host-4", "zone": "z2", "type": "ap"})
	suite.cluster.AddLabelsStore(5, 10, map[string]string{"region": "R1", "host": "host-5", "zone": "z3", "type": "tp"})
	suite.cluster.AddLabelsStore(6, 10, map[string]string{"region": "R1", "host": "host-6", "zone": "z3", "type": "tp"})
	suite.cluster.AddLeaderRegionWithRange(10, "a", "b", 1, 2, 6)
	rule1 := &placement.Rule{
		GroupID:        "TiDB_DDL_122",
		ID:             "table_rule_122_0",
		Index:          40,
		Role:           placement.Leader,
		Count:          1,
		LocationLabels: []string{"zone"},
		LabelConstraints: []placement.LabelConstraint{
			{Key: "type", Op: "in", Values: []string{"ap"}},
		},
	}
	rule2 := &placement.Rule{

		GroupID:        "TiDB_DDL_122",
		ID:             "table_rule_122_1",
		Index:          40,
		Role:           placement.Voter,
		Count:          1,
		LocationLabels: []string{"zone"},
		LabelConstraints: []placement.LabelConstraint{
			{Key: "type", Op: "in", Values: []string{"ap"}},
		},
	}
	rule3 := &placement.Rule{

		GroupID:        "TiDB_DDL_122",
		ID:             "table_rule_122_2",
		Index:          40,
		Role:           placement.Voter,
		Count:          1,
		LocationLabels: []string{"zone"},
		LabelConstraints: []placement.LabelConstraint{
			{Key: "type", Op: "in", Values: []string{"tp"}},
		},
	}
	err := suite.ruleManager.SetRule(rule1)
	re.NoError(err)
	err = suite.ruleManager.SetRule(rule2)
	re.NoError(err)
	err = suite.ruleManager.SetRule(rule3)
	re.NoError(err)
	err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, placement.DefaultRuleID)
	re.NoError(err)
	region := suite.cluster.GetRegion(10)
	op := suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("move-to-better-location", op.Desc())
	if op.Step(0).(operator.AddLearner).ToStore != 4 {
		re.Equal(uint64(3), op.Step(0).(operator.AddLearner).ToStore)
	}
}

func (suite *ruleCheckerTestSuite) TestBetterReplacement4() {
	re := suite.Require()
	cfg := suite.cluster.GetReplicationConfig().Clone()
	cfg.LocationLabels = []string{"region", "zone", "host"}
	suite.cluster.SetReplicationConfig(cfg)
	suite.cluster.AddLabelsStore(1, 10, map[string]string{"region": "R1", "host": "host-1", "zone": "z1", "type": "ap"})
	suite.cluster.AddLabelsStore(2, 10, map[string]string{"region": "R1", "host": "host-2", "zone": "z1", "type": "ap"})
	suite.cluster.AddLabelsStore(3, 10, map[string]string{"region": "R1", "host": "host-3", "zone": "z2", "type": "ap"})
	suite.cluster.AddLabelsStore(4, 10, map[string]string{"region": "R1", "host": "host-4", "zone": "z2", "type": "tp"})
	suite.cluster.AddLabelsStore(5, 10, map[string]string{"region": "R1", "host": "host-5", "zone": "z3", "type": "ap"})
	suite.cluster.AddLabelsStore(6, 10, map[string]string{"region": "R1", "host": "host-6", "zone": "z3", "type": "tp"})
	suite.cluster.AddLeaderRegionWithRange(10, "a", "b", 2, 3, 4)
	rule1 := &placement.Rule{
		GroupID:        "TiDB_DDL_122",
		ID:             "table_rule_122_0",
		Index:          40,
		Role:           placement.Leader,
		Count:          1,
		LocationLabels: []string{"zone"},
		LabelConstraints: []placement.LabelConstraint{
			{Key: "type", Op: "in", Values: []string{"ap"}},
		},
	}
	rule2 := &placement.Rule{

		GroupID:        "TiDB_DDL_122",
		ID:             "table_rule_122_1",
		Index:          40,
		Role:           placement.Voter,
		Count:          1,
		LocationLabels: []string{"zone"},
		LabelConstraints: []placement.LabelConstraint{
			{Key: "type", Op: "in", Values: []string{"ap"}},
		},
	}
	rule3 := &placement.Rule{

		GroupID:        "TiDB_DDL_122",
		ID:             "table_rule_122_2",
		Index:          40,
		Role:           placement.Voter,
		Count:          1,
		LocationLabels: []string{"zone"},
		LabelConstraints: []placement.LabelConstraint{
			{Key: "type", Op: "in", Values: []string{"tp"}},
		},
	}
	err := suite.ruleManager.SetRule(rule1)
	re.NoError(err)
	err = suite.ruleManager.SetRule(rule2)
	re.NoError(err)
	err = suite.ruleManager.SetRule(rule3)
	re.NoError(err)
	err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, placement.DefaultRuleID)
	re.NoError(err)
	region := suite.cluster.GetRegion(10)
	op := suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("move-to-better-location", op.Desc())
	re.Equal(uint64(5), op.Step(0).(operator.AddLearner).ToStore)
}

func (suite *ruleCheckerTestSuite) TestNoBetterReplacement() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host2"})
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2, 3)
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID:        placement.DefaultGroupID,
		ID:             "test",
		Index:          100,
		Override:       true,
		Role:           placement.Voter,
		Count:          3,
		LocationLabels: []string{"host"},
	})
	re.NoError(err)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.Nil(op)
}

func (suite *ruleCheckerTestSuite) TestIssue2419() {
	re := suite.Require()
	suite.cluster.AddLeaderStore(1, 1)
	suite.cluster.AddLeaderStore(2, 1)
	suite.cluster.AddLeaderStore(3, 1)
	suite.cluster.AddLeaderStore(4, 1)
	suite.cluster.SetStoreOffline(3)
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2, 3)
	r := suite.cluster.GetRegion(1)
	r = r.Clone(core.WithAddPeer(&metapb.Peer{Id: 5, StoreId: 4, Role: metapb.PeerRole_Learner}))
	op := suite.rc.Check(r)
	re.NotNil(op)
	re.Equal("remove-orphan-peer", op.Desc())
	re.Equal(uint64(4), op.Step(0).(operator.RemovePeer).FromStore)

	r = r.Clone(core.WithRemoveStorePeer(4))
	op = suite.rc.Check(r)
	re.NotNil(op)
	re.Equal("replace-rule-offline-peer", op.Desc())
	re.Equal(uint64(4), op.Step(0).(operator.AddLearner).ToStore)
	re.Equal(uint64(4), op.Step(1).(operator.PromoteLearner).ToStore)
	re.Equal(uint64(3), op.Step(2).(operator.RemovePeer).FromStore)
}

// Ref https://github.com/tikv/pd/issues/3521 https://github.com/tikv/pd/issues/5786
// The problem is when offline a store, we may add learner multiple times if
// the operator is timeout.
func (suite *ruleCheckerTestSuite) TestPriorityFixOrphanPeer() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host2"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4"})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"host": "host5"})
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2, 3)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.Nil(op)
	var add operator.AddLearner
	var remove operator.RemovePeer
	// Ref 5786
	originRegion := suite.cluster.GetRegion(1)
	learner4 := &metapb.Peer{Id: 114, StoreId: 4, Role: metapb.PeerRole_Learner}
	testRegion := originRegion.Clone(
		core.WithAddPeer(learner4),
		core.WithAddPeer(&metapb.Peer{Id: 115, StoreId: 5, Role: metapb.PeerRole_Learner}),
		core.WithPendingPeers([]*metapb.Peer{originRegion.GetStorePeer(2), learner4}),
	)
	suite.cluster.PutRegion(testRegion)
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("remove-unhealthy-orphan-peer", op.Desc())
	re.IsType(remove, op.Step(0))
	// Ref #3521
	suite.cluster.SetStoreOffline(2)
	suite.cluster.PutRegion(originRegion)
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.IsType(add, op.Step(0))
	re.Equal("replace-rule-offline-peer", op.Desc())
	testRegion = suite.cluster.GetRegion(1).Clone(core.WithAddPeer(
		&metapb.Peer{
			Id:      125,
			StoreId: 4,
			Role:    metapb.PeerRole_Learner,
		}))
	suite.cluster.PutRegion(testRegion)
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.IsType(remove, op.Step(0))
	re.Equal("remove-orphan-peer", op.Desc())
}

// Ref https://github.com/tikv/pd/issues/7249 https://github.com/tikv/tikv/issues/15799
func (suite *ruleCheckerTestSuite) TestFixOrphanPeerWithDisconnectedStoreAndRuleChanged() {
	re := suite.Require()
	// disconnect any two stores and change rule to 3 replicas
	stores := []uint64{1, 2, 3, 4, 5}
	testCases := [][]uint64{}
	for i := range stores {
		for j := i + 1; j < len(stores); j++ {
			testCases = append(testCases, []uint64{stores[i], stores[j]})
		}
	}
	for _, leader := range stores {
		var followers []uint64
		for i := range stores {
			if stores[i] != leader {
				followers = append(followers, stores[i])
			}
		}

		for _, testCase := range testCases {
			// init cluster with 5 replicas
			suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
			suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
			suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})
			suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4"})
			suite.cluster.AddLabelsStore(5, 1, map[string]string{"host": "host5"})
			suite.cluster.AddLeaderRegionWithRange(1, "", "", leader, followers...)
			rule := &placement.Rule{
				GroupID:  placement.DefaultGroupID,
				ID:       placement.DefaultRuleID,
				Role:     placement.Voter,
				Count:    5,
				StartKey: []byte{},
				EndKey:   []byte{},
			}
			err := suite.ruleManager.SetRule(rule)
			re.NoError(err)
			op := suite.rc.Check(suite.cluster.GetRegion(1))
			re.Nil(op)

			// set two stores to disconnected
			suite.cluster.SetStoreDisconnect(testCase[0])
			suite.cluster.SetStoreDisconnect(testCase[1])

			// change rule to 3 replicas
			rule = &placement.Rule{
				GroupID:  placement.DefaultGroupID,
				ID:       placement.DefaultRuleID,
				Role:     placement.Voter,
				Count:    3,
				StartKey: []byte{},
				EndKey:   []byte{},
				Override: true,
			}
			err = suite.ruleManager.SetRule(rule)
			re.NoError(err)

			// remove peer from region 1
			for j := 1; j <= 2; j++ {
				r1 := suite.cluster.GetRegion(1)
				op = suite.rc.Check(suite.cluster.GetRegion(1))
				re.NotNil(op)
				re.Contains(op.Desc(), "orphan")
				var removedPeerStoreID uint64
				newLeaderStoreID := r1.GetLeader().GetStoreId()
				for i := range op.Len() {
					if s, ok := op.Step(i).(operator.RemovePeer); ok {
						removedPeerStoreID = s.FromStore
					}
					if s, ok := op.Step(i).(operator.TransferLeader); ok {
						newLeaderStoreID = s.ToStore
					}
				}
				re.NotZero(removedPeerStoreID)
				r1 = r1.Clone(
					core.WithLeader(r1.GetStorePeer(newLeaderStoreID)),
					core.WithRemoveStorePeer(removedPeerStoreID))
				suite.cluster.PutRegion(r1)
				r1 = suite.cluster.GetRegion(1)
				re.Len(r1.GetPeers(), 5-j)
			}

			r1 := suite.cluster.GetRegion(1)
			for _, p := range r1.GetPeers() {
				re.NotEqual(p.GetStoreId(), testCase[0])
				re.NotEqual(p.GetStoreId(), testCase[1])
			}
			suite.TearDownTest()
			suite.SetupTest()
		}
	}
}

// Ref https://github.com/tikv/pd/issues/7249 https://github.com/tikv/tikv/issues/15799
func (suite *ruleCheckerTestSuite) TestFixOrphanPeerWithDisconnectedStoreAndRuleChangedWithLearner() {
	re := suite.Require()
	// disconnect any three stores and change rule to 3 replicas
	// and there is a learner in the disconnected store.
	stores := []uint64{1, 2, 3, 4, 5, 6}
	testCases := [][]uint64{}
	for i := range stores {
		for j := i + 1; j < len(stores); j++ {
			for k := j + 1; k < len(stores); k++ {
				testCases = append(testCases, []uint64{stores[i], stores[j], stores[k]})
			}
		}
	}
	for _, leader := range stores {
		var followers []uint64
		for i := range stores {
			if stores[i] != leader {
				followers = append(followers, stores[i])
			}
		}

		for _, testCase := range testCases {
			for _, learnerStore := range testCase {
				if learnerStore == leader {
					continue
				}
				voterFollowers := []uint64{}
				for _, follower := range followers {
					if follower != learnerStore {
						voterFollowers = append(voterFollowers, follower)
					}
				}
				// init cluster with 5 voters and 1 learner
				suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
				suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
				suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})
				suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4"})
				suite.cluster.AddLabelsStore(5, 1, map[string]string{"host": "host5"})
				suite.cluster.AddLabelsStore(6, 1, map[string]string{"host": "host6"})
				suite.cluster.AddLeaderRegionWithRange(1, "", "", leader, voterFollowers...)
				err := suite.ruleManager.SetRules([]*placement.Rule{
					{
						GroupID:   placement.DefaultGroupID,
						ID:        placement.DefaultRuleID,
						Index:     100,
						Override:  true,
						Role:      placement.Voter,
						Count:     5,
						IsWitness: false,
					},
					{
						GroupID:   placement.DefaultGroupID,
						ID:        "r1",
						Index:     100,
						Override:  false,
						Role:      placement.Learner,
						Count:     1,
						IsWitness: false,
						LabelConstraints: []placement.LabelConstraint{
							{Key: "host", Op: "in", Values: []string{"host" + strconv.FormatUint(learnerStore, 10)}},
						},
					},
				})
				re.NoError(err)
				r1 := suite.cluster.GetRegion(1)
				r1 = r1.Clone(core.WithAddPeer(&metapb.Peer{Id: 12, StoreId: learnerStore, Role: metapb.PeerRole_Learner}))
				suite.cluster.PutRegion(r1)
				op := suite.rc.Check(suite.cluster.GetRegion(1))
				re.Nil(op)

				// set three stores to disconnected
				suite.cluster.SetStoreDisconnect(testCase[0])
				suite.cluster.SetStoreDisconnect(testCase[1])
				suite.cluster.SetStoreDisconnect(testCase[2])

				// change rule to 3 replicas
				err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, "r1")
				re.NoError(err)
				err = suite.ruleManager.SetRule(&placement.Rule{
					GroupID:  placement.DefaultGroupID,
					ID:       placement.DefaultRuleID,
					Role:     placement.Voter,
					Count:    3,
					StartKey: []byte{},
					EndKey:   []byte{},
					Override: true,
				})
				re.NoError(err)

				// remove peer from region 1
				for j := 1; j <= 3; j++ {
					r1 := suite.cluster.GetRegion(1)
					op = suite.rc.Check(suite.cluster.GetRegion(1))
					re.NotNil(op)
					re.Contains(op.Desc(), "orphan")
					var removedPeerStoreID uint64
					newLeaderStoreID := r1.GetLeader().GetStoreId()
					for i := range op.Len() {
						if s, ok := op.Step(i).(operator.RemovePeer); ok {
							removedPeerStoreID = s.FromStore
						}
						if s, ok := op.Step(i).(operator.TransferLeader); ok {
							newLeaderStoreID = s.ToStore
						}
					}
					re.NotZero(removedPeerStoreID)
					r1 = r1.Clone(
						core.WithLeader(r1.GetStorePeer(newLeaderStoreID)),
						core.WithRemoveStorePeer(removedPeerStoreID))
					suite.cluster.PutRegion(r1)
					r1 = suite.cluster.GetRegion(1)
					re.Len(r1.GetPeers(), 6-j)
				}

				r1 = suite.cluster.GetRegion(1)
				for _, p := range r1.GetPeers() {
					re.NotEqual(p.GetStoreId(), testCase[0])
					re.NotEqual(p.GetStoreId(), testCase[1])
					re.NotEqual(p.GetStoreId(), testCase[2])
				}
				suite.TearDownTest()
				suite.SetupTest()
			}
		}
	}
}

func (suite *ruleCheckerTestSuite) TestPriorityFitHealthWithDifferentRole1() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4"})
	suite.cluster.AddRegionWithLearner(1, 1, []uint64{2, 3}, []uint64{4})
	r1 := suite.cluster.GetRegion(1)
	suite.cluster.GetStore(3).GetMeta().LastHeartbeat = time.Now().Add(-31 * time.Minute).UnixNano()

	// set peer3 to pending and down
	r1 = r1.Clone(core.WithPendingPeers([]*metapb.Peer{r1.GetPeer(3)}))
	r1 = r1.Clone(core.WithDownPeers([]*pdpb.PeerStats{
		{
			Peer:        r1.GetStorePeer(3),
			DownSeconds: 30000,
		},
	}))
	suite.cluster.PutRegion(r1)

	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.Equal(uint64(3), op.Step(0).(operator.ChangePeerV2Enter).DemoteVoters[0].ToStore)
	re.Equal(uint64(4), op.Step(0).(operator.ChangePeerV2Enter).PromoteLearners[0].ToStore)
	re.Equal(uint64(3), op.Step(1).(operator.ChangePeerV2Leave).DemoteVoters[0].ToStore)
	re.Equal(uint64(4), op.Step(1).(operator.ChangePeerV2Leave).PromoteLearners[0].ToStore)
	re.Equal("replace-down-peer-with-orphan-peer", op.Desc())

	// set peer3 only pending
	suite.cluster.GetStore(3).GetMeta().LastHeartbeat = time.Now().UnixNano()
	r1 = r1.Clone(core.WithDownPeers(nil))
	suite.cluster.PutRegion(r1)
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.Nil(op)
}

func (suite *ruleCheckerTestSuite) TestPriorityFitHealthWithDifferentRole2() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4"})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"host": "host5"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3, 4, 5)
	r1 := suite.cluster.GetRegion(1)

	// set peer3 to pending and down, and peer 3 to learner, and store 3 is down
	suite.cluster.GetStore(3).GetMeta().LastHeartbeat = time.Now().Add(-31 * time.Minute).UnixNano()
	r1 = r1.Clone(core.WithLearners([]*metapb.Peer{r1.GetPeer(3)}))
	r1 = r1.Clone(
		core.WithPendingPeers([]*metapb.Peer{r1.GetPeer(3)}),
		core.WithDownPeers([]*pdpb.PeerStats{
			{
				Peer:        r1.GetStorePeer(3),
				DownSeconds: 30000,
			},
		}),
	)
	suite.cluster.PutRegion(r1)

	// default and test group => 3 voter  + 1 learner
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID: "test",
		ID:      "10",
		Role:    placement.Learner,
		Count:   1,
	})
	re.NoError(err)

	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.Equal(uint64(5), op.Step(0).(operator.ChangePeerV2Enter).DemoteVoters[0].ToStore)
	re.Equal(uint64(3), op.Step(1).(operator.RemovePeer).FromStore)
	re.Equal("replace-down-peer-with-orphan-peer", op.Desc())
}

func (suite *ruleCheckerTestSuite) TestPriorityFitHealthPeersAndTiFlash() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4", "engine": "tiflash"})
	suite.cluster.AddRegionWithLearner(1, 1, []uint64{2, 3}, []uint64{4})
	rule := &placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      "test",
		Role:    placement.Voter,
		Count:   3,
	}
	rule2 := &placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      "test2",
		Role:    placement.Learner,
		Count:   1,
		LabelConstraints: []placement.LabelConstraint{
			{
				Key:    "engine",
				Op:     placement.In,
				Values: []string{"tiflash"},
			},
		},
	}
	err := suite.ruleManager.SetRule(rule)
	re.NoError(err)
	err = suite.ruleManager.SetRule(rule2)
	re.NoError(err)
	err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, placement.DefaultRuleID)
	re.NoError(err)

	r1 := suite.cluster.GetRegion(1)
	// set peer3 to pending and down
	r1 = r1.Clone(core.WithPendingPeers([]*metapb.Peer{r1.GetPeer(3)}))
	r1 = r1.Clone(core.WithDownPeers([]*pdpb.PeerStats{
		{
			Peer:        r1.GetStorePeer(3),
			DownSeconds: 30000,
		},
	}))
	suite.cluster.PutRegion(r1)
	suite.cluster.GetStore(3).GetMeta().LastHeartbeat = time.Now().Add(-31 * time.Minute).UnixNano()

	op := suite.rc.Check(suite.cluster.GetRegion(1))
	// should not promote tiflash peer
	re.Nil(op)

	// scale a node, can replace the down peer
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"host": "host5"})
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("fast-replace-rule-down-peer", op.Desc())
}

func (suite *ruleCheckerTestSuite) TestIssue3293() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host2"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4"})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"host": "host5"})
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2)
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID: "TiDB_DDL_51",
		ID:      "0",
		Role:    placement.Follower,
		Count:   1,
		LabelConstraints: []placement.LabelConstraint{
			{
				Key: "host",
				Values: []string{
					"host5",
				},
				Op: placement.In,
			},
		},
	})
	re.NoError(err)
	suite.cluster.DeleteStore(suite.cluster.GetStore(5))
	err = suite.ruleManager.SetRule(&placement.Rule{
		GroupID: "TiDB_DDL_51",
		ID:      placement.DefaultRuleID,
		Role:    placement.Voter,
		Count:   3,
	})
	re.NoError(err)
	err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, placement.DefaultRuleID)
	re.NoError(err)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc())
}

func (suite *ruleCheckerTestSuite) TestIssue3299() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"dc": "sh"})
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2)

	testCases := []struct {
		constraints []placement.LabelConstraint
		err         string
	}{
		{
			constraints: []placement.LabelConstraint{
				{
					Key:    "host",
					Values: []string{"host5"},
					Op:     placement.In,
				},
			},
			err: ".*can not match any store",
		},
		{
			constraints: []placement.LabelConstraint{
				{
					Key:    "ho",
					Values: []string{"sh"},
					Op:     placement.In,
				},
			},
			err: ".*can not match any store",
		},
		{
			constraints: []placement.LabelConstraint{
				{
					Key:    "host",
					Values: []string{"host1"},
					Op:     placement.In,
				},
				{
					Key:    "host",
					Values: []string{"host1"},
					Op:     placement.NotIn,
				},
			},
			err: ".*can not match any store",
		},
		{
			constraints: []placement.LabelConstraint{
				{
					Key:    "host",
					Values: []string{"host1"},
					Op:     placement.In,
				},
				{
					Key:    "host",
					Values: []string{"host3"},
					Op:     placement.In,
				},
			},
			err: ".*can not match any store",
		},
		{
			constraints: []placement.LabelConstraint{
				{
					Key:    "host",
					Values: []string{"host1"},
					Op:     placement.In,
				},
				{
					Key:    "host",
					Values: []string{"host1"},
					Op:     placement.In,
				},
			},
			err: "",
		},
	}

	for _, testCase := range testCases {
		err := suite.ruleManager.SetRule(&placement.Rule{
			GroupID:          "p",
			ID:               "0",
			Role:             placement.Follower,
			Count:            1,
			LabelConstraints: testCase.constraints,
		})
		if testCase.err != "" {
			suite.Regexp(testCase.err, err.Error())
		} else {
			re.NoError(err)
		}
	}
}

// See issue: https://github.com/tikv/pd/issues/3705
func (suite *ruleCheckerTestSuite) TestFixDownPeer() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z2"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddLeaderRegion(1, 1, 3, 4)
	rule := &placement.Rule{
		GroupID:        placement.DefaultGroupID,
		ID:             "test",
		Index:          100,
		Override:       true,
		Role:           placement.Voter,
		Count:          3,
		LocationLabels: []string{"zone"},
	}
	err := suite.ruleManager.SetRule(rule)
	re.NoError(err)

	region := suite.cluster.GetRegion(1)
	re.Nil(suite.rc.Check(region))

	suite.cluster.SetStoreDown(4)
	region = region.Clone(core.WithDownPeers([]*pdpb.PeerStats{
		{Peer: region.GetStorePeer(4), DownSeconds: 6000},
	}))
	operatorutil.CheckTransferPeer(re, suite.rc.Check(region), operator.OpRegion, 4, 5)

	suite.cluster.SetStoreDown(5)
	operatorutil.CheckTransferPeer(re, suite.rc.Check(region), operator.OpRegion, 4, 2)

	rule.IsolationLevel = "zone"
	err = suite.ruleManager.SetRule(rule)
	re.NoError(err)
	re.Nil(suite.rc.Check(region))
}

func (suite *ruleCheckerTestSuite) TestFastFailoverLeaderTransferWithExhaustedLimit() {
	re := suite.Require()
	tc := suite.cluster
	for _, id := range []uint64{1, 2, 3, 4} {
		tc.AddLeaderStore(id, 1)
	}
	tc.AddLeaderRegion(1, 1, 2, 3)
	tc.SetStoreDown(1)
	tc.PutStore(tc.GetStore(1).Clone(core.SetLastHeartbeatTS(time.Now().Add(-time.Hour))))
	region := tc.GetRegion(1)
	region = region.Clone(core.WithDownPeers([]*pdpb.PeerStats{{Peer: region.GetStorePeer(1), DownSeconds: 3600}}))
	// Prefer a healthy follower over retaining the outgoing leader.
	suite.rc.record.incOfflineLeaderCount(1)
	for _, id := range []uint64{2, 3, 4} {
		tc.SetStoreLimit(id, storelimit.TransferLeaderIn, 0.00006)
		tc.ResetStoreLimit(id, storelimit.TransferLeaderIn, 0.000001)
		re.True(tc.GetStore(id).GetStoreLimit().Take(storelimit.RegionInfluence[storelimit.TransferLeaderIn], storelimit.TransferLeaderIn, constant.Medium))
	}
	op := suite.rc.Check(region)
	re.Nil(op)

	// Fast failover keeps its priority but must select a target with budget.
	tc.SetStoreLimit(2, storelimit.TransferLeaderIn, storelimit.Unlimited)
	tc.ResetStoreLimit(2, storelimit.TransferLeaderIn, storelimit.Unlimited/time.Minute.Seconds())
	op = suite.rc.Check(region)
	re.NotNil(op)
	re.Equal(constant.Urgent, op.GetPriorityLevel())
	re.Equal("replace-rule-down-leader-peer", op.Desc())
	influence := operator.NewTotalOpInfluence([]*operator.Operator{op}, tc.GetBasicCluster())
	re.Equal(storelimit.RegionInfluence[storelimit.TransferLeaderIn], influence.GetStoreInfluence(2).GetStepCost(storelimit.TransferLeaderIn))
	re.Zero(influence.GetStoreInfluence(3).GetStepCost(storelimit.TransferLeaderIn))
}

func (suite *ruleCheckerTestSuite) TestFixDownPeerWithNoWitness() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)

	suite.cluster.SetStoreDown(2)
	suite.cluster.GetStore(2).GetMeta().LastHeartbeat = time.Now().Add(-11 * time.Minute).UnixNano()
	r := suite.cluster.GetRegion(1)
	// set peer2 to down
	r = r.Clone(core.WithDownPeers([]*pdpb.PeerStats{{Peer: r.GetStorePeer(2), DownSeconds: 600}}))
	re.Nil(suite.rc.Check(r))
}

func (suite *ruleCheckerTestSuite) TestFixDownWitnessPeer() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)

	suite.cluster.SetStoreDown(2)
	suite.cluster.GetStore(2).GetMeta().LastHeartbeat = time.Now().Add(-11 * time.Minute).UnixNano()
	r := suite.cluster.GetRegion(1)
	// set peer2 to down
	r = r.Clone(core.WithDownPeers([]*pdpb.PeerStats{{Peer: r.GetStorePeer(2), DownSeconds: 600}}))
	// set peer2 to witness
	r = r.Clone(core.WithWitnesses([]*metapb.Peer{r.GetPeer(2)}))

	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      placement.DefaultRuleID,
		Role:    placement.Voter,
		Count:   2,
	})
	re.NoError(err)
	err = suite.ruleManager.SetRule(&placement.Rule{
		GroupID:   placement.DefaultGroupID,
		ID:        "r1",
		Role:      placement.Voter,
		Count:     1,
		IsWitness: true,
	})
	re.NoError(err)
	re.Nil(suite.rc.Check(r))

	suite.cluster.GetStore(2).GetMeta().LastHeartbeat = time.Now().Add(-31 * time.Minute).UnixNano()
	re.Nil(suite.rc.Check(r))
}

func (suite *ruleCheckerTestSuite) TestFixDownPeerWithAvailableWitness() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)

	suite.cluster.SetStoreDown(2)
	suite.cluster.GetStore(2).GetMeta().LastHeartbeat = time.Now().Add(-11 * time.Minute).UnixNano()
	r := suite.cluster.GetRegion(1)
	// set peer2 to down
	r = r.Clone(core.WithDownPeers([]*pdpb.PeerStats{{Peer: r.GetStorePeer(2), DownSeconds: 600}}))
	// set peer3 to witness
	r = r.Clone(core.WithWitnesses([]*metapb.Peer{r.GetPeer(3)}))

	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      placement.DefaultRuleID,
		Role:    placement.Voter,
		Count:   2,
	})
	re.NoError(err)
	err = suite.ruleManager.SetRule(&placement.Rule{
		GroupID:   placement.DefaultGroupID,
		ID:        "r1",
		Role:      placement.Voter,
		Count:     1,
		IsWitness: true,
	})
	re.NoError(err)

	op := suite.rc.Check(r)

	re.NotNil(op)
	re.Equal("promote-witness-for-down", op.Desc())
	re.Equal(uint64(3), op.Step(0).(operator.RemovePeer).FromStore)
	re.Equal(uint64(3), op.Step(1).(operator.AddLearner).ToStore)
	re.Equal(uint64(3), op.Step(2).(operator.BecomeNonWitness).StoreID)
	re.Equal(uint64(3), op.Step(3).(operator.PromoteLearner).ToStore)
}

func (suite *ruleCheckerTestSuite) TestFixDownPeerWithAvailableWitness2() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)

	suite.cluster.SetStoreDown(2)
	suite.cluster.GetStore(2).GetMeta().LastHeartbeat = time.Now().Add(-31 * time.Minute).UnixNano()
	r := suite.cluster.GetRegion(1)
	// set peer2 to down
	r = r.Clone(core.WithDownPeers([]*pdpb.PeerStats{{Peer: r.GetStorePeer(2), DownSeconds: 6000}}))
	// set peer3 to witness
	r = r.Clone(core.WithWitnesses([]*metapb.Peer{r.GetPeer(3)}))

	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      placement.DefaultRuleID,
		Role:    placement.Voter,
		Count:   2,
	})
	re.NoError(err)
	err = suite.ruleManager.SetRule(&placement.Rule{
		GroupID:   placement.DefaultGroupID,
		ID:        "r1",
		Role:      placement.Voter,
		Count:     1,
		IsWitness: true,
	})
	re.NoError(err)

	op := suite.rc.Check(r)
	re.Nil(op)
}

func (suite *ruleCheckerTestSuite) TestFixDownPeerWithAvailableWitness3() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)

	suite.cluster.SetStoreDown(2)
	suite.cluster.GetStore(2).GetMeta().LastHeartbeat = time.Now().Add(-31 * time.Minute).UnixNano()
	r := suite.cluster.GetRegion(1)
	// set peer2 to down
	r = r.Clone(core.WithDownPeers([]*pdpb.PeerStats{{Peer: r.GetStorePeer(2), DownSeconds: 6000}}))
	// set peer3 to witness
	r = r.Clone(core.WithWitnesses([]*metapb.Peer{r.GetPeer(3)}))

	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      placement.DefaultRuleID,
		Role:    placement.Voter,
		Count:   2,
	})
	re.NoError(err)
	err = suite.ruleManager.SetRule(&placement.Rule{
		GroupID:   placement.DefaultGroupID,
		ID:        "r1",
		Role:      placement.Voter,
		Count:     1,
		IsWitness: true,
	})
	re.NoError(err)

	op := suite.rc.Check(r)

	re.NotNil(op)
	re.Equal("fast-replace-rule-down-peer", op.Desc())
	re.Equal(uint64(4), op.Step(0).(operator.AddLearner).ToStore)
	re.True(op.Step(0).(operator.AddLearner).IsWitness)
	re.Equal(uint64(4), op.Step(1).(operator.PromoteLearner).ToStore)
	re.True(op.Step(1).(operator.PromoteLearner).IsWitness)
	re.Equal(uint64(2), op.Step(2).(operator.RemovePeer).FromStore)
}

func (suite *ruleCheckerTestSuite) TestFixDownPeerWithAvailableWitness4() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)

	suite.cluster.SetStoreDown(2)
	suite.cluster.GetStore(2).GetMeta().LastHeartbeat = time.Now().Add(-31 * time.Minute).UnixNano()
	r := suite.cluster.GetRegion(1)
	// set peer2 to down
	r = r.Clone(core.WithDownPeers([]*pdpb.PeerStats{{Peer: r.GetStorePeer(2), DownSeconds: 6000}}))

	op := suite.rc.Check(r)

	re.NotNil(op)
	re.Equal("fast-replace-rule-down-peer", op.Desc())
	re.Equal(uint64(4), op.Step(0).(operator.AddLearner).ToStore)
	re.True(op.Step(0).(operator.AddLearner).IsWitness)
	re.Equal(uint64(4), op.Step(1).(operator.PromoteLearner).ToStore)
	re.True(op.Step(1).(operator.PromoteLearner).IsWitness)
	re.Equal(uint64(2), op.Step(2).(operator.RemovePeer).FromStore)
}

// See issue: https://github.com/tikv/pd/issues/3705
func (suite *ruleCheckerTestSuite) TestFixOfflinePeer() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z2"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddLeaderRegion(1, 1, 3, 4)
	rule := &placement.Rule{
		GroupID:        placement.DefaultGroupID,
		ID:             "test",
		Index:          100,
		Override:       true,
		Role:           placement.Voter,
		Count:          3,
		LocationLabels: []string{"zone"},
	}
	err := suite.ruleManager.SetRule(rule)
	re.NoError(err)

	region := suite.cluster.GetRegion(1)
	re.Nil(suite.rc.Check(region))

	suite.cluster.SetStoreOffline(4)
	operatorutil.CheckTransferPeer(re, suite.rc.Check(region), operator.OpRegion, 4, 5)

	suite.cluster.SetStoreOffline(5)
	operatorutil.CheckTransferPeer(re, suite.rc.Check(region), operator.OpRegion, 4, 2)

	rule.IsolationLevel = "zone"
	err = suite.ruleManager.SetRule(rule)
	re.NoError(err)
	re.Nil(suite.rc.Check(region))
}

func (suite *ruleCheckerTestSuite) TestPreferAddTiFlashLearnerOverOfflinePeer() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4", "engine": "tiflash"})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"host": "host5"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      placement.DefaultRuleID,
		Role:    placement.Voter,
		Count:   3,
	})
	re.NoError(err)
	err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, "witness")
	re.NoError(err)
	err = suite.ruleManager.SetRule(&placement.Rule{
		GroupID: "tiflash",
		ID:      "learner",
		Role:    placement.Learner,
		Count:   1,
		LabelConstraints: []placement.LabelConstraint{
			{
				Key:    "engine",
				Op:     placement.In,
				Values: []string{"tiflash"},
			},
		},
	})
	re.NoError(err)

	suite.cluster.SetStoreOffline(2)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc())
	addLearner := op.Step(0).(operator.AddLearner)
	re.Equal(uint64(4), addLearner.ToStore)

	region := suite.cluster.GetRegion(1).Clone(core.WithAddPeer(&metapb.Peer{
		Id:      addLearner.PeerID,
		StoreId: addLearner.ToStore,
		Role:    metapb.PeerRole_Learner,
	}))
	suite.cluster.PutRegion(region)
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("replace-rule-offline-peer", op.Desc())
}

func (suite *ruleCheckerTestSuite) TestPreferAvailableTiFlashLearnerRuleOverOfflinePeer() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4", core.EngineKey: core.EngineTiFlash, "zone": "z1"})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"host": "host5", core.EngineKey: core.EngineTiFlash, "zone": "z2"})
	suite.cluster.AddLabelsStore(6, 1, map[string]string{"host": "host6"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      placement.DefaultRuleID,
		Role:    placement.Voter,
		Count:   3,
	})
	re.NoError(err)
	err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, "witness")
	re.NoError(err)
	for _, rule := range []struct {
		group string
		zone  string
	}{
		{group: "tiflash-a", zone: "z1"},
		{group: "tiflash-b", zone: "z2"},
	} {
		err = suite.ruleManager.SetRule(&placement.Rule{
			GroupID: rule.group,
			ID:      "learner",
			Role:    placement.Learner,
			Count:   1,
			LabelConstraints: []placement.LabelConstraint{
				{Key: core.EngineKey, Op: placement.In, Values: []string{core.EngineTiFlash}},
				{Key: "zone", Op: placement.In, Values: []string{rule.zone}},
			},
		})
		re.NoError(err)
	}

	suite.cluster.SetStoreOffline(2)
	suite.cluster.SetStoreOffline(4)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc())
	addLearner := op.Step(0).(operator.AddLearner)
	re.Equal(uint64(5), addLearner.ToStore)
}

func (suite *ruleCheckerTestSuite) TestDoNotPreferTiFlashSwapFitOverOfflinePeer() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4", "engine": "tiflash"})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"host": "host5"})
	suite.cluster.AddRegionWithLearner(1, 1, []uint64{2, 3}, []uint64{4})
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      placement.DefaultRuleID,
		Role:    placement.Voter,
		Count:   3,
	})
	re.NoError(err)
	err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, "witness")
	re.NoError(err)
	err = suite.ruleManager.SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      "generic-learner",
		Index:   1,
		Role:    placement.Learner,
		Count:   1,
	})
	re.NoError(err)
	err = suite.ruleManager.SetRule(&placement.Rule{
		GroupID: "tiflash",
		ID:      "learner",
		Role:    placement.Learner,
		Count:   1,
		LabelConstraints: []placement.LabelConstraint{
			{
				Key:    "engine",
				Op:     placement.In,
				Values: []string{"tiflash"},
			},
		},
	})
	re.NoError(err)

	suite.cluster.SetStoreOffline(2)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("replace-rule-offline-peer", op.Desc())
	_, exist := suite.rc.pendingList.Get(1)
	re.False(exist)
}

func (suite *ruleCheckerTestSuite) TestDoNotPreferWideEngineLearnerRuleOverOfflinePeer() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4", core.EngineKey: core.EngineTiFlash})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"host": "host5"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      placement.DefaultRuleID,
		Role:    placement.Voter,
		Count:   3,
	})
	re.NoError(err)
	err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, "witness")
	re.NoError(err)
	err = suite.ruleManager.SetRule(&placement.Rule{
		GroupID: "wide-engine",
		ID:      "learner",
		Role:    placement.Learner,
		Count:   1,
		LabelConstraints: []placement.LabelConstraint{
			{
				Key:    core.EngineKey,
				Op:     placement.In,
				Values: []string{core.EngineTiFlash, core.EngineTiKV},
			},
		},
	})
	re.NoError(err)

	suite.cluster.SetStoreOffline(2)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("replace-rule-offline-peer", op.Desc())
	_, exist := suite.rc.pendingList.Get(1)
	re.False(exist)
}

func (suite *ruleCheckerTestSuite) TestDoNotPreferTiFlashComputeLearnerRuleOverOfflinePeer() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4", core.EngineKey: core.EngineTiFlashCompute})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"host": "host5"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      placement.DefaultRuleID,
		Role:    placement.Voter,
		Count:   3,
	})
	re.NoError(err)
	err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, "witness")
	re.NoError(err)
	err = suite.ruleManager.SetRule(&placement.Rule{
		GroupID: "tiflash-compute",
		ID:      "learner",
		Role:    placement.Learner,
		Count:   1,
		LabelConstraints: []placement.LabelConstraint{
			{
				Key:    core.EngineKey,
				Op:     placement.In,
				Values: []string{core.EngineTiFlashCompute},
			},
		},
	})
	re.NoError(err)

	suite.cluster.SetStoreOffline(2)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("replace-rule-offline-peer", op.Desc())
	_, exist := suite.rc.pendingList.Get(1)
	re.False(exist)
}

func (suite *ruleCheckerTestSuite) TestDoNotPreferTiFlashLearnerOverDownPeer() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4", core.EngineKey: core.EngineTiFlash})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"host": "host5"})
	suite.cluster.AddLeaderRegion(1, 1, 2, 3)
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      placement.DefaultRuleID,
		Role:    placement.Voter,
		Count:   3,
	})
	re.NoError(err)
	err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, "witness")
	re.NoError(err)
	err = suite.ruleManager.SetRule(&placement.Rule{
		GroupID: "tiflash",
		ID:      "learner",
		Role:    placement.Learner,
		Count:   1,
		LabelConstraints: []placement.LabelConstraint{
			{
				Key:    core.EngineKey,
				Op:     placement.In,
				Values: []string{core.EngineTiFlash},
			},
		},
	})
	re.NoError(err)

	suite.cluster.SetStoreDown(2)
	region := suite.cluster.GetRegion(1)
	region = region.Clone(core.WithDownPeers([]*pdpb.PeerStats{
		{Peer: region.GetStorePeer(2), DownSeconds: 60000},
	}))
	suite.cluster.PutRegion(region)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("fast-replace-rule-down-peer", op.Desc())
}

func (suite *ruleCheckerTestSuite) TestFixOfflinePeerWithAvailableWitness() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z2"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddLeaderRegion(1, 1, 3, 4)

	r := suite.cluster.GetRegion(1)
	r = r.Clone(core.WithWitnesses([]*metapb.Peer{r.GetPeer(2)}))
	err := suite.ruleManager.SetRule(&placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      placement.DefaultRuleID,
		Role:    placement.Voter,
		Count:   2,
	})
	re.NoError(err)
	err = suite.ruleManager.SetRule(&placement.Rule{
		GroupID:   placement.DefaultGroupID,
		ID:        "r1",
		Role:      placement.Voter,
		Count:     1,
		IsWitness: true,
	})
	re.NoError(err)
	re.Nil(suite.rc.Check(r))

	suite.cluster.SetStoreOffline(4)
	op := suite.rc.Check(r)
	re.NotNil(op)
	re.Equal("replace-rule-offline-peer", op.Desc())
}

func TestRuleCacheIgnoresDeletedPatrolRegions(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("cache-enabled-%t", enabled), func(t *testing.T) {
			re := require.New(t)
			s := new(ruleCheckerTestSuite)
			s.SetT(t)
			s.SetupTest()
			defer s.TearDownTest()
			s.cluster.SetPlacementRulesCacheEnabled(enabled)
			for id := uint64(1); id <= 3; id++ {
				s.cluster.AddLeaderStore(id, 1)
			}
			const id = uint64(1)
			s.cluster.AddLeaderRegionWithRange(id, "", "", 1, 2, 3)
			region := s.cluster.GetRegion(id).Clone(core.WithIncConfVer(), core.WithIncVersion())
			s.cluster.PutRegion(region)
			re.Nil(s.rc.Check(region))
			re.Equal(enabled, s.ruleManager.CheckIsCachedDirectly(id))

			// A merge removes the region and its cache while a patrol worker
			// still holds the snapshot dispatched before the merge.
			s.cluster.RemoveRegion(region)
			s.ruleManager.InvalidCache(id)
			re.Nil(s.cluster.GetRegion(id))
			re.Nil(s.rc.Check(region))
			re.False(s.ruleManager.CheckIsCachedDirectly(id), "old patrol snapshots must not reinsert deleted regions")
			re.Zero(s.cluster.GetTotalRegionCount())
		})
	}
}

func (suite *ruleCheckerTestSuite) TestRuleCache() {
	re := suite.Require()
	suite.cluster.SetPlacementRulesCacheEnabled(true)
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z2"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"zone": "z3"})
	suite.cluster.AddRegionStore(999, 1)
	suite.cluster.AddLeaderRegion(1, 1, 3, 4)
	rule := &placement.Rule{
		GroupID:        placement.DefaultGroupID,
		ID:             "test",
		Index:          100,
		Override:       true,
		Role:           placement.Voter,
		Count:          3,
		LocationLabels: []string{"zone"},
	}
	err := suite.ruleManager.SetRule(rule)
	re.NoError(err)
	region := suite.cluster.GetRegion(1)
	region = region.Clone(core.WithIncConfVer(), core.WithIncVersion())
	re.Nil(suite.rc.Check(region))

	testCases := []struct {
		name        string
		region      *core.RegionInfo
		stillCached bool
	}{
		{
			name:        placement.DefaultRuleID,
			region:      region,
			stillCached: true,
		},
		{
			name: "region topo changed",
			region: func() *core.RegionInfo {
				return region.Clone(core.WithAddPeer(&metapb.Peer{
					Id:      999,
					StoreId: 999,
					Role:    metapb.PeerRole_Voter,
				}), core.WithIncConfVer())
			}(),
			stillCached: false,
		},
		{
			name: "region leader changed",
			region: region.Clone(
				core.WithLeader(&metapb.Peer{Role: metapb.PeerRole_Voter, Id: 2, StoreId: 3})),
			stillCached: false,
		},
		{
			name: "region have down peers",
			region: region.Clone(core.WithDownPeers([]*pdpb.PeerStats{
				{
					Peer:        region.GetPeer(3),
					DownSeconds: 42,
				},
			})),
			stillCached: false,
		},
	}
	for _, testCase := range testCases {
		suite.T().Log(testCase.name)
		if testCase.stillCached {
			re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/checker/assertShouldCache", "return(true)"))
			suite.rc.Check(testCase.region)
			re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/checker/assertShouldCache"))
		} else {
			re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/checker/assertShouldNotCache", "return(true)"))
			suite.rc.Check(testCase.region)
			re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/checker/assertShouldNotCache"))
		}
	}
}

// Ref https://github.com/tikv/pd/issues/4045
func (suite *ruleCheckerTestSuite) TestSkipFixOrphanPeerIfSelectedPeerIsPendingOrDown() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host2"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4"})
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2, 3, 4)

	// set peer3 and peer4 to pending
	r1 := suite.cluster.GetRegion(1)
	r1 = r1.Clone(core.WithPendingPeers([]*metapb.Peer{r1.GetStorePeer(3), r1.GetStorePeer(4)}))
	suite.cluster.PutRegion(r1)

	// should not remove extra peer
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.Nil(op)

	// set peer3 to down-peer
	r1 = r1.Clone(core.WithPendingPeers([]*metapb.Peer{r1.GetStorePeer(4)}))
	r1 = r1.Clone(core.WithDownPeers([]*pdpb.PeerStats{
		{
			Peer:        r1.GetStorePeer(3),
			DownSeconds: 42,
		},
	}))
	suite.cluster.PutRegion(r1)

	// should not remove extra peer
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.Nil(op)

	// set peer3 to normal
	r1 = r1.Clone(core.WithDownPeers(nil))
	suite.cluster.PutRegion(r1)

	// should remove extra peer now
	var remove operator.RemovePeer
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.IsType(remove, op.Step(0))
	re.Equal("remove-orphan-peer", op.Desc())
}

func (suite *ruleCheckerTestSuite) TestPriorityFitHealthPeers() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4"})
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2, 3, 4)
	r1 := suite.cluster.GetRegion(1)

	// set peer3 to pending
	r1 = r1.Clone(core.WithPendingPeers([]*metapb.Peer{r1.GetPeer(3)}))
	suite.cluster.PutRegion(r1)

	var remove operator.RemovePeer
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.IsType(remove, op.Step(0))
	re.Equal("remove-orphan-peer", op.Desc())

	// set peer3 to down
	r1 = r1.Clone(core.WithDownPeers([]*pdpb.PeerStats{
		{
			Peer:        r1.GetStorePeer(3),
			DownSeconds: 42,
		},
	}))
	r1 = r1.Clone(core.WithPendingPeers(nil))
	suite.cluster.PutRegion(r1)

	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.IsType(remove, op.Step(0))
	re.Equal("remove-orphan-peer", op.Desc())
}

// Ref https://github.com/tikv/pd/issues/4140
func (suite *ruleCheckerTestSuite) TestDemoteVoter() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"zone": "z4"})
	region := suite.cluster.AddLeaderRegion(1, 1, 4)
	rule := &placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      "test",
		Role:    placement.Voter,
		Count:   1,
		LabelConstraints: []placement.LabelConstraint{
			{
				Key:    "zone",
				Op:     placement.In,
				Values: []string{"z1"},
			},
		},
	}
	rule2 := &placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      "test2",
		Role:    placement.Learner,
		Count:   1,
		LabelConstraints: []placement.LabelConstraint{
			{
				Key:    "zone",
				Op:     placement.In,
				Values: []string{"z4"},
			},
		},
	}
	err := suite.ruleManager.SetRule(rule)
	re.NoError(err)
	err = suite.ruleManager.SetRule(rule2)
	re.NoError(err)
	err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, placement.DefaultRuleID)
	re.NoError(err)
	op := suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("fix-demote-voter", op.Desc())
}

func (suite *ruleCheckerTestSuite) TestOfflineAndDownStore() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z4"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z1"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"zone": "z4"})
	region := suite.cluster.AddLeaderRegion(1, 1, 2, 3)
	op := suite.rc.Check(region)
	re.Nil(op)
	// assert rule checker should generate replace offline peer operator after cached
	suite.cluster.SetStoreOffline(1)
	op = suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("replace-rule-offline-peer", op.Desc())
	// re-cache the regionFit
	suite.cluster.SetStoreUp(1)
	op = suite.rc.Check(region)
	re.Nil(op)

	// assert rule checker should generate replace down peer operator after cached
	suite.cluster.SetStoreDown(2)
	region = region.Clone(core.WithDownPeers([]*pdpb.PeerStats{{Peer: region.GetStorePeer(2), DownSeconds: 60000}}))
	op = suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("fast-replace-rule-down-peer", op.Desc())
}

func (suite *ruleCheckerTestSuite) TestPendingList() {
	re := suite.Require()
	// no enough store
	suite.cluster.AddLeaderStore(1, 1)
	suite.cluster.AddLeaderStore(2, 1)
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.Nil(op)
	_, exist := suite.rc.pendingList.Get(1)
	re.True(exist)

	// add more stores
	suite.cluster.AddLeaderStore(3, 1)
	op = suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc())
	re.Equal(constant.High, op.GetPriorityLevel())
	re.Equal(uint64(3), op.Step(0).(operator.AddLearner).ToStore)
	_, exist = suite.rc.pendingList.Get(1)
	re.False(exist)
}

func (suite *ruleCheckerTestSuite) TestLocationLabels() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1", "rack": "r1", "host": "h1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z1", "rack": "r1", "host": "h1"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z1", "rack": "r2", "host": "h1"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"zone": "z1", "rack": "r2", "host": "h1"})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"zone": "z2", "rack": "r3", "host": "h2"})
	suite.cluster.AddLabelsStore(6, 1, map[string]string{"zone": "z2", "rack": "r3", "host": "h2"})
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 1, 2, 5)
	rule1 := &placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      "test1",
		Role:    placement.Leader,
		Count:   1,
		LabelConstraints: []placement.LabelConstraint{
			{
				Key:    "zone",
				Op:     placement.In,
				Values: []string{"z1"},
			},
		},
		LocationLabels: []string{"rack"},
	}
	rule2 := &placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      "test2",
		Role:    placement.Voter,
		Count:   1,
		LabelConstraints: []placement.LabelConstraint{
			{
				Key:    "zone",
				Op:     placement.In,
				Values: []string{"z1"},
			},
		},
		LocationLabels: []string{"rack"},
	}
	rule3 := &placement.Rule{
		GroupID: placement.DefaultGroupID,
		ID:      "test3",
		Role:    placement.Voter,
		Count:   1,
		LabelConstraints: []placement.LabelConstraint{
			{
				Key:    "zone",
				Op:     placement.In,
				Values: []string{"z2"},
			},
		},
		LocationLabels: []string{"rack"},
	}
	err := suite.ruleManager.SetRule(rule1)
	re.NoError(err)
	err = suite.ruleManager.SetRule(rule2)
	re.NoError(err)
	err = suite.ruleManager.SetRule(rule3)
	re.NoError(err)
	err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, placement.DefaultRuleID)
	re.NoError(err)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("move-to-better-location", op.Desc())
}

func (suite *ruleCheckerTestSuite) TestTiFlashLocationLabels() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1", "rack": "r1", "host": "h1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z1", "rack": "r1", "host": "h1"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z1", "rack": "r2", "host": "h1"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"zone": "z1", "rack": "r2", "host": "h1"})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"zone": "z2", "rack": "r3", "host": "h2"})
	suite.cluster.AddLabelsStore(6, 1, map[string]string{"zone": "z2", "rack": "r3", "host": "h2"})
	suite.cluster.AddLabelsStore(7, 1, map[string]string{"engine": "tiflash"})
	suite.cluster.AddRegionWithLearner(1, 1, []uint64{3, 5}, []uint64{7})

	rule1 := &placement.Rule{
		GroupID: "tiflash",
		ID:      "test1",
		Role:    placement.Learner,
		Count:   1,
		LabelConstraints: []placement.LabelConstraint{
			{
				Key:    "engine",
				Op:     placement.In,
				Values: []string{"tiflash"},
			},
		},
	}
	err := suite.ruleManager.SetRule(rule1)
	re.NoError(err)
	rule := suite.ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
	rule.LocationLabels = []string{"zone", "rack", "host"}
	err = suite.ruleManager.SetRule(rule)
	re.NoError(err)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.Nil(op)
}

type ruleCheckerTestAdvancedSuite struct {
	suite.Suite
	cluster     *mockcluster.Cluster
	ruleManager *placement.RuleManager
	rc          *RuleChecker
	ctx         context.Context
	cancel      context.CancelFunc
}

func (suite *ruleCheckerTestAdvancedSuite) SetupTest() {
	cfg := mockconfig.NewTestOptions()
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	suite.cluster = mockcluster.NewCluster(suite.ctx, cfg)
	suite.cluster.SetClusterVersion(versioninfo.MinSupportedVersion(versioninfo.SwitchWitness))
	suite.cluster.SetEnablePlacementRules(true)
	suite.cluster.SetEnableWitness(true)
	suite.cluster.SetEnableUseJointConsensus(true)
	suite.ruleManager = suite.cluster.RuleManager
	suite.rc = NewRuleChecker(suite.ctx, suite.cluster, suite.ruleManager, cache.NewIDTTL(suite.ctx, time.Minute, 3*time.Minute))
}

func (suite *ruleCheckerTestAdvancedSuite) TearDownTest() {
	suite.cancel()
}

func makeStores() placement.StoreSet {
	stores := core.NewStoresInfo()
	now := time.Now()
	for region := 1; region <= 3; region++ {
		for zone := 1; zone <= 5; zone++ {
			for host := 1; host <= 5; host++ {
				id := uint64(region*100 + zone*10 + host)
				labels := map[string]string{
					"region": fmt.Sprintf("region%d", region),
					"zone":   fmt.Sprintf("zone%d", zone),
					"host":   fmt.Sprintf("host%d", host),
				}
				if host == 5 {
					labels["engine"] = "tiflash"
				}
				if zone == 1 && host == 1 {
					labels["type"] = "read"
				}
				stores.PutStore(core.NewStoreInfoWithLabel(id, labels).Clone(core.SetLastHeartbeatTS(now), core.SetStoreState(metapb.StoreState_Up)))
			}
		}
	}
	return stores
}

// example: "1111_leader,1234,2111_learner"
func makeRegion(def string) (*core.RegionInfo, error) {
	var regionMeta metapb.Region
	var leader *metapb.Peer
	for peerDef := range strings.SplitSeq(def, ",") {
		role, idStr := placement.Follower, peerDef
		if strings.Contains(peerDef, "_") {
			splits := strings.Split(peerDef, "_")
			idStr, role = splits[0], placement.PeerRoleType(splits[1])
		}
		id, err := strconv.Atoi(idStr)
		if err != nil {
			return nil, err
		}
		peer := &metapb.Peer{Id: uint64(id), StoreId: uint64(id), Role: role.MetaPeerRole()}
		regionMeta.Peers = append(regionMeta.Peers, peer)
		if role == placement.Leader {
			leader = peer
			regionMeta.Id = peer.Id - 1
		}
	}
	return core.NewRegionInfo(&regionMeta, leader), nil
}

// example: "3/voter/zone=zone1+zone2,rack=rack2/zone,rack,host"
// count role constraints location_labels
func makeRule(def string) (*placement.Rule, error) {
	var (
		rule placement.Rule
		err  error
	)
	splits := strings.Split(def, "/")
	rule.Count, err = strconv.Atoi(splits[0])
	if err != nil {
		return nil, err
	}
	rule.Role = placement.PeerRoleType(splits[1])
	// only support k=v type constraint
	for c := range strings.SplitSeq(splits[2], ",") {
		if c == "" {
			break
		}
		kv := strings.Split(c, "=")
		rule.LabelConstraints = append(rule.LabelConstraints, placement.LabelConstraint{
			Key:    kv[0],
			Op:     "in",
			Values: strings.Split(kv[1], "+"),
		})
	}
	rule.LocationLabels = strings.Split(splits[3], ",")
	return &rule, nil
}

// TestReplaceAnExistingPeerCases address issue: https://github.com/tikv/pd/issues/7185
func (suite *ruleCheckerTestAdvancedSuite) TestReplaceAnExistingPeerCases() {
	re := suite.Require()
	stores := makeStores()
	for _, store := range stores.GetStores() {
		suite.cluster.PutStore(store)
	}

	testCases := []struct {
		region string
		rules  []string
		opStr  string
	}{
		{"111_leader,211,311", []string{"3/voter//", "3/learner/type=read/"}, "replace-rule-swap-fit-peer {mv peer: store [111] to"},
		{"211,311_leader,151", []string{"3/voter//", "3/learner/type=read/"}, "add-rule-peer {add peer: store [111]}"},
		{"111_learner,211,311_leader,151", []string{"3/voter//", "3/learner/type=read/"}, "replace-rule-swap-fit-peer {mv peer: store [211] to"},
		{"111_learner,311_leader,151,351", []string{"3/voter//", "3/learner/type=read/"}, "add-rule-peer {add peer: store [211]}"},
		{"111_learner,211_learner,311_leader,151,351", []string{"3/voter//", "3/learner/type=read/"}, "replace-rule-swap-fit-peer {mv peer: store [311] to"},
		{"111_learner,211_learner,151_leader,252,351", []string{"3/voter//", "3/learner/type=read/"}, "add-rule-peer {add peer: store [311]}"},
		{"111_learner,211_learner,311_learner,151_leader,252,351", []string{"3/voter//", "3/learner/type=read/"}, ""},
	}
	groupName := "a_test"
	for _, cas := range testCases {
		bundle := placement.GroupBundle{
			ID:       groupName,
			Index:    1000,
			Override: true,
			Rules:    make([]*placement.Rule, 0, len(cas.rules)),
		}
		for id, r := range cas.rules {
			rule, err := makeRule(r)
			re.NoError(err)
			rule.ID = fmt.Sprintf("r%d", id)
			bundle.Rules = append(bundle.Rules, rule)
		}
		err := suite.ruleManager.SetGroupBundle(bundle)
		re.NoError(err)
		region, err := makeRegion(cas.region)
		re.NoError(err)
		suite.cluster.PutRegion(region)
		op := suite.rc.Check(region)
		if len(cas.opStr) > 0 {
			re.Contains(op.String(), cas.opStr, cas.opStr)
		}
		err = suite.ruleManager.DeleteGroupBundle(groupName, false)
		re.NoError(err)
	}
}

func (suite *ruleCheckerTestSuite) TestRemoveOrphanPeer() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"zone": "z1", "host": "h1"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"zone": "z1", "host": "h1"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"zone": "z1", "host": "h1"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"zone": "z2", "host": "h1"})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"zone": "z2", "host": "h2"})
	suite.cluster.AddLabelsStore(6, 1, map[string]string{"zone": "z2", "host": "h2"})
	rule := &placement.Rule{
		GroupID: "pd",
		ID:      "test2",
		Role:    placement.Voter,
		Count:   3,
		LabelConstraints: []placement.LabelConstraint{
			{
				Key:    "zone",
				Op:     placement.In,
				Values: []string{"z2"},
			},
		},
	}
	err := suite.ruleManager.SetRule(rule)
	re.NoError(err)
	err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, placement.DefaultRuleID)
	re.NoError(err)

	// case1: regionA has 3 peers but not extra peer can be removed, so it needs to add peer first
	suite.cluster.AddLeaderRegionWithRange(1, "200", "300", 1, 2, 3)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc())

	// case2: regionB has 4 peers and one extra peer can be removed, so it needs to remove extra peer first
	suite.cluster.AddLeaderRegionWithRange(2, "300", "400", 1, 2, 3, 4)
	op = suite.rc.Check(suite.cluster.GetRegion(2))
	re.NotNil(op)
	re.Equal("remove-orphan-peer", op.Desc())
}

func (suite *ruleCheckerTestSuite) TestIssue7808() {
	re := suite.Require()
	suite.cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1", "disk_type": "mix"})
	suite.cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2", "disk_type": "mix"})
	suite.cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3", "disk_type": "ssd"})
	suite.cluster.AddLabelsStore(4, 1, map[string]string{"host": "host4", "disk_type": "ssd"})
	suite.cluster.AddLabelsStore(5, 1, map[string]string{"host": "host5", "disk_type": "ssd"})
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 3, 4, 1)
	err := suite.ruleManager.SetRules([]*placement.Rule{
		{
			GroupID: "pd",
			ID:      "1",
			Role:    placement.Voter,
			Count:   2,
			LabelConstraints: []placement.LabelConstraint{
				{
					Key: "disk_type",
					Values: []string{
						"ssd",
					},
					Op: placement.In,
				},
			},
			LocationLabels: []string{"host"},
			IsolationLevel: "host",
		},
		{
			GroupID: "pd",
			ID:      "2",
			Role:    placement.Follower,
			Count:   1,
			LabelConstraints: []placement.LabelConstraint{
				{
					Key: "disk_type",
					Values: []string{
						"mix",
					},
					Op: placement.In,
				},
			},
			LocationLabels: []string{"host"},
			IsolationLevel: "host",
		},
	})
	re.NoError(err)
	err = suite.ruleManager.DeleteRule(placement.DefaultGroupID, placement.DefaultRuleID)
	re.NoError(err)
	suite.cluster.SetStoreDown(1)
	region := suite.cluster.GetRegion(1)
	downPeer := []*pdpb.PeerStats{
		{Peer: region.GetStorePeer(1), DownSeconds: 6000},
	}
	region = region.Clone(core.WithDownPeers(downPeer))
	suite.cluster.PutRegion(region)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("fast-replace-rule-down-peer", op.Desc())
	re.Contains(op.Brief(), "mv peer: store [1] to [2]")
}

func (suite *ruleCheckerTestSuite) TestFixBetterLocationEngineConstraint() {
	re := suite.Require()

	// Setup stores with different engine types
	suite.cluster.AddLabelsStore(1, 10, map[string]string{"zone": "z1", "host": "host1"})
	suite.cluster.AddLabelsStore(2, 10, map[string]string{"zone": "z2", "host": "host2"})
	suite.cluster.AddLabelsStore(3, 10, map[string]string{"zone": "z2", "host": "host3"})
	suite.cluster.AddLabelsStore(4, 10, map[string]string{"zone": "z2", "host": "host4"})
	suite.cluster.AddLabelsStore(5, 10, map[string]string{"zone": "z3", "host": "host5", "engine": "tiflash"})
	suite.cluster.AddLabelsStore(6, 10, map[string]string{"zone": "z3", "host": "host6", "engine": "tiflash"})
	suite.cluster.AddLabelsStore(7, 10, map[string]string{"zone": "z3", "host": "host7", "engine": "tiflash"})

	// Create a TiKV region on stores 1, 2, 3
	suite.cluster.AddLeaderRegionWithRange(1, "a", "b", 1, 2, 3)

	rule := &placement.Rule{
		GroupID:        placement.DefaultGroupID,
		ID:             placement.DefaultRuleID,
		Index:          0,
		Role:           placement.Voter,
		Count:          3,
		LocationLabels: []string{"zone", "host"},
	}
	err := suite.ruleManager.SetRule(rule)
	re.NoError(err)
	region1 := suite.cluster.GetRegion(1)
	op := suite.rc.Check(region1)
	re.Empty(op)

	ruleTiFlash := &placement.Rule{
		GroupID: "tiflash",
		ID:      "tiflash",
		Index:   40,
		Role:    placement.Learner,
		Count:   3,
		LabelConstraints: []placement.LabelConstraint{
			{
				Key:    "engine",
				Op:     placement.In,
				Values: []string{"tiflash"},
			},
		},
		LocationLabels: []string{"zone", "host"},
	}

	err = suite.ruleManager.SetRule(ruleTiFlash)
	re.NoError(err)
	suite.cluster.AddRegionWithLearner(2, 1, []uint64{2, 3}, []uint64{5, 6, 7})
	region2 := suite.cluster.GetRegion(2)
	op = suite.rc.Check(region2)
	re.Empty(op)
}

func TestRecorderRefreshLooksUpStoreIDNotCount(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster := mockcluster.NewCluster(ctx, mockconfig.NewTestOptions())
	// Store 5 exists and is live -- it's the counter *value* below, not a
	// store ID. Store 999, the counter's real key, is never registered.
	cluster.AddRegionStore(5, 0)

	rec := newRecord()
	rec.offlineLeaderCounter[999] = 5
	rec.lastUpdateTime = time.Now().Add(-offlineCounterTTL - time.Minute)

	// If refresh's loop bound its range variable to the map value instead of
	// the key, it would look up store 5 (found, live) instead of store 999
	// (not found) and wrongly conclude nothing needs cleaning.
	rec.refresh(cluster)

	re.Empty(rec.offlineLeaderCounter)
}

// setupTierZoneCluster creates zones A, B and C, each with one tier=hot store
// (1, 2, 3) and one tier=warm store (4, 5, 6), and a region whose voters are on
// the given stores. A rule requiring three voters in tierValues is installed.
func (suite *ruleCheckerTestSuite) setupTierZoneCluster(isolationLevel string, tierValues []string, storeIDs ...uint64) *placement.Rule {
	re := suite.Require()
	for i, zone := range []string{"A", "B", "C"} {
		suite.cluster.AddLabelsStore(uint64(i+1), 1, map[string]string{"zone": zone, "tier": "hot"})
		suite.cluster.AddLabelsStore(uint64(i+4), 1, map[string]string{"zone": zone, "tier": "warm"})
	}
	suite.cluster.AddLeaderRegionWithRange(1, "", "", storeIDs[0], storeIDs[1:]...)
	rule := &placement.Rule{
		GroupID:          placement.DefaultGroupID,
		ID:               "tier",
		Index:            100,
		Override:         true,
		Role:             placement.Voter,
		Count:            3,
		LocationLabels:   []string{"zone"},
		IsolationLevel:   isolationLevel,
		LabelConstraints: []placement.LabelConstraint{{Key: "tier", Op: placement.In, Values: tierValues}},
	}
	re.NoError(suite.ruleManager.SetRule(rule))
	return rule
}

// applyStepWithJointState applies the current step of op to region. Unlike
// operator.ApplyOperatorStep, it also understands joint consensus steps.
func applyStepWithJointState(re *require.Assertions, region *core.RegionInfo, op *operator.Operator) *core.RegionInfo {
	step := op.Check(region)
	re.NotNil(step)
	setRole := func(r *core.RegionInfo, storeID uint64, role metapb.PeerRole) *core.RegionInfo {
		p := r.GetStorePeer(storeID)
		re.NotNil(p)
		np := &metapb.Peer{Id: p.GetId(), StoreId: storeID, Role: role, IsWitness: p.GetIsWitness()}
		return r.Clone(core.WithRemoveStorePeer(storeID), core.WithAddPeer(np))
	}
	switch s := step.(type) {
	case operator.ChangePeerV2Enter:
		for _, pl := range s.PromoteLearners {
			region = setRole(region, pl.ToStore, metapb.PeerRole_IncomingVoter)
		}
		for _, dv := range s.DemoteVoters {
			region = setRole(region, dv.ToStore, metapb.PeerRole_DemotingVoter)
		}
	case operator.ChangePeerV2Leave:
		for _, pl := range s.PromoteLearners {
			region = setRole(region, pl.ToStore, metapb.PeerRole_Voter)
		}
		for _, dv := range s.DemoteVoters {
			region = setRole(region, dv.ToStore, metapb.PeerRole_Learner)
		}
	default:
		region = operator.ApplyOperatorStep(region, op)
	}
	return region
}

// assertSurvivesZoneLoss asserts that the region keeps a quorum in every
// voting configuration (both halves of a joint configuration) after losing
// any single zone.
func (suite *ruleCheckerTestSuite) assertSurvivesZoneLoss(region *core.RegionInfo, desc string) {
	re := suite.Require()
	var incoming, outgoing []*metapb.Peer
	for _, p := range region.GetPeers() {
		switch p.GetRole() {
		case metapb.PeerRole_Voter:
			incoming = append(incoming, p)
			outgoing = append(outgoing, p)
		case metapb.PeerRole_IncomingVoter:
			incoming = append(incoming, p)
		case metapb.PeerRole_DemotingVoter:
			outgoing = append(outgoing, p)
		}
	}
	leader := region.GetStorePeer(region.GetLeader().GetStoreId())
	re.NotNil(leader, "%s: leader is removed", desc)
	re.NotEqual(metapb.PeerRole_Learner, leader.GetRole(), "%s: leader is a learner", desc)
	zoneOf := func(p *metapb.Peer) string {
		return suite.cluster.GetStore(p.GetStoreId()).GetLabelValue("zone")
	}
	zones := make(map[string]struct{})
	for _, p := range region.GetPeers() {
		zones[zoneOf(p)] = struct{}{}
	}
	for lost := range zones {
		for _, voters := range [][]*metapb.Peer{incoming, outgoing} {
			surviving := 0
			for _, p := range voters {
				if zoneOf(p) != lost {
					surviving++
				}
			}
			re.GreaterOrEqual(surviving, len(voters)/2+1,
				"%s: losing zone %s leaves %d of %d voters in %v", desc, lost, surviving, len(voters), region.GetPeers())
		}
	}
}

// switchTierToWarm changes the label constraint of rule to tier=warm only.
func (suite *ruleCheckerTestSuite) switchTierToWarm(rule *placement.Rule) {
	warm := rule.Clone()
	warm.LabelConstraints[0].Values = []string{"warm"}
	suite.Require().NoError(suite.ruleManager.SetRule(warm))
}

// assertSameZoneSwap asserts that op replaces a hot orphan voter with a warm
// voter in the same zone through a joint consensus change.
// It returns the store of the removed orphan.
func (suite *ruleCheckerTestSuite) assertSameZoneSwap(op *operator.Operator) (removed uint64) {
	re := suite.Require()
	var added uint64
	re.NotNil(op)
	re.Equal("replace-orphan-rule-peer", op.Desc())
	re.Equal(constant.High, op.GetPriorityLevel())
	hasJointStep := false
	for i := range op.Len() {
		switch s := op.Step(i).(type) {
		case operator.AddLearner:
			added = s.ToStore
		case operator.RemovePeer:
			removed = s.FromStore
		case operator.ChangePeerV2Enter:
			hasJointStep = true
		}
	}
	re.True(hasJointStep, "%v", op)
	re.Equal(suite.cluster.GetStore(added).GetLabelValue("zone"), suite.cluster.GetStore(removed).GetLabelValue("zone"))
	re.Equal("warm", suite.cluster.GetStore(added).GetLabelValue("tier"))
	re.Equal("hot", suite.cluster.GetStore(removed).GetLabelValue("tier"))
	return removed
}

// runRuleCheckerUntilStable applies operators from the rule checker step by
// step until it produces no more operators, checking zone fault tolerance
// after every step. It returns the descriptions of the generated operators.
func (suite *ruleCheckerTestSuite) runRuleCheckerUntilStable(region *core.RegionInfo) (*core.RegionInfo, []string) {
	re := suite.Require()
	var descs []string
	for range 10 {
		op := suite.rc.Check(region)
		if op == nil {
			return region, descs
		}
		descs = append(descs, op.Desc())
		for i := 0; op.Check(region) != nil; i++ {
			re.Less(i, 10)
			region = applyStepWithJointState(re, region, op)
			suite.assertSurvivesZoneLoss(region, fmt.Sprintf("%s step %d", op.Desc(), i))
		}
		suite.cluster.PutRegion(region)
	}
	re.FailNow("rule checker did not converge", "%v", descs)
	return nil, nil
}

// See https://github.com/tikv/pd/issues/11790.
func (suite *ruleCheckerTestSuite) TestTierRuleChangeKeepsZoneFaultTolerance() {
	for _, isolationLevel := range []string{"zone", ""} {
		suite.Run("isolation="+isolationLevel, func() {
			// Start every case with a fresh cluster.
			suite.TearDownTest()
			suite.SetupTest()
			re := suite.Require()
			suite.cluster.SetEnableUseJointConsensus(true)
			// A already has its voter on warm, B and C are on hot.
			rule := suite.setupTierZoneCluster(isolationLevel, []string{"hot", "warm"}, 4, 2, 3)
			region := suite.cluster.GetRegion(1)
			re.Nil(suite.rc.Check(region))

			suite.switchTierToWarm(rule)

			// The first operator replaces the orphan voter in the zone of the
			// new peer through a joint consensus change.
			op := suite.rc.Check(region)
			re.NotNil(op)
			suite.assertSameZoneSwap(op)

			region, descs := suite.runRuleCheckerUntilStable(region)
			re.Equal([]string{"replace-orphan-rule-peer", "replace-orphan-rule-peer"}, descs)
			re.ElementsMatch([]uint64{4, 5, 6}, storeIDsOf(region.GetVoters()))
			re.Len(region.GetPeers(), 3)
		})
	}
}

// All voters move from hot to warm. Without hard zone isolation, every new
// warm voter replaces the hot voter in its zone.
func (suite *ruleCheckerTestSuite) TestDisjointTierRuleChangeKeepsZoneFaultTolerance() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	rule := suite.setupTierZoneCluster("", []string{"hot"}, 1, 2, 3)
	region := suite.cluster.GetRegion(1)
	re.Nil(suite.rc.Check(region))

	suite.switchTierToWarm(rule)
	region, descs := suite.runRuleCheckerUntilStable(region)
	re.Equal([]string{"replace-orphan-rule-peer", "replace-orphan-rule-peer", "replace-orphan-rule-peer"}, descs)
	re.ElementsMatch([]uint64{4, 5, 6}, storeIDsOf(region.GetVoters()))
	re.Len(region.GetPeers(), 3)
}

func (suite *ruleCheckerTestSuite) TestTierRuleChangeWithoutJointConsensus() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(false)
	rule := suite.setupTierZoneCluster("zone", []string{"hot", "warm"}, 4, 2, 3)
	region := suite.cluster.GetRegion(1)
	re.Nil(suite.rc.Check(region))

	suite.switchTierToWarm(rule)
	// Without joint consensus, a peer cannot be replaced atomically, and
	// removing the orphan voter first would leave only two voters, so the rule
	// checker still adds the rule peer first.
	op := suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc())
	re.Equal(2, op.Len())
	re.IsType(operator.AddLearner{}, op.Step(0))
	re.IsType(operator.PromoteLearner{}, op.Step(1))

	// It still converges to the target placement.
	for range 10 {
		op = suite.rc.Check(region)
		if op == nil {
			break
		}
		operator.ApplyOperator(suite.cluster, op)
		region = suite.cluster.GetRegion(1)
	}
	re.Nil(op)
	re.ElementsMatch([]uint64{4, 5, 6}, storeIDsOf(region.GetPeers()))
}

func (suite *ruleCheckerTestSuite) TestAddRulePeerWithoutOrphanPeerInJointConsensus() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	// Two warm voters in A and B, and no orphan peer.
	suite.setupTierZoneCluster("zone", []string{"warm"}, 4, 5)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc())
	re.Equal(uint64(6), op.Step(0).(operator.AddLearner).ToStore)
	re.IsType(operator.PromoteLearner{}, op.Step(1))
}

func (suite *ruleCheckerTestSuite) TestAddRulePeerWithLearnerOrphanPeerInJointConsensus() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	suite.setupTierZoneCluster("zone", []string{"warm"}, 4, 5)
	// A learner orphan does not vote, so it is not replaced by the new voter.
	region := suite.cluster.GetRegion(1)
	region = region.Clone(core.WithAddPeer(&metapb.Peer{Id: 100, StoreId: 3, Role: metapb.PeerRole_Learner}))
	suite.cluster.PutRegion(region)
	op := suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc())
	re.Equal(uint64(6), op.Step(0).(operator.AddLearner).ToStore)
}

// An orphan is not swapped out while another rule of the region is
// unsatisfied, because fixOrphanPeers keeps orphans as extra replicas then.
func (suite *ruleCheckerTestSuite) TestReplaceOrphanRulePeerKeepsOrphanWhenOtherRuleUnsatisfied() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	rule := suite.setupTierZoneCluster("zone", []string{"hot", "warm"}, 4, 2, 3)
	// The region has no tier=cold peer yet, so this rule is unsatisfied.
	suite.cluster.AddLabelsStore(7, 1, map[string]string{"zone": "A", "tier": "cold"})
	re.NoError(suite.ruleManager.SetRule(&placement.Rule{
		GroupID:          placement.DefaultGroupID,
		ID:               "cold-learner",
		Index:            101,
		Role:             placement.Learner,
		Count:            1,
		LabelConstraints: []placement.LabelConstraint{{Key: "tier", Op: placement.In, Values: []string{"cold"}}},
	}))
	suite.switchTierToWarm(rule)
	// An extra hot learner keeps the region at its target replica count, so
	// the region is not under-replicated and only the unsatisfied rule
	// prevents the swap.
	region := suite.cluster.GetRegion(1)
	region = region.Clone(core.WithAddPeer(&metapb.Peer{Id: 100, StoreId: 1, Role: metapb.PeerRole_Learner}))
	suite.cluster.PutRegion(region)
	fit := suite.ruleManager.FitRegion(suite.cluster, region)
	re.Len(fit.RuleFits, 2)
	re.False(fit.RuleFits[1].IsSatisfied())
	re.Len(fit.OrphanPeers, 3)
	re.Zero(fit.ExtraCount())

	op := suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc())
	re.IsType(operator.AddLearner{}, op.Step(0))
	re.IsType(operator.PromoteLearner{}, op.Step(1))
}

// An orphan on an offline store that is still connected can be swapped.
func (suite *ruleCheckerTestSuite) TestReplaceOrphanRulePeerOnOfflineStore() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	rule := suite.setupTierZoneCluster("zone", []string{"hot", "warm"}, 4, 2, 3)
	suite.cluster.SetStoreOffline(2)
	suite.cluster.SetStoreOffline(3)
	re.False(suite.cluster.GetStore(2).IsDisconnected())
	suite.switchTierToWarm(rule)
	region := suite.cluster.GetRegion(1)
	removed := suite.assertSameZoneSwap(suite.rc.Check(region))
	re.True(suite.cluster.GetStore(removed).IsRemoving())

	region, descs := suite.runRuleCheckerUntilStable(region)
	re.Equal([]string{"replace-orphan-rule-peer", "replace-orphan-rule-peer"}, descs)
	re.ElementsMatch([]uint64{4, 5, 6}, storeIDsOf(region.GetPeers()))
}

// An orphan on a store without location labels must not tie with the orphan
// in the target's zone. StoreInfo.CompareLocation treats an unset label as a
// match, so the unlabeled orphan, listed first, would be chosen and the region
// would keep two voters in the target's zone.
func (suite *ruleCheckerTestSuite) TestReplaceOrphanRulePeerPrefersLabeledSameZoneOrphan() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	// A warm voter in zone A (4), and hot voters on store 7, which has no zone
	// label, and on store 2 in zone B. Store 6 is down, so the first warm voter
	// to add goes to zone B (store 5).
	suite.cluster.AddLabelsStore(7, 1, map[string]string{"tier": "hot"})
	rule := suite.setupTierZoneCluster("zone", []string{"hot", "warm"}, 4, 7, 2)
	suite.cluster.SetStoreDown(6)
	suite.switchTierToWarm(rule)
	region := suite.cluster.GetRegion(1)
	re.Equal([]uint64{4, 7, 2}, storeIDsOf(region.GetPeers()))
	removed := suite.assertSameZoneSwap(suite.rc.Check(region))
	re.Equal(uint64(2), removed)
}

// An orphan on a disconnected store is not swapped: the region is unhealthy,
// so the rule checker keeps the old add-then-remove behavior.
func (suite *ruleCheckerTestSuite) TestReplaceOrphanRulePeerSkipsDisconnectedOrphan() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	rule := suite.setupTierZoneCluster("zone", []string{"hot", "warm"}, 4, 2, 3)
	suite.cluster.SetStoreDisconnect(2)
	re.True(suite.cluster.GetStore(2).IsDisconnected())
	suite.switchTierToWarm(rule)
	op := suite.rc.Check(suite.cluster.GetRegion(1))
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc())
}

// A down orphan is not swapped; fixOrphanPeers removes it instead.
func (suite *ruleCheckerTestSuite) TestReplaceOrphanRulePeerSkipsDownOrphan() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	rule := suite.setupTierZoneCluster("zone", []string{"hot", "warm"}, 4, 2, 3)
	suite.switchTierToWarm(rule)
	region := suite.cluster.GetRegion(1)
	region = region.Clone(core.WithDownPeers([]*pdpb.PeerStats{{Peer: region.GetStorePeer(2), DownSeconds: 600}}))
	suite.cluster.PutRegion(region)
	op := suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("remove-unhealthy-orphan-peer", op.Desc())
	re.Equal(uint64(2), op.Step(0).(operator.RemovePeer).FromStore)
}

// The orphan to swap out may be the leader. The operator must move the
// leadership away before the old leader is demoted and removed.
func (suite *ruleCheckerTestSuite) TestReplaceOrphanRulePeerWhenOrphanIsLeader() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	// Both hot orphans lead in turn, so one of the swaps removes the leader.
	for _, leaderStore := range []uint64{2, 3} {
		suite.TearDownTest()
		suite.SetupTest()
		suite.cluster.SetEnableUseJointConsensus(true)
		followers := []uint64{4, 2, 3}
		for i, id := range followers {
			if id == leaderStore {
				followers = append(followers[:i], followers[i+1:]...)
				break
			}
		}
		rule := suite.setupTierZoneCluster("zone", []string{"hot", "warm"}, append([]uint64{leaderStore}, followers...)...)
		suite.switchTierToWarm(rule)
		region := suite.cluster.GetRegion(1)
		re.Equal(leaderStore, region.GetLeader().GetStoreId())

		transferredFromOrphan := false
		for range 3 {
			op := suite.rc.Check(region)
			if op == nil {
				break
			}
			removed := suite.assertSameZoneSwap(op)
			for i := range op.Len() {
				if tl, ok := op.Step(i).(operator.TransferLeader); ok && removed == leaderStore && tl.FromStore == leaderStore {
					transferredFromOrphan = true
				}
			}
			// assertSurvivesZoneLoss also checks that the leader is never a
			// learner, and ApplyOperatorStep panics if the leader is removed.
			for i := 0; op.Check(region) != nil; i++ {
				re.Less(i, 10)
				region = applyStepWithJointState(re, region, op)
				suite.assertSurvivesZoneLoss(region, fmt.Sprintf("%s step %d", op.Desc(), i))
			}
			suite.cluster.PutRegion(region)
		}
		re.True(transferredFromOrphan, "leader store %d", leaderStore)
		re.Nil(suite.rc.Check(region))
		re.ElementsMatch([]uint64{4, 5, 6}, storeIDsOf(region.GetPeers()))
		re.Contains([]uint64{4, 5, 6}, region.GetLeader().GetStoreId())
	}
}

// applyOperatorWithZoneLoss applies op to region step by step and checks
// after every step that the region survives the loss of any single zone.
func (suite *ruleCheckerTestSuite) applyOperatorWithZoneLoss(region *core.RegionInfo, op *operator.Operator) *core.RegionInfo {
	re := suite.Require()
	for i := 0; op.Check(region) != nil; i++ {
		re.Less(i, 10)
		region = applyStepWithJointState(re, region, op)
		suite.assertSurvivesZoneLoss(region, fmt.Sprintf("%s step %d", op.Desc(), i))
	}
	return region
}

// setupFixedAndMigrateRules creates the given stores, labeled with zone and
// tier, and region 1 with its leader on store 2 and voters on stores 1, 3
// and 4. A "fixed" rule keeps two voters on tier=fixed stores and a "migrate"
// rule two voters on tier=hot stores, and both are satisfied.
func (suite *ruleCheckerTestSuite) setupFixedAndMigrateRules(stores []tierZoneStore) *placement.Rule {
	re := suite.Require()
	for i, s := range stores {
		suite.cluster.AddLabelsStore(uint64(i+1), s.load, map[string]string{"zone": s.zone, "tier": s.tier})
	}
	suite.cluster.AddLeaderRegionWithRange(1, "", "", 2, 1, 3, 4)
	fixed := &placement.Rule{
		GroupID: placement.DefaultGroupID, ID: "fixed", Index: 100, Override: true,
		Role: placement.Voter, Count: 2, LocationLabels: []string{"zone"},
		LabelConstraints: []placement.LabelConstraint{{Key: "tier", Op: placement.In, Values: []string{"fixed"}}},
	}
	migrate := &placement.Rule{
		GroupID: placement.DefaultGroupID, ID: "migrate", Index: 101,
		Role: placement.Voter, Count: 2, LocationLabels: []string{"zone"},
		LabelConstraints: []placement.LabelConstraint{{Key: "tier", Op: placement.In, Values: []string{"hot"}}},
	}
	re.NoError(suite.ruleManager.SetRule(fixed))
	re.NoError(suite.ruleManager.SetRule(migrate))
	re.Nil(suite.rc.Check(suite.cluster.GetRegion(1)))
	return migrate
}

type tierZoneStore struct {
	zone, tier string
	load       int
}

// The first warm voter goes to zone B, which already holds a voter of another
// rule, while the orphans are in zones A and D. Swapping either orphan would
// leave two of four voters in zone B, so losing zone B would lose the quorum
// during and after the joint change. The rule checker adds the voter first
// instead, and the region keeps a quorum after losing any zone.
func (suite *ruleCheckerTestSuite) TestReplaceOrphanRulePeerFallsBackWhenSwapWeakensZoneFaultTolerance() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	migrate := suite.setupFixedAndMigrateRules([]tierZoneStore{
		{"A", "hot", 1}, {"B", "fixed", 1}, {"C", "fixed", 1}, {"D", "hot", 1},
		{"B", "warm", 1}, {"E", "warm", 2},
	})
	suite.switchTierToWarm(migrate)
	region := suite.cluster.GetRegion(1)
	fit := suite.ruleManager.FitRegion(suite.cluster, region)
	re.Zero(fit.ExtraCount())
	re.Len(fit.OrphanPeers, 2)

	op := suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc(), "%v", op)
	re.Equal(uint64(5), op.Step(0).(operator.AddLearner).ToStore)
	suite.applyOperatorWithZoneLoss(region, op)
}

// Migrating two hot voters to three warm voters, where the first warm voter
// goes to zone B, which already holds a voter of another rule. The region is
// short of a voter, so it grows first, and later cross-zone swaps are only
// done while the region still survives the loss of any zone.
func (suite *ruleCheckerTestSuite) TestGrowingTierRuleChangeKeepsZoneFaultTolerance() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	migrate := suite.setupFixedAndMigrateRules([]tierZoneStore{
		{"A", "hot", 1}, {"B", "fixed", 1}, {"C", "fixed", 1}, {"D", "hot", 1},
		{"B", "warm", 1}, {"E", "warm", 2}, {"F", "warm", 3},
	})
	warm := migrate.Clone()
	warm.Count = 3
	warm.LabelConstraints[0].Values = []string{"warm"}
	re.NoError(suite.ruleManager.SetRule(warm))
	region := suite.cluster.GetRegion(1)

	op := suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc(), "%v", op)
	re.Equal(uint64(5), op.Step(0).(operator.AddLearner).ToStore)

	region, descs := suite.runRuleCheckerUntilStable(region)
	re.Equal([]string{"add-rule-peer", "replace-orphan-rule-peer", "replace-orphan-rule-peer"}, descs)
	re.ElementsMatch([]uint64{2, 3, 5, 6, 7}, storeIDsOf(region.GetVoters()))
	re.Len(region.GetPeers(), 5)
}

// setupUnderReplicatedTierRule moves the region from setupTierZoneCluster to a
// rule that asks for count warm voters, so the region is short of a voter.
// Only the warm store addStore stays up, so the rule checker adds the warm
// voter there. Store 7 is a warm store in zone D.
func (suite *ruleCheckerTestSuite) setupUnderReplicatedTierRule(count int, addStore uint64, storeIDs ...uint64) *core.RegionInfo {
	re := suite.Require()
	rule := suite.setupTierZoneCluster("", []string{"hot", "warm"}, storeIDs...)
	suite.cluster.AddLabelsStore(7, 1, map[string]string{"zone": "D", "tier": "warm"})
	for _, id := range []uint64{5, 6, 7} {
		if id != addStore {
			suite.cluster.SetStoreDown(id)
		}
	}
	warm := rule.Clone()
	warm.Count = count
	warm.LabelConstraints[0].Values = []string{"warm"}
	re.NoError(suite.ruleManager.SetRule(warm))
	region := suite.cluster.GetRegion(1)
	fit := suite.ruleManager.FitRegion(suite.cluster, region)
	re.Equal(-1, fit.ExtraCount())
	re.NotEmpty(fit.OrphanPeers)
	return region
}

// An under-replicated region with an orphan voter grows back to its replica
// count with add-rule-peer before any orphan is swapped, as long as the extra
// voter does not weaken zone fault tolerance.
func (suite *ruleCheckerTestSuite) TestAddRulePeerFirstWhenUnderReplicatedInJointConsensus() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	// Two voters in zones A and B, and the rule asks for three. The swap
	// would keep two voters.
	region := suite.setupUnderReplicatedTierRule(3, 5, 4, 2)
	op := suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc(), "%v", op)
	re.Equal(uint64(5), op.Step(0).(operator.AddLearner).ToStore)
	operator.ApplyOperator(suite.cluster, op)
	re.Len(suite.cluster.GetRegion(1).GetVoters(), 3)

	// Three voters in zones A, B and C, and the rule asks for four. The new
	// voter goes to zone D, so adding it keeps the zone fault tolerance.
	suite.TearDownTest()
	suite.SetupTest()
	suite.cluster.SetEnableUseJointConsensus(true)
	region = suite.setupUnderReplicatedTierRule(4, 7, 4, 2, 3)
	op = suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc(), "%v", op)
	re.Equal(uint64(7), op.Step(0).(operator.AddLearner).ToStore)
	region = suite.applyOperatorWithZoneLoss(region, op)
	re.Len(region.GetVoters(), 4)
}

// When the voter to add to an under-replicated region lands in the zone of an
// orphan voter, adding it first would leave two of four voters in that zone,
// so the orphan is still swapped out in the same joint change.
func (suite *ruleCheckerTestSuite) TestReplaceOrphanRulePeerWhenGrowingWouldWeakenZoneFaultTolerance() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	region := suite.setupUnderReplicatedTierRule(4, 5, 4, 2, 3)
	op := suite.rc.Check(region)
	re.Equal(uint64(2), suite.assertSameZoneSwap(op))
	region = suite.applyOperatorWithZoneLoss(region, op)
	re.ElementsMatch([]uint64{4, 5, 3}, storeIDsOf(region.GetVoters()))
}

func TestKeepsFaultTolerance(t *testing.T) {
	re := require.New(t)
	store := func(id uint64, zone, rack string) *core.StoreInfo {
		labels := map[string]string{}
		if zone != "" {
			labels["zone"] = zone
		}
		if rack != "" {
			labels["rack"] = rack
		}
		return core.NewStoreInfoWithLabel(id, labels)
	}
	labels := []string{"zone", "rack"}
	a1, a2 := store(1, "A", "r1"), store(2, "A", "r2")
	b1, b2 := store(3, "B", "r1"), store(4, "B", "r1")
	c1, d1, e1 := store(5, "C", "r1"), store(6, "D", "r1"), store(7, "E", "r1")
	unlabeled := store(8, "", "")
	testCases := []struct {
		name     string
		from, to []*core.StoreInfo
		labels   []string
		expected bool
	}{
		{"same zone", []*core.StoreInfo{a1, b1, c1}, []*core.StoreInfo{a1, b2, c1}, labels, true},
		{"new zone", []*core.StoreInfo{a1, b1, c1}, []*core.StoreInfo{a1, b1, d1}, labels, true},
		{"second voter in a zone of three voters", []*core.StoreInfo{a1, b1, c1}, []*core.StoreInfo{a1, b1, b2}, labels, false},
		{"second voter in a zone of four voters", []*core.StoreInfo{a1, b1, c1, d1}, []*core.StoreInfo{b2, b1, c1, d1}, labels, false},
		{"second voter in a zone of five voters", []*core.StoreInfo{a1, b1, c1, d1, e1}, []*core.StoreInfo{b2, b1, c1, d1, e1}, labels, true},
		{"zone is already lost", []*core.StoreInfo{a1, a2, b1}, []*core.StoreInfo{a1, a2, c1}, labels, true},
		{"second voter in a rack", []*core.StoreInfo{a1, a2, b1}, []*core.StoreInfo{a2, store(9, "A", "r2"), b1}, labels, false},
		{"unlabeled store is its own domain", []*core.StoreInfo{a1, b1, c1}, []*core.StoreInfo{a1, b1, unlabeled}, labels, true},
		{"two voters lose any store", []*core.StoreInfo{a1, b1}, []*core.StoreInfo{a1, c1}, labels, false},
		{"no location labels", []*core.StoreInfo{a1, b1, c1}, []*core.StoreInfo{a1, b2, c1}, nil, true},
		{"labels are case insensitive", []*core.StoreInfo{a1, b1, c1}, []*core.StoreInfo{a1, store(10, "b", "R1"), c1}, labels, true},
		{"labels fold like CompareLocation", []*core.StoreInfo{a1, store(11, "Σ", "r1"), b1}, []*core.StoreInfo{store(12, "ς", "r1"), store(11, "Σ", "r1"), b1}, labels, false},
	}
	for _, tc := range testCases {
		re.Equal(tc.expected, keepsFaultTolerance(tc.from, tc.to, tc.labels), tc.name)
	}
}

// A replace-orphan-rule-peer operator can be lost after its learner caught
// up but before the joint change, for example when the scheduling leader
// restarts. The rule checker must then promote the learner and remove the
// orphan voter in one joint change: promoting the learner on its own gives
// zone B two of four voters, and losing zone B loses the quorum.
func (suite *ruleCheckerTestSuite) TestReplaceOrphanRulePeerResumesInterruptedMove() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	// Only the voter in zone B is on hot.
	rule := suite.setupTierZoneCluster("", []string{"hot", "warm"}, 4, 2, 6)
	suite.switchTierToWarm(rule)
	region := suite.cluster.GetRegion(1)
	op := suite.rc.Check(region)
	re.Equal(uint64(2), suite.assertSameZoneSwap(op))
	re.IsType(operator.AddLearner{}, op.Step(0))

	// The learner on store 5 has caught up and the operator is gone.
	region = operator.ApplyOperatorStep(region, op)
	re.Equal([]uint64{5}, storeIDsOf(region.GetLearners()))
	re.Empty(region.GetPendingPeers())
	suite.cluster.PutRegion(region)

	op = suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("replace-orphan-with-learner", op.Desc())
	re.Equal(constant.High, op.GetPriorityLevel())
	hasJointStep := false
	var removed uint64
	for i := range op.Len() {
		switch s := op.Step(i).(type) {
		case operator.ChangePeerV2Enter:
			hasJointStep = true
			re.Len(s.PromoteLearners, 1)
			re.Equal(uint64(5), s.PromoteLearners[0].ToStore)
		case operator.RemovePeer:
			removed = s.FromStore
		case operator.PromoteLearner:
			re.Failf("learner promoted on its own", "%v", op)
		}
	}
	re.True(hasJointStep, "%v", op)
	re.Equal(uint64(2), removed)

	region, descs := suite.runRuleCheckerUntilStable(region)
	re.Equal([]string{"replace-orphan-with-learner"}, descs)
	re.ElementsMatch([]uint64{4, 5, 6}, storeIDsOf(region.GetVoters()))
	re.Len(region.GetPeers(), 3)
}

// exhaustRemovePeerLimit uses up the remove-peer budget of the store.
func (suite *ruleCheckerTestSuite) exhaustRemovePeerLimit(storeID uint64) {
	re := suite.Require()
	suite.cluster.SetStoreLimit(storeID, storelimit.RemovePeer, 0.00006)
	suite.cluster.ResetStoreLimit(storeID, storelimit.RemovePeer, 0.000001)
	re.True(suite.cluster.GetStore(storeID).GetStoreLimit().Take(storelimit.RegionInfluence[storelimit.RemovePeer], storelimit.RemovePeer, constant.High))
}

func removedStoreOf(op *operator.Operator) uint64 {
	for i := range op.Len() {
		if s, ok := op.Step(i).(operator.RemovePeer); ok {
			return s.FromStore
		}
	}
	return 0
}

// The operator controller rejects a swap while the orphan's store is out of
// remove-peer budget. The rule checker then swaps another orphan that keeps
// fault tolerance, or adds the rule peer when that keeps fault tolerance,
// instead of proposing the rejected swap again.
func (suite *ruleCheckerTestSuite) TestReplaceOrphanRulePeerAvoidsOrphanOutOfRemovePeerLimit() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	// Voters in A (warm), B and C (hot); the only warm store left is in zone D.
	rule := suite.setupTierZoneCluster("", []string{"hot", "warm"}, 4, 2, 3)
	suite.cluster.AddLabelsStore(7, 1, map[string]string{"zone": "D", "tier": "warm"})
	suite.cluster.SetStoreDown(5)
	suite.cluster.SetStoreDown(6)
	suite.switchTierToWarm(rule)
	region := suite.cluster.GetRegion(1).Clone(core.SetApproximateSize(96), core.SetApproximateKeys(1000))
	suite.cluster.PutRegion(region)
	streams := hbstream.NewTestHeartbeatStreams(suite.ctx, suite.cluster, false)
	oc := operator.NewController(suite.ctx, suite.cluster.GetBasicCluster(), suite.cluster.GetSharedConfig(), streams)

	op := suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("replace-orphan-rule-peer", op.Desc())
	re.Equal(uint64(2), removedStoreOf(op))

	// Store 2 is out of budget: swap the orphan on store 3 instead.
	suite.exhaustRemovePeerLimit(2)
	op = suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("replace-orphan-rule-peer", op.Desc())
	re.Equal(uint64(3), removedStoreOf(op))
	re.False(oc.ExceedStoreLimit(op))

	// Both are out of budget: A, B, C and D can each lose a zone, so add the
	// rule peer first and remove an orphan later.
	suite.exhaustRemovePeerLimit(3)
	op = suite.rc.Check(region)
	re.NotNil(op)
	re.Equal("add-rule-peer", op.Desc())
	re.False(oc.ExceedStoreLimit(op))
}

// When the only orphan that can be swapped is out of remove-peer budget and
// adding the rule peer alone would weaken fault tolerance, the rule checker
// keeps proposing the swap and waits for the budget.
func (suite *ruleCheckerTestSuite) TestReplaceOrphanRulePeerWaitsForRemovePeerLimit() {
	re := suite.Require()
	suite.cluster.SetEnableUseJointConsensus(true)
	rule := suite.setupTierZoneCluster("", []string{"hot", "warm"}, 4, 2, 6)
	suite.switchTierToWarm(rule)
	region := suite.cluster.GetRegion(1).Clone(core.SetApproximateSize(96), core.SetApproximateKeys(1000))
	suite.cluster.PutRegion(region)

	suite.exhaustRemovePeerLimit(2)
	op := suite.rc.Check(region)
	re.Equal(uint64(2), suite.assertSameZoneSwap(op))
}

func TestSharedLocationLabels(t *testing.T) {
	re := require.New(t)
	labels := []string{"zone", "rack", "host"}
	target := core.NewStoreInfoWithLabel(1, map[string]string{"zone": "A", "rack": "r1", "host": "h1"})
	testCases := []struct {
		labels   map[string]string
		expected int
	}{
		{map[string]string{"zone": "A", "rack": "r1", "host": "h1"}, 3},
		{map[string]string{"zone": "a", "rack": "R1", "host": "h2"}, 2},
		{map[string]string{"zone": "A", "host": "h1"}, 1},
		{map[string]string{"zone": "B", "rack": "r1", "host": "h1"}, 0},
		{map[string]string{}, 0},
	}
	for _, tc := range testCases {
		re.Equal(tc.expected, sharedLocationLabels(core.NewStoreInfoWithLabel(2, tc.labels), target, labels), "%v", tc.labels)
	}
	re.Zero(sharedLocationLabels(nil, target, labels))
	re.Zero(sharedLocationLabels(target, nil, labels))
}

func storeIDsOf(peers []*metapb.Peer) []uint64 {
	ids := make([]uint64, 0, len(peers))
	for _, p := range peers {
		ids = append(ids, p.GetStoreId())
	}
	return ids
}
