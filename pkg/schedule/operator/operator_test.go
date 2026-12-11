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

package operator

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/config"
)

type operatorTestSuite struct {
	suite.Suite

	cluster *mockcluster.Cluster
	ctx     context.Context
	cancel  context.CancelFunc
}

func TestOperatorTestSuite(t *testing.T) {
	suite.Run(t, new(operatorTestSuite))
}

func TestAdjustStepCostUsesRegionKeys(t *testing.T) {
	tests := []struct {
		size int64
		keys int64
		cost int64
	}{
		{size: 1, keys: 0, cost: 0},
		{size: 1, keys: 1, cost: storelimit.SmallRegionInfluence[storelimit.AddPeer]},
		{size: 1, keys: 2, cost: storelimit.SmallRegionInfluence[storelimit.AddPeer]},
		{size: 2, keys: 1, cost: storelimit.SmallRegionInfluence[storelimit.AddPeer]},
		{size: 21, keys: 2, cost: storelimit.RegionInfluence[storelimit.AddPeer]},
	}
	for _, tt := range tests {
		var influence StoreInfluence
		influence.AdjustStepCost(storelimit.AddPeer, tt.size, tt.keys)
		require.Equal(t, tt.cost, influence.GetStepCost(storelimit.AddPeer))
	}
}

func TestPeerInfluenceUsesRegionKeys(t *testing.T) {
	region := newTestRegion(1, 1, [2]uint64{1, 1}, [2]uint64{2, 2}).Clone(
		core.SetApproximateSize(1),
		core.SetApproximateKeys(2),
	)

	addInfluence := NewOpInfluence()
	AddPeer{ToStore: 3}.Influence(addInfluence, region)
	require.Equal(t, storelimit.SmallRegionInfluence[storelimit.AddPeer], addInfluence.GetStoreInfluence(3).GetStepCost(storelimit.AddPeer))

	addLearnerInfluence := NewOpInfluence()
	AddLearner{ToStore: 3}.Influence(addLearnerInfluence, region)
	require.Equal(t, storelimit.SmallRegionInfluence[storelimit.AddPeer], addLearnerInfluence.GetStoreInfluence(3).GetStepCost(storelimit.AddPeer))

	removeInfluence := NewOpInfluence()
	RemovePeer{FromStore: 1}.Influence(removeInfluence, region)
	require.Equal(t, storelimit.SmallRegionInfluence[storelimit.RemovePeer], removeInfluence.GetStoreInfluence(1).GetStepCost(storelimit.RemovePeer))

	witnessInfluence := NewOpInfluence()
	BecomeWitness{StoreID: 1, PeerID: 1}.Influence(witnessInfluence, region)
	require.Equal(t, storelimit.SmallRegionInfluence[storelimit.RemovePeer], witnessInfluence.GetStoreInfluence(1).GetStepCost(storelimit.RemovePeer))

	nonWitnessInfluence := NewOpInfluence()
	BecomeNonWitness{StoreID: 1, PeerID: 1}.Influence(nonWitnessInfluence, region)
	require.Equal(t, storelimit.SmallRegionInfluence[storelimit.AddPeer], nonWitnessInfluence.GetStoreInfluence(1).GetStepCost(storelimit.AddPeer))
}

func (suite *operatorTestSuite) SetupTest() {
	cfg := mockconfig.NewTestOptions()
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	suite.cluster = mockcluster.NewCluster(suite.ctx, cfg)
	suite.cluster.SetMaxMergeRegionSize(2)
	suite.cluster.SetMaxMergeRegionKeys(2)
	suite.cluster.SetLabelProperty(config.RejectLeader, "reject", "leader")
	stores := map[uint64][]string{
		1: {}, 2: {}, 3: {}, 4: {}, 5: {}, 6: {},
		7: {"reject", "leader"},
		8: {"reject", "leader"},
	}
	for storeID, labels := range stores {
		suite.cluster.PutStoreWithLabels(storeID, labels...)
	}
}

func (suite *operatorTestSuite) TearDownTest() {
	suite.cancel()
}

func newTestRegion(regionID uint64, leaderPeer uint64, peers ...[2]uint64) *core.RegionInfo {
	var (
		region metapb.Region
		leader *metapb.Peer
	)
	region.Id = regionID
	for i := range peers {
		peer := &metapb.Peer{
			Id:      peers[i][1],
			StoreId: peers[i][0],
		}
		region.Peers = append(region.Peers, peer)
		if peer.GetId() == leaderPeer {
			leader = peer
		}
	}
	regionInfo := core.NewRegionInfo(&region, leader, core.SetApproximateSize(50), core.SetApproximateKeys(50))
	return regionInfo
}

func (suite *operatorTestSuite) TestOperatorStep() {
	re := suite.Require()
	region := newTestRegion(1, 1, [2]uint64{1, 1}, [2]uint64{2, 2})
	re.False(TransferLeader{FromStore: 1, ToStore: 2}.IsFinish(region))
	re.True(TransferLeader{FromStore: 2, ToStore: 1}.IsFinish(region))
	re.False(AddPeer{ToStore: 3, PeerID: 3}.IsFinish(region))
	re.True(AddPeer{ToStore: 1, PeerID: 1}.IsFinish(region))
	re.False(RemovePeer{FromStore: 1}.IsFinish(region))
	re.True(RemovePeer{FromStore: 3}.IsFinish(region))
}

func checkSteps(re *require.Assertions, op *Operator, steps []OpStep) {
	re.Len(steps, op.Len())
	for i := range steps {
		re.Equal(steps[i], op.Step(i))
	}
}

func (suite *operatorTestSuite) TestOperator() {
	re := suite.Require()
	region := newTestRegion(1, 1, [2]uint64{1, 1}, [2]uint64{2, 2})
	// addPeer1, transferLeader1, removePeer3
	steps := []OpStep{
		AddPeer{ToStore: 1, PeerID: 1},
		TransferLeader{FromStore: 3, ToStore: 1},
		RemovePeer{FromStore: 3},
	}
	op := NewTestOperator(1, &metapb.RegionEpoch{}, OpAdmin|OpLeader|OpRegion, steps...)
	re.Equal(constant.Urgent, op.GetPriorityLevel())
	checkSteps(re, op, steps)
	op.Start()
	re.Nil(op.Check(region))

	re.Equal(SUCCESS, op.Status())
	op.SetStatusReachTime(STARTED, time.Now().Add(-SlowStepWaitTime-time.Second))
	re.False(op.CheckTimeout())

	// addPeer1, transferLeader1, removePeer2
	steps = []OpStep{
		AddPeer{ToStore: 1, PeerID: 1},
		TransferLeader{FromStore: 2, ToStore: 1},
		RemovePeer{FromStore: 2},
	}
	op = NewTestOperator(1, &metapb.RegionEpoch{}, OpLeader|OpRegion, steps...)
	re.Equal(constant.Medium, op.GetPriorityLevel())
	checkSteps(re, op, steps)
	op.Start()
	re.Equal(RemovePeer{FromStore: 2}, op.Check(region))
	re.Equal(int32(2), op.currentStep.Load())
	re.False(op.CheckTimeout())
	op.SetStatusReachTime(STARTED, op.GetStartTime().Add(-FastStepWaitTime-2*FastStepWaitTime+time.Second))
	re.False(op.CheckTimeout())
	op.SetStatusReachTime(STARTED, op.GetStartTime().Add(-SlowStepWaitTime-2*FastStepWaitTime-time.Second))
	re.True(op.CheckTimeout())
	res, err := json.Marshal(op)
	re.NoError(err)
	re.Len(res, len(op.String())+2)

	// check short timeout for transfer leader only operators.
	steps = []OpStep{TransferLeader{FromStore: 2, ToStore: 1}}
	op = NewTestOperator(1, &metapb.RegionEpoch{}, OpLeader, steps...)
	op.Start()
	re.False(op.CheckTimeout())
	op.SetStatusReachTime(STARTED, op.GetStartTime().Add(-FastStepWaitTime-time.Second))
	re.True(op.CheckTimeout())

	// case2: check timeout operator will return false not panic.
	op = NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, TransferLeader{ToStore: 1, FromStore: 4})
	op.currentStep.Store(1)
	re.True(op.status.To(STARTED))
	re.True(op.status.To(TIMEOUT))
	re.False(op.CheckSuccess())
	re.True(op.CheckTimeout())
}

func (suite *operatorTestSuite) TestInfluence() {
	re := suite.Require()
	region := newTestRegion(1, 1, [2]uint64{1, 1}, [2]uint64{2, 2})
	opInfluence := OpInfluence{StoresInfluence: make(map[uint64]*StoreInfluence)}
	storeOpInfluence := opInfluence.StoresInfluence
	storeOpInfluence[1] = &StoreInfluence{}
	storeOpInfluence[2] = &StoreInfluence{}

	resetInfluence := func() {
		storeOpInfluence[1] = &StoreInfluence{}
		storeOpInfluence[2] = &StoreInfluence{}
	}

	// Leader-transfer cost is independent of region size.
	for _, size := range []int64{1, 1024} {
		TransferLeader{FromStore: 1, ToStore: 2}.Influence(&opInfluence, region.Clone(core.SetApproximateSize(size)))
		re.Zero(storeOpInfluence[1].GetStepCost(storelimit.TransferLeaderIn))
		re.Equal(storelimit.RegionInfluence[storelimit.TransferLeaderIn], storeOpInfluence[2].GetStepCost(storelimit.TransferLeaderIn))
		resetInfluence()
	}

	for _, targets := range [][]uint64{{2, 3}, {3}, {2, 3, 3}} {
		influence := NewOpInfluence()
		TransferLeader{FromStore: 1, ToStore: 2, ToStores: targets}.Influence(influence, region)
		re.Zero(influence.GetStoreInfluence(1).GetStepCost(storelimit.TransferLeaderIn))
		for _, id := range []uint64{2, 3} {
			re.Equal(storelimit.RegionInfluence[storelimit.TransferLeaderIn], influence.GetStoreInfluence(id).GetStepCost(storelimit.TransferLeaderIn))
		}
		re.Equal(int64(1), influence.GetStoreInfluence(2).LeaderCount)
		re.Zero(influence.GetStoreInfluence(3).LeaderCount)
		re.Zero(influence.GetStoreInfluence(3).LeaderSize)
	}

	AddLearner{ToStore: 2, PeerID: 2, SendStore: 1}.Influence(&opInfluence, region)
	re.Equal(StoreInfluence{
		LeaderSize:  0,
		LeaderCount: 0,
		RegionSize:  50,
		RegionCount: 1,
		StepCost:    map[storelimit.Type]int64{storelimit.AddPeer: 1000},
	}, *storeOpInfluence[2])

	re.Equal(StoreInfluence{
		LeaderSize:  0,
		LeaderCount: 0,
		RegionSize:  0,
		RegionCount: 0,
		StepCost:    map[storelimit.Type]int64{storelimit.SendSnapshot: 50},
	}, *storeOpInfluence[1])
	resetInfluence()

	BecomeNonWitness{SendStore: 2, PeerID: 2, StoreID: 1}.Influence(&opInfluence, region)
	re.Equal(StoreInfluence{
		LeaderSize:   0,
		LeaderCount:  0,
		RegionSize:   50,
		RegionCount:  0,
		WitnessCount: -1,
		StepCost:     map[storelimit.Type]int64{storelimit.AddPeer: 1000},
	}, *storeOpInfluence[1])

	re.Equal(StoreInfluence{
		LeaderSize:  0,
		LeaderCount: 0,
		RegionSize:  0,
		RegionCount: 0,
		StepCost:    map[storelimit.Type]int64{storelimit.SendSnapshot: 50},
	}, *storeOpInfluence[2])
	resetInfluence()

	AddPeer{ToStore: 2, PeerID: 2}.Influence(&opInfluence, region)
	re.Equal(StoreInfluence{
		LeaderSize:  0,
		LeaderCount: 0,
		RegionSize:  50,
		RegionCount: 1,
		StepCost:    map[storelimit.Type]int64{storelimit.AddPeer: 1000},
	}, *storeOpInfluence[2])

	TransferLeader{FromStore: 1, ToStore: 2}.Influence(&opInfluence, region)
	re.Equal(StoreInfluence{
		LeaderSize:  -50,
		LeaderCount: -1,
		RegionSize:  0,
		RegionCount: 0,
		StepCost:    nil,
	}, *storeOpInfluence[1])
	re.Equal(StoreInfluence{
		LeaderSize:  50,
		LeaderCount: 1,
		RegionSize:  50,
		RegionCount: 1,
		StepCost: map[storelimit.Type]int64{
			storelimit.AddPeer:          1000,
			storelimit.TransferLeaderIn: 1000,
		},
	}, *storeOpInfluence[2])

	RemovePeer{FromStore: 1}.Influence(&opInfluence, region)
	re.Equal(StoreInfluence{
		LeaderSize:  -50,
		LeaderCount: -1,
		RegionSize:  -50,
		RegionCount: -1,
		StepCost:    map[storelimit.Type]int64{storelimit.RemovePeer: 1000},
	}, *storeOpInfluence[1])
	re.Equal(StoreInfluence{
		LeaderSize:  50,
		LeaderCount: 1,
		RegionSize:  50,
		RegionCount: 1,
		StepCost: map[storelimit.Type]int64{
			storelimit.AddPeer:          1000,
			storelimit.TransferLeaderIn: 1000,
		},
	}, *storeOpInfluence[2])

	MergeRegion{IsPassive: false}.Influence(&opInfluence, region)
	re.Equal(StoreInfluence{
		LeaderSize:  -50,
		LeaderCount: -1,
		RegionSize:  -50,
		RegionCount: -1,
		StepCost:    map[storelimit.Type]int64{storelimit.RemovePeer: 1000},
	}, *storeOpInfluence[1])
	re.Equal(StoreInfluence{
		LeaderSize:  50,
		LeaderCount: 1,
		RegionSize:  50,
		RegionCount: 1,
		StepCost: map[storelimit.Type]int64{
			storelimit.AddPeer:          1000,
			storelimit.TransferLeaderIn: 1000,
		},
	}, *storeOpInfluence[2])

	MergeRegion{IsPassive: true}.Influence(&opInfluence, region)
	re.Equal(StoreInfluence{
		LeaderSize:  -50,
		LeaderCount: -2,
		RegionSize:  -50,
		RegionCount: -2,
		StepCost:    map[storelimit.Type]int64{storelimit.RemovePeer: 1000},
	}, *storeOpInfluence[1])
	re.Equal(StoreInfluence{
		LeaderSize:  50,
		LeaderCount: 1,
		RegionSize:  50,
		RegionCount: 0,
		StepCost: map[storelimit.Type]int64{
			storelimit.AddPeer:          1000,
			storelimit.TransferLeaderIn: 1000,
		},
	}, *storeOpInfluence[2])
}

func (suite *operatorTestSuite) TestOperatorKind() {
	re := suite.Require()
	re.Equal("replica,leader", (OpLeader | OpReplica).String())
	re.Equal("unknown", OpKind(0).String())
	k, err := ParseOperatorKind("region,leader")
	re.NoError(err)
	re.Equal(OpRegion|OpLeader, k)
	_, err = ParseOperatorKind("leader,region")
	re.NoError(err)
	_, err = ParseOperatorKind("foobar")
	re.Error(err)
}

func (suite *operatorTestSuite) TestCheckSuccess() {
	re := suite.Require()
	{
		steps := []OpStep{
			AddPeer{ToStore: 1, PeerID: 1},
			TransferLeader{FromStore: 2, ToStore: 1},
			RemovePeer{FromStore: 2},
		}
		op := NewTestOperator(1, &metapb.RegionEpoch{}, OpLeader|OpRegion, steps...)
		re.Equal(CREATED, op.Status())
		re.False(op.CheckSuccess())
		re.True(op.Start())
		re.False(op.CheckSuccess())
		op.currentStep.Store(int32(len(op.steps)))
		re.True(op.CheckSuccess())
		re.True(op.CheckSuccess())
	}
	{
		steps := []OpStep{
			AddPeer{ToStore: 1, PeerID: 1},
			TransferLeader{FromStore: 2, ToStore: 1},
			RemovePeer{FromStore: 2},
		}
		op := NewTestOperator(1, &metapb.RegionEpoch{}, OpLeader|OpRegion, steps...)
		op.currentStep.Store(int32(len(op.steps)))
		re.Equal(CREATED, op.Status())
		re.False(op.CheckSuccess())
		re.True(op.Start())
		re.True(op.CheckSuccess())
		re.True(op.CheckSuccess())
	}
}

func (suite *operatorTestSuite) TestCheckTimeout() {
	re := suite.Require()
	{
		steps := []OpStep{
			AddPeer{ToStore: 1, PeerID: 1},
			TransferLeader{FromStore: 2, ToStore: 1},
			RemovePeer{FromStore: 2},
		}
		op := NewTestOperator(1, &metapb.RegionEpoch{}, OpLeader|OpRegion, steps...)
		re.Equal(CREATED, op.Status())
		re.True(op.Start())
		op.currentStep.Store(int32(len(op.steps)))
		re.False(op.CheckTimeout())
		re.Equal(SUCCESS, op.Status())
	}
	{
		steps := []OpStep{
			AddPeer{ToStore: 1, PeerID: 1},
			TransferLeader{FromStore: 2, ToStore: 1},
			RemovePeer{FromStore: 2},
		}
		op := NewTestOperator(1, &metapb.RegionEpoch{}, OpLeader|OpRegion, steps...)
		re.Equal(CREATED, op.Status())
		re.True(op.Start())
		op.currentStep.Store(int32(len(op.steps)))
		op.SetStatusReachTime(STARTED, time.Now().Add(-SlowStepWaitTime))
		re.False(op.CheckTimeout())
		re.Equal(SUCCESS, op.Status())
	}
}

func (suite *operatorTestSuite) TestLimitTimeout() {
	re := suite.Require()
	step := SplitRegion{StartKey: []byte("a"), EndKey: []byte("z")}
	for _, size := range []int64{1, 1315} {
		op := NewOperator("split", "split", 1, &metapb.RegionEpoch{}, OpSplit, size, step)
		original := op.timeout
		op.LimitTimeout(5 * time.Minute)
		re.Equal(min(original, 5*time.Minute), op.timeout)
		re.Equal(size, op.ApproximateSize)
		re.True(op.Start())
		op.SetStatusReachTime(STARTED, time.Now().Add(-6*time.Minute))
		op.currentStep.Store(int32(op.Len()))
		re.False(op.CheckTimeout())
		re.Equal(SUCCESS, op.Status())
	}
}

func (suite *operatorTestSuite) TestStart() {
	re := suite.Require()
	steps := []OpStep{
		AddPeer{ToStore: 1, PeerID: 1},
		TransferLeader{FromStore: 2, ToStore: 1},
		RemovePeer{FromStore: 2},
	}
	op := NewTestOperator(1, &metapb.RegionEpoch{}, OpLeader|OpRegion, steps...)
	re.Equal(0, op.GetStartTime().Nanosecond())
	re.Equal(CREATED, op.Status())
	re.True(op.Start())
	re.NotEqual(0, op.GetStartTime().Nanosecond())
	re.Equal(STARTED, op.Status())
}

func (suite *operatorTestSuite) TestCheckExpired() {
	re := suite.Require()
	steps := []OpStep{
		AddPeer{ToStore: 1, PeerID: 1},
		TransferLeader{FromStore: 2, ToStore: 1},
		RemovePeer{FromStore: 2},
	}
	op := NewTestOperator(1, &metapb.RegionEpoch{}, OpLeader|OpRegion, steps...)
	re.False(op.CheckExpired())
	re.Equal(CREATED, op.Status())
	op.SetStatusReachTime(CREATED, time.Now().Add(-OperatorExpireTime))
	re.True(op.CheckExpired())
	re.Equal(EXPIRED, op.Status())
}

func (suite *operatorTestSuite) TestCheck() {
	re := suite.Require()
	{
		region := newTestRegion(2, 2, [2]uint64{1, 1}, [2]uint64{2, 2})
		steps := []OpStep{
			AddPeer{ToStore: 1, PeerID: 1},
			TransferLeader{FromStore: 2, ToStore: 1},
			RemovePeer{FromStore: 2},
		}
		op := NewTestOperator(2, &metapb.RegionEpoch{}, OpLeader|OpRegion, steps...)
		re.True(op.Start())
		re.NotNil(op.Check(region))

		re.Equal(STARTED, op.Status())
		region = newTestRegion(1, 1, [2]uint64{1, 1})
		re.Nil(op.Check(region))

		re.Equal(SUCCESS, op.Status())
	}
	{
		region := newTestRegion(1, 1, [2]uint64{1, 1}, [2]uint64{2, 2})
		steps := []OpStep{
			AddPeer{ToStore: 1, PeerID: 1},
			TransferLeader{FromStore: 2, ToStore: 1},
			RemovePeer{FromStore: 2},
		}
		op := NewTestOperator(1, &metapb.RegionEpoch{}, OpLeader|OpRegion, steps...)
		re.True(op.Start())
		re.NotNil(op.Check(region))
		re.Equal(STARTED, op.Status())
		op.SetStatusReachTime(STARTED, time.Now().Add(-SlowStepWaitTime-2*FastStepWaitTime))
		re.NotNil(op.Check(region))
		re.Equal(TIMEOUT, op.Status())
	}
	{
		region := newTestRegion(1, 1, [2]uint64{1, 1}, [2]uint64{2, 2})
		steps := []OpStep{
			AddPeer{ToStore: 1, PeerID: 1},
			TransferLeader{FromStore: 2, ToStore: 1},
			RemovePeer{FromStore: 2},
		}
		op := NewTestOperator(1, &metapb.RegionEpoch{}, OpLeader|OpRegion, steps...)
		re.True(op.Start())
		re.NotNil(op.Check(region))
		re.Equal(STARTED, op.Status())
		op.status.setTime(STARTED, time.Now().Add(-SlowStepWaitTime))
		region = newTestRegion(1, 1, [2]uint64{1, 1})
		re.Nil(op.Check(region))
		re.Equal(SUCCESS, op.Status())
	}
}

func (suite *operatorTestSuite) TestSchedulerKind() {
	re := suite.Require()
	testData := []struct {
		op     *Operator
		expect OpKind
	}{
		{
			op:     NewTestOperator(1, &metapb.RegionEpoch{}, OpAdmin|OpMerge|OpRegion),
			expect: OpAdmin,
		}, {
			op:     NewTestOperator(1, &metapb.RegionEpoch{}, OpMerge|OpLeader|OpRegion),
			expect: OpMerge,
		}, {
			op:     NewTestOperator(1, &metapb.RegionEpoch{}, OpReplica|OpRegion),
			expect: OpReplica,
		}, {
			op:     NewTestOperator(1, &metapb.RegionEpoch{}, OpSplit|OpRegion),
			expect: OpSplit,
		}, {
			op:     NewTestOperator(1, &metapb.RegionEpoch{}, OpRange|OpRegion),
			expect: OpRange,
		}, {
			op:     NewTestOperator(1, &metapb.RegionEpoch{}, OpHotRegion|OpLeader|OpRegion),
			expect: OpHotRegion,
		}, {
			op:     NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion|OpLeader),
			expect: OpRegion,
		}, {
			op:     NewTestOperator(1, &metapb.RegionEpoch{}, OpLeader),
			expect: OpLeader,
		},
		{
			op:     NewTestOperator(1, &metapb.RegionEpoch{}, OpAffinity|OpRegion),
			expect: OpAffinity,
		}, {
			op:     NewTestOperator(1, &metapb.RegionEpoch{}, OpSplitScatter|OpRegion),
			expect: OpSplitScatter,
		}, {
			op:     NewTestOperator(1, &metapb.RegionEpoch{}, OpAdmin|OpSplitScatter|OpRegion),
			expect: OpAdmin,
		}, {
			op:     NewTestOperator(1, &metapb.RegionEpoch{}, OpAffinity|OpLeader),
			expect: OpAffinity,
		}, {
			op:     NewTestOperator(1, &metapb.RegionEpoch{}, OpAffinity|OpMerge|OpRegion),
			expect: OpAffinity,
		}, {
			op:     NewTestOperator(1, &metapb.RegionEpoch{}, OpAdmin|OpAffinity|OpRegion),
			expect: OpAdmin,
		},
	}
	for _, v := range testData {
		re.Equal(v.expect, v.op.SchedulerKind())
	}
}

func (suite *operatorTestSuite) TestOpKindValues() {
	re := suite.Require()
	testCases := []struct {
		name string
		kind OpKind
		want OpKind
	}{
		{"admin", OpAdmin, 1 << 0},
		{"affinity", OpAffinity, 1 << 1},
		{"merge", OpMerge, 1 << 2},
		{"range", OpRange, 1 << 3},
		{"replica", OpReplica, 1 << 4},
		{"split", OpSplit, 1 << 5},
		{"hot-region", OpHotRegion, 1 << 6},
		{"region", OpRegion, 1 << 7},
		{"leader", OpLeader, 1 << 8},
		{"witness-leader", OpWitnessLeader, 1 << 9},
		{"witness", OpWitness, 1 << 10},
		{"split-scatter", OpSplitScatter, 1 << 11},
	}
	for _, testCase := range testCases {
		re.Equal(testCase.want, testCase.kind, "unexpected %s kind value", testCase.name)
	}
}

func (suite *operatorTestSuite) TestOpStepTimeout() {
	re := suite.Require()
	testData := []struct {
		step       []OpStep
		regionSize int64
		expect     time.Duration
	}{
		{
			// case1: 10GB region will have 60,000s to executor.
			step:       []OpStep{AddLearner{}, AddPeer{}},
			regionSize: 10 * 1000,
			expect:     time.Second * (6 * 10 * 1000),
		}, {
			// case2: 10MB region will have at least SlowStepWaitTime(10min) to executor.
			step:       []OpStep{AddLearner{}, AddPeer{}},
			regionSize: 10,
			expect:     SlowStepWaitTime,
		}, {
			// case3:  10GB region will have 1000s to executor for RemovePeer, TransferLeader, SplitRegion, PromoteLearner.
			step:       []OpStep{RemovePeer{}, TransferLeader{}, SplitRegion{}, PromoteLearner{}},
			regionSize: 10 * 1000,
			expect:     time.Second * (10 * 1000 * 0.6),
		}, {
			// case4: 10MB will have at lease FastStepWaitTime(10s) to executor for RemovePeer, TransferLeader, SplitRegion, PromoteLearner.
			step:       []OpStep{RemovePeer{}, TransferLeader{}, SplitRegion{}, PromoteLearner{}},
			regionSize: 10,
			expect:     FastStepWaitTime,
		}, {
			// case5: 10GB region will have 1000*3 for ChangePeerV2Enter, ChangePeerV2Leave.
			step: []OpStep{ChangePeerV2Enter{PromoteLearners: []PromoteLearner{{}, {}}},
				ChangePeerV2Leave{PromoteLearners: []PromoteLearner{{}, {}}}},
			regionSize: 10 * 1000,
			expect:     time.Second * (10 * 1000 * 0.6 * 3),
		}, {
			//case6: 10GB region will have 1000*10s for ChangePeerV2Enter, ChangePeerV2Leave.
			step:       []OpStep{MergeRegion{}},
			regionSize: 10 * 1000,
			expect:     time.Second * (10 * 1000 * 0.6 * 10),
		},
	}
	for i, v := range testData {
		suite.T().Logf("case: %d", i)
		for _, step := range v.step {
			re.Equal(v.expect, step.Timeout(v.regionSize))
		}
	}
}

func (suite *operatorTestSuite) TestRecord() {
	re := suite.Require()
	operator := NewTestOperator(1, &metapb.RegionEpoch{}, OpLeader, AddLearner{ToStore: 1, PeerID: 1}, RemovePeer{FromStore: 1, PeerID: 1})
	now := time.Now()
	ob := operator.Record(now)
	re.Equal(now, ob.FinishTime)
	re.Greater(ob.duration.Seconds(), time.Second.Seconds())
}

func (suite *operatorTestSuite) TestToJSONObject() {
	re := suite.Require()
	steps := []OpStep{
		AddPeer{ToStore: 1, PeerID: 1},
		TransferLeader{FromStore: 3, ToStore: 1},
		RemovePeer{FromStore: 3},
	}
	op := NewTestOperator(101, &metapb.RegionEpoch{}, OpLeader|OpRegion, steps...)
	op.Start()
	obj := op.ToJSONObject()
	re.Equal("test", obj.Desc)
	re.Equal("test", obj.Brief)
	re.Equal(uint64(101), obj.RegionID)
	re.Equal(OpLeader|OpRegion, obj.Kind)
	re.Equal("12m0s", obj.Timeout)
	re.Equal(STARTED, obj.Status)

	// Test SUCCESS status.
	region := newTestRegion(1, 1, [2]uint64{1, 1}, [2]uint64{2, 2})
	re.Nil(op.Check(region))
	re.Equal(SUCCESS, op.Status())
	obj = op.ToJSONObject()
	re.Equal(SUCCESS, obj.Status)

	// Test TIMEOUT status.
	steps = []OpStep{TransferLeader{FromStore: 2, ToStore: 1}}
	op = NewTestOperator(1, &metapb.RegionEpoch{}, OpLeader, steps...)
	op.Start()
	op.SetStatusReachTime(STARTED, op.GetStartTime().Add(-FastStepWaitTime-time.Second))
	re.True(op.CheckTimeout())
	obj = op.ToJSONObject()
	re.Equal(TIMEOUT, obj.Status)
}

func TestOperatorCheckConcurrently(t *testing.T) {
	re := require.New(t)
	region := newTestRegion(1, 1, [2]uint64{1, 1}, [2]uint64{2, 2})
	// addPeer1, transferLeader1, removePeer3
	steps := []OpStep{
		AddPeer{ToStore: 1, PeerID: 1},
		TransferLeader{FromStore: 3, ToStore: 1},
		RemovePeer{FromStore: 3},
	}
	op := NewTestOperator(1, &metapb.RegionEpoch{}, OpAdmin|OpLeader|OpRegion, steps...)
	re.Equal(constant.Urgent, op.GetPriorityLevel())
	checkSteps(re, op, steps)
	op.Start()
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			assert.Nil(t, op.Check(region))
		})
	}
	wg.Wait()
}

// pausedAddPeer pauses IsFinish on the given region until resume is closed.
type pausedAddPeer struct {
	AddPeer
	region  *core.RegionInfo
	entered chan struct{}
	resume  chan struct{}
}

func (s pausedAddPeer) IsFinish(region *core.RegionInfo) bool {
	if region == s.region {
		close(s.entered)
		<-s.resume
	}
	return s.AddPeer.IsFinish(region)
}

// TestOperatorCheckDoesNotMoveBack checks that a Check with an older region does not move the
// progress back after a Check with a newer region has finished the operator.
func TestOperatorCheckDoesNotMoveBack(t *testing.T) {
	re := require.New(t)
	older := newTestRegion(1, 1, [2]uint64{1, 1}, [2]uint64{2, 2})
	newer := older.Clone(core.WithLeader(older.GetStorePeer(2)))
	entered, resume := make(chan struct{}), make(chan struct{})
	addPeer := pausedAddPeer{ToStore: 2, PeerID: 2, region: older, entered: entered, resume: resume}
	op := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, addPeer, TransferLeader{FromStore: 1, ToStore: 2})
	re.True(op.Start())

	done := make(chan struct{})
	go func() {
		defer close(done)
		// It finds the first step finished, then is paused before advancing the progress.
		op.Check(older)
	}()
	<-entered
	step := op.Check(newer)
	close(resume)
	<-done

	re.Nil(step)
	re.Equal(SUCCESS, op.Status())
	re.Equal(int32(2), op.currentStep.Load())
}

func TestOperatorTotalInfluenceConcurrently(t *testing.T) {
	region := newTestRegion(1, 1, [2]uint64{1, 1}, [2]uint64{2, 2})
	op := NewTestOperator(1, &metapb.RegionEpoch{}, OpLeader, TransferLeader{FromStore: 1, ToStore: 2})
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			influence := NewOpInfluence()
			op.TotalInfluence(influence, region)
			assert.Equal(t, int64(-1), influence.GetStoreInfluence(1).LeaderCount)
			assert.Equal(t, int64(1), influence.GetStoreInfluence(2).LeaderCount)
		})
	}
	wg.Wait()
}

func TestOperatorStoreHealthCheck(t *testing.T) {
	re := require.New(t)
	op := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, AddPeer{ToStore: 1, PeerID: 1})
	// Not tied to creation: defaults to false, and can be toggled any time after Build/NewOperator.
	re.False(op.NeedStoreHealthCheck())
	op.SetStoreHealthCheck(true)
	re.True(op.NeedStoreHealthCheck())
	op.SetStoreHealthCheck(false)
	re.False(op.NeedStoreHealthCheck())
}

func (suite *operatorTestSuite) TestMergeStepTimeout() {
	re := suite.Require()
	merge := MergeRegion{ToRegion: &metapb.Region{StartKey: []byte("a"), EndKey: []byte("b")}}
	active := NewTestOperator(1, &metapb.RegionEpoch{}, OpMerge, merge)
	re.True(active.Start())
	active.SetStatusReachTime(STARTED, time.Now().Add(-time.Minute+time.Second))
	re.False(active.CheckTimeout())
	active.SetStatusReachTime(STARTED, time.Now().Add(-time.Minute-time.Second))
	re.True(active.CheckTimeout())

	merge.IsPassive = true
	passive := NewTestOperator(2, &metapb.RegionEpoch{}, OpMerge, merge)
	re.True(passive.Start())
	passive.SetStatusReachTime(STARTED, time.Now().Add(-2*time.Minute))
	re.False(passive.CheckTimeout())
	merged := core.NewRegionInfo(&metapb.Region{Id: 2, StartKey: []byte("a"), EndKey: []byte("c")}, nil)
	re.Nil(passive.Check(merged))
	re.Equal(SUCCESS, passive.Status())

	merge.IsPassive = false
	preparing := NewTestOperator(1, &metapb.RegionEpoch{}, OpMerge, AddLearner{ToStore: 3, PeerID: 3}, merge)
	re.True(preparing.Start())
	preparing.SetStatusReachTime(STARTED, time.Now().Add(-2*time.Minute))
	re.False(preparing.CheckTimeout())
	region := core.NewRegionInfo(&metapb.Region{Id: 1, Peers: []*metapb.Peer{
		{Id: 1, StoreId: 1}, {Id: 3, StoreId: 3, Role: metapb.PeerRole_Learner},
	}}, &metapb.Peer{Id: 1, StoreId: 1})
	re.Equal(merge, preparing.Check(region))
	re.False(preparing.CheckTimeout())
	atomic.StoreInt64(&preparing.stepsTime[0], time.Now().Add(-time.Minute-time.Second).UnixNano())
	re.True(preparing.CheckTimeout())
}
