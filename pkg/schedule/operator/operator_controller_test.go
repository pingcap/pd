// Copyright 2018 TiKV Project Authors.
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
	"encoding/hex"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/utils/keyutil"
)

type operatorControllerTestSuite struct {
	suite.Suite

	ctx    context.Context
	cancel context.CancelFunc
}

func TestOperatorControllerTestSuite(t *testing.T) {
	suite.Run(t, new(operatorControllerTestSuite))
}

func (suite *operatorControllerTestSuite) SetupSuite() {
	re := suite.Require()
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/operator/unexpectedOperator", "return(true)"))
}

func (suite *operatorControllerTestSuite) TearDownSuite() {
	suite.cancel()
}

func (suite *operatorControllerTestSuite) TestCacheInfluence() {
	re := suite.Require()
	opt := mockconfig.NewTestOptions()
	tc := mockcluster.NewCluster(suite.ctx, opt)
	bc := tc.GetBasicCluster()
	oc := NewController(suite.ctx, bc, tc.GetSharedConfig(), nil)
	tc.AddLeaderStore(2, 1)
	region := tc.AddLeaderRegion(1, 1, 2)

	steps := []OpStep{
		RemovePeer{FromStore: 2},
	}
	op := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, steps...)
	oc.SetOperator(op)
	re.True(op.Start())
	influence := NewOpInfluence()
	AddOpInfluence(op, influence, bc)
	re.Equal(int64(-96), influence.GetStoreInfluence(2).RegionSize)

	// case: influence is same even if the region size changed.
	region = region.Clone(core.SetApproximateSize(100))
	tc.PutRegion(region)
	influence1 := NewOpInfluence()
	AddOpInfluence(op, influence1, bc)
	re.Equal(int64(-96), influence1.GetStoreInfluence(2).RegionSize)

	// case: influence is valid even if the region is removed.
	tc.RemoveRegion(region)
	influence2 := NewOpInfluence()
	AddOpInfluence(op, influence2, bc)
	re.Equal(int64(-96), influence2.GetStoreInfluence(2).RegionSize)
}

// issue #1338
func (suite *operatorControllerTestSuite) TestGetOpInfluence() {
	re := suite.Require()
	opt := mockconfig.NewTestOptions()
	tc := mockcluster.NewCluster(suite.ctx, opt)
	oc := NewController(suite.ctx, tc.GetBasicCluster(), tc.GetSharedConfig(), nil)
	tc.AddLeaderStore(2, 1)
	tc.AddLeaderRegion(1, 1, 2)
	tc.AddLeaderRegion(2, 1, 2)
	steps := []OpStep{
		RemovePeer{FromStore: 2},
	}
	op1 := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, steps...)
	op2 := NewTestOperator(2, &metapb.RegionEpoch{}, OpRegion, steps...)
	re.True(op1.Start())
	oc.SetOperator(op1)
	re.True(op2.Start())
	oc.SetOperator(op2)
	ctx, cancel := context.WithCancel(suite.ctx)
	wg := &sync.WaitGroup{}
	wg.Add(2)
	go func(ctx context.Context) {
		defer wg.Done()
		as := assert.New(suite.T())
		if !as.True(oc.RemoveOperator(op1)) ||
			!as.True(op1.IsEnd()) ||
			!as.Equal(op1, oc.GetOperatorStatus(op1.RegionID()).Operator) {
			return
		}
		for {
			select {
			case <-ctx.Done():
				return
			default:
				if !as.False(oc.RemoveOperator(op1)) {
					return
				}
			}
		}
	}(ctx)
	go func(ctx context.Context) {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
				oc.GetOpInfluence(tc.GetBasicCluster())
			}
		}
	}(ctx)
	time.Sleep(time.Second)
	cancel()
	wg.Wait()
	re.NotNil(oc.GetOperator(2))
}

func (suite *operatorControllerTestSuite) TestOperatorStatus() {
	re := suite.Require()
	opt := mockconfig.NewTestOptions()
	tc := mockcluster.NewCluster(suite.ctx, opt)
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, tc, false /* no need to run */)
	oc := NewController(suite.ctx, tc.GetBasicCluster(), tc.GetSharedConfig(), stream)
	tc.AddLeaderStore(1, 2)
	tc.AddLeaderStore(2, 0)
	tc.AddLeaderRegion(1, 1, 2)
	tc.AddLeaderRegion(2, 1, 2)
	steps := []OpStep{
		RemovePeer{FromStore: 2},
		AddPeer{ToStore: 2, PeerID: 4},
	}
	region1 := tc.GetRegion(1)
	region2 := tc.GetRegion(2)
	op1 := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, steps...)
	op2 := NewTestOperator(2, &metapb.RegionEpoch{}, OpRegion, steps...)
	re.True(op1.Start())
	oc.SetOperator(op1)
	re.True(op2.Start())
	oc.SetOperator(op2)
	re.Equal(pdpb.OperatorStatus_RUNNING, oc.GetOperatorStatus(1).Status)
	re.Equal(pdpb.OperatorStatus_RUNNING, oc.GetOperatorStatus(2).Status)
	op1.SetStatusReachTime(STARTED, time.Now().Add(-SlowStepWaitTime-FastStepWaitTime))
	region2 = ApplyOperatorStep(region2, op2)
	tc.PutRegion(region2)
	oc.Dispatch(region1, "test", nil)
	oc.Dispatch(region2, "test", nil)
	re.Equal(pdpb.OperatorStatus_TIMEOUT, oc.GetOperatorStatus(1).Status)
	re.Equal(pdpb.OperatorStatus_RUNNING, oc.GetOperatorStatus(2).Status)
	ApplyOperator(tc, op2)
	oc.Dispatch(region2, "test", nil)
	re.Equal(pdpb.OperatorStatus_SUCCESS, oc.GetOperatorStatus(2).Status)
}

func (suite *operatorControllerTestSuite) TestFastFailOperator() {
	re := suite.Require()
	opt := mockconfig.NewTestOptions()
	tc := mockcluster.NewCluster(suite.ctx, opt)
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, tc, false /* no need to run */)
	oc := NewController(suite.ctx, tc.GetBasicCluster(), tc.GetSharedConfig(), stream)
	tc.AddLeaderStore(1, 2)
	tc.AddLeaderStore(2, 0)
	tc.AddLeaderStore(3, 0)
	tc.AddLeaderRegion(1, 1, 2)
	steps := []OpStep{
		RemovePeer{FromStore: 2},
		AddPeer{ToStore: 3, PeerID: 4},
	}
	region := tc.GetRegion(1)
	op := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, steps...)
	re.True(op.Start())
	oc.SetOperator(op)
	oc.Dispatch(region, "test", nil)
	re.Equal(pdpb.OperatorStatus_RUNNING, oc.GetOperatorStatus(1).Status)
	// change the leader
	region = region.Clone(core.WithLeader(region.GetPeer(2)))
	oc.Dispatch(region, DispatchFromHeartBeat, nil)
	re.Equal(CANCELED, op.Status())
	re.Nil(oc.GetOperator(region.GetID()))

	// transfer leader to an illegal store.
	op = NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, TransferLeader{ToStore: 5})
	re.True(op.Start())
	oc.SetOperator(op)
	oc.Dispatch(region, DispatchFromHeartBeat, nil)
	re.Equal(CANCELED, op.Status())
	re.Nil(oc.GetOperator(region.GetID()))
}

// Issue 3353
func (suite *operatorControllerTestSuite) TestFastFailWithUnhealthyStore() {
	re := suite.Require()
	opt := mockconfig.NewTestOptions()
	tc := mockcluster.NewCluster(suite.ctx, opt)
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, tc, false /* no need to run */)
	oc := NewController(suite.ctx, tc.GetBasicCluster(), tc.GetSharedConfig(), stream)
	tc.AddLeaderStore(1, 2)
	tc.AddLeaderStore(2, 0)
	tc.AddLeaderStore(3, 0)
	tc.AddLeaderRegion(1, 1, 2)
	region := tc.GetRegion(1)
	steps := []OpStep{TransferLeader{ToStore: 2}}
	op := NewTestOperator(1, region.GetRegionEpoch(), OpLeader, steps...)
	oc.SetOperator(op)
	re.False(oc.checkStaleOperator(op, steps[0], region))
	tc.SetStoreDown(2)
	re.True(oc.checkStaleOperator(op, steps[0], region))
}

func (suite *operatorControllerTestSuite) TestTransferLeaderPendingRecovery() {
	testCases := []struct {
		name            string
		pendingAtCreate bool
		finishInFlight  bool
		timeout         bool
	}{
		{name: "pending before first send", pendingAtCreate: true},
		{name: "pending after first send"},
		{name: "in-flight transfer completes", finishInFlight: true},
		{name: "pending until timeout", timeout: true},
	}
	for _, tc := range testCases {
		suite.Run(tc.name, func() {
			re := suite.Require()
			cluster := mockcluster.NewCluster(suite.ctx, mockconfig.NewTestOptions())
			stream := hbstream.NewTestHeartbeatStreams(suite.ctx, cluster, false)
			defer stream.Close()
			controller := NewController(suite.ctx, cluster.GetBasicCluster(), cluster.GetSharedConfig(), stream)
			cluster.AddLeaderStore(1, 1)
			cluster.AddLeaderStore(2, 1)
			cluster.AddLeaderStore(3, 1)
			region := cluster.AddLeaderRegion(1, 1, 2, 3)
			target := region.GetStorePeer(2)
			pendingRegion := region.Clone(core.WithPendingPeers([]*metapb.Peer{target}))
			op := NewTestOperator(1, region.GetRegionEpoch(), OpLeader, TransferLeader{FromStore: 1, ToStore: 2})
			op.SetStoreHealthCheck(true)
			messages := 1
			if tc.pendingAtCreate {
				cluster.PutRegion(pendingRegion)
				messages = 0
			}
			re.True(controller.AddOperator(op))
			re.Equal(messages, stream.MsgLength())
			startedAt := op.GetStartTime()

			cluster.PutRegion(pendingRegion)
			for _, source := range []string{DispatchFromHeartBeat, DispatchFromNotifierQueue} {
				controller.Dispatch(pendingRegion, source, nil)
				re.Equal(messages, stream.MsgLength())
				re.Equal(STARTED, op.Status())
				re.Same(op, controller.GetOperator(region.GetID()))
				re.Equal(startedAt, op.GetStartTime())
			}

			if tc.timeout {
				op.SetStatusReachTime(STARTED, time.Now().Add(-op.timeout-time.Second))
				controller.Dispatch(pendingRegion, DispatchFromHeartBeat, nil)
				re.Equal(TIMEOUT, op.Status())
				re.Nil(controller.GetOperator(region.GetID()))
				re.Equal(messages, stream.MsgLength())
				return
			}

			cluster.PutRegion(region)
			if !tc.finishInFlight {
				controller.Dispatch(region, DispatchFromNotifierQueue, nil)
				messages++
				re.Equal(messages, stream.MsgLength())
				re.Same(op, controller.GetOperator(region.GetID()))
				re.Equal(startedAt, op.GetStartTime())
			}
			completedRegion := region.Clone(core.WithLeader(target))
			cluster.PutRegion(completedRegion)
			controller.Dispatch(completedRegion, DispatchFromHeartBeat, nil)
			re.Equal(SUCCESS, op.Status())
			re.Nil(controller.GetOperator(region.GetID()))
			re.Equal(messages, stream.MsgLength())
		})
	}
}

// TestOperatorControllerRejectsTransferLeaderOnUnhealthyTarget guards against
// a blocking point raised in review on tikv/pd#11146: checkStaleOperator must
// keep rejecting an Unhealthy target for TransferLeader regardless of
// whether its request has already been sent. A leader transfer creates no
// peer and no irreversible conf change, so if the target goes unhealthy
// before it becomes leader, cancelling is always safe; leaving the operator
// running would only retry the request until the Down threshold while
// holding the scheduling slot.
func (suite *operatorControllerTestSuite) TestOperatorControllerRejectsTransferLeaderOnUnhealthyTarget() {
	re := suite.Require()
	opt := mockconfig.NewTestOptions()
	tc := mockcluster.NewCluster(suite.ctx, opt)
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, tc, false /* no need to run */)
	oc := NewController(suite.ctx, tc.GetBasicCluster(), tc.GetSharedConfig(), stream)
	tc.AddLeaderStore(1, 1)
	tc.AddLeaderStore(2, 1)
	tc.AddLeaderStore(3, 1)
	tc.AddLeaderRegion(1, 1, 2, 3)
	region := tc.GetRegion(1)

	op := NewTestOperator(1, region.GetRegionEpoch(), OpLeader, TransferLeader{FromStore: 1, ToStore: 2})
	op.SetStoreHealthCheck(true)
	re.True(oc.AddOperator(op))

	// Store 2 goes unhealthy after AddOperator already dispatched the
	// request at creation time. TransferLeader is still cancelled instead of
	// being left to retry until the Down threshold.
	tc.SetStoreLastHeartbeatInterval(2, 11*time.Minute)
	oc.Dispatch(region, DispatchFromHeartBeat, nil)
	re.Equal(CANCELED, op.Status())
}

// TestOperatorControllerKeepsRunningForAddLearnerOnUnhealthyTarget documents
// a deliberate scope boundary raised in review on tikv/pd#11146: opting an
// AddLearner/AddPeer/BecomeNonWitness operator into SetStoreHealthCheck does
// not protect it against an Unhealthy target on the real AddOperator path.
// addOperatorInner dispatches the first step's command synchronously at
// creation time, before any heartbeat-driven check can run, so
// checkStaleOperator never gets a chance to reject the target -- even when
// it was already Unhealthy before the operator was created. Only
// TransferLeader (see the sibling test above) gets real protection from the
// flag today; extending it to peer-creating steps needs an orphan-cleanup /
// replacement design that is a follow-up to #11143.
func (suite *operatorControllerTestSuite) TestOperatorControllerKeepsRunningForAddLearnerOnUnhealthyTarget() {
	re := suite.Require()
	opt := mockconfig.NewTestOptions()
	tc := mockcluster.NewCluster(suite.ctx, opt)
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, tc, false /* no need to run */)
	oc := NewController(suite.ctx, tc.GetBasicCluster(), tc.GetSharedConfig(), stream)
	tc.AddLeaderStore(1, 1)
	tc.AddLeaderStore(2, 1)
	tc.AddLeaderStore(3, 1)
	tc.AddLeaderStore(4, 0)
	tc.AddLeaderRegion(1, 1, 2, 3)
	region := tc.GetRegion(1)

	// Store 4 is already Unhealthy before the operator is even created.
	tc.SetStoreLastHeartbeatInterval(4, 11*time.Minute)
	op := NewTestOperator(1, region.GetRegionEpoch(), OpRegion, AddLearner{ToStore: 4, PeerID: 4})
	op.SetStoreHealthCheck(true)
	re.True(oc.AddOperator(op))

	oc.Dispatch(region, DispatchFromHeartBeat, nil)
	re.Equal(STARTED, op.Status())
}

func (suite *operatorControllerTestSuite) TestCheckAddUnexpectedStatus() {
	re := suite.Require()
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/operator/unexpectedOperator"))

	opt := mockconfig.NewTestOptions()
	tc := mockcluster.NewCluster(suite.ctx, opt)
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, tc, false /* no need to run */)
	oc := NewController(suite.ctx, tc.GetBasicCluster(), tc.GetSharedConfig(), stream)
	tc.AddLeaderStore(1, 0)
	tc.AddLeaderStore(2, 1)
	tc.AddLeaderRegion(1, 2, 1)
	tc.AddLeaderRegion(2, 2, 1)
	region1 := tc.GetRegion(1)
	steps := []OpStep{
		RemovePeer{FromStore: 1},
		AddPeer{ToStore: 1, PeerID: 4},
	}
	{
		// finished op
		op := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, TransferLeader{ToStore: 2})
		re.True(oc.checkAddOperator(false, op))
		op.Start()
		re.False(oc.checkAddOperator(false, op)) // started
		re.Nil(op.Check(region1))

		re.Equal(SUCCESS, op.Status())
		re.False(oc.checkAddOperator(false, op)) // success
	}
	{
		// finished op canceled
		op := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, TransferLeader{ToStore: 2})
		re.True(oc.checkAddOperator(false, op))
		re.True(op.Cancel(AdminStop))
		re.False(oc.checkAddOperator(false, op))
	}
	{
		// finished op replaced
		op := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, TransferLeader{ToStore: 2})
		re.True(oc.checkAddOperator(false, op))
		re.True(op.Start())
		re.True(op.Replace())
		re.False(oc.checkAddOperator(false, op))
	}
	{
		// finished op expired
		op1 := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, TransferLeader{ToStore: 2})
		op2 := NewTestOperator(2, &metapb.RegionEpoch{}, OpRegion, TransferLeader{ToStore: 1})
		re.True(oc.checkAddOperator(false, op1, op2))
		op1.SetStatusReachTime(CREATED, time.Now().Add(-OperatorExpireTime))
		op2.SetStatusReachTime(CREATED, time.Now().Add(-OperatorExpireTime))
		re.False(oc.checkAddOperator(false, op1, op2))
		re.Equal(EXPIRED, op1.Status())
		re.Equal(EXPIRED, op2.Status())
	}
	// finished op never timeout

	{
		// unfinished op timeout
		op := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, steps...)
		re.True(oc.checkAddOperator(false, op))
		op.Start()
		op.SetStatusReachTime(STARTED, time.Now().Add(-SlowStepWaitTime-FastStepWaitTime))
		re.True(op.CheckTimeout())
		re.False(oc.checkAddOperator(false, op))
	}
}

// issue #1716
func (suite *operatorControllerTestSuite) TestConcurrentRemoveOperator() {
	synctest.Test(suite.T(), func(t *testing.T) {
		re := require.New(t)
		opt := mockconfig.NewTestOptions()
		tc := mockcluster.NewCluster(t.Context(), opt)
		stream := hbstream.NewTestHeartbeatStreams(t.Context(), tc, false /* no need to run */)
		oc := NewController(t.Context(), tc.GetBasicCluster(), tc.GetSharedConfig(), stream)
		tc.AddLeaderStore(1, 0)
		tc.AddLeaderStore(2, 1)
		tc.AddLeaderRegion(1, 2, 1)
		region1 := tc.GetRegion(1)
		steps := []OpStep{
			RemovePeer{FromStore: 1},
			AddPeer{ToStore: 1, PeerID: 4},
		}
		// finished op with normal priority
		op1 := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, TransferLeader{ToStore: 2})
		// unfinished op with high priority
		op2 := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion|OpAdmin, steps...)

		re.True(op1.Start())
		oc.SetOperator(op1)

		re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/operator/concurrentRemoveOperator", "return(true)"))
		var wg sync.WaitGroup
		var success bool
		wg.Add(2)
		go func() {
			defer wg.Done()
			oc.Dispatch(region1, "test", nil)
		}()
		go func() {
			defer wg.Done()
			time.Sleep(50 * time.Millisecond)
			success = oc.AddOperator(op2)
		}()
		wg.Wait()

		re.True(success)
		re.Equal(op2, oc.GetOperator(1))
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/operator/concurrentRemoveOperator"))
	})
}

// issue #11404
func (suite *operatorControllerTestSuite) TestDispatchOperatorOnPublish() {
	re := suite.Require()
	opt := mockconfig.NewTestOptions()
	tc := mockcluster.NewCluster(suite.ctx, opt)
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, tc, false /* no need to run */)
	oc := NewController(suite.ctx, tc.GetBasicCluster(), tc.GetSharedConfig(), stream)
	tc.AddLeaderStore(1, 1)
	tc.AddLeaderStore(2, 0)
	tc.AddLeaderRegion(1, 1, 2)
	region := tc.GetRegion(1)
	// The leader is already on store 1, so the operator finishes on its first check.
	op := NewTestOperator(1, &metapb.RegionEpoch{}, OpLeader, TransferLeader{FromStore: 2, ToStore: 1})

	// Dispatch a heartbeat as soon as the operator becomes visible, before it starts.
	fp := "github.com/tikv/pd/pkg/schedule/operator/afterPublishOperator"
	re.NoError(failpoint.EnableCall(fp, func() {
		re.Equal(CREATED, op.Status())
		oc.Dispatch(region, DispatchFromHeartBeat, nil)
	}))
	defer func() {
		re.NoError(failpoint.Disable(fp))
	}()

	re.True(oc.AddOperator(op))
	re.Equal(SUCCESS, op.Status())
	oc.Dispatch(region, DispatchFromHeartBeat, nil)
	re.Nil(oc.GetOperator(1))
	re.Zero(oc.OperatorCount(OpLeader))
}

func (suite *operatorControllerTestSuite) TestPollDispatchRegion() {
	synctest.Test(suite.T(), func(t *testing.T) {
		re := require.New(t)
		opt := mockconfig.NewTestOptions()
		tc := mockcluster.NewCluster(t.Context(), opt)
		stream := hbstream.NewTestHeartbeatStreams(t.Context(), tc, false /* no need to run */)
		oc := NewController(t.Context(), tc.GetBasicCluster(), tc.GetSharedConfig(), stream)
		tc.AddLeaderStore(1, 2)
		tc.AddLeaderStore(2, 1)
		tc.AddLeaderRegion(1, 1, 2)
		tc.AddLeaderRegion(2, 1, 2)
		tc.AddLeaderRegion(4, 2, 1)
		steps := []OpStep{
			RemovePeer{FromStore: 2},
			AddPeer{ToStore: 2, PeerID: 4},
		}
		op1 := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, TransferLeader{ToStore: 2})
		op2 := NewTestOperator(2, &metapb.RegionEpoch{}, OpRegion, steps...)
		op3 := NewTestOperator(3, &metapb.RegionEpoch{}, OpRegion, steps...)
		op4 := NewTestOperator(4, &metapb.RegionEpoch{}, OpRegion, TransferLeader{ToStore: 2})
		region1 := tc.GetRegion(1)
		region2 := tc.GetRegion(2)
		region4 := tc.GetRegion(4)
		// Adds operator and pushes to the notifier queue.
		{
			re.True(op1.Start())
			oc.SetOperator(op1)
			re.True(op3.Start())
			oc.SetOperator(op3)
			re.True(op4.Start())
			oc.SetOperator(op4)
			re.True(op2.Start())
			oc.SetOperator(op2)
			oc.opNotifierQueue.push(&operatorWithTime{op: op1, time: time.Now().Add(100 * time.Millisecond)})
			oc.opNotifierQueue.push(&operatorWithTime{op: op3, time: time.Now().Add(300 * time.Millisecond)})
			oc.opNotifierQueue.push(&operatorWithTime{op: op4, time: time.Now().Add(499 * time.Millisecond)})
			oc.opNotifierQueue.push(&operatorWithTime{op: op2, time: time.Now().Add(500 * time.Millisecond)})
		}
		// first poll got nil
		r, next := oc.pollNeedDispatchRegion()
		re.Nil(r)
		re.False(next)

		// after wait 100 millisecond, the region1 need to dispatch, but not region2.
		synctest.Sleep(100 * time.Millisecond)
		r, next = oc.pollNeedDispatchRegion()
		re.NotNil(r)
		re.True(next)
		re.Equal(region1.GetID(), r.GetID())

		// find op3 with nil region, remove it
		re.NotNil(oc.GetOperator(3))

		r, next = oc.pollNeedDispatchRegion()
		re.Nil(r)
		re.True(next)
		re.Nil(oc.GetOperator(3))

		// find op4 finished
		r, next = oc.pollNeedDispatchRegion()
		re.NotNil(r)
		re.True(next)
		re.Equal(region4.GetID(), r.GetID())

		// after waiting 500 milliseconds, the region2 need to dispatch
		synctest.Sleep(400 * time.Millisecond)
		r, next = oc.pollNeedDispatchRegion()
		re.NotNil(r)
		re.True(next)
		re.Equal(region2.GetID(), r.GetID())
		r, next = oc.pollNeedDispatchRegion()
		re.Nil(r)
		re.False(next)
	})
}

// issue #7992
func (suite *operatorControllerTestSuite) TestPollDispatchRegionForMergeRegion() {
	re := suite.Require()
	opts := mockconfig.NewTestOptions()
	cluster := mockcluster.NewCluster(suite.ctx, opts)
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, cluster, false /* no need to run */)
	controller := NewController(suite.ctx, cluster.GetBasicCluster(), cluster.GetSharedConfig(), stream)
	cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
	cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})

	source := suite.newRegionInfo(101, "1a", "1b", 10, 10, []uint64{101, 1}, []uint64{101, 1})
	source.GetMeta().RegionEpoch = &metapb.RegionEpoch{}
	cluster.PutRegion(source)
	target := suite.newRegionInfo(102, "1b", "1c", 10, 10, []uint64{101, 1}, []uint64{101, 1})
	target.GetMeta().RegionEpoch = &metapb.RegionEpoch{}
	cluster.PutRegion(target)

	ops, err := CreateMergeRegionOperator("merge-region", cluster, source, target, OpMerge)
	re.NoError(err)
	re.Len(ops, 2)
	re.Equal(2, controller.AddWaitingOperator(ops...))
	// Change next push time to now, it's used to make test case faster.
	controller.opNotifierQueue.heap[0].time = time.Now()

	// first poll gets source region op.
	r, next := controller.pollNeedDispatchRegion()
	re.True(next)
	re.Equal(r, source)

	// second poll gets target region op.
	controller.opNotifierQueue.heap[0].time = time.Now()
	r, next = controller.pollNeedDispatchRegion()
	re.True(next)
	re.Equal(r, target)

	// third poll removes the two merge-region ops.
	source.GetMeta().RegionEpoch = &metapb.RegionEpoch{ConfVer: 0, Version: 1}
	r, next = controller.pollNeedDispatchRegion()
	re.True(next)
	re.Nil(r)
	re.Equal(1, controller.opNotifierQueue.len())
	re.Empty(controller.GetOperators())
	re.Empty(controller.wop.ListOperator())
	re.NotNil(controller.records.Get(101))
	re.NotNil(controller.records.Get(102))

	// fourth poll removes target region op from opNotifierQueue
	controller.opNotifierQueue.heap[0].time = time.Now()
	r, next = controller.pollNeedDispatchRegion()
	re.True(next)
	re.Nil(r)
	re.Equal(0, controller.opNotifierQueue.len())

	// Add the two ops to waiting operators again.
	source.GetMeta().RegionEpoch = &metapb.RegionEpoch{ConfVer: 0, Version: 0}
	controller.records.ttl.Remove(101)
	controller.records.ttl.Remove(102)
	ops, err = CreateMergeRegionOperator("merge-region", cluster, source, target, OpMerge)
	re.NoError(err)
	re.Equal(2, controller.AddWaitingOperator(ops...))
	// change the target RegionEpoch
	// first poll gets source region from opNotifierQueue
	target.GetMeta().RegionEpoch = &metapb.RegionEpoch{ConfVer: 0, Version: 1}
	controller.opNotifierQueue.heap[0].time = time.Now()
	r, next = controller.pollNeedDispatchRegion()
	re.True(next)
	re.Equal(r, source)

	r, next = controller.pollNeedDispatchRegion()
	re.True(next)
	re.Nil(r)
	re.Equal(1, controller.opNotifierQueue.len())
	re.Empty(controller.GetOperators())
	re.Empty(controller.wop.ListOperator())
	re.NotNil(controller.records.Get(101))
	re.NotNil(controller.records.Get(102))

	controller.opNotifierQueue.heap[0].time = time.Now()
	r, next = controller.pollNeedDispatchRegion()
	re.True(next)
	re.Nil(r)
	re.Equal(0, controller.opNotifierQueue.len())
}

func (suite *operatorControllerTestSuite) TestConcurrentMergeConflict() {
	t := suite.T()
	re := suite.Require()

	opts := mockconfig.NewTestOptions()
	cluster := mockcluster.NewCluster(suite.ctx, opts)
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, cluster, false /* no need to run */)
	controller := NewController(suite.ctx, cluster.GetBasicCluster(), cluster.GetSharedConfig(), stream)
	cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
	cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})

	for i := range 10 {
		left := suite.newRegionInfo(uint64(100+i), fmt.Sprintf("%da", i), fmt.Sprintf("%db", i), 10, 10, []uint64{101, 1}, []uint64{101, 1})
		left.GetMeta().RegionEpoch = &metapb.RegionEpoch{}
		cluster.PutRegion(left)
		middle := suite.newRegionInfo(uint64(101+i), fmt.Sprintf("%db", i), fmt.Sprintf("%dc", i), 10, 10, []uint64{101, 1}, []uint64{101, 1})
		middle.GetMeta().RegionEpoch = &metapb.RegionEpoch{}
		cluster.PutRegion(middle)
		right := suite.newRegionInfo(uint64(102+i), fmt.Sprintf("%dc", i), fmt.Sprintf("%dd", i), 10, 10, []uint64{101, 1}, []uint64{101, 1})
		right.GetMeta().RegionEpoch = &metapb.RegionEpoch{}
		cluster.PutRegion(right)
		wg := &sync.WaitGroup{}
		for range 5 {
			wg.Go(func() {
				ops1, err := CreateMergeRegionOperator("merge-region", cluster, left, middle, OpMerge)
				if err != nil {
					t.Errorf("create left-middle merge operators: %v", err)
					return
				}
				if !suite.Len(ops1, 2) {
					return
				}
				controller.AddWaitingOperator(ops1...)
				ops2, err := CreateMergeRegionOperator("merge-region", cluster, middle, right, OpMerge)
				if err != nil {
					t.Errorf("create middle-right merge operators: %v", err)
					return
				}
				if !suite.Len(ops2, 2) {
					return
				}
				controller.AddWaitingOperator(ops2...)
			})
		}
		wg.Wait()
		var count int
		controller.operators.Range(func(_ any, op any) bool {
			if op.(*Operator).Kind() == OpMerge {
				count++
			}
			return true
		})
		re.Equal(count, int(controller.counts.getCountByKind(OpMerge)))
	}
}

func (suite *operatorControllerTestSuite) TestCheckOperatorLightly() {
	re := suite.Require()
	opts := mockconfig.NewTestOptions()
	cluster := mockcluster.NewCluster(suite.ctx, opts)
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, cluster, false /* no need to run */)
	controller := NewController(suite.ctx, cluster.GetBasicCluster(), cluster.GetSharedConfig(), stream)
	cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
	cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})

	source := suite.newRegionInfo(101, "1a", "1b", 10, 10, []uint64{101, 1}, []uint64{101, 1})
	source.GetMeta().RegionEpoch = &metapb.RegionEpoch{}
	cluster.PutRegion(source)
	target := suite.newRegionInfo(102, "1b", "1c", 10, 10, []uint64{101, 1}, []uint64{101, 1})
	target.GetMeta().RegionEpoch = &metapb.RegionEpoch{}
	cluster.PutRegion(target)

	ops, err := CreateMergeRegionOperator("merge-region", cluster, source, target, OpMerge)
	re.NoError(err)
	re.Len(ops, 2)

	// check successfully
	r, reason := controller.checkOperatorLightly(ops[0])
	re.Empty(reason)
	re.Equal(r, source)

	// check failed because of region disappeared
	cluster.RemoveRegion(target)
	r, reason = controller.checkOperatorLightly(ops[1])
	re.Nil(r)
	re.Equal(reason, RegionNotFound)

	// check failed because of versions of region epoch changed
	cluster.PutRegion(target)
	source.GetMeta().RegionEpoch = &metapb.RegionEpoch{ConfVer: 0, Version: 1}
	r, reason = controller.checkOperatorLightly(ops[0])
	re.Nil(r)
	re.Equal(reason, EpochNotMatch)
}

func (suite *operatorControllerTestSuite) TestStoreLimit() {
	re := suite.Require()
	opt := mockconfig.NewTestOptions()
	tc := mockcluster.NewCluster(suite.ctx, opt)
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, tc, false /* no need to run */)
	oc := NewController(suite.ctx, tc.GetBasicCluster(), tc.GetSharedConfig(), stream)
	tc.AddLeaderStore(1, 0)
	tc.UpdateLeaderCount(1, 1000)
	tc.AddLeaderStore(2, 0)
	for i := uint64(1); i <= 1000; i++ {
		tc.AddLeaderRegion(i, i)
		// make it small region
		tc.PutRegion(tc.GetRegion(i).Clone(core.SetApproximateSize(10)))
	}

	tc.SetStoreLimit(2, storelimit.AddPeer, 60)
	for i := uint64(1); i <= 5; i++ {
		op := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, AddPeer{ToStore: 2, PeerID: i})
		re.True(oc.AddOperator(op))
		checkRemoveOperatorSuccess(re, oc, op)
	}
	op := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, AddPeer{ToStore: 2, PeerID: 1})
	re.False(oc.AddOperator(op))
	re.False(oc.RemoveOperator(op))

	tc.SetStoreLimit(2, storelimit.AddPeer, 120)
	for i := uint64(1); i <= 10; i++ {
		op = NewTestOperator(i, &metapb.RegionEpoch{}, OpRegion, AddPeer{ToStore: 2, PeerID: i})
		re.True(oc.AddOperator(op))
		checkRemoveOperatorSuccess(re, oc, op)
	}
	tc.SetAllStoresLimit(storelimit.AddPeer, 60)
	for i := uint64(1); i <= 5; i++ {
		op = NewTestOperator(i, &metapb.RegionEpoch{}, OpRegion, AddPeer{ToStore: 2, PeerID: i})
		re.True(oc.AddOperator(op))
		checkRemoveOperatorSuccess(re, oc, op)
	}
	op = NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, AddPeer{ToStore: 2, PeerID: 1})
	re.False(oc.AddOperator(op))
	re.False(oc.RemoveOperator(op))

	tc.SetStoreLimit(2, storelimit.RemovePeer, 60)
	for i := uint64(1); i <= 5; i++ {
		op := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, RemovePeer{FromStore: 2})
		re.True(oc.AddOperator(op))
		checkRemoveOperatorSuccess(re, oc, op)
	}
	op = NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, RemovePeer{FromStore: 2})
	re.False(oc.AddOperator(op))
	re.False(oc.RemoveOperator(op))

	tc.SetStoreLimit(2, storelimit.RemovePeer, 120)
	for i := uint64(1); i <= 10; i++ {
		op = NewTestOperator(i, &metapb.RegionEpoch{}, OpRegion, RemovePeer{FromStore: 2})
		re.True(oc.AddOperator(op))
		checkRemoveOperatorSuccess(re, oc, op)
	}
	tc.SetAllStoresLimit(storelimit.RemovePeer, 60)
	for i := uint64(1); i <= 5; i++ {
		op = NewTestOperator(i, &metapb.RegionEpoch{}, OpRegion, RemovePeer{FromStore: 2})
		re.True(oc.AddOperator(op))
		checkRemoveOperatorSuccess(re, oc, op)
	}
	op = NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, RemovePeer{FromStore: 2})
	re.False(oc.AddOperator(op))
	re.False(oc.RemoveOperator(op))

	tc.AddLeaderStore(3, 0)
	tc.AddLeaderRegion(1001, 1, 2, 3)
	tc.SetStoreLimit(2, storelimit.TransferLeaderIn, 0.00006)
	tc.SetStoreLimit(3, storelimit.TransferLeaderIn, 0.00006)
	// Admission reserves the budget of every candidate, including store 3.
	op, err := CreateTransferLeaderOperator("test", tc, tc.GetRegion(1001), 2, []uint64{2, 3}, OpLeader)
	re.NoError(err)
	pending, err := CreateTransferLeaderOperator("test", tc, tc.GetRegion(1001), 3, nil, OpLeader)
	re.NoError(err)
	re.True(oc.AddOperator(op))
	checkRemoveOperatorSuccess(re, oc, op)
	re.False(oc.AddOperator(pending))
	re.False(oc.RemoveOperator(pending))

	// Direct admission retains the Urgent exemption, independently of Builder's
	// priority-agnostic target filter.
	op = NewTestOperator(1001, &metapb.RegionEpoch{}, OpAdmin, TransferLeader{FromStore: 1, ToStore: 2})
	re.True(oc.AddOperator(op))
	checkRemoveOperatorSuccess(re, oc, op)

	tc.SetStoreLimit(2, storelimit.TransferLeaderIn, storelimit.Unlimited)
	for range 2 {
		op = NewTestOperator(1001, &metapb.RegionEpoch{}, OpLeader, TransferLeader{FromStore: 1, ToStore: 2})
		re.True(oc.AddOperator(op))
		checkRemoveOperatorSuccess(re, oc, op)
	}
}

// #1652
func (suite *operatorControllerTestSuite) TestDispatchOutdatedRegion() {
	re := suite.Require()
	cluster := mockcluster.NewCluster(suite.ctx, mockconfig.NewTestOptions())
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, cluster, false /* no need to run */)
	controller := NewController(suite.ctx, cluster.GetBasicCluster(), cluster.GetSharedConfig(), stream)

	cluster.AddLeaderStore(1, 2)
	cluster.AddLeaderStore(2, 0)
	cluster.SetAllStoresLimit(storelimit.RemovePeer, 600)
	cluster.AddLeaderRegion(1, 1, 2)
	steps := []OpStep{
		TransferLeader{FromStore: 1, ToStore: 2},
		RemovePeer{FromStore: 1},
	}

	op := NewTestOperator(1, &metapb.RegionEpoch{ConfVer: 0, Version: 0}, OpRegion, steps...)
	re.True(controller.AddOperator(op))
	re.Equal(1, stream.MsgLength())

	// report the result of transferring leader
	region := cluster.MockRegionInfo(1, 2, []uint64{1, 2}, []uint64{},
		&metapb.RegionEpoch{ConfVer: 0, Version: 0})

	controller.Dispatch(region, DispatchFromHeartBeat, nil)
	re.Equal(uint64(0), op.ConfVerChanged(region))
	re.Equal(2, stream.MsgLength())

	// report the result of removing peer
	region = cluster.MockRegionInfo(1, 2, []uint64{2}, []uint64{},
		&metapb.RegionEpoch{ConfVer: 0, Version: 0})

	controller.Dispatch(region, DispatchFromHeartBeat, nil)
	re.Equal(uint64(1), op.ConfVerChanged(region))
	re.Equal(2, stream.MsgLength())

	// add and dispatch op again, the op should be stale
	op = NewTestOperator(1, &metapb.RegionEpoch{ConfVer: 0, Version: 0},
		OpRegion, steps...)
	re.True(controller.AddOperator(op))
	re.Equal(uint64(0), op.ConfVerChanged(region))
	re.Equal(3, stream.MsgLength())

	// report region with an abnormal confver
	region = cluster.MockRegionInfo(1, 1, []uint64{1, 2}, []uint64{},
		&metapb.RegionEpoch{ConfVer: 1, Version: 0})
	controller.Dispatch(region, DispatchFromHeartBeat, nil)
	re.Equal(uint64(0), op.ConfVerChanged(region))
	// no new step
	re.Equal(3, stream.MsgLength())
}

func (suite *operatorControllerTestSuite) TestInfluenceOpt() {
	re := suite.Require()
	cluster := mockcluster.NewCluster(suite.ctx, mockconfig.NewTestOptions())
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, cluster, false /* no need to run */)
	controller := NewController(suite.ctx, cluster.GetBasicCluster(), cluster.GetSharedConfig(), stream)
	cluster.AddLeaderRegionWithRange(1, "200", "300", 1, 2, 3)
	op := &Operator{
		regionID: 1,
		kind:     OpRegion,
		steps: []OpStep{
			AddLearner{ToStore: 2, PeerID: 2},
		},
		timeout: time.Minute,
	}
	re.True(controller.addOperatorInner(op))
	op.Start()
	inf := controller.GetOpInfluence(cluster.GetBasicCluster())
	re.Len(inf.StoresInfluence, 1)
	inf = controller.GetOpInfluence(cluster.GetBasicCluster(), nil)
	re.Len(inf.StoresInfluence, 1)
	inf = controller.GetOpInfluence(cluster.GetBasicCluster(), WithRangeOption([]keyutil.KeyRange{{StartKey: []byte("100"), EndKey: []byte("200")}}))
	re.Empty(inf.StoresInfluence)
	inf = controller.GetOpInfluence(cluster.GetBasicCluster(), WithRangeOption([]keyutil.KeyRange{{StartKey: []byte("100"), EndKey: []byte("400")}}))
	re.Len(inf.StoresInfluence, 1)
	cluster.ResetRegionCache()
	inf = controller.GetOpInfluence(cluster.GetBasicCluster(), WithRangeOption([]keyutil.KeyRange{{StartKey: []byte("100"), EndKey: []byte("400")}}))
	re.Empty(inf.StoresInfluence)
	inf = controller.GetOpInfluence(nil, WithRangeOption([]keyutil.KeyRange{{StartKey: []byte("100"), EndKey: []byte("400")}}))
	re.Empty(inf.StoresInfluence)
	opt := WithRangeOption([]keyutil.KeyRange{{StartKey: []byte("100"), EndKey: []byte("400")}})
	re.False(opt(nil))
}

func (suite *operatorControllerTestSuite) TestCalcInfluence() {
	re := suite.Require()
	cluster := mockcluster.NewCluster(suite.ctx, mockconfig.NewTestOptions())
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, cluster, false /* no need to run */)
	controller := NewController(suite.ctx, cluster.GetBasicCluster(), cluster.GetSharedConfig(), stream)

	epoch := &metapb.RegionEpoch{ConfVer: 0, Version: 0}
	region := cluster.MockRegionInfo(1, 1, []uint64{2}, []uint64{}, epoch)
	region = region.Clone(core.SetApproximateSize(20))
	cluster.PutRegion(region)
	cluster.AddRegionStore(1, 1)
	cluster.AddRegionStore(3, 1)

	steps := []OpStep{
		AddLearner{ToStore: 3, PeerID: 3},
		PromoteLearner{ToStore: 3, PeerID: 3},
		TransferLeader{FromStore: 1, ToStore: 3},
		RemovePeer{FromStore: 1},
	}
	op := NewTestOperator(1, epoch, OpRegion, steps...)
	re.True(controller.AddOperator(op))

	check := func(influence *OpInfluence, id uint64, expect *StoreInfluence) {
		si := influence.GetStoreInfluence(id)
		re.Equal(si.LeaderCount, expect.LeaderCount)
		re.Equal(si.LeaderSize, expect.LeaderSize)
		re.Equal(si.RegionCount, expect.RegionCount)
		re.Equal(si.RegionSize, expect.RegionSize)
		re.Equal(si.StepCost[storelimit.AddPeer], expect.StepCost[storelimit.AddPeer])
		re.Equal(si.StepCost[storelimit.RemovePeer], expect.StepCost[storelimit.RemovePeer])
	}

	influence := controller.GetOpInfluence(cluster.GetBasicCluster())
	check(influence, 1, &StoreInfluence{
		LeaderSize:  -20,
		LeaderCount: -1,
		RegionSize:  -20,
		RegionCount: -1,
		StepCost: map[storelimit.Type]int64{
			storelimit.RemovePeer: 200,
		},
	})
	check(influence, 3, &StoreInfluence{
		LeaderSize:  20,
		LeaderCount: 1,
		RegionSize:  20,
		RegionCount: 1,
		StepCost: map[storelimit.Type]int64{
			storelimit.AddPeer: 200,
		},
	})

	region2 := region.Clone(
		core.WithAddPeer(&metapb.Peer{Id: 3, StoreId: 3, Role: metapb.PeerRole_Learner}),
		core.WithIncConfVer(),
	)
	re.True(steps[0].IsFinish(region2))
	op.Check(region2)

	influence = controller.GetOpInfluence(cluster.GetBasicCluster())
	check(influence, 1, &StoreInfluence{
		LeaderSize:  -20,
		LeaderCount: -1,
		RegionSize:  -20,
		RegionCount: -1,
		StepCost: map[storelimit.Type]int64{
			storelimit.RemovePeer: 200,
		},
	})
	check(influence, 3, &StoreInfluence{
		LeaderSize:  20,
		LeaderCount: 1,
		RegionSize:  0,
		RegionCount: 0,
		StepCost:    make(map[storelimit.Type]int64),
	})
}

func (suite *operatorControllerTestSuite) TestDispatchUnfinishedStep() {
	re := suite.Require()
	cluster := mockcluster.NewCluster(suite.ctx, mockconfig.NewTestOptions())
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, cluster, false /* no need to run */)
	controller := NewController(suite.ctx, cluster.GetBasicCluster(), cluster.GetSharedConfig(), stream)

	// Create a new region with epoch(0, 0)
	// the region has two peers with its peer id allocated incrementally.
	// so the two peers are {peerid: 1, storeid: 1}, {peerid: 2, storeid: 2}
	// The peer on store 1 is the leader
	epoch := &metapb.RegionEpoch{ConfVer: 0, Version: 0}
	region := cluster.MockRegionInfo(1, 1, []uint64{2}, []uint64{}, epoch)
	// Put region into cluster, otherwise, AddOperator will fail because of
	// missing region
	cluster.PutRegion(region)
	cluster.AddRegionStore(1, 1)
	cluster.AddRegionStore(3, 1)
	// The next allocated peer should have peerid 3, so we add this peer
	// to store 3
	testSteps := [][]OpStep{
		{
			AddLearner{ToStore: 3, PeerID: 3},
			PromoteLearner{ToStore: 3, PeerID: 3},
			TransferLeader{FromStore: 1, ToStore: 3},
			RemovePeer{FromStore: 1},
		},
		{
			AddLearner{ToStore: 3, PeerID: 3, IsLightWeight: true},
			PromoteLearner{ToStore: 3, PeerID: 3},
			TransferLeader{FromStore: 1, ToStore: 3},
			RemovePeer{FromStore: 1},
		},
	}

	for _, steps := range testSteps {
		// Create an operator
		op := NewTestOperator(1, epoch, OpRegion, steps...)
		re.True(controller.AddOperator(op))
		re.Equal(1, stream.MsgLength())

		// Create region2 which is cloned from the original region.
		// region2 has peer 2 in pending state, so the AddPeer step
		// is left unfinished
		region2 := region.Clone(
			core.WithAddPeer(&metapb.Peer{Id: 3, StoreId: 3, Role: metapb.PeerRole_Learner}),
			core.WithPendingPeers([]*metapb.Peer{
				{Id: 3, StoreId: 3, Role: metapb.PeerRole_Learner},
			}),
			core.WithIncConfVer(),
		)
		re.NotNil(region2.GetPendingPeers())

		re.False(steps[0].IsFinish(region2))
		controller.Dispatch(region2, DispatchFromHeartBeat, nil)

		// In this case, the conf version has been changed, but the
		// peer added is in pending state, the operator should not be
		// removed by the stale checker
		re.Equal(uint64(1), op.ConfVerChanged(region2))
		re.NotNil(controller.GetOperator(1))

		// The operator is valid yet, but the step should not be sent
		// again, because it is in pending state, so the message channel
		// should not be increased
		re.Equal(1, stream.MsgLength())

		// Finish the step by clearing the pending state
		region3 := region.Clone(
			core.WithAddPeer(&metapb.Peer{Id: 3, StoreId: 3, Role: metapb.PeerRole_Learner}),
			core.WithIncConfVer(),
		)
		re.True(steps[0].IsFinish(region3))
		controller.Dispatch(region3, DispatchFromHeartBeat, nil)
		re.Equal(uint64(1), op.ConfVerChanged(region3))
		re.Equal(2, stream.MsgLength())

		region4 := region3.Clone(
			core.WithRole(3, metapb.PeerRole_Voter),
			core.WithIncConfVer(),
		)
		re.True(steps[1].IsFinish(region4))
		controller.Dispatch(region4, DispatchFromHeartBeat, nil)
		re.Equal(uint64(2), op.ConfVerChanged(region4))
		re.Equal(3, stream.MsgLength())

		// Transfer leader
		region5 := region4.Clone(
			core.WithLeader(region4.GetStorePeer(3)),
		)
		re.True(steps[2].IsFinish(region5))
		controller.Dispatch(region5, DispatchFromHeartBeat, nil)
		re.Equal(uint64(2), op.ConfVerChanged(region5))
		re.Equal(4, stream.MsgLength())

		// Remove peer
		region6 := region5.Clone(
			core.WithRemoveStorePeer(1),
			core.WithIncConfVer(),
		)
		re.True(steps[3].IsFinish(region6))
		controller.Dispatch(region6, DispatchFromHeartBeat, nil)
		re.Equal(uint64(3), op.ConfVerChanged(region6))

		// The Operator has finished, so no message should be sent
		re.Equal(4, stream.MsgLength())
		re.Nil(controller.GetOperator(1))
		e := stream.Drain(4)
		re.NoError(e)
	}
}

func (suite *operatorControllerTestSuite) newRegionInfo(id uint64, startKey, endKey string, size, keys int64, leader []uint64, peers ...[]uint64) *core.RegionInfo {
	re := suite.Require()
	prs := make([]*metapb.Peer, 0, len(peers))
	for _, peer := range peers {
		prs = append(prs, &metapb.Peer{Id: peer[0], StoreId: peer[1]})
	}
	start, err := hex.DecodeString(startKey)
	re.NoError(err)
	end, err := hex.DecodeString(endKey)
	re.NoError(err)
	return core.NewRegionInfo(
		&metapb.Region{
			Id:       id,
			StartKey: start,
			EndKey:   end,
			Peers:    prs,
		},
		&metapb.Peer{Id: leader[0], StoreId: leader[1]},
		core.SetApproximateSize(size),
		core.SetApproximateKeys(keys),
	)
}

func checkRemoveOperatorSuccess(re *require.Assertions, oc *Controller, op *Operator) {
	re.True(oc.RemoveOperator(op))
	re.True(op.IsEnd())
	re.Equal(op, oc.GetOperatorStatus(op.RegionID()).Operator)
}

func (suite *operatorControllerTestSuite) TestAddWaitingOperator() {
	re := suite.Require()
	opts := mockconfig.NewTestOptions()
	cluster := mockcluster.NewCluster(suite.ctx, opts)
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, cluster, false /* no need to run */)
	controller := NewController(suite.ctx, cluster.GetBasicCluster(), cluster.GetSharedConfig(), stream)
	cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
	cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})
	addPeerOp := func(i uint64) *Operator {
		start := fmt.Sprintf("%da", i)
		end := fmt.Sprintf("%db", i)
		region := suite.newRegionInfo(i, start, end, 1, 0, []uint64{101, 1}, []uint64{101, 1})
		cluster.PutRegion(region)
		peer := &metapb.Peer{
			StoreId: 2,
		}
		op, err := CreateAddPeerOperator("add-peer", cluster, region, peer, OpKind(0))
		re.NoError(err)
		re.NotNil(op)

		return op
	}

	// a batch of operators should be added atomically
	var batch []*Operator
	for i := range cluster.GetSchedulerMaxWaitingOperator() {
		batch = append(batch, addPeerOp(i))
	}
	added := controller.AddWaitingOperator(batch...)
	re.Equal(int(cluster.GetSchedulerMaxWaitingOperator()), added)

	// test adding a batch of operators when some operators will get false in check
	// and remain operators can be added normally
	batch = append(batch, addPeerOp(cluster.GetSchedulerMaxWaitingOperator()))
	added = controller.AddWaitingOperator(batch...)
	re.Equal(1, added)

	scheduleCfg := opts.GetScheduleConfig().Clone()
	scheduleCfg.SchedulerMaxWaitingOperator = 1
	opts.SetScheduleConfig(scheduleCfg)
	batch = append(batch, addPeerOp(100))
	added = controller.AddWaitingOperator(batch...)
	re.Equal(1, added)
	re.NotNil(controller.GetOperator(uint64(100)))

	source := suite.newRegionInfo(101, "1a", "1b", 1, 1, []uint64{101, 1}, []uint64{101, 1})
	cluster.PutRegion(source)
	target := suite.newRegionInfo(102, "0a", "0b", 1, 1, []uint64{101, 1}, []uint64{101, 1})
	cluster.PutRegion(target)

	ops, err := CreateMergeRegionOperator("merge-region", cluster, source, target, OpMerge)
	re.NoError(err)
	re.Len(ops, 2)

	// test with label schedule=deny
	labelerManager := cluster.GetRegionLabeler()
	err = labelerManager.SetLabelRule(&labeler.LabelRule{
		ID:       "schedulelabel",
		Labels:   []labeler.RegionLabel{{Key: "schedule", Value: "deny"}},
		RuleType: labeler.KeyRange,
		Data:     []any{map[string]any{"start_key": "1a", "end_key": "1b"}},
	})
	re.NoError(err)

	re.True(labelerManager.ScheduleDisabled(source))
	// add operator should be success since it is not check in addWaitingOperator
	re.Equal(2, controller.AddWaitingOperator(ops...))
}

// issue #5279
func (suite *operatorControllerTestSuite) TestInvalidStoreId() {
	re := suite.Require()
	opt := mockconfig.NewTestOptions()
	tc := mockcluster.NewCluster(suite.ctx, opt)
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, tc, false /* no need to run */)
	oc := NewController(suite.ctx, tc.GetBasicCluster(), tc.GetSharedConfig(), stream)
	// If PD and store 3 are gone, PD will not have info of store 3 after recreating it.
	tc.AddRegionStore(1, 1)
	tc.AddRegionStore(2, 1)
	tc.AddRegionStore(3, 1)
	tc.AddRegionStore(4, 1)
	tc.AddLeaderRegionWithRange(1, "", "", 1, 2, 3, 4)
	// Remove store 3 to simulate the scenario where store 3 is gone
	store3 := tc.GetStore(3)
	tc.GetBasicCluster().DeleteStore(store3)
	steps := []OpStep{
		RemovePeer{FromStore: 3, PeerID: 3, IsDownStore: false},
	}
	op := NewTestOperator(1, &metapb.RegionEpoch{}, OpRegion, steps...)
	re.True(oc.AddOperator(op))
	// Although store 3 does not exist in PD, PD can also send op to TiKV.
	re.Equal(pdpb.OperatorStatus_RUNNING, oc.GetOperatorStatus(1).Status)
}

func TestConcurrentAddOperatorAndSetStoreLimit(t *testing.T) {
	as := assert.New(t)
	opt := mockconfig.NewTestOptions()
	ctx := t.Context()
	tc := mockcluster.NewCluster(ctx, opt)
	stream := hbstream.NewTestHeartbeatStreams(ctx, tc, false /* no need to run */)
	oc := NewController(ctx, tc.GetBasicCluster(), tc.GetSharedConfig(), stream)

	regionNum := 1000
	limit := 1600.0
	storeID := uint64(2)
	for i := 1; i < 4; i++ {
		tc.AddRegionStore(uint64(i), regionNum)
		tc.SetStoreLimit(uint64(i), storelimit.AddPeer, limit)
	}
	for i := 1; i <= regionNum; i++ {
		tc.AddLeaderRegion(uint64(i), 1, 3, 4)
	}

	// Add operator and set store limit concurrently
	var wg sync.WaitGroup
	for i := 1; i < 10; i++ {
		wg.Add(1)
		go func(i uint64) {
			defer wg.Done()
			for j := 1; j < 10; j++ {
				regionID := uint64(j) + i*100
				op := NewTestOperator(regionID, tc.GetRegion(regionID).GetRegionEpoch(), OpRegion, AddPeer{ToStore: storeID, PeerID: regionID})
				if !as.True(oc.AddOperator(op)) {
					return
				}
				tc.SetStoreLimit(storeID, storelimit.AddPeer, limit-float64(j)) // every goroutine set a different limit
			}
		}(uint64(i))
	}
	wg.Wait()
}

// TestMergeOperatorsSynchronousCancellation tests that when one merge operator is cancelled,
// its related merge operator is also cancelled synchronously.
// This applies to both OpMerge and OpAffinity merge operators.
// It also verifies AddWaitingOperator and checkOperatorLightly work correctly for both types.
func (suite *operatorControllerTestSuite) TestMergeOperatorsSynchronousCancellation() {
	re := suite.Require()
	opts := mockconfig.NewTestOptions()
	cluster := mockcluster.NewCluster(suite.ctx, opts)
	stream := hbstream.NewTestHeartbeatStreams(suite.ctx, cluster, false)
	controller := NewController(suite.ctx, cluster.GetBasicCluster(), cluster.GetSharedConfig(), stream)

	// Add stores
	cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
	cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
	cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})

	testCases := []struct {
		name               string
		desc               string
		kind               OpKind
		source             *core.RegionInfo
		target             *core.RegionInfo
		verifyOpMergeCount bool
	}{
		{
			name:               "OpMerge operators",
			desc:               "merge-region",
			kind:               OpMerge,
			source:             suite.newRegionInfo(101, "1a", "1b", 10, 10, []uint64{101, 1}, []uint64{101, 1}),
			target:             suite.newRegionInfo(102, "1b", "1c", 10, 10, []uint64{101, 1}, []uint64{101, 1}),
			verifyOpMergeCount: false, // OpMerge operators count towards OpMerge
		},
		{
			name:               "OpAffinity merge operators",
			desc:               "affinity-merge-region",
			kind:               OpAffinity,
			source:             suite.newRegionInfo(201, "2a", "2b", 10, 10, []uint64{101, 1}, []uint64{101, 1}),
			target:             suite.newRegionInfo(202, "2b", "2c", 10, 10, []uint64{101, 1}, []uint64{101, 1}),
			verifyOpMergeCount: true, // OpAffinity operators should NOT count towards OpMerge
		},
	}

	for _, tc := range testCases {
		suite.Run(tc.name, func() {
			cluster.PutRegion(tc.source)
			cluster.PutRegion(tc.target)

			// Test 1: Verify checkOperatorLightly works for merge operators
			ops1, err := CreateMergeRegionOperator(tc.desc, cluster, tc.source, tc.target, tc.kind)
			re.NoError(err)
			re.Len(ops1, 2)

			// checkOperatorLightly should succeed initially
			r, reason := controller.checkOperatorLightly(ops1[0])
			re.Empty(reason)
			re.Equal(tc.source, r)

			// Change region epoch version, checkOperatorLightly should fail with EpochNotMatch
			tc.source.GetMeta().RegionEpoch = &metapb.RegionEpoch{ConfVer: 0, Version: 1}
			cluster.PutRegion(tc.source)
			r, reason = controller.checkOperatorLightly(ops1[0])
			re.Nil(r)
			re.Equal(EpochNotMatch, reason)

			// Reset epoch for next tests
			tc.source.GetMeta().RegionEpoch = &metapb.RegionEpoch{ConfVer: 0, Version: 0}
			cluster.PutRegion(tc.source)

			// Test 2: Verify AddWaitingOperator recognizes merge operators as paired
			ops2, err := CreateMergeRegionOperator(tc.desc, cluster, tc.source, tc.target, tc.kind)
			re.NoError(err)
			re.Len(ops2, 2)

			// Both operators should have RelatedMergeRegion set
			re.NotZero(ops2[0].GetRelatedMergeRegion())
			re.NotZero(ops2[1].GetRelatedMergeRegion())

			// AddWaitingOperator should recognize them as paired and count as 2
			added := controller.AddWaitingOperator(ops2...)
			re.Equal(2, added)

			// Promote to running operators
			controller.PromoteWaitingOperator()
			controller.PromoteWaitingOperator()

			// Verify both operators are added
			op1 := controller.GetOperator(tc.source.GetID())
			re.NotNil(op1)
			op2 := controller.GetOperator(tc.target.GetID())
			re.NotNil(op2)

			// Test 3: Verify synchronous cancellation
			// Verify RelatedMergeRegion is set
			re.Equal(tc.target.GetID(), op1.GetRelatedMergeRegion())
			re.Equal(tc.source.GetID(), op2.GetRelatedMergeRegion())

			// Verify operator kind
			re.Equal(tc.kind, op1.Kind())
			re.Equal(tc.kind, op2.Kind())

			// Remove one operator
			removed := controller.RemoveOperator(op1)
			re.True(removed)

			// Verify both operators are removed (synchronous cancellation)
			re.Nil(controller.GetOperator(tc.source.GetID()))
			re.Nil(controller.GetOperator(tc.target.GetID()))

			// Verify both operators are cancelled
			re.Equal(CANCELED, op1.Status())
			re.Equal(CANCELED, op2.Status())

			// For OpAffinity, verify operator count is correct (should not count as OpMerge)
			if tc.verifyOpMergeCount {
				re.Equal(uint64(0), controller.OperatorCount(OpMerge))
			}
		})
	}
}

func (suite *operatorControllerTestSuite) TestReplaceMergeOperatorPreservesNewOperator() {
	newSetup := func() (*mockcluster.Cluster, *Controller, *core.RegionInfo, *core.RegionInfo) {
		opts := mockconfig.NewTestOptions()
		cluster := mockcluster.NewCluster(suite.ctx, opts)
		stream := hbstream.NewTestHeartbeatStreams(suite.ctx, cluster, false)
		controller := NewController(suite.ctx, cluster.GetBasicCluster(), cluster.GetSharedConfig(), stream)
		cluster.AddLabelsStore(1, 1, map[string]string{"host": "host1"})
		cluster.AddLabelsStore(2, 1, map[string]string{"host": "host2"})
		cluster.AddLabelsStore(3, 1, map[string]string{"host": "host3"})
		source := suite.newRegionInfo(301, "3a", "3b", 10, 10, []uint64{301, 1}, []uint64{302, 2})
		target := suite.newRegionInfo(302, "3b", "3c", 10, 10, []uint64{303, 1}, []uint64{304, 2})
		cluster.PutRegion(source)
		cluster.PutRegion(target)
		return cluster, controller, source, target
	}

	newUnsyncedPair := func(source, target *core.RegionInfo, kind OpKind) (*Operator, *Operator) {
		opA := NewOperator("manual-merge", "test", source.GetID(), source.GetRegionEpoch(), kind, 10, TransferLeader{FromStore: 1, ToStore: 2})
		opB := NewOperator("manual-merge", "test", target.GetID(), target.GetRegionEpoch(), kind, 10, TransferLeader{FromStore: 1, ToStore: 2})
		opA.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(target.GetID(), 10))
		opB.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(source.GetID(), 10))
		return opA, opB
	}

	suite.Run("AddOperator replaces one side of merge pair", func() {
		re := suite.Require()
		cluster, controller, source, target := newSetup()
		mergeOps, err := CreateMergeRegionOperator("merge-region", cluster, source, target, OpMerge)
		re.NoError(err)
		re.True(controller.AddOperator(mergeOps...))
		oldSourceOp := mergeOps[0]
		oldTargetOp := mergeOps[1]

		newOp := NewOperator("admin-transfer", "test", target.GetID(), target.GetRegionEpoch(), OpAdmin, 10, TransferLeader{FromStore: 1, ToStore: 2})
		re.True(controller.AddOperator(newOp))

		re.Same(newOp, controller.GetOperator(target.GetID()))
		re.Nil(controller.GetOperator(source.GetID()))
		re.Equal(STARTED, newOp.Status())
		re.Equal(REPLACED, oldTargetOp.Status())
		re.Equal(CANCELED, oldSourceOp.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))
		re.Equal(uint64(1), controller.OperatorCount(OpAdmin))
	})

	suite.Run("PromoteWaitingOperator replaces one side of merge pair", func() {
		re := suite.Require()
		cluster, controller, source, target := newSetup()
		mergeOps, err := CreateMergeRegionOperator("merge-region", cluster, source, target, OpMerge)
		re.NoError(err)
		re.True(controller.AddOperator(mergeOps...))
		oldSourceOp := mergeOps[0]
		oldTargetOp := mergeOps[1]

		newOp := NewOperator("admin-transfer", "test", target.GetID(), target.GetRegionEpoch(), OpAdmin, 10, TransferLeader{FromStore: 1, ToStore: 2})
		re.Equal(1, controller.AddWaitingOperator(newOp))

		re.Same(newOp, controller.GetOperator(target.GetID()))
		re.Nil(controller.GetOperator(source.GetID()))
		re.Equal(STARTED, newOp.Status())
		re.Equal(REPLACED, oldTargetOp.Status())
		re.Equal(CANCELED, oldSourceOp.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))
		re.Equal(uint64(1), controller.OperatorCount(OpAdmin))
	})

	suite.Run("AddOperator replaces merge pair with higher priority merge pair", func() {
		re := suite.Require()
		cluster, controller, source, target := newSetup()
		oldOps, err := CreateMergeRegionOperator("merge-region", cluster, source, target, OpMerge)
		re.NoError(err)
		re.True(controller.AddOperator(oldOps...))

		newOps, err := CreateMergeRegionOperator("admin-merge-region", cluster, source, target, OpAdmin|OpMerge)
		re.NoError(err)
		re.True(controller.AddOperator(newOps...))

		re.Same(newOps[0], controller.GetOperator(source.GetID()))
		re.Same(newOps[1], controller.GetOperator(target.GetID()))
		re.Equal(STARTED, newOps[0].Status())
		re.Equal(STARTED, newOps[1].Status())
		re.Equal(REPLACED, oldOps[0].Status())
		re.Equal(CANCELED, oldOps[1].Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))
		re.Equal(uint64(2), controller.OperatorCount(OpAdmin))
	})

	suite.Run("stale related merge cleanup ignores newer merge pair on same regions", func() {
		re := suite.Require()
		cluster, controller, source, target := newSetup()
		oldOps, err := CreateMergeRegionOperator("merge-region", cluster, source, target, OpMerge)
		re.NoError(err)
		newOps, err := CreateMergeRegionOperator("admin-merge-region", cluster, source, target, OpAdmin|OpMerge)
		re.NoError(err)
		re.True(controller.AddOperator(newOps...))

		// Simulate a delayed removeRelatedMergeOperator from an already-replaced older merge operator.
		controller.removeRelatedMergeOperator(oldOps[1])

		re.Same(newOps[0], controller.GetOperator(source.GetID()))
		re.Same(newOps[1], controller.GetOperator(target.GetID()))
		re.Equal(STARTED, newOps[0].Status())
		re.Equal(STARTED, newOps[1].Status())
		re.Equal(uint64(2), controller.OperatorCount(OpAdmin))
	})

	suite.Run("stale related merge cleanup ignores unrelated operator on partner region", func() {
		re := suite.Require()
		cluster, controller, source, target := newSetup()
		oldOps, err := CreateMergeRegionOperator("merge-region", cluster, source, target, OpMerge)
		re.NoError(err)
		unrelatedOp := NewOperator("admin-transfer", "test", source.GetID(), source.GetRegionEpoch(), OpAdmin, 10, TransferLeader{FromStore: 1, ToStore: 2})
		re.True(controller.AddOperator(unrelatedOp))

		controller.removeRelatedMergeOperator(oldOps[1])

		re.Same(unrelatedOp, controller.GetOperator(source.GetID()))
		re.Equal(STARTED, unrelatedOp.Status())
		re.Equal(uint64(1), controller.OperatorCount(OpAdmin))
	})

	suite.Run("synced manual pairs support interleaved and split AddOperator and resist stale cleanup", func() {
		re := suite.Require()
		cluster, controller, source, target := newSetup()
		extra := suite.newRegionInfo(303, "3c", "3d", 10, 10, []uint64{305, 1}, []uint64{306, 2})
		cluster.PutRegion(extra)

		newSyncedPair := func() (*Operator, *Operator) {
			opA := NewOperator("manual-merge", "test", source.GetID(), source.GetRegionEpoch(), OpMerge, 10, TransferLeader{FromStore: 1, ToStore: 2})
			opB := NewOperator("manual-merge", "test", target.GetID(), target.GetRegionEpoch(), OpMerge, 10, TransferLeader{FromStore: 1, ToStore: 2})
			opA.Sync(opB)
			return opA, opB
		}

		// Interleaved submission: AddOperator(A, X, B)
		oldA, oldB := newSyncedPair()
		extraOp := NewOperator("extra-transfer", "test", extra.GetID(), extra.GetRegionEpoch(), OpLeader, 10, TransferLeader{FromStore: 1, ToStore: 2})
		re.True(controller.AddOperator(oldA, extraOp, oldB))
		re.True(controller.RemoveOperator(extraOp))

		// Pause after removing oldA from the map (before its removeRelatedMergeOperator runs),
		// remove oldB, install a newer generation via split AddOperator(newA)/AddOperator(newB),
		// then resume oldA cleanup.
		re.True(controller.deleteOperatorWithoutBury(oldA))
		re.True(controller.deleteOperatorWithoutBury(oldB))
		re.True(oldA.Cancel(AdminStop))
		re.True(oldB.Cancel(AdminStop))
		controller.buryOperator(oldA)
		controller.buryOperator(oldB)

		newA, newB := newSyncedPair()
		re.True(controller.AddOperator(newA))
		re.True(controller.AddOperator(newB))
		controller.removeRelatedMergeOperator(oldA)

		re.Same(newA, controller.GetOperator(source.GetID()))
		re.Same(newB, controller.GetOperator(target.GetID()))
		re.Equal(STARTED, newA.Status())
		re.Equal(STARTED, newB.Status())
		re.Equal(uint64(2), controller.OperatorCount(OpMerge))

		// Normal removal of one side of the split-submitted synced pair still cancels its partner.
		re.True(controller.RemoveOperator(newA))
		re.Nil(controller.GetOperator(source.GetID()))
		re.Nil(controller.GetOperator(target.GetID()))
		re.Equal(CANCELED, newB.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))
	})

	suite.Run("unsynced manual pair is accepted in interleaved AddOperator batch", func() {
		re := suite.Require()
		cluster, controller, source, target := newSetup()
		extra := suite.newRegionInfo(303, "3c", "3d", 10, 10, []uint64{305, 1}, []uint64{306, 2})
		cluster.PutRegion(extra)

		opA, opB := newUnsyncedPair(source, target, OpMerge)
		extraOp := NewOperator("extra-transfer", "test", extra.GetID(), extra.GetRegionEpoch(), OpLeader, 10, TransferLeader{FromStore: 1, ToStore: 2})
		re.True(controller.AddOperator(opA, extraOp, opB))
		re.Same(opA, controller.GetOperator(source.GetID()))
		re.Same(opB, controller.GetOperator(target.GetID()))
		re.Same(extraOp, controller.GetOperator(extra.GetID()))
	})

	suite.Run("unsynced waiting pair resists stale cleanup and cancels partner on replacement", func() {
		re := suite.Require()
		_, controller, source, target := newSetup()

		// Delayed cleanup from opA must not cancel a newer unsynced generation.
		opA, opB := newUnsyncedPair(source, target, OpMerge)
		re.True(controller.AddOperator(opA, opB))
		re.True(controller.deleteOperatorWithoutBury(opA))
		re.True(controller.deleteOperatorWithoutBury(opB))
		re.True(opA.Cancel(AdminStop))
		re.True(opB.Cancel(AdminStop))
		controller.buryOperator(opA)
		controller.buryOperator(opB)

		// AddWaitingOperator accepts unsynced reciprocal pairs and preserves them against stale cleanup.
		waitA, waitB := newUnsyncedPair(source, target, OpMerge)
		re.Equal(2, controller.AddWaitingOperator(waitA, waitB))
		re.Same(waitA, controller.GetOperator(source.GetID()))
		re.Same(waitB, controller.GetOperator(target.GetID()))
		controller.removeRelatedMergeOperator(opA)
		re.Same(waitA, controller.GetOperator(source.GetID()))
		re.Same(waitB, controller.GetOperator(target.GetID()))
		re.Equal(STARTED, waitA.Status())
		re.Equal(STARTED, waitB.Status())
		re.Equal(uint64(2), controller.OperatorCount(OpMerge))

		// Replacing one side of an unsynced waiting pair cancels its partner without canceling the replacement.
		replacement := NewOperator("admin-transfer", "test", target.GetID(), target.GetRegionEpoch(), OpAdmin, 10, TransferLeader{FromStore: 1, ToStore: 2})
		re.True(controller.AddOperator(replacement))
		re.Same(replacement, controller.GetOperator(target.GetID()))
		re.Nil(controller.GetOperator(source.GetID()))
		re.Equal(CANCELED, waitA.Status())
		re.Equal(REPLACED, waitB.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))
	})

	suite.Run("unsynced split pair resists stale cleanup and yields to higher priority split pair", func() {
		re := suite.Require()
		_, controller, source, target := newSetup()
		staleA, staleB := newUnsyncedPair(source, target, OpMerge)
		re.True(controller.AddOperator(staleA, staleB))
		re.True(controller.RemoveOperator(staleA))

		// Split AddOperator(splitA); AddOperator(splitB) without Sync pairs both operators,
		// resists stale cleanup, and allows higher-priority split replacement.
		splitA, splitB := newUnsyncedPair(source, target, OpMerge)
		re.True(controller.AddOperator(splitA))
		re.True(controller.AddOperator(splitB))
		controller.removeRelatedMergeOperator(staleA)
		re.Same(splitA, controller.GetOperator(source.GetID()))
		re.Same(splitB, controller.GetOperator(target.GetID()))
		re.Equal(uint64(2), controller.OperatorCount(OpMerge))

		higherA, higherB := newUnsyncedPair(source, target, OpAdmin|OpMerge)
		re.True(controller.AddOperator(higherA))
		re.True(controller.AddOperator(higherB))
		re.Same(higherA, controller.GetOperator(source.GetID()))
		re.Same(higherB, controller.GetOperator(target.GetID()))
		re.Equal(REPLACED, splitA.Status())
		re.Equal(CANCELED, splitB.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))
		re.Equal(uint64(2), controller.OperatorCount(OpAdmin))

		re.True(controller.RemoveOperator(higherA))
		re.Nil(controller.GetOperator(source.GetID()))
		re.Nil(controller.GetOperator(target.GetID()))
		re.Equal(CANCELED, higherB.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpAdmin))
	})

	suite.Run("reverse-order higher priority unsynced split pair replaces complete pair", func() {
		re := suite.Require()
		_, controller, source, target := newSetup()

		// Reverse-order higher-priority unsynced split replacement of a complete pair
		// preserves both replacement operators because the existing pair's token is already claimed.
		origA, origB := newUnsyncedPair(source, target, OpMerge)
		re.True(controller.AddOperator(origA))
		re.True(controller.AddOperator(origB))
		completeRevA, completeRevB := newUnsyncedPair(source, target, OpAdmin|OpMerge)
		re.True(controller.AddOperator(completeRevB))
		re.True(controller.AddOperator(completeRevA))
		re.Same(completeRevA, controller.GetOperator(source.GetID()))
		re.Same(completeRevB, controller.GetOperator(target.GetID()))
		re.Equal(CANCELED, origA.Status())
		re.Equal(REPLACED, origB.Status())
		re.Equal(STARTED, completeRevA.Status())
		re.Equal(STARTED, completeRevB.Status())
		re.True(controller.RemoveOperator(completeRevA))
		re.Equal(CANCELED, completeRevB.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))
		re.Equal(uint64(0), controller.OperatorCount(OpAdmin))
	})

	suite.Run("reverse-order synced higher priority pair replaces unsynced orphan", func() {
		re := suite.Require()
		_, controller, source, target := newSetup()

		// Synced higher-priority pairs submitted in reverse order after a lower-priority
		// unsynced split submission preserve both halves.
		syncedOrphanA, _ := newUnsyncedPair(source, target, OpMerge)
		re.True(controller.AddOperator(syncedOrphanA))
		syncedRevA, syncedRevB := newUnsyncedPair(source, target, OpAdmin|OpMerge)
		syncedRevA.Sync(syncedRevB)
		re.True(controller.AddOperator(syncedRevB))
		re.True(controller.AddOperator(syncedRevA))
		re.Same(syncedRevA, controller.GetOperator(source.GetID()))
		re.Same(syncedRevB, controller.GetOperator(target.GetID()))
		re.Equal(REPLACED, syncedOrphanA.Status())
		re.Equal(STARTED, syncedRevA.Status())
		re.Equal(STARTED, syncedRevB.Status())
		re.True(controller.RemoveOperator(syncedRevA))
		re.Equal(CANCELED, syncedRevB.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))
		re.Equal(uint64(0), controller.OperatorCount(OpAdmin))
	})

	suite.Run("synced higher priority pair interleaved with lower priority unsynced split pair", func() {
		re := suite.Require()
		_, controller, source, target := newSetup()

		// Synced higher-priority pairs interleaved with lower-priority unsynced split
		// submissions preserve both halves.
		lowA, lowB := newUnsyncedPair(source, target, OpMerge)
		syncedHighA, syncedHighB := newUnsyncedPair(source, target, OpAdmin|OpMerge)
		syncedHighA.Sync(syncedHighB)
		re.True(controller.AddOperator(lowA))
		re.True(controller.AddOperator(syncedHighA))
		re.True(controller.AddOperator(lowB))
		re.True(controller.AddOperator(syncedHighB))
		re.Same(syncedHighA, controller.GetOperator(source.GetID()))
		re.Same(syncedHighB, controller.GetOperator(target.GetID()))
		re.Equal(REPLACED, lowA.Status())
		re.Equal(REPLACED, lowB.Status())
		re.Equal(STARTED, syncedHighA.Status())
		re.Equal(STARTED, syncedHighB.Status())
		re.True(syncedHighA.isPairedMergeOperator(syncedHighB))
		re.True(controller.RemoveOperator(syncedHighA))
		re.Equal(CANCELED, syncedHighB.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))
		re.Equal(uint64(0), controller.OperatorCount(OpAdmin))
	})

	// Legacy split-submitted reciprocal merge pair with different priorities shares
	// one pair token so removing either half cancels its partner cleanly.
	for _, removePassive := range []bool{true, false} {
		suite.Run(fmt.Sprintf("legacy mixed-priority split pair cancels partner/remove passive %v", removePassive), func() {
			re := suite.Require()
			_, controller, source, target := newSetup()
			step := MergeRegion{FromRegion: source.GetMeta(), ToRegion: target.GetMeta()}
			active := NewOperator("manual-merge", "test", source.GetID(), source.GetRegionEpoch(), OpMerge, 10, step)
			step.IsPassive = true
			passive := NewOperator("manual-merge", "test", target.GetID(), target.GetRegionEpoch(), OpMerge, 10, step)
			active.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(target.GetID(), 10))
			passive.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(source.GetID(), 10))
			passive.SetPriorityLevel(active.GetPriorityLevel() + 1)

			re.True(controller.AddOperator(active))
			re.True(controller.AddOperator(passive))
			if removePassive {
				re.True(controller.RemoveOperator(passive, AdminStop))
				re.Equal(CANCELED, active.Status())
			} else {
				re.True(controller.RemoveOperator(active, AdminStop))
				re.Equal(CANCELED, passive.Status())
			}
			re.Nil(controller.GetOperator(source.GetID()))
			re.Nil(controller.GetOperator(target.GetID()))
			re.Equal(uint64(0), controller.OperatorCount(OpMerge))
		})
	}

	suite.Run("replacing lower-priority half of mixed-priority split pair cancels old partner", func() {
		re := suite.Require()
		_, controller, source, target := newSetup()

		// Replacing the lower-priority half of a mixed-priority split pair with an even
		// higher-priority operator must still cancel the old higher-priority partner
		// instead of rebinding across mismatched priorities.
		mixedActive, mixedPassive := newUnsyncedPair(source, target, OpMerge)
		mixedPassive.SetPriorityLevel(mixedActive.GetPriorityLevel() + 1)
		re.True(controller.AddOperator(mixedActive))
		re.True(controller.AddOperator(mixedPassive))
		urgentA, urgentB := newUnsyncedPair(source, target, OpAdmin|OpMerge)
		re.True(controller.AddOperator(urgentA))
		re.Equal(REPLACED, mixedActive.Status())
		re.Equal(CANCELED, mixedPassive.Status())
		re.Nil(controller.GetOperator(target.GetID()))
		re.True(controller.AddOperator(urgentB))
		re.Same(urgentA, controller.GetOperator(source.GetID()))
		re.Same(urgentB, controller.GetOperator(target.GetID()))
		re.True(urgentA.isPairedMergeOperator(urgentB))
		re.True(controller.RemoveOperator(urgentA))
		re.Equal(CANCELED, urgentB.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))
		re.Equal(uint64(0), controller.OperatorCount(OpAdmin))
	})

	suite.Run("reversed-direction replacement does not rebind to old passive partner", func() {
		re := suite.Require()
		_, controller, source, target := newSetup()

		// Reversed-direction replacement (B->A passive on source replacing A->B active on source)
		// must NOT rebind to the old A->B passive on target even when priorities match.
		abStep := MergeRegion{FromRegion: source.GetMeta(), ToRegion: target.GetMeta()}
		abActive := NewOperator("manual-merge", "test", source.GetID(), source.GetRegionEpoch(), OpMerge, 10, abStep)
		abStep.IsPassive = true
		abPassive := NewOperator("manual-merge", "test", target.GetID(), target.GetRegionEpoch(), OpMerge, 10, abStep)
		abActive.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(target.GetID(), 10))
		abPassive.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(source.GetID(), 10))
		abPassive.SetPriorityLevel(abActive.GetPriorityLevel() + 1)
		re.True(controller.AddOperator(abActive))
		re.True(controller.AddOperator(abPassive))

		baStep := MergeRegion{FromRegion: target.GetMeta(), ToRegion: source.GetMeta()}
		baActive := NewOperator("manual-merge", "test", target.GetID(), target.GetRegionEpoch(), OpMerge, 10, baStep)
		baStep.IsPassive = true
		baPassive := NewOperator("manual-merge", "test", source.GetID(), source.GetRegionEpoch(), OpMerge, 10, baStep)
		baActive.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(source.GetID(), 10))
		baPassive.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(target.GetID(), 10))
		baActive.SetPriorityLevel(abPassive.GetPriorityLevel())
		baPassive.SetPriorityLevel(abPassive.GetPriorityLevel())
		re.True(controller.AddOperator(baPassive))
		re.Equal(REPLACED, abActive.Status())
		re.Equal(CANCELED, abPassive.Status())
		re.Nil(controller.GetOperator(target.GetID()))
		re.True(controller.AddOperator(baActive))
		re.Same(baPassive, controller.GetOperator(source.GetID()))
		re.Same(baActive, controller.GetOperator(target.GetID()))
		re.True(baPassive.isPairedMergeOperator(baActive))
		re.True(controller.RemoveOperator(baPassive))
		re.Equal(CANCELED, baActive.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))
	})

	// Same-direction replacement of a mixed-priority split pair (in either initial
	// submission order) must cancel the old higher-priority partner instead of
	// cross-pairing it with the new attempt, so the new partner is admitted cleanly.
	for _, oldPassiveFirst := range []bool{false, true} {
		suite.Run(fmt.Sprintf("same-direction replacement of mixed-priority split pair/old passive first %v", oldPassiveFirst), func() {
			re := suite.Require()
			_, controller, source, target := newSetup()
			oldStep := MergeRegion{FromRegion: source.GetMeta(), ToRegion: target.GetMeta()}
			oldA := NewOperator("old", "test", source.GetID(), source.GetRegionEpoch(), OpMerge, 10, oldStep)
			oldStep.IsPassive = true
			oldB := NewOperator("old", "test", target.GetID(), target.GetRegionEpoch(), OpMerge, 10, oldStep)
			oldA.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(target.GetID(), 10))
			oldB.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(source.GetID(), 10))
			oldB.SetPriorityLevel(oldA.GetPriorityLevel() + 1)
			if oldPassiveFirst {
				re.True(controller.AddOperator(oldB))
				re.True(controller.AddOperator(oldA))
			} else {
				re.True(controller.AddOperator(oldA))
				re.True(controller.AddOperator(oldB))
			}

			newStep := MergeRegion{FromRegion: source.GetMeta(), ToRegion: target.GetMeta()}
			newA := NewOperator("new", "test", source.GetID(), source.GetRegionEpoch(), OpMerge, 10, newStep)
			newStep.IsPassive = true
			newB := NewOperator("new", "test", target.GetID(), target.GetRegionEpoch(), OpMerge, 10, newStep)
			newA.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(target.GetID(), 10))
			newB.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(source.GetID(), 10))
			newA.SetPriorityLevel(oldB.GetPriorityLevel())
			newB.SetPriorityLevel(oldB.GetPriorityLevel())

			re.True(controller.AddOperator(newA))
			re.Equal(REPLACED, oldA.Status())
			re.Equal(CANCELED, oldB.Status())
			re.Nil(controller.GetOperator(target.GetID()))
			re.True(controller.AddOperator(newB))
			re.Same(newA, controller.GetOperator(source.GetID()))
			re.Same(newB, controller.GetOperator(target.GetID()))
			re.True(newA.isPairedMergeOperator(newB))
			re.True(controller.RemoveOperator(newA))
			re.Equal(CANCELED, newB.Status())
			re.Equal(uint64(0), controller.OperatorCount(OpMerge))
		})
	}

	suite.Run("opposite-direction split operator does not claim active merge token", func() {
		re := suite.Require()
		_, controller, source, target := newSetup()

		// An incompatible opposite-direction split operator must not claim the initial
		// token of an active merge half, so replacing it with the real partner preserves
		// and pairs the intended merge operators.
		keepABStep := MergeRegion{FromRegion: source.GetMeta(), ToRegion: target.GetMeta()}
		keepABActive := NewOperator("manual-merge", "test", source.GetID(), source.GetRegionEpoch(), OpMerge, 10, keepABStep)
		keepABActive.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(target.GetID(), 10))
		keepABActive.SetPriorityLevel(keepABActive.GetPriorityLevel() + 1)
		re.True(controller.AddOperator(keepABActive))

		wrongBAStep := MergeRegion{FromRegion: target.GetMeta(), ToRegion: source.GetMeta()}
		wrongBAActive := NewOperator("manual-merge", "test", target.GetID(), target.GetRegionEpoch(), OpMerge, 10, wrongBAStep)
		wrongBAActive.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(source.GetID(), 10))
		re.True(controller.AddOperator(wrongBAActive))
		re.False(keepABActive.isPairedMergeOperator(wrongBAActive))

		keepABStep.IsPassive = true
		keepABPassive := NewOperator("manual-merge", "test", target.GetID(), target.GetRegionEpoch(), OpAdmin|OpMerge, 10, keepABStep)
		keepABPassive.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(source.GetID(), 10))
		re.True(controller.AddOperator(keepABPassive))
		re.Equal(REPLACED, wrongBAActive.Status())
		re.Same(keepABActive, controller.GetOperator(source.GetID()))
		re.Same(keepABPassive, controller.GetOperator(target.GetID()))
		re.Equal(STARTED, keepABActive.Status())
		re.Equal(STARTED, keepABPassive.Status())
		re.True(keepABActive.isPairedMergeOperator(keepABPassive))
		re.True(controller.RemoveOperator(keepABActive))
		re.Equal(CANCELED, keepABPassive.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))
		re.Equal(uint64(0), controller.OperatorCount(OpAdmin))
	})

	suite.Run("concurrent unsynced split AddOperator shares one token", func() {
		re := suite.Require()
		_, controller, source, target := newSetup()

		// Concurrent split AddOperator(opA) and AddOperator(opB) without Sync must share one token
		// so removing either half always cancels its partner.
		for iter := range 50 {
			concA, concB := newUnsyncedPair(source, target, OpMerge)
			ready := make(chan struct{})
			wg := new(sync.WaitGroup)
			var okA, okB bool
			wg.Go(func() {
				<-ready
				okA = controller.AddOperator(concA)
			})
			wg.Go(func() {
				<-ready
				okB = controller.AddOperator(concB)
			})
			close(ready)
			wg.Wait()
			re.True(okA)
			re.True(okB)
			re.True(concA.isPairedMergeOperator(concB))
			if iter%2 == 0 {
				re.True(controller.RemoveOperator(concA))
				re.Equal(CANCELED, concB.Status())
			} else {
				re.True(controller.RemoveOperator(concB))
				re.Equal(CANCELED, concA.Status())
			}
			re.Nil(controller.GetOperator(source.GetID()))
			re.Nil(controller.GetOperator(target.GetID()))
			re.Equal(uint64(0), controller.OperatorCount(OpMerge))
		}
	})

	suite.Run("concurrent ensureMergePair pairs unsynced source with exactly one partner", func() {
		re := suite.Require()
		_, _, source, target := newSetup()

		// Concurrent ensureMergePair calls racing on the same unsynced source must
		// pair with exactly one partner without racing or leaving a broken token.
		for range 50 {
			sharedA, partner1 := newUnsyncedPair(source, target, OpMerge)
			partner2 := NewOperator("manual-merge", "test", target.GetID(), target.GetRegionEpoch(), OpMerge, 10, TransferLeader{FromStore: 1, ToStore: 2})
			partner2.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(source.GetID(), 10))
			start := make(chan struct{})
			wg := new(sync.WaitGroup)
			var ok1, ok2 bool
			wg.Go(func() {
				<-start
				ok1 = sharedA.ensureMergePair(partner1)
			})
			wg.Go(func() {
				<-start
				ok2 = sharedA.ensureMergePair(partner2)
			})
			close(start)
			wg.Wait()
			re.NotEqual(ok1, ok2)
			if ok1 {
				re.True(sharedA.isPairedMergeOperator(partner1))
				re.False(sharedA.isPairedMergeOperator(partner2))
				re.False(partner2.hasMergePair())
			} else {
				re.True(sharedA.isPairedMergeOperator(partner2))
				re.False(sharedA.isPairedMergeOperator(partner1))
				re.False(partner1.hasMergePair())
			}
		}
	})

	suite.Run("AddWaitingOperator rejects non-reciprocal or half-synced merge pairs", func() {
		re := suite.Require()
		cluster, controller, source, target := newSetup()
		extra := suite.newRegionInfo(303, "3c", "3d", 10, 10, []uint64{305, 1}, []uint64{306, 2})
		cluster.PutRegion(extra)

		// Non-reciprocal RelatedMergeRegion metadata is rejected.
		opA := NewOperator("manual-merge", "test", source.GetID(), source.GetRegionEpoch(), OpMerge, 10, TransferLeader{FromStore: 1, ToStore: 2})
		opB := NewOperator("manual-merge", "test", target.GetID(), target.GetRegionEpoch(), OpMerge, 10, TransferLeader{FromStore: 1, ToStore: 2})
		opA.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(target.GetID(), 10))
		opB.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(extra.GetID(), 10))
		re.Equal(0, controller.AddWaitingOperator(opA, opB))
		re.Equal(CANCELED, opA.Status())
		re.Equal(CANCELED, opB.Status())

		// Half-synced pair (one synced with another operator, one unsynced) is rejected.
		syncedA := NewOperator("manual-merge", "test", source.GetID(), source.GetRegionEpoch(), OpMerge, 10, TransferLeader{FromStore: 1, ToStore: 2})
		syncedOther := NewOperator("manual-merge", "test", target.GetID(), target.GetRegionEpoch(), OpMerge, 10, TransferLeader{FromStore: 1, ToStore: 2})
		syncedA.Sync(syncedOther)
		unsyncedB := NewOperator("manual-merge", "test", target.GetID(), target.GetRegionEpoch(), OpMerge, 10, TransferLeader{FromStore: 1, ToStore: 2})
		unsyncedB.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(source.GetID(), 10))
		re.Equal(0, controller.AddWaitingOperator(syncedA, unsyncedB))
		re.Equal(CANCELED, syncedA.Status())
		re.Equal(CANCELED, unsyncedB.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))

		// Opposite-direction MergeRegion steps with reciprocal metadata are rejected.
		oppA := NewOperator("manual-merge", "test", source.GetID(), source.GetRegionEpoch(), OpMerge, 10, MergeRegion{FromRegion: source.GetMeta(), ToRegion: target.GetMeta()})
		oppB := NewOperator("manual-merge", "test", target.GetID(), target.GetRegionEpoch(), OpMerge, 10, MergeRegion{FromRegion: target.GetMeta(), ToRegion: source.GetMeta()})
		oppA.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(target.GetID(), 10))
		oppB.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(source.GetID(), 10))
		re.Equal(0, controller.AddWaitingOperator(oppA, oppB))
		re.Equal(CANCELED, oppA.Status())
		re.Equal(CANCELED, oppB.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))

		// Pointer *MergeRegion steps are recognized identically to value MergeRegion steps:
		// compatible mixed pointer/value synced pairs and all-pointer split pairs are accepted,
		// while opposite-direction pointer steps are still rejected and nil *MergeRegion steps do not panic.
		ptrActiveStep := &MergeRegion{FromRegion: source.GetMeta(), ToRegion: target.GetMeta()}
		valPassiveStep := MergeRegion{FromRegion: source.GetMeta(), ToRegion: target.GetMeta(), IsPassive: true}
		mixedPtrActive := NewOperator("manual-merge", "test", source.GetID(), source.GetRegionEpoch(), OpMerge, 10, ptrActiveStep)
		mixedValPassive := NewOperator("manual-merge", "test", target.GetID(), target.GetRegionEpoch(), OpMerge, 10, valPassiveStep)
		mixedPtrActive.Sync(mixedValPassive)
		re.Equal(2, controller.AddWaitingOperator(mixedPtrActive, mixedValPassive))
		re.Same(mixedPtrActive, controller.GetOperator(source.GetID()))
		re.Same(mixedValPassive, controller.GetOperator(target.GetID()))
		re.Equal(STARTED, mixedPtrActive.Status())
		re.Equal(STARTED, mixedValPassive.Status())
		re.Equal(uint64(2), controller.OperatorCount(OpMerge))
		re.True(controller.RemoveOperator(mixedPtrActive))
		re.Equal(CANCELED, mixedValPassive.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))

		splitPtrActive := NewOperator("manual-merge", "test", source.GetID(), source.GetRegionEpoch(), OpMerge, 10,
			&MergeRegion{FromRegion: source.GetMeta(), ToRegion: target.GetMeta()})
		splitPtrPassive := NewOperator("manual-merge", "test", target.GetID(), target.GetRegionEpoch(), OpMerge, 10,
			&MergeRegion{FromRegion: source.GetMeta(), ToRegion: target.GetMeta(), IsPassive: true})
		splitPtrActive.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(target.GetID(), 10))
		splitPtrPassive.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(source.GetID(), 10))
		re.True(controller.AddOperator(splitPtrActive))
		re.True(controller.AddOperator(splitPtrPassive))
		re.True(splitPtrActive.isPairedMergeOperator(splitPtrPassive))
		re.True(controller.RemoveOperator(splitPtrPassive))
		re.Equal(CANCELED, splitPtrActive.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))

		oppPtrA := NewOperator("manual-merge", "test", source.GetID(), source.GetRegionEpoch(), OpMerge, 10,
			&MergeRegion{FromRegion: source.GetMeta(), ToRegion: target.GetMeta()})
		oppPtrB := NewOperator("manual-merge", "test", target.GetID(), target.GetRegionEpoch(), OpMerge, 10,
			&MergeRegion{FromRegion: target.GetMeta(), ToRegion: source.GetMeta()})
		oppPtrA.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(target.GetID(), 10))
		oppPtrB.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(source.GetID(), 10))
		re.Equal(0, controller.AddWaitingOperator(oppPtrA, oppPtrB))
		re.Equal(CANCELED, oppPtrA.Status())
		re.Equal(CANCELED, oppPtrB.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))

		var nilMergeStep *MergeRegion
		nilStepOp := &Operator{steps: []OpStep{nilMergeStep}}
		_, ok := nilStepOp.findMergeRegionStep()
		re.False(ok)
	})

	suite.Run("pairs MergeRegion steps wrapped in another OpStep", func() {
		wrappers := []struct {
			name string
			wrap func(MergeRegion) OpStep
		}{
			{"embedded value", func(mr MergeRegion) OpStep { return struct{ MergeRegion }{mr} }},
			{"embedded pointer", func(mr MergeRegion) OpStep { return struct{ *MergeRegion }{&mr} }},
			{"embedded interface", func(mr MergeRegion) OpStep { return struct{ OpStep }{mr} }},
		}
		newOp := func(region *core.RegionInfo, step OpStep) *Operator {
			return NewOperator("manual-merge", "test", region.GetID(), region.GetRegionEpoch(), OpMerge, 10, step)
		}
		setRelated := func(a, b *Operator) {
			a.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(b.RegionID(), 10))
			b.SetAdditionalInfo(string(RelatedMergeRegion), strconv.FormatUint(a.RegionID(), 10))
		}
		syncPair := func(a, b *Operator) { a.Sync(b) }
		addWaiting := func(c *Controller, a, b *Operator) bool { return c.AddWaitingOperator(a, b) == 2 }
		addBatch := func(c *Controller, a, b *Operator) bool { return c.AddOperator(a, b) }
		addSplit := func(c *Controller, a, b *Operator) bool { return c.AddOperator(a) && c.AddOperator(b) }

		for _, tc := range []struct {
			name string
			pair func(a, b *Operator)
			add  func(c *Controller, a, b *Operator) bool
		}{
			{"synced waiting", syncPair, addWaiting},
			{"synced batch", syncPair, addBatch},
			{"synced split", syncPair, addSplit},
			{"unsynced waiting", setRelated, addWaiting},
			{"unsynced batch", setRelated, addBatch},
			{"unsynced split", setRelated, addSplit},
		} {
			for _, w := range wrappers {
				for _, wrapPassive := range []bool{false, true} {
					for _, removePassive := range []bool{false, true} {
						suite.Run(fmt.Sprintf("%s/%s/wrap passive %v/remove passive %v", tc.name, w.name, wrapPassive, removePassive), func() {
							re := suite.Require()
							_, controller, source, target := newSetup()
							activeStep := MergeRegion{FromRegion: source.GetMeta(), ToRegion: target.GetMeta()}
							passiveStep := MergeRegion{FromRegion: source.GetMeta(), ToRegion: target.GetMeta(), IsPassive: true}
							active, passive := newOp(source, w.wrap(activeStep)), newOp(target, passiveStep)
							if wrapPassive {
								active, passive = newOp(source, activeStep), newOp(target, w.wrap(passiveStep))
							}
							tc.pair(active, passive)
							re.True(tc.add(controller, active, passive))
							re.Same(active, controller.GetOperator(source.GetID()))
							re.Same(passive, controller.GetOperator(target.GetID()))

							removed, partner := active, passive
							if removePassive {
								removed, partner = passive, active
							}
							re.True(controller.RemoveOperator(removed))
							re.Equal(CANCELED, partner.Status())
							re.Equal(uint64(0), controller.OperatorCount(OpMerge))
						})
					}
				}
			}
		}

		// A wrapped half does not bypass the check on the readable half.
		for _, w := range wrappers {
			suite.Run(w.name+"/rejects readable step with wrong regions", func() {
				re := suite.Require()
				cluster, controller, source, target := newSetup()
				extra := suite.newRegionInfo(303, "3c", "3d", 10, 10, []uint64{305, 1}, []uint64{306, 2})
				cluster.PutRegion(extra)
				activeStep := MergeRegion{FromRegion: source.GetMeta(), ToRegion: target.GetMeta()}
				passiveStep := MergeRegion{FromRegion: source.GetMeta(), ToRegion: target.GetMeta(), IsPassive: true}
				for _, steps := range [][2]OpStep{
					{MergeRegion{FromRegion: source.GetMeta(), ToRegion: extra.GetMeta()}, w.wrap(passiveStep)},
					{w.wrap(activeStep), MergeRegion{FromRegion: extra.GetMeta(), ToRegion: target.GetMeta(), IsPassive: true}},
					{MergeRegion{FromRegion: target.GetMeta(), ToRegion: source.GetMeta()}, w.wrap(passiveStep)},
				} {
					a, b := newOp(source, steps[0]), newOp(target, steps[1])
					setRelated(a, b)
					re.Equal(0, controller.AddWaitingOperator(a, b))
					re.Equal(CANCELED, a.Status())
					re.Equal(CANCELED, b.Status())

					a, b = newOp(source, steps[0]), newOp(target, steps[1])
					setRelated(a, b)
					re.True(addSplit(controller, a, b))
					re.False(a.isPairedMergeOperator(b))
					re.True(controller.RemoveOperator(a))
					re.Equal(STARTED, b.Status())
					re.True(controller.RemoveOperator(b))
				}
			})
		}
	})

	suite.Run("replacing partner after publishing second merge operator before start keeps counts balanced", func() {
		re := suite.Require()
		unexpectedFP := "github.com/tikv/pd/pkg/schedule/operator/unexpectedOperator"
		prevStatus, statusErr := failpoint.Status(unexpectedFP)
		re.NoError(failpoint.Enable(unexpectedFP, "return(true)"))
		defer func() {
			if statusErr != nil {
				re.NoError(failpoint.Disable(unexpectedFP))
			} else {
				re.NoError(failpoint.Enable(unexpectedFP, prevStatus))
			}
		}()

		cluster, controller, source, target := newSetup()
		mergeOps, err := CreateMergeRegionOperator("merge-region", cluster, source, target, OpMerge)
		re.NoError(err)
		opA, opB := mergeOps[0], mergeOps[1]
		replacement := NewOperator("admin-transfer", "test", source.GetID(), source.GetRegionEpoch(), OpAdmin, 10, TransferLeader{FromStore: 1, ToStore: 2})

		cancelBefore := promtestutil.ToFloat64(operatorCounter.WithLabelValues(opB.Desc(), "cancel"))
		unexpectedBefore := promtestutil.ToFloat64(operatorCounter.WithLabelValues(opB.Desc(), "unexpected"))

		var publishCount atomic.Int32
		var replaceOK bool
		publishFP := "github.com/tikv/pd/pkg/schedule/operator/afterPublishOperator"
		re.NoError(failpoint.EnableCall(publishFP, func() {
			if publishCount.Add(1) != 2 {
				return
			}
			re.Equal(CREATED, opB.Status())
			re.Same(opB, controller.GetOperator(target.GetID()))
			wg := new(sync.WaitGroup)
			wg.Go(func() {
				replaceOK = controller.AddOperator(replacement)
			})
			wg.Wait()
		}))
		defer func() {
			re.NoError(failpoint.Disable(publishFP))
		}()

		re.Equal(2, controller.AddWaitingOperator(mergeOps...))
		re.True(replaceOK)
		re.Same(replacement, controller.GetOperator(source.GetID()))
		re.Nil(controller.GetOperator(target.GetID()))
		re.Equal(STARTED, replacement.Status())
		re.Equal(REPLACED, opA.Status())
		re.Equal(CANCELED, opB.Status())
		reason, ok := opB.GetAdditionalInfo(cancelReason)
		re.True(ok)
		re.Equal(string(RelatedMergeRegion), reason)
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))
		re.Equal(uint64(1), controller.OperatorCount(OpAdmin))
		re.Equal(cancelBefore+1, promtestutil.ToFloat64(operatorCounter.WithLabelValues(opB.Desc(), "cancel")))
		re.Equal(unexpectedBefore, promtestutil.ToFloat64(operatorCounter.WithLabelValues(opB.Desc(), "unexpected")))
	})

	suite.Run("replacing created second merge operator directly after publish cancels and balances counts", func() {
		re := suite.Require()
		unexpectedFP := "github.com/tikv/pd/pkg/schedule/operator/unexpectedOperator"
		prevStatus, statusErr := failpoint.Status(unexpectedFP)
		re.NoError(failpoint.Enable(unexpectedFP, "return(true)"))
		defer func() {
			if statusErr != nil {
				re.NoError(failpoint.Disable(unexpectedFP))
			} else {
				re.NoError(failpoint.Enable(unexpectedFP, prevStatus))
			}
		}()

		cluster, controller, source, target := newSetup()
		mergeOps, err := CreateMergeRegionOperator("merge-region", cluster, source, target, OpMerge)
		re.NoError(err)
		opA, opB := mergeOps[0], mergeOps[1]
		replacement := NewOperator("admin-transfer", "test", target.GetID(), target.GetRegionEpoch(), OpAdmin, 10, TransferLeader{FromStore: 1, ToStore: 2})

		cancelBefore := promtestutil.ToFloat64(operatorCounter.WithLabelValues(opB.Desc(), "cancel"))
		unexpectedBefore := promtestutil.ToFloat64(operatorCounter.WithLabelValues(opB.Desc(), "unexpected"))

		var publishCount atomic.Int32
		var replaceOK bool
		publishFP := "github.com/tikv/pd/pkg/schedule/operator/afterPublishOperator"
		re.NoError(failpoint.EnableCall(publishFP, func() {
			if publishCount.Add(1) != 2 {
				return
			}
			re.Equal(CREATED, opB.Status())
			re.Same(opB, controller.GetOperator(target.GetID()))
			wg := new(sync.WaitGroup)
			wg.Go(func() {
				replaceOK = controller.AddOperator(replacement)
			})
			wg.Wait()
		}))
		defer func() {
			re.NoError(failpoint.Disable(publishFP))
		}()

		re.Equal(2, controller.AddWaitingOperator(mergeOps...))
		re.True(replaceOK)
		re.Nil(controller.GetOperator(source.GetID()))
		re.Same(replacement, controller.GetOperator(target.GetID()))
		re.Equal(STARTED, replacement.Status())
		re.Equal(CANCELED, opA.Status())
		re.Equal(CANCELED, opB.Status())
		re.Equal(uint64(0), controller.OperatorCount(OpMerge))
		re.Equal(uint64(1), controller.OperatorCount(OpAdmin))
		re.Equal(cancelBefore+2, promtestutil.ToFloat64(operatorCounter.WithLabelValues(opB.Desc(), "cancel")))
		re.Equal(unexpectedBefore, promtestutil.ToFloat64(operatorCounter.WithLabelValues(opB.Desc(), "unexpected")))
	})

	suite.Run("addOperatorInner still reports unexpected status when operator was pre-canceled", func() {
		re := suite.Require()
		unexpectedFP := "github.com/tikv/pd/pkg/schedule/operator/unexpectedOperator"
		prevStatus, statusErr := failpoint.Status(unexpectedFP)
		if statusErr == nil {
			re.NoError(failpoint.Disable(unexpectedFP))
			defer func() {
				re.NoError(failpoint.Enable(unexpectedFP, prevStatus))
			}()
		}

		_, controller, source, _ := newSetup()
		op := NewOperator("pre-canceled", "test", source.GetID(), source.GetRegionEpoch(), OpLeader, 10, TransferLeader{FromStore: 1, ToStore: 2})
		re.True(op.Cancel(AdminStop))

		unexpectedBefore := promtestutil.ToFloat64(operatorCounter.WithLabelValues(op.Desc(), "unexpected"))
		re.False(controller.addOperatorInner(op))
		re.Nil(controller.GetOperator(source.GetID()))
		re.Equal(uint64(0), controller.OperatorCount(OpLeader))
		re.NotNil(controller.records.Get(source.GetID()))
		re.Equal(unexpectedBefore+1, promtestutil.ToFloat64(operatorCounter.WithLabelValues(op.Desc(), "unexpected")))
	})
}
