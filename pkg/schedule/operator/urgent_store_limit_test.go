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

package operator

import (
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/hbstream"
)

func TestUrgentOvercommitReleasesAnotherOperatorBudget(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	cluster := core.NewBasicCluster()
	for _, id := range []uint64{1, 2} {
		cluster.PutStore(core.NewStoreInfo(
			&metapb.Store{Id: id},
			core.SetStoreLimit(storelimit.NewSlidingWindows()),
		))
	}
	streams := hbstream.NewTestHeartbeatStreams(ctx, cluster, false)
	defer streams.Close()
	controller := NewController(ctx, cluster, mockconfig.NewTestOptions(), streams)

	for _, id := range []uint64{1, 2, 3, 4, 5, 6} {
		peer := &metapb.Peer{Id: id, StoreId: 1}
		cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
			Id:          id,
			RegionEpoch: &metapb.RegionEpoch{},
			Peers:       []*metapb.Peer{peer},
			StartKey:    []byte(strconv.FormatUint(id, 10)),
			EndKey:      []byte(strconv.FormatUint(id, 10) + "-end"),
		}, peer, core.SetApproximateSize(100)))
	}

	newOp := func(id uint64, level constant.PriorityLevel) *Operator {
		kind := OpReplica
		if level == constant.Urgent {
			kind = OpAdmin
		}
		op := NewTestOperator(id, &metapb.RegionEpoch{}, kind,
			AddLearner{ToStore: 2, PeerID: id + 10, SendStore: 1})
		op.SetPriorityLevel(level)
		return op
	}

	var urgent []*Operator
	for i, level := range []constant.PriorityLevel{
		constant.Low, constant.Medium, constant.High,
		constant.Urgent, constant.Urgent,
	} {
		op := newOp(uint64(i+1), level)
		re.Truef(controller.AddOperator(op), "could not start operator %d", i+1)
		if level == constant.Urgent {
			urgent = append(urgent, op)
		}
	}

	limiter := cluster.GetStore(1).GetStoreLimit().(*storelimit.SlidingWindows)
	re.Equal([]int64{100, 100, 100, 100}, limiter.GetUsed())
	re.True(controller.ExceedStoreLimit(newOp(6, constant.High)))

	for _, op := range slices.Backward(urgent) {
		re.True(controller.RemoveOperator(op))
	}
	// The urgent operator whose Take failed must not refund another window.
	// The urgent operator whose Take succeeded refunds the highest window only.
	re.Equal([]int64{100, 100, 100, 0}, limiter.GetUsed())
	re.True(controller.ExceedStoreLimit(newOp(6, constant.High)))
	re.False(controller.AddOperator(newOp(6, constant.High)))
}

func TestAckRefundsAChargeOnce(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	cluster := core.NewBasicCluster()
	for _, id := range []uint64{1, 2} {
		cluster.PutStore(core.NewStoreInfo(
			&metapb.Store{Id: id},
			core.SetStoreLimit(storelimit.NewSlidingWindows()),
		))
	}
	streams := hbstream.NewTestHeartbeatStreams(ctx, cluster, false)
	defer streams.Close()
	controller := NewController(ctx, cluster, mockconfig.NewTestOptions(), streams)

	putRegion := func(id uint64) {
		peer := &metapb.Peer{Id: id, StoreId: 1}
		cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
			Id:          id,
			RegionEpoch: &metapb.RegionEpoch{},
			Peers:       []*metapb.Peer{peer},
			StartKey:    []byte(strconv.FormatUint(id, 10)),
			EndKey:      []byte(strconv.FormatUint(id, 10) + "-end"),
		}, peer, core.SetApproximateSize(100)))
	}
	newOp := func(id uint64, level constant.PriorityLevel) *Operator {
		op := NewTestOperator(id, &metapb.RegionEpoch{}, OpReplica,
			AddLearner{ToStore: 2, PeerID: id + 10, SendStore: 1})
		op.SetPriorityLevel(level)
		return op
	}
	putRegion(1)
	putRegion(2)
	holder := newOp(1, constant.Low)
	subject := newOp(2, constant.Medium)
	re.True(controller.AddOperator(holder))
	re.True(controller.AddOperator(subject))

	limiter := cluster.GetStore(1).GetStoreLimit().(*storelimit.SlidingWindows)
	re.Equal([]int64{100, 100, 0, 0}, limiter.GetUsed())
	controller.ack(subject)
	controller.ack(subject)
	// The second refund must leave the other operator's window in place.
	re.Equal([]int64{100, 0, 0, 0}, limiter.GetUsed())
}

// gateLimit blocks one Take so a test can remove the operator while admission
// is inside that Take.
type gateLimit struct {
	*storelimit.SlidingWindows
	block   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (g *gateLimit) Take(count int64, typ storelimit.Type, level constant.PriorityLevel) bool {
	if g.block.CompareAndSwap(true, false) {
		close(g.entered)
		<-g.release
	}
	return g.SlidingWindows.Take(count, typ, level)
}

func TestRemovalDuringTakeRefundsOnce(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	gate := &gateLimit{
		SlidingWindows: storelimit.NewSlidingWindows(),
		entered:        make(chan struct{}),
		release:        make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(gate.release) }) }
	defer release()

	cluster := core.NewBasicCluster()
	cluster.PutStore(core.NewStoreInfo(
		&metapb.Store{Id: 1},
		core.SetStoreLimit(gate),
	))
	cluster.PutStore(core.NewStoreInfo(
		&metapb.Store{Id: 2},
		core.SetStoreLimit(storelimit.NewSlidingWindows()),
	))
	streams := hbstream.NewTestHeartbeatStreams(ctx, cluster, false)
	defer streams.Close()
	controller := NewController(ctx, cluster, mockconfig.NewTestOptions(), streams)

	putRegion := func(id uint64) {
		peer := &metapb.Peer{Id: id, StoreId: 1}
		cluster.PutRegion(core.NewRegionInfo(&metapb.Region{
			Id:          id,
			RegionEpoch: &metapb.RegionEpoch{},
			Peers:       []*metapb.Peer{peer},
			StartKey:    []byte(strconv.FormatUint(id, 10)),
			EndKey:      []byte(strconv.FormatUint(id, 10) + "-end"),
		}, peer, core.SetApproximateSize(100)))
	}
	putRegion(1)
	putRegion(2)

	newOp := func(id uint64, level constant.PriorityLevel) *Operator {
		kind := OpReplica
		if level == constant.Urgent {
			kind = OpAdmin
		}
		op := NewTestOperator(id, &metapb.RegionEpoch{}, kind,
			AddLearner{ToStore: 2, PeerID: id + 10, SendStore: 1})
		op.SetPriorityLevel(level)
		return op
	}

	holder := newOp(1, constant.Low)
	re.True(controller.AddOperator(holder))
	re.Equal([]int64{100, 0, 0, 0}, gate.GetUsed())

	racer := newOp(2, constant.Urgent)
	gate.block.Store(true)
	added := make(chan bool, 1)
	go func() { added <- controller.AddOperator(racer) }()
	select {
	case <-gate.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("store-limit Take did not start")
	}

	removed := make(chan bool, 1)
	go func() { removed <- controller.RemoveOperator(racer) }()
	re.Eventually(func() bool {
		return controller.GetOperator(racer.RegionID()) == nil
	}, 2*time.Second, 10*time.Millisecond)
	release()

	re.True(<-added)
	re.True(<-removed)
	// One refund restores the window the racer took. A missed refund leaves
	// 100 in the next window. A second refund also clears the holder.
	re.Equal([]int64{100, 0, 0, 0}, gate.GetUsed())
	re.Equal(holder, controller.GetOperator(holder.RegionID()))
}
