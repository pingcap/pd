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
	"context"
	"strconv"
	"testing"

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
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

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

	for i := len(urgent) - 1; i >= 0; i-- {
		re.True(controller.RemoveOperator(urgent[i]))
	}
	// The urgent operator whose Take failed must not refund another window.
	// The urgent operator whose Take succeeded refunds the highest window only.
	re.Equal([]int64{100, 100, 100, 0}, limiter.GetUsed())
	re.True(controller.ExceedStoreLimit(newOp(6, constant.High)))
	re.False(controller.AddOperator(newOp(6, constant.High)))
}
