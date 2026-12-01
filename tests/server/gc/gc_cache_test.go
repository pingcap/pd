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

package gc

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestGetGCStateCacheAfterLeaderTransfer(t *testing.T) {
	re := require.New(t)
	cluster := newWatchGCStatesCluster(t, 2, true)
	oldLeader := cluster.GetLeaderServer()
	oldClient := newWatchGCStatesClient(t, oldLeader.GetAddr())
	header := testutil.NewRequestHeader(oldLeader.GetClusterID())
	scope := makeKeyspaceScope(constant.NullKeyspaceID)
	advanceWatchGCStatesTxnSafePoint(t, oldClient, header, constant.NullKeyspaceID, 100)

	// A fresh cluster has no migration cutoff, so a write admitted by the old
	// leader can commit after leadership transfers.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	write := enableBlockingFailpoint(re, "github.com/tikv/pd/pkg/gc/txnSafePointKeyspaceLoaded")
	defer write.releaseAndDisable(re)
	var advanced *pdpb.AdvanceTxnSafePointResponse
	written := make(chan error, 1)
	go func() {
		var err error
		advanced, err = oldClient.AdvanceTxnSafePoint(ctx, &pdpb.AdvanceTxnSafePointRequest{
			Header: header, KeyspaceScope: scope, Target: 200,
		})
		written <- err
	}()
	write.wait(re, "in-flight advancement on old leader")
	re.NoError(oldLeader.ResignLeaderWithRetry())
	newLeader := cluster.WaitLeaderChange(oldLeader.GetConfig().Name)
	re.NotEmpty(newLeader)
	newClient := newWatchGCStatesClient(t, cluster.GetServer(newLeader).GetAddr())

	type result struct {
		resp *pdpb.GetGCStateResponse
		err  error
	}
	read := func(includeGlobal bool) result {
		resp, err := newClient.GetGCState(ctx, &pdpb.GetGCStateRequest{
			Header: header, KeyspaceScope: scope, ExcludeGcBarriers: true, IncludeGlobalGcBarriers: includeGlobal,
		})
		return result{resp: resp, err: err}
	}
	check := func(want uint64, got result) {
		t.Helper()
		re.NoError(got.err)
		re.Nil(got.resp.GetHeader().GetError())
		re.Equal(want, got.resp.GetGcState().GetTxnSafePoint())
	}
	check(100, read(false)) // Warm the new leader's cache.

	// Hold just the first combined read between taking its snapshot and publishing it.
	const hook = "github.com/tikv/pd/pkg/gc/getGCStateWithGlobalGCBarriersAfterRead"
	var first atomic.Bool
	snapshotRead, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	re.NoError(failpoint.EnableCall(hook, func() {
		if first.CompareAndSwap(false, true) {
			close(snapshotRead)
			<-release
		}
	}))
	defer func() { re.NoError(failpoint.Disable(hook)) }()
	defer unblock()
	delayed := make(chan result, 1)
	go func() { delayed <- read(true) }()
	select {
	case <-snapshotRead:
	case <-time.After(5 * time.Second):
		t.Fatal("combined read did not reach cache publication")
	}

	write.releaseAndDisable(re)
	re.NoError(<-written)
	re.Nil(advanced.GetHeader().GetError())
	re.Equal(uint64(200), advanced.GetNewTxnSafePoint())
	check(200, read(true))
	check(200, read(false)) // The fresh snapshot must refresh the warm cache.
	unblock()
	check(100, <-delayed)
	check(200, read(false)) // Publishing the older snapshot must preserve the newer entry.
}
