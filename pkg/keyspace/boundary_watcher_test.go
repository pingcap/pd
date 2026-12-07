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

package keyspace

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/pingcap/kvproto/pkg/keyspacepb"

	coreconstant "github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestBoundaryWatcherIgnoresNoncanonicalMetaKeys(t *testing.T) {
	re := require.New(t)
	_, client, cleanup := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer cleanup()

	const id uint32 = 7
	alias := keypath.KeyspaceMetaPrefix() + "7"
	invalidPath := keypath.KeyspaceMetaPrefix() + "invalid-id"
	putTxnMeta := func(id uint32) clientv3.Op {
		t.Helper()
		meta := &keyspacepb.KeyspaceMeta{
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id},
			Config:   map[string]string{RegionBoundType: "txn"},
		}
		value, err := meta.Marshal()
		re.NoError(err)
		return clientv3.OpPut(keypath.KeyspaceMetaPath(id), string(value))
	}
	_, err := client.Txn(t.Context()).Then(putTxnMeta(id), clientv3.OpPut(alias, "\xff"), clientv3.OpPut(invalidPath, "\xff")).Commit()
	re.NoError(err)

	watcher := StartBoundaryWatcher(t.Context(), client, "test-boundary-watcher", &BoundaryCache{}, func(_, _ []byte) {}, false)
	defer watcher.Close()
	re.NoError(watcher.WaitLoad())

	idRange := &IDRange{Start: id, End: id}
	checkCanonical := func(phase string) {
		t.Helper()
		rawIDs, txnIDs, ready := watcher.Lookup(idRange, idRange, 1, coreconstant.Txn, true)
		assert.True(t, ready, phase)
		assert.Empty(t, rawIDs, phase)
		assert.Equal(t, []uint32{id}, txnIDs, phase)
	}
	checkCanonical("initial snapshot")

	checkWatch := func(op clientv3.Op, markerID uint32, phase string) {
		t.Helper()
		// The marker becomes visible only after the watcher applies the batch.
		_, err := client.Txn(t.Context()).Then(op, putTxnMeta(markerID)).Commit()
		re.NoError(err)
		markerRange := &IDRange{Start: markerID, End: markerID}
		testutil.Eventually(re, func() bool {
			_, txnIDs, ready := watcher.Lookup(nil, markerRange, 1, coreconstant.Txn, false)
			return ready && len(txnIDs) == 1
		})
		checkCanonical(phase)
	}
	checkWatch(clientv3.OpPut(alias, "\xfe"), id+1, "alias PUT")
	checkWatch(clientv3.OpDelete(alias), id+2, "alias DELETE")
	checkWatch(clientv3.OpPut(invalidPath, "\xfe"), id+3, "unparseable path PUT")
	checkWatch(clientv3.OpDelete(invalidPath), id+4, "unparseable path DELETE")
}

func TestCanceledBoundaryWatcherStopsSnapshotEnqueue(t *testing.T) {
	_, client, cleanup := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer cleanup()
	for _, id := range []uint32{1, 2} {
		meta := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id}}
		value, err := meta.Marshal()
		require.NoError(t, err)
		_, err = client.Put(t.Context(), keypath.KeyspaceMetaPath(id), string(value))
		require.NoError(t, err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var starts [][]byte
	watcher := StartBoundaryWatcher(ctx, client, "test-boundary-watcher", &BoundaryCache{}, func(start, _ []byte) {
		starts = append(starts, start)
		cancel()
	}, true /* retryInitialLoad */)
	defer watcher.Close()
	require.ErrorIs(t, watcher.WaitLoad(), context.Canceled)

	bounds := MakeRegionBound(1)
	require.Equal(t, [][]byte{bounds.RawLeftBound, bounds.TxnLeftBound}, starts)
}

func TestBoundaryCacheReplaceCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	cache := &BoundaryCache{}
	records := []boundaryRecord{{id: 1, mode: txnRegionBound}}
	assert.False(t, cache.replace(ctx, records))

	_, _, ready := cache.Lookup(nil, nil, 1, coreconstant.Txn, false)
	assert.False(t, ready)
}
