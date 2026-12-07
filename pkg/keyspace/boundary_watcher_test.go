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

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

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
