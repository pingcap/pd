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
	"fmt"
	"strconv"
	"strings"
	"sync"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/pingcap/kvproto/pkg/keyspacepb"

	coreconstant "github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

// BoundaryWatcher maintains a scheduling boundary cache from committed keyspace metadata.
type BoundaryWatcher struct {
	done   <-chan struct{}
	cancel context.CancelFunc
	wg     sync.WaitGroup

	cache   *BoundaryCache
	watcher *etcdutil.LoopWatcher
}

// StartBoundaryWatcher starts watching keyspace metadata without waiting for
// the initial snapshot. Set retryInitialLoad when the caller can serve without it.
func StartBoundaryWatcher(
	ctx context.Context,
	etcdClient *clientv3.Client,
	name string,
	cache *BoundaryCache,
	addSuspectRange func(start, end []byte),
	retryInitialLoad bool,
) *BoundaryWatcher {
	ctx, cancel := context.WithCancel(ctx)
	rw := &BoundaryWatcher{done: ctx.Done(), cancel: cancel, cache: cache}
	prefix := keypath.KeyspaceMetaPrefix()
	var (
		staged   []*keyspacepb.KeyspaceMeta
		batchErr error
	)
	readEvent := func(kv *mvccpb.KeyValue, deleted bool) (*keyspacepb.KeyspaceMeta, error) {
		keyspaceID, err := extractKeyspaceIDFromMetaKey(string(kv.Key), prefix)
		if err != nil {
			return nil, err
		}
		// Out-of-range IDs cannot contribute a boundary. A PD creation
		// attempt can write one before rolling its metadata back.
		if keyspaceID > constant.MaxValidKeyspaceID {
			return nil, nil
		}
		if deleted {
			return &keyspacepb.KeyspaceMeta{
				Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: keyspaceID},
				State:    keyspacepb.KeyspaceState_TOMBSTONE,
			}, nil
		}
		meta, err := NewKeyspaceMeta(string(kv.Value))
		if err != nil {
			return nil, err
		}
		// Before the oneof migration, proto3 omitted a zero ID, including
		// for ordinary keyspaces in NextGen.
		if meta.GetKeyspace() == nil && keyspaceID == 0 && meta.GetName() != "" {
			meta.Keyspace = &keyspacepb.KeyspaceMeta_Id{Id: keyspaceID}
		}
		if _, hasID := meta.GetKeyspace().(*keyspacepb.KeyspaceMeta_Id); !hasID || meta.GetId() != keyspaceID {
			return nil, fmt.Errorf("keyspace ID in meta does not match path: meta ID %d, path ID %d", meta.GetId(), keyspaceID)
		}
		return meta, nil
	}
	stage := func(kv *mvccpb.KeyValue, deleted bool) error {
		meta, err := readEvent(kv, deleted)
		if err != nil {
			batchErr = err
			return err
		}
		if meta != nil {
			staged = append(staged, meta)
		}
		return nil
	}
	enqueueSuspectRanges := func(id uint32) {
		bound := MakeRegionBound(id)
		addSuspectRange(bound.RawLeftBound, bound.RawRightBound)
		addSuspectRange(bound.TxnLeftBound, bound.TxnRightBound)
	}
	preEventsFn := func([]*clientv3.Event) error {
		staged, batchErr = nil, nil
		return nil
	}
	postEventsFn := func([]*clientv3.Event) error {
		if batchErr != nil {
			cache.Invalidate()
			// Atomic load callbacks recover failed batches with the same
			// snapshot retry and backoff used for compaction.
			return batchErr
		}
		if len(staged) != 0 {
			for _, id := range cache.Apply(staged) {
				enqueueSuspectRanges(id)
			}
			staged = nil
		}
		return nil
	}
	rw.watcher = etcdutil.NewLoopWatcher(
		ctx, &rw.wg,
		etcdClient,
		name,
		prefix,
		preEventsFn,
		func(kv *mvccpb.KeyValue) error { return stage(kv, false) },
		func(kv *mvccpb.KeyValue) error { return stage(kv, true) },
		postEventsFn,
		true, /* withPrefix */
	)
	rw.watcher.SetSnapshotCallbacks(
		cache.Invalidate,
		func(complete bool) {
			if complete {
				cache.Replace(staged)
				for _, meta := range staged {
					enqueueSuspectRanges(meta.GetId())
				}
			}
			staged = nil
		},
	)
	if retryInitialLoad {
		rw.watcher.SetRetryInitialLoad()
	}
	rw.watcher.StartWatchLoop()
	return rw
}

func extractKeyspaceIDFromMetaKey(key, prefix string) (uint32, error) {
	idStr := strings.TrimPrefix(key, prefix)
	id, err := strconv.ParseUint(idStr, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("parse keyspace id from key %q: %w", key, err)
	}
	return uint32(id), nil
}

// WaitLoad waits for the initial snapshot.
func (rw *BoundaryWatcher) WaitLoad() error {
	return rw.watcher.WaitLoad()
}

// Lookup returns boundaries from the current snapshot while the watcher is active.
func (rw *BoundaryWatcher) Lookup(raw, txn *IDRange, limit int, keyType coreconstant.KeyType) (rawIDs, txnIDs []uint32, ready bool) {
	select {
	case <-rw.done:
		return nil, nil, false
	default:
		return rw.cache.Lookup(raw, txn, limit, keyType)
	}
}

// Close closes the watcher.
func (rw *BoundaryWatcher) Close() {
	rw.cancel()
	rw.wg.Wait()
}
