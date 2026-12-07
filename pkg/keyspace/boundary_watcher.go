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
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/log"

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
	var staged []boundaryRecord
	stage := func(kv *mvccpb.KeyValue, deleted bool) {
		key := string(kv.Key)
		id, err := strconv.ParseUint(strings.TrimPrefix(key, prefix), 10, 32)
		if err != nil {
			log.Warn("ignoring noncanonical keyspace metadata key",
				zap.String("watcher", name), zap.String("etcd-key", key), zap.Error(err))
			return
		}
		keyspaceID := uint32(id)
		// Out-of-range IDs cannot contribute a boundary. A PD creation
		// attempt can write one before rolling its metadata back.
		if keyspaceID > constant.MaxValidKeyspaceID {
			return
		}
		if key != keypath.KeyspaceMetaPath(keyspaceID) {
			log.Warn("ignoring noncanonical keyspace metadata key",
				zap.String("watcher", name), zap.Uint32("keyspace-id", keyspaceID), zap.String("etcd-key", key))
			return
		}
		if deleted {
			staged = append(staged, boundaryRecord{id: keyspaceID, deleted: true})
			return
		}
		meta, err := NewKeyspaceMeta(string(kv.Value))
		if err == nil {
			// Before the oneof migration, proto3 omitted a zero ID, including
			// for ordinary keyspaces in NextGen.
			if meta.GetKeyspace() == nil && keyspaceID == 0 && meta.GetName() != "" {
				meta.Keyspace = &keyspacepb.KeyspaceMeta_Id{Id: keyspaceID}
			}
			if _, hasID := meta.GetKeyspace().(*keyspacepb.KeyspaceMeta_Id); hasID && meta.GetId() == keyspaceID {
				staged = append(staged, boundaryRecordFromMeta(meta))
				return
			}
			err = fmt.Errorf("keyspace ID in meta does not match path: meta ID %d, path ID %d", meta.GetId(), keyspaceID)
		}
		log.Warn("unreadable keyspace metadata, treating its boundary as unknown",
			zap.String("watcher", name), zap.Uint32("keyspace-id", keyspaceID),
			zap.ByteString("etcd-key", kv.Key), zap.Error(err))
		staged = append(staged, boundaryRecord{id: keyspaceID, mode: unknownRegionBound})
	}
	enqueueSuspectRanges := func(id uint32) {
		bound := MakeRegionBound(id)
		addSuspectRange(bound.RawLeftBound, bound.RawRightBound)
		addSuspectRange(bound.TxnLeftBound, bound.TxnRightBound)
	}
	preEventsFn := func(events []*clientv3.Event) error {
		staged = nil
		failpoint.Inject("failBoundarySnapshotLoad", func() {
			if len(events) == 0 {
				failpoint.Return(errors.New("injected boundary snapshot load failure"))
			}
		})
		return nil
	}
	postEventsFn := func(events []*clientv3.Event) error {
		failpoint.Inject("failBoundarySnapshotLoad", func() {
			// A live event triggers a reload when testing an unavailable snapshot.
			if len(events) != 0 {
				cache.invalidate()
				failpoint.Return(errors.New("injected boundary watch batch failure"))
			}
		})
		if len(staged) != 0 {
			for _, id := range cache.apply(staged) {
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
		func(kv *mvccpb.KeyValue) error {
			stage(kv, false)
			return nil
		},
		func(kv *mvccpb.KeyValue) error {
			stage(kv, true)
			return nil
		},
		postEventsFn,
		true, /* withPrefix */
	)
	rw.watcher.SetSnapshotCallbacks(
		cache.invalidate,
		func(complete bool) {
			records := staged
			staged = nil
			if !complete || !cache.replace(ctx, records) {
				return
			}
			for _, record := range records {
				if ctx.Err() != nil {
					return
				}
				if !record.deleted && record.mode != unknownRegionBound {
					enqueueSuspectRanges(record.id)
				}
			}
		},
	)
	if retryInitialLoad {
		rw.watcher.SetRetryInitialLoad()
	}
	rw.watcher.StartWatchLoop()
	return rw
}

// WaitLoad waits for the initial snapshot.
func (rw *BoundaryWatcher) WaitLoad() error {
	return rw.watcher.WaitLoad()
}

// Lookup returns boundaries from the current snapshot while the watcher is active.
func (rw *BoundaryWatcher) Lookup(raw, txn *IDRange, limit int, keyType coreconstant.KeyType, includeUnknown bool) (rawIDs, txnIDs []uint32, ready bool) {
	select {
	case <-rw.done:
		return nil, nil, false
	default:
		return rw.cache.Lookup(raw, txn, limit, keyType, includeUnknown)
	}
}

// Close closes the watcher.
func (rw *BoundaryWatcher) Close() {
	rw.cancel()
	rw.wg.Wait()
}
