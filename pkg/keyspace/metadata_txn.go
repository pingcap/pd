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

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/keypath"
)

// The transaction cancellation marker.
const keyspaceMetadataTxnComparisons = 1

type boundaryChange struct {
	id       uint32
	mode     regionBoundType
	compared int64
	affects  bool
	deleted  bool
}

type keyspaceMetadataTxn struct {
	kv.Txn
	tracked bool
	changes []boundaryChange
}

// LoadWithRevision forwards the optional versioned read to the underlying transaction.
func (txn *keyspaceMetadataTxn) LoadWithRevision(key string) (string, int64, error) {
	return kv.LoadWithRevision(txn.Txn, key)
}

// Prefetch forwards batched point reads to the underlying transaction.
func (txn *keyspaceMetadataTxn) Prefetch(keys []string) error {
	return kv.Prefetch(txn.Txn, keys)
}

func (txn *keyspaceMetadataTxn) load(store endpoint.KeyspaceStorage, id uint32) (*keyspacepb.KeyspaceMeta, int64, error) {
	if !txn.tracked {
		meta, err := store.LoadKeyspaceMeta(txn, id)
		return meta, 0, err
	}
	value, revision, err := txn.LoadWithRevision(keypath.KeyspaceMetaPath(id))
	if err != nil || (value == "" && revision == 0) {
		return nil, revision, err
	}
	// The staged write and its proof must refer to the same key. This also
	// recognizes older records in which proto3 omitted a zero ID.
	meta, err := DecodeBoundaryMeta(value, id)
	return meta, revision, err
}

func (txn *keyspaceMetadataTxn) save(store endpoint.KeyspaceStorage, meta *keyspacepb.KeyspaceMeta, compared int64, before regionBoundType) error {
	if err := store.SaveKeyspaceMeta(txn, meta); err != nil {
		return err
	}
	after := boundaryMode(meta)
	txn.stage(boundaryChange{id: meta.GetId(), mode: after, compared: compared, affects: before != after})
	return nil
}

func (txn *keyspaceMetadataTxn) stageDelete(id uint32, compared int64, before regionBoundType) {
	txn.stage(boundaryChange{id: id, mode: noRegionBound, compared: compared, affects: before != noRegionBound, deleted: true})
}

func (txn *keyspaceMetadataTxn) stage(change boundaryChange) {
	if txn.tracked && change.id <= constant.MaxValidKeyspaceID {
		txn.changes = append(txn.changes, change)
	}
}

func (manager *Manager) runKeyspaceMetadataTxn(
	ctx context.Context,
	term *BoundaryCacheTerm,
	run func(*keyspaceMetadataTxn) error,
	conditions ...clientv3.Cmp,
) error {
	_, err := manager.commitKeyspaceMetadataTxn(ctx, term, run, conditions...)
	return err
}

func (manager *Manager) commitKeyspaceMetadataTxn(
	ctx context.Context,
	term *BoundaryCacheTerm,
	run func(*keyspaceMetadataTxn) error,
	conditions ...clientv3.Cmp,
) (kv.TxnCommit, error) {
	if manager.boundaryMember == nil && term == nil {
		return kv.TxnCommit{}, manager.store.RunInTxn(ctx, func(txn kv.Txn) error { return run(&keyspaceMetadataTxn{Txn: txn}) })
	}
	if term != nil && (term.owner != manager || !term.valid()) {
		term = nil
	}
	runner, ok := manager.store.(kv.RevisionTxnRunner)
	if !ok {
		return kv.TxnCommit{}, errors.New("keyspace storage does not report commit revisions")
	}
	var token uint64
	if term != nil {
		token = term.sequence.Add(1)
		cancelCmp := clientv3.Compare(clientv3.CreateRevision(term.cancelKey(token)), "=", 0)
		conditions = append([]clientv3.Cmp{cancelCmp}, conditions...)
	}
	var changes []boundaryChange
	commit, err := runner.RunInTxnWithConditionsAndRevision(ctx, conditions, func(txn kv.Txn) error {
		staged := &keyspaceMetadataTxn{Txn: txn, tracked: true}
		if err := run(staged); err != nil {
			return err
		}
		// Retirement stops publication, even if a staged write goes on to
		// commit. Some callbacks have already committed a TSO membership move.
		if term != nil && term.register(staged.changes) {
			changes = staged.changes
		}
		return nil
	})
	failpoint.InjectCall("afterKeyspaceMetadataCommit", changes, commit)
	if len(changes) > 0 {
		term.finish(token, changes, commit)
	}
	return commit, err
}

func (t *BoundaryCacheTerm) register(changes []boundaryChange) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.valid() {
		return false
	}
	for _, change := range changes {
		if change.affects {
			t.pending[change.id]++
			t.unsettled.ReplaceOrInsert(change.id)
		}
	}
	return true
}

func (t *BoundaryCacheTerm) finish(token uint64, changes []boundaryChange, commit kv.TxnCommit) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.valid() {
		return
	}
	for _, change := range changes {
		id := change.id
		written := commit.Revision > 0
		if written && change.deleted {
			_, written = commit.DeletedKeys[keypath.KeyspaceMetaPath(id)]
		}
		if written {
			t.applyIfNewerLocked(boundaryRecord{id: id, mode: change.mode, revision: commit.Revision})
			t.clearSupersededLocked(id)
		}
		if !change.affects {
			continue
		}
		if commit.MayHaveCommitted && (change.compared == 0 || t.revisions[id] <= change.compared) {
			tokens := t.unknown[id]
			if tokens == nil {
				tokens = make(map[uint64]int64)
				t.unknown[id] = tokens
				t.unqueued.ReplaceOrInsert(id)
			}
			tokens[token] = change.compared
		}
		t.pending[id]--
		if t.pending[id] == 0 {
			delete(t.pending, id)
		}
		t.pruneUnsettledLocked(id)
	}
}
