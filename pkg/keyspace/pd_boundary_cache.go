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
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/btree"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"

	coreconstant "github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

const (
	boundaryPageSize        = 256
	boundaryPageBackoff     = time.Second
	boundaryRefreshPerTurn  = 4
	boundaryRefreshBackoff  = time.Second
	boundaryRefreshTxnLimit = etcdutil.MaxEtcdTxnOps
)

type boundaryLoadState int

const (
	boundaryIdle boundaryLoadState = iota
	boundaryLoading
	boundaryReady
	boundaryClosed
)

// BoundaryCacheTerm owns the boundary index and write tracking for one PD leader lease.
type BoundaryCacheTerm struct {
	leadership election.LeadershipTerm
	lease      *election.Lease
	owner      *Manager
	ctx        context.Context
	cancel     context.CancelFunc
	wake       chan struct{}
	done       chan struct{}
	start      sync.Once
	sequence   atomic.Uint64

	mu           syncutil.RWMutex
	state        boundaryLoadState
	coveredUntil string
	pageRetryAt  time.Time
	index        boundaryIndex
	revisions    map[uint32]int64
	labeler      *labeler.RegionLabeler

	// unsettled indexes in-flight writes, ambiguous writes, and unreadable
	// records. unqueued indexes the IDs that need a refresh and are not queued.
	pending    map[uint32]int
	unsettled  *btree.BTreeG[uint32]
	unknown    map[uint32]map[uint64]int64 // ID -> transaction sequence -> compared revision
	unreadable map[uint32]int64            // ID -> unreadable record's mod revision
	unqueued   *btree.BTreeG[uint32]
	refreshes  *btree.BTreeG[*boundaryRefresh]
	queued     map[uint32]*boundaryRefresh
}

type boundaryRefresh struct {
	id uint32
	at time.Time
}

type boundaryRecord struct {
	id         uint32
	mode       regionBoundType
	revision   int64
	unreadable bool
}

// BeginBoundaryCacheTerm ensures the campaign has a cache and starts its idle worker.
func (manager *Manager) BeginBoundaryCacheTerm(ctx context.Context) (*BoundaryCacheTerm, error) {
	member := manager.boundaryMember
	if member == nil {
		return nil, errs.ErrNotLeader
	}
	term, err := manager.installBoundaryCacheTerm(ctx, member.GetLeadership().GetLease())
	if err != nil {
		return nil, err
	}
	term.start.Do(func() { go term.run() })
	return term, nil
}

func (manager *Manager) installBoundaryCacheTerm(ctx context.Context, lease *election.Lease) (*BoundaryCacheTerm, error) {
	manager.boundaryTermMu.Lock()
	defer manager.boundaryTermMu.Unlock()

	member := manager.boundaryMember
	if term := manager.boundaryTerm.Load(); term != nil {
		if term.lease == lease && term.valid() {
			return term, nil
		}
		return nil, errs.ErrNotLeader
	}
	leadership, ok := member.GetLeadership().CaptureTerm()
	if !ok || !member.IsLeaseValid(lease) || leadership.LeaseID() != lease.GetID() {
		return nil, errs.ErrNotLeader
	}
	// Close withdraws the index before Resign revokes the lease. Bootstrap
	// must not recreate that index or reuse the lease's transaction tokens.
	if manager.lastBoundaryLease == leadership.LeaseID() {
		return nil, errs.ErrNotLeader
	}
	ctx, cancel := context.WithCancel(ctx)
	term := &BoundaryCacheTerm{
		leadership: leadership, lease: lease, owner: manager, ctx: ctx, cancel: cancel,
		wake: make(chan struct{}, 1), done: make(chan struct{}),
		coveredUntil: keypath.KeyspaceMetaPrefix(),
		index:        boundaryIndex{byID: make(map[uint32]regionBoundType)},
		revisions:    make(map[uint32]int64),
		pending:      make(map[uint32]int),
		unsettled:    btree.NewOrderedG[uint32](2),
		unknown:      make(map[uint32]map[uint64]int64),
		unreadable:   make(map[uint32]int64),
		unqueued:     btree.NewOrderedG[uint32](2),
		refreshes: btree.NewG(2, func(a, b *boundaryRefresh) bool {
			if a.at.Equal(b.at) {
				return a.id < b.id
			}
			return a.at.Before(b.at)
		}),
		queued: make(map[uint32]*boundaryRefresh),
	}
	if !manager.boundaryTerm.CompareAndSwap(nil, term) {
		cancel()
		return nil, errs.ErrNotLeader
	}
	manager.lastBoundaryLease = leadership.LeaseID()
	if !member.SetLeadershipCleanup(lease, term.Close) {
		term.Close()
		return nil, errs.ErrNotLeader
	}
	return term, nil
}

// Close withdraws the cache immediately and cancels its worker.
func (t *BoundaryCacheTerm) Close() {
	t.mu.Lock()
	t.state = boundaryClosed
	t.owner.boundaryTerm.CompareAndSwap(t, nil)
	t.coveredUntil = ""
	t.index, t.revisions, t.labeler = boundaryIndex{}, nil, nil
	t.pending, t.unsettled = nil, nil
	t.unknown, t.unreadable, t.unqueued = nil, nil, nil
	t.refreshes, t.queued = nil, nil
	t.mu.Unlock()
	t.cancel()
}

// Wait waits for the withdrawn term's worker to stop.
func (t *BoundaryCacheTerm) Wait() {
	<-t.done
}

// BindBoundaryLabeler installs the region labeler constructed for lease.
func (manager *Manager) BindBoundaryLabeler(lease *election.Lease, rules *labeler.RegionLabeler) error {
	// An already committed cluster bootstrap can start the cluster before the
	// campaign reaches BeginBoundaryCacheTerm. It can publish writes to this
	// term, but only the campaign starts its idle worker.
	term, err := manager.installBoundaryCacheTerm(manager.ctx, lease)
	if err != nil {
		return err
	}
	term.mu.Lock()
	defer term.mu.Unlock()
	if !term.valid() {
		return errs.ErrNotLeader
	}
	term.labeler = rules
	return nil
}

// CaptureBoundaryCacheTerm returns the active cache for operations that require a leader.
func (manager *Manager) CaptureBoundaryCacheTerm() (*BoundaryCacheTerm, error) {
	if manager.boundaryMember == nil {
		return nil, nil
	}
	if term := manager.boundaryTerm.Load(); term != nil && term.valid() {
		return term, nil
	}
	return nil, errs.ErrNotLeader
}

func (t *BoundaryCacheTerm) valid() bool {
	return t.owner.boundaryTerm.Load() == t && t.ctx.Err() == nil && t.owner.boundaryMember.IsLeaseValid(t.lease)
}

func (t *BoundaryCacheTerm) covered(r *IDRange) bool {
	return r == nil || r.Start > r.End || t.state == boundaryReady || keypath.KeyspaceMetaPath(r.End) < t.coveredUntil
}

func idsInBoundaryRange(tree *btree.BTreeG[uint32], r *IDRange, limit int, fn func(uint32)) bool {
	found := false
	if r != nil {
		tree.AscendGreaterOrEqual(r.Start, func(id uint32) bool {
			if id > r.End {
				return false
			}
			found = true
			fn(id)
			limit--
			return limit > 0
		})
	}
	return found
}

// LookupBoundaryIDs queries cached metadata and signals the term worker when necessary.
func (manager *Manager) LookupBoundaryIDs(raw, txn *IDRange, limit int, keyType coreconstant.KeyType) (rawIDs, txnIDs []uint32, ready bool) {
	term := manager.boundaryTerm.Load()
	if term == nil || !manager.boundaryMember.IsServing() {
		return nil, nil, false
	}
	term.mu.RLock()
	if !term.valid() {
		term.mu.RUnlock()
		return nil, nil, false
	}
	covered := term.covered(raw) && term.covered(txn)
	if covered && !idsInBoundaryRange(term.unsettled, raw, 1, func(uint32) {}) &&
		!idsInBoundaryRange(term.unsettled, txn, 1, func(uint32) {}) {
		fallback := keyTypeToRegionBoundType(keyType)
		rawIDs = term.index.lookup(raw, limit, rawRegionBound, fallback)
		txnIDs = term.index.lookup(txn, limit, txnRegionBound, fallback)
		term.mu.RUnlock()
		return rawIDs, txnIDs, true
	}
	var refreshIDs []uint32
	for _, r := range [2]*IDRange{raw, txn} {
		idsInBoundaryRange(term.unqueued, r, boundaryRefreshPerTurn, func(id uint32) {
			refreshIDs = append(refreshIDs, id)
		})
	}
	start := !covered && term.canStartScanLocked()
	term.mu.RUnlock()
	if start || len(refreshIDs) > 0 {
		term.requestWork(raw, txn, start, refreshIDs)
	}
	return nil, nil, false
}

func (t *BoundaryCacheTerm) canStartScanLocked() bool {
	return t.state == boundaryIdle && !time.Now().Before(t.pageRetryAt)
}

func (t *BoundaryCacheTerm) requestWork(raw, txn *IDRange, start bool, refreshIDs []uint32) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.valid() {
		return
	}
	wake := start && t.canStartScanLocked() && (!t.covered(raw) || !t.covered(txn))
	if wake {
		t.state = boundaryLoading
	}
	for _, id := range refreshIDs {
		if _, queued := t.queued[id]; !queued && t.needsRefreshLocked(id) {
			t.queueRefreshLocked(&boundaryRefresh{id: id, at: time.Now()})
			wake = true
		}
	}
	if wake {
		select {
		case t.wake <- struct{}{}:
		default:
		}
	}
}

func (t *BoundaryCacheTerm) needsRefreshLocked(id uint32) bool {
	return len(t.unknown[id]) > 0 || t.unreadable[id] > 0
}

func (t *BoundaryCacheTerm) markForRefreshLocked(id uint32) {
	t.unsettled.ReplaceOrInsert(id)
	if _, queued := t.queued[id]; !queued {
		t.unqueued.ReplaceOrInsert(id)
	}
}

func (t *BoundaryCacheTerm) queueRefreshLocked(work *boundaryRefresh) {
	t.unqueued.Delete(work.id)
	t.queued[work.id] = work
	t.refreshes.ReplaceOrInsert(work)
}

func (t *BoundaryCacheTerm) run() {
	defer close(t.done)
	for t.ctx.Err() == nil {
		t.loadPage()
		for range boundaryRefreshPerTurn {
			if !t.refreshOne() {
				break
			}
		}
		if !t.waitForWork() {
			return
		}
	}
}

func (t *BoundaryCacheTerm) waitForWork() bool {
	t.mu.RLock()
	if !t.valid() {
		t.mu.RUnlock()
		return false
	}
	loading := t.state == boundaryLoading
	var refreshAt time.Time
	if work, queued := t.refreshes.Min(); queued {
		refreshAt = work.at
	}
	t.mu.RUnlock()
	if loading || (!refreshAt.IsZero() && !refreshAt.After(time.Now())) {
		return true
	}
	var retry <-chan time.Time
	if !refreshAt.IsZero() {
		timer := time.NewTimer(time.Until(refreshAt))
		defer timer.Stop()
		retry = timer.C
	}
	select {
	case <-t.ctx.Done():
		return false
	case <-t.wake:
	case <-retry:
	}
	return true
}

func (t *BoundaryCacheTerm) loadPage() {
	t.mu.RLock()
	if !t.valid() || t.state != boundaryLoading {
		t.mu.RUnlock()
		return
	}
	cursor := t.coveredUntil
	t.mu.RUnlock()

	prefix := keypath.KeyspaceMetaPrefix()
	end := clientv3.GetPrefixRangeEnd(prefix)
	failpoint.InjectCall("beforeBoundaryPageRead", cursor)
	resp, err := etcdutil.EtcdKVGetWithContext(t.ctx, t.owner.boundaryMember.Client(), cursor,
		clientv3.WithRange(end), clientv3.WithLimit(boundaryPageSize))
	var records []boundaryRecord
	if err == nil {
		records, err = decodeBoundaryPage(prefix, resp)
	}
	if err != nil {
		t.mu.Lock()
		if t.valid() {
			t.state = boundaryIdle
			t.pageRetryAt = time.Now().Add(boundaryPageBackoff)
		}
		t.mu.Unlock()
		if t.ctx.Err() == nil {
			log.Warn("failed to load keyspace boundary page", zap.String("start", cursor), zap.Error(err))
		}
		return
	}
	failpoint.InjectCall("beforeBoundaryPageApply", cursor)
	for _, record := range records {
		t.mu.Lock()
		if !t.valid() {
			t.mu.Unlock()
			return
		}
		t.applyIfNewerLocked(record)
		t.clearSupersededLocked(record.id)
		t.mu.Unlock()
	}

	t.mu.Lock()
	if t.valid() {
		t.coveredUntil = end
		if resp.More {
			t.coveredUntil = string(resp.Kvs[len(resp.Kvs)-1].Key) + "\x00"
		} else {
			t.state = boundaryReady
		}
	}
	ready := t.state == boundaryReady
	t.mu.Unlock()
	if ready {
		log.Info("loaded PD keyspace boundaries")
	}
}

func decodeBoundaryPage(prefix string, resp *clientv3.GetResponse) ([]boundaryRecord, error) {
	records := make([]boundaryRecord, 0, len(resp.Kvs))
	for _, entry := range resp.Kvs {
		path := string(entry.Key)
		id, err := ParseBoundaryMetaID(path, prefix)
		if err != nil {
			return nil, err
		}
		if id > constant.MaxValidKeyspaceID || path != keypath.KeyspaceMetaPath(id) {
			continue
		}
		meta, err := DecodeBoundaryMeta(string(entry.Value), id)
		if err != nil {
			log.Warn("failed to decode keyspace boundary", zap.Uint32("keyspace-id", id), zap.Error(err))
			records = append(records, boundaryRecord{id: id, revision: entry.ModRevision, unreadable: true})
			continue
		}
		records = append(records, boundaryRecord{id: id, mode: boundaryMode(meta), revision: entry.ModRevision})
	}
	return records, nil
}

func (t *BoundaryCacheTerm) applyIfNewerLocked(record boundaryRecord) {
	id := record.id
	if record.revision <= max(t.revisions[id], t.unreadable[id]) {
		return
	}
	if record.unreadable {
		t.unreadable[id] = record.revision
		t.markForRefreshLocked(id)
		return
	}
	delete(t.unreadable, id)
	t.revisions[id] = record.revision
	t.index.set(id, record.mode)
}

func (t *BoundaryCacheTerm) clearSupersededLocked(id uint32) {
	for token, compared := range t.unknown[id] {
		if compared > 0 && compared < t.revisions[id] {
			delete(t.unknown[id], token)
		}
	}
	t.pruneUnsettledLocked(id)
}

func (t *BoundaryCacheTerm) pruneUnsettledLocked(id uint32) {
	if t.needsRefreshLocked(id) {
		return
	}
	delete(t.unknown, id)
	t.unqueued.Delete(id)
	if work, queued := t.queued[id]; queued {
		t.refreshes.Delete(work)
		delete(t.queued, id)
	}
	if t.pending[id] == 0 {
		t.unsettled.Delete(id)
	}
}

func (t *BoundaryCacheTerm) refreshOne() bool {
	t.mu.Lock()
	if !t.valid() {
		t.mu.Unlock()
		return false
	}
	work, ok := t.refreshes.Min()
	if !ok || work.at.After(time.Now()) {
		t.mu.Unlock()
		return false
	}
	t.refreshes.DeleteMin()
	tokens := make(map[uint64]int64, min(len(t.unknown[work.id]), boundaryRefreshTxnLimit))
	for token, compared := range t.unknown[work.id] {
		tokens[token] = compared
		if len(tokens) == boundaryRefreshTxnLimit {
			break
		}
	}
	t.mu.Unlock()

	record, err := t.reloadUnknownKeyspace(work.id, tokens)
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.valid() {
		return false
	}
	if err == nil || record.unreadable {
		t.applyIfNewerLocked(record)
	}
	if err == nil {
		for token := range tokens {
			delete(t.unknown[work.id], token)
		}
		t.pruneUnsettledLocked(work.id)
	}
	// Another commit can clear the old tokens and enqueue new work while the
	// refresh is out of the lock. Leave that request alone.
	if current, ok := t.queued[work.id]; ok && current == work {
		work.at = time.Now()
		if err != nil {
			work.at = work.at.Add(boundaryRefreshBackoff)
		}
		t.queueRefreshLocked(work)
	}
	return true
}

func (t *BoundaryCacheTerm) reloadUnknownKeyspace(id uint32, tokens map[uint64]int64) (boundaryRecord, error) {
	client := t.owner.boundaryMember.Client()
	path := keypath.KeyspaceMetaPath(id)
	read := func() (boundaryRecord, error) {
		resp, err := etcdutil.EtcdKVGetWithContext(t.ctx, client, path)
		if err != nil {
			return boundaryRecord{}, err
		}
		if len(resp.Kvs) == 0 {
			return boundaryRecord{id: id, mode: noRegionBound, revision: resp.Header.Revision}, nil
		}
		entry := resp.Kvs[0]
		meta, err := DecodeBoundaryMeta(string(entry.Value), id)
		if err != nil {
			return boundaryRecord{id: id, revision: entry.ModRevision, unreadable: true}, err
		}
		return boundaryRecord{id: id, mode: boundaryMode(meta), revision: entry.ModRevision}, nil
	}
	record, err := read()
	if err != nil {
		return record, err
	}
	var cancels []clientv3.Op
	for token, compared := range tokens {
		// A positive ModRevision cannot reappear after it has been superseded.
		// A creation's missing-key comparison can, so fence it even after a PUT.
		if compared == 0 || compared >= record.revision {
			cancels = append(cancels, clientv3.OpPut(t.cancelKey(token), "", clientv3.WithLease(t.leadership.LeaseID())))
		}
	}
	if len(cancels) == 0 {
		return record, nil
	}
	failpoint.InjectCall("beforeBoundaryTxnCancel", id)
	resp, err := kv.NewSlowLogTxnWithContext(t.ctx, client).If(t.leadership.Comparisons()...).Then(cancels...).Commit()
	if err != nil {
		return boundaryRecord{}, err
	}
	if !resp.Succeeded {
		return boundaryRecord{}, errs.ErrEtcdTxnConflict.FastGenByArgs()
	}
	return read()
}

func (t *BoundaryCacheTerm) cancelKey(token uint64) string {
	return keypath.KeyspaceTxnCancelPath(int64(t.leadership.LeaseID()), token)
}
