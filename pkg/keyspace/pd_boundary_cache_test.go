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
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"

	coreconstant "github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/mock/mockid"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

const boundaryTestTimeout = 10 * time.Second

func newBoundaryTestTerm(t *testing.T) (*Manager, *member.Member, *BoundaryCacheTerm) {
	t.Helper()
	servers, client, clean := etcdutil.NewTestEtcdCluster(t, 1, &etcdutil.TestEtcdClusterOptions{
		ServerCfgModifier: func(cfg *embed.Config) { cfg.MaxTxnOps = etcdutil.MaxEtcdTxnOps },
	})
	t.Cleanup(clean)
	pd := member.NewMember(servers[0], client, 1)
	pd.InitMemberInfo("client", "peer", "boundary-test")
	store := storage.NewCoreStorage(storage.NewStorageWithEtcdBackend(client), nil)
	groups := NewKeyspaceGroupManager(t.Context(), store, nil)
	t.Cleanup(groups.Close)
	require.NoError(t, groups.Bootstrap(t.Context()))
	manager := NewKeyspaceManager(t.Context(), store, nil, mockid.NewIDAllocator(), &mockConfig{}, groups, nil)
	manager.BindPDMember(pd)
	term := campaignBoundaryTestTerm(t, manager, pd)
	return manager, pd, term
}

func campaignBoundaryTestTerm(t *testing.T, manager *Manager, pd *member.Member) *BoundaryCacheTerm {
	t.Helper()
	require.NoError(t, pd.Campaign(t.Context(), 60))
	term, err := manager.BeginBoundaryCacheTerm(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() {
		if manager.boundaryTerm.Load() == term {
			pd.Resign()
		}
		term.Close()
		term.Wait()
	})
	return term
}

func boundaryTestMeta(id uint32, state keyspacepb.KeyspaceState) *keyspacepb.KeyspaceMeta {
	return &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id},
		Name:     fmt.Sprintf("boundary-%d", id),
		State:    state,
		Config:   map[string]string{RegionBoundType: "raw"},
	}
}

func boundaryTestPut(t *testing.T, meta *keyspacepb.KeyspaceMeta) clientv3.Op {
	t.Helper()
	raw, err := meta.Marshal()
	require.NoError(t, err)
	return clientv3.OpPut(keypath.KeyspaceMetaPath(meta.GetId()), string(raw))
}

func boundaryTestAwait(t *testing.T, ready <-chan struct{}) {
	t.Helper()
	select {
	case <-ready:
	case <-time.After(boundaryTestTimeout):
		t.Fatal("timed out waiting for boundary cache test")
	}
}

func requireBoundaryIDs(t *testing.T, manager *Manager, r IDRange, ids ...uint32) {
	t.Helper()
	require.Eventually(t, func() bool {
		found, _, ready := manager.LookupBoundaryIDs(&r, nil, 10, coreconstant.Raw)
		if !ready || len(found) != len(ids) {
			return false
		}
		for i := range found {
			if found[i] != ids[i] {
				return false
			}
		}
		return true
	}, boundaryTestTimeout, time.Millisecond*10)
}

func TestPDBoundaryCacheLazyPages(t *testing.T) {
	manager, pd, term := newBoundaryTestTerm(t)
	client := pd.Client()
	ctx := t.Context()
	const badID = 10 + boundaryPageSize
	var ops []clientv3.Op
	for id := uint32(10); id < 10+2*boundaryPageSize; id++ {
		ops = append(ops, boundaryTestPut(t, boundaryTestMeta(id, keyspacepb.KeyspaceState_DISABLED)))
		if len(ops) == etcdutil.MaxEtcdTxnOps || id == 9+2*boundaryPageSize {
			_, err := client.Txn(ctx).Then(ops...).Commit()
			require.NoError(t, err)
			ops = ops[:0]
		}
	}
	bad, err := client.Put(ctx, keypath.KeyspaceMetaPath(badID), "invalid proto")
	require.NoError(t, err)
	_, err = client.Txn(ctx).Then(boundaryTestPut(t, boundaryTestMeta(2001, keyspacepb.KeyspaceState_DISABLED))).Commit()
	require.NoError(t, err)

	var reads atomic.Int32
	secondPage := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	const hook = "github.com/tikv/pd/pkg/keyspace/beforeBoundaryPageRead"
	require.NoError(t, failpoint.EnableCall(hook, func(string) {
		if reads.Add(1) == 2 {
			close(secondPage)
			<-release
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })
	t.Cleanup(unblock)

	low := IDRange{Start: 1, End: 2}
	high := IDRange{Start: badID, End: 2000}
	_, _, ready := manager.LookupBoundaryIDs(&high, nil, 10, coreconstant.Raw)
	require.False(t, ready, "a lease that has not been promoted cannot start loading")
	_, err = manager.saveNewKeyspace(term, boundaryTestMeta(2000, keyspacepb.KeyspaceState_DISABLED))
	require.NoError(t, err)
	require.Zero(t, reads.Load())
	require.True(t, pd.TryPromoteSelf())
	_, _, ready = manager.LookupBoundaryIDs(&high, nil, 10, coreconstant.Raw)
	require.False(t, ready)
	boundaryTestAwait(t, secondPage)
	requireBoundaryIDs(t, manager, low)
	_, _, ready = manager.LookupBoundaryIDs(&high, nil, 10, coreconstant.Raw)
	require.False(t, ready, "foreground records do not extend scan coverage")
	_, err = manager.saveNewKeyspace(term, boundaryTestMeta(1, keyspacepb.KeyspaceState_DISABLED))
	require.NoError(t, err)
	requireBoundaryIDs(t, manager, low, 1)
	for _, id := range []uint32{3, 4} {
		change := []boundaryChange{{id: id, mode: rawRegionBound, affects: true}}
		require.True(t, term.register(change))
		term.finish(term.sequence.Add(1), change, kv.TxnCommit{MayHaveCommitted: true})
	}
	crossing := IDRange{Start: 3, End: high.End}
	_, _, ready = manager.LookupBoundaryIDs(&crossing, nil, 10, coreconstant.Raw)
	require.False(t, ready)
	term.mu.RLock()
	queued := len(term.queued)
	term.mu.RUnlock()
	require.Equal(t, 2, queued, "uncovered queries still request targeted refresh")
	_, err = client.Compact(ctx, bad.Header.Revision)
	require.NoError(t, err)
	unblock()

	require.Eventually(t, func() bool {
		term.mu.RLock()
		defer term.mu.RUnlock()
		return term.state == boundaryReady && len(term.queued) == 0
	}, boundaryTestTimeout, time.Millisecond*10)
	requireBoundaryIDs(t, manager, low, 1)
	requireBoundaryIDs(t, manager, IDRange{Start: badID + 1, End: badID + 1}, badID+1)
	requireBoundaryIDs(t, manager, IDRange{Start: 2000, End: 2001}, 2001, 2000)
	require.Equal(t, int32(3), reads.Load())

	badRange := IDRange{Start: badID, End: badID}
	rawIDs, _, ready := manager.LookupBoundaryIDs(&badRange, nil, 10, coreconstant.Raw)
	require.False(t, ready)
	require.Empty(t, rawIDs)
	_, txnIDs, ready := manager.LookupBoundaryIDs(nil, &badRange, 10, coreconstant.Raw)
	require.False(t, ready, "the corrupt value cannot establish a boundary mode")
	require.Empty(t, txnIDs)
	require.Eventually(t, func() bool {
		term.mu.RLock()
		defer term.mu.RUnlock()
		return term.queued[badID] != nil && term.queued[badID].at.After(time.Now())
	}, boundaryTestTimeout, 10*time.Millisecond)
	requireBoundaryIDs(t, manager, IDRange{Start: 2000, End: 2001}, 2001, 2000)

	_, err = client.Txn(ctx).Then(boundaryTestPut(t, boundaryTestMeta(badID, keyspacepb.KeyspaceState_ARCHIVED))).Commit()
	require.NoError(t, err)
	requireBoundaryIDs(t, manager, badRange, badID)
	require.Equal(t, int32(3), reads.Load(), "repair should use a point read, not restart the scan")

	term.mu.Lock()
	term.applyIfNewerLocked(boundaryRecord{id: badID, revision: bad.Header.Revision, unreadable: true})
	term.mu.Unlock()
	rawIDs, _, ready = manager.LookupBoundaryIDs(&badRange, nil, 10, coreconstant.Raw)
	require.True(t, ready, "a stale unreadable observation must not hide a newer repair")
	require.Equal(t, []uint32{badID}, rawIDs)
}

func TestPDBoundaryCachePageRetryBackoff(t *testing.T) {
	manager, pd, term := newBoundaryTestTerm(t)
	require.True(t, pd.TryPromoteSelf())
	client := pd.Client()
	ctx := t.Context()
	const id = 42
	path := keypath.KeyspaceMetaPrefix() + "unparseable"
	_, err := client.Txn(ctx).Then(
		boundaryTestPut(t, boundaryTestMeta(id, keyspacepb.KeyspaceState_ENABLED)),
		clientv3.OpPut(path, "invalid proto"),
	).Commit()
	require.NoError(t, err)

	var reads atomic.Int32
	const hook = "github.com/tikv/pd/pkg/keyspace/beforeBoundaryPageRead"
	require.NoError(t, failpoint.EnableCall(hook, func(string) { reads.Add(1) }))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })
	r := IDRange{Start: id, End: id}
	_, _, ready := manager.LookupBoundaryIDs(&r, nil, 10, coreconstant.Raw)
	require.False(t, ready)
	require.Eventually(t, func() bool {
		term.mu.RLock()
		defer term.mu.RUnlock()
		return reads.Load() == 1 && term.state == boundaryIdle
	}, boundaryTestTimeout, 10*time.Millisecond)
	term.mu.Lock()
	retryAt := term.pageRetryAt
	// Keep the cooldown active while the test issues new queries, even on a
	// slow runner. Restore the original deadline before checking the worker.
	term.pageRetryAt = time.Now().Add(boundaryTestTimeout)
	term.mu.Unlock()
	require.False(t, retryAt.IsZero())

	_, err = client.Delete(ctx, path)
	require.NoError(t, err)
	for range 5 {
		_, _, ready = manager.LookupBoundaryIDs(&r, nil, 10, coreconstant.Raw)
		require.False(t, ready)
	}
	term.mu.Lock()
	state := term.state
	term.pageRetryAt = retryAt
	term.mu.Unlock()
	require.Equal(t, boundaryIdle, state, "queries during cooldown must not restart the scan")
	require.Never(t, func() bool {
		return reads.Load() > 1
	}, max(0, time.Until(retryAt))+100*time.Millisecond, 10*time.Millisecond, "the deadline alone must not restart the scan")

	requireBoundaryIDs(t, manager, r, id)
	require.Equal(t, int32(2), reads.Load())
}

func TestPDBoundaryUnknownCreateRecovery(t *testing.T) {
	for _, writeFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("write-first=%t", writeFirst), func(t *testing.T) {
			manager, pd, term := newBoundaryTestTerm(t)
			require.True(t, pd.TryPromoteSelf())
			const id = 700
			r := IDRange{Start: id, End: id}
			requireBoundaryIDs(t, manager, r)
			change := []boundaryChange{{id: id, mode: rawRegionBound, affects: true}}
			token := term.sequence.Add(1)
			require.True(t, term.register(change))
			term.finish(token, change, kv.TxnCommit{MayHaveCommitted: true})
			client := pd.Client()
			meta := boundaryTestPut(t, boundaryTestMeta(id, keyspacepb.KeyspaceState_DISABLED))
			path, marker := string(meta.KeyBytes()), term.cancelKey(token)
			// The absence comparison can become true again after reusing the ID.
			_, err := client.Txn(t.Context()).Then(meta).Commit()
			require.NoError(t, err)
			_, err = client.Delete(t.Context(), path)
			require.NoError(t, err)
			txn := client.Txn(t.Context()).If(
				clientv3.Compare(clientv3.CreateRevision(path), "=", 0),
				clientv3.Compare(clientv3.CreateRevision(marker), "=", 0)).Then(meta)

			canceling := make(chan struct{})
			signalCanceling := sync.OnceFunc(func() { close(canceling) })
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			const hook = "github.com/tikv/pd/pkg/keyspace/beforeBoundaryTxnCancel"
			require.NoError(t, failpoint.EnableCall(hook, func(uint32) {
				signalCanceling()
				<-release
			}))
			t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })
			t.Cleanup(unblock)
			ids, _, ready := manager.LookupBoundaryIDs(&r, nil, 10, coreconstant.Raw)
			require.False(t, ready)
			require.Empty(t, ids, "unknown creation must not supply a split key")
			boundaryTestAwait(t, canceling)
			requireBoundaryIDs(t, manager, IDRange{Start: id + 1, End: id + 1})
			if writeFirst {
				resp, err := txn.Commit()
				require.NoError(t, err)
				require.True(t, resp.Succeeded)
				unblock()
				requireBoundaryIDs(t, manager, r, id)
			} else {
				unblock()
				requireBoundaryIDs(t, manager, r)
				resp, err := txn.Commit()
				require.NoError(t, err)
				require.False(t, resp.Succeeded)
			}
			resp, err := client.Get(t.Context(), marker)
			require.NoError(t, err)
			require.Len(t, resp.Kvs, 1)
			require.Equal(t, int64(term.lease.GetID()), resp.Kvs[0].Lease)
		})
	}
}

func TestPDBoundaryUnknownAfterEtcdAppliesWrite(t *testing.T) {
	manager, pd, term := newBoundaryTestTerm(t)
	require.True(t, pd.TryPromoteSelf())
	const id = 701
	r := IDRange{Start: id, End: id}
	requireBoundaryIDs(t, manager, r)

	const hook = "github.com/tikv/pd/pkg/storage/kv/afterTxnCommit"
	require.NoError(t, failpoint.EnableCall(hook, func(ops []clientv3.Op, err *error) {
		for _, op := range ops {
			if *err == nil && op.IsPut() && string(op.KeyBytes()) == keypath.KeyspaceMetaPath(id) {
				*err = rpctypes.ErrNoSpace
			}
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })
	_, err := manager.saveNewKeyspace(term, boundaryTestMeta(id, keyspacepb.KeyspaceState_DISABLED))
	require.ErrorIs(t, err, rpctypes.ErrNoSpace)
	response, err := pd.Client().Get(t.Context(), keypath.KeyspaceMetaPath(id))
	require.NoError(t, err)
	require.Len(t, response.Kvs, 1)

	ids, _, ready := manager.LookupBoundaryIDs(&r, nil, 10, coreconstant.Raw)
	require.False(t, ready)
	require.Empty(t, ids)
	requireBoundaryIDs(t, manager, r, id)
}

func TestPDBoundaryUnknownPositiveRevision(t *testing.T) {
	manager, pd, term := newBoundaryTestTerm(t)
	require.True(t, pd.TryPromoteSelf())
	const id = 100
	r := IDRange{Start: id, End: id}
	meta := boundaryTestMeta(id, keyspacepb.KeyspaceState_ARCHIVED)
	old, err := manager.saveNewKeyspace(term, meta)
	require.NoError(t, err)
	requireBoundaryIDs(t, manager, r, id)
	pending := []boundaryChange{{id: id, mode: txnRegionBound, compared: old, affects: true}}
	first := term.sequence.Add(1)
	require.True(t, term.register(pending))
	term.finish(first, pending, kv.TxnCommit{MayHaveCommitted: true})
	second := term.sequence.Add(1)
	require.True(t, term.register(pending))

	_, err = manager.UpdateKeyspaceStateByID(id, keyspacepb.KeyspaceState_TOMBSTONE, 1)
	require.NoError(t, err)
	_, _, ready := manager.LookupBoundaryIDs(&r, nil, 10, coreconstant.Raw)
	require.False(t, ready, "a different in-flight write still owns its registration")
	term.finish(second, pending, kv.TxnCommit{MayHaveCommitted: true})
	requireBoundaryIDs(t, manager, r)
	term.mu.RLock()
	unknown, queued, latest := len(term.unknown), len(term.queued), term.revisions[id]
	term.mu.RUnlock()
	require.Zero(t, unknown)
	require.Zero(t, queued)
	require.Greater(t, latest, old)

	require.NoError(t, manager.RemoveKeyspace(id))
	term.mu.RLock()
	deleted := term.revisions[id]
	term.mu.RUnlock()
	require.True(t, term.register(pending))
	term.finish(first, pending, kv.TxnCommit{Revision: old})
	requireBoundaryIDs(t, manager, r)
	_, err = manager.saveNewKeyspace(term, boundaryTestMeta(id, keyspacepb.KeyspaceState_DISABLED))
	require.NoError(t, err)
	requireBoundaryIDs(t, manager, r, id)
	term.mu.RLock()
	latest = term.revisions[id]
	term.mu.RUnlock()
	require.Greater(t, latest, deleted)
}

func TestPDBoundaryRecoveryDistinguishesCorruptAndMissingMetadata(t *testing.T) {
	manager, pd, term := newBoundaryTestTerm(t)
	require.True(t, pd.TryPromoteSelf())
	const id = 182
	r := IDRange{Start: id, End: id}
	meta := boundaryTestMeta(id, keyspacepb.KeyspaceState_ARCHIVED)
	revision, err := manager.saveNewKeyspace(term, meta)
	require.NoError(t, err)
	requireBoundaryIDs(t, manager, r, id)
	change := []boundaryChange{{id: id, mode: noRegionBound, compared: revision, affects: true}}
	require.True(t, term.register(change))
	term.finish(term.sequence.Add(1), change, kv.TxnCommit{MayHaveCommitted: true})
	client := pd.Client()
	path := keypath.KeyspaceMetaPath(id)
	_, err = client.Put(t.Context(), path, "")
	require.NoError(t, err)
	_, _, ready := manager.LookupBoundaryIDs(&r, nil, 10, coreconstant.Raw)
	require.False(t, ready)
	require.Eventually(t, func() bool {
		term.mu.RLock()
		defer term.mu.RUnlock()
		return term.queued[id] != nil && term.queued[id].at.After(time.Now())
	}, boundaryTestTimeout, 10*time.Millisecond)
	_, _, ready = manager.LookupBoundaryIDs(&r, nil, 10, coreconstant.Raw)
	require.False(t, ready, "an empty value is a corrupt record, not confirmed absence")
	term.mu.RLock()
	last := term.revisions[id]
	term.mu.RUnlock()
	require.Equal(t, revision, last)

	deleted, err := client.Delete(t.Context(), path)
	require.NoError(t, err)
	requireBoundaryIDs(t, manager, r)
	term.mu.RLock()
	last = term.revisions[id]
	term.mu.RUnlock()
	require.GreaterOrEqual(t, last, deleted.Header.Revision)
	require.True(t, term.register(change))
	term.finish(term.sequence.Add(1), []boundaryChange{{id: id, mode: rawRegionBound, affects: true}}, kv.TxnCommit{Revision: revision})
	requireBoundaryIDs(t, manager, r)
}

func TestPDBoundaryTermResignDiscardsPausedPageAndLatePublication(t *testing.T) {
	manager, pd, oldTerm := newBoundaryTestTerm(t)
	require.True(t, pd.TryPromoteSelf())
	const id = 500
	meta := boundaryTestMeta(id, keyspacepb.KeyspaceState_ARCHIVED)
	_, err := manager.saveNewKeyspace(oldTerm, meta)
	require.NoError(t, err)
	state, err := manager.GetKeyspaceStateByID(id)
	require.NoError(t, err)
	require.Equal(t, keyspacepb.KeyspaceState_ARCHIVED, state)

	pageReady, commitReady := make(chan struct{}), make(chan struct{})
	releasePage, releaseCommit := make(chan struct{}), make(chan struct{})
	unblockPage := sync.OnceFunc(func() { close(releasePage) })
	unblockCommit := sync.OnceFunc(func() { close(releaseCommit) })
	const pageHook = "github.com/tikv/pd/pkg/keyspace/beforeBoundaryPageApply"
	const commitHook = "github.com/tikv/pd/pkg/storage/kv/beforeTxnCommit"
	apply := sync.OnceFunc(func() { close(pageReady); <-releasePage })
	require.NoError(t, failpoint.EnableCall(pageHook, func(string) { apply() }))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(pageHook)) })
	pauseCommit := sync.OnceFunc(func() { close(commitReady); <-releaseCommit })
	require.NoError(t, failpoint.EnableCall(commitHook, func(ops []clientv3.Op) {
		for _, op := range ops {
			if string(op.KeyBytes()) == keypath.KeyspaceMetaPath(id) {
				pauseCommit()
			}
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(commitHook)) })
	t.Cleanup(unblockPage)
	t.Cleanup(unblockCommit)

	r := IDRange{Start: id, End: id}
	manager.LookupBoundaryIDs(&r, nil, 10, coreconstant.Raw)
	boundaryTestAwait(t, pageReady)
	done := make(chan error, 1)
	go func() {
		_, err := manager.UpdateKeyspaceStateByID(id, keyspacepb.KeyspaceState_TOMBSTONE, 1)
		done <- err
	}()
	boundaryTestAwait(t, commitReady)
	pd.Resign()
	require.Nil(t, manager.boundaryTerm.Load())
	oldTerm.mu.RLock()
	index, revisions, pending := oldTerm.index.byID, oldTerm.revisions, oldTerm.pending
	oldTerm.mu.RUnlock()
	require.Empty(t, index)
	require.Empty(t, revisions)
	require.Empty(t, pending)
	newTerm := campaignBoundaryTestTerm(t, manager, pd)
	require.True(t, pd.TryPromoteSelf())
	oldTerm.Close()
	require.Same(t, newTerm, manager.boundaryTerm.Load())
	unblockPage()
	oldTerm.Wait()
	requireBoundaryIDs(t, manager, r, id)
	unblockCommit()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(boundaryTestTimeout):
		t.Fatal("old commit did not return")
	}
	// The new term already scanned this ID and never receives the old term's commit.
	requireBoundaryIDs(t, manager, r, id)
	state, err = manager.GetKeyspaceStateByID(id)
	require.NoError(t, err)
	require.Equal(t, keyspacepb.KeyspaceState_TOMBSTONE, state)
	_, err = manager.UpdateKeyspaceStateByID(id, keyspacepb.KeyspaceState_TOMBSTONE, 2)
	require.NoError(t, err)
	requireBoundaryIDs(t, manager, r)
}

func TestPDBoundaryTermCannotReopenBeforeLeaseWithdrawal(t *testing.T) {
	manager, pd, term := newBoundaryTestTerm(t)
	lease := term.lease
	term.Close()
	term.Wait()
	require.True(t, pd.IsLeaseValid(lease))
	require.ErrorIs(t, manager.BindBoundaryLabeler(lease, nil), errs.ErrNotLeader)
	_, err := manager.BeginBoundaryCacheTerm(t.Context())
	require.ErrorIs(t, err, errs.ErrNotLeader)
	require.Nil(t, manager.boundaryTerm.Load())

	pd.Resign()
	next := campaignBoundaryTestTerm(t, manager, pd)
	require.NotEqual(t, lease.GetID(), next.lease.GetID())
	require.Same(t, next, manager.boundaryTerm.Load())
}

func TestPDBoundaryTermDiscardsConfirmedOldPublication(t *testing.T) {
	manager, pd, term := newBoundaryTestTerm(t)
	require.True(t, pd.TryPromoteSelf())
	const id = 175
	meta := boundaryTestMeta(id, keyspacepb.KeyspaceState_ENABLED)
	r := IDRange{Start: id, End: id}
	requireBoundaryIDs(t, manager, r)

	committed, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	const hook = "github.com/tikv/pd/pkg/keyspace/afterKeyspaceMetadataCommit"
	require.NoError(t, failpoint.EnableCall(hook, func(changes []boundaryChange, result kv.TxnCommit) {
		if result.Revision > 0 && len(changes) == 1 && changes[0].id == id {
			close(committed)
			<-release
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })
	done := make(chan error, 1)
	go func() {
		_, err := manager.saveNewKeyspace(term, meta)
		done <- err
	}()
	boundaryTestAwait(t, committed)
	_, _, ready := manager.LookupBoundaryIDs(&r, nil, 10, coreconstant.Raw)
	require.False(t, ready, "a committed update awaiting publication is still in flight")

	pd.Resign()
	// Simulate a durable deletion before the new term's initial range scan.
	// An absent ID has no lastRevision in that term to mask a misplaced PUT.
	_, err := pd.Client().Delete(t.Context(), keypath.KeyspaceMetaPath(id))
	require.NoError(t, err)
	newTerm := campaignBoundaryTestTerm(t, manager, pd)
	require.True(t, pd.TryPromoteSelf())
	requireBoundaryIDs(t, manager, r)
	unblock()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(boundaryTestTimeout):
		t.Fatal("old metadata publication did not finish")
	}
	require.Same(t, newTerm, manager.boundaryTerm.Load())
	newTerm.mu.RLock()
	revision := newTerm.revisions[id]
	newTerm.mu.RUnlock()
	require.Zero(t, revision)
	requireBoundaryIDs(t, manager, r)
}

func TestPDKeyspaceStateCacheConvergesAfterAmbiguousCommit(t *testing.T) {
	manager, _, term := newBoundaryTestTerm(t)
	const id = 195
	meta := boundaryTestMeta(id, keyspacepb.KeyspaceState_ENABLED)
	_, err := manager.saveNewKeyspace(term, meta)
	require.NoError(t, err)
	initial, err := manager.GetKeyspaceStateByID(id)
	require.NoError(t, err)
	require.Equal(t, keyspacepb.KeyspaceState_ENABLED, initial)
	const hook = "github.com/tikv/pd/pkg/storage/kv/afterTxnCommit"
	var ambiguous atomic.Bool
	ambiguous.Store(true)
	require.NoError(t, failpoint.EnableCall(hook, func(ops []clientv3.Op, err *error) {
		for _, op := range ops {
			if op.IsPut() && string(op.KeyBytes()) == keypath.KeyspaceMetaPath(id) && ambiguous.Swap(false) {
				*err = context.DeadlineExceeded
			}
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })
	_, err = manager.UpdateKeyspaceStateByID(id, keyspacepb.KeyspaceState_DISABLED, 1)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	cached, _ := manager.keyspaceStateLookup.Load(uint32(id))
	require.IsType(t, unconfirmedKeyspaceState{}, cached)
	loaded, err := manager.GetKeyspaceStateByID(id)
	require.NoError(t, err)
	require.Equal(t, keyspacepb.KeyspaceState_DISABLED, loaded)
	// A same-state retry also repairs a stale entry populated before retry.
	manager.keyspaceStateLookup.Store(uint32(id), keyspacepb.KeyspaceState_ENABLED)
	retried, err := manager.UpdateKeyspaceStateByID(id, keyspacepb.KeyspaceState_DISABLED, 2)
	require.NoError(t, err)
	require.Equal(t, int64(1), retried.GetStateChangedAt())
	loaded, err = manager.GetKeyspaceStateByID(id)
	require.NoError(t, err)
	require.Equal(t, keyspacepb.KeyspaceState_DISABLED, loaded)
}

type delayedKeyspaceStateStorage struct {
	endpoint.KeyspaceStorage
	release   <-chan struct{}
	committed chan error
}

func (s *delayedKeyspaceStateStorage) RunInTxnWithConditionsAndRevision(
	ctx context.Context, conditions []clientv3.Cmp, run func(kv.Txn) error,
) (kv.TxnCommit, error) {
	staged := make(chan error, 1)
	go func() {
		_, err := s.KeyspaceStorage.(kv.RevisionTxnRunner).RunInTxnWithConditionsAndRevision(ctx, conditions, func(txn kv.Txn) error {
			err := run(txn)
			staged <- err
			if err == nil {
				<-s.release
			}
			return err
		})
		s.committed <- err
	}()
	select {
	case err := <-staged:
		if err != nil {
			return kv.TxnCommit{}, err
		}
		return kv.TxnCommit{MayHaveCommitted: true}, context.DeadlineExceeded
	case err := <-s.committed:
		return kv.TxnCommit{}, err
	case <-ctx.Done():
		return kv.TxnCommit{}, ctx.Err()
	}
}

func TestPDKeyspaceStateCacheConvergesAfterLateCommit(t *testing.T) {
	manager, pd, term := newBoundaryTestTerm(t)
	const id uint32 = 195
	_, err := manager.saveNewKeyspace(term, boundaryTestMeta(id, keyspacepb.KeyspaceState_ENABLED))
	require.NoError(t, err)
	initial, err := manager.GetKeyspaceStateByID(id)
	require.NoError(t, err)
	require.Equal(t, keyspacepb.KeyspaceState_ENABLED, initial)

	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	store := &delayedKeyspaceStateStorage{
		KeyspaceStorage: manager.store, release: release, committed: make(chan error, 1),
	}
	manager.store = store
	_, err = manager.UpdateKeyspaceStateByID(id, keyspacepb.KeyspaceState_DISABLED, 1)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	pd.Resign()
	campaignBoundaryTestTerm(t, manager, pd)
	loaded, err := manager.GetKeyspaceStateByID(id)
	require.NoError(t, err)
	require.Equal(t, keyspacepb.KeyspaceState_ENABLED, loaded)
	cached, _ := manager.keyspaceStateLookup.Load(id)
	require.IsType(t, unconfirmedKeyspaceState{}, cached)

	unblock()
	select {
	case err := <-store.committed:
		require.NoError(t, err)
	case <-time.After(boundaryTestTimeout):
		t.Fatal("state write did not commit")
	}
	loaded, err = manager.GetKeyspaceStateByID(id)
	require.NoError(t, err)
	require.Equal(t, keyspacepb.KeyspaceState_DISABLED, loaded)
	cached, _ = manager.keyspaceStateLookup.Load(id)
	require.Equal(t, keyspacepb.KeyspaceState_DISABLED, cached)
}

func TestPDKeyspaceStateCacheReloadsAfterConfirmedOldTermWrite(t *testing.T) {
	manager, pd, term := newBoundaryTestTerm(t)
	const id = 195
	_, err := manager.saveNewKeyspace(term, boundaryTestMeta(id, keyspacepb.KeyspaceState_ENABLED))
	require.NoError(t, err)
	initial, err := manager.GetKeyspaceStateByID(id)
	require.NoError(t, err)
	require.Equal(t, keyspacepb.KeyspaceState_ENABLED, initial)
	committed, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	const hook = "github.com/tikv/pd/pkg/keyspace/afterKeyspaceMetadataCommit"
	var first sync.Once
	require.NoError(t, failpoint.EnableCall(hook, func(changes []boundaryChange, result kv.TxnCommit) {
		if result.Revision > 0 && len(changes) == 1 && changes[0].id == id {
			first.Do(func() { close(committed); <-release })
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })
	done := make(chan error, 1)
	go func() {
		_, err := manager.UpdateKeyspaceStateByID(id, keyspacepb.KeyspaceState_DISABLED, 1)
		done <- err
	}()
	boundaryTestAwait(t, committed)
	pd.Resign()
	campaignBoundaryTestTerm(t, manager, pd)
	unblock()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(boundaryTestTimeout):
		t.Fatal("old metadata state update did not finish")
	}
	current, err := manager.GetKeyspaceStateByID(id)
	require.NoError(t, err)
	require.Equal(t, keyspacepb.KeyspaceState_DISABLED, current)
	_, err = manager.UpdateKeyspaceStateByID(id, keyspacepb.KeyspaceState_ARCHIVED, 2)
	require.NoError(t, err)
	current, err = manager.GetKeyspaceStateByID(id)
	require.NoError(t, err)
	require.Equal(t, keyspacepb.KeyspaceState_ARCHIVED, current)
}

func TestPDKeyspaceMutationsValidateMetadataPathID(t *testing.T) {
	manager, pd, _ := newBoundaryTestTerm(t)
	const pathID, payloadID = 196, 197
	meta := boundaryTestMeta(payloadID, keyspacepb.KeyspaceState_ENABLED)
	value, err := meta.Marshal()
	require.NoError(t, err)
	_, err = pd.Client().Txn(t.Context()).Then(
		clientv3.OpPut(keypath.KeyspaceMetaPath(pathID), string(value)),
		clientv3.OpPut(keypath.KeyspaceIDPath(meta.GetName()), "196"),
	).Commit()
	require.NoError(t, err)
	_, err = manager.UpdateKeyspaceStateByID(pathID, keyspacepb.KeyspaceState_DISABLED, 1)
	require.ErrorContains(t, err, "does not match path")
	_, err = manager.UpdateKeyspaceConfig(meta.GetName(), []*Mutation{{Op: OpPut, Key: RegionBoundType, Value: "txn"}})
	require.ErrorContains(t, err, "does not match path")
	_, err = manager.UpdateKeyspaceConfig(meta.GetName(), []*Mutation{{Op: OpPut, Key: TSOKeyspaceGroupIDKey, Value: "1"}})
	require.ErrorContains(t, err, "does not match path")
	resp, err := pd.Client().Get(t.Context(), keypath.KeyspaceMetaPath(payloadID))
	require.NoError(t, err)
	require.Empty(t, resp.Kvs)

	legacy := &keyspacepb.KeyspaceMeta{Name: "legacy-zero", State: keyspacepb.KeyspaceState_ENABLED}
	value, err = legacy.Marshal()
	require.NoError(t, err)
	_, err = pd.Client().Txn(t.Context()).Then(
		clientv3.OpPut(keypath.KeyspaceMetaPath(0), string(value)),
		clientv3.OpPut(keypath.KeyspaceIDPath(legacy.GetName()), "0"),
	).Commit()
	require.NoError(t, err)
	updated, err := manager.UpdateKeyspaceConfig(legacy.GetName(), []*Mutation{{Op: OpPut, Key: RegionBoundType, Value: "raw"}})
	require.NoError(t, err)
	require.NotNil(t, updated.GetKeyspace())
	require.Zero(t, updated.GetId())
}

func TestPDKeyspaceCreateRollsBackAfterLeadershipChange(t *testing.T) {
	manager, pd, term := newBoundaryTestTerm(t)
	require.True(t, pd.TryPromoteSelf())
	const hook = "github.com/tikv/pd/pkg/keyspace/afterKeyspaceMetadataCommit"
	id := uint32(500)
	committed, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	require.NoError(t, failpoint.EnableCall(hook, func(changes []boundaryChange, result kv.TxnCommit) {
		if result.Revision > 0 && len(changes) == 1 && changes[0].id == id && changes[0].compared == 0 {
			close(committed)
			<-release
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })

	done := make(chan error, 1)
	go func() {
		_, err := manager.CreateKeyspaceByID(&CreateKeyspaceByIDRequest{ID: &id, Name: "old-term-create"})
		done <- err
	}()
	boundaryTestAwait(t, committed)
	pd.Resign()
	unblock()
	select {
	case err := <-done:
		require.ErrorIs(t, err, errs.ErrNotLeader)
	case <-time.After(boundaryTestTimeout):
		t.Fatal("old create did not finish")
	}
	term.Wait()
	_, err := manager.LoadKeyspaceByID(id)
	require.ErrorIs(t, err, errs.ErrKeyspaceNotFound)
	_, err = manager.LoadKeyspace("old-term-create")
	require.ErrorIs(t, err, errs.ErrKeyspaceNotFound)
	group, err := manager.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	require.NoError(t, err)
	require.NotContains(t, group.Keyspaces, id)
}

func TestPDPreAllocKeyspaceStartsAfterLeadershipChange(t *testing.T) {
	manager, pd, _ := newBoundaryTestTerm(t)
	const name = "prealloc1"
	manager.config = &mockConfig{PreAlloc: []string{name}}
	bindLabeler := func() {
		rules, err := labeler.NewRegionLabeler(t.Context(), manager.store.(endpoint.RuleStorage), time.Hour)
		require.NoError(t, err)
		require.NoError(t, manager.BindBoundaryLabeler(pd.GetLeadership().GetLease(), rules))
	}
	bindLabeler()

	reached, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	const hook = "github.com/tikv/pd/pkg/keyspace/beforePreAllocKeyspace"
	require.NoError(t, failpoint.EnableCall(hook, func(keyspaceName string) {
		if keyspaceName == name {
			close(reached)
			<-release
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })
	require.NoError(t, manager.Bootstrap())
	boundaryTestAwait(t, reached)

	pd.Resign()
	campaignBoundaryTestTerm(t, manager, pd)
	bindLabeler()
	require.True(t, pd.TryPromoteSelf())
	unblock()

	require.Eventually(t, func() bool {
		meta, err := manager.LoadKeyspace(name)
		if err != nil || meta.GetState() != keyspacepb.KeyspaceState_ENABLED {
			return false
		}
		group, err := manager.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
		return err == nil && slices.Contains(group.Keyspaces, meta.GetId())
	}, boundaryTestTimeout, 10*time.Millisecond)
	meta, err := manager.LoadKeyspace(name)
	require.NoError(t, err)
	r := IDRange{Start: meta.GetId(), End: meta.GetId()}
	require.Eventually(t, func() bool {
		_, ids, ready := manager.LookupBoundaryIDs(nil, &r, 1, coreconstant.Txn)
		return ready && slices.Equal(ids, []uint32{meta.GetId()})
	}, boundaryTestTimeout, 10*time.Millisecond)
}

func TestPDBoundaryGroupDeletionUsesTermAndPublishesEachBatch(t *testing.T) {
	manager, pd, term := newBoundaryTestTerm(t)
	require.True(t, pd.TryPromoteSelf())
	const first = 100
	last := uint32(first + maxKeyspaceRemovalBatchSize + 2)
	ids := make([]uint32, 0, last-first+1)
	for id := uint32(first); id <= last; id++ {
		meta := boundaryTestMeta(id, keyspacepb.KeyspaceState_ARCHIVED)
		_, err := manager.saveNewKeyspace(term, meta)
		require.NoError(t, err)
		require.NoError(t, manager.kgm.UpdateKeyspaceForGroup(endpoint.Basic, "0", id, opAdd))
		ids = append(ids, id)
	}
	requireBoundaryIDs(t, manager, IDRange{Start: first, End: first}, first)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	const hook = "github.com/tikv/pd/pkg/keyspace/afterRemoveKeyspacesFromGroupBatch"
	require.NoError(t, failpoint.EnableCall(hook, cancel))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })
	_, err := manager.kgm.RemoveKeyspacesFromGroup(ctx, constant.DefaultKeyspaceGroupID, manager, pd.GetLeadership(), ids)
	require.ErrorIs(t, err, context.Canceled)
	requireBoundaryIDs(t, manager, IDRange{Start: first, End: first + maxKeyspaceRemovalBatchSize - 1})
	requireBoundaryIDs(t, manager, IDRange{Start: last, End: last}, last)

	const commitHook = "github.com/tikv/pd/pkg/storage/kv/beforeTxnCommit"
	switchLeader := sync.OnceFunc(func() {
		pd.Resign()
		campaignBoundaryTestTerm(t, manager, pd)
		require.True(t, pd.TryPromoteSelf())
	})
	require.NoError(t, failpoint.EnableCall(commitHook, func(ops []clientv3.Op) {
		for _, op := range ops {
			if op.IsDelete() && string(op.KeyBytes()) == keypath.KeyspaceMetaPath(last) {
				switchLeader()
			}
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(commitHook)) })
	_, err = manager.kgm.RemoveKeyspacesFromGroup(t.Context(), constant.DefaultKeyspaceGroupID, manager, pd.GetLeadership(), ids)
	require.ErrorIs(t, err, errs.ErrEtcdTxnConflict)
	requireBoundaryIDs(t, manager, IDRange{Start: last, End: last}, last)

	_, err = manager.kgm.RemoveKeyspacesFromGroup(t.Context(), constant.DefaultKeyspaceGroupID, manager, pd.GetLeadership(), ids)
	require.NoError(t, err)
	requireBoundaryIDs(t, manager, IDRange{Start: first, End: last})
}

func TestPDKeyspaceGroupMovePreservesCommitAcrossLeadershipChange(t *testing.T) {
	manager, pd, term := newBoundaryTestTerm(t)
	require.True(t, pd.TryPromoteSelf())
	const keyspaceID uint32 = 200
	require.NoError(t, manager.kgm.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{
		{ID: 1, UserKind: endpoint.Basic.String()},
	}))
	meta := boundaryTestMeta(keyspaceID, keyspacepb.KeyspaceState_ENABLED)
	meta.Config[UserKindKey] = endpoint.Basic.String()
	meta.Config[TSOKeyspaceGroupIDKey] = "0"
	_, err := manager.saveNewKeyspace(term, meta)
	require.NoError(t, err)
	require.NoError(t, manager.kgm.UpdateKeyspaceForGroup(endpoint.Basic, "0", keyspaceID, opAdd))
	r := IDRange{Start: keyspaceID, End: keyspaceID}
	requireBoundaryIDs(t, manager, r, keyspaceID)

	switched := false
	const hook = "github.com/tikv/pd/pkg/storage/kv/beforeTxnCommit"
	require.NoError(t, failpoint.EnableCall(hook, func(ops []clientv3.Op) {
		for _, op := range ops {
			if !op.IsPut() || string(op.KeyBytes()) != keypath.KeyspaceMetaPath(keyspaceID) {
				continue
			}
			target, err := manager.kgm.GetKeyspaceGroupByID(1)
			require.NoError(t, err)
			require.Contains(t, target.Keyspaces, keyspaceID, "membership must have committed before the metadata write")
			pd.Resign()
			campaignBoundaryTestTerm(t, manager, pd)
			require.True(t, pd.TryPromoteSelf())
			switched = true
			return
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })

	_, err = manager.UpdateKeyspaceConfig(meta.GetName(), []*Mutation{{Op: OpPut, Key: TSOKeyspaceGroupIDKey, Value: "1"}})
	require.True(t, switched)
	require.NoError(t, err)
	persisted, err := manager.LoadKeyspaceByID(keyspaceID)
	require.NoError(t, err)
	require.Equal(t, "1", persisted.GetConfig()[TSOKeyspaceGroupIDKey])
	requireBoundaryIDs(t, manager, r, keyspaceID)
}
