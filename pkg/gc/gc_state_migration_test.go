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
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/server/config"
)

func readLocalTxnSafePoint(t *testing.T, m *GCStateManager, id uint32) (uint64, int64) {
	t.Helper()
	rows, err := m.gcMetaStorage.LoadGCSafePointPairs(t.Context(), []uint32{id})
	require.NoError(t, err)
	require.NoError(t, rows[0].Err)
	return rows[0].TxnSafePoint, rows[0].TxnSafePointRevision
}

func TestGCMigrationNativeReadCosts(t *testing.T) {
	var cutoffReads, pairReads atomic.Int64
	opt := newGCStateManagerForTestOptions{
		useEnabledKeyspaceIndex: true,
		etcdClientCfgModifier: func(cfg *clientv3.Config) {
			cfg.DialOptions = append(cfg.DialOptions, grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				if r, ok := req.(*etcdserverpb.RangeRequest); ok && string(r.Key) == keypath.GCMigrationCutoffPath() {
					cutoffReads.Add(1)
				}
				if gcWarmupRead(req) != nil {
					pairReads.Add(1)
				}
				return invoke(ctx, method, req, reply, cc, opts...)
			}))
		},
	}
	opt.generateKeyspacesByCount(1)
	_, _, manager, clean, cancel := newGCStateManagerForTest(t, opt)
	t.Cleanup(clean)
	t.Cleanup(cancel)
	for range 2 {
		stop := manager.OnNodeBecomesLeader()
		t.Cleanup(stop)
		gcWarmupWait(t, manager.activeGeneration.Load().warmup.done)
		reads := pairReads.Load()
		// A cold load costs one batch read. Subsequent cache hits cost none.
		manager.gcStateCache.remove(1)
		for range 5 {
			_, err := manager.GetGCState(t.Context(), 1, true)
			require.NoError(t, err)
		}
		require.Equal(t, reads+1, pairReads.Load())
		stop()
	}
	require.EqualValues(t, 1, cutoffReads.Load())
}

func TestGCMigrationStartup(t *testing.T) {
	_, provider, native, clean, cancel := newGCStateManagerForTest(t, newGCStateManagerForTestOptions{useEnabledKeyspaceIndex: true})
	defer clean()
	defer cancel()
	ctx, client := t.Context(), native.etcdClient
	native.stopGCStateGeneration(native.activeGeneration.Load())
	canceled, cancelRead := context.WithCancel(ctx)
	cancelRead()
	_, err := LoadMigrationCutoff(canceled, client)
	require.Error(t, err)
	key := keypath.GCMigrationCutoffPath()
	_, err = client.Put(ctx, key, "unknown")
	require.NoError(t, err)
	_, err = LoadMigrationCutoff(ctx, client)
	require.ErrorContains(t, err, "invalid GC migration cutoff")
	// Rewriting the cutoff key violates its create-once contract even with a valid value.
	_, err = client.Put(ctx, key, "1")
	require.NoError(t, err)
	_, err = LoadMigrationCutoff(ctx, client)
	require.ErrorContains(t, err, "invalid GC migration cutoff")
	_, err = client.Delete(ctx, key)
	require.NoError(t, err)
	lease, err := client.Grant(ctx, 60)
	require.NoError(t, err)
	_, err = client.Put(ctx, key, "1", clientv3.WithLease(lease.ID))
	require.NoError(t, err)
	_, err = LoadMigrationCutoff(ctx, client)
	require.ErrorContains(t, err, "invalid GC migration cutoff")
	_, err = client.Delete(ctx, key)
	require.NoError(t, err)

	_, err = client.Put(ctx, keypath.TxnSafePointPath(2), "42")
	require.NoError(t, err)
	put, err := client.Put(ctx, key, "1")
	require.NoError(t, err)
	cutoff, err := LoadMigrationCutoff(ctx, client)
	require.NoError(t, err)
	require.Equal(t, put.Header.Revision, cutoff)
	upgraded := NewGCStateManager(provider, *native.getConfig(), native.keyspaceManager, native.metaServiceGroupManager, client, cutoff)
	defer upgraded.CloseBarrierMetrics()
	_, err = upgraded.GetGCState(ctx, 2, true)
	require.ErrorIs(t, err, errs.ErrNotLeader)
	stop := upgraded.OnNodeBecomesLeader()
	defer stop()
	state, err := upgraded.GetGCState(ctx, 2, true)
	require.NoError(t, err)
	require.EqualValues(t, 42, state.TxnSafePoint)
	_, revision := readLocalTxnSafePoint(t, upgraded, 2)
	require.Greater(t, revision, put.Header.Revision)
	stop()
	_, err = upgraded.GetGCState(ctx, 2, true)
	require.ErrorIs(t, err, errs.ErrNotLeader)
}

func TestGCMigrationSourceValues(t *testing.T) {
	const missing = "(missing)"
	cases := []struct {
		name, destination, source string
		gc                        uint64
		want, wantError           string
	}{
		{"target behind G", "10", "150", 120, "150", ""},
		{"equal", "150", "150", 150, "150", ""},
		{"empty scope", missing, missing, 0, "0", ""},
		{"source missing with target zero", "0", missing, 0, "0", ""},
		{"explicit source zero", missing, "0", 0, "0", ""},
		{"max uint64", missing, "18446744073709551615", 0, "18446744073709551615", ""},
		{"target ahead", "151", "150", 0, "151", ""},
		{"G between source and target", "160", "150", 155, "160", ""},
		{"G ahead of higher source", "100", "150", 151, "", "exceeds selected transaction safe point 150"},
		{"G ahead of higher target", "160", "150", 161, "", "exceeds selected transaction safe point 160"},
		{"target with missing source", "1", missing, 0, "1", ""},
		{"G with missing source", missing, missing, 1, "", "exceeds selected transaction safe point 0"},
		{"empty target", "", "100", 0, "", "empty transaction safe point"},
		{"malformed target", "bad", "100", 0, "", "invalid syntax"},
		{"empty source", "0", "", 0, "", "invalid transaction safe point"},
		{"overflowing source", missing, "18446744073709551616", 0, "", "invalid transaction safe point"},
	}
	ctx := context.Background()
	manager, dest, _, cutoff := newGCMigrationFixture(t, len(cases), func(dest, source *clientv3.Client) {
		for i, tc := range cases {
			id := uint32(i + 1)
			key := keypath.TxnSafePointPath(id)
			for client, value := range map[*clientv3.Client]string{source: tc.source, dest: tc.destination} {
				var err error
				if value == missing {
					_, err = client.Delete(ctx, key)
				} else {
					_, err = client.Put(ctx, key, value)
				}
				require.NoError(t, err)
			}
			_, err := dest.Put(ctx, keypath.GCSafePointPath(id), fmt.Sprintf(`{"safe_point":%d}`, tc.gc))
			require.NoError(t, err)
		}
	}, nil)
	generation := manager.activeGeneration.Load()
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id := uint32(i + 1)
			err := manager.ensureMigratedTxnSafePoint(ctx, generation, id)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
			} else {
				require.NoError(t, err)
			}
			resp, err := dest.Get(ctx, keypath.TxnSafePointPath(id))
			require.NoError(t, err)
			if tc.wantError == "" {
				require.Len(t, resp.Kvs, 1)
				require.Equal(t, tc.want, string(resp.Kvs[0].Value))
				require.Greater(t, resp.Kvs[0].ModRevision, cutoff)
			} else if tc.destination == missing {
				require.Empty(t, resp.Kvs)
			} else {
				require.Len(t, resp.Kvs, 1)
				require.Equal(t, tc.destination, string(resp.Kvs[0].Value))
				require.LessOrEqual(t, resp.Kvs[0].ModRevision, cutoff)
			}
		})
	}
}

func TestGCMigrationConcurrentTakeover(t *testing.T) {
	ctx := context.Background()
	manager, _, _, _ := newDefaultGCMigrationFixture(t, 2)
	generation := manager.activeGeneration.Load()
	const hook = "github.com/tikv/pd/pkg/gc/gcMigrationSourceLoaded"
	reached, resume := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	release := sync.OnceFunc(func() { close(resume) })
	require.NoError(t, failpoint.EnableCall(hook, func(id uint32) {
		if id == 1 && calls.Add(1) == 1 {
			close(reached)
			<-resume
		}
	}))
	defer func() { require.NoError(t, failpoint.Disable(hook)) }()
	defer release()

	start := func(ctx context.Context, id uint32) <-chan error {
		done := make(chan error, 1)
		go func() { done <- manager.ensureMigratedTxnSafePoint(ctx, generation, id) }()
		return done
	}
	wait := func(request string, done <-chan error) {
		t.Helper()
		select {
		case err := <-done:
			require.NoErrorf(t, err, "%s failed", request)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for %s", request)
		}
	}
	first := start(ctx, 1)
	gcWarmupWait(t, reached)
	// A competing first use can commit and advance T while this one holds a stale snapshot.
	wait("competing migration for keyspace 1", start(ctx, 1))
	wait("migration for keyspace 2", start(ctx, 2))
	_, err := manager.AdvanceTxnSafePoint(1, 350, time.Now())
	require.NoError(t, err)
	_, _, err = manager.AdvanceGCSafePoint(1, 240)
	require.NoError(t, err)
	_, advancedRevision := readLocalTxnSafePoint(t, manager, 1)
	release()
	wait("paused migration for keyspace 1", first)
	txn, rev := readLocalTxnSafePoint(t, manager, 1)
	require.EqualValues(t, 350, txn)
	require.Equal(t, advancedRevision, rev)
}

func TestGCMigrationBarrierReadCancellation(t *testing.T) {
	const id = uint32(1)
	for _, tc := range []struct {
		name    string
		matches func(any) bool
	}{
		{"revision read", func(req any) bool {
			key := keypath.GCStateRevisionPath()
			switch r := req.(type) {
			case *etcdserverpb.RangeRequest:
				return string(r.Key) == key
			case *etcdserverpb.TxnRequest:
				return len(r.Compare) == 0 && txnReadsKey(r, key)
			}
			return false
		}},
		{"migration commit", func(req any) bool {
			txn, ok := req.(*etcdserverpb.TxnRequest)
			return ok && len(txn.Compare) > 0 && slices.ContainsFunc(txn.Success, func(op *etcdserverpb.RequestOp) bool {
				return string(op.GetRequestPut().GetKey()) == keypath.TxnSafePointPath(id)
			})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var armed atomic.Bool
			var storageCtx context.Context
			entered := make(chan struct{})
			release := make(chan struct{})
			defer close(release)
			m, _, _, _ := newGCMigrationFixture(t, 1, nil, func(cfg *clientv3.Config) {
				cfg.DialOptions = append(cfg.DialOptions, grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
					if tc.matches(req) && armed.CompareAndSwap(true, false) {
						storageCtx = ctx
						close(entered)
						select {
						case <-ctx.Done():
							return ctx.Err()
						case <-release:
							return errors.New("test finished")
						}
					}
					return invoke(ctx, method, req, reply, cc, opts...)
				}))
			})
			armed.Store(true)
			read := func(ctx context.Context, scope uint32) <-chan error {
				done := make(chan error, 1)
				go func() {
					_, _, err := m.GetGCStateWithGlobalGCBarriers(ctx, scope, false)
					done <- err
				}()
				return done
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			caller := read(ctx, id)
			gcWarmupWait(t, entered)
			// The migration holds the manager write lock. Cancellation must also let
			// a barrier read on an independent scope acquire its read lock.
			other := read(t.Context(), constant.NullKeyspaceID)
			cancel()
			gcWarmupWait(t, storageCtx.Done())
			require.ErrorIs(t, storageCtx.Err(), context.Canceled)
			select {
			case err := <-caller:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(5 * time.Second):
				t.Fatal("canceled migration did not return")
			}
			select {
			case err := <-other:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("canceled migration did not release the manager lock")
			}
		})
	}
}

func TestGCMigrationFullBatchAmbiguousFinalCommit(t *testing.T) {
	const count = endpoint.MaxGCSafePointBatchSize
	ctx := t.Context()
	var loseReply atomic.Bool
	manager, dest, _, cutoff := newGCMigrationFixture(t, count, func(dest, _ *clientv3.Client) {
		_, err := dest.Put(ctx, keypath.TxnSafePointPath(1), "120")
		require.NoError(t, err)
	}, func(cfg *clientv3.Config) {
		cfg.DialOptions = append(cfg.DialOptions, grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			err := invoke(ctx, method, req, reply, cc, opts...)
			txn, ok := req.(*etcdserverpb.TxnRequest)
			response, _ := reply.(*etcdserverpb.TxnResponse)
			if err == nil && ok && response.GetSucceeded() && len(txn.Compare) > 0 && len(txn.Success) > 0 {
				if put := txn.Success[0].GetRequestPut(); put != nil && string(put.Key) == keypath.TxnSafePointPath(1) && loseReply.CompareAndSwap(true, false) {
					return errors.New("lost migration commit response")
				}
			}
			return err
		}))
	})
	core, logs := observer.New(zap.ErrorLevel)
	restore := log.ReplaceGlobals(zap.New(core), nil)
	defer restore()

	attempts := 0
	const hook = "github.com/tikv/pd/pkg/gc/gcMigrationSourceLoaded"
	require.NoError(t, failpoint.EnableCall(hook, func(firstID uint32) {
		if firstID != 1 {
			return
		}
		attempts++
		if attempts < 3 {
			// Force the first two comparisons to fail without advancing T.
			setKeyspaceConfigField(t, dest, 1, keyspace.MetaServiceGroupIDKey, "group1")
		}
	}))
	defer func() { require.NoError(t, failpoint.Disable(hook)) }()

	loseReply.Store(true)
	ids := make([]uint32, count)
	for i := range ids {
		ids[i] = uint32(i + 1)
	}
	result, err := manager.loadGCStateBatch(ctx, manager.activeGeneration.Load(), gcStateLoadCandidates(ids...))
	require.NoError(t, err)
	require.Empty(t, result.failed)
	require.ElementsMatch(t, ids, result.completed)
	require.Equal(t, 3, attempts)
	require.False(t, loseReply.Load())
	require.Empty(t, logs.FilterMessage("local transaction safe point exceeds migration source value").All())
	conflicts := logs.FilterMessage("local transaction safe point exceeds migration source value (commit outcome uncertain)").All()
	require.Len(t, conflicts, 1)
	require.Subset(t, conflicts[0].ContextMap(), map[string]any{
		"keyspace-id": uint32(1), "meta-service-group-id": "group1",
		"local-txn-safe-point": uint64(120), "frozen-txn-safe-point": uint64(101),
	})

	// All 60 writes landed in the same transaction, and none was repeated after the lost reply.
	var revision int64
	for _, id := range ids {
		resp, err := dest.Get(ctx, keypath.TxnSafePointPath(id))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		row := resp.Kvs[0]
		if id == 1 {
			require.Equal(t, "120", string(row.Value))
			require.EqualValues(t, 3, row.Version)
		} else {
			require.Equal(t, strconv.FormatUint(uint64(100+id), 10), string(row.Value))
			require.EqualValues(t, 2, row.Version)
		}
		if revision == 0 {
			revision = row.ModRevision
			require.Greater(t, revision, cutoff)
		}
		require.Equal(t, revision, row.ModRevision)
	}
}

func TestGCMigrationRetriesRemainingBatch(t *testing.T) {
	const count = endpoint.MaxGCSafePointBatchSize
	ctx := t.Context()
	manager, _, _, cutoff := newDefaultGCMigrationFixture(t, count)
	generation := manager.activeGeneration.Load()

	var competed bool
	var winnerRevision int64
	const hook = "github.com/tikv/pd/pkg/gc/gcMigrationSourceLoaded"
	require.NoError(t, failpoint.EnableCall(hook, func(firstID uint32) {
		if firstID == 1 && !competed {
			// The single-keyspace migration fires the same hook.
			competed = true
			require.NoError(t, manager.ensureMigratedTxnSafePoint(ctx, generation, 1))
			_, winnerRevision = readLocalTxnSafePoint(t, manager, 1)
		}
	}))
	defer func() { require.NoError(t, failpoint.Disable(hook)) }()

	ids := make([]uint32, count)
	for i := range ids {
		ids[i] = uint32(i + 1)
	}
	result, err := manager.loadGCStateBatch(ctx, generation, gcStateLoadCandidates(ids...))
	require.NoError(t, err)
	require.Empty(t, result.failed)
	require.ElementsMatch(t, ids, result.completed)
	require.Greater(t, winnerRevision, cutoff)

	pairs, err := manager.gcMetaStorage.LoadGCSafePointPairs(ctx, ids)
	require.NoError(t, err)
	require.Len(t, pairs, count)
	require.Equal(t, winnerRevision, pairs[0].TxnSafePointRevision)
	// The other 59 writes must share a single revision.
	batchRevision := pairs[1].TxnSafePointRevision
	require.Greater(t, batchRevision, winnerRevision)
	for _, pair := range pairs {
		require.NoError(t, pair.Err)
		require.Equal(t, uint64(100+pair.KeyspaceID), pair.TxnSafePoint)
	}
	for _, pair := range pairs[1:] {
		require.Equal(t, batchRevision, pair.TxnSafePointRevision)
	}
}

func TestGCMigrationBatchWithChangingRoute(t *testing.T) {
	ctx := t.Context()
	m, dest, _, cutoff := newGCMigrationFixture(t, 2, func(dest, _ *clientv3.Client) {
		for _, id := range []uint32{1, 2} {
			_, err := dest.Put(ctx, keypath.TxnSafePointPath(id), "120")
			require.NoError(t, err)
		}
	}, nil)
	core, logs := observer.New(zap.ErrorLevel)
	restore := log.ReplaceGlobals(zap.New(core), nil)
	defer restore()
	const hook = "github.com/tikv/pd/pkg/gc/gcMigrationSourceLoaded"
	routeChanges := 0
	require.NoError(t, failpoint.EnableCall(hook, func(firstID uint32) {
		if firstID == 1 && routeChanges < 3 {
			routeChanges++
			// Change the route revision after each source read until the batch gives up.
			setKeyspaceConfigField(t, dest, 1, keyspace.MetaServiceGroupIDKey, "group1")
		}
	}))
	defer func() { require.NoError(t, failpoint.Disable(hook)) }()

	result, err := m.loadGCStateBatch(t.Context(), m.activeGeneration.Load(), gcStateLoadCandidates(1, 2))
	require.NoError(t, err)
	require.Equal(t, 3, routeChanges)
	require.Empty(t, result.completed)
	for _, id := range []uint32{1, 2} {
		require.ErrorIs(t, result.failed[id], errs.ErrEtcdTxnConflict)
		value, rev := readLocalTxnSafePoint(t, m, id)
		require.EqualValues(t, 120, value)
		require.LessOrEqual(t, rev, cutoff)
	}
	require.Empty(t, logs.FilterMessage("local transaction safe point exceeds migration source value").All())
	require.Empty(t, logs.FilterMessage("local transaction safe point exceeds migration source value (commit outcome uncertain)").All())

	// Both fallbacks commit and report their values once the route stabilizes.
	result, err = m.loadGCStateBatch(t.Context(), m.activeGeneration.Load(), gcStateLoadCandidates(1, 2))
	require.NoError(t, err)
	require.Empty(t, result.failed)
	require.Equal(t, []uint32{1, 2}, result.completed)
	conflicts := logs.FilterMessage("local transaction safe point exceeds migration source value").All()
	require.Len(t, conflicts, 2)
	require.Equal(t, map[string]any{
		"keyspace-id": uint32(2), "meta-service-group-id": "group1",
		"local-txn-safe-point": uint64(120), "local-gc-safe-point": uint64(0),
		"frozen-txn-safe-point": uint64(102), "chosen-txn-safe-point": uint64(120),
	}, conflicts[1].ContextMap())
}

func TestGCMigrationSameBackend(t *testing.T) {
	ctx := t.Context()
	manager, dest, _, cutoff := newGCMigrationFixture(t, 3, func(dest, _ *clientv3.Client) {
		// Keyspaces 1 and 2 use the PD default. Keyspace 3 uses an explicit group on the same etcd.
		deleteKeyspaceConfigField(t, dest, 1, keyspace.MetaServiceGroupIDKey)
		setKeyspaceConfigField(t, dest, 2, keyspace.MetaServiceGroupIDKey, "")
	}, nil)
	groups := map[string]string{"group1": strings.Join(dest.Endpoints(), ",")}
	cfg, err := json.Marshal(&config.Config{Keyspace: config.KeyspaceConfig{MetaServiceGroups: groups}})
	require.NoError(t, err)
	require.NoError(t, manager.metaServiceGroupManager.UpdateGroupsSafely(ctx, groups, nil, func() error {
		_, err := dest.Put(ctx, keypath.ConfigPath(), string(cfg))
		return err
	}, nil))

	readRevision := func(id uint32) int64 {
		t.Helper()
		state, err := manager.GetGCState(ctx, id, true)
		require.NoError(t, err)
		require.EqualValues(t, 10, state.TxnSafePoint)
		_, revision := readLocalTxnSafePoint(t, manager, id)
		return revision
	}
	first := make(map[uint32]int64)
	for _, id := range []uint32{1, 2, 3} {
		first[id] = readRevision(id)
		require.Greater(t, first[id], cutoff)
	}

	// The next leader must serve the values without contacting the group or writing T again.
	require.NoError(t, manager.metaServiceGroupManager.Close())
	t.Cleanup(manager.OnNodeBecomesLeader())
	for id, revision := range first {
		require.Equal(t, revision, readRevision(id))
	}
}

func TestGCMigrationGroupConfigChangedBeforeCommit(t *testing.T) {
	ctx := t.Context()
	manager, dest, source, cutoff := newDefaultGCMigrationFixture(t, 1)
	watcher, err := manager.WatchGCStates(ctx, true)
	require.NoError(t, err)
	defer watcher.Close()

	// Pause after borrowing a group client and reading its frozen T, before
	// the migration has a chance to commit with that configuration revision.
	const hook = "github.com/tikv/pd/pkg/gc/gcMigrationSourceLoaded"
	reached, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	pause := sync.OnceFunc(func() {
		close(reached)
		<-resume
	})
	require.NoError(t, failpoint.EnableCall(hook, func(uint32) { pause() }))
	defer func() { require.NoError(t, failpoint.Disable(hook)) }()
	defer release()
	done := make(chan error, 1)
	go func() {
		_, err := manager.GetGCState(ctx, 1, true)
		done <- err
	}()
	gcWarmupWait(t, reached)

	// Route through an alias of the same backend. Simulate the interval
	// after config persistence but before this PD has reloaded its clients.
	aliases := map[string]string{"group1": strings.TrimPrefix(source.Endpoints()[0], "http://")}
	require.NotEqual(t, manager.metaServiceGroupManager.GetGroups()["group1"], aliases["group1"])
	cfg, err := json.Marshal(&config.Config{Keyspace: config.KeyspaceConfig{MetaServiceGroups: aliases}})
	require.NoError(t, err)
	_, err = dest.Put(ctx, keypath.ConfigPath(), string(cfg))
	require.NoError(t, err)
	release()
	require.ErrorIs(t, <-done, errs.ErrEtcdTxnConflict)
	value, revision := readLocalTxnSafePoint(t, manager, 1)
	require.EqualValues(t, 10, value)
	require.LessOrEqual(t, revision, cutoff)
	_, cached := manager.gcStateCache.load(1)
	require.False(t, cached)
	_, published, err := watcher.receiveOne(false)
	require.NoError(t, err)
	require.False(t, published)

	require.NoError(t, manager.metaServiceGroupManager.UpdateGroupsSafely(ctx, aliases, nil, func() error { return nil }, nil))
	state, err := manager.GetGCState(ctx, 1, true)
	require.NoError(t, err)
	require.EqualValues(t, 101, state.TxnSafePoint)
	_, revision = readLocalTxnSafePoint(t, manager, 1)
	require.Greater(t, revision, cutoff)

	// A confirmed scope also survives a cache miss with its source offline.
	require.NoError(t, manager.metaServiceGroupManager.Close())
	for range 2 {
		state, err = manager.GetGCState(ctx, 1, true)
		require.NoError(t, err)
		require.EqualValues(t, 101, state.TxnSafePoint)
		manager.gcStateCache.remove(1)
	}
}

func TestGCMigrationStaleScope(t *testing.T) {
	manager, dest, _, cutoff := newDefaultGCMigrationFixture(t, 2)
	ctx, generation := t.Context(), manager.activeGeneration.Load()
	// The loader's candidates came from an earlier snapshot. Seed the metadata
	// it will actually read without using the API to change an immutable GC mode.
	next := gcStateLoadCandidates(1, 2)
	setKeyspaceConfigField(t, dest, 1, keyspace.GCManagementType, keyspace.UnifiedGC)
	for _, state := range []keyspacepb.KeyspaceState{keyspacepb.KeyspaceState_DISABLED, keyspacepb.KeyspaceState_ARCHIVED, keyspacepb.KeyspaceState_TOMBSTONE} {
		_, err := manager.keyspaceManager.UpdateKeyspaceStateByID(2, state, time.Now().Unix())
		require.NoError(t, err)
	}
	result, err := manager.loadGCStateBatch(ctx, generation, next)
	require.NoError(t, err)
	require.Empty(t, result.completed)
	require.ErrorIs(t, result.failed[1], errs.ErrGCOnInvalidKeyspace)
	require.ErrorIs(t, result.failed[2], errs.ErrKeyspaceNotFound)
	for _, id := range []uint32{1, 2} {
		require.True(t, canSkipKeyspaceGCState(id, result.failed[id]))
		_, cached := manager.gcStateCache.load(id)
		require.False(t, cached)
		_, revision := readLocalTxnSafePoint(t, manager, id)
		require.LessOrEqual(t, revision, cutoff)
	}
}

func setKeyspaceConfigField(t *testing.T, dest *clientv3.Client, id uint32, field, value string) {
	t.Helper()
	updateStoredKeyspaceConfig(t, dest, id, func(keyspaceConfig map[string]string) {
		keyspaceConfig[field] = value
	})
}

func deleteKeyspaceConfigField(t *testing.T, dest *clientv3.Client, id uint32, field string) {
	t.Helper()
	updateStoredKeyspaceConfig(t, dest, id, func(keyspaceConfig map[string]string) {
		delete(keyspaceConfig, field)
	})
}

func updateStoredKeyspaceConfig(t *testing.T, dest *clientv3.Client, id uint32, update func(map[string]string)) {
	t.Helper()
	key := keypath.KeyspaceMetaPath(id)
	resp, err := dest.Get(t.Context(), key)
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1)
	var meta keyspacepb.KeyspaceMeta
	require.NoError(t, proto.Unmarshal(resp.Kvs[0].Value, &meta))
	update(meta.Config)
	data, err := proto.Marshal(&meta)
	require.NoError(t, err)
	_, err = dest.Put(t.Context(), key, string(data))
	require.NoError(t, err)
}

// Observe the actual KV RPCs issued by a group's etcd client.
type recordingTxnKV struct {
	etcdserverpb.KVClient
	requests   [][]string
	beforeRead func() error
}

func (c *recordingTxnKV) Txn(ctx context.Context, req *etcdserverpb.TxnRequest, opts ...grpc.CallOption) (*etcdserverpb.TxnResponse, error) {
	var keys []string
	for _, op := range req.Success {
		keys = append(keys, string(op.GetRequestRange().GetKey()))
	}
	c.requests = append(c.requests, keys)
	if c.beforeRead != nil {
		if err := c.beforeRead(); err != nil {
			return nil, err
		}
	}
	return c.KVClient.Txn(ctx, req, opts...)
}

func recordMigrationSourceGroups(t *testing.T, m *GCStateManager, dest, source *clientv3.Client) (group1, group2 *recordingTxnKV) {
	t.Helper()
	ctx := t.Context()
	groups := map[string]string{"group1": source.Endpoints()[0], "group2": dest.Endpoints()[0]}
	cfg, err := json.Marshal(&config.Config{Keyspace: config.KeyspaceConfig{MetaServiceGroups: groups}})
	require.NoError(t, err)
	require.NoError(t, m.metaServiceGroupManager.UpdateGroupsSafely(ctx, groups, nil, func() error {
		_, err := dest.Put(ctx, keypath.ConfigPath(), string(cfg))
		return err
	}, nil))
	record := func(group string) *recordingTxnKV {
		client, _, err := m.metaServiceGroupManager.GetEtcdClientWithConfigRevision(ctx, group)
		require.NoError(t, err)
		rpc := &recordingTxnKV{KVClient: etcdserverpb.NewKVClient(client.ActiveConnection())}
		client.KV = clientv3.NewKVFromKVClient(rpc, client)
		return rpc
	}
	return record("group1"), record("group2")
}

func TestGCMigrationWarmupGroupConcurrency(t *testing.T) {
	m, dest, source, _ := newGCMigrationFixture(t, 2, func(dest, _ *clientv3.Client) {
		setKeyspaceConfigField(t, dest, 2, keyspace.MetaServiceGroupIDKey, "group2")
	}, nil)

	group1, group2 := recordMigrationSourceGroups(t, m, dest, source)
	entered, resume := make(chan struct{}, 2), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	blockRead := func() error {
		entered <- struct{}{}
		<-resume
		return nil
	}
	group1.beforeRead, group2.beforeRead = blockRead, blockRead

	stop := startSingleWorkerWarmup(m)
	defer stop()
	defer unblock()
	gcWarmupWait(t, entered)
	select {
	case <-entered:
		t.Fatal("a second source read started while the only warmup worker was blocked")
	case <-time.After(100 * time.Millisecond):
	}
	unblock()
	gcWarmupWait(t, m.activeGeneration.Load().warmup.done)
	require.Equal(t, [][]string{{keypath.TxnSafePointPath(1)}}, group1.requests)
	require.Equal(t, [][]string{{keypath.TxnSafePointPath(2)}}, group2.requests)
}

func TestGCMigrationMixedLoadBatch(t *testing.T) {
	ctx := t.Context()
	var localReads [][]string
	var readsMu sync.Mutex
	m, dest, source, cutoff := newGCMigrationFixture(t, 8, func(dest, source *clientv3.Client) {
		// Keyspaces 1 and 2 use the second group. Keyspace 7 uses the PD default.
		setKeyspaceConfigField(t, dest, 1, keyspace.MetaServiceGroupIDKey, "group2")
		setKeyspaceConfigField(t, dest, 2, keyspace.MetaServiceGroupIDKey, "group2")
		deleteKeyspaceConfigField(t, dest, 7, keyspace.MetaServiceGroupIDKey)
		_, err := source.Put(ctx, keypath.TxnSafePointPath(5), "invalid")
		require.NoError(t, err)
	}, func(cfg *clientv3.Config) {
		cfg.DialOptions = append(cfg.DialOptions, grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			// The initial read starts at keyspace 1. Record subsequent snapshot reads for the healthy group.
			if txn, ok := req.(*etcdserverpb.TxnRequest); ok && len(txn.Compare) == 0 && len(txn.Success) > 0 {
				first := string(txn.Success[0].GetRequestRange().GetKey())
				if first == keypath.TxnSafePointPath(3) || first == keypath.TxnSafePointPath(4) {
					keys := make([]string, 0, len(txn.Success))
					for _, op := range txn.Success {
						keys = append(keys, string(op.GetRequestRange().GetKey()))
					}
					readsMu.Lock()
					localReads = append(localReads, keys)
					readsMu.Unlock()
				}
			}
			return invoke(ctx, method, req, reply, cc, opts...)
		}))
	})
	healthy, unavailable := recordMigrationSourceGroups(t, m, dest, source)
	// Advance G after the initial local snapshot, while the group read is in flight.
	healthy.beforeRead = func() error {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.gcMetaStorage.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
			return wb.SetGCSafePoint(8, 109)
		})
	}
	unavailable.beforeRead = func() error { return errors.New("group2 unavailable") }
	_, err := dest.Put(ctx, keypath.TxnSafePointPath(6), "106") // confirmed before this load
	require.NoError(t, err)
	result, err := m.loadGCStateBatch(ctx, m.activeGeneration.Load(), gcStateLoadCandidates(1, 2, 3, 4, 5, 6, 7, 8))
	require.NoError(t, err)
	readsMu.Lock()
	reads := localReads
	readsMu.Unlock()
	healthyKeys := []string{keypath.TxnSafePointPath(3), keypath.GCSafePointPath(3), keypath.TxnSafePointPath(4), keypath.GCSafePointPath(4)}
	require.Equal(t, [][]string{append(slices.Clone(healthyKeys), keypath.TxnSafePointPath(8), keypath.GCSafePointPath(8)), healthyKeys}, reads)
	require.ElementsMatch(t, []uint32{3, 4, 6, 7}, result.completed)
	require.Len(t, result.failed, 4)
	require.ErrorContains(t, result.failed[8], "GC safe point 109 exceeds selected transaction safe point 108")
	for _, id := range []uint32{1, 2, 5, 8} {
		require.Error(t, result.failed[id])
		_, rev := readLocalTxnSafePoint(t, m, id)
		require.LessOrEqual(t, rev, cutoff)
	}
	require.Equal(t, [][]string{{keypath.TxnSafePointPath(3), keypath.TxnSafePointPath(4), keypath.TxnSafePointPath(5), keypath.TxnSafePointPath(8)}}, healthy.requests)
	require.Equal(t, [][]string{{keypath.TxnSafePointPath(1), keypath.TxnSafePointPath(2)}}, unavailable.requests)
	for id, want := range map[uint32]uint64{3: 103, 4: 104, 6: 106, 7: 10} {
		value, rev := readLocalTxnSafePoint(t, m, id)
		require.Equal(t, want, value)
		require.Greater(t, rev, cutoff)
	}
}
