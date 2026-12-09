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

package handoff

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

func newTestStore(t *testing.T) (*Store, Lease, Lease) {
	t.Helper()
	_, client, cleanup := etcdutil.NewTestEtcdCluster(t, 1, nil)
	t.Cleanup(cleanup)
	keypath.SetClusterID(42)
	term := func(key, value string) Lease {
		address := value
		value += string([]byte{0xff, 0x80, 0x00})
		leadership := election.NewLeadership(client, key, address, address)
		require.NoError(t, leadership.Campaign(10, value))
		ctx, cancel := context.WithCancel(t.Context())
		go leadership.Keep(ctx)
		t.Cleanup(func() { cancel(); leadership.Reset() })
		lease, ok := CaptureLease(leadership, address)
		require.True(t, ok)
		return lease
	}
	return NewStore(client), term("/test/pd", "pd-address"), term("/test/tso", "tso-address")
}

func mustLoad(t *testing.T, store *Store) *Snapshot {
	t.Helper()
	state, err := store.Load(t.Context())
	require.NoError(t, err)
	require.NotNil(t, state)
	return state
}

func TestRoundTripWindowFencing(t *testing.T) {
	store, pd, tso := newTestStore(t)
	ctx := t.Context()
	require.NoError(t, store.Activate(ctx, Embedded, pd, pd))
	current := mustLoad(t, store)
	start, _, oldToken, err := store.ReserveWindow(ctx, current, Embedded, pd, time.Second)
	require.NoError(t, err)
	require.NoError(t, store.Begin(ctx, current, Independent, pd))
	draining := mustLoad(t, store)
	_, _, _, err = store.ReserveWindow(ctx, draining, Independent, tso, time.Second)
	require.ErrorIs(t, err, ErrPaused)
	require.ErrorIs(t, store.MarkReady(ctx, draining, Independent, tso), ErrPaused)
	wrong := pd
	wrong.Key = tso.Key
	require.ErrorIs(t, store.AcknowledgeFrozen(ctx, draining, wrong), ErrConflict)
	require.NoError(t, store.AcknowledgeFrozen(ctx, draining, pd))
	initializing := mustLoad(t, store)
	require.False(t, initializing.CanServe(Independent))
	next, upper, _, err := store.ReserveWindow(ctx, initializing, Independent, tso, time.Second)
	require.NoError(t, err)
	require.Greater(t, next.UnixMilli(), start.UnixMilli())
	require.Greater(t, uint64(next.UnixNano()), initializing.UpperBound)
	require.NoError(t, store.MarkReady(ctx, initializing, Independent, tso))

	observer := NewObserver(store)
	require.NoError(t, observer.Refresh(ctx))
	legacy := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(store.client), nil)
	windows := NewWindowStorage(legacy, store, observer)
	windows.SetToken(oldToken)
	require.ErrorIs(t, windows.SaveTimestamp(ctx, 0, upper.Add(time.Hour), nil), ErrPaused)
	require.ErrorIs(t, windows.DeleteTimestamp(ctx, 0), ErrPaused)

	current = mustLoad(t, store)
	require.NoError(t, store.Begin(ctx, current, Embedded, pd))
	require.NoError(t, store.AcknowledgeFrozen(ctx, mustLoad(t, store), tso))
	initializing = mustLoad(t, store)
	back, _, _, err := store.ReserveWindow(ctx, initializing, Embedded, pd, time.Second)
	require.NoError(t, err)
	require.Greater(t, back.UnixMilli(), upper.UnixMilli())
	require.NoError(t, store.MarkReady(ctx, initializing, Embedded, pd))
	require.Equal(t, uint64(3), mustLoad(t, store).Epoch)
}

func TestInitializationRecomputesAfterConcurrentWindowAdvance(t *testing.T) {
	store, pd, _ := newTestStore(t)
	ctx := t.Context()
	require.NoError(t, store.Activate(ctx, Embedded, pd, pd))
	current := mustLoad(t, store)
	newUpper := time.Now().Add(time.Minute)
	hook := "github.com/tikv/pd/pkg/tso/handoff/beforeReserveWindowCommit"
	require.NoError(t, failpoint.EnableCall(hook, func() {
		_, err := store.client.Put(ctx, keypath.TimestampPath(0), string(typeutil.Uint64ToBytes(uint64(newUpper.UnixNano()))))
		require.NoError(t, err)
	}))
	t.Cleanup(func() { _ = failpoint.Disable(hook) })
	_, _, _, err := store.ReserveWindow(ctx, current, Embedded, pd, time.Second)
	require.ErrorIs(t, err, ErrConflict)
	require.NoError(t, failpoint.Disable(hook))
	next, _, _, err := store.ReserveWindow(ctx, current, Embedded, pd, time.Second)
	require.NoError(t, err)
	require.Greater(t, next.UnixMilli(), newUpper.UnixMilli())
}

func TestLeaseABAAndExpiredSource(t *testing.T) {
	store, pd, tso := newTestStore(t)
	ctx := t.Context()
	require.NoError(t, store.Activate(ctx, Independent, tso, pd))
	current := mustLoad(t, store)
	_, _, _, err := store.ReserveWindow(ctx, current, Independent, tso, time.Second)
	require.NoError(t, err)
	require.NoError(t, store.Begin(ctx, current, Embedded, pd))
	current = mustLoad(t, store)
	require.ErrorIs(t, store.AcknowledgeExpired(ctx, current, pd, time.Now().Add(-time.Hour)), ErrPaused)
	_, err = store.client.Revoke(ctx, tso.ID)
	require.NoError(t, err)
	replacement, err := store.client.Grant(ctx, 10)
	require.NoError(t, err)
	_, err = store.client.Put(ctx, tso.Key, string(tso.Value), clientv3.WithLease(replacement.ID))
	require.NoError(t, err)
	require.ErrorIs(t, store.AcknowledgeFrozen(ctx, current, tso), ErrConflict)
	require.ErrorIs(t, store.AcknowledgeExpired(ctx, current, pd, time.Now()), ErrPaused)
	require.NoError(t, store.AcknowledgeExpired(ctx, current, pd, time.Now().Add(-time.Hour)))
}

func TestObserverFailsClosedAndPreservesStateOnReadError(t *testing.T) {
	store, pd, _ := newTestStore(t)
	observer := NewObserver(store)
	ctx := t.Context()
	require.NoError(t, observer.Refresh(ctx))
	require.False(t, observer.Enabled())
	require.NoError(t, store.Activate(ctx, Embedded, pd, pd))
	require.NoError(t, observer.Refresh(ctx))
	before := observer.Snapshot()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.Error(t, observer.Refresh(canceled))
	require.Equal(t, before, observer.Snapshot())
	require.True(t, observer.Enabled())
	_, err := store.client.Put(ctx, store.key, `{"version":999}`)
	require.NoError(t, err)
	require.ErrorIs(t, observer.Refresh(ctx), ErrUnsupported)
	require.Nil(t, observer.Snapshot())
	_, err = observer.WaitActive(ctx)
	require.ErrorIs(t, err, ErrUnsupported)
}

func TestObserverIgnoresDelayedReads(t *testing.T) {
	store, pd, _ := newTestStore(t)
	ctx := t.Context()
	require.NoError(t, store.Activate(ctx, Embedded, pd, pd))
	old, oldRevision, err := store.load(ctx)
	require.NoError(t, err)
	require.NoError(t, store.Begin(ctx, old, Independent, pd))
	current, revision, err := store.load(ctx)
	require.NoError(t, err)
	observer := NewObserver(store)
	require.NoError(t, observer.observe(current, revision, nil))
	require.NoError(t, observer.observe(old, oldRevision, nil))
	require.Equal(t, current, observer.Snapshot())
	require.NoError(t, observer.observe(nil, oldRevision, nil))
	require.Equal(t, current, observer.Snapshot())
	require.ErrorIs(t, observer.observe(nil, revision+1, nil), ErrUnsupported)
	require.Nil(t, observer.Snapshot())
	require.True(t, observer.Enabled())
}

func TestActivationRejectsNonDefaultGroupsAtomically(t *testing.T) {
	store, pd, _ := newTestStore(t)
	_, err := store.client.Put(t.Context(), keypath.KeyspaceGroupIDPath(1), "{}")
	require.NoError(t, err)
	require.ErrorIs(t, store.Activate(t.Context(), Embedded, pd, pd), ErrConflict)
	current, err := store.Load(t.Context())
	require.NoError(t, err)
	require.Nil(t, current)
}

func TestSafeProtocolBlocksGroupCreationAndSplit(t *testing.T) {
	store, pd, _ := newTestStore(t)
	ctx := t.Context()
	storage := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(store.client), nil)
	require.NoError(t, store.Activate(ctx, Embedded, pd, pd))
	require.Error(t, storage.RunInTxn(ctx, func(txn kv.Txn) error {
		return storage.SaveKeyspaceGroup(txn, &endpoint.KeyspaceGroup{ID: 1})
	}))
	require.Error(t, storage.RunInTxn(ctx, func(txn kv.Txn) error {
		return storage.SaveKeyspaceGroup(txn, &endpoint.KeyspaceGroup{ID: 0, SplitState: &endpoint.SplitState{SplitSource: 0}})
	}))
	require.NoError(t, storage.RunInTxn(ctx, func(txn kv.Txn) error {
		return storage.SaveKeyspaceGroup(txn, &endpoint.KeyspaceGroup{ID: 0})
	}))
}

func TestCapabilityBarrier(t *testing.T) {
	capability := Capability{Version: Version, APIMode: true}
	status := http.StatusOK
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(capability)
	}))
	defer server.Close()
	ctx := t.Context()
	_, err := Probe(ctx, server.Client(), server.URL, PDPath, "http", nil)
	require.NoError(t, err)
	status = http.StatusNotFound
	_, err = Probe(ctx, server.Client(), server.URL, PDPath, "http", nil)
	require.Error(t, err)
	status = http.StatusOK
	capability.APIMode = false
	_, err = Probe(ctx, server.Client(), server.URL, PDPath, "http", nil)
	require.ErrorIs(t, err, ErrUnsupported)
	capability.APIMode = true
	current := &Snapshot{Revision: 123}
	_, err = Probe(ctx, server.Client(), server.URL, PDPath, "http", current)
	require.ErrorIs(t, err, ErrPaused)
	capability.State = current
	_, err = Probe(ctx, server.Client(), server.URL, PDPath, "http", current)
	require.NoError(t, err)
}
