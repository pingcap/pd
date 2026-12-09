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
	"fmt"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

// Token binds an initialized allocator to one handoff epoch and leadership term.
type Token struct {
	Epoch    uint64
	Provider Provider
	Lease    Lease
}

// WindowStorage leaves legacy storage untouched until a protocol record exists.
// Safe allocators use captured terms instead of consulting a mutable leadership
// identity after initialization.
type WindowStorage struct {
	legacy   endpoint.TSOStorage
	store    *Store
	observer *Observer
	token    atomic.Pointer[Token]
}

// NewWindowStorage creates a wrapper for the default keyspace group only.
func NewWindowStorage(legacy endpoint.TSOStorage, store *Store, observer *Observer) *WindowStorage {
	return &WindowStorage{legacy: legacy, store: store, observer: observer}
}

// Token returns the allocator's captured authority, if any.
func (w *WindowStorage) Token() *Token { return w.token.Load() }

// SetToken installs authority only after initialization, or clears it on freeze.
func (w *WindowStorage) SetToken(token *Token) { w.token.Store(token) }

// LoadTimestamp preserves the existing timestamp encoding and legacy read path.
func (w *WindowStorage) LoadTimestamp(groupID uint32) (time.Time, error) {
	return w.legacy.LoadTimestamp(groupID)
}

// SaveTimestamp fences window updates only after safe handoff is activated.
func (w *WindowStorage) SaveTimestamp(ctx context.Context, groupID uint32, ts time.Time, leadership *election.Leadership) error {
	if !w.observer.Enabled() {
		return w.legacy.SaveTimestamp(ctx, groupID, ts, leadership)
	}
	token := w.token.Load()
	if token == nil || groupID != 0 {
		return ErrPaused
	}
	current, err := w.store.Load(ctx)
	if err != nil {
		return err
	}
	if current == nil || current.Epoch != token.Epoch || !current.CanInitialize(token.Provider) {
		return ErrPaused
	}
	_, revision, previous, err := w.store.loadWindow(ctx)
	if err != nil {
		return err
	}
	if !ts.After(previous) {
		return fmt.Errorf("timestamp window does not advance: %w", ErrConflict)
	}
	return w.store.saveWindow(ctx, current, token.Lease, revision, ts)
}

// DeleteTimestamp refuses to erase the bound while safe handoff is active.
func (w *WindowStorage) DeleteTimestamp(ctx context.Context, groupID uint32) error {
	if w.observer.Enabled() {
		return ErrPaused
	}
	return w.legacy.DeleteTimestamp(ctx, groupID)
}

func (s *Store) loadWindow(ctx context.Context) (string, int64, time.Time, error) {
	response, err := s.client.Get(ctx, keypath.TimestampPath(0))
	if err != nil {
		return "", 0, time.Time{}, err
	}
	if len(response.Kvs) == 0 {
		return "", 0, time.Time{}, nil
	}
	value := response.Kvs[0]
	previous, err := typeutil.ParseTimestamp(value.Value)
	return string(value.Value), value.ModRevision, previous, err
}

func (s *Store) saveWindow(ctx context.Context, current *Snapshot, lease Lease, windowRevision int64, upper time.Time) error {
	conditions := append(lease.comparisons(),
		clientv3.Compare(clientv3.ModRevision(s.key), "=", current.Revision),
		clientv3.Compare(clientv3.ModRevision(keypath.TimestampPath(0)), "=", windowRevision))
	value := string(typeutil.Uint64ToBytes(uint64(upper.UnixNano())))
	response, err := s.client.Txn(ctx).If(conditions...).Then(clientv3.OpPut(keypath.TimestampPath(0), value)).Commit()
	if err != nil {
		return err
	}
	if !response.Succeeded {
		return ErrConflict
	}
	return nil
}

// ReserveWindow reads and reserves a window under both the handoff revision and
// the exact leadership term. A conflict requires recomputing the starting time.
func (s *Store) ReserveWindow(ctx context.Context, current *Snapshot, provider Provider, lease Lease, saveInterval time.Duration) (time.Time, time.Time, *Token, error) {
	if !current.CanInitialize(provider) || saveInterval <= 0 {
		return time.Time{}, time.Time{}, nil, ErrPaused
	}
	_, revision, previous, err := s.loadWindow(ctx)
	if err != nil {
		return time.Time{}, time.Time{}, nil, err
	}
	next := time.Now()
	if !next.After(previous.Add(time.Millisecond)) {
		next = previous.Add(time.Millisecond)
	}
	upper := next.Add(saveInterval)
	failpoint.InjectCall("beforeReserveWindowCommit")
	if err := s.saveWindow(ctx, current, lease, revision, upper); err != nil {
		return time.Time{}, time.Time{}, nil, err
	}
	token := &Token{Epoch: current.Epoch, Provider: provider, Lease: lease}
	return next, upper, token, nil
}
