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

package tso

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/tso/handoff"
)

type allocatorHandoff struct {
	mu       sync.RWMutex
	store    *handoff.Store
	observer *handoff.Observer
	storage  *handoff.WindowStorage
	provider handoff.Provider
	address  string
	observed atomic.Bool
}

// NewAllocatorWithHandoff installs optional handoff support before background
// loops start. Until activation, initialization and window writes stay legacy.
func NewAllocatorWithHandoff(ctx context.Context, groupID uint32, member member.Election, storage endpoint.TSOStorage,
	cfg Config, store *handoff.Store, observer *handoff.Observer, provider handoff.Provider, address string,
) *Allocator {
	if groupID != 0 {
		return NewAllocator(ctx, groupID, member, storage, cfg)
	}
	safeStorage := handoff.NewWindowStorage(storage, store, observer)
	safe := &allocatorHandoff{store: store, observer: observer, storage: safeStorage, provider: provider, address: address}
	return newAllocator(ctx, groupID, member, safeStorage, cfg, safe)
}

func (a *Allocator) safeHandoffEnabled() bool {
	return a.handoff != nil && a.handoff.observer.Enabled()
}

func (a *Allocator) canServeHandoff() bool {
	if !a.safeHandoffEnabled() {
		return true
	}
	current, token := a.handoff.observer.Snapshot(), a.handoff.storage.Token()
	return current.CanServe(a.handoff.provider) && token != nil &&
		current.Epoch == token.Epoch && current.Lease.ID == token.Lease.ID
}

// InitializeForHandoff serializes initialization with all safe window updates
// and allocations. The legacy Initialize implementation is unchanged.
func (a *Allocator) InitializeForHandoff(ctx context.Context) error {
	h := a.handoff
	if h == nil {
		return handoff.ErrPaused
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	a.timestampStateMu.Lock()
	defer a.timestampStateMu.Unlock()
	if a.ctx.Err() != nil {
		return a.notLeaderErr()
	}
	current, err := h.store.Load(ctx)
	if err != nil {
		return err
	}
	if !current.CanInitialize(h.provider) {
		return handoff.ErrPaused
	}
	lease, ok := handoff.CaptureLease(a.member.GetLeadership(), h.address)
	if !ok {
		return a.notLeaderErr()
	}
	if a.IsInitialize() && current.Phase == handoff.Active && current.Lease.ID == lease.ID {
		// Activation adopts a live owner without jumping its physical clock.
		h.storage.SetToken(&handoff.Token{Epoch: current.Epoch, Provider: h.provider, Lease: lease})
		return nil
	}
	next, upper, token, err := h.store.ReserveWindow(ctx, current, h.provider, lease, a.cfg.GetTSOSaveInterval())
	if err != nil {
		return err
	}
	a.timestampOracle.resetTimestamp()
	a.timestampOracle.lastSavedTime.Store(upper)
	a.timestampOracle.setTSOPhysical(next)
	h.storage.SetToken(token)
	a.timestampStateID++
	a.tsoAllocatorRoleGauge.Set(1)
	return nil
}

// PublishHandoffReady is called after the member's local serving gate opens.
func (a *Allocator) PublishHandoffReady(ctx context.Context) error {
	if !a.safeHandoffEnabled() {
		return nil
	}
	h := a.handoff
	h.mu.RLock()
	defer h.mu.RUnlock()
	token := h.storage.Token()
	if token == nil || !a.IsInitialize() || !a.member.IsServing() {
		return handoff.ErrPaused
	}
	current, err := h.store.Load(ctx)
	if err != nil {
		return err
	}
	if current == nil || current.Epoch != token.Epoch {
		return handoff.ErrConflict
	}
	if current.Phase == handoff.Active && current.Owner == h.provider && current.Lease.ID == token.Lease.ID {
		return nil
	}
	if err := h.store.MarkReady(ctx, current, h.provider, token.Lease); err != nil {
		return err
	}
	// Open the local protocol gate before the primary ticker checks readiness;
	// a delayed watch must not make a newly published primary resign itself.
	refreshCtx, cancel := context.WithTimeout(ctx, a.timestampOracle.getStorageTimeout())
	defer cancel()
	return h.observer.Refresh(refreshCtx)
}

// FreezeForHandoff drains allocations and window writes before acknowledging the
// final persisted bound. It does not resign the PD metadata leadership.
func (a *Allocator) FreezeForHandoff(ctx context.Context, current *handoff.Snapshot) error {
	h := a.handoff
	if h == nil || current == nil || current.Phase != handoff.Draining || current.Owner != h.provider {
		return handoff.ErrPaused
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	lease, ok := handoff.CaptureLease(a.member.GetLeadership(), h.address)
	if !ok || lease.ID != current.Lease.ID {
		return handoff.ErrConflict
	}
	a.timestampStateMu.Lock()
	a.resetAllocatorLocked(false)
	h.storage.SetToken(nil)
	a.timestampStateMu.Unlock()
	return h.store.AcknowledgeFrozen(ctx, current, lease)
}

// HandoffToken returns the captured epoch for readiness and recovery checks.
func (a *Allocator) HandoffToken() *handoff.Token {
	if a.handoff == nil {
		return nil
	}
	return a.handoff.storage.Token()
}

// ObserveHandoff waits for operations that entered before protocol activation.
// Capability acknowledgement must not overtake a legacy initialization or save.
func (a *Allocator) ObserveHandoff() {
	if a.handoff != nil && a.safeHandoffEnabled() && !a.handoff.observed.Load() {
		a.handoff.mu.Lock()
		a.handoff.observed.Store(true)
		a.handoff.mu.Unlock()
	}
}
