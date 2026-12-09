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

// Package handoff coordinates opt-in transfers between embedded and independent
// TSO allocators without changing their existing election or timestamp keys.
package handoff

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

// Version is the first supported safe handoff protocol version.
const Version = 1

// Provider identifies the implementation allowed to allocate timestamps.
type Provider string

const (
	// Embedded is the allocator in the PD leader.
	Embedded Provider = "pd"
	// Independent is the allocator in a TSO primary.
	Independent Provider = "tso"
)

// Phase identifies the durable handoff stage.
type Phase string

const (
	// Active permits the owner to serve timestamps.
	Active Phase = "active"
	// Draining withdraws the source's allocation permission.
	Draining Phase = "draining"
	// Initializing permits only the target to reserve its initial timestamp window.
	Initializing Phase = "initializing"
)

var (
	// ErrConflict means the handoff or leadership changed during an operation.
	ErrConflict = errors.New("tso handoff state or leadership changed")
	// ErrPaused means this allocator must wait or forward to the current owner.
	ErrPaused = errors.New("tso allocator is paused for handoff")
	// ErrUnsupported means the stored protocol cannot be interpreted safely.
	ErrUnsupported = errors.New("unsupported tso handoff protocol")
	// ErrOutcomeUnknown means an etcd mutation may have committed despite its RPC error.
	ErrOutcomeUnknown = errors.New("tso handoff write outcome is unknown")
)

// Lease identifies an exact existing PD leader or TSO primary term.
type Lease struct {
	Key     string           `json:"key"`
	Value   []byte           `json:"value"`
	ID      clientv3.LeaseID `json:"id"`
	TTL     int64            `json:"ttl"`
	Address string           `json:"address"`
}

// CaptureLease captures a live term, including its lease ID to prevent ABA.
func CaptureLease(leadership *election.Leadership, address string) (Lease, bool) {
	term, ok := leadership.CaptureTerm()
	if !ok || !leadership.Check() {
		return Lease{}, false
	}
	return Lease{
		Key: leadership.GetLeaderKey(), Value: []byte(term.LeaderValue()),
		ID: term.LeaseID(), TTL: leadership.GetLease().GetTimeoutSeconds(), Address: address,
	}, true
}

func (l Lease) comparisons() []clientv3.Cmp {
	return []clientv3.Cmp{
		clientv3.Compare(clientv3.Value(l.Key), "=", string(l.Value)),
		clientv3.Compare(clientv3.LeaseValue(l.Key), "=", l.ID),
	}
}

// State is stored separately from all legacy configuration and election data.
type State struct {
	Version int      `json:"version"`
	Epoch   uint64   `json:"epoch"`
	Phase   Phase    `json:"phase"`
	Owner   Provider `json:"owner"`
	Target  Provider `json:"target"`
	// Desired survives a fault fallback so the coordinator can restore TSO.
	Desired Provider `json:"desired"`
	Lease   Lease    `json:"lease"`
	// UpperBound is the final persisted physical-time bound after the source froze.
	UpperBound uint64 `json:"upper-bound,omitempty"`
}

func (s State) validate() error {
	if s.Version != Version || s.Epoch == 0 ||
		(s.Owner != Embedded && s.Owner != Independent) ||
		(s.Target != Embedded && s.Target != Independent) ||
		(s.Desired != Embedded && s.Desired != Independent) ||
		(s.Phase != Active && s.Phase != Draining && s.Phase != Initializing) ||
		s.Lease.Key == "" || s.Lease.ID == 0 || len(s.Lease.Value) == 0 || s.Lease.TTL <= 0 || s.Lease.Address == "" {
		return ErrUnsupported
	}
	if (s.Phase == Active) != (s.Owner == s.Target) {
		return ErrUnsupported
	}
	return nil
}

// Snapshot binds an immutable state to its etcd modification revision.
type Snapshot struct {
	State
	Revision int64 `json:"revision"`
}

// CanInitialize permits only the active owner or the acknowledged handoff target.
func (s *Snapshot) CanInitialize(provider Provider) bool {
	return s != nil && ((s.Phase == Active && s.Owner == provider) ||
		(s.Phase == Initializing && s.Target == provider))
}

// CanServe is stricter than CanInitialize: a preparing target never serves.
func (s *Snapshot) CanServe(provider Provider) bool {
	return s != nil && s.Phase == Active && s.Owner == provider
}

// Store reads and conditionally changes the opt-in protocol record.
type Store struct {
	client *clientv3.Client
	key    string
}

// NewStore uses a separate namespace so legacy mode cleanup cannot erase a handoff.
func NewStore(client *clientv3.Client) *Store {
	return &Store{client: client, key: keypath.TSOHandoffPath()}
}

// Load returns nil when the cluster still uses the legacy protocol.
func (s *Store) Load(ctx context.Context) (*Snapshot, error) {
	state, _, err := s.load(ctx)
	return state, err
}

func (s *Store) load(ctx context.Context) (*Snapshot, int64, error) {
	resp, err := s.client.Get(ctx, s.key)
	if err != nil {
		return nil, 0, err
	}
	if len(resp.Kvs) == 0 {
		return nil, resp.Header.Revision, nil
	}
	var state State
	if err := json.Unmarshal(resp.Kvs[0].Value, &state); err != nil {
		return nil, resp.Header.Revision, fmt.Errorf("decode tso handoff state: %w: %v", ErrUnsupported, err)
	}
	if err := state.validate(); err != nil {
		return nil, resp.Header.Revision, err
	}
	return &Snapshot{State: state, Revision: resp.Kvs[0].ModRevision}, resp.Header.Revision, nil
}

func (s *Store) write(ctx context.Context, expected *Snapshot, state State, conditions ...clientv3.Cmp) error {
	if err := state.validate(); err != nil {
		return err
	}
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	revision := int64(0)
	if expected != nil {
		revision = expected.Revision
	}
	conditions = append(conditions, clientv3.Compare(clientv3.ModRevision(s.key), "=", revision))
	resp, err := s.client.Txn(ctx).If(conditions...).Then(clientv3.OpPut(s.key, string(data))).Commit()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrOutcomeUnknown, err)
	}
	if !resp.Succeeded {
		return ErrConflict
	}
	return nil
}

// Activate adopts the existing owner; it does not restart or reset its allocator.
// The caller must first verify support on every PD member and registered TSO node.
func (s *Store) Activate(ctx context.Context, owner Provider, lease Lease, coordinator Lease) error {
	return s.ActivateDesired(ctx, owner, owner, lease, coordinator)
}

// ActivateDesired adopts the current issuer and persists the requested intent
// atomically, including when the desired TSO deployment is not present yet.
func (s *Store) ActivateDesired(ctx context.Context, owner, desired Provider, lease Lease, coordinator Lease) error {
	state := State{Version: Version, Epoch: 1, Phase: Active, Owner: owner, Target: owner, Desired: desired, Lease: lease}
	conditions := append(coordinator.comparisons(), lease.comparisons()...)
	group, err := s.client.Get(ctx, keypath.KeyspaceGroupIDPath(0))
	if err != nil {
		return err
	}
	groupRevision := int64(0)
	if len(group.Kvs) != 0 {
		var metadata endpoint.KeyspaceGroup
		if err := json.Unmarshal(group.Kvs[0].Value, &metadata); err != nil {
			return err
		}
		if metadata.IsSplitting() || metadata.IsMerging() {
			return ErrUnsupported
		}
		groupRevision = group.Kvs[0].ModRevision
	}
	conditions = append(conditions, clientv3.Compare(clientv3.ModRevision(keypath.KeyspaceGroupIDPath(0)), "=", groupRevision))
	if owner == Embedded {
		primary := keypath.ElectionPath(&keypath.MsParam{ServiceName: "tso", GroupID: 0})
		conditions = append(conditions, clientv3.Compare(clientv3.Version(primary), "=", 0))
	}
	// Range comparison makes concurrent non-default group creation conflict
	// atomically with activation, including a stale metadata leader's write.
	conditions = append(conditions, clientv3.Compare(clientv3.Version(keypath.KeyspaceGroupIDPath(1)), "=", 0).
		WithRange(clientv3.GetPrefixRangeEnd(keypath.KeyspaceGroupIDPrefix())))
	return s.write(ctx, nil, state, conditions...)
}

// Begin withdraws the source's permission before a target may initialize.
func (s *Store) Begin(ctx context.Context, current *Snapshot, target Provider, coordinator Lease) error {
	if current == nil || current.Phase != Active || current.Owner == target {
		return ErrConflict
	}
	next := current.State
	next.Epoch++
	next.Phase, next.Target, next.UpperBound = Draining, target, 0
	return s.write(ctx, current, next, coordinator.comparisons()...)
}

// SetDesired records an operator's intent without changing allocation authority.
func (s *Store) SetDesired(ctx context.Context, current *Snapshot, desired Provider, coordinator Lease) error {
	if current == nil || current.Phase != Active {
		return ErrConflict
	}
	next := current.State
	next.Desired = desired
	return s.write(ctx, current, next, coordinator.comparisons()...)
}

// AcknowledgeFrozen records the source's final bound under its captured term.
// All local allocations and window updates must finish before this call.
func (s *Store) AcknowledgeFrozen(ctx context.Context, current *Snapshot, source Lease) error {
	if current == nil || current.Phase != Draining || source.Key != current.Lease.Key || source.ID != current.Lease.ID || !bytes.Equal(source.Value, current.Lease.Value) {
		return ErrConflict
	}
	return s.acknowledge(ctx, current, source.comparisons())
}

func (s *Store) acknowledge(ctx context.Context, current *Snapshot, conditions []clientv3.Cmp) error {
	window, err := s.client.Get(ctx, keypath.TimestampPath(0))
	if err != nil {
		return err
	}
	if len(window.Kvs) == 0 {
		return ErrUnsupported
	}
	next := current.State
	next.Phase = Initializing
	windowRevision := int64(0)
	if len(window.Kvs) != 0 {
		windowRevision = window.Kvs[0].ModRevision
		next.UpperBound, err = typeutil.BytesToUint64(window.Kvs[0].Value)
		if err != nil {
			return err
		}
	}
	conditions = append(conditions, clientv3.Compare(clientv3.ModRevision(keypath.TimestampPath(0)), "=", windowRevision))
	return s.write(ctx, current, next, conditions...)
}

// AcknowledgeExpired is for an unreachable source. Absence from discovery is not
// sufficient: the old lease must be gone and a full local lease TTL must have
// elapsed since observing its loss, including after coordinator restarts.
func (s *Store) AcknowledgeExpired(ctx context.Context, current *Snapshot, coordinator Lease, observedLoss time.Time) error {
	if current == nil || current.Phase != Draining || observedLoss.IsZero() || time.Since(observedLoss) < time.Duration(current.Lease.TTL)*time.Second {
		return ErrPaused
	}
	ttl, err := s.client.TimeToLive(ctx, current.Lease.ID)
	if err != nil {
		return err
	}
	if ttl.TTL >= 0 {
		return ErrPaused
	}
	conditions := append(coordinator.comparisons(), clientv3.Compare(clientv3.LeaseValue(current.Lease.Key), "!=", current.Lease.ID))
	return s.acknowledge(ctx, current, conditions)
}

// MarkReady publishes only an allocator already initialized under this epoch.
func (s *Store) MarkReady(ctx context.Context, current *Snapshot, provider Provider, lease Lease) error {
	if !current.CanInitialize(provider) {
		return ErrPaused
	}
	next := current.State
	next.Phase, next.Owner, next.Target, next.Lease = Active, provider, provider, lease
	return s.write(ctx, current, next, lease.comparisons()...)
}

// LeaseAlive checks the exact recorded term, not just the existence of a leader.
func (s *Store) LeaseAlive(ctx context.Context, lease Lease) (bool, error) {
	resp, err := s.client.Get(ctx, lease.Key)
	if err != nil {
		return false, err
	}
	return len(resp.Kvs) == 1 && resp.Kvs[0].Lease == int64(lease.ID) && bytes.Equal(resp.Kvs[0].Value, lease.Value), nil
}

// Observer keeps allocation and routing checks local. Legacy request paths do
// not issue extra etcd reads; a missing record leaves their behavior unchanged.
type Observer struct {
	store         *Store
	current       atomic.Pointer[Snapshot]
	enabled       atomic.Bool
	mu            sync.Mutex
	changed       chan struct{}
	err           error
	watchRevision int64
}

// NewObserver creates an observer without starting a background goroutine.
func NewObserver(store *Store) *Observer {
	return &Observer{store: store, changed: make(chan struct{})}
}

// Snapshot returns the last completely validated state.
func (o *Observer) Snapshot() *Snapshot {
	return o.current.Load()
}

// Enabled also fails closed on an unknown persisted protocol.
func (o *Observer) Enabled() bool {
	return o.enabled.Load()
}

// RequireProtocol closes the local legacy gate after a confirmed activation or
// a write whose outcome is ambiguous because its RPC failed.
func (o *Observer) RequireProtocol() {
	o.enabled.Store(true)
}

// Refresh preserves the last known owner on read failure.
func (o *Observer) Refresh(ctx context.Context) error {
	state, revision, err := o.store.load(ctx)
	return o.observe(state, revision, err)
}

func (o *Observer) observe(state *Snapshot, revision int64, err error) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if revision != 0 && revision < o.watchRevision {
		return nil
	}
	if revision > o.watchRevision {
		o.watchRevision = revision
	}
	if err == nil && state == nil && o.enabled.Load() {
		err = ErrUnsupported
	}
	o.err = err
	if state != nil || errors.Is(err, ErrUnsupported) {
		o.enabled.Store(true)
	}
	if err != nil {
		if errors.Is(err, ErrUnsupported) {
			o.current.Store(nil)
		}
		close(o.changed)
		o.changed = make(chan struct{})
		return err
	}
	o.current.Store(state)
	close(o.changed)
	o.changed = make(chan struct{})
	return nil
}

// Run watches the record and reloads after compaction or a broken watch.
func (o *Observer) Run(ctx context.Context) {
	for ctx.Err() == nil {
		if err := o.Refresh(ctx); err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
				continue
			}
		}
		o.mu.Lock()
		revision := o.watchRevision
		o.mu.Unlock()
		watchCtx, cancel := context.WithCancel(ctx)
		watch := o.store.client.Watch(watchCtx, o.store.key, clientv3.WithRev(revision+1))
		for response := range watch {
			if response.Err() != nil || response.Canceled {
				break
			}
			if len(response.Events) > 0 {
				if err := o.Refresh(ctx); err != nil {
					break
				}
			}
		}
		cancel()
	}
}

// WaitActive holds requests during the handoff, bounded by the caller's deadline.
func (o *Observer) WaitActive(ctx context.Context) (*Snapshot, error) {
	for {
		o.mu.Lock()
		state, changed, err := o.current.Load(), o.changed, o.err
		o.mu.Unlock()
		if err != nil && errors.Is(err, ErrUnsupported) {
			return nil, err
		}
		if state != nil && state.Phase == Active {
			return state, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}
