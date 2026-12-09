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

package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/tsopb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/mcs/discovery"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/tso/handoff"
	"github.com/tikv/pd/pkg/utils/keypath"
)

type tsoHandoffController struct {
	mu       sync.Mutex // also serializes the legacy service check with activation
	server   *Server
	store    *handoff.Store
	observer *handoff.Observer
	router   *handoff.Router
	lostTerm clientv3.LeaseID
	lostAt   time.Time
	lastLog  time.Time
}

func newTSOHandoffController(s *Server) *tsoHandoffController {
	store := handoff.NewStore(s.electionClient)
	observer := handoff.NewObserver(store)
	return &tsoHandoffController{server: s, store: store, observer: observer, router: handoff.NewRouter(observer)}
}

// GetTSOHandoffCapability is node-local, including on PD followers.
func (s *Server) GetTSOHandoffCapability(ctx context.Context) (*handoff.Capability, error) {
	if s.tsoHandoff == nil {
		return nil, handoff.ErrPaused
	}
	if err := s.tsoHandoff.observer.Refresh(ctx); err != nil {
		return nil, err
	}
	if s.tsoAllocator != nil {
		s.tsoAllocator.ObserveHandoff()
	}
	return &handoff.Capability{
		Version: handoff.Version, APIMode: s.IsKeyspaceGroupEnabled(),
		Prepared: s.tsoAllocator != nil,
		Serving:  s.tsoAllocator != nil && s.tsoAllocator.IsInitialize() && s.tsoMember.IsServing(),
		State:    s.tsoHandoff.observer.Snapshot(),
	}, nil
}

// RequestTSOHandoff enables the protocol once and records the desired provider.
// It returns the durable state; the service check advances it asynchronously.
func (s *Server) RequestTSOHandoff(ctx context.Context, target handoff.Provider) (*handoff.Snapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if !s.IsKeyspaceGroupEnabled() || !s.member.IsServing() ||
		(target != handoff.Embedded && target != handoff.Independent) {
		return nil, fmt.Errorf("TSO handoff requires an API-mode PD leader and target pd or tso")
	}
	c := s.tsoHandoff
	c.mu.Lock()
	defer c.mu.Unlock()
	coordinator, ok := handoff.CaptureLease(s.member.GetLeadership(), strings.Split(s.cfg.AdvertiseClientUrls, ",")[0])
	if !ok {
		return nil, handoff.ErrConflict
	}
	current, err := c.store.Load(ctx)
	if err != nil {
		return nil, err
	}
	if current == nil {
		owner := handoff.Embedded
		if s.IsServiceIndependent(mcs.TSOServiceName) {
			owner = handoff.Independent
		}
		if err := c.preflight(ctx, nil, owner, true, true); err != nil {
			return nil, err
		}
		if target != owner {
			if err := c.preflight(ctx, nil, target, false, false); err != nil {
				return nil, err
			}
		}
		lease, err := c.readLease(ctx, owner)
		if err != nil {
			return nil, err
		}
		err = c.store.ActivateDesired(ctx, owner, target, lease, coordinator)
		if err == nil || errors.Is(err, handoff.ErrOutcomeUnknown) {
			c.observer.RequireProtocol()
		}
		if err != nil {
			return nil, err
		}
		current, err = c.store.Load(ctx)
		if err != nil {
			return nil, err
		}
	}
	if current.Phase != handoff.Active {
		if current.Desired == target {
			return current, nil
		}
		return nil, fmt.Errorf("TSO handoff epoch %d is still %s", current.Epoch, current.Phase)
	}
	if err := c.preflight(ctx, current, target, false, false); err != nil {
		return nil, err
	}
	if current.Desired != target {
		if err := c.store.SetDesired(ctx, current, target, coordinator); err != nil {
			return nil, err
		}
	}
	if err := c.observer.Refresh(ctx); err != nil {
		return nil, err
	}
	return c.observer.Snapshot(), nil
}

func (c *tsoHandoffController) preflight(ctx context.Context, current *handoff.Snapshot, target handoff.Provider, activating, requireTarget bool) error {
	s := c.server
	groups, err := s.storage.LoadKeyspaceGroups(0, 0)
	if err != nil {
		return err
	}
	for _, group := range groups {
		if group.ID != 0 || group.IsSplitting() || group.IsMerging() {
			return fmt.Errorf("TSO handoff v1 requires only the default keyspace group without split or merge")
		}
	}
	scheme := "http"
	if s.cfg.Security.CertPath != "" {
		scheme = "https"
	}
	members, err := s.GetMembers()
	if err != nil {
		return err
	}
	servingPD, servingTSO, preparedTSO := false, false, false
	for _, member := range members {
		if len(member.GetClientUrls()) == 0 {
			return handoff.ErrUnsupported
		}
		capability, err := handoff.Probe(ctx, s.httpClient, member.GetClientUrls()[0], handoff.PDPath, scheme, current)
		if err != nil {
			return fmt.Errorf("PD %s does not acknowledge TSO handoff: %w", member.GetName(), err)
		}
		servingPD = servingPD || capability.Serving
	}
	entries, err := discovery.GetMSMembers(mcs.TSOServiceName, s.client)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		capability, err := handoff.Probe(ctx, s.httpClient, entry.ServiceAddr, handoff.TSOPath, scheme, current)
		if err != nil {
			return fmt.Errorf("TSO %s does not acknowledge TSO handoff: %w", entry.ServiceAddr, err)
		}
		servingTSO = servingTSO || capability.Serving
		preparedTSO = preparedTSO || capability.Prepared
	}
	if activating && (servingPD == servingTSO || (target == handoff.Embedded) != servingPD) {
		return fmt.Errorf("cannot adopt TSO until exactly the current provider is serving")
	}
	if requireTarget && target == handoff.Independent && !preparedTSO {
		return fmt.Errorf("no prepared default-group TSO server")
	}
	return nil
}

func (c *tsoHandoffController) readLease(ctx context.Context, provider handoff.Provider) (handoff.Lease, error) {
	key := keypath.ElectionPath(nil)
	if provider == handoff.Independent {
		key = keypath.ElectionPath(&keypath.MsParam{ServiceName: mcs.TSOServiceName, GroupID: 0})
	}
	resp, err := c.server.electionClient.Get(ctx, key)
	if err != nil {
		return handoff.Lease{}, err
	}
	if len(resp.Kvs) != 1 || resp.Kvs[0].Lease == 0 {
		return handoff.Lease{}, handoff.ErrPaused
	}
	kv := resp.Kvs[0]
	lease := handoff.Lease{Key: key, Value: append([]byte(nil), kv.Value...), ID: clientv3.LeaseID(kv.Lease)}
	ttl, err := c.server.electionClient.TimeToLive(ctx, lease.ID)
	if err != nil {
		return handoff.Lease{}, err
	}
	lease.TTL = ttl.GrantedTTL
	var addresses []string
	if provider == handoff.Embedded {
		var member pdpb.Member
		if err := member.Unmarshal(kv.Value); err != nil {
			return handoff.Lease{}, err
		}
		addresses = member.GetClientUrls()
	} else {
		var participant tsopb.Participant
		if err := participant.Unmarshal(kv.Value); err != nil {
			return handoff.Lease{}, err
		}
		addresses = participant.GetListenUrls()
	}
	if len(addresses) == 0 || lease.TTL <= 0 {
		return handoff.Lease{}, handoff.ErrPaused
	}
	lease.Address = addresses[0]
	return lease, nil
}

// reconcile is called under mu by RaftCluster. Read failures never re-enter the
// discovery-driven legacy fallback after activation.
func (c *tsoHandoffController) reconcile() bool {
	if !c.observer.Enabled() {
		return false
	}
	ctx, cancel := context.WithTimeout(c.server.ctx, 2*time.Second)
	defer cancel()
	err := c.advance(ctx)
	if err != nil && time.Since(c.lastLog) >= 10*time.Second {
		log.Warn("TSO handoff is waiting", zap.Error(err))
		c.lastLog = time.Now()
	}
	return true
}

func (c *tsoHandoffController) advance(ctx context.Context) error {
	if err := c.observer.Refresh(ctx); err != nil {
		return err
	}
	current := c.observer.Snapshot()
	if current == nil {
		return handoff.ErrUnsupported
	}
	s := c.server
	coordinator, ok := handoff.CaptureLease(s.member.GetLeadership(), strings.Split(s.cfg.AdvertiseClientUrls, ",")[0])
	if !ok {
		return handoff.ErrConflict
	}
	if current.CanInitialize(handoff.Embedded) {
		token := s.tsoAllocator.HandoffToken()
		if token == nil || token.Epoch != current.Epoch || token.Lease.ID != coordinator.ID {
			if err := s.tsoAllocator.InitializeForHandoff(ctx); err != nil {
				return err
			}
			s.tsoMember.beginTerm(s.member.GetLeadership().GetLease())
		}
		if err := s.tsoAllocator.PublishHandoffReady(ctx); err != nil {
			return err
		}
	}
	if current.Phase == handoff.Draining {
		if current.Owner == handoff.Embedded && current.Lease.ID == coordinator.ID {
			s.tsoMember.endTerm()
			return s.tsoAllocator.FreezeForHandoff(ctx, current)
		}
		alive, err := c.store.LeaseAlive(ctx, current.Lease)
		if err != nil || alive {
			c.lostAt = time.Time{}
			return err
		}
		if c.lostTerm != current.Lease.ID || c.lostAt.IsZero() {
			c.lostTerm, c.lostAt = current.Lease.ID, time.Now()
		}
		return c.store.AcknowledgeExpired(ctx, current, coordinator, c.lostAt)
	}
	if current.Phase != handoff.Active {
		return nil
	}
	if current.Owner == handoff.Independent {
		s.tsoMember.endTerm()
		// A replacement TSO primary may initialize and publish its own term.
		// Only a positively absent election key starts fault fallback.
		resp, err := s.electionClient.Get(ctx, current.Lease.Key)
		if err != nil {
			return err
		}
		if len(resp.Kvs) == 0 {
			entries, err := discovery.GetMSMembers(mcs.TSOServiceName, s.client)
			if err != nil {
				return err
			}
			if len(entries) == 0 {
				return c.store.Begin(ctx, current, handoff.Embedded, coordinator)
			}
			// Preserve ordinary TSO primary election while replicas remain.
		}
	}
	if current.Desired != current.Owner {
		if err := c.preflight(ctx, current, current.Desired, false, true); err != nil {
			return err
		}
		return c.store.Begin(ctx, current, current.Desired, coordinator)
	}
	return nil
}
