// Copyright 2020 TiKV Project Authors.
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
	"errors"
	"fmt"
	"runtime/trace"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	mcsutils "github.com/tikv/pd/pkg/mcs/utils"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/tso/handoff"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/logutil"
)

const (
	// maxUpdateTSORetryCount is the max retry count for updating TSO.
	// When encountering a network partition, manually retrying may help the next request succeed with the new endpoint according to https://github.com/etcd-io/etcd/issues/8711
	maxUpdateTSORetryCount = 3
	// Etcd client retry with `roundRobinQuorumBackoff` (https://github.com/etcd-io/etcd/blob/d62cdeee4863001b09e772ed013eb1342a1d0f89/client/v3/client.go#L488),
	// whose default interval is 25ms, so we sleep 50ms here. (https://github.com/etcd-io/etcd/blob/d62cdeee4863001b09e772ed013eb1342a1d0f89/client/v3/options.go#L53)
	updateTSORetryInterval = 50 * time.Millisecond
)

// Allocator is the global single point TSO allocator.
type Allocator struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	cfg Config
	// keyspaceGroupID is the keyspace group ID of the allocator.
	keyspaceGroupID uint32
	// for election use
	member          member.Election
	timestampOracle *timestampOracle
	// timestampStateMu serializes timestamp initialization and reset.
	// timestampStateID changes after each successful initialization and every reset,
	// so an UpdateTSO failure can only reset the state it started with.
	timestampStateMu sync.Mutex
	timestampStateID uint64
	handoff          *allocatorHandoff

	// observability
	tsoAllocatorRoleGauge prometheus.Gauge
	logFields             []zap.Field
}

// NewAllocator creates a new TSO allocator.
func NewAllocator(
	ctx context.Context,
	keyspaceGroupID uint32,
	member member.Election,
	storage endpoint.TSOStorage,
	cfg Config,
) *Allocator {
	return newAllocator(ctx, keyspaceGroupID, member, storage, cfg, nil)
}

func newAllocator(
	ctx context.Context,
	keyspaceGroupID uint32,
	member member.Election,
	storage endpoint.TSOStorage,
	cfg Config,
	safeHandoff *allocatorHandoff,
) *Allocator {
	ctx, cancel := context.WithCancel(ctx)
	keyspaceGroupIDStr := strconv.FormatUint(uint64(keyspaceGroupID), 10)
	a := &Allocator{
		ctx:             ctx,
		cancel:          cancel,
		cfg:             cfg,
		keyspaceGroupID: keyspaceGroupID,
		member:          member,
		handoff:         safeHandoff,
		timestampOracle: &timestampOracle{
			keyspaceGroupID:        keyspaceGroupID,
			member:                 member,
			storage:                storage,
			saveInterval:           cfg.GetTSOSaveInterval(),
			updatePhysicalInterval: cfg.GetTSOUpdatePhysicalInterval(),
			maxResetTSGap:          cfg.GetMaxResetTSGap,
			tsoMux:                 &tsoObject{},
			metrics:                newTSOMetrics(keyspaceGroupIDStr),
		},
		tsoAllocatorRoleGauge: tsoAllocatorRole.WithLabelValues(keyspaceGroupIDStr),
		logFields: []zap.Field{
			logutil.CondUint32("keyspace-group-id", keyspaceGroupID, keyspaceGroupID > 0),
			zap.String("name", member.Name()),
			zap.Uint64("id", member.ID()),
		},
	}

	a.wg.Add(1)
	go a.allocatorUpdater()

	return a
}

// allocatorUpdater is used to run the TSO Allocator updating daemon.
func (a *Allocator) allocatorUpdater() {
	defer logutil.LogPanic()
	defer a.wg.Done()

	tsTicker := time.NewTicker(a.cfg.GetTSOUpdatePhysicalInterval())
	failpoint.Inject("fastUpdatePhysicalInterval", func() {
		tsTicker.Reset(time.Millisecond)
	})
	defer tsTicker.Stop()

	log.Info("entering into allocator update loop", a.logFields...)
	for {
		select {
		case <-tsTicker.C:
			// Only try to update when the member is serving and the allocator is initialized.
			if !a.isServing() || !a.IsInitialize() {
				continue
			}
			stateIDBeforeUpdate := a.captureTimestampStateID()
			if err := a.UpdateTSO(); err != nil {
				a.handleTSOUpdateFailure(stateIDBeforeUpdate, err)
			}
		case <-a.ctx.Done():
			a.Reset(false)
			log.Info("exit the allocator update loop", a.logFields...)
			return
		}
	}
}

// Close is used to close the allocator and shutdown all the daemon loops.
// tso service call this function to shutdown the loop here, but pd manages its own loop.
func (a *Allocator) Close() {
	log.Info("closing the allocator", a.logFields...)
	a.cancel()
	a.wg.Wait()
	log.Info("closed the allocator", a.logFields...)
}

// Initialize will initialize the created TSO allocator.
func (a *Allocator) Initialize() error {
	if a.handoff != nil {
		a.handoff.mu.Lock()
		if a.safeHandoffEnabled() {
			a.handoff.mu.Unlock()
			ctx, cancel := context.WithTimeout(a.ctx, a.timestampOracle.getStorageTimeout())
			defer cancel()
			return a.InitializeForHandoff(ctx)
		}
		defer a.handoff.mu.Unlock()
	}
	a.timestampStateMu.Lock()
	defer a.timestampStateMu.Unlock()
	// Refuse to initialize once the allocator starts to close. An Initialize that has passed
	// this check finishes before the reset, which takes timestampStateMu after the context is
	// canceled, so the closing allocator still ends up reset.
	if a.ctx.Err() != nil {
		return a.notLeaderErr()
	}
	a.tsoAllocatorRoleGauge.Set(1)
	if err := a.timestampOracle.syncTimestamp(); err != nil {
		return err
	}
	a.timestampStateID++
	return nil
}

// IsInitialize is used to indicates whether this allocator is initialized.
func (a *Allocator) IsInitialize() bool {
	return a.timestampOracle.isInitialized()
}

// UpdateTSO is used to update the TSO in memory and the time window in etcd.
func (a *Allocator) UpdateTSO() (err error) {
	if a.handoff != nil {
		a.handoff.mu.RLock()
		defer a.handoff.mu.RUnlock()
		if !a.canServeHandoff() {
			return handoff.ErrPaused
		}
	}
	var overflowed bool
	for i := range maxUpdateTSORetryCount {
		overflowed, err = a.timestampOracle.updateTimestamp(intervalUpdate)
		if err == nil {
			return nil
		}
		log.Warn("try to update the tso but failed",
			zap.Int("retry-count", i),
			zap.Duration("retry-interval", updateTSORetryInterval),
			zap.Bool("overflowed", overflowed),
			errs.ZapError(err))
		time.Sleep(updateTSORetryInterval)
	}
	return err
}

func (a *Allocator) captureTimestampStateID() uint64 {
	a.timestampStateMu.Lock()
	defer a.timestampStateMu.Unlock()
	return a.timestampStateID
}

func (a *Allocator) handleTSOUpdateFailure(stateIDBeforeUpdate uint64, err error) {
	if a.safeHandoffEnabled() && (errors.Is(err, handoff.ErrPaused) || errors.Is(err, handoff.ErrConflict)) {
		return
	}
	a.timestampStateMu.Lock()
	defer a.timestampStateMu.Unlock()

	if stateIDBeforeUpdate != a.timestampStateID {
		log.Warn("ignored a stale allocator update failure because the timestamp state has changed",
			append(a.logFields, errs.ZapError(err))...)
		return
	}
	// Reset before logging, for the same reason the step-down branches in
	// campaignLeader do: the reset gives the leadership up, and on a stalled
	// volume the log below can block for an unbounded time, leaving a member
	// that no longer serves still answering as the primary.
	a.resetAllocatorLocked(true)
	log.Warn("failed to update allocator's timestamp, resetting the TSO allocator with leadership resignation",
		append(a.logFields, errs.ZapError(err))...)
}

// SetTSO sets the physical part with given TSO.
func (a *Allocator) SetTSO(tso uint64, ignoreSmaller, skipUpperBoundCheck bool) error {
	if a.handoff != nil {
		a.handoff.mu.RLock()
		defer a.handoff.mu.RUnlock()
		if !a.canServeHandoff() {
			return handoff.ErrPaused
		}
	}
	return a.timestampOracle.resetUserTimestamp(tso, ignoreSmaller, skipUpperBoundCheck)
}

// GenerateTSO is used to generate the given number of TSOs. Make sure you have initialized the TSO allocator before calling this method.
func (a *Allocator) GenerateTSO(ctx context.Context, count uint32) (pdpb.Timestamp, error) {
	defer trace.StartRegion(ctx, "Allocator.GenerateTSO").End()
	if a.handoff != nil {
		a.handoff.mu.RLock()
		defer a.handoff.mu.RUnlock()
		if !a.canServeHandoff() {
			return pdpb.Timestamp{}, handoff.ErrPaused
		}
	}
	// A closing allocator resets its timestamp before it resigns, so treat it as not serving
	// once it starts to close, and let the clients look for the new primary.
	if !a.isServing() || a.ctx.Err() != nil {
		return pdpb.Timestamp{}, a.notLeaderErr()
	}
	failpoint.InjectCall("afterGenerateTSOServingCheck")
	ts, err := a.timestampOracle.getTS(ctx, count)
	if a.safeHandoffEnabled() && !a.canServeHandoff() {
		return pdpb.Timestamp{}, handoff.ErrPaused
	}
	// The allocator may also start to close while generating the TSO.
	if err != nil && a.ctx.Err() != nil {
		return pdpb.Timestamp{}, a.notLeaderErr()
	}
	return ts, err
}

// notLeaderErr returns the leader-change error, which makes the clients look for the new primary.
func (a *Allocator) notLeaderErr() error {
	// "leader" is not suitable name, but we keep it for compatibility.
	a.getMetrics().notLeaderEvent.Inc()
	return errs.ErrGenerateTimestamp.FastGenByArgs(fmt.Sprintf("requested pd %s of cluster", errs.NotLeaderErr))
}

// Reset is used to reset the TSO allocator, it will also reset the leadership if the `resetLeadership` flag is true.
func (a *Allocator) Reset(resetLeadership bool) {
	if a.handoff != nil {
		a.handoff.mu.Lock()
		defer a.handoff.mu.Unlock()
		a.handoff.storage.SetToken(nil)
	}
	a.timestampStateMu.Lock()
	defer a.timestampStateMu.Unlock()
	a.resetAllocatorLocked(resetLeadership)
}

// resetAllocatorLocked resets the allocator. The caller must hold timestampStateMu.
func (a *Allocator) resetAllocatorLocked(resetLeadership bool) {
	// Resign first if it still has the leadership. (Only then - otherwise the
	// data race may occur because of the re-campaigning.) Resign clears the
	// in-memory identity before anything else it does, while resetTimestamp
	// below logs synchronously, so the other order leaves a blocked log sink
	// holding the identity up.
	if resetLeadership && a.isServing() {
		a.member.Resign()
	}
	a.timestampStateID++
	a.tsoAllocatorRoleGauge.Set(0)
	a.timestampOracle.resetTimestamp()
}

// The PD server will conduct its own leadership election independently of the TSO allocator,
// while the TSO service will manage its leadership election within the TSO allocator.
// This function is used to manually initiate the TSO allocator leadership election loop.
func (a *Allocator) startPrimaryElectionLoop() {
	a.wg.Add(1)
	go a.primaryElectionLoop()
}

// primaryElectionLoop is used to maintain the TSO primary election and TSO's
// running allocator. It is only used in microservice env.
func (a *Allocator) primaryElectionLoop() {
	defer logutil.LogPanic()
	defer a.wg.Done()

	for {
		select {
		case <-a.ctx.Done():
			log.Info("exit the tso primary election loop", a.logFields...)
			return
		default:
		}
		if a.safeHandoffEnabled() && !a.handoff.observer.Snapshot().CanInitialize(handoff.Independent) {
			select {
			case <-a.ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
				continue
			}
		}
		m := a.member.(*member.Participant)
		primary, checkAgain := m.CheckPrimary()
		if checkAgain {
			continue
		}
		if primary != nil {
			log.Info("start to watch the primary",
				append(a.logFields, zap.Stringer("tso-primary", primary))...)
			// Watch will keep looping and never return unless the primary has changed.
			primary.Watch(a.ctx)
			log.Info("the tso primary has changed, try to re-campaign a primary",
				append(a.logFields, zap.Stringer("old-tso-primary", primary))...)
		}

		// To make sure the expected primary(if existed) and new primary are on the same server.
		expectedPrimary, err := mcsutils.GetExpectedPrimaryFlag(a.member.Client(), &keypath.MsParam{
			ServiceName: constant.TSOServiceName,
			GroupID:     a.keyspaceGroupID,
		})
		if err != nil {
			// Do not campaign on a read failure: an empty flag would be treated as
			// "no transfer" and skip the affinity guard, so retry instead.
			log.Warn("failed to get expected primary flag, retry later", append(a.logFields, errs.ZapError(err))...)
			time.Sleep(200 * time.Millisecond)
			continue
		}
		// skip campaign the primary if the expected primary is not empty and not this member.
		// expected primary ONLY SET BY `{service}/primary/transfer` API.
		if len(expectedPrimary) > 0 && !m.IsExpectedPrimary(expectedPrimary) {
			log.Info("skip campaigning of tso primary and check later", append(a.logFields,
				zap.String("expected-primary-id", expectedPrimary),
				zap.String("cur-member-value", m.ParticipantString()))...)
			time.Sleep(200 * time.Millisecond)
			continue
		}

		a.campaignPrimary(expectedPrimary)
	}
}

// campaignPrimary campaigns the TSO primary for this keyspace group. expectedPrimary
// is the value of the expected primary flag observed before campaigning (empty when
// no transfer is in progress); it binds the campaign to the transfer target
// atomically and is cleaned up once this member wins.
func (a *Allocator) campaignPrimary(expectedPrimary string) {
	log.Info("start to campaign the primary", a.logFields...)
	lease := a.cfg.GetLease()
	msParam := &keypath.MsParam{
		ServiceName: constant.TSOServiceName,
		GroupID:     a.keyspaceGroupID,
	}
	m := a.member.(*member.Participant)
	var cmps []clientv3.Cmp
	if cmp := mcsutils.ExpectedPrimaryCmp(msParam, expectedPrimary); cmp != nil {
		cmps = append(cmps, *cmp)
	}
	if a.handoff != nil {
		current, err := a.handoff.store.Load(a.ctx)
		if err != nil {
			return
		}
		revision := int64(0)
		if current != nil {
			if !current.CanInitialize(handoff.Independent) {
				return
			}
			revision = current.Revision
		}
		cmps = append(cmps, clientv3.Compare(clientv3.ModRevision(keypath.TSOHandoffPath()), "=", revision))
	}
	if err := m.CampaignWithCmps(a.ctx, lease, cmps...); err != nil {
		if errors.Is(err, errs.ErrEtcdTxnConflict) {
			log.Info("campaign tso primary meets error due to txn conflict, another tso server may campaign successfully",
				a.logFields...)
		} else if errors.Is(err, errs.ErrCheckCampaign) {
			log.Info("campaign tso primary meets error due to pre-check campaign failed, the tso keyspace group may be in split",
				a.logFields...)
		} else {
			log.Error("campaign tso primary meets error due to etcd error", append(a.logFields, errs.ZapError(err))...)
		}
		return
	}

	// Start keepalive the leadership and enable TSO service.
	// TSO service is strictly enabled/disabled by the leader lease for 2 reasons:
	//   1. lease based approach is not affected by thread pause, slow runtime schedule, etc.
	//   2. load region could be slow. Based on lease we can recover TSO service faster.
	ctx, cancel := context.WithCancel(a.ctx)
	var resetPrimaryOnce sync.Once
	defer resetPrimaryOnce.Do(func() {
		cancel()
		a.member.Resign()
	})

	// maintain the leadership, after this, TSO can be service.
	a.member.GetLeadership().Keep(ctx)
	log.Info("campaign tso primary ok", a.logFields...)

	// We have won the campaign, so the expected primary flag (if any) has served its
	// purpose as the affinity guard. Delete it so steady state is clean and a later
	// failure re-elects immediately instead of waiting for the flag's TTL.
	mcsutils.DeleteExpectedPrimaryFlag(a.member.Client(), msParam, expectedPrimary)

	log.Info("initializing the tso allocator")
	if err := a.Initialize(); err != nil {
		log.Error("failed to initialize the tso allocator", append(a.logFields, errs.ZapError(err))...)
		return
	}
	defer func() {
		// Primary will be reset in `resetPrimaryOnce` later.
		a.Reset(false)
	}()

	// The ready log is written before the promotion for the same reason as in
	// campaignLeader: between the promotion and the loop below nothing checks
	// the lease, so nothing that can block may sit there.
	log.Info("tso primary is ready to serve", a.logFields...)
	a.member.PromoteSelf()
	if err := a.PublishHandoffReady(ctx); err != nil {
		log.Warn("failed to publish tso handoff readiness", append(a.logFields, errs.ZapError(err))...)
		return
	}

	tsoLabel := fmt.Sprintf("TSO Service Group %d", a.keyspaceGroupID)
	member.ServiceMemberGauge.WithLabelValues(tsoLabel).Set(1)
	// A named function rather than an inline defer because the step-down branch
	// below calls it before it logs; see the comment there.
	resetPrimary := func() {
		cancel()
		a.member.Resign()
		member.ServiceMemberGauge.WithLabelValues(tsoLabel).Set(0)
	}
	defer resetPrimaryOnce.Do(resetPrimary)

	primaryTicker := time.NewTicker(constant.PrimaryTickInterval)
	defer primaryTicker.Stop()

	for {
		select {
		case <-primaryTicker.C:
			if a.safeHandoffEnabled() {
				current := a.handoff.observer.Snapshot()
				if current.CanServe(handoff.Independent) && a.HandoffToken() == nil {
					adoptCtx, adoptCancel := context.WithTimeout(ctx, a.timestampOracle.getStorageTimeout())
					err := a.InitializeForHandoff(adoptCtx)
					adoptCancel()
					if err != nil {
						return
					}
				}
				if current != nil && current.Phase == handoff.Draining && current.Owner == handoff.Independent {
					freezeCtx, freezeCancel := context.WithTimeout(ctx, a.timestampOracle.getStorageTimeout())
					err := a.FreezeForHandoff(freezeCtx, current)
					freezeCancel()
					if err != nil {
						log.Warn("failed to acknowledge frozen tso allocator", append(a.logFields, errs.ZapError(err))...)
					}
					return
				}
				if !a.canServeHandoff() {
					return
				}
			}
			// Step down once the leader lease is gone. This covers both lease
			// expiration and a `{service}/primary/transfer` API call, which resigns
			// this primary by revoking its leader lease.
			if !a.isServing() {
				// Resign before logging, not in the deferred reset below. The
				// log can block for an unbounded time on a stalled volume, and
				// GetPrimaryAddr reports this member through GetServingUrls
				// without consulting isServing, so a primary that is still
				// waiting on that log would keep being handed out.
				resetPrimaryOnce.Do(resetPrimary)
				log.Info("no longer a primary because lease has expired or transferred, the tso primary will step down", a.logFields...)
				return
			}
		case <-ctx.Done():
			// Server is closed. A shutdown log can block just as long as a
			// step-down log, so the resign comes first here too.
			resetPrimaryOnce.Do(resetPrimary)
			log.Info("exit primary campaign", a.logFields...)
			return
		}
	}
}

// GetPrimaryAddr returns the address of primary in the election group.
func (a *Allocator) GetPrimaryAddr() string {
	if a == nil || a.member == nil {
		return ""
	}
	primaryAddrs := a.member.GetServingUrls()
	if len(primaryAddrs) < 1 {
		return ""
	}
	return primaryAddrs[0]
}

// GetMember returns the member of the allocator.
func (a *Allocator) GetMember() member.Election {
	return a.member
}

// isServing returns whether the member is serving or not.
// For PD, whether the member is the leader.
// For microservices, whether the participant is the primary.
func (a *Allocator) isServing() bool {
	if a == nil || a.member == nil {
		return false
	}
	return a.member.IsServing()
}

func (a *Allocator) isPrimaryElected() bool {
	if a == nil || a.member == nil {
		return false
	}
	return a.member.(*member.Participant).IsPrimaryElected()
}

func (a *Allocator) getMetrics() *tsoMetrics {
	return a.timestampOracle.metrics
}
