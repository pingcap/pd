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

package affinity

import (
	"context"
	"errors"
	"slices"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/utils/logutil"
)

const (
	maxTargetBatchSize        = 128
	maxPendingTargetsPerGroup = 16
)

type observedTarget struct {
	target       GroupTarget
	groupInfoPtr *runtimeGroupInfo
	affinityVer  uint64
	localOnly    bool // recover the stored target without sending a write
}

type targetProposalState uint8

const (
	targetSending targetProposalState = iota
	targetAwaitingWatch
	targetRetryable
)

type targetProposal struct {
	observedTarget
	state targetProposalState
	retry bool
}

// startTargetProposal marks an in-flight target under the Manager write lock.
func startTargetProposal(obs observedTarget) *targetProposal {
	proposal := &targetProposal{observedTarget: obs}
	obs.groupInfoPtr.awaitingTarget = proposal
	return proposal
}

// finishTargetProposals reconciles live proposals under metaMutex and the Manager write lock.
func (m *Manager) finishTargetProposals(batch []*targetProposal, result GroupTargetsResponse, err error, now time.Time) {
	notReady := errors.Is(err, ErrTargetWriterNotReady)
	rejected := errors.Is(err, ErrTargetWriteRejected)
	for _, proposal := range batch {
		id := proposal.target.Expected.ID
		group := m.groups[id]
		if group != proposal.groupInfoPtr || group.awaitingTarget != proposal {
			continue
		}
		group.lastSentTarget = &proposal.observedTarget
		group.lastSentPolicyMismatch = slices.Contains(result.PolicyMismatchGroupIDs, id)
		if !group.lastSentPolicyMismatch {
			group.targetSendAfter = now.Add(time.Second)
		}
		switch {
		case group.modRevision > 0 && result.WrittenRevisions[id] == group.modRevision:
			// PD confirmed an idempotent request, so there is no new watch event.
			m.confirmUnchangedTargetLocked(group)
		case slices.Contains(result.WrittenGroupIDs, id), slices.Contains(result.StaleGroupIDs, id):
			proposal.state = targetAwaitingWatch
		case err == nil, group.lastSentPolicyMismatch, rejected, notReady && !proposal.retry:
			group.awaitingTarget = nil
			m.restoreHealthyTargetLocked(group, false)
		default:
			proposal.state = targetRetryable
			m.queueTargetGroup(id, m.pendingTargets[id])
		}
	}
}

// matches checks the observation against the current group under Manager.RWMutex.
func (obs *observedTarget) matches(group *runtimeGroupInfo) bool {
	// A recreated group can reuse the same creation timestamp and affinity version.
	// A same-peers write can advance the revision without changing the affinity version.
	return group != nil && group == obs.groupInfoPtr && group.AffinityVer == obs.affinityVer &&
		group.modRevision == obs.target.ExpectedModRevision && !group.rangeConflict
}

func (obs *observedTarget) sameCandidate(other observedTarget) bool {
	return obs.groupInfoPtr == other.groupInfoPtr && obs.affinityVer == other.affinityVer &&
		obs.target.ExpectedModRevision == other.target.ExpectedModRevision &&
		obs.target.LeaderStoreID == other.target.LeaderStoreID &&
		slices.Equal(obs.target.VoterStoreIDs, other.target.VoterStoreIDs)
}

// recoverLocalObservedTarget gives earlier candidates a chance to win before
// restoring the stored target. Caller holds metaMutex.
func (m *Manager) recoverLocalObservedTarget(obs *observedTarget) {
	id := obs.target.Expected.ID
	queued := m.pendingTargets[id]
	m.RLock()
	group := m.groups[id]
	if !obs.matches(group) || (group.awaitingTarget != nil && group.awaitingTarget.state == targetAwaitingWatch) {
		m.RUnlock()
		return
	}
	if len(queued) > 0 && (!queued[0].matches(group) || group.lastSentPolicyMismatch) {
		queued = nil
	}
	active := len(queued) > 0 || group.awaitingTarget != nil
	m.RUnlock()
	if active {
		if !slices.ContainsFunc(queued, obs.sameCandidate) {
			// Reserve room for this observation even if the HTTP queue is full.
			m.queueTargetGroup(id, append(queued, *obs))
		}
		return
	}
	m.applyLocalObservedTarget(obs)
}

// sendObservedTarget queues distinct current candidates in observation order.
// A full queue keeps its existing candidates.
// Caller holds metaMutex.
func (m *Manager) sendObservedTarget(obs observedTarget) {
	id := obs.target.Expected.ID
	queued := m.pendingTargets[id]
	m.RLock()
	group := m.groups[id]
	current := obs.matches(group) && !group.lastSentPolicyMismatch
	if current && group.awaitingTarget != nil {
		proposal := group.awaitingTarget
		current = proposal.state != targetAwaitingWatch && !obs.sameCandidate(proposal.observedTarget)
	}
	// A group's queued candidates all share the same instance, version, and revision.
	staleQueue := len(queued) > 0 && !queued[0].matches(group)
	m.RUnlock()
	now := time.Now()
	if !current || m.ctx.Err() != nil || now.Before(m.targetWriteRetryAt) {
		return
	}

	if staleQueue {
		// Keep the ID's position while replacing the obsolete queue.
		m.pendingTargets[id] = nil
		queued = nil
	}
	if lastSent := group.lastSentTarget; now.Before(group.targetSendAfter) && lastSent != nil && obs.sameCandidate(*lastSent) {
		return
	}
	if slices.ContainsFunc(queued, obs.sameCandidate) || len(queued) >= maxPendingTargetsPerGroup {
		return
	}
	m.queueTargetGroup(id, append(queued, obs))
}

// queueTargetGroup indexes observations or a retry and wakes the sender under metaMutex.
func (m *Manager) queueTargetGroup(id string, queued []observedTarget) {
	if _, indexed := m.pendingTargets[id]; !indexed {
		m.pendingTargetIDs = append(m.pendingTargetIDs, id)
	}
	if m.pendingTargets == nil {
		m.pendingTargets = make(map[string][]observedTarget)
	}
	m.pendingTargets[id] = queued
	if !m.targetDrainRunning {
		m.targetDrainRunning = true
		go m.drainObservedTargets()
	} else if m.targetDrainWake != nil {
		close(m.targetDrainWake)
		m.targetDrainWake = nil
	}
}

// popObservedTargets considers candidates in observation order, recovering
// stored targets locally as soon as they reach the front of their queue. It
// takes at most one HTTP candidate per group and returns the next cooldown deadline.
// Caller holds metaMutex.
func (m *Manager) popObservedTargets(now time.Time) ([]*targetProposal, time.Time) {
	batch := make([]*targetProposal, 0, min(maxTargetBatchSize, len(m.pendingTargetIDs)))
	var retryAt time.Time
	m.Lock()
	defer m.Unlock()
	for remaining := len(m.pendingTargetIDs); remaining > 0 && len(batch) < maxTargetBatchSize; remaining-- {
		id := m.pendingTargetIDs[0]
		m.pendingTargetIDs[0] = ""
		m.pendingTargetIDs = m.pendingTargetIDs[1:]
		queued := m.pendingTargets[id]
		group := m.groups[id]
		retry := group != nil && group.awaitingTarget != nil && group.awaitingTarget.state == targetRetryable
		coolingDown := group != nil && now.Before(group.targetSendAfter)
		for !retry && len(queued) > 0 {
			obs := queued[0]
			switch {
			case !obs.matches(group) || group.lastSentPolicyMismatch || group.awaitingTarget != nil:
				queued = nil
			case obs.localOnly:
				m.applyLocalObservedTargetLocked(&obs)
				queued = slices.Delete(queued, 0, 1)
				continue
			case group.IsAvailable() && group.hasTarget(),
				m.checkHasUnavailableStoreLocked(obs.target.LeaderStoreID, obs.target.VoterStoreIDs) != nil:
				queued = slices.Delete(queued, 0, 1)
				continue
			case !coolingDown:
				batch = append(batch, startTargetProposal(obs))
				queued = slices.Delete(queued, 0, 1)
			}
			break
		}
		if retry && !coolingDown {
			// Recheck the original CAS until a newer watch revision clears the proposal.
			proposal := group.awaitingTarget
			proposal.state = targetSending
			proposal.retry = true
			batch = append(batch, proposal)
			retry = false
		}
		if !retry && len(queued) == 0 {
			delete(m.pendingTargets, id)
		} else {
			m.pendingTargets[id] = queued
			m.pendingTargetIDs = append(m.pendingTargetIDs, id)
			if coolingDown && (retryAt.IsZero() || group.targetSendAfter.Before(retryAt)) {
				retryAt = group.targetSendAfter
			}
		}
	}
	if len(m.pendingTargetIDs) == 0 {
		m.pendingTargetIDs = nil
	}
	return batch, retryAt
}

func unconfirmedTargetWrites(targets []GroupTarget, response GroupTargetsResponse, ignorePolicyMismatch bool) (count int, sample string) {
	for _, target := range targets {
		id := target.Expected.ID
		if slices.Contains(response.WrittenGroupIDs, id) || slices.Contains(response.StaleGroupIDs, id) ||
			(ignorePolicyMismatch && slices.Contains(response.PolicyMismatchGroupIDs, id)) {
			continue
		}
		if count == 0 {
			sample = id
		}
		count++
	}
	return count, sample
}

func (m *Manager) drainObservedTargets() {
	defer logutil.LogPanic()
	for {
		m.metaMutex.Lock()
		m.targetDrainWake = nil
		now := time.Now()
		if m.ctx.Err() != nil {
			clear(m.pendingTargets)
			m.pendingTargetIDs = nil
			m.targetDrainRunning = false
			m.metaMutex.Unlock()
			return
		}
		var batch []*targetProposal
		retryAt := m.targetWriteRetryAt
		if len(m.pendingTargetIDs) == 0 || !now.Before(retryAt) {
			batch, retryAt = m.popObservedTargets(now)
		}
		if len(batch) == 0 {
			if retryAt.IsZero() {
				m.targetDrainRunning = false
				m.metaMutex.Unlock()
				return
			}
			wake := make(chan struct{})
			m.targetDrainWake = wake
			m.metaMutex.Unlock()
			timer := time.NewTimer(time.Until(retryAt))
			select {
			case <-m.ctx.Done():
			case <-wake:
			case <-timer.C:
			}
			timer.Stop()
			continue
		}
		targets := make([]GroupTarget, len(batch))
		for i, proposal := range batch {
			targets[i] = proposal.target
		}
		m.metaMutex.Unlock()
		_, _ = m.writeTargetProposals(m.ctx, batch, targets, true)
	}
}

func (m *Manager) writeTargetProposals(ctx context.Context, batch []*targetProposal, targets []GroupTarget, draining bool) (GroupTargetsResponse, error) {
	response, err := m.targetWriter.WriteGroupTargets(ctx, targets)
	notReady := errors.Is(err, ErrTargetWriterNotReady)

	m.metaMutex.Lock()
	now := time.Now()
	m.Lock()
	m.finishTargetProposals(batch, response, err, now)
	m.Unlock()
	if draining && err != nil {
		m.targetWriteRetryAt = now.Add(time.Second)
		// Keep retries indexed while dropping observations. Recover stored
		// targets only if the request could not have reached PD.
		for _, id := range m.pendingTargetIDs {
			for _, obs := range m.pendingTargets[id] {
				if notReady && obs.localOnly {
					m.applyLocalObservedTarget(&obs)
				}
			}
			m.pendingTargets[id] = nil
		}
	}
	m.metaMutex.Unlock()
	if ctx.Err() == nil && !notReady && (err != nil || draining) {
		unconfirmed, sample := unconfirmedTargetWrites(targets, response, draining)
		if unconfirmed > 0 {
			targetWriteFailureCounter.Add(float64(unconfirmed))
		}
		if err != nil {
			log.Warn("failed to write affinity group targets", zap.Int("group-count", len(targets)), zap.Error(err))
		} else if unconfirmed > 0 {
			log.Warn("skipped affinity group target writes",
				zap.Int("skipped-count", unconfirmed), zap.Int("group-count", len(targets)), zap.String("sample-group-id", sample))
		}
	}
	return response, err
}

// applyLocalObservedTarget restores availability when a healthy observation
// matches the stored target. It does not change the target or write to PD.
// Caller holds metaMutex.
func (m *Manager) applyLocalObservedTarget(obs *observedTarget) {
	m.Lock()
	defer m.Unlock()
	m.applyLocalObservedTargetLocked(obs)
}

// applyLocalObservedTargetLocked requires metaMutex and the Manager write lock.
func (m *Manager) applyLocalObservedTargetLocked(obs *observedTarget) {
	target := &obs.target
	groupInfo := m.groups[target.Expected.ID]
	if !obs.matches(groupInfo) || groupInfo.awaitingTarget != nil {
		return
	}
	if !sameStoredGroup(&groupInfo.Group, &target.Expected) || !sameStoredGroup(&groupInfo.Group, target.result()) {
		return
	}
	if groupInfo.IsAffinitySchedulingAllowed() {
		return
	}
	// Store conditions may have changed while the observation was queued.
	if m.checkHasUnavailableStoreLocked(target.LeaderStoreID, target.VoterStoreIDs) != nil {
		return
	}
	groupInfo.SetAvailability(groupAvailable)
	m.resetCountLocked(groupInfo)
}
