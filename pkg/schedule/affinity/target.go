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
	"encoding/json"
	"slices"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/storage/kv"
)

// ErrTargetWriterNotReady indicates that no request could be sent yet.
var ErrTargetWriterNotReady = errors.New("affinity target writer is not ready")

// ErrTargetWriteRejected indicates that PD rejected the request before processing any targets.
var ErrTargetWriteRejected = errors.New("affinity target write rejected")

// GroupTarget is a target decided from the persisted group in Expected.
// NOTE: This type is exported by HTTP API.
type GroupTarget struct {
	Expected Group `json:"expected"`
	// ExpectedModRevision is the observed etcd key revision. Zero compares only the group contents.
	ExpectedModRevision int64    `json:"expected_mod_revision,omitempty"`
	LeaderStoreID       uint64   `json:"leader_store_id"`
	VoterStoreIDs       []uint64 `json:"voter_store_ids"`
}

// GroupTargetsRequest is the body of the conditional target API.
type GroupTargetsRequest struct {
	Targets []GroupTarget `json:"targets"`
}

// GroupTargetsResponse lists confirmed writes and targets that need a newer policy revision.
type GroupTargetsResponse struct {
	WrittenGroupIDs        []string `json:"written_group_ids"`
	PolicyMismatchGroupIDs []string `json:"policy_mismatch_group_ids,omitempty"`
	// StaleGroupIDs lists targets whose expected revision no longer exists in PD.
	StaleGroupIDs []string `json:"stale_group_ids,omitempty"`
	// WrittenRevisions gives a lower bound for the revision of each confirmed CAS.
	WrittenRevisions map[string]int64 `json:"written_revisions,omitempty"`
	Error            string           `json:"error,omitempty"`
}

// TargetWriter persists targets in PD. The watcher publishes them locally.
type TargetWriter interface {
	WriteGroupTargets(ctx context.Context, targets []GroupTarget) (GroupTargetsResponse, error)
}

// SetTargetWriter configures an MCS Manager before it is used.
func (m *Manager) SetTargetWriter(w TargetWriter) {
	m.targetWriter = w
}

// UpdateAffinityGroupTargets validates the whole request, then commits each
// target in its own conditional transaction. Groups currently in range conflict
// cannot save a changed target, but an already stored result is still confirmed.
// Cancellation of ctx or the Manager context stops further work. The returned
// result includes targets confirmed before cancellation or another error.
func (m *Manager) UpdateAffinityGroupTargets(ctx context.Context, targets []GroupTarget) (GroupTargetsResponse, error) {
	if len(targets) == 0 {
		return GroupTargetsResponse{}, errs.ErrEmptyRequest.FastGenByArgs("no targets provided")
	}
	adjusted := make([]GroupTarget, 0, len(targets))
	seen := make(map[string]struct{}, len(targets))
	for _, target := range targets {
		if _, ok := seen[target.Expected.ID]; ok {
			return GroupTargetsResponse{}, errs.ErrAffinityGroupContent.FastGenByArgs("duplicate group " + target.Expected.ID)
		}
		seen[target.Expected.ID] = struct{}{}
		if target.ExpectedModRevision < 0 {
			return GroupTargetsResponse{}, errs.ErrAffinityGroupContent.FastGenByArgs("expected modification revision must be non-negative")
		}
		// Group creation permits an entirely unset target.
		if target.LeaderStoreID == 0 && len(target.VoterStoreIDs) == 0 {
			return GroupTargetsResponse{}, errs.ErrAffinityGroupContent.FastGenByArgs("leader store ID and voter store IDs must be provided")
		}
		if err := validateGroupStructure(&Group{ID: target.Expected.ID, LeaderStoreID: target.LeaderStoreID, VoterStoreIDs: target.VoterStoreIDs}); err != nil {
			return GroupTargetsResponse{}, err
		}
		target.Expected.VoterStoreIDs = sortedStoreIDs(target.Expected.VoterStoreIDs)
		target.VoterStoreIDs = sortedStoreIDs(target.VoterStoreIDs)
		adjusted = append(adjusted, target)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(m.ctx, cancel)
	defer stop()

	response := GroupTargetsResponse{WrittenGroupIDs: make([]string, 0, len(adjusted))}
	for _, target := range adjusted {
		// The Manager's AfterFunc runs asynchronously.
		if m.ctx.Err() != nil {
			cancel()
		}
		if err := ctx.Err(); err != nil {
			return response, err
		}
		written, revision, policyMismatch, stale, err := m.updateGroupTarget(ctx, target)
		if err != nil {
			return response, err
		}
		if written {
			response.WrittenGroupIDs = append(response.WrittenGroupIDs, target.Expected.ID)
			if revision > 0 {
				if response.WrittenRevisions == nil {
					response.WrittenRevisions = make(map[string]int64, len(adjusted))
				}
				response.WrittenRevisions[target.Expected.ID] = revision
			}
			failpoint.InjectCall("afterAffinityTargetWritten")
		} else if policyMismatch {
			response.PolicyMismatchGroupIDs = append(response.PolicyMismatchGroupIDs, target.Expected.ID)
		}
		if stale {
			response.StaleGroupIDs = append(response.StaleGroupIDs, target.Expected.ID)
		}
	}
	return response, nil
}

func (m *Manager) updateGroupTarget(ctx context.Context, target GroupTarget) (written bool, confirmedRevision int64, policyMismatch, stale bool, err error) {
	m.metaMutex.Lock()
	defer m.metaMutex.Unlock()
	return m.updateGroupTargetLocked(ctx, target, nil)
}

// updateGroupTargetLocked requires metaMutex to serialize metadata changes.
// A non-nil observation comes from Classic patrol and can confirm a healthy target before the first store scan.
func (m *Manager) updateGroupTargetLocked(ctx context.Context, target GroupTarget, observed *GroupState) (written bool, confirmedRevision int64, policyMismatch, stale bool, err error) {
	failpoint.InjectCall("afterLockGroupTarget")
	if err := ctx.Err(); err != nil {
		return false, 0, false, false, err
	}
	if err := m.ctx.Err(); err != nil {
		return false, 0, false, false, err
	}
	confirmBeforeScan := observed != nil
	var (
		initialGroup *runtimeGroupInfo
		initialVer   uint64
	)
	if confirmBeforeScan {
		initialGroup, initialVer = observed.groupInfoPtr, observed.affinityVer
	} else {
		m.RLock()
		initialGroup = m.groups[target.Expected.ID]
		if initialGroup != nil {
			initialVer = initialGroup.AffinityVer
		}
		m.RUnlock()
	}

	var stored *Group
	err = m.storage.RunInTxn(ctx, func(txn kv.Txn) error {
		value, revision, err := m.storage.LoadAffinityGroupInTxn(txn, target.Expected.ID)
		revisionMatches := target.ExpectedModRevision == 0 || target.ExpectedModRevision == revision
		stale = !revisionMatches
		if err != nil || value == "" {
			return err
		}
		group := &Group{}
		if err := json.Unmarshal([]byte(value), group); err != nil {
			return err
		}
		group.VoterStoreIDs = sortedStoreIDs(group.VoterStoreIDs)
		stored = group
		result := target.result()
		switch {
		case revisionMatches && sameStoredGroup(group, result):
			written = true
			confirmedRevision = revision
		case revisionMatches && sameStoredGroup(group, &target.Expected):
			m.RLock()
			current := m.groups[group.ID]
			if (current != nil && current.rangeConflict) ||
				(confirmBeforeScan && (current != initialGroup || current.AffinityVer != initialVer || (!m.storeConditionsKnown && !observed.RegularSchedulingAllowed))) {
				m.RUnlock()
				return nil
			}
			storeErr := m.checkHasUnavailableStoreLocked(target.LeaderStoreID, target.VoterStoreIDs)
			m.RUnlock()
			if storeErr != nil {
				return nil
			}
			result.BalancePolicy = group.BalancePolicy
			if err := m.storage.SaveAffinityGroup(txn, group.ID, result); err != nil {
				return err
			}
			stored, written = result, true
			if revision > 0 {
				// The commit compares the key's ModRevision. No event for this
				// key can fall between the loaded revision and our new write.
				confirmedRevision = revision + 1
			}
		case group.CreateTimestamp == target.Expected.CreateTimestamp &&
			sameGroupTarget(group, &target.Expected) &&
			group.BalancePolicy != target.Expected.BalancePolicy &&
			(!group.BalancePolicy.IsFixed() || !group.hasTarget()):
			// A fixed policy pins existing peers but still allows an empty group to learn them.
			m.RLock()
			current := m.groups[group.ID]
			conflict := current != nil && current.rangeConflict
			m.RUnlock()
			policyMismatch = !conflict && m.checkHasUnavailableStore(target.LeaderStoreID, target.VoterStoreIDs) == nil
		}
		return nil
	})
	if err != nil {
		return false, 0, false, false, err
	}
	if stored != nil {
		m.Lock()
		if group, ok := m.groups[stored.ID]; ok {
			changed := m.syncGroupTargetLocked(group, stored)
			group = m.groups[stored.ID]
			if written && group == initialGroup &&
				m.checkHasUnavailableStoreLocked(group.LeaderStoreID, group.VoterStoreIDs) == nil {
				switch {
				case changed && !m.storeConditionsKnown && confirmBeforeScan:
					// Publish availability for the new Classic target with its affinity version.
					group.SetAvailability(groupAvailable)
				case !changed && !group.IsAvailable() && group.AffinityVer == initialVer:
					prevAvail, prevDeadline := group.GetAvailability(), group.degradedExpiredAt
					if m.storeConditionsKnown {
						m.setTargetAvailabilityLocked(group)
					} else if confirmBeforeScan {
						group.SetAvailability(groupAvailable)
					}
					if group.GetAvailability() != prevAvail || group.degradedExpiredAt != prevDeadline {
						m.resetCountLocked(group)
					}
				}
			}
		}
		m.Unlock()
	}
	return written, confirmedRevision, policyMismatch, stale, nil
}

func (t GroupTarget) result() *Group {
	group := t.Expected
	group.LeaderStoreID = t.LeaderStoreID
	group.VoterStoreIDs = t.VoterStoreIDs
	return &group
}

// sameStoredGroup compares every persisted field, ignoring voter order. The
// existing second-resolution creation timestamp cannot distinguish same-ID
// recreations within one second.
func sameStoredGroup(a, b *Group) bool {
	return sameGroupTarget(a, b) && sameBalancePolicy(a.BalancePolicy, b.BalancePolicy)
}

func sameGroupTarget(a, b *Group) bool {
	return a.ID == b.ID && a.CreateTimestamp == b.CreateTimestamp &&
		a.LeaderStoreID == b.LeaderStoreID &&
		slices.Equal(sortedStoreIDs(a.VoterStoreIDs), sortedStoreIDs(b.VoterStoreIDs))
}

func sameBalancePolicy(a, b BalancePolicy) bool {
	if a == "" {
		a = BalancePolicyAuto
	}
	if b == "" {
		b = BalancePolicyAuto
	}
	return a == b
}

func sortedStoreIDs(ids []uint64) []uint64 {
	if len(ids) == 0 {
		return nil
	}
	ids = slices.Clone(ids)
	slices.Sort(ids)
	return ids
}
