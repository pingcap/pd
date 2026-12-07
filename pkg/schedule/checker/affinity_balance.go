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

package checker

import (
	"bytes"
	"context"
	"iter"
	"slices"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/filter"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/schedule/plan"
	"github.com/tikv/pd/pkg/utils/keyutil"
)

type balanceStatus uint8

const (
	// Store checks combine their results in increasing order of severity.
	balanceAllowed balanceStatus = iota
	balanceTemporarilyBlocked
	balanceRejected
	balanceUnready
)

// balanceRegions walks the known Regions of a group's ranges in key order.
func (c *AffinityChecker) balanceRegions(ctx context.Context, ranges affinity.GroupKeyRanges) iter.Seq[*core.RegionInfo] {
	return func(yield func(*core.RegionInfo) bool) {
		merged := keyutil.NewKeyRanges(ranges.KeyRanges)
		slices.SortFunc(merged.Ranges(), func(a, b *keyutil.KeyRange) int { return bytes.Compare(a.StartKey, b.StartKey) })
		merged.Merge()
		var lastRegion uint64
		for _, keyRange := range merged.Ranges() {
			nextKey := keyRange.StartKey
			for ctx.Err() == nil {
				regions := c.cluster.ScanRegions(nextKey, keyRange.EndKey, 1)
				if len(regions) == 0 {
					break
				}
				region := regions[0]
				nextKey = region.GetEndKey()
				// A Region can span consecutive ranges. ScanRegions releases
				// the tree lock before the consumer checks the Region.
				if id := region.GetID(); id != lastRegion {
					lastRegion = id
					if !yield(region) {
						return
					}
				}
				if len(nextKey) == 0 || len(keyRange.EndKey) > 0 && bytes.Compare(nextKey, keyRange.EndKey) >= 0 {
					break
				}
			}
		}
	}
}

// validateBalanceTarget checks a Region moved to the target: it must keep its
// learners, satisfy the rules without lower isolation and be at its best location.
func (c *AffinityChecker) validateBalanceTarget(target *affinity.Group, region *core.RegionInfo, currentFit *placement.RegionFit) balanceStatus {
	for _, learner := range region.GetLearners() {
		if slices.Contains(target.VoterStoreIDs, learner.GetStoreId()) {
			return balanceRejected
		}
	}
	virtual := cloneRegionWithReplacePeerStores(region, target.LeaderStoreID, target.VoterStoreIDs...)
	if virtual == nil {
		return balanceRejected
	}
	fit := c.ruleManager.FitRegionWithRules(c.cluster, virtual, currentFit.GetRules())
	if !fit.IsSatisfied() {
		return balanceRejected
	}
	// Both fits use the same ordered rules.
	for i, oldRule := range currentFit.RuleFits {
		if fit.RuleFits[i].IsolationScore < oldRule.IsolationScore {
			return balanceRejected
		}
	}
	switch c.checkRegionPlacement(virtual, fit) {
	case affinityPlacementReady:
		return balanceAllowed
	case affinityPlacementTemporary:
		return balanceTemporarilyBlocked
	default:
		return balanceRejected
	}
}

// balanceStoreAction is a change of a target on one store: the leader or a
// voter moves away from it (source) or onto it.
type balanceStoreAction struct {
	id             uint64
	leader, source bool
}

// balanceStoreActionChecker returns a balanceStoreActionStatus that remembers
// its results, for building the input of one plan.
func (c *AffinityChecker) balanceStoreActionChecker() func(balanceStoreAction) balanceStatus {
	results := make(map[balanceStoreAction]balanceStatus)
	return func(action balanceStoreAction) balanceStatus {
		if status, ok := results[action]; ok {
			return status
		}
		status := c.balanceStoreActionStatus(action.id, action.leader, action.source)
		results[action] = status
		return status
	}
}

func checkBalanceTargetActions(current, target *affinity.Group, actionStatus func(balanceStoreAction) balanceStatus) balanceStatus {
	status := balanceAllowed
	check := func(id uint64, leader, source bool) {
		if status != balanceRejected {
			status = max(status, actionStatus(balanceStoreAction{id: id, leader: leader, source: source}))
		}
	}
	if current.LeaderStoreID != target.LeaderStoreID {
		check(current.LeaderStoreID, true, true)
		check(target.LeaderStoreID, true, false)
	}
	for _, id := range current.VoterStoreIDs {
		if !slices.Contains(target.VoterStoreIDs, id) {
			check(id, false, true)
		}
	}
	for _, id := range target.VoterStoreIDs {
		if !slices.Contains(current.VoterStoreIDs, id) {
			check(id, false, false)
		}
	}
	return status
}

// balanceStoreActionStatus checks a store with the filters of leader transfer
// and Region move. A store that only temporary states block, such as busy or
// store limit, is temporarily blocked.
func (c *AffinityChecker) balanceStoreActionStatus(id uint64, leader, source bool) balanceStatus {
	status, _ := c.checkBalanceStoreAction(id, leader, source, true)
	return status
}

// balanceAllowed reports whether new balance targets may be written.
func (c *AffinityChecker) balanceAllowed() bool {
	return !c.IsPaused() && !c.cluster.IsSchedulingHalted() &&
		c.cluster.GetSharedConfig().IsPlacementRulesEnabled() && c.conf.GetAffinityScheduleLimit() > 0
}

// The second result identifies a new voter store rejected only for special use.
func (c *AffinityChecker) affinityStoreActionStatus(id uint64, leader, source bool) (balanceStatus, bool) {
	return c.checkBalanceStoreAction(id, leader, source, false)
}

// checkBalanceStoreAction classifies a store for a proposed affinity move.
func (c *AffinityChecker) checkBalanceStoreAction(storeID uint64, leader, source, forBalancePlan bool) (balanceStatus, bool) {
	store := c.cluster.GetStore(storeID)
	if store == nil || (!source && (!store.IsUp() || !store.IsTiKV())) {
		return balanceRejected, false
	}
	cfg := c.cluster.GetSharedConfig()
	newVoter := !leader && !source
	if newVoter && !filter.NewStorageThresholdFilter(c.Name()).Target(cfg, store).IsOK() {
		return balanceRejected, false
	}
	state := filter.StoreStateFilter{ActionScope: c.Name(), TransferLeader: leader, MoveRegion: !leader}
	allowed := func() bool {
		if source {
			return state.Source(cfg, store).IsOK()
		}
		result := state.Target(cfg, store)
		// Operator admission handles AddPeer limits for Region execution.
		// Check pressure explicitly when the filter stops at that limit.
		if !forBalancePlan && result.StatusCode == plan.StatusStoreAddLimitThrottled {
			return uint64(store.GetSendingSnapCount()) <= cfg.GetMaxSnapshotCount() &&
				uint64(store.GetReceivingSnapCount()) <= cfg.GetMaxSnapshotCount() &&
				(cfg.GetMaxPendingPeerCount() == 0 || store.GetPendingPeerCount() <= int(cfg.GetMaxPendingPeerCount()))
		}
		return result.IsOK()
	}
	specialUse := newVoter && !filter.NewSpecialUseFilter(c.Name()).Target(cfg, store).IsOK()
	preparingSpecialUse := specialUse && store.IsPreparing()
	if allowed() {
		if preparingSpecialUse {
			return balanceTemporarilyBlocked, false
		}
		if !forBalancePlan || !specialUse {
			return balanceAllowed, specialUse
		}
		return balanceRejected, true
	}
	state.AllowTemporaryStates = true
	if (!specialUse || preparingSpecialUse) && allowed() {
		return balanceTemporarilyBlocked, false
	}
	return balanceRejected, false
}
