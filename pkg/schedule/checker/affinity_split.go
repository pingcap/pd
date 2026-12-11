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
	"slices"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/filter"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/versioninfo"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
)

const (
	// A SCAN split has 30s (about three Region heartbeats) from its first start.
	affinitySplitTimeout = 30 * time.Second
	// Waiting for size statistics is passive and does not use an operator slot.
	defaultAffinityUnknownSizeWait = 5 * time.Minute
	affinitySplitMaxAttempts       = 100_000
	// Expire idle attempts on access or under capacity pressure.
	affinitySplitAttemptTTL    = time.Hour
	affinitySplitPruneInterval = time.Second
)

// affinitySplitWaitKind identifies what started the wait before a peer move.
type affinitySplitWaitKind uint8

const (
	affinitySplitWaitNone affinitySplitWaitKind = iota
	affinitySplitWaitUnknownSize
	affinitySplitWaitScan
)

type affinitySplitAttempt struct {
	version       uint64
	voterStoreIDs []uint64
	expiresAt     time.Time
	waitKind      affinitySplitWaitKind
	// startedAt is the start of the passive wait or the first admitted SCAN,
	// as indicated by waitKind. It is zero when there is no active clock.
	startedAt time.Time
	// split is the last split operator of the attempt. The operator controller
	// starts an operator when it admits it, and then sends the split request.
	split            *operator.Operator
	fallbackRecorded bool
}

// clearCompletedSplitAttempt releases split state after verifying alignment
// against the latest Region and affinity target.
func (c *AffinityChecker) clearCompletedSplitAttempt(region, current *core.RegionInfo) {
	epoch, currentEpoch := region.GetRegionEpoch(), current.GetRegionEpoch()
	if epoch.GetVersion() < currentEpoch.GetVersion() || epoch.GetConfVer() < currentEpoch.GetConfVer() {
		return
	}

	regionID := region.GetID()
	c.splitMu.Lock()
	previous, tracked := c.splitAttempts[regionID]
	c.splitMu.Unlock()
	if !tracked || previous.version > epoch.GetVersion() {
		return
	}
	latest := c.cluster.GetRegion(regionID)
	if latest != nil {
		latestEpoch := latest.GetRegionEpoch()
		if epoch.GetVersion() < latestEpoch.GetVersion() || epoch.GetConfVer() < latestEpoch.GetConfVer() {
			return
		}
		if _, aligned := c.affinityManager.GetRegionAffinityGroupState(latest); !aligned {
			return
		}
	}

	c.splitMu.Lock()
	defer c.splitMu.Unlock()
	attempt := c.splitAttempts[regionID]
	if latest == c.cluster.GetRegion(regionID) && attempt.version == previous.version &&
		attempt.split == previous.split && slices.Equal(attempt.voterStoreIDs, previous.voterStoreIDs) {
		delete(c.splitAttempts, regionID)
	}
}

func (c *AffinityChecker) needsSplitAttempt(region *core.RegionInfo) bool {
	storeConfig := c.cluster.GetStoreConfig()
	size := region.GetApproximateSize()
	splitSize := storeConfig.GetRegionSplitSize()
	return size <= 0 || (splitSize > 0 && uint64(size) > splitSize) ||
		uint64(region.GetApproximateKeys()) > storeConfig.GetRegionSplitKeys()
}

// isSplitOpExpired checks expiry without changing the status before admission.
func isSplitOpExpired(op *operator.Operator, now time.Time) bool {
	return op.Status() == operator.CREATED && !now.Before(op.GetCreateTime().Add(operator.OperatorExpireTime))
}

// admitSplitAttemptLocked prunes at most once per interval under capacity pressure.
// The caller must hold splitMu.
func (c *AffinityChecker) admitSplitAttemptLocked(now time.Time) bool {
	if len(c.splitAttempts) >= c.maxSplitAttempts && !now.Before(c.nextSplitPruneAt) {
		c.nextSplitPruneAt = now.Add(affinitySplitPruneInterval)
		for id, attempt := range c.splitAttempts {
			if !now.Before(attempt.expiresAt) {
				delete(c.splitAttempts, id)
				continue
			}
			if split := attempt.split; attempt.waitKind == affinitySplitWaitNone && split != nil &&
				(operator.IsEndStatus(split.Status()) || isSplitOpExpired(split, now)) && !split.HasStarted() {
				delete(c.splitAttempts, id)
				continue
			}
			latest := c.cluster.GetRegion(id)
			if latest == nil || latest.GetRegionEpoch().GetVersion() != attempt.version ||
				(attempt.split == nil && !c.needsSplitAttempt(latest)) {
				delete(c.splitAttempts, id)
				continue
			}
			group, aligned := c.affinityManager.GetRegionAffinityGroupState(latest)
			if group == nil || aligned || group.RegularSchedulingAllowed || !slices.Equal(group.VoterStoreIDs, attempt.voterStoreIDs) {
				delete(c.splitAttempts, id)
			}
		}
	}
	return len(c.splitAttempts) < c.maxSplitAttempts
}

// prepareAffinityPeerMove lets NextGen moves proceed because their snapshots
// reference shared files. On Classic, a move that adds a peer waits for size
// statistics or requests a SCAN split if the Region exceeds TiKV's split
// thresholds. Without joint consensus, demoting a voter also adds a peer by
// removing and recreating it. Each child is checked after its heartbeat reports
// it. A move can proceed after the wait times out and the cooldown has passed.
// Attempts are scoped to a Region version and target voters.
func (c *AffinityChecker) prepareAffinityPeerMove(region *core.RegionInfo, group *affinity.GroupState,
	roles map[uint64]placement.PeerRoleType) (*operator.Operator, *core.RegionInfo, bool) {
	if kerneltype.IsNextGen() {
		return nil, region, true
	}

	regionID := region.GetID()
	c.splitMu.Lock()
	defer c.splitMu.Unlock()
	latest := c.cluster.GetRegion(regionID)
	if latest == nil {
		return nil, nil, false
	}
	epoch, latestEpoch := region.GetRegionEpoch(), latest.GetRegionEpoch()
	if latestEpoch.GetVersion() != epoch.GetVersion() || latestEpoch.GetConfVer() != epoch.GetConfVer() {
		return nil, nil, false
	}
	if latest.GetLeader() == nil || latest.GetLeader().GetStoreId() != region.GetLeader().GetStoreId() ||
		!filter.IsRegionHealthy(latest) {
		return nil, nil, false
	}
	// Heartbeats can update Region statistics without changing the epoch.
	region = latest
	currentGroup, isAffinity := c.affinityManager.GetRegionAffinityGroupState(region)
	if currentGroup == nil || !currentGroup.AffinitySchedulingAllowed || isAffinity || !currentGroup.MatchesTarget(group) {
		return nil, nil, false
	}

	useJointConsensus := versioninfo.IsFeatureSupported(c.conf.GetClusterVersion(), versioninfo.ConfChangeV2) && c.conf.IsUseJointConsensus()
	addsPeer := false
	for storeID, role := range roles {
		peer := region.GetStorePeer(storeID)
		if peer == nil || (!useJointConsensus && role == placement.Learner && !core.IsLearner(peer)) {
			addsPeer = true
			break
		}
	}
	if !addsPeer {
		delete(c.splitAttempts, regionID)
		return nil, region, true
	}

	wait := func(reason string) (*operator.Operator, *core.RegionInfo, bool) {
		checkerCounter.WithLabelValues(affinityChecker, "wait-"+reason).Inc()
		log.Debug("wait before affinity peer move", zap.Uint64("region-id", regionID),
			zap.String("group-id", group.ID), zap.String("reason", reason))
		return nil, nil, false
	}
	sizeUnknown := region.GetApproximateSize() <= 0
	version := region.GetRegionEpoch().GetVersion()
	previous, tracked := c.splitAttempts[regionID]
	var (
		attempt   affinitySplitAttempt
		splitWait time.Duration
		timedOut  bool
	)
	if c.needsSplitAttempt(region) {
		now := time.Now()
		attempt = affinitySplitAttempt{
			version:       version,
			voterStoreIDs: group.VoterStoreIDs,
		}
		if tracked {
			if !now.Before(previous.expiresAt) {
				delete(c.splitAttempts, regionID)
				tracked = false
			} else if version < previous.version {
				return nil, nil, false
			} else if version == previous.version && slices.Equal(previous.voterStoreIDs, attempt.voterStoreIDs) {
				attempt = previous
			} else {
				delete(c.splitAttempts, regionID)
				tracked = false
			}
		}
		var splitRunning bool
		if split := attempt.split; split != nil {
			// Keep a split that can still start between preparation and admission.
			status := split.Status()
			if status == operator.CREATED {
				if !isSplitOpExpired(split, now) {
					return nil, nil, false
				}
			} else {
				splitRunning = !operator.IsEndStatus(status)
			}
			if attempt.waitKind == affinitySplitWaitNone {
				if startedAt := split.GetStartTime(); !startedAt.IsZero() {
					attempt.waitKind = affinitySplitWaitScan
					attempt.startedAt = startedAt
				} else if !splitRunning {
					// No request was sent. Release the slot before retrying.
					delete(c.splitAttempts, regionID)
					tracked = false
					attempt.split = nil
				}
			}
		}
		if !tracked && !c.admitSplitAttemptLocked(now) {
			return wait("split-attempt-limit")
		}
		switch attempt.waitKind {
		case affinitySplitWaitNone:
			if sizeUnknown {
				attempt.waitKind = affinitySplitWaitUnknownSize
				attempt.startedAt = now
			}
		case affinitySplitWaitUnknownSize:
			if !sizeUnknown {
				// A SCAN starts its own clock when it is admitted.
				attempt.waitKind = affinitySplitWaitNone
				attempt.startedAt = time.Time{}
			}
		}
		if attempt.waitKind != affinitySplitWaitNone {
			splitWait = time.Since(attempt.startedAt)
		}
		waitTimeout := affinitySplitTimeout
		if sizeUnknown {
			// Unknown sizes use the longer limit even if a SCAN started the clock.
			waitTimeout = defaultAffinityUnknownSizeWait
		}
		timedOut = splitWait >= waitTimeout
		attempt.expiresAt = now.Add(affinitySplitAttemptTTL)
		if timedOut {
			// Rejected fallback moves must not extend the attempt's lifetime.
			attempt.expiresAt = attempt.startedAt.Add(waitTimeout + affinitySplitAttemptTTL)
		}
		if splitRunning {
			c.splitAttempts[regionID] = attempt
			return nil, nil, false
		}
		if !timedOut {
			if sizeUnknown {
				c.splitAttempts[regionID] = attempt
				return wait("unknown-size")
			}
			op, err := operator.CreateSplitRegionOperator("affinity-split-region", region,
				operator.OpAffinity|operator.OpSplit, pdpb.CheckPolicy_SCAN, nil)
			if err != nil {
				affinityCheckerCreateOpFailedCounter.Inc()
				log.Debug("create affinity split region operator failed", zap.Uint64("region-id", regionID),
					zap.String("group-id", group.ID), errs.ZapError(err))
				return nil, nil, false
			}
			op.LimitTimeout(affinitySplitTimeout - splitWait)
			attempt.split = op
			c.splitAttempts[regionID] = attempt
			return op, nil, false
		}
	} else if tracked && version >= previous.version && (previous.split == nil || version > previous.version ||
		!slices.Equal(previous.voterStoreIDs, group.VoterStoreIDs)) {
		// Size can change without an epoch change. Retain a pending or
		// started SCAN for the same version and target in case the size grows again.
		delete(c.splitAttempts, regionID)
	}
	// Merges can leave a positive but stale size. Reuse the merge cooldown;
	// after a restart its cache is gone, so allow the same time for statistics.
	coolingDown := time.Since(c.startTime) < recentMergeTTL || c.recentMergeCache.Exists(regionID)
	// The engine may have no split key or no positive size, so a timed-out attempt
	// moves without a preliminary split and accepts a potentially large snapshot.
	if timedOut {
		if !coolingDown && !attempt.fallbackRecorded {
			attempt.fallbackRecorded = true
			log.Info("allow affinity peer move after split wait timeout", zap.Uint64("region-id", regionID),
				zap.String("group-id", group.ID), zap.Int64("size", region.GetApproximateSize()),
				zap.Int64("keys", region.GetApproximateKeys()), zap.Duration("wait-duration", splitWait))
			affinityCheckerSplitTimeoutCounter.Inc()
		}
		c.splitAttempts[regionID] = attempt
	}
	if coolingDown {
		return wait("recent-merge-or-startup")
	}
	return nil, region, true
}
