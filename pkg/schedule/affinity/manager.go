// Copyright 2025 TiKV Project Authors.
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
	"strings"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/cache"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

const (
	// AffinityLabelKey is reserved for rules managed by the affinity API.
	AffinityLabelKey = "affinity_group"
	// defaultDegradedExpirationSeconds is the default expiration time for a degraded group.
	// After a group becomes degraded , it will automatically
	// expire after this duration if the stores don't recover.
	defaultDegradedExpirationSeconds = 600 // 10 minutes
)

type regionCache struct {
	region      *core.RegionInfo
	groupInfo   *runtimeGroupInfo
	affinityVer uint64
	isAffinity  bool
}

type regionGetter interface {
	GetRegion(id uint64) *core.RegionInfo
}

// Manager is the manager of all affinity information.
type Manager struct {
	// RWMutex protects only in-memory data. (Does not include auxiliary data needed for meta updates, such as keyRanges)
	// When nested, acquire metaMutex before RWMutex.
	syncutil.RWMutex
	// metaMutex protects both in-memory and storage metadata.
	// Metadata updates typically hold metaMutex for the whole operation,
	// and may acquire RWMutex only for the final in-memory update.
	metaMutex syncutil.Mutex

	ctx              context.Context
	storage          endpoint.AffinityStorage
	storeSetInformer core.StoreSetInformer
	regionInformer   regionGetter
	conf             config.SharedConfigProvider
	regionLabeler    *labeler.RegionLabeler // region labeler for syncing key ranges
	// targetWriter writes the targets this Manager decides when it does not own the storage,
	// as in the scheduling service. When it is nil, the Manager writes its own storage.
	targetWriter TargetWriter
	// metaMutex protects the queue and backoff for background target requests.
	pendingTargets     map[string][]observedTarget // FIFO candidates by group ID
	pendingTargetIDs   []string
	targetDrainRunning bool
	targetDrainWake    chan struct{}
	targetWriteRetryAt time.Time

	// labelRuleVer is increased while holding RWMutex whenever a group's label rule may change.
	// A lookup reads it before the region labeler and saves its result only if it is unchanged,
	// because the labeler may have returned the group of an outdated label rule.
	labelRuleVer atomic.Uint64

	// The following members are protected by RWMutex.
	affinityRegionCount int
	groups              map[string]*runtimeGroupInfo // {group_id} -> runtimeGroupInfo
	regions             map[uint64]regionCache       // {region_id} -> regionCache
	unavailableStores   map[uint64]storeCondition    // {store_id} -> storeCondition
	// storeConditionsKnown reports whether unavailableStores has been populated by a store check.
	storeConditionsKnown bool
	// storeConditionsGeneration changes when the last group is deleted, so a
	// scan that started before the deletion cannot publish its results afterward.
	storeConditionsGeneration uint64
	balanceTables             map[TableID]*balanceTable
	lastBalanceVersion        uint64

	// The following members are protected by metaMutex only, not protected by RWMutex.
	// Validated PD writes cannot introduce conflicts, so they only need to
	// recompute when existing conflicts may have been resolved.
	hasRangeConflicts bool
	// rangeConflictsStale is set when the etcd sync methods change groups or key
	// ranges without recomputing range conflicts.
	rangeConflictsStale bool
	// keyRanges is the cache of ranges for live groups.
	keyRanges map[string]GroupKeyRanges
	// labelRuleBuffer retains watched ranges whose group has not arrived yet.
	labelRuleBuffer map[string]GroupKeyRanges

	// splitMutex orders denial and recovery notifications. Policy lookups run outside it.
	splitMutex         syncutil.Mutex
	splitDeniedRegions cache.Cache // region ID -> *splitDenial
}

// NewManager creates a new affinity Manager.
func NewManager(ctx context.Context, storage endpoint.AffinityStorage, storeSetInformer core.StoreSetInformer, conf config.SharedConfigProvider, regionLabeler *labeler.RegionLabeler) (*Manager, error) {
	if regionLabeler == nil {
		return nil, errs.ErrAffinityInternal
	}
	regionInformer, _ := storeSetInformer.(regionGetter)
	m := &Manager{
		ctx:                 ctx,
		storage:             storage,
		storeSetInformer:    storeSetInformer,
		regionInformer:      regionInformer,
		conf:                conf,
		regionLabeler:       regionLabeler,
		affinityRegionCount: 0,
		groups:              make(map[string]*runtimeGroupInfo),
		regions:             make(map[uint64]regionCache),
		unavailableStores:   make(map[uint64]storeCondition),
		balanceTables:       make(map[TableID]*balanceTable),
		keyRanges:           make(map[string]GroupKeyRanges),
		labelRuleBuffer:     make(map[string]GroupKeyRanges),
		splitDeniedRegions:  cache.NewCache(splitDeniedRegionLimit, cache.LRUCache),
	}
	if err := m.initialize(); err != nil {
		return nil, err
	}
	return m, nil
}

// initialize loads affinity groups from storage and rebuilds the group-label mapping.
func (m *Manager) initialize() error {
	// Hold both locks while rebuilding ranges and their runtime conflict state.
	m.metaMutex.Lock()
	defer m.metaMutex.Unlock()
	m.Lock()
	defer m.Unlock()

	// load groups' info
	err := m.storage.LoadAllAffinityGroups(func(k, v string) {
		group := &Group{}
		if err := json.Unmarshal([]byte(v), group); err != nil {
			log.Error("failed to unmarshal affinity group, skipping",
				zap.String("key", k),
				zap.Error(errs.ErrLoadRule.Wrap(err)))
			return
		}
		if err := validateBalancePolicy(group.BalancePolicy); err != nil {
			log.Warn("unknown affinity group balance policy from storage, the group keeps its target",
				zap.String("key", k), zap.Error(err))
		}
		m.initGroupLocked(group)
	})
	if err != nil {
		return err
	}

	// load region labels
	m.loadRegionLabel()

	m.startAvailabilityCheckLoop()
	log.Info("affinity manager initialized", zap.Int("group-count", len(m.groups)))
	return nil
}

// IsAvailable checks that the Manager contains at least one Group.
func (m *Manager) IsAvailable() bool {
	m.RLock()
	defer m.RUnlock()
	return len(m.groups) > 0
}

func (m *Manager) initGroupLocked(group *Group) {
	if _, ok := m.groups[group.ID]; ok {
		log.Error("group already initialized", zap.String("group-id", group.ID))
		return
	}
	m.setTargetAvailabilityLocked(m.setGroupLocked(group))
}

func (m *Manager) setGroupLocked(group *Group) *runtimeGroupInfo {
	groupInfo := &runtimeGroupInfo{
		Group:       *group,
		AffinityVer: 1,
		Regions:     make(map[uint64]regionCache),
	}
	groupInfo.VoterStoreIDs = sortedStoreIDs(group.VoterStoreIDs)
	m.groups[group.ID] = groupInfo
	m.touchBalanceTableLocked(group.ID)
	return groupInfo
}

func (m *Manager) allGroupsExist(groupIDs []string) error {
	m.RLock()
	defer m.RUnlock()
	for _, groupID := range groupIDs {
		if _, ok := m.groups[groupID]; !ok {
			return errs.ErrAffinityGroupNotFound.GenWithStackByArgs(groupID)
		}
	}
	return nil
}

func (m *Manager) resetCountLocked(groupInfo *runtimeGroupInfo) {
	m.affinityRegionCount -= groupInfo.AffinityRegionCount
	groupInfo.AffinityRegionCount = 0
	groupInfo.AffinityVer++
	m.touchBalanceTableLocked(groupInfo.ID)
}

// setTargetAvailabilityLocked resets availability and the degradation deadline for a new or replaced target.
// The caller must hold m.Lock().
func (m *Manager) setTargetAvailabilityLocked(groupInfo *runtimeGroupInfo) {
	availability := groupDegraded
	if m.storeConditionsKnown {
		availability = groupExpired
		if m.allVotersExist(groupInfo.VoterStoreIDs) {
			availability = calcGroupAvailability(m.unavailableStores, groupInfo.LeaderStoreID, groupInfo.VoterStoreIDs)
		}
	}
	groupInfo.resetTargetAvailability(availability)
}

// allVotersExist also catches stores whose tombstones have already been purged.
func (m *Manager) allVotersExist(voterStoreIDs []uint64) bool {
	for _, id := range voterStoreIDs {
		if m.storeSetInformer.GetStore(id) == nil {
			return false
		}
	}
	return true
}

func (m *Manager) updateGroupAvailabilityLocked(groupID string, availability groupAvailability) {
	groupInfo, ok := m.groups[groupID]
	if !ok {
		return
	}
	groupInfo.SetAvailability(availability)
	m.resetCountLocked(groupInfo)
}

// ExpireAffinityGroup changes the Group availability to groupExpired.
func (m *Manager) ExpireAffinityGroup(groupID string) {
	m.Lock()
	defer m.Unlock()
	m.updateGroupAvailabilityLocked(groupID, groupExpired)
}

// ExpireAffinityGroupIf changes the Group availability to groupExpired only when
// the group still matches the expected runtime instance, version, revision, and target.
// If autoOnly is true, the current balance policy must allow automatic relearning.
func (m *Manager) ExpireAffinityGroupIf(expected *GroupState, autoOnly bool) (*GroupState, bool) {
	if expected == nil {
		return nil, false
	}
	m.Lock()
	defer m.Unlock()
	groupInfo, ok := m.groups[expected.ID]
	if !ok || groupInfo.awaitingTarget != nil ||
		(autoOnly && groupInfo.BalancePolicy.IsFixed()) ||
		(expected.groupInfoPtr != nil && groupInfo != expected.groupInfoPtr) ||
		groupInfo.CreateTimestamp != expected.CreateTimestamp ||
		groupInfo.AffinityVer != expected.affinityVer ||
		groupInfo.modRevision != expected.modRevision ||
		groupInfo.LeaderStoreID != expected.LeaderStoreID ||
		!slices.Equal(groupInfo.VoterStoreIDs, expected.VoterStoreIDs) {
		return nil, false
	}
	groupInfo.SetAvailability(groupExpired)
	m.resetCountLocked(groupInfo)
	return newGroupState(groupInfo), true
}

// DegradeAffinityGroup changes the Group availability to groupDegraded.
func (m *Manager) DegradeAffinityGroup(groupID string) {
	m.Lock()
	defer m.Unlock()
	m.updateGroupAvailabilityLocked(groupID, groupDegraded)
}

// RestoreAffinityGroup changes the Group availability to groupAvailable.
func (m *Manager) RestoreAffinityGroup(groupID string) {
	m.Lock()
	defer m.Unlock()
	m.updateGroupAvailabilityLocked(groupID, groupAvailable)
}

func (m *Manager) updateGroupRangeCountLocked(groupID string, rangeCount int, needClear bool) {
	groupInfo := m.groups[groupID]
	m.labelRuleVer.Add(1)
	if needClear {
		m.clearGroupCacheLocked(groupID)
	} else {
		m.resetCountLocked(groupInfo)
	}
	groupInfo.RangeCount = rangeCount
}

func (m *Manager) clearGroupCacheLocked(groupID string) {
	groupInfo, ok := m.groups[groupID]
	if !ok {
		return
	}

	m.resetCountLocked(groupInfo)
	for regionID := range groupInfo.Regions {
		delete(m.regions, regionID)
	}
	groupInfo.Regions = make(map[uint64]regionCache)
}

func (m *Manager) deleteGroupLocked(groupID string) {
	m.labelRuleVer.Add(1)
	m.clearGroupCacheLocked(groupID)
	delete(m.groups, groupID)
	m.removeBalanceGroupLocked(groupID)
	if len(m.groups) == 0 {
		m.unavailableStores = nil
		m.storeConditionsKnown = false
		m.storeConditionsGeneration++
	}
}

// deleteGroups requires metaMutex so range conflicts can be scanned before
// taking the manager write lock.
func (m *Manager) deleteGroups(groupIDs []string) {
	if len(groupIDs) == 0 {
		return
	}
	var conflicts map[string]struct{}
	if m.hasRangeConflicts {
		conflicts = m.collectRangeConflictsLocked()
	}
	m.Lock()
	defer m.Unlock()
	for _, groupID := range groupIDs {
		m.deleteGroupLocked(groupID)
	}
	if m.hasRangeConflicts {
		m.reconcileRangeConflictsLocked(conflicts)
	}
}

func (m *Manager) deleteCacheLocked(regionID uint64) {
	cache, ok := m.regions[regionID]
	if !ok {
		return
	}
	if cache.isAffinity && cache.affinityVer == cache.groupInfo.AffinityVer {
		cache.groupInfo.AffinityRegionCount--
		m.affinityRegionCount--
	}
	delete(m.regions, regionID)
	delete(cache.groupInfo.Regions, regionID)
}

func isRegionSnapshotStale(region *core.RegionInfo, cachedEpoch *metapb.RegionEpoch) bool {
	epoch := region.GetRegionEpoch()
	if epoch.GetVersion() != cachedEpoch.GetVersion() {
		return epoch.GetVersion() < cachedEpoch.GetVersion()
	}
	return epoch.GetConfVer() < cachedEpoch.GetConfVer()
}

func (m *Manager) evictRegionCache(region *core.RegionInfo, group *GroupState, labelRuleVer uint64) {
	regionID := region.GetID()
	m.Lock()
	defer m.Unlock()
	cached, ok := m.regions[regionID]
	if !ok || m.labelRuleVer.Load() != labelRuleVer {
		return
	}
	if group != nil {
		// A lookup that observed a conflict must not evict an entry saved after it cleared.
		if currentGroup := m.groups[group.ID]; currentGroup != nil && !currentGroup.rangeConflict {
			return
		}
	}
	// BasicCluster may already have a newer snapshot that has yet to be checked for affinity.
	if (m.regionInformer != nil && m.regionInformer.GetRegion(regionID) == nil) ||
		!isRegionSnapshotStale(region, cached.region.GetRegionEpoch()) {
		m.deleteCacheLocked(regionID)
	}
}

// saveCache returns whether the lookup still reflects the Region's affinity group.
func (m *Manager) saveCache(cache *regionCache, labelRuleVer uint64, schedulingAllowed bool) bool {
	regionID := cache.region.GetID()
	m.Lock()
	defer m.Unlock()
	if m.labelRuleVer.Load() != labelRuleVer {
		return false
	}
	groupInfo := m.groups[cache.groupInfo.ID]
	if groupInfo != nil && groupInfo.rangeConflict {
		return false
	}
	if m.regionInformer != nil {
		// Region updates precede checker lookups and overlap cleanup. Reading under
		// the cache lock makes those paths see any write based on the old snapshot.
		current := m.regionInformer.GetRegion(regionID)
		if current == nil {
			m.deleteCacheLocked(regionID)
			return false
		}
		epoch, currentEpoch := cache.region.GetRegionEpoch(), current.GetRegionEpoch()
		if isRegionSnapshotStale(cache.region, currentEpoch) {
			return epoch.GetVersion() == currentEpoch.GetVersion()
		}
		if epoch.GetVersion() == currentEpoch.GetVersion() && epoch.GetConfVer() == currentEpoch.GetConfVer() &&
			cache.region.GetLeader().GetStoreId() != current.GetLeader().GetStoreId() {
			return true
		}
	} else if current, ok := m.regions[regionID]; ok && isRegionSnapshotStale(cache.region, current.region.GetRegionEpoch()) {
		return true
	}
	// A proposal can be rejected during lookup without changing AffinityVer.
	if groupInfo == cache.groupInfo && groupInfo.AffinityVer == cache.affinityVer &&
		groupInfo.awaitingTarget == nil && groupInfo.IsAffinitySchedulingAllowed() == schedulingAllowed {
		m.deleteCacheLocked(regionID)
		m.regions[regionID] = *cache
		groupInfo.Regions[regionID] = *cache
		if cache.isAffinity {
			m.affinityRegionCount++
			groupInfo.AffinityRegionCount++
		}
	}
	return true
}

// InvalidCache invalidates the cache of the corresponding Region in the manager by its Region ID.
func (m *Manager) InvalidCache(regionID uint64) {
	m.RLock()
	_, cached := m.regions[regionID]
	groupsEmpty := len(m.groups) == 0
	m.RUnlock()
	if groupsEmpty || !cached {
		return
	}

	m.Lock()
	defer m.Unlock()
	m.deleteCacheLocked(regionID)
}

// GetRegionAffinityGroupState returns the affinity group state and isAffinity for a region.
// This is a read-only operation that does not modify cache and we use this for temporary check
func (m *Manager) GetRegionAffinityGroupState(region *core.RegionInfo) (group *GroupState, isAffinity bool) {
	return m.calcRegionAffinityGroupState(region, false)
}

// GetAndCacheRegionAffinityGroupState returns the affinity group state and saves it to cache.
// The caller must call InvalidCache() when the region is deleted or merged.
// Currently only used by AffinityChecker.Check.
func (m *Manager) GetAndCacheRegionAffinityGroupState(region *core.RegionInfo) (group *GroupState, isAffinity bool) {
	return m.calcRegionAffinityGroupState(region, true)
}

func (m *Manager) calcRegionAffinityGroupState(region *core.RegionInfo, saveCache bool) (group *GroupState, isAffinity bool) {
	if region == nil {
		return nil, false
	}
	regionID := region.GetID()
	m.RLock()
	groupsEmpty := len(m.groups) == 0
	cached, ok := m.regions[regionID]
	if groupsEmpty {
		m.RUnlock()
		return nil, false
	}
	if ok && cached.affinityVer == cached.groupInfo.AffinityVer && region == cached.region {
		group = newGroupState(cached.groupInfo)
		m.RUnlock()
		return group, cached.isAffinity && group.AffinitySchedulingAllowed
	}
	m.RUnlock()

	labelRuleVer := m.labelRuleVer.Load()
	groupID := m.regionLabeler.GetRegionLabel(region, AffinityLabelKey)
	failpoint.InjectCall("afterRegionLabelLookup")
	group = m.GetAffinityGroupState(groupID)
	if group == nil || group.rangeConflict {
		if saveCache && ok {
			m.evictRegionCache(region, group, labelRuleVer)
		}
		return nil, false
	}
	isAffinity = group.isRegionAffinity(region)
	if saveCache && !m.saveCache(&regionCache{
		region:      region,
		groupInfo:   group.groupInfoPtr,
		affinityVer: group.affinityVer,
		isAffinity:  isAffinity,
	}, labelRuleVer, group.AffinitySchedulingAllowed) {
		return nil, false
	}
	return group, isAffinity
}

// IsGroupExist checks if a group exists.
func (m *Manager) IsGroupExist(id string) bool {
	m.RLock()
	defer m.RUnlock()
	_, ok := m.groups[id]
	return ok
}

// GetAffinityGroupState gets the runtime state of an affinity group.
func (m *Manager) GetAffinityGroupState(id string) *GroupState {
	if id == "" {
		return nil
	}
	m.RLock()
	defer m.RUnlock()
	groupInfo, ok := m.groups[id]
	if ok {
		return newGroupState(groupInfo)
	}
	return nil
}

// CheckAndGetAffinityGroupState returns the group state after validating the ID and presence.
func (m *Manager) CheckAndGetAffinityGroupState(groupID string) (*GroupState, error) {
	if err := ValidateGroupID(groupID); err != nil {
		return nil, err
	}
	state := m.GetAffinityGroupState(groupID)
	if state == nil {
		return nil, errs.ErrAffinityGroupNotFound.GenWithStackByArgs(groupID)
	}
	return state, nil
}

// GetAffinityGroupCount returns the number of affinity groups.
func (m *Manager) GetAffinityGroupCount() int {
	m.RLock()
	defer m.RUnlock()
	return len(m.groups)
}

// GetAllAffinityGroupStates returns all affinity groups.
func (m *Manager) GetAllAffinityGroupStates() []*GroupState {
	m.RLock()
	defer m.RUnlock()
	result := make([]*GroupState, 0, len(m.groups))
	for _, groupInfo := range m.groups {
		result = append(result, newGroupState(groupInfo))
	}
	return result
}

// These methods are called by the watcher in microservice.
// They are called by the watcher when it receives events from etcd.
// The Sync methods do not recompute range conflicts, because each recompute
// sorts all key ranges. The watcher calls ReconcileRangeConflicts once after
// each batch of events instead.

// ReconcileRangeConflicts recomputes range conflicts after the Sync methods
// change groups or key ranges. It returns immediately if there is nothing to
// recompute.
func (m *Manager) ReconcileRangeConflicts() {
	m.metaMutex.Lock()
	defer m.metaMutex.Unlock()
	if !m.rangeConflictsStale {
		return
	}
	conflicts := m.collectRangeConflictsLocked()
	m.Lock()
	defer m.Unlock()
	m.reconcileRangeConflictsLocked(conflicts)
}

// SyncGroupFromEtcd synchronizes a group from etcd to the in-memory state.
func (m *Manager) SyncGroupFromEtcd(group *Group) {
	m.SyncGroupFromEtcdWithRevision(group, 0)
}

// SyncGroupFromEtcdWithRevision synchronizes a group and its key's modification revision.
// A zero modRevision deduplicates by stored group contents.
func (m *Manager) SyncGroupFromEtcdWithRevision(group *Group, modRevision int64) {
	if err := validateBalancePolicy(group.BalancePolicy); err != nil {
		log.Warn("unknown affinity group balance policy from etcd, the group keeps its target",
			zap.String("group-id", group.ID), zap.Error(err))
	}
	clonedGroup := *group
	clonedGroup.VoterStoreIDs = sortedStoreIDs(group.VoterStoreIDs)
	group = &clonedGroup
	m.metaMutex.Lock()
	defer m.metaMutex.Unlock()

	// Fast path: avoid taking write lock if nothing changes.
	m.RLock()
	existingGroup, exists := m.groups[group.ID]
	matchesStored := false
	if exists {
		if modRevision > 0 && modRevision <= existingGroup.modRevision {
			m.RUnlock()
			return
		}
		matchesStored = sameGroupTarget(&existingGroup.Group, group) && existingGroup.BalancePolicy == group.BalancePolicy
		if modRevision == 0 && matchesStored {
			m.RUnlock()
			return
		}
	}
	m.RUnlock()

	m.Lock()
	defer m.Unlock()
	prevBalanceVer := m.lastBalanceVersion
	wasAwaiting := exists && existingGroup.awaitingTarget != nil
	if exists {
		existingGroup.lastSentPolicyMismatch = false
		existingGroup.awaitingTarget = nil
	}
	if !exists {
		m.initGroupLocked(group)
	} else {
		changed := m.syncGroupTargetLocked(existingGroup, group)
		if !changed && matchesStored && existingGroup.IsExpired() && m.storeConditionsKnown &&
			m.allVotersExist(existingGroup.VoterStoreIDs) &&
			calcGroupAvailability(m.unavailableStores, existingGroup.LeaderStoreID, existingGroup.VoterStoreIDs) == groupAvailable {
			// A newer write can restore a healthy target after the group has expired.
			m.setTargetAvailabilityLocked(existingGroup)
			m.resetCountLocked(existingGroup)
		} else if !changed && wasAwaiting {
			m.restoreHealthyTargetLocked(existingGroup, false)
		}
	}
	if modRevision > 0 {
		m.groups[group.ID].modRevision = modRevision
		if exists && m.lastBalanceVersion == prevBalanceVer {
			m.touchBalanceTableLocked(group.ID)
		}
	}
	if !exists {
		m.rangeConflictsStale = true
		if ranges, ok := m.labelRuleBuffer[group.ID]; ok {
			m.keyRanges[group.ID] = ranges
			m.updateGroupRangeCountLocked(group.ID, len(ranges.KeyRanges), false)
			delete(m.labelRuleBuffer, group.ID)
		}
	}
}

// confirmUnchangedTargetLocked reconciles an accepted target that produces no watch event.
func (m *Manager) confirmUnchangedTargetLocked(group *runtimeGroupInfo) {
	group.awaitingTarget = nil
	m.restoreHealthyTargetLocked(group, true)
}

// restoreHealthyTargetLocked resumes scheduling for healthy targets under the write lock.
func (m *Manager) restoreHealthyTargetLocked(group *runtimeGroupInfo, confirmed bool) {
	if (group.GetAvailability() == groupDegraded || (confirmed && group.IsExpired())) &&
		m.storeConditionsKnown && m.allVotersExist(group.VoterStoreIDs) &&
		calcGroupAvailability(m.unavailableStores, group.LeaderStoreID, group.VoterStoreIDs) == groupAvailable {
		group.resetTargetAvailability(groupAvailable)
		m.resetCountLocked(group)
	}
}

// syncGroupTargetLocked applies the stored target and returns whether it
// replaced the group or reset its availability and counts.
// Both metaMutex and the write lock of RWMutex must be held.
func (m *Manager) syncGroupTargetLocked(groupInfo *runtimeGroupInfo, group *Group) bool {
	if groupInfo.CreateTimestamp != group.CreateTimestamp {
		m.applyGroupTargetLocked(groupInfo, group)
		return true
	}
	policyChanged := groupInfo.BalancePolicy != group.BalancePolicy
	// Preserve runtime state when the target and voter order match.
	if sameGroupTarget(&groupInfo.Group, group) && slices.Equal(groupInfo.VoterStoreIDs, group.VoterStoreIDs) {
		groupInfo.BalancePolicy = group.BalancePolicy
		if policyChanged {
			m.touchBalanceTableLocked(groupInfo.ID)
		}
		return false
	}
	m.applyGroupTargetLocked(groupInfo, group)
	return true
}

// applyGroupTargetLocked installs the persisted target and invalidates cached affinity.
// The write lock of RWMutex must be held.
func (m *Manager) applyGroupTargetLocked(groupInfo *runtimeGroupInfo, group *Group) {
	m.setTargetAvailabilityLocked(m.installGroupTargetLocked(groupInfo, group))
}

// applyAdminGroupTargetLocked replaces the target even if its peers are unchanged.
// The admin request has already validated the candidate stores before writing.
func (m *Manager) applyAdminGroupTargetLocked(groupInfo *runtimeGroupInfo, group *Group) *runtimeGroupInfo {
	groupInfo = m.installGroupTargetLocked(groupInfo, group)
	if m.storeConditionsKnown {
		m.setTargetAvailabilityLocked(groupInfo)
	} else {
		groupInfo.resetTargetAvailability(groupAvailable)
	}
	return groupInfo
}

// installGroupTargetLocked installs the target and invalidates cached affinity.
// The caller initializes target availability before releasing the write lock.
func (m *Manager) installGroupTargetLocked(groupInfo *runtimeGroupInfo, group *Group) *runtimeGroupInfo {
	if groupInfo.CreateTimestamp != group.CreateTimestamp {
		m.clearGroupCacheLocked(group.ID)
		recreated := m.setGroupLocked(group)
		// The label watcher will not resend an unchanged rule for the new instance.
		m.updateGroupRangeCountLocked(group.ID, groupInfo.RangeCount, false)
		recreated.rangeConflict = groupInfo.rangeConflict
		return recreated
	}
	groupInfo.Group = *group
	groupInfo.VoterStoreIDs = slices.Clone(group.VoterStoreIDs)
	m.resetCountLocked(groupInfo)
	return groupInfo
}

// SyncGroupDeleteFromEtcd synchronizes a group deletion from etcd.
func (m *Manager) SyncGroupDeleteFromEtcd(groupID string) {
	m.SyncGroupDeleteFromEtcdWithRevision(groupID, 0)
}

// SyncGroupDeleteFromEtcdWithRevision applies a deletion at its watch or snapshot revision.
func (m *Manager) SyncGroupDeleteFromEtcdWithRevision(groupID string, revision int64) {
	m.metaMutex.Lock()
	defer m.metaMutex.Unlock()

	m.Lock()
	defer m.Unlock()
	groupInfo := m.groups[groupID]
	if groupInfo == nil || (revision > 0 && revision <= groupInfo.modRevision) {
		return
	}
	// The label stream can already hold the rule for a recreated group.
	if ranges, ok := m.keyRanges[groupID]; ok {
		m.labelRuleBuffer[groupID] = ranges
	}
	delete(m.keyRanges, groupID)
	m.deleteGroupLocked(groupID)
	m.rangeConflictsStale = true
}

// LabelRuleChange is an ordered region label watch event with detached affinity ranges.
type LabelRuleChange struct {
	ID     string
	ranges GroupKeyRanges
	err    error
}

// NewLabelRuleChange snapshots the affinity ranges while the caller holds the
// region labeler lock. A nil rule deletes id.
func NewLabelRuleChange(id string, rule *labeler.LabelRule) LabelRuleChange {
	ranges, err := extractKeyRangesFromLabelRule(rule)
	return LabelRuleChange{ID: id, ranges: ranges, err: err}
}

// SyncKeyRangesBatch applies a batch after the region labeler has published it.
func (m *Manager) SyncKeyRangesBatch(changes []LabelRuleChange) {
	m.metaMutex.Lock()
	defer m.metaMutex.Unlock()
	changedGroups := make(map[string]struct{}, len(changes))

	for _, change := range changes {
		groupID, ok := strings.CutPrefix(change.ID, LabelRuleIDPrefix)
		if !ok || groupID == "" {
			continue
		}
		if change.err != nil {
			log.Warn("failed to sync affinity key ranges", zap.String("rule-id", change.ID), zap.Error(change.err))
			continue
		}
		// The group map is stable while metaMutex is held.
		ranges := m.keyRanges
		if m.groups[groupID] == nil {
			ranges = m.labelRuleBuffer
		} else {
			changedGroups[groupID] = struct{}{}
		}
		if len(change.ranges.KeyRanges) > 0 {
			ranges[groupID] = change.ranges
		} else {
			delete(ranges, groupID)
		}
	}
	if len(changedGroups) == 0 && !m.rangeConflictsStale {
		return
	}
	conflicts := m.collectRangeConflictsLocked()
	m.Lock()
	defer m.Unlock()
	for groupID := range changedGroups {
		m.updateGroupRangeCountLocked(groupID, len(m.keyRanges[groupID].KeyRanges), true)
	}
	m.reconcileRangeConflictsLocked(conflicts)
}
