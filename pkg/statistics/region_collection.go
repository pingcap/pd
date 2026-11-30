// Copyright 2018 TiKV Project Authors.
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

package statistics

import (
	"maps"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"go.uber.org/zap"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
	sc "github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

// RegionInfoProvider provides region information.
type RegionInfoProvider interface {
	// GetRegion returns the region information according to the given region ID.
	GetRegion(regionID uint64) *core.RegionInfo
}

// RegionStatisticsProvider provides region and store information for region statistics.
type RegionStatisticsProvider interface {
	RegionInfoProvider
	// GetStore returns the store information according to the given store ID.
	GetStore(storeID uint64) *core.StoreInfo
}

// RegionStatisticType represents the type of the region's status.
type RegionStatisticType uint16

const emptyStatistic = RegionStatisticType(0)

// region status type
const (
	MissPeer RegionStatisticType = 1 << iota
	ExtraPeer
	DownPeer
	PendingPeer
	OfflinePeer
	LearnerPeer
	EmptyRegion
	OversizedRegion
	UndersizedRegion
	WitnessLeader
)

var regionStatisticTypes = []RegionStatisticType{
	MissPeer,
	ExtraPeer,
	DownPeer,
	PendingPeer,
	OfflinePeer,
	LearnerPeer,
	EmptyRegion,
	OversizedRegion,
	UndersizedRegion,
	WitnessLeader,
}

const nonIsolation = "none"

var (
	// WithLabelValues is a heavy operation, define variable to avoid call it every time.
	regionMissPeerRegionCounter      = regionStatusGauge.WithLabelValues("miss-peer-region-count")
	regionExtraPeerRegionCounter     = regionStatusGauge.WithLabelValues("extra-peer-region-count")
	regionDownPeerRegionCounter      = regionStatusGauge.WithLabelValues("down-peer-region-count")
	regionPendingPeerRegionCounter   = regionStatusGauge.WithLabelValues("pending-peer-region-count")
	regionOfflinePeerRegionCounter   = regionStatusGauge.WithLabelValues("offline-peer-region-count")
	regionLearnerPeerRegionCounter   = regionStatusGauge.WithLabelValues("learner-peer-region-count")
	regionEmptyRegionCounter         = regionStatusGauge.WithLabelValues("empty-region-count")
	regionOversizedRegionCounter     = regionStatusGauge.WithLabelValues("oversized-region-count")
	regionUndersizedRegionCounter    = regionStatusGauge.WithLabelValues("undersized-region-count")
	regionWitnessLeaderRegionCounter = regionStatusGauge.WithLabelValues("witness-leader-region-count")
)

// RegionInfoWithTS is used to record the extra timestamp status of a region.
type RegionInfoWithTS struct {
	startMissVoterPeerTS int64
	startDownPeerTS      int64
}

// RegionStatistics is used to record the status of regions.
type RegionStatistics struct {
	syncutil.RWMutex
	provider    RegionStatisticsProvider
	conf        sc.CheckerConfigProvider
	stats       map[RegionStatisticType]map[uint64]any
	index       map[uint64]RegionStatisticType
	ruleManager *placement.RuleManager
}

// NewRegionStatistics creates a new RegionStatistics.
func NewRegionStatistics(
	provider RegionStatisticsProvider,
	conf sc.CheckerConfigProvider,
	ruleManager *placement.RuleManager,
) *RegionStatistics {
	r := &RegionStatistics{
		provider:    provider,
		conf:        conf,
		ruleManager: ruleManager,
		stats:       make(map[RegionStatisticType]map[uint64]any),
		index:       make(map[uint64]RegionStatisticType),
	}
	for _, typ := range regionStatisticTypes {
		r.stats[typ] = make(map[uint64]any)
	}
	return r
}

// GetRegionStatsByType gets the status of the region by types.
// The regions here need to be cloned, otherwise, it may cause data race problems.
func (r *RegionStatistics) GetRegionStatsByType(typ RegionStatisticType) []*core.RegionInfo {
	r.RLock()
	defer r.RUnlock()
	res := make([]*core.RegionInfo, 0, len(r.stats[typ]))
	for regionID := range r.stats[typ] {
		region := r.provider.GetRegion(regionID)
		if region == nil {
			continue
		}
		res = append(res, region.Clone())
	}
	return res
}

// IsRegionStatsType returns whether the status of the region is the given type.
func (r *RegionStatistics) IsRegionStatsType(regionID uint64, typ RegionStatisticType) bool {
	r.RLock()
	defer r.RUnlock()
	_, exist := r.stats[typ][regionID]
	return exist
}

func (r *RegionStatistics) deleteEntry(deleteIndex RegionStatisticType, regionID uint64) {
	for typ := RegionStatisticType(1); typ <= deleteIndex; typ <<= 1 {
		if deleteIndex&typ != 0 {
			delete(r.stats[typ], regionID)
		}
	}
}

// RegionStatsNeedUpdate checks whether the region's status needs to be updated,
// including changes to replica configuration and stores supplied by the provider.
func (r *RegionStatistics) RegionStatsNeedUpdate(region *core.RegionInfo) bool {
	regionID := region.GetID()
	r.RLock()
	recordedTypes, observed := r.index[regionID]
	r.RUnlock()
	if !observed {
		return true
	}
	hasType := func(typ RegionStatisticType) bool { return recordedTypes&typ != 0 }
	desiredReplicas, _, initialized := r.getDesiredReplicas(region)
	if !initialized || hasType(MissPeer) != (len(region.GetPeers()) < desiredReplicas) ||
		hasType(ExtraPeer) != (len(region.GetPeers()) > desiredReplicas) {
		return true
	}
	offline := false
	for _, peer := range region.GetPeers() {
		if store := r.provider.GetStore(peer.GetStoreId()); store != nil && store.IsRemoving() {
			offline = true
			break
		}
	}
	if hasType(OfflinePeer) != offline {
		return true
	}
	if hasType(OversizedRegion) !=
		region.IsOversized(int64(r.conf.GetRegionMaxSize()), int64(r.conf.GetRegionMaxKeys())) {
		return true
	}

	if hasType(PendingPeer) != (len(region.GetPendingPeers()) != 0) {
		return true
	}
	if hasType(DownPeer) != (len(region.GetDownPeers()) != 0) {
		return true
	}
	if hasType(LearnerPeer) != (len(region.GetLearners()) != 0) {
		return true
	}
	if hasType(EmptyRegion) != core.IsEmptyRegion(region.GetApproximateSize(), region.GetApproximateKeys()) {
		return true
	}

	// merge
	return hasType(UndersizedRegion) !=
		region.NeedMerge(int64(r.conf.GetMaxMergeRegionSize()), int64(r.conf.GetMaxMergeRegionKeys()))
}

func (r *RegionStatistics) getDesiredReplicas(region *core.RegionInfo) (desiredReplicas, desiredVoters int, initialized bool) {
	desiredReplicas = r.conf.GetMaxReplicas()
	desiredVoters = desiredReplicas
	// Check if the region meets count requirements of its rules.
	if r.conf.IsPlacementRulesEnabled() {
		if !r.ruleManager.IsInitialized() {
			return 0, 0, false
		}
		desiredReplicas = 0
		desiredVoters = 0
		rules := r.ruleManager.GetRulesForApplyRegion(region)
		for _, rule := range rules {
			desiredReplicas += rule.Count
			if rule.Role != placement.Learner {
				desiredVoters += rule.Count
			}
		}
	}
	return desiredReplicas, desiredVoters, true
}

// Observe records the current regions' status.
func (r *RegionStatistics) Observe(region *core.RegionInfo, stores []*core.StoreInfo) {
	r.Lock()
	defer r.Unlock()
	desiredReplicas, desiredVoters, initialized := r.getDesiredReplicas(region)
	if !initialized {
		log.Warn("ruleManager haven't been initialized")
		return
	}
	var peerTypeIndex RegionStatisticType

	peers := region.GetPeers()
	downPeers := region.GetDownPeers()
	pendingPeers := region.GetPendingPeers()
	learners := region.GetLearners()
	voters := region.GetVoters()
	regionSize := region.GetApproximateSize()
	regionMaxSize := int64(r.conf.GetRegionMaxSize())
	regionMaxKeys := int64(r.conf.GetRegionMaxKeys())
	maxMergeRegionSize := int64(r.conf.GetMaxMergeRegionSize())
	maxMergeRegionKeys := int64(r.conf.GetMaxMergeRegionKeys())
	leaderIsWitness := region.GetLeader().GetIsWitness()

	// Better to make sure once any of these conditions changes, it will trigger the heartbeat `save_cache`.
	// Otherwise, the state may be out-of-date for a long time, which needs another way to apply the change ASAP.
	// For example, see `RegionStatsNeedUpdate` above to know how `OversizedRegion` and `UndersizedRegion` are updated.
	var conditions RegionStatisticType
	if len(peers) < desiredReplicas {
		conditions |= MissPeer
	}
	if len(peers) > desiredReplicas {
		conditions |= ExtraPeer
	}
	if len(downPeers) > 0 {
		conditions |= DownPeer
	}
	if len(pendingPeers) > 0 {
		conditions |= PendingPeer
	}
	for _, store := range stores {
		if store.IsRemoving() {
			peer := region.GetStorePeer(store.GetID())
			if peer != nil {
				conditions |= OfflinePeer
				break
			}
		}
	}
	if len(learners) > 0 {
		conditions |= LearnerPeer
	}
	if core.IsEmptyRegion(regionSize, region.GetApproximateKeys()) {
		conditions |= EmptyRegion
	}
	if region.IsOversized(regionMaxSize, regionMaxKeys) {
		conditions |= OversizedRegion
	}
	if region.NeedMerge(maxMergeRegionSize, maxMergeRegionKeys) {
		conditions |= UndersizedRegion
	}
	if leaderIsWitness {
		conditions |= WitnessLeader
	}
	// Check if the region meets any of the conditions and update the corresponding info.
	regionID := region.GetID()
	for i := range regionStatisticTypes {
		condition := RegionStatisticType(1 << i)
		if conditions&condition == 0 {
			continue
		}
		info := r.stats[condition][regionID]
		// The condition is met
		switch condition {
		case MissPeer:
			if info == nil {
				info = &RegionInfoWithTS{}
			}
			if len(voters) < desiredVoters {
				if info.(*RegionInfoWithTS).startMissVoterPeerTS != 0 {
					regionMissVoterPeerDuration.Observe(float64(time.Now().Unix() - info.(*RegionInfoWithTS).startMissVoterPeerTS))
				} else {
					info.(*RegionInfoWithTS).startMissVoterPeerTS = time.Now().Unix()
				}
			}
		case DownPeer:
			if info == nil {
				info = &RegionInfoWithTS{}
			}
			if info.(*RegionInfoWithTS).startDownPeerTS != 0 {
				regionDownPeerDuration.Observe(float64(time.Now().Unix() - info.(*RegionInfoWithTS).startDownPeerTS))
			} else {
				info.(*RegionInfoWithTS).startDownPeerTS = time.Now().Unix()
				logDownPeerWithNoDisconnectedStore(region, stores)
			}
		case ExtraPeer:
			fallthrough
		case PendingPeer:
			fallthrough
		case OfflinePeer:
			fallthrough
		case LearnerPeer:
			fallthrough
		case EmptyRegion:
			fallthrough
		case OversizedRegion:
			fallthrough
		case UndersizedRegion:
			fallthrough
		case WitnessLeader:
			info = struct{}{}
		}
		r.stats[condition][regionID] = info
		peerTypeIndex |= condition
	}
	// Remove the info if any of the conditions are not met any more.
	if oldIndex, ok := r.index[regionID]; ok && oldIndex > emptyStatistic {
		deleteIndex := oldIndex &^ peerTypeIndex
		r.deleteEntry(deleteIndex, regionID)
	}
	r.index[regionID] = peerTypeIndex
}

// ClearDefunctRegion is used to handle the overlap region.
func (r *RegionStatistics) ClearDefunctRegion(regionID uint64) {
	r.Lock()
	defer r.Unlock()
	if oldIndex, ok := r.index[regionID]; ok {
		delete(r.index, regionID)
		if oldIndex > emptyStatistic {
			r.deleteEntry(oldIndex, regionID)
		}
	}
}

// Collect collects the metrics of the regions' status.
func (r *RegionStatistics) Collect() {
	r.RLock()
	defer r.RUnlock()
	regionMissPeerRegionCounter.Set(float64(len(r.stats[MissPeer])))
	regionExtraPeerRegionCounter.Set(float64(len(r.stats[ExtraPeer])))
	regionDownPeerRegionCounter.Set(float64(len(r.stats[DownPeer])))
	regionPendingPeerRegionCounter.Set(float64(len(r.stats[PendingPeer])))
	regionOfflinePeerRegionCounter.Set(float64(len(r.stats[OfflinePeer])))
	regionLearnerPeerRegionCounter.Set(float64(len(r.stats[LearnerPeer])))
	regionEmptyRegionCounter.Set(float64(len(r.stats[EmptyRegion])))
	regionOversizedRegionCounter.Set(float64(len(r.stats[OversizedRegion])))
	regionUndersizedRegionCounter.Set(float64(len(r.stats[UndersizedRegion])))
	regionWitnessLeaderRegionCounter.Set(float64(len(r.stats[WitnessLeader])))
}

// ResetRegionStatsMetrics resets the metrics of the regions' status.
func ResetRegionStatsMetrics() {
	regionMissPeerRegionCounter.Set(0)
	regionExtraPeerRegionCounter.Set(0)
	regionDownPeerRegionCounter.Set(0)
	regionPendingPeerRegionCounter.Set(0)
	regionOfflinePeerRegionCounter.Set(0)
	regionLearnerPeerRegionCounter.Set(0)
	regionEmptyRegionCounter.Set(0)
	regionOversizedRegionCounter.Set(0)
	regionUndersizedRegionCounter.Set(0)
	regionWitnessLeaderRegionCounter.Set(0)
}

// LabelStatistics is the statistics of the level of labels.
type LabelStatistics struct {
	syncutil.RWMutex
	regionLabelStats map[uint64]string
	labelCounter     map[string]int
	defunctRegions   map[uint64]struct{}
}

// NewLabelStatistics creates a new LabelStatistics.
func NewLabelStatistics() *LabelStatistics {
	return &LabelStatistics{
		regionLabelStats: make(map[uint64]string),
		labelCounter:     make(map[string]int),
		defunctRegions:   make(map[uint64]struct{}),
	}
}

// Observe records the current label status.
func (l *LabelStatistics) Observe(region *core.RegionInfo, stores []*core.StoreInfo, labels []string) {
	regionID := region.GetID()
	regionIsolation, _ := GetRegionLabelIsolation(stores, labels)
	l.Lock()
	defer l.Unlock()
	if label, ok := l.regionLabelStats[regionID]; ok {
		if label == regionIsolation {
			return
		}
		l.labelCounter[label]--
	}
	l.regionLabelStats[regionID] = regionIsolation
	l.labelCounter[regionIsolation]++
}

// Collect collects the metrics of the label status.
func (l *LabelStatistics) Collect() {
	l.RLock()
	defer l.RUnlock()
	for level, count := range l.labelCounter {
		regionLabelLevelGauge.WithLabelValues(level).Set(float64(count))
	}
}

// ResetLabelStatsMetrics resets the metrics of the label status.
func ResetLabelStatsMetrics() {
	regionLabelLevelGauge.Reset()
}

// MarkDefunctRegion is used to handle the overlap region.
// It is used to mark the region as defunct and remove it from the label statistics later.
func (l *LabelStatistics) MarkDefunctRegion(regionID uint64) {
	l.Lock()
	defer l.Unlock()
	l.defunctRegions[regionID] = struct{}{}
}

// ClearDefunctRegions is used to handle the overlap region.
// It is used to remove the defunct regions from the label statistics.
func (l *LabelStatistics) ClearDefunctRegions() {
	l.Lock()
	defer l.Unlock()
	for regionID := range l.defunctRegions {
		if label, ok := l.regionLabelStats[regionID]; ok {
			l.labelCounter[label]--
			delete(l.regionLabelStats, regionID)
		}
	}
	l.defunctRegions = make(map[uint64]struct{})
}

// GetLabelCounter is only used for tests.
func (l *LabelStatistics) GetLabelCounter() map[string]int {
	l.RLock()
	defer l.RUnlock()
	clonedLabelCounter := make(map[string]int, len(l.labelCounter))
	maps.Copy(clonedLabelCounter, l.labelCounter)
	return clonedLabelCounter
}

// GetRegionLabelIsolation returns the isolation level of the region.
func GetRegionLabelIsolation(stores []*core.StoreInfo, labels []string) (string, int) {
	if len(stores) == 0 || len(labels) == 0 {
		return nonIsolation, -1
	}
	queueStores := [][]*core.StoreInfo{stores}
	for level, label := range labels {
		newQueueStores := make([][]*core.StoreInfo, 0, len(stores))
		for _, stores := range queueStores {
			notIsolatedStores := notIsolatedStoresWithLabel(stores, label)
			if len(notIsolatedStores) > 0 {
				newQueueStores = append(newQueueStores, notIsolatedStores...)
			}
		}
		queueStores = newQueueStores
		if len(queueStores) == 0 {
			return labels[level], level
		}
	}
	return nonIsolation, -1
}

// IsRegionLabelIsolationSatisfied checks whether the isolation level of the region satisfied.
func IsRegionLabelIsolationSatisfied(stores []*core.StoreInfo, labels []string, isolationLevel string) bool {
	if isolationLevel == "" || isolationLevel == nonIsolation {
		return true
	}
	_, level := GetRegionLabelIsolation(stores, labels)
	if level == -1 {
		return false
	}
	return slices.Contains(labels[level:], isolationLevel)
}

func notIsolatedStoresWithLabel(stores []*core.StoreInfo, label string) [][]*core.StoreInfo {
	var emptyValueStores []*core.StoreInfo
	valueStoresMap := make(map[string][]*core.StoreInfo)

	for _, s := range stores {
		labelValue := labelGroupKey(s.GetLabelValue(label))
		if labelValue == "" {
			emptyValueStores = append(emptyValueStores, s)
		} else {
			valueStoresMap[labelValue] = append(valueStoresMap[labelValue], s)
		}
	}

	if len(valueStoresMap) == 0 {
		// Usually it is because all TiKVs lack this label.
		if len(emptyValueStores) > 1 {
			return [][]*core.StoreInfo{emptyValueStores}
		}
		return nil
	}

	var res [][]*core.StoreInfo
	if len(emptyValueStores) == 0 {
		// No TiKV lacks this label.
		for _, stores := range valueStoresMap {
			if len(stores) > 1 {
				res = append(res, stores)
			}
		}
	} else {
		// Usually it is because some TiKVs lack this label.
		// The TiKVs in each label and the TiKVs without label form a group.
		for _, stores := range valueStoresMap {
			stores = append(stores, emptyValueStores...)
			res = append(res, stores)
		}
	}
	return res
}

// labelGroupKey returns a key under which label values are equal iff they are
// equal under strings.EqualFold, as compared by StoreInfo.CompareLocation.
func labelGroupKey(value string) string {
	for i := range len(value) {
		c := value[i]
		if c >= utf8.RuneSelf {
			// Map each rune to the smallest rune in its simple-fold orbit.
			return strings.Map(func(r rune) rune {
				canonical := r
				for next := unicode.SimpleFold(r); next != r; next = unicode.SimpleFold(next) {
					canonical = min(canonical, next)
				}
				if canonical >= 'A' && canonical <= 'Z' {
					return canonical + ('a' - 'A')
				}
				return canonical
			}, value)
		}
	}
	// For ASCII values, the key above reduces to ASCII lowercase.
	return strings.ToLower(value)
}

// logDownPeerWithNoDisconnectedStore logs down peers on connected stores.
// It won't log down peer when any store of the replica is disconnected which is
// used to avoid too many logs when a store is disconnected.
// TODO: it's not a good way to log down peer during process region heartbeat, we should handle it in another way.
// region: the region which has down peer
// stores: all stores that the region has peer on them
func logDownPeerWithNoDisconnectedStore(region *core.RegionInfo, stores []*core.StoreInfo) {
	for _, store := range stores {
		if store.IsDisconnected() {
			return
		}
	}
	for _, p := range region.GetDownPeers() {
		log.Warn("region has down peer on connected store",
			zap.Uint64("region-id", region.GetID()),
			zap.Uint64("down-peer", p.GetPeer().GetId()),
			zap.Uint64("down-seconds", p.GetDownSeconds()),
			zap.Uint64("store-id", p.GetPeer().GetStoreId()))
	}
}
