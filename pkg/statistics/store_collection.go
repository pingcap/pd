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
	"fmt"
	"strconv"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/statistics/utils"
)

const (
	unknown   = "unknown"
	labelType = "label"

	clusterStatusStoreUpCount           = "store_up_count"
	clusterStatusStoreDisconnectedCount = "store_disconnected_count"
	clusterStatusStoreSlowCount         = "store_slow_count"
	clusterStatusStoreDownCount         = "store_down_count"
	clusterStatusStoreUnhealthCount     = "store_unhealth_count"
	clusterStatusStoreOfflineCount      = "store_offline_count"
	clusterStatusStoreTombstoneCount    = "store_tombstone_count"
	clusterStatusStoreLowSpaceCount     = "store_low_space_count"
	clusterStatusStorePreparingCount    = "store_preparing_count"
	clusterStatusStoreServingCount      = "store_serving_count"
	clusterStatusStoreRemovingCount     = "store_removing_count"
	clusterStatusStoreRemovedCount      = "store_removed_count"

	clusterStatusRegionCount     = "region_count"
	clusterStatusLeaderCount     = "leader_count"
	clusterStatusWitnessCount    = "witness_count"
	clusterStatusLearnerCount    = "learner_count"
	clusterStatusStorageSize     = "storage_size"
	clusterStatusStorageCapacity = "storage_capacity"
)

var storeStatuses = []string{
	clusterStatusStoreUpCount,
	clusterStatusStoreDisconnectedCount,
	clusterStatusStoreSlowCount,
	clusterStatusStoreDownCount,
	clusterStatusStoreUnhealthCount,
	clusterStatusStoreOfflineCount,
	clusterStatusStoreTombstoneCount,
	clusterStatusStoreLowSpaceCount,
	clusterStatusStorePreparingCount,
	clusterStatusStoreServingCount,
	clusterStatusStoreRemovingCount,
	clusterStatusStoreRemovedCount,
}

// storeStats are the clusterStatusGauge sub-metrics that observe() stops
// refreshing once a store is tombstoned (it returns before reaching them), so
// they'd otherwise keep showing their last pre-tombstone value indefinitely.
// storeStatuses above is deliberately not included here: those are refreshed
// unconditionally on every observe() regardless of tombstone state, and
// deleting store_tombstone_count/store_removed_count at bury time would only
// make them vanish from dashboards until the next collection tick -- ops
// needs to see how many stores are currently tombstoned without that gap.
var storeStats = []string{
	clusterStatusRegionCount,
	clusterStatusLeaderCount,
	clusterStatusWitnessCount,
	clusterStatusLearnerCount,
	clusterStatusStorageSize,
	clusterStatusStorageCapacity,
}

type storeStatistics struct {
	opt          config.ConfProvider
	LabelCounter map[string][]uint64
}

func newStoreStatistics(opt config.ConfProvider) *storeStatistics {
	return &storeStatistics{
		opt:          opt,
		LabelCounter: make(map[string][]uint64),
	}
}

func (s *storeStatistics) observeStoreStatus(store *core.StoreInfo) map[string]float64 {
	result := map[string]float64{
		clusterStatusStoreUpCount:           0,
		clusterStatusStoreDisconnectedCount: 0,
		clusterStatusStoreSlowCount:         0,
		clusterStatusStoreDownCount:         0,
		clusterStatusStoreUnhealthCount:     0,
		clusterStatusStoreOfflineCount:      0,
		clusterStatusStoreTombstoneCount:    0,
		clusterStatusStoreLowSpaceCount:     0,
		clusterStatusStorePreparingCount:    0,
		clusterStatusStoreServingCount:      0,
		clusterStatusStoreRemovingCount:     0,
		clusterStatusStoreRemovedCount:      0,
	}

	// Store state.
	isDown := false
	switch store.GetNodeState() {
	case metapb.NodeState_Preparing, metapb.NodeState_Serving:
		if store.DownTime() >= s.opt.GetMaxStoreDownTime() {
			isDown = true
			result[clusterStatusStoreDownCount]++
		} else if store.IsUnhealthy() {
			result[clusterStatusStoreUnhealthCount]++
		} else if store.IsDisconnected() {
			result[clusterStatusStoreDisconnectedCount]++
		} else if store.IsSlow() {
			result[clusterStatusStoreSlowCount]++
		} else {
			result[clusterStatusStoreUpCount]++
		}
		if store.IsPreparing() {
			result[clusterStatusStorePreparingCount]++
		} else {
			result[clusterStatusStoreServingCount]++
		}
	case metapb.NodeState_Removing:
		result[clusterStatusStoreOfflineCount]++
		result[clusterStatusStoreRemovingCount]++
	case metapb.NodeState_Removed:
		result[clusterStatusStoreTombstoneCount]++
		result[clusterStatusStoreRemovedCount]++
		return result
	}
	if !isDown && store.IsLowSpace(s.opt.GetLowSpaceRatio()) {
		result[clusterStatusStoreLowSpaceCount]++
	}
	return result
}

func (s *storeStatistics) observe(store *core.StoreInfo) {
	for _, k := range s.opt.GetLocationLabels() {
		v := store.GetLabelValue(k)
		if v == "" {
			v = unknown
		}
		key := fmt.Sprintf("%s:%s", k, v)
		// exclude tombstone
		if !store.IsRemoved() {
			s.LabelCounter[key] = append(s.LabelCounter[key], store.GetID())
		}
	}
	storeAddress := store.GetAddress()
	id := strconv.FormatUint(store.GetID(), 10)
	engine := store.Engine()
	storeStatusStats := s.observeStoreStatus(store)
	for statusType, value := range storeStatusStats {
		clusterStatusGauge.WithLabelValues(statusType, engine, id).Set(value)
	}
	// skip tombstone store avoid to overwrite metrics
	if store.GetNodeState() == metapb.NodeState_Removed {
		return
	}

	// Store stats.
	clusterStatusGauge.WithLabelValues(clusterStatusStorageSize, engine, id).Set(float64(store.StorageSize()))
	clusterStatusGauge.WithLabelValues(clusterStatusStorageCapacity, engine, id).Set(float64(store.GetCapacity()))
	clusterStatusGauge.WithLabelValues(clusterStatusRegionCount, engine, id).Set(float64(store.GetRegionCount()))
	clusterStatusGauge.WithLabelValues(clusterStatusLeaderCount, engine, id).Set(float64(store.GetLeaderCount()))
	clusterStatusGauge.WithLabelValues(clusterStatusWitnessCount, engine, id).Set(float64(store.GetWitnessCount()))
	clusterStatusGauge.WithLabelValues(clusterStatusLearnerCount, engine, id).Set(float64(store.GetLearnerCount()))
	limit, ok := store.GetStoreLimit().(*storelimit.SlidingWindows)
	if ok {
		cap := limit.GetCap()
		storeStatusGauge.WithLabelValues(storeAddress, id, "windows_size").Set(float64(cap))
		for i, use := range limit.GetUsed() {
			priority := constant.PriorityLevel(i).String()
			storeStatusGauge.WithLabelValues(storeAddress, id, "windows_used_level_"+priority).Set(float64(use))
		}
	} else {
		storeStatusGauge.DeleteLabelValues(storeAddress, id, "windows_size")
		for i := range constant.PriorityLevelLen {
			priority := constant.PriorityLevel(i).String()
			storeStatusGauge.DeleteLabelValues(storeAddress, id, "windows_used_level_"+priority)
		}
	}

	// TODO: pre-allocate gauge metrics
	storeStatusGauge.WithLabelValues(storeAddress, id, "region_score").Set(store.RegionScore(s.opt.GetRegionScoreFormulaVersion(), s.opt.GetHighSpaceRatio(), s.opt.GetLowSpaceRatio(), 0))
	storeStatusGauge.WithLabelValues(storeAddress, id, "leader_score").Set(store.LeaderScore(s.opt.GetLeaderSchedulePolicy(), 0))
	storeStatusGauge.WithLabelValues(storeAddress, id, "region_size").Set(float64(store.GetRegionSize()))
	storeStatusGauge.WithLabelValues(storeAddress, id, "region_count").Set(float64(store.GetRegionCount()))
	storeStatusGauge.WithLabelValues(storeAddress, id, "leader_size").Set(float64(store.GetLeaderSize()))
	storeStatusGauge.WithLabelValues(storeAddress, id, "leader_count").Set(float64(store.GetLeaderCount()))
	storeStatusGauge.WithLabelValues(storeAddress, id, "witness_count").Set(float64(store.GetWitnessCount()))
	storeStatusGauge.WithLabelValues(storeAddress, id, "learner_count").Set(float64(store.GetLearnerCount()))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_available").Set(float64(store.GetAvailable()))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_used").Set(float64(store.GetUsedSize()))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_capacity").Set(float64(store.GetCapacity()))
	slowTrend := store.GetSlowTrend()
	if slowTrend != nil {
		storeStatusGauge.WithLabelValues(storeAddress, id, "store_slow_trend_cause_value").Set(slowTrend.CauseValue)
		storeStatusGauge.WithLabelValues(storeAddress, id, "store_slow_trend_cause_rate").Set(slowTrend.CauseRate)
		storeStatusGauge.WithLabelValues(storeAddress, id, "store_slow_trend_result_value").Set(slowTrend.ResultValue)
		storeStatusGauge.WithLabelValues(storeAddress, id, "store_slow_trend_result_rate").Set(slowTrend.ResultRate)
	}
}

// ObserveHotStat records the hot region metrics for the store.
func ObserveHotStat(store *core.StoreInfo, stats *StoresStats) {
	// A store's RollingStoreStats can be recreated after bury by a StoreHeartbeat
	// that was already in flight (HandleStoreHeartbeat only rejects a fully
	// unknown store, not a tombstoned one). Without this check, that would make
	// this function keep republishing storeStatusGauge every collection tick for
	// as long as the entry exists, up to 30 days until final removal, instead of
	// stopping once the store is known tombstoned like observe() already does.
	if store.IsRemoved() {
		return
	}
	// Store flows.
	storeAddress := store.GetAddress()
	id := strconv.FormatUint(store.GetID(), 10)
	storeFlowStats := stats.GetRollingStoreStats(store.GetID())
	if storeFlowStats == nil || store.IsDisconnected() {
		// Keep publishing zero loads while heartbeats are missing, even after
		// unhealthy stores have been removed from the statistics cache.
		storeFlowStats = newRollingStoreStats()
	}

	storeStatusGauge.WithLabelValues(storeAddress, id, "store_write_rate_bytes").Set(storeFlowStats.GetLoad(utils.StoreWriteBytes))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_read_rate_bytes").Set(storeFlowStats.GetLoad(utils.StoreReadBytes))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_write_rate_keys").Set(storeFlowStats.GetLoad(utils.StoreWriteKeys))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_read_rate_keys").Set(storeFlowStats.GetLoad(utils.StoreReadKeys))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_write_query_rate").Set(storeFlowStats.GetLoad(utils.StoreWriteQuery))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_read_query_rate").Set(storeFlowStats.GetLoad(utils.StoreReadQuery))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_read_cpu_usage").Set(storeFlowStats.GetLoad(utils.StoreReadCPU))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_cpu_usage").Set(storeFlowStats.GetLoad(utils.StoreCPUUsage))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_disk_read_rate").Set(storeFlowStats.GetLoad(utils.StoreDiskReadRate))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_disk_write_rate").Set(storeFlowStats.GetLoad(utils.StoreDiskWriteRate))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_regions_write_rate_bytes").Set(storeFlowStats.GetLoad(utils.StoreRegionsWriteBytes))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_regions_write_rate_keys").Set(storeFlowStats.GetLoad(utils.StoreRegionsWriteKeys))

	storeStatusGauge.WithLabelValues(storeAddress, id, "store_write_rate_bytes_instant").Set(storeFlowStats.GetInstantLoad(utils.StoreWriteBytes))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_read_rate_bytes_instant").Set(storeFlowStats.GetInstantLoad(utils.StoreReadBytes))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_write_rate_keys_instant").Set(storeFlowStats.GetInstantLoad(utils.StoreWriteKeys))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_read_rate_keys_instant").Set(storeFlowStats.GetInstantLoad(utils.StoreReadKeys))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_write_query_rate_instant").Set(storeFlowStats.GetInstantLoad(utils.StoreWriteQuery))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_read_query_rate_instant").Set(storeFlowStats.GetInstantLoad(utils.StoreReadQuery))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_read_cpu_usage_instant").Set(storeFlowStats.GetInstantLoad(utils.StoreReadCPU))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_regions_write_rate_bytes_instant").Set(storeFlowStats.GetInstantLoad(utils.StoreRegionsWriteBytes))
	storeStatusGauge.WithLabelValues(storeAddress, id, "store_regions_write_rate_keys_instant").Set(storeFlowStats.GetInstantLoad(utils.StoreRegionsWriteKeys))
}

func (s *storeStatistics) collect() {
	placementStatusGauge.Reset()

	// Current scheduling configurations of the cluster
	configs := make(map[string]float64)
	configs["leader-schedule-limit"] = float64(s.opt.GetLeaderScheduleLimit())
	configs["region-schedule-limit"] = float64(s.opt.GetRegionScheduleLimit())
	configs["merge-schedule-limit"] = float64(s.opt.GetMergeScheduleLimit())
	configs["replica-schedule-limit"] = float64(s.opt.GetReplicaScheduleLimit())
	configs["affinity-schedule-limit"] = float64(s.opt.GetAffinityScheduleLimit())
	configs["split-scatter-schedule-limit"] = float64(s.opt.GetSplitScatterScheduleLimit())
	configs["max-replicas"] = float64(s.opt.GetMaxReplicas())
	configs["high-space-ratio"] = s.opt.GetHighSpaceRatio()
	configs["low-space-ratio"] = s.opt.GetLowSpaceRatio()
	configs["tolerant-size-ratio"] = s.opt.GetTolerantSizeRatio()
	configs["hot-region-schedule-limit"] = float64(s.opt.GetHotRegionScheduleLimit())
	configs["hot-region-cache-hits-threshold"] = float64(s.opt.GetHotRegionCacheHitsThreshold())
	configs["max-pending-peer-count"] = float64(s.opt.GetMaxPendingPeerCount())
	configs["max-snapshot-count"] = float64(s.opt.GetMaxSnapshotCount())
	configs["max-merge-region-size"] = float64(s.opt.GetMaxMergeRegionSize())
	configs["max-merge-region-keys"] = float64(s.opt.GetMaxMergeRegionKeys())
	configs["max-affinity-merge-region-size"] = float64(s.opt.GetMaxAffinityMergeRegionSize())
	configs["region-max-size"] = float64(s.opt.GetRegionMaxSize())
	configs["region-split-size"] = float64(s.opt.GetRegionSplitSize())
	configs["region-split-keys"] = float64(s.opt.GetRegionSplitKeys())
	configs["region-max-keys"] = float64(s.opt.GetRegionMaxKeys())

	var enableMakeUpReplica, enableRemoveDownReplica, enableRemoveExtraReplica, enableReplaceOfflineReplica float64
	if s.opt.IsMakeUpReplicaEnabled() {
		enableMakeUpReplica = 1
	}
	if s.opt.IsRemoveDownReplicaEnabled() {
		enableRemoveDownReplica = 1
	}
	if s.opt.IsRemoveExtraReplicaEnabled() {
		enableRemoveExtraReplica = 1
	}
	if s.opt.IsReplaceOfflineReplicaEnabled() {
		enableReplaceOfflineReplica = 1
	}

	configs["enable-makeup-replica"] = enableMakeUpReplica
	configs["enable-remove-down-replica"] = enableRemoveDownReplica
	configs["enable-remove-extra-replica"] = enableRemoveExtraReplica
	configs["enable-replace-offline-replica"] = enableReplaceOfflineReplica

	for typ, value := range configs {
		configStatusGauge.WithLabelValues(typ).Set(value)
	}

	for name, stores := range s.LabelCounter {
		for _, storeID := range stores {
			placementStatusGauge.WithLabelValues(labelType, name, strconv.FormatUint(storeID, 10)).Set(1)
		}
	}

	for storeID, limit := range s.opt.GetStoresLimit() {
		id := strconv.FormatUint(storeID, 10)
		StoreLimitGauge.WithLabelValues(id, "add-peer").Set(limit.AddPeer)
		StoreLimitGauge.WithLabelValues(id, "remove-peer").Set(limit.RemovePeer)
		StoreLimitGauge.WithLabelValues(id, "transfer-leader-in").Set(limit.TransferLeaderIn)
	}
}

// ResetStoreStatistics resets the metrics of store.
// Matches on the store label alone, not address: PD allows an existing store ID to
// change address (e.g. after a TiKV restart with a new IP), so requiring the current
// address to match as well would permanently leak any series recorded under a
// previous address.
func ResetStoreStatistics(id string) {
	storeStatusGauge.DeletePartialMatch(utils.SingleLabel("store", id))
	// placementStatusGauge's "name" label is an arbitrary, unbounded label-rule
	// name (unlike clusterStatusGauge's small, fixed engine set below), so an
	// exact DeleteLabelValues per combination isn't feasible here either --
	// same tradeoff as storeStatusGauge above.
	placementStatusGauge.DeletePartialMatch(utils.SingleLabel("store", id))
	// clusterStatusGauge's complete label tuples are bounded by the two
	// possible core.StoreInfo.Engine() outputs, so an exact DeleteLabelValues
	// per (type, engine) is enough to cover every series for this store --
	// unlike DeletePartialMatch, it doesn't lock and scan the whole vector,
	// which matters when many stores are tombstoned around the same time.
	for _, m := range storeStats {
		clusterStatusGauge.DeleteLabelValues(m, core.EngineTiKV, id)
		clusterStatusGauge.DeleteLabelValues(m, core.EngineTiFlash, id)
	}
	// mcs never cleaned StoreLimitGauge on its own: unlike the classic path's
	// RemoveStoreLimit, the mcs scheduling service has no store-limit config
	// of its own to persist a removal for. Deleting it here, alongside
	// everything else this function already covers, closes that gap for
	// both classic (redundant with RemoveStoreLimit, harmless) and mcs.
	StoreLimitGauge.DeleteLabelValues(id, "add-peer")
	StoreLimitGauge.DeleteLabelValues(id, "remove-peer")
	StoreLimitGauge.DeleteLabelValues(id, "transfer-leader-in")
}

type storeStatisticsMap struct {
	opt   config.ConfProvider
	stats *storeStatistics
}

// NewStoreStatisticsMap creates a new storeStatisticsMap.
func NewStoreStatisticsMap(opt config.ConfProvider) *storeStatisticsMap {
	return &storeStatisticsMap{
		opt:   opt,
		stats: newStoreStatistics(opt),
	}
}

// Observe observes the store.
func (m *storeStatisticsMap) Observe(store *core.StoreInfo) {
	m.stats.observe(store)
}

// Collect collects the metrics.
func (m *storeStatisticsMap) Collect() {
	m.stats.collect()
}

// Reset resets the metrics.
func Reset() {
	storeStatusGauge.Reset()
	placementStatusGauge.Reset()
	clusterStatusGauge.Reset()
	StoreLimitGauge.Reset()
	ResetRegionStatsMetrics()
	ResetLabelStatsMetrics()
	ResetHotCacheStatusMetrics()
}
