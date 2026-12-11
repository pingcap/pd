// Copyright 2019 TiKV Project Authors.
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

package cluster

import "github.com/prometheus/client_golang/prometheus"

var (
	healthStatusGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "pd",
			Subsystem: "cluster",
			Name:      "health_status",
			Help:      "Status of the cluster.",
		}, []string{"name"})

	regionEventCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "pd",
			Subsystem: "cluster",
			Name:      "region_event",
			Help:      "Counter of the region event",
		}, []string{"event"})

	updateStoreStatsGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "pd",
			Subsystem: "cluster",
			Name:      "update_stores_stats_time",
			Help:      "Time spent of updating store stats.",
		})

	clusterStateCPUGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "pd",
			Subsystem: "server",
			Name:      "cluster_state_cpu_usage",
			Help:      "CPU usage to determine the cluster state",
		})
	clusterStateCurrent = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "pd",
			Subsystem: "server",
			Name:      "cluster_state_current",
			Help:      "Current state of the cluster",
		}, []string{"state"})

	storeSyncConfigEvent = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "pd",
			Subsystem: "cluster",
			Name:      "store_sync",
			Help:      "The state of store sync config",
		}, []string{"address", "state"})

	storeTriggerNetworkSlowEvict = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "pd",
			Subsystem: "cluster",
			Name:      "store_trigger_network_slow_evict",
			Help:      "The count of store trigger network slow evict",
		}, []string{"store"})

	raftClusterStartDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "pd",
			Subsystem: "cluster",
			Name:      "raftcluster_start_duration_seconds",
			Help:      "Bucketed histogram of processing time (s) of raft cluster start.",
			Buckets:   prometheus.ExponentialBuckets(0.001, 2, 13), // 1ms ~ 4s
		}, []string{"type"})

	// columnarSyncRejectedTotal counts reports or keyspaces that were not
	// written. reason is invalid, keyspace_not_found, keyspace_disabled, or
	// keyspace_inactive. A disabled keyspace still advances the watermark.
	columnarSyncRejectedTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "pd",
			Subsystem: "cluster",
			Name:      "columnar_sync_rejected_total",
			Help:      "Columnar sync reports or keyspaces dropped before metering.",
		}, []string{"reason"})

	// columnarSyncDuplicateKeyspaceTotal counts extra copies of one keyspace
	// inside a single report. The larger value is kept and the heartbeat still succeeds.
	columnarSyncDuplicateKeyspaceTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace: "pd",
			Subsystem: "cluster",
			Name:      "columnar_sync_duplicate_keyspace_total",
			Help:      "Extra occurrences of the same keyspace in one columnar sync report.",
		})

	// columnarSyncOlderGenerationTotal counts reports ignored because the store
	// start_time is older than the generation this PD leader term already tracks.
	// store is the store id. The previous and current start_time stay in the log.
	columnarSyncOlderGenerationTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "pd",
			Subsystem: "cluster",
			Name:      "columnar_sync_older_generation_total",
			Help:      "Columnar sync reports ignored because the store start_time went backward.",
		}, []string{"store"})
)

func init() {
	prometheus.MustRegister(regionEventCounter)
	prometheus.MustRegister(healthStatusGauge)
	prometheus.MustRegister(clusterStateCPUGauge)
	prometheus.MustRegister(clusterStateCurrent)
	prometheus.MustRegister(storeSyncConfigEvent)
	prometheus.MustRegister(updateStoreStatsGauge)
	prometheus.MustRegister(storeTriggerNetworkSlowEvict)
	prometheus.MustRegister(raftClusterStartDuration)
	prometheus.MustRegister(columnarSyncRejectedTotal)
	prometheus.MustRegister(columnarSyncDuplicateKeyspaceTotal)
	prometheus.MustRegister(columnarSyncOlderGenerationTotal)
}
