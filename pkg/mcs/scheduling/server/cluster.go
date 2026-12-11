// Copyright 2023 TiKV Project Authors.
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
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/schedulingpb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/cluster"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	mcsaffinity "github.com/tikv/pd/pkg/mcs/scheduling/server/affinity"
	"github.com/tikv/pd/pkg/mcs/scheduling/server/config"
	"github.com/tikv/pd/pkg/mcs/scheduling/server/meta"
	"github.com/tikv/pd/pkg/mcs/scheduling/server/rule"
	"github.com/tikv/pd/pkg/ratelimit"
	"github.com/tikv/pd/pkg/response"
	"github.com/tikv/pd/pkg/schedule"
	"github.com/tikv/pd/pkg/schedule/affinity"
	sc "github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/filter"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	"github.com/tikv/pd/pkg/schedule/keyrange"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/schedule/scatter"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/schedule/splitter"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/slice"
	"github.com/tikv/pd/pkg/statistics"
	"github.com/tikv/pd/pkg/statistics/buckets"
	"github.com/tikv/pd/pkg/statistics/utils"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/logutil"
)

// Cluster is used to manage all information for scheduling purpose.
type Cluster struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	*core.BasicCluster
	persistConfig   *config.PersistConfig
	ruleManager     *placement.RuleManager
	keyRangeManager *keyrange.Manager
	labelerManager  *labeler.RegionLabeler
	affinityManager *affinity.Manager
	regionStats     *statistics.RegionStatistics
	labelStats      *statistics.LabelStatistics
	hotStat         *statistics.HotStat
	// runtimeMu protects the runtime resources which are created after the cluster is created,
	// and cleaned up before the cluster is closed.
	runtimeMu         sync.RWMutex
	storage           storage.Storage
	hbStreams         *hbstream.HeartbeatStreams
	metaWatcher       *meta.Watcher
	configWatcher     *config.Watcher
	ruleWatcher       *rule.Watcher
	affinityWatcher   *mcsaffinity.Watcher
	keyspaceWatcher   *keyspace.BoundaryWatcher
	keyspaceCache     keyspace.BoundaryCache
	coordinator       *schedule.Coordinator
	checkMembershipCh chan struct{}
	pdLeader          atomic.Pointer[pdLeaderClient]
	running           atomic.Bool

	backendAddress string
	httpClient     *http.Client

	// heartbeatRunner is used to process the subtree update task asynchronously.
	heartbeatRunner ratelimit.Runner
	// miscRunner is used to process the statistics and persistent tasks asynchronously.
	miscRunner ratelimit.Runner
	// logRunner is used to process the log asynchronously.
	logRunner ratelimit.Runner
}

type pdLeaderClient struct {
	client pdpb.PDClient
	url    string
}

const (
	regionLabelGCInterval = time.Hour
	requestTimeout        = 3 * time.Second
	requestInterval       = 10 * time.Second

	// minSnapshotDurationSec is the minimum duration that a store can tolerate.
	minSnapshotDurationSec = 5

	// heartbeat relative const
	heartbeatTaskRunner = "heartbeat-task-runner"
	miscTaskRunner      = "misc-task-runner"
	logTaskRunner       = "log-task-runner"
)

var syncRunner = ratelimit.NewSyncRunner()

// NewCluster creates a new cluster.
func NewCluster(
	parentCtx context.Context,
	persistConfig *config.PersistConfig,
	storage storage.Storage,
	basicCluster *core.BasicCluster,
	hbStreams *hbstream.HeartbeatStreams,
	checkMembershipCh chan struct{},
	httpClient *http.Client,
	backendAddress string,
) (*Cluster, error) {
	ctx, cancel := context.WithCancel(parentCtx)
	labelerManager, err := labeler.NewRegionLabeler(ctx, storage, regionLabelGCInterval)
	if err != nil {
		storage.Close()
		hbStreams.Close()
		cancel()
		return nil, err
	}
	ruleManager := placement.NewRuleManager(ctx, storage, basicCluster, persistConfig)
	affinityManager, err := affinity.NewManager(ctx, storage, basicCluster, persistConfig, labelerManager)
	if err != nil {
		storage.Close()
		hbStreams.Close()
		cancel()
		return nil, err
	}
	c := &Cluster{
		ctx:               ctx,
		cancel:            cancel,
		BasicCluster:      basicCluster,
		ruleManager:       ruleManager,
		keyRangeManager:   keyrange.NewManager(),
		labelerManager:    labelerManager,
		affinityManager:   affinityManager,
		persistConfig:     persistConfig,
		hotStat:           statistics.NewHotStat(ctx, basicCluster),
		labelStats:        statistics.NewLabelStatistics(),
		regionStats:       statistics.NewRegionStatistics(basicCluster, persistConfig, ruleManager),
		storage:           storage,
		hbStreams:         hbStreams,
		checkMembershipCh: checkMembershipCh,
		httpClient:        httpClient,
		backendAddress:    backendAddress,

		heartbeatRunner: ratelimit.NewConcurrentRunner(heartbeatTaskRunner, ratelimit.NewConcurrencyLimiter(uint64(runtime.NumCPU()*2)), time.Minute),
		miscRunner:      ratelimit.NewConcurrentRunner(miscTaskRunner, ratelimit.NewConcurrencyLimiter(uint64(runtime.NumCPU()*2)), time.Minute),
		logRunner:       ratelimit.NewConcurrentRunner(logTaskRunner, ratelimit.NewConcurrencyLimiter(uint64(runtime.NumCPU()*2)), time.Minute),
	}
	// PD stores the affinity targets this service decides, like all other affinity metadata.
	affinityManager.SetTargetWriter(mcsaffinity.NewTargetWriter(httpClient, c.getPDLeaderURL, c.triggerMembershipCheck))

	c.coordinator = schedule.NewCoordinator(ctx, c, hbStreams)
	err = c.ruleManager.Initialize(persistConfig.GetMaxReplicas(), persistConfig.GetLocationLabels(), persistConfig.GetIsolationLevel(), true)
	if err != nil {
		storage.Close()
		hbStreams.Close()
		cancel()
		return nil, err
	}
	return c, nil
}

// GetCoordinator returns the coordinator
func (c *Cluster) GetCoordinator() *schedule.Coordinator {
	return c.coordinator
}

// GetHotStat gets hot stat.
func (c *Cluster) GetHotStat() *statistics.HotStat {
	return c.hotStat
}

// GetStoresStats returns stores' statistics from cluster.
// And it will be unnecessary to filter unhealthy store, because it has been solved in process heartbeat
func (c *Cluster) GetStoresStats() *statistics.StoresStats {
	return c.hotStat.StoresStats
}

// GetRegionStats gets region statistics.
func (c *Cluster) GetRegionStats() *statistics.RegionStatistics {
	return c.regionStats
}

// GetLabelStats gets label statistics.
func (c *Cluster) GetLabelStats() *statistics.LabelStatistics {
	return c.labelStats
}

// GetBasicCluster returns the basic cluster.
func (c *Cluster) GetBasicCluster() *core.BasicCluster {
	if c == nil {
		return nil
	}
	return c.BasicCluster
}

// GetSharedConfig returns the shared config.
func (c *Cluster) GetSharedConfig() sc.SharedConfigProvider {
	return c.persistConfig
}

// GetRuleManager returns the rule manager.
func (c *Cluster) GetRuleManager() *placement.RuleManager {
	return c.ruleManager
}

// GetKeyRangeManager returns the key range manager
func (c *Cluster) GetKeyRangeManager() *keyrange.Manager {
	return c.keyRangeManager
}

// GetRegionLabeler returns the region labeler.
func (c *Cluster) GetRegionLabeler() *labeler.RegionLabeler {
	return c.labelerManager
}

// GetAffinityManager returns the affinity manager.
func (c *Cluster) GetAffinityManager() *affinity.Manager {
	return c.affinityManager
}

// GetKeyspaceBoundaryCache returns the keyspace boundary cache.
func (c *Cluster) GetKeyspaceBoundaryCache() *keyspace.BoundaryCache {
	return &c.keyspaceCache
}

// GetKeyspaceBoundaryIDs looks up both boundary modes for standalone scheduling.
func (c *Cluster) GetKeyspaceBoundaryIDs(raw, txn *keyspace.IDRange, limit int, includeUnknown bool) (rawIDs, txnIDs []uint32, ready bool) {
	return c.keyspaceCache.Lookup(raw, txn, limit, c.persistConfig.GetKeyspaceFallbackKeyType(), includeUnknown)
}

// GetRegionSplitter returns the region splitter.
func (c *Cluster) GetRegionSplitter() *splitter.RegionSplitter {
	return c.coordinator.GetRegionSplitter()
}

// GetRegionScatterer returns the region scatter.
func (c *Cluster) GetRegionScatterer() *scatter.RegionScatterer {
	return c.coordinator.GetRegionScatterer()
}

// GetStoresLoads returns load stats of all stores.
func (c *Cluster) GetStoresLoads() map[uint64]statistics.StoreKindLoads {
	return c.hotStat.GetStoresLoads()
}

// GetStoreReadCPURecentMax returns the recent max read CPU usage of a store.
func (c *Cluster) GetStoreReadCPURecentMax(storeID uint64) float64 {
	return c.hotStat.GetStoreReadCPURecentMax(storeID)
}

// IsRegionHot checks if a region is in hot state.
func (c *Cluster) IsRegionHot(region *core.RegionInfo) bool {
	return c.hotStat.IsRegionHot(region, c.persistConfig.GetHotRegionCacheHitsThreshold())
}

// GetHotPeerStat returns hot peer stat with specified regionID and storeID.
func (c *Cluster) GetHotPeerStat(rw utils.RWType, regionID, storeID uint64) *statistics.HotPeerStat {
	return c.hotStat.GetHotPeerStat(rw, regionID, storeID)
}

// GetHotPeerStats returns the read or write statistics for hot regions.
// It returns a map where the keys are store IDs and the values are slices of HotPeerStat.
// The result only includes peers that are hot enough.
// GetHotPeerStats is a thread-safe method.
func (c *Cluster) GetHotPeerStats(rw utils.RWType) map[uint64][]*statistics.HotPeerStat {
	threshold := c.persistConfig.GetHotRegionCacheHitsThreshold()
	if rw == utils.Read {
		// As read stats are reported by store heartbeat, the threshold needs to be adjusted.
		threshold = c.persistConfig.GetHotRegionCacheHitsThreshold() *
			(utils.RegionHeartBeatReportInterval / utils.StoreHeartBeatReportInterval)
	}
	return c.hotStat.GetHotPeerStats(rw, threshold)
}

// BucketsStats returns hot region's buckets stats.
func (c *Cluster) BucketsStats(degree int, regionIDs ...uint64) map[uint64][]*buckets.BucketStat {
	return c.hotStat.BucketsStats(degree, regionIDs...)
}

// GetStorage returns the storage.
func (c *Cluster) GetStorage() storage.Storage {
	if c == nil {
		return nil
	}
	c.runtimeMu.RLock()
	defer c.runtimeMu.RUnlock()
	return c.storage
}

// GetHeartbeatStreams returns the heartbeat streams.
func (c *Cluster) GetHeartbeatStreams() *hbstream.HeartbeatStreams {
	if c == nil {
		return nil
	}
	c.runtimeMu.RLock()
	defer c.runtimeMu.RUnlock()
	return c.hbStreams
}

// GetMetaWatcher returns the meta watcher.
func (c *Cluster) GetMetaWatcher() *meta.Watcher {
	if c == nil {
		return nil
	}
	c.runtimeMu.RLock()
	defer c.runtimeMu.RUnlock()
	return c.metaWatcher
}

// SetRuntimeResources installs the cluster-scoped runtime resources after they are created.
func (c *Cluster) SetRuntimeResources(
	metaWatcher *meta.Watcher,
	configWatcher *config.Watcher,
	ruleWatcher *rule.Watcher,
	affinityWatcher *mcsaffinity.Watcher,
	keyspaceWatcher *keyspace.BoundaryWatcher,
) {
	c.runtimeMu.Lock()
	defer c.runtimeMu.Unlock()
	c.metaWatcher = metaWatcher
	c.configWatcher = configWatcher
	c.ruleWatcher = ruleWatcher
	c.affinityWatcher = affinityWatcher
	c.keyspaceWatcher = keyspaceWatcher
	metaWatcher.SetOnStoreTombstoned(func(storeID uint64) {
		c.hotStat.RemoveRollingStoreStats(storeID)
		c.ruleManager.RemoveStoreCache(storeID)
		DeleteStoreMetrics(strconv.FormatUint(storeID, 10))
	})
}

func (c *Cluster) stopCluster() {
	c.StopBackgroundJobs()
	c.cleanupRuntimeResources()
}

func (c *Cluster) cleanupRuntimeResources() {
	c.runtimeMu.Lock()
	affinityWatcher := c.affinityWatcher
	ruleWatcher := c.ruleWatcher
	metaWatcher := c.metaWatcher
	configWatcher := c.configWatcher
	keyspaceWatcher := c.keyspaceWatcher
	hbStreams := c.hbStreams
	storage := c.storage
	c.affinityWatcher = nil
	c.ruleWatcher = nil
	c.metaWatcher = nil
	c.configWatcher = nil
	c.keyspaceWatcher = nil
	c.hbStreams = nil
	c.storage = nil
	c.runtimeMu.Unlock()

	now := time.Now()
	if affinityWatcher != nil {
		affinityWatcher.Close()
	}
	if ruleWatcher != nil {
		ruleWatcher.Close()
	}
	if metaWatcher != nil {
		metaWatcher.Close()
	}
	if configWatcher != nil {
		configWatcher.Close()
	}
	if keyspaceWatcher != nil {
		keyspaceWatcher.Close()
	}
	if storage != nil {
		storage.Close()
	}
	if hbStreams != nil {
		start := time.Now()
		hbStreams.Close()
		log.Info("close stream takes", zap.Duration("cost", time.Since(start)))
	}
	log.Info("clean up runtime resources takes", zap.Duration("cost", time.Since(now)))
}

// GetCheckerConfig returns the checker config.
func (c *Cluster) GetCheckerConfig() sc.CheckerConfigProvider { return c.persistConfig }

// GetSchedulerConfig returns the scheduler config.
func (c *Cluster) GetSchedulerConfig() sc.SchedulerConfigProvider { return c.persistConfig }

// GetStoreConfig returns the store config.
func (c *Cluster) GetStoreConfig() sc.StoreConfigProvider { return c.persistConfig }

// AllocID allocates new IDs.
func (c *Cluster) AllocID(count uint32) (uint64, uint32, error) {
	return c.allocIDWithContext(c.ctx, count)
}

func (c *Cluster) allocIDWithContext(ctx context.Context, count uint32) (uint64, uint32, error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	client, err := c.getPDLeaderClient()
	if err != nil {
		return 0, 0, err
	}
	rpcCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	req := &pdpb.AllocIDRequest{Header: &pdpb.RequestHeader{ClusterId: keypath.ClusterID()}, Count: count}

	failpoint.Inject("allocIDNonBatch", func() {
		req = &pdpb.AllocIDRequest{Header: &pdpb.RequestHeader{ClusterId: keypath.ClusterID()}}
	})
	resp, err := client.AllocID(rpcCtx, req)
	if err != nil {
		if ctx.Err() == nil {
			c.triggerMembershipCheck()
		}
		return 0, 0, err
	}
	if err := rpcCtx.Err(); err != nil {
		return 0, 0, err
	}
	if err := resp.GetHeader().GetError(); err != nil {
		return 0, 0, errors.New(err.String())
	}
	return resp.GetId(), resp.GetCount(), nil
}

func (c *Cluster) getPDLeaderClient() (pdpb.PDClient, error) {
	cli := c.pdLeader.Load()
	if cli == nil {
		c.triggerMembershipCheck()
		return nil, errors.New("PD leader is not found")
	}
	return cli.client, nil
}

func (c *Cluster) getPDLeaderURL() (string, error) {
	leader := c.pdLeader.Load()
	if leader == nil || leader.url == "" {
		return "", errors.New("PD leader is not found")
	}
	return leader.url, nil
}

func (c *Cluster) triggerMembershipCheck() {
	select {
	case c.checkMembershipCh <- struct{}{}:
	default: // avoid blocking
	}
}

// SwitchPDLeader switches the PD leader's gRPC client and HTTP URL together.
func (c *Cluster) SwitchPDLeader(new pdpb.PDClient, clientURL string) bool {
	old := c.pdLeader.Load()
	return c.pdLeader.CompareAndSwap(old, &pdLeaderClient{client: new, url: clientURL})
}

func trySend(notifier chan struct{}) {
	select {
	case notifier <- struct{}{}:
	// If the channel is not empty, it means the check is triggered.
	default:
	}
}

// updateScheduler listens on the schedulers updating notifier and manage the scheduler creation and deletion.
func (c *Cluster) updateScheduler() {
	defer logutil.LogPanic()
	defer c.wg.Done()

	// Make sure the coordinator has initialized all the existing schedulers.
	c.waitSchedulersInitialized()
	// Config changes reconcile both additions and removals. A completed
	// removal only needs to retry additions that a reserved name blocked.
	configChanged := make(chan struct{}, 1)
	removalCompleted := make(chan struct{}, 1)
	// Make sure the check will be triggered once later.
	trySend(configChanged)
	c.persistConfig.SetSchedulersUpdatingNotifier(configChanged)
	defer c.persistConfig.ClearSchedulersUpdatingNotifier(configChanged)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		checkRemovals := false
		select {
		case <-c.ctx.Done():
			log.Info("cluster is closing, stop listening the schedulers updating notifier")
			return
		case <-configChanged:
			checkRemovals = true
		case <-removalCompleted:
		}

		if !c.running.Load() {
			select {
			case <-c.ctx.Done():
				log.Info("cluster is closing, stop listening the schedulers updating notifier")
				return
			case <-ticker.C:
				// retry
				trySend(configChanged)
				continue
			}
		}

		log.Info("schedulers updating notifier is triggered, try to update the scheduler")
		var (
			schedulersController   = c.coordinator.GetSchedulersController()
			latestSchedulersConfig = c.persistConfig.GetScheduleConfig().Schedulers
		)
		// Create the newly added schedulers.
		for _, scheduler := range latestSchedulersConfig {
			// Skip the scheduler if it is disabled.
			if scheduler.Disable {
				continue
			}
			schedulerType, ok := types.ConvertOldStrToType[scheduler.Type]
			if !ok {
				log.Error("scheduler not found", zap.String("type", scheduler.Type))
				continue
			}
			s, err := schedulers.CreateScheduler(
				schedulerType,
				c.coordinator.GetOperatorController(),
				c.storage,
				schedulers.ConfigSliceDecoder(schedulerType, scheduler.Args),
				schedulersController.RemoveScheduler,
			)
			if err != nil {
				log.Error("failed to create scheduler",
					zap.String("scheduler-type", scheduler.Type),
					zap.Strings("scheduler-args", scheduler.Args),
					errs.ZapError(err))
				continue
			}
			name := s.GetName()
			if existed, _ := schedulersController.IsSchedulerExisted(name); existed {
				log.Debug("scheduler has already existed, skip adding it",
					zap.String("scheduler-name", name),
					zap.Strings("scheduler-args", scheduler.Args))
				continue
			}
			if err := schedulersController.AddScheduler(s, scheduler.Args...); err != nil {
				log.Error("failed to add scheduler",
					zap.String("scheduler-name", name),
					zap.Strings("scheduler-args", scheduler.Args),
					errs.ZapError(err))
				continue
			}
			log.Info("add scheduler successfully",
				zap.String("scheduler-name", name),
				zap.Strings("scheduler-args", scheduler.Args))
		}
		if !checkRemovals {
			continue
		}
		// Remove the deleted schedulers or disabled schedulers.
		for _, name := range schedulersController.GetSchedulerNames() {
			scheduler := schedulersController.GetScheduler(name)
			if scheduler == nil {
				continue
			}
			oldType := types.SchedulerTypeCompatibleMap[scheduler.GetType()]
			shouldKeep := slice.AnyOf(latestSchedulersConfig, func(i int) bool {
				return latestSchedulersConfig[i].Type == oldType && !latestSchedulersConfig[i].Disable
			})
			if shouldKeep {
				continue
			}
			if err := schedulersController.StartRemoveScheduler(scheduler, removalCompleted); err != nil &&
				!errs.ErrSchedulerNotFound.Equal(err) {
				log.Error("failed to start scheduler removal",
					zap.String("scheduler-name", name),
					errs.ZapError(err))
			}
		}
	}
}

func (c *Cluster) waitSchedulersInitialized() {
	ticker := time.NewTicker(time.Millisecond * 100)
	defer ticker.Stop()
	for {
		if c.coordinator.AreSchedulersInitialized() {
			return
		}
		select {
		case <-c.ctx.Done():
			log.Info("cluster is closing, stop waiting the schedulers initialization")
			return
		case <-ticker.C:
		}
	}
}

// UpdateRegionsLabelLevelStats updates the status of the region label level by types.
func (c *Cluster) UpdateRegionsLabelLevelStats(regions []*core.RegionInfo) {
	for _, region := range regions {
		c.labelStats.Observe(region, c.getStoresWithoutLabelLocked(region, core.EngineKey, core.EngineTiFlash), c.persistConfig.GetLocationLabels())
	}
	c.labelStats.ClearDefunctRegions()
}

func (c *Cluster) getStoresWithoutLabelLocked(region *core.RegionInfo, key, value string) []*core.StoreInfo {
	stores := make([]*core.StoreInfo, 0, len(region.GetPeers()))
	for _, p := range region.GetPeers() {
		if store := c.GetStore(p.GetStoreId()); store != nil && !core.IsStoreContainLabel(store.GetMeta(), key, value) {
			stores = append(stores, store)
		}
	}
	return stores
}

// HandleStoreHeartbeat updates the store status.
func (c *Cluster) HandleStoreHeartbeat(heartbeat *schedulingpb.StoreHeartbeatRequest) error {
	stats := heartbeat.GetStats()
	storeID := stats.GetStoreId()
	store := c.GetStore(storeID)
	if store == nil {
		return errors.Errorf("store %v not found", storeID)
	}

	opts := []core.StoreCreateOption{
		core.SetStoreStats(stats),
		core.SetLastHeartbeatTS(time.Now()),
	}
	if c.persistConfig != nil {
		opts = append(opts, c.persistConfig.SyncStoreLimitOption())
	}
	c.PutStore(store, opts...)
	if snapshotStats := stats.GetSnapshotStats(); len(snapshotStats) > 0 {
		if updatedStore := c.GetStore(storeID); updatedStore != nil {
			for _, stat := range snapshotStats {
				// The duration of a snapshot is the sum of generating and sending it.
				// Floor executing duration at minSnapshotDurationSec so the v2 window
				// can enlarge in time when snapshots complete quickly.
				dur := max(stat.GetSendDurationSec()+stat.GetGenerateDurationSec(), minSnapshotDurationSec)
				// e = executing_duration - waiting_duration = 2*executing_duration - total_duration.
				// Positive e means most time was spent executing (send more snapshots);
				// negative e means most time was spent waiting (send fewer snapshots).
				e := int64(dur)*2 - int64(stat.GetTotalDurationSec())
				updatedStore.Feedback(float64(e))
			}
		}
	}
	c.hotStat.Observe(storeID, stats)
	c.hotStat.FilterUnhealthyStore(c)
	reportInterval := stats.GetInterval()
	interval := reportInterval.GetEndTimestamp() - reportInterval.GetStartTimestamp()

	reportedRegions := make(map[uint64]struct{}, len(stats.GetPeerStats()))
	for _, peerStat := range stats.GetPeerStats() {
		regionID := peerStat.GetRegionId()
		region := c.GetRegion(regionID)
		reportedRegions[regionID] = struct{}{}
		if region == nil {
			log.Warn("discard hot peer stat for unknown region",
				zap.Uint64("region-id", regionID),
				zap.Uint64("store-id", storeID))
			continue
		}
		peer := region.GetStorePeer(storeID)
		if peer == nil {
			log.Warn("discard hot peer stat for unknown region peer",
				zap.Uint64("region-id", regionID),
				zap.Uint64("store-id", storeID))
			continue
		}
		readQueryNum := core.GetReadQueryNum(peerStat.GetQueryStats())
		regionReadCPU := statistics.RegionReadCPUUsage(peerStat)
		loads := []float64{
			utils.RegionReadBytes:     float64(peerStat.GetReadBytes()),
			utils.RegionReadKeys:      float64(peerStat.GetReadKeys()),
			utils.RegionReadQueryNum:  float64(readQueryNum),
			utils.RegionWriteBytes:    0,
			utils.RegionWriteKeys:     0,
			utils.RegionWriteQueryNum: 0,
			utils.RegionReadCPU:       regionReadCPU * float64(interval),
			utils.RegionWriteCPU:      0,
		}
		c.hotStat.CheckReadPeerAsync(region, peer, loads, interval)
	}

	// Here we will compare the reported regions with the previous hot peers to decide if it is still hot.
	c.hotStat.CheckColdPeerAsync(storeID, reportedRegions, interval)
	return nil
}

// runUpdateStoreStats updates store stats periodically.
func (c *Cluster) runUpdateStoreStats() {
	defer logutil.LogPanic()
	defer c.wg.Done()

	ticker := time.NewTicker(9 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-c.ctx.Done():
			log.Info("update store stats background jobs has been stopped")
			return
		case <-ticker.C:
			c.UpdateAllStoreStatus()
		}
	}
}

// runCoordinator runs the main scheduling loop.
func (c *Cluster) runCoordinator() {
	defer logutil.LogPanic()
	defer c.wg.Done()
	c.coordinator.RunUntilStop()
}

// GetPrepareRegionCount returns the count of regions that are in prepare state.
func (c *Cluster) GetPrepareRegionCount() (int, error) {
	return c.getPrepareRegionCountFromPD()
}

func (c *Cluster) getPrepareRegionCountFromPD() (int, error) {
	backendAddresses := strings.Split(c.backendAddress, ",")
	var backendAddress string
	if len(backendAddresses) >= 1 {
		backendAddress = backendAddresses[0]
	}

	url := fmt.Sprintf("%s/pd/api/v1/regions/count", backendAddress)
	ctx, cancel := context.WithTimeout(c.ctx, requestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return 0, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return 0, err
	}

	var regionsInfo response.RegionsInfo
	if err := json.Unmarshal(body, &regionsInfo); err != nil {
		return 0, err
	}
	return regionsInfo.Count, nil
}

func (c *Cluster) runMetricsCollectionJob() {
	defer logutil.LogPanic()
	defer c.wg.Done()

	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-c.ctx.Done():
			log.Info("metrics are reset")
			resetMetrics()
			log.Info("metrics collection job has been stopped")
			return
		case <-ticker.C:
			c.collectMetrics()
		}
	}
}

func (c *Cluster) collectMetrics() {
	statsMap := statistics.NewStoreStatisticsMap(c.persistConfig)
	stores := c.GetStores()
	for _, s := range stores {
		statsMap.Observe(s)
		statistics.ObserveHotStat(s, c.hotStat.StoresStats)
		// Observe/ObserveHotStat write from this snapshot unconditionally, so a
		// concurrent bury or final removal of s between GetStores() above and
		// this write can have its own metric cleanup undone by it. Re-checking
		// right after the write and redoing the cleanup closes that race
		// without needing synchronization with the bury/removal path.
		current := c.GetStore(s.GetID())
		// DeleteClusterStatusMetrics only covers the clusterStatusGauge fields
		// observe() keeps refreshing unconditionally while a store stays
		// tombstoned (store_tombstone_count and friends, self-healing by
		// design); only clean those up once the store is gone for good, or
		// they'd flicker off every tick during a legitimate tombstone period.
		if current == nil {
			statistics.DeleteClusterStatusMetrics(s)
		}
		// ResetStoreStatistics covers storeStatusGauge/storeStats, which
		// observe() itself stops writing as soon as it sees a tombstoned
		// store -- so, unlike the fields above, there's no legitimate write to
		// preserve here once the store is IsRemoved(), not just once it's
		// gone entirely. But storeStatusGauge's cleanup is a DeletePartialMatch
		// full-vector scan, so only pay for it when this iteration's own s was
		// still live (observe(s) could then have written using stale data);
		// once a snapshot correctly shows IsRemoved(), observe() already
		// skipped writing these fields and there's nothing to undo, so a
		// tombstoned store sitting in GetStores() for up to 30 days doesn't
		// cost a scan on every 10s tick.
		if !s.IsRemoved() && (current == nil || current.IsRemoved()) {
			statistics.ResetStoreStatistics(strconv.FormatUint(s.GetID(), 10))
		}
	}
	statsMap.Collect()
	// statsMap.Collect() writes statistics.StoreLimitGauge from its own
	// GetStoresLimit() snapshot, taken independently of stores above and with
	// no cluster reference of its own to re-check against. Reuse the stores
	// snapshot already captured here to catch and undo it. Like
	// ResetStoreStatistics above, a store limit has no legitimate reason to
	// still be configured once the store is tombstoned, so this also checks
	// IsRemoved(), not just full removal.
	for _, s := range stores {
		if store := c.GetStore(s.GetID()); store == nil || store.IsRemoved() {
			id := strconv.FormatUint(s.GetID(), 10)
			statistics.StoreLimitGauge.DeleteLabelValues(id, "add-peer")
			statistics.StoreLimitGauge.DeleteLabelValues(id, "remove-peer")
			statistics.StoreLimitGauge.DeleteLabelValues(id, "transfer-leader-in")
		}
	}

	c.coordinator.GetSchedulersController().CollectSchedulerMetrics()
	c.coordinator.CollectHotSpotMetrics()
	if c.regionStats == nil {
		return
	}
	c.regionStats.Collect()
	c.labelStats.Collect()
	// collect hot cache metrics
	c.hotStat.CollectMetrics()
	// collect the lock metrics
	c.CollectWaitLockMetrics()
}

func resetMetrics() {
	statistics.Reset()
	schedulers.ResetSchedulerMetrics()
	schedule.ResetHotSpotMetrics()
	filter.ResetFilterMetrics()
	hbstream.ResetHeartbeatStreamMetrics()
	ResetStoreMetrics()
}

// StartBackgroundJobs starts background jobs.
func (c *Cluster) StartBackgroundJobs() {
	c.wg.Add(4)
	go c.updateScheduler()
	go c.runUpdateStoreStats()
	go c.runCoordinator()
	go c.runMetricsCollectionJob()
	c.heartbeatRunner.Start(c.ctx)
	c.miscRunner.Start(c.ctx)
	c.logRunner.Start(c.ctx)
	c.running.Store(true)
}

// StopBackgroundJobs stops background jobs, these jobs is created by NewCluster.
func (c *Cluster) StopBackgroundJobs() {
	// always cancel the context to stop the background jobs, even if the cluster is not running, to avoid goroutine leak.
	if c.cancel != nil {
		c.cancel()
	}
	if !c.running.CompareAndSwap(true, false) {
		return
	}
	c.coordinator.Stop()
	c.heartbeatRunner.Stop()
	c.miscRunner.Stop()
	c.logRunner.Stop()
	c.wg.Wait()
	// The config loop can start a removal after the coordinator stops waiting
	// for scheduler loops. Join those removals once the config loop has exited.
	c.coordinator.GetSchedulersController().WaitForRemovals()
}

// IsBackgroundJobsRunning returns whether the background jobs are running. Only for test purpose.
func (c *Cluster) IsBackgroundJobsRunning() bool {
	return c.running.Load()
}

// HandleRegionHeartbeat processes RegionInfo reports from client.
func (c *Cluster) HandleRegionHeartbeat(region *core.RegionInfo) error {
	tracer := core.NewNoopHeartbeatProcessTracer()
	if c.persistConfig.GetScheduleConfig().EnableHeartbeatBreakdownMetrics {
		tracer = core.NewHeartbeatProcessTracer()
	}
	defer tracer.Release()
	var taskRunner, miscRunner, logRunner ratelimit.Runner
	taskRunner, miscRunner, logRunner = syncRunner, syncRunner, syncRunner
	if c.persistConfig.GetScheduleConfig().EnableHeartbeatConcurrentRunner {
		taskRunner = c.heartbeatRunner
		miscRunner = c.miscRunner
		logRunner = c.logRunner
	}
	ctx := &core.MetaProcessContext{
		Context:    c.ctx,
		Tracer:     tracer,
		TaskRunner: taskRunner,
		MiscRunner: miscRunner,
		LogRunner:  logRunner,
	}
	tracer.Begin()
	if err := c.processRegionHeartbeat(ctx, region); err != nil {
		tracer.OnAllStageFinished()
		return err
	}
	tracer.OnAllStageFinished()
	// PD drops scheduling heartbeat responses during a halt. Keep pending split
	// recoveries for heartbeats after scheduling resumes.
	if affinityManager := c.GetAffinityManager(); affinityManager != nil && !c.IsSchedulingHalted() {
		// Unlike GetHeartbeatStreams, the coordinator's streams stay set after the cluster stops.
		affinityManager.MaybeEnableSplit(region, c.coordinator.GetHeartbeatStreams())
	}
	c.coordinator.GetOperatorController().Dispatch(region, operator.DispatchFromHeartBeat, c.coordinator.RecordOpStepWithTTL)
	return nil
}

// processRegionHeartbeat updates the region information.
func (c *Cluster) processRegionHeartbeat(ctx *core.MetaProcessContext, region *core.RegionInfo) error {
	tracer := ctx.Tracer
	origin, _, err := c.PreCheckPutRegion(region)
	tracer.OnPreCheckFinished()
	if err != nil {
		return err
	}
	region.Inherit(origin, c.GetStoreConfig().IsEnableRegionBucket())
	cluster.HandleStatsWithOriginAsync(c, region, origin)
	tracer.OnAsyncHotStatsFinished()
	hasRegionStats := c.regionStats != nil
	// Save to storage if meta is updated, except for flashback.
	// Save to cache if meta or leader is updated, or contains any down/pending peer.
	_, saveCache, _, retained := core.GenerateRegionGuideFunc(true)(ctx, region, origin)
	regionID := region.GetID()
	if !saveCache {
		// Due to some config changes need to update the region stats as well,
		// so we do some extra checks here.
		if hasRegionStats && c.regionStats.RegionStatsNeedUpdate(region) {
			ctx.TaskRunner.RunTask(
				regionID,
				ratelimit.ObserveRegionStatsAsync,
				func(ctx context.Context) {
					cluster.Collect(ctx, c, region)
				},
			)
		}
		// region is not updated to the subtree.
		if origin.GetRef() < 2 {
			ctx.TaskRunner.RunTask(
				regionID,
				ratelimit.UpdateSubTree,
				func(context.Context) {
					c.CheckAndPutSubTree(region)
				},
				ratelimit.WithRetained(true),
			)
		}
		return nil
	}
	tracer.OnSaveCacheBegin()
	var overlaps []*core.RegionInfo
	if saveCache {
		// To prevent a concurrent heartbeat of another region from overriding the up-to-date region info by a stale one,
		// check its validation again here.
		//
		// However, it can't solve the race condition of concurrent heartbeats from the same region.

		// Async task in next PR.
		if overlaps, err = c.CheckAndPutRootTree(ctx, region); err != nil {
			tracer.OnSaveCacheFinished()
			return err
		}
		ctx.TaskRunner.RunTask(
			regionID,
			ratelimit.UpdateSubTree,
			func(context.Context) {
				c.CheckAndPutSubTree(region)
			},
			ratelimit.WithRetained(retained),
		)
		tracer.OnUpdateSubTreeFinished()
		if len(overlaps) > 0 {
			ctx.TaskRunner.RunTask(
				regionID,
				ratelimit.HandleOverlaps,
				func(ctx context.Context) {
					cluster.HandleOverlaps(ctx, c, overlaps)
				},
			)
		}
	}
	tracer.OnSaveCacheFinished()
	if hasRegionStats {
		// handle region stats
		ctx.TaskRunner.RunTask(
			regionID,
			ratelimit.CollectRegionStatsAsync,
			func(ctx context.Context) {
				cluster.Collect(ctx, c, region)
			},
		)
	}

	tracer.OnCollectRegionStatsFinished()
	return nil
}

// HandleRegionBuckets processes region buckets from client
func (c *Cluster) HandleRegionBuckets(b *metapb.Buckets) error {
	applied, err := c.processRegionBuckets(b)
	if err != nil {
		return err
	}
	if applied {
		c.hotStat.CheckAsync(buckets.NewCheckPeerTask(b))
	}
	return nil
}

// processRegionBuckets updates the bucket information. The first return
// value reports whether the report was actually applied, so callers don't
// enqueue hot-bucket work for a report that was ignored because its leader
// is tombstoned.
func (c *Cluster) processRegionBuckets(buckets *metapb.Buckets) (bool, error) {
	region := c.GetRegion(buckets.GetRegionId())
	if region == nil {
		return false, errors.Errorf("region %v not found", buckets.GetRegionId())
	}
	if store := c.GetStore(region.GetLeader().GetStoreId()); store != nil && store.IsRemoved() {
		return false, nil
	}
	// use CAS to update the bucket information.
	// the two request(A:3,B:2) get the same region and need to update the buckets.
	// the A will pass the check and set the version to 3, the B will fail because the region.bucket has changed.
	// the retry should keep the old version and the new version will be set to the region.bucket, like two requests (A:2,B:3).
	for range 3 {
		if success := region.CompareAndSetReportBuckets(buckets); success {
			return true, nil
		}
	}
	return false, nil
}

// IsPrepared return true if the prepare checker is ready.
func (c *Cluster) IsPrepared() bool {
	return c.coordinator.GetPrepareChecker().IsPrepared()
}

// SetPrepared set the prepare check to prepared. Only for test purpose.
func (c *Cluster) SetPrepared() {
	c.coordinator.GetPrepareChecker().SetPrepared()
}

// IsSchedulingHalted returns whether the scheduling is halted.
// Currently, the microservice scheduling is halted when:
//   - The `HaltScheduling` persist option is set to true.
func (c *Cluster) IsSchedulingHalted() bool {
	return c.persistConfig.IsSchedulingHalted()
}
