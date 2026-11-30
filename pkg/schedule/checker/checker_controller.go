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

package checker

import (
	"bytes"
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/cache"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/schedule/config"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/preparecheck"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/logutil"
)

const (
	suspectRegionLimit         = 1024
	checkSuspectRangesInterval = 100 * time.Millisecond
	// DefaultPendingRegionCacheSize is the default length of waiting list.
	DefaultPendingRegionCacheSize = 100000
	// MinPatrolRegionScanLimit is the min limit of regions to scan for a batch.
	// For 1,024,000 regions, patrolRegionScanLimit is 1000, which is max(MinPatrolRegionScanLimit, 1,024,000/patrolRegionPartition)
	// In order to avoid the patrolRegionScanLimit to be too big or too small, it will be limited to [128,8192].
	// It takes about 10s to iterate 1,024,000 regions(with DefaultPatrolRegionInterval=10ms) where other steps are not considered.
	MinPatrolRegionScanLimit = 128
	// MaxPatrolScanRegionLimit is the max limit of regions to scan for a batch.
	MaxPatrolScanRegionLimit = 8192
	patrolRegionPartition    = 1024
	patrolRegionChanLen      = MaxPatrolScanRegionLimit
)

var (
	// WithLabelValues is a heavy operation, define variable to avoid call it every time.
	pendingProcessedRegionsGauge = regionListGauge.WithLabelValues("pending_processed_regions")
	priorityListGauge            = regionListGauge.WithLabelValues("priority_list")
	denyCheckersByLabelerCounter = labeler.LabelerEventCounter.WithLabelValues("checkers", "deny")
)

// Controller is used to manage all checkers.
type Controller struct {
	ctx                     context.Context
	cluster                 sche.CheckerCluster
	conf                    config.CheckerConfigProvider
	opController            *operator.Controller
	learnerChecker          *LearnerChecker
	replicaChecker          *ReplicaChecker
	ruleChecker             *RuleChecker
	splitChecker            *SplitChecker
	mergeChecker            *MergeChecker
	affinityChecker         *AffinityChecker
	jointStateChecker       *JointStateChecker
	priorityInspector       *PriorityInspector
	splitScatter            *splitScatterController
	pendingProcessedRegions *cache.TTLUint64
	suspectKeyRanges        *cache.TTLString // suspect key-range regions that may need fix
	patrolRegionContext     *PatrolRegionContext

	// duration is the duration of the last patrol round.
	// It's exported, so it should be protected by a mutex.
	duration atomic.Value // Store as time.Duration

	// interval is the config interval of patrol regions.
	// It's used to update the ticker, so we need to
	// record it to avoid updating the ticker frequently.
	interval time.Duration
	// workerCount is the count of workers to patrol regions.
	workerCount int
	// patrolRegionScanLimit is the limit of regions to scan.
	// It is calculated by the number of regions.
	patrolRegionScanLimit int
	prepareChecker        *preparecheck.Checker
	metrics               *checkerControllerMetrics
}

// NewController creates a checker controller that is ready to run independently.
func NewController(ctx context.Context, cluster sche.CheckerCluster, conf config.CheckerConfigProvider, opController *operator.Controller) *Controller {
	prepareChecker := preparecheck.NewChecker(cluster.GetPrepareRegionCount)
	prepareChecker.SetPrepared()
	return NewControllerWithPrepareChecker(ctx, cluster, conf, opController, prepareChecker)
}

// NewControllerWithPrepareChecker creates a checker controller using the cluster's shared readiness checker.
func NewControllerWithPrepareChecker(ctx context.Context, cluster sche.CheckerCluster, conf config.CheckerConfigProvider, opController *operator.Controller, prepareChecker *preparecheck.Checker) *Controller {
	pendingProcessedRegions := cache.NewIDTTL(ctx, time.Minute, 3*time.Minute)
	ruleManager := cluster.GetRuleManager()
	c := &Controller{
		ctx:                     ctx,
		cluster:                 cluster,
		conf:                    conf,
		opController:            opController,
		learnerChecker:          NewLearnerChecker(cluster),
		replicaChecker:          NewReplicaChecker(cluster, conf, pendingProcessedRegions),
		ruleChecker:             NewRuleChecker(ctx, cluster, ruleManager, pendingProcessedRegions),
		splitChecker:            NewSplitChecker(cluster, ruleManager, cluster.GetRegionLabeler()),
		mergeChecker:            NewMergeChecker(ctx, cluster, conf),
		affinityChecker:         NewAffinityChecker(ctx, cluster, conf),
		jointStateChecker:       NewJointStateChecker(cluster),
		priorityInspector:       NewPriorityInspector(cluster, conf),
		pendingProcessedRegions: pendingProcessedRegions,
		suspectKeyRanges:        cache.NewStringTTL(ctx, time.Minute, 3*time.Minute),
		patrolRegionContext:     &PatrolRegionContext{},
		interval:                cluster.GetCheckerConfig().GetPatrolRegionInterval(),
		patrolRegionScanLimit:   calculateScanLimit(cluster),
		prepareChecker:          prepareChecker,
		metrics:                 newCheckerControllerMetrics(),
	}
	c.splitScatter = newSplitScatterController(ctx, cluster, opController, c.AddPendingProcessedRegions)
	c.duration.Store(time.Duration(0))
	return c
}

// PatrolRegions is used to scan regions.
// The checkers will check these regions to decide if they need to do some operations.
func (c *Controller) PatrolRegions() {
	c.patrolRegionContext.init(c.ctx)
	c.patrolRegionContext.startPatrolRegionWorkers(c)
	defer c.splitScatter.clearPendingSplitScatter()
	defer c.patrolRegionContext.stop()
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	start := time.Now()
	var (
		key     []byte
		regions []*core.RegionInfo
	)
	for {
		select {
		case <-ticker.C:
			failpoint.Inject("skipPatrolRegions", func() {
				failpoint.Continue()
			})
			c.updateTickerIfNeeded(ticker)
			c.updatePatrolWorkersIfNeeded()
			if !c.prepareChecker.IsPrepared() {
				continue
			}
			if c.cluster.IsSchedulingHalted() {
				for len(c.patrolRegionContext.regionChan) > 0 {
					<-c.patrolRegionContext.regionChan
				}
				log.Debug("skip patrol regions due to scheduling is halted")
				continue
			}
			c.metrics.patrolRegionChannelSize.Set(float64(len(c.patrolRegionContext.regionChan)))

			// wait for the regionChan to be drained
			waitDrainChanel := time.Now()
			if len(c.patrolRegionContext.regionChan) > 0 {
				c.metrics.patrolPhaseHistograms[phaseWaitForChannel].Observe(time.Since(waitDrainChanel).Seconds())
				continue
			}

			// Check priority regions and pending processed regions first.
			measure(c.metrics.patrolPhaseHistograms[phaseCheckPriority], func() {
				c.checkPriorityRegions()
			})

			measure(c.metrics.patrolPhaseHistograms[phaseCheckPending], func() {
				c.checkPendingProcessedRegions()
			})

			measure(c.metrics.patrolPhaseHistograms[phaseDispatchSplitScatter], func() {
				c.dispatchSplitScatterRegions()
			})
			failpoint.InjectCall("afterSplitScatterDispatch")

			measure(c.metrics.patrolPhaseHistograms[phaseScanRegions], func() {
				key, regions = c.checkRegions(key)
			})
			if len(regions) == 0 {
				continue
			}
			// Updates the label level isolation statistics.
			measure(c.metrics.patrolPhaseHistograms[phaseUpdateLabel], func() {
				c.cluster.UpdateRegionsLabelLevelStats(regions)
			})
			// When the key is nil, it means that the scan is finished.
			if len(key) == 0 {
				// update the scan limit.
				c.patrolRegionScanLimit = calculateScanLimit(c.cluster)
				// update the metrics.
				dur := time.Since(start)
				patrolCheckRegionsGauge.Set(dur.Seconds())
				c.setPatrolRegionsDuration(dur)
				start = time.Now()
			}
			failpoint.Inject("breakPatrol", func() {
				for !c.IsPatrolRegionChanEmpty() {
					time.Sleep(time.Millisecond * 10)
				}
				failpoint.Return()
			})
		case <-c.ctx.Done():
			patrolCheckRegionsGauge.Set(0)
			c.setPatrolRegionsDuration(0)
			return
		}
	}
}

func (c *Controller) dispatchSplitScatterRegions() {
	c.prepareChecker.RunIfPrepared(c.splitScatter.dispatchSplitScatterRegions)
}

func (c *Controller) updateTickerIfNeeded(ticker *time.Ticker) {
	// Note: we reset the ticker here to support updating configuration dynamically.
	newInterval := c.cluster.GetCheckerConfig().GetPatrolRegionInterval()
	if c.interval != newInterval {
		c.interval = newInterval
		ticker.Reset(newInterval)
		log.Info("checkers starts patrol regions with new interval", zap.Duration("interval", newInterval))
	}
}

func (c *Controller) updatePatrolWorkersIfNeeded() {
	newWorkersCount := c.cluster.GetCheckerConfig().GetPatrolRegionWorkerCount()
	if c.workerCount != newWorkersCount {
		oldWorkersCount := c.workerCount
		c.workerCount = newWorkersCount
		// Stop the old workers and start the new workers.
		c.patrolRegionContext.workersCancel()
		c.patrolRegionContext.wg.Wait()
		c.patrolRegionContext.workersCtx, c.patrolRegionContext.workersCancel = context.WithCancel(c.ctx)
		c.patrolRegionContext.startPatrolRegionWorkers(c)
		log.Info("checkers starts patrol regions with new workers count",
			zap.Int("old-workers-count", oldWorkersCount),
			zap.Int("new-workers-count", newWorkersCount))
	}
}

// GetPatrolRegionsDuration returns the duration of the last patrol region round.
func (c *Controller) GetPatrolRegionsDuration() time.Duration {
	return c.duration.Load().(time.Duration)
}

func (c *Controller) setPatrolRegionsDuration(dur time.Duration) {
	c.duration.Store(dur)
}

func (c *Controller) checkRegions(startKey []byte) (key []byte, regions []*core.RegionInfo) {
	regions = c.cluster.ScanRegions(startKey, nil, c.patrolRegionScanLimit)
	if len(regions) == 0 {
		// Resets the scan key.
		key = nil
		return
	}

	for _, region := range regions {
		c.patrolRegionContext.regionChan <- region
		key = region.GetEndKey()
	}
	return
}

func (c *Controller) checkPendingProcessedRegions() {
	ids := c.GetPendingProcessedRegions()
	pendingProcessedRegionsGauge.Set(float64(len(ids)))
	for _, id := range ids {
		region := c.cluster.GetRegion(id)
		c.tryAddOperators(region)
	}
}

// checkPriorityRegions checks priority regions
func (c *Controller) checkPriorityRegions() {
	c.prepareChecker.RunIfPrepared(func() {
		items := c.GetPriorityRegions()
		removes := make([]uint64, 0)
		priorityListGauge.Set(float64(len(items)))
		for _, id := range items {
			region := c.cluster.GetRegion(id)
			if region == nil {
				removes = append(removes, id)
				continue
			}
			ops := c.CheckRegion(region)
			// it should skip if region needs to merge
			if len(ops) == 0 || ops[0].HasRelatedMergeRegion() {
				continue
			}
			if !c.opController.ExceedStoreLimit(ops...) {
				c.opController.AddWaitingOperator(ops...)
			}
		}
		for _, v := range removes {
			c.RemovePriorityRegions(v)
		}
	})
}

// CheckRegion will check the region and add a new operator if needed.
// The function is exposed for test purpose.
func (c *Controller) CheckRegion(region *core.RegionInfo) []*operator.Operator {
	// If PD has restarted, it needs to check learners added before and promote them.
	// Don't check isRaftLearnerEnabled cause it maybe disable learner feature but there are still some learners to promote.
	opController := c.opController

	if ops := measureChecker(c.metrics.checkRegionHistograms[jointStateChecker], func() []*operator.Operator {
		return []*operator.Operator{c.jointStateChecker.Check(region)}
	}); len(ops) > 0 {
		return ops
	}

	if ops := measureChecker(c.metrics.checkRegionHistograms[splitChecker], func() []*operator.Operator {
		return []*operator.Operator{c.splitChecker.Check(region)}
	}); len(ops) > 0 {
		return ops
	}

	if c.conf.IsPlacementRulesEnabled() {
		if ops := measureChecker(c.metrics.checkRegionHistograms[ruleChecker], func() []*operator.Operator {
			skipRuleCheck := c.cluster.GetCheckerConfig().IsPlacementRulesCacheEnabled() &&
				c.cluster.GetRuleManager().IsRegionFitCached(c.cluster, region)
			if skipRuleCheck {
				// If the fit is fetched from cache, it seems that the region doesn't need check
				failpoint.Inject("assertShouldNotCache", func() {
					panic("cached shouldn't be used")
				})
				ruleCheckerGetCacheCounter.Inc()
			} else {
				failpoint.Inject("assertShouldCache", func() {
					panic("cached should be used")
				})
				fit := c.priorityInspector.Inspect(region)
				if opController.OperatorCount(operator.OpReplica) < c.conf.GetReplicaScheduleLimit() {
					return []*operator.Operator{c.ruleChecker.CheckWithFit(region, fit)}
				}
				operator.IncOperatorLimitCounter(c.ruleChecker.GetType(), operator.OpReplica)
				c.pendingProcessedRegions.Put(region.GetID(), nil)
			}
			return nil
		}); len(ops) > 0 {
			return ops
		}
	} else {
		if ops := measureChecker(c.metrics.checkRegionHistograms[learnerChecker], func() []*operator.Operator {
			return []*operator.Operator{c.learnerChecker.Check(region)}
		}); len(ops) > 0 {
			return ops
		}

		if ops := measureChecker(c.metrics.checkRegionHistograms[replicaChecker], func() []*operator.Operator {
			if op := c.replicaChecker.Check(region); op != nil {
				if opController.OperatorCount(operator.OpReplica) < c.conf.GetReplicaScheduleLimit() {
					return []*operator.Operator{op}
				}
				operator.IncOperatorLimitCounter(c.replicaChecker.GetType(), operator.OpReplica)
				c.pendingProcessedRegions.Put(region.GetID(), nil)
			}
			return nil
		}); len(ops) > 0 {
			return ops
		}
	}
	// skip the joint checker, split checker and rule checker when region label is set to "schedule=deny".
	// those checkers are help to make region health, it's necessary to skip them when region is set to deny.
	l := c.cluster.GetRegionLabeler()
	if l.ScheduleDisabled(region) {
		denyCheckersByLabelerCounter.Inc()
		return nil
	}

	if ops := measureChecker(c.metrics.checkRegionHistograms[affinityChecker], func() []*operator.Operator {
		if opController.OperatorCount(operator.OpAffinity) < c.conf.GetAffinityScheduleLimit() {
			// It makes sure that two affinity merge operators can be added successfully altogether.
			return c.affinityChecker.Check(region)
		}
		if c.affinityChecker.hasAffinityGroups() {
			operator.IncOperatorLimitCounter(c.affinityChecker.GetType(), operator.OpAffinity)
		}
		return nil
	}); len(ops) > 0 {
		return ops
	}

	if ops := measureChecker(c.metrics.checkRegionHistograms[mergeChecker], func() []*operator.Operator {
		if opController.OperatorCount(operator.OpMerge) < c.conf.GetMergeScheduleLimit() {
			// It makes sure that two operators can be added successfully altogether.
			return c.mergeChecker.Check(region)
		}
		operator.IncOperatorLimitCounter(c.mergeChecker.GetType(), operator.OpMerge)
		return nil
	}); len(ops) > 0 {
		return ops
	}
	return nil
}

func (c *Controller) tryAddOperators(region *core.RegionInfo) {
	c.prepareChecker.RunIfPrepared(func() {
		c.tryAddOperatorsLocked(region)
	})
}

func (c *Controller) tryAddOperatorsLocked(region *core.RegionInfo) {
	if region == nil {
		// the region could be recent split, continue to wait.
		return
	}
	id := region.GetID()
	if c.opController.GetOperator(id) != nil {
		c.RemovePendingProcessedRegion(id)
		return
	}
	ops := c.CheckRegion(region)
	if len(ops) == 0 {
		return
	}

	if !c.opController.ExceedStoreLimit(ops...) {
		c.opController.AddWaitingOperator(ops...)
		c.RemovePendingProcessedRegion(id)
	} else {
		c.AddPendingProcessedRegions(true, id)
	}
}

// GetMergeChecker returns the merge checker.
func (c *Controller) GetMergeChecker() *MergeChecker {
	return c.mergeChecker
}

// GetRuleChecker returns the rule checker.
func (c *Controller) GetRuleChecker() *RuleChecker {
	return c.ruleChecker
}

// GetAffinityChecker returns the affinity checker.
func (c *Controller) GetAffinityChecker() *AffinityChecker {
	return c.affinityChecker
}

// GetPendingProcessedRegions returns the pending processed regions in the cache.
func (c *Controller) GetPendingProcessedRegions() []uint64 {
	return c.pendingProcessedRegions.GetAllID()
}

// AddPendingProcessedRegions adds the pending processed region into the cache.
func (c *Controller) AddPendingProcessedRegions(needCheckLen bool, ids ...uint64) {
	for _, id := range ids {
		if needCheckLen && c.pendingProcessedRegions.Len() > DefaultPendingRegionCacheSize {
			return
		}
		c.pendingProcessedRegions.Put(id, nil)
	}
}

// RemovePendingProcessedRegion removes the pending processed region from the cache.
func (c *Controller) RemovePendingProcessedRegion(id uint64) {
	c.pendingProcessedRegions.Remove(id)
}

// ClearPendingProcessedRegions clears the pending processed regions cache.
// It is only used for tests.
func (c *Controller) ClearPendingProcessedRegions() {
	c.pendingProcessedRegions.Clear()
}

// GetPriorityRegions returns the region in priority queue
func (c *Controller) GetPriorityRegions() []uint64 {
	return c.priorityInspector.GetPriorityRegions()
}

// RemovePriorityRegions removes priority region from priority queue
func (c *Controller) RemovePriorityRegions(id uint64) {
	c.priorityInspector.RemovePriorityRegion(id)
}

// CheckSuspectRanges would pop one suspect key range group
// The regions of new version key range and old version key range would be placed into
// the suspect regions map
func (c *Controller) CheckSuspectRanges() {
	ticker := time.NewTicker(checkSuspectRangesInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			failpoint.Inject("skipCheckSuspectRanges", func() {
				failpoint.Continue()
			})
			keyRange, success := c.PopOneSuspectKeyRange()
			if !success {
				continue
			}
			startKey := keyRange[0]
			endKey := keyRange[1]
			regions := c.cluster.ScanRegions(startKey, endKey, suspectRegionLimit)
			if len(regions) == 0 {
				continue
			}
			regionIDList := make([]uint64, 0, len(regions))
			for _, region := range regions {
				regionIDList = append(regionIDList, region.GetID())
			}
			// if the last region's end key is smaller the keyRange[1] which means there existed the remaining regions between
			// keyRange[0] and keyRange[1] after scan regions, so we put the end key and keyRange[1] into Suspect KeyRanges
			lastRegion := regions[len(regions)-1]
			if lastRegion.GetEndKey() != nil && bytes.Compare(lastRegion.GetEndKey(), endKey) < 0 {
				c.AddSuspectKeyRange(lastRegion.GetEndKey(), endKey)
			}
			c.AddPendingProcessedRegions(false, regionIDList...)
		}
	}
}

// AddSuspectKeyRange adds the key range with the its ruleID as the key
// The instance of each keyRange is like following format:
// [2][]byte: start key/end key
func (c *Controller) AddSuspectKeyRange(start, end []byte) {
	c.suspectKeyRanges.Put(keyutil.BuildKeyRangeKey(start, end), [2][]byte{start, end})
}

// PopOneSuspectKeyRange gets one suspect keyRange group.
// it would return value and true if pop success, or return empty [][2][]byte and false
// if suspectKeyRanges couldn't pop keyRange group.
func (c *Controller) PopOneSuspectKeyRange() ([2][]byte, bool) {
	_, value, success := c.suspectKeyRanges.Pop()
	if !success {
		return [2][]byte{}, false
	}
	v, ok := value.([2][]byte)
	if !ok {
		return [2][]byte{}, false
	}
	return v, true
}

// ClearSuspectKeyRanges clears the suspect keyRanges, only for unit test
func (c *Controller) ClearSuspectKeyRanges() {
	c.suspectKeyRanges.Clear()
}

// IsPendingRegion returns true if the given region is in the pending list.
func (c *Controller) IsPendingRegion(regionID uint64) bool {
	_, exist := c.ruleChecker.pendingList.Get(regionID)
	return exist
}

// GetPauseController returns pause controller of the checker
func (c *Controller) GetPauseController(name string) (*PauseController, error) {
	switch name {
	case "learner":
		return &c.learnerChecker.PauseController, nil
	case "replica":
		return &c.replicaChecker.PauseController, nil
	case "rule":
		return &c.ruleChecker.PauseController, nil
	case "split":
		return &c.splitChecker.PauseController, nil
	case "merge":
		return &c.mergeChecker.PauseController, nil
	case "joint-state":
		return &c.jointStateChecker.PauseController, nil
	case "affinity":
		return &c.affinityChecker.PauseController, nil
	default:
		return nil, errs.ErrCheckerNotFound.FastGenByArgs()
	}
}

// IsPatrolRegionChanEmpty returns whether the patrol region channel is empty.
func (c *Controller) IsPatrolRegionChanEmpty() bool {
	if c.patrolRegionContext == nil {
		return true
	}
	return len(c.patrolRegionContext.regionChan) == 0
}

// PatrolRegionContext is used to store the context of patrol regions.
type PatrolRegionContext struct {
	workersCtx    context.Context
	workersCancel context.CancelFunc
	regionChan    chan *core.RegionInfo
	wg            sync.WaitGroup
}

func (p *PatrolRegionContext) init(ctx context.Context) {
	p.regionChan = make(chan *core.RegionInfo, patrolRegionChanLen)
	p.workersCtx, p.workersCancel = context.WithCancel(ctx)
}

func (p *PatrolRegionContext) stop() {
	log.Debug("closing patrol region workers")
	close(p.regionChan)
	p.workersCancel()
	p.wg.Wait()
	log.Debug("patrol region workers are closed")
}

func (p *PatrolRegionContext) startPatrolRegionWorkers(c *Controller) {
	for i := range c.workerCount {
		p.wg.Add(1)
		go func(i int) {
			defer logutil.LogPanic()
			defer p.wg.Done()
			for {
				select {
				case region, ok := <-p.regionChan:
					if !ok {
						log.Debug("region channel is closed", zap.Int("worker-id", i))
						return
					}
					c.tryAddOperators(region)
				case <-p.workersCtx.Done():
					log.Debug("region worker is closed", zap.Int("worker-id", i))
					return
				}
			}
		}(i)
	}
}

// GetPatrolRegionScanLimit returns the limit of regions to scan.
// It only used for test.
func (c *Controller) GetPatrolRegionScanLimit() int {
	return c.patrolRegionScanLimit
}

func calculateScanLimit(cluster sche.CheckerCluster) int {
	regionCount := cluster.GetTotalRegionCount()
	failpoint.Inject("regionCount", func(val failpoint.Value) {
		c, _ := strconv.ParseInt(val.(string), 10, 64)
		regionCount = int(c)
	})
	scanlimit := max(MinPatrolRegionScanLimit, regionCount/patrolRegionPartition)
	return min(scanlimit, MaxPatrolScanRegionLimit)
}

// measure runs the action and observes the duration using a pre-created histogram.
func measure(observer prometheus.Observer, action func()) {
	start := time.Now()
	action()
	observer.Observe(time.Since(start).Seconds())
}

func measureChecker(observer prometheus.Observer, action func() []*operator.Operator) []*operator.Operator {
	var rawOps []*operator.Operator
	measure(observer, func() {
		rawOps = action()
	})
	ops := make([]*operator.Operator, 0, len(rawOps))
	for _, op := range rawOps {
		if op != nil {
			ops = append(ops, op)
		}
	}
	if len(ops) == 0 {
		return nil
	}
	return ops
}
