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

package schedulers

import (
	"context"
	"maps"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/errs"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/plan"
	"github.com/tikv/pd/pkg/schedule/preparecheck"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

const maxScheduleRetries = 10

var (
	denySchedulersByLabelerCounter = labeler.LabelerEventCounter.WithLabelValues("schedulers", "deny")
)

// Controller is used to manage all schedulers.
type Controller struct {
	syncutil.RWMutex
	wg      sync.WaitGroup
	ctx     context.Context
	cluster sche.SchedulerCluster
	storage endpoint.ConfigStorage
	// schedulers are used to manage all schedulers, which will only be initialized
	// and used in the non-microservice env now.
	schedulers map[string]*ScheduleController
	// schedulerHandlers is used to manage the HTTP handlers of schedulers,
	// which will only be initialized and used in the microservice env now.
	schedulerHandlers map[string]http.Handler
	opController      *operator.Controller
	prepareChecker    *preparecheck.Checker
}

// NewController creates a scheduler controller that is ready to run independently.
func NewController(ctx context.Context, cluster sche.SchedulerCluster, storage endpoint.ConfigStorage, opController *operator.Controller) *Controller {
	prepareChecker := preparecheck.NewChecker(cluster.GetPrepareRegionCount)
	prepareChecker.SetPrepared()
	return NewControllerWithPrepareChecker(ctx, cluster, storage, opController, prepareChecker)
}

// NewControllerWithPrepareChecker creates a scheduler controller using the cluster's shared readiness checker.
func NewControllerWithPrepareChecker(ctx context.Context, cluster sche.SchedulerCluster, storage endpoint.ConfigStorage, opController *operator.Controller, prepareChecker *preparecheck.Checker) *Controller {
	return &Controller{
		ctx:               ctx,
		cluster:           cluster,
		storage:           storage,
		schedulers:        make(map[string]*ScheduleController),
		schedulerHandlers: make(map[string]http.Handler),
		opController:      opController,
		prepareChecker:    prepareChecker,
	}
}

// Wait waits on all schedulers to exit.
func (c *Controller) Wait() {
	c.Lock()
	defer c.Unlock()
	c.wg.Wait()
}

// WaitForRemovals waits for pending scheduler removals to finish. Call it
// after stopping the loop that starts asynchronous removals.
func (c *Controller) WaitForRemovals() {
	c.RLock()
	var removals []<-chan struct{}
	for _, s := range c.schedulers {
		if s.removalDone != nil {
			removals = append(removals, s.removalDone)
		}
	}
	c.RUnlock()
	// The removal tasks need the controller lock to unregister their schedulers.
	for _, done := range removals {
		<-done
	}
}

// GetScheduler returns a schedule controller by name.
func (c *Controller) GetScheduler(name string) *ScheduleController {
	c.RLock()
	defer c.RUnlock()
	return c.schedulers[name]
}

// GetEvictLeaderStoreIDs returns the evict-leader store IDs, including while
// a running instance is being removed and may still be blocking transfers.
func (c *Controller) GetEvictLeaderStoreIDs() []uint64 {
	name := types.EvictLeaderScheduler.String()
	c.RLock()
	var scheduler http.Handler
	if len(c.schedulerHandlers) != 0 {
		scheduler = c.schedulerHandlers[name]
	} else if running := c.schedulers[name]; running != nil {
		scheduler = running.Scheduler
	}
	c.RUnlock()
	if evict, ok := scheduler.(interface{ EvictStoreIDs() []uint64 }); ok {
		return evict.EvictStoreIDs()
	}
	return nil
}

// GetSchedulerNames returns all names of schedulers.
func (c *Controller) GetSchedulerNames() []string {
	c.RLock()
	defer c.RUnlock()
	names := make([]string, 0, len(c.schedulers))
	for name := range c.schedulers {
		names = append(names, name)
	}
	return names
}

// GetSchedulerHandlers returns all handlers of schedulers.
func (c *Controller) GetSchedulerHandlers() map[string]http.Handler {
	c.RLock()
	defer c.RUnlock()
	handlers := make(map[string]http.Handler, len(c.schedulers)+len(c.schedulerHandlers))
	for name, scheduler := range c.schedulers {
		if scheduler.removalDone != nil {
			continue
		}
		handlers[name] = scheduler.Scheduler
	}
	maps.Copy(handlers, c.schedulerHandlers)
	return handlers
}

// CollectSchedulerMetrics collects metrics of all schedulers.
func (c *Controller) CollectSchedulerMetrics() {
	c.RLock()
	for _, s := range c.schedulers {
		var allowScheduler float64
		// If the scheduler is not allowed to schedule, it will disappear in Grafana panel.
		// See issue #1341.
		if !s.IsPaused() && !c.cluster.IsSchedulingHalted() {
			allowScheduler = 1
		}
		schedulerStatusGauge.WithLabelValues(s.GetName(), "allow").Set(allowScheduler)
	}
	c.RUnlock()
	ruleMgr := c.cluster.GetRuleManager()
	if ruleMgr != nil {
		ruleCnt := ruleMgr.GetRulesCount()
		groupCnt := ruleMgr.GetGroupsCount()
		ruleStatusGauge.WithLabelValues("rule_count").Set(float64(ruleCnt))
		ruleStatusGauge.WithLabelValues("group_count").Set(float64(groupCnt))
	}

	labelerMgr := c.cluster.GetRegionLabeler()
	if labelerMgr == nil {
		return
	}
	ruleCnt, keyRangeCnt := labelerMgr.GetRuleAndKeyRangeCounts()
	regionLabelStatusGauge.WithLabelValues("rule_count").Set(float64(ruleCnt))
	regionLabelStatusGauge.WithLabelValues("range_count").Set(float64(keyRangeCnt))
}

// ResetSchedulerMetrics resets metrics of all schedulers.
func ResetSchedulerMetrics() {
	schedulerStatusGauge.Reset()
	ruleStatusGauge.Reset()
	regionLabelStatusGauge.Reset()
	opInfluenceStatus.Reset()
	hotSchedulerResultCounter.Reset()
	balanceWitnessCounter.Reset()
	balanceDirectionCounter.Reset()
	hotDirectionCounter.Reset()
	evictedSlowStoreStatusGauge.Reset()
	evictedStoppingStoreStatusGauge.Reset()
	slowStoreTriggerLimitGauge.Reset()
	storeSlowTrendEvictedStatusGauge.Reset()
	balanceRangeGauge.Reset()
}

// AddSchedulerHandler adds the HTTP handler for a scheduler.
func (c *Controller) AddSchedulerHandler(scheduler Scheduler, args ...string) error {
	c.Lock()
	defer c.Unlock()

	name := scheduler.GetName()
	if _, ok := c.schedulerHandlers[name]; ok {
		return errs.ErrSchedulerExisted.FastGenByArgs()
	}

	// AddSchedulerHandler also runs on restore (InitSchedulers), where
	// scheduler already carries a pre-existing, possibly config-update-
	// accumulated persisted config rather than one freshly created by this
	// call. Remember whether that config already existed, so a later
	// PrepareConfig failure only removes it when this call is the one that
	// created it — restoring legitimate history must never delete itself.
	existingCfg, err := c.storage.LoadSchedulerConfig(name)
	if err != nil {
		return err
	}
	isNewConfig := len(existingCfg) == 0

	// Run every step that can fail before registering the scheduler, so a
	// failure here never leaves it visible (e.g. via IsSchedulerExisted)
	// without having actually been persisted and prepared.
	if err := scheduler.SetDisable(false); err != nil {
		log.Error("can not update scheduler status", zap.String("scheduler-name", name),
			errs.ZapError(err))
		// No need to return here, we still use the scheduler config to control the `disable` now.
	}
	if err := SaveSchedulerConfig(c.storage, scheduler); err != nil {
		log.Error("can not save HTTP scheduler config", zap.String("scheduler-name", scheduler.GetName()), errs.ZapError(err))
		return err
	}
	if err := scheduler.PrepareConfig(c.cluster); err != nil {
		// PrepareConfig may have paused some stores before failing on
		// another (e.g. evict-leader-scheduler pauses every requested
		// store regardless of earlier failures), so undo whatever it did.
		scheduler.CleanConfig(c.cluster)
		if isNewConfig {
			// The config saved above didn't exist before this call, so it's
			// an orphan of this failed creation: remove it. A pre-existing
			// config (e.g. restored on startup) is left in place so the
			// next attempt still has the real history to retry against.
			if rmErr := c.storage.RemoveSchedulerConfig(name); rmErr != nil {
				log.Error("can not remove the scheduler config after a failed creation",
					zap.String("scheduler-name", name), errs.ZapError(rmErr))
			}
		}
		return err
	}
	c.schedulerHandlers[name] = scheduler
	c.cluster.GetSchedulerConfig().AddSchedulerCfg(scheduler.GetType(), args)
	return nil
}

// RemoveSchedulerHandler removes the HTTP handler for a scheduler.
func (c *Controller) RemoveSchedulerHandler(name string) error {
	c.Lock()
	defer c.Unlock()
	if c.cluster == nil {
		return errs.ErrNotBootstrapped.FastGenByArgs()
	}
	s, ok := c.schedulerHandlers[name]
	if !ok {
		return errs.ErrSchedulerNotFound.FastGenByArgs()
	}

	conf := c.cluster.GetSchedulerConfig()
	conf.RemoveSchedulerCfg(s.(Scheduler).GetType())
	if err := conf.Persist(c.storage); err != nil {
		log.Error("the option can not persist scheduler config", errs.ZapError(err))
		return err
	}

	// nolint:errcheck
	// SetDisable will not work now, because the config is removed. We can't
	// remove the config in the future, if we want to use `Disable` of independent
	// config.
	_ = s.(Scheduler).SetDisable(true)
	if err := c.storage.RemoveSchedulerConfig(name); err != nil {
		log.Error("can not remove the scheduler config", errs.ZapError(err))
		return err
	}

	s.(Scheduler).CleanConfig(c.cluster)
	delete(c.schedulerHandlers, name)
	return nil
}

// AddScheduler adds a scheduler.
func (c *Controller) AddScheduler(scheduler Scheduler, args ...string) error {
	c.Lock()
	defer c.Unlock()

	name := scheduler.GetName()
	if _, ok := c.schedulers[name]; ok {
		return errs.ErrSchedulerExisted.FastGenByArgs()
	}

	s := NewScheduleController(c.ctx, c.cluster, c.opController, scheduler)
	// Run every step that can fail before registering and starting the
	// scheduler, so a failure here never leaves a scheduler running (or
	// visible via IsSchedulerExisted) without having actually been persisted.
	if err := s.PrepareConfig(c.cluster); err != nil {
		// PrepareConfig may have partially applied itself (e.g. evict-leader-
		// scheduler pauses every requested store regardless of which one it
		// failed on) before returning this error, so undo it here too.
		scheduler.CleanConfig(c.cluster)
		return err
	}
	if err := scheduler.SetDisable(false); err != nil {
		log.Error("can not update scheduler status", zap.String("scheduler-name", name),
			errs.ZapError(err))
		// No need to return here, we still use the scheduler config to control the `disable` now.
	}
	if err := SaveSchedulerConfig(c.storage, scheduler); err != nil {
		log.Error("can not save scheduler config", zap.String("scheduler-name", scheduler.GetName()), errs.ZapError(err))
		// PrepareConfig above may already have taken effect (e.g. paused
		// stores), so undo it before returning: this call must not leave
		// the scheduler half set up.
		scheduler.CleanConfig(c.cluster)
		return err
	}
	c.wg.Add(1)
	go c.runScheduler(s)
	c.schedulers[s.GetName()] = s
	c.cluster.GetSchedulerConfig().AddSchedulerCfg(s.GetType(), args)
	return nil
}

// RemoveScheduler removes a scheduler by name.
func (c *Controller) RemoveScheduler(name string) error {
	done, err := c.beginSchedulerRemoval(name, nil, nil)
	if err != nil {
		return err
	}
	<-done
	return nil
}

// StartRemoveScheduler starts removing the given instance without waiting for it
// to exit. Once the instance is unregistered, it signals the reconciliation
// notifier without blocking. Use the same buffered notifier for repeated
// requests and leave it open.
func (c *Controller) StartRemoveScheduler(scheduler *ScheduleController, notifier chan<- struct{}) error {
	_, err := c.beginSchedulerRemoval(scheduler.GetName(), scheduler, notifier)
	return err
}

func (c *Controller) beginSchedulerRemoval(name string, expected *ScheduleController, notifier chan<- struct{}) (<-chan struct{}, error) {
	c.Lock()
	defer c.Unlock()
	if c.cluster == nil {
		return nil, errs.ErrNotBootstrapped.FastGenByArgs()
	}
	s, ok := c.schedulers[name]
	if !ok || (expected != nil && s != expected) {
		return nil, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	if done := s.removalDone; done != nil {
		if notifier != nil {
			s.removalNotifier = notifier
		}
		return done, nil
	}

	conf := c.cluster.GetSchedulerConfig()
	conf.RemoveSchedulerCfg(s.GetType())
	if err := conf.Persist(c.storage); err != nil {
		log.Error("the option can not persist scheduler config", errs.ZapError(err))
		return nil, err
	}

	// nolint:errcheck
	// SetDisable will not work now, because the config is removed. We can't
	// remove the config in the future, if we want to use `Disable` of independent
	// config.
	_ = s.SetDisable(true)
	if err := c.storage.RemoveSchedulerConfig(name); err != nil {
		log.Error("can not remove the scheduler config", errs.ZapError(err))
		return nil, err
	}

	// Stop only after config deletion succeeds. Keep the name reserved until
	// the loop and CleanConfig finish, without blocking unrelated scheduler APIs.
	s.removalDone = make(chan struct{})
	s.removalNotifier = notifier
	s.Stop()
	go c.finishRemoveScheduler(name, s)
	return s.removalDone, nil
}

func (c *Controller) finishRemoveScheduler(name string, s *ScheduleController) {
	<-s.done
	c.Lock()
	defer c.Unlock()

	schedulerStatusGauge.DeleteLabelValues(name, "allow")
	delete(c.schedulers, name)
	// A config update may already have tried to re-add this name. Reconcile
	// again now that the name is free; a pending signal is enough.
	select {
	case s.removalNotifier <- struct{}{}:
	default:
	}
	close(s.removalDone)
}

// PauseOrResumeScheduler pauses or resumes a scheduler by name.
func (c *Controller) PauseOrResumeScheduler(name string, t int64) error {
	c.Lock()
	defer c.Unlock()
	if c.cluster == nil {
		return errs.ErrNotBootstrapped.FastGenByArgs()
	}
	var s []*ScheduleController
	if name != "all" {
		sc, ok := c.schedulers[name]
		if !ok || sc.removalDone != nil {
			return errs.ErrSchedulerNotFound.FastGenByArgs()
		}
		s = append(s, sc)
	} else {
		for _, sc := range c.schedulers {
			if sc.removalDone != nil {
				continue
			}
			s = append(s, sc)
		}
	}
	var err error
	for _, sc := range s {
		var delayAt, delayUntil int64
		if t > 0 {
			delayAt = time.Now().Unix()
			delayUntil = delayAt + t
		}
		sc.SetDelay(delayAt, delayUntil)
	}
	return err
}

// ReloadSchedulerConfig reloads a scheduler's config if it exists.
func (c *Controller) ReloadSchedulerConfig(name string) error {
	c.RLock()
	if c.cluster == nil {
		c.RUnlock()
		return errs.ErrNotBootstrapped.FastGenByArgs()
	}
	c.RUnlock()
	if exist, _ := c.IsSchedulerExisted(name); !exist {
		return errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	scheduler := c.GetScheduler(name)
	if scheduler == nil {
		// Scheduler exists in handlers but not in schedulers map, which means it's a handler-only scheduler
		// Handler-only schedulers don't have config reloading capability
		return errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return scheduler.ReloadConfig()
}

// IsSchedulerAllowed returns whether a scheduler is allowed to schedule, a scheduler is not allowed to schedule if it is paused or blocked by unsafe recovery.
func (c *Controller) IsSchedulerAllowed(name string) (bool, error) {
	c.RLock()
	defer c.RUnlock()
	if c.cluster == nil {
		return false, errs.ErrNotBootstrapped.FastGenByArgs()
	}
	s, ok := c.schedulers[name]
	if !ok {
		return false, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return s.AllowSchedule(false), nil
}

// IsSchedulerPaused returns whether a scheduler is paused.
func (c *Controller) IsSchedulerPaused(name string) (bool, error) {
	c.RLock()
	defer c.RUnlock()
	if c.cluster == nil {
		return false, errs.ErrNotBootstrapped.FastGenByArgs()
	}
	s, ok := c.schedulers[name]
	if !ok {
		return false, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return s.IsPaused(), nil
}

// IsSchedulerDisabled returns whether a scheduler is disabled.
func (c *Controller) IsSchedulerDisabled(name string) (bool, error) {
	c.RLock()
	defer c.RUnlock()
	if c.cluster == nil {
		return false, errs.ErrNotBootstrapped.FastGenByArgs()
	}
	s, ok := c.schedulers[name]
	if !ok {
		return false, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return c.cluster.GetSchedulerConfig().IsSchedulerDisabled(s.GetType()), nil
}

// IsSchedulerExisted returns whether a scheduler is existed.
func (c *Controller) IsSchedulerExisted(name string) (bool, error) {
	c.RLock()
	defer c.RUnlock()
	if c.cluster == nil {
		return false, errs.ErrNotBootstrapped.FastGenByArgs()
	}
	_, existScheduler := c.schedulers[name]
	_, existHandler := c.schedulerHandlers[name]
	if !existScheduler && !existHandler {
		return false, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return true, nil
}

func (c *Controller) runScheduler(s *ScheduleController) {
	defer logutil.LogPanic()
	defer c.wg.Done()
	defer close(s.done)
	// TODO(#11562): In MCS, let only the watcher write scheduler config.
	// CleanConfig should release runtime state without modifying watched config.
	defer s.cleanOnExit()

	ticker := time.NewTicker(s.GetInterval())
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			// A tick and cancellation may be ready at the same time.
			if s.Ctx().Err() != nil {
				return
			}
			// Recovery clears the cache while holding its lock. Check the halt
			// before taking the readiness lock to preserve that lock order.
			diagnosable := s.IsDiagnosticAllowed()
			if !s.AllowSchedule(diagnosable) {
				continue
			}
			c.prepareChecker.RunIfPrepared(func() {
				if op := s.Schedule(diagnosable); len(op) > 0 {
					added := c.opController.AddWaitingOperator(op...)
					log.Debug("add operator", zap.Int("added", added), zap.Int("total", len(op)), zap.String("scheduler", s.GetName()))
				}
				// Reset the ticker to support updating configuration dynamically.
				ticker.Reset(s.GetInterval())
			})
		case <-s.Ctx().Done():
			log.Info("scheduler has been stopped",
				zap.String("scheduler-name", s.GetName()),
				errs.ZapError(s.Ctx().Err()))
			return
		}
	}
}

// GetPausedSchedulerDelayAt returns paused timestamp of a paused scheduler
func (c *Controller) GetPausedSchedulerDelayAt(name string) (int64, error) {
	c.RLock()
	defer c.RUnlock()
	if c.cluster == nil {
		return -1, errs.ErrNotBootstrapped.FastGenByArgs()
	}
	s, ok := c.schedulers[name]
	if !ok {
		return -1, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return s.GetDelayAt(), nil
}

// GetPausedSchedulerDelayUntil returns the delay time until the scheduler is paused.
func (c *Controller) GetPausedSchedulerDelayUntil(name string) (int64, error) {
	c.RLock()
	defer c.RUnlock()
	if c.cluster == nil {
		return -1, errs.ErrNotBootstrapped.FastGenByArgs()
	}
	s, ok := c.schedulers[name]
	if !ok {
		return -1, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return s.GetDelayUntil(), nil
}

// CheckTransferWitnessLeader determines if transfer leader is required, then sends to the scheduler if needed
func (c *Controller) CheckTransferWitnessLeader(region *core.RegionInfo) {
	if core.NeedTransferWitnessLeader(region) {
		c.RLock()
		s, ok := c.schedulers[types.TransferWitnessLeaderScheduler.String()]
		c.RUnlock()
		if ok {
			regionC := RecvRegionInfo(s.Scheduler)
			if regionC == nil {
				log.Warn("invalid scheduler type for transfer witness leader", zap.String("scheduler", s.GetName()))
				return
			}
			select {
			case regionC <- region:
			default:
				log.Warn("drop transfer witness leader due to recv region channel full", zap.Uint64("region-id", region.GetID()))
			}
		}
	}
}

// GetAllSchedulerConfigs returns all scheduler configs.
func (c *Controller) GetAllSchedulerConfigs() (sches, configs []string, err error) {
	return c.storage.LoadAllSchedulerConfigs()
}

// ScheduleController is used to manage a scheduler.
type ScheduleController struct {
	Scheduler
	cluster            sche.SchedulerCluster
	opController       *operator.Controller
	nextInterval       time.Duration
	ctx                context.Context
	cancel             context.CancelFunc
	done               chan struct{}   // Closed by runScheduler after CleanConfig returns.
	removalDone        chan struct{}   // Guarded by the owning Controller's lock; closed after unregistration.
	removalNotifier    chan<- struct{} // Guarded by the owning Controller's lock.
	lifecycleMu        syncutil.Mutex  // Serializes reload with exit cleanup.
	delayAt            atomic.Int64
	delayUntil         atomic.Int64
	diagnosticRecorder *DiagnosticRecorder
}

// NewScheduleController creates a new ScheduleController.
func NewScheduleController(ctx context.Context, cluster sche.SchedulerCluster, opController *operator.Controller, s Scheduler) *ScheduleController {
	ctx, cancel := context.WithCancel(ctx)
	return &ScheduleController{
		Scheduler:          s,
		cluster:            cluster,
		opController:       opController,
		nextInterval:       s.GetMinInterval(),
		ctx:                ctx,
		cancel:             cancel,
		done:               make(chan struct{}),
		diagnosticRecorder: NewDiagnosticRecorder(s.GetType(), cluster.GetSchedulerConfig()),
	}
}

// Ctx returns the context of ScheduleController
func (s *ScheduleController) Ctx() context.Context {
	return s.ctx
}

// Stop cancels the ScheduleController without waiting for its loop to exit.
func (s *ScheduleController) Stop() {
	s.cancel()
}

// ReloadConfig applies config only if the scheduler has not started shutting down.
func (s *ScheduleController) ReloadConfig() error {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.ctx.Err() != nil {
		return errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return s.Scheduler.ReloadConfig()
}

func (s *ScheduleController) cleanOnExit() {
	s.Stop()
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	s.CleanConfig(s.cluster)
}

// Schedule tries to create some operators.
func (s *ScheduleController) Schedule(diagnosable bool) []*operator.Operator {
	_, isEvictLeaderScheduler := s.Scheduler.(*evictLeaderScheduler)
retry:
	for i := range maxScheduleRetries {
		// no need to retry if schedule should stop to speed exit
		select {
		case <-s.ctx.Done():
			return nil
		default:
		}
		cacheCluster := newCacheCluster(s.cluster)
		// we need only process diagnostic once in the retry loop
		diagnosable = diagnosable && i == 0
		ops, plans := s.Scheduler.Schedule(cacheCluster, diagnosable)
		if diagnosable {
			s.diagnosticRecorder.SetResultFromPlans(ops, plans)
		}
		if len(ops) == 0 {
			continue
		}

		// If we have schedule, reset interval to the minimal interval.
		s.nextInterval = s.GetMinInterval()
		for i := 0; i < len(ops); i++ {
			region := s.cluster.GetRegion(ops[i].RegionID())
			if region == nil {
				continue retry
			}
			labelMgr := s.cluster.GetRegionLabeler()
			if labelMgr == nil {
				continue
			}

			// If the evict-leader-scheduler is disabled, it will obstruct the restart operation of tikv by the operator.
			// Refer: https://docs.pingcap.com/tidb-in-kubernetes/stable/restart-a-tidb-cluster#perform-a-graceful-restart-to-a-single-tikv-pod
			if labelMgr.ScheduleDisabled(region) && !isEvictLeaderScheduler {
				denySchedulersByLabelerCounter.Inc()
				ops = slices.Delete(ops, i, i+1)
				i--
			}
		}
		if len(ops) == 0 {
			continue
		}
		return ops
	}
	s.nextInterval = s.GetNextInterval(s.nextInterval)
	return nil
}

// DiagnoseDryRun returns the operators and plans of a scheduler.
func (s *ScheduleController) DiagnoseDryRun() ([]*operator.Operator, []plan.Plan) {
	cacheCluster := newCacheCluster(s.cluster)
	return s.Scheduler.Schedule(cacheCluster, true)
}

// GetInterval returns the interval of scheduling for a scheduler.
func (s *ScheduleController) GetInterval() time.Duration {
	return s.nextInterval
}

// SetInterval sets the interval of scheduling for a scheduler. for test purpose.
func (s *ScheduleController) SetInterval(interval time.Duration) {
	s.nextInterval = interval
}

// AllowSchedule returns if a scheduler is allowed to
func (s *ScheduleController) AllowSchedule(diagnosable bool) bool {
	if !s.IsScheduleAllowed(s.cluster) {
		if diagnosable {
			s.diagnosticRecorder.SetResultFromStatus(Pending)
		}
		return false
	}
	if s.cluster.IsSchedulingHalted() {
		if diagnosable {
			s.diagnosticRecorder.SetResultFromStatus(Halted)
		}
		return false
	}
	if s.IsPaused() {
		if diagnosable {
			s.diagnosticRecorder.SetResultFromStatus(Paused)
		}
		return false
	}
	return true
}

// IsPaused returns if a scheduler is paused.
func (s *ScheduleController) IsPaused() bool {
	delayUntil := s.delayUntil.Load()
	return time.Now().Unix() < delayUntil
}

// GetDelayAt returns paused timestamp of a paused scheduler
func (s *ScheduleController) GetDelayAt() int64 {
	if s.IsPaused() {
		return s.delayAt.Load()
	}
	return 0
}

// GetDelayUntil returns resume timestamp of a paused scheduler
func (s *ScheduleController) GetDelayUntil() int64 {
	if s.IsPaused() {
		return s.delayUntil.Load()
	}
	return 0
}

// SetDelay sets the delay of a scheduler.
func (s *ScheduleController) SetDelay(delayAt, delayUntil int64) {
	s.delayAt.Store(delayAt)
	s.delayUntil.Store(delayUntil)
}

// GetDiagnosticRecorder returns the diagnostic recorder of a scheduler.
func (s *ScheduleController) GetDiagnosticRecorder() *DiagnosticRecorder {
	return s.diagnosticRecorder
}

// IsDiagnosticAllowed returns if a scheduler is allowed to do diagnostic.
func (s *ScheduleController) IsDiagnosticAllowed() bool {
	return s.diagnosticRecorder.IsAllowed()
}

// cacheCluster include cache info to improve the performance.
type cacheCluster struct {
	sche.SchedulerCluster
	stores []*core.StoreInfo
}

// GetStores returns store infos from cache
func (c *cacheCluster) GetStores() []*core.StoreInfo {
	return c.stores
}

// newCacheCluster constructor for cache
func newCacheCluster(c sche.SchedulerCluster) *cacheCluster {
	return &cacheCluster{
		SchedulerCluster: c,
		stores:           c.GetStores(),
	}
}
