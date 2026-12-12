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

package controller

import (
	"context"
	"encoding/json"
	goerrors "errors"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gogo/protobuf/proto"
	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/log"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/metastorage"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/resource_group/controller/metrics"
)

const (
	defaultResourceGroupName = "default"
	controllerConfigPath     = "resource_group/controller"
	maxNotificationChanLen   = 200
	needTokensAmplification  = 1.1
	trickleReserveDuration   = 1250 * time.Millisecond
	slowNotifyFilterDuration = 10 * time.Millisecond

	watchRetryInterval = 30 * time.Second

	bigRequestThreshold = 4 * 1024 * 1024 // 4MB -> 16 RRU
)

type selectType int

const (
	periodicReport selectType = 0
	lowToken       selectType = 1
)

var enableControllerTraceLog atomic.Bool

func logControllerTrace(msg string, fields ...zap.Field) {
	if enableControllerTraceLog.Load() {
		log.Info(msg, fields...)
	}
}

// ResourceGroupKVInterceptor is used as quota limit controller for resource group using kv store.
type ResourceGroupKVInterceptor interface {
	// OnRequestWait is used to check whether resource group has enough tokens. It maybe needs to wait some time.
	OnRequestWait(ctx context.Context, resourceGroupName string, info RequestInfo) (*rmpb.Consumption, *rmpb.Consumption, time.Duration, uint32, error)
	// OnResponse is used to consume tokens after receiving response.
	OnResponse(resourceGroupName string, req RequestInfo, resp ResponseInfo) (*rmpb.Consumption, error)
	// OnResponseWait is used to consume tokens after receiving a response. If the response requires many tokens, we need to wait for the tokens.
	// This is an optimized version of OnResponse for cases where the response requires many tokens, making the debt smaller and smoother.
	OnResponseWait(ctx context.Context, resourceGroupName string, req RequestInfo, resp ResponseInfo) (*rmpb.Consumption, time.Duration, error)
	// IsBackgroundRequest If the resource group has background jobs, we should not record consumption and wait for it.
	IsBackgroundRequest(ctx context.Context, resourceGroupName, requestResource string) bool
	// GetRUVersion returns the current RU calculation version for this keyspace.
	GetRUVersion() RUVersion
}

// ResourceGroupProvider provides some api to interact with resource manager server.
type ResourceGroupProvider interface {
	GetResourceGroup(ctx context.Context, resourceGroupName string, opts ...pd.GetResourceGroupOption) (*rmpb.ResourceGroup, error)
	ListResourceGroups(ctx context.Context, opts ...pd.GetResourceGroupOption) ([]*rmpb.ResourceGroup, error)
	AddResourceGroup(ctx context.Context, metaGroup *rmpb.ResourceGroup) (string, error)
	ModifyResourceGroup(ctx context.Context, metaGroup *rmpb.ResourceGroup) (string, error)
	DeleteResourceGroup(ctx context.Context, resourceGroupName string) (string, error)
	AcquireTokenBuckets(ctx context.Context, request *rmpb.TokenBucketsRequest) ([]*rmpb.TokenBucketResponse, error)
	LoadResourceGroups(ctx context.Context) ([]*rmpb.ResourceGroup, int64, error)

	metastorage.Client
}

// ResourceControlCreateOption create a ResourceGroupsController with the optional settings.
type ResourceControlCreateOption func(controller *ResourceGroupsController)

// EnableSingleGroupByKeyspace is the option to enable single group by keyspace feature.
func EnableSingleGroupByKeyspace() ResourceControlCreateOption {
	return func(controller *ResourceGroupsController) {
		controller.ruConfig.isSingleGroupByKeyspace = true
	}
}

// WithMaxWaitDuration is the option to set the max wait duration for acquiring token buckets.
func WithMaxWaitDuration(d time.Duration) ResourceControlCreateOption {
	return func(controller *ResourceGroupsController) {
		controller.ruConfig.LTBMaxWaitDuration = d
	}
}

// WithWaitRetryInterval is the option to set the retry interval when waiting for the token.
func WithWaitRetryInterval(d time.Duration) ResourceControlCreateOption {
	return func(controller *ResourceGroupsController) {
		controller.ruConfig.WaitRetryInterval = d
	}
}

// WithWaitRetryTimes is the option to set the times to retry when waiting for the token.
func WithWaitRetryTimes(times int) ResourceControlCreateOption {
	return func(controller *ResourceGroupsController) {
		controller.ruConfig.WaitRetryTimes = times
	}
}

// WithDegradedModeWaitDuration is the option to set the wait duration for degraded mode.
func WithDegradedModeWaitDuration(d time.Duration) ResourceControlCreateOption {
	return func(controller *ResourceGroupsController) {
		controller.ruConfig.DegradedModeWaitDuration = d
	}
}

// WithDegradedRUSettings is the option to set the degraded RU settings for the resource group.
func WithDegradedRUSettings(degradedRUSettings *rmpb.GroupRequestUnitSettings) ResourceControlCreateOption {
	return func(controller *ResourceGroupsController) {
		controller.degradedRUSettings.Store(degradedRUSettings)
	}
}

var _ ResourceGroupKVInterceptor = (*ResourceGroupsController)(nil)

// ResourceGroupsController implements ResourceGroupKVInterceptor.
type ResourceGroupsController struct {
	clientUniqueID    uint64
	provider          ResourceGroupProvider
	groupsController  sync.Map
	groupMetaMu       *semaphore.Weighted // Lookups acquire one token; snapshot reloads acquire all tokens.
	groupMetaRevision int64
	ruConfig          *RUConfig
	keyspaceID        uint32

	loopCtx    context.Context
	loopCancel func()

	calculators []ResourceCalculator

	// When a signal is received, it means the number of available token is low.
	lowTokenNotifyChan chan notifyMsg
	// When a token bucket response received from server, it will be sent to the channel.
	tokenResponseChan chan []*rmpb.TokenBucketResponse
	// When the token bucket of a resource group is updated, it will be sent to the channel.
	tokenBucketUpdateChan chan *groupCostController
	responseDeadlineCh    <-chan time.Time

	run struct {
		responseDeadline *time.Timer
		inDegradedMode   atomic.Bool
		// currentRequests is used to record the request and resource group.
		// Currently, we don't do multiple `AcquireTokenBuckets`` at the same time, so there are no concurrency problems with `currentRequests`.
		currentRequests []*rmpb.TokenBucketRequest
	}

	opts              []ResourceControlCreateOption
	requestUnitConfig *RequestUnitConfig

	// a cache for ru config and make concurrency safe.
	safeRuConfig atomic.Pointer[RUConfig]

	degradedRUSettings atomic.Pointer[rmpb.GroupRequestUnitSettings]

	// ruVersion stores the current RU calculation version for this keyspace.
	// 0 means not loaded or not configured (treated as v1).
	ruVersion atomic.Int32

	wg sync.WaitGroup
}

// NewResourceGroupController returns a new ResourceGroupsController which impls ResourceGroupKVInterceptor
func NewResourceGroupController(
	ctx context.Context,
	clientUniqueID uint64,
	provider ResourceGroupProvider,
	requestUnitConfig *RequestUnitConfig,
	keyspaceID uint32,
	opts ...ResourceControlCreateOption,
) (*ResourceGroupsController, error) {
	config, _, err := loadServerConfig(ctx, provider)
	if err != nil {
		return nil, err
	}
	if requestUnitConfig != nil {
		config.RequestUnit = *requestUnitConfig
	}

	ruConfig := GenerateRUConfig(config)
	controller := &ResourceGroupsController{
		clientUniqueID:        clientUniqueID,
		provider:              provider,
		groupMetaMu:           semaphore.NewWeighted(math.MaxInt64),
		keyspaceID:            keyspaceID,
		ruConfig:              ruConfig,
		lowTokenNotifyChan:    make(chan notifyMsg, 1),
		tokenResponseChan:     make(chan []*rmpb.TokenBucketResponse, 1),
		tokenBucketUpdateChan: make(chan *groupCostController, maxNotificationChanLen),
		opts:                  opts,
	}
	if requestUnitConfig != nil {
		override := *requestUnitConfig
		controller.requestUnitConfig = &override
	}
	for _, opt := range opts {
		opt(controller)
	}
	log.Info("load resource controller config", zap.Reflect("config", config), zap.Reflect("ru-config", controller.ruConfig), zap.Uint32("keyspace-id", keyspaceID))
	controller.calculators = []ResourceCalculator{newKVCalculator(controller.ruConfig), newSQLCalculator(controller.ruConfig)}
	controller.safeRuConfig.Store(controller.ruConfig)
	enableControllerTraceLog.Store(config.EnableControllerTraceLog)
	// Extract initial ruVersion from the controller config's RUVersionPolicy.
	controller.updateRUVersionFromConfig(config)
	return controller, nil
}

func loadServerConfig(ctx context.Context, provider ResourceGroupProvider) (*Config, int64, error) {
	resp, err := provider.Get(ctx, []byte(controllerConfigPath))
	if err != nil {
		return nil, 0, err
	}
	config := DefaultConfig()
	defer config.Adjust()
	kvs := resp.GetKvs()
	if len(kvs) == 0 {
		log.Warn("[resource group controller] server does not save config, load config failed")
		return config, resp.GetHeader().GetRevision(), nil
	}
	err = json.Unmarshal(kvs[0].GetValue(), config)
	if err != nil {
		return nil, 0, err
	}
	return config, resp.GetHeader().GetRevision(), nil
}

// GetConfig returns the config of controller.
func (c *ResourceGroupsController) GetConfig() *RUConfig {
	return c.safeRuConfig.Load()
}

// GetRUVersion returns the current RU calculation version for this keyspace.
// Returns DefaultRUVersion (v1) if not configured or not loaded yet.
// This is a pure memory read (atomic load), no network call.
func (c *ResourceGroupsController) GetRUVersion() RUVersion {
	v := c.ruVersion.Load()
	if v <= 0 {
		return DefaultRUVersion
	}
	return v
}

// updateRUVersionFromConfig extracts the RU version for this keyspace from the controller config.
func (c *ResourceGroupsController) updateRUVersionFromConfig(config *Config) {
	if config.RUVersionPolicy != nil {
		if v, ok := config.RUVersionPolicy.Overrides[c.keyspaceID]; ok {
			old := c.ruVersion.Swap(v)
			if old != v {
				log.Info("ru version updated from controller config",
					zap.Int32("old", old), zap.Int32("new", v),
					zap.Uint32("keyspace-id", c.keyspaceID))
			}
		} else if config.RUVersionPolicy.Default > 0 {
			old := c.ruVersion.Swap(config.RUVersionPolicy.Default)
			if old != config.RUVersionPolicy.Default {
				log.Info("ru version updated to default from controller config",
					zap.Int32("old", old), zap.Int32("new", config.RUVersionPolicy.Default),
					zap.Uint32("keyspace-id", c.keyspaceID))
			}
		} else {
			c.ruVersion.Store(0)
		}
	} else {
		// No policy in the config means no RU version override is active.
		// Reset the stored value to 0; GetRUVersion() will return DefaultRUVersion
		// so callers always see a valid version even when no policy exists.
		c.ruVersion.Store(0)
	}
}

// Source List
const (
	FromPeriodReport = "period_report"
	FromLowRU        = "low_ru"
)

// Start starts ResourceGroupController service.
func (c *ResourceGroupsController) Start(ctx context.Context) {
	c.loopCtx, c.loopCancel = context.WithCancel(ctx)
	c.wg.Go(func() {
		c.run.responseDeadline = time.NewTimer(c.ruConfig.DegradedModeWaitDuration)
		c.run.responseDeadline.Stop()
		defer c.run.responseDeadline.Stop()
		cleanupTicker := time.NewTicker(defaultGroupCleanupInterval)
		defer cleanupTicker.Stop()
		stateUpdateTicker := time.NewTicker(defaultGroupStateUpdateInterval)
		defer stateUpdateTicker.Stop()
		emergencyTokenAcquisitionTicker := time.NewTicker(defaultTargetPeriod)
		defer emergencyTokenAcquisitionTicker.Stop()

		failpoint.Inject("fastCleanup", func() {
			cleanupTicker.Reset(100 * time.Millisecond)
		})
		failpoint.Inject("acceleratedReportingPeriod", func() {
			stateUpdateTicker.Reset(time.Millisecond * 100)
		})

		resp, err := c.provider.Get(ctx, []byte(controllerConfigPath))
		if err != nil {
			log.Warn("load resource group revision failed", zap.Error(err))
		}
		cfgRevision := resp.GetHeader().GetRevision()

		failpoint.Inject("staleRevision", func(val failpoint.Value) {
			if rev, ok := val.(int); ok {
				cfgRevision = int64(rev)
			}
		})
		var watchMetaChannel, watchConfigChannel chan *metastorage.WatchResponse
		if !c.ruConfig.isSingleGroupByKeyspace {
			// Use WithPrevKV() to get the previous key-value pair when get Delete Event.
			prefix := pd.GroupSettingsPathPrefixBytes(c.keyspaceID)
			watchMetaChannel, err = c.provider.Watch(c.loopCtx, prefix, opt.WithPrefix(), opt.WithPrevKV())
			if err != nil {
				log.Warn("watch resource group meta failed", zap.Error(err))
			}
		}

		watchConfigChannel, err = c.provider.Watch(c.loopCtx, pd.ControllerConfigPathPrefixBytes, opt.WithRev(cfgRevision))
		if err != nil {
			log.Warn("watch resource group config failed", zap.Error(err))
		}
		watchRetryTimer := time.NewTimer(watchRetryInterval)
		defer watchRetryTimer.Stop()
		type watchReloadResult struct {
			meta     bool
			snapshot *resourceGroupSnapshot
			config   *Config
			revision int64
			err      error
		}
		var watchReloadCh chan watchReloadResult

		for {
			select {
			/* tickers */
			case <-cleanupTicker.C:
				c.cleanUpResourceGroup()
			case <-stateUpdateTicker.C:
				c.executeOnAllGroups((*groupCostController).updateRunState)
				c.executeOnAllGroups((*groupCostController).updateAvgRequestResourcePerSec)
				if len(c.run.currentRequests) == 0 {
					c.collectTokenBucketRequests(c.loopCtx, FromPeriodReport, periodicReport /* select resource groups which should be reported periodically */, notifyMsg{})
				}
			case <-watchRetryTimer.C:
				if watchReloadCh != nil {
					continue
				}
				reloadMeta := !c.ruConfig.isSingleGroupByKeyspace && watchMetaChannel == nil
				reloadConfig := watchConfigChannel == nil
				if !reloadMeta && !reloadConfig {
					continue
				}
				results := make(chan watchReloadResult)
				watchReloadCh = results
				c.wg.Go(func() {
					defer close(results)
					if reloadMeta {
						snapshot, err := c.loadResourceGroupSnapshot(c.loopCtx)
						select {
						case results <- watchReloadResult{meta: true, snapshot: snapshot, err: err}:
						case <-c.loopCtx.Done():
							return
						}
					}
					if reloadConfig {
						config, revision, err := loadServerConfig(c.loopCtx, c.provider)
						select {
						case results <- watchReloadResult{config: config, revision: revision, err: err}:
						case <-c.loopCtx.Done():
						}
					}
				})
			case result, ok := <-watchReloadCh:
				if !ok {
					watchReloadCh = nil
					if (!c.ruConfig.isSingleGroupByKeyspace && watchMetaChannel == nil) || watchConfigChannel == nil {
						watchRetryTimer.Reset(watchRetryInterval)
						failpoint.Inject("watchStreamError", func() {
							watchRetryTimer.Reset(20 * time.Millisecond)
						})
					}
					continue
				}
				err = result.err
				if result.meta {
					if err == nil {
						c.applyResourceGroupSnapshot(result.snapshot)
						prefix := pd.GroupSettingsPathPrefixBytes(c.keyspaceID)
						watchMetaChannel, err = c.provider.Watch(c.loopCtx, prefix, opt.WithPrefix(), opt.WithPrevKV(), opt.WithRev(result.snapshot.revision+1))
					}
					if err != nil {
						log.Warn("watch resource group meta failed", zap.Error(err))
					}
				} else {
					if err == nil {
						c.applyConfig(result.config)
						watchConfigChannel, err = c.provider.Watch(c.loopCtx, pd.ControllerConfigPathPrefixBytes, opt.WithRev(result.revision+1))
					}
					if err != nil {
						log.Warn("watch resource group config failed", zap.Error(err))
					}
				}
			case <-emergencyTokenAcquisitionTicker.C:
				c.executeOnAllGroups((*groupCostController).resetEmergencyTokenAcquisition)
			/* channels */
			case <-c.loopCtx.Done():
				metrics.ResourceGroupStatusGauge.Reset()
				return
			case <-c.responseDeadlineCh:
				c.run.inDegradedMode.Store(true)
				c.executeOnAllGroups((*groupCostController).applyDegradedMode)
				log.Warn("[resource group controller] enter degraded mode")
			case resp := <-c.tokenResponseChan:
				if resp != nil {
					c.executeOnAllGroups((*groupCostController).updateRunState)
					c.handleTokenBucketResponse(resp)
				}
				c.run.currentRequests = nil
			case notifyMsg := <-c.lowTokenNotifyChan:
				c.executeOnAllGroups((*groupCostController).updateRunState)
				c.executeOnAllGroups((*groupCostController).updateAvgRequestResourcePerSec)
				c.collectTokenBucketRequests(c.loopCtx, FromLowRU, lowToken /* select low tokens resource group */, notifyMsg)
				if c.IsDegraded() {
					c.executeOnAllGroups((*groupCostController).applyDegradedMode)
				}
			case resp, ok := <-watchMetaChannel:
				failpoint.Inject("disableWatch", func() {
					if c.ruConfig.isSingleGroupByKeyspace {
						panic("disableWatch")
					}
				})
				if !ok {
					watchMetaChannel = nil
					watchRetryTimer.Reset(watchRetryInterval)
					failpoint.Inject("watchStreamError", func() {
						watchRetryTimer.Reset(20 * time.Millisecond)
					})
					continue
				}
				for _, item := range resp.Events {
					group := &rmpb.ResourceGroup{}
					switch item.Type {
					case meta_storagepb.Event_PUT:
						if err = proto.Unmarshal(item.Kv.Value, group); err != nil {
							continue
						}
						c.updateResourceGroupMeta(group, item.Kv.ModRevision)
					case meta_storagepb.Event_DELETE:
						// Prev-kv is compacted means there must have been a delete event before this event,
						// which means that this is just a duplicated event, so we can just ignore it.
						if item.PrevKv == nil {
							log.Info("[resource group controller] previous key-value pair has been compacted",
								zap.String("required-key", string(item.Kv.Key)), zap.String("value", string(item.Kv.Value)))
							continue
						}
						if err = proto.Unmarshal(item.PrevKv.Value, group); err != nil {
							continue
						}
						c.tombstoneGroupCostController(group.GetName(), item.Kv.ModRevision)
					}
				}
			case resp, ok := <-watchConfigChannel:
				if !ok {
					watchConfigChannel = nil
					watchRetryTimer.Reset(watchRetryInterval)
					failpoint.Inject("watchStreamError", func() {
						watchRetryTimer.Reset(20 * time.Millisecond)
					})
					continue
				}
				for _, item := range resp.Events {
					config := DefaultConfig()
					if err := json.Unmarshal(item.Kv.Value, config); err != nil {
						continue
					}
					c.applyConfig(config)
				}
			case gc := <-c.tokenBucketUpdateChan:
				go gc.handleTokenBucketUpdateEvent(c.loopCtx)
			}
		}
	})
}

func (c *ResourceGroupsController) updateResourceGroupMeta(group *rmpb.ResourceGroup, revision int64) {
	name := group.GetName()
	gc, ok := c.loadGroupController(name)
	if !ok || (revision > 0 && revision <= gc.metaRevision) {
		return
	}
	if !gc.tombstone.Load() {
		gc.modifyMeta(group)
		gc.metaRevision = max(gc.metaRevision, revision)
		return
	}
	newGC, err := newGroupCostController(group, c.ruConfig, c.lowTokenNotifyChan, c.tokenBucketUpdateChan)
	if err != nil {
		log.Warn("[resource group controller] re-create resource group cost controller for tombstone failed", zap.String("name", name), zap.Error(err))
		return
	}
	newGC.metaRevision = revision
	if c.groupsController.CompareAndSwap(name, gc, newGC) {
		log.Info("[resource group controller] re-create resource group cost controller for tombstone", zap.String("name", name))
	}
}

type resourceGroupSnapshot struct {
	groups       []*rmpb.ResourceGroup
	revision     int64
	deleted      []string
	defaultGroup *rmpb.ResourceGroup
}

func (c *ResourceGroupsController) loadResourceGroupSnapshot(ctx context.Context) (*resourceGroupSnapshot, error) {
	// Exclude cache publication until the snapshot's deletion candidates are fixed.
	if err := c.groupMetaMu.Acquire(ctx, math.MaxInt64); err != nil {
		return nil, err
	}
	groups, revision, err := c.provider.LoadResourceGroups(ctx)
	if err != nil {
		c.groupMetaMu.Release(math.MaxInt64)
		return nil, err
	}
	snapshot := &resourceGroupSnapshot{groups: groups, revision: revision}
	present := make(map[string]struct{}, len(groups))
	for _, group := range groups {
		present[group.GetName()] = struct{}{}
		if group.GetName() == defaultResourceGroupName {
			snapshot.defaultGroup = group
		}
	}
	c.groupsController.Range(func(key, value any) bool {
		name := key.(string)
		if name == defaultResourceGroupName {
			if snapshot.defaultGroup == nil {
				snapshot.defaultGroup = value.(*groupCostController).getMeta()
			}
			return true
		}
		if _, ok := present[name]; !ok && !value.(*groupCostController).tombstone.Load() {
			snapshot.deleted = append(snapshot.deleted, name)
		}
		return true
	})
	// Publish the read floor before allowing cache fills again. Entry revisions
	// keep snapshot application from overwriting any newer fills after this point.
	c.groupMetaRevision = revision
	c.groupMetaMu.Release(math.MaxInt64)
	if len(snapshot.deleted) > 0 && snapshot.defaultGroup == nil {
		// Resolve the lazy default at most once, off the token loop and without
		// blocking cache publication behind another RPC.
		snapshot.defaultGroup, _, err = c.loadResourceGroupMeta(ctx, defaultResourceGroupName)
		if err != nil {
			if c.shouldUseDegradedResourceGroup(err) {
				snapshot.defaultGroup = c.getDegradedResourceGroup(defaultResourceGroupName)
			} else {
				log.Warn("[resource group controller] get default resource group meta for snapshot failed", zap.Error(err))
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	return snapshot, nil
}

// applyResourceGroupSnapshot applies only local state on the controller event loop.
func (c *ResourceGroupsController) applyResourceGroupSnapshot(snapshot *resourceGroupSnapshot) {
	for _, group := range snapshot.groups {
		c.updateResourceGroupMeta(group, snapshot.revision)
	}
	for _, name := range snapshot.deleted {
		c.applyResourceGroupTombstone(name, snapshot.defaultGroup, snapshot.revision)
	}
}

func (c *ResourceGroupsController) applyConfig(config *Config) {
	if c.requestUnitConfig != nil {
		config.RequestUnit = *c.requestUnitConfig
	}
	config.Adjust()
	c.ruConfig = GenerateRUConfig(config)
	// Preserve deployment-specific options when the server config is reloaded.
	for _, opt := range c.opts {
		opt(c)
	}
	copyCfg := *c.ruConfig
	c.safeRuConfig.Store(&copyCfg)
	enableControllerTraceLog.Store(config.EnableControllerTraceLog)
	c.updateRUVersionFromConfig(config)
	log.Info("load resource controller config after config changed", zap.Reflect("config", config), zap.Reflect("ruConfig", c.ruConfig))
}

// Stop stops ResourceGroupController service.
func (c *ResourceGroupsController) Stop() error {
	if c.loopCancel == nil {
		return errors.Errorf("resource groups controller does not start")
	}
	c.loopCancel()
	c.wg.Wait()
	return nil
}

// loadGroupController just wraps the `Load` method of `sync.Map`.
func (c *ResourceGroupsController) loadGroupController(name string) (*groupCostController, bool) {
	tmp, ok := c.groupsController.Load(name)
	if !ok {
		return nil, false
	}
	return tmp.(*groupCostController), true
}

// loadOrStoreGroupController just wraps the `LoadOrStore` method of `sync.Map`.
func (c *ResourceGroupsController) loadOrStoreGroupController(name string, gc *groupCostController) (*groupCostController, bool) {
	tmp, loaded := c.groupsController.LoadOrStore(name, gc)
	return tmp.(*groupCostController), loaded
}

// NewResourceGroupNotExistErr returns a new error that indicates the resource group does not exist.
// It's exported for testing.
func NewResourceGroupNotExistErr(name string) error {
	return &errs.ErrClientGetResourceGroup{ResourceGroupName: name, Cause: "resource group does not exist"}
}

func unwrapGetResourceGroupError(err error) error {
	for err != nil {
		var groupErr *errs.ErrClientGetResourceGroup
		if !goerrors.As(err, &groupErr) || groupErr.Err == nil || groupErr.Err == err {
			return err
		}
		err = groupErr.Err
	}
	return nil
}

func normalizeGetResourceGroupError(err error) error {
	switch {
	case goerrors.Is(err, context.Canceled):
		return context.Canceled
	case goerrors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	default:
		return err
	}
}

func isResourceGroupNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "PD:resourcemanager:ErrGroupNotExists") ||
		strings.Contains(msg, "resource group does not exist")
}

func (c *ResourceGroupsController) shouldUseDegradedResourceGroup(err error) bool {
	if c.degradedRUSettings.Load() == nil || err == nil {
		return false
	}
	if isResourceGroupNotFoundError(err) {
		return false
	}
	if goerrors.Is(err, context.Canceled) || goerrors.Is(err, context.DeadlineExceeded) {
		return false
	}
	causeErr := unwrapGetResourceGroupError(err)
	if errs.IsLeaderChange(causeErr) {
		return true
	}
	switch status.Code(causeErr) {
	case codes.Canceled:
		return false
	case codes.Unavailable, codes.DeadlineExceeded:
		return true
	default:
		return false
	}
}

func (c *ResourceGroupsController) getDegradedResourceGroup(resourceGroupName string) *rmpb.ResourceGroup {
	group := &rmpb.ResourceGroup{
		Name:       resourceGroupName,
		Mode:       rmpb.GroupMode_RUMode,
		RUSettings: c.degradedRUSettings.Load(),
	}
	return group
}

func (c *ResourceGroupsController) loadResourceGroupMeta(ctx context.Context, name string) (*rmpb.ResourceGroup, int64, error) {
	if c.GetConfig().isSingleGroupByKeyspace {
		group, err := c.provider.GetResourceGroup(ctx, name)
		return group, 0, err
	}
	// Use the same authoritative metadata source as snapshot recovery, rather than
	// the independent resource manager's asynchronously updated cache.
	key := strings.TrimSuffix(string(pd.GroupSettingsPathPrefixBytes(c.keyspaceID)), "/") + "/" + name
	resp, err := c.provider.Get(ctx, []byte(key))
	if err != nil {
		if ctx.Err() != nil {
			return nil, 0, ctx.Err()
		}
		return nil, 0, err
	}
	revision := resp.GetHeader().GetRevision()
	if len(resp.GetKvs()) == 0 {
		if name == defaultResourceGroupName {
			// The reserved default group can be initialized lazily by the RM.
			group, err := c.provider.GetResourceGroup(ctx, name)
			return group, revision, err
		}
		return nil, revision, nil
	}
	group := &rmpb.ResourceGroup{}
	if err := proto.Unmarshal(resp.Kvs[0].Value, group); err != nil {
		return nil, 0, err
	}
	group.RUStats = nil // Match the metadata-only RM read, which does not request RU statistics.
	return group, revision, nil
}

// tryGetResourceGroupController will try to get the resource group controller from local cache first.
// If the local cache misses, it will then call gRPC to fetch the resource group info from the remote server.
// If `useTombstone` is true, it will return the resource group controller even if it is marked as tombstone.
func (c *ResourceGroupsController) tryGetResourceGroupController(
	ctx context.Context, name string, useTombstone bool,
) (*groupCostController, error) {
	for {
		// Get from the local cache first.
		gc, ok := c.loadGroupController(name)
		if ok {
			if !useTombstone && gc.tombstone.Load() {
				return nil, NewResourceGroupNotExistErr(name)
			}
			return gc, nil
		}

		isUseDegradedResourceGroup := false
		group, revision, err := c.loadResourceGroupMeta(ctx, name)
		if err != nil {
			if c.shouldUseDegradedResourceGroup(err) {
				isUseDegradedResourceGroup = true
				group = c.getDegradedResourceGroup(name)
			} else {
				return nil, normalizeGetResourceGroupError(err)
			}
		}
		if group == nil {
			return nil, NewResourceGroupNotExistErr(name)
		}
		// Check again to prevent initializing the same resource group concurrently.
		if _, ok := c.loadGroupController(name); ok {
			continue
		}
		if err := c.groupMetaMu.Acquire(ctx, 1); err != nil {
			return nil, err
		}
		if !isUseDegradedResourceGroup && revision < c.groupMetaRevision {
			c.groupMetaMu.Release(1)
			continue
		}
		// Initialize the resource group controller.
		gc, err = newGroupCostController(
			group,
			c.GetConfig(),
			c.lowTokenNotifyChan,
			c.tokenBucketUpdateChan,
		)
		if err != nil {
			c.groupMetaMu.Release(1)
			return nil, err
		}
		var loaded bool
		if !isUseDegradedResourceGroup {
			gc.metaRevision = revision
			// Check again to prevent initializing the same resource group concurrently.
			gc, loaded = c.loadOrStoreGroupController(name, gc)
		}
		c.groupMetaMu.Release(1)
		if loaded {
			continue
		}
		if !isUseDegradedResourceGroup {
			metrics.ResourceGroupStatusGauge.WithLabelValues(name, group.Name).Set(1)
			log.Info("[resource group controller] create resource group cost controller", zap.String("name", name))
		}
		return gc, nil
	}
}

// Do not delete the resource group immediately to prevent from interrupting the ongoing request,
// mark it as tombstone and create a default resource group controller for it.
func (c *ResourceGroupsController) tombstoneGroupCostController(name string, revision int64) {
	gc, ok := c.loadGroupController(name)
	if !ok || (revision > 0 && revision <= gc.metaRevision) {
		return
	}
	// The default resource group controller should never be deleted.
	if name == defaultResourceGroupName {
		return
	}
	// Try to get the default group meta first.
	defaultGC, err := c.tryGetResourceGroupController(c.loopCtx, defaultResourceGroupName, false)
	var defaultGroup *rmpb.ResourceGroup
	if err != nil || defaultGC == nil {
		log.Warn("[resource group controller] get default resource group meta for tombstone failed",
			zap.String("name", name), zap.Error(err))
	} else {
		defaultGroup = defaultGC.getMeta()
	}
	c.applyResourceGroupTombstone(name, defaultGroup, revision)
}

// applyResourceGroupTombstone only changes local state; callers resolve the default first.
func (c *ResourceGroupsController) applyResourceGroupTombstone(name string, defaultGroup *rmpb.ResourceGroup, revision int64) {
	gc, ok := c.loadGroupController(name)
	if !ok || (revision > 0 && revision <= gc.metaRevision) {
		return
	}
	revision = max(gc.metaRevision, revision)
	if defaultGroup == nil {
		// Directly delete the resource group controller if the default group is not available.
		c.groupsController.Delete(name)
		return
	}
	// Create a default resource group controller for the tombstone resource group independently.
	gc, err := newGroupCostController(defaultGroup, c.ruConfig, c.lowTokenNotifyChan, c.tokenBucketUpdateChan)
	if err != nil {
		log.Warn("[resource group controller] create default resource group cost controller for tombstone failed",
			zap.String("name", name), zap.Error(err))
		// Directly delete the resource group controller if the default group controller cannot be created.
		c.groupsController.Delete(name)
		return
	}
	gc.tombstone.Store(true)
	gc.metaRevision = revision
	// Tombstones do not report an RU timeline.
	gc.ruTimeline = nil
	c.groupsController.Store(name, gc)
	// Its metrics will be deleted in the cleanup process.
	metrics.ResourceGroupStatusGauge.WithLabelValues(name, name).Set(2)
	log.Info("[resource group controller] default resource group controller cost created for tombstone",
		zap.String("name", name))
}

func (c *ResourceGroupsController) cleanUpResourceGroup() {
	c.groupsController.Range(func(key, value any) bool {
		resourceGroupName := key.(string)
		gc := value.(*groupCostController)
		// Check for stale resource groups, which will be deleted when consumption is unchanged
		// over whole cleanup intervals. Compare with the previous cleanup pass rather than
		// `gc.run.consumption`, which only reflects the last state update interval.
		gc.mu.Lock()
		latestConsumption := *gc.mu.consumption
		gc.mu.Unlock()
		if equalRU(latestConsumption, gc.lastCleanupConsumption) {
			if gc.inactive || gc.tombstone.Load() {
				c.groupsController.Delete(resourceGroupName)
				metrics.ResourceGroupStatusGauge.DeleteLabelValues(resourceGroupName, resourceGroupName)
				gc.metrics.deletePagingLabels(resourceGroupName)
				return true
			}
			gc.inactive = true
		} else {
			gc.inactive = false
			gc.lastCleanupConsumption = latestConsumption
		}
		return true
	})
}

func (c *ResourceGroupsController) executeOnAllGroups(f func(controller *groupCostController)) {
	c.groupsController.Range(func(_, value any) bool {
		f(value.(*groupCostController))
		return true
	})
}

func (c *ResourceGroupsController) handleTokenBucketResponse(resp []*rmpb.TokenBucketResponse) {
	if c.responseDeadlineCh != nil {
		if c.run.responseDeadline.Stop() {
			select {
			case <-c.run.responseDeadline.C:
			default:
			}
		}
		c.responseDeadlineCh = nil
	}
	c.run.inDegradedMode.Store(false)
	for _, res := range resp {
		name := res.GetResourceGroupName()
		gc, ok := c.loadGroupController(name)
		if !ok {
			log.Warn("[resource group controller] a non-existent resource group was found when handle token response", zap.String("name", name))
			continue
		}
		gc.handleTokenBucketResponse(res)
	}
}

func (c *ResourceGroupsController) collectTokenBucketRequests(ctx context.Context, source string, typ selectType, notifyMsg notifyMsg) {
	c.run.currentRequests = make([]*rmpb.TokenBucketRequest, 0)
	var reports []ruTimelineReport
	c.groupsController.Range(func(_, value any) bool {
		gc := value.(*groupCostController)
		request := gc.collectRequestAndConsumption(typ)
		if request != nil {
			request.KeyspaceId = &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: c.keyspaceID}}
			report := ruTimelineReport{timeline: gc.ruTimeline}
			request.ConsumptionSinceLastRequest.RuBySecond, report.gen = gc.ruTimeline.snapshot()
			c.run.currentRequests = append(c.run.currentRequests, request)
			reports = append(reports, report)
			gc.metrics.tokenRequestCounter.Inc()
		}
		return true
	})
	if len(c.run.currentRequests) > 0 {
		trimRUTimelines(c.run.currentRequests, ruTimelineRequestBudget)
		c.sendTokenBucketRequests(ctx, c.run.currentRequests, reports, source, notifyMsg)
	}
}

// sendTokenBucketRequests sends requests[i], whose RU timeline is reports[i].
func (c *ResourceGroupsController) sendTokenBucketRequests(ctx context.Context, requests []*rmpb.TokenBucketRequest, reports []ruTimelineReport, source string, notifyMsg notifyMsg) {
	now := time.Now()
	req := &rmpb.TokenBucketsRequest{
		Requests:              requests,
		TargetRequestPeriodMs: uint64(defaultTargetPeriod / time.Millisecond),
		ClientUniqueId:        c.clientUniqueID,
	}
	if c.ruConfig.DegradedModeWaitDuration > 0 && c.responseDeadlineCh == nil {
		c.run.responseDeadline.Reset(c.ruConfig.DegradedModeWaitDuration)
		c.responseDeadlineCh = c.run.responseDeadline.C
	}
	go func() {
		logControllerTrace("[resource group controller] send token bucket request", zap.Time("now", now), zap.Any("req", req.Requests), zap.String("source", source))
		resp, err := c.provider.AcquireTokenBuckets(ctx, req)
		latency := time.Since(now)
		if err != nil {
			// Don't log any errors caused by the stopper canceling the context.
			if !errors.ErrorEqual(err, context.Canceled) {
				log.Warn("[resource group controller] token bucket rpc error", zap.Error(err))
			}
			resp = nil
			metrics.FailedTokenRequestDuration.Observe(latency.Seconds())
		} else {
			metrics.SuccessfulTokenRequestDuration.Observe(latency.Seconds())
			// The resource manager has received these seconds through the
			// report's coverage watermark, including the implicit zeros.
			for i, report := range reports {
				if seconds := requests[i].GetConsumptionSinceLastRequest().GetRuBySecond(); seconds != nil {
					report.timeline.ack(seconds.GetEndUnixSec(), report.gen)
				}
			}
		}
		if !notifyMsg.startTime.IsZero() && time.Since(notifyMsg.startTime) > slowNotifyFilterDuration {
			log.Warn("[resource group controller] slow token bucket request", zap.String("source", source), zap.Duration("cost", time.Since(notifyMsg.startTime)))
		}
		logControllerTrace("[resource group controller] token bucket response", zap.Time("now", time.Now()), zap.Any("resp", resp), zap.String("source", source), zap.Duration("latency", latency))
		select {
		case c.tokenResponseChan <- resp:
		case <-ctx.Done():
		}
	}()
}

// OnRequestWait is used to check whether resource group has enough tokens. It maybe needs to wait some time.
func (c *ResourceGroupsController) OnRequestWait(
	ctx context.Context, resourceGroupName string, info RequestInfo,
) (delta, penalty *rmpb.Consumption, waitDuration time.Duration, priority uint32, err error) {
	gc, err := c.tryGetResourceGroupController(ctx, resourceGroupName, true)
	if err != nil {
		return nil, nil, time.Duration(0), 0, err
	}
	return gc.onRequestWaitImpl(ctx, info)
}

// OnResponse is used to consume tokens after receiving response
func (c *ResourceGroupsController) OnResponse(
	resourceGroupName string, req RequestInfo, resp ResponseInfo,
) (*rmpb.Consumption, error) {
	gc, ok := c.loadGroupController(resourceGroupName)
	if !ok {
		log.Warn("[resource group controller] resource group name does not exist", zap.String("name", resourceGroupName))
		return &rmpb.Consumption{}, nil
	}
	return gc.onResponseImpl(req, resp)
}

// OnResponseWait is used to consume tokens after receiving response
func (c *ResourceGroupsController) OnResponseWait(
	ctx context.Context, resourceGroupName string, req RequestInfo, resp ResponseInfo,
) (*rmpb.Consumption, time.Duration, error) {
	gc, ok := c.loadGroupController(resourceGroupName)
	if !ok {
		log.Warn("[resource group controller] resource group name does not exist", zap.String("name", resourceGroupName))
		return &rmpb.Consumption{}, time.Duration(0), nil
	}
	return gc.onResponseWaitImpl(ctx, req, resp)
}

// IsBackgroundRequest If the resource group has background jobs, we should not record consumption and wait for it.
func (c *ResourceGroupsController) IsBackgroundRequest(ctx context.Context,
	resourceGroupName, requestResource string) bool {
	gc, err := c.tryGetResourceGroupController(ctx, resourceGroupName, false)
	if err != nil {
		return false
	}

	return c.checkBackgroundSettings(ctx, gc.getMeta().BackgroundSettings, requestResource)
}

func (c *ResourceGroupsController) checkBackgroundSettings(ctx context.Context, bg *rmpb.BackgroundSettings, requestResource string) bool {
	// fallback to default resource group.
	if bg == nil {
		gc, err := c.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
		if err != nil {
			return false
		}
		bg = gc.getMeta().BackgroundSettings
	}

	if bg == nil || len(requestResource) == 0 || len(bg.JobTypes) == 0 {
		return false
	}

	if _, after, ok := strings.CutLast(requestResource, "_"); ok {
		return slices.Contains(bg.JobTypes, after)
	}

	return false
}

// GetResourceGroup returns the meta setting of the given resource group name.
func (c *ResourceGroupsController) GetResourceGroup(resourceGroupName string) (*rmpb.ResourceGroup, error) {
	gc, err := c.tryGetResourceGroupController(c.loopCtx, resourceGroupName, false)
	if err != nil {
		return nil, err
	}
	return gc.getMeta(), nil
}

// ResourceGroupRuntimeState describes generic local runtime signals derived
// from token bucket responses.
type ResourceGroupRuntimeState struct {
	// HasLimitedBurst is true when the request-unit token bucket has a finite
	// burst limit instead of unlimited burst.
	HasLimitedBurst bool
}

// GetResourceGroupRuntimeState returns the resource group's local runtime
// state. The second return value is false when the controller has no usable
// local state for the group.
func (c *ResourceGroupsController) GetResourceGroupRuntimeState(resourceGroupName string) (ResourceGroupRuntimeState, bool) {
	gc, ok := c.loadGroupController(resourceGroupName)
	if !ok || gc.tombstone.Load() || !gc.initialRequestCompleted.Load() {
		return ResourceGroupRuntimeState{}, false
	}
	return ResourceGroupRuntimeState{
		HasLimitedBurst: !gc.burstable.Load(),
	}, true
}

// ReportConsumption is used to report ru consumption directly.
//
// Currently, this interface is used to report the consumption for TiFlash MPP cost
// after the query is finished.
func (c *ResourceGroupsController) ReportConsumption(resourceGroupName string, consumption *rmpb.Consumption) {
	gc, ok := c.loadGroupController(resourceGroupName)
	if !ok {
		log.Warn("[resource group controller] resource group name does not exist", zap.String("name", resourceGroupName))
		return
	}

	gc.addRUConsumption(consumption)
}

// ReportRUV2Consumption is used to report the experimental v2 RU consumption
// split by engine (TiKV, TiDB, TiFlash).
// RUv2 is only recorded for observation purposes without actual token deduction.
func (c *ResourceGroupsController) ReportRUV2Consumption(resourceGroupName string, tikvRUV2, tidbRUV2, tiflashRUV2 float64) {
	gc, ok := c.loadGroupController(resourceGroupName)
	if !ok {
		log.Warn("[resource group controller] resource group name does not exist", zap.String("name", resourceGroupName))
		return
	}

	gc.addRUV2Consumption(tikvRUV2, tidbRUV2, tiflashRUV2)
}

// IsDegraded returns whether the controller is in degraded mode.
func (c *ResourceGroupsController) IsDegraded() bool {
	return c.run.inDegradedMode.Load()
}
