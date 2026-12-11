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

package config

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coreos/go-semver/semver"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/errs"
	sc "github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

// Watcher is used to watch the PD for any configuration changes.
type Watcher struct {
	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc

	// schedulerConfigPathPrefix is the path prefix of the scheduler configuration in etcd:
	//  - Key: /pd/{cluster_id}/scheduler_config/{scheduler_name}
	//  - Value: configuration JSON.
	schedulerConfigPathPrefix string

	ttlConfigPrefix string

	etcdClient             *clientv3.Client
	configWatcher          *etcdutil.LoopWatcher
	ttlConfigWatcher       *etcdutil.LoopWatcher
	schedulerConfigWatcher *etcdutil.LoopWatcher

	basicCluster *core.BasicCluster

	// Some data, like the global schedule config, should be loaded into `PersistConfig`.
	*PersistConfig
	// Some data, like the scheduler configs, should be loaded into the storage
	// to make sure the coordinator could access them correctly.
	// It is a memory storage.
	storage storage.Storage
	// schedulersController is used to trigger the scheduler's config reloading.
	// Store as `*schedulers.Controller`.
	schedulersController atomic.Value
}

type persistedConfig struct {
	ClusterVersion semver.Version       `json:"cluster-version"`
	Schedule       sc.ScheduleConfig    `json:"schedule"`
	Replication    sc.ReplicationConfig `json:"replication"`
	Store          sc.StoreConfig       `json:"store"`
	PDServer       struct {
		KeyType string `json:"key-type"`
	} `json:"pd-server"`
}

// UnmarshalJSON consumes persisted schedule-field presence while decoding, so
// decoder metadata never leaks into the runtime ScheduleConfig.
func (c *persistedConfig) UnmarshalJSON(data []byte) error {
	type plainPersistedConfig persistedConfig
	if err := json.Unmarshal(data, (*plainPersistedConfig)(c)); err != nil {
		return err
	}
	var fields struct {
		Schedule json.RawMessage `json:"schedule"`
	}
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	if len(fields.Schedule) == 0 {
		return nil
	}
	return c.Schedule.MigrateDeprecatedFlagsFromJSON(fields.Schedule)
}

// NewWatcher creates a new watcher to watch the config meta change from PD.
func NewWatcher(
	ctx context.Context,
	etcdClient *clientv3.Client,
	persistConfig *PersistConfig,
	basicCluster *core.BasicCluster,
	storage storage.Storage,
) (*Watcher, error) {
	ctx, cancel := context.WithCancel(ctx)
	cw := &Watcher{
		ctx:                       ctx,
		cancel:                    cancel,
		ttlConfigPrefix:           sc.TTLConfigPrefix,
		schedulerConfigPathPrefix: keypath.SchedulerConfigPathPrefix(),
		etcdClient:                etcdClient,
		PersistConfig:             persistConfig,
		basicCluster:              basicCluster,
		storage:                   storage,
	}
	err := cw.initializeConfigWatcher()
	if err != nil {
		cw.Close()
		return nil, err
	}
	err = cw.initializeTTLConfigWatcher()
	if err != nil {
		cw.Close()
		return nil, err
	}
	err = cw.initializeSchedulerConfigWatcher()
	if err != nil {
		cw.Close()
		return nil, err
	}
	return cw, nil
}

// SetSchedulersController sets the schedulers controller.
func (cw *Watcher) SetSchedulersController(sc *schedulers.Controller) {
	cw.schedulersController.Store(sc)
}

func (cw *Watcher) getSchedulersController() *schedulers.Controller {
	sc := cw.schedulersController.Load()
	if sc == nil {
		return nil
	}
	return sc.(*schedulers.Controller)
}

func (cw *Watcher) initializeConfigWatcher() error {
	putFn := func(kv *mvccpb.KeyValue) error {
		cfg := &persistedConfig{
			Schedule: sc.ScheduleConfig{DefaultStoreLimit: sc.DefaultStoreLimitConfig()},
		}
		if err := json.Unmarshal(kv.Value, cfg); err != nil {
			log.Warn("failed to unmarshal scheduling config entry",
				zap.String("event-kv-key", string(kv.Key)), zap.Error(err))
			return err
		}
		log.Info("update scheduling config", zap.Reflect("new", cfg))
		AdjustScheduleCfg(&cfg.Schedule)
		cw.pdRawKeyType.Store(strings.TrimSpace(cfg.PDServer.KeyType) == constant.Raw.String())
		cw.SetClusterVersion(&cfg.ClusterVersion)
		cw.SetScheduleConfig(&cfg.Schedule)
		cw.SetReplicationConfig(&cfg.Replication)
		cw.SetStoreConfig(&cfg.Store)
		cw.refreshStoreRateLimits(&cfg.Schedule)
		return nil
	}
	deleteFn := func(*mvccpb.KeyValue) error {
		return nil
	}
	cw.configWatcher = etcdutil.NewLoopWatcher(
		cw.ctx, &cw.wg,
		cw.etcdClient,
		"scheduling-config-watcher",
		// Watch configuration JSON
		keypath.ConfigPath(),
		func([]*clientv3.Event) error { return nil },
		putFn, deleteFn,
		func([]*clientv3.Event) error { return nil },
		false, /* withPrefix */
	)
	cw.configWatcher.SetReloadOnCompaction()
	cw.configWatcher.StartWatchLoop()
	return cw.configWatcher.WaitLoad()
}

func normalizeStoreLimitVersion(version string) string {
	if version == storelimit.VersionV2 {
		return storelimit.VersionV2
	}
	return storelimit.VersionV1
}

func resetStoreRateLimit(limit *storelimit.StoreRateLimit, storeID uint64, cfg *sc.ScheduleConfig) {
	// Read without recreating missing entries, including tombstoned stores.
	storeLimit, ok := cfg.StoreLimit[storeID]
	if !ok {
		storeLimit = cfg.GetDefaultStoreLimit()
	}
	limit.Reset(storeLimit.AddPeer/operator.StoreBalanceBaseTime, storelimit.AddPeer)
	limit.Reset(storeLimit.RemovePeer/operator.StoreBalanceBaseTime, storelimit.RemovePeer)
	limit.Reset(storeLimit.TransferLeaderIn/operator.StoreBalanceBaseTime, storelimit.TransferLeaderIn)
}

func (o *PersistConfig) refreshStoreRateLimit(limit *storelimit.StoreRateLimit, storeID uint64) {
	for _, typ := range []storelimit.Type{storelimit.AddPeer, storelimit.RemovePeer, storelimit.TransferLeaderIn} {
		limit.Refresh(typ, func() float64 {
			return o.PeekStoreLimitByType(storeID, typ) / operator.StoreBalanceBaseTime
		})
	}
}

func syncStoreLimitOnClone(store *core.StoreInfo, cfg *sc.ScheduleConfig) {
	targetVersion := normalizeStoreLimitVersion(cfg.StoreLimitVersion)
	if limit := store.GetStoreLimit(); limit != nil && limit.Version() == targetVersion {
		return
	}
	var next storelimit.StoreLimit
	if targetVersion == storelimit.VersionV2 {
		next = storelimit.NewSlidingWindows()
	} else {
		rateLimit := storelimit.NewStoreRateLimit(0.0).(*storelimit.StoreRateLimit)
		resetStoreRateLimit(rateLimit, store.GetID(), cfg)
		next = rateLimit
	}
	core.SetStoreLimit(next)(store)
}

// NewStoreLimitOption returns a StoreCreateOption that initializes a newly
// constructed StoreInfo's limiter from the latest schedule configuration.
func (o *PersistConfig) NewStoreLimitOption() core.StoreCreateOption {
	return func(store *core.StoreInfo) {
		cfg := o.GetScheduleConfig()
		if normalizeStoreLimitVersion(cfg.StoreLimitVersion) != storelimit.VersionV2 {
			if rateLimit, ok := store.GetStoreLimit().(*storelimit.StoreRateLimit); ok {
				resetStoreRateLimit(rateLimit, store.GetID(), cfg)
				return
			}
		}
		syncStoreLimitOnClone(store, cfg)
	}
}

// SyncStoreLimitOption returns a StoreCreateOption that switches a store's
// limiter on version mismatch using the latest schedule configuration while
// preserving matching-version limiters.
func (o *PersistConfig) SyncStoreLimitOption() core.StoreCreateOption {
	return func(store *core.StoreInfo) {
		syncStoreLimitOnClone(store, o.GetScheduleConfig())
	}
}

// SyncStoreLimit reconciles a store's limiter in basicCluster with the latest
// schedule configuration.
func (o *PersistConfig) SyncStoreLimit(basicCluster *core.BasicCluster, storeID uint64) {
	store := basicCluster.GetStore(storeID)
	if store == nil {
		return
	}
	targetVersion := normalizeStoreLimitVersion(o.GetStoreLimitVersion())
	failpoint.InjectCall("syncStoreLimitBeforeApply")
	if targetVersion == storelimit.VersionV2 {
		if limit := store.GetStoreLimit(); limit != nil && limit.Version() == storelimit.VersionV2 {
			return
		}
		basicCluster.PutStore(store, o.SyncStoreLimitOption())
		return
	}
	if rateLimit, ok := store.GetStoreLimit().(*storelimit.StoreRateLimit); ok {
		o.refreshStoreRateLimit(rateLimit, storeID)
		return
	}
	basicCluster.PutStore(store, o.SyncStoreLimitOption())
}

func (cw *Watcher) refreshStoreRateLimits(cfg *sc.ScheduleConfig) {
	for _, store := range cw.basicCluster.GetStores() {
		if normalizeStoreLimitVersion(cfg.StoreLimitVersion) == storelimit.VersionV2 {
			if limit := store.GetStoreLimit(); limit != nil && limit.Version() == storelimit.VersionV2 {
				continue
			}
		} else if rateLimit, ok := store.GetStoreLimit().(*storelimit.StoreRateLimit); ok {
			if cw.PersistConfig != nil {
				cw.refreshStoreRateLimit(rateLimit, store.GetID())
			} else {
				resetStoreRateLimit(rateLimit, store.GetID(), cfg)
			}
			continue
		}
		cw.basicCluster.PutStore(store, func(s *core.StoreInfo) {
			latest := cfg
			if cw.PersistConfig != nil {
				latest = cw.GetScheduleConfig()
			}
			syncStoreLimitOnClone(s, latest)
		})
	}
}

func (cw *Watcher) initializeTTLConfigWatcher() error {
	putFn := func(kv *mvccpb.KeyValue) error {
		key := strings.TrimPrefix(string(kv.Key), sc.TTLConfigPrefix+"/")
		value := string(kv.Value)
		leaseID := kv.Lease
		resp, err := cw.etcdClient.TimeToLive(cw.ctx, clientv3.LeaseID(leaseID))
		if err != nil {
			return err
		}
		log.Info("update scheduling ttl config", zap.String("key", key), zap.String("value", value))
		cw.ttl.PutWithTTL(key, value, time.Duration(resp.TTL)*time.Second)
		return nil
	}
	deleteFn := func(kv *mvccpb.KeyValue) error {
		key := strings.TrimPrefix(string(kv.Key), sc.TTLConfigPrefix+"/")
		cw.ttl.PutWithTTL(key, nil, 0)
		return nil
	}
	cw.ttlConfigWatcher = etcdutil.NewLoopWatcher(
		cw.ctx, &cw.wg,
		cw.etcdClient,
		"scheduling-ttl-config-watcher", cw.ttlConfigPrefix,
		func([]*clientv3.Event) error { return nil },
		putFn, deleteFn,
		func([]*clientv3.Event) error { return nil },
		true, /* withPrefix */
	)
	cw.ttlConfigWatcher.SetReconcileDeletedKeys()
	cw.ttlConfigWatcher.StartWatchLoop()
	return cw.ttlConfigWatcher.WaitLoad()
}

func (cw *Watcher) initializeSchedulerConfigWatcher() error {
	putFn := func(kv *mvccpb.KeyValue) error {
		key := string(kv.Key)
		name := strings.TrimPrefix(key, cw.schedulerConfigPathPrefix)
		log.Info("update scheduler config", zap.String("name", name),
			zap.String("value", string(kv.Value)))
		err := cw.storage.SaveSchedulerConfig(name, kv.Value)
		if err != nil {
			log.Warn("failed to save scheduler config",
				zap.String("event-kv-key", key),
				zap.String("trimmed-key", name),
				zap.Error(err))
			return err
		}
		// Ensure the scheduler config could be updated as soon as possible.
		if sc := cw.getSchedulersController(); sc != nil {
			err1 := sc.ReloadSchedulerConfig(name)
			if errors.Is(err1, errs.ErrSchedulerNotFound) {
				// Mostly it is caused by the coordinator doesn't start running.
				// But to prevent the scheduler is truly not found, we still add a debug log here.
				log.Debug("failed to reload scheduler config, scheduler not found",
					zap.String("scheduler-name", name),
					zap.Error(err1))
				return nil
			}
			return err1
		}
		return nil
	}
	deleteFn := func(kv *mvccpb.KeyValue) error {
		key := string(kv.Key)
		log.Info("remove scheduler config", zap.String("key", key))
		return cw.storage.RemoveSchedulerConfig(
			strings.TrimPrefix(key, cw.schedulerConfigPathPrefix),
		)
	}
	cw.schedulerConfigWatcher = etcdutil.NewLoopWatcher(
		cw.ctx, &cw.wg,
		cw.etcdClient,
		"scheduling-scheduler-config-watcher",
		// To keep the consistency with the previous code, we should trim the suffix `/`.
		strings.TrimSuffix(cw.schedulerConfigPathPrefix, "/"),
		func([]*clientv3.Event) error { return nil },
		putFn, deleteFn,
		func([]*clientv3.Event) error { return nil },
		true, /* withPrefix */
	)
	cw.schedulerConfigWatcher.SetReconcileDeletedKeys()
	cw.schedulerConfigWatcher.StartWatchLoop()
	return cw.schedulerConfigWatcher.WaitLoad()
}

// Close closes the watcher.
func (cw *Watcher) Close() {
	cw.cancel()
	cw.wg.Wait()
}
