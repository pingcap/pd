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
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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

func (cw *Watcher) refreshStoreRateLimits(cfg *sc.ScheduleConfig) {
	for _, store := range cw.basicCluster.GetStores() {
		limit, ok := store.GetStoreLimit().(*storelimit.StoreRateLimit)
		if !ok {
			continue
		}
		// Read without recreating missing entries, including tombstoned stores.
		storeLimit, ok := cfg.StoreLimit[store.GetID()]
		if !ok {
			storeLimit = cfg.GetDefaultStoreLimit()
		}
		limit.Reset(storeLimit.AddPeer/operator.StoreBalanceBaseTime, storelimit.AddPeer)
		limit.Reset(storeLimit.RemovePeer/operator.StoreBalanceBaseTime, storelimit.RemovePeer)
		limit.Reset(storeLimit.TransferLeaderIn/operator.StoreBalanceBaseTime, storelimit.TransferLeaderIn)
	}
}

func (cw *Watcher) initializeTTLConfigWatcher() error {
	var batchErr error
	putFn := func(kv *mvccpb.KeyValue) error {
		err := cw.applyTTLConfig(cw.ctx, kv)
		if err != nil {
			if batchErr == nil {
				batchErr = err
			}
			return err
		}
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
		func([]*clientv3.Event) error {
			batchErr = nil
			return nil
		},
		putFn, deleteFn,
		func([]*clientv3.Event) error { return batchErr },
		true, /* withPrefix */
	)
	cw.ttlConfigWatcher.SetReconcileDeletedKeys()
	// A failed batch does not record a TTL entry that was already applied.
	// The snapshot reconciliation has to see those live entries, or a key
	// deleted in etcd before compaction stays in the running limits.
	cw.ttlConfigWatcher.SetAdditionalDeleteKeys(func() []string {
		keys := cw.ttl.GetAllID()
		for i := range keys {
			keys[i] = sc.TTLConfigPrefix + "/" + keys[i]
		}
		return keys
	})
	// A lease lookup that keeps failing must not pin the watch to that
	// revision: later deletes would never be read, and a snapshot would skip
	// them while another key in it still fails. Reload the current prefix
	// instead, and drop local entries that etcd no longer has.
	cw.ttlConfigWatcher.SetCompactionReloadFn(cw.reloadTTLSnapshot)
	cw.ttlConfigWatcher.SetRetryOnPostEventError()
	cw.ttlConfigWatcher.StartWatchLoop()
	return cw.ttlConfigWatcher.WaitLoad()
}

func (cw *Watcher) applyTTLConfig(ctx context.Context, kv *mvccpb.KeyValue) error {
	key := strings.TrimPrefix(string(kv.Key), sc.TTLConfigPrefix+"/")
	value := string(kv.Value)
	resp, err := cw.etcdClient.TimeToLive(ctx, clientv3.LeaseID(kv.Lease))
	failpoint.Inject("ttlConfigTimeToLiveTemporaryFail", func() {
		err = status.Error(codes.Unavailable, "temporary ttl lookup failure")
	})
	if err != nil {
		// A missing lease is deterministic. Retrying it would stall later
		// keys under this prefix. A broken etcd connection is not.
		if ctx.Err() != nil || !isTransientEtcdError(err) {
			log.Warn("skip scheduling ttl config update",
				zap.String("key", key), zap.Error(err))
			return nil
		}
		return err
	}
	log.Info("update scheduling ttl config", zap.String("key", key), zap.String("value", value))
	cw.ttl.PutWithTTL(key, value, time.Duration(resp.TTL)*time.Second)
	return nil
}

// reloadTTLSnapshot applies the current TTL prefix and removes local entries
// that are no longer in etcd. A key whose lease lookup fails stays untouched
// and is retried; its failure does not keep a deleted sibling.
func (cw *Watcher) reloadTTLSnapshot(ctx context.Context) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	seen := make(map[string]struct{})
	var applyErr error
	var revision int64
	startKey := cw.ttlConfigPrefix
	endKey := clientv3.GetPrefixRangeEnd(cw.ttlConfigPrefix)
	for {
		opts := []clientv3.OpOption{clientv3.WithRange(endKey)}
		if revision > 0 {
			opts = append(opts, clientv3.WithRev(revision))
		}
		resp, err := etcdutil.EtcdKVGetWithContext(ctx, cw.etcdClient, startKey, opts...)
		if err != nil {
			return 0, err
		}
		if revision == 0 {
			revision = resp.Header.Revision
		}
		kvs := resp.Kvs
		if resp.More && len(kvs) > 0 {
			startKey = string(kvs[len(kvs)-1].Key)
			kvs = kvs[:len(kvs)-1]
		}
		for _, kv := range kvs {
			seen[string(kv.Key)] = struct{}{}
			if err := cw.applyTTLConfig(ctx, kv); err != nil && applyErr == nil {
				applyErr = err
			}
		}
		if !resp.More {
			break
		}
	}
	for _, id := range cw.ttl.GetAllID() {
		if _, ok := seen[cw.ttlConfigPrefix+"/"+id]; ok {
			continue
		}
		cw.ttl.PutWithTTL(id, nil, 0)
	}
	if applyErr != nil {
		return 0, applyErr
	}
	return revision + 1, nil
}

func (cw *Watcher) initializeSchedulerConfigWatcher() error {
	var batchErr error
	// A failed batch does not record keys whose put already wrote MemoryKV.
	// Compaction then reloads a snapshot and only deletes tracked keys, so a
	// sibling removed in etcd would otherwise remain locally.
	published := make(map[string]struct{})
	noteTransient := func(err error) error {
		if batchErr == nil {
			batchErr = err
		}
		return err
	}
	putFn := func(kv *mvccpb.KeyValue) error {
		key := string(kv.Key)
		name := strings.TrimPrefix(key, cw.schedulerConfigPathPrefix)
		failpoint.InjectCall("countSchedulerConfigPut")
		log.Info("update scheduler config", zap.String("name", name),
			zap.String("value", string(kv.Value)))
		err := cw.storage.SaveSchedulerConfig(name, kv.Value)
		if err != nil {
			log.Warn("failed to save scheduler config",
				zap.String("event-kv-key", key),
				zap.String("trimmed-key", name),
				zap.Error(err))
			return noteTransient(err)
		}
		published[key] = struct{}{}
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
			if err1 != nil && isPermanentSchedulerConfigError(err1) {
				// Replaying one bad payload would stall later keys under this prefix.
				log.Warn("skip malformed scheduler config",
					zap.String("scheduler-name", name), zap.Error(err1))
				return nil
			}
			if err1 != nil {
				return noteTransient(err1)
			}
		}
		return nil
	}
	deleteFn := func(kv *mvccpb.KeyValue) error {
		key := string(kv.Key)
		log.Info("remove scheduler config", zap.String("key", key))
		err := cw.storage.RemoveSchedulerConfig(
			strings.TrimPrefix(key, cw.schedulerConfigPathPrefix),
		)
		if err != nil {
			return noteTransient(err)
		}
		delete(published, key)
		return nil
	}
	cw.schedulerConfigWatcher = etcdutil.NewLoopWatcher(
		cw.ctx, &cw.wg,
		cw.etcdClient,
		"scheduling-scheduler-config-watcher",
		// To keep the consistency with the previous code, we should trim the suffix `/`.
		strings.TrimSuffix(cw.schedulerConfigPathPrefix, "/"),
		func([]*clientv3.Event) error {
			batchErr = nil
			return nil
		},
		putFn, deleteFn,
		func([]*clientv3.Event) error { return batchErr },
		true, /* withPrefix */
	)
	cw.schedulerConfigWatcher.SetReconcileDeletedKeys()
	cw.schedulerConfigWatcher.SetAdditionalDeleteKeys(func() []string {
		keys := make([]string, 0, len(published))
		for key := range published {
			keys = append(keys, key)
		}
		return keys
	})
	cw.schedulerConfigWatcher.SetRetryOnPostEventError()
	cw.schedulerConfigWatcher.StartWatchLoop()
	return cw.schedulerConfigWatcher.WaitLoad()
}

func isPermanentSchedulerConfigError(err error) bool {
	return errors.Is(err, errs.ErrJSONUnmarshal) || errors.Is(err, errs.ErrSchedulerConfig)
}

func isTransientEtcdError(err error) bool {
	// etcd's client returns rpctypes.EtcdError after its own retries. That
	// type does not implement a gRPC status, so status.Code reports Unknown
	// for a timeout whose Code() is Unavailable.
	code := status.Code(err)
	if serverError, ok := errors.AsType[rpctypes.EtcdError](err); ok {
		code = serverError.Code()
	}
	switch code {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted:
		return true
	default:
		return false
	}
}

// Close closes the watcher.
func (cw *Watcher) Close() {
	cw.cancel()
	cw.wg.Wait()
}
