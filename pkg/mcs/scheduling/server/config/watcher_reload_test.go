// Copyright 2026 TiKV Project Authors.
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
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/cache"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	scheduleconfig "github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
)

const schedulerConfigReloadFailpoint = "github.com/tikv/pd/pkg/schedule/schedulers/loadSchedulerConfigTemporaryFail"

var registerSchedulersOnce sync.Once

func TestPermanentSchedulerConfigError(t *testing.T) {
	re := require.New(t)
	re.True(isPermanentSchedulerConfigError(errs.ErrJSONUnmarshal.FastGenByArgs()))
	re.True(isPermanentSchedulerConfigError(errs.ErrSchedulerConfig.FastGenByArgs("invalid pending-weight")))
	re.False(isPermanentSchedulerConfigError(errors.New("temporary scheduler config reload failure")))
	re.False(isPermanentSchedulerConfigError(errs.ErrNotBootstrapped.FastGenByArgs()))
}

func TestTransientEtcdError(t *testing.T) {
	re := require.New(t)
	re.True(isTransientEtcdError(status.Error(codes.Unavailable, "down")))
	re.True(isTransientEtcdError(status.Error(codes.DeadlineExceeded, "timeout")))
	re.True(isTransientEtcdError(status.Error(codes.ResourceExhausted, "full")))
	re.True(isTransientEtcdError(status.Error(codes.Aborted, "abort")))
	re.False(isTransientEtcdError(status.Error(codes.NotFound, "missing lease")))
	re.False(isTransientEtcdError(status.Error(codes.Canceled, "canceled")))
	re.False(isTransientEtcdError(errors.New("lease not found")))
	// The etcd client wraps a timeout as EtcdError. status.Code misses it.
	re.Equal(codes.Unknown, status.Code(rpctypes.ErrTimeout))
	re.True(isTransientEtcdError(rpctypes.ErrTimeout))
	re.False(isTransientEtcdError(rpctypes.ErrUserNotFound))
}

func TestSchedulerConfigReloadRetriesTransientFailure(t *testing.T) {
	re := require.New(t)
	env := startSchedulerConfigWatch(t)

	re.NoError(failpoint.Enable(schedulerConfigReloadFailpoint, "1*return(true)"))
	t.Cleanup(func() {
		re.NoError(failpoint.Disable(schedulerConfigReloadFailpoint))
	})

	_, err := env.client.Put(env.ctx, keypath.SchedulerConfigPath(types.ShuffleRegionScheduler.String()),
		`{"ranges":[],"roles":["learner"]}`)
	re.NoError(err)
	_, err = env.client.Put(env.ctx, keypath.SchedulerConfigPath("other-scheduler"), `{"ok":true}`)
	re.NoError(err)

	testutil.Eventually(re, func() bool {
		return schedulerRoles(env.controller) == "learner" && env.hasConfig("other-scheduler")
	})
}

func TestMalformedSchedulerConfigDoesNotBlockLaterUpdates(t *testing.T) {
	re := require.New(t)
	env := startSchedulerConfigWatch(t)
	before := schedulerRoles(env.controller)
	re.Equal("leader,follower,learner", before)

	var schedulerConfigPutAttempts atomic.Int32
	const countSchedulerConfigPut = "github.com/tikv/pd/pkg/mcs/scheduling/server/config/countSchedulerConfigPut"
	re.NoError(failpoint.EnableCall(countSchedulerConfigPut, func() {
		schedulerConfigPutAttempts.Add(1)
	}))
	t.Cleanup(func() {
		re.NoError(failpoint.Disable(countSchedulerConfigPut))
	})

	_, err := env.client.Put(env.ctx, keypath.SchedulerConfigPath(types.ShuffleRegionScheduler.String()), `{`)
	re.NoError(err)
	_, err = env.client.Put(env.ctx, keypath.SchedulerConfigPath("other-scheduler"), `{"ok":true}`)
	re.NoError(err)

	testutil.Eventually(re, func() bool {
		return env.hasConfig("other-scheduler")
	})
	time.Sleep(3 * time.Second)
	attempts := schedulerConfigPutAttempts.Load()
	re.Positive(attempts)
	re.LessOrEqual(attempts, int32(4))
	re.Equal(before, schedulerRoles(env.controller))
}

func TestTTLConfigRetriesTransientLeaseLookup(t *testing.T) {
	re := require.New(t)
	env := startSchedulerConfigWatch(t)
	const ttlFailpoint = "github.com/tikv/pd/pkg/mcs/scheduling/server/config/ttlConfigTimeToLiveTemporaryFail"
	re.NoError(failpoint.Enable(ttlFailpoint, "1*return(true)"))
	t.Cleanup(func() {
		re.NoError(failpoint.Disable(ttlFailpoint))
	})

	lease, err := env.client.Grant(env.ctx, 60)
	re.NoError(err)
	_, err = env.client.Put(env.ctx, scheduleconfig.TTLConfigPrefix+"/zone", "z1", clientv3.WithLease(lease.ID))
	re.NoError(err)

	testutil.Eventually(re, func() bool {
		value, ok := env.watcher.GetTTLData("zone")
		return ok && value == "z1"
	})
}

func TestCompactedRetryDropsDeletedSchedulerConfig(t *testing.T) {
	re := require.New(t)
	env := startSchedulerConfigWatch(t)
	shuffle := keypath.SchedulerConfigPath(types.ShuffleRegionScheduler.String())
	other := keypath.SchedulerConfigPath("review-sibling")
	re.NoError(failpoint.Enable(schedulerConfigReloadFailpoint, "1*return(true)"))
	t.Cleanup(func() {
		re.NoError(failpoint.Disable(schedulerConfigReloadFailpoint))
	})

	_, err := env.client.Txn(env.ctx).Then(
		clientv3.OpPut(shuffle, `{"ranges":[],"roles":["learner"]}`),
		clientv3.OpPut(other, `{"ok":true}`),
	).Commit()
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		return env.hasConfig("review-sibling") && schedulerRoles(env.controller) != "learner"
	}, testutil.WithWaitFor(2*time.Second), testutil.WithTickInterval(5*time.Millisecond))

	_, err = env.client.Delete(env.ctx, other)
	re.NoError(err)
	marker, err := env.client.Put(env.ctx, "/review-outside-watched-prefix", "marker")
	re.NoError(err)
	_, err = env.client.Compact(env.ctx, marker.Header.Revision, clientv3.WithCompactPhysical())
	re.NoError(err)

	testutil.Eventually(re, func() bool {
		return schedulerRoles(env.controller) == "learner" && !env.hasConfig("review-sibling")
	})
}

func TestInitialTTLLoadRetriesTransientFirstKey(t *testing.T) {
	re := require.New(t)
	env := startSchedulerConfigWatch(t)
	env.watcher.Close()

	lease, err := env.client.Grant(env.ctx, 60)
	re.NoError(err)
	_, err = env.client.Txn(env.ctx).Then(
		clientv3.OpPut(scheduleconfig.TTLConfigPrefix+"/alpha", "a", clientv3.WithLease(lease.ID)),
		clientv3.OpPut(scheduleconfig.TTLConfigPrefix+"/beta", "b", clientv3.WithLease(lease.ID)),
	).Commit()
	re.NoError(err)
	const ttlFailpoint = "github.com/tikv/pd/pkg/mcs/scheduling/server/config/ttlConfigTimeToLiveTemporaryFail"
	re.NoError(failpoint.Enable(ttlFailpoint, "1*return(true)"))
	t.Cleanup(func() { re.NoError(failpoint.Disable(ttlFailpoint)) })

	watcher, err := NewWatcher(
		env.ctx,
		env.client,
		NewPersistConfig(NewConfig(), cache.NewStringTTL(env.ctx, time.Minute, time.Hour)),
		core.NewBasicCluster(),
		env.storage,
	)
	re.NoError(err)
	env.watcher = watcher
	second, found := watcher.GetTTLData("beta")
	re.True(found, "the sibling proves the startup snapshot ran")
	re.Equal("b", second)
	first, found := watcher.GetTTLData("alpha")
	re.True(found, "startup must retry the first key on a transient lease lookup error")
	re.Equal("a", first)
}

func TestRebuiltTTLWatcherDropsDeletedRegionLimit(t *testing.T) {
	re := require.New(t)
	env := startSchedulerConfigWatch(t)
	schedule := *env.watcher.GetScheduleConfig()
	schedule.RegionScheduleLimit = 2048
	env.watcher.SetScheduleConfig(&schedule)
	original := env.watcher.GetRegionScheduleLimit()
	re.Equal(uint64(2048), original)
	regionKey := scheduleconfig.TTLConfigPrefix + "/" + scheduleconfig.RegionScheduleLimitKey
	lease, err := env.client.Grant(env.ctx, 120)
	re.NoError(err)
	_, err = env.client.Put(env.ctx, regionKey, "0", clientv3.WithLease(lease.ID))
	re.NoError(err)
	re.Eventually(func() bool { return env.watcher.GetRegionScheduleLimit() == 0 }, 5*time.Second, 10*time.Millisecond)

	persist := env.watcher.PersistConfig
	env.watcher.Close()
	_, err = env.client.Delete(env.ctx, regionKey)
	re.NoError(err)
	resp, err := env.client.Get(env.ctx, regionKey)
	re.NoError(err)
	re.Empty(resp.Kvs)

	rebuilt, err := NewWatcher(env.ctx, env.client, persist, core.NewBasicCluster(), env.storage)
	re.NoError(err)
	env.watcher = rebuilt
	re.Equal(original, rebuilt.GetRegionScheduleLimit())
}

func TestFailedSchedulerSnapshotDropsDeletedKey(t *testing.T) {
	re := require.New(t)
	env := startSchedulerConfigWatch(t)
	shuffle := types.ShuffleRegionScheduler.String()
	const desired = `{"ranges":[],"roles":["learner"]}`
	const healthyRoles = "leader,follower,learner"
	const fresh = "zz-review-snapshot-only"
	liveGate := make(chan struct{})
	snapshotGate := make(chan struct{})
	liveReached := make(chan struct{})
	snapshotReached := make(chan struct{})
	var releaseLive, releaseSnapshot sync.Once
	defer releaseLive.Do(func() { close(liveGate) })
	defer releaseSnapshot.Do(func() { close(snapshotGate) })
	var puts atomic.Int32
	const countSchedulerConfigPut = "github.com/tikv/pd/pkg/mcs/scheduling/server/config/countSchedulerConfigPut"
	re.NoError(failpoint.EnableCall(countSchedulerConfigPut, func() {
		switch puts.Add(1) {
		case 2:
			close(liveReached)
			<-liveGate
		case 5:
			close(snapshotReached)
			<-snapshotGate
		}
	}))
	t.Cleanup(func() { re.NoError(failpoint.Disable(countSchedulerConfigPut)) })
	re.NoError(failpoint.Enable(schedulerConfigReloadFailpoint, "return(true)"))
	var disableReload sync.Once
	disable := func() { re.NoError(failpoint.Disable(schedulerConfigReloadFailpoint)) }
	defer disableReload.Do(disable)
	wait := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(8 * time.Second):
			t.Fatal("watcher did not reach controlled callback")
		}
	}
	_, err := env.client.Txn(env.ctx).Then(
		clientv3.OpPut(keypath.SchedulerConfigPath(shuffle), desired),
		clientv3.OpPut(keypath.SchedulerConfigPath("zz-review-live-gate"), `{"ok":true}`),
	).Commit()
	re.NoError(err)
	wait(liveReached)
	value, err := env.storage.LoadSchedulerConfig(shuffle)
	re.NoError(err)
	re.JSONEq(desired, value)
	re.Equal(healthyRoles, schedulerRoles(env.controller))
	_, err = env.client.Delete(env.ctx, keypath.SchedulerConfigPath("zz-review-live-gate"))
	re.NoError(err)
	_, err = env.client.Txn(env.ctx).Then(
		clientv3.OpPut(keypath.SchedulerConfigPath(fresh), `{"ok":true}`),
		clientv3.OpPut(keypath.SchedulerConfigPath("zzz-review-snapshot-gate"), `{"ok":true}`),
	).Commit()
	re.NoError(err)
	marker, err := env.client.Put(env.ctx, "/review-outside-watched-prefix", "marker")
	re.NoError(err)
	_, err = env.client.Compact(env.ctx, marker.Header.Revision, clientv3.WithCompactPhysical())
	re.NoError(err)
	releaseLive.Do(func() { close(liveGate) })
	wait(snapshotReached)
	re.True(env.hasConfig(fresh))
	re.Equal(healthyRoles, schedulerRoles(env.controller))
	_, err = env.client.Delete(env.ctx, keypath.SchedulerConfigPath(fresh))
	re.NoError(err)
	disableReload.Do(disable)
	releaseSnapshot.Do(func() { close(snapshotGate) })
	re.Eventually(func() bool {
		return schedulerRoles(env.controller) == "learner" && !env.hasConfig("zz-review-live-gate")
	}, 10*time.Second, 10*time.Millisecond)
	_, err = env.client.Put(env.ctx, keypath.SchedulerConfigPath("zz-review-after"), `{"ok":true}`)
	re.NoError(err)
	re.Eventually(func() bool { return env.hasConfig("zz-review-after") }, 5*time.Second, 10*time.Millisecond)
	resp, err := env.client.Get(env.ctx, keypath.SchedulerConfigPath(fresh))
	re.NoError(err)
	re.Empty(resp.Kvs)
	re.False(env.hasConfig(fresh))
}

func TestTTLOverrideAcrossCompactedRetry(t *testing.T) {
	for _, compact := range []bool{false, true} {
		t.Run(fmt.Sprintf("compact_%t", compact), func(t *testing.T) {
			re := require.New(t)
			env := startSchedulerConfigWatch(t)
			leaderKey := scheduleconfig.TTLConfigPrefix + "/" + scheduleconfig.LeaderScheduleLimitKey
			regionKey := scheduleconfig.TTLConfigPrefix + "/" + scheduleconfig.RegionScheduleLimitKey
			expectedRegion := env.watcher.GetRegionScheduleLimit()
			const override uint64 = 777
			re.NotEqual(override, expectedRegion)
			lease, err := env.client.Grant(env.ctx, 120)
			re.NoError(err)
			const ttlFailpoint = "github.com/tikv/pd/pkg/mcs/scheduling/server/config/ttlConfigTimeToLiveTemporaryFail"
			re.NoError(failpoint.Enable(ttlFailpoint, "1*return(true)"))
			t.Cleanup(func() {
				re.NoError(failpoint.Disable(ttlFailpoint))
			})

			_, err = env.client.Txn(env.ctx).Then(
				clientv3.OpPut(leaderKey, "131", clientv3.WithLease(lease.ID)),
				clientv3.OpPut(regionKey, "777", clientv3.WithLease(lease.ID)),
			).Commit()
			re.NoError(err)
			re.Eventually(func() bool {
				return env.watcher.GetRegionScheduleLimit() == override
			}, 3*time.Second, time.Millisecond)

			_, err = env.client.Delete(env.ctx, regionKey)
			re.NoError(err)
			marker, err := env.client.Put(env.ctx, "/review-marker", "marker")
			re.NoError(err)
			if compact {
				_, err = env.client.Compact(env.ctx, marker.Header.Revision, clientv3.WithCompactPhysical())
				re.NoError(err)
			}
			re.Eventually(func() bool {
				return env.watcher.GetLeaderScheduleLimit() == 131
			}, 5*time.Second, 10*time.Millisecond)
			resp, err := env.client.Get(env.ctx, regionKey)
			re.NoError(err)
			re.Empty(resp.Kvs)
			re.Eventually(func() bool {
				return env.watcher.GetRegionScheduleLimit() == expectedRegion
			}, time.Second, 10*time.Millisecond)
		})
	}
}

type schedulerWatchEnv struct {
	ctx        context.Context
	client     *clientv3.Client
	controller *schedulers.Controller
	storage    storage.Storage
	watcher    *Watcher
}

type reviewLease struct {
	clientv3.Lease
	unavailable atomic.Bool
}

func (l *reviewLease) TimeToLive(ctx context.Context, id clientv3.LeaseID, opts ...clientv3.LeaseOption) (*clientv3.LeaseTimeToLiveResponse, error) {
	if l.unavailable.Load() {
		return nil, status.Error(codes.Unavailable, "injected lease lookup failure")
	}
	return l.Lease.TimeToLive(ctx, id, opts...)
}

func TestDeletedTTLWhileLeaseLookupFails(t *testing.T) {
	re := require.New(t)
	keypath.SetClusterID(11785)
	t.Cleanup(keypath.ResetClusterID)
	cfg := etcdutil.NewTestEtcdConfig()
	cfg.Dir = t.TempDir()
	re.NoError(os.RemoveAll(cfg.Dir))
	etcd, err := embed.StartEtcd(cfg)
	re.NoError(err)
	t.Cleanup(etcd.Close)
	<-etcd.Server.ReadyNotify()
	client, err := etcdutil.CreateEtcdClient(nil, cfg.ListenClientUrls, etcdutil.TestEtcdClientPurpose, true)
	re.NoError(err)
	t.Cleanup(func() { re.NoError(client.Close()) })
	leaseClient := &reviewLease{Lease: client.Lease}
	client.Lease = leaseClient
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	schedulingConfig := NewConfig()
	schedulingConfig.Schedule.RegionScheduleLimit = 2048
	watcher, err := NewWatcher(ctx, client,
		NewPersistConfig(schedulingConfig, cache.NewStringTTL(ctx, time.Minute, time.Hour)),
		core.NewBasicCluster(), storage.NewStorageWithMemoryBackend())
	re.NoError(err)
	t.Cleanup(watcher.Close)

	original := watcher.GetRegionScheduleLimit()
	const override = uint64(0)
	re.NotEqual(override, original)
	regionLease, err := client.Grant(ctx, 120)
	re.NoError(err)
	leaderLease, err := client.Grant(ctx, 120)
	re.NoError(err)
	regionKey := scheduleconfig.TTLConfigPrefix + "/" + scheduleconfig.RegionScheduleLimitKey
	leaderKey := scheduleconfig.TTLConfigPrefix + "/" + scheduleconfig.LeaderScheduleLimitKey
	_, err = client.Put(ctx, regionKey, "0", clientv3.WithLease(regionLease.ID))
	re.NoError(err)
	re.Eventually(func() bool { return watcher.GetRegionScheduleLimit() == override }, 5*time.Second, 10*time.Millisecond)

	leaseClient.unavailable.Store(true)
	_, err = client.Put(ctx, leaderKey, "131", clientv3.WithLease(leaderLease.ID))
	re.NoError(err)
	time.Sleep(1500 * time.Millisecond)
	_, err = client.Delete(ctx, regionKey)
	re.NoError(err)
	time.Sleep(500 * time.Millisecond)
	marker, err := client.Put(ctx, "/review-pr11785-marker", "x")
	re.NoError(err)
	_, err = client.Compact(ctx, marker.Header.Revision, clientv3.WithCompactPhysical())
	re.NoError(err)
	time.Sleep(3500 * time.Millisecond)
	resp, err := client.Get(ctx, regionKey)
	re.NoError(err)
	re.Empty(resp.Kvs)
	re.Equal(original, watcher.GetRegionScheduleLimit())

	leaseClient.unavailable.Store(false)
	re.Eventually(func() bool { return watcher.GetRegionScheduleLimit() == original }, 10*time.Second, 10*time.Millisecond)
}

func (e *schedulerWatchEnv) hasConfig(name string) bool {
	cfg, err := e.storage.LoadSchedulerConfig(name)
	return err == nil && cfg == `{"ok":true}`
}

func startSchedulerConfigWatch(t *testing.T) *schedulerWatchEnv {
	t.Helper()
	re := require.New(t)
	registerSchedulersOnce.Do(schedulers.Register)
	keypath.SetClusterID(11782)
	t.Cleanup(keypath.ResetClusterID)

	ctx, cancel := context.WithCancel(context.Background())
	var (
		etcd       *embed.Etcd
		client     *clientv3.Client
		controller *schedulers.Controller
		watcher    *Watcher
	)
	cfg := etcdutil.NewTestEtcdConfig()
	cfg.Dir = t.TempDir()
	// Registered before the client and watcher exist, so a later setup failure
	// still closes whatever was acquired. t.Cleanup runs last-in first-out.
	// TempDir's cleanup is already registered, so the data directory is removed
	// after etcd stops. This one function keeps the success-path order.
	t.Cleanup(func() {
		if watcher != nil {
			watcher.Close()
		}
		if controller != nil {
			re.NoError(controller.RemoveScheduler(types.ShuffleRegionScheduler.String()))
			controller.Wait()
		}
		cancel()
		if client != nil {
			re.NoError(client.Close())
		}
		if etcd != nil {
			etcd.Close()
		}
	})
	re.NoError(os.RemoveAll(cfg.Dir))
	var err error
	etcd, err = embed.StartEtcd(cfg)
	re.NoError(err)
	client, err = etcdutil.CreateEtcdClient(nil, cfg.ListenClientUrls, etcdutil.TestEtcdClientPurpose, true)
	re.NoError(err)
	<-etcd.Server.ReadyNotify()

	backend := storage.NewStorageWithMemoryBackend()
	opt := mockconfig.NewTestOptions()
	cluster := mockcluster.NewCluster(ctx, opt)
	opController := operator.NewController(ctx, cluster.GetBasicCluster(), cluster.GetSchedulerConfig(), nil)
	created := schedulers.NewController(ctx, cluster, backend, opController)
	scheduler, err := schedulers.CreateScheduler(
		types.ShuffleRegionScheduler,
		opController,
		backend,
		schedulers.ConfigSliceDecoder(types.ShuffleRegionScheduler, []string{"", ""}),
	)
	re.NoError(err)
	re.NoError(created.AddScheduler(scheduler))
	controller = created

	watcher, err = NewWatcher(
		ctx,
		client,
		NewPersistConfig(NewConfig(), cache.NewStringTTL(ctx, time.Minute, time.Hour)),
		core.NewBasicCluster(),
		backend,
	)
	re.NoError(err)
	watcher.SetSchedulersController(controller)
	return &schedulerWatchEnv{ctx: ctx, client: client, controller: controller, storage: backend, watcher: watcher}
}

func schedulerRoles(controller *schedulers.Controller) string {
	scheduler := controller.GetScheduler(types.ShuffleRegionScheduler.String())
	if scheduler == nil {
		return ""
	}
	encoded, err := scheduler.EncodeConfig()
	if err != nil {
		log.Warn("encode shuffle config", zap.Error(err))
		return ""
	}
	var decoded struct {
		Roles []string `json:"roles"`
	}
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		return ""
	}
	return strings.Join(decoded.Roles, ",")
}
