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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	sc "github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/operator"
)

type storeLimitReadHook struct {
	sc.SharedConfigProvider
	afterRead func()
}

func (c *storeLimitReadHook) PeekStoreLimitByType(storeID uint64, typ storelimit.Type) float64 {
	rate := c.SharedConfigProvider.PeekStoreLimitByType(storeID, typ)
	if afterRead := c.afterRead; afterRead != nil {
		c.afterRead = nil
		afterRead()
	}
	return rate
}

func TestRefreshStoreRateLimitsWithOperator(t *testing.T) {
	for _, typ := range []storelimit.Type{storelimit.AddPeer, storelimit.RemovePeer, storelimit.TransferLeaderIn} {
		t.Run(typ.String(), func(t *testing.T) {
			re := require.New(t)
			const initialRate = 0.00006
			persistConfig := NewPersistConfig(&Config{Schedule: sc.ScheduleConfig{
				StoreLimit: map[uint64]sc.StoreLimitConfig{1: {
					AddPeer: initialRate, RemovePeer: initialRate, TransferLeaderIn: initialRate,
				}},
			}}, nil)
			basicCluster := core.NewBasicCluster()
			limiter := storelimit.NewStoreRateLimit(initialRate / operator.StoreBalanceBaseTime)
			store := core.NewStoreInfo(&metapb.Store{Id: 1}, core.SetStoreLimit(limiter))
			basicCluster.PutStore(store)
			peers := []*metapb.Peer{{Id: 2, StoreId: 2}}
			var step operator.OpStep = operator.AddPeer{ToStore: 1, PeerID: 1}
			if typ != storelimit.AddPeer {
				peers = append(peers, &metapb.Peer{Id: 1, StoreId: 1})
				step = operator.RemovePeer{FromStore: 1, PeerID: 1}
				if typ == storelimit.TransferLeaderIn {
					step = operator.TransferLeader{FromStore: 2, ToStore: 1}
				}
			}
			region := core.NewRegionInfo(&metapb.Region{Id: 1, Peers: peers}, peers[0], core.SetApproximateSize(96))
			basicCluster.PutRegion(region)
			watcher := &Watcher{basicCluster: basicCluster}
			cfg := &storeLimitReadHook{SharedConfigProvider: persistConfig}
			// Complete a watcher update after the controller reads the old rate,
			// before it can reset the limiter with that stale value.
			cfg.afterRead = func() {
				updated := persistConfig.GetScheduleConfig().Clone()
				updated.StoreLimit[1] = updated.StoreLimit[1].SetLimit(typ, storelimit.Unlimited)
				persistConfig.SetScheduleConfig(updated)
				watcher.refreshStoreRateLimits(updated)
			}
			controller := operator.NewController(t.Context(), basicCluster, cfg, nil)
			op := operator.NewTestOperator(1, region.GetRegionEpoch(), operator.OpRegion, step)

			re.False(controller.ExceedStoreLimit(op))
			re.Nil(cfg.afterRead)
			re.Equal(storelimit.Unlimited/operator.StoreBalanceBaseTime, limiter.(*storelimit.StoreRateLimit).Rate(typ))
			re.True(limiter.Take(storelimit.RegionInfluence[typ], typ, constant.Medium))
			re.True(store.IsAvailable(typ, constant.Medium))
		})
	}
}

func TestRefreshStoreRateLimits(t *testing.T) {
	re := require.New(t)
	initialRate := 0.00006
	persistConfig := NewPersistConfig(&Config{
		Schedule: sc.ScheduleConfig{
			StoreLimit: map[uint64]sc.StoreLimitConfig{1: {
				AddPeer:          initialRate,
				RemovePeer:       initialRate,
				TransferLeaderIn: initialRate,
			}},
		},
	}, nil)
	basicCluster := core.NewBasicCluster()
	limiter := storelimit.NewStoreRateLimit(initialRate / 60)
	store := core.NewStoreInfo(
		&metapb.Store{Id: 1},
		core.SetLastHeartbeatTS(time.Now()),
		core.SetStoreLimit(limiter),
	)
	for _, typ := range []storelimit.Type{storelimit.AddPeer, storelimit.RemovePeer, storelimit.TransferLeaderIn} {
		re.True(limiter.Take(storelimit.RegionInfluence[typ], typ, constant.Medium))
		re.False(store.IsAvailable(typ, constant.Medium))
	}
	basicCluster.PutStore(store)
	watcher := &Watcher{basicCluster: basicCluster}
	watcher.refreshStoreRateLimits(persistConfig.GetScheduleConfig())
	for _, typ := range []storelimit.Type{storelimit.AddPeer, storelimit.RemovePeer, storelimit.TransferLeaderIn} {
		re.False(store.IsAvailable(typ, constant.Medium), typ.String())
	}

	updated := persistConfig.GetScheduleConfig().Clone()
	updated.StoreLimit[1] = sc.StoreLimitConfig{
		AddPeer:          storelimit.Unlimited,
		RemovePeer:       storelimit.Unlimited,
		TransferLeaderIn: storelimit.Unlimited,
	}
	persistConfig.SetScheduleConfig(updated)
	watcher.refreshStoreRateLimits(persistConfig.GetScheduleConfig())
	store = basicCluster.GetStore(1)
	limit, ok := store.GetStoreLimit().(*storelimit.StoreRateLimit)
	re.True(ok)
	for _, typ := range []storelimit.Type{storelimit.AddPeer, storelimit.RemovePeer, storelimit.TransferLeaderIn} {
		re.Equal(storelimit.Unlimited/60, limit.Rate(typ))
		re.True(store.IsAvailable(typ, constant.Medium), typ.String())
	}
}

func TestRefreshStoreRateLimitsPreservesConfig(t *testing.T) {
	for _, testCase := range []struct {
		name       string
		storeLimit map[uint64]sc.StoreLimitConfig
	}{
		{name: "nil store limits"},
		{name: "empty store limits", storeLimit: map[uint64]sc.StoreLimitConfig{}},
		{
			name: "explicit store limits",
			storeLimit: map[uint64]sc.StoreLimitConfig{1: {
				AddPeer:          120,
				RemovePeer:       180,
				TransferLeaderIn: 240,
			}},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			re := require.New(t)
			cfg := &Config{Schedule: sc.ScheduleConfig{
				DefaultStoreLimit: sc.StoreLimitConfig{
					AddPeer:          30,
					RemovePeer:       60,
					TransferLeaderIn: 120,
				},
				StoreLimit: testCase.storeLimit,
			}}
			expected := cfg.Schedule.Clone()
			persistConfig := NewPersistConfig(cfg, nil)
			basicCluster := core.NewBasicCluster()
			basicCluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1}))
			// Tombstoned stores remain in the cluster after PD removes their
			// store-limit entry. Refreshing must not recreate that entry.
			basicCluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 2, NodeState: metapb.NodeState_Removed}))
			watcher := &Watcher{basicCluster: basicCluster}

			watcher.refreshStoreRateLimits(persistConfig.GetScheduleConfig())

			re.Same(&cfg.Schedule, persistConfig.GetScheduleConfig())
			re.Equal(expected, persistConfig.GetScheduleConfig())
			for _, store := range basicCluster.GetStores() {
				limit, ok := store.GetStoreLimit().(*storelimit.StoreRateLimit)
				re.True(ok)
				expectedLimit, ok := expected.StoreLimit[store.GetID()]
				if !ok {
					expectedLimit = expected.GetDefaultStoreLimit()
				}
				re.Equal(expectedLimit.AddPeer/60, limit.Rate(storelimit.AddPeer))
				re.Equal(expectedLimit.RemovePeer/60, limit.Rate(storelimit.RemovePeer))
				re.Equal(expectedLimit.TransferLeaderIn/60, limit.Rate(storelimit.TransferLeaderIn))
			}
		})
	}
}

func TestRefreshStoreRateLimitsSwitchVersion(t *testing.T) {
	re := require.New(t)
	cfg := &Config{Schedule: sc.ScheduleConfig{
		StoreLimitVersion: storelimit.VersionV1,
		DefaultStoreLimit: sc.StoreLimitConfig{
			AddPeer:          30,
			RemovePeer:       60,
			TransferLeaderIn: 120,
		},
		StoreLimit: map[uint64]sc.StoreLimitConfig{
			1: {AddPeer: 120, RemovePeer: 180, TransferLeaderIn: 240},
		},
	}}
	persistConfig := NewPersistConfig(cfg, nil)
	basicCluster := core.NewBasicCluster()
	basicCluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1}))
	basicCluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 2, NodeState: metapb.NodeState_Removed}))
	watcher := &Watcher{basicCluster: basicCluster, PersistConfig: persistConfig}

	// Switch v1 -> v2.
	v2Cfg := persistConfig.GetScheduleConfig().Clone()
	v2Cfg.StoreLimitVersion = storelimit.VersionV2
	persistConfig.SetScheduleConfig(v2Cfg)
	watcher.refreshStoreRateLimits(v2Cfg)

	store1 := basicCluster.GetStore(1)
	sw1, ok := store1.GetStoreLimit().(*storelimit.SlidingWindows)
	re.True(ok, "store 1 should switch to v2 SlidingWindows")
	re.Equal(storelimit.VersionV2, sw1.Version())
	re.True(sw1.Take(sw1.GetCap(), storelimit.SendSnapshot, constant.Low))
	re.False(sw1.Available(10, storelimit.SendSnapshot, constant.Low))

	// Another config update keeping v2 must preserve the existing SlidingWindows instance and used accounting.
	v2Updated := persistConfig.GetScheduleConfig().Clone()
	v2Updated.MaxSnapshotCount = 16
	persistConfig.SetScheduleConfig(v2Updated)
	watcher.refreshStoreRateLimits(v2Updated)
	re.Same(sw1, basicCluster.GetStore(1).GetStoreLimit())
	re.False(basicCluster.GetStore(1).GetStoreLimit().Available(10, storelimit.SendSnapshot, constant.Low))

	// Switch v2 -> v1 must restore v1 StoreRateLimit with configured rates without mutating StoreLimit map.
	v1Cfg := persistConfig.GetScheduleConfig().Clone()
	v1Cfg.StoreLimitVersion = storelimit.VersionV1
	expectedV1 := v1Cfg.Clone()
	persistConfig.SetScheduleConfig(v1Cfg)
	watcher.refreshStoreRateLimits(v1Cfg)

	re.Equal(expectedV1, persistConfig.GetScheduleConfig())
	re.NotContains(persistConfig.GetScheduleConfig().StoreLimit, uint64(2))

	limit1, ok := basicCluster.GetStore(1).GetStoreLimit().(*storelimit.StoreRateLimit)
	re.True(ok, "store 1 should switch back to v1 StoreRateLimit")
	re.Equal(float64(120)/operator.StoreBalanceBaseTime, limit1.Rate(storelimit.AddPeer))
	re.Equal(float64(180)/operator.StoreBalanceBaseTime, limit1.Rate(storelimit.RemovePeer))
	re.Equal(float64(240)/operator.StoreBalanceBaseTime, limit1.Rate(storelimit.TransferLeaderIn))

	limit2, ok := basicCluster.GetStore(2).GetStoreLimit().(*storelimit.StoreRateLimit)
	re.True(ok, "tombstoned store 2 should switch back to v1 StoreRateLimit with defaults")
	re.Equal(float64(30)/operator.StoreBalanceBaseTime, limit2.Rate(storelimit.AddPeer))
	re.Equal(float64(60)/operator.StoreBalanceBaseTime, limit2.Rate(storelimit.RemovePeer))
	re.Equal(float64(120)/operator.StoreBalanceBaseTime, limit2.Rate(storelimit.TransferLeaderIn))
}

func TestNewStoreLimitOptionAndSyncStoreLimit(t *testing.T) {
	re := require.New(t)
	scheduleCfg := sc.ScheduleConfig{}
	AdjustScheduleCfg(&scheduleCfg)
	re.Equal(storelimit.VersionV1, scheduleCfg.StoreLimitVersion)

	persistConfig := NewPersistConfig(&Config{Schedule: sc.ScheduleConfig{
		StoreLimitVersion: storelimit.VersionV2,
		DefaultStoreLimit: sc.StoreLimitConfig{
			AddPeer:          60,
			RemovePeer:       120,
			TransferLeaderIn: 180,
		},
	}}, nil)
	re.Equal(storelimit.VersionV2, persistConfig.GetStoreLimitVersion())

	// New store created while config is v2 starts on SlidingWindows immediately.
	basicCluster := core.NewBasicCluster()
	newStore := core.NewStoreInfo(&metapb.Store{Id: 10}, persistConfig.NewStoreLimitOption())
	_, ok := newStore.GetStoreLimit().(*storelimit.SlidingWindows)
	re.True(ok)
	basicCluster.PutStore(newStore)

	// Simulate config switching to v1 between NewStoreInfo and SyncStoreLimit.
	v1Cfg := persistConfig.GetScheduleConfig().Clone()
	v1Cfg.StoreLimitVersion = storelimit.VersionV1
	persistConfig.SetScheduleConfig(v1Cfg)
	persistConfig.SyncStoreLimit(basicCluster, 10)
	v1Limit, ok := basicCluster.GetStore(10).GetStoreLimit().(*storelimit.StoreRateLimit)
	re.True(ok)
	re.Equal(float64(60)/operator.StoreBalanceBaseTime, v1Limit.Rate(storelimit.AddPeer))
	re.Equal(float64(120)/operator.StoreBalanceBaseTime, v1Limit.Rate(storelimit.RemovePeer))
	re.Equal(float64(180)/operator.StoreBalanceBaseTime, v1Limit.Rate(storelimit.TransferLeaderIn))

	// New store created while config is v1 gets configured rates immediately.
	store11 := core.NewStoreInfo(&metapb.Store{Id: 11}, persistConfig.NewStoreLimitOption())
	limit11, ok := store11.GetStoreLimit().(*storelimit.StoreRateLimit)
	re.True(ok)
	re.Equal(float64(60)/operator.StoreBalanceBaseTime, limit11.Rate(storelimit.AddPeer))
	re.Equal(float64(120)/operator.StoreBalanceBaseTime, limit11.Rate(storelimit.RemovePeer))
	re.Equal(float64(180)/operator.StoreBalanceBaseTime, limit11.Rate(storelimit.TransferLeaderIn))
}

func TestSyncStoreLimitConcurrent(t *testing.T) {
	re := require.New(t)
	persistConfig := NewPersistConfig(&Config{Schedule: sc.ScheduleConfig{
		StoreLimitVersion: storelimit.VersionV1,
		DefaultStoreLimit: sc.StoreLimitConfig{
			AddPeer:          60,
			RemovePeer:       60,
			TransferLeaderIn: 60,
		},
	}}, nil)
	basicCluster := core.NewBasicCluster()
	basicCluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1}))
	watcher := &Watcher{basicCluster: basicCluster, PersistConfig: persistConfig}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 200 {
			next := persistConfig.GetScheduleConfig().Clone()
			if i%2 == 0 {
				next.StoreLimitVersion = storelimit.VersionV2
			} else {
				next.StoreLimitVersion = storelimit.VersionV1
			}
			persistConfig.SetScheduleConfig(next)
			watcher.refreshStoreRateLimits(next)
		}
	}()
	go func() {
		defer wg.Done()
		for range 200 {
			if store := basicCluster.GetStore(1); store != nil {
				basicCluster.PutStore(store, persistConfig.SyncStoreLimitOption())
			}
		}
	}()
	wg.Wait()

	re.Equal(persistConfig.GetScheduleConfig().StoreLimitVersion, basicCluster.GetStore(1).GetStoreLimit().Version())
}

func TestSyncStoreLimitOptionStaleWriterDoesNotRevertVersion(t *testing.T) {
	re := require.New(t)
	persistConfig := NewPersistConfig(&Config{Schedule: sc.ScheduleConfig{
		StoreLimitVersion: storelimit.VersionV1,
		DefaultStoreLimit: sc.StoreLimitConfig{
			AddPeer:          60,
			RemovePeer:       120,
			TransferLeaderIn: 180,
		},
	}}, nil)
	basicCluster := core.NewBasicCluster()
	basicCluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1}))
	watcher := &Watcher{basicCluster: basicCluster, PersistConfig: persistConfig}

	runStaleWriter := func(nextVersion string) {
		t.Helper()
		staleCaptured := make(chan struct{})
		releaseStale := make(chan struct{})
		staleDone := make(chan struct{})
		go func() {
			defer close(staleDone)
			// Capture store snapshot and option before the config version switches,
			// then apply them after the watcher has already switched the store.
			staleStore := basicCluster.GetStore(1)
			staleOpt := persistConfig.SyncStoreLimitOption()
			close(staleCaptured)
			<-releaseStale
			basicCluster.PutStore(staleStore, staleOpt)
		}()

		<-staleCaptured
		nextCfg := persistConfig.GetScheduleConfig().Clone()
		nextCfg.StoreLimitVersion = nextVersion
		persistConfig.SetScheduleConfig(nextCfg)
		watcher.refreshStoreRateLimits(nextCfg)
		expectedLimiter := basicCluster.GetStore(1).GetStoreLimit()
		re.Equal(nextVersion, expectedLimiter.Version())

		close(releaseStale)
		<-staleDone
		re.Equal(nextVersion, basicCluster.GetStore(1).GetStoreLimit().Version())
		re.Same(expectedLimiter, basicCluster.GetStore(1).GetStoreLimit())
	}

	runStaleWriter(storelimit.VersionV2)
	runStaleWriter(storelimit.VersionV1)
}

func TestSyncStoreLimitDoesNotOverwriteNewerRates(t *testing.T) {
	re := require.New(t)
	persistConfig := NewPersistConfig(&Config{Schedule: sc.ScheduleConfig{
		StoreLimitVersion: storelimit.VersionV1,
		StoreLimit: map[uint64]sc.StoreLimitConfig{
			1: {AddPeer: 60, RemovePeer: 60, TransferLeaderIn: 60},
		},
	}}, nil)
	basicCluster := core.NewBasicCluster()
	limiter := storelimit.NewStoreRateLimit(15 / operator.StoreBalanceBaseTime)
	basicCluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 1}, core.SetStoreLimit(limiter)))
	watcher := &Watcher{basicCluster: basicCluster, PersistConfig: persistConfig}

	const newerRate = 0.00006
	// Publish a newer v1 configuration and refresh the limiter after SyncStoreLimit
	// has observed the previous version/config, before it applies the v1 reset.
	fp := "github.com/tikv/pd/pkg/mcs/scheduling/server/config/syncStoreLimitBeforeApply"
	re.NoError(failpoint.EnableCall(fp, func() {
		updated := persistConfig.GetScheduleConfig().Clone()
		updated.StoreLimit[1] = sc.StoreLimitConfig{
			AddPeer:          newerRate,
			RemovePeer:       newerRate,
			TransferLeaderIn: newerRate,
		}
		persistConfig.SetScheduleConfig(updated)
		watcher.refreshStoreRateLimits(updated)
	}))
	defer func() {
		re.NoError(failpoint.Disable(fp))
	}()
	persistConfig.SyncStoreLimit(basicCluster, 1)

	rateLimit, ok := basicCluster.GetStore(1).GetStoreLimit().(*storelimit.StoreRateLimit)
	re.True(ok)
	re.Same(limiter, rateLimit)
	for _, typ := range []storelimit.Type{storelimit.AddPeer, storelimit.RemovePeer, storelimit.TransferLeaderIn} {
		re.Equal(newerRate/operator.StoreBalanceBaseTime, rateLimit.Rate(typ), typ.String())
	}
}
