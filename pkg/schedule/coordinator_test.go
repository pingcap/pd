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

package schedule

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/schedule/types"
)

func TestCoordinatorEvictionHandoff(t *testing.T) {
	schedulers.Register()
	for _, tt := range []struct {
		typ    types.CheckerSchedulerType
		config string
		keys   []string
	}{
		{
			typ: types.EvictSlowStoreScheduler,
			config: `{"evict-stores":[1],"paused-network-slow-stores":[1],
				"evicted-network-slow-stores":[1],"enable-network-slow-store":true,"recovery-duration":0}`,
			keys: []string{"evict-stores", "paused-network-slow-stores", "evicted-network-slow-stores"},
		},
		{
			typ:    types.EvictSlowTrendScheduler,
			config: `{"evict-by-trend-stores":[1],"recovery-duration":0}`,
			keys:   []string{"evict-by-trend-stores"},
		},
		{
			typ:    types.EvictStoppingStoreScheduler,
			config: `{"evicted-stores":[1]}`,
			keys:   []string{"evicted-stores"},
		},
	} {
		t.Run(tt.typ.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				re := require.New(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				cluster := mockcluster.NewCluster(ctx, mockconfig.NewTestOptions())
				for id := uint64(1); id <= 3; id++ {
					cluster.AddLeaderStore(id, 0)
					stats := &pdpb.StoreStats{SlowTrend: &pdpb.SlowTrend{CauseValue: 10}}
					if id == 1 {
						stats.SlowScore = 100
						stats.IsStopping = true
					}
					cluster.PutStore(cluster.GetStore(id).Clone(core.SetStoreStats(stats)))
				}
				name := tt.typ.String()
				backend := cluster.GetStorage()
				loadConfig := func() string {
					t.Helper()
					value, err := backend.LoadSchedulerConfig(name)
					re.NoError(err)
					re.NotEmpty(value)
					return value
				}
				newScheduler := func(config string) (*Coordinator, schedulers.Scheduler) {
					t.Helper()
					coordinator := NewCoordinator(ctx, cluster, nil)
					t.Cleanup(func() {
						coordinator.Stop()
						coordinator.GetSchedulersController().Wait()
					})
					s, err := schedulers.CreateScheduler(tt.typ, coordinator.GetOperatorController(),
						backend, schedulers.ConfigJSONDecoderForRestore([]byte(config)))
					re.NoError(err)
					return coordinator, s
				}
				assertMarkers := func(evicted bool) {
					t.Helper()
					store := cluster.GetStore(1)
					re.Equal(!evicted || tt.typ != types.EvictSlowStoreScheduler, store.AllowLeaderTransferIn())
					re.Equal(evicted && tt.typ == types.EvictSlowStoreScheduler, store.EvictedAsSlowStore())
					re.Equal(evicted && tt.typ == types.EvictSlowTrendScheduler, store.IsEvictedAsSlowTrend())
					re.Equal(evicted && tt.typ == types.EvictStoppingStoreScheduler, store.EvictedAsStoppingStore())
				}

				running, s := newScheduler(tt.config)
				re.NoError(running.GetSchedulersController().AddScheduler(s))
				assertMarkers(true)
				saved := loadConfig()
				running.Stop()
				running.GetSchedulersController().Wait()
				assertMarkers(false)
				re.Equal(saved, loadConfig())

				handlerOnly, s := newScheduler(loadConfig())
				re.NoError(handlerOnly.GetSchedulersController().AddSchedulerHandler(s))
				assertMarkers(true)
				handlerOnly.Stop()
				re.Equal(saved, loadConfig())

				fallback, s := newScheduler(loadConfig())
				re.NoError(fallback.GetSchedulersController().AddScheduler(s))
				assertMarkers(true)
				re.Equal(saved, loadConfig())

				cluster.PutStore(cluster.GetStore(1).Clone(core.SetStoreStats(
					&pdpb.StoreStats{SlowTrend: &pdpb.SlowTrend{CauseValue: 1}},
				)))
				// Network recovery takes one tick to start its timer and a second to clear the pause.
				time.Sleep(s.GetMinInterval() + schedulers.MaxScheduleInterval)
				synctest.Wait()
				assertMarkers(false)
				var config map[string]json.RawMessage
				re.NoError(json.Unmarshal([]byte(loadConfig()), &config))
				for _, key := range tt.keys {
					var stores []uint64
					re.NoError(json.Unmarshal(config[key], &stores))
					re.Empty(stores, key)
				}
			})
		})
	}
}
