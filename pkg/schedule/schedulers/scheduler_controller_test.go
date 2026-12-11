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

package schedulers

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/errs"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/utils/keyutil"
)

type evictionRegionSampler struct {
	sche.SchedulerCluster
	regions []*core.RegionInfo
	calls   int
}

func (c *evictionRegionSampler) RandLeaderRegions(uint64, []keyutil.KeyRange) []*core.RegionInfo {
	region := c.regions[min(c.calls, len(c.regions)-1)]
	c.calls++
	return []*core.RegionInfo{region}
}

func TestAutomaticEvictionRetriesEmptySample(t *testing.T) {
	for _, typ := range []types.CheckerSchedulerType{
		types.EvictSlowStoreScheduler, types.EvictStoppingStoreScheduler, types.EvictSlowTrendScheduler,
	} {
		t.Run(typ.String(), func(t *testing.T) {
			re := require.New(t)
			clean, _, cluster, oc := prepareSchedulersTest()
			defer clean()
			cluster.SetLeaderScheduleLimit(10)
			for id := uint64(1); id <= 4; id++ {
				cluster.AddLeaderStore(id, 0)
			}
			cluster.PutStore(cluster.GetStore(1).Clone(func(s *core.StoreInfo) {
				s.GetStoreStats().SlowScore = 100
				s.GetStoreStats().IsStopping = true
			}))
			re.NoError(cluster.PauseLeaderTransfer(2, constant.In))
			re.NoError(cluster.PauseLeaderTransfer(3, constant.In))
			blocked := cluster.AddLeaderRegion(1, 1, 2, 3)
			movable := cluster.AddLeaderRegion(2, 1, 2, 4)
			sampler := &evictionRegionSampler{SchedulerCluster: cluster, regions: []*core.RegionInfo{blocked, movable, blocked}}
			s, err := CreateScheduler(typ, oc, storage.NewStorageWithMemoryBackend(), ConfigSliceDecoder(typ, nil))
			re.NoError(err)
			if trend, ok := s.(*evictSlowTrendScheduler); ok {
				re.NoError(trend.prepareEvictLeader(cluster, 1))
			}
			controller := NewScheduleController(t.Context(), sampler, oc, s)
			defer controller.Stop()
			ops := controller.Schedule(false)
			re.Len(ops, 1)
			re.Equal(movable.GetID(), ops[0].RegionID())
			re.Equal(3, sampler.calls)
			re.Empty(controller.Schedule(false))
			re.Equal(3+maxScheduleRetries, sampler.calls)
		})
	}
}

func TestAutomaticEvictionLeaderLimit(t *testing.T) {
	for _, typ := range []types.CheckerSchedulerType{
		types.EvictSlowStoreScheduler, types.EvictStoppingStoreScheduler, types.EvictSlowTrendScheduler,
	} {
		t.Run(typ.String(), func(t *testing.T) {
			for _, tc := range []struct {
				name  string
				limit int
			}{
				{name: "zero", limit: 0},
				{name: "saturated", limit: 1},
			} {
				t.Run(tc.name, func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						checkAutomaticEvictionLeaderLimit(t, typ, tc.limit)
					})
				})
			}
		})
	}
}

func checkAutomaticEvictionLeaderLimit(t *testing.T, typ types.CheckerSchedulerType, limit int) {
	t.Helper()
	re := require.New(t)
	clean, _, cluster, oc := prepareSchedulersTest(true)
	defer clean()
	ctx, cancel := context.WithCancel(t.Context())
	store := storage.NewStorageWithMemoryBackend()
	c := NewController(ctx, cluster, store, oc)
	defer func() {
		cancel()
		c.Wait()
	}()
	scheduler, err := CreateScheduler(typ, oc, store, ConfigSliceDecoder(typ, nil))
	re.NoError(err)

	var isEvicted func(*core.StoreInfo) bool
	switch s := scheduler.(type) {
	case *evictSlowStoreScheduler:
		s.conf.RecoverySec = 1
		isEvicted = (*core.StoreInfo).EvictedAsSlowStore
	case *evictStoppingStoreScheduler:
		isEvicted = (*core.StoreInfo).EvictedAsStoppingStore
	case *evictSlowTrendScheduler:
		s.conf.RecoverySec = 1
		isEvicted = (*core.StoreInfo).IsEvictedAsSlowTrend
	}

	for id := uint64(1); id <= 3; id++ {
		cluster.AddLeaderStore(id, 0)
		cluster.PutStore(cluster.GetStore(id).Clone(func(s *core.StoreInfo) {
			s.GetStoreStats().SlowTrend = &pdpb.SlowTrend{CauseValue: 5, ResultRate: -1}
		}, core.SetLastHeartbeatTS(time.Now())))
	}
	cluster.AddLeaderRegion(1, 1, 2, 3)
	cluster.SetLeaderScheduleLimit(limit)
	setSlow := func(slow bool) {
		cluster.PutStore(cluster.GetStore(1).Clone(func(s *core.StoreInfo) {
			stats := s.GetStoreStats()
			switch typ {
			case types.EvictSlowStoreScheduler:
				stats.SlowScore = 1
				if slow {
					stats.SlowScore = 100
				}
			case types.EvictStoppingStoreScheduler:
				stats.IsStopping = slow
			case types.EvictSlowTrendScheduler:
				stats.SlowTrend = &pdpb.SlowTrend{CauseValue: 5}
				if slow {
					stats.SlowTrend = &pdpb.SlowTrend{CauseValue: 50, CauseRate: 1, ResultRate: -1}
				}
			}
		}))
	}

	setSlow(true)
	re.NoError(c.AddScheduler(scheduler))
	synctest.Wait()
	base := BaseScheduler{}
	interval := MinScheduleInterval
	if typ == types.EvictSlowTrendScheduler {
		synctest.Sleep(interval)
		re.False(isEvicted(cluster.GetStore(1)))
		re.Nil(oc.GetOperator(1))
		// Confirm the candidate only after fresh heartbeats from the other stores.
		for _, id := range []uint64{2, 3} {
			cluster.PutStore(cluster.GetStore(id).Clone(core.SetLastHeartbeatTS(time.Now())))
		}
		interval = base.GetNextInterval(interval)
	}

	limitCounter := autoEvictionLeaderLimitCounter(t, typ)
	tick := func(wantIncrement float64) {
		before := promtestutil.ToFloat64(limitCounter)
		synctest.Sleep(interval - time.Nanosecond)
		re.Equal(before, promtestutil.ToFloat64(limitCounter), "leader limit count before the next tick")
		synctest.Sleep(time.Nanosecond)
		re.Equal(wantIncrement, promtestutil.ToFloat64(limitCounter)-before, "leader limit count per tick")
	}
	var firstIncrement float64
	if limit == 0 {
		firstIncrement = 1
	}
	tick(firstIncrement)
	re.True(isEvicted(cluster.GetStore(1)))
	if limit == 0 {
		re.Nil(oc.GetOperator(1), "the first eviction must respect the leader limit")
		interval = base.GetNextInterval(interval)
	} else {
		op := oc.GetOperator(1)
		re.NotNil(op, "the controller should promote the eviction operator")
		re.Equal(scheduler.GetName(), op.Desc())
		re.Equal(constant.Urgent, op.GetPriorityLevel())
		interval = MinScheduleInterval
	}

	re.Equal(uint64(limit), oc.OperatorCount(operator.OpLeader))
	tick(1)
	if typ == types.EvictSlowTrendScheduler {
		interval = base.GetNextInterval(interval)
		tick(1)
	}

	setSlow(false)
	synctest.Sleep(time.Second + MaxScheduleInterval)
	re.False(isEvicted(cluster.GetStore(1)), "recovery must finish while the leader quota is full")
	re.Equal(uint64(limit), oc.OperatorCount(operator.OpLeader))
	re.Empty(oc.GetWaitingOperators())
}

func autoEvictionLeaderLimitCounter(t *testing.T, typ types.CheckerSchedulerType) prometheus.Counter {
	t.Helper()
	// Register returns the existing collector for a matching descriptor.
	probe := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pd_schedule_operator_limit",
		Help: "Counter of operator meeting limit",
	}, []string{"type", "name"})
	err := prometheus.Register(probe)
	if err == nil {
		prometheus.Unregister(probe)
	}
	var registered prometheus.AlreadyRegisteredError
	require.ErrorAs(t, err, &registered)
	counter, ok := registered.ExistingCollector.(*prometheus.CounterVec)
	require.True(t, ok)
	return counter.WithLabelValues(typ.String(), operator.OpLeader.String())
}

type shutdownTestScheduler struct {
	Scheduler
	allow func() bool
	clean func()
}

func (s *shutdownTestScheduler) IsScheduleAllowed(sche.SchedulerCluster) bool {
	return s.allow()
}

func (s *shutdownTestScheduler) CleanConfig(sche.SchedulerCluster) {
	s.clean()
}

func TestRemoveSchedulerWaitsForLoopAndCleanup(t *testing.T) {
	re := require.New(t)
	clean, _, tc, oc := prepareSchedulersTest()
	t.Cleanup(clean)
	ctx, cancel := context.WithCancel(t.Context())
	store := storage.NewStorageWithMemoryBackend()
	c := NewController(ctx, tc, store, oc)
	scheduler, err := CreateScheduler(types.ShuffleLeaderScheduler, oc, store,
		ConfigSliceDecoder(types.ShuffleLeaderScheduler, []string{"", ""}))
	re.NoError(err)
	name := scheduler.GetName()

	loopEntered, resumeLoop := make(chan struct{}), make(chan struct{})
	cleanupEntered, resumeCleanup := make(chan struct{}), make(chan struct{})
	cleanupFinished := make(chan struct{})
	releaseLoop := sync.OnceFunc(func() { close(resumeLoop) })
	releaseCleanup := sync.OnceFunc(func() { close(resumeCleanup) })
	t.Cleanup(func() {
		cancel()
		releaseLoop()
		releaseCleanup()
		c.Wait()
	})
	blockLoop := sync.OnceFunc(func() {
		close(loopEntered)
		<-resumeLoop
	})
	s := &shutdownTestScheduler{
		Scheduler: scheduler,
		allow: func() bool {
			blockLoop()
			return false
		},
		clean: func() {
			defer close(cleanupFinished)
			close(cleanupEntered)
			<-resumeCleanup
		},
	}
	re.NoError(c.AddScheduler(s))
	sc := c.GetScheduler(name)
	initial, err := store.LoadSchedulerConfig(name)
	re.NoError(err)
	re.NotEmpty(initial)
	wait := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for scheduler shutdown progress")
		}
	}
	wait(loopEntered)
	type removalResult struct {
		err             error
		cleanupFinished bool
	}
	removed := make(chan removalResult, 1)
	go func() {
		result := removalResult{err: c.RemoveScheduler(name)}
		select {
		case <-cleanupFinished:
			result.cleanupFinished = true
		default:
		}
		removed <- result
	}()
	wait(sc.Ctx().Done())

	// Config deletion succeeds before the loop is canceled.
	value, err := store.LoadSchedulerConfig(name)
	re.NoError(err)
	re.Empty(value)
	releaseLoop()
	wait(cleanupEntered)
	select {
	case result := <-removed:
		t.Fatalf("removal returned before cleanup finished: %v", result.err)
	default:
	}

	// Pause requests must not mutate the old instance while its name is reserved.
	paused := make(chan [2]error, 1)
	go func() {
		paused <- [2]error{c.PauseOrResumeScheduler(name, 60), c.PauseOrResumeScheduler("all", 60)}
	}()
	select {
	case results := <-paused:
		re.ErrorIs(results[0], errs.ErrSchedulerNotFound)
		re.NoError(results[1])
		re.False(sc.IsPaused())
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for pause requests during scheduler removal")
	}

	releaseCleanup()
	select {
	case result := <-removed:
		re.NoError(result.err)
		re.True(result.cleanupFinished, "removal must wait for cleanup to finish")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for scheduler removal")
	}
	re.Nil(c.GetScheduler(name))
}
