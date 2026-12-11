// Copyright 2025 TiKV Project Authors.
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
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/unrolled/render"

	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/checker"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func checkOperator(re *require.Assertions, op *operator.Operator, sourceScore string, targetScore string) {
	val, exist := op.GetAdditionalInfo("sourceScore")
	re.True(exist)
	re.Equal(sourceScore, val)
	val, exist = op.GetAdditionalInfo("targetScore")
	re.True(exist)
	re.Equal(targetScore, val)
}

func TestPlacementRule(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	rule1 := &placement.Rule{
		GroupID:  "TiDB_DDL_145",
		ID:       "table_rule_145_0",
		Index:    40,
		StartKey: []byte("100"),
		EndKey:   []byte("200"),
		Count:    1,
		Role:     placement.Leader,
		LabelConstraints: []placement.LabelConstraint{
			{Key: "region", Op: "in", Values: []string{"z1"}},
		},
	}
	rule2 := &placement.Rule{
		GroupID:  "TiDB_DDL_145",
		ID:       "table_rule_145_1",
		Index:    40,
		StartKey: []byte("100"),
		EndKey:   []byte("200"),
		Count:    1,
		Role:     placement.Follower,
		LabelConstraints: []placement.LabelConstraint{
			{Key: "region", Op: "in", Values: []string{"z2"}},
		},
	}

	rule3 := &placement.Rule{
		GroupID:  "TiDB_DDL_145",
		ID:       "table_rule_145_2",
		Index:    40,
		StartKey: []byte("100"),
		EndKey:   []byte("200"),
		Count:    1,
		Role:     placement.Learner,
		LabelConstraints: []placement.LabelConstraint{
			{Key: "region", Op: "in", Values: []string{"z3"}},
		},
	}

	re.NoError(tc.SetRules([]*placement.Rule{rule1, rule2, rule3}))
	re.NoError(tc.GetRuleManager().DeleteRule(placement.DefaultGroupID, placement.DefaultRuleID))

	sc := newBalanceRangeScheduler(oc, &balanceRangeSchedulerConfig{}).(*balanceRangeScheduler)
	job := &balanceRangeSchedulerJob{
		Engine: core.EngineTiKV,
		Rule:   core.LeaderScatter,
		Ranges: []keyutil.KeyRange{keyutil.NewKeyRange("100", "110")},
	}
	for i, label := range []map[string]string{{"region": "z1"}, {"region": "z2"}, {"region": "z3"}} {
		store := core.NewStoreInfoWithLabel(uint64(i+1), label)
		store = store.Clone(core.SetLastHeartbeatTS(time.Now()))
		tc.PutStore(store)
	}

	for i := 1; i <= 100; i++ {
		starKey, endKey := 100+i-1, 100+i
		tc.AddLeaderRegionWithRange(uint64(i), strconv.Itoa(starKey), strconv.Itoa(endKey), 1, 2, 3)
	}

	// Only store-1 can match the leader rule; its already-balanced job can finish.
	err := sc.prepare(tc, operator.NewOpInfluence(), job)
	re.NoError(err)
	re.True(sc.isBalanced())

	// all store can match the rules
	job.Rule = core.PeerScatter
	err = sc.prepare(tc, operator.NewOpInfluence(), job)
	re.NoError(err)
	re.Len(sc.stores, 3)

	// only store-1 can match the learner rule
	job.Rule = core.LearnerScatter
	err = sc.prepare(tc, operator.NewOpInfluence(), job)
	re.Error(err)
}

func TestIsBalanced(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	scheduler, err := CreateScheduler(types.BalanceRangeScheduler, oc, storage.NewStorageWithMemoryBackend(),
		ConfigSliceDecoder(types.BalanceRangeScheduler,
			[]string{"leader-scatter", "tikv", "1h", "test", "", ""}))
	re.NoError(err)
	sc := scheduler.(*balanceRangeScheduler)
	for i := 1; i <= 3; i++ {
		tc.AddLeaderStore(uint64(i), 1)
	}
	tc.AddLeaderRegionWithRange(1, fmt.Sprintf("%20d", 1), fmt.Sprintf("%20d", 2), 1, 2, 3)

	// only one region, so it is balanced
	re.False(sc.IsScheduleAllowed(tc))
	re.True(sc.isBalanced())
	re.Equal(finished, sc.job.Status)
	// add more regions
	for i := range 10 {
		tc.AddLeaderRegionWithRange(uint64(i+2), fmt.Sprintf("%20d", i), fmt.Sprintf("%20d", i+1), 1, 2, 3)
	}
	now := time.Now()
	re.NoError(sc.conf.addJob(&balanceRangeSchedulerJob{
		Engine:  core.EngineTiKV,
		Rule:    core.LeaderScatter,
		Ranges:  []keyutil.KeyRange{keyutil.NewKeyRange("", "")},
		Start:   &now,
		Timeout: 10 * time.Minute,
	}))
	km := tc.GetKeyRangeManager()
	re.True(km.IsEmpty())
	re.True(sc.IsScheduleAllowed(tc))
	re.False(sc.isBalanced())
	re.Equal(running, sc.job.Status)
	re.False(km.IsEmpty())

	// cancel this job
	re.NoError(sc.conf.deleteJob(1))
	re.Equal(cancelled, sc.job.Status)
	re.False(km.IsEmpty())
	// no any pending jobs
	re.False(sc.IsScheduleAllowed(tc))
	// must clean the job status
	re.True(km.IsEmpty())
}

func TestPrepareBalanceRange(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	sc := newBalanceRangeScheduler(oc, &balanceRangeSchedulerConfig{}).(*balanceRangeScheduler)
	for i := 1; i <= 3; i++ {
		tc.AddLeaderStore(uint64(i), 0)
	}
	tc.AddLeaderRegionWithRange(1, "100", "110", 1, 2, 3)
	job := &balanceRangeSchedulerJob{
		Engine: core.EngineTiKV,
		Rule:   core.LeaderScatter,
		Ranges: []keyutil.KeyRange{keyutil.NewKeyRange("100", "110")},
	}
	err := sc.prepare(tc, operator.NewOpInfluence(), job)
	re.NoError(err)
	re.Len(sc.stores, 3)
	re.Len(sc.scoreMap, 3)
	re.Equal(float64(1), sc.score(1))
	re.Equal(1.0/3.0, sc.expectScoreMap[1])
}

func TestTIKVEngine(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	scheduler, err := CreateScheduler(types.BalanceRangeScheduler, oc, storage.NewStorageWithMemoryBackend(),
		ConfigSliceDecoder(types.BalanceRangeScheduler,
			[]string{"leader-scatter", "tikv", "1h", "test", "100", "300"}))
	re.NoError(err)
	// no any stores
	re.False(scheduler.IsScheduleAllowed(tc))
	km := tc.GetKeyRangeManager()
	kr := keyutil.NewKeyRange("", "")
	ranges := km.GetNonOverlappingKeyRanges(&kr)
	re.Len(ranges, 2)
	re.Equal(ranges[0], keyutil.NewKeyRange("", "100"))
	re.Equal(ranges[1], keyutil.NewKeyRange("300", ""))

	re.NoError(err)
	ops, _ := scheduler.Schedule(tc, false)
	re.Empty(ops)

	// add regions:
	// store-1: 3 leader regions
	// store-2: 2 leader regions
	// store-3: 0 leader regions
	for i := 1; i <= 3; i++ {
		tc.AddLeaderStore(uint64(i), 0)
	}
	tc.AddLeaderRegionWithRange(1, "100", "110", 1, 2, 3)
	tc.AddLeaderRegionWithRange(2, "110", "120", 1, 2, 3)
	tc.AddLeaderRegionWithRange(3, "120", "140", 1, 2, 3)
	tc.AddLeaderRegionWithRange(4, "140", "160", 2, 1, 3)
	tc.AddLeaderRegionWithRange(5, "160", "180", 2, 1, 3)
	exhaustTransferLeaderInLimit(t, tc, 1, 2, 3)
	// case1: transfer leader from store 1 to store 3
	scheduler, err = CreateScheduler(types.BalanceRangeScheduler, oc, storage.NewStorageWithMemoryBackend(),
		ConfigSliceDecoder(types.BalanceRangeScheduler,
			[]string{"leader-scatter", "tikv", "1h", "test", "100", "300"}))
	re.NoError(err)
	re.True(scheduler.IsScheduleAllowed(tc))
	ops, _ = scheduler.Schedule(tc, true)
	re.Empty(ops)

	tc.SetStoreLimit(3, storelimit.TransferLeaderIn, storelimit.Unlimited)
	tc.ResetStoreLimit(3, storelimit.TransferLeaderIn, storelimit.Unlimited/time.Minute.Seconds())
	re.True(scheduler.IsScheduleAllowed(tc))
	ops, _ = scheduler.Schedule(tc, true)
	re.NotEmpty(ops)
	op := ops[0]
	checkOperator(re, op, "3.00", "0.00")
	re.Contains(op.Brief(), "transfer leader: store 1 to 3")

	// case2: move leader from store 1 to store 4
	tc.AddLeaderRegionWithRange(6, "160", "180", 3, 1, 3)
	tc.AddLeaderStore(4, 0)
	re.True(scheduler.IsScheduleAllowed(tc))
	ops, _ = scheduler.Schedule(tc, true)
	re.NotEmpty(ops)
	op = ops[0]
	checkOperator(re, op, "3.00", "0.00")
	re.Contains(op.Brief(), "mv peer: store [1] to [4]")
	re.Equal("transfer leader from store 1 to store 4", op.Step(2).String())
}

func TestSkipAffinityRegions(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	// store-1: 3 leader regions
	// store-2: 2 leader regions
	// store-3: 0 leader regions
	for i := 1; i <= 3; i++ {
		tc.AddLeaderStore(uint64(i), 0)
	}
	key := func(raw string) string { return string(testutil.TxnKeyspaceKey([]byte(raw))) }
	tc.AddLeaderRegionWithRange(1, key("100"), key("110"), 1, 2, 3)
	tc.AddLeaderRegionWithRange(2, key("110"), key("120"), 1, 2, 3)
	tc.AddLeaderRegionWithRange(3, key("120"), key("140"), 1, 2, 3)
	tc.AddLeaderRegionWithRange(4, key("140"), key("160"), 2, 1, 3)
	tc.AddLeaderRegionWithRange(5, key("160"), key("180"), 2, 1, 3)
	scheduler, err := CreateScheduler(types.BalanceRangeScheduler, oc, storage.NewStorageWithMemoryBackend(),
		ConfigSliceDecoder(types.BalanceRangeScheduler,
			[]string{"leader-scatter", "tikv", "1h", "test", url.QueryEscape(key("100")), url.QueryEscape(key("300"))}))
	re.NoError(err)

	// All regions in the range belong to an affinity group, so none of them should be scheduled.
	affinityManager := tc.GetAffinityManager()
	groupID := "test_group"
	re.NoError(affinityManager.CreateAffinityGroups([]affinity.GroupKeyRanges{{
		GroupID:   groupID,
		KeyRanges: []keyutil.KeyRange{keyutil.NewKeyRange(key("100"), key("300"))},
	}}))
	_, err = affinityManager.UpdateAffinityGroupPeers(groupID, 1, []uint64{1, 2, 3})
	re.NoError(err)
	re.True(scheduler.IsScheduleAllowed(tc))
	ops, _ := scheduler.Schedule(tc, true)
	re.Empty(ops)

	// The regions can be scheduled again after the affinity group is removed.
	re.NoError(affinityManager.DeleteAffinityGroups([]string{groupID}, true))
	re.True(scheduler.IsScheduleAllowed(tc))
	ops, _ = scheduler.Schedule(tc, true)
	re.Len(ops, 1)
	re.Contains(ops[0].Brief(), "transfer leader: store 1 to 3")
}

func TestLocationLabel(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	rule1 := &placement.Rule{
		GroupID:  "TiDB_DDL_145",
		ID:       "table_rule_145_0",
		Index:    40,
		StartKey: []byte("100"),
		EndKey:   []byte("200"),
		Count:    1,
		Role:     placement.Leader,
		LabelConstraints: []placement.LabelConstraint{
			{Key: "region", Op: "in", Values: []string{"z1"}},
		},
		LocationLabels: []string{"zone"},
	}
	rule2 := &placement.Rule{
		GroupID:  "TiDB_DDL_145",
		ID:       "table_rule_145_1",
		Index:    40,
		StartKey: []byte("100"),
		EndKey:   []byte("200"),
		Count:    2,
		Role:     placement.Follower,
		LabelConstraints: []placement.LabelConstraint{
			{Key: "region", Op: "in", Values: []string{"z2", "z3"}},
		},
		LocationLabels: []string{"zone"},
	}

	re.NoError(tc.SetRules([]*placement.Rule{rule1, rule2}))
	re.NoError(tc.GetRuleManager().DeleteRule(placement.DefaultGroupID, placement.DefaultRuleID))

	scheduler, err := CreateScheduler(types.BalanceRangeScheduler, oc, storage.NewStorageWithMemoryBackend(),
		ConfigSliceDecoder(types.BalanceRangeScheduler,
			[]string{"peer-scatter", "tikv", "1h", "test", "100", "300"}))
	re.NoError(err)
	tc.AddLabelsStore(1, 0, map[string]string{"region": "z1", "zone": "z1"})
	tc.AddLabelsStore(2, 0, map[string]string{"region": "z2", "zone": "z2"})
	tc.AddLabelsStore(3, 0, map[string]string{"region": "z2", "zone": "z2"})
	tc.AddLabelsStore(4, 0, map[string]string{"region": "z3", "zone": "z3"})
	tc.AddLabelsStore(5, 0, map[string]string{"region": "z3", "zone": "z3"})
	for i := range 100 {
		follower1 := 2 + i%4
		follower2 := 2 + (i+1)%4
		tc.AddLeaderRegionWithRange(uint64(i), strconv.Itoa(100+i), strconv.Itoa(100+i+1),
			1, uint64(follower1), uint64(follower2))
	}
	// case1: store 1 has 100 peers, the others has 50 peer, it is suited for the location label setting.
	re.False(scheduler.IsScheduleAllowed(tc))
	op, _ := scheduler.Schedule(tc, true)
	re.Empty(op)

	// case2: store1 has 110 peers, but store2 and store4 has 60 peer, it should move some peers from store2 or store 4
	//	to store5 and store3.
	for i := range 10 {
		tc.AddLeaderRegionWithRange(uint64(100+i), strconv.Itoa(200+i), strconv.Itoa(200+i+1),
			1, 2, 4)
	}
	scheduler, err = CreateScheduler(types.BalanceRangeScheduler, oc, storage.NewStorageWithMemoryBackend(),
		ConfigSliceDecoder(types.BalanceRangeScheduler,
			[]string{"peer-scatter", "tikv", "1h", "test", "100", "300"}))
	re.NoError(err)
	re.True(scheduler.IsScheduleAllowed(tc))
	ops, _ := scheduler.Schedule(tc, true)
	re.NotEmpty(ops)
	re.Len(ops, 1)
	re.Contains(ops[0].Brief(), "mv peer")

	// case3: add 10 down stores, scheduler should ignore this unhealthy ,it should not move peer to this unhealthy store.
	for i := range 10 {
		store := core.NewStoreInfoWithLabel(uint64(i+6), map[string]string{"region": "z3", "zone": "z3"})
		opt := core.SetLastHeartbeatTS(time.Now().Add(-time.Hour * 24 * 10))
		tc.PutStore(store.Clone(opt))
	}
	re.True(scheduler.IsScheduleAllowed(tc))
	ops, _ = scheduler.Schedule(tc, true)
	re.NotEmpty(ops)
	re.Len(ops, 1)
	re.Contains(ops[0].Brief(), "mv peer")
}

func TestTIFLASHEngine(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	// 3 tikv and 3 tiflash
	tikvCount := 3
	for i := 1; i <= tikvCount; i++ {
		tc.AddLeaderStore(uint64(i), 0)
	}
	for i := tikvCount + 1; i <= tikvCount+3; i++ {
		tc.AddLabelsStore(uint64(i), 0, map[string]string{core.EngineKey: core.EngineTiFlash})
	}
	tc.AddRegionWithLearner(uint64(1), 1, []uint64{2, 3}, []uint64{4})

	startKey := fmt.Sprintf("%20d0", 1)
	endKey := fmt.Sprintf("%20d0", 10)
	err := tc.SetRule(&placement.Rule{
		GroupID:  "tiflash",
		ID:       "1",
		Role:     placement.Learner,
		Count:    1,
		StartKey: []byte(startKey),
		EndKey:   []byte(endKey),
		LabelConstraints: []placement.LabelConstraint{
			{Key: "engine", Op: "in", Values: []string{"tiflash"}},
		},
	})
	re.NoError(err)

	// generate a balance range scheduler with tiflash engine
	scheduler, err := CreateScheduler(types.BalanceRangeScheduler, oc, storage.NewStorageWithMemoryBackend(),
		ConfigSliceDecoder(types.BalanceRangeScheduler,
			[]string{"learner-scatter", "tiflash", "1h", "test", startKey, endKey}))
	re.NoError(err)
	// tiflash-4 only has 1 region, so it doesn't need to balance
	re.False(scheduler.IsScheduleAllowed(tc))
	ops, _ := scheduler.Schedule(tc, false)
	re.Empty(ops)

	// add 2 learner on tiflash-4
	for i := 2; i <= 3; i++ {
		tc.AddRegionWithLearner(uint64(i), 1, []uint64{2, 3}, []uint64{4})
	}
	scheduler, err = CreateScheduler(types.BalanceRangeScheduler, oc, storage.NewStorageWithMemoryBackend(),
		ConfigSliceDecoder(types.BalanceRangeScheduler,
			[]string{"learner-scatter", "tiflash", "1h", "test", startKey, endKey}))
	re.NoError(err)
	re.True(scheduler.IsScheduleAllowed(tc))
	ops, _ = scheduler.Schedule(tc, false)
	re.NotEmpty(ops)
	op := ops[0]
	checkOperator(re, op, "3.00", "0.00")
	sourceExpectScore, exist := op.GetAdditionalInfo("sourceExpectScore")
	re.True(exist)
	re.Equal("1.00", sourceExpectScore)
	targetExpectScore, exist := op.GetAdditionalInfo("targetExpectScore")
	re.True(exist)
	re.Equal("1.00", targetExpectScore)
	re.Contains(op.Brief(), "mv peer: store [4] to")
}

func TestCodecConfig(t *testing.T) {
	re := require.New(t)
	job := &balanceRangeSchedulerJob{
		Alias:  "test.t",
		Engine: core.EngineTiKV,
		Rule:   core.LeaderScatter,
		JobID:  1,
		Ranges: []keyutil.KeyRange{keyutil.NewKeyRange("a", "b")},
	}

	conf := &balanceRangeSchedulerConfig{
		schedulerConfig: &baseSchedulerConfig{},
		jobs:            []*balanceRangeSchedulerJob{job},
	}
	conf.init("test", storage.NewStorageWithMemoryBackend(), conf)
	re.NoError(conf.save())
	var conf1 balanceRangeSchedulerConfig
	re.NoError(conf.load(&conf1))
	re.Equal(conf1.jobs, conf.jobs)

	job1 := &balanceRangeSchedulerJob{
		Alias:  "test.t2",
		Engine: core.EngineTiKV,
		Rule:   core.LeaderScatter,
		Status: running,
		Ranges: []keyutil.KeyRange{keyutil.NewKeyRange("a", "b")},
		JobID:  2,
	}
	re.NoError(conf.addJob(job1))
	re.Error(conf.addJob(job1))
	re.NoError(conf.load(&conf1))
	re.Equal(conf1.jobs, conf.jobs)

	data, err := conf.MarshalJSON()
	re.NoError(err)
	conf2 := &balanceRangeSchedulerConfig{
		jobs: make([]*balanceRangeSchedulerJob, 0),
	}
	re.NoError(conf2.UnmarshalJSON(data))
	re.Equal(conf2.jobs, conf.jobs)
}

func TestJobExpired(t *testing.T) {
	now := time.Now()
	for _, data := range []struct {
		finishedTime time.Time
		expired      bool
	}{
		{
			finishedTime: now.Add(-reserveDuration - 10*time.Second),
			expired:      true,
		},
		{
			finishedTime: now.Add(-reserveDuration + 10*time.Second),
			expired:      false,
		},
	} {
		job := &balanceRangeSchedulerJob{
			Finish: &data.finishedTime,
		}
		require.Equal(t, data.expired, job.expired(reserveDuration))
	}
}

func TestJobGC(t *testing.T) {
	re := require.New(t)
	conf := &balanceRangeSchedulerConfig{
		schedulerConfig: &baseSchedulerConfig{},
		jobs:            make([]*balanceRangeSchedulerJob, 0),
	}
	conf.init("test", storage.NewStorageWithMemoryBackend(), conf)
	now := time.Now()
	job := &balanceRangeSchedulerJob{
		Finish: &now,
	}
	re.NoError(conf.addJob(job))
	re.NoError(conf.deleteJob(1))
	re.NoError(conf.gcLocked())
	re.Len(conf.jobs, 1)

	expiredTime := now.Add(-reserveDuration - 10*time.Second)
	conf.jobs[0].Finish = &expiredTime
	re.NoError(conf.gcLocked())
	re.Empty(conf.jobs)
}

func TestPersistFail(t *testing.T) {
	re := require.New(t)
	persisFail := "github.com/tikv/pd/pkg/schedule/schedulers/persistFail"
	re.NoError(failpoint.Enable(persisFail, "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable(persisFail))
	}()
	job := &balanceRangeSchedulerJob{
		Engine: core.EngineTiKV,
		Rule:   core.LeaderScatter,
		JobID:  1,
		Ranges: []keyutil.KeyRange{keyutil.NewKeyRange("a", "b")},
	}
	conf := &balanceRangeSchedulerConfig{
		schedulerConfig: &baseSchedulerConfig{},
		jobs:            []*balanceRangeSchedulerJob{job},
	}
	conf.init("test", storage.NewStorageWithMemoryBackend(), conf)
	errMsg := "fail to persist"
	newJob := &balanceRangeSchedulerJob{
		Alias: "test.t",
	}
	re.ErrorContains(conf.addJob(newJob), errMsg)
	re.Len(conf.jobs, 1)

	re.ErrorContains(conf.deleteJob(1), errMsg)
	re.NotEqual(cancelled, conf.jobs[0].Status)

	re.ErrorContains(conf.beginLocked(0), errMsg)
	re.NotEqual(running, conf.jobs[0].Status)

	conf.jobs[0].Status = running
	re.ErrorContains(conf.finishLocked(0), errMsg)
	re.NotEqual(finished, conf.jobs[0].Status)

	conf.jobs[0].Status = cancelled
	finishedTime := time.Now().Add(-reserveDuration - 10*time.Second)
	conf.jobs[0].Finish = &finishedTime
	re.ErrorContains(conf.gcLocked(), errMsg)
	re.Len(conf.jobs, 1)
}

func TestAddBalanceRangeJobWithInvalidFieldType(t *testing.T) {
	re := require.New(t)
	conf := &balanceRangeSchedulerConfig{
		schedulerConfig: &baseSchedulerConfig{},
		jobs:            make([]*balanceRangeSchedulerJob, 0),
	}
	conf.init("test", storage.NewStorageWithMemoryBackend(), conf)
	handler := &balanceRangeSchedulerHandler{
		config: conf,
		rd:     render.New(render.Options{IndentJSON: true}),
	}
	count := 0
	checkFn := func(data []byte, pass bool) {
		req := httptest.NewRequest(http.MethodPut, "/job", bytes.NewReader(data))
		resp := httptest.NewRecorder()
		re.NotPanics(func() {
			handler.addJob(resp, req)
		})
		if pass {
			re.Equal(http.StatusOK, resp.Code)
			count++
			re.Len(conf.jobs, count)
		} else {
			re.Equal(http.StatusBadRequest, resp.Code)
		}
		re.Len(conf.jobs, count)
	}

	// invalid engine type
	body, err := json.Marshal(map[string]any{
		"alias":     "a",
		"engine":    1,
		"rule":      "leader-scatter",
		"start-key": "100",
		"end-key":   "200",
	})
	re.NoError(err)
	checkFn(body, false)

	// invalid timeout type
	body, err = json.Marshal(map[string]any{
		"alias":     "a",
		"engine":    "tikv",
		"rule":      "leader-scatter",
		"start-key": "100",
		"end-key":   "200",
		"timeout":   "123",
	})
	re.NoError(err)
	checkFn(body, false)

	// normal case
	body, err = json.Marshal(map[string]any{
		"alias":     "a",
		"engine":    "tikv",
		"rule":      "leader-scatter",
		"start-key": "100",
		"end-key":   "200",
		"timeout":   "123s",
	})
	re.NoError(err)
	checkFn(body, true)

	// invalidate case
	body, err = json.Marshal(map[string]any{
		"alias":     "a",
		"engine":    "tikv",
		"rule":      "leader-scatter",
		"start-key": "100",
		"end-key":   "200",
		"timeout":   "0s",
	})
	re.NoError(err)
	checkFn(body, false)
}

func TestBalanceRangeSingleLeaderStoreCompletion(t *testing.T) {
	for _, leader := range []uint64{1, 2} {
		t.Run(strconv.FormatUint(leader, 10), func(t *testing.T) {
			re := require.New(t)
			cancel, _, tc, oc := prepareSchedulersTest()
			defer cancel()
			tc.SetEnablePlacementRules(true)
			for i, zone := range []string{"A", "B", "B"} {
				tc.AddLabelsStore(uint64(i+1), 0, map[string]string{"zone": zone})
			}
			rm := tc.GetRuleManager()
			re.NoError(rm.SetRuleGroup(&placement.RuleGroup{ID: "test", Index: 1, Override: true}))
			re.NoError(rm.SetRules([]*placement.Rule{
				{GroupID: "test", ID: "leader", Role: placement.Leader, Count: 1, LabelConstraints: []placement.LabelConstraint{{Key: "zone", Op: placement.In, Values: []string{"A"}}}},
				{GroupID: "test", ID: "voters", Role: placement.Voter, Count: 2, LabelConstraints: []placement.LabelConstraint{{Key: "zone", Op: placement.In, Values: []string{"B"}}}},
			}))
			tc.AddLeaderRegionWithRange(1, "a", "z", 1, 2, 3)
			region := tc.GetRegion(1)
			tc.PutRegion(region.Clone(core.WithLeader(region.GetStorePeer(leader))))
			scheduler, err := CreateScheduler(types.BalanceRangeScheduler, oc, storage.NewStorageWithMemoryBackend(),
				ConfigSliceDecoder(types.BalanceRangeScheduler, []string{"leader-scatter", "tikv", "1h", "first", "a", "z"}))
			re.NoError(err)
			sc := scheduler.(*balanceRangeScheduler)
			first := sc.conf.jobs[0]
			re.NoError(sc.conf.addJob(&balanceRangeSchedulerJob{Alias: "second", Engine: core.EngineTiKV, Rule: core.LeaderScatter,
				Ranges: []keyutil.KeyRange{keyutil.NewKeyRange("a", "z")}, Timeout: time.Hour}))
			second := sc.conf.jobs[1]
			km := tc.GetKeyRangeManager()
			if leader == 2 {
				re.True(sc.IsScheduleAllowed(tc))
				re.Equal(running, first.Status)
				re.Equal(pending, second.Status)
				re.False(sc.isBalanced())
				re.False(km.IsEmpty())
				// The active job must not block the checker from repairing the leader role.
				cc := checker.NewController(t.Context(), tc, tc.GetCheckerConfig(), oc)
				ops := cc.CheckRegion(tc.GetRegion(1))
				re.Len(ops, 1)
				re.Equal(1, ops[0].Len())
				step, ok := ops[0].Step(0).(operator.TransferLeader)
				re.True(ok)
				re.Equal(uint64(2), step.FromStore)
				re.Equal(uint64(1), step.ToStore)
				operator.ApplyOperator(tc, ops[0])
				re.Equal(uint64(1), tc.GetRegion(1).GetLeader().GetStoreId())
			}
			re.False(sc.IsScheduleAllowed(tc))
			re.Equal(finished, first.Status)
			re.NotNil(first.Finish)
			re.Equal(pending, second.Status)
			re.True(km.IsEmpty())
			re.False(sc.IsScheduleAllowed(tc))
			re.Equal(finished, second.Status)
			re.True(km.IsEmpty())
		})
	}
}

func TestBalanceRangeDisabledWitnessLeaderCompletion(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	tc.SetEnablePlacementRules(true)
	tc.SetEnableWitness(false)
	for i, zone := range []string{"A", "B", "B"} {
		tc.AddLabelsStore(uint64(i+1), 0, map[string]string{"zone": zone})
	}
	rm := tc.GetRuleManager()
	re.NoError(rm.SetRuleGroup(&placement.RuleGroup{ID: "test", Index: 1, Override: true}))
	re.NoError(rm.SetRules([]*placement.Rule{
		{GroupID: "test", ID: "witness", Role: placement.Voter, Count: 1, IsWitness: true, LabelConstraints: []placement.LabelConstraint{{Key: "zone", Op: placement.In, Values: []string{"A"}}}},
		{GroupID: "test", ID: "followers", Role: placement.Follower, Count: 2, LabelConstraints: []placement.LabelConstraint{{Key: "zone", Op: placement.In, Values: []string{"B"}}}},
	}))
	tc.AddLeaderRegionWithRange(1, "a", "z", 1, 2, 3)
	re.True(rm.FitRegionWithoutCache(tc, tc.GetRegion(1)).IsSatisfied())
	scheduler, err := CreateScheduler(types.BalanceRangeScheduler, oc, storage.NewStorageWithMemoryBackend(),
		ConfigSliceDecoder(types.BalanceRangeScheduler, []string{"leader-scatter", "tikv", "1h", "witness-disabled", "a", "z"}))
	re.NoError(err)
	sc := scheduler.(*balanceRangeScheduler)
	re.NoError(sc.prepare(tc, operator.NewOpInfluence(), sc.conf.jobs[0]))
	re.Equal(map[uint64]float64{1: 1}, sc.expectScoreMap)
	re.False(sc.IsScheduleAllowed(tc))
	re.Equal(finished, sc.conf.jobs[0].Status)
	re.True(tc.GetKeyRangeManager().IsEmpty())
}
