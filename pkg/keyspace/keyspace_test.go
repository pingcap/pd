// Copyright 2022 TiKV Project Authors.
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

package keyspace

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/goleak"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/metapb"

	pdcore "github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/mock/mockid"
	sc "github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

const (
	testConfig  = "test config"
	testConfig1 = "config_entry_1"
	testConfig2 = "config_entry_2"
)

type keyspaceTestSuite struct {
	suite.Suite
	ctx     context.Context
	cancel  context.CancelFunc
	manager *Manager
}

func TestKeyspaceTestSuite(t *testing.T) {
	suite.Run(t, new(keyspaceTestSuite))
}

type mockConfig struct {
	PreAlloc                 []string
	WaitRegionSplit          bool
	WaitRegionSplitTimeout   typeutil.Duration
	CheckRegionSplitInterval typeutil.Duration
	// MetaServiceGroups is used to mock the meta-service groups for keyspace assignment.
	MetaServiceGroups map[string]string
}

func (m *mockConfig) GetPreAlloc() []string {
	return m.PreAlloc
}

func (m *mockConfig) ToWaitRegionSplit() bool {
	return m.WaitRegionSplit
}

func (m *mockConfig) GetWaitRegionSplitTimeout() time.Duration {
	return m.WaitRegionSplitTimeout.Duration
}

func (m *mockConfig) GetCheckRegionSplitInterval() time.Duration {
	return m.CheckRegionSplitInterval.Duration
}

func (m *mockConfig) SetMetaServiceGroups(metaServiceGroups map[string]string) {
	m.MetaServiceGroups = metaServiceGroups
}

func (m *mockConfig) GetMetaServiceGroups() map[string]string {
	return m.MetaServiceGroups
}

func (suite *keyspaceTestSuite) SetupTest() {
	re := suite.Require()
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	allocator := mockid.NewIDAllocator()
	kgm := NewKeyspaceGroupManager(suite.ctx, store, nil)
	suite.manager = NewKeyspaceManager(suite.ctx, store, nil, allocator, &mockConfig{}, kgm, nil)
	re.NoError(kgm.Bootstrap(suite.ctx))
	re.NoError(suite.manager.Bootstrap())
}

func (suite *keyspaceTestSuite) TearDownTest() {
	suite.cancel()
}

func (suite *keyspaceTestSuite) SetupSuite() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
}

func (suite *keyspaceTestSuite) TearDownSuite() {
	re := suite.Require()
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion"))
}

func makeCreateKeyspaceRequests(count int) []*CreateKeyspaceRequest {
	now := time.Now().Unix()
	requests := make([]*CreateKeyspaceRequest, count)
	for i := range count {
		requests[i] = &CreateKeyspaceRequest{
			Name: fmt.Sprintf("test_keyspace_%d", i),
			Config: map[string]string{
				testConfig1: "100",
				testConfig2: "200",
			},
			CreateTime: now,
		}
	}
	return requests
}

func (suite *keyspaceTestSuite) TestCreateKeyspace() {
	re := suite.Require()
	manager := suite.manager
	requests := makeCreateKeyspaceRequests(10)

	for i, request := range requests {
		created, err := manager.CreateKeyspace(request)
		re.NoError(err)
		re.Equal(uint32(i+1), created.GetId())
		checkCreateRequest(re, request, created)

		name, err := manager.GetKeyspaceNameByID(created.GetId())
		re.NoError(err)
		re.Equal(created.Name, name)

		name, err = manager.GetEnabledKeyspaceNameByID(created.GetId())
		re.NoError(err)
		re.Equal(created.Name, name)

		loaded, err := manager.LoadKeyspace(request.Name)
		re.NoError(err)
		re.Equal(uint32(i+1), loaded.GetId())
		checkCreateRequest(re, request, loaded)

		loaded, err = manager.LoadKeyspaceByID(created.GetId())
		re.NoError(err)
		re.Equal(loaded.Name, request.Name)
		checkCreateRequest(re, request, loaded)
	}

	// Create a keyspace with existing name must return error.
	_, err := manager.CreateKeyspace(requests[0])
	re.Error(err)

	// Create a keyspace with empty name must return error.
	_, err = manager.CreateKeyspace(&CreateKeyspaceRequest{Name: ""})
	re.Error(err)
}

// getCreateKeyspaceStepCounts gathers metrics and returns the observation count per step
// for the create_keyspace_step_duration_seconds histogram.
func getCreateKeyspaceStepCounts(re *require.Assertions) map[string]uint64 {
	metrics, err := prometheus.DefaultGatherer.Gather()
	re.NoError(err)
	const countMetricName = "pd_keyspace_create_keyspace_step_duration_seconds"
	counts := make(map[string]uint64)
	for _, mf := range metrics {
		if mf.GetName() != countMetricName {
			continue
		}
		for _, m := range mf.GetMetric() {
			var step string
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "step" {
					step = lp.GetValue()
					break
				}
			}
			if step != "" && m.GetHistogram() != nil {
				counts[step] = m.GetHistogram().GetSampleCount()
			}
		}
		break
	}
	return counts
}

// expectedCreateKeyspaceSteps returns the ordered list of step names that recordStep should record
// for one successful CreateKeyspace. Must match metrics.go and keyspace.go CreateKeyspace flow.
func expectedCreateKeyspaceSteps() []string {
	return []string{
		StepAllocateID,
		StepGetConfig,
		StepSaveKeyspaceMeta,
		StepSplitRegion,
		StepEnableKeyspace,
		StepUpdateKeyspaceGroup,
		StepTotal,
	}
}

func (suite *keyspaceTestSuite) TestCreateKeyspaceMetrics() {
	re := suite.Require()
	manager := suite.manager
	expectedSteps := expectedCreateKeyspaceSteps()
	re.Len(expectedSteps, 7, "expected 7 steps in create keyspace")

	before := getCreateKeyspaceStepCounts(re)

	req := &CreateKeyspaceRequest{
		Name:       "test_ks_metrics",
		CreateTime: time.Now().Unix(),
		Config: map[string]string{
			testConfig1: "100",
			testConfig2: "200",
		},
	}
	_, err := manager.CreateKeyspace(req)
	re.NoError(err)

	after := getCreateKeyspaceStepCounts(re)
	for _, step := range expectedSteps {
		re.Contains(after, step, "metric should have step %q", step)
		re.GreaterOrEqual(after[step], before[step]+1,
			"step %q: after (%d) should be >= before (%d) + 1", step, after[step], before[step])
	}
}

func (suite *keyspaceTestSuite) TestGCManagementTypeDefaultValue() {
	re := suite.Require()
	manager := suite.manager

	now := time.Now().Unix()
	const classic = `return(false)`
	const nextGen = `return(true)`

	type testCase struct {
		nextGenFlag      string
		gcManagementType string
		expect           string
	}

	cases := []testCase{
		{classic, "", ""},
		{classic, UnifiedGC, UnifiedGC},
		{classic, KeyspaceLevelGC, KeyspaceLevelGC},
		{nextGen, "", KeyspaceLevelGC},
		{nextGen, UnifiedGC, UnifiedGC},
		{classic, KeyspaceLevelGC, KeyspaceLevelGC},
	}
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/versioninfo/kerneltype/mockNextGenBuildFlag"))
	}()
	for idx, tc := range cases {
		re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/versioninfo/kerneltype/mockNextGenBuildFlag", tc.nextGenFlag))
		cfg := make(map[string]string)
		if tc.gcManagementType != "" {
			cfg[GCManagementType] = tc.gcManagementType
		}
		req := &CreateKeyspaceRequest{
			Name:       fmt.Sprintf("gc_mgmt_type_%d", idx),
			CreateTime: now,
			Config:     cfg,
		}
		created, err := manager.CreateKeyspace(req)
		re.NoError(err)
		loaded, err := manager.LoadKeyspaceByID(created.GetId())
		re.NoError(err)
		re.Equal(tc.expect, loaded.Config[GCManagementType])
	}
}

func makeCreateKeyspaceByIDRequests(count int) []*CreateKeyspaceByIDRequest {
	now := time.Now().Unix()
	requests := make([]*CreateKeyspaceByIDRequest, count)
	for i := range count {
		id := uint32(i + 1)
		requests[i] = &CreateKeyspaceByIDRequest{
			ID:   &id,
			Name: strconv.FormatUint(uint64(id), 10),
			Config: map[string]string{
				testConfig1: "100",
				testConfig2: "200",
			},
			CreateTime: now,
		}
	}
	return requests
}

func (suite *keyspaceTestSuite) TestCreateKeyspaceByID() {
	re := suite.Require()
	manager := suite.manager
	requests := makeCreateKeyspaceByIDRequests(10)

	for i, request := range requests {
		created, err := manager.CreateKeyspaceByID(request)
		re.NoError(err)
		id := i + 1
		re.Equal(uint32(id), created.GetId())
		re.Equal(strconv.Itoa(id), created.Name)
		checkCreateByIDRequest(re, request, created)

		loaded, err := manager.LoadKeyspaceByID(*request.ID)
		re.NoError(err)
		checkCreateByIDRequest(re, request, loaded)

		loaded, err = manager.LoadKeyspaceByID(created.GetId())
		re.NoError(err)
		checkCreateByIDRequest(re, request, loaded)
	}

	// Create a keyspace with existing ID must return error.
	_, err := manager.CreateKeyspaceByID(requests[0])
	re.Error(err)

	// Create a keyspace with existing name must return error.
	*requests[0].ID = 100
	_, err = manager.CreateKeyspaceByID(requests[0])
	re.Error(err)

	// Create a keyspace with empty id must return error.
	_, err = manager.CreateKeyspaceByID(&CreateKeyspaceByIDRequest{})
	re.Error(err)

	// Create a keyspace with empty name must return error.
	id := uint32(100)
	_, err = manager.CreateKeyspaceByID(&CreateKeyspaceByIDRequest{ID: &id, Name: ""})
	re.Error(err)
}

// TestCreateKeyspaceNoIDLeak tests that repeated failed creation attempts
// do not waste IDs for both CreateKeyspace and CreateKeyspaceByID.
func (suite *keyspaceTestSuite) TestCreateKeyspaceNoIDLeak() {
	re := suite.Require()
	manager := suite.manager
	now := time.Now().Unix()

	// Test CreateKeyspace: repeated attempts with same name should not waste IDs.
	req := &CreateKeyspaceRequest{
		Name:       "test_no_leak",
		CreateTime: now,
		Config:     map[string]string{testConfig1: "100"},
	}
	first, err := manager.CreateKeyspace(req)
	re.NoError(err)
	re.Equal(uint32(1), first.GetId())

	// Attempt to create the same keyspace 5 times - should all fail without allocating IDs.
	for range 5 {
		_, err := manager.CreateKeyspace(req)
		re.ErrorIs(err, errs.ErrKeyspaceExists)
	}

	// Next successful creation should get ID 2, not 7 (proving no ID leak).
	second, err := manager.CreateKeyspace(&CreateKeyspaceRequest{
		Name:       "test_no_leak_2",
		CreateTime: now,
		Config:     map[string]string{testConfig1: "100"},
	})
	re.NoError(err)
	re.Equal(uint32(2), second.GetId())

	// Test CreateKeyspaceByID: should reject duplicate name or ID early.
	id10 := uint32(10)
	_, err = manager.CreateKeyspaceByID(&CreateKeyspaceByIDRequest{
		ID:         &id10,
		Name:       "test_by_id",
		CreateTime: now,
		Config:     map[string]string{testConfig1: "100"},
	})
	re.NoError(err)

	// Duplicate name with different ID should fail.
	id11 := uint32(11)
	for range 3 {
		_, err := manager.CreateKeyspaceByID(&CreateKeyspaceByIDRequest{
			ID:         &id11,
			Name:       "test_by_id", // Duplicate name
			CreateTime: now,
		})
		re.ErrorIs(err, errs.ErrKeyspaceExists)
	}

	// Duplicate ID with different name should also fail.
	for range 3 {
		_, err := manager.CreateKeyspaceByID(&CreateKeyspaceByIDRequest{
			ID:         &id10, // Duplicate ID
			Name:       "test_different",
			CreateTime: now,
		})
		re.ErrorIs(err, errs.ErrKeyspaceExists)
	}

	// Next successful creation should get ID 3, not 14 (proving no ID leak).
	third, err := manager.CreateKeyspace(&CreateKeyspaceRequest{
		Name:       "test_no_leak_3",
		CreateTime: now,
		Config:     map[string]string{testConfig1: "100"},
	})
	re.NoError(err)
	re.Equal(uint32(3), third.GetId())
}

func makeMutations() []*Mutation {
	return []*Mutation{
		{
			Op:    OpPut,
			Key:   testConfig1,
			Value: "new val",
		},
		{
			Op:    OpPut,
			Key:   "new config",
			Value: "new val",
		},
		{
			Op:  OpDel,
			Key: testConfig2,
		},
	}
}

func (suite *keyspaceTestSuite) TestUpdateKeyspaceConfig() {
	re := suite.Require()
	manager := suite.manager
	requests := makeCreateKeyspaceRequests(5)
	mutations := makeMutations()
	for _, createRequest := range requests {
		_, err := manager.CreateKeyspace(createRequest)
		re.NoError(err)
		updated, err := manager.UpdateKeyspaceConfig(createRequest.Name, mutations)
		re.NoError(err)
		checkMutations(re, createRequest.Config, updated.Config, mutations)
		// Changing config of a ARCHIVED keyspace is not allowed.
		_, err = manager.UpdateKeyspaceState(createRequest.Name, keyspacepb.KeyspaceState_DISABLED, time.Now().Unix())
		re.NoError(err)
		_, err = manager.UpdateKeyspaceState(createRequest.Name, keyspacepb.KeyspaceState_ARCHIVED, time.Now().Unix())
		re.NoError(err)
		_, err = manager.UpdateKeyspaceConfig(createRequest.Name, mutations)
		re.Error(err)
	}
	// Changing config of bootstrap keyspace is allowed.
	bootstrapKeyspaceName := GetBootstrapKeyspaceName()
	updated, err := manager.UpdateKeyspaceConfig(bootstrapKeyspaceName, mutations)
	re.NoError(err)
	// remove auto filled fields
	delete(updated.Config, TSOKeyspaceGroupIDKey)
	delete(updated.Config, UserKindKey)
	delete(updated.Config, GCManagementType)
	delete(updated.Config, RegionBoundType)
	checkMutations(re, nil, updated.Config, mutations)
}

func (suite *keyspaceTestSuite) TestUpdateKeyspaceConfigWithPreconditions() {
	re := suite.Require()
	manager := suite.manager

	ksName := "precond_test"
	_, err := manager.CreateKeyspace(&CreateKeyspaceRequest{
		Name:       ksName,
		Config:     map[string]string{},
		CreateTime: time.Now().Unix(),
	})
	re.NoError(err)

	currentKey := "current_file_id"
	nextKey := "next_file_id"

	// Expecting a missing key to exist should fail.
	expectedMissing := "1"
	_, err = manager.UpdateKeyspaceConfigWithPreconditions(ksName, []*Mutation{
		{Op: OpPut, Key: currentKey, Value: expectedMissing},
	}, map[string]*string{
		currentKey: &expectedMissing,
	})
	re.Error(err)
	re.ErrorIs(err, errs.ErrKeyspaceConfigPreconditionFailed)

	// 1) only set next_file_id if it doesn't exist already.
	nextV1 := "1000"
	meta, err := manager.UpdateKeyspaceConfigWithPreconditions(ksName, []*Mutation{
		{Op: OpPut, Key: nextKey, Value: nextV1},
	}, map[string]*string{
		nextKey: nil,
	})
	re.NoError(err)
	re.Equal(nextV1, meta.Config[nextKey])

	nextV2 := "2000"
	_, err = manager.UpdateKeyspaceConfigWithPreconditions(ksName, []*Mutation{
		{Op: OpPut, Key: nextKey, Value: nextV2},
	}, map[string]*string{
		nextKey: nil,
	})
	re.Error(err)
	re.ErrorIs(err, errs.ErrKeyspaceConfigPreconditionFailed)

	// 2) Update current_file_id to the next_file_id (guarded by next_file_id == expected).
	meta, err = manager.UpdateKeyspaceConfigWithPreconditions(ksName, []*Mutation{
		{Op: OpPut, Key: currentKey, Value: nextV1},
	}, map[string]*string{
		nextKey: &nextV1,
	})
	re.NoError(err)
	re.Equal(nextV1, meta.Config[currentKey])

	// 3) Delete next_file_id if it matches my expected value.
	wrongExpected := "999"
	_, err = manager.UpdateKeyspaceConfigWithPreconditions(ksName, []*Mutation{
		{Op: OpDel, Key: nextKey},
	}, map[string]*string{
		nextKey: &wrongExpected,
	})
	re.Error(err)
	re.ErrorIs(err, errs.ErrKeyspaceConfigPreconditionFailed)

	meta, err = manager.UpdateKeyspaceConfigWithPreconditions(ksName, []*Mutation{
		{Op: OpDel, Key: nextKey},
	}, map[string]*string{
		nextKey: &nextV1,
	})
	re.NoError(err)
	re.NotContains(meta.GetConfig(), nextKey)

	// Empty preconditions should behave like a normal update.
	meta, err = manager.UpdateKeyspaceConfigWithPreconditions(ksName, []*Mutation{
		{Op: OpPut, Key: currentKey, Value: "3000"},
	}, map[string]*string{})
	re.NoError(err)
	re.Equal("3000", meta.Config[currentKey])
}

func (suite *keyspaceTestSuite) TestUpdateKeyspaceState() {
	re := suite.Require()
	manager := suite.manager
	requests := makeCreateKeyspaceRequests(5)
	for _, createRequest := range requests {
		_, err := manager.CreateKeyspace(createRequest)
		re.NoError(err)
		meta, err := manager.LoadKeyspace(createRequest.Name)
		re.NoError(err)
		re.Equal(createRequest.Name, meta.GetName())
		re.Equal(keyspacepb.KeyspaceState_ENABLED, meta.GetState())
		id := meta.GetId()

		oldTime := time.Now().Unix()
		// Archiving an ENABLED keyspace is not allowed.
		_, err = manager.UpdateKeyspaceState(createRequest.Name, keyspacepb.KeyspaceState_ARCHIVED, oldTime)
		re.Error(err)
		state, err := manager.GetKeyspaceStateByID(id)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_ENABLED, state)
		name, err := manager.GetEnabledKeyspaceNameByID(id)
		re.NoError(err)
		re.Equal(createRequest.Name, name)
		// Disabling an ENABLED keyspace is allowed. Should update StateChangedAt.
		updated, err := manager.UpdateKeyspaceState(createRequest.Name, keyspacepb.KeyspaceState_DISABLED, oldTime)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_DISABLED, updated.State)
		re.Equal(oldTime, updated.StateChangedAt)
		state, err = manager.GetKeyspaceStateByID(id)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_DISABLED, state)
		name, err = manager.GetEnabledKeyspaceNameByID(id)
		re.Error(err)
		re.Empty(name)

		newTime := time.Now().Unix()
		// Disabling an DISABLED keyspace is allowed. Should NOT update StateChangedAt.
		updated, err = manager.UpdateKeyspaceState(createRequest.Name, keyspacepb.KeyspaceState_DISABLED, newTime)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_DISABLED, updated.State)
		re.Equal(oldTime, updated.StateChangedAt)
		state, err = manager.GetKeyspaceStateByID(id)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_DISABLED, state)
		name, err = manager.GetEnabledKeyspaceNameByID(id)
		re.Error(err)
		re.Empty(name)
		// Archiving a DISABLED keyspace is allowed. Should update StateChangeAt.
		updated, err = manager.UpdateKeyspaceState(createRequest.Name, keyspacepb.KeyspaceState_ARCHIVED, newTime)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_ARCHIVED, updated.State)
		re.Equal(newTime, updated.StateChangedAt)
		state, err = manager.GetKeyspaceStateByID(id)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_ARCHIVED, state)
		name, err = manager.GetEnabledKeyspaceNameByID(id)
		re.Error(err)
		re.Empty(name)
		// Changing state of an ARCHIVED keyspace is not allowed.
		_, err = manager.UpdateKeyspaceState(createRequest.Name, keyspacepb.KeyspaceState_ENABLED, newTime)
		re.Error(err)
		state, err = manager.GetKeyspaceStateByID(id)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_ARCHIVED, state)
		name, err = manager.GetEnabledKeyspaceNameByID(id)
		re.Error(err)
		re.Empty(name)
		// Changing state of bootstrap keyspace is not allowed.
		bootstrapKeyspaceName := GetBootstrapKeyspaceName()
		_, err = manager.UpdateKeyspaceState(bootstrapKeyspaceName, keyspacepb.KeyspaceState_DISABLED, newTime)
		re.Error(err)
		id = GetBootstrapKeyspaceID()
		state, err = manager.GetKeyspaceStateByID(id)
		re.NoError(err)
		re.Equal(keyspacepb.KeyspaceState_ENABLED, state)
		name, err = manager.GetEnabledKeyspaceNameByID(id)
		re.NoError(err)
		re.Equal(bootstrapKeyspaceName, name)
	}
}

func (suite *keyspaceTestSuite) TestLoadRangeKeyspace() {
	re := suite.Require()
	manager := suite.manager
	// Test with 100 keyspaces.
	// Created keyspace ids are 1 - 100.
	total := 100
	requests := makeCreateKeyspaceRequests(total)

	for _, createRequest := range requests {
		_, err := manager.CreateKeyspace(createRequest)
		re.NoError(err)
	}

	// Load all keyspaces including the bootstrap keyspace.
	keyspaces, err := manager.LoadRangeKeyspace(0, 0)
	re.NoError(err)
	re.Len(keyspaces, total+1)

	// In next-gen mode, the bootstrap keyspace has SystemKeyspaceID instead of DefaultKeyspaceID (0).
	// So the keyspaces will be ordered as: [1, 2, 3, ..., 100, SystemKeyspaceID]
	// In legacy mode, they will be ordered as: [0, 1, 2, 3, ..., 100]
	if kerneltype.IsNextGen() {
		// For next-gen: expect keyspaces [1, 2, ..., 100, SystemKeyspaceID]
		for i := range keyspaces {
			if i < total {
				// User-created keyspaces with IDs 1-100
				re.Equal(uint32(i+1), keyspaces[i].GetId())
				checkCreateRequest(re, requests[i], keyspaces[i])
			} else {
				// Bootstrap keyspace with SystemKeyspaceID
				re.Equal(constant.SystemKeyspaceID, keyspaces[i].GetId())
			}
		}
	} else {
		// For classic: expect keyspaces [0, 1, 2, ..., 100]
		for i := range keyspaces {
			re.Equal(uint32(i), keyspaces[i].GetId())
			if i != 0 {
				checkCreateRequest(re, requests[i-1], keyspaces[i])
			}
		}
	}

	// Load first 50 keyspaces.
	keyspaces, err = manager.LoadRangeKeyspace(0, 50)
	re.NoError(err)

	if kerneltype.IsNextGen() {
		// In next-gen mode, result should be keyspaces with id 1 - 50.
		re.Len(keyspaces, 50)
		for i := range keyspaces {
			re.Equal(uint32(i+1), keyspaces[i].GetId())
			checkCreateRequest(re, requests[i], keyspaces[i])
		}
	} else {
		// In legacy mode, result should be keyspaces with id 0 - 49.
		re.Len(keyspaces, 50)
		for i := range keyspaces {
			re.Equal(uint32(i), keyspaces[i].GetId())
			if i != 0 {
				checkCreateRequest(re, requests[i-1], keyspaces[i])
			}
		}
	}

	// Load 20 keyspaces starting from keyspace with id 33.
	// Result should be keyspaces with id 33 - 52.
	loadStart := 33
	keyspaces, err = manager.LoadRangeKeyspace(uint32(loadStart), 20)
	re.NoError(err)
	re.Len(keyspaces, 20)
	for i := range keyspaces {
		re.Equal(uint32(loadStart+i), keyspaces[i].GetId())
		checkCreateRequest(re, requests[i+loadStart-1], keyspaces[i])
	}

	// Attempts to load 30 keyspaces starting from keyspace with id 90.
	loadStart = 90
	keyspaces, err = manager.LoadRangeKeyspace(uint32(loadStart), 30)
	re.NoError(err)

	if kerneltype.IsNextGen() {
		// In next-gen mode, scan result should be keyspaces with id 90-100 plus SystemKeyspaceID.
		re.Len(keyspaces, 12)
		for i := range keyspaces {
			if i < 11 {
				// User-created keyspaces with IDs 90-100
				re.Equal(uint32(loadStart+i), keyspaces[i].GetId())
				checkCreateRequest(re, requests[i+loadStart-1], keyspaces[i])
			} else {
				// System keyspace with SystemKeyspaceID
				re.Equal(constant.SystemKeyspaceID, keyspaces[i].GetId())
			}
		}
	} else {
		// In legacy mode, scan result should be keyspaces with id 90-100.
		re.Len(keyspaces, 11)
		for i := range keyspaces {
			re.Equal(uint32(loadStart+i), keyspaces[i].GetId())
			checkCreateRequest(re, requests[i+loadStart-1], keyspaces[i])
		}
	}

	// Loading starting from non-existing keyspace ID should result in empty result.
	loadStart = 900
	keyspaces, err = manager.LoadRangeKeyspace(uint32(loadStart), 0)
	re.NoError(err)
	if kerneltype.IsNextGen() {
		// In next-gen mode, only SystemKeyspaceID is greater than 900.
		re.Len(keyspaces, 1)
		re.Equal(constant.SystemKeyspaceID, keyspaces[0].GetId())
	} else {
		re.Empty(keyspaces)
	}

	// Scanning starting from a non-zero illegal index should result in error.
	loadStart = math.MaxUint32
	_, err = manager.LoadRangeKeyspace(uint32(loadStart), 0)
	re.Error(err)
}

// TestUpdateMultipleKeyspace checks that updating multiple keyspace's config simultaneously
// will be successful.
func (suite *keyspaceTestSuite) TestUpdateMultipleKeyspace() {
	re := suite.Require()
	manager := suite.manager
	requests := makeCreateKeyspaceRequests(50)
	for _, createRequest := range requests {
		_, err := manager.CreateKeyspace(createRequest)
		re.NoError(err)
	}

	// Concurrently update all keyspaces' testConfig sequentially.
	end := 100
	wg := sync.WaitGroup{}
	for _, request := range requests {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			updateKeyspaceConfig(re, manager, name, end)
		}(request.Name)
	}
	wg.Wait()

	// Check that eventually all test keyspaces' test config reaches end
	for _, request := range requests {
		keyspace, err := manager.LoadKeyspace(request.Name)
		re.NoError(err)
		re.Equal(keyspace.Config[testConfig], strconv.Itoa(end))
	}
}

// checkCreateRequest verifies a keyspace meta matches a create request.
func checkCreateRequest(re *require.Assertions, request *CreateKeyspaceRequest, meta *keyspacepb.KeyspaceMeta) {
	re.Equal(request.Name, meta.GetName())
	re.Equal(request.CreateTime, meta.GetCreatedAt())
	re.Equal(request.CreateTime, meta.GetStateChangedAt())
	re.Equal(keyspacepb.KeyspaceState_ENABLED, meta.GetState())
	re.Equal(request.Config, meta.GetConfig())
}

// checkCreateByIDRequest verifies a keyspace meta matches a create request.
func checkCreateByIDRequest(re *require.Assertions, request *CreateKeyspaceByIDRequest, meta *keyspacepb.KeyspaceMeta) {
	re.Equal(*request.ID, meta.GetId())
	re.Equal(request.CreateTime, meta.GetCreatedAt())
	re.Equal(request.CreateTime, meta.GetStateChangedAt())
	re.Equal(keyspacepb.KeyspaceState_ENABLED, meta.GetState())
	re.Equal(request.Config, meta.GetConfig())
}

// checkMutations verifies that performing mutations on old config would result in new config.
func checkMutations(re *require.Assertions, oldConfig, newConfig map[string]string, mutations []*Mutation) {
	// Copy oldConfig to expected to avoid modifying its content.
	expected := map[string]string{}
	for k, v := range oldConfig {
		expected[k] = v
	}
	for _, mutation := range mutations {
		switch mutation.Op {
		case OpPut:
			expected[mutation.Key] = mutation.Value
		case OpDel:
			delete(expected, mutation.Key)
		}
	}
	re.Equal(expected, newConfig)
}

// updateKeyspaceConfig sequentially updates given keyspace's entry.
func updateKeyspaceConfig(re *require.Assertions, manager *Manager, name string, end int) {
	oldMeta, err := manager.LoadKeyspace(name)
	re.NoError(err)
	for i := 0; i <= end; i++ {
		mutations := []*Mutation{
			{
				Op:    OpPut,
				Key:   testConfig,
				Value: strconv.Itoa(i),
			},
		}
		updatedMeta, err := manager.UpdateKeyspaceConfig(name, mutations)
		re.NoError(err)
		checkMutations(re, oldMeta.GetConfig(), updatedMeta.GetConfig(), mutations)
		oldMeta = updatedMeta
	}
}

func (suite *keyspaceTestSuite) TestPatrolKeyspaceAssignment() {
	re := suite.Require()
	const creatingID uint32 = 112
	// Create a keyspace without any keyspace group.
	now := time.Now().Unix()
	err := suite.manager.saveNewKeyspace(&keyspacepb.KeyspaceMeta{
		Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: 111},
		Name:           "111",
		State:          keyspacepb.KeyspaceState_ENABLED,
		CreatedAt:      now,
		StateChangedAt: now,
	})
	re.NoError(err)
	suite.manager.creatingKeyspaces.Store(creatingID, struct{}{})
	defer suite.manager.creatingKeyspaces.Delete(creatingID)
	re.NoError(suite.manager.saveNewKeyspace(&keyspacepb.KeyspaceMeta{
		Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: creatingID},
		Name:           "112",
		State:          keyspacepb.KeyspaceState_DISABLED,
		CreatedAt:      now,
		StateChangedAt: now,
	}))
	// Check if the keyspace is not attached to the default group.
	defaultKeyspaceGroup, err := suite.manager.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(defaultKeyspaceGroup)
	re.NotContains(defaultKeyspaceGroup.Keyspaces, uint32(111))
	// Patrol the keyspace assignment.
	err = suite.manager.PatrolKeyspaceAssignment(0, 0)
	re.NoError(err)
	// Check if the keyspace is attached to the default group.
	defaultKeyspaceGroup, err = suite.manager.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(defaultKeyspaceGroup)
	re.Contains(defaultKeyspaceGroup.Keyspaces, uint32(111))
	re.NotContains(defaultKeyspaceGroup.Keyspaces, creatingID)
	creating, err := suite.manager.LoadKeyspaceByID(creatingID)
	re.NoError(err)
	re.Equal(keyspacepb.KeyspaceState_DISABLED, creating.GetState())
	re.NotContains(creating.GetConfig(), TSOKeyspaceGroupIDKey)
}

func (suite *keyspaceTestSuite) TestPatrolKeyspaceAssignmentInBatch() {
	re := suite.Require()
	// Create some keyspaces without any keyspace group.
	for i := 1; i < etcdutil.MaxEtcdTxnOps*2+1; i++ {
		now := time.Now().Unix()
		err := suite.manager.saveNewKeyspace(&keyspacepb.KeyspaceMeta{
			Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: uint32(i)},
			Name:           strconv.Itoa(i),
			State:          keyspacepb.KeyspaceState_ENABLED,
			CreatedAt:      now,
			StateChangedAt: now,
		})
		re.NoError(err)
	}
	// Check if all the keyspaces are not attached to the default group.
	defaultKeyspaceGroup, err := suite.manager.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(defaultKeyspaceGroup)
	for i := 1; i < etcdutil.MaxEtcdTxnOps*2+1; i++ {
		re.NotContains(defaultKeyspaceGroup.Keyspaces, uint32(i))
	}
	// Patrol the keyspace assignment.
	err = suite.manager.PatrolKeyspaceAssignment(0, 0)
	re.NoError(err)
	// Check if all the keyspaces are attached to the default group.
	defaultKeyspaceGroup, err = suite.manager.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(defaultKeyspaceGroup)
	for i := 1; i < etcdutil.MaxEtcdTxnOps*2+1; i++ {
		re.Contains(defaultKeyspaceGroup.Keyspaces, uint32(i))
	}
}

func (suite *keyspaceTestSuite) TestPatrolKeyspaceAssignmentWithRange() {
	re := suite.Require()
	// Create some keyspaces without any keyspace group.
	for i := 1; i < etcdutil.MaxEtcdTxnOps*2+1; i++ {
		now := time.Now().Unix()
		err := suite.manager.saveNewKeyspace(&keyspacepb.KeyspaceMeta{
			Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: uint32(i)},
			Name:           strconv.Itoa(i),
			State:          keyspacepb.KeyspaceState_ENABLED,
			CreatedAt:      now,
			StateChangedAt: now,
		})
		re.NoError(err)
	}
	// Check if all the keyspaces are not attached to the default group.
	defaultKeyspaceGroup, err := suite.manager.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(defaultKeyspaceGroup)
	for i := 1; i < etcdutil.MaxEtcdTxnOps*2+1; i++ {
		re.NotContains(defaultKeyspaceGroup.Keyspaces, uint32(i))
	}
	// Patrol the keyspace assignment with range [ etcdutil.MaxEtcdTxnOps/2,  etcdutil.MaxEtcdTxnOps/2+ etcdutil.MaxEtcdTxnOps+1]
	// to make sure the range crossing the boundary of etcd transaction operation limit.
	var (
		startKeyspaceID = uint32(etcdutil.MaxEtcdTxnOps / 2)
		endKeyspaceID   = startKeyspaceID + etcdutil.MaxEtcdTxnOps + 1
	)
	err = suite.manager.PatrolKeyspaceAssignment(startKeyspaceID, endKeyspaceID)
	re.NoError(err)
	// Check if only the keyspaces within the range are attached to the default group.
	defaultKeyspaceGroup, err = suite.manager.kgm.GetKeyspaceGroupByID(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotNil(defaultKeyspaceGroup)
	for i := 1; i < etcdutil.MaxEtcdTxnOps*2+1; i++ {
		keyspaceID := uint32(i)
		if keyspaceID >= startKeyspaceID && keyspaceID <= endKeyspaceID {
			re.Contains(defaultKeyspaceGroup.Keyspaces, keyspaceID)
		} else {
			re.NotContains(defaultKeyspaceGroup.Keyspaces, keyspaceID)
		}
	}
}

func TestIterateKeyspaces(t *testing.T) {
	re := require.New(t)

	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion"))
	}()

	testWithKeyspaces := func(keyspaceIDs []uint32, keyspaceNames []string, expectedLoadRangeCount int) {
		re.Len(keyspaceNames, len(keyspaceIDs))

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
		allocator := mockid.NewIDAllocator()
		kgm := NewKeyspaceGroupManager(ctx, store, nil)
		manager := NewKeyspaceManager(ctx, store, nil, allocator, &mockConfig{}, kgm, nil)

		re.NoError(kgm.Bootstrap(ctx))
		re.NoError(manager.Bootstrap())

		now := time.Now().Unix()
		for i, id := range keyspaceIDs {
			name := keyspaceNames[i]
			_, err := manager.CreateKeyspaceByID(&CreateKeyspaceByIDRequest{
				ID:   &id,
				Name: name,
				Config: map[string]string{
					"test_cfg": strconv.FormatUint(uint64(id), 10),
				},
				CreateTime: now,
			})
			re.NoError(err)
		}

		// Add the reserved keyspace to the keyspace list for later check.
		if kerneltype.IsNextGen() {
			keyspaceIDs = append(keyspaceIDs, constant.SystemKeyspaceID)
			keyspaceNames = append(keyspaceNames, constant.SystemKeyspaceName)
		} else {
			keyspaceIDs = append([]uint32{constant.DefaultKeyspaceID}, keyspaceIDs...)
			keyspaceNames = append([]string{constant.DefaultKeyspaceName}, keyspaceNames...)
		}

		loadRangeCounter := 0
		re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/keyspace/keyspaceIteratorOnLoadRange", func() {
			loadRangeCounter++
		}))
		defer func() {
			re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/keyspaceIteratorOnLoadRange"))
		}()

		it := manager.IterateKeyspaces()
		i := 0
		for ; ; i++ {
			meta, ok, err := it.Next()
			re.NoError(err)
			if !ok {
				break
			}
			re.Equal(keyspaceIDs[i], meta.GetId())
			re.Equal(keyspaceNames[i], meta.Name)
			if meta.GetId() != constant.DefaultKeyspaceID && meta.GetId() != constant.SystemKeyspaceID {
				re.Equal(strconv.FormatUint(uint64(meta.GetId()), 10), meta.Config["test_cfg"])
			}
		}
		re.Equal(len(keyspaceIDs), i)
		re.Equal(expectedLoadRangeCount, loadRangeCounter)
	}

	testWithNKeyspaces := func(idStart int, n int, idStep int, expectedLoadRangeCount int) {
		keyspaceIDs := make([]uint32, n)
		keyspaceNames := make([]string, n)
		for i := range n {
			id := uint32(idStart + i*idStep)
			keyspaceIDs[i] = id
			keyspaceNames[i] = fmt.Sprintf("ks%d", id)
		}
		testWithKeyspaces(keyspaceIDs, keyspaceNames, expectedLoadRangeCount)
	}

	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/keyspaceIteratorLoadingBatchSize", "return(5)"))

	testWithKeyspaces([]uint32{}, []string{}, 2)
	testWithKeyspaces([]uint32{1, 2}, []string{"ks1", "ks2"}, 2)
	testWithKeyspaces([]uint32{1, 2, 3, 4, 5, 6}, []string{"ks1", "ks2", "ks3", "ks4", "ks5", "ks6"}, 3)
	testWithKeyspaces([]uint32{10, 20, 30, 40, 50, 60}, []string{"ks10", "ks20", "ks30", "ks40", "ks50", "ks60"}, 3)
	testWithNKeyspaces(1, 18, 1, 5)
	testWithNKeyspaces(1, 19, 2, 5)
	testWithNKeyspaces(100, 20, 2, 6)

	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/keyspaceIteratorLoadingBatchSize"))

	testWithNKeyspaces(1, 999, 1, 11)
	testWithNKeyspaces(1, 1000, 10, 12)
}

// Benchmark the keyspace assignment patrol.
func BenchmarkPatrolKeyspaceAssignment1000(b *testing.B) {
	benchmarkPatrolKeyspaceAssignmentN(1000, b)
}

func BenchmarkPatrolKeyspaceAssignment10000(b *testing.B) {
	benchmarkPatrolKeyspaceAssignmentN(10000, b)
}

func BenchmarkPatrolKeyspaceAssignment100000(b *testing.B) {
	benchmarkPatrolKeyspaceAssignmentN(100000, b)
}

func benchmarkPatrolKeyspaceAssignmentN(
	n int, b *testing.B,
) {
	suite := new(keyspaceTestSuite)
	suite.SetT(&testing.T{})
	suite.SetupSuite()
	suite.SetupTest()
	re := suite.Require()
	// Create some keyspaces without any keyspace group.
	for i := 1; i <= n; i++ {
		now := time.Now().Unix()
		err := suite.manager.saveNewKeyspace(&keyspacepb.KeyspaceMeta{
			Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: uint32(i)},
			Name:           strconv.Itoa(i),
			State:          keyspacepb.KeyspaceState_ENABLED,
			CreatedAt:      now,
			StateChangedAt: now,
		})
		re.NoError(err)
	}
	// Benchmark the keyspace assignment patrol.
	b.ResetTimer()
	for range b.N {
		err := suite.manager.PatrolKeyspaceAssignment(0, 0)
		re.NoError(err)
	}
	b.StopTimer()
	suite.TearDownTest()
	suite.TearDownSuite()
}

func (suite *keyspaceTestSuite) TestChecker() {
	re := suite.Require()
	meta := &keyspacepb.KeyspaceMeta{
		Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: 10000},
		Name:           "1",
		State:          keyspacepb.KeyspaceState_ENABLED,
		CreatedAt:      time.Now().Unix(),
		StateChangedAt: time.Now().Unix(),
	}
	re.NoError(suite.manager.saveNewKeyspace(meta))

	meta = &keyspacepb.KeyspaceMeta{
		Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: 10001},
		Name:           "2",
		State:          keyspacepb.KeyspaceState_TOMBSTONE,
		CreatedAt:      time.Now().Unix(),
		StateChangedAt: time.Now().Unix(),
	}
	re.NoError(suite.manager.saveNewKeyspace(meta))

	// keyspace exist check.
	re.True(suite.manager.KeyspaceExist(10000))
	re.False(suite.manager.KeyspaceExist(10001))
	re.False(suite.manager.KeyspaceExist(10002))

	// keyspace id in range check.
	arr, exist := suite.manager.GetKeyspaceIDInRange(10000, 10010, 1)
	re.True(exist)
	re.Equal([]uint32{10000}, arr)
	arr, exist = suite.manager.GetKeyspaceIDInRange(10005, 10010, 1)
	re.False(exist)
	re.Empty(arr)
}

func (suite *keyspaceTestSuite) TestGCBarrierRemovalInvalidationAfterCommit() {
	re := suite.Require()
	m := suite.manager
	meta := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 20000}, Name: "barrier-remove", State: keyspacepb.KeyspaceState_TOMBSTONE}
	re.NoError(m.saveNewKeyspace(meta))
	re.NoError(m.kgm.CreateKeyspaceGroups([]*endpoint.KeyspaceGroup{{ID: 101, UserKind: endpoint.Standard.String(), Keyspaces: []uint32{20000}}}))
	calls := 0
	m.SetGCBarrierInvalidator(func(id uint32) {
		calls++
		m.metaLock.Lock(id)
		defer m.metaLock.Unlock(id)
		_, err := m.LoadKeyspaceByID(id)
		re.Error(err)
		// A group operation takes the group lock, detecting lock-order regression.
		_, err = m.kgm.GetKeyspaceGroups(101, 1)
		re.NoError(err)
	})
	base := m.kgm.store
	m.kgm.store = &errorKeyspaceGroupStorage{StorageEndpoint: m.store.(*endpoint.StorageEndpoint), failOnSaveID: 101}
	_, err := m.kgm.RemoveKeyspacesFromGroup(101, m, []uint32{20000})
	re.Error(err)
	re.Zero(calls)
	m.kgm.store = base
	_, err = m.kgm.RemoveKeyspacesFromGroup(101, m, []uint32{20000})
	re.NoError(err)
	re.Equal(1, calls)
}

// TestRemoveKeyspaceCleansCache verifies that RemoveKeyspace deletes the
// keyspace's entry from the in-memory cache, not just from the legacy
// keyspaceNameLookup/keyspaceStateLookup maps, so a fully removed keyspace
// does not leak a stale cache entry forever.
func (suite *keyspaceTestSuite) TestRemoveKeyspaceCleansCache() {
	re := suite.Require()
	meta := &keyspacepb.KeyspaceMeta{
		Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: 20000},
		Name:           "to-be-removed",
		State:          keyspacepb.KeyspaceState_TOMBSTONE,
		CreatedAt:      time.Now().Unix(),
		StateChangedAt: time.Now().Unix(),
	}
	re.NoError(suite.manager.saveNewKeyspace(meta))
	_, found := suite.manager.cache.getKeyspaceByID(meta.GetId())
	re.True(found)

	re.NoError(suite.manager.store.RunInTxn(suite.ctx, func(txn kv.Txn) error {
		return suite.manager.RemoveKeyspace(txn, meta.GetId())
	}))
	_, found = suite.manager.cache.getKeyspaceByID(meta.GetId())
	re.False(found)
}

// TestAssignGroupAndSaveKeyspace verifies that keyspace creation tolerates a
// stale pre-lock group check: if all meta-service groups are gone by the time
// the lock is held, the keyspace is created without an assignment instead of
// failing, while a present group is still assigned normally.
func TestAssignGroupAndSaveKeyspace(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	kgm := NewKeyspaceGroupManager(ctx, store, nil)

	// No groups available: assign=true (stale pre-check) must not fail creation.
	emptyMgm := NewMetaServiceGroupManager(store, map[string]string{}, nil)
	managerNoGroup := NewKeyspaceManager(ctx, store, nil, mockid.NewIDAllocator(), &mockConfig{}, kgm, emptyMgm)
	cfg := map[string]string{}
	ks := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 100}, Name: "ks-stale-precheck", Config: cfg}
	re.NoError(managerNoGroup.assignGroupAndSaveKeyspace(true, &cfg, ks))
	re.NotContains(ks.GetConfig(), MetaServiceGroupIDKey)
	loaded, err := managerNoGroup.LoadKeyspace("ks-stale-precheck")
	re.NoError(err)
	re.Empty(loaded.GetConfig()[MetaServiceGroupIDKey])

	// A present, enabled group is still assigned. Groups are disabled by
	// default, so it must be enabled before it is eligible for assignment.
	mgm := NewMetaServiceGroupManager(store, map[string]string{"g1": "addr1"}, nil)
	enabled := true
	re.NoError(mgm.PatchStatus(ctx, "g1", &MetaServiceGroupStatusPatch{Enabled: &enabled}))
	managerWithGroup := NewKeyspaceManager(ctx, store, nil, mockid.NewIDAllocator(), &mockConfig{}, kgm, mgm)
	cfg2 := map[string]string{}
	ks2 := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 101}, Name: "ks-with-group", Config: cfg2}
	re.NoError(managerWithGroup.assignGroupAndSaveKeyspace(true, &cfg2, ks2))
	re.Equal("g1", ks2.GetConfig()[MetaServiceGroupIDKey])

	// A group that exists but is disabled must not fail creation: the keyspace is
	// created without a meta-service group assignment instead.
	disabledMgm := NewMetaServiceGroupManager(store, map[string]string{"g2": "addr2"}, nil)
	managerDisabled := NewKeyspaceManager(ctx, store, nil, mockid.NewIDAllocator(), &mockConfig{}, kgm, disabledMgm)
	cfg3 := map[string]string{}
	ks3 := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 102}, Name: "ks-disabled-group", Config: cfg3}
	re.NoError(managerDisabled.assignGroupAndSaveKeyspace(true, &cfg3, ks3))
	re.NotContains(ks3.GetConfig(), MetaServiceGroupIDKey)
}

func (suite *keyspaceTestSuite) TestTombstoneKeyspaceUnassignsMetaServiceGroup() {
	re := suite.Require()
	manager := suite.manager
	groupID := "etcd-group-0"
	groupEndpoint := "etcd-group-0.tidb-serverless.cluster.svc.local"
	metaServiceGroupStore, ok := manager.store.(endpoint.MetaServiceGroupStorage)
	re.True(ok)
	// Start without any group so creation never auto-assigns: meta-service groups
	// are disabled by default, and this keeps the test independent of that.
	manager.mgm = NewMetaServiceGroupManager(metaServiceGroupStore, map[string]string{}, nil)
	manager.mgm.SetKeyspaceAssignmentCounter(manager.CountKeyspacesByMetaServiceGroup)

	created, err := manager.CreateKeyspace(&CreateKeyspaceRequest{
		Name:       "test_ks_msg",
		Config:     map[string]string{},
		CreateTime: time.Now().Unix(),
	})
	re.NoError(err)
	re.NotContains(created.GetConfig(), MetaServiceGroupIDKey)

	// Make the group available and assign the keyspace to it explicitly, mirroring
	// what a meta-service-group-enabled cluster persists.
	assignKeyspaceToGroup := func(id uint32) {
		re.NoError(manager.store.RunInTxn(suite.ctx, func(txn kv.Txn) error {
			meta, err := manager.store.LoadKeyspaceMeta(txn, id)
			if err != nil {
				return err
			}
			if meta.Config == nil {
				meta.Config = map[string]string{}
			}
			meta.Config[MetaServiceGroupIDKey] = groupID
			if err := manager.store.SaveKeyspaceMeta(txn, meta); err != nil {
				return err
			}
			return manager.mgm.updateAssignmentTxn(txn, "", groupID)
		}))
	}
	manager.mgm.updateGroups(map[string]string{groupID: groupEndpoint})
	assignKeyspaceToGroup(created.GetId())

	counts, err := manager.mgm.GetAssignmentCounts(suite.ctx)
	re.NoError(err)
	re.Equal(1, counts[groupID])

	_, err = manager.UpdateKeyspaceState(created.GetName(), keyspacepb.KeyspaceState_DISABLED, time.Now().Unix())
	re.NoError(err)
	_, err = manager.UpdateKeyspaceState(created.GetName(), keyspacepb.KeyspaceState_ARCHIVED, time.Now().Unix())
	re.NoError(err)
	updated, err := manager.UpdateKeyspaceState(created.GetName(), keyspacepb.KeyspaceState_TOMBSTONE, time.Now().Unix())
	re.NoError(err)
	re.NotContains(updated.GetConfig(), MetaServiceGroupIDKey)

	loaded, err := manager.LoadKeyspace(created.GetName())
	re.NoError(err)
	re.NotContains(loaded.GetConfig(), MetaServiceGroupIDKey)
	counts, err = manager.mgm.GetAssignmentCounts(suite.ctx)
	re.NoError(err)
	re.Equal(0, counts[groupID])

	// A keyspace tombstoned before this cleanup existed still carries the group
	// binding and an inflated counter. Re-applying the TOMBSTONE state (a
	// same-state update) must repair it rather than being skipped.
	assignKeyspaceToGroup(updated.GetId())
	counts, err = manager.mgm.GetAssignmentCounts(suite.ctx)
	re.NoError(err)
	re.Equal(1, counts[groupID])
	repaired, err := manager.UpdateKeyspaceState(created.GetName(), keyspacepb.KeyspaceState_TOMBSTONE, time.Now().Unix())
	re.NoError(err)
	re.NotContains(repaired.GetConfig(), MetaServiceGroupIDKey)
	counts, err = manager.mgm.GetAssignmentCounts(suite.ctx)
	re.NoError(err)
	re.Equal(0, counts[groupID])

	// Removing the already-tombstoned keyspace must not decrement the counter
	// again: the group binding was cleared and persisted during the tombstone
	// transition, so unassignment is a no-op and the count stays at zero.
	re.NoError(manager.store.RunInTxn(suite.ctx, func(txn kv.Txn) error {
		return manager.RemoveKeyspace(txn, updated.GetId())
	}))
	counts, err = manager.mgm.GetAssignmentCounts(suite.ctx)
	re.NoError(err)
	re.Equal(0, counts[groupID])
}

type creationTestCluster struct {
	core.ClusterInformer
	basic   *pdcore.BasicCluster
	labeler *labeler.RegionLabeler
	pause   func()
}

func (*creationTestCluster) GetSharedConfig() sc.SharedConfigProvider { return nil }

func (c *creationTestCluster) GetBasicCluster() *pdcore.BasicCluster { return c.basic }

func (c *creationTestCluster) GetRegionLabeler() *labeler.RegionLabeler {
	if c.pause != nil {
		c.pause()
	}
	return c.labeler
}

// recordingTxn records the keys staged by the real storage transaction.
type recordingTxn struct {
	kv.Txn
	keys []string
}

func (txn *recordingTxn) Save(key, value string) error {
	txn.keys = append(txn.keys, key)
	return txn.Txn.Save(key, value)
}

type recordingKeyspaceStorage struct {
	endpoint.KeyspaceStorage
	commits [][]string
}

func (store *recordingKeyspaceStorage) RunInTxn(ctx context.Context, f func(kv.Txn) error) error {
	var txn *recordingTxn
	err := store.KeyspaceStorage.RunInTxn(ctx, func(inner kv.Txn) error {
		txn = &recordingTxn{Txn: inner}
		return f(txn)
	})
	if err == nil && len(txn.keys) > 0 {
		store.commits = append(store.commits, txn.keys)
	}
	return err
}

func TestCreateKeyspaceAtomicAssignment(t *testing.T) {
	store := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	kgm := NewKeyspaceGroupManager(t.Context(), store, nil)
	require.NoError(t, kgm.Bootstrap(t.Context()))
	const groupID = constant.DefaultKeyspaceGroupID
	allocator := mockid.NewIDAllocator()

	for i, tc := range []struct {
		name       string
		explicitID bool
		failAssign bool
		waitSplit  bool
	}{
		{name: "allocated-id"},
		{name: "explicit-id", explicitID: true},
		{name: "failed-allocated-id", failAssign: true},
		{name: "failed-explicit-id", explicitID: true, failAssign: true},
		{name: "fail-wait-auto", failAssign: true, waitSplit: true},
		{name: "fail-wait-id", explicitID: true, failAssign: true, waitSplit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re, ctx := require.New(t), t.Context()
			regionLabeler, err := labeler.NewRegionLabeler(ctx, store, time.Hour)
			re.NoError(err)
			cluster := &creationTestCluster{basic: pdcore.NewBasicCluster(), labeler: regionLabeler}
			recorded := &recordingKeyspaceStorage{KeyspaceStorage: store}
			cfg := &mockConfig{
				WaitRegionSplit:          tc.waitSplit,
				WaitRegionSplitTimeout:   typeutil.NewDuration(10 * time.Second),
				CheckRegionSplitInterval: typeutil.NewDuration(time.Millisecond),
			}
			manager := NewKeyspaceManager(ctx, recorded, cluster, allocator, cfg, kgm, nil)
			id := uint32(100 + i)
			started, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			cluster.pause = func() {
				close(started)
				<-resume
			}
			var created *keyspacepb.KeyspaceMeta
			var createErr error
			go func() {
				defer close(done)
				if tc.explicitID {
					created, createErr = manager.CreateKeyspaceByID(&CreateKeyspaceByIDRequest{ID: &id, Name: tc.name})
				} else {
					created, createErr = manager.CreateKeyspace(&CreateKeyspaceRequest{Name: tc.name})
				}
			}()
			defer func() { release(); <-done }()
			select {
			case <-started:
			case <-done:
				t.Fatalf("creation returned before region split: %v", createErr)
			case <-time.After(5 * time.Second):
				t.Fatal("creation did not reach region split")
			}

			pending, err := manager.LoadKeyspace(tc.name)
			re.NoError(err)
			keyspaceID := pending.GetId()
			re.Equal(keyspacepb.KeyspaceState_DISABLED, pending.GetState())
			_, err = manager.UpdateKeyspaceState(tc.name, keyspacepb.KeyspaceState_ENABLED, 123)
			re.ErrorContains(err, "keyspace creation is in progress")
			_, err = manager.UpdateKeyspaceStateByID(keyspaceID, keyspacepb.KeyspaceState_ENABLED, 123)
			re.ErrorContains(err, "keyspace creation is in progress")
			_, err = manager.UpdateKeyspaceConfig(tc.name, []*Mutation{{Op: OpPut, Key: testConfig1, Value: "value"}})
			re.ErrorContains(err, "keyspace creation is in progress")

			var group *endpoint.KeyspaceGroup
			re.NoError(store.RunInTxn(ctx, func(txn kv.Txn) (err error) {
				group, err = store.LoadKeyspaceGroup(txn, groupID)
				return err
			}))
			re.NotContains(group.Keyspaces, keyspaceID)
			if tc.failAssign {
				splitting := *group
				splitting.SplitState = &endpoint.SplitState{}
				re.NoError(store.RunInTxn(ctx, func(txn kv.Txn) error { return store.SaveKeyspaceGroup(txn, &splitting) }))
				defer func() {
					re.NoError(store.RunInTxn(t.Context(), func(txn kv.Txn) error { return store.SaveKeyspaceGroup(txn, group) }))
				}()
			}

			release()
			ruleID := getRegionLabelID(keyspaceID)
			rulePath := keypath.RegionLabelKeyPath(ruleID)
			if tc.waitSplit {
				// Observe the stored rule before making the region boundaries available.
				re.Eventually(func() bool {
					storedRule, err := store.Load(rulePath)
					return err == nil && storedRule != ""
				}, 5*time.Second, time.Millisecond)
				bound := MakeRegionBound(keyspaceID)
				cluster.basic.PutRegion(pdcore.NewRegionInfo(&metapb.Region{
					Id: 1, StartKey: bound.TxnLeftBound, EndKey: bound.TxnRightBound,
				}, nil))
				cluster.basic.PutRegion(pdcore.NewRegionInfo(&metapb.Region{
					Id: 2, StartKey: bound.TxnRightBound,
				}, nil))
			}
			<-done
			meta, err := store.LoadKeyspaceMeta(store, keyspaceID)
			re.NoError(err)
			rule := regionLabeler.GetLabelRule(ruleID)
			persisted, err := store.LoadKeyspaceGroup(store, groupID)
			re.NoError(err)
			if tc.failAssign {
				re.ErrorIs(createErr, errs.ErrKeyspaceGroupInSplit)
				re.Nil(meta)
				storedRule, err := store.Load(rulePath)
				re.NoError(err)
				re.Empty(storedRule)
				re.Nil(rule)
				re.NotContains(persisted.Keyspaces, keyspaceID)
				_, err = manager.LoadKeyspace(tc.name)
				re.ErrorIs(err, errs.ErrKeyspaceNotFound)
				return
			}
			re.NoError(createErr)
			re.Equal(keyspacepb.KeyspaceState_ENABLED, created.GetState())
			re.Equal(keyspacepb.KeyspaceState_ENABLED, meta.GetState())
			re.NotContains(meta.GetConfig(), testConfig1)
			re.NotNil(rule)
			re.Contains(persisted.Keyspaces, keyspaceID)
			re.Equal([][]string{
				{keypath.KeyspaceIDPath(tc.name), keypath.KeyspaceMetaPath(keyspaceID)},
				{keypath.KeyspaceMetaPath(keyspaceID), keypath.KeyspaceGroupIDPath(groupID)},
			}, recorded.commits)
			_, err = manager.UpdateKeyspaceStateByID(keyspaceID, keyspacepb.KeyspaceState_DISABLED, 124)
			re.NoError(err)
		})
	}
}

func TestLoadKeyspaceByIDWithRevision(t *testing.T) {
	re := require.New(t)
	ctx := context.Background()
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	store := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil)
	groups := NewMetaServiceGroupManager(store, map[string]string{"group1": "http://127.0.0.1:2379"}, nil)
	defer func() { re.NoError(groups.Close()) }()
	manager := &Manager{ctx: ctx, store: store, mgm: groups}
	meta := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 1}, Name: "revision-keyspace", Config: map[string]string{MetaServiceGroupIDKey: "group1"}}
	re.NoError(store.RunInTxn(ctx, func(txn kv.Txn) error { return store.SaveKeyspaceMeta(txn, meta) }))
	stored, err := client.Get(ctx, keypath.KeyspaceMetaPath(1))
	re.NoError(err)
	loaded, revision, err := manager.LoadKeyspaceByIDWithRevision(ctx, 1)
	re.NoError(err)
	re.Equal(meta.GetId(), loaded.GetId())
	re.Equal(meta.Name, loaded.Name)
	re.Equal("group1", loaded.Config[MetaServiceGroupIDKey])
	re.Equal("http://127.0.0.1:2379", loaded.Config[MetaServiceGroupAddressesKey])
	re.Equal(stored.Kvs[0].ModRevision, revision)
	loaded, _, err = manager.LoadKeyspaceByIDWithRevision(ctx, 2)
	re.ErrorIs(err, errs.ErrKeyspaceNotFound)
	re.Nil(loaded)
}

type revisionedKeyspaceStorage struct {
	endpoint.KeyspaceStorage
	load func(context.Context, uint32) (*keyspacepb.KeyspaceMeta, int64, error)
}

func (s *revisionedKeyspaceStorage) LoadKeyspaceMetaWithRevision(ctx context.Context, id uint32) (*keyspacepb.KeyspaceMeta, int64, error) {
	return s.load(ctx, id)
}

func TestLoadKeyspaceByIDWithRevisionCancellation(t *testing.T) {
	for _, tc := range []struct {
		name          string
		cancelManager bool
		cancelBefore  bool
	}{
		{name: "caller-before", cancelBefore: true},
		{name: "manager-before", cancelManager: true, cancelBefore: true},
		{name: "caller-in-flight"},
		{name: "manager-in-flight", cancelManager: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			callerCtx, cancelCaller := context.WithCancel(context.Background())
			managerCtx, cancelManager := context.WithCancel(context.Background())
			cancel := cancelCaller
			if tc.cancelManager {
				cancel = cancelManager
			}
			if tc.cancelBefore {
				cancel()
			}
			started := make(chan error, 1)
			abort := make(chan struct{})
			manager := &Manager{
				ctx: managerCtx,
				store: &revisionedKeyspaceStorage{load: func(ctx context.Context, _ uint32) (*keyspacepb.KeyspaceMeta, int64, error) {
					started <- ctx.Err()
					select {
					case <-ctx.Done():
						return nil, 0, ctx.Err()
					case <-abort:
						return nil, 0, context.DeadlineExceeded
					}
				}},
			}
			var (
				loaded   *keyspacepb.KeyspaceMeta
				revision int64
				err      error
			)
			done := make(chan struct{})
			go func() {
				loaded, revision, err = manager.LoadKeyspaceByIDWithRevision(callerCtx, 1)
				close(done)
			}()
			t.Cleanup(func() {
				cancelCaller()
				cancelManager()
				close(abort)
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("metadata lookup did not stop during cleanup")
				}
			})
			select {
			case errAtEntry := <-started:
				if tc.cancelBefore {
					re.ErrorIs(errAtEntry, context.Canceled)
				} else {
					re.NoError(errAtEntry)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("metadata lookup did not reach storage")
			}
			cancel()
			select {
			case <-done:
				re.ErrorIs(err, context.Canceled)
				re.Nil(loaded)
				re.Zero(revision)
			case <-time.After(5 * time.Second):
				t.Fatal("metadata lookup did not stop after cancellation")
			}
		})
	}
}

func TestLoadKeyspaceByIDWithRevisionContextCleanup(t *testing.T) {
	meta := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 1}, Name: "revision-keyspace"}
	for _, tc := range []struct {
		name       string
		meta       *keyspacepb.KeyspaceMeta
		storageErr error
		wantErr    error
	}{
		{name: "success", meta: meta},
		{name: "storage-error", storageErr: context.DeadlineExceeded, wantErr: context.DeadlineExceeded},
		{name: "not-found", wantErr: errs.ErrKeyspaceNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			type valueKey struct{}
			deadline := time.Now().Add(time.Minute)
			callerCtx, cancelCaller := context.WithDeadline(context.WithValue(context.Background(), valueKey{}, "caller-value"), deadline)
			defer cancelCaller()
			managerCtx, cancelManager := context.WithCancel(context.Background())
			defer cancelManager()
			var loadCtx context.Context
			manager := &Manager{
				ctx: managerCtx,
				store: &revisionedKeyspaceStorage{load: func(ctx context.Context, _ uint32) (*keyspacepb.KeyspaceMeta, int64, error) {
					loadCtx = ctx
					return tc.meta, 42, tc.storageErr
				}},
			}
			loaded, revision, err := manager.LoadKeyspaceByIDWithRevision(callerCtx, 1)
			if tc.wantErr != nil {
				re.ErrorIs(err, tc.wantErr)
				re.Nil(loaded)
				re.Zero(revision)
			} else {
				re.NoError(err)
				re.Equal(meta, loaded)
				re.Equal(int64(42), revision)
			}
			re.NotNil(loadCtx)
			re.Equal("caller-value", loadCtx.Value(valueKey{}))
			loadDeadline, ok := loadCtx.Deadline()
			re.True(ok)
			re.Equal(deadline, loadDeadline)
			re.ErrorIs(loadCtx.Err(), context.Canceled)
			re.NoError(callerCtx.Err())
			re.NoError(managerCtx.Err())
		})
	}
}
