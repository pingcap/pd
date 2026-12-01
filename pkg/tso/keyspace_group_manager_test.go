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

package tso

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/mcs/discovery"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/syncutil"
	"github.com/tikv/pd/pkg/utils/tempurl"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

type keyspaceGroupManagerTestSuite struct {
	suite.Suite
	ctx              context.Context
	cancel           context.CancelFunc
	backendEndpoints string
	etcdClient       *clientv3.Client
	clean            func()
	cfg              *TestServiceConfig
}

func TestKeyspaceGroupManagerTestSuite(t *testing.T) {
	suite.Run(t, new(keyspaceGroupManagerTestSuite))
}

func TestKeyspaceGroupPrimaryElectionPurposeIncludesGroupID(t *testing.T) {
	re := require.New(t)

	re.Equal("keyspace group primary election 00000", keyspaceGroupPrimaryElectionPurpose(0))
	re.Equal("keyspace group primary election 00012", keyspaceGroupPrimaryElectionPurpose(12))
	re.Equal("keyspace group primary election 12345", keyspaceGroupPrimaryElectionPurpose(12345))
}

func TestDeletedGroupCleanerPreservesTimestamp(t *testing.T) {
	re := require.New(t)
	const cleaner = "github.com/tikv/pd/pkg/tso/fastDeletedGroupCleaner"
	re.NoError(failpoint.Enable(cleaner, "return(true)"))
	t.Cleanup(func() { re.NoError(failpoint.Disable(cleaner)) })

	ctx, cancel := context.WithCancel(t.Context())
	manager := &KeyspaceGroupManager{ctx: ctx, storage: endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)}
	defer func() {
		cancel()
		manager.wg.Wait()
	}()
	manager.initialize()
	const groupID uint32 = 1
	window := time.Now().Add(time.Hour)
	re.NoError(manager.storage.Save(keypath.TimestampPath(groupID), string(typeutil.Uint64ToBytes(uint64(window.UnixNano())))))
	manager.deletedGroups[groupID] = struct{}{}
	manager.requestedGroups[groupID] = struct{}{}

	manager.wg.Add(1)
	go manager.deletedGroupCleaner()

	re.Eventually(func() bool {
		return manager.getDeletedGroupNum() == 0
	}, 5*time.Second, 10*time.Millisecond)
	manager.RLock()
	_, requested := manager.requestedGroups[groupID]
	manager.RUnlock()
	re.False(requested)
	persisted, err := manager.storage.LoadTimestamp(groupID)
	re.NoError(err)
	re.Equal(window.UnixNano(), persisted.UnixNano())
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestFinishSplitKeyspaceGroupDoesNotBlockStateReads(t *testing.T) {
	re := require.New(t)

	const (
		groupID    = uint32(1)
		keyspaceID = uint32(100)
	)
	splitGroup := &endpoint.KeyspaceGroup{
		ID:                  groupID,
		Keyspaces:           []uint32{keyspaceID},
		KeyspaceLookupTable: map[uint32]struct{}{keyspaceID: {}},
		SplitState: &endpoint.SplitState{
			SplitSource: constant.DefaultKeyspaceGroupID,
		},
	}
	newerSplitGroup := *splitGroup
	newerSplitGroup.SplitState = &endpoint.SplitState{SplitSource: groupID + 1}

	var kgm *KeyspaceGroupManager
	requests := 0
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			requests++
			re.Equal(http.MethodDelete, req.Method)
			re.Equal("/pd/api/v2/tso/keyspace-groups/1/split", req.URL.Path)

			re.True(kgm.TryRLock(), "state lock should remain available while the finish request is in flight")
			kgm.RUnlock()
			_, _, currentGroupID, _, err := kgm.FindGroupByKeyspaceID(req.Context(), keyspaceID)
			re.NoError(err)
			re.Equal(groupID, currentGroupID)

			kgm.Lock()
			kgm.kgs[groupID] = &newerSplitGroup
			kgm.Unlock()
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		}),
	}

	ctx := t.Context()
	kgm = &KeyspaceGroupManager{
		ctx:        ctx,
		httpClient: client,
		cfg: &TestServiceConfig{
			BackendEndpoints: "http://backend.test",
		},
		metrics: newKeyspaceGroupMetrics(),
	}
	kgm.initialize()
	kgm.kgs[groupID] = splitGroup
	kgm.allocators[groupID].Store(&Allocator{})
	kgm.keyspaceLookupTable[keyspaceID] = groupID

	re.NoError(kgm.finishSplitKeyspaceGroup(groupID, splitGroup))

	kgm.RLock()
	currentGroup := kgm.kgs[groupID]
	kgm.RUnlock()
	re.Same(&newerSplitGroup, currentGroup)
	re.Equal(groupID+1, currentGroup.SplitSource())
	re.NoError(kgm.finishSplitKeyspaceGroup(groupID, splitGroup))
	re.Equal(1, requests)
}

func (suite *keyspaceGroupManagerTestSuite) SetupSuite() {
	t := suite.T()
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	servers, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	suite.backendEndpoints, suite.etcdClient, suite.clean = servers[0].Config().ListenClientUrls[0].String(), client, clean
	suite.cfg = suite.createConfig()
}

func (suite *keyspaceGroupManagerTestSuite) TearDownSuite() {
	suite.clean()
	suite.cancel()
}

func (suite *keyspaceGroupManagerTestSuite) createConfig() *TestServiceConfig {
	addr := tempurl.Alloc()
	return &TestServiceConfig{
		Name:                      "tso-test-name-default",
		BackendEndpoints:          suite.backendEndpoints,
		ListenAddr:                addr,
		AdvertiseListenAddr:       addr,
		LeaderLease:               mcs.DefaultLease,
		TSOUpdatePhysicalInterval: 50 * time.Millisecond,
		TSOSaveInterval:           time.Duration(mcs.DefaultLease) * time.Second,
		MaxResetTSGap:             time.Hour * 24,
		TLSConfig:                 nil,
	}
}

func (suite *keyspaceGroupManagerTestSuite) TestDeletedGroupCleanup() {
	re := suite.Require()
	const cleaner = "github.com/tikv/pd/pkg/tso/fastDeletedGroupCleaner"
	re.NoError(failpoint.Enable(cleaner, "return(true)"))
	suite.T().Cleanup(func() { re.NoError(failpoint.Disable(cleaner)) })

	// Start with the empty keyspace group assignment.
	mgr := suite.newUniqueKeyspaceGroupManager(0)
	re.NotNil(mgr)
	defer mgr.Close()
	err := mgr.Initialize()
	re.NoError(err)

	svcAddr := mgr.tsoServiceID.ServiceAddr

	// Add keyspace group 1.
	suite.applyEtcdEvents(re, []*etcdEvent{generateKeyspaceGroupPutEvent(1, []uint32{1}, []string{svcAddr})})
	// Check if the TSO key is created.
	var savedWindow time.Time
	testutil.Eventually(re, func() bool {
		ts, err := mgr.storage.LoadTimestamp(1)
		re.NoError(err)
		savedWindow = ts
		return ts != typeutil.ZeroTime
	})
	// Delete keyspace group 1.
	suite.applyEtcdEvents(re, []*etcdEvent{generateKeyspaceGroupDeleteEvent(1)})
	// Wait for the local allocator and cleanup work to finish.
	testutil.Eventually(re, func() bool {
		mgr.RLock()
		defer mgr.RUnlock()
		_, pending := mgr.deletedGroups[1]
		return mgr.kgs[1] == nil && mgr.allocators[1].Load() == nil && !pending
	})
	currentWindow, err := mgr.storage.LoadTimestamp(1)
	re.NoError(err)
	re.False(currentWindow.Before(savedWindow))
	// Try to delete the default keyspace group.
	suite.applyEtcdEvents(re, []*etcdEvent{generateKeyspaceGroupDeleteEvent(constant.DefaultKeyspaceGroupID)})
	// Default keyspace group should NOT be deleted.
	mgr.RLock()
	re.NotNil(mgr.allocators[constant.DefaultKeyspaceGroupID].Load())
	re.NotNil(mgr.kgs[constant.DefaultKeyspaceGroupID])
	re.NotContains(mgr.deletedGroups, constant.DefaultKeyspaceGroupID)
	mgr.RUnlock()
	// Default keyspace group TSO key should NOT be deleted.
	ts, err := mgr.storage.LoadTimestamp(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.NotEmpty(ts)
}

// TestNewKeyspaceGroupManager tests the initialization of KeyspaceGroupManager.
// It should initialize the TSO allocator with the desired configurations and parameters.
func (suite *keyspaceGroupManagerTestSuite) TestNewKeyspaceGroupManager() {
	re := suite.Require()

	tsoServiceID := &discovery.ServiceRegistryEntry{ServiceAddr: suite.cfg.AdvertiseListenAddr}
	keypath.SetClusterID(rand.Uint64())
	electionNamePrefix := "tso-server-" + strconv.FormatUint(keypath.ClusterID(), 10)

	kgm := NewKeyspaceGroupManager(suite.ctx, tsoServiceID, suite.etcdClient,
		nil, electionNamePrefix, suite.cfg)
	defer kgm.Close()
	re.NoError(kgm.Initialize())

	re.Equal(tsoServiceID, kgm.tsoServiceID)
	re.Equal(suite.etcdClient, kgm.etcdClient)
	re.Equal(electionNamePrefix, kgm.electionNamePrefix)
	re.Equal(suite.cfg, kgm.cfg)

	allocator, err := kgm.GetAllocator(constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.Equal(constant.DefaultKeyspaceGroupID, allocator.keyspaceGroupID)
	re.Equal(mcs.DefaultLease, allocator.cfg.GetLease())
	re.Equal(time.Hour*24, allocator.cfg.GetMaxResetTSGap())
	re.Equal(time.Duration(mcs.DefaultLease)*time.Second, allocator.cfg.GetTSOSaveInterval())
	re.Equal(time.Duration(50)*time.Millisecond, allocator.cfg.GetTSOUpdatePhysicalInterval())
}

// TestLoadKeyspaceGroupsAssignment tests the loading of the keyspace group assignment.
func (suite *keyspaceGroupManagerTestSuite) TestLoadKeyspaceGroupsAssignment() {
	re := suite.Require()
	maxCountInUse := 512
	// Test loading of empty keyspace group assignment.
	suite.runTestLoadKeyspaceGroupsAssignment(re, 0, 0, 100)
	// Test loading of single keyspace group assignment.
	suite.runTestLoadKeyspaceGroupsAssignment(re, 1, 0, 100)
	// Test loading of multiple keyspace group assignment.
	suite.runTestLoadKeyspaceGroupsAssignment(re, 3, 0, 100)
	suite.runTestLoadKeyspaceGroupsAssignment(re, maxCountInUse-1, 0, 10)
	suite.runTestLoadKeyspaceGroupsAssignment(re, maxCountInUse, 0, 10)
	// Test loading of the keyspace group assignment which exceeds the maximum keyspace group count.
	// In this case, the manager should only load/serve the first MaxKeyspaceGroupCountInUse keyspace
	// groups and ignore the rest.
	suite.runTestLoadKeyspaceGroupsAssignment(re, maxCountInUse+1, 0, 10)
}

func (suite *keyspaceGroupManagerTestSuite) TestInitialLoadSetsModRevision() {
	re := suite.Require()
	mgr := suite.newUniqueKeyspaceGroupManager(1)
	defer mgr.Close()

	const (
		groupID    = uint32(1)
		keyspaceID = uint32(101)
	)
	re.NoError(addKeyspaceGroupAssignment(
		suite.ctx,
		suite.etcdClient,
		groupID,
		[]string{mgr.tsoServiceID.ServiceAddr},
		[]int{mcs.DefaultKeyspaceGroupReplicaPriority},
		[]uint32{keyspaceID},
	))
	resp, err := suite.etcdClient.Get(suite.ctx, keypath.KeyspaceGroupIDPath(groupID))
	re.NoError(err)
	re.Len(resp.Kvs, 1)

	re.NoError(mgr.Initialize())
	_, _, loadedGroupID, loadedRevision, err := mgr.FindGroupByKeyspaceID(suite.ctx, keyspaceID)
	re.NoError(err)
	re.Equal(groupID, loadedGroupID)
	re.Equal(uint64(resp.Kvs[0].ModRevision), loadedRevision)
}

// TestLoadWithDifferentBatchSize tests the loading of the keyspace group assignment with the different batch size.
func (suite *keyspaceGroupManagerTestSuite) TestLoadWithDifferentBatchSize() {
	re := suite.Require()

	batchSize := int64(17)
	maxCount := uint32(1024)
	params := []struct {
		batchSize             int64
		count                 int
		probabilityAssignToMe int // percentage of assigning keyspace groups to this host/pod
	}{
		{batchSize: 1, count: 1, probabilityAssignToMe: 100},
		{batchSize: 2, count: int(maxCount / 10), probabilityAssignToMe: 100},
		{batchSize: 7, count: int(maxCount / 10), probabilityAssignToMe: 100},
		{batchSize: batchSize, count: int(batchSize), probabilityAssignToMe: 50},
		{batchSize: int64(maxCount / 13), count: int(maxCount / 13), probabilityAssignToMe: 50},
		{batchSize: int64(maxCount), count: int(maxCount / 13), probabilityAssignToMe: 10},
	}

	for _, param := range params {
		suite.runTestLoadKeyspaceGroupsAssignment(re, param.count-1, param.batchSize, param.probabilityAssignToMe)
		suite.runTestLoadKeyspaceGroupsAssignment(re, param.count, param.batchSize, param.probabilityAssignToMe)
		suite.runTestLoadKeyspaceGroupsAssignment(re, param.count+1, param.batchSize, param.probabilityAssignToMe)
	}
}

// TestLoadKeyspaceGroupsSucceedWithTempFailures tests the initialization should succeed when there are temporary
// failures during loading the initial keyspace group assignment from etcd.
func (suite *keyspaceGroupManagerTestSuite) TestLoadKeyspaceGroupsSucceedWithTempFailures() {
	re := suite.Require()

	mgr := suite.newUniqueKeyspaceGroupManager(1)
	re.NotNil(mgr)
	defer mgr.Close()

	err := addKeyspaceGroupAssignment(
		suite.ctx, suite.etcdClient, uint32(0),
		[]string{mgr.tsoServiceID.ServiceAddr}, []int{0}, []uint32{0})
	re.NoError(err)

	// Set the max retry times to 3 and inject the loadTemporaryFail to return 2 to let
	// loading from etcd fail 2 times but the whole initialization still succeeds.
	mgr.loadFromEtcdMaxRetryTimes = 3
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/utils/etcdutil/loadTemporaryFail", "return(2)"))
	err = mgr.Initialize()
	re.NoError(err)
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/utils/etcdutil/loadTemporaryFail"))
}

// TestLoadKeyspaceGroupsFailed tests the initialization should fail when there are too many failures
// during loading the initial keyspace group assignment from etcd.
func (suite *keyspaceGroupManagerTestSuite) TestLoadKeyspaceGroupsFailed() {
	re := suite.Require()

	mgr := suite.newUniqueKeyspaceGroupManager(1)
	re.NotNil(mgr)
	defer mgr.Close()

	err := addKeyspaceGroupAssignment(
		suite.ctx, suite.etcdClient, uint32(0),
		[]string{mgr.tsoServiceID.ServiceAddr}, []int{0}, []uint32{0})
	re.NoError(err)

	// Set the max retry times to 3 and inject the loadTemporaryFail to return 3 to let
	// loading from etcd fail 3 times which should cause the whole initialization to fail.
	mgr.loadFromEtcdMaxRetryTimes = 3
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/utils/etcdutil/loadTemporaryFail", "return(3)"))
	err = mgr.Initialize()
	re.Error(err)
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/utils/etcdutil/loadTemporaryFail"))
}

// TestWatchAndDynamicallyApplyChanges tests the keyspace group manager watch and dynamically apply
// keyspace groups' membership/distribution meta changes.
func (suite *keyspaceGroupManagerTestSuite) TestWatchAndDynamicallyApplyChanges() {
	re := suite.Require()

	// Start with the empty keyspace group assignment.
	mgr := suite.newUniqueKeyspaceGroupManager(0)
	re.NotNil(mgr)
	defer mgr.Close()
	err := mgr.Initialize()
	re.NoError(err)

	svcAddr := mgr.tsoServiceID.ServiceAddr

	// Initialize PUT/DELETE events
	events := []*etcdEvent{}
	// Assign keyspace group 0 to this host/pod/keyspace-group-manager.
	// final result: assigned [0], loaded [0]
	events = append(events, generateKeyspaceGroupPutEvent(0, []uint32{0}, []string{svcAddr}))
	// Assign keyspace group 1 to this host/pod/keyspace-group-manager.
	// final result: assigned [0,1], loaded [0,1]
	events = append(events, generateKeyspaceGroupPutEvent(1, []uint32{1}, []string{"unknown", svcAddr}))
	// Assign keyspace group 2 to other host/pod/keyspace-group-manager.
	// final result: assigned [0,1], loaded [0,1,2]
	events = append(events, generateKeyspaceGroupPutEvent(2, []uint32{2}, []string{"unknown"}))
	// Assign keyspace group 3 to this host/pod/keyspace-group-manager.
	// final result: assigned [0,1,3], loaded [0,1,2,3]
	events = append(events, generateKeyspaceGroupPutEvent(3, []uint32{3}, []string{svcAddr}))
	// Delete keyspace group 0. Every tso node/pod now should initialize keyspace group 0.
	// final result: assigned [0,1,3], loaded [0,1,2,3]
	events = append(events, generateKeyspaceGroupDeleteEvent(0))
	// Put keyspace group 4 which doesn't belong to anyone.
	// final result: assigned [0,1,3], loaded [0,1,2,3,4]
	events = append(events, generateKeyspaceGroupPutEvent(4, []uint32{4}, []string{}))
	// Put keyspace group 5 which doesn't belong to anyone.
	// final result: assigned [0,1,3], loaded [0,1,2,3,4,5]
	events = append(events, generateKeyspaceGroupPutEvent(5, []uint32{5}, []string{}))
	// Assign keyspace group 2 to this host/pod/keyspace-group-manager.
	// final result: assigned [0,1,2,3], loaded [0,1,2,3,4,5]
	events = append(events, generateKeyspaceGroupPutEvent(2, []uint32{2}, []string{svcAddr}))
	// Reassign keyspace group 3 to no one.
	// final result: assigned [0,1,2], loaded [0,1,2,3,4,5]
	events = append(events, generateKeyspaceGroupPutEvent(3, []uint32{3}, []string{}))
	// Reassign keyspace group 4 to this host/pod/keyspace-group-manager.
	// final result: assigned [0,1,2,4], loaded [0,1,2,3,4,5]
	events = append(events, generateKeyspaceGroupPutEvent(4, []uint32{4}, []string{svcAddr}))
	// Delete keyspace group 2.
	// final result: assigned [0,1,4], loaded [0,1,3,4,5]
	events = append(events, generateKeyspaceGroupDeleteEvent(2))

	// Apply the keyspace group assignment change events to etcd.
	suite.applyEtcdEvents(re, events)

	// Verify the keyspace groups assigned.
	// Eventually, this keyspace groups manager is expected to serve the following keyspace groups.
	expectedAssignedGroups := []uint32{0, 1, 4}
	testutil.Eventually(re, func() bool {
		assignedGroups := collectAssignedKeyspaceGroupIDs(re, mgr)
		return reflect.DeepEqual(expectedAssignedGroups, assignedGroups)
	})

	// Verify the keyspace groups loaded.
	// Eventually, this keyspace groups manager is expected to load the following keyspace groups
	// in which keyspace group 3, 5 aren't served by this tso node/pod.
	expectedLoadedGroups := []uint32{0, 1, 3, 4, 5}
	testutil.Eventually(re, func() bool {
		loadedGroups := collectAllLoadedKeyspaceGroupIDs(mgr)
		return reflect.DeepEqual(expectedLoadedGroups, loadedGroups)
	})
}

// TestDefaultKeyspaceGroup tests the initialization logic of the default keyspace group.
// If the default keyspace group isn't configured in the etcd, every tso node/pod should initialize
// it and join the election for the primary of this group.
// If the default keyspace group is configured in the etcd, the tso nodes/pods which are assigned with
// this group will initialize it and join the election for the primary of this group.
func (suite *keyspaceGroupManagerTestSuite) TestInitDefaultKeyspaceGroup() {
	re := suite.Require()

	var (
		expectedGroupIDs []uint32
		event            *etcdEvent
	)

	// Start with the empty keyspace group assignment.
	mgr := suite.newUniqueKeyspaceGroupManager(0)
	defer mgr.Close()
	err := mgr.Initialize()
	re.NoError(err)

	svcAddr := mgr.tsoServiceID.ServiceAddr

	expectedGroupIDs = []uint32{0}
	assignedGroupIDs := collectAssignedKeyspaceGroupIDs(re, mgr)
	re.Equal(expectedGroupIDs, assignedGroupIDs)
	bootstrapAllocator, bootstrapGroup := mgr.getKeyspaceGroupMeta(0)
	re.NotNil(bootstrapAllocator)
	re.Zero(bootstrapGroup.CreateRevision)

	// Persisting the default group keeps the bootstrap allocator.
	event = generateKeyspaceGroupPutEvent(0, []uint32{0}, []string{svcAddr})
	re.NoError(putKeyspaceGroupToEtcd(suite.ctx, suite.etcdClient, event.ksg))
	testutil.Eventually(re, func() bool {
		allocator, group := mgr.getKeyspaceGroupMeta(0)
		return allocator == bootstrapAllocator && group.CreateRevision > 0
	})

	// Config keyspace group 0 in the storage but assigned to no one.
	// final result: []
	expectedGroupIDs = []uint32{}
	event = generateKeyspaceGroupPutEvent(0, []uint32{0}, []string{"unknown"})
	err = putKeyspaceGroupToEtcd(suite.ctx, suite.etcdClient, event.ksg)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		assignedGroupIDs := collectAssignedKeyspaceGroupIDs(re, mgr)
		return reflect.DeepEqual(expectedGroupIDs, assignedGroupIDs)
	})
	// Config keyspace group 0 in the storage and assigned to this host/pod/keyspace-group-manager.
	// final result: [0]
	expectedGroupIDs = []uint32{0}
	event = generateKeyspaceGroupPutEvent(0, []uint32{0}, []string{svcAddr})
	err = putKeyspaceGroupToEtcd(suite.ctx, suite.etcdClient, event.ksg)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		assignedGroupIDs := collectAssignedKeyspaceGroupIDs(re, mgr)
		return reflect.DeepEqual(expectedGroupIDs, assignedGroupIDs)
	})
	// Delete keyspace group 0. Every tso node/pod now should initialize keyspace group 0.
	// final result: [0]
	expectedGroupIDs = []uint32{0}
	event = generateKeyspaceGroupDeleteEvent(0)
	err = deleteKeyspaceGroupInEtcd(suite.ctx, suite.etcdClient, event.ksg.ID)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		assignedGroupIDs := collectAssignedKeyspaceGroupIDs(re, mgr)
		return reflect.DeepEqual(expectedGroupIDs, assignedGroupIDs)
	})
	// Config keyspace group 0 in the storage and assigned to this host/pod/keyspace-group-manager.
	// final result: [0]
	expectedGroupIDs = []uint32{0}
	event = generateKeyspaceGroupPutEvent(0, []uint32{0}, []string{svcAddr})
	err = putKeyspaceGroupToEtcd(suite.ctx, suite.etcdClient, event.ksg)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		assignedGroupIDs := collectAssignedKeyspaceGroupIDs(re, mgr)
		return reflect.DeepEqual(expectedGroupIDs, assignedGroupIDs)
	})
}

func (suite *keyspaceGroupManagerTestSuite) TestWatchKeyspaceGroupGeneration() {
	re := suite.Require()
	mgr := suite.newUniqueKeyspaceGroupManager(0)
	defer mgr.Close()
	const groupID uint32 = 1
	group := &endpoint.KeyspaceGroup{
		ID:        groupID,
		Keyspaces: []uint32{1},
		Members:   []endpoint.KeyspaceGroupMember{{Address: mgr.tsoServiceID.ServiceAddr}},
	}
	membershipKey := keypath.KeyspaceGroupIDPath(groupID)
	putGroup := func() int64 {
		re.NoError(putKeyspaceGroupToEtcd(suite.ctx, suite.etcdClient, group))
		response, err := suite.etcdClient.Get(suite.ctx, membershipKey)
		re.NoError(err)
		re.Len(response.Kvs, 1)
		return response.Kvs[0].CreateRevision
	}
	firstRevision := putGroup()
	re.NoError(mgr.Initialize())
	oldAllocator, loadedGroup := mgr.getKeyspaceGroupMeta(groupID)
	re.NotNil(oldAllocator)
	re.Equal(uint64(firstRevision), loadedGroup.CreateRevision)

	group.Keyspaces = []uint32{1, 2}
	re.Equal(firstRevision, putGroup())
	testutil.Eventually(re, func() bool {
		currentAllocator, currentGroup := mgr.getKeyspaceGroupMeta(groupID)
		return currentAllocator == oldAllocator && len(currentGroup.Keyspaces) == 2 && currentAllocator.isServing()
	})

	re.NoError(deleteKeyspaceGroupInEtcd(suite.ctx, suite.etcdClient, groupID))
	group.Keyspaces = []uint32{3}
	secondRevision := putGroup()
	re.Greater(secondRevision, firstRevision)
	testutil.Eventually(re, func() bool {
		currentAllocator, currentGroup := mgr.getKeyspaceGroupMeta(groupID)
		return currentAllocator != nil && currentAllocator != oldAllocator &&
			currentGroup.CreateRevision == uint64(secondRevision) && currentAllocator.isServing()
	})
	mgr.RLock()
	_, exists := mgr.deletedGroups[groupID]
	mgr.RUnlock()
	suite.False(exists)
	_, _, _, _, err := mgr.getKeyspaceGroupMetaWithCheck(suite.ctx, 2, groupID, false)
	re.ErrorIs(err, errs.ErrKeyspaceNotAssigned)
}

func (suite *keyspaceGroupManagerTestSuite) TestReplaceKeyspaceGroupGenerationWithoutDeleteEvent() {
	for _, assigned := range []bool{false, true} {
		name := "unassigned"
		if assigned {
			name = "assigned"
		}
		suite.Run(name, func() {
			re := suite.Require()
			mgr := suite.newUniqueKeyspaceGroupManager(0)
			defer mgr.Close()
			const groupID, otherGroupID uint32 = 1, 2
			members := []endpoint.KeyspaceGroupMember{{Address: mgr.tsoServiceID.ServiceAddr}}
			oldGroup := &endpoint.KeyspaceGroup{ID: groupID, CreateRevision: 1, Keyspaces: []uint32{1, 2}}
			if assigned {
				oldGroup.Members = members
			}
			mgr.updateKeyspaceGroup(oldGroup)
			oldAllocator, _ := mgr.getKeyspaceGroupMeta(groupID)
			re.Equal(assigned, oldAllocator != nil)
			mgr.updateKeyspaceGroup(&endpoint.KeyspaceGroup{ID: otherGroupID, Keyspaces: []uint32{2}})

			mgr.updateKeyspaceGroup(&endpoint.KeyspaceGroup{
				ID: groupID, CreateRevision: 2, Keyspaces: []uint32{3}, Members: members,
			})
			allocator, group := mgr.getKeyspaceGroupMeta(groupID)
			re.NotNil(allocator)
			re.NotSame(oldAllocator, allocator)
			re.Equal(uint64(2), group.CreateRevision)
			if oldAllocator != nil {
				re.ErrorIs(oldAllocator.ctx.Err(), context.Canceled)
			}
			re.NotContains(mgr.keyspaceLookupTable, uint32(1))
			re.Equal(otherGroupID, mgr.keyspaceLookupTable[2])
			re.Equal(groupID, mgr.keyspaceLookupTable[3])
		})
	}
}

func (suite *keyspaceGroupManagerTestSuite) TestSplitAfterSourceGenerationReplacement() {
	re := suite.Require()
	mgr := suite.newUniqueKeyspaceGroupManager(0)
	defer mgr.Close()
	const sourceID, targetID, keyspaceID uint32 = 1, 2, 10
	addr := mgr.tsoServiceID.ServiceAddr
	oldSource := generateKeyspaceGroupPutEvent(sourceID, []uint32{keyspaceID}, []string{addr, addr}).ksg
	put := func(group *endpoint.KeyspaceGroup) clientv3.Op {
		value, err := json.Marshal(group)
		re.NoError(err)
		return clientv3.OpPut(keypath.KeyspaceGroupIDPath(group.ID), string(value))
	}
	oldPut, err := suite.etcdClient.Do(suite.ctx, put(oldSource))
	re.NoError(err)
	oldSource.CreateRevision = uint64(oldPut.Put().Header.Revision)
	re.NoError(deleteKeyspaceGroupInEtcd(suite.ctx, suite.etcdClient, sourceID))
	newPut, err := suite.etcdClient.Do(suite.ctx, put(oldSource))
	re.NoError(err)

	splitState := &endpoint.SplitState{SplitSource: sourceID}
	target := generateKeyspaceGroupPutEvent(targetID, []uint32{keyspaceID}, []string{addr, addr}, splitState).ksg
	newSource := generateKeyspaceGroupPutEvent(sourceID, nil, []string{addr, addr}, splitState).ksg
	split, err := suite.etcdClient.Txn(suite.ctx).Then(put(target), put(newSource)).Commit()
	re.NoError(err)
	target.CreateRevision = uint64(split.Header.Revision)
	newSource.CreateRevision = uint64(newPut.Put().Header.Revision)
	re.Greater(newSource.CreateRevision, oldSource.CreateRevision)

	// Apply the delivered PUTs in watch order, skipping the source delete and recreate.
	mgr.updateKeyspaceGroup(oldSource)
	oldAllocator, _ := mgr.getKeyspaceGroupMeta(sourceID)
	re.NotNil(oldAllocator)
	mgr.updateKeyspaceGroup(target)
	targetAllocator, _ := mgr.getKeyspaceGroupMeta(targetID)
	re.NotNil(targetAllocator)
	re.False(targetAllocator.isServing())

	mgr.updateKeyspaceGroup(newSource)
	newAllocator, loadedSource := mgr.getKeyspaceGroupMeta(sourceID)
	re.NotNil(newAllocator)
	re.NotSame(oldAllocator, newAllocator)
	re.Equal(newSource.CreateRevision, loadedSource.CreateRevision)
	re.ErrorIs(oldAllocator.ctx.Err(), context.Canceled)
	testutil.Eventually(re, newAllocator.isServing)
	testutil.Eventually(re, targetAllocator.isServing)

	var finishRequest *http.Request
	mgr.httpClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		finishRequest = req
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})}
	ts, groupID, err := mgr.HandleTSORequest(suite.ctx, keyspaceID, targetID, 1)
	re.NoError(err)
	re.Equal(targetID, groupID)
	re.Positive(ts.Physical)
	re.NotNil(finishRequest)
	re.Equal(http.MethodDelete, finishRequest.Method)
	re.Equal("/pd/api/v2/tso/keyspace-groups/2/split", finishRequest.URL.Path)
	_, finishedTarget := mgr.getKeyspaceGroupMeta(targetID)
	re.False(finishedTarget.IsSplitting())

	re.NoError(deleteKeyspaceGroupInEtcd(suite.ctx, suite.etcdClient, sourceID))
	mgr.deleteKeyspaceGroup(sourceID)
	re.True(targetAllocator.isServing())
	nextTS, groupID, err := mgr.HandleTSORequest(suite.ctx, keyspaceID, targetID, 1)
	re.NoError(err)
	re.Equal(targetID, groupID)
	re.Positive(tsoutil.CompareTimestamp(&nextTS, &ts))
}

func (suite *keyspaceGroupManagerTestSuite) TestGetKeyspaceGroupMetaWithCheck() {
	re := suite.Require()

	mgr := suite.newUniqueKeyspaceGroupManager(1)
	re.NotNil(mgr)
	defer mgr.Close()

	// Create keyspace group 0 which contains keyspace 0, 1, 2.
	err := addKeyspaceGroupAssignment(
		suite.ctx, suite.etcdClient, uint32(0),
		[]string{mgr.tsoServiceID.ServiceAddr}, []int{0}, []uint32{0, 1, 2})
	re.NoError(err)

	err = mgr.Initialize()
	re.NoError(err)

	for _, tc := range []struct{ keyspace, requested uint32 }{
		{constant.DefaultKeyspaceID, 0}, {constant.NullKeyspaceID, 0}, {1, 0}, {2, 0},
		{3, 0}, {constant.DefaultKeyspaceID, 1},
	} {
		allocator, kg, kgid, _, err := mgr.getKeyspaceGroupMetaWithCheck(suite.ctx, tc.keyspace, tc.requested, false)
		re.NoError(err)
		re.Equal(constant.DefaultKeyspaceGroupID, kgid)
		re.NotNil(allocator)
		re.NotNil(kg)
	}
	// Should fail because keyspace 3 isn't explicitly assigned to any keyspace
	// group, and the specified group isn't the default keyspace group.
	allocator, kg, kgid, _, err := mgr.getKeyspaceGroupMetaWithCheck(suite.ctx, 3, 100, false)
	re.Error(err)
	re.Equal(uint32(100), kgid)
	re.Nil(allocator)
	re.Nil(kg)
}

// TestDefaultMembershipRestriction tests the restriction of bootstrap keyspace always
// belongs to default keyspace group.
// In Classic mode: protects keyspace 0 (default keyspace)
// In NextGen mode: protects keyspace 16777214 (system keyspace), allows keyspace 0 to move freely
func (suite *keyspaceGroupManagerTestSuite) TestDefaultMembershipRestriction() {
	re := suite.Require()

	mgr := suite.newUniqueKeyspaceGroupManager(1)
	re.NotNil(mgr)
	defer mgr.Close()

	svcAddr := mgr.tsoServiceID.ServiceAddr

	var (
		allocator   *Allocator
		kg          *endpoint.KeyspaceGroup
		kgid        uint32
		err         error
		event       *etcdEvent
		modRevision uint64
	)

	// Create keyspace group 0 which contains keyspace 0, 1, 2.
	err = addKeyspaceGroupAssignment(
		suite.ctx, suite.etcdClient, constant.DefaultKeyspaceGroupID,
		[]string{svcAddr}, []int{0}, []uint32{constant.DefaultKeyspaceID, 1, 2})
	re.NoError(err)
	// Create keyspace group 3 which contains keyspace 3, 4.
	err = addKeyspaceGroupAssignment(
		suite.ctx, suite.etcdClient, uint32(3),
		[]string{mgr.tsoServiceID.ServiceAddr}, []int{0}, []uint32{3, 4})
	re.NoError(err)

	err = mgr.Initialize()
	re.NoError(err)

	// Should be able to get the allocator for keyspace 0 in keyspace group 0.
	allocator, kg, kgid, modRevision, err = mgr.getKeyspaceGroupMetaWithCheck(
		suite.ctx,
		constant.DefaultKeyspaceID, constant.DefaultKeyspaceGroupID, false)
	re.NoError(err)
	re.Equal(constant.DefaultKeyspaceGroupID, kgid)
	re.NotNil(allocator)
	re.NotNil(kg)

	event = generateKeyspaceGroupPutEvent(
		constant.DefaultKeyspaceGroupID, []uint32{1, 2}, []string{svcAddr})
	err = putKeyspaceGroupToEtcd(suite.ctx, suite.etcdClient, event.ksg)
	re.NoError(err)
	event = generateKeyspaceGroupPutEvent(
		3, []uint32{constant.DefaultKeyspaceID, 3, 4}, []string{svcAddr})
	err = putKeyspaceGroupToEtcd(suite.ctx, suite.etcdClient, event.ksg)
	re.NoError(err)

	resp, err := suite.etcdClient.Get(suite.ctx, keypath.KeyspaceGroupIDPath(event.ksg.ID))
	re.NoError(err)
	re.Len(resp.Kvs, 1)
	testutil.Eventually(re, func() bool {
		mgr.RLock()
		defer mgr.RUnlock()
		return mgr.modRevision >= uint64(resp.Kvs[0].ModRevision)
	})
	oldModRevision := modRevision
	// Behavior differs between Classic and NextGen modes
	if kerneltype.IsNextGen() {
		// In NextGen mode, keyspace 0 should be allowed to move to keyspace group 3
		allocator, kg, kgid, modRevision, err = mgr.getKeyspaceGroupMetaWithCheck(suite.ctx, constant.DefaultKeyspaceID, 3, false)
		re.NoError(err)
		re.Equal(uint32(3), kgid) // Should be in group 3
		re.NotNil(allocator)
		re.NotNil(kg)
		re.Less(oldModRevision, modRevision)
	} else {
		// In Classic mode, keyspace 0 should stay in the default keyspace group 0
		allocator, kg, kgid, modRevision, err = mgr.getKeyspaceGroupMetaWithCheck(
			suite.ctx,
			constant.DefaultKeyspaceID, constant.DefaultKeyspaceGroupID, false)
		re.NoError(err)
		re.Equal(constant.DefaultKeyspaceGroupID, kgid)
		re.NotNil(allocator)
		re.NotNil(kg)
		// Should succeed and return the keyspace group meta from the default keyspace group
		allocator, kg, kgid, _, err = mgr.getKeyspaceGroupMetaWithCheck(suite.ctx, constant.DefaultKeyspaceID, 3, false)
		re.NoError(err)
		re.Equal(constant.DefaultKeyspaceGroupID, kgid)
		re.NotNil(allocator)
		re.Less(oldModRevision, modRevision)
	}
	re.NotNil(kg)
}

// TestKeyspaceMovementConsistency tests the consistency of keyspace movement.
// When a keyspace is moved from one keyspace group to another, the TSO allocator
// update source group and target group state in etcd atomically. The TSO keyspace group
// manager watches the state change in persistent store but hard to apply the movement state
// change across two groups atomically. This test case is to test the movement state is
// eventually consistent, for example, if a keyspace "move to group B" event is applied
// before "move away from group A" event, the second event shouldn't overwrite the global
// state, such as the global keyspace group lookup table.
func (suite *keyspaceGroupManagerTestSuite) TestKeyspaceMovementConsistency() {
	re := suite.Require()

	mgr := suite.newUniqueKeyspaceGroupManager(1)
	re.NotNil(mgr)
	defer mgr.Close()

	svcAddr := mgr.tsoServiceID.ServiceAddr

	var (
		allocator *Allocator
		kg        *endpoint.KeyspaceGroup
		kgid      uint32
		err       error
		event     *etcdEvent
	)

	// Create keyspace group 0 which contains keyspace 0, 1, 2.
	err = addKeyspaceGroupAssignment(
		suite.ctx, suite.etcdClient, constant.DefaultKeyspaceGroupID,
		[]string{svcAddr}, []int{0}, []uint32{constant.DefaultKeyspaceID, 10, 20})
	re.NoError(err)
	// Create keyspace group 1 which contains keyspace 3, 4.
	err = addKeyspaceGroupAssignment(
		suite.ctx, suite.etcdClient, uint32(1),
		[]string{svcAddr}, []int{0}, []uint32{11, 21})
	re.NoError(err)

	err = mgr.Initialize()
	re.NoError(err)

	// Should be able to get the allocator for keyspace 10 in keyspace group 0.
	allocator, kg, kgid, _, err = mgr.getKeyspaceGroupMetaWithCheck(suite.ctx, 10, constant.DefaultKeyspaceGroupID, false)
	re.NoError(err)
	re.Equal(constant.DefaultKeyspaceGroupID, kgid)
	re.NotNil(allocator)
	re.NotNil(kg)

	// Move keyspace 10 from keyspace group 0 to keyspace group 1 and apply this state change
	// to TSO first.
	event = generateKeyspaceGroupPutEvent(1, []uint32{10, 11, 21}, []string{svcAddr})
	err = putKeyspaceGroupToEtcd(suite.ctx, suite.etcdClient, event.ksg)
	re.NoError(err)
	// Wait until the keyspace 10 is served by keyspace group 1.
	testutil.Eventually(re, func() bool {
		_, _, kgid, _, err = mgr.getKeyspaceGroupMetaWithCheck(suite.ctx, 10, 1, false)
		return err == nil && kgid == 1
	}, testutil.WithWaitFor(3*time.Second), testutil.WithTickInterval(50*time.Millisecond))

	event = generateKeyspaceGroupPutEvent(
		constant.DefaultKeyspaceGroupID, []uint32{constant.DefaultKeyspaceID, 20}, []string{svcAddr})
	err = putKeyspaceGroupToEtcd(suite.ctx, suite.etcdClient, event.ksg)
	re.NoError(err)

	resp, err := suite.etcdClient.Get(suite.ctx, keypath.KeyspaceGroupIDPath(event.ksg.ID))
	re.NoError(err)
	re.Len(resp.Kvs, 1)
	testutil.Eventually(re, func() bool {
		mgr.RLock()
		defer mgr.RUnlock()
		return mgr.modRevision >= uint64(resp.Kvs[0].ModRevision)
	})
	// Should still be able to get the allocator for keyspace 10 in keyspace group 1.
	allocator, kg, kgid, _, err = mgr.getKeyspaceGroupMetaWithCheck(suite.ctx, 10, 1, false)
	re.NoError(err)
	re.Equal(uint32(1), kgid)
	re.NotNil(allocator)
	re.NotNil(kg)
}

// TestHandleTSORequestWithWrongMembership tests routing while metadata and watched membership differ.
func (suite *keyspaceGroupManagerTestSuite) TestHandleTSORequestWithWrongMembership() {
	re, ctx := suite.Require(), suite.ctx
	mgr := suite.newUniqueKeyspaceGroupManager(1)
	re.NotNil(mgr)
	const assigned, watchID, group uint32 = 101, 103, 7
	const defaultID, configKey = constant.DefaultKeyspaceGroupID, constant.TSOKeyspaceGroupIDKey
	var reads atomic.Int64
	var failRead func(context.Context) error
	intercept := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		txn, _ := req.(*etcdserverpb.TxnRequest)
		for _, op := range txn.GetSuccess() {
			if strings.HasPrefix(string(op.GetRequestRange().GetKey()), keypath.KeyspaceMetaPrefix()) {
				reads.Add(1)
				if failRead != nil {
					return failRead(ctx)
				}
			}
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	}
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   suite.etcdClient.Endpoints(),
		DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(intercept)},
	})
	re.NoError(err)
	defer func() { re.NoError(client.Close()) }()
	defer mgr.Close()
	mgr.storage = endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil)

	mgr.updateKeyspaceGroup(&endpoint.KeyspaceGroup{ID: defaultID})
	for _, id := range []uint32{constant.NullKeyspaceID, getBootstrapKeyspaceID()} {
		_, _, got, _, err := mgr.FindGroupByKeyspaceID(ctx, id)
		re.NoError(err)
		re.Equal(defaultID, got)
	}
	re.Zero(reads.Load())

	putGroup := func(id uint32, keyspaces ...uint32) {
		re.NoError(addKeyspaceGroupAssignment(ctx, suite.etcdClient, id,
			[]string{mgr.tsoServiceID.ServiceAddr}, []int{0}, keyspaces))
	}
	putGroup(defaultID, 0, 1, 2)
	re.NoError(mgr.Initialize())

	// Wait until the keyspace group 0 is ready for serving tso requests.
	testutil.Eventually(re, func() bool {
		member, err := mgr.GetMember(0, defaultID)
		return err == nil && member.IsServing()
	}, testutil.WithWaitFor(5*time.Second), testutil.WithTickInterval(50*time.Millisecond))

	_, keyspaceGroupBelongTo, err := mgr.HandleTSORequest(ctx, 0, 1, 1)
	re.NoError(err)
	re.Equal(uint32(0), keyspaceGroupBelongTo)
	_, keyspaceGroupBelongTo, err = mgr.HandleTSORequest(ctx, 100, 1, 1)
	re.Error(err)
	re.Equal(uint32(1), keyspaceGroupBelongTo)

	configs := map[uint32]map[string]string{
		assigned: {configKey: "7"}, 102: {configKey: "invalid"},
		104: nil, 105: {configKey: ""}, 106: {configKey: "0"}, 107: {configKey: "00"},
		108: {configKey: strconv.FormatUint(uint64(mcs.MaxKeyspaceGroupCountInUse), 10)},
	}
	re.NoError(mgr.storage.RunInTxn(ctx, func(txn kv.Txn) error {
		for id, config := range configs {
			meta := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id}, Config: config}
			if err := mgr.storage.SaveKeyspaceMeta(txn, meta); err != nil {
				return err
			}
		}
		return nil
	}))
	_, metaRev, err := mgr.storage.LoadKeyspaceMetaWithRevision(ctx, assigned)
	re.NoError(err)
	re.Positive(metaRev)
	for id, retryable := range map[uint32]bool{assigned: true, 102: false, 106: true, 107: true, 108: false} {
		_, _, _, revision, findErr := mgr.FindGroupByKeyspaceID(ctx, id)
		_, _, tsoErr := mgr.HandleTSORequest(ctx, id, defaultID, 1)
		re.Less(revision, uint64(metaRev))
		re.ErrorIs(findErr, errs.ErrKeyspaceNotAssigned)
		re.NotContains(findErr.Error(), errs.NotServedErr)
		re.ErrorIs(tsoErr, errs.ErrKeyspaceNotAssigned)
		re.Equal(retryable, strings.Contains(tsoErr.Error(), errs.NotServedErr), "keyspace %d", id)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, _, _, err = mgr.FindGroupByKeyspaceID(canceled, assigned)
	re.ErrorIs(err, context.Canceled)
	checkTSOError := func(requestCtx context.Context, want error, retryable bool) {
		suite.T().Helper()
		ts, _, err := mgr.HandleTSORequest(requestCtx, assigned, defaultID, 1)
		re.ErrorIs(err, want)
		re.Equal(retryable, strings.Contains(err.Error(), errs.NotServedErr))
		re.Zero(ts)
	}
	checkTSOError(canceled, context.Canceled, false)
	denied := status.Error(codes.PermissionDenied, "keyspace metadata read denied")
	for _, tc := range []struct {
		rpc, want error
		retryable bool
	}{
		{rpctypes.ErrGRPCLeaderChanged, rpctypes.ErrLeaderChanged, true},
		{rpctypes.ErrGRPCNoLeader, rpctypes.ErrNoLeader, true},
		{rpctypes.ErrGRPCTimeout, rpctypes.ErrTimeout, true},
		{context.DeadlineExceeded, context.DeadlineExceeded, true},
		{denied, denied, false},
	} {
		failRead = func(context.Context) error { return tc.rpc }
		checkTSOError(ctx, tc.want, tc.retryable)
	}
	re.NoError(ctx.Err())
	requestCtx, cancelRequest := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelRequest()
	failRead = func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}
	checkTSOError(requestCtx, context.DeadlineExceeded, false)
	re.ErrorIs(requestCtx.Err(), context.DeadlineExceeded)

	putGroup(group, assigned)
	failRead = nil
	testutil.Eventually(re, func() bool {
		mgr.RLock()
		defer mgr.RUnlock()
		allocator := mgr.allocators[group].Load()
		return mgr.modRevision >= uint64(metaRev) && allocator != nil && allocator.GetMember().IsServing()
	})
	for _, id := range []uint32{106, 107} {
		_, _, tsoErr := mgr.HandleTSORequest(ctx, id, defaultID, 1)
		re.ErrorIs(tsoErr, errs.ErrKeyspaceNotAssigned)
		re.NotContains(tsoErr.Error(), errs.NotServedErr)
	}
	reads.Store(0)
	for _, tc := range []struct {
		id, group uint32
		reads     int64
	}{
		{assigned, group, 0}, {watchID, group, 1}, {100, defaultID, 2},
		{104, defaultID, 2}, {105, defaultID, 2},
	} {
		if tc.id == watchID {
			failRead = func(context.Context) error {
				putGroup(group, assigned, watchID)
				testutil.Eventually(re, func() bool {
					mgr.RLock()
					defer mgr.RUnlock()
					return mgr.keyspaceLookupTable[watchID] == group
				})
				return status.Error(codes.InvalidArgument, "injected metadata read failure")
			}
		}
		_, _, found, _, err := mgr.FindGroupByKeyspaceID(ctx, tc.id)
		re.NoError(err)
		re.Equal(tc.group, found)
		_, served, err := mgr.HandleTSORequest(ctx, tc.id, defaultID, 1)
		re.NoError(err)
		re.Equal(tc.group, served)
		re.Equal(tc.reads, reads.Swap(0), "metadata reads for keyspace %d", tc.id)
		failRead = nil
	}
	re.NoError(ctx.Err())
}

type etcdEvent struct {
	eventType mvccpb.Event_EventType
	ksg       *endpoint.KeyspaceGroup
}

func generateKeyspaceGroupPutEvent(
	groupID uint32, keyspaces []uint32, addrs []string, splitState ...*endpoint.SplitState,
) *etcdEvent {
	members := []endpoint.KeyspaceGroupMember{}
	for _, addr := range addrs {
		members = append(members, endpoint.KeyspaceGroupMember{Address: addr})
	}
	var ss *endpoint.SplitState
	if len(splitState) > 0 {
		ss = splitState[0]
	}

	return &etcdEvent{
		eventType: mvccpb.PUT,
		ksg: &endpoint.KeyspaceGroup{
			ID:         groupID,
			Members:    members,
			Keyspaces:  keyspaces,
			SplitState: ss,
		},
	}
}

func generateKeyspaceGroupDeleteEvent(groupID uint32) *etcdEvent {
	return &etcdEvent{
		eventType: mvccpb.DELETE,
		ksg: &endpoint.KeyspaceGroup{
			ID: groupID,
		},
	}
}

func (suite *keyspaceGroupManagerTestSuite) applyEtcdEvents(
	re *require.Assertions,
	events []*etcdEvent,
) {
	var err error
	for _, event := range events {
		switch event.eventType {
		case mvccpb.PUT:
			err = putKeyspaceGroupToEtcd(suite.ctx, suite.etcdClient, event.ksg)
		case mvccpb.DELETE:
			err = deleteKeyspaceGroupInEtcd(suite.ctx, suite.etcdClient, event.ksg.ID)
		}
		re.NoError(err)
	}
}

// runTestLoadMultipleKeyspaceGroupsAssignment tests the loading of multiple keyspace group assignment.
func (suite *keyspaceGroupManagerTestSuite) runTestLoadKeyspaceGroupsAssignment(
	re *require.Assertions,
	numberOfKeyspaceGroupsToAdd int,
	loadKeyspaceGroupsBatchSize int64, // set to 0 to use the default value
	probabilityAssignToMe int, // percentage of assigning keyspace groups to this host/pod
) {
	expectedGroupIDs := []uint32{}
	mgr := suite.newUniqueKeyspaceGroupManager(loadKeyspaceGroupsBatchSize)
	re.NotNil(mgr)
	defer mgr.Close()

	step := 30
	mux := syncutil.Mutex{}
	wg := sync.WaitGroup{}
	for i := 0; i < numberOfKeyspaceGroupsToAdd; i += step {
		wg.Add(1)
		go func(startID int) {
			defer wg.Done()

			endID := min(startID+step, numberOfKeyspaceGroupsToAdd)

			for j := startID; j < endID; j++ {
				assignToMe := false
				// Assign the keyspace group to this host/pod with the given probability,
				// and the keyspace group manager only loads the keyspace groups with id
				// less than len(mgr.ams).
				if j < len(mgr.allocators) && rand.IntN(100) < probabilityAssignToMe {
					assignToMe = true
					mux.Lock()
					expectedGroupIDs = append(expectedGroupIDs, uint32(j))
					mux.Unlock()
				}

				svcAddrs := make([]string, 0)
				if assignToMe {
					svcAddrs = append(svcAddrs, mgr.tsoServiceID.ServiceAddr)
				} else {
					svcAddrs = append(svcAddrs, fmt.Sprintf("test-%d", rand.Uint64()))
				}
				err := addKeyspaceGroupAssignment(
					suite.ctx, suite.etcdClient, uint32(j),
					svcAddrs, []int{0}, []uint32{uint32(j)})
				if !suite.NoError(err) {
					return
				}
			}
		}(i)
	}
	wg.Wait()

	err := mgr.Initialize()
	re.NoError(err)

	// If no keyspace group is assigned to this host/pod, the default keyspace group should be initialized.
	if numberOfKeyspaceGroupsToAdd <= 0 {
		expectedGroupIDs = append(expectedGroupIDs, constant.DefaultKeyspaceGroupID)
	}

	// Verify the keyspace group assignment.
	// Sort the keyspaces in ascending order
	slices.Sort(expectedGroupIDs)
	assignedGroupIDs := collectAssignedKeyspaceGroupIDs(re, mgr)
	re.Equal(expectedGroupIDs, assignedGroupIDs)
}

func (suite *keyspaceGroupManagerTestSuite) newUniqueKeyspaceGroupManager(
	loadKeyspaceGroupsBatchSize int64, // set to 0 to use the default value
) *KeyspaceGroupManager {
	keypath.SetClusterID(rand.Uint64())
	return suite.newKeyspaceGroupManager(loadKeyspaceGroupsBatchSize, suite.cfg)
}

func (suite *keyspaceGroupManagerTestSuite) newKeyspaceGroupManager(
	loadKeyspaceGroupsBatchSize int64, // set to 0 to use the default value
	cfg *TestServiceConfig,
) *KeyspaceGroupManager {
	tsoServiceID := &discovery.ServiceRegistryEntry{ServiceAddr: cfg.GetAdvertiseListenAddr()}
	electionNamePrefix := "kgm-test-" + cfg.GetAdvertiseListenAddr()

	kgm := NewKeyspaceGroupManager(
		suite.ctx, tsoServiceID, suite.etcdClient, nil, electionNamePrefix, cfg)
	if loadKeyspaceGroupsBatchSize != 0 {
		kgm.loadKeyspaceGroupsBatchSize = loadKeyspaceGroupsBatchSize
	}
	return kgm
}

// putKeyspaceGroupToEtcd puts a keyspace group to etcd.
func putKeyspaceGroupToEtcd(
	ctx context.Context, etcdClient *clientv3.Client,
	group *endpoint.KeyspaceGroup,
) error {
	value, err := json.Marshal(group)
	if err != nil {
		return err
	}

	if _, err := etcdClient.Put(ctx, keypath.KeyspaceGroupIDPath(group.ID), string(value)); err != nil {
		return err
	}

	return nil
}

// deleteKeyspaceGroupInEtcd deletes a keyspace group in etcd.
func deleteKeyspaceGroupInEtcd(
	ctx context.Context, etcdClient *clientv3.Client,
	id uint32,
) error {
	if _, err := etcdClient.Delete(ctx, keypath.KeyspaceGroupIDPath(id)); err != nil {
		return err
	}

	return nil
}

// addKeyspaceGroupAssignment adds a keyspace group assignment to etcd.
func addKeyspaceGroupAssignment(
	ctx context.Context,
	etcdClient *clientv3.Client,
	groupID uint32,
	svcAddrs []string,
	priorities []int,
	keyspaces []uint32,
) error {
	members := make([]endpoint.KeyspaceGroupMember, len(svcAddrs))
	for i, svcAddr := range svcAddrs {
		members[i] = endpoint.KeyspaceGroupMember{Address: svcAddr, Priority: priorities[i]}
	}
	group := &endpoint.KeyspaceGroup{
		ID:        groupID,
		Members:   members,
		Keyspaces: keyspaces,
	}

	value, err := json.Marshal(group)
	if err != nil {
		return err
	}

	if _, err := etcdClient.Put(ctx, keypath.KeyspaceGroupIDPath(groupID), string(value)); err != nil {
		return err
	}

	return nil
}

func collectAssignedKeyspaceGroupIDs(re *require.Assertions, kgm *KeyspaceGroupManager) []uint32 {
	kgm.RLock()
	defer kgm.RUnlock()

	ids := []uint32{}
	for i := range kgm.kgs {
		kg := kgm.kgs[i]
		if kg == nil {
			re.Nilf(kgm.allocators[i].Load(), "ksg is nil but allocator is not nil for id %d", i)
		} else {
			allocator := kgm.allocators[i].Load()
			if allocator == nil {
				continue
			}
			re.Equal(i, int(allocator.keyspaceGroupID))
			re.Equal(i, int(kg.ID))
			for _, m := range kg.Members {
				if m.IsAddressEquivalent(kgm.tsoServiceID.ServiceAddr) {
					ids = append(ids, uint32(i))
					break
				}
			}
		}
	}

	return ids
}

func collectAllLoadedKeyspaceGroupIDs(kgm *KeyspaceGroupManager) []uint32 {
	kgm.RLock()
	defer kgm.RUnlock()

	ids := []uint32{}
	for i := range kgm.kgs {
		kg := kgm.kgs[i]
		if kg != nil {
			ids = append(ids, uint32(i))
		}
	}

	return ids
}

func (suite *keyspaceGroupManagerTestSuite) TestUpdateKeyspaceGroupMembership() {
	re := suite.Require()

	// Start from an empty keyspace group.
	// Use non-default keyspace group ID.
	// The default keyspace group always contains the default keyspace.
	// We have dedicated tests for the default keyspace group.
	groupID := uint32(1)
	oldGroup := &endpoint.KeyspaceGroup{ID: groupID, Keyspaces: []uint32{}}
	newGroup := &endpoint.KeyspaceGroup{ID: groupID, Keyspaces: []uint32{}}
	kgm := suite.newUniqueKeyspaceGroupManager(0)
	defer kgm.Close()

	kgm.updateKeyspaceGroupMembership(oldGroup, newGroup, true)
	verifyLocalKeyspaceLookupTable(re, newGroup.KeyspaceLookupTable, newGroup.Keyspaces)
	verifyGlobalKeyspaceLookupTable(re, kgm.keyspaceLookupTable, newGroup.KeyspaceLookupTable)

	targetKeyspacesList := [][]uint32{
		{1},                         // Add keyspace 1 to the keyspace group.
		{1, 2},                      // Add keyspace 2 to the keyspace group.
		{1, 2},                      // No change.
		{1, 2, 3, 4},                // Add keyspace 3 and 4 to the keyspace group.
		{5, 6, 7},                   // Remove keyspace 1, 2, 3, 4 from the keyspace group and add 5, 6, 7
		{7, 8, 9},                   // Partially update the keyspace group.
		{1, 2, 3, 4, 5, 6, 7, 8, 9}, // Add more keyspace to the keyspace group.
		{9, 8, 4, 5, 6},             // Out of order.
		{9, 8, 4, 5, 6},             // No change. Out of order.
		{8, 9},                      // Remove
		{10},                        // Remove
		{},                          // End with the empty keyspace group.
	}

	for _, keyspaces := range targetKeyspacesList {
		oldGroup = newGroup
		keyspacesCopy := make([]uint32, len(keyspaces))
		copy(keyspacesCopy, keyspaces)
		newGroup = &endpoint.KeyspaceGroup{ID: groupID, Keyspaces: keyspacesCopy}
		kgm.updateKeyspaceGroupMembership(oldGroup, newGroup, true)
		verifyLocalKeyspaceLookupTable(re, newGroup.KeyspaceLookupTable, newGroup.Keyspaces)
		verifyGlobalKeyspaceLookupTable(re, kgm.keyspaceLookupTable, newGroup.KeyspaceLookupTable)

		// Verify the keyspaces loaded is sorted.
		re.Len(keyspaces, len(newGroup.Keyspaces))
		for i := range newGroup.Keyspaces {
			if i > 0 {
				re.Less(newGroup.Keyspaces[i-1], newGroup.Keyspaces[i])
			}
		}
	}
}

func verifyLocalKeyspaceLookupTable(
	re *require.Assertions, keyspaceLookupTable map[uint32]struct{}, newKeyspaces []uint32,
) {
	re.Lenf(newKeyspaces, len(keyspaceLookupTable),
		"%v %v", newKeyspaces, keyspaceLookupTable)
	for _, keyspace := range newKeyspaces {
		_, ok := keyspaceLookupTable[keyspace]
		re.True(ok)
	}
}

func verifyGlobalKeyspaceLookupTable(
	re *require.Assertions,
	gKeyspaceLookupTable map[uint32]uint32,
	lKeyspaceLookupTable map[uint32]struct{},
) {
	for keyspace := range gKeyspaceLookupTable {
		_, ok := lKeyspaceLookupTable[keyspace]
		re.True(ok)
	}
	for keyspace := range lKeyspaceLookupTable {
		_, ok := gKeyspaceLookupTable[keyspace]
		re.True(ok)
	}
}

func (suite *keyspaceGroupManagerTestSuite) TestGroupSplitUpdateRetry() {
	re := suite.Require()

	// Start with the empty keyspace group assignment.
	mgr := suite.newUniqueKeyspaceGroupManager(0)
	re.NotNil(mgr)
	defer mgr.Close()
	err := mgr.Initialize()
	re.NoError(err)

	svcAddr := mgr.tsoServiceID.ServiceAddr

	events := []*etcdEvent{}
	// Split target keyspace group event arrives first.
	events = append(events, generateKeyspaceGroupPutEvent(2, []uint32{2} /* Mock 2 replicas */, []string{svcAddr, svcAddr}, &endpoint.SplitState{
		SplitSource: 1,
	}))
	// Split source keyspace group event arrives later.
	events = append(events, generateKeyspaceGroupPutEvent(1, []uint32{1}, []string{svcAddr, svcAddr}, &endpoint.SplitState{
		SplitSource: 1,
	}))

	// Eventually, this keyspace groups manager is expected to serve the following keyspace groups.
	expectedGroupIDs := []uint32{0, 1, 2}

	// Apply the keyspace group assignment change events to etcd.
	suite.applyEtcdEvents(re, events)

	// Verify the keyspace group assignment.
	testutil.Eventually(re, func() bool {
		assignedGroupIDs := collectAssignedKeyspaceGroupIDs(re, mgr)
		return reflect.DeepEqual(expectedGroupIDs, assignedGroupIDs)
	})
}

// TestPrimaryPriorityChange tests the case that the primary priority of a keyspace group changes
// and the locations of the primaries should be updated accordingly.
func (suite *keyspaceGroupManagerTestSuite) TestPrimaryPriorityChange() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/tso/fastPrimaryPriorityCheck", `return(true)`))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/tso/fastPrimaryPriorityCheck"))
	}()

	var err error
	defaultPriority := mcs.DefaultKeyspaceGroupReplicaPriority
	cfg1 := suite.createConfig()
	cfg2 := suite.createConfig()
	svcAddr1 := cfg1.GetAdvertiseListenAddr()
	svcAddr2 := cfg2.GetAdvertiseListenAddr()

	// Register TSO server 1
	cfg1.Name = "tso1"
	err = suite.registerTSOServer(re, svcAddr1, cfg1)
	re.NoError(err)
	defer func() {
		re.NoError(suite.deregisterTSOServer(svcAddr1))
	}()

	// Create three keyspace groups on two TSO servers with default replica priority.
	ids := []uint32{0, mcs.MaxKeyspaceGroupCountInUse / 2, mcs.MaxKeyspaceGroupCountInUse - 1}
	for _, id := range ids {
		re.NoError(addKeyspaceGroupAssignment(
			suite.ctx, suite.etcdClient, id,
			[]string{svcAddr1, svcAddr2}, []int{defaultPriority, defaultPriority}, []uint32{id}))
	}

	// Create the first TSO server which loads all three keyspace groups created above.
	// All primaries should be on the first TSO server.
	mgr1 := suite.newKeyspaceGroupManager(1, cfg1)
	re.NotNil(mgr1)
	defer mgr1.Close()
	err = mgr1.Initialize()
	re.NoError(err)
	// Wait until all keyspace groups are ready for serving tso requests.
	waitForPrimariesServing(re, []*KeyspaceGroupManager{mgr1, mgr1, mgr1}, ids)

	// We increase the priority of the TSO server 2 which hasn't started yet. The primaries
	// on the TSO server 1 shouldn't move.
	for _, id := range ids {
		err = addKeyspaceGroupAssignment(
			suite.ctx, suite.etcdClient, id,
			[]string{svcAddr1, svcAddr2}, []int{defaultPriority, defaultPriority + 1}, []uint32{id})
		re.NoError(err)
	}

	// And the primaries on TSO Server 1 should continue to serve TSO requests without any failures.
	for range 100 {
		for _, id := range ids {
			_, keyspaceGroupBelongTo, err := mgr1.HandleTSORequest(suite.ctx, id, id, 1)
			re.NoError(err)
			re.Equal(id, keyspaceGroupBelongTo)
		}
	}

	// Continually sending TSO requests to the TSO server 1 to make sure the primaries will move back
	// to it at the end of test
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	checkTSO(ctx, re, &wg, mgr1, ids)

	// Create the Second TSO server.
	cfg2.Name = "tso2"
	err = suite.registerTSOServer(re, svcAddr2, cfg2)
	re.NoError(err)
	mgr2 := suite.newKeyspaceGroupManager(1, cfg2)
	re.NotNil(mgr2)
	err = mgr2.Initialize()
	re.NoError(err)
	// All primaries should eventually move to the second TSO server because of the higher priority.
	waitForPrimariesServing(re, []*KeyspaceGroupManager{mgr2, mgr2, mgr2}, ids)

	// Shutdown the second TSO server.
	mgr2.Close()
	re.NoError(suite.deregisterTSOServer(svcAddr2))
	// The primaries should move back to the first TSO server.
	waitForPrimariesServing(re, []*KeyspaceGroupManager{mgr1, mgr1, mgr1}, ids)

	// Restart the Second TSO server.
	err = suite.registerTSOServer(re, svcAddr2, cfg2)
	re.NoError(err)
	defer func() {
		re.NoError(suite.deregisterTSOServer(svcAddr2))
	}()
	mgr2 = suite.newKeyspaceGroupManager(1, cfg2)
	re.NotNil(mgr2)
	defer mgr2.Close()
	err = mgr2.Initialize()
	re.NoError(err)
	// All primaries should eventually move to the second TSO server because of the higher priority.
	waitForPrimariesServing(re, []*KeyspaceGroupManager{mgr2, mgr2, mgr2}, ids)

	mgrs := []*KeyspaceGroupManager{mgr2, mgr2, mgr2}
	for i, id := range ids {
		// Set the keyspace group replica on the first TSO server to have higher priority.
		err = addKeyspaceGroupAssignment(
			suite.ctx, suite.etcdClient, id,
			[]string{svcAddr1, svcAddr2}, []int{defaultPriority - 1, defaultPriority - 2}, []uint32{id})
		re.NoError(err)
		// The primary of this keyspace group should move back to the first TSO server.
		mgrs[i] = mgr1
		waitForPrimariesServing(re, mgrs, ids)
	}

	cancel()
	wg.Wait()
}

// TestKeyspaceListLengthMetric tests that tso_keyspace_group_keyspace_list_length can be set
// (by TSO keyspaceGroupMetricsSyncer or getOrInitKeyspaceCountGauge(...).Set)
// and removed when the group is deleted (DeleteKeyspaceListLengthMetric on TSO service).
func (suite *keyspaceGroupManagerTestSuite) TestKeyspaceListLengthMetric() {
	re := suite.Require()
	groupID := uint32(1)

	getGaugeValue := func(g prometheus.Gauge) float64 {
		var out dto.Metric
		re.NoError(g.(prometheus.Metric).Write(&out))
		return out.GetGauge().GetValue()
	}

	// Test getOrInitKeyspaceCountGauge(...).Set (keyspace list length metric)
	getOrInitKeyspaceCountGauge(groupID).Set(3)
	gauge, err := keyspaceGroupKeyspaceCountGauge.GetMetricWithLabelValues(strconv.FormatUint(uint64(groupID), 10))
	re.NoError(err)
	re.Equal(3.0, getGaugeValue(gauge))

	getOrInitKeyspaceCountGauge(groupID).Set(5)
	gauge, err = keyspaceGroupKeyspaceCountGauge.GetMetricWithLabelValues(strconv.FormatUint(uint64(groupID), 10))
	re.NoError(err)
	re.Equal(5.0, getGaugeValue(gauge))

	getOrInitKeyspaceCountGauge(groupID).Set(0)
	gauge, err = keyspaceGroupKeyspaceCountGauge.GetMetricWithLabelValues(strconv.FormatUint(uint64(groupID), 10))
	re.NoError(err)
	re.Equal(0.0, getGaugeValue(gauge))

	// Test DeleteKeyspaceListLengthMetric: set group 2 via metrics, then delete, gather and ensure group 2 is not present
	groupID2 := uint32(2)
	getOrInitKeyspaceCountGauge(groupID2).Set(10)
	mfs, err := prometheus.DefaultGatherer.Gather()
	re.NoError(err)
	var foundGroup2Before bool
	for _, mf := range mfs {
		if mf.GetName() == "tso_keyspace_group_keyspace_list_length" {
			for _, m := range mf.GetMetric() {
				for _, lp := range m.GetLabel() {
					if lp.GetName() == "group" && lp.GetValue() == "2" {
						foundGroup2Before = true
						re.Equal(10.0, m.GetGauge().GetValue())
						break
					}
				}
			}
			break
		}
	}
	re.True(foundGroup2Before, "metric for group 2 should exist before delete")

	DeleteKeyspaceListLengthMetric(groupID2)
	mfs, err = prometheus.DefaultGatherer.Gather()
	re.NoError(err)
	for _, mf := range mfs {
		if mf.GetName() == "tso_keyspace_group_keyspace_list_length" {
			for _, m := range mf.GetMetric() {
				for _, lp := range m.GetLabel() {
					if lp.GetName() == "group" && lp.GetValue() == "2" {
						re.Fail("metric for group 2 should be removed after DeleteKeyspaceListLengthMetric")
					}
				}
			}
			break
		}
	}
}

// TestDeleteKeyspaceGroupClearsListLengthMetric verifies that the delete flow
// (deleteKeyspaceGroup) triggers DeleteKeyspaceListLengthMetric so the keyspace-list-length metric
// is removed. The test calls deleteKeyspaceGroup only; it does not call DeleteKeyspaceListLengthMetric
// directly. The merge path (mergingChecker calls DeleteKeyspaceListLengthMetric for mergeList after
// finishMergeKeyspaceGroup) is a separate code path and is covered by integration tests
// (e.g. tests/integrations/mcs/tso TestTSOKeyspaceGroupMerge).
func (suite *keyspaceGroupManagerTestSuite) TestDeleteKeyspaceGroupClearsListLengthMetric() {
	re := suite.Require()
	metricName := "tso_keyspace_group_keyspace_list_length"

	metricExists := func(mfs []*dto.MetricFamily, groupID uint32) bool {
		groupStr := strconv.FormatUint(uint64(groupID), 10)
		for _, mf := range mfs {
			if mf.GetName() != metricName {
				continue
			}
			for _, m := range mf.GetMetric() {
				for _, lp := range m.GetLabel() {
					if lp.GetName() == "group" && lp.GetValue() == groupStr {
						return true
					}
				}
			}
			break
		}
		return false
	}

	// Delete path: deleteKeyspaceGroup must trigger DeleteKeyspaceListLengthMetric (no direct call in test).
	kgm := &KeyspaceGroupManager{
		state:   state{},
		metrics: newKeyspaceGroupMetrics(),
	}
	kgm.initialize()
	groupID := uint32(2)
	kgm.Lock()
	kgm.kgs[groupID] = &endpoint.KeyspaceGroup{ID: groupID, Keyspaces: []uint32{groupID}}
	kgm.Unlock()

	getOrInitKeyspaceCountGauge(groupID).Set(10)
	mfs, err := prometheus.DefaultGatherer.Gather()
	re.NoError(err)
	re.True(metricExists(mfs, groupID), "metric for group 2 should exist before delete")

	kgm.deleteKeyspaceGroup(groupID)
	mfs, err = prometheus.DefaultGatherer.Gather()
	re.NoError(err)
	re.False(metricExists(mfs, groupID), "deleteKeyspaceGroup should trigger DeleteKeyspaceListLengthMetric and remove metric")
}

func (suite *keyspaceGroupManagerTestSuite) TestDeleteRequestsUseBackendEndpoints() {
	testCases := []struct {
		name     string
		setup    func(client *http.Client) *KeyspaceGroupManager
		handler  func(re *require.Assertions, req *http.Request) (*http.Response, error)
		run      func(re *require.Assertions, kgm *KeyspaceGroupManager)
		assert   func(re *require.Assertions, kgm *KeyspaceGroupManager)
		wantURLs []string
	}{
		{
			name: "fallback",
			setup: func(client *http.Client) *KeyspaceGroupManager {
				return &KeyspaceGroupManager{
					httpClient: client,
					cfg: &TestServiceConfig{
						BackendEndpoints: "http://127.0.0.1:2379,http://127.0.0.1:2382,http://127.0.0.1:2384",
					},
				}
			},
			handler: func(re *require.Assertions, req *http.Request) (*http.Response, error) {
				requestPath := keyspaceGroupsAPIPrefix + "/1/split"
				switch req.URL.String() {
				case "http://127.0.0.1:2379" + requestPath:
					return nil, errors.New("first endpoint unavailable")
				case "http://127.0.0.1:2382" + requestPath:
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       http.NoBody,
					}, nil
				default:
					re.FailNow("unexpected request url", req.URL.String())
					return nil, nil
				}
			},
			run: func(re *require.Assertions, kgm *KeyspaceGroupManager) {
				resp, err := kgm.sendDeleteRequestToKeyspaceGroupsAPI("/1/split")
				re.NoError(err)
				re.NotNil(resp)
				re.NoError(resp.Body.Close())
			},
			wantURLs: []string{
				"http://127.0.0.1:2379" + keyspaceGroupsAPIPrefix + "/1/split",
				"http://127.0.0.1:2382" + keyspaceGroupsAPIPrefix + "/1/split",
			},
		},
		{
			name: "status-code-fallback",
			setup: func(client *http.Client) *KeyspaceGroupManager {
				return &KeyspaceGroupManager{
					httpClient: client,
					cfg: &TestServiceConfig{
						BackendEndpoints: "http://127.0.0.1:2379,http://127.0.0.1:2382",
					},
				}
			},
			handler: func(re *require.Assertions, req *http.Request) (*http.Response, error) {
				requestPath := keyspaceGroupsAPIPrefix + "/1/split"
				switch req.URL.String() {
				case "http://127.0.0.1:2379" + requestPath:
					return &http.Response{
						StatusCode: http.StatusInternalServerError,
						Body:       http.NoBody,
					}, nil
				case "http://127.0.0.1:2382" + requestPath:
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       http.NoBody,
					}, nil
				default:
					re.FailNow("unexpected request url", req.URL.String())
					return nil, nil
				}
			},
			run: func(re *require.Assertions, kgm *KeyspaceGroupManager) {
				resp, err := kgm.sendDeleteRequestToKeyspaceGroupsAPI("/1/split")
				re.NoError(err)
				re.NotNil(resp)
				re.Equal(http.StatusOK, resp.StatusCode)
				re.NoError(resp.Body.Close())
			},
			wantURLs: []string{
				"http://127.0.0.1:2379" + keyspaceGroupsAPIPrefix + "/1/split",
				"http://127.0.0.1:2382" + keyspaceGroupsAPIPrefix + "/1/split",
			},
		},
		{
			name: "all-status-codes-fail",
			setup: func(client *http.Client) *KeyspaceGroupManager {
				return &KeyspaceGroupManager{
					httpClient: client,
					cfg: &TestServiceConfig{
						BackendEndpoints: "http://127.0.0.1:2379,http://127.0.0.1:2382",
					},
				}
			},
			handler: func(re *require.Assertions, req *http.Request) (*http.Response, error) {
				requestPath := keyspaceGroupsAPIPrefix + "/1/split"
				switch req.URL.String() {
				case "http://127.0.0.1:2379" + requestPath:
					return &http.Response{
						StatusCode: http.StatusBadGateway,
						Body:       http.NoBody,
					}, nil
				case "http://127.0.0.1:2382" + requestPath:
					return &http.Response{
						StatusCode: http.StatusServiceUnavailable,
						Body:       http.NoBody,
					}, nil
				default:
					re.FailNow("unexpected request url", req.URL.String())
					return nil, nil
				}
			},
			run: func(re *require.Assertions, kgm *KeyspaceGroupManager) {
				resp, err := kgm.sendDeleteRequestToKeyspaceGroupsAPI("/1/split")
				re.NoError(err)
				re.NotNil(resp)
				re.Equal(http.StatusServiceUnavailable, resp.StatusCode)
				re.NoError(resp.Body.Close())
			},
			wantURLs: []string{
				"http://127.0.0.1:2379" + keyspaceGroupsAPIPrefix + "/1/split",
				"http://127.0.0.1:2382" + keyspaceGroupsAPIPrefix + "/1/split",
			},
		},
		{
			name: "finish-split",
			setup: func(client *http.Client) *KeyspaceGroupManager {
				kgm := &KeyspaceGroupManager{
					state:      state{},
					httpClient: client,
					cfg: &TestServiceConfig{
						BackendEndpoints: "http://127.0.0.1:2379,http://127.0.0.1:2382",
					},
					metrics: newKeyspaceGroupMetrics(),
				}
				kgm.initialize()
				kgm.kgs[2] = &endpoint.KeyspaceGroup{
					ID:         2,
					SplitState: &endpoint.SplitState{SplitSource: 1},
				}
				return kgm
			},
			handler: func(_ *require.Assertions, _ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       http.NoBody,
				}, nil
			},
			run: func(re *require.Assertions, kgm *KeyspaceGroupManager) {
				re.NoError(kgm.finishSplitKeyspaceGroup(2, kgm.kgs[2]))
			},
			assert: func(re *require.Assertions, kgm *KeyspaceGroupManager) {
				re.NotNil(kgm.kgs[2])
				re.Nil(kgm.kgs[2].SplitState)
			},
			wantURLs: []string{
				"http://127.0.0.1:2379" + keyspaceGroupsAPIPrefix + "/2/split",
			},
		},
		{
			name: "finish-split-status-code-fallback",
			setup: func(client *http.Client) *KeyspaceGroupManager {
				kgm := &KeyspaceGroupManager{
					state:      state{},
					httpClient: client,
					cfg: &TestServiceConfig{
						BackendEndpoints: "http://127.0.0.1:2379,http://127.0.0.1:2382",
					},
					metrics: newKeyspaceGroupMetrics(),
				}
				kgm.initialize()
				kgm.kgs[2] = &endpoint.KeyspaceGroup{
					ID:         2,
					SplitState: &endpoint.SplitState{SplitSource: 1},
				}
				return kgm
			},
			handler: func(re *require.Assertions, req *http.Request) (*http.Response, error) {
				requestPath := keyspaceGroupsAPIPrefix + "/2/split"
				switch req.URL.String() {
				case "http://127.0.0.1:2379" + requestPath:
					return &http.Response{
						StatusCode: http.StatusBadGateway,
						Body:       http.NoBody,
					}, nil
				case "http://127.0.0.1:2382" + requestPath:
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       http.NoBody,
					}, nil
				default:
					re.FailNow("unexpected request url", req.URL.String())
					return nil, nil
				}
			},
			run: func(re *require.Assertions, kgm *KeyspaceGroupManager) {
				re.NoError(kgm.finishSplitKeyspaceGroup(2, kgm.kgs[2]))
			},
			assert: func(re *require.Assertions, kgm *KeyspaceGroupManager) {
				re.NotNil(kgm.kgs[2])
				re.Nil(kgm.kgs[2].SplitState)
			},
			wantURLs: []string{
				"http://127.0.0.1:2379" + keyspaceGroupsAPIPrefix + "/2/split",
				"http://127.0.0.1:2382" + keyspaceGroupsAPIPrefix + "/2/split",
			},
		},
		{
			name: "finish-merge",
			setup: func(client *http.Client) *KeyspaceGroupManager {
				kgm := &KeyspaceGroupManager{
					state:      state{},
					httpClient: client,
					cfg: &TestServiceConfig{
						BackendEndpoints: "http://127.0.0.1:2379,http://127.0.0.1:2382",
					},
					metrics: newKeyspaceGroupMetrics(),
				}
				kgm.initialize()
				kgm.kgs[2] = &endpoint.KeyspaceGroup{
					ID:         2,
					MergeState: &endpoint.MergeState{MergeList: []uint32{1}},
				}
				return kgm
			},
			handler: func(_ *require.Assertions, _ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       http.NoBody,
				}, nil
			},
			run: func(re *require.Assertions, kgm *KeyspaceGroupManager) {
				re.NoError(kgm.finishMergeKeyspaceGroup(2))
			},
			assert: func(re *require.Assertions, kgm *KeyspaceGroupManager) {
				re.NotNil(kgm.kgs[2])
				re.Nil(kgm.kgs[2].MergeState)
			},
			wantURLs: []string{
				"http://127.0.0.1:2379" + keyspaceGroupsAPIPrefix + "/2/merge",
			},
		},
		{
			name: "invalid-endpoints",
			setup: func(client *http.Client) *KeyspaceGroupManager {
				return &KeyspaceGroupManager{
					httpClient: client,
					cfg: &TestServiceConfig{
						BackendEndpoints: "://bad,ftp://127.0.0.1:2379",
					},
				}
			},
			handler: func(_ *require.Assertions, _ *http.Request) (*http.Response, error) {
				return nil, nil
			},
			run: func(re *require.Assertions, kgm *KeyspaceGroupManager) {
				resp, err := kgm.sendDeleteRequestToKeyspaceGroupsAPI("/1/split")
				if resp != nil {
					re.NoError(resp.Body.Close())
				}
				re.Error(err)
				re.ErrorIs(err, errs.ErrURLParse)
				re.Contains(err.Error(), "ftp://127.0.0.1:2379")
				re.Contains(err.Error(), `scheme="ftp"`)
			},
			wantURLs: []string{},
		},
		{
			name: "timeout-fallback",
			setup: func(client *http.Client) *KeyspaceGroupManager {
				return &KeyspaceGroupManager{
					httpClient: client,
					cfg: &TestServiceConfig{
						BackendEndpoints: "http://127.0.0.1:2379,http://127.0.0.1:2382",
					},
				}
			},
			handler: func(re *require.Assertions, req *http.Request) (*http.Response, error) {
				requestPath := keyspaceGroupsAPIPrefix + "/1/split"
				switch req.URL.String() {
				case "http://127.0.0.1:2379" + requestPath:
					<-req.Context().Done()
					return nil, req.Context().Err()
				case "http://127.0.0.1:2382" + requestPath:
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       http.NoBody,
					}, nil
				default:
					re.FailNow("unexpected request url", req.URL.String())
					return nil, nil
				}
			},
			run: func(re *require.Assertions, kgm *KeyspaceGroupManager) {
				re.NoError(failpoint.Enable(
					"github.com/tikv/pd/pkg/tso/finishKeyspaceGroupPerEndpointTimeout", "return(50)"))
				defer func() {
					re.NoError(failpoint.Disable(
						"github.com/tikv/pd/pkg/tso/finishKeyspaceGroupPerEndpointTimeout"))
				}()

				resp, err := kgm.sendDeleteRequestToKeyspaceGroupsAPI("/1/split")
				re.NoError(err)
				re.NotNil(resp)
				re.NoError(resp.Body.Close())
			},
			wantURLs: []string{
				"http://127.0.0.1:2379" + keyspaceGroupsAPIPrefix + "/1/split",
				"http://127.0.0.1:2382" + keyspaceGroupsAPIPrefix + "/1/split",
			},
		},
		{
			name: "request-timeout",
			setup: func(client *http.Client) *KeyspaceGroupManager {
				return &KeyspaceGroupManager{
					httpClient: client,
					cfg: &TestServiceConfig{
						BackendEndpoints: "http://127.0.0.1:2379",
					},
				}
			},
			handler: func(re *require.Assertions, req *http.Request) (*http.Response, error) {
				re.NotZero(req.Context())
				_, ok := req.Context().Deadline()
				re.True(ok)
				<-req.Context().Done()
				return nil, req.Context().Err()
			},
			run: func(re *require.Assertions, kgm *KeyspaceGroupManager) {
				re.NoError(failpoint.Enable(
					"github.com/tikv/pd/pkg/tso/finishKeyspaceGroupPerEndpointTimeout", "return(50)"))
				defer func() {
					re.NoError(failpoint.Disable(
						"github.com/tikv/pd/pkg/tso/finishKeyspaceGroupPerEndpointTimeout"))
				}()

				start := time.Now()
				resp, err := kgm.sendDeleteRequestToKeyspaceGroupsAPI("/1/split")
				if resp != nil {
					re.NoError(resp.Body.Close())
				}
				elapsed := time.Since(start)
				re.Error(err)
				re.ErrorIs(err, context.DeadlineExceeded)
				re.Less(elapsed, time.Second)
			},
			wantURLs: []string{
				"http://127.0.0.1:2379" + keyspaceGroupsAPIPrefix + "/1/split",
			},
		},
	}

	for _, tc := range testCases {
		suite.Run(tc.name, func() {
			re := suite.Require()
			requestedURLs := make([]string, 0)
			client := &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					requestedURLs = append(requestedURLs, req.URL.String())
					return tc.handler(re, req)
				}),
			}
			kgm := tc.setup(client)

			tc.run(re, kgm)
			re.Equal(tc.wantURLs, requestedURLs)
			if tc.assert != nil {
				tc.assert(re, kgm)
			}
		})
	}
}

// Register TSO server.
func (suite *keyspaceGroupManagerTestSuite) registerTSOServer(
	re *require.Assertions, svcAddr string, cfg *TestServiceConfig,
) error {
	serviceID := &discovery.ServiceRegistryEntry{ServiceAddr: cfg.GetAdvertiseListenAddr(), Name: cfg.Name}
	serializedEntry, err := serviceID.Serialize()
	re.NoError(err)
	serviceKey := keypath.RegistryPath(mcs.TSOServiceName, svcAddr)
	_, err = suite.etcdClient.Put(suite.ctx, serviceKey, serializedEntry)
	return err
}

// Deregister TSO server.
func (suite *keyspaceGroupManagerTestSuite) deregisterTSOServer(svcAddr string) error {
	serviceKey := keypath.RegistryPath(mcs.TSOServiceName, svcAddr)
	if _, err := suite.etcdClient.Delete(suite.ctx, serviceKey); err != nil {
		return err
	}
	return nil
}

func checkTSO(
	ctx context.Context, re *require.Assertions, wg *sync.WaitGroup,
	mgr *KeyspaceGroupManager, ids []uint32,
) {
	wg.Add(len(ids))
	for _, id := range ids {
		go func(id uint32) {
			defer wg.Done()
			var ts, lastTS uint64
			for {
				select {
				case <-ctx.Done():
					// Make sure the lastTS is not empty
					re.NotEmpty(lastTS)
					return
				default:
				}
				respTS, respGroupID, err := mgr.HandleTSORequest(ctx, id, id, 1)
				// omit the error check since there are many kinds of errors during primaries movement
				if err != nil {
					continue
				}
				re.Equal(id, respGroupID)
				ts = tsoutil.ComposeTS(respTS.Physical, respTS.Logical)
				re.Less(lastTS, ts)
				lastTS = ts
			}
		}(id)
	}
}

func waitForPrimariesServing(
	re *require.Assertions, mgrs []*KeyspaceGroupManager, ids []uint32,
) {
	testutil.Eventually(re, func() bool {
		for j, id := range ids {
			if member, err := mgrs[j].GetMember(id, id); err != nil || member == nil || !member.IsServing() {
				return false
			}
			if _, _, err := mgrs[j].HandleTSORequest(mgrs[j].ctx, id, id, 1); err != nil {
				return false
			}
		}
		return true
	}, testutil.WithWaitFor(10*time.Second), testutil.WithTickInterval(50*time.Millisecond))
}

func (suite *keyspaceGroupManagerTestSuite) TestUpdateKeyspaceGroup() {
	re := suite.Require()
	tsoServiceID := &discovery.ServiceRegistryEntry{ServiceAddr: suite.cfg.AdvertiseListenAddr}
	clusterID, err := endpoint.InitClusterID(suite.etcdClient)
	re.NoError(err)
	clusterIDStr := strconv.FormatUint(clusterID, 10)
	keypath.SetClusterID(clusterID)

	electionNamePrefix := "tso-server-" + clusterIDStr
	groupID := uint32(1)

	kgm := NewKeyspaceGroupManager(
		suite.ctx, tsoServiceID, suite.etcdClient, nil, electionNamePrefix, suite.cfg)
	defer kgm.Close()
	re.NoError(kgm.Initialize())

	// case 1 : watch resign node->rejoin node-> another node restart

	// define checkFn function to verify keyspace lookup table state
	index := 1
	checkFn := func(address string, exist bool) {
		// Create a KeyspaceGroup for testing, including keyspaces [1, 2, 3, 10, 6]
		// The member address is set to the passed-in address parameter
		newGroup := &endpoint.KeyspaceGroup{
			ID:        groupID,
			Keyspaces: []uint32{1, 2, 3, 10, 6},
			Members:   []endpoint.KeyspaceGroupMember{{Address: address, Priority: 1}},
		}
		// Call updateKeyspaceGroup to update keyspaceLookupTable
		kgm.updateKeyspaceGroup(newGroup)
		// check keyspace 6 whether exist in global lookup table (RLock to avoid data race with background watchers)
		kgm.RLock()
		for _, id := range []uint32{6} {
			groupID1, ok := kgm.keyspaceLookupTable[id]
			debug := fmt.Sprintf("checkFn index:%d address:%s id:%d", index, address, id)
			if exist {
				re.True(ok, debug)
				re.Equal(groupID, groupID1, debug)
			} else {
				re.False(ok, debug)
			}
		}
		kgm.RUnlock()
		index++
	}

	// watch resign node
	checkFn("", true)

	// watch rejoin node
	checkFn(kgm.cfg.GetAdvertiseListenAddr(), true)

	// watch another tso restart
	checkFn(kgm.cfg.GetAdvertiseListenAddr(), true)

	// case 2 : watch new keyspace added
	newGroup := &endpoint.KeyspaceGroup{
		ID:        groupID,
		Keyspaces: []uint32{1, 2, 3, 10, 6, 11}, // keyspace 11 added
		Members:   []endpoint.KeyspaceGroupMember{{Address: kgm.cfg.GetAdvertiseListenAddr(), Priority: 1}},
	}
	kgm.updateKeyspaceGroup(newGroup)
	// verify keyspaces 6, 10, and 11 exist in the global lookup table (RLock to avoid data race with background watchers)
	kgm.RLock()
	for _, id := range []uint32{6, 10, 11} {
		groupID1, ok := kgm.keyspaceLookupTable[id]
		debug := fmt.Sprintf("checkFn index:%d address:%s id:%d", index, kgm.cfg.GetAdvertiseListenAddr(), id)
		re.True(ok, debug)
		re.Equal(groupID, groupID1, debug)
	}
	kgm.RUnlock()
	index++
}

func (suite *keyspaceGroupManagerTestSuite) TestStaleCache() {
	re := suite.Require()
	groupID := uint32(1)
	oldGroup := &endpoint.KeyspaceGroup{ID: groupID, Keyspaces: []uint32{}}
	newGroup := &endpoint.KeyspaceGroup{ID: groupID, Keyspaces: []uint32{1, 2, 3, 10, 6}}
	kgm := suite.newUniqueKeyspaceGroupManager(0)
	defer kgm.Close()

	kgm.updateKeyspaceGroupMembership(oldGroup, newGroup, true)
	for _, id := range []uint32{6, 10} {
		groupID1, ok := kgm.keyspaceLookupTable[id]
		re.True(ok)
		re.Equal(groupID, groupID1)
	}

	oldGroup = &endpoint.KeyspaceGroup{ID: groupID, Keyspaces: []uint32{1, 2, 3, 10, 6}}
	newGroup = &endpoint.KeyspaceGroup{ID: groupID, Keyspaces: []uint32{1, 2, 3, 10, 6}}
	kgm.updateKeyspaceGroupMembership(oldGroup, newGroup, true)
	for _, id := range []uint32{6, 10} {
		groupID1, ok := kgm.keyspaceLookupTable[id]
		re.True(ok, id)
		re.Equal(groupID, groupID1)
	}
}
