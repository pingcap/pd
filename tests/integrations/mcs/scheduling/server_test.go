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

package scheduling

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/docker/go-units"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/schedulingpb"

	"github.com/tikv/pd/pkg/core"
	coreconstant "github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/keyspace"
	scheduling "github.com/tikv/pd/pkg/mcs/scheduling/server"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/server"
	"github.com/tikv/pd/server/cluster"
	"github.com/tikv/pd/tests"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

type serverTestSuite struct {
	suite.Suite
	ctx              context.Context
	cancel           context.CancelFunc
	cluster          *tests.TestCluster
	pdLeader         *tests.TestServer
	backendEndpoints string
}

func TestServerTestSuite(t *testing.T) {
	suite.Run(t, new(serverTestSuite))
}

func (suite *serverTestSuite) SetupSuite() {
	var err error
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/changeCoordinatorTicker", `return(true)`))
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/cluster/highFrequencyClusterJobs", `return(true)`))
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	suite.cluster, err = tests.NewTestClusterWithKeyspaceGroup(suite.ctx, 1)
	re.NoError(err)

	err = suite.cluster.RunInitialServers()
	re.NoError(err)

	leaderName := suite.cluster.WaitLeader()
	re.NotEmpty(leaderName)
	suite.pdLeader = suite.cluster.GetServer(leaderName)
	suite.backendEndpoints = suite.pdLeader.GetAddr()
	re.NoError(suite.pdLeader.BootstrapCluster())
}

func (suite *serverTestSuite) TearDownSuite() {
	re := suite.Require()
	suite.cluster.Destroy()
	suite.cancel()
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/cluster/highFrequencyClusterJobs"))
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/changeCoordinatorTicker"))
}

func (suite *serverTestSuite) TestAllocID() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/mcs/scheduling/server/fastUpdateMember", `return(true)`))
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)
	id := retryAllocID(re, tc.GetPrimaryServer().GetCluster())
	re.NotEqual(uint64(0), id)
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/mcs/scheduling/server/fastUpdateMember"))
}

func retryAllocID(re *require.Assertions, cluster *scheduling.Cluster) uint64 {
	var allocID uint64
	testutil.Eventually(re, func() bool {
		id, _, err := cluster.AllocID(1)
		if err != nil {
			return false
		}
		allocID = id
		return true
	})
	return allocID
}

func (suite *serverTestSuite) TestAllocIDAfterLeaderChange() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/mcs/scheduling/server/fastUpdateMember", `return(true)`))
	pd2, err := suite.cluster.Join(suite.ctx)
	re.NoError(err, "error: %v", err)
	err = pd2.Run()
	re.NotEmpty(suite.cluster.WaitLeader())
	re.NoError(err)
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)
	cluster := tc.GetPrimaryServer().GetCluster()
	id := retryAllocID(re, cluster)
	re.NotEqual(uint64(0), id)
	err = suite.cluster.ResignLeader()
	re.NoError(err)
	leaderName := suite.cluster.WaitLeader()
	re.NotEmpty(leaderName)
	suite.pdLeader = suite.cluster.GetServer(leaderName)
	suite.backendEndpoints = suite.pdLeader.GetAddr()
	id1 := retryAllocID(re, cluster)
	re.Greater(id1, id)
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/mcs/scheduling/server/fastUpdateMember"))
	// Update the pdLeader in test suite.
	suite.pdLeader = suite.cluster.GetServer(suite.cluster.WaitLeader())
	suite.backendEndpoints = suite.pdLeader.GetAddr()
	suite.TearDownSuite()
	suite.SetupSuite()
}

func (suite *serverTestSuite) TestPrimaryChange() {
	re := suite.Require()
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 2, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)
	primary := tc.GetPrimaryServer()
	oldPrimaryAddr := primary.GetAddr()
	expectedSchedulerCount := len(types.DefaultSchedulers)
	// Wait for the cluster to be ready and set it as prepared
	testutil.Eventually(re, func() bool {
		cluster := primary.GetCluster()
		return cluster != nil && cluster.GetCoordinator() != nil
	})
	primary.GetCluster().SetPrepared()
	testutil.Eventually(re, func() bool {
		watchedAddr, ok := suite.pdLeader.GetServicePrimaryAddr(suite.ctx, constant.SchedulingServiceName)
		return ok && oldPrimaryAddr == watchedAddr &&
			len(primary.GetCluster().GetCoordinator().GetSchedulersController().GetSchedulerNames()) == expectedSchedulerCount
	})
	// change primary
	primary.Close()
	tc.WaitForPrimaryServing(re)
	primary = tc.GetPrimaryServer()
	newPrimaryAddr := primary.GetAddr()
	re.NotEqual(oldPrimaryAddr, newPrimaryAddr)
	// Wait for the cluster to be ready
	testutil.Eventually(re, func() bool {
		cluster := primary.GetCluster()
		return cluster != nil && cluster.GetCoordinator() != nil
	})
	// Set the cluster as prepared so that the coordinator can start running schedulers
	primary.GetCluster().SetPrepared()
	testutil.Eventually(re, func() bool {
		watchedAddr, ok := suite.pdLeader.GetServicePrimaryAddr(suite.ctx, constant.SchedulingServiceName)
		return ok && newPrimaryAddr == watchedAddr &&
			len(primary.GetCluster().GetCoordinator().GetSchedulersController().GetSchedulerNames()) == expectedSchedulerCount
	})
}

func (suite *serverTestSuite) TestForwardStoreHeartbeat() {
	re := suite.Require()
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)

	s := &server.GrpcServer{Server: suite.pdLeader.GetServer()}
	resp, err := s.PutStore(
		context.Background(), &pdpb.PutStoreRequest{
			Header: &pdpb.RequestHeader{ClusterId: suite.pdLeader.GetClusterID()},
			Store: &metapb.Store{
				Id:      1,
				Address: "mock://tikv-1:1",
				State:   metapb.StoreState_Up,
				Version: "7.0.0",
			},
		},
	)
	re.NoError(err)
	re.Empty(resp.GetHeader().GetError())

	testutil.Eventually(re, func() bool {
		resp1, err := s.StoreHeartbeat(
			context.Background(), &pdpb.StoreHeartbeatRequest{
				Header: &pdpb.RequestHeader{ClusterId: suite.pdLeader.GetClusterID()},
				Stats: &pdpb.StoreStats{
					StoreId:      1,
					Capacity:     1798985089024,
					Available:    1709868695552,
					UsedSize:     85150956358,
					KeysWritten:  20000,
					BytesWritten: 199,
					KeysRead:     10000,
					BytesRead:    99,
				},
			},
		)
		re.NoError(err)
		re.Empty(resp1.GetHeader().GetError())
		store := tc.GetPrimaryServer().GetCluster().GetStore(1)
		return store.GetStoreStats().GetCapacity() == uint64(1798985089024) &&
			store.GetStoreStats().GetAvailable() == uint64(1709868695552) &&
			store.GetStoreStats().GetUsedSize() == uint64(85150956358) &&
			store.GetStoreStats().GetKeysWritten() == uint64(20000) &&
			store.GetStoreStats().GetBytesWritten() == uint64(199) &&
			store.GetStoreStats().GetKeysRead() == uint64(10000) &&
			store.GetStoreStats().GetBytesRead() == uint64(99)
	})
}

func (suite *serverTestSuite) TestSchedulingServiceFallback() {
	re := suite.Require()
	leaderServer := suite.pdLeader.GetServer()
	conf := leaderServer.GetMicroserviceConfig().Clone()
	// Change back to the default value.
	conf.EnableSchedulingFallback = true
	err := leaderServer.SetMicroserviceConfig(*conf)
	re.NoError(err)
	// PD will execute scheduling jobs since there is no scheduling server.
	testutil.Eventually(re, func() bool {
		return suite.pdLeader.GetServer().GetRaftCluster().IsSchedulingControllerRunning()
	})

	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)
	// After scheduling server is started, PD will not execute scheduling jobs.
	testutil.Eventually(re, func() bool {
		return !suite.pdLeader.GetServer().GetRaftCluster().IsSchedulingControllerRunning()
	})
	// Scheduling server is responsible for executing scheduling jobs.
	testutil.Eventually(re, func() bool {
		primaryServer := tc.GetPrimaryServer()
		if primaryServer == nil {
			return false
		}
		cluster := primaryServer.GetCluster()
		if cluster == nil {
			return false
		}
		return cluster.IsBackgroundJobsRunning()
	})
	// The recovered snapshot should still publish an unknown boundary for an unreadable value.
	const id = 7009
	path := keypath.KeyspaceMetaPath(id)
	client := leaderServer.GetClient()
	_, err = client.Put(suite.ctx, path, "\xff")
	re.NoError(err)
	defer func() {
		_, err := client.Delete(suite.ctx, path)
		re.NoError(err)
	}()
	pdCluster := leaderServer.GetRaftCluster()
	idRange := &keyspace.IDRange{Start: id, End: id}
	func() {
		const failSnapshot = "github.com/tikv/pd/pkg/keyspace/failBoundarySnapshotLoad"
		re.NoError(failpoint.Enable(failSnapshot, "return(true)"))
		defer func() { re.NoError(failpoint.Disable(failSnapshot)) }()

		tc.GetPrimaryServer().Close()
		testutil.Eventually(re, func() bool {
			return pdCluster.IsSchedulingControllerRunning()
		})
		_, _, ready := pdCluster.GetKeyspaceBoundaryIDs(idRange, idRange, 1, true)
		re.False(ready)
	}()
	testutil.Eventually(re, func() bool {
		rawIDs, txnIDs, ready := pdCluster.GetKeyspaceBoundaryIDs(idRange, idRange, 1, true)
		return ready && slices.Equal(rawIDs, []uint32{id}) && slices.Equal(txnIDs, []uint32{id})
	})
	rawIDs, txnIDs, ready := pdCluster.GetKeyspaceBoundaryIDs(idRange, idRange, 1, false)
	re.True(ready)
	re.Empty(rawIDs)
	re.Empty(txnIDs)
	meta := &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id},
		Name:     "fallback-metadata",
		Config:   map[string]string{keyspace.RegionBoundType: "raw"},
	}
	value, err := meta.Marshal()
	re.NoError(err)
	_, err = client.Put(suite.ctx, path, string(value))
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		rawIDs, txnIDs, ready := pdCluster.GetKeyspaceBoundaryIDs(idRange, idRange, 1, true)
		return ready && slices.Equal(rawIDs, []uint32{id}) && len(txnIDs) == 0
	})
	tc1, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc1.Destroy()
	tc1.WaitForPrimaryServing(re)
	// After scheduling server is started, PD will not execute scheduling jobs.
	testutil.Eventually(re, func() bool {
		return !pdCluster.IsSchedulingControllerRunning()
	})
	rawIDs, _, ready = pdCluster.GetKeyspaceBoundaryIDs(idRange, nil, 1, true)
	re.False(ready)
	re.Empty(rawIDs)
	// Scheduling server is responsible for executing scheduling jobs again.
	testutil.Eventually(re, func() bool {
		primaryServer := tc1.GetPrimaryServer()
		if primaryServer == nil {
			return false
		}
		cluster := primaryServer.GetCluster()
		if cluster == nil {
			return false
		}
		return cluster.IsBackgroundJobsRunning()
	})
}

func (suite *serverTestSuite) TestDisableSchedulingServiceFallback() {
	re := suite.Require()

	// PD will execute scheduling jobs since there is no scheduling server.
	testutil.Eventually(re, func() bool {
		if suite.pdLeader.GetServer() == nil || suite.pdLeader.GetServer().GetRaftCluster() == nil {
			return false
		}
		return suite.pdLeader.GetServer().GetRaftCluster().IsSchedulingControllerRunning()
	})
	leaderServer := suite.pdLeader.GetServer()
	// After Disabling scheduling service fallback, the PD will stop scheduling.
	conf := leaderServer.GetMicroserviceConfig().Clone()
	conf.EnableSchedulingFallback = false
	err := leaderServer.SetMicroserviceConfig(*conf)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		return !suite.pdLeader.GetServer().GetRaftCluster().IsSchedulingControllerRunning()
	})
	// Enable scheduling service fallback again, the PD will restart scheduling.
	conf.EnableSchedulingFallback = true
	err = leaderServer.SetMicroserviceConfig(*conf)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		return suite.pdLeader.GetServer().GetRaftCluster().IsSchedulingControllerRunning()
	})

	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)
	// After scheduling server is started, PD will not execute scheduling jobs.
	testutil.Eventually(re, func() bool {
		return !suite.pdLeader.GetServer().GetRaftCluster().IsSchedulingControllerRunning()
	})
	// Scheduling server is responsible for executing scheduling jobs.
	testutil.Eventually(re, func() bool {
		primaryServer := tc.GetPrimaryServer()
		if primaryServer == nil {
			return false
		}
		cluster := primaryServer.GetCluster()
		if cluster == nil {
			return false
		}
		return cluster.IsBackgroundJobsRunning()
	})
	// Disable scheduling service fallback and stop scheduling server. PD won't execute scheduling jobs again.
	conf.EnableSchedulingFallback = false
	err = leaderServer.SetMicroserviceConfig(*conf)
	re.NoError(err)
	tc.GetPrimaryServer().Close()
	testutil.Eventually(re, func() bool {
		return !suite.pdLeader.GetServer().GetRaftCluster().IsSchedulingControllerRunning()
	})
}

func (suite *serverTestSuite) TestSchedulerSync() {
	re := suite.Require()
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)
	// Skip the prepare checker to avoid waiting for region collection.
	tc.GetPrimaryServer().GetCluster().SetPrepared()
	schedulersController := tc.GetPrimaryServer().GetCluster().GetCoordinator().GetSchedulersController()
	checkEvictLeaderSchedulerExist(re, schedulersController, false)
	// Add a new evict-leader-scheduler through the PD.
	tests.MustAddScheduler(re, suite.backendEndpoints, types.EvictLeaderScheduler.String(), map[string]any{
		"store_id": 1,
	})
	// Check if the evict-leader-scheduler is added.
	checkEvictLeaderSchedulerExist(re, schedulersController, true)
	checkEvictLeaderStoreIDs(re, schedulersController, []uint64{1})
	// Add a store_id to the evict-leader-scheduler through the PD.
	err = suite.pdLeader.GetServer().GetRaftCluster().PutMetaStore(
		&metapb.Store{
			Id:            2,
			Address:       "mock://tikv-2:2",
			State:         metapb.StoreState_Up,
			NodeState:     metapb.NodeState_Serving,
			LastHeartbeat: time.Now().UnixNano(),
			Version:       "7.0.0",
		},
	)
	re.NoError(err)
	tests.MustAddScheduler(re, suite.backendEndpoints, types.EvictLeaderScheduler.String(), map[string]any{
		"store_id": 2,
	})
	checkEvictLeaderSchedulerExist(re, schedulersController, true)
	checkEvictLeaderStoreIDs(re, schedulersController, []uint64{1, 2})
	// Delete a store_id from the evict-leader-scheduler through the PD.
	tests.MustDeleteScheduler(re, suite.backendEndpoints, fmt.Sprintf("%s-%d", types.EvictLeaderScheduler.String(), 1))
	checkEvictLeaderSchedulerExist(re, schedulersController, true)
	checkEvictLeaderStoreIDs(re, schedulersController, []uint64{2})
	// Add a store_id to the evict-leader-scheduler through the PD by the scheduler handler.
	tests.MustCallSchedulerConfigAPI(re, http.MethodPost, suite.backendEndpoints, types.EvictLeaderScheduler.String(), []string{"config"}, map[string]any{
		"name":     types.EvictLeaderScheduler.String(),
		"store_id": 1,
	})
	checkEvictLeaderSchedulerExist(re, schedulersController, true)
	checkEvictLeaderStoreIDs(re, schedulersController, []uint64{1, 2})
	// Delete a store_id from the evict-leader-scheduler through the PD by the scheduler handler.
	tests.MustCallSchedulerConfigAPI(re, http.MethodDelete, suite.backendEndpoints, types.EvictLeaderScheduler.String(), []string{"delete", "2"}, nil)
	checkEvictLeaderSchedulerExist(re, schedulersController, true)
	checkEvictLeaderStoreIDs(re, schedulersController, []uint64{1})
	// If the last store is deleted, the scheduler should be removed.
	tests.MustCallSchedulerConfigAPI(re, http.MethodDelete, suite.backendEndpoints, types.EvictLeaderScheduler.String(), []string{"delete", "1"}, nil)
	// Check if the scheduler is removed.
	checkEvictLeaderSchedulerExist(re, schedulersController, false)

	// Delete the evict-leader-scheduler through the PD by removing the last store_id.
	tests.MustAddScheduler(re, suite.backendEndpoints, types.EvictLeaderScheduler.String(), map[string]any{
		"store_id": 1,
	})
	checkEvictLeaderSchedulerExist(re, schedulersController, true)
	checkEvictLeaderStoreIDs(re, schedulersController, []uint64{1})
	tests.MustDeleteScheduler(re, suite.backendEndpoints, fmt.Sprintf("%s-%d", types.EvictLeaderScheduler.String(), 1))
	checkEvictLeaderSchedulerExist(re, schedulersController, false)

	// Delete the evict-leader-scheduler through the PD.
	tests.MustAddScheduler(re, suite.backendEndpoints, types.EvictLeaderScheduler.String(), map[string]any{
		"store_id": 1,
	})
	checkEvictLeaderSchedulerExist(re, schedulersController, true)
	checkEvictLeaderStoreIDs(re, schedulersController, []uint64{1})
	tests.MustDeleteScheduler(re, suite.backendEndpoints, types.EvictLeaderScheduler.String())
	checkEvictLeaderSchedulerExist(re, schedulersController, false)

	defaultSchedulerNames := []string{
		types.BalanceLeaderScheduler.String(),
		types.BalanceRegionScheduler.String(),
		types.BalanceHotRegionScheduler.String(),
	}
	checkDisabled := func(name string, shouldDisabled bool) {
		testutil.Eventually(re, func() bool {
			if schedulersController.GetScheduler(name) == nil {
				return false
			}
			disabled, err := schedulersController.IsSchedulerDisabled(name)
			re.NoError(err, name)
			return disabled == shouldDisabled
		})
	}
	for _, name := range defaultSchedulerNames {
		checkDisabled(name, false)
		tests.MustDeleteScheduler(re, suite.backendEndpoints, name)
	}

	for _, name := range defaultSchedulerNames {
		testutil.Eventually(re, func() bool {
			return schedulersController.GetScheduler(name) == nil
		})
	}

	for _, name := range defaultSchedulerNames {
		tests.MustAddScheduler(re, suite.backendEndpoints, name, nil)
		checkDisabled(name, false)
	}
}

func checkEvictLeaderSchedulerExist(re *require.Assertions, sc *schedulers.Controller, exist bool) {
	testutil.Eventually(re, func() bool {
		if !exist {
			return sc.GetScheduler(types.EvictLeaderScheduler.String()) == nil
		}
		return sc.GetScheduler(types.EvictLeaderScheduler.String()) != nil
	})
}

func checkEvictLeaderStoreIDs(re *require.Assertions, sc *schedulers.Controller, expected []uint64) {
	handler, ok := sc.GetSchedulerHandlers()[types.EvictLeaderScheduler.String()]
	re.True(ok)
	h, ok := handler.(interface {
		EvictStoreIDs() []uint64
	})
	re.True(ok)
	var evictStoreIDs []uint64
	testutil.Eventually(re, func() bool {
		evictStoreIDs = h.EvictStoreIDs()
		return len(evictStoreIDs) == len(expected)
	})
	re.ElementsMatch(evictStoreIDs, expected)
}

func (suite *serverTestSuite) TestRemoveScheduler() {
	re := suite.Require()
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)

	// Skip the prepare checker to avoid waiting for region collection.
	tc.GetPrimaryServer().GetCluster().SetPrepared()

	schedulersController := tc.GetPrimaryServer().GetCluster().GetCoordinator().GetSchedulersController()

	// Check the default schedulers exist.
	defaultSchedulerNames := []string{
		types.BalanceLeaderScheduler.String(),
		types.BalanceRegionScheduler.String(),
		types.BalanceHotRegionScheduler.String(),
		types.EvictSlowStoreScheduler.String(),
	}
	checkSchedulerExist := func(name string, shouldExist bool) {
		testutil.Eventually(re, func() bool {
			exist := schedulersController.GetScheduler(name) != nil
			return exist == shouldExist
		})
	}

	for _, name := range defaultSchedulerNames {
		checkSchedulerExist(name, true)
	}

	// Disable evict-slow-store-scheduler by calling DELETE API.
	// For the scheduling cluster, when a default scheduler is marked as disabled in config,
	// the updateScheduler goroutine will detect this and remove the scheduler from the controller.
	tests.MustDeleteScheduler(re, suite.backendEndpoints, types.EvictSlowStoreScheduler.String())

	// Wait and verify the scheduler is removed from the controller.
	checkSchedulerExist(types.EvictSlowStoreScheduler.String(), false)

	// Re-enable the scheduler by calling ADD API.
	tests.MustAddScheduler(re, suite.backendEndpoints, types.EvictSlowStoreScheduler.String(), nil)

	// Verify the scheduler exists again in the controller.
	checkSchedulerExist(types.EvictSlowStoreScheduler.String(), true)
}

func (suite *serverTestSuite) TestDeleteLastStoreAfterRaftClusterRestart() {
	re := suite.Require()
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)
	// Skip the prepare checker to avoid waiting for region collection.
	tc.GetPrimaryServer().GetCluster().SetPrepared()
	schedulersController := tc.GetPrimaryServer().GetCluster().GetCoordinator().GetSchedulersController()

	for _, typ := range []types.CheckerSchedulerType{types.EvictLeaderScheduler, types.GrantLeaderScheduler} {
		name := typ.String()
		checkExist := func(exist bool) {
			testutil.Eventually(re, func() bool {
				return (schedulersController.GetScheduler(name) != nil) == exist
			})
		}
		tests.MustAddScheduler(re, suite.backendEndpoints, name, map[string]any{"store_id": 1})
		checkExist(true)

		// A PD restart or leader change creates a new RaftCluster, whose
		// coordinator loads the persisted scheduler as a handler only.
		rc := suite.pdLeader.GetServer().GetRaftCluster()
		rc.Stop()
		re.NoError(rc.Start(suite.pdLeader.GetServer(), false))
		testutil.Eventually(re, func() bool {
			rc := suite.pdLeader.GetServer().GetRaftCluster()
			if rc == nil {
				return false
			}
			_, ok := rc.GetSchedulerHandlers()[name]
			return ok
		})

		// Removing the last store removes the whole scheduler.
		tests.MustDeleteScheduler(re, suite.backendEndpoints, fmt.Sprintf("%s-%d", name, 1))
		rc = suite.pdLeader.GetServer().GetRaftCluster()
		_, ok := rc.GetSchedulerHandlers()[name]
		re.False(ok, name)
		for _, cfg := range rc.GetScheduleConfig().Schedulers {
			re.NotEqual(types.SchedulerTypeCompatibleMap[typ], cfg.Type)
		}
		checkExist(false)
	}
}

func (suite *serverTestSuite) TestForwardRegionHeartbeat() {
	re := suite.Require()
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)

	s := &server.GrpcServer{Server: suite.pdLeader.GetServer()}
	for i := uint64(1); i <= 3; i++ {
		resp, err := s.PutStore(
			context.Background(), &pdpb.PutStoreRequest{
				Header: &pdpb.RequestHeader{ClusterId: suite.pdLeader.GetClusterID()},
				Store: &metapb.Store{
					Id:      i,
					Address: fmt.Sprintf("mock://tikv-%d:%d", i, i),
					State:   metapb.StoreState_Up,
					Version: "7.0.0",
				},
			},
		)
		re.NoError(err)
		re.Empty(resp.GetHeader().GetError())
	}

	grpcPDClient, conn := testutil.MustNewGrpcClient(re, suite.pdLeader.GetServer().GetAddr())
	defer conn.Close()
	stream, err := grpcPDClient.RegionHeartbeat(suite.ctx)
	re.NoError(err)
	defer func() {
		_ = stream.CloseSend()
	}()
	peers := []*metapb.Peer{
		{Id: 11, StoreId: 1},
		{Id: 22, StoreId: 2},
		{Id: 33, StoreId: 3},
	}
	if len(peers) == 0 {
		re.FailNow("peer list should not be empty")
	}
	leaderPeer := peers[0]
	queryStats := &pdpb.QueryStats{
		Get:                    5,
		Coprocessor:            6,
		Scan:                   7,
		Put:                    8,
		Delete:                 9,
		DeleteRange:            10,
		AcquirePessimisticLock: 11,
		Rollback:               12,
		Prewrite:               13,
		Commit:                 14,
	}
	interval := &pdpb.TimeInterval{StartTimestamp: 0, EndTimestamp: 10}
	downPeers := []*pdpb.PeerStats{{Peer: peers[2], DownSeconds: 100}}
	pendingPeers := []*metapb.Peer{peers[2]}
	regionReq := &pdpb.RegionHeartbeatRequest{
		Header:          testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
		Region:          &metapb.Region{Id: 10, Peers: peers, StartKey: []byte("a"), EndKey: []byte("b")},
		Leader:          leaderPeer,
		DownPeers:       downPeers,
		PendingPeers:    pendingPeers,
		BytesWritten:    10,
		BytesRead:       20,
		KeysWritten:     100,
		KeysRead:        200,
		ApproximateSize: 30 * units.MiB,
		ApproximateKeys: 300,
		Interval:        interval,
		QueryStats:      queryStats,
		Term:            1,
		CpuUsage:        100,
	}
	err = stream.Send(regionReq)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		region := tc.GetPrimaryServer().GetCluster().GetRegion(10)
		return region != nil && region.GetBytesRead() == 20 && region.GetBytesWritten() == 10 &&
			region.GetKeysRead() == 200 && region.GetKeysWritten() == 100 && region.GetTerm() == 1 &&
			region.GetApproximateKeys() == 300 && region.GetApproximateSize() == 30 &&
			reflect.DeepEqual(region.GetLeader(), leaderPeer) &&
			reflect.DeepEqual(region.GetInterval(), interval) && region.GetReadQueryNum() == 18 && region.GetWriteQueryNum() == 77 &&
			reflect.DeepEqual(region.GetDownPeers(), downPeers) && reflect.DeepEqual(region.GetPendingPeers(), pendingPeers)
	})
}

func (suite *serverTestSuite) TestForwardReportBuckets() {
	re := suite.Require()
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)

	s := &server.GrpcServer{Server: suite.pdLeader.GetServer()}
	for i := uint64(1); i <= 3; i++ {
		resp, err := s.PutStore(
			context.Background(), &pdpb.PutStoreRequest{
				Header: &pdpb.RequestHeader{ClusterId: suite.pdLeader.GetClusterID()},
				Store: &metapb.Store{
					Id:      i,
					Address: fmt.Sprintf("mock://tikv-%d:%d", i, i),
					State:   metapb.StoreState_Up,
					Version: "7.0.0",
				},
			},
		)
		re.NoError(err)
		re.Empty(resp.GetHeader().GetError())
	}

	grpcPDClient, conn := testutil.MustNewGrpcClient(re, suite.pdLeader.GetServer().GetAddr())
	defer conn.Close()

	// First create a region via region heartbeat
	heartbeatStream, err := grpcPDClient.RegionHeartbeat(suite.ctx)
	re.NoError(err)
	defer func() {
		_ = heartbeatStream.CloseSend()
	}()
	peers := []*metapb.Peer{
		{Id: 11, StoreId: 1},
		{Id: 22, StoreId: 2},
		{Id: 33, StoreId: 3},
	}
	if len(peers) == 0 {
		re.FailNow("peer list should not be empty")
	}
	leaderPeer := peers[0]

	regionReq := &pdpb.RegionHeartbeatRequest{
		Header: testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
		Region: &metapb.Region{
			Id:       10,
			Peers:    peers,
			StartKey: []byte("a"),
			EndKey:   []byte("z"),
		},
		Leader:          leaderPeer,
		ApproximateSize: 30 * units.MiB,
		ApproximateKeys: 300,
	}
	err = heartbeatStream.Send(regionReq)
	re.NoError(err)

	// Wait for the region to be created
	testutil.Eventually(re, func() bool {
		region := tc.GetPrimaryServer().GetCluster().GetRegion(10)
		return region != nil && region.GetApproximateKeys() == 300
	})

	// Now test ReportBuckets forwarding with multiple requests
	bucketStream, err := grpcPDClient.ReportBuckets(suite.ctx)
	re.NoError(err)
	defer func() {
		_ = bucketStream.CloseSend()
	}()

	// Send multiple bucket reports to test streaming
	for version := uint64(1); version <= 3; version++ {
		// Create bucket stats with increasing read/write metrics for each version
		bucketStats := &metapb.BucketStats{
			ReadBytes:  []uint64{100 * version, 200 * version, 150 * version},
			ReadKeys:   []uint64{10 * version, 20 * version, 15 * version},
			ReadQps:    []uint64{5 * version, 10 * version, 8 * version},
			WriteBytes: []uint64{50 * version, 100 * version, 75 * version},
			WriteKeys:  []uint64{5 * version, 10 * version, 7 * version},
			WriteQps:   []uint64{2 * version, 5 * version, 3 * version},
		}

		buckets := &metapb.Buckets{
			RegionId:   10,
			Version:    version,
			Keys:       [][]byte{[]byte("a"), []byte("m"), []byte("r"), []byte("z")},
			Stats:      bucketStats,
			PeriodInMs: 10000, // 10 seconds
		}

		bucketReq := &pdpb.ReportBucketsRequest{
			Header:      testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
			Buckets:     buckets,
			RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: version},
		}

		err = bucketStream.Send(bucketReq)
		re.NoError(err)

		testutil.Eventually(re, func() bool {
			region := tc.GetPrimaryServer().GetCluster().GetRegion(10)
			return region != nil && region.GetBuckets() != nil && region.GetBuckets().GetVersion() == version
		})
	}

	// Close the stream (ReportBuckets is fire-and-forget)
	err = bucketStream.CloseSend()
	re.NoError(err)

	// Verify the buckets are processed by the scheduling server
	// The scheduling server should receive and process the bucket keys and version
	// Should have the latest version (3) after all requests
	testutil.Eventually(re, func() bool {
		// Check if the scheduling server has the region and bucket information
		region := tc.GetPrimaryServer().GetCluster().GetRegion(10)
		return region != nil && region.GetBuckets() != nil &&
			region.GetBuckets().GetVersion() == 3 &&
			len(region.GetBuckets().GetKeys()) == 4
	})

	// Verify bucket keys are properly stored (stats are not stored in scheduling server)
	// Should contain the final version (3) with correct keys
	testutil.Eventually(re, func() bool {
		region := tc.GetPrimaryServer().GetCluster().GetRegion(10)
		if region == nil || region.GetBuckets() == nil {
			return false
		}
		buckets := region.GetBuckets()
		return buckets.GetRegionId() == 10 &&
			buckets.GetVersion() == 3 &&
			len(buckets.GetKeys()) == 4 &&
			string(buckets.GetKeys()[0]) == "a" &&
			string(buckets.GetKeys()[3]) == "z"
	})
}

func (suite *serverTestSuite) TestStoreLimit() {
	re := suite.Require()
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)
	// Additional wait to ensure config watcher is ready
	waitForConfigWatcherReady(re, tc)

	oc := tc.GetPrimaryServer().GetCluster().GetCoordinator().GetOperatorController()
	leaderServer := suite.pdLeader.GetServer()
	conf := leaderServer.GetReplicationConfig().Clone()
	conf.MaxReplicas = 1
	err = leaderServer.SetReplicationConfig(*conf)
	re.NoError(err)
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, suite.pdLeader.GetServer().GetAddr())
	defer conn.Close()
	for i := uint64(1); i <= 2; i++ {
		resp, err := grpcPDClient.PutStore(
			context.Background(), &pdpb.PutStoreRequest{
				Header: &pdpb.RequestHeader{ClusterId: suite.pdLeader.GetClusterID()},
				Store: &metapb.Store{
					Id:      i,
					Address: fmt.Sprintf("mock://tikv-%d:%d", i, i),
					State:   metapb.StoreState_Up,
					Version: "7.0.0",
				},
			},
		)
		re.NoError(err)
		re.Empty(resp.GetHeader().GetError())
	}

	stream, err := grpcPDClient.RegionHeartbeat(suite.ctx)
	re.NoError(err)
	defer func() {
		_ = stream.CloseSend()
	}()
	for i := uint64(2); i <= 10; i++ {
		peers := []*metapb.Peer{{Id: i, StoreId: 1}}
		if len(peers) == 0 {
			re.FailNow("peer list should not be empty")
		}
		leaderPeer := peers[0]
		regionReq := &pdpb.RegionHeartbeatRequest{
			Header: testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
			Region: &metapb.Region{
				Id:       i,
				Peers:    peers,
				StartKey: fmt.Appendf(nil, "t%d", i),
				EndKey:   fmt.Appendf(nil, "t%d", i+1),
			},
			Leader:          leaderPeer,
			ApproximateSize: 10 * units.MiB,
		}
		err = stream.Send(regionReq)
		re.NoError(err)
	}

	err = leaderServer.GetRaftCluster().SetStoreLimit(1, storelimit.AddPeer, 60)
	re.NoError(err)
	err = leaderServer.GetRaftCluster().SetStoreLimit(1, storelimit.RemovePeer, 60)
	re.NoError(err)
	err = leaderServer.GetRaftCluster().SetStoreLimit(2, storelimit.AddPeer, 60)
	re.NoError(err)
	err = leaderServer.GetRaftCluster().SetStoreLimit(2, storelimit.RemovePeer, 60)
	re.NoError(err)
	// There is a time window between setting store limit in PD side and capturing the change in scheduling service.
	waitSyncFinish(re, tc, storelimit.AddPeer, 60)
	for i := uint64(1); i <= 5; i++ {
		op := operator.NewTestOperator(2, &metapb.RegionEpoch{}, operator.OpRegion, operator.AddPeer{ToStore: 2, PeerID: 100})
		checkOperatorSuccess(re, oc, op)
	}
	op := operator.NewTestOperator(2, &metapb.RegionEpoch{}, operator.OpRegion, operator.AddPeer{ToStore: 2, PeerID: 100})
	checkOperatorFail(re, oc, op)

	err = leaderServer.GetRaftCluster().SetStoreLimit(2, storelimit.AddPeer, 120)
	re.NoError(err)
	waitSyncFinish(re, tc, storelimit.AddPeer, 120)
	for i := uint64(1); i <= 10; i++ {
		op = operator.NewTestOperator(2, &metapb.RegionEpoch{}, operator.OpRegion, operator.AddPeer{ToStore: 2, PeerID: 100})
		checkOperatorSuccess(re, oc, op)
	}
	err = leaderServer.GetRaftCluster().SetAllStoresLimit(storelimit.AddPeer, 60)
	re.NoError(err)
	waitSyncFinish(re, tc, storelimit.AddPeer, 60)
	for i := uint64(1); i <= 5; i++ {
		op = operator.NewTestOperator(2, &metapb.RegionEpoch{}, operator.OpRegion, operator.AddPeer{ToStore: 2, PeerID: 100})
		checkOperatorSuccess(re, oc, op)
	}
	op = operator.NewTestOperator(2, &metapb.RegionEpoch{}, operator.OpRegion, operator.AddPeer{ToStore: 2, PeerID: 100})
	checkOperatorFail(re, oc, op)

	err = leaderServer.GetRaftCluster().SetStoreLimit(2, storelimit.RemovePeer, 60)
	re.NoError(err)
	waitSyncFinish(re, tc, storelimit.RemovePeer, 60)
	for i := uint64(1); i <= 5; i++ {
		op := operator.NewTestOperator(2, &metapb.RegionEpoch{}, operator.OpRegion, operator.RemovePeer{FromStore: 2})
		checkOperatorSuccess(re, oc, op)
	}
	op = operator.NewTestOperator(2, &metapb.RegionEpoch{}, operator.OpRegion, operator.RemovePeer{FromStore: 2})
	checkOperatorFail(re, oc, op)

	err = leaderServer.GetRaftCluster().SetStoreLimit(2, storelimit.RemovePeer, 120)
	re.NoError(err)
	waitSyncFinish(re, tc, storelimit.RemovePeer, 120)
	for i := uint64(1); i <= 10; i++ {
		op = operator.NewTestOperator(2, &metapb.RegionEpoch{}, operator.OpRegion, operator.RemovePeer{FromStore: 2})
		checkOperatorSuccess(re, oc, op)
	}
	err = leaderServer.GetRaftCluster().SetAllStoresLimit(storelimit.RemovePeer, 60)
	re.NoError(err)
	waitSyncFinish(re, tc, storelimit.RemovePeer, 60)
	for i := uint64(1); i <= 5; i++ {
		op = operator.NewTestOperator(2, &metapb.RegionEpoch{}, operator.OpRegion, operator.RemovePeer{FromStore: 2})
		checkOperatorSuccess(re, oc, op)
	}
	op = operator.NewTestOperator(2, &metapb.RegionEpoch{}, operator.OpRegion, operator.RemovePeer{FromStore: 2})
	checkOperatorFail(re, oc, op)

	setTransferLeaderInLimit := func(rate float64) {
		url := fmt.Sprintf("%s/pd/api/v1/store/2/limit", leaderServer.GetAddr())
		body := fmt.Sprintf(`{"rate":%g,"type":"transfer-leader-in"}`, rate)
		re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, []byte(body), testutil.StatusOK(re)))
	}
	setTransferLeaderInLimit(0.00006)
	waitSyncFinish(re, tc, storelimit.TransferLeaderIn, 0.00006)
	op = operator.NewTestOperator(2, &metapb.RegionEpoch{}, operator.OpLeader,
		operator.TransferLeader{FromStore: 1, ToStore: 2})
	checkOperatorSuccess(re, oc, op)
	op = operator.NewTestOperator(2, &metapb.RegionEpoch{}, operator.OpLeader,
		operator.TransferLeader{FromStore: 1, ToStore: 2})
	checkOperatorFail(re, oc, op)

	setTransferLeaderInLimit(storelimit.Unlimited)
	waitSyncFinish(re, tc, storelimit.TransferLeaderIn, storelimit.Unlimited)
	// Controller admission refreshes the in-memory limiter from the synchronized configuration.
	for range 2 {
		op = operator.NewTestOperator(2, &metapb.RegionEpoch{}, operator.OpLeader,
			operator.TransferLeader{FromStore: 1, ToStore: 2})
		checkOperatorSuccess(re, oc, op)
	}

	// Exhaust an existing limiter, then verify that a scheduling config update
	// refreshes it before the next admission check.
	const exhaustedRate = 0.00006
	err = leaderServer.GetRaftCluster().SetStoreLimit(2, storelimit.AddPeer, exhaustedRate)
	re.NoError(err)
	waitSyncFinish(re, tc, storelimit.AddPeer, exhaustedRate)
	testutil.Eventually(re, func() bool {
		store := tc.GetPrimaryServer().GetCluster().GetStore(2)
		limit, ok := store.GetStoreLimit().(*storelimit.StoreRateLimit)
		return ok && limit.Rate(storelimit.AddPeer) == exhaustedRate/60
	})
	store := tc.GetPrimaryServer().GetCluster().GetStore(2)
	re.True(store.GetStoreLimit().Take(storelimit.RegionInfluence[storelimit.AddPeer], storelimit.AddPeer, coreconstant.Medium))
	re.False(store.IsAvailable(storelimit.AddPeer, coreconstant.Medium))
	err = leaderServer.GetRaftCluster().SetStoreLimit(2, storelimit.AddPeer, 120)
	re.NoError(err)
	waitSyncFinish(re, tc, storelimit.AddPeer, 120)
	testutil.Eventually(re, func() bool {
		store := tc.GetPrimaryServer().GetCluster().GetStore(2)
		limit, ok := store.GetStoreLimit().(*storelimit.StoreRateLimit)
		return ok && limit.Rate(storelimit.AddPeer) == 2.0 && store.IsAvailable(storelimit.AddPeer, coreconstant.Medium)
	})
}

func (suite *serverTestSuite) setStoreLimitVersion(version string) {
	re := suite.Require()
	url := fmt.Sprintf("%s/pd/api/v1/config", suite.pdLeader.GetAddr())
	body := fmt.Sprintf(`{"schedule.store-limit-version":%q}`, version)
	re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, []byte(body), testutil.StatusOK(re)))
}

func (suite *serverTestSuite) TestStoreLimitInitialLoad() {
	re := suite.Require()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, suite.pdLeader.GetAddr())
	defer conn.Close()
	resp, err := grpcPDClient.PutStore(suite.ctx, &pdpb.PutStoreRequest{
		Header: testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
		Store: &metapb.Store{
			Id:      2,
			Address: "mock://tikv-2:2",
			State:   metapb.StoreState_Up,
			Version: "7.0.0",
		},
	})
	re.NoError(err)
	re.Empty(resp.GetHeader().GetError())
	limits := []struct {
		typ  storelimit.Type
		rate float64
	}{
		{storelimit.AddPeer, 120},
		{storelimit.RemovePeer, 180},
		{storelimit.TransferLeaderIn, 240},
	}
	for _, limit := range limits {
		re.NoError(suite.pdLeader.GetRaftCluster().SetStoreLimit(2, limit.typ, limit.rate))
	}

	func() {
		tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
		re.NoError(err)
		defer tc.Destroy()
		// WaitForPrimaryServing sends Region heartbeats that can trigger admission
		// and lazily refresh limiters, masking a missing initial watcher refresh.
		testutil.Eventually(re, func() bool { return tc.GetPrimaryServer() != nil }, testutil.WithWaitFor(10*time.Second))
		store := tc.GetPrimaryServer().GetCluster().GetStore(2)
		re.NotNil(store)
		limiter, ok := store.GetStoreLimit().(*storelimit.StoreRateLimit)
		re.True(ok)
		for _, limit := range limits {
			re.Equal(limit.rate/60, limiter.Rate(limit.typ), limit.typ.String())
		}

		for _, limit := range limits {
			rate := limit.rate + 180
			re.NoError(suite.pdLeader.GetRaftCluster().SetStoreLimit(2, limit.typ, rate))
			testutil.Eventually(re, func() bool { return limiter.Rate(limit.typ) == rate/60 })
		}
	}()

	// Persist v2 before starting a fresh scheduling cluster and assert the
	// initial SlidingWindows limiter before WaitForPrimaryServing sends any
	// heartbeats that could lazily repair it.
	suite.setStoreLimitVersion(storelimit.VersionV2)
	defer suite.setStoreLimitVersion(storelimit.VersionV1)

	tcV2, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tcV2.Destroy()
	testutil.Eventually(re, func() bool { return tcV2.GetPrimaryServer() != nil }, testutil.WithWaitFor(10*time.Second))
	store := tcV2.GetPrimaryServer().GetCluster().GetStore(2)
	re.NotNil(store)
	sw, ok := store.GetStoreLimit().(*storelimit.SlidingWindows)
	re.True(ok)
	re.Equal(int64(100), sw.GetCap())
}

func (suite *serverTestSuite) TestStoreLimitV2() {
	re := suite.Require()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, suite.pdLeader.GetAddr())
	defer conn.Close()
	for i := uint64(1); i <= 2; i++ {
		resp, err := grpcPDClient.PutStore(suite.ctx, &pdpb.PutStoreRequest{
			Header: testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
			Store: &metapb.Store{
				Id:      i,
				Address: fmt.Sprintf("mock://tikv-%d:%d", i, i),
				State:   metapb.StoreState_Up,
				Version: "7.0.0",
			},
		})
		re.NoError(err)
		re.Empty(resp.GetHeader().GetError())
	}
	re.NoError(suite.pdLeader.GetRaftCluster().SetStoreLimit(1, storelimit.AddPeer, 120))
	re.NoError(suite.pdLeader.GetRaftCluster().SetStoreLimit(1, storelimit.RemovePeer, 180))

	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)

	defer suite.setStoreLimitVersion(storelimit.VersionV1)

	cluster := tc.GetPrimaryServer().GetCluster()
	oc := cluster.GetCoordinator().GetOperatorController()
	// Seed two regions on store 1 so we can submit SendSnapshot operators against store 1.
	for _, regionID := range []uint64{101, 102} {
		peer := &metapb.Peer{Id: regionID, StoreId: 1}
		cluster.PutRegion(core.NewRegionInfo(
			&metapb.Region{
				Id:       regionID,
				Peers:    []*metapb.Peer{peer},
				StartKey: fmt.Appendf(nil, "v2-%d", regionID),
				EndKey:   fmt.Appendf(nil, "v2-%d-end", regionID),
			},
			peer,
			core.SetApproximateSize(100),
		))
	}

	// Switch to v2 via PD config API and verify existing stores adopt SlidingWindows.
	suite.setStoreLimitVersion(storelimit.VersionV2)
	var sw *storelimit.SlidingWindows
	testutil.Eventually(re, func() bool {
		store := cluster.GetStore(1)
		if store == nil {
			return false
		}
		var ok bool
		sw, ok = store.GetStoreLimit().(*storelimit.SlidingWindows)
		return ok
	})
	re.Equal(int64(100), sw.GetCap())

	// First 100 MiB SendSnapshot operator saturates the default 100 MiB window;
	// a second low-priority SendSnapshot operator must be rejected while saturated.
	op1 := operator.NewTestOperator(101, &metapb.RegionEpoch{}, operator.OpRegion,
		operator.AddLearner{ToStore: 2, PeerID: 1001, SendStore: 1})
	op1.SetPriorityLevel(coreconstant.Low)
	re.True(oc.AddOperator(op1))
	defer oc.RemoveOperator(op1)

	op2 := operator.NewTestOperator(102, &metapb.RegionEpoch{}, operator.OpRegion,
		operator.AddLearner{ToStore: 2, PeerID: 1002, SendStore: 1})
	op2.SetPriorityLevel(coreconstant.Low)
	re.False(oc.AddOperator(op2))

	// Wait until PD's forwarding client to the standalone scheduling service is connected.
	testutil.Eventually(re, func() bool {
		hbResp, err := grpcPDClient.StoreHeartbeat(suite.ctx, &pdpb.StoreHeartbeatRequest{
			Header: testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
			Stats: &pdpb.StoreStats{
				StoreId:   1,
				Capacity:  100 * units.GiB,
				Available: 80 * units.GiB,
			},
		})
		re.NoError(err)
		re.Empty(hbResp.GetHeader().GetError())
		store := cluster.GetStore(1)
		return store != nil && store.GetStoreStats().GetCapacity() == uint64(100*units.GiB)
	})

	// Send a StoreHeartbeat through PD (forwarded to standalone scheduling) carrying
	// positive SnapshotStats feedback; the v2 window must expand and admit op2.
	hbResp, err := grpcPDClient.StoreHeartbeat(suite.ctx, &pdpb.StoreHeartbeatRequest{
		Header: testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
		Stats: &pdpb.StoreStats{
			StoreId:   1,
			Capacity:  100 * units.GiB,
			Available: 80 * units.GiB,
			SnapshotStats: []*pdpb.SnapshotStat{
				{
					GenerateDurationSec: 4,
					SendDurationSec:     6,
					TotalDurationSec:    12,
				},
			},
		},
	})
	re.NoError(err)
	re.Empty(hbResp.GetHeader().GetError())
	re.Equal(int64(240), sw.GetCap())

	op3 := operator.NewTestOperator(102, &metapb.RegionEpoch{}, operator.OpRegion,
		operator.AddLearner{ToStore: 2, PeerID: 1002, SendStore: 1})
	op3.SetPriorityLevel(coreconstant.Low)
	re.True(oc.AddOperator(op3))
	defer oc.RemoveOperator(op3)

	// A new store registered while store-limit-version=v2 must start with SlidingWindows
	// even before sending any StoreHeartbeat.
	resp, err := grpcPDClient.PutStore(suite.ctx, &pdpb.PutStoreRequest{
		Header: testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
		Store: &metapb.Store{
			Id:      103,
			Address: "mock://tikv-103:103",
			State:   metapb.StoreState_Up,
			Version: "7.0.0",
		},
	})
	re.NoError(err)
	re.Empty(resp.GetHeader().GetError())
	testutil.Eventually(re, func() bool {
		store := cluster.GetStore(103)
		if store == nil {
			return false
		}
		_, ok := store.GetStoreLimit().(*storelimit.SlidingWindows)
		return ok
	})

	// Switching back to v1 restores StoreRateLimit with configured rates.
	suite.setStoreLimitVersion(storelimit.VersionV1)
	testutil.Eventually(re, func() bool {
		store := cluster.GetStore(1)
		if store == nil {
			return false
		}
		limit, ok := store.GetStoreLimit().(*storelimit.StoreRateLimit)
		return ok && limit.Rate(storelimit.AddPeer) == 2.0 && limit.Rate(storelimit.RemovePeer) == 3.0
	})
}

func checkOperatorSuccess(re *require.Assertions, oc *operator.Controller, op *operator.Operator) {
	re.True(oc.AddOperator(op))
	re.True(oc.RemoveOperator(op))
	re.True(op.IsEnd())
	re.Equal(op, oc.GetOperatorStatus(op.RegionID()).Operator)
}

func checkOperatorFail(re *require.Assertions, oc *operator.Controller, op *operator.Operator) {
	re.False(oc.AddOperator(op))
	re.False(oc.RemoveOperator(op))
}

// waitForConfigWatcherReady ensures the config watcher is properly initialized and working
func waitForConfigWatcherReady(re *require.Assertions, tc *tests.TestSchedulingCluster) {
	testutil.Eventually(re, func() bool {
		primaryServer := tc.GetPrimaryServer()
		if primaryServer == nil {
			return false
		}
		cluster := primaryServer.GetCluster()
		if cluster == nil {
			return false
		}
		// Try to get cluster version - if config watcher is working, this should be available
		sharedConfig := cluster.GetSharedConfig()
		if sharedConfig == nil {
			return false
		}
		version := sharedConfig.GetClusterVersion()
		// If we can get a valid cluster version, config watcher is likely working
		return version != nil && version.String() != ""
	})
}

func waitSyncFinish(re *require.Assertions, tc *tests.TestSchedulingCluster, typ storelimit.Type, expectedLimit float64) {
	testutil.Eventually(re, func() bool {
		primaryServer := tc.GetPrimaryServer()
		if primaryServer == nil {
			return false
		}
		cluster := primaryServer.GetCluster()
		if cluster == nil {
			return false
		}
		return cluster.GetSharedConfig().GetStoreLimitByType(2, typ) == expectedLimit
	})
}

type multipleServerTestSuite struct {
	suite.Suite
	ctx              context.Context
	cancel           context.CancelFunc
	cluster          *tests.TestCluster
	pdLeader         *tests.TestServer
	backendEndpoints string
}

func TestMultipleServerTestSuite(t *testing.T) {
	suite.Run(t, new(multipleServerTestSuite))
}

func (suite *multipleServerTestSuite) SetupSuite() {
	var err error
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/cluster/highFrequencyClusterJobs", `return(true)`))
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	suite.cluster, err = tests.NewTestClusterWithKeyspaceGroup(suite.ctx, 2)
	re.NoError(err)

	err = suite.cluster.RunInitialServers()
	re.NoError(err)

	leaderName := suite.cluster.WaitLeader()
	re.NotEmpty(leaderName)
	suite.pdLeader = suite.cluster.GetServer(leaderName)
	suite.backendEndpoints = suite.pdLeader.GetAddr()
	re.NoError(suite.pdLeader.BootstrapCluster())
}

func (suite *multipleServerTestSuite) TearDownSuite() {
	re := suite.Require()
	suite.cluster.Destroy()
	suite.cancel()
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/cluster/highFrequencyClusterJobs"))
}

func (suite *multipleServerTestSuite) TestReElectLeader() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck"))
	}()
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)

	rc := suite.pdLeader.GetServer().GetRaftCluster()
	re.NotNil(rc)
	regionLen := 100
	regions := tests.InitRegions(regionLen)
	for _, region := range regions {
		err = rc.HandleRegionHeartbeat(region)
		re.NoError(err)
	}

	originLeaderName := suite.pdLeader.GetLeader().GetName()
	err = suite.pdLeader.ResignLeader()
	re.NoError(err)
	newLeaderName := suite.cluster.WaitLeader()
	re.NotEqual(originLeaderName, newLeaderName)

	suite.pdLeader = suite.cluster.GetServer(newLeaderName)
	err = suite.pdLeader.ResignLeader()
	re.NoError(err)
	newLeaderName = suite.cluster.WaitLeader()
	re.Equal(originLeaderName, newLeaderName)

	suite.pdLeader = suite.cluster.GetServer(newLeaderName)
	rc = suite.pdLeader.GetServer().GetRaftCluster()
	re.NotNil(rc)
	rc.IsPrepared()
}

func (suite *serverTestSuite) TestPrepareChecker() {
	re := suite.Require()

	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 2, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)

	// Create stores
	s := &server.GrpcServer{Server: suite.pdLeader.GetServer()}
	for i := uint64(1); i <= 3; i++ {
		resp, err := s.PutStore(
			context.Background(), &pdpb.PutStoreRequest{
				Header: &pdpb.RequestHeader{ClusterId: suite.pdLeader.GetClusterID()},
				Store: &metapb.Store{
					Id:      i,
					Address: fmt.Sprintf("mock://tikv-%d:%d", i, i),
					State:   metapb.StoreState_Up,
					Version: "7.0.0",
				},
			},
		)
		re.NoError(err)
		re.Empty(resp.GetHeader().GetError())
	}

	// Send enough regions to satisfy the prepare checker in the initial cluster
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, suite.pdLeader.GetServer().GetAddr())
	defer conn.Close()
	stream, err := grpcPDClient.RegionHeartbeat(suite.ctx)
	re.NoError(err)
	defer func() {
		_ = stream.CloseSend()
	}()

	peers := []*metapb.Peer{
		{Id: 11, StoreId: 1},
		{Id: 22, StoreId: 2},
		{Id: 33, StoreId: 3},
	}
	if len(peers) == 0 {
		re.FailNow("peer list should not be empty")
	}
	leaderPeer := peers[0]

	// Send many regions to ensure the initial scheduling cluster's prepare checker is satisfied
	for i := uint64(1); i <= 100; i++ {
		regionReq := &pdpb.RegionHeartbeatRequest{
			Header: testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
			Region: &metapb.Region{
				Id:       i,
				Peers:    peers,
				StartKey: fmt.Appendf(nil, "k%03d", i),
				EndKey:   fmt.Appendf(nil, "k%03d", i+1),
			},
			Leader:          leaderPeer,
			ApproximateSize: 10 * units.MiB,
			ApproximateKeys: 100,
		}
		err = stream.Send(regionReq)
		re.NoError(err)
	}

	// Wait for the initial cluster's prepare checker to be satisfied
	primary1 := tc.GetPrimaryServer()
	cluster1 := primary1.GetCluster()
	coordinator1 := cluster1.GetCoordinator()
	prepareChecker1 := coordinator1.GetPrepareChecker()

	testutil.Eventually(re, func() bool {
		return prepareChecker1.IsPrepared()
	})

	re.True(prepareChecker1.IsPrepared(), "initial cluster's prepare checker should be prepared")
	re.True(coordinator1.ShouldRun(), "initial cluster's coordinator should run when prepare checker is ready")

	primary1.Close()

	// Wait for a new primary to be elected from the remaining servers
	testutil.Eventually(re, func() bool {
		primary2 := tc.GetPrimaryServer()
		return primary2 != nil && primary2 != primary1
	})

	// Get the new primary server
	primary2 := tc.GetPrimaryServer()
	re.NotNil(primary2)
	testutil.Eventually(re, func() bool {
		addr, exists := suite.pdLeader.GetServer().GetServicePrimaryAddr(suite.ctx, constant.SchedulingServiceName)
		return exists && addr == primary2.GetAddr()
	})

	// Get the current cluster components
	cluster2 := primary2.GetCluster()
	coordinator2 := cluster2.GetCoordinator()
	prepareChecker2 := coordinator2.GetPrepareChecker()

	// After closing, the new scheduling server should NOT be prepared
	// because it hasn't received enough fresh region heartbeats
	re.False(prepareChecker2.IsPrepared())
	re.False(coordinator2.ShouldRun())

	// Collecting 99% of regions must not prepare the new primary.
	for i := uint64(1); i <= 99; i++ {
		regionReq := &pdpb.RegionHeartbeatRequest{
			Header: testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
			Region: &metapb.Region{
				Id:       i,
				Peers:    peers,
				StartKey: fmt.Appendf(nil, "k%03d", i),
				EndKey:   fmt.Appendf(nil, "k%03d", i+1),
			},
			Leader:          leaderPeer,
			ApproximateSize: 10 * units.MiB,
			ApproximateKeys: 100,
		}
		err = stream.Send(regionReq)
		re.NoError(err)
	}

	testutil.Eventually(re, func() bool {
		return cluster2.GetNotFromStorageRegionsCnt() == 99
	})

	// The prepare checker should still be checking and potentially not satisfied
	shouldRun := coordinator2.ShouldRun()
	isPrepared := prepareChecker2.IsPrepared()

	// The coordinator's readiness should be controlled by the prepare checker
	re.False(isPrepared)
	re.False(shouldRun)

	// Collect the last region to satisfy the prepare checker.
	regionReq := &pdpb.RegionHeartbeatRequest{
		Header: testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
		Region: &metapb.Region{
			Id:       100,
			Peers:    peers,
			StartKey: []byte("k100"),
			EndKey:   []byte("k101"),
		},
		Leader:          leaderPeer,
		ApproximateSize: 10 * units.MiB,
		ApproximateKeys: 100,
	}
	err = stream.Send(regionReq)
	re.NoError(err)

	// Finally verify that once prepared, the coordinator should be ready to run
	testutil.Eventually(re, func() bool {
		return prepareChecker2.IsPrepared()
	})

	re.True(coordinator2.ShouldRun())
}

func (suite *serverTestSuite) TestOnlineProgress() {
	re := suite.Require()
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)

	rc := suite.pdLeader.GetServer().GetRaftCluster()
	re.NotNil(rc)
	s := &server.GrpcServer{Server: suite.pdLeader.GetServer()}
	for i := uint64(1); i <= 3; i++ {
		resp, err := s.PutStore(
			context.Background(), &pdpb.PutStoreRequest{
				Header: &pdpb.RequestHeader{ClusterId: suite.pdLeader.GetClusterID()},
				Store: &metapb.Store{
					Id:      i,
					Address: fmt.Sprintf("mock://tikv-%d:%d", i, i),
					State:   metapb.StoreState_Up,
					Version: "7.0.0",
				},
			},
		)
		re.NoError(err)
		re.Empty(resp.GetHeader().GetError())
	}
	regionLen := 1000
	regions := tests.InitRegions(regionLen)
	for _, region := range regions {
		err = rc.HandleRegionHeartbeat(region)
		re.NoError(err)
	}

	statsUpdated := make(chan struct{})
	notifyStatsUpdated := sync.OnceFunc(func() { close(statsUpdated) })
	const statsHook = "github.com/tikv/pd/server/cluster/afterUpdateStoreStats"
	re.NoError(failpoint.EnableCall(statsHook, func(updated *cluster.RaftCluster) {
		if updated == rc {
			notifyStatsUpdated()
		}
	}))
	defer func() { re.NoError(failpoint.Disable(statsHook)) }()
	select {
	case <-statsUpdated:
	case <-time.After(5 * time.Second):
		suite.T().Fatal("store statistics were not updated after the region heartbeats")
	}

	// add a new store
	resp, err := s.PutStore(
		context.Background(), &pdpb.PutStoreRequest{
			Header: &pdpb.RequestHeader{ClusterId: suite.pdLeader.GetClusterID()},
			Store: &metapb.Store{
				Id:      4,
				Address: "mock://tikv-4:4",
				State:   metapb.StoreState_Up,
				Version: "7.0.0",
			},
		},
	)
	re.NoError(err)
	re.Empty(resp.GetHeader().GetError())

	testutil.Eventually(re, func() bool {
		_, err := rc.GetProgressByID(4)
		return err == nil
	})
	for i, r := range regions {
		if i < 50 {
			r = r.Clone()
			r.GetMeta().Peers[2].StoreId = 4
			r.GetMeta().RegionEpoch.ConfVer = 2
			r.GetMeta().RegionEpoch.Version = 2
			err = rc.HandleRegionHeartbeat(r)
			re.NoError(err)
		}
	}
	testutil.Eventually(re, func() bool {
		p, err := rc.GetProgressByID(4)
		return err == nil && p.ProgressPercent != 0 && p.CurrentSpeed != 0 && p.LeftSecond != 0
	})
	p, err := rc.GetProgressByID(4)
	re.Equal("preparing", string(p.Action))
	re.NotEmpty(p.ProgressPercent)
	re.NotEmpty(p.CurrentSpeed)
	re.NotEmpty(p.LeftSecond)
	re.NoError(err)
	suite.TearDownSuite()
	suite.SetupSuite()
}

func (suite *serverTestSuite) TestBatchSplit() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/mcs/scheduling/server/fastUpdateMember", `return(true)`))
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)

	rc := suite.pdLeader.GetServer().GetRaftCluster()
	re.NotNil(rc)
	s := &server.GrpcServer{Server: suite.pdLeader.GetServer()}
	for i := uint64(1); i <= 3; i++ {
		resp, err := s.PutStore(
			context.Background(), &pdpb.PutStoreRequest{
				Header: &pdpb.RequestHeader{ClusterId: suite.pdLeader.GetClusterID()},
				Store: &metapb.Store{
					Id:      i,
					Address: fmt.Sprintf("mock://tikv-%d:%d", i, i),
					State:   metapb.StoreState_Up,
					Version: "7.0.0",
				},
			},
		)
		re.NoError(err)
		re.Empty(resp.GetHeader().GetError())
	}
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, suite.pdLeader.GetServer().GetAddr())
	defer conn.Close()
	stream, err := grpcPDClient.RegionHeartbeat(suite.ctx)
	re.NoError(err)
	defer func() {
		_ = stream.CloseSend()
	}()
	peers := []*metapb.Peer{
		{Id: 11, StoreId: 1},
		{Id: 22, StoreId: 2},
		{Id: 33, StoreId: 3},
	}
	if len(peers) == 0 {
		re.FailNow("peer list should not be empty")
	}
	leaderPeer := peers[0]

	interval := &pdpb.TimeInterval{StartTimestamp: 0, EndTimestamp: 10}
	regionReq := &pdpb.RegionHeartbeatRequest{
		Header:          testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
		Region:          &metapb.Region{Id: 10, Peers: peers, StartKey: []byte("a"), EndKey: []byte("b")},
		Leader:          leaderPeer,
		ApproximateSize: 30 * units.MiB,
		ApproximateKeys: 300,
		Interval:        interval,
		Term:            1,
		CpuUsage:        100,
	}
	err = stream.Send(regionReq)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		region := tc.GetPrimaryServer().GetCluster().GetRegion(10)
		return region != nil && region.GetTerm() == 1 &&
			region.GetApproximateKeys() == 300 && region.GetApproximateSize() == 30 &&
			reflect.DeepEqual(region.GetLeader(), leaderPeer) &&
			reflect.DeepEqual(region.GetInterval(), interval)
	})

	req := &pdpb.AskBatchSplitRequest{
		Header: &pdpb.RequestHeader{
			ClusterId: suite.pdLeader.GetClusterID(),
		},
		Region:     regionReq.GetRegion(),
		SplitCount: 10,
	}

	resp, err := grpcPDClient.AskBatchSplit(suite.ctx, req)
	re.NoError(err)
	re.Empty(resp.GetHeader().GetError())
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/mcs/scheduling/server/fastUpdateMember"))

	suite.TearDownSuite()
	suite.SetupSuite()
}

// TestAffinitySplitNotifications delivers denial and recovery through PD.
func (suite *serverTestSuite) TestAffinitySplitNotifications() {
	re := suite.Require()
	defer func() {
		suite.TearDownSuite()
		suite.SetupSuite()
	}()
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	cluster := tc.WaitForPrimaryServing(re).GetCluster()
	suite.pdLeader.GetPersistOptions().SetAffinityScheduleLimit(4)
	persistConfig(re, suite.pdLeader)

	s := &server.GrpcServer{Server: suite.pdLeader.GetServer()}
	header := testutil.NewRequestHeader(suite.pdLeader.GetClusterID())
	for id := uint64(1); id <= 3; id++ {
		resp, err := s.PutStore(suite.ctx, &pdpb.PutStoreRequest{Header: header, Store: &metapb.Store{
			Id: id, Address: fmt.Sprintf("mock://tikv-%d:%d", id, id), Version: "7.0.0",
			NodeState: metapb.NodeState_Serving, LastHeartbeat: time.Now().UnixNano(),
		}})
		re.NoError(err)
		re.Empty(resp.GetHeader().GetError())
	}
	manager := suite.pdLeader.GetRaftCluster().GetAffinityManager()
	const groupID = "split-notifications"
	re.NoError(manager.CreateAffinityGroups([]affinity.GroupKeyRanges{{
		GroupID: groupID, KeyRanges: []keyutil.KeyRange{testutil.TxnKeyspaceRange([]byte("a"), []byte("c"))},
	}}))
	_, err = manager.UpdateAffinityGroupPeers(groupID, 1, []uint64{1, 2, 3})
	re.NoError(err)

	grpcPDClient, conn := testutil.MustNewGrpcClient(re, suite.pdLeader.GetAddr())
	defer conn.Close()
	stream, err := grpcPDClient.RegionHeartbeat(suite.ctx)
	re.NoError(err)
	defer func() {
		_ = stream.CloseSend()
	}()
	notifications := make(chan *pdpb.RegionHeartbeatResponse, 4)
	go func() {
		for {
			resp, err := stream.Recv()
			if err != nil {
				return
			}
			if split := resp.GetChangeSplit(); split != nil {
				select {
				case notifications <- resp:
				default:
				}
			}
		}
	}()
	peers := []*metapb.Peer{{Id: 11, StoreId: 1}, {Id: 22, StoreId: 2}, {Id: 33, StoreId: 3}}
	regionReq := &pdpb.RegionHeartbeatRequest{
		Header: header, Region: &metapb.Region{Id: 10, Peers: peers, StartKey: testutil.TxnKeyspaceKey([]byte("a")), EndKey: testutil.TxnKeyspaceKey([]byte("b"))},
		Leader: peers[0], ApproximateSize: 5 * units.MiB, ApproximateKeys: 500,
	}
	testutil.Eventually(re, func() bool {
		re.NoError(stream.Send(regionReq))
		region := cluster.GetRegion(10)
		return region != nil && !cluster.GetAffinityManager().AllowSplit(region, pdpb.SplitReason_SIZE)
	})
	splitResp, err := grpcPDClient.AskBatchSplit(suite.ctx, &pdpb.AskBatchSplitRequest{
		Header: header, Region: regionReq.GetRegion(), SplitCount: 1, Reason: pdpb.SplitReason_SIZE,
	})
	re.NoError(err)
	re.Contains(splitResp.GetHeader().GetError().GetMessage(), "cannot split affinity region")
	// Resend unchanged metadata so recovery is exercised without a cache update.
	expectSplit := func(enabled bool) {
		testutil.Eventually(re, func() bool {
			re.NoError(stream.Send(regionReq))
			select {
			case resp := <-notifications:
				re.Equal(uint64(10), resp.GetRegionId())
				re.Equal(peers[0], resp.GetTargetPeer())
				re.Equal(enabled, resp.GetChangeSplit().GetAutoSplitEnabled())
				return true
			default:
				return false
			}
		})
	}
	expectSplit(false)
	re.NoError(manager.DeleteAffinityGroups([]string{groupID}, true))
	expectSplit(true)
}

func (suite *serverTestSuite) TestBatchSplitCompatibility() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/mcs/scheduling/server/fastUpdateMember", `return(true)`))
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)

	rc := suite.pdLeader.GetServer().GetRaftCluster()
	re.NotNil(rc)
	s := &server.GrpcServer{Server: suite.pdLeader.GetServer()}
	for i := uint64(1); i <= 3; i++ {
		resp, err := s.PutStore(
			context.Background(), &pdpb.PutStoreRequest{
				Header: &pdpb.RequestHeader{ClusterId: suite.pdLeader.GetClusterID()},
				Store: &metapb.Store{
					Id:      i,
					Address: fmt.Sprintf("mock://tikv-%d:%d", i, i),
					State:   metapb.StoreState_Up,
					Version: "7.0.0",
				},
			},
		)
		re.NoError(err)
		re.Empty(resp.GetHeader().GetError())
	}
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, suite.pdLeader.GetServer().GetAddr())
	defer conn.Close()
	stream, err := grpcPDClient.RegionHeartbeat(suite.ctx)
	re.NoError(err)
	defer func() {
		_ = stream.CloseSend()
	}()
	peers := []*metapb.Peer{
		{Id: 11, StoreId: 1},
		{Id: 22, StoreId: 2},
		{Id: 33, StoreId: 3},
	}

	interval := &pdpb.TimeInterval{StartTimestamp: 0, EndTimestamp: 10}
	regionReq := &pdpb.RegionHeartbeatRequest{
		Header:          testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
		Region:          &metapb.Region{Id: 10, Peers: peers, StartKey: []byte("a"), EndKey: []byte("b")},
		Leader:          peers[0],
		ApproximateSize: 30 * units.MiB,
		ApproximateKeys: 300,
		Interval:        interval,
		Term:            1,
		CpuUsage:        100,
	}
	err = stream.Send(regionReq)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		region := tc.GetPrimaryServer().GetCluster().GetRegion(10)
		return region != nil && region.GetTerm() == 1 &&
			region.GetApproximateKeys() == 300 && region.GetApproximateSize() == 30 &&
			reflect.DeepEqual(region.GetLeader(), peers[0]) &&
			reflect.DeepEqual(region.GetInterval(), interval)
	})

	req := &pdpb.AskBatchSplitRequest{
		Header: &pdpb.RequestHeader{
			ClusterId: suite.pdLeader.GetClusterID(),
		},
		Region:     regionReq.GetRegion(),
		SplitCount: 10,
	}

	// case 1: The scheduling server is upgraded first, and then the PD server is upgraded.
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/handleAllocIDNonBatch", `return(true)`))
	resp, err := grpcPDClient.AskBatchSplit(suite.ctx, req)
	re.NoError(err)
	allocatedIDs := map[uint64]struct{}{}
	var maxID uint64
	maxID = checkAllocatedID(re, resp, allocatedIDs, maxID)
	re.Len(allocatedIDs, 40)
	// Use the batch AllocID, which means the PD has finished the upgrade.
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/handleAllocIDNonBatch"))
	resp, err = grpcPDClient.AskBatchSplit(suite.ctx, req)
	re.NoError(err)
	maxID = checkAllocatedID(re, resp, allocatedIDs, maxID)
	re.Len(allocatedIDs, 80)

	// case 2: The PD server is downgraded first.
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/handleAllocIDNonBatch", `return(true)`))
	resp, err = grpcPDClient.AskBatchSplit(suite.ctx, req)
	re.NoError(err)
	maxID = checkAllocatedID(re, resp, allocatedIDs, maxID)
	re.Len(allocatedIDs, 120)
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/handleAllocIDNonBatch"))
	// Use the batch AllocID, which means the scheduling server has finished the upgrade.
	resp, err = grpcPDClient.AskBatchSplit(suite.ctx, req)
	re.NoError(err)
	maxID = checkAllocatedID(re, resp, allocatedIDs, maxID)
	re.Len(allocatedIDs, 160)

	// case 3: The PD server is upgraded first, and then the scheduling server is upgraded.
	re.NoError(failpoint.Enable("github.com/tikv/pd/mcs/scheduling/server/allocIDNonBatch", `return(true)`))
	resp, err = grpcPDClient.AskBatchSplit(suite.ctx, req)
	re.NoError(err)
	maxID = checkAllocatedID(re, resp, allocatedIDs, maxID)
	re.Len(allocatedIDs, 200)
	re.NoError(failpoint.Disable("github.com/tikv/pd/mcs/scheduling/server/allocIDNonBatch"))
	// Use the batch AllocID, which means the scheduling server has finished the upgrade.
	resp, err = grpcPDClient.AskBatchSplit(suite.ctx, req)
	re.NoError(err)
	maxID = checkAllocatedID(re, resp, allocatedIDs, maxID)
	re.Len(allocatedIDs, 240)

	// case 4: The scheduling server is downgraded first.
	re.NoError(failpoint.Enable("github.com/tikv/pd/mcs/scheduling/server/allocIDNonBatch", `return(true)`))
	resp, err = grpcPDClient.AskBatchSplit(suite.ctx, req)
	re.NoError(err)
	maxID = checkAllocatedID(re, resp, allocatedIDs, maxID)
	re.Len(allocatedIDs, 280)
	re.NoError(failpoint.Disable("github.com/tikv/pd/mcs/scheduling/server/allocIDNonBatch"))
	// Use the batch AllocID, which means the scheduling server has finished the upgrade.
	resp, err = grpcPDClient.AskBatchSplit(suite.ctx, req)
	re.NoError(err)
	_ = checkAllocatedID(re, resp, allocatedIDs, maxID)
	re.Len(allocatedIDs, 320)

	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/mcs/scheduling/server/fastUpdateMember"))

	suite.TearDownSuite()
	suite.SetupSuite()
}

func checkAllocatedID(re *require.Assertions, resp *pdpb.AskBatchSplitResponse, allocatedIDs map[uint64]struct{}, maxID uint64) uint64 {
	re.Empty(resp.GetHeader().GetError())
	for _, id := range resp.GetIds() {
		_, ok := allocatedIDs[id.NewRegionId]
		re.False(ok)
		re.Greater(id.NewRegionId, maxID)
		maxID = id.NewRegionId
		allocatedIDs[id.NewRegionId] = struct{}{}
		for _, peer := range id.NewPeerIds {
			_, ok := allocatedIDs[peer]
			re.False(ok)
			re.Greater(peer, maxID)
			maxID = peer
			allocatedIDs[peer] = struct{}{}
		}
	}
	return maxID
}

func (suite *serverTestSuite) TestConcurrentBatchSplit() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/mcs/scheduling/server/fastUpdateMember", `return(true)`))
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)

	rc := suite.pdLeader.GetServer().GetRaftCluster()
	re.NotNil(rc)
	s := &server.GrpcServer{Server: suite.pdLeader.GetServer()}
	for i := uint64(1); i <= 3; i++ {
		resp, err := s.PutStore(
			context.Background(), &pdpb.PutStoreRequest{
				Header: &pdpb.RequestHeader{ClusterId: suite.pdLeader.GetClusterID()},
				Store: &metapb.Store{
					Id:      i,
					Address: fmt.Sprintf("mock://tikv-%d:%d", i, i),
					State:   metapb.StoreState_Up,
					Version: "7.0.0",
				},
			},
		)
		re.NoError(err)
		re.Empty(resp.GetHeader().GetError())
	}
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, suite.pdLeader.GetServer().GetAddr())
	defer conn.Close()
	stream, err := grpcPDClient.RegionHeartbeat(suite.ctx)
	re.NoError(err)
	defer func() {
		_ = stream.CloseSend()
	}()
	peers := []*metapb.Peer{
		{Id: 11, StoreId: 1},
		{Id: 22, StoreId: 2},
		{Id: 33, StoreId: 3},
	}

	interval := &pdpb.TimeInterval{StartTimestamp: 0, EndTimestamp: 10}
	regionReq := &pdpb.RegionHeartbeatRequest{
		Header:          testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
		Region:          &metapb.Region{Id: 10, Peers: peers, StartKey: []byte("a"), EndKey: []byte("b")},
		Leader:          peers[0],
		ApproximateSize: 30 * units.MiB,
		ApproximateKeys: 300,
		Interval:        interval,
		Term:            1,
		CpuUsage:        100,
	}
	err = stream.Send(regionReq)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		region := tc.GetPrimaryServer().GetCluster().GetRegion(10)
		return region != nil && region.GetTerm() == 1 &&
			region.GetApproximateKeys() == 300 && region.GetApproximateSize() == 30 &&
			reflect.DeepEqual(region.GetLeader(), peers[0]) &&
			reflect.DeepEqual(region.GetInterval(), interval)
	})

	req := &pdpb.AskBatchSplitRequest{
		Header: &pdpb.RequestHeader{
			ClusterId: suite.pdLeader.GetClusterID(),
		},
		Region:     regionReq.GetRegion(),
		SplitCount: 10,
	}

	// case 1: The scheduling server is upgraded first, PD server has not been upgraded.
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/handleAllocIDNonBatch", `return(true)`))
	suite.checkConcurrentAllocatedID(re, req, grpcPDClient)

	// case 2: The scheduling server is upgraded first, PD server has been upgraded.
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/handleAllocIDNonBatch"))
	suite.checkConcurrentAllocatedID(re, req, grpcPDClient)

	// case 3: The PD server is upgraded first, scheduling server has not been upgraded.
	re.NoError(failpoint.Enable("github.com/tikv/pd/mcs/scheduling/server/allocIDNonBatch", `return(true)`))
	suite.checkConcurrentAllocatedID(re, req, grpcPDClient)

	// case 4: The PD server is upgraded first, scheduling server has been upgraded.
	re.NoError(failpoint.Disable("github.com/tikv/pd/mcs/scheduling/server/allocIDNonBatch"))
	suite.checkConcurrentAllocatedID(re, req, grpcPDClient)

	// case 5: Both the PD server and scheduling server has not been upgraded.
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/handleAllocIDNonBatch", `return(true)`))
	re.NoError(failpoint.Enable("github.com/tikv/pd/mcs/scheduling/server/allocIDNonBatch", `return(true)`))
	suite.checkConcurrentAllocatedID(re, req, grpcPDClient)

	re.NoError(failpoint.Disable("github.com/tikv/pd/server/handleAllocIDNonBatch"))
	re.NoError(failpoint.Disable("github.com/tikv/pd/mcs/scheduling/server/allocIDNonBatch"))
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/mcs/scheduling/server/fastUpdateMember"))

	suite.TearDownSuite()
	suite.SetupSuite()
}

func (suite *serverTestSuite) checkConcurrentAllocatedID(re *require.Assertions, req *pdpb.AskBatchSplitRequest, grpcPDClient pdpb.PDClient) {
	as := assert.New(suite.T())
	var wg sync.WaitGroup
	var allocatedIDs sync.Map
	for range 100 {
		wg.Go(func() {
			resp, err := grpcPDClient.AskBatchSplit(suite.ctx, req)
			if err != nil {
				suite.T().Errorf("ask batch split: %v", err)
				return
			}
			if !as.Empty(resp.GetHeader().GetError()) {
				return
			}
			for _, id := range resp.GetIds() {
				_, ok := allocatedIDs.Load(id.NewRegionId)
				if !as.False(ok) {
					return
				}
				allocatedIDs.Store(id.NewRegionId, struct{}{})
				for _, peer := range id.NewPeerIds {
					_, ok := allocatedIDs.Load(peer)
					if !as.False(ok) {
						return
					}
					allocatedIDs.Store(peer, struct{}{})
				}
			}
		})
	}
	wg.Wait()
	var len int
	allocatedIDs.Range(func(_, _ any) bool {
		len++
		return true
	})
	re.Equal(4000, len)
}

func (suite *serverTestSuite) TestForwardSplitRegion() {
	as := assert.New(suite.T())
	re := suite.Require()
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/changeCoordinatorTicker"))
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)

	s := &server.GrpcServer{Server: suite.pdLeader.GetServer()}

	// Create stores
	for i := uint64(1); i <= 3; i++ {
		resp, err := s.PutStore(
			context.Background(), &pdpb.PutStoreRequest{
				Header: &pdpb.RequestHeader{ClusterId: suite.pdLeader.GetClusterID()},
				Store: &metapb.Store{
					Id:      i,
					Address: fmt.Sprintf("mock://tikv-%d:%d", i, i),
					State:   metapb.StoreState_Up,
					Version: "7.0.0",
				},
			},
		)
		re.NoError(err)
		re.Empty(resp.GetHeader().GetError())
	}

	// Create a region via region heartbeat
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, suite.pdLeader.GetServer().GetAddr())
	defer conn.Close()
	stream, err := grpcPDClient.RegionHeartbeat(suite.ctx)
	re.NoError(err)
	defer func() {
		_ = stream.CloseSend()
	}()

	peers := []*metapb.Peer{
		{Id: 11, StoreId: 1},
		{Id: 22, StoreId: 2},
		{Id: 33, StoreId: 3},
	}

	regionReq := &pdpb.RegionHeartbeatRequest{
		Header: testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
		Region: &metapb.Region{
			Id:       100,
			Peers:    peers,
			StartKey: []byte(""),
			EndKey:   []byte(""),
		},
		Leader:          peers[0],
		ApproximateSize: 100 * units.MiB,
		ApproximateKeys: 1000,
	}
	err = stream.Send(regionReq)
	re.NoError(err)

	// Wait for the region to be created in scheduling cluster
	testutil.Eventually(re, func() bool {
		region := tc.GetPrimaryServer().GetCluster().GetRegion(100)
		return region != nil && region.GetApproximateSize() == 100
	})

	// Test SplitRegions request
	splitReq := &pdpb.SplitRegionsRequest{
		Header: &pdpb.RequestHeader{ClusterId: suite.pdLeader.GetClusterID()},
		SplitKeys: [][]byte{
			[]byte("m"), // Split key in the middle
		},
		RetryLimit: 3,
	}

	go func() {
		// Wait for the split operator to reach the heartbeat stream.
		for {
			resp, err := stream.Recv()
			if !as.NoError(err) {
				return
			}
			if resp.GetSplitRegion() != nil {
				break
			}
		}

		regionReq = &pdpb.RegionHeartbeatRequest{
			Header: testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
			Region: &metapb.Region{
				Id:    100,
				Peers: peers,
				RegionEpoch: &metapb.RegionEpoch{
					Version: 1,
				},
				StartKey: []byte(""),
				EndKey:   []byte("m"),
			},
			Leader:          peers[0],
			ApproximateSize: 100 * units.MiB,
			ApproximateKeys: 1000,
		}
		if !as.NoError(stream.Send(regionReq)) {
			return
		}
		regionReq = &pdpb.RegionHeartbeatRequest{
			Header: testutil.NewRequestHeader(suite.pdLeader.GetClusterID()),
			Region: &metapb.Region{
				Id:    101,
				Peers: peers,
				RegionEpoch: &metapb.RegionEpoch{
					Version: 1,
				},
				StartKey: []byte("m"),
				EndKey:   []byte(""),
			},
			Leader:          peers[0],
			ApproximateSize: 100 * units.MiB,
			ApproximateKeys: 1000,
		}
		as.NoError(stream.Send(regionReq))
	}()

	// Forward SplitRegions request through PD to scheduling service
	splitResp, err := grpcPDClient.SplitRegions(suite.ctx, splitReq)
	re.NoError(err)
	re.Empty(splitResp.GetHeader().GetError())

	// The response should contain the finished percentage
	re.Equal(uint64(100), splitResp.GetFinishedPercentage())
	// Should have regions IDs for the split operation
	re.Equal([]uint64{101}, splitResp.GetRegionsId())
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/changeCoordinatorTicker", `return(true)`))
}

func (suite *serverTestSuite) TestRegionBucketsStoreNotFound() {
	re := suite.Require()
	tc, err := tests.NewTestSchedulingCluster(suite.ctx, 1, suite.cluster)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForPrimaryServing(re)

	addr := strings.TrimPrefix(tc.GetPrimaryServer().GetAddr(), "http://")
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials())) //nolint:staticcheck
	re.NoError(err)
	defer conn.Close()

	schedulingClient := schedulingpb.NewSchedulingClient(conn)
	stream, err := schedulingClient.RegionBuckets(suite.ctx)
	re.NoError(err)

	// Create buckets for a region that doesn't exist in the cluster
	// This will trigger the store == nil condition because GetLeaderStoreByRegionID returns nil
	buckets := &metapb.Buckets{
		RegionId:   999, // Non-existent region ID
		Version:    1,
		Keys:       [][]byte{[]byte("key1"), []byte("key2")},
		PeriodInMs: 1000,
	}

	bucketsReq := &schedulingpb.RegionBucketsRequest{
		Header:  &schedulingpb.RequestHeader{ClusterId: suite.pdLeader.GetClusterID()},
		Buckets: buckets,
	}

	// This should not return an error - the server will log a warning and continue
	err = stream.Send(bucketsReq)
	re.NoError(err)

	// Send another valid request to ensure the stream is still working after the store == nil case
	validBuckets := &metapb.Buckets{
		RegionId:   1000, // Another non-existent region
		Version:    1,
		Keys:       [][]byte{[]byte("key3"), []byte("key4")},
		PeriodInMs: 1000,
	}

	validReq := &schedulingpb.RegionBucketsRequest{
		Header:  &schedulingpb.RequestHeader{ClusterId: suite.pdLeader.GetClusterID()},
		Buckets: validBuckets,
	}

	err = stream.Send(validReq)
	re.NoError(err)
}
