// Copyright 2016 TiKV Project Authors.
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

package cluster_test

import (
	"context"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coreos/go-semver/semver"
	"github.com/docker/go-units"
	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/replication_modepb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/dashboard"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/id"
	"github.com/tikv/pd/pkg/mock/mockid"
	"github.com/tikv/pd/pkg/mock/mockserver"
	sc "github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/statistics"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/syncer"
	"github.com/tikv/pd/pkg/utils/tempurl"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/server"
	"github.com/tikv/pd/server/cluster"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

const (
	initEpochVersion uint64 = 1
	initEpochConfVer uint64 = 1

	testMetaStoreAddr = "mock://tikv-1:12345"
	testStoreAddr     = "mock://tikv-1:1"
)

func TestBootstrap(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)

	err = tc.RunInitialServers()
	re.NoError(err)

	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()

	// IsBootstrapped returns false.
	req := newIsBootstrapRequest(clusterID)
	resp, err := grpcPDClient.IsBootstrapped(context.Background(), req)
	re.NoError(err)
	re.NotNil(resp)
	re.False(resp.GetBootstrapped())

	// Bootstrap the cluster.
	bootstrapCluster(re, clusterID, grpcPDClient)

	// IsBootstrapped returns true.
	req = newIsBootstrapRequest(clusterID)
	resp, err = grpcPDClient.IsBootstrapped(context.Background(), req)
	re.NoError(err)
	re.True(resp.GetBootstrapped())

	// check bootstrapped error.
	reqBoot := newBootstrapRequest(clusterID)
	respBoot, err := grpcPDClient.Bootstrap(context.Background(), reqBoot)
	re.NoError(err)
	re.NotNil(respBoot.GetHeader().GetError())
	re.Equal(pdpb.ErrorType_ALREADY_BOOTSTRAPPED, respBoot.GetHeader().GetError().GetType())
}

func TestDamagedRegion(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)

	err = tc.RunInitialServers()
	re.NoError(err)

	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)
	rc := leaderServer.GetRaftCluster()

	region := &metapb.Region{
		Id:       10,
		StartKey: []byte("abc"),
		EndKey:   []byte("xyz"),
		Peers: []*metapb.Peer{
			{Id: 101, StoreId: 1},
			{Id: 102, StoreId: 2},
			{Id: 103, StoreId: 3},
		},
	}

	// To put region.
	regionInfo := core.NewRegionInfo(region, region.Peers[0], core.SetApproximateSize(30))
	err = tc.HandleRegionHeartbeat(regionInfo)
	re.NoError(err)

	stores := []*pdpb.PutStoreRequest{
		{
			Header: &pdpb.RequestHeader{ClusterId: leaderServer.GetClusterID()},
			Store: &metapb.Store{
				Id:      1,
				Address: "mock://tikv-1:1",
				Version: "2.0.1",
			},
		},
		{
			Header: &pdpb.RequestHeader{ClusterId: leaderServer.GetClusterID()},
			Store: &metapb.Store{
				Id:      2,
				Address: "mock://tikv-2:2",
				Version: "2.0.1",
			},
		},
		{
			Header: &pdpb.RequestHeader{ClusterId: leaderServer.GetClusterID()},
			Store: &metapb.Store{
				Id:      3,
				Address: "mock://tikv-3:3",
				Version: "2.0.1",
			},
		},
	}

	// To put stores.
	svr := &server.GrpcServer{Server: leaderServer.GetServer()}
	for _, store := range stores {
		resp, err := svr.PutStore(context.Background(), store)
		re.NoError(err)
		re.Nil(resp.GetHeader().GetError())
	}

	// To validate remove peer op be added.
	req1 := &pdpb.StoreHeartbeatRequest{
		Header: testutil.NewRequestHeader(clusterID),
		Stats:  &pdpb.StoreStats{StoreId: 2, DamagedRegionsId: []uint64{10}},
	}
	re.Equal(uint64(0), rc.GetOperatorController().OperatorCount(operator.OpAdmin))
	_, err1 := grpcPDClient.StoreHeartbeat(context.Background(), req1)
	re.NoError(err1)
	re.Equal(uint64(1), rc.GetOperatorController().OperatorCount(operator.OpAdmin))
}

func TestRegionStatistics(t *testing.T) {
	re := require.New(t)
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck"))
	}()
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 3)
	defer tc.Destroy()
	re.NoError(err)

	err = tc.RunInitialServers()
	re.NoError(err)

	leaderName := tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)
	rc := leaderServer.GetRaftCluster()

	region := &metapb.Region{
		Id:       10,
		StartKey: []byte("abc"),
		EndKey:   []byte("xyz"),
		Peers: []*metapb.Peer{
			{Id: 101, StoreId: 1},
			{Id: 102, StoreId: 2},
			{Id: 103, StoreId: 3},
			{Id: 104, StoreId: 4, Role: metapb.PeerRole_Learner},
		},
	}

	// To put region.
	regionInfo := core.NewRegionInfo(region, region.Peers[0], core.SetApproximateSize(0))
	err = tc.HandleRegionHeartbeat(regionInfo)
	re.NoError(err)
	regions := rc.GetRegionStatsByType(statistics.LearnerPeer)
	re.Len(regions, 1)

	testutil.Eventually(re, func() bool {
		for name, server := range tc.GetServers() {
			if name == leaderName {
				continue
			}
			synced := server.GetServer().GetBasicCluster().GetRegion(region.Id)
			if synced == nil || !proto.Equal(synced.GetMeta(), region) {
				return false
			}
		}
		return true
	})

	re.NoError(leaderServer.ResignLeader())
	re.NotEqual(tc.WaitLeader(), leaderName)
	leaderServer = tc.GetLeaderServer()
	leaderName = leaderServer.GetServer().Name()
	rc = leaderServer.GetRaftCluster()
	r := rc.GetRegion(region.Id)
	re.NotNil(r)
	re.True(r.LoadedFromSync())
	regions = rc.GetRegionStatsByType(statistics.LearnerPeer)
	re.Empty(regions)
	err = tc.HandleRegionHeartbeat(regionInfo)
	re.NoError(err)
	regions = rc.GetRegionStatsByType(statistics.LearnerPeer)
	re.Len(regions, 1)

	re.NoError(leaderServer.ResignLeader())
	re.NotEqual(leaderName, tc.WaitLeader())
	leaderServer = tc.GetLeaderServer()
	leaderName = leaderServer.GetServer().Name()
	rc = leaderServer.GetRaftCluster()
	re.NotNil(r)
	re.True(r.LoadedFromStorage() || r.LoadedFromSync())
	regions = rc.GetRegionStatsByType(statistics.LearnerPeer)
	re.Empty(regions)
	regionInfo = regionInfo.Clone(core.SetSource(core.Heartbeat), core.SetApproximateSize(30))
	err = tc.HandleRegionHeartbeat(regionInfo)
	re.NoError(err)
	rc = leaderServer.GetRaftCluster()
	r = rc.GetRegion(region.Id)
	re.NotNil(r)
	re.False(r.LoadedFromStorage() && r.LoadedFromSync())

	err = leaderServer.ResignLeader()
	re.NoError(err)
	re.NotEqual(leaderName, tc.WaitLeader())
	leaderServer = tc.GetLeaderServer()
	leaderName = leaderServer.GetServer().Name()
	err = leaderServer.ResignLeader()
	re.NoError(err)
	re.NotEqual(leaderName, tc.WaitLeader())
	rc = tc.GetLeaderServer().GetRaftCluster()
	r = rc.GetRegion(region.Id)
	re.NotNil(r)
	re.False(r.LoadedFromStorage() && r.LoadedFromSync())
	regions = rc.GetRegionStatsByType(statistics.LearnerPeer)
	re.Empty(regions)

	regionInfo = regionInfo.Clone(core.SetSource(core.Heartbeat), core.SetApproximateSize(30))
	err = tc.HandleRegionHeartbeat(regionInfo)
	re.NoError(err)
	regions = rc.GetRegionStatsByType(statistics.LearnerPeer)
	re.Len(regions, 1)
}

func TestStaleRegion(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)

	err = tc.RunInitialServers()
	re.NoError(err)

	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)

	region := &metapb.Region{
		Id:       10,
		StartKey: []byte("abc"),
		EndKey:   []byte("xyz"),
		Peers: []*metapb.Peer{
			{Id: 101, StoreId: 1},
			{Id: 102, StoreId: 2},
			{Id: 103, StoreId: 3},
		},
		RegionEpoch: &metapb.RegionEpoch{
			ConfVer: 10,
			Version: 10,
		},
	}

	// To put region.
	regionInfoA := core.NewRegionInfo(region, region.Peers[0], core.SetApproximateSize(30))
	err = tc.HandleRegionHeartbeat(regionInfoA)
	re.NoError(err)
	regionInfoA = regionInfoA.Clone(core.WithIncConfVer(), core.WithIncVersion())
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/cluster/decEpoch", `return(true)`))
	err = tc.HandleRegionHeartbeat(regionInfoA)
	re.ErrorContains(err, "region is stale")
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/cluster/decEpoch"))
	regionInfoA = regionInfoA.Clone(core.WithIncConfVer(), core.WithIncVersion())
	err = tc.HandleRegionHeartbeat(regionInfoA)
	re.NoError(err)
}

// Ref https://github.com/tikv/pd/issues/9221
func TestConcurrencyGetPutConfig(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)

	err = tc.RunInitialServers()
	re.NoError(err)

	tc.WaitLeader()
	leaderServer := tc.GetServer(tc.GetLeader())
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)
	rc := leaderServer.GetRaftCluster()
	re.NotNil(rc)
	// Get region.
	region := getRegion(re, clusterID, grpcPDClient, []byte("abc"))
	re.Len(region.GetPeers(), 1)
	peer := region.GetPeers()[0]

	wg := sync.WaitGroup{}
	for i := range 10 {
		wg.Go(func() {
			for j := range 100 {
				storeID := peer.GetStoreId()
				client, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
				defer conn.Close()
				store := getStore(re, clusterID, client, storeID)
				store.Address = "mock://tikv-1:1"
				store.Labels = []*metapb.StoreLabel{
					{
						Key:   "testKey",
						Value: "testValue_" + strconv.Itoa(i) + "_" + strconv.Itoa(j),
					},
				}
				_, err := putStore(grpcPDClient, clusterID, store)
				re.NoError(err)
			}
		})
	}
	wg.Wait()
}

func TestGetPutConfig(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)

	err = tc.RunInitialServers()
	re.NoError(err)

	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)
	rc := leaderServer.GetRaftCluster()
	re.NotNil(rc)
	// Get region.
	region := getRegion(re, clusterID, grpcPDClient, []byte("abc"))
	re.Len(region.GetPeers(), 1)
	peer := region.GetPeers()[0]

	// Get region by id.
	regionByID := getRegionByID(re, clusterID, grpcPDClient, region.GetId())
	re.Equal(regionByID, region)

	r := core.NewRegionInfo(region, region.Peers[0], core.SetApproximateSize(30))
	err = tc.HandleRegionHeartbeat(r)
	re.NoError(err)

	// Get store.
	storeID := peer.GetStoreId()
	store := getStore(re, clusterID, grpcPDClient, storeID)

	// Update store.
	store.Address = "mock://tikv-1:1"
	testPutStore(re, clusterID, rc, grpcPDClient, store)

	// Remove store.
	testRemoveStore(re, clusterID, rc, grpcPDClient, store)

	// Update cluster config.
	req := &pdpb.PutClusterConfigRequest{
		Header: testutil.NewRequestHeader(clusterID),
		Cluster: &metapb.Cluster{
			Id:           clusterID,
			MaxPeerCount: 5,
		},
	}
	resp, err := grpcPDClient.PutClusterConfig(context.Background(), req)
	re.NoError(err)
	re.NotNil(resp)
	meta := getClusterConfig(re, clusterID, grpcPDClient)
	re.Equal(uint32(5), meta.GetMaxPeerCount())
}

func testPutStore(re *require.Assertions, clusterID uint64, rc *cluster.RaftCluster, grpcPDClient pdpb.PDClient, store *metapb.Store) {
	// Update store.
	resp, err := putStore(grpcPDClient, clusterID, store)
	re.NoError(err)
	re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())

	updatedStore := getStore(re, clusterID, grpcPDClient, store.GetId())
	re.Equal(store, updatedStore)

	// Update store again.
	resp, err = putStore(grpcPDClient, clusterID, store)
	re.NoError(err)
	re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())

	_, _, err = rc.AllocID(1)
	re.NoError(err)
	id, _, err := rc.AllocID(1)
	re.NoError(err)
	// Put new store with a duplicated address when old store is up will fail.
	resp, err = putStore(grpcPDClient, clusterID, newMetaStore(id, store.GetAddress(), "2.1.0", metapb.StoreState_Up, getTestDeployPath(id)))
	re.NoError(err)
	re.Equal(pdpb.ErrorType_UNKNOWN, resp.GetHeader().GetError().GetType())

	id, _, err = rc.AllocID(1)
	re.NoError(err)
	// Put new store with a duplicated address when old store is offline will fail.
	resetStoreState(re, rc, store.GetId(), metapb.StoreState_Offline)
	resp, err = putStore(grpcPDClient, clusterID, newMetaStore(id, store.GetAddress(), "2.1.0", metapb.StoreState_Up, getTestDeployPath(id)))
	re.NoError(err)
	re.Equal(pdpb.ErrorType_UNKNOWN, resp.GetHeader().GetError().GetType())

	id, _, err = rc.AllocID(1)
	re.NoError(err)
	// Put new store with a duplicated address when old store is tombstone is OK.
	resetStoreState(re, rc, store.GetId(), metapb.StoreState_Tombstone)
	rc.GetStore(store.GetId())
	resp, err = putStore(grpcPDClient, clusterID, newMetaStore(id, store.GetAddress(), "2.1.0", metapb.StoreState_Up, getTestDeployPath(id)))
	re.NoError(err)
	re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())

	id, _, err = rc.AllocID(1)
	re.NoError(err)
	deployPath := getTestDeployPath(id)
	// Put a new store.
	resp, err = putStore(grpcPDClient, clusterID, newMetaStore(id, testMetaStoreAddr, "2.1.0", metapb.StoreState_Up, deployPath))
	re.NoError(err)
	re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
	s := rc.GetStore(id).GetMeta()
	re.Equal(deployPath, s.DeployPath)

	deployPath = fmt.Sprintf("move/test/store%d", id)
	resp, err = putStore(grpcPDClient, clusterID, newMetaStore(id, testMetaStoreAddr, "2.1.0", metapb.StoreState_Up, deployPath))
	re.NoError(err)
	re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
	s = rc.GetStore(id).GetMeta()
	re.Equal(deployPath, s.DeployPath)

	// Put an existed store with duplicated address with other old stores.
	resetStoreState(re, rc, store.GetId(), metapb.StoreState_Up)
	resp, err = putStore(grpcPDClient, clusterID, newMetaStore(store.GetId(), testMetaStoreAddr, "2.1.0", metapb.StoreState_Up, getTestDeployPath(store.GetId())))
	re.NoError(err)
	re.Equal(pdpb.ErrorType_UNKNOWN, resp.GetHeader().GetError().GetType())
}

func getTestDeployPath(storeID uint64) string {
	return fmt.Sprintf("test/store%d", storeID)
}

func resetStoreState(re *require.Assertions, rc *cluster.RaftCluster, storeID uint64, state metapb.StoreState) {
	store := rc.GetStore(storeID)
	re.NotNil(store)
	newStore := store.Clone(core.SetStoreState(metapb.StoreState_Offline, false))
	switch state {
	case metapb.StoreState_Up:
		newStore = newStore.Clone(core.SetStoreState(metapb.StoreState_Up))
	case metapb.StoreState_Tombstone:
		newStore = newStore.Clone(core.SetStoreState(metapb.StoreState_Tombstone))
	default:
	}

	rc.GetBasicCluster().PutStore(newStore)
	switch state {
	case metapb.StoreState_Offline:
		err := rc.SetStoreLimit(storeID, storelimit.RemovePeer, storelimit.Unlimited)
		re.NoError(err)
	case metapb.StoreState_Tombstone:
		re.NoError(rc.RemoveStoreLimit(storeID))
	default:
	}
}

func testStateAndLimit(re *require.Assertions, clusterID uint64, rc *cluster.RaftCluster, grpcPDClient pdpb.PDClient, store *metapb.Store, beforeState metapb.StoreState, run func(*cluster.RaftCluster) error, expectStates ...metapb.StoreState) {
	// prepare
	storeID := store.GetId()
	oc := rc.GetOperatorController()
	// The store can be left tombstoned by a previous call to this helper (the
	// tombstone beforeState block runs it twice on the same store). Production
	// never un-tombstones a store, so don't fake that transition here either --
	// these SetStoreLimit calls only exist to seed a limit before resetStoreState
	// below establishes the state this specific case actually wants to test, and
	// resetStoreState's own Tombstone branch clears any limit anyway, so seeding
	// one is pointless (and rejected by SetStoreLimit) once the store is already
	// tombstoned.
	if store := rc.GetStore(storeID); store == nil || !store.IsRemoved() {
		err := rc.SetStoreLimit(storeID, storelimit.AddPeer, 60)
		re.NoError(err)
		err = rc.SetStoreLimit(storeID, storelimit.RemovePeer, 60)
		re.NoError(err)
	}
	op := operator.NewTestOperator(2, &metapb.RegionEpoch{}, operator.OpRegion, operator.AddPeer{ToStore: storeID, PeerID: 3})
	oc.AddOperator(op)
	op = operator.NewTestOperator(2, &metapb.RegionEpoch{}, operator.OpRegion, operator.RemovePeer{FromStore: storeID})
	oc.AddOperator(op)

	resetStoreState(re, rc, store.GetId(), beforeState)
	_, isOKBefore := rc.GetAllStoresLimit()[storeID]
	// run
	err := run(rc)
	// judge
	_, isOKAfter := rc.GetAllStoresLimit()[storeID]
	if len(expectStates) != 0 {
		re.NoError(err)
		expectState := expectStates[0]
		re.Equal(expectState, getStore(re, clusterID, grpcPDClient, storeID).GetState())
		switch expectState {
		case metapb.StoreState_Offline:
			re.True(isOKAfter)
		case metapb.StoreState_Tombstone:
			re.False(isOKAfter)
		default:
		}
	} else {
		re.Error(err)
		re.Equal(isOKAfter, isOKBefore)
	}
}

func testRemoveStore(re *require.Assertions, clusterID uint64, rc *cluster.RaftCluster, grpcPDClient pdpb.PDClient, store *metapb.Store) {
	rc.GetOpts().SetMaxReplicas(2)
	defer rc.GetOpts().SetMaxReplicas(3)
	{
		beforeState := metapb.StoreState_Up // When store is up
		// Case 1: RemoveStore should be OK;
		testStateAndLimit(re, clusterID, rc, grpcPDClient, store, beforeState, func(cluster *cluster.RaftCluster) error {
			return cluster.RemoveStore(store.GetId(), false)
		}, metapb.StoreState_Offline)
		// Case 2: RemoveStore with physically destroyed should be OK;
		testStateAndLimit(re, clusterID, rc, grpcPDClient, store, beforeState, func(cluster *cluster.RaftCluster) error {
			return cluster.RemoveStore(store.GetId(), true)
		}, metapb.StoreState_Offline)
	}
	{
		beforeState := metapb.StoreState_Offline // When store is offline
		// Case 1: RemoveStore should be OK;
		testStateAndLimit(re, clusterID, rc, grpcPDClient, store, beforeState, func(cluster *cluster.RaftCluster) error {
			return cluster.RemoveStore(store.GetId(), false)
		}, metapb.StoreState_Offline)
		// Case 2: remove store with physically destroyed should be success
		testStateAndLimit(re, clusterID, rc, grpcPDClient, store, beforeState, func(cluster *cluster.RaftCluster) error {
			return cluster.RemoveStore(store.GetId(), true)
		}, metapb.StoreState_Offline)
	}
	{
		beforeState := metapb.StoreState_Tombstone // When store is tombstone
		// Case 1: RemoveStore should should fail;
		testStateAndLimit(re, clusterID, rc, grpcPDClient, store, beforeState, func(cluster *cluster.RaftCluster) error {
			return cluster.RemoveStore(store.GetId(), false)
		})
		// Case 2: RemoveStore with physically destroyed should fail;
		testStateAndLimit(re, clusterID, rc, grpcPDClient, store, beforeState, func(cluster *cluster.RaftCluster) error {
			return cluster.RemoveStore(store.GetId(), true)
		})
	}
	{
		// Put after removed should return tombstone error.
		resp, err := putStore(grpcPDClient, clusterID, store)
		re.NoError(err)
		re.Equal(pdpb.ErrorType_STORE_TOMBSTONE, resp.GetHeader().GetError().GetType())
	}
	{
		// Update after removed should return tombstone error.
		req := &pdpb.StoreHeartbeatRequest{
			Header: testutil.NewRequestHeader(clusterID),
			Stats:  &pdpb.StoreStats{StoreId: store.GetId()},
		}
		resp, err := grpcPDClient.StoreHeartbeat(context.Background(), req)
		re.NoError(err)
		re.Equal(pdpb.ErrorType_STORE_TOMBSTONE, resp.GetHeader().GetError().GetType())
	}
}

// Make sure PD will not panic if it start and stop again and again.
func TestRaftClusterRestart(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)

	err = tc.RunInitialServers()
	re.NoError(err)

	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)

	rc := leaderServer.GetRaftCluster()
	re.NotNil(rc)
	rc.Stop()

	err = rc.Start(leaderServer.GetServer(), false)
	re.NoError(err)

	rc = leaderServer.GetRaftCluster()
	re.NotNil(rc)
	rc.Stop()
}

// Make sure PD will not deadlock if it start and stop again and again.
func TestRaftClusterMultipleRestart(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1, func(conf *config.Config, _ string) {
		conf.LeaderLease = 300
	})
	defer tc.Destroy()
	re.NoError(err)

	err = tc.RunInitialServers()
	re.NoError(err)

	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)
	// add an offline store
	storeID, _, err := leaderServer.GetAllocator().Alloc(1)
	re.NoError(err)
	store := newMetaStore(storeID, "mock://tikv-1:1", "2.1.0", metapb.StoreState_Offline, getTestDeployPath(storeID))
	rc := leaderServer.GetRaftCluster()
	re.NotNil(rc)
	err = rc.PutMetaStore(store)
	re.NoError(err)
	re.NotNil(tc)
	rc.Stop()

	// let the job run at small interval
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/cluster/highFrequencyClusterJobs", `return(true)`))
	for range 100 {
		// See https://github.com/tikv/pd/issues/8543
		rc.Wait()
		err = rc.Start(leaderServer.GetServer(), false)
		re.NoError(err)
		time.Sleep(time.Millisecond)
		rc.Stop()
	}
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/cluster/highFrequencyClusterJobs"))
}

// TestRaftClusterStartTSOJob is used to test whether tso job service is normally closed
// when raft cluster is stopped ahead of time.
// Ref: https://github.com/tikv/pd/issues/8836
func TestRaftClusterStartTSOJob(t *testing.T) {
	re := require.New(t)
	name := "pd1"
	// case 1: normal start
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tc, err := tests.NewTestCluster(ctx, 1, func(conf *config.Config, _ string) {
		conf.LeaderLease = 300
	})
	defer tc.Destroy()
	re.NoError(err)
	re.NoError(tc.RunInitialServers())
	re.NotEmpty(tc.WaitLeader())
	leaderServer := tc.GetLeaderServer()
	re.NotNil(leaderServer)
	err = leaderServer.BootstrapCluster()
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		allocator := tc.GetServer(name).GetServer().GetTSOAllocator()
		return allocator.IsInitialize()
	})
	tc.Destroy()
	cancel()
	// case 2: return ahead of time but no error when start raft cluster
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/cluster/raftClusterReturn", `return(false)`))
	ctx, cancel = context.WithCancel(context.Background())
	tc, err = tests.NewTestCluster(ctx, 1, func(conf *config.Config, _ string) {
		conf.LeaderLease = 300
	})
	re.NoError(err)
	err = tc.RunInitialServers()
	re.NoError(err)
	tc.WaitLeader()
	testutil.Eventually(re, func() bool {
		allocator := tc.GetServer(name).GetServer().GetTSOAllocator()
		return allocator.IsInitialize()
	})
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/cluster/raftClusterReturn"))
	tc.Destroy()
	cancel()
	// case 3: meet error when start raft cluster
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/cluster/raftClusterReturn", `return(true)`))
	ctx, cancel = context.WithCancel(context.Background())
	tc, err = tests.NewTestCluster(ctx, 1, func(conf *config.Config, _ string) {
		conf.LeaderLease = 300
	})
	re.NoError(err)
	err = tc.RunInitialServers()
	re.NoError(err)
	tc.WaitLeader()
	testutil.Eventually(re, func() bool {
		allocator := tc.GetServer(name).GetServer().GetTSOAllocator()
		return !allocator.IsInitialize()
	})
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/cluster/raftClusterReturn"))
	tc.Destroy()
	cancel()
	// case 4: multiple bootstrap in 3 pd cluster
	ctx, cancel = context.WithCancel(context.Background())
	tc, err = tests.NewTestCluster(ctx, 3, func(conf *config.Config, _ string) {
		conf.LeaderLease = 300
	})
	re.NoError(err)
	re.NoError(tc.RunInitialServers())
	re.NotEmpty(tc.WaitLeader())
	leaderServer = tc.GetLeaderServer()
	re.NotNil(leaderServer)
	name = leaderServer.GetLeader().GetName()
	wg := sync.WaitGroup{}
	for range 3 {
		wg.Go(func() {
			err := leaderServer.BootstrapCluster()
			if err != nil {
				// If the error is ErrEtcdTxnConflict, it means there is a temporary failure.
				assert.ErrorContains(t, err, errs.ErrEtcdTxnConflict.GetMsg())
			}
		})
	}
	wg.Wait()
	testutil.Eventually(re, func() bool {
		allocator := leaderServer.GetServer().GetTSOAllocator()
		return allocator.IsInitialize()
	})
	// The campaign loop can transfer leadership to a different peer concurrently,
	// causing this request to time out even though the old leader has stepped down.
	// Check the completed leader change before checking the old TSO allocator.
	err = leaderServer.ResignLeader()
	re.NotEmpty(tc.WaitLeaderChange(name), "resign leader returned: %v", err)
	testutil.Eventually(re, func() bool {
		allocator := tc.GetServer(name).GetServer().GetTSOAllocator()
		return !allocator.IsInitialize()
	})
	tc.Destroy()
	cancel()
}

func newMetaStore(storeID uint64, addr, version string, state metapb.StoreState, deployPath string) *metapb.Store {
	return &metapb.Store{Id: storeID, Address: addr, Version: version, State: state, DeployPath: deployPath}
}

func TestGetPDMembers(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)

	err = tc.RunInitialServers()
	re.NoError(err)

	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	req := &pdpb.GetMembersRequest{Header: testutil.NewRequestHeader(clusterID)}
	resp, err := grpcPDClient.GetMembers(context.Background(), req)
	re.NoError(err)
	re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
	// A more strict test can be found at api/member_test.go
	re.NotEmpty(resp.GetMembers())
}

func TestNotLeader(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 2)
	defer tc.Destroy()
	re.NoError(err)
	re.NoError(tc.RunInitialServers())
	tc.WaitLeader()
	followerServer := tc.GetServer(tc.GetFollower())
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, followerServer.GetAddr())
	defer conn.Close()
	clusterID := followerServer.GetClusterID()
	req := &pdpb.AllocIDRequest{Header: testutil.NewRequestHeader(clusterID)}
	resp, err := grpcPDClient.AllocID(context.Background(), req)
	re.Nil(resp)
	grpcStatus, ok := status.FromError(err)
	re.True(ok)
	re.Equal(codes.Unavailable, grpcStatus.Code())
	re.ErrorContains(errs.ErrNotLeader, grpcStatus.Message())
}

func TestStoreVersionChange(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)

	err = tc.RunInitialServers()
	re.NoError(err)

	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)
	svr := leaderServer.GetServer()
	err = svr.SetClusterVersion("2.0.0")
	re.NoError(err)
	storeID, _, err := leaderServer.GetAllocator().Alloc(1)
	re.NoError(err)
	store := newMetaStore(storeID, "mock://tikv-1:1", "2.1.0", metapb.StoreState_Up, getTestDeployPath(storeID))
	var wg sync.WaitGroup
	entered := make(chan struct{})
	unblock := make(chan struct{})
	release := sync.OnceFunc(func() { close(unblock) })
	var blocked atomic.Bool
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/server/cluster/versionChangeConcurrency", func() {
		if blocked.CompareAndSwap(false, true) {
			close(entered)
			<-unblock
		}
	}))
	defer func() {
		release()
		wg.Wait()
		re.NoError(failpoint.Disable("github.com/tikv/pd/server/cluster/versionChangeConcurrency"))
	}()
	wg.Go(func() {
		resp, err := putStore(grpcPDClient, clusterID, store)
		if err != nil {
			t.Errorf("put store: %v", err)
			return
		}
		assert.Equal(t, pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
	})
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("store-version update did not reach the concurrent write boundary")
	}
	err = svr.SetClusterVersion("1.0.0")
	re.NoError(err)
	release()
	wg.Wait()
	v, err := semver.NewVersion("1.0.0")
	re.NoError(err)
	re.Equal(*v, svr.GetClusterVersion())
}

func TestConcurrentHandleRegion(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	dashboard.SetCheckInterval(30 * time.Minute)
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)
	err = tc.RunInitialServers()
	re.NoError(err)
	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)
	storeAddrs := []string{"mock://tikv-1:0", "mock://tikv-1:1", "mock://tikv-1:2"}
	rc := leaderServer.GetRaftCluster()
	re.NotNil(rc)
	stores := make([]*metapb.Store, 0, len(storeAddrs))
	id := leaderServer.GetAllocator()
	for _, addr := range storeAddrs {
		storeID, _, err := id.Alloc(1)
		re.NoError(err)
		store := newMetaStore(storeID, addr, "2.1.0", metapb.StoreState_Up, getTestDeployPath(storeID))
		stores = append(stores, store)
		resp, err := putStore(grpcPDClient, clusterID, store)
		re.NoError(err)
		re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
	}

	var wg sync.WaitGroup
	// register store and bind stream
	for i, store := range stores {
		req := &pdpb.StoreHeartbeatRequest{
			Header: testutil.NewRequestHeader(clusterID),
			Stats: &pdpb.StoreStats{
				StoreId:   store.GetId(),
				Capacity:  1000 * units.MiB,
				Available: 1000 * units.MiB,
			},
		}
		grpcServer := &server.GrpcServer{Server: leaderServer.GetServer()}
		resp, err := grpcServer.StoreHeartbeat(context.TODO(), req)
		re.NoError(err)
		re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
		stream, err := grpcPDClient.RegionHeartbeat(ctx)
		re.NoError(err)
		peerID, _, err := id.Alloc(1)
		re.NoError(err)
		peer := &metapb.Peer{Id: peerID, StoreId: store.GetId()}
		regionReq := &pdpb.RegionHeartbeatRequest{
			Header: testutil.NewRequestHeader(clusterID),
			Region: &metapb.Region{
				// mock error msg to trigger stream.Recv()
				Id:    0,
				Peers: []*metapb.Peer{peer},
			},
			Leader: peer,
		}
		err = stream.Send(regionReq)
		re.NoError(err)
		// make sure the first store can receive one response(error msg)
		if i == 0 {
			wg.Add(1)
		}
		go func(isReceiver bool) {
			if isReceiver {
				_, err := stream.Recv()
				if !assert.NoError(t, err) {
					wg.Done()
					return
				}
				wg.Done()
			}
			for {
				select {
				case <-ctx.Done():
					return
				default:
					_, err = stream.Recv()
					if err != nil {
						if !assert.ErrorContains(t, err, "code = Canceled") {
							return
						}
					}
				}
			}
		}(i == 0)
	}

	concurrent := 1000
	for i := range concurrent {
		peerID, _, err := id.Alloc(1)
		re.NoError(err)
		regionID, _, err := id.Alloc(1)
		re.NoError(err)
		region := &metapb.Region{
			Id:       regionID,
			StartKey: fmt.Appendf(nil, "%5d", i),
			EndKey:   fmt.Appendf(nil, "%5d", i+1),
			Peers:    []*metapb.Peer{{Id: peerID, StoreId: stores[0].GetId()}},
			RegionEpoch: &metapb.RegionEpoch{
				ConfVer: initEpochConfVer,
				Version: initEpochVersion,
			},
		}
		switch i {
		case 0:
			region.StartKey = []byte("")
		case concurrent - 1:
			region.EndKey = []byte("")
		default:
		}

		wg.Go(func() {
			err := rc.HandleRegionHeartbeat(core.NewRegionInfo(region, region.Peers[0]))
			if err != nil {
				t.Errorf("handle region heartbeat: %v", err)
			}
		})
	}
	wg.Wait()
}

func TestSetScheduleOpt(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)

	err = tc.RunInitialServers()
	re.NoError(err)

	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)

	cfg := config.NewConfig()
	cfg.Schedule.TolerantSizeRatio = 5
	err = cfg.Adjust(nil, false)
	re.NoError(err)
	opt := config.NewPersistOptions(cfg)
	re.NoError(err)

	svr := leaderServer.GetServer()
	scheduleCfg := opt.GetScheduleConfig()
	replicationCfg := svr.GetReplicationConfig()
	persistOptions := svr.GetPersistOptions()
	pdServerCfg := persistOptions.GetPDServerConfig()

	// PUT GET DELETE succeed
	replicationCfg.MaxReplicas = 5
	scheduleCfg.MaxSnapshotCount = 10
	pdServerCfg.UseRegionStorage = true
	typ, labelKey, labelValue := "testTyp", "testKey", "testValue"
	re.NoError(svr.SetScheduleConfig(*scheduleCfg))
	re.NoError(svr.SetPDServerConfig(*pdServerCfg))
	re.NoError(svr.SetLabelProperty(typ, labelKey, labelValue))
	re.NoError(svr.SetReplicationConfig(*replicationCfg))
	re.Equal(5, persistOptions.GetMaxReplicas())
	re.Equal(uint64(10), persistOptions.GetMaxSnapshotCount())
	re.True(persistOptions.IsUseRegionStorage())
	re.Equal("testKey", persistOptions.GetLabelPropertyConfig()[typ][0].Key)
	re.Equal("testValue", persistOptions.GetLabelPropertyConfig()[typ][0].Value)
	re.NoError(svr.DeleteLabelProperty(typ, labelKey, labelValue))
	re.Empty(persistOptions.GetLabelPropertyConfig()[typ])

	// PUT GET failed
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/storage/kv/etcdSaveFailed", `return(true)`))
	replicationCfg.MaxReplicas = 7
	scheduleCfg.MaxSnapshotCount = 20
	pdServerCfg.UseRegionStorage = false
	re.Error(svr.SetScheduleConfig(*scheduleCfg))
	re.Error(svr.SetReplicationConfig(*replicationCfg))
	re.Error(svr.SetPDServerConfig(*pdServerCfg))
	re.Error(svr.SetLabelProperty(typ, labelKey, labelValue))
	re.Equal(5, persistOptions.GetMaxReplicas())
	re.Equal(uint64(10), persistOptions.GetMaxSnapshotCount())
	re.True(persistOptions.GetPDServerConfig().UseRegionStorage)
	re.Empty(persistOptions.GetLabelPropertyConfig()[typ])

	// DELETE failed
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/storage/kv/etcdSaveFailed"))
	re.NoError(svr.SetReplicationConfig(*replicationCfg))
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/storage/kv/etcdSaveFailed", `return(true)`))
	re.Error(svr.DeleteLabelProperty(typ, labelKey, labelValue))
	re.Equal("testKey", persistOptions.GetLabelPropertyConfig()[typ][0].Key)
	re.Equal("testValue", persistOptions.GetLabelPropertyConfig()[typ][0].Value)
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/storage/kv/etcdSaveFailed"))
}

func TestLoadClusterInfo(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)

	err = tc.RunInitialServers()
	re.NoError(err)

	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	svr := leaderServer.GetServer()
	rc := cluster.NewRaftCluster(ctx, svr.GetMember(), svr.GetBasicCluster(), svr.GetStorage(), syncer.NewRegionSyncer(svr), svr.GetClient(), svr.GetHTTPClient(), svr.GetTSOAllocator())

	// Cluster is not bootstrapped.
	err = rc.InitCluster(svr.GetAllocator(), svr.GetPersistOptions(), svr.GetHBStreams(), svr.GetKeyspaceGroupManager())
	re.NoError(err)
	raftCluster, err := rc.LoadClusterInfo()
	re.NoError(err)
	re.Nil(raftCluster)

	testStorage := rc.GetStorage()
	basicCluster := rc.GetBasicCluster()
	// Save meta, stores and regions.
	n := 10
	meta := &metapb.Cluster{Id: 123}
	re.NoError(testStorage.SaveMeta(meta))
	stores := make([]*metapb.Store, 0, n)
	for i := range n {
		store := &metapb.Store{Id: uint64(i)}
		stores = append(stores, store)
	}

	for _, store := range stores {
		re.NoError(testStorage.SaveStoreMeta(store))
	}

	regions := make([]*metapb.Region, 0, n)
	for i := range uint64(n) {
		region := &metapb.Region{
			Id:          i,
			StartKey:    fmt.Appendf(nil, "%20d", i),
			EndKey:      fmt.Appendf(nil, "%20d", i+1),
			RegionEpoch: &metapb.RegionEpoch{Version: 1, ConfVer: 1},
		}
		regions = append(regions, region)
	}

	for _, region := range regions {
		re.NoError(testStorage.SaveRegion(region))
	}
	re.NoError(testStorage.Flush())

	raftCluster = cluster.NewRaftCluster(ctx, svr.GetMember(), basicCluster,
		testStorage, syncer.NewRegionSyncer(svr), svr.GetClient(), svr.GetHTTPClient(), svr.GetTSOAllocator())
	err = raftCluster.InitCluster(mockid.NewIDAllocator(), svr.GetPersistOptions(), svr.GetHBStreams(), svr.GetKeyspaceGroupManager())
	re.NoError(err)
	raftCluster, err = raftCluster.LoadClusterInfo()
	re.NoError(err)
	re.NotNil(raftCluster)

	// Check meta, stores, and regions.
	re.Equal(meta, raftCluster.GetMetaCluster())
	re.Equal(n, raftCluster.GetStoreCount())
	for _, store := range raftCluster.GetMetaStores() {
		re.Equal(stores[store.GetId()], store)
	}
	re.Equal(n, raftCluster.GetTotalRegionCount())
	for _, region := range raftCluster.GetMetaRegions() {
		re.Equal(regions[region.GetId()], region)
	}

	m := 20
	regions = make([]*metapb.Region, 0, n)
	for i := range uint64(m) {
		region := &metapb.Region{
			Id:          i,
			StartKey:    fmt.Appendf(nil, "%20d", i),
			EndKey:      fmt.Appendf(nil, "%20d", i+1),
			RegionEpoch: &metapb.RegionEpoch{Version: 1, ConfVer: 1},
		}
		regions = append(regions, region)
	}

	for _, region := range regions {
		re.NoError(testStorage.SaveRegion(region))
	}
	re.NoError(storage.TryLoadRegionsOnce(ctx, testStorage, raftCluster.GetBasicCluster().PutRegion))
	re.Equal(n, raftCluster.GetTotalRegionCount())
}

func TestTiFlashWithPlacementRules(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1, func(cfg *config.Config, _ string) { cfg.Replication.EnablePlacementRules = false })
	defer tc.Destroy()
	re.NoError(err)
	err = tc.RunInitialServers()
	re.NoError(err)
	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)

	tiflashStore := &metapb.Store{
		Id:      11,
		Address: "mock://tiflash-1:1",
		Labels:  []*metapb.StoreLabel{{Key: "engine", Value: "tiflash"}},
		Version: "v4.1.0",
	}

	// cannot put TiFlash node without placement rules
	resp, err := putStore(grpcPDClient, clusterID, tiflashStore)
	re.NoError(err)
	re.Equal(pdpb.ErrorType_UNKNOWN, resp.GetHeader().GetError().GetType())

	rep := leaderServer.GetConfig().Replication
	rep.EnablePlacementRules = true
	svr := leaderServer.GetServer()
	err = svr.SetReplicationConfig(rep)
	re.NoError(err)
	resp, err = putStore(grpcPDClient, clusterID, tiflashStore)
	re.NoError(err)
	re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
	// test TiFlash store limit
	expect := map[uint64]sc.StoreLimitConfig{11: {AddPeer: 30, RemovePeer: 30, TransferLeaderIn: storelimit.Unlimited}}
	re.Equal(expect, svr.GetScheduleConfig().StoreLimit)

	// cannot disable placement rules with TiFlash nodes
	rep.EnablePlacementRules = false
	err = svr.SetReplicationConfig(rep)
	re.Error(err)
	err = svr.GetRaftCluster().BuryStore(11, true)
	re.NoError(err)
	err = svr.SetReplicationConfig(rep)
	re.NoError(err)
	re.Empty(svr.GetScheduleConfig().StoreLimit)
}

func TestReplicationModeStatus(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1, func(conf *config.Config, _ string) {
		conf.ReplicationMode.ReplicationMode = "dr-auto-sync"
	})

	defer tc.Destroy()
	re.NoError(err)
	err = tc.RunInitialServers()
	re.NoError(err)
	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	req := newBootstrapRequest(clusterID)
	res, err := grpcPDClient.Bootstrap(context.Background(), req)
	re.NoError(err)
	re.Equal(replication_modepb.ReplicationMode_DR_AUTO_SYNC, res.GetReplicationStatus().GetMode()) // check status in bootstrap response
	store := &metapb.Store{Id: 11, Address: "mock://tikv-11:11", Version: "v4.1.0"}
	putRes, err := putStore(grpcPDClient, clusterID, store)
	re.NoError(err)
	re.Equal(replication_modepb.ReplicationMode_DR_AUTO_SYNC, putRes.GetReplicationStatus().GetMode()) // check status in putStore response
	hbReq := &pdpb.StoreHeartbeatRequest{
		Header: testutil.NewRequestHeader(clusterID),
		Stats:  &pdpb.StoreStats{StoreId: store.GetId()},
	}
	hbRes, err := grpcPDClient.StoreHeartbeat(context.Background(), hbReq)
	re.NoError(err)
	re.Equal(replication_modepb.ReplicationMode_DR_AUTO_SYNC, hbRes.GetReplicationStatus().GetMode()) // check status in store heartbeat response
}

func newIsBootstrapRequest(clusterID uint64) *pdpb.IsBootstrappedRequest {
	return &pdpb.IsBootstrappedRequest{
		Header: testutil.NewRequestHeader(clusterID),
	}
}

func newBootstrapRequest(clusterID uint64) *pdpb.BootstrapRequest {
	return &pdpb.BootstrapRequest{
		Header: testutil.NewRequestHeader(clusterID),
		Store:  &metapb.Store{Id: 1, Address: testStoreAddr},
		Region: &metapb.Region{Id: 2, Peers: []*metapb.Peer{{Id: 3, StoreId: 1, Role: metapb.PeerRole_Voter}}},
	}
}

// helper function to check and bootstrap.
func bootstrapCluster(re *require.Assertions, clusterID uint64, grpcPDClient pdpb.PDClient) {
	req := newBootstrapRequest(clusterID)
	resp, err := grpcPDClient.Bootstrap(context.Background(), req)
	re.NoError(err)
	re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
}

func putStore(grpcPDClient pdpb.PDClient, clusterID uint64, store *metapb.Store) (*pdpb.PutStoreResponse, error) {
	return grpcPDClient.PutStore(context.Background(), &pdpb.PutStoreRequest{
		Header: testutil.NewRequestHeader(clusterID),
		Store:  store,
	})
}

func getStore(re *require.Assertions, clusterID uint64, grpcPDClient pdpb.PDClient, storeID uint64) *metapb.Store {
	resp, err := grpcPDClient.GetStore(context.Background(), &pdpb.GetStoreRequest{
		Header:  testutil.NewRequestHeader(clusterID),
		StoreId: storeID,
	})
	re.NoError(err)
	re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
	re.Equal(storeID, resp.GetStore().GetId())
	return resp.GetStore()
}

func getAllStores(ctx context.Context, re *require.Assertions, clusterID uint64, grpcPDClient pdpb.PDClient) []*metapb.Store {
	resp, err := grpcPDClient.GetAllStores(ctx, &pdpb.GetAllStoresRequest{
		Header:                 testutil.NewRequestHeader(clusterID),
		ExcludeTombstoneStores: true,
	})
	re.NoError(err)
	re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
	return resp.GetStores()
}

// requireTxnProtocolVersionRange asserts the txn protocol version range returned
// by the in-memory cache, GetStore and GetAllStores.
func requireTxnProtocolVersionRange(
	ctx context.Context,
	re *require.Assertions,
	rc *cluster.RaftCluster,
	clusterID uint64,
	grpcPDClient pdpb.PDClient,
	storeID uint64,
	expected *metapb.TxnProtocolVersionRange,
) int {
	re.NotNil(rc)
	check := func(store *metapb.Store) {
		actual := store.GetTxnProtocolVersionRange()
		if expected == nil {
			re.Nil(actual)
			return
		}
		re.NotNil(actual)
		re.Equal(expected.GetMin(), actual.GetMin())
		re.Equal(expected.GetMax(), actual.GetMax())
	}
	// The in-memory cache of the PD leader.
	store := rc.GetStore(storeID)
	re.NotNil(store)
	check(store.GetMeta())
	// GetStore.
	check(getStore(re, clusterID, grpcPDClient, storeID))
	// GetAllStores. The range must be carried by the same entry which is returned
	// for the store, so only one match is accepted.
	stored := getAllStores(ctx, re, clusterID, grpcPDClient)
	matches := 0
	for _, s := range stored {
		if s.GetId() != storeID {
			continue
		}
		matches++
		check(s)
	}
	re.Equal(1, matches)
	return len(stored)
}

func newTxnProtocolVersionRangeStore(storeID uint64, addr string, versionRange *metapb.TxnProtocolVersionRange) *metapb.Store {
	store := newMetaStore(storeID, addr, "6.5.0", metapb.StoreState_Up, getTestDeployPath(storeID))
	store.TxnProtocolVersionRange = versionRange
	return store
}

// TestStoreTxnProtocolVersionRange verifies that the txn protocol version range
// reported through PutStore is persisted, returned by the query APIs and
// restored after a PD restart.
//
// The stores use addresses which must not collide with the bootstrapped store
// ("mock://tikv-1:1"), so all of them are derived from the store ID.
func TestStoreTxnProtocolVersionRange(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	dashboard.SetCheckInterval(30 * time.Minute)
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)

	const (
		// Pre-existing stores loaded through LoadStores.
		nilRangeStoreID    uint64 = 2
		emptyRangeStoreID  uint64 = 3
		futureRangeStoreID uint64 = 4
		// The store of which the range is updated through PutStore.
		updateStoreID uint64 = 5
		// The range is cleared on it, and it must stay cleared after the restart.
		clearedStoreID uint64 = 6
		// Stores which are registered through PutStore for the first time.
		newNilRangeStoreID     uint64 = 7
		newEmptyRangeStoreID   uint64 = 8
		newNonZeroRangeStoreID uint64 = 9
	)
	storeAddr := func(storeID uint64) string {
		return fmt.Sprintf("mock://tikv-txn-%d:1", storeID)
	}
	// A non-zero range which is beyond any protocol version known by PD must be
	// stored as is.
	futureRange := &metapb.TxnProtocolVersionRange{Min: 3, Max: 4}
	seeded := map[uint64]*metapb.TxnProtocolVersionRange{
		nilRangeStoreID:    nil,
		emptyRangeStoreID:  {},
		futureRangeStoreID: futureRange,
	}
	re.NoError(tc.RunInitialServers())
	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	// The stores are seeded before the cluster is bootstrapped so that they are
	// loaded through LoadStores when the leader starts the RaftCluster.
	storage := leaderServer.GetServer().GetStorage()
	for storeID, versionRange := range seeded {
		re.NoError(storage.SaveStoreMeta(newTxnProtocolVersionRangeStore(storeID, storeAddr(storeID), versionRange)))
	}

	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)
	rc := leaderServer.GetRaftCluster()
	re.NotNil(rc)

	// The seeded stores are loaded from the storage.
	for storeID, versionRange := range seeded {
		requireTxnProtocolVersionRange(ctx, re, rc, clusterID, grpcPDClient, storeID, versionRange)
	}

	// Registering a store which does not exist yet must carry the reported range
	// as well.
	registerAndCheck := func(storeID uint64, versionRange *metapb.TxnProtocolVersionRange) {
		resp, err := putStore(grpcPDClient, clusterID, newTxnProtocolVersionRangeStore(storeID, storeAddr(storeID), versionRange))
		re.NoError(err)
		re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
		requireTxnProtocolVersionRange(ctx, re, rc, clusterID, grpcPDClient, storeID, versionRange)
	}
	registerAndCheck(newNilRangeStoreID, nil)
	registerAndCheck(newEmptyRangeStoreID, &metapb.TxnProtocolVersionRange{})
	registerAndCheck(newNonZeroRangeStoreID, &metapb.TxnProtocolVersionRange{Min: 1, Max: 2})

	// The range of an existing store follows the last successful PutStore
	// registration. The binary version and the other fields stay unchanged, so
	// the updates below cannot be attributed to a semver change.
	// The ranges which are expected after the updates below, keyed by the store ID.
	expected := make(map[uint64]*metapb.TxnProtocolVersionRange)
	putAndCheck := func(storeID uint64, versionRange *metapb.TxnProtocolVersionRange) {
		store := newTxnProtocolVersionRangeStore(storeID, storeAddr(storeID), versionRange)
		resp, err := putStore(grpcPDClient, clusterID, store)
		re.NoError(err)
		re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
		expected[storeID] = versionRange
		requireTxnProtocolVersionRange(ctx, re, rc, clusterID, grpcPDClient, storeID, versionRange)
	}
	putAndCheck(updateStoreID, &metapb.TxnProtocolVersionRange{Min: 0, Max: 1})
	putAndCheck(updateStoreID, &metapb.TxnProtocolVersionRange{Min: 0, Max: 2})
	// The upper bound is allowed to be lowered to reflect a rollback.
	putAndCheck(updateStoreID, &metapb.TxnProtocolVersionRange{Min: 0, Max: 1})
	// Reporting the same value again is idempotent.
	putAndCheck(updateStoreID, &metapb.TxnProtocolVersionRange{Min: 0, Max: 1})
	// An explicit empty range keeps its presence.
	putAndCheck(updateStoreID, &metapb.TxnProtocolVersionRange{})
	// A missing range clears the previously stored value.
	putAndCheck(updateStoreID, nil)
	// A malformed range is stored as is instead of being normalized.
	putAndCheck(updateStoreID, &metapb.TxnProtocolVersionRange{Min: 2, Max: 1})

	// Cleared ranges must stay cleared, so keep one store untouched afterwards.
	putAndCheck(clearedStoreID, &metapb.TxnProtocolVersionRange{Min: 0, Max: 2})
	putAndCheck(clearedStoreID, nil)

	// The label APIs, which do not carry the range in their own data, must keep
	// the stored range because they clone the whole old metadata.
	putAndCheck(updateStoreID, &metapb.TxnProtocolVersionRange{Min: 0, Max: 2})
	labeledStore := newTxnProtocolVersionRangeStore(updateStoreID, storeAddr(updateStoreID), &metapb.TxnProtocolVersionRange{Min: 0, Max: 2})
	labeledStore.Labels = []*metapb.StoreLabel{{Key: "zone", Value: "z2"}, {Key: "host", Value: "h1"}}
	resp, err := putStore(grpcPDClient, clusterID, labeledStore)
	re.NoError(err)
	re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())

	// The labels are merged with the existing ones, so "host" is kept.
	re.NoError(rc.UpdateStoreLabels(updateStoreID, []*metapb.StoreLabel{{Key: "zone", Value: "z3"}}, false))
	got := getStore(re, clusterID, grpcPDClient, updateStoreID)
	re.Len(got.GetLabels(), 2)
	re.Equal("z3", got.GetLabels()[0].GetValue())
	re.Equal("h1", got.GetLabels()[1].GetValue())
	requireTxnProtocolVersionRange(ctx, re, rc, clusterID, grpcPDClient, updateStoreID, &metapb.TxnProtocolVersionRange{Min: 0, Max: 2})

	re.NoError(rc.DeleteStoreLabel(updateStoreID, "zone"))
	got = getStore(re, clusterID, grpcPDClient, updateStoreID)
	re.Len(got.GetLabels(), 1)
	re.Equal("h1", got.GetLabels()[0].GetValue())
	// All the stores of this test are registered by now, so the count reported by
	// GetAllStores can be captured for the restart check below.
	storeCount := requireTxnProtocolVersionRange(ctx, re, rc, clusterID, grpcPDClient, updateStoreID, &metapb.TxnProtocolVersionRange{Min: 0, Max: 2})
	// The bootstrapped store plus the eight stores created above.
	re.Equal(9, storeCount)

	// Restart the same PD server with its data directory kept.
	re.NoError(leaderServer.Stop())
	re.NoError(leaderServer.Run())
	re.NotEmpty(tc.WaitLeader())
	leaderServer = tc.GetLeaderServer()
	grpcPDClient, conn = testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID = leaderServer.GetClusterID()
	// The RaftCluster is rebuilt asynchronously once the server becomes leader.
	var restartedRC *cluster.RaftCluster
	testutil.Eventually(re, func() bool {
		restartedRC = leaderServer.GetRaftCluster()
		return restartedRC != nil && restartedRC.GetStore(clearedStoreID) != nil
	})
	// Check the store of which the range was cleared first, so that a failed
	// persistence is reported on the missing range instead of on the map lookup.
	// The loop below covers it as well, because its last accepted range was nil.
	requireTxnProtocolVersionRange(ctx, re, restartedRC, clusterID, grpcPDClient, clearedStoreID, nil)
	// The updated store keeps its range.
	for storeID, versionRange := range expected {
		requireTxnProtocolVersionRange(ctx, re, restartedRC, clusterID, grpcPDClient, storeID, versionRange)
	}
	// The stores which are not in the expected map are restored as they were.
	for storeID, versionRange := range seeded {
		if _, ok := expected[storeID]; ok {
			continue
		}
		requireTxnProtocolVersionRange(ctx, re, restartedRC, clusterID, grpcPDClient, storeID, versionRange)
	}
	// The stores which have been registered through PutStore keep the presence
	// and the value which were accepted before the restart.
	requireTxnProtocolVersionRange(ctx, re, restartedRC, clusterID, grpcPDClient, newNilRangeStoreID, nil)
	lastCount := requireTxnProtocolVersionRange(ctx, re, restartedRC, clusterID, grpcPDClient, newEmptyRangeStoreID, &metapb.TxnProtocolVersionRange{})
	requireTxnProtocolVersionRange(ctx, re, restartedRC, clusterID, grpcPDClient, newNonZeroRangeStoreID, &metapb.TxnProtocolVersionRange{Min: 1, Max: 2})
	// No store is lost by the restart.
	re.Equal(storeCount, lastCount)
}

func getRegion(re *require.Assertions, clusterID uint64, grpcPDClient pdpb.PDClient, regionKey []byte) *metapb.Region {
	resp, err := grpcPDClient.GetRegion(context.Background(), &pdpb.GetRegionRequest{
		Header:    testutil.NewRequestHeader(clusterID),
		RegionKey: regionKey,
	})
	re.NoError(err)
	re.NotNil(resp.GetRegion())
	return resp.GetRegion()
}

func getRegionByID(re *require.Assertions, clusterID uint64, grpcPDClient pdpb.PDClient, regionID uint64) *metapb.Region {
	resp, err := grpcPDClient.GetRegionByID(context.Background(), &pdpb.GetRegionByIDRequest{
		Header:   testutil.NewRequestHeader(clusterID),
		RegionId: regionID,
	})
	re.NoError(err)
	re.NotNil(resp.GetRegion())
	return resp.GetRegion()
}

func getClusterConfig(re *require.Assertions, clusterID uint64, grpcPDClient pdpb.PDClient) *metapb.Cluster {
	resp, err := grpcPDClient.GetClusterConfig(context.Background(), &pdpb.GetClusterConfigRequest{
		Header: testutil.NewRequestHeader(clusterID),
	})
	re.NoError(err)
	re.NotNil(resp.GetCluster())
	return resp.GetCluster()
}

func TestOfflineStoreLimit(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	dashboard.SetCheckInterval(30 * time.Minute)
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)
	err = tc.RunInitialServers()
	re.NoError(err)
	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	leaderServer.GetPersistOptions().SetMaxReplicas(1) // ensure it is successful to offline store
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)
	storeAddrs := []string{"127.0.1.1:0", "127.0.1.1:1"}
	rc := leaderServer.GetRaftCluster()
	re.NotNil(rc)
	id := leaderServer.GetAllocator()
	for _, addr := range storeAddrs {
		storeID, _, err := id.Alloc(1)
		re.NoError(err)
		store := newMetaStore(storeID, addr, "4.0.0", metapb.StoreState_Up, getTestDeployPath(storeID))
		resp, err := putStore(grpcPDClient, clusterID, store)
		re.NoError(err)
		re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
	}
	for i := uint64(1); i <= 2; i++ {
		r := &metapb.Region{
			Id: i,
			RegionEpoch: &metapb.RegionEpoch{
				ConfVer: 1,
				Version: 1,
			},
			StartKey: []byte{byte(i + 1)},
			EndKey:   []byte{byte(i + 2)},
			Peers:    []*metapb.Peer{{Id: i + 10, StoreId: i}},
		}
		region := core.NewRegionInfo(r, r.Peers[0], core.SetApproximateSize(10))

		err = rc.HandleRegionHeartbeat(region)
		re.NoError(err)
	}

	oc := rc.GetOperatorController()
	opt := rc.GetOpts()
	opt.SetAllStoresLimit(storelimit.RemovePeer, 1)
	// only can add 5 remove peer operators on store 1
	for i := uint64(1); i <= 5; i++ {
		op := operator.NewTestOperator(1, &metapb.RegionEpoch{ConfVer: 1, Version: 1}, operator.OpRegion, operator.RemovePeer{FromStore: 1})
		re.True(oc.AddOperator(op))
		re.True(oc.RemoveOperator(op))
	}
	op := operator.NewTestOperator(1, &metapb.RegionEpoch{ConfVer: 1, Version: 1}, operator.OpRegion, operator.RemovePeer{FromStore: 1})
	re.False(oc.AddOperator(op))
	re.False(oc.RemoveOperator(op))

	// only can add 5 remove peer operators on store 2
	for i := uint64(1); i <= 5; i++ {
		op := operator.NewTestOperator(2, &metapb.RegionEpoch{ConfVer: 1, Version: 1}, operator.OpRegion, operator.RemovePeer{FromStore: 2})
		re.True(oc.AddOperator(op))
		re.True(oc.RemoveOperator(op))
	}
	op = operator.NewTestOperator(2, &metapb.RegionEpoch{ConfVer: 1, Version: 1}, operator.OpRegion, operator.RemovePeer{FromStore: 2})
	re.False(oc.AddOperator(op))
	re.False(oc.RemoveOperator(op))

	// reset all store limit
	opt.SetAllStoresLimit(storelimit.RemovePeer, 2)

	// only can add 5 remove peer operators on store 2
	for i := uint64(1); i <= 5; i++ {
		op := operator.NewTestOperator(2, &metapb.RegionEpoch{ConfVer: 1, Version: 1}, operator.OpRegion, operator.RemovePeer{FromStore: 2})
		re.True(oc.AddOperator(op))
		re.True(oc.RemoveOperator(op))
	}
	op = operator.NewTestOperator(2, &metapb.RegionEpoch{ConfVer: 1, Version: 1}, operator.OpRegion, operator.RemovePeer{FromStore: 2})
	re.False(oc.AddOperator(op))
	re.False(oc.RemoveOperator(op))

	// offline store 1
	err = rc.SetStoreLimit(1, storelimit.RemovePeer, storelimit.Unlimited)
	re.NoError(err)
	err = rc.RemoveStore(1, false)
	re.NoError(err)

	// can add unlimited remove peer operators on store 1
	for i := uint64(1); i <= 30; i++ {
		op := operator.NewTestOperator(1, &metapb.RegionEpoch{ConfVer: 1, Version: 1}, operator.OpRegion, operator.RemovePeer{FromStore: 1})
		re.True(oc.AddOperator(op))
		re.True(oc.RemoveOperator(op))
	}
}

func TestUpgradeStoreLimit(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	dashboard.SetCheckInterval(30 * time.Minute)
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)
	err = tc.RunInitialServers()
	re.NoError(err)
	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)
	rc := leaderServer.GetRaftCluster()
	re.NotNil(rc)
	store := newMetaStore(1, "127.0.1.1:0", "4.0.0", metapb.StoreState_Up, "test/store1")
	resp, err := putStore(grpcPDClient, clusterID, store)
	re.NoError(err)
	re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
	r := &metapb.Region{
		Id: 1,
		RegionEpoch: &metapb.RegionEpoch{
			ConfVer: 1,
			Version: 1,
		},
		StartKey: []byte{byte(2)},
		EndKey:   []byte{byte(3)},
		Peers:    []*metapb.Peer{{Id: 11, StoreId: uint64(1)}},
	}
	region := core.NewRegionInfo(r, r.Peers[0], core.SetApproximateSize(10))

	err = rc.HandleRegionHeartbeat(region)
	re.NoError(err)

	// restart PD
	// Here we use an empty storelimit to simulate the upgrade progress.
	scheduleCfg := rc.GetScheduleConfig().Clone()
	scheduleCfg.StoreLimit = map[uint64]sc.StoreLimitConfig{}
	re.NoError(leaderServer.GetServer().SetScheduleConfig(*scheduleCfg))
	err = leaderServer.Stop()
	re.NoError(err)
	err = leaderServer.Run()
	re.NoError(err)

	oc := rc.GetOperatorController()
	// only can add 5 remove peer operators on store 1
	for i := uint64(1); i <= 5; i++ {
		op := operator.NewTestOperator(1, &metapb.RegionEpoch{ConfVer: 1, Version: 1}, operator.OpRegion, operator.RemovePeer{FromStore: 1})
		re.True(oc.AddOperator(op))
		re.True(oc.RemoveOperator(op))
	}
	op := operator.NewTestOperator(1, &metapb.RegionEpoch{ConfVer: 1, Version: 1}, operator.OpRegion, operator.RemovePeer{FromStore: 1})
	re.False(oc.AddOperator(op))
	re.False(oc.RemoveOperator(op))
}

func TestStaleTermHeartbeat(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	dashboard.SetCheckInterval(30 * time.Minute)
	tc, err := tests.NewTestCluster(ctx, 1)
	re.NoError(err)
	defer tc.Destroy()
	err = tc.RunInitialServers()
	re.NoError(err)
	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)
	storeAddrs := []string{"127.0.1.1:0", "127.0.1.1:1", "127.0.1.1:2"}
	rc := leaderServer.GetRaftCluster()
	re.NotNil(rc)
	peers := make([]*metapb.Peer, 0, len(storeAddrs))
	id := leaderServer.GetAllocator()
	for _, addr := range storeAddrs {
		storeID, _, err := id.Alloc(1)
		re.NoError(err)
		peerID, _, err := id.Alloc(1)
		re.NoError(err)
		store := newMetaStore(storeID, addr, "3.0.0", metapb.StoreState_Up, getTestDeployPath(storeID))
		resp, err := putStore(grpcPDClient, clusterID, store)
		re.NoError(err)
		re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
		peers = append(peers, &metapb.Peer{
			Id:      peerID,
			StoreId: storeID,
		})
	}

	regionReq := &pdpb.RegionHeartbeatRequest{
		Header: testutil.NewRequestHeader(clusterID),
		Region: &metapb.Region{
			Id:       1,
			Peers:    peers,
			StartKey: []byte{byte(2)},
			EndKey:   []byte{byte(3)},
			RegionEpoch: &metapb.RegionEpoch{
				ConfVer: 2,
				Version: 1,
			},
		},
		Leader:          peers[0],
		Term:            5,
		ApproximateSize: 10,
	}
	flowRoundDivisor := core.GetFlowRoundDivisorByDigit(leaderServer.GetConfig().PDServerCfg.FlowRoundByDigit)
	region := core.RegionFromHeartbeat(regionReq, flowRoundDivisor)
	err = rc.HandleRegionHeartbeat(region)
	re.NoError(err)

	// Transfer leader
	regionReq.Term = 6
	regionReq.Leader = peers[1]
	region = core.RegionFromHeartbeat(regionReq, flowRoundDivisor)
	err = rc.HandleRegionHeartbeat(region)
	re.NoError(err)

	// issue #3379
	regionReq.KeysWritten = uint64(18446744073709551615)  // -1
	regionReq.BytesWritten = uint64(18446744073709550602) // -1024
	region = core.RegionFromHeartbeat(regionReq, flowRoundDivisor)
	re.Equal(uint64(0), region.GetKeysWritten())
	re.Equal(uint64(0), region.GetBytesWritten())
	err = rc.HandleRegionHeartbeat(region)
	re.NoError(err)

	// Stale heartbeat, update check should fail
	regionReq.Term = 5
	regionReq.Leader = peers[0]
	region = core.RegionFromHeartbeat(regionReq, flowRoundDivisor)
	err = rc.HandleRegionHeartbeat(region)
	re.Error(err)

	// Allow regions that are created by unsafe recover to send a heartbeat, even though they
	// are considered "stale" because their conf ver and version are both equal to 1.
	regionReq.Region.RegionEpoch.ConfVer = 1
	region = core.RegionFromHeartbeat(regionReq, flowRoundDivisor)
	err = rc.HandleRegionHeartbeat(region)
	re.NoError(err)
}

func TestTransferLeaderForScheduler(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	// Repeated transfers can trigger the campaign frequency check and an extra
	// etcd leader transfer while this test is transferring leadership back.
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck", `return(true)`))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck"))
	}()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/changeCoordinatorTicker", `return(true)`))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/changeCoordinatorTicker"))
	}()
	tc, err := tests.NewTestCluster(ctx, 2)
	defer tc.Destroy()
	re.NoError(err)
	err = tc.RunInitialServers()
	re.NoError(err)
	leader := tc.WaitLeader()
	re.NotEmpty(leader)

	// start
	leaderServer := tc.GetLeaderServer()
	re.NoError(leaderServer.BootstrapCluster())
	rc := leaderServer.GetServer().GetRaftCluster()
	re.NotNil(rc)

	storesNum := 2
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	for i := 1; i <= storesNum; i++ {
		store := &metapb.Store{
			Id:      uint64(i),
			Address: fmt.Sprintf("mock://tikv-%d:%d", i, i),
		}
		resp, err := putStore(grpcPDClient, leaderServer.GetClusterID(), store)
		re.NoError(err)
		re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
	}
	// region heartbeat
	id := leaderServer.GetAllocator()
	putRegionWithLeader(re, rc, id, 1)

	schedulersNum := len(sc.DefaultSchedulers)
	testutil.Eventually(re, func() bool {
		return len(rc.GetCoordinator().GetSchedulersController().GetSchedulerNames()) == schedulersNum
	})
	re.True(leaderServer.GetRaftCluster().IsPrepared())
	// Add evict leader scheduler
	tests.MustAddScheduler(re, leaderServer.GetAddr(), types.EvictLeaderScheduler.String(), map[string]any{
		"store_id": 1,
	})
	tests.MustAddScheduler(re, leaderServer.GetAddr(), types.EvictLeaderScheduler.String(), map[string]any{
		"store_id": 2,
	})
	// Check scheduler updated.
	schedulersNum += 1
	schedulersController := rc.GetCoordinator().GetSchedulersController()
	testutil.Eventually(re, func() bool {
		return len(schedulersController.GetSchedulerNames()) == schedulersNum
	})
	checkEvictLeaderSchedulerExist(re, schedulersController, true)
	checkEvictLeaderStoreIDs(re, schedulersController, []uint64{1, 2})

	// transfer PD leader to another PD
	err = leaderServer.ResignLeader()
	leader = tc.WaitLeaderChange(leader)
	re.NotEmpty(leader, "resign leader returned: %v", err)
	leaderServer = tc.GetServer(leader)
	rc1 := leaderServer.GetRaftCluster()
	re.NotNil(rc1)

	// region heartbeat
	id = leaderServer.GetAllocator()
	putRegionWithLeader(re, rc1, id, 1)
	testutil.Eventually(re, func() bool {
		return rc1.GetCoordinator().AreSchedulersInitialized()
	})
	// Check scheduler updated.
	schedulersController = rc1.GetCoordinator().GetSchedulersController()
	testutil.Eventually(re, func() bool {
		return len(schedulersController.GetSchedulerNames()) == schedulersNum
	})
	checkEvictLeaderSchedulerExist(re, schedulersController, true)
	checkEvictLeaderStoreIDs(re, schedulersController, []uint64{1, 2})

	// transfer PD leader back to the previous PD
	err = leaderServer.ResignLeader()
	leader = tc.WaitLeaderChange(leader)
	re.NotEmpty(leader, "resign leader returned: %v", err)
	leaderServer = tc.GetServer(leader)
	rc = leaderServer.GetRaftCluster()
	re.NotNil(rc)
	// region heartbeat
	id = leaderServer.GetAllocator()
	putRegionWithLeader(re, rc, id, 1)
	testutil.Eventually(re, func() bool {
		return rc.GetCoordinator().AreSchedulersInitialized()
	})
	// Check scheduler updated
	schedulersController = rc.GetCoordinator().GetSchedulersController()
	testutil.Eventually(re, func() bool {
		return len(schedulersController.GetSchedulerNames()) == schedulersNum
	})
	checkEvictLeaderSchedulerExist(re, schedulersController, true)
	checkEvictLeaderStoreIDs(re, schedulersController, []uint64{1, 2})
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

func putRegionWithLeader(re *require.Assertions, rc *cluster.RaftCluster, id id.Allocator, storeID uint64) {
	for i := range 3 {
		regionID, _, err := id.Alloc(1)
		re.NoError(err)
		peerID, _, err := id.Alloc(1)
		re.NoError(err)
		region := &metapb.Region{
			Id:       regionID,
			Peers:    []*metapb.Peer{{Id: peerID, StoreId: storeID}},
			StartKey: []byte{byte(i)},
			EndKey:   []byte{byte(i + 1)},
		}
		err = rc.HandleRegionHeartbeat(core.NewRegionInfo(region, region.Peers[0], core.SetSource(core.Heartbeat)))
		re.NoError(err)
	}

	testutil.Eventually(re, func() bool {
		return rc.GetStore(storeID).GetLeaderCount() == 3
	})
	re.Equal(3, rc.GetStore(storeID).GetLeaderCount())
}

func checkMinResolvedTS(re *require.Assertions, rc *cluster.RaftCluster, expect uint64) {
	re.Eventually(func() bool {
		ts := rc.GetMinResolvedTS()
		return expect == ts
	}, time.Second*10, time.Millisecond*50)
}

func checkStoreMinResolvedTS(re *require.Assertions, rc *cluster.RaftCluster, expectTS, storeID uint64) {
	re.Eventually(func() bool {
		ts := rc.GetStoreMinResolvedTS(storeID)
		return expectTS == ts
	}, time.Second*10, time.Millisecond*50)
}

func checkMinResolvedTSFromStorage(re *require.Assertions, rc *cluster.RaftCluster, expect uint64) {
	re.Eventually(func() bool {
		ts2, err := rc.GetStorage().LoadMinResolvedTS()
		re.NoError(err)
		return expect == ts2
	}, time.Second*10, time.Millisecond*50)
}

func setMinResolvedTSPersistenceInterval(re *require.Assertions, rc *cluster.RaftCluster, svr *server.Server, interval time.Duration) {
	cfg := rc.GetPDServerConfig().Clone()
	cfg.MinResolvedTSPersistenceInterval = typeutil.NewDuration(interval)
	err := svr.SetPDServerConfig(*cfg)
	re.NoError(err)
}

func TestMinResolvedTS(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster.DefaultMinResolvedTSPersistenceInterval = time.Millisecond
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)
	err = tc.RunInitialServers()
	re.NoError(err)
	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	id := leaderServer.GetAllocator()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)
	rc := leaderServer.GetRaftCluster()
	re.NotNil(rc)
	svr := leaderServer.GetServer()
	addStoreAndCheckMinResolvedTS := func(re *require.Assertions, isTiflash bool, minResolvedTS, expect uint64) uint64 {
		storeID, _, err := id.Alloc(1)
		re.NoError(err)
		store := &metapb.Store{
			Id:      storeID,
			Version: "v6.0.0",
			Address: "mock://tikv-1:" + strconv.Itoa(int(storeID)),
		}
		if isTiflash {
			store.Labels = []*metapb.StoreLabel{{Key: "engine", Value: "tiflash"}}
		}
		resp, err := putStore(grpcPDClient, clusterID, store)
		re.NoError(err)
		re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
		req := &pdpb.ReportMinResolvedTsRequest{
			Header:        testutil.NewRequestHeader(clusterID),
			StoreId:       storeID,
			MinResolvedTs: minResolvedTS,
		}
		_, err = grpcPDClient.ReportMinResolvedTS(context.Background(), req)
		re.NoError(err)
		ts := rc.GetMinResolvedTS()
		re.Equal(expect, ts)
		return storeID
	}

	// default run job
	re.NotZero(rc.GetPDServerConfig().MinResolvedTSPersistenceInterval.Duration)
	setMinResolvedTSPersistenceInterval(re, rc, svr, 0)
	re.Equal(time.Duration(0), rc.GetPDServerConfig().MinResolvedTSPersistenceInterval.Duration)

	// case1: cluster is no initialized
	// min resolved ts should be not available
	status, err := rc.LoadClusterStatus()
	re.NoError(err)
	re.False(status.IsInitialized)
	store1TS := uint64(233)
	store1 := addStoreAndCheckMinResolvedTS(re, false /* not tiflash */, store1TS, math.MaxUint64)

	// case2: add leader peer to store1 but no run job
	// min resolved ts should be zero
	putRegionWithLeader(re, rc, id, store1)
	checkMinResolvedTS(re, rc, 0)

	// case3: add leader peer to store1 and run job
	// min resolved ts should be store1TS
	setMinResolvedTSPersistenceInterval(re, rc, svr, time.Millisecond)
	checkMinResolvedTS(re, rc, store1TS)
	checkMinResolvedTSFromStorage(re, rc, store1TS)

	// case4: add tiflash store
	// min resolved ts should no change
	addStoreAndCheckMinResolvedTS(re, true /* is tiflash */, 0, store1TS)

	// case5: add new store with lager min resolved ts
	// min resolved ts should no change
	store3TS := store1TS + 10
	store3 := addStoreAndCheckMinResolvedTS(re, false /* not tiflash */, store3TS, store1TS)
	putRegionWithLeader(re, rc, id, store3)

	// case6: set store1 to tombstone
	// min resolved ts should change to store 3
	resetStoreState(re, rc, store1, metapb.StoreState_Tombstone)
	checkMinResolvedTS(re, rc, store3TS)
	checkMinResolvedTSFromStorage(re, rc, store3TS)
	checkStoreMinResolvedTS(re, rc, store3TS, store3)
	// check no-exist store
	checkStoreMinResolvedTS(re, rc, math.MaxUint64, 100)

	// case7: add a store with leader peer but no report min resolved ts
	// min resolved ts should be no change
	store4 := addStoreAndCheckMinResolvedTS(re, false /* not tiflash */, 0, store3TS)
	putRegionWithLeader(re, rc, id, store4)
	checkMinResolvedTS(re, rc, store3TS)
	checkMinResolvedTSFromStorage(re, rc, store3TS)
	resetStoreState(re, rc, store4, metapb.StoreState_Tombstone)

	// case8: set min resolved ts persist interval to zero
	// although min resolved ts increase, it should be not persisted until job running.
	store5TS := store3TS + 10
	setMinResolvedTSPersistenceInterval(re, rc, svr, 0)
	store5 := addStoreAndCheckMinResolvedTS(re, false /* not tiflash */, store5TS, store3TS)
	resetStoreState(re, rc, store3, metapb.StoreState_Tombstone)
	putRegionWithLeader(re, rc, id, store5)
	checkMinResolvedTS(re, rc, store3TS)
	setMinResolvedTSPersistenceInterval(re, rc, svr, time.Millisecond)
	checkMinResolvedTS(re, rc, store5TS)
	checkStoreMinResolvedTS(re, rc, store5TS, store5)
}

// See https://github.com/tikv/pd/issues/4941
func TestTransferLeaderBack(t *testing.T) {
	re := require.New(t)
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck"))
	}()
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 2)
	defer tc.Destroy()
	re.NoError(err)
	err = tc.RunInitialServers()
	re.NoError(err)
	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	svr := leaderServer.GetServer()
	rc := cluster.NewRaftCluster(ctx, svr.GetMember(), svr.GetBasicCluster(),
		svr.GetStorage(), syncer.NewRegionSyncer(svr), svr.GetClient(),
		svr.GetHTTPClient(), svr.GetTSOAllocator())
	err = rc.InitCluster(svr.GetAllocator(), svr.GetPersistOptions(), svr.GetHBStreams(), svr.GetKeyspaceGroupManager())
	re.NoError(err)
	storage := rc.GetStorage()
	meta := &metapb.Cluster{Id: 123}
	re.NoError(storage.SaveMeta(meta))
	n := 4
	stores := make([]*metapb.Store, 0, n)
	for i := 1; i <= n; i++ {
		store := &metapb.Store{Id: uint64(i), State: metapb.StoreState_Up}
		stores = append(stores, store)
	}

	for _, store := range stores {
		re.NoError(storage.SaveStoreMeta(store))
	}
	rc, err = rc.LoadClusterInfo()
	re.NoError(err)
	re.NotNil(rc)
	// offline a store
	re.NoError(rc.RemoveStore(1, false))
	re.Equal(metapb.StoreState_Offline, rc.GetStore(1).GetState())

	// transfer PD leader to another PD
	err = tc.ResignLeader()
	re.NoError(err)
	leader := tc.WaitLeader()
	re.NotEmpty(leader)
	leaderServer = tc.GetLeaderServer()
	svr1 := leaderServer.GetServer()
	rc1 := svr1.GetRaftCluster()
	re.NoError(err)
	re.NotNil(rc1)

	// tombstone a store, and remove its record
	re.NoError(rc1.BuryStore(1, false))
	re.NoError(rc1.RemoveTombStoneRecords())

	// transfer PD leader back to the previous PD
	err = tc.ResignLeader()
	re.NoError(err)
	leader = tc.WaitLeader()
	re.NotEmpty(leader)
	leaderServer = tc.GetLeaderServer()
	svr = leaderServer.GetServer()
	rc = svr.GetRaftCluster()
	re.NotNil(rc)

	// check store count
	re.Equal(meta, rc.GetMetaCluster())
	re.Equal(3, rc.GetStoreCount())
}

func TestExternalTimestamp(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)
	fname := testutil.InitTempFileLogger(t, "debug")
	defer os.RemoveAll(fname)
	err = tc.RunInitialServers()
	re.NoError(err)
	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()
	bootstrapCluster(re, clusterID, grpcPDClient)
	rc := leaderServer.GetRaftCluster()
	store := &metapb.Store{
		Id:      1,
		Version: "v6.0.0",
		Address: "mock://tikv-1:" + strconv.Itoa(int(1)),
	}
	resp, err := putStore(grpcPDClient, clusterID, store)
	re.NoError(err)
	re.Equal(pdpb.ErrorType_OK, resp.GetHeader().GetError().GetType())
	id := leaderServer.GetAllocator()
	putRegionWithLeader(re, rc, id, 1)

	ts := uint64(233)
	{ // case1: set external timestamp
		req := &pdpb.SetExternalTimestampRequest{
			Header:    testutil.NewRequestHeader(clusterID),
			Timestamp: ts,
		}
		_, err = grpcPDClient.SetExternalTimestamp(context.Background(), req)
		re.NoError(err)

		req2 := &pdpb.GetExternalTimestampRequest{
			Header: testutil.NewRequestHeader(clusterID),
		}
		resp2, err := grpcPDClient.GetExternalTimestamp(context.Background(), req2)
		re.NoError(err)
		re.Equal(ts, resp2.GetTimestamp())
	}

	{ // case2: set external timestamp less than now
		req := &pdpb.SetExternalTimestampRequest{
			Header:    testutil.NewRequestHeader(clusterID),
			Timestamp: ts - 1,
		}
		_, err = grpcPDClient.SetExternalTimestamp(context.Background(), req)
		re.NoError(err)

		req2 := &pdpb.GetExternalTimestampRequest{
			Header: testutil.NewRequestHeader(clusterID),
		}
		resp2, err := grpcPDClient.GetExternalTimestamp(context.Background(), req2)
		re.NoError(err)
		re.Equal(ts, resp2.GetTimestamp())
	}

	{ // case3: set external timestamp larger than global ts
		tsoClient, err := grpcPDClient.Tso(ctx)
		re.NoError(err)
		defer func() {
			err = tsoClient.CloseSend()
			re.NoError(err)
		}()
		// get external ts
		req := &pdpb.GetExternalTimestampRequest{
			Header: testutil.NewRequestHeader(clusterID),
		}
		resp, err := grpcPDClient.GetExternalTimestamp(context.Background(), req)
		re.NoError(err)
		ts = resp.GetTimestamp()
		// get global ts
		req2 := &pdpb.TsoRequest{
			Header: testutil.NewRequestHeader(clusterID),
			Count:  1,
		}
		re.NoError(tsoClient.Send(req2))
		resp2, err := tsoClient.Recv()
		re.NoError(err)
		globalTS := resp2.GetTimestamp()
		// set external ts larger than global ts
		unexpectedTS := tsoutil.ComposeTS(globalTS.Physical+1000, 0) // add 1000ms to avoid test running too slow
		req3 := &pdpb.SetExternalTimestampRequest{
			Header:    testutil.NewRequestHeader(clusterID),
			Timestamp: unexpectedTS,
		}
		_, err = grpcPDClient.SetExternalTimestamp(context.Background(), req3)
		re.NoError(err)
		// get external ts again
		req4 := &pdpb.GetExternalTimestampRequest{
			Header: testutil.NewRequestHeader(clusterID),
		}
		resp4, err := grpcPDClient.GetExternalTimestamp(context.Background(), req4)
		re.NoError(err)
		// get global ts again
		req5 := &pdpb.TsoRequest{
			Header: testutil.NewRequestHeader(clusterID),
			Count:  1,
		}
		re.NoError(tsoClient.Send(req5))
		resp5, err := tsoClient.Recv()
		re.NoError(err)
		currentGlobalTS := tsoutil.GenerateTS(resp5.GetTimestamp())
		// check external ts should not be larger than global ts
		re.Equal(1, tsoutil.CompareTimestampUint64(unexpectedTS, currentGlobalTS))
		re.Equal(ts, resp4.GetTimestamp())
	}
}

func TestPatrolRegionConfigChange(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)
	fname := testutil.InitTempFileLogger(t, "debug")
	err = tc.RunInitialServers()
	re.NoError(err)
	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	re.NoError(leaderServer.BootstrapCluster())
	for i := 1; i <= 3; i++ {
		store := &metapb.Store{
			Id:            uint64(i),
			State:         metapb.StoreState_Up,
			NodeState:     metapb.NodeState_Serving,
			LastHeartbeat: time.Now().UnixNano(),
		}
		tests.MustPutStore(re, tc, store)
	}
	for i := 1; i <= 200; i++ {
		startKey := fmt.Appendf(nil, "%04d", i*2-1)
		endKey := fmt.Appendf(nil, "%04d", i*2)
		tests.MustPutRegion(re, tc, uint64(i), uint64(i%3+1), startKey, endKey)
	}
	checkLog(re, fname, "coordinator starts patrol regions")

	// test change patrol region interval
	schedule := leaderServer.GetConfig().Schedule
	schedule.PatrolRegionInterval = typeutil.NewDuration(99 * time.Millisecond)
	err = leaderServer.GetServer().SetScheduleConfig(schedule)
	re.NoError(err)
	checkLog(re, fname, "starts patrol regions with new interval")

	// test change patrol region worker count
	schedule = leaderServer.GetConfig().Schedule
	schedule.PatrolRegionWorkerCount = 8
	err = leaderServer.GetServer().SetScheduleConfig(schedule)
	re.NoError(err)
	checkLog(re, fname, "starts patrol regions with new workers count")

	// test change schedule halt
	schedule = leaderServer.GetConfig().Schedule
	schedule.HaltScheduling = true
	err = leaderServer.GetServer().SetScheduleConfig(schedule)
	re.NoError(err)
	checkLog(re, fname, "skip patrol regions due to scheduling is halted")
}

func checkLog(re *require.Assertions, fname, expect string) {
	testutil.Eventually(re, func() bool {
		b, err := os.ReadFile(fname)
		re.NoError(err)
		l := string(b)
		return strings.Contains(l, expect)
	})
	err := os.Truncate(fname, 0)
	re.NoError(err)
}

func TestFollowerExitSyncTime(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1)
	defer tc.Destroy()
	re.NoError(err)
	err = tc.RunInitialServers()
	re.NoError(err)
	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	re.NoError(leaderServer.BootstrapCluster())

	tempDir := t.TempDir()
	rs, err := storage.NewRegionStorageWithLevelDBBackend(ctx, tempDir, nil)
	re.NoError(err)
	defer re.NoError(rs.Close())

	server := mockserver.NewMockServer(
		ctx,
		&pdpb.Member{MemberId: 1, Name: "test", ClientUrls: []string{tempurl.Alloc()}},
		nil,
		storage.NewCoreStorage(storage.NewStorageWithMemoryBackend(), rs),
		core.NewBasicCluster(),
	)
	s := syncer.NewRegionSyncer(server)
	s.StartSyncWithLeader(leaderServer.GetAddr())
	testutil.Eventually(re, s.IsRunning)

	// Record the time when exiting sync
	startTime := time.Now()

	// Simulate leader change scenario
	// Directly call StopSyncWithLeader to simulate exit
	s.StopSyncWithLeader()

	// Calculate time difference
	elapsedTime := time.Since(startTime)

	// Assert that the sync exit time is within expected range
	re.Less(elapsedTime, time.Second)
}

func TestPutStoreInvalidEngineLabel(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1)
	re.NoError(err)
	defer tc.Destroy()

	err = tc.RunInitialServers()
	re.NoError(err)
	tc.WaitLeader()
	leaderServer := tc.GetLeaderServer()
	grpcPDClient, conn := testutil.MustNewGrpcClient(re, leaderServer.GetAddr())
	defer conn.Close()
	clusterID := leaderServer.GetClusterID()

	// Bootstrap cluster first
	bootstrapCluster(re, clusterID, grpcPDClient)

	testCases := []struct {
		name        string
		engineValue string
		expectError bool
	}{
		{"empty engine label", "", false},
		{"tikv engine", core.EngineTiKV, false},
		{"tiflash engine", core.EngineTiFlash, false},
		{"tiflash_compute engine", core.EngineTiFlashCompute, false},
		{"invalid engine value", "invalid_engine", true},
		{"case sensitive TiKV", "TiKV", true},
		{"case sensitive TiFlash", "TiFlash", true},
	}

	for i, tc := range testCases {
		t.Run(tc.name, func(_ *testing.T) {
			store := &metapb.Store{
				Id:      uint64(100 + i),
				Address: fmt.Sprintf("mock://tikv-%d:%d", 100+i, 100+i),
				Version: "2.0.1",
			}
			if tc.engineValue != "" {
				store.Labels = []*metapb.StoreLabel{
					{Key: core.EngineKey, Value: tc.engineValue},
				}
			}

			resp, err := putStore(grpcPDClient, clusterID, store)
			re.NoError(err)
			if tc.expectError {
				re.NotNil(resp.GetHeader().GetError())
				re.Contains(resp.GetHeader().GetError().GetMessage(), "invalid store engine label value")
			} else {
				re.Nil(resp.GetHeader().GetError())
			}
		})
	}
}
