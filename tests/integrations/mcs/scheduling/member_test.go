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

package scheduling

import (
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/mock/mockhbstream"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/tests"
)

// firstMemberPDLeader makes the first member in PD's membership scan the leader,
// so stopping it exercises the failed probe before any live member can be found.
func firstMemberPDLeader(t *testing.T, pd *tests.TestCluster) *tests.TestServer {
	t.Helper()
	re := require.New(t)
	leaderName := pd.WaitLeader()
	re.NotEmpty(leaderName)
	leader := pd.GetServer(leaderName)
	members, err := etcdutil.ListEtcdMembers(t.Context(), leader.GetEtcdClient())
	re.NoError(err)
	re.Len(members.Members, 3)
	for i := 1; i < len(members.Members); i++ {
		re.Less(members.Members[i-1].ID, members.Members[i].ID)
	}
	firstID := members.Members[0].ID
	if leader.GetServerID() != firstID {
		testutil.Eventually(re, func() bool {
			return leader.MoveEtcdLeader(leader.GetServerID(), firstID) == nil
		})
		leaderName = pd.WaitLeaderChange(leaderName)
		re.NotEmpty(leaderName)
		leader = pd.GetServer(leaderName)
	}
	re.Equal(firstID, leader.GetServerID())
	t.Logf("PD leader %s is the first member in the scan: %x", leaderName, firstID)
	return leader
}

func TestAllocIDAfterFirstPDMemberStops(t *testing.T) {
	re := require.New(t)
	pd, err := tests.NewTestClusterWithKeyspaceGroup(t.Context(), 3)
	re.NoError(err)
	t.Cleanup(pd.Destroy)
	re.NoError(pd.RunInitialServers())
	leader := firstMemberPDLeader(t, pd)
	leaderName := pd.WaitLeader()
	re.NotEmpty(leaderName)
	re.NoError(leader.BootstrapCluster())
	tc, err := tests.NewTestSchedulingCluster(t.Context(), 1, pd)
	re.NoError(err)
	t.Cleanup(tc.Destroy)
	primary := tc.WaitForPrimaryServing(re)
	pd.SetSchedulingCluster(tc)
	cluster := primary.GetCluster()
	before := retryAllocID(re, cluster)
	re.NotZero(before)
	// The scheduling etcd client starts with the leader as its only endpoint.
	// Stopping the leader before it learns the other members would make the
	// member list itself fail, which is a different failure from the one under test.
	testutil.Eventually(re, func() bool {
		return len(primary.GetClient().Endpoints()) > 1
	})

	rc := leader.GetRaftCluster()
	testutil.Eventually(re, func() bool {
		return rc.IsServiceIndependent(constant.SchedulingServiceName) && !rc.IsSchedulingCacheResetPending()
	})

	target, err := url.Parse(primary.GetAddr())
	re.NoError(err)
	proxy := httputil.NewSingleHostReverseProxy(target)
	var allowReset atomic.Bool
	var attempts atomic.Int32
	resetServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		if !allowReset.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(resetServer.Close)
	for _, server := range pd.GetServers() {
		backend := server.GetServer()
		testutil.Eventually(re, func() bool {
			addr, ok := backend.GetServicePrimaryAddr(t.Context(), constant.SchedulingServiceName)
			return ok && addr == primary.GetAddr()
		})
		backend.SetServicePrimaryAddr(constant.SchedulingServiceName, resetServer.URL)
	}
	peers := []*metapb.Peer{{Id: 11, StoreId: 1}, {Id: 22, StoreId: 2}}
	region := core.NewRegionInfo(&metapb.Region{Id: 42, Peers: peers, RegionEpoch: &metapb.RegionEpoch{}}, peers[0])
	cluster.PutStore(core.NewStoreInfo(&metapb.Store{Id: 2}, core.SetLastHeartbeatTS(time.Now())))
	primary.GetPersistConfig().SetHaltScheduling(true, "test")
	cluster.PutRegion(region)
	cluster.SetPrepared()
	coordinator := cluster.GetCoordinator()
	stream := mockhbstream.NewHeartbeatStream()
	coordinator.GetHeartbeatStreams().BindStream(1, stream)
	op := operator.NewTestOperator(region.GetID(), region.GetRegionEpoch(), operator.OpLeader|operator.OpAdmin,
		operator.TransferLeader{FromStore: 1, ToStore: 2})
	re.True(coordinator.GetOperatorController().AddOperator(op))
	for range 2 {
		// Observe creation and a retry from the real notifier before the reset.
		testutil.Eventually(re, func() bool { return stream.Recv() != nil })
	}
	re.Error(rc.ResetPreparedAndResetRegionCache(t.Context()))
	re.Positive(attempts.Load(), "the remote reset must have been attempted")
	re.True(rc.IsSchedulingCacheResetPending())
	re.True(cluster.IsPrepared())
	re.NotNil(cluster.GetRegion(region.GetID()))
	re.NoError(rc.HandleRegionHeartbeat(region.Clone(core.SetSource(core.Heartbeat))))
	_, err = rc.HandleAskSplit(&pdpb.AskSplitRequest{Region: region.GetMeta()})
	re.NoError(err, "pending remote invalidation must not reject split ID allocation")
	_, err = rc.HandleAskBatchSplit(&pdpb.AskBatchSplitRequest{Region: region.GetMeta(), SplitCount: 1, Reason: pdpb.SplitReason_SIZE})
	re.NoError(err)
	attempted := attempts.Load()
	testutil.Eventually(re, func() bool { return attempts.Load() > attempted })
	re.NotNil(rc.GetRegion(region.GetID()), "failed retries must retain recollected metadata")

	re.NoError(leader.Stop())
	re.NotEmpty(pd.WaitLeaderChange(leaderName))
	newLeader := pd.GetLeaderServer()
	rc = newLeader.GetRaftCluster()
	re.True(rc.IsSchedulingCacheResetPending(), "a new PD leader must invalidate a surviving scheduling cache")
	re.Same(cluster, primary.GetCluster(), "the scheduling primary must survive the PD leader change")
	re.True(cluster.IsPrepared())
	re.NotNil(cluster.GetRegion(region.GetID()))
	// AllocID failures trigger membership checks. The first probe must time out
	// so the same scan can reach the new leader, without the one-minute ticker.
	testutil.Eventually(re, func() bool {
		id, _, err := cluster.AllocID(1)
		return err == nil && id > before
	}, testutil.WithWaitFor(15*time.Second))
	re.NoError(rc.HandleRegionHeartbeat(region.Clone(core.SetSource(core.Heartbeat))))
	allowReset.Store(true)
	testutil.Eventually(re, func() bool { return !rc.IsSchedulingCacheResetPending() })
	re.NotNil(rc.GetRegion(region.GetID()), "successful retries must retain recollected metadata")
	re.False(cluster.IsPrepared())
	re.Nil(cluster.GetRegion(region.GetID()))
	// Three seconds spans the notifier's two-second transfer-leader retry.
	re.Never(func() bool { return op.Status() != operator.STARTED }, 3*time.Second, 10*time.Millisecond)
	re.Same(op, coordinator.GetOperatorController().GetOperator(region.GetID()))

	coordinator.GetHeartbeatStreams().BindStream(1, stream)
	tests.MustPutRegionInfo(re, pd, region.Clone(core.SetSource(core.Heartbeat)))
	testutil.Eventually(re, func() bool { return stream.Recv() != nil && cluster.IsPrepared() })
	re.Same(op, coordinator.GetOperatorController().GetOperator(region.GetID()))
	re.NoError(rc.Start(newLeader.GetServer(), false))
	re.False(rc.IsSchedulingCacheResetPending(), "starting an already running cluster must not request another reset")
	re.True(cluster.IsPrepared())
	re.NotNil(cluster.GetRegion(region.GetID()))
}
