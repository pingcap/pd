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
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/tsopb"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/mcs/discovery"
	tso "github.com/tikv/pd/pkg/mcs/tso/server"
	tsoapi "github.com/tikv/pd/pkg/mcs/tso/server/apis/v1"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/tempurl"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
	"github.com/tikv/pd/tests/integrations/mcs/utils"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

type tsoServerTestSuite struct {
	suite.Suite
	ctx              context.Context
	cancel           context.CancelFunc
	cluster          *tests.TestCluster
	pdLeader         *tests.TestServer
	backendEndpoints string
}

func TestTSOServerTestSuite(t *testing.T) {
	suite.Run(t, new(tsoServerTestSuite))
}

func (suite *tsoServerTestSuite) SetupSuite() {
	var err error
	re := suite.Require()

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

func (suite *tsoServerTestSuite) TearDownSuite() {
	suite.cluster.Destroy()
	suite.cancel()
}

func (suite *tsoServerTestSuite) TestTSOServerStartAndStopNormally() {
	defer func() {
		if r := recover(); r != nil {
			suite.T().Log("Recovered from an unexpected panic", r)
			suite.T().Errorf("Expected no panic, but something bad occurred with")
		}
	}()

	re := suite.Require()
	s, cleanup := tests.StartSingleTSOTestServer(suite.ctx, re, suite.backendEndpoints, tempurl.Alloc())

	defer cleanup()
	testutil.Eventually(re, func() bool {
		return s.IsServing()
	}, testutil.WithWaitFor(5*time.Second), testutil.WithTickInterval(50*time.Millisecond))

	// Test registered GRPC Service
	cc, err := grpc.DialContext(suite.ctx, s.GetAddr(), grpc.WithTransportCredentials(insecure.NewCredentials())) //nolint:staticcheck
	re.NoError(err)
	cc.Close()

	url := s.GetAddr() + tsoapi.APIPathPrefix + "/admin/reset-ts"
	// Test reset ts
	input := []byte(`{"tso":"121312", "force-use-larger":true}`)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, input,
		testutil.StatusOK(re), testutil.StringContain(re, "Reset ts successfully"))
	re.NoError(err)

	// Test reset ts with invalid tso
	input = []byte(`{}`)
	err = testutil.CheckPostJSON(tests.TestDialClient, suite.backendEndpoints+"/pd/api/v1/admin/reset-ts", input,
		testutil.StatusNotOK(re), testutil.StringContain(re, "invalid tso value"))
	re.NoError(err)
}

// TestTSOStreamWhenPrimaryCloses checks that while the TSO primary closes, a TSO stream to it
// fails with the leader-change error rather than "server not started", so that the client
// looks for the new primary instead of reconnecting to the closing server.
func (suite *tsoServerTestSuite) TestTSOStreamWhenPrimaryCloses() {
	re := suite.Require()
	s, cleanup := tests.StartSingleTSOTestServer(suite.ctx, re, suite.backendEndpoints, tempurl.Alloc())
	defer cleanup()
	testutil.Eventually(re, s.IsServing)

	cc, err := grpc.NewClient(strings.TrimPrefix(s.GetAddr(), "http://"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	re.NoError(err)
	defer cc.Close()
	stream, err := tsopb.NewTSOClient(cc).Tso(suite.ctx)
	re.NoError(err)
	req := &tsopb.TsoRequest{Header: &tsopb.RequestHeader{ClusterId: keypath.ClusterID()}, Count: 1}
	re.NoError(stream.Send(req))
	_, err = stream.Recv()
	re.NoError(err)

	closed := make(chan struct{})
	go func() {
		defer close(closed)
		s.Close()
	}()
	// The stream keeps the gRPC server from stopping gracefully until it fails, so the
	// requests reach the server through all of Close until the first error.
	for err == nil {
		// Once the stream fails, Send only reports io.EOF, and Recv returns its status.
		_ = stream.Send(req)
		_, err = stream.Recv()
	}
	re.NotContains(err.Error(), "server not started")
	re.Contains(err.Error(), "not leader")
	<-closed
	re.True(s.IsClosed())
}

func (suite *tsoServerTestSuite) TestParticipantStartWithAdvertiseListenAddr() {
	re := suite.Require()

	cfg := tso.NewConfig()
	cfg.BackendEndpoints = suite.backendEndpoints
	cfg.ListenAddr = tempurl.Alloc()
	cfg.AdvertiseListenAddr = tempurl.Alloc()
	cfg, err := tso.GenerateConfig(cfg)
	re.NoError(err)

	// Setup the logger.
	err = tests.InitLogger(cfg.Log, cfg.Logger, cfg.LogProps, cfg.Security.RedactInfoLog)
	re.NoError(err)

	s, cleanup, err := tests.NewTSOTestServer(suite.ctx, cfg)
	re.NoError(err)
	defer cleanup()
	testutil.Eventually(re, func() bool {
		return s.IsServing()
	}, testutil.WithWaitFor(5*time.Second), testutil.WithTickInterval(50*time.Millisecond))

	member, err := s.GetMember(constant.DefaultKeyspaceID, constant.DefaultKeyspaceGroupID)
	re.NoError(err)
	re.Equal(fmt.Sprintf("%s-%05d", cfg.AdvertiseListenAddr, constant.DefaultKeyspaceGroupID), member.Name())
}

func TestTSOPath(t *testing.T) {
	re := require.New(t)
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/skipKeyspaceRegionCheck", "return"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/server/skipKeyspaceRegionCheck"))
	}()
	checkTSOPath(re, true /*isKeyspaceGroupEnabled*/)
	checkTSOPath(re, false /*isKeyspaceGroupEnabled*/)
}

func checkTSOPath(re *require.Assertions, isKeyspaceGroupEnabled bool) {
	var (
		cluster *tests.TestCluster
		err     error
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if isKeyspaceGroupEnabled {
		cluster, err = tests.NewTestClusterWithKeyspaceGroup(ctx, 1, func(conf *config.Config, _ string) {
			conf.Microservice.EnableTSODynamicSwitching = false
		})
	} else {
		cluster, err = tests.NewTestCluster(ctx, 1)
	}
	re.NoError(err)
	defer cluster.Destroy()
	err = cluster.RunInitialServers()
	re.NoError(err)
	leaderName := cluster.WaitLeader()
	re.NotEmpty(leaderName)
	pdLeader := cluster.GetServer(leaderName)
	re.NoError(pdLeader.BootstrapCluster())
	backendEndpoints := pdLeader.GetAddr()
	client := pdLeader.GetEtcdClient()
	if isKeyspaceGroupEnabled {
		re.Equal(0, getEtcdTimestampKeyNum(re, client))
	} else {
		re.Equal(1, getEtcdTimestampKeyNum(re, client))
	}

	_, cleanup := tests.StartSingleTSOTestServer(ctx, re, backendEndpoints, tempurl.Alloc())
	defer cleanup()

	if !kerneltype.IsNextGen() {
		cli := utils.SetupClientWithAPIContext(ctx, re, pd.NewAPIContextV2(""), []string{backendEndpoints})
		defer cli.Close()
		physical, logical, err := cli.GetTS(ctx)
		re.NoError(err)
		ts := tsoutil.ComposeTS(physical, logical)
		re.NotEmpty(ts)
		// After we request the tso server, etcd still has only one key related to the timestamp.
		re.Equal(1, getEtcdTimestampKeyNum(re, client))
	}
}

func getEtcdTimestampKeyNum(re *require.Assertions, client *clientv3.Client) int {
	resp, err := etcdutil.EtcdKVGet(client, "/", clientv3.WithPrefix())
	re.NoError(err)
	var count int
	for _, kv := range resp.Kvs {
		key := strings.TrimSpace(string(kv.Key))
		if !strings.HasSuffix(key, "timestamp") {
			continue
		}
		count++
	}
	return count
}

type PDServiceForward struct {
	re               *require.Assertions
	ctx              context.Context
	cancel           context.CancelFunc
	cluster          *tests.TestCluster
	pdLeader         *tests.TestServer
	backendEndpoints string
	pdClient         pd.Client
}

func NewPDServiceForward(re *require.Assertions) PDServiceForward {
	suite := PDServiceForward{
		re: re,
	}
	var err error
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	suite.cluster, err = tests.NewTestClusterWithKeyspaceGroup(suite.ctx, 3)
	re.NoError(err)

	err = suite.cluster.RunInitialServers()
	re.NoError(err)

	leaderName := suite.cluster.WaitLeader()
	re.NotEmpty(leaderName)
	suite.pdLeader = suite.cluster.GetServer(leaderName)
	suite.backendEndpoints = suite.pdLeader.GetAddr()
	re.NoError(suite.pdLeader.BootstrapCluster())
	suite.addRegions()

	re.NoError(failpoint.Enable("github.com/tikv/pd/client/servicediscovery/usePDServiceMode", "return(true)"))
	suite.pdClient, err = pd.NewClientWithContext(context.Background(),
		caller.TestComponent,
		[]string{suite.backendEndpoints}, pd.SecurityOption{}, opt.WithMaxErrorRetry(1))
	re.NoError(err)
	return suite
}

func (suite *PDServiceForward) ShutDown() {
	suite.pdClient.Close()
	re := suite.re

	etcdClient := suite.pdLeader.GetEtcdClient()
	testutil.Eventually(re, func() bool {
		endpoints, err := discovery.Discover(etcdClient, mcs.TSOServiceName)
		re.NoError(err)
		return len(endpoints) == 0
	})
	suite.cluster.Destroy()
	suite.cancel()
	re.NoError(failpoint.Disable("github.com/tikv/pd/client/servicediscovery/usePDServiceMode"))
}

func TestForwardTSORelated(t *testing.T) {
	re := require.New(t)
	suite := NewPDServiceForward(re)
	defer suite.ShutDown()
	leaderServer := suite.cluster.GetLeaderServer().GetServer()
	cfg := leaderServer.GetMicroserviceConfig().Clone()
	cfg.EnableTSODynamicSwitching = false
	err := leaderServer.SetMicroserviceConfig(*cfg)
	re.NoError(err)
	suite.checkUnavailableTSO(re)
	tc, err := tests.NewTestTSOCluster(suite.ctx, 1, suite.backendEndpoints)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForDefaultPrimaryServing(re)
	suite.checkAvailableTSO(re)
}

func TestForwardTSOWhenPrimaryChanged(t *testing.T) {
	re := require.New(t)
	suite := NewPDServiceForward(re)
	defer suite.ShutDown()

	tc, err := tests.NewTestTSOCluster(suite.ctx, 2, suite.backendEndpoints)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForDefaultPrimaryServing(re)

	// can use the tso-related interface with old primary
	oldPrimary, exist := suite.pdLeader.GetServer().GetServicePrimaryAddr(suite.ctx, mcs.TSOServiceName)
	re.True(exist)
	suite.checkAvailableTSO(re)

	// can use the tso-related interface with new primary
	tc.DestroyServer(oldPrimary)
	tc.WaitForDefaultPrimaryServing(re)
	var primary string
	testutil.Eventually(re, func() bool {
		primary, exist = suite.pdLeader.GetServer().GetServicePrimaryAddr(suite.ctx, mcs.TSOServiceName)
		return exist && primary != oldPrimary
	})
	re.True(exist)
	re.NotEqual(oldPrimary, primary)
	suite.checkAvailableTSO(re)

	// can use the tso-related interface with old primary again
	err = tc.AddServer(oldPrimary)
	re.NoError(err)
	suite.checkAvailableTSO(re)
	for addr := range tc.GetServers() {
		if addr != oldPrimary {
			tc.DestroyServer(addr)
		}
	}
	tc.WaitForDefaultPrimaryServing(re)
	testutil.Eventually(re, func() bool {
		primary, exist = suite.pdLeader.GetServer().GetServicePrimaryAddr(suite.ctx, mcs.TSOServiceName)
		return exist && primary == oldPrimary
	})
	re.True(exist)
	re.Equal(oldPrimary, primary)
	suite.checkAvailableTSO(re)
}

func TestForwardTSOWhenPrimaryAddrMissing(t *testing.T) {
	re := require.New(t)
	suite := NewPDServiceForward(re)
	defer suite.ShutDown()

	tc, err := tests.NewTestTSOCluster(suite.ctx, 1, suite.backendEndpoints)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForDefaultPrimaryServing(re)
	primary, exist := suite.pdLeader.GetServer().GetServicePrimaryAddr(suite.ctx, mcs.TSOServiceName)
	re.True(exist)

	// Simulate the watcher missing the PUT of the primary: the cached address is gone
	// and no watch event will bring it back.
	suite.pdLeader.GetServer().DeleteServicePrimaryAddr(mcs.TSOServiceName)
	addr, exist := suite.pdLeader.GetServer().GetServicePrimaryAddr(suite.ctx, mcs.TSOServiceName)
	re.True(exist)
	re.Equal(primary, addr)
	suite.checkAvailableTSO(re)
}

func TestResignTSOPrimaryForward(t *testing.T) {
	re := require.New(t)
	suite := NewPDServiceForward(re)
	defer suite.ShutDown()
	// TODO: test random kill primary with 3 nodes
	tc, err := tests.NewTestTSOCluster(suite.ctx, 2, suite.backendEndpoints)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForDefaultPrimaryServing(re)

	for range 10 {
		err = tc.ResignPrimary(constant.DefaultKeyspaceID, constant.DefaultKeyspaceGroupID)
		re.NoError(err)
		tc.WaitForDefaultPrimaryServing(re)
		var err error
		for range 3 { // try 3 times
			_, _, err = suite.pdClient.GetTS(suite.ctx)
			if err == nil {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		re.NoError(err)
		suite.checkAvailableTSO(re)
	}
}

// TestGetTSAfterTSOPrimaryChanged checks that a client discovering TSO servers directly
// resumes soon after the primary changes. The old primary rejects requests or closes its
// streams before the new one is elected, so the client must not wait a full retry interval
// after its first attempt misses the new primary.
func TestGetTSAfterTSOPrimaryChanged(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestClusterWithKeyspaceGroup(ctx, 1)
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())
	pdLeader := cluster.GetServer(cluster.WaitLeader())
	re.NoError(pdLeader.BootstrapCluster())
	tc, err := tests.NewTestTSOCluster(ctx, 3, pdLeader.GetAddr())
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForDefaultPrimaryServing(re)

	client := utils.SetupClientWithKeyspaceID(ctx, re, constant.DefaultKeyspaceID, []string{pdLeader.GetAddr()})
	defer client.Close()
	utils.WaitForTSOServiceAvailable(ctx, re, client)

	// Measure the longest gap between two successful GetTS calls across the primary change.
	checkMaxGap := func(changePrimary func()) {
		var (
			maxGap      time.Duration
			lastSuccess time.Time
			stoppedAt   time.Time
			// Stop between calls instead of canceling an in-flight GetTS, whose request
			// may be put back to the pool while the dispatcher still holds it.
			stopped atomic.Bool
		)
		started := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			for !stopped.Load() {
				if _, _, err := client.GetTS(ctx); err != nil {
					continue
				}
				now := time.Now()
				if lastSuccess.IsZero() {
					close(started)
				} else {
					maxGap = max(maxGap, now.Sub(lastSuccess))
				}
				lastSuccess = now
			}
			stoppedAt = time.Now()
		}()
		defer func() {
			stopped.Store(true)
			<-done
		}()
		select {
		case <-started:
		case <-time.After(10 * time.Second):
			re.FailNow("GetTS does not succeed before the primary change")
		}
		changedAt := time.Now()
		changePrimary()
		tc.WaitForDefaultPrimaryServing(re)
		time.Sleep(time.Second)
		stopped.Store(true)
		<-done
		// End the open gap in the worker so observer scheduling after it exits is excluded.
		re.True(lastSuccess.After(changedAt))
		re.Less(max(maxGap, stoppedAt.Sub(lastSuccess)), 400*time.Millisecond)
	}
	for range 3 {
		checkMaxGap(func() {
			re.NoError(tc.ResignPrimary(constant.DefaultKeyspaceID, constant.DefaultKeyspaceGroupID))
		})
	}
	// Shut down the primary as a rolling upgrade does, leaving the last server as the primary.
	for range 2 {
		checkMaxGap(func() {
			tc.DestroyServer(tc.GetPrimaryServer(constant.DefaultKeyspaceID, constant.DefaultKeyspaceGroupID).GetAddr())
		})
	}
}

func TestResignAPIPrimaryForward(t *testing.T) {
	re := require.New(t)
	suite := NewPDServiceForward(re)
	defer suite.ShutDown()

	tc, err := tests.NewTestTSOCluster(suite.ctx, 2, suite.backendEndpoints)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForDefaultPrimaryServing(re)

	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck"))
	}()

	for range 10 {
		err = suite.pdLeader.ResignLeader()
		re.NoError(err)
		suite.pdLeader = suite.cluster.GetServer(suite.cluster.WaitLeader())
		suite.backendEndpoints = suite.pdLeader.GetAddr()
		_, _, err = suite.pdClient.GetTS(suite.ctx)
		re.NoError(err)
	}
}

func TestForwardTSOUnexpectedToFollower1(t *testing.T) {
	re := require.New(t)
	suite := NewPDServiceForward(re)
	defer suite.ShutDown()
	suite.checkForwardTSOUnexpectedToFollower(func() {
		// unary call will retry internally
		// try to update gc safe point
		min, err := suite.pdClient.UpdateServiceGCSafePoint(context.Background(), "a", 1000, 1) //nolint:staticcheck
		re.NoError(err)
		re.Equal(uint64(0), min)
	})
}

func TestForwardTSOUnexpectedToFollower2(t *testing.T) {
	re := require.New(t)
	suite := NewPDServiceForward(re)
	defer suite.ShutDown()
	suite.checkForwardTSOUnexpectedToFollower(func() {
		// unary call will retry internally
		// try to set external ts
		ts, err := suite.pdClient.GetExternalTimestamp(suite.ctx)
		re.NoError(err)
		err = suite.pdClient.SetExternalTimestamp(suite.ctx, ts+1)
		re.NoError(err)
	})
}

func TestForwardTSOUnexpectedToFollower3(t *testing.T) {
	re := require.New(t)
	suite := NewPDServiceForward(re)
	defer suite.ShutDown()
	suite.checkForwardTSOUnexpectedToFollower(func() {
		ctx, cancel := context.WithTimeout(suite.ctx, 5*time.Second)
		defer cancel()
		// The same future should recover after the follower rejects the forwarded request.
		resp := suite.pdClient.GetTSAsync(ctx)
		physical, logical, err := resp.Wait()
		re.NoError(err)
		re.Positive(physical)
		re.Positive(logical)
	})
}

func (suite *PDServiceForward) checkForwardTSOUnexpectedToFollower(checkTSO func()) {
	re := suite.re
	tc, err := tests.NewTestTSOCluster(suite.ctx, 2, suite.backendEndpoints)
	re.NoError(err)
	tc.WaitForDefaultPrimaryServing(re)

	// get follower's address
	servers := tc.GetServers()
	oldPrimary := tc.GetPrimaryServer(constant.DefaultKeyspaceID, constant.DefaultKeyspaceGroupID).GetAddr()
	var follower string
	for addr := range servers {
		if addr != oldPrimary {
			follower = addr
			break
		}
	}
	re.NotEmpty(follower)

	// write follower's address to cache to simulate cache is not updated.
	suite.pdLeader.GetServer().SetServicePrimaryAddr(mcs.TSOServiceName, follower)
	errorAddr, ok := suite.pdLeader.GetServer().GetServicePrimaryAddr(suite.ctx, mcs.TSOServiceName)
	re.True(ok)
	re.Equal(follower, errorAddr)

	// test tso request
	checkTSO()

	// test tso request will success after cache is updated
	suite.checkAvailableTSO(re)
	newPrimary, exist2 := suite.pdLeader.GetServer().GetServicePrimaryAddr(suite.ctx, mcs.TSOServiceName)
	re.True(exist2)
	re.NotEqual(errorAddr, newPrimary)
	re.Equal(oldPrimary, newPrimary)
	tc.Destroy()
}

func (suite *PDServiceForward) addRegions() {
	re := suite.re
	leader := suite.cluster.GetServer(suite.cluster.WaitLeader())
	rc := leader.GetServer().GetRaftCluster()
	for i := range 3 {
		region := &metapb.Region{
			Id:       uint64(i*4 + 1),
			Peers:    []*metapb.Peer{{Id: uint64(i*4 + 2), StoreId: uint64(i*4 + 3)}},
			StartKey: []byte{byte(i)},
			EndKey:   []byte{byte(i + 1)},
		}
		err := rc.HandleRegionHeartbeat(core.NewRegionInfo(region, region.Peers[0]))
		re.NoError(err)
	}
}

func (suite *PDServiceForward) checkUnavailableTSO(re *require.Assertions) {
	_, _, err := suite.pdClient.GetTS(suite.ctx)
	re.Error(err)
	// PD uses its wall clock for the service GC safe point TTL, so the update succeeds without TSO.
	min, err := suite.pdClient.UpdateServiceGCSafePoint(suite.ctx, "a", 1000, 1) //nolint:staticcheck
	re.NoError(err)
	re.Equal(uint64(0), min)
	// try to set external ts
	err = suite.pdClient.SetExternalTimestamp(suite.ctx, 1000)
	re.Error(err)
}

func (suite *PDServiceForward) checkAvailableTSO(re *require.Assertions) {
	utils.WaitForTSOServiceAvailable(suite.ctx, re, suite.pdClient)
	// try to get ts
	_, _, err := suite.pdClient.GetTS(suite.ctx)
	re.NoError(err)
	// try to update gc safe point
	min, err := suite.pdClient.UpdateServiceGCSafePoint(context.Background(), "a", 1000, 1) //nolint:staticcheck
	re.NoError(err)
	re.Equal(uint64(0), min)
	// try to set external ts
	ts, err := suite.pdClient.GetExternalTimestamp(suite.ctx)
	re.NoError(err)
	err = suite.pdClient.SetExternalTimestamp(suite.ctx, ts+1)
	re.NoError(err)
}

func TestForwardTsoConcurrently(t *testing.T) {
	as := assert.New(t)
	re := require.New(t)
	suite := NewPDServiceForward(re)
	defer suite.ShutDown()

	tc, err := tests.NewTestTSOCluster(suite.ctx, 2, suite.backendEndpoints)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForDefaultPrimaryServing(re)

	wg := sync.WaitGroup{}
	for i := range 3 {
		wg.Go(func() {
			pdClient, err := pd.NewClientWithContext(
				context.Background(),
				caller.TestComponent,
				[]string{suite.backendEndpoints},
				pd.SecurityOption{})
			if err != nil {
				t.Errorf("create PD client: %v", err)
				return
			}
			if !as.NotNil(pdClient) {
				return
			}
			defer pdClient.Close()
			for range 10 {
				if !testutil.EventuallyWithAssert(as, func() bool {
					min, err := pdClient.UpdateServiceGCSafePoint(context.Background(), fmt.Sprintf("service-%d", i), 1000, 1) //nolint:staticcheck
					return err == nil && min == 0
				}) {
					return
				}
			}
		})
	}
	wg.Wait()
}

func BenchmarkForwardTsoConcurrently(b *testing.B) {
	as := assert.New(b)
	re := require.New(b)
	suite := NewPDServiceForward(re)
	defer suite.ShutDown()

	tc, err := tests.NewTestTSOCluster(suite.ctx, 1, suite.backendEndpoints)
	re.NoError(err)
	defer tc.Destroy()
	tc.WaitForDefaultPrimaryServing(re)

	initClients := func(num int) []pd.Client {
		var clients []pd.Client
		for range num {
			pdClient, err := pd.NewClientWithContext(context.Background(),
				caller.TestComponent,
				[]string{suite.backendEndpoints}, pd.SecurityOption{}, opt.WithMaxErrorRetry(1))
			re.NoError(err)
			re.NotNil(pdClient)
			clients = append(clients, pdClient)
		}
		return clients
	}

	concurrencyLevels := []int{1, 2, 5, 10, 20}
	for _, clientsNum := range concurrencyLevels {
		clients := initClients(clientsNum)
		b.Run(fmt.Sprintf("clients_%d", clientsNum), func(b *testing.B) {
			wg := sync.WaitGroup{}
			b.ResetTimer()
			for b.Loop() {
				for i, client := range clients {
					wg.Go(func() {
						for range 1000 {
							min, err := client.UpdateServiceGCSafePoint(context.Background(), fmt.Sprintf("service-%d", i), 1000, 1) //nolint:staticcheck
							if err != nil {
								b.Errorf("update service GC safe point: %v", err)
								return
							}
							if !as.Equal(uint64(0), min) {
								return
							}
						}
					})
				}
			}
			wg.Wait()
		})
		for _, c := range clients {
			c.Close()
		}
	}
}

type CommonTestSuite struct {
	suite.Suite
	ctx        context.Context
	cancel     context.CancelFunc
	cluster    *tests.TestCluster
	tsoCluster *tests.TestTSOCluster
	pdLeader   *tests.TestServer
	// tsoDefaultPrimaryServer is the primary server of the default keyspace group
	tsoDefaultPrimaryServer *tso.Server
	backendEndpoints        string
}

func TestCommonTestSuite(t *testing.T) {
	suite.Run(t, new(CommonTestSuite))
}

func (suite *CommonTestSuite) SetupSuite() {
	var err error
	re := suite.Require()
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

	suite.tsoCluster, err = tests.NewTestTSOCluster(suite.ctx, 1, suite.backendEndpoints)
	re.NoError(err)
	suite.tsoCluster.WaitForDefaultPrimaryServing(re)
	suite.tsoDefaultPrimaryServer = suite.tsoCluster.GetPrimaryServer(constant.DefaultKeyspaceID, constant.DefaultKeyspaceGroupID)
}

func (suite *CommonTestSuite) TearDownSuite() {
	re := suite.Require()
	defer suite.cancel()
	defer suite.cluster.Destroy()
	suite.tsoCluster.Destroy()
	etcdClient := suite.pdLeader.GetEtcdClient()
	endpoints, err := discovery.Discover(etcdClient, mcs.TSOServiceName)
	re.NoError(err)
	re.Empty(endpoints)
}

func (suite *CommonTestSuite) TestAdvertiseAddr() {
	re := suite.Require()

	conf := suite.tsoDefaultPrimaryServer.GetConfig()
	re.Equal(conf.GetListenAddr(), conf.GetAdvertiseListenAddr())
}

func (suite *CommonTestSuite) TestBootstrapDefaultKeyspaceGroup() {
	re := suite.Require()

	// check the default keyspace group and wait for alloc tso nodes for the default keyspace group
	check := func() {
		testutil.Eventually(re, func() bool {
			resp, err := tests.TestDialClient.Get(suite.pdLeader.GetServer().GetConfig().AdvertiseClientUrls + "/pd/api/v2/tso/keyspace-groups")
			re.NoError(err)
			defer resp.Body.Close()
			re.Equal(http.StatusOK, resp.StatusCode)
			respString, err := io.ReadAll(resp.Body)
			re.NoError(err)
			var kgs []*endpoint.KeyspaceGroup
			re.NoError(json.Unmarshal(respString, &kgs))
			re.Len(kgs, 1)
			re.Equal(constant.DefaultKeyspaceGroupID, kgs[0].ID)
			re.Equal(endpoint.Basic.String(), kgs[0].UserKind)
			re.Empty(kgs[0].SplitState)
			re.Empty(kgs[0].KeyspaceLookupTable)
			return len(kgs[0].Members) == 1
		})
	}
	check()

	s, err := suite.cluster.JoinWithKeyspaceGroup(suite.ctx)
	re.NoError(err)
	re.NoError(s.Run())

	for range 2 {
		oldLeader := suite.pdLeader.GetConfig().Name
		re.NoError(suite.pdLeader.ResignLeaderWithRetry())
		newLeader := suite.cluster.WaitLeaderChange(oldLeader)
		re.NotEmpty(newLeader)
		suite.pdLeader = suite.cluster.GetServer(newLeader)
		check()
	}
}

// TestTSOServiceSwitch tests the behavior of TSO service switching when `EnableTSODynamicSwitching` is enabled.
// Initially, the TSO service should be provided by PD. After starting a TSO server, the service should switch to the TSO server.
// When the TSO server is stopped, the PD should resume providing the TSO service if `EnableTSODynamicSwitching` is enabled.
// If `EnableTSODynamicSwitching` is disabled, the PD should not provide TSO service after the TSO server is stopped.
func TestTSOServiceSwitch(t *testing.T) {
	runTSOServiceSwitch(t, true, true)
}

func TestMonolithicTSOServiceSwitch(t *testing.T) {
	for _, fallback := range []bool{false, true} {
		t.Run(fmt.Sprintf("fallback=%t", fallback), func(t *testing.T) {
			runTSOServiceSwitch(t, false, fallback)
		})
	}
}

func TestTSOClientRecoversFromDiscoveryFailure(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1)
	re.NoError(err)
	defer tc.Destroy()
	re.NoError(tc.RunInitialServers())
	pdServer := tc.GetServer(tc.WaitLeader())
	testutil.Eventually(re, pdServer.GetServer().GetTSOAllocator().GetMember().IsServing)
	re.NoError(pdServer.BootstrapCluster())

	var failDiscovery atomic.Bool
	failDiscovery.Store(true)
	failed := make(chan struct{}, 1)
	newClient := func() (pd.Client, *atomic.Bool) {
		directStream := new(atomic.Bool)
		cli, err := pd.NewClientWithContext(ctx, caller.TestComponent,
			[]string{pdServer.GetAddr()}, pd.SecurityOption{}, opt.WithMaxErrorRetry(1),
			opt.WithGRPCDialOptions(
				grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any,
					cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
				) error {
					if method == "/tsopb.TSO/FindGroupByKeyspaceID" && failDiscovery.Load() {
						select {
						case failed <- struct{}{}:
						default:
						}
						return status.Error(codes.Unavailable, "injected TSO discovery failure")
					}
					return invoker(ctx, method, req, reply, cc, opts...)
				}),
				grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc,
					cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption,
				) (grpc.ClientStream, error) {
					stream, err := streamer(ctx, desc, cc, method, opts...)
					if err == nil && method == "/tsopb.TSO/Tso" {
						directStream.Store(true)
					}
					return stream, err
				})))
		re.NoError(err)
		t.Cleanup(cli.Close)
		return cli, directStream
	}

	existing, existingDirect := newClient()
	var lastTS uint64
	re.NoError(checkTSOMonotonic(ctx, existing, &lastTS, 1))
	tsoCluster, err := tests.NewTestTSOCluster(ctx, 1, pdServer.GetAddr())
	re.NoError(err)
	defer tsoCluster.Destroy()
	tsoCluster.WaitForDefaultPrimaryServing(re)
	select {
	case <-failed:
	case <-time.After(10 * time.Second):
		t.Fatal("client did not attempt independent TSO discovery")
	}

	// A client created during the same outage has no previous TSO client to use.
	fresh, freshDirect := newClient()
	_, _, err = fresh.GetTS(ctx)
	re.Error(err)
	failDiscovery.Store(false)

	// Keep the production mode-refresh interval. Both clients must reconnect
	// directly to TSO; successful requests through the PD proxy do not prove it.
	for _, direct := range []*atomic.Bool{existingDirect, freshDirect} {
		testutil.Eventually(re, direct.Load)
	}
	re.NoError(checkTSOMonotonic(ctx, existing, &lastTS, 10))
	re.NoError(checkTSOMonotonic(ctx, fresh, &lastTS, 10))
}

func TestTSORegistrationWaitsForStartup(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1, func(cfg *config.Config, _ string) {
		cfg.Microservice.EnableTSODynamicSwitching = true
	})
	re.NoError(err)
	defer tc.Destroy()
	re.NoError(tc.RunInitialServers())
	pdServer := tc.GetServer(tc.WaitLeader())
	embedded := pdServer.GetServer().GetTSOAllocator()
	testutil.Eventually(re, func() bool { return embedded.GetMember().IsServing() })

	cfg := tso.NewConfig()
	cfg.BackendEndpoints = pdServer.GetAddr()
	cfg.ListenAddr = tempurl.Alloc()
	cfg.Name = cfg.ListenAddr
	cfg, err = tso.GenerateConfig(cfg)
	re.NoError(err)
	service := tso.CreateServer(ctx, cfg)
	reached, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	service.AddStartCallback(func() {
		close(reached)
		select {
		case <-release:
		case <-ctx.Done():
		}
	})
	var runErr error
	go func() {
		runErr = service.Run()
		close(done)
	}()
	defer func() {
		unblock()
		<-done
		service.Close()
	}()
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("TSO startup callback was not reached")
	}
	registration, err := pdServer.GetServer().GetClient().Get(ctx,
		keypath.RegistryPath(mcs.TSOServiceName, service.GetAddr()))
	re.NoError(err)
	re.Empty(registration.Kvs, "an unfinished startup must not make PD yield")
	before, err := embedded.GenerateTSO(ctx, 1)
	re.NoError(err)
	unblock()
	<-done
	re.NoError(runErr)
	testutil.Eventually(re, func() bool {
		allocator, err := service.GetTSOAllocator(0)
		return err == nil && allocator.GetMember().IsServing()
	})
	allocator, err := service.GetTSOAllocator(0)
	re.NoError(err)
	after, err := allocator.GenerateTSO(ctx, 1)
	re.NoError(err)
	re.Positive(tsoutil.CompareTimestamp(&after, &before))
}

func runTSOServiceSwitch(t *testing.T, apiMode, fallback bool) {
	re := require.New(t)
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/servicediscovery/fastUpdateServiceMode", `return(true)`))
	ctx := t.Context()
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/skipKeyspaceRegionCheck", "return"))
	t.Cleanup(func() { re.NoError(failpoint.Disable("github.com/tikv/pd/server/skipKeyspaceRegionCheck")) })

	newCluster := tests.NewTestCluster
	if apiMode {
		newCluster = tests.NewTestClusterWithKeyspaceGroup
	}
	tc, err := newCluster(ctx, 1,
		func(conf *config.Config, _ string) {
			conf.Microservice.EnableTSODynamicSwitching = fallback
			conf.Keyspace.WaitRegionSplit = false
		},
	)
	re.NoError(err)
	defer tc.Destroy()

	err = tc.RunInitialServers()
	re.NoError(err)
	leaderName := tc.WaitLeader()
	re.NotEmpty(leaderName)
	pdLeader := tc.GetServer(leaderName)
	backendEndpoints := pdLeader.GetAddr()
	pdLease := pdLeader.GetServer().GetMember().GetLeadership().GetLease()
	re.Equal(apiMode, pdLeader.GetServer().IsKeyspaceGroupEnabled())
	// Embedded TSO owns the same primary key as the independent service, even
	// before RaftCluster bootstrap starts its background jobs.
	embedded := pdLeader.GetServer().GetTSOAllocator()
	testutil.Eventually(re, func() bool { return embedded.GetMember().IsServing() })
	re.Nil(pdLeader.GetServer().GetRaftCluster())
	primaryKey := keypath.ElectionPath(&keypath.MsParam{ServiceName: mcs.TSOServiceName})
	primary, err := pdLeader.GetServer().GetClient().Get(ctx, primaryKey)
	re.NoError(err)
	re.Len(primary.Kvs, 1)
	re.Equal(int64(embedded.GetMember().GetLeadership().GetLease().GetID()), primary.Kvs[0].Lease)
	re.NotEqual(pdLeader.GetServer().GetMember().GetLeadership().GetLease().GetID(),
		embedded.GetMember().GetLeadership().GetLease().GetID())
	_, err = embedded.GenerateTSO(ctx, 1)
	re.NoError(err)
	re.NoError(pdLeader.BootstrapCluster())
	const keyspaceName = "dynamic_switch_user"
	_, err = pdLeader.GetServer().GetKeyspaceManager().CreateKeyspace(&keyspace.CreateKeyspaceRequest{Name: keyspaceName})
	re.NoError(err)
	keyspaceClient := utils.SetupClientWithAPIContext(ctx, re, pd.NewAPIContextV2(keyspaceName), []string{backendEndpoints})
	defer keyspaceClient.Close()
	pdClient, err := pd.NewClientWithContext(ctx, caller.TestComponent,
		[]string{backendEndpoints}, pd.SecurityOption{})
	re.NoError(err)
	re.NotNil(pdClient)
	defer pdClient.Close()

	var globalLastTS uint64
	// The legacy PD RPC remains usable in every provider mode.
	legacy, legacyConn := testutil.MustNewGrpcClient(re, backendEndpoints)
	defer legacyConn.Close()
	checkLegacyTSO := func() {
		requestCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		stream, err := legacy.Tso(requestCtx)
		re.NoError(err)
		defer func() { _ = stream.CloseSend() }()
		re.NoError(stream.Send(&pdpb.TsoRequest{Header: testutil.NewRequestHeader(pdLeader.GetClusterID()), Count: 1}))
		response, err := stream.Recv()
		re.NoError(err)
		re.Nil(response.GetHeader().GetError())
		next := tsoutil.ComposeTS(response.GetTimestamp().GetPhysical(), response.GetTimestamp().GetLogical())
		re.Greater(next, globalLastTS)
		globalLastTS = next
	}
	// Initially, TSO service should be provided by PD.
	re.NoError(checkTSOMonotonic(ctx, pdClient, &globalLastTS, 10))
	re.NoError(checkTSOMonotonic(ctx, keyspaceClient, &globalLastTS, 10))
	checkLegacyTSO()

	// Keep an old allocation in flight while another provider wins the primary.
	entered, release := make(chan struct{}), make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	releaseSource := func() { releaseOnce.Do(func() { close(release) }) }
	const sourceHook = "github.com/tikv/pd/pkg/tso/afterGenerateTSOServingCheck"
	re.NoError(failpoint.EnableCall(sourceHook, func() {
		enteredOnce.Do(func() { close(entered) })
		select {
		case <-release:
		case <-ctx.Done():
		}
	}))
	t.Cleanup(func() { releaseSource(); _ = failpoint.Disable(sourceHook) })
	oldAllocation := make(chan error, 1)
	go func() {
		_, err := embedded.GenerateTSO(ctx, 1)
		oldAllocation <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("embedded allocation did not start")
	}

	// Start TSO server. It must acquire the shared key before initializing.
	tsoCluster, err := tests.NewTestTSOCluster(ctx, 1, pdLeader.GetAddr())
	re.NoError(err)
	t.Cleanup(tsoCluster.Destroy)
	// Ordinary PD starts with fallback disabled; that must not prevent an
	// independent TSO service from taking over.
	tsoPrimary := tsoCluster.WaitForDefaultPrimaryServing(re)
	releaseSource()
	re.NoError(failpoint.Disable(sourceHook))
	select {
	case err := <-oldAllocation:
		re.Error(err, "an allocation from the old provider must not succeed")
	case <-time.After(5 * time.Second):
		t.Fatal("old allocation did not finish")
	}

	// Verify PD is not providing TSO service
	testutil.Eventually(re, func() bool {
		allocator := pdLeader.GetServer().GetTSOAllocator()
		return !allocator.IsInitialize()
	})

	err = checkTSOMonotonic(ctx, pdClient, &globalLastTS, 10)
	re.NoError(err)
	re.NoError(checkTSOMonotonic(ctx, keyspaceClient, &globalLastTS, 10))
	checkPDLeaderAPIAvailable(ctx, re, pdLeader)
	checkLegacyTSO()

	// A lost registry entry makes PD eligible, but the live TSO primary lease
	// still excludes it. Watching that primary proves PD attempted election.
	client := pdLeader.GetServer().GetClient()
	registryKey := keypath.RegistryPath(mcs.TSOServiceName, tsoPrimary.GetAddr())
	registration, err := client.Get(ctx, registryKey)
	re.NoError(err)
	re.Len(registration.Kvs, 1)
	_, err = client.Delete(ctx, registryKey)
	re.NoError(err)
	tsoAllocator, err := tsoPrimary.GetTSOAllocator(0)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		return embedded.GetMember().(*member.Participant).GetPrimaryID() == tsoAllocator.GetMember().ID()
	})
	re.False(embedded.IsInitialize())
	re.True(tsoAllocator.GetMember().IsServing())
	re.True(pdLeader.GetServer().IsServiceIndependent(mcs.TSOServiceName))
	re.NoError(checkTSOMonotonic(ctx, pdClient, &globalLastTS, 10))
	minTS, err := legacy.GetMinTS(ctx, &pdpb.GetMinTSRequest{
		Header: testutil.NewRequestHeader(pdLeader.GetClusterID()),
	})
	re.NoError(err)
	re.Nil(minTS.GetHeader().GetError())
	re.Positive(minTS.GetTimestamp().GetPhysical())
	_, err = client.Put(ctx, registryKey, string(registration.Kvs[0].Value), clientv3.WithLease(clientv3.LeaseID(registration.Kvs[0].Lease)))
	re.NoError(err)

	// Disable TSO switching
	cfg := pdLeader.GetServer().GetMicroserviceConfig().Clone()
	cfg.EnableTSODynamicSwitching = false
	err = pdLeader.GetServer().SetMicroserviceConfig(*cfg)
	re.NoError(err)

	tsoCluster.Destroy()

	// Wait for the configuration change to take effect
	time.Sleep(300 * time.Millisecond)
	// Disabling fallback applies to ordinary PD as well as API mode.
	for range 10 {
		err = checkTSOMonotonic(ctx, pdClient, &globalLastTS, 1)
		re.Error(err, "TSO service should not be available")
		time.Sleep(10 * time.Millisecond)
	}

	// Now enable TSO switching
	cfg = pdLeader.GetServer().GetMicroserviceConfig().Clone()

	cfg.EnableTSODynamicSwitching = true
	err = pdLeader.GetServer().SetMicroserviceConfig(*cfg)
	re.NoError(err)

	// Wait for PD to initialize its allocator after the configuration change.
	testutil.Eventually(re, func() bool {
		return pdLeader.GetServer().GetTSOAllocator().IsInitialize()
	})
	utils.WaitForTSOServiceAvailable(ctx, re, pdClient)

	// Verify PD is now providing TSO service and timestamps are monotonically increasing
	re.NoError(checkTSOMonotonic(ctx, pdClient, &globalLastTS, 10))
	re.NoError(checkTSOMonotonic(ctx, keyspaceClient, &globalLastTS, 10))
	checkLegacyTSO()
	re.Same(pdLease, pdLeader.GetServer().GetMember().GetLeadership().GetLease())
	re.Equal(apiMode, pdLeader.GetServer().IsKeyspaceGroupEnabled())
	re.NoError(failpoint.Disable("github.com/tikv/pd/client/servicediscovery/fastUpdateServiceMode"))
}

const modeSwitchUserKeyspaceName = "mode_switch_user_ks"
const modeSwitchPDModeKeyspaceName = "mode_switch_pd_ks"

func TestPDModeSwitchBetweenMicroserviceAndMonolithMultipleTimes(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/skipKeyspaceRegionCheck", "return"))
	t.Cleanup(func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/server/skipKeyspaceRegionCheck"))
	})

	tc, err := tests.NewTestClusterWithKeyspaceGroup(ctx, 1, func(conf *config.Config, _ string) {
		// This test returns to PD after stopping TSO, so fallback must be enabled.
		conf.Microservice.EnableTSODynamicSwitching = true
		conf.Keyspace.WaitRegionSplit = false
	})
	re.NoError(err)
	defer tc.Destroy()

	re.NoError(tc.RunInitialServers())
	pdServer := tc.GetServer(tc.WaitLeader())
	re.NotNil(pdServer)
	re.NoError(pdServer.BootstrapCluster())
	userKeyspace, err := pdServer.GetServer().GetKeyspaceManager().CreateKeyspace(&keyspace.CreateKeyspaceRequest{
		Name: modeSwitchUserKeyspaceName,
	})
	re.NoError(err)
	userKeyspaceID := userKeyspace.GetId()
	cleanupReached := make(chan struct{})
	cleanupRelease := make(chan struct{})
	var cleanupReachedOnce, cleanupReleaseOnce sync.Once
	const cleanupBlockerName = "github.com/tikv/pd/server/beforeMicroserviceMetadataCleanupCommit"
	re.NoError(failpoint.EnableCall(cleanupBlockerName, func() {
		cleanupReachedOnce.Do(func() {
			close(cleanupReached)
		})
		<-cleanupRelease
	}))
	defer func() {
		cleanupReleaseOnce.Do(func() {
			close(cleanupRelease)
		})
		re.NoError(failpoint.Disable(cleanupBlockerName))
	}()

	waitDefaultKeyspaceGroupReady(re, pdServer, userKeyspaceID)
	tsoCluster, err := tests.NewTestTSOCluster(ctx, 1, pdServer.GetAddr())
	re.NoError(err)
	defer func() {
		if tsoCluster != nil {
			tsoCluster.Destroy()
		}
	}()

	for _, tsoStartsBeforeCleanup := range []bool{true, false} {
		waitDefaultKeyspaceGroupReady(re, pdServer, userKeyspaceID)
		waitTSOServiceReady(re, tsoCluster)
		waitDefaultKeyspaceGroupMembers(re, pdServer, tsoCluster.GetKeyspaceGroupMember())
		checkMicroserviceTSOAvailable(ctx, re, pdServer)
		checkKeyspaceTSOAvailable(ctx, re, pdServer, modeSwitchUserKeyspaceName)
		tsoCluster.Destroy()
		tsoCluster = nil
		seedDefaultKeyspaceGroupMembers(ctx, re, pdServer, []endpoint.KeyspaceGroupMember{{
			Address:  "http://127.0.0.1:1",
			Priority: mcs.DefaultKeyspaceGroupReplicaPriority,
		}})

		if tsoStartsBeforeCleanup {
			pdServer, err = startPDForServiceMode(ctx, tc, pdServer, nil)
			re.NoError(err)
			select {
			case <-cleanupReached:
			case <-time.After(10 * time.Second):
				t.Fatal("normal-mode PD did not reach the cleanup commit hook")
			}

			re.True(pdServer.WaitLeader(), "normal-mode PD did not become ready while mode cleanup was pending")
			checkPDLeaderAPIAvailable(ctx, re, pdServer)
			testutil.Eventually(re, pdServer.GetServer().GetTSOAllocator().GetMember().IsServing)
			checkPDTSOAvailable(ctx, re, pdServer)
			checkKeyspaceTSOAvailable(ctx, re, pdServer, modeSwitchUserKeyspaceName)
		} else {
			pdServer, err = restartPDForServiceMode(ctx, tc, pdServer, nil)
			re.NoError(err)
			waitDefaultKeyspaceGroupMembers(re, pdServer, nil)
		}
		if tsoStartsBeforeCleanup {
			// Create a keyspace while PD is running in normal mode.
			_, err = pdServer.GetServer().GetKeyspaceManager().CreateKeyspace(&keyspace.CreateKeyspaceRequest{
				Name: modeSwitchPDModeKeyspaceName,
			})
			re.NoError(err)
		}

		tsoCluster, err = tests.NewTestTSOCluster(ctx, 1, pdServer.GetAddr())
		re.NoError(err)
		if tsoStartsBeforeCleanup {
			for _, server := range tsoCluster.GetServers() {
				resp, err := tests.TestDialClient.Get(server.GetAddr() + tsoapi.APIPathPrefix + "/health")
				re.NoError(err)
				statusCode := resp.StatusCode
				re.NoError(resp.Body.Close())
				re.Equal(http.StatusNotFound, statusCode)
			}
			cleanupReleaseOnce.Do(func() {
				close(cleanupRelease)
			})
		}
		// Independent TSO takes over once startup and registration complete.
		waitTSOServiceReady(re, tsoCluster)
		re.False(pdServer.GetServer().GetTSOAllocator().GetMember().IsServing())
		checkMicroserviceTSOAvailable(ctx, re, pdServer)
		checkPDTSOAvailable(ctx, re, pdServer)
		checkKeyspaceTSOAvailable(ctx, re, pdServer, modeSwitchUserKeyspaceName)
		waitDefaultKeyspaceGroupMembers(re, pdServer, nil)

		pdServer, err = restartPDForServiceMode(ctx, tc, pdServer, []string{mcs.PDServiceName})
		re.NoError(err)
		if tsoStartsBeforeCleanup {
			checkKeyspaceTSOAvailable(ctx, re, pdServer, modeSwitchPDModeKeyspaceName)
		}
	}

	waitDefaultKeyspaceGroupReady(re, pdServer, userKeyspaceID)
	waitTSOServiceReady(re, tsoCluster)
	waitDefaultKeyspaceGroupMembers(re, pdServer, tsoCluster.GetKeyspaceGroupMember())
	checkMicroserviceTSOAvailable(ctx, re, pdServer)
	checkKeyspaceTSOAvailable(ctx, re, pdServer, modeSwitchUserKeyspaceName)
}

func restartPDForServiceMode(
	ctx context.Context,
	tc *tests.TestCluster,
	oldServer *tests.TestServer,
	services []string,
) (*tests.TestServer, error) {
	newServer, err := startPDForServiceMode(ctx, tc, oldServer, services)
	if err != nil {
		return nil, err
	}
	if !newServer.WaitLeader() {
		return nil, fmt.Errorf("PD server %s did not become ready", newServer.GetConfig().Name)
	}
	return newServer, nil
}

func startPDForServiceMode(
	ctx context.Context,
	tc *tests.TestCluster,
	oldServer *tests.TestServer,
	services []string,
) (*tests.TestServer, error) {
	cfg := oldServer.GetConfig()
	serverName := cfg.Name
	if err := oldServer.Stop(); err != nil {
		return nil, err
	}

	newServer, err := tests.NewTestServer(ctx, cfg, services)
	if err != nil {
		return nil, err
	}
	tc.GetServers()[serverName] = newServer
	if err := newServer.Run(); err != nil {
		return nil, err
	}
	return newServer, nil
}

func waitDefaultKeyspaceGroupReady(
	re *require.Assertions,
	pdServer *tests.TestServer,
	userKeyspaceID uint32,
) {
	testutil.Eventually(re, func() bool {
		group, err := loadDefaultKeyspaceGroup(pdServer)
		return err == nil && slices.Contains(group.Keyspaces, userKeyspaceID)
	}, testutil.WithWaitFor(10*time.Second), testutil.WithTickInterval(100*time.Millisecond))
}

func seedDefaultKeyspaceGroupMembers(
	ctx context.Context,
	re *require.Assertions,
	pdServer *tests.TestServer,
	members []endpoint.KeyspaceGroupMember,
) {
	store := pdServer.GetServer().GetStorage()
	re.NoError(store.RunInTxn(ctx, func(txn kv.Txn) error {
		group, err := store.LoadKeyspaceGroup(txn, constant.DefaultKeyspaceGroupID)
		if err != nil {
			return err
		}
		group.Members = members
		return store.SaveKeyspaceGroup(txn, group)
	}))
}

func waitDefaultKeyspaceGroupMembers(
	re *require.Assertions,
	pdServer *tests.TestServer,
	expected []endpoint.KeyspaceGroupMember,
) {
	testutil.Eventually(re, func() bool {
		group, err := loadDefaultKeyspaceGroup(pdServer)
		if err != nil || len(group.Members) != len(expected) {
			return false
		}
		for _, expectedMember := range expected {
			if !slices.ContainsFunc(group.Members, func(member endpoint.KeyspaceGroupMember) bool {
				return member.IsAddressEquivalent(expectedMember.Address)
			}) {
				return false
			}
		}
		return true
	}, testutil.WithWaitFor(10*time.Second), testutil.WithTickInterval(100*time.Millisecond))
}

func loadDefaultKeyspaceGroup(pdServer *tests.TestServer) (*endpoint.KeyspaceGroup, error) {
	groups, err := pdServer.GetServer().GetStorage().LoadKeyspaceGroups(constant.DefaultKeyspaceGroupID, 1)
	if err != nil {
		return nil, err
	}
	if len(groups) != 1 || groups[0] == nil || groups[0].ID != constant.DefaultKeyspaceGroupID {
		return nil, fmt.Errorf("default keyspace group %d does not exist", constant.DefaultKeyspaceGroupID)
	}
	return groups[0], nil
}

func waitTSOServiceReady(re *require.Assertions, tsoCluster *tests.TestTSOCluster) {
	primary := tsoCluster.WaitForDefaultPrimaryServing(re)
	testutil.Eventually(re, func() bool {
		resp, err := tests.TestDialClient.Get(primary.GetAddr() + tsoapi.APIPathPrefix + "/health")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, testutil.WithWaitFor(10*time.Second), testutil.WithTickInterval(100*time.Millisecond))
}

func checkPDTSOAvailable(ctx context.Context, re *require.Assertions, pdServer *tests.TestServer) {
	cli := utils.SetupClientWithAPIContext(ctx, re, pd.NewAPIContextV1(), []string{pdServer.GetAddr()})
	defer cli.Close()
	physical, logical, err := cli.GetTS(ctx)
	re.NoError(err)
	re.NotZero(tsoutil.ComposeTS(physical, logical))
}

func checkPDLeaderAPIAvailable(ctx context.Context, re *require.Assertions, pdServer *tests.TestServer) {
	cli := utils.SetupClientWithAPIContext(ctx, re, pd.NewAPIContextV1(), []string{pdServer.GetAddr()})
	defer cli.Close()
	_, err := cli.GetAllStores(ctx)
	re.NoError(err)
}

func checkMicroserviceTSOAvailable(ctx context.Context, re *require.Assertions, pdServer *tests.TestServer) {
	addr := strings.TrimPrefix(pdServer.GetAddr(), "http://")
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials())) //nolint:staticcheck
	re.NoError(err)
	defer conn.Close()

	resp, err := pdpb.NewPDClient(conn).GetClusterInfo(ctx, &pdpb.GetClusterInfoRequest{})
	re.NoError(err)
	re.Equal([]pdpb.ServiceMode{pdpb.ServiceMode_API_SVC_MODE}, resp.GetServiceModes())
	re.NotEmpty(resp.GetTsoUrls())

	checkPDTSOAvailable(ctx, re, pdServer)
}

func checkKeyspaceTSOAvailable(
	ctx context.Context,
	re *require.Assertions,
	pdServer *tests.TestServer,
	keyspaceName string,
) {
	cli := utils.SetupClientWithAPIContext(
		ctx,
		re,
		pd.NewAPIContextV2(keyspaceName),
		[]string{pdServer.GetAddr()},
	)
	defer cli.Close()
	physical, logical, err := cli.GetTS(ctx)
	re.NoError(err)
	re.NotZero(tsoutil.ComposeTS(physical, logical))
}

func checkTSOMonotonic(ctx context.Context, pdClient pd.Client, globalLastTS *uint64, count int) error {
	for range count {
		physical, logical, err := pdClient.GetTS(ctx)
		if err != nil {
			return err
		}
		ts := (uint64(physical) << 18) + uint64(logical)
		if ts <= *globalLastTS {
			return fmt.Errorf("TSO is not globally increasing: last %d, current %d", *globalLastTS, ts)
		}
		*globalLastTS = ts
	}
	return nil
}
