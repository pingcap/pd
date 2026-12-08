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

package servicediscovery

import (
	"context"
	"crypto/tls"
	"errors"
	"log"
	"net"
	"net/url"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	pb "google.golang.org/grpc/examples/helloworld/helloworld"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/client/clients/metastorage"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/utils/grpcutil"
	"github.com/tikv/pd/client/pkg/utils/testutil"
	"github.com/tikv/pd/client/pkg/utils/tlsutil"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type testGRPCServer struct {
	pb.UnimplementedGreeterServer
	isLeader     bool
	leaderAddr   string
	leaderConn   *grpc.ClientConn
	handleCount  atomic.Int32
	forwardCount atomic.Int32
}

// SayHello implements helloworld.GreeterServer
func (s *testGRPCServer) SayHello(ctx context.Context, in *pb.HelloRequest) (*pb.HelloReply, error) {
	if !s.isLeader {
		if !grpcutil.IsFollowerHandleEnabled(ctx, metadata.FromIncomingContext) {
			if addr := grpcutil.GetForwardedHost(ctx, metadata.FromIncomingContext); addr == s.leaderAddr {
				s.forwardCount.Add(1)
				return pb.NewGreeterClient(s.leaderConn).SayHello(ctx, in)
			}
			return nil, errors.New("not leader")
		}
	}
	s.handleCount.Add(1)
	return &pb.HelloReply{Message: "Hello " + in.GetName()}, nil
}

func (s *testGRPCServer) resetCount() {
	s.handleCount.Store(0)
	s.forwardCount.Store(0)
}

func (s *testGRPCServer) getHandleCount() int32 {
	return s.handleCount.Load()
}

func (s *testGRPCServer) getForwardCount() int32 {
	return s.forwardCount.Load()
}

type testServer struct {
	server     *testGRPCServer
	grpcServer *grpc.Server
	addr       string
}

func newTestServer(isLeader bool) *testServer {
	addr := testutil.Alloc()
	u, err := url.Parse(addr)
	if err != nil {
		return nil
	}
	grpcServer := grpc.NewServer()
	server := &testGRPCServer{
		isLeader: isLeader,
	}
	pb.RegisterGreeterServer(grpcServer, server)
	hsrv := health.NewServer()
	hsrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(grpcServer, hsrv)
	return &testServer{
		server:     server,
		grpcServer: grpcServer,
		addr:       u.Host,
	}
}

func (s *testServer) run() {
	lis, err := net.Listen("tcp", s.addr)
	if err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
	if err := s.grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}

type serviceClientTestSuite struct {
	suite.Suite
	ctx   context.Context
	clean context.CancelFunc

	leaderServer   *testServer
	followerServer *testServer

	leaderClient   ServiceClient
	followerClient ServiceClient
}

func TestServiceClientClientTestSuite(t *testing.T) {
	suite.Run(t, new(serviceClientTestSuite))
}

func TestServiceClientGetClientConnReturnsNilAfterClose(t *testing.T) {
	re := require.New(t)

	conn, err := grpc.Dial("localhost:0", grpc.WithTransportCredentials(insecure.NewCredentials())) //nolint:staticcheck
	re.NoError(err)

	client := &serviceClient{conn: conn}
	re.NotNil(client.GetClientConn())
	re.NoError(conn.Close())
	re.Nil(client.GetClientConn())
}

func TestServiceAPIClientConcurrentCooldown(t *testing.T) {
	conn, err := grpc.NewClient("passthrough:///follower", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	follower := newPDServiceClient("http://follower:2379", "http://leader:2379", conn, false)
	pdErr := &pdpb.Error{Type: pdpb.ErrorType_REGION_NOT_FOUND}
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		client := newPDServiceAPIClient(follower, regionAPIErrorFn).(*serviceAPIClient)
		for range 100 {
			re.True(client.Available())

			var retry bool
			go func() {
				retry = client.NeedRetry(pdErr, nil)
			}()
			client.markAsAvailable()
			synctest.Wait()
			re.True(retry)
			re.False(client.Available())

			synctest.Sleep(10 * time.Second)
			re.True(client.NeedRetry(pdErr, nil))
			client.markAsAvailable()
			re.False(client.Available())

			synctest.Sleep(time.Nanosecond)
			client.markAsAvailable()
			re.True(client.Available())
		}
	})
}

func (suite *serviceClientTestSuite) SetupSuite() {
	suite.ctx, suite.clean = context.WithCancel(context.Background())

	suite.leaderServer = newTestServer(true)
	suite.followerServer = newTestServer(false)
	go suite.leaderServer.run()
	go suite.followerServer.run()
	re := suite.Require()
	leaderConn, err := grpc.Dial(suite.leaderServer.addr, grpc.WithTransportCredentials(insecure.NewCredentials())) //nolint:staticcheck
	re.NoError(err)
	followerConn, err := grpc.Dial(suite.followerServer.addr, grpc.WithTransportCredentials(insecure.NewCredentials())) //nolint:staticcheck
	re.NoError(err)
	suite.followerClient = newPDServiceClient(
		tlsutil.ModifyURLScheme(suite.followerServer.addr, nil),
		tlsutil.ModifyURLScheme(suite.leaderServer.addr, nil),
		followerConn, false)
	suite.leaderClient = newPDServiceClient(
		tlsutil.ModifyURLScheme(suite.leaderServer.addr, nil),
		tlsutil.ModifyURLScheme(suite.leaderServer.addr, nil),
		leaderConn, true)
	suite.followerServer.server.leaderConn = suite.leaderClient.GetClientConn()
	suite.followerServer.server.leaderAddr = suite.leaderClient.GetURL()
}

func (suite *serviceClientTestSuite) TearDownTest() {
	suite.leaderServer.server.resetCount()
	suite.followerServer.server.resetCount()
}

func (suite *serviceClientTestSuite) TearDownSuite() {
	suite.leaderServer.grpcServer.GracefulStop()
	suite.followerServer.grpcServer.GracefulStop()
	suite.leaderClient.GetClientConn().Close()
	suite.followerClient.GetClientConn().Close()
	suite.clean()
}

func (suite *serviceClientTestSuite) TestServiceClient() {
	re := suite.Require()
	leaderAddress := tlsutil.ModifyURLScheme(suite.leaderServer.addr, nil)
	followerAddress := tlsutil.ModifyURLScheme(suite.followerServer.addr, nil)

	follower := suite.followerClient
	leader := suite.leaderClient

	re.Equal(follower.GetURL(), followerAddress)
	re.Equal(leader.GetURL(), leaderAddress)

	re.True(follower.Available())
	re.True(leader.Available())

	re.False(follower.IsConnectedToLeader())
	re.True(leader.IsConnectedToLeader())

	re.NoError(failpoint.Enable("github.com/tikv/pd/client/servicediscovery/unreachableNetwork1", "return(true)"))
	follower.(*serviceClient).checkNetworkAvailable(suite.ctx)
	leader.(*serviceClient).checkNetworkAvailable(suite.ctx)
	re.False(follower.Available())
	re.False(leader.Available())
	re.NoError(failpoint.Disable("github.com/tikv/pd/client/servicediscovery/unreachableNetwork1"))

	follower.(*serviceClient).checkNetworkAvailable(suite.ctx)
	leader.(*serviceClient).checkNetworkAvailable(suite.ctx)
	re.True(follower.Available())
	re.True(leader.Available())

	followerConn := follower.GetClientConn()
	leaderConn := leader.GetClientConn()
	re.NotNil(followerConn)
	re.NotNil(leaderConn)

	_, err := pb.NewGreeterClient(followerConn).SayHello(suite.ctx, &pb.HelloRequest{Name: "pd"})
	re.ErrorContains(err, errs.NotLeaderErr)
	resp, err := pb.NewGreeterClient(leaderConn).SayHello(suite.ctx, &pb.HelloRequest{Name: "pd"})
	re.NoError(err)
	re.Equal("Hello pd", resp.GetMessage())

	re.False(follower.NeedRetry(nil, nil))
	re.False(leader.NeedRetry(nil, nil))

	ctx1 := context.WithoutCancel(suite.ctx)
	ctx1 = follower.BuildGRPCTargetContext(ctx1, false)
	re.True(grpcutil.IsFollowerHandleEnabled(ctx1, metadata.FromOutgoingContext))
	re.Empty(grpcutil.GetForwardedHost(ctx1, metadata.FromOutgoingContext))
	ctx2 := context.WithoutCancel(suite.ctx)
	ctx2 = follower.BuildGRPCTargetContext(ctx2, true)
	re.False(grpcutil.IsFollowerHandleEnabled(ctx2, metadata.FromOutgoingContext))
	re.Equal(grpcutil.GetForwardedHost(ctx2, metadata.FromOutgoingContext), leaderAddress)

	ctx3 := context.WithoutCancel(suite.ctx)
	ctx3 = leader.BuildGRPCTargetContext(ctx3, false)
	re.False(grpcutil.IsFollowerHandleEnabled(ctx3, metadata.FromOutgoingContext))
	re.Empty(grpcutil.GetForwardedHost(ctx3, metadata.FromOutgoingContext))
	ctx4 := context.WithoutCancel(suite.ctx)
	ctx4 = leader.BuildGRPCTargetContext(ctx4, true)
	re.False(grpcutil.IsFollowerHandleEnabled(ctx4, metadata.FromOutgoingContext))
	re.Empty(grpcutil.GetForwardedHost(ctx4, metadata.FromOutgoingContext))

	synctest.Test(suite.T(), func(t *testing.T) {
		re := require.New(t)
		followerAPIClient := newPDServiceAPIClient(follower, regionAPIErrorFn)
		leaderAPIClient := newPDServiceAPIClient(leader, regionAPIErrorFn)

		re.NoError(failpoint.Enable("github.com/tikv/pd/client/servicediscovery/fastCheckAvailable", "return(true)"))

		re.True(followerAPIClient.Available())
		re.True(leaderAPIClient.Available())
		pdErr1 := &pdpb.Error{
			Type: pdpb.ErrorType_UNKNOWN,
		}
		pdErr2 := &pdpb.Error{
			Type: pdpb.ErrorType_REGION_NOT_FOUND,
		}
		err := errors.New("error")
		re.True(followerAPIClient.NeedRetry(pdErr1, nil))
		re.False(leaderAPIClient.NeedRetry(pdErr1, nil))
		re.True(followerAPIClient.Available())
		re.True(leaderAPIClient.Available())

		re.True(followerAPIClient.NeedRetry(pdErr2, nil))
		re.False(leaderAPIClient.NeedRetry(pdErr2, nil))
		re.False(followerAPIClient.Available())
		re.True(leaderAPIClient.Available())
		followerAPIClient.(*serviceAPIClient).markAsAvailable()
		leaderAPIClient.(*serviceAPIClient).markAsAvailable()
		re.False(followerAPIClient.Available())
		synctest.Sleep(100*time.Millisecond + time.Nanosecond)
		followerAPIClient.(*serviceAPIClient).markAsAvailable()
		re.True(followerAPIClient.Available())

		re.True(followerAPIClient.NeedRetry(nil, err))
		re.False(leaderAPIClient.NeedRetry(nil, err))
		re.True(followerAPIClient.Available())
		re.True(leaderAPIClient.Available())

		re.NoError(failpoint.Disable("github.com/tikv/pd/client/servicediscovery/fastCheckAvailable"))
	})
}

func (suite *serviceClientTestSuite) TestServiceClientBalancer() {
	re := suite.Require()
	follower := suite.followerClient
	leader := suite.leaderClient
	b := &serviceBalancer{}
	b.set([]ServiceClient{leader, follower})
	re.Equal(2, b.totalNode)

	for range 10 {
		client := b.get()
		ctx := client.BuildGRPCTargetContext(suite.ctx, false)
		conn := client.GetClientConn()
		re.NotNil(conn)
		resp, err := pb.NewGreeterClient(conn).SayHello(ctx, &pb.HelloRequest{Name: "pd"})
		re.NoError(err)
		re.Equal("Hello pd", resp.GetMessage())
	}
	re.Equal(int32(5), suite.leaderServer.server.getHandleCount())
	re.Equal(int32(5), suite.followerServer.server.getHandleCount())
	suite.followerServer.server.resetCount()
	suite.leaderServer.server.resetCount()

	for range 10 {
		client := b.get()
		ctx := client.BuildGRPCTargetContext(suite.ctx, true)
		conn := client.GetClientConn()
		re.NotNil(conn)
		resp, err := pb.NewGreeterClient(conn).SayHello(ctx, &pb.HelloRequest{Name: "pd"})
		re.NoError(err)
		re.Equal("Hello pd", resp.GetMessage())
	}
	re.Equal(int32(10), suite.leaderServer.server.getHandleCount())
	re.Equal(int32(0), suite.followerServer.server.getHandleCount())
	re.Equal(int32(5), suite.followerServer.server.getForwardCount())
}

func TestServiceClientScheme(t *testing.T) {
	re := require.New(t)
	cli := newPDServiceClient(tlsutil.ModifyURLScheme("127.0.0.1:2379", nil), tlsutil.ModifyURLScheme("127.0.0.1:2379", nil), nil, false)
	re.Equal("http://127.0.0.1:2379", cli.GetURL())
	cli = newPDServiceClient(tlsutil.ModifyURLScheme("https://127.0.0.1:2379", nil), tlsutil.ModifyURLScheme("127.0.0.1:2379", nil), nil, false)
	re.Equal("http://127.0.0.1:2379", cli.GetURL())
	cli = newPDServiceClient(tlsutil.ModifyURLScheme("http://127.0.0.1:2379", nil), tlsutil.ModifyURLScheme("127.0.0.1:2379", nil), nil, false)
	re.Equal("http://127.0.0.1:2379", cli.GetURL())
	cli = newPDServiceClient(tlsutil.ModifyURLScheme("127.0.0.1:2379", &tls.Config{}), tlsutil.ModifyURLScheme("127.0.0.1:2379", &tls.Config{}), nil, false)
	re.Equal("https://127.0.0.1:2379", cli.GetURL())
	cli = newPDServiceClient(tlsutil.ModifyURLScheme("https://127.0.0.1:2379", &tls.Config{}), tlsutil.ModifyURLScheme("127.0.0.1:2379", &tls.Config{}), nil, false)
	re.Equal("https://127.0.0.1:2379", cli.GetURL())
	cli = newPDServiceClient(tlsutil.ModifyURLScheme("http://127.0.0.1:2379", &tls.Config{}), tlsutil.ModifyURLScheme("127.0.0.1:2379", &tls.Config{}), nil, false)
	re.Equal("https://127.0.0.1:2379", cli.GetURL())
}

func TestSchemeFunction(t *testing.T) {
	re := require.New(t)
	tlsCfg := &tls.Config{}

	endpoints1 := []string{
		"http://tc-pd:2379",
		"tc-pd:2379",
		"https://tc-pd:2379",
	}
	endpoints2 := []string{
		"127.0.0.1:2379",
		"http://127.0.0.1:2379",
		"https://127.0.0.1:2379",
	}
	urls := tlsutil.AddrsToURLs(endpoints1, tlsCfg)
	for _, u := range urls {
		re.Equal("https://tc-pd:2379", u)
	}
	urls = tlsutil.AddrsToURLs(endpoints2, tlsCfg)
	for _, u := range urls {
		re.Equal("https://127.0.0.1:2379", u)
	}
	urls = tlsutil.AddrsToURLs(endpoints1, nil)
	for _, u := range urls {
		re.Equal("http://tc-pd:2379", u)
	}
	urls = tlsutil.AddrsToURLs(endpoints2, nil)
	for _, u := range urls {
		re.Equal("http://127.0.0.1:2379", u)
	}

	re.Equal("https://127.0.0.1:2379", tlsutil.ModifyURLScheme("https://127.0.0.1:2379", tlsCfg))
	re.Equal("https://127.0.0.1:2379", tlsutil.ModifyURLScheme("http://127.0.0.1:2379", tlsCfg))
	re.Equal("https://127.0.0.1:2379", tlsutil.ModifyURLScheme("127.0.0.1:2379", tlsCfg))
	re.Equal("https://tc-pd:2379", tlsutil.ModifyURLScheme("tc-pd:2379", tlsCfg))
	re.Equal("http://127.0.0.1:2379", tlsutil.ModifyURLScheme("https://127.0.0.1:2379", nil))
	re.Equal("http://127.0.0.1:2379", tlsutil.ModifyURLScheme("http://127.0.0.1:2379", nil))
	re.Equal("http://127.0.0.1:2379", tlsutil.ModifyURLScheme("127.0.0.1:2379", nil))
	re.Equal("http://tc-pd:2379", tlsutil.ModifyURLScheme("tc-pd:2379", nil))

	urls = []string{
		"http://127.0.0.1:2379",
		"https://127.0.0.1:2379",
	}
	re.Equal("https://127.0.0.1:2379", tlsutil.PickMatchedURL(urls, tlsCfg))
	urls = []string{
		"http://127.0.0.1:2379",
	}
	re.Equal("https://127.0.0.1:2379", tlsutil.PickMatchedURL(urls, tlsCfg))
	urls = []string{
		"http://127.0.0.1:2379",
		"https://127.0.0.1:2379",
	}
	re.Equal("http://127.0.0.1:2379", tlsutil.PickMatchedURL(urls, nil))
	urls = []string{
		"https://127.0.0.1:2379",
	}
	re.Equal("http://127.0.0.1:2379", tlsutil.PickMatchedURL(urls, nil))
}

func TestUpdateURLs(t *testing.T) {
	re := require.New(t)
	members := []*pdpb.Member{
		{Name: "pd4", ClientUrls: []string{"tmp://pd4"}},
		{Name: "pd1", ClientUrls: []string{"tmp://pd1"}},
		{Name: "pd3", ClientUrls: []string{"tmp://pd3"}},
		{Name: "pd2", ClientUrls: []string{"tmp://pd2"}},
	}
	getURLs := func(ms []*pdpb.Member) (urls []string) {
		for _, m := range ms {
			urls = append(urls, m.GetClientUrls()[0])
		}
		return
	}
	cli := &serviceDiscovery{callbacks: newServiceCallbacks(), option: opt.NewOption()}
	cli.urls.Store([]string{})
	cli.updateURLs(members[1:])
	re.Equal(getURLs([]*pdpb.Member{members[1], members[3], members[2]}), cli.GetServiceURLs())
	cli.updateURLs(members[1:])
	re.Equal(getURLs([]*pdpb.Member{members[1], members[3], members[2]}), cli.GetServiceURLs())
	cli.updateURLs(members)
	re.Equal(getURLs([]*pdpb.Member{members[1], members[3], members[2], members[0]}), cli.GetServiceURLs())
	cli.updateURLs(members[1:])
	re.Equal(getURLs([]*pdpb.Member{members[1], members[3], members[2]}), cli.GetServiceURLs())
	cli.updateURLs(members[2:])
	re.Equal(getURLs([]*pdpb.Member{members[3], members[2]}), cli.GetServiceURLs())
	cli.updateURLs(members[3:])
	re.Equal(getURLs([]*pdpb.Member{members[3]}), cli.GetServiceURLs())
}

func TestUpdateServiceClientRefreshesFollowerForwarding(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(t.Context())
	discovery := NewDefaultServiceDiscovery(ctx, cancel, nil, nil).(*serviceDiscovery)
	discovery.option.EnableForwarding = true
	t.Cleanup(cancel)
	t.Cleanup(discovery.Close)

	const (
		leaderAURL  = "http://pd-a:2379"
		leaderBURL  = "http://pd-b:2379"
		followerURL = "http://pd-c:2379"
	)
	members := []*pdpb.Member{
		{MemberId: 1, ClientUrls: []string{leaderAURL}},
		{MemberId: 2, ClientUrls: []string{leaderBURL}},
		{MemberId: 3, ClientUrls: []string{followerURL}},
	}
	var missingClient *serviceClient
	re.Same(ctx, missingClient.BuildGRPCTargetContext(ctx, true))
	re.Same(ctx, newServiceClient(followerURL, nil, nil, false).BuildGRPCTargetContext(ctx, true))
	re.Same(ctx, newServiceClient(followerURL, discovery.getLeaderURL, nil, false).BuildGRPCTargetContext(ctx, true))

	checkHealth := func(_ context.Context, method string, _, reply any, conn *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
		re.Equal(healthpb.Health_Check_FullMethodName, method)
		resp := reply.(*healthpb.HealthCheckResponse)
		resp.Status = healthpb.HealthCheckResponse_NOT_SERVING
		if conn.Target() == followerURL {
			resp.Status = healthpb.HealthCheckResponse_SERVING
		}
		return nil
	}
	for _, member := range members {
		addr := member.GetClientUrls()[0]
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithUnaryInterceptor(checkHealth))
		re.NoError(err)
		discovery.clientConns.Store(addr, conn)
	}

	re.NoError(discovery.updateServiceClient(members, members[0]))
	old, ok := discovery.followers.Load(followerURL)
	re.True(ok)
	oldFollower := old.(*serviceClient)
	followerConn := oldFollower.GetClientConn()
	re.NotNil(followerConn)
	assertForwardedHost := func(client ServiceClient, want string) {
		t.Helper()
		re.NotNil(client)
		re.Same(followerConn, client.GetClientConn())
		forwardCtx := client.BuildGRPCTargetContext(ctx, true)
		re.Equal(want, grpcutil.GetForwardedHost(forwardCtx, metadata.FromOutgoingContext))
	}
	assertForwardedHost(oldFollower, leaderAURL)
	oldFollower.networkFailure.Store(true)

	re.NoError(discovery.updateServiceClient(members, members[1]))
	re.Equal(leaderBURL, discovery.GetServingURL())
	current, ok := discovery.followers.Load(followerURL)
	re.True(ok)
	re.Same(oldFollower, current)
	re.False(oldFollower.Available())

	discovery.checkLeaderHealth(ctx)
	discovery.checkFollowerHealth(ctx)
	for _, client := range discovery.GetAllServiceClients() {
		re.Equal(client.GetURL() == followerURL, client.Available(), client.GetURL())
	}
	assertForwardedHost(oldFollower, leaderBURL)
	for _, client := range []ServiceClient{discovery.GetServiceClientByKind(UniversalAPIKind), discovery.GetServiceClient()} {
		assertForwardedHost(client, leaderBURL)
		re.Same(oldFollower, client.(*serviceBalancerNode).ServiceClient)
	}

	re.False(discovery.updateFollowers(members, members[1].GetMemberId()))
}

func TestGRPCDialOption(t *testing.T) {
	re := require.New(t)
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.TODO(), 500*time.Millisecond)
	defer cancel()
	cli := &serviceDiscovery{
		callbacks:         newServiceCallbacks(),
		checkMembershipCh: make(chan struct{}, 1),
		ctx:               ctx,
		cancel:            cancel,
		tlsCfg:            nil,
		option:            opt.NewOption(),
	}
	cli.urls.Store([]string{"tmp://test.url:5255"})
	cli.option.GRPCDialOptions = []grpc.DialOption{grpc.WithBlock()} //nolint:staticcheck
	err := cli.updateMember()
	re.Error(err)
	re.Greater(time.Since(start), 500*time.Millisecond)
}

func TestExecWithBackoffLimitsCalls(t *testing.T) {
	re := require.New(t)
	for _, maxRetryTimes := range []int{0, 1, 3} {
		calls := 0
		err := execWithBackoff(context.Background(), time.Millisecond, maxRetryTimes, func() error {
			calls++
			return errors.New("mock error")
		})
		re.Error(err)
		re.Equal(max(maxRetryTimes, 1), calls)
	}
}

type blockingMetaStorage struct {
	metastorage.Client
	started chan struct{}
}

func (m *blockingMetaStorage) Get(ctx context.Context, _ []byte, _ ...opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
	m.started <- struct{}{}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestTSOMembershipRefreshCanceledWithDispatcher(t *testing.T) {
	discoveryCtx, closeDiscovery := context.WithCancel(t.Context())
	defer closeDiscovery()
	base := NewDefaultServiceDiscovery(discoveryCtx, closeDiscovery, nil, nil).(*serviceDiscovery)
	const pdURL = "http://localhost:2379"
	conn, err := grpc.NewClient("passthrough:///pd", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(func(_ context.Context, method string, _, reply any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
			if method != "/pdpb.PD/GetClusterInfo" {
				return errors.New("unexpected PD method")
			}
			reply.(*pdpb.GetClusterInfoResponse).ServiceModes = []pdpb.ServiceMode{pdpb.ServiceMode_PD_SVC_MODE}
			return nil
		}))
	require.NoError(t, err)
	t.Cleanup(base.Close)
	base.clientConns.Store(pdURL, conn)
	base.leader.Store(&serviceClient{url: pdURL, conn: conn})

	storage := &blockingMetaStorage{started: make(chan struct{}, 1)}
	discovery := NewTSOServiceDiscovery(discoveryCtx, storage, base, 0, nil, nil, opt.NewOption())
	t.Cleanup(discovery.Close)
	dispatcherCtx, closeDispatcher := context.WithCancel(discoveryCtx)
	defer closeDispatcher()
	finished := make(chan error, 1)
	go func() {
		finished <- CheckMemberChangedWithContext(dispatcherCtx, discovery)
	}()

	select {
	case <-storage.started:
	case <-time.After(time.Second):
		t.Fatal("TSO discovery did not start the metadata lookup")
	}
	closeDispatcher()
	select {
	case err := <-finished:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("metadata lookup did not stop with the old dispatcher")
	}
	require.NoError(t, discoveryCtx.Err())
}
