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
	"fmt"
	"log"
	"net"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	pb "google.golang.org/grpc/examples/helloworld/helloworld"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/pdpb"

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

func newDiscoveryTestConn(t *testing.T, interceptor grpc.UnaryServerInterceptor) *grpc.ClientConn {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer(grpc.UnaryInterceptor(interceptor))
	pdpb.RegisterPDServer(server, &pdpb.UnimplementedPDServer{})
	healthpb.RegisterHealthServer(server, health.NewServer())
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-serveErr; !errors.Is(err, grpc.ErrServerStopped) {
			require.NoError(t, err)
		}
	})

	conn, err := grpc.NewClient("passthrough:///discovery-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return conn
}

const discoveryTestEndpoint = "http://discovery-test"

func newTestServiceDiscovery(t *testing.T, interceptor grpc.UnaryServerInterceptor) *serviceDiscovery {
	t.Helper()
	cli := &serviceDiscovery{ctx: t.Context(), option: opt.NewOption()}
	cli.clientConns.Store(discoveryTestEndpoint, newDiscoveryTestConn(t, interceptor))
	return cli
}

func discoveryTestResponse(method string) (any, error) {
	header := &pdpb.ResponseHeader{ClusterId: 42}
	switch method {
	case "/pdpb.PD/GetMembers":
		return &pdpb.GetMembersResponse{Header: header}, nil
	case "/pdpb.PD/GetClusterInfo":
		return &pdpb.GetClusterInfoResponse{Header: header}, nil
	default:
		return nil, fmt.Errorf("unexpected RPC method %q", method)
	}
}

func requireDiscoveryDeadlineExceeded(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	// The discovery methods include the underlying error as text.
	require.True(t, strings.Contains(err.Error(), context.DeadlineExceeded.Error()) ||
		strings.Contains(err.Error(), "code = "+codes.DeadlineExceeded.String()), "expected deadline exceeded, got %v", err)
}

func TestDiscoverySharedRPCTimeout(t *testing.T) {
	for _, rpc := range []struct {
		name string
		call func(*serviceDiscovery, context.Context, string, time.Duration) (uint64, error)
	}{
		{"GetMembers", func(cli *serviceDiscovery, ctx context.Context, url string, timeout time.Duration) (uint64, error) {
			resp, err := cli.getMembers(ctx, url, timeout)
			return resp.GetHeader().GetClusterId(), err
		}},
		{"GetClusterInfo", func(cli *serviceDiscovery, ctx context.Context, url string, timeout time.Duration) (uint64, error) {
			resp, err := cli.getClusterInfo(ctx, url, timeout)
			return resp.GetHeader().GetClusterId(), err
		}},
	} {
		t.Run(rpc.name+"/RetryAfterTimeout", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				cli := newTestServiceDiscovery(t, func(ctx context.Context, _ any, info *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
					if calls.Add(1) == 1 {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return discoveryTestResponse(info.FullMethod)
				})

				start := time.Now()
				_, err := rpc.call(cli, t.Context(), discoveryTestEndpoint, UpdateMemberTimeout)
				requireDiscoveryDeadlineExceeded(t, err)
				require.Equal(t, UpdateMemberTimeout, time.Since(start))
				require.Equal(t, int32(1), calls.Load())

				time.Sleep(UpdateMemberBackOffBaseTime)
				clusterID, err := rpc.call(cli, t.Context(), discoveryTestEndpoint, UpdateMemberTimeout)
				require.Equal(t, int32(2), calls.Load())
				require.NoError(t, err)
				require.Equal(t, uint64(42), clusterID)
			})
		})

		for _, scenario := range []struct {
			name          string
			shortWait     time.Duration
			responseDelay time.Duration
			wantCalls     int32
			mixedTimeouts bool
		}{
			{"CallerCancelIsolation", 30 * time.Millisecond, 100 * time.Millisecond, 1, false},
			{"MixedTimeoutIsolation", UpdateMemberTimeout, 1500 * time.Millisecond, 2, true},
		} {
			t.Run(rpc.name+"/"+scenario.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var calls atomic.Int32
					cli := newTestServiceDiscovery(t, func(ctx context.Context, _ any, info *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
						calls.Add(1)
						select {
						case <-time.After(scenario.responseDelay):
							return discoveryTestResponse(info.FullMethod)
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					})

					shortCtx := t.Context()
					shortRPCTimeout, longRPCTimeout := 500*time.Millisecond, 500*time.Millisecond
					if scenario.mixedTimeouts {
						cli.option.Timeout = 3 * UpdateMemberTimeout
						shortRPCTimeout, longRPCTimeout = UpdateMemberTimeout, cli.option.Timeout
					} else {
						var cancel context.CancelFunc
						shortCtx, cancel = context.WithTimeout(shortCtx, scenario.shortWait)
						defer cancel()
					}

					start := time.Now()
					shortErr := make(chan error, 1)
					go func() {
						_, err := rpc.call(cli, shortCtx, discoveryTestEndpoint, shortRPCTimeout)
						shortErr <- err
					}()
					synctest.Wait()
					require.Equal(t, int32(1), calls.Load())

					var clusterID uint64
					longErr := make(chan error, 1)
					go func() {
						var err error
						clusterID, err = rpc.call(cli, t.Context(), discoveryTestEndpoint, longRPCTimeout)
						longErr <- err
					}()
					synctest.Wait()
					err := <-shortErr
					if scenario.mixedTimeouts {
						requireDiscoveryDeadlineExceeded(t, err)
					} else {
						require.ErrorContains(t, err, context.DeadlineExceeded.Error())
					}
					require.Equal(t, scenario.shortWait, time.Since(start))
					require.NoError(t, <-longErr)
					require.Equal(t, scenario.responseDelay, time.Since(start))
					require.Equal(t, uint64(42), clusterID)
					require.Equal(t, scenario.wantCalls, calls.Load())
				})
			})
		}
	}
}

func TestCheckLeaderHealthTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		conn := newDiscoveryTestConn(t, func(ctx context.Context, _ any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
			if calls.Add(1) == 1 {
				select {
				case <-time.After(400 * time.Millisecond):
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
		})
		cli := &serviceDiscovery{
			option: opt.NewOption(),
			apiCandidateNodes: [apiKindCount]*serviceBalancer{
				newServiceBalancer(emptyErrorFn), newServiceBalancer(regionAPIErrorFn),
			},
		}
		cli.option.Timeout = 5 * time.Second
		cli.option.EnableForwarding = true
		leader := newPDServiceClient("http://leader", "http://leader", conn, true)
		follower := newPDServiceClient("http://follower", "http://leader", conn, false)
		cli.leader.Store(leader)
		for _, balancer := range cli.apiCandidateNodes {
			balancer.set([]ServiceClient{leader, follower})
		}
		require.Equal(t, leader.GetURL(), cli.GetServiceClient().GetURL())

		start := time.Now()
		cli.checkLeaderHealth(t.Context())

		require.Equal(t, MemberHealthCheckInterval/3, time.Since(start))
		require.False(t, leader.Available())
		require.Equal(t, int32(1), calls.Load())
		require.Equal(t, follower.GetURL(), cli.GetServiceClient().GetURL())
		require.Equal(t, follower.GetURL(), cli.GetServiceClientByKind(UniversalAPIKind).GetURL())

		cli.checkLeaderHealth(t.Context())
		require.True(t, leader.Available())
		require.Equal(t, leader.GetURL(), cli.GetServiceClient().GetURL())
	})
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
