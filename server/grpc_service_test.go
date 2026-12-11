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

package server

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/schedulingpb"
	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/pkg/errs"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/tso"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/server/cluster"
	"github.com/tikv/pd/server/config"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

type closedGlobalConfigWatcher struct {
	clientv3.Watcher
}

func (closedGlobalConfigWatcher) Watch(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan {
	ch := make(chan clientv3.WatchResponse)
	close(ch)
	return ch
}

type globalConfigWatchStream struct {
	pdpb.PD_WatchGlobalConfigServer
	ctx context.Context
}

func (s globalConfigWatchStream) Context() context.Context {
	return s.ctx
}

func TestWatchGlobalConfigClosedChannel(t *testing.T) {
	for _, scenario := range []string{"request canceled", "request expired", "server canceled", "unexpected close"} {
		t.Run(scenario, func(t *testing.T) {
			re := require.New(t)
			serverCtx, stopServer := context.WithCancel(t.Context())
			defer stopServer()
			requestCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch scenario {
			case "request canceled":
				cancel()
			case "request expired":
				var expire context.CancelFunc
				requestCtx, expire = context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
				defer expire()
			case "server canceled":
				stopServer()
			}
			grpcServer := &GrpcServer{Server: &Server{
				ctx:                             serverCtx,
				client:                          &clientv3.Client{Watcher: closedGlobalConfigWatcher{}},
				serviceMiddlewarePersistOptions: config.NewServiceMiddlewarePersistOptions(&config.ServiceMiddlewareConfig{}),
			}}
			// Exercise arbitration when both cancellation and channel closure are ready.
			for range 100 {
				err := grpcServer.WatchGlobalConfig(&pdpb.WatchGlobalConfigRequest{}, globalConfigWatchStream{ctx: requestCtx})
				if scenario == "unexpected close" {
					re.EqualError(err, "watch channel closed unexpectedly")
				} else {
					re.NoError(err)
				}
			}
		})
	}
}

func TestValidatePDForwardedHostWithoutLeader(t *testing.T) {
	grpcServer := &GrpcServer{Server: &Server{member: member.NewMember(nil, nil, 1)}}
	err := grpcServer.validatePDForwardedHost("http://127.0.0.1:2379")
	require.ErrorIs(t, err, errs.ErrNotLeader)
	require.Equal(t, codes.Unavailable, status.Code(err))
}

func TestGetMinTSClassicAllocatorError(t *testing.T) {
	ctx := t.Context()
	etcds, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	t.Cleanup(clean)

	previousClusterID := keypath.ClusterID()
	t.Cleanup(func() { keypath.SetClusterID(previousClusterID) })
	const clusterID = 12345
	keypath.SetClusterID(clusterID)

	etcd := etcds[0]
	etcdConfig := etcd.Config()
	pdMember := member.NewMember(etcd, client, uint64(etcd.Server.ID()))
	pdMember.InitMemberInfo(etcdConfig.AdvertiseClientUrls[0].String(), etcdConfig.AdvertisePeerUrls[0].String(), etcdConfig.Name)
	require.NoError(t, pdMember.Campaign(ctx, 60))
	t.Cleanup(pdMember.Resign)
	pdMember.PromoteSelf()

	// PD is serving, but the embedded TSO member has no serving term.
	tsoMember := &embeddedTSOMember{Member: pdMember}
	allocator := tso.NewAllocator(ctx, 0, tsoMember, storage.NewStorageWithEtcdBackend(client), &tso.TestServiceConfig{
		TSOUpdatePhysicalInterval: time.Second,
	})
	t.Cleanup(allocator.Close)
	grpcServer := &GrpcServer{Server: &Server{
		member:                          pdMember,
		tsoMember:                       tsoMember,
		tsoAllocator:                    allocator,
		persistOptions:                  config.NewPersistOptions(config.NewConfig()),
		serviceMiddlewarePersistOptions: config.NewServiceMiddlewarePersistOptions(&config.ServiceMiddlewareConfig{}),
	}}
	grpcServer.isRunning.Store(1)

	response, err := grpcServer.GetMinTS(ctx, &pdpb.GetMinTSRequest{
		Header: &pdpb.RequestHeader{ClusterId: clusterID},
	})
	require.NoError(t, err)
	headerErr := response.GetHeader().GetError()
	require.NotNil(t, headerErr)
	require.Equal(t, pdpb.ErrorType_UNKNOWN, headerErr.GetType())
	require.Contains(t, headerErr.GetMessage(), "generate timestamp failed, requested pd "+errs.NotLeaderErr+" of cluster")
}

type minTSService struct {
	tsopb.TSOServer
	response *tsopb.GetMinTSResponse
}

func (s *minTSService) GetMinTS(context.Context, *tsopb.GetMinTSRequest) (*tsopb.GetMinTSResponse, error) {
	return s.response, nil
}

func TestGetMinTSPrimaryWithoutRegistration(t *testing.T) {
	for _, scenario := range []struct {
		name    string
		total   uint32
		serving uint32
	}{
		{"default group", 1, 1},
		{"incomplete groups", 2, 1},
		{"all groups on primary", 2, 2},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			re := require.New(t)
			listener := bufconn.Listen(1024 * 1024)
			transport := grpc.NewServer()
			want := &pdpb.Timestamp{Physical: 100, Logical: 1}
			tsopb.RegisterTSOServer(transport, &minTSService{response: &tsopb.GetMinTSResponse{
				Timestamp: want, KeyspaceGroupsTotal: scenario.total, KeyspaceGroupsServing: scenario.serving,
			}})
			serveErr := make(chan error, 1)
			go func() { serveErr <- transport.Serve(listener) }()
			t.Cleanup(func() {
				transport.Stop()
				re.NoError(<-serveErr)
			})
			conn, err := grpc.NewClient("passthrough:///tso-primary",
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
				grpc.WithTransportCredentials(insecure.NewCredentials()))
			re.NoError(err)
			t.Cleanup(func() { re.NoError(conn.Close()) })
			server := &GrpcServer{Server: &Server{ctx: t.Context()}}
			server.isRunning.Store(1)
			_, err = server.GetMinTSFromTSOService()
			re.ErrorContains(err, "no tso servers/pods discovered")
			server.SetServicePrimaryAddr(mcs.TSOServiceName, "tso-primary")
			server.clientConns.Store("tso-primary", conn)
			ts, err := server.GetMinTSFromTSOService()
			if scenario.serving != scenario.total {
				re.ErrorContains(err, "can't query all the tso keyspace groups")
				return
			}
			re.NoError(err)
			re.Equal(want, ts)
		})
	}
}

func TestIsSamePDClientURL(t *testing.T) {
	testCases := []struct {
		name   string
		first  string
		second string
		same   bool
	}{
		{name: "same HTTP URL", first: "http://127.0.0.1:2379", second: "http://127.0.0.1:2379", same: true},
		{name: "same HTTPS URL", first: "https://127.0.0.1:2379", second: "https://127.0.0.1:2379", same: true},
		{name: "HTTP to HTTPS", first: "http://127.0.0.1:2379", second: "https://127.0.0.1:2379", same: true},
		{name: "HTTPS to HTTP", first: "https://127.0.0.1:2379", second: "http://127.0.0.1:2379", same: true},
		{name: "uppercase scheme", first: "HTTP://127.0.0.1:2379", second: "https://127.0.0.1:2379"},
		{name: "different host", first: "http://127.0.0.1:2379", second: "https://127.0.0.2:2379"},
		{name: "different port", first: "http://127.0.0.1:2379", second: "https://127.0.0.1:2380"},
		{name: "different path", first: "http://127.0.0.1:2379", second: "https://127.0.0.1:2379/path"},
		{name: "different query", first: "http://127.0.0.1:2379", second: "https://127.0.0.1:2379?query=value"},
		{name: "nested scheme", first: "http://127.0.0.1:2379", second: "https://http://127.0.0.1:2379"},
		{name: "missing scheme", first: "http://127.0.0.1:2379", second: "127.0.0.1:2379"},
		{name: "unsupported scheme", first: "http://127.0.0.1:2379", second: "ftp://127.0.0.1:2379"},
		{name: "same unsupported URL", first: "ftp://127.0.0.1:2379", second: "ftp://127.0.0.1:2379"},
		{name: "empty URLs"},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			require.Equal(t, testCase.same, isSamePDClientURL(testCase.first, testCase.second))
		})
	}
}

func TestNewSchedulingAskBatchSplitRequestPreservesReason(t *testing.T) {
	re := require.New(t)
	req := newSchedulingAskBatchSplitRequest(&pdpb.AskBatchSplitRequest{
		Header:     &pdpb.RequestHeader{ClusterId: 1, SenderId: 2},
		Region:     &metapb.Region{Id: 100},
		SplitCount: 3,
		Reason:     pdpb.SplitReason_LOAD,
	})
	re.Equal(uint64(1), req.GetHeader().GetClusterId())
	re.Equal(uint64(2), req.GetHeader().GetSenderId())
	re.Equal(uint64(100), req.GetRegion().GetId())
	re.Equal(uint32(3), req.GetSplitCount())
	re.Equal(pdpb.SplitReason_LOAD, req.GetReason())
}

func TestConvertSchedulingHeaderPreservesError(t *testing.T) {
	testCases := []struct {
		name string
		in   *schedulingpb.Error
		want *pdpb.Error
	}{
		{
			name: "ok",
		},
		{
			name: "not bootstrapped",
			in:   &schedulingpb.Error{Type: schedulingpb.ErrorType_NOT_BOOTSTRAPPED, Message: "cluster is not initialized"},
			want: &pdpb.Error{Type: pdpb.ErrorType_NOT_BOOTSTRAPPED, Message: "cluster is not initialized"},
		},
		{
			name: "already bootstrapped",
			in:   &schedulingpb.Error{Type: schedulingpb.ErrorType_ALREADY_BOOTSTRAPPED, Message: "cluster is already bootstrapped"},
			want: &pdpb.Error{Type: pdpb.ErrorType_ALREADY_BOOTSTRAPPED, Message: "cluster is already bootstrapped"},
		},
		{
			name: "invalid value",
			in:   &schedulingpb.Error{Type: schedulingpb.ErrorType_INVALID_VALUE, Message: "bad request"},
			want: &pdpb.Error{Type: pdpb.ErrorType_INVALID_VALUE, Message: "bad request"},
		},
		{
			name: "region not found",
			in:   &schedulingpb.Error{Type: schedulingpb.ErrorType_UNKNOWN, Message: "region not found"},
			want: &pdpb.Error{Type: pdpb.ErrorType_REGION_NOT_FOUND, Message: "region not found"},
		},
		{
			name: "unknown",
			in:   &schedulingpb.Error{Type: schedulingpb.ErrorType_CLUSTER_MISMATCHED, Message: "cluster mismatch"},
			want: &pdpb.Error{Type: pdpb.ErrorType_UNKNOWN, Message: "cluster mismatch"},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			re := require.New(t)
			header := convertHeader(&schedulingpb.ResponseHeader{
				ClusterId: 1,
				Error:     testCase.in,
			})
			re.Equal(uint64(1), header.GetClusterId())
			re.Equal(testCase.want, header.GetError())
		})
	}
}

func TestServiceDiscoveryRPCsReturnUnavailableWhenServerIsNotRunning(t *testing.T) {
	grpcServer := &GrpcServer{Server: &Server{
		serviceMiddlewarePersistOptions: config.NewServiceMiddlewarePersistOptions(&config.ServiceMiddlewareConfig{}),
	}}
	listener := bufconn.Listen(1024 * 1024)
	transport := grpc.NewServer()
	pdpb.RegisterPDServer(transport, grpcServer)
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- transport.Serve(listener)
	}()
	t.Cleanup(func() {
		transport.Stop()
		require.NoError(t, <-serveErr)
	})
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	client := pdpb.NewPDClient(conn)

	members, err := client.GetMembers(context.Background(), &pdpb.GetMembersRequest{})
	require.Nil(t, members)
	require.Equal(t, codes.Unavailable, status.Code(err))

	clusterInfo, err := client.GetClusterInfo(context.Background(), &pdpb.GetClusterInfoRequest{})
	require.Nil(t, clusterInfo)
	require.Equal(t, codes.Unavailable, status.Code(err))
}

func TestQueryRegionReturnsUnavailableWhenServerIsNotRunning(t *testing.T) {
	re := require.New(t)
	previousClusterID := keypath.ClusterID()
	t.Cleanup(func() { keypath.SetClusterID(previousClusterID) })
	const clusterID = 12345
	keypath.SetClusterID(clusterID)

	grpcServer := &GrpcServer{Server: &Server{
		member:                          &member.Member{},
		serviceMiddlewarePersistOptions: config.NewServiceMiddlewarePersistOptions(&config.ServiceMiddlewareConfig{}),
	}}
	listener := bufconn.Listen(1024 * 1024)
	transport := grpc.NewServer()
	pdpb.RegisterPDServer(transport, grpcServer)
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- transport.Serve(listener)
	}()
	t.Cleanup(func() {
		transport.Stop()
		re.NoError(<-serveErr)
	})
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	re.NoError(err)
	t.Cleanup(func() { re.NoError(conn.Close()) })
	client := pdpb.NewPDClient(conn)

	// 1. Pre-start (isRunning == 0, s.cluster == nil): both empty CloseSend probe and
	// data request must return Unavailable (ErrNotStarted) rather than succeeding or panicking.
	t.Run("probe before server starts", func(t *testing.T) {
		re := require.New(t)
		probeStream, err := client.QueryRegion(t.Context())
		re.NoError(err)
		re.NoError(probeStream.CloseSend())
		_, err = probeStream.Recv()
		re.Equal(codes.Unavailable, status.Code(err))
		re.ErrorContains(err, errs.ErrNotStarted.Error())
	})

	req := &pdpb.QueryRegionRequest{
		Header: &pdpb.RequestHeader{ClusterId: clusterID},
		Keys:   [][]byte{[]byte("a")},
	}
	t.Run("query before server starts", func(t *testing.T) {
		re := require.New(t)
		preStartStream, err := client.QueryRegion(t.Context())
		re.NoError(err)
		_ = preStartStream.Send(req)
		_, err = preStartStream.Recv()
		re.Equal(codes.Unavailable, status.Code(err))
		re.ErrorContains(err, errs.ErrNotStarted.Error())
	})

	// 2. Active stream opened while running must also return Unavailable once the server closes.
	t.Run("query after server closes", func(t *testing.T) {
		re := require.New(t)
		grpcServer.cluster = &cluster.RaftCluster{}
		grpcServer.isRunning.Store(1)
		activeStream, err := client.QueryRegion(t.Context())
		re.NoError(err)
		re.NoError(activeStream.Send(req))
		resp, err := activeStream.Recv()
		re.NoError(err)
		re.Equal(pdpb.ErrorType_REGION_NOT_FOUND, resp.GetHeader().GetError().GetType())

		grpcServer.isRunning.Store(0)
		re.NoError(activeStream.Send(req))
		_, err = activeStream.Recv()
		re.Equal(codes.Unavailable, status.Code(err))
		re.ErrorContains(err, errs.ErrNotStarted.Error())
	})
}

func TestGetMembersErrorResult(t *testing.T) {
	notStarted := errors.WithStack(errs.ErrServerNotStarted.FastGenByArgs())
	response, err := getMembersErrorResult(notStarted)
	require.Nil(t, response)
	require.Equal(t, codes.Unavailable, status.Code(err))

	internalErr := errors.New("failed to load members")
	response, err = getMembersErrorResult(internalErr)
	require.NoError(t, err)
	require.Equal(t, pdpb.ErrorType_UNKNOWN, response.GetHeader().GetError().GetType())
	require.Equal(t, internalErr.Error(), response.GetHeader().GetError().GetMessage())
}
