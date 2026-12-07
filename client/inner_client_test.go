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

package pd

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"

	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/client/clients/tso"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/utils/grpcutil"
	sd "github.com/tikv/pd/client/servicediscovery"
)

type delayedDialServiceDiscovery struct {
	sd.ServiceDiscovery
	dialStarted  chan struct{}
	resumeDial   chan struct{}
	dialFinished chan struct{}
	dialOnce     sync.Once
	dialErr      error
	clientConns  sync.Map
}

func (*delayedDialServiceDiscovery) ExecAndAddLeaderSwitchedCallback(callback sd.LeaderSwitchedCallbackFunc) {
	_ = callback("http://127.0.0.1:1")
}

func (s *delayedDialServiceDiscovery) GetOrCreateGRPCConn(url string) (*grpc.ClientConn, error) {
	s.dialOnce.Do(func() {
		close(s.dialStarted)
		<-s.resumeDial
		_, s.dialErr = grpcutil.GetOrCreateGRPCConn(context.Background(), &s.clientConns, url, nil)
		close(s.dialFinished)
	})
	if s.dialErr != nil {
		return nil, s.dialErr
	}
	// The update was canceled while dialing, so no TSO stream is needed.
	return nil, context.Canceled
}

func (s *delayedDialServiceDiscovery) Close() {
	s.clientConns.Range(func(_, value any) bool {
		_ = value.(*grpc.ClientConn).Close()
		return true
	})
}

func TestCloseWaitsForTSOConnectionsBeforeClosingDiscovery(t *testing.T) {
	re := require.New(t)
	discovery := &delayedDialServiceDiscovery{
		ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
		dialStarted:      make(chan struct{}),
		resumeDial:       make(chan struct{}),
		dialFinished:     make(chan struct{}),
	}
	resumeDial := sync.OnceFunc(func() { close(discovery.resumeDial) })
	t.Cleanup(discovery.Close)
	t.Cleanup(resumeDial)
	keeper := &serviceModeKeeper{
		tsoSvcDiscovery: discovery,
		tsoClient: tso.NewClient(context.Background(), opt.NewOption(),
			discovery, &tso.MSStreamBuilderFactory{}),
	}
	t.Cleanup(func() {
		resumeDial()
		keeper.close()
	})
	keeper.tsoClient.Setup()
	select {
	case <-discovery.dialStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("TSO connection update did not start")
	}

	closed := make(chan struct{})
	go func() {
		keeper.close()
		close(closed)
	}()
	// Keep the dial in flight until shutdown either completes or waits for it.
	select {
	case <-closed:
	case <-time.After(100 * time.Millisecond):
	}
	resumeDial()
	select {
	case <-discovery.dialFinished:
	case <-time.After(5 * time.Second):
		t.Fatal("TSO connection update did not finish")
	}
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("TSO client did not close")
	}

	re.NoError(discovery.dialErr)
	conn, ok := discovery.clientConns.Load("http://127.0.0.1:1")
	re.True(ok)
	re.Equal(connectivity.Shutdown, conn.(*grpc.ClientConn).GetState(),
		"a connection created during shutdown must be closed")
}

type recoveringTSOServer struct {
	tsopb.UnimplementedTSOServer
	ready   atomic.Bool
	logical atomic.Int64
	url     string
}

func (s *recoveringTSOServer) FindGroupByKeyspaceID(context.Context, *tsopb.FindGroupByKeyspaceIDRequest) (*tsopb.FindGroupByKeyspaceIDResponse, error) {
	if !s.ready.Load() {
		return &tsopb.FindGroupByKeyspaceIDResponse{Header: &tsopb.ResponseHeader{
			Error: &tsopb.Error{Message: "TSO temporarily unavailable"},
		}}, nil
	}
	return &tsopb.FindGroupByKeyspaceIDResponse{KeyspaceGroup: &tsopb.KeyspaceGroup{
		Members: []*tsopb.KeyspaceGroupMember{{Address: s.url, IsPrimary: true}},
	}}, nil
}

func (s *recoveringTSOServer) Tso(stream tsopb.TSO_TsoServer) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		if err := stream.Send(&tsopb.TsoResponse{
			Count: req.GetCount(),
			Timestamp: &pdpb.Timestamp{
				Physical: 100,
				Logical:  s.logical.Add(int64(req.GetCount())),
			},
		}); err != nil {
			return err
		}
	}
}

type apiModeMembersServer struct {
	testMembersServer
	tsoURL string
	pdMode atomic.Bool
}

func (s *apiModeMembersServer) GetMembers(ctx context.Context, req *pdpb.GetMembersRequest) (*pdpb.GetMembersResponse, error) {
	response, err := s.testMembersServer.GetMembers(ctx, req)
	response.Header.ClusterId = 1
	return response, err
}

func (s *apiModeMembersServer) GetClusterInfo(context.Context, *pdpb.GetClusterInfoRequest) (*pdpb.GetClusterInfoResponse, error) {
	if s.pdMode.Load() {
		return &pdpb.GetClusterInfoResponse{ServiceModes: []pdpb.ServiceMode{pdpb.ServiceMode_PD_SVC_MODE}}, nil
	}
	return &pdpb.GetClusterInfoResponse{
		ServiceModes: []pdpb.ServiceMode{pdpb.ServiceMode_API_SVC_MODE},
		TsoUrls:      []string{s.tsoURL},
	}, nil
}

func newServiceModeTestClient(t *testing.T, opts ...opt.ClientOption) (Client, *apiModeMembersServer, *recoveringTSOServer) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	url := "http://" + listener.Addr().String()
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	tsoServer := &recoveringTSOServer{url: url}
	tsopb.RegisterTSOServer(server, tsoServer)
	pdServer := &apiModeMembersServer{tsoURL: url}
	pdServer.leader.Store(&pdpb.Member{MemberId: 1, ClientUrls: []string{url}})
	pdpb.RegisterPDServer(server, pdServer)
	go func() { _ = server.Serve(listener) }()

	opts = append(opts, opt.WithMaxErrorRetry(1))
	cli, err := NewClientWithContext(t.Context(), "service-mode-test", []string{url}, SecurityOption{}, opts...)
	require.NoError(t, err)
	t.Cleanup(cli.Close)
	return cli, pdServer, tsoServer
}

func TestInitialTSODiscoveryRetriesWhileAPIServiceModePersists(t *testing.T) {
	cli, pdServer, tsoServer := newServiceModeTestClient(t)
	_, _, err := cli.GetTS(t.Context())
	require.ErrorContains(t, err, "tso client is nil")
	inner := cli.(*client).inner
	rm := inner.getResourceManagerDiscovery()
	require.NotNil(t, rm)
	tsoServer.ready.Store(true)
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		physical, _, err := cli.GetTS(ctx)
		return err == nil && physical == 100
	}, 8*time.Second, 100*time.Millisecond)
	require.Same(t, rm, inner.getResourceManagerDiscovery())

	inner.RLock()
	conn := inner.tsoSvcDiscovery.GetServingEndpointClientConn()
	inner.RUnlock()
	require.NotNil(t, conn)
	pdServer.pdMode.Store(true)
	require.Eventually(t, func() bool {
		return inner.getTSOProvider() == tsoProviderPD
	}, 8*time.Second, 100*time.Millisecond)
	require.Nil(t, inner.getResourceManagerDiscovery())
	require.Equal(t, connectivity.Shutdown, conn.GetState())
}

func TestTSOProxyKeepsClientAcrossServiceModes(t *testing.T) {
	cli, pdServer, _ := newServiceModeTestClient(t, opt.WithTSOServerProxyOption(true))
	inner := cli.(*client).inner
	proxy := inner.getTSOClient()
	require.NotNil(t, proxy)
	require.Equal(t, tsoProviderPD, inner.getTSOProvider())
	require.NotNil(t, inner.getResourceManagerDiscovery())

	pdServer.pdMode.Store(true)
	require.Eventually(t, func() bool {
		return inner.getResourceManagerDiscovery() == nil
	}, 8*time.Second, 100*time.Millisecond)
	require.Same(t, proxy, inner.getTSOClient())

	pdServer.pdMode.Store(false)
	require.Eventually(t, func() bool {
		return inner.getResourceManagerDiscovery() != nil
	}, 8*time.Second, 100*time.Millisecond)
	require.Same(t, proxy, inner.getTSOClient())
}
