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
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"

	"github.com/tikv/pd/client/clients/metastorage"
	"github.com/tikv/pd/client/constants"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/utils/grpcutil"
	sd "github.com/tikv/pd/client/servicediscovery"
)

type testServiceDiscovery struct {
	servingURL  string
	keyspaceID  uint32
	clientConns sync.Map

	getOrCreateHookMu sync.RWMutex
	getOrCreateHook   func()
}

func newTestServiceDiscovery(servingURL string, conn *grpc.ClientConn) *testServiceDiscovery {
	t := &testServiceDiscovery{
		servingURL: servingURL,
	}
	t.clientConns.Store(servingURL, conn)
	return t
}

func (*testServiceDiscovery) Init() error                { return nil }
func (*testServiceDiscovery) Close()                     {}
func (*testServiceDiscovery) GetClusterID() uint64       { return 0 }
func (t *testServiceDiscovery) GetKeyspaceID() uint32    { return t.keyspaceID }
func (t *testServiceDiscovery) SetKeyspaceID(id uint32)  { t.keyspaceID = id }
func (*testServiceDiscovery) GetKeyspaceGroupID() uint32 { return 0 }
func (t *testServiceDiscovery) GetServiceURLs() []string { return []string{t.servingURL} }
func (t *testServiceDiscovery) GetServingEndpointClientConn() *grpc.ClientConn {
	conn, _ := t.clientConns.Load(t.servingURL)
	if conn == nil {
		return nil
	}
	return conn.(*grpc.ClientConn)
}
func (t *testServiceDiscovery) GetClientConns() *sync.Map                        { return &t.clientConns }
func (t *testServiceDiscovery) GetServingURL() string                            { return t.servingURL }
func (*testServiceDiscovery) GetBackupURLs() []string                            { return nil }
func (*testServiceDiscovery) GetServiceClient() sd.ServiceClient                 { return nil }
func (*testServiceDiscovery) GetServiceClientByKind(sd.APIKind) sd.ServiceClient { return nil }
func (*testServiceDiscovery) GetAllServiceClients() []sd.ServiceClient           { return nil }
func (t *testServiceDiscovery) GetOrCreateGRPCConn(url string) (*grpc.ClientConn, error) {
	t.getOrCreateHookMu.RLock()
	hook := t.getOrCreateHook
	t.getOrCreateHookMu.RUnlock()
	if hook != nil {
		hook()
	}
	conn, ok := t.clientConns.Load(url)
	if !ok {
		return nil, errors.New("unexpected URL")
	}
	return conn.(*grpc.ClientConn), nil
}
func (t *testServiceDiscovery) setGetOrCreateHook(hook func()) {
	t.getOrCreateHookMu.Lock()
	t.getOrCreateHook = hook
	t.getOrCreateHookMu.Unlock()
}
func (t *testServiceDiscovery) RemoveClientConn(url string) {
	t.clientConns.Delete(url)
}
func (*testServiceDiscovery) ScheduleCheckMemberChanged() {}
func (*testServiceDiscovery) CheckMemberChanged() error   { return nil }
func (t *testServiceDiscovery) ExecAndAddLeaderSwitchedCallback(cb sd.LeaderSwitchedCallbackFunc) {
	_ = cb(t.servingURL)
}
func (*testServiceDiscovery) AddLeaderSwitchedCallback(sd.LeaderSwitchedCallbackFunc) {}
func (*testServiceDiscovery) AddMembersChangedCallback(func())                        {}

var _ sd.ServiceDiscovery = (*testServiceDiscovery)(nil)

type fakeMetaStorageClient struct {
	value []byte
}

func (*fakeMetaStorageClient) Watch(context.Context, []byte, ...opt.MetaStorageOption) (chan *metastorage.WatchResponse, error) {
	return nil, errors.New("not implemented")
}

func (f *fakeMetaStorageClient) Get(context.Context, []byte, ...opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
	if len(f.value) == 0 {
		return &meta_storagepb.GetResponse{
			Header: &meta_storagepb.ResponseHeader{Revision: 1},
		}, nil
	}
	return &meta_storagepb.GetResponse{
		Header: &meta_storagepb.ResponseHeader{Revision: 1},
		Kvs: []*meta_storagepb.KeyValue{
			{Value: f.value},
		},
		Count: 1,
	}, nil
}

func (*fakeMetaStorageClient) Put(context.Context, []byte, []byte, ...opt.MetaStorageOption) (*meta_storagepb.PutResponse, error) {
	return nil, errors.New("not implemented")
}

var _ metastorage.Client = (*fakeMetaStorageClient)(nil)

type testRMServer struct {
	rmpb.UnimplementedResourceManagerServer
	meta_storagepb.UnimplementedMetaStorageServer
	id  string
	get func(*meta_storagepb.GetRequest) (*meta_storagepb.GetResponse, error)

	listCount   atomic.Int32
	getCount    atomic.Int32
	addCount    atomic.Int32
	modifyCount atomic.Int32
	deleteCount atomic.Int32
	tokenCount  atomic.Int32
	getErr      error

	blockTokenResponse   bool
	holdTokenResponse    chan struct{}
	tokenRequestReceived chan struct{}
}

func (s *testRMServer) ListResourceGroups(context.Context, *rmpb.ListResourceGroupsRequest) (*rmpb.ListResourceGroupsResponse, error) {
	s.listCount.Add(1)
	return &rmpb.ListResourceGroupsResponse{
		Groups: []*rmpb.ResourceGroup{
			{Name: s.id},
		},
	}, nil
}

func (s *testRMServer) GetResourceGroup(context.Context, *rmpb.GetResourceGroupRequest) (*rmpb.GetResourceGroupResponse, error) {
	s.getCount.Add(1)
	if s.getErr != nil {
		return nil, s.getErr
	}
	return &rmpb.GetResourceGroupResponse{
		Group: &rmpb.ResourceGroup{
			Name: s.id,
		},
	}, nil
}

func (s *testRMServer) AddResourceGroup(context.Context, *rmpb.PutResourceGroupRequest) (*rmpb.PutResourceGroupResponse, error) {
	s.addCount.Add(1)
	return &rmpb.PutResourceGroupResponse{Body: "add@" + s.id}, nil
}

func (s *testRMServer) ModifyResourceGroup(context.Context, *rmpb.PutResourceGroupRequest) (*rmpb.PutResourceGroupResponse, error) {
	s.modifyCount.Add(1)
	return &rmpb.PutResourceGroupResponse{Body: "modify@" + s.id}, nil
}

func (s *testRMServer) DeleteResourceGroup(context.Context, *rmpb.DeleteResourceGroupRequest) (*rmpb.DeleteResourceGroupResponse, error) {
	s.deleteCount.Add(1)
	return &rmpb.DeleteResourceGroupResponse{Body: "delete@" + s.id}, nil
}

func (s *testRMServer) AcquireTokenBuckets(stream rmpb.ResourceManager_AcquireTokenBucketsServer) error {
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		s.tokenCount.Add(1)
		if s.tokenRequestReceived != nil {
			select {
			case s.tokenRequestReceived <- struct{}{}:
			default:
			}
		}
		if s.blockTokenResponse {
			<-stream.Context().Done()
			return stream.Context().Err()
		}
		if s.holdTokenResponse != nil {
			select {
			case <-s.holdTokenResponse:
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
		}
		resp := &rmpb.TokenBucketsResponse{
			Responses: make([]*rmpb.TokenBucketResponse, 0, len(req.GetRequests())),
		}
		for _, tokenReq := range req.GetRequests() {
			resp.Responses = append(resp.Responses, &rmpb.TokenBucketResponse{
				ResourceGroupName: tokenReq.GetResourceGroupName(),
				KeyspaceId:        &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: constants.NullKeyspaceID}},
			})
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

func startTestRMServer(t *testing.T, id string, opts ...func(*testRMServer)) (string, *testRMServer, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	server := grpc.NewServer()
	rmServer := &testRMServer{id: id}
	for _, opt := range opts {
		opt(rmServer)
	}
	rmpb.RegisterResourceManagerServer(server, rmServer)
	meta_storagepb.RegisterMetaStorageServer(server, rmServer)

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.Serve(listener)
	}()

	addr := "http://" + listener.Addr().String()
	cleanup := func() {
		server.Stop()
		_ = listener.Close()
		<-done
	}
	return addr, rmServer, cleanup
}

func waitResourceManagerDiscoveryReady(t *testing.T, discovery *sd.ResourceManagerDiscovery) {
	t.Helper()
	require.Eventually(t, func() bool {
		return discovery.GetConn() != nil
	}, 3*time.Second, 10*time.Millisecond)
}

func newTestResourceManagerDiscovery(t *testing.T, ctx context.Context, serviceURL string) *sd.ResourceManagerDiscovery {
	t.Helper()
	participant := &rmpb.Participant{ListenUrls: []string{serviceURL}}
	value, err := proto.Marshal(participant)
	require.NoError(t, err)

	opt := opt.NewOption()
	opt.InitMetrics = false

	discovery := sd.NewResourceManagerDiscovery(
		ctx,
		1,
		&fakeMetaStorageClient{value: value},
		nil,
		opt,
		func(string) error { return nil },
	)
	discovery.Init()
	waitResourceManagerDiscoveryReady(t, discovery)
	return discovery
}

func newInnerClientForRMRouteTest(t *testing.T, ctx context.Context, pdAddr string) *innerClient {
	t.Helper()
	conn, err := grpcutil.GetClientConn(ctx, pdAddr, nil)
	require.NoError(t, err)

	serviceDiscovery := newTestServiceDiscovery(pdAddr, conn)
	opt := opt.NewOption()
	opt.InitMetrics = false

	inner := &innerClient{
		keyspaceID:              constants.NullKeyspaceID,
		serviceDiscovery:        serviceDiscovery,
		updateTokenConnectionCh: make(chan struct{}, 1),
		ctx:                     ctx,
		option:                  opt,
	}
	t.Cleanup(func() {
		_ = conn.Close()
	})
	return inner
}

func TestGroupSettingsPathPrefixBytes(t *testing.T) {
	re := require.New(t)
	// Null keyspace should use the legacy prefix.
	prefix := GroupSettingsPathPrefixBytes(constants.NullKeyspaceID)
	re.Equal("resource_group/settings", string(prefix))
	// Non-null keyspace should use the keyspace-specific prefix.
	prefix = GroupSettingsPathPrefixBytes(1)
	re.Equal("resource_group/keyspace/settings/1/", string(prefix))
	for _, other := range []string{"resource_group/keyspace/settings/10/g", "resource_group/keyspace/settings/11/g"} {
		re.False(strings.HasPrefix(other, string(prefix)))
	}
}

func (s *testRMServer) Get(_ context.Context, req *meta_storagepb.GetRequest) (*meta_storagepb.GetResponse, error) {
	return s.get(req)
}

func TestLoadResourceGroupsSnapshot(t *testing.T) {
	for _, size := range []int{-1, 32, 1500 << 10} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			re := require.New(t)
			var snapshot []*meta_storagepb.KeyValue
			for _, id := range []uint32{1, 10, 11} {
				for _, name := range []string{"a", "b", "c"} {
					if size < 0 {
						continue
					}
					group := &rmpb.ResourceGroup{Name: name, Priority: id, BackgroundSettings: &rmpb.BackgroundSettings{JobTypes: []string{strings.Repeat("x", size)}}}
					value, err := proto.Marshal(group)
					re.NoError(err)
					snapshot = append(snapshot, &meta_storagepb.KeyValue{Key: []byte(fmt.Sprintf("resource_group/keyspace/settings/%d/%s", id, name)), Value: value})
				}
			}
			var requests atomic.Int32
			var paged atomic.Bool
			addr, _, cleanup := startTestRMServer(t, "snapshot", func(s *testRMServer) {
				s.get = func(req *meta_storagepb.GetRequest) (*meta_storagepb.GetResponse, error) {
					requests.Add(1)
					revision := int64(10)
					if paged.Load() {
						// The store advances after the first page; later pages must retain revision 10.
						if req.Revision != 10 {
							t.Errorf("snapshot page revision = %d, want 10", req.Revision)
						}
						revision = 11
					}
					resp := &meta_storagepb.GetResponse{Header: &meta_storagepb.ResponseHeader{Revision: revision}}
					for _, kv := range snapshot {
						if string(kv.Key) >= string(req.Key) && string(kv.Key) < string(req.RangeEnd) {
							resp.Count++
							if req.Limit == 0 || int64(len(resp.Kvs)) < req.Limit {
								resp.Kvs = append(resp.Kvs, kv)
							}
						}
					}
					resp.More = resp.Count > int64(len(resp.Kvs))
					if resp.More && resp.Size() <= 4<<20 {
						paged.Store(true)
					}
					return resp, nil
				}
			})
			t.Cleanup(cleanup)
			inner := newInnerClientForRMRouteTest(t, t.Context(), addr)
			inner.keyspaceID = 1
			groups, revision, err := (&client{inner: inner}).LoadResourceGroups(t.Context())
			re.NoError(err)
			re.Equal(int64(10), revision)
			re.NotNil(groups)
			if size < 0 {
				re.Empty(groups)
			} else {
				re.Len(groups, 3)
			}
			for i, group := range groups {
				re.Equal(string(rune('a'+i)), group.Name)
				re.Equal(uint32(1), group.Priority)
			}
			if size == 1500<<10 {
				re.True(paged.Load(), "the aggregate snapshot must exceed the default receive limit")
				re.Greater(requests.Load(), int32(1))
			} else {
				re.Equal(int32(1), requests.Load())
			}
		})
	}
}

func TestResourceManagerWritesUsePDAndReadsUseRM(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	pdAddr, pdServer, pdCleanup := startTestRMServer(t, "pd")
	t.Cleanup(pdCleanup)
	rmAddr, rmServer, rmCleanup := startTestRMServer(t, "rm")
	t.Cleanup(rmCleanup)

	inner := newInnerClientForRMRouteTest(t, ctx, pdAddr)
	inner.resourceManagerDiscovery.Store(newTestResourceManagerDiscovery(t, ctx, rmAddr))
	t.Cleanup(inner.resourceManagerDiscovery.Load().Close)

	cli := &client{inner: inner}

	_, err := cli.ListResourceGroups(ctx)
	require.NoError(t, err)
	_, err = cli.GetResourceGroup(ctx, "test-group")
	require.NoError(t, err)
	_, err = cli.AddResourceGroup(ctx, &rmpb.ResourceGroup{Name: "test-group"})
	require.NoError(t, err)
	_, err = cli.ModifyResourceGroup(ctx, &rmpb.ResourceGroup{Name: "test-group"})
	require.NoError(t, err)
	_, err = cli.DeleteResourceGroup(ctx, "test-group")
	require.NoError(t, err)

	require.EqualValues(t, 0, pdServer.listCount.Load())
	require.EqualValues(t, 0, pdServer.getCount.Load())
	require.EqualValues(t, 1, pdServer.addCount.Load())
	require.EqualValues(t, 1, pdServer.modifyCount.Load())
	require.EqualValues(t, 1, pdServer.deleteCount.Load())

	require.EqualValues(t, 1, rmServer.listCount.Load())
	require.EqualValues(t, 1, rmServer.getCount.Load())
	require.EqualValues(t, 0, rmServer.addCount.Load())
	require.EqualValues(t, 0, rmServer.modifyCount.Load())
	require.EqualValues(t, 0, rmServer.deleteCount.Load())
}

func TestGetResourceGroupPreservesContextErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	pdAddr, _, pdCleanup := startTestRMServer(t, "pd")
	t.Cleanup(pdCleanup)
	rmAddr, rmServer, rmCleanup := startTestRMServer(t, "rm")
	t.Cleanup(rmCleanup)

	inner := newInnerClientForRMRouteTest(t, ctx, pdAddr)
	inner.resourceManagerDiscovery.Store(newTestResourceManagerDiscovery(t, ctx, rmAddr))
	t.Cleanup(inner.resourceManagerDiscovery.Load().Close)

	cli := &client{inner: inner}

	canceledCtx, cancelRequest := context.WithCancel(ctx)
	cancelRequest()
	_, err := cli.GetResourceGroup(canceledCtx, "test-group")
	require.ErrorIs(t, err, context.Canceled)

	expiredCtx, cancelDeadline := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancelDeadline()
	_, err = cli.GetResourceGroup(expiredCtx, "test-group")
	require.ErrorIs(t, err, context.DeadlineExceeded)

	rmServer.getErr = status.Error(codes.DeadlineExceeded, "rm deadline exceeded")
	_, err = cli.GetResourceGroup(ctx, "test-group")
	require.NotErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, codes.DeadlineExceeded, status.Code(errors.Unwrap(err)))
}

func TestTryResourceManagerConnectUsesRMForTokenAndFallbackToPD(t *testing.T) {
	t.Run("prefer-rm-when-available", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)

		pdAddr, pdServer, pdCleanup := startTestRMServer(t, "pd")
		t.Cleanup(pdCleanup)
		rmAddr, rmServer, rmCleanup := startTestRMServer(t, "rm")
		t.Cleanup(rmCleanup)

		inner := newInnerClientForRMRouteTest(t, ctx, pdAddr)
		inner.resourceManagerDiscovery.Store(newTestResourceManagerDiscovery(t, ctx, rmAddr))
		t.Cleanup(inner.resourceManagerDiscovery.Load().Close)

		connection := &resourceManagerConnectionContext{}
		err := inner.tryResourceManagerConnect(ctx, connection)
		require.NoError(t, err)
		require.NotNil(t, connection.stream)
		t.Cleanup(connection.reset)

		err = connection.stream.Send(&rmpb.TokenBucketsRequest{
			Requests: []*rmpb.TokenBucketRequest{{ResourceGroupName: "test-group"}},
		})
		require.NoError(t, err)
		_, err = connection.stream.Recv()
		require.NoError(t, err)

		require.EqualValues(t, 1, rmServer.tokenCount.Load())
		require.EqualValues(t, 0, pdServer.tokenCount.Load())
	})

	t.Run("fallback-to-pd-when-rm-unavailable", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)

		pdAddr, pdServer, pdCleanup := startTestRMServer(t, "pd")
		t.Cleanup(pdCleanup)

		inner := newInnerClientForRMRouteTest(t, ctx, pdAddr)

		connection := &resourceManagerConnectionContext{}
		err := inner.tryResourceManagerConnect(ctx, connection)
		require.NoError(t, err)
		require.NotNil(t, connection.stream)
		t.Cleanup(connection.reset)

		err = connection.stream.Send(&rmpb.TokenBucketsRequest{
			Requests: []*rmpb.TokenBucketRequest{{ResourceGroupName: "test-group"}},
		})
		require.NoError(t, err)
		_, err = connection.stream.Recv()
		require.NoError(t, err)

		require.EqualValues(t, 1, pdServer.tokenCount.Load())
	})
}

func TestTokenDispatcherReconnectsWhenRMEndpointChanges(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	pdRequestReceived := make(chan struct{}, 1)
	pdAddr, pdServer, pdCleanup := startTestRMServer(t, "pd", func(server *testRMServer) {
		server.blockTokenResponse = true
		server.tokenRequestReceived = pdRequestReceived
	})
	t.Cleanup(pdCleanup)
	rmAddr, rmServer, rmCleanup := startTestRMServer(t, "rm")
	t.Cleanup(rmCleanup)

	inner := newInnerClientForRMRouteTest(t, ctx, pdAddr)
	inner.createTokenDispatcher()
	t.Cleanup(func() {
		inner.tokenDispatcher.dispatcherCancel()
		inner.wg.Wait()
	})
	cli := &client{inner: inner}

	firstRequestDone := make(chan error, 1)
	go func() {
		_, err := cli.AcquireTokenBuckets(ctx, &rmpb.TokenBucketsRequest{
			Requests: []*rmpb.TokenBucketRequest{{ResourceGroupName: "test-group"}},
		})
		firstRequestDone <- err
	}()
	select {
	case <-pdRequestReceived:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for the token request to reach PD")
	}

	discovery := newTestResourceManagerDiscovery(t, ctx, rmAddr)
	t.Cleanup(discovery.Close)
	inner.Lock()
	inner.resourceManagerDiscovery.Store(discovery)
	inner.Unlock()
	require.NoError(t, inner.scheduleUpdateTokenConnection(""))

	select {
	case err := <-firstRequestDone:
		require.Error(t, err)
		require.Equal(t, codes.Canceled, status.Code(err))
	case <-time.After(3 * time.Second):
		t.Fatal("stale token request was not canceled after the RM endpoint changed")
	}

	requestCtx, requestCancel := context.WithTimeout(ctx, 3*time.Second)
	defer requestCancel()
	_, err := cli.AcquireTokenBuckets(requestCtx, &rmpb.TokenBucketsRequest{
		Requests: []*rmpb.TokenBucketRequest{{ResourceGroupName: "test-group"}},
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, pdServer.tokenCount.Load())
	require.EqualValues(t, 1, rmServer.tokenCount.Load())
}

func TestTokenDispatcherRechecksEndpointUpdatesAfterReconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	pdRequestReceived := make(chan struct{}, 1)
	pdAddr, pdServer, pdCleanup := startTestRMServer(t, "pd", func(server *testRMServer) {
		server.blockTokenResponse = true
		server.tokenRequestReceived = pdRequestReceived
	})
	t.Cleanup(pdCleanup)
	rmAddr, rmServer, rmCleanup := startTestRMServer(t, "rm")
	t.Cleanup(rmCleanup)
	discovery := newTestResourceManagerDiscovery(t, ctx, rmAddr)
	t.Cleanup(discovery.Close)

	inner := newInnerClientForRMRouteTest(t, ctx, pdAddr)
	inner.createTokenDispatcher()
	t.Cleanup(func() {
		inner.tokenDispatcher.dispatcherCancel()
		inner.wg.Wait()
	})
	cli := &client{inner: inner}

	firstRequestDone := make(chan error, 1)
	go func() {
		_, err := cli.AcquireTokenBuckets(ctx, &rmpb.TokenBucketsRequest{
			Requests: []*rmpb.TokenBucketRequest{{ResourceGroupName: "first-request"}},
		})
		firstRequestDone <- err
	}()
	select {
	case <-pdRequestReceived:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for the first token request to reach PD")
	}

	reconnectStarted := make(chan struct{})
	allowReconnect := make(chan struct{})
	var hookOnce, releaseOnce sync.Once
	releaseReconnect := func() {
		releaseOnce.Do(func() {
			close(allowReconnect)
		})
	}
	t.Cleanup(releaseReconnect)
	testDiscovery := inner.serviceDiscovery.(*testServiceDiscovery)
	testDiscovery.setGetOrCreateHook(func() {
		hookOnce.Do(func() {
			close(reconnectStarted)
			<-allowReconnect
		})
	})
	require.NoError(t, inner.scheduleUpdateTokenConnection(""))
	select {
	case err := <-firstRequestDone:
		require.Error(t, err)
		require.Equal(t, codes.Canceled, status.Code(err))
	case <-time.After(3 * time.Second):
		t.Fatal("stale token request was not canceled")
	}

	secondRequestDone := make(chan error, 1)
	go func() {
		_, err := cli.AcquireTokenBuckets(ctx, &rmpb.TokenBucketsRequest{
			Requests: []*rmpb.TokenBucketRequest{{ResourceGroupName: "second-request"}},
		})
		secondRequestDone <- err
	}()
	select {
	case <-reconnectStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for the token dispatcher to start reconnecting")
	}
	inner.Lock()
	inner.resourceManagerDiscovery.Store(discovery)
	inner.Unlock()
	require.NoError(t, inner.scheduleUpdateTokenConnection(""))
	releaseReconnect()

	select {
	case err := <-secondRequestDone:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("token request was not preserved across reconnects")
	}
	require.EqualValues(t, 1, pdServer.tokenCount.Load())
	require.EqualValues(t, 1, rmServer.tokenCount.Load())
}

// A PD leader switch must not interrupt an in-flight token request that is
// being served by a standalone resource-manager connection.
func TestTokenDispatcherKeepsRMStreamOnPDLeaderChange(t *testing.T) {
	t.Run("hold-release-without-pd-leader-change", func(t *testing.T) {
		runRMTokenHoldTest(t, false)
	})
	t.Run("pd-leader-change-while-rm-recv-blocked", func(t *testing.T) {
		runRMTokenHoldTest(t, true)
	})
}

func runRMTokenHoldTest(t *testing.T, simulatePDLeaderChange bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	holdTokenResponse := make(chan struct{})
	releaseHold := func() {
		select {
		case <-holdTokenResponse:
		default:
			close(holdTokenResponse)
		}
	}
	if !simulatePDLeaderChange {
		t.Cleanup(releaseHold)
	}

	rmRequestReceived := make(chan struct{}, 1)
	pdAddr, pdServer, pdCleanup := startTestRMServer(t, "pd")
	t.Cleanup(pdCleanup)
	rmAddr, rmServer, rmCleanup := startTestRMServer(t, "rm", func(server *testRMServer) {
		server.holdTokenResponse = holdTokenResponse
		server.tokenRequestReceived = rmRequestReceived
	})
	t.Cleanup(rmCleanup)

	inner := newInnerClientForRMRouteTest(t, ctx, pdAddr)
	inner.resourceManagerDiscovery.Store(newTestResourceManagerDiscovery(t, ctx, rmAddr))
	t.Cleanup(inner.resourceManagerDiscovery.Load().Close)
	inner.createTokenDispatcher()
	t.Cleanup(func() {
		inner.tokenDispatcher.dispatcherCancel()
		inner.wg.Wait()
	})
	cli := &client{inner: inner}

	requestDone := make(chan error, 1)
	go func() {
		_, err := cli.AcquireTokenBuckets(ctx, &rmpb.TokenBucketsRequest{
			Requests: []*rmpb.TokenBucketRequest{{ResourceGroupName: "rm-request"}},
		})
		requestDone <- err
	}()
	select {
	case <-rmRequestReceived:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for the token request to reach RM")
	}

	if simulatePDLeaderChange {
		// The registered PD leader callback must neither cancel the in-flight
		// RM stream nor schedule a reconnect, so it returns without touching
		// the dispatcher.
		require.NoError(t, inner.onPDLeaderChanged(""))
	} else {
		releaseHold()
	}

	select {
	case err := <-requestDone:
		require.NoError(t, err, "PD leader change should not cancel an in-flight RM token stream")
	case <-time.After(3 * time.Second):
		if !simulatePDLeaderChange {
			t.Fatal("timed out waiting for the RM token response")
		}
	}
	require.EqualValues(t, 0, pdServer.tokenCount.Load())
	require.EqualValues(t, 1, rmServer.tokenCount.Load())

	if !simulatePDLeaderChange {
		return
	}
	// A PD leader switch must not have scheduled a reconnect, so the next
	// request reuses the same held RM stream rather than opening a fresh one.
	secondRequest := &rmpb.TokenBucketsRequest{
		Requests: []*rmpb.TokenBucketRequest{{ResourceGroupName: "rm-request-2"}},
	}
	select {
	case <-cli.inner.updateTokenConnectionCh:
		t.Fatal("PD leader change scheduled an unnecessary RM token stream reconnect")
	default:
	}
	secondDone := make(chan error, 1)
	go func() {
		_, err := cli.AcquireTokenBuckets(ctx, secondRequest)
		secondDone <- err
	}()
	// With the hold still active the second request is also kept on the RM
	// stream and survives; release it so the dispatcher can complete.
	releaseHold()
	select {
	case err := <-secondDone:
		require.NoError(t, err, "PD leader change should not break later RM token requests")
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for the second RM token response")
	}
	require.EqualValues(t, 0, pdServer.tokenCount.Load())
	require.EqualValues(t, 2, rmServer.tokenCount.Load())
}

// A membership check that observes a new PD leader synchronously while a
// service-mode switch is in progress must not deadlock: the registered
// leader callback reads the lock-free RM discovery pointer instead of
// reentering the mode-switch write lock it is running under.
type manualServiceDiscovery struct{ sd.ServiceDiscovery }

func (*manualServiceDiscovery) Init() error { return nil }

type testMembersServer struct {
	pdpb.UnimplementedPDServer
	leader atomic.Pointer[pdpb.Member]
}

func (s *testMembersServer) GetMembers(context.Context, *pdpb.GetMembersRequest) (*pdpb.GetMembersResponse, error) {
	m := s.leader.Load()
	return &pdpb.GetMembersResponse{Header: &pdpb.ResponseHeader{}, Members: []*pdpb.Member{m}, Leader: m}, nil
}

func TestLeaderChangeDuringServiceModeSwitch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	members := &testMembersServer{}
	oldURL := "http://" + listener.Addr().String()
	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	members.leader.Store(&pdpb.Member{MemberId: 1, ClientUrls: []string{oldURL}})
	pdpb.RegisterPDServer(server, members)
	rmpb.RegisterResourceManagerServer(server, &testRMServer{id: "pd"})
	go func() { _ = server.Serve(listener) }()

	discovery := sd.NewDefaultServiceDiscovery(ctx, cancel, []string{oldURL}, nil)
	t.Cleanup(discovery.Close)
	require.NoError(t, discovery.CheckMemberChanged())

	inner := newInnerClientForRMRouteTest(t, ctx, oldURL)
	inner.serviceDiscovery = &manualServiceDiscovery{ServiceDiscovery: discovery}
	require.NoError(t, inner.setup())
	t.Cleanup(func() {
		inner.tokenDispatcher.dispatcherCancel()
		inner.wg.Wait()
	})

	inner.Lock()
	inner.serviceMode = pdpb.ServiceMode_API_SVC_MODE
	inner.Unlock()
	members.leader.Store(&pdpb.Member{MemberId: 2, ClientUrls: []string{"http://localhost:" + port}})
	inner.setServiceMode(pdpb.ServiceMode_PD_SVC_MODE)
	t.Cleanup(func() {
		if inner.tsoClient != nil {
			inner.tsoClient.Close()
		}
	})
	inner.RLock()
	require.Equal(t, pdpb.ServiceMode_PD_SVC_MODE, inner.serviceMode)
	inner.RUnlock()
}
