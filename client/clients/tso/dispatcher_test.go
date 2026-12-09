// Copyright 2024 TiKV Project Authors.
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
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/goleak"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"

	"github.com/tikv/pd/client/constants"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/opt"
	cctx "github.com/tikv/pd/client/pkg/connectionctx"
	"github.com/tikv/pd/client/pkg/retry"
	"github.com/tikv/pd/client/pkg/utils/grpcutil"
	sd "github.com/tikv/pd/client/servicediscovery"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type mockTSOServiceProvider struct {
	option       *opt.Option
	createStream func(ctx context.Context) *tsoStream
	conCtxMgr    *cctx.Manager[*tsoStream]
	svcDiscovery sd.ServiceDiscovery
}

func newMockTSOServiceProvider(option *opt.Option, createStream func(ctx context.Context) *tsoStream) *mockTSOServiceProvider {
	return &mockTSOServiceProvider{
		option:       option,
		createStream: createStream,
		conCtxMgr:    newConnectionCtxManager(),
	}
}

func (m *mockTSOServiceProvider) getOption() *opt.Option {
	return m.option
}

func (m *mockTSOServiceProvider) getServiceDiscovery() sd.ServiceDiscovery {
	if m.svcDiscovery != nil {
		return m.svcDiscovery
	}
	return sd.NewMockServiceDiscovery([]string{mockStreamURL}, nil)
}

func (m *mockTSOServiceProvider) getConnectionCtxMgr() *cctx.Manager[*tsoStream] {
	return m.conCtxMgr
}

func (m *mockTSOServiceProvider) updateConnectionCtxs(ctx context.Context) bool {
	if m.conCtxMgr.Exist(mockStreamURL) {
		return true
	}
	cctx, cancel := context.WithCancel(ctx)
	var stream *tsoStream
	if m.createStream == nil {
		stream = newTSOStream(cctx, mockStreamURL, newMockTSOStreamImpl(cctx, resultModeGenerated))
	} else {
		stream = m.createStream(cctx)
	}
	if stream == nil {
		cancel()
		return false
	}
	m.conCtxMgr.Store(cctx, cancel, mockStreamURL, stream)
	return true
}

type testTSODispatcherSuite struct {
	suite.Suite
	re *require.Assertions

	streamInner  *mockTSOStreamImpl
	stream       *tsoStream
	dispatcher   *tsoDispatcher
	dispatcherWg sync.WaitGroup
	option       *opt.Option

	reqPool *sync.Pool
}

func (s *testTSODispatcherSuite) SetupTest() {
	s.re = require.New(s.T())
	s.option = opt.NewOption()
	s.option.Timeout = time.Hour
	// As the internal logic of the tsoDispatcher allows it to create streams multiple times, but our tests needs
	// single stable access to the inner stream, we do not allow it to create it more than once in these tests.
	// To avoid data race on reading `stream` and `streamInner` fields.
	created := new(atomic.Bool)
	streamCreated := make(chan struct{})
	var streamCreatedOnce sync.Once
	createStream := func(ctx context.Context) *tsoStream {
		if created.Load() {
			return nil
		}
		s.streamInner = newMockTSOStreamImpl(ctx, resultModeGenerateOnSignal)
		s.stream = newTSOStream(ctx, mockStreamURL, s.streamInner)
		created.Store(true)
		streamCreatedOnce.Do(func() { close(streamCreated) })
		return s.stream
	}
	s.dispatcher = newTSODispatcher(context.Background(), newMockTSOServiceProvider(s.option, createStream))
	s.reqPool = &sync.Pool{
		New: func() any {
			return &Request{
				done:     make(chan error, 1),
				physical: 0,
				logical:  0,
			}
		},
	}

	s.dispatcherWg.Add(1)
	go s.dispatcher.handleDispatcher(&s.dispatcherWg)

	// Perform a request to ensure the stream must be created.

	{
		ctx := context.Background()
		req := s.sendReq(ctx)
		s.reqMustNotReady(req)
		// Wait until created
		<-streamCreated
		s.streamInner.generateNext()
		s.reqMustReady(req)
	}
	s.re.True(created.Load())
	s.re.NotNil(s.stream)
}

func (s *testTSODispatcherSuite) TearDownTest() {
	s.dispatcher.close()
	s.dispatcherWg.Wait()
	s.streamInner.stop()
	s.stream.WaitForClosed()
	s.streamInner = nil
	s.stream = nil
	s.dispatcher = nil
	s.reqPool = nil
}

func (s *testTSODispatcherSuite) getReq(ctx context.Context) *Request {
	req := s.reqPool.Get().(*Request)
	req.clientCtx = context.Background()
	req.requestCtx = ctx
	req.physical = 0
	req.logical = 0
	req.start = time.Now()
	req.pool = s.reqPool
	return req
}

func (s *testTSODispatcherSuite) sendReq(ctx context.Context) *Request {
	req := s.getReq(ctx)
	s.dispatcher.push(req)
	return req
}

func (s *testTSODispatcherSuite) reqMustNotReady(req *Request) {
	_, _, err := req.waitTimeout(time.Millisecond * 50)
	s.re.Error(err)
	s.re.ErrorIs(err, context.DeadlineExceeded)
}

func (s *testTSODispatcherSuite) reqMustReady(req *Request) (physical int64, logical int64) {
	physical, logical, err := req.waitTimeout(time.Second)
	s.re.NoError(err)
	return physical, logical
}

func (s *testTSODispatcherSuite) TestEvictStreamWithBatchOnIt() {
	conCtxMgr := s.dispatcher.provider.getConnectionCtxMgr()
	// Serve the next batch with a stream bound to the context of its connection, so that
	// canceling the connection fails the batch on it.
	oldCtx, oldCancel := context.WithCancel(context.Background())
	defer oldCancel()
	oldInner := newMockTSOStreamImpl(oldCtx, resultModeGenerateOnSignal)
	defer oldInner.stop()
	s.re.True(conCtxMgr.Store(oldCtx, oldCancel, mockStreamURL, newTSOStream(oldCtx, mockStreamURL, oldInner), true))
	req := s.sendReq(context.Background())
	s.reqMustNotReady(req)

	// Overwriting the stream evicts it, which fails the batch on it with an error that GetTS retries.
	newCtx, newCancel := context.WithCancel(context.Background())
	defer newCancel()
	newInner := newMockTSOStreamImpl(newCtx, resultModeGenerateOnSignal)
	// Keep the timestamps above those already returned by the stream created in SetupTest.
	newInner.resGenPhysical += 10000
	defer newInner.stop()
	s.re.True(conCtxMgr.CleanAllAndStore(newCtx, newCancel, "new-url", newTSOStream(newCtx, "new-url", newInner)))
	s.re.Error(oldCtx.Err())
	_, _, err := req.waitTimeout(time.Second)
	s.re.True(errs.ErrClientTSOStreamClosed.Equal(err), "%v", err)

	// A retried request is served by the new stream.
	req = s.sendReq(context.Background())
	s.reqMustNotReady(req)
	newInner.generateNext()
	s.reqMustReady(req)
}

func TestTSODispatcherTestSuite(t *testing.T) {
	suite.Run(t, new(testTSODispatcherSuite))
}

type countingServiceDiscovery struct {
	removeCount   atomic.Int32
	scheduleCount atomic.Int32
	checkCount    atomic.Int32
	conn          *grpc.ClientConn
	conns         map[string]*grpc.ClientConn
	backupURLs    []string
	serviceURLs   []string
	onSchedule    func()
	onGetConn     func(context.Context, string)
	servingURL    string
}

func (*countingServiceDiscovery) Init() error                                        { return nil }
func (*countingServiceDiscovery) Close()                                             {}
func (*countingServiceDiscovery) GetClusterID() uint64                               { return 0 }
func (*countingServiceDiscovery) GetKeyspaceID() uint32                              { return 0 }
func (*countingServiceDiscovery) SetKeyspaceID(uint32)                               {}
func (*countingServiceDiscovery) GetKeyspaceGroupID() uint32                         { return 0 }
func (s *countingServiceDiscovery) GetServiceURLs() []string                         { return s.serviceURLs }
func (*countingServiceDiscovery) GetServingEndpointClientConn() *grpc.ClientConn     { return nil }
func (*countingServiceDiscovery) GetClientConns() *sync.Map                          { return &sync.Map{} }
func (s *countingServiceDiscovery) GetServingURL() string                            { return s.servingURL }
func (s *countingServiceDiscovery) GetBackupURLs() []string                          { return s.backupURLs }
func (*countingServiceDiscovery) GetServiceClient() sd.ServiceClient                 { return nil }
func (*countingServiceDiscovery) GetServiceClientByKind(sd.APIKind) sd.ServiceClient { return nil }
func (*countingServiceDiscovery) GetAllServiceClients() []sd.ServiceClient           { return nil }
func (s *countingServiceDiscovery) GetOrCreateGRPCConn(url string) (*grpc.ClientConn, error) {
	return s.GetOrCreateGRPCConnWithContext(context.Background(), url)
}
func (s *countingServiceDiscovery) GetOrCreateGRPCConnWithContext(ctx context.Context, url string) (*grpc.ClientConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.onGetConn != nil {
		s.onGetConn(ctx, url)
	}
	if s.conns != nil {
		return s.conns[url], nil
	}
	return s.conn, nil
}
func (s *countingServiceDiscovery) RemoveClientConn(string) { s.removeCount.Add(1) }
func (s *countingServiceDiscovery) ScheduleCheckMemberChanged() {
	s.scheduleCount.Add(1)
	if s.onSchedule != nil {
		s.onSchedule()
	}
}
func (s *countingServiceDiscovery) CheckMemberChanged() error                                    { s.checkCount.Add(1); return nil }
func (*countingServiceDiscovery) ExecAndAddLeaderSwitchedCallback(sd.LeaderSwitchedCallbackFunc) {}
func (*countingServiceDiscovery) AddLeaderSwitchedCallback(sd.LeaderSwitchedCallbackFunc)        {}
func (*countingServiceDiscovery) AddMembersChangedCallback(func())                               {}

func (s *testTSODispatcherSuite) TestBasic() {
	ctx := context.Background()
	req := s.sendReq(ctx)
	s.reqMustNotReady(req)
	s.streamInner.generateNext()
	s.reqMustReady(req)
	// close one context and check if the dispatcher can still work
	s.dispatcher.closeContext(mockStreamURL)
	s.streamInner.generateNext()
	req = s.sendReq(ctx)
	s.reqMustNotReady(req)
}

func (s *testTSODispatcherSuite) TestDispatchRequestCancellationAfterEnqueue() {
	for _, target := range []string{"request", "client", "tso-client"} {
		s.Run(target, func() {
			re := require.New(s.T())
			requestCtx, cancelRequest := context.WithCancel(context.Background())
			defer cancelRequest()
			clientCtx, cancelClient := context.WithCancel(context.Background())
			defer cancelClient()
			tsoCtx, cancelTSO := context.WithCancel(context.Background())
			defer cancelTSO()
			cancel := map[string]context.CancelFunc{
				"request": cancelRequest, "client": cancelClient, "tso-client": cancelTSO,
			}[target]
			canceledAfterEnqueue := false
			re.NoError(failpoint.EnableCall("github.com/tikv/pd/client/clients/tso/afterPushTSORequest", func() {
				cancel()
				canceledAfterEnqueue = true
			}))
			defer func() {
				re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/afterPushTSORequest"))
			}()

			cli := &Cli{ctx: tsoCtx}
			cli.dispatcher.Store(s.dispatcher)
			req := s.getReq(requestCtx)
			req.clientCtx = clientCtx
			retryable, err := cli.DispatchRequest(req)
			re.True(canceledAfterEnqueue, "cancellation must happen after the request is enqueued")
			re.False(retryable)
			// An enqueue must not report an error that makes innerClient finish it again.
			re.NoError(err)
			re.Empty(req.done, "only the dispatcher may complete the enqueued request")

			s.streamInner.generateNext()
			select {
			case err = <-req.done:
				re.NoError(err)
			case <-time.After(time.Second):
				s.T().Fatal("dispatcher did not complete the enqueued request")
			}
			re.Positive(req.physical)
			re.Positive(req.logical)
		})
	}
}

func TestPushToClosedDispatcher(t *testing.T) {
	for _, target := range []string{"before-enqueue", "after-enqueue"} {
		t.Run(target, func(t *testing.T) {
			re := require.New(t)
			ctx, cancel := context.WithCancel(context.Background())
			td := &tsoDispatcher{ctx: ctx, cancel: cancel, tsoRequestCh: make(chan *Request, 1)}
			t.Cleanup(td.close)
			if target == "before-enqueue" {
				td.close()
			} else {
				re.NoError(failpoint.EnableCall("github.com/tikv/pd/client/clients/tso/afterPushTSORequest", func() {
					// Cancel without draining so push must complete the enqueued request.
					td.cancel()
				}))
				t.Cleanup(func() {
					re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/afterPushTSORequest"))
				})
			}
			req := &Request{requestCtx: context.Background(), clientCtx: context.Background(), done: make(chan error, 1)}
			td.push(req)
			select {
			case err := <-req.done:
				re.ErrorIs(err, context.Canceled)
			default:
				t.Fatal("request sent to a closed dispatcher was not completed")
			}
			re.Empty(td.tsoRequestCh)
		})
	}
}

func TestPushCancellationWithFullQueue(t *testing.T) {
	for _, target := range []string{"request", "client", "dispatcher"} {
		t.Run(target, func(t *testing.T) {
			re := require.New(t)
			requestCtx, cancelRequest := context.WithCancel(context.Background())
			defer cancelRequest()
			clientCtx, cancelClient := context.WithCancel(context.Background())
			defer cancelClient()
			ctx, cancelDispatcher := context.WithCancel(context.Background())
			td := &tsoDispatcher{ctx: ctx, cancel: cancelDispatcher, tsoRequestCh: make(chan *Request, 1)}
			// No consumer can free this slot before cleanup.
			td.tsoRequestCh <- &Request{done: make(chan error, 1)}
			req := &Request{requestCtx: requestCtx, clientCtx: clientCtx, done: make(chan error, 1)}
			pushed := make(chan struct{})
			go func() {
				td.push(req)
				close(pushed)
			}()
			t.Cleanup(func() {
				td.close()
				<-pushed
			})
			cancel := map[string]context.CancelFunc{
				"request": cancelRequest, "client": cancelClient, "dispatcher": cancelDispatcher,
			}[target]
			cancel()
			select {
			case <-pushed:
			case <-time.After(time.Second):
				t.Fatal("enqueue did not stop after cancellation")
			}
			select {
			case err := <-req.done:
				re.ErrorIs(err, context.Canceled)
			default:
				t.Fatal("canceled request was not completed")
			}
		})
	}
}

func (s *testTSODispatcherSuite) TestHandleProcessRequestErrorRemoveConnOnCalleeMismatch() {
	svcDiscovery := &countingServiceDiscovery{}
	td := newTSODispatcher(context.Background(), &mockTSOServiceProvider{
		option:       s.option,
		conCtxMgr:    cctx.NewManager[*tsoStream](),
		svcDiscovery: svcDiscovery,
	})
	defer td.close()
	bo := retry.InitialBackoffer(time.Millisecond, time.Millisecond, time.Millisecond)

	ok := td.handleProcessRequestError(
		context.Background(),
		bo,
		cctx.NewManager[*tsoStream](),
		mockStreamURL,
		s.stream,
		fmt.Errorf("%s", errs.MismatchCalleeIDErr),
	)

	s.re.True(ok)
	s.re.Equal(int32(1), svcDiscovery.removeCount.Load())
	s.re.Equal(int32(1), svcDiscovery.scheduleCount.Load())
}

type reconnectTestBuilder func(context.Context, context.CancelFunc, time.Duration) (*tsoStream, error)

func (b reconnectTestBuilder) makeBuilder(*grpc.ClientConn) tsoStreamBuilder { return b }
func (b reconnectTestBuilder) build(ctx context.Context, cancel context.CancelFunc, timeout time.Duration) (*tsoStream, error) {
	return b(ctx, cancel, timeout)
}

func newRecoveryTestClient(t *testing.T, option *opt.Option, discovery sd.ServiceDiscovery, builder tsoStreamBuilderFactory) *Cli {
	t.Helper()
	client := NewClient(t.Context(), option, discovery, builder)
	t.Cleanup(func() {
		client.cancel()
		client.wg.Wait()
		client.conCtxMgr.ReleaseAll()
	})
	return client
}

func TestTSOReconnectSkipsRedundantDiscovery(t *testing.T) {
	for _, existing := range []bool{false, true} {
		name := "new-stream"
		if existing {
			name = "existing-stream"
		}
		t.Run(name, func(t *testing.T) {
			svc := &countingServiceDiscovery{conn: new(grpc.ClientConn)}
			var builds, lookups int
			svc.onGetConn = func(context.Context, string) { lookups++ }
			builder := reconnectTestBuilder(func(ctx context.Context, _ context.CancelFunc, _ time.Duration) (*tsoStream, error) {
				builds++
				return newTSOStream(ctx, mockStreamURL, newMockTSOStreamImpl(ctx, resultModeGenerated)), nil
			})
			client := newRecoveryTestClient(t, opt.NewOption(), svc, builder)
			client.leaderURL.Store(mockStreamURL)
			if existing {
				ctx, cancel := context.WithCancel(client.ctx)
				stream, err := builder(ctx, cancel, time.Second)
				require.NoError(t, err)
				require.True(t, client.conCtxMgr.Store(ctx, cancel, mockStreamURL, stream))
				builds = 0
			}
			require.NoError(t, client.tryConnectToTSO(client.ctx, new(time.Time), true))
			require.Zero(t, svc.scheduleCount.Load(), "successful reconnect must not queue another membership RPC")
			require.Equal(t, 1, client.conCtxMgr.Size())
			expected := 1
			if existing {
				expected = 0
			}
			require.Equal(t, expected, lookups, "an existing stream must not acquire another connection")
			require.Equal(t, expected, builds)
		})
	}
}

func TestTSOReconnectFailureRefreshesBeforeBackoff(t *testing.T) {
	svc := &countingServiceDiscovery{conn: new(grpc.ClientConn)}
	errConnect := context.DeadlineExceeded
	var builds int
	builder := reconnectTestBuilder(func(context.Context, context.CancelFunc, time.Duration) (*tsoStream, error) {
		builds++
		return nil, errConnect
	})
	client := newRecoveryTestClient(t, opt.NewOption(), svc, builder)
	client.leaderURL.Store(mockStreamURL)
	svc.onSchedule = client.cancel
	require.ErrorIs(t, client.tryConnectToTSO(client.ctx, new(time.Time), true), errConnect)
	require.Equal(t, int32(1), svc.scheduleCount.Load())
	require.Equal(t, 1, builds)
}

func newTSOHealthTestConn(t *testing.T, url string, servingStatus healthpb.HealthCheckResponse_ServingStatus) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(url,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(func(_ context.Context, _ string, _, reply any,
			_ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption,
		) error {
			reply.(*healthpb.HealthCheckResponse).Status = servingStatus
			return nil
		}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return conn
}

func TestTSOReconnectForwardingBudget(t *testing.T) {
	for _, tt := range []struct {
		name                  string
		obsoleteLookup        bool
		obsoleteLookups       int
		lookupFailed          bool
		supersededBuild       bool
		switchBack            bool
		canceled              bool
		publishedDuringLookup bool
	}{
		{name: "build-timeout"},
		{name: "canceled-build", canceled: true},
		{name: "published-stream-during-final-lookup", publishedDuringLookup: true},
		{name: "published-stream-during-failed-final-lookup", publishedDuringLookup: true, lookupFailed: true},
		{name: "leader-switch-away-and-back", supersededBuild: true, switchBack: true},
		{name: "superseded-successful-build-before-timeouts", supersededBuild: true},
		{name: "obsolete-lookup-before-build-timeouts", obsoleteLookup: true},
		{name: "obsolete-failed-lookup-before-build-timeouts", obsoleteLookup: true, lookupFailed: true},
		{name: "repeated-obsolete-lookups-before-build-timeouts", obsoleteLookup: true, obsoleteLookups: 2 * constants.MaxRetryTimes},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const leaderURL, backupURL = "leader", "backup"

			svc := &countingServiceDiscovery{
				servingURL: leaderURL,
				backupURLs: []string{backupURL},
				conns: map[string]*grpc.ClientConn{
					leaderURL: newTSOHealthTestConn(t, leaderURL, healthpb.HealthCheckResponse_NOT_SERVING),
					backupURL: newTSOHealthTestConn(t, backupURL, healthpb.HealthCheckResponse_SERVING),
				},
			}
			var directBuilds int
			var client *Cli
			var superseded bool
			builder := reconnectTestBuilder(func(ctx context.Context, cancel context.CancelFunc, _ time.Duration) (*tsoStream, error) {
				if forwardedHost := grpcutil.GetForwardedHost(ctx, metadata.FromOutgoingContext); forwardedHost != "" {
					require.Equal(t, leaderURL, forwardedHost)
					return newTSOStream(ctx, backupURL, newMockTSOStreamImpl(ctx, resultModeGenerated)), nil
				}
				if tt.supersededBuild && !superseded {
					superseded = true
					stream := newTSOStream(ctx, client.getLeaderURL(), newMockTSOStreamImpl(ctx, resultModeGenerated))
					if tt.switchBack {
						client.leaderURL.Store("other-leader")
						client.notifyRecoveryChanged()
					}
					client.leaderURL.Store(leaderURL)
					client.notifyRecoveryChanged()
					return stream, nil
				}
				directBuilds++
				if tt.canceled {
					return nil, status.Error(codes.Canceled, "build canceled")
				}
				return buildStreamWithTimeout(ctx, cancel, 0, func(ctx context.Context, _ ...grpc.CallOption) (*tsoStream, error) {
					<-ctx.Done()
					return nil, status.FromContextError(ctx.Err()).Err()
				})
			})
			option := opt.NewOption()
			option.EnableForwarding = true
			client = newRecoveryTestClient(t, option, svc, builder)
			client.leaderURL.Store(leaderURL)
			if tt.supersededBuild && !tt.switchBack {
				client.leaderURL.Store("old-leader")
				svc.conns["old-leader"] = svc.conns[leaderURL]
			}
			if tt.obsoleteLookup {
				const oldLeader = "old-leader"
				if !tt.lookupFailed {
					svc.conns[oldLeader] = svc.conns[leaderURL]
					svc.conns["other-old-leader"] = svc.conns[leaderURL]
				}
				client.leaderURL.Store(oldLeader)
				remaining := max(1, tt.obsoleteLookups)
				svc.onGetConn = func(_ context.Context, url string) {
					if remaining == 0 {
						return
					}
					remaining--
					next := leaderURL
					if remaining > 0 {
						next = oldLeader
						if url == next {
							next = "other-old-leader"
						}
					}
					// Switch after the lookup reads its URL, before it registers a build.
					client.leaderURL.Store(next)
					client.notifyRecoveryChanged()
				}
			}

			var publishedStream *tsoStream
			if tt.publishedDuringLookup {
				var lookups int
				svc.onGetConn = func(_ context.Context, url string) {
					if url != leaderURL {
						return
					}
					lookups++
					if lookups != constants.MaxRetryTimes {
						return
					}
					ctx, cancel := context.WithCancel(client.ctx)
					publishedStream = newTSOStream(ctx, leaderURL, newMockTSOStreamImpl(ctx, resultModeGenerated))
					require.True(t, client.conCtxMgr.CleanAllAndStore(ctx, cancel, leaderURL, publishedStream))
					if tt.lookupFailed {
						svc.conns[leaderURL] = nil
					}
				}
			}

			err := client.tryConnectToTSO(client.ctx, new(time.Time), true)
			if tt.canceled {
				require.Equal(t, codes.Canceled, status.Code(err))
				require.Zero(t, client.conCtxMgr.Size(), "active cancellation must not trigger forwarding")
				require.Equal(t, constants.MaxRetryTimes, directBuilds)
				return
			}
			require.NoError(t, err)
			if tt.publishedDuringLookup {
				require.Equal(t, constants.MaxRetryTimes-1, directBuilds)
				current := client.conCtxMgr.GetConnectionCtx(leaderURL)
				require.NotNil(t, current)
				require.Same(t, publishedStream, current.Stream)
				require.NoError(t, current.Ctx.Err(), "lookup recovery must not evict the published leader stream")
				require.False(t, client.conCtxMgr.Exist(backupURL))
			} else {
				require.Equal(t, constants.MaxRetryTimes, directBuilds)
				require.False(t, client.conCtxMgr.Exist(leaderURL))
				require.True(t, client.conCtxMgr.Exist(backupURL))
			}
			_, req := startRecoveryDispatcher(t, client)
			physical, _, err := req.waitTimeout(time.Second)
			require.NoError(t, err)
			require.Positive(t, physical)
		})
	}
}

func TestTSORecoveryRefreshesOnRequestErrors(t *testing.T) {
	for _, leaderChange := range []bool{false, true} {
		name, message := "transport-error", "connection unavailable"
		if leaderChange {
			name, message = "not-leader", errs.NotLeaderErr
		}
		t.Run(name, func(t *testing.T) {
			svc := &countingServiceDiscovery{}
			provider := &mockTSOServiceProvider{option: opt.NewOption(), conCtxMgr: cctx.NewManager[*tsoStream](), svcDiscovery: svc}
			dispatcher := newTSODispatcher(t.Context(), provider)
			defer dispatcher.close()
			bo := retry.InitialBackoffer(time.Millisecond, time.Millisecond, time.Second)
			stream := &tsoStream{leaderURL: mockStreamURL}
			require.True(t, dispatcher.handleProcessRequestError(t.Context(), bo, provider.conCtxMgr, mockStreamURL, stream, fmt.Errorf("%s", message)))
			if leaderChange {
				require.Equal(t, int32(1), svc.checkCount.Load())
				require.Zero(t, svc.scheduleCount.Load())
			} else {
				require.Equal(t, int32(1), svc.scheduleCount.Load())
				require.Zero(t, svc.checkCount.Load())
			}
		})
	}
}

func TestTSORecoveryUsesKnownNewLeader(t *testing.T) {
	for _, tc := range []struct {
		name          string
		serverURL     string
		forwardedHost string
		leaderURL     string
		forwarding    bool
		proxy         bool
		checks        int32
		schedules     int32
	}{
		{name: "new-direct-leader", serverURL: "old-leader", leaderURL: "http://new-leader", schedules: 1},
		{name: "unchanged-leader", serverURL: "leader", leaderURL: "http://leader", checks: 1},
		{name: "unchanged-tls-leader", serverURL: "leader", leaderURL: "https://leader", checks: 1},
		{name: "unknown-leader", serverURL: "leader", checks: 1},
		{name: "forwarding-enabled-direct-stream", serverURL: "old-leader", leaderURL: "http://new-leader", forwarding: true, schedules: 1},
		{name: "current-forwarded-target", serverURL: "backup", forwardedHost: "http://leader", leaderURL: "http://leader", forwarding: true, checks: 1},
		{name: "obsolete-forwarded-target", serverURL: "backup", forwardedHost: "http://old-leader", leaderURL: "http://new-leader", forwarding: true, schedules: 1},
		{name: "proxy-direct-stream", serverURL: "old-leader", leaderURL: "http://new-leader", proxy: true, schedules: 1},
		{name: "current-proxy-target", serverURL: "backup", forwardedHost: "http://leader", leaderURL: "http://leader", proxy: true, checks: 1},
		{name: "obsolete-proxy-target", serverURL: "backup", forwardedHost: "http://old-leader", leaderURL: "http://new-leader", proxy: true, schedules: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &countingServiceDiscovery{servingURL: tc.leaderURL}
			option := opt.NewOption()
			option.EnableForwarding = tc.forwarding
			option.SetEnableTSOFollowerProxy(tc.proxy)
			provider := &mockTSOServiceProvider{option: option, conCtxMgr: cctx.NewManager[*tsoStream](), svcDiscovery: svc}
			dispatcher := newTSODispatcher(t.Context(), provider)
			defer dispatcher.close()
			ctx, cancel := context.WithCancel(t.Context())
			if tc.forwardedHost != "" {
				ctx = grpcutil.BuildForwardContext(ctx, tc.forwardedHost)
			}
			stream := newTSOStream(ctx, tc.serverURL, newMockTSOStreamImpl(ctx, resultModeGenerated))
			t.Cleanup(func() {
				cancel()
				stream.WaitForClosed()
			})
			bo := retry.InitialBackoffer(time.Millisecond, time.Millisecond, time.Second)
			require.True(t, dispatcher.handleProcessRequestError(t.Context(), bo, provider.conCtxMgr, tc.serverURL, stream, fmt.Errorf("%s", errs.NotLeaderErr)))
			require.Equal(t, tc.checks, svc.checkCount.Load(), "a known new target leader must not wait for another membership RPC")
			require.Equal(t, tc.schedules, svc.scheduleCount.Load())
		})
	}
}

func TestDispatcherCanceledStreamRefreshesBeforeReconnect(t *testing.T) {
	for _, tc := range []struct {
		name          string
		streamURL     string
		forwardedHost string
		leaderURL     string
		forwarding    bool
		schedules     int32
	}{
		{name: "current-forwarded-target", streamURL: "backup", forwardedHost: "http://leader", leaderURL: "http://leader", forwarding: true, schedules: 1},
		{name: "obsolete-forwarded-target", streamURL: "backup", forwardedHost: "http://old-leader", leaderURL: "http://new-leader", forwarding: true},
		{name: "current-direct-leader", streamURL: "leader", leaderURL: "http://leader", schedules: 1},
		{name: "current-tls-leader", streamURL: "leader", leaderURL: "https://leader", schedules: 1},
		{name: "obsolete-direct-leader", streamURL: "old-leader", leaderURL: "http://new-leader"},
		{name: "forwarding-enabled-current-direct", streamURL: "leader", leaderURL: "http://leader", forwarding: true, schedules: 1},
		{name: "forwarding-enabled-obsolete-direct", streamURL: "old-leader", leaderURL: "http://new-leader", forwarding: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &countingServiceDiscovery{conn: new(grpc.ClientConn), servingURL: tc.leaderURL}
			var builds, scheduledBeforeBuild atomic.Int32
			builder := reconnectTestBuilder(func(ctx context.Context, _ context.CancelFunc, _ time.Duration) (*tsoStream, error) {
				// A real connection attempt may block. Observe discovery at entry so
				// scheduling it after the attempt cannot satisfy the regression check.
				builds.Add(1)
				scheduledBeforeBuild.Store(svc.scheduleCount.Load())
				return newTSOStream(ctx, tc.leaderURL, newMockTSOStreamImpl(ctx, resultModeGenerated)), nil
			})
			option := opt.NewOption()
			option.EnableForwarding = tc.forwarding
			client := newRecoveryTestClient(t, option, svc, builder)
			client.leaderURL.Store(tc.leaderURL)

			ctx, cancel := context.WithCancel(client.ctx)
			if tc.forwardedHost != "" {
				ctx = grpcutil.BuildForwardContext(ctx, tc.forwardedHost)
			}
			stream := newTSOStream(ctx, tc.streamURL, newMockTSOStreamImpl(ctx, resultModeGenerated))
			require.True(t, client.conCtxMgr.Store(ctx, cancel, tc.streamURL, stream))
			// The deadline watcher cancels this outer context when a request times out.
			cancel()
			stream.WaitForClosed()

			_, req := startRecoveryDispatcher(t, client)
			physical, _, err := req.waitTimeout(time.Second)
			require.NoError(t, err)
			require.Positive(t, physical)
			require.Equal(t, int32(1), builds.Load())
			require.Equal(t, tc.schedules, scheduledBeforeBuild.Load(), "refresh must be scheduled before reconnecting")
			require.Equal(t, tc.schedules, svc.scheduleCount.Load(), "successful reconnect must not add another refresh")
		})
	}
}

func TestTSOLeaderChangeCancelsObsoleteBuild(t *testing.T) {
	svc := &countingServiceDiscovery{conn: new(grpc.ClientConn)}
	started := make(chan context.Context, 1)
	var client *Cli
	builder := reconnectTestBuilder(func(ctx context.Context, _ context.CancelFunc, _ time.Duration) (*tsoStream, error) {
		if client.getLeaderURL() == "old-leader" {
			started <- ctx
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return newTSOStream(ctx, "new-leader", newMockTSOStreamImpl(ctx, resultModeGenerated)), nil
	})
	client = newRecoveryTestClient(t, opt.NewOption(), svc, builder)
	client.leaderURL.Store("old-leader")
	finished := make(chan error, 1)
	go func() { finished <- client.tryConnectToTSO(client.ctx, new(time.Time), true) }()
	var obsolete context.Context
	select {
	case obsolete = <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the old stream build did not start")
	}
	client.leaderURL.Store("new-leader")
	client.notifyRecoveryChanged()
	require.ErrorIs(t, obsolete.Err(), context.Canceled, "a leader change must cancel the obsolete stream build")
	select {
	case err := <-finished:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the reconnect did not use the new leader")
	}
	require.True(t, client.conCtxMgr.Exist("new-leader"))
	require.Equal(t, int32(1), svc.scheduleCount.Load())
}

func (s *testTSODispatcherSuite) checkIdleTokenCount(expectedTotal int) {
	// When the tsoDispatcher is idle, the dispatcher loop will acquire a token and wait for requests. Therefore
	// there should be N-1 free tokens remaining.
	spinStart := time.Now()
	for time.Since(spinStart) < time.Second {
		if s.dispatcher.tokenCount != expectedTotal {
			continue
		}
		if len(s.dispatcher.tokenCh) == expectedTotal-1 {
			break
		}
	}
	s.re.Equal(expectedTotal, s.dispatcher.tokenCount)
	s.re.Len(s.dispatcher.tokenCh, expectedTotal-1)
}

func (s *testTSODispatcherSuite) testStaticConcurrencyImpl(concurrency int) {
	ctx := context.Background()
	s.option.SetTSOClientRPCConcurrency(concurrency)

	// Make sure the state of the mock stream is clear. Unexpected batching may make the requests sent to the stream
	// less than expected, causing there are more `generateNext` signals or generated results.
	s.re.Empty(s.streamInner.resultCh)

	// The dispatcher may block on fetching requests, which is after checking concurrency option. Perform a request
	// to make sure the concurrency setting takes effect.
	req := s.sendReq(ctx)
	s.reqMustNotReady(req)
	s.streamInner.generateNext()
	s.reqMustReady(req)

	// For concurrent mode, the actual token count is twice the concurrency.
	// Note that the concurrency is a hint, and it's allowed to have more than `concurrency` requests running.
	tokenCount := concurrency
	if concurrency > 1 {
		tokenCount = concurrency * 2
	}
	s.checkIdleTokenCount(tokenCount)

	// As the failpoint `tsoDispatcherConcurrentModeNoDelay` is set, tsoDispatcher won't collect requests in blocking
	// way. And as `reqMustNotReady` delays for a while, requests shouldn't be batched as long as there are free tokens.
	// The first N requests (N=tokenCount) will each be a single batch, occupying a token. The last 3 are blocked,
	// and will be batched together once there is a free token.
	reqs := make([]*Request, 0, tokenCount+3)

	for range tokenCount + 3 {
		req := s.sendReq(ctx)
		s.reqMustNotReady(req)
		reqs = append(reqs, req)
	}

	// The dispatcher won't process more request batches if tokens are used up.
	// Note that `reqMustNotReady` contains a delay, which makes it nearly impossible that dispatcher is processing the
	// second batch but not finished yet.
	// Also note that in current implementation, the tsoStream tries to receive the next result before checking
	// the `tsoStream.pendingRequests` queue. Changing this behavior may need to update this test.
	for i := range tokenCount + 3 {
		expectedPending := max(min(tokenCount+1-i, tokenCount), 0)

		// Spin for a while as the dispatcher loop may have not finished sending next batch to pendingRequests
		spinStart := time.Now()
		for time.Since(spinStart) < time.Second {
			if expectedPending == len(s.stream.pendingRequests) {
				break
			}
		}
		s.re.Len(s.stream.pendingRequests, expectedPending)

		req := reqs[i]
		// The last 3 requests should be in a single batch. Don't need to generate new results for the last 2.
		if i <= tokenCount {
			s.reqMustNotReady(req)
			s.streamInner.generateNext()
		}
		s.reqMustReady(req)
	}
}

func (s *testTSODispatcherSuite) TestConcurrentRPC() {
	s.re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeNoDelay", "return"))
	s.re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/tsoDispatcherAlwaysCheckConcurrency", "return"))
	defer func() {
		s.re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeNoDelay"))
		s.re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/tsoDispatcherAlwaysCheckConcurrency"))
	}()

	s.testStaticConcurrencyImpl(1)
	s.testStaticConcurrencyImpl(2)
	s.testStaticConcurrencyImpl(4)
	s.testStaticConcurrencyImpl(16)
}

func (s *testTSODispatcherSuite) TestBatchDelaying() {
	ctx := context.Background()
	s.option.SetTSOClientRPCConcurrency(2)

	s.re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeNoDelay", "return"))
	s.re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/tsoStreamSimulateEstimatedRPCLatency", `return("12ms")`))
	defer func() {
		s.re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeNoDelay"))
		s.re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/tsoStreamSimulateEstimatedRPCLatency"))
	}()

	// Make sure concurrency option takes effect.
	req := s.sendReq(ctx)
	s.streamInner.generateNext()
	s.reqMustReady(req)

	// Trigger the check.
	s.re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeAssertDelayDuration", `return("6ms")`))
	defer func() {
		s.re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeAssertDelayDuration"))
	}()
	req = s.sendReq(ctx)
	s.streamInner.generateNext()
	s.reqMustReady(req)

	// Try other concurrency.
	s.option.SetTSOClientRPCConcurrency(3)
	s.re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeAssertDelayDuration", `return("4ms")`))
	req = s.sendReq(ctx)
	s.streamInner.generateNext()
	s.reqMustReady(req)

	s.option.SetTSOClientRPCConcurrency(4)
	s.re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeAssertDelayDuration", `return("3ms")`))
	req = s.sendReq(ctx)
	s.streamInner.generateNext()
	s.reqMustReady(req)
}

func BenchmarkTSODispatcherHandleRequests(b *testing.B) {
	log.SetLevel(zapcore.FatalLevel)

	ctx := context.Background()

	reqPool := &sync.Pool{
		New: func() any {
			return &Request{
				done:     make(chan error, 1),
				physical: 0,
				logical:  0,
			}
		},
	}
	getReq := func() *Request {
		req := reqPool.Get().(*Request)
		req.clientCtx = ctx
		req.requestCtx = ctx
		req.physical = 0
		req.logical = 0
		req.start = time.Now()
		req.pool = reqPool
		return req
	}

	dispatcher := newTSODispatcher(ctx, newMockTSOServiceProvider(opt.NewOption(), nil))
	var wg sync.WaitGroup
	wg.Add(1)

	go dispatcher.handleDispatcher(&wg)
	defer func() {
		dispatcher.close()
		wg.Wait()
	}()

	b.ResetTimer()
	for b.Loop() {
		req := getReq()
		dispatcher.push(req)
		_, _, err := req.Wait()
		if err != nil {
			panic(fmt.Sprintf("unexpected error from tsoReq: %+v", err))
		}
	}
	// Don't count the time cost in `defer`
	b.StopTimer()
}

func waitForRecovery(t *testing.T, signal <-chan struct{}, timeout time.Duration, message string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(timeout):
		t.Fatal(message)
	}
}

func pushRecoveryRequest(td *tsoDispatcher) *Request {
	req := &Request{
		requestCtx: td.ctx,
		clientCtx:  td.ctx,
		done:       make(chan error, 1),
		start:      time.Now(),
		pool:       &sync.Pool{},
	}
	td.push(req)
	return req
}

func startRecoveryDispatcher(t *testing.T, provider tsoServiceProvider) (*tsoDispatcher, *Request) {
	t.Helper()
	var wg sync.WaitGroup
	ctx := t.Context()
	dispatcherWg := &wg
	client, realClient := provider.(*Cli)
	if realClient {
		ctx = client.ctx
		dispatcherWg = &client.wg
		client.wg.Add(1)
		go func() {
			// Start the real updater when recovery is requested, so eager startup
			// cannot publish a stream before the test reaches its intended state.
			select {
			case <-ctx.Done():
				client.wg.Done()
			case <-client.updateConCtxsCh:
				client.connectionCtxsUpdater()
			}
		}()
	}
	td := newTSODispatcher(ctx, provider)

	if realClient {
		client.dispatcher.Store(td)
	}
	dispatcherWg.Add(1)
	go td.handleDispatcher(dispatcherWg)
	t.Cleanup(func() {
		if realClient {
			client.Close()
			return
		}
		td.close()
		wg.Wait()
	})
	req := pushRecoveryRequest(td)
	return td, req
}

func TestDispatcherUsesPublishedStreamDuringRecovery(t *testing.T) {
	for _, tt := range []struct {
		name         string
		beforeWait   bool
		forwarded    bool
		blockedBuild bool
	}{
		{name: "during-build", blockedBuild: true},
		{name: "direct-before-retry-wait", beforeWait: true},
		{name: "direct-during-retry-wait"},
		{name: "forwarded-before-retry-wait", beforeWait: true, forwarded: true},
		{name: "forwarded-during-retry-wait", forwarded: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var builds atomic.Int32
			scheduled := make(chan struct{})
			published := make(chan error, 1)
			var once sync.Once
			var client *Cli
			publish := func() error {
				if !tt.forwarded && !tt.blockedBuild {
					return client.tryConnectToTSO(client.ctx, new(time.Time), true)
				}
				ctx, cancel := context.WithCancel(client.ctx)
				url := "leader"
				if tt.forwarded {
					ctx = grpcutil.BuildForwardContext(ctx, url)
					url = "follower"
				}
				stream := newTSOStream(ctx, url, newMockTSOStreamImpl(ctx, resultModeGenerated))
				if !client.conCtxMgr.CleanAllAndStore(ctx, cancel, url, stream) {
					cancel()
					return errors.New("stream was not stored")
				}
				return nil
			}
			svc := &countingServiceDiscovery{conn: new(grpc.ClientConn), servingURL: "leader"}
			svc.onSchedule = func() {
				once.Do(func() {
					if tt.beforeWait {
						// Publish before the failed recovery attempt reaches its wait.
						published <- publish()
					}
					close(scheduled)
				})
			}
			builder := reconnectTestBuilder(func(ctx context.Context, _ context.CancelFunc, _ time.Duration) (*tsoStream, error) {
				if builds.Add(1) == 1 {
					if tt.blockedBuild {
						once.Do(func() { close(scheduled) })
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return nil, errors.New("temporary stream creation failure")
				}
				return newTSOStream(ctx, "leader", newMockTSOStreamImpl(ctx, resultModeGenerated)), nil
			})
			client = newRecoveryTestClient(t, opt.NewOption(), svc, builder)
			client.leaderURL.Store("leader")
			_, req := startRecoveryDispatcher(t, client)
			waitForRecovery(t, scheduled, time.Second, "stream recovery attempt did not fail")
			if tt.beforeWait {
				require.NoError(t, <-published)
			} else {
				require.NoError(t, publish())
			}
			if tt.forwarded {
				require.True(t, client.conCtxMgr.Exist("follower"))
				require.False(t, client.conCtxMgr.Exist("leader"))
			}
			physical, _, err := req.waitTimeout(constants.RetryInterval / 2)
			require.NoError(t, err, "a ready background stream must wake the dispatcher before polling")
			require.Positive(t, physical)
			expectedBuilds := int32(2)
			if tt.forwarded || tt.blockedBuild {
				expectedBuilds = 1
			}
			require.Equal(t, expectedBuilds, builds.Load())
		})
	}
}

func TestDispatcherFindsStreamPublishedBeforeSubscription(t *testing.T) {
	provider := newMockTSOServiceProvider(opt.NewOption(), func(context.Context) *tsoStream { return nil })
	published := make(chan bool, 1)
	var once sync.Once
	const injection = "github.com/tikv/pd/client/clients/tso/beforeSubscribeTSOStreamUpdates"
	require.NoError(t, failpoint.EnableCall(injection, func() {
		once.Do(func() {
			// Publish after the first empty lookup but before the subscription. There
			// is no waiter yet, so only rechecking availability can observe this store.
			ctx, cancel := context.WithCancel(t.Context())
			stream := newTSOStream(ctx, mockStreamURL, newMockTSOStreamImpl(ctx, resultModeGenerated))
			stored := provider.conCtxMgr.CleanAllAndStore(ctx, cancel, mockStreamURL, stream)
			if !stored {
				cancel()
			}
			published <- stored
		})
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(injection)) })
	_, req := startRecoveryDispatcher(t, provider)
	physical, _, err := req.waitTimeout(constants.RetryInterval / 2)
	require.NoError(t, err)
	require.True(t, <-published)
	require.Positive(t, physical)
}

func TestDispatcherStreamRecoveryPollingFallback(t *testing.T) {
	var attempts atomic.Int32
	provider := newMockTSOServiceProvider(opt.NewOption(), func(ctx context.Context) *tsoStream {
		if attempts.Add(1) == 1 {
			return nil
		}
		return newTSOStream(ctx, mockStreamURL, newMockTSOStreamImpl(ctx, resultModeGenerated))
	})
	_, req := startRecoveryDispatcher(t, provider)
	physical, _, err := req.waitTimeout(2 * time.Second)
	require.NoError(t, err)
	require.Positive(t, physical)
	require.Equal(t, int32(2), attempts.Load())
}

func TestDispatcherStreamRecoveryShutdown(t *testing.T) {
	started := make(chan struct{})
	var once sync.Once
	provider := newMockTSOServiceProvider(opt.NewOption(), func(context.Context) *tsoStream {
		once.Do(func() { close(started) })
		return nil
	})
	td, req := startRecoveryDispatcher(t, provider)
	waitForRecovery(t, started, time.Second, "dispatcher did not attempt stream recovery")
	td.close()
	_, _, err := req.waitTimeout(time.Second)
	require.ErrorIs(t, err, context.Canceled)

	t.Run("active-updater", func(t *testing.T) {
		started := make(chan struct{})
		var once sync.Once
		var client *Cli
		svc := &countingServiceDiscovery{}
		svc.onGetConn = func(ctx context.Context, _ string) {
			once.Do(func() { close(started) })
			<-ctx.Done()
		}
		client = newRecoveryTestClient(t, opt.NewOption(), svc, nil)
		client.leaderURL.Store("leader")
		_, req := startRecoveryDispatcher(t, client)
		waitForRecovery(t, started, time.Second, "background recovery did not start")
		closed := make(chan struct{})
		go func() {
			client.Close()
			close(closed)
		}()
		_, _, err := req.waitTimeout(time.Second)
		require.ErrorIs(t, err, context.Canceled)
		waitForRecovery(t, closed, time.Second, "Close did not join the active updater and dispatcher")
	})
}

func TestDispatcherStreamRecoveryTimeout(t *testing.T) {
	t.Run("queued-failed-recovery", func(t *testing.T) {
		option := opt.NewOption()
		option.Timeout = constants.MaxRetryTimes * constants.RetryInterval
		started, release := make(chan struct{}), make(chan struct{})
		var builds atomic.Int32
		builder := reconnectTestBuilder(func(ctx context.Context, _ context.CancelFunc, _ time.Duration) (*tsoStream, error) {
			if builds.Add(1) == 1 {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return nil, status.Error(codes.Unavailable, "leader unavailable")
		})
		discovery := &countingServiceDiscovery{conn: new(grpc.ClientConn), servingURL: "leader"}
		client := newRecoveryTestClient(t, option, discovery, builder)
		client.leaderURL.Store("leader")
		client.wg.Add(1)
		go client.connectionCtxsUpdater()
		t.Cleanup(client.Close)
		waitForRecovery(t, started, time.Second, "background recovery did not start")

		ready := make(chan struct{})
		var once sync.Once
		const injection = "github.com/tikv/pd/client/clients/tso/beforeSubscribeTSOStreamUpdates"
		require.NoError(t, failpoint.EnableCall(injection, func() { once.Do(func() { close(ready) }) }))
		t.Cleanup(func() { require.NoError(t, failpoint.Disable(injection)) })
		td := newTSODispatcher(client.ctx, client)
		client.dispatcher.Store(td)
		client.wg.Add(1)
		go td.handleDispatcher(&client.wg)
		req := pushRecoveryRequest(td)
		waitForRecovery(t, ready, time.Second, "batch did not enter stream recovery")
		close(release)
		_, _, err := req.waitTimeout(option.Timeout + 2*constants.RetryInterval)
		require.True(t, errs.ErrClientCreateTSOStream.Equal(err), "a batch must not wait for a prior failed cycle before its own recovery: %v", err)
	})
	t.Run("parallel-healthy-recovery", func(t *testing.T) {
		option := opt.NewOption()
		option.Timeout = 50 * time.Millisecond
		oldBuild, releaseOld := make(chan struct{}), make(chan struct{})
		newBuild, releaseNew := make(chan struct{}), make(chan struct{})
		var builds atomic.Int32
		builder := reconnectTestBuilder(func(ctx context.Context, _ context.CancelFunc, _ time.Duration) (*tsoStream, error) {
			attempt := builds.Add(1)
			if attempt <= int32(constants.MaxRetryTimes) {
				if attempt == int32(constants.MaxRetryTimes) {
					close(oldBuild)
					select {
					case <-releaseOld:
					case <-ctx.Done():
					}
				}
				return nil, status.Error(codes.Unavailable, "leader unavailable")
			}
			close(newBuild)
			select {
			case <-releaseNew:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return newTSOStream(ctx, "leader", newMockTSOStreamImpl(ctx, resultModeGenerated)), nil
		})
		discovery := &countingServiceDiscovery{conn: new(grpc.ClientConn), servingURL: "leader"}
		client := newRecoveryTestClient(t, option, discovery, builder)
		client.leaderURL.Store("leader")
		client.wg.Add(1)
		go client.connectionCtxsUpdater()
		waitForRecovery(t, oldBuild, constants.MaxRetryTimes*constants.RetryInterval, "old recovery did not reach its final attempt")

		td := newTSODispatcher(client.ctx, client)
		client.dispatcher.Store(td)
		client.wg.Add(1)
		go td.handleDispatcher(&client.wg)
		t.Cleanup(client.Close)
		req := pushRecoveryRequest(td)
		waitForRecovery(t, newBuild, constants.RetryInterval, "foreground recovery waited for the background cycle")
		_, _, err := req.waitTimeout(option.Timeout)
		require.ErrorIs(t, err, context.DeadlineExceeded, "the batch must allow its healthy recovery to finish")
		close(releaseNew)
		close(releaseOld)
		physical, _, err := req.waitTimeout(time.Second)
		require.NoError(t, err)
		require.Positive(t, physical)
		require.Equal(t, int32(constants.MaxRetryTimes+1), builds.Load())
	})
	t.Run("ordinary-dispatcher", func(t *testing.T) {
		provider := newMockTSOServiceProvider(opt.NewOption(), nil)
		_, req := startRecoveryDispatcher(t, provider)
		physical, _, err := req.waitTimeout(time.Second)
		require.NoError(t, err)
		require.Positive(t, physical)
	})
	t.Run("leader-churn", func(t *testing.T) {
		option := opt.NewOption()
		option.Timeout = 50 * time.Millisecond
		svc := &countingServiceDiscovery{conn: new(grpc.ClientConn)}
		var builds atomic.Int32
		builder := reconnectTestBuilder(func(context.Context, context.CancelFunc, time.Duration) (*tsoStream, error) {
			builds.Add(1)
			return nil, status.Error(codes.Unavailable, "leader unavailable")
		})
		client := newRecoveryTestClient(t, option, svc, builder)
		client.leaderURL.Store("leader-a")
		svc.onSchedule = func() {
			next := "leader-a"
			if client.getLeaderURL() == next {
				next = "leader-b"
			}
			client.leaderURL.Store(next)
			client.notifyRecoveryChanged()
		}
		_, req := startRecoveryDispatcher(t, client)
		_, _, err := req.waitTimeout(time.Second)
		require.True(t, errs.ErrClientCreateTSOStream.Equal(err), "%v", err)
		require.Greater(t, builds.Load(), int32(1), "exercise retries across leader changes")
	})
	t.Run("leader-round-trip-churn", func(t *testing.T) {
		option := opt.NewOption()
		option.Timeout = 50 * time.Millisecond
		svc := &countingServiceDiscovery{conn: new(grpc.ClientConn)}
		client := newRecoveryTestClient(t, option, svc, nil)
		client.leaderURL.Store("leader-a")
		var lookups atomic.Int32
		svc.onGetConn = func(context.Context, string) {
			lookups.Add(1)
			client.leaderURL.Store("leader-b")
			client.notifyRecoveryChanged()
			client.leaderURL.Store("leader-a")
			client.notifyRecoveryChanged()
		}
		_, req := startRecoveryDispatcher(t, client)
		_, _, err := req.waitTimeout(time.Second)
		require.True(t, errs.ErrClientCreateTSOStream.Equal(err), "%v", err)
		require.Greater(t, lookups.Load(), int32(1), "exercise a leader round trip during every lookup")
	})
	t.Run("enable-proxy-without-serving-endpoint", func(t *testing.T) {
		const leader = "leader"
		option := opt.NewOption()
		option.Timeout = 50 * time.Millisecond
		svc := &countingServiceDiscovery{
			servingURL: leader, serviceURLs: []string{leader},
			conn: newTSOHealthTestConn(t, leader, healthpb.HealthCheckResponse_NOT_SERVING),
		}
		started := make(chan struct{})
		var lookups atomic.Int32
		svc.onGetConn = func(ctx context.Context, _ string) {
			if lookups.Add(1) == 1 {
				close(started)
			}
			if !option.GetEnableTSOFollowerProxy() {
				<-ctx.Done()
			}
		}
		builder := reconnectTestBuilder(func(context.Context, context.CancelFunc, time.Duration) (*tsoStream, error) {
			return nil, status.Error(codes.Unavailable, "leader unavailable")
		})
		client := newRecoveryTestClient(t, option, svc, builder)
		client.leaderURL.Store(leader)
		// Mode changes are consumed by the background updater while the batch
		// can independently recover in the dispatcher.
		client.wg.Add(1)
		go client.connectionCtxsUpdater()
		_, req := startRecoveryDispatcher(t, client)
		waitForRecovery(t, started, time.Second, "direct recovery did not start")
		option.SetEnableTSOFollowerProxy(true)
		_, _, err := req.waitTimeout(time.Second)
		require.True(t, errs.ErrClientCreateTSOStream.Equal(err), "%v", err)
		require.Greater(t, lookups.Load(), int32(1), "proxy recovery must probe the unhealthy endpoint")
	})
	t.Run("unavailable", func(t *testing.T) {
		option := opt.NewOption()
		option.Timeout = 50 * time.Millisecond
		provider := newMockTSOServiceProvider(option, func(context.Context) *tsoStream { return nil })
		start := time.Now()
		td, req := startRecoveryDispatcher(t, provider)
		_, _, err := req.waitTimeout(time.Second)
		require.Error(t, err)
		require.True(t, errs.ErrClientCreateTSOStream.Equal(err), "%v", err)
		require.GreaterOrEqual(t, time.Since(start), option.Timeout)
		require.NoError(t, td.ctx.Err())
	})
	for _, tc := range []struct {
		name          string
		proxy         bool
		directSuccess bool
		unavailable   bool
		emptyRecovery bool
		lookupDelay   time.Duration
		healthDelay   time.Duration
		buildDelay    time.Duration
		waitTimeout   time.Duration
	}{
		{name: "healthy-forwarding"},
		{name: "slow-forwarding-health-and-build", healthDelay: 700 * time.Millisecond,
			buildDelay: 700 * time.Millisecond, waitTimeout: 6 * time.Second},
		{name: "failed-forwarding-cycle", unavailable: true, healthDelay: 700 * time.Millisecond},
		{name: "slow-direct-lookup", directSuccess: true, lookupDelay: 4 * time.Second, waitTimeout: 6 * time.Second},
		{name: "healthy-proxy", proxy: true},
		{name: "empty-proxy-recovery", proxy: true, emptyRecovery: true, healthDelay: 700 * time.Millisecond, waitTimeout: 8 * time.Second},
		{name: "slow-proxy-health-and-build", proxy: true, healthDelay: 700 * time.Millisecond,
			buildDelay: 2500 * time.Millisecond, waitTimeout: 8 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const leader, follower = "http://leader", "http://follower"
			slowProbe := make(chan struct{}, 1)
			var followerHealthCompleted atomic.Bool
			var followerHealthCalls atomic.Int32
			svc := &countingServiceDiscovery{
				servingURL: leader, serviceURLs: []string{leader, follower}, backupURLs: []string{follower},
				conns: make(map[string]*grpc.ClientConn),
			}
			for _, url := range svc.serviceURLs {
				conn, err := grpc.NewClient(url,
					grpc.WithTransportCredentials(insecure.NewCredentials()),
					grpc.WithUnaryInterceptor(func(ctx context.Context, _ string, _, reply any,
						_ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption,
					) error {
						if url == leader && tc.proxy {
							select {
							case slowProbe <- struct{}{}:
							default:
							}
							<-ctx.Done()
							return ctx.Err()
						}
						servingStatus := healthpb.HealthCheckResponse_NOT_SERVING
						if url == follower {
							time.Sleep(tc.healthDelay)
							if !tc.unavailable && (!tc.emptyRecovery || followerHealthCalls.Add(1) > 1) {
								servingStatus = healthpb.HealthCheckResponse_SERVING
							}
							followerHealthCompleted.Store(true)
						}
						reply.(*healthpb.HealthCheckResponse).Status = servingStatus
						return nil
					}))
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, conn.Close()) })
				svc.conns[url] = conn
			}
			option := opt.NewOption()
			option.EnableForwarding = !tc.proxy
			option.SetEnableTSOFollowerProxy(tc.proxy)
			var directAttempts, fallbackAttempts atomic.Int32
			svc.onGetConn = func(_ context.Context, url string) {
				if url == leader {
					time.Sleep(tc.lookupDelay)
				} else if !tc.proxy {
					fallbackAttempts.CompareAndSwap(0, directAttempts.Load())
				}
			}
			builder := reconnectTestBuilder(func(ctx context.Context, _ context.CancelFunc, _ time.Duration) (*tsoStream, error) {
				url := follower
				if !tc.proxy && grpcutil.GetForwardedHost(ctx, metadata.FromOutgoingContext) == "" {
					directAttempts.Add(1)
					if !tc.directSuccess {
						return nil, status.Error(codes.Unavailable, "leader unreachable")
					}
					url = leader
				}
				time.Sleep(tc.buildDelay)
				return newTSOStream(ctx, url, newMockTSOStreamImpl(ctx, resultModeGenerated)), nil
			})
			client := newRecoveryTestClient(t, option, svc, builder)
			client.leaderURL.Store(leader)
			_, first := startRecoveryDispatcher(t, client)
			if tc.proxy {
				waitForRecovery(t, slowProbe, time.Second, "slow leader health probe did not start")
			}
			waitTimeout := tc.waitTimeout
			if waitTimeout == 0 {
				waitTimeout = 4 * time.Second
			}
			physical, _, err := first.waitTimeout(waitTimeout)
			if tc.emptyRecovery {
				require.True(t, errs.ErrClientCreateTSOStream.Equal(err), "a completed empty recovery must honor the batch timeout: %v", err)
				require.True(t, followerHealthCompleted.Load(), "the batch must observe the completed empty recovery")
				physical, _, err = pushRecoveryRequest(client.getDispatcher()).waitTimeout(waitTimeout)
			}
			if tc.unavailable {
				require.True(t, errs.ErrClientCreateTSOStream.Equal(err), "a failed recovery must not wait out an extended batch timeout: %v", err)
				require.True(t, followerHealthCompleted.Load(), "the batch must observe the completed recovery before reporting its failure")
			} else {
				require.NoError(t, err, "the batch must reach the healthy stream")
				require.Positive(t, physical)
			}
			if tc.directSuccess {
				require.Equal(t, int32(1), directAttempts.Load())
				require.Zero(t, fallbackAttempts.Load())
			} else if !tc.proxy {
				require.Equal(t, int32(constants.MaxRetryTimes), fallbackAttempts.Load())
			}
		})
	}
	for _, tt := range []struct {
		name         string
		nilConn      bool
		switches     int
		keepChanging bool
	}{
		{name: "superseded-lookups", switches: 2 * constants.MaxRetryTimes},
		{name: "superseded-nil-lookups", nilConn: true, switches: 2 * constants.MaxRetryTimes},
		{name: "continuing-superseded-lookups", switches: 2 * constants.MaxRetryTimes, keepChanging: true},
		{name: "continuing-superseded-nil-lookups", nilConn: true, switches: 2 * constants.MaxRetryTimes, keepChanging: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			option := opt.NewOption()
			option.Timeout = 50 * time.Millisecond
			conn := new(grpc.ClientConn)
			oldConn := conn
			if tt.nilConn {
				oldConn = nil
			}
			svc := &countingServiceDiscovery{conns: map[string]*grpc.ClientConn{
				"leader-a": oldConn, "leader-b": oldConn, "leader-ready": conn,
			}}
			var lookups atomic.Int32
			blocked := make(chan struct{})
			release := make(chan struct{})
			releaseReady := make(chan struct{})
			var client *Cli
			svc.onGetConn = func(ctx context.Context, url string) {
				count := lookups.Add(1)
				if count <= int32(tt.switches) {
					next := "leader-a"
					if url == next {
						next = "leader-b"
					}
					client.leaderURL.Store(next)
					client.notifyRecoveryChanged()
				} else if count == int32(tt.switches)+1 {
					close(blocked)
					select {
					case <-ctx.Done():
					case <-release:
					}
					next := "leader-ready"
					if tt.keepChanging {
						next = "leader-b"
					}
					client.leaderURL.Store(next)
					client.notifyRecoveryChanged()
				} else if count == int32(tt.switches)+2 && tt.keepChanging {
					client.leaderURL.Store("leader-ready")
					client.notifyRecoveryChanged()
				}
			}
			builder := reconnectTestBuilder(func(ctx context.Context, _ context.CancelFunc, _ time.Duration) (*tsoStream, error) {
				if tt.keepChanging {
					select {
					case <-releaseReady:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return newTSOStream(ctx, "leader-ready", newMockTSOStreamImpl(ctx, resultModeGenerated)), nil
			})
			client = newRecoveryTestClient(t, option, svc, builder)
			client.leaderURL.Store("leader-a")
			td, req := startRecoveryDispatcher(t, client)
			waitForRecovery(t, blocked, time.Second, "background recovery did not reach the blocked lookup")
			_, _, err := req.waitTimeout(constants.RetryInterval / 2)
			require.Error(t, err)
			require.ErrorIs(t, err, context.DeadlineExceeded, "the caller deadline must remain responsive during recovery")
			require.Equal(t, int32(tt.switches)+1, lookups.Load(), "the batch must wait without starting a second recovery")
			require.NoError(t, td.ctx.Err())
			require.NoError(t, client.ctx.Err())

			// A healthy final target can serve this batch after the budget expires.
			// Further superseded work must still end the cycle.
			close(release)
			if tt.keepChanging {
				_, _, err = req.waitTimeout(constants.RetryInterval / 2)
				require.True(t, errs.ErrClientCreateTSOStream.Equal(err), "%v", err)
				close(releaseReady)
				req = pushRecoveryRequest(td)
			}
			physical, _, err := req.waitTimeout(constants.RetryInterval / 2)
			require.NoError(t, err)
			require.Positive(t, physical)
			require.NoError(t, client.conCtxMgr.GetConnectionCtx("leader-ready").Ctx.Err())
		})
	}
}

func TestTSORecoveryAfterSlowTarget(t *testing.T) {
	const initialLeader, oldLeader, newLeader, follower = "initial-leader", "old-leader", "new-leader", "follower"
	for _, tc := range []struct {
		name          string
		proxy         bool
		forwarding    bool
		healthURL     string
		changeOnRetry bool
		earlierSwitch bool
		blockBuild    bool
	}{
		{name: "direct-lookup"},
		{name: "between-direct-attempts", changeOnRetry: true},
		{name: "forwarding-health", forwarding: true, healthURL: follower},
		{name: "proxy-health", proxy: true, healthURL: oldLeader},
		{name: "successive-direct-lookups", earlierSwitch: true},
		{name: "successive-direct-builds", earlierSwitch: true, blockBuild: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			option := opt.NewOption()
			option.Timeout = 500 * time.Millisecond
			option.EnableForwarding = tc.forwarding
			option.SetEnableTSOFollowerProxy(tc.proxy)
			lookupStarted, releaseLookup := make(chan struct{}), make(chan struct{})
			healthStarted := make(chan struct{})
			buildStarted, releaseBuild := make(chan struct{}), make(chan struct{})
			unblockLookup := sync.OnceFunc(func() { close(releaseLookup) })
			unblockBuild := sync.OnceFunc(func() { close(releaseBuild) })
			defer unblockLookup()
			defer unblockBuild()
			var healthOnce, buildOnce sync.Once
			svc := &recoveryTestDiscovery{countingServiceDiscovery: &countingServiceDiscovery{
				conns: make(map[string]*grpc.ClientConn),
			}}
			svc.serving.Store(oldLeader)
			svc.members.Store([]string{oldLeader})
			svc.backups.Store([]string{follower})
			for _, url := range []string{initialLeader, oldLeader, newLeader, follower} {
				conn, err := grpc.NewClient(url, grpc.WithTransportCredentials(insecure.NewCredentials()),
					grpc.WithUnaryInterceptor(func(ctx context.Context, _ string, _, reply any,
						_ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption,
					) error {
						if url == tc.healthURL {
							healthOnce.Do(func() { close(healthStarted) })
							<-ctx.Done()
							return status.FromContextError(ctx.Err()).Err()
						}
						reply.(*healthpb.HealthCheckResponse).Status = healthpb.HealthCheckResponse_SERVING
						return nil
					}))
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, conn.Close()) })
				svc.conns[url] = conn
			}
			var oldLookups atomic.Int32
			var client *Cli
			svc.getConn = func(ctx context.Context, url string) (*grpc.ClientConn, error) {
				if url == initialLeader {
					client.leaderURL.Store(oldLeader)
					client.notifyRecoveryChanged()
				}
				if url == oldLeader && !tc.blockBuild && oldLookups.Add(1) == 1 {
					close(lookupStarted)
					select {
					case <-releaseLookup:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return svc.conns[url], nil
			}
			builder := reconnectTestBuilder(func(ctx context.Context, _ context.CancelFunc, _ time.Duration) (*tsoStream, error) {
				if client.getLeaderURL() != newLeader {
					if tc.blockBuild {
						close(lookupStarted)
						<-ctx.Done()
					}
					return nil, status.Error(codes.Unavailable, "old leader unavailable")
				}
				buildOnce.Do(func() { close(buildStarted) })
				select {
				case <-releaseBuild:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return newTSOStream(ctx, newLeader, newMockTSOStreamImpl(ctx, resultModeGenerated)), nil
			})
			client = newRecoveryTestClient(t, option, svc, builder)
			client.leaderURL.Store(oldLeader)
			if tc.earlierSwitch {
				client.leaderURL.Store(initialLeader)
			}
			changeLeader := func() {
				svc.serving.Store(newLeader)
				svc.members.Store([]string{newLeader})
				require.NoError(t, client.updateTSOLeaderURL(newLeader))
			}
			if tc.changeOnRetry {
				var changeOnce sync.Once
				svc.onSchedule = func() { changeOnce.Do(changeLeader) }
			}
			_, req := startRecoveryDispatcher(t, client)
			waitForRecovery(t, lookupStarted, time.Second, "old target lookup did not start")
			// A stable lookup can outlast the stream retry-wait timeout. It must
			// not consume the retry window for a target that is not known yet.
			_, _, err := req.waitTimeout(2 * option.Timeout)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			if tc.changeOnRetry || tc.healthURL != "" {
				unblockLookup()
			}
			if tc.healthURL != "" {
				waitForRecovery(t, healthStarted, 5*time.Second, "old target health check did not start")
			}
			if !tc.changeOnRetry {
				changeLeader()
			}
			waitForRecovery(t, buildStarted, time.Second, "new leader was not attempted")
			_, _, err = req.waitTimeout(option.Timeout / 4)
			require.ErrorIs(t, err, context.DeadlineExceeded, "the original batch must wait for the new target's recovery")
			unblockBuild()
			physical, _, err := req.waitTimeout(time.Second)
			require.NoError(t, err, "the original batch must use the healthy new leader")
			require.Positive(t, physical)
		})
	}
}

func TestTSOProxyRecoveryRechecksModeAtCompletion(t *testing.T) {
	option := opt.NewOption()
	option.SetEnableTSOFollowerProxy(true)
	conn, err := grpc.NewClient("leader", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(func(_ context.Context, _ string, _, reply any,
			_ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption,
		) error {
			// The updater has not consumed the option notification yet. Completion
			// must observe the new mode even though its context is still active.
			option.SetEnableTSOFollowerProxy(false)
			reply.(*healthpb.HealthCheckResponse).Status = healthpb.HealthCheckResponse_NOT_SERVING
			return nil
		}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	svc := &countingServiceDiscovery{conn: conn, servingURL: "leader", serviceURLs: []string{"leader"}}
	client := newRecoveryTestClient(t, option, svc, nil)
	client.leaderURL.Store("leader")
	require.ErrorIs(t, client.tryConnectToTSOWithProxy(client.ctx, false), context.Canceled)
	require.NoError(t, client.ctx.Err())
	require.Zero(t, client.conCtxMgr.Size())
}

type recoveryTestStream struct {
	*mockTSOStreamImpl
	logical *atomic.Int64
}

func (s *recoveryTestStream) Recv() (tsoRequestResult, error) {
	result, err := s.mockTSOStreamImpl.Recv()
	if err == nil {
		result.logical = s.logical.Add(int64(result.count))
	}
	return result, err
}

type recoveryTestDiscovery struct {
	*countingServiceDiscovery
	ctx       context.Context
	serving   atomic.Value
	members   atomic.Value
	backups   atomic.Value
	onMembers func()
	getConn   func(context.Context, string) (*grpc.ClientConn, error)
}

func (s *recoveryTestDiscovery) GetServingURL() string { return s.serving.Load().(string) }

func (s *recoveryTestDiscovery) GetServiceURLs() []string {
	if members := s.members.Load(); members != nil {
		return members.([]string)
	}
	return s.countingServiceDiscovery.GetServiceURLs()
}

func (s *recoveryTestDiscovery) GetBackupURLs() []string {
	if backups := s.backups.Load(); backups != nil {
		return backups.([]string)
	}
	return s.countingServiceDiscovery.GetBackupURLs()
}

func (s *recoveryTestDiscovery) AddMembersChangedCallback(cb func()) { s.onMembers = cb }

func (s *recoveryTestDiscovery) GetOrCreateGRPCConn(url string) (*grpc.ClientConn, error) {
	return s.GetOrCreateGRPCConnWithContext(s.ctx, url)
}

func (s *recoveryTestDiscovery) GetOrCreateGRPCConnWithContext(ctx context.Context, url string) (*grpc.ClientConn, error) {
	return s.getConn(ctx, url)
}

func TestTSOConnectionUpdaterInterruptsObsoleteRecovery(t *testing.T) {
	type changeKind int
	const (
		leaderChange changeKind = iota
		proxyChange
		membershipChange
		leaderRoundTrip
		memberAddition
	)
	type recoveryStage int
	const (
		retryStage recoveryStage = iota
		buildStage
		healthStage
		dialStage
		forwardStage
		fallbackStage
		newLeaderRetryStage
	)
	for _, tc := range []struct {
		name       string
		proxy      bool
		change     changeKind
		stage      recoveryStage
		wrapped    bool
		published  bool
		forwarding bool
	}{
		{name: "enable-proxy-during-retry", change: proxyChange, stage: retryStage},
		{name: "enable-proxy-during-build", change: proxyChange, stage: buildStage},
		{name: "disable-proxy-during-health", proxy: true, change: proxyChange, stage: healthStage},
		{name: "disable-proxy-during-build", proxy: true, change: proxyChange, stage: buildStage},
		{name: "new-leader-during-dial", stage: dialStage},
		{name: "added-follower-during-direct-dial", stage: dialStage, change: memberAddition},
		{name: "added-follower-during-direct-build", stage: buildStage, change: memberAddition},
		{name: "wrapped-discovery-new-leader-during-dial", stage: dialStage, wrapped: true},
		{name: "wrapped-discovery-leader-switch-away-and-back", stage: dialStage, wrapped: true, change: leaderRoundTrip},
		{name: "new-leader-during-proxy-build", proxy: true, stage: buildStage},
		{name: "new-leader-during-forwarding-health", stage: healthStage},
		{name: "new-leader-during-forwarding-build", stage: forwardStage},
		{name: "new-leader-after-final-direct-attempt", stage: fallbackStage},
		{name: "new-leader-has-independent-retry-budget", stage: newLeaderRetryStage},
		{name: "removed-follower-during-proxy-dial", proxy: true, stage: dialStage, change: membershipChange},
		{name: "removed-follower-during-wrapped-proxy-dial", proxy: true, stage: dialStage, change: membershipChange, wrapped: true},
		{name: "removed-follower-during-proxy-health", proxy: true, stage: healthStage, change: membershipChange},
		{name: "membership-change-preserves-published-stream", proxy: true, stage: healthStage, change: membershipChange, published: true},
		{name: "membership-change-during-proxy-build", proxy: true, stage: buildStage, change: membershipChange},
		{name: "removed-follower-during-forwarding-dial", stage: dialStage, change: membershipChange, forwarding: true},
		{name: "removed-follower-during-forwarding-health", stage: healthStage, change: membershipChange, forwarding: true},
		{name: "removed-follower-during-forwarding-build", stage: forwardStage, change: membershipChange, forwarding: true},
		{name: "added-follower-during-forwarding-dial", stage: dialStage, change: memberAddition, forwarding: true},
		{name: "added-follower-during-forwarding-health", stage: healthStage, change: memberAddition, forwarding: true},
		{name: "added-follower-during-forwarding-build", stage: forwardStage, change: memberAddition, forwarding: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const oldLeader, newLeader, follower = "old-leader", "new-leader", "follower"
			started := make(chan struct{})
			release := make(chan struct{})
			releaseWait := sync.OnceFunc(func() { close(release) })
			defer releaseWait()
			var startOnce sync.Once
			var changed atomic.Bool
			var directCanceled atomic.Bool
			block := func(ctx context.Context) error {
				startOnce.Do(func() { close(started) })
				if tc.change == memberAddition {
					select {
					case <-ctx.Done():
					case <-release:
					}
					if err := ctx.Err(); err != nil {
						directCanceled.Store(true)
						return status.FromContextError(err).Err()
					}
					return nil
				}
				<-ctx.Done()
				return status.FromContextError(ctx.Err()).Err()
			}
			newHealthConn := func(url string) *grpc.ClientConn {
				conn, err := grpc.NewClient(url,
					grpc.WithTransportCredentials(insecure.NewCredentials()),
					grpc.WithUnaryInterceptor(func(ctx context.Context, _ string, _, reply any,
						_ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption,
					) error {
						if url == follower && (tc.stage == fallbackStage || tc.stage == newLeaderRetryStage || tc.stage == healthStage && !changed.Load()) {
							if err := block(ctx); err != nil {
								return err
							}
						}
						resp := reply.(*healthpb.HealthCheckResponse)
						resp.Status = healthpb.HealthCheckResponse_SERVING
						if url == oldLeader && (changed.Load() && (tc.change == leaderChange || tc.change == leaderRoundTrip) || tc.change == proxyChange && !tc.proxy) {
							resp.Status = healthpb.HealthCheckResponse_NOT_SERVING
						}
						return nil
					}))
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, conn.Close()) })
				return conn
			}
			svc := &recoveryTestDiscovery{countingServiceDiscovery: &countingServiceDiscovery{
				serviceURLs: []string{follower, oldLeader, newLeader},
				backupURLs:  []string{follower},
				conns: map[string]*grpc.ClientConn{
					oldLeader: newHealthConn(oldLeader), newLeader: newHealthConn(newLeader), follower: newHealthConn(follower),
				},
			}}
			svc.serving.Store(oldLeader)
			blockedURL := oldLeader
			if tc.change == membershipChange || tc.forwarding {
				blockedURL = follower
			}
			svc.getConn = func(ctx context.Context, url string) (*grpc.ClientConn, error) {
				if url == blockedURL && tc.stage == dialStage && !changed.Load() {
					if err := block(ctx); err != nil {
						return nil, err
					}
				}
				return svc.conns[url], nil
			}
			svc.onSchedule = func() {
				if !changed.Load() && (tc.stage == retryStage ||
					tc.stage == fallbackStage && svc.scheduleCount.Load() == constants.MaxRetryTimes ||
					tc.stage == newLeaderRetryStage && svc.scheduleCount.Load() == constants.MaxRetryTimes-1) {
					startOnce.Do(func() { close(started) })
					<-release
				}
			}
			var client *Cli
			var logical atomic.Int64
			var newAttempts atomic.Int32
			var forwardedHost atomic.Value
			newStream := func(ctx context.Context, url string) *tsoStream {
				// Proxy streams share one timestamp allocator, as real servers do.
				return newTSOStream(ctx, url, &recoveryTestStream{
					mockTSOStreamImpl: newMockTSOStreamImpl(ctx, resultModeGenerated), logical: &logical,
				})
			}
			builder := reconnectTestBuilder(func(ctx context.Context, _ context.CancelFunc, _ time.Duration) (*tsoStream, error) {
				forwarded := grpcutil.GetForwardedHost(ctx, metadata.FromOutgoingContext) != ""
				if tc.forwarding {
					if !forwarded {
						return nil, status.Error(codes.Unavailable, "leader remains unreachable")
					}
					forwardedHost.Store(grpcutil.GetForwardedHost(ctx, metadata.FromOutgoingContext))
				}
				if !changed.Load() {
					if tc.stage == buildStage || tc.stage == forwardStage && forwarded {
						if err := block(ctx); err != nil {
							return nil, err
						}
					} else {
						return nil, status.Error(codes.Unavailable, "old route unavailable")
					}
				}
				if tc.stage == newLeaderRetryStage && newAttempts.Add(1) == 1 {
					return nil, status.Error(codes.Unavailable, "transient new leader failure")
				}
				return newStream(ctx, client.getLeaderURL()), nil
			})
			option := opt.NewOption()
			switch tc.stage {
			case healthStage:
				option.EnableForwarding = !tc.proxy
			case forwardStage, fallbackStage, newLeaderRetryStage:
				option.EnableForwarding = true
			}
			option.SetEnableTSOFollowerProxy(tc.proxy)
			if tc.forwarding {
				option.EnableForwarding = true
			}
			var discovery sd.ServiceDiscovery = svc
			if tc.wrapped {
				// An opaque wrapper must preserve context-aware connection acquisition.
				discovery = struct{ sd.ServiceDiscovery }{svc}
			}
			client = newRecoveryTestClient(t, option, discovery, builder)
			svc.ctx = client.ctx
			client.leaderURL.Store(oldLeader)
			if tc.published {
				ctx, cancel := context.WithCancel(client.ctx)
				stream := newStream(ctx, oldLeader)
				require.True(t, client.conCtxMgr.Store(ctx, cancel, oldLeader, stream))
			}
			var req *Request
			if tc.forwarding {
				// The waiting batch must belong to the recovery that membership interrupts.
				_, req = startRecoveryDispatcher(t, client)
			} else {
				client.Setup()
				t.Cleanup(client.Close)
			}
			waitForRecovery(t, started, 5*time.Second, "recovery did not reach the blocked operation")
			changed.Store(true)
			switch tc.change {
			case memberAddition:
				svc.members.Store([]string{oldLeader, newLeader, follower, "added-follower"})
				if tc.forwarding {
					svc.backups.Store([]string{follower, newLeader})
				}
				svc.onMembers()
			case membershipChange:
				svc.members.Store([]string{oldLeader, newLeader})
				svc.backups.Store([]string{newLeader})
				svc.onMembers()
			case proxyChange:
				option.SetEnableTSOFollowerProxy(!tc.proxy)
			case leaderChange, leaderRoundTrip:
				svc.serving.Store(newLeader)
				require.NoError(t, client.updateTSOLeaderURL(newLeader))
				if tc.change == leaderRoundTrip {
					svc.serving.Store(oldLeader)
					require.NoError(t, client.updateTSOLeaderURL(oldLeader))
				}
			}
			releaseWait()
			if req == nil {
				req = client.GetTSORequest(t.Context())
				_, err := client.DispatchRequest(req)
				require.NoError(t, err)
			}
			timeout := constants.RetryInterval / 2
			if tc.stage == newLeaderRetryStage {
				// Allow the configured retry interval after one real new-leader failure.
				timeout = 2 * constants.RetryInterval
			}
			physical, _, err := req.waitTimeout(timeout)
			require.NoError(t, err, "obsolete recovery must not delay a healthy route")
			if tc.stage == newLeaderRetryStage {
				require.Equal(t, int32(2), newAttempts.Load())
			}
			require.Positive(t, physical)
			if tc.forwarding {
				require.Equal(t, oldLeader, forwardedHost.Load())
				backup := follower
				if tc.change == membershipChange {
					backup = newLeader
					require.Nil(t, client.conCtxMgr.GetConnectionCtx(follower))
				}
				require.NotNil(t, client.conCtxMgr.GetConnectionCtx(backup), "the in-flight batch must recover through the expected backup")
				require.Nil(t, client.conCtxMgr.GetConnectionCtx(oldLeader), "the leader must remain unavailable directly")
			}
			if tc.change == memberAddition {
				require.False(t, directCanceled.Load(), "adding a follower must preserve direct recovery to the unchanged leader")
			}
			if tc.published {
				require.NoError(t, client.conCtxMgr.GetConnectionCtx(oldLeader).Ctx.Err())
			}
			if tc.wrapped {
				current := client.conCtxMgr.RandomlyPick()
				require.NotNil(t, current)
				// Canceling recovery must preserve discovery's connections and the
				// healthy stream. Verify another request before shutdown.
				next := client.GetTSORequest(t.Context())
				_, err = client.DispatchRequest(next)
				require.NoError(t, err)
				_, _, err = next.waitTimeout(constants.RetryInterval / 2)
				require.NoError(t, err)
				require.Same(t, current, client.conCtxMgr.GetConnectionCtx(current.StreamURL))
				for _, conn := range svc.conns {
					require.NotEqual(t, connectivity.Shutdown, conn.GetState())
				}
			}
		})
	}
}

func TestTSOForwardingRecoveryMembershipChurnTimeout(t *testing.T) {
	const leader, first, second = "leader", "first-backup", "second-backup"
	option := opt.NewOption()
	option.Timeout = 50 * time.Millisecond
	option.EnableForwarding = true
	svc := &recoveryTestDiscovery{countingServiceDiscovery: &countingServiceDiscovery{
		conns: make(map[string]*grpc.ClientConn),
	}}
	svc.serving.Store(leader)
	svc.backups.Store([]string{first})
	var probes atomic.Int32
	for _, url := range []string{leader, first, second} {
		conn, err := grpc.NewClient(url, grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithUnaryInterceptor(func(ctx context.Context, _ string, _, _ any,
				_ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption,
			) error {
				probes.Add(1)
				next := first
				if url == first {
					next = second
				}
				svc.backups.Store([]string{next})
				svc.onMembers()
				return ctx.Err()
			}))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		svc.conns[url] = conn
	}
	svc.getConn = func(_ context.Context, url string) (*grpc.ClientConn, error) {
		return svc.conns[url], nil
	}
	builder := reconnectTestBuilder(func(context.Context, context.CancelFunc, time.Duration) (*tsoStream, error) {
		return nil, status.Error(codes.Unavailable, "leader remains unreachable")
	})
	client := newRecoveryTestClient(t, option, svc, builder)
	client.leaderURL.Store(leader)
	_, req := startRecoveryDispatcher(t, client)
	_, _, err := req.waitTimeout(5 * time.Second)
	require.True(t, errs.ErrClientCreateTSOStream.Equal(err), "membership churn must not renew the fallback deadline: %v", err)
	require.Greater(t, probes.Load(), int32(1), "retry forwarding after the selected backup is removed")
	require.NoError(t, client.ctx.Err())
}

func TestTSOConnectionUpdaterSwitchesProxyDuringLeaderChanges(t *testing.T) {
	const proxyURL, directURL = "http://proxy", "http://direct"
	conn := newTSOHealthTestConn(t, proxyURL, healthpb.HealthCheckResponse_SERVING)
	svc := &countingServiceDiscovery{
		serviceURLs: []string{proxyURL},
		servingURL:  proxyURL,
		conns: map[string]*grpc.ClientConn{
			"leader-a": conn, "leader-b": conn, proxyURL: conn, directURL: conn,
		},
	}
	option := opt.NewOption()
	var lookups atomic.Int32
	var builds atomic.Int64
	proxyStarted, directStarted := make(chan struct{}), make(chan struct{})
	var proxyOnce, directOnce sync.Once
	var client *Cli
	svc.onGetConn = func(_ context.Context, url string) {
		switch url {
		case proxyURL:
			proxyOnce.Do(func() { close(proxyStarted) })
		case directURL:
			directOnce.Do(func() { close(directStarted) })
		default:
			count := lookups.Add(1)
			next := "leader-a"
			if url == next {
				next = "leader-b"
			}
			if count > 2*constants.MaxRetryTimes {
				next = proxyURL
				option.SetEnableTSOFollowerProxy(true)
			}
			client.leaderURL.Store(next)
			client.notifyRecoveryChanged()
		}
	}
	builder := reconnectTestBuilder(func(ctx context.Context, _ context.CancelFunc, _ time.Duration) (*tsoStream, error) {
		inner := newMockTSOStreamImpl(ctx, resultModeGenerated)
		inner.resGenPhysical += builds.Add(1)
		return newTSOStream(ctx, client.getLeaderURL(), inner), nil
	})
	client = newRecoveryTestClient(t, option, svc, builder)
	client.leaderURL.Store("leader-a")
	// A proxy recovery selected before proxy mode was disabled must be retried.
	require.ErrorIs(t, client.tryConnectToTSOWithProxy(client.ctx, false), context.Canceled)
	client.wg.Add(1)
	go client.connectionCtxsUpdater()
	td, req := startRecoveryDispatcher(t, client)
	waitForRecovery(t, proxyStarted, time.Second, "leader changes prevented switching to proxy recovery")
	physical, _, err := req.waitTimeout(constants.RetryInterval / 2)
	require.NoError(t, err)
	require.Positive(t, physical)
	require.Greater(t, lookups.Load(), int32(constants.MaxRetryTimes))

	client.conCtxMgr.ReleaseAll()
	client.leaderURL.Store(directURL)
	client.notifyRecoveryChanged()
	option.SetEnableTSOFollowerProxy(false)
	waitForRecovery(t, directStarted, time.Second, "updater did not return to direct recovery")
	next := pushRecoveryRequest(td)
	nextPhysical, _, err := next.waitTimeout(constants.RetryInterval / 2)
	require.NoError(t, err)
	require.Greater(t, nextPhysical, physical)
}

func TestTSOConnectionUpdaterRestoresDirectStreamAfterProxyDisabled(t *testing.T) {
	for _, forwarding := range []bool{false, true} {
		t.Run(fmt.Sprintf("forwarding-%t", forwarding), func(t *testing.T) {
			const leaderURL, followerURL = "leader", "follower"
			svc := &countingServiceDiscovery{
				serviceURLs: []string{leaderURL, followerURL},
				servingURL:  leaderURL,
				conns: map[string]*grpc.ClientConn{
					leaderURL:   newTSOHealthTestConn(t, leaderURL, healthpb.HealthCheckResponse_NOT_SERVING),
					followerURL: newTSOHealthTestConn(t, followerURL, healthpb.HealthCheckResponse_SERVING),
				},
			}
			var builds atomic.Int64
			var directBuilds atomic.Int32
			directStarted, releaseDirect := make(chan struct{}), make(chan struct{})
			builder := reconnectTestBuilder(func(ctx context.Context, _ context.CancelFunc, _ time.Duration) (*tsoStream, error) {
				url := followerURL
				if grpcutil.GetForwardedHost(ctx, metadata.FromOutgoingContext) == "" {
					url = leaderURL
					if directBuilds.Add(1) == 1 {
						close(directStarted)
					}
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-releaseDirect:
					}
				}
				inner := newMockTSOStreamImpl(ctx, resultModeGenerated)
				inner.resGenPhysical += builds.Add(1)
				return newTSOStream(ctx, url, inner), nil
			})
			option := opt.NewOption()
			option.EnableForwarding = forwarding
			option.SetEnableTSOFollowerProxy(true)
			client := newRecoveryTestClient(t, option, svc, builder)
			client.leaderURL.Store(leaderURL)
			require.True(t, client.updateConnectionCtxs(client.ctx))
			require.False(t, client.conCtxMgr.Exist(leaderURL))
			follower := client.conCtxMgr.GetConnectionCtx(followerURL)
			require.NotNil(t, follower)
			require.Zero(t, directBuilds.Load())

			// Keep the proxy stream when the leader recovers and proxy mode is disabled.
			svc.conns[leaderURL] = newTSOHealthTestConn(t, leaderURL, healthpb.HealthCheckResponse_SERVING)
			option.SetEnableTSOFollowerProxy(false)
			client.scheduleUpdateTSOConnectionCtxs()
			td, req := startRecoveryDispatcher(t, client)
			waitForRecovery(t, directStarted, time.Second, "disabling follower proxy did not start direct leader recovery")
			physical, _, err := req.waitTimeout(constants.RetryInterval / 2)
			require.NoError(t, err, "direct recovery must not block requests on the retained follower stream")
			require.Positive(t, physical)
			require.NoError(t, follower.Ctx.Err())

			close(releaseDirect)
			require.Eventually(t, func() bool {
				return client.conCtxMgr.Exist(leaderURL) && !client.conCtxMgr.Exist(followerURL)
			}, time.Second, 10*time.Millisecond, "disabling follower proxy must restore direct mode")
			require.Equal(t, int32(1), directBuilds.Load())
			require.ErrorIs(t, follower.Ctx.Err(), context.Canceled)
			next := pushRecoveryRequest(td)
			nextPhysical, _, err := next.waitTimeout(constants.RetryInterval / 2)
			require.NoError(t, err)
			require.Greater(t, nextPhysical, physical)
		})
	}
}
