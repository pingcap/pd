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
	"fmt"
	"strconv"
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
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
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
		stream = newTSOStream(cctx, mockStreamURL, newMockTSOStreamImpl(ctx, resultModeGenerated))
	} else {
		stream = m.createStream(cctx)
	}
	if stream == nil {
		cancel()
		return false
	}
	return m.conCtxMgr.Store(cctx, cancel, mockStreamURL, stream)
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
	s.streamInner.stop()
	s.dispatcherWg.Wait()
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
	removeCount      atomic.Int32
	scheduleCount    atomic.Int32
	checkCount       atomic.Int32
	serving, backups atomic.Value
	conns            map[string]*grpc.ClientConn
	intercept        func(string, context.Context, string) error
	onMembers        func()
}

func (*countingServiceDiscovery) Init() error                { return nil }
func (*countingServiceDiscovery) Close()                     {}
func (*countingServiceDiscovery) GetClusterID() uint64       { return 0 }
func (*countingServiceDiscovery) GetKeyspaceID() uint32      { return 0 }
func (*countingServiceDiscovery) SetKeyspaceID(uint32)       {}
func (*countingServiceDiscovery) GetKeyspaceGroupID() uint32 { return 0 }
func (s *countingServiceDiscovery) GetServiceURLs() []string {
	return append([]string{s.GetServingURL()}, s.GetBackupURLs()...)
}

func (*countingServiceDiscovery) GetServingEndpointClientConn() *grpc.ClientConn { return nil }
func (*countingServiceDiscovery) GetClientConns() *sync.Map                      { return &sync.Map{} }
func (s *countingServiceDiscovery) GetServingURL() string {
	value, _ := s.serving.Load().(string)
	return value
}

func (s *countingServiceDiscovery) GetBackupURLs() []string {
	value, _ := s.backups.Load().([]string)
	return value
}

func (*countingServiceDiscovery) GetServiceClient() sd.ServiceClient                 { return nil }
func (*countingServiceDiscovery) GetServiceClientByKind(sd.APIKind) sd.ServiceClient { return nil }
func (*countingServiceDiscovery) GetAllServiceClients() []sd.ServiceClient           { return nil }
func (s *countingServiceDiscovery) GetOrCreateGRPCConn(url string) (*grpc.ClientConn, error) {
	return s.GetOrCreateGRPCConnWithContext(context.Background(), url)
}
func (s *countingServiceDiscovery) GetOrCreateGRPCConnWithContext(ctx context.Context, url string) (*grpc.ClientConn, error) {
	if s.intercept != nil {
		return s.conns[url], s.intercept("dial", ctx, url)
	}
	return s.conns[url], ctx.Err()
}
func (s *countingServiceDiscovery) RemoveClientConn(string) { s.removeCount.Add(1) }
func (s *countingServiceDiscovery) ScheduleCheckMemberChanged() {
	s.scheduleCount.Add(1)
	if s.intercept != nil {
		_ = s.intercept("retry", context.Background(), s.GetServingURL())
	}
}
func (s *countingServiceDiscovery) CheckMemberChanged() error {
	s.checkCount.Add(1)
	return nil
}
func (*countingServiceDiscovery) ExecAndAddLeaderSwitchedCallback(sd.LeaderSwitchedCallbackFunc) {}
func (*countingServiceDiscovery) AddLeaderSwitchedCallback(sd.LeaderSwitchedCallbackFunc)        {}
func (s *countingServiceDiscovery) AddMembersChangedCallback(cb func())                          { s.onMembers = cb }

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

func (s *testTSODispatcherSuite) TestPublishedStreamWakesEmptyRecovery() {
	provider := s.dispatcher.provider.(*mockTSOServiceProvider)
	provider.conCtxMgr.ReleaseAll()
	attempted := make(chan struct{})
	notifyAttempted := sync.OnceFunc(func() { close(attempted) })
	provider.createStream = func(context.Context) *tsoStream {
		notifyAttempted()
		return nil
	}
	req := s.sendReq(context.Background())
	waitForRecovery(s.T(), attempted, time.Second)
	ctx, cancel := context.WithCancel(s.dispatcher.ctx)
	stream := recoveryStream(ctx, mockStreamURL)
	stream.stream.(*mockTSOStreamImpl).resGenPhysical += 10000
	defer func() {
		cancel()
		stream.WaitForClosed()
	}()
	s.re.True(provider.conCtxMgr.Store(ctx, cancel, mockStreamURL, stream))
	physical, _, err := req.waitTimeout(constants.RetryInterval / 2)
	s.re.NoError(err, "a published stream must wake recovery before the polling interval")
	s.re.Positive(physical)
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

func (s *testTSODispatcherSuite) TestHandleProcessRequestErrorDiscovery() {
	for _, tc := range []struct {
		message, leader             string
		removed, checked, scheduled int32
	}{
		{errs.MismatchCalleeIDErr, "old", 1, 0, 1},
		{"connection unavailable", "old", 0, 0, 1},
		{errs.NotLeaderErr, "http://old", 0, 1, 0},
		{errs.NotLeaderErr, "https://old", 0, 1, 0},
		{errs.NotLeaderErr, "http://new", 0, 0, 1},
	} {
		discovery := &countingServiceDiscovery{}
		discovery.serving.Store(tc.leader)
		td := newTSODispatcher(context.Background(), &mockTSOServiceProvider{option: s.option, conCtxMgr: cctx.NewManager[*tsoStream](), svcDiscovery: discovery})
		bo := retry.InitialBackoffer(time.Millisecond, time.Millisecond, time.Millisecond)
		s.re.True(td.handleProcessRequestError(context.Background(), bo, cctx.NewManager[*tsoStream](), "old", &tsoStream{leaderURL: "old"}, fmt.Errorf("%s", tc.message)))
		s.re.Equal(tc.removed, discovery.removeCount.Load())
		s.re.Equal(tc.checked, discovery.checkCount.Load())
		s.re.Equal(tc.scheduled, discovery.scheduleCount.Load())
		td.close()
	}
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

type recoveryBuilder struct {
	create    func(context.Context, string) (*tsoStream, error)
	discovery *countingServiceDiscovery
	url       string
}

func (b recoveryBuilder) makeBuilder(cc *grpc.ClientConn) tsoStreamBuilder {
	b.url = cc.Target()
	return b
}
func (b recoveryBuilder) build(ctx context.Context, _ context.CancelFunc, _ time.Duration) (*tsoStream, error) {
	if b.discovery.intercept != nil {
		if err := b.discovery.intercept("build", ctx, b.url); err != nil {
			return nil, err
		}
	}
	return b.create(ctx, b.url)
}

func recoveryStream(ctx context.Context, url string) *tsoStream {
	return newTSOStream(ctx, url, newMockTSOStreamImpl(ctx, resultModeGenerated))
}

func newRecoveryClient(t *testing.T, option *opt.Option, build func(context.Context, string) (*tsoStream, error)) (*Cli, *countingServiceDiscovery) {
	t.Helper()
	discovery := &countingServiceDiscovery{conns: make(map[string]*grpc.ClientConn)}
	discovery.serving.Store("old")
	discovery.backups.Store([]string{"backup"})
	for _, url := range []string{"old", "new", "backup"} {
		conn, err := grpc.NewClient(url, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(func(ctx context.Context, _ string, _, reply any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
			if discovery.intercept != nil {
				if err := discovery.intercept("health", ctx, url); err != nil {
					return err
				}
			}
			reply.(*healthpb.HealthCheckResponse).Status = healthpb.HealthCheckResponse_SERVING
			if url == "old" {
				reply.(*healthpb.HealthCheckResponse).Status = healthpb.HealthCheckResponse_NOT_SERVING
			}
			return nil
		}))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		discovery.conns[url] = conn
	}
	client := NewClient(t.Context(), option, discovery, recoveryBuilder{create: build, discovery: discovery})
	client.leaderURL.Store("old")
	client.tryCreateTSODispatcher()
	t.Cleanup(client.Close)
	return client, discovery
}

func recoveryRequest(t *testing.T, client *Cli) *Request {
	t.Helper()
	req := client.GetTSORequest(t.Context())
	_, err := client.DispatchRequest(req)
	require.NoError(t, err)
	return req
}

func TestTSORecoveryTransitions(t *testing.T) {
	for _, tc := range []struct {
		route, stage, change string
	}{
		{"direct", "dial", "slow-leader"},
		{"direct", "dial", "late-switch"},
		{"direct", "build", "leader"},
		{"direct", "retry", "leader"},
		{"direct", "churn", "timeout"},
		{"forward", "churn", "timeout"},
		{"direct", "dial", "round-trip"},
		{"direct", "build", "add-member"},
		{"direct", "canceled", "current-canceled"},
		{"direct", "canceled", "obsolete-canceled"},
		{"direct", "build", "mode"},
		{"direct", "dial", "empty-proxy"},
		{"proxy", "health", "mode"},
		{"proxy", "build", "leader"},
		{"proxy", "dial", "remove-member"},
		{"proxy", "health", "remove-member"},
		{"proxy", "build", "remove-member"},
		{"forward", "dial", "remove-member"},
		{"forward", "health", "remove-member"},
		{"forward", "health", "round-trip-member"},
		{"forward", "build", "remove-member"},
		{"forward", "build", "add-member"},
		{"direct", "build", "published"},
		{"direct", "build", "cancel"},
	} {
		t.Run(tc.route+"/"+tc.stage+"/"+tc.change, func(t *testing.T) {
			started, release := make(chan struct{}), make(chan struct{})
			canceledSetup := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			var changed, canceled atomic.Bool
			var churnAttempts atomic.Int32
			start := sync.OnceFunc(func() { close(started) })
			block := func(ctx context.Context) error {
				start()
				select {
				case <-ctx.Done():
				case <-release:
				}
				if tc.change == "round-trip-member" {
					close(canceledSetup)
					<-release
				}
				canceled.Store(ctx.Err() != nil)
				return ctx.Err()
			}
			selected := func(url string) bool {
				if tc.change == "late-switch" {
					return url == "new"
				}
				return tc.route == "direct" && url == "old" || tc.route != "direct" && url == "backup"
			}
			option := opt.NewOption()
			option.EnableForwarding = tc.route == "forward"
			option.SetEnableTSOFollowerProxy(tc.route == "proxy")
			if tc.change == "empty-proxy" || tc.stage == "churn" || tc.change == "slow-leader" || tc.change == "late-switch" {
				option.Timeout = 50 * time.Millisecond
			}
			if tc.route == "proxy" {
				<-option.EnableTSOFollowerProxyCh
			}
			client, discovery := newRecoveryClient(t, option, func(ctx context.Context, url string) (*tsoStream, error) {
				if tc.route == "forward" && url == "old" || !changed.Load() && tc.stage == "retry" {
					return nil, status.Error(codes.Unavailable, "leader unavailable")
				}
				return recoveryStream(ctx, url), nil
			})
			discovery.intercept = func(stage string, ctx context.Context, url string) error {
				if tc.change == "late-switch" && stage == "dial" && url == "old" {
					client.leaderURL.Store("new")
					client.notifyLeaderSwitched()
				}
				if stage == "dial" && tc.stage == "churn" && (tc.route == "direct" || url != "old") {
					churnAttempts.Add(1)
					start()
					next := "backup"
					if url == next {
						next = "new"
					}
					if tc.route == "forward" {
						discovery.backups.Store([]string{next})
						discovery.onMembers()
					} else {
						client.leaderURL.Store(next)
						client.notifyLeaderSwitched()
					}
				}
				if stage == "health" && tc.change == "empty-proxy" {
					return status.Error(codes.Unavailable, "no serving endpoint")
				}
				blocked := stage == tc.stage && selected(url) || stage == "build" && tc.stage == "canceled"
				if stage == "retry" {
					blocked = tc.stage == "retry" && discovery.scheduleCount.Load() == constants.MaxRetryTimes
				}
				if !changed.Load() && blocked {
					return block(ctx)
				}
				return ctx.Err()
			}
			if tc.change == "mode" || tc.change == "empty-proxy" {
				client.wg.Add(1)
				go client.connectionCtxsUpdater()
			}
			if tc.stage == "canceled" {
				ctx, cancel := context.WithCancel(client.ctx)
				stream := recoveryStream(ctx, "old")
				require.True(t, client.conCtxMgr.Store(ctx, cancel, "old", stream))
				cancel()
				stream.WaitForClosed()
				if tc.change == "obsolete-canceled" {
					client.leaderURL.Store("new")
					discovery.serving.Store("new")
				}
			}
			req := recoveryRequest(t, client)
			waitForRecovery(t, started, 5*time.Second)
			if tc.change == "slow-leader" || tc.change == "late-switch" {
				_, _, err := req.waitTimeout(2 * option.Timeout)
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}
			changed.Store(true)
			switch tc.change {
			case "leader", "slow-leader", "round-trip":
				client.leaderURL.Store("new")
				client.notifyLeaderSwitched()
				if tc.change == "round-trip" {
					client.leaderURL.Store("old")
					client.notifyLeaderSwitched()
				}
			case "late-switch":
				client.leaderURL.Store("backup")
				client.notifyLeaderSwitched()
			case "mode", "empty-proxy":
				option.SetEnableTSOFollowerProxy(tc.route != "proxy")
			case "remove-member", "add-member", "round-trip-member":
				members := []string{"old", "new"}
				if tc.change == "add-member" {
					members = append(members, "backup")
				}
				discovery.backups.Store(members[1:])
				discovery.onMembers()
				if tc.change == "round-trip-member" {
					waitForRecovery(t, canceledSetup, constants.RetryInterval/2)
					discovery.backups.Store([]string{"backup"})
					discovery.onMembers()
					unblock()
				}
			case "current-canceled", "obsolete-canceled":
				want := int32(1)
				if tc.change == "obsolete-canceled" {
					want = 0
				}
				require.Equal(t, want, discovery.scheduleCount.Load(), "refresh before entering the blocked reconnect")
				unblock()
			case "published":
				ctx, cancel := context.WithCancel(client.ctx)
				require.True(t, client.conCtxMgr.Store(ctx, cancel, "new", recoveryStream(ctx, "new")))
			case "cancel":
				client.cancel()
			}
			if tc.change == "add-member" || tc.stage == "retry" {
				unblock()
			}
			physical, _, err := req.waitTimeout(constants.RetryInterval / 2)
			switch tc.change {
			case "cancel":
				require.ErrorIs(t, err, context.Canceled)
			case "empty-proxy", "timeout", "late-switch":
				require.NoError(t, client.ctx.Err())
				require.True(t, errs.ErrClientCreateTSOStream.Equal(err), "%v", err)
				if tc.stage == "churn" {
					require.GreaterOrEqual(t, churnAttempts.Load(), int32(2))
				}
			default:
				require.NoError(t, err)
				require.Positive(t, physical)
				current := client.conCtxMgr.RandomlyPick()
				require.NotNil(t, current)
				require.NoError(t, current.Ctx.Err(), "publishing must detach setup cancellation")
				if tc.route == "forward" {
					want := "backup"
					if tc.change == "remove-member" {
						want = "new"
					}
					require.Equal(t, want, current.StreamURL)
					require.Equal(t, "old", current.Stream.leaderURL)
				}
				if tc.change == "add-member" {
					require.False(t, canceled.Load(), "adding an endpoint must preserve a valid attempt")
				}
			}
		})
	}
}

func TestTSORecoveryAdmission(t *testing.T) {
	for _, healthy := range []bool{false, true} {
		t.Run(strconv.FormatBool(healthy), func(t *testing.T) {
			old, fresh, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var attempts atomic.Int32
			start := sync.OnceFunc(func() { close(fresh) })
			option := opt.NewOption()
			if healthy {
				option.Timeout = 50 * time.Millisecond
			}
			client, _ := newRecoveryClient(t, option, func(ctx context.Context, url string) (*tsoStream, error) {
				if attempts.Add(1) == 1 {
					close(old)
					<-ctx.Done()
					return nil, ctx.Err()
				}
				start()
				if !healthy {
					return nil, status.Error(codes.Unavailable, "leader unavailable")
				}
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return recoveryStream(ctx, url), nil
			})
			client.wg.Add(1)
			go client.connectionCtxsUpdater()
			waitForRecovery(t, old, time.Second)
			req := recoveryRequest(t, client)
			waitForRecovery(t, fresh, constants.RetryInterval)
			if healthy {
				_, _, err := req.waitTimeout(option.Timeout)
				require.ErrorIs(t, err, context.DeadlineExceeded)
				close(release)
			}
			physical, _, err := req.waitTimeout(option.Timeout + constants.RetryInterval)
			if healthy {
				require.NoError(t, err)
				require.Positive(t, physical)
			} else {
				require.True(t, errs.ErrClientCreateTSOStream.Equal(err), "%v", err)
			}
		})
	}
}

func TestTSORecoveryProxyHandoff(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	notifyStarted := sync.OnceFunc(func() { close(started) })
	option := opt.NewOption()
	client, _ := newRecoveryClient(t, option, func(ctx context.Context, url string) (*tsoStream, error) {
		notifyStarted()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
			return recoveryStream(ctx, url), nil
		}
	})
	ctx, cancel := context.WithCancel(client.ctx)
	proxy := recoveryStream(grpcutil.BuildForwardContext(ctx, "old"), "backup")
	require.True(t, client.conCtxMgr.Store(ctx, cancel, "backup", proxy))
	option.SetEnableTSOFollowerProxy(true)
	<-option.EnableTSOFollowerProxyCh
	option.SetEnableTSOFollowerProxy(false)
	client.wg.Add(1)
	go client.connectionCtxsUpdater()
	waitForRecovery(t, started, time.Second)
	physical, _, err := recoveryRequest(t, client).waitTimeout(constants.RetryInterval / 2)
	require.NoError(t, err)
	require.Positive(t, physical)
	require.True(t, client.conCtxMgr.Exist("backup"), "the proxy must serve while direct setup is blocked")
	unblock()
	require.Eventually(t, func() bool { return client.conCtxMgr.Exist("old") }, time.Second, time.Millisecond)
	require.False(t, client.conCtxMgr.Exist("backup"))
	proxy.WaitForClosed()
}

func TestTSORecoveryRetryBudget(t *testing.T) {
	for _, code := range []codes.Code{codes.OK, codes.Canceled, codes.DeadlineExceeded} {
		t.Run(code.String(), func(t *testing.T) {
			var builds int
			option := opt.NewOption()
			option.EnableForwarding = true
			client, discovery := newRecoveryClient(t, option, func(ctx context.Context, url string) (*tsoStream, error) {
				if url == "old" {
					builds++
					if code != codes.OK {
						return nil, status.Error(code, "stream creation failed")
					}
				}
				return recoveryStream(ctx, url), nil
			})
			err := client.tryConnectToTSO(client.ctx, true)
			if code == codes.Canceled {
				require.Equal(t, code, status.Code(err))
				require.Zero(t, client.conCtxMgr.Size(), "active cancellation must not enable forwarding")
			} else {
				require.NoError(t, err)
				require.Equal(t, code != codes.OK, client.conCtxMgr.Exist("backup"))
				scheduled := discovery.scheduleCount.Load()
				require.NoError(t, client.tryConnectToTSO(client.ctx, true))
				require.Equal(t, scheduled, discovery.scheduleCount.Load())
			}
			want := constants.MaxRetryTimes
			if code == codes.OK {
				want = 1
				require.Zero(t, discovery.scheduleCount.Load())
			}
			require.Equal(t, want, builds)
		})
	}
}

func waitForRecovery(t *testing.T, ready <-chan struct{}, timeout time.Duration) {
	t.Helper()
	select {
	case <-ready:
	case <-time.After(timeout):
		t.Fatal("recovery did not reach the expected operation")
	}
}
