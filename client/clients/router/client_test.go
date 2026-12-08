// Copyright 2025 TiKV Project Authors.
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

package router

import (
	"context"
	"errors"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/routerpb"

	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/metrics"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/batch"
	cctx "github.com/tikv/pd/client/pkg/connectionctx"
	sd "github.com/tikv/pd/client/servicediscovery"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func newMockRegionResponse(id uint64) *pdpb.RegionResponse {
	return &pdpb.RegionResponse{
		Region:  &metapb.Region{Id: id, StartKey: make([]byte, 1)},
		Leader:  &metapb.Peer{Id: id},
		Buckets: &metapb.Buckets{},
	}
}

// newTestRequest builds a *Request directly for finisher tests, mirroring the
// invariants that the production newRequest guarantees: a non-nil options and a
// buffered done channel. Callers set key, prevKey, or id afterwards.
func newTestRequest(ctx context.Context, opts ...opt.GetRegionOption) *Request {
	req := &Request{
		requestCtx: ctx,
		done:       make(chan error, 1),
	}
	req.options.Apply(opts...)
	return req
}

func TestRequestFinisherNoDataRace(t *testing.T) {
	re := require.New(t)
	ctx := context.Background()

	// Create a mock QueryRegionResponse.
	resp := &pdpb.QueryRegionResponse{
		KeyIdMap:     []uint64{1, 2},
		PrevKeyIdMap: []uint64{1, 2},
		RegionsById: map[uint64]*pdpb.RegionResponse{
			1: newMockRegionResponse(1),
			2: newMockRegionResponse(2),
		},
	}

	// Build a batch of mock requests:
	// • Two requests with key set (will use KeyIdMap).
	// • Two requests with prevKey set (will use PrevKeyIdMap).
	// • Two requests with neither key nor prevKey (so the id branch is used).
	var requests []*Request

	// Requests that use `key`.
	for range 2 {
		req := newTestRequest(ctx)
		req.key = []byte("dummy-key")
		requests = append(requests, req)
	}

	// Requests that use `prevKey`.
	for range 2 {
		req := newTestRequest(ctx)
		req.prevKey = []byte("dummy-prev-key")
		requests = append(requests, req)
	}

	// Requests that use `id`.
	for _, id := range []uint64{1, 2} {
		req := newTestRequest(ctx)
		req.id = id
		requests = append(requests, req)
	}

	// Get the finisher function.
	finisher := requestFinisher(resp, nil)

	// Simulate finishing the batch – call the finisher for each request.
	for idx, req := range requests {
		finisher(idx, req, nil)
		re.NoError(<-req.done)
		// Modify the region key range in place.
		req.region.Meta.StartKey[0] += byte(idx + 1)
	}

	// Verify that each request got the correct cloned region.
	for idx, req := range requests {
		re.Equal([]byte{byte(idx + 1)}, req.region.Meta.StartKey)
	}
}

// TestRequestFinisherClearsUnrequestedBuckets verifies that buckets are only
// returned to requests that actually asked for them. `NeedBuckets` is a
// batch-wide flag in the QueryRegion request, so when any request in a batch
// sets it, the response carries buckets for every region in the batch. The
// finisher must drop those buckets for the requests that did not ask, matching
// the per-request semantics of the unary GetRegion path.
func TestRequestFinisherClearsUnrequestedBuckets(t *testing.T) {
	re := require.New(t)
	ctx := context.Background()

	// The response carries buckets for every region, simulating a batch where
	// at least one request set NeedBuckets.
	resp := &pdpb.QueryRegionResponse{
		RegionsById: map[uint64]*pdpb.RegionResponse{
			1: newMockRegionResponse(1),
			2: newMockRegionResponse(2),
		},
	}

	reqWithBuckets := newTestRequest(ctx, opt.WithBuckets())
	reqWithBuckets.id = 1
	reqWithoutBuckets := newTestRequest(ctx)
	reqWithoutBuckets.id = 2

	finisher := requestFinisher(resp, nil)
	finisher(0, reqWithBuckets, nil)
	re.NoError(<-reqWithBuckets.done)
	finisher(1, reqWithoutBuckets, nil)
	re.NoError(<-reqWithoutBuckets.done)

	// The request that asked for buckets keeps them.
	re.NotNil(reqWithBuckets.region.Buckets)
	// The request that did not ask for buckets must not receive them.
	re.Nil(reqWithoutBuckets.region.Buckets)
}

func TestRequestFinisherWithZeroRegionID(t *testing.T) {
	re := require.New(t)
	req := newTestRequest(context.Background())

	finisher := requestFinisher(&pdpb.QueryRegionResponse{}, nil)
	finisher(0, req, nil)

	re.NoError(<-req.done)
	re.Nil(req.region)
}

func TestBuildQueryRegionRequest(t *testing.T) {
	re := require.New(t)
	ctx := context.Background()
	keyReq := newTestRequest(ctx)
	keyReq.key = []byte{}
	prevKeyReq := newTestRequest(ctx, opt.WithBuckets())
	prevKeyReq.prevKey = []byte{}
	zeroIDReq := newTestRequest(ctx)
	zeroIDReq.id = 0
	maxIDReq := newTestRequest(ctx)
	maxIDReq.id = math.MaxUint64

	queryReq := buildQueryRegionRequest(42, []*Request{
		keyReq,
		prevKeyReq,
		zeroIDReq,
		maxIDReq,
	})

	re.Equal(uint64(42), queryReq.GetHeader().GetClusterId())
	re.Len(queryReq.GetKeys(), 1)
	re.NotNil(queryReq.GetKeys()[0])
	re.Empty(queryReq.GetKeys()[0])
	re.Len(queryReq.GetPrevKeys(), 1)
	re.NotNil(queryReq.GetPrevKeys()[0])
	re.Empty(queryReq.GetPrevKeys()[0])
	re.Equal([]uint64{0, math.MaxUint64}, queryReq.GetIds())
	re.True(queryReq.GetNeedBuckets())
}

type queryRegionTestStream struct {
	grpc.ClientStream
	response   *pdpb.QueryRegionResponse
	requests   []*pdpb.QueryRegionRequest
	beforeRecv func()
	sendErr    error
	recvErr    error
}

func (s *queryRegionTestStream) Send(req *pdpb.QueryRegionRequest) error {
	s.requests = append(s.requests, req)
	return s.sendErr
}

func (s *queryRegionTestStream) Recv() (*pdpb.QueryRegionResponse, error) {
	if s.beforeRecv != nil {
		s.beforeRecv()
	}
	return s.response, s.recvErr
}

const queryRegionTestLeaderURL = "leader"

func newQueryRegionTestClient(
	t *testing.T,
	requests []*Request,
) *Cli {
	t.Helper()
	controller := batch.NewController[*Request](len(requests), requestFinisher(nil, nil), nil)
	requestCh := make(chan *Request, len(requests))
	for _, req := range requests {
		requestCh <- req
	}
	require.NoError(t, controller.FetchPendingRequests(context.Background(), requestCh, nil, 0))

	client := &Cli{
		svcDiscovery:    sd.NewMockServiceDiscovery(nil, nil),
		batchController: controller,
	}
	return client
}

func TestProcessRequestsRetriesOnlyMissingRegions(t *testing.T) {
	re := require.New(t)
	ctx := context.Background()
	keyFound := newTestRequest(ctx)
	keyFound.key = []byte("key-found")
	idFound := newTestRequest(ctx)
	idFound.id = 3
	prevKeyFound := newTestRequest(ctx)
	prevKeyFound.prevKey = []byte("prev-key-found")
	keyMissing := newTestRequest(ctx)
	keyMissing.key = []byte("key-missing")
	idMissing := newTestRequest(ctx)
	idMissing.id = 4
	prevKeyMissing := newTestRequest(ctx)
	prevKeyMissing.prevKey = []byte("prev-key-missing")
	requests := []*Request{
		keyFound,
		idFound,
		prevKeyFound,
		keyMissing,
		idMissing,
		prevKeyMissing,
	}

	followerStream := &queryRegionTestStream{
		response: &pdpb.QueryRegionResponse{
			Header:       &pdpb.ResponseHeader{},
			KeyIdMap:     []uint64{1, 0},
			PrevKeyIdMap: []uint64{2, 0},
			RegionsById: map[uint64]*pdpb.RegionResponse{
				1: newMockRegionResponse(1),
				2: newMockRegionResponse(2),
				3: newMockRegionResponse(3),
				4: nil,
			},
		},
	}
	leaderStream := &queryRegionTestStream{
		response: &pdpb.QueryRegionResponse{
			Header:       &pdpb.ResponseHeader{},
			KeyIdMap:     []uint64{5},
			PrevKeyIdMap: []uint64{6},
			RegionsById: map[uint64]*pdpb.RegionResponse{
				4: newMockRegionResponse(4),
				5: newMockRegionResponse(5),
				6: newMockRegionResponse(6),
			},
		},
		beforeRecv: func() {
			re.Len(keyFound.done, 1)
			re.Len(idFound.done, 1)
			re.Len(prevKeyFound.done, 1)
			re.Empty(keyMissing.done)
			re.Empty(idMissing.done)
			re.Empty(prevKeyMissing.done)
		},
	}
	client := newQueryRegionTestClient(t, requests)

	retryRequests, err := client.processRequestsInner(
		followerStream.Send,
		followerStream.Recv,
		true,
		false,
	)
	re.NoError(err)

	re.Equal([]*Request{keyMissing, idMissing, prevKeyMissing}, retryRequests)

	retryCh := make(chan *Request, len(retryRequests))
	for _, req := range retryRequests {
		retryCh <- req
	}
	re.NoError(client.batchController.FetchPendingRequests(ctx, retryCh, nil, 0))
	retryRequests, err = client.processRequestsInner(
		leaderStream.Send,
		leaderStream.Recv,
		false,
		true,
	)
	re.NoError(err)
	re.Empty(retryRequests)
	re.Len(leaderStream.requests, 1)
	re.Equal([][]byte{keyMissing.key}, leaderStream.requests[0].GetKeys())
	re.Equal([][]byte{prevKeyMissing.prevKey}, leaderStream.requests[0].GetPrevKeys())
	re.Equal([]uint64{4}, leaderStream.requests[0].GetIds())

	for req, expectedID := range map[*Request]uint64{
		keyFound:       1,
		idFound:        3,
		prevKeyFound:   2,
		keyMissing:     5,
		idMissing:      4,
		prevKeyMissing: 6,
	} {
		re.NoError(<-req.done)
		re.Equal(expectedID, req.region.Meta.GetId())
	}
}

func TestProcessRequestsHeaderErrorRetryMatchesUnary(t *testing.T) {
	// Unary Region APIs use ServiceClient.NeedRetry only for the first
	// attempt: any follower header error retries, no leader header error does.
	// Even if discovery changes the selected role, a fallback is final.
	testCases := []struct {
		name               string
		isFollower         bool
		isLeaderRetryBatch bool
		wantRetry          bool
	}{
		{name: "PD leader"},
		{name: "follower", isFollower: true, wantRetry: true},
		{name: "leader fallback", isLeaderRetryBatch: true},
		{name: "fallback after role change", isFollower: true, isLeaderRetryBatch: true},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			for _, errorType := range []pdpb.ErrorType{
				pdpb.ErrorType_REGION_NOT_FOUND,
				pdpb.ErrorType_NOT_BOOTSTRAPPED,
				pdpb.ErrorType_UNKNOWN,
			} {
				t.Run(errorType.String(), func(t *testing.T) {
					re := require.New(t)
					headerErr := &pdpb.Error{Type: errorType}
					found := newTestRequest(context.Background())
					found.id = 1
					missing := newTestRequest(context.Background())
					missing.id = 2
					stream := &queryRegionTestStream{
						response: &pdpb.QueryRegionResponse{
							Header: &pdpb.ResponseHeader{Error: headerErr},
							RegionsById: map[uint64]*pdpb.RegionResponse{
								1: newMockRegionResponse(1),
							},
						},
					}
					client := newQueryRegionTestClient(t, []*Request{found, missing})

					retryRequests, err := client.processRequestsInner(
						stream.Send,
						stream.Recv,
						testCase.isFollower,
						testCase.isLeaderRetryBatch,
					)
					re.Len(stream.requests, 1)
					if testCase.wantRetry {
						re.NoError(err)
						re.Equal([]*Request{found, missing}, retryRequests)
						re.Empty(found.done)
						re.Empty(missing.done)
						return
					}
					re.EqualError(err, headerErr.String())
					re.Empty(retryRequests)
					// The dispatcher completes every request with the original error;
					// data in an error response must not be exposed as a successful hit.
					client.cancelCollectedRequests(err)
					for _, req := range []*Request{found, missing} {
						re.Len(req.done, 1)
						re.ErrorIs(<-req.done, err)
						re.Nil(req.region)
					}
				})
			}
		})
	}
}

func TestLeaderRetryBatchDoesNotRetryAgain(t *testing.T) {
	re := require.New(t)
	req := newTestRequest(context.Background())
	req.id = 1
	leaderStream := &queryRegionTestStream{
		response: &pdpb.QueryRegionResponse{Header: &pdpb.ResponseHeader{}},
	}
	client := newQueryRegionTestClient(t, []*Request{req})

	retryRequests, err := client.processRequestsInner(
		leaderStream.Send,
		leaderStream.Recv,
		false,
		true,
	)
	re.NoError(err)
	re.Empty(retryRequests)
	re.NoError(<-req.done)
	re.Nil(req.region)
	re.Len(leaderStream.requests, 1)
}

func TestDispatcherIsolatesLeaderRetryBatch(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())

	followerHit := newTestRequest(ctx, opt.WithAllowFollowerHandle())
	followerHit.id = 1
	followerMiss := newTestRequest(ctx, opt.WithAllowFollowerHandle())
	followerMiss.id = 2
	routerRequest := newTestRequest(ctx, opt.WithAllowRouterServiceHandle())
	routerRequest.id = 3

	leaderStreamErr := errors.New("leader stream failed")
	leaderStream := &queryRegionTestStream{
		sendErr: leaderStreamErr,
	}
	routerStream := &queryRegionTestStream{
		response: &pdpb.QueryRegionResponse{
			Header: &pdpb.ResponseHeader{},
			RegionsById: map[uint64]*pdpb.RegionResponse{
				3: newMockRegionResponse(3),
			},
		},
	}
	option := opt.NewOption()
	option.SetEnableFollowerHandle(true)
	client := &Cli{
		ctx:             ctx,
		cancel:          cancel,
		option:          option,
		svcDiscovery:    sd.NewMockServiceDiscovery(nil, nil),
		conCtxMgr:       newPDConnectionCtxManager(),
		msConCtxMgr:     cctx.NewManager[routerpb.Router_QueryRegionClient](),
		requestCh:       make(chan *Request, 3),
		batchController: batch.NewController[*Request](3, requestFinisher(nil, nil), nil),
	}
	client.leaderURL.Store(queryRegionTestLeaderURL)

	followerStream := &queryRegionTestStream{
		response: &pdpb.QueryRegionResponse{
			Header: &pdpb.ResponseHeader{},
			RegionsById: map[uint64]*pdpb.RegionResponse{
				1: newMockRegionResponse(1),
				2: nil,
			},
		},
		beforeRecv: func() {
			leaderCtx, leaderCancel := context.WithCancel(ctx)
			if !client.conCtxMgr.CleanAllAndStore(
				leaderCtx,
				leaderCancel,
				queryRegionTestLeaderURL,
				newPDStream(leaderStream),
			) {
				leaderCancel()
			}
			routerCtx, routerCancel := context.WithCancel(ctx)
			if !client.msConCtxMgr.Store(
				routerCtx,
				routerCancel,
				"router-service",
				routerStream,
			) {
				routerCancel()
			}
			// Queue a fresh Router Service request while the follower batch is in flight.
			client.requestCh <- routerRequest
		},
	}
	followerCtx, followerCancel := context.WithCancel(ctx)
	re.True(client.conCtxMgr.Store(
		followerCtx,
		followerCancel,
		"follower",
		newPDStream(followerStream),
	))

	client.requestCh <- followerHit
	client.requestCh <- followerMiss
	client.wg.Add(1)
	go client.dispatcher()
	t.Cleanup(func() {
		cancel()
		client.wg.Wait()
		client.conCtxMgr.ReleaseAll()
		client.msConCtxMgr.ReleaseAll()
	})

	waitRequest := func(name string, req *Request) error {
		t.Helper()
		select {
		case err := <-req.done:
			return err
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for %s", name)
			return nil
		}
	}
	re.NoError(waitRequest("follower hit", followerHit))
	re.Equal(uint64(1), followerHit.region.Meta.GetId())
	re.ErrorIs(waitRequest("leader retry", followerMiss), leaderStreamErr)
	re.Nil(followerMiss.region)
	re.NoError(waitRequest("queued router request", routerRequest))
	re.Equal(uint64(3), routerRequest.region.Meta.GetId())
	cancel()
	client.wg.Wait()

	re.Len(followerStream.requests, 1)
	re.Equal([]uint64{1, 2}, followerStream.requests[0].GetIds())
	re.Len(leaderStream.requests, 1)
	re.Equal([]uint64{2}, leaderStream.requests[0].GetIds())
	re.Len(routerStream.requests, 1)
	re.Equal([]uint64{3}, routerStream.requests[0].GetIds())
}

func TestProcessRequestsSendEOFStatusExtractionAndMetrics(t *testing.T) {
	sampleCount := func(re *require.Assertions, obs prometheus.Observer) uint64 {
		m := &dto.Metric{}
		re.NoError(obs.(prometheus.Metric).Write(m))
		return m.GetHistogram().GetSampleCount()
	}

	t.Run("unimplemented status after Send EOF skips failed metric", func(t *testing.T) {
		re := require.New(t)
		req := newTestRequest(context.Background())
		req.id = 1
		unimpErr := status.Error(codes.Unimplemented, "unknown method QueryRegion for service pdpb.PD")
		stream := &queryRegionTestStream{
			sendErr: io.EOF,
			recvErr: unimpErr,
		}
		client := newQueryRegionTestClient(t, []*Request{req})
		before := sampleCount(re, metrics.RequestFailedDurationQueryRegion)

		retryRequests, err := client.processRequestsInner(stream.Send, stream.Recv, false, false)
		re.ErrorIs(err, unimpErr)
		re.Empty(retryRequests)
		re.Equal(before, sampleCount(re, metrics.RequestFailedDurationQueryRegion))
	})

	t.Run("non-unimplemented status after Send EOF records failed metric", func(t *testing.T) {
		re := require.New(t)
		req := newTestRequest(context.Background())
		req.id = 1
		unavailErr := status.Error(codes.Unavailable, "transport closing")
		stream := &queryRegionTestStream{
			sendErr: io.EOF,
			recvErr: unavailErr,
		}
		client := newQueryRegionTestClient(t, []*Request{req})
		before := sampleCount(re, metrics.RequestFailedDurationQueryRegion)

		retryRequests, err := client.processRequestsInner(stream.Send, stream.Recv, false, false)
		re.ErrorIs(err, unavailErr)
		re.Empty(retryRequests)
		re.Equal(before+1, sampleCount(re, metrics.RequestFailedDurationQueryRegion))
	})

	t.Run("nil Recv error after Send EOF preserves io.EOF", func(t *testing.T) {
		re := require.New(t)
		req := newTestRequest(context.Background())
		req.id = 1
		stream := &queryRegionTestStream{
			sendErr:  io.EOF,
			response: &pdpb.QueryRegionResponse{Header: &pdpb.ResponseHeader{}},
		}
		client := newQueryRegionTestClient(t, []*Request{req})
		before := sampleCount(re, metrics.RequestFailedDurationQueryRegion)

		retryRequests, err := client.processRequestsInner(stream.Send, stream.Recv, false, false)
		re.ErrorIs(err, io.EOF)
		re.Empty(retryRequests)
		re.Equal(before+1, sampleCount(re, metrics.RequestFailedDurationQueryRegion))
	})
}

func TestDispatcherLeaderRetryDrainsWithoutReBlacklisting(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// 1. Deterministic interleaving: synthetic fast-drain from sendToPD followed by
	// concurrent clearUnsupported(leaderURL) before handleProcessRequestError must
	// not re-blacklist the recovered leader.
	req := newTestRequest(ctx)
	req.id = 9
	drainClient := newQueryRegionTestClient(t, []*Request{req})
	drainClient.ctx = ctx
	drainClient.conCtxMgr = newPDConnectionCtxManager()
	drainClient.msConCtxMgr = cctx.NewManager[routerpb.Router_QueryRegionClient]()
	drainClient.leaderURL.Store(queryRegionTestLeaderURL)
	re.True(drainClient.markUnsupported(queryRegionTestLeaderURL))
	re.False(drainClient.available())

	processFn, streamURL, retry := drainClient.sendToPD(ctx, true)
	re.False(retry)
	re.Empty(streamURL)

	// Simulate connectionDaemon probing and clearing unsupported state concurrently.
	re.True(drainClient.clearUnsupported(queryRegionTestLeaderURL))
	re.True(drainClient.available())

	_, err := processFn()
	re.True(errs.IsUnimplemented(err))
	re.True(drainClient.handleProcessRequestError(ctx, streamURL, false, err))
	re.True(drainClient.available())
	re.True(drainClient.supportsQueryRegion(queryRegionTestLeaderURL))
	re.True(errs.IsUnimplemented(<-req.done))

	// 2. Follower cache miss routed to leaderRetryCh immediately completes with
	// Unimplemented when the leader is marked unsupported, without waiting for timeout.
	option := opt.NewOption()
	option.Timeout = 3 * time.Second
	option.SetEnableFollowerHandle(true)
	client := &Cli{
		ctx:             ctx,
		cancel:          cancel,
		option:          option,
		svcDiscovery:    sd.NewMockServiceDiscovery(nil, nil),
		conCtxMgr:       newPDConnectionCtxManager(),
		msConCtxMgr:     cctx.NewManager[routerpb.Router_QueryRegionClient](),
		requestCh:       make(chan *Request, 2),
		batchController: batch.NewController[*Request](2, requestFinisher(nil, nil), nil),
	}
	client.leaderURL.Store(queryRegionTestLeaderURL)

	followerHit := newTestRequest(ctx, opt.WithAllowFollowerHandle())
	followerHit.id = 1
	followerMiss := newTestRequest(ctx, opt.WithAllowFollowerHandle())
	followerMiss.id = 2

	followerStream := &queryRegionTestStream{
		response: &pdpb.QueryRegionResponse{
			Header: &pdpb.ResponseHeader{},
			RegionsById: map[uint64]*pdpb.RegionResponse{
				1: newMockRegionResponse(1),
				2: nil,
			},
		},
		beforeRecv: func() {
			re.True(client.markUnsupported(queryRegionTestLeaderURL))
		},
	}
	followerCtx, followerCancel := context.WithCancel(ctx)
	re.True(client.conCtxMgr.Store(followerCtx, followerCancel, "follower", newPDStream(followerStream)))

	client.requestCh <- followerHit
	client.requestCh <- followerMiss
	client.wg.Add(1)
	go client.dispatcher()
	t.Cleanup(func() {
		cancel()
		client.wg.Wait()
		client.conCtxMgr.ReleaseAll()
	})

	start := time.Now()
	select {
	case doneErr := <-followerHit.done:
		re.NoError(doneErr)
		re.Equal(uint64(1), followerHit.region.Meta.GetId())
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for follower cache hit")
	}
	select {
	case doneErr := <-followerMiss.done:
		re.True(errs.IsUnimplemented(doneErr))
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for leaderRetryCh unsupported drain")
	}
	re.Less(time.Since(start), 500*time.Millisecond)
}

type probeTestServiceDiscovery struct {
	sd.ServiceDiscovery
	urls            []string
	clientConns     sync.Map
	probeCount      atomic.Int32
	connLookupCount atomic.Int32
}

func (*probeTestServiceDiscovery) GetServingURL() string {
	return queryRegionTestLeaderURL
}

func (d *probeTestServiceDiscovery) GetAllServiceClients() []sd.ServiceClient {
	d.probeCount.Add(1)
	if len(d.urls) == 0 {
		return nil
	}
	mock := sd.NewMockServiceDiscovery(d.urls, nil)
	_ = mock.Init()
	return mock.GetAllServiceClients()
}

func (d *probeTestServiceDiscovery) GetClientConns() *sync.Map {
	d.connLookupCount.Add(1)
	return &d.clientConns
}

func TestProbeUnsupportedPDGCRetiredMemberWithRetainedConn(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	const retiredFollowerURL = "http://127.0.0.1:23799"

	discovery := &probeTestServiceDiscovery{
		ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
	}
	option := opt.NewOption()
	option.Timeout = 50 * time.Millisecond
	client := &Cli{
		ctx:          ctx,
		option:       option,
		svcDiscovery: discovery,
		conCtxMgr:    newPDConnectionCtxManager(),
	}
	client.leaderURL.Store(queryRegionTestLeaderURL)

	// 1. Unknown active membership (len(activeURLs) == 0) must not prematurely GC entries.
	re.True(client.markUnsupported(retiredFollowerURL))
	client.probeUnsupportedPD(ctx)
	re.False(client.supportsQueryRegion(retiredFollowerURL))

	// 2. Current leaderURL must never be GC'd even if temporarily absent from activeURLs.
	discovery.urls = []string{"http://127.0.0.1:23791"}
	re.True(client.markUnsupported(queryRegionTestLeaderURL))
	client.probeUnsupportedPD(ctx)
	re.False(client.supportsQueryRegion(queryRegionTestLeaderURL))
	re.True(client.clearUnsupported(queryRegionTestLeaderURL))

	// 3. Retired member removed from active membership while its gRPC connection remains
	// cached in clientConns (serviceDiscovery.updateFollowers behavior) must be GC'd so
	// unsupportedPDURLs drains back to nil.
	retiredConn, err := grpc.NewClient(
		"passthrough:///retired-follower",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	re.NoError(err)
	t.Cleanup(func() {
		_ = retiredConn.Close()
	})
	discovery.clientConns.Store(retiredFollowerURL, retiredConn)
	discovery.urls = []string{queryRegionTestLeaderURL}

	re.True(client.markUnsupported(retiredFollowerURL))
	re.NotNil(client.unsupportedPDURLs.Load())

	client.probeUnsupportedPD(ctx)
	re.True(client.supportsQueryRegion(retiredFollowerURL))
	re.Nil(client.unsupportedPDURLs.Load())

	// 4. With follower handle enabled, updateConnection must not re-enroll the retired
	// follower from the retained clientConns entry and must evict any stale stream for it.
	option.SetEnableFollowerHandle(true)
	staleCtx, staleCancel := context.WithCancel(ctx)
	re.True(client.conCtxMgr.Store(staleCtx, staleCancel, retiredFollowerURL, newPDStream(&queryRegionTestStream{})))
	client.updateConnection(ctx)
	re.False(client.conCtxMgr.Exist(retiredFollowerURL))
	re.ErrorIs(staleCtx.Err(), context.Canceled)
}

func TestConnectionDaemonProbeBackoffAndArming(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		discovery := &probeTestServiceDiscovery{
			ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
			urls:             []string{queryRegionTestLeaderURL},
		}
		client := NewClient(ctx, discovery, nil, opt.NewOption())
		defer func() {
			client.Close()
			cancel()
			synctest.Wait()
		}()

		// 1. Startup performs initial connection setup without running probeUnsupportedPD.
		synctest.Wait()
		re.Zero(discovery.probeCount.Load())
		re.Equal(int32(1), discovery.connLookupCount.Load())

		// 2. Recording a newly unsupported URL arms the 3s timer without firing an immediate t=0 probe.
		re.True(client.markUnsupported(queryRegionTestLeaderURL))
		synctest.Wait()
		re.Zero(discovery.probeCount.Load())

		time.Sleep(defaultRouterProbeInterval - time.Nanosecond)
		synctest.Wait()
		re.Zero(discovery.probeCount.Load())
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		re.Equal(int32(1), discovery.probeCount.Load())

		// 3. Subsequent ticks double 6s -> 12s -> 24s -> 48s -> 60s and remain capped at 60s.
		expectedIntervals := []time.Duration{
			6 * time.Second,
			12 * time.Second,
			24 * time.Second,
			48 * time.Second,
			sd.MemberUpdateInterval,
			sd.MemberUpdateInterval,
		}
		expectedProbes := int32(1)
		for _, interval := range expectedIntervals {
			time.Sleep(interval - time.Nanosecond)
			synctest.Wait()
			re.Equal(expectedProbes, discovery.probeCount.Load())
			time.Sleep(time.Nanosecond)
			synctest.Wait()
			expectedProbes++
			re.Equal(expectedProbes, discovery.probeCount.Load())
		}

		// 4. Leader/member change triggers an immediate pass and resets backoff from 60s back to 3s.
		client.scheduleUpdateConnection()
		synctest.Wait()
		expectedProbes++
		re.Equal(expectedProbes, discovery.probeCount.Load())

		time.Sleep(defaultRouterProbeInterval - time.Nanosecond)
		synctest.Wait()
		re.Equal(expectedProbes, discovery.probeCount.Load())
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		expectedProbes++
		re.Equal(expectedProbes, discovery.probeCount.Load())

		// 5. Once unsupportedPDURLs drains to nil, the next tick resets connectionDaemon back
		// to the quiet 60s MemberUpdateInterval.
		re.True(client.clearUnsupported(queryRegionTestLeaderURL))
		time.Sleep(6 * time.Second)
		synctest.Wait()
		re.Equal(expectedProbes, discovery.probeCount.Load())
		lookupsAfterRecovery := discovery.connLookupCount.Load()

		time.Sleep(sd.MemberUpdateInterval - time.Nanosecond)
		synctest.Wait()
		re.Equal(lookupsAfterRecovery, discovery.connLookupCount.Load())
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		re.Equal(lookupsAfterRecovery+1, discovery.connLookupCount.Load())
		re.Equal(expectedProbes, discovery.probeCount.Load())
	})
}

type contextBoundTestStream struct {
	grpc.ClientStream
	ctx      context.Context
	response *pdpb.QueryRegionResponse
}

func (s *contextBoundTestStream) Send(*pdpb.QueryRegionRequest) error {
	if err := s.ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	return nil
}

func (s *contextBoundTestStream) Recv() (*pdpb.QueryRegionResponse, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return s.response, nil
}

func TestStaleUnsupportedCleanupAndRapidFlapFallback(t *testing.T) {
	t.Run("stale unsupported cleanup preserves newly switched leader stream", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		req := newTestRequest(ctx)
		req.id = 1

		c := newQueryRegionTestClient(t, []*Request{req})
		c.ctx = ctx
		c.option = opt.NewOption()
		c.conCtxMgr = newPDConnectionCtxManager()
		c.msConCtxMgr = cctx.NewManager[routerpb.Router_QueryRegionClient]()
		c.leaderURL.Store("old")
		re.True(c.markUnsupported("old"))
		re.False(c.available())

		// Discovery switches to a supported leader and registers/selects its stream
		// before an earlier updateConnection pass runs releaseUnsupportedStreams.
		c.leaderURL.Store("new")
		streamCtx, streamCancel := context.WithCancel(ctx)
		stream := &contextBoundTestStream{
			ctx: streamCtx,
			response: &pdpb.QueryRegionResponse{
				Header:      &pdpb.ResponseHeader{},
				RegionsById: map[uint64]*pdpb.RegionResponse{1: newMockRegionResponse(1)},
			},
		}
		re.True(c.conCtxMgr.Store(streamCtx, streamCancel, "new", newPDStream(stream)))
		t.Cleanup(c.conCtxMgr.ReleaseAll)

		process, url, retry := c.sendToPD(ctx, false)
		re.False(retry)
		re.Equal("new", url)
		re.NotNil(process)

		// Resumed stale cleanup must not cancel the newly switched supported leader stream.
		c.releaseUnsupportedStreams()
		re.True(c.conCtxMgr.Exist("new"))
		re.NoError(streamCtx.Err())

		retryReqs, err := process()
		re.NoError(err)
		re.Empty(retryReqs)
		re.NoError(<-req.done)
		re.Equal(uint64(1), req.region.Meta.GetId())
	})

	t.Run("rapid leader flap B to A to B preserves compatibility fallback cause", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		req := newTestRequest(ctx)
		req.id = 1

		c := newQueryRegionTestClient(t, []*Request{req})
		c.ctx = ctx
		c.option = opt.NewOption()
		c.conCtxMgr = newPDConnectionCtxManager()
		c.msConCtxMgr = cctx.NewManager[routerpb.Router_QueryRegionClient]()
		c.leaderURL.Store("new")
		re.True(c.markUnsupported("old"))

		streamCtx, streamCancel := context.WithCancel(ctx)
		pdStr := newPDStream(&contextBoundTestStream{ctx: streamCtx})
		re.True(c.conCtxMgr.Store(streamCtx, streamCancel, "new", pdStr))

		process, url, retry := c.sendToPD(ctx, false)
		re.False(retry)
		re.Equal("new", url)

		// Leader switches to unsupported "old", evicting "new"'s stream for compatibility,
		// and switches back to "new" before the batch observes the canceled stream error.
		c.leaderURL.Store("old")
		c.releaseUnsupportedStreams()
		c.leaderURL.Store("new")
		re.True(c.available())
		re.Equal(streamEvictCompat, pdStr.getEvictReason())

		_, err := process()
		re.True(errs.IsUnimplemented(err))
		re.True(c.handleProcessRequestError(ctx, url, false, err))
		re.True(errs.IsUnimplemented(<-req.done))
		re.True(c.supportsQueryRegion("new"))
	})

	t.Run("ordinary release preserves cancellation error even if leader becomes unsupported", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		req := newTestRequest(ctx, opt.WithAllowFollowerHandle())
		req.id = 1

		c := newQueryRegionTestClient(t, []*Request{req})
		c.ctx = ctx
		c.option = opt.NewOption()
		c.option.SetEnableFollowerHandle(true)
		c.conCtxMgr = newPDConnectionCtxManager()
		c.msConCtxMgr = cctx.NewManager[routerpb.Router_QueryRegionClient]()
		c.leaderURL.Store("leader")

		streamCtx, streamCancel := context.WithCancel(ctx)
		pdStr := newPDStream(&contextBoundTestStream{ctx: streamCtx})
		re.True(c.conCtxMgr.Store(streamCtx, streamCancel, "follower", pdStr))

		process, url, retry := c.sendToPD(ctx, false)
		re.False(retry)
		re.Equal("follower", url)

		// Even if the leader is marked unsupported concurrently, ordinary Release does
		// not set streamEvictCompat and preserves codes.Canceled.
		re.True(c.markUnsupported("leader"))
		c.conCtxMgr.Release("follower")
		re.Equal(streamEvictNone, pdStr.getEvictReason())
		_, err := process()
		re.Equal(codes.Canceled, status.Code(err))
		re.False(errs.IsUnimplemented(err))
	})
}

func TestRetiredSupportedFollowerInFlightBatchRetriesOnLeader(t *testing.T) {
	t.Run("retired follower eviction retries in-flight batch on leader without blacklisting", func(t *testing.T) {
		re := require.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		const retiredFollowerURL = "http://127.0.0.1:23792"
		discovery := &probeTestServiceDiscovery{
			ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
			urls:             []string{queryRegionTestLeaderURL},
		}
		retiredConn, err := grpc.NewClient(
			"passthrough:///retired-follower",
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		re.NoError(err)
		t.Cleanup(func() {
			_ = retiredConn.Close()
		})
		discovery.clientConns.Store(retiredFollowerURL, retiredConn)

		option := opt.NewOption()
		option.SetEnableFollowerHandle(true)

		client := &Cli{
			ctx:             ctx,
			cancel:          cancel,
			option:          option,
			svcDiscovery:    discovery,
			conCtxMgr:       newPDConnectionCtxManager(),
			msConCtxMgr:     cctx.NewManager[routerpb.Router_QueryRegionClient](),
			requestCh:       make(chan *Request, 2),
			batchController: batch.NewController[*Request](2, requestFinisher(nil, nil), nil),
		}
		client.leaderURL.Store(queryRegionTestLeaderURL)

		enteredRecv := make(chan struct{})
		followerCtx, followerCancel := context.WithCancel(ctx)
		followerStream := &queryRegionTestStream{
			beforeRecv: func() {
				close(enteredRecv)
				<-followerCtx.Done()
			},
			recvErr: status.Error(codes.Canceled, "context canceled"),
		}
		leaderCtx, leaderCancel := context.WithCancel(ctx)
		leaderStream := &queryRegionTestStream{
			response: &pdpb.QueryRegionResponse{
				Header:      &pdpb.ResponseHeader{},
				RegionsById: map[uint64]*pdpb.RegionResponse{7: newMockRegionResponse(7)},
			},
		}
		re.True(client.conCtxMgr.Store(followerCtx, followerCancel, retiredFollowerURL, newPDStream(followerStream)))

		req := newTestRequest(ctx, opt.WithAllowFollowerHandle())
		req.id = 7
		client.requestCh <- req

		client.wg.Add(1)
		go client.dispatcher()
		t.Cleanup(func() {
			cancel()
			client.wg.Wait()
			client.conCtxMgr.ReleaseAll()
		})

		select {
		case <-enteredRecv:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for follower stream Recv")
		}

		// Register the leader stream, then evict the retired follower stream while its
		// batch is in flight.
		re.True(client.conCtxMgr.Store(leaderCtx, leaderCancel, queryRegionTestLeaderURL, newPDStream(leaderStream)))
		client.updateConnection(ctx)

		select {
		case doneErr := <-req.done:
			re.NoError(doneErr)
			re.NotNil(req.region)
			re.Equal(uint64(7), req.region.Meta.GetId())
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for leader retry after retired follower eviction")
		}
		re.False(client.conCtxMgr.Exist(retiredFollowerURL))
		re.True(client.supportsQueryRegion(retiredFollowerURL))
		re.Nil(client.unsupportedPDURLs.Load())
	})

	t.Run("promoted leader absent from stale membership snapshot is never evicted", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		const promotedLeaderURL = "http://127.0.0.1:23793"
		discovery := &probeTestServiceDiscovery{
			ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
			// Simulate stale GetAllServiceClients() that does not yet include promotedLeaderURL.
			urls: []string{queryRegionTestLeaderURL},
		}
		conn, err := grpc.NewClient(
			"passthrough:///promoted-leader",
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		re.NoError(err)
		t.Cleanup(func() {
			_ = conn.Close()
		})
		discovery.clientConns.Store(promotedLeaderURL, conn)

		option := opt.NewOption()
		option.SetEnableFollowerHandle(true)

		req := newTestRequest(ctx)
		req.id = 9
		c := newQueryRegionTestClient(t, []*Request{req})
		c.ctx = ctx
		c.option = option
		c.svcDiscovery = discovery
		c.conCtxMgr = newPDConnectionCtxManager()
		c.msConCtxMgr = cctx.NewManager[routerpb.Router_QueryRegionClient]()
		c.leaderURL.Store(promotedLeaderURL)

		streamCtx, streamCancel := context.WithCancel(ctx)
		stream := &contextBoundTestStream{
			ctx: streamCtx,
			response: &pdpb.QueryRegionResponse{
				Header:      &pdpb.ResponseHeader{},
				RegionsById: map[uint64]*pdpb.RegionResponse{9: newMockRegionResponse(9)},
			},
		}
		re.True(c.conCtxMgr.Store(streamCtx, streamCancel, promotedLeaderURL, newPDStream(stream)))
		t.Cleanup(c.conCtxMgr.ReleaseAll)

		c.updateConnection(ctx)
		re.True(c.conCtxMgr.Exist(promotedLeaderURL))
		re.NoError(streamCtx.Err())

		process, url, retry := c.sendToPD(ctx, false)
		re.False(retry)
		re.Equal(promotedLeaderURL, url)
		_, err = process()
		re.NoError(err)
		re.NoError(<-req.done)
		re.Equal(uint64(9), req.region.Meta.GetId())
	})
}

func TestRouterServiceEligibilityWhenPDLeaderUnsupported(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	client := &Cli{
		ctx:             ctx,
		cancel:          cancel,
		option:          opt.NewOption(),
		svcDiscovery:    sd.NewMockServiceDiscovery(nil, nil),
		conCtxMgr:       newPDConnectionCtxManager(),
		msConCtxMgr:     cctx.NewManager[routerpb.Router_QueryRegionClient](),
		reqPool:         &sync.Pool{New: func() any { return &Request{done: make(chan error, 1)} }},
		requestCh:       make(chan *Request, 8),
		batchController: batch.NewController[*Request](8, requestFinisher(nil, nil), nil),
	}
	client.leaderURL.Store(queryRegionTestLeaderURL)
	re.True(client.markUnsupported(queryRegionTestLeaderURL))
	re.False(client.available())

	// Without a Router Service stream, Router-Service-eligible lookups also fast-fail.
	_, err := client.GetRegionWithOp(ctx, []byte("b"), opt.GetRegionOp{AllowRouterServiceHandle: true})
	re.True(errs.IsUnimplemented(err))

	// Register a healthy Router Service stream.
	msCtx, msCancel := context.WithCancel(ctx)
	msStream := &queryRegionTestStream{
		response: &pdpb.QueryRegionResponse{
			Header:       &pdpb.ResponseHeader{},
			KeyIdMap:     []uint64{11},
			PrevKeyIdMap: []uint64{12},
			RegionsById: map[uint64]*pdpb.RegionResponse{
				11: newMockRegionResponse(11),
				12: newMockRegionResponse(12),
				13: newMockRegionResponse(13),
			},
		},
	}
	re.True(client.msConCtxMgr.Store(msCtx, msCancel, "http://127.0.0.1:23800", msStream))

	client.wg.Add(1)
	go client.dispatcher()
	t.Cleanup(func() {
		cancel()
		client.wg.Wait()
		client.msConCtxMgr.ReleaseAll()
		client.conCtxMgr.ReleaseAll()
	})

	// PD-only lookups still fast-fail without entering requestCh or touching msStream.
	_, err = client.GetRegionWithOp(ctx, []byte("b"), opt.GetRegionOp{})
	re.True(errs.IsUnimplemented(err))
	_, err = client.GetPrevRegionWithOp(ctx, []byte("b"), opt.GetRegionOp{})
	re.True(errs.IsUnimplemented(err))
	_, err = client.GetRegionByIDWithOp(ctx, 13, opt.GetRegionOp{})
	re.True(errs.IsUnimplemented(err))
	re.Empty(msStream.requests)

	// Router-Service-eligible lookups continue batching over the healthy msStream
	// through both *WithOp and the public Client interface methods.
	r, err := client.GetRegionWithOp(ctx, []byte("b"), opt.GetRegionOp{AllowRouterServiceHandle: true})
	re.NoError(err)
	re.Equal(uint64(11), r.Meta.GetId())

	r, err = client.GetPrevRegionWithOp(ctx, []byte("b"), opt.GetRegionOp{AllowRouterServiceHandle: true})
	re.NoError(err)
	re.Equal(uint64(12), r.Meta.GetId())

	r, err = client.GetRegionByIDWithOp(ctx, 13, opt.GetRegionOp{AllowRouterServiceHandle: true})
	re.NoError(err)
	re.Equal(uint64(13), r.Meta.GetId())

	r, err = client.GetRegion(ctx, []byte("b"), opt.WithAllowRouterServiceHandle())
	re.NoError(err)
	re.Equal(uint64(11), r.Meta.GetId())

	r, err = client.GetPrevRegion(ctx, []byte("b"), opt.WithAllowRouterServiceHandle())
	re.NoError(err)
	re.Equal(uint64(12), r.Meta.GetId())

	r, err = client.GetRegionByID(ctx, 13, opt.WithAllowRouterServiceHandle())
	re.NoError(err)
	re.Equal(uint64(13), r.Meta.GetId())
	re.Len(msStream.requests, 6)

	// An Unimplemented error on a Router Service stream releases that ms stream
	// without blacklisting PD URLs.
	unimpReq := newTestRequest(ctx, opt.WithAllowRouterServiceHandle())
	unimpReq.id = 14
	errClient := newQueryRegionTestClient(t, []*Request{unimpReq})
	errClient.ctx = ctx
	errClient.conCtxMgr = newPDConnectionCtxManager()
	errClient.msConCtxMgr = cctx.NewManager[routerpb.Router_QueryRegionClient]()
	msErrCtx, msErrCancel := context.WithCancel(ctx)
	re.True(errClient.msConCtxMgr.Store(msErrCtx, msErrCancel, "http://127.0.0.1:23801", &queryRegionTestStream{}))
	re.True(errClient.handleProcessRequestError(
		ctx,
		"http://127.0.0.1:23801",
		true,
		status.Error(codes.Unimplemented, "unknown method QueryRegion for service routerpb.Router"),
	))
	re.False(errClient.msConCtxMgr.Exist("http://127.0.0.1:23801"))
	re.Nil(errClient.unsupportedPDURLs.Load())
	re.True(errs.IsUnimplemented(<-unimpReq.done))
}

func TestTopologyEvictionSendSideAndRetryBounds(t *testing.T) {
	t.Run("send-side topology eviction retries live callers and drops expired callers", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		liveReq := newTestRequest(ctx)
		liveReq.id = 1
		expiredCtx, expiredCancel := context.WithCancel(ctx)
		expiredCancel()
		expiredReq := newTestRequest(expiredCtx)
		expiredReq.id = 2

		c := newQueryRegionTestClient(t, []*Request{liveReq, expiredReq})
		c.ctx = ctx
		c.option = opt.NewOption()
		c.conCtxMgr = newPDConnectionCtxManager()
		c.msConCtxMgr = cctx.NewManager[routerpb.Router_QueryRegionClient]()
		c.leaderURL.Store("leaderA")

		streamCtx, streamCancel := context.WithCancel(ctx)
		pdStr := newPDStream(&contextBoundTestStream{ctx: streamCtx})
		re.True(c.conCtxMgr.Store(streamCtx, streamCancel, "leaderA", pdStr))

		process, url, retry := c.sendToPD(ctx, false)
		re.False(retry)
		re.Equal("leaderA", url)

		// Topology eviction happens before Send runs.
		c.conCtxMgr.Evict(func(u string, _ *pdStream) bool { return u == "leaderA" })
		re.Equal(streamEvictTopology, pdStr.getEvictReason())

		retryReqs, err := process()
		re.NoError(err)
		re.Len(retryReqs, 1)
		re.Same(liveReq, retryReqs[0])
		re.ErrorIs(<-expiredReq.done, context.Canceled)
	})

	t.Run("forceLeader batch retries once on first topology eviction and stops on second", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		req := newTestRequest(ctx)
		req.id = 3
		c := newQueryRegionTestClient(t, []*Request{req})
		c.ctx = ctx
		c.option = opt.NewOption()
		c.conCtxMgr = newPDConnectionCtxManager()
		c.msConCtxMgr = cctx.NewManager[routerpb.Router_QueryRegionClient]()
		c.leaderURL.Store("leaderA")

		streamACtx, streamACancel := context.WithCancel(ctx)
		pdStrA := newPDStream(&contextBoundTestStream{ctx: streamACtx})
		re.True(c.conCtxMgr.Store(streamACtx, streamACancel, "leaderA", pdStrA))

		// First topology eviction on a forceLeader batch (e.g. after a follower miss)
		// consumes the 1-hop topology retry budget instead of failing immediately.
		process, url, retry := c.sendToPD(ctx, true)
		re.False(retry)
		re.Equal("leaderA", url)

		c.conCtxMgr.Evict(func(u string, _ *pdStream) bool { return u == "leaderA" })
		retryReqs, err := process()
		re.NoError(err)
		re.Len(retryReqs, 1)
		re.Same(req, retryReqs[0])
		re.True(req.topologyRetried)

		// Second topology eviction on the same request does not retry again and
		// finishes the caller with codes.Canceled.
		c2 := newQueryRegionTestClient(t, retryReqs)
		c2.ctx = ctx
		c2.option = opt.NewOption()
		c2.conCtxMgr = newPDConnectionCtxManager()
		c2.msConCtxMgr = cctx.NewManager[routerpb.Router_QueryRegionClient]()
		c2.leaderURL.Store("leaderB")

		streamBCtx, streamBCancel := context.WithCancel(ctx)
		pdStrB := newPDStream(&contextBoundTestStream{ctx: streamBCtx})
		re.True(c2.conCtxMgr.Store(streamBCtx, streamBCancel, "leaderB", pdStrB))

		process2, url2, retry2 := c2.sendToPD(ctx, true)
		re.False(retry2)
		re.Equal("leaderB", url2)

		c2.conCtxMgr.Evict(func(u string, _ *pdStream) bool { return u == "leaderB" })
		retryReqs2, err2 := process2()
		re.NoError(err2)
		re.Empty(retryReqs2)
		re.Equal(codes.Canceled, status.Code(<-req.done))
	})
}

type probeInterceptorStream struct {
	grpc.ClientStream
	clusterID uint64
	recvCount atomic.Int32
}

func (*probeInterceptorStream) SendMsg(any) error { return nil }

func (*probeInterceptorStream) CloseSend() error { return nil }

func (s *probeInterceptorStream) RecvMsg(m any) error {
	if s.recvCount.Add(1) == 1 {
		if resp, ok := m.(*pdpb.QueryRegionResponse); ok {
			resp.Header = &pdpb.ResponseHeader{ClusterId: s.clusterID}
		}
		return nil
	}
	return io.EOF
}

func TestProbeUnsupportedPDRechecksLeaderMidPassAndEnsureErrors(t *testing.T) {
	newInterceptorConn := func(
		t *testing.T,
		target string,
		onMembers func(*pdpb.GetMembersResponse) error,
		onStream func() (grpc.ClientStream, error),
	) *grpc.ClientConn {
		t.Helper()
		conn, err := grpc.NewClient(
			"passthrough:///"+target,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithUnaryInterceptor(func(_ context.Context, _ string, _, reply any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
				if resp, ok := reply.(*pdpb.GetMembersResponse); ok && onMembers != nil {
					return onMembers(resp)
				}
				return nil
			}),
			grpc.WithStreamInterceptor(func(_ context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ grpc.Streamer, _ ...grpc.CallOption) (grpc.ClientStream, error) {
				return onStream()
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}

	t.Run("mid-pass leader promotion stops probing remaining followers and probes new leader", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		const (
			initialLeader  = "http://127.0.0.1:24000"
			promotedLeader = "http://127.0.0.1:24001"
			follower1      = "http://127.0.0.1:24002"
			follower2      = "http://127.0.0.1:24003"
			follower3      = "http://127.0.0.1:24004"
		)

		discovery := &probeTestServiceDiscovery{
			ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
			urls:             []string{initialLeader, promotedLeader, follower1, follower2, follower3},
		}
		clusterID := discovery.GetClusterID()
		client := &Cli{
			ctx:          ctx,
			option:       opt.NewOption(),
			svcDiscovery: discovery,
			conCtxMgr:    newPDConnectionCtxManager(),
		}
		t.Cleanup(client.conCtxMgr.ReleaseAll)
		client.leaderURL.Store(initialLeader)

		var followerProbes atomic.Int32
		var promotedProbes atomic.Int32
		var switched sync.Once
		for _, fURL := range []string{follower1, follower2, follower3} {
			conn := newInterceptorConn(t, fURL, func(resp *pdpb.GetMembersResponse) error {
				followerProbes.Add(1)
				switched.Do(func() {
					client.markUnsupported(promotedLeader)
					client.leaderURL.Store(promotedLeader)
				})
				resp.Header = &pdpb.ResponseHeader{ClusterId: clusterID}
				return nil
			}, func() (grpc.ClientStream, error) {
				return nil, status.Error(codes.Unimplemented, "unsupported")
			})
			discovery.clientConns.Store(fURL, conn)
		}
		promotedConn := newInterceptorConn(t, promotedLeader, func(resp *pdpb.GetMembersResponse) error {
			promotedProbes.Add(1)
			resp.Header = &pdpb.ResponseHeader{ClusterId: clusterID}
			return nil
		}, func() (grpc.ClientStream, error) {
			return &probeInterceptorStream{clusterID: clusterID}, nil
		})
		discovery.clientConns.Store(promotedLeader, promotedConn)

		re.True(client.markUnsupported(follower1))
		re.True(client.markUnsupported(follower2))
		re.True(client.markUnsupported(follower3))

		recovered := client.probeUnsupportedPD(ctx)
		re.True(recovered)
		re.Equal(int32(1), followerProbes.Load())
		re.Equal(int32(1), promotedProbes.Load())
		re.True(client.supportsQueryRegion(promotedLeader))
		re.True(client.conCtxMgr.Exist(promotedLeader))
	})

	t.Run("ensurePDStream handles synchronous creation errors and Unimplemented", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		discovery := &probeTestServiceDiscovery{
			ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
			urls:             []string{queryRegionTestLeaderURL},
		}
		client := &Cli{
			ctx:          ctx,
			option:       opt.NewOption(),
			svcDiscovery: discovery,
			conCtxMgr:    newPDConnectionCtxManager(),
		}
		t.Cleanup(client.conCtxMgr.ReleaseAll)
		client.leaderURL.Store(queryRegionTestLeaderURL)

		unavailConn := newInterceptorConn(t, "unavail", nil, func() (grpc.ClientStream, error) {
			return nil, status.Error(codes.Unavailable, "dial failed")
		})
		client.ensurePDStream(ctx, queryRegionTestLeaderURL, unavailConn, true)
		client.ensurePDStream(ctx, "http://127.0.0.1:24010", unavailConn, false)
		re.True(client.available())
		re.False(client.conCtxMgr.Exist(queryRegionTestLeaderURL))

		unimpConn := newInterceptorConn(t, "unimp", nil, func() (grpc.ClientStream, error) {
			return nil, status.Error(codes.Unimplemented, "unknown method QueryRegion")
		})
		client.ensurePDStream(ctx, queryRegionTestLeaderURL, unimpConn, true)
		re.False(client.available())
		re.False(client.supportsQueryRegion(queryRegionTestLeaderURL))

		// Post-Store recheck evicts a stream if the URL was marked unsupported concurrently
		// while QueryRegion stream creation was in flight.
		re.True(client.clearUnsupported(queryRegionTestLeaderURL))
		raceConn := newInterceptorConn(t, "race", nil, func() (grpc.ClientStream, error) {
			client.markUnsupported(queryRegionTestLeaderURL)
			return &probeInterceptorStream{}, nil
		})
		client.ensurePDStream(ctx, queryRegionTestLeaderURL, raceConn, true)
		re.False(client.conCtxMgr.Exist(queryRegionTestLeaderURL))
		re.False(client.available())
	})

	t.Run("concurrent updateConnection does not evict newly added follower using older snapshot", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		const (
			leaderURL       = "http://127.0.0.1:24100"
			followerBURL    = "http://127.0.0.1:24101"
			followerCURL    = "http://127.0.0.1:24102"
			retiredFollower = "http://127.0.0.1:24103"
		)

		discovery := &probeTestServiceDiscovery{
			ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
			urls:             []string{leaderURL, followerBURL},
		}
		option := opt.NewOption()
		option.SetEnableFollowerHandle(true)
		client := &Cli{
			ctx:          ctx,
			option:       option,
			svcDiscovery: discovery,
			conCtxMgr:    newPDConnectionCtxManager(),
		}
		t.Cleanup(client.conCtxMgr.ReleaseAll)
		client.leaderURL.Store(leaderURL)

		leaderConn := newInterceptorConn(t, "leader", nil, func() (grpc.ClientStream, error) {
			return &probeInterceptorStream{}, nil
		})
		followerCConn := newInterceptorConn(t, "followerC", nil, func() (grpc.ClientStream, error) {
			return &probeInterceptorStream{}, nil
		})
		var nested atomic.Bool
		followerBConn := newInterceptorConn(t, "followerB", nil, func() (grpc.ClientStream, error) {
			if nested.CompareAndSwap(false, true) {
				// Discovery adds followerC and a second refresh registers its stream
				// before the first updateConnection reaches Evict.
				discovery.urls = []string{leaderURL, followerBURL, followerCURL}
				discovery.clientConns.Store(followerCURL, followerCConn)
				client.updateConnection(ctx)
			}
			return &probeInterceptorStream{}, nil
		})
		discovery.clientConns.Store(leaderURL, leaderConn)
		discovery.clientConns.Store(followerBURL, followerBConn)

		retiredCtx, retiredCancel := context.WithCancel(ctx)
		re.True(client.conCtxMgr.Store(retiredCtx, retiredCancel, retiredFollower, newPDStream(&queryRegionTestStream{})))

		client.updateConnection(ctx)
		re.True(client.conCtxMgr.Exist(leaderURL))
		re.True(client.conCtxMgr.Exist(followerBURL))
		re.True(client.conCtxMgr.Exist(followerCURL))
		re.NoError(client.conCtxMgr.GetConnectionCtx(followerCURL).Ctx.Err())
		re.False(client.conCtxMgr.Exist(retiredFollower))
		re.ErrorIs(retiredCtx.Err(), context.Canceled)
	})
}
