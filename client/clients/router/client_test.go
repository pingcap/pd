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
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/failpoint"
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
// invariants that the production newRequest guarantees: pre-applied options and a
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
		conCtxMgr:       cctx.NewManager[pdpb.PD_QueryRegionClient](),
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
				leaderStream,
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
		followerStream,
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

func TestUnsupportedCooldownLifecycleAndPruning(t *testing.T) {
	re := require.New(t)
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/router/fastUnsupportedCooldown", "return(true)"))
	t.Cleanup(func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/router/fastUnsupportedCooldown"))
	})

	client := &Cli{}
	client.leaderURL.Store("leaderA")

	// Empty URL is a no-op.
	re.True(client.supportsQueryRegion(""))
	re.False(client.markUnsupported(""))
	re.False(client.clearUnsupported(""))

	// First mark returns true (logs once); renewing while still recorded returns false.
	re.True(client.markUnsupported("leaderA"))
	re.False(client.available())
	re.False(client.supportsQueryRegion("leaderA"))
	re.False(client.markUnsupported("leaderA"))

	// Record a retired follower too; wait past 2*cooldown (100ms) so stale entries become prunable.
	re.True(client.markUnsupported("retiredFollower"))
	re.Eventually(func() bool {
		return client.supportsQueryRegion("leaderA") && client.supportsQueryRegion("retiredFollower")
	}, time.Second, 10*time.Millisecond)
	time.Sleep(110 * time.Millisecond)

	// Clearing leaderA prunes retiredFollower as well and resets unsupportedPDURLs back to nil.
	re.True(client.clearUnsupported("leaderA"))
	re.Nil(client.unsupportedPDURLs.Load())
	re.False(client.clearUnsupported("leaderA"))

	// Clearing an unrecorded URL still prunes expired stale entries back to nil.
	re.True(client.markUnsupported("staleFollower"))
	time.Sleep(160 * time.Millisecond)
	re.False(client.clearUnsupported("leaderA"))
	re.Nil(client.unsupportedPDURLs.Load())
}

func TestDispatcherCooldownDrainAndRouterServiceEligibility(t *testing.T) {
	t.Run("leaderRetryCh drains with Unimplemented without re-marking recovered leader", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		req := newTestRequest(ctx)
		req.id = 9
		client := newQueryRegionTestClient(t, []*Request{req})
		client.ctx = ctx
		client.conCtxMgr = cctx.NewManager[pdpb.PD_QueryRegionClient]()
		client.msConCtxMgr = cctx.NewManager[routerpb.Router_QueryRegionClient]()
		client.leaderURL.Store(queryRegionTestLeaderURL)
		re.True(client.markUnsupported(queryRegionTestLeaderURL))
		re.False(client.available())

		processFn, cancelStream, streamURL, retry := client.sendToPD(ctx, true)
		re.False(retry)
		re.Nil(cancelStream)
		re.Empty(streamURL)

		re.True(client.clearUnsupported(queryRegionTestLeaderURL))
		re.True(client.available())

		_, err := processFn()
		re.True(errs.IsUnimplemented(err))
		re.True(client.handleProcessRequestError(ctx, streamURL, false, err))
		re.True(client.available())
		re.True(errs.IsUnimplemented(<-req.done))
	})

	t.Run("healthy Router Service stream stays eligible while PD leader is in cooldown", func(t *testing.T) {
		re := require.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		client := &Cli{
			ctx:             ctx,
			cancel:          cancel,
			option:          opt.NewOption(),
			svcDiscovery:    sd.NewMockServiceDiscovery(nil, nil),
			conCtxMgr:       cctx.NewManager[pdpb.PD_QueryRegionClient](),
			msConCtxMgr:     cctx.NewManager[routerpb.Router_QueryRegionClient](),
			reqPool:         &sync.Pool{New: func() any { return &Request{done: make(chan error, 1)} }},
			requestCh:       make(chan *Request, 8),
			batchController: batch.NewController[*Request](8, requestFinisher(nil, nil), nil),
		}
		client.leaderURL.Store(queryRegionTestLeaderURL)
		re.True(client.markUnsupported(queryRegionTestLeaderURL))

		_, err := client.GetRegionWithOp(ctx, []byte("b"), opt.GetRegionOp{AllowRouterServiceHandle: true})
		re.True(errs.IsUnimplemented(err))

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

		// PD-only calls still fast-fail without touching msStream.
		_, err = client.GetRegionWithOp(ctx, []byte("b"), opt.GetRegionOp{})
		re.True(errs.IsUnimplemented(err))
		_, err = client.GetPrevRegionWithOp(ctx, []byte("b"), opt.GetRegionOp{})
		re.True(errs.IsUnimplemented(err))
		_, err = client.GetRegionByIDWithOp(ctx, 13, opt.GetRegionOp{})
		re.True(errs.IsUnimplemented(err))
		re.Empty(msStream.requests)

		// Router-Service-eligible calls route over msStream via both *WithOp and public methods.
		r, err := client.GetRegion(ctx, []byte("b"), opt.WithAllowRouterServiceHandle())
		re.NoError(err)
		re.Equal(uint64(11), r.Meta.GetId())
		r, err = client.GetPrevRegion(ctx, []byte("b"), opt.WithAllowRouterServiceHandle())
		re.NoError(err)
		re.Equal(uint64(12), r.Meta.GetId())
		r, err = client.GetRegionByID(ctx, 13, opt.WithAllowRouterServiceHandle())
		re.NoError(err)
		re.Equal(uint64(13), r.Meta.GetId())
		re.Len(msStream.requests, 3)

		// Unimplemented on msStream releases only msConCtxMgr without marking PD URLs.
		unimpReq := newTestRequest(ctx, opt.WithAllowRouterServiceHandle())
		unimpReq.id = 14
		errClient := newQueryRegionTestClient(t, []*Request{unimpReq})
		errClient.ctx = ctx
		errClient.conCtxMgr = cctx.NewManager[pdpb.PD_QueryRegionClient]()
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
	})
}

type mockClientConnsDiscovery struct {
	sd.ServiceDiscovery
	conns *sync.Map
}

func (m *mockClientConnsDiscovery) GetClientConns() *sync.Map { return m.conns }

func TestUpdateConnectionGCsNonLeaderStreamsDuringLeaderCooldown(t *testing.T) {
	t.Run("non-leader stream is canceled when leader rolls back to URL in cooldown", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		client := &Cli{
			ctx:       ctx,
			option:    opt.NewOption(),
			conCtxMgr: cctx.NewManager[pdpb.PD_QueryRegionClient](),
		}
		client.leaderURL.Store("http://legacy-b")
		re.True(client.markUnsupported("http://legacy-b"))

		streamCtx, streamCancel := context.WithCancel(ctx)
		re.True(client.conCtxMgr.Store(streamCtx, streamCancel, "http://upgraded-a", &queryRegionTestStream{}))

		client.updateConnection(ctx)
		re.False(client.conCtxMgr.Exist("http://upgraded-a"))
		re.ErrorIs(streamCtx.Err(), context.Canceled)
		re.False(client.conCtxMgr.Exist("http://legacy-b"))
	})

	t.Run("follower-handle mode keeps active supported streams when leader rolls back to cooldown URL", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		var conns sync.Map
		conns.Store("http://upgraded-a", &grpc.ClientConn{})
		conns.Store("http://legacy-b", &grpc.ClientConn{})
		conns.Store("http://legacy-follower", &grpc.ClientConn{})

		option := opt.NewOption()
		option.SetEnableFollowerHandle(true)
		client := &Cli{
			ctx:          ctx,
			option:       option,
			svcDiscovery: &mockClientConnsDiscovery{ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil), conns: &conns},
			conCtxMgr:    cctx.NewManager[pdpb.PD_QueryRegionClient](),
		}
		client.leaderURL.Store("http://legacy-b")
		re.True(client.markUnsupported("http://legacy-b"))
		re.True(client.markUnsupported("http://legacy-follower"))

		streamCtx, streamCancel := context.WithCancel(ctx)
		t.Cleanup(streamCancel)
		re.True(client.conCtxMgr.Store(streamCtx, streamCancel, "http://upgraded-a", &queryRegionTestStream{}))
		legacyFollowerCtx, legacyFollowerCancel := context.WithCancel(ctx)
		re.True(client.conCtxMgr.Store(legacyFollowerCtx, legacyFollowerCancel, "http://legacy-follower", &queryRegionTestStream{}))

		client.updateConnection(ctx)
		re.True(client.conCtxMgr.Exist("http://upgraded-a"))
		re.NoError(streamCtx.Err())
		re.False(client.conCtxMgr.Exist("http://legacy-follower"))
		re.ErrorIs(legacyFollowerCtx.Err(), context.Canceled)
		re.False(client.conCtxMgr.Exist("http://legacy-b"))
	})

	t.Run("sendToPD releases unsupported follower stream without dispatching", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		req := newTestRequest(ctx, opt.WithAllowFollowerHandle())
		req.id = 7
		client := newQueryRegionTestClient(t, []*Request{req})
		client.ctx = ctx
		client.option = opt.NewOption()
		client.option.SetEnableFollowerHandle(true)
		client.conCtxMgr = cctx.NewManager[pdpb.PD_QueryRegionClient]()
		client.leaderURL.Store(queryRegionTestLeaderURL)

		const followerURL = "follower"
		followerCtx, followerCancel := context.WithCancel(ctx)
		re.True(client.conCtxMgr.Store(followerCtx, followerCancel, followerURL, &queryRegionTestStream{}))
		re.True(client.markUnsupported(followerURL))

		processFn, cancelStream, streamURL, retry := client.sendToPD(ctx, false)
		re.True(retry)
		re.Nil(processFn)
		re.Nil(cancelStream)
		re.Empty(streamURL)
		re.False(client.conCtxMgr.Exist(followerURL))
		re.ErrorIs(followerCtx.Err(), context.Canceled)
	})
}

type countingDiscovery struct {
	sd.ServiceDiscovery
	conns        sync.Map
	getConnCalls atomic.Int32
}

func (*countingDiscovery) GetServingURL() string {
	return queryRegionTestLeaderURL
}

func (d *countingDiscovery) GetClientConns() *sync.Map {
	d.getConnCalls.Add(1)
	return &d.conns
}

func TestRouterRequestLifecycleAndBackoff(t *testing.T) {
	t.Run("enqueue respects caller timeout and client close without deadlock", func(t *testing.T) {
		re := require.New(t)
		clientCtx, clientCancel := context.WithCancel(t.Context())
		defer clientCancel()

		cli := &Cli{
			ctx:         clientCtx,
			cancel:      clientCancel,
			option:      opt.NewOption(),
			conCtxMgr:   cctx.NewManager[pdpb.PD_QueryRegionClient](),
			msConCtxMgr: cctx.NewManager[routerpb.Router_QueryRegionClient](),
			requestCh:   make(chan *Request, 1),
			reqPool: &sync.Pool{
				New: func() any {
					return &Request{done: make(chan error, 1)}
				},
			},
		}
		cli.leaderURL.Store(queryRegionTestLeaderURL)
		// Fill the queue so subsequent enqueues would block without select.
		cli.requestCh <- newTestRequest(context.Background())

		timeoutCtx, timeoutCancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
		defer timeoutCancel()
		_, err := cli.GetRegion(timeoutCtx, []byte("k1"))
		re.ErrorIs(err, context.DeadlineExceeded)
		_, err = cli.GetPrevRegion(timeoutCtx, []byte("k1"))
		re.ErrorIs(err, context.DeadlineExceeded)
		_, err = cli.GetRegionByID(timeoutCtx, 1)
		re.ErrorIs(err, context.DeadlineExceeded)

		// Closing the router client unblocks a caller waiting to enqueue with ErrClientClosed.
		doneCh := make(chan error, 1)
		go func() {
			_, callErr := cli.GetRegion(t.Context(), []byte("k2"))
			doneCh <- callErr
		}()
		time.Sleep(15 * time.Millisecond)
		clientCancel()
		select {
		case callErr := <-doneCh:
			re.ErrorIs(callErr, errs.ErrClientRouterClosed)
		case <-time.After(time.Second):
			t.Fatal("enqueue deadlocked after router client close")
		}
	})

	t.Run("key slice mutation after caller cancel has no data race", func(t *testing.T) {
		re := require.New(t)
		clientCtx, clientCancel := context.WithCancel(t.Context())
		defer clientCancel()

		cli := &Cli{
			ctx:         clientCtx,
			cancel:      clientCancel,
			option:      opt.NewOption(),
			conCtxMgr:   cctx.NewManager[pdpb.PD_QueryRegionClient](),
			msConCtxMgr: cctx.NewManager[routerpb.Router_QueryRegionClient](),
			requestCh:   make(chan *Request, 8),
			reqPool: &sync.Pool{
				New: func() any {
					return &Request{done: make(chan error, 1)}
				},
			},
		}
		cli.leaderURL.Store(queryRegionTestLeaderURL)

		key := []byte("mutable-key")
		prevKey := []byte("mutable-prev")
		reqCtx1, reqCancel1 := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer reqCancel1()
		_, err := cli.GetRegion(reqCtx1, key)
		re.ErrorIs(err, context.DeadlineExceeded)
		reqCtx2, reqCancel2 := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer reqCancel2()
		_, err = cli.GetPrevRegion(reqCtx2, prevKey)
		re.ErrorIs(err, context.DeadlineExceeded)

		req1 := <-cli.requestCh
		req2 := <-cli.requestCh
		var wg sync.WaitGroup
		wg.Go(func() {
			for range 100 {
				key[0]++
				prevKey[0]++
			}
		})
		wg.Go(func() {
			for range 100 {
				built := buildQueryRegionRequest(1, []*Request{req1, req2})
				re.Equal([]byte("mutable-key"), built.Keys[0])
				re.Equal([]byte("mutable-prev"), built.PrevKeys[0])
			}
		})
		wg.Wait()
	})

	t.Run("wedged stream times out, cancels stream, and releases connection", func(t *testing.T) {
		re := require.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		o := opt.NewOption()
		o.Timeout = 60 * time.Millisecond

		streamCtx, streamCancel := context.WithCancel(ctx)
		wedgedStream := &queryRegionTestStream{
			beforeRecv: func() {
				<-streamCtx.Done()
			},
			recvErr: status.Error(codes.Canceled, "stream timed out"),
		}

		cli := &Cli{
			ctx:             ctx,
			cancel:          cancel,
			option:          o,
			svcDiscovery:    sd.NewMockServiceDiscovery(nil, nil),
			conCtxMgr:       cctx.NewManager[pdpb.PD_QueryRegionClient](),
			msConCtxMgr:     cctx.NewManager[routerpb.Router_QueryRegionClient](),
			requestCh:       make(chan *Request, 8),
			batchController: batch.NewController[*Request](8, requestFinisher(nil, nil), nil),
			reqPool: &sync.Pool{
				New: func() any {
					return &Request{done: make(chan error, 1)}
				},
			},
		}
		cli.leaderURL.Store(queryRegionTestLeaderURL)
		re.True(cli.conCtxMgr.Store(streamCtx, streamCancel, queryRegionTestLeaderURL, wedgedStream))

		cli.wg.Add(1)
		go cli.dispatcher()
		t.Cleanup(func() {
			cancel()
			cli.wg.Wait()
			cli.conCtxMgr.ReleaseAll()
		})

		start := time.Now()
		_, err := cli.GetRegion(t.Context(), []byte("k-wedge"))
		re.ErrorIs(err, errs.ErrClientRouterConnectionTimeout)
		re.Less(time.Since(start), time.Second)
		re.ErrorIs(streamCtx.Err(), context.Canceled)
		re.Eventually(func() bool {
			return !cli.conCtxMgr.Exist(queryRegionTestLeaderURL)
		}, time.Second, 10*time.Millisecond)
	})

	t.Run("connection selection retries use bounded backoff instead of busy spinning", func(t *testing.T) {
		re := require.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		o := opt.NewOption()
		o.Timeout = 120 * time.Millisecond
		disc := &countingDiscovery{ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil)}

		cli := &Cli{
			ctx:             ctx,
			cancel:          cancel,
			option:          o,
			svcDiscovery:    disc,
			conCtxMgr:       cctx.NewManager[pdpb.PD_QueryRegionClient](),
			msConCtxMgr:     cctx.NewManager[routerpb.Router_QueryRegionClient](),
			requestCh:       make(chan *Request, 8),
			batchController: batch.NewController[*Request](8, requestFinisher(nil, nil), nil),
			reqPool: &sync.Pool{
				New: func() any {
					return &Request{done: make(chan error, 1)}
				},
			},
		}
		cli.leaderURL.Store(queryRegionTestLeaderURL)

		cli.wg.Add(1)
		go cli.dispatcher()
		t.Cleanup(func() {
			cancel()
			cli.wg.Wait()
		})

		_, err := cli.GetRegion(t.Context(), []byte("k-no-conn"))
		re.ErrorIs(err, errs.ErrClientRouterConnectionTimeout)
		// With 10ms->100ms exponential backoff over 120ms, retries stay well under 20.
		re.Less(disc.getConnCalls.Load(), int32(20))
	})

	t.Run("canceled requests are dropped before dispatch while active indices stay aligned", func(t *testing.T) {
		re := require.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		streamCtx, streamCancel := context.WithCancel(ctx)
		stream := &queryRegionTestStream{
			response: &pdpb.QueryRegionResponse{
				Header:   &pdpb.ResponseHeader{},
				KeyIdMap: []uint64{42},
				RegionsById: map[uint64]*pdpb.RegionResponse{
					42: newMockRegionResponse(42),
				},
			},
		}

		cli := &Cli{
			ctx:             ctx,
			cancel:          cancel,
			option:          opt.NewOption(),
			svcDiscovery:    sd.NewMockServiceDiscovery(nil, nil),
			conCtxMgr:       cctx.NewManager[pdpb.PD_QueryRegionClient](),
			msConCtxMgr:     cctx.NewManager[routerpb.Router_QueryRegionClient](),
			requestCh:       make(chan *Request, 8),
			batchController: batch.NewController[*Request](8, requestFinisher(nil, nil), nil),
		}
		cli.leaderURL.Store(queryRegionTestLeaderURL)
		re.True(cli.conCtxMgr.Store(streamCtx, streamCancel, queryRegionTestLeaderURL, stream))

		canceledCtx, cancelReq := context.WithCancel(t.Context())
		cancelReq()
		canceledKeyReq := newTestRequest(canceledCtx)
		canceledKeyReq.key = []byte("dropped-key")
		activeKeyReq := newTestRequest(t.Context())
		activeKeyReq.key = []byte("active-key")
		canceledIDReq := newTestRequest(canceledCtx)
		canceledIDReq.id = 99

		cli.requestCh <- canceledKeyReq
		cli.requestCh <- activeKeyReq
		cli.requestCh <- canceledIDReq

		cli.wg.Add(1)
		go cli.dispatcher()
		t.Cleanup(func() {
			cancel()
			cli.wg.Wait()
			cli.conCtxMgr.ReleaseAll()
		})

		re.ErrorIs(<-canceledKeyReq.done, context.Canceled)
		re.NoError(<-activeKeyReq.done)
		re.Equal(uint64(42), activeKeyReq.region.Meta.GetId())
		re.ErrorIs(<-canceledIDReq.done, context.Canceled)

		// Enqueue a batch where every request is already canceled; stream.Send must not be called.
		allCanceled := newTestRequest(canceledCtx)
		allCanceled.key = []byte("only-canceled")
		cli.requestCh <- allCanceled
		re.ErrorIs(<-allCanceled.done, context.Canceled)

		cancel()
		cli.wg.Wait()

		re.Len(stream.requests, 1)
		re.Equal([][]byte{[]byte("active-key")}, stream.requests[0].GetKeys())
		re.Empty(stream.requests[0].GetPrevKeys())
		re.Empty(stream.requests[0].GetIds())
	})
}
