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

package batch

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

const testMaxBatchSize = 20

func TestAdjustBestBatchSize(t *testing.T) {
	re := require.New(t)
	bc := NewController[int](testMaxBatchSize, nil, nil)
	re.Equal(defaultBestBatchSize, bc.bestBatchSize)
	bc.AdjustBestBatchSize()
	re.Equal(defaultBestBatchSize-1, bc.bestBatchSize)
	// Clear the collected requests.
	bc.FinishCollectedRequests(nil, nil)
	// Push 10 requests - do not increase the best batch size.
	for i := range 10 {
		bc.pushRequest(i)
	}
	bc.AdjustBestBatchSize()
	re.Equal(defaultBestBatchSize-1, bc.bestBatchSize)
	bc.FinishCollectedRequests(nil, nil)
	// Push 15 requests, increase the best batch size.
	for i := range 15 {
		bc.pushRequest(i)
	}
	bc.AdjustBestBatchSize()
	re.Equal(defaultBestBatchSize, bc.bestBatchSize)
	bc.FinishCollectedRequests(nil, nil)
}

type testRequest struct {
	idx int
	err error
}

func TestFinishCollectedRequests(t *testing.T) {
	re := require.New(t)
	bc := NewController[*testRequest](testMaxBatchSize, nil, nil)
	// Finish with zero request count.
	re.Zero(bc.collectedRequestCount)
	bc.FinishCollectedRequests(nil, nil)
	re.Zero(bc.collectedRequestCount)
	// Finish with non-zero request count.
	requests := make([]*testRequest, 10)
	for i := range 10 {
		requests[i] = &testRequest{}
		bc.pushRequest(requests[i])
	}
	re.Equal(10, bc.collectedRequestCount)
	bc.FinishCollectedRequests(nil, nil)
	re.Zero(bc.collectedRequestCount)
	// Finish with custom finisher.
	for i := range 10 {
		requests[i] = &testRequest{}
		bc.pushRequest(requests[i])
	}
	bc.FinishCollectedRequests(func(idx int, tr *testRequest, err error) {
		tr.idx = idx
		tr.err = err
	}, context.Canceled)
	re.Zero(bc.collectedRequestCount)
	for i := range 10 {
		re.Equal(i, requests[i].idx)
		re.Equal(context.Canceled, requests[i].err)
	}
}

func TestFetchPendingRequests(t *testing.T) {
	ctx := t.Context()

	re := require.New(t)
	bc := NewController[int](testMaxBatchSize, nil, nil)
	requestCh := make(chan int, testMaxBatchSize+1)
	// Fetch a nil `tokenCh`.
	requestCh <- 1
	re.NoError(bc.FetchPendingRequests(ctx, requestCh, nil, 0))
	re.Empty(requestCh)
	re.Equal(1, bc.collectedRequestCount)
	// Fetch a nil `tokenCh` with max batch size.
	for i := range testMaxBatchSize {
		requestCh <- i
	}
	re.NoError(bc.FetchPendingRequests(ctx, requestCh, nil, 0))
	re.Empty(requestCh)
	re.Equal(testMaxBatchSize, bc.collectedRequestCount)
	// Fetch a nil `tokenCh` with max batch size + 1.
	for i := range testMaxBatchSize + 1 {
		requestCh <- i
	}
	re.NoError(bc.FetchPendingRequests(ctx, requestCh, nil, 0))
	re.Len(requestCh, 1)
	re.Equal(testMaxBatchSize, bc.collectedRequestCount)
	// Drain the requestCh.
	<-requestCh
	// Fetch a non-nil `tokenCh`.
	tokenCh := make(chan struct{}, 1)
	requestCh <- 1
	tokenCh <- struct{}{}
	re.NoError(bc.FetchPendingRequests(ctx, requestCh, tokenCh, 0))
	re.Empty(requestCh)
	re.Equal(1, bc.collectedRequestCount)
	// Fetch a non-nil `tokenCh` with max batch size.
	for i := range testMaxBatchSize {
		requestCh <- i
	}
	tokenCh <- struct{}{}
	re.NoError(bc.FetchPendingRequests(ctx, requestCh, tokenCh, 0))
	re.Empty(requestCh)
	re.Equal(testMaxBatchSize, bc.collectedRequestCount)
	// Fetch a non-nil `tokenCh` with max batch size + 1.
	for i := range testMaxBatchSize + 1 {
		requestCh <- i
	}
	tokenCh <- struct{}{}
	re.NoError(bc.FetchPendingRequests(ctx, requestCh, tokenCh, 0))
	re.Len(requestCh, 1)
	re.Equal(testMaxBatchSize, bc.collectedRequestCount)
	// Drain the requestCh.
	<-requestCh
}

func TestFetchPendingRequestsWithFilter(t *testing.T) {
	for _, withToken := range []bool{false, true} {
		name := "without token"
		if withToken {
			name = "with token"
		}
		t.Run(name, func(t *testing.T) {
			re := require.New(t)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			bc := NewController[int](testMaxBatchSize, nil, nil)
			rejected := make(chan struct{}, 1)
			bc.SetRequestFilter(func(req int) bool {
				if req < 0 {
					rejected <- struct{}{}
					return false
				}
				return true
			})
			var tokenCh chan struct{}
			if withToken {
				tokenCh = make(chan struct{}, 1)
				tokenCh <- struct{}{}
			}
			requestCh := make(chan int, 1)
			resultCh := make(chan error, 1)
			go func() { resultCh <- bc.FetchPendingRequests(ctx, requestCh, tokenCh, 0) }()
			if withToken {
				re.Eventually(func() bool { return len(tokenCh) == 0 }, time.Second, time.Millisecond)
			}
			requestCh <- -1
			select {
			case <-rejected:
			case <-ctx.Done():
				t.Fatal("request was not filtered")
			}
			// Rejecting the first request must keep waiting with the token already acquired.
			requestCh <- 1
			re.NoError(<-resultCh)
			re.Equal([]int{1}, bc.GetCollectedRequests())
			re.Empty(requestCh)
		})
	}
}

func TestFetchPendingRequestsRejectsAllRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		bc := NewController[int](testMaxBatchSize, nil, nil)
		bc.SetRequestFilter(func(int) bool {
			cancel()
			return false
		})
		requestCh := make(chan int, 1)
		tokenCh := make(chan struct{}, 1)
		tokenCh <- struct{}{}
		resultCh := make(chan error, 1)
		go func() { resultCh <- bc.FetchPendingRequests(ctx, requestCh, tokenCh, 0) }()
		synctest.Wait()
		re.Empty(tokenCh)
		requestCh <- 1
		synctest.Wait()
		re.ErrorIs(<-resultCh, context.Canceled)
		re.Zero(bc.GetCollectedRequestCount())
		re.Empty(requestCh)
		re.Len(tokenCh, 1)
	})
}

func TestFetchPendingRequestsBoundsRejectedRequests(t *testing.T) {
	for _, name := range []string{"initial drain", "post-wait drain"} {
		t.Run(name, func(t *testing.T) {
			re := require.New(t)
			bc := NewController[int](testMaxBatchSize, nil, nil)
			bc.bestBatchSize = 2
			requestCh := make(chan int, 2)
			requestCh <- 1
			requestCh <- -1
			rejected := 0
			bc.SetRequestFilter(func(req int) bool {
				if req >= 0 {
					if req == 2 {
						requestCh <- -1
					}
					return true
				}
				rejected++
				if name == "post-wait drain" && rejected == testMaxBatchSize {
					// The next active request ends the timed wait and starts the second drain.
					requestCh <- 2
				} else if rejected < 3*testMaxBatchSize {
					// Keep canceled traffic available, with a cutoff so an unbounded drain fails promptly.
					requestCh <- -1
				}
				return false
			})
			wait := time.Duration(0)
			expected := []int{1}
			expectedRejected := testMaxBatchSize
			if name == "post-wait drain" {
				wait = time.Hour
				expected = append(expected, 2)
				expectedRejected *= 2
			}
			re.NoError(bc.FetchPendingRequests(t.Context(), requestCh, nil, wait))
			re.Equal(expected, bc.GetCollectedRequests())
			re.Equal(expectedRejected, rejected)
			re.Len(requestCh, 1)
		})
	}
}

func TestFetchRequestsWithTimerFiltersRequests(t *testing.T) {
	re := require.New(t)
	bc := NewController[int](2, nil, nil)
	bc.SetRequestFilter(func(req int) bool { return req >= 0 })
	requestCh := make(chan int, 4)
	for _, req := range []int{-1, 1, -2, 2} {
		requestCh <- req
	}
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	re.NoError(bc.FetchRequestsWithTimer(context.Background(), requestCh, timer))
	re.Equal([]int{1, 2}, bc.GetCollectedRequests())
	re.Empty(requestCh)
}

func TestFilterCollectedRequests(t *testing.T) {
	re := require.New(t)
	bc := NewController[*testRequest](testMaxBatchSize, nil, nil)
	requests := []*testRequest{{}, {}, {}, {}}
	for _, req := range requests {
		bc.pushRequest(req)
	}
	// A controller without a filter retains every request.
	bc.FilterCollectedRequests()
	re.Equal(requests, bc.GetCollectedRequests())
	requests[0].err = context.Canceled
	requests[2].err = context.Canceled
	bc.SetRequestFilter(func(req *testRequest) bool { return req.err == nil })
	bc.FilterCollectedRequests()
	re.Equal([]*testRequest{requests[1], requests[3]}, bc.GetCollectedRequests())
	for _, req := range bc.collectedRequests[2:4] {
		re.Nil(req)
	}
}
