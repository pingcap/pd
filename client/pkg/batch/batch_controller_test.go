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

func TestFilterCollectedRequests(t *testing.T) {
	re := require.New(t)
	ctx := context.Background()
	bc := NewController[*int](8, nil, nil)
	requestCh := make(chan *int, 8)
	vals := make([]int, 5)
	for i := range vals {
		vals[i] = i
		requestCh <- &vals[i]
	}
	re.NoError(bc.FetchPendingRequests(ctx, requestCh, nil, 0))
	re.Equal(5, bc.GetCollectedRequestCount())

	bc.SetRequestFilter(func(v *int) bool {
		return *v%2 == 1
	})
	bc.FilterCollectedRequests()
	re.Equal(2, bc.GetCollectedRequestCount())
	got := bc.GetCollectedRequests()
	re.Equal(1, *got[0])
	re.Equal(3, *got[1])
	// Trailing slots are cleared to avoid retaining pointers.
	for i := 2; i < 5; i++ {
		re.Nil(bc.collectedRequests[i])
	}

	bc.SetRequestFilter(func(*int) bool { return false })
	bc.FilterCollectedRequests()
	re.Equal(0, bc.GetCollectedRequestCount())
	re.Nil(bc.collectedRequests[0])
	re.Nil(bc.collectedRequests[1])

	// Filter during FetchPendingRequests skips rejected leading items without starving active ones.
	bc.SetRequestFilter(func(v *int) bool { return *v >= 3 })
	for i := range vals {
		requestCh <- &vals[i]
	}
	re.NoError(bc.FetchPendingRequests(ctx, requestCh, nil, 0))
	re.Equal(2, bc.GetCollectedRequestCount())
	got = bc.GetCollectedRequests()
	re.Equal(3, *got[0])
	re.Equal(4, *got[1])
}

func TestFetchWithCanceledContextDoesNotConsumeWork(t *testing.T) {
	re := require.New(t)
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	bc := NewController[int](8, nil, nil)
	requestCh := make(chan int, 2)
	tokenCh := make(chan struct{}, 1)
	requestCh <- 1
	tokenCh <- struct{}{}

	for range 20 {
		re.ErrorIs(bc.FetchPendingRequests(canceledCtx, requestCh, tokenCh, 0), context.Canceled)
		re.Len(requestCh, 1)
		re.Len(tokenCh, 1)
		re.Equal(0, bc.GetCollectedRequestCount())

		timer := time.NewTimer(0)
		time.Sleep(time.Millisecond)
		re.ErrorIs(bc.FetchRequestsWithTimer(canceledCtx, requestCh, timer), context.Canceled)
		timer.Stop()
		re.Len(requestCh, 1)
		re.Equal(0, bc.GetCollectedRequestCount())
	}
}
