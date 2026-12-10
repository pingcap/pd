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
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Starting from a low value is necessary because we need to make sure it will be converged to (current_batch_size - 4).
const defaultBestBatchSize = 8

// FinisherFunc is used to finish a request, it accepts the index of the request in the batch, the request itself and an error.
type FinisherFunc[T any] func(int, T, error)

// Controller is used to batch requests.
type Controller[T any] struct {
	maxBatchSize int
	// bestBatchSize is a dynamic size that changed based on the current batch effect.
	bestBatchSize int

	collectedRequests     []T
	collectedRequestCount int

	// The finisher function to cancel collected requests when an internal error occurs.
	finisher FinisherFunc[T]
	// Optional predicate to drop stale/canceled requests during collection and before dispatch.
	requestFilter func(T) bool
	// The observer to record the best batch size.
	bestBatchObserver prometheus.Histogram
	// The time after getting the first request and the token, and before performing extra batching.
	extraBatchingStartTime time.Time
}

// NewController creates a new batch controller.
func NewController[T any](maxBatchSize int, finisher FinisherFunc[T], bestBatchObserver prometheus.Histogram) *Controller[T] {
	return &Controller[T]{
		maxBatchSize:          maxBatchSize,
		bestBatchSize:         defaultBestBatchSize,
		collectedRequests:     make([]T, maxBatchSize+1),
		collectedRequestCount: 0,
		finisher:              finisher,
		bestBatchObserver:     bestBatchObserver,
	}
}

// FetchPendingRequests will start a new round of the batch collecting from the channel.
// It returns nil error if everything goes well, otherwise a non-nil error which means we should stop the service.
// It's guaranteed that if this function failed after collecting some requests, then these requests will be cancelled
// when the function returns, so the caller don't need to clear them manually.
// `tokenCh` is an optional parameter:
//   - If it's nil, the batching process will not wait for the token to arrive to continue.
//   - If it's not nil, the batching process will wait for a token to arrive before continuing.
//     The token will be given back if any error occurs, otherwise it's the caller's responsibility
//     to decide when to recycle the signal.
func (bc *Controller[T]) FetchPendingRequests(ctx context.Context, requestCh <-chan T, tokenCh chan struct{}, maxBatchWaitInterval time.Duration) (errRet error) {
	var tokenAcquired bool
	defer func() {
		if errRet != nil {
			// Something went wrong when collecting a batch of requests. Release the token and cancel collected requests
			// if any.
			if tokenAcquired && tokenCh != nil {
				tokenCh <- struct{}{}
			}
			bc.FinishCollectedRequests(bc.finisher, errRet)
		}
	}()

	// Wait until BOTH the first request and the token have arrived.
	// TODO: `bc.collectedRequestCount` should never be non-empty here. Consider do assertion here.
	bc.collectedRequestCount = 0
	if err := ctx.Err(); err != nil {
		return err
	}
	for {
		// If the batch size reaches the maxBatchSize limit but the token haven't arrived yet, don't receive more
		// requests, and return when token is ready.
		if bc.collectedRequestCount >= bc.maxBatchSize && !tokenAcquired {
			if tokenCh == nil {
				return ctx.Err()
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-tokenCh:
				tokenAcquired = true
				return ctx.Err()
			}
		}

		if tokenCh != nil && !tokenAcquired {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case req := <-requestCh:
				// Start to batch when the first request arrives.
				bc.pushRequest(req)
				// A request arrives but the token is not ready yet. Continue waiting, and also allowing collecting the next
				// request if it arrives.
				continue
			case <-tokenCh:
				tokenAcquired = true
			}
		}

		// After the token is ready or it's working without token,
		// wait for the first request to arrive.
		if bc.collectedRequestCount == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case firstRequest := <-requestCh:
				if !bc.pushRequest(firstRequest) {
					continue
				}
			}
		}

		// Both token and the first request have arrived.
		break
	}

	bc.extraBatchingStartTime = time.Now()

	// This loop is for trying best to collect more requests, so we use `bc.maxBatchSize` here.
fetchPendingRequestsLoop:
	for bc.collectedRequestCount < bc.maxBatchSize {
		select {
		case req := <-requestCh:
			bc.pushRequest(req)
		case <-ctx.Done():
			return ctx.Err()
		default:
			break fetchPendingRequestsLoop
		}
	}

	// Check whether we should fetch more pending requests from the channel.
	if bc.collectedRequestCount >= bc.maxBatchSize || maxBatchWaitInterval <= 0 {
		return ctx.Err()
	}

	// Fetches more pending requests from the channel.
	// Try to collect `bc.bestBatchSize` requests, or wait `maxBatchWaitInterval`
	// when `bc.collectedRequestCount` is less than the `bc.bestBatchSize`.
	if bc.collectedRequestCount < bc.bestBatchSize {
		after := time.NewTimer(maxBatchWaitInterval)
		defer after.Stop()
		for bc.collectedRequestCount < bc.bestBatchSize {
			select {
			case req := <-requestCh:
				bc.pushRequest(req)
			case <-ctx.Done():
				return ctx.Err()
			case <-after.C:
				return ctx.Err()
			}
		}
	}

	// Do an additional non-block try. Here we test the length with `bc.maxBatchSize` instead
	// of `bc.bestBatchSize` because trying best to fetch more requests is necessary so that
	// we can adjust the `bc.bestBatchSize` dynamically later.
	for bc.collectedRequestCount < bc.maxBatchSize {
		select {
		case req := <-requestCh:
			bc.pushRequest(req)
		case <-ctx.Done():
			return ctx.Err()
		default:
			return ctx.Err()
		}
	}
	return ctx.Err()
}

// FetchRequestsWithTimer tries to fetch requests until the given timer ticks. The caller must set the timer properly
// before calling this function.
func (bc *Controller[T]) FetchRequestsWithTimer(ctx context.Context, requestCh <-chan T, timer *time.Timer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
batchingLoop:
	for bc.collectedRequestCount < bc.maxBatchSize {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case req := <-requestCh:
			bc.pushRequest(req)
		case <-timer.C:
			break batchingLoop
		}
	}

	// Try to collect more requests in non-blocking way.
nonWaitingBatchLoop:
	for bc.collectedRequestCount < bc.maxBatchSize {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case req := <-requestCh:
			bc.pushRequest(req)
		default:
			break nonWaitingBatchLoop
		}
	}

	return ctx.Err()
}

func (bc *Controller[T]) pushRequest(req T) bool {
	if bc.requestFilter != nil && !bc.requestFilter(req) {
		return false
	}
	bc.collectedRequests[bc.collectedRequestCount] = req
	bc.collectedRequestCount++
	return true
}

// SetRequestFilter configures an optional predicate used to drop stale or
// canceled requests both during collection and in FilterCollectedRequests.
func (bc *Controller[T]) SetRequestFilter(filter func(T) bool) {
	bc.requestFilter = filter
}

// IterCollectedRequests iterates the collected requests and calls the given function for each request.
// If the function returns false, the iteration will be stopped.
func (bc *Controller[T]) IterCollectedRequests(f func(req T) bool) {
	for i := range bc.collectedRequests[:bc.collectedRequestCount] {
		if !f(bc.collectedRequests[i]) {
			return
		}
	}
}

// GetCollectedRequests returns the collected requests.
func (bc *Controller[T]) GetCollectedRequests() []T {
	return bc.collectedRequests[:bc.collectedRequestCount]
}

// GetCollectedRequestCount returns the number of collected requests.
func (bc *Controller[T]) GetCollectedRequestCount() int {
	return bc.collectedRequestCount
}

// FilterCollectedRequests compacts the collected requests in place using the
// configured requestFilter, clearing trailing slots to avoid retaining pointers.
func (bc *Controller[T]) FilterCollectedRequests() {
	if bc.requestFilter == nil {
		return
	}
	n := 0
	for i := range bc.collectedRequestCount {
		if bc.requestFilter(bc.collectedRequests[i]) {
			bc.collectedRequests[n] = bc.collectedRequests[i]
			n++
		}
	}
	clear(bc.collectedRequests[n:bc.collectedRequestCount])
	bc.collectedRequestCount = n
}

// AdjustBestBatchSize stabilizes the latency with the AIAD algorithm.
func (bc *Controller[T]) AdjustBestBatchSize() {
	if bc.bestBatchObserver != nil {
		bc.bestBatchObserver.Observe(float64(bc.bestBatchSize))
	}
	length := bc.collectedRequestCount
	if length < bc.bestBatchSize && bc.bestBatchSize > 1 {
		// Waits too long to collect requests, reduce the target batch size.
		bc.bestBatchSize--
	} else if length > bc.bestBatchSize+4 /* Hard-coded number, in order to make `bc.bestBatchSize` stable */ &&
		bc.bestBatchSize < bc.maxBatchSize {
		bc.bestBatchSize++
	}
}

// FinishCollectedRequests finishes the collected requests.
func (bc *Controller[T]) FinishCollectedRequests(finisher FinisherFunc[T], err error) {
	if finisher == nil {
		finisher = bc.finisher
	}
	if finisher != nil {
		for i := range bc.collectedRequestCount {
			finisher(i, bc.collectedRequests[i], err)
		}
	}
	// Prevent the finished requests from being processed again and release references.
	clear(bc.collectedRequests[:bc.collectedRequestCount])
	bc.collectedRequestCount = 0
}

// GetExtraBatchingStartTime returns the extra batching start time.
func (bc *Controller[T]) GetExtraBatchingStartTime() time.Time {
	return bc.extraBatchingStartTime
}
