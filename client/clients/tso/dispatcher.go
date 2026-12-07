// Copyright 2023 TiKV Project Authors.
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
	"math"
	"math/bits"
	"runtime/trace"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/opentracing/opentracing-go"
	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"

	"github.com/tikv/pd/client/constants"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/metrics"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/batch"
	cctx "github.com/tikv/pd/client/pkg/connectionctx"
	"github.com/tikv/pd/client/pkg/retry"
	"github.com/tikv/pd/client/pkg/utils/tsoutil"
	sd "github.com/tikv/pd/client/servicediscovery"
)

var dispatcherMonoBase = time.Now()

func monoNowNano() int64 {
	return int64(time.Since(dispatcherMonoBase))
}

type deadlineSlot struct {
	deadlineNano atomic.Int64 // 0 = inactive; >0 = monotonic ns since dispatcherMonoBase
	connCtx      atomic.Pointer[cctx.ConnectionCtx[*tsoStream]]
}

const (
	tokenChCapacity             = 64
	defaultDeadlineScanInterval = 50 * time.Millisecond
)

// fastDeadlineTracker watches up to 64 in-flight TSO batch RPC deadlines using an
// atomic bitmask + fixed slot array, avoiding per-batch heap allocations, channels,
// Go runtime timers, and watcher goroutine wakeups.
type fastDeadlineTracker struct {
	freeSlots    atomic.Uint64 // bit i == 1 means slot i is free
	slots        [tokenChCapacity]deadlineSlot
	scanInterval atomic.Int64 // nanoseconds
	wakeCh       chan struct{}
}

func newFastDeadlineTracker() *fastDeadlineTracker {
	t := &fastDeadlineTracker{
		wakeCh: make(chan struct{}, 1),
	}
	t.freeSlots.Store(^uint64(0))
	t.scanInterval.Store(int64(defaultDeadlineScanInterval))
	return t
}

func (t *fastDeadlineTracker) startWithNow(now time.Time, timeout time.Duration, cc *cctx.ConnectionCtx[*tsoStream]) int {
	for {
		mask := t.freeSlots.Load()
		if mask == 0 {
			return -1
		}
		idx := bits.TrailingZeros64(mask)
		if t.freeSlots.CompareAndSwap(mask, mask&^(uint64(1)<<idx)) {
			t.slots[idx].connCtx.Store(cc)
			dl := int64(now.Sub(dispatcherMonoBase)) + int64(timeout)
			if dl <= 0 {
				dl = 1
			}
			t.slots[idx].deadlineNano.Store(dl)
			// Tighten scan interval when caller configures a very short timeout (e.g. tests).
			if desired := max(int64(timeout)/4, int64(time.Millisecond)); desired < t.scanInterval.Load() {
				t.scanInterval.Store(desired)
				select {
				case t.wakeCh <- struct{}{}:
				default:
				}
			}
			return idx
		}
	}
}

func (t *fastDeadlineTracker) stop(idx int) {
	if idx < 0 || idx >= tokenChCapacity {
		return
	}
	t.slots[idx].deadlineNano.Store(0)
	for {
		mask := t.freeSlots.Load()
		if t.freeSlots.CompareAndSwap(mask, mask|(uint64(1)<<idx)) {
			return
		}
	}
}

func (t *fastDeadlineTracker) run(ctx context.Context, done chan struct{}) {
	defer close(done)
	curInterval := time.Duration(t.scanInterval.Load())
	ticker := time.NewTicker(curInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.wakeCh:
			if next := time.Duration(t.scanInterval.Load()); next > 0 && next != curInterval {
				curInterval = next
				ticker.Reset(curInterval)
			}
		case <-ticker.C:
			active := ^t.freeSlots.Load()
			if active == 0 {
				continue
			}
			now := monoNowNano()
			for active != 0 {
				idx := bits.TrailingZeros64(active)
				active &= active - 1
				dl1 := t.slots[idx].deadlineNano.Load()
				if dl1 == 0 || now < dl1 {
					continue
				}
				cc := t.slots[idx].connCtx.Load()
				dl2 := t.slots[idx].deadlineNano.Load()
				if dl1 == dl2 && cc != nil && t.slots[idx].deadlineNano.CompareAndSwap(dl1, 0) {
					log.Error("[pd] the deadline is reached", zap.String("source", "tso"))
					cc.Cancel()
				}
			}
		}
	}
}

type tsoInfo struct {
	tsoServer           string
	reqKeyspaceGroupID  uint32
	respKeyspaceGroupID uint32
	respReceivedAt      time.Time
	physical            int64
	logical             int64
	sourceStreamID      string
}

type tsoServiceProvider interface {
	getOption() *opt.Option
	getServiceDiscovery() sd.ServiceDiscovery
	getConnectionCtxMgr() *cctx.Manager[*tsoStream]
	updateConnectionCtxs(ctx context.Context) bool
}

const dispatcherCheckRPCConcurrencyInterval = time.Second * 5

type tsoDispatcher struct {
	ctx    context.Context
	cancel context.CancelFunc
	closed atomic.Bool

	provider     tsoServiceProvider
	tsoRequestCh chan *Request
	// Lock-free MPSC queue used in steady state (when shortDispatcherChannel is not injected).
	useFastQueue bool
	fastHead     atomic.Pointer[Request]
	fastNotifyCh chan struct{}
	fastOverflow []*Request // accessed exclusively by handleDispatcher

	deadlineTracker *fastDeadlineTracker

	latestTSOMu  sync.Mutex
	latestTSO    tsoInfo
	hasLatestTSO bool
	// For reusing `*batchController` objects
	batchBufferPool *sync.Pool

	// For controlling amount of concurrently processing RPC requests.
	// A token must be acquired here before sending an RPC request, and the token must be put back after finishing the
	// RPC. This is used like a semaphore, but we don't use semaphore directly here as it cannot be selected with
	// other channels.
	tokenCh                  chan struct{}
	lastCheckConcurrencyTime time.Time
	tokenCount               int
	rpcConcurrency           int
}

func newTSODispatcher(
	ctx context.Context,
	provider tsoServiceProvider,
) *tsoDispatcher {
	dispatcherCtx, dispatcherCancel := context.WithCancel(ctx)
	useFastQueue := true
	var tsoRequestCh chan *Request
	failpoint.Inject("shortDispatcherChannel", func() {
		tsoRequestCh = make(chan *Request, 1)
		useFastQueue = false
	})

	tokenCh := make(chan struct{}, tokenChCapacity)

	td := &tsoDispatcher{
		ctx:             dispatcherCtx,
		cancel:          dispatcherCancel,
		provider:        provider,
		tsoRequestCh:    tsoRequestCh,
		useFastQueue:    useFastQueue,
		fastNotifyCh:    make(chan struct{}, 1),
		deadlineTracker: newFastDeadlineTracker(),
		batchBufferPool: &sync.Pool{
			New: func() any {
				return batch.NewController[*Request](
					defaultMaxTSOBatchSize*2,
					tsoRequestFinisher(0, 0, invalidStreamID),
					metrics.TSOBestBatchSize,
				)
			},
		},
		tokenCh: tokenCh,
	}
	return td
}

func (td *tsoDispatcher) revokePendingRequests() {
	// Use the context error on shutdown, including TSO client replacement.
	err := td.ctx.Err()
	if err == nil {
		err = errs.ErrClosing
	}
	err = errors.WithStack(err)
	if head := td.fastHead.Swap(nil); head != nil {
		for req := head; req != nil; {
			next := req.next
			req.next = nil
			req.TryDone(err)
			req = next
		}
	}
	if td.tsoRequestCh != nil {
		for {
			select {
			case req := <-td.tsoRequestCh:
				req.TryDone(err)
			default:
				return
			}
		}
	}
}

func (td *tsoDispatcher) revokeFastOverflow() {
	if len(td.fastOverflow) == 0 {
		return
	}
	err := td.ctx.Err()
	if err == nil {
		err = errs.ErrClosing
	}
	err = errors.WithStack(err)
	for i, req := range td.fastOverflow {
		req.TryDone(err)
		td.fastOverflow[i] = nil
	}
	td.fastOverflow = td.fastOverflow[:0]
}

func (td *tsoDispatcher) close() {
	td.closed.Store(true)
	td.cancel()
	td.revokePendingRequests()
}

// push takes ownership of completing the request, even if it cannot be enqueued.
func (td *tsoDispatcher) push(request *Request) {
	if td.useFastQueue {
		if td.closed.Load() {
			err := td.ctx.Err()
			if err == nil {
				err = errs.ErrClosing
			}
			request.TryDone(errors.WithStack(err))
			return
		}
		if request.requestCtx.Done() != nil {
			if err := request.requestCtx.Err(); err != nil {
				request.TryDone(err)
				return
			}
		}
		if request.clientCtx.Done() != nil {
			if err := request.clientCtx.Err(); err != nil {
				request.TryDone(err)
				return
			}
		}
		if td.ctx.Done() != nil {
			if err := td.ctx.Err(); err != nil {
				request.TryDone(errors.WithStack(err))
				return
			}
		}
		for {
			old := td.fastHead.Load()
			request.next = old
			if td.fastHead.CompareAndSwap(old, request) {
				if old == nil {
					select {
					case td.fastNotifyCh <- struct{}{}:
					default:
					}
				}
				break
			}
		}
		failpoint.InjectCall("afterPushTSORequest")
		if td.closed.Load() || td.ctx.Err() != nil {
			td.revokePendingRequests()
		}
		return
	}
	select {
	case <-request.requestCtx.Done():
		request.TryDone(request.requestCtx.Err())
		return
	case <-request.clientCtx.Done():
		request.TryDone(request.clientCtx.Err())
		return
	case <-td.ctx.Done():
		request.TryDone(errors.WithStack(td.ctx.Err()))
		return
	case td.tsoRequestCh <- request:
	}
	failpoint.InjectCall("afterPushTSORequest")
	// The dispatcher may have exited and drained the queue before this send.
	// Drain again after cancellation so that a late enqueue is also completed.
	// Do not access request here: the consumer may already have recycled it.
	if td.ctx.Err() != nil {
		td.revokePendingRequests()
	}
}

// drainFastQueueIntoBatch atomically grabs all currently queued requests from the lock-free
// MPSC stack (plus any consumer-local overflow) into tbc up to maxBatchSize.
func (td *tsoDispatcher) drainFastQueueIntoBatch(tbc *batch.Controller[*Request]) {
	maxSize := tbc.MaxBatchSize()
	// First consume any consumer-local overflow in FIFO order.
	if len(td.fastOverflow) > 0 {
		space := maxSize - tbc.GetCollectedRequestCount()
		if space > 0 {
			n := min(space, len(td.fastOverflow))
			for i := range n {
				tbc.PushRequest(td.fastOverflow[i])
				td.fastOverflow[i] = nil
			}
			remaining := copy(td.fastOverflow, td.fastOverflow[n:])
			clear(td.fastOverflow[remaining:])
			td.fastOverflow = td.fastOverflow[:remaining]
		}
	}
	if tbc.GetCollectedRequestCount() >= maxSize {
		return
	}
	head := td.fastHead.Swap(nil)
	if head == nil {
		return
	}
	// Fast path for the common single-request case (avoids reversal loop).
	if head.next == nil {
		tbc.PushRequest(head)
		return
	}
	// Reverse the intrusive singly-linked stack to restore arrival order.
	var prev *Request
	for cur := head; cur != nil; {
		next := cur.next
		cur.next = prev
		prev = cur
		cur = next
	}
	for cur := prev; cur != nil; {
		next := cur.next
		cur.next = nil
		if tbc.GetCollectedRequestCount() < maxSize {
			tbc.PushRequest(cur)
		} else {
			td.fastOverflow = append(td.fastOverflow, cur)
		}
		cur = next
	}
}

func (td *tsoDispatcher) hasFastPending() bool {
	return len(td.fastOverflow) > 0 || td.fastHead.Load() != nil
}

func (td *tsoDispatcher) fetchPendingFast(
	ctx context.Context, tbc *batch.Controller[*Request], maxBatchWaitInterval time.Duration,
) (errRet error) {
	var tokenAcquired bool
	defer func() {
		if errRet != nil {
			if tokenAcquired {
				td.tokenCh <- struct{}{}
			}
			td.finishRequestsDirect(tbc, 0, 0, invalidStreamID, errRet)
		}
	}()

	tbc.Reset()
	maxSize := tbc.MaxBatchSize()

	// Wait until BOTH token and at least one request are available.
waitLoop:
	for {
		td.drainFastQueueIntoBatch(tbc)
		if !tokenAcquired {
			if tbc.GetCollectedRequestCount() >= maxSize {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-td.tokenCh:
					tokenAcquired = true
					break waitLoop
				}
			}
			// Fast non-blocking token check if we already have requests.
			select {
			case <-td.tokenCh:
				tokenAcquired = true
			default:
			}
			if !tokenAcquired {
				if td.hasFastPending() {
					continue
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-td.tokenCh:
					tokenAcquired = true
				case <-td.fastNotifyCh:
					continue
				}
			}
		}

		// Token is acquired; ensure we have at least one request.
		if tbc.GetCollectedRequestCount() == 0 {
			td.drainFastQueueIntoBatch(tbc)
			if tbc.GetCollectedRequestCount() == 0 {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-td.fastNotifyCh:
					td.drainFastQueueIntoBatch(tbc)
					if tbc.GetCollectedRequestCount() == 0 {
						continue
					}
				}
			}
		}
		break
	}

	tbc.SetExtraBatchingStartTime(time.Now())
	// Drain any additional requests that arrived while acquiring token/timestamp.
	td.drainFastQueueIntoBatch(tbc)

	if tbc.GetCollectedRequestCount() >= maxSize || maxBatchWaitInterval <= 0 {
		return nil
	}

	bestSize := tbc.BestBatchSize()
	if tbc.GetCollectedRequestCount() < bestSize {
		after := time.NewTimer(maxBatchWaitInterval)
		defer after.Stop()
		for tbc.GetCollectedRequestCount() < bestSize {
			td.drainFastQueueIntoBatch(tbc)
			if tbc.GetCollectedRequestCount() >= bestSize {
				break
			}
			select {
			case <-td.fastNotifyCh:
			case <-ctx.Done():
				return ctx.Err()
			case <-after.C:
				td.drainFastQueueIntoBatch(tbc)
				return nil
			}
		}
	}
	td.drainFastQueueIntoBatch(tbc)
	return nil
}

func (td *tsoDispatcher) fetchRequestsWithTimerFast(
	ctx context.Context, tbc *batch.Controller[*Request], timer *time.Timer,
) error {
	maxSize := tbc.MaxBatchSize()
	for tbc.GetCollectedRequestCount() < maxSize {
		td.drainFastQueueIntoBatch(tbc)
		if tbc.GetCollectedRequestCount() >= maxSize {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-td.fastNotifyCh:
		case <-timer.C:
			td.drainFastQueueIntoBatch(tbc)
			return nil
		}
	}
	td.drainFastQueueIntoBatch(tbc)
	return nil
}

func (td *tsoDispatcher) handleDispatcher(wg *sync.WaitGroup) {
	var (
		ctx                = td.ctx
		provider           = td.provider
		option             = provider.getOption()
		svcDiscovery       = provider.getServiceDiscovery()
		conCtxMgr          = provider.getConnectionCtxMgr()
		tsoBatchController *batch.Controller[*Request]
	)

	log.Info("[tso] tso dispatcher created")
	dlCtx, dlCancel := context.WithCancel(ctx)
	dlDone := make(chan struct{})
	go td.deadlineTracker.run(dlCtx, dlDone)

	// Clean up the connectionCtxs when the dispatcher exits.
	defer func() {
		log.Info("[tso] exit tso dispatcher")
		dlCancel()
		<-dlDone
		// Cancel all connections.
		conCtxMgr.ReleaseAll()
		if tsoBatchController != nil && tsoBatchController.GetCollectedRequestCount() != 0 {
			// If you encounter this failure, please check the stack in the logs to see if it's a panic.
			log.Fatal("batched tso requests not cleared when exiting the tso dispatcher loop", zap.Any("panic", recover()))
		}
		td.revokeFastOverflow()
		td.revokePendingRequests()
		wg.Done()
	}()

	var (
		err             error
		connectionCtx   *cctx.ConnectionCtx[*tsoStream]
		streamCtx       context.Context
		streamURL       string
		stream          *tsoStream
		streamLoopTimer *time.Timer
	)
	defer func() {
		if streamLoopTimer != nil {
			streamLoopTimer.Stop()
		}
	}()

	// Create a not-started-timer to be used for collecting batches for concurrent RPC.
	batchingTimer := time.NewTimer(0)
	<-batchingTimer.C
	defer batchingTimer.Stop()

	bo := retry.InitialBackoffer(sd.UpdateMemberBackOffBaseTime, sd.UpdateMemberMaxBackoffTime, sd.UpdateMemberTimeout)
tsoBatchLoop:
	for {
		if td.closed.Load() || ctx.Err() != nil {
			return
		}

		// In case error happens, the loop may continue without resetting `tsoBatchController` for retrying.
		if tsoBatchController == nil {
			tsoBatchController = td.batchBufferPool.Get().(*batch.Controller[*Request])
		}

		maxBatchWaitInterval := option.GetMaxTSOBatchWaitInterval()

		currentBatchStartTime := time.Now()
		// Update concurrency settings if needed.
		if err = td.checkTSORPCConcurrency(ctx, maxBatchWaitInterval, currentBatchStartTime); err != nil {
			// checkTSORPCConcurrency can only fail due to `ctx` being invalidated.
			log.Info("[tso] stop checking tso rpc concurrency configurations due to context canceled",
				zap.Error(err))
			return
		}

		// Start to collect the TSO requests.
		// Once the TSO requests are collected, must make sure they could be finished or revoked eventually,
		// otherwise the upper caller may get blocked on waiting for the results.
		if td.useFastQueue {
			err = td.fetchPendingFast(ctx, tsoBatchController, maxBatchWaitInterval)
		} else {
			err = tsoBatchController.FetchPendingRequests(ctx, td.tsoRequestCh, td.tokenCh, maxBatchWaitInterval)
		}
		if err != nil {
			if err == context.Canceled {
				log.Info("[tso] stop fetching the pending tso requests due to context canceled")
			} else {
				log.Error("[tso] fetch pending tso requests error",
					zap.Error(errs.ErrClientGetTSO.FastGenByArgs(err.Error())))
			}
			return
		}
		if maxBatchWaitInterval > 0 {
			tsoBatchController.AdjustBestBatchSize()
		}
		streamLoopTimerArmed := false
		// Choose a stream to send the TSO gRPC request.
	streamChoosingLoop:
		for {
			connectionCtx = conCtxMgr.RandomlyPick()
			if connectionCtx != nil {
				streamCtx, streamURL, stream = connectionCtx.Ctx, connectionCtx.StreamURL, connectionCtx.Stream
			} else {
				stream = nil
			}
			// Check stream and retry if necessary.
			if stream == nil {
				if !streamLoopTimerArmed {
					if streamLoopTimer == nil {
						streamLoopTimer = time.NewTimer(option.Timeout)
					} else {
						if !streamLoopTimer.Stop() {
							select {
							case <-streamLoopTimer.C:
							default:
							}
						}
						streamLoopTimer.Reset(option.Timeout)
					}
					streamLoopTimerArmed = true
				}
				log.Info("[tso] tso stream is not ready")
				if provider.updateConnectionCtxs(ctx) {
					continue streamChoosingLoop
				}
				timer := time.NewTimer(constants.RetryInterval)
				select {
				case <-ctx.Done():
					// Finish the collected requests if the context is canceled.
					td.cancelCollectedRequests(tsoBatchController, invalidStreamID, errors.WithStack(ctx.Err()))
					timer.Stop()
					return
				case <-streamLoopTimer.C:
					err = errs.ErrClientCreateTSOStream.FastGenByArgs(errs.RetryTimeoutErr)
					log.Warn("[tso] create tso stream error", errs.ZapError(err))
					svcDiscovery.ScheduleCheckMemberChanged()
					// Finish the collected requests if the stream is failed to be created.
					td.cancelCollectedRequests(tsoBatchController, invalidStreamID, errors.WithStack(err))
					timer.Stop()
					continue tsoBatchLoop
				case <-timer.C:
					timer.Stop()
					continue streamChoosingLoop
				}
			}
			if streamCtx.Err() != nil {
				log.Info("[tso] tso stream is canceled", zap.String("stream-url", streamURL))
				// Set `stream` to nil and remove this stream from the `connectionCtxs` due to being canceled.
				conCtxMgr.Release(streamURL)
				stream = nil
				continue
			}

			// Check if any error has occurred on this stream when receiving asynchronously.
			if err = stream.GetRecvError(); err != nil {
				exit := !td.handleProcessRequestError(ctx, bo, conCtxMgr, streamURL, err)
				stream = nil
				if exit {
					td.cancelCollectedRequests(tsoBatchController, invalidStreamID, errors.WithStack(err))
					return
				}
				continue
			}

			break streamChoosingLoop
		}

		noDelay := false
		failpoint.Inject("tsoDispatcherConcurrentModeNoDelay", func() {
			noDelay = true
		})

		// If concurrent RPC is enabled, the time for collecting each request batch is expected to be
		// estimatedRPCDuration / concurrency. Note the time mentioned here is counted from starting trying to collect
		// the batch, instead of the time when the first request arrives.
		// Here, if the elapsed time since starting collecting this batch didn't reach the expected batch time, then
		// continue collecting.
		if td.isConcurrentRPCEnabled() {
			estimatedLatency := stream.EstimatedRPCLatency()
			goalBatchTime := estimatedLatency / time.Duration(td.rpcConcurrency)

			failpoint.Inject("tsoDispatcherConcurrentModeAssertDelayDuration", func(val failpoint.Value) {
				if s, ok := val.(string); ok {
					expected, err := time.ParseDuration(s)
					if err != nil {
						panic(err)
					}
					if math.Abs(expected.Seconds()-goalBatchTime.Seconds()) > 1e-6 {
						log.Fatal("tsoDispatcher: trying to delay for unexpected duration for the batch", zap.Duration("goalBatchTime", goalBatchTime), zap.Duration("expectedBatchTime", expected))
					}
				} else {
					panic("invalid value for failpoint tsoDispatcherConcurrentModeAssertDelayDuration: expected string")
				}
			})

			waitTimerStart := time.Now()
			remainingBatchTime := goalBatchTime - waitTimerStart.Sub(currentBatchStartTime)
			if remainingBatchTime > 0 && !noDelay {
				if !batchingTimer.Stop() {
					select {
					case <-batchingTimer.C:
					default:
					}
				}
				batchingTimer.Reset(remainingBatchTime)

				if td.useFastQueue {
					err = td.fetchRequestsWithTimerFast(ctx, tsoBatchController, batchingTimer)
				} else {
					err = tsoBatchController.FetchRequestsWithTimer(ctx, td.tsoRequestCh, batchingTimer)
				}
				if err != nil {
					// There should not be other kinds of errors.
					log.Info("[tso] stop fetching the pending tso requests due to context canceled",
						zap.Error(err))
					td.cancelCollectedRequests(tsoBatchController, invalidStreamID, err)
					return
				}
			}
		}

		if ctx.Err() != nil {
			td.cancelCollectedRequests(tsoBatchController, invalidStreamID, errors.WithStack(ctx.Err()))
			return
		}
		sendNow := tsoBatchController.GetExtraBatchingStartTime()
		if maxBatchWaitInterval > 0 || td.isConcurrentRPCEnabled() || sendNow.IsZero() {
			sendNow = time.Now()
		}
		deadlineIdx := td.deadlineTracker.startWithNow(sendNow, option.Timeout, connectionCtx)
		// processRequests guarantees that the collected requests could be finished properly.
		err = td.processRequests(stream, tsoBatchController, deadlineIdx, sendNow)
		// If error happens during tso stream handling, reset stream and run the next trial.
		if err == nil {
			// A nil error returned by `processRequests` indicates that the request batch is started successfully.
			// In this case, the `tsoBatchController` will be put back to the pool when the request is finished
			// asynchronously (either successful or not). This infers that the current `tsoBatchController` object will
			// be asynchronously accessed after the `processRequests` call. As a result, we need to use another
			// `tsoBatchController` for collecting the next batch. Do to this, we set the `tsoBatchController` to nil so that
			// another one will be fetched from the pool at the beginning of the batching loop.
			// Otherwise, the `tsoBatchController` won't be processed in other goroutines concurrently, and it can be
			// reused in the next loop safely.
			tsoBatchController = nil
		} else {
			exit := !td.handleProcessRequestError(ctx, bo, conCtxMgr, streamURL, err)
			stream = nil
			if exit {
				return
			}
		}
	}
}

// handleProcessRequestError handles errors occurs when trying to process a TSO RPC request for the dispatcher loop.
// Returns true if the dispatcher loop is ok to continue. Otherwise, the dispatcher loop should be exited.
func (td *tsoDispatcher) handleProcessRequestError(
	ctx context.Context,
	bo *retry.Backoffer,
	conCtxMgr *cctx.Manager[*tsoStream],
	streamURL string,
	err error,
) bool {
	log.Error("[tso] getTS error after processing requests",
		zap.String("stream-url", streamURL),
		zap.Error(errs.ErrClientGetTSO.FastGenByArgs(err.Error())))

	select {
	case <-ctx.Done():
		return false
	default:
	}

	// Release this stream from the manager due to error.
	conCtxMgr.Release(streamURL)
	// Update the member list to ensure the latest topology is used before the next batch.
	svcDiscovery := td.provider.getServiceDiscovery()
	switch {
	case errs.IsCalleeMismatch(err):
		// If the callee ID mismatches, the existing gRPC connection is stale and must be recreated.
		svcDiscovery.RemoveClientConn(streamURL)
	case errs.IsLeaderChange(err):
		// If the leader changed, we better call `CheckMemberChanged` blockingly to
		// ensure the next round of TSO requests can be sent to the new leader.
		if err := bo.Exec(ctx, svcDiscovery.CheckMemberChanged); err != nil {
			log.Error("[tso] check member changed error after the leader changed", zap.Error(err))
		}
	default:
		// For other errors, we can just schedule a member change check asynchronously.
		svcDiscovery.ScheduleCheckMemberChanged()
	}

	select {
	case <-ctx.Done():
		return false
	default:
		return true
	}
}

// processRequests sends the RPC request for the batch. It's guaranteed that after calling this function, requests
// in the batch must be eventually finished (done or canceled), either synchronously or asynchronously.
// The deadline slot is always stopped when finishing the requests.
// If this function returns a non-nil error, the requests will always be canceled synchronously.
func (td *tsoDispatcher) processRequests(
	stream *tsoStream, tbc *batch.Controller[*Request], deadlineIdx int, sendNow time.Time,
) error {
	requests := tbc.GetCollectedRequests()
	if trace.IsEnabled() {
		traceCtx := context.Background()
		if len(requests) > 0 {
			traceCtx = requests[0].requestCtx
		}
		defer trace.StartRegion(traceCtx, "pdclient.tsoReqSendBatch").End()
	}
	var spans []opentracing.Span
	for _, req := range requests {
		if req.requestCtx != context.Background() && req.requestCtx != context.TODO() {
			if span := opentracing.SpanFromContext(req.requestCtx); span != nil && span.Tracer() != nil {
				spans = append(spans, span.Tracer().StartSpan("pdclient.processRequests", opentracing.ChildOf(span.Context())))
			}
		}
	}
	if len(spans) > 0 {
		defer func() {
			for _, span := range slices.Backward(spans) {
				span.Finish()
			}
		}()
	}

	var (
		count              = int64(len(requests))
		svcDiscovery       = td.provider.getServiceDiscovery()
		clusterID          = svcDiscovery.GetClusterID()
		keyspaceID         = svcDiscovery.GetKeyspaceID()
		reqKeyspaceGroupID = svcDiscovery.GetKeyspaceGroupID()
	)

	// Load latest allocated ts by value (zero allocation) for monotonicity assertion.
	td.latestTSOMu.Lock()
	beforeTSO := td.latestTSO
	hasBeforeTSO := td.hasLatestTSO
	td.latestTSOMu.Unlock()

	err := stream.processBatchedRequest(
		clusterID, keyspaceID, reqKeyspaceGroupID,
		count, tbc.GetExtraBatchingStartTime(),
		batchedRequests{
			startTime:          sendNow,
			count:              count,
			reqKeyspaceGroupID: reqKeyspaceGroupID,
			dispatcher:         td,
			tbc:                tbc,
			beforeTSO:          beforeTSO,
			hasBeforeTSO:       hasBeforeTSO,
			deadlineIdx:        deadlineIdx,
		})
	if err != nil {
		td.deadlineTracker.stop(deadlineIdx)
		td.cancelCollectedRequests(tbc, stream.streamID, err)
		return err
	}
	return nil
}

func (td *tsoDispatcher) finishBatch(
	stream *tsoStream, req *batchedRequests, result tsoRequestResult, recvNow time.Time, err error,
) {
	td.deadlineTracker.stop(req.deadlineIdx)
	tbc := req.tbc
	defer td.batchBufferPool.Put(tbc)
	if err != nil {
		td.cancelCollectedRequests(tbc, stream.streamID, err)
		return
	}

	curTSOInfo := tsoInfo{
		tsoServer:           stream.getServerURL(),
		reqKeyspaceGroupID:  req.reqKeyspaceGroupID,
		respKeyspaceGroupID: result.respKeyspaceGroupID,
		respReceivedAt:      recvNow,
		physical:            result.physical,
		logical:             result.logical,
		sourceStreamID:      stream.streamID,
	}
	// `logical` is the largest ts's logical part here, we need to do the subtracting before we finish each TSO request.
	firstLogical := result.logical - int64(result.count) + 1
	// Do the check before releasing the token.
	td.checkMonotonicity(req.hasBeforeTSO, &req.beforeTSO, &curTSOInfo, firstLogical)
	td.doneCollectedRequests(tbc, result.physical, firstLogical, stream.streamID)
}

func tsoRequestFinisher(physical, firstLogical int64, streamID string) batch.FinisherFunc[*Request] {
	return func(idx int, tsoReq *Request, err error) {
		// Retrieve the request context before the request is done to trace without race.
		requestCtx := tsoReq.requestCtx
		tsoReq.physical, tsoReq.logical = physical, firstLogical+int64(idx)
		tsoReq.streamID = streamID
		tsoReq.TryDone(err)
		if trace.IsEnabled() {
			trace.StartRegion(requestCtx, "pdclient.tsoReqDequeue").End()
		}
	}
}

func (*tsoDispatcher) finishRequestsDirect(
	tbc *batch.Controller[*Request], physical, firstLogical int64, streamID string, err error,
) {
	requests := tbc.GetCollectedRequests()
	if trace.IsEnabled() {
		for idx, tsoReq := range requests {
			requestCtx := tsoReq.requestCtx
			tsoReq.physical, tsoReq.logical = physical, firstLogical+int64(idx)
			tsoReq.streamID = streamID
			tsoReq.TryDone(err)
			trace.StartRegion(requestCtx, "pdclient.tsoReqDequeue").End()
		}
	} else {
		for idx, tsoReq := range requests {
			tsoReq.physical, tsoReq.logical = physical, firstLogical+int64(idx)
			tsoReq.streamID = streamID
			tsoReq.TryDone(err)
		}
	}
	tbc.Reset()
}

func (td *tsoDispatcher) cancelCollectedRequests(tbc *batch.Controller[*Request], streamID string, err error) {
	td.tokenCh <- struct{}{}
	td.finishRequestsDirect(tbc, 0, 0, streamID, err)
}

func (td *tsoDispatcher) doneCollectedRequests(tbc *batch.Controller[*Request], physical, firstLogical int64, streamID string) {
	td.tokenCh <- struct{}{}
	td.finishRequestsDirect(tbc, physical, firstLogical, streamID, nil)
}

// checkMonotonicity checks whether the monotonicity of the TSO allocation is violated.
// It asserts (curTSOInfo, firstLogical) must be larger than lastTSOInfo, and updates td.latestTSO if it grows.
//
// Note that when concurrent RPC is enabled, the lastTSOInfo may not be the latest value stored in td.latestTSO
// field. Instead, it's the value that was loaded just before the current RPC request's beginning. The reason is,
// if two requests processing time has overlap, they don't have a strong order, and the later-finished one may be
// allocated later (with larger value) than another. We only need to guarantee request A returns larger ts than B
// if request A *starts* after request B *finishes*.
func (td *tsoDispatcher) checkMonotonicity(
	hasLastTSO bool, lastTSOInfo *tsoInfo, curTSOInfo *tsoInfo, firstLogical int64,
) {
	if hasLastTSO {
		if lastTSOInfo.respKeyspaceGroupID != curTSOInfo.respKeyspaceGroupID {
			log.Info("[tso] keyspace group changed",
				zap.Uint32("old-group-id", lastTSOInfo.respKeyspaceGroupID),
				zap.Uint32("new-group-id", curTSOInfo.respKeyspaceGroupID))
		}
		// The TSO we get is a range like [largestLogical-count+1, largestLogical], so we save the last TSO's largest logical
		// to compare with the new TSO's first logical. For example, if we have a TSO resp with logical 10, count 5, then
		// all TSOs we get will be [6, 7, 8, 9, 10]. latestTSO.logical stores the logical part of the largest ts returned
		// last time.
		if tsoutil.TSLessEqual(curTSOInfo.physical, firstLogical, lastTSOInfo.physical, lastTSOInfo.logical) {
			keyspaceID := td.provider.getServiceDiscovery().GetKeyspaceID()
			log.Panic("[tso] timestamp fallback",
				zap.Uint32("keyspace", keyspaceID),
				zap.String("last-ts", fmt.Sprintf("(%d, %d)", lastTSOInfo.physical, lastTSOInfo.logical)),
				zap.String("cur-ts", fmt.Sprintf("(%d, %d)", curTSOInfo.physical, firstLogical)),
				zap.String("last-tso-server", lastTSOInfo.tsoServer),
				zap.String("cur-tso-server", curTSOInfo.tsoServer),
				zap.Uint32("last-keyspace-group-in-request", lastTSOInfo.reqKeyspaceGroupID),
				zap.Uint32("cur-keyspace-group-in-request", curTSOInfo.reqKeyspaceGroupID),
				zap.Uint32("last-keyspace-group-in-response", lastTSOInfo.respKeyspaceGroupID),
				zap.Uint32("cur-keyspace-group-in-response", curTSOInfo.respKeyspaceGroupID),
				zap.Time("last-response-received-at", lastTSOInfo.respReceivedAt),
				zap.Time("cur-response-received-at", curTSOInfo.respReceivedAt),
				zap.String("last-stream-id", lastTSOInfo.sourceStreamID),
				zap.String("cur-stream-id", curTSOInfo.sourceStreamID))
		}
	}

	td.latestTSOMu.Lock()
	if !td.hasLatestTSO || !tsoutil.TSLessEqual(curTSOInfo.physical, curTSOInfo.logical, td.latestTSO.physical, td.latestTSO.logical) {
		td.latestTSO = *curTSOInfo
		td.hasLatestTSO = true
	}
	td.latestTSOMu.Unlock()
}

// checkTSORPCConcurrency checks configurations about TSO RPC concurrency, and adjust the token count if needed.
// Some other options (EnableTSOFollowerProxy and MaxTSOBatchWaitInterval) may affect the availability of concurrent
// RPC requests. As the dispatcher loop loads MaxTSOBatchWaitInterval in each single circle, pass it directly to this
// function. Other configurations will be loaded within this function when needed.
//
// Behavior of the function:
//   - As concurrent TSO RPC requests is an optimization aiming on the opposite purpose to that of EnableTSOFollowerProxy
//     and MaxTSOBatchWaitInterval, so once either EnableTSOFollowerProxy and MaxTSOBatchWaitInterval is enabled, the
//     concurrency will always be set to 1 no matter how the user configured it.
//   - Normally, this function takes effect in a limited frequency controlled by dispatcherCheckRPCConcurrencyInterval.
//     However, if the RPC concurrency is set to more than 1, and MaxTSOBatchWaitInterval is changed from disabled into
//     enabled (0 -> positive), this function takes effect immediately to disable concurrent RPC requests.
//   - After this function takes effect, the final decision of concurrency and token count will be set to
//     td.rpcConcurrency and td.tokenCount; and tokens available in td.tokenCh will also be adjusted.
func (td *tsoDispatcher) checkTSORPCConcurrency(ctx context.Context, maxBatchWaitInterval time.Duration, now time.Time) error {
	// If we currently enabled concurrent TSO RPC requests, but `maxBatchWaitInterval` is a positive value, it must
	// because that MaxTSOBatchWaitInterval is just enabled. In this case, disable concurrent TSO RPC requests
	// immediately, because MaxTSOBatchWaitInterval and concurrent RPC requests has opposite purpose.
	immediatelyUpdate := td.rpcConcurrency > 1 && maxBatchWaitInterval > 0

	// Allow always updating for test purpose.
	failpoint.Inject("tsoDispatcherAlwaysCheckConcurrency", func() {
		immediatelyUpdate = true
	})

	if !immediatelyUpdate && now.Sub(td.lastCheckConcurrencyTime) < dispatcherCheckRPCConcurrencyInterval {
		return nil
	}
	td.lastCheckConcurrencyTime = now

	newConcurrency := td.provider.getOption().GetTSOClientRPCConcurrency()
	if maxBatchWaitInterval > 0 || td.provider.getOption().GetEnableTSOFollowerProxy() {
		newConcurrency = 1
	}

	if newConcurrency == td.rpcConcurrency {
		return nil
	}

	log.Info("[tso] switching tso rpc concurrency", zap.Int("old", td.rpcConcurrency), zap.Int("new", newConcurrency))
	td.rpcConcurrency = newConcurrency

	// Find a proper token count.
	// When the concurrency is set to 1, there's only 1 token, which means only 1 RPC request can run at the same
	// time.
	// When the concurrency is set to more than 1, the time interval between sending two batches of requests is
	// controlled by an estimation of an average RPC duration. But as the duration of an RPC may jitter in the network,
	// and an RPC request may finish earlier or later. So we allow there to be the actual number of concurrent ongoing
	// request to be fluctuating. So in this case, the token count will be set to 2 times the expected concurrency.
	newTokenCount := newConcurrency
	if newConcurrency > 1 {
		newTokenCount = newConcurrency * 2
	}

	if newTokenCount > td.tokenCount {
		for td.tokenCount < newTokenCount {
			td.tokenCh <- struct{}{}
			td.tokenCount++
		}
	} else if newTokenCount < td.tokenCount {
		for td.tokenCount > newTokenCount {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-td.tokenCh:
			}
			td.tokenCount--
		}
	}
	return nil
}

func (td *tsoDispatcher) isConcurrentRPCEnabled() bool {
	return td.rpcConcurrency > 1
}

// closeContext closes the connection context manager. This is used for testing purpose.
func (td *tsoDispatcher) closeContext(url string) {
	cctx := td.provider.getConnectionCtxMgr()
	cc := cctx.GetConnectionCtx(url)
	cc.Cancel()
}
