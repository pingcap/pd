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
	"math/rand/v2"
	"runtime/trace"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"

	"github.com/tikv/pd/client/constants"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/metrics"
	"github.com/tikv/pd/client/opt"
	cctx "github.com/tikv/pd/client/pkg/connectionctx"
	"github.com/tikv/pd/client/pkg/utils/grpcutil"
	"github.com/tikv/pd/client/pkg/utils/tlsutil"
	sd "github.com/tikv/pd/client/servicediscovery"
)

const (
	// defaultMaxTSOBatchSize is the default max size of the TSO request batch.
	defaultMaxTSOBatchSize = 10000
	dispatchRetryDelay     = 50 * time.Millisecond
	dispatchRetryCount     = 2
)

// Client defines the interface of a TSO client.
type Client interface {
	// GetTS gets a timestamp from PD or TSO microservice.
	GetTS(ctx context.Context) (int64, int64, error)
	// GetTSAsync starts a timestamp request without waiting for the result.
	// Wait on the returned future can retry leader changes and closed TSO streams
	// while the request context is active, up to the retry limit.
	GetTSAsync(ctx context.Context) TSFuture
	// GetMinTS gets a timestamp from PD or the minimal timestamp across all keyspace groups from
	// the TSO microservice.
	GetMinTS(ctx context.Context) (int64, int64, error)

	// Deprecated: the Local TSO feature has been deprecated. Regardless of the
	// parameters passed, the behavior of this interface will be equivalent to
	// `GetTS`. If you want to use a separately deployed TSO service,
	// please refer to the deployment of the TSO microservice.
	GetLocalTS(ctx context.Context, _ string) (int64, int64, error)
	// Deprecated: the Local TSO feature has been deprecated. Regardless of the
	// parameters passed, the behavior of this interface will be equivalent to
	// `GetTSAsync`. If you want to use a separately deployed TSO service,
	// please refer to the deployment of the TSO microservice.
	GetLocalTSAsync(ctx context.Context, _ string) TSFuture
}

type recoveryKind uint8

const (
	directRecovery recoveryKind = iota
	forwardingRecovery
	proxyRecovery
)

type pendingRecovery struct {
	url           string
	backupURL     string
	kind          recoveryKind
	cancel        context.CancelFunc
	superseded    bool
	backupRemoved bool
	stopWatch     func()
}

// Cli is the implementation of the TSO client.
type Cli struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	option *opt.Option

	svcDiscovery sd.ServiceDiscovery
	tsoStreamBuilderFactory
	// leaderURL is the URL of the TSO leader.
	leaderURL atomic.Value
	// recoveryMu protects change notifications and unpublished setup cancellation.
	recoveryMu        sync.Mutex
	recoveryChangedCh chan struct{}
	pendingRecoveries map[*pendingRecovery]struct{}
	conCtxMgr         *cctx.Manager[*tsoStream]
	updateConCtxsCh   chan struct{}

	// tsoReqPool is the pool to recycle `*tsoRequest`.
	tsoReqPool *sync.Pool
	// dispatcher is used to dispatch the TSO requests to the channel.
	dispatcher atomic.Pointer[tsoDispatcher]
}

// NewClient returns a new TSO client.
func NewClient(
	ctx context.Context, option *opt.Option,
	svcDiscovery sd.ServiceDiscovery, factory tsoStreamBuilderFactory,
) *Cli {
	ctx, cancel := context.WithCancel(ctx)
	c := &Cli{
		ctx:                     ctx,
		cancel:                  cancel,
		option:                  option,
		svcDiscovery:            svcDiscovery,
		tsoStreamBuilderFactory: factory,
		recoveryChangedCh:       make(chan struct{}),
		pendingRecoveries:       make(map[*pendingRecovery]struct{}),
		conCtxMgr:               newConnectionCtxManager(),
		updateConCtxsCh:         make(chan struct{}, 1),
		tsoReqPool: &sync.Pool{
			New: func() any {
				return &Request{
					done:     make(chan error, 1),
					physical: 0,
					logical:  0,
				}
			},
		},
	}

	c.svcDiscovery.ExecAndAddLeaderSwitchedCallback(c.updateTSOLeaderURL)
	c.svcDiscovery.AddMembersChangedCallback(c.updateTSOMembers)

	return c
}

func (c *Cli) getOption() *opt.Option { return c.option }

func (c *Cli) getServiceDiscovery() sd.ServiceDiscovery { return c.svcDiscovery }

func (c *Cli) getConnectionCtxMgr() *cctx.Manager[*tsoStream] { return c.conCtxMgr }

func (c *Cli) getDispatcher() *tsoDispatcher {
	return c.dispatcher.Load()
}

// GetRequestPool gets the request pool of the TSO client.
func (c *Cli) GetRequestPool() *sync.Pool {
	return c.tsoReqPool
}

// Setup initializes the TSO client.
func (c *Cli) Setup() {
	// Daemon goroutine to update the connectionCtxs periodically and handle the `connectionCtxs` update event.
	c.wg.Add(1)
	go c.connectionCtxsUpdater()
	if err := c.svcDiscovery.CheckMemberChanged(); err != nil {
		log.Warn("[tso] failed to check member changed", errs.ZapError(err))
	}
	c.tryCreateTSODispatcher()
}

// Close closes the TSO client
func (c *Cli) Close() {
	if c == nil {
		return
	}
	log.Info("[tso] closing tso client")

	c.cancel()
	c.wg.Wait()

	log.Info("[tso] close tso client")
	c.getDispatcher().close()
	log.Info("[tso] tso client is closed")
}

// IsClosed reports whether the TSO client has been canceled.
func (c *Cli) IsClosed() bool {
	return c.ctx.Err() != nil
}

// scheduleUpdateTSOConnectionCtxs schedules background connection recovery.
func (c *Cli) scheduleUpdateTSOConnectionCtxs() {
	select {
	case c.updateConCtxsCh <- struct{}{}:
	default:
	}
}

// GetTSORequest gets a TSO request from the pool.
func (c *Cli) GetTSORequest(ctx context.Context) *Request {
	req := c.tsoReqPool.Get().(*Request)
	// Set needed fields in the request before using it.
	req.start = time.Now()
	req.pool = c.tsoReqPool
	req.requestCtx = ctx
	req.clientCtx = c.ctx
	req.physical = 0
	req.logical = 0
	req.streamID = ""
	return req
}

func (c *Cli) getLeaderURL() string {
	url := c.leaderURL.Load()
	if url == nil {
		return ""
	}
	return url.(string)
}

// getTSOLeaderClientConn returns the gRPC client connection for the selected TSO leader URL.
func (c *Cli) getTSOLeaderClientConn(ctx context.Context, url string) *grpc.ClientConn {
	if len(url) == 0 {
		log.Fatal("[tso] the tso leader should exist")
	}
	cc, err := c.svcDiscovery.GetOrCreateGRPCConnWithContext(ctx, url)
	if err != nil {
		log.Warn("[tso] failed to get tso leader client connection",
			zap.String("serving-url", url),
			errs.ZapError(err),
		)
		return nil
	}
	return cc
}

// newConnectionCtxManager creates the manager of TSO streams. An evicted stream fails its
// pending requests with a retryable error, so that callers like GetTS retry them on another
// stream at once.
func newConnectionCtxManager() *cctx.Manager[*tsoStream] {
	return cctx.NewManagerWithEvictHook((*tsoStream).markEvicted)
}

func (c *Cli) updateTSOLeaderURL(url string) error {
	c.leaderURL.Store(url)
	c.notifyRecoveryChanged()
	log.Info("[tso] switch the tso leader serving url", zap.String("new-url", url))
	// Try to create the TSO dispatcher if it is not created yet.
	c.tryCreateTSODispatcher()
	// Update the TSO connection contexts after the dispatcher is ready.
	c.scheduleUpdateTSOConnectionCtxs()
	return nil
}

// updateTSOMembers interrupts recovery that depends on the previous membership snapshot.
func (c *Cli) updateTSOMembers() {
	c.recoveryMu.Lock()
	for recovery := range c.pendingRecoveries {
		if recovery.kind == proxyRecovery ||
			recovery.kind == forwardingRecovery && recovery.backupURL != "" && !slices.Contains(c.svcDiscovery.GetBackupURLs(), recovery.backupURL) {
			if recovery.kind == forwardingRecovery {
				recovery.backupRemoved = true
			} else {
				recovery.superseded = true
			}
			recovery.cancel()
		}
	}
	close(c.recoveryChangedCh)
	c.recoveryChangedCh = make(chan struct{})
	c.recoveryMu.Unlock()
	c.scheduleUpdateTSOConnectionCtxs()
}

// notifyRecoveryChanged wakes up every goroutine waiting on the channel returned by
// recoveryChanged. Call it after changing the leader URL or proxy mode.
func (c *Cli) notifyRecoveryChanged() {
	c.recoveryMu.Lock()
	defer c.recoveryMu.Unlock()
	leaderURL := c.getLeaderURL()
	for recovery := range c.pendingRecoveries {
		if recovery.url != leaderURL || (recovery.kind == proxyRecovery) != c.option.GetEnableTSOFollowerProxy() {
			recovery.superseded = true
			recovery.cancel()
		}
	}
	close(c.recoveryChangedCh)
	c.recoveryChangedCh = make(chan struct{})
}

func (c *Cli) trackRecovery(ctx context.Context, cancel context.CancelFunc, url string, kind recoveryKind, ready func() bool) *pendingRecovery {
	c.recoveryMu.Lock()
	defer c.recoveryMu.Unlock()
	if c.getLeaderURL() != url || c.option.GetEnableTSOFollowerProxy() != (kind == proxyRecovery) {
		return nil
	}
	recovery := &pendingRecovery{url: url, kind: kind, cancel: cancel}
	c.pendingRecoveries[recovery] = struct{}{}
	stop, done := make(chan struct{}), make(chan struct{})
	updated := c.conCtxMgr.Updated()
	recovery.stopWatch = func() {
		close(stop)
		<-done
	}
	go func() {
		defer close(done)
		for {
			if ready() {
				cancel()
				return
			}
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			case <-updated:
				updated = c.conCtxMgr.Updated()
			}
		}
	}()
	return recovery
}

func (c *Cli) finishRecovery(ctx context.Context, recovery *pendingRecovery) (valid, superseded bool) {
	recovery.stopWatch()
	c.recoveryMu.Lock()
	defer c.recoveryMu.Unlock()
	delete(c.pendingRecoveries, recovery)
	superseded = recovery.superseded || c.getLeaderURL() != recovery.url || c.option.GetEnableTSOFollowerProxy() != (recovery.kind == proxyRecovery)
	if recovery.kind == forwardingRecovery && recovery.backupURL != "" && !slices.Contains(c.svcDiscovery.GetBackupURLs(), recovery.backupURL) {
		recovery.backupRemoved = true
	}
	return ctx.Err() == nil && !superseded && !recovery.backupRemoved, superseded
}

// recoveryChanged returns a channel closed by the next leader, membership or proxy mode change.
// Get the channel before reading recovery state so that a change in between is not missed.
func (c *Cli) recoveryChanged() <-chan struct{} {
	c.recoveryMu.Lock()
	defer c.recoveryMu.Unlock()
	return c.recoveryChangedCh
}

// backupClientConn gets a grpc client connection of the current reachable and healthy
// backup service endpoints randomly. Backup service endpoints are followers in a
// quorum-based cluster or secondaries in a primary/secondary configured cluster.
func (c *Cli) backupClientConn(ctx context.Context, recovery *pendingRecovery) (*grpc.ClientConn, string) {
	urls := c.svcDiscovery.GetBackupURLs()
	if len(urls) < 1 {
		return nil, ""
	}
	var (
		cc  *grpc.ClientConn
		err error
	)
	for range urls {
		url := urls[rand.IntN(len(urls))]
		c.recoveryMu.Lock()
		recovery.backupURL = url
		// Recheck after registering the target so a removal before registration
		// cannot leave an obsolete dial or health check running.
		if !slices.Contains(c.svcDiscovery.GetBackupURLs(), url) {
			recovery.backupRemoved = true
			recovery.cancel()
		}
		c.recoveryMu.Unlock()
		if ctx.Err() != nil {
			return nil, ""
		}
		if cc, err = c.svcDiscovery.GetOrCreateGRPCConnWithContext(ctx, url); err != nil {
			continue
		}
		healthCtx, healthCancel := context.WithTimeout(ctx, c.option.Timeout)
		resp, err := healthpb.NewHealthClient(cc).Check(healthCtx, &healthpb.HealthCheckRequest{Service: ""})
		healthCancel()
		if err == nil && resp.GetStatus() == healthpb.HealthCheckResponse_SERVING {
			return cc, url
		}
	}
	return nil, ""
}

// connectionCtxsUpdater updates the `connectionCtxs` regularly.
func (c *Cli) connectionCtxsUpdater() {
	defer c.wg.Done()
	log.Info("[tso] start tso connection contexts updater")

	var updateTicker = &time.Ticker{}
	setNewUpdateTicker := func(interval time.Duration) {
		if updateTicker.C != nil {
			updateTicker.Stop()
		}
		if interval == 0 {
			updateTicker = &time.Ticker{}
		} else {
			updateTicker = time.NewTicker(interval)
		}
	}
	// If the TSO Follower Proxy is enabled, set the update interval to the member update interval.
	if c.option.GetEnableTSOFollowerProxy() {
		setNewUpdateTicker(sd.MemberUpdateInterval)
	}
	// Set to nil before returning to ensure that the existing ticker can be GC.
	defer setNewUpdateTicker(0)

	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	var updateDone chan struct{}
	updatePending := true
	for {
		if updatePending && updateDone == nil {
			updatePending = false
			done := make(chan struct{})
			updateDone = done
			go func() {
				defer close(done)
				c.recoverConnectionCtxs(ctx, false)
			}()
		}
		select {
		case <-ctx.Done():
			if updateDone != nil {
				<-updateDone
			}
			log.Info("[tso] exit tso connection contexts updater")
			return
		case <-c.option.EnableTSOFollowerProxyCh:
			// Wake retry waits and cancel only unpublished work for the old mode.
			c.notifyRecoveryChanged()
			updatePending = true
			enableTSOFollowerProxy := c.option.GetEnableTSOFollowerProxy()
			log.Info("[tso] tso follower proxy status changed",
				zap.Bool("enable", enableTSOFollowerProxy))
			if enableTSOFollowerProxy && updateTicker.C == nil {
				// Because the TSO Follower Proxy is enabled,
				// the periodic check needs to be performed.
				setNewUpdateTicker(sd.MemberUpdateInterval)
				failpoint.Inject("speedUpTsoDispatcherUpdateInterval", func() {
					setNewUpdateTicker(10 * time.Millisecond)
				})
			} else if !enableTSOFollowerProxy && updateTicker.C != nil {
				// Because the TSO Follower Proxy is disabled,
				// the periodic check needs to be turned off.
				setNewUpdateTicker(0)
			}
		case <-updateTicker.C:
			// Triggered periodically when the TSO Follower Proxy is enabled.
			updatePending = true
		case <-c.updateConCtxsCh:
			// Triggered by the leader/follower change.
			updatePending = true
		case <-updateDone:
			updateDone = nil
		}
	}
}

// updateConnectionCtxs will choose the proper way to update the connections.
func (c *Cli) updateConnectionCtxs(ctx context.Context) bool {
	return c.recoverConnectionCtxs(ctx, true)
}

func (c *Cli) recoverConnectionCtxs(ctx context.Context, usePublished bool) bool {
	var retryDeadline time.Time
	for {
		if usePublished && c.conCtxMgr.Size() > 0 {
			return true
		}
		mayRetry := retryDeadline.IsZero() || time.Now().Before(retryDeadline)
		if err := c.tryUpdateConnectionCtxs(ctx, &retryDeadline, usePublished); err != context.Canceled || ctx.Err() != nil {
			return c.conCtxMgr.Size() > 0
		}
		if !c.allowRecoveryRetry(&retryDeadline) && !mayRetry {
			return false
		}
	}
}

func (c *Cli) tryUpdateConnectionCtxs(ctx context.Context, retryDeadline *time.Time, usePublished bool) error {
	var err error
	if c.option.GetEnableTSOFollowerProxy() {
		err = c.tryConnectToTSOWithProxy(ctx, usePublished)
	} else {
		err = c.tryConnectToTSO(ctx, retryDeadline, usePublished)
	}
	if err != nil && err != context.Canceled {
		log.Warn("[tso] update connection contexts failed", errs.ZapError(err))
	}
	return err
}

// allowRecoveryRetry bounds target changes without charging a slow stable target
// against recovery for the first new target.
func (c *Cli) allowRecoveryRetry(deadline *time.Time) bool {
	if deadline.IsZero() {
		*deadline = time.Now().Add(c.option.Timeout)
	}
	return time.Now().Before(*deadline)
}

// tryConnectToTSO will try to connect to the TSO leader. If the connection becomes unreachable
// and enableForwarding is true, it will create a new connection to a follower to do the forwarding,
// while a new daemon will be created also to switch back to a normal leader connection ASAP the
// connection comes back to normal.
func (c *Cli) tryConnectToTSO(ctx context.Context, retryDeadline *time.Time, usePublished bool) error {
	var (
		networkErrNum uint64
		err           error
		stream        *tsoStream
		url           string
		cc            *grpc.ClientConn
	)

	timer := time.NewTimer(constants.RetryInterval)
	defer timer.Stop()
	// Retry several times before falling back to the follower when the network problem happens
	for attempts := 0; attempts < constants.MaxRetryTimes; {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Let the updater process the pending option change and use proxy recovery.
		if c.option.GetEnableTSOFollowerProxy() {
			return context.Canceled
		}
		// The next attempt starts one interval after this one starts, or earlier if the leader
		// switches, so a slow attempt does not add a full interval on top of itself.
		timer.Reset(constants.RetryInterval)
		recoveryChanged := c.recoveryChanged()
		updated := c.conCtxMgr.Updated()
		cctx, cancel := context.WithCancel(ctx)
		target := c.getLeaderURL()
		recovery := c.trackRecovery(cctx, cancel, target, directRecovery, func() bool {
			return c.conCtxMgr.Exist(target) || usePublished && c.conCtxMgr.Size() > 0
		})
		if recovery == nil {
			cancel()
			if !c.allowRecoveryRetry(retryDeadline) {
				return context.DeadlineExceeded
			}
			continue
		}
		previousURL := url
		url = recovery.url
		mayRetry := retryDeadline.IsZero() || time.Now().Before(*retryDeadline)
		if url != previousURL {
			// Attempt the selected target before deciding whether a failure may be retried.
			if previousURL != "" || !retryDeadline.IsZero() {
				mayRetry = c.allowRecoveryRetry(retryDeadline)
			}
			attempts, networkErrNum = 0, 0
		}
		if c.conCtxMgr.Exist(url) {
			c.finishRecovery(cctx, recovery)
			cancel()
			// Just trigger the clean up of the stale connection contexts.
			c.conCtxMgr.GC(func(curURL string) bool { return curURL != url })
			return nil
		}
		cc = c.getTSOLeaderClientConn(cctx, url)
		// Another recovery can publish a leader stream while the lookup is blocked.
		streamExists := c.conCtxMgr.Exist(url)
		if cc != nil && !streamExists && cctx.Err() == nil {
			stream, err = c.tsoStreamBuilderFactory.makeBuilder(cc).build(cctx, cancel, c.option.Timeout)
		}
		valid, superseded := c.finishRecovery(cctx, recovery)
		if c.conCtxMgr.Exist(url) || usePublished && c.conCtxMgr.Size() > 0 {
			cancel()
			return nil
		}
		if superseded {
			cancel()
			stream = nil
			err = context.Canceled
			c.svcDiscovery.ScheduleCheckMemberChanged()
			if !c.allowRecoveryRetry(retryDeadline) && !mayRetry {
				return context.DeadlineExceeded
			}
			continue
		}
		if valid && streamExists {
			cancel()
			return nil
		}
		if !valid {
			cancel()
			stream = nil
			// Preserve build timeout status for the forwarding retry budget.
			if err == nil {
				err = status.FromContextError(cctx.Err()).Err()
			}
		}
		if cc != nil {
			failpoint.Inject("unreachableNetwork", func() {
				stream = nil
				err = status.New(codes.Unavailable, "unavailable").Err()
			})
			if stream != nil && err == nil {
				failpoint.InjectCall("pauseBeforeBackgroundStoreTSOLeaderStream")
				stored := c.conCtxMgr.CleanAllAndStore(cctx, cancel, url, stream)
				failpoint.InjectCall("notifyAfterBackgroundStoreTSOLeaderStream")
				if !stored {
					cancel()
				}
				return nil
			}

			if err != nil && c.option.EnableForwarding {
				if rpcErr, ok := status.FromError(err); ok && errs.IsNetworkError(rpcErr.Code()) {
					networkErrNum++
				}
			}
		} else {
			networkErrNum++
		}
		cancel()
		if !mayRetry {
			return context.DeadlineExceeded
		}
		attempts++
		// Refresh failed attempts before waiting so a leader change can interrupt
		// the retry interval. The dispatcher can use existing follower streams
		// while the updater restores a direct leader stream.
		c.svcDiscovery.ScheduleCheckMemberChanged()
		select {
		case <-ctx.Done():
			return err
		case <-timer.C:
		case <-updated:
			if c.conCtxMgr.Exist(url) || usePublished && c.conCtxMgr.Size() > 0 {
				return nil
			}
		case <-recoveryChanged:
			// Retry with the new leader without waiting for the interval.
		}
	}

	if networkErrNum != constants.MaxRetryTimes {
		return err
	}
	// Bound backup replacements independently of leader and mode changes, without
	// restarting direct recovery or interrupting a stable backup's slow attempt.
	fallbackDeadline := time.Now().Add(c.option.Timeout)
	for {
		cctx, cancel := context.WithCancel(ctx)
		// Only forward for the leader whose direct attempts exhausted the retry budget.
		recovery := c.trackRecovery(cctx, cancel, url, forwardingRecovery, func() bool {
			return usePublished && c.conCtxMgr.Size() > 0
		})
		if recovery == nil {
			cancel()
			return context.Canceled
		}
		// encounter the network error
		backupClientConn, backupURL := c.backupClientConn(cctx, recovery)
		if backupClientConn != nil {
			log.Info("[tso] fall back to use follower to forward tso stream", zap.String("follower-url", backupURL))
			// create the follower stream
			forwardCtx := grpcutil.BuildForwardContext(cctx, url)
			stream, err = c.tsoStreamBuilderFactory.makeBuilder(backupClientConn).build(forwardCtx, cancel, c.option.Timeout)
		}
		valid, superseded := c.finishRecovery(cctx, recovery)
		if usePublished && c.conCtxMgr.Size() > 0 {
			cancel()
			return nil
		}
		if !valid {
			cancel()
			if superseded {
				return context.Canceled
			}
			if recovery.backupRemoved && ctx.Err() == nil {
				if time.Now().Before(fallbackDeadline) {
					continue
				}
				return context.DeadlineExceeded
			}
			return err
		}
		if backupClientConn != nil && err == nil {
			forwardedHostTrim := tlsutil.TrimHTTPPrefix(url)
			addr := tlsutil.TrimHTTPPrefix(backupURL)
			if !c.conCtxMgr.CleanAllAndStore(cctx, cancel, backupURL, stream) {
				cancel()
				return nil
			}
			// the goroutine is used to check the network and change back to the original stream
			c.wg.Add(1)
			go c.checkLeader(ctx, cancel, forwardedHostTrim, addr, url)
			metrics.RequestForwarded.WithLabelValues(forwardedHostTrim, addr).Set(1)
			return nil
		}
		cancel()
		return err
	}
}

func (c *Cli) checkLeader(
	ctx context.Context,
	forwardCancel context.CancelFunc,
	forwardedHostTrim, addr, url string,
) {
	defer c.wg.Done()
	defer func() {
		// cancel the forward stream
		forwardCancel()
		metrics.RequestForwarded.WithLabelValues(forwardedHostTrim, addr).Set(0)
	}()
	u := c.getLeaderURL()
	cc := c.getTSOLeaderClientConn(ctx, u)
	var healthCli healthpb.HealthClient
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		// the tso leader change, we need to re-establish the stream
		if u != url {
			log.Info("[tso] the tso leader is changed", zap.String("origin", url), zap.String("new", u))
			return
		}
		if healthCli == nil && cc != nil {
			healthCli = healthpb.NewHealthClient(cc)
		}
		if healthCli != nil {
			healthCtx, healthCancel := context.WithTimeout(ctx, c.option.Timeout)
			resp, err := healthCli.Check(healthCtx, &healthpb.HealthCheckRequest{Service: ""})
			failpoint.Inject("unreachableNetwork", func() {
				resp.Status = healthpb.HealthCheckResponse_UNKNOWN
			})
			healthCancel()
			if err == nil && resp.GetStatus() == healthpb.HealthCheckResponse_SERVING {
				// create a stream of the original tso leader
				cctx, cancel := context.WithCancel(ctx)
				stream, err := c.tsoStreamBuilderFactory.makeBuilder(cc).build(cctx, cancel, c.option.Timeout)
				if err == nil && stream != nil {
					log.Info("[tso] recover the original tso stream since the network has become normal", zap.String("url", url))
					if !c.conCtxMgr.CleanAllAndStore(cctx, cancel, url, stream) {
						cancel()
					} else {
						failpoint.InjectCall("afterTSOLeaderStreamRecovery")
					}
					return
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// To ensure we can get the latest tso leader and once it's changed, we can exit this function.
			u = c.getLeaderURL()
			cc = c.getTSOLeaderClientConn(ctx, u)
		}
	}
}

// tryConnectToTSOWithProxy will create multiple streams to all the service endpoints to work as
// a TSO proxy to reduce the pressure of the main serving service endpoint.
func (c *Cli) tryConnectToTSOWithProxy(ctx context.Context, usePublished bool) (err error) {
	forwardedHost := c.getLeaderURL()
	if len(forwardedHost) == 0 {
		return errors.Errorf("cannot find the tso leader")
	}
	recoveryCtx, recoveryCancel := context.WithCancel(ctx)
	recovery := c.trackRecovery(recoveryCtx, recoveryCancel, forwardedHost, proxyRecovery, func() bool {
		return usePublished && c.conCtxMgr.Size() > 0
	})
	if recovery == nil {
		recoveryCancel()
		return context.Canceled
	}
	defer recoveryCancel()
	defer func() {
		valid, superseded := c.finishRecovery(recoveryCtx, recovery)
		if superseded {
			err = context.Canceled
		} else if !valid {
			err = recoveryCtx.Err()
		}
	}()
	tsoStreamBuilders := c.getAllTSOStreamBuilders(recoveryCtx)
	if recoveryCtx.Err() != nil {
		return recoveryCtx.Err()
	}
	leaderAddr := c.svcDiscovery.GetServingURL()
	// GC the stale one.
	c.conCtxMgr.GC(func(addr string) bool {
		_, ok := tsoStreamBuilders[addr]
		if !ok {
			log.Info("[tso] remove the stale tso stream",
				zap.String("addr", addr))
		}
		return !ok
	})
	// Update the missing one.
	for addr, tsoStreamBuilder := range tsoStreamBuilders {
		if c.conCtxMgr.Exist(addr) {
			continue
		}
		log.Info("[tso] try to create tso stream", zap.String("addr", addr))
		cctx, cancel := context.WithCancel(ctx)
		// Do not proxy the leader client.
		if addr != leaderAddr {
			log.Info("[tso] use follower to forward tso stream to do the proxy",
				zap.String("addr", addr))
			cctx = grpcutil.BuildForwardContext(cctx, forwardedHost)
		}
		// Create the TSO stream.
		// A published stream outlives this refresh; cancellation applies only
		// until the build is complete and its result is checked.
		stopCancel := context.AfterFunc(recoveryCtx, cancel)
		stream, err := tsoStreamBuilder.build(cctx, cancel, c.option.Timeout)
		stopCancel()
		if recoveryCtx.Err() != nil {
			cancel()
			return recoveryCtx.Err()
		}
		if err == nil {
			if addr != leaderAddr {
				forwardedHostTrim := tlsutil.TrimHTTPPrefix(forwardedHost)
				addrTrim := tlsutil.TrimHTTPPrefix(addr)
				metrics.RequestForwarded.WithLabelValues(forwardedHostTrim, addrTrim).Set(1)
			}
			if !c.conCtxMgr.Store(cctx, cancel, addr, stream) {
				log.Info("[tso] already exists tso stream", zap.String("addr", addr))
				cancel()
			}
			continue
		}
		log.Error("[tso] create the tso stream failed",
			zap.String("addr", addr), errs.ZapError(err))
		cancel()
	}
	return recoveryCtx.Err()
}

// getAllTSOStreamBuilders returns a TSO stream builder for every service endpoint of TSO leader/followers
// or of keyspace group primary/secondaries.
func (c *Cli) getAllTSOStreamBuilders(ctx context.Context) map[string]tsoStreamBuilder {
	var (
		addrs          = c.svcDiscovery.GetServiceURLs()
		streamBuilders = make(map[string]tsoStreamBuilder, len(addrs))
		cc             *grpc.ClientConn
		err            error
	)
	for _, addr := range addrs {
		if len(addrs) == 0 {
			continue
		}
		if ctx.Err() != nil {
			break
		}
		if cc, err = c.svcDiscovery.GetOrCreateGRPCConnWithContext(ctx, addr); err != nil {
			continue
		}
		healthCtx, healthCancel := context.WithTimeout(ctx, c.option.Timeout)
		resp, err := healthpb.NewHealthClient(cc).Check(healthCtx, &healthpb.HealthCheckRequest{Service: ""})
		healthCancel()
		if err == nil && resp.GetStatus() == healthpb.HealthCheckResponse_SERVING {
			streamBuilders[addr] = c.makeBuilder(cc)
		}
	}
	return streamBuilders
}

// tryCreateTSODispatcher will try to create the TSO dispatcher if it is not created yet.
func (c *Cli) tryCreateTSODispatcher() {
	// The dispatcher is already created.
	if c.getDispatcher() != nil {
		return
	}
	// The TSO leader is not ready.
	url := c.getLeaderURL()
	if len(url) == 0 {
		return
	}
	dispatcher := newTSODispatcher(c.ctx, c)
	c.wg.Add(1)
	go dispatcher.handleDispatcher(&c.wg)
	// Try to set the dispatcher atomically.
	if swapped := c.dispatcher.CompareAndSwap(nil, dispatcher); !swapped {
		dispatcher.close()
	}
}

// DispatchRequest will send the TSO request to the corresponding TSO dispatcher.
// A non-nil error means the caller must complete the request. A nil error means
// push or the dispatcher owns completion, including cancellation and shutdown.
func (c *Cli) DispatchRequest(request *Request) (bool, error) {
	if c.getDispatcher() == nil {
		err := errs.ErrClientGetTSO.FastGenByArgs("tso dispatcher is not ready")
		log.Warn("[tso] dispatch tso request error", errs.ZapError(err))
		c.svcDiscovery.ScheduleCheckMemberChanged()
		// New dispatcher could be created in the meantime, which is retryable.
		return true, err
	}

	defer trace.StartRegion(request.requestCtx, "pdclient.tsoReqEnqueue").End()
	select {
	case <-request.requestCtx.Done():
		// Caller cancelled the request, no need to retry.
		return false, request.requestCtx.Err()
	case <-request.clientCtx.Done():
		// Client is closed, no need to retry.
		return false, request.clientCtx.Err()
	case <-c.ctx.Done():
		// tsoClient is closed due to the service mode switch, which is retryable.
		return true, c.ctx.Err()
	default:
		// This failpoint will increase the possibility that the request is sent to a closed dispatcher.
		failpoint.Inject("delayDispatchTSORequest", func() {
			time.Sleep(time.Second)
		})
		c.getDispatcher().push(request)
	}
	return false, nil
}
