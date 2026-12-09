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
	// leaderSwitchedMu protects change notifications used by unpublished stream setup.
	leaderSwitchedMu sync.Mutex
	leaderSwitchedCh chan struct{}
	membersChangedCh chan struct{}
	conCtxMgr        *cctx.Manager[*tsoStream]
	updateConCtxsCh  chan struct{}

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
		leaderSwitchedCh:        make(chan struct{}),
		membersChangedCh:        make(chan struct{}),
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

// scheduleUpdateTSOConnectionCtxs schedules the update of the TSO connection contexts.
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

// getTSOLeaderClientConn returns the TSO leader gRPC client connection.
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
	c.notifyLeaderSwitched()
	log.Info("[tso] switch the tso leader serving url", zap.String("new-url", url))
	// Try to create the TSO dispatcher if it is not created yet.
	c.tryCreateTSODispatcher()
	// Update the TSO connection contexts after the dispatcher is ready.
	c.scheduleUpdateTSOConnectionCtxs()
	return nil
}

// updateTSOMembers notifies setup after discovery publishes the new membership.
func (c *Cli) updateTSOMembers() {
	c.leaderSwitchedMu.Lock()
	close(c.membersChangedCh)
	c.membersChangedCh = make(chan struct{})
	c.leaderSwitchedMu.Unlock()
	c.scheduleUpdateTSOConnectionCtxs()
}

func (c *Cli) notifyLeaderSwitched() {
	c.leaderSwitchedMu.Lock()
	close(c.leaderSwitchedCh)
	c.leaderSwitchedCh = make(chan struct{})
	c.leaderSwitchedMu.Unlock()
}

func (c *Cli) leaderSwitched() <-chan struct{} {
	c.leaderSwitchedMu.Lock()
	defer c.leaderSwitchedMu.Unlock()
	return c.leaderSwitchedCh
}

func (c *Cli) memberChanges() <-chan struct{} {
	c.leaderSwitchedMu.Lock()
	defer c.leaderSwitchedMu.Unlock()
	return c.membersChangedCh
}

func (c *Cli) isCurrentTSOTarget(changed <-chan struct{}, proxy bool) bool {
	select {
	case <-changed:
		return false
	default:
		return c.option.GetEnableTSOFollowerProxy() == proxy
	}
}

// watchStreamSetup cancels only unpublished work. Join it before transferring
// stream ownership to the manager so a later notification cannot cancel that stream.
func (c *Cli) watchStreamSetup(ctx context.Context, cancel context.CancelFunc, current, ready func() bool) func() {
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			changed, members, updated := c.leaderSwitched(), c.memberChanges(), c.conCtxMgr.Updated()
			if !current() || ready() {
				cancel()
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case <-changed:
			case <-members:
			case <-updated:
			}
		}
	}()
	return func() { close(stop); <-done }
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
				c.refreshConnectionCtxs(ctx, false)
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
			c.notifyLeaderSwitched()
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

// updateConnectionCtxs lets the dispatcher use any ready stream while background
// recovery continues restoring the selected leader or proxy membership.
func (c *Cli) updateConnectionCtxs(ctx context.Context) bool {
	return c.refreshConnectionCtxs(ctx, true)
}

func (c *Cli) refreshConnectionCtxs(ctx context.Context, usePublished bool) bool {
	if err := c.tryConnectToTSO(ctx, usePublished); err != nil && ctx.Err() == nil {
		log.Warn("[tso] update connection contexts failed", errs.ZapError(err))
	}
	return c.conCtxMgr.Size() > 0
}

func (c *Cli) tryConnectToTSO(ctx context.Context, usePublished bool) error {
	var changesUntil time.Time
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if usePublished && c.conCtxMgr.Size() > 0 {
			return nil
		}
		// A stable healthy attempt may finish after this budget. Only repeated
		// supersession is bounded, starting when the first target is replaced.
		mayRetry := changesUntil.IsZero() || time.Now().Before(changesUntil)
		var err error
		if c.option.GetEnableTSOFollowerProxy() {
			err = c.tryConnectToTSOWithProxy(ctx, usePublished)
		} else {
			err = c.tryConnectToLeader(ctx, usePublished)
		}
		if err != context.Canceled || ctx.Err() != nil {
			return err
		}
		if !mayRetry {
			return context.DeadlineExceeded
		}
		if changesUntil.IsZero() {
			changesUntil = time.Now().Add(c.option.Timeout)
		}
	}
}

func (c *Cli) tryConnectToLeader(ctx context.Context, usePublished bool) error {
	changed := c.leaderSwitched()
	url := c.getLeaderURL()
	current := func() bool { return c.isCurrentTSOTarget(changed, false) }
	ready := func() bool { return c.conCtxMgr.Exist(url) || usePublished && c.conCtxMgr.Size() > 0 }
	var networkErrNum int
	var err error
	timer := time.NewTimer(constants.RetryInterval)
	defer timer.Stop()
	for range constants.MaxRetryTimes {
		if !current() {
			return context.Canceled
		}
		if c.conCtxMgr.Exist(url) {
			c.conCtxMgr.GC(func(other string) bool { return other != url })
			return nil
		}
		timer.Reset(constants.RetryInterval)
		updated := c.conCtxMgr.Updated()
		cctx, cancel := context.WithCancel(ctx)
		stop := c.watchStreamSetup(cctx, cancel, current, ready)
		cc := c.getTSOLeaderClientConn(cctx, url)
		var stream *tsoStream
		if cc != nil && current() && !ready() && cctx.Err() == nil {
			stream, err = c.tsoStreamBuilderFactory.makeBuilder(cc).build(cctx, cancel, c.option.Timeout)
		}
		stop()
		if ready() {
			cancel()
			return nil
		}
		if !current() {
			cancel()
			c.svcDiscovery.ScheduleCheckMemberChanged()
			return context.Canceled
		}
		failpoint.Inject("unreachableNetwork", func() {
			stream = nil
			err = status.Error(codes.Unavailable, "unavailable")
		})
		if stream != nil && err == nil && cctx.Err() == nil {
			failpoint.InjectCall("pauseBeforeBackgroundStoreTSOLeaderStream")
			stored := c.conCtxMgr.CleanAllAndStore(cctx, cancel, url, stream)
			failpoint.InjectCall("notifyAfterBackgroundStoreTSOLeaderStream")
			if !stored {
				cancel()
			}
			return nil
		}
		if cc == nil || c.option.EnableForwarding && errs.IsNetworkError(status.Code(err)) {
			networkErrNum++
		}
		cancel()
		c.svcDiscovery.ScheduleCheckMemberChanged()
		select {
		case <-ctx.Done():
			return err
		case <-timer.C:
		case <-changed:
		case <-updated:
			if ready() {
				return nil
			}
		}
	}
	// A switch during the last retry wait still owes the batch a new target.
	if !current() {
		return context.Canceled
	}
	if networkErrNum == constants.MaxRetryTimes {
		return c.tryConnectToFollower(ctx, url, changed, ready, err)
	}
	return err
}

func (c *Cli) tryConnectToFollower(ctx context.Context, leader string, changed <-chan struct{}, ready func() bool, err error) error {
	until := time.Now().Add(c.option.Timeout)
	for {
		urls := c.svcDiscovery.GetBackupURLs()
		removed := false
		for range urls {
			url := urls[rand.IntN(len(urls))]
			current := func() bool {
				return c.isCurrentTSOTarget(changed, false) && slices.Contains(c.svcDiscovery.GetBackupURLs(), url)
			}
			cctx, cancel := context.WithCancel(ctx)
			stop := c.watchStreamSetup(cctx, cancel, current, ready)
			cc, dialErr := c.svcDiscovery.GetOrCreateGRPCConnWithContext(cctx, url)
			var stream *tsoStream
			if dialErr == nil && current() && !ready() && cctx.Err() == nil {
				healthCtx, healthCancel := context.WithTimeout(cctx, c.option.Timeout)
				resp, healthErr := healthpb.NewHealthClient(cc).Check(healthCtx, &healthpb.HealthCheckRequest{})
				healthCancel()
				if healthErr == nil && resp.GetStatus() == healthpb.HealthCheckResponse_SERVING && current() && !ready() {
					forwardCtx := grpcutil.BuildForwardContext(cctx, leader)
					stream, err = c.tsoStreamBuilderFactory.makeBuilder(cc).build(forwardCtx, cancel, c.option.Timeout)
				}
			}
			stop()
			if ready() {
				cancel()
				return nil
			}
			if !c.isCurrentTSOTarget(changed, false) {
				cancel()
				return context.Canceled
			}
			if !current() {
				cancel()
				removed = true
				break
			}
			if stream != nil && err == nil && cctx.Err() == nil {
				if !c.conCtxMgr.CleanAllAndStore(cctx, cancel, url, stream) {
					cancel()
					return nil
				}
				from, to := tlsutil.TrimHTTPPrefix(leader), tlsutil.TrimHTTPPrefix(url)
				c.wg.Add(1)
				go c.checkLeader(ctx, cancel, from, to, leader)
				metrics.RequestForwarded.WithLabelValues(from, to).Set(1)
				return nil
			}
			cancel()
		}
		if !removed || ctx.Err() != nil || !time.Now().Before(until) {
			return err
		}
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
	changed, members := c.leaderSwitched(), c.memberChanges()
	current := func() bool {
		select {
		case <-members:
			return false
		default:
			return c.isCurrentTSOTarget(changed, true)
		}
	}
	ready := func() bool { return usePublished && c.conCtxMgr.Size() > 0 }
	recoveryCtx, recoveryCancel := context.WithCancel(ctx)
	stop := c.watchStreamSetup(recoveryCtx, recoveryCancel, current, ready)
	defer recoveryCancel()
	defer func() {
		stop()
		if !current() {
			err = context.Canceled
		}
	}()
	tsoStreamBuilders := c.getAllTSOStreamBuilders(recoveryCtx)
	if !current() {
		return context.Canceled
	}
	if recoveryCtx.Err() != nil {
		return recoveryCtx.Err()
	}
	leaderAddr := c.svcDiscovery.GetServingURL()
	// GC the stale one.
	c.conCtxMgr.GC(func(addr string) bool {
		if !current() {
			return false
		}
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
		if !current() || recoveryCtx.Err() != nil {
			cancel()
			return context.Canceled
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
