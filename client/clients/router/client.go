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

package router

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net/url"
	"runtime/trace"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/opentracing/opentracing-go"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/routerpb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/metrics"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/batch"
	cctx "github.com/tikv/pd/client/pkg/connectionctx"
	"github.com/tikv/pd/client/pkg/retry"
	sd "github.com/tikv/pd/client/servicediscovery"
)

const (
	// defaultMaxRouterRequestBatchSize is the default max size of the router request batch.
	defaultMaxRouterRequestBatchSize = 10000
	// defaultRouterUnsupportedCooldown is how long an unsupported PD URL is skipped
	// before allowing real traffic to re-probe QueryRegion. Using half of
	// MemberUpdateInterval avoids 60s/60s phase alignment with connectionDaemon;
	// follower recovery takes at most the remaining cooldown plus the next daemon
	// tick (approaching 90s before transport and scheduling time).
	defaultRouterUnsupportedCooldown = sd.MemberUpdateInterval / 2
	// connectionChooseRetryBaseDelay and connectionChooseRetryMaxDelay bound the
	// backoff between retries in dispatcher's connection-selection loop so an
	// unavailable PD does not spin CPU or flood logs.
	connectionChooseRetryBaseDelay = 10 * time.Millisecond
	connectionChooseRetryMaxDelay  = 100 * time.Millisecond
)

var errQueryRegionUnimplemented = status.Error(codes.Unimplemented, "query region is unimplemented")

// Region contains information of a region's meta and its peers.
type Region struct {
	Meta         *metapb.Region
	Leader       *metapb.Peer
	DownPeers    []*metapb.Peer
	PendingPeers []*metapb.Peer
	Buckets      *metapb.Buckets
}

type regionResponse interface {
	GetRegion() *metapb.Region
	GetLeader() *metapb.Peer
	GetDownPeers() []*pdpb.PeerStats
	GetPendingPeers() []*metapb.Peer
	GetBuckets() *metapb.Buckets
}

// ConvertToRegion converts the region response to the region.
func ConvertToRegion(res regionResponse) *Region {
	region := res.GetRegion()
	if region == nil {
		return nil
	}

	r := &Region{
		Meta:         region,
		Leader:       res.GetLeader(),
		PendingPeers: res.GetPendingPeers(),
		Buckets:      res.GetBuckets(),
	}
	for _, s := range res.GetDownPeers() {
		r.DownPeers = append(r.DownPeers, s.Peer)
	}
	return r
}

// convertToRegionCopy converts and deep-copies the region response to a new region.
func convertToRegionCopy(res regionResponse) *Region {
	region := res.GetRegion()
	if region == nil {
		return nil
	}

	r := &Region{
		Meta:    proto.Clone(region).(*metapb.Region),
		Leader:  proto.Clone(res.GetLeader()).(*metapb.Peer),
		Buckets: proto.Clone(res.GetBuckets()).(*metapb.Buckets),
	}
	for _, s := range res.GetDownPeers() {
		r.DownPeers = append(r.DownPeers, proto.Clone(s.Peer).(*metapb.Peer))
	}
	for _, p := range res.GetPendingPeers() {
		r.PendingPeers = append(r.PendingPeers, proto.Clone(p).(*metapb.Peer))
	}

	return r
}

// KeyRange defines a range of keys in bytes.
type KeyRange struct {
	StartKey []byte
	EndKey   []byte
}

// NewKeyRange creates a new key range structure with the given start key and end key bytes.
// Notice: the actual encoding of the key range is not specified here. It should be either UTF-8 or hex.
//   - UTF-8 means the key has already been encoded into a string with UTF-8 encoding, like:
//     []byte{52 56 54 53 54 99 54 99 54 102 50 48 53 55 54 102 55 50 54 99 54 52}, which will later be converted to "48656c6c6f20576f726c64"
//     by using `string()` method.
//   - Hex means the key is just a raw hex bytes without encoding to a UTF-8 string, like:
//     []byte{72, 101, 108, 108, 111, 32, 87, 111, 114, 108, 100}, which will later be converted to "48656c6c6f20576f726c64"
//     by using `hex.EncodeToString()` method.
func NewKeyRange(startKey, endKey []byte) *KeyRange {
	return &KeyRange{startKey, endKey}
}

// EscapeAsUTF8Str returns the URL escaped key strings as they are UTF-8 encoded.
func (r *KeyRange) EscapeAsUTF8Str() (startKeyStr, endKeyStr string) {
	startKeyStr = url.QueryEscape(string(r.StartKey))
	endKeyStr = url.QueryEscape(string(r.EndKey))
	return
}

// EscapeAsHexStr returns the URL escaped key strings as they are hex encoded.
func (r *KeyRange) EscapeAsHexStr() (startKeyStr, endKeyStr string) {
	startKeyStr = url.QueryEscape(hex.EncodeToString(r.StartKey))
	endKeyStr = url.QueryEscape(hex.EncodeToString(r.EndKey))
	return
}

// Client defines the interface of a router client, which includes the methods for obtaining the routing information.
type Client interface {
	// GetRegion gets a region and its leader Peer from PD by key.
	// The region may expire after split. Caller is responsible for caching and
	// taking care of region change.
	// Also, it may return nil if PD finds no Region for the key temporarily,
	// client should retry later.
	GetRegion(ctx context.Context, key []byte, opts ...opt.GetRegionOption) (*Region, error)
	// GetRegionFromMember gets a region from certain members.
	GetRegionFromMember(ctx context.Context, key []byte, memberURLs []string, opts ...opt.GetRegionOption) (*Region, error)
	// GetPrevRegion gets the previous region and its leader Peer of the region where the key is located.
	GetPrevRegion(ctx context.Context, key []byte, opts ...opt.GetRegionOption) (*Region, error)
	// GetRegionByID gets a region and its leader Peer from PD by id.
	GetRegionByID(ctx context.Context, regionID uint64, opts ...opt.GetRegionOption) (*Region, error)
	// ScanRegions gets a list of regions, starts from the region that contains key.
	// Limit limits the maximum number of regions returned. It returns all the regions in the given range if limit <= 0.
	// If a region has no leader, corresponding leader will be placed by a peer
	// with empty value (PeerID is 0).
	//
	// Deprecated: use BatchScanRegions instead.
	ScanRegions(ctx context.Context, key, endKey []byte, limit int, opts ...opt.GetRegionOption) ([]*Region, error)
	// BatchScanRegions gets a list of regions, starts from the region that contains key.
	// Limit limits the maximum number of regions returned. It returns all the regions in the given ranges if limit <= 0.
	// If a region has no leader, corresponding leader will be placed by a peer
	// with empty value (PeerID is 0).
	// The returned regions are flattened, even there are key ranges located in the same region, only one region will be returned.
	BatchScanRegions(ctx context.Context, keyRanges []KeyRange, limit int, opts ...opt.GetRegionOption) ([]*Region, error)
}

// Cli is the implementation of the router client.
type Cli struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	option *opt.Option

	svcDiscovery sd.ServiceDiscovery
	// leaderMu serializes leaderURL updates so SyncLeaderURL / UpdateLeaderURL
	// cannot overwrite a newer leader URL with a stale read.
	leaderMu sync.Mutex
	// leaderURL is the URL of the router leader.
	leaderURL atomic.Value
	// conCtxMgr is used to store the context of the router stream connection(s).
	conCtxMgr *cctx.Manager[pdpb.PD_QueryRegionClient]
	// updateConnectionCh is used to trigger the connection update actively.
	updateConnectionCh chan struct{}

	// msDiscovery is the service discovery for the router service.
	msDiscovery sd.ServiceDiscovery
	// msConCtxMgr is used to store the context of the router service stream connection.
	msConCtxMgr *cctx.Manager[routerpb.Router_QueryRegionClient]
	// bo is the backoffer for the router client.
	bo *retry.Backoffer

	reqPool         *sync.Pool
	requestCh       chan *Request
	batchController *batch.Controller[*Request]

	// unsupportedPDURLs records PD member URLs that returned codes.Unimplemented
	// for QueryRegion along with their cooldown expiration time. A nil pointer
	// uniquely represents the empty map. Mutations are owned exclusively by the
	// dispatcher goroutine, which publishes immutable copy-on-write snapshots via
	// Store for lock-free concurrent readers.
	unsupportedPDURLs atomic.Pointer[map[string]time.Time]
}

// NewClient returns a new router client.
// Callers own forwarding leader-switch and member-change notifications from
// svcDiscovery / msDiscovery via SyncLeaderURL and ScheduleUpdateConnection.
func NewClient(
	ctx context.Context,
	svcDiscovery sd.ServiceDiscovery,
	msDiscovery sd.ServiceDiscovery,
	option *opt.Option,
) *Cli {
	ctx, cancel := context.WithCancel(ctx)
	c := &Cli{
		ctx:                ctx,
		cancel:             cancel,
		svcDiscovery:       svcDiscovery,
		option:             option,
		conCtxMgr:          cctx.NewManager[pdpb.PD_QueryRegionClient](),
		updateConnectionCh: make(chan struct{}, 1),
		msConCtxMgr:        cctx.NewManager[routerpb.Router_QueryRegionClient](),
		msDiscovery:        msDiscovery,
		bo: retry.InitialBackoffer(
			sd.UpdateMemberBackOffBaseTime,
			sd.UpdateMemberMaxBackoffTime,
			sd.UpdateMemberTimeout,
		),
		reqPool: &sync.Pool{
			New: func() any {
				return &Request{
					done: make(chan error, 1),
				}
			},
		},
		requestCh: make(chan *Request, defaultMaxRouterRequestBatchSize*2),
		batchController: batch.NewController(
			defaultMaxRouterRequestBatchSize,
			requestFinisher(nil, nil),
			metrics.QueryRegionBestBatchSize,
		),
	}
	c.leaderURL.Store(svcDiscovery.GetServingURL())

	c.wg.Add(2)
	go c.connectionDaemon()
	go c.dispatcher()

	return c
}

func (c *Cli) newRequest(ctx context.Context, op opt.GetRegionOp) *Request {
	req := c.reqPool.Get().(*Request)
	req.requestCtx = ctx
	req.clientCtx = c.ctx
	// Reset the request fields before using it.
	req.key = nil
	req.prevKey = nil
	req.id = 0
	req.options = op
	req.region = nil
	// Initialize the runtime fields.
	req.start = time.Now()
	req.pool = c.reqPool

	return req
}

func finishRegionRequest(req *Request, regionResp *pdpb.RegionResponse, err error) {
	defer trace.StartRegion(req.requestCtx, "pdclient.regionReqDone").End()
	if err != nil {
		req.tryDone(err)
		return
	}
	if regionResp != nil {
		// Since the region results may be modified by the requester,
		// we need to ensure each region result returned is unique.
		req.region = convertToRegionCopy(regionResp)
		// NeedBuckets is a batch-wide flag in the QueryRegion request, so the
		// response may carry buckets for a region even when this particular
		// request did not ask for them. Drop them here to match the
		// per-request semantics of the unary GetRegion path.
		if req.region != nil && !req.options.NeedBuckets {
			req.region.Buckets = nil
		}
	}
	req.tryDone(nil)
}

// requestFinisher completes requests, or collects misses for a leader retry when
// missingRequests is non-nil. In that case, a nil response retries the whole batch.
func requestFinisher(resp *pdpb.QueryRegionResponse, missingRequests *[]*Request) batch.FinisherFunc[*Request] {
	var cursor struct {
		keyIdx, prevKeyIdx int
	}
	return func(_ int, req *Request, err error) {
		if err != nil {
			finishRegionRequest(req, nil, err)
			return
		}
		// Without a retry collector, a nil response without an error indicates
		// an abnormal situation (e.g., timeout or connection issue).
		if resp == nil && missingRequests == nil {
			finishRegionRequest(req, nil, errs.ErrClientRouterConnectionTimeout)
			return
		}
		var id uint64
		if req.key != nil {
			if cursor.keyIdx < len(resp.GetKeyIdMap()) {
				id = resp.GetKeyIdMap()[cursor.keyIdx]
				cursor.keyIdx++
			}
		} else if req.prevKey != nil {
			if cursor.prevKeyIdx < len(resp.GetPrevKeyIdMap()) {
				id = resp.GetPrevKeyIdMap()[cursor.prevKeyIdx]
				cursor.prevKeyIdx++
			}
		} else {
			id = req.id
		}
		var regionResp *pdpb.RegionResponse
		if id != 0 {
			regionResp = resp.GetRegionsById()[id]
		}
		if missingRequests != nil && regionResp.GetRegion() == nil {
			*missingRequests = append(*missingRequests, req)
			return
		}
		finishRegionRequest(req, regionResp, nil)
	}
}

func (c *Cli) cancelCollectedRequests(err error) {
	c.batchController.FinishCollectedRequests(requestFinisher(nil, nil), err)
}

func (c *Cli) doneCollectedRequests(resp *pdpb.QueryRegionResponse) {
	c.batchController.FinishCollectedRequests(requestFinisher(resp, nil), nil)
}

// Close closes the router client.
func (c *Cli) Close() {
	if c == nil {
		return
	}
	log.Info("[router] closing router client")

	c.cancel()
	c.wg.Wait()

	log.Info("[router] router client is closed")
}

func (c *Cli) getLeaderURL() string {
	url := c.leaderURL.Load()
	if url == nil {
		return ""
	}
	return url.(string)
}

// SyncLeaderURL refreshes the cached leader URL from svcDiscovery under
// leaderMu and schedules a connection refresh if the leader changed.
func (c *Cli) SyncLeaderURL() error {
	c.leaderMu.Lock()
	url := c.svcDiscovery.GetServingURL()
	oldURL := c.getLeaderURL()
	if oldURL == url {
		c.leaderMu.Unlock()
		return nil
	}
	c.leaderURL.Store(url)
	c.leaderMu.Unlock()
	c.ScheduleUpdateConnection()

	log.Info("[router] switch the router leader serving url",
		zap.String("old-url", oldURL), zap.String("new-url", url))
	return nil
}

// getLeaderClientConn returns the leader gRPC client connection.
func (c *Cli) getLeaderClientConn() (*grpc.ClientConn, string) {
	url := c.getLeaderURL()
	if len(url) == 0 {
		c.svcDiscovery.ScheduleCheckMemberChanged()
		return nil, ""
	}
	cc, ok := c.svcDiscovery.GetClientConns().Load(url)
	if !ok {
		return nil, url
	}
	return cc.(*grpc.ClientConn), url
}

// getAllClientConns returns all the gRPC client connections including the leader and followers.
func (c *Cli) getAllClientConns() map[string]*grpc.ClientConn {
	conns := make(map[string]*grpc.ClientConn)
	c.svcDiscovery.GetClientConns().Range(func(key, value any) bool {
		url, ok := key.(string)
		if !ok || len(url) == 0 {
			return true
		}
		conn, ok := value.(*grpc.ClientConn)
		if !ok || conn == nil {
			return true
		}
		conns[url] = conn
		return true
	})
	return conns
}

func (c *Cli) getAllMsClientConns() map[string]*grpc.ClientConn {
	if c.msDiscovery == nil {
		return nil
	}
	conns := make(map[string]*grpc.ClientConn)
	c.msDiscovery.GetClientConns().Range(func(key, value any) bool {
		url, ok := key.(string)
		if !ok || len(url) == 0 {
			return true
		}
		conn, ok := value.(*grpc.ClientConn)
		if !ok || conn == nil {
			return true
		}
		conns[url] = conn
		return true
	})
	return conns
}

func unsupportedCooldown() time.Duration {
	cooldown := defaultRouterUnsupportedCooldown
	failpoint.Inject("fastUnsupportedCooldown", func() {
		cooldown = 50 * time.Millisecond
	})
	return cooldown
}

func (c *Cli) supportsQueryRegion(url string) bool {
	if len(url) == 0 {
		return true
	}
	m := c.unsupportedPDURLs.Load()
	if m == nil {
		return true
	}
	until, ok := (*m)[url]
	return !ok || !time.Now().Before(until)
}

func (c *Cli) available() bool {
	if c.unsupportedPDURLs.Load() == nil {
		return true
	}
	return c.supportsQueryRegion(c.getLeaderURL())
}

func (c *Cli) canRoute(op opt.GetRegionOp) bool {
	return c.available() || (op.AllowRouterServiceHandle && c.msConCtxMgr != nil && c.msConCtxMgr.Size() > 0)
}

// markUnsupported records url as unsupported for one cooldown window.
// Only the dispatcher goroutine mutates unsupportedPDURLs.
func (c *Cli) markUnsupported(url string) bool {
	if len(url) == 0 {
		return false
	}
	now := time.Now()
	cooldown := unsupportedCooldown()
	pruneBefore := now.Add(-2 * cooldown)
	old := c.unsupportedPDURLs.Load()
	existed := false
	var next map[string]time.Time
	if old == nil {
		next = make(map[string]time.Time, 1)
	} else {
		_, existed = (*old)[url]
		next = make(map[string]time.Time, len(*old)+1)
		for u, until := range *old {
			if u == url || until.After(pruneBefore) {
				next[u] = until
			}
		}
	}
	next[url] = now.Add(cooldown)
	c.unsupportedPDURLs.Store(&next)
	return !existed
}

// clearUnsupported removes url and prunes stale entries from unsupportedPDURLs.
// Only the dispatcher goroutine mutates unsupportedPDURLs.
func (c *Cli) clearUnsupported(url string) bool {
	if len(url) == 0 {
		return false
	}
	old := c.unsupportedPDURLs.Load()
	if old == nil {
		return false
	}
	now := time.Now()
	pruneBefore := now.Add(-2 * unsupportedCooldown())
	_, hadURL := (*old)[url]
	changed := hadURL
	if !changed {
		for _, until := range *old {
			if !until.After(pruneBefore) {
				changed = true
				break
			}
		}
	}
	if !changed {
		return false
	}
	var next map[string]time.Time
	for u, until := range *old {
		if u == url || !until.After(pruneBefore) {
			continue
		}
		if next == nil {
			next = make(map[string]time.Time, len(*old))
		}
		next[u] = until
	}
	var nextPtr *map[string]time.Time
	if len(next) > 0 {
		nextPtr = &next
	}
	c.unsupportedPDURLs.Store(nextPtr)
	return hadURL
}

// ScheduleUpdateConnection is used to schedule an update to the connection(s).
func (c *Cli) ScheduleUpdateConnection() {
	select {
	case c.updateConnectionCh <- struct{}{}:
	default:
	}
}

// connectionDaemon is used to update the router leader/primary/backup connection(s) in background.
// It aims to provide a seamless connection updating for the router client to keep providing the
// router service without interruption.
func (c *Cli) connectionDaemon() {
	defer c.wg.Done()
	updaterCtx, updaterCancel := context.WithCancel(c.ctx)
	defer updaterCancel()
	updateTicker := time.NewTicker(sd.MemberUpdateInterval)
	defer updateTicker.Stop()

	log.Info("[router] connection daemon is started")
	for {
		c.updateConnection(updaterCtx)
		c.updateMsConnection(updaterCtx)
		select {
		case <-updaterCtx.Done():
			log.Info("[router] connection daemon is exiting")
			return
		case <-c.option.EnableFollowerHandleCh:
			enableFollowerHandle := c.option.GetEnableFollowerHandle()
			log.Info("[router] follower handle status changed",
				zap.Bool("enable", enableFollowerHandle))
		case <-updateTicker.C:
			// Triggered periodically.
		case <-c.updateConnectionCh:
			// Triggered by the leader/follower change.
		}
	}
}

func (c *Cli) updateMsConnection(ctx context.Context) {
	if c.msDiscovery == nil {
		return
	}
	conns := c.getAllMsClientConns()
	if len(conns) == 0 {
		log.Debug("[router] no router service node found")
		return
	}
	// Add the missing router service stream connections.
	for url, conn := range conns {
		if c.msConCtxMgr.Exist(url) {
			log.Debug("[router] the router service remains unchanged", zap.String("url", url))
			continue
		}
		cctx, cancel := context.WithCancel(ctx)
		stream, err := c.newMsQueryRegionStream(cctx, cancel, conn)
		if err != nil {
			log.Warn("[router] failed to create the router service stream connection", errs.ZapError(err))
			cancel()
			continue
		}
		// Store the stream connection context if it is successfully created.
		if stream != nil {
			if !c.msConCtxMgr.Store(cctx, cancel, url, stream) {
				log.Info("[router] already exists router service stream connection", zap.String("url", url))
				cancel()
				continue
			}
			log.Info("[router] successfully established the router service stream connection", zap.String("url", url))
		} else {
			log.Warn("[router] failed to create the router service stream connection")
			cancel()
		}
	}
	// Remove the stale follower router stream connections.
	c.msConCtxMgr.GC(func(url string) bool {
		if _, ok := conns[url]; !ok {
			log.Info("[router] release the stale router service stream connection", zap.String("url", url))
			return true
		}
		return false
	})
}

// updateConnection is used to get the leader client connection and update the connection context if it does not exist before.
func (c *Cli) updateConnection(ctx context.Context) {
	leaderAvailable := c.available()
	var (
		cc  *grpc.ClientConn
		url string
	)
	if leaderAvailable {
		cc, url = c.getLeaderClientConn()
	}
	if !leaderAvailable || !c.supportsQueryRegion(url) {
		if len(url) == 0 {
			url = c.getLeaderURL()
		}
		log.Debug("[router] skip leader router stream connection during cooldown", zap.String("url", url))
	} else if cc == nil || len(url) == 0 {
		log.Warn("[router] got an invalid leader client connection", zap.String("url", url))
	} else if c.conCtxMgr.Exist(url) {
		log.Debug("[router] the router leader remains unchanged", zap.String("url", url))
	} else {
		cctx, cancel := context.WithCancel(ctx)
		stream, err := c.newPDQueryRegionStream(cctx, cancel, cc)
		if err != nil {
			log.Error("[router] failed to create the leader router stream connection", errs.ZapError(err))
		}
		// Store the stream connection context if it is successfully created.
		if stream != nil {
			if !c.conCtxMgr.Store(cctx, cancel, url, stream) {
				log.Info("[router] already exists leader router stream connection", zap.String("url", url))
				cancel()
			} else if !c.supportsQueryRegion(url) {
				c.conCtxMgr.Release(url)
			} else {
				log.Info("[router] successfully established the leader router stream connection", zap.String("url", url))
			}
		} else {
			log.Warn("[router] failed to create the leader router stream connection")
			cancel()
		}
	}
	// If enabled the follower handle, we need to update the follower router stream connections as well.
	if c.option.GetEnableFollowerHandle() {
		conns := c.getAllClientConns()
		if len(conns) == 0 {
			log.Warn("[router] no router node found")
			return
		}
		// Add the missing follower router stream connections.
		for url, conn := range conns {
			if !leaderAvailable {
				break
			}
			if !c.supportsQueryRegion(url) {
				continue
			}
			if c.conCtxMgr.Exist(url) {
				log.Debug("[router] the router node remains unchanged", zap.String("url", url))
				continue
			}
			cctx, cancel := context.WithCancel(ctx)
			stream, err := c.newPDQueryRegionStream(cctx, cancel, conn)
			if err != nil {
				log.Error("[router] failed to create the router stream connection", errs.ZapError(err))
				cancel()
				continue
			}
			// Store the stream connection context if it is successfully created.
			if stream != nil {
				if !c.conCtxMgr.Store(cctx, cancel, url, stream) {
					log.Info("[router] already exists router stream connection", zap.String("url", url))
					cancel()
					continue
				}
				if !c.supportsQueryRegion(url) {
					c.conCtxMgr.Release(url)
					continue
				}
				log.Info("[router] successfully established the router stream connection", zap.String("url", url))
			} else {
				log.Warn("[router] failed to create the router stream connection")
				cancel()
			}
		}
		// Remove the stale follower router stream connections.
		c.conCtxMgr.GC(func(url string) bool {
			if !c.supportsQueryRegion(url) {
				return true
			}
			if _, ok := conns[url]; !ok {
				log.Info("[router] release the stale router stream connection", zap.String("url", url))
				return true
			}
			return false
		})
	} else {
		// GC all the follower router stream connections.
		c.conCtxMgr.GC(func(url string) bool {
			if !c.supportsQueryRegion(url) {
				return true
			}
			if url != c.getLeaderURL() {
				log.Info("[router] release the non-leader router stream connection", zap.String("url", url))
				return true
			}
			return false
		})
	}
	// TODO: support the forwarding mechanism for the router client.
}

func (c *Cli) newPDQueryRegionStream(
	ctx context.Context,
	cancel context.CancelFunc,
	conn *grpc.ClientConn,
) (pdpb.PD_QueryRegionClient, error) {
	var (
		timer     *time.Timer
		timerDone chan struct{}
	)
	if c.option != nil && c.option.Timeout > 0 {
		timerDone = make(chan struct{})
		timer = time.AfterFunc(c.option.Timeout, func() {
			defer close(timerDone)
			cancel()
		})
	}
	stream, err := pdpb.NewPDClient(conn).QueryRegion(ctx)
	if timer != nil && !timer.Stop() {
		<-timerDone
	}
	return stream, err
}

func (c *Cli) newMsQueryRegionStream(
	ctx context.Context,
	cancel context.CancelFunc,
	conn *grpc.ClientConn,
) (routerpb.Router_QueryRegionClient, error) {
	var (
		timer     *time.Timer
		timerDone chan struct{}
	)
	if c.option != nil && c.option.Timeout > 0 {
		timerDone = make(chan struct{})
		timer = time.AfterFunc(c.option.Timeout, func() {
			defer close(timerDone)
			cancel()
		})
	}
	stream, err := routerpb.NewRouterClient(conn).QueryRegion(ctx)
	if timer != nil && !timer.Stop() {
		<-timerDone
	}
	return stream, err
}

func (c *Cli) dispatcher() {
	defer c.wg.Done()

	var (
		leaderRetryCh     chan *Request
		streamURL         string
		timeoutTimer      *time.Timer
		retryTimer        *time.Timer
		resetTimeoutTimer = func() {
			if timeoutTimer == nil {
				timeoutTimer = time.NewTimer(c.option.Timeout)
			} else {
				timeoutTimer.Reset(c.option.Timeout)
			}
		}
		ctx = c.ctx
	)

	log.Info("[router] dispatcher is started")
	defer func() {
		log.Info("[router] dispatcher is exiting")
		if timeoutTimer != nil {
			timeoutTimer.Stop()
		}
		if retryTimer != nil {
			retryTimer.Stop()
		}
		c.batchController.FinishCollectedRequests(requestFinisher(nil, nil), errs.ErrClientRouterClosed)
		for len(leaderRetryCh) > 0 {
			finishRegionRequest(<-leaderRetryCh, nil, errs.ErrClientRouterClosed)
		}
		log.Info("[router] dispatcher exited")
	}()
batchLoop:
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// Step 1: Fetch the pending router requests in batch. Requests missed by a
		// follower are prioritized in the next standalone batch. Fresh requests retain
		// their own routing and retry semantics.
		isLeaderRetryBatch := len(leaderRetryCh) > 0
		batchRequestCh := c.requestCh
		if isLeaderRetryBatch {
			batchRequestCh = leaderRetryCh
		}
		err := c.batchController.FetchPendingRequests(ctx, batchRequestCh, nil, 0)
		if err != nil {
			if err == context.Canceled {
				log.Info("[router] stop fetching the pending router requests due to context canceled")
			} else {
				log.Error("[router] failed to fetch the pending router requests", errs.ZapError(err))
			}
			return
		}

		// Drop requests whose caller context already expired while waiting in the
		// queue so they are never dispatched over the stream and indices stay aligned.
		c.batchController.FilterCollectedRequests(func(req *Request) bool {
			if reqErr := req.requestCtx.Err(); reqErr != nil {
				finishRegionRequest(req, nil, reqErr)
				return false
			}
			return true
		})
		if c.batchController.GetCollectedRequestCount() == 0 {
			continue batchLoop
		}

		// Step 2: Choose a stream connection to send the router request.
		resetTimeoutTimer()
		var (
			processQueryFunc processFn
			cancelStream     context.CancelFunc
			retry            bool
			isMsStream       bool
			retryDelay       = connectionChooseRetryBaseDelay
		)
	connectionCtxChoosingLoop:
		for {
			// Check if the dispatcher is canceled or the timeout timer is triggered.
			select {
			case <-ctx.Done():
				return
			case <-timeoutTimer.C:
				log.Error("[router] router stream connection is not ready until timeout, abort the batch")
				c.svcDiscovery.ScheduleCheckMemberChanged()
				c.batchController.FinishCollectedRequests(requestFinisher(nil, nil), errs.ErrClientRouterConnectionTimeout)
				continue batchLoop
			default:
			}
			if isLeaderRetryBatch {
				isMsStream = false
				processQueryFunc, cancelStream, streamURL, retry = c.sendToPD(ctx, true)
			} else {
				processQueryFunc, cancelStream, streamURL = c.sendToMs(ctx)
				if processQueryFunc != nil {
					isMsStream = true
					retry = false
				} else {
					isMsStream = false
					processQueryFunc, cancelStream, streamURL, retry = c.sendToPD(ctx, false)
				}
			}
			if retry {
				if retryTimer == nil {
					retryTimer = time.NewTimer(retryDelay)
				} else {
					retryTimer.Reset(retryDelay)
				}
				select {
				case <-ctx.Done():
					return
				case <-timeoutTimer.C:
					retryTimer.Stop()
					// Reset to an immediately expired state? No: loop top selects on
					// timeoutTimer.C only if unread, so abort directly here.
					log.Error("[router] router stream connection is not ready until timeout, abort the batch")
					c.svcDiscovery.ScheduleCheckMemberChanged()
					c.batchController.FinishCollectedRequests(requestFinisher(nil, nil), errs.ErrClientRouterConnectionTimeout)
					continue batchLoop
				case <-retryTimer.C:
					retryDelay = min(retryDelay*2, connectionChooseRetryMaxDelay)
				}
				continue connectionCtxChoosingLoop
			}
			break connectionCtxChoosingLoop
		}

		// Step 3: Dispatch the router requests to the stream connection with a
		// per-batch timeout so a wedged stream is canceled and rebuilt.
		var (
			timedOut     atomic.Bool
			timerDone    chan struct{}
			processTimer *time.Timer
		)
		if cancelStream != nil && c.option.Timeout > 0 {
			timerDone = make(chan struct{})
			processTimer = time.AfterFunc(c.option.Timeout, func() {
				defer close(timerDone)
				timedOut.Store(true)
				cancelStream()
			})
		}
		retryRequests, err := processQueryFunc()
		if processTimer != nil && !processTimer.Stop() {
			<-timerDone
		}
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if timedOut.Load() && (errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled) {
				err = errs.ErrClientRouterConnectionTimeout
			}
			if !c.handleProcessRequestError(ctx, streamURL, isMsStream, err) {
				return
			}
			continue
		}
		if !isMsStream && c.unsupportedPDURLs.Load() != nil {
			if c.clearUnsupported(streamURL) {
				log.Info("[router] server supports QueryRegion now, resuming router stream",
					zap.String("stream-url", streamURL))
			}
		}
		if len(retryRequests) > 0 && leaderRetryCh == nil {
			leaderRetryCh = make(chan *Request, defaultMaxRouterRequestBatchSize)
		}
		for _, req := range retryRequests {
			leaderRetryCh <- req
		}
	}
}

func (c *Cli) sendToPD(ctx context.Context, forceLeader bool) (processFn, context.CancelFunc, string, bool) {
	if !c.available() {
		return func() ([]*Request, error) {
			return nil, errQueryRegionUnimplemented
		}, nil, "", false
	}
	allowFollowerHandle := !forceLeader && c.option.GetEnableFollowerHandle()
	// Check whether allow the follower to handle this batch of requests.
	if allowFollowerHandle {
		// We need to ensure all requests in a same batch allow to be handled by the follower.
		// IMPROVE: separate into the follower and leader handle batches.
		c.batchController.IterCollectedRequests(func(req *Request) bool {
			if !req.options.AllowFollowerHandle {
				allowFollowerHandle = false
				return false
			}
			return true
		})
	}

	pickConnectionCtx := func() *cctx.ConnectionCtx[pdpb.PD_QueryRegionClient] {
		if allowFollowerHandle {
			cc := c.conCtxMgr.RandomlyPick()
			failpoint.Inject("forceUseFollower", func(val failpoint.Value) {
				if url, ok := val.(string); ok {
					cc = c.conCtxMgr.GetConnectionCtx(url)
				}
			})
			return cc
		}
		return c.conCtxMgr.GetConnectionCtx(c.getLeaderURL())
	}
	connectionCtx := pickConnectionCtx()
	if connectionCtx == nil {
		log.Info("[router] router stream connection is not ready")
		c.updateConnection(ctx)
		connectionCtx = pickConnectionCtx()
		if connectionCtx == nil {
			return nil, nil, "", true
		}
	}
	if !c.supportsQueryRegion(connectionCtx.StreamURL) {
		c.conCtxMgr.Release(connectionCtx.StreamURL)
		return nil, nil, "", true
	}
	// Check if the stream connection is canceled.
	select {
	case <-connectionCtx.Ctx.Done():
		log.Info("[router] router stream connection is canceled", zap.String("stream-url", connectionCtx.StreamURL))
		c.conCtxMgr.Release(connectionCtx.StreamURL)
		return nil, nil, "", true
	default:
	}
	isFollower := connectionCtx.StreamURL != c.getLeaderURL()
	return func() ([]*Request, error) {
		return c.processRequestsInner(
			connectionCtx.Stream.Send,
			connectionCtx.Stream.Recv,
			isFollower,
			forceLeader,
		)
	}, connectionCtx.Cancel, connectionCtx.StreamURL, false
}

type processFn func() ([]*Request, error)

// sendToMs returns the stream function, cancel function, and stream url.
func (c *Cli) sendToMs(ctx context.Context) (processFn, context.CancelFunc, string) {
	allowRouterServiceHandle := c.msConCtxMgr.Size() > 0
	if allowRouterServiceHandle {
		// We need to ensure all requests in a same batch allow to be handled by the router service.
		c.batchController.IterCollectedRequests(func(req *Request) bool {
			if !req.options.AllowRouterServiceHandle {
				allowRouterServiceHandle = false
				return false
			}
			return true
		})
	}
	allowRouterServiceHandle = allowRouterServiceHandle && c.msConCtxMgr.Size() > 0
	if !allowRouterServiceHandle {
		return nil, nil, ""
	}
	connectionCtx := c.msConCtxMgr.RandomlyPick()
	if connectionCtx == nil {
		log.Info("[router] router service stream connection is not ready")
		c.updateMsConnection(ctx)
		return nil, nil, ""
	}
	streamCtx, streamCancel, streamURL, stream := connectionCtx.Ctx, connectionCtx.Cancel, connectionCtx.StreamURL, connectionCtx.Stream
	select {
	case <-streamCtx.Done():
		log.Info("[router] router service stream connection is canceled", zap.String("stream-url", streamURL))
		c.msConCtxMgr.Release(streamURL)
		return nil, nil, ""
	default:
	}
	return func() ([]*Request, error) {
		return c.processRequestsInner(stream.Send, stream.Recv, false, false)
	}, streamCancel, streamURL
}

type recvFn func() (*pdpb.QueryRegionResponse, error)
type sendFn func(*pdpb.QueryRegionRequest) error

// buildQueryRegionRequest converts the collected requests into one QueryRegion
// request. A request with neither key nor prevKey is an ID query, so the entire
// uint64 ID range, including zero, is preserved.
func buildQueryRegionRequest(clusterID uint64, requests []*Request) *pdpb.QueryRegionRequest {
	queryReq := &pdpb.QueryRegionRequest{
		Header: &pdpb.RequestHeader{
			ClusterId: clusterID,
		},
		Keys:     make([][]byte, 0, len(requests)),
		PrevKeys: make([][]byte, 0, len(requests)),
		Ids:      make([]uint64, 0, len(requests)),
	}
	for _, req := range requests {
		if !queryReq.NeedBuckets && req.options.NeedBuckets {
			queryReq.NeedBuckets = true
		}
		if req.key != nil {
			queryReq.Keys = append(queryReq.Keys, req.key)
		} else if req.prevKey != nil {
			queryReq.PrevKeys = append(queryReq.PrevKeys, req.prevKey)
		} else {
			queryReq.Ids = append(queryReq.Ids, req.id)
		}
	}
	return queryReq
}

func (c *Cli) processRequestsInner(
	send sendFn,
	recv recvFn,
	isFollower bool,
	isLeaderRetryBatch bool,
) ([]*Request, error) {
	var (
		requests = c.batchController.GetCollectedRequests()
		spans    = make([]opentracing.Span, 0, len(requests))
	)
	traceCtx := context.Background()
	if len(requests) > 0 {
		traceCtx = requests[0].requestCtx
	}
	traceRegion := trace.StartRegion(traceCtx, "pdclient.regionReqSendBatch")
	for _, req := range requests {
		if span := opentracing.SpanFromContext(req.requestCtx); span != nil && span.Tracer() != nil {
			spans = append(spans, span.Tracer().StartSpan("pdclient.processRegionRequests", opentracing.ChildOf(span.Context())))
		}
	}
	defer func() {
		for _, span := range slices.Backward(spans) {
			span.Finish()
		}
		traceRegion.End()
	}()

	queryReq := buildQueryRegionRequest(c.svcDiscovery.GetClusterID(), requests)
	start := time.Now()
	if err := send(queryReq); err != nil {
		// When the server aborts the stream (e.g. QueryRegion is unimplemented),
		// Send returns io.EOF and the actual gRPC status must be read via Recv.
		if errors.Is(err, io.EOF) {
			if _, recvErr := recv(); recvErr != nil {
				err = recvErr
			}
		}
		if !errs.IsUnimplemented(err) {
			metrics.RequestFailedDurationQueryRegion.Observe(time.Since(start).Seconds())
		}
		return nil, err
	}
	metrics.QueryRegionBatchSendLatency.Observe(
		time.Since(c.batchController.GetExtraBatchingStartTime()).Seconds(),
	)
	resp, err := recv()
	if err != nil {
		if !errs.IsUnimplemented(err) {
			metrics.RequestFailedDurationQueryRegion.Observe(time.Since(start).Seconds())
		}
		return nil, err
	}
	metrics.RequestDurationQueryRegion.Observe(time.Since(start).Seconds())
	metrics.QueryRegionBatchSizeTotal.Observe(float64(len(requests)))
	headerErr := resp.GetHeader().GetError()
	if headerErr == nil {
		if keysLen := len(queryReq.Keys); keysLen > 0 {
			metrics.QueryRegionBatchSizeByKeys.Observe(float64(keysLen))
		}
		if prevKeysLen := len(queryReq.PrevKeys); prevKeysLen > 0 {
			metrics.QueryRegionBatchSizeByPrevKeys.Observe(float64(prevKeysLen))
		}
		if idsLen := len(queryReq.Ids); idsLen > 0 {
			metrics.QueryRegionBatchSizeByIDs.Observe(float64(idsLen))
		}
	}
	// Like unary ServiceClient.NeedRetry, use the selected role rather than
	// the error type. A leader fallback is final even if discovery changes.
	retryOnLeader := isFollower && !isLeaderRetryBatch
	if headerErr != nil && !retryOnLeader {
		return nil, errors.New(headerErr.String())
	}
	if retryOnLeader {
		// A successful follower response may contain both hits and misses, so
		// only the missing requests need to be retried. A header error invalidates
		// the entire response, matching the unary retry behavior.
		responseForFinisher := resp
		if headerErr != nil {
			responseForFinisher = nil
		}
		var missingRequests []*Request
		if responseForFinisher == nil {
			missingRequests = make([]*Request, 0, len(requests))
		}
		c.batchController.FinishCollectedRequests(
			requestFinisher(responseForFinisher, &missingRequests),
			nil,
		)
		return missingRequests, nil
	}
	c.doneCollectedRequests(resp)
	return nil, nil
}

func (c *Cli) handleProcessRequestError(
	ctx context.Context,
	streamURL string,
	isMsStream bool,
	err error,
) bool {
	if errs.IsUnimplemented(err) {
		if !isMsStream && len(streamURL) > 0 && !errors.Is(err, errQueryRegionUnimplemented) {
			if c.markUnsupported(streamURL) {
				log.Warn("[router] server does not support QueryRegion, falling back to unary RPC",
					zap.String("stream-url", streamURL),
					errs.ZapError(err))
			}
		}
		c.cancelCollectedRequests(err)
		select {
		case <-ctx.Done():
			return false
		default:
		}
		if len(streamURL) > 0 {
			if isMsStream {
				c.msConCtxMgr.Release(streamURL)
			} else {
				c.conCtxMgr.Release(streamURL)
			}
		}
		return true
	}

	log.Error("[router] failed to process the router requests",
		zap.String("stream-url", streamURL),
		errs.ZapError(err))
	c.cancelCollectedRequests(err)

	select {
	case <-ctx.Done():
		return false
	default:
	}

	// Delete the stream connection context and wake connectionDaemon to rebuild
	// immediately instead of waiting for the next MemberUpdateInterval tick.
	c.conCtxMgr.Release(streamURL)
	c.msConCtxMgr.Release(streamURL)
	c.ScheduleUpdateConnection()

	if errs.IsLeaderChange(err) {
		// If the leader changes, we better call `CheckMemberChanged` blockingly to
		// ensure the next round of router requests can be sent to the new leader.
		if err := c.bo.Exec(ctx, c.svcDiscovery.CheckMemberChanged); err != nil {
			select {
			case <-ctx.Done():
				return false
			default:
			}
		}
	} else {
		// For other errors, we can just schedule a member change check asynchronously.
		c.svcDiscovery.ScheduleCheckMemberChanged()
		if c.msDiscovery != nil {
			c.msDiscovery.ScheduleCheckMemberChanged()
		}
	}

	return true
}
