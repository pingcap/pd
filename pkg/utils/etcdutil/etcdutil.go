// Copyright 2016 TiKV Project Authors.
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

package etcdutil

import (
	"context"
	"crypto/tls"
	"maps"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gogo/protobuf/proto"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	etcdtypes "go.etcd.io/etcd/client/pkg/v3/types"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/etcdserver"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/utils/grpcutil"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

const (
	// defaultEtcdClientTimeout is the default timeout for etcd client.
	defaultEtcdClientTimeout = 3 * time.Second

	// defaultDialKeepAliveTime is the time after which client pings the server to see if transport is alive.
	defaultDialKeepAliveTime = 10 * time.Second

	// defaultDialKeepAliveTimeout is the time that the client waits for a response for the
	// keep-alive probe. If the response is not received in this time, the connection is closed.
	defaultDialKeepAliveTimeout = 3 * time.Second

	// DefaultDialTimeout is the maximum amount of time a dial will wait for a
	// connection to setup. 30s is long enough for most of the network conditions.
	DefaultDialTimeout = 30 * time.Second

	// DefaultRequestTimeout 10s is long enough for most of etcd clusters.
	DefaultRequestTimeout = 10 * time.Second

	// DefaultSlowRequestTime 1s for the threshold for normal request, for those
	// longer then 1s, they are considered as slow requests.
	DefaultSlowRequestTime = time.Second

	healthyPath = "health"

	// MaxEtcdTxnOps is the max value of operations in an etcd txn. The default limit of etcd txn op is 128.
	// We use 120 here to leave some space for other operations.
	// See: https://github.com/etcd-io/etcd/blob/d3e43d4de6f6d9575b489dd7850a85e37e0f6b6c/server/embed/config.go#L61
	MaxEtcdTxnOps = 120
)

// CheckClusterID checks etcd cluster ID, returns an error if mismatch.
// This function will never block even quorum is not satisfied.
func CheckClusterID(localClusterID etcdtypes.ID, um etcdtypes.URLsMap, tlsConfig *tls.Config) error {
	if len(um) == 0 {
		return nil
	}

	var peerURLs []string
	for _, urls := range um {
		peerURLs = append(peerURLs, urls.StringSlice()...)
	}

	for _, u := range peerURLs {
		trp := &http.Transport{
			TLSClientConfig: tlsConfig,
		}
		remoteCluster, gerr := etcdserver.GetClusterFromRemotePeers(nil, []string{u}, trp)
		trp.CloseIdleConnections()
		if gerr != nil {
			// Do not return error, because other members may be not ready.
			log.Warn("failed to get cluster from remote", errs.ZapError(errs.ErrEtcdGetCluster, gerr))
			continue
		}

		remoteClusterID := remoteCluster.ID()
		if remoteClusterID != localClusterID {
			return errors.Errorf("Etcd cluster ID mismatch, expect %d, got %d", localClusterID, remoteClusterID)
		}
	}
	return nil
}

// AddEtcdMember adds an etcd member.
func AddEtcdMember(client *clientv3.Client, urls []string) (*clientv3.MemberAddResponse, error) {
	ctx, cancel := context.WithTimeout(client.Ctx(), DefaultRequestTimeout)
	addResp, err := client.MemberAdd(ctx, urls)
	cancel()
	return addResp, errors.WithStack(err)
}

// ListEtcdMembers returns a list of internal etcd members. It is served from the
// contacted server's local data (not linearizable), so an isolated or lagging
// endpoint may return a stale view.
func ListEtcdMembers(ctx context.Context, client *clientv3.Client) (*clientv3.MemberListResponse, error) {
	return queryEtcdMembers(ctx, client, false)
}

// ListEtcdMembersLinearizable returns a list of internal etcd members with a
// linearizable guarantee (served through quorum). It fails if the contacted
// server is disconnected from quorum. Use it when the membership view must
// reflect the latest committed state, e.g. join admission decisions.
func ListEtcdMembersLinearizable(ctx context.Context, client *clientv3.Client) (*clientv3.MemberListResponse, error) {
	return queryEtcdMembers(ctx, client, true)
}

func queryEtcdMembers(ctx context.Context, client *clientv3.Client, linearizable bool) (*clientv3.MemberListResponse, error) {
	failpoint.Inject("SlowEtcdMemberList", func(val failpoint.Value) {
		d := val.(int)
		time.Sleep(time.Duration(d) * time.Second)
	})
	newCtx, cancel := context.WithTimeout(ctx, DefaultRequestTimeout)
	// After the etcd server is upgraded to v3.5.x, the MemberList API will return the member list in a linearizable way by default.
	// It is introduced by https://github.com/etcd-io/etcd/pull/11639
	// If Linearizable is set to false, the member list will be returned with server's local data.
	// If Linearizable is set to true, it is served with linearizable guarantee. If the server is disconnected from quorum, `MemberList` call will fail.
	c := clientv3.RetryClusterClient(client)
	resp, err := c.MemberList(newCtx, &etcdserverpb.MemberListRequest{Linearizable: linearizable})
	cancel()
	if err != nil {
		return (*clientv3.MemberListResponse)(resp), errs.ErrEtcdMemberList.Wrap(err).GenWithStackByCause()
	}
	return (*clientv3.MemberListResponse)(resp), nil
}

// ScanEtcdLeader probes the members in order and calls found for each one that
// reports itself as the etcd leader, until found returns true.
//
// Each Status request is bounded by timeout. The etcd client waits for a stopped
// member to become ready, so without the bound the scan could never reach the
// members after it.
func ScanEtcdLeader(
	ctx context.Context,
	maintenance clientv3.Maintenance,
	members []*etcdserverpb.Member,
	timeout time.Duration,
	found func(member *etcdserverpb.Member, status *clientv3.StatusResponse) bool,
) {
	for _, member := range members {
		if len(member.GetClientURLs()) == 0 { // This member is not started yet.
			log.Info("member is not started yet", zap.String("member-id", strconv.FormatUint(member.GetID(), 16)))
			continue
		}
		endpoint := member.ClientURLs[0]
		statusCtx, cancel := context.WithTimeout(ctx, timeout)
		status, err := maintenance.Status(statusCtx, endpoint)
		cancel()
		if err != nil {
			log.Info("failed to get status of member",
				zap.String("member-id", strconv.FormatUint(member.GetID(), 16)), zap.String("endpoint", endpoint), errs.ZapError(err))
			continue
		}
		if status.Leader == member.GetID() && found(member, status) {
			return
		}
	}
}

// RemoveEtcdMember removes a member by the given id.
func RemoveEtcdMember(client *clientv3.Client, id uint64) (*clientv3.MemberRemoveResponse, error) {
	ctx, cancel := context.WithTimeout(client.Ctx(), DefaultRequestTimeout)
	rmResp, err := client.MemberRemove(ctx, id)
	cancel()
	if err != nil {
		return rmResp, errs.ErrEtcdMemberRemove.Wrap(err).GenWithStackByCause()
	}
	return rmResp, nil
}

// EtcdKVGet returns the etcd GetResponse by given key or key prefix
func EtcdKVGet(c *clientv3.Client, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	return EtcdKVGetWithContext(c.Ctx(), c, key, opts...)
}

// EtcdKVGetWithContext returns the etcd GetResponse by the given key or key
// prefix. The request stops when either ctx is canceled or the default request
// timeout is reached.
func EtcdKVGetWithContext(
	ctx context.Context,
	c *clientv3.Client,
	key string,
	opts ...clientv3.OpOption,
) (*clientv3.GetResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultRequestTimeout)
	defer cancel()

	start := time.Now()
	failpoint.Inject("SlowEtcdKVGet", func(val failpoint.Value) {
		d := val.(int)
		time.Sleep(time.Duration(d) * time.Second)
	})
	resp, err := clientv3.NewKV(c).Get(ctx, key, opts...)
	if cost := time.Since(start); cost > DefaultSlowRequestTime {
		log.Warn("kv gets too slow", zap.String("request-key", key), zap.Duration("cost", cost), errs.ZapError(err))
	}

	if err != nil {
		e := errs.ErrEtcdKVGet.Wrap(err).GenWithStackByCause()
		log.Error("load from etcd meet error", zap.String("key", key), errs.ZapError(e))
		return resp, e
	}
	return resp, nil
}

// WriteKeyToFile writes the key to the file. It is only used for testing.
func writeKeyToFile(file, key, op string) error {
	f, err := os.OpenFile(file, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	// remove all number in the key to avoid the random number affect.
	key = strings.Map(func(r rune) rune {
		if r >= '0' && r <= '9' {
			return -1
		}
		return r
	}, key)

	if _, err = f.WriteString(key + " " + op + "\n"); err != nil {
		return err
	}
	return nil
}

// IsHealthy checks if the etcd is healthy.
func IsHealthy(ctx context.Context, client *clientv3.Client) bool {
	timeout := DefaultRequestTimeout
	failpoint.Inject("fastTick", func() {
		timeout = 100 * time.Millisecond
	})
	ctx, cancel := context.WithTimeout(clientv3.WithRequireLeader(ctx), timeout)
	defer cancel()
	_, err := client.Get(ctx, healthyPath)
	// permission denied is OK since proposal goes through consensus to get it
	// See: https://github.com/etcd-io/etcd/blob/85b640cee793e25f3837c47200089d14a8392dc7/etcdctl/ctlv3/command/ep_command.go#L124
	return err == nil || err == rpctypes.ErrPermissionDenied
}

// GetValue gets value with key from etcd.
func GetValue(c *clientv3.Client, key string, opts ...clientv3.OpOption) ([]byte, error) {
	resp, err := get(c, key, opts...)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, nil
	}
	return resp.Kvs[0].Value, nil
}

func get(c *clientv3.Client, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	resp, err := EtcdKVGet(c, key, opts...)
	if err != nil {
		return nil, err
	}

	if n := len(resp.Kvs); n == 0 {
		return nil, nil
	} else if n > 1 {
		return nil, errs.ErrEtcdKVGetResponse.FastGenByArgs(resp.Kvs)
	}
	return resp, nil
}

// GetProtoMsgWithModRev returns boolean to indicate whether the key exists or not.
func GetProtoMsgWithModRev(c *clientv3.Client, key string, msg proto.Message, opts ...clientv3.OpOption) (bool, int64, error) {
	resp, err := get(c, key, opts...)
	if err != nil {
		return false, 0, err
	}
	if resp == nil {
		return false, 0, nil
	}
	value := resp.Kvs[0].Value
	if err = proto.Unmarshal(value, msg); err != nil {
		return false, 0, errs.ErrProtoUnmarshal.Wrap(err).GenWithStackByCause()
	}
	return true, resp.Kvs[0].ModRevision, nil
}

// EtcdKVPutWithTTL put (key, value) into etcd with a ttl of ttlSeconds
func EtcdKVPutWithTTL(ctx context.Context, c *clientv3.Client, key string, value string, ttlSeconds int64) (clientv3.LeaseID, error) {
	kv := clientv3.NewKV(c)
	grantResp, err := c.Grant(ctx, ttlSeconds)
	if err != nil {
		return 0, err
	}
	_, err = kv.Put(ctx, key, value, clientv3.WithLease(grantResp.ID))
	return grantResp.ID, err
}

const (
	// etcdServerOfflineTimeout is the timeout for an unhealthy etcd endpoint to be offline from healthy checker.
	etcdServerOfflineTimeout = 30 * time.Minute
	// etcdServerDisconnectedTimeout is the timeout for an unhealthy etcd endpoint to be disconnected from healthy checker.
	etcdServerDisconnectedTimeout = 1 * time.Minute
)

// EtcdClientPurpose marks the purpose of the etcd client.
type EtcdClientPurpose string

const (
	// TestEtcdClientPurpose is the default etcd client purpose, used for testing.
	TestEtcdClientPurpose EtcdClientPurpose = "default-etcd-client"
	// ServerEtcdClientPurpose is the etcd client purpose for server, most of the time.
	ServerEtcdClientPurpose EtcdClientPurpose = "server-etcd-client"
	// ElectionEtcdClientPurpose is the etcd client purpose for election and tso.
	ElectionEtcdClientPurpose EtcdClientPurpose = "election-etcd-client"
	// McsEtcdClientPurpose is the etcd client purpose for mcs.
	McsEtcdClientPurpose EtcdClientPurpose = "mcs-etcd-client"
)

// CreateEtcdClientOpt is an alias of the function that edits clientv3.Config.
type CreateEtcdClientOpt func(*clientv3.Config)

func newClient(tlsConfig *tls.Config, endpoints []string, opts ...CreateEtcdClientOpt) (*clientv3.Client, error) {
	if len(endpoints) == 0 {
		return nil, errs.ErrNewEtcdClient.FastGenByArgs("empty etcd endpoints")
	}
	lgc := zap.NewProductionConfig()
	lgc.Encoding = log.ZapEncodingName
	cfg := clientv3.Config{
		Endpoints:            endpoints,
		DialTimeout:          defaultEtcdClientTimeout,
		TLS:                  tlsConfig,
		LogConfig:            &lgc,
		DialKeepAliveTime:    defaultDialKeepAliveTime,
		DialKeepAliveTimeout: defaultDialKeepAliveTimeout,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	client, err := clientv3.New(cfg)
	return client, err
}

// CreateEtcdClient creates etcd v3 client with detecting endpoints.
func CreateEtcdClient(tlsConfig *tls.Config, acURLs []url.URL, purpose EtcdClientPurpose, enableChecker bool, opts ...CreateEtcdClientOpt) (*clientv3.Client, error) {
	urls := make([]string, 0, len(acURLs))
	for _, u := range acURLs {
		urls = append(urls, u.String())
	}
	client, err := newClient(tlsConfig, urls, opts...)
	if err != nil {
		return nil, err
	}

	tickerInterval := defaultDialKeepAliveTime
	failpoint.Inject("fastTick", func() {
		tickerInterval = 100 * time.Millisecond
	})
	if enableChecker {
		initHealthChecker(tickerInterval, tlsConfig, client, purpose, opts...)
	}

	return client, err
}

// CreateHTTPClient creates a http client with the given tls config.
func CreateHTTPClient(tlsConfig *tls.Config) *http.Client {
	// FIXME: Currently, there is no timeout set for certain requests, such as GetRegions,
	// which may take a significant amount of time. However, it might be necessary to
	// define an appropriate timeout in the future.
	cli := &http.Client{}
	if tlsConfig != nil {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.TLSClientConfig = tlsConfig
		cli.Transport = transport
	}
	return cli
}

const (
	defaultEtcdRetryInterval      = time.Second
	defaultLoadFromEtcdRetryTimes = 3
	maxWatcherReloadRetryInterval = time.Minute
	maxLoadBatchSize              = int64(10000)
	minLoadBatchSize              = int64(100)

	// RequestProgressInterval is the interval to call RequestProgress for watcher.
	RequestProgressInterval = 1 * time.Second
	// WatchChTimeoutDuration is the timeout duration for a watchChan.
	WatchChTimeoutDuration = DefaultRequestTimeout
)

// LoopWatcher loads data from etcd and sets a watcher for it.
type LoopWatcher struct {
	ctx    context.Context
	wg     *sync.WaitGroup
	name   string
	client *clientv3.Client

	// key is the etcd key to watch.
	key string
	// isWithPrefix indicates whether the watcher is with prefix.
	isWithPrefix bool

	// forceLoadCh is used to force loading data from etcd.
	forceLoadCh chan struct{}
	// isLoadedCh is used to notify that the data has been loaded from etcd first time.
	isLoadedCh chan error

	// putFn is used to handle the put event.
	putFn func(*mvccpb.KeyValue) error
	// deleteFn is used to handle the delete event.
	deleteFn func(*mvccpb.KeyValue) error
	// postEventsFn is used to call after handling all events.
	postEventsFn func([]*clientv3.Event) error
	beforeLoadFn func()
	afterLoadFn  func(complete bool)
	// preEventsFn is used to call before handling all events.
	preEventsFn func([]*clientv3.Event) error
	// initialLoadSuccessFn is called after the initial load succeeds and before watching starts.
	initialLoadSuccessFn func()
	// initialLoadFn replaces the regular full load for every initial attempt,
	// including the first. A consumer uses it when that attempt must reconcile
	// an existing cache against the authoritative snapshot.
	initialLoadFn func(context.Context) (int64, error)
	// initialLoadRetryFn replaces the regular full load after the first initial
	// load attempt fails. It lets consumers reconcile partially published state
	// without changing the first-load fast path.
	initialLoadRetryFn func(context.Context) (int64, error)
	// forceLoadMu is used to ensure two force loads have minimal interval.
	forceLoadMu syncutil.RWMutex
	// lastTimeForceLoad is used to record the last time force loading data from etcd.
	lastTimeForceLoad time.Time

	// loadRetryTimes is used to set the retry times for loading data from etcd.
	loadRetryTimes int
	// loadBatchSize is used to set the batch size for loading data from etcd.
	loadBatchSize int64
	// consistentLoad pins paginated full loads to one etcd revision.
	consistentLoad bool
	// atomicLoadCallbacks keeps a failed or incomplete full load private by
	// skipping postEventsFn. The consumer must stage changes until postEventsFn.
	atomicLoadCallbacks bool
	// watchChangeRetryInterval is used to set the retry interval for watching etcd change.
	watchChangeRetryInterval time.Duration
	// reloadOnCompaction is enabled by consumers that can reconcile a full
	// snapshot without changing their externally visible event contract.
	reloadOnCompaction bool
	// compactionReloadFn replaces the default full-value reload for consumers
	// that need a specialized reconciliation strategy. When live event retries
	// are enabled, it also reconciles an event batch that failed to apply.
	compactionReloadFn func(context.Context) (int64, error)
	// retryOnPostEventError recovers from a failed postEventsFn without advancing
	// past unapplied data. It uses compactionReloadFn when available; otherwise,
	// it recreates the watch from the unchanged revision to replay the batch.
	retryOnPostEventError bool
	// publishInCallbacks records keys after put or delete returns nil, even when
	// postEventsFn fails. Only consumers that have already published that change
	// may enable it. Staged callbacks stay untracked until post succeeds.
	publishInCallbacks bool
	// updateClientCh is used to update the etcd client.
	// It's only used for testing.
	updateClientCh chan *clientv3.Client
	// watchChTimeoutDuration is the timeout duration for a watchChan.
	watchChTimeoutDuration time.Duration

	// reconcileDeletedKeys indicates whether a full load should delete keys that
	// existed in the previous successfully applied state but not in the snapshot.
	reconcileDeletedKeys bool
	// additionalDeleteKeys returns keys still tracked by the consumer after a watch deletion.
	additionalDeleteKeys func() []string
	// loadedKeys tracks successfully applied keys only when reconcileDeletedKeys is enabled.
	loadedKeys map[string]struct{}
}

// NewLoopWatcher creates a new LoopWatcher.
func NewLoopWatcher(
	ctx context.Context, wg *sync.WaitGroup,
	client *clientv3.Client,
	name, key string,
	preEventsFn func([]*clientv3.Event) error,
	putFn, deleteFn func(*mvccpb.KeyValue) error,
	postEventsFn func([]*clientv3.Event) error,
	isWithPrefix bool,
) *LoopWatcher {
	return &LoopWatcher{
		ctx:                      ctx,
		client:                   client,
		name:                     name,
		key:                      key,
		wg:                       wg,
		forceLoadCh:              make(chan struct{}, 1),
		isLoadedCh:               make(chan error, 1),
		updateClientCh:           make(chan *clientv3.Client, 1),
		putFn:                    putFn,
		deleteFn:                 deleteFn,
		postEventsFn:             postEventsFn,
		preEventsFn:              preEventsFn,
		isWithPrefix:             isWithPrefix,
		lastTimeForceLoad:        time.Now(),
		loadRetryTimes:           defaultLoadFromEtcdRetryTimes,
		loadBatchSize:            maxLoadBatchSize,
		watchChangeRetryInterval: defaultEtcdRetryInterval,
		watchChTimeoutDuration:   WatchChTimeoutDuration,
	}
}

// StartWatchLoop starts a loop to watch the key.
func (lw *LoopWatcher) StartWatchLoop() {
	lw.wg.Add(1)
	go func() {
		defer logutil.LogPanic()
		defer lw.wg.Done()

		ctx, cancel := context.WithCancel(lw.ctx)
		defer cancel()
		watchStartRevision := lw.initFromEtcd(ctx)

		log.Info("start to watch loop", zap.String("name", lw.name), zap.String("key", lw.key))
		for {
			select {
			case <-ctx.Done():
				log.Info("server is closed, exit watch loop", zap.String("name", lw.name), zap.String("key", lw.key))
				return
			default:
			}
			nextRevision, err := lw.watch(ctx, watchStartRevision)
			if err != nil {
				log.Error("watcher canceled unexpectedly and a new watcher will start after a while for watch loop",
					zap.String("name", lw.name),
					zap.String("key", lw.key),
					zap.Int64("next-revision", nextRevision),
					zap.Time("retry-at", time.Now().Add(lw.watchChangeRetryInterval)),
					zap.Error(err))
				watchStartRevision = nextRevision
				time.Sleep(lw.watchChangeRetryInterval)
				failpoint.Inject("updateClient", func() {
					lw.client = <-lw.updateClientCh
				})
			}
		}
	}()
}

func (lw *LoopWatcher) initFromEtcd(ctx context.Context) int64 {
	var (
		watchStartRevision int64
		err                error
	)
	ticker := time.NewTicker(defaultEtcdRetryInterval)
	defer ticker.Stop()
	for i := range lw.loadRetryTimes {
		failpoint.Inject("loadTemporaryFail", func(val failpoint.Value) {
			if maxFailTimes, ok := val.(int); ok && i < maxFailTimes {
				err = errors.New("fail to read from etcd")
				failpoint.Continue()
			}
		})
		loadFn := lw.load
		if lw.initialLoadFn != nil {
			loadFn = lw.initialLoadFn
		}
		if i > 0 && lw.initialLoadRetryFn != nil {
			loadFn = lw.initialLoadRetryFn
		}
		watchStartRevision, err = loadFn(ctx)
		if err == nil && ctx.Err() == nil {
			if lw.initialLoadSuccessFn != nil {
				lw.initialLoadSuccessFn()
			}
			break
		}
		select {
		case <-ctx.Done():
			lw.isLoadedCh <- errors.Errorf("ctx is done before load data from etcd")
			return watchStartRevision
		case <-ticker.C:
		}
	}
	if err != nil {
		log.Warn("meet error when loading in watch loop", zap.String("name", lw.name), zap.String("key", lw.key), zap.Error(err))
	} else {
		log.Info("load finished in watch loop", zap.String("name", lw.name), zap.String("key", lw.key))
	}
	lw.isLoadedCh <- err
	return watchStartRevision
}

func (lw *LoopWatcher) watch(ctx context.Context, revision int64) (nextRevision int64, err error) {
	var (
		watcher       clientv3.Watcher
		watcherCancel context.CancelFunc
	)
	closeWatch := func() {
		if watcherCancel != nil {
			watcherCancel()
			watcherCancel = nil
		}
		if watcher != nil {
			watcher.Close()
			watcher = nil
		}
	}
	defer closeWatch()
	ticker := time.NewTicker(RequestProgressInterval)
	defer ticker.Stop()

	for {
		closeWatch()
		watcher = clientv3.NewWatcher(lw.client)
		// In order to prevent a watch stream being stuck in a partitioned node,
		// make sure to wrap context with "WithRequireLeader".
		watcherCtx, cancel := context.WithCancel(clientv3.WithRequireLeader(ctx))
		watcherCancel = cancel
		opts := []clientv3.OpOption{clientv3.WithRev(revision), clientv3.WithProgressNotify()}
		if lw.isWithPrefix {
			opts = append(opts, clientv3.WithPrefix())
		}
		done := make(chan struct{})
		go grpcutil.CheckStream(watcherCtx, watcherCancel, done)
		watchChan := watcher.Watch(watcherCtx, lw.key, opts...)
		done <- struct{}{}
		if err := watcherCtx.Err(); err != nil {
			log.Warn("error occurred while creating watch channel and retry it", zap.Error(err),
				zap.Int64("revision", revision), zap.String("name", lw.name), zap.String("key", lw.key))
			select {
			case <-ctx.Done():
				return revision, nil
			case <-ticker.C:
				continue
			}
		}
		lastReceivedResponseTime := time.Now()
		log.Info("watch channel is created in watch loop",
			zap.Int64("revision", revision), zap.String("name", lw.name), zap.String("key", lw.key))

	watchChanLoop:
		select {
		case <-ctx.Done():
			return revision, nil
		case <-lw.forceLoadCh:
			loadedRevision, loadErr := lw.load(ctx)
			if loadErr != nil {
				log.Warn("force load key failed in watch loop",
					zap.String("name", lw.name), zap.String("key", lw.key), zap.Int64("revision", revision), zap.Error(loadErr))
			} else {
				revision = loadedRevision
				log.Info("force load key successfully in watch loop",
					zap.String("name", lw.name), zap.String("key", lw.key), zap.Int64("revision", revision))
			}
			continue
		case <-ticker.C:
			// We need to request progress to etcd to prevent etcd hold the watchChan,
			// note: the ctx must be from watcherCtx, otherwise, the RequestProgress request cannot be sent properly.
			ctx, cancel := context.WithTimeout(watcherCtx, DefaultRequestTimeout)
			if err := watcher.RequestProgress(ctx); err != nil {
				log.Warn("failed to request progress in leader watch loop",
					zap.Int64("revision", revision), zap.String("name", lw.name), zap.String("key", lw.key), zap.Error(err))
			}
			cancel()
			// If no message comes from an etcd watchChan for WatchChTimeoutDuration,
			// create a new one and need not to reset lastReceivedResponseTime.
			if time.Since(lastReceivedResponseTime) >= lw.watchChTimeoutDuration {
				log.Warn("watch channel is blocked for a long time, recreating a new one in watch loop",
					zap.Duration("timeout", time.Since(lastReceivedResponseTime)),
					zap.Int64("revision", revision), zap.String("name", lw.name), zap.String("key", lw.key))
				continue
			}
		case wresp, ok := <-watchChan:
			if !ok {
				if ctx.Err() != nil {
					return revision, nil
				}
				return revision, errs.ErrEtcdWatcherCancel.FastGen("watch channel closed")
			}
			failpoint.Inject("watchChanBlock", func() {
				// watchChanBlock is used to simulate the case that the watchChan is blocked for a long time.
				// So we discard these responses when the failpoint is injected.
				failpoint.Goto("watchChanLoop")
			})
			lastReceivedResponseTime = time.Now()
			if wresp.CompactRevision != 0 {
				if !lw.reloadOnCompaction && lw.compactionReloadFn == nil {
					log.Warn("required revision has been compacted, use the compact revision in watch loop",
						zap.Int64("required-revision", revision), zap.Int64("compact-revision", wresp.CompactRevision),
						zap.String("name", lw.name), zap.String("key", lw.key))
					revision = wresp.CompactRevision
					continue
				}
				log.Warn("required revision has been compacted, reload from etcd in watch loop",
					zap.Int64("required-revision", revision), zap.Int64("compact-revision", wresp.CompactRevision),
					zap.String("name", lw.name), zap.String("key", lw.key))
				loadedRevision, shouldContinue := lw.reloadAfterCompaction(ctx)
				if !shouldContinue {
					return max(revision, loadedRevision), nil
				}
				revision = loadedRevision
				continue
			} else if err := wresp.Err(); err != nil { // wresp.Err() contains CompactRevision not equal to 0
				log.Error("watcher is canceled in watch loop", errs.ZapError(errs.ErrEtcdWatcherCancel, err),
					zap.Int64("revision", revision), zap.String("name", lw.name), zap.String("key", lw.key))
				return revision, err
			}
			if len(wresp.Events) == 0 {
				revision = max(revision, wresp.Header.Revision+1)
				if wresp.IsProgressNotify() {
					log.Debug("watcher receives progress notify in watch loop",
						zap.Int64("revision", revision), zap.String("name", lw.name), zap.String("key", lw.key))
				}
				goto watchChanLoop
			}
			if err := lw.preEventsFn(wresp.Events); err != nil {
				log.Error("run pre event failed in watch loop", zap.Error(err),
					zap.Int64("revision", revision), zap.String("name", lw.name), zap.String("key", lw.key))
			}
			var appliedEvents []*clientv3.Event
			for _, event := range wresp.Events {
				switch event.Type {
				case clientv3.EventTypePut:
					if err := lw.putFn(event.Kv); err != nil {
						log.Error("put failed in watch loop", zap.Error(err),
							zap.Int64("revision", revision), zap.String("name", lw.name),
							zap.String("watch-key", lw.key), zap.ByteString("event-kv-key", event.Kv.Key))
					} else {
						if lw.reconcileDeletedKeys {
							appliedEvents = append(appliedEvents, event)
						}
						log.Debug("put successfully in watch loop", zap.String("name", lw.name),
							zap.ByteString("key", event.Kv.Key),
							logutil.ZapRedactByteString("value", event.Kv.Value))
					}
				case clientv3.EventTypeDelete:
					if err := lw.deleteFn(event.Kv); err != nil {
						log.Error("delete failed in watch loop", zap.Error(err),
							zap.Int64("revision", revision), zap.String("name", lw.name),
							zap.String("watch-key", lw.key), zap.ByteString("event-kv-key", event.Kv.Key))
					} else {
						if lw.reconcileDeletedKeys {
							appliedEvents = append(appliedEvents, event)
						}
						log.Debug("delete successfully in watch loop", zap.String("name", lw.name),
							zap.ByteString("key", event.Kv.Key))
					}
				}
			}
			if err := lw.postEventsFn(wresp.Events); err != nil {
				log.Error("run post event failed in watch loop", zap.Error(err),
					zap.Int64("revision", revision), zap.String("name", lw.name), zap.String("key", lw.key))
				// Record a callback that already published before the watch advances
				// or reloads, so a later snapshot can still reconcile it. Staged
				// callbacks leave this unset and stay untracked until post succeeds.
				if lw.publishInCallbacks {
					lw.noteAppliedKeys(appliedEvents)
				}
				var reloadFn func(context.Context) (int64, error)
				if lw.retryOnPostEventError {
					if lw.compactionReloadFn == nil {
						// Recreate the watch from the unadvanced revision so the
						// consumer can apply the same event batch again.
						return revision, err
					}
					// An event that remains invalid can otherwise block all newer
					// revisions. Reconcile the latest authoritative snapshot instead.
					reloadFn = lw.compactionReloadFn
				} else if lw.atomicLoadCallbacks {
					log.Warn("watch callback batch failed, reload from etcd in watch loop",
						zap.Int64("revision", revision), zap.String("name", lw.name),
						zap.String("key", lw.key), zap.Error(err))
					reloadFn = lw.load
				}
				if reloadFn != nil {
					// The snapshot supersedes the stream. Stop receiving events
					// while reload retries may back off indefinitely.
					closeWatch()
					loadedRevision, shouldContinue := lw.reloadWithRetry(ctx, reloadFn)
					if !shouldContinue {
						return max(revision, loadedRevision), nil
					}
					revision = loadedRevision
					continue
				}
			} else {
				lw.noteAppliedKeys(appliedEvents)
			}
			// For batched history, the header can be ahead of the last event.
			// Resume after the last event so a new watch still sees later batches.
			lastEvent := wresp.Events[len(wresp.Events)-1]
			revision = max(revision, lastEvent.Kv.ModRevision+1)
		}
		goto watchChanLoop // Use goto to avoid creating a new watchChan
	}
}

// reloadAfterCompaction uses the consumer-specific compaction reconciliation
// when configured and the watcher's regular full load otherwise.
func (lw *LoopWatcher) reloadAfterCompaction(ctx context.Context) (int64, bool) {
	loadFn := lw.load
	if lw.compactionReloadFn != nil {
		loadFn = lw.compactionReloadFn
	}
	return lw.reloadWithRetry(ctx, loadFn)
}

// reloadWithRetry rebuilds the watched state before a new watch is created.
// The retry state is local to this resync attempt, which continues until it
// succeeds or the watcher is stopped. The returned revision is the next
// revision after a successful reload, even when the boolean is false; zero
// means no reload completed. The boolean reports whether watching should
// continue. loadFn determines whether the caller performs a regular full load
// or a consumer-specific compaction reconciliation.
func (lw *LoopWatcher) reloadWithRetry(
	ctx context.Context,
	loadFn func(context.Context) (int64, error),
) (int64, bool) {
	retryInterval := lw.watchChangeRetryInterval
	for {
		loadedRevision, err := loadFn(ctx)
		if err == nil {
			return loadedRevision, ctx.Err() == nil
		}
		if ctx.Err() != nil {
			return 0, false
		}

		log.Warn("failed to reload watcher state, retrying",
			zap.String("name", lw.name), zap.String("key", lw.key),
			zap.Duration("retry-interval", retryInterval), zap.Error(err))
		retryTimer := time.NewTimer(retryInterval)
		select {
		case <-ctx.Done():
			retryTimer.Stop()
			return 0, false
		case <-retryTimer.C:
		}
		retryInterval = min(retryInterval*2, maxWatcherReloadRetryInterval)
	}
}

func (lw *LoopWatcher) load(ctx context.Context) (nextRevision int64, err error) {
	var (
		startKey              = lw.key
		limit                 = lw.loadBatchSize
		consistentLoad        = lw.consistentLoad || lw.reloadOnCompaction
		snapshotRevision      int64
		preErr                error
		callbackErr           error
		snapshotKeys          map[string]struct{}
		reconciledDeletedKeys []string
		loadCompleted         bool
	)
	opts := lw.buildLoadingOpts(limit, snapshotRevision)

	if lw.beforeLoadFn != nil {
		lw.beforeLoadFn()
	}
	if err := lw.preEventsFn([]*clientv3.Event{}); err != nil {
		preErr = err
		log.Error("run pre event failed in watch loop", zap.String("name", lw.name),
			zap.String("key", lw.key), zap.Error(err))
	}
	defer func() {
		complete := preErr == nil && callbackErr == nil && loadCompleted
		if lw.afterLoadFn != nil {
			lw.afterLoadFn(complete)
		}
		if consistentLoad && lw.atomicLoadCallbacks && !complete {
			return
		}
		if postErr := lw.postEventsFn([]*clientv3.Event{}); postErr != nil {
			log.Error("run post event failed in watch loop", zap.String("name", lw.name),
				zap.String("key", lw.key), zap.Error(postErr))
			if consistentLoad && err == nil {
				err = postErr
			}
			// Staged callbacks publish only when post succeeds, so a failed post
			// leaves loadedKeys unchanged. Consumers that already wrote inside
			// the callback keep those keys reconcilable, including deletions.
			if lw.publishInCallbacks && lw.reconcileDeletedKeys {
				for key := range snapshotKeys {
					lw.loadedKeys[key] = struct{}{}
				}
				for _, key := range reconciledDeletedKeys {
					delete(lw.loadedKeys, key)
				}
			}
			return
		}
		if preErr != nil || !lw.reconcileDeletedKeys {
			return
		}
		if loadCompleted && callbackErr == nil {
			lw.loadedKeys = snapshotKeys
			return
		}
		// Some callbacks may have succeeded before another callback failed. The
		// successful operations were committed by postEventsFn and must be
		// reflected in loadedKeys. In particular, removing successfully reconciled
		// deletions prevents retries from invoking non-idempotent delete callbacks
		// twice; recording puts ensures a later deletion can still be reconciled.
		for key := range snapshotKeys {
			lw.loadedKeys[key] = struct{}{}
		}
		for _, key := range reconciledDeletedKeys {
			delete(lw.loadedKeys, key)
		}
	}()
	// A consistent load must fail instead of advancing past callbacks that did
	// not apply. Unopted loads retain their legacy callback error semantics.
	if preErr != nil && consistentLoad {
		return 0, preErr
	}

	for {
		select {
		case <-ctx.Done():
			return 0, nil
		default:
		}
		resp, err := EtcdKVGetWithContext(ctx, lw.client, startKey, opts...)
		failpoint.Inject("meetEtcdError", func() {
			if limit > minLoadBatchSize {
				err = errors.New(codes.ResourceExhausted.String())
			}
		})
		if err != nil {
			log.Error("load failed in watch loop", zap.String("name", lw.name),
				zap.String("key", lw.key), zap.Error(err))
			if strings.Contains(err.Error(), codes.ResourceExhausted.String()) ||
				strings.Contains(err.Error(), codes.DeadlineExceeded.String()) {
				if limit == 0 {
					limit = maxLoadBatchSize
				} else if limit > minLoadBatchSize {
					limit /= 2
				} else {
					return 0, err
				}
				opts = lw.buildLoadingOpts(limit, snapshotRevision)
				continue
			}
			return 0, err
		}
		if consistentLoad {
			page := resp.Kvs
			if resp.More && len(page) > 0 {
				// WithLimit requests one extra key to use as the next page's cursor.
				startKey = string(page[len(page)-1].Key)
				page = page[:len(page)-1]
			}
			if snapshotRevision == 0 {
				snapshotRevision = resp.Header.Revision
				opts = lw.buildLoadingOpts(limit, snapshotRevision)
				if lw.reconcileDeletedKeys {
					snapshotKeys = make(map[string]struct{}, len(lw.loadedKeys))
				}
			}
			for _, item := range page {
				putErr := lw.putFn(item)
				if putErr != nil {
					if callbackErr == nil {
						callbackErr = putErr
					}
					log.Warn("put failed in watch loop when loading consistent snapshot", zap.String("name", lw.name), zap.String("watch-key", lw.key),
						zap.ByteString("key", item.Key), logutil.ZapRedactByteString("value", item.Value), zap.Error(putErr))
				} else {
					if lw.reconcileDeletedKeys {
						snapshotKeys[string(item.Key)] = struct{}{}
					}
					log.Debug("put successfully in watch loop when loading", zap.String("name", lw.name), zap.String("watch-key", lw.key),
						zap.ByteString("key", item.Key), logutil.ZapRedactByteString("value", item.Value))
				}
			}
			// Note: if there are no keys in etcd, the resp.More is false. It also means the load is finished.
			if !resp.More {
				if callbackErr == nil {
					reconciledDeletedKeys, callbackErr = lw.reconcileLoadedKeys(snapshotKeys, snapshotRevision)
				}
				loadCompleted = true
				return snapshotRevision + 1, callbackErr
			}
			continue
		}

		// Keep the legacy per-page loading semantics for consumers that do not
		// opt in to compaction reload. Their callbacks may publish each load
		// attempt, so pinning a revision could expose a partial snapshot if that
		// revision is compacted before a later page is read. Keep their hot loop
		// free of reconciliation bookkeeping as well.
		for i, item := range resp.Kvs {
			if i == len(resp.Kvs)-1 && resp.More {
				// If there are more keys, we need to load the next batch.
				// The last key in current batch is the start key of the next batch.
				startKey = string(item.Key)
				// To avoid to get the same key in the next batch,
				// we need to skip the last key for the current batch.
				continue
			}
			err = lw.putFn(item)
			if err != nil {
				log.Error("put failed in watch loop when loading", zap.String("name", lw.name), zap.String("watch-key", lw.key),
					zap.ByteString("key", item.Key), logutil.ZapRedactByteString("value", item.Value), zap.Error(err))
			} else {
				log.Debug("put successfully in watch loop when loading", zap.String("name", lw.name), zap.String("watch-key", lw.key),
					zap.ByteString("key", item.Key), logutil.ZapRedactByteString("value", item.Value))
			}
		}
		// Note: if there are no keys in etcd, the resp.More is false. It also means the load is finished.
		if !resp.More {
			return resp.Header.Revision + 1, err
		}
	}
}

func (lw *LoopWatcher) reconcileLoadedKeys(snapshotKeys map[string]struct{}, revision int64) ([]string, error) {
	if !lw.reconcileDeletedKeys {
		return nil, nil
	}
	trackedKeys := lw.loadedKeys
	if lw.additionalDeleteKeys != nil {
		if keys := lw.additionalDeleteKeys(); len(keys) > 0 {
			trackedKeys = maps.Clone(trackedKeys)
			for _, key := range keys {
				trackedKeys[key] = struct{}{}
			}
		}
	}
	var firstErr error
	var reconciledDeletedKeys []string
	for key := range trackedKeys {
		if _, ok := snapshotKeys[key]; ok {
			continue
		}
		kv := &mvccpb.KeyValue{Key: []byte(key), ModRevision: revision}
		if err := lw.deleteFn(kv); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			log.Warn("delete failed in watch loop when reconciling loaded keys",
				zap.String("name", lw.name), zap.String("key", key), zap.Error(err))
			continue
		}
		reconciledDeletedKeys = append(reconciledDeletedKeys, key)
	}
	return reconciledDeletedKeys, firstErr
}

func (lw *LoopWatcher) buildLoadingOpts(limit, revision int64) []clientv3.OpOption {
	// Sort by key to get the next key and we don't need to worry about the performance,
	// Because the default sort is just SortByKey and SortAscend
	opts := []clientv3.OpOption{
		clientv3.WithSort(clientv3.SortByKey, clientv3.SortAscend)}
	// In most cases, 'Get(foo, WithPrefix())' is equivalent to 'Get(foo, WithRange(GetPrefixRangeEnd(foo))'.
	// However, when the startKey changes, the two are no longer equivalent.
	// For example, the end key for 'WithRange(GetPrefixRangeEnd(foo))' is consistently 'fop'.
	// But when using 'Get(foo1, WithPrefix())', the end key becomes 'foo2', not 'fop'.
	// So, we use 'WithRange()' to avoid this problem.
	if lw.isWithPrefix {
		opts = append(opts, clientv3.WithRange(clientv3.GetPrefixRangeEnd(lw.key)))
	}
	if revision > 0 {
		opts = append(opts, clientv3.WithRev(revision))
	}
	// If limit is 0, it means no limit.
	// If limit is not 0, we need to add 1 to limit to get the next key.
	if limit == 0 {
		return opts
	}
	return append(opts, clientv3.WithLimit(limit+1))
}

// ForceLoad forces to load the key.
func (lw *LoopWatcher) ForceLoad() {
	// When NotLeader error happens, a large volume of force load requests will be received here,
	// so the minimal interval between two force loads (from etcd) is used to avoid the congestion.
	// Two-phase locking is also used to let most of the requests return directly without acquiring
	// the write lock and causing the system to choke.
	lw.forceLoadMu.RLock()
	if time.Since(lw.lastTimeForceLoad) < defaultEtcdRetryInterval {
		lw.forceLoadMu.RUnlock()
		return
	}
	lw.forceLoadMu.RUnlock()

	lw.forceLoadMu.Lock()
	if time.Since(lw.lastTimeForceLoad) < defaultEtcdRetryInterval {
		lw.forceLoadMu.Unlock()
		return
	}
	lw.lastTimeForceLoad = time.Now()
	lw.forceLoadMu.Unlock()

	select {
	case lw.forceLoadCh <- struct{}{}:
	default:
	}
}

// WaitLoad waits for the result to obtain whether data is loaded.
func (lw *LoopWatcher) WaitLoad() error {
	return <-lw.isLoadedCh
}

// SetLoadRetryTimes sets the retry times when loading data from etcd.
func (lw *LoopWatcher) SetLoadRetryTimes(times int) {
	lw.loadRetryTimes = times
}

// SetLoadBatchSize sets the batch size when loading data from etcd.
func (lw *LoopWatcher) SetLoadBatchSize(size int64) {
	lw.loadBatchSize = size
}

// SetConsistentLoad makes full loads use one etcd snapshot revision.
// It must be called before StartWatchLoop.
func (lw *LoopWatcher) SetConsistentLoad() {
	lw.consistentLoad = true
}

// SetAtomicLoadCallbacks prevents postEventsFn from publishing an incomplete
// consistent load. The consumer's put and delete callbacks must only stage
// changes, and postEventsFn must publish them only when it returns nil. A watch
// batch error reported by postEventsFn triggers a full reload unless
// SetRetryOnPostEventError is also enabled, so the consumer must make a full
// load authoritative. It must be called before StartWatchLoop together with
// SetConsistentLoad.
func (lw *LoopWatcher) SetAtomicLoadCallbacks() {
	lw.atomicLoadCallbacks = true
}

// SetSnapshotCallbacks enables revision-consistent full loads, atomic load
// callbacks, and reloading after compaction. The before callback runs before
// each load; after reports whether the snapshot read and all item callbacks
// completed. It must be called before StartWatchLoop.
func (lw *LoopWatcher) SetSnapshotCallbacks(before func(), after func(complete bool)) {
	lw.SetReloadOnCompaction()
	lw.SetAtomicLoadCallbacks()
	lw.beforeLoadFn, lw.afterLoadFn = before, after
}

// SetInitialLoadSuccessFn sets a callback that runs after the initial load succeeds.
// It must be called before StartWatchLoop.
func (lw *LoopWatcher) SetInitialLoadSuccessFn(fn func()) {
	lw.initialLoadSuccessFn = fn
}

// SetInitialLoadFn replaces the regular full load for every initial attempt,
// including the first. The callback must return the next revision to watch.
// SetInitialLoadRetryFn still replaces it after the first attempt fails.
// It must be called before StartWatchLoop.
func (lw *LoopWatcher) SetInitialLoadFn(fn func(context.Context) (int64, error)) {
	lw.initialLoadFn = fn
}

// SetInitialLoadRetryFn sets a consumer-specific reconciliation callback for
// retries after the first initial load attempt fails. The callback must return
// the next revision to watch after reconciliation. It must be called before
// StartWatchLoop.
func (lw *LoopWatcher) SetInitialLoadRetryFn(fn func(context.Context) (int64, error)) {
	lw.initialLoadRetryFn = fn
}

// SetReloadOnCompaction enables a full, revision-consistent snapshot reload
// after compaction without retaining watched keys or reconciling deletions.
// Load callback errors are propagated in this mode so a failed reload cannot
// advance the watch revision. It must be called before StartWatchLoop. Callers
// must tolerate partial application and replay; batch-publishing consumers must
// keep failed loads private.
func (lw *LoopWatcher) SetReloadOnCompaction() {
	lw.reloadOnCompaction = true
}

// SetCompactionReloadFn sets a consumer-specific compaction reload and enables
// it. The callback must return the next revision to watch after reconciliation.
// When SetRetryOnPostEventError is also enabled, the callback reconciles a
// failed live event batch from the latest authoritative snapshot. It must be
// called before StartWatchLoop.
func (lw *LoopWatcher) SetCompactionReloadFn(fn func(context.Context) (int64, error)) {
	lw.compactionReloadFn = fn
}

// SetRetryOnPostEventError prevents a failed postEventsFn call from advancing
// past unapplied data. When a custom compaction reload is configured, it
// reconciles the latest authoritative snapshot; otherwise, it recreates the
// watch from the unadvanced revision. It must be called before StartWatchLoop.
// Callbacks must keep changes private until postEventsFn publishes them and
// tolerate replay. This behavior takes precedence over the full reload enabled
// by SetAtomicLoadCallbacks.
func (lw *LoopWatcher) SetRetryOnPostEventError() {
	lw.retryOnPostEventError = true
}

// SetPublishInCallbacks records keys whose put or delete callbacks returned nil
// even when postEventsFn fails, including a live batch that then advances the
// watch. Enable it only when those callbacks have already published to the
// consumer's store. Staged callbacks must leave it unset and wait until post
// succeeds. It must be called before StartWatchLoop together with
// SetReconcileDeletedKeys. It does not require SetRetryOnPostEventError.
func (lw *LoopWatcher) SetPublishInCallbacks() {
	lw.publishInCallbacks = true
}

// noteAppliedKeys records callbacks that already returned nil. appliedEvents is
// empty unless deletion reconciliation is enabled, which also allocates loadedKeys.
func (lw *LoopWatcher) noteAppliedKeys(events []*clientv3.Event) {
	for _, event := range events {
		if event.Type == clientv3.EventTypeDelete {
			delete(lw.loadedKeys, string(event.Kv.Key))
			continue
		}
		lw.loadedKeys[string(event.Kv.Key)] = struct{}{}
	}
}

// SetReconcileDeletedKeys enables deletion reconciliation and full snapshot
// reload after compaction.
// It must be called before StartWatchLoop. Since this keeps one entry per
// watched key, callers should only enable it for prefixes with bounded key cardinality.
func (lw *LoopWatcher) SetReconcileDeletedKeys() {
	lw.reconcileDeletedKeys = true
	lw.loadedKeys = make(map[string]struct{})
	lw.reloadOnCompaction = true
}

// SetAdditionalDeleteKeys adds keys to full-snapshot deletion reconciliation.
// Call it with SetReconcileDeletedKeys before starting the watch loop.
func (lw *LoopWatcher) SetAdditionalDeleteKeys(keys func() []string) {
	lw.additionalDeleteKeys = keys
}
