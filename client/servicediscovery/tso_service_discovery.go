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

package servicediscovery

import (
	"context"
	"crypto/tls"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gogo/protobuf/proto"
	"go.uber.org/zap"
	"google.golang.org/grpc"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/tsopb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/client/clients/metastorage"
	"github.com/tikv/pd/client/constants"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/retry"
	"github.com/tikv/pd/client/pkg/utils/grpcutil"
)

const (
	// tsoSvcDiscoveryFormat defines the key prefix for keyspace group primary election.
	// The entire key is in the format of "/ms/<cluster-id>/tso/<group-id>/primary".
	// The <group-id> is 5 digits integer with leading zeros.
	tsoSvcDiscoveryFormat = "/ms/%d/tso/%05d/primary"
	// initRetryInterval is the rpc retry interval during the initialization phase.
	initRetryInterval = time.Second
	// checkMemberMaxRetryInterval and checkMemberMaxRetryTimes bound the retries of
	// CheckMemberChanged, which callers use after a primary change is detected.
	checkMemberMaxRetryInterval = 500 * time.Millisecond
	checkMemberMaxRetryTimes    = 10
)

var _ ServiceDiscovery = (*tsoServiceDiscovery)(nil)

// errNoPrimaryURL is returned when the queried TSO node knows the keyspace group meta
// but does not serve its allocator, so no primary URL is available from that node.
var errNoPrimaryURL = errors.New("no primary url found in the keyspace group")

// keyspaceGroupSvcDiscovery is used for discovering the serving endpoints of the keyspace
// group to which the keyspace belongs
type keyspaceGroupSvcDiscovery struct {
	sync.RWMutex
	group *tsopb.KeyspaceGroup
	// primaryURL is the primary serving URL
	primaryURL string
	// secondaryURLs are TSO secondary serving URL
	secondaryURLs []string
	// urls are the primary/secondary serving URL
	urls []string

	// modRevision is used to avoid updating stale info, it is provided by etcd watcher on the server side and increases
	// monotonically.
	// If the tso response mod revision is less than the client mod revision, it means that the keyspace group information of
	// the request tso server is stale, we should ignore the update and try to another tso service.
	modRevision atomic.Uint64
}

func (k *keyspaceGroupSvcDiscovery) getModRevision() uint64 {
	return k.modRevision.Load()
}

// metaChanged indicates whether the keyspace group meta has been updated,
// it doesn't include the change of primary URLs.
func (k *keyspaceGroupSvcDiscovery) update(
	keyspaceGroup *tsopb.KeyspaceGroup,
	newPrimaryURL string,
	secondaryURLs, urls []string,
	modRevision uint64,
) (oldPrimaryURL string, primarySwitched, metaChanged, membersChanged bool) {
	k.Lock()
	defer k.Unlock()
	// the mod revision just ensures the member use is the latest one, and the primary can't be protected by the mod revision.
	if k.getModRevision() > modRevision {
		return "", false, false, false
	}
	// If the new primary URL is empty, we don't switch the primary URL.
	oldPrimaryURL = k.primaryURL
	if len(newPrimaryURL) > 0 {
		primarySwitched = !strings.EqualFold(oldPrimaryURL, newPrimaryURL)
		k.primaryURL = newPrimaryURL
	}
	metaChanged = true
	oldURLs := slices.Compact(slices.Sorted(slices.Values(k.urls)))
	newURLs := slices.Compact(slices.Sorted(slices.Values(urls)))
	oldSecondaries := slices.Compact(slices.Sorted(slices.Values(k.secondaryURLs)))
	newSecondaries := slices.Compact(slices.Sorted(slices.Values(secondaryURLs)))
	membersChanged = primarySwitched || !slices.Equal(oldURLs, newURLs) || !slices.Equal(oldSecondaries, newSecondaries)
	if !reflect.DeepEqual(k.secondaryURLs, secondaryURLs) {
		k.secondaryURLs = secondaryURLs
	}

	k.group = keyspaceGroup
	k.urls = urls
	k.modRevision.Store(modRevision)
	return
}

// tsoServerDiscovery is for discovering the serving endpoints of the TSO servers
// TODO: dynamically update the TSO server URLs in the case of TSO server failover
// and scale-out/in.
type tsoServerDiscovery struct {
	sync.RWMutex
	urls []string
	// used for round-robin load balancing
	selectIdx int
}

// tsoServiceDiscovery is the service discovery client of the independent TSO service
type tsoServiceDiscovery struct {
	metacli          metastorage.Client
	serviceDiscovery ServiceDiscovery
	clusterID        uint64
	keyspaceID       atomic.Uint32
	keyspaceMeta     *keyspacepb.KeyspaceMeta // keyspace metadata

	// defaultDiscoveryKey is the etcd path used for discovering the serving endpoints of
	// the default keyspace group
	defaultDiscoveryKey string
	// tsoServersDiscovery is for discovering the serving endpoints of the TSO servers
	*tsoServerDiscovery

	// keyspaceGroupSD is for discovering the serving endpoints of the keyspace group
	keyspaceGroupSD *keyspaceGroupSvcDiscovery

	// URL -> a gRPC connection
	clientConns sync.Map // Store as map[string]*grpc.ClientConn

	// tsoLeaderUpdatedCb will be called when the TSO leader is updated.
	tsoLeaderUpdatedCb LeaderSwitchedCallbackFunc
	callbacks          serviceCallbacks

	checkMembershipCh chan struct{}

	ctx                  context.Context
	cancel               context.CancelFunc
	wg                   sync.WaitGroup
	printFallbackLogOnce sync.Once

	tlsCfg *tls.Config

	// Client option.
	option *opt.Option
}

// NewTSOServiceDiscovery returns a new client-side service discovery for the independent TSO service.
func NewTSOServiceDiscovery(
	ctx context.Context, metacli metastorage.Client, serviceDiscovery ServiceDiscovery,
	keyspaceID uint32, keyspaceMeta *keyspacepb.KeyspaceMeta, tlsCfg *tls.Config, option *opt.Option,
) ServiceDiscovery {
	ctx, cancel := context.WithCancel(ctx)
	c := &tsoServiceDiscovery{
		ctx:               ctx,
		cancel:            cancel,
		metacli:           metacli,
		serviceDiscovery:  serviceDiscovery,
		clusterID:         serviceDiscovery.GetClusterID(),
		keyspaceMeta:      keyspaceMeta,
		tlsCfg:            tlsCfg,
		option:            option,
		checkMembershipCh: make(chan struct{}, 1),
	}
	c.keyspaceID.Store(keyspaceID)
	c.keyspaceGroupSD = &keyspaceGroupSvcDiscovery{
		primaryURL:    "",
		secondaryURLs: make([]string, 0),
		urls:          make([]string, 0),
		modRevision:   atomic.Uint64{},
	}
	c.tsoServerDiscovery = &tsoServerDiscovery{urls: make([]string, 0)}
	// Start with the default keyspace group. The actual keyspace group, to which the keyspace belongs,
	// will be discovered later.
	c.defaultDiscoveryKey = fmt.Sprintf(tsoSvcDiscoveryFormat, c.clusterID, constants.DefaultKeyspaceGroupID)

	log.Info("created tso service discovery",
		zap.Uint64("cluster-id", c.clusterID),
		zap.Uint32("keyspace-id", keyspaceID),
		zap.Any("keyspace-meta", keyspaceMeta),
		zap.String("default-discovery-key", c.defaultDiscoveryKey))

	return c
}

// Init initialize the concrete client underlying
func (c *tsoServiceDiscovery) Init() error {
	log.Info("initializing tso service discovery",
		zap.Int("max-retry-times", c.option.MaxRetryTimes),
		zap.Duration("retry-interval", initRetryInterval))
	if err := retry.Retry(c.ctx, c.option.MaxRetryTimes, initRetryInterval, c.updateMember); err != nil {
		log.Error("failed to update member. initialization failed.", zap.Error(err))
		c.cancel()
		return err
	}
	c.wg.Add(1)
	go c.startCheckMemberLoop()
	return nil
}

// Close releases all resources
func (c *tsoServiceDiscovery) Close() {
	if c == nil {
		return
	}
	log.Info("closing tso service discovery")

	c.cancel()
	c.wg.Wait()

	c.clientConns.Range(func(key, cc any) bool {
		if err := cc.(*grpc.ClientConn).Close(); err != nil {
			log.Warn("[tso] failed to close gRPC clientConn", errs.ZapError(errs.ErrCloseGRPCConn, err))
		}
		c.clientConns.Delete(key)
		return true
	})

	log.Info("tso service discovery is closed")
}

func (c *tsoServiceDiscovery) startCheckMemberLoop() {
	defer c.wg.Done()

	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	ticker := time.NewTicker(MemberUpdateInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.checkMembershipCh:
		case <-ticker.C:
		case <-ctx.Done():
			log.Info("[tso] exit check member loop")
			return
		}
		// Make sure MaxRetryTimes * initRetryInterval is far less than memberUpdateInterval,
		// so that we can speed up the process of tso service discovery when failover happens on the
		// tso service side and also ensures it won't call updateMember too frequently during normal time.
		if err := c.updateMemberWithBackoff(c.getPrimaryURL(), initRetryInterval, c.option.MaxRetryTimes); err != nil {
			log.Error("[tso] failed to update member", errs.ZapError(err))
		}
	}
}

// GetClusterID returns the ID of the cluster
func (c *tsoServiceDiscovery) GetClusterID() uint64 {
	return c.clusterID
}

// GetKeyspaceID returns the ID of the keyspace
func (c *tsoServiceDiscovery) GetKeyspaceID() uint32 {
	return c.keyspaceID.Load()
}

// SetKeyspaceID sets the ID of the keyspace
func (c *tsoServiceDiscovery) SetKeyspaceID(keyspaceID uint32) {
	c.keyspaceID.Store(keyspaceID)
}

// GetKeyspaceGroupID returns the ID of the keyspace group. If the keyspace group is unknown,
// it returns the default keyspace group ID.
func (c *tsoServiceDiscovery) GetKeyspaceGroupID() uint32 {
	c.keyspaceGroupSD.RLock()
	defer c.keyspaceGroupSD.RUnlock()
	if c.keyspaceGroupSD.group == nil {
		return constants.DefaultKeyspaceGroupID
	}
	return c.keyspaceGroupSD.group.Id
}

// GetServiceURLs returns the URLs of the tso primary/secondary URL of this keyspace group.
// For testing use. It should only be called when the client is closed.
func (c *tsoServiceDiscovery) GetServiceURLs() []string {
	c.keyspaceGroupSD.RLock()
	defer c.keyspaceGroupSD.RUnlock()
	return c.keyspaceGroupSD.urls
}

// GetServingEndpointClientConn returns the grpc client connection of the serving endpoint
// which is the primary in a primary/secondary configured cluster.
func (c *tsoServiceDiscovery) GetServingEndpointClientConn() *grpc.ClientConn {
	if cc, ok := c.clientConns.Load(c.getPrimaryURL()); ok {
		return cc.(*grpc.ClientConn)
	}
	return nil
}

// GetClientConns returns the mapping {URL -> a gRPC connection}
func (c *tsoServiceDiscovery) GetClientConns() *sync.Map {
	return &c.clientConns
}

// GetServingURL returns the serving endpoint which is the primary in a
// primary/secondary configured cluster.
func (c *tsoServiceDiscovery) GetServingURL() string {
	return c.getPrimaryURL()
}

// GetBackupURLs gets the URLs of the current reachable and healthy
// backup service endpoints. Backup service endpoints are secondaries in
// a primary/secondary configured cluster.
func (c *tsoServiceDiscovery) GetBackupURLs() []string {
	return c.getSecondaryURLs()
}

// GetOrCreateGRPCConn returns the corresponding grpc client connection of the given URL.
func (c *tsoServiceDiscovery) GetOrCreateGRPCConn(url string) (*grpc.ClientConn, error) {
	return c.GetOrCreateGRPCConnWithContext(c.ctx, url)
}

// GetOrCreateGRPCConnWithContext bounds connection setup by the caller's context.
func (c *tsoServiceDiscovery) GetOrCreateGRPCConnWithContext(ctx context.Context, url string) (*grpc.ClientConn, error) {
	return grpcutil.GetOrCreateGRPCConn(ctx, &c.clientConns, url, c.tlsCfg, c.option.GRPCDialOptions...)
}

// RemoveClientConn removes and closes the gRPC connection of the given URL.
func (c *tsoServiceDiscovery) RemoveClientConn(url string) {
	cc, ok := c.clientConns.LoadAndDelete(url)
	if !ok {
		return
	}
	if err := cc.(*grpc.ClientConn).Close(); err != nil {
		log.Warn("[tso] failed to close gRPC clientConn", errs.ZapError(errs.ErrCloseGRPCConn, err))
	}
}

// ScheduleCheckMemberChanged is used to trigger a check to see if there is any change in service endpoints.
func (c *tsoServiceDiscovery) ScheduleCheckMemberChanged() {
	select {
	case c.checkMembershipCh <- struct{}{}:
	default:
	}
}

// CheckMemberChanged Immediately check if there is any membership change among the primary/secondaries in
// a primary/secondary configured cluster.
func (c *tsoServiceDiscovery) CheckMemberChanged() error {
	// Read the primary before any query so that a switch made by others meanwhile is noticed.
	oldPrimaryURL := c.getPrimaryURL()
	if err := c.serviceDiscovery.CheckMemberChanged(); err != nil {
		log.Warn("[tso] failed to check member changed", errs.ZapError(err))
	}
	if err := c.updateMemberWithBackoff(oldPrimaryURL, checkMemberMaxRetryInterval, checkMemberMaxRetryTimes); err != nil {
		log.Error("[tso] failed to update member", errs.ZapError(err))
		return err
	}
	return nil
}

// updateMemberWithBackoff calls updateMember until it succeeds or the primary is no longer
// oldPrimaryURL, at most maxRetryTimes times however long each call takes. The interval
// starts from UpdateMemberBackOffBaseTime and doubles up to maxInterval: during a planned
// primary transfer, the old primary rejects requests before the new primary is elected, so
// the first query often misses the new primary, which becomes ready tens of milliseconds later.
//
// For example, with a maxInterval of 500ms, the waits between attempts are 20ms, 40ms,
// 80ms, 160ms, 320ms and then 500ms each, so the retries start about 20ms, 60ms, 140ms,
// 300ms and 620ms after the first attempt, plus the time each attempt takes.
func (c *tsoServiceDiscovery) updateMemberWithBackoff(
	oldPrimaryURL string, maxInterval time.Duration, maxRetryTimes int,
) error {
	return execWithBackoff(c.ctx, maxInterval, maxRetryTimes, func() error {
		err := c.updateMember()
		// Another caller, such as the background check loop, may find the new primary while
		// the servers queried here still miss it, so stop once the primary has switched.
		if err != nil && !strings.EqualFold(c.getPrimaryURL(), oldPrimaryURL) {
			return nil
		}
		return err
	})
}

// execWithBackoff calls fn until it succeeds, at most maxRetryTimes times. It bounds the
// calls instead of the total backoff, which does not count the time each call takes.
func execWithBackoff(ctx context.Context, maxInterval time.Duration, maxRetryTimes int, fn func() error) error {
	bo := retry.InitialBackoffer(UpdateMemberBackOffBaseTime, maxInterval, 0)
	attempts := 0
	bo.SetRetryableChecker(func(error) bool { return attempts < maxRetryTimes }, true)
	return bo.Exec(ctx, func() error {
		attempts++
		return fn()
	})
}

// ExecAndAddLeaderSwitchedCallback executes the callback once and adds it to the callback list then.
func (c *tsoServiceDiscovery) ExecAndAddLeaderSwitchedCallback(callback LeaderSwitchedCallbackFunc) {
	url := c.getPrimaryURL()
	if len(url) > 0 {
		if err := callback(url); err != nil {
			log.Error("[tso] failed to call back when tso global service url update", zap.String("url", url), errs.ZapError(err))
		}
	}
	c.tsoLeaderUpdatedCb = callback
}

// AddLeaderSwitchedCallback adds callbacks which will be called when the primary in
// a primary/secondary configured cluster is switched.
func (*tsoServiceDiscovery) AddLeaderSwitchedCallback(LeaderSwitchedCallbackFunc) {}

// AddMembersChangedCallback adds callbacks which will be called when any primary/secondary
// in a primary/secondary configured cluster is changed.
func (c *tsoServiceDiscovery) AddMembersChangedCallback(cb func()) {
	c.callbacks.addMembersChangedCallback(cb)
}

// GetServiceClient implements ServiceDiscovery
func (c *tsoServiceDiscovery) GetServiceClient() ServiceClient {
	return c.serviceDiscovery.GetServiceClient()
}

// GetServiceClientByKind implements ServiceDiscovery
func (c *tsoServiceDiscovery) GetServiceClientByKind(kind APIKind) ServiceClient {
	return c.serviceDiscovery.GetServiceClientByKind(kind)
}

// GetAllServiceClients implements ServiceDiscovery
func (c *tsoServiceDiscovery) GetAllServiceClients() []ServiceClient {
	return c.serviceDiscovery.GetAllServiceClients()
}

// getPrimaryURL returns the primary URL.
func (c *tsoServiceDiscovery) getPrimaryURL() string {
	c.keyspaceGroupSD.RLock()
	defer c.keyspaceGroupSD.RUnlock()
	return c.keyspaceGroupSD.primaryURL
}

// getSecondaryURLs returns the secondary URLs.
func (c *tsoServiceDiscovery) getSecondaryURLs() []string {
	c.keyspaceGroupSD.RLock()
	defer c.keyspaceGroupSD.RUnlock()
	return c.keyspaceGroupSD.secondaryURLs
}

func (c *tsoServiceDiscovery) afterPrimarySwitched(oldPrimary, newPrimary string) error {
	// Run callbacks
	if c.tsoLeaderUpdatedCb != nil {
		if err := c.tsoLeaderUpdatedCb(newPrimary); err != nil {
			return err
		}
	}
	log.Info("[tso] switch primary",
		zap.String("new-primary", newPrimary),
		zap.String("old-primary", oldPrimary))
	return nil
}

// hasKeyspaceGroupIDConfig checks if the keyspace has been assigned a keyspace group
// by checking if tso_keyspace_group_id is present in its config and not equal to 0.
// Returns the keyspace group ID and true if the keyspace has tso_keyspace_group_id configured
// with a non-zero value (should block fallback), false otherwise.
// If keyspaceMeta is nil (not passed from upper layer), returns (0, false).
// If the configured value is 0 (default group), returns (0, false) to allow fallback.
func (c *tsoServiceDiscovery) hasKeyspaceGroupIDConfig() (uint32, bool) {
	if c.keyspaceMeta == nil || c.keyspaceMeta.Config == nil {
		return 0, false
	}

	groupIDStr, exists := c.keyspaceMeta.Config[constants.TSOKeyspaceGroupIDKey]
	if !exists {
		return 0, false
	}

	groupID, parseErr := strconv.ParseUint(groupIDStr, 10, 32)
	if parseErr != nil {
		// If parsing fails, treat it as not configured, allow fallback
		return 0, false
	}

	groupIDUint32 := uint32(groupID)

	// If the keyspace group ID is 0 (default group), return false to allow fallback
	if groupIDUint32 == constants.DefaultKeyspaceGroupID {
		return 0, false
	}

	// The keyspace has been assigned to a non-default keyspace group
	return groupIDUint32, true
}

// checkAndHandleFallbackInMicroserviceMode checks if fallback is allowed when TSO server is unavailable
// in microservice mode. Returns an error if fallback is not allowed, nil otherwise.
// Only keyspaces with tso_keyspace_group_id in their config should not fallback.
// This is to support backward compatibility for keyspaces that have not been assigned
// to any keyspace group yet (they should still use the default group 0).
// If the keyspace meta has tso_keyspace_group_id configured as 0, fallback to group 0 is allowed.
func (c *tsoServiceDiscovery) checkAndHandleFallbackInMicroserviceMode(keyspaceID uint32) error {
	srvDiscovery := c.serviceDiscovery.(*serviceDiscovery)
	clusterInfo, err := srvDiscovery.getClusterInfo(
		c.ctx, c.serviceDiscovery.GetServingURL(), srvDiscovery.option.Timeout)
	if err != nil {
		log.Warn("[tso] failed to get cluster info to check service mode",
			zap.Uint32("keyspace-id", keyspaceID),
			errs.ZapError(err))
		return err
	}

	// If we are in API_SVC_MODE (microservice mode), check if fallback is allowed
	if len(clusterInfo.ServiceModes) > 0 && clusterInfo.ServiceModes[0] == pdpb.ServiceMode_API_SVC_MODE {
		// Check if the keyspace has been assigned a keyspace group
		// Only keyspaces with tso_keyspace_group_id configured (and not equal to 0) should not fallback
		groupID, shouldBlockFallback := c.hasKeyspaceGroupIDConfig()
		if shouldBlockFallback {
			// This keyspace has been assigned to a non-default keyspace group, don't fallback
			log.Warn("[tso] in microservice mode but no TSO server available - cannot fallback to group 0",
				zap.Uint32("keyspace-id", keyspaceID),
				zap.Uint32("keyspace-group-id", groupID),
				zap.String("service-mode", clusterInfo.ServiceModes[0].String()))
			return errors.New("no TSO microservice available in microservice mode")
		}
		// Keyspace doesn't have tso_keyspace_group_id config or it's configured as 0, allow fallback
		log.Info("[tso] keyspace has no tso_keyspace_group_id config or configured as 0, allowing fallback to group 0",
			zap.Uint32("keyspace-id", keyspaceID),
			zap.Any("keyspace-meta", c.keyspaceMeta),
			zap.String("service-mode", clusterInfo.ServiceModes[0].String()))
	}

	return nil
}

func (c *tsoServiceDiscovery) updateMember() error {
	// The keyspace membership or the primary serving URL of the keyspace group, to which this
	// keyspace belongs, might have been changed. We need to query tso servers to get the latest info.
	tsoServerURL, err := c.getTSOServer(c.serviceDiscovery)
	if err != nil {
		log.Error("[tso] failed to get tso server", errs.ZapError(err))
		return err
	}

	failpoint.Inject("tsoServerURLOverride", func(val failpoint.Value) {
		if val, ok := val.(string); ok {
			tsoServerURL = val
		}
	})

	err = c.updateMemberInner(tsoServerURL)
	// the url is not one of the group members, so it can't get the primary URL but can get the keyspace meta info.
	// If met errNoPrimaryURL error, it should try to get primary url from the member url.
	if errors.ErrorEqual(err, errNoPrimaryURL) {
		urls := c.getSecondaryURLs()
		if len(urls) == 0 {
			return err
		}
		url := urls[rand.IntN(len(urls))]
		err = c.updateMemberInner(url)
	}
	return err
}

func (c *tsoServiceDiscovery) updateMemberInner(tsoServerURL string) error {
	keyspaceID := c.GetKeyspaceID()
	var keyspaceGroup *tsopb.KeyspaceGroup
	var modRevision uint64
	var err error
	curModRevision := c.keyspaceGroupSD.getModRevision()
	if len(tsoServerURL) > 0 {
		keyspaceGroup, modRevision, err = c.findGroupByKeyspaceID(keyspaceID, tsoServerURL, UpdateMemberTimeout, c.keyspaceGroupSD.getModRevision())
		if err != nil {
			log.Error("[tso] failed to find the keyspace group",
				zap.Uint32("keyspace-id-in-request", keyspaceID),
				zap.String("tso-server-url", tsoServerURL),
				zap.Uint64("response-mod-revision", modRevision),
				zap.Uint64("current-mod-revision", curModRevision),
				errs.ZapError(err))
			return err
		}
	} else {
		// When service mode is API (microservice) and the keyspace already belongs to a specific
		// keyspace group (has tso_keyspace_group_id configured), we must not fall back to the
		// legacy default group even if all microservice endpoints are unavailable.
		// checkAndHandleFallbackInMicroserviceMode inspects this and returns error when fallback
		// is forbidden.
		if err := c.checkAndHandleFallbackInMicroserviceMode(keyspaceID); err != nil {
			return err
		}

		// For keyspaces without tso_keyspace_group_id (null or default keyspace) running against older PD
		// that do not fill GetClusterInfoResponse.TsoUrls, fall back to the legacy discovery path that
		// looks up the primary in etcd for backward compatibility.
		c.printFallbackLogOnce.Do(func() {
			log.Warn("[tso] no tso server URL found,"+
				" fallback to the legacy path to discover from etcd directly",
				zap.Uint32("keyspace-id-in-request", keyspaceID),
				zap.String("tso-server-url", tsoServerURL),
				zap.String("discovery-key", c.defaultDiscoveryKey))
		})

		// Inject a failpoint to verify that in TSO MCS mode, we should NOT reach discoverWithLegacyPath
		// This failpoint is used in tests to ensure proper code path execution
		failpoint.Inject("assertNotReachLegacyPath", func(val failpoint.Value) {
			if shouldPanic, ok := val.(bool); ok && shouldPanic {
				panic("BUG: In TSO MCS mode, should not fallback to discoverWithLegacyPath when TSO server is temporarily unavailable")
			}
		})

		urls, err := c.discoverWithLegacyPath()
		if err != nil {
			return err
		}
		if len(urls) == 0 {
			return errors.New("no tso server url found")
		}
		members := make([]*tsopb.KeyspaceGroupMember, 0, len(urls))
		for _, url := range urls {
			members = append(members, &tsopb.KeyspaceGroupMember{Address: url})
		}
		members[0].IsPrimary = true
		keyspaceGroup = &tsopb.KeyspaceGroup{
			Id:      constants.DefaultKeyspaceGroupID,
			Members: members,
		}
	}

	oldGroupID := c.GetKeyspaceGroupID()
	if oldGroupID != keyspaceGroup.Id {
		log.Info("[tso] the keyspace group changed",
			zap.Uint32("keyspace-id", keyspaceID),
			zap.Uint32("new-keyspace-group-id", keyspaceGroup.Id),
			zap.Uint32("old-keyspace-group-id", oldGroupID))
	}

	// Initialize the serving URL from the returned keyspace group info.
	primaryURL := ""
	secondaryURLs := make([]string, 0)
	urls := make([]string, 0, len(keyspaceGroup.Members))
	for _, m := range keyspaceGroup.Members {
		urls = append(urls, m.Address)
		if m.IsPrimary {
			primaryURL = m.Address
		} else {
			secondaryURLs = append(secondaryURLs, m.Address)
		}
	}

	// If the primary URL is not empty, we need to create a grpc connection to it, and do it
	// out of the critical section of the keyspace group service discovery.
	if len(primaryURL) > 0 {
		if primarySwitched := !strings.EqualFold(primaryURL, c.getPrimaryURL()); primarySwitched {
			if _, err := c.GetOrCreateGRPCConn(primaryURL); err != nil {
				log.Warn("[tso] failed to connect the next primary",
					zap.Uint32("keyspace-id-in-request", keyspaceID),
					zap.String("tso-server-url", tsoServerURL),
					zap.String("next-primary", primaryURL), errs.ZapError(err))
				return err
			}
		}
	}

	oldPrimary, primarySwitched, metaChanged, membersChanged :=
		c.keyspaceGroupSD.update(keyspaceGroup, primaryURL, secondaryURLs, urls, modRevision)
	if membersChanged {
		defer c.callbacks.onMembersChanged()
	}

	if primarySwitched {
		log.Info("[tso] updated keyspace group service discovery info",
			zap.Uint32("keyspace-id-in-request", keyspaceID),
			zap.String("tso-server-url", tsoServerURL),
			zap.String("keyspace-group-service", keyspaceGroup.String()))
		if err := c.afterPrimarySwitched(oldPrimary, primaryURL); err != nil {
			return err
		}
	}

	// Even if the primary URL is empty, we still updated other returned info above, including the
	// keyspace group info and the secondary url.
	if len(primaryURL) == 0 {
		return errNoPrimaryURL
	}
	if !metaChanged {
		log.Warn("[tso] failed to update keyspace group, met stale keyspace group info", zap.Uint64("modRevision", modRevision))
		return errors.Errorf("keyspace group modRevision is stale, current modRevision: %d, new modRevision: %d", c.keyspaceGroupSD.getModRevision(), modRevision)
	}
	return nil
}

// Query the keyspace group info from the tso server by the keyspace ID. The server side will return
// the info of the keyspace group to which this keyspace belongs.
func (c *tsoServiceDiscovery) findGroupByKeyspaceID(
	keyspaceID uint32, tsoSrvURL string, timeout time.Duration, modRevision uint64,
) (*tsopb.KeyspaceGroup, uint64, error) {
	failpoint.Inject("unexpectedCallOfFindGroupByKeyspaceID", func(val failpoint.Value) {
		keyspaceToCheck, ok := val.(int)
		if ok && keyspaceID == uint32(keyspaceToCheck) {
			panic("findGroupByKeyspaceID is called unexpectedly")
		}
	})
	ctx, cancel := context.WithTimeout(c.ctx, timeout)
	defer cancel()

	cc, err := c.GetOrCreateGRPCConn(tsoSrvURL)
	if err != nil {
		return nil, 0, err
	}

	resp, err := tsopb.NewTSOClient(cc).FindGroupByKeyspaceID(
		ctx, &tsopb.FindGroupByKeyspaceIDRequest{
			Header: &tsopb.RequestHeader{
				ClusterId: c.clusterID,
				Keyspace: &tsopb.RequestHeader_KeyspaceId{
					KeyspaceId: keyspaceID,
				},
				KeyspaceGroupId: constants.DefaultKeyspaceGroupID,
				CalleeId:        grpcutil.GetCalleeID(tsoSrvURL),
			},
			Keyspace: &tsopb.FindGroupByKeyspaceIDRequest_KeyspaceId{
				KeyspaceId: keyspaceID,
			},
			ModRevision: modRevision,
		})
	if err != nil {
		attachErr := errors.Errorf("error:%s target:%s status:%s",
			err, cc.Target(), cc.GetState().String())
		return nil, 0, errs.ErrClientFindGroupByKeyspaceID.Wrap(attachErr).GenWithStackByCause()
	}
	if err := resp.GetHeader().GetError(); err != nil {
		if strings.Contains(err.GetMessage(), errs.MismatchCalleeIDErr) {
			// If the callee ID mismatches, the existing gRPC connection is stale and must be recreated.
			c.RemoveClientConn(tsoSrvURL)
		}
		attachErr := errors.Errorf("error:%s target:%s status:%s",
			resp.GetHeader().GetError().String(), cc.Target(), cc.GetState().String())
		return nil, 0, errs.ErrClientFindGroupByKeyspaceID.Wrap(attachErr).GenWithStackByCause()
	}
	if resp.KeyspaceGroup == nil {
		attachErr := errors.Errorf("error:%s target:%s status:%s",
			"no keyspace group found", cc.Target(), cc.GetState().String())
		return nil, 0, errs.ErrClientFindGroupByKeyspaceID.Wrap(attachErr).GenWithStackByCause()
	}
	if resp.ModRevision < modRevision {
		attachErr := errors.Errorf("error:%s target:%s response mod revision:%d current mod revision:%d",
			"response mod revision less than the given mod revision", cc.Target(), resp.ModRevision, modRevision)
		return nil, 0, errs.ErrClientFindGroupByKeyspaceID.Wrap(attachErr).GenWithStackByCause()
	}

	return resp.KeyspaceGroup, resp.GetModRevision(), nil
}

func (c *tsoServiceDiscovery) getTSOServer(sd ServiceDiscovery) (string, error) {
	var (
		urls []string
		err  error
	)
	urls, err = sd.(*serviceDiscovery).discoverMicroservice(tsoService)
	if err != nil {
		return "", err
	}

	c.Lock()
	defer c.Unlock()
	t := c.tsoServerDiscovery
	failpoint.Inject("serverReturnsNoTSOAddrs", func() {
		if len(t.urls) == 0 {
			log.Info("[failpoint] injected error: server returns no tso URLs")
			urls = nil
		}
	})

	if len(urls) == 0 {
		// There is no error but no tso server url found, which means
		// the server side hasn't been upgraded to the mod revision that
		// processes and returns GetClusterInfoResponse.TsoUrls. Return here
		// and handle the fallback logic outside of this function.
		return "", nil
	}

	if len(t.urls) == 0 || !EqualWithoutOrder(t.urls, urls) {
		log.Info("update tso server URLs", zap.Strings("sorted-urls", urls))
		t.urls = urls
		t.selectIdx = 0
	}

	// Pick a TSO server in a round-robin way.
	tsoServerURL := t.urls[t.selectIdx]
	t.selectIdx++
	t.selectIdx %= len(t.urls)

	return tsoServerURL, nil
}

func (c *tsoServiceDiscovery) discoverWithLegacyPath() ([]string, error) {
	resp, err := c.metacli.Get(c.ctx, []byte(c.defaultDiscoveryKey))
	if err != nil {
		log.Error("[tso] failed to get the keyspace serving endpoint",
			zap.String("discovery-key", c.defaultDiscoveryKey), errs.ZapError(err))
		return nil, err
	}
	if resp == nil || len(resp.Kvs) == 0 {
		log.Error("[tso] didn't find the keyspace serving endpoint",
			zap.String("primary-key", c.defaultDiscoveryKey))
		return nil, errs.ErrClientGetServingEndpoint
	} else if resp.Count > 1 {
		return nil, errs.ErrClientGetMultiResponse.FastGenByArgs(resp.Kvs)
	}

	value := resp.Kvs[0].Value
	primary := &tsopb.Participant{}
	if err := proto.Unmarshal(value, primary); err != nil {
		return nil, errs.ErrClientProtoUnmarshal.Wrap(err).GenWithStackByCause()
	}
	listenUrls := primary.GetListenUrls()
	if len(listenUrls) == 0 {
		log.Error("[tso] the keyspace serving endpoint list is empty",
			zap.String("discovery-key", c.defaultDiscoveryKey))
		return nil, errs.ErrClientGetServingEndpoint
	}
	return listenUrls, nil
}

// GetURLs returns the URLs of the TSO servers. Only used for testing.
func (c *tsoServiceDiscovery) GetURLs() []string {
	return c.urls
}

// EqualWithoutOrder checks if two slices are equal without considering the order.
func EqualWithoutOrder[T comparable](a, b []T) bool {
	if len(a) != len(b) {
		return false
	}
	for _, item := range a {
		if !slices.Contains(b, item) {
			return false
		}
	}
	return true
}

// Contains returns true if the given slice contains the value.
//
// Deprecated: Use slices.Contains instead.
func Contains[T comparable](slice []T, value T) bool {
	return slices.Contains(slice, value)
}
