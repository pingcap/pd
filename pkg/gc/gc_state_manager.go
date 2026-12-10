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

package gc

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/syncutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/server/config"
)

// This file defines the type GCStateManager is the core for managing states of TiKV's GC for MVCC data. The
// implementation is based on the endpoint.GCStateProvider interface (and should be the only user of
// endpoint.GCStateProvider) for reading and storing persistent data, and provides a set of primitives (APIs) for
// reading and operating GC states, directly handling a set of corresponding gRPC APIs.
//
// Explanations of concepts mentioned in this file (here the term `snapshots` means snapshots of TiKV's MVCC data,
// represented by a timestamp):
//
//   - GC Safe Point: A timestamp, the snapshots before which can be safely discarded by GC. Written by the GCWorker
//     to control the GC procedure.
//   - Txn Safe Point / Transaction Safe Point: A timestamp, the snapshots equal to or after which can be safely read.
//     Written by the GCWorker to control the GC procedure.
//   - GC Barriers: Blocks GC from advancing the txn safe point over some specific timestamps (the barrierTS of these
//     barriers), ensures snapshots equal to or after which to be safe to read. GC barriers can be set by any components
//     in the cluster.
//   - Service Safe Points / Service GC Safe Points: Another mechanism that has the same purpose as GC barriers, but
//     is planned to be deprecated in favor of GC barriers. However, in order to keep the backward compatibility of the
//     persistent data, the data structure of service safe points is still used internally to represent GC barriers.
//     Service safe points can also be set by any components in the cluster.
//   - TiDB Min StartTS: A TiDB nodes in versions (in which the new GC API defined in this file is not being used) can
//     write a special key into PD's etcd by directly calling the etcd client API to store the minimum start ts among
//     all sessions in the TiDB node. TiDB's GCWorker module will load these keys to block GC's advancement. It will
//     be deprecated and replaced with GC barriers, but for compatibility, if there are such keys, it's still functional
//     to block the txn safe point from advancing.
//
// GC management may differ between different keyspaces. There are two kinds of GC management, each of which has
// a different path to write its metadata in etcd:
//
//   - Keyspace-level: A keyspace manages its GC by itself, and have independent GC states from other keyspaces.
//   - Unified: Keyspaces not configured to use keyspace-level GC are running unified GC. The NullKeyspace (which is
//     used when a TiDB node are not configured to use any keyspace) is always running unified GC. For all keyspaces
//     running unified GC, the GC states are shared and uniformly managed by the NullKeyspace.
//
// As the core implementation of GC states calculation, GCStateManager is responsible for maintaining a set of
// constraints among the properties in the GC states. The constraints are as follows:
//
//  1. The txn safe point must never decrease (`t' >= t`).
//  2. The GC safe point must never decrease (`g' >= g`).
//  3. It's always held that GC safe point <= txn safe point (`g <= t`).
//  4. For each GC barrier `b`, txn safe point <= b.BarrierTS (`t <= b.BarrierTS` for b in GC barriers).
//  5. For each TiDB min start ts `m` (if there is any), each advancement of the txn safe point should not push it to a
//     new value that is larger than `m` (`t' <= max{t, min(M)}` where `M` is the set of all TiDB min startTSs).
//
// Note that the item 5 implies that if there is a TiDB min start ts `m` such that `m` is less than the current txn
// safe point, then the txn safe point should keep its previous place when trying to advance it. It should neither go
// forward nor backward. This case is possible because when TiDB nodes in previous versions write its min start ts to
// etcd, it won't check other properties in the GC states. Neither is it done in an etcd transaction to prevent
// other concurrent read/write operations to the GC states, so it's even not atomic. What we can do is to keep it as
// safe as possible.
//
// Also note that the item 4 listed above can also be weakened. In most cases, the constraint can be held correctly;
// however, there can be exceptions considering the procedure during rolling upgrades or downgrading. In previous
// version of PD, only the GC barriers (as its predecessor, the service safe points) are managed by PD, while the other
// properties are not; and it updates service safe points without the protection of etcd transactions (it only uses a
// mutex). Considering leader changes, two `UpdateServiceGCSafePoint` operations is theoretically possible to be run
// concurrently, leading to a result that a new service safe point is less than the safe point of the next GC.
// From the perspective of the new GCStateManager, it constructs a case where the txn safe point > a GC barrier.
// When this happens, it works like how it handles the TiDB min startTSs that is less than the txn safe point:
// the txn safe point will be neither advanced nor decreased. Thus, here's a downgraded version of the item 4 in the
// above constraints:
//
//  4. (weakened) For each GC barrier `b`, each advancement of the txn safe point should not push it to a new value
//     that is larger than `b.BarrierTS` (`t' <= max{t, min(b.BarrierTS for b in B)}` where `B` is the set of GC
//     barriers).

type gcStateCacheEntry struct {
	TxnSafePoint uint64
	GCSafePoint  uint64
}

const gcStateCacheShardBits = 5 // 32 shards

type gcStateCacheShard struct {
	mu           syncutil.RWMutex
	gcStateCache map[uint32]gcStateCacheEntry
}

type gcStateCache struct {
	shards [1 << gcStateCacheShardBits]gcStateCacheShard
}

func newGCStateCache() *gcStateCache {
	c := &gcStateCache{}
	for i := range len(c.shards) {
		c.shards[i] = gcStateCacheShard{
			gcStateCache: make(map[uint32]gcStateCacheEntry),
		}
	}
	return c
}

func (c *gcStateCache) getShard(keyspaceID uint32) *gcStateCacheShard {
	return &c.shards[keyspaceID&((1<<gcStateCacheShardBits)-1)]
}

func (c *gcStateCache) load(keyspaceID uint32) (gcStateCacheEntry, bool) {
	shard := c.getShard(keyspaceID)
	shard.mu.RLock()
	defer shard.mu.RUnlock()
	res, ok := shard.gcStateCache[keyspaceID]
	return res, ok
}

func (c *gcStateCache) store(keyspaceID uint32, entry gcStateCacheEntry) {
	shard := c.getShard(keyspaceID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	shard.gcStateCache[keyspaceID] = entry
}

func (c *gcStateCache) remove(keyspaceID uint32) {
	shard := c.getShard(keyspaceID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	delete(shard.gcStateCache, keyspaceID)
}

func (c *gcStateCache) cloneAllAsGCStates() map[uint32]GCState {
	res := make(map[uint32]GCState)
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.RLock()
		for keyspaceID, entry := range shard.gcStateCache {
			res[keyspaceID] = GCState{
				KeyspaceID:      keyspaceID,
				IsKeyspaceLevel: keyspaceID != constant.NullKeyspaceID,
				TxnSafePoint:    entry.TxnSafePoint,
				GCSafePoint:     entry.GCSafePoint,
			}
		}
		shard.mu.RUnlock()
	}
	return res
}

func (c *gcStateCache) clearAll() {
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		shard.gcStateCache = make(map[uint32]gcStateCacheEntry)
		shard.mu.Unlock()
	}
}

// GCStateManager is the manager for all kinds of states of TiKV's GC for MVCC data.
// nolint:revive
type GCStateManager struct {
	// The mutex is for avoiding multiple etcd transactions running concurrently, so that in most cases (where the
	// concurrent operations happen on a single PD leader) it doesn't need to cause conflicts in etcd transactions
	// layer. It can be more efficient and avoid failures due to transaction conflict in most cases.
	// The etcd transactions is still necessary considering the possibility of rare cases like PD leader changes.
	mu                      syncutil.RWMutex
	gcMetaStorage           endpoint.GCStateProvider
	cfg                     config.PDServerConfig
	getConfig               func() *config.PDServerConfig
	keyspaceManager         *keyspace.Manager
	metaServiceGroupManager *keyspace.MetaServiceGroupManager
	barrierMetrics          *barrierMetrics

	// A read/write - update cache procedure must be done while holding the outer mutex `GCStateManager.mu`.
	// A read-only operation can be done on gcStateCache directly without locking `GCStateManager.mu`.
	gcStateCache *gcStateCache

	allKeyspacesGCStatesSingleFlight                  *syncutil.OrderedSingleFlight[map[uint32]GCState]
	allKeyspacesGCStatesExcludeGCBarriersSingleFlight *syncutil.OrderedSingleFlight[map[uint32]GCState]

	// lifecycleMu serializes resets, while activeGeneration gates lock-free reads
	// before a reset waits for mu. generation identifies the state owned under mu.
	lifecycleMu      syncutil.Mutex
	activeGeneration atomic.Pointer[gcStateGeneration]
	generation       *gcStateGeneration
	etcdClient       *clientv3.Client

	// migrationCutoff is the CreateRevision of the GC migration cutoff key in PD etcd.
	// An existing per-keyspace txn safe point needs verification if its
	// ModRevision is at or below the cutoff.
	// Zero disables the check.
	migrationCutoff int64

	watchers      map[uint64]*GCStateWatcher
	nextWatcherID uint64
}

// NewGCStateManager creates the GC state manager. Leader initialization starts
// the keyspace index and warmup when the etcd client is non-nil and the term's
// warmup concurrency is positive. A positive migration cutoff enables on-demand
// transaction safe point migration.
func NewGCStateManager(
	store endpoint.GCStateProvider,
	cfg config.PDServerConfig,
	keyspaceManager *keyspace.Manager,
	metaServiceGroupManager *keyspace.MetaServiceGroupManager,
	etcdClient *clientv3.Client,
	migrationCutoff int64,
) *GCStateManager {
	m := &GCStateManager{
		gcMetaStorage:                    store,
		etcdClient:                       etcdClient,
		migrationCutoff:                  migrationCutoff,
		cfg:                              cfg,
		keyspaceManager:                  keyspaceManager,
		metaServiceGroupManager:          metaServiceGroupManager,
		gcStateCache:                     newGCStateCache(),
		watchers:                         make(map[uint64]*GCStateWatcher),
		allKeyspacesGCStatesSingleFlight: syncutil.NewOrderedSingleFlight[map[uint32]GCState](),
		allKeyspacesGCStatesExcludeGCBarriersSingleFlight: syncutil.NewOrderedSingleFlight[map[uint32]GCState](),
	}
	m.barrierMetrics = newBarrierMetrics(time.Now)
	m.getConfig = func() *config.PDServerConfig { return &m.cfg }
	if keyspaceManager != nil {
		keyspaceManager.SetGCBarrierInvalidator(m.barrierMetrics.invalidateKeyspaceMetrics)
	}
	return m
}

// SetConfigGetter supplies the latest immutable PD server configuration.
// Call it during startup, before the first leadership generation. The getter
// must support concurrent calls; each background execution snapshots its setting.
func (m *GCStateManager) SetConfigGetter(getConfig func() *config.PDServerConfig) {
	m.getConfig = getConfig
}

type keyspaceNameKeyType struct{}

var keyspaceNameKey = keyspaceNameKeyType{}

func addKeyspaceNameToCtx(ctx context.Context, keyspaceName string) context.Context {
	return context.WithValue(ctx, keyspaceNameKey, keyspaceName)
}

func getKeyspaceNameFromCtx(ctx context.Context) string {
	if ctx == nil {
		return "<unknown>"
	}
	if value, ok := ctx.Value(keyspaceNameKey).(string); ok {
		return value
	}
	return "<unknown>"
}

// redirectKeyspace checks the given keyspaceID, and returns the actual keyspaceID to operate on.
//
// This function also returns the target keyspace name for diagnostic purpose. But note that it returns a user-friendly
// string only for diagnostic purposes (it returns "<null_keyspace>" for NullKeyspaceID). DO NOT use it as the key for
// identifying a keyspace.
func (m *GCStateManager) redirectKeyspace(keyspaceID uint32, isUserAPI bool) (uint32, string, error) {
	// Regard IDs outside the valid range as NullKeyspace, including NullKeyspaceID itself.
	if keyspaceID & ^constant.ValidKeyspaceIDMask != 0 {
		return constant.NullKeyspaceID, "<null_keyspace>", nil
	}
	meta, err := m.keyspaceManager.LoadKeyspaceByID(keyspaceID)
	if err != nil {
		return 0, "", err
	}
	return gcKeyspaceScope(keyspaceID, meta, isUserAPI)
}

// txnSafePointKeyspace retains the original metadata identity even when the effective GC scope is NullKeyspace.
type txnSafePointKeyspace struct {
	sourceID uint32
	meta     *keyspacepb.KeyspaceMeta
	revision int64
}

func (m *GCStateManager) loadTxnSafePointKeyspace(ctx context.Context, keyspaceID uint32, isUserAPI bool) (uint32, string, txnSafePointKeyspace, error) {
	if keyspaceID & ^constant.ValidKeyspaceIDMask != 0 {
		return constant.NullKeyspaceID, "<null_keyspace>", txnSafePointKeyspace{}, nil
	}
	meta, revision, err := m.keyspaceManager.LoadKeyspaceByIDWithRevision(ctx, keyspaceID)
	if err != nil {
		return 0, "", txnSafePointKeyspace{}, err
	}
	id, name, err := gcKeyspaceScope(keyspaceID, meta, isUserAPI)
	return id, name, txnSafePointKeyspace{sourceID: keyspaceID, meta: meta, revision: revision}, err
}

func gcKeyspaceScope(keyspaceID uint32, meta *keyspacepb.KeyspaceMeta, isUserAPI bool) (uint32, string, error) {
	if keyspace.EffectiveGCManagementType(meta.Config) != keyspace.KeyspaceLevelGC {
		if isUserAPI {
			// The user API is expected to always work. Operate on the state of unified GC instead.
			return constant.NullKeyspaceID, "<null_keyspace>", nil
		}
		// Internal API should never be called on keyspaces without keyspace level GC. They won't perform any active
		// GC operation and will be managed by the unified GC.
		return 0, "", errs.ErrGCOnInvalidKeyspace.GenWithStackByArgs(meta.GetName(), keyspaceID)
	}
	return keyspaceID, meta.GetName(), nil
}

// lockForTxnSafePoint completes any pending transaction safe point migration
// before acquiring the caller's lock. The migration reads its source outside
// the manager lock.
func (m *GCStateManager) lockForTxnSafePoint(ctx context.Context, id uint32, lock sync.Locker) error {
	if m.migrationCutoff == 0 {
		lock.Lock()
		return nil
	}
	generation := m.activeGeneration.Load()
	if err := m.ensureMigratedTxnSafePoint(ctx, generation, id); err != nil {
		return err
	}
	lock.Lock()
	if m.activeGeneration.Load() != generation {
		lock.Unlock()
		return errs.ErrNotLeader
	}
	return nil
}

// Unified GC state always lives in PD etcd. Followers can serve its legacy reads.
func (m *GCStateManager) lockForTxnSafePointRead(ctx context.Context, id uint32) error {
	if id == constant.NullKeyspaceID {
		m.mu.RLock()
		return nil
	}
	return m.lockForTxnSafePoint(ctx, id, m.mu.RLocker())
}

// CompatibleLoadGCSafePoint loads current GC safe point from storage for the legacy GC API `GetGCSafePoint`.
func (m *GCStateManager) CompatibleLoadGCSafePoint(keyspaceID uint32) (uint64, error) {
	keyspaceID, _, err := m.redirectKeyspace(keyspaceID, false)
	if err != nil {
		return 0, err
	}

	if generation := m.activeGeneration.Load(); generation != nil {
		if cachedGCState, ok := m.gcStateCache.load(keyspaceID); ok && m.activeGeneration.Load() == generation {
			return cachedGCState.GCSafePoint, nil
		}
	}

	// No need to acquire the lock as a single-key read operation is atomic.
	return m.gcMetaStorage.LoadGCSafePoint(keyspaceID)
}

// AdvanceGCSafePoint tries to advance the GC safe point to the given target. If the target is less than the current
// value or greater than the txn safe point, it returns an error.
//
// WARNING: This method is only used to manage the GC procedure, and should never be called by code that doesn't
// have the responsibility to manage GC. It can only be called on NullKeyspace or keyspaces with keyspace level GC
// enabled.
func (m *GCStateManager) AdvanceGCSafePoint(keyspaceID uint32, target uint64) (oldGCSafePoint uint64, newGCSafePoint uint64, err error) {
	keyspaceID, keyspaceNameForDiag, err := m.redirectKeyspace(keyspaceID, false)
	if err != nil {
		return
	}
	ctx := addKeyspaceNameToCtx(context.Background(), keyspaceNameForDiag)

	return m.advanceGCSafePointImpl(ctx, keyspaceID, target, false)
}

// CompatibleUpdateGCSafePoint tries to advance the GC safe point to the given target. If the target is less than the
// current value, it returns the current value without updating it.
// This is provided for compatibility purpose, making the existing uses of the deprecated API `UpdateGCSafePoint`
// still work.
func (m *GCStateManager) CompatibleUpdateGCSafePoint(keyspaceID uint32, target uint64) (oldGCSafePoint uint64, newGCSafePoint uint64, err error) {
	keyspaceID, keyspaceNameForDiag, err := m.redirectKeyspace(keyspaceID, false)
	if err != nil {
		return
	}
	ctx := addKeyspaceNameToCtx(context.Background(), keyspaceNameForDiag)

	return m.advanceGCSafePointImpl(ctx, keyspaceID, target, true)
}

func (m *GCStateManager) advanceGCSafePointImpl(ctx context.Context, keyspaceID uint32, target uint64, compatible bool) (oldGCSafePoint uint64, newGCSafePoint uint64, err error) {
	if err = m.lockForTxnSafePoint(ctx, keyspaceID, &m.mu); err != nil {
		return 0, 0, err
	}
	defer m.mu.Unlock()

	newGCSafePoint = target
	var txnSafePoint uint64

	err = m.gcMetaStorage.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
		var err1 error
		oldGCSafePoint, err1 = m.gcMetaStorage.LoadGCSafePoint(keyspaceID)
		if err1 != nil {
			return err1
		}
		txnSafePoint, err1 = m.gcMetaStorage.LoadTxnSafePoint(keyspaceID)
		if err1 != nil {
			return err1
		}
		if target < oldGCSafePoint {
			if compatible {
				// When in compatible mode, trying to update the safe point to a smaller value fails silently, returning
				// the actual value. There exist some use cases that fetches the current value by passing zero.
				log.Warn("deprecated API `UpdateGCSafePoint` is called with invalid argument",
					zap.Uint32("keyspace-id", keyspaceID), zap.String("keyspace-name", getKeyspaceNameFromCtx(ctx)),
					zap.Uint64("current-gc-safe-point", oldGCSafePoint), zap.Uint64("attempted-gc-safe-point", target))
				newGCSafePoint = oldGCSafePoint
				return nil
			}
			// Otherwise, return error to reject the operation explicitly.
			return errs.ErrDecreasingGCSafePoint.GenWithStackByArgs(oldGCSafePoint, target)
		}
		if target > txnSafePoint {
			return errs.ErrGCSafePointExceedsTxnSafePoint.GenWithStackByArgs(oldGCSafePoint, target, txnSafePoint)
		}

		return wb.SetGCSafePoint(keyspaceID, target)
	})
	if err != nil {
		log.Error("failed to advance GC safe point",
			zap.Uint32("keyspace-id", keyspaceID), zap.String("keyspace-name", getKeyspaceNameFromCtx(ctx)),
			zap.Uint64("target", target), zap.Bool("compatible-mode", compatible), zap.Error(err))
		// Invalidate cache on error.
		m.gcStateCache.remove(keyspaceID)
		return 0, 0, err
	}

	// Update cache.
	m.gcStateCache.store(keyspaceID, gcStateCacheEntry{
		TxnSafePoint: txnSafePoint,
		GCSafePoint:  newGCSafePoint,
	})
	// Publish successful no-ops too: a prior transaction may have committed
	// even though its response failed, leaving watchers behind.
	m.publishGCStateChangeLocked(NewGCStateUpsert(GCState{
		KeyspaceID:      keyspaceID,
		IsKeyspaceLevel: keyspaceID != constant.NullKeyspaceID,
		TxnSafePoint:    txnSafePoint,
		GCSafePoint:     newGCSafePoint,
	}))

	if newGCSafePoint != oldGCSafePoint {
		log.Info("advanced GC safe point",
			zap.Uint32("keyspace-id", keyspaceID), zap.String("keyspace-name", getKeyspaceNameFromCtx(ctx)),
			zap.Uint64("old-gc-safe-point", oldGCSafePoint), zap.Uint64("target", target),
			zap.Uint64("new-gc-safe-point", newGCSafePoint), zap.Bool("compatible-mode", compatible))
	} else {
		log.Info("GC safe point not changed after AdvanceGCSafePoint call",
			zap.Uint32("keyspace-id", keyspaceID), zap.String("keyspace-name", getKeyspaceNameFromCtx(ctx)),
			zap.Uint64("gc-safe-point", newGCSafePoint), zap.Uint64("target", target), zap.Bool("compatible-mode", compatible))
	}

	if keyspaceID == constant.NullKeyspaceID {
		gcSafePointGauge.WithLabelValues("gc_safepoint").Set(float64(target))
	}

	return
}

// AdvanceTxnSafePoint tries to advance the txn safe point to the given target.
// The caller must ensure that target does not exceed a timestamp already issued
// by the TSO for this GC scope.
//
// Returns a struct AdvanceTxnSafePointResult, which contains the old txn safe point, the target, and the new
// txn safe point it finally made it to advance to. If there's something blocking the txn safe point from being
// advanced to the given target, it may finally be advanced to a smaller value or remains the previous value, in which
// case the BlockerDescription field of the AdvanceTxnSafePointResult will be set to a non-empty string describing
// the reason.
//
// Txn safe point of a single keyspace should never decrease. If the given target is smaller than the previous value,
// it returns an error.
//
// WARNING: This method is only used to manage the GC procedure, and should never be called by code that doesn't
// have the responsibility to manage GC. It can only be called on NullKeyspace or keyspaces with keyspace level GC
// enabled.
func (m *GCStateManager) AdvanceTxnSafePoint(keyspaceID uint32, target uint64, now time.Time) (AdvanceTxnSafePointResult, error) {
	observation := &barrierObservation{generation: m.barrierMetrics.generation()}
	defer observation.logWarnings()
	ctx := context.Background()
	keyspaceID, keyspaceNameForDiag, keyspaceMeta, err := m.loadTxnSafePointKeyspace(ctx, keyspaceID, false)
	if err != nil {
		return AdvanceTxnSafePointResult{}, err
	}
	ctx = addKeyspaceNameToCtx(ctx, keyspaceNameForDiag)
	ctx = context.WithValue(ctx, barrierObservationKey{}, observation)

	return m.advanceTxnSafePointImpl(ctx, keyspaceID, keyspaceMeta, target, now)
}

// advanceTxnSafePointImpl prepares external reports before acquiring the GC mutex, then advances the checked keyspace.
// Local reports are read inside the transaction so queued requests use the latest local state.
func (m *GCStateManager) advanceTxnSafePointImpl(ctx context.Context, keyspaceID uint32, keyspaceMeta txnSafePointKeyspace, target uint64, now time.Time) (AdvanceTxnSafePointResult, error) {
	failpoint.InjectCall("txnSafePointKeyspaceLoaded")
	generation := m.activeGeneration.Load()
	if err := m.ensureMigratedTxnSafePoint(ctx, generation, keyspaceID); err != nil {
		return AdvanceTxnSafePointResult{}, err
	}
	var externalMinStartTS *minStartTSInfo
	groupID := keyspaceMeta.meta.GetConfig()[keyspace.MetaServiceGroupIDKey]
	if keyspaceID != constant.NullKeyspaceID && groupID != "" {
		var err error
		externalMinStartTS, err = m.prepareExternalMinStartTSReport(ctx, keyspaceID, groupID)
		if err != nil {
			return AdvanceTxnSafePointResult{}, err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.migrationCutoff != 0 && m.activeGeneration.Load() != generation {
		return AdvanceTxnSafePointResult{}, errs.ErrNotLeader
	}

	// Marks whether it's needed to provide the compatibility for old versions.
	//
	// In old versions, every time TiDB performs GC, it updates the service safe point of "gc_worker" new txn safe
	// point.
	// Note that in old versions, there wasn't the concept of txn safe point. The step to update the service safe
	// point of "gc_worker" is somewhat just like the current procedure of advancing the txn safe point, the most
	// important purpose of which is to find the actual GC safe point that's safe to use.
	downgradeCompatibleMode := false

	var (
		minBlocker              = target
		oldTxnSafePoint         uint64
		newTxnSafePoint         uint64
		blockingBarrier         *endpoint.GCBarrier
		blockingGlobalBarrier   *endpoint.GlobalGCBarrier
		blockingMinStartTSOwner *string
		gcSafePoint             uint64
		observedBarriers        []*endpoint.GCBarrier
		observedGlobals         []*endpoint.GlobalGCBarrier
	)

	err := m.gcMetaStorage.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
		if keyspaceMeta.meta != nil {
			if err := wb.ExpectKeyspaceMetaRevision(keyspaceMeta.sourceID, keyspaceMeta.revision); err != nil {
				return err
			}
		}
		if externalMinStartTS != nil {
			if err := wb.ExpectConfigRevision(externalMinStartTS.configRevision); err != nil {
				return err
			}
			if err := wb.ExpectTxnSafePointRevision(keyspaceID, externalMinStartTS.scopeRevision); err != nil {
				return err
			}
		}
		var err1 error
		oldTxnSafePoint, err1 = m.gcMetaStorage.LoadTxnSafePoint(keyspaceID)
		if err1 != nil {
			return err1
		}
		gcSafePoint, err1 = m.gcMetaStorage.LoadGCSafePoint(keyspaceID)
		if err1 != nil {
			return err1
		}

		if target < oldTxnSafePoint {
			return errs.ErrDecreasingTxnSafePoint.GenWithStackByArgs(oldTxnSafePoint, target)
		}

		barriers, err1 := m.gcMetaStorage.LoadAllGCBarriers(keyspaceID)
		if err1 != nil {
			return err1
		}

		observedBarriers = barriers
		for _, barrier := range barriers {
			if barrier.BarrierID == keypath.GCWorkerServiceSafePointID {
				downgradeCompatibleMode = true
				continue
			}

			if barrier.IsExpired(now) {
				// Perform lazy delete to the expired GC barriers.
				// WARNING: It might look like a reasonable optimization idea to perform the lazy-deletion in a lower
				// frequency (instead of everytime checking it). However, it's UNSAFE considering the possibility of
				// system clock drifts and PD leader changes, in which case an expired GC barrier may be back to
				// not-expired state again. Once we regard a GC barrier as expired, it must be expired *strictly*,
				// otherwise it may break the constraint that GC barriers must block the txn safe point from being
				// advanced over them.
				err1 = wb.DeleteGCBarrier(keyspaceID, barrier.BarrierID)
				if err1 != nil {
					return err1
				}
				// Do not block GC with expired barriers.
				continue
			}

			if barrier.BarrierTS < minBlocker {
				minBlocker = barrier.BarrierTS
				blockingBarrier = barrier
			}
		}

		// Compatible with old TiDB nodes that use TiDBMinStartTS to block GC.
		var ownerKey string
		var minStartTS uint64
		if externalMinStartTS != nil {
			ownerKey, minStartTS = externalMinStartTS.minStartTSOwner, externalMinStartTS.minStartTS
		} else {
			ownerKey, minStartTS, err1 = m.gcMetaStorage.CompatibleLoadTiDBMinStartTS(keyspaceID)
			if err1 != nil {
				return err1
			}
			failpoint.InjectCall("txnSafePointMinStartTSLoaded")
		}
		if minStartTS != 0 && len(ownerKey) != 0 && minStartTS < minBlocker {
			// Note that txn safe point is defined inclusive: snapshots that exactly equals to the txn safe point are
			// considered valid.
			minBlocker = minStartTS
			blockingBarrier = nil
			blockingMinStartTSOwner = &ownerKey
		}

		// Global GC barriers also block txn safe point.
		globals, err2 := m.gcMetaStorage.LoadAllGlobalGCBarriers()
		if err2 != nil {
			return err2
		}
		observedGlobals = globals
		for _, barrier := range globals {
			if barrier.IsExpired(now) {
				err1 = wb.DeleteGlobalGCBarrier(barrier.BarrierID)
				if err1 != nil {
					return err1
				}
				// Do not block GC with expired barriers.
				continue
			}
			if barrier.BarrierTS < minBlocker {
				minBlocker = barrier.BarrierTS
				blockingGlobalBarrier = barrier
			}
		}

		// Txn safe point never decreases.
		newTxnSafePoint = max(oldTxnSafePoint, minBlocker)

		if downgradeCompatibleMode {
			err1 = wb.SetGCBarrier(keyspaceID, endpoint.NewGCBarrier(keypath.GCWorkerServiceSafePointID, newTxnSafePoint, nil))
			if err1 != nil {
				return err1
			}
		}
		// Keep the Put for successful no-ops too: its revision invalidates older prepared reports.
		return wb.SetTxnSafePoint(keyspaceID, newTxnSafePoint)
	})
	if err != nil {
		log.Error("failed to advance txn safe point",
			zap.Uint32("keyspace-id", keyspaceID), zap.String("keyspace-name", getKeyspaceNameFromCtx(ctx)),
			zap.Uint64("old-txn-safe-point", oldTxnSafePoint), zap.Uint64("target", target),
			zap.Uint64("new-txn-safe-point", newTxnSafePoint), zap.Bool("downgrade-compatible-mode", downgradeCompatibleMode), zap.Error(err))
		// Invalidate cache on error.
		m.gcStateCache.remove(keyspaceID)
		return AdvanceTxnSafePointResult{}, err
	}

	if observation, ok := ctx.Value(barrierObservationKey{}).(*barrierObservation); ok {
		observation.warnings = m.barrierMetrics.observeMetrics(observation.generation, keyspaceID, getKeyspaceNameFromCtx(ctx), observedBarriers, observedGlobals, now)
	}

	// Update cache.
	m.gcStateCache.store(keyspaceID, gcStateCacheEntry{
		TxnSafePoint: newTxnSafePoint,
		GCSafePoint:  gcSafePoint,
	})
	// Publish successful no-ops too: a prior transaction may have committed
	// even though its response failed, leaving watchers behind.
	m.publishGCStateChangeLocked(NewGCStateUpsert(GCState{
		KeyspaceID:      keyspaceID,
		IsKeyspaceLevel: keyspaceID != constant.NullKeyspaceID,
		TxnSafePoint:    newTxnSafePoint,
		GCSafePoint:     gcSafePoint,
	}))

	blockerDesc := ""
	simulatedServiceID := ""
	// Note the order of check blockingGlobalBarrier/blockingMinStartTSOwner/blockingBarrier
	// This is important: it uses the reverse of the checking order to get the correct blocking reason.
	if blockingGlobalBarrier != nil {
		blockerDesc = blockingGlobalBarrier.String()
		simulatedServiceID = blockingGlobalBarrier.BarrierID
	} else if blockingMinStartTSOwner != nil {
		blockerDesc = fmt.Sprintf("TiDBMinStartTS { Key: %+q, MinStartTS: %d }", *blockingMinStartTSOwner, newTxnSafePoint)
		simulatedServiceID = "tidb_min_start_ts_" + *blockingMinStartTSOwner
	} else if blockingBarrier != nil {
		blockerDesc = blockingBarrier.String()
		simulatedServiceID = blockingBarrier.BarrierID
	}

	if newTxnSafePoint != target {
		if blockingBarrier == nil && blockingMinStartTSOwner == nil && blockingGlobalBarrier == nil {
			panic("unreachable")
		}
	}

	result := AdvanceTxnSafePointResult{
		OldTxnSafePoint:    oldTxnSafePoint,
		Target:             target,
		NewTxnSafePoint:    newTxnSafePoint,
		BlockerDescription: blockerDesc,
		simulatedServiceID: simulatedServiceID,
	}
	m.logAdvancingTxnSafePoint(ctx, keyspaceID, result, minBlocker, downgradeCompatibleMode)
	return result, nil
}

// minStartTSInfo binds a pre-read min-start-ts report to its config and GC scope revisions.
// Zero revisions guard missing persisted keys and remain part of the commit conditions.
type minStartTSInfo struct {
	scopeRevision   int64
	configRevision  int64
	minStartTSOwner string
	minStartTS      uint64
}

// prepareExternalMinStartTSReport performs external report I/O without holding the GC mutex.
// The scope revision and all GC writes use PD storage.
func (m *GCStateManager) prepareExternalMinStartTSReport(ctx context.Context, keyspaceID uint32, groupID string) (*minStartTSInfo, error) {
	revision, err := m.gcMetaStorage.LoadTxnSafePointRevision(ctx, keyspaceID)
	if err != nil {
		return nil, err
	}
	if !config.IsValidMetaServiceGroupID(groupID) {
		return nil, fmt.Errorf("invalid meta-service group ID %q", groupID)
	}
	if m.metaServiceGroupManager == nil {
		return nil, fmt.Errorf("meta-service group manager unavailable for group %s", groupID)
	}
	client, configRevision, err := m.metaServiceGroupManager.GetEtcdClientWithConfigRevision(ctx, groupID)
	if err != nil {
		return nil, err
	}
	// This provider borrows the cached client and is used only for this read.
	provider := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil).GetGCStateProvider()
	ownerKey, minStartTS, err := provider.CompatibleLoadTiDBMinStartTS(keyspaceID)
	if err != nil {
		return nil, err
	}
	failpoint.InjectCall("txnSafePointMinStartTSLoaded")
	return &minStartTSInfo{
		scopeRevision:   revision,
		configRevision:  configRevision,
		minStartTSOwner: ownerKey,
		minStartTS:      minStartTS,
	}, nil
}

func (*GCStateManager) logAdvancingTxnSafePoint(ctx context.Context, keyspaceID uint32, result AdvanceTxnSafePointResult, minBlocker uint64, downgradeCompatibleMode bool) {
	keyspaceName := getKeyspaceNameFromCtx(ctx)
	if result.NewTxnSafePoint != result.Target {
		if result.NewTxnSafePoint == minBlocker {
			log.Info("txn safe point advancement is being blocked",
				zap.Uint32("keyspace-id", keyspaceID), zap.String("keyspace-name", keyspaceName),
				zap.Uint64("old-txn-safe-point", result.OldTxnSafePoint), zap.Uint64("target", result.Target),
				zap.Uint64("new-txn-safe-point", result.NewTxnSafePoint), zap.String("blocker", result.BlockerDescription),
				zap.Bool("downgrade-compatible-mode", downgradeCompatibleMode))
		} else {
			log.Info("txn safe point advancement unable to be blocked by the minimum blocker",
				zap.Uint32("keyspace-id", keyspaceID), zap.String("keyspace-name", keyspaceName),
				zap.Uint64("old-txn-safe-point", result.OldTxnSafePoint), zap.Uint64("target", result.Target),
				zap.Uint64("new-txn-safe-point", result.NewTxnSafePoint), zap.String("blocker", result.BlockerDescription),
				zap.Uint64("min-blocker-ts", minBlocker), zap.Bool("downgrade-compatible-mode", downgradeCompatibleMode))
		}
	} else if result.NewTxnSafePoint > result.OldTxnSafePoint {
		log.Info("txn safe point advanced",
			zap.Uint32("keyspace-id", keyspaceID), zap.String("keyspace-name", keyspaceName),
			zap.Uint64("old-txn-safe-point", result.OldTxnSafePoint), zap.Uint64("new-txn-safe-point", result.NewTxnSafePoint),
			zap.Bool("downgrade-compatible-mode", downgradeCompatibleMode))
	} else {
		log.Info("txn safe point is remaining unchanged",
			zap.Uint32("keyspace-id", keyspaceID), zap.String("keyspace-name", keyspaceName),
			zap.Uint64("old-txn-safe-point", result.OldTxnSafePoint), zap.Uint64("new-txn-safe-point", result.NewTxnSafePoint),
			zap.Uint64("target", result.Target),
			zap.Bool("downgrade-compatible-mode", downgradeCompatibleMode))
	}
}

// SetGCBarrier sets a GC barrier, which blocks GC from being advanced over the given barrierTS for at most a duration
// specified by ttl. This method either adds a new GC barrier or updates an existing one. Returns the information of the
// new GC barrier.
//
// A GC barrier is uniquely identified by the given barrierID in the keyspace scope for NullKeyspace or keyspaces
// with keyspace-level GC enabled. When this method is called on keyspaces without keyspace-level GC enabled, it will
// be equivalent to calling it on the NullKeyspace.
//
// Once a GC barrier is set, it will block the txn safe point from being advanced over the barrierTS, until the GC
// barrier is expired (defined by ttl) or manually deleted (by calling DeleteGCBarrier).
//
// When this method is called on an existing GC barrier, it updates the barrierTS and ttl of the existing GC barrier and
// the expiration time will become the current time plus the ttl. This means that calling this method on an existing
// GC barrier can extend its lifetime arbitrarily.
//
// Passing non-positive value to ttl is not allowed. Passing `time.Duration(math.MaxInt64)` to ttl indicates that the
// GC barrier should never expire. The ttl might be rounded up, and the actual ttl is guaranteed no less than the
// specified duration.
//
// The barrierID must be non-empty. "gc_worker" is a reserved name and cannot be used as a barrierID.
//
// The given barrierTS must be greater than or equal to the current txn safe point, or an error will be returned.
//
// When this function executes successfully, its result is never nil.
func (m *GCStateManager) SetGCBarrier(keyspaceID uint32, barrierID string, barrierTS uint64, ttl time.Duration, now time.Time) (*endpoint.GCBarrier, error) {
	if ttl <= 0 {
		return nil, errs.ErrInvalidArgument.GenWithStackByArgs("ttl", ttl)
	}

	keyspaceID, keyspaceNameForDiag, err := m.redirectKeyspace(keyspaceID, true)
	if err != nil {
		return nil, err
	}
	if err := validateGCBarrierID(barrierID); err != nil {
		return nil, err
	}
	ctx := addKeyspaceNameToCtx(context.Background(), keyspaceNameForDiag)

	if err := m.lockForTxnSafePoint(ctx, keyspaceID, &m.mu); err != nil {
		return nil, err
	}
	defer m.mu.Unlock()

	return m.setGCBarrierImpl(ctx, keyspaceID, barrierID, barrierTS, ttl, now)
}

func validateGCBarrierID(barrierID string) error {
	// Legacy service safe point APIs use gc_worker to advance the txn safe point.
	if barrierID == keypath.GCWorkerServiceSafePointID {
		return errs.ErrReservedGCBarrierID.GenWithStackByArgs(barrierID)
	}
	if barrierID == "" {
		return errs.ErrInvalidArgument.GenWithStackByArgs("barrierID", barrierID)
	}
	return nil
}

func (m *GCStateManager) setGCBarrierImpl(ctx context.Context, keyspaceID uint32, barrierID string, barrierTS uint64, ttl time.Duration, now time.Time) (*endpoint.GCBarrier, error) {
	var expirationTime *time.Time = nil
	if ttl < time.Duration(math.MaxInt64) {
		t := now.Add(ttl)
		expirationTime = &t
	}
	newBarrier := endpoint.NewGCBarrier(barrierID, barrierTS, expirationTime)

	err := m.gcMetaStorage.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
		txnSafePoint, err1 := m.gcMetaStorage.LoadTxnSafePoint(keyspaceID)
		if err1 != nil {
			return err1
		}
		if barrierTS < txnSafePoint {
			return errs.ErrGCBarrierTSBehindTxnSafePoint.GenWithStackByArgs(barrierTS, txnSafePoint)
		}
		err1 = wb.SetGCBarrier(keyspaceID, newBarrier)
		return err1
	})
	if err != nil {
		log.Error("failed to set GC barrier",
			zap.Uint32("keyspace-id", keyspaceID), zap.String("keyspace-name", getKeyspaceNameFromCtx(ctx)),
			zap.String("barrier-id", barrierID), zap.Uint64("barrier-ts", barrierTS), zap.Duration("ttl", ttl), zap.Error(err))
		return nil, err
	}

	log.Info("GC barrier set",
		zap.Uint32("keyspace-id", keyspaceID), zap.String("keyspace-name", getKeyspaceNameFromCtx(ctx)),
		zap.String("barrier-id", barrierID), zap.Uint64("barrier-ts", barrierTS), zap.Duration("ttl", ttl),
		zap.Stringer("new-gc-barrier", newBarrier))

	m.barrierMetrics.updateMetrics(barrierMetricScope{keyspaceID: keyspaceID}, newBarrier, now)

	return newBarrier, nil
}

// DeleteGCBarrier deletes a GC barrier by the given barrierID. Returns the information of the deleted GC barrier, or
// nil if the barrier does not exist.
//
// When this method is called on a keyspace without keyspace-level GC enabled, it will be equivalent to calling it on
// the NullKeyspace.
func (m *GCStateManager) DeleteGCBarrier(keyspaceID uint32, barrierID string) (*endpoint.GCBarrier, error) {
	keyspaceID, keyspaceNameForDiag, err := m.redirectKeyspace(keyspaceID, true)
	if err != nil {
		return nil, err
	}
	if err := validateGCBarrierID(barrierID); err != nil {
		return nil, err
	}
	ctx := addKeyspaceNameToCtx(context.Background(), keyspaceNameForDiag)

	m.mu.Lock()
	defer m.mu.Unlock()

	return m.deleteGCBarrierImpl(ctx, keyspaceID, barrierID)
}

// ForceDeleteServiceGCSafePoint deletes a NullKeyspace service safe point for the legacy HTTP API.
// It bypasses the normal GC barrier constraints, including the reserved gc_worker ID.
// Deleting an absent service is successful.
func (m *GCStateManager) ForceDeleteServiceGCSafePoint(serviceID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.gcMetaStorage.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
		return wb.DeleteGCBarrier(constant.NullKeyspaceID, serviceID)
	})
	if err != nil {
		return err
	}
	// Serialize cleanup with advancement so a pre-deletion barrier load cannot
	// publish its observation after this successful deletion.
	m.barrierMetrics.deleteMetrics(barrierMetricScope{keyspaceID: constant.NullKeyspaceID}, serviceID)
	return nil
}

func (m *GCStateManager) deleteGCBarrierImpl(ctx context.Context, keyspaceID uint32, barrierID string) (*endpoint.GCBarrier, error) {
	var deletedBarrier *endpoint.GCBarrier
	err := m.gcMetaStorage.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
		var err1 error
		deletedBarrier, err1 = m.gcMetaStorage.LoadGCBarrier(keyspaceID, barrierID)
		if err1 != nil {
			return err1
		}
		return wb.DeleteGCBarrier(keyspaceID, barrierID)
	})

	if err != nil {
		log.Error("failed to delete GC barrier",
			zap.Uint32("keyspace-id", keyspaceID), zap.String("keyspace-name", getKeyspaceNameFromCtx(ctx)),
			zap.String("barrier-id", barrierID), zap.Error(err))
		return nil, err
	}

	if deletedBarrier == nil {
		log.Info("deleting a not-existing GC barrier",
			zap.Uint32("keyspace-id", keyspaceID), zap.String("keyspace-name", getKeyspaceNameFromCtx(ctx)),
			zap.String("barrier-id", barrierID))
	} else {
		log.Info("GC barrier deleted",
			zap.Uint32("keyspace-id", keyspaceID), zap.String("keyspace-name", getKeyspaceNameFromCtx(ctx)),
			zap.String("barrier-id", barrierID), zap.Stringer("deleted-gc-barrier", deletedBarrier))
	}

	m.barrierMetrics.deleteMetrics(barrierMetricScope{keyspaceID: keyspaceID}, barrierID)

	return deletedBarrier, nil
}

func (m *GCStateManager) getGCStateImpl(ctx context.Context, keyspaceID uint32, excludeGCBarriers bool) (GCState, error) {
	// Try getting from cache if possible.
	useCache := excludeGCBarriers
	failpoint.Inject("getGCStateSkipCache", func() { useCache = false })
	if generation := m.activeGeneration.Load(); useCache && generation != nil {
		if cachedGCState, ok := m.gcStateCache.load(keyspaceID); ok && m.activeGeneration.Load() == generation {
			failpoint.InjectCall("getGCStateCacheAccess", "hit")
			gcStateCacheAccessHitCounter.Inc()
			return GCState{
				KeyspaceID:      keyspaceID,
				IsKeyspaceLevel: keyspaceID != constant.NullKeyspaceID,
				TxnSafePoint:    cachedGCState.TxnSafePoint,
				GCSafePoint:     cachedGCState.GCSafePoint,
			}, nil
		}
	}

	return m.getGCStateImplSlow(ctx, keyspaceID, excludeGCBarriers)
}

func (m *GCStateManager) getGCStateImplSlow(ctx context.Context, keyspaceID uint32, excludeGCBarriers bool) (GCState, error) {
	// Keep this hook before taking the manager lock so leader transitions are
	// not blocked while tests pin the request at the slow-path boundary.
	failpoint.InjectCall("getGCStateBeforeSlowPath")

	if generation := m.activeGeneration.Load(); excludeGCBarriers && generation != nil {
		return m.loadGCState(ctx, generation, keyspaceID)
	}
	if err := m.lockForTxnSafePointRead(ctx, keyspaceID); err != nil {
		return GCState{}, err
	}
	defer m.mu.RUnlock()

	failpoint.InjectCall("getGCStateCacheAccess", "miss")
	gcStateCacheAccessMissCounter.Inc()

	var result GCState
	err := m.gcMetaStorage.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
		var err1 error
		result, err1 = m.getGCStateInTransaction(keyspaceID, excludeGCBarriers, wb)
		return err1
	})
	if err != nil {
		return GCState{}, err
	}

	// Update cache on successfully load GC states from IO.
	// Note that we don't update cache when excludeGCBarriers is set to false. The reason is that, when
	// excludeGCBarrier is set and the code executes to here, it must be because that there was a cache miss; but if
	// it's not set, as it won't go through the cache, here it's likely that the cache is actually valid, and updating
	// it causes unnecessary overhead and locking.
	if excludeGCBarriers {
		m.gcStateCache.store(keyspaceID, gcStateCacheEntry{
			TxnSafePoint: result.TxnSafePoint,
			GCSafePoint:  result.GCSafePoint,
		})
	}

	return result, nil
}

// getGCStateInTransaction gets all properties in GC states within a context of gcMetaStorage.RunInGCStateTransaction.
// This read only and won't write anything to the GCStateWriteBatch. It still receives a write batch to ensure
// it's running in a in-transaction context.
// The parameter `keyspaceID` is expected to be either the NullKeyspaceID or the ID of a keyspace that has
// keyspace-level GC enabled. Otherwise, the result would be undefined.
func (m *GCStateManager) getGCStateInTransaction(keyspaceID uint32, excludeGCBarriers bool, _ *endpoint.GCStateWriteBatch) (GCState, error) {
	result := GCState{
		KeyspaceID: keyspaceID,
	}
	if keyspaceID != constant.NullKeyspaceID {
		// Assuming the parameter `keyspaceID` is either the NullKeyspaceID or the ID of a keyspace that has
		// keyspace-level GC enabled. So once the keyspaceID is not NullKeyspaceID, `IsKeyspaceLevel` must be true.
		result.IsKeyspaceLevel = true
	}

	var err error
	result.TxnSafePoint, err = m.gcMetaStorage.LoadTxnSafePoint(keyspaceID)
	if err != nil {
		return GCState{}, err
	}

	result.GCSafePoint, err = m.gcMetaStorage.LoadGCSafePoint(keyspaceID)
	if err != nil {
		return GCState{}, err
	}

	if !excludeGCBarriers {
		result.GCBarriers, err = m.gcMetaStorage.LoadAllGCBarriers(keyspaceID)
		if err != nil {
			return GCState{}, err
		}

		// Remove GC barrier whose barrierID is "gc_worker", which is only exists for providing compatibility with the old
		// versions.
		result.GCBarriers = slices.DeleteFunc(result.GCBarriers, func(b *endpoint.GCBarrier) bool {
			return b.BarrierID == keypath.GCWorkerServiceSafePointID
		})
	}

	return result, nil
}

// GetGCState returns the GC state of the given keyspace.
//
// When this method is called on a keyspace without keyspace-level GC enabled, it will be equivalent to calling it on
// the NullKeyspace.
func (m *GCStateManager) GetGCState(keyspaceID uint32, excludeGCBarriers bool) (GCState, error) {
	keyspaceID, keyspaceName, err := m.redirectKeyspace(keyspaceID, true)
	if err != nil {
		return GCState{}, err
	}

	gcState, err := m.getGCStateImpl(context.Background(), keyspaceID, excludeGCBarriers)

	if err != nil {
		log.Error("failed to get GC state", zap.Uint32("keyspace-id", keyspaceID),
			zap.String("keyspace-name", keyspaceName), zap.Bool("exclude-gc-barriers", excludeGCBarriers), zap.Error(err))
	}

	return gcState, err
}

// GetGCStateWithGlobalGCBarriers gets one keyspace's GC state and every global
// GC barrier from one revision-validated storage transaction.
func (m *GCStateManager) GetGCStateWithGlobalGCBarriers(keyspaceID uint32, excludeGCBarriers bool) (GCState, []*endpoint.GlobalGCBarrier, error) {
	keyspaceID, keyspaceName, err := m.redirectKeyspace(keyspaceID, true)
	if err != nil {
		return GCState{}, nil, err
	}

	if err := m.lockForTxnSafePointRead(context.Background(), keyspaceID); err != nil {
		return GCState{}, nil, err
	}
	defer m.mu.RUnlock()

	var (
		state          GCState
		globalBarriers []*endpoint.GlobalGCBarrier
	)
	err = m.gcMetaStorage.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
		var err1 error
		state, err1 = m.getGCStateInTransaction(keyspaceID, excludeGCBarriers, wb)
		if err1 != nil {
			return err1
		}
		globalBarriers, err1 = m.gcMetaStorage.LoadAllGlobalGCBarriers()
		if err1 != nil {
			return err1
		}
		failpoint.InjectCall("getGCStateWithGlobalGCBarriersAfterRead")
		return nil
	})
	if err != nil {
		log.Error("failed to get GC state with global GC barriers",
			zap.Uint32("keyspace-id", keyspaceID),
			zap.String("keyspace-name", keyspaceName),
			zap.Bool("exclude-gc-barriers", excludeGCBarriers),
			zap.Error(err))
		return GCState{}, nil, err
	}

	if excludeGCBarriers {
		m.gcStateCache.store(keyspaceID, gcStateCacheEntry{
			TxnSafePoint: state.TxnSafePoint,
			GCSafePoint:  state.GCSafePoint,
		})
	}
	return state, globalBarriers, nil
}

// GetAllKeyspacesGCStates returns the GC state of all keyspaces.
// Returns a map from keyspaceID to GCState. Keyspaces without keyspace-level GC enabled will not be included.
// The result contains only the GC states of active keyspace. If a keyspace is in DISABLE/ARCHIVED/TOMBSTONE state,
// it will be filtered out.
//
// Concurrent calls to this method might be internally merged, in which case the result will be shared. As a result,
// the caller should NEVER change the content of the returned result and error. It's guaranteed that the returned result
// must be fetched AFTER the beginning of the current invocation, and it never reuses the result of invocations that
// started earlier than the current one.
func (m *GCStateManager) GetAllKeyspacesGCStates(ctx context.Context, excludeGCBarriers bool) (map[uint32]GCState, error) {
	if !excludeGCBarriers {
		return m.allKeyspacesGCStatesSingleFlight.Do(ctx, func(execCtx context.Context) (map[uint32]GCState, error) {
			result := make(map[uint32]GCState)
			err := m.iterateAllKeyspacesGCStates(execCtx, excludeGCBarriers,
				func(_keyspaceID uint32) bool { return true },
				func(gcState GCState) {
					result[gcState.KeyspaceID] = gcState
				},
				nil)
			failpoint.Inject("onGetAllKeyspacesGCStatesFinish", func() {})
			return result, err
		})
	}

	// If excludeGCBarriers is set, most required information should be available in the cache.
	// Note that the invocation with and without `excludeGCBarriers` should go to different singleflights, otherwise
	// invocation with different parameters may share their results incorrectly.
	return m.allKeyspacesGCStatesExcludeGCBarriersSingleFlight.Do(ctx, func(execCtx context.Context) (map[uint32]GCState, error) {
		gcStates := make(map[uint32]GCState)
		if generation := m.activeGeneration.Load(); generation != nil {
			gcStates = m.gcStateCache.cloneAllAsGCStates()
			if m.activeGeneration.Load() != generation {
				gcStates = make(map[uint32]GCState)
			}
		}

		actualKeyspaces := make(map[uint32]struct{}, len(gcStates))

		err := m.iterateAllKeyspacesGCStates(execCtx, excludeGCBarriers,
			func(keyspaceID uint32) bool {
				_, ok := gcStates[keyspaceID]
				return !ok
			},
			func(gcState GCState) {
				actualKeyspaces[gcState.KeyspaceID] = struct{}{}
				gcStates[gcState.KeyspaceID] = gcState
			},
			func(meta *keyspacepb.KeyspaceMeta) {
				keyspaceID := constant.NullKeyspaceID
				if meta != nil {
					keyspaceID = meta.GetId()
				}
				actualKeyspaces[keyspaceID] = struct{}{}
			})

		for keyspaceID := range gcStates {
			if _, ok := actualKeyspaces[keyspaceID]; ok {
				continue
			}
			delete(gcStates, keyspaceID)
			// An incomplete scan may not have reached an active keyspace yet.
			if err == nil {
				m.gcStateCache.remove(keyspaceID)
			}
		}

		failpoint.Inject("onGetAllKeyspacesGCStatesFinish", func() {})
		return gcStates, err
	})
}

// iterateAllKeyspacesGCStates iterates GC states of all keyspaces, and calls the given callback on each of them.
// `keyspacePred` will be used to filter keyspaces to be handled, including the null keyspace.
// For unfiltered keyspaces, its GCState will be loaded and passed to `cb`; for keyspaces filtered by `keyspacePred`,
// its keyspace meta (or nil for null keyspace) will be passed to `filteredKeyspaceCb`.
// Keyspaces not in ENABLED state or keyspaces with keyspace-level GC disabled won't be used to call either callback.
func (m *GCStateManager) iterateAllKeyspacesGCStates(
	ctx context.Context,
	excludeGCBarriers bool,
	keyspacePred func(keyspaceID uint32) bool,
	cb func(GCState),
	filteredKeyspaceCb func(meta *keyspacepb.KeyspaceMeta),
) error {
	failpoint.InjectCall("onGetAllKeyspacesGCStatesStart")
	failpoint.Inject("iterateAllKeyspacesGCStatesError", func(val failpoint.Value) {
		if errMsg, ok := val.(string); ok {
			failpoint.Return(errors.New(errMsg))
		}
		failpoint.Return(errors.New("mock iterate all keyspaces gc states error"))
	})

	keyspaceIterator := m.keyspaceManager.IterateKeyspaces()

	if keyspacePred(constant.NullKeyspaceID) {
		nullKeyspaceGCState, err := m.getGCStateImpl(ctx, constant.NullKeyspaceID, excludeGCBarriers)
		if err != nil {
			return err
		}
		cb(nullKeyspaceGCState)
	} else if filteredKeyspaceCb != nil {
		filteredKeyspaceCb(nil)
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		keyspaceMeta, ok, err := keyspaceIterator.Next()
		if err != nil {
			return err
		}
		if !ok {
			break
		}

		if keyspaceMeta.State != keyspacepb.KeyspaceState_ENABLED {
			continue
		}

		// Workaround: Check unified GC before checking `keyspacePred`. This breaks the semantics of
		// the function, but it makes sure keyspaces that changed from keyspace-level GC to unified GC, the invalidated
		// cached GC states (if any) are always overwritten by the unified GC ones.

		if keyspace.EffectiveGCManagementType(keyspaceMeta.Config) != keyspace.KeyspaceLevelGC {
			gcState := GCState{
				KeyspaceID:      keyspaceMeta.GetId(),
				IsKeyspaceLevel: false,
			}
			cb(gcState)
			continue
		}

		if !keyspacePred(keyspaceMeta.GetId()) {
			if filteredKeyspaceCb != nil {
				filteredKeyspaceCb(keyspaceMeta)
			}
			continue
		}

		gcState, err := m.getGCStateImpl(ctx, keyspaceMeta.GetId(), excludeGCBarriers)
		if err != nil {
			return err
		}
		cb(gcState)
	}

	return nil
}

// LoadAllGlobalGCBarriers returns global GC barriers.
func (m *GCStateManager) LoadAllGlobalGCBarriers() ([]*endpoint.GlobalGCBarrier, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.gcMetaStorage.LoadAllGlobalGCBarriers()
}

// CompatibleUpdateServiceGCSafePoint updates the service safe point of the given serviceID. Service safe points are
// being deprecated, and this method provides compatibility for components that are still using service safe point API.
// This method simulates the behavior of the service safe points in old versions, by internally using txn safe points
// and GC barriers. The behaviors are mapped as follows:
//
//   - The service safe point with service ID "gc_worker" is mapped to the txn safe point.
//   - The "native_br" service safe point is supported on keyspaces with independent GC.
//   - The service safe point with other service IDs are mapped to GC barriers with barrier IDs equal to the given
//     service IDs.
//
// Note that the behavior of the service safe point of "gc_worker" is NOT perfectly the same as before: it can no longer
// be advanced over other service safe points, but will be blocked by the minimal one; and if the cluster was running
// with TiDB node that haven't migrated to the new GC APIs, it can also be blocked by the *TiDB min start ts* written by
// those TiDB nodes.
//
// Therefore, the method's behavior is as follows:
//
//  1. If the given serviceID is "gc_worker", it internally calls AdvanceTxnSafePoint.
//     - If the advancing result is the same as newServiceSafePoint, it's the case that the updated service safe
//     point of "gc_worker" is exactly the minimal one. Returns a simulated service safe point with the service ID
//     equals to "gc_worker".
//     - Otherwise, it's the case that the service safe point of "gc_worker" is successfully updated, but it's not
//     the minimal service safe point. Returns a simulated service safe point whose serviceID starts with
//     "tidb_min_start_ts_" to simulate the minimal service safe point. It may actually be either a GC barrier or
//     a *TiDB min start ts*.
//  2. If "native_br" resolves to NullKeyspace, the operation returns an error.
//  3. For all other requests, it internally calls SetGCBarrier or DeleteGCBarrier, depending on
//     whether the `ttl` is positive or not. As the txn safe point is always less or equal to any GC barriers, we
//     simulate the case that the service safe point of "gc_worker" is the minimal one, and return a service safe point
//     with the service ID equals to "gc_worker".
//
// Pass zero for now to use the PD host clock.
func (m *GCStateManager) CompatibleUpdateServiceGCSafePoint(keyspaceID uint32, serviceID string, newServiceSafePoint uint64, ttl int64, now time.Time) (minServiceSafePoint *endpoint.ServiceSafePoint, updated bool, err error) {
	observation := &barrierObservation{generation: m.barrierMetrics.generation()}
	defer observation.logWarnings()
	ctx := context.Background()
	var keyspaceNameForDiag string
	var keyspaceMeta txnSafePointKeyspace
	if serviceID == keypath.GCWorkerServiceSafePointID {
		keyspaceID, keyspaceNameForDiag, keyspaceMeta, err = m.loadTxnSafePointKeyspace(ctx, keyspaceID, true)
	} else {
		keyspaceID, keyspaceNameForDiag, err = m.redirectKeyspace(keyspaceID, true)
	}
	if err != nil {
		return nil, false, err
	}
	ctx = addKeyspaceNameToCtx(ctx, keyspaceNameForDiag)
	ctx = context.WithValue(ctx, barrierObservationKey{}, observation)

	if serviceID == keypath.NativeBRServiceSafePointID && keyspaceID == constant.NullKeyspaceID {
		return nil, false, errors.New("native_br cannot update a global GC barrier through UpdateServiceSafePointV2")
	}
	if now.IsZero() {
		now = time.Now()
	}
	if serviceID == keypath.GCWorkerServiceSafePointID {
		if ttl != math.MaxInt64 {
			return nil, false, errors.New("TTL of gc_worker's service safe point must be infinity")
		}
		res, err := m.advanceTxnSafePointImpl(ctx, keyspaceID, keyspaceMeta, newServiceSafePoint, now)
		if err != nil {
			return nil, false, err
		}
		if res.NewTxnSafePoint != newServiceSafePoint {
			minServiceSafePoint = &endpoint.ServiceSafePoint{
				ServiceID: res.simulatedServiceID,
				ExpiredAt: math.MaxInt64,
				SafePoint: res.NewTxnSafePoint,
			}
		} else {
			minServiceSafePoint = &endpoint.ServiceSafePoint{
				ServiceID: keypath.GCWorkerServiceSafePointID,
				ExpiredAt: math.MaxInt64,
				SafePoint: newServiceSafePoint,
			}
		}
		return minServiceSafePoint, res.OldTxnSafePoint != res.NewTxnSafePoint, nil
	}
	if err := validateGCBarrierID(serviceID); err != nil {
		return nil, false, err
	}
	if keyspaceID == constant.NullKeyspaceID {
		m.mu.Lock()
	} else if err := m.lockForTxnSafePoint(ctx, keyspaceID, &m.mu); err != nil {
		return nil, false, err
	}
	defer m.mu.Unlock()
	if ttl > 0 {
		_, err = m.setGCBarrierImpl(ctx, keyspaceID, serviceID, newServiceSafePoint, typeutil.SaturatingStdDurationFromSeconds(ttl), now)
	} else {
		_, err = m.deleteGCBarrierImpl(ctx, keyspaceID, serviceID)
	}
	if err != nil && !errors.Is(err, errs.ErrGCBarrierTSBehindTxnSafePoint) {
		return nil, false, err
	}
	// The legacy response reports the txn safe point observed after setting or deleting the barrier.
	txnSafePoint, err := m.gcMetaStorage.LoadTxnSafePoint(keyspaceID)
	if err != nil {
		return nil, false, err
	}
	minServiceSafePoint = &endpoint.ServiceSafePoint{
		ServiceID: keypath.GCWorkerServiceSafePointID,
		ExpiredAt: math.MaxInt64,
		SafePoint: txnSafePoint,
	}
	updated = ttl > 0 && txnSafePoint <= newServiceSafePoint
	return minServiceSafePoint, updated, nil
}

// UpdateServiceSafePointV1 handles the legacy UpdateServiceGCSafePoint RPC.
// For "native_br", a positive TTL sets the global barrier and returns its stored timestamp.
// If an explicit timestamp is too low, it returns the minimum accepted timestamp so the client can retry.
// A non-positive TTL deletes the barrier and returns zero. Other services use the NullKeyspace GC scope.
func (m *GCStateManager) UpdateServiceSafePointV1(ctx context.Context, serviceID string, ts uint64, ttl int64, now time.Time) (*endpoint.ServiceSafePoint, bool, error) {
	if serviceID != keypath.NativeBRServiceSafePointID {
		return m.CompatibleUpdateServiceGCSafePoint(constant.NullKeyspaceID, serviceID, ts, ttl, now)
	}
	minimum := &endpoint.ServiceSafePoint{ServiceID: keypath.GCWorkerServiceSafePointID, ExpiredAt: math.MaxInt64}
	if ttl <= 0 {
		if _, err := m.DeleteGlobalGCBarrier(ctx, serviceID); err != nil {
			return nil, false, err
		}
		return minimum, false, nil
	}
	barrier, err := m.SetGlobalGCBarrier(ctx, serviceID, ts, typeutil.SaturatingStdDurationFromSeconds(ttl), now)
	if err != nil {
		var rejection *globalGCBarrierTSUnsafeError
		if !errors.As(err, &rejection) {
			return nil, false, err
		}
		minimum.SafePoint = rejection.floor
		return minimum, false, nil
	}
	minimum.SafePoint = barrier.BarrierTS
	return minimum, true, nil
}

// AdvanceTxnSafePointResult represents the result of an invocation of GCStateManager.AdvanceTxnSafePoint.
type AdvanceTxnSafePointResult struct {
	OldTxnSafePoint    uint64
	Target             uint64
	NewTxnSafePoint    uint64
	BlockerDescription string
	// When CompatibleUpdateServiceGCSafePoint is called, it needs to set a service ID for the service safe point. As
	// the current GC barriers mechanism is not the same as the service safe points, sometimes it needs to simulate
	// the behavior of the service safe point API by returning pseudo service safe points as the results. This field
	// indicates the service ID that need to be used in this case.
	simulatedServiceID string
}

// GCState represents the GC state of a keyspace, and additionally its keyspaceID and whether the keyspace-level GC is
// enabled in this keyspace.
// nolint:revive
type GCState struct {
	KeyspaceID      uint32
	IsKeyspaceLevel bool
	TxnSafePoint    uint64
	GCSafePoint     uint64
	GCBarriers      []*endpoint.GCBarrier
}

// SetGlobalGCBarrier sets a global GC barrier.
//
// A global GC barrier is uniquely identified by the given barrierID.
// Global GC barriers take effect globally, every keyspace should also consider global barriers, including NullKeyspace.
//
// Once a global GC barrier is set, it will block the txn safe point from being advanced over the barrierTS,
// until the global GC barrier is expired (defined by ttl) or manually deleted (by calling DeleteGlobalGCBarrier).
//
// Updating an existing global GC barrier sets its barrierTS and refreshes its TTL.
//
// The TTL must be positive. A TTL of time.Duration(math.MaxInt64) means the barrier never expires.
// A finite TTL starts at the time PD uses to check existing barriers for expiration in the successful
// admission attempt. PD adds the TTL to that time and rounds the expiration up to a whole second.
// The TTL can elapse while PD reads the TSO windows or commits the barrier.
//
// The barrierID must be non-empty.
//
// A zero barrierTS selects the smallest active global barrier TS, including an active record with this ID.
// With no active barriers, PD uses the greater of the persisted TSO window bound and the unified GC txn
// safe point. An explicit barrierTS must meet the same threshold. A successful call returns the stored record.
//
// Pass zero for now to sample the current time during each admission attempt. A supplied time is used as-is.
func (m *GCStateManager) SetGlobalGCBarrier(ctx context.Context, barrierID string, barrierTS uint64, ttl time.Duration, now time.Time) (*endpoint.GlobalGCBarrier, error) {
	if ttl <= 0 {
		return nil, errs.ErrInvalidArgument.GenWithStackByArgs("ttl", ttl)
	}
	if len(barrierID) == 0 {
		return nil, errs.ErrInvalidArgument.GenWithStackByArgs("barrierID", barrierID)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	failpoint.InjectCall("beforeSetGlobalGCBarrierLock")
	m.mu.Lock()
	defer m.mu.Unlock()

	// A concurrent GC writer on another PD invalidates the entire admission decision.
	const maxAttempts = 3
	var err error
	for range maxAttempts {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		var barrier *endpoint.GlobalGCBarrier
		barrier, err = m.setGlobalGCBarrierImpl(ctx, barrierID, barrierTS, ttl, now)
		if err == nil {
			return barrier, nil
		}
		if !errors.Is(err, errs.ErrEtcdTxnConflict) {
			break
		}
	}
	log.Error("failed to set global GC barrier", zap.String("barrier-id", barrierID), zap.Uint64("barrier-ts", barrierTS),
		zap.Duration("ttl", ttl), zap.Error(err))
	return nil, err
}

func (m *GCStateManager) setGlobalGCBarrierImpl(ctx context.Context, barrierID string, requestedTS uint64, ttl time.Duration, suppliedTime time.Time) (*endpoint.GlobalGCBarrier, error) {
	var newBarrier *endpoint.GlobalGCBarrier
	var rejectedFloor uint64
	admissionTime := suppliedTime
	err := m.gcMetaStorage.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
		barriers, err := m.gcMetaStorage.LoadAllGlobalGCBarriers()
		if err != nil {
			return err
		}
		if admissionTime.IsZero() {
			admissionTime = time.Now()
		}
		var minimum *endpoint.GlobalGCBarrier
		for _, barrier := range barriers {
			if !barrier.IsExpired(admissionTime) && (minimum == nil || barrier.BarrierTS < minimum.BarrierTS) {
				minimum = barrier
			}
		}
		var floor uint64
		if minimum != nil {
			floor = minimum.BarrierTS
		} else {
			floor, err = m.gcMetaStorage.LoadGlobalGCBarrierTSFloor(ctx)
			if err != nil {
				return err
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		selectedTS := requestedTS
		if requestedTS == 0 {
			selectedTS = floor
		} else if requestedTS < floor {
			// Validate the read-only transaction's revision before reporting this threshold.
			rejectedFloor = floor
			return nil
		}
		var expiresAt *time.Time
		if ttl < time.Duration(math.MaxInt64) {
			expiration := admissionTime.Add(ttl)
			expiresAt = &expiration
		}
		newBarrier = endpoint.NewGlobalGCBarrier(barrierID, selectedTS, expiresAt)
		return wb.SetGlobalGCBarrier(newBarrier)
	})
	if err != nil {
		return nil, err
	}
	if rejectedFloor > 0 {
		return nil, &globalGCBarrierTSUnsafeError{
			error: errs.ErrGlobalGCBarrierTSUnsafe.GenWithStackByArgs(requestedTS, rejectedFloor),
			floor: rejectedFloor,
		}
	}
	log.Info("global GC barrier set", zap.String("barrier-id", barrierID), zap.Uint64("barrier-ts", newBarrier.BarrierTS),
		zap.Duration("ttl", ttl), zap.Stringer("new-gc-barrier", newBarrier))
	m.barrierMetrics.updateMetrics(barrierMetricScope{global: true}, &endpoint.GCBarrier{BarrierID: newBarrier.BarrierID, BarrierTS: newBarrier.BarrierTS, ExpirationTime: newBarrier.ExpirationTime.Time}, admissionTime)
	return newBarrier, nil
}

// globalGCBarrierTSUnsafeError carries the committed admission floor for the legacy native_br response.
type globalGCBarrierTSUnsafeError struct {
	error
	floor uint64
}

func (e *globalGCBarrierTSUnsafeError) Unwrap() error { return e.error }

// DeleteGlobalGCBarrier deletes a global GC barrier by the given barrierID.
// Returns the information of the deleted GC barrier, or nil if the barrier does not exist.
func (m *GCStateManager) DeleteGlobalGCBarrier(ctx context.Context, barrierID string) (*endpoint.GlobalGCBarrier, error) {
	if len(barrierID) == 0 {
		return nil, errs.ErrInvalidArgument.GenWithStackByArgs("barrierID", barrierID)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	return m.deleteGlobalGCBarrierImpl(ctx, barrierID)
}

func (m *GCStateManager) deleteGlobalGCBarrierImpl(_ context.Context, barrierID string) (*endpoint.GlobalGCBarrier, error) {
	var deletedBarrier *endpoint.GlobalGCBarrier
	err := m.gcMetaStorage.RunInGCStateTransaction(func(wb *endpoint.GCStateWriteBatch) error {
		var err1 error
		deletedBarrier, err1 = m.gcMetaStorage.LoadGlobalGCBarrier(barrierID)
		if err1 != nil {
			return err1
		}
		return wb.DeleteGlobalGCBarrier(barrierID)
	})

	if err != nil {
		log.Error("failed to delete global GC barrier",
			zap.String("barrier-id", barrierID), zap.Error(err))
		return nil, err
	}

	if deletedBarrier == nil {
		log.Info("deleting a not-existing global GC barrier",
			zap.String("barrier-id", barrierID))
	} else {
		log.Info("global GC barrier deleted",
			zap.String("barrier-id", barrierID), zap.Stringer("deleted-gc-barrier", deletedBarrier))
	}

	m.barrierMetrics.deleteMetrics(barrierMetricScope{global: true}, barrierID)

	return deletedBarrier, nil
}
