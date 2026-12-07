// Copyright 2022 TiKV Project Authors.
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

package keyspace

import (
	"bytes"
	"context"
	goerrors "errors"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/id"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

const (
	// AllocStep set idAllocator's step when write persistent window boundary.
	// Use a lower value for denser idAllocation in the event of frequent pd leader change.
	AllocStep = uint64(100)
	// UserKindKey is the key for user kind in keyspace config.
	UserKindKey = "user_kind"
	// TSOKeyspaceGroupIDKey is the key for the TSO keyspace group ID in keyspace
	// config. Group splits and merges do not update this value.
	TSOKeyspaceGroupIDKey = constant.TSOKeyspaceGroupIDKey
	// GCManagementType is the key for gc_management_type in keyspace config.
	// If `gc_management_type` is `unified`, it means the current keyspace requires a tidb without 'keyspace-name'
	// configured to run a unified GC worker to calculate a unified GC state.
	// If `gc_management_type` is `keyspace_level` it means the current keyspace can calculate GC states by its own.
	GCManagementType = "gc_management_type"
	// KeyspaceLevelGC is a type of gc_management_type used to indicate that this keyspace independently manages its own
	// GC states
	KeyspaceLevelGC = "keyspace_level"
	// UnifiedGC is a type of gc_management_type used to indicate that the GC states of this keyspace is managed
	// in a unified way (managed by the NullKeyspace).
	UnifiedGC = "unified"
	// RegionBoundType is the key for region bound type in keyspace config,
	// which is used to indicate the region bound type of the keyspace.
	RegionBoundType = "region_bound_type"
	// MetaServiceGroupIDKey is the key for meta-service group id in keyspace config.
	MetaServiceGroupIDKey = "meta_service_group_id"
	// MetaServiceGroupAddressesKey is the key for meta-service group addresses in keyspace config.
	MetaServiceGroupAddressesKey = "meta_service_group_addrs"
)

// Config is the interface for keyspace config.
type Config interface {
	GetPreAlloc() []string
	ToWaitRegionSplit() bool
	GetWaitRegionSplitTimeout() time.Duration
	GetCheckRegionSplitInterval() time.Duration
	// GetMetaServiceGroups returns the meta-service groups for keyspace assignment.
	// key is the meta-service group id and value is the meta-service group addresses.
	SetMetaServiceGroups(map[string]string)
	GetMetaServiceGroups() map[string]string
}

// Manager manages keyspace related data.
// It validates requests and provides concurrency control.
type Manager struct {
	// ctx is the context of the manager, to be used in transaction.
	ctx context.Context
	// metaLock guards keyspace meta.
	metaLock *syncutil.LockGroup
	// idAllocator allocates keyspace id.
	idAllocator id.Allocator
	// store is the storage for keyspace related information.
	store endpoint.KeyspaceStorage
	// rc is the raft cluster of the server.
	cluster core.ClusterInformer
	// config is the configurations of the manager.
	config Config
	// kgm is the keyspace group manager of the server.
	kgm *GroupManager
	// mgm is the meta-service group manager of the server.
	mgm *MetaServiceGroupManager
	// patrolMu guards the keyspace assignment patrol and its progress.
	patrolMu          syncutil.Mutex
	nextPatrolStartID uint32
	patrolled         bool
	// creatingKeyspaces tracks IDs from the initial save through enablement or rollback.
	creatingKeyspaces sync.Map
	// cached keyspace meta info for each keyspace ID.
	// TODO: Remove this two maps after the cache fully takes effect and is verified to be stable.
	keyspaceNameLookup   sync.Map // store as ID(uint32) -> name(string)
	keyspaceStateLookup  sync.Map // store as ID(uint32) -> state(keyspacepb.KeyspaceState)
	cache                *Cache
	gcBarrierInvalidator atomic.Pointer[func(uint32)]
}

// SetGCBarrierInvalidator installs the GC observation lifecycle callback.
// The callback runs after a metadata removal transaction commits, outside keyspace
// locks. It must not perform storage IO or modify keyspace metadata.
func (manager *Manager) SetGCBarrierInvalidator(invalidate func(uint32)) {
	manager.gcBarrierInvalidator.Store(&invalidate)
}

func (manager *Manager) invalidateGCBarrierMetrics(id uint32) {
	if invalidate := manager.gcBarrierInvalidator.Load(); invalidate != nil && *invalidate != nil {
		(*invalidate)(id)
	}
}

// CreateKeyspaceRequest represents necessary arguments to create a keyspace.
type CreateKeyspaceRequest struct {
	// Name of the keyspace to be created.
	// Using an existing name will result in error.
	Name   string
	Config map[string]string
	// CreateTime is the timestamp used to record creation time.
	CreateTime int64
}

// CreateKeyspaceByIDRequest represents necessary arguments to create a keyspace.
type CreateKeyspaceByIDRequest struct {
	// ID of the keyspace to be created.
	// Using an existing ID will result in error.
	ID *uint32
	// Name of the keyspace to be created.
	// Using an existing name will result in error.
	Name   string
	Config map[string]string
	// CreateTime is the timestamp used to record creation time.
	CreateTime int64
}

// NewKeyspaceManager creates a Manager of keyspace related data.
func NewKeyspaceManager(
	ctx context.Context,
	store endpoint.KeyspaceStorage,
	cluster core.ClusterInformer,
	idAllocator id.Allocator,
	config Config,
	kgm *GroupManager,
	mgm *MetaServiceGroupManager,
) *Manager {
	manager := &Manager{
		ctx: ctx,
		// Remove the lock of the given key from the lock group when unlock to
		// keep minimal working set, which is suited for low qps, non-time-critical
		// and non-consecutive large key space scenarios. One of scenarios for
		// last use case is keyspace group split loads non-consecutive keyspace meta
		// in batches and lock all loaded keyspace meta within a batch at the same time.
		metaLock:          syncutil.NewLockGroup(syncutil.WithRemoveEntryOnUnlock(true)),
		idAllocator:       idAllocator,
		store:             store,
		cluster:           cluster,
		config:            config,
		kgm:               kgm,
		mgm:               mgm,
		nextPatrolStartID: constant.StartKeyspaceID,
		cache:             NewCache(),
	}
	// Let the meta-service group manager validate group deletion against actual
	// keyspace assignments instead of the drift-prone persisted counter.
	if mgm != nil {
		mgm.SetKeyspaceAssignmentCounter(manager.CountKeyspacesByMetaServiceGroup)
	}
	return manager
}

// Bootstrap saves default keyspace info.
func (manager *Manager) Bootstrap() error {
	bootstrapKeyspaceID := GetBootstrapKeyspaceID()
	bootstrapKeyspaceName := GetBootstrapKeyspaceName()
	err := manager.initReserveKeyspace(bootstrapKeyspaceID, bootstrapKeyspaceName)
	if err != nil {
		return err
	}
	// Initialize pre-alloc keyspace.
	preAlloc := manager.config.GetPreAlloc()
	for _, keyspaceName := range preAlloc {
		go func() {
			req := &CreateKeyspaceRequest{
				Name:       keyspaceName,
				CreateTime: time.Now().Unix(),
			}
			// Ignore the keyspaceExists error for the same reason as saving default keyspace.
			if _, err := manager.CreateKeyspace(req); err != nil && err != errs.ErrKeyspaceExists {
				log.Error("[keyspace] failed to create pre-alloc keyspace", zap.String("keyspaceName", keyspaceName), zap.Error(err))
			}
		}()
	}
	return nil
}

func (manager *Manager) initReserveKeyspace(id uint32, name string) error {
	boundType := manager.getRegionBoundType()
	// Split Keyspace Region for default/system keyspace.
	if _, err := manager.splitKeyspaceRegion(id, false, boundType); err != nil {
		return err
	}
	now := time.Now().Unix()
	meta := &keyspacepb.KeyspaceMeta{
		Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: id},
		Name:           name,
		State:          keyspacepb.KeyspaceState_ENABLED,
		CreatedAt:      now,
		StateChangedAt: now,
	}

	config, err := manager.kgm.GetKeyspaceConfigByKind(endpoint.Basic)
	if err != nil {
		return err
	}

	config[RegionBoundType] = boundType.String()
	config[GCManagementType] = defaultGCManagementType()
	meta.Config = config
	err = manager.saveNewKeyspace(meta)
	// It's possible that default/system keyspace already exists in the storage (e.g. PD restart/recover),
	// so we ignore the keyspaceExists error.
	if err != nil && err != errs.ErrKeyspaceExists {
		return err
	}
	return manager.kgm.UpdateKeyspaceForGroup(endpoint.Basic, config[TSOKeyspaceGroupIDKey], meta.GetId(), opAdd)
}

// UpdateConfig update keyspace manager's config.
func (manager *Manager) UpdateConfig(cfg Config) {
	manager.config = cfg
	if manager.mgm != nil {
		manager.mgm.updateGroups(cfg.GetMetaServiceGroups())
	}
}

// CreateKeyspace create a keyspace meta with given config and save it to storage.
// todo: make all etcd operators in one txn to make the operation atomic.
func (manager *Manager) CreateKeyspace(request *CreateKeyspaceRequest) (*keyspacepb.KeyspaceMeta, error) {
	tracer := &createKeyspaceTracer{}
	tracer.Begin()
	// Validate purposed name's legality.
	if err := validateName(request.Name); err != nil {
		return nil, err
	}
	if err := validateNewGCConfig(request.Config); err != nil {
		return nil, err
	}
	// Check if keyspace with that name already exists before allocating ID.
	// This prevents unnecessary ID allocation when the name already exists.
	err := manager.store.RunInTxn(manager.ctx, func(txn kv.Txn) error {
		nameExists, _, err := manager.store.LoadKeyspaceID(txn, request.Name)
		if err != nil {
			return err
		}
		if nameExists {
			return errs.ErrKeyspaceExists
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Allocate new keyspaceID.
	newID, err := manager.allocID()
	if err != nil {
		return nil, err
	}
	tracer.SetKeyspace(newID, request.Name)
	tracer.OnAllocateIDFinished()

	request.Config = setDefaultGCManagementType(request.Config)
	delete(request.Config, MetaServiceGroupAddressesKey)
	delete(request.Config, MetaServiceGroupIDKey)
	delete(request.Config, TSOKeyspaceGroupIDKey)

	// Get keyspace config.
	userKind := endpoint.StringUserKind(request.Config[UserKindKey])
	boundType := manager.getRegionBoundType()
	config, err := manager.kgm.GetKeyspaceConfigByKind(userKind)
	if err != nil {
		return nil, err
	}
	if len(config) != 0 {
		request.Config[TSOKeyspaceGroupIDKey] = config[TSOKeyspaceGroupIDKey]
		request.Config[UserKindKey] = config[UserKindKey]
		request.Config[RegionBoundType] = boundType.String()
	}

	tracer.OnGetConfigFinished()

	// Create a disabled keyspace meta for tikv-server to get the config on keyspace split.
	keyspace := &keyspacepb.KeyspaceMeta{
		Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: newID},
		Name:           request.Name,
		State:          keyspacepb.KeyspaceState_DISABLED,
		CreatedAt:      request.CreateTime,
		StateChangedAt: request.CreateTime,
		Config:         request.Config,
	}
	// Assign a meta-service group (if any exist) and save the keyspace atomically
	// with respect to group deletion. The assignment is reflected in request.Config.
	assignToMetaServiceGroup := manager.mgm != nil && len(manager.mgm.GetGroups()) > 0
	if _, creating := manager.creatingKeyspaces.LoadOrStore(newID, struct{}{}); creating {
		return nil, errs.ErrKeyspaceExists
	}
	defer manager.creatingKeyspaces.Delete(newID)
	if err = manager.assignGroupAndSaveKeyspace(assignToMetaServiceGroup, keyspace); err != nil {
		log.Warn("[create-keyspace] failed to save keyspace before split",
			zap.Uint32("keyspace-id", keyspace.GetId()),
			zap.String("keyspace-name", keyspace.GetName()),
			zap.Error(err),
		)
		return nil, err
	}
	tracer.OnSaveKeyspaceMetaFinished()

	// Split keyspace region.
	regionLabeler, err := manager.splitKeyspaceRegion(newID, manager.config.ToWaitRegionSplit(), boundType)
	if err != nil {
		manager.rollbackKeyspaceCreation(keyspace, regionLabeler)
		return nil, err
	}
	tracer.OnSplitRegionFinished()

	created, err := manager.enableKeyspaceAndAssignGroup(keyspace)
	if err != nil {
		if created == nil {
			manager.rollbackKeyspaceCreation(keyspace, regionLabeler)
		}
		log.Warn("[create-keyspace] failed to create keyspace",
			zap.Uint32("keyspace-id", keyspace.GetId()),
			zap.String("keyspace-name", keyspace.GetName()),
			zap.Error(err),
		)
		return nil, err
	}
	tracer.OnEnableKeyspaceFinished()

	keyspace = created
	if assignToMetaServiceGroup {
		manager.mgm.AttachEndpoints(keyspace.GetConfig())
		request.Config = keyspace.GetConfig()
	}
	tracer.OnCreateKeyspaceComplete()

	log.Info("[create-keyspace] keyspace created",
		zap.Uint32("keyspace-id", keyspace.GetId()),
		zap.String("keyspace-name", keyspace.GetName()),
	)
	return keyspace, nil
}

// CreateKeyspaceByID create a keyspace meta with given config and save it to storage.
// todo: make all etcd operators in one txn to make the operation atomic.
func (manager *Manager) CreateKeyspaceByID(request *CreateKeyspaceByIDRequest) (*keyspacepb.KeyspaceMeta, error) {
	if request.ID == nil {
		return nil, errors.New("keyspace id is empty")
	}
	id := *request.ID
	name := request.Name
	if len(name) == 0 {
		return nil, errors.New("keyspace name is empty")
	}
	// Validate purposed name's legality.
	if err := validateName(name); err != nil {
		return nil, err
	}
	if err := validateNewGCConfig(request.Config); err != nil {
		return nil, err
	}
	// Check if keyspace with that name or ID already exists before processing.
	// This provides early validation and better error handling.
	err := manager.store.RunInTxn(manager.ctx, func(txn kv.Txn) error {
		nameExists, _, err := manager.store.LoadKeyspaceID(txn, name)
		if err != nil {
			return err
		}
		if nameExists {
			return errs.ErrKeyspaceExists
		}
		loadedMeta, err := manager.store.LoadKeyspaceMeta(txn, id)
		if err != nil {
			return err
		}
		if loadedMeta != nil {
			return errs.ErrKeyspaceExists
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if isProtectedKeyspaceID(id) {
		return nil, newModifyProtectedKeyspaceError()
	}
	request.Config = setDefaultGCManagementType(request.Config)
	delete(request.Config, MetaServiceGroupAddressesKey)
	delete(request.Config, MetaServiceGroupIDKey)
	delete(request.Config, TSOKeyspaceGroupIDKey)
	userKind := endpoint.StringUserKind(request.Config[UserKindKey])
	config, err := manager.kgm.GetKeyspaceConfigByKind(userKind)
	if err != nil {
		return nil, err
	}
	boundType := manager.getRegionBoundType()
	if len(config) != 0 {
		request.Config[TSOKeyspaceGroupIDKey] = config[TSOKeyspaceGroupIDKey]
		request.Config[UserKindKey] = config[UserKindKey]
		request.Config[RegionBoundType] = boundType.String()
	}
	// Create a disabled keyspace meta for tikv-server to get the config on keyspace split.
	keyspace := &keyspacepb.KeyspaceMeta{
		Keyspace:       &keyspacepb.KeyspaceMeta_Id{Id: id},
		Name:           name,
		State:          keyspacepb.KeyspaceState_DISABLED,
		CreatedAt:      request.CreateTime,
		StateChangedAt: request.CreateTime,
		Config:         request.Config,
	}
	// Assign a meta-service group (if any exist) and save the keyspace atomically
	// with respect to group deletion. The assignment is reflected in request.Config.
	assignToMetaServiceGroup := manager.mgm != nil && len(manager.mgm.GetGroups()) > 0
	if _, creating := manager.creatingKeyspaces.LoadOrStore(id, struct{}{}); creating {
		return nil, errs.ErrKeyspaceExists
	}
	defer manager.creatingKeyspaces.Delete(id)
	if err = manager.assignGroupAndSaveKeyspace(assignToMetaServiceGroup, keyspace); err != nil {
		log.Warn("[keyspace] failed to save keyspace before split",
			zap.Uint32("keyspace-id", keyspace.GetId()),
			zap.String("keyspace-name", keyspace.GetName()),
			zap.Error(err),
		)
		return nil, err
	}
	// Split keyspace region.
	regionLabeler, err := manager.splitKeyspaceRegion(id, manager.config.ToWaitRegionSplit(), boundType)
	if err != nil {
		manager.rollbackKeyspaceCreation(keyspace, regionLabeler)
		return nil, err
	}
	created, err := manager.enableKeyspaceAndAssignGroup(keyspace)
	if err != nil {
		if created == nil {
			manager.rollbackKeyspaceCreation(keyspace, regionLabeler)
		}
		log.Warn("[keyspace] failed to create keyspace",
			zap.Uint32("keyspace-id", keyspace.GetId()),
			zap.String("keyspace-name", keyspace.GetName()),
			zap.Error(err),
		)
		return nil, err
	}
	keyspace = created
	if assignToMetaServiceGroup {
		manager.mgm.AttachEndpoints(keyspace.GetConfig())
		request.Config = keyspace.GetConfig()
	}
	log.Info("[keyspace] keyspace created",
		zap.Uint32("keyspace-id", keyspace.GetId()),
		zap.String("keyspace-name", keyspace.GetName()),
		zap.Any("keyspace", keyspace),
	)
	return keyspace, nil
}

// enableKeyspaceAndAssignGroup returns metadata when enablement is confirmed,
// including when the commit response failed.
func (manager *Manager) enableKeyspaceAndAssignGroup(keyspace *keyspacepb.KeyspaceMeta) (*keyspacepb.KeyspaceMeta, error) {
	id := keyspace.GetId()
	if manager.kgm != nil {
		manager.kgm.injectExternalAllocNode()
		// Match bulk removal's lock order and serialize with config updates
		// that relocate keyspaces and take the metadata lock before the group lock.
		manager.kgm.membershipMutationLock.RLock()
		defer manager.kgm.membershipMutationLock.RUnlock()
		manager.kgm.Lock()
		defer manager.kgm.Unlock()
	}
	manager.metaLock.Lock(id)
	defer manager.metaLock.Unlock(id)

	var meta *keyspacepb.KeyspaceMeta
	var group *endpoint.KeyspaceGroup
	readyToCommit := false
	err := manager.store.RunInTxn(manager.ctx, func(txn kv.Txn) (err error) {
		meta, err = manager.store.LoadKeyspaceMeta(txn, id)
		if err != nil {
			return err
		}
		if meta == nil || meta.GetName() != keyspace.GetName() || meta.GetCreatedAt() != keyspace.GetCreatedAt() {
			return errs.ErrKeyspaceNotFound
		}
		if err = manager.saveKeyspaceState(txn, meta, keyspacepb.KeyspaceState_ENABLED, keyspace.GetCreatedAt()); err != nil {
			return err
		}
		config := meta.GetConfig()
		groupID := config[TSOKeyspaceGroupIDKey]
		if manager.kgm != nil && groupID != "" {
			parsedGroupID, err := strconv.ParseUint(groupID, 10, 32)
			if err != nil {
				return errs.ErrKeyspaceGroupIDInvalid.FastGenByArgs(groupID)
			}
			userKind := endpoint.StringUserKind(config[UserKindKey])
			group, err = manager.kgm.updateKeyspaceForGroupTxn(txn, userKind, uint32(parsedGroupID), id, opAdd)
			if err != nil {
				return err
			}
		}
		readyToCommit = true
		return nil
	})
	if err != nil {
		if !readyToCommit || goerrors.Is(err, errs.ErrEtcdTxnConflict) {
			return nil, err
		}
		// The metadata and membership share the same commit. Confirm enablement
		// before publishing either cache entry while the group and metadata locks are held.
		stored, _, readErr := manager.store.LoadKeyspaceMetaWithRevision(manager.ctx, id)
		if readErr != nil {
			return nil, goerrors.Join(err, readErr)
		}
		if stored == nil || stored.GetState() != keyspacepb.KeyspaceState_ENABLED ||
			stored.GetName() != keyspace.GetName() || stored.GetCreatedAt() != keyspace.GetCreatedAt() {
			return nil, err
		}
		meta = stored
	}
	if group != nil {
		manager.kgm.putKeyspaceGroupToCacheLocked(group)
	}
	manager.cacheKeyspaceState(meta)
	return meta, err
}

func (manager *Manager) rollbackKeyspaceCreation(keyspace *keyspacepb.KeyspaceMeta, regionLabeler *labeler.RegionLabeler) {
	id := keyspace.GetId()
	removed, confirmedEnabled, err := manager.rollbackKeyspaceCreationMetadata(keyspace)
	if err != nil && !removed && confirmedEnabled == nil {
		log.Warn("[keyspace] failed to roll back keyspace creation",
			zap.Uint32("keyspace-id", id),
			zap.String("keyspace-name", keyspace.GetName()),
			zap.Error(err),
		)
	}
	if confirmedEnabled != nil && manager.kgm != nil {
		groupID := constant.DefaultKeyspaceGroupID
		if rawGroupID := confirmedEnabled.GetConfig()[TSOKeyspaceGroupIDKey]; rawGroupID != "" {
			parsedGroupID, err := strconv.ParseUint(rawGroupID, 10, 32)
			if err != nil {
				return
			}
			groupID = uint32(parsedGroupID)
		}
		manager.refreshKeyspaceAssignmentCache(groupID)
	}
	if !removed {
		return
	}
	// Storage size collection can read keyspace metadata while holding the labeler lock.
	// The creation caller reserves this ID until label cleanup finishes.
	if regionLabeler != nil {
		if err := regionLabeler.DeleteLabelRule(getRegionLabelID(id)); err != nil {
			log.Warn("[keyspace] failed to delete region label for keyspace",
				zap.Uint32("keyspace-id", id),
				zap.Error(err),
			)
		}
	}
}

// rollbackKeyspaceCreationMetadata holds the metadata lock only during metadata cleanup.
func (manager *Manager) rollbackKeyspaceCreationMetadata(keyspace *keyspacepb.KeyspaceMeta) (removed bool, confirmedEnabled *keyspacepb.KeyspaceMeta, err error) {
	id := keyspace.GetId()
	manager.metaLock.Lock(id)
	defer manager.metaLock.Unlock(id)

	var meta *keyspacepb.KeyspaceMeta
	remove := func(txn kv.Txn) (err error) {
		meta, err = manager.store.LoadKeyspaceMeta(txn, id)
		if err != nil || meta == nil || meta.GetState() != keyspacepb.KeyspaceState_DISABLED ||
			meta.GetName() != keyspace.GetName() || meta.GetCreatedAt() != keyspace.GetCreatedAt() {
			return err
		}
		if err = manager.store.RemoveKeyspace(txn, id, meta.GetName()); err != nil {
			return err
		}
		if err = manager.unassignKeyspaceFromMetaServiceGroup(txn, meta); err == nil {
			removed = true
		}
		return err
	}
	for range 3 {
		removed = false
		err = manager.store.RunInTxn(manager.ctx, remove)
		if !goerrors.Is(err, errs.ErrEtcdTxnConflict) {
			break
		}
	}
	if err != nil {
		if !removed || goerrors.Is(err, errs.ErrEtcdTxnConflict) {
			return false, nil, err
		}
		// The deletion may have committed even though its response failed.
		stored, _, readErr := manager.store.LoadKeyspaceMetaWithRevision(manager.ctx, id)
		if readErr != nil {
			manager.evictKeyspacesFromCache([]uint32{id})
			return false, nil, goerrors.Join(err, readErr)
		}
		meta = stored
		removed = meta == nil
	}
	if removed {
		manager.evictKeyspacesFromCache([]uint32{id})
	} else if meta != nil && meta.GetState() == keyspacepb.KeyspaceState_ENABLED &&
		meta.GetName() == keyspace.GetName() && meta.GetCreatedAt() == keyspace.GetCreatedAt() {
		// Enablement may have committed before the creation caller saw an error.
		manager.cacheKeyspaceState(meta)
		confirmedEnabled = meta
	}
	return removed, confirmedEnabled, err
}

func (manager *Manager) saveNewKeyspace(keyspace *keyspacepb.KeyspaceMeta) error {
	manager.metaLock.Lock(keyspace.GetId())
	defer manager.metaLock.Unlock(keyspace.GetId())

	err := manager.store.RunInTxn(manager.ctx, func(txn kv.Txn) error {
		// Save keyspace ID.
		// Check if keyspace with that name already exists.
		nameExists, _, err := manager.store.LoadKeyspaceID(txn, keyspace.Name)
		if err != nil {
			return err
		}
		if nameExists {
			return errs.ErrKeyspaceExists
		}
		err = manager.store.SaveKeyspaceID(txn, keyspace.GetId(), keyspace.Name)
		if err != nil {
			return err
		}
		// Save keyspace meta.
		// Check if keyspace with that id already exists.
		loadedMeta, err := manager.store.LoadKeyspaceMeta(txn, keyspace.GetId())
		if err != nil {
			return err
		}
		if loadedMeta != nil {
			return errs.ErrKeyspaceExists
		}
		return manager.store.SaveKeyspaceMeta(txn, keyspace)
	})
	if err == nil {
		// Update the keyspace name cache only after the transaction commits.
		manager.keyspaceNameLookup.Store(keyspace.GetId(), keyspace.Name)
		manager.cache.Save(keyspace.GetId(), keyspace.Name, keyspace.State)
	}
	return err
}

// rollbackMetaServiceGroupAssignment decrements the assignment count that
// PickGroup incremented for a keyspace whose creation failed before its metadata
// was persisted, keeping the persisted counter in sync with actual keyspaces.
func (manager *Manager) rollbackMetaServiceGroupAssignment(groupID string) {
	if manager.mgm == nil || groupID == "" {
		return
	}
	if err := manager.mgm.store.RunInTxn(manager.ctx, func(txn kv.Txn) error {
		return manager.mgm.updateAssignmentTxn(txn, groupID, "")
	}); err != nil {
		log.Warn("[keyspace] failed to roll back meta-service group assignment count",
			zap.String("meta-service-group", groupID),
			zap.Error(err))
	}
}

// assignGroupAndSaveKeyspace assigns a meta-service group to the keyspace (when
// assign is true) and persists the keyspace metadata while holding the
// meta-service group manager's read lock across both steps. This keeps the
// selection and the persisted assignment atomic with respect to group deletion:
// UpdateGroupsSafely takes the write lock, so a group cannot be removed in the
// window between assignment and the keyspace being saved, which would otherwise
// leave the keyspace referencing a non-existent group.
func (manager *Manager) assignGroupAndSaveKeyspace(assign bool, keyspace *keyspacepb.KeyspaceMeta) error {
	if !assign {
		return manager.saveNewKeyspace(keyspace)
	}
	manager.mgm.RLock()
	defer manager.mgm.RUnlock()
	// Re-check under the lock: the pre-lock check may be stale if a concurrent
	// PATCH deleted the last group in the meantime. In that case create the
	// keyspace without a meta-service group instead of failing the creation.
	if !manager.mgm.hasGroupsLocked() {
		return manager.saveNewKeyspace(keyspace)
	}
	groupID, err := manager.mgm.pickGroupLocked(manager.ctx)
	if err != nil {
		if goerrors.Is(err, errNoAvailableMetaServiceGroups) {
			// Groups exist but none are enabled: create the keyspace without a
			// meta-service group assignment instead of failing the creation, the
			// same way a concurrently-emptied group set is tolerated above.
			return manager.saveNewKeyspace(keyspace)
		}
		return err
	}
	keyspace.Config[MetaServiceGroupIDKey] = groupID
	if err := manager.saveNewKeyspace(keyspace); err != nil {
		// Roll back the reservation made by pickGroupLocked. This only performs
		// store operations and does not take the mgm lock, so it is safe to call
		// while still holding the read lock.
		manager.rollbackMetaServiceGroupAssignment(groupID)
		return err
	}
	return nil
}

// splitKeyspaceRegion installs the boundary rule used by Coordinator's patrolRegion.
// It returns the labeler if the rule was installed, even if waiting for the split fails.
func (manager *Manager) splitKeyspaceRegion(id uint32, waitRegionSplit bool, boundType regionBoundType) (*labeler.RegionLabeler, error) {
	failpoint.Inject("skipSplitRegion", func() {
		failpoint.Return(nil, nil)
	})

	start := time.Now()
	keyspaceRule := buildLabelRule(id, boundType)
	if manager.cluster == nil {
		return nil, errors.New("cluster does not support region label")
	}
	regionLabeler := manager.cluster.GetRegionLabeler()
	if err := regionLabeler.SetLabelRule(keyspaceRule); err != nil {
		log.Warn("[keyspace] failed to add region label for keyspace",
			zap.Uint32("keyspace-id", id),
			zap.Error(err),
		)
		return nil, err
	}
	if waitRegionSplit {
		if err := manager.waitKeyspaceRegionSplit(id, boundType); err != nil {
			log.Warn("[keyspace] wait region split meets error",
				zap.Uint32("keyspace-id", id),
				zap.Error(err),
			)
			return regionLabeler, err
		}
	}
	log.Info("added region label for keyspace",
		zap.Uint32("keyspace-id", id),
		zap.Any("label-rule", keyspaceRule),
		zap.Duration("takes", time.Since(start)),
		zap.Stringer("key-type", boundType),
	)
	return regionLabeler, nil
}

func (manager *Manager) waitKeyspaceRegionSplit(id uint32, boundType regionBoundType) error {
	ticker := time.NewTicker(manager.config.GetCheckRegionSplitInterval())
	timer := time.NewTimer(manager.config.GetWaitRegionSplitTimeout())
	defer func() {
		ticker.Stop()
		timer.Stop()
	}()
	for {
		select {
		case <-manager.ctx.Done():
			return errors.New("[keyspace] wait region split canceled")
		case <-ticker.C:
			if manager.hasKeyspaceRegionBound(id, boundType) {
				log.Info("[keyspace] wait region split successfully", zap.Uint32("keyspace-id", id))
				return nil
			}
			// Note: we reset the ticker here to support updating configuration dynamically.
			ticker.Reset(manager.config.GetCheckRegionSplitInterval())
		case <-timer.C:
			err := errs.ErrRegionSplitTimeout
			return err
		}
	}
}

// CheckKeyspaceRegionBound checks whether the keyspace region has been split.
func (manager *Manager) CheckKeyspaceRegionBound(meta *keyspacepb.KeyspaceMeta) bool {
	config := meta.GetConfig()
	val, ok := config[RegionBoundType]
	// if config does not contain region bound type, we use the default one from manager.
	if !ok {
		val = manager.getRegionBoundType().String()
	}
	typ := keyTypeStringToRegionBoundType(val)
	return manager.hasKeyspaceRegionBound(meta.GetId(), typ)
}

func (manager *Manager) hasKeyspaceRegionBound(id uint32, boundType regionBoundType) bool {
	regionBound := MakeRegionBound(id)
	if boundType == txnRegionBound {
		return manager.checkBound(regionBound.TxnLeftBound) &&
			manager.checkBound(regionBound.TxnRightBound)
	}
	return manager.checkBound(regionBound.RawLeftBound) && manager.checkBound(regionBound.RawRightBound)
}

func (manager *Manager) getRegionBoundType() regionBoundType {
	if manager.cluster == nil || manager.cluster.GetSharedConfig() == nil {
		return txnRegionBound
	}
	return keyTypeToRegionBoundType(manager.cluster.GetSharedConfig().GetKeyType())
}

func (manager *Manager) checkBound(key []byte) bool {
	if manager.cluster == nil {
		return false
	}
	c := manager.cluster.GetBasicCluster()
	region := c.GetRegionByKey(key)
	if region == nil || !bytes.Equal(region.GetStartKey(), key) {
		return false
	}
	return true
}

// LoadKeyspace returns the keyspace specified by name.
// It returns error if loading or unmarshalling met error or if keyspace does not exist.
func (manager *Manager) LoadKeyspace(name string) (*keyspacepb.KeyspaceMeta, error) {
	var meta *keyspacepb.KeyspaceMeta
	err := manager.store.RunInTxn(manager.ctx, func(txn kv.Txn) error {
		loaded, id, err := manager.store.LoadKeyspaceID(txn, name)
		if err != nil {
			return err
		}
		if !loaded {
			return errs.ErrKeyspaceNotFound
		}
		meta, err = manager.store.LoadKeyspaceMeta(txn, id)
		if err != nil {
			return err
		}
		if meta == nil {
			return errs.ErrKeyspaceNotFound
		}
		return nil
	})
	if manager.mgm != nil && meta != nil {
		manager.mgm.AttachEndpoints(meta.GetConfig())
	}
	return meta, err
}

// LoadKeyspaceByID returns the keyspace specified by id.
// It returns error if loading or unmarshalling met error or if keyspace does not exist.
func (manager *Manager) LoadKeyspaceByID(spaceID uint32) (*keyspacepb.KeyspaceMeta, error) {
	var (
		meta *keyspacepb.KeyspaceMeta
		err  error
	)
	err = manager.store.RunInTxn(manager.ctx, func(txn kv.Txn) error {
		meta, err = manager.store.LoadKeyspaceMeta(txn, spaceID)
		if err != nil {
			return err
		}
		if meta == nil {
			return errs.ErrKeyspaceNotFound
		}
		return nil
	})
	if manager.mgm != nil && meta != nil {
		manager.mgm.AttachEndpoints(meta.GetConfig())
	}
	return meta, err
}

// LoadKeyspaceByIDWithRevision returns the keyspace and the modification revision of its persisted metadata.
func (manager *Manager) LoadKeyspaceByIDWithRevision(ctx context.Context, spaceID uint32) (*keyspacepb.KeyspaceMeta, int64, error) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(manager.ctx, cancel)
	defer func() { stop(); cancel() }()
	// AfterFunc dispatches asynchronously for an already-canceled manager.
	// Reflect that cancellation before passing the context to storage.
	if manager.ctx.Err() != nil {
		cancel()
	}
	meta, revision, err := manager.store.LoadKeyspaceMetaWithRevision(ctx, spaceID)
	if err != nil {
		return nil, 0, err
	}
	if meta == nil {
		return nil, 0, errs.ErrKeyspaceNotFound
	}
	if manager.mgm != nil {
		manager.mgm.AttachEndpoints(meta.GetConfig())
	}
	return meta, revision, nil
}

// Mutation represents a single operation to be applied on keyspace config.
type Mutation struct {
	Op    OpType
	Key   string
	Value string
}

// OpType defines the type of keyspace config operation.
type OpType int

const (
	// OpPut denotes a put operation onto the given config.
	// If target key exists, it will put a new value,
	// otherwise, it creates a new config entry.
	OpPut OpType = iota + 1 // Operation type starts at 1.
	// OpDel denotes a deletion operation onto the given config.
	// Note: OpDel is idempotent, deleting a non-existing key
	// will not result in error.
	OpDel
)

// UpdateKeyspaceConfig changes target keyspace's config in the order specified in mutations.
// It returns error if saving failed, operation not allowed, or if keyspace not exists.
func (manager *Manager) UpdateKeyspaceConfig(name string, mutations []*Mutation) (*keyspacepb.KeyspaceMeta, error) {
	return manager.UpdateKeyspaceConfigWithPreconditions(name, mutations, nil)
}

// UpdateKeyspaceConfigWithPreconditions changes target keyspace's config in the order specified in mutations if the
// given preconditions are satisfied.
// Preconditions use a JSON-merge-patch-like encoding:
// - key -> null means the key must be absent.
// - key -> "value" means the key must exist and equal "value".
func (manager *Manager) UpdateKeyspaceConfigWithPreconditions(name string, mutations []*Mutation, preconditions map[string]*string) (*keyspacepb.KeyspaceMeta, error) {
	return manager.updateKeyspaceConfigTxn(name, mutationsAffectKeyspaceGroupMembership(mutations), func(meta *keyspacepb.KeyspaceMeta) error {
		if err := checkKeyspaceConfigPreconditions(meta.GetConfig(), preconditions); err != nil {
			return err
		}
		return applyKeyspaceConfigMutationsWithGCPolicy(meta.Config, mutations)
	})
}

func mutationsAffectKeyspaceGroupMembership(mutations []*Mutation) bool {
	for _, mutation := range mutations {
		if mutation.Key == UserKindKey || mutation.Key == TSOKeyspaceGroupIDKey {
			return true
		}
	}
	return false
}

func checkKeyspaceConfigPreconditions(config map[string]string, preconditions map[string]*string) error {
	for k, expected := range preconditions {
		actual, exists := config[k]
		if expected == nil {
			if exists {
				return errs.ErrKeyspaceConfigPreconditionFailed.FastGenByArgs(k + " must be absent")
			}
			continue
		}
		if !exists {
			return errs.ErrKeyspaceConfigPreconditionFailed.FastGenByArgs(k + " does not exist")
		}
		if actual != *expected {
			return errs.ErrKeyspaceConfigPreconditionFailed.FastGenByArgs("key=" + k + " expected=" + *expected + " actual=" + actual)
		}
	}
	return nil
}

func applyKeyspaceConfigMutations(config map[string]string, mutations []*Mutation) error {
	for _, mutation := range mutations {
		switch mutation.Op {
		case OpPut:
			value := mutation.Value
			if mutation.Key == TSOKeyspaceGroupIDKey {
				parsedID, err := strconv.ParseUint(value, 10, 32)
				if err != nil {
					return errs.ErrKeyspaceGroupIDInvalid.FastGenByArgs(value)
				}
				value = strconv.FormatUint(parsedID, 10)
			}
			config[mutation.Key] = value
		case OpDel:
			delete(config, mutation.Key)
		default:
			return errs.ErrIllegalOperation
		}
	}
	return nil
}

// runTxnWithMetaGroupLock runs f inside a storage transaction while holding the
// meta-service group manager's read lock for the whole transaction. This keeps
// keyspace assignment validation and the persisted assignment count update
// atomic with respect to MetaServiceGroupManager.UpdateGroupsSafely, which takes
// the write lock before deleting a group.
func (manager *Manager) runTxnWithMetaGroupLock(f func(txn kv.Txn) error) error {
	if manager.mgm != nil {
		manager.mgm.RLock()
		defer manager.mgm.RUnlock()
	}
	return manager.store.RunInTxn(manager.ctx, f)
}

func (manager *Manager) updateKeyspaceConfigTxn(
	name string,
	mayUpdateKeyspaceGroup bool,
	update func(meta *keyspacepb.KeyspaceMeta) error,
) (*keyspacepb.KeyspaceMeta, error) {
	// Keep the lock order consistent with bulk keyspace removal, which holds the
	// membership read lock before inspecting keyspace metadata. Only updates that
	// can relocate a keyspace need to serialize with removal.
	if mayUpdateKeyspaceGroup && manager.kgm != nil {
		manager.kgm.membershipMutationLock.Lock()
		defer manager.kgm.membershipMutationLock.Unlock()
	}

	var meta *keyspacepb.KeyspaceMeta
	oldConfig := make(map[string]string)
	txnFunc := func(txn kv.Txn) error {
		// First get KeyspaceID from Name.
		loaded, id, err := manager.store.LoadKeyspaceID(txn, name)
		if err != nil {
			return err
		}
		if !loaded {
			return errs.ErrKeyspaceNotFound
		}
		manager.metaLock.Lock(id)
		defer manager.metaLock.Unlock(id)
		if _, creating := manager.creatingKeyspaces.Load(id); creating {
			return errors.Annotate(errs.ErrIllegalOperation, "keyspace creation is in progress")
		}
		// Load keyspace by id.
		meta, err = manager.store.LoadKeyspaceMeta(txn, id)
		if err != nil {
			return err
		}
		if meta == nil {
			return errs.ErrKeyspaceNotFound
		}
		// Only keyspace with state listed in allowChangeConfig are allowed to change their config.
		if !slices.Contains(allowChangeConfig, meta.GetState()) {
			return errors.Errorf("cannot change config for keyspace with state %s", meta.GetState().String())
		}
		// Initialize meta's config map if it's nil.
		if meta.GetConfig() == nil {
			meta.Config = map[string]string{}
		}
		maps.Copy(oldConfig, meta.GetConfig())
		// Update keyspace config.
		if err := update(meta); err != nil {
			return err
		}
		delete(meta.Config, MetaServiceGroupAddressesKey)
		newConfig := meta.GetConfig()
		// Reassign the meta-service group before moving the TSO keyspace group.
		// reassignKeyspaceLocked only stages its changes in txn (discarded if the
		// txn doesn't commit), while UpdateKeyspaceGroup persists immediately. Doing
		// the fallible meta-service validation first avoids leaving the TSO group move
		// persisted but unreverted when the meta-service reassignment fails.
		oldMetaServiceGroup := oldConfig[MetaServiceGroupIDKey]
		newMetaServiceGroup := newConfig[MetaServiceGroupIDKey]
		if manager.mgm != nil && oldMetaServiceGroup != newMetaServiceGroup {
			// The read lock held by runTxnWithMetaGroupLock keeps this validation and
			// the assignment update atomic with respect to UpdateGroupsSafely.
			if err := manager.mgm.reassignKeyspaceLocked(txn, oldMetaServiceGroup, newMetaServiceGroup); err != nil {
				return err
			}
		}
		oldUserKind := endpoint.StringUserKind(oldConfig[UserKindKey])
		newUserKind := endpoint.StringUserKind(newConfig[UserKindKey])
		oldID := oldConfig[TSOKeyspaceGroupIDKey]
		newID := newConfig[TSOKeyspaceGroupIDKey]
		needUpdate := oldUserKind != newUserKind || oldID != newID
		if needUpdate && manager.kgm != nil {
			if err := manager.kgm.updateKeyspaceGroupWithMembershipLockHeld(oldID, newID, oldUserKind, newUserKind, meta.GetId()); err != nil {
				return err
			}
		}
		// Save the updated keyspace meta.
		if err := manager.store.SaveKeyspaceMeta(txn, meta); err != nil {
			if needUpdate && manager.kgm != nil {
				if err := manager.kgm.updateKeyspaceGroupWithMembershipLockHeld(newID, oldID, newUserKind, oldUserKind, meta.GetId()); err != nil {
					log.Error("failed to revert keyspace group", zap.Error(err))
				}
			}
			return err
		}
		return nil
	}
	err := manager.runTxnWithMetaGroupLock(txnFunc)
	if err != nil {
		log.Warn("[keyspace] failed to update keyspace config",
			zap.Uint32("keyspace-id", meta.GetId()),
			zap.String("name", meta.GetName()),
			zap.Error(err),
		)
		return nil, err
	}
	if manager.mgm != nil {
		manager.mgm.AttachEndpoints(meta.GetConfig())
	}
	log.Info("[keyspace] keyspace config updated",
		zap.Uint32("keyspace-id", meta.GetId()),
		zap.String("name", meta.GetName()),
		zap.Any("new-config", meta.GetConfig()),
	)
	return meta, nil
}

// UpdateKeyspaceState updates target keyspace to the given state if it's not already in that state.
// It returns error if saving failed, operation not allowed, or if keyspace not exists.
func (manager *Manager) UpdateKeyspaceState(name string, newState keyspacepb.KeyspaceState, now int64) (*keyspacepb.KeyspaceMeta, error) {
	if isProtectedKeyspaceName(name) {
		err := newModifyProtectedKeyspaceError()
		log.Warn("[keyspace] failed to update keyspace state", errs.ZapError(err))
		return nil, err
	}
	var id uint32
	err := manager.store.RunInTxn(manager.ctx, func(txn kv.Txn) error {
		loaded, keyspaceID, err := manager.store.LoadKeyspaceID(txn, name)
		if err != nil {
			return err
		}
		if !loaded {
			return errs.ErrKeyspaceNotFound
		}
		id = keyspaceID
		return nil
	})
	var meta *keyspacepb.KeyspaceMeta
	if err == nil {
		meta, err = manager.persistKeyspaceState(id, name, newState, now)
	}
	if err != nil {
		log.Warn("[keyspace] failed to update keyspace state",
			zap.String("name", name),
			zap.Error(err),
		)
		return nil, err
	}
	if manager.mgm != nil {
		manager.mgm.AttachEndpoints(meta.GetConfig())
	}
	log.Info("[keyspace] keyspace state updated",
		zap.Uint32("keyspace-id", meta.GetId()),
		zap.String("name", meta.GetName()),
		zap.String("new-state", newState.String()),
	)
	return meta, nil
}

// RemoveKeyspace removes the keyspace specified by id if it's in proper state and not protected.
func (manager *Manager) RemoveKeyspace(txn kv.Txn, id uint32) error {
	groupID, err := manager.removeKeyspaceMetadata(txn, id)
	if err != nil {
		return err
	}
	if manager.mgm != nil && groupID != "" {
		if err := manager.mgm.decrementAssignmentTxn(txn, groupID, 1); err != nil {
			return err
		}
	}
	manager.evictKeyspacesFromCache([]uint32{id})
	manager.invalidateGCBarrierMetrics(id)
	return nil
}

func (manager *Manager) decrementMetaServiceGroupAssignmentsTxn(txn kv.Txn, assignmentCounts map[string]int) error {
	if manager.mgm == nil {
		return nil
	}
	for groupID, count := range assignmentCounts {
		if err := manager.mgm.decrementAssignmentTxn(txn, groupID, count); err != nil {
			return err
		}
	}
	return nil
}

func (manager *Manager) removeKeyspaceMetadata(txn kv.Txn, id uint32) (string, error) {
	groupID, _, _, err := manager.removeKeyspaceMetadataIfEligible(txn, id, false, nil)
	return groupID, err
}

// tryRemoveKeyspaceMetadata removes id only when it is currently archived or
// tombstoned and canRemove accepts its meta-service group. Missing, protected,
// and non-removable keyspaces are skipped to preserve the bulk-removal API
// semantics. deferred reports that an eligible keyspace should be retried in
// the next transaction.
func (manager *Manager) tryRemoveKeyspaceMetadata(
	txn kv.Txn,
	id uint32,
	canRemove func(metaServiceGroupID string) bool,
) (metaServiceGroupID string, removed, deferred bool, err error) {
	return manager.removeKeyspaceMetadataIfEligible(txn, id, true, canRemove)
}

func (manager *Manager) removeKeyspaceMetadataIfEligible(
	txn kv.Txn,
	id uint32,
	skipNonRemovable bool,
	canRemove func(metaServiceGroupID string) bool,
) (metaServiceGroupID string, removed, deferred bool, err error) {
	manager.metaLock.Lock(id)
	defer manager.metaLock.Unlock(id)
	if isProtectedKeyspaceID(id) {
		if skipNonRemovable {
			return "", false, false, nil
		}
		return "", false, false, newModifyProtectedKeyspaceError()
	}
	meta, err := manager.store.LoadKeyspaceMeta(txn, id)
	if err != nil {
		return "", false, false, err
	}
	if meta == nil {
		if skipNonRemovable {
			return "", false, false, nil
		}
		return "", false, false, errs.ErrKeyspaceNotFound
	}
	state := meta.GetState()
	if skipNonRemovable {
		if state != keyspacepb.KeyspaceState_ARCHIVED && state != keyspacepb.KeyspaceState_TOMBSTONE {
			return "", false, false, nil
		}
	} else if state == keyspacepb.KeyspaceState_ENABLED || state == keyspacepb.KeyspaceState_DISABLED {
		return "", false, false, errors.Errorf("cannot remove keyspace in state %s", state.String())
	}
	metaServiceGroupID = meta.GetConfig()[MetaServiceGroupIDKey]
	if canRemove != nil && !canRemove(metaServiceGroupID) {
		return metaServiceGroupID, false, true, nil
	}
	err = manager.store.RemoveKeyspace(txn, id, meta.GetName())
	if err != nil {
		return "", false, false, err
	}
	return metaServiceGroupID, true, false, nil
}

func (manager *Manager) evictKeyspacesFromCache(ids []uint32) {
	for _, id := range ids {
		manager.keyspaceNameLookup.Delete(id)
		manager.keyspaceStateLookup.Delete(id)
		manager.cache.DeleteKeyspace(id)
	}
}

// UpdateKeyspaceStateByID updates target keyspace to the given state if it's not already in that state.
// It returns error if saving failed, operation not allowed, or if keyspace not exists.
func (manager *Manager) UpdateKeyspaceStateByID(id uint32, newState keyspacepb.KeyspaceState, now int64) (*keyspacepb.KeyspaceMeta, error) {
	if isProtectedKeyspaceID(id) {
		err := newModifyProtectedKeyspaceError()
		log.Warn("[keyspace] failed to update keyspace state", errs.ZapError(err))
		return nil, err
	}
	meta, err := manager.persistKeyspaceState(id, "", newState, now)
	if err != nil {
		log.Warn("[keyspace] failed to update keyspace state",
			zap.Uint32("keyspace-id", id),
			zap.Error(err),
		)
		return nil, err
	}
	log.Info("[keyspace] keyspace state updated",
		zap.Uint32("keyspace-id", meta.GetId()),
		zap.String("name", meta.GetName()),
		zap.String("new-state", newState.String()),
	)
	if manager.mgm != nil {
		manager.mgm.AttachEndpoints(meta.GetConfig())
	}
	return meta, nil
}

func (manager *Manager) persistKeyspaceState(
	id uint32, expectedName string, newState keyspacepb.KeyspaceState, now int64,
) (*keyspacepb.KeyspaceMeta, error) {
	manager.metaLock.Lock(id)
	defer manager.metaLock.Unlock(id)

	if _, creating := manager.creatingKeyspaces.Load(id); creating {
		return nil, errors.Annotate(errs.ErrIllegalOperation, "keyspace creation is in progress")
	}
	var meta *keyspacepb.KeyspaceMeta
	readyToCommit := false
	err := manager.store.RunInTxn(manager.ctx, func(txn kv.Txn) (err error) {
		meta, err = manager.store.LoadKeyspaceMeta(txn, id)
		if err != nil {
			return err
		}
		if meta == nil {
			return errs.ErrKeyspaceNotFound
		}
		if expectedName != "" {
			loaded, currentID, err := manager.store.LoadKeyspaceID(txn, expectedName)
			if err != nil {
				return err
			}
			if !loaded || currentID != id || meta.GetName() != expectedName {
				return errs.ErrKeyspaceNotFound
			}
		}
		err = manager.saveKeyspaceState(txn, meta, newState, now)
		readyToCommit = err == nil
		return err
	})
	if err != nil {
		if readyToCommit && !goerrors.Is(err, errs.ErrEtcdTxnConflict) {
			manager.evictKeyspacesFromCache([]uint32{id})
		}
		return nil, err
	}
	manager.cacheKeyspaceState(meta)
	return meta, nil
}

// unassignKeyspaceFromMetaServiceGroup removes the keyspace's meta-service group
// binding within txn: it drops MetaServiceGroupIDKey from the config and, when a
// meta-service group manager is configured, decrements the persisted assignment
// count. Once the config key is removed and persisted, a subsequent call is a
// no-op, so the removal and tombstone paths can both invoke it without
// double-counting.
//
// Callers already hold the keyspace metaLock (so meta is not mutated
// concurrently). This deliberately does NOT take mgm.RLock: the config-update
// path acquires mgm.RLock before metaLock (via runTxnWithMetaGroupLock), so
// grabbing mgm.RLock here while holding metaLock would invert the lock order and
// deadlock once UpdateGroupsSafely is waiting on mgm.Lock. The lock is
// unnecessary anyway — updateAssignmentTxn only touches the store, and the
// group delete guard relies on the authoritative keyspace scan, not this count.
func (manager *Manager) unassignKeyspaceFromMetaServiceGroup(txn kv.Txn, meta *keyspacepb.KeyspaceMeta) error {
	groupID := meta.GetConfig()[MetaServiceGroupIDKey]
	if groupID == "" {
		return nil
	}
	delete(meta.Config, MetaServiceGroupIDKey)
	if manager.mgm == nil {
		return nil
	}
	return manager.mgm.updateAssignmentTxn(txn, groupID, "")
}

func (manager *Manager) saveKeyspaceState(txn kv.Txn, meta *keyspacepb.KeyspaceMeta, newState keyspacepb.KeyspaceState, now int64) error {
	state := meta.GetState()
	if state != newState && !slices.Contains(stateTransitionTable[state], newState) {
		return errors.Errorf("cannot change keyspace state from %s to %s", state.String(), newState.String())
	}
	// Reapplying TOMBSTONE also clears any legacy meta-service group assignment.
	if newState == keyspacepb.KeyspaceState_TOMBSTONE {
		if err := manager.unassignKeyspaceFromMetaServiceGroup(txn, meta); err != nil {
			return err
		}
	}
	if state != newState {
		meta.State = newState
		meta.StateChangedAt = now
	}
	return manager.store.SaveKeyspaceMeta(txn, meta)
}

func (manager *Manager) cacheKeyspaceState(meta *keyspacepb.KeyspaceMeta) {
	manager.keyspaceStateLookup.Store(meta.GetId(), meta.GetState())
	manager.cache.Save(meta.GetId(), meta.GetName(), meta.GetState())
}

// LoadRangeKeyspace load up to limit keyspaces starting from keyspace with startID.
// It will not load the NullKeyspace meta data.
func (manager *Manager) LoadRangeKeyspace(startID uint32, limit int) ([]*keyspacepb.KeyspaceMeta, error) {
	// Load Start should fall within acceptable ID range.
	if startID > constant.MaxValidKeyspaceID {
		return nil, errors.Errorf("startID of the scan %d exceeds spaceID Max %d", startID, constant.MaxValidKeyspaceID)
	}
	var (
		keyspaces []*keyspacepb.KeyspaceMeta
		err       error
	)
	err = manager.store.RunInTxn(manager.ctx, func(txn kv.Txn) error {
		keyspaces, err = manager.store.LoadRangeKeyspace(txn, startID, limit)
		return err
	})
	if err != nil {
		return nil, err
	}
	if manager.mgm != nil {
		for _, meta := range keyspaces {
			if meta != nil {
				manager.mgm.AttachEndpoints(meta.GetConfig())
			}
		}
	}
	return keyspaces, nil
}

// GetKeyspaceIDInRange returns one existing keyspace ID in [start, end].
func (manager *Manager) GetKeyspaceIDInRange(start, end uint32, limit int) ([]uint32, bool) {
	if manager == nil {
		return []uint32{start}, true
	}
	return manager.cache.GetKeyspaceIDInRange(start, end, limit)
}

// KeyspaceExist checks if a keyspace exists by ID.
func (manager *Manager) KeyspaceExist(id uint32) bool {
	if id == constant.NullKeyspaceID {
		return true
	}
	if id == constant.MaxValidKeyspaceID {
		return true
	}
	if manager == nil {
		return true
	}
	state, err := manager.GetKeyspaceStateByID(id)
	if err != nil {
		return false
	}

	return state != keyspacepb.KeyspaceState_TOMBSTONE
}

// CountKeyspacesByMetaServiceGroup scans all keyspaces and counts how many are
// currently assigned to each of the given meta-service groups. It is the
// authoritative source for the meta-service group delete guard: a stale
// assignment counter must never permanently block removing a group that has no
// keyspaces actually referencing it.
func (manager *Manager) CountKeyspacesByMetaServiceGroup(groupIDs map[string]struct{}) (map[string]int, error) {
	counts := make(map[string]int, len(groupIDs))
	if len(groupIDs) == 0 {
		return counts, nil
	}
	startID := constant.StartKeyspaceID
	for {
		// Load directly from the store rather than via LoadRangeKeyspace: the
		// latter calls mgm.AttachEndpoints which takes the mgm read lock, and this
		// is invoked while the mgm write lock is held, which would deadlock.
		var keyspaces []*keyspacepb.KeyspaceMeta
		if err := manager.store.RunInTxn(manager.ctx, func(txn kv.Txn) error {
			var err error
			keyspaces, err = manager.store.LoadRangeKeyspace(txn, startID, etcdutil.MaxEtcdTxnOps)
			return err
		}); err != nil {
			return nil, err
		}
		for _, ks := range keyspaces {
			if ks == nil {
				continue
			}
			groupID := ks.GetConfig()[MetaServiceGroupIDKey]
			if groupID == "" {
				continue
			}
			if _, ok := groupIDs[groupID]; ok {
				counts[groupID]++
			}
		}
		if len(keyspaces) < etcdutil.MaxEtcdTxnOps {
			break
		}
		startID = keyspaces[len(keyspaces)-1].GetId() + 1
	}
	return counts, nil
}

// GetKeyspaceNameByID gets the keyspace name by ID, which will try to get it from the cache first.
// If not found, it will try to get it from the storage.
func (manager *Manager) GetKeyspaceNameByID(id uint32) (string, error) {
	if id == constant.NullKeyspaceID {
		return "", nil
	}
	// Try to get the keyspace name from the cache first.
	name, ok := manager.keyspaceNameLookup.Load(id)
	if ok {
		return name.(string), nil
	}
	var loadedName string
	// If the keyspace name is not in the cache, try to get it from the storage.
	meta, err := manager.LoadKeyspaceByID(id)
	if err != nil {
		return "", err
	}
	loadedName = meta.GetName()
	if len(loadedName) == 0 {
		return "", errors.Errorf("got an empty keyspace name by id %d", id)
	}
	// Load or store the keyspace name to the cache.
	actual, _ := manager.keyspaceNameLookup.LoadOrStore(id, loadedName)
	manager.cache.Save(id, loadedName, meta.GetState())
	return actual.(string), nil
}

// GetKeyspaceStateByID gets the keyspace state by ID, which will try to get it from the cache first.
// If not found, it will try to get it from the storage.
func (manager *Manager) GetKeyspaceStateByID(id uint32) (keyspacepb.KeyspaceState, error) {
	if id == constant.NullKeyspaceID {
		return keyspacepb.KeyspaceState_DISABLED, nil
	}
	if state, ok := manager.keyspaceStateLookup.Load(id); ok {
		return state.(keyspacepb.KeyspaceState), nil
	}
	// Serialize cache fills with state changes and creation rollback.
	manager.metaLock.Lock(id)
	defer manager.metaLock.Unlock(id)
	if state, ok := manager.keyspaceStateLookup.Load(id); ok {
		return state.(keyspacepb.KeyspaceState), nil
	}
	var meta *keyspacepb.KeyspaceMeta
	err := manager.store.RunInTxn(manager.ctx, func(txn kv.Txn) (err error) {
		meta, err = manager.store.LoadKeyspaceMeta(txn, id)
		if err != nil {
			return err
		}
		if meta == nil {
			return errs.ErrKeyspaceNotFound
		}
		return nil
	})
	if meta == nil {
		return keyspacepb.KeyspaceState_DISABLED, err
	}
	manager.cacheKeyspaceState(meta)
	return meta.GetState(), nil
}

// GetEnabledKeyspaceNameByID gets the enabled keyspace name by ID. If the state is not enabled, it will return an error.
// This method is useful for getting the keyspace name while checking whether the keyspace is enabled.
func (manager *Manager) GetEnabledKeyspaceNameByID(id uint32) (string, error) {
	state, err := manager.GetKeyspaceStateByID(id)
	if err != nil {
		return "", err
	}
	if state != keyspacepb.KeyspaceState_ENABLED {
		return "", errors.Errorf("keyspace %d is not enabled, current state is %s", id, state.String())
	}
	return manager.GetKeyspaceNameByID(id)
}

// IterateKeyspaces returns an iterator that yields all keyspaces starting from startID.
// In case the keyspaces are being modified while iteration is in progress, it's not guaranteed that the results are
// in a consistent snapshot.
func (manager *Manager) IterateKeyspaces() *Iterator {
	return newKeyspaceIterator(manager)
}

// allocID allocate a new keyspace id.
func (manager *Manager) allocID() (uint32, error) {
	id64, _, err := manager.idAllocator.Alloc(1)
	if err != nil {
		return 0, err
	}
	id32 := uint32(id64)
	if err = validateID(id32); err != nil {
		return 0, err
	}
	return id32, nil
}

// PatrolKeyspaceAssignment is used to patrol all keyspaces and assign them to the keyspace groups.
func (manager *Manager) PatrolKeyspaceAssignment(startKeyspaceID, endKeyspaceID uint32) error {
	return manager.patrolKeyspaceAssignmentRange(manager.ctx, startKeyspaceID, endKeyspaceID)
}

// ResetKeyspaceAssignmentPatrol restarts the assignment patrol for a new leader term.
func (manager *Manager) ResetKeyspaceAssignmentPatrol() {
	manager.patrolMu.Lock()
	defer manager.patrolMu.Unlock()
	manager.nextPatrolStartID = constant.StartKeyspaceID
	manager.patrolled = false
}

// EnsureKeyspaceAssignmentPatrolled completes the full assignment patrol once per leader term.
func (manager *Manager) EnsureKeyspaceAssignmentPatrolled(ctx context.Context) error {
	manager.patrolMu.Lock()
	defer manager.patrolMu.Unlock()
	if manager.patrolled || manager.kgm == nil {
		return nil
	}
	err := manager.patrolKeyspaceAssignmentLocked(ctx, 0, 0)
	if err == nil {
		manager.patrolled = true
	}
	return err
}

func (manager *Manager) patrolKeyspaceAssignmentRange(ctx context.Context, startKeyspaceID, endKeyspaceID uint32) error {
	manager.patrolMu.Lock()
	defer manager.patrolMu.Unlock()
	return manager.patrolKeyspaceAssignmentLocked(ctx, startKeyspaceID, endKeyspaceID)
}

func (manager *Manager) patrolKeyspaceAssignmentLocked(ctx context.Context, startKeyspaceID, endKeyspaceID uint32) error {
	scanStartID := max(startKeyspaceID, manager.nextPatrolStartID)
	if endKeyspaceID != 0 && endKeyspaceID < scanStartID {
		log.Info("[keyspace] end keyspace id is smaller than the next patrol start id, skip patrol",
			zap.Uint32("end-keyspace-id", endKeyspaceID),
			zap.Uint32("next-patrol-start-id", manager.nextPatrolStartID))
		return nil
	}
	var (
		// Some statistics info.
		start                  = time.Now()
		patrolledKeyspaceCount uint64
		assignedKeyspaceCount  uint64
		// The current start ID of the patrol, used for logging.
		currentStartID = scanStartID
		// The next start ID of the patrol, used for the next patrol.
		nextStartID  = currentStartID
		moreToPatrol = true
		err          error
	)
	defer func() {
		log.Debug("[keyspace] patrol keyspace assignment finished",
			zap.Duration("cost", time.Since(start)),
			zap.Uint64("patrolled-keyspace-count", patrolledKeyspaceCount),
			zap.Uint64("assigned-keyspace-count", assignedKeyspaceCount),
			zap.Int("batch-size", etcdutil.MaxEtcdTxnOps),
			zap.Uint32("start-keyspace-id", startKeyspaceID),
			zap.Uint32("end-keyspace-id", endKeyspaceID),
			zap.Uint32("current-start-id", currentStartID),
			zap.Uint32("next-start-id", nextStartID),
		)
	}()
	// Build the membership set once. Looking up each keyspace by scanning all
	// groups would make patrol quadratic in the number of keyspaces.
	kgm := manager.kgm
	members := make(map[uint32]struct{})
	kgm.RLock()
	for _, groups := range kgm.groups {
		for _, group := range groups.GetAll() {
			for _, id := range group.Keyspaces {
				members[id] = struct{}{}
			}
		}
	}
	kgm.RUnlock()
	for moreToPatrol {
		if err := ctx.Err(); err != nil {
			return err
		}
		var orphans []*keyspacepb.KeyspaceMeta
		var defaultKeyspaceGroup *endpoint.KeyspaceGroup
		assigned := false
		// Match creation's lock order and publish the group cache before a
		// concurrent membership change can supersede the committed group.
		kgm.membershipMutationLock.RLock()
		kgm.Lock()
		err = manager.store.RunInTxn(ctx, func(txn kv.Txn) error {
			var err error
			defaultKeyspaceGroup, err = manager.kgm.store.LoadKeyspaceGroup(txn, constant.DefaultKeyspaceGroupID)
			if err != nil {
				return err
			}
			if defaultKeyspaceGroup == nil {
				return errors.Errorf("default keyspace group %d not found", constant.DefaultKeyspaceGroupID)
			}
			if defaultKeyspaceGroup.IsSplitting() {
				return errs.ErrKeyspaceGroupInSplit.FastGenByArgs(constant.DefaultKeyspaceGroupID)
			}
			if defaultKeyspaceGroup.IsMerging() {
				return errs.ErrKeyspaceGroupInMerging.FastGenByArgs(constant.DefaultKeyspaceGroupID)
			}
			keyspaces, err := manager.store.LoadRangeKeyspace(txn, scanStartID, etcdutil.MaxEtcdTxnOps)
			if err != nil {
				return err
			}
			keyspaceNum := len(keyspaces)
			// If there are more than one keyspace, update the current and next start IDs.
			if keyspaceNum > 0 {
				currentStartID = keyspaces[0].GetId()
				nextStartID = keyspaces[keyspaceNum-1].GetId() + 1
			}
			// If there are less than ` etcdutil.MaxEtcdTxnOps` keyspaces or the next start ID reaches the end,
			// there is no need to patrol again.
			moreToPatrol = keyspaceNum == etcdutil.MaxEtcdTxnOps
			keyspaceIDsToUnlock := make([]uint32, 0, keyspaceNum)
			defer func() {
				for _, id := range keyspaceIDsToUnlock {
					manager.metaLock.Unlock(id)
				}
			}()
			for _, ks := range keyspaces {
				if ks == nil {
					continue
				}
				if endKeyspaceID != 0 && ks.GetId() > endKeyspaceID {
					moreToPatrol = false
					nextStartID = endKeyspaceID + 1
					break
				}
				patrolledKeyspaceCount++
				if rawGroupID, configured := ks.Config[TSOKeyspaceGroupIDKey]; configured {
					_, member := members[ks.GetId()]
					_, creating := manager.creatingKeyspaces.Load(ks.GetId())
					if !member && !creating && rawGroupID != "" && ks.GetState() == keyspacepb.KeyspaceState_ENABLED {
						orphans = append(orphans, ks)
					}
					continue
				}
				manager.metaLock.Lock(ks.GetId())
				if _, creating := manager.creatingKeyspaces.Load(ks.GetId()); creating {
					manager.metaLock.Unlock(ks.GetId())
					continue
				}
				if ks.Config == nil {
					ks.Config = make(map[string]string, 1)
				}
				// Unlock the keyspace meta lock after the whole txn.
				keyspaceIDsToUnlock = append(keyspaceIDsToUnlock, ks.GetId())
				// If the keyspace doesn't have a group ID, assign it to the default keyspace group.
				if !slices.Contains(defaultKeyspaceGroup.Keyspaces, ks.GetId()) {
					defaultKeyspaceGroup.Keyspaces = append(defaultKeyspaceGroup.Keyspaces, ks.GetId())
					// Only save the keyspace group meta if any keyspace is assigned to it.
					assigned = true
				}
				ks.Config[TSOKeyspaceGroupIDKey] = strconv.FormatUint(uint64(constant.DefaultKeyspaceGroupID), 10)
				err = manager.store.SaveKeyspaceMeta(txn, ks)
				if err != nil {
					log.Error("[keyspace] failed to save keyspace meta during patrol",
						zap.Int("batch-size", etcdutil.MaxEtcdTxnOps),
						zap.Uint32("start-keyspace-id", startKeyspaceID),
						zap.Uint32("end-keyspace-id", endKeyspaceID),
						zap.Uint32("current-start-id", currentStartID),
						zap.Uint32("next-start-id", nextStartID),
						zap.Uint32("keyspace-id", ks.GetId()), zap.Error(err))
					return err
				}
				assignedKeyspaceCount++
			}
			if assigned {
				err = manager.kgm.store.SaveKeyspaceGroup(txn, defaultKeyspaceGroup)
				if err != nil {
					log.Error("[keyspace] failed to save default keyspace group meta during patrol",
						zap.Int("batch-size", etcdutil.MaxEtcdTxnOps),
						zap.Uint32("start-keyspace-id", startKeyspaceID),
						zap.Uint32("end-keyspace-id", endKeyspaceID),
						zap.Uint32("current-start-id", currentStartID),
						zap.Uint32("next-start-id", nextStartID), zap.Error(err))
					return err
				}
			}
			return nil
		})
		if err == nil && assigned {
			kgm.putKeyspaceGroupToCacheLocked(defaultKeyspaceGroup)
		}
		kgm.Unlock()
		kgm.membershipMutationLock.RUnlock()
		if err != nil {
			return err
		}
		if len(orphans) > 0 {
			repaired, err := manager.repairOrphanKeyspaces(ctx, orphans)
			if err != nil {
				return err
			}
			assignedKeyspaceCount += repaired
		}
		scanStartID = nextStartID
		// A bounded scan can only advance the shared cursor if it covers the next unscanned ID.
		if startKeyspaceID <= manager.nextPatrolStartID {
			manager.nextPatrolStartID = nextStartID
		}
	}
	return nil
}

func (manager *Manager) refreshKeyspaceAssignmentCache(groupID uint32) {
	kgm := manager.kgm
	kgm.membershipMutationLock.RLock()
	defer kgm.membershipMutationLock.RUnlock()
	kgm.Lock()
	defer kgm.Unlock()
	kgm.refreshKeyspaceGroupCacheAfterRemovalErrorLocked(groupID)
}

func (manager *Manager) repairOrphanKeyspaces(ctx context.Context, orphans []*keyspacepb.KeyspaceMeta) (uint64, error) {
	kgm := manager.kgm
	groups, err := kgm.GetKeyspaceGroups(0, 0)
	if err != nil {
		return 0, err
	}
	// After a split or merge, a keyspace's configured ID can still refer to its
	// original group. Check all persisted memberships before repairing it.
	owner := make(map[uint32]uint32)
	for _, group := range groups {
		for _, id := range group.Keyspaces {
			owner[id] = group.ID
		}
	}
	var repaired uint64
	for _, ks := range orphans {
		if err := ctx.Err(); err != nil {
			return repaired, err
		}
		id, rawGroupID := ks.GetId(), ks.Config[TSOKeyspaceGroupIDKey]
		if ownerGroupID, ok := owner[id]; ok {
			if _, err := kgm.GetGroupByKeyspaceID(id); err != nil {
				manager.refreshKeyspaceAssignmentCache(ownerGroupID)
			}
			continue
		}
		groupID, parseErr := strconv.ParseUint(rawGroupID, 10, 32)
		if parseErr != nil {
			continue
		}
		var group *endpoint.KeyspaceGroup
		kgm.membershipMutationLock.RLock()
		kgm.Lock()
		manager.metaLock.Lock(id)
		// A separate small transaction keeps the range scan's comparisons and
		// the additional point reads within the etcd operation limit.
		err := manager.store.RunInTxn(ctx, func(txn kv.Txn) error {
			if _, creating := manager.creatingKeyspaces.Load(id); creating {
				return nil
			}
			meta, err := manager.store.LoadKeyspaceMeta(txn, id)
			if err != nil || meta == nil || meta.GetState() != keyspacepb.KeyspaceState_ENABLED ||
				meta.GetConfig()[TSOKeyspaceGroupIDKey] != rawGroupID {
				return err
			}
			group, err = kgm.updateKeyspaceForGroupTxn(txn, endpoint.StringUserKind(meta.Config[UserKindKey]), uint32(groupID), id, opAdd)
			if goerrors.Is(err, errs.ErrKeyspaceGroupNotExists) {
				return nil
			}
			return err
		})
		manager.metaLock.Unlock(id)
		if err == nil && group != nil {
			kgm.putKeyspaceGroupToCacheLocked(group)
			repaired++
		}
		kgm.Unlock()
		kgm.membershipMutationLock.RUnlock()
		if err != nil {
			return repaired, err
		}
	}
	return repaired, nil
}

// IteratorLoadingBatchSize is the batch size that the keyspace.Iterator internally loads keyspaces.
// This constant is public for test purposes.
const IteratorLoadingBatchSize int = 100

// Iterator iterates over all keyspaces.
// Create this using keyspace.Manager.IterateKeyspaces, and use Next method for iteration.
type Iterator struct {
	manager      *Manager
	currentBatch []*keyspacepb.KeyspaceMeta
	currentIndex int
	isDrained    bool
	err          error
}

func newKeyspaceIterator(manager *Manager) *Iterator {
	return &Iterator{
		manager: manager,
	}
}

// Next advances the iterator to the next item. On a new iterator, Next returns the first item.
// Returns the next keyspace (if any), and a bool value that indicates whether the next item exists (if false, it means
// the iteration is ended).
// Once the iteration is ended, all subsequent calls to Next will result in a false indicates there's no more items.
// Once an error occurs during the iteration, all subsequent calls to Next will get the same error.
func (it *Iterator) Next() (*keyspacepb.KeyspaceMeta, bool, error) {
	if it.err != nil {
		return nil, false, it.err
	}
	if it.isDrained {
		return nil, false, nil
	}

	if it.currentBatch == nil || it.currentIndex >= len(it.currentBatch) {
		if err := it.loadBatch(); err != nil {
			return nil, false, err
		}
		if it.isDrained {
			return nil, false, nil
		}
	}

	result := it.currentBatch[it.currentIndex]
	it.currentIndex++
	return result, true, nil
}

func (it *Iterator) loadBatch() error {
	nextID := uint32(0)
	if it.currentBatch != nil {
		nextID = it.currentBatch[len(it.currentBatch)-1].GetId() + 1
	}

	var err error
	it.currentIndex = 0
	batchSize := IteratorLoadingBatchSize
	failpoint.Inject("keyspaceIteratorLoadingBatchSize", func(val failpoint.Value) {
		batchSize = val.(int)
	})
	failpoint.InjectCall("keyspaceIteratorOnLoadRange")
	it.currentBatch, err = it.manager.LoadRangeKeyspace(nextID, batchSize)
	if err != nil {
		err = errors.AddStack(err)
		it.err = err
		return err
	}

	if len(it.currentBatch) == 0 {
		it.isDrained = true
	}

	return nil
}
