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

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/id"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

const (
	// AllocStep set idAllocator's step when write persistent window boundary.
	// Use a lower value for denser idAllocation in the event of frequent pd leader change.
	AllocStep = uint64(100)
	// UserKindKey is the key for user kind in keyspace config.
	UserKindKey = "user_kind"
	// TSOKeyspaceGroupIDKey is the key for tso keyspace group id in keyspace config.
	// Note: Config[TSOKeyspaceGroupIDKey] is only used to judge whether there is keyspace group id.
	// It will not update the keyspace group id when merging or splitting.
	TSOKeyspaceGroupIDKey = "tso_keyspace_group_id"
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
	// nextPatrolStartID is the next start id of keyspace assignment patrol.
	nextPatrolStartID uint32
	boundaryMember    *member.Member
	boundaryTermMu    syncutil.Mutex
	lastBoundaryLease clientv3.LeaseID // guarded by boundaryTermMu
	boundaryTerm      atomic.Pointer[BoundaryCacheTerm]
	// cached keyspace meta info for each keyspace ID.
	// TODO: Remove this two maps after the cache fully takes effect and is verified to be stable.
	keyspaceNameLookup   sync.Map // store as ID(uint32) -> name(string)
	keyspaceStateLookup  sync.Map // uint32 -> keyspacepb.KeyspaceState or unconfirmedKeyspaceState
	cache                *Cache
	gcBarrierInvalidator atomic.Pointer[func(uint32)]
}

type unconfirmedKeyspaceState struct {
	leaseID  clientv3.LeaseID
	revision int64
}

// BindPDMember enables leadership fencing and the embedded scheduling cache.
// It is called during PD initialization, before the manager serves requests.
func (manager *Manager) BindPDMember(member *member.Member) {
	manager.boundaryMember = member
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
	term, err := manager.CaptureBoundaryCacheTerm()
	if err != nil {
		return err
	}
	bootstrapKeyspaceID := GetBootstrapKeyspaceID()
	bootstrapKeyspaceName := GetBootstrapKeyspaceName()
	err = manager.initReserveKeyspace(term, bootstrapKeyspaceID, bootstrapKeyspaceName)
	if err != nil {
		return err
	}
	// Initialize pre-alloc keyspace.
	preAlloc := manager.config.GetPreAlloc()
	for _, keyspaceName := range preAlloc {
		go func() {
			config, err := manager.kgm.GetKeyspaceConfigByKind(endpoint.Basic)
			if err != nil {
				log.Error("[keyspace] failed to get keyspace config for pre-alloc keyspace", zap.String("keyspaceName", keyspaceName), zap.Error(err))
				return
			}
			req := &CreateKeyspaceRequest{
				Name:       keyspaceName,
				CreateTime: time.Now().Unix(),
				Config:     config,
			}
			keyspace, err := manager.createKeyspaceInTerm(term, req)
			// Ignore the keyspaceExists error for the same reason as saving default keyspace.
			if err != nil && err != errs.ErrKeyspaceExists {
				log.Error("[keyspace] failed to create pre-alloc keyspace", zap.String("keyspaceName", keyspaceName), zap.Error(err))
				return
			}
			if err := manager.kgm.updateKeyspaceForGroupInTerm(term, endpoint.Basic, config[TSOKeyspaceGroupIDKey], keyspace.GetId(), opAdd); err != nil {
				log.Error("[keyspace] failed to update pre-alloc keyspace for group", zap.String("keyspaceName", keyspaceName), zap.Error(err))
			}
		}()
	}
	return nil
}

func (manager *Manager) initReserveKeyspace(term *BoundaryCacheTerm, id uint32, name string) error {
	boundType := manager.getRegionBoundType()
	// Split Keyspace Region for default/system keyspace.
	if err := manager.splitKeyspaceRegion(term, id, false, boundType); err != nil {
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
	_, err = manager.saveNewKeyspace(term, meta)
	// It's possible that default/system keyspace already exists in the storage (e.g. PD restart/recover),
	// so we ignore the keyspaceExists error.
	if err != nil && err != errs.ErrKeyspaceExists {
		return err
	}
	return manager.kgm.updateKeyspaceForGroupInTerm(term, endpoint.Basic, config[TSOKeyspaceGroupIDKey], id, opAdd)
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
	term, err := manager.CaptureBoundaryCacheTerm()
	if err != nil {
		return nil, err
	}
	return manager.createKeyspaceInTerm(term, request)
}

func (manager *Manager) createKeyspaceInTerm(term *BoundaryCacheTerm, request *CreateKeyspaceRequest) (*keyspacepb.KeyspaceMeta, error) {
	if term != nil && !term.valid() {
		return nil, errs.ErrNotLeader
	}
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
	}
	request.Config[RegionBoundType] = boundType.String()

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
	if err := manager.assignGroupAndSaveKeyspace(term, assignToMetaServiceGroup, keyspace); err != nil {
		log.Warn("[create-keyspace] failed to save keyspace before split",
			zap.Uint32("keyspace-id", keyspace.GetId()),
			zap.String("keyspace-name", keyspace.GetName()),
			zap.Error(err),
		)
		return nil, err
	}
	tracer.OnSaveKeyspaceMetaFinished()
	// Split keyspace region.
	err = manager.splitKeyspaceRegion(term, newID, manager.config.ToWaitRegionSplit(), boundType)
	if err != nil {
		err2 := manager.rollbackCreation(term, keyspace, assignToMetaServiceGroup)
		if err2 != nil {
			log.Warn("[create-keyspace] failed to remove pre-created keyspace after split failed",
				zap.Uint32("keyspace-id", keyspace.GetId()),
				zap.String("keyspace-name", keyspace.GetName()),
				zap.Error(err2),
			)
		}
		return nil, err
	}
	tracer.OnSplitRegionFinished()

	// Enable the keyspace metadata after split.
	keyspace.State = keyspacepb.KeyspaceState_ENABLED
	_, err = manager.updateKeyspaceStateByIDInTerm(term, newID, keyspacepb.KeyspaceState_ENABLED, request.CreateTime)
	if err != nil {
		log.Warn("[create-keyspace] failed to create keyspace",
			zap.Uint32("keyspace-id", keyspace.GetId()),
			zap.String("keyspace-name", keyspace.GetName()),
			zap.Error(err),
		)
		return nil, err
	}
	tracer.OnEnableKeyspaceFinished()

	// Update keyspace group.
	if err := manager.kgm.updateKeyspaceForGroupInTerm(term, userKind, config[TSOKeyspaceGroupIDKey], keyspace.GetId(), opAdd); err != nil {
		return nil, err
	}
	if assignToMetaServiceGroup {
		manager.mgm.AttachEndpoints(keyspace.GetConfig())
	}
	tracer.OnUpdateKeyspaceGroupFinished()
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
	term, err := manager.CaptureBoundaryCacheTerm()
	if err != nil {
		return nil, err
	}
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
	err = manager.store.RunInTxn(manager.ctx, func(txn kv.Txn) error {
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
	}
	request.Config[RegionBoundType] = boundType.String()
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
	if err := manager.assignGroupAndSaveKeyspace(term, assignToMetaServiceGroup, keyspace); err != nil {
		log.Warn("[keyspace] failed to save keyspace before split",
			zap.Uint32("keyspace-id", keyspace.GetId()),
			zap.String("keyspace-name", keyspace.GetName()),
			zap.Error(err),
		)
		return nil, err
	}
	// Split keyspace region.
	err = manager.splitKeyspaceRegion(term, id, manager.config.ToWaitRegionSplit(), boundType)
	if err != nil {
		err2 := manager.rollbackCreation(term, keyspace, assignToMetaServiceGroup)
		if err2 != nil {
			log.Warn("[keyspace] failed to remove pre-created keyspace after split failed",
				zap.Uint32("keyspace-id", keyspace.GetId()),
				zap.String("keyspace-name", keyspace.GetName()),
				zap.Error(err2),
			)
		}
		return nil, err
	}
	// enable the keyspace metadata after split.
	keyspace.State = keyspacepb.KeyspaceState_ENABLED
	_, err = manager.updateKeyspaceStateByIDInTerm(term, id, keyspacepb.KeyspaceState_ENABLED, request.CreateTime)
	if err != nil {
		log.Warn("[keyspace] failed to create keyspace",
			zap.Uint32("keyspace-id", keyspace.GetId()),
			zap.String("keyspace-name", keyspace.GetName()),
			zap.Error(err),
		)
		return nil, err
	}
	if err := manager.kgm.updateKeyspaceForGroupInTerm(term, userKind, config[TSOKeyspaceGroupIDKey], keyspace.GetId(), opAdd); err != nil {
		return nil, err
	}
	if assignToMetaServiceGroup {
		manager.mgm.AttachEndpoints(keyspace.GetConfig())
	}
	log.Info("[keyspace] keyspace created",
		zap.Uint32("keyspace-id", keyspace.GetId()),
		zap.String("keyspace-name", keyspace.GetName()),
		zap.Any("keyspace", keyspace),
	)
	return keyspace, nil
}

func (manager *Manager) saveNewKeyspace(term *BoundaryCacheTerm, keyspace *keyspacepb.KeyspaceMeta) (int64, error) {
	manager.metaLock.Lock(keyspace.GetId())
	defer manager.metaLock.Unlock(keyspace.GetId())

	commit, err := manager.commitKeyspaceMetadataTxn(manager.ctx, term, func(txn *keyspaceMetadataTxn) error {
		// Check both keys are absent, even if an existing key has an empty value.
		value, revision, err := kv.LoadWithRevision(txn, keypath.KeyspaceIDPath(keyspace.GetName()))
		if err != nil {
			return err
		}
		if value != "" || revision != 0 {
			return errs.ErrKeyspaceExists
		}
		value, revision, err = kv.LoadWithRevision(txn, keypath.KeyspaceMetaPath(keyspace.GetId()))
		if err != nil {
			return err
		}
		if value != "" || revision != 0 {
			return errs.ErrKeyspaceExists
		}
		if err := manager.store.SaveKeyspaceID(txn, keyspace.GetId(), keyspace.GetName()); err != nil {
			return err
		}
		return txn.save(manager.store, keyspace, 0, noRegionBound)
	})
	if err == nil && (term == nil || term.valid()) {
		// Update the keyspace name cache only after the transaction commits.
		manager.keyspaceNameLookup.Store(keyspace.GetId(), keyspace.Name)
		manager.cache.Save(keyspace.GetId(), keyspace.Name, keyspace.State)
	}
	return commit.Revision, err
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
func (manager *Manager) assignGroupAndSaveKeyspace(term *BoundaryCacheTerm, assign bool, keyspace *keyspacepb.KeyspaceMeta) error {
	if !assign {
		_, err := manager.saveNewKeyspace(term, keyspace)
		return err
	}
	manager.mgm.RLock()
	defer manager.mgm.RUnlock()
	// Re-check under the lock: the pre-lock check may be stale if a concurrent
	// PATCH deleted the last group in the meantime. In that case create the
	// keyspace without a meta-service group instead of failing the creation.
	if !manager.mgm.hasGroupsLocked() {
		_, err := manager.saveNewKeyspace(term, keyspace)
		return err
	}
	groupID, err := manager.mgm.pickGroupLocked(manager.ctx)
	if err != nil {
		if goerrors.Is(err, errNoAvailableMetaServiceGroups) {
			// Groups exist but none are enabled: create the keyspace without a
			// meta-service group assignment instead of failing the creation, the
			// same way a concurrently-emptied group set is tolerated above.
			_, err := manager.saveNewKeyspace(term, keyspace)
			return err
		}
		return err
	}
	keyspace.Config[MetaServiceGroupIDKey] = groupID
	_, err = manager.saveNewKeyspace(term, keyspace)
	if err != nil {
		// Roll back the reservation made by pickGroupLocked. This only performs
		// store operations and does not take the mgm lock, so it is safe to call
		// while still holding the read lock.
		manager.rollbackMetaServiceGroupAssignment(groupID)
	}
	return err
}

// splitKeyspaceRegion adds the compatibility label and optionally waits for the split.
func (manager *Manager) splitKeyspaceRegion(term *BoundaryCacheTerm, id uint32, waitRegionSplit bool, boundType regionBoundType) (err error) {
	failpoint.Inject("skipSplitRegion", func() {
		failpoint.Return(nil)
	})

	start := time.Now()
	keyspaceRule := buildLabelRule(id, boundType)
	ctx := manager.ctx
	var rules *labeler.RegionLabeler
	if term != nil {
		term.mu.RLock()
		rules = term.labeler
		valid := term.valid()
		term.mu.RUnlock()
		if !valid {
			return errs.ErrNotLeader
		}
		ctx = term.ctx
	} else if cl, ok := manager.cluster.(interface{ GetRegionLabeler() *labeler.RegionLabeler }); ok {
		rules = cl.GetRegionLabeler()
	}
	if rules == nil {
		return errors.New("cluster does not support region label")
	}
	failpoint.InjectCall("beforeKeyspaceLabel", id)
	err = rules.SetLabelRule(keyspaceRule)
	if err != nil {
		log.Warn("[keyspace] failed to add region label for keyspace",
			zap.Uint32("keyspace-id", id),
			zap.Error(err),
		)
		return err
	}
	defer func() {
		if err != nil {
			if err := rules.DeleteLabelRule(keyspaceRule.ID); err != nil {
				log.Warn("[keyspace] failed to delete region label for keyspace",
					zap.Uint32("keyspace-id", id), zap.Error(err))
			}
			return
		}
		log.Info("added region label for keyspace",
			zap.Uint32("keyspace-id", id),
			zap.Any("label-rule", keyspaceRule),
			zap.Duration("takes", time.Since(start)),
			zap.Stringer("key-type", boundType),
		)
	}()

	if waitRegionSplit {
		err = manager.waitKeyspaceRegionSplit(ctx, id, boundType)
		if err != nil {
			log.Warn("[keyspace] wait region split meets error",
				zap.Uint32("keyspace-id", id),
				zap.Error(err),
			)
		}
		return err
	}
	return nil
}

func (manager *Manager) rollbackCreation(term *BoundaryCacheTerm, meta *keyspacepb.KeyspaceMeta, assigned bool) error {
	return manager.runKeyspaceMetadataTxn(manager.ctx, term, func(txn *keyspaceMetadataTxn) error {
		id := meta.GetId()
		if err := manager.store.RemoveKeyspace(txn, id, meta.GetName()); err != nil {
			return err
		}
		// Rollback does not compare metadata. Its delete result determines
		// whether to publish a version, and an ambiguous result needs a token.
		txn.stageDelete(id, 0, legacyRegionBound)
		if assigned {
			return manager.mgm.updateAssignmentTxn(txn, meta.GetConfig()[MetaServiceGroupIDKey], "")
		}
		return nil
	})
}

func (manager *Manager) waitKeyspaceRegionSplit(ctx context.Context, id uint32, boundType regionBoundType) error {
	ticker := time.NewTicker(manager.config.GetCheckRegionSplitInterval())
	timer := time.NewTimer(manager.config.GetWaitRegionSplitTimeout())
	defer func() {
		ticker.Stop()
		timer.Stop()
	}()
	for {
		select {
		case <-ctx.Done():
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
			config[mutation.Key] = mutation.Value
		case OpDel:
			delete(config, mutation.Key)
		default:
			return errs.ErrIllegalOperation
		}
	}
	return nil
}

// runTxnWithMetaGroupLock excludes meta-service group deletion until the
// metadata transaction has committed.
func (manager *Manager) runTxnWithMetaGroupLock(term *BoundaryCacheTerm, f func(*keyspaceMetadataTxn) error) error {
	if manager.mgm != nil {
		manager.mgm.RLock()
		defer manager.mgm.RUnlock()
	}
	return manager.runKeyspaceMetadataTxn(manager.ctx, term, f)
}

func (manager *Manager) updateKeyspaceConfigTxn(
	name string,
	mayUpdateKeyspaceGroup bool,
	update func(meta *keyspacepb.KeyspaceMeta) error,
) (*keyspacepb.KeyspaceMeta, error) {
	term, err := manager.CaptureBoundaryCacheTerm()
	if err != nil {
		return nil, err
	}
	// Keep the lock order consistent with bulk keyspace removal, which holds the
	// membership read lock before inspecting keyspace metadata. Only updates that
	// can relocate a keyspace need to serialize with removal.
	if mayUpdateKeyspaceGroup && manager.kgm != nil {
		manager.kgm.membershipMutationLock.Lock()
		defer manager.kgm.membershipMutationLock.Unlock()
	}
	var meta *keyspacepb.KeyspaceMeta
	oldConfig := make(map[string]string)
	err = manager.runTxnWithMetaGroupLock(term, func(txn *keyspaceMetadataTxn) error {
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
		// Load keyspace by id.
		var revision int64
		meta, revision, err = txn.load(manager.store, id)
		if err != nil {
			return err
		}
		if meta == nil {
			return errs.ErrKeyspaceNotFound
		}
		before := boundaryMode(meta)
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
		// Validate and stage the meta-service reassignment before committing
		// any TSO membership move.
		oldMetaServiceGroup := oldConfig[MetaServiceGroupIDKey]
		newMetaServiceGroup := newConfig[MetaServiceGroupIDKey]
		if manager.mgm != nil && oldMetaServiceGroup != newMetaServiceGroup {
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
			if err := manager.kgm.updateKeyspaceGroupWithMembershipLockHeld(term, oldID, newID, oldUserKind, newUserKind, meta.GetId()); err != nil {
				return err
			}
		}
		if err := txn.save(manager.store, meta, revision, before); err != nil {
			if needUpdate && manager.kgm != nil {
				if err := manager.kgm.updateKeyspaceGroupWithMembershipLockHeld(term, newID, oldID, newUserKind, oldUserKind, meta.GetId()); err != nil {
					log.Error("failed to revert keyspace group", zap.Error(err))
				}
			}
			return err
		}
		return nil
	})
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
	term, err := manager.CaptureBoundaryCacheTerm()
	if err != nil {
		return nil, err
	}
	if isProtectedKeyspaceName(name) {
		err := newModifyProtectedKeyspaceError()
		log.Warn("[keyspace] failed to update keyspace config", errs.ZapError(err))
		return nil, err
	}
	return manager.commitKeyspaceState(term, newState, now, func(txn kv.Txn) (uint32, error) {
		loaded, id, err := manager.store.LoadKeyspaceID(txn, name)
		if err != nil {
			return 0, err
		}
		if !loaded {
			return 0, errs.ErrKeyspaceNotFound
		}
		return id, nil
	})
}

// RemoveKeyspace removes the keyspace specified by id if it's in proper state and not protected.
func (manager *Manager) RemoveKeyspace(id uint32) error {
	term, err := manager.CaptureBoundaryCacheTerm()
	if err != nil {
		return err
	}
	err = manager.runKeyspaceMetadataTxn(manager.ctx, term, func(txn *keyspaceMetadataTxn) error {
		groupID, _, _, err := manager.removeKeyspaceMetadataIfEligible(txn, id, false, nil)
		if err != nil {
			return err
		}
		if manager.mgm != nil && groupID != "" {
			return manager.mgm.decrementAssignmentTxn(txn, groupID, 1)
		}
		return nil
	})
	if err != nil {
		return err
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

// tryRemoveKeyspaceMetadata removes id only when it is currently archived or
// tombstoned and canRemove accepts its meta-service group. Missing, protected,
// and non-removable keyspaces are skipped to preserve the bulk-removal API
// semantics. deferred reports that an eligible keyspace should be retried in
// the next transaction.
func (manager *Manager) tryRemoveKeyspaceMetadata(
	txn *keyspaceMetadataTxn,
	id uint32,
	canRemove func(metaServiceGroupID string) bool,
) (metaServiceGroupID string, removed, deferred bool, err error) {
	return manager.removeKeyspaceMetadataIfEligible(txn, id, true, canRemove)
}

func (manager *Manager) removeKeyspaceMetadataIfEligible(
	txn *keyspaceMetadataTxn,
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
	meta, revision, err := txn.load(manager.store, id)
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
	txn.stageDelete(id, revision, boundaryMode(meta))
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
	term, err := manager.CaptureBoundaryCacheTerm()
	if err != nil {
		return nil, err
	}
	return manager.updateKeyspaceStateByIDInTerm(term, id, newState, now)
}

func (manager *Manager) updateKeyspaceStateByIDInTerm(
	term *BoundaryCacheTerm, id uint32, newState keyspacepb.KeyspaceState, now int64,
) (*keyspacepb.KeyspaceMeta, error) {
	if isProtectedKeyspaceID(id) {
		err := newModifyProtectedKeyspaceError()
		log.Warn("[keyspace] failed to update keyspace config", errs.ZapError(err))
		return nil, err
	}
	return manager.commitKeyspaceState(term, newState, now, func(kv.Txn) (uint32, error) { return id, nil })
}

func (manager *Manager) commitKeyspaceState(
	term *BoundaryCacheTerm, newState keyspacepb.KeyspaceState, now int64,
	findID func(kv.Txn) (uint32, error),
) (*keyspacepb.KeyspaceMeta, error) {
	var meta *keyspacepb.KeyspaceMeta
	var revision int64
	var unlock func()
	defer func() {
		if unlock != nil {
			unlock()
		}
	}()
	commit, err := manager.commitKeyspaceMetadataTxn(manager.ctx, term, func(txn *keyspaceMetadataTxn) error {
		id, err := findID(txn)
		if err != nil {
			return err
		}
		manager.metaLock.Lock(id)
		unlock = func() { manager.metaLock.Unlock(id) }
		meta, revision, err = txn.load(manager.store, id)
		if err != nil {
			return err
		}
		if meta == nil {
			return errs.ErrKeyspaceNotFound
		}
		before := boundaryMode(meta)
		if err = manager.transformKeyspaceState(txn, meta, newState, now); err != nil {
			return err
		}
		return txn.save(manager.store, meta, revision, before)
	})
	publish := term == nil || term.valid()
	if commit.MayHaveCommitted {
		// Until the compared revision changes, an ambiguous write could still
		// commit after a lookup. Do not let that lookup cache the old state.
		manager.keyspaceStateLookup.Store(meta.GetId(), unconfirmedKeyspaceState{leaseID: term.leadership.LeaseID(), revision: revision})
	} else if err == nil && !publish {
		// The shared state cache survives leadership changes. Drop the old
		// entry while holding metaLock, so the next lookup reads durable state.
		manager.keyspaceStateLookup.Delete(meta.GetId())
	}
	if err != nil {
		log.Warn("[keyspace] failed to update keyspace config",
			zap.Uint32("keyspace-id", meta.GetId()),
			zap.String("name", meta.GetName()),
			zap.Error(err),
		)
		return nil, err
	}
	if publish {
		manager.keyspaceStateLookup.Store(meta.GetId(), meta.GetState())
		manager.cache.Save(meta.GetId(), meta.GetName(), meta.GetState())
	}
	unlock()
	unlock = nil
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

// transformKeyspaceState transforms the keyspace state to the target state and record the update time.
func (manager *Manager) transformKeyspaceState(txn kv.Txn, meta *keyspacepb.KeyspaceMeta, newState keyspacepb.KeyspaceState, now int64) error {
	// If already in the target state, do nothing and return. A TOMBSTONE keyspace
	// still carrying a meta-service group binding (e.g. one tombstoned before this
	// cleanup existed) is repaired here by re-applying the TOMBSTONE update; the
	// unassignment is idempotent, so it is a no-op once the binding is cleared.
	if meta.GetState() == newState {
		if newState == keyspacepb.KeyspaceState_TOMBSTONE {
			return manager.unassignKeyspaceFromMetaServiceGroup(txn, meta)
		}
		return nil
	}
	// Consult state transition table to check if the operation is legal.
	if !slices.Contains(stateTransitionTable[meta.GetState()], newState) {
		return errors.Errorf("cannot change keyspace state from %s to %s", meta.GetState().String(), newState.String())
	}
	if newState == keyspacepb.KeyspaceState_TOMBSTONE {
		if err := manager.unassignKeyspaceFromMetaServiceGroup(txn, meta); err != nil {
			return err
		}
	}
	// If the operation is legal, update keyspace state and change time.
	meta.State = newState
	meta.StateChangedAt = now
	return nil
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
	state, _ := manager.keyspaceStateLookup.Load(id)
	if cached, ok := state.(keyspacepb.KeyspaceState); ok {
		return cached, nil
	}
	// Serialize cache fills with state transactions and invalidations. Load
	// only the metadata; attaching endpoints takes the meta-service group lock.
	manager.metaLock.Lock(id)
	defer manager.metaLock.Unlock(id)
	state, _ = manager.keyspaceStateLookup.Load(id)
	switch cached := state.(type) {
	case keyspacepb.KeyspaceState:
		return cached, nil
	case unconfirmedKeyspaceState:
		term := manager.boundaryTerm.Load()
		meta, revision, err := manager.store.LoadKeyspaceMetaWithRevision(manager.ctx, id)
		if err != nil {
			return keyspacepb.KeyspaceState_DISABLED, err
		}
		if meta == nil {
			return keyspacepb.KeyspaceState_DISABLED, errs.ErrKeyspaceNotFound
		}
		// A newer revision or a different leader lease permanently fences
		// the old state transaction. Only then can this value be cached.
		if revision > cached.revision || (term != nil && term.leadership.LeaseID() != cached.leaseID) {
			manager.keyspaceStateLookup.Store(id, meta.GetState())
			manager.cache.Save(id, meta.GetName(), meta.GetState())
		}
		return meta.GetState(), nil
	}
	var meta *keyspacepb.KeyspaceMeta
	err := manager.store.RunInTxn(manager.ctx, func(txn kv.Txn) error {
		var err error
		meta, err = manager.store.LoadKeyspaceMeta(txn, id)
		if err == nil && meta == nil {
			return errs.ErrKeyspaceNotFound
		}
		return err
	})
	// Only check wether the keyspace meta is nil, ensure the returned state is as latest as possible.
	if meta == nil {
		return keyspacepb.KeyspaceState_DISABLED, err
	}
	loadedState := meta.GetState()
	manager.keyspaceStateLookup.Store(id, loadedState)
	manager.cache.Save(meta.GetId(), meta.GetName(), loadedState)
	return loadedState, nil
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
	term, err := manager.CaptureBoundaryCacheTerm()
	if err != nil {
		return err
	}
	// Each write compares metadata's mod revision. Leave room for the group
	// comparison and one group write as well as all leadership conditions.
	const batchSize = etcdutil.MaxEtcdTxnOps - 1 - keyspaceMetadataTxnComparisons
	if startKeyspaceID > manager.nextPatrolStartID {
		manager.nextPatrolStartID = startKeyspaceID
	}
	if endKeyspaceID != 0 && endKeyspaceID < manager.nextPatrolStartID {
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
		currentStartID = manager.nextPatrolStartID
		// The next start ID of the patrol, used for the next patrol.
		nextStartID  = currentStartID
		moreToPatrol = true
	)
	defer func() {
		log.Debug("[keyspace] patrol keyspace assignment finished",
			zap.Duration("cost", time.Since(start)),
			zap.Uint64("patrolled-keyspace-count", patrolledKeyspaceCount),
			zap.Uint64("assigned-keyspace-count", assignedKeyspaceCount),
			zap.Int("batch-size", batchSize),
			zap.Uint32("start-keyspace-id", startKeyspaceID),
			zap.Uint32("end-keyspace-id", endKeyspaceID),
			zap.Uint32("current-start-id", currentStartID),
			zap.Uint32("next-start-id", nextStartID),
		)
	}()
	for moreToPatrol {
		var defaultKeyspaceGroup *endpoint.KeyspaceGroup
		err = manager.runKeyspaceMetadataTxn(manager.ctx, term, func(txn *keyspaceMetadataTxn) error {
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
			keyspaces, err := manager.loadPatrolKeyspaces(txn, manager.nextPatrolStartID, batchSize)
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
			moreToPatrol = keyspaceNum == batchSize
			var (
				assigned            = false
				keyspaceIDsToUnlock = make([]uint32, 0, keyspaceNum)
			)
			defer func() {
				for _, id := range keyspaceIDsToUnlock {
					manager.metaLock.Unlock(id)
				}
			}()
			for _, entry := range keyspaces {
				ks := entry.KeyspaceMeta
				if ks == nil {
					continue
				}
				if endKeyspaceID != 0 && ks.GetId() > endKeyspaceID {
					moreToPatrol = false
					break
				}
				patrolledKeyspaceCount++
				manager.metaLock.Lock(ks.GetId())
				if ks.Config == nil {
					ks.Config = make(map[string]string, 1)
				} else if _, ok := ks.Config[TSOKeyspaceGroupIDKey]; ok {
					// If the keyspace already has a group ID, skip it.
					manager.metaLock.Unlock(ks.GetId())
					continue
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
				if entry.revision > 0 {
					path := keypath.KeyspaceMetaPath(ks.GetId())
					txn.Txn.(kv.VersionedRangeTxn).AddComparisons(clientv3.Compare(clientv3.ModRevision(path), "=", entry.revision))
				}
				err = txn.save(manager.store, ks, entry.revision, boundaryMode(ks))
				if err != nil {
					log.Error("[keyspace] failed to save keyspace meta during patrol",
						zap.Int("batch-size", batchSize),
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
						zap.Int("batch-size", batchSize),
						zap.Uint32("start-keyspace-id", startKeyspaceID),
						zap.Uint32("end-keyspace-id", endKeyspaceID),
						zap.Uint32("current-start-id", currentStartID),
						zap.Uint32("next-start-id", nextStartID), zap.Error(err))
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		manager.kgm.Lock()
		manager.kgm.putKeyspaceGroupToCacheLocked(defaultKeyspaceGroup)
		manager.kgm.Unlock()
		// If all keyspaces in the current batch are assigned, update the next start ID.
		manager.nextPatrolStartID = nextStartID
	}
	return nil
}

type patrolKeyspace struct {
	*keyspacepb.KeyspaceMeta
	revision int64
}

func (manager *Manager) loadPatrolKeyspaces(txn *keyspaceMetadataTxn, start uint32, limit int) ([]patrolKeyspace, error) {
	versioned, ok := txn.Txn.(kv.VersionedRangeTxn)
	if !ok {
		if txn.tracked {
			return nil, errors.New("keyspace storage does not support versioned range reads")
		}
		metas, err := manager.store.LoadRangeKeyspace(txn, start, limit)
		var keyspaces []patrolKeyspace
		for _, meta := range metas {
			keyspaces = append(keyspaces, patrolKeyspace{KeyspaceMeta: meta})
		}
		return keyspaces, err
	}
	prefix := keypath.KeyspaceMetaPrefix()
	pairs, err := versioned.LoadRangeWithRevision(keypath.KeyspaceMetaPath(start), clientv3.GetPrefixRangeEnd(prefix), limit)
	if err != nil {
		return nil, err
	}
	keyspaces := make([]patrolKeyspace, 0, len(pairs))
	for _, pair := range pairs {
		id, err := ParseBoundaryMetaID(pair.Key, prefix)
		if err != nil {
			return nil, err
		}
		if pair.Key != keypath.KeyspaceMetaPath(id) {
			return nil, errors.Errorf("noncanonical keyspace metadata path %q", pair.Key)
		}
		meta, err := DecodeBoundaryMeta(pair.Value, id)
		if err != nil {
			return nil, err
		}
		keyspaces = append(keyspaces, patrolKeyspace{KeyspaceMeta: meta, revision: pair.ModRevision})
	}
	return keyspaces, nil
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
