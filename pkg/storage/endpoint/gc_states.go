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

package endpoint

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/pingcap/errors"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

// This file contains the definition of GCStateProvider. It provides methods for reading and writing GC states,
// which controls how TiKV's GC for MVCC data should work.
// Note that this file is only the storage layer of the GC related metadata and doesn't do anything else such as
// performing calculations or ensuring invariants among properties in GC states. This means that this module is NOT
// designed for arbitrary use, but restricted for upper layers of GC state management module (the gc.GCStateManager)
// only.
//
// For concepts and terms involved in this file, please see pkg/gc/gc_state_manager.go for detailed explanation.

// ServiceSafePoint is the service safe point for a specific service.
// NOTE:
//   - This type is exported by HTTP API. Please pay more attention when modifying it.
//   - This type is in sync with `client/http/types.go`.
//   - ServiceSafePoint is also directly used for storing GC barriers in order to make GC barriers in new versions
//     backward-compatible with service safe points in old versions.
//   - The concept "service safe point" is planned to be deprecated once GC barriers are ready to use.
type ServiceSafePoint struct {
	ServiceID string
	ExpiredAt int64
	SafePoint uint64

	// Note than when marshalled into JSON, omitting KeyspaceID stands for the NullKeyspace (0xffffffff),
	// rather than KeyspaceID = 0 which is the ID of the default keyspace.
	// Special marshalling / unmarshalling methods are given for handling this field in a non-default way.
	//
	// The purpose is to make the code (for keyspace-level GC and unified GC) unified while keeping the
	// data format compatible with the old versions. In old versions, the unified GC (or synonymously the GC
	// of the NullKeyspace, represented by KeyspaceID=0xffffffff) saves service safe points without the
	// KeyspaceID field; but for GC API V2 (which is going to be deprecated), it attaches the KeyspaceID which
	// is possibly zero (representing the default keyspace).
	//
	// Avoid creating and using a new ServiceSafePoint outside this package. When you must do so, assign
	// constant.NullKeyspaceID to the KeyspaceID field as the default, instead of leaving it zero.
	KeyspaceID uint32
}

// MarshalJSON customizes marshalling of ServiceSafePoint and handles `KeyspaceID` field specially.
func (s *ServiceSafePoint) MarshalJSON() ([]byte, error) {
	if s.KeyspaceID == constant.NullKeyspaceID {
		return json.Marshal(struct {
			ServiceID string `json:"service_id"`
			ExpiredAt int64  `json:"expired_at"`
			SafePoint uint64 `json:"safe_point"`
		}{
			ServiceID: s.ServiceID,
			ExpiredAt: s.ExpiredAt,
			SafePoint: s.SafePoint,
		})
	}
	return json.Marshal(struct {
		ServiceID  string `json:"service_id"`
		ExpiredAt  int64  `json:"expired_at"`
		SafePoint  uint64 `json:"safe_point"`
		KeyspaceID uint32 `json:"keyspace_id"`
	}{
		ServiceID:  s.ServiceID,
		ExpiredAt:  s.ExpiredAt,
		SafePoint:  s.SafePoint,
		KeyspaceID: s.KeyspaceID,
	})
}

// UnmarshalJSON customizes unmarshalling of ServiceSafePoint and handles `KeyspaceID` field specially.
func (s *ServiceSafePoint) UnmarshalJSON(data []byte) error {
	var repr struct {
		ServiceID  string  `json:"service_id"`
		ExpiredAt  int64   `json:"expired_at"`
		SafePoint  uint64  `json:"safe_point"`
		KeyspaceID *uint32 `json:"keyspace_id"`
	}
	if err := json.Unmarshal(data, &repr); err != nil {
		return errs.ErrJSONUnmarshal.Wrap(err).GenWithStackByArgs()
	}
	s.ServiceID = repr.ServiceID
	s.ExpiredAt = repr.ExpiredAt
	s.SafePoint = repr.SafePoint
	if repr.KeyspaceID != nil {
		s.KeyspaceID = *repr.KeyspaceID
	} else {
		s.KeyspaceID = constant.NullKeyspaceID
	}
	return nil
}

var (
	_ json.Marshaler   = (*ServiceSafePoint)(nil)
	_ json.Unmarshaler = (*ServiceSafePoint)(nil)
)

// GlobalGCBarrier represents a global GC barrier.
// It looks like a GCBarrier now but the struct might change with the code evolve.
// A more important reason is to distinguish from GC barrier by the type system,
// avoiding potential misuse between them in code.
type GlobalGCBarrier struct {
	BarrierID      string                `json:"barrier_id"`
	BarrierTS      uint64                `json:"barrier_ts"`
	ExpirationTime typeutil.TimeOptional `json:"expiration_time"`
}

// NewGlobalGCBarrier creates a new GlobalGCBarrier. The given expirationTime will be rounded up to the next second if it's
// not in integral seconds.
// Passing nil to `expirationTime` means the barrier never expires.
func NewGlobalGCBarrier(barrierID string, barrierTS uint64, expirationTime *time.Time) *GlobalGCBarrier {
	// Round up the expirationTime.
	if expirationTime != nil {
		rounded := expirationTime.Add(time.Second - time.Nanosecond).Truncate(time.Second)
		*expirationTime = rounded
	}
	return &GlobalGCBarrier{
		BarrierID:      barrierID,
		BarrierTS:      barrierTS,
		ExpirationTime: typeutil.TimeOptional{Time: expirationTime},
	}
}

// IsExpired checks whether the GlobalGCBarrier is expired at the given time.
func (b *GlobalGCBarrier) IsExpired(now time.Time) bool {
	return b.ExpirationTime.Time != nil && now.After(*b.ExpirationTime.Time)
}

// String implements fmt.Stringer.
func (b *GlobalGCBarrier) String() string {
	expirationTime := "<nil>"
	if b.ExpirationTime.Time != nil {
		expirationTime = b.ExpirationTime.Time.String()
	}
	return fmt.Sprintf("GlobalGCBarrier { BarrierID: %+q, BarrierTS: %d, ExpirationTime: %+q }",
		b.BarrierID, b.BarrierTS, expirationTime)
}

// GCBarrier represents a GC barrier that's used to block GC from advancing to keep snapshots not earlier than the
// barrier to be safe to read. The concept *GC barrier* is replacing the *service safe points*, but it reuses the
// same physical persistent data as the service safe points for backward compatibility.
type GCBarrier struct {
	BarrierID string
	BarrierTS uint64
	// Nil means never expiring.
	ExpirationTime *time.Time
}

// NewGCBarrier creates a new GCBarrier. The given expirationTime will be rounded up to the next second if it's
// not in integral seconds.
// Passing nil to `expirationTime` means the barrier never expires.
func NewGCBarrier(barrierID string, barrierTS uint64, expirationTime *time.Time) *GCBarrier {
	// Round up the expirationTime.
	if expirationTime != nil {
		rounded := expirationTime.Add(time.Second - time.Nanosecond).Truncate(time.Second)
		*expirationTime = rounded
	}
	return &GCBarrier{
		BarrierID:      barrierID,
		BarrierTS:      barrierTS,
		ExpirationTime: expirationTime,
	}
}

// gcBarrierFromServiceSafePoint returns the GCBarrier that's synonymous to the given service safe point.
func gcBarrierFromServiceSafePoint(s *ServiceSafePoint) *GCBarrier {
	if s == nil {
		return nil
	}

	res := &GCBarrier{
		BarrierID:      s.ServiceID,
		BarrierTS:      s.SafePoint,
		ExpirationTime: nil,
	}
	if s.ExpiredAt < math.MaxInt64 && s.ExpiredAt > 0 {
		expirationTime := new(time.Time)
		*expirationTime = time.Unix(s.ExpiredAt, 0)
		res.ExpirationTime = expirationTime
	}
	return res
}

// ToServiceSafePoint converts the GCBarrier to a synonymous ServiceSafePoint for storing physically.
// This method should never be used unless handling the physical data, which needs to be compatible with service safe
// points.
// This method is public only for keeping some old HTTP API compatible.
func (b *GCBarrier) ToServiceSafePoint(keyspaceID uint32) *ServiceSafePoint {
	res := &ServiceSafePoint{
		ServiceID:  b.BarrierID,
		ExpiredAt:  math.MaxInt64,
		SafePoint:  b.BarrierTS,
		KeyspaceID: keyspaceID,
	}
	if b.ExpirationTime != nil {
		res.ExpiredAt = b.ExpirationTime.Unix()
	}
	return res
}

// IsExpired checks whether the GCBarrier is expired at the given time.
func (b *GCBarrier) IsExpired(now time.Time) bool {
	return b.ExpirationTime != nil && now.After(*b.ExpirationTime)
}

// String implements fmt.Stringer.
func (b *GCBarrier) String() string {
	expirationTime := "<nil>"
	if b.ExpirationTime != nil {
		expirationTime = b.ExpirationTime.String()
	}
	return fmt.Sprintf("GCBarrier { BarrierID: %+q, BarrierTS: %d, ExpirationTime: %+q }",
		b.BarrierID, b.BarrierTS, expirationTime)
}

// GCStateStorage is the interface for providing the ability to store and retrieve GC state data.
// The GC state data is not available to access via the GCStateStorage interface; instead, it should be
// accessed by the GCStateProvider indirectly, which can be retrieved by calling GetGCStateProvider.
type GCStateStorage interface {
	// GetGCStateProvider returns an GCStateProvider for reading and writing GC state data.
	GetGCStateProvider() GCStateProvider
}

// GetGCStateProvider returns an GCStateProvider for reading and writing GC state data.
// GCStateProvider provides direct read/write to GC related metadata without maintaining the consistency or invariants.
// It's only designed for internal use of GC. Avoid using it for other purposes.
func (se *StorageEndpoint) GetGCStateProvider() GCStateProvider {
	return newGCStateProvider(se)
}

// GCStateProvider is a stateless wrapper over StorageEndpoint that provides methods for reading/writing GC states.
// It can be dangerous to misuse GC related operations. As an explicit wrapper, it hides the GC related methods away
// from the StorageEndpoint type and the Storage interface, making it less likely to be misused unintentionally when
// the Storage or StorageEndpoint is used in other context.
type GCStateProvider struct {
	storage *StorageEndpoint
}

// newGCStateProvider creates a new GCStateProvider.
func newGCStateProvider(storage *StorageEndpoint) GCStateProvider {
	return GCStateProvider{storage: storage}
}

// GCStateWriteBatch is the batch of write operations within a GCStateTransaction, which can be started by calling
// GCStateProvider.RunInGCStateTransaction.
type GCStateWriteBatch struct {
	ops        []kv.RawTxnOp
	conditions []kv.RawTxnCondition
}

// LoadGCSafePoint loads current GC safe point of the given keyspaceID from storage.
func (p GCStateProvider) LoadGCSafePoint(keyspaceID uint32) (uint64, error) {
	if keyspaceID == constant.NullKeyspaceID {
		return p.loadGCSafePointForUnifiedGC()
	}
	return p.loadGCSafePointForKeyspaceLevelGC(keyspaceID)
}

// loadGCSafePointForUnifiedGC loads the GC safe point of the unified GC.
func (p GCStateProvider) loadGCSafePointForUnifiedGC() (uint64, error) {
	value, err := p.storage.Load(keypath.GCSafePointPath(constant.NullKeyspaceID))
	if err != nil {
		return 0, err
	}
	return decodeUnifiedGCSafePoint(value)
}

func decodeUnifiedGCSafePoint(value string) (uint64, error) {
	if value == "" {
		return 0, nil
	}
	gcSafePoint, err := strconv.ParseUint(value, 16, 64)
	if err != nil {
		return 0, errs.ErrStrconvParseUint.Wrap(err).GenWithStackByArgs()
	}
	return gcSafePoint, nil
}

// keyspaceGCSafePoint is the data structure in which we should persist GC safe points for keyspace-level GC.
// The `KeyspaceID` field is redundant, but it's currently included in the data format of the "GC API V2" (which
// we will deprecate), so it's kept for providing backward compatibility for the data already written by the GC API
// V2.
type keyspaceGCSafePoint struct {
	KeyspaceID uint32 `json:"keyspace_id"`
	SafePoint  uint64 `json:"safe_point"`
}

// loadGCSafePointForKeyspaceLevelGC loads the GC safe point of keyspace-level GC of a specific keyspace from storage.
func (p GCStateProvider) loadGCSafePointForKeyspaceLevelGC(keyspaceID uint32) (uint64, error) {
	key := keypath.GCSafePointPath(keyspaceID)
	value, err := p.storage.Load(key)
	if err != nil {
		return 0, err
	}
	return decodeKeyspaceGCSafePoint(value)
}

func decodeKeyspaceGCSafePoint(value string) (uint64, error) {
	// GC safe point has not been set for the given keyspace
	if value == "" {
		return 0, nil
	}

	gcSafePoint := &keyspaceGCSafePoint{}
	if err := json.Unmarshal([]byte(value), gcSafePoint); err != nil {
		return 0, errs.ErrJSONUnmarshal.Wrap(err).GenWithStackByCause()
	}
	return gcSafePoint.SafePoint, nil
}

// LoadTxnSafePoint loads the current transaction safe point of the given keyspaceID from storage.
func (p GCStateProvider) LoadTxnSafePoint(keyspaceID uint32) (uint64, error) {
	key := keypath.TxnSafePointPath(keyspaceID)
	value, err := p.storage.Load(key)
	if err != nil {
		return 0, err
	}
	return decodeTxnSafePoint(value)
}

// LoadTxnSafePointRevision loads the modification revision of the scope's txn safe point in a linearizable read.
// A missing txn safe point has revision zero.
func (p GCStateProvider) LoadTxnSafePointRevision(ctx context.Context, keyspaceID uint32) (int64, error) {
	_, revision, err := p.storage.loadValueWithRevision(ctx, keypath.TxnSafePointPath(keyspaceID))
	return revision, err
}

func decodeTxnSafePoint(value string) (uint64, error) {
	if value == "" {
		return 0, nil
	}
	txnSafePoint, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, errs.ErrStrconvParseUint.Wrap(err).GenWithStackByArgs()
	}
	return txnSafePoint, err
}

// LoadGCBarrier loads the GCBarrier of the given barrierID from storage.
func (p GCStateProvider) LoadGCBarrier(keyspaceID uint32, barrierID string) (*GCBarrier, error) {
	key := keypath.GCBarrierPath(keyspaceID, barrierID)
	// GCBarrier is stored in ServiceSafePoint format for compatibility.
	serviceSafePoint, err := loadJSON[*ServiceSafePoint](p.storage, key)
	if err != nil {
		return nil, err
	}
	return gcBarrierFromServiceSafePoint(serviceSafePoint), nil
}

// LoadAllGCBarriers loads all GC barriers of the given keyspace.
// Note that reserved barrier IDs (e.g., "gc_worker") are not filtered out here.
func (p GCStateProvider) LoadAllGCBarriers(keyspaceID uint32) ([]*GCBarrier, error) {
	prefix := keypath.GCBarrierPrefix(keyspaceID)
	// TODO: Limit the count for each call.
	_, serviceSafePoints, err := loadJSONByPrefix[*ServiceSafePoint](p.storage, prefix, 0)
	if err != nil {
		return nil, err
	}
	if len(serviceSafePoints) == 0 {
		return nil, nil
	}
	barriers := make([]*GCBarrier, 0, len(serviceSafePoints))
	for _, serviceSafePoint := range serviceSafePoints {
		barriers = append(barriers, gcBarrierFromServiceSafePoint(serviceSafePoint))
	}
	return barriers, nil
}

// LoadGlobalGCBarrier loads the GCBarrier of the given barrierID from storage.
func (p GCStateProvider) LoadGlobalGCBarrier(barrierID string) (*GlobalGCBarrier, error) {
	key := keypath.GlobalGCBarrierPath(barrierID)
	barrier, err := loadJSON[*GlobalGCBarrier](p.storage, key)
	if err != nil {
		return nil, errors.Trace(err)
	}
	return barrier, nil
}

// LoadAllGlobalGCBarriers loads all global GC barriers.
func (p GCStateProvider) LoadAllGlobalGCBarriers() ([]*GlobalGCBarrier, error) {
	prefix := keypath.GlobalGCBarrierPrefix()
	return p.loadAllGlobalGCBarriersImpl(prefix)
}

// MigrateNativeBRBarrier moves Starter's legacy backup protection before the new leader serves GC requests.
func (p GCStateProvider) MigrateNativeBRBarrier(ctx context.Context, client *clientv3.Client) error {
	const id = keypath.NativeBRServiceSafePointID
	source := keypath.ServiceGCSafePointPath(id)
	value, revision, err := p.storage.loadValueWithRevision(ctx, source)
	if err != nil || revision == 0 {
		return err
	}
	// The first native GC write creates the GC revision key. Later writes to the
	// legacy path belong to the scoped barrier API, which uses the same encoding.
	resp, err := etcdutil.EtcdKVGetWithContext(ctx, client, keypath.GCStateRevisionPath())
	if err != nil {
		return err
	}
	if len(resp.Kvs) != 0 && revision >= resp.Kvs[0].CreateRevision {
		return nil
	}
	var legacy ServiceSafePoint
	if err := json.Unmarshal([]byte(value), &legacy); err != nil {
		return errs.ErrJSONUnmarshal.Wrap(err).GenWithStackByArgs()
	}
	if legacy.ServiceID != id || legacy.KeyspaceID != constant.NullKeyspaceID {
		return errors.Errorf("invalid legacy native_br service safe point at %s", source)
	}
	return p.RunInGCStateTransaction(func(wb *GCStateWriteBatch) error {
		// Legacy writes do not update the GC revision.
		wb.conditions = append(wb.conditions, kv.RawTxnCondition{
			Key: source, CmpType: kv.RawTxnCmpModRevisionEqual, ModRevision: revision,
		})
		if err := wb.DeleteGCBarrier(constant.NullKeyspaceID, id); err != nil {
			return err
		}
		barrier := gcBarrierFromServiceSafePoint(&legacy)
		if legacy.ExpiredAt <= 0 || barrier.IsExpired(time.Now()) {
			return nil
		}
		existing, err := p.LoadGlobalGCBarrier(id)
		if err != nil || existing != nil {
			return err
		}
		return wb.SetGlobalGCBarrier(NewGlobalGCBarrier(id, barrier.BarrierTS, barrier.ExpirationTime))
	})
}

func (p GCStateProvider) loadAllGlobalGCBarriersImpl(prefix string) ([]*GlobalGCBarrier, error) {
	// TODO: Limit the count for each call.
	_, barriers, err := loadJSONByPrefix[*GlobalGCBarrier](p.storage, prefix, 0)
	if err != nil {
		return nil, err
	}
	return barriers, err
}

// CompatibleLoadTiDBMinStartTS loads the minStartTS reported to etcd directly by TiDB.
func (p GCStateProvider) CompatibleLoadTiDBMinStartTS(keyspaceID uint32) (string, uint64, error) {
	prefix := keypath.CompatibleTiDBMinStartTSPrefix(keyspaceID)
	prefixEnd := clientv3.GetPrefixRangeEnd(prefix)

	// TODO: Limit the count for each call.
	keys, values, err := p.storage.LoadRange(prefix, prefixEnd, 0)
	if err != nil {
		return "", 0, err
	}

	if len(keys) == 0 {
		return "", 0, nil
	}

	var minKey string
	var minMinStartTS uint64

	for i, valueStr := range values {
		minStartTS, err := strconv.ParseUint(valueStr, 10, 64)
		if err != nil {
			return "", 0, errs.ErrStrconvParseUint.Wrap(err).GenWithStackByArgs()
		}
		if len(minKey) == 0 || minStartTS < minMinStartTS {
			minMinStartTS = minStartTS
			minKey = keys[i]
		}
	}

	// Remove prefix from the key and only keep the identifier written by TiDB.
	if len(minKey) < len(prefix) || minKey[:len(prefix)] != prefix {
		// This is expected to be unreachable.
		return "", 0, errors.Errorf("unexpected internal error: loading TiDB min start ts but got mismatching key prefix, expected prefix: %s, got key: %s", prefix, minKey)
	}
	minKey = minKey[len(prefix):]
	return minKey, minMinStartTS, nil
}

// RunInGCStateTransaction runs a transaction for updating GC states or read a batch of GC states.
// The atomicity is guaranteed by a "revision" key. Any non-empty write caused by the transaction will increase the
// revision.
// In the transaction, reads can be performed on the GCStateProvider as usual, while writes should only be performed
// through the GCStateWriteBatch.
func (p GCStateProvider) RunInGCStateTransaction(f func(wb *GCStateWriteBatch) error) error {
	return runInGCStateTransaction(p.storage.Load, p.storage.createRawTxn, f)
}

// RunInGCStateTransactionWithContext binds the revision read and commit to ctx.
// Callers must also pass ctx to any storage reads performed by f.
func (p GCStateProvider) RunInGCStateTransactionWithContext(ctx context.Context, f func(wb *GCStateWriteBatch) error) error {
	loadRevision := func(key string) (string, error) {
		value, _, err := p.storage.loadValueWithRevision(ctx, key)
		return value, err
	}
	createTxn := func() (kv.RawTxn, error) { return p.storage.createRawTxnWithContext(ctx) }
	err := runInGCStateTransaction(loadRevision, createTxn, f)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return err
}

func runInGCStateTransaction(
	loadRevision func(string) (string, error),
	createTxn func() (kv.RawTxn, error),
	f func(*GCStateWriteBatch) error,
) error {
	revisionKey := keypath.GCStateRevisionPath()
	currentRevision, err := loadRevision(revisionKey)
	if err != nil {
		return errors.AddStack(err)
	}
	condition := kv.RawTxnCondition{
		Key:     revisionKey,
		CmpType: kv.RawTxnCmpNotExists,
	}
	var currentRevisionValue uint64
	if currentRevision != "" {
		condition.CmpType = kv.RawTxnCmpEqual
		condition.Value = currentRevision
		currentRevisionValue, err = strconv.ParseUint(currentRevision, 10, 64)
	}

	if err != nil {
		return errors.AddStack(err)
	}
	nextRevision := strconv.FormatUint(currentRevisionValue+1, 10)

	wb := GCStateWriteBatch{}
	err = f(&wb)
	if err != nil {
		return errors.AddStack(err)
	}

	ops := wb.ops

	// No need to increase the revision if there's no write (so that it acts like an RLock and concurrent reads won't
	// conflict with each other).
	if len(ops) > 0 {
		ops = append(ops, kv.RawTxnOp{
			Key:    revisionKey,
			OpType: kv.RawTxnOpPut,
			Value:  nextRevision,
		})
	} else {
		// etcd treats a Compare-only transaction as serializable and may check
		// the revision on a stale follower. A non-serializable Get makes etcd
		// linearize the whole transaction before evaluating the comparison,
		// including when it takes the empty Else branch. It does not write or
		// advance the revision; its response is counted along with the ops below.
		ops = append(ops, kv.RawTxnOp{
			Key:    revisionKey,
			OpType: kv.RawTxnOpGet,
		})
	}

	txn, err := createTxn()
	if err != nil {
		return errors.AddStack(err)
	}
	conditions := append(wb.conditions, condition)
	result, err := txn.If(conditions...).Then(ops...).Commit()
	if err != nil {
		return errs.ErrEtcdTxnInternal.Wrap(err).GenWithStackByArgs()
	}
	if !result.Succeeded {
		return errs.ErrEtcdTxnConflict.GenWithStackByArgs()
	}

	if len(ops) != len(result.Responses) {
		return errors.Errorf("unexpected number of results: %d != %d", len(ops), len(result.Responses))
	}
	return nil
}

// CompatibleLoadAllServiceGCSafePoints returns all services GC safe points with their etcd key.
func (p GCStateProvider) CompatibleLoadAllServiceGCSafePoints(keyspaceID uint32) ([]string, []*ServiceSafePoint, error) {
	prefix := keypath.GCBarrierPrefix(keyspaceID)
	keys, ssps, err := loadJSONByPrefix[*ServiceSafePoint](p.storage, prefix, 0)
	if err != nil {
		return nil, nil, err
	}

	if len(keys) == 0 {
		return []string{}, []*ServiceSafePoint{}, nil
	}

	return keys, ssps, nil
}

// ExpectKeyspaceMetaRevision stages a metadata revision check that runs atomically with the GC writes at commit.
func (wb *GCStateWriteBatch) ExpectKeyspaceMetaRevision(keyspaceID uint32, revision int64) error {
	if revision <= 0 {
		return errors.New("keyspace metadata revision must be positive")
	}
	wb.conditions = append(wb.conditions, kv.RawTxnCondition{
		Key: keypath.KeyspaceMetaPath(keyspaceID), CmpType: kv.RawTxnCmpModRevisionEqual, ModRevision: revision,
	})
	return nil
}

// ExpectConfigRevision stages a config revision check that runs atomically with the GC writes.
// Revision zero guards the absence of persisted config during file-config initialization.
func (wb *GCStateWriteBatch) ExpectConfigRevision(revision int64) error {
	if revision < 0 {
		return errors.New("config revision must not be negative")
	}
	wb.conditions = append(wb.conditions, kv.RawTxnCondition{
		Key: keypath.ConfigPath(), CmpType: kv.RawTxnCmpModRevisionEqual, ModRevision: revision,
	})
	return nil
}

// ExpectTxnSafePointRevision rejects reports prepared before another advancement in the same GC scope.
// Revision zero guards a txn safe point that did not exist before the report read.
func (wb *GCStateWriteBatch) ExpectTxnSafePointRevision(keyspaceID uint32, revision int64) error {
	if revision < 0 {
		return errors.New("txn safe point revision must not be negative")
	}
	wb.conditions = append(wb.conditions, kv.RawTxnCondition{
		Key: keypath.TxnSafePointPath(keyspaceID), CmpType: kv.RawTxnCmpModRevisionEqual, ModRevision: revision,
	})
	return nil
}

// writeJSON marshals the given data into JSON and writes it to the given key.
func (wb *GCStateWriteBatch) writeJSON(key string, data any) error {
	value, err := json.Marshal(data)
	if err != nil {
		return errs.ErrJSONMarshal.Wrap(err).GenWithStackByArgs()
	}
	wb.ops = append(wb.ops, kv.RawTxnOp{
		Key:    key,
		OpType: kv.RawTxnOpPut,
		Value:  string(value),
	})
	return nil
}

// SetGCSafePoint sets the GC safe point for the given keyspace.
func (wb *GCStateWriteBatch) SetGCSafePoint(keyspaceID uint32, gcSafePoint uint64) error {
	if keyspaceID == constant.NullKeyspaceID {
		return wb.setGCSafePointForUnifiedGC(gcSafePoint)
	}
	return wb.setGCSafePointForKeyspaceLevelGC(keyspaceID, gcSafePoint)
}

// setGCSafePointForUnifiedGC sets the GC safe point for unified GC (NullKeyspace).
func (wb *GCStateWriteBatch) setGCSafePointForUnifiedGC(gcSafePoint uint64) error {
	value := strconv.FormatUint(gcSafePoint, 16)
	wb.ops = append(wb.ops, kv.RawTxnOp{
		Key:    keypath.GCSafePointPath(constant.NullKeyspaceID),
		OpType: kv.RawTxnOpPut,
		Value:  value,
	})
	return nil
}

// setGCSafePointForKeyspaceLevelGC sets the GC safe point for keyspace-level GC for the specific keyspace.
func (wb *GCStateWriteBatch) setGCSafePointForKeyspaceLevelGC(keyspaceID uint32, gcSafePoint uint64) error {
	key := keypath.GCSafePointPath(keyspaceID)
	return wb.writeJSON(key, keyspaceGCSafePoint{
		KeyspaceID: keyspaceID,
		SafePoint:  gcSafePoint,
	})
}

// SetTxnSafePoint sets the transaction safe point for the given keyspace.
func (wb *GCStateWriteBatch) SetTxnSafePoint(keyspaceID uint32, txnSafePoint uint64) error {
	key := keypath.TxnSafePointPath(keyspaceID)
	value := strconv.FormatUint(txnSafePoint, 10)
	wb.ops = append(wb.ops, kv.RawTxnOp{
		Key:    key,
		OpType: kv.RawTxnOpPut,
		Value:  value,
	})
	return nil
}

// SetGlobalGCBarrier sets a global GCBarrier.
func (wb *GCStateWriteBatch) SetGlobalGCBarrier(barrier *GlobalGCBarrier) error {
	key := keypath.GlobalGCBarrierPath(barrier.BarrierID)
	return wb.writeJSON(key, barrier)
}

// DeleteGlobalGCBarrier deletes the global GCBarrier with the given barrierID.
func (wb *GCStateWriteBatch) DeleteGlobalGCBarrier(barrierID string) error {
	key := keypath.GlobalGCBarrierPath(barrierID)
	wb.ops = append(wb.ops, kv.RawTxnOp{
		Key:    key,
		OpType: kv.RawTxnOpDelete,
	})
	return nil
}

// SetGCBarrier sets a GCBarrier with the given barrierID for a specific keyspace.
func (wb *GCStateWriteBatch) SetGCBarrier(keyspaceID uint32, newGCBarrier *GCBarrier) error {
	key := keypath.GCBarrierPath(keyspaceID, newGCBarrier.BarrierID)
	return wb.writeJSON(key, newGCBarrier.ToServiceSafePoint(keyspaceID))
}

// DeleteGCBarrier deletes the GCBarrier with the given barrierID from a specific keyspace.
func (wb *GCStateWriteBatch) DeleteGCBarrier(keyspaceID uint32, barrierID string) error {
	key := keypath.GCBarrierPath(keyspaceID, barrierID)
	wb.ops = append(wb.ops, kv.RawTxnOp{
		Key:    key,
		OpType: kv.RawTxnOpDelete,
	})
	return nil
}
