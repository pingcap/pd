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
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"

	"github.com/pingcap/errors"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

func newEtcdStorageEndpoint(t *testing.T) (se *StorageEndpoint, clean func()) {
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	kvBase := kv.NewEtcdKVBase(client)

	s := NewStorageEndpoint(kvBase, nil)
	return s, clean
}

func TestMigrateNativeBRBarrier(t *testing.T) {
	const id = keypath.NativeBRServiceSafePointID
	source := keypath.ServiceGCSafePointPath(id)
	expires := time.Now().Add(time.Hour).Unix()
	for _, tc := range []struct {
		name      string
		expiresAt int64
		existing  bool
	}{
		{name: "finite", expiresAt: expires},
		{name: "infinite", expiresAt: math.MaxInt64},
		{name: "expired", expiresAt: 1},
		{name: "already registered", expiresAt: expires, existing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
			defer clean()
			store := NewStorageEndpoint(kv.NewEtcdKVBase(client), nil)
			p := store.GetGCStateProvider()
			ctx := t.Context()
			re.NoError(store.Save(source, fmt.Sprintf(`{"service_id":"native_br","safe_point":100,"expired_at":%d}`, tc.expiresAt)))
			if tc.existing {
				re.NoError(p.RunInGCStateTransaction(func(wb *GCStateWriteBatch) error {
					return wb.SetGlobalGCBarrier(NewGlobalGCBarrier(id, 200, nil))
				}))
			}
			re.NoError(p.MigrateNativeBRBarrier(ctx, client))
			old, err := store.Load(source)
			re.NoError(err)
			re.Empty(old)
			barrier, err := p.LoadGlobalGCBarrier(id)
			re.NoError(err)
			switch {
			case tc.existing:
				re.Equal(NewGlobalGCBarrier(id, 200, nil), barrier)
			case tc.expiresAt == 1:
				re.Nil(barrier)
			default:
				re.NotNil(barrier)
				re.Equal(uint64(100), barrier.BarrierTS)
				if tc.expiresAt == math.MaxInt64 {
					re.Nil(barrier.ExpirationTime.Time)
				} else {
					re.NotNil(barrier.ExpirationTime.Time)
					re.Equal(tc.expiresAt, barrier.ExpirationTime.Time.Unix())
				}
			}
			before, err := store.Load(keypath.GCStateRevisionPath())
			re.NoError(err)
			re.NoError(p.MigrateNativeBRBarrier(ctx, client))
			after, err := store.Load(keypath.GCStateRevisionPath())
			re.NoError(err)
			re.Equal(before, after)
		})
	}
}

func TestMigrateNativeBRBarrierConflictsWithV1Renewal(t *testing.T) {
	re := require.New(t)
	const id = keypath.NativeBRServiceSafePointID
	const record = `{"service_id":"native_br","safe_point":100,"expired_at":%d}`
	source := keypath.ServiceGCSafePointPath(id)
	expires := time.Now().Add(time.Hour)
	renewed := fmt.Sprintf(record, expires.Add(time.Hour).Unix())

	var store *StorageEndpoint
	client := newTestEtcdClientWithInterceptor(t, func(ctx context.Context, method string, req, reply any,
		cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		txn, _ := req.(*etcdserverpb.TxnRequest)
		for _, op := range txn.GetSuccess() {
			if string(op.GetRequestDeleteRange().GetKey()) == source {
				// Renew only the V1 key just before etcd evaluates the migration transaction.
				if err := store.Save(source, renewed); err != nil {
					return err
				}
				break
			}
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	})
	store = NewStorageEndpoint(kv.NewEtcdKVBase(client), nil)
	provider := store.GetGCStateProvider()
	re.NoError(store.Save(source, fmt.Sprintf(record, expires.Unix())))

	re.ErrorIs(provider.MigrateNativeBRBarrier(t.Context(), client), errs.ErrEtcdTxnConflict)
	value, err := store.Load(source)
	re.NoError(err)
	re.Equal(renewed, value)
	global, err := provider.LoadGlobalGCBarrier(id)
	re.NoError(err)
	re.Nil(global)
}

func TestMigrateNativeBRBarrierLeavesScopedBarrier(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	store := NewStorageEndpoint(kv.NewEtcdKVBase(client), nil)
	p := store.GetGCStateProvider()
	ctx := t.Context()
	const id = keypath.NativeBRServiceSafePointID
	// A scoped barrier created by new PD uses the same key and encoding as the Starter record.
	re.NoError(p.RunInGCStateTransaction(func(wb *GCStateWriteBatch) error {
		return wb.SetGCBarrier(constant.NullKeyspaceID, NewGCBarrier(id, 101, nil))
	}))
	re.NoError(p.RunInGCStateTransaction(func(wb *GCStateWriteBatch) error {
		return wb.SetTxnSafePoint(2, 150)
	}))
	re.NoError(p.MigrateNativeBRBarrier(ctx, client))
	scoped, err := p.LoadGCBarrier(constant.NullKeyspaceID, id)
	re.NoError(err)
	re.Equal(NewGCBarrier(id, 101, nil), scoped)
	global, err := p.LoadGlobalGCBarrier(id)
	re.NoError(err)
	re.Nil(global)
}

func TestGCBarriersConversions(t *testing.T) {
	re := require.New(t)

	t1 := time.Date(2025, 2, 20, 15, 30, 00, 0, time.Local)
	t2 := t1.Add(time.Minute)
	t3 := t1.Add(time.Millisecond)
	t4 := t1.Add(time.Millisecond * 999)

	gcBarriers := []*GCBarrier{
		NewGCBarrier("a", 1, nil),
		NewGCBarrier("b", 2, &t1),
		NewGCBarrier("c", uint64(t1.UnixMilli())<<18, &t2),
		NewGCBarrier("d", math.MaxUint64-1, &t3),
		NewGCBarrier("e", 456139133457530881, &t4),
	}

	keyspaces := []uint32{constant.NullKeyspaceID, 0, 1, 1000, constant.NullKeyspaceID}

	// Check t3 & t4 are rounded
	t3Rounded := time.Date(2025, 2, 20, 15, 30, 01, 0, time.Local)
	re.Equal(t3Rounded, *gcBarriers[3].ExpirationTime)
	re.Equal(t3Rounded, *gcBarriers[4].ExpirationTime)

	serviceSafePoints := []*ServiceSafePoint{
		{ServiceID: "a", ExpiredAt: math.MaxInt64, SafePoint: 1, KeyspaceID: constant.NullKeyspaceID},
		{ServiceID: "b", ExpiredAt: t1.Unix(), SafePoint: 2, KeyspaceID: 0},
		{ServiceID: "c", ExpiredAt: t2.Unix(), SafePoint: uint64(t1.UnixMilli()) << 18, KeyspaceID: 1},
		{ServiceID: "d", ExpiredAt: t3Rounded.Unix(), SafePoint: math.MaxUint64 - 1, KeyspaceID: 1000},
		{ServiceID: "e", ExpiredAt: t3Rounded.Unix(), SafePoint: 456139133457530881, KeyspaceID: constant.NullKeyspaceID},
	}

	// Test representing GC barriers by service safe points.
	for i, gcBarrier := range gcBarriers {
		expectedServiceSafePoint := serviceSafePoints[i]
		serviceSafePoint := gcBarrier.ToServiceSafePoint(keyspaces[i])
		re.Equal(expectedServiceSafePoint, serviceSafePoint)
	}

	for i, serviceSafePoint := range serviceSafePoints {
		expectedGCBarrier := gcBarriers[i]
		gcBarrier := gcBarrierFromServiceSafePoint(serviceSafePoint)
		re.Equal(expectedGCBarrier, gcBarrier)
	}
}

func TestGlobalGCBarriersMarshalling(t *testing.T) {
	re := require.New(t)

	t1 := time.Date(2025, 2, 20, 15, 30, 00, 0, time.Local)
	t2 := t1.Add(time.Minute)
	t3 := t1.Add(time.Millisecond)
	t4 := t1.Add(time.Millisecond * 999)

	gcBarriers := []*GlobalGCBarrier{
		NewGlobalGCBarrier("a", 1, nil),
		NewGlobalGCBarrier("b", 2, &t1),
		NewGlobalGCBarrier("c", uint64(t1.UnixMilli())<<18, &t2),
		NewGlobalGCBarrier("d", math.MaxUint64-1, &t3),
		NewGlobalGCBarrier("e", 456139133457530881, &t4),
	}

	// Check t3 & t4 are rounded
	t3Rounded := time.Date(2025, 2, 20, 15, 30, 01, 0, time.Local)
	re.Equal(t3Rounded, *gcBarriers[3].ExpirationTime.Time)
	re.Equal(t3Rounded, *gcBarriers[4].ExpirationTime.Time)

	// Test Marshal & Unmarshal for GlobalGCBarrier
	for _, gcBarrier := range gcBarriers {
		str, err := json.Marshal(gcBarrier)
		re.NoError(err)

		var barrier GlobalGCBarrier
		err = json.Unmarshal(str, &barrier)
		re.NoError(err)
		re.Equal(barrier, *gcBarrier)
	}
}

func loadValue(re *require.Assertions, se *StorageEndpoint, key string) string {
	v, err := se.Load(key)
	re.NoError(err)
	return v
}

func TestGCStateJSONUtil(t *testing.T) {
	se, clean := newEtcdStorageEndpoint(t)
	defer clean()
	p := newGCStateProvider(se)
	re := require.New(t)

	writeJSON := func(key string, value any) {
		err := p.RunInGCStateTransaction(func(wb *GCStateWriteBatch) error {
			return wb.writeJSON(key, value)
		})
		re.NoError(err)
	}

	loadValue := func(key string) string {
		return loadValue(re, se, key)
	}

	writeJSON("dir1/k1", int64(1))
	writeJSON("dir1/k2", int64(2))
	re.Equal("1", loadValue("dir1/k1"))
	re.Equal("2", loadValue("dir1/k2"))
	vint, err := loadJSON[int64](se, "dir1/k1")
	re.NoError(err)
	re.Equal(int64(1), vint)
	vint, err = loadJSON[int64](se, "dir1/k2")
	re.NoError(err)
	re.Equal(int64(2), vint)
	keys, vints, err := loadJSONByPrefix[int64](se, "dir1/", 0)
	re.NoError(err)
	re.Equal([]string{"dir1/k1", "dir1/k2"}, keys)
	re.Equal([]int64{1, 2}, vints)
	// Non-zero limit takes effect
	keys, vints, err = loadJSONByPrefix[int64](se, "dir1/", 1)
	re.NoError(err)
	re.Equal([]string{"dir1/k1"}, keys)
	re.Equal([]int64{1}, vints)

	writeJSON("dir2/k1", "str")
	re.Equal(`"str"`, loadValue("dir2/k1"))
	vstr, err := loadJSON[string](se, "dir2/k1")
	re.NoError(err)
	re.Equal("str", vstr)

	writeJSON("dir3/k1", new(int64))
	writeJSON("dir3/k2", nil)
	re.Equal("0", loadValue("dir3/k1"))
	re.Equal("null", loadValue("dir3/k2"))
	vpint, err := loadJSON[*int64](se, "dir3/k1")
	re.NoError(err)
	re.Equal(int64(0), *vpint)
	vpint, err = loadJSON[*int64](se, "dir3/k2")
	re.NoError(err)
	re.Nil(vpint)
	keys, vpints, err := loadJSONByPrefix[*int64](se, "dir3/", 0)
	re.NoError(err)
	re.Equal([]string{"dir3/k1", "dir3/k2"}, keys)
	re.Equal([]*int64{new(int64), nil}, vpints)

	ssp := &ServiceSafePoint{
		ServiceID:  "testsvc",
		ExpiredAt:  math.MaxInt64,
		SafePoint:  456139133457530881,
		KeyspaceID: constant.NullKeyspaceID,
	}
	writeJSON("dir4/k1", ssp)
	re.JSONEq(`{"service_id":"testsvc","expired_at":9223372036854775807,"safe_point":456139133457530881}`, loadValue("dir4/k1"))
	loadedSsp, err := loadJSON[*ServiceSafePoint](se, "dir4/k1")
	re.NoError(err)
	re.Equal(ssp, loadedSsp)
	keys, loadedSsps, err := loadJSONByPrefix[*ServiceSafePoint](se, "dir4/", 0)
	re.NoError(err)
	re.Equal([]string{"dir4/k1"}, keys)
	re.Equal([]*ServiceSafePoint{ssp}, loadedSsps)
}

func TestGCStateTransactionACID(t *testing.T) {
	se, clean := newEtcdStorageEndpoint(t)
	defer clean()
	provider := se.GetGCStateProvider()
	re := require.New(t)

	const prefix = "dir1/"
	allKeys := []string{prefix + "k1", prefix + "k2", prefix + "k3", prefix + "k4", prefix + "k5"}

	// Set initial values
	re.NoError(provider.RunInGCStateTransaction(func(wb *GCStateWriteBatch) error {
		for _, key := range allKeys {
			err := wb.writeJSON(key, 0)
			if err != nil {
				return err
			}
		}
		return nil
	}))

	// +1 to all keys
	var addCount atomic.Int64
	adder := func(ctx context.Context) error {
		for {
			select {
			case <-ctx.Done():
				return nil
			default:
			}
			err := provider.RunInGCStateTransaction(func(wb *GCStateWriteBatch) error {
				_, values, err1 := loadJSONByPrefix[int](se, prefix, 0)
				if err1 != nil {
					return err1
				}
				for i, key := range allKeys {
					err1 = wb.writeJSON(key, values[i]+1)
					if err1 != nil {
						return err1
					}
				}
				return nil
			})
			if err != nil {
				if errors.ErrorNotEqual(err, errs.ErrEtcdTxnConflict) {
					return errors.AddStack(err)
				}
			} else {
				addCount.Add(1)
			}
		}
	}

	// Transfer between two keys
	var transferCount atomic.Int64
	transferrer := func(ctx context.Context) error {
		for {
			select {
			case <-ctx.Done():
				return nil
			default:
			}
			from := rand.IntN(len(allKeys))
			to := rand.IntN(len(allKeys) - 1)
			if to >= from {
				to++
			}
			err := provider.RunInGCStateTransaction(func(wb *GCStateWriteBatch) error {
				v1, err1 := loadJSON[int](se, allKeys[from])
				if err1 != nil {
					return err1
				}
				v2, err1 := loadJSON[int](se, allKeys[to])
				if err1 != nil {
					return err1
				}
				err1 = wb.writeJSON(allKeys[from], v1-1)
				if err1 != nil {
					return err1
				}
				err1 = wb.writeJSON(allKeys[to], v2+1)
				if err1 != nil {
					return err1
				}
				return nil
			})
			if err != nil {
				if errors.ErrorNotEqual(err, errs.ErrEtcdTxnConflict) {
					return errors.AddStack(err)
				}
			} else {
				transferCount.Add(1)
			}
		}
	}

	// Check invariant: the sum is always multiple of 5 (the count of keys).
	var checkCount atomic.Int64
	checker := func(ctx context.Context) error {
		for {
			select {
			case <-ctx.Done():
				return nil
			default:
			}
			// Check by range read
			err := provider.RunInGCStateTransaction(func(_ *GCStateWriteBatch) error {
				_, values, err1 := loadJSONByPrefix[int](se, prefix, 0)
				if err1 != nil {
					return err1
				}
				sum := 0
				for _, v := range values {
					sum += v
				}
				if sum%5 != 0 {
					return errors.Errorf("invariant check: unexpected sum %v", sum)
				}
				return nil
			})
			if err != nil {
				if errors.ErrorNotEqual(err, errs.ErrEtcdTxnConflict) {
					return errors.AddStack(err)
				}
			}
			// Check by single-key reads
			checkBySingleKeySum := 0
			err = provider.RunInGCStateTransaction(func(_ *GCStateWriteBatch) error {
				for _, key := range allKeys {
					v, err1 := loadJSON[int](se, key)
					if err1 != nil {
						return err1
					}
					checkBySingleKeySum += v
				}
				return nil
			})
			if err != nil {
				if errors.ErrorNotEqual(err, errs.ErrEtcdTxnConflict) {
					return errors.AddStack(err)
				}
			} else if checkBySingleKeySum%5 != 0 {
				return errors.Errorf("invariant check: unexpected sum %v", checkBySingleKeySum)
			}
			// A single range read that's out of transaction should also read atomically.
			_, values, err := loadJSONByPrefix[int](se, prefix, 0)
			if err != nil {
				return err
			}
			sum := 0
			for _, v := range values {
				sum += v
			}
			if sum%5 != 0 {
				return errors.Errorf("invariant check: unexpected sum %v", sum)
			}

			checkCount.Add(1)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 3)
	goroutines := []func(ctx context.Context) error{adder, transferrer, checker}
	for _, f := range goroutines {
		go func() {
			errCh <- f(ctx)
		}()
	}

	// Run for at least 1 second and until each thread has iterated successfully at least once.
	for {
		select {
		case <-time.After(time.Second):
		case err := <-errCh:
			re.Fail("goroutine exited unexpectedly", err)
		}
		if addCount.Load() > 0 && transferCount.Load() > 0 && checkCount.Load() > 0 {
			break
		}
	}
	cancel()
	// Wait for all 3 goroutines to finish and expect no error.
	for range goroutines {
		re.NoError(<-errCh)
	}

	// Check the final sum
	keys, values, err := loadJSONByPrefix[int](se, prefix, 0)
	re.NoError(err)
	re.Equal(allKeys, keys)
	sum := 0
	for _, v := range values {
		sum += v
	}
	re.Equal(int(addCount.Load())*len(allKeys), sum)

	// Check revision: All transactions (except readonly ones) increases the revision.
	// The non-readonly transactions we have performed are: adder, transferrer, and the initialization of the initial
	// data at the beginning of the test.
	revision := loadValue(re, se, keypath.GCStateRevisionPath())
	re.Equal(strconv.FormatInt(addCount.Load()+transferCount.Load()+1, 10), revision)
}

func TestGCSafePoint(t *testing.T) {
	re := require.New(t)
	se, clean := newEtcdStorageEndpoint(t)
	defer clean()
	provider := se.GetGCStateProvider()
	testData := []uint64{0, 1, 2, 233, 2333, 23333333333, math.MaxUint64}
	keyspaceIDs := []uint32{constant.NullKeyspaceID, 0, 1000}

	for _, keyspaceID := range keyspaceIDs {
		res, err := provider.LoadGCSafePoint(keyspaceID)
		re.NoError(err)
		re.Equal(uint64(0), res)
		for _, gcSafePoint := range testData {
			// For checking physical data representation.
			expectedKey := "/pd/0/gc/safe_point"
			expectedValue := strconv.FormatUint(gcSafePoint, 16)
			if keyspaceID != constant.NullKeyspaceID {
				expectedKey = fmt.Sprintf("/pd/0/keyspaces/gc_safe_point/%08d", keyspaceID)
				expectedValue = fmt.Sprintf(`{"keyspace_id":%d,"safe_point":%d}`, keyspaceID, gcSafePoint)
			}

			// Check data representation before updating (to ensure not incorrectly updated when updating other keyspaces).
			re.NotEqual(expectedValue, loadValue(re, se, expectedKey))

			err = provider.RunInGCStateTransaction(func(wb *GCStateWriteBatch) error {
				return wb.SetGCSafePoint(keyspaceID, gcSafePoint)
			})
			re.NoError(err)

			// Check data representation after updating.
			re.Equal(expectedValue, loadValue(re, se, expectedKey))

			newGCSafePoint, err := provider.LoadGCSafePoint(keyspaceID)
			re.NoError(err)
			re.Equal(newGCSafePoint, gcSafePoint)
		}
	}
}

func TestGCBarrier(t *testing.T) {
	re := require.New(t)
	se, clean := newEtcdStorageEndpoint(t)
	defer clean()
	provider := se.GetGCStateProvider()
	expirationTime := time.Unix(1740127928, 0)

	gcBarriers := []*GCBarrier{
		{BarrierID: "1", BarrierTS: 1, ExpirationTime: &expirationTime},
		{BarrierID: "2", BarrierTS: 2, ExpirationTime: nil},
		{BarrierID: "3", BarrierTS: 3, ExpirationTime: &expirationTime},
	}

	for _, keyspaceID := range []uint32{constant.NullKeyspaceID, 0, 1000} {
		// Empty.
		loadedBarriers, err := provider.LoadAllGCBarriers(keyspaceID)
		re.NoError(err)
		re.Empty(loadedBarriers)

		// Loading not existing GC barrier results in nils.
		for _, gcBarrier := range gcBarriers {
			loadedBarrier, err := provider.LoadGCBarrier(keyspaceID, gcBarrier.BarrierID)
			re.NoError(err)
			re.Nil(loadedBarrier)
		}

		for _, gcBarrier := range gcBarriers {
			err := provider.RunInGCStateTransaction(func(wb *GCStateWriteBatch) error {
				return wb.SetGCBarrier(keyspaceID, gcBarrier)
			})
			re.NoError(err)
		}

		// Check the raw data.
		pathPrefix := "/pd/0/gc/safe_point/service"
		if keyspaceID != constant.NullKeyspaceID {
			pathPrefix = fmt.Sprintf("/pd/0/keyspaces/service_safe_point/%08d", keyspaceID)
		}
		keyspaceIDField := ""
		if keyspaceID != constant.NullKeyspaceID {
			keyspaceIDField = fmt.Sprintf(`,"keyspace_id":%d`, keyspaceID)
		}
		re.JSONEq(`{"service_id":"1","expired_at":1740127928,"safe_point":1`+keyspaceIDField+`}`,
			loadValue(re, se, pathPrefix+"/1"))
		re.JSONEq(`{"service_id":"2","expired_at":9223372036854775807,"safe_point":2`+keyspaceIDField+`}`,
			loadValue(re, se, pathPrefix+"/2"))
		re.JSONEq(`{"service_id":"3","expired_at":1740127928,"safe_point":3`+keyspaceIDField+`}`,
			loadValue(re, se, pathPrefix+"/3"))

		// Check with the GC barrier API.
		loadedBarriers, err = provider.LoadAllGCBarriers(keyspaceID)
		re.NoError(err)
		re.Len(loadedBarriers, 3)
		for i, barrier := range loadedBarriers {
			re.Equal(gcBarriers[i].BarrierID, barrier.BarrierID)
			re.Equal(gcBarriers[i].BarrierTS, barrier.BarrierTS)
			re.Equal(gcBarriers[i].ExpirationTime, barrier.ExpirationTime)

			// Check key matches.
			b, err := provider.LoadGCBarrier(keyspaceID, barrier.BarrierID)
			re.NoError(err)
			re.Equal(barrier.BarrierID, b.BarrierID)
		}

		if keyspaceID == constant.NullKeyspaceID {
			// Check by the legacy service safe point API for null keyspace.
			keys, ssps, err := provider.CompatibleLoadAllServiceGCSafePoints(keyspaceID)
			re.NoError(err)
			re.Len(keys, 3)
			re.Len(ssps, 3)

			for i, key := range keys {
				re.True(strings.HasSuffix(key, gcBarriers[i].BarrierID))

				ssp := ssps[i]
				re.Equal(gcBarriers[i].BarrierID, ssp.ServiceID)
				if gcBarriers[i].ExpirationTime == nil {
					re.Equal(int64(math.MaxInt64), ssp.ExpiredAt)
				} else {
					re.Equal(gcBarriers[i].ExpirationTime.Unix(), ssp.ExpiredAt)
				}
				re.Equal(gcBarriers[i].BarrierTS, ssp.SafePoint)
			}
		}

		// Test deletion
		for _, gcBarrier := range gcBarriers {
			err = provider.RunInGCStateTransaction(func(wb *GCStateWriteBatch) error {
				return wb.DeleteGCBarrier(keyspaceID, gcBarrier.BarrierID)
			})
			re.NoError(err)

			// Not exist anymore.
			loadedBarrier, err := provider.LoadGCBarrier(keyspaceID, gcBarrier.BarrierID)
			re.NoError(err)
			re.Nil(loadedBarrier)
		}

		// After deletion, reading range returns empty again.
		loadedBarriers, err = provider.LoadAllGCBarriers(keyspaceID)
		re.NoError(err)
		re.Empty(loadedBarriers)
	}
}

func TestGlobalGCBarrier(t *testing.T) {
	re := require.New(t)
	se, clean := newEtcdStorageEndpoint(t)
	defer clean()
	provider := se.GetGCStateProvider()
	expirationTime := time.Unix(1740127928, 0)

	gcBarriers := []*GlobalGCBarrier{
		{BarrierID: "1", BarrierTS: 1, ExpirationTime: typeutil.TimeOptional{Time: &expirationTime}},
		{BarrierID: "2", BarrierTS: 2, ExpirationTime: typeutil.TimeOptional{Time: nil}},
		{BarrierID: "3", BarrierTS: 3, ExpirationTime: typeutil.TimeOptional{Time: &expirationTime}},
	}

	// Empty.
	loadedBarriers, err := provider.LoadAllGlobalGCBarriers()
	re.NoError(err)
	re.Empty(loadedBarriers)

	// Loading not existing GC barrier results in nils.
	for _, gcBarrier := range gcBarriers {
		loadedBarrier, err := provider.LoadGlobalGCBarrier(gcBarrier.BarrierID)
		re.NoError(err)
		re.Nil(loadedBarrier)
	}

	for _, gcBarrier := range gcBarriers {
		err := provider.RunInGCStateTransaction(func(wb *GCStateWriteBatch) error {
			return wb.SetGlobalGCBarrier(gcBarrier)
		})
		re.NoError(err)
	}

	// Check the raw data.
	pathPrefix := keypath.GlobalGCBarrierPrefix()
	re.JSONEq(`{"barrier_id":"1","expiration_time":1740127928,"barrier_ts":1}`,
		loadValue(re, se, pathPrefix+"1"))
	re.JSONEq(`{"barrier_id":"2","expiration_time":0,"barrier_ts":2}`,
		loadValue(re, se, pathPrefix+"2"))
	re.JSONEq(`{"barrier_id":"3","expiration_time":1740127928,"barrier_ts":3}`,
		loadValue(re, se, pathPrefix+"3"))

	// Check with the GC barrier API.
	loadedBarriers, err = provider.LoadAllGlobalGCBarriers()
	re.NoError(err)
	re.Len(loadedBarriers, 3)
	for i, barrier := range loadedBarriers {
		re.Equal(gcBarriers[i].BarrierID, barrier.BarrierID)
		re.Equal(gcBarriers[i].BarrierTS, barrier.BarrierTS)
		re.Equal(gcBarriers[i].ExpirationTime, barrier.ExpirationTime)

		// Check key matches.
		b, err := provider.LoadGlobalGCBarrier(barrier.BarrierID)
		re.NoError(err)
		re.Equal(barrier.BarrierID, b.BarrierID)
	}

	// Test deletion
	for _, gcBarrier := range gcBarriers {
		err = provider.RunInGCStateTransaction(func(wb *GCStateWriteBatch) error {
			return wb.DeleteGlobalGCBarrier(gcBarrier.BarrierID)
		})
		re.NoError(err)

		// Not exist anymore.
		loadedBarrier, err := provider.LoadGlobalGCBarrier(gcBarrier.BarrierID)
		re.NoError(err)
		re.Nil(loadedBarrier)
	}

	// After deletion, reading range returns empty again.
	loadedBarriers, err = provider.LoadAllGlobalGCBarriers()
	re.NoError(err)
	re.Empty(loadedBarriers)
}

func TestGCBarrierExpiring(t *testing.T) {
	re := require.New(t)

	t1 := time.Unix(1, 0)
	t2 := time.Date(2025, 3, 12, 14, 0, 0, 0, time.Local)
	t3 := t2.Add(time.Second)
	t4 := time.Now().Add(time.Hour * 24 * 365 * 100)
	times := []time.Time{t1, t2, t3, t4}

	for i, expirationTime := range times {
		b := NewGCBarrier("b1", 1, &expirationTime)
		// If the current time is equal or before the expiration time, the barrier is not expired.
		for _, currentTime := range times[:i+1] {
			re.False(b.IsExpired(currentTime))
		}
		// Otherwise, the barrier is expired.
		for _, currentTime := range times[i+1:] {
			re.True(b.IsExpired(currentTime))
		}
	}

	// When the expiration time is nil, it never expires.
	b := NewGCBarrier("b1", 1, nil)
	for _, currentTime := range times {
		re.False(b.IsExpired(currentTime))
	}
}

func TestTxnSafePoint(t *testing.T) {
	re := require.New(t)
	se, clean := newEtcdStorageEndpoint(t)
	defer clean()
	provider := se.GetGCStateProvider()

	testData := []uint64{0, 1, 2, 233, 2333, 23333333333, math.MaxUint64}
	keyspaceIDs := []uint32{constant.NullKeyspaceID, 0, 1000}

	for _, keyspaceID := range keyspaceIDs {
		res, err := provider.LoadTxnSafePoint(keyspaceID)
		re.NoError(err)
		re.Equal(uint64(0), res)

		for _, txnSafePoint := range testData {
			// For checking physical data representation.
			expectedKey := "/tidb/store/gcworker/saved_safe_point"
			expectedValue := strconv.FormatUint(txnSafePoint, 10)
			if keyspaceID != constant.NullKeyspaceID {
				expectedKey = fmt.Sprintf("/keyspaces/tidb/%d/tidb/store/gcworker/saved_safe_point", keyspaceID)
			}

			// Check data representation before updating (to ensure not incorrectly updated when updating other keyspaces).
			re.NotEqual(expectedValue, loadValue(re, se, expectedKey))

			err = provider.RunInGCStateTransaction(func(wb *GCStateWriteBatch) error {
				return wb.SetTxnSafePoint(keyspaceID, txnSafePoint)
			})
			re.NoError(err)

			// Check data representation after updating.
			re.Equal(expectedValue, loadValue(re, se, expectedKey))

			newTxnSafePoint, err := provider.LoadTxnSafePoint(keyspaceID)
			re.NoError(err)
			re.Equal(newTxnSafePoint, txnSafePoint, "keyspaceID: %d, testData: %d", keyspaceID, txnSafePoint)
		}
	}
}

func mustSaveKey(re *require.Assertions, se *StorageEndpoint, key string, value string) {
	err := se.Save(key, value)
	re.NoError(err)
}

func mustRemoveKey(re *require.Assertions, se *StorageEndpoint, key string) {
	err := se.Remove(key)
	re.NoError(err)
}

func TestTiDBMinStartTS(t *testing.T) {
	re := require.New(t)
	se, clean := newEtcdStorageEndpoint(t)
	defer clean()
	provider := se.GetGCStateProvider()

	genKey := func(keyspaceID uint32, instanceIdentifier string) string {
		if keyspaceID == constant.NullKeyspaceID {
			return "/tidb/server/minstartts/" + instanceIdentifier
		}
		return fmt.Sprintf("/keyspaces/tidb/%d/tidb/server/minstartts/%s", keyspaceID, instanceIdentifier)
	}

	keyspaceIDs := []uint32{constant.NullKeyspaceID, 0, 1000}

	checkResult := func(keyspaceID uint32, expectedInstanceKey string, expectedValue uint64) {
		key, res, err := provider.CompatibleLoadTiDBMinStartTS(keyspaceID)
		re.NoError(err)
		re.Equal(expectedInstanceKey, key)
		re.Equal(expectedValue, res)
	}

	for _, keyspaceID := range keyspaceIDs {
		checkResult(keyspaceID, "", 0)

		mustSaveKey(re, se, genKey(keyspaceID, "instance1"), "10")
		checkResult(keyspaceID, "instance1", 10)

		mustSaveKey(re, se, genKey(keyspaceID, "instance1"), "15")
		checkResult(keyspaceID, "instance1", 15)

		mustSaveKey(re, se, genKey(keyspaceID, "instance2"), "20")
		checkResult(keyspaceID, "instance1", 15)

		mustSaveKey(re, se, genKey(keyspaceID, "instance2"), "14")
		checkResult(keyspaceID, "instance2", 14)

		mustSaveKey(re, se, genKey(keyspaceID, "instance1"), strconv.FormatUint(math.MaxUint64, 10))
		checkResult(keyspaceID, "instance2", 14)

		mustRemoveKey(re, se, genKey(keyspaceID, "instance2"))
		checkResult(keyspaceID, "instance1", math.MaxUint64)

		mustRemoveKey(re, se, genKey(keyspaceID, "instance1"))
		checkResult(keyspaceID, "", 0)
	}
}

func TestDataPhysicalRepresentation(t *testing.T) {
	re := require.New(t)

	// The following data is possible to be stored by current version of PD. Test storing on them.
	writableKvPairs := []kv.KeyValuePair{
		{Key: "/pd/0/gc/safe_point", Value: "654882009e40000" /* 456139133457530880 */},
		{Key: "/pd/0/keyspaces/gc_safe_point/00001111", Value: `{"keyspace_id":1111,"safe_point":456139133457530881}`},
		{Key: "/tidb/store/gcworker/saved_safe_point", Value: "456139133457530882"},
		{Key: "/keyspaces/tidb/2222/tidb/store/gcworker/saved_safe_point", Value: "456139133457530883"},
		{Key: "/pd/0/gc/safe_point/service/gc_worker", Value: `{"service_id":"gc_worker","expired_at":9223372036854775807,"safe_point":456139133457530884}`},
		{Key: "/pd/0/gc/safe_point/service/svc1", Value: `{"service_id":"svc1","expired_at":1740127928,"safe_point":456139133457530885}`},
		{Key: "/pd/0/keyspaces/service_safe_point/00003333/svc2", Value: `{"service_id":"svc2","expired_at":1740127928,"safe_point":456139133457530886,"keyspace_id":3333}`},
	}

	// Test storing
	func() {
		se, clean := newEtcdStorageEndpoint(t)
		defer clean()
		provider := se.GetGCStateProvider()
		err := provider.RunInGCStateTransaction(func(wb *GCStateWriteBatch) error {
			re.NoError(wb.SetGCSafePoint(constant.NullKeyspaceID, 456139133457530880))
			re.NoError(wb.SetGCSafePoint(1111, 456139133457530881))
			re.NoError(wb.SetTxnSafePoint(constant.NullKeyspaceID, 456139133457530882))
			re.NoError(wb.SetTxnSafePoint(2222, 456139133457530883))
			re.NoError(wb.SetGCBarrier(constant.NullKeyspaceID, NewGCBarrier("gc_worker", 456139133457530884, nil)))
			expirationTime := time.Unix(1740127928, 0)
			re.NoError(wb.SetGCBarrier(constant.NullKeyspaceID, NewGCBarrier("svc1", 456139133457530885, &expirationTime)))
			re.NoError(wb.SetGCBarrier(3333, NewGCBarrier("svc2", 456139133457530886, &expirationTime)))
			return nil
		})
		re.NoError(err)

		// A `RunInGCStateTransaction` operation will also cause an update to the revision key.
		expectedKeys := append([]kv.KeyValuePair{}, writableKvPairs...)
		expectedKeys = append(expectedKeys, kv.KeyValuePair{
			Key:   "/pd/0/gc/gc_state_revision",
			Value: "1",
		})

		slices.SortFunc(expectedKeys, func(lhs, rhs kv.KeyValuePair) int {
			if lhs.Key < rhs.Key {
				return -1
			}
			if lhs.Key == rhs.Key {
				return 0
			}
			return 1
		})

		keys, values, err := se.LoadRange("/", clientv3.GetPrefixRangeEnd("/"), 0)
		re.NoError(err)
		re.Len(keys, len(expectedKeys), "data length mismatches, expected kvpairs: %v, actual keys: %v, acutal values: %v", expectedKeys, keys, values)
		for i, key := range keys {
			value := values[i]
			re.Equal(expectedKeys[i].Key, key, "index: %d", i)
			re.Equal(expectedKeys[i].Value, value, "index: %d", i)
		}
	}()

	// The following data is only possible to be read by the current version, and might be written by old versions PD or
	// other components (e.g., tidb).
	readableKvPairs := []kv.KeyValuePair{
		// MinStartTS reported by TiDB
		{Key: "/tidb/server/minstartts/instance1", Value: "456139133457530887"},
		{Key: "/keyspaces/tidb/4444/tidb/server/minstartts/instance2", Value: "456139133457530888"},
	}

	// Test reading
	func() {
		se, clean := newEtcdStorageEndpoint(t)
		defer clean()
		provider := se.GetGCStateProvider()

		var allKvPairs []kv.KeyValuePair
		allKvPairs = append(allKvPairs, writableKvPairs...)
		allKvPairs = append(allKvPairs, readableKvPairs...)
		for _, kvPair := range allKvPairs {
			err := se.Save(kvPair.Key, kvPair.Value)
			re.NoError(err)
		}

		gcSafePoint, err := provider.LoadGCSafePoint(constant.NullKeyspaceID)
		re.NoError(err)
		re.Equal(uint64(456139133457530880), gcSafePoint)
		gcSafePoint, err = provider.LoadGCSafePoint(1111)
		re.NoError(err)
		re.Equal(uint64(456139133457530881), gcSafePoint)
		txnSafePoint, err := provider.LoadTxnSafePoint(constant.NullKeyspaceID)
		re.NoError(err)
		re.Equal(uint64(456139133457530882), txnSafePoint)
		txnSafePoint, err = provider.LoadTxnSafePoint(2222)
		re.NoError(err)
		re.Equal(uint64(456139133457530883), txnSafePoint)
		gcBarrier, err := provider.LoadGCBarrier(constant.NullKeyspaceID, "gc_worker")
		re.NoError(err)
		re.Equal(NewGCBarrier("gc_worker", 456139133457530884, nil), gcBarrier)
		gcBarrier, err = provider.LoadGCBarrier(constant.NullKeyspaceID, "svc1")
		re.NoError(err)
		expirationTime := time.Unix(1740127928, 0)
		re.Equal(NewGCBarrier("svc1", 456139133457530885, &expirationTime), gcBarrier)
		gcBarrier, err = provider.LoadGCBarrier(3333, "svc2")
		re.NoError(err)
		re.Equal(NewGCBarrier("svc2", 456139133457530886, &expirationTime), gcBarrier)

		key, minStartTS, err := provider.CompatibleLoadTiDBMinStartTS(constant.NullKeyspaceID)
		re.NoError(err)
		re.Equal("instance1", key)
		re.Equal(uint64(456139133457530887), minStartTS)
		key, minStartTS, err = provider.CompatibleLoadTiDBMinStartTS(4444)
		re.NoError(err)
		re.Equal("instance2", key)
		re.Equal(uint64(456139133457530888), minStartTS)

		keys, ssps, err := provider.CompatibleLoadAllServiceGCSafePoints(constant.NullKeyspaceID)
		re.NoError(err)
		re.Equal([]string{
			"/pd/0/gc/safe_point/service/gc_worker",
			"/pd/0/gc/safe_point/service/svc1",
		}, keys)
		re.Equal([]*ServiceSafePoint{
			{
				ServiceID:  "gc_worker",
				ExpiredAt:  math.MaxInt64,
				SafePoint:  456139133457530884,
				KeyspaceID: constant.NullKeyspaceID,
			},
			{
				ServiceID:  "svc1",
				ExpiredAt:  1740127928,
				SafePoint:  456139133457530885,
				KeyspaceID: constant.NullKeyspaceID,
			},
		}, ssps)
	}()
}
