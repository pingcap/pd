// Copyright 2017 TiKV Project Authors.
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

package kv

import (
	"context"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"
	"google.golang.org/grpc"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

func TestEtcd(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()

	kv := NewEtcdKVBase(client)
	testReadWrite(re, kv)
	testRange(re, kv)
	testSaveMultiple(re, kv, 20)
	testLoadConflict(re, kv)
	testRevisionLoadConflict(re, kv)
	testRunInTxnWithConditions(re, kv)
	testRawTxn(re, kv)
	t.Run("load-mod-revision", func(t *testing.T) {
		testTxnLoadModRevision(t, kv)
	})
	t.Run("load-large-json", func(t *testing.T) {
		testTxnLoadLargeJSON(t, kv)
	})
	t.Run("load-range-mod-revision", func(t *testing.T) {
		testTxnLoadRangeModRevision(t, kv)
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	re.ErrorIs(kv.RunInTxn(ctx, func(txn Txn) error {
		_, err := txn.Load("canceled-key")
		return err
	}), context.Canceled)
}

func TestPrefetch(t *testing.T) {
	re := require.New(t)
	var rpcs, pointReads, batchReads atomic.Int64
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, &etcdutil.TestEtcdClusterOptions{
		ClientCfgModifier: func(config *clientv3.Config) {
			config.DialOptions = append(config.DialOptions, grpc.WithChainUnaryInterceptor(
				func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
					invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
					if strings.HasPrefix(method, "/etcdserverpb.KV/") {
						rpcs.Add(1)
					}
					if method == "/etcdserverpb.KV/Range" {
						pointReads.Add(1)
					}
					if method == "/etcdserverpb.KV/Txn" {
						ops := req.(*etcdserverpb.TxnRequest).Success
						if len(ops) > 0 && ops[0].GetRequestRange() != nil {
							re.LessOrEqual(len(ops), etcdutil.MaxEtcdTxnOps)
							batchReads.Add(1)
						}
					}
					return invoker(ctx, method, req, reply, cc, opts...)
				},
			))
		},
	})
	defer clean()

	base := NewEtcdKVBase(client)
	keys := make([]string, etcdutil.MaxEtcdTxnOps+1)
	for i := range keys {
		keys[i] = "prefetch-" + strconv.Itoa(i)
	}
	bounded := keys[:etcdutil.MaxEtcdTxnOps]
	re.NoError(base.Save(bounded[0], "old"))
	pointReads.Store(0)
	batchReads.Store(0)
	re.NoError(base.RunInTxn(t.Context(), func(txn Txn) error {
		re.NoError(Prefetch(txn, bounded))
		for i, key := range bounded {
			value, err := txn.Load(key)
			re.NoError(err)
			if i == 0 {
				re.Equal("old", value)
			} else {
				re.Empty(value)
			}
		}
		return txn.Save("copy", "committed")
	}))
	re.Equal(int64(1), batchReads.Load())
	re.Zero(pointReads.Load(), "prefetched loads must not issue individual RPCs")

	for _, key := range bounded[:2] {
		re.ErrorIs(base.RunInTxn(t.Context(), func(txn Txn) error {
			re.NoError(Prefetch(txn, []string{key}))
			re.NoError(base.Save(key, "changed"))
			return txn.Save("copy", "must-not-commit")
		}), errs.ErrEtcdTxnConflict)
	}
	value, err := base.Load("copy")
	re.NoError(err)
	re.Equal("committed", value)

	for _, first := range []string{"load", "prefetch", "revision"} {
		for _, initial := range []string{"", "old"} {
			key := first + initial
			if initial != "" {
				re.NoError(base.Save(key, initial))
			}
			re.ErrorIs(base.RunInTxn(t.Context(), func(txn Txn) error {
				switch first {
				case "prefetch":
					re.NoError(Prefetch(txn, slices.Repeat([]string{key}, 256)))
				case "revision":
					_, _, err := txn.(RevisionTxn).LoadWithRevision(key)
					re.NoError(err)
				default:
					_, err := txn.Load(key)
					re.NoError(err)
				}
				re.NoError(base.Save(key, "changed"))
				re.NoError(Prefetch(txn, slices.Repeat([]string{key}, 256)))
				loaded, err := txn.Load(key)
				re.NoError(err)
				re.Equal(initial, loaded)
				re.Len(txn.(*etcdTxn).conditions, 1)
				return txn.Save("copy", "must-not-commit")
			}), errs.ErrEtcdTxnConflict)
		}
	}

	for _, read := range []string{"prefetch-only", "load", "load-with-revision"} {
		t.Run(read+"-same-value-rewrite", func(t *testing.T) {
			re := require.New(t)
			key := "prefetched-revision/" + read
			re.NoError(base.Save(key, "same"))
			pointReads.Store(0)
			re.ErrorIs(base.RunInTxn(t.Context(), func(txn Txn) error {
				re.NoError(Prefetch(txn, []string{key}))
				re.NoError(base.Save(key, "same"))
				switch read {
				case "load":
					value, err := txn.Load(key)
					re.NoError(err)
					re.Equal("same", value)
				case "load-with-revision":
					value, revision, err := txn.(RevisionTxn).LoadWithRevision(key)
					re.NoError(err)
					re.Equal("same", value)
					re.Positive(revision)
				}
				re.Len(txn.(*etcdTxn).conditions, 1)
				if read == "load-with-revision" {
					return txn.Save("copy", "must-not-commit")
				}
				return nil
			}), errs.ErrEtcdTxnConflict)
			re.Zero(pointReads.Load(), "prefetched loads must not issue individual RPCs")
		})
	}

	batchReads.Store(0)
	rpcs.Store(0)
	re.ErrorContains(base.RunInTxn(t.Context(), func(txn Txn) error {
		return Prefetch(txn, keys)
	}), "prefetch exceeds transaction comparison limit")
	re.Zero(rpcs.Load(), "reject oversized prefetch before any RPC")

	re.NoError(base.RunInTxn(t.Context(), func(txn Txn) error {
		re.NoError(Prefetch(txn, slices.Concat(bounded, bounded)))
		re.NoError(Prefetch(txn, bounded))
		re.Equal(int64(1), batchReads.Load())
		return txn.Save("copy", "bounded-commit")
	}))

	for _, prior := range []string{"load", "prefetch", "condition"} {
		t.Run(prior, func(t *testing.T) {
			re := require.New(t)
			var conditions []clientv3.Cmp
			if prior == "condition" {
				conditions = []clientv3.Cmp{clientv3.Compare(clientv3.CreateRevision("prior"), "=", 0)}
			}
			re.ErrorContains(base.RunInTxnWithConditions(t.Context(), conditions, func(txn Txn) error {
				switch prior {
				case "load":
					_, err := txn.Load("prior")
					re.NoError(err)
				case "prefetch":
					re.NoError(Prefetch(txn, []string{"prior"}))
				}
				return Prefetch(txn, bounded)
			}), "prefetch exceeds transaction comparison limit")
		})
	}
	value, err = base.Load("copy")
	re.NoError(err)
	re.Equal("bounded-commit", value)
}

func TestLevelDB(t *testing.T) {
	re := require.New(t)
	dir := t.TempDir()
	kv, err := NewLevelDBKV(dir)
	re.NoError(err)

	testReadWrite(re, kv)
	testRange(re, kv)
	testSaveMultiple(re, kv, 20)
	re.NoError(kv.Close())
}

func TestMemKV(t *testing.T) {
	re := require.New(t)
	kv := NewMemoryKV()
	testReadWrite(re, kv)
	testRange(re, kv)
	testSaveMultiple(re, kv, 20)
}

func testReadWrite(re *require.Assertions, kv Base) {
	v, err := kv.Load("key")
	re.NoError(err)
	re.Empty(v)
	err = kv.Save("key", "value")
	re.NoError(err)
	v, err = kv.Load("key")
	re.NoError(err)
	re.Equal("value", v)
	err = kv.Remove("key")
	re.NoError(err)
	v, err = kv.Load("key")
	re.NoError(err)
	re.Empty(v)
	err = kv.Remove("key")
	re.NoError(err)
}

func testRange(re *require.Assertions, kv Base) {
	keys := []string{
		"test-a", "test-a/a", "test-a/ab",
		"test", "test/a", "test/ab",
		"testa", "testa/a", "testa/ab",
	}
	for _, k := range keys {
		err := kv.Save(k, k)
		re.NoError(err)
	}
	sortedKeys := slices.Clone(keys)
	sort.Strings(sortedKeys)

	testCases := []struct {
		start, end string
		limit      int
		expect     []string
	}{
		{start: "", end: "\x00", limit: 100, expect: sortedKeys},
		{start: "a", end: "z", limit: 100, expect: sortedKeys},
		{start: "a", end: "z", limit: 3, expect: sortedKeys[:3]},
		{start: "testa", end: "z", limit: 3, expect: []string{"testa", "testa/a", "testa/ab"}},
		{start: "test/", end: clientv3.GetPrefixRangeEnd("test/"), limit: 100, expect: []string{"test/a", "test/ab"}},
		{start: "test-a/", end: clientv3.GetPrefixRangeEnd("test-a/"), limit: 100, expect: []string{"test-a/a", "test-a/ab"}},
		{start: "test", end: clientv3.GetPrefixRangeEnd("test"), limit: 100, expect: sortedKeys},
		{start: "test", end: clientv3.GetPrefixRangeEnd("test/"), limit: 100, expect: []string{"test", "test-a", "test-a/a", "test-a/ab", "test/a", "test/ab"}},
	}

	for _, testCase := range testCases {
		_, isEtcd := kv.(*etcdKVBase)
		if testCase.end == "\x00" && !isEtcd {
			continue
		}
		ks, vs, err := kv.LoadRange(testCase.start, testCase.end, testCase.limit)
		re.NoError(err)
		re.Equal(testCase.expect, ks)
		re.Equal(testCase.expect, vs)
	}
}

func testSaveMultiple(re *require.Assertions, kv Base, count int) {
	err := kv.RunInTxn(context.Background(), func(txn Txn) error {
		var saveErr error
		for i := range count {
			saveErr = txn.Save("key"+strconv.Itoa(i), "val"+strconv.Itoa(i))
			if saveErr != nil {
				return saveErr
			}
		}
		return nil
	})
	re.NoError(err)
	for i := range count {
		val, loadErr := kv.Load("key" + strconv.Itoa(i))
		re.NoError(loadErr)
		re.Equal("val"+strconv.Itoa(i), val)
	}
}

// testLoadConflict checks that on etcd, a write to a key read by Load changes
// its ModRevision and causes the reading transaction's commit to fail.
func testLoadConflict(re *require.Assertions, kv Base) {
	re.NoError(kv.Save("testKey", "initialValue"))
	// loader loads the test key value.
	loader := func(txn Txn) error {
		_, err := txn.Load("testKey")
		if err != nil {
			return err
		}
		return nil
	}
	// When no other writer, loader must succeed.
	re.NoError(kv.RunInTxn(context.Background(), loader))

	conflictLoader := func(txn Txn) error {
		_, err := txn.Load("testKey")
		// update key after load.
		re.NoError(kv.Save("testKey", "newValue"))
		if err != nil {
			return err
		}
		return nil
	}
	// When other writer exists, loader must error.
	re.Error(kv.RunInTxn(context.Background(), conflictLoader))
}

func testRunInTxnWithConditions(re *require.Assertions, kv *etcdKVBase) {
	const (
		conditionKey = "conditional-txn-guard"
		dataKey      = "conditional-txn-data"
	)
	re.NoError(kv.Save(conditionKey, "current"))
	re.NoError(kv.RunInTxnWithConditions(
		context.Background(),
		[]clientv3.Cmp{clientv3.Compare(clientv3.Value(conditionKey), "=", "current")},
		func(txn Txn) error {
			return txn.Save(dataKey, "committed")
		},
	))
	value, err := kv.Load(dataKey)
	re.NoError(err)
	re.Equal("committed", value)

	err = kv.RunInTxnWithConditions(
		context.Background(),
		[]clientv3.Cmp{clientv3.Compare(clientv3.Value(conditionKey), "=", "stale")},
		func(txn Txn) error {
			return txn.Save(dataKey, "must-not-commit")
		},
	)
	re.ErrorIs(err, errs.ErrEtcdTxnConflict)
	value, err = kv.Load(dataKey)
	re.NoError(err)
	re.Equal("committed", value)
}

func testRevisionLoadConflict(re *require.Assertions, kv *etcdKVBase) {
	const (
		key       = "revision-load-key"
		resultKey = "revision-load-result"
	)
	re.NoError(kv.Save(key, "value"))
	err := kv.RunInTxn(context.Background(), func(txn Txn) error {
		value, revision, err := txn.(RevisionTxn).LoadWithRevision(key)
		if err != nil {
			return err
		}
		re.Equal("value", value)
		re.Positive(revision)
		// Rewriting the same value changes only the revision. A revision-based
		// comparison must still reject the stale transaction.
		re.NoError(kv.Save(key, value))
		return txn.Save(resultKey, "must-not-commit")
	})
	re.ErrorIs(err, errs.ErrEtcdTxnConflict)
	value, err := kv.Load(resultKey)
	re.NoError(err)
	re.Empty(value)
}

func testTxnLoadModRevision(t *testing.T, kv *etcdKVBase) {
	for _, tc := range []struct {
		name    string
		initial string
		rewrite func(*require.Assertions, string)
	}{
		{"same-value", "A", func(re *require.Assertions, key string) {
			re.NoError(kv.Save(key, "A"))
		}},
		{"A-B-A", "A", func(re *require.Assertions, key string) {
			re.NoError(kv.Save(key, "B"))
			re.NoError(kv.Save(key, "A"))
		}},
		{"delete-recreate", "A", func(re *require.Assertions, key string) {
			re.NoError(kv.Remove(key))
			re.NoError(kv.Save(key, "A"))
		}},
		{"missing-then-insert", "", func(re *require.Assertions, key string) {
			re.NoError(kv.Save(key, "A"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			key := "load-mod-revision/" + tc.name
			if tc.initial != "" {
				re.NoError(kv.Save(key, tc.initial))
			}
			err := kv.RunInTxn(t.Context(), func(txn Txn) error {
				value, err := txn.Load(key)
				re.NoError(err)
				re.Equal(tc.initial, value)
				tc.rewrite(re, key)
				return txn.Save(key, "must-not-commit")
			})
			re.ErrorIs(err, errs.ErrEtcdTxnConflict)
			value, err := kv.Load(key)
			re.NoError(err)
			re.Equal("A", value)
		})
	}
}

func testTxnLoadLargeJSON(t *testing.T, kv *etcdKVBase) {
	re := require.New(t)
	const key = "load-large-json"
	// Either value fits within the default 1.5 MiB etcd request limit alone,
	// but the old value comparison and the new put would exceed it together.
	initial := `{"payload":"` + strings.Repeat("x", 1<<20) + `"}`
	expected := strings.TrimSuffix(initial, "}") + `,"updated":true}`
	re.NoError(kv.Save(key, initial))
	re.NoError(kv.RunInTxn(t.Context(), func(txn Txn) error {
		value, err := txn.Load(key)
		if err != nil {
			return err
		}
		return txn.Save(key, strings.TrimSuffix(value, "}")+`,"updated":true}`)
	}))
	value, err := kv.Load(key)
	re.NoError(err)
	re.Equal(expected, value)
}

func testTxnLoadRangeModRevision(t *testing.T, kv *etcdKVBase) {
	re := require.New(t)
	const prefix = "range-mod-revision/"
	re.NoError(kv.Save(prefix+"a", "A"))
	re.NoError(kv.Save(prefix+"b", "A"))
	re.NoError(kv.Save("range-mod-revision0", "outside prefix"))

	t.Run("unreturned-key-update", func(t *testing.T) {
		re := require.New(t)
		// Writing b after a makes a's ModRevision older than the range response's revision.
		re.NoError(kv.RunInTxn(t.Context(), func(txn Txn) error {
			keys, values, err := txn.LoadRange(prefix, "\x00", 1)
			re.NoError(err)
			re.Equal([]string{prefix + "a"}, keys)
			re.Equal([]string{"A"}, values)
			return kv.Save(prefix+"b", "B")
		}))
		re.NoError(kv.Save(prefix+"b", "A"))
	})

	for _, tc := range []struct {
		name         string
		limit        int
		wantKeys     []string
		rewriteKey   string
		intermediate string
	}{
		{
			name:       "same-value",
			limit:      1,
			wantKeys:   []string{prefix + "a"},
			rewriteKey: prefix + "a",
		},
		{
			name:         "A-B-A",
			wantKeys:     []string{prefix + "a", prefix + "b"},
			rewriteKey:   prefix + "b",
			intermediate: "B",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			err := kv.RunInTxn(t.Context(), func(txn Txn) error {
				keys, values, err := txn.LoadRange(prefix, "\x00", tc.limit)
				re.NoError(err)
				re.Equal(tc.wantKeys, keys)
				re.Len(values, len(keys))
				for _, value := range values {
					re.Equal("A", value)
				}
				if tc.intermediate != "" {
					re.NoError(kv.Save(tc.rewriteKey, tc.intermediate))
				}
				re.NoError(kv.Save(tc.rewriteKey, "A"))
				return txn.Remove(tc.rewriteKey)
			})
			re.ErrorIs(err, errs.ErrEtcdTxnConflict)
			value, err := kv.Load(tc.rewriteKey)
			re.NoError(err)
			re.Equal("A", value)
		})
	}
}

func TestTxnLoadRangeCancellation(t *testing.T) {
	const key = "cancel-range"
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, &etcdutil.TestEtcdClusterOptions{
		ClientCfgModifier: func(config *clientv3.Config) {
			config.DialOptions = append(config.DialOptions, grpc.WithChainUnaryInterceptor(
				func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
					invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
					if r, ok := req.(*etcdserverpb.RangeRequest); ok && string(r.Key) == key {
						cancel()
					}
					return invoker(ctx, method, req, reply, cc, opts...)
				},
			))
		},
	})
	defer clean()
	re := require.New(t)
	kv := NewEtcdKVBase(client)
	re.NoError(kv.Save(key, "value"))
	err := kv.RunInTxn(ctx, func(txn Txn) error {
		re.NoError(ctx.Err())
		keys, values, err := txn.LoadRange(key, "\x00", 1)
		re.ErrorIs(err, context.Canceled)
		re.Nil(keys)
		re.Nil(values)
		return err
	})
	re.ErrorIs(err, context.Canceled)
}

// nolint:unparam
func mustHaveKeys(re *require.Assertions, kv Base, prefix string, expected ...KeyValuePair) {
	keys, values, err := kv.LoadRange(prefix, clientv3.GetPrefixRangeEnd(prefix), 0)
	re.NoError(err)
	expectedKeys := make([]string, 0, len(expected))
	expectedValues := make([]string, 0, len(expected))
	for _, pair := range expected {
		expectedKeys = append(expectedKeys, pair.Key)
		expectedValues = append(expectedValues, pair.Value)
	}
	re.Equal(expectedKeys, keys)
	re.Equal(expectedValues, values)
}

func testRawTxn(re *require.Assertions, kv interface {
	Base
	RawTxnCapable
}) {
	// Test NotExists condition, putting in transaction.
	res, err := kv.CreateRawTxn().If(
		RawTxnCondition{
			Key:     "txn-k1",
			CmpType: RawTxnCmpNotExists,
		},
	).Then(
		RawTxnOp{
			Key:    "txn-k1",
			OpType: RawTxnOpPut,
			Value:  "v1",
		},
		RawTxnOp{
			Key:    "txn-k2",
			OpType: RawTxnOpPut,
			Value:  "v2",
		},
	).Else(
		RawTxnOp{
			Key:    "txn-unexpected",
			OpType: RawTxnOpPut,
			Value:  "unexpected",
		},
	).Commit()

	re.NoError(err)
	re.True(res.Succeeded)
	re.Len(res.Responses, 2)
	re.Empty(res.Responses[0].KeyValuePairs)
	re.Empty(res.Responses[1].KeyValuePairs)

	mustHaveKeys(re, kv, "txn-", KeyValuePair{Key: "txn-k1", Value: "v1"}, KeyValuePair{Key: "txn-k2", Value: "v2"})

	// Test Equal condition; reading in transaction.
	res, err = kv.CreateRawTxn().If(
		RawTxnCondition{
			Key:     "txn-k1",
			CmpType: RawTxnCmpEqual,
			Value:   "v1",
		},
	).Then(
		RawTxnOp{
			Key:    "txn-k2",
			OpType: RawTxnOpGet,
		},
	).Else(
		RawTxnOp{
			Key:    "txn-unexpected",
			OpType: RawTxnOpPut,
			Value:  "unexpected",
		},
	).Commit()

	re.NoError(err)
	re.True(res.Succeeded)
	re.Len(res.Responses, 1)
	re.Len(res.Responses[0].KeyValuePairs, 1)
	re.Equal("txn-k2", res.Responses[0].KeyValuePairs[0].Key)
	re.Equal("v2", res.Responses[0].KeyValuePairs[0].Value)
	initialRevision := res.Responses[0].KeyValuePairs[0].ModRevision
	re.Positive(initialRevision)
	mustHaveKeys(re, kv, "txn-", KeyValuePair{Key: "txn-k1", Value: "v1"}, KeyValuePair{Key: "txn-k2", Value: "v2"})

	// Test NotEqual condition, else branch, reading range in transaction, reading & writing mixed.
	res, err = kv.CreateRawTxn().If(
		RawTxnCondition{
			Key:     "txn-k1",
			CmpType: RawTxnCmpNotEqual,
			Value:   "v1",
		},
	).Then(
		RawTxnOp{
			Key:    "txn-unexpected",
			OpType: RawTxnOpPut,
			Value:  "unexpected",
		},
	).Else(
		RawTxnOp{
			Key:    "txn-k1",
			OpType: RawTxnOpGetRange,
			EndKey: "txn-k2\x00",
		},
		RawTxnOp{
			Key:    "txn-k3",
			OpType: RawTxnOpPut,
			Value:  "k3",
		},
	).Commit()

	re.NoError(err)
	re.False(res.Succeeded)
	re.Len(res.Responses, 2)
	re.Len(res.Responses[0].KeyValuePairs, 2)
	re.Equal([]KeyValuePair{{Key: "txn-k1", Value: "v1", ModRevision: initialRevision}, {Key: "txn-k2", Value: "v2", ModRevision: initialRevision}}, res.Responses[0].KeyValuePairs)
	re.Empty(res.Responses[1].KeyValuePairs)

	mustHaveKeys(re, kv, "txn-",
		KeyValuePair{Key: "txn-k1", Value: "v1"},
		KeyValuePair{Key: "txn-k2", Value: "v2"},
		KeyValuePair{Key: "txn-k3", Value: "k3"})

	// Test Exists condition, deleting, overwriting.
	res, err = kv.CreateRawTxn().If(
		RawTxnCondition{
			Key:     "txn-k1",
			CmpType: RawTxnCmpExists,
		},
	).Then(
		RawTxnOp{
			Key:    "txn-k1",
			OpType: RawTxnOpDelete,
		},
		RawTxnOp{
			Key:    "txn-k2",
			OpType: RawTxnOpPut,
			Value:  "v22",
		},
		// Delete not existing key.
		RawTxnOp{
			Key:    "txn-k4",
			OpType: RawTxnOpDelete,
		},
	).Else(
		RawTxnOp{
			Key:    "txn-unexpected",
			OpType: RawTxnOpPut,
			Value:  "unexpected",
		},
	).Commit()

	re.NoError(err)
	re.True(res.Succeeded)
	re.Len(res.Responses, 3)
	for _, item := range res.Responses {
		re.Empty(item.KeyValuePairs)
	}

	mustHaveKeys(re, kv, "txn-", KeyValuePair{Key: "txn-k2", Value: "v22"}, KeyValuePair{Key: "txn-k3", Value: "k3"})

	// Deleted keys can be regarded as not existing correctly.
	res, err = kv.CreateRawTxn().If(
		RawTxnCondition{
			Key:     "txn-k1",
			CmpType: RawTxnCmpNotExists,
		},
	).Then(
		RawTxnOp{
			Key:    "txn-k2",
			OpType: RawTxnOpDelete,
		},
		RawTxnOp{
			Key:    "txn-k3",
			OpType: RawTxnOpDelete,
		},
	).Commit()

	re.NoError(err)
	re.True(res.Succeeded)
	re.Len(res.Responses, 2)
	for _, item := range res.Responses {
		re.Empty(item.KeyValuePairs)
	}
	mustHaveKeys(re, kv, "txn-")

	// The following tests only check the correctness of the conditions.
	check := func(conditions []RawTxnCondition, shouldSuccess bool) {
		res, err := kv.CreateRawTxn().If(conditions...).Commit()
		re.NoError(err)
		re.Equal(shouldSuccess, res.Succeeded)
	}

	// "txn-k1" doesn't exist at this point.
	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpExists}}, false)
	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpNotExists}}, true)

	err = kv.Save("txn-k1", "v1")
	re.NoError(err)
	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpExists}}, true)
	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpNotExists}}, false)

	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpEqual, Value: "v1"}}, true)
	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpNotEqual, Value: "v1"}}, false)
	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpEqual, Value: "v2"}}, false)
	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpNotEqual, Value: "v2"}}, true)

	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpLess, Value: "v1"}}, false)
	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpLess, Value: "v0"}}, false)
	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpLess, Value: "v2"}}, true)

	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpGreater, Value: "v1"}}, false)
	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpGreater, Value: "v2"}}, false)
	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpGreater, Value: "v0"}}, true)

	// Test comparing with not-existing key.
	err = kv.Remove("txn-k1")
	re.NoError(err)
	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpEqual, Value: "v1"}}, false)
	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpNotEqual, Value: "v1"}}, false)
	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpLess, Value: "v1"}}, false)
	check([]RawTxnCondition{{Key: "txn-k1", CmpType: RawTxnCmpGreater, Value: "v1"}}, false)

	// Test the conditions are conjunctions.
	err = kv.Save("txn-k1", "v1")
	re.NoError(err)
	err = kv.Save("txn-k2", "v2")
	re.NoError(err)
	check([]RawTxnCondition{
		{Key: "txn-k1", CmpType: RawTxnCmpEqual, Value: "v1"},
		{Key: "txn-k2", CmpType: RawTxnCmpEqual, Value: "v2"},
	}, true)
	check([]RawTxnCondition{
		{Key: "txn-k1", CmpType: RawTxnCmpEqual, Value: "v1"},
		{Key: "txn-k2", CmpType: RawTxnCmpEqual, Value: "v0"},
	}, false)
	check([]RawTxnCondition{
		{Key: "txn-k1", CmpType: RawTxnCmpEqual, Value: "v0"},
		{Key: "txn-k2", CmpType: RawTxnCmpEqual, Value: "v2"},
	}, false)
	check([]RawTxnCondition{
		{Key: "txn-k1", CmpType: RawTxnCmpEqual, Value: "v0"},
		{Key: "txn-k2", CmpType: RawTxnCmpEqual, Value: "v0"},
	}, false)
}

func TestRawTxnModRevision(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	base := NewEtcdKVBase(client)
	ctx := context.Background()
	re.NoError(base.Save("routing", "group-a"))
	re.NoError(base.Save("unrelated", "newer"))
	response, err := base.CreateRawTxn().Then(RawTxnOp{Key: "routing", OpType: RawTxnOpGet}).Commit()
	re.NoError(err)
	re.True(response.Succeeded)
	re.Len(response.Responses, 1)
	re.Len(response.Responses[0].KeyValuePairs, 1)
	stored, err := client.Get(ctx, "routing")
	re.NoError(err)
	revision := stored.Kvs[0].ModRevision
	re.Less(revision, stored.Header.Revision)
	re.Equal(KeyValuePair{Key: "routing", Value: "group-a", ModRevision: revision}, response.Responses[0].KeyValuePairs[0])
	commit := func(key string) bool {
		res, err := base.CreateRawTxn().If(RawTxnCondition{Key: key, CmpType: RawTxnCmpModRevisionEqual, ModRevision: revision}).Then(
			RawTxnOp{Key: "safe-point", OpType: RawTxnOpPut, Value: "200"},
			RawTxnOp{Key: "barrier", OpType: RawTxnOpDelete},
		).Commit()
		re.NoError(err)
		return res.Succeeded
	}
	re.NoError(base.Save("barrier", "100"))
	re.True(commit("routing"))
	mustHaveKeys(re, base, "safe-point", KeyValuePair{Key: "safe-point", Value: "200"})
	mustHaveKeys(re, base, "barrier")
	for _, mutation := range []string{"same-value", "delete-recreate", "missing"} {
		t.Run(mutation, func(t *testing.T) {
			re := require.New(t)
			re.NoError(base.Save("safe-point", "50"))
			re.NoError(base.Save("barrier", "100"))
			stored, err := client.Get(ctx, "routing")
			re.NoError(err)
			revision = stored.Kvs[0].ModRevision
			switch mutation {
			case "same-value":
				re.NoError(base.Save("routing", "group-a"))
			case "delete-recreate":
				re.NoError(base.Remove("routing"))
				re.NoError(base.Save("routing", "group-a"))
			case "missing":
				re.NoError(base.Remove("routing"))
			}
			re.False(commit("routing"))
			mustHaveKeys(re, base, "safe-point", KeyValuePair{Key: "safe-point", Value: "50"})
			mustHaveKeys(re, base, "barrier", KeyValuePair{Key: "barrier", Value: "100"})
		})
	}
}

func TestRawTxnWithContext(t *testing.T) {
	started := make(chan struct{}, 1)
	blocked := false
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, &etcdutil.TestEtcdClusterOptions{
		ClientCfgModifier: func(config *clientv3.Config) {
			config.DialOptions = append(config.DialOptions, grpc.WithChainUnaryInterceptor(
				func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
					invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
					if method != "/etcdserverpb.KV/Txn" || !blocked {
						return invoker(ctx, method, req, reply, cc, opts...)
					}
					select {
					case started <- struct{}{}:
					default:
					}
					<-ctx.Done()
					return ctx.Err()
				},
			))
		},
	})
	defer clean()
	re := require.New(t)
	base := NewEtcdKVBase(client)
	var capable RawTxnWithContextCapable = base
	re.NoError(base.Save("context-key", "value"))
	re.NoError(base.Save("context-empty", ""))
	response, err := capable.CreateRawTxnWithContext(context.Background()).Then(
		RawTxnOp{Key: "context-key", OpType: RawTxnOpGet},
		RawTxnOp{Key: "context-missing", OpType: RawTxnOpGet},
		RawTxnOp{Key: "context-empty", OpType: RawTxnOpGet},
	).Commit()
	re.NoError(err)
	re.True(response.Succeeded)
	re.Len(response.Responses, 3)
	stored, err := client.Get(context.Background(), "context-key")
	re.NoError(err)
	re.Positive(stored.Kvs[0].ModRevision)
	re.Equal([]KeyValuePair{{Key: "context-key", Value: "value", ModRevision: stored.Kvs[0].ModRevision}}, response.Responses[0].KeyValuePairs)
	re.Empty(response.Responses[1].KeyValuePairs)
	stored, err = client.Get(context.Background(), "context-empty")
	re.NoError(err)
	re.Positive(stored.Kvs[0].ModRevision)
	re.Equal([]KeyValuePair{{Key: "context-empty", Value: "", ModRevision: stored.Kvs[0].ModRevision}}, response.Responses[2].KeyValuePairs)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = capable.CreateRawTxnWithContext(ctx).Then(RawTxnOp{Key: "context-key", OpType: RawTxnOpGet}).Commit()
	re.ErrorIs(err, context.Canceled)

	blocked = true
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := capable.CreateRawTxnWithContext(ctx).Then(RawTxnOp{Key: "context-key", OpType: RawTxnOpGet}).Commit()
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("read did not start")
	}
	cancel()
	select {
	case err := <-done:
		re.ErrorIs(err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("read ignored cancellation")
	}
}

func TestRawTxnWithContextInvalidResponse(t *testing.T) {
	var corrupt func(*etcdserverpb.TxnResponse)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, &etcdutil.TestEtcdClusterOptions{
		ClientCfgModifier: func(config *clientv3.Config) {
			config.DialOptions = append(config.DialOptions, grpc.WithChainUnaryInterceptor(
				func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
					invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
					err := invoker(ctx, method, req, reply, cc, opts...)
					if err == nil && method == "/etcdserverpb.KV/Txn" && corrupt != nil {
						corrupt(reply.(*etcdserverpb.TxnResponse))
					}
					return err
				},
			))
		},
	})
	defer clean()
	base := NewEtcdKVBase(client)
	require.NoError(t, base.Save("response-key", "value"))
	cases := []struct {
		name    string
		corrupt func(*etcdserverpb.TxnResponse)
	}{
		{"missing", func(resp *etcdserverpb.TxnResponse) { resp.Responses = nil }},
		{"extra", func(resp *etcdserverpb.TxnResponse) { resp.Responses = append(resp.Responses, resp.Responses[0]) }},
		{"wrong type", func(resp *etcdserverpb.TxnResponse) {
			resp.Responses[0].Response = &etcdserverpb.ResponseOp_ResponsePut{ResponsePut: &etcdserverpb.PutResponse{}}
		}},
	}
	for _, branch := range []string{"then", "else"} {
		for _, tc := range cases {
			t.Run(branch+"/"+tc.name, func(t *testing.T) {
				corrupt = tc.corrupt
				txn := base.CreateRawTxnWithContext(context.Background())
				op := RawTxnOp{Key: "response-key", OpType: RawTxnOpGet}
				if branch == "then" {
					txn = txn.Then(op)
				} else {
					txn = txn.If(RawTxnCondition{Key: "response-key", CmpType: RawTxnCmpNotExists}).Else(op)
				}
				_, err := txn.Commit()
				require.ErrorIs(t, err, errs.ErrEtcdTxnResponse)
			})
		}
	}
}
