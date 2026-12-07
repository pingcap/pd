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

package rule

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/goleak"
	"go.uber.org/zap"
	"google.golang.org/grpc"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/checker"
	"github.com/tikv/pd/pkg/schedule/labeler"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

const (
	rulesNum                    = 16384
	ruleSnapshotBenchmarkRules  = 1_000_000
	ruleSnapshotBenchmarkTxnOps = 10_000
)

func TestLoadLargeRules(t *testing.T) {
	re := require.New(t)
	ctx, client, clean := prepare(t, true)
	defer clean()
	fixture := newRuleWatcherTestFixture(ctx, t)
	runWatcherLoadLabelRule(ctx, re, client, fixture.checkerController)
}

func TestRegionLabelWatcherEvictsExpiredRule(t *testing.T) {
	re := require.New(t)
	ctx, client, clean := prepare(t, false)
	defer clean()

	fixture := newRuleWatcherTestFixture(ctx, t)
	regionLabeler := fixture.cluster.GetRegionLabeler()
	watchCtx, cancel := context.WithCancel(ctx)
	rw := &Watcher{
		ctx:                   watchCtx,
		cancel:                cancel,
		regionLabelPathPrefix: keypath.RegionLabelPathPrefix(),
		etcdClient:            client,
		checkerController:     fixture.checkerController,
		regionLabeler:         regionLabeler,
	}
	defer rw.Close()

	putRule := func(id, start, end, startAt string) {
		rule := &labeler.LabelRule{
			ID:       id,
			Labels:   []labeler.RegionLabel{{Key: "schedule", Value: "deny", TTL: "1h", StartAt: startAt}},
			RuleType: labeler.KeyRange,
			Data:     labeler.MakeKeyRanges(start, end),
		}
		value, err := json.Marshal(rule)
		re.NoError(err)
		_, err = client.Put(ctx, keypath.RegionLabelKeyPath(id), string(value))
		re.NoError(err)
	}
	now := time.Now().Format(time.UnixDate)
	expired := time.Now().Add(-2 * time.Hour).Format(time.UnixDate)
	// The expired rule sorts before the valid rules in the initial snapshot.
	putRule("already-expired", "01", "02", expired)
	putRule("affinity_group_extra", "03", "04", now)
	putRule("updated", "05", "06", now)
	re.NoError(rw.initializeRegionLabelWatcher())
	re.Nil(regionLabeler.GetLabelRule("already-expired"))
	re.NotNil(regionLabeler.GetLabelRule("affinity_group_extra"))
	re.NotNil(regionLabeler.GetLabelRule("updated"))

	putRule("updated", "05", "06", expired)
	testutil.Eventually(re, func() bool {
		return regionLabeler.GetLabelRule("updated") == nil
	})
	re.Empty(regionLabeler.GetSplitKeys([]byte{0x04}, []byte{0x07}))
	re.NotNil(regionLabeler.GetLabelRule("affinity_group_extra"))
	for _, id := range []string{"already-expired", "updated"} {
		resp, err := client.Get(ctx, keypath.RegionLabelKeyPath(id))
		re.NoError(err)
		re.Len(resp.Kvs, 1)
	}
}

func TestRegionLabelWatcherRechecksExpiredIndexedRanges(t *testing.T) {
	const ruleID = "cached-ttl"
	oldRange := [2][]byte{{0x12}, {0x56}}
	narrowRange := [2][]byte{{0x23}, {0x45}}
	for _, event := range []string{"delete", "expired-put", "narrower-put"} {
		t.Run(event, func(t *testing.T) {
			re := require.New(t)
			ctx, client, clean := prepare(t, false)
			defer clean()

			fixture := newRuleWatcherTestFixture(ctx, t)
			regionLabeler, err := labeler.NewRegionLabeler(ctx, fixture.storage, time.Hour)
			re.NoError(err)
			watcherCtx, cancel := context.WithCancel(ctx)
			rw := &Watcher{
				ctx:                   watcherCtx,
				cancel:                cancel,
				regionLabelPathPrefix: keypath.RegionLabelPathPrefix(),
				etcdClient:            client,
				checkerController:     fixture.checkerController,
				regionLabeler:         regionLabeler,
			}
			defer rw.Close()

			rule := &labeler.LabelRule{
				ID:       ruleID,
				Labels:   []labeler.RegionLabel{{Key: "zone", Value: "test"}},
				RuleType: labeler.KeyRange,
				Data:     labeler.MakeKeyRanges("12", "56"),
			}
			ruleKey := keypath.RegionLabelKeyPath(ruleID)
			putRule := func(rule *labeler.LabelRule) {
				value, err := json.Marshal(rule)
				re.NoError(err)
				_, err = client.Put(ctx, ruleKey, string(value))
				re.NoError(err)
			}
			putRule(rule)
			re.NoError(rw.initializeRegionLabelWatcher())
			fixture.checkerController.ClearSuspectKeyRanges()

			rule.Labels[0].TTL = "1s"
			value, err := json.Marshal(rule)
			re.NoError(err)
			cachedRule, err := labeler.NewLabelRuleFromJSON(value)
			re.NoError(err)
			regionLabeler.Lock()
			_, err = regionLabeler.SetLabelRuleLocked(cachedRule)
			regionLabeler.Unlock()
			re.NoError(err)
			testutil.Eventually(re, func() bool { return regionLabeler.GetLabelRule(ruleID) == nil })
			re.Equal(oldRange[:], regionLabeler.GetSplitKeys(nil, nil))

			wantRanges := [][2][]byte{oldRange}
			var wantSplits [][]byte
			switch event {
			case "delete":
				resp, err := client.Delete(ctx, ruleKey)
				re.NoError(err)
				re.EqualValues(1, resp.Deleted)
			case "expired-put":
				putRule(cachedRule)
			case "narrower-put":
				rule.Labels[0].TTL = ""
				rule.Data = labeler.MakeKeyRanges("23", "45")
				putRule(rule)
				wantRanges = append(wantRanges, narrowRange)
				wantSplits = narrowRange[:]
			}

			var gotRanges [][2][]byte
			testutil.Eventually(re, func() bool {
				for keyRange, ok := fixture.checkerController.PopOneSuspectKeyRange(); ok; keyRange, ok = fixture.checkerController.PopOneSuspectKeyRange() {
					gotRanges = append(gotRanges, keyRange)
				}
				return len(gotRanges) >= len(wantRanges)
			})
			re.ElementsMatch(wantRanges, gotRanges)
			re.ElementsMatch(wantSplits, regionLabeler.GetSplitKeys(nil, nil))
		})
	}
}

func TestRegionLabelWatcherReloadsAfterCompaction(t *testing.T) {
	re := require.New(t)
	ctx, client, clean := prepare(t, false)
	defer clean()

	fixture := newRuleWatcherTestFixture(ctx, t)
	regionLabeler, err := labeler.NewRegionLabeler(ctx, fixture.storage, time.Hour)
	re.NoError(err)

	watchStarted := make(chan struct{})
	allowWatch := make(chan struct{})
	notifyWatchStarted := sync.OnceFunc(func() { close(watchStarted) })
	gateWatch := func(ctx context.Context, desc *grpc.StreamDesc, conn *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		notifyWatchStarted()
		select {
		case <-allowWatch:
			return streamer(ctx, desc, conn, method, opts...)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	watchClient, err := clientv3.New(clientv3.Config{
		Endpoints:   client.Endpoints(),
		DialTimeout: etcdutil.DefaultRequestTimeout,
		DialOptions: []grpc.DialOption{grpc.WithChainStreamInterceptor(gateWatch)},
	})
	re.NoError(err)
	defer func() { re.NoError(watchClient.Close()) }()

	watcherCtx, cancel := context.WithCancel(ctx)
	rw := &Watcher{
		ctx:                   watcherCtx,
		cancel:                cancel,
		regionLabelPathPrefix: keypath.RegionLabelPathPrefix(),
		etcdClient:            watchClient,
		checkerController:     fixture.checkerController,
		regionLabeler:         regionLabeler,
	}
	defer rw.Close()

	makeRule := func(id string, ranges ...string) *labeler.LabelRule {
		return &labeler.LabelRule{
			ID:       id,
			Labels:   []labeler.RegionLabel{{Key: "zone", Value: "test"}},
			RuleType: labeler.KeyRange,
			Data:     labeler.MakeKeyRanges(ranges...),
		}
	}
	putRule := func(rule *labeler.LabelRule) {
		value, err := json.Marshal(rule)
		re.NoError(err)
		_, err = client.Put(ctx, keypath.RegionLabelKeyPath(rule.ID), string(value))
		re.NoError(err)
	}
	keepRule := makeRule("compaction-keep", "1234", "5678")
	deleteRule := makeRule("compaction-delete", "9abc", "def0")
	expireRule := makeRule("compaction-expire", "def0", "ffff")
	putRule(keepRule)
	putRule(deleteRule)
	putRule(expireRule)
	logFile := testutil.InitTempFileLogger(t, "info")
	re.NoError(rw.initializeRegionLabelWatcher())
	re.Len(regionLabeler.GetAllLabelRules(), 3)

	select {
	case <-watchStarted:
	case <-time.After(etcdutil.DefaultRequestTimeout):
		t.Fatal("region label watch RPC did not start")
	}

	updatedKeepRule := makeRule(keepRule.ID, "1234", "5678", "9abc", "def0")
	putRule(updatedKeepRule)
	expireRule.Labels[0].TTL = "1h"
	expireRule.Labels[0].StartAt = time.Now().Add(-2 * time.Hour).Format(time.UnixDate)
	putRule(expireRule)
	deleteResp, err := client.Delete(ctx, keypath.RegionLabelKeyPath(deleteRule.ID))
	re.NoError(err)
	_, err = client.Compact(ctx, deleteResp.Header.Revision)
	re.NoError(err)
	close(allowWatch)

	testutil.Eventually(re, func() bool {
		updated := regionLabeler.GetLabelRule(keepRule.ID)
		return updated != nil && len(updated.GetKeyRanges()) == 2 &&
			regionLabeler.GetLabelRule(deleteRule.ID) == nil && regionLabeler.GetLabelRule(expireRule.ID) == nil
	}, testutil.WithWaitFor(2*etcdutil.WatchChTimeoutDuration))
	contents, err := os.ReadFile(logFile)
	re.NoError(err)
	compactionLogged := false
	for line := range strings.SplitSeq(string(contents), "\n") {
		if strings.Contains(line, "required revision has been compacted, reload from etcd in watch loop") &&
			strings.Contains(line, "scheduling-region-label-watcher") {
			compactionLogged = true
			break
		}
	}
	re.True(compactionLogged, "the region label watcher must take the compaction reload branch")

	liveRule := makeRule("compaction-live", "4321", "8765")
	putRule(liveRule)
	testutil.Eventually(re, func() bool {
		return regionLabeler.GetLabelRule(liveRule.ID) != nil
	})
}

func TestRegionLabelWatcherClearsAffinityCache(t *testing.T) {
	re := require.New(t)
	ctx, client, clean := prepare(t, false)
	defer clean()

	fixture := newRuleWatcherTestFixture(ctx, t)
	affinityManager := fixture.cluster.GetAffinityManager()
	watcherCtx, cancel := context.WithCancel(ctx)
	rw := &Watcher{
		ctx:                   watcherCtx,
		cancel:                cancel,
		regionLabelPathPrefix: keypath.RegionLabelPathPrefix(),
		etcdClient:            client,
		checkerController:     fixture.checkerController,
		regionLabeler:         fixture.cluster.GetRegionLabeler(),
		affinityManager:       affinityManager,
	}
	defer rw.Close()

	const groupID = "g"
	oldRange := keyutil.KeyRange{StartKey: []byte("a"), EndKey: []byte("b")}
	otherRange := keyutil.KeyRange{StartKey: []byte("c"), EndKey: []byte("d")}
	makeRule := func(ranges ...keyutil.KeyRange) []byte {
		value, err := json.Marshal(affinity.MakeLabelRule(affinity.GroupKeyRanges{GroupID: groupID, KeyRanges: ranges}))
		re.NoError(err)
		return value
	}
	ruleKey := keypath.RegionLabelKeyPath(affinity.GetLabelRuleID(groupID))
	_, err := client.Put(ctx, ruleKey, string(makeRule(oldRange, otherRange)))
	re.NoError(err)
	re.NoError(rw.initializeRegionLabelWatcher())
	affinityManager.SyncGroupFromEtcd(&affinity.Group{ID: groupID, LeaderStoreID: 1, VoterStoreIDs: []uint64{1}})
	// The affinity label watcher applies the same rule to the Manager.
	initialRule, err := labeler.NewLabelRuleFromJSON(makeRule(oldRange, otherRange))
	re.NoError(err)
	re.NoError(affinityManager.SyncKeyRangesFromEtcd(initialRule))
	affinityManager.RestoreAffinityGroup(groupID)
	fixture.cluster.AddLeaderRegionWithRange(100, "a", "b", 1)
	region := fixture.cluster.GetRegion(100)

	// The affinity label watcher removes oldRange before the region label watcher.
	newRule := makeRule(otherRange)
	labelRule, err := labeler.NewLabelRuleFromJSON(newRule)
	re.NoError(err)
	re.NoError(affinityManager.SyncKeyRangesFromEtcd(labelRule))
	group, _ := affinityManager.GetAndCacheRegionAffinityGroupState(region)
	re.NotNil(group, "the region labeler still has the old label rule")
	re.Equal(1, affinityManager.GetAffinityGroupState(groupID).RegionCount)

	_, err = client.Put(ctx, ruleKey, string(newRule))
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		return affinityManager.GetAffinityGroupState(groupID).RegionCount == 0
	})
	group, _ = affinityManager.GetAndCacheRegionAffinityGroupState(region)
	re.Nil(group)
}

func BenchmarkLoadLargeRules(b *testing.B) {
	re := require.New(b)
	ctx, client, clean := prepare(b, true)
	defer clean()
	fixture := newRuleWatcherTestFixture(ctx, b)

	// Resets the timer to ignore initialization time in the benchmark

	for b.Loop() {
		runWatcherLoadLabelRule(ctx, re, client, fixture.checkerController)
	}
}

func runWatcherLoadLabelRule(
	ctx context.Context,
	re *require.Assertions,
	client *clientv3.Client,
	checkerController *checker.Controller,
) {
	storage := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	labelerManager, err := labeler.NewRegionLabeler(ctx, storage, time.Hour)
	re.NoError(err)
	ctx, cancel := context.WithCancel(ctx)
	rw := &Watcher{
		ctx:                   ctx,
		cancel:                cancel,
		rulesPathPrefix:       keypath.RulesPathPrefix(),
		ruleGroupPathPrefix:   keypath.RuleGroupPathPrefix(),
		regionLabelPathPrefix: keypath.RegionLabelPathPrefix(),
		etcdClient:            client,
		ruleStorage:           storage,
		checkerController:     checkerController,
		regionLabeler:         labelerManager,
	}
	err = rw.initializeRegionLabelWatcher()
	re.NoError(err)
	re.Len(labelerManager.GetAllLabelRules(), rulesNum)
	cancel()
}

func prepare(t testing.TB, loadLabelRules bool) (context.Context, *clientv3.Client, func()) {
	return prepareWithEtcdConfig(t, loadLabelRules, nil)
}

func prepareWithEtcdConfig(
	t testing.TB,
	loadLabelRules bool,
	configure func(*embed.Config),
) (context.Context, *clientv3.Client, func()) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	cfg := etcdutil.NewTestEtcdConfig()
	if configure != nil {
		configure(cfg)
	}
	cfg.Dir = t.TempDir()
	re.NoError(os.RemoveAll(cfg.Dir))
	etcd, err := embed.StartEtcd(cfg)
	re.NoError(err)
	var client *clientv3.Client
	var cleanupOnce sync.Once
	cleanup := func() {
		cleanupOnce.Do(func() {
			cancel()
			if client != nil {
				if err := client.Close(); err != nil {
					t.Errorf("close etcd client: %v", err)
				}
			}
			etcd.Close()
		})
	}
	t.Cleanup(cleanup)
	client, err = etcdutil.CreateEtcdClient(nil, cfg.ListenClientUrls, etcdutil.TestEtcdClientPurpose, true)
	re.NoError(err)
	<-etcd.Server.ReadyNotify()

	if loadLabelRules {
		ops := make([]clientv3.Op, 0, etcdutil.MaxEtcdTxnOps)
		for i := 1; i < rulesNum+1; i++ {
			rule := keyspace.MakeTxnLabelRule(uint32(i))
			value, err := json.Marshal(rule)
			re.NoError(err)
			key := keypath.RegionLabelKeyPath(rule.ID)
			ops = append(ops, clientv3.OpPut(key, string(value)))
			if len(ops) == etcdutil.MaxEtcdTxnOps {
				_, err = client.Txn(ctx).Then(ops...).Commit()
				re.NoError(err)
				ops = ops[:0]
			}
		}
		if len(ops) > 0 {
			_, err = client.Txn(ctx).Then(ops...).Commit()
			re.NoError(err)
		}
	}

	return ctx, client, cleanup
}

// BenchmarkRuleSnapshotKeyScan compares the current paginated scan with and
// without local-rule-derived range bounds against a one-shot keys-only scan.
// Use -benchtime=1x because preparing the one-million-rule snapshot is costly.
func BenchmarkRuleSnapshotKeyScan(b *testing.B) {
	ctx, client, clean := prepareWithEtcdConfig(b, false, func(cfg *embed.Config) {
		cfg.MaxTxnOps = ruleSnapshotBenchmarkTxnOps
		cfg.LogLevel = "error"
	})
	defer clean()

	prefix := keypath.RulesPathPrefix()
	rangeEnds := make([]string, 0, ruleSnapshotBenchmarkRules/int(ruleSnapshotScanBatchSize))
	ops := make([]clientv3.Op, 0, ruleSnapshotBenchmarkTxnOps)
	var snapshotRevision int64
	commit := func() {
		resp, err := client.Txn(ctx).Then(ops...).Commit()
		require.NoError(b, err)
		snapshotRevision = resp.Header.Revision
		ops = ops[:0]
	}
	for i := range ruleSnapshotBenchmarkRules {
		key := fmt.Sprintf("%s67-%016x", prefix, i)
		if i > 0 && i%int(ruleSnapshotScanBatchSize) == 0 {
			rangeEnds = append(rangeEnds, key)
		}
		ops = append(ops, clientv3.OpPut(key, "{}"))
		if len(ops) == ruleSnapshotBenchmarkTxnOps {
			commit()
		}
	}
	if len(ops) > 0 {
		commit()
	}

	rw := &Watcher{etcdClient: client}
	runPaged := func(b *testing.B, rangeEnds []string) {
		b.ReportAllocs()
		for b.Loop() {
			scanned := 0
			revision, err := rw.scanRuleSnapshotKeys(
				ctx, prefix, rangeEnds, snapshotRevision,
				ruleSnapshotScanBatchSize, int(ruleSnapshotProcessBatchSize),
				func(batch []*mvccpb.KeyValue, _ int64) error {
					scanned += len(batch)
					return nil
				})
			require.NoError(b, err)
			require.Equal(b, snapshotRevision, revision)
			require.Equal(b, ruleSnapshotBenchmarkRules, scanned)
		}
	}

	b.Run("paged/empty-local", func(b *testing.B) {
		runPaged(b, nil)
	})
	b.Run("paged/matching-local", func(b *testing.B) {
		runPaged(b, rangeEnds)
	})
	b.Run("one-shot", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			resp, err := etcdutil.EtcdKVGetWithContext(
				ctx,
				client,
				prefix,
				clientv3.WithRange(clientv3.GetPrefixRangeEnd(prefix)),
				clientv3.WithKeysOnly(),
				clientv3.WithRev(snapshotRevision),
			)
			require.NoError(b, err)
			require.Len(b, resp.Kvs, ruleSnapshotBenchmarkRules)
		}
	})
}

func TestAdjustRuleSnapshotScanBatchSize(t *testing.T) {
	re := require.New(t)
	minimum := ruleSnapshotProcessBatchSize
	re.Equal(int64(100000), adjustRuleSnapshotScanBatchSize(50000, minimum, 1024*1024))
	re.Equal(int64(100000), adjustRuleSnapshotScanBatchSize(100000, minimum, 1024*1024))
	re.Equal(int64(50000), adjustRuleSnapshotScanBatchSize(100000, minimum, 5*1024*1024))
	re.Equal(int64(25000), adjustRuleSnapshotScanBatchSize(50000, minimum, 5*1024*1024))
	re.Equal(minimum, adjustRuleSnapshotScanBatchSize(minimum, minimum, 5*1024*1024))
	re.Equal(int64(50000), adjustRuleSnapshotScanBatchSize(50000, minimum, 3*1024*1024))
}

func TestScanRuleSnapshotKeyRanges(t *testing.T) {
	re := require.New(t)
	ctx, client, clean := prepare(t, false)
	defer clean()

	prefix := keypath.RulesPathPrefix()
	keys := []string{
		prefix + "a",
		prefix + "aa",
		prefix + "aaa",
		prefix + "aaaa",
		prefix + "aaaaa",
		prefix + "c",
	}
	ops := make([]clientv3.Op, 0, len(keys))
	for _, key := range keys {
		ops = append(ops, clientv3.OpPut(key, "value"))
	}
	resp, err := client.Txn(ctx).Then(ops...).Commit()
	re.NoError(err)

	rw := &Watcher{etcdClient: client}
	var loaded []string
	callbackCount := 0
	revision, err := rw.scanRuleSnapshotKeys(ctx, prefix, []string{prefix + "b"}, 0, 4, 2,
		func(batch []*mvccpb.KeyValue, _ int64) error {
			re.LessOrEqual(len(batch), 2)
			for _, item := range batch {
				loaded = append(loaded, string(item.Key))
			}
			if callbackCount == 0 {
				_, err := client.Txn(ctx).Then(
					clientv3.OpDelete(prefix+"c"),
					clientv3.OpPut(prefix+"d", "new"),
				).Commit()
				if err != nil {
					return err
				}
			}
			callbackCount++
			return nil
		})
	re.NoError(err)
	re.Equal(resp.Header.Revision, revision)
	re.Equal(keys, loaded)
	re.Greater(callbackCount, 2)
}

func TestRuleWatcherAllowsEmptyInitialSnapshot(t *testing.T) {
	re := require.New(t)
	ctx, client, clean := prepare(t, false)
	defer clean()

	storage := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	ruleManager := placement.NewRuleManager(ctx, storage, nil, nil)
	re.NoError(ruleManager.Initialize(3, nil, "", true))
	watchCtx, cancel := context.WithCancel(ctx)
	rw := &Watcher{
		ctx:                 watchCtx,
		cancel:              cancel,
		rulesPathPrefix:     keypath.RulesPathPrefix(),
		ruleGroupPathPrefix: keypath.RuleGroupPathPrefix(),
		etcdClient:          client,
		ruleStorage:         storage,
		ruleManager:         ruleManager,
	}
	defer rw.Close()

	re.NoError(rw.initializeRuleWatcher())
	re.Zero(ruleManager.GetRulesCount())
}

func TestWatcherLogRedact(t *testing.T) {
	const startKey, endKey = "7365637265742d7374617274", "7365637265742d7a"
	ctx, client, clean := prepare(t, false)
	defer clean()

	for _, mode := range []struct {
		name string
		typ  logutil.RedactInfoLogType
	}{
		{"off", logutil.RedactInfoLogOFF},
		{"on", logutil.RedactInfoLogON},
		{"marker", logutil.RedactInfoLogMarker},
	} {
		t.Run(mode.name, func(t *testing.T) {
			re := require.New(t)
			_, err := client.Delete(ctx, keypath.RuleCommonPathPrefix(), clientv3.WithPrefix())
			re.NoError(err)
			_, err = client.Delete(ctx, keypath.RegionLabelPathPrefix(), clientv3.WithPrefix())
			re.NoError(err)

			fname := testutil.InitTempFileLogger(t, "debug")
			var (
				lg    *zap.Logger
				props *log.ZapProperties
			)
			re.NoError(logutil.SetupLogger(&log.Config{}, &lg, &props, mode.typ))
			t.Cleanup(func() {
				re.NoError(logutil.SetupLogger(&log.Config{}, &lg, &props, logutil.RedactInfoLogOFF))
			})
			readLog := func() string {
				output, err := os.ReadFile(fname)
				re.NoError(err)
				return string(output)
			}

			watchCtx, cancel := context.WithCancel(ctx)
			t.Cleanup(cancel)
			fixture := newRuleWatcherTestFixture(watchCtx, t)
			regionLabeler, err := labeler.NewRegionLabeler(watchCtx, fixture.storage, time.Hour)
			re.NoError(err)
			rule := &placement.Rule{
				GroupID: "redact", ID: "placement", Role: placement.Learner, Count: 1,
				StartKeyHex: startKey, EndKeyHex: endKey,
			}
			labelRule := &labeler.LabelRule{
				ID: "redact-label", Labels: []labeler.RegionLabel{{Key: "k", Value: "v"}},
				RuleType: labeler.KeyRange, Data: labeler.MakeKeyRanges(startKey, endKey),
			}
			labelJSON, err := json.Marshal(labelRule)
			re.NoError(err)
			defaultRule := fixture.ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
			_, err = client.Txn(ctx).Then(
				clientv3.OpPut(keypath.RuleKeyPath(defaultRule.StoreKey()), defaultRule.String()),
				clientv3.OpPut(keypath.RuleKeyPath(rule.StoreKey()), rule.String()),
				clientv3.OpPut(keypath.RegionLabelKeyPath(labelRule.ID), string(labelJSON)),
			).Commit()
			re.NoError(err)
			watcher, err := NewWatcher(watchCtx, client, fixture.storage, fixture.checkerController, fixture.ruleManager, regionLabeler, nil)
			re.NoError(err)
			closeWatcher := sync.OnceFunc(watcher.Close)
			t.Cleanup(closeWatcher)
			re.Equal(startKey, fixture.ruleManager.GetRule(rule.GroupID, rule.ID).StartKeyHex)
			re.Equal(endKey, regionLabeler.GetLabelRule(labelRule.ID).GetKeyRanges()[0].EndKeyHex)

			// Exercise live updates as well as the initial snapshot logs.
			rule.Count, labelRule.Index = 2, 1
			labelJSON, err = json.Marshal(labelRule)
			re.NoError(err)
			_, err = client.Txn(ctx).Then(
				clientv3.OpPut(keypath.RuleKeyPath(rule.StoreKey()), rule.String()),
				clientv3.OpPut(keypath.RegionLabelKeyPath(labelRule.ID), string(labelJSON)),
			).Commit()
			re.NoError(err)
			testutil.Eventually(re, func() bool {
				return fixture.ruleManager.GetRule(rule.GroupID, rule.ID).Count == 2 &&
					regionLabeler.GetLabelRule(labelRule.ID).Index == 1
			})

			closeWatcher()

			output := readLog()
			for _, msg := range []string{"update placement rule", "update region label rule", "put successfully in watch loop when loading", "put successfully in watch loop"} {
				re.Contains(output, msg)
			}
			for _, key := range []string{startKey, endKey} {
				if mode.typ == logutil.RedactInfoLogON {
					re.NotContains(output, key)
				} else {
					re.Contains(output, key)
				}
			}
			switch mode.typ {
			case logutil.RedactInfoLogON:
				re.Contains(output, "[value=?]")
			case logutil.RedactInfoLogMarker:
				re.Contains(output, `[value="‹{`)
			}
			re.Equal(startKey, fixture.ruleManager.GetRule(rule.GroupID, rule.ID).StartKeyHex)
			re.Equal(endKey, regionLabeler.GetLabelRule(labelRule.ID).GetKeyRanges()[0].EndKeyHex)
			stored, err := client.Get(ctx, keypath.RegionLabelKeyPath(labelRule.ID))
			re.NoError(err)
			re.Len(stored.Kvs, 1)
			re.JSONEq(string(labelJSON), string(stored.Kvs[0].Value))
		})
	}
}

func TestRuleWatcherReconcilesInitialLoadRetry(t *testing.T) {
	re := require.New(t)
	ctx, client, clean := prepare(t, false)
	defer clean()

	fixture := newRuleWatcherTestFixture(ctx, t)
	staleRule := &placement.Rule{GroupID: "g", ID: "stale", Role: placement.Learner, Count: 1}
	re.NoError(fixture.ruleManager.SetRule(staleRule))
	defaultRule := fixture.ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
	defaultValue, err := json.Marshal(defaultRule)
	re.NoError(err)
	_, err = client.Put(ctx, keypath.RuleKeyPath(defaultRule.StoreKey()), string(defaultValue))
	re.NoError(err)
	snapshot, err := client.Get(ctx, keypath.RuleCommonPathPrefix(), clientv3.WithPrefix())
	re.NoError(err)

	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/utils/etcdutil/loadTemporaryFail", "return(1)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/utils/etcdutil/loadTemporaryFail"))
	}()

	watchCtx, cancel := context.WithCancel(ctx)
	rw := &Watcher{
		ctx:                 watchCtx,
		cancel:              cancel,
		rulesPathPrefix:     keypath.RulesPathPrefix(),
		ruleGroupPathPrefix: keypath.RuleGroupPathPrefix(),
		etcdClient:          client,
		ruleStorage:         fixture.storage,
		ruleManager:         fixture.ruleManager,
		checkerController:   fixture.checkerController,
	}
	closeWatcher := sync.OnceFunc(rw.Close)
	defer closeWatcher()
	re.NoError(rw.initializeRuleWatcher())
	closeWatcher()

	re.Nil(fixture.ruleManager.GetRule(staleRule.GroupID, staleRule.ID))
	re.Equal(snapshot.Header.Revision, rw.ruleRevision)
}

type ruleWatcherTestFixture struct {
	storage           *endpoint.StorageEndpoint
	cluster           *mockcluster.Cluster
	ruleManager       *placement.RuleManager
	checkerController *checker.Controller
}

func newRuleWatcherTestFixture(ctx context.Context, t testing.TB) *ruleWatcherTestFixture {
	re := require.New(t)
	storage := endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	conf := mockconfig.NewTestOptions()
	cluster := mockcluster.NewCluster(ctx, conf)
	cluster.AddLabelsStore(1, 0, map[string]string{"zone": "z1"})
	ruleManager := placement.NewRuleManager(ctx, storage, cluster, conf)
	re.NoError(ruleManager.Initialize(3, nil, "", false))
	cluster.RuleManager = ruleManager
	opController := operator.NewController(ctx, cluster.GetBasicCluster(), cluster.GetSharedConfig(), nil)
	return &ruleWatcherTestFixture{
		storage:           storage,
		cluster:           cluster,
		ruleManager:       ruleManager,
		checkerController: checker.NewController(ctx, cluster, cluster.GetCheckerConfig(), opController),
	}
}

func TestReconcileRuleSnapshot(t *testing.T) {
	re := require.New(t)
	ctx, client, clean := prepare(t, false)
	defer clean()

	fixture := newRuleWatcherTestFixture(ctx, t)
	ruleManager := fixture.ruleManager
	re.NoError(ruleManager.SetRuleGroup(&placement.RuleGroup{ID: "g", Index: 1}))
	re.NoError(ruleManager.SetRules([]*placement.Rule{
		{GroupID: "g", ID: "deleted", Role: placement.Learner, Count: 1},
		{
			GroupID: "g", ID: "unchanged", Role: placement.Learner, Count: 1,
			LabelConstraints: []placement.LabelConstraint{
				{Key: "zone", Op: placement.In, Values: []string{"z1"}},
			},
		},
	}))

	ops := make([]clientv3.Op, 0, ruleManager.GetRulesCount()+1)
	for _, rule := range ruleManager.GetAllRules() {
		value, err := json.Marshal(rule)
		re.NoError(err)
		ops = append(ops, clientv3.OpPut(keypath.RuleKeyPath(rule.StoreKey()), string(value)))
	}
	groupValue, err := json.Marshal(ruleManager.GetRuleGroup("g"))
	re.NoError(err)
	ops = append(ops, clientv3.OpPut(keypath.RuleGroupIDPath("g"), string(groupValue)))
	initial, err := client.Txn(ctx).Then(ops...).Commit()
	re.NoError(err)

	unchangedVersion := ruleManager.GetRule("g", "unchanged").Version
	updatedGroup := &placement.RuleGroup{ID: "g", Index: 2}
	updatedGroupValue, err := json.Marshal(updatedGroup)
	re.NoError(err)
	addedGroup := &placement.RuleGroup{ID: "added", Index: 3}
	addedGroupValue, err := json.Marshal(addedGroup)
	re.NoError(err)
	updatedDefault := ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID)
	updatedDefault.Count = 5
	updatedValue, err := json.Marshal(updatedDefault)
	re.NoError(err)
	updated, err := client.Txn(ctx).Then(
		clientv3.OpDelete(keypath.RuleKeyPath((&placement.Rule{GroupID: "g", ID: "deleted"}).StoreKey())),
		clientv3.OpPut(keypath.RuleGroupIDPath(updatedGroup.ID), string(updatedGroupValue)),
		clientv3.OpPut(keypath.RuleGroupIDPath(addedGroup.ID), string(addedGroupValue)),
		clientv3.OpPut(keypath.RuleKeyPath(updatedDefault.StoreKey()), string(updatedValue)),
	).Commit()
	re.NoError(err)

	rw := &Watcher{
		rulesPathPrefix:     keypath.RulesPathPrefix(),
		ruleGroupPathPrefix: keypath.RuleGroupPathPrefix(),
		etcdClient:          client,
		ruleManager:         ruleManager,
		checkerController:   fixture.checkerController,
		ruleRevision:        initial.Header.Revision,
	}
	nextRevision, err := rw.reconcileRuleSnapshot(ctx)
	re.NoError(err)
	re.Equal(updated.Header.Revision+1, nextRevision)
	re.Nil(ruleManager.GetRule("g", "deleted"))
	re.Equal(5, ruleManager.GetRule(placement.DefaultGroupID, placement.DefaultRuleID).Count)
	re.Equal(unchangedVersion, ruleManager.GetRule("g", "unchanged").Version)
	re.Equal(updatedGroup, ruleManager.GetRuleGroup("g"))
	re.Equal(addedGroup, ruleManager.GetRuleGroup("added"))
	re.Equal(updated.Header.Revision, rw.ruleRevision)

	groupsDeleted, err := client.Txn(ctx).Then(
		clientv3.OpDelete(keypath.RuleGroupIDPath(updatedGroup.ID)),
		clientv3.OpDelete(keypath.RuleGroupIDPath(addedGroup.ID)),
	).Commit()
	re.NoError(err)
	nextRevision, err = rw.reconcileRuleSnapshot(ctx)
	re.NoError(err)
	re.Equal(groupsDeleted.Header.Revision+1, nextRevision)
	re.Zero(ruleManager.GetRuleGroup("g").Index)
	re.Nil(ruleManager.GetRuleGroup("added"))
	re.Equal(groupsDeleted.Header.Revision, rw.ruleRevision)

	updatedRule := ruleManager.GetRule("g", "unchanged")
	updatedRule.LabelConstraints[0].Values = []string{"z2"}
	updatedRuleValue, err := json.Marshal(updatedRule)
	re.NoError(err)
	updatedRuleResp, err := client.Put(ctx, keypath.RuleKeyPath(updatedRule.StoreKey()), string(updatedRuleValue))
	re.NoError(err)

	_, err = rw.reconcileRuleSnapshot(ctx)
	re.ErrorContains(err, "can not match any store")
	re.Equal(groupsDeleted.Header.Revision, rw.ruleRevision)
	re.Equal([]string{"z1"}, ruleManager.GetRule("g", "unchanged").LabelConstraints[0].Values)

	fixture.cluster.SetStoreLabel(1, map[string]string{"zone": "z2"})
	nextRevision, err = rw.reconcileRuleSnapshot(ctx)
	re.NoError(err)
	re.Equal(updatedRuleResp.Header.Revision+1, nextRevision)
	re.Equal(updatedRuleResp.Header.Revision, rw.ruleRevision)
	re.Equal([]string{"z2"}, ruleManager.GetRule("g", "unchanged").LabelConstraints[0].Values)

	mismatchedGroupValue, err := json.Marshal(&placement.RuleGroup{ID: "payload"})
	re.NoError(err)
	_, err = client.Put(ctx, keypath.RuleGroupIDPath("storage"), string(mismatchedGroupValue))
	re.NoError(err)
	_, err = rw.reconcileRuleSnapshot(ctx)
	re.ErrorContains(err, "placement rule group snapshot key does not match payload identity")
	re.Equal(updatedRuleResp.Header.Revision, rw.ruleRevision)
	re.Nil(ruleManager.GetRuleGroup("payload"))

	mismatchedRule := &placement.Rule{GroupID: "payload", ID: "rule", Role: placement.Learner, Count: 1}
	mismatchedRuleValue, err := json.Marshal(mismatchedRule)
	re.NoError(err)
	storageRule := &placement.Rule{GroupID: "storage", ID: "rule"}
	_, err = client.Txn(ctx).Then(
		clientv3.OpDelete(keypath.RuleGroupIDPath("storage")),
		clientv3.OpPut(keypath.RuleKeyPath(storageRule.StoreKey()), string(mismatchedRuleValue)),
	).Commit()
	re.NoError(err)
	_, err = rw.reconcileRuleSnapshot(ctx)
	re.ErrorContains(err, "placement rule snapshot key does not match payload identity")
	re.Equal(updatedRuleResp.Header.Revision, rw.ruleRevision)
	re.Nil(ruleManager.GetRule("payload", "rule"))
}

func TestRuleWatcherReconcilesNewerSnapshotAfterFailedLiveRuleUpdate(t *testing.T) {
	re := require.New(t)
	ctx, client, clean := prepare(t, false)
	defer clean()

	fixture := newRuleWatcherTestFixture(ctx, t)
	ruleManager := fixture.ruleManager
	re.NoError(ruleManager.SetRule(&placement.Rule{
		GroupID: "g",
		ID:      "r",
		Role:    placement.Learner,
		Count:   1,
		LabelConstraints: []placement.LabelConstraint{
			{Key: "zone", Op: placement.In, Values: []string{"z1"}},
		},
	}))
	for _, rule := range ruleManager.GetAllRules() {
		value, err := json.Marshal(rule)
		re.NoError(err)
		_, err = client.Put(ctx, keypath.RuleKeyPath(rule.StoreKey()), string(value))
		re.NoError(err)
	}

	watchCtx, cancel := context.WithCancel(ctx)
	rw := &Watcher{
		ctx:                 watchCtx,
		cancel:              cancel,
		rulesPathPrefix:     keypath.RulesPathPrefix(),
		ruleGroupPathPrefix: keypath.RuleGroupPathPrefix(),
		etcdClient:          client,
		ruleStorage:         fixture.storage,
		ruleManager:         ruleManager,
		checkerController:   fixture.checkerController,
	}
	closeWatcher := sync.OnceFunc(rw.Close)
	defer closeWatcher()
	re.NoError(rw.initializeRuleWatcher())

	logFile := testutil.InitTempFileLogger(t, "info")
	failedRule := ruleManager.GetRule("g", "r")
	failedRule.LabelConstraints[0].Values = []string{"z2"}
	failedValue, err := json.Marshal(failedRule)
	re.NoError(err)
	_, err = client.Put(ctx, keypath.RuleKeyPath(failedRule.StoreKey()), string(failedValue))
	re.NoError(err)

	testutil.Eventually(re, func() bool {
		contents, err := os.ReadFile(logFile)
		return err == nil &&
			strings.Contains(string(contents), "run post event failed in watch loop") &&
			strings.Contains(string(contents), "scheduling-rule-watcher")
	})
	re.Equal([]string{"z1"}, ruleManager.GetRule("g", "r").LabelConstraints[0].Values)

	correctedRule := ruleManager.GetRule("g", "r")
	correctedRule.Count = 2
	correctedValue, err := json.Marshal(correctedRule)
	re.NoError(err)
	corrected, err := client.Put(ctx, keypath.RuleKeyPath(correctedRule.StoreKey()), string(correctedValue))
	re.NoError(err)

	testutil.Eventually(re, func() bool {
		rule := ruleManager.GetRule("g", "r")
		return rule != nil && rule.Count == 2 && len(rule.LabelConstraints) == 1 &&
			len(rule.LabelConstraints[0].Values) == 1 && rule.LabelConstraints[0].Values[0] == "z1"
	})
	closeWatcher()
	re.Equal(corrected.Header.Revision, rw.ruleRevision)
}
