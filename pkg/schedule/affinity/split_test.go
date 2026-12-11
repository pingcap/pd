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

package affinity

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	serverconfig "github.com/tikv/pd/server/config"
)

func TestAllowSplit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager, conf, region, _ := newSplitRecoveryTestManager(t)
		for _, tc := range []struct {
			name      string
			size      int64
			enabled   bool
			prepare   func()
			automatic bool
		}{
			{"small", 5, true, nil, false},
			{"at threshold", 80, true, nil, true},
			{"above threshold", 81, true, nil, true},
			{"disabled", 5, false, nil, true},
			{"enabled again", 5, true, nil, false},
			{"degradation expired", 5, true, func() {
				manager.DegradeAffinityGroup("g1")
				time.Sleep(601 * time.Second)
			}, false},
			{"explicitly expired", 5, true, func() { manager.ExpireAffinityGroup("g1") }, false},
			{"target cleared", 5, true, func() { manager.SyncGroupFromEtcd(&Group{ID: "g1"}) }, true},
		} {
			limit := uint64(0)
			if tc.enabled {
				limit = 4
			}
			conf.SetAffinityScheduleLimit(limit)
			if tc.prepare != nil {
				tc.prepare()
			}
			candidate := region.Clone(core.SetApproximateSize(tc.size), core.SetApproximateKeys(tc.size*config.RegionSizeToKeysRatio))
			for _, reason := range []pdpb.SplitReason{pdpb.SplitReason_SIZE, pdpb.SplitReason_LOAD, pdpb.SplitReason_ADMIN} {
				require.Equal(t, tc.automatic || reason == pdpb.SplitReason_ADMIN, manager.AllowSplit(candidate, reason), "%s: %s", tc.name, reason)
			}
		}
	})
	t.Run("disabled split bypasses the mutex", testCheckSplitWhenAffinityDisabled)
}

// newSplitRecoveryTestManager keeps target stores healthy so a group expires
// only when a test changes its policy, rather than because of stale heartbeats.
func newSplitRecoveryTestManager(t *testing.T) (*Manager, *serverconfig.PersistOptions, *core.RegionInfo, *hbstream.HeartbeatStreams) {
	t.Helper()
	test := newTargetTest(t)
	conf := test.conf.(*serverconfig.PersistOptions)
	conf.SetAffinityScheduleLimit(4)
	conf.SetMaxAffinityMergeRegionSize(10)
	test.NoError(test.CreateAffinityGroups([]GroupKeyRanges{{GroupID: "g1", KeyRanges: testKeyRanges("a", "z")}}))
	_, err := test.UpdateAffinityGroupPeers("g1", 1, []uint64{1, 2, 3})
	test.NoError(err)
	region := generateRegionForTest(1, []uint64{1, 2, 3}, testKeyRanges("b", "y")[0]).Clone(
		core.SetApproximateSize(60), core.SetApproximateKeys(1000),
	)
	stores := test.storeSetInformer.(*core.StoresInfo)
	streams := hbstream.NewTestHeartbeatStreams(t.Context(), stores, false)
	t.Cleanup(streams.Close)
	return test.Manager, conf, region, streams
}

func testCheckSplitWhenAffinityDisabled(t *testing.T) {
	t.Helper()
	for _, disabled := range []string{"scheduling", "merging"} {
		t.Run(disabled, func(t *testing.T) {
			re := require.New(t)
			m, conf, region, streams := newSplitRecoveryTestManager(t)
			if disabled == "scheduling" {
				conf.SetAffinityScheduleLimit(0)
			} else {
				conf.SetMaxAffinityMergeRegionSize(0)
			}
			var wg sync.WaitGroup
			defer wg.Wait()
			m.splitMutex.Lock()
			defer m.splitMutex.Unlock()
			done := make(chan bool, 1)
			wg.Go(func() { done <- m.CheckSplit(region, pdpb.SplitReason_SIZE, streams) })
			select {
			case allowed := <-done:
				re.True(allowed)
			case <-time.After(time.Second):
				t.Fatal("disabled affinity split waited for splitMutex")
			}
			re.Zero(streams.MsgLength())
			re.Zero(m.splitDeniedRegions.Len())
		})
	}
}

func TestSplitPolicyLookupDoesNotHoldSplitMutex(t *testing.T) {
	const lookupHook = "github.com/tikv/pd/pkg/schedule/affinity/afterRegionLabelLookup"
	for _, path := range []string{"split request", "heartbeat"} {
		t.Run(path, func(t *testing.T) {
			re := require.New(t)
			m, _, region, streams := newSplitRecoveryTestManager(t)
			re.False(m.CheckSplit(region, pdpb.SplitReason_SIZE, streams))
			re.NotNil(streams.PopMsg())
			lookedUp := false
			re.NoError(failpoint.EnableCall(lookupHook, func() {
				if lookedUp {
					return
				}
				lookedUp = true
				re.True(m.splitMutex.TryLock(), "a slow label lookup must not hold splitMutex")
				m.splitMutex.Unlock()
				// Record a new denial before the outer lookup returns.
				re.False(m.CheckSplit(region, pdpb.SplitReason_SIZE, streams))
			}))
			defer func() { re.NoError(failpoint.Disable(lookupHook)) }()

			// This version spans the group boundary, so its policy requires a fresh lookup.
			changed := region.Clone(core.WithEndKey(keyForTest([]byte("zz"))), core.WithIncVersion())
			if path == "split request" {
				re.True(m.CheckSplit(changed, pdpb.SplitReason_SIZE, streams))
			} else {
				m.MaybeEnableSplit(changed, streams)
			}
			re.True(lookedUp)
			re.Equal(1, streams.MsgLength(), "the old lookup must not send recovery for the new denial")
			re.Equal(1, m.splitDeniedRegions.Len())
		})
	}
}

// TestEnableSplitAfterAffinityChanges requires concurrent heartbeats to send
// one recovery notification to the new leader, even with cached affinity state.
func TestEnableSplitAfterAffinityChanges(t *testing.T) {
	cases := []struct {
		name   string
		change func(*testing.T, *Manager, *serverconfig.PersistOptions, *core.RegionInfo) *core.RegionInfo
	}{
		{"group deleted", func(t *testing.T, m *Manager, _ *serverconfig.PersistOptions, r *core.RegionInfo) *core.RegionInfo {
			require.NoError(t, m.DeleteAffinityGroups([]string{"g1"}, true))
			return r
		}},
		{"group target cleared", func(_ *testing.T, m *Manager, _ *serverconfig.PersistOptions, r *core.RegionInfo) *core.RegionInfo {
			m.SyncGroupFromEtcd(&Group{ID: "g1"})
			return r
		}},
		{"group ranges conflict", func(t *testing.T, m *Manager, _ *serverconfig.PersistOptions, r *core.RegionInfo) *core.RegionInfo {
			re := require.New(t)
			re.NoError(m.CreateAffinityGroups([]GroupKeyRanges{{GroupID: "g2"}}))
			rule := MakeLabelRule(GroupKeyRanges{
				GroupID: "g2", KeyRanges: testKeyRanges("b", "y"),
			})
			re.NoError(m.regionLabeler.SetLabelRule(rule))
			m.SyncKeyRangesBatch([]LabelRuleChange{NewLabelRuleChange(rule.ID, rule)})
			m.ReconcileRangeConflicts()
			re.True(m.GetAffinityGroupState("g1").rangeConflict)
			return r
		}},
		{"region crosses group boundary", func(_ *testing.T, _ *Manager, _ *serverconfig.PersistOptions, r *core.RegionInfo) *core.RegionInfo {
			return r.Clone(core.WithEndKey(keyForTest([]byte("zz"))), core.WithIncVersion())
		}},
		{"affinity scheduling disabled", func(_ *testing.T, _ *Manager, c *serverconfig.PersistOptions, r *core.RegionInfo) *core.RegionInfo {
			c.SetAffinityScheduleLimit(0)
			return r
		}},
		{"affinity merging disabled", func(_ *testing.T, _ *Manager, c *serverconfig.PersistOptions, r *core.RegionInfo) *core.RegionInfo {
			c.SetMaxAffinityMergeRegionSize(0)
			return r
		}},
		{"size reaches limit", func(_ *testing.T, _ *Manager, _ *serverconfig.PersistOptions, r *core.RegionInfo) *core.RegionInfo {
			return r.Clone(core.SetApproximateSize(80))
		}},
		{"keys reach limit", func(_ *testing.T, _ *Manager, _ *serverconfig.PersistOptions, r *core.RegionInfo) *core.RegionInfo {
			return r.Clone(core.SetApproximateKeys(80 * config.RegionSizeToKeysRatio))
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			m, conf, region, streams := newSplitRecoveryTestManager(t)
			re.False(m.CheckSplit(region, pdpb.SplitReason_LOAD, streams))
			re.Equal(1, streams.MsgLength())
			denial, ok := streams.PopMsg().(*pdpb.RegionHeartbeatResponse)
			re.True(ok)
			re.NotNil(denial.GetChangeSplit())
			re.False(denial.GetChangeSplit().GetAutoSplitEnabled())
			re.Equal(region.GetLeader(), denial.GetTargetPeer())

			newLeader := region.GetStoreVoter(2)
			re.NotNil(newLeader)
			re.NotEqual(region.GetLeader(), newLeader)
			region = region.Clone(core.WithLeader(newLeader))
			// Prime the affinity cache to also exercise invalidation after changes.
			m.GetAndCacheRegionAffinityGroupState(region)
			m.MaybeEnableSplit(region, streams)
			re.Zero(streams.MsgLength(), "still denied")

			region = tc.change(t, m, conf, region)
			m.MaybeEnableSplit(region.Clone(core.WithLeader(nil)), streams)
			re.Zero(streams.MsgLength(), "wait for a leader before sending recovery")
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() { m.MaybeEnableSplit(region, streams) })
			}
			wg.Wait()
			re.Equal(1, streams.MsgLength(), "concurrent heartbeats send one recovery notification")
			recovery, ok := streams.PopMsg().(*pdpb.RegionHeartbeatResponse)
			re.True(ok)
			re.True(recovery.GetChangeSplit().GetAutoSplitEnabled())
			re.Equal(region.GetLeader(), recovery.GetTargetPeer())
		})
	}
}

func TestSplitDenialExpiresWithUnchangedHeartbeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		m, _, region, streams := newSplitRecoveryTestManager(t)
		re.True(m.CheckSplit(nil, pdpb.SplitReason_SIZE, streams))
		re.True(m.CheckSplit(region, pdpb.SplitReason_ADMIN, streams))
		re.Zero(m.splitDeniedRegions.Len())
		re.False(m.hasSplitDenials.Load())
		re.False(m.CheckSplit(region, pdpb.SplitReason_SIZE, streams))
		re.True(m.hasSplitDenials.Load())
		msg, ok := streams.PopMsg().(*pdpb.RegionHeartbeatResponse)
		re.True(ok)
		re.NotNil(msg.GetChangeSplit())
		re.False(msg.GetChangeSplit().GetAutoSplitEnabled())

		// The expired group keeps its target. Disabled split checks continue
		// to report a low estimate during the entire validator TTL.
		m.ExpireAffinityGroup("g1")
		re.False(m.AllowSplit(region, pdpb.SplitReason_SIZE))
		for range 10 {
			time.Sleep(time.Minute)
			m.MaybeEnableSplit(region.Clone(), streams)
			re.Zero(streams.MsgLength(), "a heartbeat must not reset TiKV's validator TTL")
		}
		re.Zero(m.splitDeniedRegions.Len())
		re.False(m.hasSplitDenials.Load())

		// A normal split check can now report the oversized Region.
		probed := region.Clone(core.SetApproximateSize(80))
		m.MaybeEnableSplit(probed, streams)
		re.True(m.CheckSplit(probed, pdpb.SplitReason_SIZE, streams))
		re.Zero(streams.MsgLength(), "the validator has already expired")
	})
}

// TestSplitQueueFull leaves dropped notifications to the storage TTL fallback.
func TestSplitQueueFull(t *testing.T) {
	for _, path := range []string{"denial", "recovery"} {
		t.Run(path, func(t *testing.T) {
			re := require.New(t)
			m, _, region, streams := newSplitRecoveryTestManager(t)
			if path != "denial" {
				re.False(m.CheckSplit(region, pdpb.SplitReason_SIZE, streams))
				re.NoError(streams.Drain(1))
			}
			if path == "recovery" {
				region = region.Clone(core.SetApproximateSize(80))
			}
			for range 1024 {
				streams.SendMsg(region, &hbstream.Operation{})
			}
			send := func() {
				if path == "denial" {
					re.False(m.CheckSplit(region, pdpb.SplitReason_SIZE, streams))
				} else {
					m.MaybeEnableSplit(region, streams)
				}
			}
			// A blocking send fails the test timeout instead of returning here.
			send()
			re.Equal(1024, streams.MsgLength())
			re.NoError(streams.Drain(1024))
			if path == "recovery" {
				re.Zero(m.splitDeniedRegions.Len())
			} else {
				re.Equal(1, m.splitDeniedRegions.Len())
			}
			m.MaybeEnableSplit(region, streams)
			re.Zero(streams.MsgLength(), "delivery loss relies on the storage TTL")
		})
	}
}
