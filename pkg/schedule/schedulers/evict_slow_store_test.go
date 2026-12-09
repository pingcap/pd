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

package schedulers

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/placement"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/utils/operatorutil"
	"github.com/tikv/pd/pkg/utils/testutil"
)

const (
	storeID1 = 1
	storeID2 = 2
	storeID3 = 3
	storeID4 = 4
	storeID5 = 5
)

type evictSlowStoreTestSuite struct {
	suite.Suite
	cancel context.CancelFunc
	tc     *mockcluster.Cluster
	es     Scheduler
	bs     Scheduler
	oc     *operator.Controller
}

func TestEvictSlowStoreTestSuite(t *testing.T) {
	suite.Run(t, new(evictSlowStoreTestSuite))
}

func (suite *evictSlowStoreTestSuite) SetupTest() {
	re := suite.Require()
	suite.cancel, _, suite.tc, suite.oc = prepareSchedulersTest()

	// Add stores 1, 2, 3, 4
	suite.tc.AddLeaderStore(1, 0)
	suite.tc.AddLeaderStore(2, 0)
	suite.tc.AddLeaderStore(3, 0)
	suite.tc.AddLeaderStore(4, 0)
	// Add regions 1, 2 with leaders in stores 1, 2
	suite.tc.AddLeaderRegion(1, 1, 2)
	suite.tc.AddLeaderRegion(2, 2, 1)
	suite.tc.UpdateLeaderCount(2, 16)

	storage := storage.NewStorageWithMemoryBackend()
	var err error
	suite.es, err = CreateScheduler(types.EvictSlowStoreScheduler, suite.oc, storage, ConfigSliceDecoder(types.EvictSlowStoreScheduler, []string{}), nil)
	re.NoError(err)
	es, ok := suite.es.(*evictSlowStoreScheduler)
	re.True(ok)
	es.conf.EnableNetworkSlowStore = true
	suite.bs, err = CreateScheduler(types.BalanceLeaderScheduler, suite.oc, storage, ConfigSliceDecoder(types.BalanceLeaderScheduler, []string{}), nil)
	re.NoError(err)
}

func (suite *evictSlowStoreTestSuite) TearDownTest() {
	suite.cancel()
}

func (suite *evictSlowStoreTestSuite) TestEvictSlowStore() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap", "return(true)"))
	storeInfo := suite.tc.GetStore(1)
	newStoreInfo := storeInfo.Clone(func(store *core.StoreInfo) {
		store.GetStoreStats().SlowScore = 100
	})
	suite.tc.PutStore(newStoreInfo)
	re.True(suite.es.IsScheduleAllowed(suite.tc))
	// Add evict leader scheduler to store 1
	ops, _ := suite.es.Schedule(suite.tc, false)
	operatorutil.CheckMultiTargetTransferLeader(re, ops[0], operator.OpLeader, 1, []uint64{2})
	re.Equal(types.EvictSlowStoreScheduler.String(), ops[0].Desc())
	// Cannot balance leaders to store 1
	ops, _ = suite.bs.Schedule(suite.tc, false)
	re.Empty(ops)
	newStoreInfo = storeInfo.Clone(func(store *core.StoreInfo) {
		store.GetStoreStats().SlowScore = 0
	})
	suite.tc.PutStore(newStoreInfo)
	// Evict leader scheduler of store 1 should be removed, then leader can be balanced to store 1
	ops, _ = suite.es.Schedule(suite.tc, false)
	re.Empty(ops)
	ops, _ = suite.bs.Schedule(suite.tc, false)
	operatorutil.CheckTransferLeader(re, ops[0], operator.OpLeader, 2, 1)

	// no slow store need to evict.
	ops, _ = suite.es.Schedule(suite.tc, false)
	re.Empty(ops)

	es2, ok := suite.es.(*evictSlowStoreScheduler)
	re.True(ok)
	re.Empty(es2.conf.evictedStores())

	// check the value from storage.
	var persistValue evictSlowStoreSchedulerConfig
	err := es2.conf.load(&persistValue)
	re.NoError(err)

	re.Equal(es2.conf.EvictedStores, persistValue.EvictedStores)
	re.Empty(persistValue.evictedStores())
	re.True(persistValue.readyForRecovery())
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap"))
}

func (suite *evictSlowStoreTestSuite) TestNetworkNotConflictWithOtherScheduler() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap", "return(true)"))

	originStoreInfo := suite.tc.GetStore(storeID1).Clone()
	es := suite.es.(*evictSlowStoreScheduler)
	// step a
	triggerDiskSlowStore := func() {
		suite.tc.PutStore(suite.tc.GetStore(storeID1).Clone(func(store *core.StoreInfo) {
			store.GetStoreStats().SlowScore = 100
		}))
		es.scheduleDiskSlowStore(suite.tc)
		re.True(suite.tc.GetStore(storeID1).EvictedAsSlowStore())
	}
	// step b
	triggerNetworkSlowStore := func() {
		suite.tc.PutStore(suite.tc.GetStore(storeID1).Clone(func(store *core.StoreInfo) {
			store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
				storeID2: 10,
				storeID3: 10,
				storeID4: 100,
			}
		}))
		checkNetworkSlowStore(re, suite.es.(*evictSlowStoreScheduler), suite.tc, storeID1, true, true, false)
	}
	// step c
	triggerNetworkSlowStoreEvicted := func() {
		for range 10 {
			suite.tc.TriggerNetworkSlowEvict(storeID1)
		}

		es.scheduleNetworkSlowStore(suite.tc)
		re.True(suite.tc.GetStore(storeID1).EvictedAsSlowStore())
	}
	// step d
	recoverNetworkSlowStore := func(stillEvicted bool) {
		suite.tc.PutStore(suite.tc.GetStore(storeID1).Clone(func(store *core.StoreInfo) {
			store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{}
		}))
		checkNetworkSlowStore(re, suite.es.(*evictSlowStoreScheduler), suite.tc, storeID1, false, false, true)
		re.Equal(stillEvicted, suite.tc.GetStore(storeID1).EvictedAsSlowStore())
	}
	// step e
	recoverDiskSlowStore := func(stillEvicted bool) {
		suite.tc.PutStore(suite.tc.GetStore(storeID1).Clone(func(store *core.StoreInfo) {
			store.GetStoreStats().SlowScore = 0
		}))
		es.scheduleDiskSlowStore(suite.tc)
		re.Equal(stillEvicted, suite.tc.GetStore(storeID1).EvictedAsSlowStore())
	}

	// test conflict with disk slow store scheduler
	{
		log.Info("a -> b -> c -> d -> e")
		triggerDiskSlowStore()
		triggerNetworkSlowStore()

		// trigger network slow store doesn't affect disk slow store
		re.True(suite.tc.GetStore(storeID1).EvictedAsSlowStore())

		triggerNetworkSlowStoreEvicted()
		recoverNetworkSlowStore(true)
		recoverDiskSlowStore(false)

		suite.tc.PutStore(originStoreInfo)
	}
	{
		log.Info("a -> b -> c -> e -> d")
		triggerDiskSlowStore()
		triggerNetworkSlowStore()

		// trigger network slow store doesn't affect disk slow store
		re.True(suite.tc.GetStore(storeID1).EvictedAsSlowStore())

		triggerNetworkSlowStoreEvicted()
		recoverDiskSlowStore(true)

		// recover disk slow store doesn't affect network slow store
		re.False(suite.tc.GetStore(storeID1).AllowLeaderTransferIn())
		recoverNetworkSlowStore(false)

		suite.tc.PutStore(originStoreInfo)
	}
	{
		log.Info("b -> a -> c -> d -> e")
		triggerNetworkSlowStore()
		triggerDiskSlowStore()

		// trigger network slow store doesn't affect disk slow store
		re.True(suite.tc.GetStore(storeID1).EvictedAsSlowStore())

		triggerNetworkSlowStoreEvicted()
		recoverNetworkSlowStore(true)
		recoverDiskSlowStore(false)

		suite.tc.PutStore(originStoreInfo)
	}
	{
		log.Info("b -> a -> c -> e -> d")
		triggerNetworkSlowStore()
		triggerDiskSlowStore()

		// trigger network slow store doesn't affect disk slow store
		re.True(suite.tc.GetStore(storeID1).EvictedAsSlowStore())

		triggerNetworkSlowStoreEvicted()
		recoverDiskSlowStore(true)

		// recover disk slow store doesn't affect network slow store
		re.False(suite.tc.GetStore(storeID1).AllowLeaderTransferIn())
		recoverNetworkSlowStore(false)

		suite.tc.PutStore(originStoreInfo)
	}
	{
		log.Info("b -> c -> a -> d -> e")
		triggerNetworkSlowStore()
		triggerNetworkSlowStoreEvicted()
		triggerDiskSlowStore()

		// trigger disk slow store doesn't affect network slow store
		re.True(suite.tc.GetStore(storeID1).EvictedAsSlowStore())
		recoverNetworkSlowStore(true)
		recoverDiskSlowStore(false)
		suite.tc.PutStore(originStoreInfo)
	}
	{
		log.Info("b -> c -> a -> e -> d")
		triggerNetworkSlowStore()
		triggerNetworkSlowStoreEvicted()
		triggerDiskSlowStore()

		// trigger disk slow store doesn't affect network slow store
		re.True(suite.tc.GetStore(storeID1).EvictedAsSlowStore())

		// previous disk slow store doesn't trigger successful,
		// so even if disk slow store recover, store 1 is still evicted.
		recoverDiskSlowStore(true)
		recoverNetworkSlowStore(false)
		re.False(suite.tc.GetStore(storeID1).EvictedAsSlowStore())

		suite.tc.PutStore(originStoreInfo)
	}

	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap"))
}

func (suite *evictSlowStoreTestSuite) TestNetworkSlowStore() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap", "return(true)"))
	testCases := []struct {
		networkSlowScoresFunc func(store *core.StoreInfo)
		expectedSlow          bool
		recovery              bool
	}{
		// Note: The test cases are sequential.
		// There will be a causal relationship between before and after
		{
			// One 100 score does not trigger evict slow store
			networkSlowScoresFunc: func(store *core.StoreInfo) {
				store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
					storeID2: 100,
				}
			},
			expectedSlow: false,
		},
		{
			// Does not meet PausedNetworkSlowStoresecondThreshold
			networkSlowScoresFunc: func(store *core.StoreInfo) {
				store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
					storeID2: 1,
					storeID3: 1,
					storeID4: 100,
				}
			},
			expectedSlow: false,
		},
		{
			// Successfully triggers slow store
			networkSlowScoresFunc: func(store *core.StoreInfo) {
				store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
					storeID2: 10,
					storeID3: 10,
					storeID4: 100,
				}
			},
			expectedSlow: true,
		},
		{
			// Score decreases but still slow store
			networkSlowScoresFunc: func(store *core.StoreInfo) {
				store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
					storeID2: 10,
					storeID3: 10,
					storeID4: 10,
				}
			},
			expectedSlow: true,
		},
		{
			// Successfully recovers from slow store
			networkSlowScoresFunc: func(store *core.StoreInfo) {
				store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
					storeID2: 1,
					storeID3: 1,
					storeID4: 1,
				}
			},
			expectedSlow: false,
			recovery:     true,
		},
		{
			// Test large cluster with many stores
			networkSlowScoresFunc: func(store *core.StoreInfo) {
				store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
					storeID2: 100,
					storeID3: 10,
					storeID4: 10,
					5:        1,
					6:        1,
					7:        1,
					8:        1,
					9:        1,
					10:       1,
				}
			},
			expectedSlow: true,
		},
	}

	es, ok := suite.es.(*evictSlowStoreScheduler)
	re.True(ok)
	for i, tc := range testCases {
		suite.T().Logf("Test case %d", i+1)
		storeInfo := suite.tc.GetStore(storeID1)
		suite.tc.PutStore(storeInfo.Clone(tc.networkSlowScoresFunc))

		checkNetworkSlowStore(re, es, suite.tc, storeID1, tc.expectedSlow, tc.expectedSlow, tc.recovery)
	}
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap"))
}

func (suite *evictSlowStoreTestSuite) TestNetworkSlowStoreSkipsRemovedStore() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap"))
	}()

	es, ok := suite.es.(*evictSlowStoreScheduler)
	re.True(ok)

	storeInfo := suite.tc.GetStore(storeID1)
	// This score pattern is the same "definitely slow" case already proven to
	// trigger detection when the store is live (see the third case in
	// TestNetworkSlowStore).
	slow := storeInfo.Clone(func(store *core.StoreInfo) {
		store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
			storeID2: 10,
			storeID3: 10,
			storeID4: 100,
		}
	})
	removed := slow.Clone(core.SetStoreState(metapb.StoreState_Tombstone))
	suite.tc.PutStore(removed)

	// A tombstoned store stops heartbeating, so its NetworkSlowScores are
	// frozen at this still-qualifying-as-slow value. Without the guard, the
	// very first scheduleNetworkSlowStore call -- before
	// tryRecoverNetworkSlowStores ever gets a chance to clean it up on a
	// later round -- would add it to networkSlowStoreRecoverStartAts and
	// publish evictedSlowStoreStatusGauge for it.
	es.scheduleNetworkSlowStore(suite.tc)

	_, ok = es.conf.networkSlowStoreRecoverStartAts[storeID1]
	re.False(ok)
}

func (suite *evictSlowStoreTestSuite) TestNetworkSlowStoreIgnoresKnownRemovedTargets() {
	re := suite.Require()

	// storeID4 is buried (known removed); the unregistered ID 99 is only
	// ambiguous, not proof of removal -- it must stay included (see
	// TestNetworkSlowStoreReachLimit's scale-out storeID5 case, which relies
	// on an unregistered target staying included too).
	suite.tc.PutStore(suite.tc.GetStore(storeID4).Clone(
		core.SetStoreState(metapb.StoreState_Tombstone),
	))

	scores := map[uint64]uint64{
		storeID2: 10,
		storeID3: 10,
		storeID4: 100,
		99:       100,
	}
	filtered := filterNetworkSlowScores(suite.tc, scores, nil)

	re.NotContains(filtered, uint64(storeID4))
	re.Contains(filtered, uint64(99))
	re.Contains(filtered, uint64(storeID2))
	re.Contains(filtered, uint64(storeID3))
}

func (suite *evictSlowStoreTestSuite) TestNetworkSlowDenominatorIgnoresRemovedRecoveryEntries() {
	re := suite.Require()

	// storeID4 was already removed, but a concurrent tryRecoverNetworkSlowStores
	// round hasn't cleaned up its recovery-map entry yet.
	suite.tc.PutStore(suite.tc.GetStore(storeID4).Clone(
		core.SetStoreState(metapb.StoreState_Tombstone),
	))
	networkSlowStoreRecoverStartAts := map[uint64]*time.Time{
		storeID4: nil,
	}

	allStores := []*core.StoreInfo{
		suite.tc.GetStore(storeID1),
		suite.tc.GetStore(storeID2),
		suite.tc.GetStore(storeID3),
	}
	// Only storeID2 actually reports storeID1 as problematic; storeID3 does
	// not, so consensus (all live peers, excluding this store and any live
	// recovering peer) is not reached.
	problematicNetwork := map[uint64]map[uint64]struct{}{
		storeID1: {storeID2: {}},
	}

	store := suite.tc.GetStore(storeID1).Clone(func(s *core.StoreInfo) {
		s.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
			storeID2: 10,
			// Kept below networkSlowStoreFluctuationThreshold so the
			// fallback fluctuation check can't independently return true --
			// this test isolates the "all others report problems" branch.
			storeID3: 5,
			99:       5,
		}
	})

	re.False(isNetworkSlowStore(suite.tc, store, allStores, problematicNetwork, networkSlowStoreRecoverStartAts))
}

func (suite *evictSlowStoreTestSuite) TestNetworkSlowStoreUsesOnlyLiveStores() {
	re := suite.Require()
	es := suite.es.(*evictSlowStoreScheduler)

	suite.tc.AddLeaderStore(storeID5, 0)
	scores := map[uint64]map[uint64]uint64{
		storeID1: {
			storeID2: 100,
			storeID3: 100,
			storeID4: 100,
		},
		storeID2: {
			storeID1: 100,
			storeID3: 1,
		},
		storeID3: {
			storeID1: 100,
			storeID2: 1,
		},
		storeID4: {
			storeID1: 100,
			storeID2: 1,
		},
		storeID5: {
			storeID1: 1,
			storeID2: 1,
		},
	}

	for storeID, networkScores := range scores {
		store := suite.tc.GetStore(storeID)
		suite.tc.PutStore(store.Clone(func(store *core.StoreInfo) {
			store.GetStoreStats().NetworkSlowScores = networkScores
		}))
	}
	// storeID5 is tombstoned after seeding scores above, so its own report is
	// stale data, and it must not count toward the denominator that decides
	// whether the three live peers reporting storeID1 as problematic (2, 3,
	// 4) form a large-enough majority.
	suite.tc.PutStore(suite.tc.GetStore(storeID5).Clone(
		core.SetStoreState(metapb.StoreState_Tombstone),
	))

	es.scheduleNetworkSlowStore(suite.tc)

	re.Contains(es.conf.networkSlowStoreRecoverStartAts, uint64(storeID1))
}

func (suite *evictSlowStoreTestSuite) TestNetworkSlowStoreReachLimit() {
	re := suite.Require()
	reachedLimit := false
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap", "return(true)"))
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/schedule/schedulers/evictSlowStoreTriggerLimit", func() {
		reachedLimit = true
	}))
	testCases := []struct {
		name                   string
		scheduleStore          uint64
		networkSlowScoresFunc  map[uint64]func(store *core.StoreInfo)
		expectedSlow           bool
		expectedPausedTransfer bool
		expectedReachedLimit   bool
		recovery               bool
	}{
		// Note: The test cases are sequential.
		// There will be a causal relationship between before and after
		{
			name:          "store 1 becomes slow",
			scheduleStore: storeID1,
			networkSlowScoresFunc: map[uint64]func(store *core.StoreInfo){
				storeID1: func(store *core.StoreInfo) {
					store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
						storeID2: 10,
						storeID3: 10,
						storeID4: 100,
					}
				},
			},
			expectedSlow:           true,
			expectedPausedTransfer: true,
		},
		{
			name:          "store 2 is normal",
			scheduleStore: storeID2,
			networkSlowScoresFunc: map[uint64]func(store *core.StoreInfo){
				storeID2: func(store *core.StoreInfo) {
					store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
						storeID1: 100,
						storeID3: 1,
						storeID4: 1,
					}
				},
			},
			expectedSlow:           false,
			expectedPausedTransfer: false,
		},
		{
			// store 2 becomes slow, but it does not meet the number of networkSlowStoreFluctuationThreshold
			// so it is not considered as slow store
			name:          "store 2 becomes slow",
			scheduleStore: storeID2,
			networkSlowScoresFunc: map[uint64]func(store *core.StoreInfo){
				storeID2: func(store *core.StoreInfo) {
					store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
						storeID1: 100, // storeID1 will be filtered out because it is already slow
						storeID3: 100,
						storeID4: 10,
					}
				},
			},
			expectedSlow:           false,
			expectedPausedTransfer: false,
		},
		{
			// Scale out store 5, thus store 2 meet the number of networkSlowStoreFluctuationThreshold
			// and it is considered as slow store. And reached limit.
			name:          "scale out store 5",
			scheduleStore: storeID2,
			networkSlowScoresFunc: map[uint64]func(store *core.StoreInfo){
				storeID2: func(store *core.StoreInfo) {
					store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
						storeID1: 100, // storeID1 will be filtered out because it is already slow
						storeID3: 100,
						storeID4: 10,
						storeID5: 10,
					}
				},
			},
			expectedSlow:           true,
			expectedPausedTransfer: false,
			expectedReachedLimit:   true,
		},
		{
			// Store 1 successfully recovers from slow store
			name:          "store 1 recovers",
			scheduleStore: storeID1,
			networkSlowScoresFunc: map[uint64]func(store *core.StoreInfo){
				storeID1: func(store *core.StoreInfo) {
					store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
						storeID2: 100,
						storeID3: 1,
						storeID4: 1,
						storeID5: 1,
					}
				},
			},
			expectedSlow:           false,
			expectedPausedTransfer: false,
			recovery:               true,
		},
		{
			// Store 2 is still slow, but does not reach the limit
			name:          "store 2 is still slow",
			scheduleStore: storeID2,
			networkSlowScoresFunc: map[uint64]func(store *core.StoreInfo){
				storeID2: func(store *core.StoreInfo) {
					store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
						storeID1: 100,
						storeID3: 100,
						storeID4: 100,
						storeID5: 100,
					}
				},
			},
			expectedSlow:           true,
			expectedPausedTransfer: true,
			expectedReachedLimit:   false,
		},
		{
			// Store 3 becomes slow, and reaches the limit
			name:          "store 3 becomes slow",
			scheduleStore: storeID3,
			networkSlowScoresFunc: map[uint64]func(store *core.StoreInfo){
				storeID3: func(store *core.StoreInfo) {
					store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
						storeID1: 100, // storeID1 will be filtered out because it is already slow
						storeID2: 100,
						storeID4: 100,
						storeID5: 100,
					}
				},
			},
			expectedSlow:           true,
			expectedPausedTransfer: false,
			expectedReachedLimit:   true,
		},
	}

	es, ok := suite.es.(*evictSlowStoreScheduler)
	re.True(ok)
	for _, tc := range testCases {
		suite.T().Log(tc.name)
		for id, fn := range tc.networkSlowScoresFunc {
			storeInfo := suite.tc.GetStore(id)
			suite.tc.PutStore(storeInfo.Clone(fn))
		}

		checkNetworkSlowStore(re, es, suite.tc, tc.scheduleStore, tc.expectedSlow, tc.expectedPausedTransfer, tc.recovery)

		re.Equal(tc.expectedReachedLimit, reachedLimit)
		if reachedLimit {
			reachedLimit = false // reset for next iteration
		}
	}
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap"))
}

// TestNetworkSlowStoreLimitGaugeCannotRepublishAfterBury guards against
// detectAndHandleNetworkSlowStores' "reached limit" branch resurrecting
// slowStoreTriggerLimitGauge after a bury that lands between its pre-write
// removed-store check and the metric write. Unlike the sibling
// addNetworkSlowStoreLocked branch, nothing else sweeps this metric on a
// later round -- only deleteStore's final-removal cleanup does, which a mere
// tombstone (no full deletion) never reaches -- so only the fix's own
// post-write recheck can catch it.
func (suite *evictSlowStoreTestSuite) TestNetworkSlowStoreLimitGaugeCannotRepublishAfterBury() {
	re := suite.Require()
	defer slowStoreTriggerLimitGauge.Reset()

	es, ok := suite.es.(*evictSlowStoreScheduler)
	re.True(ok)
	// Simulate the paused-store slot already being occupied so storeID1 below
	// is routed into the "reached limit" branch instead of being evicted.
	es.conf.PausedNetworkSlowStores = []uint64{storeID4}

	suite.tc.PutStore(suite.tc.GetStore(storeID1).Clone(func(store *core.StoreInfo) {
		store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
			storeID2: 10,
			storeID3: 10,
			storeID4: 100,
		}
	}))

	const fp = "github.com/tikv/pd/pkg/schedule/schedulers/evictSlowStoreTriggerLimit"
	re.NoError(failpoint.EnableCall(fp, func() {
		suite.tc.PutStore(suite.tc.GetStore(storeID1).Clone(core.SetStoreState(metapb.StoreState_Tombstone)))
	}))
	defer func() { re.NoError(failpoint.Disable(fp)) }()

	es.detectAndHandleNetworkSlowStores(suite.tc)

	re.True(suite.tc.GetStore(storeID1).IsRemoved())
	re.False(slowStoreTriggerLimitGauge.DeleteLabelValues(strconv.FormatUint(storeID1, 10), string(networkSlowStore)))
}

// TestAddNetworkSlowStoreLockedSkipsGaugeOnPersistFailure guards against
// addNetworkSlowStoreLocked publishing evictedSlowStoreStatusGauge when the
// persist that's supposed to back it failed and was rolled back -- the pause
// never actually took effect (PauseLeaderTransfer is undone and
// networkSlowStoreRecoverStartAts doesn't get the entry), so publishing the
// gauge anyway would misreport an unpaused store as evicted, with nothing to
// ever clean it up: tryRecoverNetworkSlowStores only iterates
// networkSlowStoreRecoverStartAts, which this store was never added to.
func (suite *evictSlowStoreTestSuite) TestAddNetworkSlowStoreLockedSkipsGaugeOnPersistFailure() {
	re := suite.Require()
	defer evictedSlowStoreStatusGauge.Reset()

	es, ok := suite.es.(*evictSlowStoreScheduler)
	re.True(ok)

	suite.tc.PutStore(suite.tc.GetStore(storeID1).Clone(func(store *core.StoreInfo) {
		store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
			storeID2: 10,
			storeID3: 10,
			storeID4: 100,
		}
	}))

	const persistFailFP = "github.com/tikv/pd/pkg/schedule/schedulers/persistFail"
	re.NoError(failpoint.Enable(persistFailFP, "return(true)"))
	es.detectAndHandleNetworkSlowStores(suite.tc)
	re.NoError(failpoint.Disable(persistFailFP))

	re.NotContains(es.conf.networkSlowStoreRecoverStartAts, uint64(storeID1))
	re.False(evictedSlowStoreStatusGauge.DeleteLabelValues(strconv.FormatUint(storeID1, 10), string(networkSlowStore)))

	// Retrying once persistence works must succeed normally.
	es.detectAndHandleNetworkSlowStores(suite.tc)
	re.Contains(es.conf.networkSlowStoreRecoverStartAts, uint64(storeID1))
	re.True(evictedSlowStoreStatusGauge.DeleteLabelValues(strconv.FormatUint(storeID1, 10), string(networkSlowStore)),
		"the gauge must exist by now, so DeleteLabelValues should find and remove it")
}

func (suite *evictSlowStoreTestSuite) TestNetworkSlowStoreSwitchEnableToDisable() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap", "return(true)"))

	es, ok := suite.es.(*evictSlowStoreScheduler)
	re.True(ok)
	storeInfo := suite.tc.GetStore(storeID1)
	suite.tc.PutStore(storeInfo.Clone(func(store *core.StoreInfo) {
		store.GetStoreStats().NetworkSlowScores = map[uint64]uint64{
			storeID2: 10,
			storeID3: 10,
			storeID4: 100,
		}
	}))

	suite.es.Schedule(suite.tc, false)
	checkNetworkSlowStore(re, es, suite.tc, storeID1, true, true, false)

	es.conf.EnableNetworkSlowStore = false
	suite.es.Schedule(suite.tc, false)
	re.NotContains(es.conf.PausedNetworkSlowStores, storeID1)
	checkNetworkSlowStore(re, es, suite.tc, storeID1, false, false, false)
	re.True(suite.tc.BasicCluster.GetStore(storeID2).AllowLeaderTransferIn())
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap"))
}

func checkNetworkSlowStore(
	re *require.Assertions,
	es *evictSlowStoreScheduler,
	tc *mockcluster.Cluster,
	storeID uint64,
	expectedSlow bool,
	expectedPausedTransfer bool,
	recovery bool,
) {
	if recovery {
		ts, ok := es.conf.networkSlowStoreRecoverStartAts[storeID]
		re.True(ok)
		re.Nil(ts)
		es.scheduleNetworkSlowStore(tc)
		ts, ok = es.conf.networkSlowStoreRecoverStartAts[storeID]
		re.True(ok)
		re.NotNil(ts)
	}

	es.scheduleNetworkSlowStore(tc)

	_, ok := es.conf.networkSlowStoreRecoverStartAts[storeID]
	re.Equal(expectedSlow, ok)
	if expectedPausedTransfer {
		re.Contains(es.conf.PausedNetworkSlowStores, storeID)
	} else {
		re.NotContains(es.conf.PausedNetworkSlowStores, storeID)
	}
	re.Equal(expectedPausedTransfer, !tc.GetStore(storeID).AllowLeaderTransferIn())

	// check the value from storage.
	var persistValue evictSlowStoreSchedulerConfig
	_ = es.conf.load(&persistValue)
	_, ok = persistValue.networkSlowStoreRecoverStartAts[storeID]
	re.False(ok)
	if expectedPausedTransfer {
		re.Contains(persistValue.PausedNetworkSlowStores, storeID)
	} else {
		re.NotContains(persistValue.PausedNetworkSlowStores, storeID)
	}
}

func (suite *evictSlowStoreTestSuite) TestEvictSlowStorePrepare() {
	re := suite.Require()
	es2, ok := suite.es.(*evictSlowStoreScheduler)
	re.True(ok)
	re.Empty(es2.conf.evictedStores())
	// prepare with no evict store.
	err := suite.es.PrepareConfig(suite.tc)
	re.NoError(err)

	re.NoError(es2.conf.setEvictedStoresAndPersist([]uint64{1}))
	re.ElementsMatch([]uint64{1}, es2.conf.evictedStores())
	re.False(es2.conf.readyForRecovery())
	// prepare with evict store.
	err = suite.es.PrepareConfig(suite.tc)
	re.NoError(err)
}

// TestEvictSlowStorePrepareFailureUndoneByCleanConfig: PrepareConfig applies every mark it
// can and reports the failures; the CleanConfig that Controller.AddScheduler and
// AddSchedulerHandler run on that failure then undoes each mark exactly once.
func (suite *evictSlowStoreTestSuite) TestEvictSlowStorePrepareFailureUndoneByCleanConfig() {
	re := suite.Require()
	es2, ok := suite.es.(*evictSlowStoreScheduler)
	re.True(ok)

	// Store 5 is not in the cluster, so pausing and evicting it fails.
	re.NoError(es2.conf.setEvictedStoresAndPersist([]uint64{1, 2}))
	es2.conf.PausedNetworkSlowStores = []uint64{3, 5}
	es2.conf.EvictedNetworkSlowStores = []uint64{5}
	re.Error(suite.es.PrepareConfig(suite.tc))
	re.True(suite.tc.GetStore(1).EvictedAsSlowStore())
	re.True(suite.tc.GetStore(2).EvictedAsSlowStore())
	re.False(suite.tc.GetStore(3).AllowLeaderTransferIn())

	suite.es.CleanConfig(suite.tc)
	requireSlowMarkCleared(re, suite.tc, 1, 2)
	// The pause on store 3 is released exactly once.
	re.True(suite.tc.GetStore(3).AllowLeaderTransferIn())
	re.NoError(suite.tc.PauseLeaderTransfer(3, constant.In))
	re.False(suite.tc.GetStore(3).AllowLeaderTransferIn())
	suite.tc.ResumeLeaderTransfer(3, constant.In)
}

// TestEvictSlowStoreCleanConfigReleasesMarksOnPersistFailure: the final cleanup releases
// every disk-evicted mark even if the empty set cannot be persisted, because nothing runs
// afterwards to retry. A cleanup during scheduling keeps the set and the marks instead, and
// the next cycle retries.
func (suite *evictSlowStoreTestSuite) TestEvictSlowStoreCleanConfigReleasesMarksOnPersistFailure() {
	re := suite.Require()
	es2, ok := suite.es.(*evictSlowStoreScheduler)
	re.True(ok)
	const persistFail = "github.com/tikv/pd/pkg/schedule/schedulers/persistFail"

	re.NoError(es2.conf.setEvictedStoresAndPersist([]uint64{999, 1, 2}))
	re.NoError(failpoint.Enable(persistFail, "return(true)"))
	// Pruning 999 cannot be persisted, so 999 stays in the set and prepare fails; 1 and 2
	// are still marked and CleanConfig, as run by the controller, must release them.
	re.Error(suite.es.PrepareConfig(suite.tc))
	re.True(suite.tc.GetStore(1).EvictedAsSlowStore())
	re.True(suite.tc.GetStore(2).EvictedAsSlowStore())
	suite.es.CleanConfig(suite.tc)
	re.Empty(es2.conf.evictedStores())
	requireSlowMarkCleared(re, suite.tc, 1, 2)
	// A repeated final cleanup is a no-op.
	suite.es.CleanConfig(suite.tc)
	requireSlowMarkCleared(re, suite.tc, 1, 2)
	re.NoError(failpoint.Disable(persistFail))

	re.NoError(es2.conf.setEvictedStoresAndPersist([]uint64{1}))
	re.NoError(suite.es.PrepareConfig(suite.tc))
	re.NoError(failpoint.Enable(persistFail, "return(true)"))
	es2.cleanupEvictLeader(suite.tc, false)
	re.Equal([]uint64{1}, es2.conf.evictedStores())
	re.True(suite.tc.GetStore(1).EvictedAsSlowStore())
	re.NoError(failpoint.Disable(persistFail))
	es2.cleanupEvictLeader(suite.tc, false)
	re.Empty(es2.conf.evictedStores())
	requireSlowMarkCleared(re, suite.tc, 1)
}

func (suite *evictSlowStoreTestSuite) TestEvictSlowStorePersistFail() {
	re := suite.Require()
	persisFail := "github.com/tikv/pd/pkg/schedule/schedulers/persistFail"
	re.NoError(failpoint.Enable(persisFail, "return(true)"))

	storeInfo := suite.tc.GetStore(1)
	newStoreInfo := storeInfo.Clone(func(store *core.StoreInfo) {
		store.GetStoreStats().SlowScore = 100
	})
	suite.tc.PutStore(newStoreInfo)
	re.True(suite.es.IsScheduleAllowed(suite.tc))
	// Add evict leader scheduler to store 1
	ops, _ := suite.es.Schedule(suite.tc, false)
	re.Empty(ops)
	re.NoError(failpoint.Disable(persisFail))
	ops, _ = suite.es.Schedule(suite.tc, false)
	re.NotEmpty(ops)
}

func TestEvictSlowStoreBatch(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	// Add stores
	tc.AddLeaderStore(1, 0)
	tc.AddLeaderStore(2, 0)
	tc.AddLeaderStore(3, 0)
	// Add regions with leader in store 1
	for i := range 10000 {
		tc.AddLeaderRegion(uint64(i), 1, 2)
	}

	storage := storage.NewStorageWithMemoryBackend()
	es, err := CreateScheduler(types.EvictSlowStoreScheduler, oc, storage, ConfigSliceDecoder(types.EvictSlowStoreScheduler, []string{}), nil)
	re.NoError(err)
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap", "return(true)"))
	storeInfo := tc.GetStore(1)
	newStoreInfo := storeInfo.Clone(func(store *core.StoreInfo) {
		store.GetStoreStats().SlowScore = 100
	})
	tc.PutStore(newStoreInfo)
	re.True(es.IsScheduleAllowed(tc))
	// Add evict leader scheduler to store 1
	var ops []*operator.Operator
	testutil.Eventually(re, func() bool {
		ops, _ = es.Schedule(tc, false)
		return len(ops) == EvictLeaderBatchSize
	})
	operatorutil.CheckMultiTargetTransferLeader(re, ops[0], operator.OpLeader, 1, []uint64{2})
	re.Equal(types.EvictSlowStoreScheduler.String(), ops[0].Desc())

	es.(*evictSlowStoreScheduler).conf.Batch = 5
	re.NoError(es.(*evictSlowStoreScheduler).conf.save())
	testutil.Eventually(re, func() bool {
		ops, _ = es.Schedule(tc, false)
		return len(ops) == 5
	})

	es.(*evictSlowStoreScheduler).conf.Batch = maxEvictLeaderBatchSize
	re.NoError(es.(*evictSlowStoreScheduler).conf.save())
	testutil.Eventually(re, func() bool {
		ops, _ = es.Schedule(tc, false)
		return len(ops) == maxEvictLeaderBatchSize
	})

	newStoreInfo = storeInfo.Clone(func(store *core.StoreInfo) {
		store.GetStoreStats().SlowScore = 0
	})

	tc.PutStore(newStoreInfo)
	// no slow store need to evict.
	ops, _ = es.Schedule(tc, false)
	re.Empty(ops)

	es2, ok := es.(*evictSlowStoreScheduler)
	re.True(ok)
	re.Empty(es2.conf.evictedStores())

	// check the value from storage.
	var persistValue evictSlowStoreSchedulerConfig
	err = es2.conf.load(&persistValue)
	re.NoError(err)

	re.Equal(es2.conf.EvictedStores, persistValue.EvictedStores)
	re.Empty(persistValue.evictedStores())
	re.True(persistValue.readyForRecovery())
	re.Equal(maxEvictLeaderBatchSize, persistValue.Batch)
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap"))
}

func TestEvictSlowStoreBatchLimit(t *testing.T) {
	re := require.New(t)
	cancel, _, _, oc := prepareSchedulersTest()
	defer cancel()

	es, err := CreateScheduler(types.EvictSlowStoreScheduler, oc, storage.NewStorageWithMemoryBackend(), ConfigSliceDecoder(types.EvictSlowStoreScheduler, []string{}), nil)
	re.NoError(err)

	body, err := json.Marshal(map[string]any{"batch": maxEvictLeaderBatchSize})
	re.NoError(err)
	req := httptest.NewRequest(http.MethodPost, "/config", bytes.NewReader(body))
	resp := httptest.NewRecorder()
	es.ServeHTTP(resp, req)
	re.Equal(http.StatusOK, resp.Code)
	re.Equal(maxEvictLeaderBatchSize, es.(*evictSlowStoreScheduler).conf.getBatch())

	body, err = json.Marshal(map[string]any{"batch": 1.5})
	re.NoError(err)
	req = httptest.NewRequest(http.MethodPost, "/config", bytes.NewReader(body))
	resp = httptest.NewRecorder()
	es.ServeHTTP(resp, req)
	re.Equal(http.StatusBadRequest, resp.Code)
	re.Equal(maxEvictLeaderBatchSize, es.(*evictSlowStoreScheduler).conf.getBatch())
}

func TestRecoveryTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		cancel, _, tc, oc := prepareSchedulersTest()
		defer cancel()

		// Add stores 1, 2, 3 with different leader counts
		tc.AddLeaderStore(1, 10)
		tc.AddLeaderStore(2, 0)
		tc.AddLeaderStore(3, 0)

		// Add regions with leader in store 1
		for i := range 10 {
			tc.AddLeaderRegion(uint64(i), 1, 2, 3)
		}

		storage := storage.NewStorageWithMemoryBackend()
		es, err := CreateScheduler(types.EvictSlowStoreScheduler, oc, storage,
			ConfigSliceDecoder(types.EvictSlowStoreScheduler, []string{}), nil)
		re.NoError(err)
		bs, err := CreateScheduler(types.BalanceLeaderScheduler, oc, storage,
			ConfigSliceDecoder(types.BalanceLeaderScheduler, []string{}), nil)
		re.NoError(err)

		var recoveryTimeInSec uint64 = 1
		recoveryTime := 1 * time.Second
		es.(*evictSlowStoreScheduler).conf.RecoverySec = recoveryTimeInSec

		// Mark store 1 as slow
		storeInfo := tc.GetStore(1)
		slowStore := storeInfo.Clone(func(store *core.StoreInfo) {
			store.GetStoreStats().SlowScore = 100
		})
		tc.PutStore(slowStore)

		// Verify store is marked for eviction
		ops, _ := es.Schedule(tc, false)
		re.NotEmpty(ops)
		re.Equal(types.EvictSlowStoreScheduler.String(), ops[0].Desc())
		re.ElementsMatch([]uint64{1}, es.(*evictSlowStoreScheduler).conf.evictedStores())

		// Store recovers from being slow
		synctest.Sleep(recoveryTime)
		recoveredStore := storeInfo.Clone(func(store *core.StoreInfo) {
			store.GetStoreStats().SlowScore = 0
		})
		tc.PutStore(recoveredStore)

		// Should not recover immediately due to recovery time window
		for range 10 {
			// trigger recovery check
			es.Schedule(tc, false)
			ops, _ = bs.Schedule(tc, false)
			re.Empty(ops)
			re.ElementsMatch([]uint64{1}, es.(*evictSlowStoreScheduler).conf.evictedStores())
		}

		// Store is slow again before recovery time is over
		synctest.Sleep(recoveryTime / 2)
		slowStore = storeInfo.Clone(func(store *core.StoreInfo) {
			store.GetStoreStats().SlowScore = 100
		})
		tc.PutStore(slowStore)
		synctest.Sleep(recoveryTime / 2)
		// Should not recover due to recovery time window recalculation
		for range 10 {
			// trigger recovery check
			es.Schedule(tc, false)
			ops, _ = bs.Schedule(tc, false)
			re.Empty(ops)
			re.ElementsMatch([]uint64{1}, es.(*evictSlowStoreScheduler).conf.evictedStores())
		}

		// Store recovers from being slow
		synctest.Sleep(recoveryTime)
		recoveredStore = storeInfo.Clone(func(store *core.StoreInfo) {
			store.GetStoreStats().SlowScore = 0
		})
		tc.PutStore(recoveredStore)

		// Should not recover immediately due to recovery time window
		for range 10 {
			// trigger recovery check
			es.Schedule(tc, false)
			ops, _ = bs.Schedule(tc, false)
			re.Empty(ops)
			re.ElementsMatch([]uint64{1}, es.(*evictSlowStoreScheduler).conf.evictedStores())
		}

		// Should now recover
		synctest.Sleep(recoveryTime)
		// trigger recovery check
		es.Schedule(tc, false)

		ops, _ = bs.Schedule(tc, false)
		re.Empty(ops)
		re.Empty(es.(*evictSlowStoreScheduler).conf.evictedStores())

		// Verify persistence
		var persistValue evictSlowStoreSchedulerConfig
		err = es.(*evictSlowStoreScheduler).conf.load(&persistValue)
		re.NoError(err)
		re.Empty(persistValue.evictedStores())
		re.True(persistValue.readyForRecovery())
	})
}

func TestEvictSlowStoreHotLeaderLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		clean, _, tc, oc := prepareSchedulersTest(true)
		defer clean()
		ctx, cancel := context.WithCancel(t.Context())
		storage := storage.NewStorageWithMemoryBackend()
		controller := NewController(ctx, tc, storage, oc)
		defer func() {
			cancel()
			controller.Wait()
		}()

		tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1"})
		tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1"})
		tc.AddLabelsStore(3, 0, map[string]string{"zone": "z1"})
		tc.AddLabelsStore(4, 0, map[string]string{"zone": "z2"})
		tc.AddLabelsStore(5, 0, map[string]string{"zone": "z3"})
		tc.AddLeaderRegion(1, 1, 4, 5)
		for _, id := range []uint64{1, 2, 3} {
			setStoreSlowScore(tc, id, 100)
		}
		tc.SetLeaderScheduleLimit(1)

		typ := types.EvictSlowStoreScheduler
		scheduler, err := CreateScheduler(typ, oc, storage, ConfigSliceDecoder(typ, nil))
		re.NoError(err)
		enableGroupEviction(re, tc, scheduler, "zone", "zone")
		conf := scheduler.(*evictSlowStoreScheduler).conf
		conf.RecoverySec = 1
		conf.EnableNetworkSlowStore = true
		// Restore a network eviction on the store that will also be marked for disk slowness.
		conf.PausedNetworkSlowStores = []uint64{1}
		conf.EvictedNetworkSlowStores = []uint64{1}

		re.NoError(controller.AddScheduler(scheduler))
		synctest.Wait()
		synctest.Sleep(MinScheduleInterval)
		re.ElementsMatch([]uint64{1, 2, 3}, conf.evictedStores())
		re.Equal([]uint64{1}, conf.getEvictNetworkSlowStores())
		re.False(tc.GetStore(1).AllowLeaderTransferIn())
		op := oc.GetOperator(1)
		re.NotNil(op)
		re.Equal(scheduler.GetName(), op.Desc())

		tc.SetLeaderScheduleLimit(0)
		re.True(oc.RemoveOperator(op))
		tc.DeleteStore(tc.GetStore(2))
		tc.PutStore(tc.GetStore(3).Clone(core.SetStoreState(metapb.StoreState_Tombstone)))
		synctest.Sleep(MinScheduleInterval)
		re.Empty(oc.GetOperatorsOfKind(operator.OpLeader))
		re.ElementsMatch([]uint64{1}, conf.evictedStores())
		re.False(tc.GetStore(3).EvictedAsSlowStore())
		re.True(tc.GetStore(1).EvictedAsSlowStore())

		synctest.Sleep(time.Second + MaxScheduleInterval)
		re.Empty(conf.getPausedNetworkSlowStores())
		re.Empty(conf.getEvictNetworkSlowStores())
		re.True(tc.GetStore(1).AllowLeaderTransferIn())
		re.True(tc.GetStore(1).EvictedAsSlowStore(), "the disk mark must survive network recovery")

		setStoreSlowScore(tc, 1, 1)
		synctest.Sleep(500 * time.Millisecond)
		re.True(tc.GetStore(1).EvictedAsSlowStore(), "the disk recovery window must elapse")
		synctest.Sleep(time.Second + MaxScheduleInterval)
		re.False(tc.GetStore(1).EvictedAsSlowStore())
		re.Empty(conf.evictedStores())
		re.Empty(oc.GetOperatorsOfKind(operator.OpLeader))
		re.Empty(oc.GetWaitingOperators())

		var persisted evictSlowStoreSchedulerConfig
		re.NoError(conf.load(&persisted))
		re.Empty(persisted.evictedStores())
		re.Empty(persisted.getPausedNetworkSlowStores())
		re.Empty(persisted.getEvictNetworkSlowStores())
	})
}

// buryAfterGetStoresCluster wraps a sche.SchedulerCluster and buries the
// target store as a side effect of the first GetStores() call, but still
// returns the pre-bury snapshot from that call -- modeling
// detectAndHandleNetworkSlowStores's liveStores snapshot racing a concurrent
// bury that completes before the store is actually acted on.
type buryAfterGetStoresCluster struct {
	sche.SchedulerCluster
	tc     *mockcluster.Cluster
	target uint64
	buried bool
}

func (c *buryAfterGetStoresCluster) GetStores() []*core.StoreInfo {
	stores := c.SchedulerCluster.GetStores()
	if !c.buried {
		c.buried = true
		if target := c.tc.GetStore(c.target); target != nil {
			c.tc.PutStore(target.Clone(core.SetStoreState(metapb.StoreState_Tombstone)))
		}
	}
	return stores
}

func (suite *evictSlowStoreTestSuite) TestDetectAndHandleNetworkSlowStoresSkipsBuriedTarget() {
	re := suite.Require()
	es := suite.es.(*evictSlowStoreScheduler)

	// storeID2/3/4 unanimously report storeID1 as problematic -- the same
	// consensus setup as TestNetworkSlowStoreUsesOnlyLiveStores, enough to
	// make isNetworkSlowStore return true for storeID1 via the "all others
	// report problems" branch.
	scores := map[uint64]map[uint64]uint64{
		storeID1: {storeID2: 100, storeID3: 100, storeID4: 100},
		storeID2: {storeID1: 100},
		storeID3: {storeID1: 100},
		storeID4: {storeID1: 100},
	}
	for storeID, networkScores := range scores {
		store := suite.tc.GetStore(storeID)
		suite.tc.PutStore(store.Clone(func(store *core.StoreInfo) {
			store.GetStoreStats().NetworkSlowScores = networkScores
		}))
	}

	wrapped := &buryAfterGetStoresCluster{SchedulerCluster: suite.tc, tc: suite.tc, target: storeID1}
	es.detectAndHandleNetworkSlowStores(wrapped)

	re.NotContains(es.conf.PausedNetworkSlowStores, uint64(storeID1))
	re.NotContains(es.conf.networkSlowStoreRecoverStartAts, uint64(storeID1))
}

func TestCalculateAvgScore(t *testing.T) {
	re := require.New(t)
	// Empty map
	re.Equal(uint64(0), calculateAvgScore(map[uint64]uint64{}))
	// Single value
	re.Equal(uint64(10), calculateAvgScore(map[uint64]uint64{1: 10}))
	// Multiple values
	re.Equal(uint64(5), calculateAvgScore(map[uint64]uint64{1: 2, 2: 5, 3: 8}))
	// All zeros
	re.Equal(uint64(0), calculateAvgScore(map[uint64]uint64{1: 0, 2: 0}))
}

func setStoreSlowScore(tc *mockcluster.Cluster, id uint64, score uint64) {
	tc.PutStore(tc.GetStore(id).Clone(func(store *core.StoreInfo) {
		store.GetStoreStats().SlowScore = score
	}))
}

func createTestEvictSlowStoreScheduler(re *require.Assertions, oc *operator.Controller) Scheduler {
	es, err := CreateScheduler(types.EvictSlowStoreScheduler, oc, storage.NewStorageWithMemoryBackend(), ConfigSliceDecoder(types.EvictSlowStoreScheduler, []string{}), nil)
	re.NoError(err)
	return es
}

// setIsolationRule overwrites the default placement rule so every rule enforces the given
// isolation level over the given location labels, which is what defines the drainable domain.
func setIsolationRule(re *require.Assertions, tc *mockcluster.Cluster, isolationLevel string, locationLabels ...string) {
	re.NoError(tc.SetRule(&placement.Rule{
		GroupID:        placement.DefaultGroupID,
		ID:             placement.DefaultRuleID,
		Role:           placement.Voter,
		Count:          3,
		LocationLabels: locationLabels,
		IsolationLevel: isolationLevel,
	}))
}

// enableGroupEviction turns group eviction on (it is off by default) and defines the drainable
// domain through the placement rules, which are the two preconditions for grouping.
func enableGroupEviction(re *require.Assertions, tc *mockcluster.Cluster, es Scheduler, isolationLevel string, locationLabels ...string) {
	setIsolationRule(re, tc, isolationLevel, locationLabels...)
	es.(*evictSlowStoreScheduler).conf.EnableGroupEviction = true
}

// TestEvictSlowStoreSameZoneGroup: two slow stores sharing a zone are both evicted.
func TestEvictSlowStoreSameZoneGroup(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap"))
	}()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "zone", "zone", "host")
	conf := es.(*evictSlowStoreScheduler).conf

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)

	ops, _ := es.Schedule(tc, false)
	re.Len(ops, 2)
	re.ElementsMatch([]uint64{1, 2}, conf.evictedStores())
	re.True(tc.GetStore(1).EvictedAsSlowStore())
	re.True(tc.GetStore(2).EvictedAsSlowStore())
}

// TestEvictSlowStoreCrossZoneNoEvict: slow stores spanning two zones evict nothing.
func TestEvictSlowStoreCrossZoneNoEvict(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 3, 1, 4)

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "zone", "zone", "host")
	conf := es.(*evictSlowStoreScheduler).conf

	// One slow store in z1, another in z2.
	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 3, 100)

	ops, _ := es.Schedule(tc, false)
	re.Empty(ops)
	re.Empty(conf.evictedStores())
	re.False(tc.GetStore(1).EvictedAsSlowStore())
	re.False(tc.GetStore(3).EvictedAsSlowStore())
}

// TestEvictSlowStoreNoIsolationRule: without uniform rule isolation, 2+ slow stores
// fall back to the conservative do-nothing behavior. Group eviction is enabled, so the
// missing isolation rule is the only thing that keeps the stores from being evicted.
func TestEvictSlowStoreNoIsolationRule(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)
	// Note: no isolation rule set; the default rule has an empty isolation level.

	es := createTestEvictSlowStoreScheduler(re, oc)
	conf := es.(*evictSlowStoreScheduler).conf
	// Enable grouping directly: enableGroupEviction would also install an isolation rule.
	conf.EnableGroupEviction = true
	_, ok := groupIsolationLabels(tc)
	re.False(ok)

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)

	ops, _ := es.Schedule(tc, false)
	re.Empty(ops)
	re.Empty(conf.evictedStores())
	re.False(tc.GetStore(1).EvictedAsSlowStore())
	re.False(tc.GetStore(2).EvictedAsSlowStore())
}

// TestEvictSlowStoreFollowerRuleNoGroup: voters are limited to z1 and z2 and z3 holds only a
// follower, so z3 cannot take leaders and draining z1 would leave a single destination zone.
// Every rule isolates by zone, but the follower rule must still disable grouping.
func TestEvictSlowStoreFollowerRuleNoGroup(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)
	re.NoError(tc.SetRule(&placement.Rule{
		GroupID:          placement.DefaultGroupID,
		ID:               placement.DefaultRuleID,
		Role:             placement.Voter,
		Count:            2,
		LabelConstraints: []placement.LabelConstraint{{Key: "zone", Op: placement.In, Values: []string{"z1", "z2"}}},
		LocationLabels:   []string{"zone", "host"},
		IsolationLevel:   "zone",
	}))
	re.NoError(tc.SetRule(&placement.Rule{
		GroupID:          placement.DefaultGroupID,
		ID:               "follower",
		Role:             placement.Follower,
		Count:            1,
		LabelConstraints: []placement.LabelConstraint{{Key: "zone", Op: placement.In, Values: []string{"z3"}}},
		LocationLabels:   []string{"zone", "host"},
		IsolationLevel:   "zone",
	}))

	es := createTestEvictSlowStoreScheduler(re, oc)
	conf := es.(*evictSlowStoreScheduler).conf
	conf.EnableGroupEviction = true
	_, ok := groupIsolationLabels(tc)
	re.False(ok)

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)

	ops, _ := es.Schedule(tc, false)
	re.Empty(ops)
	re.Empty(conf.evictedStores())
	re.False(tc.GetStore(1).EvictedAsSlowStore())
	re.False(tc.GetStore(2).EvictedAsSlowStore())
}

// TestEvictSlowStoreGroupEvictionDisabled: group eviction is off by default, so even with
// uniform zone isolation 2+ slow stores keep the conservative do-nothing behavior.
func TestEvictSlowStoreGroupEvictionDisabled(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)

	es := createTestEvictSlowStoreScheduler(re, oc)
	setIsolationRule(re, tc, "zone", "zone", "host")
	conf := es.(*evictSlowStoreScheduler).conf
	re.False(conf.isGroupEvictionEnabled()) // disabled by default

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)

	ops, _ := es.Schedule(tc, false)
	re.Empty(ops)
	re.Empty(conf.evictedStores())
}

// TestEvictSlowStoreGroupEvictionPersisted: the switch survives a config reload, and a config
// persisted before the field existed reads back as the disabled default.
func TestEvictSlowStoreGroupEvictionPersisted(t *testing.T) {
	re := require.New(t)
	cancel, _, _, oc := prepareSchedulersTest()
	defer cancel()

	legacyConfig := []byte(`{"recovery-duration":600,"batch":5}`)
	st := storage.NewStorageWithMemoryBackend()
	es, err := CreateScheduler(types.EvictSlowStoreScheduler, oc, st, ConfigJSONDecoder(legacyConfig), nil)
	re.NoError(err)
	conf := es.(*evictSlowStoreScheduler).conf
	re.False(conf.isGroupEvictionEnabled())

	re.NoError(st.SaveSchedulerConfig(es.GetName(), legacyConfig))
	re.NoError(es.ReloadConfig())
	re.False(conf.isGroupEvictionEnabled())

	// An explicitly persisted true is picked up.
	re.NoError(st.SaveSchedulerConfig(es.GetName(), []byte(`{"enable-group-eviction":true}`)))
	re.NoError(es.ReloadConfig())
	re.True(conf.isGroupEvictionEnabled())
}

// TestEvictSlowStoreMultiLevelMatch: isolation-level "rack" over location-labels
// "zone,rack,host" makes "zone,rack" the domain; two stores sharing both are evicted together.
func TestEvictSlowStoreMultiLevelMatch(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap"))
	}()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "rack": "r1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "rack": "r1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "rack": "r2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "rack": "r3", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "rack", "zone", "rack", "host")
	conf := es.(*evictSlowStoreScheduler).conf

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)

	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1, 2}, conf.evictedStores())
}

// TestEvictSlowStoreMultiLevelDiffer: with the "zone,rack" domain, stores in the same zone
// but different racks are NOT a single domain, so no group eviction.
func TestEvictSlowStoreMultiLevelDiffer(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "rack": "r1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "rack": "r2", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "rack": "r3", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "rack": "r4", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "rack", "zone", "rack", "host")
	conf := es.(*evictSlowStoreScheduler).conf

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)

	ops, _ := es.Schedule(tc, false)
	re.Empty(ops)
	re.Empty(conf.evictedStores())
}

// TestEvictSlowStoreSameIsolationValueDifferentPrefix: with isolation-level "rack" over
// location-labels "zone,rack,host", two stores that share the rack *value* but sit in
// different zones are different domains, because PD isolates on the whole "zone,rack"
// prefix. Comparing only the isolation-level label would wrongly group them.
func TestEvictSlowStoreSameIsolationValueDifferentPrefix(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	// Stores 1 and 2 both have rack=r1 but live in different zones.
	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "rack": "r1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z2", "rack": "r1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z3", "rack": "r2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z4", "rack": "r3", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "rack", "zone", "rack", "host")
	conf := es.(*evictSlowStoreScheduler).conf

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)

	ops, _ := es.Schedule(tc, false)
	re.Empty(ops)
	re.Empty(conf.evictedStores())
}

// TestGroupIsolationLabels covers how the drainable domain is derived from placement rules.
func TestGroupIsolationLabels(t *testing.T) {
	re := require.New(t)

	rule := func(id, isolationLevel string, locationLabels ...string) *placement.Rule {
		return &placement.Rule{
			GroupID:        placement.DefaultGroupID,
			ID:             id,
			Role:           placement.Voter,
			Count:          3,
			LocationLabels: locationLabels,
			IsolationLevel: isolationLevel,
		}
	}

	testCases := []struct {
		name     string
		rules    []*placement.Rule
		expected []string
		ok       bool
	}{
		{
			name:  "no isolation level",
			rules: []*placement.Rule{rule(placement.DefaultRuleID, "", "zone", "host")},
		},
		{
			name:  "isolation level not in location labels",
			rules: []*placement.Rule{rule(placement.DefaultRuleID, "zone", "rack", "host")},
		},
		{
			name:     "prefix up to the isolation level",
			rules:    []*placement.Rule{rule(placement.DefaultRuleID, "rack", "zone", "rack", "host")},
			expected: []string{"zone", "rack"},
			ok:       true,
		},
		{
			name: "all rules agree",
			rules: []*placement.Rule{
				rule(placement.DefaultRuleID, "zone", "zone", "host"),
				rule("extra", "zone", "zone", "host"),
			},
			expected: []string{"zone"},
			ok:       true,
		},
		{
			name: "one rule enforces no isolation",
			rules: []*placement.Rule{
				rule(placement.DefaultRuleID, "zone", "zone", "host"),
				rule("extra", "", "zone", "host"),
			},
		},
		{
			name: "rules disagree on the prefix",
			rules: []*placement.Rule{
				rule(placement.DefaultRuleID, "zone", "zone", "host"),
				rule("extra", "rack", "zone", "rack", "host"),
			},
		},
	}

	for _, testCase := range testCases {
		cancel, _, tc, _ := prepareSchedulersTest()
		for _, r := range testCase.rules {
			re.NoError(tc.SetRule(r), testCase.name)
		}
		labels, ok := groupIsolationLabels(tc)
		re.Equal(testCase.ok, ok, testCase.name)
		re.Equal(testCase.expected, labels, testCase.name)
		cancel()
	}
}

// TestEvictSlowStoreMissingLabel: a slow store missing an isolation label is never grouped.
func TestEvictSlowStoreMissingLabel(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"host": "h2"}) // no zone label
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "zone", "zone", "host")
	conf := es.(*evictSlowStoreScheduler).conf

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)

	ops, _ := es.Schedule(tc, false)
	re.Empty(ops)
	re.Empty(conf.evictedStores())
}

// TestEvictSlowStoreInsufficientHealthyZones: a topology with too few zones to
// absorb a zone drain blocks group eviction.
func TestEvictSlowStoreInsufficientHealthyZones(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	// Only z1 (slow) and z2 exist; draining z1 leaves a single healthy zone.
	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLeaderRegion(1, 1, 3)
	tc.AddLeaderRegion(2, 2, 3)

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "zone", "zone", "host")
	conf := es.(*evictSlowStoreScheduler).conf

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)

	ops, _ := es.Schedule(tc, false)
	re.Empty(ops)
	re.Empty(conf.evictedStores())
}

// TestEvictSlowStoreTiFlashNotAHealthyDomain: a TiFlash store must not count as a domain
// that can host leaders. TiFlash only carries learners, so it never appears in the per-region
// follower candidates a leader can move to, and counting its zone would let the guard approve
// draining z1 while only one real TiKV domain survives.
func TestEvictSlowStoreTiFlashNotAHealthyDomain(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	// z1 is slow, z2 has a healthy TiKV store, z3 has only a TiFlash store.
	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h4", core.EngineKey: core.EngineTiFlash})
	tc.AddLeaderRegion(1, 1, 3)
	tc.AddLeaderRegion(2, 2, 3)

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "zone", "zone", "host")
	conf := es.(*evictSlowStoreScheduler).conf

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)

	ops, _ := es.Schedule(tc, false)
	re.Empty(ops)
	re.Empty(conf.evictedStores())

	// Making z3 a real TiKV zone gives two surviving domains, so the drain is allowed.
	tc.AddLabelsStore(5, 0, map[string]string{"zone": "z3", "host": "h5"})
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1, 2}, conf.evictedStores())
}

// TestEvictSlowStoreReconcileAndFreeze: while draining a zone, newly-slow same-zone
// stores are added, but a slow store appearing in another zone freezes expansion.
func TestEvictSlowStoreReconcileAndFreeze(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap"))
	}()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(5, 0, map[string]string{"zone": "z1", "host": "h5"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)
	tc.AddLeaderRegion(5, 5, 3, 4)

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "zone", "zone", "host")
	conf := es.(*evictSlowStoreScheduler).conf

	// Step 1: only store 1 slow → single-store eviction.
	setStoreSlowScore(tc, 1, 100)
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1}, conf.evictedStores())

	// Step 2: store 2 (same zone) becomes slow → reconcile adds it.
	setStoreSlowScore(tc, 2, 100)
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1, 2}, conf.evictedStores())

	// Step 3: a store in another zone goes slow → freeze; a new z1 store is NOT added.
	setStoreSlowScore(tc, 3, 100)
	setStoreSlowScore(tc, 5, 100)
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1, 2}, conf.evictedStores())
	re.False(tc.GetStore(5).EvictedAsSlowStore())
}

// TestEvictSlowStoreGroupRecovery: the group is released only once every evicted
// store has recovered.
func TestEvictSlowStoreGroupRecovery(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap"))
	}()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "zone", "zone", "host")
	conf := es.(*evictSlowStoreScheduler).conf

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1, 2}, conf.evictedStores())

	// Only store 1 recovers: the group keeps draining (store 1 stays evicted).
	setStoreSlowScore(tc, 1, 0)
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1, 2}, conf.evictedStores())
	re.True(tc.GetStore(1).EvictedAsSlowStore())

	// Store 2 recovers too: the whole group is released.
	setStoreSlowScore(tc, 2, 0)
	es.Schedule(tc, false)
	re.Empty(conf.evictedStores())
	re.False(tc.GetStore(1).EvictedAsSlowStore())
	re.False(tc.GetStore(2).EvictedAsSlowStore())
}

// TestEvictSlowStoreReconcileInsufficientZones: when a group forms via single-store
// eviction followed by reconcile, the domain guard must still block expansion if the
// topology has too few healthy zones to absorb the whole zone being drained.
func TestEvictSlowStoreReconcileInsufficientZones(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap"))
	}()

	// Only two zones: z1 (slow) and z2. Draining all of z1 leaves a single healthy zone.
	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLeaderRegion(1, 1, 3)
	tc.AddLeaderRegion(2, 2, 3)

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "zone", "zone", "host")
	conf := es.(*evictSlowStoreScheduler).conf

	// Store 1 slow → single-store path evicts it (no domain guard on single-store path,
	// matching the pre-existing behavior).
	setStoreSlowScore(tc, 1, 100)
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1}, conf.evictedStores())

	// Store 2 (same zone) becomes slow → reconcile must NOT add it because the
	// topology only has 1 other zone (z2), below minRemainingHealthyDomains=2.
	setStoreSlowScore(tc, 2, 100)
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1}, conf.evictedStores())
	re.False(tc.GetStore(2).EvictedAsSlowStore())
}

// TestEvictSlowStoreRemovedMidDrain: a store that leaves the cluster while being
// evicted is dropped from the group; the remaining stores keep draining.
func TestEvictSlowStoreRemovedMidDrain(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap"))
	}()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "zone", "zone", "host")
	conf := es.(*evictSlowStoreScheduler).conf

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1, 2}, conf.evictedStores())

	// Store 1 is physically removed from the cluster mid-drain.
	tc.PutStore(tc.GetStore(1).Clone(func(store *core.StoreInfo) {
		store.GetMeta().NodeState = metapb.NodeState_Removed
	}))

	// Next cycle: store 1 is dropped from the eviction set; store 2 keeps draining.
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{2}, conf.evictedStores())
	re.False(tc.GetStore(1).EvictedAsSlowStore())
	re.True(tc.GetStore(2).EvictedAsSlowStore())
}

// TestEvictSlowStoreGroupIdempotent: repeated reconcile cycles never double-mark a
// store, so a single recovery fully clears the slow-evicted state.
func TestEvictSlowStoreGroupIdempotent(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/schedule/schedulers/transientRecoveryGap"))
	}()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "zone", "zone", "host")
	conf := es.(*evictSlowStoreScheduler).conf

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1, 2}, conf.evictedStores())

	// Several reconcile cycles with no change must not re-mark the stores.
	for range 5 {
		es.Schedule(tc, false)
	}
	re.ElementsMatch([]uint64{1, 2}, conf.evictedStores())

	// A single recovery must fully clear the evicted mark (counter back to zero).
	setStoreSlowScore(tc, 1, 0)
	setStoreSlowScore(tc, 2, 0)
	es.Schedule(tc, false)
	re.Empty(conf.evictedStores())
	re.False(tc.GetStore(1).EvictedAsSlowStore())
	re.False(tc.GetStore(2).EvictedAsSlowStore())
}

// TestEvictSlowStorePreparePrunesMissingPersistedStore: a persisted disk-evicted id whose
// store is gone or removed must not keep the scheduler from starting; it is pruned and the
// surviving set is persisted.
func (suite *evictSlowStoreTestSuite) TestEvictSlowStorePreparePrunesMissingPersistedStore() {
	re := suite.Require()
	es := suite.es.(*evictSlowStoreScheduler)

	suite.tc.PutStore(suite.tc.GetStore(3).Clone(func(store *core.StoreInfo) {
		store.GetMeta().NodeState = metapb.NodeState_Removed
	}))
	re.NoError(es.conf.setEvictedStoresAndPersist([]uint64{999, 1, 3}))
	re.NoError(suite.es.PrepareConfig(suite.tc))
	re.Equal([]uint64{1}, es.conf.evictedStores())
	re.True(suite.tc.GetStore(1).EvictedAsSlowStore())
	re.False(suite.tc.GetStore(3).EvictedAsSlowStore())

	var persisted evictSlowStoreSchedulerConfig
	re.NoError(es.conf.load(&persisted))
	re.Equal([]uint64{1}, persisted.evictedStoresLocked())
}

// TestEvictSlowStorePersistedFormatLegacyCompatible: evict-stores never holds more than one
// id, so a PD without group eviction restores, drains and recovers exactly the primary and
// never observes a multi-store value. The rest of the group lives in a field it ignores.
func TestEvictSlowStorePersistedFormatLegacyCompatible(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()
	for id := uint64(1); id <= 3; id++ {
		tc.AddLeaderStore(id, 0)
	}
	st := storage.NewStorageWithMemoryBackend()
	es, err := CreateScheduler(types.EvictSlowStoreScheduler, oc, st,
		ConfigSliceDecoder(types.EvictSlowStoreScheduler, nil), nil)
	re.NoError(err)
	conf := es.(*evictSlowStoreScheduler).conf

	type legacyConfig struct {
		EvictedStores []uint64 `json:"evict-stores"`
	}
	loadLegacy := func() legacyConfig {
		var legacy legacyConfig
		re.NoError(conf.load(&legacy))
		return legacy
	}

	re.NoError(conf.setEvictedStoresAndPersist([]uint64{1, 2, 3}))
	re.Equal([]uint64{1, 2, 3}, conf.evictedStores())
	re.Equal([]uint64{1}, loadLegacy().EvictedStores)
	var persisted evictSlowStoreSchedulerConfig
	re.NoError(conf.load(&persisted))
	re.Equal([]uint64{1}, persisted.EvictedStores)
	re.Equal([]uint64{2, 3}, persisted.EvictedGroupStores)

	// Dropping the primary promotes the next group member, so an older leader still drains
	// one store of the group.
	removed, err := conf.removeEvictedAndPersist([]uint64{1})
	re.NoError(err)
	re.Equal([]uint64{1}, removed)
	re.Equal([]uint64{2}, loadLegacy().EvictedStores)
	re.Equal([]uint64{2, 3}, conf.evictedStores())

	// A config written by an older PD (no group field) or by a development build that put
	// several ids in evict-stores is normalized on load.
	// The normalized layout is written back, so the stored value never keeps the multi-id
	// evict-stores an older leader would misread.
	re.NoError(st.SaveSchedulerConfig(es.GetName(), []byte(`{"evict-stores":[3,1]}`)))
	re.NoError(es.ReloadConfig())
	re.Equal([]uint64{3, 1}, conf.evictedStores())
	re.Equal([]uint64{3}, conf.EvictedStores)
	re.Equal([]uint64{1}, conf.EvictedGroupStores)
	re.Equal([]uint64{3}, loadLegacy().EvictedStores)
	re.NoError(conf.load(&persisted))
	re.Equal([]uint64{1}, persisted.EvictedGroupStores)

	re.NoError(st.SaveSchedulerConfig(es.GetName(), []byte(`{"evict-stores":[3,1]}`)))
	es2, err := CreateScheduler(types.EvictSlowStoreScheduler, oc, st,
		ConfigJSONDecoder([]byte(`{"evict-stores":[3,1]}`)), nil)
	re.NoError(err)
	re.Equal([]uint64{3}, es2.(*evictSlowStoreScheduler).conf.EvictedStores)
	re.Equal([]uint64{1}, es2.(*evictSlowStoreScheduler).conf.EvictedGroupStores)
	re.Equal([]uint64{3}, loadLegacy().EvictedStores)

	// The list API exposes the whole group.
	data, err := json.Marshal(conf)
	re.NoError(err)
	re.Contains(string(data), `"evict-group-stores":[1]`)
}

// TestEvictSlowStoreGroupEvictionRespectsBatchLimit: with several evicted stores one
// Schedule call still returns at most batch operators, and the store order rotates so every
// evicted store gets drained.
func TestEvictSlowStoreGroupEvictionRespectsBatchLimit(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	tc.AddLeaderStore(1, 0)
	tc.AddLeaderStore(2, 0)
	tc.AddLeaderStore(3, 0)
	tc.AddLeaderRegion(1, 1, 3)
	tc.AddLeaderRegion(2, 2, 3)

	es := createTestEvictSlowStoreScheduler(re, oc).(*evictSlowStoreScheduler)
	es.conf.Batch = 1
	re.NoError(es.conf.setEvictedStoresAndPersist([]uint64{1, 2}))

	sources := make(map[uint64]struct{})
	for range 4 {
		ops := es.schedulerEvictLeader(tc)
		re.Len(ops, 1)
		sources[ops[0].RegionID()] = struct{}{}
	}
	re.Len(sources, 2)

	es.conf.Batch = 3
	re.Len(es.schedulerEvictLeader(tc), 2)
}

// TestEvictSlowStorePrepareDoesNotOverwriteConcurrentReload: adding newly-slow stores reads,
// appends and persists the eviction set under one lock, so a ReloadConfig that commits after
// the stores were marked is kept.
func TestEvictSlowStorePrepareDoesNotOverwriteConcurrentReload(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	for id := uint64(1); id <= 3; id++ {
		tc.AddLeaderStore(id, 0)
	}
	st := storage.NewStorageWithMemoryBackend()
	es, err := CreateScheduler(types.EvictSlowStoreScheduler, oc, st,
		ConfigSliceDecoder(types.EvictSlowStoreScheduler, nil), nil)
	re.NoError(err)
	conf := es.(*evictSlowStoreScheduler).conf
	re.NoError(conf.setEvictedStoresAndPersist([]uint64{1}))
	re.NoError(es.PrepareConfig(tc))

	const fp = "github.com/tikv/pd/pkg/schedule/schedulers/beforeAddEvictedStores"
	re.NoError(failpoint.EnableCall(fp, func() {
		re.NoError(st.SaveSchedulerConfig(es.GetName(), []byte(`{"evict-stores":[1],"evict-group-stores":[3]}`)))
		re.NoError(es.ReloadConfig())
	}))
	defer func() {
		re.NoError(failpoint.Disable(fp))
	}()

	re.NoError(es.(*evictSlowStoreScheduler).prepareEvictLeader(tc, []uint64{2, 3}))
	re.Equal([]uint64{1, 3, 2}, conf.evictedStores())
	// Store 3 entered the set through the reload, which marked it; the duplicate mark made by
	// prepareEvictLeader is undone, so it stays marked exactly once.
	for _, id := range []uint64{1, 2, 3} {
		re.True(tc.GetStore(id).EvictedAsSlowStore(), "store %d", id)
	}

	var persisted evictSlowStoreSchedulerConfig
	re.NoError(conf.load(&persisted))
	re.Equal([]uint64{1, 3, 2}, persisted.evictedStoresLocked())

	es.(*evictSlowStoreScheduler).cleanupEvictLeader(tc, true)
	requireSlowMarkCleared(re, tc, 1, 2, 3)
}

// TestEvictSlowStoreReloadReconcilesSlowMarks: ids a reload adds to or removes from the disk
// eviction set get a slow-evicted mark or lose it, like on every other path, so a store in the
// set is never left eligible for leaders and the mark stays balanced.
func TestEvictSlowStoreReloadReconcilesSlowMarks(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	for id := uint64(1); id <= 3; id++ {
		tc.AddLeaderStore(id, 0)
	}
	st := storage.NewStorageWithMemoryBackend()
	es, err := CreateScheduler(types.EvictSlowStoreScheduler, oc, st,
		ConfigSliceDecoder(types.EvictSlowStoreScheduler, nil), nil)
	re.NoError(err)
	conf := es.(*evictSlowStoreScheduler).conf
	re.NoError(conf.setEvictedStoresAndPersist([]uint64{1, 2}))
	re.NoError(es.PrepareConfig(tc))

	re.NoError(st.SaveSchedulerConfig(es.GetName(), []byte(`{"evict-stores":[2],"evict-group-stores":[3]}`)))
	re.NoError(es.ReloadConfig())
	re.Equal([]uint64{2, 3}, conf.evictedStores())
	re.False(tc.GetStore(1).EvictedAsSlowStore())
	re.True(tc.GetStore(2).EvictedAsSlowStore())
	re.True(tc.GetStore(3).EvictedAsSlowStore())
	// Disk-evicted ids are not paused; only network slow stores are.
	re.True(tc.GetStore(3).AllowLeaderTransferIn())

	// An added id that cannot be marked (store 999 is not in the cluster) is dropped and
	// the applied set is persisted, so no id stays in the set without a mark.
	re.NoError(st.SaveSchedulerConfig(es.GetName(), []byte(`{"evict-stores":[2],"evict-group-stores":[3,999]}`)))
	re.NoError(es.ReloadConfig())
	re.Equal([]uint64{2, 3}, conf.evictedStores())
	var persisted evictSlowStoreSchedulerConfig
	re.NoError(conf.load(&persisted))
	re.Equal([]uint64{2, 3}, persisted.evictedStoresLocked())

	// Reloading the same value changes nothing.
	re.NoError(es.ReloadConfig())
	es.(*evictSlowStoreScheduler).cleanupEvictLeader(tc, true)
	requireSlowMarkCleared(re, tc, 1, 2, 3)
}

// requireSlowMarkCleared asserts that each store's slow-evicted counter is exactly zero: not
// marked, and one SlowStoreEvicted makes it marked (a negative counter would not).
func requireSlowMarkCleared(re *require.Assertions, tc *mockcluster.Cluster, ids ...uint64) {
	for _, id := range ids {
		re.False(tc.GetStore(id).EvictedAsSlowStore(), "store %d", id)
		re.NoError(tc.SlowStoreEvicted(id))
		re.True(tc.GetStore(id).EvictedAsSlowStore(), "store %d", id)
		tc.SlowStoreRecovered(id)
	}
}

// TestEvictSlowStoreExpandsDuringRecoveryWindow: while the evicted stores wait out
// recovery-duration, a same-domain store that becomes slow is drained right away, and the
// group is not released early because the recovery clock restarts.
func TestEvictSlowStoreExpandsDuringRecoveryWindow(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z1", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z2", "host": "h4"})
	tc.AddLabelsStore(5, 0, map[string]string{"zone": "z3", "host": "h5"})
	for id := uint64(1); id <= 3; id++ {
		tc.AddLeaderRegion(id, id, 4, 5)
	}

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "zone", "zone", "host")
	conf := es.(*evictSlowStoreScheduler).conf

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1, 2}, conf.evictedStores())

	// Both recover and start waiting out the default recovery-duration.
	setStoreSlowScore(tc, 1, 0)
	setStoreSlowScore(tc, 2, 0)
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1, 2}, conf.evictedStores())
	re.False(conf.readyForRecovery())

	// A third store in the same zone becomes slow inside the window.
	setStoreSlowScore(tc, 3, 100)
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1, 2, 3}, conf.evictedStores())
	re.True(tc.GetStore(3).EvictedAsSlowStore())
	re.False(conf.readyForRecovery())
}

// TestEvictSlowStorePlacementRulesDisabledNoGroup: with placement rules disabled the
// RuleManager keeps rules that are no longer enforced, so they must not authorize group
// eviction; multiple slow stores keep the conservative do-nothing behavior.
func TestEvictSlowStorePlacementRulesDisabledNoGroup(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "zone", "zone", "host")
	conf := es.(*evictSlowStoreScheduler).conf
	_, ok := groupIsolationLabels(tc)
	re.True(ok)

	tc.SetEnablePlacementRules(false)
	_, ok = groupIsolationLabels(tc)
	re.False(ok)

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)
	ops, _ := es.Schedule(tc, false)
	re.Empty(ops)
	re.Empty(conf.evictedStores())
}

// TestEvictSlowStoreBatchBoundsWorkPerCall: with many evicted stores and a small batch, one
// call serves only the next batch stores in round-robin order, so it never builds an
// operator for every evicted store, and consecutive calls cover the whole group.
func TestEvictSlowStoreBatchBoundsWorkPerCall(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	const n = 20
	tc.AddLeaderStore(n+1, 0)
	tc.AddLeaderStore(n+2, 0)
	evicted := make([]uint64, 0, n)
	for id := uint64(1); id <= n; id++ {
		tc.AddLeaderStore(id, 0)
		tc.AddLeaderRegion(id, id, n+1, n+2)
		evicted = append(evicted, id)
	}
	es := createTestEvictSlowStoreScheduler(re, oc).(*evictSlowStoreScheduler)
	es.conf.Batch = 3
	re.NoError(es.conf.setEvictedStoresAndPersist(evicted))

	seen := make(map[uint64]struct{})
	for call := range 7 {
		ops := es.schedulerEvictLeader(tc)
		re.Len(ops, 3)
		for i, op := range ops {
			// Region id equals the id of the store that leads it.
			re.Equal(uint64((call*3+i)%n+1), op.RegionID())
			seen[op.RegionID()] = struct{}{}
		}
	}
	re.Len(seen, n)
}

// backdateRecoveryClock simulates the scheduler not running for longer than
// recovery-duration, e.g. while it is paused or held back by the leader schedule limit.
func backdateRecoveryClock(conf *evictSlowStoreSchedulerConfig) {
	conf.Lock()
	defer conf.Unlock()
	conf.lastSlowStoreCaptureTS = time.Now().Add(-2 * time.Duration(conf.RecoverySec) * time.Second)
}

// TestEvictSlowStoreRecoveryWindowRestartsAfterGroupAdd: a store added while the group is
// recovering puts the group back into the slow state, so even if the next run comes after
// recovery-duration and the new member is healthy by then, a fresh window starts instead of
// the group being released at once.
func TestEvictSlowStoreRecoveryWindowRestartsAfterGroupAdd(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z1", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z2", "host": "h4"})
	tc.AddLabelsStore(5, 0, map[string]string{"zone": "z3", "host": "h5"})
	for id := uint64(1); id <= 3; id++ {
		tc.AddLeaderRegion(id, id, 4, 5)
	}

	es := createTestEvictSlowStoreScheduler(re, oc)
	enableGroupEviction(re, tc, es, "zone", "zone", "host")
	conf := es.(*evictSlowStoreScheduler).conf

	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1, 2}, conf.evictedStores())

	setStoreSlowScore(tc, 1, 0)
	setStoreSlowScore(tc, 2, 0)
	es.Schedule(tc, false) // the group starts waiting out recovery-duration

	setStoreSlowScore(tc, 3, 100)
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1, 2, 3}, conf.evictedStores())

	// The next run comes late and store 3 has recovered in between.
	backdateRecoveryClock(conf)
	setStoreSlowScore(tc, 3, 0)
	es.Schedule(tc, false)
	re.ElementsMatch([]uint64{1, 2, 3}, conf.evictedStores())
	re.False(conf.readyForRecovery())
	re.True(tc.GetStore(3).EvictedAsSlowStore())
}

// TestEvictSlowStoreRecoveryWindowRestartsAfterReEvict: a store evicted again after an
// earlier recovery gets a full recovery window, even if the next run comes late.
func TestEvictSlowStoreRecoveryWindowRestartsAfterReEvict(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	tc.AddLeaderStore(1, 0)
	tc.AddLeaderStore(2, 0)
	tc.AddLeaderStore(3, 0)
	tc.AddLeaderRegion(1, 1, 2, 3)

	es := createTestEvictSlowStoreScheduler(re, oc)
	conf := es.(*evictSlowStoreScheduler).conf

	setStoreSlowScore(tc, 1, 100)
	es.Schedule(tc, false)
	re.Equal([]uint64{1}, conf.evictedStores())
	setStoreSlowScore(tc, 1, 0)
	es.Schedule(tc, false) // recovered, waiting
	backdateRecoveryClock(conf)
	es.Schedule(tc, false) // window elapsed: released
	re.Empty(conf.evictedStores())

	setStoreSlowScore(tc, 1, 100)
	es.Schedule(tc, false)
	re.Equal([]uint64{1}, conf.evictedStores())

	backdateRecoveryClock(conf)
	setStoreSlowScore(tc, 1, 0)
	es.Schedule(tc, false)
	re.Equal([]uint64{1}, conf.evictedStores())
	re.False(conf.readyForRecovery())
	re.True(tc.GetStore(1).EvictedAsSlowStore())
}

// TestEvictSlowStoreHealthyDomainsUseLiveStores: the cluster passed to Schedule caches
// GetStores() for the whole call, and network slow-store handling earlier in that call can
// pause leader transfer into a store. The healthy-domain count must see that pause, or a
// domain whose only store was just paused would still admit a group drain.
func TestEvictSlowStoreHealthyDomainsUseLiveStores(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)

	es := createTestEvictSlowStoreScheduler(re, oc).(*evictSlowStoreScheduler)
	enableGroupEviction(re, tc, es, "zone", "zone", "host")
	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)

	// The snapshot is taken first; store 4, the only store in z3, is then paused as network
	// detection would do earlier in the same Schedule call. Only z2 can take leaders.
	cache := newCacheCluster(tc)
	re.NoError(tc.PauseLeaderTransfer(4, constant.In))
	es.scheduleDiskSlowStore(cache)
	re.Empty(es.conf.evictedStores())
	re.False(tc.GetStore(1).EvictedAsSlowStore())

	// With store 4 available again the same setup is admitted.
	tc.ResumeLeaderTransfer(4, constant.In)
	es.scheduleDiskSlowStore(newCacheCluster(tc))
	re.ElementsMatch([]uint64{1, 2}, es.conf.evictedStores())
}

// TestEvictSlowStoreConfigUpdateKeepsPersistedEvictions: in scheduling MCS, PD serves config
// updates from a handler-only copy that never reloads. Updating batch through it must keep the
// eviction the scheduling service persisted, or the service's reload would release the store
// before it recovers.
func TestEvictSlowStoreConfigUpdateKeepsPersistedEvictions(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	tc.AddLeaderStore(1, 10)
	tc.AddLeaderStore(2, 0)
	tc.AddLeaderStore(3, 0)
	tc.AddLeaderRegion(1, 1, 2, 3)

	st := storage.NewStorageWithMemoryBackend()
	service, err := CreateScheduler(types.EvictSlowStoreScheduler, oc, st, ConfigSliceDecoder(types.EvictSlowStoreScheduler, []string{}), nil)
	re.NoError(err)
	handlerOnly, err := CreateScheduler(types.EvictSlowStoreScheduler, oc, st, ConfigSliceDecoder(types.EvictSlowStoreScheduler, []string{}), nil)
	re.NoError(err)

	setStoreSlowScore(tc, 1, 100)
	service.Schedule(tc, false)
	serviceConf := service.(*evictSlowStoreScheduler).conf
	re.Equal([]uint64{1}, serviceConf.evictedStores())
	re.Empty(handlerOnly.(*evictSlowStoreScheduler).conf.evictedStores())

	body, err := json.Marshal(map[string]any{"batch": 5})
	re.NoError(err)
	resp := httptest.NewRecorder()
	handlerOnly.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, "/config", bytes.NewReader(body)))
	re.Equal(http.StatusOK, resp.Code)

	// The service's config watcher reloads the saved config.
	re.NoError(service.ReloadConfig())
	re.Equal([]uint64{1}, serviceConf.evictedStores())
	re.Equal(5, serviceConf.getBatch())
	re.True(tc.GetStore(1).EvictedAsSlowStore())
}

// TestEvictSlowStoreHealthyDomainsMatchVoterRule: voters are limited to z1-z3, so the healthy
// z4 store can never hold a leader. With z1 drained and z3 unavailable only z2 is left, and the
// group drain must not be admitted.
func TestEvictSlowStoreHealthyDomainsMatchVoterRule(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h4"})
	tc.AddLabelsStore(5, 0, map[string]string{"zone": "z4", "host": "h5"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)
	re.NoError(tc.SetRule(&placement.Rule{
		GroupID:          placement.DefaultGroupID,
		ID:               placement.DefaultRuleID,
		Role:             placement.Voter,
		Count:            3,
		LabelConstraints: []placement.LabelConstraint{{Key: "zone", Op: placement.In, Values: []string{"z1", "z2", "z3"}}},
		LocationLabels:   []string{"zone", "host"},
		IsolationLevel:   "zone",
	}))

	es := createTestEvictSlowStoreScheduler(re, oc).(*evictSlowStoreScheduler)
	es.conf.EnableGroupEviction = true
	setStoreSlowScore(tc, 1, 100)
	setStoreSlowScore(tc, 2, 100)

	re.NoError(tc.PauseLeaderTransfer(4, constant.In))
	es.scheduleDiskSlowStore(tc)
	re.Empty(es.conf.evictedStores())
	re.False(tc.GetStore(1).EvictedAsSlowStore())

	// With z3 available again, z2 and z3 can take leaders and the drain is admitted.
	tc.ResumeLeaderTransfer(4, constant.In)
	es.scheduleDiskSlowStore(tc)
	re.ElementsMatch([]uint64{1, 2}, es.conf.evictedStores())
}

// TestEvictSlowStoreExpansionSeesLiveMarks: the slow stores used for expansion come from the
// cached GetStores() snapshot, but a store evicted by network detection earlier in the same
// Schedule call is already marked and must not be added to the disk group again.
func TestEvictSlowStoreExpansionSeesLiveMarks(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest()
	defer cancel()

	tc.AddLabelsStore(1, 0, map[string]string{"zone": "z1", "host": "h1"})
	tc.AddLabelsStore(2, 0, map[string]string{"zone": "z1", "host": "h2"})
	tc.AddLabelsStore(3, 0, map[string]string{"zone": "z2", "host": "h3"})
	tc.AddLabelsStore(4, 0, map[string]string{"zone": "z3", "host": "h4"})
	tc.AddLeaderRegion(1, 1, 3, 4)
	tc.AddLeaderRegion(2, 2, 3, 4)

	es := createTestEvictSlowStoreScheduler(re, oc).(*evictSlowStoreScheduler)
	enableGroupEviction(re, tc, es, "zone", "zone", "host")
	setStoreSlowScore(tc, 1, 100)
	es.scheduleDiskSlowStore(tc)
	re.Equal([]uint64{1}, es.conf.evictedStores())

	// Store 2 becomes slow; the snapshot is taken, then network detection marks it.
	setStoreSlowScore(tc, 2, 100)
	cache := newCacheCluster(tc)
	re.NoError(tc.SlowStoreEvicted(2))
	es.scheduleDiskSlowStore(cache)
	re.Equal([]uint64{1}, es.conf.evictedStores())
}
