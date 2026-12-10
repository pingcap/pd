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

package schedulers

import (
	"math"
	"slices"
	"sort"
	"strconv"

	"go.uber.org/zap"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/filter"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/plan"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/utils/keyutil"
)

type balanceRegionSchedulerConfig struct {
	baseDefaultSchedulerConfig

	Ranges []keyutil.KeyRange `json:"ranges"`
	// TODO: When we prepare to use Ranges, we will need to implement the ReloadConfig function for this scheduler.
}

type balanceRegionScheduler struct {
	*BaseScheduler
	*retryQuota
	name          string
	conf          *balanceRegionSchedulerConfig
	filters       []filter.Filter
	filterCounter *filter.Counter
}

// newBalanceRegionScheduler creates a scheduler that tends to keep regions on
// each store balanced.
func newBalanceRegionScheduler(opController *operator.Controller, conf *balanceRegionSchedulerConfig, opts ...BalanceRegionCreateOption) Scheduler {
	scheduler := &balanceRegionScheduler{
		BaseScheduler: NewBaseScheduler(opController, types.BalanceRegionScheduler, conf),
		retryQuota:    newRetryQuota(),
		name:          types.BalanceRegionScheduler.String(),
		conf:          conf,
	}
	for _, setOption := range opts {
		setOption(scheduler)
	}
	scheduler.filters = []filter.Filter{
		&filter.StoreStateFilter{ActionScope: scheduler.GetName(), MoveRegion: true, OperatorLevel: constant.Medium},
		filter.NewSpecialUseFilter(scheduler.GetName()),
	}
	scheduler.filterCounter = filter.NewCounter(scheduler.GetName())
	return scheduler
}

// BalanceRegionCreateOption is used to create a scheduler with an option.
type BalanceRegionCreateOption func(s *balanceRegionScheduler)

// WithBalanceRegionName sets the name for the scheduler.
func WithBalanceRegionName(name string) BalanceRegionCreateOption {
	return func(s *balanceRegionScheduler) {
		s.name = name
	}
}

// EncodeConfig implements the Scheduler interface.
func (s *balanceRegionScheduler) EncodeConfig() ([]byte, error) {
	return EncodeConfig(s.conf)
}

// IsScheduleAllowed implements the Scheduler interface.
func (s *balanceRegionScheduler) IsScheduleAllowed(cluster sche.SchedulerCluster) bool {
	allowed := s.OpController.OperatorCount(operator.OpRegion) < cluster.GetSchedulerConfig().GetRegionScheduleLimit()
	if !allowed {
		operator.IncOperatorLimitCounter(s.GetType(), operator.OpRegion)
	}
	return allowed
}

// Schedule implements the Scheduler interface.
func (s *balanceRegionScheduler) Schedule(cluster sche.SchedulerCluster, dryRun bool) ([]*operator.Operator, []plan.Plan) {
	basePlan := plan.NewBalanceSchedulerPlan()
	defer s.filterCounter.Flush(cluster)
	var collector *plan.Collector
	if dryRun {
		collector = plan.NewCollector(basePlan)
	}
	balanceRegionScheduleCounter.Inc()
	stores := cluster.GetStores()
	conf := cluster.GetSchedulerConfig()
	snapshotFilter := filter.NewSnapshotSendFilter(stores, constant.Medium)
	faultTargets := filter.SelectUnavailableTargetStores(stores, s.filters, conf, collector, s.filterCounter)
	faultTargetIDs := make(map[uint64]struct{}, len(faultTargets))
	for _, store := range faultTargets {
		faultTargetIDs[store.GetID()] = struct{}{}
	}
	sourceStores := filter.SelectSourceStores(stores, s.filters, conf, collector, s.filterCounter)
	opInfluence := s.OpController.GetOpInfluence(cluster.GetBasicCluster())
	s.OpController.GetFastOpInfluence(cluster.GetBasicCluster(), opInfluence)
	kind := constant.NewScheduleKind(constant.RegionKind, constant.BySize)
	solver := newSolver(basePlan, kind, cluster, opInfluence)

	sort.Slice(sourceStores, func(i, j int) bool {
		iOp := solver.getOpInfluence(sourceStores[i].GetID())
		jOp := solver.getOpInfluence(sourceStores[j].GetID())
		return sourceStores[i].RegionScore(conf.GetRegionScoreFormulaVersion(), conf.GetHighSpaceRatio(), conf.GetLowSpaceRatio(), iOp) >
			sourceStores[j].RegionScore(conf.GetRegionScoreFormulaVersion(), conf.GetHighSpaceRatio(), conf.GetLowSpaceRatio(), jOp)
	})

	pendingFilter := filter.NewRegionPendingFilter()
	labelFilter := filter.NewRegionLabelFilter(cluster.GetRegionLabeler())
	downFilter := filter.NewRegionDownFilter()
	replicaFilter := filter.NewRegionReplicatedFilter(cluster)
	affinityFilter := filter.NewAffinityFilter(cluster)
	baseRegionFilters := []filter.RegionFilter{labelFilter, downFilter, replicaFilter, snapshotFilter, affinityFilter}
	var emptyFilter filter.RegionFilter
	switch cluster.(type) {
	case *rangeCluster:
		// allow empty region to be scheduled in range cluster
	default:
		emptyFilter = filter.NewRegionEmptyFilter(cluster)
		baseRegionFilters = append(baseRegionFilters, emptyFilter)
	}

	if collector != nil && len(sourceStores) > 0 {
		collector.Collect(plan.SetResource(sourceStores[0]), plan.SetStatus(plan.NewStatus(plan.StatusStoreScoreDisallowed)))
	}

	solver.Step++
	var sourceIndex int

	rs := s.conf.Ranges
	if s.GetName() == types.BalanceRegionScheduler.String() {
		km := solver.GetKeyRangeManager()
		if !km.IsEmpty() {
			rs = km.GetNonOverlappingKeyRanges(&rs[0])
		}
	}
	// Try each peer role in priority order.
	const maxSampleBatchesPerRole = 2
	regionSelectors := [...]func(uint64, []keyutil.KeyRange) []*core.RegionInfo{
		cluster.RandPendingRegions,
		cluster.RandFollowerRegions,
		cluster.RandLeaderRegions,
		cluster.RandLearnerRegions,
	}
	// Later sources have fewer targets, so a previous minimum remains a
	// lower bound for the same delta throughout this scheduling call.
	minTargetScores := make(map[int64]float64)
	// sourcesStore is sorted by region score desc, so we pick the first store as source store.
	for sourceIndex, solver.Source = range sourceStores {
		retryLimit := s.getLimit(solver.Source)
		if sourceIndex == len(sourceStores)-1 {
			break
		}
		foundRegion := false
		// Score rejections share the source budget across peer roles.
		scoreRejectedAttempts := 0
		var balanceableDeltas map[int64]bool
		var rejectedRegions []uint64
		regionFilters := append(baseRegionFilters, filter.NewRegionWitnessFilter(solver.sourceStoreID()))
		for i, selectRegions := range regionSelectors {
			// Retain one fallback at quota one, including for region-specific
			// failures, without checking the whole batch before trying another role.
			const minRegionAttemptsPerRole = 2
			regionAttempts := 0
			if i == 1 {
				regionFilters = append(regionFilters, pendingFilter)
			}
			// Allow one resample without letting repeated rejected regions
			// exhaust the source quota before trying the next role.
			for range min(maxSampleBatchesPerRole, retryLimit) {
				regions := selectRegions(solver.sourceStoreID(), rs)
				if len(regions) == 0 {
					break
				}
				for j, region := range regions {
					if regionAttempts >= max(minRegionAttemptsPerRole, retryLimit) {
						break
					}
					if slices.Contains(rejectedRegions, region.GetID()) {
						continue
					}
					if scoreRejectedAttempts >= retryLimit {
						if emptyFilter != nil && !emptyFilter.Select(region).IsOK() {
							continue
						}
						// After backoff, only candidates with a useful score need
						// replica and placement checks. Score each actual delta:
						// v2 usage clamps make a smaller delta an invalid bound.
						solver.Region = region
						delta := solver.getRegionScoreDelta()
						balanceable, checked := balanceableDeltas[delta]
						if !checked {
							balanceable = s.hasScoreImprovingTarget(solver, sourceStores[sourceIndex+1:], faultTargetIDs, minTargetScores)
							balanceableDeltas[delta] = balanceable
						}
						if !balanceable {
							continue
						}
					}
					solver.Region = filter.SelectOneRegion(regions[j:j+1], collector, regionFilters...)
					if solver.Region == nil {
						continue
					}
					regionAttempts++
					foundRegion = true
					log.Debug("select region", zap.String("scheduler", s.GetName()), zap.Uint64("region-id", solver.Region.GetID()))
					// Skip hot regions.
					if cluster.IsRegionHot(solver.Region) {
						log.Debug("region is hot", zap.String("scheduler", s.GetName()), zap.Uint64("region-id", solver.Region.GetID()))
						if collector != nil {
							collector.Collect(plan.SetResource(solver.Region), plan.SetStatus(plan.NewStatus(plan.StatusRegionHot)))
						}
						balanceRegionHotCounter.Inc()
						rejectedRegions = append(rejectedRegions, solver.Region.GetID())
						continue
					}
					// Check region leader
					if solver.Region.GetLeader() == nil {
						log.Warn("region have no leader", zap.String("scheduler", s.GetName()), zap.Uint64("region-id", solver.Region.GetID()))
						if collector != nil {
							collector.Collect(plan.SetResource(solver.Region), plan.SetStatus(plan.NewStatus(plan.StatusRegionNoLeader)))
						}
						balanceRegionNoLeaderCounter.Inc()
						rejectedRegions = append(rejectedRegions, solver.Region.GetID())
						continue
					}
					solver.Step++
					// Now that the candidate region is known, its size can be folded
					// into the source score the same way targetStoreScore folds it in.
					solver.sourceScore = solver.sourceStoreScore(s.GetName())
					// the replica filter will cache the last region fit and the select one will only pict the first one region that
					// satisfy all the filters, so the region fit must belong the scheduled region.
					solver.fit = replicaFilter.(*filter.RegionReplicatedFilter).GetFit()
					op, retryRegion := s.transferPeer(solver, collector, sourceStores[sourceIndex+1:], faultTargetIDs, minTargetScores)
					if op != nil {
						s.resetLimit(solver.Source)
						op.Counters = append(op.Counters, balanceRegionNewOpCounter)
						return []*operator.Operator{op}, collector.GetPlans()
					}
					solver.Step--
					rejectedRegions = append(rejectedRegions, solver.Region.GetID())
					if !retryRegion {
						scoreRejectedAttempts++
						if scoreRejectedAttempts == retryLimit {
							balanceableDeltas = map[int64]bool{solver.getRegionScoreDelta(): false}
						}
					}
				}
			}
		}
		if !foundRegion {
			balanceRegionNoRegionCounter.Inc()
		}
		s.attenuate(solver.Source)
	}
	s.gc(stores)
	return nil, collector.GetPlans()
}

// transferPeer selects the best store to create a new peer to replace the old peer.
// On failure, the boolean reports whether a region-specific restriction blocked
// a move whose score could improve on a globally available target.
func (s *balanceRegionScheduler) transferPeer(solver *solver, collector *plan.Collector, dstStores []*core.StoreInfo, faultTargetIDs map[uint64]struct{}, minTargetScores map[int64]float64) (*operator.Operator, bool) {
	excludeTargets := solver.Region.GetStoreIDs()
	for storeID := range faultTargetIDs {
		excludeTargets[storeID] = struct{}{}
	}
	// the order of the filters should be sorted by the cost of the cpu overhead.
	// the more expensive the filter is, the later it should be placed.
	conf := solver.GetSchedulerConfig()
	filters := []filter.Filter{
		filter.NewExcludedFilter(s.GetName(), nil, excludeTargets),
		filter.NewPlacementSafeguard(s.GetName(), conf, solver.GetBasicCluster(), solver.GetRuleManager(),
			solver.Region, solver.Source, solver.fit),
	}
	candidates := filter.NewCandidates(dstStores).FilterTarget(conf, collector, s.filterCounter, filters...)
	hasTarget := len(candidates.Stores) != 0
	if hasTarget {
		solver.Step++
		defer func() { solver.Step-- }()
	}

	// candidates are sorted by region score desc, so we pick the last store as target store.
	for i := range candidates.Stores {
		solver.Target = candidates.Stores[len(candidates.Stores)-i-1]
		solver.targetScore = solver.targetStoreScore(s.GetName())
		regionID := solver.Region.GetID()
		sourceID := solver.Source.GetID()
		targetID := solver.Target.GetID()
		log.Debug("candidate store", zap.Uint64("region-id", regionID), zap.Uint64("source-store", sourceID), zap.Uint64("target-store", targetID))

		if !solver.shouldBalance(s.GetName()) {
			balanceRegionSkipCounter.Inc()
			if collector != nil {
				collector.Collect(plan.SetStatus(plan.NewStatus(plan.StatusStoreScoreDisallowed)))
			}
			continue
		}

		oldPeer := solver.Region.GetStorePeer(sourceID)
		newPeer := &metapb.Peer{StoreId: solver.Target.GetID(), Role: oldPeer.Role}
		solver.Step++
		op, err := operator.CreateMovePeerOperator(s.GetName(), solver, solver.Region, operator.OpRegion, oldPeer.GetStoreId(), newPeer)
		if err != nil {
			balanceRegionCreateOpFailCounter.Inc()
			if collector != nil {
				collector.Collect(plan.SetStatus(plan.NewStatus(plan.StatusCreateOperatorFailed)))
			}
			solver.Step--
			return nil, true
		}
		if collector != nil {
			collector.Collect()
		}
		solver.Step--
		op.FinishedCounters = append(op.FinishedCounters,
			balanceDirectionCounter.WithLabelValues(s.GetName(), solver.sourceMetricLabel(), "out"),
			balanceDirectionCounter.WithLabelValues(s.GetName(), solver.targetMetricLabel(), "in"),
		)
		op.SetAdditionalInfo("sourceScore", strconv.FormatFloat(solver.sourceScore, 'f', 2, 64))
		op.SetAdditionalInfo("targetScore", strconv.FormatFloat(solver.targetScore, 'f', 2, 64))
		op.SetStoreHealthCheck(true)
		return op, false
	}

	balanceRegionNoReplacementCounter.Inc()
	return nil, s.hasScoreImprovingTarget(solver, dstStores, faultTargetIDs, minTargetScores)
}

// hasScoreImprovingTarget checks the current candidate's scores without region-specific exclusions.
func (s *balanceRegionScheduler) hasScoreImprovingTarget(solver *solver, dstStores []*core.StoreInfo, faultTargetIDs map[uint64]struct{}, minTargetScores map[int64]float64) bool {
	sourceScore := solver.sourceStoreScore(s.GetName())
	delta := solver.getRegionScoreDelta()
	if minScore, checked := minTargetScores[delta]; checked && sourceScore <= minScore {
		return false
	}
	minScore := math.Inf(1)
	for _, target := range dstStores {
		if _, unavailable := faultTargetIDs[target.GetID()]; unavailable {
			continue
		}
		solver.Target = target
		targetScore := solver.targetStoreScore(s.GetName())
		if sourceScore > targetScore {
			return true
		}
		minScore = min(minScore, targetScore)
	}
	minTargetScores[delta] = minScore
	return false
}
