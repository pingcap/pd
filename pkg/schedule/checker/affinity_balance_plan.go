// Copyright 2026 TiKV Project Authors.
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

package checker

import (
	"cmp"
	"context"
	"maps"
	"math"
	"math/bits"
	"slices"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/schedule/affinity"
	"github.com/tikv/pd/pkg/schedule/filter"
	"github.com/tikv/pd/pkg/schedule/placement"
)

const (
	maxFitBudget            = 350_000
	maxLeaderFitBudget      = 60_000
	maxLeaderPathBudget     = 60_000
	maxSingleMovesPerSource = 24
)

type balanceRegionFit struct {
	region        *core.RegionInfo
	fit           *placement.RegionFit
	peerStores    []uint64
	learnerStores []uint64
}

type balancePartition struct {
	original *affinity.GroupState
	target   affinity.Group
	regions  []balanceRegionFit
	leaders  []uint64
}

type balanceSearch struct {
	checker      *AffinityChecker
	ctx          context.Context
	load, global affinity.BalanceCounts
	stores       []uint64
	groups       []*balancePartition
	retry        bool
	budget       int
	leaderBudget int
	scanOffset   uint64
	storeAction  func(balanceStoreAction) balanceStatus
}

func (c *AffinityChecker) planBalanceTargets(ctx context.Context, snapshot *affinity.BalanceSnapshot) (targets []*affinity.Group, retry bool) {
	p := balanceSearch{
		checker: c, ctx: ctx, budget: maxFitBudget, stores: slices.Clone(snapshot.Stores),
		load:        affinity.BalanceCounts{Voter: make(map[uint64]int), Leader: make(map[uint64]int)},
		global:      affinity.BalanceCounts{Voter: maps.Clone(snapshot.Counts.Voter), Leader: maps.Clone(snapshot.Counts.Leader)},
		storeAction: c.balanceStoreActionChecker(),
		scanOffset:  c.balanceScanOffset.Load(),
	}
	// Fixed and unready groups contribute to the load. Only the load from other
	// tables is used to break ties.
	for _, group := range snapshot.Groups {
		if id := group.LeaderStoreID; id != 0 {
			p.load.Leader[id]++
			p.global.Leader[id]--
		}
		for _, id := range group.VoterStoreIDs {
			p.load.Voter[id]++
			p.global.Voter[id]--
		}
		if ctx.Err() != nil {
			return nil, false
		}
		if group.BalancePolicy.IsFixed() || !group.AffinitySchedulingAllowed {
			continue
		}
		if group.Phase != affinity.PhaseStable {
			p.retry = p.retry || group.Phase == affinity.PhasePreparing
			continue
		}
		regions, status := c.balanceRegionFits(ctx, group, snapshot.Ranges[group.ID])
		if status != balanceAllowed {
			p.retry = true
			continue
		}
		p.groups = append(p.groups, &balancePartition{original: group, target: group.Group, regions: regions})
	}

	for p.available() {
		if !p.smoothVoters() {
			break
		}
	}
	p.balanceLeaders()
	for _, group := range p.groups {
		if group.target.LeaderStoreID != group.original.LeaderStoreID ||
			!slices.Equal(group.target.VoterStoreIDs, group.original.VoterStoreIDs) {
			targets = append(targets, &group.target)
		}
	}
	retry = p.retry || p.budget <= 0
	if retry {
		c.balanceScanOffset.Add(1)
	}
	return targets, retry
}

func (p *balanceSearch) available() bool {
	return p.budget > 0 && p.ctx.Err() == nil
}

func (p *balanceSearch) leaderAvailable() bool {
	return p.leaderBudget > 0 && p.ctx.Err() == nil
}

func sortBalanceStores(stores []uint64, table, global map[uint64]int) {
	slices.SortFunc(stores, func(a, b uint64) int {
		if order := cmp.Compare(table[a], table[b]); order != 0 {
			return order
		}
		if order := cmp.Compare(global[a], global[b]); order != 0 {
			return order
		}
		return cmp.Compare(a, b)
	})
}

// balanceScanStart spreads retry starts across the slice, even when retries
// from other tables advance the shared offset between this table's rounds.
func balanceScanStart(offset uint64, size int) int {
	const stride = 0x9e3779b97f4a7c15 // 2^64 times the fractional part of the golden ratio.
	start, _ := bits.Mul64(offset*stride, uint64(size))
	return int(start)
}

func (p *balanceSearch) smoothVoters() bool {
	if len(p.stores) == 0 {
		return false
	}
	sortBalanceStores(p.stores, p.load.Voter, p.global.Voter)
	minLoad := p.load.Voter[p.stores[0]]
	sources := make(map[uint64][]*balancePartition)
	var ids []uint64
	for _, group := range p.groups {
		for _, id := range group.target.VoterStoreIDs {
			if p.load.Voter[id]-minLoad < 2 {
				continue
			}
			if _, ok := sources[id]; !ok {
				ids = append(ids, id)
			}
			sources[id] = append(sources[id], group)
		}
	}
	sortBalanceStores(ids, p.load.Voter, p.global.Voter)
	deferred := false
	for i, source := range slices.Backward(ids) {
		// Reserve fit checks for the remaining sources until this one moves a voter.
		reserve := p.budget - max(p.budget/(i+1), 1)
		moved := 0
		partitions := sources[source]
		start := balanceScanStart(p.scanOffset, len(partitions))
	groups:
		for j := range partitions {
			if !p.available() {
				return moved > 0
			}
			if p.load.Voter[source]-p.load.Voter[p.stores[0]] < 2 || p.budget <= reserve {
				break
			}
			group := partitions[(start+j)%len(partitions)]
			for _, dest := range p.candidateStores(group) {
				if p.budget <= reserve {
					break groups
				}
				if p.load.Voter[source]-p.load.Voter[dest] < 2 {
					break
				}
				if !p.available() {
					return moved > 0
				}
				if p.moveVoter(group, source, dest, reserve) {
					// Reuse the source's group list before ranking sources again.
					reserve = 0
					moved++
					if moved == maxSingleMovesPerSource {
						return true
					}
					sortBalanceStores(p.stores, p.load.Voter, p.global.Voter)
					break
				}
			}
		}
		if moved > 0 {
			return true
		}
		deferred = deferred || reserve > 0 && p.budget == reserve
	}
	p.retry = p.retry || deferred
	return false
}

// candidateStores keeps the load order and excludes stores that cannot
// host a voter in at least one of the partition's Regions.
func (p *balanceSearch) candidateStores(group *balancePartition) []uint64 {
	var candidates []uint64
	for _, id := range p.stores {
		if slices.Contains(group.target.VoterStoreIDs, id) || p.storeAction(balanceStoreAction{id: id}) == balanceRejected {
			continue
		}
		store := p.checker.cluster.GetStore(id)
		if slices.ContainsFunc(group.regions, func(entry balanceRegionFit) bool {
			return slices.Contains(entry.learnerStores, id) || !slices.ContainsFunc(entry.fit.GetRules(), func(rule *placement.Rule) bool {
				return rule.Role != placement.Learner && placement.MatchLabelConstraints(store, rule.LabelConstraints)
			})
		}) {
			continue
		}
		candidates = append(candidates, id)
	}
	return candidates
}

func (p *balanceSearch) moveVoter(group *balancePartition, source, dest uint64, reserve int) bool {
	budget := p.budget - reserve
	defer func() { p.budget = budget + reserve }()
	voters := slices.Clone(group.target.VoterStoreIDs)
	voters[slices.Index(voters, source)] = dest
	leaders := slices.Clone(voters)
	sortBalanceStores(leaders, p.load.Leader, p.global.Leader)
	if i := slices.Index(leaders, group.target.LeaderStoreID); i > 0 {
		copy(leaders[1:i+1], leaders[:i])
		leaders[0] = group.target.LeaderStoreID
	}
	target := group.target
	target.VoterStoreIDs = voters
	for _, leader := range leaders {
		if budget <= 0 || p.ctx.Err() != nil {
			return false
		}
		target.LeaderStoreID = leader
		if !p.valid(group, &target, &budget) {
			continue
		}
		p.load.Voter[source]--
		p.load.Voter[dest]++
		p.load.Leader[group.target.LeaderStoreID]--
		p.load.Leader[leader]++
		slices.Sort(voters)
		group.target = target
		return true
	}
	return false
}

func (p *balanceSearch) valid(group *balancePartition, target *affinity.Group, budget *int) bool {
	status := checkBalanceTargetActions(&group.original.Group, target, p.storeAction)
	if status == balanceRejected {
		*budget--
		return false
	}
	for _, entry := range group.regions {
		if *budget <= 0 || p.ctx.Err() != nil {
			return false
		}
		*budget--
		status = max(status, p.checker.validateBalanceTarget(target, entry.region, entry.fit))
		if status == balanceRejected {
			return false
		}
	}
	p.retry = p.retry || status == balanceTemporarilyBlocked
	return status == balanceAllowed
}

func (p *balanceSearch) balanceLeaders() {
	p.leaderBudget = maxLeaderFitBudget
	candidates := make(map[uint64]struct{})
	for _, group := range p.groups {
		for _, leader := range group.target.VoterStoreIDs {
			candidates[leader] = struct{}{}
		}
	}
	pathBudget := maxLeaderPathBudget
	for pathBudget > 0 && p.ctx.Err() == nil {
		minLoad, maxLoad := math.MaxInt, 0
		for id := range candidates {
			minLoad = min(minLoad, p.load.Leader[id])
			maxLoad = max(maxLoad, p.load.Leader[id])
		}
		if maxLoad-minLoad < 2 || !p.augmentLeaderPath(&pathBudget, minLoad) {
			break
		}
	}
	p.retry = p.retry || pathBudget == 0 || p.leaderBudget == 0
}

func (p *balanceSearch) leaderCandidates(group *balancePartition) []uint64 {
	if group.leaders == nil {
		// Keep the current leader so visiting even a pinned group uses path budget.
		group.leaders = []uint64{group.target.LeaderStoreID}
		target := group.target
		for _, leader := range target.VoterStoreIDs {
			if !p.leaderAvailable() {
				break
			}
			if leader == group.target.LeaderStoreID {
				continue
			}
			target.LeaderStoreID = leader
			if p.valid(group, &target, &p.leaderBudget) {
				group.leaders = append(group.leaders, leader)
			}
		}
	}
	sortBalanceStores(group.leaders, p.load.Leader, p.global.Leader)
	return group.leaders
}

// augmentLeaderPath finds a shortest chain of legal transfers. Intermediate
// stores gain and lose one leader each, so only the endpoint loads change.
func (p *balanceSearch) augmentLeaderPath(pathBudget *int, minLoad int) bool {
	edges := make(map[uint64][]*balancePartition)
	var sources []uint64
	for _, group := range p.groups {
		from := group.target.LeaderStoreID
		if _, ok := edges[from]; !ok {
			sources = append(sources, from)
		}
		edges[from] = append(edges[from], group)
	}
	sortBalanceStores(sources, p.load.Leader, p.global.Leader)
	// A later source has no greater load than the source that first reached it.
	visited := make(map[uint64]struct{})
	for _, source := range slices.Backward(sources) {
		if p.load.Leader[source]-minLoad < 2 {
			break
		}
		if _, seen := visited[source]; seen {
			continue
		}
		visited[source] = struct{}{}
		queue := []uint64{source}
		prev := map[uint64]*balancePartition{source: nil}
		for i := 0; i < len(queue); i++ {
			partitions := edges[queue[i]]
			start := balanceScanStart(p.scanOffset, len(partitions))
			for j := range partitions {
				group := partitions[(start+j)%len(partitions)]
				if *pathBudget == 0 || p.ctx.Err() != nil || group.leaders == nil && p.leaderBudget == 0 {
					return false
				}
				for _, dest := range p.leaderCandidates(group) {
					if *pathBudget <= 0 || p.ctx.Err() != nil {
						return false
					}
					*pathBudget--
					if _, seen := visited[dest]; seen {
						continue
					}
					visited[dest] = struct{}{}
					prev[dest] = group
					if p.load.Leader[source]-p.load.Leader[dest] >= 2 {
						p.load.Leader[source]--
						p.load.Leader[dest]++
						for group := prev[dest]; group != nil; group = prev[dest] {
							group.target.LeaderStoreID, dest = dest, group.target.LeaderStoreID
						}
						return true
					}
					queue = append(queue, dest)
				}
			}
		}
	}
	return false
}

// balanceRegionFits validates every live Region and keeps one representative
// per combination of rules, peer store order, and learner stores.
func (c *AffinityChecker) balanceRegionFits(ctx context.Context, group *affinity.GroupState, ranges affinity.GroupKeyRanges) ([]balanceRegionFit, balanceStatus) {
	var regions []balanceRegionFit
	addFit := func(region *core.RegionInfo, fit *placement.RegionFit) {
		// Placement fits healthy peers in ID order across all rules.
		peers := slices.Clone(region.GetPeers())
		slices.SortFunc(peers, func(a, b *metapb.Peer) int { return cmp.Compare(a.GetId(), b.GetId()) })
		peerStores := make([]uint64, len(peers))
		for i, peer := range peers {
			peerStores[i] = peer.GetStoreId()
		}
		var learners []uint64
		for _, peer := range region.GetLearners() {
			learners = append(learners, peer.GetStoreId())
		}
		slices.Sort(learners)
		for _, entry := range regions {
			if slices.Equal(entry.fit.GetRules(), fit.GetRules()) &&
				slices.Equal(entry.peerStores, peerStores) && slices.Equal(entry.learnerStores, learners) {
				return
			}
		}
		regions = append(regions, balanceRegionFit{region: region, fit: fit, peerStores: peerStores, learnerStores: learners})
	}
	labeler := c.cluster.GetRegionLabeler()
	for region := range c.balanceRegions(ctx, ranges) {
		if region.GetLeader() == nil || !filter.IsRegionHealthy(region) || len(region.GetWitnesses()) != 0 ||
			labeler != nil && labeler.ScheduleDisabled(region) {
			return nil, balanceUnready
		}
		current, aligned := c.affinityManager.GetRegionAffinityGroupState(region)
		if !aligned || current.ID != group.ID {
			return nil, balanceUnready
		}
		fit := c.ruleManager.FitRegion(c.cluster, region)
		if c.checkRegionPlacement(region, fit) != affinityPlacementReady {
			return nil, balanceUnready
		}
		addFit(region, fit)
	}
	if ctx.Err() != nil || len(regions) == 0 {
		return nil, balanceUnready
	}
	return regions, balanceAllowed
}
