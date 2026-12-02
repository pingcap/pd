// Copyright 2019 TiKV Project Authors.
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

package placement

import (
	"math"
	"math/bits"
	"slices"
	"sort"
	"strings"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
)

const replicaBaseScore = 100

// RegionFit is the result of fitting a region's peers to rule list.
// All peers are divided into corresponding rules according to the matching
// rules, and the remaining Peers are placed in the OrphanPeers list.
type RegionFit struct {
	RuleFits     []*RuleFit     `json:"rule-fits"`
	OrphanPeers  []*metapb.Peer `json:"orphan-peers"`
	regionStores []*core.StoreInfo
	rules        []*Rule
}

// Replace checks whether replacing the source store matches the rule's constraints
// and preserves its required isolation and isolation score.
func (f *RegionFit) Replace(srcStoreID uint64, dstStore *core.StoreInfo) bool {
	if dstStore == nil {
		return false
	}
	fit := f.getRuleFitByStoreID(srcStoreID)
	// check the target store is fit all constraints.
	if fit == nil {
		return false
	}
	// the members of the rule are same, it shouldn't check the score.
	// it is used to transfer role like transfer leader.
	if fit.contain(dstStore.GetID()) {
		return true
	}

	// it should be allowed to exchange role if both the source and target's rule role is same.
	// e.g. transfer leader from store 1 to store 2, and store-1 and store-2 are both voter.
	targetFit := f.getRuleFitByStoreID(dstStore.GetID())
	if targetFit != nil && targetFit.Rule.Role == fit.Rule.Role {
		return true
	}

	// the target store should be fit all constraints.
	if !MatchLabelConstraints(dstStore, fit.Rule.LabelConstraints) {
		return false
	}

	prefix, _ := fit.Rule.isolationPrefix()
	score, isolation := isolationStoreScore(srcStoreID, dstStore, fit.Stores, fit.Rule.LocationLabels, len(prefix))
	return isolation.preserves(fit.isolation) && score >= fit.IsolationScore
}

func (f *RegionFit) getRuleFitByStoreID(storeID uint64) *RuleFit {
	for _, rf := range f.RuleFits {
		for _, p := range rf.Peers {
			if p.GetStoreId() == storeID {
				return rf
			}
		}
	}
	return nil
}

// IsSatisfied returns if the rules are properly satisfied.
// It means all Rules are fulfilled and there is no orphan peers.
func (f *RegionFit) IsSatisfied() bool {
	if len(f.RuleFits) == 0 {
		return false
	}
	for _, r := range f.RuleFits {
		if !r.IsSatisfied() {
			return false
		}
	}
	return len(f.OrphanPeers) == 0
}

// IsIsolationSatisfied reports whether every rule fit meets its required isolation level.
func (f *RegionFit) IsIsolationSatisfied() bool {
	return !slices.ContainsFunc(f.RuleFits, func(rf *RuleFit) bool { return !rf.IsIsolationSatisfied() })
}

// PreservesIsolation reports whether the same rules retain at least as many
// required isolation groups and have no increase in colliding pairs.
func (f *RegionFit) PreservesIsolation(previous *RegionFit) bool {
	if len(f.RuleFits) != len(previous.RuleFits) {
		return false
	}
	for i, before := range previous.RuleFits {
		after := f.RuleFits[i]
		if after.Rule != before.Rule || !after.isolation.preserves(before.isolation) {
			return false
		}
	}
	return true
}

// KeepsHealthyPeersMatched checks whether transferring leadership to target
// would orphan any healthy, strictly matched peer outside a swap for a Leader rule.
func (f *RegionFit) KeepsHealthyPeersMatched(previous *RegionFit, region *core.RegionInfo, target *metapb.Peer) bool {
	for _, peer := range f.OrphanPeers {
		before := previous.GetRuleFit(peer.GetId())
		if before == nil || slices.ContainsFunc(before.PeersWithDifferentRole, func(p *metapb.Peer) bool {
			return p.GetId() == peer.GetId()
		}) {
			continue
		}
		// An orphan can take over the same Leader rule as the outgoing leader.
		if before.Rule.Role == Leader && peer.GetId() == region.GetLeader().GetId() && previous.GetRuleFit(target.GetId()) == nil {
			if after := f.GetRuleFit(target.GetId()); after != nil && after.Rule == before.Rule && after.IsSatisfied() {
				continue
			}
		}
		store := getStoreByID(before.Stores, peer.GetStoreId())
		if store.IsUp() && isPeerAvailable(region, peer, store) {
			return false
		}
	}
	return true
}

// ImprovesRulesBefore reports whether the first differing fit before the target
// rule improves and meets isolation, and the other rules preserve required isolation.
func (f *RegionFit) ImprovesRulesBefore(previous *RegionFit, targetRule *Rule) bool {
	if len(f.RuleFits) != len(previous.RuleFits) {
		return false
	}
	comparison, foundTarget := 0, false
	for i, before := range previous.RuleFits {
		after := f.RuleFits[i]
		if before.Rule != after.Rule {
			return false
		}
		if before.Rule == targetRule {
			foundTarget = true
			continue
		}
		if !after.isolation.preserves(before.isolation) {
			return false
		}
		if !foundTarget && comparison == 0 {
			comparison = compareRuleFit(before, after)
			if comparison > 0 || (comparison < 0 && !after.IsIsolationSatisfied()) {
				return false
			}
		}
	}
	return foundTarget && comparison < 0
}

// PreservesRuleFits reports whether transferring leadership to target preserves
// the fit of each rule and keeps healthy peers matched.
func (f *RegionFit) PreservesRuleFits(previous *RegionFit, region *core.RegionInfo, target *metapb.Peer) bool {
	if len(previous.RuleFits) != len(f.RuleFits) || !f.KeepsHealthyPeersMatched(previous, region, target) {
		return false
	}
	for i, before := range previous.RuleFits {
		after := f.RuleFits[i]
		beforeCount, afterCount := len(before.Peers), len(after.Peers)
		beforeMatched := beforeCount - len(before.PeersWithDifferentRole)
		afterMatched := afterCount - len(after.PeersWithDifferentRole)
		if after.Rule != before.Rule || afterCount < beforeCount || afterMatched < beforeMatched ||
			!after.isolation.preserves(before.isolation) ||
			(after.IsolationScore < before.IsolationScore && (before.IsIsolationSatisfied() || !after.IsIsolationSatisfied())) ||
			(afterCount == beforeCount && after.WitnessScore > before.WitnessScore) {
			return false
		}
		healthyLoss := before.healthyPeerCount(region) - after.healthyPeerCount(region)
		if healthyLoss > 1 || (healthyLoss == 1 && !after.swapsInRemovingLeader(before, previous.GetRuleFit(target.GetId()), region, target)) {
			return false
		}
	}
	return true
}

// ExtraCount return the extra count.
func (f *RegionFit) ExtraCount() int {
	desired := 0
	for _, r := range f.RuleFits {
		desired += r.Rule.Count
	}
	return len(f.regionStores) - desired
}

// GetRuleFit returns the RuleFit that contains the peer.
func (f *RegionFit) GetRuleFit(peerID uint64) *RuleFit {
	for _, rf := range f.RuleFits {
		for _, p := range rf.Peers {
			if p.GetId() == peerID {
				return rf
			}
		}
	}
	return nil
}

// GetRegionStores returns region's stores
func (f *RegionFit) GetRegionStores() []*core.StoreInfo {
	return f.regionStores
}

// GetRules returns the rules that are used to fit the region.
func (f *RegionFit) GetRules() []*Rule {
	return f.rules
}

// RuleFit is the result of fitting status of a Rule.
type RuleFit struct {
	Rule *Rule `json:"rule"`
	// Peers of the Region that are divided to this Rule.
	Peers []*metapb.Peer `json:"peers"`
	// PeersWithDifferentRole is subset of `Peers`. It contains all Peers that have
	// different Role from configuration (the Role can be migrated to target role
	// by scheduling).
	PeersWithDifferentRole []*metapb.Peer `json:"peers-different-role"`
	// IsolationScore indicates at which level of labeling these Peers are
	// isolated. A larger value is better.
	IsolationScore float64 `json:"isolation-score"`
	WitnessScore   int     `json:"witness-score"`
	// Stores is the stores that the peers are placed in.
	Stores []*core.StoreInfo `json:"-"`

	isolation requiredIsolation
}

type requiredIsolation struct {
	distinctGroups int
	collidingPairs int
}

func (i requiredIsolation) preserves(before requiredIsolation) bool {
	return i.distinctGroups >= before.distinctGroups && i.collidingPairs <= before.collidingPairs
}

// IsSatisfied returns if the rule is properly satisfied.
func (f *RuleFit) IsSatisfied() bool {
	return len(f.Peers) == f.Rule.Count && len(f.PeersWithDifferentRole) == 0
}

// IsIsolationSatisfied reports whether the peers meet the rule's required isolation.
func (f *RuleFit) IsIsolationSatisfied() bool {
	return f.isolation.collidingPairs == 0
}

func (f *RuleFit) healthyPeerCount(region *core.RegionInfo) int {
	count := 0
	for i, peer := range f.Peers {
		if store := f.Stores[i]; store.IsUp() && isPeerAvailable(region, peer, store) {
			count++
		}
	}
	return count
}

// A connected Removing leader can take a slot vacated by a healthy peer
// during reassignment across rules.
func (f *RuleFit) swapsInRemovingLeader(before, targetBefore *RuleFit, region *core.RegionInfo, target *metapb.Peer) bool {
	source := region.GetLeader()
	if targetBefore == nil || f.contain(target.GetStoreId()) || before.contain(source.GetStoreId()) {
		return false
	}
	sourceStore := getStoreByID(f.Stores, source.GetStoreId())
	targetStore := getStoreByID(targetBefore.Stores, target.GetStoreId())
	if sourceStore == nil || !sourceStore.IsRemoving() || !isPeerAvailable(region, source, sourceStore) ||
		!targetStore.IsUp() || !isPeerAvailable(region, target, targetStore) {
		return false
	}
	// The outgoing leader is the only new peer that can account for the loss.
	for i, peer := range f.Peers {
		if peer.GetId() == source.GetId() || before.contain(peer.GetStoreId()) {
			continue
		}
		if store := f.Stores[i]; !store.IsUp() || !isPeerAvailable(region, peer, store) {
			return false
		}
	}
	return true
}

func isPeerAvailable(region *core.RegionInfo, peer *metapb.Peer, store *core.StoreInfo) bool {
	id := peer.GetId()
	return !store.IsDisconnected() && region.GetDownPeer(id) == nil && region.GetPendingPeer(id) == nil
}

func (f *RuleFit) contain(storeID uint64) bool {
	for _, p := range f.Peers {
		if p.GetStoreId() == storeID {
			return true
		}
	}
	return false
}

func compareRuleFit(a, b *RuleFit) int {
	switch {
	case len(a.Peers) < len(b.Peers):
		return -1
	case len(a.Peers) > len(b.Peers):
		return 1
	case len(a.PeersWithDifferentRole) > len(b.PeersWithDifferentRole):
		return -1
	case len(a.PeersWithDifferentRole) < len(b.PeersWithDifferentRole):
		return 1
	case !a.IsIsolationSatisfied() && b.IsIsolationSatisfied():
		return -1
	case a.IsIsolationSatisfied() && !b.IsIsolationSatisfied():
		return 1
	case a.IsolationScore < b.IsolationScore:
		return -1
	case a.IsolationScore > b.IsolationScore:
		return 1
	case a.WitnessScore > b.WitnessScore:
		return -1
	case a.WitnessScore < b.WitnessScore:
		return 1
	default:
		return 0
	}
}

// StoreSet represents the store container.
type StoreSet interface {
	GetStores() []*core.StoreInfo
	GetStore(id uint64) *core.StoreInfo
}

// fitRegion tries to fit peers of a region to the rules.
func fitRegion(stores []*core.StoreInfo, region *core.RegionInfo, rules []*Rule, supportWitness bool) *RegionFit {
	w := newFitWorker(stores, region, rules, supportWitness)
	w.run()
	return &w.bestFit
}

type fitWorker struct {
	stores         []*core.StoreInfo
	bestFit        RegionFit  // update during execution
	peers          []*fitPeer // p.selected is updated during execution.
	rules          []*Rule
	supportWitness bool
	needIsolation  bool
	exit           bool
}

func newFitPeer(stores []*core.StoreInfo, region *core.RegionInfo, fitPeers []*metapb.Peer) []*fitPeer {
	peers := make([]*fitPeer, len(fitPeers))
	for i, p := range fitPeers {
		peer := &fitPeer{
			Peer:     p,
			store:    getStoreByID(stores, p.GetStoreId()),
			isLeader: region.GetLeader().GetId() == p.GetId(),
		}
		peers[i] = peer
	}
	return peers
}

func newFitWorker(stores []*core.StoreInfo, region *core.RegionInfo, rules []*Rule, supportWitness bool) *fitWorker {
	peers := newFitPeer(stores, region, region.GetPeers())
	// Sort peers to keep the match result deterministic.
	sort.Slice(peers, func(i, j int) bool {
		// Put healthy peers in front of priority to fit healthy peers.
		si, sj := stateScore(region, peers[i].GetId()), stateScore(region, peers[j].GetId())
		return si > sj || (si == sj && peers[i].GetId() < peers[j].GetId())
	})
	return &fitWorker{
		stores:         stores,
		bestFit:        RegionFit{RuleFits: make([]*RuleFit, len(rules))},
		peers:          peers,
		needIsolation:  needIsolation(rules),
		rules:          rules,
		supportWitness: supportWitness,
	}
}

func (w *fitWorker) run() {
	w.fitRule(0)
	w.updateOrphanPeers(0) // All peers go to orphanList when RuleList is empty.
}

// Pick the most suitable peer combination for the rule.
// Index specifies the position of the rule.
// returns true if it replaces `bestFit` with a better alternative.
func (w *fitWorker) fitRule(index int) bool {
	if w.exit {
		return false
	}
	if index >= len(w.rules) {
		// If there is no isolation level and we already find one solution, we can early exit searching instead of
		// searching the whole cases.
		if !w.needIsolation && w.bestFit.IsSatisfied() {
			w.exit = true
		}
		return false
	}

	var candidates []*fitPeer
	if checkRule(w.rules[index], w.stores) {
		// Only consider stores:
		// 1. Match label constraints
		// 2. Role match, or can match after transformed.
		// 3. Don't select leader as witness.
		// 4. Not selected by other rules.
		for _, p := range w.peers {
			if !p.selected && MatchLabelConstraints(p.store, w.rules[index].LabelConstraints) && (!p.isLeader || !w.supportWitness || !w.rules[index].IsWitness) {
				candidates = append(candidates, p)
			}
		}
	}

	count := min(len(candidates), w.rules[index].Count)

	return w.fixRuleWithCandidates(candidates, index, count)
}

// Pick the most suitable peer combination for the rule with candidates.
// Returns true if it replaces `bestFit` with a better alternative.
func (w *fitWorker) fixRuleWithCandidates(candidates []*fitPeer, index int, count int) bool {
	// There is only one combination when every candidate is needed.
	if count == len(candidates) {
		for _, p := range candidates {
			p.selected = true
		}
		better := w.compareBest(candidates, index)
		unSelectPeers(candidates)
		return better
	}
	if len(candidates) >= 8 && w.needIsolation {
		if classes, classCount := w.classifyCandidates(candidates, index, count); classCount > 0 {
			if classCount == 1 {
				return w.fixRuleWithCandidates(candidates[:count], index, count)
			}
			return w.fitEquivalentCandidates(candidates, classes, classCount, index, count)
		}
	}

	// Visit combinations in increasing bitmask order without depending on the
	// machine word size or scanning subsets with a different number of peers.
	indexes := make([]int, count)
	selected := make([]*fitPeer, count)
	for i := range indexes {
		indexes[i] = i
	}

	var better bool
	for {
		for i, candidateIndex := range indexes {
			selected[i] = candidates[candidateIndex]
			selected[i].selected = true
		}
		better = w.compareBest(selected, index) || better
		unSelectPeers(selected)
		if w.exit {
			return better
		}

		// Advance the lowest index that has room, then reset lower indexes.
		i := 0
		for ; i < count; i++ {
			limit := len(candidates)
			if i+1 < count {
				limit = indexes[i+1]
			}
			if indexes[i]+1 < limit {
				break
			}
		}
		if i == count {
			return better
		}
		indexes[i]++
		for j := range i {
			indexes[j] = j
		}
	}
}

type peerClass struct {
	id       int
	previous int // Number of earlier candidates in this class.
}

// classifyCandidates groups peers that are interchangeable for every rule they
// can reach. Keep ordinary replica sets on the existing enumeration path.
func (w *fitWorker) classifyCandidates(candidates []*fitPeer, index, count int) ([]peerClass, int) {
	// Peers outside candidates can still occupy slots in later rules.
	remaining := -count
	for _, peer := range w.peers {
		if !peer.selected {
			remaining++
		}
	}
	// Replacing equivalent peers can change the order of isolation additions.
	// Only prune when all possible sums are exact integers in float64. Leave a
	// conservative margin below 2^53, including for the bound's own rounding.
	pairs := float64(len(w.peers)) * float64(len(w.peers)-1) / 2
	for _, rule := range w.rules[index:] {
		if len(rule.LocationLabels) > 0 && pairs*math.Pow(replicaBaseScore, float64(len(rule.LocationLabels)-1)) >= 1<<52 {
			return nil, 0
		}
	}
	// Limit the class representatives and keep them on the stack. If peers have
	// too many distinct uses, fall back without allocating.
	var representatives [8]*fitPeer
	limit := min(count, len(candidates)-count, len(representatives))
	classCount := 0
	for _, peer := range candidates {
		class := 0
		for ; class < classCount; class++ {
			if w.equivalentPeers(peer, representatives[class], index, remaining) {
				break
			}
		}
		if class == classCount {
			if classCount == limit {
				return nil, 0
			}
			representatives[classCount] = peer
			classCount++
		}
	}
	if classCount == 1 {
		return nil, 1
	}
	if classCount == len(candidates) {
		return nil, 0
	}
	classes := make([]peerClass, len(candidates))
	var sizes [8]int
	for i, peer := range candidates {
		for class := range classCount {
			if w.equivalentPeers(peer, representatives[class], index, remaining) {
				classes[i] = peerClass{id: class, previous: sizes[class]}
				sizes[class]++
				break
			}
		}
	}
	return classes, classCount
}

func (w *fitWorker) equivalentPeers(a, b *fitPeer, index, remaining int) bool {
	if a.store == nil || b.store == nil || a.IsWitness != b.IsWitness {
		return false
	}
	for i, rule := range w.rules[index:] {
		if a.matchRoleStrict(rule.Role) != b.matchRoleStrict(rule.Role) {
			return false
		}
		matches := MatchLabelConstraints(a.store, rule.LabelConstraints)
		if matches != MatchLabelConstraints(b.store, rule.LabelConstraints) {
			return false
		}
		if w.supportWitness && rule.IsWitness && (a.isLeader != b.isLeader || a.store.GetWitnessCount() != b.store.GetWitnessCount()) {
			return false
		}
		for _, label := range rule.LocationLabels {
			if a.store.GetLabelValue(label) != b.store.GetLabelValue(label) {
				return false
			}
		}
		if i > 0 && matches && (!a.isLeader || !w.supportWitness || !rule.IsWitness) {
			// If the exchanged peer survives this rule, the rule must consume
			// Count other peers. Once no peers could remain, neither exchanged
			// peer can reach a later rule, so later distinctions are irrelevant.
			if rule.Count >= remaining {
				return true
			}
			remaining -= rule.Count
		}
	}
	return true
}

// fitEquivalentCandidates visits only combinations containing a prefix of each
// equivalence class. Any omitted combination can exchange a peer for an earlier
// equivalent peer without changing this or any later rule's best scores. The
// prefix is visited first in the original order, preserving deterministic ties.
func (w *fitWorker) fitEquivalentCandidates(candidates []*fitPeer, classes []peerClass, classCount, index, count int) bool {
	selected := make([]*fitPeer, count)
	required := make([]bool, classCount)
	const (
		excludeCandidate = iota
		includeCandidate
		unselectCandidate
		unselectAndResetClass
	)
	type frame struct {
		candidate int
		count     int
		forced    int
		phase     int
	}
	// Walk high candidate indexes first, excluding before including, to retain
	// increasing bitmask order. Use an explicit stack to avoid recursion depth
	// depending on the number of peers.
	stack := make([]frame, 1, len(candidates)+1)
	stack[0] = frame{candidate: len(candidates) - 1, count: count}
	var better bool
	for len(stack) > 0 {
		f := &stack[len(stack)-1]
		if f.phase >= unselectCandidate {
			candidates[f.candidate].selected = false
			if f.phase == unselectAndResetClass {
				required[classes[f.candidate].id] = false
			}
			stack = stack[:len(stack)-1]
			continue
		}
		if w.exit || f.count < f.forced || f.count > f.candidate+1 {
			stack = stack[:len(stack)-1]
			continue
		}
		if f.count == 0 {
			better = w.compareBest(selected, index) || better
			stack = stack[:len(stack)-1]
			continue
		}
		class := classes[f.candidate]
		if f.phase == excludeCandidate && !required[class.id] {
			f.phase = includeCandidate
			stack = append(stack, frame{candidate: f.candidate - 1, count: f.count, forced: f.forced})
			continue
		}
		forced := f.forced - 1
		f.phase = unselectCandidate
		if !required[class.id] {
			forced = f.forced + class.previous
			required[class.id] = true
			f.phase = unselectAndResetClass
		}
		selected[f.count-1] = candidates[f.candidate]
		candidates[f.candidate].selected = true
		stack = append(stack, frame{candidate: f.candidate - 1, count: f.count - 1, forced: forced})
	}
	return better
}

func unSelectPeers(selected []*fitPeer) {
	for _, p := range selected {
		p.selected = false
	}
}

// compareBest checks if the selected peers is better then previous best.
// Returns true if it replaces `bestFit` with a better alternative.
func (w *fitWorker) compareBest(selected []*fitPeer, index int) bool {
	rf := newRuleFit(w.rules[index], selected, w.supportWitness)
	if best := w.bestFit.RuleFits[index]; best != nil {
		switch compareRuleFit(rf, best) {
		case -1:
			return false
		case 0:
			if w.fitRule(index + 1) {
				w.bestFit.RuleFits[index] = rf
				return true
			}
			return false
		}
		// Only replacing an existing fit can invalidate later results.
		for i := index + 1; i < len(w.rules); i++ {
			w.bestFit.RuleFits[i] = nil
		}
	}
	w.bestFit.RuleFits[index] = rf
	w.fitRule(index + 1)
	w.updateOrphanPeers(index + 1)
	return true
}

// determine the orphanPeers list based on fitPeer.selected flag.
func (w *fitWorker) updateOrphanPeers(index int) {
	if index != len(w.rules) {
		return
	}
	w.bestFit.OrphanPeers = w.bestFit.OrphanPeers[:0]
	for _, p := range w.peers {
		if !p.selected {
			w.bestFit.OrphanPeers = append(w.bestFit.OrphanPeers, p.Peer)
		}
	}
}

func newRuleFit(rule *Rule, peers []*fitPeer, supportWitness bool) *RuleFit {
	prefix, _ := rule.isolationPrefix()
	rf := &RuleFit{Rule: rule, WitnessScore: witnessScore(peers, supportWitness && rule.IsWitness)}
	for _, p := range peers {
		rf.Peers = append(rf.Peers, p.Peer)
		rf.Stores = append(rf.Stores, p.store)
		if !p.matchRoleStrict(rule.Role) ||
			(supportWitness && (p.IsWitness != rule.IsWitness)) ||
			(!supportWitness && p.IsWitness) {
			rf.PeersWithDifferentRole = append(rf.PeersWithDifferentRole, p.Peer)
		}
	}
	rf.IsolationScore, rf.isolation = scoreIsolation(rf.Stores, rule.LocationLabels, len(prefix))
	return rf
}

type fitPeer struct {
	*metapb.Peer
	store    *core.StoreInfo
	isLeader bool
	selected bool
}

func (p *fitPeer) matchRoleStrict(role PeerRoleType) bool {
	switch role {
	case Voter: // Voter matches either Leader or Follower.
		return !core.IsLearner(p.Peer)
	case Leader:
		return p.isLeader
	case Follower:
		return !core.IsLearner(p.Peer) && !p.isLeader
	case Learner:
		return core.IsLearner(p.Peer)
	}
	return false
}

func scoreIsolation(stores []*core.StoreInfo, labels []string, prefixLen int) (float64, requiredIsolation) {
	return isolationStoreScore(0, nil, stores, labels, prefixLen)
}

func isolationStoreScore(srcStoreID uint64, dstStore *core.StoreInfo, stores []*core.StoreInfo, labels []string, prefixLen int) (score float64, isolation requiredIsolation) {
	if len(labels) == 0 {
		return score, isolation
	}
	storeAfterReplacement := func(store *core.StoreInfo) *core.StoreInfo {
		if dstStore != nil && store.GetID() == srcStoreID {
			return dstStore
		}
		return store
	}
	prefix := labels[:prefixLen]
	hasMissingLabel := false
	for i, store := range stores {
		store = storeAfterReplacement(store)
		if !hasMissingLabel {
			hasMissingLabel = slices.ContainsFunc(prefix, func(label string) bool {
				return store.GetLabelValue(label) == ""
			})
		}
		hasLaterMatch := false
		for _, other := range stores[i+1:] {
			other = storeAfterReplacement(other)
			index := store.CompareLocation(other, labels)
			if index >= 0 {
				score += math.Pow(replicaBaseScore, float64(len(labels)-index-1))
			}
			if prefixLen > 0 && (index < 0 || index >= prefixLen) {
				isolation.collidingPairs++
				hasLaterMatch = true
			}
		}
		// With complete labels, count each group at its last store.
		if prefixLen > 0 && !hasMissingLabel && !hasLaterMatch {
			isolation.distinctGroups++
		}
	}
	if hasMissingLabel {
		// Compact a copy to preserve the alignment between stores and peers.
		var storeBuffer [8]*core.StoreInfo
		isolationStores := slices.Grow(storeBuffer[:0], len(stores))
		for _, store := range stores {
			isolationStores = append(isolationStores, storeAfterReplacement(store))
		}
		isolation.distinctGroups = countIsolationGroups(isolationStores, prefix)
	}
	return score, isolation
}

// countIsolationGroups compacts stores in place and colors the conflict graph of
// the remaining partial profiles. The search returns the best coloring found
// within its budget.
func countIsolationGroups(stores []*core.StoreInfo, labels []string) int {
	includes := func(store, other *core.StoreInfo) bool {
		for _, label := range labels {
			if value := other.GetLabelValue(label); value != "" && !strings.EqualFold(value, store.GetLabelValue(label)) {
				return false
			}
		}
		return true
	}
	// A completion of a more specific profile also covers its subsets.
	profiles := stores[:0]
	for _, store := range stores {
		if !slices.ContainsFunc(labels, func(label string) bool { return store.GetLabelValue(label) != "" }) ||
			slices.ContainsFunc(profiles, func(other *core.StoreInfo) bool { return includes(other, store) }) {
			continue
		}
		profiles = slices.DeleteFunc(profiles, func(other *core.StoreInfo) bool { return includes(store, other) })
		profiles = append(profiles, store)
	}

	// The remaining complete profiles each require a separate group, and any
	// partial profile compatible with one has already been removed.
	complete := 0
	partial := slices.DeleteFunc(profiles, func(store *core.StoreInfo) bool {
		if slices.ContainsFunc(labels, func(label string) bool { return store.GetLabelValue(label) == "" }) {
			return false
		}
		complete++
		return true
	})
	if len(partial) == 0 {
		return max(min(len(stores), 1), complete)
	}

	var conflict [64]uint64
	if len(partial) > len(conflict) {
		return complete + greedyIsolationGroups(partial, labels)
	}
	for i, store := range partial {
		for j, other := range partial[:i] {
			if store.CompareLocation(other, labels) >= 0 {
				conflict[i] |= uint64(1) << j
				conflict[j] |= uint64(1) << i
			}
		}
	}
	// Isolated profiles can share any group formed by the other partial profiles.
	var uncolored uint64
	for i, neighbors := range conflict[:len(partial)] {
		if neighbors != 0 {
			uncolored |= uint64(1) << i
		}
	}
	return complete + max(1, colorIsolationConflicts(&conflict, uncolored))
}

// greedyIsolationGroups uses first-fit coloring for graphs larger than a bitmask.
func greedyIsolationGroups(partial []*core.StoreInfo, labels []string) int {
	groups := make([]int, len(partial))
	forbiddenAt := make([]int, len(partial))
	groupCount := 0
	for i, store := range partial {
		for j, other := range partial[:i] {
			if store.CompareLocation(other, labels) >= 0 {
				forbiddenAt[groups[j]] = i + 1
			}
		}
		group := 0
		for forbiddenAt[group] == i+1 {
			group++
		}
		groups[i] = group
		groupCount = max(groupCount, group+1)
	}
	return groupCount
}

func colorIsolationConflicts(conflict *[64]uint64, uncolored uint64) int {
	var forbidden [64]uint64
	pickVertex := func(remaining uint64) int {
		vertex, maxSaturation, maxDegree := 0, -1, 0
		for candidates := remaining; candidates != 0; candidates &= candidates - 1 {
			v := bits.TrailingZeros64(candidates)
			saturation := bits.OnesCount64(forbidden[v])
			degree := bits.OnesCount64(conflict[v])
			if saturation > maxSaturation || (saturation == maxSaturation && degree > maxDegree) {
				vertex, maxSaturation, maxDegree = v, saturation, degree
			}
		}
		return vertex
	}
	// Record only newly forbidden colors so backtracking preserves earlier bans.
	forbid := func(neighbors, color uint64) uint64 {
		var changed uint64
		for neighbors != 0 {
			v := bits.TrailingZeros64(neighbors)
			if forbidden[v]&color == 0 {
				forbidden[v] |= color
				changed |= uint64(1) << v
			}
			neighbors &= neighbors - 1
		}
		return changed
	}

	// Greedy DSATUR gives a feasible upper bound. Its initial vertices form a
	// clique for as long as each is forced to open a new group.
	best, lowerBound := 0, 0
	remaining := uncolored
	for colored := 0; remaining != 0; colored++ {
		v := pickVertex(remaining)
		remaining &^= uint64(1) << v
		group := bits.TrailingZeros64(^forbidden[v])
		best = max(best, group+1)
		if group == colored {
			lowerBound = colored + 1
		}
		forbid(conflict[v]&remaining, uint64(1)<<group)
	}
	if best == lowerBound {
		return best
	}
	clear(forbidden[:])

	// Try existing groups and at most one new group, since new group names are
	// interchangeable. Keep the best feasible coloring even if the budget ends.
	const maxSearchSteps = 4096
	steps := 0
	var search func(uint64, int)
	search = func(remaining uint64, used int) {
		steps++
		if used >= best {
			return
		}
		if remaining == 0 {
			best = used
			return
		}
		v := pickVertex(remaining)
		remaining &^= uint64(1) << v
		neighbors := conflict[v] & remaining
		groupCount := min(used+1, best-1)
		choices := ((uint64(1) << groupCount) - 1) &^ forbidden[v]
		for choices != 0 && steps < maxSearchSteps && best > lowerBound && used < best {
			group := bits.TrailingZeros64(choices)
			color := uint64(1) << group
			changed := forbid(neighbors, color)
			search(remaining, max(used, group+1))
			for changed != 0 {
				forbidden[bits.TrailingZeros64(changed)] &^= color
				changed &= changed - 1
			}
			choices &= choices - 1
		}
	}
	search(uncolored, 0)
	return best
}

func needIsolation(rules []*Rule) bool {
	for _, rule := range rules {
		if len(rule.LocationLabels) > 0 {
			return true
		}
	}
	return false
}

func stateScore(region *core.RegionInfo, peerID uint64) int {
	switch {
	case region.GetDownPeer(peerID) != nil:
		return 0
	case region.GetPendingPeer(peerID) != nil:
		return 1
	default:
		return 2
	}
}

func witnessScore(peers []*fitPeer, fitWitness bool) int {
	var score int
	if !fitWitness || len(peers) == 0 {
		return 0
	}
	for _, p := range peers {
		score += p.store.GetWitnessCount()
	}
	return score
}
