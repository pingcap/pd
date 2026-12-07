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
	"unicode"
	"unicode/utf8"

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
	ruleCount := fit.Rule.Count
	if preservesKnownIsolationLabels(getStoreByID(fit.Stores, srcStoreID), dstStore, prefix) {
		ruleCount = 0
	}
	score, isolation := isolationStoreScore(srcStoreID, dstStore, fit.Stores, fit.Rule.LocationLabels, len(prefix), ruleCount)
	return score >= fit.IsolationScore && isolation.collidingPairs <= fit.isolation.collidingPairs &&
		(ruleCount == 0 || isolation.distinctGroups >= fit.isolation.distinctGroups)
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

// keepsHealthyPeersMatched checks whether transferring leadership to target
// would orphan any healthy, strictly matched peer outside a swap for a Leader rule.
func (f *RegionFit) keepsHealthyPeersMatched(previous *RegionFit, region *core.RegionInfo, target *metapb.Peer) bool {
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
		if isHealthyPeer(region, peer, getStoreByID(before.Stores, peer.GetStoreId())) {
			return false
		}
	}
	return true
}

// AllowsLeaderRuleRepair reports whether transferring leadership to peer satisfies
// targetRule directly or improves the first differing earlier rule as a fallback.
// Both paths protect healthy matches and required isolation in the other rules.
func (f *RegionFit) AllowsLeaderRuleRepair(previous *RegionFit, region *core.RegionInfo, targetRule *Rule, peer *metapb.Peer) (direct, fallback bool) {
	if len(f.RuleFits) != len(previous.RuleFits) || !f.keepsHealthyPeersMatched(previous, region, peer) {
		return false, false
	}
	comparison, foundTarget := 0, false
	for i, before := range previous.RuleFits {
		after := f.RuleFits[i]
		if before.Rule != after.Rule {
			return false, false
		}
		if before.Rule == targetRule {
			foundTarget = true
			direct = after.IsSatisfied() && after.contain(peer.GetStoreId()) &&
				after.isolation.preserves(before.isolation)
			continue
		}
		if !after.isolation.preserves(before.isolation) {
			return false, false
		}
		if !foundTarget && comparison == 0 {
			comparison = compareRuleFit(before, after)
			if comparison < 0 && !after.IsIsolationSatisfied() {
				comparison = 1
			}
		}
	}
	return direct, !direct && foundTarget && comparison < 0
}

// PreservesRuleFits reports whether transferring leadership to target preserves
// the fit of each rule and keeps healthy peers matched.
func (f *RegionFit) PreservesRuleFits(previous *RegionFit, region *core.RegionInfo, target *metapb.Peer) bool {
	if len(previous.RuleFits) != len(f.RuleFits) || !f.keepsHealthyPeersMatched(previous, region, target) {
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
		if isHealthyPeer(region, peer, f.Stores[i]) {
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
		!isHealthyPeer(region, target, targetStore) {
		return false
	}
	// The outgoing leader is the only new peer that can account for the loss.
	for i, peer := range f.Peers {
		if peer.GetId() == source.GetId() || before.contain(peer.GetStoreId()) {
			continue
		}
		if !isHealthyPeer(region, peer, f.Stores[i]) {
			return false
		}
	}
	return true
}

func isHealthyPeer(region *core.RegionInfo, peer *metapb.Peer, store *core.StoreInfo) bool {
	return store != nil && store.IsUp() && isPeerAvailable(region, peer, store)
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
	// Only the winning fits need group counts. Candidate ranking uses pair collisions.
	for _, rf := range w.bestFit.RuleFits {
		if prefix, _ := rf.Rule.isolationPrefix(); len(prefix) > 0 {
			rf.isolation.distinctGroups = len(rf.Stores)
			if !rf.IsIsolationSatisfied() {
				_, rf.isolation = isolationStoreScore(0, nil, rf.Stores, rf.Rule.LocationLabels, len(prefix), rf.Rule.Count)
			}
		}
	}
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
	rf.IsolationScore, rf.isolation = isolationStoreScore(0, nil, rf.Stores, rule.LocationLabels, len(prefix), 0)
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

func countKnownLabels(store *core.StoreInfo, labels []string) (count int) {
	for _, label := range labels {
		if store.GetLabelValue(label) != "" {
			count++
		}
	}
	return count
}

// A zero ruleCount skips group counting while ranking candidate fits.
func isolationStoreScore(srcStoreID uint64, dstStore *core.StoreInfo, stores []*core.StoreInfo, labels []string, prefixLen, ruleCount int) (score float64, isolation requiredIsolation) {
	if len(labels) == 0 {
		return score, isolation
	}
	at := func(store *core.StoreInfo) *core.StoreInfo {
		if dstStore != nil && store.GetID() == srcStoreID {
			return dstStore
		}
		return store
	}
	countGroups := ruleCount > 0 && prefixLen > 0
	prefix := labels[:prefixLen]
	hasMissingLabel := false
	for i, raw := range stores {
		store := at(raw)
		hasMissingLabel = hasMissingLabel || (countGroups && countKnownLabels(store, prefix) < prefixLen)
		hasLaterMatch := false
		for _, other := range stores[i+1:] {
			index := store.CompareLocation(at(other), labels)
			if index >= 0 {
				score += math.Pow(replicaBaseScore, float64(len(labels)-index-1))
			}
			if prefixLen > 0 && (index < 0 || index >= prefixLen) {
				isolation.collidingPairs++
				hasLaterMatch = true
			}
		}
		// With complete labels, count each group at its last store.
		if countGroups && !hasMissingLabel && !hasLaterMatch {
			isolation.distinctGroups++
		}
	}
	if hasMissingLabel {
		// Rule count is stable across replacements and leader re-fits, even if
		// the number of matched stores or undominated profiles changes.
		isolation.distinctGroups = countIsolationGroups(stores, prefix, at, ruleCount <= maxExactIsolationProfiles)
	}
	return score, isolation
}

const maxExactIsolationProfiles = 16

func preservesKnownIsolationLabels(src, dst *core.StoreInfo, labels []string) bool {
	for _, label := range labels {
		if v := src.GetLabelValue(label); v != "" && !strings.EqualFold(v, dst.GetLabelValue(label)) {
			return false
		}
	}
	return len(labels) > 0
}

// countIsolationGroups counts groups of compatible partial profiles.
func countIsolationGroups(stores []*core.StoreInfo, labels []string, at func(*core.StoreInfo) *core.StoreInfo, exact bool) int {
	// A more specific profile also covers its subsets.
	var profileBuf [maxExactIsolationProfiles]*core.StoreInfo
	profiles := profileBuf[:0]
	for _, raw := range stores {
		store := at(raw)
		if countKnownLabels(store, labels) == 0 ||
			slices.ContainsFunc(profiles, func(other *core.StoreInfo) bool { return preservesKnownIsolationLabels(store, other, labels) }) {
			continue
		}
		profiles = slices.DeleteFunc(profiles, func(other *core.StoreInfo) bool { return preservesKnownIsolationLabels(other, store, labels) })
		profiles = append(profiles, store)
	}
	if len(profiles) == 0 {
		return min(len(stores), 1)
	}
	if exact {
		return minIsolationGroups(profiles, labels)
	}
	slices.SortFunc(profiles, func(a, b *core.StoreInfo) int {
		if d := countKnownLabels(b, labels) - countKnownLabels(a, labels); d != 0 {
			return d
		}
		for _, label := range labels {
			if c := compareFold(a.GetLabelValue(label), b.GetLabelValue(label)); c != 0 {
				return c
			}
		}
		return 0
	})
	var grpBuf, forbBuf [maxExactIsolationProfiles]int
	groups, forbiddenAt := grpBuf[:], forbBuf[:]
	if len(profiles) > len(grpBuf) {
		groups, forbiddenAt = make([]int, len(profiles)), make([]int, len(profiles))
	}
	used := 0
	for i, store := range profiles {
		for j, other := range profiles[:i] {
			if store.CompareLocation(other, labels) >= 0 {
				forbiddenAt[groups[j]] = i + 1
			}
		}
		group := 0
		for forbiddenAt[group] == i+1 {
			group++
		}
		groups[i] = group
		used = max(used, group+1)
	}
	return used
}

// minIsolationGroups finds an exact coloring of the incompatibility graph.
// Pairwise compatible profiles can all share a group by combining their known labels.
func minIsolationGroups(profiles []*core.StoreInfo, labels []string) int {
	var conflicts, groups [maxExactIsolationProfiles]uint16
	lower, best := 1, len(profiles)
	for i, store := range profiles {
		for j, other := range profiles[:i] {
			if store.CompareLocation(other, labels) >= 0 {
				conflicts[i] |= 1 << j
				conflicts[j] |= 1 << i
				lower = 2
			}
		}
	}

	var search func(remaining uint16, used int)
	search = func(remaining uint16, used int) {
		if used >= best || best == lower {
			return
		}
		if remaining == 0 {
			best = used
			return
		}
		// Color the most constrained profile first, breaking ties by its
		// number of uncolored neighbors (DSATUR).
		var bit, forbidden uint16
		bestSaturation, bestDegree := -1, -1
		for candidates := remaining; candidates != 0; candidates &= candidates - 1 {
			i := bits.TrailingZeros16(candidates)
			var blocked uint16
			for group := range used {
				if groups[group]&conflicts[i] != 0 {
					blocked |= 1 << group
				}
			}
			saturation := bits.OnesCount16(blocked)
			degree := bits.OnesCount16(conflicts[i] & remaining)
			if saturation > bestSaturation || (saturation == bestSaturation && degree > bestDegree) {
				bit, forbidden = 1<<i, blocked
				bestSaturation, bestDegree = saturation, degree
			}
		}
		remaining &^= bit
		// Try existing groups first to find a first-fit bound. Empty groups are interchangeable.
		for group := range used {
			if forbidden&(1<<group) == 0 {
				groups[group] |= bit
				search(remaining, used)
				groups[group] &^= bit
			}
		}
		groups[used] = bit
		search(remaining, used+1)
	}
	search(uint16((uint32(1)<<len(profiles))-1), 0)
	return best
}

// compareFold orders strings using the same Unicode folding as strings.EqualFold.
func compareFold(a, b string) int {
	for len(a) > 0 && len(b) > 0 {
		ar, an := utf8.DecodeRuneInString(a)
		br, bn := utf8.DecodeRuneInString(b)
		if ar != br {
			if diff := foldRune(ar) - foldRune(br); diff != 0 {
				return int(diff)
			}
		}
		a, b = a[an:], b[bn:]
	}
	return len(a) - len(b)
}

func foldRune(r rune) rune {
	if r < utf8.RuneSelf {
		if 'a' <= r && r <= 'z' {
			return r - ('a' - 'A')
		}
		return r
	}
	lowest := r
	for next := unicode.SimpleFold(r); next != r; next = unicode.SimpleFold(next) {
		lowest = min(lowest, next)
	}
	return lowest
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
