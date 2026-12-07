// Copyright 2021 TiKV Project Authors.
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

package labeler

import (
	"context"
	"hash/maphash"
	"slices"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

// RegionLabeler is utility to label regions.
type RegionLabeler struct {
	storage endpoint.RuleStorage
	// Foreground mutations lock stripes in order before taking the index lock.
	// GC only tries to acquire a stripe while holding the index lock.
	ruleLocks    [1024]sync.Mutex
	ruleLockSeed maphash.Seed
	syncutil.RWMutex
	ruleIndex labelRuleIndex
	ctx       context.Context
}

// Unlock publishes all derived rule-index updates before releasing the write
// lock. This keeps a dirty index private to the write-side critical section.
func (l *RegionLabeler) Unlock() {
	defer l.RWMutex.Unlock()
	l.ruleIndex.buildRanges()
}

// NewRegionLabeler creates a Labeler instance.
func NewRegionLabeler(ctx context.Context, storage endpoint.RuleStorage, gcInterval time.Duration) (*RegionLabeler, error) {
	start := time.Now()
	defer func() {
		newRegionLabelerDuration.Observe(time.Since(start).Seconds())
	}()

	l := &RegionLabeler{
		storage:      storage,
		ruleLockSeed: maphash.MakeSeed(),
		ctx:          ctx,
	}

	if err := l.loadRules(); err != nil {
		return nil, err
	}
	log.Info("new region labeler created", zap.Int("label-rules-count", len(l.ruleIndex.rules)))
	go l.doGC(gcInterval)
	return l, nil
}

func (l *RegionLabeler) doGC(gcInterval time.Duration) {
	defer logutil.LogPanic()

	ticker := time.NewTicker(gcInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			l.checkAndClearExpiredLabels()
			log.Debug("region labeler GC")
		case <-l.ctx.Done():
			log.Info("region labeler GC stopped")
			return
		}
	}
}

func (l *RegionLabeler) checkAndClearExpiredLabels() {
	now := time.Now()
	l.Lock()
	defer l.Unlock()
	if l.ruleIndex.minExpire == nil || l.ruleIndex.minExpire.After(now) {
		return
	}
	for key, rule := range l.ruleIndex.rules {
		if !rule.expireBefore(now) {
			continue
		}
		err := l.clearExpiredLabelsLocked(key, rule, now)
		if err != nil {
			log.Error("failed to save rule expired label rule", zap.String("rule-key", key), zap.Error(err))
		}
	}
}

func (l *RegionLabeler) clearExpiredLabelsLocked(key string, rule *LabelRule, now time.Time) error {
	lock := &l.ruleLocks[l.ruleLockIndex(key)]
	// A writer may have already committed and be waiting to publish to the index.
	if !lock.TryLock() {
		return nil
	}
	defer lock.Unlock()

	updated := *rule
	if !updated.checkAndRemoveExpireLabels(now) {
		return nil
	}
	err := l.storage.RunInTxn(l.ctx, func(txn kv.Txn) error {
		if len(updated.Labels) == 0 {
			return l.storage.DeleteRegionRule(txn, key)
		}
		return l.storage.SaveRegionRule(txn, key, &updated)
	})
	if err != nil {
		return err
	}
	if len(updated.Labels) == 0 {
		l.ruleIndex.delete(key)
	} else {
		l.ruleIndex.set(&updated)
	}
	return nil
}

func (l *RegionLabeler) ruleLockIndex(id string) int {
	return int(maphash.String(l.ruleLockSeed, id) % uint64(len(l.ruleLocks)))
}

func (l *RegionLabeler) lockRules(ids []string) func() {
	indices := make([]int, len(ids))
	for i, id := range ids {
		indices[i] = l.ruleLockIndex(id)
	}
	slices.Sort(indices)
	indices = slices.Compact(indices)
	for _, i := range indices {
		l.ruleLocks[i].Lock()
	}
	return func() {
		for _, i := range slices.Backward(indices) {
			l.ruleLocks[i].Unlock()
		}
	}
}

func (l *RegionLabeler) loadRules() error {
	var toDelete []string
	loadedRules := make(map[string]*LabelRule)
	err := l.storage.LoadRegionRules(func(k, v string) {
		r, err := NewLabelRuleFromJSON([]byte(v))
		if err != nil {
			if errs.ErrRegionRuleContent.Equal(err) {
				log.Warn("failed to adjust label rule", zap.String("rule-key", k), logutil.ZapRedactString("rule-value", v), zap.Error(err))
			} else {
				log.Warn("failed to unmarshal label rule value", zap.String("rule-key", k), logutil.ZapRedactString("rule-value", v), errs.ZapError(errs.ErrLoadRule))
			}
			toDelete = append(toDelete, k)
			return
		}
		loadedRules[r.ID] = r
	})
	if err != nil {
		return err
	}
	for _, id := range toDelete {
		if err := l.storage.RunInTxn(l.ctx, func(txn kv.Txn) error {
			return l.storage.DeleteRegionRule(txn, id)
		}); err != nil {
			return err
		}
	}
	l.ruleIndex = newLabelRuleIndex(loadedRules)
	return nil
}

// BuildRangeListLocked publishes pending derived rule-index updates.
// Deprecated: Unlock publishes them automatically.
func (l *RegionLabeler) BuildRangeListLocked() {
	l.ruleIndex.buildRanges()
}

// GetSplitKeys returns all split keys in the range (start, end).
func (l *RegionLabeler) GetSplitKeys(start, end []byte) [][]byte {
	l.RLock()
	defer l.RUnlock()
	return l.ruleIndex.getSplitKeys(start, end)
}

func filterExpiredLabels(rule *LabelRule, now time.Time) *LabelRule {
	if rule == nil {
		return nil
	}

	hasExpired := false
	for i := range rule.Labels {
		if rule.Labels[i].expireBefore(now) {
			hasExpired = true
			break
		}
	}
	if !hasExpired {
		return rule
	}

	labels := make([]RegionLabel, 0, len(rule.Labels))
	for i := range rule.Labels {
		if !rule.Labels[i].expireBefore(now) {
			labels = append(labels, rule.Labels[i])
		}
	}
	if len(labels) == 0 {
		return nil
	}
	return &LabelRule{
		ID:       rule.ID,
		Index:    rule.Index,
		RuleType: rule.RuleType,
		Data:     rule.Data,
		Labels:   labels,
	}
}

// GetAllLabelRules returns all the rules.
func (l *RegionLabeler) GetAllLabelRules() []*LabelRule {
	l.RLock()
	defer l.RUnlock()

	now := time.Now()
	rules := make([]*LabelRule, 0, len(l.ruleIndex.rules))
	for _, rule := range l.ruleIndex.rules {
		if filteredRule := filterExpiredLabels(rule, now); filteredRule != nil {
			rules = append(rules, filteredRule)
		}
	}
	return rules
}

// GetRuleAndKeyRangeCounts returns the number of effective label rules and key ranges.
func (l *RegionLabeler) GetRuleAndKeyRangeCounts() (ruleCount, keyRangeCount int) {
	l.RLock()
	defer l.RUnlock()

	now := time.Now()
	for _, rule := range l.ruleIndex.rules {
		filteredRule := filterExpiredLabels(rule, now)
		if filteredRule == nil {
			continue
		}
		ruleCount++
		keyRangeCount += len(filteredRule.GetKeyRanges())
	}
	return ruleCount, keyRangeCount
}

// GetLabelRules returns the rules that match the given ids.
func (l *RegionLabeler) GetLabelRules(ids []string) ([]*LabelRule, error) {
	l.RLock()
	defer l.RUnlock()

	now := time.Now()
	rules := make([]*LabelRule, 0, len(ids))
	for _, id := range ids {
		if rule, ok := l.ruleIndex.rules[id]; ok {
			if filteredRule := filterExpiredLabels(rule, now); filteredRule != nil {
				rules = append(rules, filteredRule)
			}
		}
	}
	return rules, nil
}

// GetLabelRule returns the Rule with the same ID.
func (l *RegionLabeler) GetLabelRule(id string) *LabelRule {
	l.RLock()
	defer l.RUnlock()
	return l.GetLabelRuleLocked(id)
}

// GetLabelRuleLocked returns the Rule with the same ID.
func (l *RegionLabeler) GetLabelRuleLocked(id string) *LabelRule {
	rule, ok := l.ruleIndex.rules[id]
	if !ok {
		return nil
	}
	return filterExpiredLabels(rule, time.Now())
}

// SetLabelRule inserts or updates a LabelRule.
func (l *RegionLabeler) SetLabelRule(rule *LabelRule) error {
	if err := rule.checkAndAdjust(); err != nil {
		return err
	}
	lock := &l.ruleLocks[l.ruleLockIndex(rule.ID)]
	lock.Lock()
	defer lock.Unlock()

	if err := l.storage.RunInTxn(l.ctx, func(txn kv.Txn) error {
		return l.storage.SaveRegionRule(txn, rule.ID, rule)
	}); err != nil {
		return err
	}

	// only Lock for in-memory update
	l.Lock()
	defer l.Unlock()
	l.ruleIndex.set(rule)
	return nil
}

// SetLabelRuleLocked inserts or updates a LabelRule. The enclosing Unlock
// publishes derived index updates. On success it returns the previous indexed
// rule, if any, without filtering expired labels.
// It updates the in-memory states and storage at the same time.
// Callers must have already validated/adjusted the rule (checkAndAdjust or
// NewLabelRuleFromJSON), because this method does not re-validate.
// It should be used in watcher.
func (l *RegionLabeler) SetLabelRuleLocked(rule *LabelRule) (*LabelRule, error) {
	if err := l.storage.RunInTxn(l.ctx, func(txn kv.Txn) error {
		return l.storage.SaveRegionRule(txn, rule.ID, rule)
	}); err != nil {
		return nil, err
	}
	previous := l.ruleIndex.rules[rule.ID]
	l.ruleIndex.set(rule)
	return previous, nil
}

// DeleteLabelRule removes a LabelRule.
func (l *RegionLabeler) DeleteLabelRule(id string) error {
	lock := &l.ruleLocks[l.ruleLockIndex(id)]
	lock.Lock()
	defer lock.Unlock()

	if err := l.storage.RunInTxn(l.ctx, func(txn kv.Txn) error {
		return l.storage.DeleteRegionRule(txn, id)
	}); err != nil {
		return err
	}

	// only Lock for in-memory update
	l.Lock()
	defer l.Unlock()
	if _, ok := l.ruleIndex.rules[id]; !ok {
		return errs.ErrRegionRuleNotFound.FastGenByArgs(id)
	}
	l.ruleIndex.delete(id)
	return nil
}

// DeleteLabelRuleLocked removes a LabelRule. The enclosing Unlock publishes
// derived index updates. On success it returns the previous indexed rule, if
// any, without filtering expired labels.
// It updates the in-memory states and storage at the same time.
// It should be used in watcher.
func (l *RegionLabeler) DeleteLabelRuleLocked(id string) (*LabelRule, error) {
	if err := l.storage.RunInTxn(l.ctx, func(txn kv.Txn) error {
		return l.storage.DeleteRegionRule(txn, id)
	}); err != nil {
		return nil, err
	}
	previous := l.ruleIndex.rules[id]
	l.ruleIndex.delete(id)
	return previous, nil
}

// Patch updates multiple region rules in a batch.
func (l *RegionLabeler) Patch(patch LabelRulePatch) error {
	// The last set wins for each ID. A nil entry represents a deletion.
	rules := make(map[string]*LabelRule)
	for _, rule := range patch.SetRules {
		if err := rule.checkAndAdjust(); err != nil {
			return err
		}
		rules[rule.ID] = rule
	}

	// Apply deletions before sets and retain the order for publishing committed batches.
	ids := make([]string, 0, len(rules)+len(patch.DeleteRules))
	for _, id := range patch.DeleteRules {
		if _, ok := rules[id]; ok {
			continue
		}
		rules[id] = nil
		ids = append(ids, id)
	}
	for id, rule := range rules {
		if rule != nil {
			ids = append(ids, id)
		}
	}
	batch := make([]func(kv.Txn) error, 0, len(ids))
	for _, id := range ids {
		batch = append(batch, func(txn kv.Txn) error {
			if rule := rules[id]; rule != nil {
				return l.storage.SaveRegionRule(txn, id, rule)
			}
			return l.storage.DeleteRegionRule(txn, id)
		})
	}

	unlockRules := l.lockRules(ids)
	defer unlockRules()
	committed, err := endpoint.RunBatchOpInTxnWithCount(l.ctx, l.storage, batch)
	if committed == 0 {
		return err
	}

	l.Lock()
	defer l.Unlock()
	for _, id := range ids[:committed] {
		if rule := rules[id]; rule != nil {
			l.ruleIndex.set(rule)
		} else {
			l.ruleIndex.delete(id)
		}
	}
	return err
}

// GetRegionLabel returns the label of the region for a key.
// If there are multiple rules that match the key, the one with max rule index will be returned.
func (l *RegionLabeler) GetRegionLabel(region *core.RegionInfo, key string) string {
	l.RLock()
	defer l.RUnlock()
	now := time.Now()
	value, index := "", -1
	// search ranges
	rules, keyspaceRule, ok := l.ruleIndex.getRangeRules(region.GetStartKey(), region.GetEndKey())
	if !ok {
		return ""
	}
	applyRule := func(r *LabelRule) {
		if r.Index <= index && value != "" {
			return
		}
		for _, label := range r.Labels {
			if label.expireBefore(now) {
				continue
			}
			if label.Key == key {
				value, index = label.Value, r.Index
			}
		}
	}
	for _, rule := range rules {
		applyRule(rule.(*LabelRule))
	}
	if keyspaceRule != nil {
		applyRule(keyspaceRule)
	}
	return value
}

// ScheduleDisabled returns true if the region is labeled with schedule-disabled.
func (l *RegionLabeler) ScheduleDisabled(region *core.RegionInfo) bool {
	v := l.GetRegionLabel(region, scheduleOptionLabel)
	return strings.EqualFold(v, scheduleOptionValueDeny)
}

// GetRegionLabels returns the labels of the region.
// For each key, the label with max rule index will be returned.
func (l *RegionLabeler) GetRegionLabels(region *core.RegionInfo) []*RegionLabel {
	l.RLock()
	defer l.RUnlock()
	type valueIndex struct {
		value string
		index int
	}
	labels := make(map[string]valueIndex)
	now := time.Now()
	// search ranges
	rules, keyspaceRule, ok := l.ruleIndex.getRangeRules(region.GetStartKey(), region.GetEndKey())
	if ok {
		applyRule := func(r *LabelRule) {
			for _, label := range r.Labels {
				if label.expireBefore(now) {
					continue
				}
				if old, ok := labels[label.Key]; !ok || old.index < r.Index {
					labels[label.Key] = valueIndex{label.Value, r.Index}
				}
			}
		}
		for _, rule := range rules {
			applyRule(rule.(*LabelRule))
		}
		if keyspaceRule != nil {
			applyRule(keyspaceRule)
		}
	}
	result := make([]*RegionLabel, 0, len(labels))
	for k, l := range labels {
		result = append(result, &RegionLabel{
			Key:   k,
			Value: l.value,
		})
	}
	return result
}

// MakeKeyRanges is a helper function to make key ranges.
func MakeKeyRanges(keys ...string) []any {
	return keyutil.BuildKeyRangeMaps(keys...)
}

// IterateLabelRules iterates the label rules. It will return once the iterator returns false.
func (l *RegionLabeler) IterateLabelRules(iterator func(rule *LabelRule) bool) {
	l.RLock()
	defer l.RUnlock()
	for _, rule := range l.ruleIndex.rules {
		if !iterator(rule) {
			return
		}
	}
}
