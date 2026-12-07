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
	"context"
	"errors"
	"slices"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/schedule/affinity"
)

const (
	affinityBalanceRetryInterval    = time.Second
	affinityBalanceMaxRetryInterval = 30 * time.Second
	affinityBalanceIdleRetry        = 5 * time.Minute
	affinityBalanceBusyRetry        = 30 * time.Second
	affinityBalanceCreateGrace      = time.Minute
)

type affinityBalancer struct {
	checker *AffinityChecker
	idle    map[affinity.TableID]balanceIdle
}

type balanceIdle struct {
	version uint64
	until   time.Time
}

func newAffinityBalancer(checker *AffinityChecker) *affinityBalancer {
	return &affinityBalancer{checker: checker, idle: make(map[affinity.TableID]balanceIdle)}
}

// RunBalancer balances partition targets until the coordinator stops.
func (c *AffinityChecker) RunBalancer(ctx context.Context) {
	if c.affinityManager != nil {
		newAffinityBalancer(c).run(ctx)
	}
}

func (b *affinityBalancer) run(ctx context.Context) {
	interval := affinityBalanceRetryInterval
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if b.balance(ctx) {
				interval = affinityBalanceRetryInterval
			} else {
				interval = min(2*interval, affinityBalanceMaxRetryInterval)
			}
			timer.Reset(interval)
		}
	}
}

func (b *affinityBalancer) balance(ctx context.Context) bool {
	manager := b.checker.affinityManager
	tables := manager.GetEligibleBalanceTables()
	for id := range b.idle {
		if _, ok := tables[id]; !ok {
			delete(b.idle, id)
		}
	}
	if !b.checker.balanceAllowed() {
		if len(tables) > 0 {
			affinityBalancePlanCounters[affinityBalanceDisabled].Inc()
		}
		return false
	}
	now := time.Now()
	ids := make([]affinity.TableID, 0, len(tables))
	for id, version := range tables {
		if idle, ok := b.idle[id]; ok && idle.version == version && now.Before(idle.until) {
			continue
		}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return false
	}
	slices.Sort(ids)
	// The tables of one batch share the counts. A table moves the targets it
	// writes in the counts, so that the later tables break ties against them.
	counts := manager.GetBalanceCounts()
	written := false
	for _, id := range ids {
		ok, err := b.step(ctx, id, counts)
		written = written || ok
		if ctx.Err() != nil {
			return written
		}
		if err != nil {
			log.Warn("failed to balance affinity table", zap.String("table-id", string(id)), zap.Error(err))
		}
	}
	return written
}

func (b *affinityBalancer) step(ctx context.Context, id affinity.TableID, counts affinity.BalanceCounts) (bool, error) {
	start := time.Now()
	var result string
	defer func() { recordAffinityBalanceStepMetrics(result, time.Since(start)) }()
	c := b.checker
	if !c.balanceAllowed() || !c.affinityManager.IsBalanceTableEligible(id) {
		return false, nil
	}
	revision := c.ruleManager.GetRevision()
	snapshot := c.affinityManager.GetBalanceSnapshot(id, counts)
	if snapshot == nil {
		return false, nil
	}
	if slices.ContainsFunc(snapshot.Groups, func(group *affinity.GroupState) bool {
		return !group.BalancePolicy.IsFixed() && len(group.VoterStoreIDs) == 0 &&
			start.Sub(time.Unix(int64(group.CreateTimestamp), 0)) < affinityBalanceCreateGrace
	}) {
		result = affinityBalanceCreating
		return false, nil
	}
	targets, retry := c.planBalanceTargets(ctx, snapshot)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if len(targets) == 0 {
		result = affinityBalanceNoImprovement
		wait := affinityBalanceIdleRetry
		if retry {
			result = affinityBalanceBlocked
			wait = affinityBalanceBusyRetry
		}
		b.idle[id] = balanceIdle{version: snapshot.Version, until: time.Now().Add(wait)}
		return false, nil
	}
	written, result, err := c.commitBalancePlan(ctx, snapshot, targets, revision)
	moveBalanceCounts(counts, snapshot, targets, written)
	return len(written) > 0, err
}

func (c *AffinityChecker) commitBalancePlan(ctx context.Context, snapshot *affinity.BalanceSnapshot, targets []*affinity.Group, revision uint64) ([]string, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if !c.balanceAllowed() {
		return nil, affinityBalanceDisabled, nil
	}
	if c.ruleManager.GetRevision() != revision {
		return nil, affinityBalanceRejected, nil
	}
	written, err := c.affinityManager.CommitBalanceTargets(ctx, snapshot, targets)
	switch {
	case ctx.Err() != nil:
		return written, "", err
	case errors.Is(err, affinity.ErrTargetWriterNotReady):
		return written, "", nil
	case err != nil:
		return written, affinityBalanceError, err
	case len(written) == 0:
		return written, affinityBalanceRejected, nil
	default:
		return written, affinityBalanceWritten, nil
	}
}

// moveBalanceCounts moves the written targets from their original stores to
// their new ones in counts.
func moveBalanceCounts(counts affinity.BalanceCounts, snapshot *affinity.BalanceSnapshot, targets []*affinity.Group, written []string) {
	writtenIDs := make(map[string]struct{}, len(written))
	for _, id := range written {
		writtenIDs[id] = struct{}{}
	}
	for _, target := range targets {
		if _, ok := writtenIDs[target.ID]; !ok {
			continue
		}
		original := snapshot.Group(target.ID)
		counts.Leader[original.LeaderStoreID]--
		counts.Leader[target.LeaderStoreID]++
		for _, id := range original.VoterStoreIDs {
			counts.Voter[id]--
		}
		for _, id := range target.VoterStoreIDs {
			counts.Voter[id]++
		}
	}
}
