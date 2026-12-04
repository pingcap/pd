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
	"github.com/tikv/pd/pkg/schedule/filter"
	"github.com/tikv/pd/pkg/schedule/plan"
)

type balanceStatus uint8

const (
	// Store checks combine their results in increasing order of severity.
	balanceAllowed balanceStatus = iota
	balanceTemporarilyBlocked
	balanceRejected
)

// The second result identifies a new voter store rejected only for special use.
func (c *AffinityChecker) affinityStoreActionStatus(id uint64, leader, source bool) (balanceStatus, bool) {
	store := c.cluster.GetStore(id)
	if store == nil || !source && (!store.IsUp() || !store.IsTiKV()) {
		return balanceRejected, false
	}
	conf := c.cluster.GetSharedConfig()
	specialUse := !leader && !source && !filter.NewSpecialUseFilter(c.Name()).Target(conf, store).IsOK()
	if !leader && !source && !filter.NewStorageThresholdFilter(c.Name()).Target(conf, store).IsOK() {
		return balanceRejected, false
	}
	state := filter.StoreStateFilter{ActionScope: c.Name(), TransferLeader: leader, MoveRegion: !leader}
	check := func() bool {
		if source {
			return state.Source(conf, store).IsOK()
		}
		status := state.Target(conf, store)
		// Affinity moves reach operator admission even when AddPeer has no
		// tokens. The filter returns that reason before checking pressure.
		if status.StatusCode == plan.StatusStoreAddLimitThrottled {
			return uint64(store.GetSendingSnapCount()) <= conf.GetMaxSnapshotCount() &&
				uint64(store.GetReceivingSnapCount()) <= conf.GetMaxSnapshotCount() &&
				(conf.GetMaxPendingPeerCount() == 0 || store.GetPendingPeerCount() <= int(conf.GetMaxPendingPeerCount()))
		}
		return status.IsOK()
	}
	if check() {
		return balanceAllowed, specialUse
	}
	state.AllowTemporaryStates = true
	if !specialUse && check() {
		return balanceTemporarilyBlocked, false
	}
	return balanceRejected, false
}
