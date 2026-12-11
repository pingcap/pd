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

package server

import (
	"sync/atomic"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/member"
)

// embeddedTSOMember admits TSO primary campaigns only after the PD term has
// loaded its configuration. Campaigns and cleanup are serialized by leaderLoop.
type embeddedTSOMember struct {
	*member.Member
	term atomic.Pointer[election.Lease]
}

func (m *embeddedTSOMember) beginTerm(lease *election.Lease) {
	// The caller captures the lease before initialization. A late completion
	// must not authorize a replacement lease or a withdrawn campaign.
	if m.IsLeaseValid(lease) {
		m.term.Store(lease)
	}
}

func (m *embeddedTSOMember) endTerm() {
	m.term.Store(nil)
}

// IsServing checks that the configured PD term still owns its live lease.
func (m *embeddedTSOMember) IsServing() bool {
	lease := m.term.Load()
	// Recheck withdrawal here as well: Resign can run between beginTerm's
	// validity check and store, or be called directly on the shared Member.
	return m.IsLeaseValid(lease)
}

// Resign withdraws TSO readiness before releasing the shared PD leadership.
func (m *embeddedTSOMember) Resign() {
	m.endTerm()
	m.Member.Resign()
}
