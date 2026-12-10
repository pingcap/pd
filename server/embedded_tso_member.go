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
	"strings"
	"sync/atomic"

	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/keyspace"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/tso"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/memberutil"
)

const embeddedTSONamePrefix = "pd/embedded-tso/"

// IsTSOFallbackEnabled reports whether independent TSO may fall back to PD.
func (s *Server) IsTSOFallbackEnabled() bool {
	return s.GetMicroserviceConfig().IsTSODynamicSwitchingEnabled()
}

// Embedded TSO participates in the independent service's election in every PD mode.
// Discovery determines preference; only the shared primary lease grants the
// right to initialize a window and issue timestamps.
func (s *Server) newEmbeddedTSOAllocator(storage endpoint.TSOStorage) *tso.Allocator {
	p := member.NewParticipant(s.electionClient, keypath.MsParam{ServiceName: mcs.TSOServiceName})
	name := embeddedTSONamePrefix + s.Name()
	p.InitInfo(&tsopb.Participant{
		Name: name, Id: memberutil.GenerateUniqueID(name),
		ListenUrls: strings.Split(s.cfg.AdvertiseClientUrls, ","),
	}, "embedded TSO primary election")
	p.SetCampaignChecker(func(*election.Leadership) bool {
		if !s.tsoMember.IsServing() {
			return false
		}
		dynamic := s.GetMicroserviceConfig().IsTSODynamicSwitchingEnabled()
		if !dynamic && s.IsKeyspaceGroupEnabled() {
			return false
		}
		// Independent TSO may take over even when fallback is disabled.
		return !s.getTSOServiceDiscovery().HasTSOService()
	})
	return tso.NewAllocator(s.ctx, 0, p, storage, s)
}

// getTSOServiceDiscovery reuses group discovery in API mode while ordinary PD
// keeps its existing keyspace assignment and API behavior.
func (s *Server) getTSOServiceDiscovery() *keyspace.GroupManager {
	if s.keyspaceGroupManager != nil {
		return s.keyspaceGroupManager
	}
	return s.tsoServiceDiscovery
}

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

// getTSOLeader also advertises a leader whose embedded TSO is ready while the
// rest of PD is still initializing. Other PD request gates use GetLeader and
// Member.IsServing so they cannot access partially initialized cluster state.
func (s *Server) getTSOLeader() *pdpb.Member {
	if leader := s.GetLeader(); leader != nil {
		return leader
	}
	if !s.IsClosed() && s.tsoAllocator != nil &&
		!s.IsServiceIndependent(mcs.TSOServiceName) &&
		s.tsoAllocator.GetMember().IsServing() {
		return s.member.Member()
	}
	return nil
}
