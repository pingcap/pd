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

	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/pkg/balancer"
	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/mcs/discovery"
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
func (s *Server) getTSOServiceDiscovery() *discovery.TSOServiceDiscovery {
	if s.keyspaceGroupManager != nil {
		return s.keyspaceGroupManager.GetTSOServiceDiscovery()
	}
	return s.tsoServiceDiscovery
}

// initTSOServiceDiscovery starts one registration watcher in either PD mode.
func (s *Server) initTSOServiceDiscovery() {
	if s.IsKeyspaceGroupEnabled() {
		s.keyspaceGroupManager = keyspace.NewKeyspaceGroupManager(s.ctx, s.storage, s.client)
		return
	}
	s.tsoServiceDiscovery = discovery.NewTSOServiceDiscovery(s.ctx, s.client, balancer.NewRoundRobin[string]())
}

func (s *Server) isTSOServiceIndependent(primary *servicePrimary) bool {
	if s.tsoAllocator != nil && s.tsoAllocator.GetMember().IsServing() {
		return false
	}
	if primary != nil {
		return !primary.embedded
	}
	dynamic := s.IsTSOFallbackEnabled()
	return (s.isKeyspaceGroupEnabled && !dynamic) || (dynamic && s.getTSOServiceDiscovery().HasTSOService())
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
