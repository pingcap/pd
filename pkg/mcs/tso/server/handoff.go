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
	"context"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"

	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/tso/handoff"
	"github.com/tikv/pd/pkg/utils/grpcutil"
)

// GetTSOHandoffCapability is node-local and works before this node is primary.
func (s *Server) GetTSOHandoffCapability(ctx context.Context) (*handoff.Capability, error) {
	observer := s.keyspaceGroupManager.HandoffObserver()
	if err := observer.Refresh(ctx); err != nil {
		return nil, err
	}
	allocator, _ := s.GetTSOAllocator(0)
	if allocator != nil {
		allocator.ObserveHandoff()
	}
	capability := &handoff.Capability{Version: handoff.Version, APIMode: true, Prepared: allocator != nil, State: observer.Snapshot()}
	if allocator != nil {
		capability.Serving = allocator.IsInitialize() && allocator.GetMember().IsServing()
	}
	return capability, nil
}

func (s *Server) newHandoffStream(ctx context.Context) *handoff.Stream {
	return s.keyspaceGroupManager.HandoffRouter().NewStream(ctx, handoff.Independent,
		func() clientv3.LeaseID {
			allocator, err := s.GetTSOAllocator(0)
			if err == nil {
				if term, ok := allocator.GetMember().GetLeadership().CaptureTerm(); ok {
					return term.LeaseID()
				}
			}
			return 0
		},
		func(ctx context.Context, count uint32) (pdpb.Timestamp, error) {
			allocator, err := s.GetTSOAllocator(0)
			if err != nil {
				return pdpb.Timestamp{}, err
			}
			return allocator.GenerateTSO(ctx, count)
		},
		func(ctx context.Context, addr string) (*grpc.ClientConn, error) {
			if conn, ok := s.GetClientConns().Load(addr); ok {
				return conn.(*grpc.ClientConn), nil
			}
			tls, err := s.GetTLSConfig().ToClientTLSConfig()
			if err != nil {
				return nil, err
			}
			conn, err := grpcutil.GetClientConn(ctx, addr, tls)
			if err != nil {
				return nil, err
			}
			cached, loaded := s.GetClientConns().LoadOrStore(addr, conn)
			if loaded {
				conn.Close()
			}
			return cached.(*grpc.ClientConn), nil
		})
}
