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

package handoff

import (
	"context"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/tsoutil"
)

const (
	// RequestTimeout bounds how long an accepted batch waits for a handoff.
	RequestTimeout    = 3 * time.Second
	maxPendingBatches = 1024
	forwardedKey      = "pd-tso-handoff-forwarded"
)

// Router retains both old RPC frontends and bounds pending batches per server.
type Router struct {
	observer *Observer
	pending  chan struct{}
}

// NewRouter creates a router without goroutines or connections.
func NewRouter(observer *Observer) *Router {
	return &Router{observer: observer, pending: make(chan struct{}, maxPendingBatches)}
}

// Stream reuses one upstream stream until the exact owner term changes. Calls
// are sequential, matching the order of the downstream TSO request stream.
type Stream struct {
	router    *Router
	ctx       context.Context
	provider  Provider
	localTerm func() clientv3.LeaseID
	generate  func(context.Context, uint32) (pdpb.Timestamp, error)
	dial      func(context.Context, string) (*grpc.ClientConn, error)
	lease     clientv3.LeaseID
	address   string
	cancel    context.CancelFunc
	pd        pdpb.PD_TsoClient
	tso       tsopb.TSO_TsoClient
}

// NewStream binds local allocation and connection reuse to an incoming stream.
func (r *Router) NewStream(ctx context.Context, provider Provider, localTerm func() clientv3.LeaseID,
	generate func(context.Context, uint32) (pdpb.Timestamp, error), dial func(context.Context, string) (*grpc.ClientConn, error),
) *Stream {
	return &Stream{router: r, ctx: ctx, provider: provider, localTerm: localTerm, generate: generate, dial: dial}
}

// Close cancels any upstream stream, leaving shared client connections open.
func (s *Stream) Close() {
	if s.cancel != nil {
		s.cancel()
	}
	s.pd, s.tso, s.cancel = nil, nil, nil
}

// Generate waits for an active provider and forwards old endpoints to that
// provider. It never returns a timestamp from a paused local allocator.
func (s *Stream) Generate(count, keyspaceID, groupID uint32) (pdpb.Timestamp, error) {
	if err := tsoutil.ValidateTSOCount(uint64(count)); err != nil {
		return pdpb.Timestamp{}, err
	}
	if groupID != 0 {
		return pdpb.Timestamp{}, status.Error(codes.FailedPrecondition, "TSO handoff v1 only supports keyspace group 0")
	}
	select {
	case s.router.pending <- struct{}{}:
		defer func() { <-s.router.pending }()
	default:
		return pdpb.Timestamp{}, status.Error(codes.ResourceExhausted, "TSO handoff queue is full")
	}
	ctx, cancel := context.WithTimeout(s.ctx, RequestTimeout)
	defer cancel()
	for {
		current, err := s.router.observer.WaitActive(ctx)
		if err != nil {
			return pdpb.Timestamp{}, err
		}
		if current.Owner == s.provider && current.Lease.ID == s.localTerm() {
			ts, err := s.generate(ctx, count)
			if err == nil {
				return ts, nil
			}
		} else {
			// A stale observer must not create forwarding cycles.
			if md, ok := metadata.FromIncomingContext(s.ctx); ok && len(md.Get(forwardedKey)) != 0 {
				return pdpb.Timestamp{}, status.Error(codes.Unavailable, "TSO handoff owner changed")
			}
			ts, err := s.forward(ctx, current, count, keyspaceID)
			if err == nil {
				return ts, nil
			}
			s.Close()
		}
		if ctx.Err() != nil {
			return pdpb.Timestamp{}, ctx.Err()
		}
		select {
		case <-ctx.Done():
			return pdpb.Timestamp{}, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
		// A failed local or forwarded request may have observed a newer term.
		if err := s.router.observer.Refresh(ctx); err != nil {
			return pdpb.Timestamp{}, err
		}
	}
}

func (s *Stream) forward(ctx context.Context, current *Snapshot, count, keyspaceID uint32) (pdpb.Timestamp, error) {
	if s.cancel != nil && (s.lease != current.Lease.ID || s.address != current.Lease.Address ||
		(current.Owner == Embedded) != (s.pd != nil)) {
		s.Close()
	}
	if s.cancel == nil {
		conn, err := s.dial(ctx, current.Lease.Address)
		if err != nil {
			return pdpb.Timestamp{}, err
		}
		streamCtx, cancel := context.WithCancel(s.ctx)
		s.cancel, s.lease, s.address = cancel, current.Lease.ID, current.Lease.Address
		streamCtx = metadata.AppendToOutgoingContext(streamCtx, forwardedKey, "1")
		if current.Owner == Embedded {
			s.pd, err = pdpb.NewPDClient(conn).Tso(streamCtx)
		} else {
			s.tso, err = tsopb.NewTSOClient(conn).Tso(streamCtx)
		}
		if err != nil {
			return pdpb.Timestamp{}, err
		}
	}
	// The persistent upstream stream has no per-request deadline; cancellation
	// here bounds both Send and Recv for the currently accepted batch.
	stop := context.AfterFunc(ctx, s.cancel)
	defer stop()
	if s.pd != nil {
		if err := s.pd.Send(&pdpb.TsoRequest{Header: &pdpb.RequestHeader{ClusterId: keypath.ClusterID()}, Count: count}); err != nil {
			return pdpb.Timestamp{}, err
		}
		response, err := s.pd.Recv()
		if err != nil {
			return pdpb.Timestamp{}, err
		}
		if response.GetHeader().GetError() != nil || response.GetTimestamp() == nil || response.GetCount() != count {
			return pdpb.Timestamp{}, status.Error(codes.Unavailable, "invalid PD TSO response")
		}
		return *response.GetTimestamp(), nil
	}
	if err := s.tso.Send(&tsopb.TsoRequest{Header: &tsopb.RequestHeader{
		ClusterId: keypath.ClusterID(), Keyspace: &tsopb.RequestHeader_KeyspaceId{KeyspaceId: keyspaceID}, KeyspaceGroupId: 0,
	}, Count: count}); err != nil {
		return pdpb.Timestamp{}, err
	}
	response, err := s.tso.Recv()
	if err != nil {
		return pdpb.Timestamp{}, err
	}
	if response.GetHeader().GetError() != nil || response.GetTimestamp() == nil || response.GetCount() != count {
		return pdpb.Timestamp{}, status.Error(codes.Unavailable, "invalid independent TSO response")
	}
	return *response.GetTimestamp(), nil
}
