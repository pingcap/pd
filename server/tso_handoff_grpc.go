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
	"io"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/tso/handoff"
	"github.com/tikv/pd/pkg/utils/grpcutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

func (s *GrpcServer) newHandoffStream(ctx context.Context) *handoff.Stream {
	return s.tsoHandoff.router.NewStream(ctx, handoff.Embedded,
		func() clientv3.LeaseID {
			if term, ok := s.member.GetLeadership().CaptureTerm(); ok {
				return term.LeaseID()
			}
			return 0
		}, s.tsoAllocator.GenerateTSO, s.getDelegateClient)
}

func (s *GrpcServer) tsoWithHandoff(stream pdpb.PD_TsoServer) error {
	forward := s.newHandoffStream(stream.Context())
	defer forward.Close()
	for {
		request, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if s.IsClosed() {
			return errs.ErrNotStarted
		}
		if request.GetHeader().GetClusterId() != keypath.ClusterID() {
			return errs.ErrMismatchClusterID(keypath.ClusterID(), request.GetHeader().GetClusterId())
		}
		start := time.Now()
		tsoBatchSize.Observe(float64(request.GetCount()))
		ts, err := forward.Generate(request.GetCount(), keyspace.GetBootstrapKeyspaceID(), 0)
		if err != nil {
			return err
		}
		if err := stream.Send(&pdpb.TsoResponse{Header: grpcutil.WrapHeader(), Count: request.GetCount(), Timestamp: &ts}); err != nil {
			return err
		}
		tsoHandleDuration.Observe(time.Since(start).Seconds())
	}
}
