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
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/schedulingpb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/server/cluster"
	"github.com/tikv/pd/server/config"
)

func TestForwardSchedulingHeartbeatChangeSplit(t *testing.T) {
	for _, testCase := range []struct {
		name        string
		changeSplit *pdpb.ChangeSplit
	}{
		{name: "disable auto split", changeSplit: &pdpb.ChangeSplit{AutoSplitEnabled: false}},
		{name: "enable auto split", changeSplit: &pdpb.ChangeSplit{AutoSplitEnabled: true}},
		{name: "no change split"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			re := require.New(t)
			rc := cluster.NewRaftCluster(t.Context(), nil, core.NewBasicCluster(), storage.NewStorageWithMemoryBackend(), nil, nil, nil, nil)
			re.NoError(rc.InitCluster(nil, config.NewPersistOptions(config.NewConfig()), nil, nil))
			response := &schedulingpb.RegionHeartbeatResponse{
				Header:      &schedulingpb.ResponseHeader{ClusterId: 1},
				RegionId:    2,
				RegionEpoch: &metapb.RegionEpoch{ConfVer: 3, Version: 4},
				TargetPeer:  &metapb.Peer{Id: 5, StoreId: 6},
				ChangeSplit: testCase.changeSplit,
			}
			source := &testSchedulingHeartbeatClient{response: response}
			destination := &testPDHeartbeatServer{}
			errCh := make(chan error, 1)
			forwardRegionHeartbeatToScheduling(rc, source, &heartbeatServer{stream: destination}, errCh)
			re.ErrorIs(<-errCh, io.EOF)
			re.Len(destination.responses, 1)
			forwarded := destination.responses[0]
			re.Equal(response.GetHeader().GetClusterId(), forwarded.GetHeader().GetClusterId())
			re.Equal(response.GetRegionId(), forwarded.GetRegionId())
			re.Equal(response.GetRegionEpoch(), forwarded.GetRegionEpoch())
			re.Equal(response.GetTargetPeer(), forwarded.GetTargetPeer())
			// In particular, an explicit false must not become an absent message.
			re.Equal(testCase.changeSplit, forwarded.GetChangeSplit())
		})
	}
}

func TestForwardSchedulingHeartbeatWaitsForCacheReset(t *testing.T) {
	re := require.New(t)
	rc := cluster.NewRaftCluster(t.Context(), nil, core.NewBasicCluster(), storage.NewStorageWithMemoryBackend(), nil, nil, nil, nil)
	re.NoError(rc.InitCluster(nil, config.NewPersistOptions(config.NewConfig()), nil, nil))
	rc.SetServiceIndependent(constant.SchedulingServiceName)
	fail := true
	rc.SetResetSchedulingCacheFunc(func(context.Context) error {
		if fail {
			return errors.New("scheduling service unavailable")
		}
		return nil
	})
	received := make(chan struct{}, 1)
	responses := make(chan *schedulingpb.RegionHeartbeatResponse)
	closeResponses := sync.OnceFunc(func() { close(responses) })
	source := &testSchedulingHeartbeatClient{recv: func() (*schedulingpb.RegionHeartbeatResponse, error) {
		received <- struct{}{}
		response, ok := <-responses
		if !ok {
			return nil, io.EOF
		}
		return response, nil
	}}
	destination := &testPDHeartbeatServer{}
	errCh := make(chan error, 1)
	go forwardRegionHeartbeatToScheduling(rc, source, &heartbeatServer{stream: destination}, errCh)
	t.Cleanup(func() { closeResponses(); <-errCh })
	<-received
	forward := func(want int) {
		responses <- &schedulingpb.RegionHeartbeatResponse{RegionId: 2}
		<-received
		re.Len(destination.responses, want)
	}
	forward(1)
	re.Error(rc.ResetPreparedAndResetRegionCache(t.Context()))
	re.False(rc.IsSchedulingHalted())
	forward(1)
	rc.UnsetServiceIndependent(constant.SchedulingServiceName)
	rc.ResetRegionCache()
	forward(1)
	rc.SetServiceIndependent(constant.SchedulingServiceName)
	forward(1)
	fail = false
	re.NoError(rc.ResetPreparedAndResetRegionCache(t.Context()))
	forward(2)
	rc.UnsetServiceIndependent(constant.SchedulingServiceName)
	forward(3)
	closeResponses()
	re.ErrorIs(<-errCh, io.EOF)
}

type testSchedulingHeartbeatClient struct {
	schedulingpb.Scheduling_RegionHeartbeatClient
	response *schedulingpb.RegionHeartbeatResponse
	recv     func() (*schedulingpb.RegionHeartbeatResponse, error)
}

func (s *testSchedulingHeartbeatClient) Recv() (*schedulingpb.RegionHeartbeatResponse, error) {
	if s.recv != nil {
		return s.recv()
	}
	if s.response == nil {
		return nil, io.EOF
	}
	response := s.response
	s.response = nil
	return response, nil
}

type testPDHeartbeatServer struct {
	pdpb.PD_RegionHeartbeatServer
	responses []*pdpb.RegionHeartbeatResponse
}

func (s *testPDHeartbeatServer) Send(response *pdpb.RegionHeartbeatResponse) error {
	s.responses = append(s.responses, response)
	return nil
}
