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
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

<<<<<<< HEAD
=======
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/tso"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
>>>>>>> 4748d5281c (server: propagate classic GetMinTS allocator errors (#11755))
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestMain(m *testing.M) {
<<<<<<< HEAD
	goleak.VerifyTestMain(m, testutil.LeakOptions...)
=======
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

type closedGlobalConfigWatcher struct {
	clientv3.Watcher
}

func (closedGlobalConfigWatcher) Watch(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan {
	ch := make(chan clientv3.WatchResponse)
	close(ch)
	return ch
}

type globalConfigWatchStream struct {
	pdpb.PD_WatchGlobalConfigServer
	ctx context.Context
}

func (s globalConfigWatchStream) Context() context.Context {
	return s.ctx
}

func TestWatchGlobalConfigClosedChannel(t *testing.T) {
	for _, scenario := range []string{"request canceled", "request expired", "server canceled", "unexpected close"} {
		t.Run(scenario, func(t *testing.T) {
			re := require.New(t)
			serverCtx, stopServer := context.WithCancel(t.Context())
			defer stopServer()
			requestCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch scenario {
			case "request canceled":
				cancel()
			case "request expired":
				var expire context.CancelFunc
				requestCtx, expire = context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
				defer expire()
			case "server canceled":
				stopServer()
			}
			grpcServer := &GrpcServer{Server: &Server{
				ctx:                             serverCtx,
				client:                          &clientv3.Client{Watcher: closedGlobalConfigWatcher{}},
				serviceMiddlewarePersistOptions: config.NewServiceMiddlewarePersistOptions(&config.ServiceMiddlewareConfig{}),
			}}
			// Exercise arbitration when both cancellation and channel closure are ready.
			for range 100 {
				err := grpcServer.WatchGlobalConfig(&pdpb.WatchGlobalConfigRequest{}, globalConfigWatchStream{ctx: requestCtx})
				if scenario == "unexpected close" {
					re.EqualError(err, "watch channel closed unexpectedly")
				} else {
					re.NoError(err)
				}
			}
		})
	}
}

func TestValidatePDForwardedHostWithoutLeader(t *testing.T) {
	grpcServer := &GrpcServer{Server: &Server{member: member.NewMember(nil, nil, 1)}}
	err := grpcServer.validatePDForwardedHost("http://127.0.0.1:2379")
	require.ErrorIs(t, err, errs.ErrNotLeader)
	require.Equal(t, codes.Unavailable, status.Code(err))
}

func TestGetMinTSClassicAllocatorError(t *testing.T) {
	ctx := t.Context()
	etcds, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	t.Cleanup(clean)

	previousClusterID := keypath.ClusterID()
	t.Cleanup(func() { keypath.SetClusterID(previousClusterID) })
	const clusterID = 12345
	keypath.SetClusterID(clusterID)

	etcd := etcds[0]
	etcdConfig := etcd.Config()
	pdMember := member.NewMember(etcd, client, uint64(etcd.Server.ID()))
	pdMember.InitMemberInfo(etcdConfig.AdvertiseClientUrls[0].String(), etcdConfig.AdvertisePeerUrls[0].String(), etcdConfig.Name)
	require.NoError(t, pdMember.Campaign(ctx, 60))
	t.Cleanup(pdMember.Resign)
	pdMember.PromoteSelf()

	// PD is serving, but the embedded TSO member has no serving term.
	tsoMember := &embeddedTSOMember{Member: pdMember}
	allocator := tso.NewAllocator(ctx, 0, tsoMember, storage.NewStorageWithEtcdBackend(client), &tso.TestServiceConfig{
		TSOUpdatePhysicalInterval: time.Second,
	})
	t.Cleanup(allocator.Close)
	grpcServer := &GrpcServer{Server: &Server{
		member:                          pdMember,
		tsoMember:                       tsoMember,
		tsoAllocator:                    allocator,
		serviceMiddlewarePersistOptions: config.NewServiceMiddlewarePersistOptions(&config.ServiceMiddlewareConfig{}),
	}}
	grpcServer.isRunning.Store(1)

	response, err := grpcServer.GetMinTS(ctx, &pdpb.GetMinTSRequest{
		Header: &pdpb.RequestHeader{ClusterId: clusterID},
	})
	require.NoError(t, err)
	headerErr := response.GetHeader().GetError()
	require.NotNil(t, headerErr)
	require.Equal(t, pdpb.ErrorType_UNKNOWN, headerErr.GetType())
	require.Contains(t, headerErr.GetMessage(), "generate timestamp failed, requested pd "+errs.NotLeaderErr+" of cluster")
}

func TestIsSamePDClientURL(t *testing.T) {
	testCases := []struct {
		name   string
		first  string
		second string
		same   bool
	}{
		{name: "same HTTP URL", first: "http://127.0.0.1:2379", second: "http://127.0.0.1:2379", same: true},
		{name: "same HTTPS URL", first: "https://127.0.0.1:2379", second: "https://127.0.0.1:2379", same: true},
		{name: "HTTP to HTTPS", first: "http://127.0.0.1:2379", second: "https://127.0.0.1:2379", same: true},
		{name: "HTTPS to HTTP", first: "https://127.0.0.1:2379", second: "http://127.0.0.1:2379", same: true},
		{name: "uppercase scheme", first: "HTTP://127.0.0.1:2379", second: "https://127.0.0.1:2379"},
		{name: "different host", first: "http://127.0.0.1:2379", second: "https://127.0.0.2:2379"},
		{name: "different port", first: "http://127.0.0.1:2379", second: "https://127.0.0.1:2380"},
		{name: "different path", first: "http://127.0.0.1:2379", second: "https://127.0.0.1:2379/path"},
		{name: "different query", first: "http://127.0.0.1:2379", second: "https://127.0.0.1:2379?query=value"},
		{name: "nested scheme", first: "http://127.0.0.1:2379", second: "https://http://127.0.0.1:2379"},
		{name: "missing scheme", first: "http://127.0.0.1:2379", second: "127.0.0.1:2379"},
		{name: "unsupported scheme", first: "http://127.0.0.1:2379", second: "ftp://127.0.0.1:2379"},
		{name: "same unsupported URL", first: "ftp://127.0.0.1:2379", second: "ftp://127.0.0.1:2379"},
		{name: "empty URLs"},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			require.Equal(t, testCase.same, isSamePDClientURL(testCase.first, testCase.second))
		})
	}
>>>>>>> 4748d5281c (server: propagate classic GetMinTS allocator errors (#11755))
}

func TestNewSchedulingAskBatchSplitRequestPreservesReason(t *testing.T) {
	re := require.New(t)
	req := newSchedulingAskBatchSplitRequest(&pdpb.AskBatchSplitRequest{
		Header:     &pdpb.RequestHeader{ClusterId: 1, SenderId: 2},
		Region:     &metapb.Region{Id: 100},
		SplitCount: 3,
		Reason:     pdpb.SplitReason_LOAD,
	})
	re.Equal(uint64(1), req.GetHeader().GetClusterId())
	re.Equal(uint64(2), req.GetHeader().GetSenderId())
	re.Equal(uint64(100), req.GetRegion().GetId())
	re.Equal(uint32(3), req.GetSplitCount())
	re.Equal(pdpb.SplitReason_LOAD, req.GetReason())
}
