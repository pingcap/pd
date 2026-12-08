// Copyright 2016 TiKV Project Authors.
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

package pd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	perrors "github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/metrics"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"github.com/tikv/pd/client/pkg/utils/tsoutil"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestTSLessEqual(t *testing.T) {
	re := require.New(t)
	re.True(tsoutil.TSLessEqual(9, 9, 9, 9))
	re.True(tsoutil.TSLessEqual(8, 9, 9, 8))
	re.False(tsoutil.TSLessEqual(9, 8, 8, 9))
	re.False(tsoutil.TSLessEqual(9, 8, 9, 6))
	re.True(tsoutil.TSLessEqual(9, 6, 9, 8))
}

const testClientURL = "tmp://test.url:5255"

func TestClientCtx(t *testing.T) {
	re := require.New(t)
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.TODO(), time.Second*3)
	defer cancel()
	cli, err := NewClientWithContext(ctx, caller.TestComponent,
		[]string{testClientURL}, SecurityOption{})
	re.Error(err)
	defer cli.Close()
	re.Less(time.Since(start), time.Second*5)
}

func TestClientWithRetry(t *testing.T) {
	re := require.New(t)
	start := time.Now()
	cli, err := NewClientWithContext(context.TODO(), caller.TestComponent,
		[]string{testClientURL}, SecurityOption{}, opt.WithMaxErrorRetry(5))
	re.Error(err)
	defer cli.Close()
	re.Less(time.Since(start), time.Second*10)
}

func TestIsRetryableGetTSError(t *testing.T) {
	re := require.New(t)

	re.True(isRetryableGetTSError(fmt.Errorf("%s", errs.NotLeaderErr)))
	re.True(isRetryableGetTSError(fmt.Errorf("%s", errs.MismatchCalleeIDErr)))
	re.True(isRetryableGetTSError(perrors.WithStack(errs.ErrClientTSOStreamClosed)))
	re.False(isRetryableGetTSError(errors.New("other error")))
}

func TestRoundUpDurationToSeconds(t *testing.T) {
	re := require.New(t)
	re.Equal(int64(0), roundUpDurationToSeconds(0))
	re.Equal(int64(1), roundUpDurationToSeconds(time.Millisecond))
	re.Equal(int64(1), roundUpDurationToSeconds(time.Second))
	re.Equal(int64(3600), roundUpDurationToSeconds(time.Hour))
	re.Equal(int64(3601), roundUpDurationToSeconds(time.Hour+1))
	// time.Duration(9223372036854775807) -> 9223372036.854... secs -(round up)-> 9223372037
	re.Equal(int64(9223372037), roundUpDurationToSeconds(math.MaxInt64-1))
	re.Equal(int64(math.MaxInt64), roundUpDurationToSeconds(math.MaxInt64))
}

func TestSaturatingStdDurationFromSeconds(t *testing.T) {
	re := require.New(t)

	re.Equal(time.Second*2, saturatingStdDurationFromSeconds(2))
	re.Equal(time.Duration(0), saturatingStdDurationFromSeconds(-2))
	re.Equal(time.Hour, saturatingStdDurationFromSeconds(3600))
	re.Equal(time.Duration(math.MaxInt64), saturatingStdDurationFromSeconds(1<<34))
	re.Equal((1<<33)*time.Second, saturatingStdDurationFromSeconds(1<<33))
	re.Equal(9223372036*time.Second, saturatingStdDurationFromSeconds(9223372036))
	re.Equal(time.Duration(math.MaxInt64), saturatingStdDurationFromSeconds(9223372037))
	re.Equal(time.Duration(math.MaxInt64), saturatingStdDurationFromSeconds(math.MaxInt64))
}

func TestPBToGCStateWithGlobalGCBarriers(t *testing.T) {
	reqStartTime := time.Now()
	base := &pdpb.GCState{
		TxnSafePoint: 10,
		GcSafePoint:  9,
	}

	absent := pbToGCStateWithGlobalGCBarriers(
		base,
		nil,
		reqStartTime,
		true,
	)
	require.False(t, absent.HasGlobalGCBarriers())
	_, err := absent.GetGlobalGCBarriers()
	require.Error(t, err)

	empty := pbToGCStateWithGlobalGCBarriers(
		base,
		&pdpb.GlobalGCBarriersInfo{},
		reqStartTime,
		true,
	)
	require.True(t, empty.HasGlobalGCBarriers())
	barriers, err := empty.GetGlobalGCBarriers()
	require.NoError(t, err)
	require.Empty(t, barriers)

	nonEmpty := pbToGCStateWithGlobalGCBarriers(
		base,
		&pdpb.GlobalGCBarriersInfo{
			Barriers: []*pdpb.GlobalGCBarrierInfo{
				{
					BarrierId:  "backup",
					BarrierTs:  20,
					TtlSeconds: 60,
				},
			},
		},
		reqStartTime,
		true,
	)
	require.True(t, nonEmpty.HasGlobalGCBarriers())
	barriers, err = nonEmpty.GetGlobalGCBarriers()
	require.NoError(t, err)
	require.Equal(t, "backup", barriers[0].BarrierID)
	require.Equal(t, uint64(20), barriers[0].BarrierTS)
	require.Equal(t, time.Minute, barriers[0].TTL)
}

func TestIsKeyspaceUsingKeyspaceLevelGC(t *testing.T) {
	tests := []struct {
		name string
		meta *keyspacepb.KeyspaceMeta
		want bool
	}{
		{name: "nil metadata", meta: nil, want: false},
		{name: "nil config", meta: &keyspacepb.KeyspaceMeta{}, want: false},
		{name: "empty config", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{}}, want: false},
		{name: "native keyspace level GC", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"gc_management_type": "keyspace_level"}}, want: true},
		{name: "unified GC", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"gc_management_type": "unified"}}, want: false},
		{name: "unified GC overrides safe point version v2", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"gc_management_type": "unified", "safe_point_version": "v2"}}, want: false},
		{name: "empty mode suppresses legacy v2", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"gc_management_type": "", "safe_point_version": "v2"}}, want: false},
		{name: "unknown mode suppresses legacy v2", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"gc_management_type": "invalid", "safe_point_version": "v2"}}, want: false},
		{name: "native mode overrides legacy v1", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"gc_management_type": "keyspace_level", "safe_point_version": "v1"}}, want: true},
		{name: "invalid GC management type", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"gc_management_type": "111111"}}, want: false},
		{name: "safe point version v2", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"safe_point_version": "v2"}}, want: true},
		{name: "uppercase safe point version", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"safe_point_version": "V2"}}, want: false},
		{name: "padded safe point version", meta: &keyspacepb.KeyspaceMeta{Config: map[string]string{"safe_point_version": " v2 "}}, want: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// Given
			meta := test.meta

			// When
			got := IsKeyspaceUsingKeyspaceLevelGC(meta)

			// Then
			require.Equal(t, test.want, got)
		})
	}
}

type mockCompatibilityPDServer struct {
	pdpb.UnimplementedPDServer
	meta_storagepb.UnimplementedMetaStorageServer

	clusterID uint64
	member    *pdpb.Member
	url       string

	mu      sync.RWMutex
	members []*pdpb.Member
	leader  *pdpb.Member

	region  *metapb.Region
	peer    *metapb.Peer
	buckets *metapb.Buckets

	queryRegionSupported atomic.Bool
	serverNotStarted     atomic.Bool
	onQueryRegionOpen    atomic.Pointer[func(context.Context) error]
	queryRegionHeaderErr atomic.Pointer[pdpb.Error]
	onQueryRegionRecv    atomic.Pointer[func(pdpb.PD_QueryRegionServer, *pdpb.QueryRegionRequest) error]

	getMembersCount            atomic.Int32
	getRegionCount             atomic.Int32
	getPrevRegionCount         atomic.Int32
	getRegionByIDCount         atomic.Int32
	queryRegionOpenCount       atomic.Int32
	queryRegionActive          atomic.Int32
	queryRegionFrameCount      atomic.Int32
	queryRegionProbeFrameCount atomic.Int32
	queryRegionEOFCount        atomic.Int32
}

func startMockCompatibilityPDCluster(t *testing.T, supportedFlags ...bool) ([]*mockCompatibilityPDServer, func(leaderIdx int)) {
	t.Helper()
	re := require.New(t)
	const clusterID = uint64(4242)

	servers := make([]*mockCompatibilityPDServer, 0, len(supportedFlags))
	grpcServers := make([]*grpc.Server, 0, len(supportedFlags))
	listeners := make([]net.Listener, 0, len(supportedFlags))
	members := make([]*pdpb.Member, 0, len(supportedFlags))

	for idx, supported := range supportedFlags {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		re.NoError(err)
		url := "http://" + listener.Addr().String()
		m := &pdpb.Member{
			Name:       fmt.Sprintf("pd-%d", idx+1),
			MemberId:   uint64(idx + 1),
			ClientUrls: []string{url},
		}
		srv := &mockCompatibilityPDServer{
			clusterID: clusterID,
			member:    m,
			url:       url,
			region:    &metapb.Region{Id: 2, StartKey: []byte("a"), EndKey: []byte("z")},
			peer:      &metapb.Peer{Id: 3, StoreId: 4},
			buckets:   &metapb.Buckets{RegionId: 2, Version: 7, Keys: [][]byte{[]byte("a"), []byte("z")}},
		}
		srv.queryRegionSupported.Store(supported)
		servers = append(servers, srv)
		listeners = append(listeners, listener)
		members = append(members, m)
	}

	setLeader := func(leaderIdx int) {
		for _, srv := range servers {
			srv.mu.Lock()
			srv.members = members
			srv.leader = members[leaderIdx]
			srv.mu.Unlock()
		}
	}
	setLeader(0)

	for idx, srv := range servers {
		gs := grpc.NewServer()
		pdpb.RegisterPDServer(gs, srv)
		meta_storagepb.RegisterMetaStorageServer(gs, srv)
		healthpb.RegisterHealthServer(gs, health.NewServer())
		grpcServers = append(grpcServers, gs)
		listener := listeners[idx]
		go func() {
			_ = gs.Serve(listener)
		}()
	}
	t.Cleanup(func() {
		for _, gs := range grpcServers {
			gs.Stop()
		}
	})
	return servers, setLeader
}

func (s *mockCompatibilityPDServer) responseHeader() *pdpb.ResponseHeader {
	return &pdpb.ResponseHeader{ClusterId: s.clusterID}
}

func (s *mockCompatibilityPDServer) GetMembers(context.Context, *pdpb.GetMembersRequest) (*pdpb.GetMembersResponse, error) {
	s.getMembersCount.Add(1)
	if s.serverNotStarted.Load() {
		return nil, status.Error(codes.Unavailable, "server not started")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return &pdpb.GetMembersResponse{
		Header:  s.responseHeader(),
		Members: s.members,
		Leader:  s.leader,
	}, nil
}

func (s *mockCompatibilityPDServer) GetClusterInfo(context.Context, *pdpb.GetClusterInfoRequest) (*pdpb.GetClusterInfoResponse, error) {
	return &pdpb.GetClusterInfoResponse{
		Header:       s.responseHeader(),
		ServiceModes: []pdpb.ServiceMode{pdpb.ServiceMode_PD_SVC_MODE},
	}, nil
}

func (s *mockCompatibilityPDServer) Get(context.Context, *meta_storagepb.GetRequest) (*meta_storagepb.GetResponse, error) {
	return &meta_storagepb.GetResponse{
		Header: &meta_storagepb.ResponseHeader{ClusterId: s.clusterID, Revision: 1},
	}, nil
}

func (s *mockCompatibilityPDServer) unaryRegionResponse(needBuckets bool) *pdpb.GetRegionResponse {
	resp := &pdpb.GetRegionResponse{
		Header: s.responseHeader(),
		Region: s.region,
		Leader: s.peer,
	}
	if needBuckets {
		resp.Buckets = s.buckets
	}
	return resp
}

func (s *mockCompatibilityPDServer) GetRegion(_ context.Context, req *pdpb.GetRegionRequest) (*pdpb.GetRegionResponse, error) {
	s.getRegionCount.Add(1)
	return s.unaryRegionResponse(req.GetNeedBuckets()), nil
}

func (s *mockCompatibilityPDServer) GetPrevRegion(_ context.Context, req *pdpb.GetRegionRequest) (*pdpb.GetRegionResponse, error) {
	s.getPrevRegionCount.Add(1)
	return s.unaryRegionResponse(req.GetNeedBuckets()), nil
}

func (s *mockCompatibilityPDServer) GetRegionByID(_ context.Context, req *pdpb.GetRegionByIDRequest) (*pdpb.GetRegionResponse, error) {
	s.getRegionByIDCount.Add(1)
	return s.unaryRegionResponse(req.GetNeedBuckets()), nil
}

func (s *mockCompatibilityPDServer) buildQueryRegionResponse(req *pdpb.QueryRegionRequest) *pdpb.QueryRegionResponse {
	if hdrErr := s.queryRegionHeaderErr.Load(); hdrErr != nil {
		return &pdpb.QueryRegionResponse{
			Header: &pdpb.ResponseHeader{
				ClusterId: s.clusterID,
				Error:     hdrErr,
			},
		}
	}
	regionResp := &pdpb.RegionResponse{
		Region: s.region,
		Leader: s.peer,
	}
	if req.GetNeedBuckets() {
		regionResp.Buckets = s.buckets
	}
	resp := &pdpb.QueryRegionResponse{
		Header:       s.responseHeader(),
		KeyIdMap:     make([]uint64, len(req.GetKeys())),
		PrevKeyIdMap: make([]uint64, len(req.GetPrevKeys())),
		RegionsById:  map[uint64]*pdpb.RegionResponse{s.region.GetId(): regionResp},
	}
	for i := range resp.KeyIdMap {
		resp.KeyIdMap[i] = s.region.GetId()
	}
	for i := range resp.PrevKeyIdMap {
		resp.PrevKeyIdMap[i] = s.region.GetId()
	}
	return resp
}

func (s *mockCompatibilityPDServer) QueryRegion(stream pdpb.PD_QueryRegionServer) error {
	s.queryRegionOpenCount.Add(1)
	if hook := s.onQueryRegionOpen.Load(); hook != nil && *hook != nil {
		return (*hook)(stream.Context())
	}
	if !s.queryRegionSupported.Load() {
		return status.Error(codes.Unimplemented, "unknown method QueryRegion for service pdpb.PD")
	}
	s.queryRegionActive.Add(1)
	defer s.queryRegionActive.Add(-1)
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			s.queryRegionEOFCount.Add(1)
			return nil
		}
		if err != nil {
			return err
		}
		isDataFrame := len(req.GetKeys()) > 0 || len(req.GetPrevKeys()) > 0 || len(req.GetIds()) > 0
		if isDataFrame {
			s.queryRegionFrameCount.Add(1)
		} else {
			s.queryRegionProbeFrameCount.Add(1)
		}
		if hook := s.onQueryRegionRecv.Load(); hook != nil && *hook != nil {
			if err := (*hook)(stream, req); err != nil {
				return err
			}
			continue
		}
		if err := stream.Send(s.buildQueryRegionResponse(req)); err != nil {
			return err
		}
	}
}

type queryRegionFailMetricSnapshot struct {
	reqFailed     uint64
	cmdFailed     uint64
	cmdWaitFailed uint64
}

func snapshotQueryRegionFailMetrics(re *require.Assertions) queryRegionFailMetricSnapshot {
	countOf := func(obs prometheus.Observer) uint64 {
		m := &dto.Metric{}
		re.NoError(obs.(prometheus.Metric).Write(m))
		return m.GetHistogram().GetSampleCount()
	}
	return queryRegionFailMetricSnapshot{
		reqFailed:     countOf(metrics.RequestFailedDurationQueryRegion),
		cmdFailed:     countOf(metrics.CmdFailedDurationQueryRegion),
		cmdWaitFailed: countOf(metrics.CmdFailedDurationQueryRegionWait),
	}
}

func TestQueryRegionUnimplementedFallbackAndSteadyState(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	servers, _ := startMockCompatibilityPDCluster(t, false)
	srv := servers[0]

	cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{srv.url}, SecurityOption{})
	re.NoError(err)
	t.Cleanup(cli.Close)

	metricsBefore := snapshotQueryRegionFailMetrics(re)

	// Phase 1: Initial discovery falls back transparently to unary RPC.
	region, err := cli.GetRegion(ctx, []byte("b"))
	re.NoError(err)
	re.NotNil(region)
	re.Equal(uint64(2), region.Meta.GetId())
	re.Equal(int32(1), srv.getRegionCount.Load())

	openAfterDiscovery := srv.queryRegionOpenCount.Load()
	re.GreaterOrEqual(openAfterDiscovery, int32(1))
	re.LessOrEqual(openAfterDiscovery, int32(2))

	// Phase 2: Steady-state concurrent calls bypass QueryRegion with zero new stream openings.
	const perMethodCalls = 50
	var wg sync.WaitGroup
	errCh := make(chan error, perMethodCalls*3)
	for range perMethodCalls {
		wg.Go(func() {
			r, callErr := cli.GetRegion(ctx, []byte("b"))
			if callErr != nil {
				errCh <- callErr
				return
			}
			if r == nil || r.Meta.GetId() != 2 {
				errCh <- fmt.Errorf("unexpected GetRegion result: %+v", r)
			}
		})
		wg.Go(func() {
			r, callErr := cli.GetPrevRegion(ctx, []byte("z"))
			if callErr != nil {
				errCh <- callErr
				return
			}
			if r == nil || r.Meta.GetId() != 2 {
				errCh <- fmt.Errorf("unexpected GetPrevRegion result: %+v", r)
			}
		})
		wg.Go(func() {
			r, callErr := cli.GetRegionByID(ctx, 2)
			if callErr != nil {
				errCh <- callErr
				return
			}
			if r == nil || r.Meta.GetId() != 2 {
				errCh <- fmt.Errorf("unexpected GetRegionByID result: %+v", r)
			}
		})
	}
	wg.Wait()
	close(errCh)
	for callErr := range errCh {
		re.NoError(callErr)
	}

	re.Equal(openAfterDiscovery, srv.queryRegionOpenCount.Load())
	re.Equal(int32(1+perMethodCalls), srv.getRegionCount.Load())
	re.Equal(int32(perMethodCalls), srv.getPrevRegionCount.Load())
	re.Equal(int32(perMethodCalls), srv.getRegionByIDCount.Load())
	re.Equal(metricsBefore, snapshotQueryRegionFailMetrics(re))
}

func TestQueryRegionConcurrentDrainAndBucketsFidelity(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	servers, _ := startMockCompatibilityPDCluster(t, false)
	srv := servers[0]

	cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{srv.url}, SecurityOption{})
	re.NoError(err)
	t.Cleanup(cli.Close)

	const concurrency = 60
	start := time.Now()
	startBarrier := make(chan struct{})
	errCh := make(chan error, concurrency)
	var wg sync.WaitGroup
	for i := range concurrency {
		needBuckets := i%2 == 0
		wg.Go(func() {
			<-startBarrier
			var opts []opt.GetRegionOption
			if needBuckets {
				opts = append(opts, opt.WithBuckets())
			}
			r, callErr := cli.GetRegion(ctx, []byte("k"), opts...)
			if callErr != nil {
				errCh <- callErr
				return
			}
			if r == nil || r.Meta.GetId() != 2 {
				errCh <- fmt.Errorf("unexpected region: %+v", r)
				return
			}
			if needBuckets && r.Buckets.GetVersion() != 7 {
				errCh <- fmt.Errorf("expected buckets version 7, got %+v", r.Buckets)
				return
			}
			if !needBuckets && r.Buckets != nil {
				errCh <- fmt.Errorf("expected nil buckets, got %+v", r.Buckets)
			}
		})
	}
	close(startBarrier)
	wg.Wait()
	elapsed := time.Since(start)
	close(errCh)
	for callErr := range errCh {
		re.NoError(callErr)
	}
	re.Less(elapsed, 1500*time.Millisecond)
}

func TestQueryRegionMixedVersionFollowers(t *testing.T) {
	t.Run("new leader and new follower evict old follower", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		servers, _ := startMockCompatibilityPDCluster(t, true, true, false)
		leader, newFollower, oldFollower := servers[0], servers[1], servers[2]

		cli, err := NewClientWithContext(
			ctx,
			caller.TestComponent,
			[]string{leader.url, newFollower.url, oldFollower.url},
			SecurityOption{},
			opt.WithEnableFollowerHandle(true),
		)
		re.NoError(err)
		t.Cleanup(cli.Close)

		re.Eventually(func() bool {
			return leader.queryRegionActive.Load() == 1 &&
				newFollower.queryRegionActive.Load() == 1 &&
				oldFollower.queryRegionOpenCount.Load() >= 1
		}, 2*time.Second, 10*time.Millisecond)

		totalUnary := func() int32 {
			return leader.getRegionCount.Load() + newFollower.getRegionCount.Load() + oldFollower.getRegionCount.Load()
		}

		// Drive follower-eligible lookups until oldFollower is picked once, evicted, and falls back to unary.
		deadline := time.Now().Add(2 * time.Second)
		for totalUnary() < 1 {
			re.True(time.Now().Before(deadline), "timed out waiting for oldFollower fallback")
			r, callErr := cli.GetRegion(ctx, []byte("b"), opt.WithAllowFollowerHandle())
			re.NoError(callErr)
			re.Equal(uint64(2), r.Meta.GetId())
			if totalUnary() < 1 {
				time.Sleep(time.Millisecond)
			}
		}

		unaryAfterEvict := totalUnary()
		oldOpenAfterEvict := oldFollower.queryRegionOpenCount.Load()
		framesBefore := leader.queryRegionFrameCount.Load() + newFollower.queryRegionFrameCount.Load()

		for range 60 {
			r, callErr := cli.GetRegion(ctx, []byte("b"), opt.WithAllowFollowerHandle())
			re.NoError(callErr)
			re.Equal(uint64(2), r.Meta.GetId())
		}
		re.Equal(unaryAfterEvict, totalUnary())
		re.Equal(oldOpenAfterEvict, oldFollower.queryRegionOpenCount.Load())
		re.Greater(leader.queryRegionFrameCount.Load()+newFollower.queryRegionFrameCount.Load(), framesBefore)
	})

	t.Run("old leader closes idle streams on upgraded follower", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		servers, _ := startMockCompatibilityPDCluster(t, false, true)
		oldLeader, newFollower := servers[0], servers[1]

		cli, err := NewClientWithContext(
			ctx,
			caller.TestComponent,
			[]string{oldLeader.url, newFollower.url},
			SecurityOption{},
			opt.WithEnableFollowerHandle(true),
		)
		re.NoError(err)
		t.Cleanup(cli.Close)

		// Wait until both streams are opened before triggering leader discovery so
		// the test proves an already-open follower stream is actively closed.
		re.Eventually(func() bool {
			return newFollower.queryRegionActive.Load() == 1 && oldLeader.queryRegionOpenCount.Load() >= 1
		}, 2*time.Second, 10*time.Millisecond)

		// Leader-only call discovers oldLeader does not support QueryRegion and releases all streams.
		r, err := cli.GetRegion(ctx, []byte("b"))
		re.NoError(err)
		re.Equal(uint64(2), r.Meta.GetId())

		re.Eventually(func() bool {
			return oldLeader.queryRegionActive.Load() == 0 && newFollower.queryRegionActive.Load() == 0
		}, 2*time.Second, 10*time.Millisecond)

		openAfterFallback := oldLeader.queryRegionOpenCount.Load() + newFollower.queryRegionOpenCount.Load()
		for i := range 40 {
			var opts []opt.GetRegionOption
			if i%2 == 0 {
				opts = append(opts, opt.WithAllowFollowerHandle())
			}
			res, callErr := cli.GetRegion(ctx, []byte("b"), opts...)
			re.NoError(callErr)
			re.Equal(uint64(2), res.Meta.GetId())
		}
		re.Equal(openAfterFallback, oldLeader.queryRegionOpenCount.Load()+newFollower.queryRegionOpenCount.Load())
		re.Equal(int32(0), newFollower.queryRegionActive.Load())
	})
}

func TestQueryRegionLeaderSwitchRecoveryAndRollback(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	servers, setLeader := startMockCompatibilityPDCluster(t, false, true)
	oldPD, newPD := servers[0], servers[1]

	cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{oldPD.url, newPD.url}, SecurityOption{})
	re.NoError(err)
	t.Cleanup(cli.Close)

	// 1. Degrade on oldPD leader.
	r, err := cli.GetRegion(ctx, []byte("b"))
	re.NoError(err)
	re.Equal(uint64(2), r.Meta.GetId())
	re.Equal(int32(1), oldPD.getRegionCount.Load())

	// 2. Switch leader oldPD -> newPD: immediately resumes QueryRegion without waiting 60s ticker.
	setLeader(1)
	re.NoError(cli.GetServiceDiscovery().CheckMemberChanged())
	re.Eventually(func() bool {
		res, callErr := cli.GetRegion(ctx, []byte("b"))
		return callErr == nil && res.Meta.GetId() == 2 && newPD.queryRegionFrameCount.Load() >= 1
	}, 2*time.Second, 10*time.Millisecond)

	// 3. Deterministic in-flight batch barrier on newPD during rollback newPD -> oldPD.
	metricsBeforeRollback := snapshotQueryRegionFailMetrics(re)
	enteredRecv := make(chan struct{})
	var enteredOnce sync.Once
	hook := func(stream pdpb.PD_QueryRegionServer, _ *pdpb.QueryRegionRequest) error {
		enteredOnce.Do(func() { close(enteredRecv) })
		<-stream.Context().Done()
		return stream.Context().Err()
	}
	newPD.onQueryRegionRecv.Store(&hook)

	inFlightDone := make(chan error, 1)
	go func() {
		res, callErr := cli.GetRegion(ctx, []byte("b"))
		if callErr != nil {
			inFlightDone <- callErr
			return
		}
		if res == nil || res.Meta.GetId() != 2 {
			inFlightDone <- fmt.Errorf("unexpected fallback region: %+v", res)
			return
		}
		inFlightDone <- nil
	}()

	select {
	case <-enteredRecv:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for in-flight batch to enter newPD QueryRegion")
	}

	setLeader(0)
	re.NoError(cli.GetServiceDiscovery().CheckMemberChanged())

	re.Eventually(func() bool {
		return newPD.queryRegionActive.Load() == 0
	}, 2*time.Second, 10*time.Millisecond)

	select {
	case callErr := <-inFlightDone:
		re.NoError(callErr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for interrupted in-flight request to fall back to unary")
	}

	r, err = cli.GetRegion(ctx, []byte("b"))
	re.NoError(err)
	re.Equal(uint64(2), r.Meta.GetId())
	re.Equal(metricsBeforeRollback, snapshotQueryRegionFailMetrics(re))

	// 4. Switching back oldPD -> newPD must immediately resume stream routing (newPD was never blacklisted).
	newPD.onQueryRegionRecv.Store(nil)
	framesBeforeReSwitch := newPD.queryRegionFrameCount.Load()
	setLeader(1)
	re.NoError(cli.GetServiceDiscovery().CheckMemberChanged())
	re.Eventually(func() bool {
		res, callErr := cli.GetRegion(ctx, []byte("b"))
		return callErr == nil && res.Meta.GetId() == 2 && newPD.queryRegionFrameCount.Load() > framesBeforeReSwitch
	}, 2*time.Second, 10*time.Millisecond)
}

func TestQueryRegionInPlaceUpgradeRecovery(t *testing.T) {
	re := require.New(t)
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/router/fastUpdateConnectionInterval", "return(true)"))
	t.Cleanup(func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/router/fastUpdateConnectionInterval"))
	})

	ctx := t.Context()

	servers, _ := startMockCompatibilityPDCluster(t, false)
	srv := servers[0]

	cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{srv.url}, SecurityOption{})
	re.NoError(err)
	t.Cleanup(cli.Close)

	// 1. Degrade to unary while server is on legacy version.
	r, err := cli.GetRegion(ctx, []byte("b"))
	re.NoError(err)
	re.Equal(uint64(2), r.Meta.GetId())
	re.Equal(int32(1), srv.getRegionCount.Load())

	// 2a. Simulate half-started upgrade window: QueryRegion handler exists, while GetMembers
	// still returns ErrNotStarted (codes.Unavailable). GetMembers must gate first so pre-#11811
	// servers never receive a QueryRegion frame while s.cluster is nil.
	srv.serverNotStarted.Store(true)
	srv.queryRegionSupported.Store(true)
	membersBeforeHalfStarted := srv.getMembersCount.Load()
	openBeforeHalfStarted := srv.queryRegionOpenCount.Load()
	re.Eventually(func() bool {
		return srv.getMembersCount.Load() >= membersBeforeHalfStarted+2
	}, time.Second, 10*time.Millisecond)
	re.Equal(openBeforeHalfStarted, srv.queryRegionOpenCount.Load())

	r, err = cli.GetRegion(ctx, []byte("b"))
	re.NoError(err)
	re.Equal(uint64(2), r.Meta.GetId())
	re.Equal(int32(0), srv.queryRegionFrameCount.Load())

	// 2b. Simulate GetMembers succeeding while QueryRegion frames still return NOT_BOOTSTRAPPED
	// or REGION_NOT_FOUND header errors. Install the first header error before opening GetMembers
	// so no concurrent probe can observe an error-free response and clear the unsupported mark.
	headerErrors := []*pdpb.Error{
		{Type: pdpb.ErrorType_NOT_BOOTSTRAPPED, Message: "cluster not bootstrapped"},
		{Type: pdpb.ErrorType_REGION_NOT_FOUND, Message: "region syncer not running"},
	}
	srv.queryRegionHeaderErr.Store(headerErrors[0])
	srv.serverNotStarted.Store(false)
	for _, headerErr := range headerErrors {
		srv.queryRegionHeaderErr.Store(headerErr)
		probeFramesBefore := srv.queryRegionProbeFrameCount.Load()
		re.Eventually(func() bool {
			return srv.queryRegionProbeFrameCount.Load() >= probeFramesBefore+2
		}, time.Second, 10*time.Millisecond)

		r, err = cli.GetRegion(ctx, []byte("b"))
		re.NoError(err)
		re.Equal(uint64(2), r.Meta.GetId())
		re.Equal(int32(0), srv.queryRegionFrameCount.Load())
	}

	// 3. Complete server readiness: probe sees error-free QueryRegion frame response, clears
	// unsupported state, and resumes stream routing.
	srv.queryRegionHeaderErr.Store(nil)
	re.Eventually(func() bool {
		res, callErr := cli.GetRegion(ctx, []byte("b"))
		return callErr == nil && res.Meta.GetId() == 2 && srv.queryRegionFrameCount.Load() >= 1
	}, 2*time.Second, 10*time.Millisecond)
}

func TestGetRegionAppliesOptionsOnceAcrossAllPaths(t *testing.T) {
	makeStatefulBucketsOpt := func(calls *atomic.Int32) opt.GetRegionOption {
		return func(op *opt.GetRegionOp) {
			if calls.Add(1) == 1 {
				op.NeedBuckets = true
			}
		}
	}

	t.Run("supported stream path", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		servers, _ := startMockCompatibilityPDCluster(t, true)
		cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{servers[0].url}, SecurityOption{})
		re.NoError(err)
		t.Cleanup(cli.Close)

		srv := servers[0]
		for _, call := range []func(opt.GetRegionOption) (*router.Region, error){
			func(o opt.GetRegionOption) (*router.Region, error) { return cli.GetRegion(ctx, []byte("b"), o) },
			func(o opt.GetRegionOption) (*router.Region, error) { return cli.GetPrevRegion(ctx, []byte("m"), o) },
			func(o opt.GetRegionOption) (*router.Region, error) { return cli.GetRegionByID(ctx, 2, o) },
		} {
			framesBefore := srv.queryRegionFrameCount.Load()
			var calls atomic.Int32
			r, callErr := call(makeStatefulBucketsOpt(&calls))
			re.NoError(callErr)
			re.Equal(int32(1), calls.Load())
			re.NotNil(r.Buckets)
			re.Equal(uint64(7), r.Buckets.GetVersion())
			re.Equal(framesBefore+1, srv.queryRegionFrameCount.Load())
		}
		re.Zero(srv.getRegionCount.Load())
		re.Zero(srv.getPrevRegionCount.Load())
		re.Zero(srv.getRegionByIDCount.Load())
	})

	t.Run("first-discovery unimplemented fallback and known-unsupported fast path", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			call       func(Client, context.Context, opt.GetRegionOption) (*router.Region, error)
			unaryCount func(*mockCompatibilityPDServer) int32
		}{
			{
				name: "GetRegion",
				call: func(c Client, ctx context.Context, o opt.GetRegionOption) (*router.Region, error) {
					return c.GetRegion(ctx, []byte("b"), o)
				},
				unaryCount: func(s *mockCompatibilityPDServer) int32 { return s.getRegionCount.Load() },
			},
			{
				name: "GetPrevRegion",
				call: func(c Client, ctx context.Context, o opt.GetRegionOption) (*router.Region, error) {
					return c.GetPrevRegion(ctx, []byte("m"), o)
				},
				unaryCount: func(s *mockCompatibilityPDServer) int32 { return s.getPrevRegionCount.Load() },
			},
			{
				name: "GetRegionByID",
				call: func(c Client, ctx context.Context, o opt.GetRegionOption) (*router.Region, error) {
					return c.GetRegionByID(ctx, 2, o)
				},
				unaryCount: func(s *mockCompatibilityPDServer) int32 { return s.getRegionByIDCount.Load() },
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				re := require.New(t)
				ctx := t.Context()
				servers, _ := startMockCompatibilityPDCluster(t, false)
				srv := servers[0]
				cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{srv.url}, SecurityOption{})
				re.NoError(err)
				t.Cleanup(cli.Close)
				// Wait for the initial daemon stream open to settle before measuring discovery vs fast path.
				re.Eventually(func() bool {
					return srv.queryRegionOpenCount.Load() >= 1
				}, 2*time.Second, 10*time.Millisecond)

				// 1. First-discovery Unimplemented stream -> unary fallback.
				var discoveryCalls atomic.Int32
				r, err := tc.call(cli, ctx, makeStatefulBucketsOpt(&discoveryCalls))
				re.NoError(err)
				re.Equal(int32(1), discoveryCalls.Load())
				re.NotNil(r.Buckets)
				re.Equal(uint64(7), r.Buckets.GetVersion())
				re.Positive(srv.queryRegionOpenCount.Load())
				re.Equal(int32(1), tc.unaryCount(srv))
				// Block background recovery probes at GetMembers so a slow CI stall cannot
				// inflate queryRegionOpenCount during the fast-path assertion below.
				srv.serverNotStarted.Store(true)
				openAfterDiscovery := srv.queryRegionOpenCount.Load()

				// 2. Known-unsupported fast path -> unary fallback without opening a new stream.
				var fastPathCalls atomic.Int32
				r, err = tc.call(cli, ctx, makeStatefulBucketsOpt(&fastPathCalls))
				re.NoError(err)
				re.Equal(int32(1), fastPathCalls.Load())
				re.NotNil(r.Buckets)
				re.Equal(uint64(7), r.Buckets.GetVersion())
				re.Equal(openAfterDiscovery, srv.queryRegionOpenCount.Load())
				re.Equal(int32(2), tc.unaryCount(srv))
			})
		}
	})
}

func TestQueryRegionRollbackNotStalledByHangingUnsupportedProbe(t *testing.T) {
	for _, tc := range []struct {
		name               string
		targetSupported    bool
		markTargetOldFirst bool
		expectTargetStream bool
	}{
		{
			name:               "rollback to known-unsupported old PD",
			targetSupported:    false,
			markTargetOldFirst: true,
			expectTargetStream: false,
		},
		{
			name:               "supported failover to upgraded leader B",
			targetSupported:    true,
			markTargetOldFirst: false,
			expectTargetStream: true,
		},
		{
			name:               "first-time rollback to untried legacy PD",
			targetSupported:    false,
			markTargetOldFirst: false,
			expectTargetStream: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/router/fastUpdateConnectionInterval", "return(true)"))
			t.Cleanup(func() {
				re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/router/fastUpdateConnectionInterval"))
			})
			ctx := t.Context()

			servers, setLeader := startMockCompatibilityPDCluster(t, false, tc.targetSupported, true)
			blackholedOldPD, targetPD, upgradedPD := servers[0], servers[1], servers[2]

			cli, err := NewClientWithContext(
				ctx,
				caller.TestComponent,
				[]string{blackholedOldPD.url, targetPD.url, upgradedPD.url},
				SecurityOption{},
			)
			re.NoError(err)
			t.Cleanup(cli.Close)

			// 1. Mark blackholedOldPD (and optionally targetPD) unsupported.
			r, err := cli.GetRegion(ctx, []byte("b"))
			re.NoError(err)
			re.Equal(uint64(2), r.Meta.GetId())

			if tc.markTargetOldFirst {
				setLeader(1)
				re.NoError(cli.GetServiceDiscovery().CheckMemberChanged())
				r, err = cli.GetRegion(ctx, []byte("b"))
				re.NoError(err)
				re.Equal(uint64(2), r.Meta.GetId())
			}

			// 2. Switch to upgradedPD so stream routing is active.
			setLeader(2)
			re.NoError(cli.GetServiceDiscovery().CheckMemberChanged())
			re.Eventually(func() bool {
				res, callErr := cli.GetRegion(ctx, []byte("b"))
				return callErr == nil && res.Meta.GetId() == 2 && upgradedPD.queryRegionFrameCount.Load() >= 1
			}, 2*time.Second, 10*time.Millisecond)

			// 3. Block blackholedOldPD's QueryRegion probe and wait until a live probe is
			// actively wedged inside connectionDaemon before starting the tight caller deadline.
			probeEntered := make(chan struct{})
			probeRelease := make(chan struct{})
			var probeEnteredOnce sync.Once
			var probeReleaseOnce sync.Once
			releaseProbe := func() { probeReleaseOnce.Do(func() { close(probeRelease) }) }
			t.Cleanup(releaseProbe)
			hangFn := func(streamCtx context.Context) error {
				probeEnteredOnce.Do(func() { close(probeEntered) })
				select {
				case <-probeRelease:
				case <-streamCtx.Done():
					return streamCtx.Err()
				}
				return status.Error(codes.Unimplemented, "unknown method QueryRegion for service pdpb.PD")
			}
			blackholedOldPD.onQueryRegionOpen.Store(&hangFn)
			select {
			case <-probeEntered:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for probe to block on blackholedOldPD")
			}

			// 4. Park an in-flight batch on upgradedPD with a tight caller deadline (< 3s probe timeout).
			enteredRecv := make(chan struct{})
			var enteredOnce sync.Once
			recvHook := func(stream pdpb.PD_QueryRegionServer, _ *pdpb.QueryRegionRequest) error {
				enteredOnce.Do(func() { close(enteredRecv) })
				<-stream.Context().Done()
				return stream.Context().Err()
			}
			upgradedPD.onQueryRegionRecv.Store(&recvHook)

			inFlightDone := make(chan error, 1)
			go func() {
				callCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
				defer cancel()
				res, callErr := cli.GetRegion(callCtx, []byte("b"))
				if callErr != nil {
					inFlightDone <- callErr
					return
				}
				if res == nil || res.Meta.GetId() != 2 {
					inFlightDone <- fmt.Errorf("unexpected region: %+v", res)
					return
				}
				inFlightDone <- nil
			}()

			select {
			case <-enteredRecv:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for in-flight batch on upgradedPD")
			}

			// 5. Switch leadership to targetPD while the probe to blackholedOldPD is still
			// blocked: leader-change handling must not wait behind the hanging probe, so the
			// in-flight lookup completes before its 500ms deadline expires.
			setLeader(1)
			re.NoError(cli.GetServiceDiscovery().CheckMemberChanged())

			select {
			case callErr := <-inFlightDone:
				re.NoError(callErr)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for leader-change recovery")
			}
			if tc.expectTargetStream {
				re.Positive(targetPD.queryRegionFrameCount.Load())
			} else {
				re.Positive(targetPD.getRegionCount.Load())
			}
			releaseProbe()
		})
	}
}

func TestQueryRegionFollowerWithoutRegionSyncerRecoversOnLeaderPromotion(t *testing.T) {
	re := require.New(t)
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/router/fastUpdateConnectionInterval", "return(true)"))
	t.Cleanup(func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/router/fastUpdateConnectionInterval"))
	})

	ctx := t.Context()
	servers, setLeader := startMockCompatibilityPDCluster(t, false, true)
	formerLeader, activeLeader := servers[0], servers[1]

	cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{formerLeader.url, activeLeader.url}, SecurityOption{})
	re.NoError(err)
	t.Cleanup(cli.Close)

	// 1. Degrade on formerLeader.
	r, err := cli.GetRegion(ctx, []byte("b"))
	re.NoError(err)
	re.Equal(uint64(2), r.Meta.GetId())

	// 2. Switch to upgraded activeLeader.
	setLeader(1)
	re.NoError(cli.GetServiceDiscovery().CheckMemberChanged())
	re.Eventually(func() bool {
		res, callErr := cli.GetRegion(ctx, []byte("b"))
		return callErr == nil && res.Meta.GetId() == 2 && activeLeader.queryRegionFrameCount.Load() >= 1
	}, 2*time.Second, 10*time.Millisecond)

	// 3. Upgrade formerLeader while it is a follower with use-region-storage=false
	// (RegionSyncer not running -> QueryRegion returns REGION_NOT_FOUND). Install the header
	// error before enabling QueryRegion so no concurrent probe can clear the unsupported mark.
	formerLeader.queryRegionHeaderErr.Store(&pdpb.Error{
		Type:    pdpb.ErrorType_REGION_NOT_FOUND,
		Message: "region syncer not running",
	})
	formerLeader.queryRegionSupported.Store(true)
	probeFramesBefore := formerLeader.queryRegionProbeFrameCount.Load()
	re.Eventually(func() bool {
		return formerLeader.queryRegionProbeFrameCount.Load() >= probeFramesBefore+2
	}, time.Second, 10*time.Millisecond)

	// Active leader stream continues unaffected.
	framesBefore := activeLeader.queryRegionFrameCount.Load()
	r, err = cli.GetRegion(ctx, []byte("b"))
	re.NoError(err)
	re.Equal(uint64(2), r.Meta.GetId())
	re.Greater(activeLeader.queryRegionFrameCount.Load(), framesBefore)

	// 4. Promote formerLeader: as leader, RaftCluster serves QueryRegion without error.
	// updateConnectionCh probes leaderURL first, clears the mark, and resumes stream routing.
	formerLeader.queryRegionHeaderErr.Store(nil)
	setLeader(0)
	re.NoError(cli.GetServiceDiscovery().CheckMemberChanged())
	re.Eventually(func() bool {
		res, callErr := cli.GetRegion(ctx, []byte("b"))
		return callErr == nil && res.Meta.GetId() == 2 && formerLeader.queryRegionFrameCount.Load() >= 1
	}, 2*time.Second, 10*time.Millisecond)
}

func TestQueryRegionFormerLeaderFollowerProbeAndSwitchBack(t *testing.T) {
	re := require.New(t)
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/router/fastUpdateConnectionInterval", "return(true)"))
	t.Cleanup(func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/router/fastUpdateConnectionInterval"))
	})

	ctx := t.Context()

	// Default EnableFollowerHandle is false: formerLeader starts on an older PD version,
	// newLeader is already upgraded.
	servers, setLeader := startMockCompatibilityPDCluster(t, false, true)
	formerLeader, newLeader := servers[0], servers[1]

	cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{formerLeader.url, newLeader.url}, SecurityOption{})
	re.NoError(err)
	t.Cleanup(cli.Close)

	// 1. Degrade on formerLeader so its URL is recorded in unsupportedPDURLs.
	r, err := cli.GetRegion(ctx, []byte("b"))
	re.NoError(err)
	re.Equal(uint64(2), r.Meta.GetId())
	re.Equal(int32(1), formerLeader.getRegionCount.Load())

	// 2. Rolling upgrade step: transfer leadership to upgraded newLeader.
	setLeader(1)
	re.NoError(cli.GetServiceDiscovery().CheckMemberChanged())
	re.Eventually(func() bool {
		res, callErr := cli.GetRegion(ctx, []byte("b"))
		return callErr == nil && res.Meta.GetId() == 2 && newLeader.queryRegionFrameCount.Load() >= 1
	}, 2*time.Second, 10*time.Millisecond)

	// 3. Upgrade formerLeader in-place while it is a follower (with EnableFollowerHandle=false).
	// Background probing must clear its stale unsupported mark without opening a persistent
	// follower stream.
	formerLeader.queryRegionSupported.Store(true)
	re.Eventually(func() bool {
		return formerLeader.queryRegionEOFCount.Load() == 1
	}, 2*time.Second, 10*time.Millisecond)
	time.Sleep(150 * time.Millisecond)
	re.Equal(int32(1), formerLeader.queryRegionEOFCount.Load())
	re.Zero(formerLeader.queryRegionActive.Load())
	re.Equal(int32(1), newLeader.queryRegionActive.Load())

	// 4. Switch leadership back to formerLeader: stream routing must resume without any
	// transient unary fallback or failure metrics.
	unaryGetBefore := formerLeader.getRegionCount.Load()
	unaryPrevBefore := formerLeader.getPrevRegionCount.Load()
	unaryIDBefore := formerLeader.getRegionByIDCount.Load()
	metricsBefore := snapshotQueryRegionFailMetrics(re)

	setLeader(0)
	re.NoError(cli.GetServiceDiscovery().CheckMemberChanged())

	r, err = cli.GetRegion(ctx, []byte("b"))
	re.NoError(err)
	re.Equal(uint64(2), r.Meta.GetId())
	r, err = cli.GetPrevRegion(ctx, []byte("m"))
	re.NoError(err)
	re.Equal(uint64(2), r.Meta.GetId())
	r, err = cli.GetRegionByID(ctx, 2)
	re.NoError(err)
	re.Equal(uint64(2), r.Meta.GetId())

	re.Equal(unaryGetBefore, formerLeader.getRegionCount.Load())
	re.Equal(unaryPrevBefore, formerLeader.getPrevRegionCount.Load())
	re.Equal(unaryIDBefore, formerLeader.getRegionByIDCount.Load())
	re.Positive(formerLeader.queryRegionFrameCount.Load())
	re.Equal(metricsBefore, snapshotQueryRegionFailMetrics(re))
}

func TestQueryRegionLeaderTopologyEvictionRetriesOnNewLeader(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		enableFollowerHandle bool
		removeOldLeader      bool
		startOnFollowerMiss  bool
	}{
		{
			name:                 "follower handle enabled and old leader removed",
			enableFollowerHandle: true,
			removeOldLeader:      true,
		},
		{
			name:                 "follower miss retried on removed old leader recovers on new leader",
			enableFollowerHandle: true,
			removeOldLeader:      true,
			startOnFollowerMiss:  true,
		},
		{
			name:                 "follower handle disabled and old leader demoted",
			enableFollowerHandle: false,
			removeOldLeader:      false,
		},
		{
			name:                 "follower handle disabled and old leader removed",
			enableFollowerHandle: false,
			removeOldLeader:      true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()

			servers, _ := startMockCompatibilityPDCluster(t, true, true, true)
			oldLeader, newLeader, follower := servers[0], servers[1], servers[2]

			var clientOpts []opt.ClientOption
			if tc.enableFollowerHandle {
				clientOpts = append(clientOpts, opt.WithEnableFollowerHandle(true))
			}
			cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{oldLeader.url}, SecurityOption{}, clientOpts...)
			re.NoError(err)
			t.Cleanup(cli.Close)

			var lookupOpts []opt.GetRegionOption
			if tc.startOnFollowerMiss {
				re.Eventually(func() bool {
					return follower.queryRegionActive.Load() > 0
				}, 2*time.Second, 5*time.Millisecond)
				onMiss := func(stream pdpb.PD_QueryRegionServer, _ *pdpb.QueryRegionRequest) error {
					return stream.Send(&pdpb.QueryRegionResponse{Header: follower.responseHeader()})
				}
				follower.onQueryRegionRecv.Store(&onMiss)
				const forceFollower = "github.com/tikv/pd/client/clients/router/forceUseFollower"
				re.NoError(failpoint.Enable(forceFollower, fmt.Sprintf("return(%q)", follower.url)))
				t.Cleanup(func() { re.NoError(failpoint.Disable(forceFollower)) })
				lookupOpts = append(lookupOpts, opt.WithAllowFollowerHandle())
			}

			entered := make(chan struct{})
			var enteredOnce sync.Once
			hook := func(stream pdpb.PD_QueryRegionServer, _ *pdpb.QueryRegionRequest) error {
				enteredOnce.Do(func() { close(entered) })
				<-stream.Context().Done()
				return stream.Context().Err()
			}
			oldLeader.onQueryRegionRecv.Store(&hook)

			type callResult struct {
				region *router.Region
				err    error
			}
			resultCh := make(chan callResult, 1)
			go func() {
				r, callErr := cli.GetRegion(ctx, []byte("b"), lookupOpts...)
				resultCh <- callResult{region: r, err: callErr}
			}()

			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for in-flight lookup to reach old leader")
			}
			if tc.startOnFollowerMiss {
				re.Equal(int32(1), follower.queryRegionFrameCount.Load())
			}

			// Promote newLeader and optionally remove oldLeader from cluster membership
			// while the lookup is still in flight on oldLeader.
			nextMembers := []*pdpb.Member{oldLeader.member, newLeader.member, follower.member}
			if tc.removeOldLeader {
				nextMembers = []*pdpb.Member{newLeader.member, follower.member}
			}
			for _, srv := range servers {
				srv.mu.Lock()
				srv.leader = newLeader.member
				srv.members = nextMembers
				srv.mu.Unlock()
			}
			re.NoError(cli.GetServiceDiscovery().CheckMemberChanged())
			re.Equal(newLeader.url, cli.GetLeaderURL())

			select {
			case res := <-resultCh:
				re.NoError(res.err)
				re.NotNil(res.region)
				re.Equal(uint64(2), res.region.Meta.GetId())
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for topology-evicted lookup to retry on new leader")
			}
			re.Positive(newLeader.queryRegionFrameCount.Load())

			// Fresh lookup continues streaming on the new leader.
			framesBefore := newLeader.queryRegionFrameCount.Load()
			region, err := cli.GetRegion(ctx, []byte("b"))
			re.NoError(err)
			re.Equal(uint64(2), region.Meta.GetId())
			re.Greater(newLeader.queryRegionFrameCount.Load(), framesBefore)
		})
	}
}

func TestQueryRegionFirstTimeRollbackToUntriedOldLeader(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	// Cluster starts on upgraded newPD while legacy oldPD has never been marked unsupported.
	servers, setLeader := startMockCompatibilityPDCluster(t, true, false)
	newPD, oldPD := servers[0], servers[1]

	cli, err := NewClientWithContext(ctx, caller.TestComponent, []string{newPD.url, oldPD.url}, SecurityOption{})
	re.NoError(err)
	t.Cleanup(cli.Close)

	r, err := cli.GetRegion(ctx, []byte("b"))
	re.NoError(err)
	re.Equal(uint64(2), r.Meta.GetId())
	re.Positive(newPD.queryRegionFrameCount.Load())

	entered := make(chan struct{})
	var enteredOnce sync.Once
	hook := func(stream pdpb.PD_QueryRegionServer, _ *pdpb.QueryRegionRequest) error {
		enteredOnce.Do(func() { close(entered) })
		<-stream.Context().Done()
		return stream.Context().Err()
	}
	newPD.onQueryRegionRecv.Store(&hook)

	inFlightDone := make(chan error, 1)
	go func() {
		res, callErr := cli.GetRegion(ctx, []byte("b"))
		if callErr != nil {
			inFlightDone <- callErr
			return
		}
		if res == nil || res.Meta.GetId() != 2 {
			inFlightDone <- fmt.Errorf("unexpected region: %+v", res)
			return
		}
		inFlightDone <- nil
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for in-flight batch on newPD")
	}

	// Roll back leadership to untried oldPD: topology eviction of newPD retries once
	// on oldPD, discovers Unimplemented, and transparently falls back to unary RPC.
	setLeader(1)
	re.NoError(cli.GetServiceDiscovery().CheckMemberChanged())

	select {
	case callErr := <-inFlightDone:
		re.NoError(callErr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first-time rollback unary fallback")
	}
	re.Positive(oldPD.getRegionCount.Load())
}
