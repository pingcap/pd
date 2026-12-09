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

package pd

import (
	"context"
	"maps"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/test/bufconn"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/client/clients/tso"
	"github.com/tikv/pd/client/metrics"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/circuitbreaker"
	"github.com/tikv/pd/client/pkg/utils/grpcutil"
	resourcegroupmetrics "github.com/tikv/pd/client/resource_group/controller/metrics"
	sd "github.com/tikv/pd/client/servicediscovery"
)

type delayedDialServiceDiscovery struct {
	sd.ServiceDiscovery
	dialStarted  chan struct{}
	resumeDial   chan struct{}
	dialFinished chan struct{}
	dialOnce     sync.Once
	dialErr      error
	clientConns  sync.Map
}

func (*delayedDialServiceDiscovery) ExecAndAddLeaderSwitchedCallback(callback sd.LeaderSwitchedCallbackFunc) {
	_ = callback("http://127.0.0.1:1")
}

func (s *delayedDialServiceDiscovery) GetOrCreateGRPCConn(url string) (*grpc.ClientConn, error) {
	s.dialOnce.Do(func() {
		close(s.dialStarted)
		<-s.resumeDial
		_, s.dialErr = grpcutil.GetOrCreateGRPCConn(context.Background(), &s.clientConns, url, nil)
		close(s.dialFinished)
	})
	if s.dialErr != nil {
		return nil, s.dialErr
	}
	// The update was canceled while dialing, so no TSO stream is needed.
	return nil, context.Canceled
}

func (s *delayedDialServiceDiscovery) Close() {
	s.clientConns.Range(func(_, value any) bool {
		_ = value.(*grpc.ClientConn).Close()
		return true
	})
}

func TestCloseWaitsForTSOConnectionsBeforeClosingDiscovery(t *testing.T) {
	re := require.New(t)
	discovery := &delayedDialServiceDiscovery{
		ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
		dialStarted:      make(chan struct{}),
		resumeDial:       make(chan struct{}),
		dialFinished:     make(chan struct{}),
	}
	resumeDial := sync.OnceFunc(func() { close(discovery.resumeDial) })
	t.Cleanup(discovery.Close)
	t.Cleanup(resumeDial)
	keeper := &serviceModeKeeper{
		tsoSvcDiscovery: discovery,
		tsoClient: tso.NewClient(context.Background(), opt.NewOption(),
			discovery, &tso.MSStreamBuilderFactory{}),
	}
	t.Cleanup(func() {
		resumeDial()
		keeper.close()
	})
	keeper.tsoClient.Setup()
	select {
	case <-discovery.dialStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("TSO connection update did not start")
	}

	closed := make(chan struct{})
	go func() {
		keeper.close()
		close(closed)
	}()
	// Keep the dial in flight until shutdown either completes or waits for it.
	select {
	case <-closed:
	case <-time.After(100 * time.Millisecond):
	}
	resumeDial()
	select {
	case <-discovery.dialFinished:
	case <-time.After(5 * time.Second):
		t.Fatal("TSO connection update did not finish")
	}
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("TSO client did not close")
	}

	re.NoError(discovery.dialErr)
	conn, ok := discovery.clientConns.Load("http://127.0.0.1:1")
	re.True(ok)
	re.Equal(connectivity.Shutdown, conn.(*grpc.ClientConn).GetState(),
		"a connection created during shutdown must be closed")
}

type recoveringTSOServer struct {
	tsopb.UnimplementedTSOServer
	ready     atomic.Bool
	logical   atomic.Int64
	url       string
	findGroup atomic.Pointer[findGroupPause]
}

type findGroupPause struct {
	started chan struct{}
	resume  chan struct{}
}

func (s *recoveringTSOServer) FindGroupByKeyspaceID(ctx context.Context, _ *tsopb.FindGroupByKeyspaceIDRequest) (*tsopb.FindGroupByKeyspaceIDResponse, error) {
	if pause := s.findGroup.Swap(nil); pause != nil {
		close(pause.started)
		select {
		case <-pause.resume:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if !s.ready.Load() {
		return &tsopb.FindGroupByKeyspaceIDResponse{Header: &tsopb.ResponseHeader{
			Error: &tsopb.Error{Message: "TSO temporarily unavailable"},
		}}, nil
	}
	return &tsopb.FindGroupByKeyspaceIDResponse{KeyspaceGroup: &tsopb.KeyspaceGroup{
		Members: []*tsopb.KeyspaceGroupMember{{Address: s.url, IsPrimary: true}},
	}}, nil
}

func (s *recoveringTSOServer) Tso(stream tsopb.TSO_TsoServer) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		if err := stream.Send(&tsopb.TsoResponse{
			Count: req.GetCount(),
			Timestamp: &pdpb.Timestamp{
				Physical: 100,
				Logical:  s.logical.Add(int64(req.GetCount())),
			},
		}); err != nil {
			return err
		}
	}
}

type apiModeMembersServer struct {
	testMembersServer
	tsoURL            string
	serviceMode       atomic.Int32
	minTSUnavailable  atomic.Bool
	logical           atomic.Int64
	tsoStreams        atomic.Int64
	proxiedTSOStarted atomic.Pointer[chan struct{}]
}

func (s *apiModeMembersServer) GetMembers(ctx context.Context, req *pdpb.GetMembersRequest) (*pdpb.GetMembersResponse, error) {
	response, err := s.testMembersServer.GetMembers(ctx, req)
	response.Header.ClusterId = 1
	return response, err
}

func (s *apiModeMembersServer) GetClusterInfo(context.Context, *pdpb.GetClusterInfoRequest) (*pdpb.GetClusterInfoResponse, error) {
	mode := pdpb.ServiceMode(s.serviceMode.Load())
	resp := &pdpb.GetClusterInfoResponse{ServiceModes: []pdpb.ServiceMode{mode}}
	if mode != pdpb.ServiceMode_PD_SVC_MODE {
		resp.TsoUrls = []string{s.tsoURL}
	}
	return resp, nil
}

func (s *apiModeMembersServer) GetMinTS(context.Context, *pdpb.GetMinTSRequest) (*pdpb.GetMinTSResponse, error) {
	if s.minTSUnavailable.Load() {
		return &pdpb.GetMinTSResponse{Header: &pdpb.ResponseHeader{
			Error: &pdpb.Error{Message: "TSO group unavailable"},
		}}, nil
	}
	return &pdpb.GetMinTSResponse{Timestamp: &pdpb.Timestamp{Physical: 90}}, nil
}

func (s *apiModeMembersServer) Tso(stream pdpb.PD_TsoServer) error {
	s.tsoStreams.Add(1)
	physical := int64(100)
	if pdpb.ServiceMode(s.serviceMode.Load()) == pdpb.ServiceMode_API_SVC_MODE {
		physical = 99
	}
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		if physical == 99 {
			if started := s.proxiedTSOStarted.Swap(nil); started != nil {
				close(*started)
				<-stream.Context().Done()
				return stream.Context().Err()
			}
		}
		if err := stream.Send(&pdpb.TsoResponse{
			Count: req.GetCount(),
			Timestamp: &pdpb.Timestamp{
				Physical: physical,
				Logical:  s.logical.Add(int64(req.GetCount())),
			},
		}); err != nil {
			return err
		}
	}
}

func newServiceModeTestClient(t *testing.T, startMode pdpb.ServiceMode, modeLoopFailpoint string, opts ...opt.ClientOption) (Client, *apiModeMembersServer, *recoveringTSOServer) {
	t.Helper()
	modeLoopFailpoint = "github.com/tikv/pd/client/servicediscovery/" + modeLoopFailpoint
	require.NoError(t, failpoint.Enable(modeLoopFailpoint, "return(true)"))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(modeLoopFailpoint)) })

	listener := bufconn.Listen(1 << 20)
	const url = "http://127.0.0.1:1"
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	tsoServer := &recoveringTSOServer{url: url}
	tsopb.RegisterTSOServer(server, tsoServer)
	pdServer := &apiModeMembersServer{tsoURL: url}
	pdServer.serviceMode.Store(int32(startMode))
	pdServer.leader.Store(&pdpb.Member{MemberId: 1, ClientUrls: []string{url}})
	pdpb.RegisterPDServer(server, pdServer)
	go func() { _ = server.Serve(listener) }()

	opts = append(opts, opt.WithMaxErrorRetry(1), opt.WithEnableRouterClient(false),
		opt.WithGRPCDialOptions(grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		})))
	cli, err := NewClientWithContext(t.Context(), "service-mode-test", []string{url}, SecurityOption{}, opts...)
	require.NoError(t, err)
	t.Cleanup(cli.Close)
	return cli, pdServer, tsoServer
}

func TestInitialTSODiscoveryRetriesWhileAPIServiceModePersists(t *testing.T) {
	cli, pdServer, tsoServer := newServiceModeTestClient(t, pdpb.ServiceMode_API_SVC_MODE, "fastUpdateServiceMode")
	_, _, err := cli.GetTS(t.Context())
	require.ErrorContains(t, err, "tso client is nil")
	physical, _, err := cli.GetMinTS(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 90, physical)
	inner := cli.(*client).inner
	rm := inner.getResourceManagerDiscovery()
	require.NotNil(t, rm)
	tsoServer.ready.Store(true)
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		physical, _, err := cli.GetTS(ctx)
		return err == nil && physical == 100
	}, 8*time.Second, 100*time.Millisecond)
	require.Same(t, rm, inner.getResourceManagerDiscovery())

	inner.RLock()
	conn := inner.tsoSvcDiscovery.GetServingEndpointClientConn()
	inner.RUnlock()
	require.NotNil(t, conn)
	pdServer.serviceMode.Store(int32(pdpb.ServiceMode_PD_SVC_MODE))
	require.Eventually(t, func() bool {
		inner.RLock()
		defer inner.RUnlock()
		return inner.serviceMode == pdpb.ServiceMode_PD_SVC_MODE && inner.hasMatchingTSOClientLocked(inner.serviceMode)
	}, 8*time.Second, 100*time.Millisecond)
	require.Nil(t, inner.getResourceManagerDiscovery())
	require.Equal(t, connectivity.Shutdown, conn.GetState())
}

func TestTSOProxyKeepsClientAcrossServiceModes(t *testing.T) {
	cli, pdServer, _ := newServiceModeTestClient(t, pdpb.ServiceMode_API_SVC_MODE, "skipUpdateServiceMode", opt.WithTSOServerProxyOption(true))
	inner := cli.(*client).inner
	proxy, _ := inner.getTSOClient()
	require.NotNil(t, proxy)
	physical, _, err := cli.GetMinTS(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 90, physical)
	require.NotNil(t, inner.getResourceManagerDiscovery())

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	physical, _, err = cli.GetTS(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 99, physical)
	started := make(chan struct{})
	pdServer.proxiedTSOStarted.Store(&started)
	pending := cli.GetTSAsync(ctx)
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("no request reached the API-mode stream")
	}
	pdServer.serviceMode.Store(int32(pdpb.ServiceMode_PD_SVC_MODE))
	inner.setServiceMode(pdpb.ServiceMode_PD_SVC_MODE)
	require.Nil(t, inner.getResourceManagerDiscovery())
	current, _ := inner.getTSOClient()
	require.Same(t, proxy, current)
	physical, _, err = cli.GetTS(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 100, physical)
	physical, _, err = pending.Wait()
	require.NoError(t, err)
	require.EqualValues(t, 100, physical)

	pdServer.serviceMode.Store(int32(pdpb.ServiceMode_API_SVC_MODE))
	inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
	require.NotNil(t, inner.getResourceManagerDiscovery())
	current, _ = inner.getTSOClient()
	require.Same(t, proxy, current)
	require.NoError(t, cli.UpdateOption(opt.EnableTSOFollowerProxy, true))
	require.NoError(t, cli.UpdateOption(opt.EnableTSOFollowerProxy, false))
}

type tsoRetryWaitContext struct {
	context.Context
	onWait func()
}

func (c tsoRetryWaitContext) Done() <-chan struct{} {
	c.onWait()
	return c.Context.Done()
}

func TestGetMinTSDuringPDToAPISwitch(t *testing.T) {
	cli, pdServer, tsoServer := newServiceModeTestClient(t, pdpb.ServiceMode_PD_SVC_MODE, "skipUpdateServiceMode")
	// Plain go test still polls. Keep TSO discoverable while the test drives mode changes.
	pdServer.serviceMode.Store(int32(pdpb.ServiceMode_UNKNOWN_SVC_MODE))
	inner := cli.(*client).inner
	classic, _ := inner.getTSOClient()
	require.NotNil(t, classic)
	physical, _, err := cli.GetMinTS(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 100, physical)
	streams, requests := pdServer.tsoStreams.Load(), pdServer.logical.Load()
	getTS := []func(context.Context) (int64, int64, error){
		cli.GetTS,
		func(ctx context.Context) (int64, int64, error) { return cli.GetTSAsync(ctx).Wait() },
	}

	startSwitch := func() (resume func(), done <-chan struct{}) {
		t.Helper()
		pause := &findGroupPause{started: make(chan struct{}), resume: make(chan struct{})}
		tsoServer.findGroup.Store(pause)
		finished := make(chan struct{})
		go func() {
			defer close(finished)
			inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
		}()
		resume = sync.OnceFunc(func() { close(pause.resume) })
		t.Cleanup(func() {
			resume()
			<-finished
		})
		select {
		case <-pause.started:
		case <-time.After(5 * time.Second):
			t.Fatal("TSO discovery did not start")
		}
		return resume, finished
	}

	resume, done := startSwitch()
	physical, _, err = cli.GetMinTS(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 90, physical)
	for _, get := range getTS {
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
		_, _, err := get(ctx)
		cancel()
		require.ErrorIs(t, err, context.DeadlineExceeded)
	}
	require.Equal(t, requests, pdServer.logical.Load())
	_, _, tryAgain, err := inner.redispatchTSORequest(t.Context(), func() { t.Error("redispatched to the classic TSO client") })
	require.NoError(t, err)
	require.True(t, tryAgain)
	require.ErrorContains(t, cli.UpdateOption(opt.EnableTSOFollowerProxy, true), "only supported when PD provides TSO")
	require.False(t, inner.option.GetEnableTSOFollowerProxy())
	require.NoError(t, cli.UpdateOption(opt.EnableTSOFollowerProxy, false))

	resume()
	<-done
	require.False(t, classic.IsClosed())
	physical, _, err = cli.GetMinTS(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 90, physical)

	pdServer.minTSUnavailable.Store(true)
	_, _, err = cli.GetMinTS(t.Context())
	require.ErrorContains(t, err, "TSO group unavailable")

	inner.setServiceMode(pdpb.ServiceMode_PD_SVC_MODE)
	current, _ := inner.getTSOClient()
	require.Same(t, classic, current)
	physical, _, err = cli.GetMinTS(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 100, physical)
	require.Greater(t, pdServer.tsoStreams.Load(), streams)

	tsoServer.ready.Store(true)
	resume, done = startSwitch()
	inner.setServiceMode(pdpb.ServiceMode_PD_SVC_MODE)
	resume()
	<-done
	current, _ = inner.getTSOClient()
	require.Same(t, classic, current)
	require.Nil(t, inner.getResourceManagerDiscovery())
	physical, _, err = cli.GetMinTS(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 100, physical)
	requests = pdServer.logical.Load()

	resume, done = startSwitch()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	canceledCtx, cancelRequest := context.WithCancel(ctx)
	pending := cli.GetTSAsync(canceledCtx)
	cancelRequest()
	_, _, err = pending.Wait()
	require.ErrorIs(t, err, context.Canceled)

	var calls sync.WaitGroup
	for _, get := range getTS {
		waiting := make(chan struct{})
		onWait := sync.OnceFunc(func() { close(waiting) })
		calls.Go(func() {
			defer onWait()
			physical, _, err := get(tsoRetryWaitContext{ctx, onWait})
			if assert.NoError(t, err) {
				assert.EqualValues(t, 100, physical)
			}
		})
		<-waiting
	}
	resume()
	<-done
	calls.Wait()
	require.EqualValues(t, len(getTS), tsoServer.logical.Load())
	require.Equal(t, requests, pdServer.logical.Load())
}

func TestClientMetricsRegistration(t *testing.T) {
	const env = "PD_TEST_CLIENT_METRICS_REGISTRATION"
	mode := os.Getenv(env)
	if mode == "" {
		// Each case needs a fresh default registry and a fresh sync.Once,
		// regardless of which other client tests have already run.
		executable, err := os.Executable()
		require.NoError(t, err)
		for _, mode := range []string{"default", "labeled", "reserved_le_label_client", "reserved_le_label_resource_group"} {
			t.Run(mode, func(t *testing.T) {
				t.Setenv(env, mode)
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, executable, "-test.run=^TestClientMetricsRegistration$")
				output, err := cmd.CombinedOutput()
				require.NoError(t, err, "%s", output)
			})
		}
		return
	}
	if strings.HasPrefix(mode, "reserved_le_label_") {
		const want = `"le" is not allowed as label name in histograms`
		register := metrics.InitAndRegisterMetrics
		if mode == "reserved_le_label_resource_group" {
			register = resourcegroupmetrics.InitAndRegisterMetrics
		}
		require.PanicsWithValue(t, want, func() {
			register(prometheus.Labels{"le": "1"})
		})
		return
	}

	addr, _, cleanup := startTestRMServer(t, "pd")
	t.Cleanup(cleanup)
	newClient := func() *innerClient {
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		c := newInnerClientForRMRouteTest(t, ctx, addr)
		c.cancel = cancel
		t.Cleanup(c.close)
		c.option = opt.NewOption()
		return c
	}
	c := newClient()
	opt.WithInitMetricsOption(false)(c.option) //nolint:staticcheck // Exercise the legacy opt-out.
	require.NoError(t, c.setup())

	breaker := circuitbreaker.NewCircuitBreaker("registration_test", circuitbreaker.AlwaysClosedSettings)
	record := func() {
		metrics.TSOBatchSize.Observe(1)
		metrics.CmdDurationTSO.Observe(1)
		metrics.OngoingRequestCountGauge.WithLabelValues("s1").Inc()
		resourcegroupmetrics.FailedRequestCounter.WithLabelValues("rg", "rg", "err").Inc()
		resourcegroupmetrics.FailedTokenRequestDuration.Observe(1)
		if err := breaker.Execute(func() (circuitbreaker.Overloading, error) {
			return circuitbreaker.No, nil
		}); err != nil {
			t.Error(err)
		}
	}
	record()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		require.False(t, strings.HasPrefix(family.GetName(), "pd_client_"), family.GetName())
		require.False(t, strings.HasPrefix(family.GetName(), "resource_manager_client_"), family.GetName())
	}

	var wantLabels prometheus.Labels
	if mode == "labeled" {
		wantLabels = prometheus.Labels{"keyspace_name": "ks1"}
	}
	labels := maps.Clone(wantLabels)
	const workers, observations = 4, 100
	var wg sync.WaitGroup
	start := make(chan struct{})
	var setupErr error
	if mode == "labeled" {
		labeledClient := newClient()
		opt.WithMetricsLabels(labels)(labeledClient.option) //nolint:staticcheck // Exercise legacy client registration.
		wg.Go(func() {
			<-start
			setupErr = labeledClient.setup()
		})
	}
	for range workers {
		wg.Go(func() {
			<-start
			for range observations {
				record()
			}
		})
		if mode == "default" {
			wg.Go(func() {
				<-start
				metrics.InitAndRegisterMetrics(labels)
			})
		}
	}
	close(start)
	wg.Wait()
	require.NoError(t, setupErr)
	if mode == "labeled" {
		labels["keyspace_name"] = "mutated"
	}
	metrics.InitAndRegisterMetrics(prometheus.Labels{"keyspace_name": "ignored"})
	record()

	families, err = prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	byName := make(map[string][]*dto.Metric, len(families))
	for _, family := range families {
		byName[family.GetName()] = family.GetMetric()
	}
	findMetric := func(name string, matchName, matchValue string) *dto.Metric {
		t.Helper()
		for _, sample := range byName[name] {
			matches := matchName == ""
			var gotLabels prometheus.Labels
			for _, label := range sample.GetLabel() {
				if label.GetName() == matchName && label.GetValue() == matchValue {
					matches = true
				}
				if label.GetName() == "keyspace_name" {
					gotLabels = prometheus.Labels{"keyspace_name": label.GetValue()}
				}
			}
			if matches {
				require.Equal(t, wantLabels, gotLabels, name)
				return sample
			}
		}
		t.Fatalf("sample not found for %s (%s=%q)", name, matchName, matchValue)
		return nil
	}
	const want = workers*observations + 2
	batch := findMetric("pd_client_request_handle_tso_batch_size", "", "")
	require.EqualValues(t, want, batch.GetHistogram().GetSampleCount())
	command := findMetric("pd_client_cmd_handle_cmds_duration_seconds", "type", "tso")
	require.EqualValues(t, want, command.GetHistogram().GetSampleCount())
	ongoing := findMetric("pd_client_request_ongoing_requests_count", "stream", "s1")
	require.InDelta(t, want, ongoing.GetGauge().GetValue(), 0)
	circuit := findMetric("pd_client_request_circuit_breaker_count", "event", "success")
	require.InDelta(t, want, circuit.GetCounter().GetValue(), 0)
	failed := findMetric("resource_manager_client_request_fail", "resource_group", "rg")
	require.InDelta(t, want, failed.GetCounter().GetValue(), 0)
	token := findMetric("resource_manager_client_token_request_duration", "type", "fail")
	require.EqualValues(t, want, token.GetHistogram().GetSampleCount())
}
