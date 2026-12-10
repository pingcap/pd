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

package tso

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/opt"
	sd "github.com/tikv/pd/client/servicediscovery"
)

type publicationStreamBuilder func(context.Context, context.CancelFunc, time.Duration) (*tsoStream, error)

func (f publicationStreamBuilder) build(ctx context.Context, cancel context.CancelFunc, timeout time.Duration) (*tsoStream, error) {
	return f(ctx, cancel, timeout)
}

type publicationStreamBuilderFactory func(*grpc.ClientConn) tsoStreamBuilder

func (f publicationStreamBuilderFactory) makeBuilder(cc *grpc.ClientConn) tsoStreamBuilder {
	return f(cc)
}

type publicationServiceDiscovery struct {
	sd.ServiceDiscovery
	connections map[string]*grpc.ClientConn
	leader      func() string
}

func (s *publicationServiceDiscovery) GetOrCreateGRPCConn(url string) (*grpc.ClientConn, error) {
	return s.connections[url], nil
}

func (s *publicationServiceDiscovery) GetServiceURLs() []string { return []string{s.leader()} }
func (s *publicationServiceDiscovery) GetServingURL() string    { return s.leader() }
func (*publicationServiceDiscovery) GetBackupURLs() []string    { return []string{"backup"} }

func TestTSOStreamPublicationAfterLeaderChange(t *testing.T) {
	for _, path := range []string{"direct", "forwarding", "recovery", "proxy"} {
		transitions := []string{"new-leader", "same-url-new-generation"}
		switch path {
		case "direct":
			transitions = append(transitions, "unchanged-leader")
		case "recovery":
			transitions = append(transitions, "before-new-stream")
		}
		for _, transition := range transitions {
			t.Run(path+"/"+transition, func(t *testing.T) {
				re := require.New(t)
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()

				listener, err := net.Listen("tcp", "127.0.0.1:0")
				re.NoError(err)
				server := grpc.NewServer()
				healthServer := health.NewServer()
				healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
				healthpb.RegisterHealthServer(server, healthServer)
				serverDone := make(chan error, 1)
				go func() { serverDone <- server.Serve(listener) }()
				t.Cleanup(func() {
					server.Stop()
					if err := <-serverDone; err != nil {
						re.ErrorIs(err, grpc.ErrServerStopped)
					}
				})

				discovery := &publicationServiceDiscovery{
					ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
					connections:      make(map[string]*grpc.ClientConn),
				}
				endpoints := make(map[*grpc.ClientConn]string)
				for _, url := range []string{"old", "new", "backup"} {
					cc, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
					re.NoError(err)
					discovery.connections[url] = cc
					endpoints[cc] = url
					t.Cleanup(func() { re.NoError(cc.Close()) })
				}

				type builtStream struct {
					ctx    context.Context
					stream *tsoStream
				}
				var streamsMu sync.Mutex
				var streams []builtStream
				blocked := make(chan builtStream, 1)
				releaseBuild := make(chan struct{})
				release := sync.OnceFunc(func() { close(releaseBuild) })
				var buildBlocked, failDirect atomic.Bool
				failDirect.Store(path == "forwarding")
				blockedURL := "old"
				if path == "forwarding" {
					blockedURL = "backup"
				}
				factory := publicationStreamBuilderFactory(func(cc *grpc.ClientConn) tsoStreamBuilder {
					url := endpoints[cc]
					return publicationStreamBuilder(func(ctx context.Context, _ context.CancelFunc, _ time.Duration) (*tsoStream, error) {
						if url == "old" && failDirect.Load() {
							return nil, status.Error(codes.Unavailable, "direct connection unavailable")
						}
						stream := newTSOStream(ctx, url, newMockTSOStreamImpl(ctx, resultModeGenerated))
						built := builtStream{ctx: ctx, stream: stream}
						streamsMu.Lock()
						streams = append(streams, built)
						streamsMu.Unlock()
						if url == blockedURL && buildBlocked.CompareAndSwap(false, true) {
							// Return a successful old build only after the new route is usable.
							blocked <- built
							<-releaseBuild
						}
						return stream, nil
					})
				})
				option := opt.NewOption()
				option.EnableForwarding = path == "forwarding"
				cli := NewClient(ctx, option, discovery, factory)
				// Drive recovery explicitly so only the controlled attempts can publish.
				cli.dispatcher.Store(&tsoDispatcher{})
				discovery.leader = cli.getLeaderURL
				re.NoError(cli.updateTSOLeaderURL("old"))
				leaderSwitched := cli.leaderSwitched()
				var forwardStream *tsoStream
				var forwardCancel context.CancelFunc
				forwardResult := make(chan error, 1)
				if path == "recovery" {
					forwardCtx, cancelForward := context.WithCancel(ctx)
					forwardCancel = cancelForward
					forwardStream = newTSOStream(forwardCtx, "backup", newMockTSOStreamImpl(forwardCtx, resultModeManual))
					streams = append(streams, builtStream{ctx: forwardCtx, stream: forwardStream})
					re.True(cli.conCtxMgr.CleanAllAndStore(forwardCtx, forwardCancel, "backup", forwardStream))
					re.NoError(forwardStream.processRequests(0, 0, 0, 1, time.Now(), func(_ tsoRequestResult, _ uint32, err error) {
						forwardResult <- err
					}))
				}

				done := make(chan struct{})
				var connectErr error
				t.Cleanup(func() {
					release()
					cancel()
					<-done
					cli.wg.Wait()
					cli.conCtxMgr.ReleaseAll()
					for _, built := range streams {
						built.stream.WaitForClosed()
					}
				})
				go func() {
					defer close(done)
					switch path {
					case "recovery":
						cli.wg.Add(1)
						cli.checkLeader(ctx, forwardStream, forwardCancel, leaderSwitched, "old", "backup", "old")
					case "proxy":
						connectErr = cli.tryConnectToTSOWithProxy(ctx)
					default:
						connectErr = cli.tryConnectToTSO(ctx)
					}
				}()
				var old builtStream
				select {
				case old = <-blocked:
				case <-ctx.Done():
					t.Fatal("old stream build did not reach the publication barrier")
				}
				failDirect.Store(false)
				if transition != "unchanged-leader" {
					re.NoError(cli.updateTSOLeaderURL("new"))
				}
				if transition != "before-new-stream" {
					re.NoError(cli.tryConnectToTSO(ctx))
				}
				freshURL := cli.getLeaderURL()
				fresh := cli.conCtxMgr.GetConnectionCtx(freshURL)
				if transition != "before-new-stream" {
					re.NotNil(fresh)
					re.NoError(fresh.Ctx.Err())
				}
				if transition == "same-url-new-generation" {
					re.NoError(cli.updateTSOLeaderURL("old"))
				}
				release()
				select {
				case <-done:
				case <-ctx.Done():
					t.Fatal("obsolete recovery attempt did not finish")
				}
				re.NoError(connectErr)
				if path == "recovery" {
					select {
					case err := <-forwardResult:
						re.ErrorIs(err, errs.ErrClientTSOStreamClosed)
					case <-ctx.Done():
						t.Fatal("forwarded request did not finish after recovery")
					}
				}
				re.ErrorIs(old.ctx.Err(), context.Canceled, "obsolete builds must release their streams")
				if transition != "same-url-new-generation" && transition != "before-new-stream" {
					re.Same(fresh, cli.conCtxMgr.GetConnectionCtx(freshURL))
					re.NoError(fresh.Ctx.Err(), "old recovery must preserve the usable route")
				}

				// Finish recovery for the latest generation and allocate a timestamp through it.
				re.NoError(cli.tryConnectToTSO(ctx))
				active := cli.conCtxMgr.GetConnectionCtx(cli.getLeaderURL())
				re.NotNil(active)
				re.NotSame(old.stream, active.Stream)
				re.Equal(1, cli.conCtxMgr.Size())
				result := make(chan tsoRequestResult, 1)
				errors := make(chan error, 1)
				re.NoError(active.Stream.processRequests(0, 0, 0, 1, time.Now(), func(ts tsoRequestResult, _ uint32, err error) {
					result <- ts
					errors <- err
				}))
				select {
				case ts := <-result:
					re.Positive(ts.physical)
					re.NoError(<-errors)
				case <-ctx.Done():
					t.Fatal("current leader stream did not allocate a timestamp")
				}
			})
		}
	}
}

func TestCheckLeaderCancellation(t *testing.T) {
	for _, transition := range []string{"new-leader", "same-url-new-generation", "caller-canceled"} {
		t.Run(transition, func(t *testing.T) {
			re := require.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			discovery := &publicationServiceDiscovery{ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil)}
			cli := NewClient(ctx, opt.NewOption(), discovery, nil)
			cli.dispatcher.Store(&tsoDispatcher{})
			re.NoError(cli.updateTSOLeaderURL("old"))
			leaderSwitched := cli.leaderSwitched()
			forwardCtx, forwardCancel := context.WithCancel(ctx)
			stream := newTSOStream(forwardCtx, "backup", newMockTSOStreamImpl(forwardCtx, resultModeManual))
			t.Cleanup(func() {
				cancel()
				cli.wg.Wait()
				cli.conCtxMgr.ReleaseAll()
				stream.WaitForClosed()
			})
			re.True(cli.conCtxMgr.CleanAllAndStore(forwardCtx, forwardCancel, "backup", stream))
			result := make(chan error, 1)
			re.NoError(stream.processRequests(0, 0, 0, 1, time.Now(), func(_ tsoRequestResult, _ uint32, err error) {
				result <- err
			}))
			if transition == "caller-canceled" {
				cancel()
			} else {
				re.NoError(cli.updateTSOLeaderURL("new"))
				if transition == "same-url-new-generation" {
					re.NoError(cli.updateTSOLeaderURL("old"))
				}
			}
			// Start recovery after the transition, before any replacement stream is published.
			cli.wg.Add(1)
			go cli.checkLeader(ctx, stream, forwardCancel, leaderSwitched, "old", "backup", "old")
			select {
			case err := <-result:
				if transition == "caller-canceled" {
					re.ErrorIs(err, context.Canceled)
				} else {
					re.ErrorIs(err, errs.ErrClientTSOStreamClosed)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("forwarded request did not finish")
			}
		})
	}
}
