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
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/client/clients/tso"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/opt"
	sd "github.com/tikv/pd/client/servicediscovery"
)

func TestAsyncTSORetryBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		firstErr := status.Error(codes.Unknown, "not leader")
		lastErr := status.Error(codes.Unknown, "not primary")
		var intervals []time.Duration
		lastAttempt := time.Now()
		_, _, err := retryAsyncTSO(ctx, firstErr, func(requestCtx context.Context) (int64, int64, bool, error) {
			require.Equal(t, ctx, requestCtx)
			now := time.Now()
			intervals = append(intervals, now.Sub(lastAttempt))
			lastAttempt = now
			return 0, 0, false, lastErr
		})
		require.ErrorIs(t, err, lastErr)
		require.Len(t, intervals, 15)
		require.Equal(t, []time.Duration{20 * time.Millisecond, 40 * time.Millisecond, 80 * time.Millisecond}, intervals[:3])
		for _, interval := range intervals[3:] {
			require.Equal(t, 100*time.Millisecond, interval)
		}
		require.Equal(t, lastAttempt, time.Now(), "do not wait after the last retry")
	})
}

func TestAsyncTSORetryStopsOnOtherErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, wantErr := range []error{
			status.Error(codes.Unknown, "unrelated server error"),
			status.Error(codes.FailedPrecondition, errs.MismatchCalleeIDErr),
			status.Error(codes.DeadlineExceeded, "upstream timed out"),
			status.Error(codes.Canceled, "upstream canceled"),
		} {
			rounds := 0
			_, _, err := retryAsyncTSO(t.Context(), wantErr, func(context.Context) (int64, int64, bool, error) {
				rounds++
				return 0, 0, false, wantErr
			})
			require.ErrorIs(t, err, wantErr)
			require.Zero(t, rounds)

			_, _, err = retryAsyncTSO(t.Context(), errs.ErrClientTSOStreamClosed, func(context.Context) (int64, int64, bool, error) {
				rounds++
				return 0, 0, false, wantErr
			})
			require.ErrorIs(t, err, wantErr)
			require.Equal(t, 1, rounds)
		}
	})
}

func TestAsyncTSORetryCancellation(t *testing.T) {
	t.Run("canceled during backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			go func() {
				time.Sleep(10 * time.Millisecond)
				cancel()
			}()
			_, _, err := retryAsyncTSO(ctx, errs.ErrClientTSOStreamClosed, func(context.Context) (int64, int64, bool, error) {
				t.Fatal("dispatched a retry after cancellation")
				return 0, 0, false, nil
			})
			require.ErrorIs(t, err, context.Canceled)
		})
	})

	t.Run("deadline during mode switch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
			defer cancel()
			c := &innerClient{ctx: t.Context()}
			c.Lock()
			defer c.Unlock()
			_, _, err := retryAsyncTSO(ctx, errs.ErrClientTSOStreamClosed, c.redispatchTSORequest)
			require.ErrorIs(t, err, context.DeadlineExceeded)
		})
	})
}

type tsoRetryTestDiscovery struct {
	sd.ServiceDiscovery
	conn *grpc.ClientConn
}

func (d *tsoRetryTestDiscovery) ExecAndAddLeaderSwitchedCallback(cb sd.LeaderSwitchedCallbackFunc) {
	_ = cb(d.conn.Target())
}

func (d *tsoRetryTestDiscovery) GetOrCreateGRPCConn(string) (*grpc.ClientConn, error) {
	return d.conn, nil
}

type tsoRetryTestServer struct {
	pdpb.UnimplementedPDServer
	firstErr       error
	received       chan struct{}
	blockAfterFail bool
	requests       atomic.Int32
}

func (s *tsoRetryTestServer) Tso(stream pdpb.PD_TsoServer) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		if s.requests.Add(1) == 1 && s.received != nil {
			close(s.received)
			return s.firstErr
		}
		if s.blockAfterFail {
			<-stream.Context().Done()
			return stream.Context().Err()
		}
		if err := stream.Send(&pdpb.TsoResponse{
			Count:     req.GetCount(),
			Timestamp: &pdpb.Timestamp{Physical: 100, Logical: int64(req.GetCount())},
		}); err != nil {
			return err
		}
	}
}

func newTSORetryTestClient(t *testing.T, ctx context.Context, server *tsoRetryTestServer) (*tso.Cli, func()) {
	t.Helper()
	grpcServer := grpc.NewServer()
	pdpb.RegisterPDServer(grpcServer, server)
	listener := bufconn.Listen(1024 * 1024)
	t.Cleanup(grpcServer.Stop)
	go func() { _ = grpcServer.Serve(listener) }()

	conn, err := grpc.NewClient("passthrough:///tso",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	discovery := &tsoRetryTestDiscovery{ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil), conn: conn}
	cli := tso.NewClient(ctx, opt.NewOption(), discovery, &tso.PDStreamBuilderFactory{})
	cli.Setup()
	closeClient := sync.OnceFunc(cli.Close)
	t.Cleanup(closeClient)
	return cli, closeClient
}

func TestGetTSAsyncRetriesFailedStream(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"not-leader", status.Error(codes.Unknown, "not leader")},
		{"stream-closed", nil}, // gRPC reports an EOF, which tsoStream normalizes to ErrClientTSOStreamClosed.
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := &tsoRetryTestServer{firstErr: tc.err, received: make(chan struct{})}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cli, _ := newTSORetryTestClient(t, ctx, server)
			inner := &innerClient{ctx: ctx}
			inner.tsoClient = cli
			c := &client{inner: inner}

			future := c.GetTSAsync(ctx)
			select {
			case <-server.received:
			case <-ctx.Done():
				t.Fatal("the first request was not sent before Wait")
			}
			physical, logical, err := future.Wait()
			require.NoError(t, err)
			require.Equal(t, int64(100), physical)
			require.Equal(t, int64(1), logical)
			require.Equal(t, int32(2), server.requests.Load())
		})
	}
}

func TestGetTSAsyncRetriesReplacedClient(t *testing.T) {
	for _, tc := range []struct {
		name         string
		hook         string
		cancelCaller bool
		closePD      bool
	}{
		{name: "before-dispatch", hook: "beforeRedispatchTSORequest"},
		{name: "after-enqueue", hook: "afterDispatchTSORequest"},
		{name: "caller-canceled", hook: "afterDispatchTSORequest", cancelCaller: true},
		{name: "pd-client-closed", hook: "afterDispatchTSORequest", closePD: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clientCtx, cancelClient := context.WithCancel(t.Context())
			defer cancelClient()
			requestCtx, cancelRequest := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancelRequest()
			oldServer := &tsoRetryTestServer{
				firstErr:       status.Error(codes.Unknown, "not leader"),
				received:       make(chan struct{}),
				blockAfterFail: true,
			}
			newServer := &tsoRetryTestServer{}
			oldClient, closeOldClient := newTSORetryTestClient(t, clientCtx, oldServer)
			newClient, _ := newTSORetryTestClient(t, clientCtx, newServer)
			inner := &innerClient{ctx: clientCtx}
			inner.tsoClient = oldClient
			c := &client{inner: inner}

			// Enable the hook after the first dispatch so it only interrupts a retry.
			future := c.GetTSAsync(requestCtx)
			hook := "github.com/tikv/pd/client/" + tc.hook
			replaced := false
			require.NoError(t, failpoint.EnableCall(hook, func(ctx context.Context) {
				if replaced || ctx != requestCtx {
					return
				}
				replaced = true
				if tc.cancelCaller {
					cancelRequest()
				}
				if tc.closePD {
					cancelClient()
				}
				inner.Lock()
				inner.tsoClient = newClient
				closeOldClient()
				inner.Unlock()
			}))
			t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })

			physical, logical, err := future.Wait()
			require.True(t, replaced, "the client must be replaced during a retry")
			if tc.cancelCaller || tc.closePD {
				require.ErrorIs(t, err, context.Canceled)
				require.Zero(t, newServer.requests.Load())
			} else {
				require.NoError(t, err)
				require.Equal(t, int64(100), physical)
				require.Equal(t, int64(1), logical)
				require.Equal(t, int32(1), newServer.requests.Load())
			}
		})
	}
}
