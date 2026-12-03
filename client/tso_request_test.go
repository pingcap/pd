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
	"io"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tikv/pd/client/errs"
)

var tsoHandoffErr = status.Error(codes.Unknown, "generate timestamp failed: requested pd is not leader of cluster")

// Drive completions at the dispatcher queue so tests need no server election or timing assumptions.
func newTSOReissueTestClient(t *testing.T, dc string) (*client, func() chan *tsoRequest) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := &client{ctx: ctx, cancel: cancel}
	install := func() chan *tsoRequest {
		tso := newTSOClient(ctx, newOption(), &pdServiceDiscovery{}, nil)
		ch := make(chan *tsoRequest, 1)
		tso.tsoDispatcher.Store(dc, &tsoDispatcher{ctx: tso.ctx, tsoRequestCh: ch})
		c.Lock()
		c.tsoClient = tso
		c.Unlock()
		return ch
	}
	return c, install
}

func takeTSOReissueRequest(t *testing.T, ch <-chan *tsoRequest) *tsoRequest {
	t.Helper()
	select {
	case req := <-ch:
		return req
	case <-time.After(3 * time.Second):
		t.Fatal("no TSO request dispatched")
		return nil
	}
}

type tsoReissueResult struct {
	physical, logical int64
	err               error
}

func waitTSOReissueFuture(f TSFuture) <-chan tsoReissueResult {
	result := make(chan tsoReissueResult, 1)
	go func() {
		physical, logical, err := f.Wait()
		result <- tsoReissueResult{physical, logical, err}
	}()
	return result
}

func takeTSOReissueResult(t *testing.T, ch <-chan tsoReissueResult) tsoReissueResult {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(3 * time.Second):
		t.Fatal("TSO future did not complete")
		return tsoReissueResult{}
	}
}

func TestAsyncTSOReissueAfterHandoff(t *testing.T) {
	for _, dc := range []string{globalDCLocation, "local-dc"} {
		t.Run(dc, func(t *testing.T) {
			c, install := newTSOReissueTestClient(t, dc)
			firstQueue := install()
			type contextKey struct{}
			ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), contextKey{}, "caller"), time.Minute)
			defer cancel()
			var future TSFuture
			if dc == globalDCLocation {
				future = c.GetTSAsync(ctx)
			} else {
				future = c.GetLocalTSAsync(ctx, dc)
			}
			first := takeTSOReissueRequest(t, firstQueue) // submitted before Wait
			secondQueue := install()                      // only a fresh dispatch can see the new TSO client
			handoffErr := tsoHandoffErr
			if dc != globalDCLocation {
				handoffErr = status.Error(codes.Unknown, "requested tso node is not primary")
			}
			first.tryDone(errors.WithStack(handoffErr))
			result := waitTSOReissueFuture(future)
			second := takeTSOReissueRequest(t, secondQueue)
			require.NotSame(t, first, second)
			require.Equal(t, dc, second.dcLocation)
			require.Equal(t, "caller", second.requestCtx.Value(contextKey{}))
			callerDeadline, _ := ctx.Deadline()
			retryDeadline, ok := second.requestCtx.Deadline()
			require.True(t, ok && !retryDeadline.After(callerDeadline))
			second.physical, second.logical = 123, 45
			second.tryDone(nil)
			require.Equal(t, tsoReissueResult{physical: 123, logical: 45}, takeTSOReissueResult(t, result))
			require.Empty(t, firstQueue)
			require.Empty(t, secondQueue)
		})
	}
}

func TestAsyncTSOReissuePermanentErrors(t *testing.T) {
	for name, want := range map[string]error{
		"unknown":       status.Error(codes.Unknown, "unrelated server error"),
		"timeout":       status.Error(codes.DeadlineExceeded, "request timed out"),
		"eof":           io.EOF,
		"closed stream": errs.ErrClientTSOStreamClosed,
	} {
		t.Run(name, func(t *testing.T) {
			c, install := newTSOReissueTestClient(t, globalDCLocation)
			queue := install()
			future := c.GetTSAsync(context.Background())
			takeTSOReissueRequest(t, queue).tryDone(want)
			result := takeTSOReissueResult(t, waitTSOReissueFuture(future))
			require.ErrorIs(t, result.err, want)
			require.Empty(t, queue)
		})
	}
}

func TestAsyncTSOReissueStopsOnLaterPermanentError(t *testing.T) {
	c, install := newTSOReissueTestClient(t, globalDCLocation)
	queue := install()
	future := c.GetTSAsync(context.Background())
	takeTSOReissueRequest(t, queue).tryDone(tsoHandoffErr)
	result := waitTSOReissueFuture(future)
	want := status.Error(codes.Unknown, "unrelated server error")
	takeTSOReissueRequest(t, queue).tryDone(want)
	require.ErrorIs(t, takeTSOReissueResult(t, result).err, want)
	require.Empty(t, queue)
}

func TestAsyncTSOReissueBudget(t *testing.T) {
	for _, fullQueue := range []bool{false, true} {
		name := "in-flight"
		if fullQueue {
			name = "blocked-enqueue"
		}
		t.Run(name, func(t *testing.T) {
			c, install := newTSOReissueTestClient(t, globalDCLocation)
			queue := install()
			future := c.GetTSAsync(context.Background())
			first := takeTSOReissueRequest(t, queue)
			if fullQueue {
				queue <- nil // No consumer until Wait has returned.
			}
			first.tryDone(tsoHandoffErr)
			result := waitTSOReissueFuture(future)
			if !fullQueue {
				// Leave the retry outstanding so the private timeout must end Wait.
				takeTSOReissueRequest(t, queue)
			}
			require.ErrorIs(t, takeTSOReissueResult(t, result).err, tsoHandoffErr)
			if fullQueue {
				require.Nil(t, takeTSOReissueRequest(t, queue))
			}
			require.Empty(t, queue)
		})
	}
}

func TestAsyncTSOReissueModeSwitchDoesNotBlockCancellation(t *testing.T) {
	c, install := newTSOReissueTestClient(t, globalDCLocation)
	queue := install()
	ctx, cancel := context.WithTimeout(context.Background(), 5*tsoReissueDelay)
	defer cancel()
	future := c.GetTSAsync(ctx)
	first := takeTSOReissueRequest(t, queue)
	c.Lock() // Simulate discovery holding the service mode lock during reissue.
	defer c.Unlock()
	first.tryDone(tsoHandoffErr)
	require.ErrorIs(t, takeTSOReissueResult(t, waitTSOReissueFuture(future)).err, context.DeadlineExceeded)
	require.Empty(t, queue)
}

func TestAsyncTSOReissueCancellation(t *testing.T) {
	for _, stopClient := range []bool{false, true} {
		name := "caller"
		if stopClient {
			name = "client"
		}
		t.Run(name, func(t *testing.T) {
			c, install := newTSOReissueTestClient(t, globalDCLocation)
			queue := install()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			future := c.GetTSAsync(ctx)
			takeTSOReissueRequest(t, queue).tryDone(tsoHandoffErr)
			result := waitTSOReissueFuture(future)
			retry := takeTSOReissueRequest(t, queue)
			if stopClient {
				c.cancel()
			} else {
				cancel()
			}
			require.ErrorIs(t, takeTSOReissueResult(t, result).err, context.Canceled)
			retry.tryDone(tsoHandoffErr) // a late completion must not cause a reissue
			require.Empty(t, queue)
		})
	}
}
