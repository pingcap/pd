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

	"github.com/pingcap/errors"

	"github.com/tikv/pd/client/clients/tso"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/pkg/retry"
	sd "github.com/tikv/pd/client/servicediscovery"
)

const maxAsyncTSORetries = 15

// tsoRetryFuture keeps the first dispatch eager and reissues failed requests only in Wait.
type tsoRetryFuture struct {
	first  tso.TSFuture
	client *innerClient
	ctx    context.Context
}

// Wait returns a timestamp, reissuing the request after a retryable failure.
func (f *tsoRetryFuture) Wait() (physical, logical int64, err error) {
	physical, logical, err = f.first.Wait()
	if err == nil || !isTSOLeaderOrStreamError(err) {
		return physical, logical, err
	}
	return retryAsyncTSO(f.ctx, err, f.client.redispatchTSORequest)
}

func isTSOLeaderOrStreamError(err error) bool {
	return errs.IsLeaderChange(err) || errs.ErrClientTSOStreamClosed.Equal(err)
}

// retryAsyncTSO retries after the first failed completion. A skipped or retryable
// dispatch counts as a round and preserves the previous completion error.
func retryAsyncTSO(
	ctx context.Context,
	lastErr error,
	dispatch func(context.Context) (tso.TSFuture, bool),
) (physical int64, logical int64, err error) {
	backoff := retry.InitialBackoffer(sd.UpdateMemberBackOffBaseTime, sd.UpdateMemberMaxBackoffTime, 0)
	attempts := 0 // includes the initial completion
	backoff.SetRetryableChecker(func(err error) bool {
		return attempts < 1+maxAsyncTSORetries && isTSOLeaderOrStreamError(err)
	}, true)
	err = backoff.Exec(ctx, func() error {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		attempts++
		if attempts == 1 {
			// Exec runs its first callback immediately. Feed it the first failure
			// so it waits before dispatching the first retry.
			return lastErr
		}
		future, dispatchRetryable := dispatch(ctx)
		if future == nil {
			return lastErr
		}
		var waitErr error
		physical, logical, waitErr = future.Wait()
		if waitErr == nil {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		if dispatchRetryable {
			return lastErr
		}
		lastErr = waitErr
		return waitErr
	})
	return
}
