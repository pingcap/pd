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
	goerrors "errors"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/log"

	"github.com/tikv/pd/client/clients/tso"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/metrics"
	sd "github.com/tikv/pd/client/servicediscovery"
)

const maxAsyncTSORetries = 15

var errTSOClientModeMismatch = goerrors.New("tso client does not match the service mode")

// tsoRetryFuture keeps the first dispatch eager and reissues failed requests only in Wait.
type tsoRetryFuture struct {
	first  tso.TSFuture
	client *innerClient
	ctx    context.Context
}

// Wait returns a timestamp, reissuing the request after a retryable failure.
func (f *tsoRetryFuture) Wait() (physical, logical int64, err error) {
	physical, logical, err = f.first.Wait()
	if err == nil || !isRetryableAsyncTSOError(err) {
		return physical, logical, err
	}
	return retryAsyncTSO(f.ctx, err, f.client.redispatchTSORequest)
}

func isRetryableAsyncTSOError(err error) bool {
	return errs.IsLeaderChange(err) || errs.ErrClientTSOStreamClosed.Equal(err) || goerrors.Is(err, errTSOClientModeMismatch)
}

// retryTSO continues after the first failure. nextDelay can stop the loop before
// waiting; if it permits a final wait at the retry limit, no request is sent.
func retryTSO(
	ctx context.Context, firstErr error, maxRetries int,
	nextDelay func(int, error) (time.Duration, bool),
	attempt func(error) (int64, int64, error),
) (physical, logical int64, retryCount int, canceled bool, err error) {
	err = firstErr
	var timer *time.Timer
	for err != nil {
		interval, wait := nextDelay(retryCount, err)
		if !wait {
			break
		}
		if timer == nil {
			timer = time.NewTimer(interval)
		} else {
			timer.Reset(interval)
		}
		select {
		case <-ctx.Done():
			timer.Stop()
			return 0, 0, retryCount, true, ctx.Err()
		case <-timer.C:
		}
		if retryCount == maxRetries {
			break
		}
		retryCount++
		physical, logical, err = attempt(err)
	}
	return
}

// retryAsyncTSO retries after the first failed completion. An unavailable or
// replaced TSO client uses a round and preserves the previous completion error.
func retryAsyncTSO(
	ctx context.Context,
	firstErr error,
	redispatch func(context.Context, func()) (int64, int64, bool, error),
) (physical, logical int64, err error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, errors.WithStack(err)
	}
	redispatches := 0
	lastDispatchErr := firstErr
	onDispatch := func() {
		redispatches++
		log.Debug("[pd] retry async tso request", zap.Int("retry-count", redispatches), zap.Error(lastDispatchErr))
	}
	delay := sd.UpdateMemberBackOffBaseTime
	nextDelay := func(round int, err error) (time.Duration, bool) {
		if round == maxAsyncTSORetries || !isRetryableAsyncTSOError(err) {
			return 0, false
		}
		interval := delay
		delay = min(delay*2, sd.UpdateMemberMaxBackoffTime)
		return interval, true
	}
	physical, logical, _, canceled, err := retryTSO(ctx, firstErr, maxAsyncTSORetries, nextDelay, func(previousErr error) (int64, int64, error) {
		if err := ctx.Err(); err != nil {
			return 0, 0, errors.WithStack(err)
		}
		physical, logical, tryAgain, waitErr := redispatch(ctx, onDispatch)
		if waitErr == nil && !tryAgain {
			return physical, logical, nil
		}
		if err := ctx.Err(); err != nil {
			return 0, 0, errors.WithStack(err)
		}
		// Keep the last actual error for logging, even when it cannot drive a retry.
		if waitErr != nil {
			lastDispatchErr = waitErr
		}
		if tryAgain {
			waitErr = previousErr
		}
		return 0, 0, waitErr
	})
	if redispatches > 0 {
		metrics.TSORetryCount.Observe(float64(redispatches))
	}
	if canceled {
		err = errors.Trace(err)
	}
	return physical, logical, err
}
