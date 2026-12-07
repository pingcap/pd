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
	"sync"
	"testing"
	"time"

	"go.uber.org/zap/zapcore"

	"github.com/pingcap/log"

	"github.com/tikv/pd/client/opt"
)

func BenchmarkTSODispatcher_Parallel(b *testing.B) {
	log.SetLevel(zapcore.FatalLevel)
	ctx := context.Background()
	reqPool := &sync.Pool{
		New: func() any {
			return &Request{
				done: make(chan error, 1),
			}
		},
	}
	dispatcher := newTSODispatcher(ctx, newMockTSOServiceProvider(opt.NewOption(), nil))
	var wg sync.WaitGroup
	wg.Add(1)
	go dispatcher.handleDispatcher(&wg)
	defer func() {
		dispatcher.close()
		wg.Wait()
	}()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			req := reqPool.Get().(*Request)
			req.clientCtx = ctx
			req.requestCtx = ctx
			req.physical = 0
			req.logical = 0
			req.start = time.Now()
			req.pool = reqPool
			dispatcher.push(req)
			if _, _, err := req.Wait(); err != nil {
				b.Errorf("unexpected error from tsoReq: %+v", err)
				return
			}
		}
	})
	b.StopTimer()
}
