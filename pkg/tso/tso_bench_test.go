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
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap/zapcore"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/storage/endpoint"
)

type realLeaseLikeElection struct {
	mockElection
	expireTime atomic.Value
}

func newRealLeaseLikeElection() *realLeaseLikeElection {
	e := &realLeaseLikeElection{}
	e.expireTime.Store(time.Now().Add(time.Hour))
	return e
}

func (e *realLeaseLikeElection) IsServing() bool {
	return !time.Now().After(e.expireTime.Load().(time.Time))
}

func newBenchTimestampOracle() *timestampOracle {
	now := time.Now()
	oracle := &timestampOracle{
		keyspaceGroupID:        0,
		member:                 &mockElection{},
		saveInterval:           time.Hour,
		updatePhysicalInterval: 50 * time.Millisecond,
		maxResetTSGap:          func() time.Duration { return time.Hour },
		tsoMux:                 &tsoObject{physical: now, logical: 0},
		metrics:                newTSOMetrics("bench"),
	}
	oracle.lastSavedTime.Store(now.Add(time.Hour))
	return oracle
}

func BenchmarkTimestampOracleGetTS_Serial(b *testing.B) {
	log.SetLevel(zapcore.FatalLevel)
	oracle := newBenchTimestampOracle()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := oracle.getTS(ctx, 1); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTimestampOracleGetTS_Parallel(b *testing.B) {
	log.SetLevel(zapcore.FatalLevel)
	oracle := newBenchTimestampOracle()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := oracle.getTS(ctx, 1); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkTimestampOracleGetTS_HighCountParallel(b *testing.B) {
	log.SetLevel(zapcore.FatalLevel)
	oracle := newBenchTimestampOracle()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := oracle.getTS(ctx, 1000); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func newBenchKGM() *KeyspaceGroupManager {
	ctx, cancel := context.WithCancel(context.Background())
	kgm := &KeyspaceGroupManager{
		ctx:     ctx,
		cancel:  cancel,
		metrics: newKeyspaceGroupMetrics(),
	}
	kgm.initialize()
	oracle := newBenchTimestampOracle()
	alloc := &Allocator{
		ctx:             ctx,
		cancel:          cancel,
		keyspaceGroupID: 0,
		member:          &mockElection{},
		timestampOracle: oracle,
	}
	kg := &endpoint.KeyspaceGroup{
		ID:        0,
		Keyspaces: []uint32{0, 1, 2, 3},
		KeyspaceLookupTable: map[uint32]struct{}{
			0: {},
			1: {},
			2: {},
			3: {},
		},
	}
	kgm.allocators[0] = alloc
	kgm.kgs[0] = kg
	kgm.keyspaceLookupTable[0] = 0
	kgm.keyspaceLookupTable[1] = 0
	kgm.keyspaceLookupTable[2] = 0
	kgm.keyspaceLookupTable[3] = 0
	kgm.requestedGroups[0] = struct{}{}
	kgm.refreshFastEntryLocked(0)
	return kgm
}

func BenchmarkKGMHandleTSORequest_Serial(b *testing.B) {
	log.SetLevel(zapcore.FatalLevel)
	kgm := newBenchKGM()
	defer kgm.cancel()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, _, err := kgm.HandleTSORequest(ctx, 1, 0, 1); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkKGMHandleTSORequest_Parallel(b *testing.B) {
	log.SetLevel(zapcore.FatalLevel)
	kgm := newBenchKGM()
	defer kgm.cancel()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, _, err := kgm.HandleTSORequest(ctx, 1, 0, 1); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkKGMHandleTSORequest_MultiGroupParallel(b *testing.B) {
	log.SetLevel(zapcore.FatalLevel)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	kgm := &KeyspaceGroupManager{
		ctx:     ctx,
		cancel:  cancel,
		metrics: newKeyspaceGroupMetrics(),
	}
	kgm.initialize()
	const numGroups = 32
	for gid := range uint32(numGroups) {
		oracle := newBenchTimestampOracle()
		oracle.keyspaceGroupID = gid
		alloc := &Allocator{
			ctx:             ctx,
			cancel:          cancel,
			keyspaceGroupID: gid,
			member:          &mockElection{},
			timestampOracle: oracle,
		}
		kg := &endpoint.KeyspaceGroup{
			ID:        gid,
			Keyspaces: []uint32{gid},
			KeyspaceLookupTable: map[uint32]struct{}{
				gid: {},
			},
		}
		kgm.allocators[gid] = alloc
		kgm.kgs[gid] = kg
		kgm.keyspaceLookupTable[gid] = gid
		kgm.requestedGroups[gid] = struct{}{}
		kgm.refreshFastEntryLocked(gid)
	}

	var workerSeq atomic.Uint32
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		gid := workerSeq.Add(1) % numGroups
		for pb.Next() {
			if _, _, err := kgm.HandleTSORequest(ctx, gid, gid, 1); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkTimestampOracleGetTS_RealLeaseParallel(b *testing.B) {
	log.SetLevel(zapcore.FatalLevel)
	oracle := newBenchTimestampOracle()
	oracle.member = newRealLeaseLikeElection()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := oracle.getTS(ctx, 1); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
