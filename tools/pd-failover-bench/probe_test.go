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

package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRecoveryWindow(t *testing.T) {
	re := require.New(t)
	p := newProbe()
	at := func(ms int) time.Time { return p.origin.Add(time.Duration(ms) * time.Millisecond) }
	p.samples = []sample{
		{start: at(0), end: at(20)}, // In-flight before the leader observation.
		{start: at(21), end: at(22)},
		{start: at(23), end: at(24), Error: "unavailable"},
		{start: at(25), end: at(26)},
		{start: at(35), end: at(36)},
	}
	first, err := p.healthySince(at(10), 10*time.Millisecond)
	re.NoError(err)
	re.Equal(at(26), first) // The error resets the recovery window.
	first, err = p.healthySince(at(10), 11*time.Millisecond)
	re.NoError(err)
	re.True(first.IsZero())
	p.fatal = errors.New("timestamp went backwards")
	_, err = p.healthySince(at(10), time.Millisecond)
	re.ErrorIs(err, p.fatal)
}

func TestSummarizeInterruptedRequests(t *testing.T) {
	re := require.New(t)
	p := newProbe()
	at := func(ms int) time.Time { return p.origin.Add(time.Duration(ms) * time.Millisecond) }
	p.samples = []sample{
		{start: at(0), end: at(1), LatencyMS: 1},
		{start: at(5), end: at(35), LatencyMS: 30, Error: "deadline exceeded"},
		{start: at(36), end: at(40), LatencyMS: 4},
		{start: at(41), end: at(80), LatencyMS: 39, Error: "deadline exceeded"},
		{start: at(81), end: at(90), LatencyMS: 9, Error: "cancelled", Cancelled: true},
	}
	result := roundResult{}
	p.summarize(&result, at(10))
	re.Equal(3, result.Requests)
	re.Equal(2, result.Errors)
	re.InDelta(39, result.MaxLatencyMS, 0.001)
	re.InDelta(50, result.MaxSuccessGapMS, 0.001) // An unfinished outage remains visible.
}

type scriptedTSOClient struct {
	values [][2]int64
	next   int
}

func (c *scriptedTSOClient) GetTS(context.Context) (physical, logical int64, err error) {
	value := c.values[c.next]
	c.next++
	return value[0], value[1], nil
}

func TestProbeRejectsNonIncreasingTSO(t *testing.T) {
	for _, value := range [][2]int64{{99, 10}, {100, 0}, {100, 1}} {
		t.Run("non-increasing", func(t *testing.T) {
			p := newProbe()
			client := &scriptedTSOClient{values: [][2]int64{{100, 1}, value}}
			p.run(t.Context(), client, time.Nanosecond, time.Second)
			require.ErrorContains(t, p.fatal, "not strictly increasing")
			require.Len(t, p.samples, 2)
		})
	}
}

type blockedTSOClient struct {
	started chan struct{}
}

func (c *blockedTSOClient) GetTS(ctx context.Context) (physical, logical int64, err error) {
	close(c.started)
	<-ctx.Done()
	return 0, 0, ctx.Err()
}

func TestProbeCancellation(t *testing.T) {
	p := newProbe()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := &blockedTSOClient{started: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.run(ctx, client, time.Millisecond, time.Hour)
	}()
	<-client.started
	cancel()
	<-done
	require.Len(t, p.samples, 1)
	require.True(t, p.samples[0].Cancelled)
	require.ErrorContains(t, errors.New(p.samples[0].Error), "context canceled")
}
