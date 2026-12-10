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
	"fmt"
	"sync"
	"time"
)

type tsoClient interface {
	GetTS(context.Context) (int64, int64, error)
}

type sample struct {
	StartMS   float64 `json:"start_ms"`
	LatencyMS float64 `json:"latency_ms"`
	Physical  int64   `json:"physical,omitempty"`
	Logical   int64   `json:"logical,omitempty"`
	Error     string  `json:"error,omitempty"`
	Cancelled bool    `json:"cancelled_at_end,omitempty"`
	start     time.Time
	end       time.Time
}

type probe struct {
	mu      sync.Mutex
	origin  time.Time
	samples []sample
	fatal   error
}

func newProbe() *probe {
	return &probe{origin: time.Now(), samples: make([]sample, 0)}
}

func (p *probe) run(ctx context.Context, client tsoClient, interval, timeout time.Duration) {
	var lastPhysical, lastLogical int64
	hasLast := false
	for ctx.Err() == nil {
		start := time.Now()
		reqCtx, cancel := context.WithTimeout(ctx, timeout)
		physical, logical, err := client.GetTS(reqCtx)
		cancel()
		end := time.Now()
		s := sample{start: start, end: end, StartMS: milliseconds(start.Sub(p.origin)),
			LatencyMS: milliseconds(end.Sub(start)), Physical: physical, Logical: logical}
		p.mu.Lock()
		if err != nil {
			s.Error, s.Cancelled = err.Error(), ctx.Err() != nil
		} else {
			if hasLast && (physical < lastPhysical || (physical == lastPhysical && logical <= lastLogical)) {
				p.fatal = fmt.Errorf("TSO is not strictly increasing: (%d,%d) after (%d,%d)", physical, logical, lastPhysical, lastLogical)
				s.Error = p.fatal.Error()
			}
			lastPhysical, lastLogical, hasLast = physical, logical, true
		}
		p.samples = append(p.samples, s)
		fatal := p.fatal
		p.mu.Unlock()
		if fatal != nil || ctx.Err() != nil {
			return
		}
		// A serial probe deliberately avoids load saturation. Long calls remain
		// visible in request latency and the gap between successful completions.
		if err := pause(ctx, max(time.Duration(0), interval-time.Since(start))); err != nil {
			return
		}
	}
}

// healthySince returns the first completion in the latest error-free window.
// Only requests started after the observation barrier can establish recovery.
func (p *probe) healthySince(after time.Time, window time.Duration) (time.Time, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fatal != nil {
		return time.Time{}, p.fatal
	}
	var first, last time.Time
	for _, s := range p.samples {
		if s.start.Before(after) || s.Cancelled {
			continue
		}
		if s.Error != "" {
			first, last = time.Time{}, time.Time{}
			continue
		}
		if first.IsZero() {
			first = s.end
		}
		last = s.end
	}
	if !first.IsZero() && last.Sub(first) >= window {
		return first, nil
	}
	return time.Time{}, nil
}

func (p *probe) waitHealthy(ctx context.Context, after time.Time, window, timeout, interval time.Duration) (time.Time, error) {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		first, err := p.healthySince(after, window)
		if err != nil || !first.IsZero() {
			return first, err
		}
		if err = pause(waitCtx, interval); err != nil {
			return time.Time{}, err
		}
	}
}

// summarize includes calls spanning injection and the last success before it.
// Call only after the probe goroutine has stopped.
func (p *probe) summarize(result *roundResult, trigger time.Time) {
	if trigger.IsZero() {
		return
	}
	var lastSuccess time.Time
	for _, s := range p.samples {
		if s.Cancelled {
			continue
		}
		if !s.end.Before(trigger) {
			result.Requests++
			result.MaxLatencyMS = max(result.MaxLatencyMS, s.LatencyMS)
			if s.Error != "" {
				result.Errors++
			}
		}
		if s.Error == "" {
			if !s.end.Before(trigger) && !lastSuccess.IsZero() {
				result.MaxSuccessGapMS = max(result.MaxSuccessGapMS, milliseconds(s.end.Sub(lastSuccess)))
			}
			lastSuccess = s.end
		}
	}
	// If recovery timed out, retain the unfinished outage as a lower bound.
	if len(p.samples) > 0 && !lastSuccess.IsZero() {
		end := p.samples[len(p.samples)-1].end
		result.MaxSuccessGapMS = max(result.MaxSuccessGapMS, milliseconds(end.Sub(lastSuccess)))
	}
}
