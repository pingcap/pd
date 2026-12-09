// Copyright 2024 TiKV Project Authors.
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

package metrics

import (
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics contains bounded aggregates; no per-heartbeat samples are retained.
type Metrics struct {
	Stale         atomic.Uint64
	Planned       atomic.Uint64
	Sent          atomic.Uint64
	InitialSent   atomic.Uint64
	Coalesced     atomic.Uint64
	Errors        atomic.Uint64
	InFlight      atomic.Int64
	Events        *prometheus.CounterVec
	SendTime      prometheus.Histogram
	Lag           prometheus.Histogram
	Queued        prometheus.Gauge
	SimulationLag prometheus.Gauge
	Phase         prometheus.Gauge
}

// New registers metrics with the benchmark's registry.
func New(reg prometheus.Registerer) *Metrics {
	const prefix = "pd_heartbeat_bench_"
	m := &Metrics{}
	for name, counter := range map[string]*atomic.Uint64{
		"planned_total": &m.Planned, "sent_total": &m.Sent, "preloaded_total": &m.InitialSent,
		"coalesced_total": &m.Coalesced, "errors_total": &m.Errors, "stale_total": &m.Stale,
	} {
		reg.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: prefix + name, Help: "Benchmark " + name + "."}, func() float64 { return float64(counter.Load()) }))
	}
	m.Events = prometheus.NewCounterVec(prometheus.CounterOpts{Name: prefix + "events_total", Help: "Applied workload and control events."}, []string{"type"})
	m.SendTime = prometheus.NewHistogram(prometheus.HistogramOpts{Name: prefix + "send_duration_seconds", Help: "Client stream Send duration, including transport backpressure.", Buckets: prometheus.ExponentialBuckets(0.00001, 4, 12)})
	m.Lag = prometheus.NewHistogram(prometheus.HistogramOpts{Name: prefix + "send_lag_seconds", Help: "Time from the first unsent heartbeat trigger to stream Send.", Buckets: prometheus.ExponentialBuckets(0.001, 4, 12)})
	m.Queued = prometheus.NewGauge(prometheus.GaugeOpts{Name: prefix + "queued_regions", Help: "Regions with a pending heartbeat."})
	m.SimulationLag = prometheus.NewGauge(prometheus.GaugeOpts{Name: prefix + "simulation_lag_seconds", Help: "Wall time behind the workload's logical clock."})
	m.Phase = prometheus.NewGauge(prometheus.GaugeOpts{Name: prefix + "phase", Help: "Current zero-based workload phase; -1 means preload."})
	reg.MustRegister(m.Events, m.SendTime, m.Lag, m.Queued, m.SimulationLag, m.Phase)
	return m
}
