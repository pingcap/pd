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

package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestMetricsExposeCountersAndHistograms(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := New(registry)
	m.Planned.Add(5)
	m.Sent.Add(3)
	m.Queued.Set(2)
	m.Lag.Observe(0.2)
	m.Lag.Observe(2)
	families, err := registry.Gather()
	require.NoError(t, err)
	values := map[string]float64{}
	for _, f := range families {
		if f.GetName() == "pd_heartbeat_bench_send_lag_seconds" {
			require.Equal(t, uint64(2), f.GetMetric()[0].GetHistogram().GetSampleCount())
			require.InDelta(t, 2.2, f.GetMetric()[0].GetHistogram().GetSampleSum(), 0.00001)
		}
		if len(f.GetMetric()) > 0 && f.GetMetric()[0].GetCounter() != nil {
			values[f.GetName()] = f.GetMetric()[0].GetCounter().GetValue()
		}
		if len(f.GetMetric()) > 0 && f.GetMetric()[0].GetGauge() != nil {
			values[f.GetName()] = f.GetMetric()[0].GetGauge().GetValue()
		}
	}
	require.Equal(t, 5.0, values["pd_heartbeat_bench_planned_total"])
	require.Equal(t, 3.0, values["pd_heartbeat_bench_sent_total"])
	require.Equal(t, 2.0, values["pd_heartbeat_bench_queued_heartbeats"])
	require.NotContains(t, values, "pd_heartbeat_bench_coalesced_total")
}
