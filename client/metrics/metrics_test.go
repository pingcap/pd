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
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestOngoingRequestCountGaugeRegistered(t *testing.T) {
	require.NotPanics(t, func() {
		InitAndRegisterMetrics(prometheus.Labels{"const": "val"})
	})
	const stream = "test-stream"
	OngoingRequestCountGauge.WithLabelValues(stream).Set(2)
	t.Cleanup(func() { OngoingRequestCountGauge.DeleteLabelValues(stream) })

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "pd_client_request_ongoing_requests_count" {
			continue
		}
		samples := family.GetMetric()
		require.Len(t, samples, 1)
		require.Equal(t, float64(2), samples[0].GetGauge().GetValue())
		labels := make(map[string]string)
		for _, label := range samples[0].GetLabel() {
			labels[label.GetName()] = label.GetValue()
		}
		require.Equal(t, map[string]string{"const": "val", "stream": stream}, labels)
		return
	}
	t.Fatal("pd_client_request_ongoing_requests_count was not gathered")
}
