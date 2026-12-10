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

package config

import (
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/docker/go-units"
	"github.com/stretchr/testify/require"
)

func TestDefaultsAndTemplate(t *testing.T) {
	cfg := NewConfig()
	require.NoError(t, cfg.Parse(nil))
	require.Equal(t, "http://127.0.0.1:2379", cfg.PDAddr)
	require.Equal(t, 50, cfg.StoreCount)
	require.Equal(t, 1_000_000, cfg.RegionCount)
	require.Equal(t, uint64(256*units.MiB), uint64(cfg.RegionSize))
	require.True(t, cfg.ExecuteOperators)
	cfg = NewConfig()
	require.NoError(t, cfg.Parse([]string{"--config", filepath.Join("..", "config-template.toml")}))
	require.Equal(t, 2_000_000, cfg.RegionCount)
}
func TestPhasesAndExplicitOverrides(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(`epoch-ver=2
report-ratio=0
[[phases]]
duration="2m"
report-ratio=0.1
hot-read-ratio=0.02
wake-rate=100
[[phases]]
duration="1m"
report-ratio=0
wake-ratio=0.5
`), 0o600))
	c := NewConfig()
	require.NoError(t, c.Parse([]string{"--config", path, "--epoch-ver", "9", "--duration", "10s"}))
	require.Equal(t, uint64(9), c.InitEpochVer)
	require.Equal(t, 10*time.Second, c.Duration.Duration)
	require.Zero(t, c.ReportRatio)
	require.Len(t, c.Phases, 2)
	require.Equal(t, 0.1, c.Phases[0].ReportRatio)
	require.Equal(t, 100.0, c.Phases[0].WakeRate)
	require.Zero(t, c.Phases[1].ReportRatio)
	require.Equal(t, 0.5, c.Phases[1].WakeRatio)
	o := NewOptions(c)
	next := c.Clone()
	next.ReportRatio = 0.2
	o.SetOptions(next)
	require.Equal(t, 0.2, o.Snapshot().ReportRatio)
	require.Zero(t, c.ReportRatio)
}
func TestValidateWorkloads(t *testing.T) {
	for _, p := range []WorkloadOptions{{WakeRate: math.Inf(1)}, {WakeRate: 1e20}, {LeaderRate: 1e20}, {PeerRate: 1e20}, {HotReadRatio: math.NaN()}, {PeerRate: -1}, {ReportRatio: 1.1}} {
		require.Error(t, p.Validate(4))
	}
	// Metadata updates may wake dormant regions and are independent of active population.
	require.NoError(t, (WorkloadOptions{ReportRatio: 0.1, EpochUpdateRatio: 0.5, WakeRate: 100}).Validate(4))
}

func TestRoundDurationBounds(t *testing.T) {
	cfg := NewConfig()
	require.NoError(t, cfg.Parse(nil))
	cfg.Round = int(math.MaxInt64 / int64(time.Minute))
	require.NoError(t, cfg.Validate())
	cfg.Round++
	require.Error(t, cfg.Validate())
}
