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
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/pingcap/log"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
)

type config struct {
	Server         string        `json:"server"`
	Output         string        `json:"output"`
	Scenarios      string        `json:"scenarios"`
	Rounds         int           `json:"rounds"`
	Warmup         time.Duration `json:"warmup_ns"`
	Stable         time.Duration `json:"stable_ns"`
	Interval       time.Duration `json:"interval_ns"`
	RequestTimeout time.Duration `json:"request_timeout_ns"`
	Timeout        time.Duration `json:"timeout_ns"`
}

type report struct {
	Config        config        `json:"config"`
	ServerVersion string        `json:"server_version"`
	StartedAt     time.Time     `json:"started_at"`
	Results       []roundResult `json:"results"`
	Error         string        `json:"error,omitempty"`
}

type roundResult struct {
	Scenario         string  `json:"scenario"`
	Round            int     `json:"round"`
	OldLeader        string  `json:"old_leader"`
	NewLeader        string  `json:"new_leader,omitempty"`
	TriggerMS        float64 `json:"trigger_ms"`
	InjectionMS      float64 `json:"injection_ms"`
	LeaderObservedMS float64 `json:"leader_observed_ms"`
	TSORecoveryMS    float64 `json:"tso_recovery_ms"`
	MaxLatencyMS     float64 `json:"max_request_latency_ms"`
	MaxSuccessGapMS  float64 `json:"max_success_gap_ms"`
	Requests         int     `json:"requests"`
	Errors           int     `json:"errors"`
	Error            string  `json:"error,omitempty"`
}

func main() {
	cfg := config{}
	flag.StringVar(&cfg.Server, "pd-server", "./bin/pd-server", "PD server binary; only processes started by this tool are affected")
	flag.StringVar(&cfg.Output, "output", "artifacts/pd-failover", "parent directory for a new run directory")
	flag.StringVar(&cfg.Scenarios, "scenarios", "transfer,kill", "comma-separated scenarios: transfer,kill (SIGKILL)")
	flag.IntVar(&cfg.Rounds, "rounds", 3, "number of switches per scenario")
	flag.DurationVar(&cfg.Warmup, "warmup", 2*time.Second, "consecutive successful TSO observation window before each switch")
	flag.DurationVar(&cfg.Stable, "stable", time.Second, "consecutive successful TSO observation window after observing a new leader")
	flag.DurationVar(&cfg.Interval, "interval", 10*time.Millisecond, "minimum spacing between serial TSO probes and leader polls")
	flag.DurationVar(&cfg.RequestTimeout, "request-timeout", 3*time.Second, "timeout of each GetTS call, including SDK retries")
	flag.DurationVar(&cfg.Timeout, "timeout", 60*time.Second, "timeout for startup, each switch, and cluster restoration")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg); err != nil {
		log.Error("failover benchmark failed", zap.Error(err))
		os.Exit(1)
	}
}

func (c config) validate() error {
	if c.Rounds < 1 || c.Interval <= 0 || c.Warmup < c.Interval || c.Stable < c.Interval ||
		c.RequestTimeout <= 0 || c.Timeout <= c.RequestTimeout || c.Timeout <= c.Warmup || c.Timeout <= c.Stable {
		return errors.New("rounds and durations must be positive; windows must cover at least one interval; timeout must exceed request timeout and observation windows")
	}
	seen := make(map[string]struct{}, 2)
	for scenario := range strings.SplitSeq(c.Scenarios, ",") {
		if scenario != "transfer" && scenario != "kill" {
			return fmt.Errorf("unknown scenario %q (expected transfer or kill)", scenario)
		}
		if _, exists := seen[scenario]; exists {
			return fmt.Errorf("duplicate scenario %q; use --rounds to repeat a scenario", scenario)
		}
		seen[scenario] = struct{}{}
	}
	return nil
}

func run(ctx context.Context, cfg config) (retErr error) {
	if err := cfg.validate(); err != nil {
		return err
	}
	binary, err := filepath.Abs(cfg.Server)
	if err != nil {
		return err
	}
	cfg.Server = binary
	versionCtx, cancel := context.WithTimeout(ctx, cfg.RequestTimeout)
	// The executable is explicitly selected by the benchmark operator.
	version, err := exec.CommandContext(versionCtx, binary, "--version").CombinedOutput() // #nosec G204
	cancel()
	if err != nil {
		return fmt.Errorf("read PD version: %w", err)
	}
	if err = os.MkdirAll(cfg.Output, 0o750); err != nil {
		return err
	}
	dir, err := os.MkdirTemp(cfg.Output, "run-")
	if err != nil {
		return err
	}
	log.Info("saving failover benchmark artifacts", zap.String("directory", dir))
	rep := report{Config: cfg, ServerVersion: string(version), StartedAt: time.Now(), Results: make([]roundResult, 0)}
	defer func() {
		if retErr != nil {
			rep.Error = retErr.Error()
		}
		retErr = errors.Join(retErr, writeJSON(filepath.Join(dir, "summary.json"), rep))
	}()
	c, err := newCluster(binary, dir, cfg.Interval)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, c.close()) }()
	for _, m := range c.members {
		if err = c.start(m); err != nil {
			return err
		}
	}
	if err = c.waitHealthy(ctx, cfg.Timeout); err != nil {
		return err
	}
	clientCtx, cancelClient := context.WithCancelCause(ctx)
	defer cancelClient(nil)
	startupTimer := time.AfterFunc(cfg.Timeout, func() { cancelClient(context.DeadlineExceeded) })
	client, err := pd.NewClientWithContext(clientCtx, caller.TestComponent, c.urls(), pd.SecurityOption{}, opt.WithCustomTimeoutOption(cfg.RequestTimeout))
	if !startupTimer.Stop() {
		// Stop does not wait for an expired timer's callback to finish.
		cancelClient(context.DeadlineExceeded)
	}
	if err != nil {
		return fmt.Errorf("initialize PD client: %w", errors.Join(err, context.Cause(clientCtx)))
	}
	defer client.Close()
	if err = context.Cause(clientCtx); err != nil {
		return fmt.Errorf("initialize PD client: %w", err)
	}
	for scenario := range strings.SplitSeq(cfg.Scenarios, ",") {
		for round := 1; round <= cfg.Rounds; round++ {
			result, roundErr := runRound(ctx, cfg, c, client, scenario, round, dir)
			rep.Results = append(rep.Results, result)
			log.Info("completed failover round", zap.Any("result", result))
			if roundErr != nil {
				return fmt.Errorf("%s round %d: %w", scenario, round, roundErr)
			}
			if scenario == "kill" {
				for _, m := range c.members {
					if m.name == result.OldLeader {
						if err = c.start(m); err != nil {
							return fmt.Errorf("restart killed member: %w", err)
						}
					}
				}
			}
			if err = c.waitHealthy(ctx, cfg.Timeout); err != nil {
				return err
			}
		}
	}
	return nil
}

func runRound(ctx context.Context, cfg config, c *cluster, client tsoClient, scenario string, round int, dir string) (result roundResult, retErr error) {
	result = roundResult{Scenario: scenario, Round: round}
	p := newProbe()
	probeCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.run(probeCtx, client, cfg.Interval, cfg.RequestTimeout)
	}()
	var trigger time.Time
	defer func() {
		stop()
		<-done
		p.summarize(&result, trigger)
		retErr = errors.Join(retErr, p.fatal, writeJSON(filepath.Join(dir, fmt.Sprintf("%s-%d-requests.json", scenario, round)), p.samples))
		if retErr != nil {
			result.Error = retErr.Error()
		}
	}()
	if _, err := p.waitHealthy(ctx, p.origin, cfg.Warmup, cfg.Timeout, cfg.Interval); err != nil {
		return result, fmt.Errorf("warm up probe: %w", err)
	}
	old, err := c.waitLeader(ctx, "", "", cfg.Timeout)
	if err != nil {
		return result, err
	}
	result.OldLeader = old.name
	target := ""
	trigger = time.Now()
	result.TriggerMS = milliseconds(trigger.Sub(p.origin))
	switchCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	if scenario == "transfer" {
		for i, m := range c.members {
			if m == old {
				target = c.members[(i+1)%len(c.members)].name
				break
			}
		}
		err = c.request(switchCtx, old, "/leader/transfer/"+target, nil)
	} else {
		err = old.kill()
	}
	result.InjectionMS = milliseconds(time.Since(trigger))
	if err != nil {
		return result, fmt.Errorf("inject %s: %w", scenario, err)
	}
	leader, err := c.waitLeader(switchCtx, old.name, target, cfg.Timeout)
	if err != nil {
		return result, err
	}
	observed := time.Now()
	result.NewLeader = leader.name
	result.LeaderObservedMS = milliseconds(observed.Sub(trigger))
	recovered, err := p.waitHealthy(switchCtx, observed, cfg.Stable, cfg.Timeout, cfg.Interval)
	if err != nil {
		return result, fmt.Errorf("wait for TSO recovery: %w", err)
	}
	result.TSORecoveryMS = milliseconds(recovered.Sub(trigger))
	// Keep a killed leader down until failover has completed. Restarting it early
	// could make recovery depend on the old leader returning instead of failover.
	var finalLeader struct {
		Name string `json:"name"`
	}
	if err = c.request(switchCtx, leader, "/leader", &finalLeader); err != nil {
		return result, err
	}
	if finalLeader.Name != leader.name {
		return result, fmt.Errorf("leader changed again during recovery: %s to %s", leader.name, finalLeader.Name)
	}
	return result, nil
}

func milliseconds(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o600)
}
