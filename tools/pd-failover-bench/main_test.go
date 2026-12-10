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
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	if os.Getenv("PD_FAILOVER_TEST_SERVER") != "1" {
		os.Exit(m.Run())
	}
	if len(os.Args) == 2 && os.Args[1] == "--version" {
		fmt.Println("PD startup test server")
		return
	}
	var name, address string
	for _, arg := range os.Args[1:] {
		if value, ok := strings.CutPrefix(arg, "--name="); ok {
			name = value
		}
		if value, ok := strings.CutPrefix(arg, "--client-urls=http://"); ok {
			address = value
		}
	}
	// Pass HTTP readiness while leaving the SDK's gRPC initialization unavailable.
	mux := http.NewServeMux()
	mux.HandleFunc("/pd/api/v1/health", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[{"health":true},{"health":true},{"health":true}]`))
	})
	mux.HandleFunc("/pd/api/v1/leader", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"name": name})
	})
	server := &http.Server{Addr: address, Handler: mux, ReadHeaderTimeout: time.Second}
	if err := server.ListenAndServe(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func TestValidateScenarios(t *testing.T) {
	for _, tc := range []struct {
		scenarios string
		err       string
	}{
		{scenarios: "transfer"},
		{scenarios: "kill"},
		{scenarios: "transfer,kill"},
		{scenarios: "kill,transfer"},
		{scenarios: "transfer,transfer", err: `duplicate scenario "transfer"`},
		{scenarios: "kill,kill", err: `duplicate scenario "kill"`},
		{scenarios: "transfer,kill,transfer", err: `duplicate scenario "transfer"`},
		{scenarios: "", err: "unknown scenario"},
		{scenarios: "transfer,unknown", err: "unknown scenario"},
	} {
		t.Run(tc.scenarios, func(t *testing.T) {
			cfg := config{Scenarios: tc.scenarios, Rounds: 1, Interval: time.Millisecond,
				Warmup: time.Millisecond, Stable: time.Millisecond, RequestTimeout: time.Second, Timeout: time.Minute}
			err := cfg.validate()
			if tc.err == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.err)
			}
		})
	}
}

func TestClientInitializationTimeout(t *testing.T) {
	t.Setenv("PD_FAILOVER_TEST_SERVER", "1")
	binary, err := os.Executable()
	require.NoError(t, err)
	cfg := config{Server: binary, Output: t.TempDir(), Scenarios: "transfer", Rounds: 1,
		Interval: time.Millisecond, Warmup: time.Millisecond, Stable: time.Millisecond,
		RequestTimeout: 2 * time.Second, Timeout: 3 * time.Second}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	err = run(ctx, cfg)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "initialize PD client")
	require.NoError(t, ctx.Err(), "initialization must finish before the parent deadline")
	paths, err := filepath.Glob(filepath.Join(cfg.Output, "run-*", "summary.json"))
	require.NoError(t, err)
	require.Len(t, paths, 1)
	data, err := os.ReadFile(paths[0])
	require.NoError(t, err)
	var rep report
	require.NoError(t, json.Unmarshal(data, &rep))
	require.Contains(t, rep.Error, "initialize PD client")
	require.Empty(t, rep.Results)
}
