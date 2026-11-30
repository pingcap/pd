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

package common_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/mcs/common"
	scheduling "github.com/tikv/pd/pkg/mcs/scheduling/server/config"
	tso "github.com/tikv/pd/pkg/mcs/tso/server"
)

type bootstrapLoggerCase struct {
	name        string
	file        bool
	maxSize     int
	wantMaxSize int
	invalid     bool
	panicOnRun  bool
}

func TestServerBootstrapLogger(t *testing.T) {
	for _, service := range []string{"tso", "scheduling"} {
		for _, test := range []bootstrapLoggerCase{
			{name: "stdout"},
			{name: "default_file_size", file: true, wantMaxSize: 300},
			{name: "explicit_file_size", file: true, maxSize: 16, wantMaxSize: 16},
			{name: "invalid_log_level", invalid: true},
			{name: "panic_on_run", panicOnRun: true},
		} {
			name := service + "/" + test.name
			if os.Getenv("PD_MCS_BOOTSTRAP_TEST") == name {
				switch service {
				case "tso":
					cfg := tso.NewConfig()
					checkBootstrapLogger(t, test, cfg, &cfg.Log, &cfg.Logger, &cfg.LogProps)
				case "scheduling":
					cfg := scheduling.NewConfig()
					checkBootstrapLogger(t, test, cfg, &cfg.Log, &cfg.Logger, &cfg.LogProps)
				}
				t.Fatal("bootstrap returned without running the server")
			}
			if os.Getenv("PD_MCS_BOOTSTRAP_TEST") != "" {
				continue
			}
			t.Run(name, func(t *testing.T) {
				cmd := exec.Command(os.Args[0], "-test.run=^TestServerBootstrapLogger$")
				cmd.Env = append(os.Environ(), "PD_MCS_BOOTSTRAP_TEST="+name, "PD_MCS_BOOTSTRAP_LOG="+filepath.Join(t.TempDir(), "service.log"))
				output, err := cmd.CombinedOutput()
				if test.invalid || test.panicOnRun {
					var exitErr *exec.ExitError
					require.ErrorAs(t, err, &exitErr, string(output))
					require.Equal(t, 1, exitErr.ExitCode(), string(output))
					if test.invalid {
						require.Contains(t, string(output), "initialize logger error")
					} else {
						require.Contains(t, string(output), "bootstrap logger panic")
					}
					return
				}
				require.NoError(t, err, string(output))
			})
		}
	}
}

func checkBootstrapLogger[C common.Config](t *testing.T, test bootstrapLoggerCase, cfg C, logCfg *log.Config, logger **zap.Logger, props **log.ZapProperties) {
	logCfg.Level = "info"
	if test.invalid {
		logCfg.Level = "invalid"
	}
	if test.file {
		logCfg.File.Filename = os.Getenv("PD_MCS_BOOTSTRAP_LOG")
		logCfg.File.MaxSize = test.maxSize
	}
	cmd := &cobra.Command{}
	cmd.Flags().Bool("version", false, "")
	bootstrap := common.NewServerBootstrap(func(context.Context, C) *bootstrapLoggerServer {
		return &bootstrapLoggerServer{run: func() error {
			if test.panicOnRun {
				panic("bootstrap logger panic")
			}
			require.NotNil(t, *logger)
			require.NotNil(t, *props)
			require.Same(t, *logger, log.L())
			data, err := json.Marshal(cfg)
			require.NoError(t, err)
			var serialized struct {
				Log log.Config `json:"log"`
			}
			require.NoError(t, json.Unmarshal(data, &serialized))
			require.Equal(t, test.wantMaxSize, serialized.Log.File.MaxSize)
			log.SetLevel(zapcore.DebugLevel)
			require.Equal(t, zapcore.DebugLevel, (*props).Level.Level())
			os.Exit(0)
			return nil
		}}
	}, func() C { return cfg })
	bootstrap.Start(cmd, nil)
}

type bootstrapLoggerServer struct {
	run func() error
}

func (s *bootstrapLoggerServer) Run() error { return s.run() }
func (*bootstrapLoggerServer) Close()       {}
func (*bootstrapLoggerServer) ServiceName() string {
	return "bootstrap logger test"
}
