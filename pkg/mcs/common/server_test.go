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
	"syscall"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/mcs/common"
	scheduling "github.com/tikv/pd/pkg/mcs/scheduling/server/config"
	mcsserver "github.com/tikv/pd/pkg/mcs/server"
	tso "github.com/tikv/pd/pkg/mcs/tso/server"
	"github.com/tikv/pd/pkg/utils/configutil"
	"github.com/tikv/pd/pkg/utils/metricutil"
)

type bootstrapLoggerCase struct {
	name        string
	file        bool
	maxSize     int
	wantMaxSize int
	invalid     bool
	panicOnRun  bool
	signal      syscall.Signal
}

func TestServerBootstrapLogger(t *testing.T) {
	for _, api := range []string{"command", "legacy", "legacy_getters"} {
		for _, service := range []string{"tso", "scheduling"} {
			for _, test := range []bootstrapLoggerCase{
				{name: "stdout"},
				{name: "default_file_size", file: true, wantMaxSize: 300},
				{name: "explicit_file_size", file: true, maxSize: 16, wantMaxSize: 16},
				{name: "invalid_log_level", invalid: true},
				{name: "panic_on_run", panicOnRun: true},
				{name: "sigterm", signal: syscall.SIGTERM},
				{name: "sigint", signal: syscall.SIGINT},
			} {
				name := api + "/" + service + "/" + test.name
				if os.Getenv("PD_MCS_BOOTSTRAP_TEST") == name {
					switch service {
					case "tso":
						cfg := tso.NewConfig()
						checkBootstrapLogger(t, api, test, cfg, &cfg.Log, &cfg.Logger, &cfg.LogProps)
					case "scheduling":
						cfg := scheduling.NewConfig()
						checkBootstrapLogger(t, api, test, cfg, &cfg.Log, &cfg.Logger, &cfg.LogProps)
					}
					t.Fatal("bootstrap returned without running the server")
				}
				if os.Getenv("PD_MCS_BOOTSTRAP_TEST") != "" {
					continue
				}
				t.Run(name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestServerBootstrapLogger$")
					logFile := filepath.Join(t.TempDir(), "service.log")
					cmd.Env = append(os.Environ(), "PD_MCS_BOOTSTRAP_TEST="+name, "PD_MCS_BOOTSTRAP_LOG="+logFile)
					output, err := cmd.CombinedOutput()
					if test.invalid || test.panicOnRun || test.signal == syscall.SIGINT {
						var exitErr *exec.ExitError
						require.ErrorAs(t, err, &exitErr, string(output))
						require.Equal(t, 1, exitErr.ExitCode(), string(output))
						if test.invalid {
							require.Contains(t, string(output), "initialize logger error")
						} else if test.panicOnRun {
							require.Contains(t, string(output), "bootstrap logger panic")
						} else {
							require.Contains(t, string(output), "bootstrap server closed")
						}
						return
					}
					require.NoError(t, err, string(output))
					configLog := output
					if test.file {
						configLog, err = os.ReadFile(logFile)
						require.NoError(t, err)
					}
					require.Contains(t, string(configLog), "backend-endpoints")
					if test.signal != 0 {
						require.Contains(t, string(output), "bootstrap server closed")
					}
				})
			}
		}
	}
}

func checkBootstrapLogger[C interface {
	common.Config
	mcsserver.BootstrapConfig
}](t *testing.T, api string, test bootstrapLoggerCase, cfg C, logCfg *log.Config, logger **zap.Logger, props **log.ZapProperties) {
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
	createServer := func(context.Context, C) *bootstrapLoggerServer {
		return &bootstrapLoggerServer{run: func() error {
			if test.panicOnRun {
				panic("bootstrap logger panic")
			}
			if api == "legacy_getters" {
				require.Nil(t, *logger)
				require.Nil(t, *props)
				require.Equal(t, zapcore.InfoLevel, log.GetLevel())
			} else {
				require.NotNil(t, *logger)
				require.NotNil(t, *props)
				require.Same(t, *logger, log.L())
			}
			data, err := json.Marshal(cfg)
			require.NoError(t, err)
			var serialized struct {
				Log log.Config `json:"log"`
			}
			require.NoError(t, json.Unmarshal(data, &serialized))
			wantMaxSize := test.wantMaxSize
			if api == "legacy_getters" {
				wantMaxSize = test.maxSize
			}
			require.Equal(t, wantMaxSize, serialized.Log.File.MaxSize)
			log.SetLevel(zapcore.DebugLevel)
			if api != "legacy_getters" {
				require.Equal(t, zapcore.DebugLevel, (*props).Level.Level())
			}
			require.Equal(t, zapcore.DebugLevel, log.GetLevel())
			if test.signal != 0 {
				process, err := os.FindProcess(os.Getpid())
				require.NoError(t, err)
				require.NoError(t, process.Signal(test.signal))
				return nil
			}
			os.Exit(0)
			return nil
		}}
	}
	if api == "command" {
		mcsserver.RunCommand(cmd, nil, createServer, func() C { return cfg })
	} else if api == "legacy" {
		common.NewServerBootstrap(createServer, func() C { return cfg }).Start(cmd, nil)
	} else {
		common.NewServerBootstrap(func(ctx context.Context, cfg legacyLoggerConfig[C]) common.Server {
			return createServer(ctx, cfg.config)
		}, func() legacyLoggerConfig[C] { return legacyLoggerConfig[C]{config: cfg} }).Start(cmd, nil)
	}
}

type bootstrapLoggerServer struct {
	run func() error
}

func (s *bootstrapLoggerServer) Run() error               { return s.run() }
func (*bootstrapLoggerServer) Close()                     { log.Info("bootstrap server closed") }
func (s *bootstrapLoggerServer) ServiceName() string      { return s.ServiceDisplayName() }
func (*bootstrapLoggerServer) ServiceDisplayName() string { return "bootstrap logger test" }

// legacyLoggerConfig implements the original Config contract without InitLogger.
type legacyLoggerConfig[C common.Config] struct{ config C }

func (c legacyLoggerConfig[C]) MarshalJSON() ([]byte, error)     { return json.Marshal(c.config) }
func (c legacyLoggerConfig[C]) Parse(flags *pflag.FlagSet) error { return c.config.Parse(flags) }
func (c legacyLoggerConfig[C]) GetMetricConfig() *metricutil.MetricConfig {
	return c.config.GetMetricConfig()
}
func (c legacyLoggerConfig[C]) GetSecurityConfig() configutil.SecurityConfig {
	return c.config.GetSecurityConfig()
}
func (c legacyLoggerConfig[C]) GetLogConfig() (log.Config, *zap.Logger, *log.ZapProperties) {
	return c.config.GetLogConfig()
}

func TestBaseServerCompatibility(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var original *mcsserver.BaseServer = common.NewBaseServer(ctx)
	var forwarded *common.BaseServer = mcsserver.NewBaseServer(ctx)
	require.Same(t, ctx, original.Context())
	require.Same(t, ctx, forwarded.Context())
	require.IsType(t, original, forwarded)
}
