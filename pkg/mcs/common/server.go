// Copyright 2023 TiKV Project Authors.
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

package common

import (
	"context"
	"encoding/json"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"go.uber.org/zap"

	"github.com/pingcap/log"

	mcsserver "github.com/tikv/pd/pkg/mcs/server"
	"github.com/tikv/pd/pkg/utils/configutil"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/metricutil"
)

// BaseServer preserves the shared server type at its previous import path.
type BaseServer = mcsserver.BaseServer

// NewBaseServer creates a BaseServer.
func NewBaseServer(ctx context.Context) *BaseServer {
	return mcsserver.NewBaseServer(ctx)
}

// Server defines the lifecycle and service name accepted by ServerBootstrap.
type Server interface {
	Run() error
	Close()
	ServiceName() string
}

// Config preserves the configuration contract accepted by ServerBootstrap.
type Config interface {
	Parse(*pflag.FlagSet) error
	GetMetricConfig() *metricutil.MetricConfig
	GetSecurityConfig() configutil.SecurityConfig
	GetLogConfig() (log.Config, *zap.Logger, *log.ZapProperties)
}

// ServerBootstrap preserves the original command bootstrap API.
// New callers should use server.RunCommand.
type ServerBootstrap[S Server, C Config] struct {
	createServer func(context.Context, C) S
	createConfig func() C
}

// NewServerBootstrap creates a command bootstrap using the original interfaces.
func NewServerBootstrap[S Server, C Config](createServer func(context.Context, C) S, createConfig func() C) *ServerBootstrap[S, C] {
	return &ServerBootstrap[S, C]{createServer: createServer, createConfig: createConfig}
}

// Start runs the command through server.RunCommand.
func (b *ServerBootstrap[S, C]) Start(cmd *cobra.Command, args []string) {
	mcsserver.RunCommand(cmd, args,
		func(ctx context.Context, cfg bootstrapConfig[C]) bootstrapServer[S] {
			return bootstrapServer[S]{server: b.createServer(ctx, cfg.config)}
		},
		func() bootstrapConfig[C] { return bootstrapConfig[C]{config: b.createConfig()} },
	)
}

type bootstrapServer[S Server] struct {
	server S
}

func (s bootstrapServer[S]) Run() error                 { return s.server.Run() }
func (s bootstrapServer[S]) Close()                     { s.server.Close() }
func (s bootstrapServer[S]) ServiceDisplayName() string { return s.server.ServiceName() }

type bootstrapConfig[C Config] struct {
	config C
}

func (c bootstrapConfig[C]) MarshalJSON() ([]byte, error)     { return json.Marshal(c.config) }
func (c bootstrapConfig[C]) Parse(flags *pflag.FlagSet) error { return c.config.Parse(flags) }
func (c bootstrapConfig[C]) GetMetricConfig() *metricutil.MetricConfig {
	return c.config.GetMetricConfig()
}
func (c bootstrapConfig[C]) InitLogger() error {
	if initializer, ok := any(c.config).(interface{ InitLogger() error }); ok {
		return initializer.InitLogger()
	}
	// Older implementations only expose copies; retain their initialization behavior.
	cfg, logger, props := c.config.GetLogConfig()
	if err := logutil.SetupLogger(&cfg, &logger, &props, c.config.GetSecurityConfig().RedactInfoLog); err != nil {
		return err
	}
	log.ReplaceGlobals(logger, props)
	return nil
}
