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

package server

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	grpcprometheus "github.com/grpc-ecosystem/go-grpc-prometheus"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"go.uber.org/zap"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/mcs/utils"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/metricutil"
	"github.com/tikv/pd/pkg/versioninfo"
)

// BootstrapServer provides the lifecycle and display name needed by RunCommand.
type BootstrapServer interface {
	Run() error
	Close()
	ServiceDisplayName() string
}

// BootstrapConfig provides configuration parsing and initialization for RunCommand.
// InitLogger must retain its initialized state in the config and install the global logger.
type BootstrapConfig interface {
	Parse(*pflag.FlagSet) error
	GetMetricConfig() *metricutil.MetricConfig
	InitLogger() error
}

// RunCommand runs a microservice command until a shutdown signal is received.
// It exits with status 0 for SIGTERM and status 1 for other shutdown signals.
func RunCommand[S BootstrapServer, C BootstrapConfig](
	cmd *cobra.Command,
	args []string,
	createServer func(context.Context, C) S,
	createConfig func() C,
) {
	// Parse command line flags
	if err := cmd.Flags().Parse(args); err != nil {
		cmd.Println(err)
		return
	}

	// Create and parse config
	cfg := createConfig()
	if err := cfg.Parse(cmd.Flags()); err != nil {
		cmd.Println(err)
		return
	}
	defer logutil.LogPanic()

	// Check version flag
	if printVersion, err := cmd.Flags().GetBool("version"); err != nil {
		cmd.Println(err)
		return
	} else if printVersion {
		versioninfo.Print()
		utils.Exit(0)
	}

	if err := cfg.InitLogger(); err != nil {
		log.Fatal("initialize logger error", errs.ZapError(err))
	}
	// Flushing any buffered log entries
	log.Sync()

	// Create context with cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Create server instance
	svr := createServer(ctx, cfg)
	versioninfo.Log(svr.ServiceDisplayName())
	log.Info(fmt.Sprintf("%s config", svr.ServiceDisplayName()), zap.Reflect("config", cfg))

	// Setup metrics
	grpcprometheus.EnableHandlingTimeHistogram()
	if mc := cfg.GetMetricConfig(); mc != nil {
		metricutil.Push(mc)
	}

	// Setup signal handling
	sc := make(chan os.Signal, 1)
	signal.Notify(sc,
		syscall.SIGHUP,
		syscall.SIGINT,
		syscall.SIGTERM,
		syscall.SIGQUIT)

	var sig os.Signal
	go func() {
		sig = <-sc
		cancel()
	}()

	// Run server
	if err := svr.Run(); err != nil {
		log.Fatal("run server failed", errs.ZapError(err))
	}

	// Wait for shutdown signal
	<-ctx.Done()
	log.Info("got signal to exit", zap.String("signal", sig.String()))

	// Graceful shutdown
	svr.Close()

	// Exit
	if sig == syscall.SIGTERM {
		utils.Exit(0)
	}
	utils.Exit(1)
}
