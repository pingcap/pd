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
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"

	"github.com/tikv/pd/tests/integrations/realcluster/internal/playgroundprobe"
)

const (
	defaultProbeTimeout = 30 * time.Second
	defaultRunTimeout   = 3 * time.Minute
	groupGoneTimeout    = 5 * time.Second

	timedOutExitCode    = 124
	interruptedExitCode = 130
)

// Usage:
//
//	playgroundprobe <playground-binary> [timeout]
//	playgroundprobe --lookup <tiup-binary> [timeout]
//	playgroundprobe --run <timeout> <command> [args...]
//
// The first form prints "usable" or "unusable", and fails if the binary exists
// but cannot be inspected. The second form prints the path reported by
// `tiup --binary playground`, or nothing if playground is not installed, and
// fails if TiUP does not exit and close its output before the timeout or cannot
// be run. The third form runs a command and exits with its status; see run.
func main() {
	args := os.Args[1:]
	if len(args) > 0 && args[0] == "--run" {
		os.Exit(run(args[1:]))
	}
	lookup := len(args) > 0 && args[0] == "--lookup"
	if lookup {
		args = args[1:]
	}
	if len(args) < 1 || len(args) > 2 {
		fmt.Fprintf(os.Stderr, "usage: %[1]s [--lookup <tiup-binary> | <playground-binary>] [timeout]\n       %[1]s --run <timeout> <command> [args...]\n", os.Args[0])
		os.Exit(2)
	}
	rawTimeout := ""
	if len(args) == 2 {
		rawTimeout = args[1]
	}
	timeout, err := playgroundprobe.ParseTimeout(rawTimeout, defaultProbeTimeout)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid TIUP_PROBE_TIMEOUT: %v\n", err)
		os.Exit(2)
	}
	sigCtx, stopSignals := notifySignals()
	ctx, cancel := context.WithTimeout(sigCtx, timeout)
	var (
		binPath string
		usable  bool
	)
	if lookup {
		binPath, err = playgroundprobe.LookupBinary(ctx, args[0], nil)
	} else {
		usable, err = playgroundprobe.Check(ctx, args[0], nil)
	}
	interrupted := sigCtx.Err() != nil
	cancel()
	stopSignals()
	if interrupted {
		os.Exit(interruptedExitCode)
	}
	switch {
	case lookup && errors.Is(err, context.DeadlineExceeded):
		fmt.Fprintf(os.Stderr, "tiup playground lookup timed out after %s: %v\n", timeout, err)
		os.Exit(1)
	case lookup && err != nil:
		fmt.Fprintf(os.Stderr, "tiup playground lookup failed: %v\n", err)
		os.Exit(1)
	case lookup:
		if binPath != "" {
			fmt.Println(binPath)
		}
	case err != nil:
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	case usable:
		fmt.Println("usable")
	default:
		fmt.Println("unusable")
	}
}

func notifySignals() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
}

// run executes a command in its own process group with the caller's output and
// returns its exit code, or 128 plus the signal number if a signal ended it. On
// timeout or interruption, run returns only after it has killed the group and
// waited for its processes to disappear.
func run(args []string) int {
	if len(args) < 2 {
		fmt.Fprintf(os.Stderr, "usage: %s --run <timeout> <command> [args...]\n", os.Args[0])
		return 2
	}
	timeout, err := playgroundprobe.ParseTimeout(args[0], defaultRunTimeout)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid TIUP_INSTALL_TIMEOUT: %v\n", err)
		return 2
	}
	sigCtx, stopSignals := notifySignals()
	defer stopSignals()
	ctx, cancel := context.WithTimeout(sigCtx, timeout)
	defer cancel()
	// The command is not in the terminal's foreground process group; without
	// this, changing terminal modes (such as for a progress bar) would stop it.
	signal.Ignore(syscall.SIGTTIN, syscall.SIGTTOU)

	cmd := exec.Command(args[1], args[2:]...) //nolint:gosec
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	err = playgroundprobe.RunGroup(ctx, cmd)
	if err == nil {
		return 0
	}
	if ctx.Err() != nil {
		if cmd.Process != nil && !playgroundprobe.WaitGroupGone(cmd.Process.Pid, groupGoneTimeout) {
			fmt.Fprintf(os.Stderr, "killed process group %d still exists after %s\n", cmd.Process.Pid, groupGoneTimeout)
		}
		if sigCtx.Err() != nil {
			return interruptedExitCode
		}
		fmt.Fprintf(os.Stderr, "timed out after %s and killed\n", timeout)
		return timedOutExitCode
	}
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		if status, ok := exitErr.Sys().(syscall.WaitStatus); ok && status.Signaled() {
			return 128 + int(status.Signal())
		}
		return exitErr.ExitCode()
	}
	fmt.Fprintln(os.Stderr, err)
	return 1
}
