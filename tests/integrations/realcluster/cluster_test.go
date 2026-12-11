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

package realcluster

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newTestCluster(t *testing.T) *cluster {
	t.Setenv("TIUP_HOME", t.TempDir())
	s := clusterSuite{suiteName: "harness"}
	c := newCluster(require.New(t), s.tag(), s.mode)
	require.NoError(t, os.MkdirAll(c.dataDir(), 0750))
	return c
}

func TestRelativeTiUPHome(t *testing.T) {
	re := require.New(t)
	workDir, logDir := t.TempDir(), t.TempDir()
	t.Chdir(workDir)
	c := newTestCluster(t)
	t.Setenv("TIUP_HOME", "relative'home")
	home := filepath.Join(workDir, "relative'home")
	re.Equal(filepath.Join(home, "data", c.tag, "port"), c.portFile())

	// TiUP gets the same path although it runs in another directory.
	originTiUPBin, originLogDir := tiupBin, playgroundLogDir
	defer func() { tiupBin, playgroundLogDir = originTiUPBin, originLogDir }()
	script := filepath.Join(logDir, "tiup.sh")
	re.NoError(os.WriteFile(script, []byte(`printf %s "$TIUP_HOME"`), 0600))
	tiupBin, playgroundLogDir = "sh "+script, logDir
	c.runPlayground(t.TempDir(), nil)
	re.Eventually(func() bool {
		received, err := os.ReadFile(filepath.Join(logDir, c.tag+".log"))
		return err == nil && string(received) == home
	}, 10*time.Second, 10*time.Millisecond)
}

func TestCheckReady(t *testing.T) {
	re := require.New(t)
	c := newTestCluster(t)
	re.Error(c.checkReady(context.Background()))
	re.NoError(os.WriteFile(c.portFile(), nil, 0600))
	re.Error(c.checkReady(context.Background()))

	writePort := func(addr net.Addr) {
		_, port, err := net.SplitHostPort(addr.String())
		re.NoError(err)
		re.NoError(os.WriteFile(c.portFile(), []byte(port), 0600))
	}
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer server.Close()
	writePort(server.Listener.Addr())
	re.NoError(c.checkReady(context.Background()))

	// The server accepts the connection but never responds.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	re.NoError(err)
	defer listener.Close()
	writePort(listener.Addr())
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	re.ErrorIs(c.checkReady(ctx), context.DeadlineExceeded)
}

func TestStopOnlyOwnProcesses(t *testing.T) {
	re := require.New(t)
	c := newTestCluster(t)
	start := func(args ...string) chan struct{} {
		cmd := &exec.Cmd{Path: "/bin/sh", Args: args}
		// Block the shell until the pipe is closed or it is killed.
		stdin, err := cmd.StdinPipe()
		re.NoError(err)
		re.NoError(cmd.Start())
		exited := make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(exited)
		}()
		t.Cleanup(func() {
			stdin.Close()
			<-exited
		})
		return exited
	}
	dir := c.dataDir()
	playground := start("/bin/tiup-playground nightly", "-c", "read _", "--tag", c.tag, "--without-monitor")
	server := start("/bin/tikv-server", "-c", "trap '' TERM; read _", "--data-dir="+filepath.Join(dir, "tikv-0"))
	otherServer := start("/bin/tikv-server", "-c", "read _", "--data-dir="+dir+"0/tikv-0")
	display := start("/bin/tiup-playground", "-c", "read _", "--tag", c.tag, "display")
	logReader := start("tail", "-c", "read _", filepath.Join(dir, "tikv-0", "tikv.log"))

	// Wait until the server ignores SIGTERM.
	time.Sleep(100 * time.Millisecond)
	c.stop()
	<-playground
	<-server
	for _, exited := range []chan struct{}{otherServer, display, logReader} {
		select {
		case <-exited:
			re.Fail("a process not started by the cluster is stopped")
		default:
		}
	}
}
