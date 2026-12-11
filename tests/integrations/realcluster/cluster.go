// Copyright 2024 TiKV Project Authors.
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
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/zap"

	"github.com/pingcap/log"

	pd "github.com/tikv/pd/client"
)

type clusterSuite struct {
	suite.Suite

	suiteName string
	mode      string
	cluster   *cluster
	cli       pd.Client
}

// SetupSuite will run before the tests in the suite are run.
func (s *clusterSuite) SetupSuite() {
	re := s.Require()

	s.cluster = newCluster(re, s.tag(), s.mode)
	// TearDownSuite is skipped when SetupSuite fails, so stop the cluster in a cleanup.
	s.T().Cleanup(s.cluster.stop)
	s.cluster.start()
	s.cli = newPDClient(re, s.cluster.pdEndpoints())
}

// TearDownSuite will run after all the tests in the suite have been run.
func (s *clusterSuite) TearDownSuite() {
	if s.cli != nil {
		s.cli.Close()
	}
}

// tag returns a unique tag, so that clusters never share a data directory.
func (s *clusterSuite) tag() string {
	suffix := fmt.Sprintf("%s_%d_%d", s.suiteName, os.Getpid(), time.Now().UnixNano())
	if s.mode == "ms" {
		return "pd_real_cluster_test_ms_" + suffix
	}
	return "pd_real_cluster_test_" + suffix
}

var (
	playgroundLogDir = "/tmp/real_cluster/playground"
	tiupBin          = os.Getenv("HOME") + "/.tiup/bin/tiup"
)

const (
	defaultTiKVCount    = 3
	defaultTiDBCount    = 1
	defaultPDCount      = 3
	defaultTiFlashCount = 1

	modeTiKVSlim = "tikv-slim"
	// TiUP serves `display` only after all the instances, including TiFlash, are up.
	readyTimeout   = 5 * time.Minute
	displayTimeout = 30 * time.Second
	stopTimeout    = 3 * time.Second
)

type cluster struct {
	re         *require.Assertions
	tag        string
	mode       string
	instances  map[string]int
	portOffset int
}

func newCluster(re *require.Assertions, tag, mode string, ins ...map[string]int) *cluster {
	var instances map[string]int
	if len(ins) == 0 {
		instances = map[string]int{
			"kv":      defaultTiKVCount,
			"db":      defaultTiDBCount,
			"pd":      defaultPDCount,
			"tiflash": defaultTiFlashCount,
		}
	} else {
		instances = ins[0]
	}

	return &cluster{re: re, tag: tag, mode: mode, instances: instances}
}

func (c *cluster) start() {
	log.Info("start to deploy a cluster", zap.String("mode", c.mode))
	c.deploy()
	c.waitReady()
}

func (c *cluster) restart() {
	log.Info("start to restart", zap.String("tag", c.tag))
	c.stop()
	c.start()
	log.Info("restart success")
}

// stop stops the processes of this cluster and fails if they don't exit.
func (c *cluster) stop() {
	for _, signal := range []string{"-TERM", "-KILL"} {
		_, err := c.matchProcesses("pkill", signal)
		c.re.NoError(err)
		for deadline := time.Now().Add(stopTimeout); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
			running, err := c.matchProcesses("pgrep")
			c.re.NoError(err)
			if !running {
				log.Info("cluster stopped", zap.String("tag", c.tag))
				return
			}
		}
	}
	c.re.FailNowf("cluster is not stopped after timeout", "tag: %s", c.tag)
}

// matchProcesses runs pgrep or pkill on the playground started by deploy and the
// servers using the data directory of this cluster. It returns whether any
// process matches.
func (c *cluster) matchProcesses(name string, args ...string) (bool, error) {
	pattern := fmt.Sprintf(`^[^ ]*/((tiup playground|tiup-playground) nightly .*--tag %s |(pd-server|tikv-server|tidb-server|tiflash) .*=%s/)`,
		c.tag, regexp.QuoteMeta(c.dataDir()))
	err := exec.Command(name, append(args, "-f", pattern)...).Run() //nolint:gosec // only called with pgrep and pkill
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		return false, nil
	}
	return err == nil, err
}

// tiupHome returns an absolute path, because TiUP runs in another working directory.
func (c *cluster) tiupHome() string {
	home := os.Getenv("TIUP_HOME")
	if home == "" {
		home = filepath.Join(os.Getenv("HOME"), ".tiup")
	}
	home, err := filepath.Abs(home)
	c.re.NoError(err)
	return home
}

func (c *cluster) dataDir() string {
	return filepath.Join(c.tiupHome(), "data", c.tag)
}

// portFile is written by the playground of this cluster when it starts.
func (c *cluster) portFile() string {
	return filepath.Join(c.dataDir(), "port")
}

func (c *cluster) deploy() {
	re := c.re
	repoRoot, err := filepath.Abs("../../..")
	re.NoError(err)

	needsDownload := !fileExists(filepath.Join(repoRoot, "third_bin/tikv-server"))
	if c.mode != modeTiKVSlim {
		needsDownload = needsDownload || !fileExists(filepath.Join(repoRoot, "third_bin/tidb-server")) || !fileExists(filepath.Join(repoRoot, "third_bin/tiflash"))
	}
	if needsDownload {
		log.Info("downloading binaries...")
		log.Info("this may take a few minutes, you can also download them manually and put them in the bin directory.")
		_, err := runCommandWithOutputInDir("./tests/integrations/realcluster/download_integration_test_binaries.sh", repoRoot)
		re.NoError(err)
	}
	if !fileExists(filepath.Join(repoRoot, "bin/pd-server")) {
		log.Info("compile pd binaries...")
		_, err := runCommandWithOutputInDir("make pd-server", repoRoot)
		re.NoError(err)
	}

	if !fileExists(playgroundLogDir) {
		re.NoError(os.MkdirAll(playgroundLogDir, 0755))
	}

	kvCount, exist := c.instances["kv"]
	if !exist {
		kvCount = defaultTiKVCount
	}
	dbCount, exist := c.instances["db"]
	if !exist {
		dbCount = defaultTiDBCount
	}
	pdCount, exist := c.instances["pd"]
	if !exist {
		pdCount = defaultPDCount
	}
	tiflashCount, exist := c.instances["tiflash"]
	if !exist {
		tiflashCount = defaultTiFlashCount
	}

	playgroundOpts := []string{
		fmt.Sprintf("--kv %d", kvCount),
		fmt.Sprintf("--tiflash %d", tiflashCount),
		fmt.Sprintf("--db %d", dbCount),
		fmt.Sprintf("--pd %d", pdCount),
		"--without-monitor",
		fmt.Sprintf("--tag %s", c.tag),
	}

	if c.mode == "ms" {
		playgroundOpts = append(playgroundOpts,
			"--pd.mode ms",
			"--tso 1",
			"--scheduling 1",
		)
	}
	if c.mode == modeTiKVSlim {
		playgroundOpts = append(playgroundOpts, "--mode "+modeTiKVSlim)
	}
	if c.portOffset > 0 {
		playgroundOpts = append(playgroundOpts, fmt.Sprintf("--port-offset %d", c.portOffset))
	}
	// A restart reuses the tag, so remove the port of the previous run.
	if err := os.Remove(c.portFile()); !os.IsNotExist(err) {
		re.NoError(err)
	}

	c.runPlayground(repoRoot, playgroundOpts)
}

func (c *cluster) runPlayground(repoRoot string, playgroundOpts []string) {
	cmd := fmt.Sprintf(`%s playground nightly %s %s > %s 2>&1 & `,
		tiupBin,
		strings.Join(playgroundOpts, " "),
		buildBinPathsOpts(c.mode == "ms"),
		filepath.Join(playgroundLogDir, c.tag+".log"),
	)
	_, err := runCommandWithOutputInDir(cmd, repoRoot, "TIUP_HOME="+c.tiupHome())
	c.re.NoError(err)
}

func (c *cluster) waitReady() {
	log.Info("start to wait TiUP ready", zap.String("tag", c.tag))
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), readyTimeout)
	defer cancel()

	for {
		select {
		case <-ctx.Done():
			c.re.FailNowf("TiUP is not ready after timeout", "tag: %s", c.tag)
		case <-ticker.C:
			log.Info("check TiUP ready", zap.String("tag", c.tag))
			err := c.checkReady(ctx)
			if err == nil {
				log.Info("TiUP is ready", zap.String("tag", c.tag))
				return
			}
			log.Info("TiUP is not ready, will retry", zap.String("tag", c.tag), zap.Error(err))
		}
	}
}

// checkReady asks the playground of this cluster to display its instances.
// `tiup playground display --tag` isn't used because it falls back to the
// playground of another tag when the port file is missing or incomplete.
func (c *cluster) checkReady(ctx context.Context) error {
	data, err := os.ReadFile(c.portFile())
	if err != nil {
		return err
	}
	port, err := strconv.Atoi(string(data))
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, displayTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d/command", port),
		strings.NewReader(`{"CommandType":"display"}`))
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %s", resp.Status)
	}
	return nil
}

// pdEndpoints returns the PD endpoints used by the TiKV servers of this cluster.
func (c *cluster) pdEndpoints() []string {
	output, err := runCommandWithOutput(fmt.Sprintf("ps -ef | grep tikv-server | grep %s | awk -F '--pd-endpoints=' '{print $2}' | awk '{print $1}'", c.tag))
	c.re.NoError(err)
	var pdAddrs []string
	for addr := range strings.SplitSeq(strings.TrimSpace(output), "\n") {
		// length of addr is less than 5 means it must not be a valid address
		if len(addr) < 5 {
			continue
		}
		pdAddrs = append(pdAddrs, strings.Split(addr, ",")...)
	}
	return removeDuplicates(pdAddrs)
}

func buildBinPathsOpts(ms bool) string {
	opts := []string{
		"--pd.binpath ./bin/pd-server",
		"--kv.binpath ./third_bin/tikv-server",
		"--db.binpath ./third_bin/tidb-server",
		"--tiflash.binpath ./third_bin/tiflash",
	}

	if ms {
		opts = append(opts,
			"--tso.binpath ./bin/pd-server",
			"--scheduling.binpath ./bin/pd-server",
		)
	}

	return strings.Join(opts, " ")
}
