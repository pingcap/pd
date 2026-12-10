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
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

type member struct {
	name      string
	clientURL string
	peerURL   string
	cmd       *exec.Cmd
	done      chan struct{}
	exitErr   error // Written before closing done; read only after done closes.
}

type cluster struct {
	binary   string
	dir      string
	interval time.Duration
	http     *http.Client
	members  []*member
}

func newCluster(binary, dir string, interval time.Duration) (*cluster, error) {
	c := &cluster{binary: binary, dir: dir, interval: interval, http: &http.Client{
		Transport: &http.Transport{ // Local probes must not go through environment proxies.
			MaxIdleConnsPerHost: 2,
		},
	}}
	// Reserve all six ports together so client and peer ports cannot collide.
	listeners := make([]net.Listener, 0, 6)
	defer func() {
		for _, listener := range listeners {
			_ = listener.Close()
		}
	}()
	for range 3 {
		m := &member{name: fmt.Sprintf("pd-%d", len(c.members)+1)}
		for _, address := range []*string{&m.clientURL, &m.peerURL} {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				return nil, err
			}
			listeners = append(listeners, listener)
			*address = "http://" + listener.Addr().String()
		}
		c.members = append(c.members, m)
	}
	return c, nil
}

func (c *cluster) urls() []string {
	urls := make([]string, 0, len(c.members))
	for _, m := range c.members {
		urls = append(urls, m.clientURL)
	}
	return urls
}

func (c *cluster) start(m *member) error {
	initial := make([]string, 0, len(c.members))
	for _, peer := range c.members {
		initial = append(initial, peer.name+"="+peer.peerURL)
	}
	output, err := os.OpenFile(filepath.Join(c.dir, m.name+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	// All addresses and data directories belong to this newly created cluster.
	cmd := exec.Command(c.binary, // #nosec G204
		"--name="+m.name,
		"--data-dir="+filepath.Join(c.dir, m.name),
		"--client-urls="+m.clientURL, "--advertise-client-urls="+m.clientURL,
		"--peer-urls="+m.peerURL, "--advertise-peer-urls="+m.peerURL,
		"--initial-cluster="+strings.Join(initial, ","),
		"--log-level=info",
	)
	cmd.Stdout, cmd.Stderr = output, output
	if err = cmd.Start(); err != nil {
		return errors.Join(err, output.Close())
	}
	m.cmd, m.done, m.exitErr = cmd, make(chan struct{}), nil
	go func() {
		m.exitErr = errors.Join(cmd.Wait(), output.Close())
		close(m.done)
	}()
	return nil
}

func (m *member) kill() error {
	if err := m.checkRunning(); err != nil {
		return err
	}
	if err := m.cmd.Process.Kill(); err != nil {
		return err
	}
	<-m.done
	return nil // A nonzero exit is expected after SIGKILL.
}

func (m *member) checkRunning() error {
	if m.cmd == nil {
		return fmt.Errorf("member %s has not started", m.name)
	}
	select {
	case <-m.done:
		return fmt.Errorf("member %s exited unexpectedly: %v", m.name, m.exitErr)
	default:
		return nil
	}
}

func (c *cluster) close() error {
	var errs []error
	for _, m := range c.members {
		if m.cmd == nil {
			continue
		}
		select {
		case <-m.done:
			continue
		default:
		}
		if err := m.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			errs = append(errs, err)
		}
		<-m.done
	}
	c.http.CloseIdleConnections()
	return errors.Join(errs...)
}

func (c *cluster) request(ctx context.Context, m *member, path string, result any) error {
	method := http.MethodGet
	if strings.HasPrefix(path, "/leader/transfer/") {
		method = http.MethodPost
	}
	if method == http.MethodGet {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 500*time.Millisecond)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, method, m.clientURL+"/pd/api/v1"+path, http.NoBody)
	if err != nil {
		return err
	}
	// Read each member locally rather than forwarding observations to an old leader.
	if method == http.MethodGet {
		req.Header.Set("PD-Allow-follower-handle", "true")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s %s: HTTP %d", m.name, path, resp.StatusCode)
	}
	if result != nil {
		return json.NewDecoder(resp.Body).Decode(result)
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

func (c *cluster) waitLeader(ctx context.Context, old, target string, timeout time.Duration) (*member, error) {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		for _, m := range c.members {
			if m.name == old {
				continue
			}
			var leader struct {
				Name string `json:"name"`
			}
			// Require the prospective leader itself to report its own identity.
			if err := c.request(waitCtx, m, "/leader", &leader); err == nil && leader.Name == m.name &&
				(target == "" || leader.Name == target) {
				return m, nil
			}
		}
		if err := pause(waitCtx, c.interval); err != nil {
			return nil, fmt.Errorf("wait for leader (old=%s target=%s): %w", old, target, err)
		}
	}
}

func (c *cluster) waitHealthy(ctx context.Context, timeout time.Duration) error {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		for _, m := range c.members {
			if err := m.checkRunning(); err != nil {
				return err
			}
		}
		var health []struct {
			Health bool `json:"health"`
		}
		if err := c.request(waitCtx, c.members[0], "/health", &health); err == nil && len(health) == len(c.members) {
			allHealthy := true
			for _, h := range health {
				allHealthy = allHealthy && h.Health
			}
			if allHealthy {
				_, err = c.waitLeader(waitCtx, "", "", timeout)
				return err
			}
		}
		if err := pause(waitCtx, 100*time.Millisecond); err != nil {
			return fmt.Errorf("wait for three healthy members: %w", err)
		}
	}
}

func pause(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
