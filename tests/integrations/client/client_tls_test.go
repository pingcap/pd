// Copyright 2020 TiKV Project Authors.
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

package client_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/transport"
	"google.golang.org/grpc"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	"github.com/pingcap/kvproto/pkg/pdpb"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"github.com/tikv/pd/pkg/utils/grpcutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/netutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/server"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

var certScript = strings.Join([]string{".", "cert_opt.sh"}, string(filepath.Separator))

func newTLSWatchTestServer(t *testing.T) *server.Server {
	t.Helper()
	re := require.New(t)
	certPath := t.TempDir()
	generateCerts(re, certPath)
	tlsInfo := buildTLSInfo(certPath, "pd-server")
	cluster, err := tests.NewTestCluster(t.Context(), 1, func(conf *config.Config, _ string) {
		conf.Security.TLSConfig = grpcutil.TLSConfig{KeyPath: tlsInfo.KeyFile, CertPath: tlsInfo.CertFile, CAPath: tlsInfo.TrustedCAFile}
		conf.AdvertiseClientUrls = strings.ReplaceAll(conf.AdvertiseClientUrls, "http", "https")
		conf.ClientUrls = strings.ReplaceAll(conf.ClientUrls, "http", "https")
		conf.AdvertisePeerUrls = strings.ReplaceAll(conf.AdvertisePeerUrls, "http", "https")
		conf.PeerUrls = strings.ReplaceAll(conf.PeerUrls, "http", "https")
		conf.InitialCluster = strings.ReplaceAll(conf.InitialCluster, "http", "https")
	})
	re.NoError(err)
	t.Cleanup(cluster.Destroy)
	re.NoError(cluster.RunInitialServers())
	name := cluster.WaitLeader()
	re.NotEmpty(name)
	re.NoError(cluster.GetServer(name).BootstrapCluster())
	return cluster.GetServer(name).GetServer()
}

type watchResponseWriter struct {
	http.ResponseWriter
	started  chan struct{}
	finished chan struct{}
	once     *sync.Once
	active   *atomic.Int32
}

func (w *watchResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *watchResponseWriter) Flush() { w.ResponseWriter.(http.Flusher).Flush() }

func (w *watchResponseWriter) Write(data []byte) (int, error) {
	w.active.Add(1)
	defer w.active.Add(-1)
	observed := false
	if len(data) > 64<<10 {
		w.once.Do(func() {
			observed = true
			close(w.started)
		})
	}
	if observed {
		defer close(w.finished)
	}
	return w.ResponseWriter.Write(data)
}

type pausedReadConn struct {
	net.Conn
	paused    atomic.Bool
	blocked   chan struct{}
	closed    chan struct{}
	readOnce  sync.Once
	closeOnce sync.Once
}

func (c *pausedReadConn) Read(p []byte) (int, error) {
	if c.paused.Load() {
		c.readOnce.Do(func() { close(c.blocked) })
		<-c.closed
		return 0, net.ErrClosed
	}
	return c.Conn.Read(p)
}

func (c *pausedReadConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func TestTLSWatchServerClose(t *testing.T) {
	for _, method := range []string{"idle", "/keyspacepb.Keyspace/WatchKeyspaces", "/pdpb.PD/WatchGlobalConfig", "/meta_storagepb.MetaStorage/Watch", "socket"} {
		t.Run(method, func(t *testing.T) {
			re := require.New(t)
			watchMethod := method
			if method == "socket" {
				watchMethod = "/pdpb.PD/WatchGlobalConfig"
			}
			started, finished := make(chan struct{}), make(chan struct{})
			var once sync.Once
			var active atomic.Int32
			const point = "github.com/tikv/pd/pkg/utils/grpcutil/watchHTTPResponseWriter"
			re.NoError(failpoint.EnableCall(point, func(path string, writer *http.ResponseWriter) {
				if path == watchMethod {
					*writer = &watchResponseWriter{ResponseWriter: *writer, started: started, finished: finished, once: &once, active: &active}
				}
			}))
			t.Cleanup(func() { re.NoError(failpoint.Disable(point)) })
			srv := newTLSWatchTestServer(t)
			tlsConfig, err := srv.GetConfig().Security.ToClientTLSConfig()
			re.NoError(err)
			// Fixed flow-control windows keep large responses blocked until read.
			dialOptions := []grpc.DialOption{grpc.WithStaticStreamWindowSize(64 << 10), grpc.WithStaticConnWindowSize(1 << 20)}
			var socket atomic.Pointer[pausedReadConn]
			if method == "socket" {
				// All test responses fit these windows, so only the paused TCP reader
				// can block the response writer.
				dialOptions = []grpc.DialOption{
					grpc.WithStaticStreamWindowSize(64 << 20), grpc.WithStaticConnWindowSize(256 << 20),
					grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
						conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
						if err != nil {
							return nil, err
						}
						if err := conn.(*net.TCPConn).SetReadBuffer(1024); err != nil {
							_ = conn.Close()
							return nil, err
						}
						paused := &pausedReadConn{Conn: conn, blocked: make(chan struct{}), closed: make(chan struct{})}
						socket.Store(paused)
						return paused, nil
					}),
				}
			}
			conn, err := grpcutil.GetClientConn(t.Context(), srv.GetAddr(), tlsConfig, dialOptions...)
			re.NoError(err)
			defer conn.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			value := "value"
			if method != "idle" {
				value = strings.Repeat("x", 1<<20)
			}
			key := globalConfigPath + "tls-shutdown"
			put, err := srv.GetClient().Put(ctx, key, value)
			re.NoError(err)
			metaKey := "/ms/watch/tls-shutdown"
			metaPut, err := srv.GetClient().Put(ctx, metaKey, value)
			re.NoError(err)
			meta := &keyspacepb.KeyspaceMeta{
				Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42}, Name: "tls-shutdown", State: keyspacepb.KeyspaceState_ENABLED,
				Config: map[string]string{"watch-test-payload": value},
			}
			data, err := meta.Marshal()
			re.NoError(err)
			_, err = srv.GetClient().Put(ctx, keypath.KeyspaceMetaPath(meta.GetId()), string(data))
			re.NoError(err)
			keyspaces, err := keyspacepb.NewKeyspaceClient(conn).WatchKeyspaces(ctx, &keyspacepb.WatchKeyspacesRequest{Header: testutil.NewRequestHeader(keypath.ClusterID())})
			re.NoError(err)
			configs, err := pdpb.NewPDClient(conn).WatchGlobalConfig(ctx, &pdpb.WatchGlobalConfigRequest{ConfigPath: globalConfigPath, Revision: put.Header.Revision})
			re.NoError(err)
			metas, err := meta_storagepb.NewMetaStorageClient(conn).Watch(ctx, &meta_storagepb.WatchRequest{Key: []byte(metaKey), StartRevision: metaPut.Header.Revision})
			re.NoError(err)
			streams := []struct {
				method  string
				stream  grpc.ClientStream
				message any
			}{
				{"/keyspacepb.Keyspace/WatchKeyspaces", keyspaces, &keyspacepb.WatchKeyspacesResponse{}},
				{"/pdpb.PD/WatchGlobalConfig", configs, &pdpb.WatchGlobalConfigResponse{}},
				{"/meta_storagepb.MetaStorage/Watch", metas, &meta_storagepb.WatchResponse{}},
			}
			if method == "socket" {
				socket.Load().paused.Store(true)
				for range 32 {
					_, err := srv.GetClient().Put(ctx, key, value)
					re.NoError(err)
				}
				select {
				case <-socket.Load().blocked:
				case <-ctx.Done():
					t.Fatal("TLS socket reader did not pause")
				}
			}
			if method == "idle" {
				for _, stream := range streams {
					re.NoError(stream.stream.RecvMsg(stream.message))
				}
				re.NotEmpty(streams[0].message.(*keyspacepb.WatchKeyspacesResponse).Keyspaces)
				configResponse := streams[1].message.(*pdpb.WatchGlobalConfigResponse)
				re.GreaterOrEqual(configResponse.Revision, put.Header.Revision)
				re.Len(configResponse.Changes, 1)
				re.Equal([]byte(value), configResponse.Changes[0].Payload)
				metaResponse := streams[2].message.(*meta_storagepb.WatchResponse)
				re.Len(metaResponse.Events, 1)
				re.Equal([]byte(value), metaResponse.Events[0].Kv.Value)
			} else {
				select {
				case <-started:
				case <-ctx.Done():
					t.Fatal("TLS watch did not enter the large response write")
				}
				if method == "socket" {
					re.Eventually(func() bool { return active.Load() > 0 }, 5*time.Second, time.Millisecond)
					select {
					case <-socket.Load().closed:
						t.Fatal("TLS socket closed before Server.Close")
					case <-time.After(100 * time.Millisecond):
						re.Positive(active.Load(), "paused TCP reader did not keep the response write blocked")
					}
				} else {
					select {
					case <-finished:
						t.Fatal("large response write completed without client reads")
					case <-time.After(100 * time.Millisecond):
					}
				}
			}
			closed := make(chan struct{})
			closeTimeout := 10 * time.Second
			if method == "socket" {
				closeTimeout = srv.GetMember().Etcd().Server.Cfg.ReqTimeout() + 5*time.Second
			}
			go func() {
				srv.Close()
				close(closed)
			}()
			select {
			case <-closed:
			case <-time.After(closeTimeout):
				cancel()
				select {
				case <-closed:
				case <-time.After(5 * time.Second):
					t.Fatal("Server.Close did not finish after client cancellation")
				}
				t.Fatal("live TLS watch streams blocked Server.Close")
			}
			re.NoError(ctx.Err())
			if method == "socket" {
				re.Zero(active.Load(), "TLS response writer survived Server.Close")
				return
			}
			if method != "idle" {
				select {
				case <-finished:
				default:
					t.Fatal("TLS response writer survived Server.Close")
				}
			}
			for _, stream := range streams {
				if method == stream.method {
					re.Error(stream.stream.RecvMsg(stream.message))
					continue
				}
				for err = nil; err == nil; {
					err = stream.stream.RecvMsg(stream.message)
				}
				re.Error(err)
			}
			re.NoError(ctx.Err())
		})
	}
}

// TestTLSReloadAtomicReplace ensures server reloads expired/valid certs
// when all certs are atomically replaced by directory renaming.
// And expects server to reject client requests, and vice versa.
func TestTLSReloadAtomicReplace(t *testing.T) {
	re := require.New(t)

	certPath := t.TempDir()
	certExpiredPath := t.TempDir()
	generateCerts(re, certPath)
	generateCerts(re, certExpiredPath)
	testTLSInfo := buildTLSInfo(certPath, "pd-server")
	testTLSInfoExpired := buildTLSInfo(certExpiredPath, "pd-server")
	testClientTLSInfo := buildTLSInfo(certPath, "client")

	ctx := t.Context()
	tmpDir := t.TempDir()
	re.NoError(os.RemoveAll(tmpDir))

	certsDir := t.TempDir()

	certsDirExp := t.TempDir()

	cloneFunc := func() transport.TLSInfo {
		tlsInfo, terr := copyTLSFiles(testTLSInfo, certsDir)
		re.NoError(terr)
		_, err := copyTLSFiles(testTLSInfoExpired, certsDirExp)
		re.NoError(err)
		return tlsInfo
	}
	replaceFunc := func() {
		err := os.Rename(certsDir, tmpDir)
		re.NoError(err)
		err = os.Rename(certsDirExp, certsDir)
		re.NoError(err)
		// after rename,
		// 'certsDir' contains expired certs
		// 'tmpDir' contains valid certs
		// 'certsDirExp' does not exist
	}
	revertFunc := func() {
		err := os.Rename(tmpDir, certsDirExp)
		re.NoError(err)

		err = os.Rename(certsDir, tmpDir)
		re.NoError(err)

		err = os.Rename(certsDirExp, certsDir)
		re.NoError(err)
	}
	testTLSReload(ctx, re, testClientTLSInfo, cloneFunc, replaceFunc, revertFunc)
}

func buildTLSInfo(path, name string) transport.TLSInfo {
	return transport.TLSInfo{
		KeyFile:       strings.Join([]string{path, name + "-key.pem"}, string(filepath.Separator)),
		CertFile:      strings.Join([]string{path, name + ".pem"}, string(filepath.Separator)),
		TrustedCAFile: strings.Join([]string{path, "ca.pem"}, string(filepath.Separator)),
	}
}

func generateCerts(re *require.Assertions, path string) {
	err := exec.Command(certScript, "generate", path).Run()
	re.NoError(err)
}

func testTLSReload(
	ctx context.Context,
	re *require.Assertions,
	testClientTLSInfo transport.TLSInfo,
	cloneFunc func() transport.TLSInfo,
	replaceFunc func(),
	revertFunc func()) {
	tlsInfo := cloneFunc()
	// 1. start cluster with valid certs
	clus, err := tests.NewTestCluster(ctx, 1, func(conf *config.Config, _ string) {
		conf.Security.TLSConfig = grpcutil.TLSConfig{
			KeyPath:  tlsInfo.KeyFile,
			CertPath: tlsInfo.CertFile,
			CAPath:   tlsInfo.TrustedCAFile,
		}
		conf.AdvertiseClientUrls = strings.ReplaceAll(conf.AdvertiseClientUrls, "http", "https")
		conf.ClientUrls = strings.ReplaceAll(conf.ClientUrls, "http", "https")
		conf.AdvertisePeerUrls = strings.ReplaceAll(conf.AdvertisePeerUrls, "http", "https")
		conf.PeerUrls = strings.ReplaceAll(conf.PeerUrls, "http", "https")
		conf.InitialCluster = strings.ReplaceAll(conf.InitialCluster, "http", "https")
	})
	re.NoError(err)
	defer clus.Destroy()
	err = clus.RunInitialServers()
	re.NoError(err)
	clus.WaitLeader()

	testServers := clus.GetServers()
	endpoints := make([]string, 0, len(testServers))
	for _, s := range testServers {
		endpoints = append(endpoints, s.GetConfig().AdvertiseClientUrls)
		tlsConfig, err := s.GetConfig().Security.ToClientTLSConfig()
		re.NoError(err)
		httpClient := &http.Client{
			Transport: &http.Transport{
				DisableKeepAlives: true,
				TLSClientConfig:   tlsConfig,
			},
		}
		re.True(netutil.IsEnableHTTPS(httpClient))
	}
	// 2. concurrent client dialing while certs become expired
	errc := make(chan error, 1)
	go func() {
		for {
			dctx, dcancel := context.WithTimeout(ctx, time.Second)
			cli, err := pd.NewClientWithContext(dctx,
				caller.TestComponent,
				endpoints, pd.SecurityOption{
					CAPath:   testClientTLSInfo.TrustedCAFile,
					CertPath: testClientTLSInfo.CertFile,
					KeyPath:  testClientTLSInfo.KeyFile,
				}, opt.WithGRPCDialOptions(grpc.WithBlock())) //nolint:staticcheck
			if err != nil {
				errc <- err
				dcancel()
				return
			}
			cli.Close()
			dcancel()
		}
	}()

	// 3. replace certs with expired ones
	replaceFunc()

	// 4. expect dial time-out when loading expired certs
	select {
	case cerr := <-errc:
		re.Contains(cerr.Error(), "failed to get cluster id")
	case <-time.After(5 * time.Second):
		re.FailNow("failed to receive dial timeout error")
	}

	// 5. replace expired certs back with valid ones
	revertFunc()

	// 6. new requests should trigger listener to reload valid certs
	dctx, dcancel := context.WithTimeout(ctx, 5*time.Second)
	cli, err := pd.NewClientWithContext(dctx,
		caller.TestComponent,
		endpoints, pd.SecurityOption{
			CAPath:   testClientTLSInfo.TrustedCAFile,
			CertPath: testClientTLSInfo.CertFile,
			KeyPath:  testClientTLSInfo.KeyFile,
		}, opt.WithGRPCDialOptions(grpc.WithBlock())) //nolint:staticcheck
	re.NoError(err)
	dcancel()
	cli.Close()

	// 7. test use raw bytes to init tls config
	caData, certData, keyData := loadTLSContent(re,
		testClientTLSInfo.TrustedCAFile, testClientTLSInfo.CertFile, testClientTLSInfo.KeyFile)
	ctx1, cancel1 := context.WithTimeout(ctx, 2*time.Second)
	cli, err = pd.NewClientWithContext(ctx1,
		caller.TestComponent,
		endpoints, pd.SecurityOption{
			SSLCABytes:   caData,
			SSLCertBytes: certData,
			SSLKEYBytes:  keyData,
		}, opt.WithGRPCDialOptions(grpc.WithBlock())) //nolint:staticcheck
	re.NoError(err)
	defer cli.Close()
	cancel1()
}

func loadTLSContent(re *require.Assertions, caPath, certPath, keyPath string) (caData, certData, keyData []byte) {
	var err error
	caData, err = os.ReadFile(caPath)
	re.NoError(err)
	certData, err = os.ReadFile(certPath)
	re.NoError(err)
	keyData, err = os.ReadFile(keyPath)
	re.NoError(err)
	return
}

// copyTLSFiles clones certs files to dst directory.
func copyTLSFiles(ti transport.TLSInfo, dst string) (transport.TLSInfo, error) {
	ci := transport.TLSInfo{
		KeyFile:        filepath.Join(dst, "pd-server-key.pem"),
		CertFile:       filepath.Join(dst, "pd-server.pem"),
		TrustedCAFile:  filepath.Join(dst, "ca.pem"),
		ClientCertAuth: ti.ClientCertAuth,
	}
	if err := copyFile(ti.KeyFile, ci.KeyFile); err != nil {
		return transport.TLSInfo{}, err
	}
	if err := copyFile(ti.CertFile, ci.CertFile); err != nil {
		return transport.TLSInfo{}, err
	}
	if err := copyFile(ti.TrustedCAFile, ci.TrustedCAFile); err != nil {
		return transport.TLSInfo{}, err
	}
	return ci, nil
}

func copyFile(src, dst string) error {
	f, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() {
		if err := f.Close(); err != nil {
			fmt.Printf("Error closing file: %s\n", err)
		}
	}()

	w, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer w.Close()

	if _, err = io.Copy(w, f); err != nil {
		return err
	}
	return w.Sync()
}

func TestMultiCN(t *testing.T) {
	re := require.New(t)

	certPath := t.TempDir()
	generateCerts(re, certPath)
	testTLSInfo := buildTLSInfo(certPath, "pd-server")
	testClientTLSInfo := buildTLSInfo(certPath, "client")
	testTiDBClientTLSInfo := buildTLSInfo(certPath, "tidb-client")

	ctx := t.Context()

	clus, err := tests.NewTestCluster(ctx, 1, func(conf *config.Config, _ string) {
		conf.Security.TLSConfig = grpcutil.TLSConfig{
			KeyPath:        testTLSInfo.KeyFile,
			CertPath:       testTLSInfo.CertFile,
			CAPath:         testTLSInfo.TrustedCAFile,
			CertAllowedCNs: []string{"tidb", "pd-server"},
		}
		conf.AdvertiseClientUrls = strings.ReplaceAll(conf.AdvertiseClientUrls, "http", "https")
		conf.ClientUrls = strings.ReplaceAll(conf.ClientUrls, "http", "https")
		conf.AdvertisePeerUrls = strings.ReplaceAll(conf.AdvertisePeerUrls, "http", "https")
		conf.PeerUrls = strings.ReplaceAll(conf.PeerUrls, "http", "https")
		conf.InitialCluster = strings.ReplaceAll(conf.InitialCluster, "http", "https")
	})
	re.NoError(err)
	defer clus.Destroy()
	err = clus.RunInitialServers()
	re.NoError(err)
	clus.WaitLeader()

	testServers := clus.GetServers()
	endpoints := make([]string, 0, len(testServers))
	for _, s := range testServers {
		endpoints = append(endpoints, s.GetConfig().AdvertiseClientUrls)
	}

	// cn TiDB is allowed
	re.NoError(testAllowedCN(ctx, endpoints, testTiDBClientTLSInfo))

	// cn client is not allowed
	re.Error(testAllowedCN(ctx, endpoints, testClientTLSInfo))
}

func TestClientCertAllowedCN(t *testing.T) {
	re := require.New(t)
	certPath := t.TempDir()
	generateCerts(re, certPath)
	serverTLSInfo := buildTLSInfo(certPath, "pd-server")

	testCases := []struct {
		name          string
		legacyCNs     []string
		clientCNs     []string
		allowClient   bool
		allowTiDB     bool
		enableGateway bool
	}{
		{name: "legacy unrestricted", allowClient: true, allowTiDB: true, enableGateway: true},
		{name: "legacy gateway disabled", allowClient: true, allowTiDB: true},
		{name: "explicit empty list", clientCNs: []string{}, allowClient: true, allowTiDB: true, enableGateway: true},
		{name: "legacy single CN", legacyCNs: []string{"pd-server"}, allowClient: true, allowTiDB: true, enableGateway: true},
		{name: "legacy multiple CNs", legacyCNs: []string{"pd-server", "tidb"}, allowTiDB: true},
		{name: "explicit single CN", clientCNs: []string{"pd-server"}},
		{name: "explicit overrides legacy", legacyCNs: []string{"pd-server", "client"}, clientCNs: []string{"pd-server"}},
		{name: "explicit multiple CNs", legacyCNs: []string{"pd-server"}, clientCNs: []string{"pd-server", "tidb"}, allowTiDB: true},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			clus, err := tests.NewTestCluster(ctx, 1, func(conf *config.Config, _ string) {
				conf.Security.TLSConfig = grpcutil.TLSConfig{
					KeyPath:        serverTLSInfo.KeyFile,
					CertPath:       serverTLSInfo.CertFile,
					CAPath:         serverTLSInfo.TrustedCAFile,
					CertAllowedCNs: testCase.legacyCNs,
				}
				conf.Security.ClientCertAllowedCNs = testCase.clientCNs
				conf.EnableGRPCGateway = testCase.enableGateway
				conf.AdvertiseClientUrls = strings.ReplaceAll(conf.AdvertiseClientUrls, "http", "https")
				conf.ClientUrls = strings.ReplaceAll(conf.ClientUrls, "http", "https")
				conf.AdvertisePeerUrls = strings.ReplaceAll(conf.AdvertisePeerUrls, "http", "https")
				conf.PeerUrls = strings.ReplaceAll(conf.PeerUrls, "http", "https")
				conf.InitialCluster = strings.ReplaceAll(conf.InitialCluster, "http", "https")
			})
			re.NoError(err)
			defer clus.Destroy()
			var endpoints []string
			for _, server := range clus.GetServers() {
				endpoints = append(endpoints, server.GetConfig().AdvertiseClientUrls)
			}
			re.NoError(clus.RunInitialServers())
			clus.WaitLeader()

			for _, phase := range []string{"initial", "restarted"} {
				if phase == "restarted" {
					server := clus.GetLeaderServer()
					re.NoError(server.Stop())
					re.NoError(server.Run())
					clus.WaitLeader()
				}
				for _, client := range []struct {
					name    string
					allowed bool
				}{
					{name: "pd-server", allowed: true},
					{name: "client", allowed: testCase.allowClient},
					{name: "tidb-client", allowed: testCase.allowTiDB},
				} {
					t.Run(phase+"/"+client.name, func(t *testing.T) {
						re := require.New(t)
						clientTLSInfo := buildTLSInfo(certPath, client.name)
						err := testAllowedCN(ctx, endpoints, clientTLSInfo)
						if client.allowed {
							re.NoError(err)
						} else {
							re.Error(err)
						}

						tlsConfig, err := clientTLSInfo.ClientConfig()
						re.NoError(err)
						transport := &http.Transport{TLSClientConfig: tlsConfig}
						t.Cleanup(transport.CloseIdleConnections)
						httpClient := &http.Client{Transport: transport, Timeout: 3 * time.Second}
						for _, requestCase := range []struct {
							method string
							path   string
							body   string
						}{
							{method: http.MethodGet, path: "/health"},
							{method: http.MethodPost, path: "/v3/kv/range", body: `{"key":"Zm9v"}`},
							{method: http.MethodPost, path: "/v3/cluster/member/list", body: `{}`},
							{method: http.MethodPost, path: "/v3/maintenance/status", body: `{}`},
						} {
							request, err := http.NewRequestWithContext(ctx, requestCase.method, endpoints[0]+requestCase.path, strings.NewReader(requestCase.body))
							re.NoError(err)
							response, err := httpClient.Do(request)
							if !client.allowed {
								if response != nil {
									re.NoError(response.Body.Close())
								}
								re.Error(err, requestCase.path)
								continue
							}
							re.NoError(err, requestCase.path)
							body, err := io.ReadAll(response.Body)
							re.NoError(response.Body.Close())
							re.NoError(err)
							if !testCase.enableGateway && requestCase.path != "/health" {
								re.Equal(http.StatusNotFound, response.StatusCode)
								continue
							}
							re.Equal(http.StatusOK, response.StatusCode, "%s: %s", requestCase.path, body)
							if requestCase.path != "/health" {
								var result struct {
									Header json.RawMessage `json:"header"`
								}
								re.NoError(json.Unmarshal(body, &result))
								re.NotEmpty(result.Header)
							}
						}
					})
				}
			}
		})
	}
}

func testAllowedCN(ctx context.Context, endpoints []string, tls transport.TLSInfo) error {
	ctx1, cancel1 := context.WithTimeout(ctx, 3*time.Second)
	defer cancel1()
	cli, err := pd.NewClientWithContext(ctx1,
		caller.TestComponent,
		endpoints, pd.SecurityOption{
			CAPath:   tls.TrustedCAFile,
			CertPath: tls.CertFile,
			KeyPath:  tls.KeyFile,
		}, opt.WithGRPCDialOptions(grpc.WithBlock())) //nolint:staticcheck
	if err != nil {
		return err
	}
	defer cli.Close()
	_, err = cli.GetAllMembers(ctx1)
	return err
}
