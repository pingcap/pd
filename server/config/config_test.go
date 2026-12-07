// Copyright 2017 TiKV Project Authors.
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

package config

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/ratelimit"
	sc "github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/utils/configutil"
	"github.com/tikv/pd/pkg/utils/jsonutil"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

func TestRedactInfoLogDefault(t *testing.T) {
	re := require.New(t)
	for _, tc := range []struct {
		data     string
		expected logutil.RedactInfoLogType
	}{
		{"", logutil.RedactInfoLogON},
		{"[security]\nredact-info-log = false", logutil.RedactInfoLogOFF},
	} {
		cfg := NewConfig()
		meta, err := toml.Decode(tc.data, cfg)
		re.NoError(err)
		re.NoError(cfg.Adjust(&meta, false))
		re.Equal(tc.expected, cfg.Security.RedactInfoLog, tc.data)
	}
}

func TestGRPCGatewayDefault(t *testing.T) {
	for _, tc := range []struct {
		name     string
		setting  string
		expected bool
	}{
		{name: "default"},
		{name: "enabled", setting: "enable-grpc-gateway = true", expected: true},
		{name: "disabled", setting: "enable-grpc-gateway = false"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			cfg := NewConfig()
			meta, err := toml.Decode(tc.setting, cfg)
			re.NoError(err)
			re.NoError(cfg.Adjust(&meta, false))
			re.Equal(tc.expected, cfg.EnableGRPCGateway)
		})
	}
}

func TestTLS(t *testing.T) {
	re := require.New(t)
	cfg := NewConfig()
	tls, err := cfg.Security.ToClientTLSConfig()
	re.NoError(err)
	re.Nil(tls)
}

func TestClientCertAllowedCNValidation(t *testing.T) {
	testCases := []struct {
		name          string
		clientURLs    string
		clientCNs     string
		legacyCNs     string
		gateway       bool
		omitGateway   bool
		missing       string
		wantErr       string
		wantClientCNs []string
		wantPeerCNs   []string
	}{
		{name: "https", clientURLs: "https://127.0.0.1:2379", wantClientCNs: []string{"pd-server"}},
		{name: "default gateway disabled", clientURLs: "https://127.0.0.1:2379", omitGateway: true, wantClientCNs: []string{"pd-server"}},
		{name: "multiple client CNs", clientURLs: "https://127.0.0.1:2379", clientCNs: `["pd-server", "tidb"]`, wantClientCNs: []string{"pd-server", "tidb"}},
		{
			name: "empty allowlist with legacy single CN", clientURLs: "https://127.0.0.1:2379",
			clientCNs: `[]`, legacyCNs: `["pd-server"]`, wantPeerCNs: []string{"pd-server"},
		},
		{
			name: "empty allowlist with legacy multiple CNs", clientURLs: "https://127.0.0.1:2379",
			clientCNs: `[]`, legacyCNs: `["pd-server", "tidb"]`,
			wantClientCNs: []string{"pd-server", "tidb"}, wantPeerCNs: []string{"pd-server", "tidb"},
		},
		{
			name: "client allowlist overrides legacy CNs", clientURLs: "https://127.0.0.1:2379",
			legacyCNs:     `["pd-server", "client"]`,
			wantClientCNs: []string{"pd-server"}, wantPeerCNs: []string{"pd-server", "client"},
		},
		{name: "gateway enabled", clientURLs: "https://127.0.0.1:2379", gateway: true, wantErr: "requires enable-grpc-gateway = false"},
		{name: "gateway enabled with multiple CNs", clientURLs: "https://127.0.0.1:2379", clientCNs: `["pd-server", "tidb"]`, gateway: true, wantErr: "requires enable-grpc-gateway = false"},
		{name: "empty allowlist with gateway enabled", clientURLs: "https://127.0.0.1:2379", clientCNs: `[]`, gateway: true},
		{name: "empty allowlist with gateway disabled", clientURLs: "https://127.0.0.1:2379", clientCNs: `[]`},
		{name: "empty CN", clientURLs: "https://127.0.0.1:2379", clientCNs: `[""]`, wantErr: "must not contain empty CNs"},
		{name: "mixed empty CN", clientURLs: "https://127.0.0.1:2379", clientCNs: `["pd-server", ""]`, wantErr: "must not contain empty CNs"},
		{name: "missing ca", clientURLs: "https://127.0.0.1:2379", missing: "cacert-path", wantErr: "requires cacert-path, cert-path and key-path"},
		{name: "missing certificate", clientURLs: "https://127.0.0.1:2379", missing: "cert-path", wantErr: "requires cacert-path, cert-path and key-path"},
		{name: "missing key", clientURLs: "https://127.0.0.1:2379", missing: "key-path", wantErr: "requires cacert-path, cert-path and key-path"},
		{name: "http", clientURLs: "http://127.0.0.1:2379", wantErr: "requires HTTPS client URLs"},
		{name: "mixed protocols", clientURLs: "https://127.0.0.1:2379,http://127.0.0.1:2381", wantErr: "requires HTTPS client URLs"},
		{name: "default http", wantErr: "requires HTTPS client URLs"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			re := require.New(t)
			clientCNs := testCase.clientCNs
			if clientCNs == "" {
				clientCNs = `["pd-server"]`
			}
			text := []string{fmt.Sprintf("client-urls = %q\n", testCase.clientURLs)}
			if !testCase.omitGateway {
				text = append(text, fmt.Sprintf("enable-grpc-gateway = %t\n", testCase.gateway))
			}
			text = append(text, fmt.Sprintf("[security]\nclient-cert-allowed-cn = %s\n", clientCNs))
			if testCase.legacyCNs != "" {
				text = append(text, fmt.Sprintf("cert-allowed-cn = %s\n", testCase.legacyCNs))
			}
			for _, key := range []string{"cacert-path", "cert-path", "key-path"} {
				if key != testCase.missing {
					text = append(text, fmt.Sprintf("%s = %q\n", key, "test.pem"))
				}
			}
			cfg := NewConfig()
			meta, err := toml.Decode(strings.Join(text, ""), cfg)
			re.NoError(err)
			re.Empty(meta.Undecoded())
			err = cfg.Adjust(&meta, false)
			if testCase.wantErr != "" {
				re.ErrorContains(err, testCase.wantErr)
				return
			}
			re.NoError(err)
			re.NoError(logutil.SetupLogger(&cfg.Log, &cfg.Logger, &cfg.LogProps, cfg.Security.RedactInfoLog))
			etcdCfg, err := cfg.GenEmbedEtcdConfig()
			re.NoError(err)
			re.Equal(testCase.gateway, etcdCfg.EnableGRPCGateway)
			re.Equal(testCase.wantClientCNs, etcdCfg.ClientTLSInfo.AllowedCNs)
			re.Equal(testCase.wantPeerCNs, etcdCfg.PeerTLSInfo.AllowedCNs)
		})
	}
}

func TestBadFormatJoinAddr(t *testing.T) {
	re := require.New(t)
	cfg := NewConfig()
	cfg.Join = "127.0.0.1:2379" // Wrong join addr without scheme.
	re.Error(cfg.Adjust(nil, false))
}

// TestJoinAddr covers that --join accepts the comma-separated endpoint list it
// is documented to take, and still rejects a list containing a bad endpoint.
func TestJoinAddr(t *testing.T) {
	testCases := []struct {
		name    string
		join    string
		wantErr bool
	}{
		{
			name: "single endpoint",
			join: "http://127.0.0.1:2379",
		},
		{
			name: "two endpoints",
			join: "http://127.0.0.1:2379,http://127.0.0.1:2381",
		},
		{
			name: "three endpoints with mixed schemes",
			join: "http://pd-0.pd-peer:2379,https://pd-1.pd-peer:2379,http://[::1]:2379",
		},
		{
			name: "peer service endpoints",
			join: "http://demo-pd-0.demo-pd-peer.demo.svc:2380,http://demo-pd-1.demo-pd-peer.demo.svc:2380",
		},
		{
			name:    "second endpoint has no scheme",
			join:    "http://127.0.0.1:2379,127.0.0.1:2381",
			wantErr: true,
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			re := require.New(t)
			cfg := NewConfig()
			cfg.Join = testCase.join
			err := cfg.Adjust(nil, false)
			if testCase.wantErr {
				re.Error(err)
				return
			}
			re.NoError(err)
		})
	}
}

func TestReloadConfig(t *testing.T) {
	re := require.New(t)
	opt, err := newTestScheduleOption()
	re.NoError(err)
	storage := storage.NewStorageWithMemoryBackend()
	scheduleCfg := opt.GetScheduleConfig()
	scheduleCfg.MaxSnapshotCount = 10
	opt.SetMaxReplicas(5)
	opt.GetPDServerConfig().UseRegionStorage = true
	re.NoError(opt.Persist(storage))

	newOpt, err := newTestScheduleOption()
	re.NoError(err)
	re.NoError(newOpt.Reload(storage))

	re.Equal(5, newOpt.GetMaxReplicas())
	re.Equal(uint64(10), newOpt.GetMaxSnapshotCount())
	re.Equal(int64(512), newOpt.GetMaxMovableHotPeerSize())
}

func TestReloadDefaultStoreLimit(t *testing.T) {
	re := require.New(t)
	oldAddPeer := sc.DefaultStoreLimit.GetDefaultStoreLimit(storelimit.AddPeer)
	oldRemovePeer := sc.DefaultStoreLimit.GetDefaultStoreLimit(storelimit.RemovePeer)
	defer func() {
		sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.AddPeer, oldAddPeer)
		sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.RemovePeer, oldRemovePeer)
	}()
	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.AddPeer, 15)
	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.RemovePeer, 15)

	opt, err := newTestScheduleOption()
	re.NoError(err)
	opt.GetScheduleConfig().StoreLimit[1] = sc.StoreLimitConfig{AddPeer: 10, RemovePeer: 20, TransferLeaderIn: 30}
	opt.GetScheduleConfig().StoreLimit[2] = sc.StoreLimitConfig{TransferLeaderIn: 0}
	opt.SetStoreLimit(1, storelimit.AddPeer, 40)
	re.Equal(sc.StoreLimitConfig{AddPeer: 40, RemovePeer: 20, TransferLeaderIn: 30}, opt.GetStoreLimit(1))
	opt.SetAllStoresLimit(storelimit.AddPeer, 60)
	re.Equal(sc.StoreLimitConfig{AddPeer: 60, RemovePeer: 20, TransferLeaderIn: 30}, opt.GetStoreLimit(1))
	re.Equal(sc.StoreLimitConfig{AddPeer: 60, RemovePeer: 15, TransferLeaderIn: storelimit.Unlimited}, opt.GetScheduleConfig().DefaultStoreLimit)

	storage := storage.NewStorageWithMemoryBackend()
	re.NoError(opt.Persist(storage))

	// Simulate a restarted process whose package-level default goes back to the built-in value.
	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.AddPeer, 15)
	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.RemovePeer, 15)
	newOpt, err := newTestScheduleOption()
	re.NoError(err)
	re.NoError(newOpt.Reload(storage))

	expected := sc.StoreLimitConfig{AddPeer: 60, RemovePeer: 15, TransferLeaderIn: storelimit.Unlimited}
	re.Equal(expected, newOpt.GetScheduleConfig().DefaultStoreLimit)
	re.Equal(expected, newOpt.GetStoreLimit(100))
	re.Equal(sc.StoreLimitConfig{AddPeer: 60, RemovePeer: 20, TransferLeaderIn: 30}, newOpt.GetStoreLimit(1))
	re.Zero(newOpt.GetStoreLimit(2).TransferLeaderIn)

	newOpt.SetStoreLimit(101, storelimit.RemovePeer, 70)
	re.Equal(sc.StoreLimitConfig{AddPeer: 60, RemovePeer: 70, TransferLeaderIn: storelimit.Unlimited}, newOpt.GetStoreLimit(101))

	cfg := newOpt.GetScheduleConfig().Clone()
	cfg.DefaultStoreLimit.AddPeer = 0
	newOpt.SetScheduleConfig(cfg)
	re.NoError(newOpt.Persist(storage))

	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.AddPeer, 15)
	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.RemovePeer, 15)
	reloadedOpt, err := newTestScheduleOption()
	re.NoError(err)
	re.NoError(reloadedOpt.Reload(storage))
	re.Equal(sc.StoreLimitConfig{AddPeer: 0, RemovePeer: 15, TransferLeaderIn: storelimit.Unlimited}, reloadedOpt.GetScheduleConfig().DefaultStoreLimit)
	re.Equal(sc.StoreLimitConfig{AddPeer: 0, RemovePeer: 15, TransferLeaderIn: storelimit.Unlimited}, reloadedOpt.GetStoreLimit(102))
}

func TestDefaultStoreLimitAdjust(t *testing.T) {
	re := require.New(t)
	oldAddPeer := sc.DefaultStoreLimit.GetDefaultStoreLimit(storelimit.AddPeer)
	oldRemovePeer := sc.DefaultStoreLimit.GetDefaultStoreLimit(storelimit.RemovePeer)
	oldTransferLeaderIn := sc.DefaultStoreLimit.GetDefaultStoreLimit(storelimit.TransferLeaderIn)
	defer func() {
		sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.AddPeer, oldAddPeer)
		sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.RemovePeer, oldRemovePeer)
		sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.TransferLeaderIn, oldTransferLeaderIn)
	}()
	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.AddPeer, 15)
	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.RemovePeer, 15)
	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.TransferLeaderIn, storelimit.Unlimited)

	cases := []struct {
		name   string
		config string
		expect sc.StoreLimitConfig
	}{
		{
			name: "preserve explicit zero",
			config: `
[schedule.default-store-limit]
add-peer = 0
remove-peer = 60
transfer-leader-in = 0
`,
			expect: sc.StoreLimitConfig{AddPeer: 0, RemovePeer: 60, TransferLeaderIn: 0},
		},
		{
			name: "store balance rate backfills undefined field",
			config: `
[schedule]
store-balance-rate = 50

[schedule.default-store-limit]
add-peer = 0
`,
			expect: sc.StoreLimitConfig{AddPeer: 0, RemovePeer: 50, TransferLeaderIn: storelimit.Unlimited},
		},
		{
			name: "explicit default store limit wins over store balance rate",
			config: `
[schedule]
store-balance-rate = 50

[schedule.default-store-limit]
add-peer = 60
remove-peer = 70
transfer-leader-in = 30
`,
			expect: sc.StoreLimitConfig{AddPeer: 60, RemovePeer: 70, TransferLeaderIn: 30},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			cfg := NewConfig()
			meta, err := toml.Decode(testCase.config, cfg)
			require.NoError(t, err)
			require.NoError(t, cfg.Adjust(&meta, false))
			require.Equal(t, testCase.expect, cfg.Schedule.DefaultStoreLimit)
		})
	}

	schedule := &sc.ScheduleConfig{}
	data := []byte(`{"store-balance-rate":50}`)
	re.NoError(json.Unmarshal(data, schedule))
	re.NoError(schedule.MigrateDeprecatedFlagsFromJSON(data))
	re.Equal(sc.StoreLimitConfig{AddPeer: 50, RemovePeer: 50, TransferLeaderIn: storelimit.Unlimited}, schedule.DefaultStoreLimit)

	schedule = &sc.ScheduleConfig{}
	data = []byte(`{"store-balance-rate":50,"default-store-limit":{"add-peer":0,"remove-peer":60}}`)
	re.NoError(json.Unmarshal(data, schedule))
	re.NoError(schedule.MigrateDeprecatedFlagsFromJSON(data))
	re.Equal(sc.StoreLimitConfig{AddPeer: 0, RemovePeer: 60, TransferLeaderIn: storelimit.Unlimited}, schedule.DefaultStoreLimit)

	for _, testCase := range []struct {
		name     string
		limit    map[string]float64
		expected float64
	}{
		{"omitted transfer limit", map[string]float64{"add-peer": 10, "remove-peer": 20}, 30},
		{"explicit zero", map[string]float64{"add-peer": 10, "remove-peer": 20, "transfer-leader-in": 0}, 0},
		{"explicit finite limit", map[string]float64{"add-peer": 10, "remove-peer": 20, "transfer-leader-in": 12}, 12},
		{"explicit unlimited", map[string]float64{"add-peer": 10, "remove-peer": 20, "transfer-leader-in": storelimit.Unlimited}, storelimit.Unlimited},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			re := require.New(t)
			cfg := NewConfig()
			re.NoError(cfg.Adjust(nil, false))
			cfg.Schedule.DefaultStoreLimit.TransferLeaderIn = 30
			cfg.Schedule.StoreLimit[2] = sc.StoreLimitConfig{AddPeer: 40, RemovePeer: 50, TransferLeaderIn: 60}
			updated, found, err := jsonutil.AddKeyValue(&cfg.Schedule, "store-limit", map[uint64]map[string]float64{1: testCase.limit})
			re.NoError(err)
			re.True(updated)
			re.True(found)
			re.NoError(cfg.Schedule.Validate())
			expected := sc.StoreLimitConfig{AddPeer: 10, RemovePeer: 20, TransferLeaderIn: testCase.expected}
			re.Equal(expected, cfg.Schedule.StoreLimit[1])
			re.Equal(sc.StoreLimitConfig{AddPeer: 40, RemovePeer: 50, TransferLeaderIn: 60}, cfg.Schedule.StoreLimit[2])

			data, err := json.Marshal(map[string]any{
				"default-store-limit": cfg.Schedule.DefaultStoreLimit,
				"store-limit":         map[uint64]map[string]float64{1: testCase.limit},
			})
			re.NoError(err)
			persisted := &sc.ScheduleConfig{}
			re.NoError(json.Unmarshal(data, persisted))
			re.NoError(persisted.MigrateDeprecatedFlagsFromJSON(data))
			re.Equal(expected, persisted.StoreLimit[1])
		})
	}
}

func TestStoreLimitPartialJSONUpdates(t *testing.T) {
	for _, testCase := range []struct {
		name     string
		data     string
		expected map[uint64]sc.StoreLimitConfig
	}{
		{"omitted store limits", `{"max-snapshot-count":64}`, nil},
		{"null store limits", `{"max-snapshot-count":64,"store-limit":null}`, nil},
		{"empty store limits", `{"max-snapshot-count":64,"store-limit":{}}`, map[uint64]sc.StoreLimitConfig{}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			re := require.New(t)
			// Tools decode into a zero-value config, without calling Adjust first.
			cfg := &sc.ScheduleConfig{}
			re.NoError(json.Unmarshal([]byte(testCase.data), cfg))
			re.Equal(testCase.expected, cfg.StoreLimit)

			existing := sc.StoreLimitConfig{AddPeer: 10, RemovePeer: 20, TransferLeaderIn: 300}
			cfg.StoreLimit = map[uint64]sc.StoreLimitConfig{1: existing}
			re.NoError(json.Unmarshal([]byte(testCase.data), cfg))
			re.Equal(map[uint64]sc.StoreLimitConfig{1: existing}, cfg.StoreLimit)
		})
	}

	for _, testCase := range []struct {
		name     string
		data     string
		expected sc.StoreLimitConfig
	}{
		{"legacy peer update", `{"add-peer":30,"remove-peer":40}`, sc.StoreLimitConfig{AddPeer: 30, RemovePeer: 40, TransferLeaderIn: 300}},
		{"leader update", `{"transfer-leader-in":120}`, sc.StoreLimitConfig{AddPeer: 10, RemovePeer: 20, TransferLeaderIn: 120}},
		{"zero", `{"transfer-leader-in":0}`, sc.StoreLimitConfig{AddPeer: 10, RemovePeer: 20}},
		{"unlimited", `{"transfer-leader-in":100000000}`, sc.StoreLimitConfig{AddPeer: 10, RemovePeer: 20, TransferLeaderIn: storelimit.Unlimited}},
		{"case insensitive", `{"TRANSFER-LEADER-IN":120}`, sc.StoreLimitConfig{AddPeer: 10, RemovePeer: 20, TransferLeaderIn: 120}},
		{"null field", `{"transfer-leader-in":null}`, sc.StoreLimitConfig{AddPeer: 10, RemovePeer: 20, TransferLeaderIn: 300}},
		{"empty entry", `{}`, sc.StoreLimitConfig{AddPeer: 10, RemovePeer: 20, TransferLeaderIn: 300}},
		{"null entry", `null`, sc.StoreLimitConfig{AddPeer: 10, RemovePeer: 20, TransferLeaderIn: 300}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			re := require.New(t)
			cfg := NewConfig()
			re.NoError(cfg.Adjust(nil, false))
			cfg.Schedule.StoreLimit[1] = sc.StoreLimitConfig{AddPeer: 10, RemovePeer: 20, TransferLeaderIn: 300}
			cfg.Schedule.StoreLimit[2] = sc.StoreLimitConfig{AddPeer: 40, RemovePeer: 50, TransferLeaderIn: 600}
			untouched := cfg.Schedule.StoreLimit[2]
			defaults := cfg.Schedule.DefaultStoreLimit
			re.NoError(json.Unmarshal([]byte(`{"store-limit":{"1":`+testCase.data+`}}`), &cfg.Schedule))
			re.Equal(testCase.expected, cfg.Schedule.StoreLimit[1])
			re.Equal(untouched, cfg.Schedule.StoreLimit[2])
			re.Equal(defaults, cfg.Schedule.DefaultStoreLimit)

			store := storage.NewStorageWithMemoryBackend()
			re.NoError(NewPersistOptions(cfg).Persist(store))
			reloaded := NewPersistOptions(NewConfig())
			re.NoError(reloaded.Reload(store))
			re.Equal(cfg.Schedule.StoreLimit, reloaded.GetScheduleConfig().StoreLimit)
		})
	}

	for _, rate := range []float64{0, 300, storelimit.Unlimited} {
		cfg := &sc.ScheduleConfig{
			DefaultStoreLimit: sc.StoreLimitConfig{TransferLeaderIn: 120},
			StoreLimit:        map[uint64]sc.StoreLimitConfig{1: {TransferLeaderIn: rate}},
		}
		require.NoError(t, json.Unmarshal([]byte(`{"store-limit":{"1":{"add-peer":10,"remove-peer":20}}}`), cfg))
		require.Equal(t, rate, cfg.StoreLimit[1].TransferLeaderIn)
	}
	for _, data := range []string{
		`{"default-store-limit":{"add-peer":60,"remove-peer":70,"transfer-leader-in":120},"store-limit":{"1":{"transfer-leader-in":300},"2":{}}}`,
		`{"store-limit":{"1":{"transfer-leader-in":300},"2":null},"default-store-limit":{"add-peer":60,"remove-peer":70,"transfer-leader-in":120}}`,
	} {
		cfg := &sc.ScheduleConfig{}
		require.NoError(t, json.Unmarshal([]byte(data), cfg))
		require.Equal(t, sc.StoreLimitConfig{AddPeer: 60, RemovePeer: 70, TransferLeaderIn: 300}, cfg.StoreLimit[1])
		require.Equal(t, cfg.DefaultStoreLimit, cfg.StoreLimit[2])
		require.NoError(t, json.Unmarshal([]byte(`{"store-limit":null}`), cfg))
		require.Len(t, cfg.StoreLimit, 2)
	}
}

func TestReloadLegacyStoreBalanceRate(t *testing.T) {
	re := require.New(t)
	oldAddPeer := sc.DefaultStoreLimit.GetDefaultStoreLimit(storelimit.AddPeer)
	oldRemovePeer := sc.DefaultStoreLimit.GetDefaultStoreLimit(storelimit.RemovePeer)
	defer func() {
		sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.AddPeer, oldAddPeer)
		sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.RemovePeer, oldRemovePeer)
	}()
	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.AddPeer, 15)
	sc.DefaultStoreLimit.SetDefaultStoreLimit(storelimit.RemovePeer, 15)

	type legacyScheduleConfig struct {
		StoreBalanceRate float64                       `json:"store-balance-rate"`
		StoreLimit       map[uint64]map[string]float64 `json:"store-limit"`
	}
	type legacyConfig struct {
		Schedule legacyScheduleConfig `json:"schedule"`
	}
	storage := storage.NewStorageWithMemoryBackend()
	re.NoError(storage.SaveConfig(&legacyConfig{
		Schedule: legacyScheduleConfig{
			StoreBalanceRate: 60,
			StoreLimit: map[uint64]map[string]float64{
				1: {"add-peer": 10, "remove-peer": 20},
			},
		},
	}))

	opt, err := newTestScheduleOption()
	re.NoError(err)
	re.NoError(opt.Reload(storage))
	expected := sc.StoreLimitConfig{AddPeer: 60, RemovePeer: 60, TransferLeaderIn: storelimit.Unlimited}
	re.Equal(expected, opt.GetScheduleConfig().DefaultStoreLimit)
	re.Equal(expected, opt.GetStoreLimit(100))
	re.Equal(sc.StoreLimitConfig{AddPeer: 10, RemovePeer: 20, TransferLeaderIn: storelimit.Unlimited}, opt.GetStoreLimit(1))
	re.Zero(opt.GetScheduleConfig().StoreBalanceRate)
}

func TestReloadUpgrade(t *testing.T) {
	re := require.New(t)
	opt, err := newTestScheduleOption()
	re.NoError(err)

	// Simulate an old configuration that only contains 2 fields.
	type OldConfig struct {
		Schedule    sc.ScheduleConfig    `toml:"schedule" json:"schedule"`
		Replication sc.ReplicationConfig `toml:"replication" json:"replication"`
	}
	old := &OldConfig{
		Schedule:    *opt.GetScheduleConfig(),
		Replication: *opt.GetReplicationConfig(),
	}
	storage := storage.NewStorageWithMemoryBackend()
	re.NoError(storage.SaveConfig(old))

	newOpt, err := newTestScheduleOption()
	re.NoError(err)
	re.NoError(newOpt.Reload(storage))
	re.Equal(defaultKeyType, newOpt.GetPDServerConfig().KeyType) // should be set to default value.
}

func TestReloadUpgrade2(t *testing.T) {
	re := require.New(t)
	opt, err := newTestScheduleOption()
	re.NoError(err)

	// Simulate an old configuration that does not contain ScheduleConfig.
	type OldConfig struct {
		Replication sc.ReplicationConfig `toml:"replication" json:"replication"`
	}
	old := &OldConfig{
		Replication: *opt.GetReplicationConfig(),
	}
	storage := storage.NewStorageWithMemoryBackend()
	re.NoError(storage.SaveConfig(old))

	newOpt, err := newTestScheduleOption()
	re.NoError(err)
	re.NoError(newOpt.Reload(storage))
	re.Empty(newOpt.GetScheduleConfig().RegionScoreFormulaVersion) // formulaVersion keep old value when reloading.
}

func TestValidation(t *testing.T) {
	re := require.New(t)
	cfg := NewConfig()
	re.NoError(cfg.Adjust(nil, false))

	cfg.Log.File.Filename = filepath.Join(cfg.DataDir, "test")
	re.Error(cfg.Validate())

	// check schedule config
	cfg.Schedule.HighSpaceRatio = -0.1
	re.Error(cfg.Schedule.Validate())
	cfg.Schedule.HighSpaceRatio = 0.6
	re.NoError(cfg.Schedule.Validate())
	cfg.Schedule.LowSpaceRatio = 1.1
	re.Error(cfg.Schedule.Validate())
	cfg.Schedule.LowSpaceRatio = 0.4
	re.Error(cfg.Schedule.Validate())
	cfg.Schedule.LowSpaceRatio = 0.8
	re.NoError(cfg.Schedule.Validate())
	cfg.Schedule.DefaultStoreLimit.AddPeer = -1
	re.ErrorContains(cfg.Schedule.Validate(), "default-store-limit.add-peer")
	cfg.Schedule.DefaultStoreLimit.AddPeer = math.Inf(1)
	re.ErrorContains(cfg.Schedule.Validate(), "default-store-limit.add-peer")
	cfg.Schedule.DefaultStoreLimit.AddPeer = 15
	cfg.Schedule.DefaultStoreLimit.RemovePeer = -1
	re.ErrorContains(cfg.Schedule.Validate(), "default-store-limit.remove-peer")
	cfg.Schedule.DefaultStoreLimit.RemovePeer = math.NaN()
	re.ErrorContains(cfg.Schedule.Validate(), "default-store-limit.remove-peer")
	cfg.Schedule.DefaultStoreLimit.RemovePeer = 15
	for _, rate := range []float64{-1, math.NaN(), math.Inf(1)} {
		cfg.Schedule.DefaultStoreLimit.TransferLeaderIn = rate
		re.ErrorContains(cfg.Schedule.Validate(), "default-store-limit.transfer-leader-in")
	}
	cfg.Schedule.DefaultStoreLimit.TransferLeaderIn = 0
	for _, rate := range []float64{-1, math.NaN(), math.Inf(1), math.Inf(-1), 0, 15, storelimit.Unlimited} {
		for _, testCase := range []struct {
			name  string
			limit sc.StoreLimitConfig
		}{
			{"add-peer", sc.StoreLimitConfig{AddPeer: rate}},
			{"remove-peer", sc.StoreLimitConfig{RemovePeer: rate}},
			{"transfer-leader-in", sc.StoreLimitConfig{TransferLeaderIn: rate}},
		} {
			t.Run(fmt.Sprintf("store-limit/%s/%v", testCase.name, rate), func(t *testing.T) {
				re := require.New(t)
				cfg.Schedule.StoreLimit[1] = testCase.limit
				if rate < 0 || math.IsNaN(rate) || math.IsInf(rate, 0) {
					re.ErrorContains(cfg.Schedule.Validate(), "store-limit[1]."+testCase.name)
				} else {
					re.NoError(cfg.Schedule.Validate())
				}
			})
		}
	}
	delete(cfg.Schedule.StoreLimit, 1)
	re.NoError(cfg.Schedule.Validate())
	cfg.Schedule.TolerantSizeRatio = -0.6
	re.Error(cfg.Schedule.Validate())
	// check quota
	re.Equal(defaultQuotaBackendBytes, cfg.QuotaBackendBytes)
	// check request bytes
	re.Equal(defaultMaxRequestBytes, cfg.MaxRequestBytes)

	re.Equal(defaultLogFormat, cfg.Log.Format)
}

func TestAdjust(t *testing.T) {
	re := require.New(t)
	cfgData := `
name = ""
lease = 0
max-request-bytes = 20000000

[pd-server]
metric-storage = "http://127.0.0.1:9090"

[schedule]
max-merge-region-size = 0
enable-one-way-merge = true
leader-schedule-limit = 0
`

	flagSet := pflag.NewFlagSet("test", pflag.ContinueOnError)
	flagSet.StringP("log-level", "L", "info", "log level: debug, info, warn, error, fatal (default 'info')")
	flagSet.StringP("log-file", "", "pd.log", "log file path")
	err := flagSet.Parse(nil)
	re.NoError(err)
	cfg := NewConfig()
	err = cfg.Parse(flagSet)
	re.NoError(err)
	meta, err := toml.Decode(cfgData, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)
	err = logutil.SetupLogger(&cfg.Log, &cfg.Logger, &cfg.LogProps, cfg.Security.RedactInfoLog)
	re.NoError(err)

	// When invalid, use default values.
	host, err := os.Hostname()
	re.NoError(err)
	re.Equal(fmt.Sprintf("%s-%s", defaultName, host), cfg.Name)
	re.Equal(defaultLeaderLease, cfg.LeaderLease)
	re.Equal(uint(20000000), cfg.MaxRequestBytes)
	// When defined, use values from config file.
	re.Equal(0*10000, int(cfg.Schedule.GetMaxMergeRegionKeys()))
	re.Equal(uint64(0), cfg.Schedule.MaxMergeRegionSize)
	re.True(cfg.Schedule.EnableOneWayMerge)
	re.Equal(uint64(0), cfg.Schedule.LeaderScheduleLimit)
	// When undefined, use default values.
	re.True(cfg.PreVote)
	re.Equal("info", cfg.Log.Level)
	re.Equal(300, cfg.Log.File.MaxSize)
	re.Equal(0, cfg.Log.File.MaxDays)
	re.Equal(0, cfg.Log.File.MaxBackups)
	re.Equal(uint64(0), cfg.Schedule.MaxMergeRegionKeys)
	re.Equal("http://127.0.0.1:9090", cfg.PDServerCfg.MetricStorage)

	re.Equal(defaultTSOUpdatePhysicalInterval, cfg.TSOUpdatePhysicalInterval.Duration)

	// Check undefined config fields
	cfgData = `
type = "pd"
name = ""
lease = 0

[schedule]
type = "random-merge"
max-merge-region-keys = 400000
`
	cfg = NewConfig()
	meta, err = toml.Decode(cfgData, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)
	re.Contains(cfg.WarningMsgs[0], "Config contains undefined item")
	re.Equal(40*10000, int(cfg.Schedule.GetMaxMergeRegionKeys()))

	cfgData = `
[metric]
interval = "35s"
address = "localhost:9090"
`
	cfg = NewConfig()
	meta, err = toml.Decode(cfgData, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)

	re.Equal(35*time.Second, cfg.Metric.PushInterval.Duration)
	re.Equal("localhost:9090", cfg.Metric.PushAddress)

	// Test clamping TSOUpdatePhysicalInterval value
	cfgData = `
tso-update-physical-interval = "500ns"
`
	cfg = NewConfig()
	meta, err = toml.Decode(cfgData, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)

	re.Equal(minTSOUpdatePhysicalInterval, cfg.TSOUpdatePhysicalInterval.Duration)

	cfgData = `
tso-update-physical-interval = "15s"
`
	cfg = NewConfig()
	meta, err = toml.Decode(cfgData, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)

	re.Equal(MaxTSOUpdatePhysicalInterval, cfg.TSOUpdatePhysicalInterval.Duration)

	cfgData = `
[log]
level = "debug"

[log.file]
max-size = 100
max-days = 10
max-backups = 5
`
	flagSet = pflag.NewFlagSet("testlog", pflag.ContinueOnError)
	flagSet.StringP("log-level", "L", "info", "log level: debug, info, warn, error, fatal (default 'info')")
	flagSet.StringP("log-file", "", "pd.log", "log file path")
	err = flagSet.Parse(nil)
	re.NoError(err)
	cfg = NewConfig()
	err = cfg.Parse(flagSet)
	re.NoError(err)
	meta, err = toml.Decode(cfgData, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)
	re.Equal("debug", cfg.Log.Level)
	re.Equal(100, cfg.Log.File.MaxSize)
	re.Equal(10, cfg.Log.File.MaxDays)
	re.Equal(5, cfg.Log.File.MaxBackups)
}

func TestMigrateFlags(t *testing.T) {
	re := require.New(t)
	load := func(s string) (*Config, error) {
		cfg := NewConfig()
		meta, err := toml.Decode(s, &cfg)
		re.NoError(err)
		err = cfg.Adjust(&meta, false)
		return cfg, err
	}
	cfg, err := load(`
[pd-server]
flow-round-by-digit = 127
[schedule]
disable-remove-down-replica = true
enable-make-up-replica = false
disable-remove-extra-replica = true
enable-remove-extra-replica = false
`)
	re.NoError(err)
	re.Equal(math.MaxInt8, cfg.PDServerCfg.FlowRoundByDigit)
	re.True(cfg.PDServerCfg.EnableGOGCTuner)
	re.True(cfg.Schedule.EnableReplaceOfflineReplica)
	re.False(cfg.Schedule.EnableRemoveDownReplica)
	re.False(cfg.Schedule.EnableMakeUpReplica)
	re.False(cfg.Schedule.EnableRemoveExtraReplica)
	b, err := json.Marshal(cfg)
	re.NoError(err)
	re.NotContains(string(b), "disable-replace-offline-replica")
	re.NotContains(string(b), "disable-remove-down-replica")

	_, err = load(`
[schedule]
enable-make-up-replica = false
disable-make-up-replica = false
`)
	re.Error(err)
}

func TestLegacyDisableRawKVRegionSplitConfigDoesNotPanic(t *testing.T) {
	re := require.New(t)

	re.NotPanics(func() {
		cfg := NewConfig()
		err := json.Unmarshal([]byte(`{"keyspace":{"disable-raw-kv-region-split":true}}`), cfg)
		re.NoError(err)
	})

	re.NotPanics(func() {
		cfg := NewConfig()
		meta, err := toml.Decode("[keyspace]\ndisable-raw-kv-region-split = true\n", cfg)
		re.NoError(err)
		re.NoError(cfg.Adjust(&meta, false))
	})
}

func TestPDServerConfig(t *testing.T) {
	re := require.New(t)
	tests := []struct {
		cfgData          string
		hasErr           bool
		dashboardAddress string
	}{
		{
			`
[pd-server]
dashboard-address = "http://127.0.0.1:2379"
`,
			false,
			"http://127.0.0.1:2379",
		},
		{
			`
[pd-server]
dashboard-address = "auto"
`,
			false,
			"auto",
		},
		{
			`
[pd-server]
dashboard-address = "none"
`,
			false,
			"none",
		},
		{
			"",
			false,
			"auto",
		},
		{
			`
[pd-server]
dashboard-address = "127.0.0.1:2379"
`,
			true,
			"",
		},
		{
			`
[pd-server]
dashboard-address = "foo"
`,
			true,
			"",
		},
	}

	for _, test := range tests {
		cfg := NewConfig()
		meta, err := toml.Decode(test.cfgData, &cfg)
		re.NoError(err)
		err = cfg.Adjust(&meta, false)
		re.Equal(test.hasErr, err != nil)
		if !test.hasErr {
			re.Equal(test.dashboardAddress, cfg.PDServerCfg.DashboardAddress)
		}
	}
}

func TestGCConcurrencyConfig(t *testing.T) {
	cfg := NewConfig()
	require.NoError(t, cfg.Adjust(nil, false))
	require.Equal(t, 4, cfg.PDServerCfg.GCKeyspaceIndexLoadConcurrency)
	require.Equal(t, 4, cfg.PDServerCfg.GCStateCacheWarmupConcurrency)
	for _, name := range []string{"gc-keyspace-index-load-concurrency", "gc-state-cache-warmup-concurrency"} {
		for _, value := range []int{-1, 0, 1, 2, 4, 16, 17, 128, math.MaxInt} {
			t.Run(fmt.Sprintf("%s/%d", name, value), func(t *testing.T) {
				cfg := NewConfig()
				meta, err := toml.Decode(fmt.Sprintf("[pd-server]\n%s = %d\n", name, value), cfg)
				require.NoError(t, err)
				err = cfg.Adjust(&meta, false)
				if value < 1 || value > 16 {
					require.ErrorContains(t, err, name)
					return
				}
				require.NoError(t, err)
				data, err := json.Marshal(cfg.PDServerCfg)
				require.NoError(t, err)
				var fields map[string]any
				require.NoError(t, json.Unmarshal(data, &fields))
				require.Equal(t, float64(value), fields[name])
			})
		}
	}
}

func TestGCConcurrencyConfigReload(t *testing.T) {
	for _, values := range []map[string]int{
		{},
		{"gc-keyspace-index-load-concurrency": 1, "gc-state-cache-warmup-concurrency": 2},
		{"gc-keyspace-index-load-concurrency": 16, "gc-state-cache-warmup-concurrency": 16},
	} {
		store := storage.NewStorageWithMemoryBackend()
		require.NoError(t, store.SaveConfig(map[string]any{"pd-server": values}))
		opt, err := newTestScheduleOption()
		require.NoError(t, err)
		require.NoError(t, opt.Reload(store))
		data, err := json.Marshal(opt.GetPDServerConfig())
		require.NoError(t, err)
		var fields map[string]any
		require.NoError(t, json.Unmarshal(data, &fields))
		for _, name := range []string{"gc-keyspace-index-load-concurrency", "gc-state-cache-warmup-concurrency"} {
			want := 4
			if value, ok := values[name]; ok {
				want = value
			}
			require.Equal(t, float64(want), fields[name])
		}
	}
}

func TestGCConcurrencyConfigReloadRejectsInvalid(t *testing.T) {
	for _, name := range []string{"gc-keyspace-index-load-concurrency", "gc-state-cache-warmup-concurrency"} {
		for _, value := range []int{-1, 0, 17, 128, math.MaxInt} {
			t.Run(fmt.Sprintf("%s/%d", name, value), func(t *testing.T) {
				store := storage.NewStorageWithMemoryBackend()
				require.NoError(t, store.SaveConfig(map[string]any{
					"pd-server": map[string]int{name: value},
				}))
				opt, err := newTestScheduleOption()
				require.NoError(t, err)
				previous := opt.GetPDServerConfig().Clone()
				require.ErrorContains(t, opt.Reload(store), name)
				require.Equal(t, previous, opt.GetPDServerConfig())
			})
		}
	}
}

func TestDashboardConfig(t *testing.T) {
	re := require.New(t)
	cfgData := `
[dashboard]
tidb-cacert-path = "/path/ca.pem"
tidb-key-path = "/path/client-key.pem"
tidb-cert-path = "/path/client.pem"
`
	cfg := NewConfig()
	meta, err := toml.Decode(cfgData, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)
	re.Equal("/path/ca.pem", cfg.Dashboard.TiDBCAPath)
	re.Equal("/path/client-key.pem", cfg.Dashboard.TiDBKeyPath)
	re.Equal("/path/client.pem", cfg.Dashboard.TiDBCertPath)

	// Test different editions
	tests := []struct {
		Edition         string
		EnableTelemetry bool
	}{
		{"Community", true},
		{"Enterprise", false},
	}
	originalDefaultEnableTelemetry := defaultEnableTelemetry
	for _, test := range tests {
		defaultEnableTelemetry = true
		initByLDFlags(test.Edition)
		cfg = NewConfig()
		meta, err = toml.Decode(cfgData, &cfg)
		re.NoError(err)
		err = cfg.Adjust(&meta, false)
		re.NoError(err)
		re.Equal(test.EnableTelemetry, cfg.Dashboard.EnableTelemetry)
	}
	defaultEnableTelemetry = originalDefaultEnableTelemetry

	// Test the enable-log-search switch.
	// Omitted `enable-log-search` defaults to true.
	cfg = NewConfig()
	meta, err = toml.Decode(cfgData, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)
	re.True(cfg.Dashboard.EnableLogSearch)

	// Explicit `enable-log-search = false` stays false.
	cfgDataDisabled := cfgData + `
enable-log-search = false
`
	cfg = NewConfig()
	meta, err = toml.Decode(cfgDataDisabled, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)
	re.False(cfg.Dashboard.EnableLogSearch)

	// Explicit `enable-log-search = true` stays true.
	cfgDataEnabled := cfgData + `
enable-log-search = true
`
	cfg = NewConfig()
	meta, err = toml.Decode(cfgDataEnabled, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)
	re.True(cfg.Dashboard.EnableLogSearch)

	// Adjust without configuration metadata still applies the default.
	cfg = NewConfig()
	err = cfg.Adjust(nil, false)
	re.NoError(err)
	re.True(cfg.Dashboard.EnableLogSearch)
}

func TestReplicationMode(t *testing.T) {
	re := require.New(t)
	cfgData := `
[replication-mode]
replication-mode = "dr-auto-sync"
[replication-mode.dr-auto-sync]
label-key = "zone"
primary = "zone1"
dr = "zone2"
primary-replicas = 2
dr-replicas = 1
wait-store-timeout = "120s"
`
	cfg := NewConfig()
	meta, err := toml.Decode(cfgData, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)

	re.Equal("dr-auto-sync", cfg.ReplicationMode.ReplicationMode)
	re.Equal("zone", cfg.ReplicationMode.DRAutoSync.LabelKey)
	re.Equal("zone1", cfg.ReplicationMode.DRAutoSync.Primary)
	re.Equal("zone2", cfg.ReplicationMode.DRAutoSync.DR)
	re.Equal(2, cfg.ReplicationMode.DRAutoSync.PrimaryReplicas)
	re.Equal(1, cfg.ReplicationMode.DRAutoSync.DRReplicas)
	re.Equal(2*time.Minute, cfg.ReplicationMode.DRAutoSync.WaitStoreTimeout.Duration)

	cfg = NewConfig()
	meta, err = toml.Decode("", &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)
	re.Equal("majority", cfg.ReplicationMode.ReplicationMode)
}

func TestHotHistoryRegionConfig(t *testing.T) {
	re := require.New(t)
	cfgData := `
[schedule]
hot-regions-reserved-days= 30
hot-regions-write-interval= "30m"
`
	cfg := NewConfig()
	meta, err := toml.Decode(cfgData, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)
	re.Equal(30*time.Minute, cfg.Schedule.HotRegionsWriteInterval.Duration)
	re.Equal(uint64(30), cfg.Schedule.HotRegionsReservedDays)
	// Verify default value
	cfg = NewConfig()
	err = cfg.Adjust(nil, false)
	re.NoError(err)
	re.Equal(10*time.Minute, cfg.Schedule.HotRegionsWriteInterval.Duration)
	re.Equal(uint64(7), cfg.Schedule.HotRegionsReservedDays)
}

func TestMaxStorePreparingTime(t *testing.T) {
	re := require.New(t)
	cfgData := ``
	cfg := NewConfig()
	meta, err := toml.Decode(cfgData, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)
	re.Equal(48*time.Hour, cfg.Schedule.MaxStorePreparingTime.Duration)

	cfgData = `
[schedule]
max-store-preparing-time = "40h"
`
	cfg = NewConfig()
	meta, err = toml.Decode(cfgData, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)
	re.Equal(40*time.Hour, cfg.Schedule.MaxStorePreparingTime.Duration)

	cfgData = `
[schedule]
max-store-preparing-time = "0s"
`
	meta, err = toml.Decode(cfgData, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta, false)
	re.NoError(err)
	re.Equal(0*time.Second, cfg.Schedule.MaxStorePreparingTime.Duration)
}

func TestConfigClone(t *testing.T) {
	re := require.New(t)
	cfg := &Config{}
	err := cfg.Adjust(nil, false)
	re.NoError(err)
	re.Equal(cfg, cfg.Clone())

	emptyConfigMetaData := configutil.NewConfigMetadata(nil)

	schedule := &sc.ScheduleConfig{}
	err = schedule.Adjust(emptyConfigMetaData, false)
	re.NoError(err)
	re.Equal(schedule, schedule.Clone())

	replication := &sc.ReplicationConfig{}
	err = replication.Adjust(emptyConfigMetaData)
	re.NoError(err)
	re.Equal(replication, replication.Clone())

	pdServer := &PDServerConfig{}
	err = pdServer.adjust(emptyConfigMetaData)
	re.NoError(err)
	re.Equal(pdServer, pdServer.Clone())

	replicationMode := &ReplicationModeConfig{}
	replicationMode.adjust(emptyConfigMetaData)
	re.Equal(replicationMode, replicationMode.Clone())
}

func newTestScheduleOption() (*PersistOptions, error) {
	cfg := NewConfig()
	if err := cfg.Adjust(nil, false); err != nil {
		return nil, err
	}
	opt := NewPersistOptions(cfg)
	return opt, nil
}

func TestRateLimitClone(t *testing.T) {
	re := require.New(t)
	cfg := &RateLimitConfig{
		EnableRateLimit: defaultEnableRateLimitMiddleware,
		LimiterConfig:   make(map[string]ratelimit.DimensionConfig),
	}
	clone := cfg.Clone()
	clone.LimiterConfig["test"] = ratelimit.DimensionConfig{
		ConcurrencyLimit: 200,
	}
	dc := cfg.LimiterConfig["test"]
	re.Zero(dc.ConcurrencyLimit)

	gCfg := &GRPCRateLimitConfig{
		EnableRateLimit: defaultEnableGRPCRateLimitMiddleware,
		LimiterConfig:   make(map[string]ratelimit.DimensionConfig),
	}
	gClone := gCfg.Clone()
	gClone.LimiterConfig["test"] = ratelimit.DimensionConfig{
		ConcurrencyLimit: 300,
	}
	gdc := gCfg.LimiterConfig["test"]
	re.Zero(gdc.ConcurrencyLimit)
}

func TestAdjustMetaServiceGroups(t *testing.T) {
	testCases := []struct {
		name      string
		groups    map[string]string
		expected  map[string]string
		expectErr bool
		errorMsg  string
	}{
		{
			name:     "trim group ID and endpoint",
			groups:   map[string]string{" group-1 ": " http://127.0.0.1:2379 "},
			expected: map[string]string{"group-1": "http://127.0.0.1:2379"},
		},
		{
			name:     "multiple groups",
			groups:   map[string]string{"group-1": "http://127.0.0.1:2379", " group-2 ": " http://127.0.0.1:2380 "}, //nolint:gocritic // intentional whitespace to verify trimming
			expected: map[string]string{"group-1": "http://127.0.0.1:2379", "group-2": "http://127.0.0.1:2380"},
		},
		{
			name:      "empty group ID after trim",
			groups:    map[string]string{" ": "http://127.0.0.1:2379"},
			expectErr: true,
			errorMsg:  "[keyspace] meta-service group ID cannot be empty",
		},
		{
			name:      "empty endpoint after trim",
			groups:    map[string]string{"group-1": " "},
			expectErr: true,
			errorMsg:  "[keyspace] meta-service group addresses cannot be empty",
		},
		{
			name:      "duplicate group ID after trim",
			groups:    map[string]string{"group-1": "http://127.0.0.1:2379", " group-1 ": "http://127.0.0.1:2380"}, //nolint:gocritic // intentional whitespace to verify trimming
			expectErr: true,
			errorMsg:  "[keyspace] meta-service group ID cannot be duplicated: group-1",
		},
		{
			name:      "group ID with slash is rejected",
			groups:    map[string]string{"group/1": "http://127.0.0.1:2379"},
			expectErr: true,
			errorMsg:  "[keyspace] meta-service group ID cannot contain '/': group/1",
		},
		{
			name:     "group ID with other special characters is allowed",
			groups:   map[string]string{"group.1:8080": "http://127.0.0.1:2379"},
			expected: map[string]string{"group.1:8080": "http://127.0.0.1:2379"},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			re := require.New(t)
			err := AdjustMetaServiceGroups(testCase.groups)
			if testCase.expectErr {
				re.EqualError(err, testCase.errorMsg)
				return
			}
			re.NoError(err)
			re.Equal(testCase.expected, testCase.groups)
		})
	}
}
