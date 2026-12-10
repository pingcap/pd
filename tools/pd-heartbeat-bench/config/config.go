// Copyright 2022 TiKV Project Authors.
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
	"math"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/docker/go-units"
	flag "github.com/spf13/pflag"
	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/utils/configutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

// WorkloadOptions describes activity and independent, wall-clock event rates.
type WorkloadOptions struct {
	ReportRatio       float64 `toml:"report-ratio" json:"report-ratio"`
	HotReadRatio      float64 `toml:"hot-read-ratio" json:"hot-read-ratio"`
	HotWriteRatio     float64 `toml:"hot-write-ratio" json:"hot-write-ratio"`
	HotSeed           uint64  `toml:"hot-seed" json:"hot-seed"`
	ReadBytes         uint64  `toml:"read-bytes-per-second" json:"read-bytes-per-second"`
	WriteBytes        uint64  `toml:"write-bytes-per-second" json:"write-bytes-per-second"`
	WakeRate          float64 `toml:"wake-rate" json:"wake-rate"`
	LeaderRate        float64 `toml:"leader-rate" json:"leader-rate"`
	PeerRate          float64 `toml:"peer-rate" json:"peer-rate"`
	HotStoreCount     int     `toml:"hot-store-count" json:"hot-store-count"`
	LeaderUpdateRatio float64 `toml:"leader-update-ratio" json:"leader-update-ratio"`
	EpochUpdateRatio  float64 `toml:"epoch-update-ratio" json:"epoch-update-ratio"`
	SpaceUpdateRatio  float64 `toml:"space-update-ratio" json:"space-update-ratio"`
	FlowUpdateRatio   float64 `toml:"flow-update-ratio" json:"flow-update-ratio"`
}

// Phase replaces the workload at a timed boundary; WakeRatio is a one-off burst.
type Phase struct {
	WorkloadOptions
	Duration  typeutil.Duration `toml:"duration" json:"duration"`
	WakeRatio float64           `toml:"wake-ratio" json:"wake-ratio"`
}

// Config is the heartbeat benchmark configuration.
type Config struct {
	WorkloadOptions
	flagSet          *flag.FlagSet
	configFile       string
	PDAddr           string
	StatusAddr       string
	Log              log.Config                `toml:"log" json:"log"`
	Logger           *zap.Logger               `json:"-"`
	LogProps         *log.ZapProperties        `json:"-"`
	Security         configutil.SecurityConfig `toml:"security" json:"security"`
	InitEpochVer     uint64                    `toml:"epoch-ver" json:"epoch-ver"`
	RegionSize       typeutil.ByteSize         `toml:"region-size" json:"region-size"`
	RegionKeys       uint64                    `toml:"region-keys" json:"region-keys"`
	StoreCapacity    typeutil.ByteSize         `toml:"store-capacity" json:"store-capacity"`
	RandomSeed       uint64                    `toml:"random-seed" json:"random-seed"`
	StoreCount       int                       `toml:"store-count" json:"store-count"`
	RegionCount      int                       `toml:"region-count" json:"region-count"`
	Replica          int                       `toml:"replica" json:"replica"`
	Duration         typeutil.Duration         `toml:"duration" json:"duration"`
	Phases           []Phase                   `toml:"phases" json:"phases"`
	ExecuteOperators bool                      `toml:"execute-operators" json:"execute-operators"`
	// Legacy options remain readable; rounds are minutes of measured load.
	Round           int    `toml:"round" json:"round"`
	Sample          bool   `toml:"sample" json:"sample"`
	MetricsAddr     string `toml:"metrics-addr" json:"metrics-addr"`
	DeleteOperators bool   `toml:"delete-operators" json:"delete-operators"`
}

// NewConfig returns command-line and workload defaults.
func NewConfig() *Config {
	c := &Config{}
	c.flagSet = flag.NewFlagSet("heartbeat-bench", flag.ContinueOnError)
	f := c.flagSet
	f.StringVar(&c.configFile, "config", "", "config file")
	f.StringVar(&c.PDAddr, "pd-endpoints", "127.0.0.1:2379", "PD leader address")
	f.StringVar(&c.StatusAddr, "status-addr", "127.0.0.1:20180", "status address")
	f.StringVar(&c.Log.File.Filename, "log-file", "", "log file path")
	f.StringVar(&c.Security.CAPath, "cacert", "", "CA certificate")
	f.StringVar(&c.Security.CertPath, "cert", "", "client certificate")
	f.StringVar(&c.Security.KeyPath, "key", "", "client private key")
	f.Uint64Var(&c.InitEpochVer, "epoch-ver", 1, "minimum initial epoch version")
	f.DurationVar(&c.Duration.Duration, "duration", 0, "measured duration excluding preload; 0 runs indefinitely")
	f.StringVar(&c.MetricsAddr, "metrics-addr", "127.0.0.1:9090", "legacy Prometheus address")
	return c
}

// Parse applies defaults, TOML, then explicit command-line overrides.
func (c *Config) Parse(arguments []string) error {
	if err := c.flagSet.Parse(arguments); err != nil {
		return err
	}
	var meta *toml.MetaData
	if c.configFile != "" {
		var err error
		meta, err = configutil.ConfigFromFile(c, c.configFile)
		if err != nil {
			return err
		}
	}
	c.Adjust(meta)
	if err := c.flagSet.Parse(arguments); err != nil {
		return err
	}
	if c.flagSet.NArg() != 0 {
		return errors.Errorf("unexpected argument %q", c.flagSet.Arg(0))
	}
	if !strings.Contains(c.PDAddr, "://") {
		scheme := "http"
		if c.Security.CAPath != "" || c.Security.CertPath != "" || c.Security.KeyPath != "" {
			scheme = "https"
		}
		c.PDAddr = scheme + "://" + c.PDAddr
	}
	endpoint, err := url.Parse(c.PDAddr)
	if err != nil || endpoint.Host == "" || (endpoint.Scheme != "http" && endpoint.Scheme != "https") {
		return errors.New("pd-endpoints must be a single HTTP(S) leader endpoint")
	}
	return c.Validate()
}

// Adjust fills omitted TOML fields, preserving explicit zero values.
func (c *Config) Adjust(meta *toml.MetaData) {
	defined := func(k string) bool { return meta != nil && meta.IsDefined(k) }
	if !defined("store-count") {
		c.StoreCount = 50
	}
	if !defined("region-count") {
		c.RegionCount = 1_000_000
	}
	if !defined("replica") {
		c.Replica = 3
	}
	if !defined("region-size") {
		c.RegionSize = 256 * units.MiB
	}
	if !defined("region-keys") {
		c.RegionKeys = 2_560_000
	}
	if !defined("store-capacity") {
		c.StoreCapacity = 20 * units.TiB
	}
	if !defined("epoch-ver") {
		c.InitEpochVer = 1
	}
	if !defined("random-seed") {
		c.RandomSeed = 1
	}
	if !defined("report-ratio") {
		c.ReportRatio = 1
	}
	if !defined("execute-operators") {
		c.ExecuteOperators = true
	}
	if c.Log.Format == "" {
		c.Log.Format = "text"
	}
}

// Validate checks topology, timing and both modern and legacy workload fields.
func (c *Config) Validate() error {
	if c.StoreCount <= 0 || c.RegionCount <= 0 || c.Replica <= 0 || c.Replica > c.StoreCount {
		return errors.New("positive store/region counts and replica in [1, store-count] are required")
	}
	if uint64(c.StoreCount) > math.MaxUint32 || uint64(c.RegionCount) > (math.MaxUint32-uint64(c.StoreCount))/(uint64(c.Replica)+1) {
		return errors.New("topology exceeds the ID allocation batch limit")
	}
	if c.RegionSize == 0 || c.RegionKeys == 0 || c.StoreCapacity == 0 || c.InitEpochVer == 0 {
		return errors.New("region-size, region-keys, store-capacity and epoch-ver must be positive")
	}
	if c.Round > int(math.MaxInt64/int64(time.Minute)) {
		return errors.New("round exceeds the supported duration")
	}
	if c.Round < 0 || c.Duration.Duration < 0 {
		return errors.New("round and duration must not be negative")
	}
	if c.DeleteOperators && c.ExecuteOperators {
		return errors.New("delete-operators requires execute-operators=false")
	}
	if err := c.WorkloadOptions.Validate(c.StoreCount); err != nil {
		return err
	}
	for i, p := range c.Phases {
		if p.Duration.Duration <= 0 || p.Duration.Seconds() != math.Trunc(p.Duration.Seconds()) {
			return errors.Errorf("phase %d duration must be a positive whole number of seconds", i)
		}
		if err := p.Validate(c.StoreCount); err != nil {
			return errors.Annotatef(err, "phase %d", i)
		}
		if math.IsNaN(p.WakeRatio) || p.WakeRatio < 0 || p.WakeRatio > 1 {
			return errors.Errorf("phase %d wake-ratio must be in [0, 1]", i)
		}
	}
	return nil
}

// Validate checks a workload independently of its duration.
func (w WorkloadOptions) Validate(stores int) error {
	if w.HotStoreCount < 0 || w.HotStoreCount > stores {
		return errors.New("hot-store-count must be in [0, store-count]")
	}
	for name, value := range map[string]float64{
		"report-ratio": w.ReportRatio, "hot-read-ratio": w.HotReadRatio, "hot-write-ratio": w.HotWriteRatio,
		"leader-update-ratio": w.LeaderUpdateRatio, "epoch-update-ratio": w.EpochUpdateRatio,
		"space-update-ratio": w.SpaceUpdateRatio, "flow-update-ratio": w.FlowUpdateRatio,
		"wake-rate": w.WakeRate, "leader-rate": w.LeaderRate, "peer-rate": w.PeerRate,
	} {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return errors.Errorf("%s must be finite", name)
		}
		if (name == "wake-rate" || name == "leader-rate" || name == "peer-rate") && value > 1<<53 {
			return errors.Errorf("%s exceeds the exact event-count range", name)
		}
		if value < 0 || (name != "wake-rate" && name != "leader-rate" && name != "peer-rate" && value > 1) {
			return errors.Errorf("invalid %s", name)
		}
	}
	return nil
}

// Clone returns a configuration snapshot.
func (c *Config) Clone() *Config { copy := *c; return &copy }

// Options atomically publishes an immutable workload snapshot.
type Options struct{ value atomic.Value }

// NewOptions initializes runtime options.
func NewOptions(c *Config) *Options { o := &Options{}; o.SetOptions(c); return o }

// Snapshot returns a consistent workload.
func (o *Options) Snapshot() WorkloadOptions { return o.value.Load().(WorkloadOptions) }

// SetOptions publishes a workload.
func (o *Options) SetOptions(c *Config) { o.SetWorkload(c.WorkloadOptions) }

// GetHotStoreCount returns the legacy hot-store count.
func (o *Options) GetHotStoreCount() int { return o.Snapshot().HotStoreCount }

// GetReportRatio returns the active population ratio.
func (o *Options) GetReportRatio() float64 { return o.Snapshot().ReportRatio }

// GetLeaderUpdateRatio returns the legacy leader event ratio.
func (o *Options) GetLeaderUpdateRatio() float64 { return o.Snapshot().LeaderUpdateRatio }

// GetEpochUpdateRatio returns the legacy peer event ratio.
func (o *Options) GetEpochUpdateRatio() float64 { return o.Snapshot().EpochUpdateRatio }

// GetSpaceUpdateRatio returns the legacy size event ratio.
func (o *Options) GetSpaceUpdateRatio() float64 { return o.Snapshot().SpaceUpdateRatio }

// GetFlowUpdateRatio returns the legacy hot population ratio.
func (o *Options) GetFlowUpdateRatio() float64 { return o.Snapshot().FlowUpdateRatio }

// SetWorkload publishes the active phase or a runtime workload.
func (o *Options) SetWorkload(w WorkloadOptions) { o.value.Store(w) }
