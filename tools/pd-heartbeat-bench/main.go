// Copyright 2019 TiKV Project Authors.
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
	"math"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gin-contrib/pprof"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/pflag"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/log"

	pdHttp "github.com/tikv/pd/client/http"
	"github.com/tikv/pd/client/pkg/utils/grpcutil"
	mcsutils "github.com/tikv/pd/pkg/mcs/utils"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/tools/pd-heartbeat-bench/config"
	"github.com/tikv/pd/tools/pd-heartbeat-bench/metrics"
)

const requestTimeout = 5 * time.Second

func main() {
	cfg := config.NewConfig()
	if err := cfg.Parse(os.Args[1:]); err != nil {
		if err == pflag.ErrHelp {
			return
		}
		log.Fatal("invalid configuration", zap.Error(err))
	}
	if err := logutil.SetupLogger(&cfg.Log, &cfg.Logger, &cfg.LogProps, logutil.RedactInfoLogOFF); err != nil {
		log.Fatal("initialize logger", zap.Error(err))
	}
	log.ReplaceGlobals(cfg.Logger, cfg.LogProps)
	defer logutil.LogPanic()
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP, syscall.SIGQUIT)
	defer cancel()
	if err := run(ctx, cfg); err != nil {
		if ctx.Err() != nil && (errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled) {
			return
		}
		log.Error("heartbeat benchmark failed", zap.Error(err))
		os.Exit(1)
	}
}
func responseError(h *pdpb.ResponseHeader, err error) error {
	if err != nil {
		return err
	}
	if h.GetError() != nil {
		return fmt.Errorf("PD: %s", h.GetError())
	}
	return nil
}

// PD uses UNKNOWN and this prefix for stale metadata. Old/new leader streams
// can overtake each other; record this rejection separately from fatal errors.
func isStaleHeartbeat(e *pdpb.Error) bool {
	return e.GetType() == pdpb.ErrorType_UNKNOWN && strings.HasPrefix(e.GetMessage(), "region is stale: ")
}

// Scan only during setup. Fresh IDs and an epoch above overlapping old regions
// allow a repeat run without reusing stale terms or colliding with PD operators.
func existingBounds(ctx context.Context, cli pdpb.PDClient, h *pdpb.RequestHeader) (maxID, version uint64, err error) {
	var key []byte
	for {
		cctx, cancel := context.WithTimeout(ctx, requestTimeout)
		resp, e := cli.BatchScanRegions(cctx, &pdpb.BatchScanRegionsRequest{Header: h, Ranges: []*pdpb.KeyRange{{StartKey: key}}, Limit: 4096})
		cancel()
		if e = responseError(resp.GetHeader(), e); e != nil {
			return 0, 0, e
		}
		metas := make([]*metapb.Region, 0, len(resp.GetRegions()))
		for _, r := range resp.GetRegions() {
			metas = append(metas, r.GetRegion())
		}
		if len(metas) == 0 {
			return maxID, version, nil
		}
		for _, r := range metas {
			maxID = max(maxID, r.Id)
			version = max(version, r.GetRegionEpoch().GetVersion())
			for _, p := range r.Peers {
				maxID = max(maxID, p.Id)
			}
		}
		key = metas[len(metas)-1].EndKey
		if len(key) == 0 {
			return maxID, version, nil
		}
	}
}
func allocIDs(ctx context.Context, cli pdpb.PDClient, h *pdpb.RequestHeader, count uint32) (uint64, error) {
	cctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	resp, err := cli.AllocID(cctx, &pdpb.AllocIDRequest{Header: h, Count: count})
	if err = responseError(resp.GetHeader(), err); err != nil {
		return 0, err
	}
	got := resp.GetCount()
	if got == 0 {
		got = 1
	}
	if got != count {
		return 0, fmt.Errorf("PD allocated %d IDs, expected %d; batch AllocID support is required", got, count)
	}
	return resp.GetId(), nil
}
func prepare(ctx context.Context, cfg *config.Config, cli pdpb.PDClient, h *pdpb.RequestHeader) (firstID, version uint64, err error) {
	cctx, cancel := context.WithTimeout(ctx, requestTimeout)
	boot, err := cli.IsBootstrapped(cctx, &pdpb.IsBootstrappedRequest{Header: h})
	cancel()
	if err = responseError(boot.GetHeader(), err); err != nil {
		return 0, 0, err
	}
	store := func(id uint64) *metapb.Store {
		return &metapb.Store{Id: id, Address: fmt.Sprintf("mock://tikv-%d:%d", id, id), Version: "9.0.0-alpha.1"}
	}
	if !boot.GetBootstrapped() {
		cctx, cancel = context.WithTimeout(ctx, requestTimeout)
		resp, e := cli.Bootstrap(cctx, &pdpb.BootstrapRequest{Header: h, Store: store(1), Region: &metapb.Region{Id: 1, Peers: []*metapb.Peer{{Id: 1, StoreId: 1}}, RegionEpoch: &metapb.RegionEpoch{Version: 1, ConfVer: 1}}})
		cancel()
		if e = responseError(resp.GetHeader(), e); e != nil {
			return 0, 0, e
		}
	}
	maxID, version, err := existingBounds(ctx, cli, h)
	if err != nil {
		return 0, 0, err
	}
	if version == math.MaxUint64 {
		return 0, 0, errors.New("existing region epoch is exhausted")
	}
	version = max(version+1, cfg.InitEpochVer)
	count := uint32(uint64(cfg.RegionCount) * (uint64(cfg.Replica) + 1))
	// Reserve fixed mock store IDs too, including when the previous tool populated
	// metadata without advancing the allocator.
	end, err := allocIDs(ctx, cli, h, 1)
	if err != nil {
		return 0, 0, err
	}
	bound := max(maxID, uint64(cfg.StoreCount))
	for end < bound {
		end, err = allocIDs(ctx, cli, h, uint32(min(bound-end, uint64(math.MaxUint32))))
		if err != nil {
			return 0, 0, err
		}
	}
	end, err = allocIDs(ctx, cli, h, count)
	if err != nil {
		return 0, 0, err
	}
	for i := 1; i <= cfg.StoreCount; i++ {
		cctx, cancel = context.WithTimeout(ctx, requestTimeout)
		resp, e := cli.PutStore(cctx, &pdpb.PutStoreRequest{Header: h, Store: store(uint64(i))})
		cancel()
		if e = responseError(resp.GetHeader(), e); e != nil {
			return 0, 0, e
		}
	}
	return end - uint64(count) + 1, version, nil
}

func run(ctx context.Context, cfg *config.Config) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	tlsConfig, err := cfg.Security.ToClientTLSConfig()
	if err != nil {
		return err
	}
	conn, err := grpcutil.GetClientConn(ctx, cfg.PDAddr, tlsConfig)
	if err != nil {
		return err
	}
	defer conn.Close()
	cli := pdpb.NewPDClient(conn)
	cctx, stop := context.WithTimeout(ctx, requestTimeout)
	members, err := cli.GetMembers(cctx, &pdpb.GetMembersRequest{})
	stop()
	if err = responseError(members.GetHeader(), err); err != nil {
		return err
	}
	h := &pdpb.RequestHeader{ClusterId: members.GetHeader().GetClusterId()}
	firstID, version, err := prepare(ctx, cfg, cli, h)
	if err != nil {
		return err
	}
	httpCli := pdHttp.NewClient("tools-heartbeat-bench", []string{cfg.PDAddr}, pdHttp.WithTLSConfig(tlsConfig))
	defer httpCli.Close()
	opts := config.NewOptions(cfg)
	m := metrics.New(prometheus.DefaultRegisterer)
	ids := make(chan uint64, 4096)
	pulls := make(chan heartbeatPull, cfg.StoreCount)
	stores := make(chan storePull, cfg.StoreCount)
	controls := make(chan *pdpb.RegionHeartbeatResponse, 4096)
	group, ctx := errgroup.WithContext(ctx)
	{
		group.Go(func() error {
			for {
				end, e := allocIDs(ctx, cli, h, uint32(cap(ids)))
				if e != nil {
					if ctx.Err() != nil && status.Code(e) == codes.Canceled {
						return nil
					}
					return e
				}
				for id := end - uint64(cap(ids)) + 1; id <= end; id++ {
					select {
					case ids <- id:
					case <-ctx.Done():
						return nil
					}
				}
			}
		})
	}
	var connections []*grpc.ClientConn
	defer func() {
		for _, cc := range connections {
			_ = cc.Close()
		}
	}()
	for store := uint64(1); store <= uint64(cfg.StoreCount); store++ {
		cc, e := grpcutil.GetClientConn(ctx, cfg.PDAddr, tlsConfig)
		if e != nil {
			cancel()
			_ = group.Wait()
			return e
		}
		connections = append(connections, cc)
		client := pdpb.NewPDClient(cc)
		stream, e := client.RegionHeartbeat(ctx)
		if e != nil {
			_ = cc.Close()
			cancel()
			_ = group.Wait()
			return e
		}
		group.Go(func() error {
			replies := make(chan *heartbeat, 1)
			for {
				select {
				case pulls <- heartbeatPull{store, replies}:
				case <-ctx.Done():
					return nil
				}
				var packet *heartbeat
				select {
				case packet = <-replies:
				case <-ctx.Done():
					return nil
				}
				start := time.Now()
				m.Lag.Observe(max(0, start.Sub(packet.due).Seconds()))
				e := stream.Send(packet.request)
				m.InFlight.Add(-1)
				m.SendTime.Observe(time.Since(start).Seconds())
				if e != nil {
					if status.Code(e) == codes.Canceled && ctx.Err() != nil {
						return nil
					}
					m.Errors.Add(1)
					return fmt.Errorf("store %d heartbeat send: %w", store, e)
				}
				m.Sent.Add(1)
				if packet.initial {
					m.InitialSent.Add(1)
				}
			}
		})
		group.Go(func() error {
			for {
				resp, e := stream.Recv()
				if e != nil {
					if status.Code(e) == codes.Canceled && ctx.Err() != nil {
						return nil
					}
					m.Errors.Add(1)
					return fmt.Errorf("store %d heartbeat receive: %w", store, e)
				}
				if isStaleHeartbeat(resp.GetHeader().GetError()) {
					m.Stale.Add(1)
					continue
				}
				if e = responseError(resp.GetHeader(), nil); e != nil {
					m.Errors.Add(1)
					return e
				}
				if cfg.ExecuteOperators {
					select {
					case controls <- resp:
					case <-ctx.Done():
						return nil
					}
				}
			}
		})
		group.Go(func() error {
			err := reportStore(ctx, client, h, store, stores)
			if err != nil {
				m.Errors.Add(1)
			}
			return err
		})
	}
	world := newWorkload(cfg, h, firstID, version, ids, m, time.Time{})
	// Model allocation can take seconds at scale; preload starts afterwards.
	world.start = time.Now().Truncate(time.Second)
	group.Go(func() error {
		defer cancel()
		err := drive(ctx, world, opts, httpCli, pulls, stores, controls)
		if err != nil {
			m.Errors.Add(1)
		}
		return err
	})
	group.Go(func() error { return serve(ctx, cfg, opts) })
	if cfg.DeleteOperators {
		group.Go(func() error {
			ticker := time.NewTicker(30 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return nil
				case <-ticker.C:
					if e := httpCli.DeleteOperators(ctx); e != nil {
						return e
					}
				}
			}
		})
	}
	err = group.Wait()
	log.Info("heartbeat benchmark finished", zap.Uint64("planned", m.Planned.Load()), zap.Uint64("sent", m.Sent.Load()), zap.Uint64("coalesced", m.Coalesced.Load()), zap.Uint64("errors", m.Errors.Load()), zap.Uint64("stale", m.Stale.Load()))
	return err
}

func reportStore(ctx context.Context, cli pdpb.PDClient, h *pdpb.RequestHeader, id uint64, pulls chan<- storePull) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	last := time.Now().Add(time.Duration(id%10)*time.Second - time.Second*10)
	replies := make(chan *pdpb.StoreStats, 1)
	for {
		select {
		case <-ctx.Done():
			return nil
		case now := <-ticker.C:
			if now.Sub(last) >= 10*time.Second {
				select {
				case pulls <- storePull{id, replies}:
				case <-ctx.Done():
					return nil
				}
				var stats *pdpb.StoreStats
				select {
				case stats = <-replies:
				case <-ctx.Done():
					return nil
				}
				cctx, cancel := context.WithTimeout(ctx, requestTimeout)
				resp, e := cli.StoreHeartbeat(cctx, &pdpb.StoreHeartbeatRequest{Header: h, Stats: stats})
				cancel()
				if e = responseError(resp.GetHeader(), e); e != nil {
					if status.Code(e) == codes.Canceled && ctx.Err() != nil {
						return nil
					}
					return fmt.Errorf("store %d store heartbeat: %w", id, e)
				}
				last = now
			}
			cctx, cancel := context.WithTimeout(ctx, requestTimeout)
			resp, e := cli.ReportMinResolvedTS(cctx, &pdpb.ReportMinResolvedTsRequest{Header: h, StoreId: id, MinResolvedTs: tsoutil.TimeToTS(time.Now())})
			cancel()
			if e = responseError(resp.GetHeader(), e); e != nil {
				if status.Code(e) == codes.Canceled && ctx.Err() != nil {
					return nil
				}
				return e
			}
		}
	}
}

func drive(ctx context.Context, w *workload, opts *config.Options, httpCli pdHttp.Client, pulls <-chan heartbeatPull, stores <-chan storePull, controls <-chan *pdpb.RegionHeartbeatResponse) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	w.metrics.Phase.Set(-1)
	measuredAt := int64(-1)
	phase := 0
	phaseEnd := int64(0)
	drainingAt := int64(-1)
	lastSent := uint64(0)
	lastLog := time.Now()
	for {
		select {
		case <-ctx.Done():
			return nil
		case pull := <-pulls:
			w.stores[pull.store].waiter = pull.reply
			w.dispatch(pull.store)
		case pull := <-stores:
			pull.reply <- w.storeHeartbeat(pull.store)
		case resp := <-controls:
			if drainingAt < 0 {
				if err := w.control(resp); err != nil {
					return err
				}
			}
		case now := <-ticker.C:
			tick := int64(now.Sub(w.start) / time.Second)
			if drainingAt >= 0 {
				w.now = tick
				w.metrics.Queued.Set(float64(w.queued))
				if w.queued == 0 && w.metrics.InFlight.Load() == 0 {
					return nil
				}
				if tick-drainingAt >= 30 {
					return errors.New("heartbeat backlog did not drain within 30 seconds")
				}
				continue
			}
			for w.now < tick {
				if err := w.step(ctx, w.now+1, measuredAt >= 0); err != nil {
					if ctx.Err() != nil {
						return nil
					}
					return err
				}
				if measuredAt < 0 {
					continue
				}

				duration := w.cfg.Duration.Duration
				if duration == 0 && w.cfg.Round > 0 && len(w.cfg.Phases) == 0 {
					duration = time.Duration(w.cfg.Round) * time.Minute
				}
				done := duration > 0 && time.Duration(w.now-measuredAt)*time.Second >= duration
				if !done && len(w.cfg.Phases) > 0 && w.now >= phaseEnd {
					phase++
					done = phase == len(w.cfg.Phases)
					if !done {
						p := w.cfg.Phases[phase]
						w.setProfile(p.WorkloadOptions, p.WakeRatio, true)
						opts.SetWorkload(p.WorkloadOptions)
						phaseEnd += int64(p.Duration.Duration / time.Second)
						w.metrics.Phase.Set(float64(phase))
						log.Info("workload phase started", zap.Int("phase", phase))
					}
				} else if !done && len(w.cfg.Phases) == 0 {
					if p := opts.Snapshot(); p != w.profile {
						w.setProfile(p, 0, true)
					}
				}
				if done {
					drainingAt = w.now
					w.metrics.Phase.Set(-2)
					log.Info("measured workload ended; draining heartbeats", zap.Int("queued", w.queued))
					break
				}
			}
			w.metrics.SimulationLag.Set(max(0, time.Since(w.start).Seconds()-float64(w.now)))
			w.metrics.Queued.Set(float64(w.queued))
			if measuredAt < 0 && w.metrics.InitialSent.Load() == uint64(len(w.regions)) {
				cctx, cancel := context.WithTimeout(ctx, requestTimeout)
				stats, err := httpCli.GetRegionStatusByKeyRange(cctx, &pdHttp.KeyRange{}, true)
				cancel()
				if err != nil {
					return err
				}
				if stats.Count != len(w.regions) {
					continue
				}
				measuredAt = w.now
				if len(w.cfg.Phases) > 0 {
					p := w.cfg.Phases[0]
					w.setProfile(p.WorkloadOptions, p.WakeRatio, true)
					opts.SetWorkload(p.WorkloadOptions)
					phaseEnd = w.now + int64(p.Duration.Duration/time.Second)
				}
				w.metrics.Phase.Set(0)
				log.Info("preload complete; measured workload started", zap.Int("regions", len(w.regions)), zap.Int64("tick", w.now))
			}
			if now.Sub(lastLog) >= 10*time.Second {
				sent := w.metrics.Sent.Load()
				log.Info("heartbeat workload", zap.Float64("sent-per-second", float64(sent-lastSent)/now.Sub(lastLog).Seconds()), zap.Int("queued", w.queued), zap.Uint64("coalesced", w.metrics.Coalesced.Load()))
				lastSent = sent
				lastLog = now
			}
		}
	}
}

func serve(ctx context.Context, cfg *config.Config, opts *config.Options) error {
	gin.SetMode(gin.ReleaseMode)
	engine := gin.New()
	engine.Use(gin.Recovery())
	pprof.Register(engine)
	engine.GET("/metrics", mcsutils.PromHandler())
	engine.GET("/config", func(c *gin.Context) {
		snapshot := cfg.Clone()
		snapshot.WorkloadOptions = opts.Snapshot()
		c.JSON(http.StatusOK, snapshot)
	})
	engine.PUT("/config", func(c *gin.Context) {
		if len(cfg.Phases) > 0 {
			c.String(http.StatusBadRequest, "timed phases own the workload configuration")
			return
		}
		next := cfg.Clone()
		next.WorkloadOptions = opts.Snapshot()
		if err := c.ShouldBindJSON(&next.WorkloadOptions); err != nil {
			c.String(http.StatusBadRequest, "%s", err)
			return
		}
		if err := next.Validate(); err != nil {
			c.String(http.StatusBadRequest, "%s", err)
			return
		}
		opts.SetOptions(next)
		c.String(http.StatusOK, "workload updated")
	})
	server := &http.Server{Addr: cfg.StatusAddr, Handler: engine, ReadHeaderTimeout: requestTimeout}
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = server.Close()
		case <-done:
		}
	}()
	err := server.ListenAndServe()
	close(done)
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}
