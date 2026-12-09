# pd-heartbeat-bench

Simulate the PD-visible behavior of many TiKV stores and regions over real gRPC
heartbeat streams. A single state owner advances a one-second timing wheel;
independent store workers send immutable snapshots. There is no global send-round
barrier and no goroutine or timer per region.

## Run

Use a dedicated PD-only cluster. The tool bootstraps mock metadata and executes
scheduling commands; its stores do not contain real data.

```sh
make pd-heartbeat-bench
# In another terminal:
tiup playground nightly --pd 1 --kv 0 --db 0 --without-monitor
bin/pd-heartbeat-bench --pd-endpoints 127.0.0.1:2379 \
  --config tools/pd-heartbeat-bench/config-template.toml
```

Pin the PD binary/version when comparing revisions. For a small initial run:

```toml
store-count = 10
region-count = 10000
replica = 3
duration = "2m"
report-ratio = 0.1
hot-read-ratio = 0.01
hot-write-ratio = 0.01
wake-rate = 20
leader-rate = 20
peer-rate = 2
execute-operators = true
```

`--duration` caps measured time, including when timed phases are configured.
Without phases or a duration, the workload runs until interrupted. The status
server defaults to `127.0.0.1:20180`; TLS flags are `--cacert`, `--cert`, `--key`.
Each store opens its own connection, so provision the generator's memory, CPU,
and file descriptor limit for the selected topology.

## Workload

Initialization allocates region/peer IDs through PD and scans old metadata in
bounded pages. Repeated runs use fresh IDs and an epoch above the existing
regions, rather than replaying stale terms. Reuse assumes the same mock store
population; use a fresh PD data directory for controlled version comparisons.
With at least three regions, initial ranges include default APIv2 keyspace
boundaries so PD need not split the inventory during initialization.
The initial inventory is reported over 60 seconds. Measurement starts after all
initial sends complete and PD's region count reaches the configured count.

- Awake regions report every 60 seconds; idle regions still refresh every
  300 seconds. Their initial offsets are distributed across stores and time.
- `report-ratio` selects a stable background active population. Independent
  `hot-read-ratio` and `hot-write-ratio` select regions that also stay awake.
  Temporary wakes and pending operations can enlarge the active population.
  Selection is seeded and independent of the current leader's store.
- `wake-rate`, `leader-rate`, and `peer-rate` are attempted events per second,
  independently of send progress. Wakes last 60 seconds. A peer move adds a
  learner, reports a five-second pending snapshot, promotes it, then removes
  the old peer one second later. A one-replica region transfers leadership
  before removing its old replica. Busy regions and topologies without an
  eligible destination cannot complete an injected move.
- Flow is integrated over the actual reporting interval. Read/write byte rates
  are independent and default to 16 KiB/s per selected hot region. This compact
  profile derives keys at 64 bytes/key and queries at 128 bytes/query. Logical
  read traffic is leader-local; write bytes are attributed to all replicas.
  Read-peer reports apply a reporting floor and bounded selection. Their three
  rankings agree because this profile derives keys and queries from bytes.
- Store region count and used space include idle replicas. Changes update store
  inventory and rates incrementally. Pending snapshots update send/receive
  snapshot counts. Region and store heartbeats have independent flow intervals.

`[[phases]]` entries replace the entire workload at a timed boundary; unspecified
workload fields are zero. Each phase needs a positive whole-second `duration`.
`wake-ratio` wakes a seeded fraction of all regions once on entry; `hot-seed`
changes the hot population. The template demonstrates idle load, sustained
churn, a wake burst, and moving hotspots. Phase boundaries are logged.

PD's transfer-leader, ChangePeer and ChangePeerV2 responses are applied to the
same state transitions as injected changes, with epoch checks and immutable
metadata. Joint consensus roles and pending learners are reported back to PD.
Joint entry can retain a demoting leader; joint exit waits for leadership to move.
Commands for a region undergoing an injected peer move wait for that move to
finish. `execute-operators = false` provides a fixed external workload for
comparisons without executing PD's control responses. Configure PD scheduling
consistently across runs; operators can remain outstanding in that mode.

This profile models control-plane state, not Raft or disk execution. Snapshot
progress uses fixed delays; CPU, buckets, follower reads, split/merge, witnesses,
and leader reconnection are not modeled. An unsupported split/merge/witness
operator or an unexpected transport/PD error fails the run. Stop generation
at the end of measurement and allow up to
30 seconds for pending sends to drain.

### Legacy configuration

Existing topology, size, seed, TLS, and status options remain available.
`leader-update-ratio`, `epoch-update-ratio` and `space-update-ratio` are converted
into attempted leader, peer-move and size-change events per 60 seconds against
the total region count. They are no longer selected once per send round or
limited to the background active set. Explicit `leader-rate`/`peer-rate` add to
these legacy rates. `flow-update-ratio` and `hot-store-count` select a stable
legacy hot population using **initial** placement; leadership changes do not
change a region's heat. Prefer the independent read/write ratios for new runs.
`round` is retained as measured minutes when no phase/duration is supplied.
The default workload has no injected churn. `sample` no longer retains raw
latency samples. `delete-operators` requires `execute-operators = false` and is
only useful for deliberately synthetic operator churn.

## Results

The tool exports `/metrics`, `/config`, and pprof endpoints. `PUT /config`
atomically updates workload fields when no timed phases are configured; with
phases, `GET /config` shows the active phase's workload.

Use these generator metrics alongside PD's own heartbeat receive/ok/error
counters, processing histograms, asynchronous task backlog, CPU, heap and GC:

| Metric suffix (prefix `pd_heartbeat_bench_`) | Meaning |
| --- | --- |
| `planned_total` | Heartbeat triggers from timers and state changes |
| `sent_total` | Successful client `Send` calls |
| `preloaded_total` | First heartbeat sends completed |
| `coalesced_total` | Triggers merged into an already pending region |
| `queued_regions` | Regions waiting to be sent |
| `send_lag_seconds` | First pending trigger to client send |
| `send_duration_seconds` | Client send/backpressure duration |
| `simulation_lag_seconds` | Generator clock delay |
| `events_total{type}` | Applied workload/control transitions |
| `errors_total` | Unexpected benchmark errors |
| `stale_total` | PD rejected an overtaken old region heartbeat |
| `phase` | Phase index; -1 preload, -2 drain |

A region occupies at most one pending queue position, including across leader
changes. Slow stores coalesce triggers into the latest region state; queues do
not grow with every missed update. Rising coalescing, queue length or lag means
the configured load is not being delivered as separate heartbeats. A successful
`Send` is not PD acceptance: RegionHeartbeat has no per-message success ACK.
Heartbeats from old/new leader streams can arrive out of order. PD stale-region
rejections are counted separately and do not stop the workload; include them in
the difference between sent and accepted traffic.

Client logs report wall-time send rates, not a burst rate divided by batch
sending time. Histogram data remains bounded. Query PD histogram buckets over
the complete measured phase to compute p99; do not average per-window p99s.
The old in-process Prometheus polling and `/metrics-collect` summaries have been
replaced by exported metrics so scraping cannot control heartbeat generation.

## Validation

From `tools/`:

```sh
go test -race ./pd-heartbeat-bench/... ./utils
go test ./pd-heartbeat-bench -run '^$' -bench BenchmarkSteadyWorkload -benchtime=10x -benchmem
```

The benchmark exercises one million regions and one thousand stores without
network I/O. It measures generator work, not PD throughput.
