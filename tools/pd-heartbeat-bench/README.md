# pd-heartbeat-bench

Simulate many TiKV stores and regions using real gRPC heartbeat streams. Choose
the cluster size first, then add idle regions, metadata changes, wakes or hotspots
to the workload you want to measure.

## Run

Use a dedicated PD-only cluster. The tool bootstraps mock metadata and executes
scheduling commands; its stores do not contain real data.

Start a PD-only cluster in another terminal:

```sh
tiup playground nightly --pd 1 --kv 0 --db 0 --without-monitor
```

From the repository root, build the tool and run a small workload:

```sh
make pd-heartbeat-bench
cat > /tmp/pd-heartbeat-bench.toml <<'TOML'
store-count = 10
region-count = 10000
replica = 3
duration = "2m"
TOML
bin/pd-heartbeat-bench --pd-endpoints 127.0.0.1:2379 \
  --config /tmp/pd-heartbeat-bench.toml
```

This creates 10 stores and 10,000 logical regions, with three replicas per region.
By default all regions report every 60 seconds, no hot traffic or synthetic
changes are injected, and PD's scheduling commands are executed. Initialization
reports every region once over 60 seconds and verifies that PD has this run's
region IDs and epochs before starting the two-minute measurement. Allow up to
30 seconds to finish accepted transitions and drain sends at the end. Logs mark the start and end of measurement.

For 100 stores and two million regions, the template runs one steady workload
with 10% background active regions and 90% idle regions:

```sh
bin/pd-heartbeat-bench --pd-endpoints 127.0.0.1:2379 \
  --config tools/pd-heartbeat-bench/config-template.toml
curl -fsS http://127.0.0.1:20180/metrics
```

Pin the PD binary/version and use a fresh PD data directory for each controlled
comparison. Keep the configuration, PD schedulers and generator resources the same.
Each store opens its own connection, so provision the generator's memory, CPU,
and file descriptor limit for the selected topology.

## Choose a workload

Cluster and workload parameters go in the TOML file. Only connection, status,
logging, TLS, epoch and duration options have command-line flags; for example,
use `region-count = 1000000` in TOML, not `--region-count`.

| TOML parameter | Default | Meaning and unit |
| --- | --- | --- |
| `store-count` | `50` | Number of simulated TiKV stores |
| `region-count` | `1000000` | Total logical regions; does not count their replica copies |
| `replica` | `3` | Copies per region, including its leader; cannot exceed `store-count` |
| `duration` | `"0s"` | Measured time, excluding preload and drain; zero runs until interrupted, or until the last phase ends |
| `report-ratio` | `1.0` | Fraction of **all regions** kept awake: `0.1` means 10% report every 60s; the remaining idle regions report every 300s |
| `hot-read-ratio`, `hot-write-ratio` | `0` | Independent fractions of **all regions** with read/write traffic; hot regions also stay awake |
| `read-bytes-per-second`, `write-bytes-per-second` | `0` | Bytes/s **per selected hot region**, not cluster totals; `65536` = 64 KiB/s. Zero uses 16 KiB/s; set the corresponding hot ratio to zero to disable traffic |
| `wake-rate` | `0` | Random wake attempts/s across all regions; a wake triggers a report and keeps the region awake for 60s |
| `leader-rate` | `0` | Injected leader-transfer attempts/s across all regions; needs an eligible non-leader voter |
| `peer-rate` | `0` | Injected replica-move attempts/s across all regions; needs a spare store. Adds a learner, waits 5s for its snapshot, promotes it, then removes the old peer 1s later |
| `execute-operators` | `true` | Execute PD's scheduling responses. Set false to measure a fixed external workload without applying those responses |

Ratios are in `[0, 1]`; event rates are non-negative and may be fractional. The active,
hot-read and hot-write sets can overlap, so their ratios do not add up to a total.
Hot regions, temporary wakes and unfinished operations can keep additional
regions awake. Rates must not exceed `2^53`, the exact integer range used for event budgets.
Rates count **event attempts, not heartbeats or guaranteed unique
regions**. Busy regions or ineligible topologies can prevent a change. PD's own
commands are additional to injected changes when `execute-operators = true`;
setting `leader-rate = 0` and `peer-rate = 0` only disables injected changes.

| Scenario | What to change |
| --- | --- |
| More regions / more stores | Increase `region-count` / `store-count` independently |
| Mostly idle regions | Set `report-ratio = 0.01`; omit hot ratios and injected event rates |
| Frequent metadata updates | Add `leader-rate = 1000` and/or `peer-rate = 100` |
| Continuous wakes | Add `wake-rate = 100`; repeated selections can hit an already awake region |
| Read/write hotspots | Set `hot-read-ratio = 0.01` and/or `hot-write-ratio = 0.01`, then choose their byte rates |
| A simultaneous wake burst / moving hotspots | Use timed phases below |

Without hotspots, injected changes or PD scheduling, periodic region heartbeat
rate is approximately `N * (a / 60 + (1 - a) / 300)` per second, where `N` is
`region-count` and `a` is `report-ratio`. For one million regions and `a = 0.1`,
that is about 4,667/s. This excludes preload and store heartbeats; actual delivered
load also depends on queueing and transport backpressure.

### Timed phases

Use this as a **complete alternative configuration** to test several scenarios
in one run. Global topology stays fixed. Each `[[phases]]` entry replaces the
entire workload: omitted workload fields become zero, and do not inherit values
from the top level or the previous phase. Hot byte rates of zero still mean
16 KiB/s per hot region.

```toml
store-count = 100
region-count = 2000000
replica = 3

# 1. Mostly idle: only 5% stay awake.
[[phases]]
duration = "2m"
report-ratio = 0.05

# 2. Keep that background; inject leader and replica changes each second.
[[phases]]
duration = "2m"
report-ratio = 0.05
leader-rate = 1000
peer-rate = 100

# 3. Stop injecting changes; wake 50% once on entry and add hotspots.
[[phases]]
duration = "1m"
report-ratio = 0.05
wake-ratio = 0.5
hot-read-ratio = 0.01
hot-write-ratio = 0.01
read-bytes-per-second = 65536
write-bytes-per-second = 131072

# 4. Keep the same hot traffic, but select different hot regions.
[[phases]]
duration = "2m"
report-ratio = 0.05
hot-read-ratio = 0.01
hot-write-ratio = 0.01
read-bytes-per-second = 65536
write-bytes-per-second = 131072
hot-seed = 1
```

Phase `duration` must be a positive whole number of seconds. `wake-ratio` is a
one-off fraction of **all regions** woken on phase entry; `wake-rate` is continuous
attempts/s. `hot-seed` defaults to zero; changing it reselects the hot regions
without changing placement. Existing pending operations finish across phase
boundaries. The example measures seven minutes after preload and stops after
the last phase. A top-level `duration` or explicit `--duration` can cap the total
measured time, including when phases are configured.

### Other settings

| TOML parameter | Default | Purpose |
| --- | --- | --- |
| `region-size`, `region-keys` | `"256MiB"`, `2560000` | Initial size and key count of each region, used in heartbeat metadata and store inventory |
| `store-capacity` | `"20TiB"` | Reported capacity per store; choose it to fit the replica inventory |
| `random-seed` | `1` | Seed for placement, population selection and injected events; keep it fixed for comparisons |
| `epoch-ver` | `1` | Minimum initial region epoch version; initialization raises it above existing metadata |

Command-line flags are `--config`, `--pd-endpoints` (one PD leader address),
`--duration`, `--status-addr` (default `127.0.0.1:20180`), `--log-file`,
`--epoch-ver`, and TLS flags `--cacert`, `--cert`, `--key`. Explicit flags override
the corresponding file settings. Legacy options are described below.

## Model and limits

The heartbeat producer follows TiKV raftstore v1 at
[`0d3207800f35`](https://github.com/tikv/tikv/tree/0d3207800f350a8e32a99cec496be703bc48e641).
A single state owner advances a one-second timing wheel; independent store
workers send immutable snapshots through one FIFO per store. Each trigger creates
a request immediately, including its metadata and sampling interval. Requests
remain on their originating store stream across leader changes. There is no
global send-round barrier and no goroutine or timer per region. Store heartbeats run every 10 seconds independently
of region heartbeats. Periodic reports are spread across stores and time.
Background and hot populations are stable, seeded and independent of the current
leader's store. Event generation follows wall-clock time independently of send
progress. A one-replica region transfers leadership before removing its old peer.

Initialization allocates region/peer IDs through PD and scans old metadata in
bounded pages. Repeated runs use fresh IDs and an epoch above existing regions,
rather than replaying stale terms. Reuse assumes the same mock store population.
With at least three regions, initial ranges include default APIv2 keyspace
boundaries so PD need not split the inventory during initialization.

Flow counters and the last region-report baseline belong to each peer. Every
generated heartbeat advances its peer's baseline, including intervals shorter
than PD's three-second hot-cache minimum. PD applies its usual filtering; the
generator does not combine short samples. A new leader uses its own peer's last
report rather than inheriting the previous leader's interval. Write bytes accrue
on all replicas; reads and logical queries accrue on the leader. Snapshot-created
peers begin accumulating write bytes at creation. Region and store heartbeats
have independent flow intervals.

This compact profile derives keys at 64 bytes/key and queries at 128 bytes/query.
Store read-peer admission uses TiKV's fixed ten-second thresholds. With these
proportional rates and zero CPU, the byte/key floor is 80 KiB per report.
Fewer than 5,000 eligible peers are all reported; larger populations report the
union of the top 1,000 peers by read keys, bytes, queries, unified-read CPU and
scheduler CPU. CPU values remain zero and participate in selection. Read-key
and query ties follow byte order; byte and CPU ties use region ID for
reproducibility. TiKV leaves tie selection and output order unspecified. Store inventory includes idle replicas, and pending snapshots update
send/receive snapshot counts.

PD's transfer-leader, ChangePeer and ChangePeerV2 responses use the same state
transitions as injected changes, with epoch checks and immutable metadata. Joint
entry can retain a demoting leader; joint exit waits for leadership to move.
Commands for a region undergoing an injected peer move wait for it to finish.
At the end, new events and periodic reports stop while accepted snapshots,
injected moves and joint-state exits finish. New PD operator steps are ignored
during drain, except leadership transfers and joint exits needed to finish an
accepted joint transition; this does not wait for all PD operators to disappear.
With `execute-operators = false`, PD operators can remain outstanding; configure
PD scheduling consistently across runs.

Active/idle populations approximate raftstore v1 hibernation; they do not execute
its Raft-dependent wake/sleep checks. This profile models control-plane state,
not Raft or disk execution. Snapshot progress uses fixed delays; CPU, buckets, follower reads, split/merge, witnesses,
and leader reconnection are not modeled. An unsupported split/merge/witness
operator or an unexpected transport/PD error fails the run.

### Legacy configuration

For new configurations, use the parameters above. The following older options
remain readable:

- `leader-update-ratio`, `epoch-update-ratio`, `space-update-ratio`: default zero;
  converted to attempted leader, replica-move and size-change events per second
  as `region-count * ratio / 60`. Explicit `leader-rate`/`peer-rate` add to them.
- `flow-update-ratio` and `hot-store-count`: default zero; select a stable legacy
  hot population using initial placement when both modern hot ratios are zero.
  Prefer independent read/write ratios for new runs.
- `round`: default zero; measured minutes when no phase/duration is supplied.
- `sample` and `metrics-addr` (also `--metrics-addr`): accepted but have no effect.
  Metrics are exported by the status server.
- `delete-operators`: default false; requires `execute-operators = false` and is
  only useful for deliberately synthetic operator churn.

## Results

The status server exports `/metrics`, `/config`, and pprof endpoints. `PUT /config`
atomically updates supplied workload fields when no timed phases are configured; with
phases, `GET /config` shows the active phase's workload.

Use these generator metrics alongside PD's own heartbeat receive/ok/error
counters, processing histograms, asynchronous task backlog, CPU, heap and GC:

| Metric suffix (prefix `pd_heartbeat_bench_`) | Meaning |
| --- | --- |
| `planned_total` | Heartbeat triggers from timers and state changes |
| `sent_total` | Successful client `Send` calls |
| `preloaded_total` | First heartbeat sends completed |
| `queued_heartbeats` | Requests waiting to be sent |
| `send_lag_seconds` | Request generation to client send |
| `send_duration_seconds` | Client send/backpressure duration |
| `simulation_lag_seconds` | Generator clock delay |
| `events_total{type}` | Applied workload/control transitions |
| `errors_total` | Unexpected benchmark errors |
| `stale_total` | PD rejected an overtaken old region heartbeat |
| `phase` | Phase index; -1 preload, -2 drain |

Every generated region heartbeat occupies its own queue position. Slow streams
retain requests in FIFO order, matching TiKV's unbounded client queue. Memory
therefore grows with backlog; use queue depth, send lag and simulation lag to
identify a load the generator or PD cannot keep up with. The former
`coalesced_total` and `queued_regions` metrics have been replaced by
`queued_heartbeats` because queue entries are requests, not unique regions.
A successful `Send` is not PD acceptance: RegionHeartbeat has no
per-message success ACK. Old/new leader streams can arrive out of order; PD
stale-region rejections are counted separately. Include these in the difference
between sent and accepted traffic.

Client logs report wall-time send rates. Histogram data remains bounded. Query
PD histogram buckets over the complete measured phase to compute p99; do not
average per-window p99s. The old in-process Prometheus polling and
`/metrics-collect` summaries have been replaced by exported metrics so scraping
cannot control heartbeat generation.

## Validation

From `tools/`:

```sh
go test -race ./pd-heartbeat-bench/... ./utils
go test ./pd-heartbeat-bench -run '^$' -bench BenchmarkSteadyWorkload -benchtime=10x -benchmem
```

The benchmark exercises one million regions and one thousand stores without
network I/O. It measures generator work, not PD throughput.
