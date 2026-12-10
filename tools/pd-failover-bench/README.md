# PD failover benchmark

A small real-process benchmark for PD leader switches. It starts its own three
PD servers on loopback with ephemeral ports and new data directories. No TiDB,
TiKV, Kubernetes, failpoints, or existing cluster is required. It never attaches
to or kills an external cluster.

Two scenarios run by default, three switches each:

- `transfer`: POST the leader transfer API, rotating the target member.
- `kill`: SIGKILL the current leader and keep it down until another member and
  the TSO probe have recovered. Then restart it using the same data directory.

All three members must be healthy before the next round. A long-lived PD client
is reused throughout the run, including service discovery and SDK retries. Each
round warms up a serial, low-load GetTS probe before injecting the switch.

## Run

From the repository root on Linux or macOS:

```sh
make bench-failover
make bench-failover FAILOVER_BENCH_ARGS='--rounds 5 --scenarios transfer,kill'
```

To benchmark an already built server:

```sh
make pd-failover-bench
./bin/pd-failover-bench --pd-server ./bin/pd-server --rounds 3
```

Flags:

| Flag | Default | Meaning |
| --- | --- | --- |
| `--pd-server` | `./bin/pd-server` | Server executable |
| `--scenarios` | `transfer,kill` | Distinct scenarios to run; use `--rounds` for repetition |
| `--rounds` | `3` | Switches per scenario |
| `--warmup` | `2s` | Successful probe window before injection |
| `--stable` | `1s` | Successful probe window after observing the new leader |
| `--interval` | `10ms` | Minimum serial probe spacing and leader polling delay |
| `--request-timeout` | `3s` | Per-GetTS deadline, including SDK retries |
| `--timeout` | `60s` | Startup, switch, or cluster restoration timeout |
| `--output` | `artifacts/pd-failover` | Parent directory for a unique run directory |

## Results

Each run saves `summary.json`, per-round request histories, and `pd-N.log` files.
The summary records the server version, configuration, each switch, and failures.
Request timestamps use milliseconds relative to that round's probe start;
`trigger_ms` in the round summary locates the injection in the same timeline.
Durations use the benchmark process's monotonic clock.

| Per-round field | Meaning |
| --- | --- |
| `injection_ms` | Time to submit transfer or kill and reap the old leader |
| `leader_observed_ms` | Injection start to observing the new member report itself as PD leader |
| `tso_recovery_ms` | Injection start to the first successful completion in the final error-free observation window; only requests started after the new leader observation qualify |
| `max_request_latency_ms` | Maximum GetTS latency for calls completing after injection, including failures and SDK retries |
| `max_success_gap_ms` | Maximum gap between successful completions, including the last pre-injection success; an unfinished outage is reported as a lower bound |
| `requests`, `errors` | Calls completing after injection and their failure count |

The recovery window spans successful **completions**, not elapsed idle time.
Recovery is confirmed only after the full `--stable` window. The probe also checks
that the new leader still reports itself as leader at the end. Every successful
TSO must strictly increase within the serial probe, including across the switch.
An intentionally cancelled request at the end is retained in the raw history
but excluded from request counts and latency statistics.

This is an empty-PD-cluster availability benchmark. It does not measure Region
metadata loading, scheduler readiness, SQL recovery, or throughput under load.
The serial probe pauses while a call is pending; use both success gaps and
request latency to interpret a stall. The default 10ms probe spacing is a sampling
limit, and leader observations also include HTTP latency and polling delay.
`tso_recovery_ms` is an observed recovery bound, not an exact server-ready time.

Latency values are reported without a performance threshold. Transient GetTS
errors during a switch are recorded. Startup failure,
injection failure, recovery timeout, timestamp regression, or restoration failure
exits nonzero and retains available results. Compare the same scenario, round
count, client version, configuration, and runner when tracking changes.

## CI

The `PD Failover Benchmark` GitHub Actions workflow runs nightly on `tikv/pd` and
supports manual dispatch (including forks). It builds both binaries and uploads
JSON results and PD logs even on failure. It does not add a PR performance gate.
Another CI system can run the same `make bench-failover` target and archive
`artifacts/pd-failover/**/*.json` and `artifacts/pd-failover/**/*.log`.

## PR performance gate

The separate `PD Failover Performance Gate` workflow compares the PR merge
commit with its actual first parent in one `ubuntu-24.04` job. It verifies that
the second parent is the expected PR head, so a moving base branch cannot mix
unrelated changes into the comparison. Manual dispatch
compares the selected workflow revision with `baseline_ref` (default `master`).
It builds the same measurement source against each revision's own PD client and
server, so client recovery changes are included in the comparison.

The gate runs 20 independent pairs, creating fresh clusters for every benchmark
invocation. Each invocation performs one transfer and one SIGKILL switch. Pair
order alternates between base/candidate and candidate/base. Builds finish before
measurement begins; the versions never run concurrently.

The primary metric is `max_success_gap_ms`, evaluated separately for each
scenario. For each pair, the gate divides the candidate's gap by the baseline's
gap. The allowed regression is **10% in the median of these paired ratios**.
This is a client-visible outage budget for this empty-cluster workload; it is
not a p95/p99 or per-request latency guarantee. Other latency fields remain in
the raw reports for diagnosis.

The comparison uses an exact binomial/order-statistic confidence interval for
the paired median, with a Bonferroni adjustment for both scenarios (at least
95% simultaneous coverage under independent, identically distributed pairs).
The sample count is fixed before measurement; there are no retries until green.

- `pass`: both intervals lie entirely at or below `1.10`.
- `regression`: at least one interval lies entirely above `1.10`.
- `inconclusive`: the observations do not establish either outcome.

Only `pass` exits zero. Inconclusive measurements, invalid/missing results,
revision/configuration mismatches and benchmark failures exit nonzero. A noisy
runner can therefore block the check without establishing a product regression.
JSON comparisons, complete request histories, runner metadata and logs are
uploaded on failure. Pinning the OS label does not freeze the hosted image or
eliminate host scheduling and I/O variation.
After a successful measurement, its PD data directories are removed to bound
disk usage across fresh clusters; JSON observations and logs remain intact.

Before making this check required, validate same-version A/A comparisons on the
chosen runner and check that a known slowdown is detected. This PR changes no
server/client runtime code, so its first PR comparisons also provide A/A evidence.
More samples or a dedicated runner may be needed to resolve a 10% budget. Making
the check required for merging is a repository branch-protection/ruleset setting.

To compare already-built binaries (Python 3.8 or later):

```sh
python3 tools/pd-failover-bench/gate.py \
  --baseline-probe /path/to/base/bin/pd-failover-bench \
  --baseline-server /path/to/base/bin/pd-server \
  --baseline-revision BASE_COMMIT_SHA \
  --candidate-probe /path/to/candidate/bin/pd-failover-bench \
  --candidate-server /path/to/candidate/bin/pd-server \
  --candidate-revision CANDIDATE_COMMIT_SHA \
  --pairs 20 --max-regression-percent 10
```

Both probes must use identical measurement source and settings, linked against
their respective client revisions. For an A/A comparison, supply the same probe,
server and revision for both roles. Every invocation saves a new directory under
`artifacts/pd-failover-gate/`; failed attempts are retained.
