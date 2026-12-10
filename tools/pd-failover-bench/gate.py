#!/usr/bin/env python3
# Copyright 2026 TiKV Project Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Compare paired PD failover measurements against a relative outage budget."""

import argparse
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import statistics
import subprocess
import tempfile


SCENARIOS = ("transfer", "kill")
METRIC = "max_success_gap_ms"
CONFIDENCE = 0.95


def median_bounds(values):
    """Exact order-statistic interval, Bonferroni-adjusted for both scenarios.

    For independent pairs with a common continuous ratio distribution, the
    number below its median is Binomial(n, 1/2). Choose symmetric ranks whose
    combined tails are at most (1 - CONFIDENCE) / len(SCENARIOS).
    """
    ordered = sorted(values)
    tail = 0.0
    rank = None
    for index in range(len(ordered) // 2):
        tail += math.comb(len(ordered), index) / 2 ** len(ordered)
        if tail > (1 - CONFIDENCE) / (2 * len(SCENARIOS)):
            break
        rank = index
    if rank is None:
        raise ValueError("too few pairs for a finite simultaneous 95% median interval")
    return ordered[rank], ordered[-rank - 1]


def compare(pairs, regression_percent):
    limit = 1 + regression_percent / 100
    results = {}
    for scenario in SCENARIOS:
        baseline = [pair["baseline"][scenario] for pair in pairs]
        candidate = [pair["candidate"][scenario] for pair in pairs]
        ratios = [new / old for old, new in zip(baseline, candidate)]
        lower, upper = median_bounds(ratios)
        if upper <= limit:
            status = "pass"
        elif lower > limit:
            status = "regression"
        else:
            status = "inconclusive"
        results[scenario] = {
            "status": status,
            "baseline_median_ms": statistics.median(baseline),
            "candidate_median_ms": statistics.median(candidate),
            "paired_median_ratio": statistics.median(ratios),
            "median_ratio_interval": [lower, upper],
            "paired_ratios": ratios,
        }
    statuses = {result["status"] for result in results.values()}
    if "regression" in statuses:
        status = "regression"
    elif "inconclusive" in statuses:
        status = "inconclusive"
    else:
        status = "pass"
    return status, results


def read_result(output, revision):
    summaries = list(output.glob("run-*/summary.json"))
    if len(summaries) != 1:
        raise ValueError(f"expected one summary in {output}, found {len(summaries)}")
    report = json.loads(summaries[0].read_text())
    if report.get("error"):
        raise ValueError(f"benchmark failed: {report['error']}")
    if not re.search(rf"^Git Commit Hash: {re.escape(revision)}$", report.get("server_version", ""), re.MULTILINE):
        raise ValueError("server version does not match the expected revision")
    values = {}
    for result in report["results"]:
        scenario = result["scenario"]
        if scenario not in SCENARIOS or scenario in values or result["round"] != 1 or result.get("error"):
            raise ValueError("expected one successful round per scenario")
        value = result[METRIC]
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
            raise ValueError(f"invalid {METRIC}: {value}")
        values[scenario] = value
    if set(values) != set(SCENARIOS):
        raise ValueError("missing scenario results")
    config = {key: value for key, value in report["config"].items() if key not in ("server", "output")}
    if config.get("rounds") != 1 or config.get("scenarios") != ",".join(SCENARIOS):
        raise ValueError("unexpected benchmark scenarios or round count")
    return values, config


def run_probe(probe, server, output, revision):
    output.mkdir(parents=True)
    command = [str(probe), "--pd-server", str(server), "--output", str(output),
               "--scenarios", ",".join(SCENARIOS), "--rounds", "1"]
    with (output / "benchmark.log").open("w") as log:
        with subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, start_new_session=True) as child:
            try:
                code = child.wait(timeout=15 * 60)
            except BaseException:
                os.killpg(child.pid, signal.SIGTERM)
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(child.pid, signal.SIGKILL)
                    child.wait()
                raise
    if code:
        raise ValueError(f"benchmark exited {code}; see {output / 'benchmark.log'}")
    values, config = read_result(output, revision)
    # The successful child has stopped its PD processes. Keep observations and
    # logs, but release the three etcd data directories before the next run.
    for data in output.glob("run-*/pd-[123]"):
        if data.is_dir():
            shutil.rmtree(data)
    return values, config


def measure(args, directory, report):
    expected_config = None
    for index in range(args.pairs):
        order = ("baseline", "candidate") if index % 2 == 0 else ("candidate", "baseline")
        pair = {"pair": index + 1, "order": order}
        for role in order:
            print(f"pair {index + 1}/{args.pairs}: {role}", flush=True)
            values, config = run_probe(
                getattr(args, f"{role}_probe"), getattr(args, f"{role}_server"),
                directory / f"pair-{index + 1:02d}" / role, getattr(args, f"{role}_revision"))
            if expected_config is None:
                expected_config = config
                report["benchmark_config"] = config
            elif config != expected_config:
                raise ValueError("benchmark configuration differs between measurements")
            pair[role] = values
        report["pairs"].append(pair)
    report["status"], report["results"] = compare(report["pairs"], args.max_regression_percent)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for role in ("baseline", "candidate"):
        parser.add_argument(f"--{role}-probe", type=Path, required=True)
        parser.add_argument(f"--{role}-server", type=Path, required=True)
        parser.add_argument(f"--{role}-revision", required=True)
    parser.add_argument("--pairs", type=int, default=20)
    parser.add_argument("--max-regression-percent", type=float, default=10)
    parser.add_argument("--output", type=Path, default=Path("artifacts/pd-failover-gate"))
    args = parser.parse_args()
    if not math.isfinite(args.max_regression_percent) or args.max_regression_percent < 0:
        parser.error("max-regression-percent must be finite and nonnegative")
    try:
        median_bounds([1.0] * args.pairs)
    except ValueError as error:
        parser.error(str(error))
    for role in ("baseline", "candidate"):
        if not re.fullmatch(r"[0-9a-f]{40}", getattr(args, f"{role}_revision")):
            parser.error(f"{role}-revision must be a full commit SHA")
        for kind in ("probe", "server"):
            key = f"{role}_{kind}"
            setattr(args, key, getattr(args, key).resolve(strict=True))
    args.output.mkdir(parents=True, exist_ok=True)
    directory = Path(tempfile.mkdtemp(prefix="run-", dir=args.output)).resolve()
    report = {
        "status": "error", "metric": METRIC, "confidence": CONFIDENCE,
        "max_regression_percent": args.max_regression_percent, "requested_pairs": args.pairs,
        "baseline_revision": args.baseline_revision, "candidate_revision": args.candidate_revision,
        "platform": platform.platform(), "pairs": [],
    }
    try:
        measure(args, directory, report)
    except (OSError, ValueError, KeyError, subprocess.SubprocessError, KeyboardInterrupt) as error:
        report["error"] = str(error) or "interrupted"
    finally:
        (directory / "comparison.json").write_text(json.dumps(report, indent=2) + "\n")
    lines = [f"PD failover performance gate: {report['status']}",
             f"Metric: `{METRIC}`; allowed paired median regression: {args.max_regression_percent:g}%.",
             f"Results: `{directory / 'comparison.json'}`"]
    for scenario, result in report.get("results", {}).items():
        low, high = result["median_ratio_interval"]
        lines.append(f"- {scenario}: {result['status']}; paired ratio interval [{low:.4f}, {high:.4f}]")
    if report.get("error"):
        lines.append(f"Error: {report['error']}")
    print("\n".join(lines), flush=True)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as summary:
            summary.write("\n".join(lines) + "\n")
    return 0 if report["status"] == "pass" else 1


def interrupt(_signum, _frame):
    raise KeyboardInterrupt


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupt)
    raise SystemExit(main())
