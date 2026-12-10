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

"""Exercise regression decisions, measurement identity and paired execution."""

import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import gate


REVISION = "1" * 40


def pairs(ratios):
    return [{"baseline": {scenario: 100 for scenario in gate.SCENARIOS},
             "candidate": {scenario: 100 * ratio for scenario in gate.SCENARIOS}}
            for ratio in ratios]


class ComparisonTest(unittest.TestCase):
    def test_budget_and_uncertainty(self):
        for ratios, expected in [
            ([1.0] * 10, "pass"),
            ([1.1] * 10, "pass"),
            ([1.1001] * 10, "regression"),
            ([1.0] * 5 + [1.2] * 5, "inconclusive"),
            ([1.0] * 9 + [2.0], "pass"),
        ]:
            with self.subTest(ratios=ratios):
                status, _ = gate.compare(pairs(ratios), 10)
                self.assertEqual(status, expected)

    def test_each_scenario_must_pass(self):
        data = pairs([1.0] * 10)
        for pair in data:
            pair["candidate"]["kill"] = 150
        status, results = gate.compare(data, 10)
        self.assertEqual(status, "regression")
        self.assertEqual(results["transfer"]["status"], "pass")
        self.assertEqual(results["kill"]["status"], "regression")

    def test_exact_simultaneous_interval(self):
        # With ten pairs, the second and ninth ranks cover the median with
        # 1 - 2 * (1 + 10) / 1024 = 97.8515625% confidence per scenario.
        self.assertEqual(gate.median_bounds(list(range(10))), (1, 8))
        self.assertEqual(gate.median_bounds(list(range(20))), (4, 15))
        self.assertEqual(gate.median_bounds(list(range(7))), (0, 6))
        with self.assertRaisesRegex(ValueError, "too few pairs"):
            gate.median_bounds([1.0] * 3)


class ResultTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)
        self.summary = self.directory / "run-test" / "summary.json"
        self.summary.parent.mkdir()
        self.report = {
            "server_version": f"Git Commit Hash: {REVISION}\n",
            "config": {"server": "server", "output": "output", "rounds": 1,
                       "scenarios": "transfer,kill", "timeout_ns": 60_000_000_000},
            "results": [{"scenario": scenario, "round": 1, gate.METRIC: 100}
                        for scenario in gate.SCENARIOS],
        }

    def read(self):
        self.summary.write_text(json.dumps(self.report))
        return gate.read_result(self.directory, REVISION)

    def test_valid_results(self):
        values, config = self.read()
        self.assertEqual(values, {"transfer": 100, "kill": 100})
        self.assertNotIn("server", config)
        self.assertNotIn("output", config)

    def test_invalid_results_never_pass(self):
        original = copy.deepcopy(self.report)
        for value in [0, -1, float("nan"), float("inf"), True, "100"]:
            with self.subTest(value=value):
                self.report = copy.deepcopy(original)
                self.report["results"][0][gate.METRIC] = value
                with self.assertRaisesRegex(ValueError, "invalid"):
                    self.read()
        for change in [
            {"error": "recovery timeout"},
            {"server_version": "Git Commit Hash: wrong"},
            {"results": original["results"][:1]},
            {"results": original["results"] + original["results"][:1]},
        ]:
            with self.subTest(change=change):
                self.report = {**copy.deepcopy(original), **change}
                with self.assertRaises(ValueError):
                    self.read()

    def test_alternating_order_and_common_configuration(self):
        args = SimpleNamespace(pairs=10, max_regression_percent=10)
        for role in ("baseline", "candidate"):
            for kind in ("probe", "server", "revision"):
                setattr(args, f"{role}_{kind}", role)
        calls = []

        def run(probe, _server, _output, _revision):
            calls.append(probe)
            return {scenario: 100 for scenario in gate.SCENARIOS}, {"interval_ns": 10_000_000}

        report = {"pairs": []}
        with patch.object(gate, "run_probe", side_effect=run):
            gate.measure(args, self.directory, report)
        self.assertEqual(calls[:4], ["baseline", "candidate", "candidate", "baseline"])
        self.assertEqual(report["status"], "pass")
        with patch.object(gate, "run_probe", side_effect=[
            ({"transfer": 100, "kill": 100}, {"interval_ns": 10_000_000}),
            ({"transfer": 100, "kill": 100}, {"interval_ns": 20_000_000}),
        ]):
            with self.assertRaisesRegex(ValueError, "configuration differs"):
                gate.measure(args, self.directory, {"pairs": []})

    def test_cli_detects_slowdown_and_preserves_failed_measurement(self):
        probe = self.directory / "fake-probe"
        probe.write_text('''#!/usr/bin/env python3
import argparse
import json
from pathlib import Path
import re

parser = argparse.ArgumentParser()
for name in ["pd-server", "output", "scenarios", "rounds"]:
    parser.add_argument("--" + name)
args = parser.parse_args()
settings = json.loads(Path(args.pd_server).read_text())
directory = Path(args.output) / "run-fixture"
directory.mkdir()
(directory / "pd-1").mkdir()
if settings.get("fail"):
    raise SystemExit(7)
index = int(re.search(r"pair-(\\d+)", args.output).group(1)) - 1
value = settings["values"][index]
report = {
    "server_version": "Git Commit Hash: " + settings["revision"] + "\\n",
    "config": {"rounds": 1, "scenarios": args.scenarios},
    "results": [{"scenario": scenario, "round": 1, "max_success_gap_ms": value}
                for scenario in args.scenarios.split(",")],
}
(directory / "summary.json").write_text(json.dumps(report))
''')
        probe.chmod(0o700)
        baseline, candidate = self.directory / "base-server", self.directory / "candidate-server"
        baseline.write_text(json.dumps({"values": [100] * 10, "revision": REVISION}))
        command = [sys.executable, str(Path(gate.__file__)), "--pairs", "10", "--output", str(self.directory / "gate")]
        for role, server in [("baseline", baseline), ("candidate", candidate)]:
            command += [f"--{role}-probe", str(probe), f"--{role}-server", str(server),
                        f"--{role}-revision", REVISION]
        for settings, expected in [
            ({"values": [100] * 10}, "pass"),
            ({"values": [120] * 10}, "regression"),
            ({"values": [100] * 5 + [120] * 5}, "inconclusive"),
            ({"fail": True}, "error"),
        ]:
            with self.subTest(expected=expected):
                candidate.write_text(json.dumps({**settings, "revision": REVISION}))
                result = subprocess.run(command, capture_output=True, text=True, check=False)
                self.assertEqual(result.returncode, 0 if expected == "pass" else 1, result.stderr)
                reports = list((self.directory / "gate").glob("run-*/comparison.json"))
                latest = max(reports, key=lambda path: path.stat().st_mtime_ns)
                comparison = json.loads(latest.read_text())
                self.assertEqual(comparison["status"], expected)
                self.assertTrue(list(latest.parent.glob("pair-*/*/benchmark.log")))
                if expected == "error":
                    self.assertIn("exited 7", comparison["error"])
                    self.assertTrue(list(latest.parent.glob("pair-*/*/run-*/pd-1")))
                else:
                    self.assertFalse(list(latest.parent.glob("pair-*/*/run-*/pd-1")))


if __name__ == "__main__":
    unittest.main()
