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

from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().with_name("check-pr-diff-size.sh")


class PRDiffSizePreflightTest(unittest.TestCase):
    def check_diff_size(self, numstat, line_counts="", warnings=0, contains=()):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            numstat_path = root / "numstat.txt"
            numstat_path.write_bytes(numstat.encode("utf-8"))
            args = [str(SCRIPT), "--numstat-file", str(numstat_path)]
            if line_counts:
                line_counts_path = root / "line-counts.txt"
                line_counts_path.write_bytes(line_counts.encode("utf-8"))
                args.extend(["--line-counts-file", str(line_counts_path)])

            result = subprocess.run(
                args,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )

        summary = result.stdout.decode("utf-8", errors="replace")
        self.assertEqual(result.returncode, 0, summary)
        self.assertEqual(summary.count("WARNING:"), warnings, summary)
        for expected in contains:
            self.assertIn(expected, summary)

    def test_small_balanced_pr(self):
        self.check_diff_size(
            "120\t20\tclient.go\n180\t10\tclient_test.go\n3\t1\tREADME.md\n-\t-\timage.png\n",
            contains=(
                "| Production | 1 | 120 | 20 | 100 |",
                "| Tests | 1 | 180 | 10 | 170 |",
                "| Other | 1 | 3 | 1 | 2 |",
                "| Total (non-generated) | 3 | 303 | 31 | 272 |",
            ),
        )

    def test_single_large_test_file(self):
        self.check_diff_size(
            "450\t10\tclient_test.go\n",
            warnings=1,
            contains=(
                "WARNING: Large test files. Check for duplicated mock/cluster setup or per-case boilerplate "
                "that can be consolidated into existing suites, shared helpers, or table-driven tests.",
                "- 'client_test.go' (+450/-10)",
            ),
        )

    def test_growing_oversized_test_file(self):
        self.check_diff_size(
            "250\t10\tcluster_test.go\n",
            line_counts="1820\tcluster_test.go\n",
            warnings=1,
            contains=("WARNING: Growing oversized test files", "cluster_test.go", "+250/-10, 1820 lines"),
        )

    def test_growing_oversized_test_file_moved_to_parent_directory(self):
        self.check_diff_size(
            "150\t0\tdir/{sub => }/file_test.go\n",
            line_counts="1750\tdir/file_test.go\n",
            warnings=1,
            contains=("WARNING: Growing oversized test files", "- 'dir/file_test.go' (+150/-0, 1750 lines)"),
        )

    def test_net_deletion_on_oversized_test_file_does_not_warn(self):
        self.check_diff_size(
            "250\t400\tcluster_test.go\n",
            line_counts="1820\tcluster_test.go\n",
        )

    def test_small_touch_on_oversized_test_file_does_not_warn(self):
        self.check_diff_size(
            "80\t10\tcluster_test.go\n",
            line_counts="1820\tcluster_test.go\n",
        )

    def test_high_test_ratio(self):
        self.check_diff_size(
            "150\t10\tclient.go\n600\t20\tclient_test.go\n",
            warnings=2,
            contains=(
                "WARNING: Large test files.",
                "WARNING: High test-to-code ratio (80% of added Go lines, 600/750). "
                "Check for overlapping test scenarios or repeated test setup boilerplate.",
            ),
        )

    def test_exact_70_percent_ratio_does_not_warn(self):
        self.check_diff_size("300\t0\tclient.go\n350\t0\ta_test.go\n350\t0\tb_test.go\n")

    def test_ratio_only_warning_above_70_percent(self):
        self.check_diff_size(
            "299\t0\tclient.go\n350\t0\ta_test.go\n351\t0\tb_test.go\n",
            warnings=1,
            contains=("WARNING: High test-to-code ratio (70.1%",),
        )

    def test_large_production_pr_without_test_bloat(self):
        self.check_diff_size(
            "600\t50\tclient.go\n350\t20\tclient_test.go\n",
            contains=("| Total (non-generated) | 2 | 950 | 70 | 880 |",),
        )

    def test_generated_changes_excluded(self):
        self.check_diff_size(
            "2000\t0\tpkg/foo/bar.pb.go\n50\t5\tclient.go\n"
            "5\t1\tregion_easyjson.go\n5\t1\tdocs/swagger/spec.json\n5\t1\tgo.sum\n"
            "5\t1\tclient/go.sum\n500\t1\tvendor/dep_test.go\n",
            contains=(
                "| Generated | 6 | 2520 | 5 | 2515 |",
                "| Total (non-generated) | 1 | 50 | 5 | 45 |",
            ),
        )

    def test_net_deletion_test_consolidation(self):
        self.check_diff_size(
            "418\t2661\tclient.go\n3514\t8529\tclient_test.go\n",
            contains=("| Total (non-generated) | 2 | 3932 | 11190 | -7258 |",),
        )
