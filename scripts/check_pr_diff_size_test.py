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

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_pr_diff_size


SCRIPT = Path(__file__).resolve().with_name("check_pr_diff_size.py")


class NumstatTest(unittest.TestCase):
    def test_preserves_paths_and_uses_rename_destination(self):
        data = b"3\t1\tdir/name\twith\n\xff.go\0" b"150\t0\t\0dir/sub/file_test.go\0dir/file_test.go\0"
        self.assertEqual(
            list(check_pr_diff_size.parse_numstat(data)),
            [(3, 1, b"dir/name\twith\n\xff.go"), (150, 0, b"dir/file_test.go")],
        )

    def test_skips_binary_entries_and_consumes_binary_rename_paths(self):
        data = b"-\t-\timage.png\0-\t-\t\0old.png\0new.png\0" b"2\t1\tdoc.md\0"
        self.assertEqual(list(check_pr_diff_size.parse_numstat(data)), [(2, 1, b"doc.md")])

    def test_empty_numstat(self):
        self.assertEqual(list(check_pr_diff_size.parse_numstat(b"")), [])

    def test_malformed_numstat(self):
        for data in (
            b"1\tfile.go\0",
            b"1\t-\tfile.go\0",
            b"-1\t0\tfile.go\0",
            b"1\t0\tfile.go",
            b"1\t0\t\0",
            b"1\t0\t\0old.go\0",
            b"1\t0\t\0old.go\0new.go",
            b"1\t0\t\0old.go\0\0",
            b"1\t0\t\0\0new.go\0",
        ):
            with self.subTest(data=data):
                with self.assertRaisesRegex(ValueError, "^invalid numstat record$"):
                    list(check_pr_diff_size.parse_numstat(data))


class PRDiffSizePreflightTest(unittest.TestCase):
    def check_diff_size(self, numstat, line_counts=None, warnings=0, contains=()):
        counts = line_counts or {}
        summary = check_pr_diff_size.analyze(
            check_pr_diff_size.parse_numstat(numstat), lambda path: counts.get(path, 0)
        )
        self.assertEqual(summary.count("WARNING:"), warnings, summary)
        for expected in contains:
            self.assertIn(expected, summary)

    def test_small_balanced_pr(self):
        self.check_diff_size(
            b"120\t20\tclient.go\0" b"180\t10\tclient_test.go\0" b"3\t1\tREADME.md\0" b"-\t-\timage.png\0",
            contains=(
                "| Production | 1 | 120 | 20 | 100 |",
                "| Tests | 1 | 180 | 10 | 170 |",
                "| Other | 1 | 3 | 1 | 2 |",
                "| Total (non-generated) | 3 | 303 | 31 | 272 |",
            ),
        )

    def test_single_large_test_file(self):
        self.check_diff_size(
            b"450\t10\tclient_test.go\0",
            warnings=1,
            contains=(
                "WARNING: Large test files. Check for duplicated mock/cluster setup or per-case boilerplate "
                "that can be consolidated into existing suites, shared helpers, or table-driven tests.",
                "- 'client_test.go' (+450/-10)",
            ),
        )

    def test_growing_oversized_test_file(self):
        self.check_diff_size(
            b"250\t10\tcluster_test.go\0",
            line_counts={b"cluster_test.go": 1820},
            warnings=1,
            contains=("WARNING: Growing oversized test files", "cluster_test.go", "+250/-10, 1820 lines"),
        )

    def test_growing_oversized_test_file_moved_to_parent_directory(self):
        self.check_diff_size(
            b"150\t0\t\0dir/sub/file_test.go\0dir/file_test.go\0",
            line_counts={b"dir/file_test.go": 1750},
            warnings=1,
            contains=("WARNING: Growing oversized test files", "- 'dir/file_test.go' (+150/-0, 1750 lines)"),
        )

    def test_net_deletion_on_oversized_test_file_does_not_warn(self):
        self.check_diff_size(
            b"250\t400\tcluster_test.go\0",
            line_counts={b"cluster_test.go": 1820},
        )

    def test_small_touch_on_oversized_test_file_does_not_warn(self):
        self.check_diff_size(
            b"80\t10\tcluster_test.go\0",
            line_counts={b"cluster_test.go": 1820},
        )

    def test_high_test_ratio(self):
        self.check_diff_size(
            b"150\t10\tclient.go\0" b"600\t20\tclient_test.go\0",
            warnings=2,
            contains=(
                "WARNING: Large test files.",
                "WARNING: High test-to-code ratio (80% of added Go lines, 600/750). "
                "Check for overlapping test scenarios or repeated test setup boilerplate.",
            ),
        )

    def test_exact_70_percent_ratio_does_not_warn(self):
        self.check_diff_size(b"300\t0\tclient.go\0" b"350\t0\ta_test.go\0" b"350\t0\tb_test.go\0")

    def test_ratio_only_warning_above_70_percent(self):
        self.check_diff_size(
            b"299\t0\tclient.go\0" b"350\t0\ta_test.go\0" b"351\t0\tb_test.go\0",
            warnings=1,
            contains=("WARNING: High test-to-code ratio (70.1%",),
        )

    def test_large_production_pr_without_test_bloat(self):
        self.check_diff_size(
            b"600\t50\tclient.go\0" b"350\t20\tclient_test.go\0",
            contains=("| Total (non-generated) | 2 | 950 | 70 | 880 |",),
        )

    def test_generated_changes_excluded(self):
        self.check_diff_size(
            b"2000\t0\tpkg/foo/bar.pb.go\0" b"50\t5\tclient.go\0"
            b"5\t1\tregion_easyjson.go\0" b"5\t1\tdocs/swagger/spec.json\0" b"5\t1\tgo.sum\0"
            b"5\t1\tclient/go.sum\0" b"500\t1\tvendor/dep_test.go\0",
            contains=(
                "| Generated | 6 | 2520 | 5 | 2515 |",
                "| Total (non-generated) | 1 | 50 | 5 | 45 |",
            ),
        )

    def test_net_deletion_test_consolidation(self):
        self.check_diff_size(
            b"418\t2661\tclient.go\0" b"3514\t8529\tclient_test.go\0",
            contains=("| Total (non-generated) | 2 | 3932 | 11190 | -7258 |",),
        )

    def test_multi_file_net_deletion_consolidation_suppresses_per_file_warnings(self):
        lookups = []
        summary = check_pr_diff_size.analyze(
            check_pr_diff_size.parse_numstat(
                b"0\t500\ta_test.go\0"
                b"0\t500\tb_test.go\0"
                b"600\t0\tconsolidated_test.go\0"
                b"200\t0\toversized_dest_test.go\0"
            ),
            lambda path: lookups.append(path) or 2000,
        )
        self.assertEqual(lookups, [])
        self.assertEqual(summary.count("WARNING:"), 0, summary)
        self.assertIn("| Tests | 4 | 800 | 1000 | -200 |", summary)

    def test_oversized_check_only_looks_up_candidates(self):
        entries = [
            (500, 0, b"client.go"),
            (401, 200, b"large_test.go"),
            (101, 1, b"small_change_test.go"),
            (400, 0, b"added_limit_test.go"),
            (401, 201, b"net_limit_test.go"),
        ]
        lookups = []

        def line_counter(path):
            lookups.append(path)
            return 1500

        summary = check_pr_diff_size.analyze(entries, line_counter)
        self.assertEqual(lookups, [b"added_limit_test.go", b"net_limit_test.go"])
        self.assertIn("WARNING: Large test files.", summary)
        self.assertNotIn("WARNING: Growing oversized test files", summary)


class PRDiffSizeGitTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.repo = Path(tmp.name)
        self.git("init", "--quiet")
        self.git("symbolic-ref", "HEAD", "refs/heads/master")
        self.git("config", "user.name", "Diff Size Test")
        self.git("config", "user.email", "diff-size@example.com")
        self.git("config", "commit.gpgSign", "false")
        self.git("config", "core.quotePath", "true")
        self.git("config", "diff.renames", "true")

    def git(self, *args, check=True):
        return subprocess.run(
            ["git", *args],
            cwd=str(self.repo),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=check,
        )

    def test_growing_oversized_renamed_test_file(self):
        old_path = self.repo / "dir/sub/file_test.go"
        old_path.parent.mkdir(parents=True)
        old_path.write_bytes(b"original test line\n" * 1600)
        self.git("add", ".")
        self.git("commit", "--quiet", "-m", "Add original test")

        for destination in (b"dir/caf\xc3\xa9 suite_test.go", b"dir/raw\xff suite_test.go"):
            with self.subTest(destination=destination):
                self.git("checkout", "--quiet", "--detach", "master")
                new_path = self.repo / os.fsdecode(destination)
                old_path.rename(new_path)
                with new_path.open("ab") as test_file:
                    test_file.write(b"new test line\n" * 149 + b"last test line")
                self.git("add", "-A")
                self.git("commit", "--quiet", "-m", "Move and extend test")

                result = subprocess.run(
                    [str(SCRIPT)],
                    cwd=str(self.repo),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                )
                report = result.stdout.decode("utf-8")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("WARNING: Growing oversized test files.", report)
                display_path = destination.decode("utf-8", errors="backslashreplace")
                self.assertIn(f"- {display_path!r} (+150/-0, 1750 lines)", report)

    def test_invalid_base_propagates_git_exit_code(self):
        self.git("commit", "--quiet", "--allow-empty", "-m", "Initial commit")
        diff = self.git(
            "diff", "--no-relative", "--numstat", "-z", "--end-of-options", "nonexistent-ref...HEAD", "--",
            check=False,
        )
        result = subprocess.run(
            [str(SCRIPT), "--base", "nonexistent-ref"],
            cwd=str(self.repo),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self.assertNotEqual(diff.returncode, 0)
        self.assertEqual(result.returncode, diff.returncode)
        self.assertEqual(result.stderr, diff.stderr)
