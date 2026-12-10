#!/usr/bin/env bash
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

exec python3 - "$@" <<'PYTHON'
import argparse
from pathlib import Path
import re
import subprocess
import sys


def category(path):
    if (path.startswith(("docs/swagger/", "vendor/"))
            or path.endswith((".pb.go", "_easyjson.go", "/go.sum")) or path == "go.sum"):
        return "Generated"
    if path.endswith("_test.go"):
        return "Tests"
    if path.endswith(".go"):
        return "Production"
    return "Other"


def numstat_entries(data, from_file):
    records = iter(data.split("\n" if from_file else "\0"))
    for record in records:
        if not record:
            continue
        added, deleted, path = record.split("\t", 2)
        if from_file:
            # Text numstat abbreviates a rename's shared prefix and suffix with braces.
            path = path.strip('"')
            path, substitutions = re.subn(r"\{[^{}]* => ([^{}]*)\}", r"\1", path)
            if not substitutions:
                path = path.rsplit(" => ", 1)[-1]
            path = re.sub(r"/{2,}", "/", path)
        elif not path:
            # NUL-delimited renames and copies carry a source and destination record.
            next(records)
            path = next(records)
        if (added, deleted) != ("-", "-"):
            yield int(added), int(deleted), path


parser = argparse.ArgumentParser(description="Summarize a pull request diff and flag potential test-scaffold bloat.",
                                 allow_abbrev=False)
parser.add_argument("--base", default="master", help="base ref (default: master)")
parser.add_argument("--head", default="HEAD", help="head ref (default: HEAD)")
parser.add_argument("--numstat-file", type=Path, help="read text numstat from this file")
parser.add_argument("--line-counts-file", type=Path, help="read tab-separated line counts and paths from this file")
args = parser.parse_args()
base_ref = args.base or "master"
head_ref = args.head or "HEAD"

line_counts = {}
if args.line_counts_file is not None:
    try:
        with args.line_counts_file.open(encoding="utf-8") as counts_file:
            for line_number, line in enumerate(counts_file, 1):
                count, _, path = line.rstrip("\n").partition("\t")
                if not re.fullmatch(r"[0-9]+", count) or not path or "\0" in path:
                    raise ValueError(f"line {line_number}: expected a line count and a tab-separated path")
                line_counts[path] = int(count)
    except (OSError, ValueError) as error:
        parser.error(f"invalid line counts file {args.line_counts_file}: {error}")

if args.numstat_file is not None:
    try:
        data = args.numstat_file.read_text(encoding="utf-8", errors="backslashreplace")
    except OSError as error:
        parser.error(str(error))
else:
    diff = subprocess.run(["git", "diff", "--no-relative", "--numstat", "-z", "--end-of-options",
                           f"{base_ref}...{head_ref}", "--"], stdout=subprocess.PIPE)
    if diff.returncode:
        sys.exit(diff.returncode)
    data = diff.stdout.decode("utf-8", errors="backslashreplace")

summary = {name: [0, 0, 0] for name in ("Production", "Tests", "Other", "Generated")}
large_tests = []
oversized_tests = []
try:
    for added, deleted, path in numstat_entries(data, args.numstat_file is not None):
        name = category(path)
        counts = summary[name]
        counts[0] += 1
        counts[1] += added
        counts[2] += deleted
        net = added - deleted
        if name != "Tests" or net <= 100:
            continue
        if added > 400 and net > 200:
            large_tests.append((path, added, deleted))
            continue
        total_lines = line_counts.get(path, 0)
        if args.line_counts_file is None and args.numstat_file is None:
            blob = subprocess.run(["git", "show", "--end-of-options", f"{head_ref}:{path}"],
                                  stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
            if blob.returncode == 0:
                content = blob.stdout
                total_lines = content.count(b"\n") + (1 if content and not content.endswith(b"\n") else 0)
        if total_lines > 1500:
            oversized_tests.append((path, added, deleted, total_lines))
except ValueError as error:
    parser.error(f"invalid numstat: {error}")

total = [sum(counts) for counts in zip(summary["Production"], summary["Tests"], summary["Other"])]
print("| Category | Files | Added | Deleted | Net |")
print("| --- | ---: | ---: | ---: | ---: |")
for name, (files, added, deleted) in [*summary.items(), ("Total (non-generated)", total)]:
    if name != "Generated" or files:
        print(f"| {name} | {files} | {added} | {deleted} | {added - deleted} |")

if large_tests:
    print("\nWARNING: Large test files. Check for duplicated mock/cluster setup or per-case boilerplate "
          "that can be consolidated into existing suites, shared helpers, or table-driven tests.\n")
    for path, added, deleted in large_tests:
        print(f"- {path!r} (+{added}/-{deleted})")

if oversized_tests:
    print("\nWARNING: Growing oversized test files. Reuse existing helpers or table-driven suites instead of "
          "appending more boilerplate to already-large test files.\n")
    for path, added, deleted, total_lines in oversized_tests:
        print(f"- {path!r} (+{added}/-{deleted}, {total_lines} lines)")

_, test_added, test_deleted = summary["Tests"]
go_added = summary["Production"][1] + test_added
if test_added > 500 and test_added - test_deleted > 200 and go_added > 0 and test_added * 100 > go_added * 70:
    percentage = f"{test_added * 100 / go_added:.2f}".rstrip("0").rstrip(".")
    print(f"\nWARNING: High test-to-code ratio ({percentage}% of added Go lines, {test_added}/{go_added}). "
          "Check for overlapping test scenarios or repeated test setup boilerplate.")
PYTHON
