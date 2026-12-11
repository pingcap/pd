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

import argparse
from typing import Callable, Iterable, Iterator, Tuple
import os
import subprocess
import sys

sys.dont_write_bytecode = True


def category(path: str) -> str:
    if (
        path.startswith(("docs/swagger/", "vendor/"))
        or path.endswith((".pb.go", "_easyjson.go", "/go.sum"))
        or path == "go.sum"
    ):
        return "Generated"
    if path.endswith("_test.go"):
        return "Tests"
    if path.endswith(".go"):
        return "Production"
    return "Other"


def parse_numstat(data: bytes) -> Iterator[Tuple[int, int, bytes]]:
    if not data:
        return
    if not data.endswith(b"\0"):
        raise ValueError("invalid numstat record")

    records = iter(data[:-1].split(b"\0"))
    try:
        for record in records:
            added, deleted, path = record.split(b"\t", 2)
            if not path:
                # Renames and copies put the source and destination in separate records.
                old_path = next(records)
                path = next(records)
                if not old_path or not path:
                    raise ValueError
            if (added, deleted) == (b"-", b"-"):
                continue
            if not added.isdigit() or not deleted.isdigit():
                raise ValueError
            yield int(added), int(deleted), path
    except (StopIteration, ValueError) as error:
        raise ValueError("invalid numstat record") from error


def count_blob_lines(data: bytes) -> int:
    return data.count(b"\n") + (1 if data and not data.endswith(b"\n") else 0)


def analyze(
    entries: Iterable[Tuple[int, int, bytes]], line_counter: Callable[[bytes], int]
) -> str:
    summary = {name: [0, 0, 0] for name in ("Production", "Tests", "Other", "Generated")}
    large_tests = []
    oversized_candidates = []
    for added, deleted, path in entries:
        display_path = path.decode("utf-8", errors="backslashreplace")
        name = category(display_path)
        counts = summary[name]
        counts[0] += 1
        counts[1] += added
        counts[2] += deleted
        net = added - deleted
        if name != "Tests" or net <= 100:
            continue
        if added > 400 and net > 200:
            large_tests.append((display_path, added, deleted))
            continue
        oversized_candidates.append((display_path, path, added, deleted))

    oversized_tests = []
    if summary["Tests"][1] <= summary["Tests"][2]:
        large_tests.clear()
    else:
        for display_path, path, added, deleted in oversized_candidates:
            total_lines = line_counter(path)
            if total_lines > 1500:
                oversized_tests.append((display_path, added, deleted, total_lines))
    return render_report(summary, large_tests, oversized_tests)


def render_report(summary, large_tests, oversized_tests) -> str:
    total = [sum(counts) for counts in zip(summary["Production"], summary["Tests"], summary["Other"])]
    lines = ["| Category | Files | Added | Deleted | Net |", "| --- | ---: | ---: | ---: | ---: |"]
    for name, (files, added, deleted) in [*summary.items(), ("Total (non-generated)", total)]:
        if name != "Generated" or files:
            lines.append(f"| {name} | {files} | {added} | {deleted} | {added - deleted} |")

    if large_tests:
        lines.append(
            "\nWARNING: Large test files. Check for duplicated mock/cluster setup or per-case boilerplate "
            "that can be consolidated into existing suites, shared helpers, or table-driven tests.\n"
        )
        for path, added, deleted in large_tests:
            lines.append(f"- {path!r} (+{added}/-{deleted})")

    if oversized_tests:
        lines.append(
            "\nWARNING: Growing oversized test files. Reuse existing helpers or table-driven suites instead of "
            "appending more boilerplate to already-large test files.\n"
        )
        for path, added, deleted, total_lines in oversized_tests:
            lines.append(f"- {path!r} (+{added}/-{deleted}, {total_lines} lines)")

    _, test_added, test_deleted = summary["Tests"]
    go_added = summary["Production"][1] + test_added
    if test_added > 500 and test_added - test_deleted > 200 and go_added > 0 and test_added * 100 > go_added * 70:
        percentage = f"{test_added * 100 / go_added:.2f}".rstrip("0").rstrip(".")
        lines.append(
            f"\nWARNING: High test-to-code ratio ({percentage}% of added Go lines, {test_added}/{go_added}). "
            "Check for overlapping test scenarios or repeated test setup boilerplate."
        )
    return "\n".join(lines)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Summarize a pull request diff and flag potential test-scaffold bloat.",
        allow_abbrev=False,
    )
    parser.add_argument("--base", default="master", help="base ref (default: master)")
    parser.add_argument("--head", default="HEAD", help="head ref (default: HEAD)")
    args = parser.parse_args(argv)
    base_ref = args.base or "master"
    head_ref = args.head or "HEAD"
    head_bytes = os.fsencode(head_ref)

    diff = subprocess.run(
        ["git", "diff", "--no-relative", "--numstat", "-z", "--end-of-options", f"{base_ref}...{head_ref}", "--"],
        stdout=subprocess.PIPE,
    )
    if diff.returncode:
        return diff.returncode

    def line_counter(path: bytes) -> int:
        blob = subprocess.run(
            [b"git", b"show", b"--end-of-options", head_bytes + b":" + path],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        )
        return count_blob_lines(blob.stdout) if blob.returncode == 0 else 0

    try:
        report = analyze(parse_numstat(diff.stdout), line_counter)
    except ValueError as error:
        parser.error(str(error))
    print(report)
    return 0


if __name__ == "__main__":
    sys.exit(main())
