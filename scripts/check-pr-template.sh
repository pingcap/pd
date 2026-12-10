#!/bin/sh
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

exec python3 -B - "$@" <<'PYTHON'
import argparse
from pathlib import Path
import re
import sys


def validate(title, body):
    problems = []
    scope = r"\.?[a-z0-9_/-][a-z0-9_./-]*"
    if len(title) > 70 or not re.fullmatch(rf"(?:\*|{scope}(?:, {scope})*): .+", title):
        problems.append("title must use the PD package prefix and be at most 70 characters")

    fences = {}

    def remove_markup(match):
        if match["fence"] is not None:
            fences.setdefault(match["tag"].strip(), []).append(match["content"])
            return "\n"
        return ""

    markup = (r"<!--.*?-->|^ {0,3}(?P<fence>`{3,}|~{3,})(?P<tag>[^\n]*)\n"
              r"(?P<content>.*?)^ {0,3}(?P=fence)[ \t]*$")
    prose = re.sub(markup, remove_markup, body, flags=re.MULTILINE | re.DOTALL)
    issue = r"Issue Number:[ \t]*(?:close|closes|ref)[ \t]+#[0-9]+"
    issue += r"(?:[ \t]*,[ \t]*(?:close|closes|ref)[ \t]+#[0-9]+)*[ \t]*"
    if not any(re.fullmatch(issue, line, re.IGNORECASE) for line in prose.splitlines()):
        problems.append("body must link issues on an Issue Number: line")

    commit_messages = fences.get("commit-message", [])
    if not commit_messages or any(not re.sub(r"<!--.*?-->", "", block, flags=re.DOTALL).strip()
                                  for block in commit_messages):
        problems.append("body must include a non-empty commit-message block")
    if any(re.search(r"Signed-off-by:", block, re.IGNORECASE) for block in commit_messages):
        problems.append("commit-message blocks must exclude Signed-off-by:")

    checklist = re.search(r"^###[ \t]+Check List[ \t]*$\n(.*?)(?=^#{1,3}[ \t]|\Z)",
                          prose, re.MULTILINE | re.DOTALL)
    tests = None
    if checklist:
        tests = re.search(r"^Tests[ \t]*$\n(.*?)(?=^[ \t]*[^\s-]|\Z)",
                          checklist[1], re.MULTILINE | re.DOTALL)
    test_bullet = (r"^[ \t]*-[ \t]+(?:\[[xX ]\][ \t]+)?"
                   r"(?:Unit tests?|Integration test|Manual test|No code)"
                   r"(?:[ \t]+\(.+\))?(?::[ \t]+\S.*)?[ \t]*$")
    if tests is None or not re.search(test_bullet, tests[1], re.MULTILINE):
        problems.append("Check List / Tests must include a valid test bullet")

    if not any(block.strip() for block in fences.get("release-note", [])):
        problems.append("body must include a non-empty release-note block")
    return problems


parser = argparse.ArgumentParser(description="Validate a TiKV PD pull request title and body.")
parser.add_argument("--title", required=True)
parser.add_argument("--body-file", type=Path, required=True)
args = parser.parse_args()
try:
    body = args.body_file.read_text(encoding="utf-8")
except (OSError, UnicodeError) as error:
    parser.error(str(error))

problems = validate(args.title, body)
for problem in problems:
    print(f"ERROR: {problem}", file=sys.stderr)
sys.exit(bool(problems))
PYTHON
