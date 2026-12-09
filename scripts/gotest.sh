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

set -euo pipefail

ROOT_PATH=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)

# Keep the lock through the child shell's EXIT trap, including failpoint cleanup.
if [[ ${PD_GOTEST_LOCKED:-} != "$ROOT_PATH" ]]; then
    exec python3 -B - "$ROOT_PATH" "${BASH_SOURCE[0]}" "$@" 3<&0 <<'PYTHON'
import fcntl
import hashlib
import os
import signal
import subprocess
import sys

root, script = sys.argv[1:3]
child = None
starting = False
pending_signal = None


def forward_signal(signum, _frame):
    global pending_signal
    if child is None:
        if not starting:
            sys.exit(128 + signum)
        pending_signal = signum
    elif child.returncode is None:
        # Avoid reentering Popen's wait path from a signal handler.
        try:
            os.killpg(child.pid, signum)
        except ProcessLookupError:
            pass


for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
    signal.signal(signum, forward_signal)

try:
    lock = open(os.path.join(root, ".git", "pd-failpoint.lock"), "ab")
except OSError:
    # A linked worktree has a .git file in place of the directory.
    st = os.stat(root)
    lock_key = "{}:{}".format(st.st_dev, st.st_ino)
    lock_id = hashlib.sha256(lock_key.encode("ascii")).hexdigest()[:16]
    lock = open("/tmp/pd-failpoint-{}.lock".format(lock_id), "ab")

with lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    env = dict(os.environ, PD_GOTEST_LOCKED=root)
    starting = True
    # Isolate the shell from terminal signals so it can manage its own cleanup.
    child = subprocess.Popen(
        ["bash", "--", script] + sys.argv[3:], stdin=3, env=env, start_new_session=True,
    )
    os.close(3)
    if pending_signal is not None:
        forward_signal(pending_signal, None)
    status = child.wait()
sys.exit(status if status >= 0 else 128 - status)
PYTHON
fi
unset PD_GOTEST_LOCKED
export PATH="$ROOT_PATH/.tools/bin:$PATH"

tmp_dir=$(mktemp -d "${TMPDIR:-/tmp}/pd-gotest.XXXXXXXXXX")
failpoint_dirs=()
test_pid=
restore_failpoints=false
defer_signals=false
interrupted=0

check_residue() {
    local residue
    residue=$(find "$@" \( -type d \( -name .git -o -name .tools -o -name bin -o -name '.dashboard*' \) \) -prune \
        -o \( -name '*__failpoint_stash__*' -o -name '*__failpoint_binding__*' \) -print) || return 1
    if [[ -n $residue ]]; then
        printf 'ERROR: failpoint residue at %s\n' "$residue" >&2
        return 1
    fi
}

run_failpoint_ctl() (
    # Let the rewriter finish every rename before handling an interrupt.
    trap '' INT TERM HUP
    exec failpoint-ctl "$@" "${failpoint_dirs[@]}"
)

cleanup() {
    local status=$?
    defer_signals=true
    if [[ -n $test_pid ]]; then
        kill -TERM -- "-$test_pid" 2>/dev/null || true
        while kill -0 "$test_pid" 2>/dev/null; do
            wait "$test_pid" || true
        done
    fi
    if $restore_failpoints; then
        if ! run_failpoint_ctl disable && [[ $status -eq 0 ]]; then
            status=1
        fi
        if ! check_residue "${failpoint_dirs[@]}"; then
            status=1
        fi
    fi
    rm -rf -- "$tmp_dir"
    if [[ $status -eq 0 && $interrupted -ne 0 ]]; then
        status=$interrupted
    fi
    exit "$status"
}
handle_signal() {
    interrupted=$1
    if ! $defer_signals; then
        exit "$1"
    fi
}
trap cleanup EXIT
trap 'handle_signal 130' INT
trap 'handle_signal 143' TERM
trap 'handle_signal 129' HUP

# Git includes local Go edits and new files while skipping ignored caches.
git -C "$ROOT_PATH" grep --untracked -lz -F \
    -e '"github.com/pingcap/failpoint"' -e '`github.com/pingcap/failpoint`' -- '*.go' \
    > "$tmp_dir/files" || [[ $? -eq 1 ]]
python3 -B - "$ROOT_PATH" "$tmp_dir/files" > "$tmp_dir/dirs" <<'PYTHON'
import os
import sys

root = os.fsencode(sys.argv[1])
with open(sys.argv[2], "rb") as files:
    dirs = {os.path.dirname(path) or b"." for path in files.read().split(b"\0") if path}
for directory in sorted(dirs):
    sys.stdout.buffer.write(os.path.join(root, directory) + b"\0")
PYTHON
while IFS= read -r -d '' dir; do
    failpoint_dirs+=("$dir")
done < "$tmp_dir/dirs"

if [[ -n ${failpoint_dirs[0]:-} ]]; then
    if ! command -v failpoint-ctl > /dev/null; then
        echo "ERROR: failpoint-ctl is required. Run make install-test-tools." >&2
        exit 1
    fi
    check_residue "$ROOT_PATH"
    defer_signals=true
    restore_failpoints=true
    enable_status=0
    run_failpoint_ctl enable || enable_status=$?
    defer_signals=false
    if [[ $interrupted -ne 0 ]]; then
        exit "$interrupted"
    fi
    if [[ $enable_status -ne 0 ]]; then
        exit "$enable_status"
    fi
    export PD_FAILPOINTS_ENABLED=1
fi

# Put the test pipeline in its own process group so a signal sent to this
# wrapper stops the pipeline before the EXIT trap restores source files.
set -m
defer_signals=true
(
    set +e
    go test "$@" 2>&1 | tee "$tmp_dir/output"
    statuses=("${PIPESTATUS[@]}")
    if [[ ${statuses[0]} -ne 0 ]]; then
        exit "${statuses[0]}"
    fi
    exit "${statuses[1]}"
) &
test_pid=$!
defer_signals=false
if [[ $interrupted -ne 0 ]]; then
    exit "$interrupted"
fi
status=0
wait "$test_pid" || status=$?
test_pid=

check_run_filter() {
    python3 -B - "$tmp_dir/output" "$@" <<'PYTHON'
import json
import os
from pathlib import Path
import re
import subprocess
import sys


def test_flags(args, goflags):
    # Match cmd/internal/quoted.Split: quotes group a whole flag and preserve
    # backslashes. GOFLAGS entries take values with '='.
    defaults = re.finditer(r"""(?:"([^"]*)"|'([^']*)'|([^'" \t\r\n][^ \t\r\n]*))""",
                           goflags)
    flags = {}
    takes_value = set("""
        run list bench fuzz skip count timeout tags p parallel o exec vet shuffle cpu
        gcflags ldflags asmflags gccgoflags buildmode compiler mod modfile overlay
        pkgdir toolexec covermode coverpkg coverprofile cpuprofile memprofile
        memprofilerate blockprofile blockprofilerate mutexprofile mutexprofilefraction
        trace outputdir benchtime fuzztime fuzzminimizetime C installsuffix pgo
        debug-actiongraph debug-runtime-trace debug-trace
    """.split())
    args = iter([match[match.lastindex] for match in defaults] + args)
    for arg in args:
        if arg in ("-args", "--args", "--"):
            break
        if not arg.startswith("-"):
            continue
        flag, equals, value = arg.lstrip("-").partition("=")
        if flag.startswith("test."):
            flag = flag[len("test."):]
        if not equals:
            value = next(args, "") if flag in takes_value else "true"
        flags[flag] = value
    return flags


def split_regexp(pattern):
    # Port testing.splitRegexp, including its top-level alternation order.
    alternatives = []
    segments = []
    start = brackets = parens = 0
    chars = iter(enumerate(pattern))
    for index, char in chars:
        if char == "\\":
            next(chars, None)
        elif char == "[":
            brackets += 1
        elif char == "]":
            brackets = max(0, brackets - 1)
        elif brackets == 0:
            if char == "(":
                parens += 1
            elif char == ")":
                parens -= 1
            elif parens == 0 and char in "/|":
                segments.append(pattern[start:index])
                start = index + 1
                if char == "|":
                    alternatives.append(segments)
                    segments = []
    return alternatives + [segments + [pattern[start:]]]


def test_names(output, json_mode):
    for line in output:
        if json_mode:
            if not line.startswith("{"):
                continue
            try:
                event = json.loads(line)
            except ValueError:
                continue
            name = event.get("Test", "") if event.get("Action") == "run" else ""
        else:
            match = re.match(r"\x16?=== RUN\s+(\S+)", line)
            name = match[1] if match else ""
        if name.startswith(("Test", "Example", "Fuzz")):
            yield name


def go_segment_matches(patterns, parts, workdir):
    # Python re and Go regexp differ on syntax such as Unicode classes.
    # Use Go's regexp engine for patterns outside the shared subset.
    helper = workdir / "match.go"
    helper.write_text(r'''
package main

import (
	"encoding/json"
	"os"
	"regexp"
	"strconv"
	"strings"
	"unicode"
)

func main() {
	var input struct {
		Patterns []string
		Parts    []string
	}
	if err := json.NewDecoder(os.Stdin).Decode(&input); err != nil {
		panic(err)
	}

	matches := make(map[string][]string, len(input.Patterns))
	for _, segment := range input.Patterns {
		var pattern strings.Builder
		for _, char := range segment {
			switch {
			case unicode.IsSpace(char):
				pattern.WriteByte('_')
			case !strconv.IsPrint(char):
				quoted := strconv.QuoteRune(char)
				pattern.WriteString(quoted[1 : len(quoted)-1])
			default:
				pattern.WriteRune(char)
			}
		}
		compiled := regexp.MustCompile(pattern.String())
		var matching []string
		for _, part := range input.Parts {
			if compiled.MatchString(part) {
				matching = append(matching, part)
			}
		}
		matches[segment] = matching
	}
	if err := json.NewEncoder(os.Stdout).Encode(matches); err != nil {
		panic(err)
	}
}
'''.lstrip(), encoding="utf-8")
    try:
        # Override any target configured in the environment or GOENV.
        host_os, host_arch = subprocess.check_output(
            ["go", "env", "GOHOSTOS", "GOHOSTARCH"], universal_newlines=True,
        ).splitlines()
        # A nonempty whitespace value overrides persisted GOFLAGS without adding flags.
        result = subprocess.run(
            ["go", "run", helper], cwd=workdir, check=True, stdout=subprocess.PIPE,
            universal_newlines=True,
            input=json.dumps({"Patterns": list(patterns), "Parts": list(parts)}),
            env={**os.environ, "GOOS": host_os, "GOARCH": host_arch,
                 "GOFLAGS": " ", "GO111MODULE": "off", "GOWORK": "off"},
        )
        return {pattern: set(parts or ()) for pattern, parts in json.loads(result.stdout).items()}
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"ERROR: Go regexp helper failed: {error}", file=sys.stderr)
        sys.exit(2)


def matches_run(chains, names, workdir):
    simple = re.compile(r"[A-Za-z0-9_ .^$-]*[*+?]?[A-Za-z0-9_ .^$-]*")
    native_patterns = {segment for chain in chains for segment in chain
                       if not simple.fullmatch(segment)}
    native_matches = {}
    if native_patterns:
        names = list(names)
        if not names:
            return False
        parts = {part for name in names for part in name.split("/")}
        native_matches = go_segment_matches(native_patterns, parts, workdir)

    def matches(segment, part):
        if segment in native_matches:
            return part in native_matches[segment]
        return re.search(segment.replace(" ", "_"), part) is not None

    for name in names:
        parts = name.split("/")
        for chain in chains:
            if all(matches(segment, part) for segment, part in zip(chain, parts)):
                # Go's first matching alternative may be a partial match.
                if len(parts) >= len(chain):
                    return True
                break
    return False


try:
    result = subprocess.run(
        ["go", "env", "-json", "GOFLAGS"], check=True, stdout=subprocess.PIPE,
        universal_newlines=True,
    )
    goflags = json.loads(result.stdout)["GOFLAGS"]
except (OSError, subprocess.CalledProcessError, ValueError, KeyError) as error:
    print(f"ERROR: unable to read GOFLAGS: {error}", file=sys.stderr)
    sys.exit(2)
flags = test_flags(sys.argv[2:], goflags)
true_values = {"1", "t", "T", "true", "True", "TRUE"}
if ("run" not in flags or flags.get("c") in true_values
        or any(flags.get(flag) for flag in ("list", "bench", "fuzz"))):
    sys.exit(0)

json_mode = flags.get("json") in true_values
verbose = flags.get("v") in true_values | {"test2json"}
output_path = Path(sys.argv[1])
with output_path.open(encoding="utf-8", errors="replace") as output:
    if json_mode or verbose:
        ran = matches_run(split_regexp(flags["run"]), test_names(output, json_mode),
                          output_path.parent)
    else:
        ran = False
        for line in output:
            line = line.rstrip("\n")
            if line == "testing: warning: no tests to run":
                break
            if re.match(r"^ok\s+", line) and not line.endswith("[no tests to run]"):
                ran = True
                break
sys.exit(not ran)
PYTHON
}

if [[ $status -eq 0 ]]; then
    check_run_filter "$@" || status=$?
    if [[ $status -eq 1 ]]; then
        echo "ERROR: -run pattern matched 0 tests (preventing fake-green pass)" >&2
    fi
fi
exit "$status"
