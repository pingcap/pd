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

exec python3 -B - "$0" "$@" 3<&0 <<'PYTHON'
import fcntl
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import tempfile


ENABLED = {"1", "t", "T", "true", "True", "TRUE"}


def failpoint_dirs(root):
    if not os.path.exists(os.path.join(root, ".git")):
        return []
    result = subprocess.run(
        ["git", "-C", root, "grep", "--untracked", "-lz", "-F",
         "-e", '"github.com/pingcap/failpoint"', "-e", '`github.com/pingcap/failpoint`', "--", "*.go"],
        stdout=subprocess.PIPE,
    )
    if result.returncode > 1:
        result.check_returncode()
    return sorted({os.path.join(root, os.path.dirname(os.fsdecode(path)))
                   for path in result.stdout.split(b"\0") if path})


def check_residue(root):
    for directory, dirs, files in os.walk(root):
        dirs[:] = [name for name in dirs if name not in (".git", ".tools", "bin", "vendor")
                   and not name.startswith(".dashboard")]
        for name in dirs + files:
            if "__failpoint_stash__" in name or "__failpoint_binding__" in name:
                sys.exit("ERROR: failpoint residue at " + os.path.join(directory, name))


def test_flags(args):
    output = subprocess.check_output(["go", "env", "-json", "GOFLAGS"]).decode("utf-8")
    defaults = json.loads(output)["GOFLAGS"]
    # GOFLAGS quotes group whole arguments. Value flags on the command line can also
    # consume the next argument, even if it starts with a dash.
    tokens = re.findall(r'''(?:"([^"]*)"|'([^']*)'|([^ \t\r\n]+))''', defaults)
    flags = {}
    value_flags = set("""
        run list bench fuzz skip count timeout tags p parallel o exec vet shuffle cpu
        gcflags ldflags asmflags gccgoflags buildmode compiler mod modfile overlay
        pkgdir toolexec covermode coverpkg coverprofile cpuprofile memprofile
        memprofilerate blockprofile blockprofilerate mutexprofile mutexprofilefraction
        trace outputdir benchtime fuzztime fuzzminimizetime C installsuffix pgo
    """.split())
    for defaults_only, arguments in ((True, [a or b or c for a, b, c in tokens]), (False, args)):
        arguments = iter(arguments)
        binary_args = False
        verbose_output = False
        for arg in arguments:
            if arg == "--":
                break
            if not binary_args and arg in ("-args", "--args"):
                if defaults_only:
                    break
                binary_args = True
                # The test binary cannot enable verbose output in the go command.
                verbose_output = flags.get("v") in ENABLED | {"test2json"} or flags.get("json") in ENABLED
                continue
            if arg.startswith("-"):
                name, equals, value = arg.lstrip("-").partition("=")
                name = name[5:] if name.startswith("test.") else name
                if binary_args and (not arg.startswith(("-test.", "--test."))
                                    or name not in ("v", "run", "list", "bench", "fuzz")):
                    continue
                if binary_args and name == "v" and not verbose_output:
                    continue
                if not equals:
                    value = next(arguments, "") if name in value_flags and not defaults_only else "true"
                flags[name] = value
    return flags


def run_depth(pattern):
    # Match the separators in Go's testing.splitRegexp.
    cs = cp = 0
    branches = [0]
    chars = iter(pattern)
    for char in chars:
        if char == "\\":
            next(chars, None)
        elif char == "[":
            cs += 1
        elif char == "]":
            cs = max(0, cs - 1)
        elif cs == 0:
            if char == "(":
                cp += 1
            elif char == ")":
                cp -= 1
            elif cp == 0 and char == "/":
                branches[-1] += 1
            elif cp == 0 and char == "|":
                branches.append(0)
    return min(branches)


def matched_tests(output, flags):
    if "run" not in flags or flags.get("c") in ENABLED or any(flags.get(f) for f in ("list", "bench", "fuzz")):
        return True
    # Parent tests run to discover subtests. Count events that reach at least
    # the shallowest branch of the pattern.
    depth = run_depth(flags["run"])
    if flags.get("json") in ENABLED:
        event = re.compile(rb'^\{.*"Action"\s*:\s*"run".*"Test"\s*:\s*"((?:\\.|[^"\\])+)"')
    elif flags.get("v") in ENABLED | {"test2json"}:
        event = re.compile(rb'^\x16?=== RUN\s+(\S+)')
    else:
        warning = b"testing: warning: no tests to run"
        ran = False
        for line in output:
            if line.rstrip() == warning:
                return False
            if re.match(rb"^ok\s", line) and not line.rstrip().endswith(b"[no tests to run]"):
                ran = True
        return ran
    return any(match[1].count(b"/") >= depth for line in output for match in event.finditer(line))


root = os.path.realpath(os.path.join(os.path.dirname(sys.argv[1]), ".."))
os.environ["PATH"] = os.path.join(root, ".tools", "bin") + os.pathsep + os.environ["PATH"]
lock_path = os.path.join(root, ".git", "pd-failpoint.lock")
if not os.path.isdir(os.path.dirname(lock_path)):
    st = os.stat(root)
    key = hashlib.sha256(f"{st.st_dev}:{st.st_ino}".encode("ascii")).hexdigest()[:16]
    lock_path = f"/tmp/pd-failpoint-{key}.lock"

child = None
interrupted = 0


def forward_signal(signum, _frame):
    global interrupted
    interrupted = interrupted or signum
    if child is not None and child.returncode is None:
        try:
            os.killpg(child.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass


with open(lock_path, "ab") as lock, tempfile.TemporaryFile() as output:
    fcntl.flock(lock, fcntl.LOCK_EX)
    dirs = failpoint_dirs(root)
    check_residue(root)
    for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP, signal.SIGQUIT):
        signal.signal(signum, forward_signal)
    status = 0
    restore = False
    try:
        if dirs and not interrupted:
            try:
                ctl = subprocess.Popen(["failpoint-ctl", "enable"] + dirs, start_new_session=True)
            except FileNotFoundError:
                sys.exit("ERROR: failpoint-ctl is required. Run make install-test-tools.")
            restore = True
            with ctl:
                status = ctl.wait()
        if not status and not interrupted:
            with subprocess.Popen(["go", "test"] + sys.argv[2:], stdin=3, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, start_new_session=True) as child:
                if interrupted:
                    forward_signal(interrupted, None)
                try:
                    for chunk in iter(lambda: child.stdout.read1(65536), b""):
                        output.write(chunk)
                        sys.stdout.buffer.write(chunk)
                        sys.stdout.buffer.flush()
                except BaseException:
                    forward_signal(signal.SIGTERM, None)
                    raise
                status = child.wait()
    finally:
        if restore:
            # A separate session lets the rewriter finish even if the wrapper receives a signal.
            try:
                subprocess.run(["failpoint-ctl", "disable"] + dirs, check=True, start_new_session=True)
            finally:
                check_residue(root)

    if not status and not interrupted:
        output.seek(0)
        if not matched_tests(output, test_flags(sys.argv[2:])):
            print("ERROR: -run pattern matched 0 tests (preventing fake-green pass)", file=sys.stderr)
            status = 1
    if interrupted:
        sys.exit(128 + interrupted)
sys.exit(status if status >= 0 else 128 - status)
PYTHON
