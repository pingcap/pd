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

import hashlib
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest


ROOT = Path(__file__).resolve().parent.parent
FIXTURE_FILES = {
    "module/go.mod": "module example.com/gotest\n\ngo 1.27.3\n",
    "module/matches/a_test.go": """package matches
import "testing"
func TestSample(t *testing.T) {
	t.Run("Inner", func(t *testing.T) {
		t.Run("Leaf", func(t *testing.T) {})
	})
}

func BenchmarkSample(b *testing.B) {
	for b.Loop() {}
}
""",
    "module/other/b_test.go": 'package other\nimport "testing"\nfunc TestOther(t *testing.T) {}\n',
    "module/empty/c.go": "package empty\n",
}


class GotestMakeForwardingTest(unittest.TestCase):
    def test_make_forwarding(self):
        result = subprocess.run(
            ["make", "-n", "gotest", "GOTEST_ARGS=./pkg/errs -run '^TestPRTemplate$' -count=1"],
            cwd=str(ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        output = result.stdout.decode("utf-8", errors="replace")
        self.assertEqual(result.returncode, 0, output)
        self.assertIn("./scripts/gotest.sh ./pkg/errs -run '^TestPRTemplate$' -count=1", output)


class GotestScriptTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.script = (ROOT / "scripts" / "gotest.sh").read_bytes()

    def make_fixture(self, root, git_dir=None):
        # An isolated repository keeps the nested invocation off the caller's lock.
        command = ["git", "init", "-q"]
        if git_dir is not None:
            command.extend(["--separate-git-dir", str(git_dir)])
        result = subprocess.run(
            command + [str(root)],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        self.assertEqual(result.returncode, 0, result.stdout.decode("utf-8", errors="replace"))

        for relative_path, contents in FIXTURE_FILES.items():
            path = root / relative_path
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(contents.encode("utf-8"))

        (root / "scripts").mkdir()
        (root / "scripts" / "gotest.sh").write_bytes(self.script)
        return root / "module"

    def write_tool(self, root, name, script):
        tool = root / ".tools" / "bin" / name
        tool.parent.mkdir(parents=True, exist_ok=True)
        tool.write_text("#!/usr/bin/env bash\n" + script, encoding="utf-8")
        tool.chmod(0o755)

    def test_no_nonportable_commands(self):
        self.assertNotRegex(self.script, rb"\bexec[ \t]+\{")
        self.assertNotRegex(self.script, rb"(?<![.\w-])(?:flock|sha256sum)\b(?=[ \t])")
        self.assertNotRegex(
            self.script,
            rb"\bsort(?:[ \t]+[^ \t\n|]+)*[ \t]+(?:-[A-Za-z]*z[A-Za-z]*|--zero-terminated)\b",
        )

    def test_fallback_lock_without_gnu_tools(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve() / "worktree"
            module = self.make_fixture(root, git_dir=root.parent / "git-dir")
            for name in ("flock", "sha256sum", "sort"):
                self.write_tool(root, name, "exit 127\n")

            bin_dir = root / ".tools" / "bin"
            if sys.platform == "darwin" and os.path.exists("/bin/bash"):
                # Use the system Bash for both the initial run and the lock re-exec.
                (bin_dir / "bash").symlink_to("/bin/bash")

            st = root.stat()
            lock_key = "{}:{}".format(st.st_dev, st.st_ino)
            lock_id = hashlib.sha256(lock_key.encode("ascii")).hexdigest()[:16]
            lock = Path("/tmp/pd-failpoint-{}.lock".format(lock_id))
            env = dict(os.environ, GOMAXPROCS="2", GOENV="off", GOFLAGS="", GOWORK="off")
            env["PATH"] = str(bin_dir) + os.pathsep + env["PATH"]
            try:
                result = subprocess.run(
                    ["bash", "../scripts/gotest.sh", "./matches", "-run", "^TestSample$", "-count=1"],
                    cwd=str(module),
                    env=env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    timeout=30,
                )
                self.assertEqual(result.returncode, 0, result.stdout.decode("utf-8", errors="replace"))
                self.assertTrue(lock.is_file())
            finally:
                if lock.exists():
                    lock.unlink()

    def test_lock_serializes_through_interrupted_cleanup(self):
        for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            with self.subTest(signum=signum), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp).resolve()
                module = self.make_fixture(root)
                directory = root / "imports with\na newline"
                directory.mkdir()
                for name in ("one.go", "two.go"):
                    (directory / name).write_text('package imports\nimport "github.com/pingcap/failpoint"\n')

                self.write_tool(root, "go", """\
if [[ $1 == env ]]; then
    printf '{"GOFLAGS":""}\\n'
fi
""")
                self.write_tool(root, "failpoint-ctl", """\
[[ $# -eq 2 && $2 == "$IMPORT_DIR" ]] || exit 2
case "$FIRST_RUN:$1" in
    1:disable)
        touch "$WORKTREE/restoring"
        until [[ -f "$WORKTREE/release" ]]; do sleep 0.02; done
        touch "$WORKTREE/restored"
        ;;
    0:enable)
        [[ -f "$WORKTREE/restored" ]] || exit 3
        ;;
esac
""")

                command = ["bash", "../scripts/gotest.sh", "./empty"]
                env = dict(os.environ, GOWORK="off", IMPORT_DIR=str(directory), WORKTREE=str(root))
                first = subprocess.Popen(command, cwd=str(module), env=dict(env, FIRST_RUN="1"))
                second = None
                try:
                    deadline = time.monotonic() + 10
                    while not (root / "restoring").exists():
                        self.assertIsNone(first.poll())
                        self.assertLess(time.monotonic(), deadline, "failpoint cleanup did not start")
                        time.sleep(0.01)

                    first.send_signal(signum)
                    second = subprocess.Popen(command, cwd=str(module), env=dict(env, FIRST_RUN="0"))
                    with self.assertRaises(subprocess.TimeoutExpired):
                        second.wait(timeout=0.2)
                    self.assertIsNone(first.poll())

                    (root / "release").touch()
                    self.assertEqual(first.wait(timeout=10), 128 + signum)
                    self.assertEqual(second.wait(timeout=10), 0)
                    self.assertTrue((root / ".git" / "pd-failpoint.lock").is_file())
                finally:
                    (root / "release").touch()
                    for process in (first, second):
                        if process is not None:
                            try:
                                process.wait(timeout=10)
                            except subprocess.TimeoutExpired:
                                process.kill()
                                process.wait()

    def check_run_filter(self, args, goflags="", persist_goflags=False, no_tests=False, package_dir=None):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            module = self.make_fixture(root)
            env = os.environ.copy()
            env.update(GOMAXPROCS="2", GOENV="off", GOFLAGS=goflags, GOWORK="off")
            if persist_goflags:
                del env["GOFLAGS"]
                env["GOENV"] = str(root / "go.env")
                setup = subprocess.run(
                    ["go", "env", "-w", "GOFLAGS=" + goflags],
                    cwd=str(module),
                    env=env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                )
                self.assertEqual(setup.returncode, 0, setup.stdout.decode("utf-8", errors="replace"))

            result = subprocess.run(
                ["bash", str(root / "scripts" / "gotest.sh")] + args,
                cwd=str(module / package_dir if package_dir else module),
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )

        output = result.stdout.decode("utf-8", errors="replace")
        if no_tests:
            self.assertEqual(result.returncode, 1, output)
            self.assertIn("ERROR: -run pattern matched 0 tests (preventing fake-green pass)", output)
        else:
            self.assertEqual(result.returncode, 0, output)

    def test_matching_test(self):
        self.check_run_filter(["./matches", "-run", "^TestSample$", "-count=1"])

    def test_no_matching_tests(self):
        self.check_run_filter(["./matches", "-run", "^Missing$"], no_tests=True)

    def test_no_matching_tests_in_package_directory(self):
        self.check_run_filter(["-run", "^Missing$", "-count=1"], no_tests=True, package_dir="matches")

    def test_no_test_files(self):
        self.check_run_filter(["./empty", "--run=^TestNonExistent$"], no_tests=True)

    def test_one_matching_package(self):
        self.check_run_filter(["./other", "./empty", "./matches", "-test.run=^TestSample$"])

    def test_json_match(self):
        self.check_run_filter(["./matches", "-json", "-run", "^TestSample$", "-count=1"])

    def test_json_no_match(self):
        self.check_run_filter(["./matches", "--json", "-run", "^Missing$", "-count=1"], no_tests=True)

    def test_json_matching_subtest(self):
        self.check_run_filter(["./matches", "-json", "-run", "^TestSample$/^Inner$/^Leaf$", "-count=1"])

    def test_json_missing_nested_subtest(self):
        self.check_run_filter(
            ["./matches", "-json", "-run", "^TestSample$/^Inner$/^Missing$", "-count=1"],
            no_tests=True,
        )

    def test_verbose_missing_subtest(self):
        self.check_run_filter(
            ["./matches", "-run", "^TestSample$/^Missing$", "-count=1", "-v"],
            no_tests=True,
        )

    def test_verbose_matching_subtest(self):
        self.check_run_filter(["./matches", "-v", "--run", "^TestSample$/^Inner$", "-count=1"])

    def test_verbose_slashes_in_group_and_class(self):
        self.check_run_filter(["./matches", "-v", "-run", "^Test(Sampl[e/]|Other/Inner)$", "-count=1"])

    def test_verbose_top_level_alternative(self):
        self.check_run_filter(["./matches", "-v", "-run", "^Missing$/^Inner$|^TestSample$", "-count=1"])

    def test_skip_value_looks_like_list_flag(self):
        self.check_run_filter(
            ["./matches", "-v", "-run", "^Missing$", "-skip", "-list=Test", "-count=1"],
            no_tests=True,
        )

    def test_verbose_incomplete_alternative(self):
        self.check_run_filter(
            ["./matches", "-v", "-run", "^TestOther$|^TestSample$/^Missing$", "-count=1"],
            no_tests=True,
        )

    def test_json_incomplete_alternative(self):
        self.check_run_filter(
            ["./matches", "-json", "-run", "^TestOther$|^TestSample$/^Missing$", "-count=1"],
            no_tests=True,
        )

    def test_json_matching_top_level_alternative(self):
        self.check_run_filter(
            ["./matches", "./other", "-json", "-run", "^TestOther$|^TestSample$/^Missing$", "-count=1"],
        )

    def test_verbose_benchmark_only(self):
        self.check_run_filter(
            ["./matches", "-v", "-run", "^$", "-bench", "^BenchmarkSample$", "-benchtime=1x", "-count=1"],
        )

    def test_json_benchmark_only(self):
        self.check_run_filter(
            ["./matches", "-json", "-run", "^Missing$", "-bench", "^BenchmarkSample$", "-benchtime=1x", "-count=1"],
        )

    def test_goflags_verbose_match(self):
        self.check_run_filter(["./matches", "-run", "^TestSample$", "-count=1"], goflags="-v")

    def test_goflags_json_incomplete_match(self):
        self.check_run_filter(
            ["./matches", "-count=1"],
            goflags="'-run=^TestSample$/^Missing$' -json",
            no_tests=True,
        )

    def test_command_line_overrides_goflags(self):
        self.check_run_filter(
            ["./matches", "-v", "-json=false", "-run", "^TestSample$", "-count=1"],
            goflags="-json -run=^Missing$",
        )

    def test_persisted_goflags_with_no_match(self):
        self.check_run_filter(
            ["./matches", "-count=1"],
            goflags="-run=^Missing$",
            persist_goflags=True,
            no_tests=True,
        )

    def test_persisted_goflags_with_go_regexp_syntax(self):
        self.check_run_filter(
            ["./matches", "-count=1"],
            goflags=r"'-run=^Test\p{Lu}[a-z]+$/^Inner$' -v",
            persist_goflags=True,
        )

    def test_go_regexp_syntax(self):
        self.check_run_filter(["./matches", "-v", "-run", r"^Test\p{Lu}[a-z]+$/^Inner$", "-count=1"])

    def test_double_dash_test_run(self):
        self.check_run_filter(["./matches", "--test.run=^Missing$", "-count=1"], no_tests=True)

    def test_list_with_run_filter(self):
        self.check_run_filter(["./matches", "-list", "Test", "-run", "^Missing$"])

    def test_json_list_with_run_filter(self):
        self.check_run_filter(["./matches", "-json", "--test.list=Test", "-run", "^Missing$"])

    def test_compile_with_run_filter(self):
        self.check_run_filter(["./matches", "--c", "-run", "^Missing$"])

    def test_test_binary_arguments(self):
        self.check_run_filter(["./empty", "-args", "-run", "^TestNonExistent$"])
