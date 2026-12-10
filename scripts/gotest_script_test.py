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
ZERO_TESTS = "ERROR: -run pattern matched 0 tests (preventing fake-green pass)"
BASH = "/bin/bash" if sys.platform == "darwin" else "bash"
TEST_SOURCE = """package sample
import "testing"
func TestSample(t *testing.T) {
	t.Run("Inner", func(t *testing.T) {
		t.Run("Leaf", func(t *testing.T) {})
	})
}
func BenchmarkSample(b *testing.B) { for b.Loop() {} }
"""


class GotestScriptTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.env = dict(os.environ, GOMAXPROCS="2", GOENV="off", GOFLAGS="", GOWORK="off")
        self.command = [BASH, str(self.root / "scripts" / "gotest.sh")]

    def fixture(self):
        for name, data in {
            "scripts/gotest.sh": (ROOT / "scripts" / "gotest.sh").read_bytes(),
            "go.mod": b"module example.com/gotest\n\ngo 1.25\n",
            "sample/sample_test.go": TEST_SOURCE.encode("utf-8"),
            "empty/empty.go": b"package empty\n",
        }.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)

    def run_command(self, command, cwd, expected=0):
        result = subprocess.run(
            command, cwd=str(cwd), env=self.env, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, timeout=60,
        )
        output = result.stdout.decode("utf-8", errors="replace")
        self.assertEqual(result.returncode, expected, output)
        return output

    def test_make_forwarding(self):
        args = "./pkg/errs -run '^TestPRTemplate$' -count=1"
        output = self.run_command(["make", "-n", "gotest", "GOTEST_ARGS=" + args], ROOT)
        self.assertIn("./scripts/gotest.sh " + args, output)

    def test_run_filters(self):
        self.fixture()
        self.run_command(["git", "init", "-q"], self.root)
        match, miss = "^TestSample$", "^Missing$"
        nested = match + "/^Inner$/"
        grouped = "^Test(Sample)$/^Inner$"
        cases = [
            ("matches", ".", ["./sample", "-run", match], 0),
            ("matches from package", "sample", ["-run", match], 0),
            ("misses from module", ".", ["./sample", "--run=" + miss], 1),
            ("misses from package", "sample", ["-test.run", miss], 1),
            ("no test files", ".", ["./empty", "--test.run=" + miss], 1),
            ("some packages match", ".", ["./empty", "./sample", "-run", match], 0),
            ("verbose subtest", ".", ["./sample", "-v", "-run", nested + "^Leaf$"], 0),
            ("binary verbosity override", ".", ["./sample", "-v", "-run", "TestSample", "-args", "-test.v=false"], 0),
            ("binary verbosity without go test -v", ".", ["./sample", "-run", "TestSample", "-args", "-test.v=true"], 0),
            ("verbose missing subtest", ".", ["./sample", "-v", "-run", nested + miss], 1),
            ("verbose grouped subtest", ".", ["./sample", "-v", "-run", grouped], 0),
            ("verbose grouped missing subtest", ".", ["./sample", "-v", "-run", grouped + "/" + miss], 1),
            ("verbose top-level alternation", ".", ["./sample", "-v", "-run", match + "|^TestOther$/^Sub$"], 0),
            ("JSON subtest", ".", ["./sample", "-json", "-run", nested + "^Leaf$"], 0),
            ("JSON missing subtest", ".", ["./sample", "-json", "-run", nested + miss], 1),
            ("JSON grouped missing subtest", ".", ["./sample", "-json", "-run", grouped + "/" + miss], 1),
            ("JSON missing test", ".", ["./sample", "-json", "-run", miss], 1),
            ("benchmark only", ".", ["./sample", "-run", miss, "-bench", ".", "-benchtime=1x"], 0),
            ("list", ".", ["./sample", "-run", miss, "-list", "."], 0),
            ("compile", ".", ["./sample", "-run", miss, "-c"], 0),
            ("binary arguments", ".", ["./empty", "-args", "-run", miss], 0),
        ]
        for name, cwd, args, status in cases:
            with self.subTest(name=name):
                output = self.run_command(self.command + ["-count=1"] + args, self.root / cwd, status)
                if status:
                    self.assertIn(ZERO_TESTS, output)
        self.assertTrue((self.root / ".git" / "pd-failpoint.lock").is_file())

        del self.env["GOFLAGS"]
        self.env["GOENV"] = str(self.root / "go.env")
        self.run_command(["go", "env", "-w", "GOFLAGS='-run=" + miss + "' -json"], self.root)
        self.assertIn(ZERO_TESTS, self.run_command(self.command + ["./sample"], self.root, 1))
        self.run_command(self.command + ["./sample", "-run", match], self.root)

    def test_linked_worktree_interrupt_cleanup(self):
        repo = self.root / "repo"
        self.run_command(["git", "init", "-q", str(repo)], self.root)
        self.run_command(["git", "-c", "user.name=PD", "-c", "user.email=pd@example.com",
                          "commit", "-qm", "fixture", "--allow-empty", "--no-gpg-sign"], repo)
        root = self.root / "worktree"
        self.run_command(["git", "worktree", "add", "-q", "--detach", str(root)], repo)
        self.root = root
        self.command[1] = str(root / "scripts" / "gotest.sh")
        self.fixture()
        imports = root / "imports with\na newline"
        imports.mkdir()
        for name in ("a.go", "b.go"):
            (imports / name).write_text('package imports\nimport "github.com/pingcap/failpoint"\n')
        self.env.update(IMPORT_DIR=str(imports))
        bin_dir = root / ".tools" / "bin"
        bin_dir.mkdir(parents=True)
        tools = {
            "go": '''if [[ $1 == env ]]; then echo '{"GOFLAGS":""}'; exit; fi
if [[ $FIRST == 1 ]]; then touch running; while :; do sleep 1; done; fi
''',
            "failpoint-ctl": '''[[ $# == 2 && $2 == "$IMPORT_DIR" ]] || exit 2
case "$FIRST:$1" in
    1:enable) touch "$IMPORT_DIR/a.go__failpoint_stash__" ;;
    1:disable)
        touch restoring
        until [[ -f release ]]; do sleep 0.02; done
        rm "$IMPORT_DIR/a.go__failpoint_stash__"
        touch restored ;;
    0:enable) [[ -f restored ]] || exit 3 ;;
esac
''',
        }
        for name, source in tools.items():
            tool = bin_dir / name
            tool.write_text("#!/bin/bash\n" + source)
            tool.chmod(0o755)

        st = root.stat()
        key = hashlib.sha256(f"{st.st_dev}:{st.st_ino}".encode("ascii")).hexdigest()[:16]
        lock = Path(f"/tmp/pd-failpoint-{key}.lock")
        first = subprocess.Popen(self.command, cwd=str(root), env=dict(self.env, FIRST="1"))
        second = None

        def await_file(name):
            deadline = time.monotonic() + 10
            while not (root / name).exists():
                self.assertIsNone(first.poll())
                self.assertLess(time.monotonic(), deadline, name)
                time.sleep(0.01)

        try:
            await_file("running")
            first.send_signal(signal.SIGTERM)
            await_file("restoring")
            first.send_signal(signal.SIGHUP)
            second = subprocess.Popen(self.command, cwd=str(root), env=dict(self.env, FIRST="0"))
            with self.assertRaises(subprocess.TimeoutExpired):
                second.wait(timeout=0.2)
            self.assertTrue(lock.is_file())
            (root / "release").touch()
            self.assertEqual(first.wait(timeout=10), 128 + signal.SIGTERM)
            self.assertEqual(second.wait(timeout=10), 0)
            self.assertFalse((imports / "a.go__failpoint_stash__").exists())
        finally:
            (root / "release").touch()
            for process in (first, second):
                if process is not None:
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
            if lock.exists():
                lock.unlink()
