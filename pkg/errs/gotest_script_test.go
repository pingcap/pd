// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package errs

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGotestMakeForwarding(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), "make", "-n", "gotest",
		"GOTEST_ARGS=./pkg/errs -run '^TestPRTemplate$' -count=1")
	cmd.Dir = "../.."
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.Contains(t, string(output), "./scripts/gotest.sh ./pkg/errs -run '^TestPRTemplate$' -count=1")
}

func TestGotestScriptRunFilter(t *testing.T) {
	script, err := os.ReadFile("../../scripts/gotest.sh")
	require.NoError(t, err)
	cases := []struct {
		name           string
		args           []string
		goFlags        string
		persistGoFlags bool
		noTests        bool
	}{
		{name: "matching test", args: []string{"./matches", "-run", "^TestSample$", "-count=1"}},
		{name: "no matching tests", args: []string{"./matches", "-run", "^Missing$"}, noTests: true},
		{name: "no test files", args: []string{"./empty", "--run=^TestNonExistent$"}, noTests: true},
		{name: "one matching package", args: []string{"./other", "./empty", "./matches", "-test.run=^TestSample$"}},
		{name: "json match", args: []string{"./matches", "-json", "-run", "^TestSample$", "-count=1"}},
		{name: "json no match", args: []string{"./matches", "--json", "-run", "^Missing$", "-count=1"}, noTests: true},
		{name: "json matching subtest", args: []string{"./matches", "-json", "-run", "^TestSample$/^Inner$/^Leaf$", "-count=1"}},
		{name: "json missing nested subtest", args: []string{"./matches", "-json", "-run", "^TestSample$/^Inner$/^Missing$", "-count=1"}, noTests: true},
		{name: "verbose missing subtest", args: []string{"./matches", "-run", "^TestSample$/^Missing$", "-count=1", "-v"}, noTests: true},
		{name: "verbose matching subtest", args: []string{"./matches", "-v", "--run", "^TestSample$/^Inner$", "-count=1"}},
		{name: "verbose slashes in group and class", args: []string{"./matches", "-v", "-run", "^Test(Sampl[e/]|Other/Inner)$", "-count=1"}},
		{name: "verbose top-level alternative", args: []string{"./matches", "-v", "-run", "^Missing$/^Inner$|^TestSample$", "-count=1"}},
		{name: "skip value looks like list flag", args: []string{"./matches", "-v", "-run", "^Missing$", "-skip", "-list=Test", "-count=1"}, noTests: true},
		{name: "verbose incomplete alternative", args: []string{"./matches", "-v", "-run", "^TestOther$|^TestSample$/^Missing$", "-count=1"}, noTests: true},
		{name: "json incomplete alternative", args: []string{"./matches", "-json", "-run", "^TestOther$|^TestSample$/^Missing$", "-count=1"}, noTests: true},
		{name: "json matching top-level alternative", args: []string{"./matches", "./other", "-json", "-run", "^TestOther$|^TestSample$/^Missing$", "-count=1"}},
		{name: "verbose benchmark only", args: []string{"./matches", "-v", "-run", "^$", "-bench", "^BenchmarkSample$", "-benchtime=1x", "-count=1"}},
		{name: "json benchmark only", args: []string{"./matches", "-json", "-run", "^Missing$", "-bench", "^BenchmarkSample$", "-benchtime=1x", "-count=1"}},
		{name: "GOFLAGS verbose match", args: []string{"./matches", "-run", "^TestSample$", "-count=1"}, goFlags: "-v"},
		{name: "GOFLAGS json incomplete match", args: []string{"./matches", "-count=1"}, goFlags: `'-run=^TestSample$/^Missing$' -json`, noTests: true},
		{name: "command line overrides GOFLAGS", args: []string{"./matches", "-v", "-json=false", "-run", "^TestSample$", "-count=1"}, goFlags: "-json -run=^Missing$"},
		{name: "persisted GOFLAGS with no match", args: []string{"./matches", "-count=1"}, goFlags: "-run=^Missing$", persistGoFlags: true, noTests: true},
		{name: "persisted GOFLAGS with Go regexp syntax", args: []string{"./matches", "-count=1"}, goFlags: `'-run=^Test\p{Lu}[a-z]+$/^Inner$' -v`, persistGoFlags: true},
		{name: "Go regexp syntax", args: []string{"./matches", "-v", "-run", `^Test\p{Lu}[a-z]+$/^Inner$`, "-count=1"}},
		{name: "double dash test run", args: []string{"./matches", "--test.run=^Missing$", "-count=1"}, noTests: true},
		{name: "list with run filter", args: []string{"./matches", "-list", "Test", "-run", "^Missing$"}},
		{name: "json list with run filter", args: []string{"./matches", "-json", "--test.list=Test", "-run", "^Missing$"}},
		{name: "compile with run filter", args: []string{"./matches", "--c", "-run", "^Missing$"}},
		{name: "test binary arguments", args: []string{"./empty", "-args", "-run", "^TestNonExistent$"}},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			// #nosec G204 -- The script and arguments are test fixtures.
			cmd := exec.CommandContext(t.Context(), "bash", append([]string{"../scripts/gotest.sh"}, tt.args...)...)
			cmd.Dir = gotestFixture(t, script)
			cmd.Env = append(cmd.Environ(), "GOMAXPROCS=2", "GOENV=off", "GOFLAGS="+tt.goFlags)
			if tt.persistGoFlags {
				cmd.Env = slices.DeleteFunc(cmd.Env, func(value string) bool { return strings.HasPrefix(value, "GOFLAGS=") })
				cmd.Env = append(cmd.Env, "GOENV="+filepath.Join(t.TempDir(), "go.env"))
				// #nosec G204 -- The value is a test fixture.
				setup := exec.CommandContext(t.Context(), "go", "env", "-w", "GOFLAGS="+tt.goFlags)
				setup.Dir, setup.Env = cmd.Dir, cmd.Env
				output, err := setup.CombinedOutput()
				require.NoError(t, err, "%s", output)
			}
			output, err := cmd.CombinedOutput()
			if !tt.noTests {
				require.NoError(t, err, "%s", output)
				return
			}
			var exitErr *exec.ExitError
			require.ErrorAs(t, err, &exitErr, "%s", output)
			require.Equal(t, 1, exitErr.ExitCode(), "%s", output)
			require.Contains(t, string(output), "ERROR: -run pattern matched 0 tests (preventing fake-green pass)")
		})
	}
}

func gotestFixture(t *testing.T, script []byte) string {
	t.Helper()
	// An isolated repository keeps the nested invocation off the caller's lock.
	root := t.TempDir()
	initRepo := exec.CommandContext(t.Context(), "git", "init", "-q", root)
	output, err := initRepo.CombinedOutput()
	require.NoError(t, err, "%s", output)

	repo, err := os.OpenRoot(root)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, repo.Close()) })
	for path, contents := range map[string]string{
		"module/go.mod": "module example.com/gotest\n\ngo 1.27.3\n",
		"module/matches/a_test.go": `package matches
import "testing"
func TestSample(t *testing.T) {
	t.Run("Inner", func(t *testing.T) {
		t.Run("Leaf", func(t *testing.T) {})
	})
}

func BenchmarkSample(b *testing.B) {
	for b.Loop() {}
}
`,
		"module/other/b_test.go": "package other\nimport \"testing\"\nfunc TestOther(t *testing.T) {}\n",
		"module/empty/c.go":      "package empty\n",
	} {
		require.NoError(t, repo.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, repo.WriteFile(path, []byte(contents), 0o600))
	}

	require.NoError(t, repo.Mkdir("scripts", 0o755))
	require.NoError(t, repo.WriteFile("scripts/gotest.sh", script, 0o600))
	return filepath.Join(root, "module")
}
