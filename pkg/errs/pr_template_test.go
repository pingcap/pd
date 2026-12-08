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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPRTemplate(t *testing.T) {
	const title = "pkg/errs, server/api: enforce repository contracts"
	const issueLine = "Issue Number: ref #123, closes #456"
	const testsSection = "### Check List\n\nTests\n\n- Unit test"
	const commitBlock = "```commit-message\nDescribe the change.\n```"
	const releaseBlock = "```release-note\nNone.\n```"
	const body = issueLine + "\n\n" + commitBlock + "\n\n" + testsSection + "\n\n" + releaseBlock + "\n"
	cases := []struct {
		name, title, body, problem string
	}{
		{name: "valid", title: title, body: body},
		{name: "leading dot in first scope", title: ".github, agents: add review context sections to PR template", body: body},
		{name: "leading dot in later scope", title: "pkg/errs, .agents/skills: enforce repository contracts", body: body},
		{name: "wildcard and 70 characters", title: "*: " + strings.Repeat("a", 67), body: body},
		{name: "title too long", title: "*: " + strings.Repeat("a", 68), body: body, problem: "title must"},
		{name: "bad title format", title: "PD: enforce contracts", body: body, problem: "title must"},
		{name: "dot without scope name", title: ".: enforce contracts", body: body, problem: "title must"},
		{name: "missing issue line", title: title, body: strings.Replace(body, issueLine, "", 1), problem: "Issue Number:"},
		{name: "placeholder issue", title: title, body: strings.Replace(body, issueLine, "Issue Number: Close #xxx", 1), problem: "Issue Number:"},
		{name: "commented issue", title: title, body: strings.Replace(body, issueLine, "<!--\n"+issueLine+"\n-->", 1), problem: "Issue Number:"},
		{name: "invalid second issue", title: title, body: strings.Replace(body, issueLine, "Issue Number: close #12, #34", 1), problem: "Issue Number:"},
		{name: "case insensitive issue", title: title, body: strings.Replace(body, issueLine, "issue number: CLOSES #42", 1)},
		{name: "missing commit block", title: title, body: strings.Replace(body, commitBlock, "", 1), problem: "commit-message"},
		{name: "empty commit block", title: title, body: strings.Replace(body, "Describe the change.\n", "", 1), problem: "commit-message"},
		{name: "whitespace-only commit block", title: title, body: strings.Replace(body, "Describe the change.", " \t\n  ", 1), problem: "commit-message"},
		{name: "comment-only commit block", title: title, body: strings.Replace(body, "Describe the change.", "<!--\nDescribe the change.\n-->", 1), problem: "commit-message"},
		{name: "signed off commit block", title: title, body: strings.Replace(body, "Describe the change.", "Signed-off-by: PD Contributor", 1), problem: "Signed-off-by:"},
		{name: "signed off inside HTML comment in commit block", title: title, body: strings.Replace(body, "Describe the change.", "<!-- Signed-off-by: PD Contributor -->", 1), problem: "Signed-off-by:"},
		{name: "missing tests", title: title, body: strings.Replace(body, "- Unit test", "- Test coverage", 1), problem: "Check List / Tests"},
		{name: "checked unit test", title: title, body: strings.Replace(body, "- Unit test", "- [x] Unit test", 1)},
		{name: "unchecked unit test", title: title, body: strings.Replace(body, "- Unit test", "- [ ] Unit test", 1)},
		{name: "described unit test", title: title, body: strings.Replace(body, "- Unit test", "- Unit test: cover edge cases", 1)},
		{name: "plural unit tests", title: title, body: strings.Replace(body, "- Unit test", "- Unit tests", 1)},
		{name: "checked plural unit tests with description", title: title, body: strings.Replace(body, "- Unit test", "- [x] Unit tests: cover edge cases", 1)},
		{name: "uppercase checkbox on integration test", title: title, body: strings.Replace(body, "- Unit test", "- [X] Integration test: exercise request routing", 1)},
		{name: "checked unrecognized test", title: title, body: strings.Replace(body, "- Unit test", "- [x] Test coverage", 1), problem: "Check List / Tests"},
		{name: "test bullet outside Tests", title: title, body: strings.Replace(body, "- Unit test", "Code changes\n\n- Unit test", 1), problem: "Check List / Tests"},
		{name: "test bullet outside Check List", title: title, body: strings.Replace(body, testsSection, "### Verification\n\nTests\n\n- Unit test", 1), problem: "Check List / Tests"},
		{name: "manual test", title: title, body: strings.Replace(body, "- Unit test", "- Manual test (add detailed scripts or steps below)", 1)},
		{name: "missing release note", title: title, body: strings.Replace(body, releaseBlock, "", 1), problem: "release-note"},
		{name: "empty release note", title: title, body: strings.Replace(body, "None.", " ", 1), problem: "release-note"},
		{name: "commented release note block", title: title, body: strings.Replace(body, releaseBlock, "<!--\n"+releaseBlock+"\n-->", 1), problem: "release-note"},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "pull request.md")
			require.NoError(t, os.WriteFile(path, []byte(tt.body), 0o600))
			cmd := exec.CommandContext(t.Context(), "../../scripts/check-pr-template.sh")
			cmd.Args = append(cmd.Args, "--title", tt.title, "--body-file", path)
			output, err := cmd.CombinedOutput()
			if tt.problem == "" {
				require.NoError(t, err, "%s", output)
				require.Empty(t, output)
				return
			}
			var exitErr *exec.ExitError
			require.ErrorAs(t, err, &exitErr, "%s", output)
			require.Equal(t, 1, exitErr.ExitCode(), "%s", output)
			require.Contains(t, string(output), tt.problem)
		})
	}
}
