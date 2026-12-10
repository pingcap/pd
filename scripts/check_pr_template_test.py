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

from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().with_name("check-pr-template.sh")
TITLE = "pkg/errs, server/api: enforce repository contracts"
ISSUE = "Issue Number: ref #123, closes #456"
TESTS = "### Check List\n\nTests\n\n- Unit test"
MESSAGE = "Describe the change."
COMMIT = "```commit-message\n" + MESSAGE + "\n```"
RELEASE = "```release-note\nNone.\n```"
BODY = "\n\n".join((ISSUE, COMMIT, TESTS, RELEASE)) + "\n"


class PRTemplateTest(unittest.TestCase):
    def test_template(self):
        title_err = "title must"
        issue_err = "Issue Number:"
        commit_err = "commit-message"
        checklist_err = "Check List / Tests"
        release_err = "release-note"

        def replace(old, new):
            return BODY.replace(old, new, 1)

        cases = [
            ("valid", TITLE, BODY, ""),
            ("dot inside scope", "go.mod: upgrade dependency", BODY, ""),
            ("first dotted scope", ".github, agents: update the template", BODY, ""),
            ("later dotted scope", "pkg/errs, .agents/skills: enforce contracts", BODY, ""),
            ("wildcard at 70", "*: " + "a" * 67, BODY, ""),
            ("over 70", "*: " + "a" * 68, BODY, title_err),
            ("invalid package", "PD: enforce contracts", BODY, title_err),
            ("bare dot", ".: enforce contracts", BODY, title_err),
            ("missing issue", TITLE, replace(ISSUE, ""), issue_err),
            ("placeholder issue", TITLE, replace(ISSUE, "Issue Number: Close #xxx"), issue_err),
            ("commented issue", TITLE, replace(ISSUE, "<!--\n" + ISSUE + "\n-->"), issue_err),
            ("invalid second issue", TITLE, replace(ISSUE, "Issue Number: close #12, #34"), issue_err),
            ("case insensitive issue", TITLE, replace(ISSUE, "issue number: CLOSES #42"), ""),
            ("missing commit", TITLE, replace(COMMIT, ""), commit_err),
            ("empty commit", TITLE, replace(MESSAGE + "\n", ""), commit_err),
            ("whitespace commit", TITLE, replace(MESSAGE, " \t\n  "), commit_err),
            ("comment-only commit", TITLE, replace(MESSAGE, "<!--\n" + MESSAGE + "\n-->"), commit_err),
            ("signoff", TITLE, replace(MESSAGE, "Signed-off-by: PD Contributor"), "Signed-off-by:"),
            ("commented signoff", TITLE, replace(MESSAGE, "<!-- Signed-off-by: PD Contributor -->"), "Signed-off-by:"),
            ("unknown test type", TITLE, replace("- Unit test", "- Test coverage"), checklist_err),
            ("checked test", TITLE, replace("- Unit test", "- [x] Unit test"), ""),
            ("unchecked test", TITLE, replace("- Unit test", "- [ ] Unit test"), ""),
            ("test description", TITLE, replace("- Unit test", "- Unit test: cover edge cases"), ""),
            ("plural tests", TITLE, replace("- Unit test", "- Unit tests"), ""),
            ("checked plural with description", TITLE, replace("- Unit test", "- [x] Unit tests: cover edge cases"), ""),
            ("uppercase checkbox", TITLE, replace("- Unit test", "- [X] Integration test: exercise routing"), ""),
            ("checked unknown test type", TITLE, replace("- Unit test", "- [x] Test coverage"), checklist_err),
            ("bullet outside tests", TITLE, replace("- Unit test", "Code changes\n\n- Unit test"), checklist_err),
            ("bullet outside checklist", TITLE, replace(TESTS, TESTS.replace("Check List", "Verification")), checklist_err),
            ("manual test instructions", TITLE, replace("- Unit test", "- Manual test (add steps below)"), ""),
            ("missing release note", TITLE, replace(RELEASE, ""), release_err),
            ("empty release note", TITLE, replace("None.", " "), release_err),
            ("commented release note", TITLE, replace(RELEASE, "<!--\n" + RELEASE + "\n-->"), release_err),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "pull request.md"
            for name, title, body, expected_err in cases:
                with self.subTest(name=name):
                    path.write_text(body, encoding="utf-8")
                    result = subprocess.run(
                        [str(SCRIPT), "--title", title, "--body-file", str(path)],
                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                    )
                    output = result.stdout.decode("utf-8", errors="replace")
                    self.assertEqual(result.returncode, int(bool(expected_err)), output)
                    if expected_err:
                        self.assertIn(expected_err, output)
                    else:
                        self.assertEqual(output, "")
