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
ISSUE_LINE = "Issue Number: ref #123, closes #456"
TESTS_SECTION = "### Check List\n\nTests\n\n- Unit test"
COMMIT_BLOCK = "```commit-message\nDescribe the change.\n```"
RELEASE_BLOCK = "```release-note\nNone.\n```"
BODY = "\n\n".join((ISSUE_LINE, COMMIT_BLOCK, TESTS_SECTION, RELEASE_BLOCK)) + "\n"


class PRTemplateTest(unittest.TestCase):
    def check_template(self, title=TITLE, body=BODY, problem=""):
        with tempfile.TemporaryDirectory() as tmp:
            body_path = Path(tmp) / "pull request.md"
            body_path.write_bytes(body.encode("utf-8"))
            result = subprocess.run(
                [str(SCRIPT), "--title", title, "--body-file", str(body_path)],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )

        output = result.stdout.decode("utf-8", errors="replace")
        if problem:
            self.assertEqual(result.returncode, 1, output)
            self.assertIn(problem, output)
        else:
            self.assertEqual(result.returncode, 0, output)
            self.assertEqual(output, "")

    def test_valid(self):
        self.check_template()

    def test_leading_dot_in_first_scope(self):
        self.check_template(title=".github, agents: add review context sections to PR template")

    def test_leading_dot_in_later_scope(self):
        self.check_template(title="pkg/errs, .agents/skills: enforce repository contracts")

    def test_wildcard_and_70_characters(self):
        self.check_template(title="*: " + "a" * 67)

    def test_title_too_long(self):
        self.check_template(title="*: " + "a" * 68, problem="title must")

    def test_bad_title_format(self):
        self.check_template(title="PD: enforce contracts", problem="title must")

    def test_dot_without_scope_name(self):
        self.check_template(title=".: enforce contracts", problem="title must")

    def test_missing_issue_line(self):
        self.check_template(body=BODY.replace(ISSUE_LINE, "", 1), problem="Issue Number:")

    def test_placeholder_issue(self):
        self.check_template(
            body=BODY.replace(ISSUE_LINE, "Issue Number: Close #xxx", 1),
            problem="Issue Number:",
        )

    def test_commented_issue(self):
        self.check_template(
            body=BODY.replace(ISSUE_LINE, "<!--\n" + ISSUE_LINE + "\n-->", 1),
            problem="Issue Number:",
        )

    def test_invalid_second_issue(self):
        self.check_template(
            body=BODY.replace(ISSUE_LINE, "Issue Number: close #12, #34", 1),
            problem="Issue Number:",
        )

    def test_case_insensitive_issue(self):
        self.check_template(body=BODY.replace(ISSUE_LINE, "issue number: CLOSES #42", 1))

    def test_missing_commit_block(self):
        self.check_template(body=BODY.replace(COMMIT_BLOCK, "", 1), problem="commit-message")

    def test_empty_commit_block(self):
        self.check_template(
            body=BODY.replace("Describe the change.\n", "", 1),
            problem="commit-message",
        )

    def test_whitespace_only_commit_block(self):
        self.check_template(
            body=BODY.replace("Describe the change.", " \t\n  ", 1),
            problem="commit-message",
        )

    def test_comment_only_commit_block(self):
        self.check_template(
            body=BODY.replace("Describe the change.", "<!--\nDescribe the change.\n-->", 1),
            problem="commit-message",
        )

    def test_signed_off_commit_block(self):
        self.check_template(
            body=BODY.replace("Describe the change.", "Signed-off-by: PD Contributor", 1),
            problem="Signed-off-by:",
        )

    def test_signed_off_inside_html_comment_in_commit_block(self):
        self.check_template(
            body=BODY.replace("Describe the change.", "<!-- Signed-off-by: PD Contributor -->", 1),
            problem="Signed-off-by:",
        )

    def test_missing_tests(self):
        self.check_template(
            body=BODY.replace("- Unit test", "- Test coverage", 1),
            problem="Check List / Tests",
        )

    def test_checked_unit_test(self):
        self.check_template(body=BODY.replace("- Unit test", "- [x] Unit test", 1))

    def test_unchecked_unit_test(self):
        self.check_template(body=BODY.replace("- Unit test", "- [ ] Unit test", 1))

    def test_described_unit_test(self):
        self.check_template(body=BODY.replace("- Unit test", "- Unit test: cover edge cases", 1))

    def test_plural_unit_tests(self):
        self.check_template(body=BODY.replace("- Unit test", "- Unit tests", 1))

    def test_checked_plural_unit_tests_with_description(self):
        self.check_template(body=BODY.replace("- Unit test", "- [x] Unit tests: cover edge cases", 1))

    def test_uppercase_checkbox_on_integration_test(self):
        self.check_template(
            body=BODY.replace("- Unit test", "- [X] Integration test: exercise request routing", 1),
        )

    def test_checked_unrecognized_test(self):
        self.check_template(
            body=BODY.replace("- Unit test", "- [x] Test coverage", 1),
            problem="Check List / Tests",
        )

    def test_test_bullet_outside_tests(self):
        self.check_template(
            body=BODY.replace("- Unit test", "Code changes\n\n- Unit test", 1),
            problem="Check List / Tests",
        )

    def test_test_bullet_outside_check_list(self):
        self.check_template(
            body=BODY.replace(TESTS_SECTION, "### Verification\n\nTests\n\n- Unit test", 1),
            problem="Check List / Tests",
        )

    def test_manual_test(self):
        self.check_template(
            body=BODY.replace("- Unit test", "- Manual test (add detailed scripts or steps below)", 1),
        )

    def test_missing_release_note(self):
        self.check_template(body=BODY.replace(RELEASE_BLOCK, "", 1), problem="release-note")

    def test_empty_release_note(self):
        self.check_template(body=BODY.replace("None.", " ", 1), problem="release-note")

    def test_commented_release_note_block(self):
        self.check_template(
            body=BODY.replace(RELEASE_BLOCK, "<!--\n" + RELEASE_BLOCK + "\n-->", 1),
            problem="release-note",
        )
