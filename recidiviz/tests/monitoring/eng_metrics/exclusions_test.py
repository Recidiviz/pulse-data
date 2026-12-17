# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2026 Recidiviz, Inc.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.
"""Tests for the SQL helpers in exclusions.py."""
from recidiviz.monitoring.eng_metrics.exclusions import (
    PRAuthorKind,
    author_kind_sql,
    is_known_pr_author_sql,
    reviewer_kind_sql,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)


class AuthorKindSqlTest(BigQueryEmulatorTestCase):
    """Tests for author_kind_sql."""

    def test_author_kind(self) -> None:
        self.run_query_test(
            query_str=f"""
SELECT login, author_type, {author_kind_sql("login", "author_type")} AS author_kind
FROM UNNEST([
    STRUCT('alice' AS login, 'User' AS author_type),
    STRUCT('claude', 'Bot'),
    STRUCT('claude', 'User'),
    STRUCT('coderabbitai', 'Bot'),
    STRUCT('copilot-swe-agent', 'Bot'),
    STRUCT('dependabot', 'Bot'),
    STRUCT('helperbot-recidiviz', 'User'),
    STRUCT('helperbot-recidiviz', CAST(NULL AS STRING)),
    STRUCT('some-new-thing', 'Bot'),
    STRUCT(CAST(NULL AS STRING), CAST(NULL AS STRING)),
    STRUCT(CAST(NULL AS STRING), 'Bot'),
    STRUCT(CAST(NULL AS STRING), 'User')
])
""",
            expected_result=[
                {
                    "login": "alice",
                    "author_type": "User",
                    "author_kind": PRAuthorKind.HUMAN.value,
                },
                {
                    "login": "claude",
                    "author_type": "Bot",
                    "author_kind": PRAuthorKind.AGENT.value,
                },
                # An agent login on an account GitHub types as User is a person.
                {
                    "login": "claude",
                    "author_type": "User",
                    "author_kind": PRAuthorKind.HUMAN.value,
                },
                # AI review bots are agents only as reviewers.
                {
                    "login": "coderabbitai",
                    "author_type": "Bot",
                    "author_kind": PRAuthorKind.AUTOMATION.value,
                },
                {
                    "login": "copilot-swe-agent",
                    "author_type": "Bot",
                    "author_kind": PRAuthorKind.AGENT.value,
                },
                {
                    "login": "dependabot",
                    "author_type": "Bot",
                    "author_kind": PRAuthorKind.AUTOMATION.value,
                },
                {
                    "login": "helperbot-recidiviz",
                    "author_type": "User",
                    "author_kind": PRAuthorKind.AUTOMATION.value,
                },
                {
                    "login": "helperbot-recidiviz",
                    "author_type": None,
                    "author_kind": PRAuthorKind.AUTOMATION.value,
                },
                {
                    "login": "some-new-thing",
                    "author_type": "Bot",
                    "author_kind": PRAuthorKind.AUTOMATION.value,
                },
                {
                    "login": None,
                    "author_type": None,
                    "author_kind": PRAuthorKind.HUMAN.value,
                },
                {
                    "login": None,
                    "author_type": "Bot",
                    "author_kind": PRAuthorKind.AUTOMATION.value,
                },
                {
                    "login": None,
                    "author_type": "User",
                    "author_kind": PRAuthorKind.HUMAN.value,
                },
            ],
        )


class ReviewerKindSqlTest(BigQueryEmulatorTestCase):
    """Tests for reviewer_kind_sql."""

    def test_reviewer_kind(self) -> None:
        self.run_query_test(
            query_str=f"""
SELECT login, author_type, {reviewer_kind_sql("login", "author_type")} AS reviewer_kind
FROM UNNEST([
    STRUCT('alice' AS login, 'User' AS author_type),
    STRUCT('claude', 'Bot'),
    STRUCT('coderabbitai', 'Bot'),
    STRUCT('coderabbitai', 'User'),
    STRUCT('copilot-pull-request-reviewer', 'Bot'),
    STRUCT('dependabot', 'Bot')
])
""",
            expected_result=[
                {
                    "login": "alice",
                    "author_type": "User",
                    "reviewer_kind": PRAuthorKind.HUMAN.value,
                },
                {
                    "login": "claude",
                    "author_type": "Bot",
                    "reviewer_kind": PRAuthorKind.AGENT.value,
                },
                {
                    "login": "coderabbitai",
                    "author_type": "Bot",
                    "reviewer_kind": PRAuthorKind.AGENT.value,
                },
                # An agent login on an account GitHub types as User is a person.
                {
                    "login": "coderabbitai",
                    "author_type": "User",
                    "reviewer_kind": PRAuthorKind.HUMAN.value,
                },
                {
                    "login": "copilot-pull-request-reviewer",
                    "author_type": "Bot",
                    "reviewer_kind": PRAuthorKind.AGENT.value,
                },
                {
                    "login": "dependabot",
                    "author_type": "Bot",
                    "reviewer_kind": PRAuthorKind.AUTOMATION.value,
                },
            ],
        )


class IsKnownPrAuthorSqlTest(BigQueryEmulatorTestCase):
    """Tests for is_known_pr_author_sql."""

    def test_is_known_pr_author_sql(self) -> None:
        self.run_query_test(
            query_str=f"""
SELECT
    login,
    pr_author_login,
    {is_known_pr_author_sql(login="login", pr_author_login="pr_author_login")} AS is_known_pr_author
FROM UNNEST([
    STRUCT('alice' AS login, 'alice' AS pr_author_login),
    STRUCT('alice', 'bob'),
    STRUCT(CAST(NULL AS STRING), 'alice'),
    STRUCT('alice', CAST(NULL AS STRING)),
    STRUCT(CAST(NULL AS STRING), CAST(NULL AS STRING))
])
""",
            expected_result=[
                {
                    "login": "alice",
                    "pr_author_login": "alice",
                    "is_known_pr_author": True,
                },
                {
                    "login": "alice",
                    "pr_author_login": "bob",
                    "is_known_pr_author": False,
                },
                # A deleted account is never the PR author.
                {
                    "login": None,
                    "pr_author_login": "alice",
                    "is_known_pr_author": False,
                },
                {
                    "login": "alice",
                    "pr_author_login": None,
                    "is_known_pr_author": False,
                },
                {
                    "login": None,
                    "pr_author_login": None,
                    "is_known_pr_author": False,
                },
            ],
        )
