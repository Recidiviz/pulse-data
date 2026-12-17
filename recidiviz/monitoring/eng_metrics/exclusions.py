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
# =============================================================================
"""Which repos and which accounts the engineering metrics views count.

The GitHub org webhook covers every repo in the org, including forks, prototypes,
and the public mirrors, so the views only count repos listed here.

Each PR author is labeled with a PRAuthorKind by author_kind_sql, and each
reviewer by reviewer_kind_sql. is_known_pr_author_sql tells the PR author apart
from a reviewer or commenter.
"""

from enum import Enum

# Repos whose PRs the engineering metrics views measure. Edit this list to add
# or drop a repo; nothing else needs to change.
ENG_METRICS_REPO_ALLOWLIST: list[str] = [
    "Recidiviz/pulse-data",
    "Recidiviz/recidiviz-dashboards",
    "Recidiviz/looker",
    "Recidiviz/recidiviz-ops",
    "Recidiviz/ops-portal",
    "Recidiviz/recidiviz-iam",
    "Recidiviz/claude-skills",
    "Recidiviz/web-libraries",
]

# Automation accounts that GitHub types as User rather than Bot. Their reviews
# and comments never count as human feedback, pr_first_feedback leaves out their
# PRs, and author_kind_sql labels their PRs automation.
# helperbot-recidiviz is the automation account behind the TBR auto-approval
# workflow and the deploy scripts.
EXCLUDED_FEEDBACK_LOGINS: list[str] = ["helperbot-recidiviz"]

# Bot accounts that are AI agents. Their PRs are measured and labeled "agent".
# These are logins as the GitHub GraphQL API and the crawl tables spell them,
# without the "[bot]" suffix that the REST API and webhooks add. A human account
# with one of these logins is still human, since author_kind_sql also requires
# the Bot type.
# copilot-swe-agent is GitHub's Copilot coding agent.
AGENT_AUTHOR_LOGINS: list[str] = ["claude", "copilot-swe-agent"]

# Bot accounts whose reviews reviewer_kind_sql labels "agent": the agents in
# AGENT_AUTHOR_LOGINS and the AI review bots. author_kind_sql does not read this
# list, so a PR opened by an AI review bot is labeled automation.
# copilot-pull-request-reviewer is GitHub's Copilot code review, and coderabbitai
# is CodeRabbit.
AGENT_REVIEWER_LOGINS: list[str] = AGENT_AUTHOR_LOGINS + [
    "copilot-pull-request-reviewer",
    "coderabbitai",
]


# Bot accounts that GitHub lets an author request as a reviewer. The crawl stores
# no account type for a requested reviewer.
NON_PERSON_REVIEWER_LOGINS: list[str] = ["copilot-pull-request-reviewer"]


class PRAuthorKind(Enum):
    """The kind of account that authored a PR, as labeled by author_kind_sql,
    or that reviewed one, as labeled by reviewer_kind_sql. Both check the kinds in
    this order and take the first that fits:
      AGENT: an AI agent, a Bot account listed in AGENT_AUTHOR_LOGINS, or for a
        reviewer in AGENT_REVIEWER_LOGINS.
      HUMAN: a person. GitHub does not type the account Bot, and it is not in
        EXCLUDED_FEEDBACK_LOGINS.
      AUTOMATION: every other bot, including the one bot that GitHub types as a
        User (see EXCLUDED_FEEDBACK_LOGINS) and any bot not on a list.
    """

    HUMAN = "human"
    AGENT = "agent"
    AUTOMATION = "automation"


def sql_string_list(values: list[str]) -> str:
    """Returns the values as a comma-separated list of SQL string literals, for
    an IN list.
    """
    return ", ".join(f"'{value}'" for value in values)


def author_kind_sql(login_expr: str, type_expr: str) -> str:
    """Returns a SQL CASE expression labeling a PR author as human, agent or
    automation.

    A null login is human unless the type is Bot, and a null type counts as not
    Bot, so a PR whose author is unknown stays in the human count.

    Args:
        login_expr: SQL expression for the author login.
        type_expr: SQL expression for the GitHub account type, such as "User"
            or "Bot".

    For example, these (login, type) pairs give these labels:
        alice, User -> human
        claude, Bot -> agent
        claude, User -> human
        dependabot, Bot -> automation
        helperbot-recidiviz, User -> automation
    """
    return _account_kind_sql(
        login_expr=login_expr, type_expr=type_expr, agent_logins=AGENT_AUTHOR_LOGINS
    )


def reviewer_kind_sql(login_expr: str, type_expr: str) -> str:
    """Returns a SQL CASE expression labeling a reviewer as human, agent or
    automation. It labels like author_kind_sql, except that a Bot account in
    AGENT_REVIEWER_LOGINS is an agent.

    Args:
        login_expr: SQL expression for the reviewer login.
        type_expr: SQL expression for the GitHub account type, such as "User"
            or "Bot".

    For example, these (login, type) pairs give these labels:
        alice, User -> human
        claude, Bot -> agent
        coderabbitai, Bot -> agent
        copilot-pull-request-reviewer, Bot -> agent
        dependabot, Bot -> automation
    """
    return _account_kind_sql(
        login_expr=login_expr, type_expr=type_expr, agent_logins=AGENT_REVIEWER_LOGINS
    )


def _account_kind_sql(
    *, login_expr: str, type_expr: str, agent_logins: list[str]
) -> str:
    """Returns a SQL CASE expression labeling an account as human, agent or
    automation, where a Bot account in agent_logins is an agent.
    """
    return f"""CASE
    WHEN {type_expr} = 'Bot'
        AND {login_expr} IN ({sql_string_list(agent_logins)}) THEN '{PRAuthorKind.AGENT.value}'
    WHEN {type_expr} IS DISTINCT FROM 'Bot'
        AND IFNULL({login_expr}, '') NOT IN ({sql_string_list(EXCLUDED_FEEDBACK_LOGINS)}) THEN '{PRAuthorKind.HUMAN.value}'
    ELSE '{PRAuthorKind.AUTOMATION.value}'
END"""


def is_known_pr_author_sql(*, login: str, pr_author_login: str) -> str:
    """Returns a SQL condition that is true when the row's login provably belongs
    to the PR author, so callers can filter the author's own reviews and comments
    out of review metrics with NOT. It is true only when login and pr_author_login
    are both non-null and equal, so a deleted account is never the PR author.
    """
    return f"({login} IS NOT NULL AND {pr_author_login} IS NOT NULL AND {login} = {pr_author_login})"
