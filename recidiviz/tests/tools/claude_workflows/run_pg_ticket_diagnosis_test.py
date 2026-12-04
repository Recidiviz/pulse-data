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
"""Tests for pg_ticket_diagnosis/run_pg_ticket_diagnosis.py."""
import datetime
import os
import unittest
from unittest import mock

from recidiviz.common.constants.states import StateCode
from recidiviz.github.github_issue import GithubIssue
from recidiviz.issue_tracking.linear.linear_client import (
    LinearApiError,
    LinearEquivalentIssueGroup,
)
from recidiviz.issue_tracking.linear.linear_issue import LinearIssue
from recidiviz.tests.tools.claude_workflows.state_code_determination_test import (
    mock_client_reporting,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis import (
    run_pg_ticket_diagnosis as run_pg,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_context import (
    DiagnosisContext,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_failure import (
    FAILED_DIAGNOSIS_PREFIX,
    PIINotFoundError,
    PIIUnusableError,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_doc_fetching import (
    FetchedIssueContent,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_identifier_resolution import (
    ResolvedPiiIdentifiers,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_scrubbing import (
    PII_REDACTION_MARKER,
)

_MODULE = run_pg.__name__
_ISSUE = GithubIssue(repo="Recidiviz/pulse-data", number=88494)
_FILED_DATE = datetime.date(2026, 10, 19)

_DOC_ID = "16Oce011Zebihlmas8xMKmzj6FQEuDg2JtX6vceALeJU"
_BODY_WITH_BANNER = (
    "> 🔒 **Private PII doc for this issue → [Open PII doc]"
    f"(https://docs.google.com/document/d/{_DOC_ID}/edit)** · Put officer/client "
    "details and screenshots here, not in this issue.\n\n"
    "<!-- pii-doc-linked -->\n\n#### What is the issue?\n"
)
_ISSUE_TITLE = "[US_TX] Virtual Contacts Aren't Clearing"


@mock.patch.dict(
    os.environ,
    {
        "GCP_PROJECT_ID": "recidiviz-staging",
        "BUILD_ID": "test-build",
        "ISSUE_NUMBER": str(_ISSUE.number),
        "ISSUE_REPO": _ISSUE.repo,
        "PRODUCT_AREAS": "tasks",
        # Set explicitly because patch.dict merges with the real environment —
        # a developer's exported STATE_CODE would otherwise leak in.
        "STATE_CODE": "US_TX",
    },
)
@mock.patch(f"{_MODULE}.anthropic.AnthropicVertex", mock.MagicMock())
@mock.patch(
    f"{_MODULE}.issue_has_successful_diagnosis", mock.MagicMock(return_value=False)
)
@mock.patch(
    f"{_MODULE}.fetch_issue_content",
    mock.MagicMock(
        return_value=FetchedIssueContent(
            title=_ISSUE_TITLE,
            body=_BODY_WITH_BANNER,
            pii_doc_id=_DOC_ID,
            filed_date=_FILED_DATE,
        )
    ),
)
class TestMainRefusesUnresolvedDiagnosis(unittest.TestCase):
    """Tests the post-loop guard in main().

    Aborts raised inside a tool handler can't catch an agent that reads a doc,
    finds nothing usable, and writes a state-wide diagnosis anyway — which is
    what happened on issue #95175. main() must refuse to post that.
    """

    DIAGNOSIS = "# TLDR\n\nUS_TX contact data is fresh and ingesting normally."

    @mock.patch(f"{_MODULE}._post_marked_comment")
    @mock.patch(f"{_MODULE}.run_agent")
    def test_discards_diagnosis_when_no_person_ids_resolved(
        self, mock_run_agent: mock.MagicMock, mock_post: mock.MagicMock
    ) -> None:
        # The agent produced a plausible-looking diagnosis but never resolved the
        # ticket's PII to a person, so it isn't about the reported client.
        mock_run_agent.return_value = run_pg.AgentResult(text=self.DIAGNOSIS)

        run_pg.main()

        posted = mock_post.call_args.args[1]
        self.assertIn("never resolved this ticket's PII to a person", posted)
        self.assertNotIn("ingesting normally", posted)

    @mock.patch(f"{_MODULE}.scrub_pii_from_comment", side_effect=lambda text, _: text)
    @mock.patch(f"{_MODULE}._post_marked_comment")
    @mock.patch(f"{_MODULE}.run_agent")
    def test_posts_diagnosis_when_person_ids_were_resolved(
        self,
        mock_run_agent: mock.MagicMock,
        mock_post: mock.MagicMock,
        _mock_scrub: mock.MagicMock,
    ) -> None:
        def _resolve_and_diagnose(**kwargs: object) -> object:
            ctx = kwargs["ctx"]
            assert isinstance(ctx, DiagnosisContext)
            ctx.person_ids_resolved = True
            return run_pg.AgentResult(text=self.DIAGNOSIS)

        mock_run_agent.side_effect = _resolve_and_diagnose

        run_pg.main()

        posted = mock_post.call_args.args[1]
        self.assertIn("ingesting normally", posted)

    @mock.patch(f"{_MODULE}.scrub_pii_from_comment", side_effect=lambda text, _: text)
    @mock.patch(f"{_MODULE}._post_marked_comment")
    @mock.patch(f"{_MODULE}.run_agent")
    def test_posts_diagnosis_when_only_staff_ids_were_resolved(
        self,
        mock_run_agent: mock.MagicMock,
        mock_post: mock.MagicMock,
        _mock_scrub: mock.MagicMock,
    ) -> None:
        # A ticket about a staff member has no client to resolve.
        def _resolve_staff_and_diagnose(**kwargs: object) -> object:
            ctx = kwargs["ctx"]
            assert isinstance(ctx, DiagnosisContext)
            ctx.staff_ids_resolved = True
            return run_pg.AgentResult(text=self.DIAGNOSIS)

        mock_run_agent.side_effect = _resolve_staff_and_diagnose

        run_pg.main()

        posted = mock_post.call_args.args[1]
        self.assertIn("ingesting normally", posted)

    @mock.patch(f"{_MODULE}._post_marked_comment")
    @mock.patch(f"{_MODULE}.run_agent")
    def test_keeps_the_specific_message_when_the_loop_already_failed(
        self, mock_run_agent: mock.MagicMock, mock_post: mock.MagicMock
    ) -> None:
        # A DiagnosisFailure abort already names which doc was unusable — the
        # guard must not overwrite it with its own generic message.
        mock_run_agent.return_value = run_pg.AgentResult(
            text=PIINotFoundError("No PII found for issue 88494").user_message(),
            failed=True,
        )

        with mock.patch(
            f"{_MODULE}.scrub_pii_from_comment", side_effect=lambda text, _: text
        ):
            run_pg.main()

        posted = mock_post.call_args.args[1]
        self.assertIn("No PII found for issue 88494", posted)
        self.assertNotIn("never resolved this ticket's PII to a person", posted)


class TestIssueHasSuccessfulDiagnosis(unittest.TestCase):
    """Tests for issue_has_successful_diagnosis."""

    FAILURE_NOTICE = (
        f"{run_pg.DIAGNOSIS_MARKER}\n"
        + PIIUnusableError("never resolved").user_message()
    )
    CRASH_NOTICE = (
        f"{run_pg.DIAGNOSIS_MARKER}\n"
        f"{FAILED_DIAGNOSIS_PREFIX} failed.\n\n**Detail:** TimeoutError"
    )
    DIAGNOSIS = f"{run_pg.DIAGNOSIS_MARKER}\n# TLDR\n\nThe contact was ingested late."

    def _has_successful_diagnosis(self, bodies: list[str]) -> bool:
        with mock.patch(
            f"{_MODULE}.helperbot_issue_comment_bodies_with_prefix",
            return_value=bodies,
        ):
            return run_pg.issue_has_successful_diagnosis(_ISSUE)

    def test_no_comments(self) -> None:
        self.assertFalse(self._has_successful_diagnosis([]))

    def test_only_failure_notices(self) -> None:
        self.assertFalse(
            self._has_successful_diagnosis([self.FAILURE_NOTICE, self.CRASH_NOTICE])
        )

    def test_diagnosis_after_failure(self) -> None:
        self.assertTrue(
            self._has_successful_diagnosis([self.FAILURE_NOTICE, self.DIAGNOSIS])
        )


@mock.patch.dict(
    os.environ,
    {
        "GCP_PROJECT_ID": "recidiviz-staging",
        "BUILD_ID": "test-build",
        "ISSUE_NUMBER": str(_ISSUE.number),
        "ISSUE_REPO": _ISSUE.repo,
        "STATE_CODE": "US_TX",
    },
)
class TestMainDeduplication(unittest.TestCase):
    """Tests that main() re-runs after a failed diagnosis but not a successful one."""

    @mock.patch(f"{_MODULE}._post_marked_comment")
    @mock.patch(f"{_MODULE}.fetch_issue_content")
    @mock.patch(f"{_MODULE}.issue_has_successful_diagnosis", return_value=True)
    def test_skips_after_successful_diagnosis(
        self,
        _mock_has_diagnosis: mock.MagicMock,
        mock_fetch: mock.MagicMock,
        mock_post: mock.MagicMock,
    ) -> None:
        run_pg.main()

        mock_fetch.assert_not_called()
        mock_post.assert_called_once()
        self.assertEqual(mock_post.call_args.kwargs["marker"], run_pg.FOLLOW_UP_MARKER)

    @mock.patch(f"{_MODULE}._post_marked_comment")
    @mock.patch(f"{_MODULE}.run_agent")
    @mock.patch(f"{_MODULE}.anthropic.AnthropicVertex")
    @mock.patch(f"{_MODULE}.resolve_linear_id_for_issue", return_value=None)
    @mock.patch(
        f"{_MODULE}.fetch_issue_content",
        return_value=FetchedIssueContent(
            title=_ISSUE_TITLE,
            body=_BODY_WITH_BANNER,
            pii_doc_id=_DOC_ID,
            filed_date=_FILED_DATE,
        ),
    )
    @mock.patch(f"{_MODULE}.issue_has_successful_diagnosis", return_value=False)
    def test_reruns_after_failed_diagnosis(
        self,
        _mock_has_diagnosis: mock.MagicMock,
        _mock_fetch: mock.MagicMock,
        _mock_linear: mock.MagicMock,
        mock_vertex: mock.MagicMock,
        mock_run_agent: mock.MagicMock,
        mock_post: mock.MagicMock,
    ) -> None:
        mock_run_agent.return_value = run_pg.AgentResult(text="# TLDR")

        run_pg.main()

        mock_vertex.assert_called_once_with(
            project_id="recidiviz-staging", region=run_pg.VERTEX_REGION
        )
        mock_run_agent.assert_called_once()
        mock_post.assert_called_once()
        self.assertNotIn("marker", mock_post.call_args.kwargs)


class TestResolveLinearIdForIssue(unittest.TestCase):
    """Tests for resolve_linear_id_for_issue — best-effort Linear resolution.

    TODO(OBT-44025): delete this class, plus the shared-doc fallback cases in
    TestFetchPiiForIssue, when the legacy go/github-pii path is removed.
    """

    @mock.patch(f"{_MODULE}.linear_client_from_secret")
    def test_returns_identifier_when_synced(
        self, mock_build_client: mock.MagicMock
    ) -> None:
        mock_client = mock_build_client.return_value
        mock_client.get_equivalent_issue_group_for_github_issue.return_value = (
            LinearEquivalentIssueGroup(
                linear_issue=LinearIssue.from_string("OBT-36212"),
                previous_issues=set(),
                github_issue=_ISSUE,
            )
        )
        self.assertEqual(run_pg.resolve_linear_id_for_issue(_ISSUE), "OBT-36212")
        mock_client.get_equivalent_issue_group_for_github_issue.assert_called_once_with(
            _ISSUE
        )

    @mock.patch(f"{_MODULE}.linear_client_from_secret")
    def test_returns_none_when_not_synced(
        self, mock_build_client: mock.MagicMock
    ) -> None:
        mock_build_client.return_value.get_equivalent_issue_group_for_github_issue.return_value = (
            None
        )
        self.assertIsNone(run_pg.resolve_linear_id_for_issue(_ISSUE))

    @mock.patch(f"{_MODULE}.linear_client_from_secret")
    def test_degrades_to_none_on_linear_api_error(
        self, mock_build_client: mock.MagicMock
    ) -> None:
        mock_build_client.return_value.get_equivalent_issue_group_for_github_issue.side_effect = LinearApiError(
            "boom"
        )
        self.assertIsNone(run_pg.resolve_linear_id_for_issue(_ISSUE))

    @mock.patch(f"{_MODULE}.linear_client_from_secret")
    def test_degrades_to_none_on_credential_failure(
        self, mock_build_client: mock.MagicMock
    ) -> None:
        # A missing-secret failure surfacing from client construction must not
        # abort the diagnosis (GitHub-number lookup still works for pre-Linear
        # tickets).
        mock_build_client.side_effect = KeyError("no linear api key secret")
        self.assertIsNone(run_pg.resolve_linear_id_for_issue(_ISSUE))


class TestFetchLocationNamesText(unittest.TestCase):
    """Tests for fetch_location_names_text, whose words the names scrub keeps."""

    def test_location_names_are_kept(self) -> None:
        ctx = DiagnosisContext()
        marker = PII_REDACTION_MARKER
        ctx.redactor.register_pii_doc_text("Lahser office: Jane Testerson")
        with mock.patch.object(
            run_pg,
            "query_rows",
            return_value=[
                {
                    "location_names_text": (
                        'WAYNE/DETROIT LAHSER/PROBATION {"supervision_district_name":'
                        '"REGION 10 - CENTRAL"}'
                    )
                }
            ],
        ):
            ctx.redactor.register_public_text(
                run_pg.fetch_location_names_text(
                    state_code=StateCode.US_MI,
                    bq_project="recidiviz-staging",
                    ctx=ctx,
                )
            )

        self.assertEqual(
            f"{marker} is recorded at WAYNE/DETROIT LAHSER/PROBATION.",
            ctx.redactor.scrub_known_pii(
                "Testerson is recorded at WAYNE/DETROIT LAHSER/PROBATION."
            ),
        )


class TestRunAgentReadsPiiFirst(unittest.TestCase):
    """Tests for the PII steps run_agent takes before the agent loop."""

    def _run_agent(self, ctx: DiagnosisContext) -> run_pg.AgentResult:
        return run_pg.run_agent(
            issue=_ISSUE,
            issue_title=_ISSUE_TITLE,
            issue_body="User says the supervisor count is off",
            issue_filed_date=_FILED_DATE,
            product_areas=["insights"],
            config=mock.MagicMock(bq_project="recidiviz-staging"),
            state_code=StateCode.US_MI,
            client=mock.MagicMock(),
            ctx=ctx,
            linear_id="OBT-12345",
            pii_doc_id=_DOC_ID,
        )

    @mock.patch(f"{_MODULE}.run_agent_loop")
    @mock.patch(f"{_MODULE}.fetch_location_names_text", return_value="")
    @mock.patch(f"{_MODULE}.build_system_prompt", return_value="system prompt")
    def test_a_missing_pii_doc_fails_before_the_loop(
        self,
        _mock_prompt: mock.MagicMock,
        _mock_locations: mock.MagicMock,
        mock_loop: mock.MagicMock,
    ) -> None:
        with mock.patch.object(
            run_pg,
            "fetch_pii_for_issue",
            side_effect=PIINotFoundError("No PII found for issue 88494"),
        ):
            result = self._run_agent(DiagnosisContext())

        self.assertTrue(result.failed)
        self.assertIn("No PII found for issue 88494", result.text)
        mock_loop.assert_not_called()

    @mock.patch(f"{_MODULE}.run_agent_loop")
    @mock.patch(f"{_MODULE}.fetch_location_names_text", return_value="")
    @mock.patch(f"{_MODULE}.build_system_prompt", return_value="system prompt")
    def test_the_pii_and_resolved_identifiers_open_the_first_message(
        self,
        _mock_prompt: mock.MagicMock,
        _mock_locations: mock.MagicMock,
        mock_loop: mock.MagicMock,
    ) -> None:
        ctx = DiagnosisContext()
        with mock.patch.object(
            run_pg, "fetch_pii_for_issue", return_value="Supervisor: Jane Testerson"
        ), mock.patch.object(
            run_pg,
            "pre_resolve_pii_identifiers",
            return_value=ResolvedPiiIdentifiers(
                email_count=0,
                id_like_value_count=1,
                person_rows=[],
                staff_rows=[],
            ),
        ):
            self._run_agent(ctx)

        user_message = mock_loop.call_args.kwargs["user_message"]
        self.assertIn("Supervisor: Jane Testerson", user_message)
        self.assertIn("## Identifiers resolved from the PII doc", user_message)
        self.assertIn("**Filed:** 2026-10-19", user_message)
        # The PII is in the message, but it must not count as public text.
        self.assertNotIn("testerson", ctx.redactor.public_words)


@mock.patch.dict(
    os.environ,
    {
        "GCP_PROJECT_ID": "recidiviz-staging",
        "BUILD_ID": "test-build",
        "ISSUE_NUMBER": str(_ISSUE.number),
        "ISSUE_REPO": _ISSUE.repo,
        "PRODUCT_AREAS": "tasks",
        "STATE_CODE": "US_ME",
    },
)
@mock.patch(
    f"{_MODULE}.issue_has_successful_diagnosis", mock.MagicMock(return_value=False)
)
@mock.patch(
    f"{_MODULE}.fetch_issue_content",
    mock.MagicMock(
        return_value=FetchedIssueContent(
            title="[US_ME] Contacts aren't clearing",
            body=_BODY_WITH_BANNER,
            pii_doc_id=_DOC_ID,
            filed_date=_FILED_DATE,
        )
    ),
)
@mock.patch(f"{_MODULE}.resolve_linear_id_for_issue", mock.MagicMock(return_value=None))
class TestMainStateCodeGuards(unittest.TestCase):
    """Tests that main() stops before the agent runs when the ticket's state is off limits or unknown."""

    @mock.patch(f"{_MODULE}.anthropic.AnthropicVertex", mock.MagicMock())
    @mock.patch(f"{_MODULE}._post_marked_comment")
    @mock.patch(f"{_MODULE}.run_agent")
    def test_refuses_and_explains_itself(
        self, mock_run_agent: mock.MagicMock, mock_post: mock.MagicMock
    ) -> None:
        run_pg.main()
        mock_run_agent.assert_not_called()
        posted = mock_post.call_args.args[1]
        self.assertIn("we don't query this state's data", posted)
        self.assertIn("US_ME", posted)

    @mock.patch.dict(os.environ, {"STATE_CODE": ""})
    @mock.patch(
        f"{_MODULE}.anthropic.AnthropicVertex",
        mock.MagicMock(return_value=mock_client_reporting("US_ME")),
    )
    @mock.patch(f"{_MODULE}._post_marked_comment")
    @mock.patch(f"{_MODULE}.run_agent")
    def test_refuses_a_state_the_model_read_off_the_ticket(
        self, mock_run_agent: mock.MagicMock, mock_post: mock.MagicMock
    ) -> None:
        run_pg.main()
        mock_run_agent.assert_not_called()
        self.assertIn("we don't query this state's data", mock_post.call_args.args[1])

    @mock.patch.dict(os.environ, {"STATE_CODE": ""})
    @mock.patch(
        f"{_MODULE}.anthropic.AnthropicVertex",
        mock.MagicMock(return_value=mock_client_reporting(None)),
    )
    @mock.patch(f"{_MODULE}._post_marked_comment")
    @mock.patch(f"{_MODULE}.run_agent")
    def test_stops_when_the_state_is_undetermined(
        self, mock_run_agent: mock.MagicMock, mock_post: mock.MagicMock
    ) -> None:
        run_pg.main()
        mock_run_agent.assert_not_called()
        self.assertIn(
            "could not tell which state this ticket is about",
            mock_post.call_args.args[1],
        )

    @mock.patch.dict(os.environ, {"STATE_CODE": ""})
    @mock.patch(f"{_MODULE}._post_marked_comment")
    @mock.patch(f"{_MODULE}.run_agent")
    def test_reports_a_state_code_model_outage(
        self, mock_run_agent: mock.MagicMock, mock_post: mock.MagicMock
    ) -> None:
        mock_vertex = mock.MagicMock()
        mock_vertex.return_value.messages.create.side_effect = RuntimeError(
            "API overloaded"
        )
        with mock.patch(f"{_MODULE}.anthropic.AnthropicVertex", mock_vertex):
            with self.assertRaises(SystemExit):
                run_pg.main()
        mock_run_agent.assert_not_called()
        posted = mock_post.call_args.args[1]
        self.assertIn("Automated diagnosis failed", posted)
        self.assertIn("RuntimeError: API overloaded", posted)
