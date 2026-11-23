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
import json
import os
import unittest
from unittest import mock

from google.cloud import bigquery

from recidiviz.common.constants.states import StateCode
from recidiviz.github.github_issue import GithubIssue
from recidiviz.issue_tracking.linear.linear_client import (
    LinearApiError,
    LinearEquivalentIssueGroup,
)
from recidiviz.issue_tracking.linear.linear_issue import LinearIssue
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis import (
    run_pg_ticket_diagnosis as run_pg,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_doc_parser_utils import (
    IMAGE_PLACEHOLDER,
)

_MODULE = run_pg.__name__
_ISSUE = GithubIssue(repo="Recidiviz/pulse-data", number=88494)
_FILED_DATE = datetime.date(2026, 10, 19)
# 2026-10-20 01:30 UTC is still 2026-10-19 in US/Eastern.
_CREATED_AT = datetime.datetime(2026, 10, 20, 1, 30, tzinfo=datetime.timezone.utc)

_DOC_ID = "16Oce011Zebihlmas8xMKmzj6FQEuDg2JtX6vceALeJU"
_BODY_WITH_BANNER = (
    "> 🔒 **Private PII doc for this issue → [Open PII doc]"
    f"(https://docs.google.com/document/d/{_DOC_ID}/edit)** · Put officer/client "
    "details and screenshots here, not in this issue.\n\n"
    "<!-- pii-doc-linked -->\n\n#### What is the issue?\n"
)
_BODY_WITHOUT_BANNER = "#### What is the issue?\n\nThe task never cleared."
_ISSUE_TITLE = "[US_TX] Virtual Contacts Aren't Clearing"


_EXTERNAL_ID_COLUMNS = {
    "person_id": 0,
    "external_id": 1,
    "id_type": 2,
    "state_code": 3,
}


def _external_id_row(
    *, person_id: int, external_id: str, id_type: str, state_code: str
) -> bigquery.table.Row:
    """Build one state_person_external_id row as _query_rows would return it."""
    return bigquery.table.Row(
        (person_id, external_id, id_type, state_code), _EXTERNAL_ID_COLUMNS
    )


def _doc_from_lines(lines: list[str]) -> dict:
    """Build a minimal Docs API response whose text is `lines`."""
    return {
        "body": {
            "content": [
                {"paragraph": {"elements": [{"textRun": {"content": f"{line}\n"}}]}}
                for line in lines
            ]
        }
    }


class TestFetchIssueContent(unittest.TestCase):
    """Tests for fetch_issue_content — reading the ticket back from GitHub.

    The body is no longer carried through the Cloud Build webhook, because a long
    one overflowed a substitution and failed the build before any step ran. It is
    read live instead, which also means the banner linking the ticket's PII doc is
    visible once the doc automation has run.
    """

    @staticmethod
    def _mock_get_issue(mock_client: mock.MagicMock) -> mock.MagicMock:
        """Returns the mocked repo.get_issue() that fetch_issue_content calls.

        fetch_issue_content reads the issue via
        github_helperbot_client().get_repo(repo).get_issue(number), so tests drive
        it by setting return_value/side_effect on that innermost call.
        """
        return mock_client.return_value.get_repo.return_value.get_issue

    @mock.patch(f"{_MODULE}.github_helperbot_client")
    def test_returns_title_body_and_doc_id(self, mock_client: mock.MagicMock) -> None:
        get_issue = self._mock_get_issue(mock_client)
        get_issue.return_value = mock.MagicMock(
            title=_ISSUE_TITLE, body=_BODY_WITH_BANNER, created_at=_CREATED_AT
        )
        content = run_pg.fetch_issue_content(_ISSUE)
        self.assertEqual(content.title, _ISSUE_TITLE)
        self.assertEqual(content.body, _BODY_WITH_BANNER)
        self.assertEqual(content.pii_doc_id, _DOC_ID)
        self.assertEqual(content.filed_date, _FILED_DATE)
        mock_client.return_value.get_repo.assert_called_once_with(_ISSUE.repo)
        get_issue.assert_called_once_with(_ISSUE.number)

    @mock.patch(f"{_MODULE}.time.sleep")
    @mock.patch(f"{_MODULE}.github_helperbot_client")
    def test_retries_then_gives_up_when_no_banner(
        self, mock_client: mock.MagicMock, mock_sleep: mock.MagicMock
    ) -> None:
        get_issue = self._mock_get_issue(mock_client)
        get_issue.return_value = mock.MagicMock(
            title=_ISSUE_TITLE, body=_BODY_WITHOUT_BANNER, created_at=_CREATED_AT
        )
        content = run_pg.fetch_issue_content(_ISSUE)
        self.assertIsNone(content.pii_doc_id)
        # The body still comes back, so a pre-cutover ticket is still diagnosable
        # off the shared go/github-pii doc.
        self.assertEqual(content.body, _BODY_WITHOUT_BANNER)
        self.assertEqual(get_issue.call_count, run_pg.PII_DOC_LOOKUP_ATTEMPTS)
        # Sleeps between attempts, not after the last one.
        self.assertEqual(mock_sleep.call_count, run_pg.PII_DOC_LOOKUP_ATTEMPTS - 1)

    @mock.patch(f"{_MODULE}.time.sleep")
    @mock.patch(f"{_MODULE}.github_helperbot_client")
    def test_stops_retrying_once_the_banner_appears(
        self, mock_client: mock.MagicMock, mock_sleep: mock.MagicMock
    ) -> None:
        get_issue = self._mock_get_issue(mock_client)
        get_issue.side_effect = [
            mock.MagicMock(
                title=_ISSUE_TITLE, body=_BODY_WITHOUT_BANNER, created_at=_CREATED_AT
            ),
            mock.MagicMock(
                title=_ISSUE_TITLE, body=_BODY_WITH_BANNER, created_at=_CREATED_AT
            ),
        ]
        content = run_pg.fetch_issue_content(_ISSUE)
        self.assertEqual(content.pii_doc_id, _DOC_ID)
        self.assertEqual(get_issue.call_count, 2)
        mock_sleep.assert_called_once()

    @mock.patch(f"{_MODULE}.github_helperbot_client")
    def test_a_github_failure_is_not_swallowed(
        self, mock_client: mock.MagicMock
    ) -> None:
        # There is no payload copy to fall back to any more, and a run that cannot
        # read GitHub cannot post its diagnosis either — so fail loudly rather
        # than diagnose from nothing.
        self._mock_get_issue(mock_client).side_effect = RuntimeError("GitHub is down")
        with self.assertRaises(RuntimeError):
            run_pg.fetch_issue_content(_ISSUE)

    @mock.patch(f"{_MODULE}.time.sleep")
    @mock.patch(f"{_MODULE}.github_helperbot_client")
    def test_missing_title_and_body_are_treated_as_empty(
        self, mock_client: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        # PyGithub returns None for an issue filed with an empty body.
        self._mock_get_issue(mock_client).return_value = mock.MagicMock(
            title=None, body=None
        )
        content = run_pg.fetch_issue_content(_ISSUE)
        self.assertEqual(content.title, "")
        self.assertEqual(content.body, "")
        self.assertIsNone(content.pii_doc_id)


class TestFetchPiiForIssue(unittest.TestCase):
    """Tests for fetch_pii_for_issue — reads the per-ticket AND the shared doc."""

    # A per-ticket doc that was never filled in: template prose, no IDs.
    UNFILLED_TICKET_DOC = [
        "Client / Resident (PII)",
        "Client/resident IDs. (Hugo's helper bot reads IDs from here.)",
    ]
    # The shared doc's entry for issue 88494, with a usable ID under it.
    SHARED_DOC = [
        "#88494",
        "User: test-officer",
        "Resident/Client: TEST-CLIENT-ID-1",
        "#OBT-36212",
        "Resident/Client: someone else",
    ]

    def setUp(self) -> None:
        self.ctx = run_pg.DiagnosisContext()

    @staticmethod
    def _docs(
        *, ticket: list[str] | None = None, shared: list[str] | None = None
    ) -> mock.MagicMock:
        """Returns a _fetch_doc stub that answers per doc_id.

        fetch_pii_for_issue reads both sources, so a single return_value would
        hand the same doc to both and hide which one supplied the PII.
        """

        def fetch(  # pylint: disable=unused-argument
            *, doc_id: str, sa_email: str
        ) -> dict:
            if doc_id == run_pg.GITHUB_PII_DOC_ID:
                return _doc_from_lines(shared or [])
            return _doc_from_lines(ticket or [])

        return mock.MagicMock(side_effect=fetch)

    def _fetch(self, pii_doc_id: str | None, linear_id: str | None = None) -> str:
        return run_pg.fetch_pii_for_issue(
            issue_number="88494",
            linear_id=linear_id,
            pii_doc_id=pii_doc_id,
            sa_email="sa@recidiviz-staging.iam.gserviceaccount.com",
            ctx=self.ctx,
        )

    def test_reads_the_per_ticket_doc_verbatim(self) -> None:
        # The doc is handed to the agent as-is — no template parsing, so a
        # reworded heading can't change what the agent gets. [IMAGE] survives so
        # the agent can see the doc holds screenshots.
        lines = ["Client / Resident (PII)", "TDCJ: TEST-CLIENT-ID-2", "[IMAGE]"]
        with mock.patch.object(run_pg, "_fetch_doc", self._docs(ticket=lines)):
            pii = self._fetch(_DOC_ID)
        self.assertIn("\n".join(lines), pii)
        self.assertIn(run_pg.TICKET_PII_DOC_LABEL, pii)
        self.assertTrue(self.ctx.pii_fetched)

    def test_reads_both_docs_when_both_have_content(self) -> None:
        with mock.patch.object(
            run_pg,
            "_fetch_doc",
            self._docs(ticket=["TDCJ: TEST-CLIENT-ID-3"], shared=self.SHARED_DOC),
        ):
            pii = self._fetch(_DOC_ID)
        self.assertIn(run_pg.TICKET_PII_DOC_LABEL, pii)
        self.assertIn(run_pg.SHARED_PII_DOC_LABEL, pii)
        self.assertIn("TDCJ: TEST-CLIENT-ID-3", pii)
        self.assertIn("TEST-CLIENT-ID-1", pii)
        # The next ticket's section must not bleed in.
        self.assertNotIn("someone else", pii)

    def test_shared_doc_rescues_an_unfilled_ticket_doc(self) -> None:
        # The issue #95175 shape: the ticket has its own doc but nobody filled it
        # in, while the reporter did write the client's ID into the shared doc.
        # Picking one source would drop the only usable ID we have.
        with mock.patch.object(
            run_pg,
            "_fetch_doc",
            self._docs(ticket=self.UNFILLED_TICKET_DOC, shared=self.SHARED_DOC),
        ):
            pii = self._fetch(_DOC_ID)
        self.assertIn("TEST-CLIENT-ID-1", pii)

    def test_reads_shared_doc_without_a_doc_id(self) -> None:
        with mock.patch.object(
            run_pg, "_fetch_doc", self._docs(shared=self.SHARED_DOC)
        ) as mock_fetch_doc:
            pii = self._fetch(None)
        self.assertIn("TEST-CLIENT-ID-1", pii)
        # With no per-ticket doc there is only one fetch to make.
        self.assertEqual(mock_fetch_doc.call_count, 1)

    def test_raises_when_neither_source_has_anything(self) -> None:
        with mock.patch.object(
            run_pg,
            "_fetch_doc",
            self._docs(ticket=[], shared=["#99999", "Resident/Client: 12345"]),
        ):
            with self.assertRaisesRegex(run_pg.PIINotFoundError, "No PII found"):
                self._fetch(_DOC_ID)
        self.assertFalse(self.ctx.pii_fetched)

    def test_header_only_shared_section_counts_as_nothing(self) -> None:
        with mock.patch.object(
            run_pg, "_fetch_doc", self._docs(shared=["#88494", "", "#OBT-36212"])
        ):
            with self.assertRaisesRegex(run_pg.PIINotFoundError, "No PII found"):
                self._fetch(None)

    def test_one_source_failing_does_not_hide_the_other(self) -> None:
        # A 403 on the per-ticket doc must not lose a usable shared-doc entry.
        def fetch(  # pylint: disable=unused-argument
            *, doc_id: str, sa_email: str
        ) -> dict:
            if doc_id == run_pg.GITHUB_PII_DOC_ID:
                return _doc_from_lines(self.SHARED_DOC)
            raise run_pg.PIIFetchError("403 on the per-ticket doc")

        with mock.patch.object(run_pg, "_fetch_doc", side_effect=fetch):
            pii = self._fetch(_DOC_ID)
        self.assertIn("TEST-CLIENT-ID-1", pii)

    def test_registers_the_names_in_both_docs_for_redaction(self) -> None:
        with mock.patch.object(
            run_pg,
            "_fetch_doc",
            self._docs(
                ticket=["Supervisor: Jane Testerson"],
                shared=["#88494", "User: Quentin Examplar"],
            ),
        ):
            self._fetch(_DOC_ID)

        self.assertEqual(
            f"{run_pg.PII_REDACTION_MARKER} and {run_pg.PII_REDACTION_MARKER}",
            self.ctx.scrub_known_pii("Testerson and Examplar"),
        )

    def test_raises_fetch_error_when_every_source_errors(self) -> None:
        with mock.patch.object(
            run_pg, "_fetch_doc", side_effect=run_pg.PIIFetchError("boom")
        ):
            with self.assertRaisesRegex(run_pg.PIIFetchError, "boom"):
                self._fetch(_DOC_ID)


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
        return_value=run_pg.FetchedIssueContent(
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
            assert isinstance(ctx, run_pg.DiagnosisContext)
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
            assert isinstance(ctx, run_pg.DiagnosisContext)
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
            text=run_pg.PIINotFoundError("No PII found for issue 88494").user_message(),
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
        + run_pg.PIIUnusableError("never resolved").user_message()
    )
    CRASH_NOTICE = (
        f"{run_pg.DIAGNOSIS_MARKER}\n"
        f"{run_pg.FAILED_DIAGNOSIS_PREFIX} failed.\n\n**Detail:** TimeoutError"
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
        return_value=run_pg.FetchedIssueContent(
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


class TestLookUpPersonIds(unittest.TestCase):
    """Tests for look_up_person_ids — resolving PII-doc IDs to internal person_ids.

    We store most states' external IDs zero-padded (US_TX_TDCJ, US_TN_DOC and
    US_MI_DOC are entirely padded) while a reporter writes the number as it
    appears on their screen, so the comparison ignores leading zeros on both
    sides. These tests pin that, and pin that a genuine miss still aborts the run.
    """

    STATE_CODE = StateCode.US_TN
    BQ_PROJECT = "recidiviz-staging"
    STORED_ID = "00123456"
    UNPADDED_ID = "123456"
    PERSON_ID = 487200000000000001

    def setUp(self) -> None:
        self.ctx = run_pg.DiagnosisContext()

    def _look_up(self, external_ids: list[str]) -> str:
        return run_pg.look_up_person_ids(
            external_ids, self.STATE_CODE, self.BQ_PROJECT, self.ctx
        )

    @staticmethod
    def _passes(mock_query: mock.MagicMock) -> list[bool]:
        """Returns the ignore_leading_zeros flag of each lookup pass that ran."""
        return [
            call.kwargs["ignore_leading_zeros"] for call in mock_query.call_args_list
        ]

    def test_unpadded_id_resolves_against_a_padded_stored_id(self) -> None:
        # The reported failure: the PII doc holds the number without its leading
        # zeros, so the exact pass finds nobody and the fallback rescues it.
        row = _external_id_row(
            person_id=self.PERSON_ID,
            external_id=self.STORED_ID,
            id_type="US_TN_DOC",
            state_code=self.STATE_CODE.value,
        )
        with mock.patch.object(
            run_pg, "_query_person_external_id_rows", side_effect=[[], [row]]
        ) as mock_query:
            result = self._look_up([self.UNPADDED_ID])

        self.assertEqual([False, True], self._passes(mock_query))
        self.assertIn(str(self.PERSON_ID), result)
        self.assertTrue(self.ctx.person_ids_resolved)

    def test_an_exact_match_never_reaches_the_zero_stripped_pass(self) -> None:
        # US_MI issues both a padded and an unpadded id type whose values collide
        # once zeros are stripped, so a hit on the exact pass must be final.
        row = _external_id_row(
            person_id=self.PERSON_ID,
            external_id="0123456",
            id_type="US_MI_DOC",
            state_code="US_MI",
        )
        with mock.patch.object(
            run_pg, "_query_person_external_id_rows", return_value=[row]
        ) as mock_query:
            run_pg.look_up_person_ids(
                ["0123456"], StateCode.US_MI, self.BQ_PROJECT, self.ctx
            )

        self.assertEqual([False], self._passes(mock_query))

    def test_every_matching_row_is_returned(self) -> None:
        # One submitted id can be registered under several id_types; the agent
        # disambiguates by name, so it needs to see all the candidates.
        rows = [
            _external_id_row(
                person_id=self.PERSON_ID,
                external_id=self.STORED_ID,
                id_type="US_TN_DOC",
                state_code=self.STATE_CODE.value,
            ),
            _external_id_row(
                person_id=487200000000000002,
                external_id=self.STORED_ID,
                id_type="US_TN_OTHER",
                state_code=self.STATE_CODE.value,
            ),
        ]
        with mock.patch.object(
            run_pg, "_query_person_external_id_rows", return_value=rows
        ):
            result = self._look_up([self.UNPADDED_ID])

        self.assertIn("487200000000000001", result)
        self.assertIn("487200000000000002", result)

    def test_a_genuine_miss_still_raises(self) -> None:
        with mock.patch.object(
            run_pg, "_query_person_external_id_rows", return_value=[]
        ) as mock_query:
            with self.assertRaises(run_pg.PersonIDLookupError):
                self._look_up([self.UNPADDED_ID])

        # Both passes ran before giving up.
        self.assertEqual([False, True], self._passes(mock_query))
        self.assertFalse(self.ctx.person_ids_resolved)

    def test_the_failure_message_omits_the_ids_themselves(self) -> None:
        # It is surfaced verbatim in a public GitHub comment.
        with mock.patch.object(
            run_pg, "_query_person_external_id_rows", return_value=[]
        ):
            with self.assertRaises(run_pg.PersonIDLookupError) as raised:
                self._look_up([self.UNPADDED_ID])

        self.assertNotIn(self.UNPADDED_ID, str(raised.exception))
        self.assertIn(self.STATE_CODE.value, str(raised.exception))

    def test_blank_ids_raise_without_querying(self) -> None:
        with mock.patch.object(run_pg, "_query_person_external_id_rows") as mock_query:
            with self.assertRaises(run_pg.PersonIDLookupError):
                self._look_up(["", "   "])

        mock_query.assert_not_called()

    def test_both_the_submitted_and_the_stored_form_are_registered(self) -> None:
        # The redaction sweep replaces known external ids by exact match, so it
        # needs whichever spelling ends up in the draft comment.
        row = _external_id_row(
            person_id=self.PERSON_ID,
            external_id=self.STORED_ID,
            id_type="US_TN_DOC",
            state_code=self.STATE_CODE.value,
        )
        with mock.patch.object(
            run_pg, "_query_person_external_id_rows", side_effect=[[], [row]]
        ):
            self._look_up([self.UNPADDED_ID])

        self.assertIn(self.UNPADDED_ID, self.ctx.known_external_ids)
        self.assertIn(self.STORED_ID, self.ctx.known_external_ids)


class TestScrubKnownPii(unittest.TestCase):
    """Tests for DiagnosisContext.scrub_known_pii, the deterministic redaction
    applied after the model scrub and before anything is posted."""

    MARKER = run_pg.PII_REDACTION_MARKER

    def setUp(self) -> None:
        self.ctx = run_pg.DiagnosisContext()

    def test_names_are_scrubbed_ignoring_case(self) -> None:
        self.ctx.register_pii_doc_text("Supervisor missing: Jane Testerson")
        self.ctx.register_public_text("The supervisor count is off")

        self.assertEqual(
            f"WHERE LOWER(full_name) LIKE '%{self.MARKER}%' AND "
            f"LOWER(full_name) LIKE '%{self.MARKER}%' AS {self.MARKER}_matches",
            self.ctx.scrub_known_pii(
                "WHERE LOWER(full_name) LIKE '%testerson%' AND "
                "LOWER(full_name) LIKE '%jane%' AS JANE_matches"
            ),
        )

    def test_emails_are_scrubbed_ignoring_case(self) -> None:
        # state_staff can store an email in different case than the PII doc
        # wrote it, and the agent copies it from the query result.
        self.ctx.register_pii_doc_text("Reporter: Jane.Testerson@Example.gov")

        self.assertEqual(
            f"email = '{self.MARKER}'",
            self.ctx.scrub_known_pii("email = 'jane.testerson@example.gov'"),
        )

    def test_public_words_are_kept(self) -> None:
        self.ctx.register_pii_doc_text("Supervisor missing: Jane Testerson")
        self.ctx.register_public_text("The supervisor count is off")

        self.assertEqual(
            f"The supervisor {self.MARKER} is missing.",
            self.ctx.scrub_known_pii("The supervisor Testerson is missing."),
        )

    def test_emails_and_their_local_parts_are_scrubbed(self) -> None:
        self.ctx.register_pii_doc_text("Reported by jtesterson2@example.gov")

        self.assertEqual(
            f"Email {self.MARKER}; matched on '{self.MARKER}%'.",
            self.ctx.scrub_known_pii(
                "Email jtesterson2@example.gov; matched on 'jtesterson%'."
            ),
        )

    def test_an_email_handle_with_a_digit_is_scrubbed(self) -> None:
        self.ctx.register_pii_doc_text("Reported by jtesterson2@example.gov")

        self.assertEqual(
            f"handle {self.MARKER} not in state_staff",
            self.ctx.scrub_known_pii("handle jtesterson2 not in state_staff"),
        )

    def test_the_image_placeholder_is_not_a_name(self) -> None:
        self.ctx.register_pii_doc_text(f"Screenshot: {IMAGE_PLACEHOLDER}")

        self.assertEqual(
            "The IMAGE could not be read.",
            self.ctx.scrub_known_pii("The IMAGE could not be read."),
        )

    def test_a_handle_built_from_a_name_is_scrubbed(self) -> None:
        self.ctx.register_pii_doc_text("Missing supervisor: Jane Testerson")

        self.assertEqual(
            f"LIKE '{self.MARKER}%' OR LIKE '{self.MARKER}%'",
            self.ctx.scrub_known_pii("LIKE 'testersonj%' OR LIKE 'jtesterson%'"),
        )

    def test_short_names_need_a_whole_word_match(self) -> None:
        self.ctx.register_pii_doc_text("Officer: Bo Lee")

        self.assertEqual(
            f"{self.MARKER} {self.MARKER} may flee; Bob is fine.",
            self.ctx.scrub_known_pii("Bo Lee may flee; Bob is fine."),
        )

    def test_location_names_are_kept(self) -> None:
        self.ctx.register_pii_doc_text("Lahser office: Jane Testerson")
        with mock.patch.object(
            run_pg,
            "_query_rows",
            return_value=[
                {
                    "location_names_text": (
                        'WAYNE/DETROIT LAHSER/PROBATION {"supervision_district_name":'
                        '"REGION 10 - CENTRAL"}'
                    )
                }
            ],
        ):
            self.ctx.register_public_text(
                run_pg.fetch_location_names_text(
                    state_code=StateCode.US_MI,
                    bq_project="recidiviz-staging",
                    ctx=self.ctx,
                )
            )

        self.assertEqual(
            f"{self.MARKER} is recorded at WAYNE/DETROIT LAHSER/PROBATION.",
            self.ctx.scrub_known_pii(
                "Testerson is recorded at WAYNE/DETROIT LAHSER/PROBATION."
            ),
        )


class TestPreResolvePiiIdentifiers(unittest.TestCase):
    """Tests for pre_resolve_pii_identifiers, which looks up the PII doc's
    emails and ID-like values before the agent starts."""

    STATE_CODE = StateCode.US_MI
    PII_TEXT = (
        "#88494 OBT-12345\n"
        "Supervisor: Jane Testerson (jtesterson@example.gov)\n"
        "Client DOC: 0012345, seen 2026-10-19 at unit 4B\n"
        "Count was off by 2026"
    )

    def setUp(self) -> None:
        self.ctx = run_pg.DiagnosisContext()

    def _pre_resolve(self) -> run_pg.ResolvedPiiIdentifiers:
        return run_pg.pre_resolve_pii_identifiers(
            pii_text=self.PII_TEXT,
            ticket_identifiers={"88494", "OBT-12345"},
            state_code=self.STATE_CODE,
            bq_project="recidiviz-staging",
            ctx=self.ctx,
        )

    def test_looks_up_only_emails_and_id_like_values(self) -> None:
        with mock.patch.object(
            run_pg, "_find_person_rows", return_value=[]
        ) as mock_person, mock.patch.object(
            run_pg, "_query_staff_rows", return_value=[]
        ) as mock_staff:
            self._pre_resolve()

        self.assertEqual(["0012345"], mock_person.call_args.kwargs["external_ids"])
        self.assertEqual(
            "Issue #88494 (Linear OBT-12345)",
            self.ctx.scrub_known_pii("Issue #88494 (Linear OBT-12345)"),
        )
        self.assertEqual(
            ["jtesterson@example.gov", "0012345"],
            mock_staff.call_args.kwargs["staff_identifiers"],
        )

    def test_a_hyphenated_id_is_looked_up_whole_and_by_piece(self) -> None:
        self.assertEqual(
            # EMP-00042 has the shape of a Linear issue ID, so it isn't split.
            {"01234567", "Doe-123456", "123456", "EMP-00042"},
            run_pg.extract_id_like_values(
                pii_text=(
                    "TDCJ 01234567; Doe-123456; staff EMP-00042; "
                    "seen 2026-10-19; ticket OBT-12345"
                ),
                ticket_identifiers={"OBT-12345"},
            ),
        )

    def test_an_id_ending_a_sentence_is_extracted(self) -> None:
        self.assertEqual(
            {"0012345"},
            run_pg.extract_id_like_values(
                pii_text="Client ID: 0012345. Seen at unit.example.4B",
                ticket_identifiers=set(),
            ),
        )

    def test_emails_are_registered_for_redaction(self) -> None:
        with mock.patch.object(
            run_pg, "_find_person_rows", return_value=[]
        ), mock.patch.object(run_pg, "_query_staff_rows", return_value=[]):
            run_pg.pre_resolve_pii_identifiers(
                pii_text="Supervisor: jtesterson@example.gov",
                ticket_identifiers=set(),
                state_code=self.STATE_CODE,
                bq_project="recidiviz-staging",
                ctx=self.ctx,
            )

        self.assertEqual(
            f"Email {run_pg.PII_REDACTION_MARKER}",
            self.ctx.scrub_known_pii("Email jtesterson@example.gov"),
        )

    def test_a_linear_issue_id_is_never_split(self) -> None:
        # The ticket's own Linear ID can't always be resolved, and its number
        # alone can be an unrelated client's ID.
        self.assertEqual(
            {"OBT-54321", "PG-123456"},
            run_pg.extract_id_like_values(
                pii_text="Related: OBT-54321 and PG-123456", ticket_identifiers=set()
            ),
        )

    def test_a_match_resolves_and_is_listed(self) -> None:
        person_row = bigquery.table.Row(
            (487200000000000001, "0012345", "US_MI_DOC", "US_MI"),
            {"person_id": 0, "external_id": 1, "id_type": 2, "state_code": 3},
        )
        with mock.patch.object(
            run_pg, "_find_person_rows", return_value=[person_row]
        ), mock.patch.object(run_pg, "_query_staff_rows", return_value=[]):
            resolved = self._pre_resolve()

        self.assertEqual({487200000000000001}, resolved.person_ids)
        self.assertEqual(set(), resolved.staff_ids)
        self.assertIn("487200000000000001", resolved.to_prompt_section())
        self.assertTrue(self.ctx.person_ids_resolved)
        self.assertFalse(self.ctx.staff_ids_resolved)
        self.assertEqual(
            f"ID {run_pg.PII_REDACTION_MARKER}",
            self.ctx.scrub_known_pii("ID 0012345"),
        )

    def test_no_match_resolves_nobody(self) -> None:
        with mock.patch.object(
            run_pg, "_find_person_rows", return_value=[]
        ), mock.patch.object(run_pg, "_query_staff_rows", return_value=[]):
            resolved = self._pre_resolve()

        self.assertIn("None of them matched.", resolved.to_prompt_section())
        self.assertFalse(self.ctx.person_ids_resolved)
        self.assertFalse(self.ctx.staff_ids_resolved)


class TestLookUpIdsByName(unittest.TestCase):
    """Tests for look_up_ids_by_name, for PII docs that only give names."""

    STATE_CODE = StateCode.US_MI
    NAMES = [
        {"given_names": "Jane", "surname": "Testerson"},
        {"given_names": "Sam", "surname": "Examplar"},
        {"given_names": "Quinn", "surname": "Nobodyfound"},
    ]

    def setUp(self) -> None:
        self.ctx = run_pg.DiagnosisContext()

    @staticmethod
    def _row(name_index: int, n_matches: int, candidates: str) -> bigquery.table.Row:
        return bigquery.table.Row(
            (name_index, n_matches, candidates),
            {"name_index": 0, "n_matches": 1, "candidates": 2},
        )

    def _look_up(self, names: list[dict[str, str]]) -> str:
        return run_pg.look_up_ids_by_name(
            names, self.STATE_CODE, "recidiviz-staging", self.ctx
        )

    def test_a_unique_staff_match_resolves_staff(self) -> None:
        rows = [
            self._row(0, 1, "staff:261400000000000123"),
            self._row(1, 2, "client:487200000000000001, staff:261400000000000456"),
        ]
        with mock.patch.object(run_pg, "_query_name_match_rows", return_value=rows):
            result = self._look_up(self.NAMES)

        self.assertEqual(
            "name_index | n_matches | candidates\n"
            "0 | 1 | staff:261400000000000123\n"
            "1 | 2 | client:487200000000000001, staff:261400000000000456\n"
            "2 | 0 |",
            result,
        )
        self.assertTrue(self.ctx.staff_ids_resolved)
        self.assertFalse(self.ctx.person_ids_resolved)

    def test_an_ambiguous_name_resolves_nobody(self) -> None:
        rows = [self._row(0, 2, "client:487200000000000001, client:487200000000000002")]
        with mock.patch.object(run_pg, "_query_name_match_rows", return_value=rows):
            self._look_up(self.NAMES[:1])

        self.assertFalse(self.ctx.staff_ids_resolved)
        self.assertFalse(self.ctx.person_ids_resolved)

    def test_the_names_are_registered_for_redaction(self) -> None:
        with mock.patch.object(run_pg, "_query_name_match_rows", return_value=[]):
            self._look_up(self.NAMES[:1])

        self.assertEqual(
            f"{run_pg.PII_REDACTION_MARKER} {run_pg.PII_REDACTION_MARKER}",
            self.ctx.scrub_known_pii("jane TESTERSON"),
        )

    def test_incomplete_names_are_not_queried(self) -> None:
        with mock.patch.object(run_pg, "_query_name_match_rows") as mock_query:
            result = self._look_up([{"given_names": " ", "surname": "Testerson"}])

        mock_query.assert_not_called()
        self.assertIn("No names to look up", result)


class TestRunAgentReadsPiiFirst(unittest.TestCase):
    """Tests for the PII steps run_agent takes before the agent loop."""

    def _run_agent(self, ctx: run_pg.DiagnosisContext) -> run_pg.AgentResult:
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
            side_effect=run_pg.PIINotFoundError("No PII found for issue 88494"),
        ):
            result = self._run_agent(run_pg.DiagnosisContext())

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
        ctx = run_pg.DiagnosisContext()
        with mock.patch.object(
            run_pg, "fetch_pii_for_issue", return_value="Supervisor: Jane Testerson"
        ), mock.patch.object(
            run_pg,
            "pre_resolve_pii_identifiers",
            return_value=run_pg.ResolvedPiiIdentifiers(
                email_count=0, id_like_value_count=1, person_rows=[], staff_rows=[]
            ),
        ):
            self._run_agent(ctx)

        user_message = mock_loop.call_args.kwargs["user_message"]
        self.assertIn("Supervisor: Jane Testerson", user_message)
        self.assertIn("## Identifiers resolved from the PII doc", user_message)
        self.assertIn("**Filed:** 2026-10-19", user_message)
        # The PII is in the message, but it must not count as public text.
        self.assertNotIn("testerson", ctx.public_words)


class TestLookUpStaffIds(unittest.TestCase):
    """Tests for look_up_staff_ids, which resolves a staff-only ticket's PII so
    the guard in main() lets its diagnosis through."""

    STATE_CODE = StateCode.US_MI
    BQ_PROJECT = "recidiviz-staging"
    STAFF_EMAIL = "Officer.Example@michigan.gov"
    STAFF_ID = 261400000000000123

    def setUp(self) -> None:
        self.ctx = run_pg.DiagnosisContext()

    def _look_up(self, staff_identifiers: list[str]) -> str:
        return run_pg.look_up_staff_ids(
            staff_identifiers, self.STATE_CODE, self.BQ_PROJECT, self.ctx
        )

    def test_a_match_resolves_staff_but_not_person(self) -> None:
        row = bigquery.table.Row(
            (self.STAFF_ID, self.STATE_CODE.value),
            {"staff_id": 0, "state_code": 1},
        )
        with mock.patch.object(
            run_pg, "_query_staff_rows", return_value=[row]
        ) as mock_query:
            result = self._look_up([f"  {self.STAFF_EMAIL} "])

        self.assertEqual(
            [self.STAFF_EMAIL], mock_query.call_args.kwargs["staff_identifiers"]
        )
        self.assertIn(str(self.STAFF_ID), result)
        self.assertTrue(self.ctx.staff_ids_resolved)
        self.assertFalse(self.ctx.person_ids_resolved)
        # Registered without the padding, so the bare email is scrubbed.
        self.assertEqual(
            f"Reported by {run_pg.PII_REDACTION_MARKER}.",
            self.ctx.scrub_known_pii(f"Reported by {self.STAFF_EMAIL}."),
        )

    def test_the_identifiers_are_registered_for_redaction(self) -> None:
        with mock.patch.object(run_pg, "_query_staff_rows", return_value=[]):
            with self.assertRaises(run_pg.StaffIDLookupError):
                self._look_up([self.STAFF_EMAIL])

        self.assertEqual(
            f"Reported by {run_pg.PII_REDACTION_MARKER}.",
            self.ctx.scrub_known_pii(f"Reported by {self.STAFF_EMAIL}."),
        )

    def test_a_miss_raises_without_naming_the_identifiers(self) -> None:
        # The message is surfaced verbatim in a public GitHub comment.
        with mock.patch.object(run_pg, "_query_staff_rows", return_value=[]):
            with self.assertRaises(run_pg.StaffIDLookupError) as raised:
                self._look_up([self.STAFF_EMAIL])

        self.assertNotIn(self.STAFF_EMAIL, str(raised.exception))
        self.assertIn(self.STATE_CODE.value, str(raised.exception))
        self.assertFalse(self.ctx.staff_ids_resolved)

    def test_blank_identifiers_raise_without_querying(self) -> None:
        with mock.patch.object(run_pg, "_query_staff_rows") as mock_query:
            with self.assertRaises(run_pg.StaffIDLookupError):
                self._look_up(["", "   "])

        mock_query.assert_not_called()


class TestLoadRuntimeConfigStateCode(unittest.TestCase):
    """Tests how _load_runtime_config reads the ticket's Region label state code.

    .github/workflows/pg-diagnosis.yml forwards it as STATE_CODE. It's optional:
    manual runs and tickets labeled for more than one state send nothing.
    """

    # pylint: disable=protected-access  # tests a module-private helper

    _BASE_ENV = {"GCP_PROJECT_ID": "recidiviz-staging", "BUILD_ID": "test-build"}

    def _config(self, state_code: str) -> run_pg.RuntimeConfig:
        with mock.patch.dict(
            os.environ, {**self._BASE_ENV, "STATE_CODE": state_code}, clear=True
        ):
            return run_pg._load_runtime_config()

    def test_parses_state_code(self) -> None:
        self.assertEqual(StateCode.US_TX, self._config("US_TX").labeled_state_code)

    def test_lowercase_state_code_is_normalized(self) -> None:
        self.assertEqual(StateCode.US_TX, self._config("us_tx").labeled_state_code)

    def test_absent_state_code_is_none(self) -> None:
        with mock.patch.dict(os.environ, self._BASE_ENV, clear=True):
            self.assertIsNone(run_pg._load_runtime_config().labeled_state_code)

    def test_empty_state_code_is_none(self) -> None:
        self.assertIsNone(self._config("").labeled_state_code)

    def test_unparseable_state_code_degrades_to_none(self) -> None:
        # A mistyped label shouldn't kill a run that used to work.
        # assertLogs misses this when Alembic's fileConfig, run by migration tests
        # in the same worker, has already disabled the module logger.
        with mock.patch.object(run_pg, "logger") as mock_logger:
            self.assertIsNone(self._config("US_PO").labeled_state_code)
        mock_logger.warning.assert_called_once_with(
            "Ignoring unparseable STATE_CODE=[%s]", "US_PO"
        )


def _mock_client_reporting(
    reported_state_code: str | None, *, stop_reason: str = "end_turn"
) -> mock.MagicMock:
    """Returns a Claude client stub whose model reports reported_state_code."""
    text_block = mock.MagicMock(
        type="text", text=json.dumps({"state_code": reported_state_code})
    )
    mock_client = mock.MagicMock()
    mock_client.messages.create.return_value = mock.MagicMock(
        content=[text_block], stop_reason=stop_reason
    )
    return mock_client


class TestDetermineStateCode(unittest.TestCase):
    """Tests determine_state_code, which settles the ticket's state before the agent runs."""

    def _determine(
        self,
        labeled_state_code: StateCode | None,
        mock_client: mock.MagicMock,
    ) -> StateCode:
        return run_pg.determine_state_code(
            labeled_state_code=labeled_state_code,
            issue_title="[US_PO] Client missing from caseload",
            issue_body=_BODY_WITHOUT_BANNER,
            client=mock_client,
        )

    def test_region_label_wins_without_asking_the_model(self) -> None:
        # On issue #99565 the title read [US_PO] (the officer's role typed into
        # the state bracket), but the Region label had the right state.
        mock_client = _mock_client_reporting("US_TX")
        self.assertEqual(StateCode.US_TX, self._determine(StateCode.US_TX, mock_client))
        mock_client.messages.create.assert_not_called()

    def test_idaho_label_maps_to_us_ix(self) -> None:
        self.assertEqual(
            StateCode.US_IX,
            self._determine(StateCode.US_ID, _mock_client_reporting(None)),
        )

    def test_forbidden_label_raises(self) -> None:
        with self.assertRaisesRegex(run_pg.ForbiddenStateError, "US_ME"):
            self._determine(StateCode.US_ME, _mock_client_reporting(None))

    def test_asks_the_model_when_there_is_no_label(self) -> None:
        mock_client = _mock_client_reporting("US_TX")
        self.assertEqual(StateCode.US_TX, self._determine(None, mock_client))
        mock_client.messages.create.assert_called_once()

    def test_idaho_model_answer_maps_to_us_ix(self) -> None:
        self.assertEqual(
            StateCode.US_IX, self._determine(None, _mock_client_reporting("US_ID"))
        )

    def test_forbidden_model_answer_raises(self) -> None:
        with self.assertRaisesRegex(run_pg.ForbiddenStateError, "US_CA"):
            self._determine(None, _mock_client_reporting("US_CA"))

    def test_model_finding_no_state_raises(self) -> None:
        with self.assertRaises(run_pg.StateCodeUndeterminedError):
            self._determine(None, _mock_client_reporting(None))

    def test_model_stopping_before_answering_raises(self) -> None:
        with self.assertRaisesRegex(
            run_pg.StateCodeUndeterminedError, r"\[max_tokens\]"
        ):
            self._determine(
                None, _mock_client_reporting(None, stop_reason="max_tokens")
            )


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
        return_value=run_pg.FetchedIssueContent(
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
        mock.MagicMock(return_value=_mock_client_reporting("US_ME")),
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
        mock.MagicMock(return_value=_mock_client_reporting(None)),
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
