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
"""Tests for pg_ticket_diagnosis/pii_doc_fetching.py."""
import datetime
import unittest
from unittest import mock

from recidiviz.github.github_issue import GithubIssue
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis import pii_doc_fetching
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_context import (
    DiagnosisContext,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_failure import (
    PIIFetchError,
    PIINotFoundError,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_doc_fetching import (
    GITHUB_PII_DOC_ID,
    PII_DOC_LOOKUP_ATTEMPTS,
    SHARED_PII_DOC_LABEL,
    TICKET_PII_DOC_LABEL,
    fetch_issue_content,
    fetch_pii_for_issue,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_scrubbing import (
    PII_REDACTION_MARKER,
)

_MODULE = pii_doc_fetching.__name__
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
        content = fetch_issue_content(_ISSUE)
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
        content = fetch_issue_content(_ISSUE)
        self.assertIsNone(content.pii_doc_id)
        # The body still comes back, so a pre-cutover ticket is still diagnosable
        # off the shared go/github-pii doc.
        self.assertEqual(content.body, _BODY_WITHOUT_BANNER)
        self.assertEqual(get_issue.call_count, PII_DOC_LOOKUP_ATTEMPTS)
        # Sleeps between attempts, not after the last one.
        self.assertEqual(mock_sleep.call_count, PII_DOC_LOOKUP_ATTEMPTS - 1)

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
        content = fetch_issue_content(_ISSUE)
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
            fetch_issue_content(_ISSUE)

    @mock.patch(f"{_MODULE}.time.sleep")
    @mock.patch(f"{_MODULE}.github_helperbot_client")
    def test_missing_title_and_body_are_treated_as_empty(
        self, mock_client: mock.MagicMock, _mock_sleep: mock.MagicMock
    ) -> None:
        # PyGithub returns None for an issue filed with an empty body.
        self._mock_get_issue(mock_client).return_value = mock.MagicMock(
            title=None, body=None
        )
        content = fetch_issue_content(_ISSUE)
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
        self.ctx = DiagnosisContext()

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
            if doc_id == GITHUB_PII_DOC_ID:
                return _doc_from_lines(shared or [])
            return _doc_from_lines(ticket or [])

        return mock.MagicMock(side_effect=fetch)

    def _fetch(self, pii_doc_id: str | None, linear_id: str | None = None) -> str:
        return fetch_pii_for_issue(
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
        with mock.patch.object(
            pii_doc_fetching, "_fetch_doc", self._docs(ticket=lines)
        ):
            pii = self._fetch(_DOC_ID)
        self.assertIn("\n".join(lines), pii)
        self.assertIn(TICKET_PII_DOC_LABEL, pii)
        self.assertTrue(self.ctx.pii_fetched)

    def test_reads_both_docs_when_both_have_content(self) -> None:
        with mock.patch.object(
            pii_doc_fetching,
            "_fetch_doc",
            self._docs(ticket=["TDCJ: TEST-CLIENT-ID-3"], shared=self.SHARED_DOC),
        ):
            pii = self._fetch(_DOC_ID)
        self.assertIn(TICKET_PII_DOC_LABEL, pii)
        self.assertIn(SHARED_PII_DOC_LABEL, pii)
        self.assertIn("TDCJ: TEST-CLIENT-ID-3", pii)
        self.assertIn("TEST-CLIENT-ID-1", pii)
        # The next ticket's section must not bleed in.
        self.assertNotIn("someone else", pii)

    def test_shared_doc_rescues_an_unfilled_ticket_doc(self) -> None:
        # The issue #95175 shape: the ticket has its own doc but nobody filled it
        # in, while the reporter did write the client's ID into the shared doc.
        # Picking one source would drop the only usable ID we have.
        with mock.patch.object(
            pii_doc_fetching,
            "_fetch_doc",
            self._docs(ticket=self.UNFILLED_TICKET_DOC, shared=self.SHARED_DOC),
        ):
            pii = self._fetch(_DOC_ID)
        self.assertIn("TEST-CLIENT-ID-1", pii)

    def test_reads_shared_doc_without_a_doc_id(self) -> None:
        with mock.patch.object(
            pii_doc_fetching, "_fetch_doc", self._docs(shared=self.SHARED_DOC)
        ) as mock_fetch_doc:
            pii = self._fetch(None)
        self.assertIn("TEST-CLIENT-ID-1", pii)
        # With no per-ticket doc there is only one fetch to make.
        self.assertEqual(mock_fetch_doc.call_count, 1)

    def test_raises_when_neither_source_has_anything(self) -> None:
        with mock.patch.object(
            pii_doc_fetching,
            "_fetch_doc",
            self._docs(ticket=[], shared=["#99999", "Resident/Client: 12345"]),
        ):
            with self.assertRaisesRegex(PIINotFoundError, "No PII found"):
                self._fetch(_DOC_ID)
        self.assertFalse(self.ctx.pii_fetched)

    def test_header_only_shared_section_counts_as_nothing(self) -> None:
        with mock.patch.object(
            pii_doc_fetching,
            "_fetch_doc",
            self._docs(shared=["#88494", "", "#OBT-36212"]),
        ):
            with self.assertRaisesRegex(PIINotFoundError, "No PII found"):
                self._fetch(None)

    def test_one_source_failing_does_not_hide_the_other(self) -> None:
        # A 403 on the per-ticket doc must not lose a usable shared-doc entry.
        def fetch(  # pylint: disable=unused-argument
            *, doc_id: str, sa_email: str
        ) -> dict:
            if doc_id == GITHUB_PII_DOC_ID:
                return _doc_from_lines(self.SHARED_DOC)
            raise PIIFetchError("403 on the per-ticket doc")

        with mock.patch.object(pii_doc_fetching, "_fetch_doc", side_effect=fetch):
            pii = self._fetch(_DOC_ID)
        self.assertIn("TEST-CLIENT-ID-1", pii)

    def test_registers_the_names_in_both_docs_for_redaction(self) -> None:
        with mock.patch.object(
            pii_doc_fetching,
            "_fetch_doc",
            self._docs(
                ticket=["Supervisor: Jane Testerson"],
                shared=["#88494", "User: Quentin Examplar"],
            ),
        ):
            self._fetch(_DOC_ID)

        self.assertEqual(
            f"{PII_REDACTION_MARKER} and {PII_REDACTION_MARKER}",
            self.ctx.redactor.scrub_known_pii("Testerson and Examplar"),
        )

    def test_raises_fetch_error_when_every_source_errors(self) -> None:
        with mock.patch.object(
            pii_doc_fetching, "_fetch_doc", side_effect=PIIFetchError("boom")
        ):
            with self.assertRaisesRegex(PIIFetchError, "boom"):
                self._fetch(_DOC_ID)
