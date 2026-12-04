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
"""Tests for pg_ticket_diagnosis/pii_identifier_resolution.py."""
import unittest
from unittest import mock

from google.cloud import bigquery

from recidiviz.common.constants.states import StateCode
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis import (
    pii_identifier_resolution,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_context import (
    DiagnosisContext,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_failure import (
    PersonIDLookupError,
    StaffIDLookupError,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_identifier_resolution import (
    ResolvedPiiIdentifiers,
    extract_id_like_values,
    look_up_ids_by_name,
    look_up_person_ids,
    look_up_staff_ids,
    pre_resolve_pii_identifiers,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_scrubbing import (
    PII_REDACTION_MARKER,
)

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
        self.ctx = DiagnosisContext()

    def _look_up(self, external_ids: list[str]) -> str:
        return look_up_person_ids(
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
            pii_identifier_resolution,
            "_query_person_external_id_rows",
            side_effect=[[], [row]],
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
            pii_identifier_resolution,
            "_query_person_external_id_rows",
            return_value=[row],
        ) as mock_query:
            look_up_person_ids(["0123456"], StateCode.US_MI, self.BQ_PROJECT, self.ctx)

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
            pii_identifier_resolution,
            "_query_person_external_id_rows",
            return_value=rows,
        ):
            result = self._look_up([self.UNPADDED_ID])

        self.assertIn("487200000000000001", result)
        self.assertIn("487200000000000002", result)

    def test_a_genuine_miss_still_raises(self) -> None:
        with mock.patch.object(
            pii_identifier_resolution, "_query_person_external_id_rows", return_value=[]
        ) as mock_query:
            with self.assertRaises(PersonIDLookupError):
                self._look_up([self.UNPADDED_ID])

        # Both passes ran before giving up.
        self.assertEqual([False, True], self._passes(mock_query))
        self.assertFalse(self.ctx.person_ids_resolved)

    def test_the_failure_message_omits_the_ids_themselves(self) -> None:
        # It is surfaced verbatim in a public GitHub comment.
        with mock.patch.object(
            pii_identifier_resolution, "_query_person_external_id_rows", return_value=[]
        ):
            with self.assertRaises(PersonIDLookupError) as raised:
                self._look_up([self.UNPADDED_ID])

        self.assertNotIn(self.UNPADDED_ID, str(raised.exception))
        self.assertIn(self.STATE_CODE.value, str(raised.exception))

    def test_blank_ids_raise_without_querying(self) -> None:
        with mock.patch.object(
            pii_identifier_resolution, "_query_person_external_id_rows"
        ) as mock_query:
            with self.assertRaises(PersonIDLookupError):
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
            pii_identifier_resolution,
            "_query_person_external_id_rows",
            side_effect=[[], [row]],
        ):
            self._look_up([self.UNPADDED_ID])

        self.assertIn(self.UNPADDED_ID, self.ctx.redactor.known_external_ids)
        self.assertIn(self.STORED_ID, self.ctx.redactor.known_external_ids)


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
        self.ctx = DiagnosisContext()

    def _pre_resolve(self) -> ResolvedPiiIdentifiers:
        return pre_resolve_pii_identifiers(
            pii_text=self.PII_TEXT,
            ticket_identifiers={"88494", "OBT-12345"},
            state_code=self.STATE_CODE,
            bq_project="recidiviz-staging",
            ctx=self.ctx,
        )

    def test_looks_up_only_emails_and_id_like_values(self) -> None:
        with mock.patch.object(
            pii_identifier_resolution, "_find_person_rows", return_value=[]
        ) as mock_person, mock.patch.object(
            pii_identifier_resolution, "_query_staff_rows", return_value=[]
        ) as mock_staff:
            self._pre_resolve()

        self.assertEqual(["0012345"], mock_person.call_args.kwargs["external_ids"])
        self.assertEqual(
            "Issue #88494 (Linear OBT-12345)",
            self.ctx.redactor.scrub_known_pii("Issue #88494 (Linear OBT-12345)"),
        )
        self.assertEqual(
            ["jtesterson@example.gov", "0012345"],
            mock_staff.call_args.kwargs["staff_identifiers"],
        )

    def test_a_hyphenated_id_is_looked_up_whole_and_by_piece(self) -> None:
        self.assertEqual(
            # EMP-00042 has the shape of a Linear issue ID, so it isn't split.
            {"01234567", "Doe-123456", "123456", "EMP-00042"},
            extract_id_like_values(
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
            extract_id_like_values(
                pii_text="Client ID: 0012345. Seen at unit.example.4B",
                ticket_identifiers=set(),
            ),
        )

    def test_emails_are_registered_for_redaction(self) -> None:
        with mock.patch.object(
            pii_identifier_resolution, "_find_person_rows", return_value=[]
        ), mock.patch.object(
            pii_identifier_resolution, "_query_staff_rows", return_value=[]
        ):
            pre_resolve_pii_identifiers(
                pii_text="Supervisor: jtesterson@example.gov",
                ticket_identifiers=set(),
                state_code=self.STATE_CODE,
                bq_project="recidiviz-staging",
                ctx=self.ctx,
            )

        self.assertEqual(
            f"Email {PII_REDACTION_MARKER}",
            self.ctx.redactor.scrub_known_pii("Email jtesterson@example.gov"),
        )

    def test_a_linear_issue_id_is_never_split(self) -> None:
        # The ticket's own Linear ID can't always be resolved, and its number
        # alone can be an unrelated client's ID.
        self.assertEqual(
            {"OBT-54321", "PG-123456"},
            extract_id_like_values(
                pii_text="Related: OBT-54321 and PG-123456", ticket_identifiers=set()
            ),
        )

    def test_a_match_resolves_and_is_listed(self) -> None:
        person_row = bigquery.table.Row(
            (487200000000000001, "0012345", "US_MI_DOC", "US_MI"),
            {"person_id": 0, "external_id": 1, "id_type": 2, "state_code": 3},
        )
        with mock.patch.object(
            pii_identifier_resolution, "_find_person_rows", return_value=[person_row]
        ), mock.patch.object(
            pii_identifier_resolution, "_query_staff_rows", return_value=[]
        ):
            resolved = self._pre_resolve()

        self.assertEqual({487200000000000001}, resolved.person_ids)
        self.assertEqual(set(), resolved.staff_ids)
        self.assertIn("487200000000000001", resolved.to_prompt_section())
        self.assertTrue(self.ctx.person_ids_resolved)
        self.assertFalse(self.ctx.staff_ids_resolved)
        self.assertEqual(
            f"ID {PII_REDACTION_MARKER}",
            self.ctx.redactor.scrub_known_pii("ID 0012345"),
        )

    def test_no_match_resolves_nobody(self) -> None:
        with mock.patch.object(
            pii_identifier_resolution, "_find_person_rows", return_value=[]
        ), mock.patch.object(
            pii_identifier_resolution, "_query_staff_rows", return_value=[]
        ):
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
        self.ctx = DiagnosisContext()

    @staticmethod
    def _row(name_index: int, n_matches: int, candidates: str) -> bigquery.table.Row:
        return bigquery.table.Row(
            (name_index, n_matches, candidates),
            {"name_index": 0, "n_matches": 1, "candidates": 2},
        )

    def _look_up(self, names: list[dict[str, str]]) -> str:
        return look_up_ids_by_name(
            names, self.STATE_CODE, "recidiviz-staging", self.ctx
        )

    def test_a_unique_staff_match_resolves_staff(self) -> None:
        rows = [
            self._row(0, 1, "staff:261400000000000123"),
            self._row(1, 2, "client:487200000000000001, staff:261400000000000456"),
        ]
        with mock.patch.object(
            pii_identifier_resolution, "_query_name_match_rows", return_value=rows
        ):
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
        with mock.patch.object(
            pii_identifier_resolution, "_query_name_match_rows", return_value=rows
        ):
            self._look_up(self.NAMES[:1])

        self.assertFalse(self.ctx.staff_ids_resolved)
        self.assertFalse(self.ctx.person_ids_resolved)

    def test_the_names_are_registered_for_redaction(self) -> None:
        with mock.patch.object(
            pii_identifier_resolution, "_query_name_match_rows", return_value=[]
        ):
            self._look_up(self.NAMES[:1])

        self.assertEqual(
            f"{PII_REDACTION_MARKER} {PII_REDACTION_MARKER}",
            self.ctx.redactor.scrub_known_pii("jane TESTERSON"),
        )

    def test_incomplete_names_are_not_queried(self) -> None:
        with mock.patch.object(
            pii_identifier_resolution, "_query_name_match_rows"
        ) as mock_query:
            result = self._look_up([{"given_names": " ", "surname": "Testerson"}])

        mock_query.assert_not_called()
        self.assertIn("No names to look up", result)


class TestLookUpStaffIds(unittest.TestCase):
    """Tests for look_up_staff_ids, which resolves a staff-only ticket's PII so
    the guard in main() lets its diagnosis through."""

    STATE_CODE = StateCode.US_MI
    BQ_PROJECT = "recidiviz-staging"
    STAFF_EMAIL = "Officer.Example@michigan.gov"
    STAFF_ID = 261400000000000123

    def setUp(self) -> None:
        self.ctx = DiagnosisContext()

    def _look_up(self, staff_identifiers: list[str]) -> str:
        return look_up_staff_ids(
            staff_identifiers, self.STATE_CODE, self.BQ_PROJECT, self.ctx
        )

    def test_a_match_resolves_staff_but_not_person(self) -> None:
        row = bigquery.table.Row(
            (self.STAFF_ID, self.STATE_CODE.value),
            {"staff_id": 0, "state_code": 1},
        )
        with mock.patch.object(
            pii_identifier_resolution, "_query_staff_rows", return_value=[row]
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
            f"Reported by {PII_REDACTION_MARKER}.",
            self.ctx.redactor.scrub_known_pii(f"Reported by {self.STAFF_EMAIL}."),
        )

    def test_the_identifiers_are_registered_for_redaction(self) -> None:
        with mock.patch.object(
            pii_identifier_resolution, "_query_staff_rows", return_value=[]
        ):
            with self.assertRaises(StaffIDLookupError):
                self._look_up([self.STAFF_EMAIL])

        self.assertEqual(
            f"Reported by {PII_REDACTION_MARKER}.",
            self.ctx.redactor.scrub_known_pii(f"Reported by {self.STAFF_EMAIL}."),
        )

    def test_a_miss_raises_without_naming_the_identifiers(self) -> None:
        # The message is surfaced verbatim in a public GitHub comment.
        with mock.patch.object(
            pii_identifier_resolution, "_query_staff_rows", return_value=[]
        ):
            with self.assertRaises(StaffIDLookupError) as raised:
                self._look_up([self.STAFF_EMAIL])

        self.assertNotIn(self.STAFF_EMAIL, str(raised.exception))
        self.assertIn(self.STATE_CODE.value, str(raised.exception))
        self.assertFalse(self.ctx.staff_ids_resolved)

    def test_blank_identifiers_raise_without_querying(self) -> None:
        with mock.patch.object(
            pii_identifier_resolution, "_query_staff_rows"
        ) as mock_query:
            with self.assertRaises(StaffIDLookupError):
                self._look_up(["", "   "])

        mock_query.assert_not_called()
