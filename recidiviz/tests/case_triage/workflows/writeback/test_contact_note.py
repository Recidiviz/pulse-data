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
"""Tests for the generic contact code logic."""

from typing import Annotated, Union
from unittest import TestCase

import freezegun
from pydantic import Discriminator, TypeAdapter, ValidationError

from recidiviz.case_triage.workflows.writeback.contact_note import (
    author_line,
    name_in_title_case,
)
from recidiviz.case_triage.workflows.writeback.us_az_contact_note import (
    UsAzContactNoteRequestData,
)
from recidiviz.case_triage.workflows.writeback.us_co_contact_note import (
    UsCoContactNoteRequestData,
)
from recidiviz.case_triage.workflows.writeback.us_tn_contact_note import (
    UsTnContactNoteRequestData,
)

ContactNoteRequest = Annotated[
    Union[
        UsTnContactNoteRequestData,
        UsCoContactNoteRequestData,
        UsAzContactNoteRequestData,
    ],
    Discriminator("state_code"),
]
_contact_note_adapter: TypeAdapter = TypeAdapter(ContactNoteRequest)


class TestContactNoteDiscriminatedUnion(TestCase):
    """Tests for the discriminated union dispatch via state_code."""

    def test_dispatches_to_tn(self) -> None:
        data = _contact_note_adapter.validate_python(
            {
                "stateCode": "US_TN",
                "personExternalId": "123",
                "personExternalIdType": "US_TN_DOC",
                "staffId": "456",
                "staffIdType": "US_TN_STAFF_TOMIS",
                "contactNoteDateTime": "2026-01-15T10:00:00",
                "contactTypeCodes": ["TEPE"],
                "contactNote": {"1": ["line 1"]},
            }
        )
        self.assertIsInstance(data, UsTnContactNoteRequestData)
        self.assertEqual(data.state_code, "US_TN")

    def test_dispatches_to_tn_non_tepe(self) -> None:
        data = _contact_note_adapter.validate_python(
            {
                "stateCode": "US_TN",
                "personExternalId": "123",
                "personExternalIdType": "US_TN_DOC",
                "staffId": "456",
                "staffIdType": "US_TN_STAFF_TOMIS",
                "contactNoteDateTime": "2026-01-15T10:00:00",
                "contactTypeCodes": ["REIO"],
                "contactNote": {"1": ["line 1"]},
                "contactNoteId": "contact-note-id",
            }
        )
        self.assertIsInstance(data, UsTnContactNoteRequestData)
        self.assertEqual(data.contact_note_id, "contact-note-id")

    @freezegun.freeze_time("2026-01-15 18:00:00")
    def test_dispatches_to_co(self) -> None:
        data = _contact_note_adapter.validate_python(
            {
                "stateCode": "US_CO",
                "personExternalId": "456",
                "personExternalIdType": "US_CO_OFFENDERID",
                "staffId": "789",
                "staffIdType": "US_CO_PARTYID",
                "contactOffice": "100000001",
                "contactNoteDateTime": "2026-01-15T10:00:00",
                "contactLocation": "OV2",
                "contactMethod": "2",
                "contactDurationMinutes": 30,
                "noteBody": "some note",
            }
        )
        self.assertIsInstance(data, UsCoContactNoteRequestData)
        self.assertEqual(data.state_code, "US_CO")

    def test_dispatches_to_az(self) -> None:
        data = _contact_note_adapter.validate_python(
            {
                "stateCode": "US_AZ",
                "personExternalId": "123456",
                "personExternalIdType": "US_AZ_ADC_NUMBER",
                "staffId": "789",
                "staffIdType": "US_AZ_PERSON_ID",
                "contactNoteDateTime": "2026-01-15T10:00:00",
                "contactCodes": ["Face to Face"],
                "noteType": "Field Visit",
                "noteBody": "some note",
            }
        )
        self.assertIsInstance(data, UsAzContactNoteRequestData)
        self.assertEqual(data.state_code, "US_AZ")

    def test_unknown_state_code_raises(self) -> None:
        with self.assertRaises(ValidationError):
            _contact_note_adapter.validate_python(
                {
                    "stateCode": "US_XX",
                    "personExternalId": "123",
                    "staffId": "456",
                    "contactNoteDateTime": "2026-01-15T10:00:00",
                    "noteBody": "some note",
                }
            )

    def test_missing_state_code_raises(self) -> None:
        with self.assertRaises(ValidationError):
            _contact_note_adapter.validate_python(
                {
                    "personExternalId": "123",
                    "staffId": "456",
                    "contactNoteDateTime": "2026-01-15T10:00:00",
                    "noteBody": "some note",
                }
            )


class TestAuthorLine(TestCase):
    """Tests for author_line."""

    def test_first_initial_and_surname(self) -> None:
        self.assertEqual(
            "\n\nEntered via Recidiviz by J. Smith",
            author_line(given_names="Jane Marie", surname="Smith"),
        )

    def test_no_given_names_uses_surname_alone(self) -> None:
        self.assertEqual(
            "\n\nEntered via Recidiviz by Smith",
            author_line(given_names="", surname="Smith"),
        )

    def test_all_caps_name_is_title_cased(self) -> None:
        self.assertEqual(
            "\n\nEntered via Recidiviz by J. Smith",
            author_line(given_names="JANE", surname="SMITH"),
        )

    def test_no_surname_names_no_one(self) -> None:
        self.assertEqual(
            "\n\nEntered via Recidiviz",
            author_line(given_names="Jane", surname=" "),
        )


class TestNameInTitleCase(TestCase):
    """Tests for name_in_title_case."""

    def test_all_caps(self) -> None:
        self.assertEqual("Garcia Lopez", name_in_title_case("GARCIA LOPEZ"))

    def test_all_lowercase(self) -> None:
        self.assertEqual("Garcia Lopez", name_in_title_case("garcia lopez"))

    def test_hyphen_and_apostrophe(self) -> None:
        self.assertEqual("Smith-O'Brien", name_in_title_case("SMITH-O'BRIEN"))

    def test_mc_prefix(self) -> None:
        self.assertEqual("McDonald", name_in_title_case("MCDONALD"))

    def test_mixed_case_is_unchanged(self) -> None:
        self.assertEqual("DeLuca", name_in_title_case("DeLuca"))
