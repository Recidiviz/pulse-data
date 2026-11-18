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
"""Tests for the US_AZ contact note request model and writeback executor."""
from datetime import datetime
from unittest import TestCase
from unittest.mock import MagicMock, patch

from pydantic import ValidationError

from recidiviz.case_triage.workflows.writeback.us_az_acis_client import (
    UsAzAcisCredentials,
    UsAzAcisEnvironment,
)
from recidiviz.case_triage.workflows.writeback.us_az_contact_note import (
    UsAzCaseNoteType,
    UsAzContactCode,
    UsAzContactNoteRequestData,
    UsAzContactNoteWritebackExecutor,
    author_line,
    name_in_title_case,
)

MODULE = "recidiviz.case_triage.workflows.writeback.us_az_contact_note"

SECRETS = {
    "workflows_us_az_adc_portal_username": "portal-user",
    "workflows_us_az_adc_portal_password": "portal-pass",
    "workflows_us_az_acis_training_username": "training-acis-user",
    "workflows_us_az_acis_training_password": "training-acis-pass",
}


class TestUsAzContactNoteRequestData(TestCase):
    """Tests for UsAzContactNoteRequestData."""

    def test_parses_frontend_request(self) -> None:
        self.assertEqual(
            UsAzContactNoteRequestData(
                person_external_id="1234567",
                person_external_id_type="US_AZ_ADC_NUMBER",
                staff_id="98765",
                staff_id_type="US_AZ_PERSON_ID",
                contact_note_date_time=datetime(2026, 11, 12, 10, 0, 0),
                contact_codes=[UsAzContactCode.FACE_TO_FACE, UsAzContactCode.RESIDENCE],
                note_type=UsAzCaseNoteType.FIELD_VISIT,
                note_body="Met with client at home.",
            ),
            UsAzContactNoteRequestData.model_validate(
                {
                    "personExternalId": "1234567",
                    "personExternalIdType": "US_AZ_ADC_NUMBER",
                    "staffId": "98765",
                    "staffIdType": "US_AZ_PERSON_ID",
                    "contactNoteDateTime": "2026-11-12T10:00:00",
                    "contactCodes": ["Face to Face", "Residence"],
                    "noteType": "Field Visit",
                    "noteBody": "Met with client at home.",
                }
            ),
        )

    def test_unknown_note_type_raises(self) -> None:
        with self.assertRaises(ValidationError):
            UsAzContactNoteRequestData.model_validate(
                {
                    "personExternalId": "1234567",
                    "personExternalIdType": "US_AZ_ADC_NUMBER",
                    "staffId": "98765",
                    "staffIdType": "US_AZ_PERSON_ID",
                    "contactNoteDateTime": "2026-11-12T10:00:00",
                    "contactCodes": ["Residence"],
                    "noteType": "Home Visit",
                    "noteBody": "Met with client at home.",
                }
            )

    def test_blank_note_body_raises(self) -> None:
        with self.assertRaisesRegex(ValidationError, r"Note body must be non-empty\."):
            UsAzContactNoteRequestData.model_validate(
                {
                    "personExternalId": "1234567",
                    "personExternalIdType": "US_AZ_ADC_NUMBER",
                    "staffId": "98765",
                    "staffIdType": "US_AZ_PERSON_ID",
                    "contactNoteDateTime": "2026-11-12T10:00:00",
                    "contactCodes": ["Residence"],
                    "noteType": "Field Visit",
                    "noteBody": "   ",
                }
            )

    def test_note_body_over_limit_raises(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"Note body has 1901 characters; at most 1900 are allowed, leaving room in "
            r"ACIS's 2000-character limit for the author to be noted\.",
        ):
            UsAzContactNoteRequestData.model_validate(
                {
                    "personExternalId": "1234567",
                    "personExternalIdType": "US_AZ_ADC_NUMBER",
                    "staffId": "98765",
                    "staffIdType": "US_AZ_PERSON_ID",
                    "contactNoteDateTime": "2026-11-12T10:00:00",
                    "contactCodes": ["Residence"],
                    "noteType": "Field Visit",
                    "noteBody": "a" * 1901,
                }
            )


class TestUsAzContactNoteRequestDataWithAuthorName(TestCase):
    """Tests for UsAzContactNoteRequestData.with_author_name."""

    def test_state_user_name_replaces_name_in_request(self) -> None:
        self.assertEqual(
            UsAzContactNoteRequestData(
                person_external_id="1234567",
                person_external_id_type="US_AZ_ADC_NUMBER",
                staff_id="98765",
                staff_id_type="US_AZ_PERSON_ID",
                contact_note_date_time=datetime(2026, 11, 12, 10, 0, 0),
                contact_codes=[UsAzContactCode.RESIDENCE],
                note_type=UsAzCaseNoteType.FIELD_VISIT,
                note_body="Met with client at home.",
                author_given_names="Jane",
                author_surname="Smith",
            ),
            UsAzContactNoteRequestData(
                person_external_id="1234567",
                person_external_id_type="US_AZ_ADC_NUMBER",
                staff_id="98765",
                staff_id_type="US_AZ_PERSON_ID",
                contact_note_date_time=datetime(2026, 11, 12, 10, 0, 0),
                contact_codes=[UsAzContactCode.RESIDENCE],
                note_type=UsAzCaseNoteType.FIELD_VISIT,
                note_body="Met with client at home.",
                author_given_names="Robert",
                author_surname="Jones",
            ).with_author_name(
                is_recidiviz_user=False, given_names="Jane", surname="Smith"
            ),
        )

    def test_missing_name_becomes_empty(self) -> None:
        self.assertEqual(
            UsAzContactNoteRequestData(
                person_external_id="1234567",
                person_external_id_type="US_AZ_ADC_NUMBER",
                staff_id="98765",
                staff_id_type="US_AZ_PERSON_ID",
                contact_note_date_time=datetime(2026, 11, 12, 10, 0, 0),
                contact_codes=[UsAzContactCode.RESIDENCE],
                note_type=UsAzCaseNoteType.FIELD_VISIT,
                note_body="Met with client at home.",
                author_given_names="",
                author_surname="",
            ),
            UsAzContactNoteRequestData(
                person_external_id="1234567",
                person_external_id_type="US_AZ_ADC_NUMBER",
                staff_id="98765",
                staff_id_type="US_AZ_PERSON_ID",
                contact_note_date_time=datetime(2026, 11, 12, 10, 0, 0),
                contact_codes=[UsAzContactCode.RESIDENCE],
                note_type=UsAzCaseNoteType.FIELD_VISIT,
                note_body="Met with client at home.",
            ).with_author_name(is_recidiviz_user=False, given_names=None, surname=None),
        )

    def test_recidiviz_user_is_not_named(self) -> None:
        self.assertEqual(
            UsAzContactNoteRequestData(
                person_external_id="1234567",
                person_external_id_type="US_AZ_ADC_NUMBER",
                staff_id="98765",
                staff_id_type="US_AZ_PERSON_ID",
                contact_note_date_time=datetime(2026, 11, 12, 10, 0, 0),
                contact_codes=[UsAzContactCode.RESIDENCE],
                note_type=UsAzCaseNoteType.FIELD_VISIT,
                note_body="Met with client at home.",
                author_given_names="",
                author_surname="",
            ),
            UsAzContactNoteRequestData(
                person_external_id="1234567",
                person_external_id_type="US_AZ_ADC_NUMBER",
                staff_id="98765",
                staff_id_type="US_AZ_PERSON_ID",
                contact_note_date_time=datetime(2026, 11, 12, 10, 0, 0),
                contact_codes=[UsAzContactCode.RESIDENCE],
                note_type=UsAzCaseNoteType.FIELD_VISIT,
                note_body="Met with client at home.",
            ).with_author_name(
                is_recidiviz_user=True, given_names="Jane", surname="Smith"
            ),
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


@patch("recidiviz.utils.secrets.get_secret", side_effect=SECRETS.get)
@patch(f"{MODULE}.UsAzAcisClient")
class TestUsAzContactNoteWritebackExecutor(TestCase):
    """Tests for UsAzContactNoteWritebackExecutor."""

    def test_writes_to_training_for_the_requested_person_with_the_officer_named(
        self,
        mock_client: MagicMock,
        _get_secret: MagicMock,
    ) -> None:
        UsAzContactNoteWritebackExecutor(
            UsAzContactNoteRequestData(
                person_external_id="1234567",
                person_external_id_type="US_AZ_ADC_NUMBER",
                staff_id="98765",
                staff_id_type="US_AZ_PERSON_ID",
                contact_note_date_time=datetime(2026, 11, 12, 10, 0, 0),
                contact_codes=[UsAzContactCode.FACE_TO_FACE, UsAzContactCode.RESIDENCE],
                note_type=UsAzCaseNoteType.FIELD_VISIT,
                note_body="Met with client at home.",
                author_given_names="Jane",
                author_surname="Smith",
            )
        ).execute()

        mock_client.assert_called_once_with(
            environment=UsAzAcisEnvironment.TRAINING,
            credentials=UsAzAcisCredentials(
                portal_username="portal-user",
                portal_password="portal-pass",
                acis_username="training-acis-user",
                acis_password="training-acis-pass",
            ),
        )
        mock_client.return_value.insert_case_note.assert_called_once_with(
            adc_number="1234567",
            contact_code_labels=["Face to Face", "Residence"],
            note_type_label="Field Visit",
            note_body="Met with client at home.\n\nEntered via Recidiviz by J. Smith",
        )

    def test_check_runs_the_same_case_note_without_saving(
        self,
        mock_client: MagicMock,
        _get_secret: MagicMock,
    ) -> None:
        UsAzContactNoteWritebackExecutor(
            UsAzContactNoteRequestData(
                person_external_id="1234567",
                person_external_id_type="US_AZ_ADC_NUMBER",
                staff_id="98765",
                staff_id_type="US_AZ_PERSON_ID",
                contact_note_date_time=datetime(2026, 11, 12, 10, 0, 0),
                contact_codes=[UsAzContactCode.FACE_TO_FACE, UsAzContactCode.RESIDENCE],
                note_type=UsAzCaseNoteType.FIELD_VISIT,
                note_body="Met with client at home.",
                author_given_names="Jane",
                author_surname="Smith",
            )
        ).check()

        mock_client.return_value.check_case_note.assert_called_once_with(
            adc_number="1234567",
            contact_code_labels=["Face to Face", "Residence"],
            note_type_label="Field Visit",
            note_body="Met with client at home.\n\nEntered via Recidiviz by J. Smith",
        )
        mock_client.return_value.insert_case_note.assert_not_called()

    def test_author_with_empty_name_is_not_named(
        self,
        mock_client: MagicMock,
        _get_secret: MagicMock,
    ) -> None:
        UsAzContactNoteWritebackExecutor(
            UsAzContactNoteRequestData(
                person_external_id="1234567",
                person_external_id_type="US_AZ_ADC_NUMBER",
                staff_id="98765",
                staff_id_type="US_AZ_PERSON_ID",
                contact_note_date_time=datetime(2026, 11, 12, 10, 0, 0),
                contact_codes=[UsAzContactCode.RESIDENCE],
                note_type=UsAzCaseNoteType.FIELD_VISIT,
                note_body="Met with client at home.",
                author_given_names="",
                author_surname="",
            )
        ).execute()

        self.assertEqual(
            "Met with client at home.\n\nEntered via Recidiviz",
            mock_client.return_value.insert_case_note.call_args.kwargs["note_body"],
        )

    def test_author_name_not_set_by_route_raises(
        self,
        mock_client: MagicMock,
        _get_secret: MagicMock,
    ) -> None:
        with self.assertRaisesRegex(ValueError, r"^Expected non-null value\.$"):
            UsAzContactNoteWritebackExecutor(
                UsAzContactNoteRequestData(
                    person_external_id="1234567",
                    person_external_id_type="US_AZ_ADC_NUMBER",
                    staff_id="98765",
                    staff_id_type="US_AZ_PERSON_ID",
                    contact_note_date_time=datetime(2026, 11, 12, 10, 0, 0),
                    contact_codes=[UsAzContactCode.RESIDENCE],
                    note_type=UsAzCaseNoteType.FIELD_VISIT,
                    note_body="Met with client at home.",
                )
            ).execute()
        mock_client.return_value.insert_case_note.assert_not_called()

    def test_missing_secret_raises(
        self,
        mock_client: MagicMock,
        get_secret: MagicMock,
    ) -> None:
        get_secret.side_effect = {
            **SECRETS,
            "workflows_us_az_acis_training_password": None,
        }.get
        with self.assertRaisesRegex(
            ValueError,
            r"^Missing secret \[workflows_us_az_acis_training_password\]\. Add it to "
            r"Secret Manager in this project\.$",
        ):
            UsAzContactNoteWritebackExecutor(
                UsAzContactNoteRequestData(
                    person_external_id="1234567",
                    person_external_id_type="US_AZ_ADC_NUMBER",
                    staff_id="98765",
                    staff_id_type="US_AZ_PERSON_ID",
                    contact_note_date_time=datetime(2026, 11, 12, 10, 0, 0),
                    contact_codes=[UsAzContactCode.RESIDENCE],
                    note_type=UsAzCaseNoteType.FIELD_VISIT,
                    note_body="Met with client at home.",
                    author_given_names="Jane",
                    author_surname="Smith",
                )
            ).execute()
        mock_client.assert_not_called()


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
