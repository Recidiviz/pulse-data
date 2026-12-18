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
"""Tests for the US_CO contact note request model, status tracker and executor."""
from datetime import date, datetime
from typing import get_args
from unittest import TestCase
from unittest.mock import patch

from pydantic import ValidationError

from recidiviz.case_triage.workflows.constants import ExternalSystemRequestStatus
from recidiviz.case_triage.workflows.writeback.us_co_contact_code_subextension import (
    UsCoContactCodeField,
    UsCoContactCodeFieldKind,
    UsCoContactCodeSubextension,
)
from recidiviz.case_triage.workflows.writeback.us_co_contact_note import (
    UsCoContactCodeRequestData,
    UsCoContactNoteRequestData,
    UsCoContactNoteStatusTracker,
    UsCoContactNoteWritebackExecutor,
    UsCoDirectiveLawfulOrderRequestData,
    UsCoEmploymentVerificationRequestData,
    UsCoEquipmentRequestData,
    UsCoMotivationalInterviewRequestData,
    UsCoVerbalReviewOfRulesRequestData,
    build_contact_form,
)
from recidiviz.case_triage.workflows.writeback.us_co_contact_note_writeback_error import (
    UsCoContactNoteFailureCategory,
    UsCoContactNoteStep,
    UsCoContactNoteWritebackError,
)
from recidiviz.case_triage.workflows.writeback.us_co_eomis_contact_client import (
    UsCoSupervisionContactForm,
)
from recidiviz.case_triage.workflows.writeback.us_co_supervision_contact_options import (
    UsCoContactCode,
    UsCoContactLocation,
    UsCoContactMethod,
    UsCoEmploymentStatus,
    UsCoEmploymentVerificationType,
    UsCoEquipmentStatus,
)
from recidiviz.cloud_storage.gcsfs_path import GcsfsBucketPath
from recidiviz.common.constants.states import StateCode
from recidiviz.eomis.credentials import EomisCredentials
from recidiviz.eomis.kill_switch import configs_bucket_name, pause_marker_path
from recidiviz.tests.cloud_storage.fake_gcs_file_system import FakeGCSFileSystem

_MODULE = "recidiviz.case_triage.workflows.writeback.us_co_contact_note"


class TestUsCoContactNoteRequestData(TestCase):
    """Tests for UsCoContactNoteRequestData."""

    def test_parses_frontend_request(self) -> None:
        self.assertEqual(
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=UsCoEmploymentStatus.FULL_TIME,
                note_body="Routine check-in with client.",
            ),
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            ),
        )

    def test_parses_request_without_employment_status(self) -> None:
        self.assertEqual(
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=None,
                note_body="Routine check-in with client.",
            ),
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "noteBody": "Routine check-in with client.",
                }
            ),
        )

    def test_parses_request_dated_decades_ago(self) -> None:
        self.assertEqual(
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(1991, 1, 8, 0, 0),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=UsCoEmploymentStatus.FULL_TIME,
                note_body="Routine check-in with client.",
            ),
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "1991-01-08T00:00:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            ),
        )

    def test_drops_fraction_of_a_second_from_contact_time(self) -> None:
        self.assertEqual(
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(1991, 1, 8, 10, 0, 0),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=UsCoEmploymentStatus.FULL_TIME,
                note_body="Routine check-in with client.",
            ),
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "1991-01-08T10:00:00.250",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            ),
        )

    def test_parses_request_at_min_duration(self) -> None:
        self.assertEqual(
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=1,
                employment_status=UsCoEmploymentStatus.FULL_TIME,
                note_body="Routine check-in with client.",
            ),
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 1,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            ),
        )

    def test_parses_request_at_max_duration(self) -> None:
        self.assertEqual(
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=999,
                employment_status=UsCoEmploymentStatus.FULL_TIME,
                note_body="Routine check-in with client.",
            ),
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 999,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            ),
        )

    def test_parses_request_at_note_body_limit(self) -> None:
        self.assertEqual(
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=UsCoEmploymentStatus.FULL_TIME,
                note_body="a" * 9900,
            ),
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "a" * 9900,
                }
            ),
        )

    def test_parses_any_contact_location_and_method(self) -> None:
        self.assertEqual(
            UsCoContactNoteRequestData(
                state_code="US_CO",
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.DRIVE_BY_VISIT,
                contact_method=UsCoContactMethod.ATTEMPT_NO_CONTACT,
                contact_duration_minutes=30,
                employment_status=UsCoEmploymentStatus.FULL_TIME,
                note_body="Drove by the residence; no one answered.",
            ),
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "DB",
                    "contactMethod": "6",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Drove by the residence; no one answered.",
                }
            ),
        )

    def test_rejects_unknown_location(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactLocation\n"
            r"  Input should be 'AH', 'BIC', 'HW2', 'JV2', 'CT2', 'DB', 'FM', 'FC2', 'HP2', "
            r"'HV2', 'LP', 'NR', 'OV2', 'PL', 'PR2', 'RHS', 'SCH', 'AT2', 'SS', 'TPX', 'VV' or "
            r"'WAG' \[type=enum, input_value='XX', input_type=str\]\n"
            r"    For further information visit https://errors\.pydantic\.dev/[0-9.]+/v/enum$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "XX",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_unknown_method(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactMethod\n"
            r"  Input should be '1', '2', '3', '4', '5', '6', '7', '8', 'A', 'B' or 'C' "
            r"\[type=enum, input_value='9', input_type=str\]\n"
            r"    For further information visit https://errors\.pydantic\.dev/[0-9.]+/v/enum$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "9",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_unknown_employment_status(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"employmentStatus\n"
            r"  Input should be 'A', 'E', 'H', 'J', 'M', 'Q', 'U', 'V' or 'Z' \[type=enum, "
            r"input_value='B', input_type=str\]\n"
            r"    For further information visit https://errors\.pydantic\.dev/[0-9.]+/v/enum$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "B",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_blank_note_body(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"noteBody\n"
            r"  Value error, Note body must be non-empty\. \[type=value_error, input_value='  \\n "
            r"', input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "  \n ",
                }
            )

    def test_rejects_over_limit_note_body(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"noteBody\n"
            r"  Value error, Note body has \[9901\] characters; at most \[9900\] are allowed, "
            r"leaving room in the eOMIS comment, which Recidiviz caps at \[10000\] characters, "
            r"for the officer to be credited\. \[type=value_error, "
            r"input_value='aaaaaaaaaaaaaaaaaaaaaaaa\.\.\.aaaaaaaaaaaaaaaaaaaaaaa', "
            r"input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "a" * 9901,
                }
            )

    def test_converts_utc_date_time_to_colorado_standard_time(self) -> None:
        self.assertEqual(
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=UsCoEmploymentStatus.FULL_TIME,
                note_body="Routine check-in with client.",
            ),
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T16:30:00Z",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            ),
        )

    def test_converts_utc_date_time_to_colorado_daylight_time(self) -> None:
        self.assertEqual(
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2025, 7, 1, 10, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=UsCoEmploymentStatus.FULL_TIME,
                note_body="Routine check-in with client.",
            ),
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2025-07-01T16:30:00Z",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            ),
        )

    def test_converts_date_time_with_other_offset(self) -> None:
        self.assertEqual(
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=UsCoEmploymentStatus.FULL_TIME,
                note_body="Routine check-in with client.",
            ),
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T11:30:00-05:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            ),
        )

    def test_rejects_zero_duration(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactDurationMinutes\n"
            r"  Value error, Contact duration must be between 1 and \[999\] minutes; got \[0\]\. "
            r"\[type=value_error, input_value=0, input_type=int\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 0,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_over_limit_duration(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactDurationMinutes\n"
            r"  Value error, Contact duration must be between 1 and \[999\] minutes; got "
            r"\[1000\]\. \[type=value_error, input_value=1000, input_type=int\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 1000,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_person_external_id_with_letter(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"personExternalId\n"
            r"  Value error, Person external ID must be a numeric OFFENDERID\. "
            r"\[type=value_error, input_value='A456', input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "A456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_person_external_id_with_non_ascii_digits(self) -> None:
        # Arabic-Indic digits, which str.isdigit accepts.
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"personExternalId\n"
            r"  Value error, Person external ID must be a numeric OFFENDERID\. "
            r"\[type=value_error, input_value='\u0664\u0665\u0666', input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "\u0664\u0665\u0666",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_wrong_person_external_id_type(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"personExternalIdType\n"
            r"  Input should be 'US_CO_OFFENDERID' \[type=literal_error, "
            r"input_value='US_CO_ADCNUMBER', input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/literal_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_ADCNUMBER",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_wrong_staff_id_type(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"staffIdType\n"
            r"  Input should be 'US_CO_PARTYID' \[type=literal_error, "
            r"input_value='US_CO_DOC_BADGE_NUMBER', input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/literal_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_DOC_BADGE_NUMBER",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_missing_contact_office(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactOffice\n"
            r"  Field required \[type=missing, input_value=\{'stateCode': 'US_CO', 'p\.\.\. "
            r"check-in with client\.'\}, input_type=dict\]\n"
            r"    For further information visit https://errors\.pydantic\.dev/[0-9.]+/v/missing$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_recidiviz_staff_id(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"staffId\n"
            r"  Value error, Staff ID must be a numeric eOMIS PARTYID\. \[type=value_error, "
            r"input_value='RECIDIVIZ', input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "RECIDIVIZ",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_contact_office_name(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactOffice\n"
            r"  Value error, Contact office must be a numeric eOMIS organization ID \(PARTYID\)\. "
            r"\[type=value_error, input_value='Springfield Parole Office', input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "Springfield Parole Office",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_contact_office_with_non_ascii_digits(self) -> None:
        # Arabic-Indic digits, which str.isdigit accepts.
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactOffice\n"
            r"  Value error, Contact office must be a numeric eOMIS organization ID \(PARTYID\)\. "
            r"\[type=value_error, input_value='\u0661\u0662\u0663', input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "\u0661\u0662\u0663",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_missing_contact_location(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactLocation\n"
            r"  Field required \[type=missing, input_value=\{'stateCode': 'US_CO', 'p\.\.\. "
            r"check-in with client\.'\}, input_type=dict\]\n"
            r"    For further information visit https://errors\.pydantic\.dev/[0-9.]+/v/missing$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_missing_contact_method(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactMethod\n"
            r"  Field required \[type=missing, input_value=\{'stateCode': 'US_CO', 'p\.\.\. "
            r"check-in with client\.'\}, input_type=dict\]\n"
            r"    For further information visit https://errors\.pydantic\.dev/[0-9.]+/v/missing$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_missing_contact_duration_minutes(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactDurationMinutes\n"
            r"  Field required \[type=missing, input_value=\{'stateCode': 'US_CO', 'p\.\.\. "
            r"check-in with client\.'\}, input_type=dict\]\n"
            r"    For further information visit https://errors\.pydantic\.dev/[0-9.]+/v/missing$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "employmentStatus": "A",
                    "noteBody": "Routine check-in with client.",
                }
            )

    def test_rejects_missing_note_body(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"noteBody\n"
            r"  Field required \[type=missing, input_value=\{'stateCode': 'US_CO', "
            r"'p\.\.\.'employmentStatus': 'A'\}, input_type=dict\]\n"
            r"    For further information visit https://errors\.pydantic\.dev/[0-9.]+/v/missing$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    "stateCode": "US_CO",
                    "personExternalId": "456",
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": "789",
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2026-01-15T09:30:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "employmentStatus": "A",
                }
            )


# A request body with no contact codes. Tests of contactCodes add it to this body.
_REQUEST_BODY_WITHOUT_CODES = {
    "stateCode": "US_CO",
    "personExternalId": "456",
    "personExternalIdType": "US_CO_OFFENDERID",
    "staffId": "789",
    "staffIdType": "US_CO_PARTYID",
    "contactOffice": "100000001",
    "contactNoteDateTime": "2026-01-15T09:30:00",
    "contactLocation": "OV2",
    "contactMethod": "2",
    "contactDurationMinutes": 30,
    "noteBody": "Routine check-in with client.",
}


class TestUsCoContactNoteRequestDataContactCodes(TestCase):
    """Tests for the contactCodes of UsCoContactNoteRequestData."""

    def test_parses_every_code(self) -> None:
        self.assertEqual(
            [
                UsCoEmploymentVerificationRequestData(
                    code="043",
                    verification_type=UsCoEmploymentVerificationType.OTHER,
                    employer_name="Acme Diner",
                ),
                UsCoMotivationalInterviewRequestData(
                    code="301", interview_notes="Discussed goals for the next month."
                ),
                UsCoVerbalReviewOfRulesRequestData(
                    code="101", brief_summary="Reviewed curfew and travel rules."
                ),
                UsCoDirectiveLawfulOrderRequestData(
                    code="035",
                    date_served=date(2026, 12, 10),
                    reason="Report to the office weekly.",
                ),
                UsCoEquipmentRequestData(
                    code="008",
                    status=UsCoEquipmentStatus.EQUIPMENT_CHECK_ALL_GOOD,
                    location="Office",
                ),
            ],
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [
                        {
                            "code": "043",
                            "verificationType": "6",
                            "employerName": "Acme Diner",
                        },
                        {
                            "code": "301",
                            "interviewNotes": "Discussed goals for the next month.",
                        },
                        {
                            "code": "101",
                            "briefSummary": "Reviewed curfew and travel rules.",
                        },
                        {
                            "code": "035",
                            "dateServed": "2026-12-10",
                            "reason": "Report to the office weekly.",
                        },
                        {"code": "008", "status": "002", "location": "Office"},
                    ],
                }
            ).contact_codes,
        )

    def test_parses_codes_with_only_their_required_fields(self) -> None:
        self.assertEqual(
            [
                UsCoEmploymentVerificationRequestData(
                    code="043", verification_type=None, employer_name=None
                ),
                UsCoMotivationalInterviewRequestData(code="301", interview_notes=None),
                UsCoVerbalReviewOfRulesRequestData(code="101", brief_summary=None),
                UsCoDirectiveLawfulOrderRequestData(
                    code="035", date_served=date(2026, 12, 10), reason=None
                ),
                UsCoEquipmentRequestData(
                    code="008", status=UsCoEquipmentStatus.BOX_BAD, location=None
                ),
            ],
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [
                        {"code": "043"},
                        {"code": "301"},
                        {"code": "101"},
                        {"code": "035", "dateServed": "2026-12-10"},
                        {"code": "008", "status": "001"},
                    ],
                }
            ).contact_codes,
        )

    def test_omitted_contact_codes_parse_as_an_empty_list(self) -> None:
        self.assertEqual(
            [],
            UsCoContactNoteRequestData.model_validate(
                _REQUEST_BODY_WITHOUT_CODES
            ).contact_codes,
        )

    def test_counts_employer_name_length_after_transliteration(self) -> None:
        """A decomposed accent is two characters in the request and one, the
        unaccented letter, once posted."""
        self.assertEqual(
            [
                UsCoEmploymentVerificationRequestData(
                    code="043",
                    verification_type=None,
                    employer_name="Cafe\u0301 Diner and Grill on Main Street, Pueblo, Colo.",
                ),
            ],
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [
                        {
                            "code": "043",
                            "employerName": (
                                "Cafe\u0301 Diner and Grill on Main Street, Pueblo, Colo."
                            ),
                        },
                    ],
                }
            ).contact_codes,
        )

    def test_rejects_repeated_code(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactCodes\n"
            r"  Value error, Contact codes \['008'\] appear more than once\. "
            r"\[type=value_error, input_value=\[\{'code': '008', 'status'\.\.\."
            r"'008', 'status': '005'\}\], input_type=list\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [
                        {"code": "008", "status": "002"},
                        {"code": "008", "status": "005"},
                    ],
                }
            )

    def test_rejects_unsupported_code(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactCodes\.0\n"
            r"  Input tag '031' found using 'code' does not match any of the expected "
            r"tags: '043', '301', '101', '035', '008' \[type=union_tag_invalid, "
            r"input_value=\{'code': '031'\}, input_type=dict\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/union_tag_invalid$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {**_REQUEST_BODY_WITHOUT_CODES, "contactCodes": [{"code": "031"}]}
            )

    def test_request_models_cover_every_contact_code(self) -> None:
        request_models = get_args(get_args(UsCoContactCodeRequestData)[0])
        model_codes = [
            get_args(model.model_fields["code"].annotation)[0]
            for model in request_models
        ]
        self.assertCountEqual([code.value for code in UsCoContactCode], model_codes)

    def test_blank_code_fields_parse_as_omitted(self) -> None:
        self.assertEqual(
            [
                UsCoEmploymentVerificationRequestData(
                    code="043", verification_type=None, employer_name=None
                ),
                UsCoMotivationalInterviewRequestData(code="301", interview_notes=None),
                UsCoDirectiveLawfulOrderRequestData(
                    code="035", date_served=date(2026, 12, 10), reason=None
                ),
            ],
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [
                        {"code": "043", "verificationType": "", "employerName": " \n"},
                        {"code": "301", "interviewNotes": "  \n "},
                        {"code": "035", "dateServed": "2026-12-10", "reason": ""},
                    ],
                }
            ).contact_codes,
        )

    def test_rejects_unknown_code_field(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactCodes\.0\.301\.interviewNote\n"
            r"  Extra inputs are not permitted \[type=extra_forbidden, "
            r"input_value='Discussed goals\.', input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/extra_forbidden$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [
                        {"code": "301", "interviewNote": "Discussed goals."}
                    ],
                }
            )

    def test_rejects_location_longer_than_the_eomis_input(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactCodes\.0\.008\.location\n"
            r"  Value error, Location has \[51\] characters; eOMIS allows at most "
            r"\[50\]\. \[type=value_error, input_value='Front desk at the parole\.\.\."
            r"ice, second floor, rm 2', input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [
                        {
                            "code": "008",
                            "status": "002",
                            "location": (
                                "Front desk at the parole office, second floor, rm 2"
                            ),
                        }
                    ],
                }
            )

    def test_accepts_brief_summary_at_the_limit(self) -> None:
        self.assertEqual(
            [UsCoVerbalReviewOfRulesRequestData(code="101", brief_summary="a" * 1000)],
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [{"code": "101", "briefSummary": "a" * 1000}],
                }
            ).contact_codes,
        )

    def test_rejects_over_limit_brief_summary(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactCodes\.0\.101\.briefSummary\n"
            r"  Value error, Brief summary has \[1001\] characters; at most \[1000\] "
            r"are allowed\. \[type=value_error, "
            r"input_value='aaaaaaaaaaaaaaaaaaaaaaaa\.\.\.aaaaaaaaaaaaaaaaaaaaaaa', "
            r"input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [{"code": "101", "briefSummary": "a" * 1001}],
                }
            )

    def test_rejects_missing_date_served(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactCodes\.0\.035\.dateServed\n"
            r"  Field required \[type=missing, input_value=\{'code': '035', "
            r"'reason': 'Report weekly\.'\}, input_type=dict\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/missing$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [{"code": "035", "reason": "Report weekly."}],
                }
            )

    def test_rejects_date_served_that_is_not_iso(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactCodes\.0\.035\.dateServed\n"
            r"  Value error, Date served must be an ISO date such as 2026-12-10\. "
            r"\[type=value_error, input_value='12/10/2026', input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [{"code": "035", "dateServed": "12/10/2026"}],
                }
            )

    def test_rejects_date_served_that_is_a_number(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactCodes\.0\.035\.dateServed\n"
            r"  Value error, Date served must be an ISO date string such as "
            r"2026-12-10, not \[int\]\. "
            r"\[type=value_error, input_value=0, input_type=int\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [{"code": "035", "dateServed": 0}],
                }
            )

    def test_rejects_date_served_that_is_zero_as_a_string(self) -> None:
        """Pydantic reads a string of digits as a Unix timestamp unless the
        validator stops it, so "0" would save as 1970-01-01."""
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactCodes\.0\.035\.dateServed\n"
            r"  Value error, Date served must be an ISO date such as 2026-12-10\. "
            r"\[type=value_error, input_value='0', input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [{"code": "035", "dateServed": "0"}],
                }
            )

    def test_rejects_date_served_that_is_a_unix_timestamp_string(self) -> None:
        """Pydantic would otherwise read "1733788800" as 2024-12-10."""
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactCodes\.0\.035\.dateServed\n"
            r"  Value error, Date served must be an ISO date such as 2026-12-10\. "
            r"\[type=value_error, input_value='1733788800', input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [{"code": "035", "dateServed": "1733788800"}],
                }
            )

    def test_rejects_date_served_that_is_a_datetime_string(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactCodes\.0\.035\.dateServed\n"
            r"  Value error, Date served must be an ISO date such as 2026-12-10\. "
            r"\[type=value_error, input_value='2026-12-10T00:00:00', "
            r"input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/value_error$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [
                        {"code": "035", "dateServed": "2026-12-10T00:00:00"}
                    ],
                }
            )

    def test_rejects_missing_equipment_status(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactCodes\.0\.008\.status\n"
            r"  Field required \[type=missing, input_value=\{'code': '008', "
            r"'location': 'Office'\}, input_type=dict\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/missing$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [{"code": "008", "location": "Office"}],
                }
            )

    def test_rejects_unknown_equipment_status(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactCodes\.0\.008\.status\n"
            r"  Input should be '001', '002', '003', '004' or '005' \[type=enum, "
            r"input_value='009', input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/enum$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [{"code": "008", "status": "009"}],
                }
            )

    def test_rejects_unknown_verification_type(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^1 validation error for UsCoContactNoteRequestData\n"
            r"contactCodes\.0\.043\.verificationType\n"
            r"  Input should be '1', '2', '3', '4', '5' or '6' \[type=enum, "
            r"input_value='7', input_type=str\]\n"
            r"    For further information visit "
            r"https://errors\.pydantic\.dev/[0-9.]+/v/enum$",
        ):
            UsCoContactNoteRequestData.model_validate(
                {
                    **_REQUEST_BODY_WITHOUT_CODES,
                    "contactCodes": [{"code": "043", "verificationType": "7"}],
                }
            )


class TestBuildContactForm(TestCase):
    """Tests for build_contact_form."""

    def test_converts_each_contact_code_to_its_fields(self) -> None:
        request = UsCoContactNoteRequestData.model_validate(
            {
                **_REQUEST_BODY_WITHOUT_CODES,
                "authorGivenNames": "Jane",
                "authorSurname": "Smith",
                "contactCodes": [
                    {"code": "008", "status": "002", "location": "Front desk – north"},
                    {"code": "043", "verificationType": "4"},
                    {"code": "301", "interviewNotes": "Goals & next steps."},
                    {"code": "101", "briefSummary": "Reviewed curfew."},
                    {
                        "code": "035",
                        "dateServed": "2026-12-10",
                        "reason": "Report weekly.",
                    },
                ],
            }
        )

        self.assertEqual(
            [
                UsCoContactCodeSubextension(
                    code=UsCoContactCode.EQUIPMENT,
                    fields=[
                        UsCoContactCodeField(
                            name="status_008",
                            kind=UsCoContactCodeFieldKind.SELECT,
                            value="002",
                        ),
                        UsCoContactCodeField(
                            name="location_008",
                            kind=UsCoContactCodeFieldKind.TEXT,
                            value="Front desk - north",
                        ),
                    ],
                ),
                UsCoContactCodeSubextension(
                    code=UsCoContactCode.EMPLOYMENT_VERIFICATION,
                    fields=[
                        UsCoContactCodeField(
                            name="verificationType",
                            kind=UsCoContactCodeFieldKind.SELECT,
                            value="4",
                        ),
                        UsCoContactCodeField(
                            name="employerName",
                            kind=UsCoContactCodeFieldKind.TEXT,
                            value="",
                        ),
                    ],
                ),
                UsCoContactCodeSubextension(
                    code=UsCoContactCode.MOTIVATIONAL_INTERVIEW,
                    fields=[
                        UsCoContactCodeField(
                            name="interviewNotes_301",
                            kind=UsCoContactCodeFieldKind.RICH_TEXT,
                            value="<p>Goals &amp; next steps.</p>",
                        ),
                    ],
                ),
                UsCoContactCodeSubextension(
                    code=UsCoContactCode.VERBAL_REVIEW_OF_RULES,
                    fields=[
                        UsCoContactCodeField(
                            name="briefSummary_101",
                            kind=UsCoContactCodeFieldKind.RICH_TEXT,
                            value="<p>Reviewed curfew.</p>",
                        ),
                    ],
                ),
                UsCoContactCodeSubextension(
                    code=UsCoContactCode.DIRECTIVE_LAWFUL_ORDER,
                    fields=[
                        UsCoContactCodeField(
                            name="dateServed_035",
                            kind=UsCoContactCodeFieldKind.DATE,
                            value="12/10/2026",
                        ),
                        UsCoContactCodeField(
                            name="reason_035",
                            kind=UsCoContactCodeFieldKind.RICH_TEXT,
                            value="<p>Report weekly.</p>",
                        ),
                    ],
                ),
            ],
            build_contact_form(request).contact_codes,
        )


class TestUsCoContactNoteStatusTracker(TestCase):
    """Tests for UsCoContactNoteStatusTracker."""

    def test_set_status_logs_status(self) -> None:
        with self.assertLogs(level="INFO") as logs:
            UsCoContactNoteStatusTracker().set_status(
                ExternalSystemRequestStatus.SUCCESS
            )
        self.assertEqual(
            ["INFO:root:US_CO eOMIS contact note writeback status: [SUCCESS]"],
            logs.output,
        )


class TestUsCoContactNoteWritebackExecutor(TestCase):
    """Tests for UsCoContactNoteWritebackExecutor."""

    def test_cloud_task_payload_round_trips(self) -> None:
        executor = UsCoContactNoteWritebackExecutor(
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=UsCoEmploymentStatus.FULL_TIME,
                note_body="Routine check-in with client.",
            )
        )
        self.assertEqual(
            UsCoContactNoteRequestData(
                should_queue_task=False,
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=UsCoEmploymentStatus.FULL_TIME,
                note_body="Routine check-in with client.",
            ),
            UsCoContactNoteRequestData.model_validate(executor.to_cloud_task_payload()),
        )

    def test_cloud_task_payload_with_contact_codes_round_trips(self) -> None:
        executor = UsCoContactNoteWritebackExecutor(
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=None,
                note_body="Routine check-in with client.",
                contact_codes=[
                    UsCoEmploymentVerificationRequestData(
                        code="043",
                        verification_type=UsCoEmploymentVerificationType.OTHER,
                        employer_name="Acme Diner",
                    ),
                    UsCoMotivationalInterviewRequestData(
                        code="301", interview_notes="Discussed goals."
                    ),
                    UsCoVerbalReviewOfRulesRequestData(code="101", brief_summary=None),
                    UsCoDirectiveLawfulOrderRequestData(
                        code="035", date_served=date(2026, 12, 10), reason=None
                    ),
                    UsCoEquipmentRequestData(
                        code="008",
                        status=UsCoEquipmentStatus.STRAP_BAD,
                        location=None,
                    ),
                ],
            )
        )
        self.assertEqual(
            UsCoContactNoteRequestData(
                should_queue_task=False,
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=None,
                note_body="Routine check-in with client.",
                contact_codes=[
                    UsCoEmploymentVerificationRequestData(
                        code="043",
                        verification_type=UsCoEmploymentVerificationType.OTHER,
                        employer_name="Acme Diner",
                    ),
                    UsCoMotivationalInterviewRequestData(
                        code="301", interview_notes="Discussed goals."
                    ),
                    UsCoVerbalReviewOfRulesRequestData(code="101", brief_summary=None),
                    UsCoDirectiveLawfulOrderRequestData(
                        code="035", date_served=date(2026, 12, 10), reason=None
                    ),
                    UsCoEquipmentRequestData(
                        code="008",
                        status=UsCoEquipmentStatus.STRAP_BAD,
                        location=None,
                    ),
                ],
            ),
            UsCoContactNoteRequestData.model_validate(executor.to_cloud_task_payload()),
        )

    def test_for_request(self) -> None:
        request_data = UsCoContactNoteRequestData(
            person_external_id="456",
            person_external_id_type="US_CO_OFFENDERID",
            staff_id="789",
            staff_id_type="US_CO_PARTYID",
            contact_office="100000001",
            contact_note_date_time=datetime(2026, 1, 15, 9, 30),
            contact_location=UsCoContactLocation.OFFICE,
            contact_method=UsCoContactMethod.OFFENDER_FTF,
            contact_duration_minutes=30,
            employment_status=UsCoEmploymentStatus.FULL_TIME,
            note_body="Routine check-in with client.",
        )
        executor = UsCoContactNoteWritebackExecutor.for_request(request_data)
        self.assertIsInstance(executor, UsCoContactNoteWritebackExecutor)

    def test_create_status_tracker(self) -> None:
        request_data = UsCoContactNoteRequestData(
            person_external_id="456",
            person_external_id_type="US_CO_OFFENDERID",
            staff_id="789",
            staff_id_type="US_CO_PARTYID",
            contact_office="100000001",
            contact_note_date_time=datetime(2026, 1, 15, 9, 30),
            contact_location=UsCoContactLocation.OFFICE,
            contact_method=UsCoContactMethod.OFFENDER_FTF,
            contact_duration_minutes=30,
            employment_status=UsCoEmploymentStatus.FULL_TIME,
            note_body="Routine check-in with client.",
        )
        executor = UsCoContactNoteWritebackExecutor(request_data)
        self.assertIsInstance(
            executor.create_status_tracker(), UsCoContactNoteStatusTracker
        )


class TestUsCoContactNoteRequestDataWithAuthorName(TestCase):
    """Tests for UsCoContactNoteRequestData.with_author_name."""

    def test_replaces_author_name_from_request_with_token_name(self) -> None:
        self.assertEqual(
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=None,
                note_body="Routine check-in with client.",
                author_given_names="Jane",
                author_surname="Smith",
            ),
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=None,
                note_body="Routine check-in with client.",
                author_given_names="Robert",
                author_surname="Jones",
            ).with_author_name(
                is_recidiviz_user=False, given_names="Jane", surname="Smith"
            ),
        )

    def test_missing_token_name_becomes_empty_strings(self) -> None:
        self.assertEqual(
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=None,
                note_body="Routine check-in with client.",
                author_given_names="",
                author_surname="",
            ),
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=None,
                note_body="Routine check-in with client.",
            ).with_author_name(is_recidiviz_user=False, given_names=None, surname=None),
        )

    def test_recidiviz_user_is_left_unnamed(self) -> None:
        self.assertEqual(
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=None,
                note_body="Routine check-in with client.",
                author_given_names="",
                author_surname="",
            ),
            UsCoContactNoteRequestData(
                person_external_id="456",
                person_external_id_type="US_CO_OFFENDERID",
                staff_id="789",
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime(2026, 1, 15, 9, 30),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=None,
                note_body="Routine check-in with client.",
            ).with_author_name(
                is_recidiviz_user=True, given_names="Jane", surname="Smith"
            ),
        )


# Fake values for one request. None may appear in an exception message.
_OFFENDER_ID = "99999999"
_STAFF_PARTY_ID = "900000123"
_OFFICE_PARTY_ID = "900000456"
_GIVEN_NAMES = "Janeway"
_SURNAME = "Smithfield"
_NOTE_BODY = "Routine check-in with client about a new job."
_EOMIS_USERNAME = "fake-svc-user"
_EOMIS_PASSWORD = "fake-svc-password"
_FAKE_PII_VALUES = [
    _OFFENDER_ID,
    _STAFF_PARTY_ID,
    _OFFICE_PARTY_ID,
    _GIVEN_NAMES,
    _SURNAME,
    _NOTE_BODY,
    _EOMIS_USERNAME,
    _EOMIS_PASSWORD,
]

_REQUEST = UsCoContactNoteRequestData(
    person_external_id=_OFFENDER_ID,
    person_external_id_type="US_CO_OFFENDERID",
    staff_id=_STAFF_PARTY_ID,
    staff_id_type="US_CO_PARTYID",
    contact_office=_OFFICE_PARTY_ID,
    contact_note_date_time=datetime(2026, 1, 15, 9, 30),
    contact_location=UsCoContactLocation.OFFICE,
    contact_method=UsCoContactMethod.OFFENDER_FTF,
    contact_duration_minutes=30,
    employment_status=UsCoEmploymentStatus.FULL_TIME,
    note_body=_NOTE_BODY,
    author_given_names=_GIVEN_NAMES,
    author_surname=_SURNAME,
)

_PROJECT_ID = "recidiviz-staging"

_PAUSED_MESSAGE = (
    r"^eOMIS writeback flow \[co_contact_note\] is paused by the kill-switch marker "
    r"\[recidiviz-staging-configs/eomis_writeback_pause/co_contact_note\]\. Resume "
    r"it with: gcloud storage rm "
    r"gs://recidiviz-staging-configs/eomis_writeback_pause/co_contact_note$"
)


class TestUsCoContactNoteWritebackExecutorExecute(TestCase):
    """Tests for UsCoContactNoteWritebackExecutor.execute."""

    def setUp(self) -> None:
        self.fs = FakeGCSFileSystem()
        self.fs.test_add_path(
            path=GcsfsBucketPath(bucket_name=configs_bucket_name(_PROJECT_ID)),
            local_path=None,
        )

        self.patchers = {
            "fs": patch(f"{_MODULE}.GcsfsFactory.build", return_value=self.fs),
            "project_id": patch(
                "recidiviz.utils.metadata.project_id", return_value=_PROJECT_ID
            ),
            "credentials": patch(
                f"{_MODULE}.resolve_eomis_credentials",
                return_value=EomisCredentials(
                    username=_EOMIS_USERNAME, password=_EOMIS_PASSWORD
                ),
            ),
            "client": patch(f"{_MODULE}.UsCoEomisContactClient"),
        }
        self.mocks = {name: p.start() for name, p in self.patchers.items()}
        self.client = self.mocks["client"].return_value

    def tearDown(self) -> None:
        for p in self.patchers.values():
            p.stop()

    def test_writes_to_training_for_the_requested_person_and_officer(self) -> None:
        UsCoContactNoteWritebackExecutor(_REQUEST).execute()

        self.mocks["credentials"].assert_called_once_with(
            StateCode.US_CO,
            username_override=None,
            password_override=None,
            account="svc",
        )
        self.mocks["client"].assert_called_once_with(
            base_url="https://eomis-training.doc.state.co.us",
            credentials=EomisCredentials(
                username=_EOMIS_USERNAME, password=_EOMIS_PASSWORD
            ),
        )
        self.client.offender_session.assert_called_once_with(offender_id="99999999")
        self.client.add_contact.assert_called_once_with(
            UsCoSupervisionContactForm(
                contact_date_time=datetime(2026, 1, 15, 9, 30),
                contact_office_party_id="900000456",
                contact_staff_party_id="900000123",
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=UsCoEmploymentStatus.FULL_TIME,
                contact_comments=(
                    "<p>Routine check-in with client about a new job.</p><p><br></p>"
                    "<p>Entered via Recidiviz by J. Smithfield</p>"
                ),
                contact_codes=[],
            )
        )

    def test_posts_the_requested_contact_codes(self) -> None:
        UsCoContactNoteWritebackExecutor(
            _REQUEST.model_copy(
                update={
                    "contact_codes": [
                        UsCoEquipmentRequestData(
                            code="008",
                            status=UsCoEquipmentStatus.EQUIPMENT_PICKUP,
                            location="Office",
                        ),
                        UsCoVerbalReviewOfRulesRequestData(
                            code="101", brief_summary="Reviewed curfew."
                        ),
                    ]
                }
            )
        ).execute()

        self.client.add_contact.assert_called_once_with(
            UsCoSupervisionContactForm(
                contact_date_time=datetime(2026, 1, 15, 9, 30),
                contact_office_party_id="900000456",
                contact_staff_party_id="900000123",
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=UsCoEmploymentStatus.FULL_TIME,
                contact_comments=(
                    "<p>Routine check-in with client about a new job.</p><p><br></p>"
                    "<p>Entered via Recidiviz by J. Smithfield</p>"
                ),
                contact_codes=[
                    UsCoContactCodeSubextension(
                        code=UsCoContactCode.EQUIPMENT,
                        fields=[
                            UsCoContactCodeField(
                                name="status_008",
                                kind=UsCoContactCodeFieldKind.SELECT,
                                value="003",
                            ),
                            UsCoContactCodeField(
                                name="location_008",
                                kind=UsCoContactCodeFieldKind.TEXT,
                                value="Office",
                            ),
                        ],
                    ),
                    UsCoContactCodeSubextension(
                        code=UsCoContactCode.VERBAL_REVIEW_OF_RULES,
                        fields=[
                            UsCoContactCodeField(
                                name="briefSummary_101",
                                kind=UsCoContactCodeFieldKind.RICH_TEXT,
                                value="<p>Reviewed curfew.</p>",
                            ),
                        ],
                    ),
                ],
            )
        )

    def test_paused_flow_makes_no_eomis_call(self) -> None:
        self.fs.test_add_path(
            path=pause_marker_path(project_id=_PROJECT_ID, flow_name="co_contact_note"),
            local_path=None,
        )

        with self.assertRaisesRegex(RuntimeError, _PAUSED_MESSAGE):
            UsCoContactNoteWritebackExecutor(_REQUEST).execute()

        self.mocks["credentials"].assert_not_called()
        self.mocks["client"].assert_not_called()

    def test_production_refuses_every_note(self) -> None:
        with patch(f"{_MODULE}.in_gcp_production", return_value=True):
            with self.assertRaisesRegex(
                RuntimeError,
                r"^Refusing to write a US_CO contact note from production\. Contact "
                r"notes are written only from staging, to eOMIS training, until we "
                r"launch contact notes in CO\.$",
            ):
                UsCoContactNoteWritebackExecutor(_REQUEST).execute()

        self.mocks["credentials"].assert_not_called()
        self.mocks["client"].assert_not_called()

    def test_request_without_author_name_still_saves(self) -> None:
        UsCoContactNoteWritebackExecutor(
            _REQUEST.model_copy(update={"author_given_names": "", "author_surname": ""})
        ).execute()

        self.assertEqual(
            "<p>Routine check-in with client about a new job.</p><p><br></p>"
            "<p>Entered via Recidiviz</p>",
            self.client.add_contact.call_args.args[0].contact_comments,
        )

    def test_unexpected_page_propagates_without_pausing(self) -> None:
        self.client.add_contact.side_effect = UsCoContactNoteWritebackError(
            step=UsCoContactNoteStep.PREPARE_TO_ADD,
            category=UsCoContactNoteFailureCategory.UNEXPECTED_PAGE,
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[PREPARE_TO_ADD\] with "
            r"category \[UNEXPECTED_PAGE\]$",
        ):
            UsCoContactNoteWritebackExecutor(_REQUEST).execute()

        self.assertFalse(self.fs.uploaded_paths)

    def test_unknown_outcome_propagates_without_pausing(self) -> None:
        self.client.add_contact.side_effect = UsCoContactNoteWritebackError(
            step=UsCoContactNoteStep.CHECK_SAVED_CONTACT,
            category=UsCoContactNoteFailureCategory.UNKNOWN_OUTCOME,
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[CHECK_SAVED_CONTACT\] "
            r"with category \[UNKNOWN_OUTCOME\]$",
        ):
            UsCoContactNoteWritebackExecutor(_REQUEST).execute()

        self.assertFalse(self.fs.uploaded_paths)

    def test_refused_login_pauses_the_flow_and_stops_the_next_request(self) -> None:
        self.client.offender_session.side_effect = UsCoContactNoteWritebackError(
            step=UsCoContactNoteStep.LOGIN,
            category=UsCoContactNoteFailureCategory.EOMIS_LOGIN_REFUSED,
        )

        with self.assertLogs(level="ERROR") as logs:
            with self.assertRaisesRegex(
                UsCoContactNoteWritebackError,
                r"^US_CO contact note writeback failed at step \[LOGIN\] with "
                r"category \[EOMIS_LOGIN_REFUSED\]$",
            ):
                UsCoContactNoteWritebackExecutor(_REQUEST).execute()

        self.assertEqual(
            [
                "ERROR:root:US_CO contact note: eOMIS refused the login, so the "
                "[co_contact_note] pause marker was written and no request will log "
                "in until it is cleared. Once the login is fixed, resume with: gcloud "
                "storage rm gs://recidiviz-staging-configs/eomis_writeback_pause/"
                "co_contact_note"
            ],
            logs.output,
        )

        with self.assertRaisesRegex(RuntimeError, _PAUSED_MESSAGE):
            UsCoContactNoteWritebackExecutor(_REQUEST).execute()

        self.assertEqual(1, self.mocks["client"].call_count)

    def _assert_contains_no_fake_pii(self, message: str) -> None:
        self.assertEqual([], [value for value in _FAKE_PII_VALUES if value in message])

    def test_unknown_outcome_message_contains_no_fake_pii(self) -> None:
        self.client.add_contact.side_effect = UsCoContactNoteWritebackError(
            step=UsCoContactNoteStep.CHECK_SAVED_CONTACT,
            category=UsCoContactNoteFailureCategory.UNKNOWN_OUTCOME,
        )

        with self.assertRaises(UsCoContactNoteWritebackError) as context:
            UsCoContactNoteWritebackExecutor(_REQUEST).execute()

        self._assert_contains_no_fake_pii(str(context.exception))

    def test_refused_login_message_contains_no_fake_pii(self) -> None:
        self.client.offender_session.side_effect = UsCoContactNoteWritebackError(
            step=UsCoContactNoteStep.LOGIN,
            category=UsCoContactNoteFailureCategory.EOMIS_LOGIN_REFUSED,
        )

        with self.assertLogs(level="ERROR"):
            with self.assertRaises(UsCoContactNoteWritebackError) as context:
                UsCoContactNoteWritebackExecutor(_REQUEST).execute()

        self._assert_contains_no_fake_pii(str(context.exception))

    def test_paused_flow_message_contains_no_fake_pii(self) -> None:
        self.fs.test_add_path(
            path=pause_marker_path(project_id=_PROJECT_ID, flow_name="co_contact_note"),
            local_path=None,
        )

        with self.assertRaises(RuntimeError) as context:
            UsCoContactNoteWritebackExecutor(_REQUEST).execute()

        self._assert_contains_no_fake_pii(str(context.exception))
