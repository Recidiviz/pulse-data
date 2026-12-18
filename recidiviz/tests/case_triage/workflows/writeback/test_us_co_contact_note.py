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
from datetime import datetime
from unittest import TestCase
from unittest.mock import patch

from pydantic import ValidationError

from recidiviz.case_triage.workflows.constants import ExternalSystemRequestStatus
from recidiviz.case_triage.workflows.writeback.us_co_contact_note import (
    UsCoContactNoteRequestData,
    UsCoContactNoteStatusTracker,
    UsCoContactNoteWritebackExecutor,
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
    UsCoContactLocation,
    UsCoContactMethod,
    UsCoEmploymentStatus,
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
