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
"""Tests for the US_TN contact note writeback."""
import datetime
import json
from typing import Generator
from unittest import TestCase

import freezegun
import pytest
import requests
import responses
from flask import Flask
from google.cloud.firestore_v1 import transforms
from mock import ANY, MagicMock, call, patch
from pydantic import ValidationError
from pydantic_core import TzInfo

from recidiviz.case_triage.workflows.constants import ExternalSystemRequestStatus
from recidiviz.case_triage.workflows.writeback.base import WritebackRejectedError
from recidiviz.case_triage.workflows.writeback.us_tn_contact_note import (
    TOMIS_TRANSPORT_CONFIG,
    TomisContactNoteRequest,
    UsTnContactNoteRequestData,
    UsTnContactNoteStatusTracker,
    UsTnContactNoteWritebackExecutor,
    UsTnContactTypeCode,
    build_tomis_comment,
    to_tomis_ascii,
    tomis_contact_types,
)
from recidiviz.common.constants.state.external_id_types import (
    US_TN_DOC,
    US_TN_STAFF_TOMIS,
)
from recidiviz.utils.types import assert_type

PERSON_EXTERNAL_ID = "123"
STAFF_ID = "456"
CONTACT_NOTE_ID = "contact-note-id"
CONTACT_NOTE_DATE_TIME = datetime.datetime(
    2026, 4, 10, 15, 20, 6, 563888, tzinfo=datetime.timezone.utc
)
POSTED_DATE_TIME = datetime.datetime(
    2026, 4, 10, 15, 21, 0, tzinfo=datetime.timezone.utc
)

FAKE_URL = "http://fake-url.com"
TOKEN_URL = "http://fake-url.com/Authentication/token"
CONTACT_NOTE_URL = "http://fake-url.com/Recidiviz/ContactNote"
LOGIN_RESPONSE_JSON = {
    "token": "fake-jwt",
    "tokenType": "Bearer",
    "expiresAt": "2026-04-10T15:51:00Z",
    "expiresIn": 1800,
}

MODULE = "recidiviz.case_triage.workflows.writeback.us_tn_contact_note"
TRANSPORT_MODULE = "recidiviz.case_triage.workflows.writeback.transports.rest"


@pytest.fixture(autouse=True)
def app_context() -> Generator[None, None, None]:
    test_app = Flask("test_us_tn_writeback")
    with test_app.app_context():
        yield


class TestUsTnContactNoteWritebackExecutor(TestCase):
    """Tests for UsTnContactNoteWritebackExecutor."""

    def setUp(self) -> None:
        # The token cache lives on the module level transport config. The mocked
        # get_secret returns FAKE_URL for the credential as well as the URL.
        TOMIS_TRANSPORT_CONFIG.auth_strategy.discard_cached_auth(FAKE_URL, FAKE_URL)

    @patch(f"{MODULE}.FirestoreClientImpl")
    def test_to_cloud_task_payload(self, _mock_client: MagicMock) -> None:
        request_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=[UsTnContactTypeCode.TEPE, UsTnContactTypeCode.VRRE],
            contact_note={1: ["line 1", "line 2"], 2: ["line 3"]},
            should_queue_task=True,
        )
        executor = UsTnContactNoteWritebackExecutor(request_data)

        self.assertEqual(
            executor.to_cloud_task_payload(),
            {
                "should_queue_task": False,
                "state_code": "US_TN",
                "person_external_id": PERSON_EXTERNAL_ID,
                "person_external_id_type": "US_TN_DOC",
                "staff_id": STAFF_ID,
                "staff_id_type": "US_TN_STAFF_TOMIS",
                "contact_note_date_time": "2026-04-10T15:20:06.563888Z",
                "system_type": "SUPERVISION",
                "contact_type_codes": ["TEPE", "VRRE"],
                "contact_note": {"1": ["line 1", "line 2"], "2": ["line 3"]},
            },
        )

    @patch(f"{MODULE}.FirestoreClientImpl")
    def test_to_cloud_task_payload_includes_contact_note_id(
        self, _mock_client: MagicMock
    ) -> None:
        request_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=[UsTnContactTypeCode.REIO],
            contact_note={1: ["line 1"]},
            contact_note_id=CONTACT_NOTE_ID,
            should_queue_task=True,
        )
        executor = UsTnContactNoteWritebackExecutor(request_data)

        self.assertEqual(
            executor.to_cloud_task_payload()["contact_note_id"],
            CONTACT_NOTE_ID,
        )

    @freezegun.freeze_time("2026-04-10T15:21:00Z")
    @patch(f"{MODULE}.get_secret")
    @patch(f"{TRANSPORT_MODULE}.get_secret")
    @patch(f"{MODULE}.FirestoreClientImpl")
    def test_execute_denial_sends_one_compliant_reporting_note(
        self,
        mock_client: MagicMock,
        mock_get_secret: MagicMock,
        mock_test_id_get_secret: MagicMock,
    ) -> None:
        mock_test_id_get_secret.return_value = "test-id"
        mock_get_secret.return_value = FAKE_URL
        request_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=[UsTnContactTypeCode.DEDF, UsTnContactTypeCode.DEDU],
            contact_note={
                1: ["Balance is $450 and no payment has been made since", "March."]
            },
            contact_note_id=CONTACT_NOTE_ID,
        )
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.POST, TOKEN_URL, json=LOGIN_RESPONSE_JSON)
            rsps.add(
                responses.POST,
                CONTACT_NOTE_URL,
                json={"isSuccess": True, "error": None},
            )
            UsTnContactNoteWritebackExecutor(request_data).execute()
            note_request = rsps.calls[1].request

        self.assertEqual("Bearer fake-jwt", note_request.headers["Authorization"])
        self.assertEqual(
            {
                "offenderId": "test-id",
                "contactNoteDateTime": "2026-04-10T10:20:06",
                "comment": (
                    "Denied, no effort to pay fees\n"
                    "Denied, serious compliance problems\n"
                    "Balance is $450 and no payment has been made since March."
                ),
                "postedByStaffId": "test-id",
                "postedDate": "2026-04-10T10:21:00",
                "lastUpdateUserId": "test-id",
                "lastUpdateDate": "2026-04-10T10:21:00",
                "contactNoteTypes": [{"contactType": "14"}],
            },
            json.loads(assert_type(note_request.body, str)),
        )
        mock_client.return_value.set_document.assert_not_called()

    @patch(f"{MODULE}.get_secret")
    @patch(f"{TRANSPORT_MODULE}.get_secret")
    @patch(f"{MODULE}.FirestoreClientImpl")
    def test_execute_reuses_token_for_later_notes(
        self,
        _mock_client: MagicMock,
        mock_get_secret: MagicMock,
        mock_test_id_get_secret: MagicMock,
    ) -> None:
        mock_test_id_get_secret.return_value = "test-id"
        mock_get_secret.return_value = FAKE_URL
        request_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=[UsTnContactTypeCode.REIO],
            contact_note={1: ["Referred for compliant reporting."]},
            contact_note_id=CONTACT_NOTE_ID,
        )
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.POST, TOKEN_URL, json=LOGIN_RESPONSE_JSON)
            rsps.add(
                responses.POST,
                CONTACT_NOTE_URL,
                json={"isSuccess": True, "error": None},
            )
            UsTnContactNoteWritebackExecutor(request_data).execute()
            UsTnContactNoteWritebackExecutor(request_data).execute()
            called_urls = [c.request.url for c in rsps.calls]

        self.assertEqual([TOKEN_URL, CONTACT_NOTE_URL, CONTACT_NOTE_URL], called_urls)

    @patch(f"{MODULE}.get_secret")
    @patch(f"{TRANSPORT_MODULE}.get_secret")
    @patch(f"{MODULE}.FirestoreClientImpl")
    def test_execute_rejection_records_error(
        self,
        mock_client: MagicMock,
        mock_get_secret: MagicMock,
        mock_test_id_get_secret: MagicMock,
    ) -> None:
        mock_test_id_get_secret.return_value = "test-id"
        mock_get_secret.return_value = FAKE_URL
        mock_client = mock_client.return_value
        mock_client.timestamp_key = "serverTimestamp"
        request_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=[UsTnContactTypeCode.DEIO],
            contact_note={1: ["Denied for ineligible offense"]},
            contact_note_id=CONTACT_NOTE_ID,
        )
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.POST, TOKEN_URL, json=LOGIN_RESPONSE_JSON)
            rsps.add(
                responses.POST,
                CONTACT_NOTE_URL,
                json={
                    "isSuccess": False,
                    "error": "Submitting user 'test-id' not found.",
                },
            )
            with self.assertLogs(level="ERROR") as logs:
                with self.assertRaisesRegex(
                    WritebackRejectedError, r"^TOMIS rejected contact note$"
                ):
                    UsTnContactNoteWritebackExecutor(request_data).execute()

        self.assertEqual(
            ["ERROR:root:TOMIS rejected contact note with codes ['DEIO']"],
            logs.output,
        )
        self.assertEqual(
            [
                call(
                    "clientUpdatesV2/us_tn_123/clientOpportunityUpdates/usTnCompliantReporting2025Policy",
                    {
                        "contactNote": {
                            CONTACT_NOTE_ID: {
                                "submitted": {"date": CONTACT_NOTE_DATE_TIME},
                                "serverTimestamp": ANY,
                                "error": "Submitting user 'test-id' not found.",
                            }
                        }
                    },
                    merge=True,
                )
            ],
            mock_client.set_document.call_args_list,
        )

    @patch(f"{MODULE}.get_secret")
    @patch(f"{TRANSPORT_MODULE}.get_secret")
    @patch(f"{MODULE}.FirestoreClientImpl")
    def test_execute_http_400_rejection_records_error(
        self,
        mock_client: MagicMock,
        mock_get_secret: MagicMock,
        mock_test_id_get_secret: MagicMock,
    ) -> None:
        mock_test_id_get_secret.return_value = "test-id"
        mock_get_secret.return_value = FAKE_URL
        mock_client = mock_client.return_value
        mock_client.timestamp_key = "serverTimestamp"
        request_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=[UsTnContactTypeCode.DEIO],
            contact_note={1: ["Denied for ineligible offense"]},
            contact_note_id=CONTACT_NOTE_ID,
        )
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.POST, TOKEN_URL, json=LOGIN_RESPONSE_JSON)
            rsps.add(
                responses.POST,
                CONTACT_NOTE_URL,
                status=400,
                json={
                    "isSuccess": False,
                    "error": "OffenderID test-id: VALIDATION:Comment is required.",
                },
            )
            with self.assertLogs(level="ERROR") as logs:
                with self.assertRaisesRegex(
                    WritebackRejectedError, r"^TOMIS rejected contact note$"
                ):
                    UsTnContactNoteWritebackExecutor(request_data).execute()

        self.assertEqual(
            ["ERROR:root:TOMIS rejected contact note with codes ['DEIO']"],
            logs.output,
        )
        self.assertEqual(
            [
                call(
                    "clientUpdatesV2/us_tn_123/clientOpportunityUpdates/usTnCompliantReporting2025Policy",
                    {
                        "contactNote": {
                            CONTACT_NOTE_ID: {
                                "submitted": {"date": CONTACT_NOTE_DATE_TIME},
                                "serverTimestamp": ANY,
                                "error": "OffenderID test-id: VALIDATION:Comment is required.",
                            }
                        }
                    },
                    merge=True,
                )
            ],
            mock_client.set_document.call_args_list,
        )

    @patch(f"{MODULE}.get_secret")
    @patch(f"{TRANSPORT_MODULE}.get_secret")
    @patch(f"{MODULE}.FirestoreClientImpl")
    def test_execute_server_error_reraised(
        self,
        mock_client: MagicMock,
        mock_get_secret: MagicMock,
        mock_test_id_get_secret: MagicMock,
    ) -> None:
        mock_test_id_get_secret.return_value = "test-id"
        mock_get_secret.return_value = FAKE_URL
        request_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=[UsTnContactTypeCode.DEIO],
            contact_note={1: ["Denied for ineligible offense"]},
            contact_note_id=CONTACT_NOTE_ID,
        )
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.POST, TOKEN_URL, json=LOGIN_RESPONSE_JSON)
            rsps.add(responses.POST, CONTACT_NOTE_URL, status=500)
            with self.assertRaises(requests.exceptions.HTTPError):
                UsTnContactNoteWritebackExecutor(request_data).execute()

        mock_client.return_value.set_document.assert_not_called()

    @patch(f"{MODULE}.get_secret")
    @patch(f"{TRANSPORT_MODULE}.get_secret")
    @patch(f"{MODULE}.FirestoreClientImpl")
    def test_execute_connection_error_reraised(
        self,
        _mock_client: MagicMock,
        mock_get_secret: MagicMock,
        mock_test_id_get_secret: MagicMock,
    ) -> None:
        mock_test_id_get_secret.return_value = "test-id"
        mock_get_secret.return_value = FAKE_URL
        request_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=[UsTnContactTypeCode.TEPE],
            contact_note={1: ["TEPE note"]},
        )
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.POST, TOKEN_URL, body=ConnectionRefusedError())
            with self.assertRaises(ConnectionRefusedError):
                UsTnContactNoteWritebackExecutor(request_data).execute()

    @patch("requests.post")
    @patch(f"{TRANSPORT_MODULE}.get_secret")
    @patch(f"{MODULE}.FirestoreClientImpl")
    def test_execute_no_secret(
        self, _mock_client: MagicMock, mock_get_secret: MagicMock, mock_post: MagicMock
    ) -> None:
        mock_get_secret.return_value = None
        request_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=[UsTnContactTypeCode.TEPE],
            contact_note={1: ["TEPE note"]},
        )
        with self.assertRaises(EnvironmentError):
            UsTnContactNoteWritebackExecutor(request_data).execute()

        mock_post.assert_not_called()

    @patch(f"{MODULE}.get_secret")
    @patch(f"{TRANSPORT_MODULE}.get_secret")
    @patch(f"{MODULE}.FirestoreClientImpl")
    @patch(f"{MODULE}.in_gcp_production")
    def test_execute_prod_and_recidiviz_uses_test_url_and_credentials(
        self,
        mock_in_prod: MagicMock,
        _mock_client: MagicMock,
        mock_get_secret: MagicMock,
        mock_test_id_get_secret: MagicMock,
    ) -> None:
        mock_in_prod.return_value = True
        mock_test_id_get_secret.return_value = "test-id"
        mock_get_secret.return_value = FAKE_URL
        request_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id="RECIDIVIZ",
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=[UsTnContactTypeCode.TEPE],
            contact_note={1: ["TEPE note"]},
        )
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.POST, TOKEN_URL, json=LOGIN_RESPONSE_JSON)
            rsps.add(
                responses.POST,
                CONTACT_NOTE_URL,
                json={"isSuccess": True, "error": None},
            )
            UsTnContactNoteWritebackExecutor(request_data).execute()

        self.assertEqual(
            [
                call("workflows_us_tn_tomis2_api_test_url"),
                call("workflows_us_tn_tomis2_api_test_credentials"),
            ],
            mock_get_secret.call_args_list,
        )

    @patch(f"{TRANSPORT_MODULE}.get_secret")
    @patch(f"{MODULE}.FirestoreClientImpl")
    @patch(f"{MODULE}.in_gcp_production")
    def test_execute_prod_uses_prod_url_and_credentials(
        self,
        mock_in_prod: MagicMock,
        _mock_client: MagicMock,
        mock_get_secret: MagicMock,
    ) -> None:
        mock_in_prod.return_value = True
        mock_get_secret.return_value = FAKE_URL
        request_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=[UsTnContactTypeCode.TEPE],
            contact_note={1: ["TEPE note"]},
        )
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.POST, TOKEN_URL, json=LOGIN_RESPONSE_JSON)
            rsps.add(
                responses.POST,
                CONTACT_NOTE_URL,
                json={"isSuccess": True, "error": None},
            )
            UsTnContactNoteWritebackExecutor(request_data).execute()

        self.assertEqual(
            [
                call("workflows_us_tn_tomis2_api_url"),
                call("workflows_us_tn_tomis2_api_credentials"),
            ],
            mock_get_secret.call_args_list,
        )


class TestUsTnContactNoteRequestData(TestCase):
    """Tests for UsTnContactNoteRequestData pydantic model."""

    def test_valid_camel_case(self) -> None:
        data = UsTnContactNoteRequestData.model_validate(
            {
                "personExternalId": PERSON_EXTERNAL_ID,
                "personExternalIdType": "US_TN_DOC",
                "staffId": STAFF_ID,
                "staffIdType": "US_TN_STAFF_TOMIS",
                "contactNoteDateTime": "2000-12-30T00:00:00",
                "contactTypeCodes": ["TEPE", "VRRE"],
                "contactNote": {"1": ["line 1", "line 2"]},
            }
        )
        self.assertEqual(data.person_external_id, PERSON_EXTERNAL_ID)
        self.assertEqual(data.staff_id, STAFF_ID)
        self.assertEqual(
            data.contact_type_codes,
            [UsTnContactTypeCode.TEPE, UsTnContactTypeCode.VRRE],
        )

    def test_valid_snake_case(self) -> None:
        data = UsTnContactNoteRequestData.model_validate(
            {
                "person_external_id": PERSON_EXTERNAL_ID,
                "person_external_id_type": "US_TN_DOC",
                "staff_id": STAFF_ID,
                "staff_id_type": "US_TN_STAFF_TOMIS",
                "contact_note_date_time": "2000-12-30T00:00:00",
                "contact_type_codes": ["TEPE"],
                "contact_note": {"1": ["line 1", "line 2"]},
            }
        )
        self.assertEqual(data.person_external_id, PERSON_EXTERNAL_ID)

    def test_valid_iso_date_time(self) -> None:
        data = UsTnContactNoteRequestData.model_validate(
            {
                "personExternalId": PERSON_EXTERNAL_ID,
                "personExternalIdType": "US_TN_DOC",
                "staffId": STAFF_ID,
                "staffIdType": "US_TN_STAFF_TOMIS",
                "contactNoteDateTime": "2026-04-05T12:34:56.789Z",
                "contactTypeCodes": ["TEPE"],
                "contactNote": {"1": ["line 1", "line 2"]},
            }
        )
        self.assertEqual(
            data.contact_note_date_time,
            datetime.datetime(2026, 4, 5, 12, 34, 56, 789000, tzinfo=TzInfo()),
        )

    def test_missing_field(self) -> None:
        with self.assertRaises(ValidationError):
            UsTnContactNoteRequestData.model_validate(
                {"personExternalId": PERSON_EXTERNAL_ID, "staffId": STAFF_ID}
            )

    def test_empty_contact_note(self) -> None:
        with self.assertRaises(ValidationError):
            UsTnContactNoteRequestData.model_validate(
                {
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "US_TN_DOC",
                    "staffId": STAFF_ID,
                    "staffIdType": "US_TN_STAFF_TOMIS",
                    "contactNoteDateTime": "2000-12-30T00:00:00",
                    "contactTypeCodes": ["TEPE"],
                    "contactNote": {},
                }
            )

    def test_invalid_date_format(self) -> None:
        with self.assertRaises(ValidationError):
            UsTnContactNoteRequestData.model_validate(
                {
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "staffId": STAFF_ID,
                    "contactNoteDateTime": "15/01/2024 10:00",
                    "contactNote": {"1": ["line 1", "line 2"]},
                    "contactTypeCodes": ["TEPE"],
                }
            )

    def test_too_many_lines(self) -> None:
        with self.assertRaises(ValidationError):
            UsTnContactNoteRequestData.model_validate(
                {
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "US_TN_DOC",
                    "staffId": STAFF_ID,
                    "staffIdType": "US_TN_STAFF_TOMIS",
                    "contactNoteDateTime": "2000-12-30T00:00:00",
                    "contactTypeCodes": ["TEPE"],
                    "contactNote": {
                        "1": [f"line {i}" for i in range(11)],
                    },
                }
            )

    def test_contact_note_lines_reduced_to_ascii(self) -> None:
        data = UsTnContactNoteRequestData.model_validate(
            {
                "personExternalId": PERSON_EXTERNAL_ID,
                "personExternalIdType": "US_TN_DOC",
                "staffId": STAFF_ID,
                "staffIdType": "US_TN_STAFF_TOMIS",
                "contactNoteDateTime": "2000-12-30T00:00:00",
                "contactTypeCodes": ["DEIO"],
                "contactNoteId": "contact-note-123",
                "contactNote": {
                    "1": ["Reviewed eligibility:", "\u2022\tFines paid \u2013 in full"],
                    "2": ["\u2022 Client\u2019s \u201cplan\u201d noted at Caf\u00e9"],
                },
            }
        )
        self.assertEqual(
            {
                1: ["Reviewed eligibility:", "-\tFines paid - in full"],
                2: ['- Client\'s "plan" noted at Cafe'],
            },
            data.contact_note,
        )

    def test_invalid_page_number(self) -> None:
        with self.assertRaises(ValidationError):
            UsTnContactNoteRequestData.model_validate(
                {
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "US_TN_DOC",
                    "staffId": STAFF_ID,
                    "staffIdType": "US_TN_STAFF_TOMIS",
                    "contactNoteDateTime": "2000-12-30T00:00:00",
                    "contactTypeCodes": ["TEPE"],
                    "contactNote": {"11": ["line 1"]},
                }
            )

    def test_non_tepe_contact_type_code(self) -> None:
        data = UsTnContactNoteRequestData.model_validate(
            {
                "personExternalId": PERSON_EXTERNAL_ID,
                "personExternalIdType": "US_TN_DOC",
                "staffId": STAFF_ID,
                "staffIdType": "US_TN_STAFF_TOMIS",
                "contactNoteDateTime": "2000-12-30T00:00:00",
                "contactTypeCodes": ["DEIO"],
                "contactNote": {"1": ["line 1"]},
                "contactNoteId": CONTACT_NOTE_ID,
            }
        )
        self.assertEqual(data.contact_type_codes, [UsTnContactTypeCode.DEIO])
        self.assertEqual(data.contact_note_id, CONTACT_NOTE_ID)

    def test_non_tepe_contact_note_requires_contact_note_id(self) -> None:
        with self.assertRaises(ValidationError):
            UsTnContactNoteRequestData.model_validate(
                {
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "US_TN_DOC",
                    "staffId": STAFF_ID,
                    "staffIdType": "US_TN_STAFF_TOMIS",
                    "contactNoteDateTime": "2000-12-30T00:00:00",
                    "contactTypeCodes": ["REIO"],
                    "contactNote": {"1": ["line 1"]},
                }
            )

    def test_non_tepe_contact_note_rejects_unsafe_contact_note_id(self) -> None:
        with self.assertRaises(ValidationError):
            UsTnContactNoteRequestData.model_validate(
                {
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "US_TN_DOC",
                    "staffId": STAFF_ID,
                    "staffIdType": "US_TN_STAFF_TOMIS",
                    "contactNoteDateTime": "2000-12-30T00:00:00",
                    "contactTypeCodes": ["REIO"],
                    "contactNote": {"1": ["line 1"]},
                    "contactNoteId": "bad.id",
                }
            )

    def test_missing_person_external_id_type_raises(self) -> None:
        with self.assertRaises(ValidationError):
            UsTnContactNoteRequestData.model_validate(
                {
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "staffId": STAFF_ID,
                    "staffIdType": "US_TN_STAFF_TOMIS",
                    "contactNoteDateTime": "2000-12-30T00:00:00",
                    "contactTypeCodes": ["TEPE"],
                    "contactNote": {"1": ["line 1"]},
                }
            )

    def test_missing_staff_id_type_raises(self) -> None:
        with self.assertRaises(ValidationError):
            UsTnContactNoteRequestData.model_validate(
                {
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "US_TN_DOC",
                    "staffId": STAFF_ID,
                    "contactNoteDateTime": "2000-12-30T00:00:00",
                    "contactTypeCodes": ["TEPE"],
                    "contactNote": {"1": ["line 1"]},
                }
            )

    def test_invalid_person_external_id_type_raises(self) -> None:
        with self.assertRaises(ValidationError):
            UsTnContactNoteRequestData.model_validate(
                {
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "WRONG",
                    "staffId": STAFF_ID,
                    "staffIdType": "US_TN_STAFF_TOMIS",
                    "contactNoteDateTime": "2000-12-30T00:00:00",
                    "contactTypeCodes": ["TEPE"],
                    "contactNote": {"1": ["line 1"]},
                }
            )

    def test_invalid_staff_id_type_raises(self) -> None:
        with self.assertRaises(ValidationError):
            UsTnContactNoteRequestData.model_validate(
                {
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "US_TN_DOC",
                    "staffId": STAFF_ID,
                    "staffIdType": "WRONG",
                    "contactNoteDateTime": "2000-12-30T00:00:00",
                    "contactTypeCodes": ["TEPE"],
                    "contactNote": {"1": ["line 1"]},
                }
            )

    def test_invalid_contact_type_code_raises(self) -> None:
        with self.assertRaises(ValidationError):
            UsTnContactNoteRequestData.model_validate(
                {
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "US_TN_DOC",
                    "staffId": STAFF_ID,
                    "staffIdType": "US_TN_STAFF_TOMIS",
                    "contactNoteDateTime": "2000-12-30T00:00:00",
                    "contactTypeCodes": ["INVALID"],
                    "contactNote": {"1": ["line 1"]},
                }
            )


class TestContactTypeCodeValidation(TestCase):
    """Tests for contact type code combination validation rules."""

    def _make_request(
        self, contact_type_codes: list[UsTnContactTypeCode]
    ) -> UsTnContactNoteRequestData:
        contact_note_id = (
            None if UsTnContactTypeCode.TEPE in contact_type_codes else CONTACT_NOTE_ID
        )
        return UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=contact_type_codes,
            contact_note={1: ["line 1"]},
            contact_note_id=contact_note_id,
        )

    # --- Valid combinations ---

    def test_tepe_alone(self) -> None:
        data = self._make_request([UsTnContactTypeCode.TEPE])
        self.assertEqual(data.contact_type_codes, [UsTnContactTypeCode.TEPE])

    def test_tepe_with_one_voters_rights_code(self) -> None:
        data = self._make_request([UsTnContactTypeCode.TEPE, UsTnContactTypeCode.VRRE])
        self.assertEqual(len(data.contact_type_codes), 2)

    def test_reio_alone(self) -> None:
        data = self._make_request([UsTnContactTypeCode.REIO])
        self.assertEqual(data.contact_type_codes, [UsTnContactTypeCode.REIO])

    def test_single_denial_code(self) -> None:
        data = self._make_request([UsTnContactTypeCode.DEIO])
        self.assertEqual(data.contact_type_codes, [UsTnContactTypeCode.DEIO])

    def test_multiple_denial_codes(self) -> None:
        data = self._make_request(
            [
                UsTnContactTypeCode.DEIO,
                UsTnContactTypeCode.DEIR,
                UsTnContactTypeCode.DECF,
            ]
        )
        self.assertEqual(len(data.contact_type_codes), 3)

    # --- Invalid combinations ---

    def test_empty_codes_raises(self) -> None:
        with self.assertRaises(ValidationError):
            self._make_request([])

    def test_voters_rights_code_alone_raises(self) -> None:
        with self.assertRaises(ValidationError, msg="VRRE alone should be rejected"):
            self._make_request([UsTnContactTypeCode.VRRE])

    def test_both_voters_rights_codes_alone_raises(self) -> None:
        with self.assertRaises(ValidationError):
            self._make_request([UsTnContactTypeCode.VRRE, UsTnContactTypeCode.VRRI])

    def test_tepe_with_both_voters_rights_codes_raises(self) -> None:
        with self.assertRaises(ValidationError):
            self._make_request(
                [
                    UsTnContactTypeCode.TEPE,
                    UsTnContactTypeCode.VRRE,
                    UsTnContactTypeCode.VRRI,
                ]
            )

    def test_tepe_with_denial_code_raises(self) -> None:
        with self.assertRaises(ValidationError):
            self._make_request([UsTnContactTypeCode.TEPE, UsTnContactTypeCode.DEIO])

    def test_tepe_with_reio_raises(self) -> None:
        with self.assertRaises(ValidationError):
            self._make_request([UsTnContactTypeCode.TEPE, UsTnContactTypeCode.REIO])

    def test_reio_with_denial_code_raises(self) -> None:
        with self.assertRaises(ValidationError):
            self._make_request([UsTnContactTypeCode.REIO, UsTnContactTypeCode.DEIO])

    def test_reio_with_voters_rights_raises(self) -> None:
        with self.assertRaises(ValidationError):
            self._make_request([UsTnContactTypeCode.REIO, UsTnContactTypeCode.VRRE])

    def test_denial_code_with_voters_rights_raises(self) -> None:
        with self.assertRaises(ValidationError):
            self._make_request([UsTnContactTypeCode.DEIO, UsTnContactTypeCode.VRRE])

    def test_denial_code_with_tepe_raises(self) -> None:
        with self.assertRaises(ValidationError):
            self._make_request([UsTnContactTypeCode.DEIO, UsTnContactTypeCode.TEPE])

    def test_too_many_codes_raises(self) -> None:
        with self.assertRaises(ValidationError):
            self._make_request([UsTnContactTypeCode.DEIO] * 11)


class TestToTomisAscii(TestCase):
    """Tests for to_tomis_ascii"""

    def test_ascii_line_unchanged(self) -> None:
        self.assertEqual(
            "Client paid fines in full on 10/01; see case #4521.",
            to_tomis_ascii("Client paid fines in full on 10/01; see case #4521."),
        )

    def test_unmapped_non_ascii_characters_removed(self) -> None:
        self.assertEqual(
            "Met at office  next visit in 30 days",
            to_tomis_ascii("Met at office \u2705 next visit in 30 days\u2026"),
        )


class TestBuildTomisComment(TestCase):
    """Tests for build_tomis_comment"""

    def test_denial_reasons_precede_unwrapped_officer_text(self) -> None:
        self.assertEqual(
            "Denied, no effort to pay fine and costs\n"
            "Denied compliant reporting due to criminal record\n"
            "Owes $1,200 in court costs and has not set up a payment plan with the clerk.",
            build_tomis_comment(
                contact_type_codes=[
                    UsTnContactTypeCode.DECF,
                    UsTnContactTypeCode.DECR,
                ],
                contact_note={
                    1: [
                        "Owes $1,200 in court costs and has not set up a payment plan",
                        "with the clerk.",
                    ]
                },
            ),
        )

    def test_officer_paragraphs_stay_separate(self) -> None:
        self.assertEqual(
            "Denied, serious compliance problems\n"
            "Missed two office visits in October.\n"
            "Positive screen on 11/02.",
            build_tomis_comment(
                contact_type_codes=[UsTnContactTypeCode.DEDU],
                contact_note={
                    1: [
                        "Missed two office visits in October.",
                        "",
                        "Positive screen on 11/02.",
                    ]
                },
            ),
        )

    def test_reio_starts_with_referral_line(self) -> None:
        self.assertEqual(
            "Compliant Reporting referral to supervisor\n"
            "Stable employment and housing, all fees current.",
            build_tomis_comment(
                contact_type_codes=[UsTnContactTypeCode.REIO],
                contact_note={1: ["Stable employment and housing, all fees current."]},
            ),
        )

    def test_officer_text_spans_pages(self) -> None:
        self.assertEqual(
            "Compliant Reporting referral to supervisor\n"
            "Has reported as instructed for two years and completed treatment.",
            build_tomis_comment(
                contact_type_codes=[UsTnContactTypeCode.REIO],
                contact_note={
                    2: ["completed treatment."],
                    1: ["Has reported as instructed for two years and"],
                },
            ),
        )

    def test_tepe_keeps_lines_in_page_order(self) -> None:
        self.assertEqual(
            "TEPE: Expiration of supervision\n"
            "Sentence expires 12/01/2026\n"
            "Fees paid in full",
            build_tomis_comment(
                contact_type_codes=[UsTnContactTypeCode.TEPE, UsTnContactTypeCode.VRRE],
                contact_note={
                    2: ["Fees paid in full"],
                    1: [
                        "TEPE: Expiration of supervision",
                        "Sentence expires 12/01/2026",
                    ],
                },
            ),
        )


class TestTomisContactTypes(TestCase):
    """Tests for tomis_contact_types"""

    def test_tepe_keeps_codes(self) -> None:
        self.assertEqual(
            ["TEPE", "VRRI"],
            tomis_contact_types([UsTnContactTypeCode.TEPE, UsTnContactTypeCode.VRRI]),
        )

    def test_denial_codes_become_compliant_reporting_type(self) -> None:
        self.assertEqual(
            ["14"],
            tomis_contact_types([UsTnContactTypeCode.DEIO, UsTnContactTypeCode.DEIR]),
        )

    def test_reio_becomes_compliant_reporting_type(self) -> None:
        self.assertEqual(["14"], tomis_contact_types([UsTnContactTypeCode.REIO]))


class TestTomisContactNoteRequestToJson(TestCase):
    """Tests for TomisContactNoteRequest.to_json() serialization."""

    def test_times_sent_as_tennessee_local_time(self) -> None:
        request = TomisContactNoteRequest(
            offender_id=PERSON_EXTERNAL_ID,
            staff_id=STAFF_ID,
            contact_note_date_time=datetime.datetime(
                2026, 11, 10, 21, 18, 33, 611000, tzinfo=datetime.timezone.utc
            ),
            posted_date_time=datetime.datetime(
                2026, 11, 11, 20, 52, 13, tzinfo=datetime.timezone.utc
            ),
            contact_types=["14"],
            comment="Denied, serious compliance problems\nOfficer will complete VOP.",
        )

        self.assertEqual(
            {
                "offenderId": PERSON_EXTERNAL_ID,
                "contactNoteDateTime": "2026-11-10T15:18:33",
                "comment": "Denied, serious compliance problems\nOfficer will complete VOP.",
                "postedByStaffId": STAFF_ID,
                "postedDate": "2026-11-11T14:52:13",
                "lastUpdateUserId": STAFF_ID,
                "lastUpdateDate": "2026-11-11T14:52:13",
                "contactNoteTypes": [{"contactType": "14"}],
            },
            json.loads(request.to_json()),
        )

    def test_naive_datetime_raises(self) -> None:
        request = TomisContactNoteRequest(
            offender_id=PERSON_EXTERNAL_ID,
            staff_id=STAFF_ID,
            contact_note_date_time=datetime.datetime(2026, 11, 10, 21, 18, 33),
            posted_date_time=POSTED_DATE_TIME,
            contact_types=["14"],
            comment="Officer will complete VOP.",
        )

        with self.assertRaisesRegex(
            ValueError,
            r"^Expected a timezone-aware datetime, got \[2026-11-10 21:18:33\]$",
        ):
            request.to_json()


class TestTomisContactNoteRequestFromRequestData(TestCase):
    """Tests for TomisContactNoteRequest.from_request_data() ID substitution."""

    @patch(f"{MODULE}.get_secret")
    @patch(f"{MODULE}.in_gcp_production")
    def test_non_production_uses_test_ids(
        self, mock_in_prod: MagicMock, mock_secret: MagicMock
    ) -> None:
        mock_in_prod.return_value = False
        mock_secret.return_value = "test-id"
        request_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=[UsTnContactTypeCode.TEPE],
            contact_note={1: ["line 1"]},
        )

        result = TomisContactNoteRequest.from_request_data(
            request_data, posted_date_time=POSTED_DATE_TIME
        )

        self.assertEqual(
            TomisContactNoteRequest(
                offender_id="test-id",
                staff_id="test-id",
                contact_note_date_time=CONTACT_NOTE_DATE_TIME,
                posted_date_time=POSTED_DATE_TIME,
                contact_types=["TEPE"],
                comment="line 1",
            ),
            result,
        )

    @patch(f"{MODULE}.get_secret")
    @patch(f"{MODULE}.in_gcp_production")
    def test_production_recidiviz_staff_uses_test_ids(
        self, mock_in_prod: MagicMock, mock_secret: MagicMock
    ) -> None:
        mock_in_prod.return_value = True
        mock_secret.return_value = "test-id"
        request_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id="RECIDIVIZ",
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=[UsTnContactTypeCode.TEPE],
            contact_note={1: ["line 1"]},
        )

        result = TomisContactNoteRequest.from_request_data(
            request_data, posted_date_time=POSTED_DATE_TIME
        )

        self.assertEqual(result.offender_id, "test-id")
        self.assertEqual(result.staff_id, "test-id")

    @patch(f"{MODULE}.in_gcp_production")
    def test_production_real_staff_uses_real_ids(self, mock_in_prod: MagicMock) -> None:
        mock_in_prod.return_value = True
        request_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=[UsTnContactTypeCode.TEPE],
            contact_note={1: ["line 1"]},
        )

        result = TomisContactNoteRequest.from_request_data(
            request_data, posted_date_time=POSTED_DATE_TIME
        )

        self.assertEqual(result.offender_id, PERSON_EXTERNAL_ID)
        self.assertEqual(result.staff_id, STAFF_ID)

    @patch(f"{MODULE}.get_secret")
    @patch(f"{MODULE}.in_gcp_production")
    def test_missing_test_secrets_raises(
        self, mock_in_prod: MagicMock, mock_secret: MagicMock
    ) -> None:
        mock_in_prod.return_value = False
        mock_secret.return_value = None
        request_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=CONTACT_NOTE_DATE_TIME,
            contact_type_codes=[UsTnContactTypeCode.TEPE],
            contact_note={1: ["line 1"]},
        )

        with self.assertRaises(ValueError):
            TomisContactNoteRequest.from_request_data(
                request_data, posted_date_time=POSTED_DATE_TIME
            )


class TestUsTnContactNoteStatusTracker(TestCase):
    """Tests for UsTnContactNoteStatusTracker"""

    def test_set_status_updates_firestore(self) -> None:
        mock_firestore = MagicMock()
        mock_firestore.timestamp_key = "serverTimestamp"
        tracker = UsTnContactNoteStatusTracker(
            "123",
            CONTACT_NOTE_DATE_TIME,
            [UsTnContactTypeCode.TEPE],
            None,
            mock_firestore,
        )
        tracker.set_status(ExternalSystemRequestStatus.IN_PROGRESS)

        mock_firestore.set_document.assert_called_once()
        call_args = mock_firestore.set_document.call_args
        self.assertEqual(
            call_args[0][0],
            "clientUpdatesV2/us_tn_123/clientOpportunityUpdates/usTnExpiration",
        )
        self.assertEqual(
            call_args[0][1]["contactNote"]["status"],
            ExternalSystemRequestStatus.IN_PROGRESS.value,
        )
        self.assertEqual(
            call_args[0][1]["contactNote"]["submitted"]["date"],
            CONTACT_NOTE_DATE_TIME,
        )
        self.assertIn("serverTimestamp", call_args[0][1]["contactNote"])
        self.assertIs(call_args[0][1]["contactNote"]["error"], transforms.DELETE_FIELD)
        self.assertTrue(call_args[1]["merge"])

    def test_set_status_failure_keeps_error(self) -> None:
        mock_firestore = MagicMock()
        mock_firestore.timestamp_key = "serverTimestamp"
        tracker = UsTnContactNoteStatusTracker(
            "123",
            CONTACT_NOTE_DATE_TIME,
            [UsTnContactTypeCode.TEPE],
            None,
            mock_firestore,
        )
        tracker.set_status(ExternalSystemRequestStatus.FAILURE)

        self.assertEqual(
            call(
                "clientUpdatesV2/us_tn_123/clientOpportunityUpdates/usTnExpiration",
                {
                    "contactNote": {
                        "submitted": {"date": CONTACT_NOTE_DATE_TIME},
                        "serverTimestamp": ANY,
                        "status": ExternalSystemRequestStatus.FAILURE.value,
                    }
                },
                merge=True,
            ),
            mock_firestore.set_document.call_args,
        )

    def test_set_status_updates_firestore_reio(self) -> None:
        mock_firestore = MagicMock()
        mock_firestore.timestamp_key = "serverTimestamp"
        tracker = UsTnContactNoteStatusTracker(
            "123",
            CONTACT_NOTE_DATE_TIME,
            [UsTnContactTypeCode.REIO],
            CONTACT_NOTE_ID,
            mock_firestore,
        )
        tracker.set_status(ExternalSystemRequestStatus.IN_PROGRESS)

        mock_firestore.set_document.assert_called_once()
        call_args = mock_firestore.set_document.call_args
        self.assertEqual(
            call_args[0][0],
            "clientUpdatesV2/us_tn_123/clientOpportunityUpdates/usTnCompliantReporting2025Policy",
        )
        self.assertEqual(
            call_args[0][1]["contactNote"][CONTACT_NOTE_ID]["status"],
            ExternalSystemRequestStatus.IN_PROGRESS.value,
        )
        self.assertEqual(
            call_args[0][1]["contactNote"][CONTACT_NOTE_ID]["submitted"]["date"],
            CONTACT_NOTE_DATE_TIME,
        )
        self.assertIn(
            "serverTimestamp", call_args[0][1]["contactNote"][CONTACT_NOTE_ID]
        )
        self.assertIs(
            call_args[0][1]["contactNote"][CONTACT_NOTE_ID]["error"],
            transforms.DELETE_FIELD,
        )
        self.assertTrue(call_args[1]["merge"])
