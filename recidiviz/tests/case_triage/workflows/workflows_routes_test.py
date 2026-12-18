# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2022 Recidiviz, Inc.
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
"""Implement tests for Workflows APIs"""
import datetime
import os
import xml.etree.ElementTree as ET
from http import HTTPStatus
from typing import Any, Callable, Dict, Optional
from unittest import TestCase, mock
from unittest.mock import MagicMock, call, patch

import responses
from flask import Flask
from flask.testing import FlaskClient
from freezegun import freeze_time
from pydantic.version import version_short
from werkzeug.test import TestResponse

from recidiviz.case_triage.error_handlers import register_error_handlers
from recidiviz.case_triage.helpers import MEETINGS_STAGING_AUTH0_CLIENT_ID
from recidiviz.case_triage.workflows.constants import ExternalSystemRequestStatus
from recidiviz.case_triage.workflows.workflows_authorization import (
    US_IA_EARLY_DISCHARGE_APPROVAL_FEATURE_VARIANT,
    on_successful_authorization,
    on_successful_authorization_recidiviz_only,
)
from recidiviz.case_triage.workflows.workflows_routes import (
    OPT_OUT_MESSAGE,
    PROXY_ALLOWED_URL_SECRETS,
    create_workflows_api_blueprint,
)
from recidiviz.case_triage.workflows.writeback.contact_note_request import (
    CONTACT_NOTE_WRITEBACK_STATE_CODES,
)
from recidiviz.case_triage.workflows.writeback.us_az_contact_note import (
    UsAzCaseNoteType,
    UsAzContactCode,
    UsAzContactNoteRequestData,
)
from recidiviz.case_triage.workflows.writeback.us_co_contact_note import (
    UsCoContactNoteRequestData,
    UsCoDirectiveLawfulOrderRequestData,
    UsCoEquipmentRequestData,
)
from recidiviz.case_triage.workflows.writeback.us_co_supervision_contact_options import (
    UsCoContactLocation,
    UsCoContactMethod,
    UsCoEquipmentStatus,
)
from recidiviz.case_triage.workflows.writeback.us_ia_early_discharge import (
    UsIaEarlyDischargeRequestData,
)
from recidiviz.case_triage.workflows.writeback.us_nd_early_termination import (
    JustificationReason,
    UsNdEarlyTerminationRequestData,
)
from recidiviz.case_triage.workflows.writeback.us_tn_contact_note import (
    TOMIS_TRANSPORT_CONFIG,
    UsTnContactNoteRequestData,
    UsTnContactTypeCode,
)
from recidiviz.case_triage.workflows.writeback.writeback_request_store import (
    WritebackRequestStatus,
)
from recidiviz.common.common_utils import convert_nested_dictionary_keys
from recidiviz.common.constants.state.external_id_types import (
    US_TN_DOC,
    US_TN_STAFF_TOMIS,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.common.str_field_utils import snake_to_camel
from recidiviz.utils.types import assert_type
from recidiviz.workflows.types import (
    FullOpportunityInfo,
    OpportunityConfig,
    WorkflowsSystemType,
)

PERSON_EXTERNAL_ID = "123"
STAFF_ID = "456"
STAFF_EMAIL = "fake email address"
USER_HASH = "xyz+&123_="
CONTACT_NOTE_ID = "contact-note-id"


class WorkflowsBlueprintTestCase(TestCase):
    """Base class for Workflows flask Tests"""

    mock_authorization_handler: MagicMock
    test_app: Flask
    test_client: FlaskClient

    def setUp(self) -> None:
        self.mock_authorization_handler = MagicMock()

        self.auth_patcher = mock.patch(
            f"{create_workflows_api_blueprint.__module__}.build_authorization_handler",
            return_value=self.mock_authorization_handler,
        )

        self.auth_patcher.start()

        self.test_app = Flask(__name__)
        register_error_handlers(self.test_app)
        self.test_app.register_blueprint(
            create_workflows_api_blueprint(), url_prefix="/workflows"
        )
        self.test_app.secret_key = "NOT A SECRET"
        self.test_client = self.test_app.test_client()

    def tearDown(self) -> None:
        self.auth_patcher.stop()

    @staticmethod
    def auth_side_effect(
        state_code: str,
        email_address: str = "test_user@somestate.gov",
        allowed_states: Optional[list[str]] = None,
        successful_authorization_handler: Callable = on_successful_authorization,
        external_id: Optional[str] = None,
        routes: Optional[Dict[str, bool]] = None,
        first_name: Optional[str] = None,
        last_name: Optional[str] = None,
        authorized_party: Optional[str] = None,
        *,
        feature_variants: Optional[Dict[str, Any]] = None,
    ) -> Callable:
        if allowed_states is None:
            allowed_states = []
        if routes is None:
            routes = {}
        if feature_variants is None:
            feature_variants = {}

        return lambda: successful_authorization_handler(
            {
                f"{os.environ['AUTH0_CLAIM_NAMESPACE']}/app_metadata": {
                    "stateCode": f"{state_code.lower()}",
                    "allowedStates": allowed_states,
                    "externalId": external_id,
                    "routes": routes,
                    "featureVariants": feature_variants,
                    "firstName": first_name,
                    "lastName": last_name,
                },
                f"{os.environ['AUTH0_CLAIM_NAMESPACE']}/email_address": email_address,
                "azp": authorized_party,
            }
        )


class TestWorkflowsRoutes(WorkflowsBlueprintTestCase):
    """Implements tests for the Workflows routes."""

    def setUp(self) -> None:
        super().setUp()

        self.allowed_twilio_patch = mock.patch(
            "recidiviz.case_triage.workflows.workflows_routes.allowed_twilio_dev_recipient",
            return_value=True,
        )

        self.allowed_twilio_patch.start()

        self.old_auth_claim_namespace = os.environ.get("AUTH0_CLAIM_NAMESPACE", None)
        os.environ["AUTH0_CLAIM_NAMESPACE"] = "https://recidiviz-test"
        self.fake_url = "http://fake-url.com"
        self.allowed_url_secret = TOMIS_TRANSPORT_CONFIG.test_url_secret

    def tearDown(self) -> None:
        self.allowed_twilio_patch.stop()
        super().tearDown()

    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_proxy_defaults(self, mock_get_secret: MagicMock) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz",
            "test_user@recidiviz.org",
            ["US_TN"],
            on_successful_authorization_recidiviz_only,
        )

        mock_get_secret.return_value = self.fake_url
        proxy_response = "test response"
        timeout = 360  # default defined in api_schemas.py

        with (
            responses.RequestsMock(assert_all_requests_are_fired=True) as rsps,
            self.assertLogs(level="INFO") as log,
        ):
            rsps.add(
                responses.GET,
                self.fake_url,
                body=proxy_response,
                match=[responses.matchers.request_kwargs_matcher({"timeout": timeout})],
            )
            response = self.test_client.post(
                "/workflows/proxy",
                json={"url_secret": self.allowed_url_secret, "method": "GET"},
            )
            self.assertEqual(response.get_data(as_text=True), proxy_response)
            self.assertIn(
                f"INFO:root:Workflows proxy: [test_user@recidiviz.org] is sending a [GET] request to url_secret [{self.allowed_url_secret}]",
                log.output,
            )
            for line in log.output:
                self.assertNotIn(self.fake_url, line)
        mock_get_secret.assert_called_once_with(self.allowed_url_secret)

    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_proxy(self, mock_get_secret: MagicMock) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz",
            "test_user@recidiviz.org",
            ["US_TN"],
            on_successful_authorization_recidiviz_only,
        )

        mock_get_secret.return_value = self.fake_url
        proxy_response = "test response"
        timeout = 99
        headers = {"header_key": "header_value"}

        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(
                responses.PUT,
                self.fake_url,
                body=proxy_response,
                match=[
                    responses.matchers.request_kwargs_matcher({"timeout": timeout}),
                    responses.matchers.header_matcher(headers),
                ],
            )
            response = self.test_client.post(
                "/workflows/proxy",
                json={
                    "url_secret": self.allowed_url_secret,
                    "method": "PUT",
                    "json": {"key": "value"},
                    "headers": headers,
                    "timeout": timeout,
                },
            )
            self.assertEqual(response.get_data(as_text=True), proxy_response)

    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_proxy_missing_secret(self, mock_get_secret: MagicMock) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz",
            "test_user@recidiviz.org",
            ["US_TN"],
            on_successful_authorization_recidiviz_only,
        )

        mock_get_secret.return_value = None

        response = self.test_client.post(
            "/workflows/proxy",
            json={"url_secret": self.allowed_url_secret, "method": "GET"},
        )
        self.assertEqual(response.status_code, 404, response.get_data(as_text=True))

    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_proxy_disallowed_secret(self, mock_get_secret: MagicMock) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz",
            "test_user@recidiviz.org",
            ["US_TN"],
            on_successful_authorization_recidiviz_only,
        )
        mock_get_secret.return_value = self.fake_url

        for url_secret in [
            "twilio_auth_token",
            "workflows_us_tn_tomis2_api_credentials",
        ]:
            with responses.RequestsMock(assert_all_requests_are_fired=False) as rsps:
                response = self.test_client.post(
                    "/workflows/proxy",
                    json={"url_secret": url_secret, "method": "GET"},
                )
                self.assertEqual(
                    response.status_code,
                    HTTPStatus.FORBIDDEN,
                    response.get_data(as_text=True),
                )
                self.assertNotIn(url_secret, response.get_data(as_text=True))
                self.assertEqual(len(rsps.calls), 0)

        mock_get_secret.assert_not_called()

    def test_proxy_allowed_url_secrets(self) -> None:
        self.assertEqual(
            {
                "workflows_us_ia_early_discharge_test_url",
                "workflows_us_ia_early_discharge_url",
                "workflows_us_nd_early_termination_test_url",
                "workflows_us_nd_early_termination_url",
                "workflows_us_tn_tomis2_api_test_url",
                "workflows_us_tn_tomis2_api_url",
            },
            PROXY_ALLOWED_URL_SECRETS,
        )

    def test_proxy_not_authorized(self) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_id",
            "test_user@recidiviz.org",
            [],
            on_successful_authorization_recidiviz_only,
        )

        response = self.test_client.post(
            "/workflows/proxy",
            json={"url_secret": "foo", "method": "GET"},
        )
        self.assertEqual(
            response.status_code,
            HTTPStatus.UNAUTHORIZED,
            response.get_data(as_text=True),
        )

    def test_init(self) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz", allowed_states=["US_TN"]
        )

        response = self.test_client.get(
            "/workflows/US_TN/init", headers={"Origin": "http://localhost:3000"}
        )
        response_json = assert_type(response.get_json(), dict)
        self.assertEqual(response.status_code, HTTPStatus.OK, response_json)

    def test_init_not_authorized(self) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect("us_id")

        response = self.test_client.get("/workflows/US_TN/init")
        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)

    def test_insert_tepe_contact_note_passthrough(self) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz", allowed_states=["US_TN"]
        )

        response = self.test_client.post(
            "/workflows/external_request/US_TN/insert_tepe_contact_note",
            headers={"Origin": "http://localhost:3000"},
            json={},
        )
        response_json = assert_type(response.get_json(), dict)
        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST, response_json)

    def test_insert_tepe_contact_note_not_authorized(self) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect("us_id")

        response = self.test_client.post(
            "/workflows/external_request/US_TN/insert_tepe_contact_note", json={}
        )
        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)

    def test_insert_tepe_contact_note_facilities_only_denied(self) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", external_id=STAFF_ID, routes={"workflowsFacilities": True}
        )

        request_body = {
            "personExternalId": PERSON_EXTERNAL_ID,
            "staffId": STAFF_ID,
            "contactNoteDateTime": str(datetime.datetime.now()),
            "contactNote": {1: ["Line 1", "Line 2"]},
        }

        response = self.test_client.post(
            "/workflows/external_request/US_TN/insert_tepe_contact_note",
            headers={"Origin": "http://localhost:3000"},
            json=request_body,
        )
        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsTnContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_insert_tepe_contact_note_success(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", external_id=STAFF_ID, routes={"workflowsSupervision": True}
        )

        expected_task_body = {
            "person_external_id": PERSON_EXTERNAL_ID,
            "should_queue_task": False,
            "staff_id": STAFF_ID,
            "contact_note_date_time": "2023-01-01T01:23:45",
            "contact_note": {"1": ["Line 1", "Line 2"]},
            "contact_type_codes": ["TEPE"],
        }
        mock_interface.return_value.to_cloud_task_payload.return_value = (
            expected_task_body
        )

        request_body = {
            "personExternalId": PERSON_EXTERNAL_ID,
            "staffId": STAFF_ID,
            "contactNoteDateTime": str(datetime.datetime.now()),
            "contactNote": {1: ["Line 1", "Line 2"]},
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TN/insert_tepe_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        mock_task_manager.return_value.create_task.assert_called_once()
        self.assertEqual(
            mock_task_manager.return_value.create_task.call_args.kwargs["body"],
            expected_task_body,
        )
        self.assertIn(
            "/US_TN/insert_contact_note",
            mock_task_manager.return_value.create_task.call_args.kwargs["absolute_uri"],
        )
        mock_interface.return_value.execute.assert_not_called()
        mock_interface.return_value.create_status_tracker.return_value.set_status.assert_called_with(
            ExternalSystemRequestStatus.IN_PROGRESS
        )
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsTnContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_insert_tepe_contact_note_no_queue_success(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", external_id=STAFF_ID, routes={"workflowsSupervision": True}
        )

        request_body = {
            "personExternalId": PERSON_EXTERNAL_ID,
            "staffId": STAFF_ID,
            "contactNoteDateTime": str(datetime.datetime.now()),
            "contactNote": {1: ["Line 1", "Line 2"]},
            "shouldQueueTask": False,
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TN/insert_tepe_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        expected_data = UsTnContactNoteRequestData(
            should_queue_task=False,
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=datetime.datetime(2023, 1, 1, 1, 23, 45),
            contact_note={1: ["Line 1", "Line 2"]},
            contact_type_codes=[UsTnContactTypeCode.TEPE],
        )
        mock_task_manager.return_value.create_task.assert_not_called()
        mock_interface.assert_called_once_with(expected_data)
        mock_interface.return_value.execute.assert_called_once()
        mock_interface.return_value.create_status_tracker.return_value.set_status.assert_called_with(
            ExternalSystemRequestStatus.SUCCESS
        )
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsTnContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_insert_tepe_contact_note_exception(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", external_id=STAFF_ID, routes={"workflowsSupervision": True}
        )

        request_body = {
            "personExternalId": PERSON_EXTERNAL_ID,
            "staffId": STAFF_ID,
            "contactNoteDateTime": str(datetime.datetime.now()),
            "contactNote": {1: ["Line 1", "Line 2"]},
        }

        mock_task_manager.return_value.create_task.side_effect = Exception

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TN/insert_tepe_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        mock_task_manager.return_value.create_task.assert_called_once()
        mock_interface.return_value.create_status_tracker.return_value.set_status.assert_called_with(
            ExternalSystemRequestStatus.FAILURE
        )
        self.assertEqual(response.status_code, HTTPStatus.INTERNAL_SERVER_ERROR)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsTnContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_insert_tepe_contact_note_missing_param(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", external_id=STAFF_ID, routes={"workflowsSupervision": True}
        )

        # No contactNoteDateTime
        request_body = {
            "personExternalId": PERSON_EXTERNAL_ID,
            "staffId": STAFF_ID,
            "contactNote": {1: ["Line 1", "Line 2"]},
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TN/insert_tepe_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        mock_task_manager.return_value.create_task.assert_not_called()
        mock_interface.return_value.execute.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)

    def test_handle_insert_tepe_contact_note_unsupported_state(self) -> None:
        # This route is a Cloud Tasks target only, authenticated via
        # validate_cloud_task_request rather than the mocked Auth0 handler, so
        # an unsupported state falls through to the route's own state check.
        request_body = {
            "person_external_id": PERSON_EXTERNAL_ID,
            "staff_id": STAFF_ID,
            "contact_note": {1: ["Line 1", "Line 2"]},
            "contact_note_date_time": str(datetime.datetime.now()),
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_ID/handle_insert_tepe_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )
        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)

    def test_handle_insert_tepe_contact_note_missing_param(
        self,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", external_id=STAFF_ID, routes={"workflowsSupervision": True}
        )

        request_body = {
            "person_external_id": PERSON_EXTERNAL_ID,
            "staff_id": STAFF_ID,
            "contact_note": {1: ["Line 1", "Line 2"]},
        }
        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TN/handle_insert_tepe_contact_note",
                json=request_body,
                headers={
                    "Origin": "http://localhost:3000",
                    "User-Agent": "Google-Cloud-Tasks",
                },
            )
        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsTnContactNoteWritebackExecutor",
        autospec=True,
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_handle_insert_tepe_contact_note_success(
        self, mock_interface: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", external_id=STAFF_ID, routes={"workflowsSupervision": True}
        )

        request_body = {
            "person_external_id": PERSON_EXTERNAL_ID,
            "staff_id": STAFF_ID,
            "contact_note": {1: ["Line 1", "Line 2"]},
            "contact_note_date_time": str(datetime.datetime.now()),
        }
        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TN/handle_insert_tepe_contact_note",
                headers={
                    "Origin": "http://localhost:3000",
                    "User-Agent": "Google-Cloud-Tasks",
                },
                json=request_body,
            )

        expected_data = UsTnContactNoteRequestData(
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=datetime.datetime(2023, 1, 1, 1, 23, 45),
            contact_note={1: ["Line 1", "Line 2"]},
            contact_type_codes=[UsTnContactTypeCode.TEPE],
        )
        mock_interface.assert_called_once_with(expected_data)
        mock_interface.return_value.execute.assert_called_once()
        mock_interface.return_value.create_status_tracker.return_value.set_status.assert_called_with(
            ExternalSystemRequestStatus.SUCCESS
        )
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsTnContactNoteWritebackExecutor",
        autospec=True,
    )
    def test_handle_insert_tepe_contact_note_exception(
        self, mock_interface: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", external_id=STAFF_ID, routes={"workflowsSupervision": True}
        )

        mock_interface.return_value.execute.side_effect = Exception("It broke!")

        request_body = {
            "person_external_id": PERSON_EXTERNAL_ID,
            "staff_id": STAFF_ID,
            "contact_note": {1: ["Line 1", "Line 2"]},
            "contact_note_date_time": str(datetime.datetime.now()),
        }
        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TN/handle_insert_tepe_contact_note",
                json=request_body,
                headers={
                    "Origin": "http://localhost:3000",
                    "User-Agent": "Google-Cloud-Tasks",
                },
            )
        mock_interface.return_value.create_status_tracker.return_value.set_status.assert_called_with(
            ExternalSystemRequestStatus.FAILURE
        )
        self.assertEqual(response.status_code, HTTPStatus.INTERNAL_SERVER_ERROR)

    @freeze_time("2023-01-01 01:23:45")
    def test_insert_contact_note_state_mismatch(self) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", external_id=STAFF_ID, routes={"workflowsSupervision": True}
        )

        request_body = {
            "stateCode": "US_CO",
            "personExternalId": PERSON_EXTERNAL_ID,
            "personExternalIdType": "US_CO_OFFENDERID",
            "staffId": STAFF_ID,
            "staffIdType": "US_CO_PARTYID",
            "contactOffice": "100000001",
            "contactNoteDateTime": "2022-12-31T18:00:00",
            "contactLocation": "OV2",
            "contactMethod": "2",
            "contactDurationMinutes": 30,
            "noteBody": "Test note",
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TN/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )
        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)
        response_json = assert_type(response.get_json(), dict)
        self.assertIn("does not match", response_json["message"])

    def test_insert_contact_note_missing_state_code(self) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", external_id=STAFF_ID, routes={"workflowsSupervision": True}
        )

        request_body = {
            "personExternalId": PERSON_EXTERNAL_ID,
            "personExternalIdType": "US_TN_DOC",
            "staffId": STAFF_ID,
            "staffIdType": "US_TN_STAFF_TOMIS",
            "contactNoteDateTime": "2023-01-01T01:23:45",
            "contactNote": {1: ["Line 1"]},
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TN/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )
        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsTnContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_insert_contact_note_us_tn_success(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", external_id=STAFF_ID, routes={"workflowsSupervision": True}
        )

        request_body = {
            "stateCode": "US_TN",
            "personExternalId": PERSON_EXTERNAL_ID,
            "personExternalIdType": "US_TN_DOC",
            "staffId": STAFF_ID,
            "staffIdType": "US_TN_STAFF_TOMIS",
            "contactNoteDateTime": "2023-01-01T01:23:45",
            "contactNote": {1: ["Line 1", "Line 2"]},
            "contactTypeCodes": ["TEPE"],
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TN/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        mock_task_manager.return_value.create_task.assert_called_once()
        self.assertIn(
            "/US_TN/insert_contact_note",
            mock_task_manager.return_value.create_task.call_args.kwargs["absolute_uri"],
        )
        mock_interface.return_value.execute.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsTnContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_insert_contact_note_us_tn_no_queue(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", external_id=STAFF_ID, routes={"workflowsSupervision": True}
        )

        request_body = {
            "stateCode": "US_TN",
            "personExternalId": PERSON_EXTERNAL_ID,
            "personExternalIdType": "US_TN_DOC",
            "staffId": STAFF_ID,
            "staffIdType": "US_TN_STAFF_TOMIS",
            "contactNoteDateTime": "2023-01-01T01:23:45",
            "contactNote": {1: ["Line 1", "Line 2"]},
            "contactTypeCodes": ["TEPE"],
            "shouldQueueTask": False,
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TN/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        expected_data = UsTnContactNoteRequestData(
            state_code="US_TN",
            should_queue_task=False,
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=datetime.datetime(2023, 1, 1, 1, 23, 45),
            contact_note={1: ["Line 1", "Line 2"]},
            contact_type_codes=[UsTnContactTypeCode.TEPE],
        )
        mock_task_manager.return_value.create_task.assert_not_called()
        mock_interface.assert_called_once_with(expected_data)
        mock_interface.return_value.execute.assert_called_once()
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsTnContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_insert_contact_note_us_tn_reio_no_queue(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", external_id=STAFF_ID, routes={"workflowsSupervision": True}
        )

        request_body = {
            "stateCode": "US_TN",
            "personExternalId": PERSON_EXTERNAL_ID,
            "personExternalIdType": "US_TN_DOC",
            "staffId": STAFF_ID,
            "staffIdType": "US_TN_STAFF_TOMIS",
            "contactNoteDateTime": "2023-01-01T01:23:45",
            "contactNote": {1: ["Line 1", "Line 2"]},
            "contactTypeCodes": ["REIO"],
            "contactNoteId": CONTACT_NOTE_ID,
            "shouldQueueTask": False,
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TN/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        expected_data = UsTnContactNoteRequestData(
            state_code="US_TN",
            should_queue_task=False,
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type=US_TN_DOC,
            staff_id=STAFF_ID,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=datetime.datetime(2023, 1, 1, 1, 23, 45),
            contact_note={1: ["Line 1", "Line 2"]},
            contact_type_codes=[UsTnContactTypeCode.REIO],
            contact_note_id=CONTACT_NOTE_ID,
        )
        mock_task_manager.return_value.create_task.assert_not_called()
        mock_interface.assert_called_once_with(expected_data)
        mock_interface.return_value.execute.assert_called_once()
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_insert_contact_note_us_co_success(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"workflowsSupervision": True},
            first_name="Jane",
            last_name="Smith",
        )

        request_body = {
            "stateCode": "US_CO",
            "personExternalId": PERSON_EXTERNAL_ID,
            "personExternalIdType": "US_CO_OFFENDERID",
            "staffId": STAFF_ID,
            "staffIdType": "US_CO_PARTYID",
            "contactOffice": "100000001",
            "contactNoteDateTime": "2022-12-31T18:00:00",
            "contactLocation": "OV2",
            "contactMethod": "2",
            "contactDurationMinutes": 30,
            "noteBody": "Test note body",
            "shouldQueueTask": False,
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_CO/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        expected_data = UsCoContactNoteRequestData(
            state_code="US_CO",
            should_queue_task=False,
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type="US_CO_OFFENDERID",
            staff_id=STAFF_ID,
            staff_id_type="US_CO_PARTYID",
            contact_office="100000001",
            contact_note_date_time=datetime.datetime(2022, 12, 31, 18, 0, 0),
            contact_location=UsCoContactLocation.OFFICE,
            contact_method=UsCoContactMethod.OFFENDER_FTF,
            contact_duration_minutes=30,
            note_body="Test note body",
            author_given_names="Jane",
            author_surname="Smith",
        )
        mock_task_manager.return_value.create_task.assert_not_called()
        mock_interface.assert_called_once_with(expected_data)
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_insert_contact_note_us_co_enqueues(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"workflowsSupervision": True},
            first_name="Jane",
            last_name="Smith",
        )

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_CO/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json={
                    "stateCode": "US_CO",
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": STAFF_ID,
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2022-12-31T18:00:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "noteBody": "Test note body",
                },
            )

        self.assertEqual(HTTPStatus.OK, response.status_code)
        mock_task_manager.return_value.create_task.assert_called_once()
        self.assertEqual(
            "http://localhost:5000/workflows/external_request/US_CO/insert_contact_note",
            mock_task_manager.return_value.create_task.call_args.kwargs["absolute_uri"],
        )
        # The Cloud Tasks redelivery has no Auth0 token, so the queued request must
        # already carry the author name.
        mock_interface.assert_called_once_with(
            UsCoContactNoteRequestData(
                state_code="US_CO",
                should_queue_task=True,
                person_external_id=PERSON_EXTERNAL_ID,
                person_external_id_type="US_CO_OFFENDERID",
                staff_id=STAFF_ID,
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime.datetime(2022, 12, 31, 18, 0, 0),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                note_body="Test note body",
                author_given_names="Jane",
                author_surname="Smith",
            )
        )
        mock_interface.return_value.execute.assert_not_called()

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_insert_contact_note_us_co_enqueues_contact_codes(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"workflowsSupervision": True},
            first_name="Jane",
            last_name="Smith",
        )

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_CO/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json={
                    "stateCode": "US_CO",
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": STAFF_ID,
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2022-12-31T18:00:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "noteBody": "Test note body",
                    "contactCodes": [
                        {"code": "008", "status": "002", "location": "Office"},
                        {
                            "code": "035",
                            "dateServed": "2022-12-30",
                            "reason": "Report weekly.",
                        },
                    ],
                },
            )

        self.assertEqual(HTTPStatus.OK, response.status_code)
        mock_task_manager.return_value.create_task.assert_called_once()
        mock_interface.assert_called_once_with(
            UsCoContactNoteRequestData(
                state_code="US_CO",
                should_queue_task=True,
                person_external_id=PERSON_EXTERNAL_ID,
                person_external_id_type="US_CO_OFFENDERID",
                staff_id=STAFF_ID,
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime.datetime(2022, 12, 31, 18, 0, 0),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                note_body="Test note body",
                author_given_names="Jane",
                author_surname="Smith",
                contact_codes=[
                    UsCoEquipmentRequestData(
                        code="008",
                        status=UsCoEquipmentStatus.EQUIPMENT_CHECK_ALL_GOOD,
                        location="Office",
                    ),
                    UsCoDirectiveLawfulOrderRequestData(
                        code="035",
                        date_served=datetime.date(2022, 12, 30),
                        reason="Report weekly.",
                    ),
                ],
            )
        )
        mock_interface.return_value.execute.assert_not_called()

    def test_insert_contact_note_us_co_invalid_contact_code_logs_no_input(
        self,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co", external_id=STAFF_ID, routes={"workflowsSupervision": True}
        )

        with self.test_app.test_request_context(), self.assertLogs(
            level="ERROR"
        ) as logs:
            response = self.test_client.post(
                "/workflows/external_request/US_CO/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json={
                    "stateCode": "US_CO",
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": STAFF_ID,
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2022-12-31T18:00:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "noteBody": "Test note body",
                    "contactCodes": [
                        {
                            "code": "043",
                            "employerName": (
                                "Synthetic Employer Name That Runs Past Fifty Chars!"
                            ),
                        },
                    ],
                },
            )

        self.assertEqual(HTTPStatus.BAD_REQUEST, response.status_code)
        self.assertEqual(
            [
                "ERROR:root:Schema validation failed: 1 validation error for "
                "tagged-union[UsAzContactNoteRequestData,UsCoContactNoteRequestData,"
                "function-after[validate_contact_note_id(), "
                "UsTnContactNoteRequestData]]\n"
                "US_CO.contactCodes.0.043.employerName\n"
                "  Value error, Employer name has [51] characters; eOMIS allows at "
                "most [50]. [type=value_error]\n"
                "    For further information visit "
                f"https://errors.pydantic.dev/{version_short()}/v/value_error"
            ],
            logs.output,
        )

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_insert_contact_note_us_co_recidiviz_user_is_unnamed(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz",
            allowed_states=["US_CO"],
            first_name="Rory",
            last_name="Recidiviz",
        )

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_CO/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json={
                    "stateCode": "US_CO",
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": STAFF_ID,
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2022-12-31T18:00:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "noteBody": "Test note body",
                    "shouldQueueTask": False,
                },
            )

        self.assertEqual(HTTPStatus.OK, response.status_code)
        mock_task_manager.return_value.create_task.assert_not_called()
        mock_interface.assert_called_once_with(
            UsCoContactNoteRequestData(
                state_code="US_CO",
                should_queue_task=False,
                person_external_id=PERSON_EXTERNAL_ID,
                person_external_id_type="US_CO_OFFENDERID",
                staff_id=STAFF_ID,
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime.datetime(2022, 12, 31, 18, 0, 0),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                note_body="Test note body",
                author_given_names="",
                author_surname="",
            )
        )

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.in_gcp_production",
        return_value=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_insert_contact_note_us_co_recidiviz_user_denied_in_production(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
        _mock_in_gcp_production: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz", allowed_states=["US_CO"]
        )

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_CO/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json={
                    "stateCode": "US_CO",
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": STAFF_ID,
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2022-12-31T18:00:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "noteBody": "Test note body",
                },
            )

        self.assertEqual(HTTPStatus.FORBIDDEN, response.status_code)
        self.assertEqual(
            {
                "message": "Recidiviz users cannot write contact notes to eOMIS in "
                "production"
            },
            response.get_json(),
        )
        mock_task_manager.return_value.create_task.assert_not_called()
        mock_interface.assert_not_called()

    @patch(
        "recidiviz.case_triage.helpers._verify_cloud_task_oidc_token", return_value=True
    )
    @patch("recidiviz.case_triage.helpers.in_gcp", return_value=True)
    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.in_gcp_production",
        return_value=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    def test_insert_contact_note_us_co_cloud_task_redelivery_allowed_in_production(
        self,
        mock_interface: MagicMock,
        _mock_in_gcp_production: MagicMock,
        _mock_in_gcp: MagicMock,
        _mock_verify_token: MagicMock,
    ) -> None:
        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_CO/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json={
                    "stateCode": "US_CO",
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": STAFF_ID,
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2022-12-31T18:00:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "noteBody": "Test note body",
                    "shouldQueueTask": False,
                    "authorGivenNames": "Jane",
                    "authorSurname": "Smith",
                },
            )

        self.assertEqual(HTTPStatus.OK, response.status_code)
        self.mock_authorization_handler.assert_not_called()
        mock_interface.assert_called_once_with(
            UsCoContactNoteRequestData(
                state_code="US_CO",
                should_queue_task=False,
                person_external_id=PERSON_EXTERNAL_ID,
                person_external_id_type="US_CO_OFFENDERID",
                staff_id=STAFF_ID,
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime.datetime(2022, 12, 31, 18, 0, 0),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                note_body="Test note body",
                author_given_names="Jane",
                author_surname="Smith",
            )
        )

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    @patch(
        "recidiviz.case_triage.helpers._verify_cloud_task_oidc_token", return_value=True
    )
    @patch("recidiviz.case_triage.helpers.in_gcp", return_value=True)
    @freeze_time("2023-01-01 01:23:45")
    def test_insert_contact_note_us_co_cloud_task_redelivery_keeps_queued_author_name(
        self,
        _mock_in_gcp: MagicMock,
        _mock_verify_token: MagicMock,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        """The Cloud Task redelivery carries no Auth0 token, so the route skips
        authorization and saves the author name the enqueue request queued."""
        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_CO/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json={
                    "stateCode": "US_CO",
                    "personExternalId": PERSON_EXTERNAL_ID,
                    "personExternalIdType": "US_CO_OFFENDERID",
                    "staffId": STAFF_ID,
                    "staffIdType": "US_CO_PARTYID",
                    "contactOffice": "100000001",
                    "contactNoteDateTime": "2022-12-31T18:00:00",
                    "contactLocation": "OV2",
                    "contactMethod": "2",
                    "contactDurationMinutes": 30,
                    "noteBody": "Test note body",
                    "shouldQueueTask": False,
                    "authorGivenNames": "Jane",
                    "authorSurname": "Smith",
                },
            )

        self.assertEqual(HTTPStatus.OK, response.status_code)
        self.mock_authorization_handler.assert_not_called()
        mock_task_manager.return_value.create_task.assert_not_called()
        # The redelivery keeps the author name the enqueue leg queued.
        mock_interface.assert_called_once_with(
            UsCoContactNoteRequestData(
                state_code="US_CO",
                should_queue_task=False,
                person_external_id=PERSON_EXTERNAL_ID,
                person_external_id_type="US_CO_OFFENDERID",
                staff_id=STAFF_ID,
                staff_id_type="US_CO_PARTYID",
                contact_office="100000001",
                contact_note_date_time=datetime.datetime(2022, 12, 31, 18, 0, 0),
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                note_body="Test note body",
                author_given_names="Jane",
                author_surname="Smith",
            )
        )
        mock_interface.return_value.execute.assert_called_once()

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsAzContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_insert_contact_note_us_az_success(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_az",
            external_id=STAFF_ID,
            routes={"workflowsSupervision": True},
            first_name="Jane",
            last_name="Smith",
        )

        request_body = {
            "stateCode": "US_AZ",
            "personExternalId": PERSON_EXTERNAL_ID,
            "personExternalIdType": "US_AZ_ADC_NUMBER",
            "staffId": STAFF_ID,
            "staffIdType": "US_AZ_PERSON_ID",
            "contactNoteDateTime": "2023-01-01T01:23:45",
            "contactCodes": ["Face to Face", "Residence"],
            "noteType": "Field Visit",
            "noteBody": "Test note body",
            "shouldQueueTask": False,
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_AZ/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        expected_data = UsAzContactNoteRequestData(
            state_code="US_AZ",
            should_queue_task=False,
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type="US_AZ_ADC_NUMBER",
            staff_id=STAFF_ID,
            staff_id_type="US_AZ_PERSON_ID",
            contact_note_date_time=datetime.datetime(2023, 1, 1, 1, 23, 45),
            contact_codes=[UsAzContactCode.FACE_TO_FACE, UsAzContactCode.RESIDENCE],
            note_type=UsAzCaseNoteType.FIELD_VISIT,
            note_body="Test note body",
            author_given_names="Jane",
            author_surname="Smith",
        )
        mock_task_manager.return_value.create_task.assert_not_called()
        mock_interface.assert_called_once_with(expected_data)
        mock_interface.return_value.execute.assert_called_once()
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsAzContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_insert_contact_note_us_az_replaces_author_name_in_request(
        self,
        _mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_az",
            external_id=STAFF_ID,
            routes={"workflowsSupervision": True},
            first_name="Jane",
            last_name="Smith",
        )

        request_body = {
            "stateCode": "US_AZ",
            "personExternalId": PERSON_EXTERNAL_ID,
            "personExternalIdType": "US_AZ_ADC_NUMBER",
            "staffId": STAFF_ID,
            "staffIdType": "US_AZ_PERSON_ID",
            "contactNoteDateTime": "2023-01-01T01:23:45",
            "contactCodes": ["Face to Face", "Residence"],
            "noteType": "Field Visit",
            "noteBody": "Test note body",
            "shouldQueueTask": False,
            "authorGivenNames": "Robert",
            "authorSurname": "Jones",
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_AZ/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        expected_data = UsAzContactNoteRequestData(
            state_code="US_AZ",
            should_queue_task=False,
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type="US_AZ_ADC_NUMBER",
            staff_id=STAFF_ID,
            staff_id_type="US_AZ_PERSON_ID",
            contact_note_date_time=datetime.datetime(2023, 1, 1, 1, 23, 45),
            contact_codes=[UsAzContactCode.FACE_TO_FACE, UsAzContactCode.RESIDENCE],
            note_type=UsAzCaseNoteType.FIELD_VISIT,
            note_body="Test note body",
            author_given_names="Jane",
            author_surname="Smith",
        )
        mock_interface.assert_called_once_with(expected_data)
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsAzContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_insert_contact_note_us_az_recidiviz_user_is_not_named(
        self,
        _mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz",
            allowed_states=["US_AZ"],
            first_name="Jane",
            last_name="Smith",
        )

        request_body = {
            "stateCode": "US_AZ",
            "personExternalId": PERSON_EXTERNAL_ID,
            "personExternalIdType": "US_AZ_ADC_NUMBER",
            "staffId": STAFF_ID,
            "staffIdType": "US_AZ_PERSON_ID",
            "contactNoteDateTime": "2023-01-01T01:23:45",
            "contactCodes": ["Face to Face", "Residence"],
            "noteType": "Field Visit",
            "noteBody": "Test note body",
            "shouldQueueTask": False,
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_AZ/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        expected_data = UsAzContactNoteRequestData(
            state_code="US_AZ",
            should_queue_task=False,
            person_external_id=PERSON_EXTERNAL_ID,
            person_external_id_type="US_AZ_ADC_NUMBER",
            staff_id=STAFF_ID,
            staff_id_type="US_AZ_PERSON_ID",
            contact_note_date_time=datetime.datetime(2023, 1, 1, 1, 23, 45),
            contact_codes=[UsAzContactCode.FACE_TO_FACE, UsAzContactCode.RESIDENCE],
            note_type=UsAzCaseNoteType.FIELD_VISIT,
            note_body="Test note body",
            author_given_names="",
            author_surname="",
        )
        mock_interface.assert_called_once_with(expected_data)
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_insert_contact_note_us_az_queued_payload_carries_author_name(
        self,
        mock_task_manager: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_az",
            external_id=STAFF_ID,
            routes={"workflowsSupervision": True},
            first_name="Jane",
            last_name="Smith",
        )

        request_body = {
            "stateCode": "US_AZ",
            "personExternalId": PERSON_EXTERNAL_ID,
            "personExternalIdType": "US_AZ_ADC_NUMBER",
            "staffId": STAFF_ID,
            "staffIdType": "US_AZ_PERSON_ID",
            "contactNoteDateTime": "2023-01-01T01:23:45",
            "contactCodes": ["Face to Face", "Residence"],
            "noteType": "Field Visit",
            "noteBody": "Test note body",
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_AZ/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        self.assertEqual(
            {
                "should_queue_task": False,
                "state_code": "US_AZ",
                "person_external_id": PERSON_EXTERNAL_ID,
                "person_external_id_type": "US_AZ_ADC_NUMBER",
                "staff_id": STAFF_ID,
                "staff_id_type": "US_AZ_PERSON_ID",
                "contact_note_date_time": "2023-01-01T01:23:45",
                "system_type": "SUPERVISION",
                "contact_codes": ["Face to Face", "Residence"],
                "note_type": "Field Visit",
                "note_body": "Test note body",
                "author_given_names": "Jane",
                "author_surname": "Smith",
            },
            mock_task_manager.return_value.create_task.call_args.kwargs["body"],
        )
        self.assertEqual(response.status_code, HTTPStatus.OK)

    def test_insert_contact_note_unsupported_state(self) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_nd", routes={"workflowsSupervision": True}
        )

        request_body = {
            "stateCode": "US_ND",
            "personExternalId": PERSON_EXTERNAL_ID,
            "personExternalIdType": "US_ND_ELITE",
            "staffId": STAFF_ID,
            "staffIdType": "US_ND_STAFF_ID",
            "contactNoteDateTime": "2023-01-01T01:23:45",
            "noteBody": "Test",
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_ND/insert_contact_note",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )
        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)

    def test_insert_contact_note_not_authorized(self) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect("us_id")

        response = self.test_client.post(
            "/workflows/external_request/US_TN/insert_contact_note", json={}
        )
        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)

    def test_insert_contact_note_facilities_only_denied(self) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", external_id=STAFF_ID, routes={"workflowsFacilities": True}
        )

        request_body = {
            "stateCode": "US_TN",
            "personExternalId": PERSON_EXTERNAL_ID,
            "personExternalIdType": "US_TN_DOC",
            "staffId": STAFF_ID,
            "staffIdType": "US_TN_STAFF_TOMIS",
            "contactNoteDateTime": "2023-01-01T01:23:45",
            "contactNote": {1: ["Line 1", "Line 2"]},
            "contactTypeCodes": ["TEPE"],
        }

        response = self.test_client.post(
            "/workflows/external_request/US_TN/insert_contact_note",
            headers={"Origin": "http://localhost:3000"},
            json=request_body,
        )
        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)

    def test_contact_note_writeback_state_codes(self) -> None:
        self.assertEqual(
            CONTACT_NOTE_WRITEBACK_STATE_CODES,
            {StateCode.US_AZ, StateCode.US_CO, StateCode.US_TN},
        )

    def _post_us_co_contact_note(
        self,
        *,
        headers: dict[str, str],
        system_type: WorkflowsSystemType | None = None,
        staff_id: str = STAFF_ID,
    ) -> TestResponse:
        request_body = {
            "stateCode": "US_CO",
            "personExternalId": PERSON_EXTERNAL_ID,
            "personExternalIdType": "US_CO_OFFENDERID",
            "staffId": staff_id,
            "staffIdType": "US_CO_PARTYID",
            "contactOffice": "100000001",
            "contactNoteDateTime": "2023-01-01T01:23:45",
            "contactLocation": "OV2",
            "contactMethod": "2",
            "contactDurationMinutes": 30,
            "noteBody": "Test note body",
            "shouldQueueTask": False,
        }
        if system_type is not None:
            request_body["systemType"] = system_type.value
        with self.test_app.test_request_context():
            return self.test_client.post(
                "/workflows/external_request/US_CO/insert_contact_note",
                headers=headers,
                json=request_body,
            )

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    def test_insert_contact_note_meetings_native_request_without_origin(
        self, mock_interface: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )

        response = self._post_us_co_contact_note(headers={})

        self.assertEqual(response.status_code, HTTPStatus.OK)
        mock_interface.return_value.execute.assert_called_once()

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    def test_insert_contact_note_meetings_web_origin(
        self, mock_interface: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )

        response = self._post_us_co_contact_note(
            headers={"Origin": "https://meet-staging.recidiviz.org"}
        )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        mock_interface.return_value.execute.assert_called_once()

    def test_insert_contact_note_other_client_without_origin_denied(self) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"workflowsSupervision": True},
            authorized_party="some-other-client-id",
        )

        response = self._post_us_co_contact_note(headers={})

        self.assertEqual(response.status_code, HTTPStatus.FORBIDDEN)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.workflows_authorization.get_workflows_enabled_states",
        return_value=[],
    )
    def test_insert_contact_note_state_without_workflows(
        self, _mock_enabled_states: MagicMock, mock_interface: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )

        response = self._post_us_co_contact_note(headers={})

        self.assertEqual(response.status_code, HTTPStatus.OK)
        mock_interface.return_value.execute.assert_called_once()

    @patch(
        "recidiviz.case_triage.workflows.workflows_authorization.get_workflows_enabled_states",
        return_value=[],
    )
    def test_insert_contact_note_workflows_only_denied_without_workflows(
        self, _mock_enabled_states: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"workflowsSupervision": True},
        )

        response = self._post_us_co_contact_note(
            headers={"Origin": "http://localhost:3000"}
        )

        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.workflows_authorization.get_workflows_enabled_states",
        return_value=["US_CO"],
    )
    def test_insert_contact_note_workflows_only_allowed_with_workflows(
        self, _mock_enabled_states: MagicMock, mock_interface: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"workflowsSupervision": True},
        )

        response = self._post_us_co_contact_note(
            headers={"Origin": "http://localhost:3000"}
        )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        mock_interface.return_value.execute.assert_called_once()

    def test_insert_contact_note_meetings_facilities_only_denied_for_supervision(
        self,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsFacilities": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )

        response = self._post_us_co_contact_note(headers={})

        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    def test_insert_contact_note_incarceration_not_supported(
        self, mock_interface: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsFacilities": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )

        response = self._post_us_co_contact_note(
            headers={}, system_type=WorkflowsSystemType.INCARCERATION
        )

        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)
        mock_interface.assert_not_called()

    def test_insert_contact_note_meetings_staff_id_mismatch_denied(self) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )

        response = self._post_us_co_contact_note(headers={}, staff_id="999")

        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)

    @patch("uuid.uuid4")
    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.SingleCloudTaskQueueManager"
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_enqueue_sms_request_success(
        self,
        mock_task_manager: MagicMock,
        mock_firestore: MagicMock,
        mock_uuid: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_ca", STAFF_EMAIL
        )
        mock_uuid.return_value = "MY UUID"

        request_body = {
            "recipientExternalId": PERSON_EXTERNAL_ID,
            "senderId": STAFF_EMAIL,
            "message": "Hello, is it me you're looking for?",
            "recipientPhoneNumber": "5153338822",
            "userHash": USER_HASH,
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_CA/enqueue_sms_request",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        expected_task_body = {
            "recipient": f"+1{request_body['recipientPhoneNumber']}",
            "message": request_body["message"],
            "client_firestore_id": "us_ca_123",
            "recipient_external_id": PERSON_EXTERNAL_ID,
        }
        mock_task_manager.return_value.create_task.assert_called_once()
        self.assertEqual(
            mock_task_manager.return_value.create_task.call_args.kwargs["body"],
            expected_task_body,
        )
        mock_firestore.return_value.set_document.assert_called_once_with(
            "clientUpdatesV2/us_ca_123/milestonesMessages/milestones_01_2023",
            {
                "updated": {
                    "date": datetime.datetime.now(datetime.timezone.utc),
                    "by": STAFF_EMAIL,
                },
                "status": "IN_PROGRESS",
                "mid": "MY UUID",
                "sentBy": STAFF_EMAIL,
            },
            merge=True,
        )
        self.assertEqual(HTTPStatus.OK, response.status_code)

    def test_enqueue_sms_request_failure_unauthorized_state(
        self,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", external_id=STAFF_ID
        )

        request_body = {
            "recipientExternalId": PERSON_EXTERNAL_ID,
            "senderId": STAFF_EMAIL,
            "message": "I can see it in your eyes",
            "recipientPhoneNumber": "5153338822",
            "userHash": USER_HASH,
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TN/enqueue_sms_request",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        self.assertEqual(HTTPStatus.UNAUTHORIZED, response.status_code)

    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.SingleCloudTaskQueueManager"
    )
    @freeze_time("2023-01-01 01:23:45")
    def test_enqueue_sms_request_create_task_failure(
        self,
        mock_task_manager: MagicMock,
        mock_firestore: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_ca", STAFF_EMAIL
        )
        mock_task_manager.return_value.create_task.side_effect = Exception

        request_body = {
            "recipientExternalId": PERSON_EXTERNAL_ID,
            "senderId": STAFF_EMAIL,
            "message": "I can see it in your smile",
            "recipientPhoneNumber": "5153338822",
            "userHash": USER_HASH,
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_CA/enqueue_sms_request",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        mock_task_manager.return_value.create_task.assert_called_once()
        mock_firestore.return_value.set_document.assert_called_once_with(
            "clientUpdatesV2/us_ca_123/milestonesMessages/milestones_01_2023",
            {
                "status": "FAILURE",
                "updated": {
                    "date": datetime.datetime.now(datetime.timezone.utc),
                    "by": STAFF_EMAIL,
                },
            },
            merge=True,
        )
        self.assertEqual(HTTPStatus.INTERNAL_SERVER_ERROR, response.status_code)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.allowed_twilio_dev_recipient"
    )
    def test_enqueue_sms_request_failure_not_allowed_number(
        self,
        mock_allowed_recipient: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_ca", STAFF_EMAIL
        )
        mock_allowed_recipient.return_value = False

        request_body = {
            "recipientExternalId": PERSON_EXTERNAL_ID,
            "senderId": STAFF_EMAIL,
            "message": "You're all I've ever wanted and my arms are open wide",
            "recipientPhoneNumber": "5153338822",
            "userHash": USER_HASH,
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_CA/enqueue_sms_request",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        self.assertEqual(HTTPStatus.UNAUTHORIZED, response.status_code)

    def test_enqueue_sms_request_verifies_sender_id(
        self,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_ca", "NOT STAFF"
        )

        request_body = {
            "recipientExternalId": PERSON_EXTERNAL_ID,
            "senderId": STAFF_EMAIL,
            "message": "It's me, a very real staff member",
            "recipientPhoneNumber": "5153338822",
            "userHash": USER_HASH,
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_CA/enqueue_sms_request",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        self.assertEqual(HTTPStatus.UNAUTHORIZED, response.status_code)

    @freeze_time("2023-01-01 01:23:45")
    @patch("twilio.rest.api.v2010.account.message.MessageList.create")
    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_send_sms_request_valid(
        self,
        mock_get_secret: MagicMock,
        mock_firestore: MagicMock,
        mock_twilio_messages: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect("us_ca")

        response = self.test_client.post(
            "/workflows/external_request/us_ca/send_sms_request",
            headers={"Origin": "http://localhost:3000"},
            json={
                "message": "Message!",
                "recipient": "+12223334444",
                "recipient_external_id": PERSON_EXTERNAL_ID,
                "client_firestore_id": "us_ca_123",
            },
        )

        assert_type(response.get_json(), dict)
        self.assertEqual(HTTPStatus.OK, response.status_code)
        mock_twilio_messages.assert_has_calls(
            [
                call(
                    body=f"Message!\n\n{OPT_OUT_MESSAGE}",
                    messaging_service_sid=mock_get_secret(),
                    to="+12223334444",
                    status_callback="http://localhost:5000/workflows/webhook/twilio_status",
                ),
            ]
        )
        mock_get_secret.assert_called()
        mock_firestore.return_value.set_document.assert_called()

    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("twilio.rest.api.v2010.account.message.MessageList.create")
    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    @freeze_time("2023-01-01 01:23:45")
    def test_send_sms_request_valid_from_recidiviz_user(
        self,
        mock_get_secret: MagicMock,
        mock_twilio_messages: MagicMock,
        mock_firestore: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz", allowed_states=["US_CA"]
        )

        response = self.test_client.post(
            "/workflows/external_request/us_ca/send_sms_request",
            headers={"Origin": "http://localhost:3000"},
            json={
                "message": "Message!",
                "recipient": "+12223334444",
                "recipient_external_id": PERSON_EXTERNAL_ID,
                "client_firestore_id": "us_ca_123",
            },
        )
        assert_type(response.get_json(), dict)
        self.assertEqual(HTTPStatus.OK, response.status_code)
        mock_firestore.return_value.set_document.assert_called()
        mock_twilio_messages.assert_called()
        mock_get_secret.assert_called()

    def test_send_sms_request_invalid_state_code(self) -> None:
        # This route is a Cloud Tasks target only, authenticated via
        # validate_cloud_task_request rather than the mocked Auth0 handler, so
        # an unsupported state falls through to the route's own state check.
        response = self.test_client.post(
            "/workflows/external_request/us_tn/send_sms_request",
            headers={"Origin": "http://localhost:3000"},
            json={
                "message": "Message!",
                "recipient": "+12223334444",
                "recipient_external_id": PERSON_EXTERNAL_ID,
                "client_firestore_id": "us_ca_123",
            },
        )
        assert_type(response.get_json(), dict)
        self.assertEqual(HTTPStatus.UNAUTHORIZED, response.status_code)

    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("twilio.rest.api.v2010.account.message.MessageList.create")
    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    @freeze_time("2023-01-01 01:23:45")
    def test_send_sms_request_twilio_failure(
        self,
        mock_get_secret: MagicMock,
        mock_twilio_messages: MagicMock,
        mock_firestore: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect("us_ca")

        mock_twilio_messages.side_effect = Exception("Twilio API error")

        response = self.test_client.post(
            "/workflows/external_request/us_ca/send_sms_request",
            headers={"Origin": "http://localhost:3000"},
            json={
                "message": "Message!",
                "recipient": "+12223334444",
                "recipient_external_id": PERSON_EXTERNAL_ID,
                "client_firestore_id": "us_ca_123",
            },
        )
        assert_type(response.get_json(), dict)
        self.assertEqual(
            HTTPStatus.INTERNAL_SERVER_ERROR,
            response.status_code,
        )
        mock_firestore.return_value.set_document.assert_called_once_with(
            "clientUpdatesV2/us_ca_123/milestonesMessages/milestones_01_2023",
            {
                "status": "FAILURE",
                "updated": {
                    "date": datetime.datetime.now(datetime.timezone.utc),
                    "by": "RECIDIVIZ",
                },
                "errors": ["Twilio API error"],
            },
            merge=True,
        )
        mock_twilio_messages.assert_called()
        mock_get_secret.assert_called()

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.allowed_twilio_dev_recipient"
    )
    def test_send_sms_request_can_only_send_to_allowed_recipients(
        self,
        mock_allowed_recipient: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect("us_ca")
        mock_allowed_recipient.return_value = False

        response = self.test_client.post(
            "/workflows/external_request/us_ca/send_sms_request",
            headers={"Origin": "http://localhost:3000"},
            json={
                "message": "Message!",
                "recipient": "+12223334444",
                "recipient_external_id": PERSON_EXTERNAL_ID,
                "client_firestore_id": "us_ca_123",
            },
        )
        assert_type(response.get_json(), dict)
        self.assertEqual(HTTPStatus.UNAUTHORIZED, response.status_code)

    @freeze_time("2023-01-01 01:23:45")
    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("recidiviz.case_triage.helpers.TwilioValidator.validate")
    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsSegmentClient")
    def test_twilio_status_delivered(
        self,
        _mock_segment_client: MagicMock,
        mock_twilio_validator: MagicMock,
        mock_firestore: MagicMock,
    ) -> None:
        account_sid = "XYZ"
        doc = MagicMock()
        doc.to_dict.return_value = {"message_sid": "ABC"}
        doc.reference.path = (
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/milestones_01_2023"
        )
        mock_firestore.return_value.get_collection_group.return_value.where.return_value.get.return_value = [
            doc
        ]
        mock_twilio_validator.return_value = True

        response = self.test_client.post(
            "/workflows/webhook/twilio_status",
            headers={
                "Origin": "http://localhost:5000",
                "X-Twilio-Signature": "1234567a",
            },
            data={
                "MessageSid": "ABC",
                "MessageStatus": "delivered",
                "AccountSid": account_sid,
            },
        )
        self.assertEqual(HTTPStatus.NO_CONTENT, response.status_code)
        mock_firestore.return_value.set_document.assert_called_once_with(
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/milestones_01_2023",
            {
                "status": "SUCCESS",
                "lastUpdated": datetime.datetime.now(datetime.timezone.utc),
                "rawStatus": "delivered",
            },
            merge=True,
        )

    @freeze_time("2023-01-01 01:23:45")
    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("recidiviz.case_triage.helpers.TwilioValidator.validate")
    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsSegmentClient")
    def test_twilio_status_failed(
        self,
        _mock_segment_client: MagicMock,
        mock_twilio_validator: MagicMock,
        mock_firestore: MagicMock,
    ) -> None:
        account_sid = "XYZ"
        doc = MagicMock()
        doc.to_dict.return_value = {"message_sid": "ABC"}
        doc.reference.path = (
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/milestones_01_2023"
        )
        mock_firestore.return_value.get_collection_group.return_value.where.return_value.get.return_value = [
            doc
        ]
        mock_twilio_validator.return_value = True

        response = self.test_client.post(
            "/workflows/webhook/twilio_status",
            headers={
                "Origin": "http://localhost:5000",
                "X-Twilio-Signature": "1234567a",
            },
            data={
                "MessageSid": "ABC",
                "MessageStatus": "failed",
                "AccountSid": account_sid,
                "ErrorCode": "30004",
            },
        )
        self.assertEqual(HTTPStatus.NO_CONTENT, response.status_code)
        mock_firestore.return_value.set_document.assert_called_once_with(
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/milestones_01_2023",
            {
                "status": "FAILURE",
                "errors": [
                    "The message could not be delivered. This recipient can't receive messages. Consider congratulating the client in person or through some other way."
                ],
                "lastUpdated": datetime.datetime.now(datetime.timezone.utc),
                "rawStatus": "failed",
                "errorCode": "30004",
            },
            merge=True,
        )

    @freeze_time("2023-01-01 01:23:45")
    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("recidiviz.case_triage.helpers.TwilioValidator.validate")
    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsSegmentClient")
    def test_twilio_status_segment_update_opt_out(
        self,
        mock_segment_client: MagicMock,
        mock_twilio_validator: MagicMock,
        mock_firestore: MagicMock,
    ) -> None:
        doc = MagicMock()
        doc.to_dict.return_value = {"recipient": "5555555555", "userHash": "test-123"}
        doc.reference.path = (
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/milestones_01_2023"
        )
        mock_firestore.return_value.get_collection_group.return_value.where.return_value.get.return_value = [
            doc
        ]
        mock_twilio_validator.return_value = True

        opt_out_type = "STOP"
        response = self.test_client.post(
            "/workflows/webhook/twilio_incoming_message",
            headers={
                "Origin": "http://localhost:5000",
                "X-Twilio-Signature": "1234567a",
            },
            data={
                "From": "+15555555555",
                "OptOutType": opt_out_type,
            },
        )
        self.assertEqual(HTTPStatus.NO_CONTENT, response.status_code)
        mock_firestore.return_value.set_document.assert_called_once_with(
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/milestones_01_2023",
            {
                "lastUpdated": datetime.datetime.now(datetime.timezone.utc),
                "optOutType": opt_out_type,
            },
            merge=True,
        )

        mock_segment_client.return_value.track_milestones_message_opt_out.assert_called_with(
            user_hash="test-123", opt_out_type=opt_out_type
        )

    @freeze_time("2023-01-01 01:23:45")
    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("recidiviz.case_triage.helpers.TwilioValidator.validate")
    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsSegmentClient")
    def test_twilio_status_segment_update_opt_out_changed(
        self,
        mock_segment_client: MagicMock,
        mock_twilio_validator: MagicMock,
        mock_firestore: MagicMock,
    ) -> None:
        doc = MagicMock()
        doc.to_dict.return_value = {
            "recipient": "5555555555",
            "userHash": "test-123",
            "optOutType": "START",
        }
        doc.reference.path = (
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/milestones_01_2023"
        )
        mock_firestore.return_value.get_collection_group.return_value.where.return_value.get.return_value = [
            doc
        ]
        mock_twilio_validator.return_value = True

        opt_out_type = "STOP"
        response = self.test_client.post(
            "/workflows/webhook/twilio_incoming_message",
            headers={
                "Origin": "http://localhost:5000",
                "X-Twilio-Signature": "1234567a",
            },
            data={
                "From": "+15555555555",
                "OptOutType": opt_out_type,
            },
        )
        self.assertEqual(HTTPStatus.NO_CONTENT, response.status_code)
        mock_firestore.return_value.set_document.assert_called_once_with(
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/milestones_01_2023",
            {
                "lastUpdated": datetime.datetime.now(datetime.timezone.utc),
                "optOutType": opt_out_type,
            },
            merge=True,
        )

        mock_segment_client.return_value.track_milestones_message_opt_out.assert_called_with(
            user_hash="test-123", opt_out_type=opt_out_type
        )

    @freeze_time("2023-01-01 01:23:45")
    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("recidiviz.case_triage.helpers.TwilioValidator.validate")
    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsSegmentClient")
    def test_twilio_status_segment_update_opt_out_recipient_not_found(
        self,
        mock_segment_client: MagicMock,
        mock_twilio_validator: MagicMock,
        mock_firestore: MagicMock,
    ) -> None:
        mock_firestore.return_value.get_collection_group.return_value.where.return_value.get.return_value = (
            []
        )
        mock_twilio_validator.return_value = True

        opt_out_type = "STOP"
        response = self.test_client.post(
            "/workflows/webhook/twilio_incoming_message",
            headers={
                "Origin": "http://localhost:5000",
                "X-Twilio-Signature": "1234567a",
            },
            data={
                "From": "+12222222222",
                "OptOutType": opt_out_type,
            },
        )
        self.assertEqual(HTTPStatus.NO_CONTENT, response.status_code)
        mock_firestore.return_value.set_document.assert_not_called()
        mock_segment_client.return_value.track_milestones_message_opt_out.assert_not_called()

    @freeze_time("2023-01-01 01:23:45")
    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("recidiviz.case_triage.helpers.TwilioValidator.validate")
    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsSegmentClient")
    def test_twilio_status_segment_unchanged_opt_out(
        self,
        mock_segment_client: MagicMock,
        mock_twilio_validator: MagicMock,
        mock_firestore: MagicMock,
    ) -> None:
        opt_out_type = "STOP"
        account_sid = "XYZ"
        doc = MagicMock()
        doc.to_dict.return_value = {
            "message_sid": "ABC",
            "userHash": "test-123",
            "optOutType": opt_out_type,
        }
        doc.reference.path = (
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/milestones_01_2023"
        )
        mock_firestore.return_value.get_collection_group.return_value.where.return_value.get.return_value = [
            doc
        ]
        mock_twilio_validator.return_value = True

        self.test_client.post(
            "/workflows/webhook/twilio_status",
            headers={
                "Origin": "http://localhost:5000",
                "X-Twilio-Signature": "1234567a",
            },
            data={
                "MessageSid": "ABC",
                "MessageStatus": "failed",
                "AccountSid": account_sid,
                "ErrorCode": "21610",
                "OptOutType": opt_out_type,
            },
        )
        mock_segment_client.return_value.track_milestones_message_opt_out.assert_not_called()

    @freeze_time("2023-01-01 01:23:45")
    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("recidiviz.case_triage.helpers.TwilioValidator.validate")
    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsSegmentClient")
    def test_twilio_status_failed_with_exception(
        self,
        _mock_segment_client: MagicMock,
        mock_twilio_validator: MagicMock,
        mock_firestore: MagicMock,
    ) -> None:
        account_sid = "XYZ"
        error_code = "30001"
        doc = MagicMock()
        doc.to_dict.return_value = {"message_sid": "ABC"}
        doc.reference.path = (
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/milestones_01_2023"
        )
        mock_firestore.return_value.get_collection_group.return_value.where.return_value.get.return_value = [
            doc
        ]
        mock_twilio_validator.return_value = True

        response = self.test_client.post(
            "/workflows/webhook/twilio_status",
            headers={
                "Origin": "http://localhost:5000",
                "X-Twilio-Signature": "1234567a",
            },
            data={
                "MessageSid": "ABC",
                "MessageStatus": "failed",
                "AccountSid": account_sid,
                "ErrorCode": error_code,
            },
        )

        mock_firestore.return_value.set_document.assert_called_once_with(
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/milestones_01_2023",
            {
                "status": "FAILURE",
                "errors": [
                    "The message could not be delivered at this time. Consider congratulating the client in person or through some other way."
                ],
                "lastUpdated": datetime.datetime.now(datetime.timezone.utc),
                "rawStatus": "failed",
                "errorCode": error_code,
            },
            merge=True,
        )
        self.assertEqual(HTTPStatus.INTERNAL_SERVER_ERROR, response.status_code)
        self.assertEqual(
            b"Critical Twilio account error [30001] for message_sid [ABC]",
            response.data,
        )

    @freeze_time("2023-01-01 01:23:45")
    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("recidiviz.case_triage.helpers.TwilioValidator.validate")
    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsSegmentClient")
    def test_twilio_status_sending(
        self,
        _mock_segment_client: MagicMock,
        mock_twilio_validator: MagicMock,
        mock_firestore: MagicMock,
    ) -> None:
        account_sid = "XYZ"
        doc = MagicMock()
        doc.to_dict.return_value = {"message_sid": "ABC"}
        doc.reference.path = (
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/milestones_01_2023"
        )
        mock_firestore.return_value.get_collection_group.return_value.where.return_value.get.return_value = [
            doc
        ]
        mock_twilio_validator.return_value = True

        response = self.test_client.post(
            "/workflows/webhook/twilio_status",
            headers={
                "Origin": "http://localhost:5000",
                "X-Twilio-Signature": "1234567a",
            },
            data={
                "MessageSid": "ABC",
                "MessageStatus": "sending",
                "AccountSid": account_sid,
            },
        )
        self.assertEqual(HTTPStatus.NO_CONTENT, response.status_code)
        mock_firestore.return_value.set_document.assert_called_once_with(
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/milestones_01_2023",
            {
                "status": "IN_PROGRESS",
                "lastUpdated": datetime.datetime.now(datetime.timezone.utc),
                "rawStatus": "sending",
            },
            merge=True,
        )

    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("recidiviz.case_triage.helpers.TwilioValidator.validate")
    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsSegmentClient")
    def test_handle_twilio_status_segment_tracks_new_success_status(
        self,
        mock_segment_client: MagicMock,
        mock_twilio_validator: MagicMock,
        mock_firestore: MagicMock,
    ) -> None:
        account_sid = "XYZ"
        doc = MagicMock()
        doc.to_dict.return_value = {"message_sid": "ABC", "userHash": "test-123"}
        doc.reference.path = (
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/01_2023"
        )
        mock_firestore.return_value.get_collection_group.return_value.where.return_value.get.return_value = [
            doc
        ]
        mock_twilio_validator.return_value = True

        self.test_client.post(
            "/workflows/webhook/twilio_status",
            headers={
                "Origin": "http://localhost:5000",
                "X-Twilio-Signature": "1234567a",
            },
            data={
                "MessageSid": "ABC",
                "MessageStatus": "delivered",
                "AccountSid": account_sid,
            },
        )
        mock_segment_client.return_value.track_milestones_message_status.assert_called_with(
            user_hash="test-123",
            twilioRawStatus="delivered",
            status="SUCCESS",
            error_code=None,
            error_message=None,
        )

    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("recidiviz.case_triage.helpers.TwilioValidator.validate")
    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsSegmentClient")
    def test_handle_twilio_status_segment_tracks_new_failed_status(
        self,
        mock_segment_client: MagicMock,
        mock_twilio_validator: MagicMock,
        mock_firestore: MagicMock,
    ) -> None:
        account_sid = "XYZ"
        doc = MagicMock()
        doc.to_dict.return_value = {"message_sid": "ABC", "userHash": "test-123"}
        doc.reference.path = (
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/01_2023"
        )
        mock_firestore.return_value.get_collection_group.return_value.where.return_value.get.return_value = [
            doc
        ]
        mock_twilio_validator.return_value = True

        self.test_client.post(
            "/workflows/webhook/twilio_status",
            headers={
                "Origin": "http://localhost:5000",
                "X-Twilio-Signature": "1234567a",
            },
            data={
                "MessageSid": "ABC",
                "MessageStatus": "undelivered",
                "AccountSid": account_sid,
                "ErrorCode": "30005",
            },
        )
        mock_segment_client.return_value.track_milestones_message_status.assert_called_with(
            user_hash="test-123",
            twilioRawStatus="undelivered",
            status="FAILURE",
            error_code="30005",
            error_message="The message could not be delivered. The mobile number entered is unknown or may no longer exist. Please update to a valid number and re-send.",
        )

    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("recidiviz.case_triage.helpers.TwilioValidator.validate")
    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsSegmentClient")
    def test_handle_twilio_status_segment_unchanged_status(
        self,
        mock_segment_client: MagicMock,
        mock_twilio_validator: MagicMock,
        mock_firestore: MagicMock,
    ) -> None:
        account_sid = "XYZ"
        doc = MagicMock()
        doc.to_dict.return_value = {
            "rawStatus": "delivered",
            "message_sid": "ABC",
            "userHash": "test-123",
        }
        doc.reference.path = (
            "clientUpdatesV2/us_ca_flinstone/milestonesMessages/01_2023"
        )
        mock_firestore.return_value.get_collection_group.return_value.where.return_value.get.return_value = [
            doc
        ]
        mock_twilio_validator.return_value = True

        self.test_client.post(
            "/workflows/webhook/twilio_status",
            headers={
                "Origin": "http://localhost:5000",
                "X-Twilio-Signature": "1234567a",
            },
            data={
                "MessageSid": "ABC",
                "MessageStatus": "delivered",
                "AccountSid": account_sid,
            },
        )
        mock_segment_client.return_value.track_milestones_message_status.assert_not_called()

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsNdEarlyTerminationWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_update_docstars_early_termination_date_success(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_nd", "foo@nd.gov", routes={"workflowsSupervision": True}
        )

        expected_task_body = {
            "person_external_id": 1234,
            "should_queue_task": False,
            "user_email": "foo@nd.gov",
            "early_termination_date": "2024-01-01",
            "justification_reasons": [{"code": "FOO", "description": "Code foo."}],
        }
        mock_interface.return_value.to_cloud_task_payload.return_value = (
            expected_task_body
        )

        request_body = {
            "personExternalId": "1234",
            "userEmail": "foo@nd.gov",
            "earlyTerminationDate": "2024-01-01",
            "justificationReasons": [{"code": "FOO", "description": "Code foo."}],
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_ND/update_docstars_early_termination_date",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        mock_task_manager.return_value.create_task.assert_called_once()
        self.assertEqual(
            mock_task_manager.return_value.create_task.call_args.kwargs["body"],
            expected_task_body,
        )
        mock_interface.return_value.execute.assert_not_called()
        mock_interface.return_value.create_status_tracker.return_value.set_status.assert_called_with(
            ExternalSystemRequestStatus.IN_PROGRESS
        )
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsNdEarlyTerminationWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_update_docstars_early_termination_date_no_queue_success(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:

        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_nd", "foo@nd.gov", routes={"workflowsSupervision": True}
        )

        request_body = {
            "personExternalId": "1234",
            "userEmail": "foo@nd.gov",
            "earlyTerminationDate": "2024-01-01",
            "justificationReasons": [{"code": "FOO", "description": "Code foo."}],
            "shouldQueueTask": False,
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_ND/update_docstars_early_termination_date",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        expected_data = UsNdEarlyTerminationRequestData(
            person_external_id=1234,
            should_queue_task=False,
            user_email="foo@nd.gov",
            early_termination_date=datetime.date(2024, 1, 1),
            justification_reasons=[
                JustificationReason(code="FOO", description="Code foo.")
            ],
        )
        mock_task_manager.return_value.create_task.assert_not_called()
        mock_interface.assert_called_once_with(expected_data)
        mock_interface.return_value.execute.assert_called_once()
        mock_interface.return_value.create_status_tracker.return_value.set_status.assert_called_with(
            ExternalSystemRequestStatus.SUCCESS
        )
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsNdEarlyTerminationWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_update_docstars_early_termination_date_no_queue_api_failure(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:

        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_nd", "foo@nd.gov", routes={"workflowsSupervision": True}
        )

        mock_interface.return_value.execute.side_effect = Exception("It broke!")

        request_body = {
            "personExternalId": "1234",
            "userEmail": "foo@nd.gov",
            "earlyTerminationDate": "2024-01-01",
            "justificationReasons": [{"code": "FOO", "description": "Code foo."}],
            "shouldQueueTask": False,
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_ND/update_docstars_early_termination_date",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        expected_data = UsNdEarlyTerminationRequestData(
            person_external_id=1234,
            should_queue_task=False,
            user_email="foo@nd.gov",
            early_termination_date=datetime.date(2024, 1, 1),
            justification_reasons=[
                JustificationReason(code="FOO", description="Code foo.")
            ],
        )
        mock_task_manager.return_value.create_task.assert_not_called()
        mock_interface.assert_called_once_with(expected_data)
        mock_interface.return_value.execute.assert_called_once()
        mock_interface.return_value.create_status_tracker.return_value.set_status.assert_called_with(
            ExternalSystemRequestStatus.FAILURE
        )
        self.assertEqual(response.status_code, HTTPStatus.INTERNAL_SERVER_ERROR)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsNdEarlyTerminationWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_update_docstars_early_termination_queue_failure(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_nd", "foo@nd.gov", routes={"workflowsSupervision": True}
        )

        expected_task_body = {
            "person_external_id": 1234,
            "should_queue_task": False,
            "user_email": "foo@nd.gov",
            "early_termination_date": "2024-01-01",
            "justification_reasons": [{"code": "FOO", "description": "Code foo."}],
        }
        mock_interface.return_value.to_cloud_task_payload.return_value = (
            expected_task_body
        )

        mock_task_manager.return_value.create_task.side_effect = Exception("It broke!")

        request_body = {
            "personExternalId": "1234",
            "userEmail": "foo@nd.gov",
            "earlyTerminationDate": "2024-01-01",
            "justificationReasons": [{"code": "FOO", "description": "Code foo."}],
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_ND/update_docstars_early_termination_date",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        mock_task_manager.return_value.create_task.assert_called_once()
        self.assertEqual(
            mock_task_manager.return_value.create_task.call_args.kwargs["body"],
            expected_task_body,
        )
        mock_interface.return_value.execute.assert_not_called()
        mock_interface.return_value.create_status_tracker.return_value.set_status.assert_called_with(
            ExternalSystemRequestStatus.FAILURE
        )
        self.assertEqual(response.status_code, HTTPStatus.INTERNAL_SERVER_ERROR)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsNdEarlyTerminationWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_update_docstars_early_termination_date_bad_state(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn", "foo@tn.gov", routes={"workflowsSupervision": True}
        )

        request_body = {
            "personExternalId": "1234",
            "userEmail": "foo@tn.gov",
            "earlyTerminationDate": "2024-01-01",
            "justificationReasons": [{"code": "FOO", "description": "Code foo."}],
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TN/update_docstars_early_termination_date",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        mock_task_manager.return_value.create_task.assert_not_called()
        mock_interface.return_value.execute.assert_not_called()
        mock_interface.return_value.create_status_tracker.return_value.set_status.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsNdEarlyTerminationWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_update_docstars_early_termination_date_mismatched_email(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_nd", "foo@nd.gov"
        )

        request_body = {
            "personExternalId": "1234",
            "userEmail": "bar@tn.gov",
            "earlyTerminationDate": "2024-01-01",
            "justificationReasons": [{"code": "FOO", "description": "Code foo."}],
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TN/update_docstars_early_termination_date",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        mock_task_manager.return_value.create_task.assert_not_called()
        mock_interface.return_value.execute.assert_not_called()
        mock_interface.return_value.create_status_tracker.return_value.set_status.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsNdEarlyTerminationWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_update_docstars_early_termination_date_missing_field(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
    ) -> None:

        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_nd", "foo@nd.gov", routes={"workflowsSupervision": True}
        )

        request_body = {
            "personExternalId": "1234",
            "userEmail": "foo@nd.gov",
            # missing earlyTerminationDate
            "justificationReasons": [{"code": "FOO", "description": "Code foo."}],
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_ND/update_docstars_early_termination_date",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        mock_task_manager.return_value.create_task.assert_not_called()
        mock_interface.return_value.execute.assert_not_called()
        mock_interface.return_value.create_status_tracker.return_value.set_status.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsNdEarlyTerminationWritebackExecutor",
        autospec=True,
    )
    def test_handle_update_docstars_early_termination_date_success(
        self,
        mock_interface: MagicMock,
    ) -> None:

        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_nd", "foo@nd.gov", routes={"workflowsSupervision": True}
        )

        request_body = {
            "person_external_id": 1234,
            "user_email": "foo@nd.gov",
            "early_termination_date": "2024-01-01",
            "justification_reasons": [{"code": "FOO", "description": "Code foo."}],
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_ND/handle_update_docstars_early_termination_date",
                headers={
                    "Origin": "http://localhost:3000",
                    "User-Agent": "Google-Cloud-Tasks",
                },
                json=request_body,
            )

        expected_data = UsNdEarlyTerminationRequestData(
            person_external_id=1234,
            user_email="foo@nd.gov",
            early_termination_date=datetime.date(2024, 1, 1),
            justification_reasons=[
                JustificationReason(code="FOO", description="Code foo.")
            ],
        )

        mock_interface.assert_called_once_with(expected_data)
        mock_interface.return_value.execute.assert_called_once()
        mock_interface.return_value.create_status_tracker.return_value.set_status.assert_called_with(
            ExternalSystemRequestStatus.SUCCESS
        )
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsNdEarlyTerminationWritebackExecutor",
        autospec=True,
    )
    def test_handle_update_docstars_early_termination_date_api_failure(
        self,
        mock_interface: MagicMock,
    ) -> None:

        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_nd", "foo@nd.gov", routes={"workflowsSupervision": True}
        )

        mock_interface.return_value.execute.side_effect = Exception("It broke!")

        request_body = {
            "person_external_id": 1234,
            "user_email": "foo@nd.gov",
            "early_termination_date": "2024-01-01",
            "justification_reasons": [{"code": "FOO", "description": "Code foo."}],
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_ND/handle_update_docstars_early_termination_date",
                headers={
                    "Origin": "http://localhost:3000",
                    "User-Agent": "Google-Cloud-Tasks",
                },
                json=request_body,
            )

        expected_data = UsNdEarlyTerminationRequestData(
            person_external_id=1234,
            user_email="foo@nd.gov",
            early_termination_date=datetime.date(2024, 1, 1),
            justification_reasons=[
                JustificationReason(code="FOO", description="Code foo.")
            ],
        )

        mock_interface.assert_called_once_with(expected_data)
        mock_interface.return_value.execute.assert_called_once()
        mock_interface.return_value.create_status_tracker.return_value.set_status.assert_called_with(
            ExternalSystemRequestStatus.FAILURE
        )
        self.assertEqual(response.status_code, HTTPStatus.INTERNAL_SERVER_ERROR)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsNdEarlyTerminationWritebackExecutor",
        autospec=True,
    )
    def test_handle_update_docstars_early_termination_date_missing_pei(
        self,
        mock_interface: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_nd", "foo@nd.gov", routes={"workflowsSupervision": True}
        )

        request_body = {
            "user_email": "foo@nd.gov",
            "early_termination_date": "2024-01-01",
            "justification_reasons": [{"code": "FOO", "description": "Code foo."}],
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_ND/handle_update_docstars_early_termination_date",
                headers={
                    "Origin": "http://localhost:3000",
                    "User-Agent": "Google-Cloud-Tasks",
                },
                json=request_body,
            )

        mock_interface.return_value.execute.assert_not_called()
        mock_interface.return_value.create_status_tracker.return_value.set_status.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsNdEarlyTerminationWritebackExecutor",
        autospec=True,
    )
    def test_handle_update_docstars_early_termination_date_missing_field(
        self,
        mock_interface: MagicMock,
    ) -> None:

        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_nd", "foo@nd.gov", routes={"workflowsSupervision": True}
        )

        request_body = {
            "person_external_id": 1234,
            # missing user_email
            "early_termination_date": "2024-01-01",
            "justification_reasons": [{"code": "FOO", "description": "Code foo."}],
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_ND/handle_update_docstars_early_termination_date",
                headers={
                    "Origin": "http://localhost:3000",
                    "User-Agent": "Google-Cloud-Tasks",
                },
                json=request_body,
            )

        mock_interface.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)

    def test_update_docstars_early_termination_date_facilities_only_denied(
        self,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_nd", "foo@nd.gov", routes={"workflowsFacilities": True}
        )

        request_body = {
            "personExternalId": "1234",
            "userEmail": "foo@nd.gov",
            "earlyTerminationDate": "2024-01-01",
            "justificationReasons": [{"code": "FOO", "description": "Code foo."}],
        }

        response = self.test_client.post(
            "/workflows/external_request/US_ND/update_docstars_early_termination_date",
            headers={"Origin": "http://localhost:3000"},
            json=request_body,
        )
        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)

    # ------------------------------------------------------------------
    # US_IA early discharge routes
    # ------------------------------------------------------------------

    _IA_REQUEST_BODY = {
        "personExternalId": "A123456",
        "officerExternalId": "STAFF01",
        "supervisorExternalId": "SUP99",
        "chargeIds": ["CHG789"],
        "region": "District 1",
        "workUnit": "Unit A",
        "narrative": "Released early per policy.",
    }

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_submit_early_discharge_form_enqueues_task(
        self,
        mock_task_manager: MagicMock,
        mock_executor: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_ia",
            "po@ia.gov",
            external_id="SUP99",
            routes={"workflowsSupervision": True},
            feature_variants={US_IA_EARLY_DISCHARGE_APPROVAL_FEATURE_VARIANT: {}},
        )
        expected_payload = {**self._IA_REQUEST_BODY, "should_queue_task": False}
        mock_executor.return_value.to_cloud_task_payload.return_value = expected_payload
        mock_executor.return_value.create_status_tracker.return_value.get_charges_blocking_resubmission.return_value = (
            {}
        )

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_IA/submit_early_discharge_form",
                headers={"Origin": "http://localhost:3000"},
                json=self._IA_REQUEST_BODY,
            )

        mock_task_manager.return_value.create_task.assert_called_once()
        self.assertEqual(
            mock_task_manager.return_value.create_task.call_args.kwargs["body"],
            expected_payload,
        )
        mock_executor.return_value.execute.assert_not_called()
        mock_executor.return_value.create_status_tracker.return_value.set_status.assert_called_with(
            ExternalSystemRequestStatus.IN_PROGRESS
        )
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_submit_early_discharge_form_no_queue_success(
        self,
        mock_task_manager: MagicMock,
        mock_executor: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_ia",
            "po@ia.gov",
            external_id="SUP99",
            routes={"workflowsSupervision": True},
            feature_variants={US_IA_EARLY_DISCHARGE_APPROVAL_FEATURE_VARIANT: {}},
        )
        body = {**self._IA_REQUEST_BODY, "shouldQueueTask": False}
        mock_executor.return_value.create_status_tracker.return_value.get_charges_blocking_resubmission.return_value = (
            {}
        )

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_IA/submit_early_discharge_form",
                headers={"Origin": "http://localhost:3000"},
                json=body,
            )

        mock_task_manager.return_value.create_task.assert_not_called()
        mock_executor.return_value.execute.assert_called_once()
        # SUCCESS is a no-op in the tracker; route helper still calls it
        mock_executor.return_value.create_status_tracker.return_value.set_status.assert_called_with(
            ExternalSystemRequestStatus.SUCCESS
        )
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_submit_early_discharge_form_null_region_and_work_unit_success(
        self,
        mock_task_manager: MagicMock,
        mock_executor: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_ia",
            "po@ia.gov",
            external_id="SUP99",
            routes={"workflowsSupervision": True},
            feature_variants={US_IA_EARLY_DISCHARGE_APPROVAL_FEATURE_VARIANT: {}},
        )
        body = {
            "personExternalId": "A123456",
            "officerExternalId": "STAFF01",
            "supervisorExternalId": "SUP99",
            "chargeIds": ["CHG789"],
            "region": None,
            "workUnit": None,
            "narrative": "Released early per policy.",
            "shouldQueueTask": False,
        }
        mock_executor.return_value.create_status_tracker.return_value.get_charges_blocking_resubmission.return_value = (
            {}
        )

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_IA/submit_early_discharge_form",
                headers={"Origin": "http://localhost:3000"},
                json=body,
            )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        mock_executor.assert_called_once_with(
            UsIaEarlyDischargeRequestData(
                person_external_id="A123456",
                officer_external_id="STAFF01",
                supervisor_external_id="SUP99",
                charge_ids=["CHG789"],
                region=None,
                work_unit=None,
                narrative="Released early per policy.",
                should_queue_task=False,
            )
        )
        mock_task_manager.return_value.create_task.assert_not_called()
        mock_executor.return_value.execute.assert_called_once()

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    def test_submit_early_discharge_form_wrong_state_returns_400(
        self, mock_executor: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_nd",
            "po@nd.gov",
            routes={"workflowsSupervision": True},
            feature_variants={US_IA_EARLY_DISCHARGE_APPROVAL_FEATURE_VARIANT: {}},
        )
        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_ND/submit_early_discharge_form",
                headers={"Origin": "http://localhost:3000"},
                json=self._IA_REQUEST_BODY,
            )

        mock_executor.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    def test_submit_early_discharge_form_facilities_only_denied(
        self, mock_executor: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_ia",
            "po@ia.gov",
            routes={"workflowsFacilities": True},
            feature_variants={US_IA_EARLY_DISCHARGE_APPROVAL_FEATURE_VARIANT: {}},
        )

        response = self.test_client.post(
            "/workflows/external_request/US_IA/submit_early_discharge_form",
            headers={"Origin": "http://localhost:3000"},
            json=self._IA_REQUEST_BODY,
        )

        mock_executor.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    def test_submit_early_discharge_form_missing_approval_feature_variant_denied(
        self, mock_executor: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_ia", "po@ia.gov", routes={"workflowsSupervision": True}
        )

        response = self.test_client.post(
            "/workflows/external_request/US_IA/submit_early_discharge_form",
            headers={"Origin": "http://localhost:3000"},
            json=self._IA_REQUEST_BODY,
        )

        mock_executor.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)
        self.assertEqual(
            {
                "code": "not_authorized",
                "description": "Access denied: [usIaEarlyDischargeApproval] feature variant required",
            },
            response.get_json(),
        )

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_submit_early_discharge_form_recidiviz_user_without_feature_variants_allowed(
        self,
        mock_task_manager: MagicMock,
        mock_executor: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz", "user@recidiviz.org", allowed_states=["US_IA"]
        )
        body = {**self._IA_REQUEST_BODY, "shouldQueueTask": False}
        mock_executor.return_value.create_status_tracker.return_value.get_charges_blocking_resubmission.return_value = (
            {}
        )

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_IA/submit_early_discharge_form",
                headers={"Origin": "http://localhost:3000"},
                json=body,
            )

        mock_task_manager.return_value.create_task.assert_not_called()
        mock_executor.return_value.execute.assert_called_once()
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.in_gcp_production",
        return_value=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    def test_submit_early_discharge_form_recidiviz_user_real_supervisor_id_denied_in_production(
        self,
        mock_executor: MagicMock,
        _mock_in_gcp_production: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz", "user@recidiviz.org", allowed_states=["US_IA"]
        )

        with self.test_app.test_request_context(), self.assertLogs(
            level="WARNING"
        ) as logs:
            response = self.test_client.post(
                "/workflows/external_request/US_IA/submit_early_discharge_form",
                headers={"Origin": "http://localhost:3000"},
                json={**self._IA_REQUEST_BODY, "supervisorExternalId": "SUP99"},
            )

        mock_executor.assert_not_called()
        self.assertEqual(
            [
                "WARNING:root:Denied an early discharge submission in production from "
                "Recidiviz user [vQrRdELubgAYWdUA+Lya8UkJ7Foe6EF+dZHBmP0Gr0c=] with a "
                "supervisor_external_id other than [RECIDIVIZ]"
            ],
            logs.output,
        )
        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)
        self.assertEqual(
            {"message": "supervisor_external_id does not match authenticated user"},
            response.get_json(),
        )

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.in_gcp_production",
        return_value=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_submit_early_discharge_form_recidiviz_user_recidiviz_supervisor_id_allowed_in_production(
        self,
        mock_task_manager: MagicMock,
        mock_executor: MagicMock,
        _mock_in_gcp_production: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz", "user@recidiviz.org", allowed_states=["US_IA"]
        )
        mock_executor.return_value.create_status_tracker.return_value.get_charges_blocking_resubmission.return_value = (
            {}
        )

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_IA/submit_early_discharge_form",
                headers={"Origin": "http://localhost:3000"},
                json={
                    **self._IA_REQUEST_BODY,
                    "supervisorExternalId": "RECIDIVIZ",
                    "shouldQueueTask": False,
                },
            )

        mock_task_manager.return_value.create_task.assert_not_called()
        mock_executor.return_value.execute.assert_called_once()
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.in_gcp_production",
        return_value=False,
    )
    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_submit_early_discharge_form_recidiviz_user_real_supervisor_id_allowed_outside_production(
        self,
        mock_task_manager: MagicMock,
        mock_executor: MagicMock,
        _mock_in_gcp_production: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz", "user@recidiviz.org", allowed_states=["US_IA"]
        )
        mock_executor.return_value.create_status_tracker.return_value.get_charges_blocking_resubmission.return_value = (
            {}
        )

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_IA/submit_early_discharge_form",
                headers={"Origin": "http://localhost:3000"},
                json={
                    **self._IA_REQUEST_BODY,
                    "supervisorExternalId": "SUP99",
                    "shouldQueueTask": False,
                },
            )

        mock_task_manager.return_value.create_task.assert_not_called()
        mock_executor.return_value.execute.assert_called_once()
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    def test_submit_early_discharge_form_supervisor_id_mismatch_denied(
        self, mock_executor: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_ia",
            "po@ia.gov",
            external_id="OTHER_SUP",
            routes={"workflowsSupervision": True},
            feature_variants={US_IA_EARLY_DISCHARGE_APPROVAL_FEATURE_VARIANT: {}},
        )

        with self.assertLogs(level="WARNING") as logs:
            response = self.test_client.post(
                "/workflows/external_request/US_IA/submit_early_discharge_form",
                headers={"Origin": "http://localhost:3000"},
                json=self._IA_REQUEST_BODY,
            )

        mock_executor.assert_not_called()
        self.assertEqual(
            [
                "WARNING:root:Denied an early discharge submission from user "
                "[rtJ3CwJ9ZXDvDtLXW3zwXy+eW0JO7zRp/gu3wWZJeSY=] with a "
                "supervisor_external_id that doesn't match their own"
            ],
            logs.output,
        )
        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)
        self.assertEqual(
            {"message": "supervisor_external_id does not match authenticated user"},
            response.get_json(),
        )

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    def test_submit_early_discharge_form_missing_user_external_id_denied(
        self, mock_executor: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_ia",
            "po@ia.gov",
            routes={"workflowsSupervision": True},
            feature_variants={US_IA_EARLY_DISCHARGE_APPROVAL_FEATURE_VARIANT: {}},
        )

        response = self.test_client.post(
            "/workflows/external_request/US_IA/submit_early_discharge_form",
            headers={"Origin": "http://localhost:3000"},
            json=self._IA_REQUEST_BODY,
        )

        mock_executor.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)
        self.assertEqual(
            {"message": "User external ID not found in authentication context"},
            response.get_json(),
        )

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    def test_submit_early_discharge_form_missing_field_returns_400(
        self, mock_executor: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_ia", "po@ia.gov", routes={"workflowsSupervision": True}
        )
        body = {
            k: v
            for k, v in self._IA_REQUEST_BODY.items()
            if k != "supervisorExternalId"
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_IA/submit_early_discharge_form",
                headers={"Origin": "http://localhost:3000"},
                json=body,
            )

        mock_executor.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    def test_submit_early_discharge_form_blocking_charges_returns_409(
        self, mock_executor: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_ia",
            "po@ia.gov",
            external_id="SUP99",
            routes={"workflowsSupervision": True},
            feature_variants={US_IA_EARLY_DISCHARGE_APPROVAL_FEATURE_VARIANT: {}},
        )
        mock_executor.return_value.create_status_tracker.return_value.get_charges_blocking_resubmission.return_value = {
            "CHG789": ExternalSystemRequestStatus.IN_PROGRESS.value
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_IA/submit_early_discharge_form",
                headers={"Origin": "http://localhost:3000"},
                json=self._IA_REQUEST_BODY,
            )

        mock_executor.return_value.execute.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.CONFLICT)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    def test_handle_early_discharge_form_success(
        self, mock_executor: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_ia", "po@ia.gov", routes={"workflowsSupervision": True}
        )
        body = {**self._IA_REQUEST_BODY, "shouldQueueTask": False}

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_IA/handle_early_discharge_form",
                headers={
                    "Origin": "http://localhost:3000",
                    "User-Agent": "Google-Cloud-Tasks",
                },
                json=body,
            )

        expected_data = UsIaEarlyDischargeRequestData.model_validate(body)
        mock_executor.assert_called_once_with(expected_data)
        mock_executor.return_value.execute.assert_called_once()
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsIaEarlyDischargeWritebackExecutor",
        autospec=True,
    )
    def test_handle_early_discharge_form_api_failure_returns_500(
        self, mock_executor: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_ia", "po@ia.gov", routes={"workflowsSupervision": True}
        )
        mock_executor.return_value.execute.side_effect = Exception("MCP unreachable")
        body = {**self._IA_REQUEST_BODY, "shouldQueueTask": False}

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_IA/handle_early_discharge_form",
                headers={
                    "Origin": "http://localhost:3000",
                    "User-Agent": "Google-Cloud-Tasks",
                },
                json=body,
            )

        mock_executor.return_value.create_status_tracker.return_value.set_status.assert_called_with(
            ExternalSystemRequestStatus.FAILURE
        )
        self.assertEqual(response.status_code, HTTPStatus.INTERNAL_SERVER_ERROR)

    _IA_CALLBACK_MESSAGE_ID = "callback-msg-id-5678"
    _IA_NS_WS = "http://www.cjis.iowa.gov/WSResponse/1.0"

    def _parse_callback_response_transaction_status(
        self, response: TestResponse
    ) -> str | None:
        """Returns the TransactionStatus value from an XML WSResponse body."""
        root = ET.fromstring(response.data)
        el = root.find(f"{{{self._IA_NS_WS}}}TransactionStatus")
        return el.text if el is not None else None

    def _make_callback_soap(
        self,
        message_id: str = _IA_CALLBACK_MESSAGE_ID,
        transaction_status: str = "S",
        error_msg: str | None = None,
    ) -> str:
        error_el = f"<ws:ErrorMsg>{error_msg}</ws:ErrorMsg>" if error_msg else ""
        return (
            f'<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">'
            f"<soap:Body>"
            f'<ws:WSResponse xmlns:ws="{self._IA_NS_WS}">'
            f"<ws:MessageId>{message_id}</ws:MessageId>"
            f"<ws:TransactionStatus>{transaction_status}</ws:TransactionStatus>"
            f"{error_el}"
            f"</ws:WSResponse>"
            f"</soap:Body>"
            f"</soap:Envelope>"
        )

    def _setup_callback_firestore(
        self,
        mock_firestore: MagicMock,
        person_external_id: str = "A123456",
        charge_ids: list[str] | None = None,
    ) -> None:
        charge_ids = charge_ids if charge_ids is not None else ["CHG789"]
        doc = MagicMock()
        doc.reference.parent.parent.path = (
            f"clientUpdatesV2/us_ia_{person_external_id}"
            f"/clientOpportunityUpdates/usIaEarlyDischarge"
        )
        doc.reference.parent.parent.parent.parent.id = f"us_ia_{person_external_id}"
        doc.to_dict.return_value = {
            "iconSubmissionMessageId": "test-message-id",
            "chargeIds": charge_ids,
        }
        mock_firestore.return_value.client.collection_group.return_value.where.return_value.get.return_value = [
            doc
        ]

    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_mcp_early_discharge_callback_success(
        self, mock_get_secret: MagicMock, mock_firestore: MagicMock
    ) -> None:
        mock_get_secret.return_value = "valid-token"
        self._setup_callback_firestore(mock_firestore)

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/webhook/mcp_us_ia_early_discharge_status",
                headers={
                    "Authorization": "valid-token",
                    "Content-Type": "text/xml",
                },
                data=self._make_callback_soap(transaction_status="S"),
            )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        self.assertEqual(
            self._parse_callback_response_transaction_status(response), "S"
        )
        mock_firestore.return_value.set_document.assert_called_once()
        _, doc = mock_firestore.return_value.set_document.call_args.args[:2]
        self.assertEqual(
            doc["charges"]["CHG789"]["iconSubmissionStatus"],
            ExternalSystemRequestStatus.SUCCESS.value,
        )

    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_mcp_early_discharge_callback_bad_token_returns_401(
        self, mock_get_secret: MagicMock
    ) -> None:
        mock_get_secret.return_value = "valid-token"

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/webhook/mcp_us_ia_early_discharge_status",
                headers={
                    "Authorization": "wrong-token",
                    "Content-Type": "text/xml",
                },
                data=self._make_callback_soap(),
            )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        self.assertEqual(
            self._parse_callback_response_transaction_status(response), "E"
        )

    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_mcp_early_discharge_callback_missing_token_returns_401(
        self, mock_get_secret: MagicMock
    ) -> None:
        mock_get_secret.return_value = "valid-token"

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/webhook/mcp_us_ia_early_discharge_status",
                headers={"Content-Type": "text/xml"},
                data=self._make_callback_soap(),
            )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        self.assertEqual(
            self._parse_callback_response_transaction_status(response), "E"
        )

    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_mcp_early_discharge_callback_invalid_payload(
        self, mock_get_secret: MagicMock
    ) -> None:
        mock_get_secret.return_value = "valid-token"

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/webhook/mcp_us_ia_early_discharge_status",
                headers={
                    "Authorization": "valid-token",
                    "Content-Type": "text/xml",
                },
                data="this is not valid xml",
            )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        self.assertEqual(
            self._parse_callback_response_transaction_status(response), "E"
        )

    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_mcp_early_discharge_callback_failure_status(
        self, mock_get_secret: MagicMock, mock_firestore: MagicMock
    ) -> None:
        mock_get_secret.return_value = "valid-token"
        self._setup_callback_firestore(mock_firestore)

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/webhook/mcp_us_ia_early_discharge_status",
                headers={
                    "Authorization": "valid-token",
                    "Content-Type": "text/xml",
                },
                data=self._make_callback_soap(
                    transaction_status="E",
                    error_msg="ATG rejected: ineligible offense",
                ),
            )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        self.assertEqual(
            self._parse_callback_response_transaction_status(response), "S"
        )
        mock_firestore.return_value.set_document.assert_called_once()
        _, doc = mock_firestore.return_value.set_document.call_args.args[:2]
        self.assertEqual(
            doc["charges"]["CHG789"]["iconSubmissionStatus"],
            ExternalSystemRequestStatus.FAILURE.value,
        )
        self.assertEqual(
            doc["charges"]["CHG789"]["errorMessage"], "ATG rejected: ineligible offense"
        )

    @patch("recidiviz.case_triage.workflows.workflows_routes.FirestoreClientImpl")
    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_mcp_early_discharge_callback_unknown_message_id(
        self, mock_get_secret: MagicMock, mock_firestore: MagicMock
    ) -> None:
        mock_get_secret.return_value = "valid-token"
        mock_firestore.return_value.client.collection_group.return_value.where.return_value.get.return_value = (
            []
        )

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/webhook/mcp_us_ia_early_discharge_status",
                headers={
                    "Authorization": "valid-token",
                    "Content-Type": "text/xml",
                },
                data=self._make_callback_soap(message_id="unknown-id"),
            )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        self.assertEqual(
            self._parse_callback_response_transaction_status(response), "E"
        )
        mock_firestore.return_value.set_document.assert_not_called()

    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsQuerier")
    def test_get_opportunities_facilities_only_user_sees_incarceration_only(
        self, mock_workflows_querier: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_id", "foo@id.gov", routes={"workflowsFacilities": True}
        )
        mock_workflows_querier.return_value.get_enabled_opportunities.return_value = []
        mock_workflows_querier.return_value.get_top_config_for_opportunity_types.return_value = (
            {}
        )

        response = self.test_client.get(
            "/workflows/US_ID/opportunities",
            headers={"Origin": "http://localhost:3000"},
        )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        mock_workflows_querier.return_value.get_enabled_opportunities.assert_called_once_with(
            [WorkflowsSystemType.INCARCERATION], []
        )

    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsQuerier")
    def test_get_opportunities_supervision_only_user_sees_supervision_only(
        self, mock_workflows_querier: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_id", "foo@id.gov", routes={"workflowsSupervision": True}
        )
        mock_workflows_querier.return_value.get_enabled_opportunities.return_value = []
        mock_workflows_querier.return_value.get_top_config_for_opportunity_types.return_value = (
            {}
        )

        response = self.test_client.get(
            "/workflows/US_ID/opportunities",
            headers={"Origin": "http://localhost:3000"},
        )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        mock_workflows_querier.return_value.get_enabled_opportunities.assert_called_once_with(
            [WorkflowsSystemType.SUPERVISION], []
        )

    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsQuerier")
    def test_get_opportunities_recidiviz_user_sees_both_system_types(
        self, mock_workflows_querier: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz", "foo@recidiviz.org", allowed_states=["US_ID"]
        )
        mock_workflows_querier.return_value.get_enabled_opportunities.return_value = []
        mock_workflows_querier.return_value.get_top_config_for_opportunity_types.return_value = (
            {}
        )

        response = self.test_client.get(
            "/workflows/US_ID/opportunities",
            headers={"Origin": "http://localhost:3000"},
        )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        mock_workflows_querier.return_value.get_enabled_opportunities.assert_called_once_with(
            [WorkflowsSystemType.INCARCERATION, WorkflowsSystemType.SUPERVISION], []
        )

    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsQuerier")
    def test_get_opportunities_recidiviz_user_feature_variants_from_query_param(
        self, mock_workflows_querier: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz", "foo@recidiviz.org", allowed_states=["US_ID"]
        )
        mock_workflows_querier.return_value.get_enabled_opportunities.return_value = []
        mock_workflows_querier.return_value.get_top_config_for_opportunity_types.return_value = (
            {}
        )

        response = self.test_client.get(
            "/workflows/US_ID/opportunities?featureVariants=fvOne,fvTwo",
            headers={"Origin": "http://localhost:3000"},
        )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        mock_workflows_querier.return_value.get_enabled_opportunities.assert_called_once_with(
            [WorkflowsSystemType.INCARCERATION, WorkflowsSystemType.SUPERVISION],
            ["fvOne", "fvTwo"],
        )

    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsQuerier")
    def test_post_opportunities_recidiviz_user_feature_variants_from_body(
        self, mock_workflows_querier: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz", "foo@recidiviz.org", allowed_states=["US_ID"]
        )
        mock_workflows_querier.return_value.get_enabled_opportunities.return_value = []
        mock_workflows_querier.return_value.get_top_config_for_opportunity_types.return_value = (
            {}
        )

        response = self.test_client.post(
            "/workflows/US_ID/opportunities",
            headers={"Origin": "http://localhost:3000"},
            json={"featureVariants": ["fvOne", "fvTwo"]},
        )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        mock_workflows_querier.return_value.get_enabled_opportunities.assert_called_once_with(
            [WorkflowsSystemType.INCARCERATION, WorkflowsSystemType.SUPERVISION],
            ["fvOne", "fvTwo"],
        )

    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsQuerier")
    def test_post_opportunities_non_recidiviz_user_ignores_body_feature_variants(
        self, mock_workflows_querier: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_id", "foo@id.gov", routes={"workflowsSupervision": True}
        )
        mock_workflows_querier.return_value.get_enabled_opportunities.return_value = []
        mock_workflows_querier.return_value.get_top_config_for_opportunity_types.return_value = (
            {}
        )

        response = self.test_client.post(
            "/workflows/US_ID/opportunities",
            headers={"Origin": "http://localhost:3000"},
            json={"featureVariants": ["fvOne", "fvTwo"]},
        )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        mock_workflows_querier.return_value.get_enabled_opportunities.assert_called_once_with(
            [WorkflowsSystemType.SUPERVISION], []
        )

    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsQuerier")
    def test_post_opportunities_recidiviz_user_missing_feature_variants_is_bad_request(
        self, mock_workflows_querier: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz", "foo@recidiviz.org", allowed_states=["US_ID"]
        )

        response = self.test_client.post(
            "/workflows/US_ID/opportunities",
            headers={"Origin": "http://localhost:3000"},
            json={},
        )

        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)
        mock_workflows_querier.return_value.get_enabled_opportunities.assert_not_called()

    @patch("recidiviz.case_triage.workflows.workflows_routes.WorkflowsQuerier")
    def test_workflows_config_response(self, mock_workflows_querier: MagicMock) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_id", "foo@id.gov", routes={"workflowsSupervision": True}
        )

        mock_workflows_querier.return_value.get_enabled_opportunities.return_value = [
            FullOpportunityInfo(
                state_code="US_ID",
                opportunity_type="oppType",
                system_type=WorkflowsSystemType.SUPERVISION,
                url_section="urlSection",
                firestore_collection="firestoreCollection",
                homepage_position=1,
                # These keys are internal and should not end up in the final config
                experiment_id="1234",
                last_updated_by="Kenneth Ojibe",
                last_updated_at=datetime.datetime(2024, 11, 26),
                completion_event="NEW_YEARS",
            )
        ]

        fake_config = OpportunityConfig(
            state_code="US_ID",
            opportunity_type="oppType",
            display_name="Opportunity",
            methodology_url="example.com",
            initial_header="header",
            dynamic_eligibility_text="dynamic text[|s]",
            call_to_action="action",
            subheading="the subheading",
            snooze={"default_snooze_days": 12, "max_snooze_days": 90},
            is_alert=False,
            priority="NORMAL",
            denial_text=None,
            eligible_criteria_copy=[
                {
                    "key": "criteria",
                    "text": "baz",
                    "tooltip": "fill this:{{opportunity.client.goop}}",
                }
            ],
            ineligible_criteria_copy=[],
            strictly_ineligible_criteria_copy=[],
            denial_reasons=[{"key": "DENY", "text": "Denied"}],
            sidebar_components=["someComponent", "someOtherComponent"],
            eligibility_date_text=None,
            hide_denial_revert=True,
            tooltip_eligibility_text="eligible",
            tab_groups=None,
            compare_by=[
                {
                    "field": "eligibilityDate",
                    "sort_direction": "asc",
                    "undefined_behavior": "undefinedFirst",
                }
            ],
            notifications=[],
            zero_grants_tooltip="example tooltip",
            denied_tab_title="Marked Ineligible",
            denial_adjective="Ineligible",
            denial_noun="Ineligibility",
            supports_submitted=True,
            supports_ineligible=False,
            submitted_tab_title="Submitted",
            empty_tab_copy=[],
            tab_preface_copy=[],
            supports_supervisor_review_on_grants=True,
            supports_supervisor_review_on_snooze=True,
            reasons_requiring_approval=["DENY"],
            supervisor_review_tab_title="Supervisor Review",
            grant_approved_tab_title="Approved by Supervisor",
            grant_approved_status_message="Approved by Supervisor",
            snooze_review_status_message="Under Review",
            grant_review_status_message="Under Review",
            grant_review_dropdown_label="Submit for Supervisor Approval",
            reviewer_feature_variant="feature_variant",
            subcategory_headings=[],
            subcategory_orderings=[],
            mark_submitted_options_by_tab=[],
            enabled_columns=[
                {
                    "column_id": "PERSON_NAME",
                    "column_header": "Name",
                    "cell_value": "{{record.personName}}",
                    "sorting_fn": "basic",
                },
                {
                    "column_id": "STATUS",
                    "column_header": None,
                    "cell_value": None,
                    "sorting_fn": None,
                },
            ],
            oms_criteria_header="Validated by data from OMS",
            non_oms_criteria_header="Requirements to check",
            non_oms_criteria=[{}],
            highlight_cases_on_homepage=False,
            highlighted_case_cta_copy="Opportunity name",
            overdue_opportunity_callout_copy="overdue for opportunity",
            snooze_companion_opportunity_types=["usNdOppType1", "usNdOppType2"],
            case_notes_title=None,
            skip_form_preview=False,
            mark_submitted_on_form_download=True,
        )

        mock_workflows_querier.return_value.get_top_config_for_opportunity_types.return_value = {
            "oppType": fake_config
        }

        with self.test_app.test_request_context():
            response = self.test_client.get(
                "/workflows/US_ID/opportunities",
                headers={"Origin": "http://localhost:3000"},
            )

        expected_config = {
            "firestoreCollection": "firestoreCollection",
            "homepagePosition": 1,
            "systemType": "SUPERVISION",
            "urlSection": "urlSection",
            **convert_nested_dictionary_keys(fake_config.__dict__, snake_to_camel),
        }

        expected_config.pop("opportunityType")

        self.assertEqual(response.status_code, HTTPStatus.OK)
        self.assertEqual(
            response.get_json(),
            {"enabledConfigs": {"oppType": expected_config}},
        )

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.SendGridClientWrapper",
        autospec=True,
    )
    def test_handle_email_user_success(
        self,
        mock_sendgrid_client: MagicMock,
    ) -> None:
        user_email = "foo@example.com"
        subject = "test subject"
        body = "test body"

        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tx", "foo@example.com"
        )

        request_body = {
            "user_email": user_email,
            "email_subject": subject,
            "email_body": body,
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TX/email_user",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        expected_send_message_args = {
            "to_email": user_email,
            "from_email": "no-reply@recidiviz.org",
            "from_email_name": "Recidiviz",
            "subject": subject,
            "html_content": body,
            "reply_to_email": "feedback@recidiviz.org",
            "reply_to_name": "Recidiviz Support",
            "disable_unsubscribe": True,
        }
        mock_sendgrid_client.return_value.send_message.assert_called_once()
        self.assertEqual(
            mock_sendgrid_client.return_value.send_message.call_args.kwargs,
            expected_send_message_args,
        )
        self.assertEqual(response.status_code, HTTPStatus.OK)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.SendGridClientWrapper",
        autospec=True,
    )
    def test_handle_email_user_unauthorized_state(
        self,
        mock_sendgrid_client: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_az", "foo@example.com"
        )

        request_body = {
            "user_email": "foo@example.com",
            "email_subject": "test subject",
            "email_body": "test body",
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_AZ/email_user",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        mock_sendgrid_client.return_value.send_message.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.SendGridClientWrapper",
        autospec=True,
    )
    def test_handle_email_user_mismatched_email(
        self,
        mock_sendgrid_client: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tx", "foo@example.com"
        )

        request_body = {
            # We shouldn't be allowed to email anyone else.
            "user_email": "other-email@example.com",
            "email_subject": "test subject",
            "email_body": "test body",
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TX/email_user",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        mock_sendgrid_client.return_value.send_message.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.SendGridClientWrapper",
        autospec=True,
    )
    def test_handle_email_user_missing_field(
        self,
        mock_sendgrid_client: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tx", "foo@example.com"
        )

        request_body = {
            "user_email": "foo@example.com",
            "email_subject": "test subject",
            # Missing email_body
        }

        with self.test_app.test_request_context():
            response = self.test_client.post(
                "/workflows/external_request/US_TX/email_user",
                headers={"Origin": "http://localhost:3000"},
                json=request_body,
            )

        mock_sendgrid_client.return_value.send_message.assert_not_called()
        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)

    def test_workflows_config_disabled_state(self) -> None:
        with self.test_app.test_request_context():
            response = self.test_client.get(
                "/workflows/US_RI/opportunities",
                headers={"Origin": "http://localhost:3000"},
            )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        self.assertEqual({"enabledConfigs": {}}, response.get_json())  # type: ignore


def make_cors_test(
    path: str,
    request_origin: str,
    request_method: str = "OPTIONS",
    expected_headers: Optional[Dict[str, str]] = None,
    expected_status: int = 200,
) -> Callable:
    def inner(self: WorkflowsBlueprintTestCase) -> None:
        response = self.test_client.open(
            method=request_method,
            path=path,
            headers={"Origin": request_origin},
        )

        self.assertEqual(expected_status, response.status_code, response.get_json())

        for header, value in (expected_headers or {}).items():
            self.assertEqual(value, response.headers[header])

    return inner


class TestWorkflowsCORS(WorkflowsBlueprintTestCase):
    """Tests various CORS scenarios"""

    test_localhost_is_allowed = make_cors_test(
        path="/workflows/external_request/US_TN/insert_tepe_contact_note",
        request_origin="http://localhost:3000",
        expected_headers={
            "Access-Control-Allow-Origin": "http://localhost:3000",
            "Access-Control-Allow-Headers": "authorization, sentry-trace, x-csrf-token, content-type, baggage",
            "Access-Control-Max-Age": "7200",
            "Vary": "Origin",
        },
    )

    test_handler_localhost_is_allowed = make_cors_test(
        path="/workflows/external_request/US_TN/handle_insert_tepe_contact_note",
        request_origin="http://localhost:3000",
        expected_headers={
            "Access-Control-Allow-Origin": "http://localhost:3000",
            "Access-Control-Allow-Headers": "authorization, sentry-trace, x-csrf-token, content-type, baggage",
            "Access-Control-Max-Age": "7200",
            "Vary": "Origin",
        },
    )

    test_staging_is_allowed = make_cors_test(
        path="/workflows/external_request/US_TN/insert_tepe_contact_note",
        request_origin="https://dashboard-staging.recidiviz.org",
        expected_headers={
            "Access-Control-Allow-Origin": "https://dashboard-staging.recidiviz.org",
            "Access-Control-Allow-Headers": "authorization, sentry-trace, x-csrf-token, content-type, baggage",
            "Vary": "Origin",
        },
    )

    test_prod_is_allowed = make_cors_test(
        path="/workflows/external_request/US_TN/insert_tepe_contact_note",
        request_origin="https://dashboard.recidiviz.org",
        expected_headers={
            "Access-Control-Allow-Origin": "https://dashboard.recidiviz.org",
            "Access-Control-Allow-Headers": "authorization, sentry-trace, x-csrf-token, content-type, baggage",
            "Vary": "Origin",
        },
    )

    test_preview_apps_are_allowed = make_cors_test(
        path="/workflows/external_request/US_TN/insert_tepe_contact_note",
        request_origin="https://recidiviz-dashboard-stag-e1108--preview-999a999.web.app",
        expected_headers={
            "Access-Control-Allow-Origin": "https://recidiviz-dashboard-stag-e1108--preview-999a999.web.app",
            "Access-Control-Allow-Headers": "authorization, sentry-trace, x-csrf-token, content-type, baggage",
            "Vary": "Origin",
        },
    )

    test_spoof_preview_is_disallowed = make_cors_test(
        path="/workflows/external_request/US_TN/handle_insert_tepe_contact_note",
        request_origin="https://recidiviz-dashboard-stag-e1108--officer-7tjx0jmi.fake.web.app",
        expected_status=HTTPStatus.FORBIDDEN,
    )

    test_spoof_preview_2_is_disallowed = make_cors_test(
        path="/workflows/external_request/US_TN/handle_insert_tepe_contact_note",
        request_origin="https://preview.hacked.com/web.app",
        expected_status=HTTPStatus.FORBIDDEN,
    )


class TestOptimizeRoute(WorkflowsBlueprintTestCase):
    """Tests for the optimize_route endpoint."""

    def setUp(self) -> None:
        super().setUp()
        self.old_auth_claim_namespace = os.environ.get("AUTH0_CLAIM_NAMESPACE", None)
        os.environ["AUTH0_CLAIM_NAMESPACE"] = "https://recidiviz-test"

        self.valid_waypoints = [
            {
                "pseudonymizedId": "person_1",
                "placeId": "place_aaa",
                "formattedAddress": "123 Main St",
            },
            {
                "pseudonymizedId": "person_2",
                "placeId": "place_bbb",
                "formattedAddress": "456 Oak Ave",
            },
            {
                "pseudonymizedId": "person_3",
                "placeId": "place_ccc",
                "formattedAddress": "789 Elm Blvd",
            },
        ]

    def tearDown(self) -> None:
        if self.old_auth_claim_namespace is not None:
            os.environ["AUTH0_CLAIM_NAMESPACE"] = self.old_auth_claim_namespace
        super().tearDown()

    def _set_auth_for_tx(self) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tx",
            "test_user@texas.gov",
        )

    def _set_auth_for_id(self) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_id",
            "test_user@id.gov",
        )

    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_optimize_route_success_no_destination(
        self, mock_get_secret: MagicMock
    ) -> None:
        """Successful optimization without a destination — last waypoint becomes destination."""
        self._set_auth_for_tx()
        mock_get_secret.return_value = "fake-api-key"

        # Google returns reordered indices: [1, 0] means person_2 first, then person_1
        # person_3 is the destination (not in intermediates)
        google_response = {"routes": [{"optimizedIntermediateWaypointIndex": [1, 0]}]}

        with responses.RequestsMock() as rsps:
            rsps.add(
                responses.POST,
                "https://routes.googleapis.com/directions/v2:computeRoutes",
                json=google_response,
                status=200,
            )
            response = self.test_client.post(
                "/workflows/external_request/US_TX/optimize_route",
                headers={"Origin": "http://localhost:3000"},
                json={
                    "origin": "100 Start St",
                    "waypoints": self.valid_waypoints,
                },
            )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        result = response.get_json()
        # Indices [1, 0] reorder the first two waypoints; last waypoint appended as destination
        self.assertEqual(result["optimizedOrder"], ["person_2", "person_1", "person_3"])
        self.assertTrue(result["isChanged"])

    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_optimize_route_success_with_destination(
        self, mock_get_secret: MagicMock
    ) -> None:
        """Successful optimization with an explicit destination address."""
        self._set_auth_for_tx()
        mock_get_secret.return_value = "fake-api-key"

        # All 3 waypoints are intermediates when a destination is provided.
        # Google returns reordered indices: [2, 0, 1]
        google_response = {
            "routes": [{"optimizedIntermediateWaypointIndex": [2, 0, 1]}]
        }

        with responses.RequestsMock() as rsps:
            rsps.add(
                responses.POST,
                "https://routes.googleapis.com/directions/v2:computeRoutes",
                json=google_response,
                status=200,
            )
            response = self.test_client.post(
                "/workflows/external_request/US_TX/optimize_route",
                headers={"Origin": "http://localhost:3000"},
                json={
                    "origin": "100 Start St",
                    "destination": "999 End St",
                    "waypoints": self.valid_waypoints,
                },
            )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        result = response.get_json()
        self.assertEqual(result["optimizedOrder"], ["person_3", "person_1", "person_2"])
        self.assertTrue(result["isChanged"])

    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_optimize_route_order_unchanged(self, mock_get_secret: MagicMock) -> None:
        """When Google returns the same order, isChanged should be False."""
        self._set_auth_for_tx()
        mock_get_secret.return_value = "fake-api-key"

        # Same order as original: [0, 1] for intermediates, person_3 as destination
        google_response = {"routes": [{"optimizedIntermediateWaypointIndex": [0, 1]}]}

        with responses.RequestsMock() as rsps:
            rsps.add(
                responses.POST,
                "https://routes.googleapis.com/directions/v2:computeRoutes",
                json=google_response,
                status=200,
            )
            response = self.test_client.post(
                "/workflows/external_request/US_TX/optimize_route",
                headers={"Origin": "http://localhost:3000"},
                json={
                    "origin": "100 Start St",
                    "waypoints": self.valid_waypoints,
                },
            )

        self.assertEqual(response.status_code, HTTPStatus.OK)
        result = response.get_json()
        self.assertEqual(result["optimizedOrder"], ["person_1", "person_2", "person_3"])
        self.assertFalse(result["isChanged"])

    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_optimize_route_idaho_supported(self, mock_get_secret: MagicMock) -> None:
        """Idaho has now been added and should not be rejected."""
        self._set_auth_for_id()
        mock_get_secret.return_value = "fake-api-key"

        google_response = {"routes": [{"optimizedIntermediateWaypointIndex": [1, 0]}]}

        with responses.RequestsMock() as rsps:
            rsps.add(
                responses.POST,
                "https://routes.googleapis.com/directions/v2:computeRoutes",
                json=google_response,
                status=200,
            )
            response = self.test_client.post(
                "/workflows/external_request/US_ID/optimize_route",
                headers={"Origin": "http://localhost:3000"},
                json={
                    "origin": "100 Start St",
                    "waypoints": self.valid_waypoints,
                },
            )

        self.assertEqual(response.status_code, HTTPStatus.OK)

    def test_optimize_route_unsupported_state(self) -> None:
        """States without home contact route planner enabled should be rejected."""
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_tn",
            "test_user@tennessee.gov",
        )

        response = self.test_client.post(
            "/workflows/external_request/US_TN/optimize_route",
            headers={"Origin": "http://localhost:3000"},
            json={
                "origin": "100 Start St",
                "waypoints": self.valid_waypoints,
            },
        )

        self.assertEqual(response.status_code, HTTPStatus.UNAUTHORIZED)

    def test_optimize_route_too_few_waypoints(self) -> None:
        """Fewer than 2 waypoints should return a 400."""
        self._set_auth_for_tx()

        response = self.test_client.post(
            "/workflows/external_request/US_TX/optimize_route",
            headers={"Origin": "http://localhost:3000"},
            json={
                "origin": "100 Start St",
                "waypoints": [self.valid_waypoints[0]],
            },
        )

        self.assertEqual(response.status_code, HTTPStatus.BAD_REQUEST)

    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_optimize_route_missing_api_key(self, mock_get_secret: MagicMock) -> None:
        """Missing Google API key should return 500."""
        self._set_auth_for_tx()
        mock_get_secret.return_value = None

        response = self.test_client.post(
            "/workflows/external_request/US_TX/optimize_route",
            headers={"Origin": "http://localhost:3000"},
            json={
                "origin": "100 Start St",
                "waypoints": self.valid_waypoints,
            },
        )

        self.assertEqual(response.status_code, HTTPStatus.INTERNAL_SERVER_ERROR)

    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_optimize_route_google_api_failure(
        self, mock_get_secret: MagicMock
    ) -> None:
        """Google API error should return 503."""
        self._set_auth_for_tx()
        mock_get_secret.return_value = "fake-api-key"

        with responses.RequestsMock() as rsps:
            rsps.add(
                responses.POST,
                "https://routes.googleapis.com/directions/v2:computeRoutes",
                json={"error": "something went wrong"},
                status=500,
            )
            response = self.test_client.post(
                "/workflows/external_request/US_TX/optimize_route",
                headers={"Origin": "http://localhost:3000"},
                json={
                    "origin": "100 Start St",
                    "waypoints": self.valid_waypoints,
                },
            )

        self.assertEqual(response.status_code, HTTPStatus.SERVICE_UNAVAILABLE)

    @patch("recidiviz.case_triage.workflows.workflows_routes.get_secret")
    def test_optimize_route_no_routes_returned(
        self, mock_get_secret: MagicMock
    ) -> None:
        """Empty routes response from Google should return 500."""
        self._set_auth_for_tx()
        mock_get_secret.return_value = "fake-api-key"

        with responses.RequestsMock() as rsps:
            rsps.add(
                responses.POST,
                "https://routes.googleapis.com/directions/v2:computeRoutes",
                json={"routes": []},
                status=200,
            )
            response = self.test_client.post(
                "/workflows/external_request/US_TX/optimize_route",
                headers={"Origin": "http://localhost:3000"},
                json={
                    "origin": "100 Start St",
                    "waypoints": self.valid_waypoints,
                },
            )

        self.assertEqual(response.status_code, HTTPStatus.INTERNAL_SERVER_ERROR)


MEETING_ID = "c3f1a9e2-7b4d-4e8a-9f21-0d6b5e3a8c47"


@patch(
    "recidiviz.case_triage.workflows.workflows_routes.WritebackRequestStore",
    autospec=True,
)
class TestContactNoteWritebackStatus(WorkflowsBlueprintTestCase):
    """Tests for the idempotency key on insert_contact_note and for
    get_contact_note_status."""

    def setUp(self) -> None:
        super().setUp()
        self.environ_patcher = patch.dict(
            os.environ, {"AUTH0_CLAIM_NAMESPACE": "https://recidiviz-test"}
        )
        self.environ_patcher.start()

    def tearDown(self) -> None:
        self.environ_patcher.stop()
        super().tearDown()

    def _post_us_co_contact_note(
        self,
        *,
        idempotency_key: str | None,
        should_queue_task: bool,
        headers: dict[str, str],
    ) -> TestResponse:
        request_body = {
            "stateCode": "US_CO",
            "personExternalId": PERSON_EXTERNAL_ID,
            "personExternalIdType": "US_CO_OFFENDERID",
            "staffId": STAFF_ID,
            "staffIdType": "US_CO_PARTYID",
            "contactOffice": "100000001",
            "contactNoteDateTime": "2023-01-01T01:23:45",
            "contactLocation": "OV2",
            "contactMethod": "2",
            "contactDurationMinutes": 30,
            "noteBody": "Test note body",
            "shouldQueueTask": should_queue_task,
        }
        if idempotency_key is not None:
            request_body["idempotencyKey"] = idempotency_key
        with self.test_app.test_request_context():
            return self.test_client.post(
                "/workflows/external_request/US_CO/insert_contact_note",
                headers=headers,
                json=request_body,
            )

    def _get_us_co_contact_note_status(
        self, *, idempotency_key: str, headers: dict[str, str]
    ) -> TestResponse:
        with self.test_app.test_request_context():
            return self.test_client.get(
                f"/workflows/external_request/US_CO/contact_note_status/{idempotency_key}",
                headers=headers,
            )

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    def test_insert_contact_note_with_idempotency_key_tracks_status(
        self, mock_interface: MagicMock, mock_store: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )
        mock_store.return_value.start_write.return_value = True
        mock_store.return_value.begin_write.return_value = True

        response = self._post_us_co_contact_note(
            idempotency_key=MEETING_ID, should_queue_task=False, headers={}
        )

        self.assertEqual(HTTPStatus.OK, response.status_code)
        mock_store.assert_called_once_with(state_code=StateCode.US_CO)
        mock_store.return_value.start_write.assert_called_once_with(
            idempotency_key=MEETING_ID,
            system_type=WorkflowsSystemType.SUPERVISION,
            staff_id=STAFF_ID,
        )
        mock_store.return_value.begin_write.assert_called_once_with(MEETING_ID)
        mock_interface.return_value.execute.assert_called_once()
        mock_store.return_value.finish_write.assert_called_once_with(
            idempotency_key=MEETING_ID, status=ExternalSystemRequestStatus.SUCCESS
        )

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    def test_insert_contact_note_with_started_idempotency_key_conflicts(
        self, mock_interface: MagicMock, mock_store: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )
        mock_store.return_value.start_write.return_value = False

        response = self._post_us_co_contact_note(
            idempotency_key=MEETING_ID, should_queue_task=False, headers={}
        )

        self.assertEqual(HTTPStatus.CONFLICT, response.status_code)
        mock_interface.return_value.execute.assert_not_called()
        mock_store.return_value.finish_write.assert_not_called()

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    def test_insert_contact_note_without_idempotency_key_skips_store(
        self, mock_interface: MagicMock, mock_store: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )

        response = self._post_us_co_contact_note(
            idempotency_key=None, should_queue_task=False, headers={}
        )

        self.assertEqual(HTTPStatus.OK, response.status_code)
        mock_interface.return_value.execute.assert_called_once()
        mock_store.assert_not_called()

    def test_insert_contact_note_with_invalid_idempotency_key_rejected(
        self, mock_store: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )

        response = self._post_us_co_contact_note(
            idempotency_key="meeting/../1", should_queue_task=False, headers={}
        )

        self.assertEqual(HTTPStatus.BAD_REQUEST, response.status_code)
        mock_store.assert_not_called()

    @patch(
        "recidiviz.case_triage.helpers._verify_cloud_task_oidc_token", return_value=True
    )
    @patch("recidiviz.case_triage.helpers.in_gcp", return_value=True)
    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    def test_insert_contact_note_cloud_task_redelivery_tracks_status_without_starting(
        self,
        mock_interface: MagicMock,
        _mock_in_gcp: MagicMock,
        _mock_verify_token: MagicMock,
        mock_store: MagicMock,
    ) -> None:
        mock_store.return_value.begin_write.return_value = True

        response = self._post_us_co_contact_note(
            idempotency_key=MEETING_ID, should_queue_task=False, headers={}
        )

        self.assertEqual(HTTPStatus.OK, response.status_code)
        mock_interface.return_value.execute.assert_called_once()
        mock_store.return_value.start_write.assert_not_called()
        mock_store.return_value.begin_write.assert_called_once_with(MEETING_ID)
        mock_store.return_value.finish_write.assert_called_once_with(
            idempotency_key=MEETING_ID, status=ExternalSystemRequestStatus.SUCCESS
        )

    @patch(
        "recidiviz.case_triage.helpers._verify_cloud_task_oidc_token", return_value=True
    )
    @patch("recidiviz.case_triage.helpers.in_gcp", return_value=True)
    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    def test_insert_contact_note_cloud_task_redelivery_skips_write_already_begun(
        self,
        mock_interface: MagicMock,
        _mock_in_gcp: MagicMock,
        _mock_verify_token: MagicMock,
        mock_store: MagicMock,
    ) -> None:
        mock_store.return_value.begin_write.return_value = False

        with self.assertLogs(level="INFO"):
            response = self._post_us_co_contact_note(
                idempotency_key=MEETING_ID, should_queue_task=False, headers={}
            )

        self.assertEqual(HTTPStatus.OK, response.status_code)
        mock_interface.return_value.execute.assert_not_called()
        mock_store.return_value.finish_write.assert_not_called()

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    def test_insert_contact_note_conflicts_when_another_delivery_began(
        self, mock_interface: MagicMock, mock_store: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )
        mock_store.return_value.start_write.return_value = True
        mock_store.return_value.begin_write.return_value = False

        with self.assertLogs(level="INFO"):
            response = self._post_us_co_contact_note(
                idempotency_key=MEETING_ID, should_queue_task=False, headers={}
            )

        self.assertEqual(HTTPStatus.CONFLICT, response.status_code)
        mock_interface.return_value.execute.assert_not_called()

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    def test_insert_contact_note_records_failure_when_a_tracker_raises(
        self, mock_interface: MagicMock, mock_store: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )
        mock_store.return_value.start_write.return_value = True
        mock_store.return_value.begin_write.return_value = True
        mock_interface.return_value.create_status_tracker.return_value.set_status.side_effect = RuntimeError(
            "Firestore unavailable"
        )

        with self.assertLogs(level="ERROR"):
            response = self._post_us_co_contact_note(
                idempotency_key=MEETING_ID, should_queue_task=False, headers={}
            )

        self.assertEqual(HTTPStatus.INTERNAL_SERVER_ERROR, response.status_code)
        mock_interface.return_value.execute.assert_not_called()
        mock_store.return_value.finish_write.assert_called_once_with(
            idempotency_key=MEETING_ID, status=ExternalSystemRequestStatus.FAILURE
        )

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    @patch(
        "recidiviz.case_triage.workflows.writeback.route_helpers.SingleCloudTaskQueueManager"
    )
    def test_insert_contact_note_queued_with_idempotency_key_starts_write(
        self,
        mock_task_manager: MagicMock,
        mock_interface: MagicMock,
        mock_store: MagicMock,
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )
        mock_store.return_value.start_write.return_value = True

        response = self._post_us_co_contact_note(
            idempotency_key=MEETING_ID, should_queue_task=True, headers={}
        )

        self.assertEqual(HTTPStatus.OK, response.status_code)
        mock_store.return_value.start_write.assert_called_once_with(
            idempotency_key=MEETING_ID,
            system_type=WorkflowsSystemType.SUPERVISION,
            staff_id=STAFF_ID,
        )
        mock_task_manager.return_value.create_task.assert_called_once()
        # The queued payload comes from this request data, so the redelivery
        # carries the key.
        self.assertEqual(MEETING_ID, mock_interface.call_args.args[0].idempotency_key)
        mock_interface.return_value.execute.assert_not_called()
        mock_store.return_value.begin_write.assert_not_called()
        mock_store.return_value.finish_write.assert_not_called()

    @patch(
        "recidiviz.case_triage.workflows.workflows_routes.UsCoContactNoteWritebackExecutor",
        autospec=True,
    )
    def test_insert_contact_note_with_idempotency_key_records_failure(
        self, mock_interface: MagicMock, mock_store: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )
        mock_store.return_value.start_write.return_value = True
        mock_store.return_value.begin_write.return_value = True
        mock_interface.return_value.execute.side_effect = ConnectionError(
            "connection reset"
        )

        with self.assertLogs(level="ERROR"):
            response = self._post_us_co_contact_note(
                idempotency_key=MEETING_ID, should_queue_task=False, headers={}
            )

        self.assertEqual(HTTPStatus.INTERNAL_SERVER_ERROR, response.status_code)
        mock_store.return_value.finish_write.assert_called_once_with(
            idempotency_key=MEETING_ID, status=ExternalSystemRequestStatus.FAILURE
        )

    def test_get_contact_note_status_for_own_note(self, mock_store: MagicMock) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )
        mock_store.return_value.get_status.return_value = WritebackRequestStatus(
            system_type=WorkflowsSystemType.SUPERVISION,
            staff_id=STAFF_ID,
            status=ExternalSystemRequestStatus.SUCCESS,
            updated_at=datetime.datetime(
                2023, 1, 1, 1, 23, 45, tzinfo=datetime.timezone.utc
            ),
        )

        response = self._get_us_co_contact_note_status(
            idempotency_key=MEETING_ID, headers={}
        )

        self.assertEqual(HTTPStatus.OK, response.status_code)
        self.assertEqual(
            {"status": "SUCCESS", "updatedAt": "2023-01-01T01:23:45+00:00"},
            response.get_json(),
        )
        mock_store.assert_called_once_with(state_code=StateCode.US_CO)
        mock_store.return_value.get_status.assert_called_once_with(MEETING_ID)

    def test_get_contact_note_status_for_recidiviz_user(
        self, mock_store: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "recidiviz", allowed_states=["US_CO"]
        )
        mock_store.return_value.get_status.return_value = WritebackRequestStatus(
            system_type=WorkflowsSystemType.SUPERVISION,
            staff_id=STAFF_ID,
            status=ExternalSystemRequestStatus.IN_PROGRESS,
            updated_at=datetime.datetime(
                2023, 1, 1, 1, 23, 45, tzinfo=datetime.timezone.utc
            ),
        )

        response = self._get_us_co_contact_note_status(
            idempotency_key=MEETING_ID, headers={"Origin": "http://localhost:3000"}
        )

        self.assertEqual(HTTPStatus.OK, response.status_code)
        self.assertEqual(
            {"status": "IN_PROGRESS", "updatedAt": "2023-01-01T01:23:45+00:00"},
            response.get_json(),
        )

    def test_get_contact_note_status_for_other_staff_not_found(
        self, mock_store: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )
        mock_store.return_value.get_status.return_value = WritebackRequestStatus(
            system_type=WorkflowsSystemType.SUPERVISION,
            staff_id="789",
            status=ExternalSystemRequestStatus.SUCCESS,
            updated_at=datetime.datetime(
                2023, 1, 1, 1, 23, 45, tzinfo=datetime.timezone.utc
            ),
        )

        response = self._get_us_co_contact_note_status(
            idempotency_key=MEETING_ID, headers={}
        )

        self.assertEqual(HTTPStatus.NOT_FOUND, response.status_code)

    def test_get_contact_note_status_for_unknown_key_not_found(
        self, mock_store: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )
        mock_store.return_value.get_status.return_value = None

        response = self._get_us_co_contact_note_status(
            idempotency_key=MEETING_ID, headers={}
        )

        self.assertEqual(HTTPStatus.NOT_FOUND, response.status_code)

    @patch(
        "recidiviz.case_triage.workflows.workflows_authorization.get_workflows_enabled_states",
        return_value=["US_CO"],
    )
    def test_get_contact_note_status_without_permission_denied(
        self, _mock_enabled_states: MagicMock, mock_store: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"workflowsFacilities": True},
        )
        mock_store.return_value.get_status.return_value = WritebackRequestStatus(
            system_type=WorkflowsSystemType.SUPERVISION,
            staff_id=STAFF_ID,
            status=ExternalSystemRequestStatus.SUCCESS,
            updated_at=datetime.datetime(
                2023, 1, 1, 1, 23, 45, tzinfo=datetime.timezone.utc
            ),
        )

        response = self._get_us_co_contact_note_status(
            idempotency_key=MEETING_ID, headers={"Origin": "http://localhost:3000"}
        )

        self.assertEqual(HTTPStatus.UNAUTHORIZED, response.status_code)

    def test_get_contact_note_status_with_invalid_key_rejected(
        self, mock_store: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"meetingsSupervision": True},
            authorized_party=MEETINGS_STAGING_AUTH0_CLIENT_ID,
        )

        response = self._get_us_co_contact_note_status(
            idempotency_key="meeting.1", headers={}
        )

        self.assertEqual(HTTPStatus.BAD_REQUEST, response.status_code)
        mock_store.assert_not_called()

    def test_get_contact_note_status_other_client_without_origin_denied(
        self, mock_store: MagicMock
    ) -> None:
        self.mock_authorization_handler.side_effect = self.auth_side_effect(
            "us_co",
            external_id=STAFF_ID,
            routes={"workflowsSupervision": True},
            authorized_party="some-other-client-id",
        )

        response = self._get_us_co_contact_note_status(
            idempotency_key=MEETING_ID, headers={}
        )

        self.assertEqual(HTTPStatus.FORBIDDEN, response.status_code)
        mock_store.assert_not_called()
