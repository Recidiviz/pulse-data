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
"""Implements routes to support external requests from Workflows."""

import datetime
import hmac
import io
import logging
import uuid
import xml.etree.ElementTree as ET  # nosec B405 — used only to build/write XML we are sending out, not to parse
from http import HTTPStatus
from typing import List, Optional

import requests
import werkzeug.wrappers
from flask import Response, current_app, g, jsonify, make_response, request
from flask_smorest import Blueprint
from flask_wtf.csrf import generate_csrf
from pydantic import ConfigDict, TypeAdapter
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)
from twilio.rest import Client as TwilioClient

from recidiviz.calculator.query.state.views.outliers.workflows_enabled_states import (
    get_workflows_enabled_states,
)
from recidiviz.case_triage.authorization_utils import build_authorization_handler
from recidiviz.case_triage.helpers import (
    add_cors_headers_helper,
    validate_cors_helper,
    validate_request_helper,
)
from recidiviz.case_triage.workflows.api_schemas import (
    ProxySchema,
    WorkflowsConfigurationsResponseSchema,
    WorkflowsEmailUserSchema,
    WorkflowsEnqueueSmsRequestSchema,
    WorkflowsOpportunitiesRequestSchema,
    WorkflowsOptimizeRouteSchema,
    WorkflowsSendSmsRequestSchema,
)
from recidiviz.case_triage.workflows.constants import (
    ROUTE_PLANNER_ENABLED_STATES,
    WORKFLOWS_SMS_ENABLED_STATES,
    ExternalSystemRequestStatus,
)
from recidiviz.case_triage.workflows.utils import (
    TWILIO_CRITICAL_ERROR_CODES,
    allowed_twilio_dev_recipient,
    get_consolidated_status,
    get_sms_request_firestore_path,
    get_workflows_texting_error_message,
)
from recidiviz.case_triage.workflows.workflows_analytics import WorkflowsSegmentClient
from recidiviz.case_triage.workflows.workflows_authorization import (
    US_IA_EARLY_DISCHARGE_APPROVAL_FEATURE_VARIANT,
    get_allowed_workflows_system_types,
    on_successful_authorization,
    on_successful_authorization_recidiviz_only,
    require_feature_variant,
    require_workflows_or_meetings_system_type_permission,
    require_workflows_system_type_permission,
)
from recidiviz.case_triage.workflows.writeback.base import (
    RequestDataT,
    WritebackExecutorInterface,
    WritebackStatusTracker,
)
from recidiviz.case_triage.workflows.writeback.contact_note import (
    IDEMPOTENCY_KEY_REGEX,
    ContactNoteRequestData,
)
from recidiviz.case_triage.workflows.writeback.contact_note_request import (
    ContactNoteRequest,
)
from recidiviz.case_triage.workflows.writeback.route_helpers import (
    handle_writeback,
    handle_writeback_enqueue,
)
from recidiviz.case_triage.workflows.writeback.us_az_contact_note import (
    UsAzContactNoteRequestData,
    UsAzContactNoteWritebackExecutor,
)
from recidiviz.case_triage.workflows.writeback.us_co_contact_note import (
    UsCoContactNoteRequestData,
    UsCoContactNoteWritebackExecutor,
)
from recidiviz.case_triage.workflows.writeback.us_ia_early_discharge import (
    MCP_TRANSPORT_CONFIG,
    MCP_WS_RESPONSE_NS,
    RECIDIVIZ_SUPERVISOR_EXTERNAL_ID,
    McpCallbackData,
    McpCallbackMissingFieldsError,
    McpCallbackParseError,
    McpMessageAmbiguousError,
    McpMessageNotFoundError,
    UsIaEarlyDischargeRequestData,
    UsIaEarlyDischargeStatusTracker,
    UsIaEarlyDischargeWritebackExecutor,
)
from recidiviz.case_triage.workflows.writeback.us_nd_early_termination import (
    DOCSTARS_TRANSPORT_CONFIG,
    UsNdEarlyTerminationRequestData,
    UsNdEarlyTerminationWritebackExecutor,
)
from recidiviz.case_triage.workflows.writeback.us_tn_contact_note import (
    TOMIS_TRANSPORT_CONFIG,
    UsTnContactNoteRequestData,
    UsTnContactNoteWritebackExecutor,
    UsTnTEPEContactNoteRequestData,
)
from recidiviz.case_triage.workflows.writeback.writeback_request_store import (
    WritebackRequestStatusTracker,
    WritebackRequestStore,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.common.google_cloud.single_cloud_task_queue_manager import (
    CloudTaskQueueInfo,
    SingleCloudTaskQueueManager,
    get_cloud_task_json_body,
)
from recidiviz.firestore.firestore_client import FirestoreClientImpl
from recidiviz.utils.api_schemas import (
    load_api_schema,
    requires_api_schema,
    requires_pydantic_schema,
)
from recidiviz.utils.environment import get_gcp_environment, in_gcp, in_gcp_production
from recidiviz.utils.flask import jsonify_response
from recidiviz.utils.flask_exception import FlaskException
from recidiviz.utils.metadata import CloudRunMetadata
from recidiviz.utils.params import get_str_param_value
from recidiviz.utils.secrets import get_secret
from recidiviz.utils.sendgrid_client_wrapper import (
    SendGridClientWrapper,
    get_enforced_tls_only_state_codes,
)
from recidiviz.utils.types import assert_type
from recidiviz.utils.user_hash import normalized_email_hash
from recidiviz.workflows.querier.querier import WorkflowsQuerier
from recidiviz.workflows.types import OpportunityConfigResponse, WorkflowsSystemType

# requires_pydantic_schema logs validation errors, so they leave out the input:
# a contact note request holds the note and, for US_CO, contact code text.
_contact_note_adapter: TypeAdapter[ContactNoteRequestData] = TypeAdapter(
    ContactNoteRequest, config=ConfigDict(hide_input_in_errors=True)
)


if in_gcp():
    cloud_run_metadata = CloudRunMetadata.build_from_metadata_server(
        CloudRunMetadata.Service.CASE_TRIAGE
    )
else:
    cloud_run_metadata = CloudRunMetadata(
        project_id="123",
        region="us-central1",
        url="http://localhost:5000",
        service_account_email="fake-acct@fake-project.iam.gserviceaccount.com",
    )

WORKFLOWS_EXTERNAL_SYSTEM_REQUESTS_QUEUE = "workflows-external-system-requests-queue"

LOCALHOST_URL = "http://localhost:5000"
STAGING_URL = "https://app-staging.recidiviz.org"
PRODUCTION_URL = "https://app.recidiviz.org"

OPT_OUT_MESSAGE = "To stop receiving these texts, reply: STOP"

SUPERVISOR_EXTERNAL_ID_MISMATCH_MESSAGE = (
    "supervisor_external_id does not match authenticated user"
)

# Names of the Secret Manager secrets that /workflows/proxy may resolve and send
# a request to: the production and test URLs of the external systems that
# Workflows writeback already talks to. The proxy rejects every other name
# without looking it up, since the service account can read every secret in
# the project and most of them are not URLs.
PROXY_ALLOWED_URL_SECRETS: frozenset[str] = frozenset(
    {
        TOMIS_TRANSPORT_CONFIG.url_secret,
        TOMIS_TRANSPORT_CONFIG.test_url_secret,
        DOCSTARS_TRANSPORT_CONFIG.url_secret,
        DOCSTARS_TRANSPORT_CONFIG.test_url_secret,
        MCP_TRANSPORT_CONFIG.url_secret,
        MCP_TRANSPORT_CONFIG.test_url_secret,
    }
)


def _mcp_ws_response(
    *,
    status_code: HTTPStatus,
    message_id: str,
    description: str,
    transaction_status: str,
    error_code: str | None = None,
    error_msg: str | None = None,
) -> Response:
    """Returns a Flask Response with an XML body conforming to WSResponse.xsd.

    MCP expects this format as the HTTP response to its callback POSTs.
    """
    ET.register_namespace("ia", MCP_WS_RESPONSE_NS)
    root = ET.Element(f"{{{MCP_WS_RESPONSE_NS}}}WSResponse")
    ET.SubElement(root, f"{{{MCP_WS_RESPONSE_NS}}}MessageId").text = message_id
    ET.SubElement(root, f"{{{MCP_WS_RESPONSE_NS}}}Description").text = description
    ET.SubElement(
        root, f"{{{MCP_WS_RESPONSE_NS}}}TransactionStatus"
    ).text = transaction_status
    if error_code is not None:
        ET.SubElement(root, f"{{{MCP_WS_RESPONSE_NS}}}ErrorCode").text = error_code
    if error_msg is not None:
        ET.SubElement(root, f"{{{MCP_WS_RESPONSE_NS}}}ErrorMsg").text = error_msg
    buf = io.BytesIO()
    ET.ElementTree(root).write(buf, encoding="utf-8", xml_declaration=True)
    return make_response(
        buf.getvalue().decode("utf-8"),
        status_code,
        {"Content-Type": "text/xml; charset=utf-8"},
    )


def create_workflows_api_blueprint() -> Blueprint:
    """Creates the API blueprint for Workflows"""
    workflows_api = Blueprint("workflows", __name__)

    handle_authorization = build_authorization_handler(
        on_successful_authorization, "dashboard_auth0"
    )
    handle_recidiviz_only_authorization = build_authorization_handler(
        on_successful_authorization_recidiviz_only, "dashboard_auth0"
    )

    @workflows_api.before_request
    def validate_request() -> None:
        validate_request_helper(
            handle_authorization=handle_authorization,
            handle_recidiviz_only_authorization=handle_recidiviz_only_authorization,
        )

    @workflows_api.before_request
    def validate_cors() -> Optional[Response]:
        return validate_cors_helper()

    @workflows_api.after_request
    def add_cors_headers(
        response: werkzeug.wrappers.Response,
    ) -> werkzeug.wrappers.Response:
        return add_cors_headers_helper(response=response)

    @workflows_api.route("/<state>/init")
    def init(state: str) -> Response:  # pylint: disable=unused-argument
        return jsonify({"csrf": generate_csrf(current_app.secret_key)})

    @workflows_api.post("/proxy")
    @requires_api_schema(ProxySchema)
    def proxy() -> Response:
        url_secret = g.api_data["url_secret"]
        method = g.api_data["method"]
        if url_secret not in PROXY_ALLOWED_URL_SECRETS:
            logging.warning(
                "Workflows proxy: [%s] requested url_secret [%s], which is not in the proxy allowlist",
                g.authenticated_user_email,
                url_secret,
            )
            return make_response(
                "url_secret is not allowed for the Workflows proxy",
                HTTPStatus.FORBIDDEN,
            )

        if (url := get_secret(url_secret)) is None:
            return make_response(
                f"Secret [{url_secret}] not found", HTTPStatus.NOT_FOUND
            )

        logging.info(
            "Workflows proxy: [%s] is sending a [%s] request to url_secret [%s]",
            g.authenticated_user_email,
            method,
            url_secret,
        )

        response = requests.request(
            url=url,
            method=method,
            headers=g.api_data.get("headers"),
            json=g.api_data.get("json"),
            timeout=g.api_data.get("timeout"),
        )
        return make_response(response.text, response.status_code)

    @workflows_api.get("/ip")
    def ip() -> Response:
        ip_response = requests.get("http://curlmyip.org", timeout=10)
        return jsonify({"ip": ip_response.text})

    # TODO(#69065): Remove deprecated insert_tepe_contact_note endpoint once
    # frontend has migrated to insert_contact_note.
    @workflows_api.post("/external_request/<state>/insert_tepe_contact_note")
    @requires_pydantic_schema(UsTnTEPEContactNoteRequestData)
    def insert_tepe_contact_note(
        state: str,
        parsed_request_body: UsTnTEPEContactNoteRequestData,
    ) -> Response:
        require_workflows_system_type_permission(WorkflowsSystemType.SUPERVISION)

        if state.upper() != StateCode.US_TN.value:
            return jsonify_response(
                f"Not supported in {state.upper()}", HTTPStatus.BAD_REQUEST
            )

        # We can expect authenticated_user_external_id because TN supervision uses roster sync
        if not g.is_recidiviz_user:
            authenticated_external_id = getattr(
                g, "authenticated_user_external_id", None
            )
            if authenticated_external_id is None:
                return jsonify_response(
                    "User external ID not found in authentication context",
                    HTTPStatus.UNAUTHORIZED,
                )
            if parsed_request_body.staff_id != authenticated_external_id:
                return jsonify_response(
                    "staff_id does not match authenticated user",
                    HTTPStatus.UNAUTHORIZED,
                )

        new_request_data = parsed_request_body.to_new_request_data()
        if parsed_request_body.should_queue_task:
            return handle_writeback_enqueue(
                writeback_executor=UsTnContactNoteWritebackExecutor(new_request_data),
                base_url=cloud_run_metadata.url,
                handler_path=f"/workflows/external_request/{state.upper()}/insert_contact_note",
                service_account_email=cloud_run_metadata.service_account_email,
            )
        return handle_writeback(
            writeback_executor=UsTnContactNoteWritebackExecutor(new_request_data)
        )

    # TODO(#69065): Remove deprecated handle_insert_tepe_contact_note endpoint once
    # frontend has migrated to insert_contact_note and all in-flight cloud tasks
    # targeting this handler have been processed.
    @workflows_api.post("/external_request/<state>/handle_insert_tepe_contact_note")
    @requires_pydantic_schema(UsTnTEPEContactNoteRequestData)
    def handle_insert_tepe_contact_note(
        state: str,
        parsed_request_body: UsTnTEPEContactNoteRequestData,
    ) -> Response:
        if state.upper() != StateCode.US_TN.value:
            return jsonify_response(
                f"Not supported in {state.upper()}", HTTPStatus.BAD_REQUEST
            )

        return handle_writeback(
            UsTnContactNoteWritebackExecutor(parsed_request_body.to_new_request_data())
        )

    @workflows_api.post("/external_request/<state>/insert_contact_note")
    @requires_pydantic_schema(_contact_note_adapter)
    def insert_contact_note(
        state: str, parsed_request_body: ContactNoteRequestData
    ) -> Response:
        if state.upper() != parsed_request_body.state_code:
            return jsonify_response(
                f"State code from path ({state.upper()}) does not match state code in "
                f"request body ({parsed_request_body.state_code})",
                HTTPStatus.BAD_REQUEST,
            )

        # The Cloud Tasks redelivery of this same route carries no Auth0 identity
        # to check permissions or staff_id against; the producer call already
        # validated both below before enqueueing, so the redelivery trusts the
        # queued payload instead.
        if not g.is_cloud_task_request:
            require_workflows_or_meetings_system_type_permission(
                system_type=parsed_request_body.system_type,
                state_code=StateCode(parsed_request_body.state_code),
            )

            # We can expect authenticated_user_external_id because TN and CO
            # supervision use roster sync.
            if not g.is_recidiviz_user:
                authenticated_external_id = getattr(
                    g, "authenticated_user_external_id", None
                )
                if authenticated_external_id is None:
                    return jsonify_response(
                        "User external ID not found in authentication context",
                        HTTPStatus.UNAUTHORIZED,
                    )
                if parsed_request_body.staff_id != authenticated_external_id:
                    return jsonify_response(
                        "staff_id does not match authenticated user",
                        HTTPStatus.UNAUTHORIZED,
                    )

        def dispatch_writeback(
            executor: WritebackExecutorInterface[RequestDataT],
            additional_status_trackers: list[WritebackStatusTracker],
        ) -> Response:
            if parsed_request_body.should_queue_task:
                return handle_writeback_enqueue(
                    executor,
                    cloud_run_metadata.url,
                    f"/workflows/external_request/{parsed_request_body.state_code}/insert_contact_note",
                    cloud_run_metadata.service_account_email,
                    additional_status_trackers=additional_status_trackers,
                )
            return handle_writeback(
                executor, additional_status_trackers=additional_status_trackers
            )

        def writeback_or_enqueue_fn(
            executor: WritebackExecutorInterface[RequestDataT],
        ) -> Response:
            if (idempotency_key := parsed_request_body.idempotency_key) is None:
                return dispatch_writeback(executor, [])

            store = WritebackRequestStore(
                state_code=StateCode(parsed_request_body.state_code)
            )
            # The Cloud Tasks redelivery continues the attempt the first call
            # claimed, so only the first call claims the key.
            if not g.is_cloud_task_request and not store.start_write(
                idempotency_key=idempotency_key,
                system_type=parsed_request_body.system_type,
                staff_id=parsed_request_body.staff_id,
            ):
                return jsonify_response(
                    "A contact note with this idempotency key is in progress "
                    "or was already written",
                    HTTPStatus.CONFLICT,
                )
            if not parsed_request_body.should_queue_task and not store.begin_write(
                idempotency_key
            ):
                logging.info(
                    "Skipped a [%s] contact note write that another delivery "
                    "already began",
                    parsed_request_body.state_code,
                )
                # Cloud Tasks retries a delivery that doesn't return 2xx.
                return jsonify_response(
                    "Another request is already writing this contact note",
                    HTTPStatus.OK if g.is_cloud_task_request else HTTPStatus.CONFLICT,
                )

            try:
                return dispatch_writeback(
                    executor,
                    [
                        WritebackRequestStatusTracker(
                            store=store, idempotency_key=idempotency_key
                        )
                    ],
                )
            except Exception:
                # Only status trackers or the queue raise here, possibly before
                # the note was sent, so a failure lets the caller retry now. A
                # status already recorded as final stays.
                store.finish_write(
                    idempotency_key=idempotency_key,
                    status=ExternalSystemRequestStatus.FAILURE,
                )
                raise

        # Every executor below writes to the state's supervision system.
        match parsed_request_body:
            case UsAzContactNoteRequestData(
                system_type=WorkflowsSystemType.SUPERVISION
            ):
                # The Cloud Tasks redelivery has no Auth0 token, so it uses the
                # author name the first call put in the queued payload.
                return writeback_or_enqueue_fn(
                    UsAzContactNoteWritebackExecutor(
                        parsed_request_body
                        if g.is_cloud_task_request
                        else parsed_request_body.with_author_name(
                            is_recidiviz_user=g.is_recidiviz_user,
                            given_names=g.authenticated_user_given_names,
                            surname=g.authenticated_user_surname,
                        )
                    )
                )
            case UsCoContactNoteRequestData(
                system_type=WorkflowsSystemType.SUPERVISION
            ):
                # Recidiviz users may not write to eOMIS from production. In
                # staging, they write as the officer they are impersonating, whose
                # PARTYID the frontend sends as staff_id.
                if (
                    not g.is_cloud_task_request
                    and g.is_recidiviz_user
                    and in_gcp_production()
                ):
                    logging.warning(
                        "Denied a Recidiviz user's [%s] contact note writeback in "
                        "production",
                        parsed_request_body.state_code,
                    )
                    return jsonify_response(
                        "Recidiviz users cannot write contact notes to eOMIS in "
                        "production",
                        HTTPStatus.FORBIDDEN,
                    )
                # The Cloud Tasks redelivery has no Auth0 token, so it uses the
                # author name the first call put in the queued payload.
                return writeback_or_enqueue_fn(
                    UsCoContactNoteWritebackExecutor(
                        parsed_request_body
                        if g.is_cloud_task_request
                        else parsed_request_body.with_author_name(
                            is_recidiviz_user=g.is_recidiviz_user,
                            given_names=g.authenticated_user_given_names,
                            surname=g.authenticated_user_surname,
                        )
                    )
                )
            case UsTnContactNoteRequestData(
                system_type=WorkflowsSystemType.SUPERVISION
            ):
                return writeback_or_enqueue_fn(
                    UsTnContactNoteWritebackExecutor(parsed_request_body)
                )
            case _:
                return jsonify_response(
                    f"Contact note writeback is not supported for system type "
                    f"[{parsed_request_body.system_type.value}] in "
                    f"[{parsed_request_body.state_code}]",
                    HTTPStatus.BAD_REQUEST,
                )

    @workflows_api.get(
        "/external_request/<state>/contact_note_status/<idempotency_key>"
    )
    def get_contact_note_status(state: str, idempotency_key: str) -> Response:
        """Returns the status of the contact note the caller sent with
        idempotency_key. A caller who isn't a Recidiviz user can only see notes
        written as their own staff ID; any other key returns 404, the same as a key
        no one sent."""
        if not IDEMPOTENCY_KEY_REGEX.fullmatch(idempotency_key):
            return jsonify_response("Invalid idempotency key", HTTPStatus.BAD_REQUEST)

        state_code = StateCode(state.upper())
        writeback_status = WritebackRequestStore(state_code=state_code).get_status(
            idempotency_key
        )
        not_found_response = jsonify_response(
            "No contact note found for this idempotency key", HTTPStatus.NOT_FOUND
        )
        if writeback_status is None:
            return not_found_response
        if (
            not g.is_recidiviz_user
            and writeback_status.staff_id != g.authenticated_user_external_id
        ):
            return not_found_response

        require_workflows_or_meetings_system_type_permission(
            system_type=writeback_status.system_type, state_code=state_code
        )
        return make_response(
            jsonify(
                {
                    "status": writeback_status.status.value,
                    "updatedAt": writeback_status.updated_at.isoformat(),
                }
            ),
            HTTPStatus.OK,
        )

    @workflows_api.post("/external_request/<state>/enqueue_sms_request")
    @requires_api_schema(WorkflowsEnqueueSmsRequestSchema)
    def handle_enqueue_sms_request(
        state: str,
    ) -> Response:
        state_code = state.upper()

        if state_code not in WORKFLOWS_SMS_ENABLED_STATES:
            return jsonify_response(
                f"Unsupported sender state: {state_code}",
                HTTPStatus.UNAUTHORIZED,
            )

        recipient_external_id = g.api_data["recipient_external_id"]
        recipient_phone_number = g.api_data["recipient_phone_number"]
        sender_id = g.api_data["sender_id"]
        message = g.api_data["message"]

        if sender_id != g.authenticated_user_email:
            return jsonify_response(
                "sender_id does not match authenticated user",
                HTTPStatus.UNAUTHORIZED,
            )

        if not in_gcp_production() and not allowed_twilio_dev_recipient(
            recipient_phone_number
        ):
            return jsonify_response(
                f"{recipient_phone_number} is not an allowed recipient in f{get_gcp_environment()}",
                HTTPStatus.UNAUTHORIZED,
            )

        mid = str(uuid.uuid4())
        firestore_client = FirestoreClientImpl()
        firestore_path = get_sms_request_firestore_path(state, recipient_external_id)
        client_firestore_id = f"{state.lower()}_{recipient_external_id}"

        try:
            cloud_task_manager = SingleCloudTaskQueueManager(
                queue_info_cls=CloudTaskQueueInfo,
                queue_name=WORKFLOWS_EXTERNAL_SYSTEM_REQUESTS_QUEUE,
            )

            # Drop the caller's own bearer token rather than carrying it through
            # the queue: send_sms_request authenticates the Cloud Tasks OIDC
            # token Google attaches below, not a forwarded credential.
            headers_copy = {
                k: v for k, v in request.headers.items() if k.lower() != "authorization"
            }
            headers_copy["Referer"] = cloud_run_metadata.url

            cloud_task_manager.create_task(
                absolute_uri=f"{cloud_run_metadata.url}"
                f"/workflows/external_request/{state_code}/send_sms_request",
                body={
                    "message": message,
                    "recipient": f"+1{recipient_phone_number}",
                    "client_firestore_id": client_firestore_id,
                    "recipient_external_id": recipient_external_id,
                },
                headers=headers_copy,
                service_account_email=cloud_run_metadata.service_account_email,
            )
        except Exception as e:
            logging.error(e)
            firestore_client.set_document(
                firestore_path,
                {
                    "status": ExternalSystemRequestStatus.FAILURE.value,
                    "updated": {
                        "date": datetime.datetime.now(datetime.timezone.utc),
                        "by": sender_id,
                    },
                },
                merge=True,
            )
            return make_response(
                jsonify(
                    message=f"An unknown error occurred while queueing the send_sms_request task: {e}",
                ),
                HTTPStatus.INTERNAL_SERVER_ERROR,
            )

        logging.info("Enqueued send_sms_request task")

        firestore_client.set_document(
            firestore_path,
            {
                "updated": {
                    "date": datetime.datetime.now(datetime.timezone.utc),
                    "by": sender_id,
                },
                "status": ExternalSystemRequestStatus.IN_PROGRESS.value,
                "mid": mid,
                "sentBy": sender_id,
            },
            merge=True,
        )

        return make_response(jsonify(), HTTPStatus.OK)

    @workflows_api.post("/external_request/<state>/send_sms_request")
    def handle_send_sms_request(state: str) -> Response:
        cloud_task_body = get_cloud_task_json_body()

        # Validate schema
        data = load_api_schema(WorkflowsSendSmsRequestSchema, cloud_task_body)

        message = data["message"]
        recipient = data["recipient"]
        recipient_external_id = data["recipient_external_id"]
        state_code = state.upper()

        if state_code != "US_CA":
            return jsonify_response(
                f"Unsupported sender state: {state_code}", HTTPStatus.UNAUTHORIZED
            )

        if not in_gcp_production() and not allowed_twilio_dev_recipient(
            recipient[2:]  # Strip off the +1 at the beginning
        ):
            return jsonify_response(
                f"{recipient} is not an allowed recipient in GCP environment: {get_gcp_environment()}",
                HTTPStatus.UNAUTHORIZED,
            )

        account_sid = get_secret("twilio_sid")
        auth_token = get_secret("twilio_auth_token")
        messaging_service_sid = get_secret("twilio_us_ca_messaging_service_sid")

        if not account_sid or not auth_token or not messaging_service_sid:
            return jsonify_response(
                "Server missing API credentials",
                HTTPStatus.INTERNAL_SERVER_ERROR,
            )

        firestore_client = FirestoreClientImpl()
        firestore_path = get_sms_request_firestore_path(state, recipient_external_id)

        logging.info("Twilio send SMS gcp environment: [%s]", get_gcp_environment())
        url = LOCALHOST_URL
        if get_gcp_environment() == "staging":
            url = STAGING_URL
        if get_gcp_environment() == "production":
            url = PRODUCTION_URL

        try:
            client = TwilioClient(account_sid, auth_token)

            response_message = client.messages.create(
                body=f"{message}\n\n{OPT_OUT_MESSAGE}",
                messaging_service_sid=messaging_service_sid,
                to=recipient,
                status_callback=f"{url}/workflows/webhook/twilio_status",
            )

            firestore_client.set_document(
                firestore_path,
                {
                    "lastUpdated": datetime.datetime.now(datetime.timezone.utc),
                    "message_sid": response_message.sid,
                },
                merge=True,
            )

        except Exception as e:
            logging.error("Error sending sms request to Twilio. Error: %s", e)
            firestore_client.set_document(
                firestore_path,
                {
                    "status": ExternalSystemRequestStatus.FAILURE.value,
                    "updated": {
                        "date": datetime.datetime.now(datetime.timezone.utc),
                        "by": "RECIDIVIZ",
                    },
                    "errors": [str(e)],
                },
                merge=True,
            )
            return jsonify_response(
                "Error sending sms request to Twilio", HTTPStatus.INTERNAL_SERVER_ERROR
            )

        return jsonify_response(
            "Successfully sent sms request to twilio", HTTPStatus.OK
        )

    @workflows_api.post("/webhook/twilio_status")
    def handle_twilio_status() -> Response:
        # Segment setup
        segment_client = WorkflowsSegmentClient()

        status = get_str_param_value(
            "MessageStatus", request.values, preserve_case=True
        )
        message_sid = get_str_param_value(
            "MessageSid", request.values, preserve_case=True
        )
        error_code = get_str_param_value(
            "ErrorCode", request.values, preserve_case=True
        )
        error_message = get_workflows_texting_error_message(error_code)

        firestore_client = FirestoreClientImpl()
        milestones_messages_ref = firestore_client.get_collection_group(
            collection_path="milestonesMessages"
        )
        query = milestones_messages_ref.where("message_sid", "==", message_sid)
        client_updates_docs = query.get()

        for doc in client_updates_docs:
            milestonesMessage = doc.to_dict()

            if not milestonesMessage:
                continue

            # This endpoint will be hit multiple times per message, so check here if this is a new status change from
            # what we already have in Firestore.
            if milestonesMessage.get("rawStatus", "") != status:
                logging.info(
                    "Updating Segment logs with message status for doc: [%s]",
                    doc.reference.path,
                )
                segment_client.track_milestones_message_status(
                    user_hash=milestonesMessage.get("userHash", ""),
                    twilioRawStatus=status,
                    status=get_consolidated_status(status),
                    error_code=error_code,
                    error_message=error_message,
                )

            logging.info(
                "Updating Twilio message status for doc: [%s]", doc.reference.path
            )

            doc_update = {
                "status": get_consolidated_status(status),
                "lastUpdated": datetime.datetime.now(datetime.timezone.utc),
                "rawStatus": status,
            }

            if error_code:
                doc_update["errors"] = [error_message]
                doc_update["errorCode"] = error_code

            firestore_client.set_document(
                doc.reference.path,
                doc_update,
                merge=True,
            )

        try:
            # Raise an exception if the error code from Twilio is an
            # error with our account (vs a receiver or carrier error)
            # https://docs.google.com/spreadsheets/d/1xGgbc86Lmnk0uL3e7n2XZAnF4U-vTD3Z6-pfKZCM2q8/edit#gid=0
            if error_code and error_code in TWILIO_CRITICAL_ERROR_CODES:
                message = f"Critical Twilio account error [{error_code}] for message_sid [{message_sid}]"
                logging.error(message)
                raise FlaskException(
                    code="twilio_account_error",
                    description=message,
                    status_code=HTTPStatus.INTERNAL_SERVER_ERROR,
                )
        except FlaskException as error:
            return make_response(str(error.description), error.status_code)

        return make_response(jsonify(), HTTPStatus.NO_CONTENT)

    @workflows_api.post("/webhook/twilio_incoming_message")
    def handle_twilio_incoming_message() -> Response:
        opt_out_type = get_str_param_value(
            "OptOutType", request.values, preserve_case=True
        )
        recipient = get_str_param_value("From", request.values, preserve_case=True)

        if opt_out_type and recipient:
            segment_client = WorkflowsSegmentClient()
            firestore_client = FirestoreClientImpl()
            milestones_messages_ref = firestore_client.get_collection_group(
                collection_path="milestonesMessages"
            )
            # recipient phone numbers are prefixed with +1 in the request, but do not contain that prefix in Firestore
            query = milestones_messages_ref.where("recipient", "==", recipient[2:])
            client_updates_docs = query.get()

            for doc in client_updates_docs:
                milestonesMessage = doc.to_dict()

                if not milestonesMessage:
                    continue

                # This endpoint may be hit multiple times per recipient, so check here if this is a new
                # opt out type from what we already have in Firestore.
                # Opt out types are: STOP, START, and HELP
                if opt_out_type and opt_out_type != milestonesMessage.get("optOutType"):
                    logging.info(
                        "Updating Segment logs with opt out type for doc: [%s]",
                        doc.reference.path,
                    )
                    segment_client.track_milestones_message_opt_out(
                        user_hash=milestonesMessage.get("userHash", ""),
                        opt_out_type=opt_out_type,
                    )

                doc_update = {
                    "lastUpdated": datetime.datetime.now(datetime.timezone.utc),
                    "optOutType": opt_out_type,
                }
                firestore_client.set_document(
                    doc.reference.path,
                    doc_update,
                    merge=True,
                )

        return make_response(jsonify(), HTTPStatus.NO_CONTENT)

    @workflows_api.post(
        "/external_request/<state>/update_docstars_early_termination_date"
    )
    @requires_pydantic_schema(UsNdEarlyTerminationRequestData)
    def update_docstars_early_termination_date(
        state: str, parsed_request_body: UsNdEarlyTerminationRequestData
    ) -> Response:
        require_workflows_system_type_permission(WorkflowsSystemType.SUPERVISION)

        if state.upper() != StateCode.US_ND.value:
            return jsonify_response(
                f"Not supported in {state.upper()}", HTTPStatus.BAD_REQUEST
            )

        if parsed_request_body.user_email != g.authenticated_user_email:
            return jsonify_response(
                "user_email does not match authenticated user",
                HTTPStatus.UNAUTHORIZED,
            )

        if parsed_request_body.should_queue_task:
            return handle_writeback_enqueue(
                writeback_executor=UsNdEarlyTerminationWritebackExecutor(
                    parsed_request_body
                ),
                base_url=cloud_run_metadata.url,
                handler_path="/workflows/external_request/US_ND/handle_update_docstars_early_termination_date",
                service_account_email=cloud_run_metadata.service_account_email,
            )
        return handle_writeback(
            writeback_executor=UsNdEarlyTerminationWritebackExecutor(
                parsed_request_body
            )
        )

    # TODO(#69880): Migrate writeback handlers to unified handler using
    # request.get_json(force=True)
    @workflows_api.post(
        "/external_request/<state>/handle_update_docstars_early_termination_date"
    )
    @requires_pydantic_schema(UsNdEarlyTerminationRequestData)
    def handle_update_docstars_early_termination_date(
        state: str,
        parsed_request_body: UsNdEarlyTerminationRequestData,
    ) -> Response:
        if state.upper() != StateCode.US_ND.value:
            return jsonify_response(
                f"Not supported in {state.upper()}", HTTPStatus.BAD_REQUEST
            )

        return handle_writeback(
            UsNdEarlyTerminationWritebackExecutor(parsed_request_body)
        )

    @workflows_api.post("/external_request/<state>/email_user")
    @requires_api_schema(WorkflowsEmailUserSchema)
    def email_user(
        state: str,
    ) -> Response:
        # Validate the email from the request matches the signed-in user
        # This is currently only used in route planner enabled states for emailing a google maps route link
        if state.upper() not in ROUTE_PLANNER_ENABLED_STATES:
            return jsonify_response(
                f"Unsupported state for user emails: {state}",
                HTTPStatus.UNAUTHORIZED,
            )
        recipient_email = g.api_data["user_email"]
        if recipient_email != g.authenticated_user_email:
            return jsonify_response(
                "user_email in request body does not match authenticated user",
                HTTPStatus.UNAUTHORIZED,
            )

        sendgrid = (
            SendGridClientWrapper(key_type="enforced_tls_only")
            if state in get_enforced_tls_only_state_codes() and not g.is_recidiviz_user
            else SendGridClientWrapper()
        )

        subject = g.api_data["email_subject"]
        html_content = g.api_data["email_body"]
        reply_to_address = "feedback@recidiviz.org"
        reply_to_name = "Recidiviz Support"

        try:
            sendgrid.send_message(
                to_email=recipient_email,
                from_email="no-reply@recidiviz.org",
                from_email_name="Recidiviz",
                subject=subject,
                html_content=html_content,
                reply_to_email=reply_to_address,
                reply_to_name=reply_to_name,
                disable_unsubscribe=True,
            )
            logging.info('Emailed %s with the subject "%s"', recipient_email, subject)
            return jsonify_response(
                "Email successfully sent.",
                HTTPStatus.OK,
            )
        except Exception as e:
            logging.error(
                "Error while trying to send email to %s: %s", recipient_email, e
            )
            return jsonify_response(
                f"Error while trying to send email. Error: {e}",
                HTTPStatus.INTERNAL_SERVER_ERROR,
            )

    def build_routes_api_request(
        origin: str,
        intermediate_place_ids: List[str],
        destination_place_id: Optional[str] = None,
        destination_address: Optional[str] = None,
    ) -> dict:
        """
        Builds a type-safe request payload for the Google Routes API computeRoutes endpoint.

        Args:
            origin: The starting address as a string
            intermediate_place_ids: List of Google Maps Place IDs for waypoints to optimize
            destination_place_id: Google Maps Place ID for the destination (mutually exclusive with destination_address)
            destination_address: Address string for the destination (mutually exclusive with destination_place_id)

        Returns:
            Dictionary formatted for the Google Routes API with waypoint optimization enabled
        """
        # destination_address: used when the user provides a custom ending address (typed in the UI).
        # destination_place_id: used when no custom ending address is provided and the last
        # waypoint's place ID serves as the destination.
        if destination_address:
            destination = {"address": destination_address}
        elif destination_place_id:
            destination = {"placeId": destination_place_id}
        else:
            raise ValueError(
                "Either destination_place_id or destination_address must be provided"
            )

        return {
            "origin": {"address": origin},
            "destination": destination,
            "intermediates": [{"placeId": pid} for pid in intermediate_place_ids],
            "travelMode": "DRIVE",
            "optimizeWaypointOrder": True,
            "routingPreference": "TRAFFIC_AWARE",
        }

    @retry(
        retry=retry_if_exception_type(requests.RequestException),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=8),
        reraise=True,
    )
    def _call_google_routes_api(
        request_body: dict,
        api_key: str,
    ) -> requests.Response:
        response = requests.post(
            "https://routes.googleapis.com/directions/v2:computeRoutes",
            json=request_body,
            headers={
                "Content-Type": "application/json",
                "X-Goog-Api-Key": api_key,
                "X-Goog-FieldMask": "routes.optimizedIntermediateWaypointIndex",
            },
            timeout=10,
        )
        response.raise_for_status()
        return response

    @workflows_api.post("/external_request/<state>/optimize_route")
    @requires_api_schema(WorkflowsOptimizeRouteSchema)
    def optimize_route(state: str) -> Response:
        """
        Optimizes the order of waypoints for a route using Google Routes API.

        If a destination is provided, it will be used as the ending point and all
        waypoints will be treated as intermediate stops. Otherwise, the last
        waypoint will be treated as the destination.
        """
        if state.upper() not in ROUTE_PLANNER_ENABLED_STATES:
            return jsonify_response(
                f"Unsupported state for route optimization: {state}",
                HTTPStatus.UNAUTHORIZED,
            )

        origin = g.api_data["origin"]
        waypoints = g.api_data["waypoints"]
        # Optional ending address - if provided, all waypoints become intermediates
        destination = g.api_data.get("destination")

        if len(waypoints) < 2:
            return jsonify_response(
                "At least 2 waypoints required for optimization",
                HTTPStatus.BAD_REQUEST,
            )

        google_api_key = get_secret("google_routes_api_key")
        if not google_api_key:
            logging.error("Google Routes API key not found in secrets")
            return jsonify_response(
                "Route optimization service unavailable",
                HTTPStatus.INTERNAL_SERVER_ERROR,
            )

        # If a destination address is provided, all waypoints become intermediates.
        # Otherwise, the last waypoint becomes the destination.
        if destination:
            intermediate_place_ids = [wp["place_id"] for wp in waypoints]
            dest_kwargs = {"destination_address": destination}
        else:
            intermediate_place_ids = [wp["place_id"] for wp in waypoints[:-1]]
            dest_kwargs = {"destination_place_id": waypoints[-1]["place_id"]}

        google_request = build_routes_api_request(
            origin=origin,
            intermediate_place_ids=intermediate_place_ids,
            **dest_kwargs,
        )

        try:
            response = _call_google_routes_api(google_request, google_api_key)
            result = response.json()

            if "routes" not in result or len(result["routes"]) == 0:
                return jsonify_response(
                    "No route found",
                    HTTPStatus.INTERNAL_SERVER_ERROR,
                )

            optimized_indices = result["routes"][0].get(
                "optimizedIntermediateWaypointIndex", []
            )

            original_order = [wp["pseudonymized_id"] for wp in waypoints]

            # Filter out invalid indices from Google's response (e.g., -1 sentinel
            # values). Only keep indices that are valid for the intermediates array.
            num_intermediates = len(intermediate_place_ids)
            valid_indices = [
                i
                for i in optimized_indices
                if isinstance(i, int) and 0 <= i < num_intermediates
            ]

            if valid_indices and len(valid_indices) == num_intermediates:
                optimized_order = [
                    waypoints[i]["pseudonymized_id"] for i in valid_indices
                ]
                # If no destination was provided, the last waypoint was used as
                # destination (not in intermediates), so add it at the end
                if not destination:
                    optimized_order.append(waypoints[-1]["pseudonymized_id"])
            else:
                # No valid optimization returned, use original order
                optimized_order = original_order

            # Google returns optimizedIntermediateWaypointIndex even when the
            # order hasn't changed, so we compare against original_order explicitly.
            is_changed = optimized_order != original_order

            return jsonify({"optimizedOrder": optimized_order, "isChanged": is_changed})

        except requests.RequestException as e:
            logging.error("Error calling Google Routes API: %s", e)
            return jsonify_response(
                "Route optimization service unavailable",
                HTTPStatus.SERVICE_UNAVAILABLE,
            )
        except Exception as e:
            logging.error("Unexpected error during route optimization: %s", e)
            return jsonify_response(
                "Route optimization failed", HTTPStatus.INTERNAL_SERVER_ERROR
            )

    @workflows_api.post("/external_request/<state>/submit_early_discharge_form")
    @requires_pydantic_schema(UsIaEarlyDischargeRequestData)
    def submit_early_discharge_form(
        state: str, parsed_request_body: UsIaEarlyDischargeRequestData
    ) -> Response:
        require_workflows_system_type_permission(WorkflowsSystemType.SUPERVISION)
        require_feature_variant(
            feature_variant=US_IA_EARLY_DISCHARGE_APPROVAL_FEATURE_VARIANT
        )

        # Frontend entry point. Either runs the writeback synchronously or enqueues
        # a Cloud Task that calls handle_early_discharge_form to do it asynchronously.
        if state.upper() != StateCode.US_IA.value:
            return jsonify_response(
                f"Not supported in {state.upper()}", HTTPStatus.BAD_REQUEST
            )

        if g.is_recidiviz_user:
            # Keep Recidiviz users from submitting as a real supervisor in production.
            if (
                in_gcp_production()
                and parsed_request_body.supervisor_external_id
                != RECIDIVIZ_SUPERVISOR_EXTERNAL_ID
            ):
                logging.warning(
                    "Denied an early discharge submission in production from "
                    "Recidiviz user [%s] with a supervisor_external_id other than [%s]",
                    normalized_email_hash(assert_type(g.authenticated_user_email, str)),
                    RECIDIVIZ_SUPERVISOR_EXTERNAL_ID,
                )
                return jsonify_response(
                    SUPERVISOR_EXTERNAL_ID_MISMATCH_MESSAGE, HTTPStatus.UNAUTHORIZED
                )
        else:
            authenticated_external_id = getattr(
                g, "authenticated_user_external_id", None
            )
            if authenticated_external_id is None:
                return jsonify_response(
                    "User external ID not found in authentication context",
                    HTTPStatus.UNAUTHORIZED,
                )
            if parsed_request_body.supervisor_external_id != authenticated_external_id:
                logging.warning(
                    "Denied an early discharge submission from user [%s] with a "
                    "supervisor_external_id that doesn't match their own",
                    normalized_email_hash(assert_type(g.authenticated_user_email, str)),
                )
                return jsonify_response(
                    SUPERVISOR_EXTERNAL_ID_MISMATCH_MESSAGE, HTTPStatus.UNAUTHORIZED
                )

        executor = UsIaEarlyDischargeWritebackExecutor(parsed_request_body)
        blocking = executor.create_status_tracker().get_charges_blocking_resubmission()
        if blocking:
            return jsonify_response(
                f"Cannot resubmit charges with active or successful status: {blocking}",
                HTTPStatus.CONFLICT,
            )

        if parsed_request_body.should_queue_task:
            return handle_writeback_enqueue(
                writeback_executor=executor,
                base_url=cloud_run_metadata.url,
                handler_path="/workflows/external_request/US_IA/handle_early_discharge_form",
                service_account_email=cloud_run_metadata.service_account_email,
            )
        return handle_writeback(writeback_executor=executor)

    @workflows_api.post("/external_request/<state>/handle_early_discharge_form")
    @requires_pydantic_schema(UsIaEarlyDischargeRequestData)
    def handle_early_discharge_form(
        state: str, parsed_request_body: UsIaEarlyDischargeRequestData
    ) -> Response:
        # Cloud Tasks target. Only called by the task queue, never directly by the frontend.
        if state.upper() != StateCode.US_IA.value:
            return jsonify_response(
                f"Not supported in {state.upper()}", HTTPStatus.BAD_REQUEST
            )

        return handle_writeback(
            writeback_executor=UsIaEarlyDischargeWritebackExecutor(parsed_request_body)
        )

    @workflows_api.post("/webhook/mcp_us_ia_early_discharge_status")
    def handle_mcp_us_ia_early_discharge_callback() -> Response:
        """Receives ATG processing results from MCP after an early discharge submission.

        MCP calls this endpoint once ATG has accepted or rejected the request.
        Auth is via a shared secret in the Authorization header, validated with
        constant-time comparison to prevent timing attacks.
        """
        auth_header = request.headers.get("Authorization", "")
        expected_token = get_secret("workflows_us_ia_mcp_callback_token")
        if expected_token is None or not hmac.compare_digest(
            auth_header, expected_token
        ):
            logging.warning(
                "MCP early discharge callback: unauthorized request from [%s]",
                request.remote_addr,
            )
            return _mcp_ws_response(
                status_code=HTTPStatus.OK,
                message_id="",
                description="Unauthorized",
                transaction_status="E",
            )

        body = request.get_data(as_text=True)
        if not body:
            return _mcp_ws_response(
                status_code=HTTPStatus.OK,
                message_id="",
                description="Empty request body",
                transaction_status="E",
            )

        try:
            callback_data = McpCallbackData.from_callback_xml(body)
        except McpCallbackParseError as e:
            logging.error(
                "MCP early discharge callback: failed to parse payload: %s; body: [%s]",
                e,
                body,
            )
            return _mcp_ws_response(
                status_code=HTTPStatus.OK,
                message_id="",
                description="Invalid callback XML",
                transaction_status="E",
                error_msg=str(e),
            )
        except McpCallbackMissingFieldsError as e:
            logging.error(
                "MCP early discharge callback: missing required fields: %s; body: [%s]",
                e,
                body,
            )
            return _mcp_ws_response(
                status_code=HTTPStatus.OK,
                message_id="",
                description="Missing required fields in callback payload",
                transaction_status="E",
                error_msg=str(e),
            )

        logging.info(
            "MCP early discharge callback: received message ID [%s]",
            callback_data.message_id,
        )

        try:
            tracker = UsIaEarlyDischargeStatusTracker.from_message_id(
                callback_data.message_id, FirestoreClientImpl()
            )
        except McpMessageNotFoundError as e:
            logging.error("MCP early discharge callback: %s; body: [%s]", e, body)
            return _mcp_ws_response(
                status_code=HTTPStatus.OK,
                message_id=callback_data.message_id,
                description=str(e),
                transaction_status="E",
            )
        except McpMessageAmbiguousError as e:
            logging.error("MCP early discharge callback: %s; body: [%s]", e, body)
            return _mcp_ws_response(
                status_code=HTTPStatus.OK,
                message_id=callback_data.message_id,
                description=str(e),
                transaction_status="E",
            )

        tracker.apply_mcp_callback(callback_data)

        logging.info(
            "MCP early discharge callback: applied status [%s] for message ID [%s]",
            callback_data.transaction_status,
            callback_data.message_id,
        )
        if callback_data.transaction_status == "E":
            logging.warning(
                "MCP early discharge callback: ATG returned error for message ID [%s]; body: [%s]",
                callback_data.message_id,
                body,
            )
        return _mcp_ws_response(
            status_code=HTTPStatus.OK,
            message_id=callback_data.message_id,
            description="Callback processed",
            transaction_status="S",
        )

    # TODO(COS-140): Remove GET once the dashboard sends POST in production.
    @workflows_api.route("/<state>/opportunities", methods=["GET", "POST"])
    @workflows_api.response(HTTPStatus.OK, WorkflowsConfigurationsResponseSchema)
    def get_opportunities(state: str) -> dict:
        state_code = state.upper()
        if state_code not in get_workflows_enabled_states():
            return {"enabled_configs": {}}

        feature_variants: List[str] = list(g.get("feature_variants", {}).keys())
        if g.is_recidiviz_user:
            if request.method == "GET" and "featureVariants" in request.args:
                feature_variants = request.args["featureVariants"].split(",")
            if request.method == "POST":
                feature_variants = load_api_schema(
                    WorkflowsOpportunitiesRequestSchema, request.json
                )["feature_variants"]

        querier = WorkflowsQuerier(StateCode(state_code))

        opps = querier.get_enabled_opportunities(
            get_allowed_workflows_system_types(),
            feature_variants,
        )

        opp_types = [o.opportunity_type for o in opps]

        enabled_configs = querier.get_top_config_for_opportunity_types(
            opp_types, feature_variants
        )

        config_response = {
            opp.opportunity_type: OpportunityConfigResponse.from_opportunity_and_config(
                opp, enabled_configs[opp.opportunity_type]
            ).to_dict()
            for opp in opps
            if opp.opportunity_type in enabled_configs
        }

        return {"enabled_configs": config_response}

    return workflows_api
