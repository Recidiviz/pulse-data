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
"""Shared route helper functions for writeback endpoints."""
import logging
from collections.abc import Sequence
from http import HTTPStatus

from flask import Response, jsonify, make_response, request

from recidiviz.case_triage.workflows.constants import ExternalSystemRequestStatus
from recidiviz.case_triage.workflows.writeback.base import (
    RequestDataT,
    WritebackExecutorInterface,
    WritebackRejectedError,
    WritebackStatusTracker,
)
from recidiviz.common.google_cloud.single_cloud_task_queue_manager import (
    CloudTaskQueueInfo,
    SingleCloudTaskQueueManager,
)
from recidiviz.utils.flask import jsonify_response

WORKFLOWS_EXTERNAL_SYSTEM_REQUESTS_QUEUE = "workflows-external-system-requests-queue"


class _AllStatusTrackers(WritebackStatusTracker):
    """Sets each status on every tracker in order. A tracker that raises doesn't
    stop the trackers after it; the first error is raised once all have run."""

    def __init__(self, status_trackers: list[WritebackStatusTracker]) -> None:
        self.status_trackers = status_trackers

    def set_status(self, status: ExternalSystemRequestStatus) -> None:
        first_error: Exception | None = None
        for status_tracker in self.status_trackers:
            try:
                status_tracker.set_status(status)
            except Exception as e:
                # Logs only the type: SQLAlchemy errors print their bound
                # parameters, such as staff IDs, and Firestore errors can print
                # document paths that contain a person's external ID.
                logging.error(
                    "[%s] failed to record status [%s]: [%s]",
                    type(status_tracker).__name__,
                    status.value,
                    type(e).__name__,
                )
                if first_error is None:
                    first_error = e
        if first_error is not None:
            raise first_error


def handle_writeback(
    writeback_executor: WritebackExecutorInterface[RequestDataT],
    *,
    additional_status_trackers: Sequence[WritebackStatusTracker] = (),
) -> Response:
    """Writes directly to the external system.

    Args:
        writeback_executor: The executor to use to perform writeback.
        additional_status_trackers: Trackers that record each status before the
            executor's own tracker does, such as the Postgres tracker for a
            contact note sent with an idempotency key.
    """
    status_tracker = _AllStatusTrackers(
        [*additional_status_trackers, writeback_executor.create_status_tracker()]
    )

    status_tracker.set_status(ExternalSystemRequestStatus.IN_PROGRESS)

    try:
        writeback_executor.execute()
    except WritebackRejectedError:
        status_tracker.set_status(ExternalSystemRequestStatus.FAILURE)
        return jsonify_response(
            f"'{writeback_executor.operation_action_description}' failed",
            HTTPStatus.INTERNAL_SERVER_ERROR,
        )
    except Exception as e:
        logging.error(
            "'%s' failed: %s", writeback_executor.operation_action_description, e
        )
        status_tracker.set_status(ExternalSystemRequestStatus.FAILURE)
        return jsonify_response(
            f"'{writeback_executor.operation_action_description}' failed",
            HTTPStatus.INTERNAL_SERVER_ERROR,
        )
    status_tracker.set_status(ExternalSystemRequestStatus.SUCCESS)
    return jsonify_response(
        f"'{writeback_executor.operation_action_description}' completed",
        HTTPStatus.OK,
    )


def handle_writeback_enqueue(
    writeback_executor: WritebackExecutorInterface[RequestDataT],
    base_url: str,
    handler_path: str,
    service_account_email: str,
    *,
    additional_status_trackers: Sequence[WritebackStatusTracker] = (),
) -> Response:
    """Enqueues a Cloud Task to perform the writeback separately.

    Args:
        writeback_executor: The executor to use to perform writeback.
        base_url: Base URL of the service (for Cloud Task Referer header and handler URL).
        handler_path: Relative path to the Cloud Task handler endpoint.
        service_account_email: Service account Cloud Tasks uses to mint the OIDC
            token the handler endpoint authenticates against.
        additional_status_trackers: Trackers that record each status before the
            executor's own tracker does, such as the Postgres tracker for a
            contact note sent with an idempotency key.
    """
    status_tracker = _AllStatusTrackers(
        [*additional_status_trackers, writeback_executor.create_status_tracker()]
    )

    try:
        cloud_task_manager = SingleCloudTaskQueueManager(
            queue_info_cls=CloudTaskQueueInfo,
            queue_name=WORKFLOWS_EXTERNAL_SYSTEM_REQUESTS_QUEUE,
        )

        # Drop the caller's own bearer token rather than carrying it through the
        # queue: the handler endpoint authenticates the Cloud Tasks OIDC token
        # Google attaches for service_account_email, not a forwarded credential.
        headers_copy = {
            k: v for k, v in request.headers.items() if k.lower() != "authorization"
        }
        headers_copy["Referer"] = base_url

        cloud_task_manager.create_task(
            absolute_uri=f"{base_url}{handler_path}",
            body=writeback_executor.to_cloud_task_payload(),
            headers=headers_copy,
            service_account_email=service_account_email,
        )
    except Exception as e:
        logging.error(
            "'%s' failed to queue: %s",
            writeback_executor.operation_action_description,
            e,
        )
        status_tracker.set_status(ExternalSystemRequestStatus.FAILURE)
        return jsonify_response(
            f"'{writeback_executor.operation_action_description}' failed to queue",
            HTTPStatus.INTERNAL_SERVER_ERROR,
        )

    status_tracker.set_status(ExternalSystemRequestStatus.IN_PROGRESS)
    return make_response(
        jsonify(
            f"'{writeback_executor.operation_action_description}' queued successfully"
        ),
        HTTPStatus.OK,
    )
