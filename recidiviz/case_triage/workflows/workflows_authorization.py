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
"""Implements user validations for workflows APIs."""

import os
from typing import Any, Dict, List

from flask import g, request

from recidiviz.calculator.query.state.views.outliers.workflows_enabled_states import (
    get_workflows_enabled_states,
)
from recidiviz.case_triage.authorization_utils import (
    get_active_feature_variants,
    on_successful_authorization_requested_state,
)
from recidiviz.case_triage.helpers import (
    GET_CONTACT_NOTE_STATUS_ENDPOINT,
    INSERT_CONTACT_NOTE_ENDPOINT,
)
from recidiviz.case_triage.workflows.writeback.contact_note_request import (
    CONTACT_NOTE_WRITEBACK_STATE_CODES,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.utils.auth.auth0 import AuthorizationError
from recidiviz.workflows.types import WorkflowsSystemType

# Maps each WorkflowsSystemType to the Auth0 routes claim that grants a user
# access to it.
_ROUTE_CLAIM_BY_WORKFLOWS_SYSTEM_TYPE: Dict[WorkflowsSystemType, str] = {
    WorkflowsSystemType.SUPERVISION: "workflowsSupervision",
    WorkflowsSystemType.INCARCERATION: "workflowsFacilities",
}

# Maps each WorkflowsSystemType to the Auth0 routes claim that grants a user
# Meetings access to it.
_MEETINGS_ROUTE_CLAIM_BY_WORKFLOWS_SYSTEM_TYPE: Dict[WorkflowsSystemType, str] = {
    WorkflowsSystemType.SUPERVISION: "meetingsSupervision",
    WorkflowsSystemType.INCARCERATION: "meetingsFacilities",
}

US_IA_EARLY_DISCHARGE_APPROVAL_FEATURE_VARIANT = "usIaEarlyDischargeApproval"


def on_successful_authorization_recidiviz_only(claims: Dict[str, Any]) -> None:
    """Only allows users whose state code is RECIDIVIZ"""
    app_metadata = claims[f"{os.environ['AUTH0_CLAIM_NAMESPACE']}/app_metadata"]
    user_state_code = app_metadata["stateCode"].upper()
    g.authenticated_user_email = claims.get(
        f"{os.environ['AUTH0_CLAIM_NAMESPACE']}/email_address"
    )
    if not g.authenticated_user_email:
        raise AuthorizationError(
            code="not_authorized",
            description="Access denied, email is missing or invalid",
        )

    if user_state_code == "RECIDIVIZ":
        return

    raise AuthorizationError(code="not_authorized", description="Access denied")


def on_successful_authorization(claims: Dict[str, Any]) -> None:
    """
    Saves the user email, given the requested state authorization is a no-op.
    """
    on_successful_authorization_requested_state(
        claims,
        _get_enabled_states_for_request(),
    )
    g.authenticated_user_email = claims.get(
        f"{os.environ['AUTH0_CLAIM_NAMESPACE']}/email_address"
    )
    app_metadata = claims[f"{os.environ['AUTH0_CLAIM_NAMESPACE']}/app_metadata"]
    user_state_code = app_metadata["stateCode"].upper()
    g.is_recidiviz_user = user_state_code == "RECIDIVIZ"

    is_recidiviz_or_csg = user_state_code in ("RECIDIVIZ", "CSG")
    # The external id in the token is sourced from the admin panel, so it may
    # not reliably exist where roster sync is not used.
    g.authenticated_user_external_id = (
        None if is_recidiviz_or_csg else app_metadata.get("externalId")
    )
    # The admin panel roster has no name for some users, so these may be None.
    g.authenticated_user_given_names = app_metadata.get("firstName")
    g.authenticated_user_surname = app_metadata.get("lastName")

    g.feature_variants = get_active_feature_variants(
        app_metadata.get("featureVariants", {}),
        app_metadata.get("pseudonymizedId", None),
    )
    g.routes = app_metadata.get("routes", {})
    # The client ID of the Auth0 application the user signed in through. The JWT
    # spec makes azp optional; a token without it gets no Meetings-only exemptions.
    g.authorized_party = claims.get("azp")


def _get_enabled_states_for_request() -> List[str]:
    """Returns the states the requested endpoint serves. The Meetings app also
    calls insert_contact_note and get_contact_note_status, so those routes serve
    every state with a contact note writeback executor, whether or not Workflows
    is enabled there."""
    if request.endpoint in (
        INSERT_CONTACT_NOTE_ENDPOINT,
        GET_CONTACT_NOTE_STATUS_ENDPOINT,
    ):
        return [state_code.value for state_code in CONTACT_NOTE_WRITEBACK_STATE_CODES]
    return get_workflows_enabled_states()


def get_allowed_workflows_system_types() -> List[WorkflowsSystemType]:
    """Returns the WorkflowsSystemTypes the authenticated caller's routes claim
    grants access to. Recidiviz users are exempt and are always allowed every
    system type."""
    if g.is_recidiviz_user:
        return list(WorkflowsSystemType)

    return [
        system_type
        for system_type, route_claim in _ROUTE_CLAIM_BY_WORKFLOWS_SYSTEM_TYPE.items()
        if g.routes.get(route_claim, False)
    ]


def require_workflows_system_type_permission(system_type: WorkflowsSystemType) -> None:
    """Raises AuthorizationError unless the authenticated caller's routes claim
    grants access to the given WorkflowsSystemType. Recidiviz users are exempt."""
    if system_type not in get_allowed_workflows_system_types():
        raise AuthorizationError(
            code="not_authorized",
            description=(
                f"Access denied: [{_ROUTE_CLAIM_BY_WORKFLOWS_SYSTEM_TYPE[system_type]}] "
                "permission required"
            ),
        )


def require_feature_variant(*, feature_variant: str) -> None:
    """Raises AuthorizationError unless the authenticated caller has the given
    feature variant active. Recidiviz users are exempt."""
    if g.is_recidiviz_user:
        return
    if feature_variant not in g.feature_variants:
        raise AuthorizationError(
            code="not_authorized",
            description=f"Access denied: [{feature_variant}] feature variant required",
        )


def require_workflows_or_meetings_system_type_permission(
    *,
    system_type: WorkflowsSystemType,
    state_code: StateCode,
) -> None:
    """Raises AuthorizationError unless the authenticated caller's routes claim
    grants Meetings access to the given WorkflowsSystemType, or grants Workflows
    access to it and Workflows is enabled in the given state. Recidiviz users are
    exempt."""
    if g.is_recidiviz_user:
        return
    meetings_route_claim = _MEETINGS_ROUTE_CLAIM_BY_WORKFLOWS_SYSTEM_TYPE[system_type]
    if g.routes.get(meetings_route_claim, False):
        return
    if state_code.value not in get_workflows_enabled_states():
        raise AuthorizationError(
            code="not_authorized",
            description=(
                f"Access denied: [{meetings_route_claim}] permission required in "
                f"[{state_code.value}]"
            ),
        )
    require_workflows_system_type_permission(system_type)
