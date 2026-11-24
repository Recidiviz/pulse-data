# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2023 Recidiviz, Inc.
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
"""Contains Marshmallow schemas for Workflows API"""

import re
from typing import Any, Dict

from marshmallow import Schema, ValidationError, fields, post_load, validates_schema

from recidiviz.utils.api_schemas import CamelCaseSchema, CamelOrSnakeCaseSchema


class ProxySchema(Schema):
    url_secret = fields.Str(required=True)
    method = fields.Str(required=True)
    headers = fields.Dict()
    json = fields.Dict()
    timeout = fields.Integer(load_default=360)


def validate_phone_number(phone_number: str) -> None:
    """
    Validates that a string is a 10-digit number without an area code that starts with a 0 or 1
    e.g. 2223334444 is allowed and 1112223333 or 0112223333 are not
    """
    if not re.match(r"[2-9]\d{9}", phone_number):
        raise ValidationError(f"{phone_number} is not a valid US phone number")


class WorkflowsEnqueueSmsRequestSchema(CamelOrSnakeCaseSchema):
    """
    The schema expected by the /workflows/external_request/<state>/enqueue_sms_request
    Camel-cased keys are expected since the request is coming from the dashboards app

    message: The string text message that will be sent through twilio
    recipient_phone_number: The 10-digit phone number for the recipient
    recipient_external_id: The pseudonymized ID for the recipient
    sender_id: The email address of the user who is sending the message
    """

    message = fields.Str(required=True)
    recipient_phone_number = fields.Str(required=True, validate=validate_phone_number)
    recipient_external_id = fields.Str(required=True)
    sender_id = fields.Str(required=True)
    user_hash = fields.Str(required=True)


def validate_e164_phone_number(phone_number: str) -> None:
    """
    Validates that a string matches E.164 schema for a US phone number
    e.g. +12223334444
    """
    if not re.match(r"\+1\d{10}", phone_number):
        raise ValidationError(
            f"{phone_number} is not a valid US phone number using E.164"
        )


class WorkflowsSendSmsRequestSchema(CamelOrSnakeCaseSchema):
    """
    The schema expected by the /workflows/external_request/<state>/send_sms_request.
    """

    message = fields.Str(required=True)
    recipient_external_id = fields.Str(required=True)
    recipient = fields.Str(required=True, validate=validate_e164_phone_number)
    client_firestore_id = fields.Str(required=True)


class WorkflowsEmailUserSchema(CamelOrSnakeCaseSchema):
    """
    The schema expected by the /workflows/external_request/<state>/email_user endpoint.
    Camel-cased keys are expected since the request is coming from the dashboards app
    """

    user_email = fields.Str(required=True)
    email_subject = fields.Str(required=True)
    email_body = fields.Str(required=True)  # As HTML


class WorkflowsConfigSchema(CamelCaseSchema):
    """
    Schema used to represent a Workflows opportunity config. Also used for the admin panel
    """

    class SnoozeConfigSchema(CamelCaseSchema):
        class AutoSnoozeParamsSchema(CamelCaseSchema):
            type = fields.Str(required=True)
            params = fields.Dict(fields.Str(), fields.Raw(), required=True)

        default_snooze_days = fields.Integer(required=False)
        max_snooze_days = fields.Integer(required=False)
        auto_snooze_params = fields.Nested(AutoSnoozeParamsSchema(), required=False)

        @validates_schema
        def validate_union(self, data: Dict, **_kwargs: Any) -> None:
            if "auto_snooze_params" in data:
                print(data)
                if "default_snooze_days" in data or "max_snooze_days" in data:
                    raise ValidationError("Snooze contains both manual and auto fields")
            else:
                if "default_snooze_days" not in data or "max_snooze_days" not in data:
                    raise ValidationError("Snooze is missing a required field")

    class CriteriaCopySchema(CamelCaseSchema):
        key = fields.Str()
        text = fields.Str()
        tooltip = fields.Str(required=False)

    class KeylessCriteriaCopySchema(CamelCaseSchema):
        text = fields.Str()
        tooltip = fields.Str(required=False)

    class EnabledColumnSchema(CamelCaseSchema):
        """Schema for a single column in enabledColumns used for table configuration."""

        # Mirrors the sorting function names supported by @tanstack/react-table, which
        # the frontend uses to render columns.
        SORTING_FN_OPTIONS = (
            "alphanumeric",
            "alphanumericCaseSensitive",
            "text",
            "textCaseSensitive",
            "datetime",
            "basic",
        )

        column_id = fields.Str(required=True)
        column_header = fields.Str(required=False, allow_none=True, load_default=None)
        cell_value = fields.Str(required=False, allow_none=True, load_default=None)
        sorting_fn = fields.Str(required=False, allow_none=True, load_default=None)

        @post_load
        # pylint: disable=unused-argument
        def normalize_column_id(
            self, data: Dict[str, Any], **kwargs: Dict[str, Any]
        ) -> Dict[str, Any]:
            """Normalize column_id to upper-case with surrounding whitespace stripped."""
            column_id = data["column_id"].strip().upper().replace(" ", "_")
            if not column_id:
                raise ValidationError(
                    {"column_id": ["Must not be empty or whitespace."]}
                )
            data["column_id"] = column_id
            return data

        @post_load
        # pylint: disable=unused-argument
        def empty_strings_to_none(
            self, data: Dict[str, Any], **kwargs: Dict[str, Any]
        ) -> Dict[str, Any]:
            """Coerce empty-string optional values to None."""
            for field_name in ("column_header", "cell_value", "sorting_fn"):
                if data.get(field_name) == "":
                    data[field_name] = None
            return data

        @validates_schema
        def validate_sorting_fn(self, data: Dict, **_kwargs: Any) -> None:
            sorting_fn = data.get("sorting_fn")
            if sorting_fn and sorting_fn not in self.SORTING_FN_OPTIONS:
                raise ValidationError(
                    f"'sortingFn' must be one of {self.SORTING_FN_OPTIONS}, got '{sorting_fn}'"
                )

    class DenialReasonsSchema(CamelCaseSchema):
        key = fields.Str()
        text = fields.Str()

    class TabGroupsSchema(CamelCaseSchema):
        key = fields.Str()
        tabs = fields.List(fields.Str())

    class SortParamSchema(CamelCaseSchema):
        field = fields.Str()
        sort_direction = fields.Str(required=False)
        undefined_behavior = fields.Str(required=False)

    class NotificationSchema(CamelCaseSchema):
        id = fields.Str()
        title = fields.Str(required=False)
        pages = fields.List(fields.Str(), required=False)
        type = fields.Str(required=False)
        body = fields.Str()
        cta = fields.Str(required=False)

    class SubcategoryHeadingSchema(CamelCaseSchema):
        subcategory = fields.Str()
        text = fields.Str()

    class TabTextSchema(CamelCaseSchema):
        tab = fields.Str()
        text = fields.Str()

    class TabTextListSchema(CamelCaseSchema):
        tab = fields.Str()
        texts = fields.List(fields.Str())

    state_code = fields.Str()
    display_name = fields.Str()
    feature_variant = fields.Str(required=False)
    dynamic_eligibility_text = fields.Str()
    eligibility_date_text = fields.Str(required=False)
    hide_denial_revert = fields.Bool()
    tooltip_eligibility_text = fields.Str(required=False)
    call_to_action = fields.Str(required=False)
    subheading = fields.Str(required=False)
    snooze = fields.Nested(SnoozeConfigSchema(), required=False)
    denial_reasons = fields.List(fields.Nested(DenialReasonsSchema()))
    denial_text = fields.Str(required=False)
    initial_header = fields.Str(required=False)
    eligible_criteria_copy = fields.List(fields.Nested(CriteriaCopySchema()))
    ineligible_criteria_copy = fields.List(fields.Nested(CriteriaCopySchema()))
    # This only applies to criteria in an ineligible opportunity, not an almost eligible opportunity.
    strictly_ineligible_criteria_copy = fields.List(fields.Nested(CriteriaCopySchema()))
    sidebar_components = fields.List(fields.Str())
    methodology_url = fields.Str()
    is_alert = fields.Bool()
    priority = fields.Str()
    tab_groups = fields.List(fields.Nested(TabGroupsSchema()), required=False)
    compare_by = fields.List(fields.Nested(SortParamSchema()), required=False)
    notifications = fields.List(fields.Nested(NotificationSchema()))
    zero_grants_tooltip = fields.Str(required=False)
    denied_tab_title = fields.Str(required=False)
    denial_adjective = fields.Str(required=False)
    denial_noun = fields.Str(required=False)
    supports_submitted = fields.Bool()
    supports_ineligible = fields.Bool()
    submitted_tab_title = fields.Str(required=False)
    empty_tab_copy = fields.List(fields.Nested(TabTextSchema))
    tab_preface_copy = fields.List(fields.Nested(TabTextSchema))
    supports_supervisor_review_on_grants = fields.Bool(required=True)
    supports_supervisor_review_on_snooze = fields.Bool(required=True)
    reasons_requiring_approval = fields.List(fields.Str(), required=True)
    supervisor_review_tab_title = fields.Str(required=False)
    grant_approved_tab_title = fields.Str(required=False)
    grant_approved_status_message = fields.Str(required=False)
    snooze_review_status_message = fields.Str(required=False)
    grant_review_status_message = fields.Str(required=False)
    grant_review_dropdown_label = fields.Str(required=False)
    reviewer_feature_variant = fields.Str(required=False)
    subcategory_headings = fields.List(fields.Nested(SubcategoryHeadingSchema))
    subcategory_orderings = fields.List(fields.Nested(TabTextListSchema))
    mark_submitted_options_by_tab = fields.List(fields.Nested(TabTextListSchema))
    enabled_columns = fields.List(fields.Nested(EnabledColumnSchema()), required=True)
    oms_criteria_header = fields.Str(required=False)
    non_oms_criteria_header = fields.Str(required=False)
    non_oms_criteria = fields.List(fields.Nested(KeylessCriteriaCopySchema()))
    highlight_cases_on_homepage = fields.Bool()
    highlighted_case_cta_copy = fields.Str(required=False)
    overdue_opportunity_callout_copy = fields.Str(required=False)
    snooze_companion_opportunity_types = fields.List(fields.Str(required=False))
    case_notes_title = fields.Str(required=False)
    skip_form_preview = fields.Bool()
    mark_submitted_on_form_download = fields.Bool(required=False)

    @validates_schema
    def validate_reasons_requiring_approval(self, data: Dict, **_kwargs: Any) -> None:
        denial_reason_keys = {r["key"] for r in data.get("denial_reasons", [])}
        invalid = set(data["reasons_requiring_approval"]) - denial_reason_keys
        if invalid:
            raise ValidationError(
                f"reasons_requiring_approval contains keys not in denial_reasons: {invalid}"
            )

    @validates_schema
    def validate_enabled_columns(self, data: Dict, **_kwargs: Any) -> None:
        # catches both exact duplicate columnIDs and ones that collide only after normalization
        column_ids = [column["column_id"] for column in data.get("enabled_columns", [])]
        duplicates = {c for c in column_ids if column_ids.count(c) > 1}
        if duplicates:
            raise ValidationError(
                f"Cannot define the same Column ID twice: [{duplicates}]"
            )


class WorkflowsFullConfigSchema(WorkflowsConfigSchema):
    """
    Configuration schema with base opportunity information added
    """

    system_type = fields.Str()
    url_section = fields.Str()
    firestore_collection = fields.Str()
    homepage_position = fields.Int()


class WorkflowsOpportunitiesRequestSchema(CamelOrSnakeCaseSchema):
    """
    The request body accepted by POST requests to the /workflows/<state>/opportunities
    endpoint.
    """

    feature_variants = fields.List(fields.Str(), required=True)


class WorkflowsConfigurationsResponseSchema(CamelCaseSchema):
    """
    The schema returned by the /workflows/<state>/opportunities endpoint
    """

    # TODO(#27835): Make opportunity types top-level instead of nested one deep
    enabled_configs = fields.Dict(
        fields.Str(), fields.Nested(WorkflowsFullConfigSchema())
    )


class WorkflowsOptimizeRouteWaypointSchema(CamelOrSnakeCaseSchema):
    """Schema for a waypoint in the optimize route request."""

    # pseudonymized_id is a pass-through identifier used by the FE to reorder
    # its client list based on the optimized route — the BE includes it in the
    # response so the FE can match by ID without tracking positional indices.
    pseudonymized_id = fields.Str(required=True)
    place_id = fields.Str(required=True)
    formatted_address = fields.Str(required=False, allow_none=True)


class WorkflowsOptimizeRouteSchema(CamelOrSnakeCaseSchema):
    """
    The schema expected by the /workflows/external_request/<state>/optimize_route endpoint.
    Camel-cased keys are expected since the request is coming from the dashboards app.

    origin: The starting address as a string
    destination: Optional ending address as a string. If provided, all waypoints
                 become intermediate stops. If not provided, the last waypoint
                 becomes the destination.
    waypoints: List of waypoints with pseudonymized IDs and place IDs
    """

    origin = fields.Str(required=True)
    destination = fields.Str(required=False, allow_none=True)
    waypoints = fields.List(
        fields.Nested(WorkflowsOptimizeRouteWaypointSchema()), required=True
    )
