# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2025 Recidiviz, Inc.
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
"""Helper methods that return state-specific criteria view builders with similar logic
that can be parameterized.
"""

from typing import List, Optional

from google.cloud import bigquery

from recidiviz.calculator.query.bq_utils import list_to_query_string
from recidiviz.calculator.query.state.dataset_config import SESSIONS_DATASET
from recidiviz.common.constants.states import StateCode
from recidiviz.task_eligibility.reasons_field import ReasonsField
from recidiviz.task_eligibility.single_task_eligibility_spans_view_builder import (
    SingleTaskEligibilitySpansBigQueryViewBuilder,
)
from recidiviz.task_eligibility.task_criteria_big_query_view_builder import (
    StateSpecificTaskCriteriaBigQueryViewBuilder,
)


def state_specific_correctional_level_raw_text_is_not(
    *,
    criteria_name: str,
    criteria_description: str,
    ineligible_raw_text_correctional_level_condition: str,
    compartment_level_1_types: Optional[List[str]] = None,
    state_code: StateCode,
) -> StateSpecificTaskCriteriaBigQueryViewBuilder:
    """
    Create state-specific TES criterion view builder that checks whether a client's
    raw-text correctional level is not (one of) the specified level(s).

    Args:
        criteria_name (str): Name of the criterion.
        criteria_description (str): Description of the criterion.
        ineligible_raw_text_correctional_level_condition (str): Identifies the
            correctional level(s) that should be considered ineligible. Must be TRUE for
            ineligible correctional level(s). For example: "= 'WRB'" or "LIKE 'Z%'".
        compartment_level_1_types (List[str], optional): The `compartment_level_1`
            value(s) for which the specified correctional level(s) will be considered
            disqualifying. Default: None (includes all values, such that anyone with the
            specified raw-text level will be ineligible, regardless of compartment).
        state_code (StateCode): Specifies the state for which data will be
            included.

    Returns:
        StateSpecificTaskCriteriaBigQueryViewBuilder: Criterion view builder.
    """

    where_clause_addition = f"AND correctional_level_raw_text {ineligible_raw_text_correctional_level_condition}"
    if compartment_level_1_types is not None:
        where_clause_addition += f"\n\tAND compartment_level_1 IN ({list_to_query_string(compartment_level_1_types, quoted=True)})"

    _query_template = f"""
    SELECT
        state_code,
        person_id,
        start_date,
        end_date_exclusive AS end_date,
        FALSE AS meets_criteria,
        TO_JSON(STRUCT(
            correctional_level_raw_text AS correctional_level_raw_text
        )) AS reason,
        correctional_level_raw_text,
    FROM `{{project_id}}.{{sessions_dataset}}.compartment_sub_sessions_materialized`
    WHERE state_code = '{state_code.value}'
        {where_clause_addition}
    """

    return StateSpecificTaskCriteriaBigQueryViewBuilder(
        state_code=state_code,
        criteria_name=criteria_name,
        description=criteria_description,
        # Set default to True because we only created spans of *ineligibility* in
        # the query above, and we want to assume that folks are eligible by default
        # otherwise.
        meets_criteria_default=True,
        criteria_spans_query_template=_query_template,
        sessions_dataset=SESSIONS_DATASET,
        reasons_fields=[
            ReasonsField(
                name="correctional_level_raw_text",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="Raw-text correctional level",
            ),
        ],
    )


def not_eligible_for_task_criteria_builder(
    *,
    criteria_name: str,
    description: str,
    tes_builder: SingleTaskEligibilitySpansBigQueryViewBuilder,
    count_almost_eligible_as_eligible: bool,
) -> StateSpecificTaskCriteriaBigQueryViewBuilder:
    """Returns a criteria view builder for spans when someone is not eligible for the
    task in tes_builder, with the task's ineligible criteria in the reasons.

    Args:
        criteria_name: The name of the criterion.
        description: A brief description of the criterion.
        tes_builder: The task eligibility spans view to read eligibility from.
        count_almost_eligible_as_eligible: Whether almost eligible spans also fail
            to meet this criterion.
    """
    meets_criteria = (
        "NOT is_eligible AND NOT is_almost_eligible"
        if count_almost_eligible_as_eligible
        else "NOT is_eligible"
    )
    query_template = f"""
    SELECT
        state_code,
        person_id,
        start_date,
        end_date,
        {meets_criteria} AS meets_criteria,
        TO_JSON(STRUCT((ineligible_criteria) AS ineligible_criteria)) AS reason,
        ineligible_criteria,
    FROM `{tes_builder.table_for_query.format_address_for_query_template()}` tes
    WHERE
        tes.state_code = '{tes_builder.state_code.value}'
"""
    return StateSpecificTaskCriteriaBigQueryViewBuilder(
        state_code=tes_builder.state_code,
        criteria_name=criteria_name,
        criteria_spans_query_template=query_template,
        description=description,
        reasons_fields=[
            ReasonsField(
                name="ineligible_criteria",
                type=bigquery.enums.StandardSqlTypeNames.ARRAY,
                description=f"Criteria not met for {tes_builder.task_name}",
            ),
        ],
    )
