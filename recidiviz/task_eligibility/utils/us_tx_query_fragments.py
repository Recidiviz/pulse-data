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
"""
Helper SQL queries for Texas
"""

from typing import Sequence

from google.cloud import bigquery

from recidiviz.calculator.query.bq_utils import (
    list_to_query_string,
    nonnull_end_date_clause,
    revert_nonnull_end_date_clause,
)
from recidiviz.calculator.query.sessions_query_fragments import (
    create_intersection_spans,
)
from recidiviz.calculator.query.state.views.tasks.contact_type import ContactType
from recidiviz.calculator.query.state.views.tasks.tasks_criteria_utils import (
    truncate_to_calendar_period,
)
from recidiviz.calculator.query.state.views.tasks.tasks_schemas import (
    IS_FULL_PERIOD_COLUMN,
)
from recidiviz.calculator.query.state.views.workflows.firestore.opportunity_record_query_fragments import (
    current_employment_case_notes,
)
from recidiviz.common.constants.state.state_employment_period import (
    StateEmploymentPeriodEmploymentStatus,
)
from recidiviz.common.constants.state.state_supervision_period import (
    StateSupervisionLevel,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.task_eligibility.reasons_field import ReasonsField
from recidiviz.task_eligibility.task_criteria_big_query_view_builder import (
    StateSpecificTaskCriteriaBigQueryViewBuilder,
)
from recidiviz.task_eligibility.utils.general_criteria_builders import (
    get_reason_json_fields_query_template_for_criteria,
)
from recidiviz.utils.string_formatting import fix_indent

# Some US_TX populations are encoded as a supervision_level, not a case_type. Maps those
# levels to the case type TES criteria should treat them as. RRC residents ingest as
# RESIDENTIAL_PROGRAM (since #77278); RESIDENTIAL_REENTRY has no StateSupervisionCaseType
# member, so it stays a string.
RESIDENTIAL_REENTRY_CASE_TYPE = "RESIDENTIAL_REENTRY"
SUPERVISION_LEVEL_TO_CASE_TYPE_OVERRIDE: dict[StateSupervisionLevel, str] = {
    StateSupervisionLevel.RESIDENTIAL_PROGRAM: RESIDENTIAL_REENTRY_CASE_TYPE,
}

_US_TX_SPECIAL_CONDITIONS_EXTRACT = (
    "JSON_EXTRACT_SCALAR(supervision_period_metadata, '$.special_conditions')"
)


def us_tx_has_special_condition_clause(condition_code: str) -> str:
    """Returns a SQL expression over a US_TX state_supervision_period row that is TRUE
    only when condition_code appears as a standalone entry in the period's
    comma-separated special conditions list. Anchoring on the comma delimiters keeps a
    short code from matching a longer code that happens to contain it (e.g. "P" must
    not match "SAFP" or "SISP", and "N" must not match "N1")."""
    return (
        f"COALESCE(REGEXP_CONTAINS({_US_TX_SPECIAL_CONDITIONS_EXTRACT}, "
        f'r"(?:^|,){condition_code}(?:,|$)"), FALSE)'
    )


# Supervision events that can trigger a risk assessment to come due, mapped to their
# tie-breaker priority (lower wins when multiple events fall on the same date for the
# same person). This is the authoritative set of event types: the US_TX_MEETS_RISK_
# ASSESSMENT_EVENT_TRIGGERS criteria builds its priority lookup from this mapping, and
# any event_type in `us_tx_risk_assessment_events` not listed here would be silently
# dropped by that criteria (guarded by a validation).
RISK_ASSESSMENT_EVENT_TYPE_PRIORITIES: dict[str, int] = {
    "assessment_completed": 1,
    "supervision_start_with_prior_assessment": 2,
    "supervision_start_no_prior_assessment": 3,
    "case_type_start": 4,
    "case_type_end_with_prior_assessment": 5,
    "case_type_end_no_prior_assessment": 6,
}

# Substance abuse program IDs that count as treatment programs requiring an
# additional collateral contact for RRC clients (per the contact policy
# encoded in US_TX_NEEDS_SCHEDULED_COLLATERAL_CONTACT). DWI, SACP, and
# Therapeutic Community programs are included; AA/NA/peer support are
# intentionally excluded.
US_TX_SUBSTANCE_ABUSE_PROGRAM_IDS_REQUIRING_COLLATERAL: list[str] = [
    "DWI REPEAT OFFENDER PROGRAM",
    "SUBSTANCE ABUSE - SACP - LEVEL 2 - SUPPORTIVE OUTPATIENT",
    "SUBSTANCE ABUSE - SACP - RESIDENTIAL",
    "SUBSTANCE ABUSE - THERAPEUTIC COMMUNITY - SUPPORTIVE OUTPATIENT",
    "SUBSTANCE ABUSE - THERAPEUTIC COMMUNITY - RESIDENTIAL",
    "SUBSTANCE ABUSE - THERAPEUTIC COMMUNITY - RELAPSE OUTPATIENT",
    "SUBSTANCE ABUSE - THERAPEUTIC COMMUNITY - RELAPSE RESIDENTIAL",
]


def active_collateral_contact_treatment_program_filter() -> str:
    """Returns a SQL boolean predicate that filters
    `us_tx_normalized_state.state_program_assignment` rows to active treatment
    program assignments that count toward the additional collateral-contact
    requirement for RRC clients (per US_TX_NEEDS_SCHEDULED_COLLATERAL_CONTACT).

    Inline this expression in a WHERE clause selecting from
    `state_program_assignment`.
    """
    substance_abuse_ids_sql = list_to_query_string(
        US_TX_SUBSTANCE_ABUSE_PROGRAM_IDS_REQUIRING_COLLATERAL, quoted=True
    )
    return f"""participation_status_raw_text = 'ACTIVE'
        AND (
            JSON_EXTRACT_SCALAR(referral_metadata, '$.program_type') IN ('SPECIAL NEEDS', 'SEX OFFENDER')
            OR program_id IN ({substance_abuse_ids_sql})
        )"""


def alternative_contact_cadence_reason(
    is_every_other_month_column: str = "ca.is_every_other_month",
) -> str:
    """Returns a SQL CASE expression that builds an alternative_contact_cadence_reason
    string based on the is_every_other_month column (ODD/EVEN).

    Expects the column named by `is_every_other_month_column`, plus
    `cadence.quantity` and `cadence.frequency_date_part`, to be available in the
    query context.
    """
    return f"""
    CASE
        WHEN {is_every_other_month_column} = 'ODD'
            THEN CONCAT(cadence.quantity, ' EVERY ODD ', cadence.frequency_date_part)
        WHEN {is_every_other_month_column} = 'EVEN'
            THEN CONCAT(cadence.quantity, ' EVERY EVEN ', cadence.frequency_date_part)
        ELSE NULL
    END AS alternative_contact_cadence_reason"""


def contact_compliance_builder_critical_understaffing_monthly_virtual_override(
    description: str,
    base_criteria: StateSpecificTaskCriteriaBigQueryViewBuilder,
    contact_type: ContactType,
) -> StateSpecificTaskCriteriaBigQueryViewBuilder:
    """
    Returns a state-specific criteria view builder indicating the spans of time when
    a person has on supervision has not met the contact compliance cadence for a given
    contact type, applying an override for alternating monthly virtual contacts
    based on critical understaffing policy, which schedules virtual contacts
    based on the month and the last name of the client.

    Args:
        description (str): The description of the criteria
        base_criteria (StateSpecificTaskCriteriaBigQueryViewBuilder): The criteria that represents the standard policy on which to apply overrides
        contact_type (ContactType): The type of contact
    """

    standard_policy_criteria_name = base_criteria.view_id

    criteria_query = f"""
WITH has_monthly_home_contact_requirement AS (
    SELECT * FROM `{{project_id}}.tasks_views.us_tx_contact_cadence_spans_materialized`
    WHERE frequency = 1
        AND frequency_date_part = 'MONTH'
        AND contact_type = "{contact_type.value}"
)
,
-- Generate a monthly date array spanning all of the time over which a person may
-- have had monthly contact requirements.
date_range AS (
    SELECT
        person_id,
        state_code,
        DATE_TRUNC(MIN(start_date), MONTH) AS min_date,
        {revert_nonnull_end_date_clause(f"MAX({nonnull_end_date_clause('end_date')})")} AS max_date,
    FROM
        has_monthly_home_contact_requirement
    GROUP BY 1, 2
)
,
-- Create monthly spans for each person_id, and assign an override contact type based on
-- the first letter of the last name and the month of the contact.
special_monthly_contact_cadence AS (
    SELECT
        date_range.person_id,
        date_range.state_code,
        contact_month_start_date,
        DATE_ADD(contact_month_start_date, INTERVAL 1 MONTH) AS contact_month_end_date,
        CASE
            WHEN
            -- If the first letter of the last name is A-M and it's an "even" month, 
            -- or the first letter of the last name is N-Z and it's an "odd" month,
            -- then the contact should be a virtual contact. Otherwise, the contact
            -- is a standard home contact and there is no override.
                (
                    LEFT(JSON_EXTRACT_SCALAR(person.full_name, "$.surname"), 1) < "N"
                    AND MOD(EXTRACT(MONTH FROM contact_month_start_date), 2) = 0
                )
                OR (
                    LEFT(JSON_EXTRACT_SCALAR(person.full_name, "$.surname"), 1) >= "N"
                    AND MOD(EXTRACT(MONTH FROM contact_month_start_date), 2) = 1
                )
            THEN "{contact_type.value} (VIRTUAL)"
            ELSE NULL
        END AS override_contact_type,
    FROM
        date_range,
        UNNEST(GENERATE_DATE_ARRAY(
            min_date,
            IFNULL(max_date, CURRENT_DATE('US/Eastern')),
            INTERVAL 1 MONTH
        )) AS contact_month_start_date
    INNER JOIN
        `{{project_id}}.normalized_state.state_person` person
    USING (person_id)
)
,
needs_contact AS (
    SELECT
        *
    FROM
        `{{project_id}}.task_eligibility_criteria_us_tx.{standard_policy_criteria_name}_materialized`
    WHERE
        JSON_EXTRACT_SCALAR(reason_v2, "$.contact_cadence") = "1 EVERY MONTH"
)
,
-- Intersect the compliant month ranges with the original monthly contact
-- cadence spans to get the final spans of time where a client is due for
-- a monthly contact under the critical understaffing policy,
-- along with the value of the override contact type.
intersection_spans AS (
    {create_intersection_spans(
        table_1_name="needs_contact",
        table_2_name="special_monthly_contact_cadence",
        index_columns=["state_code", "person_id"],
        table_1_columns=["meets_criteria", "reason_v2"],
        table_2_columns=["override_contact_type"],
        table_1_start_date_field_name="start_date",
        table_1_end_date_field_name="end_date",
        table_2_start_date_field_name="contact_month_start_date",
        table_2_end_date_field_name="contact_month_end_date"
    )}
)
,
-- Further intersect these spans with critical understaffing spans, so that we only apply
-- the override contact type to spans that are in the critical understaffing location.
critical_understaffing_spans AS (
    SELECT
        person_id,
        state_code,
        start_date,
        end_date,
        meets_criteria AS officer_in_critically_understaffed_location,
    FROM
        `{{project_id}}.task_eligibility_criteria_us_tx.supervision_officer_in_critically_understaffed_location_materialized`
    WHERE
        state_code = "US_TX"
)
,
-- If a client has monthly contact requirement but not in critically understaffed policy, 
-- they'd be covered by a different criteria, so we can ignore them here by just taking
-- spans of time when someone is both critically understaffed and requiring monthly
-- home contact.
intersection_spans_with_critical_understaffing AS (
    {create_intersection_spans(
        table_1_name="intersection_spans",
        table_2_name="critical_understaffing_spans",
        index_columns=["state_code", "person_id"],
        table_1_columns=["meets_criteria", "reason_v2", "override_contact_type"],
        table_2_columns=["officer_in_critically_understaffed_location"],
        table_1_start_date_field_name="start_date",
        table_1_end_date_field_name="end_date_exclusive",
        table_2_start_date_field_name="start_date",
        table_2_end_date_field_name="end_date"
    )}
)
SELECT
    person_id,
    state_code,
    start_date,
    end_date_exclusive AS end_date,
    -- meets_criteria still reflects the standard home contacts policy.
    meets_criteria,
    TO_JSON(STRUCT(
{fix_indent(
            get_reason_json_fields_query_template_for_criteria(base_criteria),
            indent_level = 8
        )},
        override_contact_type,
        officer_in_critically_understaffed_location
    )) AS reason,
{fix_indent(
        get_reason_json_fields_query_template_for_criteria(base_criteria),
        indent_level = 4
    )},
    override_contact_type,
    officer_in_critically_understaffed_location,
FROM intersection_spans_with_critical_understaffing
"""
    # Derive this criteria's name from the base (standard-policy) criteria rather than
    # from the contact_type value, so normalizing contact_type values doesn't rename the
    # criteria (and so two bases sharing a contact_type can't collide on the same name).
    criteria_name = f"US_TX_{standard_policy_criteria_name.upper()}".replace(
        "_STANDARD_POLICY", "_MONTHLY_CRITICAL_UNDERSTAFFING"
    )
    return StateSpecificTaskCriteriaBigQueryViewBuilder(
        criteria_name=criteria_name,
        description=description,
        state_code=StateCode.US_TX,
        criteria_spans_query_template=criteria_query,
        contact_types=[contact_type],
        reasons_fields=[
            ReasonsField(
                name="last_contact_date",
                type=bigquery.enums.StandardSqlTypeNames.DATE,
                description="Date of the last contact.",
            ),
            ReasonsField(
                name="contact_due_date",
                type=bigquery.enums.StandardSqlTypeNames.DATE,
                description="Due date of the contact.",
            ),
            ReasonsField(
                name=IS_FULL_PERIOD_COLUMN,
                type=bigquery.enums.StandardSqlTypeNames.BOOL,
                description="Whether the contact cadence period retains at least "
                "the configured fraction of its full natural length. False marks "
                "a partial stub truncated by a supervision boundary.",
            ),
            ReasonsField(
                name="type_of_contact",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="Type of contact due.",
            ),
            ReasonsField(
                name="contact_count",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="Number of contacts done within the overall period.",
            ),
            ReasonsField(
                name="period_type",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="Type of period.",
            ),
            ReasonsField(
                name="contact_cadence",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="Contact cadence.",
            ),
            ReasonsField(
                name="scheduled_contact_dates",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="String list dates of scheduled contacts between start date and contact due date",
            ),
            ReasonsField(
                name="override_contact_type",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="Override contact type based on special policy.",
            ),
            ReasonsField(
                name="officer_in_critically_understaffed_location",
                type=bigquery.enums.StandardSqlTypeNames.BOOL,
                description="Boolean indicating whether client is assigned to an officer in a critically understaffed location",
            ),
        ],
    )


# Values of the `type_agnostic_criteria` routing column in the type-agnostic contact
# standards CSV. Each labels the criterion a standard is evaluated by; concurrent
# obligations for the same (supervision_level, case_type) must use different buckets.
TYPE_AGNOSTIC_CRITERIA_STANDARD_POLICY = "STANDARD_POLICY"
TYPE_AGNOSTIC_CRITERIA_STANDARD_POLICY_SECONDARY = "STANDARD_POLICY_SECONDARY"
TYPE_AGNOSTIC_CRITERIA_SCHEDULED_OFFICE_OR_VIRTUAL_OFFICE = (
    "SCHEDULED_OFFICE_OR_VIRTUAL_OFFICE"
)


def contact_compliance_builder_type_agnostic(
    criteria_name: str,
    description: str,
    where_clause: str,
    contact_types: Sequence[ContactType],
    use_alternative_contact_cadence_reason: bool = False,
) -> StateSpecificTaskCriteriaBigQueryViewBuilder:
    """Returns a state-specific criteria view builder indicating the spans of time when
    a person has on supervision has not met the contact compliance cadence for a given
    contact type.

    Args:
        criteria_name (str): The name of the criteria
        description (str): The description of the criteria
        where_clause (str): What type-agnostic contacts to filter down to
        contact_types (list[ContactType]): The contact types that satisfy / close out
            this criterion (the union of accepted types this criterion can be met by).
        use_alternative_contact_cadence_reason (bool): If True, COALESCE the
            pre-computed `alternative_contact_cadence_reason` from the type-agnostic
            cadence spans view into the `contact_cadence` string (e.g. surfaces
            "1 EVERY EVEN MONTH" for MINIMUM/SMI office contacts).
    """

    _QUERY_TEMPLATE = f"""
    WITH
    -- Create list of contact types and amounts required, this is only used to add to the 
    -- reasons JSON column at the end so we are able to surface how many contacts are 
    -- required at the start of each contact period.

    -- Creates table of all contacts and adds scheduled/unscheduled prefix
    contact_info AS (
        SELECT
            person_id,
            contact_external_id,
            contact_date,
            contact_type,
        FROM
            `{{project_id}}.tasks_views.us_tx_contact_events_preprocessed_materialized` 
        WHERE
            status = "COMPLETED"
    ),
    -- Looks back to connect contacts to a given contact period they were completed in
    lookback_cte AS
    (
     SELECT
            p.person_id,
            p.case_type,
            p.frequency,
            p.frequency_date_part,
            p.contact_types_accepted,
            p.supervision_level,
            ci.contact_date,
            CAST(contact_period_start AS DATE) AS contact_period_start,
            CAST(p.contact_period_end AS DATE) AS contact_period_end,
            DATE_ADD(CAST(p.contact_period_end AS DATE), INTERVAL 1 DAY) as contact_period_end_exclusive,
            ci.contact_type,
            p.{IS_FULL_PERIOD_COLUMN},
            {"p.alternative_contact_cadence_reason," if use_alternative_contact_cadence_reason else ""}
        FROM `{{project_id}}.tasks_views.us_tx_contact_cadence_spans_type_agnostic_materialized` p
        LEFT JOIN contact_info ci
            ON p.person_id = ci.person_id
            AND ci.contact_type IN UNNEST(SPLIT(p.contact_types_accepted, ','))
            AND ci.contact_date >= {truncate_to_calendar_period("p.contact_period_start", "p.frequency_date_part")}
            AND ci.contact_date < DATE_ADD(CAST(p.contact_period_end AS DATE), INTERVAL 1 DAY)
    {where_clause}
    ),
    -- Union all critical dates (start date, end date, contact dates)
    critical_dates as (
       SELECT
            person_id,
            contact_types_accepted,
            contact_period_start,
            contact_period_end_exclusive,
            contact_period_start as critical_date,
            case_type,
            supervision_level,
            frequency,
            frequency_date_part,
            {IS_FULL_PERIOD_COLUMN},
            {"alternative_contact_cadence_reason," if use_alternative_contact_cadence_reason else ""}
        FROM lookback_cte
        UNION DISTINCT
        SELECT
            person_id,
            contact_types_accepted,
            contact_period_start,
            contact_period_end_exclusive,
            contact_period_end_exclusive as critical_date,
            case_type,
            supervision_level,
            frequency,
            frequency_date_part,
            {IS_FULL_PERIOD_COLUMN},
            {"alternative_contact_cadence_reason," if use_alternative_contact_cadence_reason else ""}
        FROM lookback_cte
        UNION DISTINCT
        SELECT
            person_id,
            contact_types_accepted,
            contact_period_start,
            contact_period_end_exclusive,
            contact_date as critical_date,
            case_type,
            supervision_level,
            frequency,
            frequency_date_part,
            {IS_FULL_PERIOD_COLUMN},
            {"alternative_contact_cadence_reason," if use_alternative_contact_cadence_reason else ""}
        FROM lookback_cte
        WHERE contact_date IS NOT NULL
            -- Restrict critical dates to the contact period range so that contacts
            -- from the calendar-month lookback don't create sub-period boundaries
            -- outside the period, which would cause overlapping output spans when
            -- a cadence change splits a month into two contact periods.
            AND contact_date BETWEEN contact_period_start AND contact_period_end_exclusive
    ), 
    -- Creates smaller periods divided by contact dates.
    divided_periods AS (
        SELECT
            contact_period_start,
            contact_period_end_exclusive,
            person_id,
            contact_types_accepted,
            critical_date as period_start,
            -- Tiebreak on attributes so duplicate critical_dates order deterministically.
            LEAD (critical_date) OVER(
                PARTITION BY contact_period_start, person_id
                ORDER BY
                    critical_date,
                    contact_types_accepted,
                    case_type,
                    supervision_level,
                    frequency,
                    frequency_date_part
            ) AS period_end,
            case_type,
            supervision_level,
            frequency,
            frequency_date_part,
            {IS_FULL_PERIOD_COLUMN},
            {"alternative_contact_cadence_reason," if use_alternative_contact_cadence_reason else ""}
        FROM critical_dates
    ),
    -- Divided periods with the associated contacts connected
    divided_periods_with_contacts as (
        SELECT DISTINCT
            p.person_id,
            period_start,
            period_end,
            contact_period_start,
            ci.contact_type,
            contact_period_end_exclusive,
            case_type,
            supervision_level,
            contact_types_accepted,
            frequency,
            frequency_date_part,
            p.{IS_FULL_PERIOD_COLUMN},
            {"p.alternative_contact_cadence_reason," if use_alternative_contact_cadence_reason else ""}
        FROM divided_periods p
        LEFT JOIN contact_info ci
            ON p.person_id = ci.person_id
            AND ci.contact_date >= {truncate_to_calendar_period("p.contact_period_start", "p.frequency_date_part")}
            AND ci.contact_date < p.period_end
            AND ci.contact_type IN UNNEST(SPLIT(p.contact_types_accepted, ','))
        -- Filter out zero-day spans that occur when contact dates coincide with period boundaries
        WHERE period_end IS NOT NULL AND period_start < {nonnull_end_date_clause('period_end')}
    ),
    -- CTE that counts the contacts by type up to a certain date
    contact_count AS (
        SELECT
            *,
            SUM (case when contact_type = "{ContactType.HOME_VISIT.value}" THEN 1 ELSE 0 END) OVER (PARTITION BY person_id, contact_period_start ORDER BY period_start asc) as scheduled_home_count,
            SUM (case when contact_type = "{ContactType.OFFICE_VISIT.value}" THEN 1 ELSE 0 END) OVER (PARTITION BY person_id, contact_period_start ORDER BY period_start asc) as scheduled_office_count,
            SUM (case when contact_type = "{ContactType.SCHEDULED_FIELD_CONTACT.value}" THEN 1 ELSE 0 END) OVER (PARTITION BY person_id, contact_period_start ORDER BY period_start asc) as scheduled_field_count,
            SUM (case when contact_type = "{ContactType.UNSCHEDULED_HOME_VISIT.value}" THEN 1 ELSE 0 END) OVER (PARTITION BY person_id, contact_period_start ORDER BY period_start asc) as unscheduled_home_count,
            SUM (case when contact_type = "{ContactType.SCHEDULED_VIRTUAL_OFFICE_VISIT.value}" THEN 1 ELSE 0 END) OVER (PARTITION BY person_id, contact_period_start ORDER BY period_start asc) as scheduled_virtual_office_count,
            SUM (case when contact_type = "{ContactType.UNSCHEDULED_FIELD_CONTACT.value}" THEN 1 ELSE 0 END) OVER (PARTITION BY person_id, contact_period_start ORDER BY period_start asc) as unscheduled_field_count,
        FROM divided_periods_with_contacts
    ),
    types_and_amounts_due_cte AS (
      SELECT
            * EXCEPT(frequency, frequency_date_part),
            TO_JSON(STRUCT(
              IF(CAST(SCHEDULED_HOME_REQ AS INT64) != 0, SCHEDULED_HOME_REQ, NULL) AS scheduled_home_due,
              IF(CAST(SCHEDULED_FIELD_REQ AS INT64) != 0, SCHEDULED_FIELD_REQ, NULL) AS scheduled_field_due,
              IF(CAST(UNSCHEDULED_FIELD_REQ AS INT64) != 0, UNSCHEDULED_FIELD_REQ, NULL) AS unscheduled_field_due,
              IF(CAST(UNSCHEDULED_HOME_REQ AS INT64) != 0, UNSCHEDULED_HOME_REQ, NULL) AS unscheduled_home_due,
              IF(CAST(SCHEDULED_VIRTUAL_OFFICE_REQ AS INT64) != 0, SCHEDULED_VIRTUAL_OFFICE_REQ, NULL) AS scheduled_virtual_office_due,
              IF(CAST(SCHEDULED_OFFICE_REQ AS INT64) != 0, SCHEDULED_OFFICE_REQ, NULL) AS scheduled_office_due
            )) AS types_and_amounts_due
        FROM `{{project_id}}.static_reference_data_views.us_tx_contact_standards_type_agnostic_materialized`
    ),
    -- Check for compliance based on contact standards for that given supervision level and case type
    compliance_check AS (
        SELECT 
            "US_TX" AS state_code,
            person_id,
            period_start as start_date,
            period_end as end_date,
            contact_period_start,
            DATE_SUB(contact_period_end_exclusive, INTERVAL 1 DAY) as contact_due_date,
            {IS_FULL_PERIOD_COLUMN},
            cc.supervision_level,
            cc.case_type,
            CASE
                WHEN CAST(SCHEDULED_HOME_REQ AS INT64) <= scheduled_home_count AND CAST(SCHEDULED_HOME_REQ AS INT64) != 0
                    THEN FALSE
                WHEN CAST(SCHEDULED_FIELD_REQ AS INT64) <= scheduled_field_count AND CAST(SCHEDULED_FIELD_REQ AS INT64) != 0
                    THEN FALSE
                WHEN CAST(UNSCHEDULED_FIELD_REQ AS INT64) <= unscheduled_field_count AND CAST(UNSCHEDULED_FIELD_REQ AS INT64) != 0 
                    THEN FALSE
                WHEN CAST(UNSCHEDULED_HOME_REQ AS INT64) <= unscheduled_home_count AND CAST(UNSCHEDULED_HOME_REQ AS INT64) != 0
                    THEN FALSE
                WHEN CAST(SCHEDULED_VIRTUAL_OFFICE_REQ AS INT64) <= scheduled_virtual_office_count AND CAST(SCHEDULED_VIRTUAL_OFFICE_REQ AS INT64) != 0 
                    THEN FALSE
                WHEN CAST(SCHEDULED_OFFICE_REQ AS INT64) <= scheduled_office_count AND CAST(SCHEDULED_OFFICE_REQ AS INT64) != 0  
                    THEN FALSE
                ELSE TRUE
            END AS meets_criteria,
            TO_JSON(STRUCT(
                scheduled_home_count AS scheduled_home_done,
                scheduled_field_count AS scheduled_field_done,
                unscheduled_field_count AS unscheduled_field_done,
                unscheduled_home_count AS unscheduled_home_done,
                scheduled_virtual_office_count AS scheduled_virtual_office_done,
                scheduled_office_count AS scheduled_office_done
            )) AS types_and_amounts_done,
            types_and_amounts_due,
            cc.contact_types_accepted,
            CASE 
                WHEN period_start = contact_period_start
                    THEN "START"
                WHEN period_end =  contact_period_end_exclusive
                    THEN "END"
                ELSE
                 "CONTACT"
            END AS period_type,
            {"COALESCE(alternative_contact_cadence_reason, " if use_alternative_contact_cadence_reason else ""}CASE
                WHEN frequency = 1 AND frequency_date_part = "MONTH"
                    THEN "1 EVERY MONTH"
                WHEN frequency = 1 AND frequency_date_part = "WEEK"
                    THEN "1 EVERY WEEK"
                WHEN frequency = 1 AND frequency_date_part = "DAY"
                    THEN "1 EVERY DAY"
                ELSE
                    CONCAT("1 EVERY ", frequency, " ", frequency_date_part, "S")
            END{")" if use_alternative_contact_cadence_reason else ""} AS contact_cadence
        FROM contact_count cc
        LEFT JOIN types_and_amounts_due_cte td
            ON cc.supervision_level = td.supervision_level
            AND cc.contact_types_accepted = td.contact_types_accepted
            -- The type-agnostic standards table leaves case_type blank for standards
            -- that apply regardless of case type (e.g. RESIDENTIAL_PROGRAM), so treat a
            -- blank standards case_type as a wildcard that matches the client's actual
            -- case_type. This mirrors the join in us_tx_contact_cadence_spans_type_agnostic;
            -- without it the requirement columns come back NULL and the contact never clears.
            AND (cc.case_type = td.case_type OR COALESCE(td.case_type, '') = '')

    ),
    -- Finalize periods
    finalized_periods AS (
        SELECT
            cc.person_id,
            state_code,
            start_date,
            end_date,
            meets_criteria,
            contact_due_date,
            {IS_FULL_PERIOD_COLUMN},
            types_and_amounts_done,
            types_and_amounts_due,
            RTRIM(contact_types_accepted,",") as contact_types_accepted,
            period_type,
            ci.contact_date AS last_contact_date,
            contact_cadence,
            supervision_level,
            case_type
        FROM compliance_check cc
        LEFT JOIN contact_info ci
          ON cc.person_id = ci.person_id
            AND ci.contact_type IN UNNEST(SPLIT(contact_types_accepted, ','))
            AND ci.contact_date <= start_date
        -- Keep most recent contact; tiebreak so the surviving row is deterministic.
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY person_id, contact_types_accepted, start_date
            ORDER BY contact_date DESC, end_date, contact_due_date, meets_criteria
        ) = 1
    ),
    join_scheduled_contacts AS (
        SELECT 
            periods.person_id,
            periods.start_date, 
            ARRAY_TO_STRING(
                ARRAY_AGG(
                    CAST(scheduled_contacts.scheduled_contact_date AS STRING)
                    IGNORE NULLS 
                    ORDER BY scheduled_contacts.scheduled_contact_date ASC
                ), ', '
            ) as scheduled_contact_dates,
            TO_JSON_STRING(ARRAY_AGG(
            STRUCT(
                scheduled_contacts.scheduled_contact_date,
                scheduled_contacts.contact_type
            )
            IGNORE NULLS
            -- Tiebreak on contact_type so same-date contacts order deterministically.
            ORDER BY scheduled_contacts.scheduled_contact_date ASC, scheduled_contacts.contact_type ASC
            )) AS scheduled_contacts_info
        FROM finalized_periods as periods
        LEFT JOIN `{{project_id}}.tasks_views.us_tx_scheduled_contacts_preprocessed_materialized` as scheduled_contacts
            ON scheduled_contacts.person_id = periods.person_id
            AND scheduled_contacts.scheduled_contact_date BETWEEN periods.start_date and periods.contact_due_date
            AND scheduled_contacts.contact_type IN UNNEST(SPLIT(periods.contact_types_accepted, ','))
        WHERE scheduled_contacts.status = 'SCHEDULED'
        GROUP BY
            periods.person_id,
            periods.start_date
    )
    SELECT 
      *,
      TO_JSON(STRUCT(
        last_contact_date,
        contact_due_date,
        {IS_FULL_PERIOD_COLUMN},
        types_and_amounts_due,
        types_and_amounts_done,
        period_type,
        contact_cadence,
        contact_types_accepted,
        supervision_level,
        case_type,
        scheduled_contact_dates,
        scheduled_contacts_info
      )) AS reason,
    FROM finalized_periods
    LEFT JOIN join_scheduled_contacts
      USING (person_id, start_date)
    """

    return StateSpecificTaskCriteriaBigQueryViewBuilder(
        criteria_name=criteria_name,
        description=description,
        criteria_spans_query_template=_QUERY_TEMPLATE,
        state_code=StateCode.US_TX,
        contact_types=contact_types,
        reasons_fields=[
            ReasonsField(
                name="last_contact_date",
                type=bigquery.enums.StandardSqlTypeNames.DATE,
                description="Date of the last contact.",
            ),
            ReasonsField(
                name="contact_due_date",
                type=bigquery.enums.StandardSqlTypeNames.DATE,
                description="Due date of the contact.",
            ),
            ReasonsField(
                name=IS_FULL_PERIOD_COLUMN,
                type=bigquery.enums.StandardSqlTypeNames.BOOL,
                description="Whether the contact cadence period retains at least "
                "the configured fraction of its full natural length. False marks "
                "a partial stub truncated by a supervision boundary.",
            ),
            ReasonsField(
                name="types_and_amounts_due",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="The type and amount due.",
            ),
            ReasonsField(
                name="types_and_amounts_done",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="The type and amount due.",
            ),
            ReasonsField(
                name="period_type",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="The type of period.",
            ),
            ReasonsField(
                name="contact_types_accepted",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="Types of contacts that satisfy this criteria",
            ),
            ReasonsField(
                name="supervision_level",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="The supervision level that determines these contact standards",
            ),
            ReasonsField(
                name="case_type",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="The case type that determines these contact standards",
            ),
            ReasonsField(
                name="contact_cadence",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="Contact cadence requirement.",
            ),
            ReasonsField(
                name="scheduled_contact_dates",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="String list dates of scheduled contacts between start date and contact due date",
            ),
            ReasonsField(
                name="scheduled_contacts_info",
                type=bigquery.enums.StandardSqlTypeNames.STRING,
                description="JSON string that shows the contact type is for each scheduled contact date",
            ),
        ],
    )


def us_tx_contact_type_case_sql(*, metadata_column: str) -> str:
    """Returns the CASE expression that maps US_TX raw contact methods/reasons to the
    tracked `ContactType` values, emitting NULL (so the row is dropped downstream) for
    any method with no tracked type. Shared by the completed-contacts and
    scheduled-contacts preprocessed views, which differ only in the JSON metadata
    column that carries the virtual-office flag.

    Args:
        metadata_column: Name of the JSON metadata column holding `$.VIRTUAL_FLAG`
            (`supervision_contact_metadata` for completed contacts,
            `scheduled_supervision_contact_metadata` for scheduled contacts).
    """
    return f"""-- Map only the contact methods that correspond to a tracked ContactType.
-- Any other method (e.g. TELEPHONIC, ELECTRONIC, SURVEILLANCE, WRITTEN,
-- unscheduled OFFICE/EMPLOYMENT) is not a Tasks-product contact type and
-- maps to NULL; those rows are dropped in the final SELECT.
CASE
    WHEN contact_reason_raw_text LIKE "%UNSCHEDULED%" AND contact_method_raw_text = "HOME"
        THEN "{ContactType.UNSCHEDULED_HOME_VISIT.value}"
    WHEN contact_reason_raw_text LIKE "%UNSCHEDULED%" AND contact_method_raw_text = "FIELD"
        THEN "{ContactType.UNSCHEDULED_FIELD_CONTACT.value}"
    WHEN contact_reason_raw_text LIKE "%UNSCHEDULED%"
        THEN NULL
    WHEN JSON_VALUE({metadata_column}, '$.VIRTUAL_FLAG') = "1"
        AND contact_method_raw_text = 'OFFICE'
        THEN "{ContactType.SCHEDULED_VIRTUAL_OFFICE_VISIT.value}"
    WHEN contact_method_raw_text = "EMPLOYMENT"
        THEN "{ContactType.SCHEDULED_FIELD_CONTACT.value}"
    WHEN contact_method_raw_text = "HOME"
        THEN "{ContactType.HOME_VISIT.value}"
    WHEN contact_method_raw_text = "OFFICE"
        -- The VIRTUAL_FLAG branch above still emits SCHEDULED_VIRTUAL_OFFICE;
        -- only the non-virtual office type maps here.
        THEN "{ContactType.OFFICE_VISIT.value}"
    WHEN contact_method_raw_text = "FIELD"
        THEN "{ContactType.SCHEDULED_FIELD_CONTACT.value}"
    ELSE NULL
END AS contact_type,"""


def _us_tx_no_records_fallback_select(
    *, criteria: str, fallback_population_cte: str
) -> str:
    """Returns a SQL SELECT ... FROM producing a "No records found" fallback row,
    with a NULL event_date, for every person in fallback_population_cte.

    Caller is responsible for appending the LEFT JOIN/WHERE that excludes clients
    with real data for that case notes section, to complete the UNION ALL block.

    Args:
        criteria: Value to populate the criteria column with, identifying which
            case notes section this fallback row belongs to (e.g. "Current Fees").
        fallback_population_cte: Name of a CTE that covers eligible clients for an
            opportunity, or all clients with a task eligibility span, depending on
            the caller. Only people in this population who lack records for the
            section get the "No records found" fallback row. Should be the same
            CTE name passed as filtered_tes_cte to array_agg_case_notes_by_person_id
            for this view.
    """
    return f"""SELECT
        fallback_clients.person_id,
        "{criteria}"                                                    AS criteria,
        "No records found"                                              AS note_title,
        "If this is inconsistent with OIMS, please let us know via feedback@recidiviz.org or the browser's chat feature."                          AS note_body,
        CAST(NULL AS DATE)                                              AS event_date,
    FROM (SELECT DISTINCT person_id FROM {fallback_population_cte}) fallback_clients"""


_US_TX_CURRENT_FEES_CRITERIA = "Current Fees"

# Clients whose current supervising officer is in the second ERS/ARS fines/fees
# pilot. Only these clients get fines/fees case notes.
# TODO(TX-1260): Drop this constant and its join when the pilot ends.
_US_TX_FEES_PILOT_CLIENTS_QUERY = """
SELECT DISTINCT reporting_chain.person_id
FROM `{project_id}.analyst_data.us_tx_supervision_staff_reporting_chain_materialized` reporting_chain
INNER JOIN `{project_id}.static_reference_tables.us_tx_ers_ars_fines_fees_pilot_users_v2` pilot_officers
    USING (staff_id)
"""


def us_tx_fines_fees_balances_case_notes(*, fallback_population_cte: str) -> str:
    """Returns a SQL fragment selecting active fines/fees balances as case notes,
    for clients of officers in the fines/fees pilot only.

    Produces one row per active fee type with a non-zero assessed amount. A person
    whose fee records all show $0 assessed gets a single "No balance due" row
    instead, and a person in fallback_population_cte with no fee records at all
    gets a "No records found" row. Clients whose current officer is not in
    static_reference_tables.us_tx_ers_ars_fines_fees_pilot_users_v2 get no rows.
    Columns: person_id, criteria ("Current Fees"), note_title (fee type), note_body (assessed amount and remaining balance), event_date (always NULL).

    The fee data has no date for when a balance last changed, so every row leaves
    event_date NULL. The Workflows sidebar shows a NULL date as "Unknown" unless the
    opportunity sets hideUnknownCaseNoteDates in recidiviz-dashboards.

    Args:
        fallback_population_cte: Name of a CTE that covers eligible clients for an
            opportunity, or all clients with a task eligibility span, depending on
            the caller. Only people in this population who have no fee records get
            the "No records found" fallback row. Should be the same CTE name passed
            as filtered_tes_cte to array_agg_case_notes_by_person_id for this view.
    """
    fines_fees_case_notes_query = f"""
    SELECT
        person_id,
        "{_US_TX_CURRENT_FEES_CRITERIA}"                                AS criteria,
        -- Ex: 'CRIME VICTIM FUND' --> 'Crime victim fund'
        INITCAP(fee_type)                                               AS note_title,
        -- Ex: 'Amount assessed: $600.00 | Balance remaining: $20.00'
        CONCAT(
            "Amount assessed: ", FORMAT("$%.2f", assessed_amount),
            " | Balance remaining: ", FORMAT("$%.2f", unpaid_balance)
        )                                                               AS note_body,
        CAST(NULL AS DATE)                                              AS event_date,
    FROM `{{project_id}}.analyst_data.us_tx_fines_fees_sessions_preprocessed` fees
    WHERE state_code = "US_TX"
        AND CURRENT_DATE('US/Eastern') BETWEEN start_date AND {nonnull_end_date_clause('end_date')}
        AND assessed_amount != 0

    -- A TX client whose fee records all show $0 assessed gets one note saying so,
    -- rather than "No records found", which is reserved for clients with no fee records.
    UNION ALL

    SELECT
        person_id,
        "{_US_TX_CURRENT_FEES_CRITERIA}"                                AS criteria,
        "No balance due"                                                AS note_title,
        "$0.00 owed across all fees"                                    AS note_body,
        CAST(NULL AS DATE)                                              AS event_date,
    FROM `{{project_id}}.analyst_data.us_tx_fines_fees_sessions_preprocessed` fees
    WHERE state_code = "US_TX"
        AND CURRENT_DATE('US/Eastern') BETWEEN start_date AND {nonnull_end_date_clause('end_date')}
    GROUP BY person_id
    HAVING LOGICAL_AND(assessed_amount = 0)

    -- If a TX client does not have fee balances data, then we implement the no-records fallback JSON.
    UNION ALL

    {_us_tx_no_records_fallback_select(
        criteria=_US_TX_CURRENT_FEES_CRITERIA, fallback_population_cte=fallback_population_cte
    )}
    LEFT JOIN (
        SELECT DISTINCT person_id
        FROM `{{project_id}}.analyst_data.us_tx_fines_fees_sessions_preprocessed`
        WHERE state_code = "US_TX"
            AND CURRENT_DATE('US/Eastern') BETWEEN start_date AND {nonnull_end_date_clause('end_date')}
    ) has_fees USING (person_id)
    WHERE has_fees.person_id IS NULL"""

    return f"""
    SELECT person_id, criteria, note_title, note_body, event_date
    FROM (
{fix_indent(fines_fees_case_notes_query, indent_level=8)}
    ) fines_fees_case_notes
    INNER JOIN (
{fix_indent(_US_TX_FEES_PILOT_CLIENTS_QUERY, indent_level=8)}
    ) pilot_clients
        USING (person_id)"""


# Acronyms in US_TX employer names that INITCAP would otherwise turn into ordinary
# words (e.g. "Tdcj" -> "TDCJ", "Acme Llc" -> "Acme LLC").
_US_TX_CASE_NOTE_ACRONYMS = ["DWI", "LLC", "LMHA", "PD", "SACP", "TDCJ"]


def _us_tx_initcap_keeping_acronyms_sql(column: str) -> str:
    """Returns a SQL expression applying INITCAP to column while keeping the words in
    _US_TX_CASE_NOTE_ACRONYMS uppercase, e.g. "TDCJ - PAROLE DIVISION" becomes
    "TDCJ - Parole Division".
    """
    expression = f"INITCAP({column})"
    for acronym in _US_TX_CASE_NOTE_ACRONYMS:
        expression = f"REGEXP_REPLACE({expression}, r'\\b{acronym.capitalize()}\\b', '{acronym}')"
    return expression


def _us_tx_employment_note_body_sql() -> str:
    """Returns a SQL expression over state_employment_period columns giving the body
    of a US_TX employment case note. Jobs read "Employed", a period with no usable
    employer name reads "Employer not listed", and every other employment_status
    shows in sentence case with spaces for underscores, so UNABLE_TO_WORK becomes
    "Unable to work".
    """
    internal_unknown = StateEmploymentPeriodEmploymentStatus.INTERNAL_UNKNOWN.value
    # Jobs don't show the work schedule because ingest derives full- or part-time
    # from TPINCOME hours, which TX hasn't confirmed are weekly (OBT-52807).
    return f"""CASE
    WHEN employer_name IS NOT NULL THEN "Employed"
    WHEN employment_status = "{internal_unknown}" THEN "Employer not listed"
    ELSE CONCAT(
        UPPER(SUBSTR(employment_status, 1, 1)),
        LOWER(REPLACE(SUBSTR(employment_status, 2), "_", " "))
    )
END"""


def us_tx_current_employment_case_notes(*, fallback_population_cte: str) -> str:
    """Returns a SQL fragment selecting current employment periods as case notes.

    Produces one row per employment period open today whose status isn't
    Terminated, plus a "No records found" fallback row for every person in
    fallback_population_cte with no such period. Jobs show the employer as the
    title. Other periods have no title, so the frontend shows only the body. For
    example (columns abridged):

        person_id,criteria,note_title,note_body
        123,Current Employment,Lone Star Welding LLC,Employed
        234,Current Employment,,Unemployed
        345,Current Employment,,Alternate income source
        456,Current Employment,No records found,If this is inconsistent with OIMS...

    Args:
        fallback_population_cte: Name of a CTE that covers the clients surfaced
            for an opportunity. Only people in this population with no open
            employment period get the "No records found" fallback row. Should be
            the same CTE name passed as filtered_tes_cte to
            array_agg_case_notes_by_person_id for this view.
    """
    criteria = "Current Employment"
    current_employment_query = current_employment_case_notes(
        state_code=StateCode.US_TX,
        criteria=criteria,
        note_title_expression=_us_tx_initcap_keeping_acronyms_sql("employer_name"),
        note_body_expression=_us_tx_employment_note_body_sql(),
        # A Terminated status means the period ended, even when its end date is
        # missing because ingest dropped a mistyped year (such as 4202) or is still in
        # the future. TPINCOME raw text is only an income type ID, so it never starts
        # with TERMINATED.
        additional_where_clause='AND NOT STARTS_WITH(employment_status_raw_text, "TERMINATED")',
    )
    current_employment_subquery = f"""(
{fix_indent(current_employment_query, indent_level=8)}
    )"""

    return f"""
    SELECT person_id, criteria, note_title, note_body, event_date
    FROM {current_employment_subquery}
    UNION ALL
    {_us_tx_no_records_fallback_select(
        criteria=criteria,
        fallback_population_cte=fallback_population_cte,
    )}
    LEFT JOIN (SELECT DISTINCT person_id FROM {current_employment_subquery}) emp
        USING(person_id)
    WHERE emp.person_id IS NULL
    """


def us_tx_program_attendance_case_notes(*, fallback_population_cte: str) -> str:
    """Returns a SQL fragment selecting program attendance for case notes, sourced from
    normalized_state.state_program_assignment.

    Produces one row per current or completed referral, plus "No records found" fallback
    rows for every person in fallback_population_cte who doesn't have corresponding
    attendance info under current or completed referrals. In-progress rows whose start
    date is in the future end with "Program not started yet".

    For example:
        person_id,criteria,note_title,note_body,event_date
        123,Programs in Progress,Sex Offender Treatment,Attended: 5 | Missed: 2,2026-09-02
        123,Completed Programs,Anger Management,Attended: 3 | Missed: 0,2026-08-05
        456,Programs in Progress,No records found,If this is inconsistent with OIMS...

    Args:
        fallback_population_cte: Name of a CTE that covers the clients surfaced
            for an opportunity. Only people in this population with nothing in programs
            data get the "No records found" fallback message.
    """
    # We use program_id as the name of the program when possible because it's most specific
    # (e.g., "Alcoholics Anonymous"). When the more specific program_id is unavailable,
    # we use program_type, which is a category (e.g., "Substance Abuse").
    program_name_expression = _us_tx_initcap_keeping_acronyms_sql(
        "COALESCE(program_id, JSON_VALUE(referral_metadata, '$.program_type'))"
    )

    return f"""
    SELECT
        person_id,
        -- Criteria name is 'Programs in Progress' for programs noted as ACTIVE and
        -- 'Completed Programs' for programs noted as COMPLETED.
        CASE participation_status_raw_text
            WHEN "ACTIVE" THEN "Programs in Progress"
            WHEN "COMPLETED" THEN "Completed Programs"
        END AS criteria,
        -- If the program name is an empty string (meaning there's '' for program_type),
        -- then we call it 'Unknown Program.' Otherwise, we'll use the output from program_name_expression.
        IF({program_name_expression} = '', "Unknown Program", {program_name_expression}) AS note_title,
        CONCAT(
            "Attended: ", CAST(JSON_VALUE(referral_metadata, '$.sessions_attended') AS INT64),
            " | Missed: ", CAST(JSON_VALUE(referral_metadata, '$.sessions_missed') AS INT64),
            IF(
                participation_status_raw_text = "ACTIVE"
                    AND start_date > CURRENT_DATE('US/Eastern'),
                " | Program not started yet",
                ""
            )
        ) AS note_body,
        start_date AS event_date,
    FROM `{{project_id}}.normalized_state.state_program_assignment`
    WHERE state_code = "US_TX"
        AND participation_status_raw_text IN ("ACTIVE", "COMPLETED")

    UNION ALL

    -- If someone doesn't have any ACTIVE programs, include no-records message under
    -- 'Programs in Progress' section.
    {_us_tx_no_records_fallback_select(
        criteria="Programs in Progress",
        fallback_population_cte=fallback_population_cte,
    )}
    LEFT JOIN (
        SELECT DISTINCT person_id
        FROM `{{project_id}}.normalized_state.state_program_assignment`
        WHERE state_code = "US_TX"
            AND participation_status_raw_text = "ACTIVE"
    ) has_records
        USING(person_id)
    WHERE has_records.person_id IS NULL

    UNION ALL

    -- If someone doesn't have any COMPLETED programs, include no-records message under
    -- 'Completed Programs' section.
    {_us_tx_no_records_fallback_select(
        criteria="Completed Programs",
        fallback_population_cte=fallback_population_cte,
    )}
    LEFT JOIN (
        SELECT DISTINCT person_id
        FROM `{{project_id}}.normalized_state.state_program_assignment`
        WHERE state_code = "US_TX"
            AND participation_status_raw_text = "COMPLETED"
    ) has_records
        USING(person_id)
    WHERE has_records.person_id IS NULL
    """


_US_TX_DRUG_SCREEN_CASE_NOTES_COUNT = 3


def us_tx_recent_drug_screen_case_notes(*, fallback_population_cte: str) -> str:
    """Returns a SQL fragment selecting each client's most recent drug screens as case
    notes, sourced from normalized_state.state_drug_screen.

    Produces one row for each of a client's latest _US_TX_DRUG_SCREEN_CASE_NOTES_COUNT
    screens, plus a "No records found" fallback row for every person in
    fallback_population_cte with no screen. Screens whose specimen was never collected
    or never tested are included, since a missed test matters to the officer. TDCJ
    doesn't send which substance a screen detected, so the notes can't name it. For
    example:

        person_id,criteria,note_title,note_body,event_date
        123,Drug Screens,Negative,Test type: Random | Medication reported: No,2026-10-28
        123,Drug Screens,Not collected,Test type: Random | Medication reported: No,2026-10-07
        123,Drug Screens,Positive,Test type: Reasonable Cause | Medication reported: Yes,2026-09-14
        456,Drug Screens,No records found,If this is inconsistent with OIMS...

    Args:
        fallback_population_cte: Name of a CTE that covers the clients surfaced
            for an opportunity. Only people in this population with no drug screen
            get the "No records found" fallback row. Should be the same CTE name
            passed as filtered_tes_cte to array_agg_case_notes_by_person_id for this
            view.
    """
    criteria = "Drug Screens"
    # INTERNAL_UNKNOWN is an undocumented code that only appears on screens TDCJ marks
    # as not completed, so it has no meaning to show an officer.
    screens_filter = """state_code = "US_TX"
        AND drug_screen_result IN ("POSITIVE", "ADMITTED_POSITIVE", "NEGATIVE", "NO_RESULT")"""

    return f"""
    SELECT
        person_id,
        "{criteria}" AS criteria,
        -- Codes from the DRUG_TEST_RESULTS category of DRUG_TEST_RESULTDescription.
        CASE drug_screen_result_raw_text
            WHEN "1" THEN "Positive"
            WHEN "2" THEN "Negative"
            WHEN "3" THEN "Not collected"
            WHEN "4" THEN "Not tested"
            WHEN "5" THEN "Admitted"
        END AS note_title,
        -- Ex: 'Test type: Reasonable Cause | Medication reported: Yes'
        CONCAT(
            "Test type: ",
            IFNULL(
                INITCAP(REPLACE(JSON_VALUE(drug_screen_metadata, '$.test_type'), "_", " ")),
                "Unknown"
            ),
            " | Medication reported: ",
            IF(JSON_VALUE(drug_screen_metadata, '$.medication_reported') = "Y", "Yes", "No")
        ) AS note_body,
        drug_screen_date AS event_date,
    FROM `{{project_id}}.normalized_state.state_drug_screen`
    WHERE {screens_filter}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY person_id
        ORDER BY drug_screen_date DESC, external_id DESC
    ) <= {_US_TX_DRUG_SCREEN_CASE_NOTES_COUNT}

    UNION ALL

    {_us_tx_no_records_fallback_select(
        criteria=criteria,
        fallback_population_cte=fallback_population_cte,
    )}
    LEFT JOIN (
        SELECT DISTINCT person_id
        FROM `{{project_id}}.normalized_state.state_drug_screen`
        WHERE {screens_filter}
    ) has_screens
        USING(person_id)
    WHERE has_screens.person_id IS NULL
    """


# VLTN_CURR_HIST_FLG STATUS values (violation_metadata.ViolationStatus) for a violation
# record TDCJ has closed. Every other status is an open violation.
US_TX_CLOSED_VIOLATION_STATUSES = [
    "INACTIVE VIOLATION",
    "INACTIVE SHELL VIOLATION",
    "LEGACY HISTORY VIOLATION",
]

_US_TX_OPEN_VIOLATIONS_CRITERIA = "Open Violations"
_US_TX_RECENT_CLOSED_VIOLATIONS_CRITERIA = "Most Recent Closed Violations"
# After-hours EM alerts can add dozens of closed violations a year for one client.
_US_TX_RECENT_CLOSED_VIOLATIONS_CASE_NOTES_COUNT = 5


def us_tx_violation_case_notes(*, fallback_population_cte: str) -> str:
    """Returns a SQL fragment selecting violations from each client's current release
    onto supervision as case notes, sourced from normalized_state.

    Produces one row per open violation, under "Open Violations", and one row for each
    of the client's latest _US_TX_RECENT_CLOSED_VIOLATIONS_CASE_NOTES_COUNT closed
    violations dated in the past 12 months, under "Most Recent Closed Violations". Each
    section also gets a "No records found" fallback row for every
    person in fallback_population_cte with no violation in it. The current release is
    the TDCJ release of the client's open supervision period, so violations from
    earlier terms are left out, as they are in OIMS. For example:

        person_id,criteria,note_title,note_body,event_date
        123,Open Violations,Violation (VR 00000001),Offense against state laws | Recommendation: Continue Supervision - Pending Indictment/Complaint,2026-09-02
        123,Most Recent Closed Violations,Violation (VR 00000002),Special condition | Recommendation: Interventions,2026-08-19
        123,Most Recent Closed Violations,After-hours violation (VR 00000003),Reside in an approved place | Decision: Issue Warrant,2026-10-14
        456,Open Violations,No records found,If this is inconsistent with OIMS...

    Args:
        fallback_population_cte: Name of a CTE that covers the clients surfaced
            for an opportunity. Only people in this population with no violation in
            a section get that section's "No records found" fallback row. Should be
            the same CTE name passed as filtered_tes_cte to
            array_agg_case_notes_by_person_id for this view.
    """
    closed_statuses_str = list_to_query_string(
        US_TX_CLOSED_VIOLATION_STATUSES, quoted=True
    )
    violation_notes_query = f"""
WITH current_releases AS (
    -- TX supervision period external IDs are "<release ID>-<sequence number>",
    -- where the release ID is TDCJ's record for one release onto supervision.
    SELECT
        person_id,
        SPLIT(external_id, '-')[OFFSET(0)] AS release_id,
    FROM `{{project_id}}.normalized_state.state_supervision_period`
    WHERE state_code = "US_TX"
        AND termination_date IS NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY person_id ORDER BY start_date DESC, external_id DESC
    ) = 1
),
-- Violations dated within a supervision period of the client's current release.
current_release_violations AS (
    SELECT DISTINCT
        violations.person_id,
        violations.supervision_violation_id,
        violations.external_id,
        violations.violation_date,
        JSON_VALUE(violations.violation_metadata, '$.ViolationTypeDescription') AS violation_type_description,
        JSON_VALUE(violations.violation_metadata, '$.ViolationStatus') IN ({closed_statuses_str}) AS is_closed,
    FROM `{{project_id}}.normalized_state.state_supervision_violation` violations
    INNER JOIN `{{project_id}}.normalized_state.state_supervision_period` periods
        ON periods.person_id = violations.person_id
        AND violations.violation_date >= periods.start_date
        AND violations.violation_date < {nonnull_end_date_clause("periods.termination_date")}
    INNER JOIN current_releases
        ON current_releases.person_id = periods.person_id
        AND current_releases.release_id = SPLIT(periods.external_id, '-')[OFFSET(0)]
    WHERE violations.state_code = "US_TX"
),
violation_conditions AS (
    SELECT
        supervision_violation_id,
        STRING_AGG(DISTINCT condition_text, "; " ORDER BY condition_text) AS conditions,
    FROM (
        SELECT
            supervision_violation_id,
            -- Special conditions (OIMS rule 8) arrive as short codes such as S, T, X or
            -- O.22, while standard parole rules arrive as full sentences.
            IF(
                STRPOS(violation_type_raw_text, ' ') > 0,
                CONCAT(UPPER(SUBSTR(violation_type_raw_text, 1, 1)), LOWER(SUBSTR(violation_type_raw_text, 2))),
                "Special condition"
            ) AS condition_text,
        FROM `{{project_id}}.normalized_state.state_supervision_violation_type_entry`
        WHERE state_code = "US_TX"
    )
    GROUP BY supervision_violation_id
),
-- The most recent officer recommendation or warrant decision on each violation. The
-- decision raw text is "<VIOLATION_DECISION>|<VIOLATION_RESULT>", and OIMS shows
-- VIOLATION_DECISION as the Recommendation on a regular violation and as the Decision
-- on an after-hours violation or emergency warrant.
latest_violation_decisions AS (
    SELECT
        responses.supervision_violation_id,
        SPLIT(decisions.decision_raw_text, '|')[OFFSET(0)] AS violation_decision,
    FROM `{{project_id}}.normalized_state.state_supervision_violation_response` responses
    INNER JOIN `{{project_id}}.normalized_state.state_supervision_violation_response_decision_entry` decisions
        USING (supervision_violation_response_id)
    WHERE responses.state_code = "US_TX"
        AND SPLIT(decisions.decision_raw_text, '|')[OFFSET(0)] != ''
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY responses.supervision_violation_id
        ORDER BY responses.response_date DESC, responses.external_id DESC
    ) = 1
)
SELECT
    violations.person_id,
    IF(
        violations.is_closed,
        "{_US_TX_RECENT_CLOSED_VIOLATIONS_CRITERIA}",
        "{_US_TX_OPEN_VIOLATIONS_CRITERIA}"
    ) AS criteria,
    CONCAT(
        CASE violations.violation_type_description
            WHEN "VIOLATION" THEN "Violation"
            WHEN "AFTER HOUR VIOLATION" THEN "After-hours violation"
            WHEN "EMERGENCY WARRANT" THEN "Emergency warrant"
            ELSE INITCAP(violations.violation_type_description)
        END,
        " (VR ", violations.external_id, ")"
    ) AS note_title,
    -- ARRAY_TO_STRING leaves out NULL parts.
    ARRAY_TO_STRING([
        violation_conditions.conditions,
        CONCAT(
            IF(violations.violation_type_description = "VIOLATION", "Recommendation: ", "Decision: "),
            -- OIMS shows UNKNOWN VIOLATION RECOMMENDATION as this text, which raw
            -- data never contains.
            IF(
                latest_violation_decisions.violation_decision = "UNKNOWN VIOLATION RECOMMENDATION",
                "Continue Supervision - Pending Indictment/Complaint",
                INITCAP(latest_violation_decisions.violation_decision)
            )
        )
    ], " | ") AS note_body,
    violations.violation_date AS event_date,
FROM current_release_violations violations
LEFT JOIN violation_conditions
    USING (supervision_violation_id)
LEFT JOIN latest_violation_decisions
    USING (supervision_violation_id)
WHERE NOT violations.is_closed
    OR violations.violation_date >= DATE_SUB(CURRENT_DATE('US/Eastern'), INTERVAL 12 MONTH)
QUALIFY NOT violations.is_closed
    OR ROW_NUMBER() OVER (
        PARTITION BY violations.person_id, violations.is_closed
        ORDER BY violations.violation_date DESC, violations.external_id DESC
    ) <= {_US_TX_RECENT_CLOSED_VIOLATIONS_CASE_NOTES_COUNT}
"""
    violation_notes_subquery = f"""(
{fix_indent(violation_notes_query, indent_level=8)}
    )"""

    fallback_selects = [
        f"""{_us_tx_no_records_fallback_select(
        criteria=criteria,
        fallback_population_cte=fallback_population_cte,
    )}
    LEFT JOIN (
        SELECT DISTINCT person_id
        FROM {violation_notes_subquery}
        WHERE criteria = "{criteria}"
    ) has_violations
        USING(person_id)
    WHERE has_violations.person_id IS NULL"""
        for criteria in [
            _US_TX_OPEN_VIOLATIONS_CRITERIA,
            _US_TX_RECENT_CLOSED_VIOLATIONS_CRITERIA,
        ]
    ]

    return f"""
    SELECT person_id, criteria, note_title, note_body, event_date
    FROM {violation_notes_subquery}

    UNION ALL

    {fallback_selects[0]}

    UNION ALL

    {fallback_selects[1]}
    """
