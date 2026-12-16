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
"""Helpers that build the criteria, completion events, and eligibility spans for the
IDOC core programs someone needs: NEEDS_<program>_FROM_RULES from IDOC's program
assignment rules, and NEEDS_<program>_FROM_PROGRAM_PLAN from the programs RDU staff
assigned in a Program Plan note. Each program's spans live in their own file, such as
needs_tfac_from_rules.py and needs_tfac_from_program_plan.py.
"""

import attr
from google.cloud import bigquery

from recidiviz.calculator.query.bq_utils import (
    list_to_query_string,
    nonnull_end_date_clause,
)
from recidiviz.calculator.query.state.views.analyst_data.us_ix.us_ix_program_plan_assignments import (
    IS_ASSIGNED_COLUMN_NAME,
    NOTE_DATE_COLUMN_NAME,
    PROGRAM_COLUMN_NAME,
    US_IX_PROGRAM_PLAN_ASSIGNMENTS_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.reference.us_ix_core_program import (
    UsIxCoreProgram,
)
from recidiviz.calculator.query.state.views.sessions.assessment_score_sessions import (
    ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.sessions.compartment_level_1_super_sessions import (
    COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER,
)
from recidiviz.common import attr_validators
from recidiviz.common.constants.states import StateCode
from recidiviz.ingest.views.dataset_config import NORMALIZED_STATE_DATASET
from recidiviz.task_eligibility.candidate_populations.general import (
    incarceration_population,
)
from recidiviz.task_eligibility.reasons_field import ReasonsField
from recidiviz.task_eligibility.single_task_eligibility_spans_view_builder import (
    SingleTaskEligibilitySpansBigQueryViewBuilder,
)
from recidiviz.task_eligibility.task_completion_event_big_query_view_builder import (
    StateSpecificTaskCompletionEventBigQueryViewBuilder,
    TaskCompletionEventType,
)
from recidiviz.task_eligibility.task_criteria_big_query_view_builder import (
    StateAgnosticTaskCriteriaBigQueryViewBuilder,
    StateSpecificTaskCriteriaBigQueryViewBuilder,
    TaskCriteriaBigQueryViewBuilder,
)
from recidiviz.utils.string_formatting import fix_indent

LSIR_SCORE_REASON_FIELD_NAME = "lsir_score"
LSIR_ASSESSMENT_DATE_REASON_FIELD_NAME = "lsir_assessment_date"
PROGRAM_COMPLETION_DATE_REASON_FIELD_NAME = "program_completion_date"
PROGRAM_PLAN_NOTE_DATE_REASON_FIELD_NAME = "program_plan_note_date"

# The intake LSI-R is the one in effect this many days after admission, which leaves
# time for an LSI-R given at RDU.
INTAKE_LSIR_DAYS_AFTER_ADMISSION = 90


def us_ix_intake_lsir_score_at_least_criteria_view_builder(
    *,
    criteria_name: str,
    description: str,
    min_lsir_score_inclusive: int,
) -> StateSpecificTaskCriteriaBigQueryViewBuilder:
    """Returns a criteria builder that is met for a whole incarceration when the
    person's intake LSI-R total score is at least min_lsir_score_inclusive. The
    intake LSI-R is the one in effect INTAKE_LSIR_DAYS_AFTER_ADMISSION days after the
    incarceration starts, or on its last day if it's shorter. Later LSI-Rs during
    the same incarceration don't change it.

    For example, with min_lsir_score_inclusive of 25, someone admitted on 2025-01-10
    with an LSI-R of 27 from 2024-11-02 and a new LSI-R of 19 on 2025-08-01 meets the
    criterion for the whole incarceration:

        start_date,end_date,meets_criteria,lsir_score,lsir_assessment_date
        2025-01-10,,True,27,2024-11-02

    Someone with no LSI-R by then doesn't meet it, and the reasons show a NULL score.
    """
    query_template = f"""
WITH {us_ix_intake_lsirs_ctes()}
SELECT
    incarcerations.state_code,
    incarcerations.person_id,
    incarcerations.start_date,
    incarcerations.end_date_exclusive AS end_date,
    IFNULL(intake_lsirs.assessment_score >= {min_lsir_score_inclusive}, FALSE) AS meets_criteria,
    TO_JSON(STRUCT(
        intake_lsirs.assessment_score AS {LSIR_SCORE_REASON_FIELD_NAME},
        intake_lsirs.assessment_date AS {LSIR_ASSESSMENT_DATE_REASON_FIELD_NAME}
    )) AS reason,
    intake_lsirs.assessment_score AS {LSIR_SCORE_REASON_FIELD_NAME},
    intake_lsirs.assessment_date AS {LSIR_ASSESSMENT_DATE_REASON_FIELD_NAME},
FROM incarcerations
LEFT JOIN intake_lsirs
    USING (state_code, person_id, start_date)
"""
    return StateSpecificTaskCriteriaBigQueryViewBuilder(
        state_code=StateCode.US_IX,
        criteria_name=criteria_name,
        criteria_spans_query_template=query_template,
        description=description,
        meets_criteria_default=False,
        reasons_fields=[
            ReasonsField(
                name=LSIR_SCORE_REASON_FIELD_NAME,
                type=bigquery.enums.StandardSqlTypeNames.INT64,
                description="Total score on the person's intake LSI-R",
            ),
            ReasonsField(
                name=LSIR_ASSESSMENT_DATE_REASON_FIELD_NAME,
                type=bigquery.enums.StandardSqlTypeNames.DATE,
                description="Date of the person's intake LSI-R",
            ),
        ],
    )


def us_ix_incarcerations_cte() -> str:
    """Returns an incarcerations CTE for a WITH clause, with no trailing comma. It has
    one row per Idaho incarceration (state_code, person_id, start_date,
    end_date_exclusive).
    """
    super_sessions = (
        COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query.format_address_for_query_template()
    )
    return f"""incarcerations AS (
    SELECT
        state_code,
        person_id,
        start_date,
        end_date_exclusive,
    FROM `{super_sessions}`
    WHERE state_code = 'US_IX'
        AND compartment_level_1 = 'INCARCERATION'
)"""


def us_ix_intake_lsirs_ctes() -> str:
    """Returns two CTEs for a WITH clause, with no trailing comma: the incarcerations
    CTE from us_ix_incarcerations_cte, and intake_lsirs, which has the intake LSI-R
    of each incarceration that has one (state_code, person_id, start_date,
    assessment_id, assessment_score, assessment_date), keyed by the incarceration's
    start_date. The intake LSI-R is the one in effect INTAKE_LSIR_DAYS_AFTER_ADMISSION
    days after the incarceration starts, or on its last day if it's shorter.
    """
    assessment_score_sessions = (
        ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query.format_address_for_query_template()
    )
    return f"""{us_ix_incarcerations_cte()},
intake_lsir_dates AS (
    SELECT
        state_code,
        person_id,
        start_date,
        LEAST(
            DATE_ADD(start_date, INTERVAL {INTAKE_LSIR_DAYS_AFTER_ADMISSION} DAY),
            DATE_SUB(IFNULL(end_date_exclusive, "9999-12-31"), INTERVAL 1 DAY)
        ) AS intake_lsir_date,
    FROM incarcerations
),
intake_lsirs AS (
    SELECT
        intake_lsir_dates.state_code,
        intake_lsir_dates.person_id,
        intake_lsir_dates.start_date,
        lsir.assessment_id,
        lsir.assessment_score,
        lsir.assessment_date,
    FROM intake_lsir_dates
    JOIN `{assessment_score_sessions}` lsir
        ON lsir.state_code = intake_lsir_dates.state_code
        AND lsir.person_id = intake_lsir_dates.person_id
        AND lsir.assessment_type = 'LSIR'
        AND lsir.assessment_class = 'RISK'
        AND intake_lsir_dates.intake_lsir_date >= lsir.assessment_date
        AND intake_lsir_dates.intake_lsir_date < IFNULL(lsir.score_end_date_exclusive, "9999-12-31")
)"""


def us_ix_completion_event_type_for_program(
    program: UsIxCoreProgram,
) -> TaskCompletionEventType:
    """Returns the completion event type for successfully completing program."""
    if program is UsIxCoreProgram.TFAC:
        return TaskCompletionEventType.COMPLETE_THINKING_FOR_A_CHANGE
    if program is UsIxCoreProgram.CBISUA:
        return (
            TaskCompletionEventType.COMPLETE_COGNITIVE_BEHAVIORAL_INTERVENTIONS_FOR_SUBSTANCE_USE
        )
    if program is UsIxCoreProgram.CBISO:
        return (
            TaskCompletionEventType.COMPLETE_COGNITIVE_BEHAVIORAL_INTERVENTIONS_FOR_SEXUAL_OFFENDING
        )
    if program is UsIxCoreProgram.CHOICES:
        return TaskCompletionEventType.COMPLETE_CHOICES
    if program is UsIxCoreProgram.CSOT:
        return TaskCompletionEventType.COMPLETE_CLINICAL_SEX_OFFENDER_TREATMENT
    if program is UsIxCoreProgram.AP:
        return TaskCompletionEventType.COMPLETE_ADVANCED_PRACTICES
    if program is UsIxCoreProgram.ART:
        return TaskCompletionEventType.COMPLETE_AGGRESSION_REPLACEMENT_TRAINING
    raise ValueError(
        f"No completion event type for program [{program.value}]. Add a "
        f"TaskCompletionEventType member for it and return it here."
    )


def us_ix_program_completion_dates_query(*, course_names: list[str]) -> str:
    """Returns a query of the distinct dates someone in Idaho successfully completes
    a course in course_names: state_code, person_id, completion_date.
    """
    return f"""
SELECT DISTINCT
    state_code,
    person_id,
    discharge_date AS completion_date,
FROM `{{project_id}}.{NORMALIZED_STATE_DATASET}.state_program_assignment`
WHERE state_code = 'US_IX'
    AND participation_status = 'DISCHARGED_SUCCESSFUL'
    AND program_id IN ({list_to_query_string(course_names, quoted=True)})
    AND discharge_date IS NOT NULL
"""


def us_ix_completed_program_completion_event_view_builder(
    program: UsIxCoreProgram,
) -> StateSpecificTaskCompletionEventBigQueryViewBuilder:
    """Returns a completion event builder for the dates someone successfully
    completes program under any of its Atlas course names.
    """
    query_template = f"""
SELECT
    state_code,
    person_id,
    completion_date AS completion_event_date,
FROM (
{fix_indent(us_ix_program_completion_dates_query(course_names=program.course_names), indent_level=4)}
)
"""
    return StateSpecificTaskCompletionEventBigQueryViewBuilder(
        state_code=StateCode.US_IX,
        completion_event_type=us_ix_completion_event_type_for_program(program),
        completion_event_query_template=query_template,
        description=(
            f"Shows the dates someone in Idaho successfully completes {program.value}, "
            f"one row per person per completion date."
        ),
    )


def us_ix_not_completed_program_criteria_view_builder(
    program: UsIxCoreProgram,
) -> StateSpecificTaskCriteriaBigQueryViewBuilder:
    """Returns a criteria builder, named US_IX_NOT_COMPLETED_<program>, that is met
    until someone first completes program or one of its replaced courses.
    Eligibility spans only use a completion event to label why a span ended, so a
    NEEDS_<program>_FROM_RULES span ends at completion only because of this
    criterion.
    """
    completion_dates_query = us_ix_program_completion_dates_query(
        course_names=program.course_names + program.replaced_course_names
    )
    query_template = f"""
WITH completions AS (
{fix_indent(completion_dates_query, indent_level=4)}
)
SELECT
    state_code,
    person_id,
    MIN(completion_date) AS start_date,
    CAST(NULL AS DATE) AS end_date,
    FALSE AS meets_criteria,
    TO_JSON(STRUCT(
        MIN(completion_date) AS {PROGRAM_COMPLETION_DATE_REASON_FIELD_NAME}
    )) AS reason,
    MIN(completion_date) AS {PROGRAM_COMPLETION_DATE_REASON_FIELD_NAME},
FROM completions
GROUP BY state_code, person_id
"""
    return StateSpecificTaskCriteriaBigQueryViewBuilder(
        state_code=StateCode.US_IX,
        criteria_name=f"US_IX_NOT_COMPLETED_{program.value}",
        criteria_spans_query_template=query_template,
        description=(
            f"Shows the spans of time when someone in Idaho has not yet completed "
            f"{program.value}. The span that doesn't meet the criterion starts on "
            f"their first completion and never ends."
        ),
        meets_criteria_default=True,
        reasons_fields=[
            ReasonsField(
                name=PROGRAM_COMPLETION_DATE_REASON_FIELD_NAME,
                type=bigquery.enums.StandardSqlTypeNames.DATE,
                description="Date the person first completed the program",
            ),
        ],
    )


def us_ix_not_completed_program_this_incarceration_criteria_view_builder(
    program: UsIxCoreProgram,
) -> StateSpecificTaskCriteriaBigQueryViewBuilder:
    """Returns a criteria builder, named US_IX_NOT_COMPLETED_<program>_THIS_INCARCERATION,
    for programs IDOC assigns again each prison term. It's met until someone first
    completes program or one of its replaced courses during their current
    incarceration, and completions from earlier incarcerations don't count. Once
    met, it stays unmet until release, even if a later Program Plan assigns the
    program again.

    For example, someone who completed the program in 2019 and is incarcerated again
    from 2025-01-10, completing it on 2025-08-04, doesn't meet the criterion from
    2025-08-04 until they're released:

        start_date,end_date,meets_criteria,program_completion_date
        2025-08-04,,False,2025-08-04
    """
    completion_dates_query = us_ix_program_completion_dates_query(
        course_names=program.course_names + program.replaced_course_names
    )
    query_template = f"""
WITH {us_ix_incarcerations_cte()},
completions AS (
{fix_indent(completion_dates_query, indent_level=4)}
)
SELECT
    incarcerations.state_code,
    incarcerations.person_id,
    MIN(completions.completion_date) AS start_date,
    incarcerations.end_date_exclusive AS end_date,
    FALSE AS meets_criteria,
    TO_JSON(STRUCT(
        MIN(completions.completion_date) AS {PROGRAM_COMPLETION_DATE_REASON_FIELD_NAME}
    )) AS reason,
    MIN(completions.completion_date) AS {PROGRAM_COMPLETION_DATE_REASON_FIELD_NAME},
FROM incarcerations
JOIN completions
    ON completions.state_code = incarcerations.state_code
    AND completions.person_id = incarcerations.person_id
    AND completions.completion_date >= incarcerations.start_date
    AND completions.completion_date < IFNULL(incarcerations.end_date_exclusive, "9999-12-31")
GROUP BY
    incarcerations.state_code,
    incarcerations.person_id,
    incarcerations.start_date,
    incarcerations.end_date_exclusive
"""
    return StateSpecificTaskCriteriaBigQueryViewBuilder(
        state_code=StateCode.US_IX,
        criteria_name=f"US_IX_NOT_COMPLETED_{program.value}_THIS_INCARCERATION",
        criteria_spans_query_template=query_template,
        description=(
            f"Shows the spans of time when someone in Idaho has not yet completed "
            f"{program.value} during their current incarceration. The span that "
            f"doesn't meet the criterion starts on their first completion during the "
            f"incarceration and ends when the incarceration does."
        ),
        meets_criteria_default=True,
        reasons_fields=[
            ReasonsField(
                name=PROGRAM_COMPLETION_DATE_REASON_FIELD_NAME,
                type=bigquery.enums.StandardSqlTypeNames.DATE,
                description=(
                    "Date the person first completed the program during the "
                    "incarceration"
                ),
            ),
        ],
    )


def us_ix_assigned_in_program_plan_criteria_view_builder(
    program: UsIxCoreProgram,
) -> StateSpecificTaskCriteriaBigQueryViewBuilder:
    """Returns a criteria builder, named US_IX_ASSIGNED_<program>_IN_PROGRAM_PLAN,
    that is met while the latest Program Plan in someone's current incarceration
    assigns program. Same-day plans count as one that assigns everything either
    assigns.

    For example, someone incarcerated from 2025-05-01 to 2026-02-01 whose plan on
    2025-06-12 assigns TFAC and whose plan on 2025-09-03 doesn't:

        start_date,end_date,meets_criteria,program_plan_note_date
        2025-06-12,2025-09-03,True,2025-06-12
        2025-09-03,2026-02-01,False,2025-09-03
    """
    program_plan_assignments = (
        US_IX_PROGRAM_PLAN_ASSIGNMENTS_VIEW_BUILDER.table_for_query.format_address_for_query_template()
    )
    query_template = f"""
WITH {us_ix_incarcerations_cte()},
program_plans AS (
    SELECT
        incarcerations.state_code,
        incarcerations.person_id,
        incarcerations.start_date AS incarceration_start_date,
        incarcerations.end_date_exclusive AS incarceration_end_date_exclusive,
        program_plan_assignments.{NOTE_DATE_COLUMN_NAME},
        LOGICAL_OR(program_plan_assignments.{IS_ASSIGNED_COLUMN_NAME}) AS {IS_ASSIGNED_COLUMN_NAME},
    FROM incarcerations
    JOIN `{program_plan_assignments}` program_plan_assignments
        ON program_plan_assignments.state_code = incarcerations.state_code
        AND program_plan_assignments.person_id = incarcerations.person_id
        AND program_plan_assignments.{NOTE_DATE_COLUMN_NAME} >= incarcerations.start_date
        AND program_plan_assignments.{NOTE_DATE_COLUMN_NAME} < {nonnull_end_date_clause("incarcerations.end_date_exclusive")}
    WHERE program_plan_assignments.{PROGRAM_COLUMN_NAME} = '{program.value}'
    GROUP BY
        incarcerations.state_code,
        incarcerations.person_id,
        incarcerations.start_date,
        incarcerations.end_date_exclusive,
        program_plan_assignments.{NOTE_DATE_COLUMN_NAME}
)
SELECT
    state_code,
    person_id,
    {NOTE_DATE_COLUMN_NAME} AS start_date,
    IFNULL(
        LEAD({NOTE_DATE_COLUMN_NAME}) OVER (
            PARTITION BY state_code, person_id, incarceration_start_date
            ORDER BY {NOTE_DATE_COLUMN_NAME}
        ),
        incarceration_end_date_exclusive
    ) AS end_date,
    {IS_ASSIGNED_COLUMN_NAME} AS meets_criteria,
    TO_JSON(STRUCT(
        {NOTE_DATE_COLUMN_NAME} AS {PROGRAM_PLAN_NOTE_DATE_REASON_FIELD_NAME}
    )) AS reason,
    {NOTE_DATE_COLUMN_NAME} AS {PROGRAM_PLAN_NOTE_DATE_REASON_FIELD_NAME},
FROM program_plans
"""
    return StateSpecificTaskCriteriaBigQueryViewBuilder(
        state_code=StateCode.US_IX,
        criteria_name=f"US_IX_ASSIGNED_{program.value}_IN_PROGRAM_PLAN",
        criteria_spans_query_template=query_template,
        description=(
            f"Shows the spans of time when the latest RDU Program Plan in someone's "
            f"current Idaho incarceration assigns {program.value}."
        ),
        meets_criteria_default=False,
        reasons_fields=[
            ReasonsField(
                name=PROGRAM_PLAN_NOTE_DATE_REASON_FIELD_NAME,
                type=bigquery.enums.StandardSqlTypeNames.DATE,
                description="Date of the person's latest Program Plan note",
            ),
        ],
    )


def us_ix_needs_program_from_program_plan_eligibility_spans_view_builder(
    *, program: UsIxCoreProgram, description: str
) -> SingleTaskEligibilitySpansBigQueryViewBuilder:
    """Returns the NEEDS_<program>_FROM_PROGRAM_PLAN eligibility spans. Only a
    completion during the current incarceration ends the need, since RDU staff saw
    earlier completions when writing the plan.
    """
    return SingleTaskEligibilitySpansBigQueryViewBuilder(
        state_code=StateCode.US_IX,
        task_name=f"NEEDS_{program.value}_FROM_PROGRAM_PLAN",
        description=description,
        candidate_population_view_builder=incarceration_population.VIEW_BUILDER,
        criteria_spans_view_builders=[
            us_ix_assigned_in_program_plan_criteria_view_builder(program),
            us_ix_not_completed_program_this_incarceration_criteria_view_builder(
                program
            ),
        ],
        completion_event_builder=us_ix_completed_program_completion_event_view_builder(
            program
        ),
    )


@attr.define(frozen=True, kw_only=True)
class UsIxProgramAssignmentRule:
    """The criteria under which IDOC assigns someone a core program. Builds that
    program's NEEDS_<program>_FROM_RULES eligibility spans, which end when the
    person completes the program.
    """

    program: UsIxCoreProgram = attr.ib(validator=attr.validators.in_(UsIxCoreProgram))
    """The program this rule assigns."""

    criteria_view_builders: list[TaskCriteriaBigQueryViewBuilder] = attr.ib(
        validator=[
            attr_validators.is_non_empty_list,
            attr.validators.deep_iterable(
                member_validator=attr.validators.instance_of(
                    (
                        StateSpecificTaskCriteriaBigQueryViewBuilder,
                        StateAgnosticTaskCriteriaBigQueryViewBuilder,
                    )
                )
            ),
        ]
    )
    """Criteria someone must meet to need the program, such as an intake LSI-R
    score of at least 25 for TFAC."""

    counts_earlier_incarceration_completions: bool = attr.ib(
        validator=attr_validators.is_bool
    )
    """Whether completing the program during an earlier incarceration ends the
    need. False for programs IDOC assigns again each prison term, such as Advanced
    Practices."""

    @property
    def task_name(self) -> str:
        """Returns the eligibility spans' task name, such as NEEDS_TFAC_FROM_RULES.
        The suffix says the need comes from IDOC's assignment rules, not from
        another source such as a program plan."""
        return f"NEEDS_{self.program.value}_FROM_RULES"

    @property
    def completion_event_view_builder(
        self,
    ) -> StateSpecificTaskCompletionEventBigQueryViewBuilder:
        """Returns the program's completion event, which labels the end of a
        NEEDS_<program>_FROM_RULES span."""
        return us_ix_completed_program_completion_event_view_builder(self.program)

    @property
    def not_completed_criteria_view_builder(
        self,
    ) -> StateSpecificTaskCriteriaBigQueryViewBuilder:
        """Returns the criterion that ends a NEEDS_<program>_FROM_RULES span when the
        person completes the program: US_IX_NOT_COMPLETED_<program>, or
        US_IX_NOT_COMPLETED_<program>_THIS_INCARCERATION when completions from
        earlier incarcerations don't count."""
        if self.counts_earlier_incarceration_completions:
            return us_ix_not_completed_program_criteria_view_builder(self.program)
        return us_ix_not_completed_program_this_incarceration_criteria_view_builder(
            self.program
        )

    def eligibility_spans_view_builder(
        self, *, description: str
    ) -> SingleTaskEligibilitySpansBigQueryViewBuilder:
        """Returns the NEEDS_<program>_FROM_RULES eligibility spans."""
        return SingleTaskEligibilitySpansBigQueryViewBuilder(
            state_code=StateCode.US_IX,
            task_name=self.task_name,
            description=description,
            candidate_population_view_builder=incarceration_population.VIEW_BUILDER,
            criteria_spans_view_builders=[
                *self.criteria_view_builders,
                self.not_completed_criteria_view_builder,
            ],
            completion_event_builder=self.completion_event_view_builder,
        )
