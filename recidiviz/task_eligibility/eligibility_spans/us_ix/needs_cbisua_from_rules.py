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
"""Shows the spans of time when someone incarcerated in Idaho is assigned
Cognitive-Behavioral Interventions for Substance Use - Adult (CBISUA) under IDOC's
programming assignment rules.
"""

from recidiviz.calculator.query.state.views.reference.us_ix_core_program import (
    UsIxCoreProgram,
)
from recidiviz.task_eligibility.criteria.state_specific.us_ix import (
    intake_lsir_alcohol_drug_score_at_least_4,
    serving_for_sex_offense_and_drug_offense,
)
from recidiviz.task_eligibility.task_criteria_group_big_query_view_builder import (
    StateSpecificTaskCriteriaGroupBigQueryViewBuilder,
    TaskCriteriaGroupLogicType,
)
from recidiviz.task_eligibility.utils.us_ix_program_query_fragments import (
    LSIR_ASSESSMENT_DATE_REASON_FIELD_NAME,
    UsIxProgramAssignmentRule,
    us_ix_intake_lsir_score_at_least_criteria_view_builder,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24_VIEW_BUILDER = (
    us_ix_intake_lsir_score_at_least_criteria_view_builder(
        criteria_name="US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24",
        description=(
            "Shows the spans of time when someone incarcerated in Idaho has an intake "
            "LSI-R total score of at least 24."
        ),
        min_lsir_score_inclusive=24,
    )
)

US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_VIEW_BUILDER = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
    criteria_name="US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24_AND_ALCOHOL_DRUG_SCORE_AT_LEAST_4",
    logic_type=TaskCriteriaGroupLogicType.AND,
    sub_criteria_list=[
        US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24_VIEW_BUILDER,
        intake_lsir_alcohol_drug_score_at_least_4.VIEW_BUILDER,
    ],
    # Both criteria read the same intake LSI-R, so their assessment dates match.
    allowed_duplicate_reasons_keys=[LSIR_ASSESSMENT_DATE_REASON_FIELD_NAME],
)

US_IX_CBISUA_ASSIGNMENT_CRITERIA_VIEW_BUILDER = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
    criteria_name="US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_OR_SERVING_FOR_SEX_OFFENSE_AND_DRUG_OFFENSE",
    logic_type=TaskCriteriaGroupLogicType.OR,
    sub_criteria_list=[
        US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_VIEW_BUILDER,
        serving_for_sex_offense_and_drug_offense.VIEW_BUILDER,
    ],
)

US_IX_CBISUA_ASSIGNMENT_RULE = UsIxProgramAssignmentRule(
    program=UsIxCoreProgram.CBISUA,
    criteria_view_builders=[US_IX_CBISUA_ASSIGNMENT_CRITERIA_VIEW_BUILDER],
    counts_earlier_incarceration_completions=True,
)

VIEW_BUILDER = US_IX_CBISUA_ASSIGNMENT_RULE.eligibility_spans_view_builder(
    description=__doc__
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        VIEW_BUILDER.build_and_print()
