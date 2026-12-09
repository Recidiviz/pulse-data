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
Thinking for a Change (TFAC) under IDOC's programming assignment rules. IDOC assigns
TFAC to people whose intake LSI-R is at least 24, and to people who need no other
core program.
"""

from recidiviz.calculator.query.state.views.reference.us_ix_core_program import (
    UsIxCoreProgram,
)
from recidiviz.task_eligibility.criteria.state_specific.us_ix import (
    intake_lsir_score_at_least_24,
    needs_no_core_program_other_than_tfac,
)
from recidiviz.task_eligibility.task_criteria_group_big_query_view_builder import (
    StateSpecificTaskCriteriaGroupBigQueryViewBuilder,
    TaskCriteriaGroupLogicType,
)
from recidiviz.task_eligibility.utils.us_ix_program_query_fragments import (
    UsIxProgramAssignmentRule,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

US_IX_TFAC_ASSIGNMENT_CRITERIA_VIEW_BUILDER = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
    criteria_name="US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24_OR_NEEDS_NO_CORE_PROGRAM_OTHER_THAN_TFAC",
    logic_type=TaskCriteriaGroupLogicType.OR,
    sub_criteria_list=[
        intake_lsir_score_at_least_24.VIEW_BUILDER,
        needs_no_core_program_other_than_tfac.VIEW_BUILDER,
    ],
)

US_IX_TFAC_ASSIGNMENT_RULE = UsIxProgramAssignmentRule(
    program=UsIxCoreProgram.TFAC,
    criteria_view_builders=[US_IX_TFAC_ASSIGNMENT_CRITERIA_VIEW_BUILDER],
    counts_earlier_incarceration_completions=True,
)

VIEW_BUILDER = US_IX_TFAC_ASSIGNMENT_RULE.eligibility_spans_view_builder(
    description=__doc__
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        VIEW_BUILDER.build_and_print()
