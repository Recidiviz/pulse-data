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
"""Shows the spans of time when someone incarcerated in Idaho is assigned Choices
under IDOC's programming assignment rules. IDOC assigns Choices to women whose
offense was sexual in nature, meaning they're serving a sentence for a sex offense or
have a sex offender alert; men get Cognitive-Behavioral Interventions for Sexual
Offending (CBISO) instead.
"""

from recidiviz.calculator.query.state.views.reference.us_ix_core_program import (
    UsIxCoreProgram,
)
from recidiviz.task_eligibility.criteria.general import is_female
from recidiviz.task_eligibility.criteria.state_specific.us_ix import (
    serving_for_sex_offense_or_has_sex_offender_alert,
)
from recidiviz.task_eligibility.utils.us_ix_program_query_fragments import (
    UsIxProgramAssignmentRule,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

US_IX_CHOICES_ASSIGNMENT_RULE = UsIxProgramAssignmentRule(
    program=UsIxCoreProgram.CHOICES,
    criteria_view_builders=[
        is_female.VIEW_BUILDER,
        serving_for_sex_offense_or_has_sex_offender_alert.VIEW_BUILDER,
    ],
    counts_earlier_incarceration_completions=True,
)

VIEW_BUILDER = US_IX_CHOICES_ASSIGNMENT_RULE.eligibility_spans_view_builder(
    description=__doc__
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        VIEW_BUILDER.build_and_print()
