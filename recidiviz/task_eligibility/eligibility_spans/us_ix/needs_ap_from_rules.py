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
"""Shows the spans of time when someone incarcerated in Idaho is assigned Advanced
Practices under IDOC's programming assignment rules. IDOC assigns Advanced Practices to
residents who return to prison after completing both Thinking for a Change (TFAC) and
Cognitive-Behavioral Interventions for Substance Use - Adult (CBISUA), in place of
repeating them. IDOC assigns it again each prison term, so only a completion during
the current incarceration ends the need.
"""

from recidiviz.calculator.query.state.views.reference.us_ix_core_program import (
    UsIxCoreProgram,
)
from recidiviz.task_eligibility.criteria.state_specific.us_ix import (
    completed_tfac_and_cbisua_before_incarceration,
)
from recidiviz.task_eligibility.utils.us_ix_program_query_fragments import (
    UsIxProgramAssignmentRule,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

US_IX_AP_ASSIGNMENT_RULE = UsIxProgramAssignmentRule(
    program=UsIxCoreProgram.AP,
    criteria_view_builders=[
        completed_tfac_and_cbisua_before_incarceration.VIEW_BUILDER,
    ],
    counts_earlier_incarceration_completions=False,
)

VIEW_BUILDER = US_IX_AP_ASSIGNMENT_RULE.eligibility_spans_view_builder(
    description=__doc__
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        VIEW_BUILDER.build_and_print()
