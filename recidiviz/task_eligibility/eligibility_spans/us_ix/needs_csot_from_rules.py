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
"""Shows the spans of time when someone incarcerated in Idaho is assigned Clinical Sex
Offender Treatment (CSOT) under IDOC's programming assignment rules. IDOC assigns CSOT
to men who are serving a sentence for a sex offense or have a sex offender alert, and
whose most recent Static-99R score is at least 4. Riders don't get CSOT, because CBISO and CSOT take about 6 months each and a
rider term is about a year.

The need starts as soon as someone qualifies, not after they finish CBISO, so Moves
Management can place them somewhere that offers both.
"""

from recidiviz.calculator.query.state.views.reference.us_ix_core_program import (
    UsIxCoreProgram,
)
from recidiviz.task_eligibility.criteria.general import is_male
from recidiviz.task_eligibility.criteria.state_specific.us_ix import (
    not_serving_a_rider_sentence,
    serving_for_sex_offense_or_has_sex_offender_alert,
    static_99r_score_at_least_4,
)
from recidiviz.task_eligibility.utils.us_ix_program_query_fragments import (
    UsIxProgramAssignmentRule,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

US_IX_CSOT_ASSIGNMENT_RULE = UsIxProgramAssignmentRule(
    program=UsIxCoreProgram.CSOT,
    criteria_view_builders=[
        is_male.VIEW_BUILDER,
        serving_for_sex_offense_or_has_sex_offender_alert.VIEW_BUILDER,
        static_99r_score_at_least_4.VIEW_BUILDER,
        not_serving_a_rider_sentence.VIEW_BUILDER,
    ],
    counts_earlier_incarceration_completions=True,
)

VIEW_BUILDER = US_IX_CSOT_ASSIGNMENT_RULE.eligibility_spans_view_builder(
    description=__doc__
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        VIEW_BUILDER.build_and_print()
