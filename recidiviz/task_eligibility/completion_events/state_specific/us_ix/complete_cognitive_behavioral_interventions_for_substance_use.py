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
"""Shows the dates someone in Idaho successfully completes Cognitive-Behavioral
Interventions for Substance Use - Adult (CBISUA), one row per person per completion
date.
"""

from recidiviz.calculator.query.state.views.reference.us_ix_core_program import (
    UsIxCoreProgram,
)
from recidiviz.task_eligibility.utils.us_ix_program_query_fragments import (
    us_ix_completed_program_completion_event_view_builder,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

VIEW_BUILDER = us_ix_completed_program_completion_event_view_builder(
    UsIxCoreProgram.CBISUA
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        VIEW_BUILDER.build_and_print()
