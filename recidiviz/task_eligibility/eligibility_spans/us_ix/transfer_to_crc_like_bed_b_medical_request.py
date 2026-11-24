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
"""
Shows the spans of time during which someone in ID is eligible
for a transfer to a Community Reentry Center (CRC)-like bed in South Idaho
Correctional Institution (SICI), Idaho Correctional Institution-Orofino (ICIO),
or Pocatello Women's Correctional Center (PWCC) according to criteria B.

Criteria B re-uses the CRC work release criteria and requires them to be marked
ineligible for CRC work release only for medical, behavior, or denied reasons. It drops work release's 6-month guardrails,
since a CRC-like bed can take people up until release, and skips people past their
tentative parole date.
"""
from recidiviz.common.constants.states import StateCode
from recidiviz.task_eligibility.candidate_populations.general import (
    general_incarceration_population,
)
from recidiviz.task_eligibility.completion_events.state_specific.us_ix import (
    transfer_to_minimum_facility,
)
from recidiviz.task_eligibility.criteria.general import (
    incarceration_not_past_projected_parole_release_date,
)
from recidiviz.task_eligibility.criteria.state_specific.us_ix import (
    crc_work_release_time_based_criteria,
    marked_medically_ineligible_for_crc_work_release,
)
from recidiviz.task_eligibility.eligibility_spans.us_ix.transfer_to_crc_work_release_request import (
    CRC_WORK_RELEASE_NOT_TIME_BASED,
)
from recidiviz.task_eligibility.single_task_eligibility_spans_view_builder import (
    SingleTaskEligibilitySpansBigQueryViewBuilder,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

VIEW_BUILDER = SingleTaskEligibilitySpansBigQueryViewBuilder(
    state_code=StateCode.US_IX,
    task_name="TRANSFER_TO_CRC_LIKE_BED_B_MEDICAL_REQUEST",
    description=__doc__,
    candidate_population_view_builder=general_incarceration_population.VIEW_BUILDER,
    criteria_spans_view_builders=[
        # Not time-based criteria for CRC work release
        *CRC_WORK_RELEASE_NOT_TIME_BASED,
        # Time-based criteria for CRC work release, without the 6-month guardrails
        crc_work_release_time_based_criteria.VIEW_BUILDER,
        # Past their TPD means they're preparing to release, too late for a transfer
        incarceration_not_past_projected_parole_release_date.VIEW_BUILDER,
        # Marked ineligible for CRC work release only for MEDICAL, BEHAVIOR, or DENIED
        marked_medically_ineligible_for_crc_work_release.VIEW_BUILDER,
    ],
    completion_event_builder=transfer_to_minimum_facility.VIEW_BUILDER,
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        VIEW_BUILDER.build_and_print()
