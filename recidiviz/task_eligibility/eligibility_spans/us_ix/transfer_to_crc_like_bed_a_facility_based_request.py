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
Correctional Institution (SICI), Pocatello Women's Correctional Center (PWCC), or
Idaho Correctional Institution-Orofino (ICIO) according to criteria A.

Criteria A uses its own time-based criteria based on the facility and on offense
severity. SICI and PWCC share the same timing. A CRC denial does not rule someone
out: SICI and PWCC take people a CRC denied earlier, and ICIO ignores denials. It skips
people past their tentative parole date, who are preparing to release.
"""
from recidiviz.common.constants.states import StateCode
from recidiviz.task_eligibility.candidate_populations.general import (
    general_incarceration_population,
)
from recidiviz.task_eligibility.completion_events.state_specific.us_ix import (
    transfer_to_minimum_facility,
)
from recidiviz.task_eligibility.criteria.general import (
    custody_level_is_minimum,
    custody_level_is_minimum_or_medium,
    incarceration_not_past_projected_parole_release_date,
    not_serving_for_violent_offense,
)
from recidiviz.task_eligibility.criteria.state_specific.us_ix import (
    crc_like_bed_time_based_criteria,
    in_crc_like_bed_facility_or_relevant_release_notes,
    not_in_reception_or_mental_health_unit,
)
from recidiviz.task_eligibility.criteria_condition import (
    NotEligibleCriteriaCondition,
    PickNCompositeCriteriaCondition,
)
from recidiviz.task_eligibility.eligibility_spans.us_ix.transfer_to_crc_work_release_request import (
    CRC_SHARED_NOT_TIME_BASED_EXCEPT_CRC_DENIAL,
)
from recidiviz.task_eligibility.single_task_eligibility_spans_view_builder import (
    SingleTaskEligibilitySpansBigQueryViewBuilder,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

VIEW_BUILDER = SingleTaskEligibilitySpansBigQueryViewBuilder(
    state_code=StateCode.US_IX,
    task_name="TRANSFER_TO_CRC_LIKE_BED_A_FACILITY_BASED_REQUEST",
    description=__doc__,
    candidate_population_view_builder=general_incarceration_population.VIEW_BUILDER,
    criteria_spans_view_builders=[
        *CRC_SHARED_NOT_TIME_BASED_EXCEPT_CRC_DENIAL,
        # Redundant for eligibility, since minimum custody is already required. It
        # keeps close custody and above out of almost eligible, which only allows
        # missing custody_level_is_minimum, so only medium custody can be almost
        # eligible.
        custody_level_is_minimum_or_medium.VIEW_BUILDER,
        # Facility-specific time-based criteria (ICIO, or SICI/PWCC)
        crc_like_bed_time_based_criteria.VIEW_BUILDER,
        # Past their TPD means they're preparing to release, too late for a transfer
        incarceration_not_past_projected_parole_release_date.VIEW_BUILDER,
        # Must be releasing to a district a CRC-like bed facility serves
        in_crc_like_bed_facility_or_relevant_release_notes.VIEW_BUILDER,
        # Exclude reception/diagnostic (unit 15) and mental-health (unit 16) unit
        # residents at ISCI, who are not considered stable/ready for CRC
        not_in_reception_or_mental_health_unit.VIEW_BUILDER,
    ],
    completion_event_builder=transfer_to_minimum_facility.VIEW_BUILDER,
    almost_eligible_condition=PickNCompositeCriteriaCondition(
        sub_conditions_list=[
            NotEligibleCriteriaCondition(
                criteria=not_serving_for_violent_offense.VIEW_BUILDER,
                description="Serving a sentence for a violent offense",
            ),
            NotEligibleCriteriaCondition(
                criteria=custody_level_is_minimum.VIEW_BUILDER,
                description="Custody level is medium",
            ),
        ],
        at_most_n_conditions_true=1,
    ),
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        VIEW_BUILDER.build_and_print()
