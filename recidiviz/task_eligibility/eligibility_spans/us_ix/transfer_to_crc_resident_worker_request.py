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
Shows the spans of time during which someone in ID is eligible
for a transfer to a Community Reentry Center (CRC) as a resident worker.
"""
from recidiviz.common.constants.states import StateCode
from recidiviz.task_eligibility.candidate_populations.general import (
    general_incarceration_population,
)
from recidiviz.task_eligibility.completion_events.state_specific.us_ix import (
    granted_institutional_worker_status,
)
from recidiviz.task_eligibility.criteria.general import (
    custody_level_is_minimum,
    incarceration_not_past_projected_parole_release_date,
    incarceration_not_within_6_months_of_full_term_completion_date,
    not_in_treatment_in_prison,
    not_serving_for_sexual_offense,
    not_serving_for_violent_offense,
)
from recidiviz.task_eligibility.criteria.state_specific.us_ix import (
    crc_resident_worker_time_based_criteria,
    crc_work_release_time_based_criteria,
    has_crc_release_note,
    in_crc_facility_or_pwcc_unit_1,
    no_absconsion_escape_and_eluding_police_offenses_within_10_years,
    no_sex_offender_alert,
    not_denied_for_crc,
    not_detainers_for_xcrc_and_crc,
    not_in_classification_pilot,
    not_in_county_jail,
    not_in_reception_or_mental_health_unit,
    not_serving_a_rider_sentence,
    not_within_6_months_of_upcoming_eprd_or_has_upcoming_parole_hearing_before_eprd,
)
from recidiviz.task_eligibility.criteria_condition import (
    NotEligibleCriteriaCondition,
    PickNCompositeCriteriaCondition,
)
from recidiviz.task_eligibility.inverted_task_criteria_big_query_view_builder import (
    StateSpecificInvertedTaskCriteriaBigQueryViewBuilder,
)
from recidiviz.task_eligibility.single_task_eligibility_spans_view_builder import (
    SingleTaskEligibilitySpansBigQueryViewBuilder,
)
from recidiviz.task_eligibility.task_criteria_group_big_query_view_builder import (
    StateSpecificTaskCriteriaGroupBigQueryViewBuilder,
    TaskCriteriaGroupLogicType,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

US_IX_NOT_IN_CRC_FACILITY_VIEW_BUILDER = (
    StateSpecificInvertedTaskCriteriaBigQueryViewBuilder(
        sub_criteria=in_crc_facility_or_pwcc_unit_1.VIEW_BUILDER,
    )
)

# Exclude reception/diagnostic and mental-health unit residents, unless they have
# a CRC release note (which signals they've been worked up for a CRC release).
# Shared with the CRC work-release eligibility spans.
US_IX_NOT_IN_RECEPTION_OR_MENTAL_HEALTH_UNIT_UNLESS_RELEASE_NOTE_VIEW_BUILDER = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
    criteria_name="US_IX_NOT_IN_RECEPTION_OR_MENTAL_HEALTH_UNIT_UNLESS_RELEASE_NOTE",
    logic_type=TaskCriteriaGroupLogicType.OR,
    sub_criteria_list=[
        not_in_reception_or_mental_health_unit.VIEW_BUILDER,
        has_crc_release_note.VIEW_BUILDER,
    ],
)

VIEW_BUILDER = SingleTaskEligibilitySpansBigQueryViewBuilder(
    state_code=StateCode.US_IX,
    task_name="TRANSFER_TO_CRC_RESIDENT_WORKER_REQUEST",
    description=__doc__,
    candidate_population_view_builder=general_incarceration_population.VIEW_BUILDER,
    criteria_spans_view_builders=[
        custody_level_is_minimum.VIEW_BUILDER,
        not_detainers_for_xcrc_and_crc.VIEW_BUILDER,
        not_serving_for_sexual_offense.VIEW_BUILDER,
        no_absconsion_escape_and_eluding_police_offenses_within_10_years.VIEW_BUILDER,
        US_IX_NOT_IN_CRC_FACILITY_VIEW_BUILDER,
        crc_resident_worker_time_based_criteria.VIEW_BUILDER,
        not_in_treatment_in_prison.VIEW_BUILDER,
        no_sex_offender_alert.VIEW_BUILDER,
        not_serving_for_violent_offense.VIEW_BUILDER,
        incarceration_not_within_6_months_of_full_term_completion_date.VIEW_BUILDER,
        not_within_6_months_of_upcoming_eprd_or_has_upcoming_parole_hearing_before_eprd.VIEW_BUILDER,
        incarceration_not_past_projected_parole_release_date.VIEW_BUILDER,
        not_serving_a_rider_sentence.VIEW_BUILDER,
        not_in_classification_pilot.VIEW_BUILDER,
        # Do not count someone eligible for resident worker status if they are
        # eligible for work release
        StateSpecificInvertedTaskCriteriaBigQueryViewBuilder(
            sub_criteria=crc_work_release_time_based_criteria.VIEW_BUILDER,
        ),
        not_denied_for_crc.VIEW_BUILDER,
        not_in_county_jail.VIEW_BUILDER,
        # Exclude reception/diagnostic and mental-health unit residents, unless
        # they have a CRC release note
        US_IX_NOT_IN_RECEPTION_OR_MENTAL_HEALTH_UNIT_UNLESS_RELEASE_NOTE_VIEW_BUILDER,
    ],
    completion_event_builder=granted_institutional_worker_status.VIEW_BUILDER,
    almost_eligible_condition=PickNCompositeCriteriaCondition(
        sub_conditions_list=[
            NotEligibleCriteriaCondition(
                criteria=not_serving_for_violent_offense.VIEW_BUILDER,
                description="Serving a sentence for a violent offense",
            ),
            NotEligibleCriteriaCondition(
                criteria=not_denied_for_crc.VIEW_BUILDER,
                description="Denied for CRC eligibility",
            ),
        ],
        at_least_n_conditions_true=1,
    ),
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        VIEW_BUILDER.build_and_print()
