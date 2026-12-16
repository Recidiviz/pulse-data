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
"""Shows the spans of time during which someone in TX who has special condition T
(electronic monitoring) is eligible to have T withdrawn.

Note that there are two main data sources on special condition T: state supervision periods
and Board voting data. The Board voting data is used to surface decisions in the
opportunity's Recent Board Decisions tab and the "30 days since last rejection"
criterion. The completion event and other relevant criteria otherwise use
state_supervision_period.

An approving vote changes no span. The client stays eligible until T is withdrawn as
long as they keep meeting the other criteria. The completion event powered by
state_supervision_period is what considers the opportunity granted.
"""
from recidiviz.big_query.big_query_utils import BigQueryDateInterval
from recidiviz.common.constants.states import StateCode
from recidiviz.task_eligibility.candidate_populations.general import (
    active_supervision_population,
)
from recidiviz.task_eligibility.completion_events.state_specific.us_tx import (
    case_type_downgrade_from_electronic_monitoring,
)
from recidiviz.task_eligibility.criteria.general import (
    at_least_2_months_since_most_recent_positive_drug_test,
    latest_drug_test_is_negative_or_missing,
    no_supervision_violation_within_30_days,
)
from recidiviz.task_eligibility.criteria.state_specific.us_tx import (
    at_least_30_days_since_last_rejection_for_em_removal,
    no_pending_charges,
    not_interstate_compact_in,
    special_condition_t_for_at_least_60_days,
)
from recidiviz.task_eligibility.criteria_condition import TimeDependentCriteriaCondition
from recidiviz.task_eligibility.single_task_eligibility_spans_view_builder import (
    SingleTaskEligibilitySpansBigQueryViewBuilder,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

VIEW_BUILDER = SingleTaskEligibilitySpansBigQueryViewBuilder(
    state_code=StateCode.US_TX,
    task_name="REMOVAL_FROM_ELECTRONIC_MONITORING",
    description=__doc__,
    candidate_population_view_builder=active_supervision_population.VIEW_BUILDER,
    criteria_spans_view_builders=[
        special_condition_t_for_at_least_60_days.VIEW_BUILDER,
        at_least_30_days_since_last_rejection_for_em_removal.VIEW_BUILDER,
        latest_drug_test_is_negative_or_missing.VIEW_BUILDER,
        at_least_2_months_since_most_recent_positive_drug_test.VIEW_BUILDER,
        no_supervision_violation_within_30_days.VIEW_BUILDER,
        not_interstate_compact_in.VIEW_BUILDER,
        no_pending_charges.VIEW_BUILDER,
    ],
    completion_event_builder=case_type_downgrade_from_electronic_monitoring.VIEW_BUILDER,
    almost_eligible_condition=TimeDependentCriteriaCondition(
        criteria=special_condition_t_for_at_least_60_days.VIEW_BUILDER,
        reasons_date_field="eligible_date",
        interval_length=30,
        interval_date_part=BigQueryDateInterval.DAY,
        description="Within 30 days of having special condition T for 60 uninterrupted days",
    ),
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        VIEW_BUILDER.build_and_print()
