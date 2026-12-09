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
"""Defines a view that shows when a subsequent (non-intake) classification review has
occurred for someone in Michigan, under the 2026 classification policy. Someone's first
classification in a state prison custody stay also counts once they have been in the
stay at least 4 months, since by then they are due for an annual classification review
rather than an initial one. Only screens finalized in the Recidiviz Workflows tool
(initial_2026_policy and review_2026_policy) count, since those are the screens made
under the 2026 policy. Initial screens are included because a first classification
after 4 months completes the annual review.
"""
from recidiviz.calculator.query.state.views.classification.classification_assessment_events.us_mi import (
    initial_2026_policy,
    review_2026_policy,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.task_eligibility.criteria.general.in_state_prison_custody_at_least_4_months import (
    MIN_MONTHS_IN_STATE_PRISON_CUSTODY,
)
from recidiviz.task_eligibility.task_completion_event_big_query_view_builder import (
    StateSpecificTaskCompletionEventBigQueryViewBuilder,
)
from recidiviz.task_eligibility.utils.general_completion_event_builders import (
    non_intake_classification_decision_completed_view_builder,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

VIEW_BUILDER: StateSpecificTaskCompletionEventBigQueryViewBuilder = non_intake_classification_decision_completed_view_builder(
    state_code=StateCode.US_MI,
    description=__doc__,
    # The initial classification review ends once someone reaches this many months
    # in custody (see initial_classification_review_2026_policy).
    intake_window_months=MIN_MONTHS_IN_STATE_PRISON_CUSTODY,
    additional_where_clause=(
        "c.assessment_instrument IN ("
        f"'{initial_2026_policy.VIEW_BUILDER.assessment_instrument}', "
        f"'{review_2026_policy.VIEW_BUILDER.assessment_instrument}')"
    ),
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        VIEW_BUILDER.build_and_print()
