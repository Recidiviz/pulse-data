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
# ============================================================================
"""Builders for US_MI completion events that fire on custody level changes made under
the 2026 classification policy.
"""
from recidiviz.calculator.query.state import dataset_config
from recidiviz.calculator.query.state.views.classification.all_classification_assessment_events import (
    state_classification_assessment_events_query,
)
from recidiviz.calculator.query.state.views.classification.classification_assessment_events.us_mi import (
    initial_2026_policy,
    review_2026_policy,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.task_eligibility.task_completion_event_big_query_view_builder import (
    StateSpecificTaskCompletionEventBigQueryViewBuilder,
    TaskCompletionEventType,
)
from recidiviz.utils.string_formatting import fix_indent

_2026_POLICY_ASSESSMENT_INSTRUMENTS = [
    initial_2026_policy.VIEW_BUILDER.assessment_instrument,
    review_2026_policy.VIEW_BUILDER.assessment_instrument,
]

# A custody change more than this many days after a 2026 policy screen is not credited
# to that screen, since a move that late more likely follows from something else.
_MAX_DAYS_FROM_2026_POLICY_SCREEN_TO_CUSTODY_CHANGE = 45


def custody_level_change_2026_policy_completed_view_builder(
    *,
    description: str,
    completion_event_type: TaskCompletionEventType,
    custody_change_column: str,
) -> StateSpecificTaskCompletionEventBigQueryViewBuilder:
    """Returns a US_MI completion event dated on each 2026 classification policy
    screen that is the resident's latest security screen before a custody level change
    within 45 days of it.

    The event is dated on the screen, not the move, because the 2026 policy custody
    level change tasks end eligibility on the screen date; an event on the later move
    date would never fall on an eligible span's end.

    For example, with custody_change_column="custody_downgrade", a resident with these
    screens and custody level downgrades (some columns abridged):

        assessment_date,assessment_instrument
        2026-03-02,REVIEW
        2026-12-09,REVIEW_2026_POLICY
        2027-02-01,REVIEW_2026_POLICY

        custody downgrade start_date
        2026-03-20
        2026-12-15
        2026-12-22
        2027-04-10

    gets one completion event, on 2026-12-09. The 2026-12-15 and 2026-12-22 downgrades
    both follow the 2026-12-09 screen, which yields a single event. The 2026-03-20
    downgrade followed a pre-2026-policy screen, and the 2027-04-10 downgrade came 68
    days after its screen, so neither counts. When a 2026 policy screen and a
    pre-2026-policy screen share the latest date, the 2026 policy screen counts.

    Args:
        description: Description of the completion event, passed through to the view
            builder.
        completion_event_type: The completion event type of the returned view.
        custody_change_column: The custody_level_sessions column that is 1 on the
            sessions starting with the change to count, e.g. custody_upgrade.
    """
    instruments_str = ", ".join(
        f"'{instrument}'" for instrument in _2026_POLICY_ASSESSMENT_INSTRUMENTS
    )
    query_template = f"""
WITH custody_level_changes AS (
    SELECT
        state_code,
        person_id,
        start_date AS custody_change_date,
    FROM `{{project_id}}.{{sessions_dataset}}.custody_level_sessions_materialized`
    WHERE state_code = "{StateCode.US_MI.value}"
        AND {custody_change_column} = 1
),
latest_assessment_before_change AS (
    SELECT
        changes.state_code,
        changes.person_id,
        changes.custody_change_date,
        assessments.assessment_date,
        assessments.assessment_instrument,
    FROM custody_level_changes changes
    INNER JOIN (
{fix_indent(state_classification_assessment_events_query(state_code=StateCode.US_MI), indent_level=8)}
    ) assessments
        ON changes.state_code = assessments.state_code
        AND changes.person_id = assessments.person_id
        AND assessments.assessment_date <= changes.custody_change_date
    -- A Recidiviz Workflows screen can arrive alongside a COMS record of the same
    -- screen on the same day, so a 2026 policy screen wins a same-day tie.
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY changes.person_id, changes.custody_change_date
        ORDER BY
            assessments.assessment_date DESC,
            assessments.assessment_instrument IN ({instruments_str}) DESC,
            assessments.assessment_id DESC
    ) = 1
)
SELECT DISTINCT
    state_code,
    person_id,
    assessment_date AS completion_event_date,
FROM latest_assessment_before_change
WHERE assessment_instrument IN ({instruments_str})
    AND custody_change_date <= DATE_ADD(
        assessment_date,
        INTERVAL {_MAX_DAYS_FROM_2026_POLICY_SCREEN_TO_CUSTODY_CHANGE} DAY
    )
"""
    return StateSpecificTaskCompletionEventBigQueryViewBuilder(
        state_code=StateCode.US_MI,
        completion_event_type=completion_event_type,
        description=description,
        completion_event_query_template=fix_indent(query_template, indent_level=0),
        sessions_dataset=dataset_config.SESSIONS_DATASET,
    )
