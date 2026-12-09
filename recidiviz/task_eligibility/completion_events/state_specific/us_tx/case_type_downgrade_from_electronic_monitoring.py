# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2025 Recidiviz, Inc.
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
"""Defines a view that shows withdrawals of special condition T (electronic monitoring)
for parole clients in Texas.

A withdrawal is the date a supervision period that carries T ends, when another period
starts that day and no period open that day carries T. A client can have overlapping
periods from different TDCJ releases, and T stays imposed while any of them carries
it. When supervision ends while T is still imposed, no period starts that day, so no
event is emitted; TDCJ closes open conditions the day after discharge, and that
cleanup is not a removal from electronic monitoring. A gap before the next period
also emits no event.

For example, with these supervision periods (columns abridged):

    person_id,start_date,termination_date,special_conditions
    101,2026-01-05,2026-06-10,"O.01,T"
    101,2026-06-10,2026-09-01,"O.01"
    102,2026-02-01,2026-08-15,"T"
    102,2026-08-15,2026-10-01,"T"
    103,2026-03-01,2026-07-31,"S,T"
    104,2026-04-01,2026-07-15,"O.01,T"
    104,2026-07-15,2026-07-20,""
    104,2026-07-15,2026-09-30,"O.01,T"

...this view returns one row, for person 101. Person 104's period without T comes
from a second release, and the other period that starts 2026-07-15 keeps T imposed:

    person_id,completion_event_date
    101,2026-06-10
"""
from recidiviz.calculator.query.bq_utils import nonnull_end_date_clause
from recidiviz.calculator.query.state.views.analyst_data.us_tx.us_tx_special_condition_votes_preprocessed import (
    ELECTRONIC_MONITORING_SPECIAL_CONDITION_CODE,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.ingest.views.dataset_config import NORMALIZED_STATE_DATASET
from recidiviz.task_eligibility.task_completion_event_big_query_view_builder import (
    StateSpecificTaskCompletionEventBigQueryViewBuilder,
    TaskCompletionEventType,
)
from recidiviz.task_eligibility.utils.us_tx_query_fragments import (
    us_tx_has_special_condition_clause,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

_QUERY_TEMPLATE = f"""
-- The tasks views fold special condition T into case_type and don't output it on its
-- own, so this view reads special conditions from supervision periods directly.
WITH supervision_periods AS (
    SELECT
        state_code,
        person_id,
        start_date,
        termination_date,
        {us_tx_has_special_condition_clause(ELECTRONIC_MONITORING_SPECIAL_CONDITION_CODE)} AS has_electronic_monitoring_condition,
    FROM `{{project_id}}.{{normalized_state_dataset}}.state_supervision_period`
    WHERE state_code = 'US_TX'
),
t_period_end_dates AS (
    SELECT DISTINCT
        state_code,
        person_id,
        termination_date AS t_period_end_date,
    FROM supervision_periods
    WHERE has_electronic_monitoring_condition
        AND termination_date IS NOT NULL
)
SELECT
    t_period_ends.state_code,
    t_period_ends.person_id,
    t_period_ends.t_period_end_date AS completion_event_date,
FROM t_period_end_dates t_period_ends
-- Every period open on the date the T period ends. A zero-day period is open on no
-- date, so it neither continues supervision nor keeps T imposed.
INNER JOIN supervision_periods open_periods
    ON open_periods.state_code = t_period_ends.state_code
    AND open_periods.person_id = t_period_ends.person_id
    AND open_periods.start_date <= t_period_ends.t_period_end_date
    AND t_period_ends.t_period_end_date < {nonnull_end_date_clause("open_periods.termination_date")}
GROUP BY t_period_ends.state_code, t_period_ends.person_id, t_period_ends.t_period_end_date
HAVING LOGICAL_OR(open_periods.start_date = t_period_ends.t_period_end_date)
    AND NOT LOGICAL_OR(open_periods.has_electronic_monitoring_condition)
"""

VIEW_BUILDER: StateSpecificTaskCompletionEventBigQueryViewBuilder = StateSpecificTaskCompletionEventBigQueryViewBuilder(
    state_code=StateCode.US_TX,
    completion_event_type=TaskCompletionEventType.CASE_TYPE_DOWNGRADE_FROM_ELECTRONIC_MONITORING,
    description=__doc__,
    completion_event_query_template=_QUERY_TEMPLATE,
    normalized_state_dataset=NORMALIZED_STATE_DATASET,
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        VIEW_BUILDER.build_and_print()
