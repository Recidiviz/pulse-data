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
"""Defines a view that shows custody level upgrades in MI made under the 2026
classification policy, dated on the security screen that led to them. A screen counts
when it was finalized in the Recidiviz Workflows tool, is the resident's latest screen
before an upgrade, and came no more than 45 days before that upgrade.
"""
from recidiviz.task_eligibility.task_completion_event_big_query_view_builder import (
    StateSpecificTaskCompletionEventBigQueryViewBuilder,
    TaskCompletionEventType,
)
from recidiviz.task_eligibility.utils.us_mi_classification_completion_event_builders import (
    custody_level_change_2026_policy_completed_view_builder,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

VIEW_BUILDER: StateSpecificTaskCompletionEventBigQueryViewBuilder = (
    custody_level_change_2026_policy_completed_view_builder(
        description=__doc__,
        completion_event_type=TaskCompletionEventType.CUSTODY_LEVEL_UPGRADE_2026_POLICY,
        custody_change_column="custody_upgrade",
    )
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        VIEW_BUILDER.build_and_print()
