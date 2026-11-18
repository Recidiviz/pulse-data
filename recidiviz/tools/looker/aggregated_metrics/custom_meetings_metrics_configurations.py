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
"""Configured metrics for custom Meetings impact metrics displayable in Looker"""

import recidiviz.aggregated_metrics.models.aggregated_metric_configurations as metric_config
from recidiviz.aggregated_metrics.models.aggregated_metric import AggregatedMetric
from recidiviz.aggregated_metrics.models.metric_population_type import (
    MetricPopulationType,
)
from recidiviz.aggregated_metrics.models.metric_unit_of_analysis_type import (
    MetricUnitOfAnalysisType,
)
from recidiviz.common.constants.auth import RosterPredefinedRoles
from recidiviz.common.str_field_utils import snake_to_title

MEETINGS_ASSIGNMENT_NAMES_TO_TYPES = {
    "ALL_STATES": (
        MetricPopulationType.JUSTICE_INVOLVED,
        MetricUnitOfAnalysisType.ALL_STATES,
    ),
    "ALL_SUPERVISION_STATES": (
        MetricPopulationType.SUPERVISION,
        MetricUnitOfAnalysisType.ALL_STATES,
    ),
    "ALL_INCARCERATION_STATES": (
        MetricPopulationType.INCARCERATION,
        MetricUnitOfAnalysisType.ALL_STATES,
    ),
    "JUSTICE_INVOLVED_STATE": (
        MetricPopulationType.JUSTICE_INVOLVED,
        MetricUnitOfAnalysisType.STATE_CODE,
    ),
    "JUSTICE_INVOLVED_LOCATION": (
        MetricPopulationType.JUSTICE_INVOLVED,
        MetricUnitOfAnalysisType.LOCATION,
    ),
    "SUPERVISION_DISTRICT": (
        MetricPopulationType.SUPERVISION,
        MetricUnitOfAnalysisType.SUPERVISION_DISTRICT,
    ),
    "SUPERVISION_OFFICE": (
        MetricPopulationType.SUPERVISION,
        MetricUnitOfAnalysisType.SUPERVISION_OFFICE,
    ),
    "SUPERVISION_UNIT_SUPERVISOR": (
        MetricPopulationType.SUPERVISION,
        MetricUnitOfAnalysisType.SUPERVISION_UNIT,
    ),
    "SUPERVISION_OFFICER": (
        MetricPopulationType.SUPERVISION,
        MetricUnitOfAnalysisType.SUPERVISION_OFFICER,
    ),
    "INCARCERATION_FACILITY": (
        MetricPopulationType.INCARCERATION,
        MetricUnitOfAnalysisType.FACILITY,
    ),
    "INCARCERATION_FACILITY_COUNSELOR": (
        MetricPopulationType.INCARCERATION,
        MetricUnitOfAnalysisType.FACILITY_COUNSELOR,
    ),
    "GLOBAL_PROVISIONED_USER": (
        MetricPopulationType.JUSTICE_INVOLVED,
        MetricUnitOfAnalysisType.GLOBAL_PROVISIONED_USER,
    ),
}

MEETINGS_JSON_FIELD_FILTERS_WITH_SUGGESTIONS = {
    "system_type": ["Incarceration", "Supervision"],
    "prioritized_role": sorted(
        snake_to_title(role.value) for role in RosterPredefinedRoles
    ),
}

MEETINGS_IMPACT_LOOKER_METRICS: list[AggregatedMetric] = [
    metric_config.AVG_DAILY_POPULATION,
    metric_config.DISTINCT_PROVISIONED_MEETINGS_USERS,
    metric_config.DISTINCT_REGISTERED_MEETINGS_USERS,
    metric_config.DISTINCT_LOGGED_IN_MEETINGS_USERS,
    metric_config.DISTINCT_ACTIVE_MEETINGS_USERS,
    metric_config.MEETINGS_STARTED,
    metric_config.MEETINGS_COMPLETED,
    metric_config.CSAT_RESPONSES_MEETINGS,
    metric_config.AVG_CSAT_SCORE_MEETINGS,
]
