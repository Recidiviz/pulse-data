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
"""Configured metrics for custom tasks impact metrics displayable in Looker"""

import recidiviz.aggregated_metrics.models.aggregated_metric_configurations as metric_config
from recidiviz.aggregated_metrics.models.aggregated_metric import AggregatedMetric
from recidiviz.aggregated_metrics.models.metric_population_type import (
    MetricPopulationType,
)
from recidiviz.aggregated_metrics.models.metric_unit_of_analysis_type import (
    MetricUnitOfAnalysisType,
)
from recidiviz.calculator.query.state.views.reference.compliance_task_configs import (
    COMPLIANCE_TASK_CONFIGS,
)

TASKS_ASSIGNMENT_NAMES_TO_TYPES = {
    "ALL_SUPERVISION_STATES": (
        MetricPopulationType.SUPERVISION,
        MetricUnitOfAnalysisType.ALL_STATES,
    ),
    "SUPERVISION_STATE": (
        MetricPopulationType.SUPERVISION,
        MetricUnitOfAnalysisType.STATE_CODE,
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
}

TASKS_JSON_FIELD_FILTERS_WITH_SUGGESTIONS: dict[str, list[str]] = {
    "task_name": [config.view_builder.view_id for config in COMPLIANCE_TASK_CONFIGS],
    "tasks_contact_type": [],
    "supervision_level": [],
    "case_type": [],
}


TASKS_IMPACT_LOOKER_METRICS: list[AggregatedMetric] = [
    metric_config.AVG_DAILY_POPULATION,
    metric_config.PERSON_DAYS_SUPERVISED,
    metric_config.DISTINCT_PROVISIONED_TASKS_USERS,
    metric_config.DISTINCT_REGISTERED_PROVISIONED_TASKS_USERS,
    metric_config.DISTINCT_PROVISIONED_PRIMARY_TASKS_USERS,
    metric_config.DISTINCT_REGISTERED_PRIMARY_TASKS_USERS,
    metric_config.DISTINCT_LOGGED_IN_PRIMARY_TASKS_USERS,
    metric_config.DISTINCT_ACTIVE_PRIMARY_TASKS_USERS,
    metric_config.LOGINS_PRIMARY_TASKS_USERS,
    metric_config.DISTINCT_PRIMARY_TASKS_USERS_VIEWED_HCRP,
    metric_config.DISTINCT_PRIMARY_TASKS_USERS_VIEWED_HCRP_USING_MOBILE,
    metric_config.DISTINCT_PRIMARY_TASKS_USERS_VIEWED_HCRP_REPEAT,
    metric_config.DISTINCT_PRIMARY_TASKS_USERS_SELECTED_CLIENT_IN_HCRP,
    metric_config.DISTINCT_PRIMARY_TASKS_USERS_USED_OPTIMIZE_ROUTE,
    metric_config.DISTINCT_PRIMARY_TASKS_USERS_USED_GOOGLE_MAPS_LINK,
    metric_config.DISTINCT_REGISTERED_PRIMARY_TASKS_ELIGIBLE_ROUTE_PLANNER_USERS,
    metric_config.DISTINCT_REGISTERED_PRIMARY_TASKS_ELIGIBLE_USERS_VIEWED_HCRP,
    metric_config.DISTINCT_REGISTERED_PRIMARY_TASKS_ELIGIBLE_USERS_USED_OPTIMIZE_ROUTE,
    metric_config.DISTINCT_REGISTERED_PRIMARY_TASKS_ELIGIBLE_USERS_USED_GOOGLE_MAPS_LINK,
    metric_config.AVG_DAILY_POPULATION_ASSESSMENT_REQUIRED,
    metric_config.AVG_DAILY_POPULATION_ASSESSMENT_OVERDUE,
    *metric_config.AVG_DAILY_POPULATION_ASSESSMENT_REQUIRED_BY_TYPE_METRICS,
    *metric_config.AVG_DAILY_POPULATION_ASSESSMENT_OVERDUE_BY_TYPE_METRICS,
    metric_config.CONTACT_DUE_DATES,
    metric_config.CONTACT_DUE_DATES_MET,
    metric_config.CONTACTS_ATTEMPTED,
    metric_config.CONTACTS_COMPLETED,
    metric_config.AVG_DAILY_POPULATION_CONTACT_TASKS_ELIGIBLE,
    metric_config.AVG_DAILY_POPULATION_CONTACT_TASKS_ELIGIBLE_WITH_SCHEDULED_APPOINTMENT,
    metric_config.AVG_DAILY_POPULATION_CONTACT_REQUIRED,
    metric_config.AVG_DAILY_POPULATION_CONTACT_OVERDUE,
    metric_config.DISTINCT_POPULATION_COMPLIANCE_TASK_REQUIRED,
    metric_config.DISTINCT_POPULATION_COMPLIANCE_TASK_ELIGIBLE,
    metric_config.DISTINCT_POPULATION_COMPLIANCE_TASK_OVERDUE,
    metric_config.AVG_DAILY_POPULATION_COMPLIANCE_TASK_REQUIRED,
    metric_config.AVG_DAILY_POPULATION_COMPLIANCE_TASK_ELIGIBLE,
    metric_config.AVG_DAILY_POPULATION_COMPLIANCE_TASK_OVERDUE,
    metric_config.CONTACT_DUE_DATES_MET_INCLUDED_IN_ROUTE_PLANNER,
    metric_config.CONTACT_DUE_DATES_MET_AFTER_ROUTE_PLANNER_LINK_INTERACTION,
    metric_config.CONTACT_DUE_DATES_MET_AFTER_ROUTE_PLANNER_ROUTE_OPTIMIZATION_ATTEMPT,
    metric_config.CONTACT_DUE_DATES_MET_AFTER_ROUTE_PLANNER_SURFACED,
    metric_config.CONTACTS_INCLUDED_IN_ROUTE_PLANNER,
    metric_config.CONTACTS_AFTER_ROUTE_PLANNER_SURFACED,
    metric_config.CONTACTS_AFTER_ROUTE_PLANNER_LINK_INTERACTION,
    metric_config.CONTACTS_AFTER_ROUTE_PLANNER_ROUTE_OPTIMIZATION_ATTEMPT,
    metric_config.CSAT_RESPONSES_TASKS,
    metric_config.AVG_CSAT_SCORE_TASKS,
]
