# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2024 Recidiviz, Inc.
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
"""Constants related to source table datasets that contain tables that are managed
outside of our standard table update process (e.g. via Terraform or via an external
process that writes to BQ).
"""
from recidiviz.calculator.query.state.dataset_config import (
    AUTH0_EVENTS,
    AUTH0_PROD_ACTION_LOGS,
    CASE_PLANNING_PRODUCTION_DATASET,
    EXPORT_ARCHIVES_DATASET,
    JII_AUTH0_PROD_SEGMENT_DATASET,
    JII_BACKEND_PRODUCTION_SEGMENT_METRICS,
    JII_FRONTEND_PROD_SEGMENT_DATASET,
    MEETINGS_APP_SEGMENT_DATASET,
    PUBLIC_PATHWAYS_PRODUCTION_SEGMENT_DATASET,
    PULSE_DASHBOARD_SEGMENT_DATASET,
    SENDGRID_EMAIL_DATA_DATASET,
    US_CO_PB_PUBLIC_CALENDAR_PRODUCTION_SEGMENT_DATASET,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.validation.views.dataset_config import (
    validation_oneoff_dataset_for_state,
)

ALL_BILLING_DATA_DATASET: str = "all_billing_data"

US_CO_EDOVO_PRE_API_COURSE_COMPLETIONS_DATA: str = (
    "us_co_edovo_pre_api_course_completions_data"
)

# Views that are updated via a Terraform-configured transfer job defined in the recidiviz-dashboards repo
JII_TEXTING_DASHBOARDS_DB_US_TX: str = "jii_texting_dashboards_db_us_tx"

JII_TEXTING_DASHBOARDS_DB_US_IX: str = "jii_texting_dashboards_db_us_ix"

MEETINGS_DASHBOARDS_DB_US_AZ: str = "meetings_dashboards_db_us_az"

MEETINGS_DASHBOARDS_DB_US_CO: str = "meetings_dashboards_db_us_co"

MEETINGS_DASHBOARDS_DB_US_IX: str = "meetings_dashboards_db_us_ix"

MEETINGS_DASHBOARDS_DB_US_NC: str = "meetings_dashboards_db_us_nc"

MEETINGS_DASHBOARDS_DB_US_ND: str = "meetings_dashboards_db_us_nd"

MEETINGS_DASHBOARDS_DB_US_NE: str = "meetings_dashboards_db_us_ne"

MEETINGS_DASHBOARDS_DB_US_TN: str = "meetings_dashboards_db_us_tn"

VALIDATION_ONEOFF_DATASETS_TO_DESCRIPTIONS = {
    validation_oneoff_dataset_for_state(state_code): (
        f"Contains one-off validation data provided directed by "
        f"{StateCode.get_state(state_code)}."
    )
    for state_code in [
        StateCode.US_IX,
        StateCode.US_ME,
        StateCode.US_MO,
        StateCode.US_ND,
        StateCode.US_PA,
        StateCode.US_TN,
    ]
}

EXTERNALLY_MANAGED_DATASETS_TO_DESCRIPTIONS = {
    **VALIDATION_ONEOFF_DATASETS_TO_DESCRIPTIONS,
    AUTH0_EVENTS: "Stores legacy events logged from Auth0 actions via Segment",
    AUTH0_PROD_ACTION_LOGS: "Stores events logged from Auth0 actions via Segment",
    CASE_PLANNING_PRODUCTION_DATASET: "Stores case planning analytics events logged via Segment",
    EXPORT_ARCHIVES_DATASET: (
        "Contains tables that archive the contents of daily exports."
    ),
    MEETINGS_APP_SEGMENT_DATASET: (
        "Stores events logged from the Meetings app via Segment."
    ),
    US_CO_EDOVO_PRE_API_COURSE_COMPLETIONS_DATA: (
        "Stores CO Edovo course completions recorded before the Edovo API feed "
        "began, loaded manually from a CSV."
    ),
    PUBLIC_PATHWAYS_PRODUCTION_SEGMENT_DATASET: (
        "Stores events logged from public-pathways via Segment."
    ),
    PULSE_DASHBOARD_SEGMENT_DATASET: (
        "Stores events logged from pulse-dashboard via Segment."
    ),
    US_CO_PB_PUBLIC_CALENDAR_PRODUCTION_SEGMENT_DATASET: (
        "Stores page views logged from Colorado's public Parole Board calendar site "
        "via Segment."
    ),
    SENDGRID_EMAIL_DATA_DATASET: (
        "Stores the output of email activity data from Sendgrid."
    ),
    ALL_BILLING_DATA_DATASET: "Stores information about our GCP cloud costs",
    JII_AUTH0_PROD_SEGMENT_DATASET: "Stores auth0 events logged from JII Tablet App via Segment",
    JII_BACKEND_PRODUCTION_SEGMENT_METRICS: "Stores backend usage events logged from JII Tablet App via Segment",
    JII_FRONTEND_PROD_SEGMENT_DATASET: "Stores frontend pageview events logged from JII Tablet App via Segment",
    JII_TEXTING_DASHBOARDS_DB_US_TX: "Stores JII Texting dashboard data for Texas.",
    JII_TEXTING_DASHBOARDS_DB_US_IX: "Stores JII Texting dashboard data for Idaho.",
    MEETINGS_DASHBOARDS_DB_US_AZ: "Stores Meetings product data for Arizona.",
    MEETINGS_DASHBOARDS_DB_US_CO: "Stores Meetings product data for Colorado.",
    MEETINGS_DASHBOARDS_DB_US_IX: "Stores Meetings product data for Idaho.",
    MEETINGS_DASHBOARDS_DB_US_NC: "Stores Meetings product data for North Carolina.",
    MEETINGS_DASHBOARDS_DB_US_ND: "Stores Meetings product data for North Dakota.",
    MEETINGS_DASHBOARDS_DB_US_NE: "Stores Meetings product data for Nebraska.",
    MEETINGS_DASHBOARDS_DB_US_TN: "Stores Meetings product data for Tennessee.",
}
