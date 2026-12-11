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
# ============================================================================
"""Enum representing a type of product or product component that may have its own set of
tool features and/or functionality."""
from enum import Enum
from typing import List, Optional

from recidiviz.big_query.big_query_view_column import BigQueryViewColumn, String
from recidiviz.common.constants.auth import RosterPredefinedRoles
from recidiviz.common.constants.states import StateCode
from recidiviz.common.str_field_utils import snake_to_camel, snake_to_title

# Path segment identifying the Case Planning Assistant "reentry assessment" surface
# embedded in the JII opportunities app. US_NE residents currently use CPA here (the
# only state so far), while the rest of the opportunities app is the JII opportunities
# app product.
REENTRY_ASSESSMENT_PATH = "/reentry-assessment"

# Every host the public pathways dashboard is served from, mapped to the state each
# one serves. Public visitors are unauthenticated, so the host is the only signal for
# which state a page view belongs to. Onboarding a new public dashboard domain only
# requires adding an entry here.
PUBLIC_PATHWAYS_HOST_TO_STATE_CODE: dict[str, StateCode] = {
    # US_NY is the only state on pathways.recidiviz.org. Once a second state launches
    # there, this host no longer identifies a state on its own.
    "pathways.recidiviz.org": StateCode.US_NY,
    "dashboards.doccs.ny.gov": StateCode.US_NY,
}

# Every host Colorado's public Parole Board calendar site counts page views on. The
# site's Firebase host (us-co-pb-public-calendar-prod.web.app) is left out because
# the calendar's data doesn't load there in production, so a page view on it is not a
# visit to the calendar.
PAROLE_BOARD_PUBLIC_CALENDAR_SITE_HOST_TO_STATE_CODE: dict[str, StateCode] = {
    "us-co-pb-public-calendar.recidiviz.org": StateCode.US_CO,
}

PAROLE_BOARD_PAGE_TYPE_DOCKET = "DOCKET"
PAROLE_BOARD_PAGE_TYPE_CASE_PROFILE = "CASE_PROFILE"
PAROLE_BOARD_PAGE_TYPE_RESIDENTS = "RESIDENTS"

_PAROLE_BOARD_PAGE_TYPE_TO_PATH_REGEX: dict[str, str] = {
    PAROLE_BOARD_PAGE_TYPE_DOCKET: r"^/parole/docket",
    PAROLE_BOARD_PAGE_TYPE_CASE_PROFILE: r"^/parole/case/",
    PAROLE_BOARD_PAGE_TYPE_RESIDENTS: r"^/parole/residents",
}


def parole_board_page_type_query_fragment(
    context_page_path_col_name: str = "context_page_path",
) -> str:
    """Returns a SQL expression for which parole board page a path is on, such as
    "CASE_PROFILE" for /parole/case/04cdMNNM0w1Duulm. Paths outside the parole board
    produce NULL.
    """
    when_clauses = " ".join(
        f"WHEN REGEXP_CONTAINS({context_page_path_col_name}, r'{path_regex}') "
        f"THEN '{page_type}'"
        for page_type, path_regex in _PAROLE_BOARD_PAGE_TYPE_TO_PATH_REGEX.items()
    )
    return f"CASE {when_clauses} END"


PUBLIC_ACCESS_ANONYMOUS_ID_COLUMN = String(
    name="anonymous_id",
    description="Segment's per-browser identifier for an unauthenticated visitor. Only "
    "populated for events from public access products, where it is the only way to "
    "count distinct visitors.",
    mode="NULLABLE",
)


def public_access_state_code_from_host_query_fragment(
    product_types: list["ProductType"],
    context_page_url_col_name: str = "context_page_url",
) -> str:
    """Returns a SQL expression for the state code of an event from the given public
    access products, looked up from the host in its page URL. Hosts that none of the
    products is served from produce NULL.
    """
    host_to_state_code = {
        host: state_code
        for product_type in product_types
        for host, state_code in product_type.public_access_host_to_state_code.items()
    }
    when_clauses = " ".join(
        f"WHEN '{host}' THEN '{state_code.value}'"
        for host, state_code in sorted(host_to_state_code.items())
    )
    # RTRIM strips the trailing root dot some browsers include in the host.
    return f"CASE RTRIM(NET.HOST({context_page_url_col_name}), '.') {when_clauses} END"


def _url_bases_for_hosts(hosts: list[str]) -> list[str]:
    """Returns the base URL of each host, with and without the trailing root dot some
    browsers include in the fully qualified host (e.g. "dashboards.doccs.ny.gov.")."""
    return [
        url_base
        for host in hosts
        for url_base in (f"https://{host}", f"https://{host}.")
    ]


class ProductType(Enum):
    """
    Represents a type of product or product component that may have its own set of
    features and/or functionality. Each product type is associated with a specific
    context page keyword and can be associated with a subset of Segment events.

    If changing the values of this enum, note that the name of the table that unions
    together all usage events for a given product type is derived from the value of
    the enum, e.g., `all_workflows_segment_events`. Generally we would not change the values of this enum,
    but rather add new values for new product types, unless it is helpful to break
    up impact tracking (Looker, leadership reports, etc.) for a new sub-component of an
    existing product.
    """

    CASE_NOTE_SEARCH = "CASE_NOTE_SEARCH"
    CASE_PLANNING_ASSISTANT = "CASE_PLANNING_ASSISTANT"
    CLIENT_PAGE = "CLIENT_PAGE"
    DISTRICT_DIRECTOR_DASHBOARD = "DISTRICT_DIRECTOR_DASHBOARD"
    JII_OPPORTUNITIES_APP = "JII_OPPORTUNITIES_APP"
    LANTERN = "LANTERN"
    MILESTONES = "MILESTONES"
    PAROLE_BOARD = "PAROLE_BOARD"
    PAROLE_BOARD_PUBLIC_CALENDAR = "PAROLE_BOARD_PUBLIC_CALENDAR"
    PAROLE_BOARD_PUBLIC_CALENDAR_SITE = "PAROLE_BOARD_PUBLIC_CALENDAR_SITE"
    PATHWAYS = "PATHWAYS"
    PUBLIC_PATHWAYS = "PUBLIC_PATHWAYS"
    PSI_CASE_INSIGHTS = "PSI_CASE_INSIGHTS"
    SENTENCING_ASSESSMENT_REPORT = "SENTENCING_ASSESSMENT_REPORT"
    ROUTE_PLANNER = "ROUTE_PLANNER"
    SUPERVISOR_HOMEPAGE_LAST_LOGIN_MODULE = "SUPERVISOR_HOMEPAGE_LAST_LOGIN_MODULE"
    SUPERVISOR_HOMEPAGE_OUTCOMES_MODULE = "SUPERVISOR_HOMEPAGE_OUTCOMES_MODULE"
    SUPERVISOR_HOMEPAGE_OPPORTUNITIES_MODULE = (
        "SUPERVISOR_HOMEPAGE_OPPORTUNITIES_MODULE"
    )
    SUPERVISOR_HOMEPAGE_OPERATIONS_MODULE = "SUPERVISOR_HOMEPAGE_OPERATIONS_MODULE"
    MEETINGS = "MEETINGS"
    TASKS = "TASKS"
    VITALS = "VITALS"
    WORKFLOWS = "WORKFLOWS"

    @property
    def url_bases(self) -> list[str]:
        """Returns the base URLs this product type is served from. Most products
        have a single host; the JII opportunities app is served from multiple
        vendor-hosted tablet domains in addition to its web app, and public pathways
        is also served from state partner domains. PAROLE_BOARD_PUBLIC_CALENDAR is the
        calendar's editing tool inside the staff dashboard, while
        PAROLE_BOARD_PUBLIC_CALENDAR_SITE is the public site that shows what the
        editors publish, on its own host."""
        if self is ProductType.CASE_PLANNING_ASSISTANT:
            return ["https://plan.recidiviz.org"]
        if self is ProductType.JII_OPPORTUNITIES_APP:
            return [
                "https://opportunities.app",
                "https://opportunities.edovo.com",
            ]
        if self is ProductType.MEETINGS:
            return ["https://meet.recidiviz.org"]
        if self.is_public_access:
            return _url_bases_for_hosts(list(self.public_access_host_to_state_code))
        return ["https://dashboard.recidiviz.org"]

    @property
    def public_access_host_to_state_code(self) -> dict[str, StateCode]:
        """Returns every host this public access product is served from, mapped to the
        state each host serves. Products that require a login have no such hosts."""
        if self is ProductType.PUBLIC_PATHWAYS:
            return PUBLIC_PATHWAYS_HOST_TO_STATE_CODE
        if self is ProductType.PAROLE_BOARD_PUBLIC_CALENDAR_SITE:
            return PAROLE_BOARD_PUBLIC_CALENDAR_SITE_HOST_TO_STATE_CODE
        return {}

    @property
    def pretty_name(self) -> str:
        return self.value.lower()

    @property
    def display_name(self) -> str:
        return snake_to_title(self.value)

    def is_primary_pages_product_type(self) -> bool:
        """Returns True if `pages` page view events based on context page filtering
        should be attributable to this product type. For example, if a page view occurs
        on the `/workflows` context page, we want to attribute this to the WORKFLOWS
        tool rather than the CASE_NOTE_SEARCH tool.
        If more than one of the products in the list that returns True have overlapping
        regex, then pages will be attributed to the first product in the conditional
        returned by `context_page_filter_query_fragment`."""
        if self in [
            ProductType.CASE_PLANNING_ASSISTANT,
            ProductType.CLIENT_PAGE,
            ProductType.DISTRICT_DIRECTOR_DASHBOARD,
            ProductType.JII_OPPORTUNITIES_APP,
            ProductType.LANTERN,
            ProductType.MEETINGS,
            ProductType.MILESTONES,
            ProductType.PAROLE_BOARD,
            ProductType.PAROLE_BOARD_PUBLIC_CALENDAR,
            ProductType.PAROLE_BOARD_PUBLIC_CALENDAR_SITE,
            ProductType.PATHWAYS,
            ProductType.PUBLIC_PATHWAYS,
            ProductType.PSI_CASE_INSIGHTS,
            ProductType.SENTENCING_ASSESSMENT_REPORT,
            ProductType.SUPERVISOR_HOMEPAGE_OPPORTUNITIES_MODULE,
            ProductType.TASKS,
            ProductType.ROUTE_PLANNER,
            ProductType.WORKFLOWS,
            ProductType.VITALS,
        ]:
            return True
        if self in [
            ProductType.CASE_NOTE_SEARCH,
            ProductType.SUPERVISOR_HOMEPAGE_OPERATIONS_MODULE,
            ProductType.SUPERVISOR_HOMEPAGE_OUTCOMES_MODULE,
            ProductType.SUPERVISOR_HOMEPAGE_LAST_LOGIN_MODULE,
        ]:
            return False
        raise ValueError(
            f"No configuration for `is_primary_pages_product_type` for product type: {self}"
        )

    def url_base_filter(
        self, context_page_url_col_name: str = "context_page_url"
    ) -> str:
        """Returns a SQL predicate matching URLs served on any of this product's hosts,
        with no path-based narrowing."""
        return (
            "("
            + " OR ".join(
                f"{context_page_url_col_name} LIKE '{url_base}/%'"
                for url_base in self.url_bases
            )
            + ")"
        )

    def context_page_filter_query_fragment(
        self, context_page_url_col_name: str = "context_page_url"
    ) -> str:
        """Returns the query fragment that identifies the Segment event url paths
        associated with a given product type. Since some segment events are shared across
        multiple product surfaces, we use the url and context page keyword to further filter
        Segment events by product type based on where they were triggered in the UI."""

        # Ensure the URL is served on one of this product's hosts.
        url_base_check = self.url_base_filter(context_page_url_col_name)

        # Path-based filtering for each product type
        if self == ProductType.CASE_NOTE_SEARCH:
            path_filter = f"REGEXP_CONTAINS({context_page_url_col_name}, r'/workflows')"
        elif self == ProductType.DISTRICT_DIRECTOR_DASHBOARD:
            path_filter = f"REGEXP_CONTAINS({context_page_url_col_name}, r'/directorDashboard/supervision')"
        elif self == ProductType.CASE_PLANNING_ASSISTANT:
            # Staff use CPA across all of plan.recidiviz.org; residents use CPA via the
            # reentry assessment surface embedded in the JII opportunities app.
            reentry_assessment_on_jii_app = (
                f"{ProductType.JII_OPPORTUNITIES_APP.url_base_filter(context_page_url_col_name)} "
                f"AND REGEXP_CONTAINS({context_page_url_col_name}, r'{REENTRY_ASSESSMENT_PATH}')"
            )
            return f"({url_base_check}) OR ({reentry_assessment_on_jii_app})"
        elif self == ProductType.JII_OPPORTUNITIES_APP:
            # The reentry assessment surface is the Case Planning Assistant embedded in
            # the opportunities app; it is attributed to CPA, not the opportunities app.
            return (
                f"{url_base_check} "
                f"AND NOT REGEXP_CONTAINS({context_page_url_col_name}, r'{REENTRY_ASSESSMENT_PATH}')"
            )
        elif self == ProductType.MEETINGS:
            # No additional path filtering needed - just the url_base check
            return url_base_check
        elif self == ProductType.CLIENT_PAGE:
            path_filter = f"REGEXP_CONTAINS({context_page_url_col_name}, r'/workflows/client|/workflows/residents')"
        elif self == ProductType.MILESTONES:
            path_filter = f"REGEXP_CONTAINS({context_page_url_col_name}, r'/workflows/milestones')"
        elif self == ProductType.PAROLE_BOARD:
            # The public calendar under /parole/public-calendar is its own product,
            # PAROLE_BOARD_PUBLIC_CALENDAR.
            path_filter = (
                f"REGEXP_CONTAINS({context_page_url_col_name}, r'://[^/]+/parole/') "
                f"AND NOT REGEXP_CONTAINS({context_page_url_col_name}, r'://[^/]+/parole/public-calendar')"
            )
        elif self == ProductType.PAROLE_BOARD_PUBLIC_CALENDAR:
            path_filter = f"REGEXP_CONTAINS({context_page_url_col_name}, r'://[^/]+/parole/public-calendar')"
        elif self == ProductType.PATHWAYS:
            path_filter = f"REGEXP_CONTAINS({context_page_url_col_name}, r'/system')"
        elif self in (
            ProductType.PUBLIC_PATHWAYS,
            ProductType.PAROLE_BOARD_PUBLIC_CALENDAR_SITE,
        ):
            # No additional path filtering needed - just the url_base check
            return url_base_check
        elif self == ProductType.PSI_CASE_INSIGHTS:
            path_filter = f"REGEXP_CONTAINS({context_page_url_col_name}, r'/psi')"
        elif self == ProductType.SENTENCING_ASSESSMENT_REPORT:
            path_filter = f"REGEXP_CONTAINS({context_page_url_col_name}, r'/sar')"
        elif self == ProductType.SUPERVISOR_HOMEPAGE_LAST_LOGIN_MODULE:
            path_filter = f"REGEXP_CONTAINS({context_page_url_col_name}, r'/insights')"
        elif self == ProductType.SUPERVISOR_HOMEPAGE_OUTCOMES_MODULE:
            path_filter = f"REGEXP_CONTAINS({context_page_url_col_name}, r'/insights')"
        elif self == ProductType.SUPERVISOR_HOMEPAGE_OPPORTUNITIES_MODULE:
            path_filter = f"REGEXP_CONTAINS({context_page_url_col_name}, r'/insights')"
        elif self == ProductType.SUPERVISOR_HOMEPAGE_OPERATIONS_MODULE:
            path_filter = f"REGEXP_CONTAINS({context_page_url_col_name}, r'/insights')"
        elif self == ProductType.ROUTE_PLANNER:
            path_filter = f"REGEXP_CONTAINS({context_page_url_col_name}, r'/workflows/tasks/route-planner') "
        elif self == ProductType.TASKS:
            path_filter = (
                f"REGEXP_CONTAINS({context_page_url_col_name}, r'/workflows/tasks')"
                f"AND NOT REGEXP_CONTAINS({context_page_url_col_name}, r'/workflows/tasks/route-planner')"
            )
        elif self == ProductType.WORKFLOWS:
            path_filter = (
                f"REGEXP_CONTAINS({context_page_url_col_name}, r'/workflows') "
                f"AND NOT REGEXP_CONTAINS({context_page_url_col_name}, r'/workflows/(clients|residents|milestones|tasks)')"
            )
        elif self == ProductType.VITALS:
            path_filter = f"REGEXP_CONTAINS({context_page_url_col_name}, r'/operations|/methodology/operations')"
        elif self == ProductType.LANTERN:
            path_filter = (
                f"REGEXP_CONTAINS({context_page_url_col_name}, r'/revocations')"
            )
        else:
            raise ValueError(f"Unknown context page filter for product type: {self}")

        # Combine url_base check with path filter
        return f"({url_base_check}) AND ({path_filter})"

    @property
    def columns_to_include_in_unioned_segment_view(self) -> list[BigQueryViewColumn]:
        """Returns any additional attribute columns that should be included in the
        unioned Segment view for this product type.
        """
        if self in [
            ProductType.WORKFLOWS,
            ProductType.SUPERVISOR_HOMEPAGE_OPPORTUNITIES_MODULE,
            ProductType.CLIENT_PAGE,
            ProductType.TASKS,
        ]:
            return [
                String(
                    name="opportunity_type",
                    description="The Workflows opportunity associated with this event (e.g usIdEarnedDischarge, usNdEarlyTermination, usMeWorkRelease, etc)",
                    mode="NULLABLE",
                )
            ]
        if self is ProductType.JII_OPPORTUNITIES_APP:
            return [
                String(
                    name="program_id",
                    description="For program catalog events, the identifier of the "
                    "program the event is about. Null in US_AR, which does not assign "
                    "program IDs.",
                    mode="NULLABLE",
                ),
                String(
                    name="title",
                    description="For program catalog events, the title of the program "
                    "the event is about. This is the only program identifier available "
                    "in US_AR.",
                    mode="NULLABLE",
                ),
            ]
        if self is ProductType.ROUTE_PLANNER:
            return [
                String(
                    name="context_user_agent",
                    description="The user agent string of the browser/device that triggered the event, used to determine whether Route Planner usage occurred on mobile.",
                    mode="NULLABLE",
                )
            ]
        if self.is_public_access:
            return [PUBLIC_ACCESS_ANONYMOUS_ID_COLUMN]
        return []

    @property
    def supported_states(self) -> list[StateCode] | None:
        """Returns the list of states that support this product type. If None, this
        product is ungated for all states."""
        if self == ProductType.MILESTONES:
            return [StateCode.US_CA]
        if self == ProductType.PAROLE_BOARD:
            # The product roster stores Idaho as US_ID.
            return [StateCode.US_CO, StateCode.US_ID]
        return None

    @property
    def auth_routes(self) -> list[str]:
        """Returns the routes that should be used to identify users who are provisioned
        to access this product type via auth tables. All routes should be in snake_case.
        """

        if self == ProductType.CASE_PLANNING_ASSISTANT:
            return ["cpa"]
        if self == ProductType.DISTRICT_DIRECTOR_DASHBOARD:
            return ["director_dashboard"]
        if self == ProductType.CLIENT_PAGE:
            return [
                "workflows",
                "workflows_supervision",
                "workflows_facilities",
                "tasks",
            ]
        if self == ProductType.LANTERN:
            return ["lantern"]
        if self == ProductType.MEETINGS:
            return ["meetings_supervision", "meetings_facilities"]
        if self == ProductType.MILESTONES:
            return ["workflows", "workflows_supervision"]
        if self == ProductType.PAROLE_BOARD:
            return ["parole"]
        if self == ProductType.PAROLE_BOARD_PUBLIC_CALENDAR:
            return ["parole_public_calendar"]
        if self == ProductType.PATHWAYS:
            return [
                "system_liberty_to_prison",
                "system_prison",
                "system_prison_to_supervision",
                "system_supervision",
                "system_supervision_to_prison",
                "system_supervision_to_liberty",
            ]
        if self == ProductType.PSI_CASE_INSIGHTS:
            return ["psi"]
        if self == ProductType.SENTENCING_ASSESSMENT_REPORT:
            return ["sar_access"]
        if self == ProductType.SUPERVISOR_HOMEPAGE_OUTCOMES_MODULE:
            return ["insights"]
        if self == ProductType.SUPERVISOR_HOMEPAGE_OPPORTUNITIES_MODULE:
            return ["insights"]
        if self == ProductType.SUPERVISOR_HOMEPAGE_OPERATIONS_MODULE:
            return ["insights"]
        if self == ProductType.TASKS:
            return ["tasks"]
        if self == ProductType.ROUTE_PLANNER:
            return ["tasks"]
        if self == ProductType.WORKFLOWS:
            return ["workflows", "workflows_supervision", "workflows_facilities"]
        if self == ProductType.VITALS:
            return ["operations"]
        return []

    @property
    def product_roster_routes(self) -> list[str]:
        """Returns the routes that should be used to identify users who are provisioned
        to access this product type via product roster. Converts the auth0 routes to camelCase
        to match the product roster schema.

        Note that auth0 actually derives its routes from the product roster routes,
        but we convert routes in this direction because of relative ease of
        snake -> camel conversion."""

        if self == ProductType.PAROLE_BOARD_PUBLIC_CALENDAR:
            # The roster key keeps the underscore after its `parole` prefix, which
            # snake -> camel conversion would drop.
            return ["parole_publicCalendar"]
        return [snake_to_camel(route) for route in self.auth_routes]

    @property
    def auth_feature_variants(self) -> list[str]:
        """Returns the feature variants that should be used to identify users who are provisioned
        to access this product type via auth0 tables. All feature variants should be in snake_case.
        """

        if self == ProductType.CASE_NOTE_SEARCH:
            return ["case_note_search"]
        if self == ProductType.ROUTE_PLANNER:
            return ["tasks_route_planner"]
        if self == ProductType.SUPERVISOR_HOMEPAGE_LAST_LOGIN_MODULE:
            return ["insights_staff_usage"]
        if self == ProductType.SUPERVISOR_HOMEPAGE_OPPORTUNITIES_MODULE:
            return ["supervisor_homepage_workflows"]
        if self == ProductType.SUPERVISOR_HOMEPAGE_OPERATIONS_MODULE:
            # The operations (vitals) module within Supervisor Homepage is gated on the
            # `supervisorHomepageVitals` feature variant (the module-level analog of
            # `supervisorHomepageWorkflows` for the opportunities module). The nominal
            # `supervisorHomepage` variant is defunct (0 provisioned users).
            return ["supervisor_homepage_vitals"]
        # Note: Supervisor homepage outcomes module has an associated feature variant
        # (`outcomesModule`) but this variant is not granted via admin panel, so it is
        # not observable in auth0 tables. We just assume that users who are provisioned
        # based on routes will receive this feature variant in the frontend.
        return []

    @property
    def primary_role_types(self) -> list[str]:
        """Returns the primary role types for this product type in the product roster."""
        if self == ProductType.CASE_PLANNING_ASSISTANT:
            return [RosterPredefinedRoles.CPA_STAFF.value.lower()]
        if self == ProductType.SUPERVISOR_HOMEPAGE_LAST_LOGIN_MODULE:
            return [RosterPredefinedRoles.SUPERVISION_OFFICER_SUPERVISOR.value.lower()]
        if self == ProductType.SUPERVISOR_HOMEPAGE_OUTCOMES_MODULE:
            return [RosterPredefinedRoles.SUPERVISION_OFFICER_SUPERVISOR.value.lower()]
        if self == ProductType.SUPERVISOR_HOMEPAGE_OPPORTUNITIES_MODULE:
            return [RosterPredefinedRoles.SUPERVISION_OFFICER_SUPERVISOR.value.lower()]
        if self == ProductType.SUPERVISOR_HOMEPAGE_OPERATIONS_MODULE:
            return [RosterPredefinedRoles.SUPERVISION_OFFICER_SUPERVISOR.value.lower()]
        if self == ProductType.WORKFLOWS:
            return [
                RosterPredefinedRoles.FACILITIES_LINE_STAFF.value.lower(),
                RosterPredefinedRoles.FACILITIES_MANAGER.value.lower(),
                RosterPredefinedRoles.FACILITIES_SEGREGATION_STAFF.value.lower(),
                RosterPredefinedRoles.INCARCERATION_REENTRY_LINE_STAFF.value.lower(),
                RosterPredefinedRoles.INCARCERATION_REENTRY_MANAGER.value.lower(),
                RosterPredefinedRoles.SUPERVISION_LINE_STAFF.value.lower(),
                # Keep legacy role types as strings
                "facilities_staff",
                "supervision_officer",
                "supervision_staff",
            ]
        if self == ProductType.ROUTE_PLANNER:
            return [
                RosterPredefinedRoles.SUPERVISION_LINE_STAFF.value.lower(),
            ]
        if self == ProductType.TASKS:
            return [
                RosterPredefinedRoles.SUPERVISION_LINE_STAFF.value.lower(),
            ]
        if self == ProductType.PSI_CASE_INSIGHTS:
            return [
                RosterPredefinedRoles.PSI_STAFF.value.lower(),
            ]
        if self == ProductType.SENTENCING_ASSESSMENT_REPORT:
            return [
                RosterPredefinedRoles.SAR_STAFF.value.lower(),
            ]
        if self == ProductType.DISTRICT_DIRECTOR_DASHBOARD:
            return [
                RosterPredefinedRoles.SUPERVISION_LEADERSHIP.value.lower(),
                RosterPredefinedRoles.SUPERVISION_REGIONAL_LEADERSHIP.value.lower(),
            ]
        if self in (
            ProductType.PAROLE_BOARD,
            ProductType.PAROLE_BOARD_PUBLIC_CALENDAR,
        ):
            return [RosterPredefinedRoles.PAROLE_BOARD_STAFF.value.lower()]
        return []

    @property
    def is_public_access(self) -> bool:
        """Returns True if this product type is accessible without authentication
        (i.e., no auth0 routes or feature variants are required to access it)."""
        return self in (
            ProductType.PUBLIC_PATHWAYS,
            ProductType.PAROLE_BOARD_PUBLIC_CALENDAR_SITE,
        )

    @property
    def is_jii_product(self) -> bool:
        """Returns True if this product type is a justice-involved-person-facing app
        (e.g. the JII tablet app)."""
        return self == ProductType.JII_OPPORTUNITIES_APP

    @classmethod
    def staff_facing_product_types(cls) -> list["ProductType"]:
        """Returns the product types that are staff facing and whose provisioning is
        driven by auth0 routes / product roster. Excludes justice-involved-person-facing
        products (e.g. the JII tablet app), whose provisioning is not roster/route-driven."""
        return [product for product in cls if not product.is_jii_product]

    @property
    def product_roster_feature_variants(self) -> list[str]:
        """Returns the feature variants that should be used to identify users who are provisioned
        to access this product type via product roster. Converts the auth0 feature variants to camelCase
        to match the product roster schema."""

        return [snake_to_camel(route) for route in self.auth_feature_variants]

    def get_product_roster_filter_query_fragment(
        self, table_prefix: Optional[str] = None
    ) -> str:
        """Returns the query fragment that identifies the whether a user in the
        product roster matches the permissions for a given product type, based on
        the product roster routes and feature variants defined for that product type."""

        table_prefix_str = f"{table_prefix}." if table_prefix else ""
        conditions = []
        if self.supported_states:
            supported_states_str = ", ".join(
                [f"'{state.value}'" for state in self.supported_states]
            )
            conditions.append(
                f"{table_prefix_str}state_code IN ({supported_states_str})"
            )
        # Append conditions for product roster routes and feature variants
        # Prioritize override routes over default routes
        if self.product_roster_routes:
            conditions.append(
                " OR ".join(
                    [
                        f"COALESCE(JSON_EXTRACT_SCALAR({table_prefix_str}override_routes, '$.{route}') = 'true', JSON_EXTRACT_SCALAR({table_prefix_str}default_routes, '$.{route}') = 'true')"
                        for route in self.product_roster_routes
                    ]
                )
            )
        if self.product_roster_feature_variants:
            conditions.append(
                " OR ".join(
                    [
                        f"(JSON_QUERY({table_prefix_str}default_feature_variants, '$.{fv}') IS NOT NULL "
                        f"AND JSON_QUERY({table_prefix_str}default_feature_variants, '$.{fv}') != 'false')"
                        for fv in self.product_roster_feature_variants
                    ]
                )
            )
        if not conditions:
            if self.is_public_access:
                return "(TRUE)"
            raise ValueError(
                f"No product roster routes or feature variants defined for product type: {self}"
            )
        return f"({' AND '.join(conditions)})"

    def get_auth_filter_query_fragment(
        self,
        table_prefix: Optional[str] = None,
        dummy_routes: Optional[List[str]] = None,
    ) -> str:
        """Returns the query fragment that identifies the whether a user in the
        auth0 tables matches the permissions for a given product type, based on
        the auth0 routes and feature variants defined for that product type.
        Indicate routes that are not present in an auth0 table by passing them into
        dummy_routes."""

        table_prefix_str = f"{table_prefix}." if table_prefix else ""
        conditions = []
        if self.supported_states:
            supported_states_str = ", ".join(
                [f"'{state.value}'" for state in self.supported_states]
            )
            # Auth0 logs store state codes in lowercase, e.g. us_co.
            conditions.append(
                f"UPPER({table_prefix_str}state_code) IN ({supported_states_str})"
            )

        # Append conditions for product roster routes and feature variants
        if self.auth_routes:
            routes_query_fragment = " OR ".join(
                [
                    f"{table_prefix_str}routes_{route}"
                    for route in self.auth_routes
                    if route not in (dummy_routes or [])
                ]
            )
            conditions.append(
                routes_query_fragment if routes_query_fragment else "FALSE"
            )
        if self.auth_feature_variants:
            conditions.append(
                " OR ".join(
                    [
                        f"{table_prefix_str}feature_variants_{fv} IS TRUE"
                        for fv in self.auth_feature_variants
                    ]
                )
            )

        if not conditions:
            if self.is_public_access:
                return "(TRUE)"
            raise ValueError(
                f"No auth0 routes or feature variants defined for product type: {self}"
            )
        return f"({' AND '.join(conditions)})"
