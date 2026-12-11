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
"""Tests for product_type.py"""
import re
import unittest

from recidiviz.segment.product_type import (
    REENTRY_ASSESSMENT_PATH,
    ProductType,
    public_access_state_code_from_host_query_fragment,
)


class ProductTypeTest(unittest.TestCase):
    """Tests ProductType functions"""

    def test_context_page_filter_query_fragment(self) -> None:
        """Check that context_page_filter_query_fragment is defined for every ProductType enum"""
        for product_type in ProductType:
            self.assertIsNotNone(
                product_type.context_page_filter_query_fragment(
                    context_page_url_col_name="context_page_path"
                )
            )

    def test_product_roster_filter_checks_feature_variant_presence(self) -> None:
        """Feature variants are stored as presence-keyed JSON objects, not the string
        'true', so the product roster filter must check key presence (and not an
        explicit `false` value) rather than `JSON_EXTRACT_SCALAR(...) = 'true'`, which
        never matches and silently zeroes out provisioning for these products."""
        feature_variant_gated = [
            product_type
            for product_type in ProductType
            if product_type.product_roster_feature_variants
        ]
        # Pin the exact set of feature-variant-gated products. This both keeps
        # the loop below from passing vacuously and forces any change to a
        # product's gating to be deliberate (see the failure message below).
        expected_feature_variant_gated = {
            ProductType.CASE_NOTE_SEARCH,
            ProductType.ROUTE_PLANNER,
            ProductType.SUPERVISOR_HOMEPAGE_LAST_LOGIN_MODULE,
            ProductType.SUPERVISOR_HOMEPAGE_OPPORTUNITIES_MODULE,
            ProductType.SUPERVISOR_HOMEPAGE_OPERATIONS_MODULE,
        }
        self.assertEqual(
            expected_feature_variant_gated,
            set(feature_variant_gated),
            "The set of feature-variant-gated products changed. This set defines "
            "the provisioned-user population that downstream aggregated metrics "
            "(the provisioning funnels in `insights_impact_metrics`, etc.) are "
            "computed from, so adding or removing a product here shifts those "
            "metrics. If the change is intentional, update this set AND confirm "
            "the affected provisioning / aggregated_metrics views are re-derived; "
            "if it is not, a product likely lost (or gained) its gating by "
            "accident.",
        )

        for product_type in feature_variant_gated:
            fragment = product_type.get_product_roster_filter_query_fragment()
            for fv in product_type.product_roster_feature_variants:
                self.assertIn(
                    f"JSON_QUERY(default_feature_variants, '$.{fv}') IS NOT NULL",
                    fragment,
                )
                self.assertIn(
                    f"JSON_QUERY(default_feature_variants, '$.{fv}') != 'false'",
                    fragment,
                )
                self.assertNotIn(
                    f"JSON_EXTRACT_SCALAR(default_feature_variants, '$.{fv}') = 'true'",
                    fragment,
                )

    def test_url_bases_defined_for_every_product_type(self) -> None:
        """Every product type must resolve to at least one base URL."""
        for product_type in ProductType:
            self.assertTrue(product_type.url_bases)

    def test_context_page_filter_matches_all_jii_hosts(self) -> None:
        """The JII product filter must match every JII host, not just the web app."""
        fragment = (
            ProductType.JII_OPPORTUNITIES_APP.context_page_filter_query_fragment()
        )
        for url_base in ProductType.JII_OPPORTUNITIES_APP.url_bases:
            self.assertIn(f"{url_base}/%", fragment)

    def test_public_pathways_url_bases_include_every_host_with_trailing_dot(
        self,
    ) -> None:
        self.assertEqual(
            [
                "https://pathways.recidiviz.org",
                "https://pathways.recidiviz.org.",
                "https://dashboards.doccs.ny.gov",
                "https://dashboards.doccs.ny.gov.",
            ],
            ProductType.PUBLIC_PATHWAYS.url_bases,
        )

    def test_parole_board_public_calendar_site_is_public_and_on_its_own_host(
        self,
    ) -> None:
        site = ProductType.PAROLE_BOARD_PUBLIC_CALENDAR_SITE
        self.assertTrue(site.is_public_access)
        self.assertFalse(ProductType.PAROLE_BOARD_PUBLIC_CALENDAR.is_public_access)
        self.assertEqual(
            [
                "https://us-co-pb-public-calendar.recidiviz.org",
                "https://us-co-pb-public-calendar.recidiviz.org.",
            ],
            site.url_bases,
        )
        self.assertEqual("(TRUE)", site.get_auth_filter_query_fragment())
        self.assertEqual("(TRUE)", site.get_product_roster_filter_query_fragment())

    def test_every_public_access_product_maps_its_hosts_to_a_state(self) -> None:
        for product_type in ProductType:
            hosts = product_type.public_access_host_to_state_code
            if product_type.is_public_access:
                self.assertTrue(hosts, product_type)
            else:
                self.assertEqual({}, hosts, product_type)

    def test_public_access_state_code_fragment_covers_only_the_given_products(
        self,
    ) -> None:
        self.assertEqual(
            "CASE RTRIM(NET.HOST(context_page_url), '.') "
            "WHEN 'us-co-pb-public-calendar.recidiviz.org' THEN 'US_CO' END",
            public_access_state_code_from_host_query_fragment(
                [ProductType.PAROLE_BOARD_PUBLIC_CALENDAR_SITE]
            ),
        )
        self.assertEqual(
            "CASE RTRIM(NET.HOST(url), '.') "
            "WHEN 'dashboards.doccs.ny.gov' THEN 'US_NY' "
            "WHEN 'pathways.recidiviz.org' THEN 'US_NY' "
            "WHEN 'us-co-pb-public-calendar.recidiviz.org' THEN 'US_CO' END",
            public_access_state_code_from_host_query_fragment(
                [
                    ProductType.PUBLIC_PATHWAYS,
                    ProductType.PAROLE_BOARD_PUBLIC_CALENDAR_SITE,
                ],
                "url",
            ),
        )

    def test_url_base_filter_matches_all_hosts(self) -> None:
        """url_base_filter matches every host a product is served from."""
        jii_host_filter = ProductType.JII_OPPORTUNITIES_APP.url_base_filter()
        for url_base in ProductType.JII_OPPORTUNITIES_APP.url_bases:
            self.assertIn(f"{url_base}/%", jii_host_filter)

    def test_url_base_filter_omits_path_filter_that_product_filter_applies(
        self,
    ) -> None:
        """url_base_filter applies no path narrowing: for a product whose attribution
        needs a path filter, the host filter omits it while
        context_page_filter_query_fragment includes it."""
        self.assertNotIn("/workflows", ProductType.WORKFLOWS.url_base_filter())
        self.assertIn(
            "/workflows",
            ProductType.WORKFLOWS.context_page_filter_query_fragment(),
        )

    def test_url_base_filter_uses_provided_column_name(self) -> None:
        """The column name argument is threaded into the generated predicate."""
        self.assertIn(
            "context_page_path",
            ProductType.WORKFLOWS.url_base_filter("context_page_path"),
        )

    def test_reentry_assessment_belongs_to_cpa_not_jii_opportunities_app(self) -> None:
        """The reentry-assessment surface embedded in the opportunities app is claimed by
        CPA and explicitly excluded from the JII opportunities app product."""
        cpa_fragment = (
            ProductType.CASE_PLANNING_ASSISTANT.context_page_filter_query_fragment()
        )
        jii_fragment = (
            ProductType.JII_OPPORTUNITIES_APP.context_page_filter_query_fragment()
        )
        # CPA claims the reentry-assessment surface...
        self.assertIn(
            f"REGEXP_CONTAINS(context_page_url, r'{REENTRY_ASSESSMENT_PATH}')",
            cpa_fragment,
        )
        # ...and the JII opportunities app excludes it.
        self.assertIn(
            f"NOT REGEXP_CONTAINS(context_page_url, r'{REENTRY_ASSESSMENT_PATH}')",
            jii_fragment,
        )

    def test_parole_board_public_calendar_routes(self) -> None:
        """The roster keeps the `parole_publicCalendar` route key as is, while auth0
        snake-cases it into its column name."""
        product_type = ProductType.PAROLE_BOARD_PUBLIC_CALENDAR
        self.assertIn(
            "'$.parole_publicCalendar'",
            product_type.get_product_roster_filter_query_fragment(),
        )
        self.assertEqual(
            "(routes_parole_public_calendar)",
            product_type.get_auth_filter_query_fragment(),
        )

    def test_parole_board_urls_match_exactly_one_parole_product(self) -> None:
        """Every /parole/ URL belongs to exactly one of PAROLE_BOARD and
        PAROLE_BOARD_PUBLIC_CALENDAR, so attribution does not depend on enum order."""
        calendar_urls = [
            "https://dashboard.recidiviz.org/parole/public-calendar",
            "https://dashboard.recidiviz.org/parole/public-calendar/2026-12",
        ]
        case_profile_urls = [
            "https://dashboard.recidiviz.org/parole/",
            "https://dashboard.recidiviz.org/parole/us_co/case/p0012345",
        ]
        for url in calendar_urls:
            self.assertTrue(
                _matches(ProductType.PAROLE_BOARD_PUBLIC_CALENDAR, url), url
            )
            self.assertFalse(_matches(ProductType.PAROLE_BOARD, url), url)
        for url in case_profile_urls:
            self.assertTrue(_matches(ProductType.PAROLE_BOARD, url), url)
            self.assertFalse(
                _matches(ProductType.PAROLE_BOARD_PUBLIC_CALENDAR, url), url
            )
        # The calendar path only counts directly under /parole/.
        self.assertFalse(
            _matches(
                ProductType.PAROLE_BOARD_PUBLIC_CALENDAR,
                "https://dashboard.recidiviz.org/workflows/parole/public-calendar",
            )
        )


def _matches(product_type: ProductType, url: str) -> bool:
    """Evaluates product_type's context page filter against url in Python. Handles
    only fragments that AND together LIKE prefix checks and (NOT) REGEXP_CONTAINS
    calls, which is the shape of the Parole Board filters."""
    fragment = product_type.context_page_filter_query_fragment()
    if " OR " in fragment:
        raise ValueError(f"Fragment is not a conjunction: {fragment}")
    like_prefixes = re.findall(r"context_page_url LIKE '([^']*)%'", fragment)
    regex_terms = re.findall(
        r"(NOT )?REGEXP_CONTAINS\(context_page_url, r'([^']*)'\)", fragment
    )
    if not like_prefixes or not regex_terms:
        raise ValueError(f"Unexpected fragment shape: {fragment}")
    return all(url.startswith(prefix) for prefix in like_prefixes) and all(
        bool(re.search(pattern, url)) != bool(negated)
        for negated, pattern in regex_terms
    )
