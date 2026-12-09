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
"""Tests for the identity service export source-table collections"""

import unittest

from more_itertools import one

from recidiviz.common.constants.tenants import Tenant
from recidiviz.persistence.database.schema.identity import schema
from recidiviz.source_tables.identity_service_export_names import (
    IDENTITY_SERVICE_EXPORT_DATASET_ID,
    IDENTITY_SERVICE_EXPORT_TABLE_IDS,
    LEGACY_PERSON_ID_COLUMN,
    LEGACY_STAFF_ID_COLUMN,
    identity_service_export_dataset_for_tenant,
)
from recidiviz.source_tables.identity_service_export_source_tables import (
    build_identity_service_export_source_table_collection,
    build_identity_service_export_source_table_collection_for_tenant,
    build_per_tenant_identity_service_export_source_table_collections,
    identity_service_export_tenants,
)


class IdentityServiceSourceTablesTest(unittest.TestCase):
    """Tests for build_identity_service_export_source_table_collection()"""

    def test_collection_contains_expected_tables(self) -> None:
        collection = build_identity_service_export_source_table_collection()

        self.assertEqual(IDENTITY_SERVICE_EXPORT_DATASET_ID, collection.dataset_id)
        self.assertEqual(
            {
                "identities",
                "external_ids",
                "names",
                "dates_of_birth",
                "genders",
                "races",
                "sexes",
                "ethnicities",
                "phone_numbers",
                "emails",
            },
            {table.address.table_id for table in collection.source_tables},
        )

    def test_export_table_ids_constant_matches_collection(self) -> None:
        """The dependency-light table-id constant (which the ingest view query
        builder validates export references against) names exactly the tables
        each per-tenant collection defines. Checked against a per-tenant
        collection rather than the legacy shared one, which is slated for
        deletion (OBT-57755)."""
        self.assertEqual(
            IDENTITY_SERVICE_EXPORT_TABLE_IDS,
            {
                table.address.table_id
                for table in build_identity_service_export_source_table_collection_for_tenant(
                    Tenant.US_XX
                ).source_tables
            },
        )

    def test_every_identity_table_is_classified(self) -> None:
        """Every table in the identity schema is either exported or explicitly
        listed here as operational, so adding a table to the schema forces a
        decision about whether identity data consumers should read it."""
        exported_table_ids = {
            table.address.table_id
            for table in build_identity_service_export_source_table_collection().source_tables
        }
        self.assertEqual(
            {
                "attribute_conflicts",
                "create_candidates",
                "merge_candidate_identities",
                "merge_candidates",
                "merge_events",
                "no_merge",
                "split_candidates",
                "split_event_moved_attributes",
                "split_event_moved_external_ids",
                "split_event_new_identities",
                "split_events",
                "update_attribute_candidates",
            },
            set(schema.IdentityBase.metadata.tables) - exported_table_ids,
        )

    def test_every_exported_column_is_documented(self) -> None:
        """Every exported column carries a description into BigQuery, sourced
        from the Postgres column comments (or built by hand for
        legacy_person_id and legacy_staff_id)."""
        undocumented = [
            f"{table.address.table_id}.{field.name}"
            for table in build_identity_service_export_source_table_collection().source_tables
            for field in table.schema_fields
            if not field.description
        ]
        self.assertEqual([], undocumented)

    def test_identities_schema(self) -> None:
        """The exported identities table drops the import-machinery columns,
        gains the computed legacy_person_id and legacy_staff_id columns, and
        clusters by tenant."""
        collection = build_identity_service_export_source_table_collection()

        identities_table = one(
            table
            for table in collection.source_tables
            if table.address.table_id == "identities"
        )
        self.assertEqual(["tenant"], identities_table.clustering_fields)

        identities_field_names = [
            field.name for field in identities_table.schema_fields
        ]
        self.assertEqual(
            [
                "recidiviz_id",
                "created_utc",
                "last_updated_utc",
                "tenant",
                "person_type",
                "status",
                "merged_into",
                LEGACY_PERSON_ID_COLUMN,
                LEGACY_STAFF_ID_COLUMN,
            ],
            identities_field_names,
        )


class PerTenantIdentityServiceExportSourceTablesTest(unittest.TestCase):
    """Tests for the per-tenant identity service export collections"""

    def test_dataset_id_per_tenant(self) -> None:
        self.assertEqual(
            "us_nd_identity_service_export",
            identity_service_export_dataset_for_tenant(Tenant.US_ND),
        )
        self.assertEqual(
            "recidiviz_identity_service_export",
            identity_service_export_dataset_for_tenant(Tenant.RECIDIVIZ),
        )

    def test_collection_contains_expected_tables(self) -> None:
        collection = build_identity_service_export_source_table_collection_for_tenant(
            Tenant.US_ND
        )
        self.assertEqual("us_nd_identity_service_export", collection.dataset_id)
        self.assertEqual(
            {
                "identities",
                "external_ids",
                "names",
                "dates_of_birth",
                "genders",
                "races",
                "sexes",
                "ethnicities",
                "phone_numbers",
                "emails",
            },
            {table.address.table_id for table in collection.source_tables},
        )

    def test_identities_schema_drops_tenant_column(self) -> None:
        """The per-tenant identities table drops the tenant column, which the
        dataset makes constant, and has no tenant clustering."""
        collection = build_identity_service_export_source_table_collection_for_tenant(
            Tenant.US_ND
        )
        identities_table = one(
            table
            for table in collection.source_tables
            if table.address.table_id == "identities"
        )
        self.assertEqual([], identities_table.clustering_fields)
        self.assertEqual(
            [
                "recidiviz_id",
                "created_utc",
                "last_updated_utc",
                "person_type",
                "status",
                "merged_into",
                LEGACY_PERSON_ID_COLUMN,
                LEGACY_STAFF_ID_COLUMN,
            ],
            [field.name for field in identities_table.schema_fields],
        )

    def test_recidiviz_tenant_gets_a_dataset(self) -> None:
        """The RECIDIVIZ tenant has identities (Recidiviz employees) with no
        state home, so it gets an export dataset alongside the states."""
        self.assertIn(Tenant.RECIDIVIZ, identity_service_export_tenants())

    def test_one_collection_per_tenant(self) -> None:
        collections = (
            build_per_tenant_identity_service_export_source_table_collections()
        )
        self.assertEqual(
            {
                identity_service_export_dataset_for_tenant(tenant)
                for tenant in identity_service_export_tenants()
            },
            {collection.dataset_id for collection in collections},
        )
