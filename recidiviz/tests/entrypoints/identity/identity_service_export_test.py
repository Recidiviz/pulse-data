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
"""Tests for the Identity Service export entrypoint."""
import json
import unittest
from typing import Any
from unittest.mock import MagicMock, create_autospec, patch

import pytest
from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_client import BigQueryClientImpl
from recidiviz.cloud_storage.gcsfs_path import GcsfsFilePath
from recidiviz.common.constants.identity import IdentifierType, PersonType
from recidiviz.common.constants.states import StateCode
from recidiviz.common.constants.tenants import Tenant
from recidiviz.entrypoints.identity.identity_service_export import (
    IdentityServiceExportEntrypoint,
    _build_export_rows,
    export_identity_service_to_bigquery,
)
from recidiviz.persistence.database.schema_type import SchemaType
from recidiviz.persistence.database.sqlalchemy_database_key import SQLAlchemyDatabaseKey
from recidiviz.persistence.entity.generate_primary_key import (
    generate_primary_key_from_external_id_keys,
)
from recidiviz.source_tables.identity_service_export_names import (
    LEGACY_PERSON_ID_COLUMN,
    LEGACY_STAFF_ID_COLUMN,
    identity_service_export_dataset_for_tenant,
)
from recidiviz.source_tables.identity_service_export_source_tables import (
    build_identity_service_export_source_table_collection_for_tenant,
    identity_service_export_tenants,
)
from recidiviz.tests.cloud_storage.fake_gcs_file_system import FakeGCSFileSystem
from recidiviz.tests.services.identity.test_utils import (
    NEW_ID,
    RECIDIVIZ_ID,
    RETIRED_ID,
    insert_external_id,
    insert_identity,
    insert_name,
)
from recidiviz.tools.postgres import local_persistence_helpers, local_postgres_helpers
from recidiviz.tools.postgres.local_postgres_helpers import OnDiskPostgresLaunchResult

_PROJECT_ID = "recidiviz-456"

_US_OZ_DATASET_ID = identity_service_export_dataset_for_tenant(Tenant.US_OZ)


@pytest.mark.uses_db
class IdentityServiceExportTest(unittest.TestCase):
    """Tests that the export reads the identity Postgres state, stages the rows
    as newline-delimited JSON in GCS, and loads the expected rows into every
    table of every tenant's identity service export dataset."""

    postgres_launch_result: OnDiskPostgresLaunchResult

    @classmethod
    def setUpClass(cls) -> None:
        cls.postgres_launch_result = (
            local_postgres_helpers.start_on_disk_postgresql_database()
        )

    def setUp(self) -> None:
        self.database_key = SQLAlchemyDatabaseKey.for_schema(SchemaType.IDENTITY)
        local_persistence_helpers.use_on_disk_postgresql_database(
            self.postgres_launch_result, self.database_key
        )
        self.fs = FakeGCSFileSystem()
        self.mock_bq_client = create_autospec(BigQueryClientImpl)
        self.mock_bq_client.project_id = _PROJECT_ID
        self.mock_bq_client.delete_from_table_async.return_value = MagicMock()
        # The staged GCS file is deleted after the load jobs run, so snapshot
        # each load's rows at call time, when BigQuery would read the file.
        self.recorded_loads: list[dict[str, Any]] = []
        self.mock_bq_client.load_table_from_json_cloud_storage.side_effect = (
            self._record_load
        )
        self.schema_fields_by_address = {
            address: table.schema_fields
            for tenant in identity_service_export_tenants()
            for address, table in build_identity_service_export_source_table_collection_for_tenant(
                tenant
            ).source_tables_by_address.items()
        }

    def tearDown(self) -> None:
        local_persistence_helpers.teardown_on_disk_postgresql_database(
            self.database_key
        )

    @classmethod
    def tearDownClass(cls) -> None:
        local_postgres_helpers.stop_and_clear_on_disk_postgresql_database(
            cls.postgres_launch_result
        )

    def _record_load(
        self,
        *,
        source_uris: list[str],
        destination_address: BigQueryAddress,
        destination_table_schema: list[bigquery.SchemaField],
        write_disposition: str,
    ) -> MagicMock:
        [source_uri] = source_uris
        contents = self.fs.download_as_string(
            GcsfsFilePath.from_absolute_path(source_uri)
        )
        self.recorded_loads.append(
            {
                "address": destination_address,
                "schema": destination_table_schema,
                "write_disposition": write_disposition,
                "rows": [json.loads(line) for line in contents.splitlines()],
            }
        )
        return MagicMock()

    def _export(self, *, tenant: Tenant | None = None) -> None:
        export_identity_service_to_bigquery(
            bq_client=self.mock_bq_client, fs=self.fs, tenant=tenant
        )

    def _rows_loaded_by_address(self) -> dict[BigQueryAddress, list[dict]]:
        """Returns the staged rows each load job would write, keyed by table
        address, after asserting every load was a truncating rewrite using the
        table's collection schema."""
        rows_by_address = {}
        for load in self.recorded_loads:
            self.assertEqual(
                bigquery.WriteDisposition.WRITE_TRUNCATE_DATA,
                load["write_disposition"],
            )
            self.assertEqual(
                self.schema_fields_by_address[load["address"]], load["schema"]
            )
            rows_by_address[load["address"]] = load["rows"]
        return rows_by_address

    def _rows_loaded_by_table_id(
        self, *, dataset_id: str = _US_OZ_DATASET_ID
    ) -> dict[str, list[dict]]:
        """Returns the staged rows loaded into the given dataset's tables,
        keyed by table id."""
        return {
            address.table_id: rows
            for address, rows in self._rows_loaded_by_address().items()
            if address.dataset_id == dataset_id
        }

    def _deleted_addresses(self) -> list[BigQueryAddress]:
        return [
            call.args[0]
            for call in self.mock_bq_client.delete_from_table_async.call_args_list
        ]

    def test_full_export_covers_every_tenant_dataset_table(self) -> None:
        """A full export touches every table of every tenant's dataset: a
        truncating load where there are rows, a full delete where there are
        none."""
        insert_identity(recidiviz_id=RECIDIVIZ_ID)

        self._export()

        loaded = {load["address"] for load in self.recorded_loads}
        deleted = set(self._deleted_addresses())
        self.assertEqual(set(self.schema_fields_by_address), loaded | deleted)
        self.assertFalse(loaded & deleted)
        for call in self.mock_bq_client.delete_from_table_async.call_args_list:
            self.assertEqual({}, call.kwargs)

    def test_staged_load_files_deleted_after_success(self) -> None:
        insert_identity(recidiviz_id=RECIDIVIZ_ID)

        self._export()

        self.assertEqual([], self.fs.all_paths)

    def test_batched_read_exports_every_row(self) -> None:
        """With a batch size smaller than the identity count, the keyset-
        paginated read still exports every identity and child row exactly
        once."""
        insert_identity(recidiviz_id=RECIDIVIZ_ID)
        insert_external_id(recidiviz_id=RECIDIVIZ_ID, external_id="A1")
        insert_identity(recidiviz_id=NEW_ID)
        insert_external_id(recidiviz_id=NEW_ID, external_id="A2")
        insert_identity(recidiviz_id=RETIRED_ID)
        insert_external_id(recidiviz_id=RETIRED_ID, external_id="A3")

        with patch(
            "recidiviz.entrypoints.identity.identity_service_export"
            "._EXPORT_BATCH_SIZE",
            2,
        ):
            self._export()

        rows_by_table_id = self._rows_loaded_by_table_id()
        # Length is asserted alongside the id set so a batch-boundary bug that
        # exports a row twice fails here rather than collapsing into the set.
        self.assertEqual(3, len(rows_by_table_id["identities"]))
        self.assertEqual(
            {str(RECIDIVIZ_ID), str(NEW_ID), str(RETIRED_ID)},
            {row["recidiviz_id"] for row in rows_by_table_id["identities"]},
        )
        self.assertEqual(3, len(rows_by_table_id["external_ids"]))
        self.assertEqual(
            {"A1", "A2", "A3"},
            {row["external_id"] for row in rows_by_table_id["external_ids"]},
        )

    def test_tenant_export_with_batched_read_exports_every_tenant_row(self) -> None:
        """The tenant filter composed with the keyset predicate still reads
        every one of the tenant's identities, exactly once, when batches are
        smaller than the tenant's identity count."""
        insert_identity(recidiviz_id=RECIDIVIZ_ID, tenant=Tenant.US_OZ)
        insert_identity(recidiviz_id=NEW_ID, tenant=Tenant.US_OZ)
        insert_identity(recidiviz_id=RETIRED_ID, tenant=Tenant.US_ND)

        with patch(
            "recidiviz.entrypoints.identity.identity_service_export"
            "._EXPORT_BATCH_SIZE",
            1,
        ):
            self._export(tenant=Tenant.US_OZ)

        rows = self._rows_loaded_by_table_id()["identities"]
        self.assertEqual(2, len(rows))
        self.assertEqual(
            {str(RECIDIVIZ_ID), str(NEW_ID)},
            {row["recidiviz_id"] for row in rows},
        )

    def test_staged_load_files_kept_when_a_load_fails(self) -> None:
        """A failure during the load phase leaves every staged file in place
        for debugging; only the bucket's lifecycle rule removes them."""
        insert_identity(recidiviz_id=RECIDIVIZ_ID)
        self.mock_bq_client.load_table_from_json_cloud_storage.side_effect = ValueError(
            "load failed"
        )

        with self.assertRaisesRegex(ValueError, r"^load failed$"):
            self._export()

        self.assertEqual(len(self.schema_fields_by_address), len(self.fs.all_paths))

    def test_streaming_failure_commits_nothing_for_the_failing_tenant(self) -> None:
        """A failure while streaming one tenant commits no staged files for
        that tenant, while the already-completed tenants' files stay behind. A
        retry reads neither (it runs under a new run prefix), and no load job
        runs."""
        insert_identity(recidiviz_id=RECIDIVIZ_ID, tenant=Tenant.US_OZ)
        insert_identity(recidiviz_id=NEW_ID, tenant=Tenant.RECIDIVIZ)

        def build_rows_failing_for_recidiviz(*args: Any, **kwargs: Any) -> Any:
            if kwargs["tenant"] is Tenant.RECIDIVIZ:
                raise ValueError("stream failed")
            return _build_export_rows(*args, **kwargs)

        with patch(
            "recidiviz.entrypoints.identity.identity_service_export"
            "._build_export_rows",
            side_effect=build_rows_failing_for_recidiviz,
        ), self.assertRaisesRegex(ValueError, r"^stream failed$"):
            self._export()

        staged_dataset_ids = {
            path.blob_name.split("/")[-2]
            for path in self.fs.all_paths
            if isinstance(path, GcsfsFilePath)
        }
        self.assertIn(_US_OZ_DATASET_ID, staged_dataset_ids)
        self.assertNotIn(
            identity_service_export_dataset_for_tenant(Tenant.RECIDIVIZ),
            staged_dataset_ids,
        )
        self.mock_bq_client.load_table_from_json_cloud_storage.assert_not_called()

    def test_identity_row_matches_bq_schema_and_computes_key(self) -> None:
        insert_identity(recidiviz_id=RECIDIVIZ_ID)
        insert_external_id(
            recidiviz_id=RECIDIVIZ_ID,
            external_id="A1234",
            id_type=IdentifierType.US_OZ_KDS_PERSON_ID,
        )
        insert_external_id(
            recidiviz_id=RECIDIVIZ_ID,
            external_id="E99",
            id_type=IdentifierType.US_OZ_LOTR_ID,
        )

        self._export()

        [identity_row] = self._rows_loaded_by_table_id()["identities"]
        expected_field_names = {
            field.name
            for field in self.schema_fields_by_address[
                BigQueryAddress(dataset_id=_US_OZ_DATASET_ID, table_id="identities")
            ]
        }
        self.assertEqual(expected_field_names, set(identity_row))
        # The tenant column stays out of the per-tenant tables; the dataset
        # carries the tenant instead.
        self.assertNotIn("tenant", identity_row)
        self.assertEqual(str(RECIDIVIZ_ID), identity_row["recidiviz_id"])
        self.assertEqual("ACTIVE", identity_row["status"])
        self.assertEqual("2026-01-01T00:00:00", identity_row["created_utc"])
        self.assertEqual(
            generate_primary_key_from_external_id_keys(
                {
                    ("A1234", IdentifierType.US_OZ_KDS_PERSON_ID.value),
                    ("E99", IdentifierType.US_OZ_LOTR_ID.value),
                },
                state_code=StateCode.US_OZ,
            ),
            identity_row[LEGACY_PERSON_ID_COLUMN],
        )
        # A JII identity's key lands only in legacy_person_id.
        self.assertIsNone(identity_row[LEGACY_STAFF_ID_COLUMN])

    def test_staff_identity_key_lands_in_legacy_staff_id(self) -> None:
        insert_identity(recidiviz_id=RECIDIVIZ_ID, person_type=PersonType.STAFF)
        insert_external_id(
            recidiviz_id=RECIDIVIZ_ID,
            external_id="A1234",
            id_type=IdentifierType.US_OZ_KDS_PERSON_ID,
        )

        self._export()

        [identity_row] = self._rows_loaded_by_table_id()["identities"]
        self.assertEqual(
            generate_primary_key_from_external_id_keys(
                {("A1234", IdentifierType.US_OZ_KDS_PERSON_ID.value)},
                state_code=StateCode.US_OZ,
            ),
            identity_row[LEGACY_STAFF_ID_COLUMN],
        )
        self.assertIsNone(identity_row[LEGACY_PERSON_ID_COLUMN])

    def test_no_key_without_active_external_ids(self) -> None:
        insert_identity(recidiviz_id=RECIDIVIZ_ID)
        insert_identity(recidiviz_id=RETIRED_ID)
        insert_external_id(
            recidiviz_id=RETIRED_ID, external_id="A1234", is_active=False
        )

        self._export()

        rows = self._rows_loaded_by_table_id()["identities"]
        self.assertEqual(
            {str(RECIDIVIZ_ID): (None, None), str(RETIRED_ID): (None, None)},
            {
                row["recidiviz_id"]: (
                    row[LEGACY_PERSON_ID_COLUMN],
                    row[LEGACY_STAFF_ID_COLUMN],
                )
                for row in rows
            },
        )

    def test_no_key_for_non_state_tenant(self) -> None:
        insert_identity(recidiviz_id=NEW_ID, tenant=Tenant.RECIDIVIZ)
        insert_external_id(recidiviz_id=NEW_ID, external_id="EMP-1")

        self._export()

        [identity_row] = self._rows_loaded_by_table_id(
            dataset_id=identity_service_export_dataset_for_tenant(Tenant.RECIDIVIZ)
        )["identities"]
        self.assertIsNone(identity_row[LEGACY_PERSON_ID_COLUMN])
        self.assertIsNone(identity_row[LEGACY_STAFF_ID_COLUMN])

    def test_external_id_row_serializes(self) -> None:
        """The export's external_ids schema derives from the SQLAlchemy table,
        so asserting the whole row fails loudly if a column is added to the
        table without its value reaching the export."""
        insert_identity(recidiviz_id=RECIDIVIZ_ID)
        insert_external_id(
            recidiviz_id=RECIDIVIZ_ID,
            external_id="A1234",
            id_type=IdentifierType.US_OZ_KDS_PERSON_ID,
            is_current_display_id_for_type=True,
            is_stable_id_for_type=False,
        )

        self._export()

        [external_id_row] = self._rows_loaded_by_table_id()["external_ids"]
        self.assertEqual(
            {
                "recidiviz_id": str(RECIDIVIZ_ID),
                "external_id": "A1234",
                "id_type": "US_OZ_KDS_PERSON_ID",
                "is_active": True,
                "is_current_display_id_for_type": True,
                "is_stable_id_for_type": False,
            },
            external_id_row,
        )

    def test_attribute_rows_serialize(self) -> None:
        insert_identity(recidiviz_id=RECIDIVIZ_ID)
        insert_name(recidiviz_id=RECIDIVIZ_ID, given_name="ARAGORN", surname="ELESSAR")

        self._export()

        rows_by_table_id = self._rows_loaded_by_table_id()
        [name_row] = rows_by_table_id["names"]
        self.assertEqual(str(RECIDIVIZ_ID), name_row["recidiviz_id"])
        self.assertEqual("ARAGORN", name_row["given_name"])
        self.assertEqual("OFFICIAL", name_row["use"])
        self.assertEqual("EXTERNAL_DATA_SYSTEM", name_row["source_type"])
        self.assertEqual([], name_row["middle_names"])
        self.assertEqual("2026-01-01T00:00:00", name_row["last_updated_utc"])
        # Emails are empty, so the emails table is cleared with a delete rather
        # than loaded.
        self.assertNotIn("emails", rows_by_table_id)
        self.assertIn(
            BigQueryAddress(dataset_id=_US_OZ_DATASET_ID, table_id="emails"),
            self._deleted_addresses(),
        )

    def test_excluded_identities_columns_not_exported(self) -> None:
        insert_identity(recidiviz_id=RECIDIVIZ_ID)

        self._export()

        [identity_row] = self._rows_loaded_by_table_id()["identities"]
        self.assertNotIn("last_cluster_hash", identity_row)
        self.assertNotIn("skip_demographic_guard", identity_row)

    def test_tenant_export_touches_only_the_tenant_dataset(self) -> None:
        """A tenant-scoped export rewrites every table of the tenant's dataset
        and nothing in any other tenant's dataset."""
        insert_identity(recidiviz_id=RECIDIVIZ_ID, tenant=Tenant.US_OZ)
        insert_external_id(recidiviz_id=RECIDIVIZ_ID, external_id="A1234")
        insert_name(recidiviz_id=RECIDIVIZ_ID, given_name="ARAGORN", surname="ELESSAR")
        insert_identity(recidiviz_id=NEW_ID, tenant=Tenant.US_ND)
        insert_external_id(recidiviz_id=NEW_ID, external_id="ND-1")

        self._export(tenant=Tenant.US_OZ)

        rows_by_address = self._rows_loaded_by_address()
        touched = set(rows_by_address) | set(self._deleted_addresses())
        self.assertEqual(
            {
                address
                for address in self.schema_fields_by_address
                if address.dataset_id == _US_OZ_DATASET_ID
            },
            touched,
        )
        [identity_row] = rows_by_address[
            BigQueryAddress(dataset_id=_US_OZ_DATASET_ID, table_id="identities")
        ]
        self.assertEqual(str(RECIDIVIZ_ID), identity_row["recidiviz_id"])

    def test_full_export_fails_for_database_tenant_without_dataset(self) -> None:
        """A full export that finds identities for a tenant with no export
        dataset still rewrites every covered tenant's dataset, then fails so
        the skipped identities are surfaced rather than silently dropped."""
        insert_identity(recidiviz_id=RECIDIVIZ_ID, tenant=Tenant.US_OZ)
        insert_identity(recidiviz_id=NEW_ID, tenant=Tenant.US_XX)

        with self.assertRaisesRegex(
            ValueError,
            r"^The identity database holds identities for tenants \[US_XX\] that "
            r"have no identity service export dataset\. Every tenant with a "
            r"dataset was exported, but these tenants' identities were skipped\.",
        ):
            self._export()

        loaded = {load["address"] for load in self.recorded_loads}
        deleted = set(self._deleted_addresses())
        self.assertEqual(set(self.schema_fields_by_address), loaded | deleted)
        [identity_row] = self._rows_loaded_by_table_id()["identities"]
        self.assertEqual(str(RECIDIVIZ_ID), identity_row["recidiviz_id"])
        self.assertEqual([], self.fs.all_paths)

    def test_tenant_export_of_tenant_without_dataset_fails(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Tenant \[US_XX\] has no identity service export dataset\.",
        ):
            self._export(tenant=Tenant.US_XX)


class IdentityServiceExportEntrypointTest(unittest.TestCase):
    """Tests for the entrypoint argument parser."""

    def test_parser_defaults_to_no_tenant(self) -> None:
        parser = IdentityServiceExportEntrypoint.get_parser()
        self.assertIsNone(parser.parse_args([]).tenant)

    def test_parser_parses_tenant(self) -> None:
        parser = IdentityServiceExportEntrypoint.get_parser()
        self.assertEqual(Tenant.US_OZ, parser.parse_args(["--tenant", "US_OZ"]).tenant)
