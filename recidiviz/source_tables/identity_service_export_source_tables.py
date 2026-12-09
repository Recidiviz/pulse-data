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
"""Defines the identity service export source-table collections: the read-only
per-tenant BigQuery exports of the Identity Service's Postgres state, written
by the Identity Service export entrypoint and consumed by the activity
pipeline, Roster Sync, and other readers of identity data.

The collections cover only the tables that carry identity data consumers read;
they deliberately exclude identity-system operational tables (review
candidates, merge/split audit events, no_merge pairs) and the import-machinery
columns on the identities table.
"""
from google.cloud import bigquery
from sqlalchemy import Table

from recidiviz.big_query.big_query_utils import schema_for_sqlalchemy_table
from recidiviz.common.constants.states import StateCode
from recidiviz.common.constants.tenants import Tenant
from recidiviz.ingest.direct.regions.direct_ingest_region_utils import (
    get_direct_ingest_states_existing_in_env,
)
from recidiviz.persistence.database.schema.identity import schema
from recidiviz.source_tables.identity_service_export_names import (
    IDENTITY_SERVICE_EXPORT_DATASET_ID,
    LEGACY_PERSON_ID_COLUMN,
    LEGACY_STAFF_ID_COLUMN,
    identity_service_export_dataset_for_tenant,
)
from recidiviz.source_tables.source_table_config import (
    CALC_UPDATE_GROUPS,
    SourceTableCollection,
    SourceTableCollectionUpdateConfig,
    SourceTableLabel,
    StateSpecificSourceTableLabel,
)
from recidiviz.utils.types import assert_type

# Columns on the identities table that exist to support the import process and
# carry no meaning for readers of the export.
_EXCLUDED_IDENTITIES_COLUMNS = frozenset(
    {"last_cluster_hash", "skip_demographic_guard"}
)

_LEGACY_PERSON_ID_DESCRIPTION = (
    "person_id this identity gets in activity pipeline output, computed at "
    "export time from the identity's active external IDs with the same code "
    "the activity pipeline uses. Populated only for JII identities; NULL for "
    "all other person types, for identities with no active external IDs (e.g. "
    "identities retired by a merge), and for identities whose tenant does not "
    "correspond to a state."
)

_LEGACY_STAFF_ID_DESCRIPTION = (
    "staff_id this identity gets in activity pipeline output, computed at "
    "export time from the identity's active external IDs with the same code "
    "the activity pipeline uses. Populated only for STAFF identities; NULL for "
    "all other person types, for identities with no active external IDs (e.g. "
    "identities retired by a merge), and for identities whose tenant does not "
    "correspond to a state."
)

# Postgres tables mirrored into the export as-is, and the BQ table description
# for each, written specifically for BigQuery readers. The identities table is
# not mirrored as-is (see _per_tenant_identities_schema) and so is not listed
# here.
MIRRORED_TABLES_TO_DESCRIPTIONS: dict[Table, str] = {
    assert_type(
        schema.ExternalId.__table__, Table
    ): "External identifiers attached to identities.",
    assert_type(schema.Name.__table__, Table): (
        "Name attributes attached to identities, one row per name per source "
        "(state data system, product app, or admin override). The use column "
        "distinguishes official, preferred, former, and alias names."
    ),
    assert_type(schema.DateOfBirth.__table__, Table): (
        "Date-of-birth attributes attached to identities, one row per value "
        "per source. The canonical column marks the row to use when sources "
        "disagree."
    ),
    assert_type(schema.Gender.__table__, Table): (
        "Gender attributes attached to identities, one row per value per "
        "source. The canonical column marks the row to use when sources "
        "disagree."
    ),
    assert_type(schema.Race.__table__, Table): (
        "Race attributes attached to identities, one row per race per "
        "source; a person may have multiple races."
    ),
    assert_type(schema.Sex.__table__, Table): (
        "Sex attributes attached to identities, one row per value per "
        "source. The canonical column marks the row to use when sources "
        "disagree."
    ),
    assert_type(schema.Ethnicity.__table__, Table): (
        "Ethnicity attributes attached to identities, one row per value per "
        "source. The canonical column marks the row to use when sources "
        "disagree."
    ),
    assert_type(schema.PhoneNumber.__table__, Table): (
        "Phone number attributes attached to identities, one row per number "
        "per source. The preferred column marks the person's preferred "
        "number."
    ),
    assert_type(schema.Email.__table__, Table): (
        "Email address attributes attached to identities, one row per "
        "address per source, including the normalized address hash used by "
        "auth. The preferred column marks the person's preferred address."
    ),
}


# The computed legacy id columns appended to every exported identities table.
_LEGACY_ID_FIELDS = [
    bigquery.SchemaField(
        LEGACY_PERSON_ID_COLUMN,
        bigquery.enums.SqlTypeNames.INTEGER.value,
        mode="NULLABLE",
        description=_LEGACY_PERSON_ID_DESCRIPTION,
    ),
    bigquery.SchemaField(
        LEGACY_STAFF_ID_COLUMN,
        bigquery.enums.SqlTypeNames.INTEGER.value,
        mode="NULLABLE",
        description=_LEGACY_STAFF_ID_DESCRIPTION,
    ),
]


# TODO(OBT-57755): Delete along with the shared-dataset collection.
def _shared_dataset_identities_schema() -> list[bigquery.SchemaField]:
    """Returns the legacy shared dataset's identities schema, which keeps the
    tenant column in its original position so the declared schema matches the
    deployed table."""
    fields = [
        field
        for field in schema_for_sqlalchemy_table(
            assert_type(schema.Identity.__table__, Table)
        )
        if field.name not in _EXCLUDED_IDENTITIES_COLUMNS
    ]
    return fields + _LEGACY_ID_FIELDS


# TODO(OBT-57755): Remove the shared collection once every consumer reads the
# per-tenant datasets and the shared dataset's data has been migrated.
def build_identity_service_export_source_table_collection() -> SourceTableCollection:
    """Returns the source-table collection for the legacy shared
    identity_service_export dataset, with one table per exported Identity
    Service Postgres table. Superseded by the per-tenant collections below;
    kept declared until the cutover so the deployed dataset stays managed.
    """
    collection = SourceTableCollection(
        dataset_id=IDENTITY_SERVICE_EXPORT_DATASET_ID,
        update_config=SourceTableCollectionUpdateConfig.regenerable(),
        update_groups=CALC_UPDATE_GROUPS,
        description="Read-only export of the Identity Service's Postgres state.",
    )

    collection.add_source_table(
        table_id=assert_type(schema.Identity.__tablename__, str),
        description=(
            "Identity records, keyed by an immutable Recidiviz-assigned UUID, "
            "plus the computed legacy_person_id and legacy_staff_id columns."
        ),
        schema_fields=_shared_dataset_identities_schema(),
        # Readers and the per-tenant export refresh both filter on tenant.
        clustering_fields=[assert_type(schema.Identity.tenant.name, str)],
    )

    for table, description in MIRRORED_TABLES_TO_DESCRIPTIONS.items():
        collection.add_source_table(
            table_id=table.name,
            description=description,
            schema_fields=schema_for_sqlalchemy_table(table),
        )

    return collection


def _per_tenant_identities_schema() -> list[bigquery.SchemaField]:
    """Returns the BQ schema for a per-tenant exported identities table: the
    Postgres columns minus the import-machinery columns and the tenant column
    (which the dataset makes constant), plus the computed legacy_person_id and
    legacy_staff_id columns."""
    excluded_columns = _EXCLUDED_IDENTITIES_COLUMNS | {
        assert_type(schema.Identity.tenant.name, str)
    }
    fields = [
        field
        for field in schema_for_sqlalchemy_table(
            assert_type(schema.Identity.__table__, Table)
        )
        if field.name not in excluded_columns
    ]
    return fields + _LEGACY_ID_FIELDS


def build_identity_service_export_source_table_collection_for_tenant(
    tenant: Tenant,
) -> SourceTableCollection:
    """Returns the source-table collection for one tenant's identity service
    export dataset ({tenant}_identity_service_export), with one table per
    exported Identity Service Postgres table. The identities table drops the
    tenant column, which the dataset makes constant."""
    labels: list[SourceTableLabel] = (
        [StateSpecificSourceTableLabel(state_code=tenant.to_state_code())]
        if StateCode.is_state_code(tenant.value)
        else []
    )
    collection = SourceTableCollection(
        dataset_id=identity_service_export_dataset_for_tenant(tenant),
        update_config=SourceTableCollectionUpdateConfig.regenerable(),
        update_groups=CALC_UPDATE_GROUPS,
        labels=labels,
        description=(
            f"Read-only export of the Identity Service's Postgres state for "
            f"tenant {tenant.value}."
        ),
    )

    collection.add_source_table(
        table_id=assert_type(schema.Identity.__tablename__, str),
        description=(
            "Identity records, keyed by an immutable Recidiviz-assigned UUID, "
            "plus the computed legacy_person_id and legacy_staff_id columns."
        ),
        schema_fields=_per_tenant_identities_schema(),
    )

    for table, description in MIRRORED_TABLES_TO_DESCRIPTIONS.items():
        collection.add_source_table(
            table_id=table.name,
            description=description,
            schema_fields=schema_for_sqlalchemy_table(table),
        )

    return collection


def identity_service_export_tenants() -> list[Tenant]:
    """Returns the tenants that get an identity service export dataset: every
    state with a direct ingest region in this environment, plus the RECIDIVIZ
    tenant, whose identities (Recidiviz employees) the service tracks with no
    state home."""
    # TODO(OBT-57762): Replace this conversion with
    # get_direct_ingest_tenants_existing_in_env() once that helper merges.
    return [
        Tenant.from_state_code(state_code)
        for state_code in get_direct_ingest_states_existing_in_env()
    ] + [Tenant.RECIDIVIZ]


def build_per_tenant_identity_service_export_source_table_collections() -> list[
    SourceTableCollection
]:
    """Returns the source-table collection for every tenant's identity service
    export dataset."""
    return [
        build_identity_service_export_source_table_collection_for_tenant(tenant)
        for tenant in identity_service_export_tenants()
    ]
