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
"""BigQuery names for the per-tenant identity service export datasets: the
dataset id for each tenant and the computed legacy id columns on the identities
table.

These live apart from identity_service_export_source_tables.py, which defines
the full table schemas, so that readers of the export that only need its names
(e.g. activity pipeline parameters, which the calculation DAG entrypoint
imports) can reference them without depending on the source-table framework.
"""

from recidiviz.common.constants.tenants import Tenant

# TODO(OBT-57755): Remove the shared dataset and this constant once every
# consumer reads the per-tenant datasets and the shared dataset's data has been
# migrated.
IDENTITY_SERVICE_EXPORT_DATASET_ID = "identity_service_export"

_IDENTITY_SERVICE_EXPORT_DATASET_SUFFIX = "identity_service_export"


def identity_service_export_dataset_for_tenant(tenant: Tenant) -> str:
    """Returns the id of the identity service export dataset holding the given
    tenant's identity data, e.g. us_nd_identity_service_export for US_ND."""
    return f"{tenant.value.lower()}_{_IDENTITY_SERVICE_EXPORT_DATASET_SUFFIX}"


# Table ids of every table in each tenant's identity service export dataset.
# Must stay in sync with
# build_identity_service_export_source_table_collection_for_tenant(); enforced
# by identity_service_export_source_tables_test.py.
IDENTITY_SERVICE_EXPORT_TABLE_IDS: frozenset[str] = frozenset(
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
    }
)

LEGACY_PERSON_ID_COLUMN = "legacy_person_id"
LEGACY_STAFF_ID_COLUMN = "legacy_staff_id"
