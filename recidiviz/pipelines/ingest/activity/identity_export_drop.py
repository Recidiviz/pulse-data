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
"""Records of the fragment rows and staff references the activity pipeline drops
because the identity export does not know an ingested external ID, and the schema
of the identity_export_drop table their rows are written to. The value objects
and the schema live together so they cannot drift apart.
"""
import datetime
from enum import Enum

import attr
from google.cloud import bigquery

from recidiviz.common import attr_validators
from recidiviz.common.constants.tenants import Tenant
from recidiviz.persistence.entity.activity.entities import StateStaff

IDENTITY_EXPORT_DROP_TABLE_ID = "identity_export_drop"

_DROPPED_AT_COL = "dropped_at"
_TENANT_COL = "tenant"
_DROPPED_ROW_KIND_COL = "dropped_row_kind"
_DROP_REASON_COL = "drop_reason"
_EXTERNAL_ID_COL = "external_id"
_ID_TYPE_COL = "id_type"
_ROOT_ENTITY_CLASS_NAME_COL = "root_entity_class_name"
_UPPER_BOUND_DATE_COL = "upper_bound_date"
_INGEST_VIEW_NAME_COL = "ingest_view_name"
_REFERENCING_EXTERNAL_ID_COL = "referencing_external_id"
_REFERENCING_ID_TYPE_COL = "referencing_id_type"
_REFERENCING_ENTITY_CLASS_NAME_COL = "referencing_entity_class_name"
_WAS_REFERENCING_ENTITY_PRUNED_COL = "was_referencing_entity_pruned"


class DroppedRowKind(Enum):
    """The kind of drop an identity_export_drop row records."""

    DROPPED_ROOT_ENTITY_ROW = "DROPPED_ROOT_ENTITY_ROW"
    """A fragment row dropped because the identity export does not know its
    external ID."""

    CLEARED_STAFF_REFERENCE = "CLEARED_STAFF_REFERENCE"
    """A reference to a dropped staff member, cleared from a kept fragment row."""


class IdentityExportDropReason(Enum):
    """Why the identity export held no primary key for a dropped external ID."""

    IN_EXPORT_BUT_FILTERED = "IN_EXPORT_BUT_FILTERED"
    """The export holds the external ID, but the key lookup filtered it out: the
    ID is inactive, or its identity is not ACTIVE or is a Recidiviz employee."""

    ABSENT_FROM_EXPORT = "ABSENT_FROM_EXPORT"
    """The export does not hold the external ID at all, e.g. because the export
    ran before the identity pipeline processed it, or the identity pipeline
    rejected its cluster."""


def identity_export_drop_schema_fields() -> list[bigquery.SchemaField]:
    """Returns the BQ schema of the identity_export_drop table."""
    return [
        bigquery.SchemaField(
            _DROPPED_AT_COL,
            "TIMESTAMP",
            mode="REQUIRED",
            description="When the pipeline run that recorded this drop ran.",
        ),
        bigquery.SchemaField(
            _TENANT_COL,
            "STRING",
            mode="REQUIRED",
            description="Tenant the pipeline ran for.",
        ),
        bigquery.SchemaField(
            _DROPPED_ROW_KIND_COL,
            "STRING",
            mode="REQUIRED",
            description=(
                "DROPPED_ROOT_ENTITY_ROW for a dropped fragment row, or "
                "CLEARED_STAFF_REFERENCE for a staff reference cleared from a "
                "kept fragment row."
            ),
        ),
        bigquery.SchemaField(
            _DROP_REASON_COL,
            "STRING",
            mode="REQUIRED",
            description=(
                "IN_EXPORT_BUT_FILTERED if the identity export holds external_id "
                "but the key lookup filtered it out, or ABSENT_FROM_EXPORT if the "
                "export does not hold it."
            ),
        ),
        bigquery.SchemaField(
            _EXTERNAL_ID_COL,
            "STRING",
            mode="REQUIRED",
            description=(
                "External ID the identity export does not know: the dropped "
                "fragment's, or the dropped staff member's for a cleared reference."
            ),
        ),
        bigquery.SchemaField(
            _ID_TYPE_COL,
            "STRING",
            mode="REQUIRED",
            description="ID type of external_id.",
        ),
        bigquery.SchemaField(
            _ROOT_ENTITY_CLASS_NAME_COL,
            "STRING",
            mode="REQUIRED",
            description=(
                "Class of the root entity external_id belongs to: StatePerson or "
                "StateStaff. Always StateStaff for a cleared reference."
            ),
        ),
        bigquery.SchemaField(
            _UPPER_BOUND_DATE_COL,
            "TIMESTAMP",
            mode="REQUIRED",
            description=(
                "Upper-bound date of the ingest view results the fragment row "
                "came from."
            ),
        ),
        bigquery.SchemaField(
            _INGEST_VIEW_NAME_COL,
            "STRING",
            mode="REQUIRED",
            description="Ingest view that produced the fragment row.",
        ),
        bigquery.SchemaField(
            _REFERENCING_EXTERNAL_ID_COL,
            "STRING",
            mode="NULLABLE",
            description=(
                "External ID of the kept fragment row the reference was cleared "
                "from. Null for a dropped fragment row."
            ),
        ),
        bigquery.SchemaField(
            _REFERENCING_ID_TYPE_COL,
            "STRING",
            mode="NULLABLE",
            description=(
                "ID type of referencing_external_id. Null for a dropped fragment row."
            ),
        ),
        bigquery.SchemaField(
            _REFERENCING_ENTITY_CLASS_NAME_COL,
            "STRING",
            mode="NULLABLE",
            description=(
                "Class of the entity that carried the cleared reference. Null for "
                "a dropped fragment row."
            ),
        ),
        bigquery.SchemaField(
            _WAS_REFERENCING_ENTITY_PRUNED_COL,
            "BOOL",
            mode="NULLABLE",
            description=(
                "Whether the referencing entity was removed from its parent (True) "
                "or only its reference fields were nulled out (False). Null for a "
                "dropped fragment row."
            ),
        ),
    ]


@attr.define(frozen=True, kw_only=True)
class DroppedRootEntityRecord:
    """Records one dropped fragment row. A fragment row is the entity tree one
    ingest view produced for one external ID at one upper-bound date; it is
    dropped when the identity export holds no primary key for that external ID."""

    external_id: str = attr.ib(validator=attr_validators.is_str)
    """External ID of the dropped fragment."""

    id_type: str = attr.ib(validator=attr_validators.is_str)
    """ID type of the dropped fragment's external ID."""

    upper_bound_date: float = attr.ib(validator=attr_validators.is_float)
    """Upper-bound date (as a UTC timestamp) of the dropped fragment row."""

    ingest_view_name: str = attr.ib(validator=attr_validators.is_str)
    """Ingest view that produced the dropped fragment row."""

    root_entity_class_name: str = attr.ib(validator=attr_validators.is_str)
    """Class name of the dropped root entity (StatePerson or StateStaff)."""

    drop_reason: IdentityExportDropReason = attr.ib(
        validator=attr.validators.in_(IdentityExportDropReason)
    )
    """Why the identity export held no primary key for external_id."""

    def to_bq_row(
        self, *, tenant: Tenant, dropped_at: datetime.datetime
    ) -> dict[str, object]:
        """Returns the identity_export_drop table row for this dropped fragment
        row, stamped with the given tenant and run timestamp."""
        return {
            _DROPPED_AT_COL: _format_dropped_at(dropped_at),
            _TENANT_COL: tenant.value,
            _DROPPED_ROW_KIND_COL: DroppedRowKind.DROPPED_ROOT_ENTITY_ROW.value,
            _DROP_REASON_COL: self.drop_reason.value,
            _EXTERNAL_ID_COL: self.external_id,
            _ID_TYPE_COL: self.id_type,
            _ROOT_ENTITY_CLASS_NAME_COL: self.root_entity_class_name,
            _UPPER_BOUND_DATE_COL: _format_upper_bound_date(self.upper_bound_date),
            _INGEST_VIEW_NAME_COL: self.ingest_view_name,
            _REFERENCING_EXTERNAL_ID_COL: None,
            _REFERENCING_ID_TYPE_COL: None,
            _REFERENCING_ENTITY_CLASS_NAME_COL: None,
            _WAS_REFERENCING_ENTITY_PRUNED_COL: None,
        }


@attr.define(frozen=True, kw_only=True)
class ClearedStaffReferenceRecord:
    """Records one reference to a dropped staff external ID cleared from a
    surviving root entity's tree, so normalization does not raise on a staff
    reference it cannot resolve."""

    staff_external_id: str = attr.ib(validator=attr_validators.is_str)
    """External ID of the dropped staff member the cleared reference pointed to."""

    staff_external_id_type: str = attr.ib(validator=attr_validators.is_str)
    """ID type of the dropped staff member's external ID."""

    referencing_external_id: str = attr.ib(validator=attr_validators.is_str)
    """External ID under which the surviving root entity's fragment was keyed."""

    referencing_id_type: str = attr.ib(validator=attr_validators.is_str)
    """ID type of the surviving fragment's external ID."""

    upper_bound_date: float = attr.ib(validator=attr_validators.is_float)
    """Upper-bound date (as a UTC timestamp) of the fragment row the reference
    was cleared from."""

    ingest_view_name: str = attr.ib(validator=attr_validators.is_str)
    """Ingest view that produced the fragment row the reference was cleared from."""

    entity_class_name: str = attr.ib(validator=attr_validators.is_str)
    """Class name of the entity that carried the cleared reference."""

    was_entity_pruned: bool = attr.ib(validator=attr_validators.is_bool)
    """Whether the whole referencing entity was pruned from its parent (True,
    for entities whose staff reference is required and non-nullable) or only the
    reference fields were nulled out (False)."""

    drop_reason: IdentityExportDropReason = attr.ib(
        validator=attr.validators.in_(IdentityExportDropReason)
    )
    """Why the identity export held no primary key for the dropped staff member."""

    def to_bq_row(
        self, *, tenant: Tenant, dropped_at: datetime.datetime
    ) -> dict[str, object]:
        """Returns the identity_export_drop table row for this cleared reference,
        stamped with the given tenant and run timestamp. The row's external_id is
        the dropped staff member's."""
        return {
            _DROPPED_AT_COL: _format_dropped_at(dropped_at),
            _TENANT_COL: tenant.value,
            _DROPPED_ROW_KIND_COL: DroppedRowKind.CLEARED_STAFF_REFERENCE.value,
            _DROP_REASON_COL: self.drop_reason.value,
            _EXTERNAL_ID_COL: self.staff_external_id,
            _ID_TYPE_COL: self.staff_external_id_type,
            _ROOT_ENTITY_CLASS_NAME_COL: StateStaff.__name__,
            _UPPER_BOUND_DATE_COL: _format_upper_bound_date(self.upper_bound_date),
            _INGEST_VIEW_NAME_COL: self.ingest_view_name,
            _REFERENCING_EXTERNAL_ID_COL: self.referencing_external_id,
            _REFERENCING_ID_TYPE_COL: self.referencing_id_type,
            _REFERENCING_ENTITY_CLASS_NAME_COL: self.entity_class_name,
            _WAS_REFERENCING_ENTITY_PRUNED_COL: self.was_entity_pruned,
        }


def _format_dropped_at(dropped_at: datetime.datetime) -> str:
    """Returns the given run timestamp as an ISO string, raising if it is naive."""
    if dropped_at.tzinfo is None:
        raise ValueError(f"Expected a timezone-aware dropped_at, found [{dropped_at}].")
    return dropped_at.isoformat()


def _format_upper_bound_date(upper_bound_date: float) -> str:
    """Returns the given UTC timestamp as an ISO string."""
    return datetime.datetime.fromtimestamp(
        upper_bound_date, tz=datetime.UTC
    ).isoformat()
