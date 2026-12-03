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
"""Tests for identity_export_drop."""
import datetime
import unittest

from recidiviz.common.constants.tenants import Tenant
from recidiviz.pipelines.ingest.activity.identity_export_drop import (
    ClearedStaffReferenceRecord,
    DroppedRootEntityRecord,
    IdentityExportDropReason,
    identity_export_drop_schema_fields,
)

_DROPPED_AT = datetime.datetime(2026, 11, 23, 12, 0, 0, tzinfo=datetime.UTC)

# 2026-01-15T00:00:00 UTC.
_UPPER_BOUND_DATE = 1768435200.0

_DROPPED_ROOT_ENTITY_RECORD = DroppedRootEntityRecord(
    external_id="P100",
    id_type="US_XX_PERSON_ID",
    upper_bound_date=_UPPER_BOUND_DATE,
    ingest_view_name="supervision_periods",
    root_entity_class_name="StatePerson",
    drop_reason=IdentityExportDropReason.ABSENT_FROM_EXPORT,
)

_CLEARED_STAFF_REFERENCE_RECORD = ClearedStaffReferenceRecord(
    staff_external_id="S200",
    staff_external_id_type="US_XX_STAFF_ID",
    referencing_external_id="P100",
    referencing_id_type="US_XX_PERSON_ID",
    upper_bound_date=_UPPER_BOUND_DATE,
    ingest_view_name="supervision_periods",
    entity_class_name="StateSupervisionPeriod",
    was_entity_pruned=False,
    drop_reason=IdentityExportDropReason.IN_EXPORT_BUT_FILTERED,
)


class DroppedRootEntityRecordTest(unittest.TestCase):
    """Tests for DroppedRootEntityRecord."""

    def test_to_bq_row(self) -> None:
        self.assertEqual(
            {
                "dropped_at": "2026-11-23T12:00:00+00:00",
                "tenant": "US_XX",
                "dropped_row_kind": "DROPPED_ROOT_ENTITY_ROW",
                "drop_reason": "ABSENT_FROM_EXPORT",
                "external_id": "P100",
                "id_type": "US_XX_PERSON_ID",
                "root_entity_class_name": "StatePerson",
                "upper_bound_date": "2026-01-15T00:00:00+00:00",
                "ingest_view_name": "supervision_periods",
                "referencing_external_id": None,
                "referencing_id_type": None,
                "referencing_entity_class_name": None,
                "was_referencing_entity_pruned": None,
            },
            _DROPPED_ROOT_ENTITY_RECORD.to_bq_row(
                tenant=Tenant.US_XX, dropped_at=_DROPPED_AT
            ),
        )

    def test_to_bq_row_rejects_naive_dropped_at(self) -> None:
        with self.assertRaisesRegex(ValueError, "timezone-aware"):
            _DROPPED_ROOT_ENTITY_RECORD.to_bq_row(
                tenant=Tenant.US_XX,
                dropped_at=datetime.datetime(2026, 11, 23, 12, 0, 0),
            )

    def test_bq_row_keys_match_schema(self) -> None:
        row = _DROPPED_ROOT_ENTITY_RECORD.to_bq_row(
            tenant=Tenant.US_XX, dropped_at=_DROPPED_AT
        )
        self.assertEqual(
            {field.name for field in identity_export_drop_schema_fields()}, set(row)
        )


class ClearedStaffReferenceRecordTest(unittest.TestCase):
    """Tests for ClearedStaffReferenceRecord."""

    def test_to_bq_row(self) -> None:
        self.assertEqual(
            {
                "dropped_at": "2026-11-23T12:00:00+00:00",
                "tenant": "US_XX",
                "dropped_row_kind": "CLEARED_STAFF_REFERENCE",
                "drop_reason": "IN_EXPORT_BUT_FILTERED",
                # The dropped staff member, not the person the reference was on.
                "external_id": "S200",
                "id_type": "US_XX_STAFF_ID",
                "root_entity_class_name": "StateStaff",
                "upper_bound_date": "2026-01-15T00:00:00+00:00",
                "ingest_view_name": "supervision_periods",
                "referencing_external_id": "P100",
                "referencing_id_type": "US_XX_PERSON_ID",
                "referencing_entity_class_name": "StateSupervisionPeriod",
                "was_referencing_entity_pruned": False,
            },
            _CLEARED_STAFF_REFERENCE_RECORD.to_bq_row(
                tenant=Tenant.US_XX, dropped_at=_DROPPED_AT
            ),
        )

    def test_to_bq_row_rejects_naive_dropped_at(self) -> None:
        with self.assertRaisesRegex(ValueError, "timezone-aware"):
            _CLEARED_STAFF_REFERENCE_RECORD.to_bq_row(
                tenant=Tenant.US_XX,
                dropped_at=datetime.datetime(2026, 11, 23, 12, 0, 0),
            )

    def test_bq_row_keys_match_schema(self) -> None:
        row = _CLEARED_STAFF_REFERENCE_RECORD.to_bq_row(
            tenant=Tenant.US_XX, dropped_at=_DROPPED_AT
        )
        self.assertEqual(
            {field.name for field in identity_export_drop_schema_fields()}, set(row)
        )
