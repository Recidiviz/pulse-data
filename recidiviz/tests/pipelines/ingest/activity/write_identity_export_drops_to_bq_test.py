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
"""Tests for WriteIdentityExportDropsToBQ, run against the BQ emulator."""
import datetime
from functools import partial
from unittest.mock import patch

import apache_beam as beam

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.common.constants.tenants import Tenant
from recidiviz.pipelines.ingest.activity import write_identity_export_drops_to_bq
from recidiviz.pipelines.ingest.activity.identity_export_drop import (
    IDENTITY_EXPORT_DROP_TABLE_ID,
    ClearedStaffReferenceRecord,
    DroppedRootEntityRecord,
    IdentityExportDropReason,
    identity_export_drop_schema_fields,
)
from recidiviz.pipelines.ingest.activity.write_identity_export_drops_to_bq import (
    WriteIdentityExportDropsToBQ,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)
from recidiviz.tests.pipelines.beam_test_utils import create_test_pipeline
from recidiviz.tests.pipelines.fake_bigquery import FakeWriteToBigQueryEmulator

_TABLE_ADDRESS = BigQueryAddress(
    dataset_id="us_xx_activity_dropped_identities",
    table_id=IDENTITY_EXPORT_DROP_TABLE_ID,
)
_STALE_DROPPED_AT = datetime.datetime(2026, 11, 1, 0, 0, 0, tzinfo=datetime.UTC)
_RUN_DROPPED_AT = datetime.datetime(2026, 11, 23, 0, 0, 0, tzinfo=datetime.UTC)

# 2026-01-15T00:00:00 UTC.
_UPPER_BOUND_DATE = 1768435200.0

_STALE_DROPPED_ROW = DroppedRootEntityRecord(
    external_id="P_STALE",
    id_type="US_XX_PERSON_ID",
    upper_bound_date=_UPPER_BOUND_DATE,
    ingest_view_name="supervision_periods",
    root_entity_class_name="StatePerson",
    drop_reason=IdentityExportDropReason.ABSENT_FROM_EXPORT,
)

_DROPPED_ROW = DroppedRootEntityRecord(
    external_id="P100",
    id_type="US_XX_PERSON_ID",
    upper_bound_date=_UPPER_BOUND_DATE,
    ingest_view_name="supervision_periods",
    root_entity_class_name="StatePerson",
    drop_reason=IdentityExportDropReason.ABSENT_FROM_EXPORT,
)

_CLEARED_STAFF_REFERENCE = ClearedStaffReferenceRecord(
    staff_external_id="S200",
    staff_external_id_type="US_XX_STAFF_ID",
    referencing_external_id="P300",
    referencing_id_type="US_XX_PERSON_ID",
    upper_bound_date=_UPPER_BOUND_DATE,
    ingest_view_name="supervision_periods",
    entity_class_name="StateSupervisionPeriod",
    was_entity_pruned=False,
    drop_reason=IdentityExportDropReason.IN_EXPORT_BUT_FILTERED,
)

_KIND_REASON_AND_EXTERNAL_ID_QUERY = (
    f"SELECT dropped_row_kind, drop_reason, external_id "
    f"FROM `{_TABLE_ADDRESS.to_str()}` "
    f"ORDER BY dropped_row_kind"
)


class WriteIdentityExportDropsToBQTest(BigQueryEmulatorTestCase):
    """Tests for WriteIdentityExportDropsToBQ, run against the BQ emulator."""

    def setUp(self) -> None:
        # Created per test: the emulator harness wipes all data in tearDown.
        super().setUp()
        self.create_mock_table(
            _TABLE_ADDRESS, schema=identity_export_drop_schema_fields()
        )

    def _run_write(
        self, records: list[DroppedRootEntityRecord | ClearedStaffReferenceRecord]
    ) -> None:
        """Runs the transform over the given records against the emulator."""
        with patch(
            f"{write_identity_export_drops_to_bq.__name__}.WriteToBigQuery",
            partial(FakeWriteToBigQueryEmulator, test_case=self),
        ):
            test_pipeline = create_test_pipeline()
            _ = (
                test_pipeline
                # Create-then-flatten so an empty input list still runs.
                | beam.Create([records])
                | beam.FlatMap(lambda records: records)
                | WriteIdentityExportDropsToBQ(
                    output_dataset=_TABLE_ADDRESS.dataset_id,
                    tenant=Tenant.US_XX,
                    dropped_at=_RUN_DROPPED_AT,
                )
            )
            test_pipeline.run()

    def test_empty_run_clears_prior_rows(self) -> None:
        self.load_rows_into_table(
            _TABLE_ADDRESS,
            data=[
                _STALE_DROPPED_ROW.to_bq_row(
                    tenant=Tenant.US_XX, dropped_at=_STALE_DROPPED_AT
                )
            ],
        )

        self._run_write([])

        self.run_query_test(_KIND_REASON_AND_EXTERNAL_ID_QUERY, expected_result=[])

    def test_writes_one_row_per_record_of_each_kind(self) -> None:
        self._run_write([_DROPPED_ROW, _CLEARED_STAFF_REFERENCE])

        self.run_query_test(
            _KIND_REASON_AND_EXTERNAL_ID_QUERY,
            expected_result=[
                {
                    "dropped_row_kind": "CLEARED_STAFF_REFERENCE",
                    "drop_reason": "IN_EXPORT_BUT_FILTERED",
                    "external_id": "S200",
                },
                {
                    "dropped_row_kind": "DROPPED_ROOT_ENTITY_ROW",
                    "drop_reason": "ABSENT_FROM_EXPORT",
                    "external_id": "P100",
                },
            ],
        )
