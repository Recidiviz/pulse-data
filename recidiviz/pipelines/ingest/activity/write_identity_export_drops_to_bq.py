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
"""PTransform that writes each DroppedRootEntityRecord and
ClearedStaffReferenceRecord to the identity_export_drop table.
"""
import datetime

import apache_beam as beam

from recidiviz.common.constants.tenants import Tenant
from recidiviz.pipelines.ingest.activity.identity_export_drop import (
    IDENTITY_EXPORT_DROP_TABLE_ID,
    ClearedStaffReferenceRecord,
    DroppedRootEntityRecord,
)
from recidiviz.pipelines.utils.beam_utils.bigquery_io_utils import WriteToBigQuery


class WriteIdentityExportDropsToBQ(beam.PTransform):
    """PTransform that writes each DroppedRootEntityRecord and
    ClearedStaffReferenceRecord to the identity_export_drop table."""

    def __init__(
        self,
        *,
        # Dataset holding the identity_export_drop table (the state's activity
        # dropped identities dataset).
        output_dataset: str,
        # Tenant stamped on every row this run writes.
        tenant: Tenant,
        # Run timestamp stamped on every row this run writes.
        dropped_at: datetime.datetime,
    ) -> None:
        super().__init__()
        self.output_dataset = output_dataset
        self.tenant = tenant
        self.dropped_at = dropped_at

    def expand(
        self,
        input_or_inputs: beam.PCollection[
            DroppedRootEntityRecord | ClearedStaffReferenceRecord
        ],
    ) -> beam.pvalue.PDone:
        # Each run fully replaces the table. WriteToBigQuery clears it when this
        # run drops nothing, so an empty run does not leave a prior run's rows
        # behind.
        return (
            input_or_inputs
            | "Convert identity export drops to BQ rows"
            >> beam.Map(
                lambda record: record.to_bq_row(
                    tenant=self.tenant, dropped_at=self.dropped_at
                )
            )
            | f"Write identity export drops to {IDENTITY_EXPORT_DROP_TABLE_ID}"
            >> WriteToBigQuery(
                output_dataset=self.output_dataset,
                output_table=IDENTITY_EXPORT_DROP_TABLE_ID,
                write_disposition=beam.io.BigQueryDisposition.WRITE_TRUNCATE,
            )
        )
