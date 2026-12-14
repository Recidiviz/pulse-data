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
"""Helpers that create normalized_state tables in the BigQuery emulator."""
from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.persistence.entity.activity import normalized_entities
from recidiviz.persistence.entity.entities_bq_schema import (
    get_bq_schema_for_entities_module,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_NORMALIZED_STATE_SCHEMA = get_bq_schema_for_entities_module(normalized_entities)


def create_normalized_state_table(
    emulator: BigQueryEmulatorTestCase, *, dataset_id: str, table_id: str
) -> BigQueryAddress:
    """Creates one empty normalized_state table in dataset_id and returns its
    address."""
    address = BigQueryAddress(dataset_id=dataset_id, table_id=table_id)
    emulator.create_mock_table(address, _NORMALIZED_STATE_SCHEMA[table_id])
    return address
