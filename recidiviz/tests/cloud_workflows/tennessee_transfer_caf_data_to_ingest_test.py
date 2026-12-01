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
"""Tests that the TN CAF transfer workflow agrees with the raw file config.

The workflow exports front_end_classification_scores.csv with no header row, so
the importer names each value by its position in the raw file config's columns
at the file's upload datetime. A SELECT that disagrees with the config by one
column shifts every later value into the wrong column without raising an error.
"""
import datetime
import re
import unittest

from recidiviz.common.constants.states import StateCode
from recidiviz.ingest.direct.raw_data.raw_file_configs import (
    DirectIngestRawFileConfig,
    get_region_raw_file_config,
)
from recidiviz.persistence.database.schema.persistence.schema import UsTnCafFormEdits

_WORKFLOW_PATH = "recidiviz/cloud_workflows/tennessee_transfer_caf_data_to_ingest.yaml"
_FILE_TAG = "front_end_classification_scores"
_SELECT_CLAUSE_REGEX = re.compile(r"SELECT (.*?) FROM us_tn_caf_edits", re.DOTALL)
_QUOTED_COLUMN_REGEX = re.compile(r'"([^"]+)"')


def _selected_columns() -> list[str]:
    """Returns the columns the workflow's export query selects, in query order."""
    with open(_WORKFLOW_PATH, encoding="utf-8") as workflow_file:
        contents = workflow_file.read()

    select_clause = _SELECT_CLAUSE_REGEX.search(contents)
    if select_clause is None:
        raise ValueError(f"Found no us_tn_caf_edits SELECT in [{_WORKFLOW_PATH}].")

    return _QUOTED_COLUMN_REGEX.findall(select_clause.group(1))


def _file_config() -> DirectIngestRawFileConfig:
    region_config = get_region_raw_file_config(StateCode.US_TN.value)
    return region_config.raw_file_configs[_FILE_TAG]


def _column_change_datetimes() -> list[datetime.datetime]:
    """Returns each distinct datetime at which the raw config adds or removes a
    column, oldest first. The deploy that changes the SELECT has to land between
    the last daily export before the latest of these and the first one after it.
    """
    return sorted(
        {
            update.update_datetime
            for column in _file_config().all_columns
            for update in column.update_history or []
        }
    )


class TestTennesseeTransferCafDataToIngest(unittest.TestCase):
    """Tests the TN CAF transfer workflow's export query against its consumers."""

    def test_selected_columns_match_config_columns_after_latest_change(
        self,
    ) -> None:
        latest_change = _column_change_datetimes()[-1]

        self.assertEqual(
            _file_config().column_names_at_datetime(latest_change),
            _selected_columns(),
        )

    def test_latest_change_appends_after_the_existing_columns(self) -> None:
        # Appending keeps a file exported on the wrong side of the cutover from
        # shifting existing values; the import fails on the column count instead.
        previous_change = _column_change_datetimes()[-2]
        columns_before_latest_change = _file_config().column_names_at_datetime(
            previous_change
        )

        self.assertEqual(
            columns_before_latest_change,
            _selected_columns()[: len(columns_before_latest_change)],
        )

    def test_every_selected_column_exists_on_the_orm_model(self) -> None:
        model_columns = {column.name for column in UsTnCafFormEdits.__table__.columns}

        self.assertEqual([], sorted(set(_selected_columns()) - model_columns))

    def test_every_orm_column_is_exported(self) -> None:
        # state_code partitions the Postgres table, but the ingest bucket is
        # already scoped to US_TN, so the file leaves it out.
        model_columns = {column.name for column in UsTnCafFormEdits.__table__.columns}

        self.assertEqual(
            ["state_code"], sorted(model_columns - set(_selected_columns()))
        )
