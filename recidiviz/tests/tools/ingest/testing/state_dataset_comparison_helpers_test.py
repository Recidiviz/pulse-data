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
"""Tests for state_dataset_comparison_helpers.py."""
import datetime
import unittest

import pandas as pd
import pytest
from google.cloud import bigquery
from google.cloud.bigquery import DatasetReference
from more_itertools import one

from recidiviz.big_query.big_query_address import (
    BigQueryAddress,
    ProjectSpecificBigQueryAddress,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.persistence.entity.activity import normalized_entities
from recidiviz.persistence.entity.activity.normalized_entities import (
    NormalizedStatePerson,
)
from recidiviz.source_tables.activity_pipeline_output_table_collector import (
    build_normalized_state_output_source_table_collection,
)
from recidiviz.source_tables.source_table_config import SourceTableConfig
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)
from recidiviz.tests.tools.ingest.testing.normalized_state_emulator_utils import (
    create_normalized_state_table,
)
from recidiviz.tools.ingest.testing.state_dataset_comparison_helpers import (
    SANDBOX_SIDE,
    build_comparable_rows_query,
    build_external_id_links_query,
    build_root_entity_id_mapping_query,
    comparison_results_df,
    is_comparable_table,
    write_root_entity_link_error_tables,
)
from recidiviz.tools.utils.compare_tables_helper import CompareTablesResult

_REFERENCE_DATASET_ID = "reference_normalized_state"
_SANDBOX_DATASET_ID = "sandbox_normalized_state"
_OUTPUT_DATASET_ID = "comparison_output"
_PERSON_EXTERNAL_ID_TABLE_ID = "state_person_external_id"


@pytest.mark.uses_bq_emulator
class ExternalIdLinksTest(BigQueryEmulatorTestCase):
    """Tests for the helpers that link root entities across two state datasets."""

    def setUp(self) -> None:
        super().setUp()
        self.reference_address = create_normalized_state_table(
            self,
            dataset_id=_REFERENCE_DATASET_ID,
            table_id=_PERSON_EXTERNAL_ID_TABLE_ID,
        )
        self.sandbox_address = create_normalized_state_table(
            self, dataset_id=_SANDBOX_DATASET_ID, table_id=_PERSON_EXTERNAL_ID_TABLE_ID
        )
        self.reference_dataset = DatasetReference(
            self.project_id, _REFERENCE_DATASET_ID
        )
        self.sandbox_dataset = DatasetReference(self.project_id, _SANDBOX_DATASET_ID)

    def _load_every_link_kind(self) -> None:
        """Loads reference people 1-6 and sandbox people 11-18, where person 2
        loses ID C, person 3 splits into 13 and 14, people 4 and 5 merge into 15,
        person 6 is missing from the sandbox, and person 18 is missing from the
        reference."""
        self.load_rows_into_table(
            self.reference_address,
            [
                {
                    "person_external_id_id": 1,
                    "state_code": "US_XX",
                    "external_id": "A",
                    "id_type": "US_XX_ID",
                    "person_id": 1,
                },
                {
                    "person_external_id_id": 2,
                    "state_code": "US_XX",
                    "external_id": "B",
                    "id_type": "US_XX_ID",
                    "person_id": 2,
                },
                {
                    "person_external_id_id": 3,
                    "state_code": "US_XX",
                    "external_id": "C",
                    "id_type": "US_XX_ID",
                    "person_id": 2,
                },
                {
                    "person_external_id_id": 4,
                    "state_code": "US_XX",
                    "external_id": "D",
                    "id_type": "US_XX_ID",
                    "person_id": 3,
                },
                {
                    "person_external_id_id": 5,
                    "state_code": "US_XX",
                    "external_id": "E",
                    "id_type": "US_XX_ID",
                    "person_id": 3,
                },
                {
                    "person_external_id_id": 6,
                    "state_code": "US_XX",
                    "external_id": "F",
                    "id_type": "US_XX_ID",
                    "person_id": 4,
                },
                {
                    "person_external_id_id": 7,
                    "state_code": "US_XX",
                    "external_id": "G",
                    "id_type": "US_XX_ID",
                    "person_id": 5,
                },
                {
                    "person_external_id_id": 8,
                    "state_code": "US_XX",
                    "external_id": "H",
                    "id_type": "US_XX_ID",
                    "person_id": 6,
                },
            ],
        )
        self.load_rows_into_table(
            self.sandbox_address,
            [
                {
                    "person_external_id_id": 11,
                    "state_code": "US_XX",
                    "external_id": "A",
                    "id_type": "US_XX_ID",
                    "person_id": 11,
                },
                {
                    "person_external_id_id": 12,
                    "state_code": "US_XX",
                    "external_id": "B",
                    "id_type": "US_XX_ID",
                    "person_id": 12,
                },
                {
                    "person_external_id_id": 13,
                    "state_code": "US_XX",
                    "external_id": "D",
                    "id_type": "US_XX_ID",
                    "person_id": 13,
                },
                {
                    "person_external_id_id": 14,
                    "state_code": "US_XX",
                    "external_id": "E",
                    "id_type": "US_XX_ID",
                    "person_id": 14,
                },
                {
                    "person_external_id_id": 15,
                    "state_code": "US_XX",
                    "external_id": "F",
                    "id_type": "US_XX_ID",
                    "person_id": 15,
                },
                {
                    "person_external_id_id": 16,
                    "state_code": "US_XX",
                    "external_id": "G",
                    "id_type": "US_XX_ID",
                    "person_id": 15,
                },
                {
                    "person_external_id_id": 18,
                    "state_code": "US_XX",
                    "external_id": "J",
                    "id_type": "US_XX_ID",
                    "person_id": 18,
                },
            ],
        )

    def test_build_external_id_links_query(self) -> None:
        self._load_every_link_kind()

        self.run_query_test(
            build_external_id_links_query(
                root_entity_cls=NormalizedStatePerson,
                reference_dataset=self.reference_dataset,
                sandbox_dataset=self.sandbox_dataset,
                state_code=StateCode.US_XX,
            ),
            [
                {
                    "state_code": "US_XX",
                    "external_id": "A",
                    "id_type": "US_XX_ID",
                    "reference_person_id": 1,
                    "sandbox_person_id": 11,
                },
                {
                    "state_code": "US_XX",
                    "external_id": "B",
                    "id_type": "US_XX_ID",
                    "reference_person_id": 2,
                    "sandbox_person_id": 12,
                },
                {
                    "state_code": "US_XX",
                    "external_id": "C",
                    "id_type": "US_XX_ID",
                    "reference_person_id": 2,
                    "sandbox_person_id": None,
                },
                {
                    "state_code": "US_XX",
                    "external_id": "D",
                    "id_type": "US_XX_ID",
                    "reference_person_id": 3,
                    "sandbox_person_id": 13,
                },
                {
                    "state_code": "US_XX",
                    "external_id": "E",
                    "id_type": "US_XX_ID",
                    "reference_person_id": 3,
                    "sandbox_person_id": 14,
                },
                {
                    "state_code": "US_XX",
                    "external_id": "F",
                    "id_type": "US_XX_ID",
                    "reference_person_id": 4,
                    "sandbox_person_id": 15,
                },
                {
                    "state_code": "US_XX",
                    "external_id": "G",
                    "id_type": "US_XX_ID",
                    "reference_person_id": 5,
                    "sandbox_person_id": 15,
                },
                {
                    "state_code": "US_XX",
                    "external_id": "H",
                    "id_type": "US_XX_ID",
                    "reference_person_id": 6,
                    "sandbox_person_id": None,
                },
                {
                    "state_code": "US_XX",
                    "external_id": "J",
                    "id_type": "US_XX_ID",
                    "reference_person_id": None,
                    "sandbox_person_id": 18,
                },
            ],
            enforce_order=False,
        )

    def test_build_root_entity_id_mapping_query_one_to_one(self) -> None:
        self._load_every_link_kind()

        self.run_query_test(
            build_root_entity_id_mapping_query(
                root_entity_cls=NormalizedStatePerson,
                reference_dataset=self.reference_dataset,
                sandbox_dataset=self.sandbox_dataset,
                state_code=StateCode.US_XX,
                require_identical_external_id_sets=False,
            ),
            [
                {"reference_person_id": 1, "sandbox_person_id": 11},
                # Person 2 maps although the sandbox lost ID C.
                {"reference_person_id": 2, "sandbox_person_id": 12},
            ],
            enforce_order=False,
        )

    def test_build_root_entity_id_mapping_query_identical_sets(self) -> None:
        self._load_every_link_kind()

        self.run_query_test(
            build_root_entity_id_mapping_query(
                root_entity_cls=NormalizedStatePerson,
                reference_dataset=self.reference_dataset,
                sandbox_dataset=self.sandbox_dataset,
                state_code=StateCode.US_XX,
                require_identical_external_id_sets=True,
            ),
            [{"reference_person_id": 1, "sandbox_person_id": 11}],
            enforce_order=False,
        )

    def test_write_root_entity_link_error_tables(self) -> None:
        self._load_every_link_kind()

        error_tables = write_root_entity_link_error_tables(
            bq_client=self.bq_client,
            root_entity_cls=NormalizedStatePerson,
            reference_dataset=self.reference_dataset,
            sandbox_dataset=self.sandbox_dataset,
            state_code=StateCode.US_XX,
            output_dataset_id=_OUTPUT_DATASET_ID,
        )

        self.assertEqual(
            {
                ProjectSpecificBigQueryAddress(
                    project_id=self.project_id,
                    dataset_id=_OUTPUT_DATASET_ID,
                    table_id="multiple_sandbox_person_id_for_reference_person_id",
                ): 1,
                ProjectSpecificBigQueryAddress(
                    project_id=self.project_id,
                    dataset_id=_OUTPUT_DATASET_ID,
                    table_id="multiple_reference_person_id_for_sandbox_person_id",
                ): 1,
                # IDs C and H
                ProjectSpecificBigQueryAddress(
                    project_id=self.project_id,
                    dataset_id=_OUTPUT_DATASET_ID,
                    table_id="person_ids_missing_from_sandbox",
                ): 2,
                # ID J
                ProjectSpecificBigQueryAddress(
                    project_id=self.project_id,
                    dataset_id=_OUTPUT_DATASET_ID,
                    table_id="person_ids_missing_from_reference",
                ): 1,
            },
            error_tables,
        )
        self.run_query_test(
            f"""
            SELECT
              state_code,
              reference_person_id,
              ARRAY_TO_STRING(
                ARRAY(
                  SELECT CAST(id AS STRING)
                  FROM UNNEST(associated_sandbox_person_ids) id
                  ORDER BY id
                ),
                ","
              ) AS associated_sandbox_person_ids
            FROM `{self.project_id}.{_OUTPUT_DATASET_ID}.multiple_sandbox_person_id_for_reference_person_id`
            """,
            [
                {
                    "state_code": "US_XX",
                    "reference_person_id": 3,
                    "associated_sandbox_person_ids": "13,14",
                }
            ],
        )

    def test_write_root_entity_link_error_tables_deletes_empty_tables(self) -> None:
        self.load_rows_into_table(
            self.reference_address,
            [
                {
                    "person_external_id_id": 1,
                    "state_code": "US_XX",
                    "external_id": "A",
                    "id_type": "US_XX_ID",
                    "person_id": 1,
                }
            ],
        )
        self.load_rows_into_table(
            self.sandbox_address,
            [
                {
                    "person_external_id_id": 11,
                    "state_code": "US_XX",
                    "external_id": "A",
                    "id_type": "US_XX_ID",
                    "person_id": 11,
                }
            ],
        )

        error_tables = write_root_entity_link_error_tables(
            bq_client=self.bq_client,
            root_entity_cls=NormalizedStatePerson,
            reference_dataset=self.reference_dataset,
            sandbox_dataset=self.sandbox_dataset,
            state_code=StateCode.US_XX,
            output_dataset_id=_OUTPUT_DATASET_ID,
        )

        self.assertEqual({}, error_tables)
        for table_id in [
            "multiple_sandbox_person_id_for_reference_person_id",
            "multiple_reference_person_id_for_sandbox_person_id",
            "person_ids_missing_from_sandbox",
            "person_ids_missing_from_reference",
        ]:
            self.assertFalse(
                self.bq_client.table_exists(
                    BigQueryAddress(dataset_id=_OUTPUT_DATASET_ID, table_id=table_id)
                )
            )


def _normalized_state_source_table(table_id: str) -> SourceTableConfig:
    return one(
        t
        for t in build_normalized_state_output_source_table_collection(
            StateCode.US_XX
        ).source_tables
        if t.address.table_id == table_id
    )


@pytest.mark.uses_bq_emulator
class ComparableRowsTest(BigQueryEmulatorTestCase):
    """Tests for build_comparable_rows_query."""

    def setUp(self) -> None:
        super().setUp()
        self.sandbox_dataset = DatasetReference(self.project_id, _SANDBOX_DATASET_ID)
        self.mapping_address = BigQueryAddress(
            dataset_id=_OUTPUT_DATASET_ID, table_id="person_ids_mapping"
        )
        self.create_mock_table(
            self.mapping_address,
            [
                bigquery.SchemaField("reference_person_id", "INTEGER"),
                bigquery.SchemaField("sandbox_person_id", "INTEGER"),
            ],
        )
        self.load_rows_into_table(
            self.mapping_address,
            [{"reference_person_id": 1, "sandbox_person_id": 11}],
        )

    def _comparable_rows_query(self, table_id: str) -> str:
        return build_comparable_rows_query(
            entities_module=normalized_entities,
            source_table=_normalized_state_source_table(table_id),
            dataset=self.sandbox_dataset,
            side=SANDBOX_SIDE,
            root_entity_id_mapping=self.mapping_address.to_project_specific_address(
                self.project_id
            ),
        )

    def test_build_comparable_rows_query_entity_table(self) -> None:
        address = create_normalized_state_table(
            self,
            dataset_id=_SANDBOX_DATASET_ID,
            table_id="state_person_housing_status_period",
        )
        self.load_rows_into_table(
            address,
            [
                {
                    "state_code": "US_XX",
                    "housing_status_start_date": "2024-01-01",
                    "housing_status_end_date": "2024-06-01",
                    "housing_status_type": "PERMANENT_RESIDENCE",
                    "housing_status_type_raw_text": "PR",
                    "person_housing_status_period_id": 1101,
                    "person_id": 11,
                },
                # Person 99 is not in the mapping, so the query leaves this row out.
                {
                    "state_code": "US_XX",
                    "housing_status_start_date": "2024-02-01",
                    "housing_status_end_date": None,
                    "housing_status_type": "UNHOUSED",
                    "housing_status_type_raw_text": "U",
                    "person_housing_status_period_id": 9901,
                    "person_id": 99,
                },
            ],
        )

        self.run_query_test(
            self._comparable_rows_query("state_person_housing_status_period"),
            [
                {
                    "state_code": "US_XX",
                    "housing_status_start_date": datetime.date(2024, 1, 1),
                    "housing_status_end_date": datetime.date(2024, 6, 1),
                    "housing_status_type": "PERMANENT_RESIDENCE",
                    "housing_status_type_raw_text": "PR",
                    "comparable_person_id": 1,
                }
            ],
        )

    def test_build_comparable_rows_query_folds_enum_children(self) -> None:
        person_address = create_normalized_state_table(
            self, dataset_id=_SANDBOX_DATASET_ID, table_id="state_person"
        )
        race_address = create_normalized_state_table(
            self,
            dataset_id=_SANDBOX_DATASET_ID,
            table_id="state_person_race",
        )
        self.load_rows_into_table(
            person_address,
            [
                {
                    "state_code": "US_XX",
                    "current_address": "123 Fake St",
                    "full_name": '{"full_name": "SAMPLE PERSON"}',
                    "birthdate": "1980-01-01",
                    "gender": "FEMALE",
                    "gender_raw_text": "F",
                    "sex": "FEMALE",
                    "sex_raw_text": "F",
                    "ethnicity": "NOT_HISPANIC",
                    "ethnicity_raw_text": "N",
                    "residency_status": "PERMANENT",
                    "residency_status_raw_text": "P",
                    "current_email_address": "sample@example.com",
                    "current_phone_number": "5555555555",
                    "person_id": 11,
                }
            ],
        )
        self.load_rows_into_table(
            race_address,
            [
                {
                    "state_code": "US_XX",
                    "race": "WHITE",
                    "race_raw_text": "W",
                    "person_race_id": 1101,
                    "person_id": 11,
                },
                {
                    "state_code": "US_XX",
                    "race": "ASIAN",
                    "race_raw_text": "A",
                    "person_race_id": 1102,
                    "person_id": 11,
                },
            ],
        )

        self.run_query_test(
            self._comparable_rows_query("state_person"),
            [
                {
                    "state_code": "US_XX",
                    "current_address": "123 Fake St",
                    "full_name": '{"full_name": "SAMPLE PERSON"}',
                    "birthdate": datetime.date(1980, 1, 1),
                    "gender": "FEMALE",
                    "gender_raw_text": "F",
                    "sex": "FEMALE",
                    "sex_raw_text": "F",
                    "ethnicity": "NOT_HISPANIC",
                    "ethnicity_raw_text": "N",
                    "residency_status": "PERMANENT",
                    "residency_status_raw_text": "P",
                    "current_email_address": "sample@example.com",
                    "current_phone_number": "5555555555",
                    "comparable_person_id": 1,
                    "state_person_race_json": (
                        '[{"race":"ASIAN","race_raw_text":"A"},'
                        '{"race":"WHITE","race_raw_text":"W"}]'
                    ),
                }
            ],
        )

    def test_build_comparable_rows_query_association_table(self) -> None:
        charge_address = create_normalized_state_table(
            self, dataset_id=_SANDBOX_DATASET_ID, table_id="state_charge_v2"
        )
        sentence_address = create_normalized_state_table(
            self,
            dataset_id=_SANDBOX_DATASET_ID,
            table_id="state_sentence",
        )
        association_address = create_normalized_state_table(
            self,
            dataset_id=_SANDBOX_DATASET_ID,
            table_id="state_charge_v2_state_sentence_association",
        )
        self.load_rows_into_table(
            charge_address,
            [
                {
                    "state_code": "US_XX",
                    "external_id": "CHARGE-1",
                    "charge_v2_id": 1101,
                    "person_id": 11,
                }
            ],
        )
        self.load_rows_into_table(
            sentence_address,
            [
                {
                    "state_code": "US_XX",
                    "external_id": "SENTENCE-1",
                    "sentence_id": 1102,
                    "person_id": 11,
                }
            ],
        )
        self.load_rows_into_table(
            association_address,
            [{"state_code": "US_XX", "charge_v2_id": 1101, "sentence_id": 1102}],
        )

        self.run_query_test(
            self._comparable_rows_query("state_charge_v2_state_sentence_association"),
            [
                {
                    "state_charge_v2_comparable_person_id": 1,
                    "state_sentence_comparable_person_id": 1,
                    "state_charge_v2_external_id": "CHARGE-1",
                    "state_sentence_external_id": "SENTENCE-1",
                }
            ],
        )


class StateDatasetComparisonHelpersTest(unittest.TestCase):
    """Tests for the state dataset comparison helpers that build no SQL."""

    def test_is_comparable_table(self) -> None:
        self.assertTrue(
            is_comparable_table(
                entities_module=normalized_entities, table_id="state_person"
            )
        )
        # The race entry's parent is the root entity.
        self.assertTrue(
            is_comparable_table(
                entities_module=normalized_entities, table_id="state_person_race"
            )
        )
        # The case type entry's parent is a supervision period, not the root.
        self.assertFalse(
            is_comparable_table(
                entities_module=normalized_entities,
                table_id="state_supervision_case_type_entry",
            )
        )

    def test_comparison_results_df(self) -> None:
        stats_columns = [
            "count_original",
            "count_new",
            "in_both",
            "in_original_not_new",
            "in_new_not_original",
            "new_error_rate",
            "original_error_rate",
        ]
        person_result = CompareTablesResult(
            full_comparison_address=ProjectSpecificBigQueryAddress(
                project_id="p", dataset_id="d", table_id="state_person_full"
            ),
            differences_output_address=ProjectSpecificBigQueryAddress(
                project_id="p", dataset_id="d", table_id="state_person_differences"
            ),
            comparison_stats_df=pd.DataFrame(
                [[2, 2, 1, 1, 1, 0.5, 0.5]], columns=stats_columns
            ),
        )
        # No rows on either side, so the table is left out.
        staff_result = CompareTablesResult(
            full_comparison_address=ProjectSpecificBigQueryAddress(
                project_id="p", dataset_id="d", table_id="state_staff_full"
            ),
            differences_output_address=ProjectSpecificBigQueryAddress(
                project_id="p", dataset_id="d", table_id="state_staff_differences"
            ),
            comparison_stats_df=pd.DataFrame(
                [[0, 0, 0, 0, 0, None, None]], columns=stats_columns
            ),
        )

        pd.testing.assert_frame_equal(
            pd.DataFrame(
                [["state_person", 2, 2, 1, 1, 1, 0.5, 0.5]],
                columns=["table_id", *stats_columns],
            ),
            comparison_results_df(
                {"state_person": person_result, "state_staff": staff_result}
            ),
        )
