# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2023 Recidiviz, Inc.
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
"""Script for validating that a sandbox `state` or `normalized_state` dataset is
equivalent to a reference state dataset, even if they have different root entity id
schemes.

Usage:
    python -m recidiviz.tools.ingest.testing.validate_state_dataset \
        --output_sandbox_prefix PREFIX \
        --state_code_filter STATE_CODE \
        --reference_state_dataset DATASET_ID \
        --sandbox_state_dataset DATASET_ID \
        --schema_type {state,normalized_state} \
        [--sandbox_state_project_id PROJECT_ID] \
        [--reference_state_project_id PROJECT_ID]


Examples:
    python -m recidiviz.tools.ingest.testing.validate_state_dataset \
        --output_sandbox_prefix my_prefix \
        --state_code_filter US_CA \
        --reference_state_dataset us_ca_state \
        --sandbox_state_dataset another_prefix_us_ca_state \
        --schema_type state

    python -m recidiviz.tools.ingest.testing.validate_state_dataset \
        --output_sandbox_prefix my_prefix \
        --state_code_filter US_CA \
        --reference_state_dataset us_ca_normalized_state \
        --sandbox_state_dataset another_prefix_us_ca_normalized_state \
        --schema_type normalized_state
"""
import argparse
from types import ModuleType
from typing import Dict, Optional, Type

import attr
import pandas as pd
from google.cloud.bigquery import DatasetReference
from more_itertools import one

from recidiviz.big_query.address_overrides import BigQueryAddressOverrides
from recidiviz.big_query.big_query_address import ProjectSpecificBigQueryAddress
from recidiviz.big_query.big_query_client import BigQueryClient, BigQueryClientImpl
from recidiviz.common.constants.states import StateCode
from recidiviz.persistence.entity.activity import entities, normalized_entities
from recidiviz.persistence.entity.base_entity import Entity, RootEntity
from recidiviz.persistence.entity.entity_utils import (
    get_entity_class_in_module_with_table_id,
)
from recidiviz.source_tables.activity_pipeline_output_table_collector import (
    build_normalized_state_output_source_table_collection,
    build_state_output_source_table_collection,
)
from recidiviz.source_tables.source_table_config import (
    SourceTableCollection,
    SourceTableConfig,
)
from recidiviz.tools.calculator.compare_views import compare_table_or_view
from recidiviz.tools.calculator.create_or_update_dataflow_sandbox import (
    TEMP_DATAFLOW_DATASET_DEFAULT_TABLE_EXPIRATION_MS,
)
from recidiviz.tools.ingest.testing.state_dataset_comparison_helpers import (
    REFERENCE_SIDE,
    SANDBOX_SIDE,
    build_comparable_rows_query,
    build_root_entity_id_mapping_query,
    comparison_results_df,
    differences_key_columns,
    is_comparable_table,
    is_enum_entity_table,
    root_entity_class_for_table,
    write_root_entity_link_error_tables,
)
from recidiviz.tools.utils.bigquery_helpers import (
    dataset_id_to_filter_regex,
    run_operation_for_tables_in_datasets,
)
from recidiviz.tools.utils.compare_tables_helper import (
    STATS_NEW_ERROR_RATE_COL,
    STATS_ORIGINAL_ERROR_RATE_COL,
    CompareTablesResult,
)
from recidiviz.tools.utils.script_helpers import prompt_for_confirmation
from recidiviz.utils.environment import GCP_PROJECT_PRODUCTION, GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override
from recidiviz.utils.types import assert_subclass


class StateDatasetValidator:
    """Helper class for validating a `state` dataset against a reference `state`
    dataset.
    """

    def __init__(
        self,
        reference_state_dataset: str,
        reference_state_project_id: str,
        sandbox_state_dataset: str,
        sandbox_state_project_id: str,
        output_sandbox_prefix: str,
        state_code_filter: StateCode,
        entities_module: ModuleType,
        schema_type: str,
    ) -> None:
        self.state_code_filter = state_code_filter
        self.reference_dataset = DatasetReference.from_string(
            reference_state_dataset, default_project=reference_state_project_id
        )
        self.sandbox_dataset = DatasetReference.from_string(
            sandbox_state_dataset, default_project=sandbox_state_project_id
        )

        self.output_project_id = GCP_PROJECT_STAGING
        self.output_dataset_id = BigQueryAddressOverrides.format_sandbox_dataset(
            prefix=output_sandbox_prefix,
            dataset_id=f"state_validation_results_{state_code_filter.value.lower()}",
        )
        self.bq_client = BigQueryClientImpl(project_id=self.output_project_id)
        self.entities_module = entities_module

        with local_project_id_override(reference_state_project_id):
            self.source_table_collection = self.get_source_table_collection(
                state_code_filter, schema_type
            )

    def get_source_table_collection(
        self, state_code: StateCode, schema_type: str
    ) -> SourceTableCollection:
        if schema_type == "state":
            return build_state_output_source_table_collection(state_code)
        if schema_type == "normalized_state":
            return build_normalized_state_output_source_table_collection(state_code)
        raise ValueError(f"Unexpected schema_type: {schema_type}")

    def _source_table(self, table_id: str) -> SourceTableConfig:
        source_tables = [
            t
            for t in self.source_table_collection.source_tables
            if t.address.table_id == table_id
        ]
        if len(source_tables) != 1:
            raise ValueError(
                f"Found incorrect number of source tables for {table_id}: [{[t.address for t in self.source_table_collection.source_tables]}]"
            )
        return one(source_tables)

    def _dataset_name_for_dataset(self, dataset: DatasetReference) -> str:
        if dataset == self.reference_dataset:
            return REFERENCE_SIDE
        if dataset == self.sandbox_dataset:
            return SANDBOX_SIDE
        raise ValueError(f"Unexpected dataset {dataset}")

    def root_entity_id_mappings_address(
        self, root_entity_cls: Type[Entity]
    ) -> ProjectSpecificBigQueryAddress:
        root_entity_id_col = root_entity_cls.get_primary_key_column_name()
        return ProjectSpecificBigQueryAddress(
            project_id=self.output_project_id,
            dataset_id=self.output_dataset_id,
            table_id=f"{root_entity_id_col}s_mapping",
        )

    def build_root_entity_id_mapping(self, root_entity_cls: Type[Entity]) -> None:
        mappings_address = self.root_entity_id_mappings_address(
            root_entity_cls=root_entity_cls
        )

        query = build_root_entity_id_mapping_query(
            root_entity_cls=root_entity_cls,
            reference_dataset=self.reference_dataset,
            sandbox_dataset=self.sandbox_dataset,
            state_code=self.state_code_filter,
            require_identical_external_id_sets=False,
        )
        self.bq_client.create_table_from_query(
            address=mappings_address.to_project_agnostic_address(),
            query=query,
            use_query_cache=False,
            overwrite=True,
        )

    def output_root_entity_id_mapping_errors(
        self, root_entity_cls: Type[Entity]
    ) -> Dict[ProjectSpecificBigQueryAddress, int]:
        """Outputs a set of error tables that show discrepancies in root entities
        between the two `state` datasets.
        """
        return write_root_entity_link_error_tables(
            bq_client=self.bq_client,
            root_entity_cls=root_entity_cls,
            reference_dataset=self.reference_dataset,
            sandbox_dataset=self.sandbox_dataset,
            state_code=self.state_code_filter,
            output_dataset_id=self.output_dataset_id,
        )

    def _materialize_comparable_table(
        self,
        dataset: DatasetReference,
        state_table_id: str,
    ) -> ProjectSpecificBigQueryAddress:
        """For the given state dataset table, generates a query that produces results
        for that table that can be compared against results from another dataset, then
        materializes the results of that query and returns the results address.
        """
        dataset_name = self._dataset_name_for_dataset(dataset)
        comparable_rows_query = build_comparable_rows_query(
            entities_module=self.entities_module,
            source_table=self._source_table(state_table_id),
            dataset=dataset,
            side=dataset_name,
            root_entity_id_mapping=self.root_entity_id_mappings_address(
                root_entity_class_for_table(
                    entities_module=self.entities_module, table_id=state_table_id
                )
            ),
        )
        comparable_table_address = ProjectSpecificBigQueryAddress(
            project_id=self.bq_client.project_id,
            dataset_id=self.output_dataset_id,
            table_id=f"{state_table_id}_{dataset_name}_comparable",
        )

        self.bq_client.create_table_from_query(
            address=comparable_table_address.to_project_agnostic_address(),
            query=comparable_rows_query,
            use_query_cache=False,
            overwrite=True,
        )
        return comparable_table_address

    def _generate_table_specific_comparison_result(
        self,
        client: BigQueryClient,  # pylint: disable=unused-argument
        reference_table_address: ProjectSpecificBigQueryAddress,
    ) -> Optional[CompareTablesResult]:
        """For a given table in the `state` dataset (e.g. state_charge), runs a set of
        validation queries that will get materialized to tables in the output dataset,
        then returns a result with some stats about the comparison.

        Returns None if the table is not supported for comparison.
        """
        state_table_id = reference_table_address.table_id
        if not is_comparable_table(
            entities_module=self.entities_module, table_id=state_table_id
        ):
            return None

        comparable_reference_table_address = self._materialize_comparable_table(
            dataset=self.reference_dataset,
            state_table_id=state_table_id,
        )

        comparable_sandbox_table_address = self._materialize_comparable_table(
            dataset=self.sandbox_dataset,
            state_table_id=state_table_id,
        )

        return compare_table_or_view(
            address_original=comparable_reference_table_address,
            address_new=comparable_sandbox_table_address,
            comparison_output_dataset_id=self.output_dataset_id,
            primary_keys=differences_key_columns(
                entities_module=self.entities_module, table_id=state_table_id
            ),
            grouping_columns=None,
        )

    def run_validation(self) -> None:
        """Runs the full suite of `state` dataset validation jobs."""
        self.bq_client.create_dataset_if_necessary(
            self.output_dataset_id,
            default_table_expiration_ms=TEMP_DATAFLOW_DATASET_DEFAULT_TABLE_EXPIRATION_MS,
        )

        root_entity_errors = {}
        for root_entity_table_id in {
            assert_subclass(e, Entity).get_table_id()
            for e in RootEntity.__subclasses__()
        }:
            print(f"Building {root_entity_table_id} mapping...")

            root_entity_cls = get_entity_class_in_module_with_table_id(
                self.entities_module, root_entity_table_id
            )
            self.build_root_entity_id_mapping(root_entity_cls=root_entity_cls)

            root_entity_errors[
                root_entity_cls
            ] = self.output_root_entity_id_mapping_errors(
                root_entity_cls=root_entity_cls
            )

        print("Outputting table-specific validation results...")
        results = run_operation_for_tables_in_datasets(
            client=BigQueryClientImpl(project_id=self.output_project_id),
            prompt=None,
            operation=self._generate_table_specific_comparison_result,
            dataset_filter=dataset_id_to_filter_regex(
                self.reference_dataset.dataset_id
            ),
        )
        for table, result in results.items():
            if result is None and not is_enum_entity_table(
                entities_module=self.entities_module, table_id=table.table_id
            ):
                raise ValueError(
                    f"Skipped validation of non-enum entity {table.table_id}"
                )

        table_to_comparison_result = {
            table.table_id: result
            for table, result in results.items()
            if result is not None
        }

        validation_result = ValidationResult(
            root_entity_errors=root_entity_errors,
            table_to_comparison_result=table_to_comparison_result,
        )

        validation_result.print()

        print(f"Results can be found in dataset `{self.output_dataset_id}`.")


@attr.define(kw_only=True)
class ValidationResult:
    """Stores the result of the `state` dataset validation."""

    root_entity_errors: Dict[Type[Entity], Dict[ProjectSpecificBigQueryAddress, int]]
    table_to_comparison_result: Dict[str, CompareTablesResult]

    @property
    def full_results_df(self) -> pd.DataFrame:
        return comparison_results_df(self.table_to_comparison_result)

    def print(self) -> None:
        for root_entity_cls, errors in self.root_entity_errors.items():
            root_entity_table_id = root_entity_cls.get_table_id()
            if not errors:
                print(
                    f"✅ All {root_entity_table_id} have an exact corresponding row in "
                    f"the reference dataset."
                )
            else:
                output_dataset_id = one({a.dataset_id for a in errors})
                print(
                    f"⚠️ Found the following {root_entity_table_id} inconsistencies "
                    f"(see corresponding table in the {output_dataset_id} dataset):"
                )
                for address in sorted(errors):
                    print(f"  * {address.table_id}: {errors[address]}")
        print()
        print("Table by table comparison results:")
        print(
            self.full_results_df.sort_values(by="table_id")
            .sort_values(by=STATS_NEW_ERROR_RATE_COL, ascending=False)
            .sort_values(by=STATS_ORIGINAL_ERROR_RATE_COL, ascending=False)
            .to_string(index=False)
        )


def parse_arguments() -> argparse.Namespace:
    """Parses the arguments needed to call the desired function."""
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--reference_state_dataset",
        type=str,
        required=True,
        help="Reference dataset containing tables for the STATE schema. For example, "
        "`us_xx_state` or `normalized_state`.",
    )
    parser.add_argument(
        "--schema_type",
        type=str,
        default="state",
        choices=["state", "normalized_state"],
        required=True,
        help="Choose 'state' if you are comparing datasets with the schema defined in "
        "state/entities.py. Choose 'normalized_state' if you are comparing datsets "
        "with the schema defined in state/normalized_entities.py",
    )
    parser.add_argument(
        "--reference_state_project_id",
        dest="reference_state_project_id",
        type=str,
        choices=[GCP_PROJECT_STAGING, GCP_PROJECT_PRODUCTION],
        default=GCP_PROJECT_STAGING,
        help="The project the |reference_state_dataset| lives in.",
    )
    parser.add_argument(
        "--sandbox_state_dataset",
        type=str,
        required=True,
        help="Dataset which should be compared to |reference_state_dataset|.",
    )
    parser.add_argument(
        "--sandbox_state_project_id",
        dest="sandbox_state_project_id",
        type=str,
        choices=[GCP_PROJECT_STAGING, GCP_PROJECT_PRODUCTION],
        default=GCP_PROJECT_STAGING,
        help="The project the |sandbox_state_dataset| lives in.",
    )
    parser.add_argument(
        "--state_code_filter",
        type=StateCode,
        choices=list(StateCode),
        required=True,
        help="The state code to compare data for.",
    )
    parser.add_argument(
        "--output_sandbox_prefix",
        type=str,
        required=True,
        help="The dataset prefix for the dataset to output results to.",
    )

    return parser.parse_args()


if __name__ == "__main__":
    args = parse_arguments()

    if args.state_code_filter.value.lower() not in args.sandbox_state_dataset:
        prompt_for_confirmation(
            f"Sandbox dataset [{args.sandbox_state_dataset}] does not contain state "
            f"code filter [{args.state_code_filter.value}] in its name. Are you sure "
            f"this is the correct dataset?"
        )

    if args.schema_type == "state":
        if (
            "normalized" in args.reference_state_dataset
            or "normalized" in args.sandbox_state_dataset
        ):
            prompt_for_confirmation(
                f"Found schema_type [{args.schema_type}], but one of the input "
                f"datasets has 'normalized' in the name. Are you sure you didn't mean "
                f"to set '--schema_type=normalized_state'?"
            )
        entities_definitions_module: ModuleType = entities
    elif args.schema_type == "normalized_state":
        entities_definitions_module = normalized_entities
    else:
        raise ValueError(f"Unexpected schema_type: {args.schema_type}")

    StateDatasetValidator(
        reference_state_dataset=args.reference_state_dataset,
        reference_state_project_id=args.reference_state_project_id,
        sandbox_state_dataset=args.sandbox_state_dataset,
        sandbox_state_project_id=args.sandbox_state_project_id,
        output_sandbox_prefix=args.output_sandbox_prefix,
        state_code_filter=args.state_code_filter,
        entities_module=entities_definitions_module,
        schema_type=args.schema_type,
    ).run_validation()
