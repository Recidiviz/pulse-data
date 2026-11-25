# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2025 Recidiviz, Inc.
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
"""Tests for validate_clean_source_table_datasets"""

import unittest
from collections import defaultdict
from collections.abc import Iterator
from unittest.mock import MagicMock, create_autospec, patch

from google.cloud.bigquery import SchemaField

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_client import BigQueryClient
from recidiviz.source_tables.source_table_cleanup_validation import (
    validate_clean_source_table_datasets,
)
from recidiviz.source_tables.source_table_config import (
    SourceTableCollection,
    SourceTableCollectionUpdateConfig,
    SourceTableCollectionValidationConfig,
    SourceTableConfig,
    SourceTableUpdateGroup,
)
from recidiviz.source_tables.source_table_repository import SourceTableRepository
from recidiviz.source_tables.untracked_source_table_exemptions import (
    get_allowed_tables_in_source_table_datasets_with_no_config,
)
from recidiviz.utils.environment import DATA_PLATFORM_GCP_PROJECTS
from recidiviz.utils.metadata import local_project_id_override
from recidiviz.view_registry.deployed_source_table_repository import (
    build_source_table_repository_for_collected_schemata,
    get_all_source_table_addresses,
)


def _make_source_table_config(dataset_id: str, table_id: str) -> SourceTableConfig:
    return SourceTableConfig(
        address=BigQueryAddress(dataset_id=dataset_id, table_id=table_id),
        description="test table",
        schema_fields=[SchemaField("id", "INTEGER")],
    )


def _make_collection(
    dataset_id: str,
    table_ids: list[str],
    validation_config: SourceTableCollectionValidationConfig = SourceTableCollectionValidationConfig(),
) -> SourceTableCollection:
    configs = {
        BigQueryAddress(dataset_id=dataset_id, table_id=tid): _make_source_table_config(
            dataset_id, tid
        )
        for tid in table_ids
    }
    return SourceTableCollection(
        update_groups={SourceTableUpdateGroup.CALC},
        dataset_id=dataset_id,
        description=f"Test collection for {dataset_id}",
        update_config=SourceTableCollectionUpdateConfig.externally_managed(),
        validation_config=validation_config,
        source_tables_by_address=configs,
    )


def _make_table_list_item(table_id: str) -> MagicMock:
    """Creates a mock TableListItem with a given table_id."""
    item = MagicMock()
    item.table_id = table_id
    return item


class TestValidateCleanSourceTableDatasets(unittest.TestCase):
    """Tests for validate_clean_source_table_datasets"""

    def setUp(self) -> None:
        self.mock_bq_client = create_autospec(BigQueryClient)

    def test_passes_when_bq_matches_configs(self) -> None:
        """Validation passes when BQ tables exactly match source table configs."""
        repo = SourceTableRepository(
            source_table_collections=[
                _make_collection("my_dataset", ["table_a", "table_b"]),
            ]
        )
        self.mock_bq_client.list_tables.return_value = iter(
            [_make_table_list_item("table_a"), _make_table_list_item("table_b")]
        )

        # Should not raise
        validate_clean_source_table_datasets(
            bq_client=self.mock_bq_client,
            source_table_repository=repo,
            view_graph_output_addresses=set(),
        )

    def test_raises_on_unexpected_tables(self) -> None:
        """Validation raises when BQ has tables not in source configs."""
        repo = SourceTableRepository(
            source_table_collections=[
                _make_collection("my_dataset", ["table_a"]),
            ]
        )
        self.mock_bq_client.list_tables.return_value = iter(
            [_make_table_list_item("table_a"), _make_table_list_item("rogue_table")]
        )

        with self.assertRaises(ValueError) as ctx:
            validate_clean_source_table_datasets(
                bq_client=self.mock_bq_client,
                source_table_repository=repo,
                view_graph_output_addresses=set(),
            )
        self.assertIn("unexpected tables", str(ctx.exception))
        self.assertIn("rogue_table", str(ctx.exception))

    def test_raises_on_missing_tables(self) -> None:
        """Validation raises when source configs expect tables not in BQ."""
        repo = SourceTableRepository(
            source_table_collections=[
                _make_collection("my_dataset", ["table_a", "table_b"]),
            ]
        )
        self.mock_bq_client.list_tables.return_value = iter(
            [_make_table_list_item("table_a")]
        )

        with self.assertRaises(ValueError) as ctx:
            validate_clean_source_table_datasets(
                bq_client=self.mock_bq_client,
                source_table_repository=repo,
                view_graph_output_addresses=set(),
            )
        self.assertIn("missing expected tables", str(ctx.exception))
        self.assertIn("table_b", str(ctx.exception))

    def test_raises_on_both_unexpected_and_missing(self) -> None:
        """Validation reports both unexpected and missing tables."""
        repo = SourceTableRepository(
            source_table_collections=[
                _make_collection("my_dataset", ["expected_table"]),
            ]
        )
        self.mock_bq_client.list_tables.return_value = iter(
            [_make_table_list_item("unexpected_table")]
        )

        with self.assertRaises(ValueError) as ctx:
            validate_clean_source_table_datasets(
                bq_client=self.mock_bq_client,
                source_table_repository=repo,
                view_graph_output_addresses=set(),
            )
        error_msg = str(ctx.exception)
        self.assertIn("unexpected tables", error_msg)
        self.assertIn("unexpected_table", error_msg)
        self.assertIn("missing expected tables", error_msg)
        self.assertIn("expected_table", error_msg)

    @patch(
        "recidiviz.source_tables.source_table_cleanup_validation"
        ".get_allowed_tables_in_source_table_datasets_with_no_config",
        return_value={"my_dataset": {"legacy_table"}},
    )
    def test_legacy_tables_are_allowed(self, _mock_get_allowed: MagicMock) -> None:
        """Legacy tables in the allowlist don't trigger unexpected table errors."""
        repo = SourceTableRepository(
            source_table_collections=[
                _make_collection("my_dataset", ["table_a"]),
            ]
        )
        self.mock_bq_client.list_tables.return_value = iter(
            [_make_table_list_item("table_a"), _make_table_list_item("legacy_table")]
        )

        # Should not raise
        validate_clean_source_table_datasets(
            bq_client=self.mock_bq_client,
            source_table_repository=repo,
            view_graph_output_addresses=set(),
        )

    def test_only_check_required_tables_tolerates_extra_tables(self) -> None:
        """A dataset whose table set is externally owned tolerates untracked tables."""
        repo = SourceTableRepository(
            source_table_collections=[
                _make_collection(
                    "segment_dataset",
                    ["tracked_event"],
                    validation_config=SourceTableCollectionValidationConfig(
                        only_check_required_tables=True
                    ),
                ),
            ]
        )
        self.mock_bq_client.list_tables.return_value = iter(
            [
                _make_table_list_item("tracked_event"),
                _make_table_list_item("untracked_event"),
                _make_table_list_item("untracked_event_view"),
            ]
        )

        # Should not raise despite the untracked tables.
        validate_clean_source_table_datasets(
            bq_client=self.mock_bq_client,
            source_table_repository=repo,
            view_graph_output_addresses=set(),
        )

    def test_only_check_required_tables_still_requires_configured_tables(self) -> None:
        """only_check_required_tables tolerates extra tables but still fails when a
        configured table (one we read) is missing from BQ."""
        repo = SourceTableRepository(
            source_table_collections=[
                _make_collection(
                    "segment_dataset",
                    ["tracked_event", "missing_event"],
                    validation_config=SourceTableCollectionValidationConfig(
                        only_check_required_tables=True
                    ),
                ),
            ]
        )
        self.mock_bq_client.list_tables.return_value = iter(
            [
                _make_table_list_item("tracked_event"),
                _make_table_list_item("untracked_event"),
            ]
        )

        with self.assertRaises(ValueError) as ctx:
            validate_clean_source_table_datasets(
                bq_client=self.mock_bq_client,
                source_table_repository=repo,
                view_graph_output_addresses=set(),
            )
        error_msg = str(ctx.exception)
        self.assertIn("missing expected tables", error_msg)
        self.assertIn("missing_event", error_msg)
        # The untracked table is tolerated, not reported. (The remediation footer always
        # mentions "unexpected tables", so check the untracked table name and the
        # per-dataset error line instead.)
        self.assertNotIn("untracked_event", error_msg)
        self.assertNotIn("contains unexpected tables", error_msg)

    def test_only_check_required_tables_does_not_relax_a_strict_sibling_collection(
        self,
    ) -> None:
        # When a dataset is shared by a strict collection and an only_check_required_tables
        # one (e.g. export_archives, split across the YAML-managed and externally-managed
        # packages), the strict collection keeps the whole dataset's unexpected-tables
        # check on — the opt-out applies only when every collection on the dataset opts out.
        repo = SourceTableRepository(
            source_table_collections=[
                _make_collection("export_archives", ["strict_table"]),
                _make_collection(
                    "export_archives",
                    ["externally_managed_table"],
                    validation_config=SourceTableCollectionValidationConfig(
                        only_check_required_tables=True
                    ),
                ),
            ]
        )
        self.mock_bq_client.list_tables.return_value = iter(
            [
                _make_table_list_item("strict_table"),
                _make_table_list_item("externally_managed_table"),
                _make_table_list_item("rogue_table"),
            ]
        )

        with self.assertRaises(ValueError) as ctx:
            validate_clean_source_table_datasets(
                bq_client=self.mock_bq_client,
                source_table_repository=repo,
                view_graph_output_addresses=set(),
            )
        error_msg = str(ctx.exception)
        self.assertIn("contains unexpected tables", error_msg)
        self.assertIn("rogue_table", error_msg)

    def test_skips_empty_collections(self) -> None:
        """Collections with no expected tables (filtered by deployed_projects) are skipped."""
        empty_collection = SourceTableCollection(
            update_groups={SourceTableUpdateGroup.CALC},
            dataset_id="empty_dataset",
            description="Empty collection",
            update_config=SourceTableCollectionUpdateConfig.externally_managed(),
            source_tables_by_address={},
        )
        repo = SourceTableRepository(source_table_collections=[empty_collection])

        # list_tables should never be called for an empty collection
        validate_clean_source_table_datasets(
            bq_client=self.mock_bq_client,
            source_table_repository=repo,
            view_graph_output_addresses=set(),
        )
        self.mock_bq_client.list_tables.assert_not_called()

    def test_multiple_datasets(self) -> None:
        """Validation checks multiple datasets independently."""
        repo = SourceTableRepository(
            source_table_collections=[
                _make_collection("dataset_a", ["t1", "t2"]),
                _make_collection("dataset_b", ["t3"]),
            ]
        )

        def list_tables_side_effect(dataset_id: str) -> Iterator[MagicMock]:
            if dataset_id == "dataset_a":
                return iter([_make_table_list_item("t1"), _make_table_list_item("t2")])
            if dataset_id == "dataset_b":
                return iter([_make_table_list_item("t3")])
            return iter([])

        self.mock_bq_client.list_tables.side_effect = list_tables_side_effect

        # Should not raise
        validate_clean_source_table_datasets(
            bq_client=self.mock_bq_client,
            source_table_repository=repo,
            view_graph_output_addresses=set(),
        )

    def test_multiple_datasets_with_errors_in_one(self) -> None:
        """Errors in one dataset don't prevent checking other datasets."""
        repo = SourceTableRepository(
            source_table_collections=[
                _make_collection("good_dataset", ["t1"]),
                _make_collection("bad_dataset", ["t2"]),
            ]
        )

        def list_tables_side_effect(dataset_id: str) -> Iterator[MagicMock]:
            if dataset_id == "good_dataset":
                return iter([_make_table_list_item("t1")])
            if dataset_id == "bad_dataset":
                return iter(
                    [_make_table_list_item("t2"), _make_table_list_item("surprise")]
                )
            return iter([])

        self.mock_bq_client.list_tables.side_effect = list_tables_side_effect

        with self.assertRaises(ValueError) as ctx:
            validate_clean_source_table_datasets(
                bq_client=self.mock_bq_client,
                source_table_repository=repo,
                view_graph_output_addresses=set(),
            )
        error_msg = str(ctx.exception)
        self.assertIn("bad_dataset", error_msg)
        self.assertIn("surprise", error_msg)
        self.assertNotIn("good_dataset", error_msg)

    def test_view_graph_outputs_are_expected(self) -> None:
        repo = SourceTableRepository(
            source_table_collections=[
                _make_collection("boundary_dataset", ["my_view_materialized"]),
            ]
        )
        self.mock_bq_client.list_tables.return_value = iter(
            [
                _make_table_list_item("my_view"),
                _make_table_list_item("my_view_materialized"),
            ]
        )

        validate_clean_source_table_datasets(
            bq_client=self.mock_bq_client,
            source_table_repository=repo,
            view_graph_output_addresses={
                BigQueryAddress(dataset_id="boundary_dataset", table_id="my_view"),
                BigQueryAddress(
                    dataset_id="boundary_dataset", table_id="my_view_materialized"
                ),
            },
        )

    def test_view_graph_outputs_are_not_required(self) -> None:
        """The DAG that updates a view graph creates its views, which may happen
        after a DAG that reads the graph's outputs has validated the dataset.
        """
        repo = SourceTableRepository(
            source_table_collections=[
                _make_collection("boundary_dataset", ["my_view_materialized"]),
            ]
        )
        self.mock_bq_client.list_tables.return_value = iter(
            [_make_table_list_item("my_view_materialized")]
        )

        validate_clean_source_table_datasets(
            bq_client=self.mock_bq_client,
            source_table_repository=repo,
            view_graph_output_addresses={
                BigQueryAddress(dataset_id="boundary_dataset", table_id="my_view"),
                BigQueryAddress(
                    dataset_id="boundary_dataset", table_id="my_view_materialized"
                ),
            },
        )

    def test_view_graph_output_with_unregistered_materialized_table_is_expected(
        self,
    ) -> None:
        """No graph reads other_view_materialized, so the repository does not
        register it, but the view graph still deploys it and its view into the
        dataset.
        """
        repo = SourceTableRepository(
            source_table_collections=[
                _make_collection("boundary_dataset", ["my_view_materialized"]),
            ]
        )
        self.mock_bq_client.list_tables.return_value = iter(
            [
                _make_table_list_item("my_view_materialized"),
                _make_table_list_item("other_view"),
                _make_table_list_item("other_view_materialized"),
            ]
        )

        validate_clean_source_table_datasets(
            bq_client=self.mock_bq_client,
            source_table_repository=repo,
            view_graph_output_addresses={
                BigQueryAddress(
                    dataset_id="boundary_dataset", table_id="my_view_materialized"
                ),
                BigQueryAddress(dataset_id="boundary_dataset", table_id="other_view"),
                BigQueryAddress(
                    dataset_id="boundary_dataset", table_id="other_view_materialized"
                ),
            },
        )

    def test_raises_on_stray_table_next_to_view_graph_outputs(self) -> None:
        repo = SourceTableRepository(
            source_table_collections=[
                _make_collection("boundary_dataset", ["my_view_materialized"]),
            ]
        )
        self.mock_bq_client.list_tables.return_value = iter(
            [
                _make_table_list_item("my_view"),
                _make_table_list_item("my_view_materialized"),
                _make_table_list_item("rogue_table"),
            ]
        )

        with self.assertRaisesRegex(
            ValueError,
            r"Dataset boundary_dataset contains unexpected tables: \['rogue_table'\]\n",
        ):
            validate_clean_source_table_datasets(
                bq_client=self.mock_bq_client,
                source_table_repository=repo,
                view_graph_output_addresses={
                    BigQueryAddress(dataset_id="boundary_dataset", table_id="my_view"),
                    BigQueryAddress(
                        dataset_id="boundary_dataset", table_id="my_view_materialized"
                    ),
                },
            )


class TestExemptionListNoOverlapWithConfigs(unittest.TestCase):
    """Tests that tables in the no-config exemption list don't also have YAML configs."""

    def test_no_overlap_between_exemptions_and_yaml_configs(self) -> None:
        """Tables with YAML configs should be removed from
        ALLOWED_TABLES_IN_SOURCE_TABLE_DATASETS_WITH_NO_CONFIG.
        """
        configured_source_table_addresses = get_all_source_table_addresses()

        exempted_table_addresses: set[BigQueryAddress] = set()
        for dataset_id, exempted_tables in sorted(
            get_allowed_tables_in_source_table_datasets_with_no_config().items()
        ):
            exempted_table_addresses.update(
                {
                    BigQueryAddress(dataset_id=dataset_id, table_id=table_id)
                    for table_id in exempted_tables
                }
            )

        overlapping = configured_source_table_addresses & exempted_table_addresses

        self.assertEqual(
            overlapping,
            set(),
            "The following tables have YAML configs but are still listed in "
            "the exemption list returned by get_allowed_tables_in_source_table_datasets_with_no_config() in "
            "untracked_source_table_exemptions.py. Please remove them from "
            f"the exemption list:{BigQueryAddress.addresses_to_str(overlapping, indent_level=2)}",
        )


# TODO(OBT-50580) Remove this test once _DATASETS_WITH_MULTIPLE_COLLECTIONS is deleted
class TestDatasetsDoNotSpanUpdateGroups(unittest.TestCase):
    """Guards the invariant that lets validate_clean_source_table_datasets run against a
    repository filtered to a single update group.

    validate_clean_source_table_datasets compares every actual table in a dataset against
    the expected tables from the filtered repository. If two collections sharing a
    dataset_id carried different update_groups, filtering to one group would leave that
    dataset with a partial expected-table set, and the other group's tables would be
    falsely reported as unexpected. This asserts that never happens.
    """

    def test_collections_sharing_a_dataset_agree_on_update_groups(self) -> None:
        # Collections whose tables expire are skipped by the validation entirely, so they
        # can't cause a false "unexpected tables" error and are excluded here.
        for project_id in DATA_PLATFORM_GCP_PROJECTS:
            with local_project_id_override(project_id):
                repository = build_source_table_repository_for_collected_schemata(
                    project_id=project_id
                )

            update_groups_by_dataset: dict[
                str, set[frozenset[SourceTableUpdateGroup]]
            ] = defaultdict(set)
            for collection in repository.source_table_collections:
                if collection.default_table_expiration_ms is not None:
                    continue
                update_groups_by_dataset[collection.dataset_id].add(
                    frozenset(collection.update_groups or set())
                )

            datasets_spanning_groups = {
                dataset_id: memberships
                for dataset_id, memberships in update_groups_by_dataset.items()
                if len(memberships) > 1
            }
            self.assertEqual(
                {},
                datasets_spanning_groups,
                f"In project [{project_id}], these datasets have collections with "
                f"differing update_groups, which would break per-update-group source "
                f"table validation: {datasets_spanning_groups}",
            )
