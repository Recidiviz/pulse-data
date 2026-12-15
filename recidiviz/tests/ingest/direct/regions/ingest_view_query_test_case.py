# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2022 Recidiviz, Inc.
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
"""An implementation of BigQueryViewTestCase with functionality specific to testing
ingest view queries.
"""
import abc
import csv
import datetime
import io
import logging

import pandas as pd

from recidiviz.big_query.address_overrides import BigQueryAddressOverrides
from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_sqlglot_helpers import get_undocumented_ctes
from recidiviz.common.constants.states import StateCode
from recidiviz.common.constants.tenants import Tenant
from recidiviz.common.io.local_file_contents_handle import LocalFileContentsHandle
from recidiviz.ingest.direct.dataset_config import raw_tables_dataset_for_region
from recidiviz.ingest.direct.external_id_type_helpers import (
    external_id_types_by_state_code,
)
from recidiviz.ingest.direct.ingest_mappings.ingest_view_contents_context import (
    IngestViewContentsContext,
)
from recidiviz.ingest.direct.types.direct_ingest_instance import DirectIngestInstance
from recidiviz.ingest.direct.views.direct_ingest_view_query_builder import (
    UPDATE_DATETIME_PARAM_NAME,
    DirectIngestViewQueryBuilder,
)
from recidiviz.persistence.entity.activity import entities as state_entities
from recidiviz.persistence.entity.entities_module_context_factory import (
    entities_module_context_for_module,
)
from recidiviz.persistence.entity.entity_utils import print_entity_trees
from recidiviz.source_tables.identity_service_export_names import (
    identity_service_export_dataset_for_tenant,
)
from recidiviz.tests.big_query.big_query_emulator_input_schema_json import SeededTable
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)
from recidiviz.tests.big_query.sqlglot_helpers import (
    check_query_is_not_ordered_outside_of_windows,
)
from recidiviz.tests.ingest.direct.fixture_util import (
    SHARED_CODE_FILE_FIXTURE_NAME,
    fixture_path_for_address,
    ingest_mapping_output_fixture_path,
    uses_shared_code_file_fixture,
)
from recidiviz.tests.ingest.direct.identity_service_export_table_fixture import (
    IdentityServiceExportTableFixture,
)
from recidiviz.tests.ingest.direct.raw_data_fixture import RawDataFixture
from recidiviz.tests.ingest.direct.regions.base_ingest_test_cases import (
    BaseStateIngestTestCase,
    validate_view_launches_in_test_context,
)
from recidiviz.tests.ingest.direct.regions.ingest_view_cte_comment_exemptions import (
    THESE_INGEST_VIEWS_HAVE_UNDOCUMENTED_CTES,
)
from recidiviz.tests.utils.discovery_guard import DiscoveryGuardMeta
from recidiviz.utils.environment import in_ci

# Raw data upper bound for queries that read no raw data rows: the output schema and
# linting checks, and tests whose fixtures are all empty. Only whether the query is
# valid depends on it.
UPPER_BOUND_DATETIME_FOR_QUERIES_WITHOUT_RAW_DATA = datetime.datetime(2026, 1, 1)


def lint_ingest_view_query(
    *,
    ingest_view: DirectIngestViewQueryBuilder,
    raw_data_datetime_upper_bound: datetime.datetime,
    state_code: StateCode,
) -> None:
    """Does advanced checks of ingest view queries for efficiency and documentation."""
    query = ingest_view.build_query(
        query_structure_config=DirectIngestViewQueryBuilder.QueryStructureConfig(
            raw_data_source_instance=DirectIngestInstance.PRIMARY,
            raw_data_datetime_upper_bound=raw_data_datetime_upper_bound,
            parent_address_overrides=None,
        )
    )
    check_ingest_view_ctes_are_documented(query, ingest_view, state_code)
    try:
        check_query_is_not_ordered_outside_of_windows(query)
    except ValueError as ve:
        msg = (
            f"Found unnecessary ORDER BY statement in ingest view '{ingest_view.ingest_view_name}'\n"
            "Ingest view queries with ordered results are unnecessarily inefficient."
        )
        raise ValueError(msg) from ve


def check_ingest_view_ctes_are_documented(
    query: str,
    ingest_view: DirectIngestViewQueryBuilder,
    state_code: StateCode,
) -> None:
    """Throws if the view has CTEs that are not properly documented with a comment,
    or if CTEs that are now documented are still listed in the exemptions list.
    """
    undocumented_ctes = get_undocumented_ctes(query)
    ingest_view_name = ingest_view.ingest_view_name

    view_exemptions = THESE_INGEST_VIEWS_HAVE_UNDOCUMENTED_CTES.get(state_code, {})
    allowed_undocumented_ctes = set(view_exemptions.get(ingest_view_name, []))

    unexpected_undocumented_ctes = undocumented_ctes - allowed_undocumented_ctes
    if unexpected_undocumented_ctes:
        undocumented_ctes_str = ", ".join(unexpected_undocumented_ctes)
        raise ValueError(
            f"Query {ingest_view_name} has undocumented CTEs: "
            f"{undocumented_ctes_str}"
        )
    exempt_ctes_that_are_documented = allowed_undocumented_ctes - undocumented_ctes
    if exempt_ctes_that_are_documented:
        raise ValueError(
            f"Found CTEs for query {ingest_view_name} that are now "
            f"documented: {sorted(exempt_ctes_that_are_documented)}. Please remove "
            f"these from the THESE_INGEST_VIEWS_HAVE_UNDOCUMENTED_CTES list."
        )
    if ingest_view_name in view_exemptions:
        if not view_exemptions[ingest_view_name]:
            raise ValueError(
                f"Query {ingest_view_name} has all CTEs documented - please remove "
                f"its empty entry from THESE_INGEST_VIEWS_HAVE_UNDOCUMENTED_CTES."
            )


class StateIngestViewAndMappingTestCase(
    BigQueryEmulatorTestCase,
    BaseStateIngestTestCase,
    # Enforce at class creation time that every subclass declares __test__
    # explicitly and that only still-abstract base classes opt out of
    # discovery.
    metaclass=DiscoveryGuardMeta,
):
    """
    This is the base test class for ingest testing, where we
      - test a query of raw data against expected results
      - test the parsing of those results against an expected entity tree

    To use this test, subclass it and add a state code and ingest view builder.
    """

    # Opt this abstract base out of discovery; concrete subclasses set
    # __test__ = True to run.
    __test__ = False

    # Every raw table each test reads is seeded into that test's own dataset when the
    # emulator boots, so no test writes to the emulator and there is nothing to clean
    # up between them. Wiping would only mean reseeding for the next test.
    wipe_emulator_data_on_teardown = False

    # Raw data upper bound for every ingest view test in this class that does not pass
    # its own to run_ingest_view_test. It also hydrates @update_timestamp, so a view
    # that references that parameter must set it here or in each test.
    raw_data_datetime_upper_bound: datetime.datetime | None = None

    # Dataset prefix holding the empty raw and export tables
    # test_validate_view_output_schema runs against, kept separate from any test's own
    # data.
    EMPTY_SOURCE_DATA_PREFIX = "empty_source_data"

    @classmethod
    @abc.abstractmethod
    def state_code(cls) -> StateCode:
        """Returns the state whose ingest view this test covers."""

    @classmethod
    @abc.abstractmethod
    def ingest_view_builder(cls) -> DirectIngestViewQueryBuilder:
        """Returns the ingest view builder this test covers."""

    @classmethod
    def raw_data_dataset_id(cls) -> str:
        """Returns the dataset the view's raw data would live in in production."""
        return raw_tables_dataset_for_region(
            state_code=cls.state_code(), instance=DirectIngestInstance.PRIMARY
        )

    @classmethod
    def raw_data_dataset_id_for_prefix(cls, prefix: str) -> str:
        """Returns the dataset holding the raw data belonging to |prefix| alone."""
        return BigQueryAddressOverrides.format_sandbox_dataset(
            prefix, cls.raw_data_dataset_id()
        )

    @classmethod
    def identity_service_export_dataset_id(cls) -> str:
        """Returns the deployed dataset holding this state's identity service
        export tables, which the un-overridden query reads."""
        return identity_service_export_dataset_for_tenant(
            Tenant.from_state_code(cls.state_code())
        )

    @classmethod
    def identity_service_export_dataset_id_for_prefix(cls, prefix: str) -> str:
        """Returns the dataset holding the identity service export table rows
        belonging to |prefix| alone."""
        return BigQueryAddressOverrides.format_sandbox_dataset(
            prefix, cls.identity_service_export_dataset_id()
        )

    @classmethod
    def characteristics_under_test(cls) -> list[str]:
        """Returns the characteristic of every ingest view test defined on this class,
        i.e. the `x` of each `test_<view name>__for__<x>` method."""
        characteristics = sorted(
            {
                cls.get_ingest_view_name_and_characteristic(name)[1]
                for name in dir(cls)
                if cls.INGEST_TEST_NAME_REGEX.match(name)
                and callable(getattr(cls, name))
            }
        )
        if cls.EMPTY_SOURCE_DATA_PREFIX in characteristics:
            raise ValueError(
                f"Class [{cls.__name__}] has a test for characteristic "
                f"[{cls.EMPTY_SOURCE_DATA_PREFIX}], which is reserved for the empty "
                f"source tables seeded for test_validate_view_output_schema. Rename "
                f"the test."
            )
        return characteristics

    @classmethod
    def _fixtures_by_file_tag(
        cls, *, shared_code_files: bool
    ) -> dict[str, RawDataFixture]:
        """Returns this view's raw data dependencies, keyed by file tag, restricted to
        either the ones whose fixture is shared across tests or the ones whose is not.
        """
        return {
            dependency.raw_file_config.file_tag: RawDataFixture(
                dependency.raw_file_config
            )
            for dependency in cls.ingest_view_builder().raw_table_dependency_configs
            if uses_shared_code_file_fixture(
                cls.state_code(), dependency.raw_file_config
            )
            is shared_code_files
        }

    @classmethod
    def _export_table_fixtures(cls) -> list[IdentityServiceExportTableFixture]:
        """Returns a fixture for each identity service export table this view
        depends on."""
        return [
            IdentityServiceExportTableFixture(
                Tenant.from_state_code(cls.state_code()), dependency.export_table_id
            )
            for dependency in cls.ingest_view_builder().identity_export_table_dependency_configs
        ]

    @classmethod
    def get_seeded_tables(cls) -> list[SeededTable]:
        """Returns every raw and identity service export table every test in this class
        reads, for the emulator to create and populate as it boots.

        Tables whose fixture varies by test are seeded once per test, each into its own
        dataset, and read by way of the address overrides built in
        source_table_address_overrides(). Shared code files do not vary, so they are seeded
        once into the region's real raw data dataset and left un-overridden - copying
        them per test would mean seeding the same multi-megabyte fixture several times
        over.

        Together this lets one emulator serve the whole class without any test loading
        fixtures over HTTP or cleaning up after itself.
        """
        seeded_tables = [
            fixture.to_seeded_table(
                test_identifier=SHARED_CODE_FILE_FIXTURE_NAME,
                dataset_id=cls.raw_data_dataset_id(),
            )
            for fixture in cls._fixtures_by_file_tag(shared_code_files=True).values()
        ]
        per_test_fixtures = cls._fixtures_by_file_tag(shared_code_files=False)
        seeded_tables.extend(
            fixture.to_seeded_table(
                test_identifier=characteristic,
                dataset_id=cls.raw_data_dataset_id_for_prefix(characteristic),
            )
            for characteristic in cls.characteristics_under_test()
            for fixture in per_test_fixtures.values()
        )
        # test_validate_view_output_schema runs the view against empty raw tables.
        seeded_tables.extend(
            fixture.to_empty_seeded_table(
                dataset_id=cls.raw_data_dataset_id_for_prefix(
                    cls.EMPTY_SOURCE_DATA_PREFIX
                )
            )
            for fixture in per_test_fixtures.values()
        )
        # Identity service export tables the view depends on are seeded like
        # per-test raw fixtures: once per test, each into its own dataset, which
        # the query reads by way of the dataset override registered in
        # source_table_address_overrides().
        export_table_fixtures = cls._export_table_fixtures()
        seeded_tables.extend(
            fixture.to_seeded_table(
                test_identifier=characteristic,
                dataset_id=cls.identity_service_export_dataset_id_for_prefix(
                    characteristic
                ),
            )
            for characteristic in cls.characteristics_under_test()
            for fixture in export_table_fixtures
        )
        seeded_tables.extend(
            fixture.to_empty_seeded_table(
                dataset_id=cls.identity_service_export_dataset_id_for_prefix(
                    cls.EMPTY_SOURCE_DATA_PREFIX
                )
            )
            for fixture in export_table_fixtures
        )
        return seeded_tables

    @classmethod
    def source_table_address_overrides(cls, prefix: str) -> BigQueryAddressOverrides:
        """Returns overrides pointing the source tables whose data varies by test
        (raw tables and identity service export tables) at the datasets seeded for
        |prefix|, so the query reads only that test's data.

        Shared code files are deliberately left out: they are seeded once, in the real
        raw data dataset, which is where an un-overridden query already looks for them.
        """
        builder = BigQueryAddressOverrides.Builder(sandbox_prefix=prefix)
        raw_data_dataset_id = cls.raw_data_dataset_id()
        for file_tag in cls._fixtures_by_file_tag(shared_code_files=False):
            builder.register_sandbox_override_for_address(
                BigQueryAddress(dataset_id=raw_data_dataset_id, table_id=file_tag)
            )
        if cls._export_table_fixtures():
            builder.register_sandbox_override_for_entire_dataset(
                cls.identity_service_export_dataset_id()
            )
        return builder.build()

    @classmethod
    def latest_fixture_update_datetime(cls, characteristic: str) -> datetime.datetime:
        """Returns the latest update_datetime across every raw fixture the test for
        |characteristic| reads, including shared code files. This is the raw data
        upper bound for views that do not reference @update_timestamp, for which the
        bound only filters rows; as the latest row's datetime, it filters none, just
        as production's bound (the max upper bound across a view's raw data
        dependencies) never does.

        Empty fixtures are skipped, since tests often leave some dependencies empty
        on purpose. If every fixture is empty, the bound cannot affect the result, so
        this returns UPPER_BOUND_DATETIME_FOR_QUERIES_WITHOUT_RAW_DATA.
        """
        max_update_datetimes = [
            fixture.max_update_datetime(SHARED_CODE_FILE_FIXTURE_NAME)
            for fixture in cls._fixtures_by_file_tag(shared_code_files=True).values()
        ] + [
            fixture.max_update_datetime(characteristic)
            for fixture in cls._fixtures_by_file_tag(shared_code_files=False).values()
        ]
        return max(
            (dt for dt in max_update_datetimes if dt is not None),
            default=UPPER_BOUND_DATETIME_FOR_QUERIES_WITHOUT_RAW_DATA,
        )

    def setUp(self) -> None:
        super().setUp()
        self.ingest_view_manifest_compiler = self.build_ingest_view_manifest_compiler()

    def test_validate_view_output_schema(self) -> None:
        """This test runs for all subclasses of StateIngestViewTestCase and enforces:
        * The view compiles and runs against empty raw data and export tables
        * The output schema of the view query matches the column names / types defined
          in the `input_columns` dictionary in this view's ingest mappings YAML file.
        * The output schema of this view query does not have any REPEATED fields (not
          supported by ingest mappings).
        """
        ingest_view_name = self.ingest_view_builder().ingest_view_name
        # The empty copies of this view's raw tables were created when the emulator
        # booted - see get_seeded_tables().
        view_query = self.ingest_view_builder().build_query(
            query_structure_config=DirectIngestViewQueryBuilder.QueryStructureConfig(
                raw_data_source_instance=DirectIngestInstance.PRIMARY,
                raw_data_datetime_upper_bound=UPPER_BOUND_DATETIME_FOR_QUERIES_WITHOUT_RAW_DATA,
                parent_address_overrides=self.source_table_address_overrides(
                    self.EMPTY_SOURCE_DATA_PREFIX
                ),
            )
        )
        query_job = self.bq_client.run_query_async(
            query_str=view_query, use_query_cache=True
        )
        view_output_schema = query_job.result().schema

        for field in view_output_schema:
            if field.mode == "REPEATED":
                raise ValueError(
                    f"Found field {field.name} in view {ingest_view_name} with "
                    f"REPEATED mode. REPEATED mode fields not supported in ingest "
                    f"views. If you need to map a list of items, serialize to a "
                    f"comma-separated string and use $iterable to iterate over the "
                    f"items. OR you can serialize to JSON and use "
                    f"$split_json/$iterable to iterate over the items."
                )

        expected_mappings_input_column_to_type = {
            field.name: field.field_type for field in view_output_schema
        }
        manifest_compiler = self.build_ingest_view_manifest_compiler()
        manifest = manifest_compiler.compile_manifest(ingest_view_name=ingest_view_name)
        actual_mappings_input_column_to_type = manifest.input_column_to_type

        self.assertEqual(
            expected_mappings_input_column_to_type,
            actual_mappings_input_column_to_type,
            f"The input_columns configuration in the mappings YAML for view "
            f"{ingest_view_name} does not match the actual output of the view query.",
        )

    def run_ingest_view_test(
        self,
        create_expected_output: bool = False,
        *,
        raw_data_datetime_upper_bound: datetime.datetime | None = None,
    ) -> None:
        """Runs the ingest view query for this test's IngestViewBuilder and compares
        against expected results.

        Args:
            create_expected_output: If True, writes the query's results and the
                mapping output as this test's expected fixtures instead of comparing.
                Never allowed in CI.
            raw_data_datetime_upper_bound: Raw data upper bound for this test, which
                also hydrates @update_timestamp. Overrides the class's
                raw_data_datetime_upper_bound. When neither is set, the view must not
                reference @update_timestamp, and the bound is the latest
                update_datetime among the test's fixtures.
        """
        if in_ci() and create_expected_output:
            raise ValueError("Cannot have create_expected_output=True in the CI.")
        expected_ingest_view_name = self.ingest_view_builder().ingest_view_name

        # self.id() is from unittest.TestCase
        # https://docs.python.org/3/library/unittest.html#unittest.TestCase.id
        *_, file_name, _class_name, test_name = self.id().split(".")

        if file_name != f"view_{expected_ingest_view_name}_test":
            raise ValueError(
                f"Ingest view test is in an unexpected file. Expected 'view_{expected_ingest_view_name}_test.py'"
            )

        (
            ingest_view_name,
            characteristic,
        ) = self.get_ingest_view_name_and_characteristic(test_name)

        if ingest_view_name != expected_ingest_view_name:
            self.fail(f"Test must begin with `test_{expected_ingest_view_name}`")

        # This test's raw data was seeded into its own dataset when the emulator
        # booted - see get_seeded_tables().
        results = self._run_ingest_view_query(
            characteristic=characteristic,
            raw_data_datetime_upper_bound=self.resolve_raw_data_datetime_upper_bound(
                characteristic=characteristic,
                test_raw_data_datetime_upper_bound=raw_data_datetime_upper_bound,
            ),
        )

        expected_output_fixture_path = fixture_path_for_address(
            self.state_code(),
            BigQueryAddress(
                dataset_id=f"{self.state_code().value.lower()}_ingest_view_results",
                table_id=ingest_view_name,
            ),
            characteristic,
        )
        if create_expected_output:
            self.create_directory_for_characteristic_level_fixtures(
                expected_output_fixture_path, characteristic
            )
        self.compare_results_to_fixture(
            results,
            expected_output_fixture_path,
            create_expected=create_expected_output,
            expect_missing_fixtures_on_empty_results=False,
            expect_unique_output_rows=True,
        )
        # After ingest view results are compared, run the ingest mapping test
        self._run_ingest_mapping_test(
            create_expected_output=create_expected_output,
            ingest_view_name=ingest_view_name,
            characteristic=characteristic,
        )

    @classmethod
    def resolve_raw_data_datetime_upper_bound(
        cls,
        *,
        characteristic: str,
        test_raw_data_datetime_upper_bound: datetime.datetime | None,
    ) -> datetime.datetime:
        """Returns the raw data upper bound for the test for |characteristic|:
        |test_raw_data_datetime_upper_bound| if set, otherwise the class's
        raw_data_datetime_upper_bound, otherwise the latest update_datetime among the
        test's fixtures.

        Raises if the view references @update_timestamp but neither bound is set. Also
        raises if the chosen bound would filter out any row of the test's own fixtures,
        or every row of a shared code file. A bound may select an older snapshot of a
        shared code file, but must keep the full scenario the test's own fixtures set
        up.
        """
        upper_bound = (
            test_raw_data_datetime_upper_bound or cls.raw_data_datetime_upper_bound
        )
        ingest_view_name = cls.ingest_view_builder().ingest_view_name
        if upper_bound is None:
            if cls.ingest_view_builder().uses_update_timestamp_param:
                raise ValueError(
                    f"Ingest view [{ingest_view_name}] references "
                    f"@{UPDATE_DATETIME_PARAM_NAME}, so its test for characteristic "
                    f"[{characteristic}] must choose the date that parameter hydrates "
                    f"to. Set raw_data_datetime_upper_bound on [{cls.__name__}], or "
                    f"pass raw_data_datetime_upper_bound=... to run_ingest_view_test() "
                    f"in this test."
                )
            return cls.latest_fixture_update_datetime(characteristic)

        for file_tag, fixture in cls._fixtures_by_file_tag(
            shared_code_files=False
        ).items():
            max_update_datetime = fixture.max_update_datetime(characteristic)
            if max_update_datetime is not None and upper_bound < max_update_datetime:
                raise ValueError(
                    f"raw_data_datetime_upper_bound [{upper_bound.isoformat()}] for "
                    f"the [{ingest_view_name}] test for characteristic "
                    f"[{characteristic}] is earlier than the latest row in raw data "
                    f"fixture [{file_tag}] (update_datetime "
                    f"[{max_update_datetime.isoformat()}]), so the query would drop "
                    f"rows the test sets up. Choose a raw_data_datetime_upper_bound on "
                    f"or after [{max_update_datetime.isoformat()}]."
                )
        for file_tag, fixture in cls._fixtures_by_file_tag(
            shared_code_files=True
        ).items():
            min_update_datetime = fixture.min_update_datetime(
                SHARED_CODE_FILE_FIXTURE_NAME
            )
            if min_update_datetime is not None and upper_bound < min_update_datetime:
                raise ValueError(
                    f"raw_data_datetime_upper_bound [{upper_bound.isoformat()}] for "
                    f"the [{ingest_view_name}] test for characteristic "
                    f"[{characteristic}] is earlier than every row in shared code file "
                    f"fixture [{file_tag}] (earliest update_datetime "
                    f"[{min_update_datetime.isoformat()}]), so the query would read "
                    f"none of that table. Choose a raw_data_datetime_upper_bound on or "
                    f"after [{min_update_datetime.isoformat()}]."
                )
        return upper_bound

    def _run_ingest_view_query(
        self, *, characteristic: str, raw_data_datetime_upper_bound: datetime.datetime
    ) -> pd.DataFrame:
        """Uses the ingest view query run by Dataflow pipelines to query the raw data
        seeded for |characteristic|."""
        view_query = self.ingest_view_builder().build_query(
            query_structure_config=DirectIngestViewQueryBuilder.QueryStructureConfig(
                raw_data_source_instance=DirectIngestInstance.PRIMARY,
                raw_data_datetime_upper_bound=raw_data_datetime_upper_bound,
                parent_address_overrides=self.source_table_address_overrides(
                    characteristic
                ),
            )
        )
        query_job = self.bq_client.run_query_async(
            query_str=view_query, use_query_cache=False
        )

        results = query_job.result().to_dataframe()

        # Log results to debug log level, to see them pass --log-level DEBUG to pytest
        logging.debug(
            "Results for `%s`:\n%s",
            self.ingest_view_builder().ingest_view_name,
            results.to_string(),
        )
        return results

    def _read_from_ingest_view_results_fixture(
        self, ingest_view_name: str, characteristic: str
    ) -> list:
        """Reads a fixture file containing ingest view results."""
        input_fixture = fixture_path_for_address(
            self.state_code(),
            BigQueryAddress(
                dataset_id=f"{self.state_code().value.lower()}_ingest_view_results",
                table_id=ingest_view_name,
            ),
            characteristic,
        )
        return list(
            csv.DictReader(
                LocalFileContentsHandle(
                    input_fixture, cleanup_file=False
                ).get_contents_iterator()
            )
        )

    def _run_ingest_mapping_test(
        self,
        ingest_view_name: str,
        characteristic: str,
        create_expected_output: bool = False,
    ) -> None:
        """
        This tests that an ingest mapping produces an expected output (entity tree)
        from particular ingest view results.

        Args:
            create_expected_output:
                When True, this argument will write the expected entity tree representation
                to a file. The file name is <ingest view name>.fixture and is simply a text file.
                The path to this file arises from `ingest_view_results_parsing_fixture_path`

        Note that empty (either None or empty list) fields on entities are not written out to the file
        or string buffer for this test.
        """
        if in_ci() and create_expected_output:
            raise ValueError("Cannot have create_expected_output=True in the CI.")

        # Build input by reading in fixture, compiling the mapping, and parsing fixture data.
        ingest_view_results = self._read_from_ingest_view_results_fixture(
            ingest_view_name, characteristic
        )
        manifest = self.ingest_view_manifest_compiler.compile_manifest(
            ingest_view_name=ingest_view_name
        )

        # Check that our mapping has a defined RootEntity with
        # defined external ID types.
        if manifest.root_entity_cls not in {
            state_entities.StatePerson,
            state_entities.StateStaff,
        }:
            raise ValueError(f"Unexpected RootEntity type: {manifest.root_entity_cls}")
        allowed_id_types = external_id_types_by_state_code()[self.state_code()]
        found_id_types = manifest.root_entity_external_id_types
        if unexpected_id_types := found_id_types - allowed_id_types:
            raise ValueError(
                f"Unexpected external ID types for {manifest.root_entity_cls}: {unexpected_id_types}"
            )

        parsing_context = IngestViewContentsContext.build_for_tests(
            state_code=self.state_code(),
            feature_flag_overrides=self.feature_flag_overrides(),
        )
        validate_view_launches_in_test_context(manifest, parsing_context)
        parsed_ingest_view_results = manifest.parse_contents(
            contents_iterator=ingest_view_results,
            context=parsing_context,
        )

        # Build expected entity trees by loading the representation from a fixture
        expected_fixture_path = ingest_mapping_output_fixture_path(
            self.state_code(), ingest_view_name, characteristic
        )
        state_entity_context = entities_module_context_for_module(state_entities)
        if create_expected_output:
            self.create_directory_for_characteristic_level_fixtures(
                expected_fixture_path, characteristic
            )
            with open(expected_fixture_path, "w", encoding="utf-8") as _output_fixture:
                print_entity_trees(
                    parsed_ingest_view_results,
                    state_entity_context,
                    file_or_buffer=_output_fixture,
                )
        with open(expected_fixture_path, "r", encoding="utf-8") as _output_fixture:
            expected_trees = _output_fixture.read()

        # Actually test the ingest mapping!
        # We write the parsed entity tree representation to a string buffer
        # so that we can compare against the representation in the fixture file.
        with io.StringIO() as tree_buffer:
            print_entity_trees(
                parsed_ingest_view_results,
                state_entity_context,
                file_or_buffer=tree_buffer,
            )
            actual_trees = tree_buffer.getvalue()
        self.assertEqual(actual_trees, expected_trees)

    def test_validate_view_query_linting(self) -> None:
        lint_ingest_view_query(
            ingest_view=self.ingest_view_builder(),
            raw_data_datetime_upper_bound=UPPER_BOUND_DATETIME_FOR_QUERIES_WITHOUT_RAW_DATA,
            state_code=self.state_code(),
        )
