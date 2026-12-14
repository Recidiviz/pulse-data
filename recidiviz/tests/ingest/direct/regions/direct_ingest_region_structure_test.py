# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2020 Recidiviz, Inc.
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
"""Tests that each regions direct ingest directory is set up properly."""
import abc
import inspect
import os
import re
import unittest
from collections import defaultdict
from datetime import datetime
from types import ModuleType
from typing import Callable, Dict, List, Optional, Tuple

import pytest
import yaml
from mock import patch
from more_itertools import one
from parameterized import parameterized

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_utils import normalize_column_name_for_bq
from recidiviz.cloud_storage.gcsfs_path import GcsfsBucketPath, GcsfsFilePath
from recidiviz.common.constants.identity import IdentifierType
from recidiviz.common.constants.state.external_id_types import (
    US_CO_DOC_BADGE_NUMBER,
    US_CO_PARTYID,
    US_ND_DOCSTARS_EMAIL,
)
from recidiviz.common.constants.states import PLAYGROUND_STATE_INFO, StateCode
from recidiviz.common.constants.tenants import Tenant
from recidiviz.common.external_id_selection import has_shared_selection_strategy
from recidiviz.common.file_system import is_valid_code_path
from recidiviz.common.module_collector_mixin import ModuleCollectorMixin
from recidiviz.ingest.direct import direct_ingest_regions, regions, templates
from recidiviz.ingest.direct.external_id_type_helpers import (
    external_id_types_by_state_code,
)
from recidiviz.ingest.direct.feature_flags_registry import all_feature_flag_names
from recidiviz.ingest.direct.gcs.direct_ingest_gcs_file_system import (
    to_normalized_unprocessed_raw_file_name,
)
from recidiviz.ingest.direct.gcs.filename_parts import filename_parts_from_path
from recidiviz.ingest.direct.ingest_mappings.activity_ingest_view_manifest_compiler_delegate import (
    ActivityIngestViewManifestCompilerDelegate,
)
from recidiviz.ingest.direct.ingest_mappings.env_property_utils import (
    feature_flag_for_env_property,
)
from recidiviz.ingest.direct.ingest_mappings.identity_ingest_view_manifest_compiler_delegate import (
    IdentityIngestViewManifestCompilerDelegate,
)
from recidiviz.ingest.direct.ingest_mappings.ingest_view_contents_context import (
    IngestViewContentsContext,
)
from recidiviz.ingest.direct.ingest_mappings.ingest_view_manifest_collector import (
    IngestViewManifestCollector,
)
from recidiviz.ingest.direct.raw_data.direct_ingest_raw_table_migration import (
    DeleteFromRawTableMigration,
    UpdateRawTableMigration,
)
from recidiviz.ingest.direct.raw_data.direct_ingest_raw_table_migration_collector import (
    DirectIngestRawTableMigrationCollector,
)
from recidiviz.ingest.direct.raw_data.documentation_exemptions import (
    DUPLICATE_COLUMN_DESCRIPTION_EXEMPTIONS,
)
from recidiviz.ingest.direct.raw_data.raw_file_configs import (
    DirectIngestRawFileConfig,
    DirectIngestRegionRawFileConfig,
    RawTableColumnFieldType,
)
from recidiviz.ingest.direct.raw_data.state_raw_file_chunking_metadata_factory import (
    StateRawFileChunkingMetadataFactory,
)
from recidiviz.ingest.direct.regions.direct_ingest_region_utils import (
    get_existing_direct_ingest_states,
    get_existing_region_dir_paths,
)
from recidiviz.ingest.direct.types.direct_ingest_instance import DirectIngestInstance
from recidiviz.ingest.direct.types.ingest_pipeline_type import IngestPipelineType
from recidiviz.ingest.direct.views.direct_ingest_view_query_builder_collector import (
    DirectIngestViewQueryBuilderCollector,
)
from recidiviz.persistence.database.schema_type import SchemaType
from recidiviz.persistence.database.sqlalchemy_database_key import SQLAlchemyDatabaseKey
from recidiviz.pipelines.ingest.identity.identity_manifest_utils import (
    get_view_person_type,
)
from recidiviz.tests.common.constants.state.external_id_types_test import (
    get_external_id_types,
)
from recidiviz.tests.ingest.direct import direct_ingest_fixtures
from recidiviz.tests.ingest.direct import regions as regions_tests_module
from recidiviz.tests.ingest.direct.fixture_util import (
    DIRECT_INGEST_FIXTURES_ROOT,
    INGEST_MAPPING_OUTPUT_SUBDIR,
    LEGACY_INTEGRATION_INPUT_SUBDIR,
    fixture_path_for_address,
    fixture_path_for_raw_file_config,
    ingest_mapping_output_fixture_path,
)
from recidiviz.tests.ingest.direct.regions.ingest_view_query_test_case import (
    StateIngestViewAndMappingTestCase,
)
from recidiviz.tests.ingest.direct.regions.state_specific_ingest_pipeline_integration_test_case import (
    PIPELINE_INTEGRATION_TEST_NAME,
    StateSpecificIngestPipelineIntegrationTestCase,
)
from recidiviz.tools.postgres import local_persistence_helpers, local_postgres_helpers
from recidiviz.tools.postgres.local_postgres_helpers import OnDiskPostgresLaunchResult
from recidiviz.utils import environment, metadata
from recidiviz.utils.string import is_meaningful_docstring
from recidiviz.utils.types import assert_type

_REGION_REGEX = re.compile(r"us_[a-z]{2}(_[a-z]+)?")
YAML_LANGUAGE_SERVER_PRAGMA = re.compile(
    r"^# yaml-language-server: \$schema=(?P<schema_path>.*schema.json)$"
)
STATES_WITH_NO_FIXTURES = {
    StateCode.US_ID,
}
UNTESTED_INGEST_VIEWS = {
    StateCode.US_PA: {
        # TODO(#19828): Write tests for this view and remove exemption
        "board_action",
        # TODO(#19829): Write tests for this view and remove exemption
        "dbo_Miscon",
        # TODO(#19830): Write tests for this view and remove exemption
        "dbo_Offender_v2",
        # TODO(#19831): Write tests for this view and remove exemption
        "dbo_Senrec_v2",
        # TODO(#19832): Write tests for this view and remove exemption
        "doc_person_info",
        # TODO(#19834): Write tests for this view and remove exemption
        "supervision_violation",
        # TODO(#19835): Write tests for this view and remove exemption
        "supervision_violation_response",
    },
}

AUXILIARY_INGEST_UNIT_TEST_NAMES = [
    "test_validate_view_output_schema",
    "test_validate_view_query_linting",
]

# Identity-mapping-emitted (tenant, id_type) pairs with no display/stable
# selection strategy registered in recidiviz/common/external_id_selection.py.
# External ids in the Identity Service are additive, so id churn can leave an
# identity holding two active ids of one type even when no single cluster
# carries two at once; the service then rejects every update of that identity
# until a strategy is registered for the pair. Each entry records why the
# decision is deferred.
_IDENTITY_ID_TYPES_MISSING_SELECTION_STRATEGY: set[tuple[Tenant, str]] = {
    # TODO(OBT-55091): The US_CO activity mappings select among these staff ids
    # with flags set at ingest, and an id type may not have both an ingest-set
    # flag and a shared strategy (see state_specific_normalization_delegate.py).
    # Declare shared strategies when US_CO's activity pipeline moves to the
    # Identity Service and the flags retire.
    (Tenant.US_CO, US_CO_DOC_BADGE_NUMBER),
    (Tenant.US_CO, US_CO_PARTYID),
    # TODO(OBT-55733): The email external id is being removed from the
    # docstars_staff identity mapping entirely, so no strategy will ever be
    # declared for it; remove this exemption with the id.
    (Tenant.US_ND, US_ND_DOCSTARS_EMAIL),
}


@pytest.mark.uses_db
class DirectIngestRegionDirStructureBase:
    """Tests that each regions direct ingest directory is set up properly."""

    # Stores the location of the postgres DB for this test run
    postgres_launch_result: OnDiskPostgresLaunchResult

    @classmethod
    def setUpClass(cls) -> None:
        cls.postgres_launch_result = (
            local_postgres_helpers.start_on_disk_postgresql_database()
        )

    def setUp(self) -> None:
        self.operations_database_key = SQLAlchemyDatabaseKey.for_schema(
            SchemaType.OPERATIONS
        )
        local_persistence_helpers.use_on_disk_postgresql_database(
            self.postgres_launch_result, self.operations_database_key
        )

        self.bq_client_patcher = patch("google.cloud.bigquery.Client")
        self.storage_client_patcher = patch("google.cloud.storage.Client")
        self.task_client_patcher = patch("google.cloud.tasks_v2.CloudTasksClient")
        self.bq_client_patcher.start()
        self.storage_client_patcher.start()
        self.task_client_patcher.start()

    def tearDown(self) -> None:
        self.bq_client_patcher.stop()
        self.storage_client_patcher.stop()
        self.task_client_patcher.stop()

        local_persistence_helpers.teardown_on_disk_postgresql_database(
            self.operations_database_key
        )

    @classmethod
    def tearDownClass(cls) -> None:
        local_postgres_helpers.stop_and_clear_on_disk_postgresql_database(
            cls.postgres_launch_result
        )

    @property
    @abc.abstractmethod
    def state_codes(self) -> List[StateCode]:
        pass

    @property
    def region_dir_names(self) -> List[str]:
        return sorted(state_code.value.lower() for state_code in self.state_codes)

    @property
    @abc.abstractmethod
    def region_dir_paths(self) -> List[str]:
        pass

    @property
    @abc.abstractmethod
    def region_module_override(self) -> ModuleType:
        pass

    @property
    @abc.abstractmethod
    def test(self) -> unittest.TestCase:
        pass

    def test_region_dirname_matches_pattern(self) -> None:
        for d in self.region_dir_names:
            self.test.assertIsNotNone(
                re.match(_REGION_REGEX, d),
                f"Region [{d}] does not match expected region pattern.",
            )

    def test_per_pipeline_type_subdirs_exist(self) -> None:
        """Every region must have a view subdirectory and a manifest subdirectory
        for each ingest pipeline type, even if empty. Callers of the two
        collectors rely on these always existing (no missing-subdir tolerance
        on the collector side)."""
        for dir_path in self.region_dir_paths:
            for ingest_pipeline_type in IngestPipelineType:
                for subdir_name in (
                    ingest_pipeline_type.view_subdir_name,
                    ingest_pipeline_type.manifest_subdir_name,
                ):
                    subdir = os.path.join(dir_path, subdir_name)
                    self.test.assertTrue(
                        os.path.isdir(subdir),
                        f"Required subdirectory [{subdir}] does not exist for "
                        f"ingest pipeline type [{ingest_pipeline_type.value}].",
                    )

    def run_check_valid_yamls_exist_in_all_regions(
        self,
        generate_yaml_name_fn: Callable[[str], str],
        validate_contents_fn: Callable[[str, object], None],
    ) -> None:
        for dir_path in self.region_dir_paths:
            region_code = os.path.basename(dir_path)

            yaml_path = os.path.join(dir_path, generate_yaml_name_fn(region_code))
            self.test.assertTrue(
                os.path.exists(yaml_path), f"Path [{yaml_path}] does not exist."
            )
            with open(yaml_path, "r", encoding="utf-8") as ymlfile:
                file_contents = yaml.full_load(ymlfile)
                self.test.assertTrue(file_contents)
                validate_contents_fn(yaml_path, file_contents)

    def test_manifest_yaml_format(self) -> None:
        def validate_manifest_contents(file_path: str, file_contents: object) -> None:
            if not isinstance(file_contents, dict):
                self.test.fail(
                    f"File contents type [{type(file_contents)}], expected dict."
                )

            manifest_yaml_required_keys = [
                "agency_name",
                "environment",
            ]

            for k in manifest_yaml_required_keys:
                self.test.assertTrue(
                    k in file_contents, f"Key [{k}] not in [{file_path}]"
                )
                self.test.assertTrue(
                    file_contents[k], f"Contents of key [{k}] are falsy"
                )

        self.run_check_valid_yamls_exist_in_all_regions(
            lambda region_code: "manifest.yaml", validate_manifest_contents
        )

    def test_identity_config_yaml_format(self) -> None:
        def validate_identity_config_contents(
            file_path: str, file_contents: object
        ) -> None:
            if not isinstance(file_contents, dict):
                self.test.fail(
                    f"File contents type [{type(file_contents)}], expected dict."
                )

            identity_config_required_keys = ["jii", "staff"]
            for k in identity_config_required_keys:
                self.test.assertTrue(
                    k in file_contents, f"Key [{k}] not in [{file_path}]"
                )

        self.run_check_valid_yamls_exist_in_all_regions(
            lambda region_code: "identity_config.yaml",
            validate_identity_config_contents,
        )

    def test_mapping_feature_flags_are_registered(self) -> None:
        """The ingest mappings compiler intentionally validates only the *shape*
        of a `feature__`-prefixed `$env` property, so that env_property_utils
        need not depend on the feature flag registry. This test closes that
        gap: it compiles every mapping for both ingest pipeline types and asserts
        that each feature flag those mappings reference actually exists in the
        registry. It covers `launch_env` and inline `output` references alike."""
        registered_flags = set(all_feature_flag_names())

        for region_code in self.region_dir_names:
            region = direct_ingest_regions.get_direct_ingest_region(
                region_code, region_module_override=self.region_module_override
            )
            for pipeline_type, delegate in [
                (
                    IngestPipelineType.ACTIVITY,
                    ActivityIngestViewManifestCompilerDelegate(region=region),
                ),
                (
                    IngestPipelineType.IDENTITY,
                    IdentityIngestViewManifestCompilerDelegate(region=region),
                ),
            ]:
                manifest_collector = IngestViewManifestCollector(
                    region=region,
                    delegate=delegate,
                    ingest_pipeline_type=pipeline_type,
                )
                for (
                    ingest_view_name,
                    manifest,
                ) in manifest_collector.ingest_view_to_manifest.items():
                    with self.test.subTest(
                        region_code=region_code,
                        pipeline_type=pipeline_type.value,
                        ingest_view_name=ingest_view_name,
                    ):
                        env_properties_referenced = {
                            *manifest.should_launch_manifest.env_properties_referenced(),
                            *manifest.output.env_properties_referenced(),
                        }
                        referenced_flags = {
                            flag_name
                            for property_name in env_properties_referenced
                            if (
                                flag_name := feature_flag_for_env_property(
                                    property_name
                                )
                            )
                            is not None
                        }
                        if unregistered := referenced_flags - registered_flags:
                            self.test.fail(
                                f"Ingest mapping [{ingest_view_name}] for region "
                                f"[{region_code}] references feature flag(s) "
                                f"{sorted(unregistered)} that are not registered "
                                f"in recidiviz/ingest/direct/"
                                f"feature_flags_registry.py."
                            )

    def test_identity_views_declare_literal_person_type(self) -> None:
        """Every identity ingest view must author `person_type` as a literal
        enum so that a view produces fragments of a single, statically known
        person type. The identity pipeline reads this via `get_view_person_type`,
        which raises if the invariant is violated; assert it holds for every
        identity view in every region."""
        for region_code in self.region_dir_names:
            region = direct_ingest_regions.get_direct_ingest_region(
                region_code, region_module_override=self.region_module_override
            )
            manifest_collector = IngestViewManifestCollector(
                region=region,
                delegate=IdentityIngestViewManifestCompilerDelegate(region=region),
                ingest_pipeline_type=IngestPipelineType.IDENTITY,
            )
            for manifest in manifest_collector.ingest_view_to_manifest.values():
                # Raises if the view's person_type is not a literal enum.
                get_view_person_type(manifest)

    def test_identity_manifests_support_external_id_type_collection(self) -> None:
        """The identity ingest pipeline derives each tenant's valid external ID
        types by calling root_entity_external_id_types on every launchable
        identity manifest at pipeline-construction time (see
        recidiviz.pipelines.ingest.identity.expected_output_helpers). That
        property raises for any manifest that does not hydrate external_ids
        with $literal id_type values; enforce the precondition here so a
        nonconforming identity mapping fails in CI rather than at Dataflow
        launch."""
        for region_code in self.region_dir_names:
            region = direct_ingest_regions.get_direct_ingest_region(
                region_code, region_module_override=self.region_module_override
            )
            collector = IngestViewManifestCollector(
                region=region,
                delegate=IdentityIngestViewManifestCompilerDelegate(region=region),
                ingest_pipeline_type=IngestPipelineType.IDENTITY,
            )
            for ingest_view_name, manifest in collector.ingest_view_to_manifest.items():
                with self.test.subTest(
                    region_code=region_code, ingest_view_name=ingest_view_name
                ):
                    self.test.assertTrue(
                        manifest.root_entity_external_id_types,
                        f"Identity ingest view [{ingest_view_name}] for region "
                        f"[{region_code}] hydrates no external ID types.",
                    )

    def test_raw_files_yaml_parses_all_regions(self) -> None:
        for region_code in self.region_dir_names:
            region = direct_ingest_regions.get_direct_ingest_region(
                region_code, region_module_override=self.region_module_override
            )
            raw_file_manager = DirectIngestRegionRawFileConfig(
                region_code=region_code,
                region_module=self.region_module_override,
            )

            if not raw_file_manager.raw_file_configs:
                continue

            if region.is_ingest_launched_in_env() is not None:
                self.test.assertTrue(raw_file_manager.raw_file_configs)
            config_file_tags = set()
            possible_external_id_types = get_external_id_types()
            for config in raw_file_manager.raw_file_configs.values():
                self.assertNoDuplicateColumnDescriptions(config)
                self.test.assertTrue(
                    config.file_tag not in config_file_tags,
                    f"Multiple raw file configs defined with the same "
                    f"file_tag [{config.file_tag}]",
                )
                config_file_tags.add(config.file_tag)

                path = GcsfsFilePath.from_directory_and_file_name(
                    GcsfsBucketPath("fake-bucket"),
                    to_normalized_unprocessed_raw_file_name(
                        f"{config.file_tag}.csv",
                    ),
                )
                parts = filename_parts_from_path(path)
                self.test.assertEqual(parts.file_tag, config.file_tag)

                # Assert that normalized column names in the config match the output of
                # the column name normalizer function
                external_id_type_categories: Dict[str, RawTableColumnFieldType] = {}
                for column in config.current_columns:
                    normalized_column_name = normalize_column_name_for_bq(column.name)
                    self.test.assertEqual(column.name, normalized_column_name)

                    if not column.external_id_type:
                        continue

                    # Check that the external id type, if there is one, is a constant
                    self.test.assertIn(
                        column.external_id_type, possible_external_id_types
                    )

                    if column.external_id_type not in external_id_type_categories:
                        external_id_type_categories[
                            column.external_id_type
                        ] = column.field_type
                    else:
                        # Check that external id types are treated consistently as either person or staff
                        self.test.assertEqual(
                            external_id_type_categories[column.external_id_type],
                            column.field_type,
                        )

    def test_raw_files_yaml_define_schema_pragma(self) -> None:
        for region_code in self.region_dir_names:
            raw_file_manager = DirectIngestRegionRawFileConfig(
                region_code=region_code,
                region_module=self.region_module_override,
            )

            for config_path in raw_file_manager.get_raw_data_file_config_paths():
                with open(config_path, encoding="utf-8") as f:
                    line = f.readline()
                    match = re.match(YAML_LANGUAGE_SERVER_PRAGMA, line.strip())
                    if not match:
                        raise ValueError(
                            f"First line of raw data config file [{config_path}] does "
                            "not match expected pattern."
                        )
                    relative_schema_path = match.group("schema_path")
                    abs_schema_path = os.path.normpath(
                        os.path.join(os.path.dirname(config_path), relative_schema_path)
                    )
                    if not os.path.exists(abs_schema_path):
                        raise ValueError(
                            f"Schema path [{abs_schema_path}] does not exist."
                        )

    @parameterized.expand(
        [
            ("build_prod", "recidiviz-123"),
            ("build_staging", "recidiviz-staging"),
        ]
    )
    def test_collect_and_print_ingest_views(self, _name: str, project_id: str) -> None:
        with patch("recidiviz.utils.metadata.project_id", return_value=project_id):
            for region_code in self.region_dir_names:
                region = direct_ingest_regions.get_direct_ingest_region(
                    region_code, region_module_override=self.region_module_override
                )

                # Collect all views regardless of gating and make sure they build.
                for ingest_pipeline_type in IngestPipelineType:
                    views = DirectIngestViewQueryBuilderCollector(
                        region=region,
                        ingest_pipeline_type=ingest_pipeline_type,
                        expected_ingest_views=[],
                    ).get_query_builders()
                    for view in views:
                        view.build_and_print()

    def test_collect_and_build_raw_table_migrations(self) -> None:
        with patch("recidiviz.utils.metadata.project_id", return_value="recidiviz-789"):
            for region_code in self.region_dir_names:
                for instance in DirectIngestInstance:
                    raw_file_manager = DirectIngestRegionRawFileConfig(
                        region_code=region_code,
                        region_module=self.region_module_override,
                    )
                    collector = DirectIngestRawTableMigrationCollector(
                        region_code,
                        instance=instance,
                        regions_module_override=self.region_module_override,
                    )
                    for (
                        file_tag
                    ) in collector.collect_raw_table_migrations_by_file_tag():
                        # Test this doesn't crash
                        _ = collector.get_raw_table_migration_queries_for_file_tag(
                            file_tag,
                            raw_table_address=BigQueryAddress(
                                dataset_id="some_dataset", table_id=file_tag
                            ),
                            data_update_datetime=None,
                        )

                    # Check that migrations are valid
                    migrations = collector.collect_raw_table_migrations()
                    for migration in migrations:
                        self.test.assertTrue(
                            migration.file_tag in raw_file_manager.raw_file_tags,
                            f"Tag {migration.file_tag} listed in migration for region "
                            f"[{region_code}] is not listed in config.",
                        )

                        raw_file_config = raw_file_manager.raw_file_configs[
                            migration.file_tag
                        ]
                        for col_name in migration.filters:
                            self.assertColumnIsDocumented(
                                migration.file_tag, col_name, raw_file_config
                            )
                        if isinstance(migration, UpdateRawTableMigration):
                            for col_name in migration.updates:
                                self.assertColumnIsDocumented(
                                    migration.file_tag, col_name, raw_file_config
                                )

                    # Check that update_datetime_filters, filters and optional updates are unique
                    for migration in migrations:
                        if isinstance(migration, UpdateRawTableMigration):
                            distinct_update_values: List[
                                Tuple[
                                    Optional[List[datetime]],
                                    List[Tuple[str, str]],
                                    List[Tuple[str, Optional[str]]],
                                ]
                            ] = []
                            update_values = (
                                migration.update_datetime_filters,
                                list(migration.filters.items()),
                                list(migration.updates.items()),
                            )
                            self.test.assertFalse(
                                update_values in distinct_update_values
                            )
                            distinct_update_values.append(update_values)
                        if isinstance(migration, DeleteFromRawTableMigration):
                            distinct_deletion_values: List[
                                Tuple[Optional[List[datetime]], List[Tuple[str, str]]]
                            ] = []
                            deletion_values = (
                                migration.update_datetime_filters,
                                list(migration.filters.items()),
                            )
                            self.test.assertFalse(
                                deletion_values in distinct_deletion_values
                            )
                            distinct_deletion_values.append(deletion_values)

    def assertColumnIsDocumented(
        self, file_tag: str, col_name: str, raw_file_config: DirectIngestRawFileConfig
    ) -> None:
        documented_column_names = {
            c.name for c in raw_file_config.current_columns if c.description
        }
        self.test.assertTrue(
            col_name in documented_column_names,
            f"Found column [{col_name}] listed as a filter column in a migration for file "
            f"tag [{file_tag}] which either not listed or missing a docstring.",
        )

    @staticmethod
    def assertNoDuplicateColumnDescriptions(
        raw_file_config: DirectIngestRawFileConfig,
    ) -> None:
        """Asserts that all columns with a description have a description that is unique
        to all columns in that file. If docstrings are duplicated it indicates that
        there was a copy-paste error or that someone is using a placeholder docstring
        that is not already caught by our is_meaningful_docstring() check.
        """
        exemptions_by_description = DUPLICATE_COLUMN_DESCRIPTION_EXEMPTIONS.get(
            raw_file_config.state_code, {}
        ).get(raw_file_config.file_tag, {})

        columns_by_description = defaultdict(list)
        for column in raw_file_config.all_columns:
            if not is_meaningful_docstring(column.description):
                continue

            columns_by_description[column.description].append(column.name)

        duplicated_descriptions = {
            description: columns
            for description, columns in columns_by_description.items()
            if len(columns) > 1 and description not in exemptions_by_description
        }

        for description, columns in duplicated_descriptions.items():
            raise ValueError(
                f"Found more than one column in raw data file "
                f"[{raw_file_config.file_tag}] with description [{description}]: "
                f"{columns}. If you are adding placeholder descriptions so that "
                f"someone  can explore that data in a *_latest view, they should "
                f"instead use recidiviz.tools.load_raw_data_views_to_sandbox to "
                f"load the sandbox versions of the views with all columns included. If "
                f"this description is a meaningful / useful comment but is still the "
                f"same as another column in the file, try to update the description to "
                f"make clear why these two columns are different. Descriptions like "
                f"'Unused' can be converted to descriptions like 'Column X is unused' "
                f"to differentiate."
            )


class DirectIngestRegionDirStructure(
    DirectIngestRegionDirStructureBase, unittest.TestCase
):
    """Tests properties of recidiviz/ingest/direct/regions."""

    @property
    def state_codes(self) -> List[StateCode]:
        return get_existing_direct_ingest_states()

    @property
    def region_dir_paths(self) -> List[str]:
        return get_existing_region_dir_paths()

    @property
    @abc.abstractmethod
    def test(self) -> unittest.TestCase:
        return self

    @property
    def region_module_override(self) -> ModuleType:
        return regions

    def test_regions_are_clean(self) -> None:
        """Check that all existing region directories start with a valid state code."""
        for region in self.region_dir_names:
            self.test.assertTrue(StateCode.is_state_code(region[:5]))

    def test_playground_regions_are_marked(self) -> None:
        for region_code in PLAYGROUND_STATE_INFO:
            region = direct_ingest_regions.get_direct_ingest_region(
                region_code, region_module_override=self.region_module_override
            )
            self.assertTrue(region.playground)

    def test_identity_mapping_id_types_are_registered_identifier_types(self) -> None:
        """Guards against a crash when the identity import calls
        IdentifierType(external_id.id_type) on an id_type an identity mapping
        emits but IdentifierType is missing."""
        registered_id_types = {
            identifier_type.value for identifier_type in IdentifierType
        }
        for region_code in self.region_dir_names:
            region = direct_ingest_regions.get_direct_ingest_region(
                region_code, region_module_override=self.region_module_override
            )
            collector = IngestViewManifestCollector(
                region=region,
                delegate=IdentityIngestViewManifestCompilerDelegate(region=region),
                ingest_pipeline_type=IngestPipelineType.IDENTITY,
            )
            for ingest_view_name, manifest in collector.ingest_view_to_manifest.items():
                unregistered_id_types = (
                    manifest.root_entity_external_id_types - registered_id_types
                )
                with self.test.subTest(
                    region_code=region_code, ingest_view_name=ingest_view_name
                ):
                    self.test.assertFalse(
                        unregistered_id_types,
                        f"Identity ingest view [{ingest_view_name}] for region "
                        f"[{region_code}] emits id_type(s) "
                        f"{sorted(unregistered_id_types)} with no matching member in "
                        f"IdentifierType. Add the missing type(s) to IdentifierType "
                        f"in recidiviz/common/constants/identity.py.",
                    )

    def test_identity_mapping_id_types_are_registered_external_id_types(self) -> None:
        """Checks each id_type an identity mapping emits is registered for its
        state in external_id_types.py, mirroring the activity pipeline check
        in _run_ingest_mapping_test."""
        for region_code in self.region_dir_names:
            state_code = StateCode(region_code.upper())
            allowed_id_types = external_id_types_by_state_code()[state_code]
            region = direct_ingest_regions.get_direct_ingest_region(
                region_code, region_module_override=self.region_module_override
            )
            collector = IngestViewManifestCollector(
                region=region,
                delegate=IdentityIngestViewManifestCompilerDelegate(region=region),
                ingest_pipeline_type=IngestPipelineType.IDENTITY,
            )
            for ingest_view_name, manifest in collector.ingest_view_to_manifest.items():
                unregistered_id_types = (
                    manifest.root_entity_external_id_types - allowed_id_types
                )
                with self.test.subTest(
                    region_code=region_code, ingest_view_name=ingest_view_name
                ):
                    self.test.assertFalse(
                        unregistered_id_types,
                        f"Identity ingest view [{ingest_view_name}] for region "
                        f"[{region_code}] emits id_type(s) "
                        f"{sorted(unregistered_id_types)} not registered for "
                        f"[{state_code.value}] in external_id_types.py. Add the "
                        f"missing type(s) there.",
                    )

    def test_identity_mapping_id_types_declare_selection_strategy(self) -> None:
        """Checks each (tenant, id_type) an identity mapping emits either has a
        display/stable selection strategy registered in
        recidiviz/common/external_id_selection.py or is explicitly exempted in
        _IDENTITY_ID_TYPES_MISSING_SELECTION_STRATEGY.

        External ids in the Identity Service are additive, so id churn can
        leave an identity holding two active ids of one type even when no
        single cluster carries two at once. The service then rejects every
        update of that identity until a strategy is registered for the pair,
        so each tenant must make the choice, or record why it is deferred,
        for every id type its mappings emit."""
        emitted_pairs: set[tuple[Tenant, str]] = set()
        for region_code in self.region_dir_names:
            region = direct_ingest_regions.get_direct_ingest_region(
                region_code, region_module_override=self.region_module_override
            )
            delegate = IdentityIngestViewManifestCompilerDelegate(region=region)
            collector = IngestViewManifestCollector(
                region=region,
                delegate=delegate,
                ingest_pipeline_type=IngestPipelineType.IDENTITY,
            )
            for ingest_view_name, manifest in collector.ingest_view_to_manifest.items():
                for id_type in sorted(manifest.root_entity_external_id_types):
                    emitted_pairs.add((delegate.tenant, id_type))
                    if (
                        delegate.tenant,
                        id_type,
                    ) in _IDENTITY_ID_TYPES_MISSING_SELECTION_STRATEGY:
                        continue
                    with self.test.subTest(
                        region_code=region_code,
                        ingest_view_name=ingest_view_name,
                        id_type=id_type,
                    ):
                        self.test.assertTrue(
                            has_shared_selection_strategy(
                                tenant=delegate.tenant, id_type=id_type
                            ),
                            f"Identity ingest view [{ingest_view_name}] for region "
                            f"[{region_code}] emits id_type [{id_type}] with no "
                            f"display/stable selection strategy registered in "
                            f"recidiviz/common/external_id_selection.py. Id churn can "
                            f"leave an identity with two active ids of this type, and "
                            f"the Identity Service then rejects every update of that "
                            f"identity until a strategy exists. Register a strategy "
                            f"in _SELECTION_STRATEGY_BY_TENANT_AND_ID_TYPE, or add "
                            f"the pair to "
                            f"_IDENTITY_ID_TYPES_MISSING_SELECTION_STRATEGY in this "
                            f"file with the reason the decision is deferred.",
                        )
        for tenant, id_type in sorted(
            _IDENTITY_ID_TYPES_MISSING_SELECTION_STRATEGY,
            key=lambda pair: (pair[0].value, pair[1]),
        ):
            with self.test.subTest(tenant=tenant.value, id_type=id_type):
                self.test.assertFalse(
                    has_shared_selection_strategy(tenant=tenant, id_type=id_type),
                    f"Tenant [{tenant.value}] and id_type [{id_type}] now have a "
                    f"registered selection strategy; remove the pair from "
                    f"_IDENTITY_ID_TYPES_MISSING_SELECTION_STRATEGY.",
                )
                self.test.assertIn(
                    (tenant, id_type),
                    emitted_pairs,
                    f"No identity mapping emits id_type [{id_type}] for tenant "
                    f"[{tenant.value}]; remove the stale pair from "
                    f"_IDENTITY_ID_TYPES_MISSING_SELECTION_STRATEGY.",
                )


class DirectIngestRegionTemplateDirStructure(
    DirectIngestRegionDirStructureBase, unittest.TestCase
):
    """Tests properties of recidiviz/ingest/direct/templates."""

    @property
    def state_codes(self) -> List[StateCode]:
        return [StateCode.US_XX]

    @property
    def region_dir_paths(self) -> List[str]:
        return [
            os.path.join(os.path.dirname(templates.__file__), d)
            for d in self.region_dir_names
        ]

    @property
    def test(self) -> unittest.TestCase:
        return self

    @property
    def region_module_override(self) -> ModuleType:
        return templates


class TestControllerWithIngestManifestCollection(unittest.TestCase):
    """Test that various regions match the ingest rank list of the ingest controller."""

    def setUp(self) -> None:
        self.combinations = [
            (region_code, project)
            for region_code in get_existing_direct_ingest_states()
            for project in sorted(environment.DATA_PLATFORM_GCP_PROJECTS)
        ]

    def _get_related_ingest_view_pairs(
        self, ingest_view_names: List[str]
    ) -> List[Tuple[str, str]]:
        pairs = set()
        for ingest_view in ingest_view_names:
            for ingest_view_2 in ingest_view_names:
                if ingest_view >= ingest_view_2:
                    # Skip if view 2 is alphabetically less than view 1 to avoid dupes
                    continue
                regex = r"(?P<name>.*)(?P<version>_v[0-9])"
                match_1 = re.match(regex, ingest_view)
                match_2 = re.match(regex, ingest_view_2)

                base_ingest_view_name_1 = (
                    match_1.group("name") if match_1 else ingest_view
                )
                base_ingest_view_name_2 = (
                    match_2.group("name") if match_2 else ingest_view_2
                )
                if base_ingest_view_name_1 == base_ingest_view_name_2:
                    pairs.add((ingest_view, ingest_view_2))
        return list(pairs)

    def test_get_related_ingest_view_pairs(self) -> None:
        self.assertEqual(
            [("my_ip_view", "my_ip_view_v2")],
            self._get_related_ingest_view_pairs(
                ["my_ip_view", "my_ip_view_v2", "my_other_view"]
            ),
        )

        self.assertEqual(
            [("state_person", "state_person_v2")],
            self._get_related_ingest_view_pairs(
                ["state_person", "state_person_external_id", "state_person_v2"]
            ),
        )

        self.assertEqual(
            [("assessments_v2", "assessments_v3")],
            self._get_related_ingest_view_pairs(
                ["state_person", "assessments_v2", "assessments_v3"]
            ),
        )

        self.assertEqual([], self._get_related_ingest_view_pairs([]))
        self.assertEqual([], self._get_related_ingest_view_pairs(["state_person"]))

    def test_ingest_views_with_similar_names_are_in_different_environments(
        self,
    ) -> None:
        for region_code, project in self.combinations:
            region = direct_ingest_regions.get_direct_ingest_region(
                region_code=region_code.value
            )
            with patch.object(
                metadata, "project_id", return_value=project
            ), patch.object(
                environment,
                "in_gcp_staging",
                return_value=(project == environment.GCP_PROJECT_STAGING),
            ), patch.object(
                environment,
                "in_gcp_production",
                return_value=(project == environment.GCP_PROJECT_PRODUCTION),
            ):
                ingest_view_manifest_collector = IngestViewManifestCollector(
                    region=region,
                    delegate=ActivityIngestViewManifestCompilerDelegate(region=region),
                    ingest_pipeline_type=IngestPipelineType.ACTIVITY,
                )
                ingest_view_names = list(
                    ingest_view_manifest_collector.ingest_view_to_manifest
                )
                related_ingest_view_pairs = self._get_related_ingest_view_pairs(
                    ingest_view_names
                )
                contents_context = IngestViewContentsContext.build_for_project(
                    project,
                    is_sandbox=False,
                    state_code=region_code,
                )
                for ingest_view, ingest_view_2 in related_ingest_view_pairs:
                    manifest = ingest_view_manifest_collector.ingest_view_to_manifest[
                        ingest_view
                    ]
                    manifest_2 = ingest_view_manifest_collector.ingest_view_to_manifest[
                        ingest_view_2
                    ]
                    self.assertFalse(
                        manifest.should_launch(contents_context)
                        and manifest_2.should_launch(contents_context),
                        f"Found related {region_code.value} views, [{ingest_view}] and "
                        f"[{ingest_view_2}], which are both configured to launch in "
                        f"[{project}]",
                    )


IngestViewTestsByName = dict[str, type[StateIngestViewAndMappingTestCase]]


def get_all_ingest_tests_for_state(state_code: StateCode) -> IngestViewTestsByName:
    """This helper function gathers all ingest view and mapping tests for the given state code."""

    ingest_view_tests_by_name: IngestViewTestsByName = {}

    for test_module in ModuleCollectorMixin.get_submodules(
        ModuleCollectorMixin.get_relative_module(
            regions_tests_module, [state_code.value.lower(), "ingest_views"]
        ),
        submodule_name_prefix_filter=None,
    ):
        try:
            test_class = one(
                test_class
                for _cls_name, test_class in inspect.getmembers(
                    test_module, inspect.isclass
                )
                if issubclass(test_class, StateIngestViewAndMappingTestCase)
                and _cls_name != StateIngestViewAndMappingTestCase.__name__
            )
        except Exception as e:
            raise ValueError(
                f"{test_module} should have a StateIngestViewTestCase"
            ) from e

        view_name = assert_type(test_class.ingest_view_builder().ingest_view_name, str)
        ingest_view_tests_by_name[view_name] = test_class

    return ingest_view_tests_by_name


def get_all_ingest_view_fixtures_for_state(
    state_code: StateCode,
) -> tuple[set[str], set[str]]:
    """Returns all raw data and ingest view result fixtures for a given state."""

    raw_data_fixture_paths = os.walk(
        os.path.join(
            DIRECT_INGEST_FIXTURES_ROOT,
            state_code.value.lower(),
            f"{state_code.value.lower()}_raw_data",
        )
    )
    all_raw_data_fixture_paths = set()
    for path, _, file_names in raw_data_fixture_paths:
        for file_name in file_names:
            fixture_path = os.path.join(path, file_name)
            if is_valid_code_path(fixture_path):
                all_raw_data_fixture_paths.add(fixture_path)

    if (
        not any(all_raw_data_fixture_paths)
        and state_code not in STATES_WITH_NO_FIXTURES
    ):
        raise ValueError(
            f"Did not find any raw data fixtures for state [{state_code.value}]"
        )

    if any(all_raw_data_fixture_paths) and state_code in STATES_WITH_NO_FIXTURES:
        raise ValueError(
            f"Found raw data fixtures for state [{state_code.value}] but it is "
            f"marked as a state with no fixtures. Please remove the fixtures or remove "
            f"the state to STATES_WITH_NO_FIXTURES in this file."
        )

    result_fixture_paths = list(
        os.walk(
            os.path.join(
                DIRECT_INGEST_FIXTURES_ROOT,
                state_code.value.lower(),
                f"{state_code.value.lower()}_ingest_view_results",
            )
        )
    )

    ### SETUP: Gather all ingest view results fixtures
    all_ingest_view_result_fixture_paths = set()
    for path, _, file_names in result_fixture_paths:
        for file_name in file_names:
            if file_name in ("__init__.py", f"{PIPELINE_INTEGRATION_TEST_NAME}.csv"):
                continue
            fixture_path = os.path.join(path, file_name)
            if is_valid_code_path(fixture_path):
                all_ingest_view_result_fixture_paths.add(fixture_path)

    return all_raw_data_fixture_paths, all_ingest_view_result_fixture_paths


def get_fixtures_used_by_ingest_view_tests(
    state_code: StateCode,
    ingest_view_tests: IngestViewTestsByName,
) -> tuple[set[str], set[str]]:
    """Returns the raw data and ingest view results fixtures used by tests in the given state."""
    used_raw_data_fixture_paths = set()
    used_ingest_view_result_fixture_paths = set()
    for ingest_view_test in ingest_view_tests.values():
        for method in dir(ingest_view_test):
            if not method.startswith("test_"):
                continue

            if method in AUXILIARY_INGEST_UNIT_TEST_NAMES:
                continue

            (
                iv_name,
                characteristic,
            ) = ingest_view_test.get_ingest_view_name_and_characteristic(method)

            result_fixture_path = fixture_path_for_address(
                state_code,
                BigQueryAddress(
                    dataset_id=f"{state_code.value.lower()}_ingest_view_results",
                    table_id=iv_name,
                ),
                characteristic,
            )
            view_builder = ingest_view_test.ingest_view_builder()
            used_ingest_view_result_fixture_paths.add(result_fixture_path)
            for raw_dep_config in view_builder.raw_table_dependency_configs:
                used_raw_data_fixture_paths.add(
                    fixture_path_for_raw_file_config(
                        state_code,
                        raw_dep_config.raw_file_config,
                        characteristic,
                    )
                )
    return used_raw_data_fixture_paths, used_ingest_view_result_fixture_paths


@pytest.mark.parametrize("state_code", get_existing_direct_ingest_states())
def test_ingest_view_and_mapping_structure(state_code: StateCode) -> None:
    """
    Tests that:
        - Every ingest view has an ingest mapping
        - Every ingest mapping has an ingest view
        - Every ingest view has an ingest view query test
        - Every ingest view has an ingest mapping test
        - Every ingest view results fixture has a defined test
        - Every mapping fixture has a defined test
    """
    ### SETUP: Get all ingest view builders and ingest mappings
    region = direct_ingest_regions.get_direct_ingest_region(
        region_code=state_code.value
    )
    view_collector = DirectIngestViewQueryBuilderCollector.from_state_code(
        state_code=state_code, ingest_pipeline_type=IngestPipelineType.ACTIVITY
    )
    mapping_collector = IngestViewManifestCollector(
        region=region,
        delegate=ActivityIngestViewManifestCompilerDelegate(region=region),
        ingest_pipeline_type=IngestPipelineType.ACTIVITY,
    )
    all_view_builders = view_collector.get_query_builders()
    all_ingest_view_names = {vb.ingest_view_name for vb in all_view_builders}
    all_ingest_view_names_with_mapping = set(mapping_collector.ingest_view_to_manifest)

    ### TEST: An ingest view exists if and only if an ingest mapping by the same name exists
    if (
        views_with_no_mapping := all_ingest_view_names
        - all_ingest_view_names_with_mapping
    ):
        raise ValueError(
            f"Found ingest views in {state_code} with no ingest mapping: {views_with_no_mapping}"
        )

    ### TEST: An ingest mapping exists if and only if an ingest view by the same name exists
    if mappings_w_no_view := all_ingest_view_names_with_mapping - all_ingest_view_names:
        raise ValueError(
            f"Found ingest mappings in {state_code} with no ingest view (candidates for cleanup): {mappings_w_no_view}"
        )

    ### SETUP: Get all ingest view/mapping tests
    ingest_view_tests = get_all_ingest_tests_for_state(state_code)

    exemptions = UNTESTED_INGEST_VIEWS.get(state_code, set())

    ### TEST: An ingest view exists if and only if there are corresponding ingest view test(s)
    tested_ingest_view_names = set(ingest_view_tests)
    if untested := all_ingest_view_names - tested_ingest_view_names - exemptions:
        raise ValueError(
            f"Found the following ingest views for [{state_code.value}] which "
            f"do not have a corresponding test: {untested}"
        )
    if unnecessary_exemptions := exemptions.intersection(tested_ingest_view_names):
        raise ValueError(
            f"Found ingest view tests in [{state_code.value}] for {unnecessary_exemptions}, "
            "these can now be removed from UNTESTED_INGEST_VIEWS exemption list."
        )

    (
        used_raw_data_fixture_paths,
        used_ingest_view_result_fixture_paths,
    ) = get_fixtures_used_by_ingest_view_tests(state_code, ingest_view_tests)

    (
        all_raw_data_fixture_paths,
        all_ingest_view_result_fixture_paths,
    ) = get_all_ingest_view_fixtures_for_state(state_code)

    ### TEST: A raw data fixture exists if and only if there are tests referencing that fixture file.
    if unused_fixtures := all_raw_data_fixture_paths - used_raw_data_fixture_paths:
        printout = "\n".join(unused_fixtures)
        raise ValueError(
            f"Found unused raw data fixtures in paths:\n{printout}\n"
            "Either you added fixtures and forgot to write the test, the test is in an incorrect "
            "location, or these are old fixtures which need to be deleted."
        )

    ### TEST: An ingest view results fixture exists if and only if there are tests referencing that fixture file.
    if (
        unused_fixtures := all_ingest_view_result_fixture_paths
        - used_ingest_view_result_fixture_paths
    ):
        printout = "\n".join(unused_fixtures)
        raise ValueError(f"Found unused ingest view results fixtures:\n{printout}")

    ### TEST: An ingest mapping fixture exists if and only if there are tests referencing that fixture file
    all_ingest_mapping_output_fixtures = set()
    mapping_fixture_paths = os.walk(
        os.path.join(
            DIRECT_INGEST_FIXTURES_ROOT,
            state_code.value.lower(),
            INGEST_MAPPING_OUTPUT_SUBDIR,
        )
    )
    for path, _, file_names in mapping_fixture_paths:
        for file_name in file_names:
            fixture_path = os.path.join(path, file_name)
            if is_valid_code_path(fixture_path):
                all_ingest_mapping_output_fixtures.add(fixture_path)

    expected_ingest_mapping_output_fixtures = set()
    for mapping_test in ingest_view_tests.values():
        for method in dir(mapping_test):
            if (
                not method.startswith("test_")
                or method in AUXILIARY_INGEST_UNIT_TEST_NAMES
            ):
                continue
            (
                view_name,
                characteristic,
            ) = mapping_test.get_ingest_view_name_and_characteristic(method)
            expected_ingest_mapping_output_fixtures.add(
                ingest_mapping_output_fixture_path(
                    state_code, view_name, characteristic
                )
            )

    if (
        unused_fixtures := all_ingest_mapping_output_fixtures
        - expected_ingest_mapping_output_fixtures
    ):
        printout = "\n".join(unused_fixtures)
        raise ValueError(f"Found unused ingest mapping output fixtures:\n{printout}")


# TODO(#22059): Update integration test fixtures and consolidate tests in this file
@pytest.mark.parametrize("state_code", get_existing_direct_ingest_states())
def test_ingest_pipeline_integration_test_fixture_structure(
    state_code: StateCode,
) -> None:
    """
    Fails if:
      - There are integration test fixtures for ingest views which do not exist
      - There are integration test fixtures for views in INGEST_VIEWS_TO_USE_ALL_RESULT_FIXTURES
      - There are no integration test fixtures, but the integration test is using the legacy test method
      - Somehow the integration test defines the new and legacy methods.
    """
    region = direct_ingest_regions.get_direct_ingest_region(state_code.value)
    ingest_view_manifest_collector = IngestViewManifestCollector(
        region=region,
        delegate=ActivityIngestViewManifestCompilerDelegate(region=region),
        ingest_pipeline_type=IngestPipelineType.ACTIVITY,
    )
    fixtures_directory = os.path.join(
        os.path.dirname(direct_ingest_fixtures.__file__),
        state_code.value.lower(),
        LEGACY_INTEGRATION_INPUT_SUBDIR,
    )
    if os.path.exists(fixtures_directory):
        ingest_views_w_legacy_integration_input_fixture = set(
            os.path.splitext(fixture_file)[0]
            for fixture_file in os.listdir(fixtures_directory)
            if fixture_file.endswith(".csv")
        )
    else:
        ingest_views_w_legacy_integration_input_fixture = set()

    ingest_view_names = set(
        ingest_view_manifest_collector.ingest_view_to_manifest.keys()
    )
    fixtures_for_non_existent_views = (
        ingest_views_w_legacy_integration_input_fixture - ingest_view_names
    )

    if fixtures_for_non_existent_views:
        raise ValueError(
            "Found integration test fixtures for non-existent ingest views:\n"
            + "-".join(
                os.path.join(fixtures_directory, f"{fixture}.csv\n")
                for fixture in fixtures_for_non_existent_views
            )
        )

    # Get integration test and see if it is using the legacy or new integration test.
    # The new test uses ingest view result fixture output as its input.
    integration_test_module = ModuleCollectorMixin.get_relative_module(
        regions_tests_module,
        [
            state_code.value.lower(),
            f"{state_code.value.lower()}_pipeline_integration_test",
        ],
    )
    integration_test = one(
        test_class
        for _cls_name, test_class in inspect.getmembers(
            integration_test_module, inspect.isclass
        )
        if issubclass(test_class, StateSpecificIngestPipelineIntegrationTestCase)
        and _cls_name != StateSpecificIngestPipelineIntegrationTestCase.__name__
    )
    test_method = one(t for t in dir(integration_test) if t.startswith("test_"))
    test_source = inspect.getsource(getattr(integration_test, test_method))

    is_legacy_test = (
        "self.run_legacy_test_state_pipeline_from_deprecated_fixtures" in test_source
    )
    is_new_test = "self.run_state_ingest_pipeline_integration_test" in test_source

    if is_legacy_test and is_new_test:
        raise ValueError(
            "\n".join(
                [
                    f"{integration_test}.{test_method} did not call expected test method.",
                    "Expected one of: ",
                    "self.run_legacy_test_state_pipeline_from_deprecated_fixtures",
                    "self.run_state_ingest_pipeline_integration_test",
                ]
            )
        )

    if (
        is_new_test
        and any(ingest_views_w_legacy_integration_input_fixture)
        and ingest_view_names
    ):
        raise ValueError(
            f"[{state_code.value}] Found integration test fixture files in [{fixtures_directory}] "
            "which are not used by the new integration test. Please remove these files.\n"
            + "- ".join(
                os.path.join(fixtures_directory, f"{fixture}.csv\n")
                for fixture in ingest_views_w_legacy_integration_input_fixture
            )
        )

    if is_legacy_test:
        if (
            not any(ingest_views_w_legacy_integration_input_fixture)
            # At time of writing, US_ID did not have ingest views
            and ingest_view_names
        ):
            raise ValueError(
                f"[{state_code.value}] Found no integration test fixture files "
                f"in [{fixtures_directory}] even though there are ingest views for "
                f"this state - is this test looking in the right place?"
                "Have you migrated this integration test to the new version?"
            )
        unused_legacy_fixtures = integration_test.INGEST_VIEWS_TO_USE_ALL_RESULT_FIXTURES_AS_INPUT().intersection(
            ingest_views_w_legacy_integration_input_fixture
        )
        if unused_legacy_fixtures:
            raise ValueError(
                f"[{state_code.value}] Found integration test fixture files "
                f"in [{fixtures_directory}] which are not used by the "
                "legacy integration test. Please remove these files.\n"
                + "- ".join(
                    os.path.join(fixtures_directory, f"{fixture}.csv\n")
                    for fixture in unused_legacy_fixtures
                )
            )


@pytest.mark.parametrize("state_code", get_existing_direct_ingest_states())
def test_chunked_file_tags_registered_in_chunking_metadata(
    state_code: StateCode,
) -> None:
    """Fails if a file tag has is_chunked_file=True in its YAML config but is not
    registered in the state's chunking_metadata_by_file_tag. Without this registration,
    the Airflow import DAG fails at raise_operations_registration_errors with
    'No known way of coalescing files for <file_tag>'."""
    region_raw_file_config = DirectIngestRegionRawFileConfig(
        region_code=state_code.value
    )
    chunking_metadata = StateRawFileChunkingMetadataFactory.build(
        region_code=state_code.value
    )
    chunked_file_tags = {
        file_tag
        for file_tag, config in region_raw_file_config.raw_file_configs.items()
        if config.is_chunked_file
    }
    registered_tags = set(chunking_metadata.chunking_metadata_by_file_tag or {})
    missing = chunked_file_tags - registered_tags
    if missing:
        raise ValueError(
            f"[{state_code.value}] has is_chunked_file=True in YAML but no entry in "
            f"chunking_metadata_by_file_tag: {sorted(missing)}"
        )
    extra = registered_tags - chunked_file_tags
    if extra:
        raise ValueError(
            f"[{state_code.value}] has entries in chunking_metadata_by_file_tag "
            f"but is_chunked_file is not set in YAML config: {sorted(extra)}"
        )
