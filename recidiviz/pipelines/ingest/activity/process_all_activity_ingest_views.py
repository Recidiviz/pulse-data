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
"""PTransform that processes all ingest views for the activity ingest pipeline"""
from typing import Dict, Tuple

import apache_beam as beam
from apache_beam.pvalue import PBegin, PDone

from recidiviz.big_query.big_query_address import ProjectSpecificBigQueryAddress
from recidiviz.common.constants.states import StateCode
from recidiviz.ingest.direct import direct_ingest_regions
from recidiviz.ingest.direct.ingest_mappings.activity_ingest_view_manifest_compiler_delegate import (
    ActivityIngestViewManifestCompilerDelegate,
)
from recidiviz.ingest.direct.ingest_mappings.ingest_view_contents_context import (
    IngestViewContentsContext,
)
from recidiviz.ingest.direct.ingest_mappings.ingest_view_manifest_collector import (
    IngestViewManifestCollector,
)
from recidiviz.ingest.direct.types.direct_ingest_instance import DirectIngestInstance
from recidiviz.ingest.direct.types.ingest_pipeline_type import IngestPipelineType
from recidiviz.ingest.direct.views.direct_ingest_view_query_builder_collector import (
    DirectIngestViewQueryBuilderCollector,
)
from recidiviz.persistence.entity.activity import entities as state_entities
from recidiviz.persistence.entity.activity.entities import StatePerson, StateStaff
from recidiviz.persistence.entity.base_entity import RootEntity
from recidiviz.pipelines.ingest.activity.exemptions import (
    INGEST_VIEW_TREE_MERGER_ERROR_EXEMPTIONS,
)
from recidiviz.pipelines.ingest.activity.pipeline_parameters import (
    IngestPipelineParameters,
)
from recidiviz.pipelines.ingest.enum_mapping_heartbeats import (
    attach_enum_mapping_heartbeats,
)
from recidiviz.pipelines.ingest.raw_data_upper_bound_dates import (
    validate_and_backfill_raw_data_upper_bound_dates,
)
from recidiviz.pipelines.ingest.transforms.generate_ingest_view_root_entities import (
    GenerateIngestViewRootEntities,
)
from recidiviz.pipelines.ingest.transforms.merge_root_entity_trees import (
    MergeIngestViewRootEntityTrees,
)
from recidiviz.pipelines.ingest.types import (
    ExternalIdKey,
    IngestViewName,
    UpperBoundDate,
)
from recidiviz.pipelines.utils.beam_utils.clear_bq_table import ClearBQTable


class ProcessAllActivityIngestViews(beam.PTransform):
    """PTransform that processes all ingest views for the activity ingest pipeline."""

    def __init__(self, pipeline_parameters: IngestPipelineParameters) -> None:
        super().__init__()
        self.pipeline_parameters = pipeline_parameters

    def expand(
        self, input_or_inputs: PBegin
    ) -> beam.PCollection[
        Tuple[ExternalIdKey, Tuple[UpperBoundDate, IngestViewName, RootEntity]]
    ]:
        """Processes all ingest views for the activity ingest pipeline, outputting
        Python entity trees that have been merged within the same ingest view and
        date.

        If the parameters specify that we should produce ingest view results only,
        those results will be persisted and this transform will return an empty
        PCollection.
        """
        raw_data_source_instance = DirectIngestInstance(
            self.pipeline_parameters.raw_data_source_instance
        )
        state_code = StateCode(self.pipeline_parameters.state_code.upper())
        raw_data_upper_bound_dates = self.pipeline_parameters.raw_data_upper_bound_dates
        ingest_view_context = IngestViewContentsContext.build_for_project(
            project_id=self.pipeline_parameters.project,
            is_sandbox=self.pipeline_parameters.is_sandbox_pipeline,
            state_code=state_code,
        )

        region = direct_ingest_regions.get_direct_ingest_region(
            region_code=state_code.value
        )

        ingest_manifest_collector = IngestViewManifestCollector(
            region=region,
            delegate=ActivityIngestViewManifestCompilerDelegate(region=region),
            ingest_pipeline_type=IngestPipelineType.ACTIVITY,
        )
        all_launchable_views = ingest_manifest_collector.launchable_ingest_views(
            ingest_view_context
        )
        view_collector = DirectIngestViewQueryBuilderCollector(
            region=region,
            ingest_pipeline_type=IngestPipelineType.ACTIVITY,
            expected_ingest_views=all_launchable_views,
        )

        ingest_views_to_run = self.pipeline_parameters.launchable_ingest_views_to_run(
            all_launchable_views
        )

        for ingest_view_name in ingest_views_to_run:
            if ingest_view_name not in all_launchable_views:
                raise ValueError(
                    f"Found invalid ingest view for {state_code}: {ingest_view_name}"
                )

        raw_data_upper_bound_dates = validate_and_backfill_raw_data_upper_bound_dates(
            state_code=state_code,
            region=region,
            view_collector=view_collector,
            view_names=ingest_views_to_run,
            raw_data_upper_bound_dates=raw_data_upper_bound_dates,
        )

        if set(ingest_views_to_run) != set(all_launchable_views):
            _ = (
                input_or_inputs
                | "Clear skipped ingest view results"
                >> _ClearAllSkippedIngestViews(
                    project_id=self.pipeline_parameters.project,
                    all_launchable_views=all_launchable_views,
                    ingest_views_to_run=ingest_views_to_run,
                    ingest_view_output_dataset=self.pipeline_parameters.ingest_view_results_output,
                )
            )

        merged_root_entities_with_dates_per_ingest_view: Dict[
            IngestViewName,
            beam.PCollection[
                Tuple[ExternalIdKey, Tuple[UpperBoundDate, IngestViewName, RootEntity]]
            ],
        ] = {}
        for ingest_view_name in ingest_views_to_run:
            merged_root_entities_with_dates_per_ingest_view[
                ingest_view_name
            ] = self._merged_root_entities_for_view(
                pipeline_begin=input_or_inputs,
                ingest_view_name=ingest_view_name,
                state_code=state_code,
                view_collector=view_collector,
                ingest_manifest_collector=ingest_manifest_collector,
                ingest_view_context=ingest_view_context,
                raw_data_source_instance=raw_data_source_instance,
                raw_data_upper_bound_dates=raw_data_upper_bound_dates,
            )

        merged_root_entities_with_dates: beam.PCollection[
            Tuple[ExternalIdKey, Tuple[UpperBoundDate, IngestViewName, RootEntity]]
        ] = (merged_root_entities_with_dates_per_ingest_view.values() | beam.Flatten())

        attach_enum_mapping_heartbeats(
            merged_results=merged_root_entities_with_dates,
            is_sandbox_pipeline=self.pipeline_parameters.is_sandbox_pipeline,
            state_code=state_code.value,
            ingest_manifest_collector=ingest_manifest_collector,
            view_names=ingest_views_to_run,
        )

        return merged_root_entities_with_dates

    def _merged_root_entities_for_view(
        self,
        *,
        pipeline_begin: PBegin,
        ingest_view_name: str,
        state_code: StateCode,
        view_collector: DirectIngestViewQueryBuilderCollector,
        ingest_manifest_collector: IngestViewManifestCollector,
        ingest_view_context: IngestViewContentsContext,
        raw_data_source_instance: DirectIngestInstance,
        raw_data_upper_bound_dates: Dict[str, str],
    ) -> beam.PCollection[
        Tuple[ExternalIdKey, Tuple[UpperBoundDate, IngestViewName, RootEntity]]
    ]:
        """Returns a single ingest view's root entity trees, merged within the
        view and date."""
        root_entities_with_dates = pipeline_begin | ingest_view_name >> GenerateIngestViewRootEntities(
            ingest_view_name=ingest_view_name,
            ingest_view_query_builder=view_collector.get_query_builder_by_view_name(
                ingest_view_name
            ),
            raw_data_upper_bound_dates=raw_data_upper_bound_dates,
            raw_data_source_instance=raw_data_source_instance,
            ingest_view_manifest=ingest_manifest_collector.ingest_view_to_manifest[
                ingest_view_name
            ],
            ingest_view_context=ingest_view_context,
            expected_root_entity_types=(StatePerson, StateStaff),
            output_dataset=self.pipeline_parameters.ingest_view_results_output,
            ingest_view_results_only=self.pipeline_parameters.ingest_view_results_only,
            resource_labels=self.pipeline_parameters.resource_labels,
            parent_address_overrides=self.pipeline_parameters.identity_export_parent_address_overrides,
        )
        return (
            root_entities_with_dates
            | f"Merge {ingest_view_name} entities"
            >> MergeIngestViewRootEntityTrees(
                ingest_view_name=ingest_view_name,
                entities_module=state_entities,
                should_throw_on_conflicts=(
                    ingest_view_name
                    not in INGEST_VIEW_TREE_MERGER_ERROR_EXEMPTIONS.get(state_code, {})
                ),
            )
        )


class _ClearAllSkippedIngestViews(beam.PTransform):
    """PTransform that clears all the results of ingest views that would be run with a
    full run of this pipeline (i.e. the table in the us_xx_ingest_view_results dataset
    exists, but which will not be run as part of this pipeline run).
    """

    def __init__(
        self,
        project_id: str,
        all_launchable_views: list[str],
        ingest_views_to_run: list[str],
        ingest_view_output_dataset: str,
    ):
        super().__init__()
        self.project_id = project_id
        self.all_launchable_views = all_launchable_views
        self.ingest_views_to_run = ingest_views_to_run
        self.ingest_view_output_dataset = ingest_view_output_dataset

    def expand(self, input_or_inputs: PBegin) -> PDone:
        for ingest_view_name in self.all_launchable_views:
            if ingest_view_name not in self.ingest_views_to_run:
                _ = input_or_inputs | f"Clear {ingest_view_name}" >> ClearBQTable(
                    address=ProjectSpecificBigQueryAddress(
                        project_id=self.project_id,
                        dataset_id=self.ingest_view_output_dataset,
                        table_id=ingest_view_name,
                    ),
                )
        return PDone(input_or_inputs.pipeline)
