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
"""PTransform that processes all ingest views for the identity ingest pipeline."""
import apache_beam as beam
from apache_beam.pvalue import PBegin

from recidiviz.common.constants.tenants import Tenant
from recidiviz.ingest.direct import direct_ingest_regions
from recidiviz.ingest.direct.ingest_mappings.identity_ingest_view_manifest_compiler_delegate import (
    IdentityIngestViewManifestCompilerDelegate,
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
from recidiviz.persistence.entity.identity import identity_fragment_entities
from recidiviz.persistence.entity.identity.identity_fragment_entities import (
    IdentityFragment,
)
from recidiviz.pipelines.ingest.enum_mapping_heartbeats import (
    attach_enum_mapping_heartbeats,
)
from recidiviz.pipelines.ingest.identity.filter_sentinel_external_ids import (
    ENTITIES_TO_MERGE,
    STRIPPED_FRAGMENT_RECORDS,
    FilterSentinelExternalIds,
)
from recidiviz.pipelines.ingest.identity.identity_ingest_pipeline_config import (
    IdentityIngestPipelineConfig,
)
from recidiviz.pipelines.ingest.identity.identity_manifest_utils import (
    get_view_person_type,
)
from recidiviz.pipelines.ingest.identity.pipeline_parameters import (
    IdentityIngestPipelineParameters,
)
from recidiviz.pipelines.ingest.identity.sentinel_stripped_identity_fragment import (
    SentinelStrippedIdentityFragment,
)
from recidiviz.pipelines.ingest.identity.types import SourcedIdentityFragment
from recidiviz.pipelines.ingest.raw_data_upper_bound_dates import (
    validate_and_backfill_raw_data_upper_bound_dates,
)
from recidiviz.pipelines.ingest.transforms.generate_ingest_view_root_entities import (
    GenerateIngestViewRootEntities,
)
from recidiviz.pipelines.ingest.transforms.merge_root_entity_trees import (
    MergeIngestViewRootEntityTrees,
)
from recidiviz.pipelines.ingest.types import ExternalIdKey, IngestViewName

# Key of the expand output carrying the merged fragments. The
# stripped-fragment-records output reuses the filter's
# STRIPPED_FRAGMENT_RECORDS key.
MERGED_FRAGMENTS_WITH_DATES = "merged_fragments_with_dates"


class ProcessAllIdentityIngestViews(beam.PTransform):
    """PTransform that processes all ingest views for the identity ingest pipeline."""

    def __init__(
        self,
        *,
        pipeline_parameters: IdentityIngestPipelineParameters,
        identity_config: IdentityIngestPipelineConfig,
    ) -> None:
        super().__init__()
        # Parameters the pipeline was launched with.
        self.pipeline_parameters = pipeline_parameters
        # Loaded per-tenant config supplying each view's sentinel thresholds.
        self.identity_config = identity_config

    def expand(
        self, input_or_inputs: PBegin
    ) -> dict[
        str,
        beam.PCollection[tuple[ExternalIdKey, SourcedIdentityFragment]]
        | beam.PCollection[SentinelStrippedIdentityFragment],
    ]:
        """Discovers launchable identity views for the pipeline's tenant,
        materializes each view against raw data, parses rows into
        `IdentityFragment` trees, strips sentinel external IDs (see
        `FilterSentinelExternalIds`), and merges fragments sharing an external
        ID key and date within the same view.

        Returns two named outputs, each combining every view's results into one
        collection:

        * MERGED_FRAGMENTS_WITH_DATES: tuple[ExternalIdKey, SourcedIdentityFragment], the
          merged fragments. MergeIngestViewRootEntityTrees is shared with the
          activity pipeline so it calls these root entities, and in the identity
          pipeline every root entity is an IdentityFragment. Example element::

            (
                ExternalIdKey(external_id="123", id_type="US_XX_DOC"),
                (
                    UpperBoundDate("2024-07-04T00:00:00.000000"),
                    IngestViewName("state_person"),
                    IdentityFragment(...),
                ),
            )

        * STRIPPED_FRAGMENT_RECORDS: SentinelStrippedIdentityFragment, one audit
          record per fragment the sentinel filter stripped anything from, for
          the pipeline to write to the sentinel_stripped_identity_fragment
          table.

        Both outputs are empty when the tenant has no launchable identity views
        in the current project.
        """
        tenant = Tenant(self.pipeline_parameters.tenant)
        # v1 only supports tenants that are state codes; non-state tenants are
        # rejected by `IdentityIngestPipelineParameters.raw_data_input_dataset`.
        state_code = tenant.to_state_code()
        raw_data_source_instance = DirectIngestInstance(
            self.pipeline_parameters.raw_data_source_instance
        )
        raw_data_upper_bound_dates = self.pipeline_parameters.raw_data_upper_bound_dates

        region = direct_ingest_regions.get_direct_ingest_region(
            region_code=state_code.value
        )
        ingest_manifest_collector = IngestViewManifestCollector(
            region=region,
            delegate=IdentityIngestViewManifestCompilerDelegate(region=region),
            ingest_pipeline_type=IngestPipelineType.IDENTITY,
        )
        ingest_view_context = IngestViewContentsContext.build_for_project(
            project_id=self.pipeline_parameters.project,
            is_sandbox=self.pipeline_parameters.is_sandbox_pipeline,
            state_code=state_code,
        )
        identity_view_names = ingest_manifest_collector.launchable_ingest_views(
            ingest_view_context
        )

        if not identity_view_names:
            return {
                MERGED_FRAGMENTS_WITH_DATES: input_or_inputs
                | "No identity views to process" >> beam.Create([]),
                STRIPPED_FRAGMENT_RECORDS: input_or_inputs
                | "No stripped fragment records" >> beam.Create([]),
            }

        view_collector = DirectIngestViewQueryBuilderCollector(
            region=region,
            ingest_pipeline_type=IngestPipelineType.IDENTITY,
            expected_ingest_views=identity_view_names,
        )

        raw_data_upper_bound_dates = validate_and_backfill_raw_data_upper_bound_dates(
            state_code=state_code,
            region=region,
            view_collector=view_collector,
            view_names=identity_view_names,
            raw_data_upper_bound_dates=raw_data_upper_bound_dates,
        )

        merged_fragments_with_dates_per_ingest_view: dict[
            IngestViewName,
            beam.PCollection[tuple[ExternalIdKey, SourcedIdentityFragment]],
        ] = {}
        stripped_fragment_records_per_view: list[
            beam.PCollection[SentinelStrippedIdentityFragment]
        ] = []
        for ingest_view_name in identity_view_names:
            manifest = ingest_manifest_collector.ingest_view_to_manifest[
                ingest_view_name
            ]
            fragments_with_dates = input_or_inputs | ingest_view_name >> GenerateIngestViewRootEntities(
                ingest_view_name=ingest_view_name,
                ingest_view_query_builder=view_collector.get_query_builder_by_view_name(
                    ingest_view_name
                ),
                raw_data_upper_bound_dates=raw_data_upper_bound_dates,
                raw_data_source_instance=raw_data_source_instance,
                ingest_view_manifest=manifest,
                ingest_view_context=ingest_view_context,
                expected_root_entity_types=(IdentityFragment,),
                output_dataset=self.pipeline_parameters.ingest_view_results_output_dataset,
                ingest_view_results_only=False,
                resource_labels=self.pipeline_parameters.resource_labels,
                # Identity pipeline views cannot reference identity service
                # export tables, so there is nothing to redirect.
                parent_address_overrides=None,
            )
            filter_outputs = (
                fragments_with_dates
                | f"Strip sentinel external ids from {ingest_view_name} fragments"
                >> FilterSentinelExternalIds(
                    ingest_view_name=ingest_view_name,
                    tenant=tenant,
                    person_type=get_view_person_type(manifest),
                    pipeline_config=self.identity_config,
                )
            )
            merged_fragments_with_dates_per_ingest_view[
                ingest_view_name
            ] = filter_outputs[
                ENTITIES_TO_MERGE
            ] | f"Merge {ingest_view_name} fragments" >> MergeIngestViewRootEntityTrees(
                ingest_view_name=ingest_view_name,
                entities_module=identity_fragment_entities,
                should_throw_on_conflicts=True,
            )
            stripped_fragment_records_per_view.append(
                filter_outputs[STRIPPED_FRAGMENT_RECORDS]
            )

        stripped_fragment_records: beam.PCollection[
            SentinelStrippedIdentityFragment
        ] = (
            stripped_fragment_records_per_view
            | "Flatten stripped fragment records" >> beam.Flatten()
        )

        merged_fragments_with_dates: beam.PCollection[
            tuple[ExternalIdKey, SourcedIdentityFragment]
        ] = (
            merged_fragments_with_dates_per_ingest_view.values()
            | "Flatten merged fragments" >> beam.Flatten()
        )

        attach_enum_mapping_heartbeats(
            merged_results=merged_fragments_with_dates,
            is_sandbox_pipeline=self.pipeline_parameters.is_sandbox_pipeline,
            state_code=state_code.value,
            ingest_manifest_collector=ingest_manifest_collector,
            view_names=identity_view_names,
        )

        return {
            MERGED_FRAGMENTS_WITH_DATES: merged_fragments_with_dates,
            STRIPPED_FRAGMENT_RECORDS: stripped_fragment_records,
        }
