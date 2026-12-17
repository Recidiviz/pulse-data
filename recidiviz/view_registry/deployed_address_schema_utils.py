# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2024 Recidiviz, Inc.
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
"""Defines helpers that give us insight into the schemas of our deployed views and
tables.
"""

import itertools
from datetime import datetime
from functools import cache

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_view import BigQueryViewBuilder
from recidiviz.calculator.query.state.views.analyst_data.linear_project_latest import (
    LINEAR_PROJECT_LATEST_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.notion_linear_roadmap_latest import (
    NOTION_LINEAR_ROADMAP_LATEST_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_ar.us_ar_education_records_preprocessed import (
    VIEW_BUILDER as US_AR_EDUCATION_RECORDS_PREPROCESSED_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_ar.us_ar_program_achievements_preprocessed import (
    VIEW_BUILDER as US_AR_PROGRAM_ACHIEVEMENTS_PREPROCESSED_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_ar.us_ar_program_referrals_preprocessed import (
    VIEW_BUILDER as US_AR_PROGRAM_REFERRALS_PREPROCESSED_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_az.us_az_action_queue import (
    US_AZ_ACTION_QUEUE_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_az.us_az_home_plan_preprocessed import (
    US_AZ_HOME_PLAN_PREPROCESSED_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_ca.us_ca_sustainable_housing_status_periods import (
    US_CA_SUSTAINABLE_HOUSING_STATUS_PERIODS_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_co.us_co_jii_app_program_catalog import (
    US_CO_JII_APP_PROGRAM_CATALOG_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_co.us_co_metadata_program_catalog import (
    US_CO_METADATA_PROGRAM_CATALOG_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_co.us_co_policy_program_catalog import (
    US_CO_POLICY_PROGRAM_CATALOG_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_ia.us_ia_program_inventory_completed_sessions import (
    US_IA_PROGRAM_INVENTORY_COMPLETED_SESSIONS_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_ia.us_ia_program_inventory_dosage import (
    US_IA_PROGRAM_INVENTORY_DOSAGE_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_ia.us_ia_program_inventory_dosage_timeseries import (
    US_IA_PROGRAM_INVENTORY_DOSAGE_TIMESERIES_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_ia.us_ia_program_inventory_occurring_interventions import (
    US_IA_PROGRAM_INVENTORY_OCCURRING_INTERVENTIONS_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_ia.us_ia_program_inventory_office_visits import (
    US_IA_PROGRAM_INVENTORY_OFFICE_VISITS_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_mi.us_mi_supervision_level_raw_text_mappings import (
    US_MI_SUPERVISION_LEVEL_RAW_TEXT_MAPPINGS_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_pa.us_pa_address_and_form_info_preprocessed import (
    US_PA_ADDRESS_AND_FORM_PREPROCESSED_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_tn.us_tn_contact_comments_preprocessed import (
    US_TN_CONTACT_COMMENTS_PREPROCESSED_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_tn.us_tn_jii_raw_data_update_date import (
    US_TN_JII_RAW_DATA_UPDATE_DATE_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_tn.us_tn_jii_tools_date_aligned__OffenderCredit_latest import (
    US_TN_JII_TOOLS_DATE_ALIGNED_OFFENDER_CREDIT_LATEST_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_tn.us_tn_jii_tools_date_aligned__OffenderSentenceSummary_latest import (
    US_TN_JII_TOOLS_DATE_ALIGNED_OFFENDER_SENTENCE_SUMMARY_LATEST_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.analyst_data.us_tn.us_tn_relevant_contact_codes import (
    US_TN_RELEVANT_CONTACT_CODES_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.jii.state_specific_data.us_ar import (
    US_AR_RESIDENT_DATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.jii.state_specific_data.us_az import (
    US_AZ_RESIDENT_DATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.jii.state_specific_data.us_co import (
    US_CO_RESIDENT_DATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.jii.state_specific_data.us_ma import (
    US_MA_RESIDENT_DATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.jii.state_specific_data.us_nc import (
    US_NC_RESIDENT_DATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.jii.state_specific_data.us_nd import (
    US_ND_RESIDENT_DATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.jii.state_specific_data.us_ne import (
    US_NE_RESIDENT_DATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.jii.state_specific_data.us_nyc import (
    US_NYC_RESIDENT_DATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.jii.state_specific_data.us_tn import (
    US_TN_RESIDENT_DATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.prototypes.case_note_search.case_notes_data_store import (
    CASE_NOTES_DATA_STORE_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.reference.cleaned_offense_description_to_labels import (
    CLEANED_OFFENSE_DESCRIPTION_TO_LABELS_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.reference.completion_event_type_metadata import (
    get_completion_event_metadata_view_builder,
)
from recidiviz.calculator.query.state.views.sessions.admission_start_reason_dedup_priority import (
    ADMISSION_START_REASON_DEDUP_PRIORITY_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.sessions.assessment_lsir_scoring_key import (
    ASSESSMENT_LSIR_SCORING_KEY_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.sessions.cohort_month_index import (
    COHORT_MONTH_INDEX_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.sessions.compartment_level_1_dedup_priority import (
    COMPARTMENT_LEVEL_1_DEDUP_PRIORITY_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.sessions.compartment_level_2_dedup_priority import (
    COMPARTMENT_LEVEL_2_DEDUP_PRIORITY_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.sessions.custody_level_dedup_priority import (
    CUSTODY_LEVEL_DEDUP_PRIORITY_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.sessions.release_termination_reason_dedup_priority import (
    RELEASE_TERMINATION_REASON_DEDUP_PRIORITY_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.sessions.roster_role_dedup_priority import (
    ROSTER_ROLE_DEDUP_PRIORITY_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.sessions.state_staff_role_subtype_dedup_priority import (
    STATE_STAFF_ROLE_SUBTYPE_PRIORITY_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.sessions.supervision_level_dedup_priority import (
    SUPERVISION_LEVEL_DEDUP_PRIORITY_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.us_tn_tomis_1_0_analog_views.CodesDescription import (
    US_TN_TOMIS_CODESDESCRIPTION_ANALOG_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.us_tn_tomis_1_0_analog_views.TOMIS_CODESTABLE import (
    US_TN_TOMIS_CODESTABLE_ANALOG_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_ar.resident_metadata import (
    US_AR_RESIDENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_az.resident_metadata import (
    US_AZ_RESIDENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_co.resident_metadata import (
    US_CO_RESIDENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_ix.resident_metadata import (
    US_IX_RESIDENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_me.resident_metadata import (
    US_ME_RESIDENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_mi.resident_metadata import (
    US_MI_RESIDENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_mo.client_metadata import (
    US_MO_CLIENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_mo.resident_metadata import (
    US_MO_RESIDENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_nc.resident_metadata import (
    US_NC_RESIDENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_nd.resident_metadata import (
    US_ND_RESIDENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_ne.client_metadata import (
    US_NE_CLIENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_ne.resident_metadata import (
    US_NE_RESIDENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_tn.client_metadata import (
    US_TN_CLIENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_tn.resident_metadata import (
    US_TN_RESIDENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_tx.client_metadata import (
    US_TX_CLIENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_ut.client_metadata import (
    US_UT_CLIENT_METADATA_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.workflows.us_ut.resident_metadata import (
    US_UT_RESIDENT_METADATA_VIEW_BUILDER,
)
from recidiviz.ingest.direct.regions.direct_ingest_region_utils import (
    get_existing_direct_ingest_states,
)
from recidiviz.ingest.direct.types.direct_ingest_instance import DirectIngestInstance
from recidiviz.ingest.direct.views.direct_ingest_all_view_collector import (
    DirectIngestRawDataTableAllViewBuilder,
    DirectIngestRawDataTableAllViewCollector,
)
from recidiviz.ingest.direct.views.direct_ingest_latest_view_collector import (
    DirectIngestRawDataTableLatestViewBuilder,
    DirectIngestRawDataTableLatestViewCollector,
)
from recidiviz.monitoring.eng_metrics.pr_first_feedback import (
    PR_FIRST_FEEDBACK_VIEW_BUILDER,
)
from recidiviz.monitoring.eng_metrics.pr_latest_crawl import (
    PR_LATEST_CRAWL_VIEW_BUILDER,
)
from recidiviz.monitoring.eng_metrics.pr_review_requests import (
    PR_REVIEW_REQUESTS_VIEW_BUILDER,
)
from recidiviz.monitoring.eng_metrics.pr_reviewer_counts import (
    PR_REVIEWER_COUNTS_VIEW_BUILDER,
)
from recidiviz.monitoring.eng_metrics.pr_reviews import PR_REVIEWS_VIEW_BUILDER
from recidiviz.monitoring.eng_metrics.pr_stage_times import PR_STAGE_TIMES_VIEW_BUILDER
from recidiviz.monitoring.eng_metrics.pr_state_intervals import (
    PR_STATE_INTERVALS_VIEW_BUILDER,
)
from recidiviz.monitoring.platform_kpis.cost.bq_monthly_costs_by_dataset import (
    BQ_MONTHLY_COSTS_BY_DATASET_VIEW_BUILDER,
)
from recidiviz.monitoring.platform_kpis.cost.gcp_commitment_burndown import (
    GCP_COMMITMENT_BURNDOWN_VIEW_BUILDER,
)
from recidiviz.monitoring.platform_kpis.reliability.stale_metric_exports import (
    STALE_METRIC_EXPORTS_VIEW_BUILDER,
)
from recidiviz.monitoring.platform_kpis.velocity.dag_runtimes import (
    DAG_RUNTIMES_VIEW_BUILDER,
)
from recidiviz.outcome_metrics.transitions_schemas import (
    TRANSITIONS_ATTRIBUTE_COL_COMBINATIONS,
)
from recidiviz.outcome_metrics.views.transitions_metric_utils import (
    collect_view_builders_for_breadth_depth_metrics,
)
from recidiviz.utils import metadata
from recidiviz.utils.types import assert_type
from recidiviz.view_registry.deployed_source_table_repository import (
    build_source_table_repository_for_collected_schemata,
)
from recidiviz.view_registry.deployed_view_graphs import (
    builders_for_all_deployed_view_graphs,
)

STATE_CODE_COLUMN_NAME = "state_code"

# Views that provide simple mappings that can be used in joins which we do not expect to
#  have a state_code column. These tables will generally have no parent tables, instead
#  generating data via an UNNEST statement or other static means. If these tables do
#  have parent tables, they should be source tables that also don't have a state_code
#  column.
STATE_AGNOSTIC_MAPPINGS_VIEWS_WITHOUT_STATE_CODE_COLUMNS = {
    ADMISSION_START_REASON_DEDUP_PRIORITY_VIEW_BUILDER.address,
    ASSESSMENT_LSIR_SCORING_KEY_VIEW_BUILDER.address,
    CLEANED_OFFENSE_DESCRIPTION_TO_LABELS_VIEW_BUILDER.address,
    COHORT_MONTH_INDEX_VIEW_BUILDER.address,
    COMPARTMENT_LEVEL_1_DEDUP_PRIORITY_VIEW_BUILDER.address,
    COMPARTMENT_LEVEL_2_DEDUP_PRIORITY_VIEW_BUILDER.address,
    CUSTODY_LEVEL_DEDUP_PRIORITY_VIEW_BUILDER.address,
    RELEASE_TERMINATION_REASON_DEDUP_PRIORITY_VIEW_BUILDER.address,
    ROSTER_ROLE_DEDUP_PRIORITY_VIEW_BUILDER.address,
    STATE_STAFF_ROLE_SUBTYPE_PRIORITY_VIEW_BUILDER.address,
    SUPERVISION_LEVEL_DEDUP_PRIORITY_VIEW_BUILDER.address,
    get_completion_event_metadata_view_builder().address,
}


def state_specific_deployed_views_without_state_code_columns(
    deployed_view_builders_by_address: dict[BigQueryAddress, BigQueryViewBuilder],
) -> set[BigQueryAddress]:
    """Returns the addresses for state-specific views that we do not expect to have a
    state_code column. While it's generally good to add a state_code column to views
    that contain data for a single state, it's not extremely concerning to add
    exemptions here if you have a good reason.
    """
    # Raw data tables / associated views generally do not have `state_code`
    # columns, but it is not an issue if one does. Only include ones that do not.
    raw_data_latest_views_no_state_code_column = set()
    raw_data_views_no_state_code_column = set()

    for state_code, ingest_instance in itertools.product(
        get_existing_direct_ingest_states(), DirectIngestInstance
    ):
        raw_data_latest_views_no_state_code_column |= {
            view_builder.address
            for view_builder in DirectIngestRawDataTableLatestViewCollector(
                region_code=state_code.value,
                raw_data_source_instance=ingest_instance,
                # Regardless of whether a raw data table is properly documented, do
                # not ingest.
                filter_to_documented=False,
            ).collect_view_builders()
            if STATE_CODE_COLUMN_NAME
            not in {
                c.name
                for c in assert_type(
                    view_builder, DirectIngestRawDataTableLatestViewBuilder
                ).raw_file_config.current_columns
            }
        }
        raw_data_views_no_state_code_column |= {
            view_builder.address
            for view_builder in DirectIngestRawDataTableAllViewCollector(
                region_code=state_code.value,
                raw_data_source_instance=ingest_instance,
                # Regardless of whether a raw data table is properly documented, do
                # not ingest.
                filter_to_documented=False,
            ).collect_view_builders()
            if STATE_CODE_COLUMN_NAME
            not in {
                c.name
                for c in assert_type(
                    view_builder, DirectIngestRawDataTableAllViewBuilder
                ).raw_file_config.current_columns
            }
        }

    missing_state_code_col_addresses = {
        *raw_data_latest_views_no_state_code_column,
        *raw_data_views_no_state_code_column,
        US_AR_EDUCATION_RECORDS_PREPROCESSED_VIEW_BUILDER.address,
        US_AR_PROGRAM_ACHIEVEMENTS_PREPROCESSED_VIEW_BUILDER.address,
        US_AR_PROGRAM_REFERRALS_PREPROCESSED_VIEW_BUILDER.address,
        US_AZ_ACTION_QUEUE_VIEW_BUILDER.address,
        US_IA_PROGRAM_INVENTORY_OFFICE_VISITS_VIEW_BUILDER.address,
        US_IA_PROGRAM_INVENTORY_OCCURRING_INTERVENTIONS_VIEW_BUILDER.address,
        US_IA_PROGRAM_INVENTORY_COMPLETED_SESSIONS_VIEW_BUILDER.address,
        US_IA_PROGRAM_INVENTORY_DOSAGE_VIEW_BUILDER.address,
        US_IA_PROGRAM_INVENTORY_DOSAGE_TIMESERIES_VIEW_BUILDER.address,
        US_AZ_HOME_PLAN_PREPROCESSED_VIEW_BUILDER.address,
        US_CA_SUSTAINABLE_HOUSING_STATUS_PERIODS_VIEW_BUILDER.address,
        # state metadata views are single-state by definition, and including a state code
        # causes a duplicate field when they are bundled into JSON blobs for export
        US_MO_CLIENT_METADATA_VIEW_BUILDER.address,
        US_NE_CLIENT_METADATA_VIEW_BUILDER.address,
        US_TN_CLIENT_METADATA_VIEW_BUILDER.address,
        US_TX_CLIENT_METADATA_VIEW_BUILDER.address,
        US_UT_CLIENT_METADATA_VIEW_BUILDER.address,
        US_AR_RESIDENT_METADATA_VIEW_BUILDER.address,
        US_AZ_RESIDENT_METADATA_VIEW_BUILDER.address,
        US_CO_RESIDENT_METADATA_VIEW_BUILDER.address,
        US_IX_RESIDENT_METADATA_VIEW_BUILDER.address,
        US_ME_RESIDENT_METADATA_VIEW_BUILDER.address,
        US_MI_RESIDENT_METADATA_VIEW_BUILDER.address,
        US_MO_RESIDENT_METADATA_VIEW_BUILDER.address,
        US_NC_RESIDENT_METADATA_VIEW_BUILDER.address,
        US_ND_RESIDENT_METADATA_VIEW_BUILDER.address,
        US_NE_RESIDENT_METADATA_VIEW_BUILDER.address,
        US_TN_RESIDENT_METADATA_VIEW_BUILDER.address,
        US_UT_RESIDENT_METADATA_VIEW_BUILDER.address,
        # these are the tablet app equivalent of metadata views,
        # same reasoning about JSON bundling applies here
        US_AR_RESIDENT_DATA_VIEW_BUILDER.address,
        US_AZ_RESIDENT_DATA_VIEW_BUILDER.address,
        US_CO_RESIDENT_DATA_VIEW_BUILDER.address,
        US_MA_RESIDENT_DATA_VIEW_BUILDER.address,
        US_NC_RESIDENT_DATA_VIEW_BUILDER.address,
        US_ND_RESIDENT_DATA_VIEW_BUILDER.address,
        US_NE_RESIDENT_DATA_VIEW_BUILDER.address,
        US_NYC_RESIDENT_DATA_VIEW_BUILDER.address,
        US_TN_RESIDENT_DATA_VIEW_BUILDER.address,
        US_MI_SUPERVISION_LEVEL_RAW_TEXT_MAPPINGS_VIEW_BUILDER.address,
        US_PA_ADDRESS_AND_FORM_PREPROCESSED_VIEW_BUILDER.address,
        US_TN_CONTACT_COMMENTS_PREPROCESSED_VIEW_BUILDER.address,
        US_TN_JII_RAW_DATA_UPDATE_DATE_VIEW_BUILDER.address,
        US_TN_JII_TOOLS_DATE_ALIGNED_OFFENDER_SENTENCE_SUMMARY_LATEST_VIEW_BUILDER.address,
        US_TN_JII_TOOLS_DATE_ALIGNED_OFFENDER_CREDIT_LATEST_VIEW_BUILDER.address,
        US_TN_RELEVANT_CONTACT_CODES_VIEW_BUILDER.address,
        US_TN_TOMIS_CODESTABLE_ANALOG_VIEW_BUILDER.address,
        US_TN_TOMIS_CODESDESCRIPTION_ANALOG_VIEW_BUILDER.address,
        US_CO_JII_APP_PROGRAM_CATALOG_VIEW_BUILDER.address,
        US_CO_POLICY_PROGRAM_CATALOG_VIEW_BUILDER.address,
        US_CO_METADATA_PROGRAM_CATALOG_VIEW_BUILDER.address,
    }

    return {
        a
        for a in deployed_view_builders_by_address
        if a in missing_state_code_col_addresses
    }


def _get_breadth_depth_addresses_without_state_code() -> set[BigQueryAddress]:
    """Returns addresses for breadth/depth metric views that don't have a state_code
    column. These are views grouped by attributes other than state_code.
    """
    attribute_col_combinations_without_state_code = [
        cols
        for cols in TRANSITIONS_ATTRIBUTE_COL_COMBINATIONS
        if "state_code" not in {c.name for c in cols}
    ]

    current_year = datetime.now().year
    addresses: set[BigQueryAddress] = set()
    for year in range(2024, current_year + 1):
        for attribute_cols in attribute_col_combinations_without_state_code:
            for builder in collect_view_builders_for_breadth_depth_metrics(
                metric_year=year, attribute_cols=attribute_cols
            ):
                addresses.add(builder.address)
    return addresses


def state_agnostic_deployed_views_without_state_code_column(
    deployed_view_builders_by_address: dict[BigQueryAddress, BigQueryViewBuilder],
) -> set[BigQueryAddress]:
    """Returns the addresses for state-agnostic views that we do not expect to have a
    state_code column. This list should be added to *very* sparingly - generally, all
    views that have rows that can each be attributed to a single state should have a
    state_code column. Views in this list cannot be filtered by state_code when loading
    data for a single state to a sandbox.
    """
    missing_state_code_col_addresses = {
        *STATE_AGNOSTIC_MAPPINGS_VIEWS_WITHOUT_STATE_CODE_COLUMNS,
        # This view backs the Vertex AI for case note search and is not allowed to have a state_code column (only allowed to have id and jsonData columns)
        CASE_NOTES_DATA_STORE_VIEW_BUILDER.address,
        # These views look at the platform as a whole, not breaking data down by state.
        STALE_METRIC_EXPORTS_VIEW_BUILDER.address,
        BQ_MONTHLY_COSTS_BY_DATASET_VIEW_BUILDER.address,
        GCP_COMMITMENT_BURNDOWN_VIEW_BUILDER.address,
        DAG_RUNTIMES_VIEW_BUILDER.address,
        # These views are keyed by GitHub repo and PR number; engineering activity has
        # no state.
        PR_FIRST_FEEDBACK_VIEW_BUILDER.address,
        PR_LATEST_CRAWL_VIEW_BUILDER.address,
        PR_REVIEW_REQUESTS_VIEW_BUILDER.address,
        PR_REVIEWS_VIEW_BUILDER.address,
        PR_REVIEWER_COUNTS_VIEW_BUILDER.address,
        PR_STATE_INTERVALS_VIEW_BUILDER.address,
        PR_STAGE_TIMES_VIEW_BUILDER.address,
        # These views calculate cross-state metrics for orgwide impact tracking
        *_get_breadth_depth_addresses_without_state_code(),
        # This view joins the Notion roadmap's free-text "state" column with Linear
        # project data; it isn't keyed by StateCode and spans all states in one row set.
        NOTION_LINEAR_ROADMAP_LATEST_VIEW_BUILDER.address,
        # This view lists Linear projects across all states. Its state label column
        # holds Linear label names, which aren't StateCode values, and is null for
        # cross-state projects.
        LINEAR_PROJECT_LATEST_VIEW_BUILDER.address,
    }

    return {
        a
        for a in deployed_view_builders_by_address
        if a in missing_state_code_col_addresses
    }


@cache
def get_deployed_addresses_without_state_code_column(
    # We require project_id as an argument so that we don't return incorrect cached
    # results when metadata.project_id() changes (e.g. in tests).
    project_id: str,
) -> set[BigQueryAddress]:
    """Returns all the addresses involved in the full deployed view graph (view
    addresses, materialized table addresses, source table addresses) which we expect
    to not have any state_code column.
    """
    if project_id != metadata.project_id():
        raise ValueError(
            f"Expected project_id [{project_id}] to match metadata.project_id() "
            f"[{metadata.project_id()}]"
        )

    source_table_configs_by_address = (
        build_source_table_repository_for_collected_schemata(
            project_id=project_id
        ).source_tables
    )
    deployed_view_builders_by_address = {
        vb.address: vb for vb in builders_for_all_deployed_view_graphs()
    }

    views_no_state_code = state_specific_deployed_views_without_state_code_columns(
        deployed_view_builders_by_address
    ) | state_agnostic_deployed_views_without_state_code_column(
        deployed_view_builders_by_address
    )

    materialized_tables_no_state_code = {
        deployed_view_builders_by_address[view_address].table_for_query
        for view_address in views_no_state_code
    }

    source_tables_no_state_code = {
        a
        for a, config in source_table_configs_by_address.items()
        if not config.has_column(STATE_CODE_COLUMN_NAME)
    }

    return (
        source_tables_no_state_code
        | views_no_state_code
        | materialized_tables_no_state_code
    )


def get_source_tables_to_pseudocolumns() -> dict[BigQueryAddress, list[str]]:
    """Returns a map of source table addresses to any pseudocolumns present on that
    table.
    """
    source_table_configs_by_address = (
        build_source_table_repository_for_collected_schemata(
            project_id=metadata.project_id()
        ).source_tables
    )

    return {
        a: [c.name for c in config.pseudocolumns]
        for a, config in source_table_configs_by_address.items()
        if config.pseudocolumns
    }
