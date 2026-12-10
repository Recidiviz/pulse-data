# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2019 Recidiviz, Inc.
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

"""Contains configured data validations to perform."""
import os
from functools import cache
from typing import Dict, List, Tuple

from recidiviz.common.module_collector_mixin import ModuleCollectorMixin
from recidiviz.utils import metadata
from recidiviz.utils.environment import GCP_PROJECT_PRODUCTION
from recidiviz.validation import config
from recidiviz.validation.checks.existence_check import ExistenceDataValidationCheck
from recidiviz.validation.checks.sameness_check import (
    SamenessDataValidationCheck,
    SamenessDataValidationCheckType,
)
from recidiviz.validation.config import regions as validation_regions
from recidiviz.validation.validation_config import (
    ValidationGlobalConfig,
    ValidationRegionConfig,
)
from recidiviz.validation.validation_models import (
    DataValidationCheck,
    ValidationCategory,
)
from recidiviz.validation.views.classification.configured_validations import (
    get_all_classification_validations,
)
from recidiviz.validation.views.sentencing.case_insights_rates_missing_charges import (
    CASE_INSIGHTS_RATES_MISSING_CHARGES_VIEW_BUILDER,
)
from recidiviz.validation.views.sentencing.case_insights_record_sentencing_charge_record_offense_mismatch import (
    CASE_INSIGHTS_RECORD_SENTENCING_CHARGE_RECORD_OFFENSE_MISMATCH_VIEW_BUILDER,
)
from recidiviz.validation.views.sentencing.sentencing_case_record_duplicate_case_ids import (
    SENTENCING_CASE_RECORD_DUPLICATE_CASE_IDS_VIEW_BUILDER,
)
from recidiviz.validation.views.sentencing.sentencing_client_record_duplicate_client_ids import (
    SENTENCING_CLIENT_RECORD_DUPLICATE_CLIENT_IDS_VIEW_BUILDER,
)
from recidiviz.validation.views.sentencing.sentencing_offense_record_duplicate_case_offense_ids import (
    SENTENCING_OFFENSE_RECORD_DUPLICATE_CASE_OFFENSE_IDS_VIEW_BUILDER,
)
from recidiviz.validation.views.sentencing.sentencing_staff_record_duplicate_staff_ids import (
    SENTENCING_STAFF_RECORD_DUPLICATE_STAFF_IDS_VIEW_BUILDER,
)
from recidiviz.validation.views.sentencing.us_mo_sentencing_case_no_linked_offenses import (
    US_MO_SENTENCING_CASE_NO_LINKED_OFFENSES_VIEW_BUILDER,
)
from recidiviz.validation.views.sentencing.us_mo_sentencing_sentence_cohort_data_issues import (
    US_MO_SENTENCING_SENTENCE_COHORT_DATA_ISSUES_VIEW_BUILDER,
)
from recidiviz.validation.views.sentencing.us_mo_sentencing_time_served_all_data_issues import (
    US_MO_SENTENCING_TIME_SERVED_ALL_DATA_ISSUES_VIEW_BUILDER,
)
from recidiviz.validation.views.sentencing.us_mo_sentencing_time_served_preprocessed_data_issues import (
    US_MO_SENTENCING_TIME_SERVED_PREPROCESSED_DATA_ISSUES_VIEW_BUILDER,
)
from recidiviz.validation.views.sentencing.us_nd_recidiviz_reference_offense_category_mapping_incomplete import (
    US_ND_RECIDIVIZ_REFERENCE_OFFENSE_CATEGORY_MAPPING_INCOMPLETE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.active_in_population_after_death_date import (
    ACTIVE_IN_POPULATION_AFTER_DEATH_DATE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.active_program_participation_by_region_internal_consistency import (
    ACTIVE_PROGRAM_PARTICIPATION_BY_REGION_INTERNAL_CONSISTENCY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.admission_pfi_pop_pfi_mismatch import (
    ADMISSION_PFI_POP_PFI_MISMATCH_VIEW_BUILDER,
)
from recidiviz.validation.views.state.analyst_data_validation.analyst_data_span_validations import (
    ANALYST_DATA_MAGIC_END_DATE_SPANS_VIEW_BUILDER,
    ANALYST_DATA_NULL_START_DATE_SPANS_VIEW_BUILDER,
    ANALYST_DATA_OVERLAPPING_SPANS_VIEW_BUILDER,
    ANALYST_DATA_START_AFTER_END_DATE_SPANS_VIEW_BUILDER,
    ANALYST_DATA_ZERO_DAY_SPANS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.analyst_data_validation.us_ma_resident_egt_discrepancy import (
    US_MA_RESIDENT_EGT_DISCREPANCY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.analyst_data_validation.us_ma_resident_monthly_credit_activity_discrepancy import (
    US_MA_RESIDENT_MONTHLY_CREDIT_ACTIVITY_DISCREPANCY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.analyst_data_validation.us_pa.us_pa_releases_preprocessed_validations import (
    US_PA_DIFFERENT_INMATE_ID_AND_INMATE_ID_OLD_VIEW_BUILDER,
    US_PA_IS_SCI_VIEW_BUILDER,
    US_PA_NO_NEEDS_CATEGORY_RELEASE_STATUS_VIEW_BUILDER,
    US_PA_NO_NULL_SPAN_EXTERNAL_ID_VIEW_BUILDER,
    US_PA_NO_UNKNOWN_RELEASE_STATUS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.analyst_data_validation.us_tn.us_tn_classification_2026_policy_form_edit_or_download_not_in_frontend_scores import (
    US_TN_CLASSIFICATION_2026_POLICY_FORM_EDIT_OR_DOWNLOAD_NOT_IN_FRONTEND_SCORES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.analyst_data_validation.us_tn.us_tn_classification_2026_policy_without_recent_form_download import (
    US_TN_CLASSIFICATION_2026_POLICY_WITHOUT_RECENT_FORM_DOWNLOAD_VIEW_BUILDER,
)
from recidiviz.validation.views.state.analyst_data_validation.us_tn.us_tn_loopback_missing_classifications import (
    US_TN_LOOPBACK_MISSING_CLASSIFICATIONS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.analyst_data_validation.us_tn.us_tn_loopback_wonky_recidiviz_data import (
    US_TN_LOOPBACK_WONKY_RECIDIVIZ_DATA_VIEW_BUILDER,
)
from recidiviz.validation.views.state.analyst_data_validation.us_tn.us_tn_loopback_wonky_tomis_data import (
    US_TN_LOOPBACK_WONKY_TOMIS_DATA_VIEW_BUILDER,
)
from recidiviz.validation.views.state.analyst_data_validation.us_tn.us_tn_loopback_wrong_last_classification_date import (
    US_TN_LOOPBACK_WRONG_LAST_CLASSIFICATION_DATE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.dataflow_metrics.configured_validations import (
    get_all_dataflow_metrics_validations,
)
from recidiviz.validation.views.state.in_custody_sps_have_associated_ip import (
    IN_CUSTODY_SPS_HAVE_ASSOCIATED_IP_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_admission_after_open_period import (
    INCARCERATION_ADMISSION_AFTER_OPEN_PERIOD_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_admission_person_level_external_comparison import (
    INCARCERATION_ADMISSION_PERSON_LEVEL_EXTERNAL_COMPARISON_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_commitments_subset_of_admissions import (
    INCARCERATION_COMMITMENTS_SUBSET_OF_ADMISSIONS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_lengths_by_demographics_internal_consistency import (
    INCARCERATION_LENGTHS_BY_DEMOGRAPHICS_INTERNAL_CONSISTENCY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_population_by_admission_reason_internal_consistency import (
    INCARCERATION_POPULATION_BY_ADMISSION_REASON_INTERNAL_CONSISTENCY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_population_by_demographic_internal_comparison import (
    INCARCERATION_POPULATION_BY_DEMOGRAPHIC_INTERNAL_COMPARISON_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_population_by_facility_by_demographics_internal_consistency import (
    INCARCERATION_POPULATION_BY_FACILITY_BY_DEMOGRAPHICS_INTERNAL_CONSISTENCY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_population_by_facility_external_comparison import (
    INCARCERATION_POPULATION_BY_FACILITY_EXTERNAL_COMPARISON_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_population_by_prioritized_race_and_ethnicity_by_period_internal_consistency import (
    INCARCERATION_POPULATION_BY_PRIORITIZED_RACE_AND_ETHNICITY_BY_PERIOD_INTERNAL_CONSISTENCY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_population_person_level_external_comparison import (
    INCARCERATION_POPULATION_PERSON_LEVEL_EXTERNAL_COMPARISON_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_population_person_level_external_comparison_matching_people_with_custody_level import (
    INCARCERATION_POPULATION_PERSON_LEVEL_EXTERNAL_COMPARISON_MATCHING_PEOPLE_WITH_CUSTODY_LEVEL_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_population_person_level_external_comparison_matching_people_with_facility import (
    INCARCERATION_POPULATION_PERSON_LEVEL_EXTERNAL_COMPARISON_MATCHING_PEOPLE_WITH_FACILITY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_release_person_level_external_comparison import (
    INCARCERATION_RELEASE_PERSON_LEVEL_EXTERNAL_COMPARISON_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_release_prior_to_admission import (
    INCARCERATION_RELEASE_PRIOR_TO_ADMISSION_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_release_reason_no_date import (
    INCARCERATION_RELEASE_REASON_NO_DATE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_release_reason_no_release_date import (
    INCARCERATION_RELEASE_REASON_NO_RELEASE_DATE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_releases_by_type_by_period_internal_consistency import (
    INCARCERATION_RELEASES_BY_TYPE_BY_PERIOD_INTERNAL_CONSISTENCY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.incarceration_staff_sessions_state_missing_stable_id_type import (
    INCARCERATION_STAFF_SESSIONS_STATE_MISSING_STABLE_ID_TYPE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.insights_primary_users_not_in_state_staff import (
    INSIGHTS_PRIMARY_USERS_NOT_IN_STATE_STAFF_VIEW_BUILDER,
)
from recidiviz.validation.views.state.invalid_admission_reason_and_pfi import (
    INVALID_ADMISSION_REASON_AND_PFI_VIEW_BUILDER,
)
from recidiviz.validation.views.state.invalid_admission_reasons_for_commitments_from_supervision import (
    INVALID_ADMISSION_REASONS_FOR_COMMITMENTS_FROM_SUPERVISION_VIEW_BUILDER,
)
from recidiviz.validation.views.state.invalid_admission_reasons_for_temporary_custody import (
    INVALID_ADMISSION_REASONS_FOR_TEMPORARY_CUSTODY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.invalid_admitted_from_supervision_admission_reason import (
    INVALID_ADMITTED_FROM_SUPERVISION_ADMISSION_REASON_VIEW_BUILDER,
)
from recidiviz.validation.views.state.invalid_null_pfi_in_metrics import (
    INVALID_NULL_PFI_IN_METRICS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.invalid_null_spfi_in_normalized_ips import (
    INVALID_NULL_SPFI_NORMALIZED_IPS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.invalid_pfi_for_temporary_custody_admissions import (
    INVALID_PFI_FOR_TEMPORARY_CUSTODY_ADMISSIONS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.invalid_release_reasons_for_temporary_custody import (
    INVALID_RELEASE_REASONS_FOR_TEMPORARY_CUSTODY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.jii_texting_multiple_welcome_messages import (
    JII_TEXTING_MULTIPLE_WELCOME_MESSAGES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.jii_texting_no_recent_texts import (
    JII_TEXTING_NO_RECENT_TEXTS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.jii_texting_texts_missing_scheduled_contact import (
    JII_TEXTING_TEXTS_MISSING_SCHEDULED_CONTACT_VIEW_BUILDER,
)
from recidiviz.validation.views.state.jii_to_text_percent_change_exceeded import (
    JII_TO_TEXT_PERCENT_CHANGE_EXCEEDED_VIEW_BUILDER,
)
from recidiviz.validation.views.state.location_ids_to_names_unique_ids import (
    LOCATION_IDS_TO_NAMES_UNIQUE_IDS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.location_metadata.configured_validations import (
    get_all_location_metadata_validations,
)
from recidiviz.validation.views.state.multiple_supervision_info_for_commitment_admission import (
    MULTIPLE_SUPERVISION_INFO_FOR_COMMITMENT_ADMISSION_VIEW_BUILDER,
)
from recidiviz.validation.views.state.outliers.configured_validations import (
    get_all_outliers_validations,
)
from recidiviz.validation.views.state.overlapping_incarceration_periods import (
    OVERLAPPING_INCARCERATION_PERIODS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.overlapping_supervision_periods import (
    OVERLAPPING_SUPERVISION_PERIODS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.parole_agent_badge_number_changes import (
    PA_BADGE_NUMBER_CHANGES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.primary_keys_unique_across_all_states import (
    PRIMARY_KEYS_UNIQUE_ACROSS_ALL_STATES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.product_roster_archive_missing_prioritized_role import (
    PRODUCT_ROSTER_ARCHIVE_MISSING_PRIORITIZED_ROLE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.product_roster_blocked_30_days import (
    PRODUCT_ROSTER_BLOCKED_30_DAYS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.product_roster_upcoming_blocks import (
    PRODUCT_ROSTER_UPCOMING_BLOCKS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.public_pathways.public_pathways_mismatch_with_raw_data import (
    PUBLIC_PATHWAYS_MISMATCH_WITH_RAW_DATA_VIEW_BUILDER,
)
from recidiviz.validation.views.state.raw_data.us_ma_egt_earning_group_proportions_stable_counts import (
    US_MA_EGT_EARNING_GROUP_PROPORTIONS_STABLE_COUNTS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.recidivism_person_level_external_comparison_matching_people import (
    RECIDIVISM_PERSON_LEVEL_EXTERNAL_COMPARISON_MATCHING_PEOPLE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.recidivism_release_cohort_person_level_external_comparison import (
    RECIDIVISM_RELEASE_COHORT_PERSON_LEVEL_EXTERNAL_COMPARISON_VIEW_BUILDER,
)
from recidiviz.validation.views.state.revocation_matrix_caseload_admission_history import (
    REVOCATION_MATRIX_CASELOAD_ADMISSION_HISTORY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.revocation_matrix_comparison_by_month import (
    REVOCATION_MATRIX_COMPARISON_BY_MONTH_VIEW_BUILDER,
)
from recidiviz.validation.views.state.revocation_matrix_comparison_revocation_cell_vs_caseload import (
    REVOCATION_MATRIX_COMPARISON_REVOCATION_CELL_VS_CASELOAD_VIEW_BUILDER,
)
from recidiviz.validation.views.state.revocation_matrix_comparison_revocations_by_officer import (
    REVOCATION_MATRIX_COMPARISON_REVOCATIONS_BY_OFFICER_VIEW_BUILDER,
)
from recidiviz.validation.views.state.revocation_matrix_comparison_supervision_population import (
    REVOCATION_MATRIX_COMPARISON_SUPERVISION_POPULATION_VIEW_BUILDER,
)
from recidiviz.validation.views.state.revocation_matrix_distribution_by_gender_comparison import (
    REVOCATION_MATRIX_DISTRIBUTION_BY_GENDER_COMPARISON_VIEW_BUILDER,
)
from recidiviz.validation.views.state.revocation_matrix_distribution_by_race_comparison import (
    REVOCATION_MATRIX_DISTRIBUTION_BY_RACE_COMPARISON_VIEW_BUILDER,
)
from recidiviz.validation.views.state.segment_events_unknown_product_type import (
    SEGMENT_EVENTS_UNKNOWN_PRODUCT_TYPE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.sentence_sessions.open_sessions_without_active_sentences import (
    OPEN_SESSIONS_WITHOUT_ACTIVE_SENTENCES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.sentence_sessions.overlapping_sentence_inferred_group_serving_periods import (
    OVERLAPPING_SENTENCE_INFERRED_GROUP_SERVING_PERIODS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.sentence_type_by_district_by_demographics_internal_consistency import (
    SENTENCE_TYPE_BY_DISTRICT_BY_DEMOGRAPHICS_INTERNAL_CONSISTENCY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.sentences.normalized_state_charge_missing_descriptions import (
    NORMALIZED_STATE_CHARGE_MISSING_DESCRIPTIONS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.sentences.normalized_state_charge_missing_uniform_offense_labels import (
    NORMALIZED_STATE_CHARGE_MISSING_UNIFORM_OFFENSE_LABELS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.sentences.sentence_inferred_group_projected_dates_mismatch import (
    SENTENCE_INFERRED_GROUP_PROJECTED_DATES_VALIDATION_VIEW_BUILDER,
)
from recidiviz.validation.views.state.sentences.sentences_missing_date_imposed import (
    SENTENCES_MISSING_DATE_IMPOSED_VIEW_BUILDER,
)
from recidiviz.validation.views.state.sentences.session_liberty_releases_with_no_sentence_completion_date import (
    SESSION_LIBERTY_RELEASES_WITH_NO_SENTENCE_COMPLETION_DATE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.sentences.session_new_admissions_with_no_sentence_date_imposed import (
    SESSION_NEW_ADMISSIONS_WITH_NO_SENTENCE_DATE_IMPOSED_VIEW_BUILDER,
)
from recidiviz.validation.views.state.sentences.sessions_missing_closest_sentence_imposed_group import (
    SESSIONS_MISSING_CLOSEST_SENTENCE_IMPOSED_GROUP_VIEW_BUILDER,
)
from recidiviz.validation.views.state.sessions.mismatched_supervision_staff_attribute_sessions_locations import (
    MISMATCHED_SUPERVISION_STAFF_ATTRIBUTE_SESSIONS_LOCATION_VIEW_BUILDER,
)
from recidiviz.validation.views.state.sessions.person_caseload_location_sessions import (
    PERSON_CASELOAD_LOCATION_SESSIONS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.sessions.session_location_names_no_duplicates import (
    SESSION_LOCATION_NAMES_NO_DUPLICATES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.sessions.sessions_persons_in_incarceration_or_supervision import (
    SESSIONS_IN_INCARCERATION_OR_SUPERVISION_VIEW_BUILDER,
)
from recidiviz.validation.views.state.stable_counts.configured_validations import (
    get_all_stable_counts_validations,
)
from recidiviz.validation.views.state.stale_raw_data_based_on_sentinel_dates import (
    STALE_RAW_DATA_BASED_ON_SENTINEL_DATES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.supervision_district_reference_issues import (
    SUPERVISION_DISTRICT_REFERENCE_ISSUES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.supervision_population_by_district_by_demographics_internal_consistency import (
    SUPERVISION_POPULATION_BY_DISTRICT_BY_DEMOGRAPHICS_INTERNAL_CONSISTENCY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.supervision_population_by_prioritized_race_and_ethnicity_by_period_internal_consistency import (
    SUPERVISION_POPULATION_BY_PRIORITIZED_RACE_AND_ETHNICITY_BY_PERIOD_INTERNAL_CONSISTENCY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.supervision_population_by_type_external_comparison import (
    SUPERVISION_POPULATION_BY_TYPE_EXTERNAL_COMPARISON_VIEW_BUILDER,
)
from recidiviz.validation.views.state.supervision_population_person_level_external_comparison import (
    SUPERVISION_POPULATION_PERSON_LEVEL_EXTERNAL_COMPARISON_VIEW_BUILDER,
)
from recidiviz.validation.views.state.supervision_population_person_level_external_comparison_matching_people import (
    SUPERVISION_POPULATION_PERSON_LEVEL_EXTERNAL_COMPARISON_MATCHING_PEOPLE_WITH_DISTRICT_VIEW_BUILDER,
    SUPERVISION_POPULATION_PERSON_LEVEL_EXTERNAL_COMPARISON_MATCHING_PEOPLE_WITH_LEVEL_VIEW_BUILDER,
    SUPERVISION_POPULATION_PERSON_LEVEL_EXTERNAL_COMPARISON_MATCHING_PEOPLE_WITH_OFFICER_VIEW_BUILDER,
)
from recidiviz.validation.views.state.supervision_revocations_by_period_by_type_by_demographics_internal_consistency import (
    SUPERVISION_REVOCATIONS_BY_PERIOD_BY_TYPE_BY_DEMOGRAPHICS_INTERNAL_CONSISTENCY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.supervision_start_person_level_external_comparison import (
    SUPERVISION_START_PERSON_LEVEL_EXTERNAL_COMPARISON_VIEW_BUILDER,
)
from recidiviz.validation.views.state.supervision_termination_person_level_external_comparison import (
    SUPERVISION_TERMINATION_PERSON_LEVEL_EXTERNAL_COMPARISON_VIEW_BUILDER,
)
from recidiviz.validation.views.state.supervision_termination_prior_to_start import (
    SUPERVISION_TERMINATION_PRIOR_TO_START_VIEW_BUILDER,
)
from recidiviz.validation.views.state.supervision_termination_reason_no_date import (
    SUPERVISION_TERMINATION_REASON_NO_DATE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.tasks.configured_validations import (
    get_all_tasks_validations,
)
from recidiviz.validation.views.state.us_ar_edovo_monthly_accounting_hours_balance import (
    US_AR_EDOVO_MONTHLY_ACCOUNTING_HOURS_BALANCE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_edovo_monthly_accounting_hours_match_proposed_credit import (
    US_AR_EDOVO_MONTHLY_ACCOUNTING_HOURS_MATCH_PROPOSED_CREDIT_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_edovo_monthly_accounting_no_duplicate_person_months import (
    US_AR_EDOVO_MONTHLY_ACCOUNTING_NO_DUPLICATE_PERSON_MONTHS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_edovo_proposed_credit_no_duplicate_person_months import (
    US_AR_EDOVO_PROPOSED_CREDIT_NO_DUPLICATE_PERSON_MONTHS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_edovo_proposed_credit_only_paa_residents import (
    US_AR_EDOVO_PROPOSED_CREDIT_ONLY_PAA_RESIDENTS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_edovo_records_preprocessed_late_receipts import (
    US_AR_EDOVO_RECORDS_PREPROCESSED_LATE_RECEIPTS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_edovo_records_preprocessed_no_future_passed_dates import (
    US_AR_EDOVO_RECORDS_PREPROCESSED_NO_FUTURE_PASSED_DATES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_edovo_records_preprocessed_no_multiple_person_ids_per_adcnumber import (
    US_AR_EDOVO_RECORDS_PREPROCESSED_NO_MULTIPLE_PERSON_IDS_PER_ADCNUMBER_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_edovo_records_preprocessed_no_null_received_at import (
    US_AR_EDOVO_RECORDS_PREPROCESSED_NO_NULL_RECEIVED_AT_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_edovo_records_preprocessed_no_unmatched_ar_doc_completions import (
    US_AR_EDOVO_RECORDS_PREPROCESSED_NO_UNMATCHED_AR_DOC_COMPLETIONS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_edovo_records_preprocessed_stale_receipts import (
    US_AR_EDOVO_RECORDS_PREPROCESSED_STALE_RECEIPTS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_edovo_writeback_no_double_writes import (
    US_AR_EDOVO_WRITEBACK_NO_DOUBLE_WRITES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_edovo_writeback_no_unattempted_months import (
    US_AR_EDOVO_WRITEBACK_NO_UNATTEMPTED_MONTHS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_edovo_writeback_no_unresolved_writes import (
    US_AR_EDOVO_WRITEBACK_NO_UNRESOLVED_WRITES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_edovo_writeback_referrals_without_credit import (
    US_AR_EDOVO_WRITEBACK_REFERRALS_WITHOUT_CREDIT_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_edovo_writeback_stale_runs import (
    US_AR_EDOVO_WRITEBACK_STALE_RUNS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_ged_completions_flag_date_consistency import (
    US_AR_GED_COMPLETIONS_FLAG_DATE_CONSISTENCY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_ged_completions_no_duplicate_persons import (
    US_AR_GED_COMPLETIONS_NO_DUPLICATE_PERSONS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_ged_completions_no_future_completion_dates import (
    US_AR_GED_COMPLETIONS_NO_FUTURE_COMPLETION_DATES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_ged_completions_no_null_completion_date import (
    US_AR_GED_COMPLETIONS_NO_NULL_COMPLETION_DATE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_ged_writeback_action_reason_consistency import (
    US_AR_GED_WRITEBACK_ACTION_REASON_CONSISTENCY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_ged_writeback_expected_vs_actual_action import (
    US_AR_GED_WRITEBACK_EXPECTED_VS_ACTUAL_ACTION_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_ged_writeback_no_double_writes import (
    US_AR_GED_WRITEBACK_NO_DOUBLE_WRITES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_ged_writeback_no_failed_actions import (
    US_AR_GED_WRITEBACK_NO_FAILED_ACTIONS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_resident_data_edovo_stale_hours import (
    US_AR_RESIDENT_DATA_EDOVO_STALE_HOURS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_ar_resident_data_no_duplicate_persons import (
    US_AR_RESIDENT_DATA_NO_DUPLICATE_PERSONS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_certificate_awards_to_sentence_credits_high_unexplained_no_match_rate import (
    US_CO_CERTIFICATE_AWARDS_TO_SENTENCE_CREDITS_HIGH_UNEXPLAINED_NO_MATCH_RATE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_certificate_awards_to_sentence_credits_no_double_claimed_credit import (
    US_CO_CERTIFICATE_AWARDS_TO_SENTENCE_CREDITS_NO_DOUBLE_CLAIMED_CREDIT_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_certificate_awards_to_sentence_credits_no_duplicate_certificate_awards import (
    US_CO_CERTIFICATE_AWARDS_TO_SENTENCE_CREDITS_NO_DUPLICATE_CERTIFICATE_AWARDS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_certificate_awards_to_sentence_credits_no_match_has_nonzero_recommended_credit import (
    US_CO_CERTIFICATE_AWARDS_TO_SENTENCE_CREDITS_NO_MATCH_HAS_NONZERO_RECOMMENDED_CREDIT_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_certificate_awards_to_sentence_credits_recommended_credit_diverges_from_source_amount import (
    US_CO_CERTIFICATE_AWARDS_TO_SENTENCE_CREDITS_RECOMMENDED_CREDIT_DIVERGES_FROM_SOURCE_AMOUNT_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_certificate_awards_to_sentence_credits_recommended_credit_is_negative import (
    US_CO_CERTIFICATE_AWARDS_TO_SENTENCE_CREDITS_RECOMMENDED_CREDIT_IS_NEGATIVE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_certificate_awards_to_sentence_credits_voided_or_ineligible_has_nonzero_recommended_credit import (
    US_CO_CERTIFICATE_AWARDS_TO_SENTENCE_CREDITS_VOIDED_OR_INELIGIBLE_HAS_NONZERO_RECOMMENDED_CREDIT_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_edovo_proposed_credit_no_duplicate_persons import (
    US_CO_EDOVO_PROPOSED_CREDIT_NO_DUPLICATE_PERSONS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_edovo_records_preprocessed_no_future_passed_dates import (
    US_CO_EDOVO_RECORDS_PREPROCESSED_NO_FUTURE_PASSED_DATES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_edovo_records_preprocessed_no_multiple_person_ids_per_adcnumber import (
    US_CO_EDOVO_RECORDS_PREPROCESSED_NO_MULTIPLE_PERSON_IDS_PER_ADCNUMBER_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_edovo_records_preprocessed_no_multiple_raw_ids_per_adcnumber import (
    US_CO_EDOVO_RECORDS_PREPROCESSED_NO_MULTIPLE_RAW_IDS_PER_ADCNUMBER_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_edovo_records_preprocessed_no_null_passed_date_when_has_passed import (
    US_CO_EDOVO_RECORDS_PREPROCESSED_NO_NULL_PASSED_DATE_WHEN_HAS_PASSED_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_edovo_records_preprocessed_no_unmatched_cdoc_completions import (
    US_CO_EDOVO_RECORDS_PREPROCESSED_NO_UNMATCHED_CDOC_COMPLETIONS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_policy_program_catalog_unmapped_category_group import (
    US_CO_POLICY_PROGRAM_CATALOG_UNMAPPED_CATEGORY_GROUP_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_work_engagement_multiple_sessions_credited_same_month import (
    US_CO_WORK_ENGAGEMENT_MULTIPLE_SESSIONS_CREDITED_SAME_MONTH_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_work_engagement_no_duplicate_person_session_months import (
    US_CO_WORK_ENGAGEMENT_NO_DUPLICATE_PERSON_SESSION_MONTHS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_co_work_proposed_credit_no_duplicate_offender_ids import (
    US_CO_WORK_PROPOSED_CREDIT_NO_DUPLICATE_OFFENDER_IDS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_me_invalid_snooze_notes import (
    US_ME_INVALID_SNOOZE_NOTES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.us_mo_staff_roster_unmatched_location_acronyms import (
    US_MO_STAFF_ROSTER_UNMATCHED_LOCATION_ACRONYMS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.user_metrics.intercom_email_sent_to_unprovisioned_user import (
    INTERCOM_EMAIL_SENT_TO_UNPROVISIONED_USER_VIEW_BUILDER,
)
from recidiviz.validation.views.state.user_metrics.officer_monthly_usage_report_actions_without_logins import (
    OFFICER_MONTHLY_USAGE_REPORT_ACTIONS_WITHOUT_LOGINS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.user_metrics.officer_monthly_usage_report_duplicate_rows import (
    OFFICER_MONTHLY_USAGE_REPORT_DUPLICATE_ROWS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.user_metrics.weekly_digest_email_sent_percent_change_exceeded import (
    WEEKLY_DIGEST_EMAIL_SENT_PERCENT_CHANGE_EXCEEDED_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.client_and_resident_record_percent_change_in_eligibility_exceeded import (
    CLIENT_AND_RESIDENT_RECORD_PERCENT_CHANGE_IN_ELIGIBILITY_EXCEEDED_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.client_record_archive_duplicate_person_ids import (
    CLIENT_RECORD_ARCHIVE_DUPLICATE_PERSON_IDS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.client_record_duplicate_person_external_ids import (
    CLIENT_RECORD_DUPLICATE_PERSON_EXTERNAL_IDS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.eligible_persons_missing_from_person_record import (
    ELIGIBLE_PERSONS_MISSING_FROM_PERSON_RECORD_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.missing_client_record_rows_null_full_name import (
    MISSING_CLIENT_RECORD_ROWS_NULL_FULL_NAME_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.missing_client_record_rows_null_officer import (
    MISSING_CLIENT_RECORD_ROWS_NULL_OFFICER_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.missing_client_record_rows_unknown_reason import (
    MISSING_CLIENT_RECORD_ROWS_UNKNOWN_REASON_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.opportunities_without_surfaceable_people import (
    OPPORTUNITIES_WITHOUT_SURFACEABLE_PEOPLE_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.pseudonymized_id_to_person_id_missing_ids import (
    PSEUDONYMIZED_ID_TO_PERSON_ID_MISSING_IDS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.pseudonymized_id_to_person_id_valid_primary_key import (
    PSEUDONYMIZED_ID_TO_PERSON_ID_VALID_PRIMARY_KEY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.snooze_archive_opportunity_types_without_config import (
    SNOOZE_ARCHIVE_OPPORTUNITY_TYPES_WITHOUT_CONFIG_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.us_az_resident_metadata_columns_never_populated import (
    US_AZ_RESIDENT_METADATA_COLUMNS_NEVER_POPULATED_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.us_az_resident_metadata_tpr_missing_dynamic_criteria import (
    ACTUAL_NO_DYNAMIC_BLOCKER_COLUMN_NAME,
    EXPECTED_NO_DYNAMIC_BLOCKER_COLUMN_NAME,
    US_AZ_RESIDENT_METADATA_TPR_MISSING_DYNAMIC_CRITERIA_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.us_ix_overdue_f2f_contact_missing_from_supervision_tasks import (
    US_IX_OVERDUE_F2F_CONTACT_MISSING_FROM_SUPERVISION_TASKS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.us_ix_reception_residents_not_eligible_for_any_facility import (
    US_IX_RECEPTION_RESIDENTS_NOT_ELIGIBLE_FOR_ANY_FACILITY_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.us_mi_flag_new_offense_codes import (
    US_MI_FLAG_NEW_OFFENSE_CODES_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows.us_mi_scc_review_start_date_incorrect_denials import (
    US_MI_SCC_REVIEW_START_DATE_INCORRECT_DENIALS_VIEW_BUILDER,
)
from recidiviz.validation.views.state.workflows_primary_users_not_in_state_staff import (
    WORKFLOWS_PRIMARY_USERS_NOT_IN_STATE_STAFF_VIEW_BUILDER,
)
from recidiviz.validation.views.static_reference_tables.experiment_assignments_unit_of_analysis_validation import (
    EXPERIMENT_ASSIGNMENTS_UNIT_OF_ANALYSIS_VALIDATION_VIEW_BUILDER,
)
from recidiviz.validation.views.static_reference_tables.us_ix_core_programs_by_facility_unknown_facilities_validation import (
    US_IX_CORE_PROGRAMS_BY_FACILITY_UNKNOWN_FACILITIES_VALIDATION_VIEW_BUILDER,
)
from recidiviz.validation.views.static_reference_tables.us_tx_contact_standards_bucket_concurrency_validation import (
    US_TX_CONTACT_STANDARDS_BUCKET_CONCURRENCY_VALIDATION_VIEW_BUILDER,
)
from recidiviz.validation.views.static_reference_tables.us_tx_contact_standards_column_values_validation import (
    US_TX_CONTACT_STANDARDS_COLUMN_VALUES_VALIDATION_VIEW_BUILDER,
)
from recidiviz.validation.views.static_reference_tables.us_tx_contact_standards_condition_columns_validation import (
    US_TX_CONTACT_STANDARDS_CONDITION_COLUMNS_VALIDATION_VIEW_BUILDER,
)
from recidiviz.validation.views.static_reference_tables.us_tx_risk_assessment_event_types_validation import (
    US_TX_RISK_ASSESSMENT_EVENT_TYPES_VALIDATION_VIEW_BUILDER,
)
from recidiviz.validation.views.static_reference_tables.us_tx_risk_assessment_reference_cadence_config_validation import (
    US_TX_RISK_ASSESSMENT_REFERENCE_CADENCE_CONFIG_VALIDATION_VIEW_BUILDER,
)
from recidiviz.validation.views.static_reference_tables.us_tx_risk_assessment_reference_duplicate_keys_validation import (
    US_TX_RISK_ASSESSMENT_REFERENCE_DUPLICATE_KEYS_VALIDATION_VIEW_BUILDER,
)
from recidiviz.validation.views.task_eligibility.completion_event_type_mismatch import (
    COMPLETION_EVENT_TYPE_MISMATCH_VIEW_BUILDER,
)
from recidiviz.validation.views.task_eligibility.configured_validations import (
    get_all_task_eligibility_validations,
)


def _get_validation_region_module_paths() -> List[Tuple[str, str]]:
    region_modules = ModuleCollectorMixin.get_submodules(
        validation_regions, submodule_name_prefix_filter=None
    )
    validation_region_module_paths = []
    for region_module in region_modules:
        if region_module.__file__ is None:
            raise ValueError(f"No file associated with {region_module}.")
        region_module_path = os.path.dirname(region_module.__file__)
        region_code = os.path.split(region_module_path)[-1].lower()
        validation_region_module_paths.append((region_code, region_module_path))

    return validation_region_module_paths


@cache
def get_validation_region_configs() -> Dict[str, ValidationRegionConfig]:
    """Reads all region configs for regions with configs defined in the
    recidiviz.validation.config.regions module.
    """

    validation_region_configs = {}
    for region_code, region_module_path in _get_validation_region_module_paths():
        config_path = os.path.join(
            region_module_path, f"{region_code.lower()}_validation_config.yaml"
        )
        validation_region_configs[
            region_code.upper()
        ] = ValidationRegionConfig.from_yaml(config_path)

    return validation_region_configs


def get_validation_global_config() -> ValidationGlobalConfig:
    return ValidationGlobalConfig.from_yaml(
        os.path.join(os.path.dirname(config.__file__), "validation_global_config.yaml")
    )


@cache
def get_all_validations() -> List[DataValidationCheck]:
    """Returns the full list of configured validations to perform. This is not built as a top-level variable because the
    views cannot be built locally being run inside of a local_project_id_override block.
    """

    region_configs = get_validation_region_configs()

    all_data_validations: List[DataValidationCheck] = [
        *get_all_task_eligibility_validations(),
        *get_all_classification_validations(),
        *get_all_dataflow_metrics_validations(),
        *get_all_location_metadata_validations(),
        *get_all_tasks_validations(),
        *get_all_stable_counts_validations(region_configs),
        *get_all_outliers_validations(region_configs),
        ExistenceDataValidationCheck(
            view_builder=ADMISSION_PFI_POP_PFI_MISMATCH_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=INCARCERATION_ADMISSION_AFTER_OPEN_PERIOD_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=INCARCERATION_COMMITMENTS_SUBSET_OF_ADMISSIONS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=INCARCERATION_STAFF_SESSIONS_STATE_MISSING_STABLE_ID_TYPE_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=INCARCERATION_RELEASE_PRIOR_TO_ADMISSION_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=INCARCERATION_RELEASE_REASON_NO_DATE_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=OVERLAPPING_INCARCERATION_PERIODS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=INCARCERATION_RELEASE_REASON_NO_RELEASE_DATE_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=SUPERVISION_TERMINATION_PRIOR_TO_START_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            IN_CUSTODY_SPS_HAVE_ASSOCIATED_IP_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_MI_FLAG_NEW_OFFENSE_CODES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_MI_SCC_REVIEW_START_DATE_INCORRECT_DENIALS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
        ),
        ExistenceDataValidationCheck(
            view_builder=SUPERVISION_TERMINATION_REASON_NO_DATE_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=OVERLAPPING_SUPERVISION_PERIODS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=ACTIVE_IN_POPULATION_AFTER_DEATH_DATE_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=SESSIONS_IN_INCARCERATION_OR_SUPERVISION_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=INVALID_ADMISSION_REASONS_FOR_COMMITMENTS_FROM_SUPERVISION_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=INVALID_ADMISSION_REASONS_FOR_TEMPORARY_CUSTODY_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=INVALID_ADMITTED_FROM_SUPERVISION_ADMISSION_REASON_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=INVALID_NULL_PFI_IN_METRICS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        # TODO(#3275): Delete this view once all specialized_purpose_for_incarceration
        #  metric fields have been re-named to purpose_for_incarceration
        ExistenceDataValidationCheck(
            view_builder=INVALID_NULL_SPFI_NORMALIZED_IPS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=INVALID_PFI_FOR_TEMPORARY_CUSTODY_ADMISSIONS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=INVALID_RELEASE_REASONS_FOR_TEMPORARY_CUSTODY_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=INVALID_ADMISSION_REASON_AND_PFI_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=MULTIPLE_SUPERVISION_INFO_FOR_COMMITMENT_ADMISSION_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=OVERLAPPING_SENTENCE_INFERRED_GROUP_SERVING_PERIODS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=SESSION_NEW_ADMISSIONS_WITH_NO_SENTENCE_DATE_IMPOSED_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=SESSION_LIBERTY_RELEASES_WITH_NO_SENTENCE_COMPLETION_DATE_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=SENTENCES_MISSING_DATE_IMPOSED_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=CASE_INSIGHTS_RATES_MISSING_CHARGES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            hard_num_allowed_rows=5,
        ),
        ExistenceDataValidationCheck(
            view_builder=CASE_INSIGHTS_RECORD_SENTENCING_CHARGE_RECORD_OFFENSE_MISMATCH_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=SENTENCING_CASE_RECORD_DUPLICATE_CASE_IDS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=SENTENCING_CLIENT_RECORD_DUPLICATE_CLIENT_IDS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=SENTENCING_OFFENSE_RECORD_DUPLICATE_CASE_OFFENSE_IDS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=SENTENCING_STAFF_RECORD_DUPLICATE_STAFF_IDS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_MO_SENTENCING_CASE_NO_LINKED_OFFENSES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_MO_SENTENCING_SENTENCE_COHORT_DATA_ISSUES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_MO_SENTENCING_TIME_SERVED_ALL_DATA_ISSUES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_MO_SENTENCING_TIME_SERVED_PREPROCESSED_DATA_ISSUES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_MO_STAFF_ROSTER_UNMATCHED_LOCATION_ACRONYMS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_ND_RECIDIVIZ_REFERENCE_OFFENSE_CATEGORY_MAPPING_INCOMPLETE_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=LOCATION_IDS_TO_NAMES_UNIQUE_IDS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=SUPERVISION_DISTRICT_REFERENCE_ISSUES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=OPPORTUNITIES_WITHOUT_SURFACEABLE_PEOPLE_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=SNOOZE_ARCHIVE_OPPORTUNITY_TYPES_WITHOUT_CONFIG_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=ELIGIBLE_PERSONS_MISSING_FROM_PERSON_RECORD_VIEW_BUILDER,
            validation_category=ValidationCategory.CONSISTENCY,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AZ_RESIDENT_METADATA_COLUMNS_NEVER_POPULATED_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        SamenessDataValidationCheck(
            view_builder=US_AZ_RESIDENT_METADATA_TPR_MISSING_DYNAMIC_CRITERIA_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=[
                EXPECTED_NO_DYNAMIC_BLOCKER_COLUMN_NAME,
                ACTUAL_NO_DYNAMIC_BLOCKER_COLUMN_NAME,
            ],
            partition_columns=["region_code"],
            hard_max_allowed_error=0.006,
            soft_max_allowed_error=0.006,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_IX_OVERDUE_F2F_CONTACT_MISSING_FROM_SUPERVISION_TASKS_VIEW_BUILDER,
            validation_category=ValidationCategory.CONSISTENCY,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_IX_RECEPTION_RESIDENTS_NOT_ELIGIBLE_FOR_ANY_FACILITY_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=NORMALIZED_STATE_CHARGE_MISSING_DESCRIPTIONS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=NORMALIZED_STATE_CHARGE_MISSING_UNIFORM_OFFENSE_LABELS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=SESSIONS_MISSING_CLOSEST_SENTENCE_IMPOSED_GROUP_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=EXPERIMENT_ASSIGNMENTS_UNIT_OF_ANALYSIS_VALIDATION_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_TX_CONTACT_STANDARDS_CONDITION_COLUMNS_VALIDATION_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_TX_CONTACT_STANDARDS_BUCKET_CONCURRENCY_VALIDATION_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_TX_CONTACT_STANDARDS_COLUMN_VALUES_VALIDATION_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_TX_RISK_ASSESSMENT_REFERENCE_CADENCE_CONFIG_VALIDATION_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_TX_RISK_ASSESSMENT_REFERENCE_DUPLICATE_KEYS_VALIDATION_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_IX_CORE_PROGRAMS_BY_FACILITY_UNKNOWN_FACILITIES_VALIDATION_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_TX_RISK_ASSESSMENT_EVENT_TYPES_VALIDATION_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=PA_BADGE_NUMBER_CHANGES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=SESSION_LOCATION_NAMES_NO_DUPLICATES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=COMPLETION_EVENT_TYPE_MISMATCH_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=INSIGHTS_PRIMARY_USERS_NOT_IN_STATE_STAFF_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
        ),
        ExistenceDataValidationCheck(
            view_builder=WORKFLOWS_PRIMARY_USERS_NOT_IN_STATE_STAFF_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
        ),
        ExistenceDataValidationCheck(
            view_builder=US_ME_INVALID_SNOOZE_NOTES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=STALE_RAW_DATA_BASED_ON_SENTINEL_DATES_VIEW_BUILDER,
            validation_category=ValidationCategory.CONSISTENCY,
        ),
        ExistenceDataValidationCheck(
            view_builder=INTERCOM_EMAIL_SENT_TO_UNPROVISIONED_USER_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
        ),
        ExistenceDataValidationCheck(
            view_builder=OFFICER_MONTHLY_USAGE_REPORT_ACTIONS_WITHOUT_LOGINS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
        ),
        ExistenceDataValidationCheck(
            view_builder=OFFICER_MONTHLY_USAGE_REPORT_DUPLICATE_ROWS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
        ),
        SamenessDataValidationCheck(
            view_builder=WEEKLY_DIGEST_EMAIL_SENT_PERCENT_CHANGE_EXCEEDED_VIEW_BUILDER,
            comparison_columns=[
                "this_week_emails_sent",
                "last_week_emails_sent",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
            soft_max_allowed_error=0.2,
            hard_max_allowed_error=0.5,
        ),
        ExistenceDataValidationCheck(
            view_builder=PRODUCT_ROSTER_UPCOMING_BLOCKS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
        ),
        ExistenceDataValidationCheck(
            view_builder=PRODUCT_ROSTER_BLOCKED_30_DAYS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
        ),
        ExistenceDataValidationCheck(
            view_builder=PRODUCT_ROSTER_ARCHIVE_MISSING_PRIORITIZED_ROLE_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
        ),
        ExistenceDataValidationCheck(
            view_builder=ANALYST_DATA_OVERLAPPING_SPANS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=ANALYST_DATA_ZERO_DAY_SPANS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=ANALYST_DATA_NULL_START_DATE_SPANS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=ANALYST_DATA_START_AFTER_END_DATE_SPANS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=ANALYST_DATA_MAGIC_END_DATE_SPANS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_MA_RESIDENT_EGT_DISCREPANCY_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_MA_RESIDENT_MONTHLY_CREDIT_ACTIVITY_DISCREPANCY_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        SamenessDataValidationCheck(
            view_builder=US_MA_EGT_EARNING_GROUP_PROPORTIONS_STABLE_COUNTS_VIEW_BUILDER,
            comparison_columns=[
                "previous_group_proportion",
                "group_proportion",
            ],
            sameness_check_type=SamenessDataValidationCheckType.PER_ROW,
            soft_max_allowed_error=0.05,
            hard_max_allowed_error=0.10,
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_PA_NO_NULL_SPAN_EXTERNAL_ID_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_PA_NO_NEEDS_CATEGORY_RELEASE_STATUS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            hard_num_allowed_rows=45,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_PA_NO_UNKNOWN_RELEASE_STATUS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            hard_num_allowed_rows=100,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_PA_DIFFERENT_INMATE_ID_AND_INMATE_ID_OLD_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            hard_num_allowed_rows=300,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_PA_IS_SCI_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_TN_CLASSIFICATION_2026_POLICY_FORM_EDIT_OR_DOWNLOAD_NOT_IN_FRONTEND_SCORES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            # Uses segment-event data, which isn't necessarily copied over to staging,
            # so no need to run this validation in staging (won't be meaningful there).
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
            hard_num_allowed_rows=0,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_TN_CLASSIFICATION_2026_POLICY_WITHOUT_RECENT_FORM_DOWNLOAD_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            # Uses segment-event data, which isn't necessarily copied over to staging,
            # so no need to run this validation in staging (won't be meaningful there).
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
            hard_num_allowed_rows=0,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_TN_LOOPBACK_MISSING_CLASSIFICATIONS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            hard_num_allowed_rows=0,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_TN_LOOPBACK_WONKY_TOMIS_DATA_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            hard_num_allowed_rows=0,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_TN_LOOPBACK_WRONG_LAST_CLASSIFICATION_DATE_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            hard_num_allowed_rows=0,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_TN_LOOPBACK_WONKY_RECIDIVIZ_DATA_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
            hard_num_allowed_rows=0,
        ),
        ExistenceDataValidationCheck(
            view_builder=PUBLIC_PATHWAYS_MISMATCH_WITH_RAW_DATA_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        SamenessDataValidationCheck(
            view_builder=REVOCATION_MATRIX_CASELOAD_ADMISSION_HISTORY_VIEW_BUILDER,
            comparison_columns=[
                "total_revocation_admissions",
                "total_caseload_admissions",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=REVOCATION_MATRIX_COMPARISON_REVOCATION_CELL_VS_CASELOAD_VIEW_BUILDER,
            comparison_columns=["cell_sum", "caseload_sum", "caseload_num_rows"],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=REVOCATION_MATRIX_COMPARISON_BY_MONTH_VIEW_BUILDER,
            comparison_columns=["reference_sum", "month_sum"],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=REVOCATION_MATRIX_COMPARISON_SUPERVISION_POPULATION_VIEW_BUILDER,
            comparison_columns=[
                "district_sum",
                "risk_level_sum",
                "gender_sum",
                "race_sum",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=REVOCATION_MATRIX_COMPARISON_REVOCATIONS_BY_OFFICER_VIEW_BUILDER,
            comparison_columns=["officer_sum", "caseload_sum"],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=REVOCATION_MATRIX_DISTRIBUTION_BY_RACE_COMPARISON_VIEW_BUILDER,
            validation_name_suffix="revocation",
            comparison_columns=["revocation_count_all", "revocation_count_sum"],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=REVOCATION_MATRIX_DISTRIBUTION_BY_RACE_COMPARISON_VIEW_BUILDER,
            validation_name_suffix="supervision",
            comparison_columns=[
                "supervision_count_all",
                "supervision_population_count_sum",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=REVOCATION_MATRIX_DISTRIBUTION_BY_RACE_COMPARISON_VIEW_BUILDER,
            validation_name_suffix="recommendation",
            comparison_columns=[
                "recommended_for_revocation_count_all",
                "recommended_for_revocation_count_sum",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=REVOCATION_MATRIX_DISTRIBUTION_BY_GENDER_COMPARISON_VIEW_BUILDER,
            validation_name_suffix="revocation",
            comparison_columns=["revocation_count_all", "revocation_count_sum"],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=REVOCATION_MATRIX_DISTRIBUTION_BY_GENDER_COMPARISON_VIEW_BUILDER,
            validation_name_suffix="supervision",
            comparison_columns=[
                "supervision_count_all",
                "supervision_population_count_sum",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=REVOCATION_MATRIX_DISTRIBUTION_BY_GENDER_COMPARISON_VIEW_BUILDER,
            validation_name_suffix="recommendation",
            comparison_columns=[
                "recommended_for_revocation_count_all",
                "recommended_for_revocation_count_sum",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=INCARCERATION_POPULATION_BY_DEMOGRAPHIC_INTERNAL_COMPARISON_VIEW_BUILDER,
            comparison_columns=[
                "population_by_admission_reason_total_population",
                "population_by_facility_by_demographics_total_population",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=INCARCERATION_POPULATION_BY_ADMISSION_REASON_INTERNAL_CONSISTENCY_VIEW_BUILDER,
            comparison_columns=[
                "metric_total",
                "age_bucket_breakdown_sum",
                "race_or_ethnicity_breakdown_sum",
                "gender_breakdown_sum",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=INCARCERATION_POPULATION_BY_FACILITY_BY_DEMOGRAPHICS_INTERNAL_CONSISTENCY_VIEW_BUILDER,
            comparison_columns=[
                "metric_total",
                "age_bucket_breakdown_sum",
                "race_or_ethnicity_breakdown_sum",
                "gender_breakdown_sum",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=INCARCERATION_POPULATION_BY_PRIORITIZED_RACE_AND_ETHNICITY_BY_PERIOD_INTERNAL_CONSISTENCY_VIEW_BUILDER,
            comparison_columns=["metric_total", "race_or_ethnicity_breakdown_sum"],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=SUPERVISION_POPULATION_BY_PRIORITIZED_RACE_AND_ETHNICITY_BY_PERIOD_INTERNAL_CONSISTENCY_VIEW_BUILDER,
            comparison_columns=["metric_total", "race_or_ethnicity_breakdown_sum"],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=INCARCERATION_LENGTHS_BY_DEMOGRAPHICS_INTERNAL_CONSISTENCY_VIEW_BUILDER,
            comparison_columns=[
                "metric_total",
                "age_bucket_breakdown_sum",
                "race_or_ethnicity_breakdown_sum",
                "gender_breakdown_sum",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=INCARCERATION_RELEASES_BY_TYPE_BY_PERIOD_INTERNAL_CONSISTENCY_VIEW_BUILDER,
            comparison_columns=[
                "metric_total",
                "age_bucket_breakdown_sum",
                "race_or_ethnicity_breakdown_sum",
                "gender_breakdown_sum",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=SUPERVISION_REVOCATIONS_BY_PERIOD_BY_TYPE_BY_DEMOGRAPHICS_INTERNAL_CONSISTENCY_VIEW_BUILDER,
            comparison_columns=[
                "metric_total",
                "age_bucket_breakdown_sum",
                "race_or_ethnicity_breakdown_sum",
                "gender_breakdown_sum",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=SENTENCE_TYPE_BY_DISTRICT_BY_DEMOGRAPHICS_INTERNAL_CONSISTENCY_VIEW_BUILDER,
            comparison_columns=[
                "metric_total",
                "age_bucket_breakdown_sum",
                "race_or_ethnicity_breakdown_sum",
                "gender_breakdown_sum",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=SUPERVISION_POPULATION_BY_DISTRICT_BY_DEMOGRAPHICS_INTERNAL_CONSISTENCY_VIEW_BUILDER,
            comparison_columns=[
                "metric_total",
                "age_bucket_breakdown_sum",
                "race_or_ethnicity_breakdown_sum",
                "gender_breakdown_sum",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=ACTIVE_PROGRAM_PARTICIPATION_BY_REGION_INTERNAL_CONSISTENCY_VIEW_BUILDER,
            comparison_columns=["metric_total", "race_or_ethnicity_breakdown_sum"],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=CLIENT_RECORD_ARCHIVE_DUPLICATE_PERSON_IDS_VIEW_BUILDER,
            comparison_columns=[
                "unique_person_ids",
                "client_records",
            ],
            soft_max_allowed_error=0.0,
            hard_max_allowed_error=0.0,
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=CLIENT_RECORD_DUPLICATE_PERSON_EXTERNAL_IDS_VIEW_BUILDER,
            comparison_columns=[
                "unique_person_external_ids",
                "client_records",
            ],
            soft_max_allowed_error=0.0,
            hard_max_allowed_error=0.0,
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        ExistenceDataValidationCheck(
            view_builder=PSEUDONYMIZED_ID_TO_PERSON_ID_MISSING_IDS_VIEW_BUILDER,
            validation_category=ValidationCategory.CONSISTENCY,
        ),
        ExistenceDataValidationCheck(
            view_builder=PSEUDONYMIZED_ID_TO_PERSON_ID_VALID_PRIMARY_KEY_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        # External comparison validations
        SamenessDataValidationCheck(
            view_builder=INCARCERATION_ADMISSION_PERSON_LEVEL_EXTERNAL_COMPARISON_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=[
                "external_data_person_id",
                "internal_data_person_id",
            ],
            partition_columns=["region_code", "admission_date"],
            hard_max_allowed_error=0.02,
            validation_category=ValidationCategory.EXTERNAL_INDIVIDUAL,
        ),
        SamenessDataValidationCheck(
            view_builder=INCARCERATION_POPULATION_BY_FACILITY_EXTERNAL_COMPARISON_VIEW_BUILDER,
            comparison_columns=[
                "external_population_count",
                "internal_population_count",
            ],
            hard_max_allowed_error=0.02,
            validation_category=ValidationCategory.EXTERNAL_AGGREGATE,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=SUPERVISION_POPULATION_BY_TYPE_EXTERNAL_COMPARISON_VIEW_BUILDER,
            comparison_columns=[
                "external_population_count",
                "internal_population_count",
            ],
            hard_max_allowed_error=0.02,
            validation_category=ValidationCategory.EXTERNAL_AGGREGATE,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=INCARCERATION_POPULATION_PERSON_LEVEL_EXTERNAL_COMPARISON_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=[
                "external_data_person_id",
                "internal_data_person_id",
            ],
            partition_columns=["region_code", "date_of_stay"],
            hard_max_allowed_error=0.02,
            validation_category=ValidationCategory.EXTERNAL_INDIVIDUAL,
        ),
        SamenessDataValidationCheck(
            view_builder=INCARCERATION_POPULATION_PERSON_LEVEL_EXTERNAL_COMPARISON_MATCHING_PEOPLE_WITH_FACILITY_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=["external_facility", "internal_facility"],
            partition_columns=["region_code", "date_of_stay"],
            hard_max_allowed_error=0.02,
            validation_category=ValidationCategory.EXTERNAL_INDIVIDUAL,
        ),
        SamenessDataValidationCheck(
            view_builder=INCARCERATION_POPULATION_PERSON_LEVEL_EXTERNAL_COMPARISON_MATCHING_PEOPLE_WITH_CUSTODY_LEVEL_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=["external_custody_level", "internal_custody_level"],
            partition_columns=["region_code", "date_of_stay"],
            hard_max_allowed_error=0.02,
            validation_category=ValidationCategory.EXTERNAL_INDIVIDUAL,
        ),
        SamenessDataValidationCheck(
            view_builder=INCARCERATION_RELEASE_PERSON_LEVEL_EXTERNAL_COMPARISON_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=[
                "external_data_person_id",
                "internal_data_person_id",
            ],
            partition_columns=["region_code", "release_date"],
            hard_max_allowed_error=0.02,
            validation_category=ValidationCategory.EXTERNAL_INDIVIDUAL,
        ),
        SamenessDataValidationCheck(
            view_builder=SUPERVISION_POPULATION_PERSON_LEVEL_EXTERNAL_COMPARISON_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=[
                "external_person_id",
                "internal_person_id",
            ],
            partition_columns=["region_code", "date_of_supervision"],
            hard_max_allowed_error=0.2,
            validation_category=ValidationCategory.EXTERNAL_INDIVIDUAL,
        ),
        SamenessDataValidationCheck(
            view_builder=SUPERVISION_POPULATION_PERSON_LEVEL_EXTERNAL_COMPARISON_MATCHING_PEOPLE_WITH_DISTRICT_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=["external_district", "internal_district"],
            partition_columns=["region_code", "date_of_supervision"],
            hard_max_allowed_error=0.01,
            soft_max_allowed_error=0.01,
            validation_category=ValidationCategory.EXTERNAL_INDIVIDUAL,
        ),
        SamenessDataValidationCheck(
            view_builder=SUPERVISION_POPULATION_PERSON_LEVEL_EXTERNAL_COMPARISON_MATCHING_PEOPLE_WITH_LEVEL_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=[
                "external_supervision_level",
                "internal_supervision_level",
            ],
            partition_columns=["region_code", "date_of_supervision"],
            hard_max_allowed_error=0.02,
            validation_category=ValidationCategory.EXTERNAL_INDIVIDUAL,
        ),
        SamenessDataValidationCheck(
            view_builder=SUPERVISION_POPULATION_PERSON_LEVEL_EXTERNAL_COMPARISON_MATCHING_PEOPLE_WITH_OFFICER_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=[
                "external_supervising_officer",
                "internal_supervising_officer",
            ],
            partition_columns=["region_code", "date_of_supervision"],
            hard_max_allowed_error=0.02,
            validation_category=ValidationCategory.EXTERNAL_INDIVIDUAL,
        ),
        SamenessDataValidationCheck(
            view_builder=RECIDIVISM_RELEASE_COHORT_PERSON_LEVEL_EXTERNAL_COMPARISON_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=[
                "external_person_id",
                "internal_person_id",
            ],
            partition_columns=["region_code", "release_cohort", "follow_up_period"],
            hard_max_allowed_error=0.02,
            validation_category=ValidationCategory.EXTERNAL_INDIVIDUAL,
        ),
        SamenessDataValidationCheck(
            view_builder=RECIDIVISM_PERSON_LEVEL_EXTERNAL_COMPARISON_MATCHING_PEOPLE_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=["external_recidivated", "internal_recidivated"],
            hard_max_allowed_error=0.02,
            validation_category=ValidationCategory.EXTERNAL_INDIVIDUAL,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=SUPERVISION_START_PERSON_LEVEL_EXTERNAL_COMPARISON_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=[
                "external_person_id",
                "internal_person_id",
            ],
            partition_columns=["region_code", "start_date"],
            hard_max_allowed_error=0.02,
            validation_category=ValidationCategory.EXTERNAL_INDIVIDUAL,
        ),
        SamenessDataValidationCheck(
            view_builder=SUPERVISION_TERMINATION_PERSON_LEVEL_EXTERNAL_COMPARISON_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=[
                "external_person_id",
                "internal_person_id",
            ],
            partition_columns=["region_code", "termination_date"],
            hard_max_allowed_error=0.02,
            validation_category=ValidationCategory.EXTERNAL_INDIVIDUAL,
        ),
        SamenessDataValidationCheck(
            view_builder=CLIENT_AND_RESIDENT_RECORD_PERCENT_CHANGE_IN_ELIGIBILITY_EXCEEDED_VIEW_BUILDER,
            comparison_columns=[
                "prev_eligibility_count",
                "current_eligibility_count",
            ],
            soft_max_allowed_error=0.10,
            hard_max_allowed_error=0.30,
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=JII_TO_TEXT_PERCENT_CHANGE_EXCEEDED_VIEW_BUILDER,
            comparison_columns=[
                "prev_jii_count",
                "current_jii_count",
            ],
            soft_max_allowed_error=0.10,
            hard_max_allowed_error=0.30,
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        ExistenceDataValidationCheck(
            view_builder=JII_TEXTING_MULTIPLE_WELCOME_MESSAGES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=JII_TEXTING_TEXTS_MISSING_SCHEDULED_CONTACT_VIEW_BUILDER,
            validation_category=ValidationCategory.CONSISTENCY,
        ),
        ExistenceDataValidationCheck(
            view_builder=JII_TEXTING_NO_RECENT_TEXTS_VIEW_BUILDER,
            validation_category=ValidationCategory.FRESHNESS,
            # Staging's texting export only holds old US_IX test texts.
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_GED_COMPLETIONS_NO_DUPLICATE_PERSONS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_GED_COMPLETIONS_NO_FUTURE_COMPLETION_DATES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_GED_COMPLETIONS_FLAG_DATE_CONSISTENCY_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_GED_COMPLETIONS_NO_NULL_COMPLETION_DATE_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_GED_WRITEBACK_NO_FAILED_ACTIONS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_GED_WRITEBACK_NO_DOUBLE_WRITES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_GED_WRITEBACK_ACTION_REASON_CONSISTENCY_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_GED_WRITEBACK_EXPECTED_VS_ACTUAL_ACTION_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_RECORDS_PREPROCESSED_NO_FUTURE_PASSED_DATES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_RECORDS_PREPROCESSED_NO_MULTIPLE_PERSON_IDS_PER_ADCNUMBER_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_RECORDS_PREPROCESSED_NO_NULL_RECEIVED_AT_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_RECORDS_PREPROCESSED_NO_UNMATCHED_AR_DOC_COMPLETIONS_VIEW_BUILDER,
            validation_category=ValidationCategory.CONSISTENCY,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_RECORDS_PREPROCESSED_STALE_RECEIPTS_VIEW_BUILDER,
            validation_category=ValidationCategory.CONSISTENCY,
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_RESIDENT_DATA_EDOVO_STALE_HOURS_VIEW_BUILDER,
            validation_category=ValidationCategory.CONSISTENCY,
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_RECORDS_PREPROCESSED_LATE_RECEIPTS_VIEW_BUILDER,
            validation_category=ValidationCategory.CONSISTENCY,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_PROPOSED_CREDIT_NO_DUPLICATE_PERSON_MONTHS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_PROPOSED_CREDIT_ONLY_PAA_RESIDENTS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_MONTHLY_ACCOUNTING_NO_DUPLICATE_PERSON_MONTHS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_MONTHLY_ACCOUNTING_HOURS_BALANCE_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_MONTHLY_ACCOUNTING_HOURS_MATCH_PROPOSED_CREDIT_VIEW_BUILDER,
            validation_category=ValidationCategory.CONSISTENCY,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_WRITEBACK_NO_DOUBLE_WRITES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_WRITEBACK_NO_UNRESOLVED_WRITES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_WRITEBACK_NO_UNATTEMPTED_MONTHS_VIEW_BUILDER,
            validation_category=ValidationCategory.CONSISTENCY,
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_WRITEBACK_STALE_RUNS_VIEW_BUILDER,
            validation_category=ValidationCategory.CONSISTENCY,
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_EDOVO_WRITEBACK_REFERRALS_WITHOUT_CREDIT_VIEW_BUILDER,
            validation_category=ValidationCategory.CONSISTENCY,
            projects_to_deploy={GCP_PROJECT_PRODUCTION},
        ),
        ExistenceDataValidationCheck(
            view_builder=US_AR_RESIDENT_DATA_NO_DUPLICATE_PERSONS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_CERTIFICATE_AWARDS_TO_SENTENCE_CREDITS_NO_DOUBLE_CLAIMED_CREDIT_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_CERTIFICATE_AWARDS_TO_SENTENCE_CREDITS_HIGH_UNEXPLAINED_NO_MATCH_RATE_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_CERTIFICATE_AWARDS_TO_SENTENCE_CREDITS_NO_DUPLICATE_CERTIFICATE_AWARDS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_CERTIFICATE_AWARDS_TO_SENTENCE_CREDITS_VOIDED_OR_INELIGIBLE_HAS_NONZERO_RECOMMENDED_CREDIT_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_CERTIFICATE_AWARDS_TO_SENTENCE_CREDITS_NO_MATCH_HAS_NONZERO_RECOMMENDED_CREDIT_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_CERTIFICATE_AWARDS_TO_SENTENCE_CREDITS_RECOMMENDED_CREDIT_DIVERGES_FROM_SOURCE_AMOUNT_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_CERTIFICATE_AWARDS_TO_SENTENCE_CREDITS_RECOMMENDED_CREDIT_IS_NEGATIVE_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_EDOVO_PROPOSED_CREDIT_NO_DUPLICATE_PERSONS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_EDOVO_RECORDS_PREPROCESSED_NO_FUTURE_PASSED_DATES_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_EDOVO_RECORDS_PREPROCESSED_NO_MULTIPLE_PERSON_IDS_PER_ADCNUMBER_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_EDOVO_RECORDS_PREPROCESSED_NO_MULTIPLE_RAW_IDS_PER_ADCNUMBER_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_EDOVO_RECORDS_PREPROCESSED_NO_NULL_PASSED_DATE_WHEN_HAS_PASSED_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_EDOVO_RECORDS_PREPROCESSED_NO_UNMATCHED_CDOC_COMPLETIONS_VIEW_BUILDER,
            validation_category=ValidationCategory.CONSISTENCY,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_POLICY_PROGRAM_CATALOG_UNMAPPED_CATEGORY_GROUP_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_WORK_ENGAGEMENT_NO_DUPLICATE_PERSON_SESSION_MONTHS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_WORK_ENGAGEMENT_MULTIPLE_SESSIONS_CREDITED_SAME_MONTH_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=US_CO_WORK_PROPOSED_CREDIT_NO_DUPLICATE_OFFENDER_IDS_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        SamenessDataValidationCheck(
            view_builder=PRIMARY_KEYS_UNIQUE_ACROSS_ALL_STATES_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_ROW,
            comparison_columns=[
                "total_count",
                "distinct_id_count",
            ],
            validation_category=ValidationCategory.INVARIANT,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=PERSON_CASELOAD_LOCATION_SESSIONS_VIEW_BUILDER,
            validation_name_suffix="caseload",
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=[
                "caseload_id",
                "person_record_caseload_id",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=PERSON_CASELOAD_LOCATION_SESSIONS_VIEW_BUILDER,
            validation_name_suffix="location",
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=[
                "location_detail_id",
                "location",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
        ),
        SamenessDataValidationCheck(
            view_builder=MISMATCHED_SUPERVISION_STAFF_ATTRIBUTE_SESSIONS_LOCATION_VIEW_BUILDER,
            validation_name_suffix="district",
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=[
                "supervision_district_id",
                "supervision_district_id_inferred",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
            soft_max_allowed_error=0.3,
            hard_max_allowed_error=0.5,
        ),
        SamenessDataValidationCheck(
            view_builder=MISMATCHED_SUPERVISION_STAFF_ATTRIBUTE_SESSIONS_LOCATION_VIEW_BUILDER,
            validation_name_suffix="office",
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=[
                "supervision_office_id",
                "supervision_office_id_inferred",
            ],
            validation_category=ValidationCategory.CONSISTENCY,
            region_configs=region_configs,
            soft_max_allowed_error=0.3,
            hard_max_allowed_error=0.5,
        ),
        ExistenceDataValidationCheck(
            view_builder=SENTENCE_INFERRED_GROUP_PROJECTED_DATES_VALIDATION_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        SamenessDataValidationCheck(
            view_builder=OPEN_SESSIONS_WITHOUT_ACTIVE_SENTENCES_VIEW_BUILDER,
            sameness_check_type=SamenessDataValidationCheckType.PER_VIEW,
            comparison_columns=[
                "has_open_session",
                "has_active_sentence",
            ],
            validation_category=ValidationCategory.INVARIANT,
            region_configs=region_configs,
        ),
        ExistenceDataValidationCheck(
            view_builder=MISSING_CLIENT_RECORD_ROWS_NULL_FULL_NAME_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=MISSING_CLIENT_RECORD_ROWS_NULL_OFFICER_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=MISSING_CLIENT_RECORD_ROWS_UNKNOWN_REASON_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
        ExistenceDataValidationCheck(
            view_builder=SEGMENT_EVENTS_UNKNOWN_PRODUCT_TYPE_VIEW_BUILDER,
            validation_category=ValidationCategory.INVARIANT,
        ),
    ]

    return all_data_validations


def get_all_deployed_validations() -> List[DataValidationCheck]:
    """Returns the full list of configured validations to perform for the current
    project_id.
    """
    return [
        validation
        for validation in get_all_validations()
        if validation.should_deploy_in_project(metadata.project_id())
    ]


def get_all_deployed_validations_by_name() -> Dict[str, DataValidationCheck]:
    return {v.validation_name: v for v in get_all_deployed_validations()}
