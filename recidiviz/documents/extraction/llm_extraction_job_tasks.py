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
"""Shared LLM extraction job-lifecycle tasks."""

import logging
from collections.abc import Callable
from contextlib import AbstractContextManager

from recidiviz.big_query.big_query_client import BigQueryClient
from recidiviz.common.constants.operations.llm_extraction_job import (
    LLMDocumentExtractionErrorType,
    LLMExtractionJobDocumentResultType,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.documents.extraction.llm_extraction_eligible_document_query_builder import (
    LLMExtractionEligibleDocumentQueryBuilder,
)
from recidiviz.documents.extraction.llm_extraction_job_manager import (
    LLMExtractionEligibleDocumentRecord,
    LLMExtractionJobManager,
)
from recidiviz.documents.extraction.llm_extractor_metadata_manager import (
    LLMExtractorMetadataManager,
)
from recidiviz.documents.extraction.models.llm_extractor_config import (
    LLMExtractorConfig,
)
from recidiviz.persistence.database.session import Session

# Fraction of a job's LLM-processed documents that must have failed before the job
# is surfaced for attention. The threshold is quite high since a large percentage
# of our documents fail validation. TODO(OBT-56097): lower the threshold once the
# baseline validation failure rate drops.
HIGH_FAILURE_FRACTION_THRESHOLD = 0.4

# Minimum LLM-processed-document count before the high-failure-fraction check fires,
# so a tiny run does not alert on noise.
HIGH_FAILURE_FRACTION_MIN_PROCESSED = 20


def sync_extractor_metadata(config: LLMExtractorConfig, session: Session) -> str:
    active_version = (
        LLMExtractorMetadataManager().set_active_extractor_version_with_session(
            config=config, session=session
        )
    )
    return active_version.extractor_version_id


def identify_job_documents(
    *,
    config: LLMExtractorConfig,
    extractor_version_id: str,
    job_manager: LLMExtractionJobManager,
    bq_client: BigQueryClient,
    session_cm: Callable[[], AbstractContextManager[Session]],
    source_sandbox_prefix: str | None = None,
) -> str | None:
    """Returns the id of the job holding this extractor's documents to process, or
    None when there's no work.
    """
    logging.info("Querying eligible documents from BQ")
    query_builder = LLMExtractionEligibleDocumentQueryBuilder(
        document_filter=config.document_filter,
        input_document_collection=config.input_document_collection,
        source_sandbox_prefix=source_sandbox_prefix,
    )
    query_job = bq_client.run_query_async(
        query_str=query_builder.build_query(project_id=bq_client.project_id),
        use_query_cache=False,
    )
    eligible_documents = [
        LLMExtractionEligibleDocumentRecord.from_row(row) for row in query_job.result()
    ]

    logging.info("Generating job with %d eligible documents", len(eligible_documents))
    with session_cm() as session:
        job = job_manager.generate_job_with_session(
            session,
            state_code=config.state_code,
            extractor_version_id=extractor_version_id,
            document_filter_id=config.document_filter_id,
            eligible_documents=eligible_documents,
        )

    return job.job_id if job is not None else None


def raise_on_attention_required_extraction_failures(
    *,
    state_code: StateCode,
    job_id: str,
    job_manager: LLMExtractionJobManager,
    session: Session,
) -> None:
    """Raises if |job_id| produced an attention-required failure. Checks the
    whole-run failure fraction first — when most of the run failed, that is the
    headline and the per-document errors are beside the point — and only if that
    is within tolerance falls through to surface any unknown per-document errors.
    """
    # --- High whole-run failure fraction ---
    counts_by_result_type = (
        job_manager.get_llm_processed_counts_by_result_type_with_session(
            session, state_code=state_code, job_id=job_id
        )
    )
    failed_count = sum(
        count
        for result_type, count in counts_by_result_type.items()
        if not LLMExtractionJobDocumentResultType.is_success_result_type(result_type)
    )
    llm_processed_count = sum(counts_by_result_type.values())
    failure_fraction = (
        failed_count / llm_processed_count if llm_processed_count else 0.0
    )
    if (
        llm_processed_count >= HIGH_FAILURE_FRACTION_MIN_PROCESSED
        and failure_fraction >= HIGH_FAILURE_FRACTION_THRESHOLD
    ):
        breakdown = ", ".join(
            f"{result_type.value}: [{count}]"
            for result_type, count in sorted(
                counts_by_result_type.items(), key=lambda kv: kv[0].value
            )
        )
        raise ValueError(
            f"Job [{job_id}] for state [{state_code.value}] requires attention. "
            f"[{failed_count}] of [{llm_processed_count}] LLM-processed documents "
            f"failed ([{failure_fraction:.0%}] >= "
            f"[{HIGH_FAILURE_FRACTION_THRESHOLD:.0%}]): {breakdown}. "
            "See run_extraction task logs for details."
        )

    terminal_failures = job_manager.get_terminal_failures_with_session(
        session, state_code=state_code, job_id=job_id
    )
    # We only raise on unknown errors. Every other error type is too noisy to
    # raise on individual documents.
    failures = [
        failure
        for failure in terminal_failures
        if failure.error_type
        is LLMDocumentExtractionErrorType.LLM_REQUEST_UNKNOWN_ERROR
    ]
    if not failures:
        return
    failure_details = "\n".join(failure.display_error_message for failure in failures)
    raise ValueError(
        f"[{len(failures)}] documents failed with LLM_REQUEST_UNKNOWN_ERROR. "
        f"Classify these errors by adding a clause to _error_type_for_exception in "
        f"vertex_ai_sync_llm_client.py mapping it to a dedicated LLMRequestErrorType "
        f"(and a LLMDocumentExtractionErrorType in error_type_for_request_error) so "
        f"future occurrences no longer land here. If the documents should be "
        f"re-extracted reset them for re-selection with:\n\t`python -m "
        f"recidiviz.tools.documents.reset_extraction_job_documents --project-id "
        f"<project> --state-code {state_code.value} --job-id {job_id} --error-types "
        f"LLM_REQUEST_UNKNOWN_ERROR --dry-run True`.\n\nFailures:\n{failure_details}."
    )
