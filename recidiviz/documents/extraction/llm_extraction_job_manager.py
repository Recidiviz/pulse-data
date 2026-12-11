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
"""Postgres I/O layer over the LLM extraction job-processing lifecycle tables.

`LLMExtractionJobManager` is the single owner of reads and writes against the
eligible-document tables and the job + job-document tables, so the selection
logic and result processing never issue raw SQL. It never hands a session-bound
ORM row across its boundary: reads return validated attrs value objects (the
operations `entities` types) and writes take primitives plus small attrs
objects.
"""

import datetime
import logging
import uuid
from contextlib import AbstractContextManager
from typing import Any

import attr
from google.cloud import bigquery
from more_itertools import chunked
from sqlalchemy import and_, func
from sqlalchemy.dialects.postgresql import insert

from recidiviz.common import attr_validators
from recidiviz.common.constants.operations.llm_extraction_job import (
    LLMDocumentExtractionErrorType,
    LLMExtractionJobDocumentResultType,
    LLMExtractionJobResultType,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.documents.extraction.llm_client.types import (
    LLMClientDocumentExtractionResult,
)
from recidiviz.documents.extraction.validation.llm_document_validation_result import (
    LLMDocumentValidationResult,
)
from recidiviz.documents.store.document_store_columns import (
    DOCUMENT_CONTENTS_ID_COLUMN_NAME,
    DOCUMENT_LENGTH_BYTES_COLUMN_NAME,
    DOCUMENT_UPDATE_DATETIME_COLUMN_NAME,
)
from recidiviz.persistence.database.schema.operations import schema
from recidiviz.persistence.database.schema_entity_converter.schema_entity_converter import (
    convert_schema_object_to_entity,
)
from recidiviz.persistence.database.schema_type import SchemaType
from recidiviz.persistence.database.session import Session
from recidiviz.persistence.database.sqlalchemy_database_key import SQLAlchemyDatabaseKey
from recidiviz.persistence.entity.operations.entities import (
    LLMExtractionJob,
    LLMExtractionJobDocument,
)

# Max rows per INSERT statement when recording eligible documents. A run can
# record ~100k documents and several extractors record at the same time, so this
# bounds the size of the SQL text each Postgres backend parses and executes at
# once.
ELIGIBLE_DOCUMENT_INSERT_CHUNK_SIZE = 5000

# The per-document result types that permanently remove a document from job
# selection for an extractor version — a document with any of these is "done"
# and is not re-selected.
TERMINAL_JOB_DOCUMENT_RESULT_TYPES = frozenset(
    result_type
    for result_type in LLMExtractionJobDocumentResultType
    if LLMExtractionJobDocumentResultType.is_terminal_result_type(result_type)
)

# The document-level result types that count as a failure when deriving a
# completed job's terminal result: any per-document result other than SUCCESS.
_FAILURE_JOB_DOCUMENT_RESULT_TYPES = frozenset(
    result_type
    for result_type in LLMExtractionJobDocumentResultType
    if not LLMExtractionJobDocumentResultType.is_success_result_type(result_type)
)

# The per-document result types that are both terminal (the document is "done")
# and a failure. A document reaches one of these with a non-null error_type only
# when an LLM request error caused it; validation-originated terminal failures
# carry no error_type.
_TERMINAL_FAILURE_JOB_DOCUMENT_RESULT_TYPES = frozenset(
    result_type
    for result_type in LLMExtractionJobDocumentResultType
    if LLMExtractionJobDocumentResultType.is_terminal_result_type(result_type)
    and not LLMExtractionJobDocumentResultType.is_success_result_type(result_type)
)


@attr.define(frozen=True, kw_only=True)
class LLMExtractionEligibleDocumentRecord:
    """One document from an extractor's eligible-document query"""

    document_contents_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Content-addressed (SHA256) identifier of the document."""

    document_length_bytes: int = attr.ib(validator=attr_validators.is_non_negative_int)
    """Length of the document text in bytes, used as a conservative input-token
    estimate; write-once because the id is a hash of the text."""

    document_update_datetime: datetime.datetime = attr.ib(
        validator=attr_validators.is_utc_timezone_aware_datetime
    )
    """The document's date; used to order oldest-first. Write-once for the same
    reason as `document_length_bytes`."""

    @classmethod
    def from_row(cls, row: bigquery.table.Row) -> "LLMExtractionEligibleDocumentRecord":
        """Returns the record for one eligible-document query result row."""
        return cls(
            document_contents_id=row[DOCUMENT_CONTENTS_ID_COLUMN_NAME],
            document_length_bytes=row[DOCUMENT_LENGTH_BYTES_COLUMN_NAME],
            document_update_datetime=row[DOCUMENT_UPDATE_DATETIME_COLUMN_NAME],
        )


@attr.define(frozen=True, kw_only=True)
class LLMJobDocumentExtractionResult:
    """The output side of an `llm_extraction_job_document` row: the full outcome
    of processing one document, produced by the result processor."""

    job_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The job this result belongs to."""

    document_contents_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The document this result is for."""

    result_datetime_utc: datetime.datetime = attr.ib(
        validator=attr_validators.is_utc_timezone_aware_datetime
    )
    """When this document's result was produced."""

    raw_result: LLMClientDocumentExtractionResult = attr.ib(
        validator=attr.validators.instance_of(LLMClientDocumentExtractionResult)
    )
    """The provider-agnostic result from the LLM client, source of the token
    counts persisted here (its content goes to BQ, not Postgres)."""

    result_type: LLMExtractionJobDocumentResultType = attr.ib(
        validator=attr.validators.in_(LLMExtractionJobDocumentResultType)
    )
    """The effective per-document classification — validation can downgrade a raw
    SUCCESS before it is stamped here."""

    is_relevant: bool | None = attr.ib(validator=attr_validators.is_opt_bool)
    """The model's relevance determination. None unless validation produced usable
    content: a raw call can return JSON that is incomplete or missing the
    is_relevant field, so relevance is only known once validated_output exists."""

    error_type: LLMDocumentExtractionErrorType | None = attr.ib(
        validator=attr_validators.is_opt(LLMDocumentExtractionErrorType)
    )
    """The per-document error category, or None on success."""

    error_message: str | None = attr.ib(validator=attr_validators.is_opt_str)
    """A human-readable description of the failure, or None on success."""

    validation_results: LLMDocumentValidationResult | None = attr.ib(
        validator=attr_validators.is_opt(LLMDocumentValidationResult)
    )
    """The validation outcome. Set whenever the raw call produced JSON to
    validate, None when the raw call failed."""

    @property
    def is_validated_result(self) -> bool:
        """Returns whether validation produced usable content for this document.
        A raw call can return JSON that is incomplete or malformed, which
        validation rejects (leaving no validated_output); only a populated
        validated_output means the result is usable."""
        return (
            self.validation_results is not None
            and self.validation_results.passed_validation
        )

    def __attrs_post_init__(self) -> None:
        raw_call_succeeded = self.raw_result.result_json is not None
        if (self.validation_results is not None) != raw_call_succeeded:
            raise ValueError(
                f"validation_results must be set iff the raw call produced JSON for "
                f"document [{self.document_contents_id}] in job [{self.job_id}]: got "
                f"validation_results=[{self.validation_results}], "
                f"raw_call_succeeded=[{raw_call_succeeded}]."
            )
        if (self.is_relevant is not None) != self.is_validated_result:
            raise ValueError(
                f"is_relevant must be set iff validation produced usable content for "
                f"document [{self.document_contents_id}] in job [{self.job_id}]: got "
                f"is_relevant=[{self.is_relevant}], "
                f"is_validated_result=[{self.is_validated_result}]."
            )
        if self.result_type is LLMExtractionJobDocumentResultType.SUCCESS and (
            self.error_type is not None or self.error_message is not None
        ):
            raise ValueError(
                f"A SUCCESS result must not carry an error for document "
                f"[{self.document_contents_id}] in job [{self.job_id}]: got "
                f"error_type=[{self.error_type}], error_message=[{self.error_message}]."
            )

    @classmethod
    def for_success(
        cls,
        *,
        job_id: str,
        raw_result: LLMClientDocumentExtractionResult,
        result_datetime_utc: datetime.datetime,
        validation_results: LLMDocumentValidationResult,
    ) -> "LLMJobDocumentExtractionResult":
        """Returns the result for a document that extracted and validated cleanly:
        a SUCCESS carrying the validated results and the model's relevance. Requires
        |validation_results| to hold usable validated output.
        """
        if not validation_results.passed_validation:
            raise ValueError(
                f"for_success requires validated output for document "
                f"[{raw_result.document_contents_id}] in job [{job_id}], but "
                f"validation produced none."
            )

        return cls(
            job_id=job_id,
            document_contents_id=raw_result.document_contents_id,
            result_datetime_utc=result_datetime_utc,
            raw_result=raw_result,
            result_type=LLMExtractionJobDocumentResultType.SUCCESS,
            is_relevant=validation_results.is_relevant,
            error_type=None,
            error_message=None,
            validation_results=validation_results,
        )

    @classmethod
    def for_failed_validation(
        cls,
        *,
        job_id: str,
        raw_result: LLMClientDocumentExtractionResult,
        result_datetime_utc: datetime.datetime,
        result_type: LLMExtractionJobDocumentResultType,
        validation_results: LLMDocumentValidationResult,
    ) -> "LLMJobDocumentExtractionResult":
        """Returns the result for a document whose raw JSON parsed but failed an
        extraction-error validation check: the caller supplies the downgraded
        |result_type| (a document-level failure), with no usable content and no
        persisted error category — validation errors have no
        LLMDocumentExtractionErrorType value yet, and the audit issues on
        |validation_results| carry the detail. Requires |validation_results| to
        have failed validation.
        """
        if validation_results.passed_validation:
            raise ValueError(
                f"for_failed_validation requires a failed validation result for "
                f"document [{raw_result.document_contents_id}] in job [{job_id}], "
                f"but validation passed."
            )
        return cls(
            job_id=job_id,
            document_contents_id=raw_result.document_contents_id,
            result_datetime_utc=result_datetime_utc,
            raw_result=raw_result,
            result_type=result_type,
            is_relevant=None,
            error_type=None,
            error_message=None,
            validation_results=validation_results,
        )

    @classmethod
    def for_failed_request(
        cls,
        *,
        job_id: str,
        raw_result: LLMClientDocumentExtractionResult,
        result_datetime_utc: datetime.datetime,
        result_type: LLMExtractionJobDocumentResultType,
        error_type: LLMDocumentExtractionErrorType,
    ) -> "LLMJobDocumentExtractionResult":
        """Returns the result for a document whose LLM request failed before any
        JSON was produced (so there is nothing to validate). The caller classifies
        the request error into |result_type| and the persisted |error_type|; the
        error message is carried from |raw_result|. Requires |raw_result| to be an
        error result.
        """
        if not raw_result.is_error_result:
            raise ValueError(
                f"for_failed_request requires an error raw_result for document "
                f"[{raw_result.document_contents_id}] in job [{job_id}]."
            )
        return cls(
            job_id=job_id,
            document_contents_id=raw_result.document_contents_id,
            result_datetime_utc=result_datetime_utc,
            raw_result=raw_result,
            result_type=result_type,
            is_relevant=None,
            error_type=error_type,
            error_message=raw_result.error_message,
            validation_results=None,
        )

    @classmethod
    def for_stale_document(
        cls,
        *,
        job_id: str,
        document_contents_id: str,
        result_datetime_utc: datetime.datetime,
    ) -> "LLMJobDocumentExtractionResult":
        """Returns the result for an entity-resolution composite that was selected
        for extraction but had left the entry→source map by the time the job ran —
        the map was rebuilt from a newer composite first.

        Args:
            job_id: The job this result belongs to.
            document_contents_id: The stale composite document.
            result_datetime_utc: When this result was produced.
        """
        return cls(
            job_id=job_id,
            document_contents_id=document_contents_id,
            result_datetime_utc=result_datetime_utc,
            raw_result=LLMClientDocumentExtractionResult.from_not_attempted(
                document_contents_id=document_contents_id,
            ),
            result_type=LLMExtractionJobDocumentResultType.DOCUMENT_LEVEL_FAILURE_STALE_DOCUMENT,
            is_relevant=None,
            error_type=None,
            error_message=None,
            validation_results=None,
        )


@attr.define(frozen=True, kw_only=True)
class LLMExtractionJobDocumentTerminalFailure:
    """A job document that reached a terminal failure, projected to the fields
    needed to identify and categorize it."""

    document_contents_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Content-addressed (SHA256) identifier of the document that failed."""

    result_type: LLMExtractionJobDocumentResultType = attr.ib(
        validator=attr.validators.in_(_TERMINAL_FAILURE_JOB_DOCUMENT_RESULT_TYPES)
    )
    """The terminal failure classification."""

    error_type: LLMDocumentExtractionErrorType | None = attr.ib(
        validator=attr_validators.is_opt(LLMDocumentExtractionErrorType)
    )
    """The LLM request error that caused the failure, or None for a
    validation-originated failure."""

    error_message: str | None = attr.ib(validator=attr_validators.is_opt_str)
    """A human-readable description of the failure, or None for a
    validation-originated failure."""

    @property
    def display_error_message(self) -> str:
        """Returns a formatted failure summary."""
        error_type = self.error_type.value if self.error_type is not None else None
        return (
            f"{self.document_contents_id}:\n"
            f"\tresult_type: {self.result_type.value}\n"
            f"\terror_type: {error_type}\n"
            f"\terror_message: {self.error_message}"
        )

    def __attrs_post_init__(self) -> None:
        if (self.error_type is None) != (self.error_message is None):
            raise ValueError(
                f"error_type and error_message must both be set or both be None "
                f"for document [{self.document_contents_id}]: got "
                f"error_type=[{self.error_type!r}], "
                f"error_message=[{self.error_message!r}]."
            )


class LLMExtractionJobManager:
    """Postgres I/O for the job-processing lifecycle: which documents are eligible
    for an extractor, which jobs processed them, and each document's outcome.
    Never hands a session-bound ORM row across its boundary.
    """

    def __init__(self) -> None:
        self.database_key = SQLAlchemyDatabaseKey.for_schema(SchemaType.OPERATIONS)

    def _session(self) -> AbstractContextManager[Session]:
        # TODO(OBT-46620) do a real fix instead of lazy importing SessionFactory here
        # Imported lazily so this module's import graph stays free of SessionFactory,
        # which pulls in the SQLAlchemy engine manager and thus recidiviz.monitoring —
        # whose Google Cloud OpenTelemetry exporters are not installed in the Cloud
        # Composer worker. The in-worker LLM extraction tasks call only the
        # *_with_session methods (passing an Airflow-hook session), so they never reach
        # this and the DAG never imports SessionFactory at parse time.
        # pylint: disable=import-outside-toplevel
        from recidiviz.persistence.database.session_factory import SessionFactory

        return SessionFactory.using_database(self.database_key)

    def record_eligible_documents(
        self,
        *,
        state_code: StateCode,
        extractor_version_id: str,
        document_filter_id: str,
        eligible_documents: list[LLMExtractionEligibleDocumentRecord],
    ) -> None:
        """Writes to `llm_extraction_eligible_document` and, for documents never
        seen before, `llm_extraction_eligible_document_metadata`. Opens and
        commits its own transaction.
        """
        with self._session() as session:
            self.record_eligible_documents_with_session(
                session,
                state_code=state_code,
                extractor_version_id=extractor_version_id,
                document_filter_id=document_filter_id,
                eligible_documents=eligible_documents,
            )

    def record_eligible_documents_with_session(
        self,
        session: Session,
        *,
        state_code: StateCode,
        extractor_version_id: str,
        document_filter_id: str,
        eligible_documents: list[LLMExtractionEligibleDocumentRecord],
    ) -> None:
        """Writes to `llm_extraction_eligible_document` (insert-if-absent per
        (extractor_version, filter, document)) and, for documents never seen
        before, `llm_extraction_eligible_document_metadata`. Runs within
        |session|; does not commit.

        Idempotent: re-recording the same documents adds no duplicate rows, and
        a metadata row is written only the first time a document is seen. Rows are
        inserted in document_contents_id order, in statements of at most
        ELIGIBLE_DOCUMENT_INSERT_CHUNK_SIZE rows.
        """
        self._record_eligible_documents(
            session,
            state_code=state_code,
            extractor_version_id=extractor_version_id,
            document_filter_id=document_filter_id,
            eligible_documents=eligible_documents,
            should_commit_each_chunk=False,
        )

    def record_eligible_documents_committing_each_chunk_with_session(
        self,
        session: Session,
        *,
        state_code: StateCode,
        extractor_version_id: str,
        document_filter_id: str,
        eligible_documents: list[LLMExtractionEligibleDocumentRecord],
    ) -> None:
        """Writes the same rows as record_eligible_documents_with_session, but
        commits |session| after each chunk of ELIGIBLE_DOCUMENT_INSERT_CHUNK_SIZE
        documents. The first commit also commits anything the caller already wrote
        in |session|.

        Committing per chunk keeps each transaction short. Extractors that read
        the same document collection insert the same metadata keys, and a writer
        that meets another transaction's uncommitted row waits for that
        transaction to end, so a single transaction for the whole run makes
        concurrent extractors wait on each other for its full duration.

        A failure leaves the earlier chunks committed. That is safe because the
        writes are idempotent and a retry records the documents again.
        """
        self._record_eligible_documents(
            session,
            state_code=state_code,
            extractor_version_id=extractor_version_id,
            document_filter_id=document_filter_id,
            eligible_documents=eligible_documents,
            should_commit_each_chunk=True,
        )

    @staticmethod
    def _record_eligible_documents(
        session: Session,
        *,
        state_code: StateCode,
        extractor_version_id: str,
        document_filter_id: str,
        eligible_documents: list[LLMExtractionEligibleDocumentRecord],
        should_commit_each_chunk: bool,
    ) -> None:
        """Inserts a metadata row and an eligible-document row for each of
        |eligible_documents| that lacks one, one chunk of documents at a time.
        """
        # Extractors that read the same document collection insert the same
        # metadata keys concurrently, and a writer that meets another
        # transaction's uncommitted row waits for it. Inserting in
        # document_contents_id order makes every writer take those rows in the
        # same order, so two writers can never wait on each other.
        sorted_documents = sorted(
            eligible_documents, key=lambda doc: doc.document_contents_id
        )

        now = datetime.datetime.now(tz=datetime.UTC)
        for documents_chunk in chunked(
            sorted_documents, ELIGIBLE_DOCUMENT_INSERT_CHUNK_SIZE
        ):
            session.execute(
                insert(schema.LLMExtractionEligibleDocumentMetadata)
                .values(
                    [
                        {
                            schema.LLMExtractionEligibleDocumentMetadata.state_code: state_code.value,
                            schema.LLMExtractionEligibleDocumentMetadata.document_contents_id: doc.document_contents_id,
                            schema.LLMExtractionEligibleDocumentMetadata.document_length_bytes: doc.document_length_bytes,
                            schema.LLMExtractionEligibleDocumentMetadata.document_update_datetime: doc.document_update_datetime,
                            schema.LLMExtractionEligibleDocumentMetadata.row_creation_datetime_utc: now,
                        }
                        for doc in documents_chunk
                    ]
                )
                .on_conflict_do_nothing(
                    constraint="llm_extraction_eligible_document_metadata_pkey",
                )
            )
            session.execute(
                insert(schema.LLMExtractionEligibleDocument)
                .values(
                    [
                        {
                            schema.LLMExtractionEligibleDocument.state_code: state_code.value,
                            schema.LLMExtractionEligibleDocument.extractor_version_id: extractor_version_id,
                            schema.LLMExtractionEligibleDocument.document_filter_id: document_filter_id,
                            schema.LLMExtractionEligibleDocument.document_contents_id: doc.document_contents_id,
                            schema.LLMExtractionEligibleDocument.row_creation_datetime_utc: now,
                        }
                        for doc in documents_chunk
                    ]
                )
                .on_conflict_do_nothing(
                    constraint="llm_extraction_eligible_document_pkey",
                )
            )
            if should_commit_each_chunk:
                session.commit()

    def get_document_contents_ids_needing_processing(
        self, *, state_code: StateCode, extractor_version_id: str
    ) -> list[str]:
        """Returns the eligible documents that lack a terminal result across prior
        jobs for this extractor version. Opens and commits its own transaction.
        """
        with self._session() as session:
            return self.get_document_contents_ids_needing_processing_with_session(
                session,
                state_code=state_code,
                extractor_version_id=extractor_version_id,
            )

    def get_document_contents_ids_needing_processing_with_session(
        self, session: Session, *, state_code: StateCode, extractor_version_id: str
    ) -> list[str]:
        """Returns the eligible documents that lack a terminal result across
        prior jobs for this extractor version — the input to `create_job`. Runs
        within |session|; does not commit.

        The eligible-documents x job-documents anti-join runs entirely in SQL;
        the eligible set grows without bound over an extractor's lifetime, so it
        is never diffed in memory.
        """
        terminal_document_exists = (
            session.query(schema.LLMExtractionJobDocument.document_contents_id)
            .join(
                schema.LLMExtractionJob,
                and_(
                    schema.LLMExtractionJob.state_code
                    == schema.LLMExtractionJobDocument.state_code,
                    schema.LLMExtractionJob.job_id
                    == schema.LLMExtractionJobDocument.job_id,
                ),
            )
            .filter(
                schema.LLMExtractionJobDocument.state_code == state_code.value,
                schema.LLMExtractionJob.extractor_version_id == extractor_version_id,
                schema.LLMExtractionJobDocument.result_type.in_(
                    [t.value for t in TERMINAL_JOB_DOCUMENT_RESULT_TYPES]
                ),
                schema.LLMExtractionJobDocument.document_contents_id
                == schema.LLMExtractionEligibleDocument.document_contents_id,
            )
            .exists()
        )

        needing_processing = (
            session.query(schema.LLMExtractionEligibleDocument.document_contents_id)
            .filter(
                schema.LLMExtractionEligibleDocument.state_code == state_code.value,
                schema.LLMExtractionEligibleDocument.extractor_version_id
                == extractor_version_id,
                # Expressed as a correlated NOT EXISTS rather
                # than NOT IN over a collected id set: the eligible and job-document sets
                # both scale with the extractor version's lifetime, and NOT EXISTS lets
                # Postgres drive the anti-join from an index on the correlated
                # document_contents_id instead of materializing every terminal id.
                ~terminal_document_exists,
            )
            .distinct()
            .all()
        )
        return [document_contents_id for (document_contents_id,) in needing_processing]

    def get_prior_transient_failure_counts_by_document(
        self, *, state_code: StateCode, extractor_version_id: str
    ) -> dict[str, int]:
        """Returns, per document_contents_id, how many prior jobs for this extractor
        version the document failed transiently in. Manages its own session.
        """
        with self._session() as session:
            return self.get_prior_transient_failure_counts_by_document_with_session(
                session,
                state_code=state_code,
                extractor_version_id=extractor_version_id,
            )

    def get_prior_transient_failure_counts_by_document_with_session(
        self, session: Session, *, state_code: StateCode, extractor_version_id: str
    ) -> dict[str, int]:
        """Returns, per document_contents_id, how many prior jobs for this extractor
        version the document failed transiently. Runs within |session| transaction.

        One GROUP BY aggregates every document's transient-failure count server-side
        across the same prior jobs job selection reads (every job for the version), so
        the result holds only documents with at least one prior transient failure — a
        document absent from it has never failed transiently. Aggregating this way keeps
        the read O(documents with a prior transient failure) rather than O(every
        document the version has processed).
        """
        counts_by_document = (
            session.query(
                schema.LLMExtractionJobDocument.document_contents_id,
                func.count().label("transient_failure_count"),
            )
            .join(
                schema.LLMExtractionJob,
                and_(
                    schema.LLMExtractionJob.state_code
                    == schema.LLMExtractionJobDocument.state_code,
                    schema.LLMExtractionJob.job_id
                    == schema.LLMExtractionJobDocument.job_id,
                ),
            )
            .filter(
                schema.LLMExtractionJobDocument.state_code == state_code.value,
                schema.LLMExtractionJob.extractor_version_id == extractor_version_id,
                schema.LLMExtractionJobDocument.result_type
                == LLMExtractionJobDocumentResultType.DOCUMENT_LEVEL_FAILURE_TRANSIENT.value,
            )
            .group_by(schema.LLMExtractionJobDocument.document_contents_id)
            .all()
        )
        return dict(counts_by_document)

    def get_terminal_failures_with_session(
        self, session: Session, *, state_code: StateCode, job_id: str
    ) -> list[LLMExtractionJobDocumentTerminalFailure]:
        """Returns the job's documents that reached a terminal failure (permanent
        or retries-exhausted), ordered by document_contents_id. Runs within
        |session|.
        """
        rows = (
            session.query(schema.LLMExtractionJobDocument)
            .with_entities(
                schema.LLMExtractionJobDocument.document_contents_id,
                schema.LLMExtractionJobDocument.result_type,
                schema.LLMExtractionJobDocument.error_type,
                schema.LLMExtractionJobDocument.error_message,
            )
            .filter(
                schema.LLMExtractionJobDocument.state_code == state_code.value,
                schema.LLMExtractionJobDocument.job_id == job_id,
                schema.LLMExtractionJobDocument.result_type.in_(
                    [t.value for t in _TERMINAL_FAILURE_JOB_DOCUMENT_RESULT_TYPES]
                ),
            )
            .order_by(schema.LLMExtractionJobDocument.document_contents_id)
            .all()
        )
        return [
            LLMExtractionJobDocumentTerminalFailure(
                document_contents_id=document_contents_id,
                result_type=LLMExtractionJobDocumentResultType(result_type),
                error_type=(
                    LLMDocumentExtractionErrorType(error_type)
                    if error_type is not None
                    else None
                ),
                error_message=error_message,
            )
            for document_contents_id, result_type, error_type, error_message in rows
        ]

    def get_llm_processed_counts_by_result_type_with_session(
        self, session: Session, *, state_code: StateCode, job_id: str
    ) -> dict[LLMExtractionJobDocumentResultType, int]:
        """Returns the count of |job_id|'s documents by result type, over the types a
        document reaches by being processed through the LLM. Runs within |session|.
        """
        rows = (
            session.query(
                schema.LLMExtractionJobDocument.result_type,
                func.count().label("count"),
            )
            .filter(
                schema.LLMExtractionJobDocument.state_code == state_code.value,
                schema.LLMExtractionJobDocument.job_id == job_id,
                schema.LLMExtractionJobDocument.result_type.in_(
                    [
                        t.value
                        for t in LLMExtractionJobDocumentResultType.llm_processed_result_types()
                    ]
                ),
            )
            .group_by(schema.LLMExtractionJobDocument.result_type)
            .all()
        )
        return {
            LLMExtractionJobDocumentResultType(result_type): count
            for result_type, count in rows
        }

    def get_open_job(
        self, *, state_code: StateCode, extractor_version_id: str
    ) -> LLMExtractionJob | None:
        """Returns the open (not-yet-completed) job for this extractor version, or
        None. Opens and commits its own transaction.
        """
        with self._session() as session:
            return self.get_open_job_with_session(
                session,
                state_code=state_code,
                extractor_version_id=extractor_version_id,
            )

    def get_open_job_with_session(
        self, session: Session, *, state_code: StateCode, extractor_version_id: str
    ) -> LLMExtractionJob | None:
        """Returns the open (not-yet-completed) job for this extractor version, or
        None. At most one exists — enforced by the
        `one_open_llm_extraction_job_per_extractor_version` partial unique index,
        which is also why callers resume it rather than create another. Runs
        within |session|; does not commit.
        """
        job = (
            session.query(schema.LLMExtractionJob)
            .filter(
                schema.LLMExtractionJob.state_code == state_code.value,
                schema.LLMExtractionJob.extractor_version_id == extractor_version_id,
                schema.LLMExtractionJob.completion_datetime_utc.is_(None),
            )
            .one_or_none()
        )
        if job is None:
            return None
        return convert_schema_object_to_entity(
            job, LLMExtractionJob, populate_direct_back_edges=False
        )

    def generate_job_with_session(
        self,
        session: Session,
        *,
        state_code: StateCode,
        extractor_version_id: str,
        document_filter_id: str,
        eligible_documents: list[LLMExtractionEligibleDocumentRecord],
    ) -> LLMExtractionJob | None:
        """Returns the open job for the active version if one exists (resume — a
        crashed run's job must be finished before new work is selected, since the
        one-open-job-per-version unique index forbids a second), otherwise the
        newly created job, or None when there's no work. On resume, |eligible_documents|
        is left unrecorded: the open job's already-selected documents stand. Runs
        within |session| and commits it after each chunk of recorded eligible
        documents (see record_eligible_documents_committing_each_chunk_with_session).
        Leaves the new job's rows for the caller to commit.
        """
        open_job = self.get_open_job_with_session(
            session, state_code=state_code, extractor_version_id=extractor_version_id
        )
        if open_job is not None:
            logging.info(
                "Resuming open job [%s] for state [%s], extractor version [%s].",
                open_job.job_id,
                state_code.value,
                extractor_version_id,
            )
            return open_job

        self.record_eligible_documents_committing_each_chunk_with_session(
            session,
            state_code=state_code,
            extractor_version_id=extractor_version_id,
            document_filter_id=document_filter_id,
            eligible_documents=eligible_documents,
        )

        document_contents_ids = (
            self.get_document_contents_ids_needing_processing_with_session(
                session,
                state_code=state_code,
                extractor_version_id=extractor_version_id,
            )
        )
        if not document_contents_ids:
            logging.info(
                "No eligible documents for state [%s], extractor version [%s].",
                state_code.value,
                extractor_version_id,
            )
            return None

        logging.info(
            "Creating new job for state [%s], extractor version [%s] with [%d] eligible documents.",
            state_code.value,
            extractor_version_id,
            len(document_contents_ids),
        )
        return self.create_job_with_session(
            session,
            state_code=state_code,
            extractor_version_id=extractor_version_id,
            document_contents_ids=document_contents_ids,
        )

    def create_job(
        self,
        *,
        state_code: StateCode,
        extractor_version_id: str,
        document_contents_ids: list[str],
    ) -> LLMExtractionJob:
        """Writes the `llm_extraction_job` row and one `llm_extraction_job_document`
        row per document, returning the created job. Opens and commits its own
        transaction.
        """
        with self._session() as session:
            return self.create_job_with_session(
                session,
                state_code=state_code,
                extractor_version_id=extractor_version_id,
                document_contents_ids=document_contents_ids,
            )

    def create_job_with_session(
        self,
        session: Session,
        *,
        state_code: StateCode,
        extractor_version_id: str,
        document_contents_ids: list[str],
    ) -> LLMExtractionJob:
        """Writes the `llm_extraction_job` row and one `llm_extraction_job_document`
        row per document, returning the created job. Runs within |session|; does
        not commit.

        Everything but the inputs is manager-assigned: the job_id UUID, each
        row's job_index ordering (0-indexed, in the given order), and the
        result/token columns (all null until the document is processed).
        """
        if not document_contents_ids:
            raise ValueError(
                f"Cannot create a job with no documents for state "
                f"[{state_code.value}], extractor version [{extractor_version_id}]."
            )

        job_id = str(uuid.uuid4())
        job = schema.LLMExtractionJob(
            state_code=state_code.value,
            job_id=job_id,
            extractor_version_id=extractor_version_id,
            start_datetime_utc=None,
            completion_datetime_utc=None,
            result_type=None,
            error_message=None,
        )
        session.add(job)
        session.add_all(
            schema.LLMExtractionJobDocument(
                state_code=state_code.value,
                job_id=job_id,
                document_contents_id=document_contents_id,
                batch_index=None,
                job_index=job_index,
                result_datetime_utc=None,
                result_type=None,
                is_relevant=None,
                error_message=None,
                input_token_count=None,
                output_token_count=None,
                cached_input_token_count=None,
                thinking_token_count=None,
            )
            for job_index, document_contents_id in enumerate(document_contents_ids)
        )
        return convert_schema_object_to_entity(
            job, LLMExtractionJob, populate_direct_back_edges=False
        )

    def mark_job_started(self, *, state_code: StateCode, job_id: str) -> None:
        """Writes `start_datetime_utc` to `llm_extraction_job`. A no-op if the
        job is already started (a resumed job). Opens and commits its own
        transaction."""
        with self._session() as session:
            self.mark_job_started_with_session(
                session, state_code=state_code, job_id=job_id
            )

    def mark_job_started_with_session(
        self, session: Session, *, state_code: StateCode, job_id: str
    ) -> None:
        """Writes `start_datetime_utc` to `llm_extraction_job`. A no-op if the
        job is already started (a resumed job). Runs within |session|; does not
        commit."""
        session.query(schema.LLMExtractionJob).filter(
            schema.LLMExtractionJob.state_code == state_code.value,
            schema.LLMExtractionJob.job_id == job_id,
            schema.LLMExtractionJob.start_datetime_utc.is_(None),
        ).update(
            {
                schema.LLMExtractionJob.start_datetime_utc: datetime.datetime.now(
                    tz=datetime.UTC
                )
            },
            synchronize_session=False,
        )

    def get_pending_job_documents(
        self, *, state_code: StateCode, job_id: str
    ) -> list[LLMExtractionJobDocument]:
        """Returns the job's documents still needing processing (no result yet) —
        the read that feeds the request builder. Opens and commits its own
        transaction.
        """
        with self._session() as session:
            return self.get_pending_job_documents_with_session(
                session, state_code=state_code, job_id=job_id
            )

    def get_pending_job_documents_with_session(
        self, session: Session, *, state_code: StateCode, job_id: str
    ) -> list[LLMExtractionJobDocument]:
        """Returns the job's documents still needing processing (no result yet) —
        the read that feeds the request builder. Runs within |session|; does not
        commit.

        These are the input side of a row: identity and creation-time context,
        result columns still null. The document text is not loaded here.
        """
        pending = (
            session.query(schema.LLMExtractionJobDocument)
            .filter(
                schema.LLMExtractionJobDocument.state_code == state_code.value,
                schema.LLMExtractionJobDocument.job_id == job_id,
                schema.LLMExtractionJobDocument.result_type.is_(None),
            )
            .all()
        )
        return [
            convert_schema_object_to_entity(
                document,
                LLMExtractionJobDocument,
                populate_direct_back_edges=False,
            )
            for document in pending
        ]

    def set_job_document_results(
        self,
        *,
        state_code: StateCode,
        results: list[LLMJobDocumentExtractionResult],
    ) -> None:
        """Persists a batch of documents' outcomes (their non-PII columns) to
        `llm_extraction_job_document`. Opens and commits its own transaction.

        Callers must persist each result's content to BQ *first*: a terminal
        result here permanently removes the document from job selection, so
        marking before the BQ write turns a crash between the two writes into
        silent data loss. Raises if any result has no matching job-document row,
        rolling back the whole batch.
        """
        with self._session() as session:
            self.set_job_document_results_with_session(
                session, state_code=state_code, results=results
            )

    def set_job_document_results_with_session(
        self,
        session: Session,
        *,
        state_code: StateCode,
        results: list[LLMJobDocumentExtractionResult],
    ) -> None:
        """Persists a batch of documents' outcomes (their non-PII columns) to
        `llm_extraction_job_document`. Runs within |session|; does not commit,
        so the whole batch lands in the caller's transaction.

        Callers must persist each result's content to BQ *first*: a terminal
        result here permanently removes the document from job selection, so
        marking before the BQ write turns a crash between the two writes into
        silent data loss. Raises if any result has no matching job-document row,
        rolling back the whole batch.
        """
        if not results:
            return

        # One UPDATE per result, all in a single session/transaction rather than a
        # bulk statement: each row is matched by a different (job_id,
        # document_contents_id) key and set to different values, which a single
        # UPDATE can't express, and SQLAlchemy `bulk_update_mappings` (which could)
        # has no precedent in this codebase and bypasses ORM validation. The one
        # cost that dominates at scale — a connection acquire + commit per row — is
        # already collapsed to one by sharing the session, so the extra statements
        # are cheap round-trips within that transaction.
        for result in results:
            updated = (
                session.query(schema.LLMExtractionJobDocument)
                .filter(
                    schema.LLMExtractionJobDocument.state_code == state_code.value,
                    schema.LLMExtractionJobDocument.job_id == result.job_id,
                    schema.LLMExtractionJobDocument.document_contents_id
                    == result.document_contents_id,
                )
                .update(
                    self._job_document_result_values(result),
                    synchronize_session=False,
                )
            )
            if not updated:
                raise ValueError(
                    f"No job document found for state [{state_code.value}], job "
                    f"[{result.job_id}], document [{result.document_contents_id}]."
                )

    @staticmethod
    def _job_document_result_values(
        result: LLMJobDocumentExtractionResult,
    ) -> dict[Any, Any]:
        """Returns the `llm_extraction_job_document` column updates for one
        processed document's outcome."""
        token_counts = result.raw_result.token_counts
        return {
            schema.LLMExtractionJobDocument.result_datetime_utc: result.result_datetime_utc,
            schema.LLMExtractionJobDocument.result_type: result.result_type.value,
            schema.LLMExtractionJobDocument.is_relevant: result.is_relevant,
            schema.LLMExtractionJobDocument.error_type: (
                result.error_type.value if result.error_type is not None else None
            ),
            schema.LLMExtractionJobDocument.error_message: result.error_message,
            schema.LLMExtractionJobDocument.input_token_count: token_counts.input_token_count,
            schema.LLMExtractionJobDocument.output_token_count: token_counts.output_token_count,
            schema.LLMExtractionJobDocument.cached_input_token_count: token_counts.cached_input_token_count,
            schema.LLMExtractionJobDocument.thinking_token_count: token_counts.thinking_token_count,
        }

    def mark_job_completed(self, *, state_code: StateCode, job_id: str) -> None:
        """Closes the job, deriving the job-level result from its document rows:
        SUCCESS when no document failed, PARTIAL_FAILURE when at least one did.
        Opens and commits its own transaction.
        """
        with self._session() as session:
            self.mark_job_completed_with_session(
                session, state_code=state_code, job_id=job_id
            )

    def mark_job_completed_with_session(
        self, session: Session, *, state_code: StateCode, job_id: str
    ) -> None:
        """Closes the job, deriving the job-level result from its document rows:
        SUCCESS when no document failed, PARTIAL_FAILURE when at least one did.
        Runs within |session|; does not commit.

        The document rows are the authoritative outcomes — on a resumed job, no
        in-memory results list covers the documents processed before a crash.
        The job must already be started (a completed job with documents was, by
        definition, run); the DB completion-requires-start constraint enforces
        this. A job that fails before it starts goes through mark_job_failed.
        """
        has_failure = (
            session.query(schema.LLMExtractionJobDocument)
            .filter(
                schema.LLMExtractionJobDocument.state_code == state_code.value,
                schema.LLMExtractionJobDocument.job_id == job_id,
                schema.LLMExtractionJobDocument.result_type.in_(
                    [t.value for t in _FAILURE_JOB_DOCUMENT_RESULT_TYPES]
                ),
            )
            .first()
            is not None
        )
        result_type = (
            LLMExtractionJobResultType.PARTIAL_FAILURE
            if has_failure
            else LLMExtractionJobResultType.SUCCESS
        )
        self._close_job(
            session=session,
            state_code=state_code,
            job_id=job_id,
            result_type=result_type,
            error_message=None,
        )

    def mark_job_failed(
        self, *, state_code: StateCode, job_id: str, error_message: str
    ) -> None:
        """Closes the job as a job-level FAILURE with the given `error_message`
        (the one result type that cannot be derived from document rows). Opens
        and commits its own transaction.
        """
        with self._session() as session:
            self.mark_job_failed_with_session(
                session,
                state_code=state_code,
                job_id=job_id,
                error_message=error_message,
            )

    def mark_job_failed_with_session(
        self,
        session: Session,
        *,
        state_code: StateCode,
        job_id: str,
        error_message: str,
    ) -> None:
        """Closes the job as a job-level FAILURE with the given `error_message`
        (the one result type that cannot be derived from document rows). Runs
        within |session|; does not commit.

        Its unprocessed documents lack a terminal result, so they are re-selected
        into a future job.
        """
        self._close_job(
            session=session,
            state_code=state_code,
            job_id=job_id,
            result_type=LLMExtractionJobResultType.FAILURE,
            error_message=error_message,
            # A job can fail at startup, before mark_job_started runs. The
            # completion-requires-start constraint still applies, so treat
            # the failure moment as the (instantaneous) start in that case.
            backfill_start_if_unstarted=True,
        )

    @staticmethod
    def _close_job(
        *,
        session: Session,
        state_code: StateCode,
        job_id: str,
        result_type: LLMExtractionJobResultType,
        error_message: str | None,
        backfill_start_if_unstarted: bool = False,
    ) -> None:
        """Sets completion_datetime_utc, result_type, and error_message on the
        job, failing loudly if the job does not exist or is already closed.

        `backfill_start_if_unstarted` also stamps start_datetime_utc when it is
        null, so the completion-requires-start check constraint holds even for a
        job that is closed before it was ever marked started.
        """
        now = datetime.datetime.now(tz=datetime.UTC)
        values: dict[Any, Any] = {
            schema.LLMExtractionJob.completion_datetime_utc: now,
            schema.LLMExtractionJob.result_type: result_type.value,
            schema.LLMExtractionJob.error_message: error_message,
        }
        if backfill_start_if_unstarted:
            values[schema.LLMExtractionJob.start_datetime_utc] = func.coalesce(
                schema.LLMExtractionJob.start_datetime_utc, now
            )
        updated = (
            session.query(schema.LLMExtractionJob)
            .filter(
                schema.LLMExtractionJob.state_code == state_code.value,
                schema.LLMExtractionJob.job_id == job_id,
                schema.LLMExtractionJob.completion_datetime_utc.is_(None),
            )
            .update(values, synchronize_session=False)
        )
        if not updated:
            raise ValueError(
                f"No open job found to close for state [{state_code.value}], job "
                f"[{job_id}] (it may not exist or may already be completed)."
            )
