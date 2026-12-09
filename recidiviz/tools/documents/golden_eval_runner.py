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
"""Runs one extractor against its human-labeled golden eval set: reads the eval
sheet, extracts every document through the real LLM path, scores the results, and
writes the scored rows to the golden eval results table.
"""

import datetime
from collections.abc import Callable, Sequence

import attr
from googleapiclient.discovery import Resource

from recidiviz.big_query.big_query_client import BigQueryClient, BigQueryClientImpl
from recidiviz.cloud_resources.platform_resource_labels import (
    RequesterResourceLabel,
    StateCodeResourceLabel,
)
from recidiviz.cloud_resources.resource_label import ResourceLabel
from recidiviz.common import attr_validators
from recidiviz.documents.extraction.document_extraction_processor import (
    read_expected_entry_nums_by_document,
)
from recidiviz.documents.extraction.document_text_source import DocumentTextSource
from recidiviz.documents.extraction.eval.golden_eval_document import (
    GoldenEvalDocument,
    GoldenEvalEntityResolutionDocument,
)
from recidiviz.documents.extraction.eval.golden_eval_document_reader import (
    GoldenEvalDocumentReader,
)
from recidiviz.documents.extraction.eval.golden_eval_entity_resolution_helpers import (
    golden_eval_document_store_sandbox_context,
    read_golden_eval_composite_documents,
    seed_entity_resolution_golden_eval_tables,
)
from recidiviz.documents.extraction.eval.golden_eval_result import (
    GoldenEvalFieldScore,
    GoldenEvalResult,
)
from recidiviz.documents.extraction.eval.golden_eval_results_table import (
    GoldenEvalResultsBQTable,
)
from recidiviz.documents.extraction.eval.golden_eval_scorer import (
    LLMDocumentExtractionGoldenEvalScorer,
)
from recidiviz.documents.extraction.expected_entry_nums_source import (
    ExpectedEntryNumsSource,
    InMemoryExpectedEntryNumsSource,
)
from recidiviz.documents.extraction.extraction_resource_labels import (
    ExtractionModelResourceLabel,
    GoldenEvaluationResourceLabel,
)
from recidiviz.documents.extraction.llm_client.sync_llm_client import SyncLLMClient
from recidiviz.documents.extraction.llm_client.types import (
    LLMClientDocumentExtractionResult,
    LLMDocumentExtractionTokenCounts,
)
from recidiviz.documents.extraction.llm_client.vertex_ai_sync_llm_client import (
    VertexAISyncLLMClient,
)
from recidiviz.documents.extraction.llm_extraction_job_manager import (
    LLMJobDocumentExtractionResult,
)
from recidiviz.documents.extraction.llm_extraction_results_persister import (
    LLMExtractionResultsPersister,
)
from recidiviz.documents.extraction.llm_extraction_view_graph_stage import (
    LLMExtractionViewGraphStage,
)
from recidiviz.documents.extraction.llm_extractor_config_collectors import (
    collect_entity_resolution_extractor_configs,
)
from recidiviz.documents.extraction.models.llm_extractor_config import (
    LLMExtractorConfig,
)
from recidiviz.documents.extraction.models.llm_model_registry import LLMModelConfig
from recidiviz.documents.extraction.models.llm_request_output_values import (
    LLMRequestOutputValues,
)
from recidiviz.documents.extraction.sync_llm_document_extraction_session import (
    SyncLLMDocumentExtractionSession,
)
from recidiviz.utils.google_sheets_reader import GoogleSheetReader
from recidiviz.utils.types import assert_type

GOLDEN_EVAL_JOB_ID_PREFIX = "golden_eval"
"""Prefix for the job id of a golden eval run."""

# Golden eval documents hold their text in memory, so a request build does no I/O
# and needs no build parallelism.
_REQUEST_BUILD_CONCURRENCY = 1


def build_vertex_ai_sync_llm_client(model_config: LLMModelConfig) -> SyncLLMClient:
    """Returns the production synchronous LLM client for |model_config|."""
    return VertexAISyncLLMClient(model_config=model_config)


class _StrictGoldenEvalSessionDelegate:
    """Session delegate for golden eval runs, where every document must produce a
    result: a skipped or unbuildable document aborts the run instead of being
    counted and passed over.
    """

    def on_empty_document(self, *, document_contents_id: str) -> None:
        """Raises: a golden eval document must have text. Unreachable today —
        GoldenEvalDocument validates its text non-empty — but kept loud in case
        that invariant ever changes.
        """
        raise ValueError(
            f"Golden eval document [{document_contents_id}] has empty text, so no "
            f"extraction request could be built for it."
        )

    def on_document_request_build_failure(
        self, *, document_contents_id: str, error: Exception
    ) -> None:
        """Raises: every golden eval document must build a request."""
        raise ValueError(
            f"Could not build an extraction request for golden eval document "
            f"[{document_contents_id}]."
        ) from error

    def on_raw_document_extraction_result(
        self, result: LLMClientDocumentExtractionResult
    ) -> None:
        """Does nothing: an eval run reports no per-result progress."""


@attr.define(frozen=True, kw_only=True)
class _ExtractionOutput:
    """What one extractor's session over its golden eval documents produced."""

    extractor_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The extractor the session ran."""

    processed_results_by_document_id: dict[
        str, LLMJobDocumentExtractionResult
    ] = attr.ib(
        validator=attr_validators.is_dict_of(str, LLMJobDocumentExtractionResult)
    )
    """Each document's processed result, keyed by document_contents_id."""

    token_counts: LLMDocumentExtractionTokenCounts = attr.ib(
        validator=attr.validators.instance_of(LLMDocumentExtractionTokenCounts)
    )
    """Token counts summed over every request the session made."""


class GoldenEvalRunner:
    """Runs one extractor against its human-labeled golden eval set: reads documents and
    expected outputs from the golden eval sheet, runs each document through the
    extractor, scores the results by comparing actual extractor output against expected
    output, and writes the document scores to the golden eval results table.
    """

    def __init__(
        self,
        *,
        # The sandbox prefix of the tables this run writes results to.
        # TODO(OBT-33692): Give a real CI entry point its own output-table
        # strategy (e.g. a sandbox context object) so a golden eval run started
        # from CI can write somewhere other than a developer-named sandbox.
        sandbox_prefix: str,
        # Identifier for who is running this eval, attached to every LLM
        # request's billing labels for cost attribution.
        requester: str,
        # Whether to also write first-order results to the extraction result
        # tables. A sandbox debugging aid. Entity-resolution results are always
        # written, because the enriched views read them.
        persist_processed_results: bool,
        # The Sheets API service the eval sheet is read through, or None to
        # build one from application default credentials on first read.
        sheets_service: Resource | None = None,
        # Builds the LLM client for an LLMModelConfig, which arrives with the
        # LLMExtractorConfig passed to run_eval.
        sync_llm_client_factory: Callable[
            [LLMModelConfig], SyncLLMClient
        ] = build_vertex_ai_sync_llm_client,
        # The client used to write the scored rows.
        bq_client: BigQueryClient | None = None,
        # Compares each document's actual output to its expected values.
        scorer: LLMDocumentExtractionGoldenEvalScorer | None = None,
    ) -> None:
        if not sandbox_prefix:
            raise ValueError("sandbox_prefix must be non-empty.")
        if not requester:
            raise ValueError("requester must be non-empty.")

        self.sandbox_prefix = sandbox_prefix
        self.requester = requester
        self.persist_processed_results = persist_processed_results
        self.sheets_service = sheets_service
        self.sync_llm_client_factory = sync_llm_client_factory
        self.bq_client = bq_client or BigQueryClientImpl()
        self.scorer = scorer or LLMDocumentExtractionGoldenEvalScorer()
        # Writes the processed results to the extraction result tables when
        # persist_processed_results is set.
        self.persister = LLMExtractionResultsPersister(
            sandbox_prefix=self.sandbox_prefix, bq_client=self.bq_client
        )

    def run_eval(
        self, *, config: LLMExtractorConfig, stage: LLMExtractionViewGraphStage
    ) -> GoldenEvalResult:
        """Returns the scored result of evaluating first-order extractor |config| at
        |stage| against its golden eval set, having written one row per scored
        comparison to the golden eval results table.
        """
        if config.extraction_stage is not LLMExtractionViewGraphStage.FIRST_ORDER:
            raise ValueError(
                f"Extractor [{config.extractor_id}] is not a first-order extractor. "
                f"Pass the first-order extractor and stage="
                f"{LLMExtractionViewGraphStage.ENTITY_RESOLUTION.value} to golden "
                f"eval its entity-resolution extractors."
            )
        # One timestamp for the whole run: the synthetic job ids and every scored
        # row share it, so all of a run's rows are keyed identically.
        run_datetime_utc = datetime.datetime.now(tz=datetime.UTC)

        if stage is LLMExtractionViewGraphStage.FIRST_ORDER:
            # Each sheet row is one document: the extractor reads its text, and
            # the row's expected values are what its output is scored against.
            documents = self._read_golden_eval_documents(config=config)
            first_order_extraction = self._extract_first_order(
                config=config, documents=documents, run_datetime_utc=run_datetime_utc
            )

        if stage is LLMExtractionViewGraphStage.ENTITY_RESOLUTION:
            # The sheet's documents and golden first-order values become the
            # sandbox tables the production composite SQL reads, and each
            # entity-resolution extractor reads the composites built from them.
            er_extractions = self._resolve_entities(
                config=config, run_datetime_utc=run_datetime_utc
            )
            # TODO(OBT-53824): Score each sheet row's enriched rows against its
            # resolved expected values.
            raise ValueError(
                f"Entity-resolution extractors "
                f"[{', '.join(e.extractor_id for e in er_extractions)}] ran over "
                f"their golden eval composites, but scoring entity-resolution "
                f"results is not supported yet."
            )

        field_scores = self.scorer.score(
            output_schema=config.extractor_collection.output_schema,
            documents=documents,
            actual_output_values_by_document_id={
                document_id: self._actual_output_values(result=result)
                for document_id, result in first_order_extraction.processed_results_by_document_id.items()
            },
        )
        self._write_field_scores(
            config=config,
            run_datetime_utc=run_datetime_utc,
            field_scores=field_scores,
        )

        return GoldenEvalResult(
            field_scores=field_scores,
            actual_llm_result_type_by_document_id={
                document_id: result.result_type
                for document_id, result in first_order_extraction.processed_results_by_document_id.items()
            },
            total_token_counts=first_order_extraction.token_counts,
        )

    def _extract_first_order(
        self,
        *,
        config: LLMExtractorConfig,
        documents: Sequence[GoldenEvalDocument],
        run_datetime_utc: datetime.datetime,
    ) -> _ExtractionOutput:
        """Runs first-order extractor |config| over |documents|, one request per
        document, and returns what the session produced.
        """
        return self._extract(
            config=config,
            document_text_sources=[
                document.as_document_text_source() for document in documents
            ],
            expected_entry_nums_source=None,
            run_datetime_utc=run_datetime_utc,
            persist_processed_results=self.persist_processed_results,
        )

    def _resolve_entities(
        self, *, config: LLMExtractorConfig, run_datetime_utc: datetime.datetime
    ) -> list[_ExtractionOutput]:
        """Seeds the sandbox tables from first-order |config|'s entity-resolution
        golden eval sheet, runs every entity-resolution extractor generated from
        |config| over the composites built from them, and returns what each
        session produced.
        """
        er_configs = [
            er_config
            for _, er_config in collect_entity_resolution_extractor_configs(
                first_order_configs=[config]
            )
        ]
        seed_entity_resolution_golden_eval_tables(
            bq_client=self.bq_client,
            sandbox_prefix=self.sandbox_prefix,
            first_order_config=config,
            er_configs=er_configs,
            documents=self._read_entity_resolution_golden_eval_documents(
                first_order_config=config
            ),
            validation_datetime_utc=run_datetime_utc,
        )
        return [
            self._extract_entity_resolution_config(
                er_config=er_config, run_datetime_utc=run_datetime_utc
            )
            for er_config in er_configs
        ]

    def _extract_entity_resolution_config(
        self, *, er_config: LLMExtractorConfig, run_datetime_utc: datetime.datetime
    ) -> _ExtractionOutput:
        """Runs entity-resolution extractor |er_config| over the composites its
        collection built in the sandbox and returns what the session produced,
        having written the results to the sandbox result tables the enriched views
        read.
        """
        return self._extract(
            config=er_config,
            document_text_sources=read_golden_eval_composite_documents(
                bq_client=self.bq_client,
                sandbox_prefix=self.sandbox_prefix,
                config=er_config,
            ),
            expected_entry_nums_source=InMemoryExpectedEntryNumsSource(
                entry_nums_by_document=assert_type(
                    read_expected_entry_nums_by_document(
                        config=er_config,
                        document_store_sandbox=golden_eval_document_store_sandbox_context(
                            config=er_config, sandbox_prefix=self.sandbox_prefix
                        ),
                        bq_client=self.bq_client,
                    ),
                    dict,
                )
            ),
            run_datetime_utc=run_datetime_utc,
            persist_processed_results=True,
        )

    def _extract(
        self,
        *,
        config: LLMExtractorConfig,
        document_text_sources: Sequence[DocumentTextSource],
        expected_entry_nums_source: ExpectedEntryNumsSource | None,
        run_datetime_utc: datetime.datetime,
        persist_processed_results: bool,
    ) -> _ExtractionOutput:
        """Runs |document_text_sources| through |config|'s extraction session and
        returns what it produced.

        Args:
            config: The extractor to run.
            document_text_sources: The documents to extract.
            expected_entry_nums_source: The entry numbers each composite's result
                must partition, for an entity-resolution extractor; None for a
                first-order extractor, whose documents have no numbered entries.
            run_datetime_utc: The timestamp shared by every row of the run.
            persist_processed_results: Whether to write the processed results to
                the sandbox extraction result tables.
        """
        session = SyncLLMDocumentExtractionSession(
            config=config,
            job_id=self.build_run_job_id(
                config=config, run_datetime_utc=run_datetime_utc
            ),
            billing_labels=self.billing_labels(config=config),
            sync_client=self.sync_llm_client_factory(config.model_config),
            delegate=_StrictGoldenEvalSessionDelegate(),
            expected_entry_nums_source=expected_entry_nums_source,
            request_build_concurrency=_REQUEST_BUILD_CONCURRENCY,
        )

        # TODO(OBT-45749): Add an optional max-retries flag (default 0; never
        # set by CI — a hand-picked case the model misses must surface as a
        # failure) that re-calls session.extract, before finish_session, with
        # the documents whose results classified as validation-failure
        # transient. Production retries those across DAG runs, so the flag is a
        # prompt-iteration diagnostic for whether a miss would converge there.
        # Request-failure transients are excluded — the request runner already
        # retries those in-run.
        processed_results_by_document_id = {
            result.document_contents_id: result
            for result in session.extract(documents=document_text_sources)
        }
        session_summary = session.finish_session()

        if persist_processed_results:
            # Written before scoring, so a scoring bug still leaves the raw and
            # validated results behind to debug from.
            self.persister.persist_results(
                config=config, results=list(processed_results_by_document_id.values())
            )

        return _ExtractionOutput(
            extractor_id=config.extractor_id,
            processed_results_by_document_id=processed_results_by_document_id,
            token_counts=session_summary.token_counts,
        )

    @classmethod
    def build_run_job_id(
        cls, *, config: LLMExtractorConfig, run_datetime_utc: datetime.datetime
    ) -> str:
        """Returns the job id for a golden eval run, which includes the extractor
        version id and timestamp.
        """
        return (
            f"{GOLDEN_EVAL_JOB_ID_PREFIX}_{config.extractor_version_id}_"
            f"{run_datetime_utc.strftime('%Y%m%dT%H%M%S%f')}"
        )

    def billing_labels(self, *, config: LLMExtractorConfig) -> list[ResourceLabel]:
        """Returns the billing labels attached to every LLM request this run
        makes, for cost attribution."""
        return [
            StateCodeResourceLabel(value=config.state_code.value.lower()),
            ExtractionModelResourceLabel.for_model_name(config.model_config.name),
            RequesterResourceLabel.for_user(self.requester),
            GoldenEvaluationResourceLabel(),
        ]

    def _sheets_reader(self) -> GoogleSheetReader:
        return (
            GoogleSheetReader(sheets_service=self.sheets_service)
            if self.sheets_service is not None
            else GoogleSheetReader.from_application_default_credentials()
        )

    def _read_golden_eval_documents(
        self, *, config: LLMExtractorConfig
    ) -> list[GoldenEvalDocument]:
        """Returns every golden eval document first-order extractor |config|
        declares, having reported every problem in the eval set at once.
        """
        return GoldenEvalDocumentReader.from_config(
            config=config,
            sheets_reader=self._sheets_reader(),
            stage=LLMExtractionViewGraphStage.FIRST_ORDER,
        ).load_all_documents()

    def _read_entity_resolution_golden_eval_documents(
        self, *, first_order_config: LLMExtractorConfig
    ) -> list[GoldenEvalEntityResolutionDocument]:
        """Returns every document of |first_order_config|'s entity-resolution eval
        set, having reported every problem in the eval set at once.
        """
        return GoldenEvalDocumentReader.from_config(
            config=first_order_config,
            sheets_reader=self._sheets_reader(),
            stage=LLMExtractionViewGraphStage.ENTITY_RESOLUTION,
        ).load_all_entity_resolution_documents()

    @staticmethod
    def _actual_output_values(
        *, result: LLMJobDocumentExtractionResult
    ) -> LLMRequestOutputValues | None:
        """Returns the validated output the scorer compares against |result|'s
        expected values, or None when the request failed or validation left no
        usable content — the scorer scores every expected field as a miss.
        """
        if result.validation_results is None:
            return None
        return result.validation_results.validated_output

    def _write_field_scores(
        self,
        *,
        config: LLMExtractorConfig,
        run_datetime_utc: datetime.datetime,
        field_scores: Sequence[GoldenEvalFieldScore],
    ) -> None:
        """Writes field scores to a table, one per row, stamping each with the run-level
        values a score does not carry.
        """
        rows = [
            GoldenEvalResultsBQTable.to_row(
                state_code=config.state_code,
                extractor_id=config.extractor_id,
                extractor_version_id=config.extractor_version_id,
                output_schema_version=config.extractor_collection.output_schema_version,
                run_datetime_utc=run_datetime_utc,
                golden_document_id=score.golden_document_id,
                test_type=score.test_type,
                test_case=score.test_case,
                field_name=score.field_name,
                element_index=score.element_index,
                expected=score.expected_value,
                actual=score.actual_value,
                is_correct=score.is_correct,
            )
            for score in field_scores
        ]
        # TODO(OBT-33692): This writes through a streaming insert, whose rows can
        # sit in the streaming buffer and be invisible to a query for minutes. A
        # caller that reads the golden eval results table right after run_eval
        # returns can see a short or empty table even though the run reported
        # success. Moving to load jobs (which commit atomically) is the real
        # fix; see the same tradeoff on LLMExtractionResultsPersister.
        self.bq_client.stream_into_table(
            address=GoldenEvalResultsBQTable.address(
                collection_name=config.extractor_collection.name,
                sandbox_prefix=self.sandbox_prefix,
            ),
            rows=rows,
        )
