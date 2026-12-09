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
"""Tests for the sandbox golden eval dev CLI."""
import io
from contextlib import redirect_stderr, redirect_stdout
from unittest import TestCase
from unittest.mock import patch

import attr

from recidiviz.common.constants.operations.llm_extraction_job import (
    LLMExtractionJobDocumentResultType,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.documents.dataset_config import (
    document_extraction_golden_eval_results_dataset,
    document_extraction_raw_results_dataset_for_region,
    document_extraction_validated_results_dataset_for_region,
    document_extraction_validation_audit_dataset_for_region,
)
from recidiviz.documents.extraction.eval.golden_eval_result import (
    GoldenEvalFieldScore,
    GoldenEvalResult,
)
from recidiviz.documents.extraction.eval.golden_eval_results_table import (
    GoldenEvalResultsBQTable,
)
from recidiviz.documents.extraction.llm_client.types import (
    LLMDocumentExtractionTokenCounts,
)
from recidiviz.documents.extraction.llm_extraction_view_graph_stage import (
    LLMExtractionViewGraphStage,
)
from recidiviz.documents.extraction.llm_extractor_config_collectors import (
    get_first_order_llm_extractor_config,
)
from recidiviz.documents.extraction.models.llm_document_extraction_golden_eval_config import (
    GoldenEvalTestType,
)
from recidiviz.documents.extraction.models.llm_extractor_config import (
    LLMExtractorConfig,
)
from recidiviz.source_tables.extraction_results_source_table_collection import (
    collect_golden_eval_results_source_table_collection,
)
from recidiviz.tests.documents import fake_config
from recidiviz.tools.documents.run_sandbox_golden_eval import (
    DEFAULT_TABLE_EXPIRATION_HOURS,
    main,
    parse_arguments,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

_MODULE = "recidiviz.tools.documents.run_sandbox_golden_eval"

_STATE_CODE = StateCode.US_XX
_COLLECTION_NAME = "FAKE_EXTRACTOR_COLLECTION"
_SANDBOX_PREFIX = "my_prefix"
_REQUESTER = "test-user"

_ONE_HOUR_MS = 60 * 60 * 1000

_GOLDEN_EVAL_DATASET = document_extraction_golden_eval_results_dataset(None)
_EXTRACTION_RESULT_DATASETS = {
    document_extraction_raw_results_dataset_for_region(_STATE_CODE, None),
    document_extraction_validated_results_dataset_for_region(_STATE_CODE, None),
    document_extraction_validation_audit_dataset_for_region(_STATE_CODE, None),
}


def _fake_config() -> LLMExtractorConfig:
    return get_first_order_llm_extractor_config(
        _STATE_CODE, _COLLECTION_NAME, config_module=fake_config
    )


def _eval_result() -> GoldenEvalResult:
    return GoldenEvalResult(
        field_scores=[
            GoldenEvalFieldScore(
                golden_document_id="doc_1",
                test_type=GoldenEvalTestType.UNIT,
                test_case="base_case",
                field_name="location",
                element_index=None,
                expected_value="Boise",
                actual_value="Boise",
                is_correct=True,
            )
        ],
        actual_llm_result_type_by_document_id={
            "doc_1": LLMExtractionJobDocumentResultType.SUCCESS
        },
        total_token_counts=LLMDocumentExtractionTokenCounts.empty(),
    )


class TestRunSandboxGoldenEval(TestCase):
    """Tests for the CLI's main()."""

    def setUp(self) -> None:
        self.config = _fake_config()

        self.get_config_patcher = patch(
            f"{_MODULE}.get_first_order_llm_extractor_config",
            return_value=self.config,
        )
        self.mock_get_config = self.get_config_patcher.start()
        self.addCleanup(self.get_config_patcher.stop)

        self.collect_golden_eval_patcher = patch(
            f"{_MODULE}.collect_golden_eval_results_source_table_collection",
            side_effect=lambda: collect_golden_eval_results_source_table_collection(
                config_module=fake_config
            ),
        )
        self.collect_golden_eval_patcher.start()
        self.addCleanup(self.collect_golden_eval_patcher.stop)

        self.bq_client_patcher = patch(f"{_MODULE}.BigQueryClientImpl")
        self.bq_client_patcher.start()
        self.addCleanup(self.bq_client_patcher.stop)

        self.create_tables_patcher = patch(f"{_MODULE}.create_sandbox_tables")
        self.mock_create_tables = self.create_tables_patcher.start()
        self.addCleanup(self.create_tables_patcher.stop)

        self.runner_patcher = patch(f"{_MODULE}.GoldenEvalRunner")
        self.mock_runner_class = self.runner_patcher.start()
        self.mock_runner_class.return_value.run_eval.return_value = _eval_result()
        self.addCleanup(self.runner_patcher.stop)

        # The runner's requester reads the local git username; pin it so the
        # tests do not depend on the machine's git config.
        self.username_patcher = patch(
            f"{_MODULE}.get_normalized_git_username", return_value=_REQUESTER
        )
        self.username_patcher.start()
        self.addCleanup(self.username_patcher.stop)

    def _run_main(
        self,
        *,
        stage: LLMExtractionViewGraphStage = LLMExtractionViewGraphStage.FIRST_ORDER,
        persist_results: bool = False,
        table_expiration_hours: int = DEFAULT_TABLE_EXPIRATION_HOURS,
    ) -> str:
        """Runs the CLI and returns everything it printed."""
        console_output = io.StringIO()
        with local_project_id_override(GCP_PROJECT_STAGING):
            with redirect_stdout(console_output):
                main(
                    state_code=_STATE_CODE,
                    collection_name=_COLLECTION_NAME,
                    stage=stage,
                    sandbox_prefix=_SANDBOX_PREFIX,
                    persist_results=persist_results,
                    table_expiration_hours=table_expiration_hours,
                )
        return console_output.getvalue()

    def _created_datasets(self) -> set[str]:
        """Returns the unprefixed datasets the run created sandbox tables in."""
        return {
            collection.dataset_id
            for collection in self.mock_create_tables.call_args.kwargs["collections"]
        }

    def test_creates_the_sandbox_golden_eval_tables(self) -> None:
        self._run_main()

        self.assertEqual({_GOLDEN_EVAL_DATASET}, self._created_datasets())
        self.assertEqual(
            _SANDBOX_PREFIX, self.mock_create_tables.call_args.kwargs["sandbox_prefix"]
        )

    def test_creates_only_the_results_table_of_the_extractor_collection(self) -> None:
        self._run_main()

        (golden_eval_collection,) = [
            collection
            for collection in self.mock_create_tables.call_args.kwargs["collections"]
            if collection.dataset_id == _GOLDEN_EVAL_DATASET
        ]
        self.assertEqual(
            {GoldenEvalResultsBQTable.table_id(_COLLECTION_NAME)},
            {
                address.table_id
                for address in golden_eval_collection.source_tables_by_address
            },
        )

    def test_creates_tables_with_the_default_expiration(self) -> None:
        self._run_main()

        self.assertEqual(
            DEFAULT_TABLE_EXPIRATION_HOURS * _ONE_HOUR_MS,
            self.mock_create_tables.call_args.kwargs["table_expiration_ms"],
        )

    def test_creates_tables_with_an_overridden_expiration(self) -> None:
        self._run_main(table_expiration_hours=1)

        self.assertEqual(
            _ONE_HOUR_MS,
            self.mock_create_tables.call_args.kwargs["table_expiration_ms"],
        )

    def test_resolves_the_config_for_the_requested_extractor(self) -> None:
        self._run_main()

        self.mock_get_config.assert_called_once_with(_STATE_CODE, _COLLECTION_NAME)

    def test_runs_the_eval_against_the_sandbox(self) -> None:
        self._run_main()

        self.mock_runner_class.assert_called_once_with(
            sandbox_prefix=_SANDBOX_PREFIX,
            requester=_REQUESTER,
            persist_processed_results=False,
        )
        self.mock_runner_class.return_value.run_eval.assert_called_once_with(
            config=self.config, stage=LLMExtractionViewGraphStage.FIRST_ORDER
        )

    def test_creates_the_tables_before_running_the_eval(self) -> None:
        """The runner does not create tables, so a run that streamed its scores
        before the table existed would lose every one of them.
        """
        call_order: list[str] = []

        def _record_create(**_kwargs: object) -> None:
            call_order.append("create_sandbox_tables")

        def _record_run_eval(**_kwargs: object) -> GoldenEvalResult:
            call_order.append("run_eval")
            return _eval_result()

        self.mock_create_tables.side_effect = _record_create
        self.mock_runner_class.return_value.run_eval.side_effect = _record_run_eval

        self._run_main()

        self.assertEqual(["create_sandbox_tables", "run_eval"], call_order)

    def test_prints_the_accuracy_summary(self) -> None:
        console_output = self._run_main()

        self.assertIn(
            "Golden eval results for extractor [US_XX_FAKE_EXTRACTOR_COLLECTION]",
            console_output,
        )
        self.assertIn("Accuracy by test type:", console_output)
        self.assertIn("Accuracy by field:", console_output)
        self.assertIn("Document outcomes:", console_output)
        self.assertIn(
            GoldenEvalResultsBQTable.address(
                collection_name=_COLLECTION_NAME, sandbox_prefix=_SANDBOX_PREFIX
            ).to_str(),
            console_output,
        )

    def test_does_not_create_result_tables_without_persist_results(self) -> None:
        self._run_main()

        self.assertEqual({_GOLDEN_EVAL_DATASET}, self._created_datasets())

    def test_persist_results_creates_the_sandbox_result_tables(self) -> None:
        self._run_main(persist_results=True)

        self.assertEqual(
            {_GOLDEN_EVAL_DATASET, *_EXTRACTION_RESULT_DATASETS},
            self._created_datasets(),
        )

    def test_persist_results_routes_the_runners_writes_to_the_sandbox(self) -> None:
        self._run_main(persist_results=True)

        self.mock_runner_class.assert_called_once_with(
            sandbox_prefix=_SANDBOX_PREFIX,
            requester=_REQUESTER,
            persist_processed_results=True,
        )

    def test_entity_resolution_stage_accepts_persist_results(self) -> None:
        self._run_main(
            stage=LLMExtractionViewGraphStage.ENTITY_RESOLUTION, persist_results=True
        )

        self.mock_runner_class.assert_called_once_with(
            sandbox_prefix=_SANDBOX_PREFIX,
            requester=_REQUESTER,
            persist_processed_results=True,
        )
        self.mock_runner_class.return_value.run_eval.assert_called_once_with(
            config=self.config, stage=LLMExtractionViewGraphStage.ENTITY_RESOLUTION
        )

    def test_refuses_an_extractor_with_no_golden_eval_config(self) -> None:
        """An extractor with no eval set fails before a single sandbox table is
        created, rather than after.
        """
        self.mock_get_config.return_value = attr.evolve(self.config, golden_eval=None)

        with self.assertRaisesRegex(
            ValueError,
            r"^Extractor \[US_XX_FAKE_EXTRACTOR_COLLECTION\] declares no golden_eval "
            r"config",
        ):
            self._run_main()

        self.mock_create_tables.assert_not_called()
        self.mock_runner_class.assert_not_called()


class TestParseArguments(TestCase):
    """Tests for the CLI's argument parsing."""

    def test_parses_required_arguments(self) -> None:
        args = parse_arguments(
            [
                "--project-id",
                GCP_PROJECT_STAGING,
                "--sandbox-prefix",
                _SANDBOX_PREFIX,
                "--collection",
                _COLLECTION_NAME,
                "--state-code",
                "US_XX",
            ]
        )

        self.assertEqual(GCP_PROJECT_STAGING, args.project_id)
        self.assertEqual(_SANDBOX_PREFIX, args.sandbox_prefix)
        self.assertEqual(_COLLECTION_NAME, args.collection)
        self.assertEqual(StateCode.US_XX, args.state_code)
        self.assertFalse(args.persist_results)
        self.assertEqual(DEFAULT_TABLE_EXPIRATION_HOURS, args.table_expiration_hours)

    def test_parses_optional_arguments(self) -> None:
        args = parse_arguments(
            [
                "--project-id",
                GCP_PROJECT_STAGING,
                "--sandbox-prefix",
                _SANDBOX_PREFIX,
                "--collection",
                _COLLECTION_NAME,
                "--state-code",
                "US_XX",
                "--persist-results",
                "--table-expiration-hours",
                "24",
            ]
        )

        self.assertTrue(args.persist_results)
        self.assertEqual(24, args.table_expiration_hours)

    def test_requires_a_sandbox_prefix(self) -> None:
        """The CLI has no production mode: golden eval against the production table
        is the CI entry point's job.
        """
        with self.assertRaises(SystemExit):
            with redirect_stderr(io.StringIO()):
                parse_arguments(
                    [
                        "--project-id",
                        GCP_PROJECT_STAGING,
                        "--collection",
                        _COLLECTION_NAME,
                        "--state-code",
                        "US_XX",
                    ]
                )
