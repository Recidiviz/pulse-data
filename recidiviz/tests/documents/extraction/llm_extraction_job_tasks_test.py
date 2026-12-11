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
"""Tests for shared LLM extraction job-lifecycle tasks."""

import unittest
from unittest.mock import MagicMock

from recidiviz.common.constants.operations.llm_extraction_job import (
    LLMDocumentExtractionErrorType,
    LLMExtractionJobDocumentResultType,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.documents.extraction.llm_extraction_job_manager import (
    LLMExtractionJobDocumentTerminalFailure,
)
from recidiviz.documents.extraction.llm_extraction_job_tasks import (
    raise_on_attention_required_extraction_failures,
)

_STATE = StateCode.US_XX
_JOB_ID = "job-123"
_SUCCESS = LLMExtractionJobDocumentResultType.SUCCESS
_PERMANENT = LLMExtractionJobDocumentResultType.DOCUMENT_LEVEL_FAILURE_PERMANENT

# Processed counts well below both thresholds, so only the unknown-error check can
# raise when a test passes this (20 processed, 0 failed).
_NO_ALERT_COUNTS = {_SUCCESS: 20}


class RaiseOnAttentionRequiredExtractionFailuresTest(unittest.TestCase):
    """Tests for raise_on_attention_required_extraction_failures."""

    def _call(
        self,
        *,
        terminal_failures: list[LLMExtractionJobDocumentTerminalFailure],
        llm_processed_counts: dict[LLMExtractionJobDocumentResultType, int],
    ) -> None:
        job_manager = MagicMock()
        job_manager.get_terminal_failures_with_session.return_value = terminal_failures
        job_manager.get_llm_processed_counts_by_result_type_with_session.return_value = (
            llm_processed_counts
        )
        raise_on_attention_required_extraction_failures(
            state_code=_STATE,
            job_id=_JOB_ID,
            job_manager=job_manager,
            session=MagicMock(),
        )

    def _call_with_terminal_failures(
        self, terminal_failures: list[LLMExtractionJobDocumentTerminalFailure]
    ) -> None:
        self._call(
            terminal_failures=terminal_failures,
            llm_processed_counts=_NO_ALERT_COUNTS,
        )

    def test_no_terminal_failures_does_not_raise(self) -> None:
        self._call_with_terminal_failures([])

    def test_non_unknown_failures_do_not_raise(self) -> None:
        # Only unknown errors are attention-required. Validation-originated failures
        # (no error_type) and every known LLM request error are expected noise.
        self._call_with_terminal_failures(
            [
                LLMExtractionJobDocumentTerminalFailure(
                    document_contents_id="doc_validation",
                    result_type=LLMExtractionJobDocumentResultType.DOCUMENT_LEVEL_FAILURE_RETRIES_EXHAUSTED,
                    error_type=None,
                    error_message=None,
                ),
                LLMExtractionJobDocumentTerminalFailure(
                    document_contents_id="doc_rate_limited",
                    result_type=LLMExtractionJobDocumentResultType.DOCUMENT_LEVEL_FAILURE_RETRIES_EXHAUSTED,
                    error_type=LLMDocumentExtractionErrorType.LLM_REQUEST_RATE_LIMITED,
                    error_message="rate limited",
                ),
                LLMExtractionJobDocumentTerminalFailure(
                    document_contents_id="doc_content_filtered",
                    result_type=LLMExtractionJobDocumentResultType.DOCUMENT_LEVEL_FAILURE_PERMANENT,
                    error_type=LLMDocumentExtractionErrorType.LLM_REQUEST_CONTENT_FILTERED,
                    error_message="content filtered",
                ),
            ]
        )

    def test_unknown_error_failures_raise_naming_only_those(self) -> None:
        # A rate-limited and a validation failure are mixed in but must be excluded
        # from the raised message; only the unknown-error failure is attention-required.
        with self.assertRaisesRegex(
            ValueError,
            r"(?s)^\[1\] documents failed with LLM_REQUEST_UNKNOWN_ERROR\. .* "
            r"--job-id job-123 --error-types LLM_REQUEST_UNKNOWN_ERROR --dry-run "
            r"True`\.\n\nFailures:\ndoc_unknown:\n"
            r"\tresult_type: DOCUMENT_LEVEL_FAILURE_PERMANENT\n"
            r"\terror_type: LLM_REQUEST_UNKNOWN_ERROR\n"
            r"\terror_message: something went wrong\.$",
        ):
            self._call_with_terminal_failures(
                [
                    LLMExtractionJobDocumentTerminalFailure(
                        document_contents_id="doc_unknown",
                        result_type=LLMExtractionJobDocumentResultType.DOCUMENT_LEVEL_FAILURE_PERMANENT,
                        error_type=LLMDocumentExtractionErrorType.LLM_REQUEST_UNKNOWN_ERROR,
                        error_message="something went wrong",
                    ),
                    LLMExtractionJobDocumentTerminalFailure(
                        document_contents_id="doc_rate_limited",
                        result_type=LLMExtractionJobDocumentResultType.DOCUMENT_LEVEL_FAILURE_RETRIES_EXHAUSTED,
                        error_type=LLMDocumentExtractionErrorType.LLM_REQUEST_RATE_LIMITED,
                        error_message="rate limited",
                    ),
                    LLMExtractionJobDocumentTerminalFailure(
                        document_contents_id="doc_validation",
                        result_type=LLMExtractionJobDocumentResultType.DOCUMENT_LEVEL_FAILURE_RETRIES_EXHAUSTED,
                        error_type=None,
                        error_message=None,
                    ),
                ]
            )

    def test_high_failure_fraction_raises(self) -> None:
        # 15 of 20 processed documents failed (75% >= 40% on >= 20 processed), so the
        # run is surfaced as a whole-run failure even with no unknown-error documents.
        # The breakdown is ordered by result-type value.
        with self.assertRaisesRegex(
            ValueError,
            r"^Job \[job-123\] for state \[US_XX\] requires attention\. \[15\] of "
            r"\[20\] LLM-processed documents failed \(\[75%\] >= \[40%\]\): "
            r"DOCUMENT_LEVEL_FAILURE_PERMANENT: \[15\], SUCCESS: \[5\]\. See "
            r"run_extraction task logs for details\.$",
        ):
            self._call(
                terminal_failures=[],
                llm_processed_counts={_SUCCESS: 5, _PERMANENT: 15},
            )

    def test_failure_fraction_below_thresholds_does_not_raise(self) -> None:
        # 35% failed is below the 40% fraction; 100% of a 6-document run is below the
        # 20-document floor. Neither trips the check.
        self._call(
            terminal_failures=[],
            llm_processed_counts={_SUCCESS: 13, _PERMANENT: 7},
        )
        self._call(
            terminal_failures=[],
            llm_processed_counts={_PERMANENT: 6},
        )

    def test_high_failure_fraction_takes_precedence_over_unknown_errors(self) -> None:
        # Both conditions hold, but the fraction is checked first and raises alone;
        # the unknown-error document is never surfaced (the message ends after the
        # fraction sentence).
        with self.assertRaisesRegex(
            ValueError,
            r"^Job \[job-123\] for state \[US_XX\] requires attention\. \[18\] of "
            r"\[20\] LLM-processed documents failed \(\[90%\] >= \[40%\]\): "
            r"DOCUMENT_LEVEL_FAILURE_PERMANENT: \[18\], SUCCESS: \[2\]\. See "
            r"run_extraction task logs for details\.$",
        ):
            self._call(
                terminal_failures=[
                    LLMExtractionJobDocumentTerminalFailure(
                        document_contents_id="doc_unknown",
                        result_type=LLMExtractionJobDocumentResultType.DOCUMENT_LEVEL_FAILURE_PERMANENT,
                        error_type=LLMDocumentExtractionErrorType.LLM_REQUEST_UNKNOWN_ERROR,
                        error_message="something went wrong",
                    ),
                ],
                llm_processed_counts={_SUCCESS: 2, _PERMANENT: 18},
            )
