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
"""Tests for GoldenEvalDocument and GoldenEvalEntityResolutionDocument."""
import datetime
from unittest import TestCase

from recidiviz.common.constants.states import StateCode
from recidiviz.documents.extraction.document_text_source import (
    InMemoryDocumentTextSource,
)
from recidiviz.documents.extraction.eval.golden_eval_document import (
    GoldenEvalDocument,
    GoldenEvalEntityResolutionDocument,
)
from recidiviz.documents.extraction.models.llm_document_extraction_golden_eval_config import (
    GoldenEvalTestType,
)

_DOCUMENT_TEXT = "The record is active. Assigned to dish duty at $12.50/hour."


class GoldenEvalDocumentTest(TestCase):
    """Tests for GoldenEvalDocument."""

    def test_as_document_text_source(self) -> None:
        document = GoldenEvalDocument(
            golden_document_id="unit_1",
            test_type=GoldenEvalTestType.UNIT,
            test_case="base_case",
            state_code=StateCode.US_XX,
            document_text=_DOCUMENT_TEXT,
            expected_values={"primary_status": "active"},
        )

        self.assertEqual(
            InMemoryDocumentTextSource(
                document_contents_id="unit_1", document_text=_DOCUMENT_TEXT
            ),
            document.as_document_text_source(),
        )


class GoldenEvalEntityResolutionDocumentTest(TestCase):
    """Tests for GoldenEvalEntityResolutionDocument."""

    def test_as_document_text_source(self) -> None:
        document = GoldenEvalEntityResolutionDocument(
            golden_document_id="unit_1",
            test_type=GoldenEvalTestType.UNIT,
            test_case="base_case",
            state_code=StateCode.US_XX,
            document_text=_DOCUMENT_TEXT,
            expected_values={"primary_status": "active"},
            test_group_id=1,
            document_date=datetime.date(2026, 3, 1),
            expected_resolved_values={"primary_status": "active"},
        )

        self.assertEqual(
            InMemoryDocumentTextSource(
                document_contents_id="unit_1", document_text=_DOCUMENT_TEXT
            ),
            document.as_document_text_source(),
        )
