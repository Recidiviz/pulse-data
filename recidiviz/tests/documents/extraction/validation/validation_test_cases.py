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
"""Base test cases for the validation checks and quality adjustments. Each one
reads result JSON through the output schema of one of the fake extractor
collections.
"""

import copy
from typing import Any
from unittest import TestCase

from recidiviz.documents.extraction.models.llm_request_output_values import (
    LLMRequestOutputValues,
)
from recidiviz.documents.extraction.validation.llm_document_validation_result import (
    ValidationIssue,
)
from recidiviz.tests.documents.extraction.entity_resolution.entity_resolution_test_utils import (
    fake_entity_resolution_extractor_config,
    fake_first_order_extractor_config,
    patch_fake_entity_resolution_model_config_name,
)
from recidiviz.tests.documents.extraction.fake_extractor_result_json import (
    build_fake_entity_resolution_result_content,
)


class FirstOrderValidationTestCase(TestCase):
    """Base for tests of a validation check or adjustment run against the fake
    first-order extractor collection's output schema."""

    def setUp(self) -> None:
        self.output_schema = (
            fake_first_order_extractor_config().extractor_collection.output_schema
        )

    def _output(self, result_json: dict[str, Any]) -> LLMRequestOutputValues:
        """Returns result_json read through the fake first-order output schema."""
        return LLMRequestOutputValues(
            output_schema=self.output_schema, output_json=result_json
        )


class QualityAdjustmentTestCase(FirstOrderValidationTestCase):
    """Base for tests of a quality adjustment whose apply takes only the output.
    A subclass implements _adjust to call its adjustment.
    """

    def _adjust(
        self, output: LLMRequestOutputValues
    ) -> tuple[LLMRequestOutputValues, list[ValidationIssue]]:
        """Returns the adjustment under test applied to output."""
        raise NotImplementedError

    def _apply(
        self, result_json: dict[str, Any]
    ) -> tuple[list[ValidationIssue], dict[str, Any]]:
        """Returns the findings from adjusting result_json, paired with the
        adjusted JSON."""
        adjusted, issues = self._adjust(self._output(result_json))
        return issues, adjusted.output_json

    def _assert_unchanged(self, result_json: dict[str, Any]) -> None:
        """Asserts adjusting result_json reports nothing, returns a copy of it
        unchanged, and leaves result_json itself untouched."""
        before = copy.deepcopy(result_json)
        issues, adjusted_json = self._apply(result_json)
        self.assertEqual([], issues)
        self.assertEqual(before, adjusted_json)
        self.assertEqual(before, result_json)


class EntityResolutionValidationTestCase(TestCase):
    """Base for tests of a validation check run against the entity-resolution
    extractor collections synthesized from the fake first-order collection's
    entity groups."""

    def setUp(self) -> None:
        self.enterContext(patch_fake_entity_resolution_model_config_name())

    def _entity_resolution_output(
        self, *, group_name: str, entities: list[dict[str, Any]]
    ) -> LLMRequestOutputValues:
        """Returns a result resolving entities, read through the output schema of
        the ER collection synthesized from the entity group named group_name."""
        return LLMRequestOutputValues(
            output_schema=fake_entity_resolution_extractor_config(
                group_name
            ).extractor_collection.output_schema,
            output_json=build_fake_entity_resolution_result_content(entities),
        )
