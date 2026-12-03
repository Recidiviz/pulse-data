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
"""Tests for AdversarialInterpretationAdjustment, exercised against the fake
extractor collection.

Every case pins both the findings and the adjusted output JSON. Its wiring into
the validator, including how ConfidenceThresholdAdjustment and the required-field
check treat a downgraded field, is covered in
llm_extraction_result_validator_test.py.
"""

import copy
from typing import Any

from recidiviz.documents.extraction.models.llm_request_output_values import (
    LLMRequestOutputValues,
)
from recidiviz.documents.extraction.validation.adversarial_interpretation_adjustment import (
    AdversarialInterpretationAdjustment,
)
from recidiviz.documents.extraction.validation.llm_document_validation_result import (
    ValidationCheckType,
    ValidationIssue,
)
from recidiviz.tests.documents.extraction.fake_extractor_result_json import (
    build_inferred_field_result_json,
    build_null_inferred_field_result_json,
    fake_all_fields_result_json,
    fake_irrelevant_result_json,
    fake_minimal_relevant_result_json,
)
from recidiviz.tests.documents.extraction.validation.validation_test_cases import (
    QualityAdjustmentTestCase,
)

_ADVERSARIAL = "The note may be describing a prior assignment, not a current one."


def _result_with_location(location_json: dict[str, Any]) -> dict[str, Any]:
    """Returns a minimal relevant result whose location field is location_json."""
    result_json = fake_minimal_relevant_result_json()
    result_json["result"]["location"] = location_json
    return result_json


class AdversarialInterpretationAdjustmentTest(QualityAdjustmentTestCase):
    """Tests for AdversarialInterpretationAdjustment."""

    def _adjust(
        self, output: LLMRequestOutputValues
    ) -> tuple[LLMRequestOutputValues, list[ValidationIssue]]:
        return AdversarialInterpretationAdjustment.apply(output=output)

    def test_clean_result_untouched(self) -> None:
        self._assert_unchanged(fake_all_fields_result_json())

    def test_irrelevant_result_untouched(self) -> None:
        self._assert_unchanged(fake_irrelevant_result_json())

    def test_speculative_with_adversarial_interpretation_untouched(self) -> None:
        result_json = _result_with_location(
            build_inferred_field_result_json(
                "Kitchen", "speculative", adversarial_interpretation=_ADVERSARIAL
            )
        )
        self._assert_unchanged(result_json)

    def test_speculative_without_adversarial_interpretation_untouched(self) -> None:
        # AdversarialInterpretationConsistencyCheck fails the document over this
        # before any adjustment runs.
        result_json = _result_with_location(
            build_inferred_field_result_json("Kitchen", "speculative")
        )
        self._assert_unchanged(result_json)

    def test_inferred_with_adversarial_interpretation_downgraded(self) -> None:
        result_json = _result_with_location(
            build_inferred_field_result_json(
                "Kitchen", "inferred", adversarial_interpretation=_ADVERSARIAL
            )
        )
        issues, adjusted_json = self._apply(result_json)

        self.assertEqual(1, len(issues))
        issue = issues[0]
        self.assertEqual(
            ValidationCheckType.CONFIDENCE_LEVEL_DOWNGRADED_TO_SPECULATIVE,
            issue.check_type,
        )
        self.assertEqual("location", issue.field_name)
        self.assertIn(
            "recorded an adversarial interpretation at confidence level "
            "[inferred]; downgraded its confidence level to [speculative]",
            issue.detail,
        )
        # The value stays. ConfidenceThresholdAdjustment decides whether to
        # withhold it, against the field's minimum.
        self.assertEqual(
            {
                "value": "Kitchen",
                "confidence_level": "speculative",
                "adversarial_interpretation": _ADVERSARIAL,
                "citations": [{"text": "citation for Kitchen", "start": 0, "end": 15}],
            },
            adjusted_json["result"]["location"],
        )

    def test_required_field_inferred_with_adversarial_interpretation_downgraded(
        self,
    ) -> None:
        # The downgrade applies to required fields too. The validator's recheck
        # of the adjusted output fails the document if that leaves the field
        # below its minimum.
        result_json = fake_minimal_relevant_result_json()
        result_json["result"]["primary_status"] = build_inferred_field_result_json(
            "active", "inferred", adversarial_interpretation=_ADVERSARIAL
        )
        issues, adjusted_json = self._apply(result_json)

        self.assertEqual(
            [
                (
                    ValidationCheckType.CONFIDENCE_LEVEL_DOWNGRADED_TO_SPECULATIVE,
                    "primary_status",
                )
            ],
            [(issue.check_type, issue.field_name) for issue in issues],
        )
        self.assertEqual(
            {
                "value": "active",
                "confidence_level": "speculative",
                "adversarial_interpretation": _ADVERSARIAL,
                "citations": [{"text": "citation for active", "start": 0, "end": 15}],
            },
            adjusted_json["result"]["primary_status"],
        )

    def test_explicit_with_adversarial_interpretation_cleared(self) -> None:
        result_json = _result_with_location(
            build_inferred_field_result_json(
                "Kitchen", "explicit", adversarial_interpretation=_ADVERSARIAL
            )
        )
        issues, adjusted_json = self._apply(result_json)

        self.assertEqual(1, len(issues))
        issue = issues[0]
        self.assertEqual(
            ValidationCheckType.ADVERSARIAL_INTERPRETATION_CLEARED, issue.check_type
        )
        self.assertEqual("location", issue.field_name)
        self.assertIn(
            "recorded an adversarial interpretation at confidence level "
            "[explicit]; cleared the adversarial interpretation",
            issue.detail,
        )
        self.assertEqual(
            {
                "value": "Kitchen",
                "confidence_level": "explicit",
                "adversarial_interpretation": None,
                "citations": [{"text": "citation for Kitchen", "start": 0, "end": 15}],
            },
            adjusted_json["result"]["location"],
        )

    def test_verbatim_with_adversarial_interpretation_cleared(self) -> None:
        result_json = _result_with_location(
            build_inferred_field_result_json(
                "Kitchen", "verbatim", adversarial_interpretation=_ADVERSARIAL
            )
        )
        issues, adjusted_json = self._apply(result_json)

        self.assertEqual(
            [(ValidationCheckType.ADVERSARIAL_INTERPRETATION_CLEARED, "location")],
            [(issue.check_type, issue.field_name) for issue in issues],
        )
        self.assertEqual(
            {
                "value": "Kitchen",
                "confidence_level": "verbatim",
                "adversarial_interpretation": None,
                "citations": [{"text": "citation for Kitchen", "start": 0, "end": 15}],
            },
            adjusted_json["result"]["location"],
        )

    def test_empty_adversarial_interpretation_counts_as_recorded(self) -> None:
        # The schema distinguishes null from a string, and an empty string is a
        # string the model chose to emit.
        result_json = _result_with_location(
            build_inferred_field_result_json(
                "Kitchen", "inferred", adversarial_interpretation=""
            )
        )
        issues, adjusted_json = self._apply(result_json)

        self.assertEqual(
            [
                (
                    ValidationCheckType.CONFIDENCE_LEVEL_DOWNGRADED_TO_SPECULATIVE,
                    "location",
                )
            ],
            [(issue.check_type, issue.field_name) for issue in issues],
        )
        self.assertEqual(
            "speculative", adjusted_json["result"]["location"]["confidence_level"]
        )

    def test_null_branch_explicit_with_adversarial_interpretation_downgraded(
        self,
    ) -> None:
        # On the null branch the interpretation explains why a value might have
        # been present, so it is kept and the confidence level is downgraded even
        # at explicit.
        result_json = _result_with_location(
            build_null_inferred_field_result_json(
                confidence_level="explicit", adversarial_interpretation=_ADVERSARIAL
            )
        )
        issues, adjusted_json = self._apply(result_json)

        self.assertEqual(1, len(issues))
        issue = issues[0]
        self.assertEqual(
            ValidationCheckType.CONFIDENCE_LEVEL_DOWNGRADED_TO_SPECULATIVE,
            issue.check_type,
        )
        self.assertEqual("location", issue.field_name)
        self.assertIn(
            "recorded an adversarial interpretation at confidence level "
            "[explicit]; downgraded its confidence level to [speculative]",
            issue.detail,
        )
        self.assertEqual(
            {
                "null_reason": "no_info_found",
                "confidence_level": "speculative",
                "adversarial_interpretation": _ADVERSARIAL,
                "citations": [],
            },
            adjusted_json["result"]["location"],
        )

    def test_null_branch_inferred_with_adversarial_interpretation_downgraded(
        self,
    ) -> None:
        result_json = _result_with_location(
            build_null_inferred_field_result_json(
                confidence_level="inferred", adversarial_interpretation=_ADVERSARIAL
            )
        )
        issues, adjusted_json = self._apply(result_json)

        self.assertEqual(
            [
                (
                    ValidationCheckType.CONFIDENCE_LEVEL_DOWNGRADED_TO_SPECULATIVE,
                    "location",
                )
            ],
            [(issue.check_type, issue.field_name) for issue in issues],
        )
        self.assertEqual(
            {
                "null_reason": "no_info_found",
                "confidence_level": "speculative",
                "adversarial_interpretation": _ADVERSARIAL,
                "citations": [],
            },
            adjusted_json["result"]["location"],
        )

    def test_null_branch_speculative_with_adversarial_interpretation_untouched(
        self,
    ) -> None:
        result_json = _result_with_location(
            build_null_inferred_field_result_json(
                confidence_level="speculative", adversarial_interpretation=_ADVERSARIAL
            )
        )
        self._assert_unchanged(result_json)

    def test_null_branch_without_adversarial_interpretation_untouched(self) -> None:
        result_json = _result_with_location(
            build_null_inferred_field_result_json(confidence_level="explicit")
        )
        self._assert_unchanged(result_json)

    def test_structural_field_untouched(self) -> None:
        # status_note is a bare STRUCTURAL value with neither key.
        result_json = fake_minimal_relevant_result_json()
        result_json["result"]["status_note"] = "Currently active."
        self._assert_unchanged(result_json)

    def test_every_field_adjusted_including_array_sub_fields(self) -> None:
        result_json = fake_all_fields_result_json()
        result_json["result"]["location"] = build_inferred_field_result_json(
            "Kitchen", "inferred", adversarial_interpretation=_ADVERSARIAL
        )
        result_json["result"]["assignments"][0][
            "assignment_name"
        ] = build_inferred_field_result_json(
            "Dish duty", "verbatim", adversarial_interpretation=_ADVERSARIAL
        )
        issues, adjusted_json = self._apply(result_json)

        self.assertEqual(
            [
                (
                    ValidationCheckType.CONFIDENCE_LEVEL_DOWNGRADED_TO_SPECULATIVE,
                    "location",
                ),
                (
                    ValidationCheckType.ADVERSARIAL_INTERPRETATION_CLEARED,
                    "assignments[0].assignment_name",
                ),
            ],
            [(issue.check_type, issue.field_name) for issue in issues],
        )
        self.assertEqual(
            {
                "value": "Dish duty",
                "confidence_level": "verbatim",
                "adversarial_interpretation": None,
                "citations": [
                    {"text": "citation for Dish duty", "start": 0, "end": 15}
                ],
            },
            adjusted_json["result"]["assignments"][0]["assignment_name"],
        )

    def test_output_it_is_given_left_untouched(self) -> None:
        raw_json = _result_with_location(
            build_inferred_field_result_json(
                "Kitchen", "explicit", adversarial_interpretation=_ADVERSARIAL
            )
        )
        raw_output = self._output(raw_json)
        before = copy.deepcopy(raw_json)

        adjusted_output, issues = AdversarialInterpretationAdjustment.apply(
            output=raw_output
        )

        self.assertEqual(1, len(issues))
        self.assertEqual(before, raw_output.output_json)
        self.assertIsNone(
            adjusted_output.output_json["result"]["location"][
                "adversarial_interpretation"
            ]
        )
