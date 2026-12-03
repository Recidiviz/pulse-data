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
"""The adversarial-interpretation quality adjustment: reconciles an INFERRED
field that recorded an adversarial interpretation at a confidence level above
speculative.
"""

from recidiviz.documents.extraction.models.llm_inferred_field_output import (
    LLMInferredFieldOutput,
)
from recidiviz.documents.extraction.models.llm_request_output_schema_field import (
    ConfidenceLevel,
)
from recidiviz.documents.extraction.models.llm_request_output_values import (
    LLMRequestOutputValues,
)
from recidiviz.documents.extraction.validation.llm_document_validation_result import (
    ValidationCheckType,
    ValidationIssue,
)


class AdversarialInterpretationAdjustment:
    """When the LLM records an adversarial interpretation for a field, but also has a
    confidence level above "speculative", this is a contradiction. Resolve it via the
    following:

    - When the field has a value and its confidence level is "inferred", downgrade it
    to "speculative" and keep the adversarial interpretation.
    - When the field has a value at "explicit" or "verbatim", clear the adversarial
    interpretation and keep the confidence level.
    - When the field is on the null branch, downgrade it to "speculative" at any
    confidence level and keep the adversarial interpretation, which explains why a
    value might have been present.
    """

    @classmethod
    def apply(
        cls, *, output: LLMRequestOutputValues
    ) -> tuple[LLMRequestOutputValues, list[ValidationIssue]]:
        """Returns a copy of |output| with every INFERRED field that recorded an
        adversarial interpretation above speculative confidence reconciled,
        paired with one ValidationIssue per field adjusted.
        """
        adjusted = output.deep_copy()
        issues: list[ValidationIssue] = []
        for field_output in adjusted.inferred_field_outputs():
            if field_output.adversarial_interpretation is None:
                continue
            if field_output.confidence_level is ConfidenceLevel.SPECULATIVE:
                continue
            issues.append(cls._adjust_field(field_output))
        return adjusted, issues

    @staticmethod
    def _adjust_field(field_output: LLMInferredFieldOutput) -> ValidationIssue:
        """Reconciles |field_output|'s adversarial interpretation with its
        confidence level in place, returning the finding for the adjustment.
        """
        confidence_level = field_output.confidence_level
        if not field_output.has_value or confidence_level is ConfidenceLevel.INFERRED:
            field_output.set_confidence_level(
                confidence_level=ConfidenceLevel.SPECULATIVE
            )
            return ValidationIssue(
                check_type=ValidationCheckType.CONFIDENCE_LEVEL_DOWNGRADED_TO_SPECULATIVE,
                field_name=field_output.display_name,
                detail=(
                    f"Field [{field_output.display_name}] recorded an adversarial "
                    f"interpretation at confidence level "
                    f"[{confidence_level.value}]; downgraded its confidence level to "
                    f"[{ConfidenceLevel.SPECULATIVE.value}]."
                ),
            )
        if confidence_level in (ConfidenceLevel.EXPLICIT, ConfidenceLevel.VERBATIM):
            field_output.clear_adversarial_interpretation()
            return ValidationIssue(
                check_type=ValidationCheckType.ADVERSARIAL_INTERPRETATION_CLEARED,
                field_name=field_output.display_name,
                detail=(
                    f"Field [{field_output.display_name}] recorded an adversarial "
                    f"interpretation at confidence level "
                    f"[{confidence_level.value}]; cleared the adversarial interpretation."
                ),
            )
        raise ValueError(f"Unexpected confidence level [{confidence_level}]")
