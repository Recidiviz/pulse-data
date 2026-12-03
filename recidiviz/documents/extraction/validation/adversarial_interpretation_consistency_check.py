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
"""The adversarial-interpretation consistency check: flags an INFERRED field
that reported speculative confidence without recording an adversarial
interpretation to justify it.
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


class AdversarialInterpretationConsistencyCheck:
    """The adversarial-interpretation consistency check: flags an INFERRED field
    that reported speculative confidence without recording an adversarial
    interpretation, one ValidationIssue per field.

    "Speculative" means that a plausible alternative reading exists, so
    speculative confidence with no alternative reading contradicts the prompt's
    definition of the level, and the document is retried. Both branches of an
    INFERRED field carry both keys, so both are checked.

    The opposite contradiction, an adversarial interpretation above speculative
    confidence, is reconciled by AdversarialInterpretationAdjustment.
    """

    @classmethod
    def issues(cls, *, output: LLMRequestOutputValues) -> list[ValidationIssue]:
        """Returns one ValidationIssue per INFERRED field in |output| that
        reported speculative confidence with no adversarial interpretation, or
        an empty list when there are none.
        """
        return [
            cls._issue_for_field(field_output)
            for field_output in output.inferred_field_outputs()
            if field_output.confidence_level is ConfidenceLevel.SPECULATIVE
            and field_output.adversarial_interpretation is None
        ]

    @staticmethod
    def _issue_for_field(field_output: LLMInferredFieldOutput) -> ValidationIssue:
        """Returns the finding for |field_output|'s unjustified speculative
        confidence."""
        return ValidationIssue(
            check_type=(
                ValidationCheckType.ADVERSARIAL_INTERPRETATION_CONFIDENCE_LEVEL_INCONSISTENCY
            ),
            field_name=field_output.display_name,
            detail=(
                f"Field [{field_output.display_name}] has confidence level "
                f"[{ConfidenceLevel.SPECULATIVE.value}] but recorded no "
                f"adversarial interpretation to justify it."
            ),
        )
