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
"""An ORAS Community Supervision Tool (CST) assessment from the University of
Cincinnati Corrections Institute (UCCI) Risk Assessment API, holding the values the
UCCI_ORAS_assessments raw file needs."""
import datetime

import attr

from recidiviz.common import attr_validators

UCCI_COMPLETE_STATUS = "Complete"


@attr.define(frozen=True, kw_only=True)
class UcciCstAnswer:
    """The answer an assessor chose for one CST question."""

    score: int | None = attr.ib(validator=attr_validators.is_opt_non_negative_int)
    """Points the answer adds to its section's score, or None when UCCI gives the
    answer no score."""

    text: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The answer's text as UCCI writes it, for example "Not Employed or Employed
    Part-time"."""


@attr.define(frozen=True, kw_only=True)
class UcciCstAssessment:
    """An ORAS Community Supervision Tool (CST) assessment from the University of
    Cincinnati Corrections Institute (UCCI) Risk Assessment API, holding the values
    the UCCI_ORAS_assessments raw file needs."""

    assessment_id: int = attr.ib(validator=attr_validators.is_positive_int)
    """UCCI's id for the assessment."""

    status: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The assessment's status in UCCI, for example Complete or In-Progress."""

    adc_number: str | None = attr.ib(validator=attr_validators.is_opt_non_empty_str)
    """The person's ADC number, or None for UCCI's test assessments, which have
    none."""

    gender: str | None = attr.ib(validator=attr_validators.is_opt_non_empty_str)
    """The person's gender as UCCI records it, or None when UCCI has none."""

    created_at: datetime.datetime = attr.ib(
        validator=attr_validators.is_utc_timezone_aware_datetime
    )
    """When the assessor started the assessment, in UTC."""

    completed_at: datetime.datetime | None = attr.ib(
        validator=attr_validators.is_opt_utc_timezone_aware_datetime
    )
    """When the assessor completed the assessment, in UTC, or None if they have
    not."""

    updated_at: datetime.datetime = attr.ib(
        validator=attr_validators.is_utc_timezone_aware_datetime
    )
    """When the assessment last changed in UCCI, in UTC."""

    total_score: int | None = attr.ib(validator=attr_validators.is_opt_non_negative_int)
    """The assessment's total score, or None until UCCI scores it."""

    risk_level: str | None = attr.ib(validator=attr_validators.is_opt_non_empty_str)
    """The risk level from the total score, for example Low/Moderate, or None until
    UCCI scores the assessment."""

    override_risk_level: str | None = attr.ib(
        validator=attr_validators.is_opt_non_empty_str
    )
    """The risk level the assessor chose in place of risk_level, or None when they
    did not override it."""

    section_scores: dict[str, int | None] = attr.ib(
        validator=attr_validators.is_dict_where_each(
            key_validator=attr_validators.is_non_empty_str,
            value_validator=attr_validators.is_opt_non_negative_int,
        )
    )
    """Each section's score, keyed by the raw file column that holds it, for example
    SUBSTANCE_USE_TOTAL. A score is None until UCCI scores the section."""

    answers: dict[str, UcciCstAnswer] = attr.ib(
        validator=attr_validators.is_dict_where_each(
            key_validator=attr_validators.is_non_empty_str,
            value_validator=attr.validators.instance_of(UcciCstAnswer),
        )
    )
    """The answer to each question the assessor has answered, keyed by the raw file
    column that holds it, for example Currently_Employed_School."""

    def __attrs_post_init__(self) -> None:
        # The oras_assessment ingest view dates each Complete assessment by its
        # completed_at.
        if self.status == UCCI_COMPLETE_STATUS and self.completed_at is None:
            raise ValueError(
                f"Assessment [{self.assessment_id}] has status "
                f"[{UCCI_COMPLETE_STATUS}] but no completed_at. Ask UCCI why."
            )
