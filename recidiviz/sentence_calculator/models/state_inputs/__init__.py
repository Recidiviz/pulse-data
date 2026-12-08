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
"""State-specific Sentence and Person input models, and the factory that
dispatches sentence construction to the right one by state code."""

from datetime import date

import attr

from recidiviz.common.constants.states import StateCode
from recidiviz.sentence_calculator.models.inputs import (
    CreditTarget,
    CreditType,
    EarnedCredit,
    EarningStopKind,
    OffenseCategory,
    OffenseGroup,
    Person,
    Sentence,
    SentenceStatus,
    SentenceType,
    Term,
    parse_credit_type,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_az import (
    ArizonaCreditType,
    ArizonaEarningStopKind,
    ArizonaOffenseCategory,
    ArizonaOffenseGroup,
    ArizonaPerson,
    ArizonaSentence,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaCreditType,
    NevadaEarningStopKind,
    NevadaOffenseCategory,
    NevadaOffenseGroup,
    NevadaPerson,
    NevadaSentence,
)


@attr.define(frozen=True, kw_only=True)
class _StateInputTypes:
    """The Sentence subclass, its offense enums, and the Person subclass one
    state's calculation inputs use."""

    sentence_class: type[Sentence]
    """The Sentence subclass, which declares offense_category and offense_group
    with the enums below."""

    offense_category_type: type[OffenseCategory]
    """The enum for the sentence's offense_category."""

    offense_group_type: type[OffenseGroup]
    """The enum for the sentence's offense_group."""

    person_class: type[Person]
    """The Person subclass, which declares the facts about the person the
    state's regimes read."""

    credit_type_type: type[CreditType]
    """The enum for the credit_type of the state's earned credits."""
    earning_stop_kind_type: type[EarningStopKind]
    """The enum for the kinds of sanction that stop a sentence's credits."""


# Supporting a new state means adding its types here.
_STATE_INPUT_TYPES: dict[StateCode, _StateInputTypes] = {
    StateCode.US_AZ: _StateInputTypes(
        sentence_class=ArizonaSentence,
        offense_category_type=ArizonaOffenseCategory,
        offense_group_type=ArizonaOffenseGroup,
        person_class=ArizonaPerson,
        credit_type_type=ArizonaCreditType,
        earning_stop_kind_type=ArizonaEarningStopKind,
    ),
    StateCode.US_NV: _StateInputTypes(
        sentence_class=NevadaSentence,
        offense_category_type=NevadaOffenseCategory,
        offense_group_type=NevadaOffenseGroup,
        person_class=NevadaPerson,
        credit_type_type=NevadaCreditType,
        earning_stop_kind_type=NevadaEarningStopKind,
    ),
}


def _state_input_types(state_code: StateCode) -> _StateInputTypes:
    if state_code not in _STATE_INPUT_TYPES:
        raise ValueError(
            f"Unsupported state code for sentence calculation inputs: "
            f"[{state_code.value}]. Add its input types to _STATE_INPUT_TYPES."
        )
    return _STATE_INPUT_TYPES[state_code]


def create_sentence(
    *,
    state_code: StateCode,
    sentence_id: str,
    min_term: Term,
    max_term: Term,
    raw_offense_category: str,
    raw_offense_group: str,
    offense_id: int,
    status: SentenceStatus,
    sentence_type: SentenceType | None = None,
    start_date: date | None = None,
    parent_sentence_id: str | None = None,
    law_regime_id: str | None = None,
    initial_time_served: Term | None = None,
    actual_end_date_exclusive: date | None = None,
    is_vacated: bool = False,
    is_aggregate: bool = False,
) -> Sentence:
    """Builds the state-specific Sentence subclass for state_code.

    Fields common to every state's Sentence subclass are filled in directly
    here. Raw values for fields whose concrete type varies by state
    (offense_category, offense_group) are parsed into that state's enums.
    """
    sentence_types = _state_input_types(state_code)
    # Sentence declares offense_category and offense_group as abstract
    # properties, so mypy can't see that every subclass takes them as fields.
    return sentence_types.sentence_class(  # type: ignore[call-arg]
        sentence_id=sentence_id,
        offense_id=offense_id,
        status=status,
        min_term=min_term,
        max_term=max_term,
        sentence_type=sentence_type,
        start_date=start_date,
        parent_sentence_id=parent_sentence_id,
        law_regime_id=law_regime_id,
        initial_time_served=initial_time_served or Term(),
        actual_end_date_exclusive=actual_end_date_exclusive,
        is_vacated=is_vacated,
        is_aggregate=is_aggregate,
        offense_category=sentence_types.offense_category_type(raw_offense_category),
        offense_group=sentence_types.offense_group_type(raw_offense_group),
    )


def sentence_class(state_code: StateCode) -> type[Sentence]:
    """Returns the Sentence subclass state_code's sentences use."""
    return _state_input_types(state_code).sentence_class


def person_class(state_code: StateCode) -> type[Person]:
    """Returns the Person subclass state_code's calculations use."""
    return _state_input_types(state_code).person_class


def credit_type_class(state_code: StateCode) -> type[CreditType]:
    """Returns the enum of earned credit types state_code uses."""
    return _state_input_types(state_code).credit_type_type


def create_earned_credit(
    *,
    state_code: StateCode,
    credit_id: str,
    credit_type_code: str,
    days: int,
    granted_date: date,
    credit_type_description: str,
    note: str,
    posted_by: str,
    date_range_start_date: date | None,
    date_range_end_date: date | None,
    specified_terms: frozenset[CreditTarget] = frozenset(),
) -> EarnedCredit | None:
    """Builds an EarnedCredit whose credit_type is credit_type_code parsed into
    state_code's credit types. Returns None, skipping the credit, when
    credit_type_code isn't one of state_code's credit types."""
    state_credit_type_class = credit_type_class(state_code)
    if state_credit_type_class.__members__ and credit_type_code not in {
        credit_type.value for credit_type in state_credit_type_class
    }:
        # TODO(NV-81): Pass the skipped credit back up the stack as a warning.
        # TODO(NV-82): Skipping unknown credit types suits SB 413, since 413
        # sentences shouldn't use most types of credit. Each law regime will need
        # to say which credit types it takes, with an allowlist of the types it
        # accepts, a denylist of the types it rejects, or acceptance of every
        # credit regardless of type (perhaps an empty denylist).
        # This should skip any credit type not permitted in the current regime,
        # not accept any credit type from the state!
        return None
    credit_type = parse_credit_type(
        credit_type_class=state_credit_type_class,
        credit_type_code=credit_type_code,
    )
    return EarnedCredit(
        credit_id=credit_id,
        credit_type=credit_type,
        days=days,
        granted_date=granted_date,
        credit_type_description=credit_type_description,
        note=note,
        posted_by=posted_by,
        date_range_start_date=date_range_start_date,
        date_range_end_date=date_range_end_date,
        specified_terms=specified_terms,
    )


def earning_stop_kind_class(state_code: StateCode) -> type[EarningStopKind]:
    """Returns the EarningStopKind subclass state_code's earning stops use."""
    return _state_input_types(state_code).earning_stop_kind_type
