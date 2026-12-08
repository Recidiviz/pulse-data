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
"""Computes the projected durations a law regime's projected_durations rules
define, such as a community supervision term that is one seventh of the
sentence. A duration is a fraction of a term, divided the way a hand worksheet
divides years, months, and days, and rounded the way its rule says."""

import attr

from recidiviz.common import attr_validators
from recidiviz.sentence_calculator.engine.sentence_adjustments import (
    months_to_days_by_table,
)
from recidiviz.sentence_calculator.models.inputs import Term
from recidiviz.sentence_calculator.models.rules import (
    MONTHS_PER_YEAR,
    DurationRule,
    DurationTermSource,
    LawRegime,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue


@attr.define(frozen=True, kw_only=True)
class TermDivision:
    """A term divided by a whole number: the whole months of the quotient, the
    days left after them, and how they were computed."""

    months: int = attr.ib(validator=attr_validators.is_non_negative_int)
    """Whole months in the quotient."""

    days: int = attr.ib(validator=attr_validators.is_non_negative_int)
    """Days in the quotient after the whole months, rounded half up."""

    formula: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The division written out, for the derivation."""


def divide_term(*, term: Term, divisor: int, months_to_days: list[int]) -> TermDivision:
    """Returns term divided by divisor the way the Time Computation Unit divides
    a term by hand: the whole months first, then the leftover months turned into
    days by months_to_days plus the term's own days, divided again with the
    remainder rounded half up to a whole day.

    Args:
        term: The term to divide.
        divisor: What to divide it by, e.g. 7 for one seventh.
        months_to_days: The days in 1 through 12 months, for the leftover months.
    """
    total_months = term.years * MONTHS_PER_YEAR + term.months
    quotient_months, leftover_months = divmod(total_months, divisor)
    leftover_days = term.days
    if leftover_months:
        leftover_days += months_to_days_by_table(leftover_months, months_to_days)
    quotient_days, day_remainder = divmod(leftover_days, divisor)
    if 2 * day_remainder >= divisor:
        quotient_days += 1
    return TermDivision(
        months=quotient_months,
        days=quotient_days,
        formula=(
            f"{total_months}m ÷ {divisor} = {quotient_months}m with {leftover_months}m "
            f"left; {leftover_months}m + {term.days}d = {leftover_days}d; "
            f"{leftover_days}d ÷ {divisor} = {quotient_days}d rounded half up"
        ),
    )


def evaluate_durations(
    *, regime: LawRegime, unadjusted_max_term: TrackedValue[Term]
) -> dict[str, TrackedValue[Term]]:
    """Returns each of the regime's projected durations, keyed by name, derived
    from the term its rule divides.

    Args:
        regime: The regime whose projected_durations rules to compute.
        unadjusted_max_term: The controlling path's max terms as imposed.
    """
    return {
        duration_name: _evaluate_rule(
            duration_name=duration_name,
            rule=rule,
            regime=regime,
            unadjusted_max_term=unadjusted_max_term,
        )
        for duration_name, rule in regime.projected_durations.items()
    }


def _evaluate_rule(
    *,
    duration_name: str,
    rule: DurationRule,
    regime: LawRegime,
    unadjusted_max_term: TrackedValue[Term],
) -> TrackedValue[Term]:
    """Returns the duration rule computes for duration_name, labeled with it."""
    if rule.of is not DurationTermSource.UNADJUSTED_MAX_TERM:
        raise ValueError(f"Unexpected duration term source: [{rule.of}]")
    if regime.months_to_days is None:
        raise ValueError(
            f"Law regime [{regime.name}] has no months_to_days table, which "
            f"projected duration [{duration_name}] needs to divide its term."
        )
    division = divide_term(
        term=unadjusted_max_term.value,
        divisor=rule.divisor,
        months_to_days=regime.months_to_days,
    )
    duration, rounding = _round_division(division, rule)
    return unadjusted_max_term.derive(
        new_value=duration,
        label=duration_name,
        formula=f"{division.formula}; {rounding}",
        rule_name=rule.name,
    )


def _round_division(division: TermDivision, rule: DurationRule) -> tuple[Term, str]:
    """Returns the duration division gives under rule's rounding, and the
    rounding written out for the derivation."""
    if not rule.whole_months:
        return _term_from_months(division.months, days=division.days), "days kept"
    months = division.months
    if rule.round_up_at_days is not None and division.days >= rule.round_up_at_days:
        months += 1
        rounding = f"{division.days}d rounds up to a month at {rule.round_up_at_days}d"
    else:
        rounding = f"{division.days}d dropped"
    if rule.minimum_months is not None and months < rule.minimum_months:
        months = rule.minimum_months
        rounding += f", raised to the minimum of {rule.minimum_months}m"
    return _term_from_months(months, days=0), rounding


def _term_from_months(months: int, *, days: int) -> Term:
    """Returns months and days as a Term, with whole years carried out of the
    months."""
    years, remaining_months = divmod(months, MONTHS_PER_YEAR)
    return Term(years=years, months=remaining_months, days=days)
