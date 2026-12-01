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
"""Computes a sentence's credit ledger through a date: the release credits it
earned, the sanctions that stopped earning, the credits it forfeited, and the
balance they leave.

A sentence earns credits on every day served outside an earning stop, and
outside the delay a regime rule may put before its first earning day. Each
stop ends the current earning period on the day it takes effect and the next
period starts once the stop's days have run. Stops that overlap stack end to
end rather than running at the same time. The credits earned are the earning days times the
regime's daily rate, with the fraction dropped. Each forfeiture takes at most the
credits the sentence had on the day of its violation, so the balance never goes
below zero and no shortfall carries forward. Every stop and forfeiture must fall
between the sentence's start date and the date counted through.
"""

from collections.abc import Sequence
from datetime import date, timedelta
from fractions import Fraction

import attr

from recidiviz.common import attr_validators
from recidiviz.sentence_calculator.models.inputs import CreditForfeiture, EarningStop
from recidiviz.sentence_calculator.models.outputs import EarningDelay
from recidiviz.sentence_calculator.models.rules import (
    CreditRateRule,
    CreditRateUnit,
    EarningStopsRule,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue, tracked_sum


@attr.define(frozen=True, kw_only=True)
class EarningPeriod:
    """Days in a row on which a sentence earned credits."""

    start_date: date = attr.ib(validator=attr_validators.is_date)
    """The first day of the period."""

    end_date_exclusive: date = attr.ib(validator=attr_validators.is_date)
    """The day after the last day of the period. Equal to start_date for a
    period a stop swallowed whole."""

    @property
    def days(self) -> int:
        return (self.end_date_exclusive - self.start_date).days

    def days_through(self, end_date_exclusive: date) -> int:
        """Returns the days of this period before end_date_exclusive."""
        end = min(self.end_date_exclusive, end_date_exclusive)
        return max(0, (end - self.start_date).days)


@attr.define(frozen=True, kw_only=True)
class _NonEarningInterval:
    """Days in a row on which a sentence earns nothing: a stop, or the delay
    before its first earning day."""

    start_date: date = attr.ib(validator=attr_validators.is_date)
    """The first day of the interval, or the day a stop takes effect."""

    days: int = attr.ib(validator=attr_validators.is_non_negative_int)
    """How many days the interval runs for once it starts."""

    description: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """How the trace names the interval, e.g. "PAROLE_CLASS_III [DSC-1] for 30
    days"."""


@attr.define(frozen=True, kw_only=True)
class AppliedForfeiture:
    """A forfeiture and how much of it the balance could absorb."""

    forfeiture: CreditForfeiture = attr.ib(
        validator=attr.validators.instance_of(CreditForfeiture)
    )
    """The forfeiture as recorded."""

    credits_on_date: int = attr.ib(validator=attr_validators.is_non_negative_int)
    """The credits the sentence had on the day of the violation, after any
    earlier forfeiture."""

    days_taken: int = attr.ib(validator=attr_validators.is_non_negative_int)
    """The credit days the forfeiture took: its days, or credits_on_date when
    that is smaller."""


@attr.define(frozen=True, kw_only=True)
class CreditLedger:
    """A sentence's earning periods, forfeitures, and credit balance through a
    date."""

    earning_periods: list[EarningPeriod] = attr.ib(
        validator=attr_validators.is_list_of(EarningPeriod)
    )
    """The periods the sentence earned credits in, in order. The last one runs
    to the as-of date, and is empty while a stop is still running."""

    last_earning_start_date: date = attr.ib(validator=attr_validators.is_date)
    """The day the sentence last went back to earning, from which credits
    still to come are projected. The sentence's start date with no stops."""

    forfeitures: list[AppliedForfeiture] = attr.ib(
        validator=attr_validators.is_list_of(AppliedForfeiture)
    )
    """Each forfeiture in date order, with the credits it took."""

    balance_days: TrackedValue[int] = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    """The credit balance: the credits earned over every period less the
    credits the forfeitures took."""


def credit_ledger(
    *,
    sentence_id: str,
    start_date: date,
    as_of_date: date,
    credit_rate: CreditRateRule,
    earning_delay: EarningDelay | None,
    earning_stops: Sequence[EarningStop],
    forfeitures: Sequence[CreditForfeiture],
    earning_stops_rule: EarningStopsRule | None,
) -> CreditLedger:
    """Returns the sentence's credit ledger from start_date through as_of_date:
    its earning periods, its forfeitures, and the balance they leave.

    Args:
        sentence_id: The sentence the stops and forfeitures must belong to.
        start_date: The day the sentence started: its begin date, which for a
            root sentence is the sentencing date less its jail credit, so the
            days of jail credit count as served.
        as_of_date: The day the balance is counted through. Days before it count as
            served. Stops and forfeitures dated on it are applied, since they
            are known that day.
        credit_rate: The rate the sentence earns at, which must be per day.
        earning_delay: The regime's delay on the sentence's first earning day,
            or None if no delay rule applies to it.
        earning_stops: The sanctions that stopped the sentence's earning, in
            any order, all on or before as_of_date.
        forfeitures: The credits the sentence forfeited, in any order, all on
            or before as_of_date.
        earning_stops_rule: The regime's earning_stops block, which says which
            stop kinds it accepts, or None for a regime that accepts none.
    """
    if as_of_date < start_date:
        raise ValueError(
            f"Sentence [{sentence_id}] cannot count credits through "
            f"[{as_of_date}], which is before its start date [{start_date}]."
        )
    if credit_rate.unit is not CreditRateUnit.DAY:
        raise ValueError(
            f"Sentence [{sentence_id}] earns credits per {credit_rate.unit.value}, "
            f"but a credit ledger is only counted for a rate per DAY."
        )
    intervals = _non_earning_intervals(
        sentence_id=sentence_id,
        start_date=start_date,
        as_of_date=as_of_date,
        earning_delay=earning_delay,
        earning_stops=earning_stops,
        earning_stops_rule=earning_stops_rule,
    )
    for forfeiture in forfeitures:
        if forfeiture.sentence_id != sentence_id:
            raise ValueError(
                f"Forfeiture [{forfeiture.source_id}] belongs to sentence "
                f"[{forfeiture.sentence_id}], not [{sentence_id}]."
            )
        if not start_date <= forfeiture.date <= as_of_date:
            raise ValueError(
                f"Forfeiture [{forfeiture.source_id}] on sentence [{sentence_id}] is "
                f"dated [{forfeiture.date}], outside the sentence's earning from "
                f"[{start_date}] through [{as_of_date}]."
            )

    periods, last_earning_start_date, period_values = _earning_periods(
        sentence_id=sentence_id,
        start_date=start_date,
        as_of_date=as_of_date,
        intervals=intervals,
    )
    rate_per_day = Fraction(repr(credit_rate.rate)) / credit_rate.per_unit

    def credits_through(end_date_exclusive: date) -> int:
        earning_days = sum(p.days_through(end_date_exclusive) for p in periods)
        return int(earning_days * rate_per_day)

    earned_days = tracked_sum(period_values, f"{sentence_id}.earning_days")
    credits_earned = earned_days.derive(
        new_value=credits_through(as_of_date),
        label=f"{sentence_id}.credits_earned",
        formula=(
            f"int({earned_days.value} days × {credit_rate.rate_description}) = "
            f"{credits_through(as_of_date)}"
        ),
        rule_name=credit_rate.name,
    )

    applied: list[AppliedForfeiture] = []
    forfeiture_values: list[TrackedValue[int]] = []
    taken_so_far = 0
    for forfeiture in sorted(forfeitures, key=lambda f: (f.date, f.source_id)):
        # A forfeiture is dated to its violation, not to the hearing that later
        # imposed it, and takes only the credits held on that day, the
        # violation day itself counted as earned and earlier forfeitures
        # already taken off. The rest of it is dropped rather than carried
        # against later credits.
        credits_earned_by_then = credits_through(forfeiture.date + timedelta(days=1))
        earlier_forfeited = taken_so_far
        credits_on_date = credits_earned_by_then - earlier_forfeited
        days_taken = min(forfeiture.days, credits_on_date)
        taken_so_far += days_taken
        applied.append(
            AppliedForfeiture(
                forfeiture=forfeiture,
                credits_on_date=credits_on_date,
                days_taken=days_taken,
            )
        )
        held_that_day = (
            f"{credits_on_date} credits held that day"
            if earlier_forfeited == 0
            else (
                f"{credits_earned_by_then} credits earned by then - "
                f"{earlier_forfeited} already forfeited = {credits_on_date} held "
                f"that day"
            )
        )
        forfeiture_values.append(
            TrackedValue(
                value=days_taken,
                label=f"{sentence_id}.forfeiture.{forfeiture.source_id}",
                sources=(credits_earned, *forfeiture_values),
                formula=(
                    f"min({forfeiture.days} forfeited on {forfeiture.date}, "
                    f"{held_that_day}) = {days_taken}"
                ),
            )
        )
    forfeited = tracked_sum(forfeiture_values, f"{sentence_id}.credits_forfeited")
    balance_days = credits_earned.derive(
        new_value=credits_earned.value - forfeited.value,
        label=f"{sentence_id}.credit_balance_days",
        formula=(
            f"{credits_earned.value} earned - {forfeited.value} forfeited = "
            f"{credits_earned.value - forfeited.value}"
        ),
        other_sources=[forfeited],
    )
    return CreditLedger(
        earning_periods=periods,
        last_earning_start_date=last_earning_start_date,
        forfeitures=applied,
        balance_days=balance_days,
    )


def _non_earning_intervals(
    *,
    sentence_id: str,
    start_date: date,
    as_of_date: date,
    earning_delay: EarningDelay | None,
    earning_stops: Sequence[EarningStop],
    earning_stops_rule: EarningStopsRule | None,
) -> list[_NonEarningInterval]:
    """Returns the delay, if any, and then the stops in the order they took
    effect, raising if a stop is not the sentence's, is of a kind the regime
    does not accept, or did not take effect between the sentence's start date
    and as_of_date."""
    intervals: list[_NonEarningInterval] = []
    if earning_delay is not None:
        earning_start_date = earning_delay.earning_start_date.value
        if earning_start_date < start_date:
            raise ValueError(
                f"Earning delay [{earning_delay.rule_name}] starts sentence "
                f"[{sentence_id}] earning on [{earning_start_date}], before the "
                f"sentence starts on [{start_date}]."
            )
        intervals.append(
            _NonEarningInterval(
                start_date=start_date,
                days=(earning_start_date - start_date).days,
                description=(
                    f"earning delay [{earning_delay.rule_name}] until "
                    f"{earning_start_date}"
                ),
            )
        )
    for stop in earning_stops:
        if stop.sentence_id != sentence_id:
            raise ValueError(
                f"Earning stop [{stop.source_id}] belongs to sentence "
                f"[{stop.sentence_id}], not [{sentence_id}]."
            )
        if earning_stops_rule is None:
            raise ValueError(
                f"Sentence [{sentence_id}] has earning stop [{stop.source_id}], but "
                f"its regime declares no earning_stops, so it accepts none. Add an "
                f"earning_stops block to the regime's YAML file."
            )
        if stop.kind not in earning_stops_rule.kinds:
            raise ValueError(
                f"Earning stop [{stop.source_id}] on sentence [{sentence_id}] is a "
                f"[{stop.kind.value}], but the regime accepts only "
                f"{sorted(kind.value for kind in earning_stops_rule.kinds)}."
            )
        if stop.start_date < start_date:
            raise ValueError(
                f"Earning stop [{stop.source_id}] on sentence [{sentence_id}] starts "
                f"[{stop.start_date}], before the sentence's start date "
                f"[{start_date}]. A stop that predates the sentence belongs to an "
                f"earlier one."
            )
        if stop.start_date > as_of_date:
            raise ValueError(
                f"Earning stop [{stop.source_id}] on sentence [{sentence_id}] starts "
                f"[{stop.start_date}], after the date credits are counted through "
                f"[{as_of_date}]."
            )
    intervals.extend(
        _NonEarningInterval(
            start_date=stop.start_date,
            days=stop.days,
            description=f"{stop.kind.value} [{stop.source_id}] for {stop.days} days",
        )
        for stop in sorted(earning_stops, key=lambda s: (s.start_date, s.source_id))
    )
    return intervals


def _earning_periods(
    *,
    sentence_id: str,
    start_date: date,
    as_of_date: date,
    intervals: list[_NonEarningInterval],
) -> tuple[list[EarningPeriod], date, list[TrackedValue[int]]]:
    """Returns the earning periods the intervals cut start_date through
    as_of_date into, the day earning last resumed, and each period's days as
    a tracked value naming the interval that ended it.

    Each interval ends the open period on its start date and earning resumes
    once the interval ends. When an interval starts before the open period
    does, because intervals overlap, the period is empty and the interval's
    days are served after the earlier one's.
    """
    periods: list[EarningPeriod] = []
    period_values: list[TrackedValue[int]] = []
    period_start = start_date
    for interval in intervals:
        # An interval that starts while an earlier one is still running swallows
        # the period between them and serves its days after the earlier one.
        period_end = max(interval.start_date, period_start)
        period = EarningPeriod(start_date=period_start, end_date_exclusive=period_end)
        periods.append(period)
        period_values.append(
            TrackedValue(
                value=period.days,
                label=f"{sentence_id}.earning_period_{len(periods)}",
                formula=(
                    f"{period.start_date} to {period.end_date_exclusive} = "
                    f"{period.days} days, ended by {interval.description}"
                ),
            )
        )
        period_start = period_end + timedelta(days=interval.days)
    final_period = EarningPeriod(
        start_date=period_start, end_date_exclusive=max(period_start, as_of_date)
    )
    periods.append(final_period)
    period_values.append(
        TrackedValue(
            value=final_period.days,
            label=f"{sentence_id}.earning_period_{len(periods)}",
            formula=(
                f"{final_period.start_date} to {as_of_date} = "
                f"{final_period.days} days"
            ),
        )
    )
    return periods, period_start, period_values
