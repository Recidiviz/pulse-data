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
regime's daily rate, rounded as the rate says. An ordinary forfeiture takes at
most the credits the sentence had on the day of its violation. A mandatory
forfeiture takes its full days, and what the credits held cannot cover comes
out of later credits, so the balance runs below zero until they fill it. Every
stop and forfeiture must fall between the sentence's start date and the date
counted through. Earning ends on the first day the days served plus the credits
held cover the term, since no credit is earned past release, so counting through
a later date leaves the balance where it stood that day. A shortfall never holds
the term open past the days served: on the day they reach the term, a shortfall
still owed is dropped.
"""

from collections.abc import Callable, Sequence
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

    is_concurrent: bool = attr.ib(validator=attr_validators.is_bool)
    """Whether the interval starts on its own start date even while an earlier
    one is still running. Otherwise it waits and starts when the earlier one
    ends."""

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
    earlier forfeiture, and none while an earlier mandatory forfeiture's
    shortfall is still being filled."""

    days_taken: int = attr.ib(validator=attr_validators.is_non_negative_int)
    """The credit days the forfeiture takes off the balance: its full days for
    a mandatory forfeiture, otherwise its days or credits_on_date when that is
    smaller."""

    @property
    def days_carried(self) -> int:
        """Returns the days a mandatory forfeiture takes beyond the credits
        held on the day of the violation, which later credits fill."""
        return max(0, self.days_taken - self.credits_on_date)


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

    end_date_exclusive: date = attr.ib(validator=attr_validators.is_date)
    """The day after the last day the ledger counts: the as-of date, or the
    day after the term was covered when that came first."""

    forfeitures: list[AppliedForfeiture] = attr.ib(
        validator=attr_validators.is_list_of(AppliedForfeiture)
    )
    """Each forfeiture in date order, with the credits it took."""

    balance_days: TrackedValue[int] = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    """The credit balance: the credits earned over every period less the
    credits the forfeitures took. Below zero while a mandatory forfeiture's
    shortfall is still owed, and never once the term is covered."""

    credits_carried: Fraction = attr.ib(validator=attr.validators.instance_of(Fraction))
    """The part of a credit the earning days have earned but not yet turned
    into a whole day, which the days after the ledger add to."""


def credit_ledger(
    *,
    sentence_id: str,
    start_date: date,
    last_synced_date: date,
    term_days: int,
    credit_rate: CreditRateRule,
    earning_delay: EarningDelay | None,
    earning_stops: Sequence[EarningStop],
    forfeitures: Sequence[CreditForfeiture],
    earning_stops_rule: EarningStopsRule | None,
) -> CreditLedger:
    """Returns the sentence's credit ledger from start_date through last_synced_date,
    or through the day the term is covered if that comes first: its earning
    periods, its forfeitures, and the balance they leave.

    Args:
        sentence_id: The sentence the stops and forfeitures must belong to.
        start_date: The day the sentence started: its begin date, which for a
            root sentence is the sentencing date less its jail credit, so the
            days of jail credit count as served.
        last_synced_date: The day the balance is counted through. Days before it
            count as served. Stops and forfeitures dated on it are applied, since they
            are known that day.
        term_days: The days the sentence must cover, counted from start_date.
            Earning ends on the first day the days served plus the credits
            held reach it.
        credit_rate: The rate the sentence earns at, which must be per day.
        earning_delay: The regime's delay on the sentence's first earning day,
            or None if no delay rule applies to it.
        earning_stops: The sanctions that stopped the sentence's earning, in
            any order, all on or before last_synced_date.
        forfeitures: The credits the sentence forfeited, in any order, all on
            or before last_synced_date.
        earning_stops_rule: The regime's earning_stops block, which says which
            stop kinds it accepts, or None for a regime that accepts none.
    """
    if last_synced_date < start_date:
        raise ValueError(
            f"Sentence [{sentence_id}] cannot count credits through "
            f"[{last_synced_date}], which is before its start date [{start_date}]."
        )
    if credit_rate.unit is not CreditRateUnit.DAY:
        raise ValueError(
            f"Sentence [{sentence_id}] earns credits per {credit_rate.unit.value}, "
            f"but a credit ledger is only counted for a rate per DAY."
        )
    if term_days < 0:
        raise ValueError(
            f"Sentence [{sentence_id}] has a term of [{term_days}] days to cover; "
            f"a credit ledger needs a term of zero days or more."
        )
    intervals = _non_earning_intervals(
        sentence_id=sentence_id,
        start_date=start_date,
        last_synced_date=last_synced_date,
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
        if not start_date <= forfeiture.date <= last_synced_date:
            raise ValueError(
                f"Forfeiture [{forfeiture.source_id}] on sentence [{sentence_id}] is "
                f"dated [{forfeiture.date}], outside the sentence's earning from "
                f"[{start_date}] through [{last_synced_date}]."
            )

    rate_per_day = Fraction(repr(credit_rate.rate)) / credit_rate.per_unit

    def periods_through(
        end_date_exclusive: date,
    ) -> tuple[list[EarningPeriod], date, list[TrackedValue[int]]]:
        return _earning_periods(
            sentence_id=sentence_id,
            start_date=start_date,
            end_date_exclusive=end_date_exclusive,
            intervals=[i for i in intervals if i.start_date <= end_date_exclusive],
        )

    def credits_through(periods: list[EarningPeriod], end_date_exclusive: date) -> int:
        earning_days = sum(p.days_through(end_date_exclusive) for p in periods)
        return credit_rate.rounding.apply(earning_days * rate_per_day)

    # The periods and forfeitures through last_synced_date say on which day, if any,
    # the term was covered; the ledger is then counted again through that day.
    full_periods, _, _ = periods_through(last_synced_date)
    covered_on = _day_term_is_covered(
        start_date=start_date,
        end_date_exclusive=last_synced_date,
        term_days=term_days,
        credits_through=lambda d: credits_through(full_periods, d),
        forfeitures=_apply_forfeitures(
            forfeitures=forfeitures,
            credits_through=lambda d: credits_through(full_periods, d),
        ),
    )
    end_date_exclusive = last_synced_date if covered_on is None else covered_on
    periods, last_earning_start_date, period_values = periods_through(
        end_date_exclusive
    )

    earned_days = tracked_sum(period_values, f"{sentence_id}.earning_days")
    credits_earned = earned_days.derive(
        new_value=credits_through(periods, end_date_exclusive),
        label=f"{sentence_id}.credits_earned",
        formula=(
            f"{earned_days.value} days × {credit_rate.rate_description}, "
            f"{credit_rate.rounding.description} = "
            f"{credits_through(periods, end_date_exclusive)}"
        ),
        rule_name=credit_rate.name,
    )

    applied = _apply_forfeitures(
        forfeitures=forfeitures,
        credits_through=lambda d: credits_through(periods, d),
    )
    forfeiture_values: list[TrackedValue[int]] = []
    earlier_forfeited = 0
    for applied_forfeiture in applied:
        forfeiture = applied_forfeiture.forfeiture
        credits_on_date = applied_forfeiture.credits_on_date
        days_taken = applied_forfeiture.days_taken
        held_that_day = (
            f"{credits_on_date} credits held that day"
            if earlier_forfeited == 0
            else (
                f"{max(0, credits_on_date + earlier_forfeited)} credits earned by "
                f"then - {earlier_forfeited} already forfeited = {credits_on_date} "
                f"held that day"
            )
        )
        if forfeiture.is_mandatory:
            formula = (
                f"{forfeiture.days} forfeited on {forfeiture.date}, mandatory, "
                f"{held_that_day}; {applied_forfeiture.days_carried} carried "
                f"against later credits = {days_taken}"
            )
        else:
            formula = (
                f"min({forfeiture.days} forfeited on {forfeiture.date}, "
                f"{held_that_day}) = {days_taken}"
            )
        forfeiture_values.append(
            TrackedValue(
                value=days_taken,
                label=f"{sentence_id}.forfeiture.{forfeiture.source_id}",
                sources=(credits_earned, *forfeiture_values),
                formula=formula,
            )
        )
        earlier_forfeited += days_taken
    forfeited = tracked_sum(forfeiture_values, f"{sentence_id}.credits_forfeited")
    held = credits_earned.value - forfeited.value
    # Credits past the term are not earned: on the day the term is covered the
    # balance is at most the days the term still needed.
    days_short_of_term = max(0, term_days - (end_date_exclusive - start_date).days)
    balance = max(0, min(held, days_short_of_term)) if covered_on is not None else held
    balance_formula = (
        f"{credits_earned.value} earned - {forfeited.value} forfeited = {held}"
    )
    if balance < held:
        balance_formula += (
            f", capped at the {days_short_of_term} days left of the term on "
            f"{end_date_exclusive - timedelta(days=1)}"
        )
    elif balance > held:
        balance_formula += (
            f", the {-held} still owed dropped since the days served covered the "
            f"term on {end_date_exclusive - timedelta(days=1)}"
        )
    balance_days = credits_earned.derive(
        new_value=balance,
        label=f"{sentence_id}.credit_balance_days",
        formula=balance_formula,
        other_sources=[forfeited],
    )
    return CreditLedger(
        earning_periods=periods,
        last_earning_start_date=last_earning_start_date,
        end_date_exclusive=end_date_exclusive,
        forfeitures=applied,
        balance_days=balance_days,
        credits_carried=credit_rate.rounding.carried(earned_days.value * rate_per_day),
    )


def _apply_forfeitures(
    *,
    forfeitures: Sequence[CreditForfeiture],
    credits_through: Callable[[date], int],
) -> list[AppliedForfeiture]:
    """Returns the forfeitures in date order with the credits each took.

    A forfeiture is dated to its violation, not to the hearing that later
    imposed it. It takes the credits held on that day, the violation day
    itself counted as earned and earlier forfeitures already taken off. A
    mandatory forfeiture takes its full days, and what the credits held cannot
    cover carries forward against later credits, as ADCRR's Time Computation
    Unit confirmed; any other forfeiture drops the rest. On one day the
    ordinary forfeitures take the credits held before a mandatory one takes
    its full days, so the day's total does not depend on the order the records
    came in.
    """
    applied: list[AppliedForfeiture] = []
    taken_so_far = 0
    for forfeiture in sorted(
        forfeitures, key=lambda f: (f.date, f.is_mandatory, f.source_id)
    ):
        credits_on_date = max(
            0, credits_through(forfeiture.date + timedelta(days=1)) - taken_so_far
        )
        days_taken = (
            forfeiture.days
            if forfeiture.is_mandatory
            else min(forfeiture.days, credits_on_date)
        )
        taken_so_far += days_taken
        applied.append(
            AppliedForfeiture(
                forfeiture=forfeiture,
                credits_on_date=credits_on_date,
                days_taken=days_taken,
            )
        )
    return applied


def _day_term_is_covered(
    *,
    start_date: date,
    end_date_exclusive: date,
    term_days: int,
    credits_through: Callable[[date], int],
    forfeitures: Sequence[AppliedForfeiture],
) -> date | None:
    """Returns the day after the first day on which the days served since
    start_date plus the credits held reach term_days, or None when no day
    before end_date_exclusive does. Credits still owed count as none held, so
    the days served alone cover the term at the latest on its last day."""
    forfeited = 0
    next_forfeiture = 0
    for served in range(1, (end_date_exclusive - start_date).days + 1):
        day_after = start_date + timedelta(days=served)
        while (
            next_forfeiture < len(forfeitures)
            and forfeitures[next_forfeiture].forfeiture.date < day_after
        ):
            forfeited += forfeitures[next_forfeiture].days_taken
            next_forfeiture += 1
        if served + max(0, credits_through(day_after) - forfeited) >= term_days:
            return day_after
    return None


def _non_earning_intervals(
    *,
    sentence_id: str,
    start_date: date,
    last_synced_date: date,
    earning_delay: EarningDelay | None,
    earning_stops: Sequence[EarningStop],
    earning_stops_rule: EarningStopsRule | None,
) -> list[_NonEarningInterval]:
    """Returns the delay, if any, and then the stops in the order they took
    effect, raising if a stop is not the sentence's, is of a kind the regime
    does not accept, or did not take effect between the sentence's start date
    and last_synced_date."""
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
                is_concurrent=False,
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
        if stop.start_date > last_synced_date:
            raise ValueError(
                f"Earning stop [{stop.source_id}] on sentence [{sentence_id}] starts "
                f"[{stop.start_date}], after the date credits are counted through "
                f"[{last_synced_date}]."
            )
    intervals.extend(
        _NonEarningInterval(
            start_date=stop.start_date,
            days=stop.days,
            is_concurrent=stop.is_concurrent,
            description=(
                f"{stop.kind.value} [{stop.source_id}] for {stop.days} days"
                + (", concurrent" if stop.is_concurrent else "")
            ),
        )
        # A concurrent stop heard the same day as a plain one sorts after it, so
        # it overlaps that stop instead of making it wait.
        for stop in sorted(
            earning_stops, key=lambda s: (s.start_date, s.is_concurrent, s.source_id)
        )
    )
    return intervals


def _earning_periods(
    *,
    sentence_id: str,
    start_date: date,
    end_date_exclusive: date,
    intervals: list[_NonEarningInterval],
) -> tuple[list[EarningPeriod], date, list[TrackedValue[int]]]:
    """Returns the earning periods the intervals cut start_date up to
    end_date_exclusive into, the day earning last resumed, and each period's days as
    a tracked value naming the interval that ended it.

    Each interval ends the open period on its start date and earning resumes
    once the interval ends. An interval that starts while an earlier one is
    still running leaves an empty period: it waits and serves its days after
    the earlier one, unless it is concurrent, in which case it starts on its
    own date and the days the two share count once.
    """
    periods: list[EarningPeriod] = []
    period_values: list[TrackedValue[int]] = []
    period_start = start_date
    for interval in intervals:
        interval_start = (
            interval.start_date
            if interval.is_concurrent
            else max(interval.start_date, period_start)
        )
        period_end = max(interval_start, period_start)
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
        period_start = max(period_start, interval_start + timedelta(days=interval.days))
    final_period = EarningPeriod(
        start_date=period_start,
        end_date_exclusive=max(period_start, end_date_exclusive),
    )
    periods.append(final_period)
    period_values.append(
        TrackedValue(
            value=final_period.days,
            label=f"{sentence_id}.earning_period_{len(periods)}",
            formula=(
                f"{final_period.start_date} to {end_date_exclusive} = "
                f"{final_period.days} days"
            ),
        )
    )
    return periods, period_start, period_values
