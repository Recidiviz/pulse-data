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
"""Computes how a law regime shortens a single sentence's terms.

For example, under a regime whose term_multipliers give a 0.65 multiplier and flat
conversion (365 days per year), a sentence S1 with a 2 year min term, a 5 year max
term, and 30 days of jail credit is adjusted to:

    original_min_days: 730    adjusted_min_days: 444  (int(730 * 0.65) - 30)
    original_max_days: 1825   adjusted_max_days: 1156 (int(1825 * 0.65) - 30)

Under a regime whose credit_rates earn 20 days per 30-day month, the same sentence's
max term is instead reduced by the credits earned month by month while it is
served:

    original_max_days: 1825   adjusted_max_days: 1065

The 30 days of jail credit earn int(30 / 30 * 20) = 20 days of credit, leaving
1825 - 30 - 20 = 1775 days to cover. Each 30-day month served covers 50 of them
(30 served plus 20 credit), so 35 months cover 1750 and serve 1050 days. The last
25 days take 15 more days of serving, which earn a prorated 15 / 30 * 20 = 10 days
of credit, for 1050 + 15 = 1065 days served.

Under a regime whose credit_rates earn 1 day for every 6 days served (unit DAY),
credits accrue on every day rather than month by month, so the same sentence's
max term is served in ceil(1790 / (1 + 1/6)) = 1535 days: the 30 days of jail
credit earn 30 / 6 = 5 days of credit, leaving 1825 - 30 - 5 = 1790 days to
cover, and each day served covers 1 + 1/6 of them.
"""

import calendar
import math
from datetime import date, timedelta
from fractions import Fraction

import attr
from dateutil.relativedelta import relativedelta

from recidiviz.common import attr_validators
from recidiviz.sentence_calculator.engine.earned_credits import select_earned_credits
from recidiviz.sentence_calculator.engine.ledger import credit_ledger
from recidiviz.sentence_calculator.engine.rule_engine import RuleEngine
from recidiviz.sentence_calculator.models.inputs import (
    DisciplineRecords,
    EarnedCreditHistory,
    Sentence,
    Term,
    TermType,
)
from recidiviz.sentence_calculator.models.outputs import (
    ProjectedCreditRate,
    TermMultiplier,
    TrackedSentenceAdjustment,
)
from recidiviz.sentence_calculator.models.rules import (
    MONTHS_PER_YEAR,
    CreditRateRule,
    CreditRateUnit,
    CreditRounding,
    LawRegime,
    credit_rate_description,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue
from recidiviz.utils.types import assert_type

# Labels naming which of a sentence's two terms is being calculated. They are
# interpolated into TrackedValue labels, e.g. S1.adjusted_min_days.
# TODO(NV-48): Term types should be state-specific and these labels should probably
# be included in the state metadata.
MIN_TERM_LABEL = "min"
MAX_TERM_LABEL = "max"


def _term_parts(
    term: Term, label: str
) -> tuple[TrackedValue[int], TrackedValue[int], TrackedValue[int]]:
    """Returns term's years, months, and days as inputs labeled under label."""
    return (
        TrackedValue.input(term.years, f"{label}.years"),
        TrackedValue.input(term.months, f"{label}.months"),
        TrackedValue.input(term.days, f"{label}.days"),
    )


def _shift_date_by_term(start_date: date, term: Term, *, direction: int) -> date:
    """Returns start_date moved forward (direction 1) or back (direction -1) by term,
    applying the days, then the months, then the years as three separate steps.

    This is the order Nevada's OSM uses (it adds days, then months, then years) and
    it differs from relativedelta(years=..., months=..., days=...), which adds
    years and months together before the days. The order matters because a month
    step clamps to the last day of a short month. For example, 2020-01-30 plus 1
    month 2 days is 2020-03-01 here (Jan 30 + 2 days = Feb 1, + 1 month = Mar 1),
    but 2020-03-02 with a single relativedelta (Jan 30 + 1 month = Feb 29, + 2 days
    = Mar 2).

    This is slightly more complicated than directly subtracting a relativedelta with
    years, months, and days set, but when it differs in length it's likely to be a day
    shorter.
    """
    shifted = start_date + timedelta(days=direction * term.days)
    shifted += relativedelta(months=direction * term.months)
    shifted += relativedelta(years=direction * term.years)
    return shifted


def _term_to_days(
    *, term: Term, label: str, start_date: TrackedValue[date], regime: LawRegime
) -> TrackedValue[int]:
    """Returns the number of days a term spans, converted the way the regime says.

    With calendar conversion, the term spans the real days from start_date, so a
    one year term starting 2024-01-01 is 366 days (because 2024 is a leap year with
    366 days). The term's days, months and years are added to start_date in that
    order, as OSM does (see _shift_date_by_term). Otherwise it is
    years * regime.days_per_year + months * regime.days_per_month + days,
    with each product truncated to an int, or with the months read from the
    regime's months_to_days table when it has one.

    Args:
        term: The term to convert.
        label: Label for the resulting TrackedValue, e.g. S1.original_max_days.
        start_date: The date the term starts counting from, used for calendar
            conversion. For a sentence's min and max terms this is its RETRO date.
        regime: The regime whose conversion settings apply.
    """
    years, months, days = _term_parts(term, label)

    if regime.use_calendar_term_conversion:
        end_date = _shift_date_by_term(start_date.value, term, direction=1)
        total = (end_date - start_date.value).days
        return TrackedValue(
            value=total,
            label=label,
            sources=(years, months, days, start_date),
            formula=(
                f"{start_date.value} + {term.years}y {term.months}m {term.days}d = "
                f"{end_date} ({total} days)"
            ),
        )

    year_days = int(term.years * regime.days_per_year)
    if regime.months_to_days is None:
        month_days = int(term.months * regime.days_per_month)
        month_formula = f"{term.months}m × {regime.days_per_month}"
    else:
        month_days = months_to_days_by_table(term.months, regime.months_to_days)
        month_formula = f"{term.months}m by table ({month_days})"
    total = year_days + month_days + term.days
    return TrackedValue(
        value=total,
        label=label,
        sources=(years, months, days),
        formula=(
            f"{term.years}y × {regime.days_per_year} + {month_formula} + "
            f"{term.days}d = {total} days"
        ),
    )


def months_to_days_by_table(months: int, months_to_days: list[int]) -> int:
    """Returns the number of days in months, computed from a regime's
    months_to_days table, which gives the days in 1 through 12 months. Each whole
    year of months counts as the 12-month entry, so 18 months is the 12-month
    entry plus the 6-month entry."""
    whole_years, remaining_months = divmod(months, MONTHS_PER_YEAR)
    days = whole_years * months_to_days[-1]
    if remaining_months:
        days += months_to_days[remaining_months - 1]
    return days


def term_to_days_by_table(*, term: Term, months_to_days: list[int]) -> int:
    """Returns the days in term by a regime's months_to_days table, as a
    state's day-count chart counts a term: the years and months by the table,
    plus the term's days."""
    return (
        months_to_days_by_table(
            term.years * MONTHS_PER_YEAR + term.months, months_to_days
        )
        + term.days
    )


def _jail_credit_to_days(
    *, term: Term, label: str, start_date: TrackedValue[date], regime: LawRegime
) -> TrackedValue[int]:
    """Returns the number of days of jail credit term spans. Jail credit is time
    served before the sentence starts, so with calendar conversion it counts back
    from start_date: one month of jail credit on a sentence starting 2024-03-01 is
    the 29 days of February 2024, subtracting days, then months, then years. Otherwise
    it converts as _term_to_days does."""
    if not regime.use_calendar_term_conversion:
        return _term_to_days(
            term=term, label=label, start_date=start_date, regime=regime
        )
    years, months, days = _term_parts(term, label)
    credit_start_date = _shift_date_by_term(start_date.value, term, direction=-1)
    total = (start_date.value - credit_start_date).days
    return TrackedValue(
        value=total,
        label=label,
        sources=(years, months, days, start_date),
        formula=(
            f"{start_date.value} - {term.years}y {term.months}m {term.days}d = "
            f"{credit_start_date} ({total} days)"
        ),
    )


def _retro_date(
    *, start_date: TrackedValue[date], jail_credit: TrackedValue[int], label: str
) -> TrackedValue[date]:
    """Returns the RETRO date, start_date minus the days of jail credit: the day
    the person began serving time that counts toward the sentence."""
    retro_date = start_date.value - timedelta(days=jail_credit.value)
    return start_date.derive(
        new_value=retro_date,
        label=label,
        formula=f"{start_date.value} - {jail_credit.value} days = {retro_date}",
        other_sources=[jail_credit],
    )


def calculate_sentence_adjustment(
    *,
    sentence: Sentence,
    start_date: TrackedValue[date],
    engine: RuleEngine,
    last_synced_date: date,
    discipline_records: DisciplineRecords,
    earned_credit_history: EarnedCreditHistory | None,
) -> TrackedSentenceAdjustment:
    """Returns sentence's original and adjusted terms in days.

    Jail credit comes off both terms in use today. (This might change as we have
    more terms than MIN and MAX.) Only a root sentence's jail credit counts. A
    consecutive sentence's jail credit is ignored, since NDOC posts it as a CS_JC
    earned credit instead, which the regime's earned_credits rules apply. The
    regime's reduction, from its credit_rates or its term_multipliers, comes off
    each term that the matching rule's applies_to lists for the sentence.

    With calendar conversion, the min and max terms count from the RETRO date,
    the start date minus jail credit. A one year term starting 2024-03-15 with
    30 days of jail credit counts from 2024-02-14, so it spans February 29 and
    is 366 days. This might change as we generalize beyond NV.

    The adjusted days this function returns are not modified by a -1, so e.g.
    adding a sentence that 365 days after adjustments to a start date of 01/01/2023
    would give a result of 01/01/2024 (2023 is not a leap year).
    States that for whom a year sentence should end on the day prior (e.g. a one
    year sentence starting 01/01/2023 ends 12/31/2023) add this in the formulas in
    their YAML rules; this result is then consumed in those formulas.

    The credits a sentence holds on last_synced_date come off its terms, read from
    the records the state keeps. A regime with earning_stops reads a ledger
    over its credit rate, the sentence's earning delay, and the sentence's
    stops and forfeitures from discipline_records, counted from the RETRO date
    so the jail credit time earns at the rate and ended on the day the max term
    is covered, and projects the rate over the days after the ledger's last
    earning day; a sentence that has not started
    by last_synced_date and has no records projects every credit from its start.
    Discipline records against a sentence whose regime declares no
    earning_stops are an error. Otherwise, with an earned credit history, the
    recorded credits that apply reduce the terms: under credit_rates they stand
    in for the credits on the jail credit time and on the days served through
    last_synced_date, and the regime projects credits only for the days after it;
    under term_multipliers they come off the terms after the multiplier.
    Without a history, every credit is projected from the sentence start.

    Args:
        sentence: The sentence to adjust.
        start_date: The date the sentence starts, used for calendar conversion,
            tracked back to the values it was computed from.
        engine: Rule engine for the regime that governs the sentence.
        last_synced_date: The day credits held so far are counted through.
        discipline_records: The sanctions and forfeitures the state recorded,
            from which the sentence's own are taken.
        earned_credit_history: The credits the state has recorded for the person,
            or None to project every credit from the sentence start, jail credit
            time included. An empty history is not the same as None; it projects
            no credits through its current_date.
    """
    regime = engine.regime
    sentence_id = sentence.sentence_id
    # TODO(NV-73): Check that a consecutive sentence with jail credit has a CS_JC
    # credit in the earned credit history.
    sentence_stops = discipline_records.earning_stops_for(sentence_id)
    sentence_forfeitures = discipline_records.forfeitures_for(sentence_id)
    if regime.earning_stops is None and (sentence_stops or sentence_forfeitures):
        raise ValueError(
            f"Sentence [{sentence_id}] has earning stops or forfeitures recorded, "
            f"but regime [{regime.name}] declares no earning_stops block to count "
            f"them under."
        )
    jail_credit = _jail_credit_to_days(
        term=Term() if sentence.parent_sentence_id else sentence.initial_time_served,
        label=f"{sentence_id}.jail_credit",
        start_date=start_date,
        regime=regime,
    )
    retro_date = _retro_date(
        start_date=start_date,
        jail_credit=jail_credit,
        label=f"{sentence_id}.retro_date",
    )
    original_min_days = _term_to_days(
        term=sentence.min_term,
        label=f"{sentence_id}.original_min_days",
        start_date=retro_date,
        regime=regime,
    )
    original_max_days = _term_to_days(
        term=sentence.max_term,
        label=f"{sentence_id}.original_max_days",
        start_date=retro_date,
        regime=regime,
    )

    if regime.credit_rates:
        credit_rate = engine.get_credit_rate(sentence)
        applied_credits = None
        recorded_min_credits = None
        recorded_max_credits = None
        # TODO(OBT-58462): Apply the regime's earning delay when every credit is
        # projected from the start. Today a delay reaches only the ledger.
        if regime.earning_stops is not None and (
            last_synced_date > start_date.value
            or sentence_stops
            or sentence_forfeitures
        ):
            ledger = credit_ledger(
                sentence_id=sentence_id,
                start_date=retro_date.value,
                last_synced_date=last_synced_date,
                term_days=original_max_days.value,
                credit_rate=assert_type(
                    engine.get_credit_rate_rule(sentence), CreditRateRule
                ),
                earning_delay=engine.get_earning_delay(
                    sentence=sentence,
                    start_date=start_date,
                    sentence_length_days=original_max_days,
                ),
                earning_stops=sentence_stops,
                forfeitures=sentence_forfeitures,
                earning_stops_rule=regime.earning_stops,
            )
            # The ledger counts the days before the day earning resumes; the
            # recorded credits count the days through their date. A balance
            # below zero is a shortfall the later credits fill before any
            # counts, not days added to the term, so it is carried, and the
            # credits that come off the term are none.
            balance = ledger.balance_days.value
            credits_held = (
                ledger.balance_days
                if balance >= 0
                else ledger.balance_days.derive(
                    new_value=0,
                    label=f"{sentence_id}.credits_held",
                    formula=(
                        f"max(0, {balance}) = 0; the {-balance} still owed come "
                        f"out of the credits earned after the ledger"
                    ),
                )
            )
            ledger_credits = _RecordedCredits(
                through_date=max(
                    ledger.last_earning_start_date, ledger.end_date_exclusive
                )
                - timedelta(days=1),
                credit_days=credits_held,
                credits_carried=ledger.credits_carried + min(0, balance),
            )
            if TermType.MIN_TERM in credit_rate.reduced_terms:
                recorded_min_credits = ledger_credits
            if TermType.MAX_TERM in credit_rate.reduced_terms:
                recorded_max_credits = ledger_credits
        elif earned_credit_history is not None:
            # The record carries whole credits only, so the projection past its
            # current date starts with no fraction carried. A rate that rounds
            # half up would then land a day late, with nothing to flag it.
            if credit_rate.rounding is not CreditRounding.DOWN:
                rate_description = credit_rate_description(
                    rate=credit_rate.rate.value,
                    per_unit=credit_rate.per_unit,
                    unit=credit_rate.unit,
                )
                raise ValueError(
                    f"Sentence [{sentence_id}] has an earned credit record and a "
                    f"credit rate [{rate_description}] that rounds "
                    f"[{credit_rate.rounding.value}]. A credit record carries no "
                    f"fraction of a credit, so only [{CreditRounding.DOWN.value}] "
                    f"is supported with one."
                )
            # TODO(NV-116): max_term_days_to_cover ignores the credit cap. When the
            # cap binds the max term, the sentence ends later than
            # select_earned_credits assumes, so it rejects credits whose date ranges
            # start after that assumed end, though the sentence is still active.
            applied_credits = select_earned_credits(
                sentence=sentence,
                start_date=start_date,
                retro_date=retro_date,
                max_term_days_to_cover=original_max_days.derive(
                    new_value=original_max_days.value - jail_credit.value,
                    label=f"{sentence_id}.max_days_before_earned_credits",
                    formula=(
                        f"{original_max_days.value} - {jail_credit.value} = "
                        f"{original_max_days.value - jail_credit.value}"
                    ),
                    other_sources=[jail_credit],
                ),
                earned_credit_history=earned_credit_history,
                engine=engine,
            )
            recorded_min_credits = _RecordedCredits(
                through_date=earned_credit_history.current_date,
                credit_days=applied_credits.days_for_term(TermType.MIN_TERM),
                credits_carried=Fraction(0),
            )
            recorded_max_credits = _RecordedCredits(
                through_date=earned_credit_history.current_date,
                credit_days=applied_credits.days_for_term(TermType.MAX_TERM),
                credits_carried=Fraction(0),
            )
        adjusted_min_days, _ = _apply_credit_rate(
            sentence=sentence,
            start_date=start_date.value,
            engine=engine,
            original_days=original_min_days,
            jail_credit=jail_credit,
            credit_rate=credit_rate,
            recorded_credits=recorded_min_credits,
            term=TermType.MIN_TERM,
            term_label=MIN_TERM_LABEL,
        )
        adjusted_max_days, max_term_reduction_days = _apply_credit_rate(
            sentence=sentence,
            start_date=start_date.value,
            engine=engine,
            original_days=original_max_days,
            jail_credit=jail_credit,
            credit_rate=credit_rate,
            recorded_credits=recorded_max_credits,
            term=TermType.MAX_TERM,
            term_label=MAX_TERM_LABEL,
        )
        return TrackedSentenceAdjustment(
            sentence_id=sentence_id,
            original_min_days=original_min_days,
            original_max_days=original_max_days,
            adjusted_min_days=adjusted_min_days,
            adjusted_max_days=adjusted_max_days,
            max_term_reduction_days=max_term_reduction_days,
            term_multiplier=None,
            credit_rate=credit_rate,
            jail_credit=jail_credit,
            retro_date=retro_date,
            earned_credits=applied_credits,
        )

    term_multiplier = engine.get_term_multiplier(sentence)
    adjusted_min_days, min_term_reduction_days = _apply_term_multiplier(
        sentence_id=sentence_id,
        original_days=original_min_days,
        jail_credit=jail_credit,
        term_multiplier=term_multiplier,
        term=TermType.MIN_TERM,
        term_label=MIN_TERM_LABEL,
    )
    adjusted_max_days, max_term_reduction_days = _apply_term_multiplier(
        sentence_id=sentence_id,
        original_days=original_max_days,
        jail_credit=jail_credit,
        term_multiplier=term_multiplier,
        term=TermType.MAX_TERM,
        term_label=MAX_TERM_LABEL,
    )
    applied_credits = None
    if earned_credit_history is not None:
        applied_credits = select_earned_credits(
            sentence=sentence,
            start_date=start_date,
            retro_date=retro_date,
            max_term_days_to_cover=adjusted_max_days,
            earned_credit_history=earned_credit_history,
            engine=engine,
        )
        adjusted_min_days, _ = _subtract_recorded_credits(
            sentence_id=sentence_id,
            adjusted_days=adjusted_min_days,
            reduction_days=min_term_reduction_days,
            recorded_credit_days=applied_credits.days_for_term(TermType.MIN_TERM),
            term_label=MIN_TERM_LABEL,
        )
        adjusted_max_days, max_term_reduction_days = _subtract_recorded_credits(
            sentence_id=sentence_id,
            adjusted_days=adjusted_max_days,
            reduction_days=max_term_reduction_days,
            recorded_credit_days=applied_credits.days_for_term(TermType.MAX_TERM),
            term_label=MAX_TERM_LABEL,
        )
    return TrackedSentenceAdjustment(
        sentence_id=sentence_id,
        original_min_days=original_min_days,
        original_max_days=original_max_days,
        adjusted_min_days=adjusted_min_days,
        adjusted_max_days=adjusted_max_days,
        max_term_reduction_days=max_term_reduction_days,
        term_multiplier=term_multiplier,
        credit_rate=None,
        jail_credit=jail_credit,
        retro_date=retro_date,
        earned_credits=applied_credits,
    )


@attr.define(frozen=True, kw_only=True)
class _RecordedCredits:
    """The credits the state recorded through a date that come off one term."""

    through_date: date = attr.ib(validator=attr_validators.is_date)
    """The last day the recorded credits cover. Credits for the days after it are
    projected."""

    credit_days: TrackedValue[int] = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    """Days the recorded credits take off the term."""

    credits_carried: Fraction = attr.ib(validator=attr.validators.instance_of(Fraction))
    """The part of a credit the days served have earned but not yet turned into
    a whole day, which the days after through_date add to, less the whole
    credits a mandatory forfeiture's shortfall still owes, which those days
    earn back before any credit counts. Zero for credits a state records as
    whole days."""


def _subtract_recorded_credits(
    *,
    sentence_id: str,
    adjusted_days: TrackedValue[int],
    reduction_days: TrackedValue[int],
    recorded_credit_days: TrackedValue[int],
    term_label: str,
) -> tuple[TrackedValue[int], TrackedValue[int]]:
    """Returns the term after the recorded credits come off, and the days the
    regime's reduction took off it, which count the recorded credits too."""
    adjusted = max(0, adjusted_days.value - recorded_credit_days.value)
    return (
        adjusted_days.derive(
            new_value=adjusted,
            label=f"{sentence_id}.adjusted_{term_label}_days",
            formula=(
                f"max(0, {adjusted_days.value} - {recorded_credit_days.value}) = "
                f"{adjusted}"
            ),
            other_sources=[recorded_credit_days],
        ),
        reduction_days.derive(
            new_value=reduction_days.value + recorded_credit_days.value,
            label=f"{sentence_id}.{term_label}_term_reduction_days",
            formula=(
                f"{reduction_days.value} + {recorded_credit_days.value} recorded "
                f"credit days"
            ),
            other_sources=[recorded_credit_days],
        ),
    )


def _subtract_jail_credit_only(
    *,
    sentence_id: str,
    original_days: TrackedValue[int],
    jail_credit: TrackedValue[int],
    unapplied_reduction: TrackedValue[float],
    term_label: str,
) -> tuple[TrackedValue[int], TrackedValue[int]]:
    """Returns a tuple where the first item is the term after subtracting only jail
    credit, and the second is 0 days -- which is the amount that jail credit is
    reduced by whatever reduction the regime uses. This form satisfies the expectation
    of callers, who get the form [reduced term, days reduced] from other sources.
    unapplied_reduction is the regime's multiplier/credit rate, which says why the
    isn't used on the jail credits but is cited in the explanation of the credits not
    being reduced."""
    adjusted = max(0, original_days.value - jail_credit.value)
    return (
        original_days.derive(
            new_value=adjusted,
            label=f"{sentence_id}.adjusted_{term_label}_days",
            formula=(
                f"max(0, {original_days.value} - {jail_credit.value}) = "
                f"{adjusted} ({unapplied_reduction.label} not applied)"
            ),
            other_sources=[unapplied_reduction, jail_credit],
        ),
        TrackedValue(
            value=0,
            label=f"{sentence_id}.{term_label}_term_reduction_days",
            sources=(unapplied_reduction,),
            formula=f"0 ({unapplied_reduction.label} not applied)",
        ),
    )


def _apply_term_multiplier(
    *,
    sentence_id: str,
    original_days: TrackedValue[int],
    jail_credit: TrackedValue[int],
    term_multiplier: TermMultiplier,
    term: TermType,
    term_label: str,
) -> tuple[TrackedValue[int], TrackedValue[int]]:
    """Returns the term after subtracting jail credit and multiplying by the
    multiplier, if appropriate, and the days the multiplier took off the term.
    Those days count in full even when jail credit covers the rest of the term,
    and are 0 when the multiplier doesn't reduce the term. The derivation trees
    keep the multiplier in the formula, so they say why the reduction does or
    doesn't reach the term."""
    multiplier = term_multiplier.multiplier
    if term not in term_multiplier.reduced_terms:
        return _subtract_jail_credit_only(
            sentence_id=sentence_id,
            original_days=original_days,
            jail_credit=jail_credit,
            unapplied_reduction=multiplier,
            term_label=term_label,
        )
    # Fraction keeps the product exact; with floats, 90 days × 0.7 truncates to 62.
    # TODO(NV-9): OSM rounds credits up to a whole day. Truncating the reduced term
    # rounds the reduction up too, but confirm that's how NDOC wants to apply a term
    # multiplier.
    reduced_days = int(Fraction(original_days.value) * _to_fraction(multiplier.value))
    adjusted = max(0, reduced_days - jail_credit.value)
    reduction_days = original_days.value - reduced_days
    return (
        original_days.derive(
            new_value=adjusted,
            label=f"{sentence_id}.adjusted_{term_label}_days",
            formula=(
                f"max(0, int({original_days.value} × {multiplier.value}) - "
                f"{jail_credit.value}) = {adjusted}"
            ),
            other_sources=[multiplier, jail_credit],
        ),
        original_days.derive(
            new_value=reduction_days,
            label=f"{sentence_id}.{term_label}_term_reduction_days",
            formula=(
                f"{original_days.value} - int({original_days.value} × "
                f"{multiplier.value}) = {reduction_days}"
            ),
            other_sources=[multiplier],
        ),
    )


def _apply_credit_rate(
    *,
    sentence: Sentence,
    start_date: date,
    engine: RuleEngine,
    original_days: TrackedValue[int],
    jail_credit: TrackedValue[int],
    credit_rate: ProjectedCreditRate,
    recorded_credits: _RecordedCredits | None,
    term: TermType,
    term_label: str,
) -> tuple[TrackedValue[int], TrackedValue[int]]:
    """Returns the days served from start_date until the term is complete, after
    jail credit and the credits projected by credit_rate are applied. When 'term'
    isn't one of credit_rate's reduced_terms, it returns the term minus only jail
    credit, and 0 credits.

    Credits accrue on the jail credit time first:

    Under a MONTH rate they accrue at the regime's days_per_month, then month by
    month while the term is served: each whole month earns the rate, and a
    partial month earns credit prorated by the share of it served. Under
    calendar term conversion the months are calendar months, so the first and
    last months are partial.

    Under a DAY rate every day served, jail credit included, earns rate / per_unit
    days of credit, so the term is complete once the days left after jail credit
    divided by 1 + rate / per_unit are served, rounded up to a whole day.

    The total is capped if the regime's CREDIT_CAP rule binds this term.

    With recorded_credits, the credits already earned come off the term instead.
    They stand in for the credits on the jail credit time and on the days served
    through their through_date, and credit_rate projects credits only for the days
    after it. The cap applies to the recorded and projected credits together.
    Recorded credits come off the term even when credit_rate doesn't reduce it,
    since the regime's earned credit rules decide that.
    """
    tracked_rate = credit_rate.rate
    if term not in credit_rate.reduced_terms:
        jail_only_days, jail_only_reduction = _subtract_jail_credit_only(
            sentence_id=sentence.sentence_id,
            original_days=original_days,
            jail_credit=jail_credit,
            unapplied_reduction=tracked_rate,
            term_label=term_label,
        )
        if recorded_credits is None:
            return jail_only_days, jail_only_reduction
        return _subtract_recorded_credits(
            sentence_id=sentence.sentence_id,
            adjusted_days=jail_only_days,
            reduction_days=jail_only_reduction,
            recorded_credit_days=recorded_credits.credit_days,
            term_label=term_label,
        )
    rate_description = credit_rate_description(
        rate=tracked_rate.value, per_unit=credit_rate.per_unit, unit=credit_rate.unit
    )
    rate_per_unit = _to_fraction(tracked_rate.value) / credit_rate.per_unit
    credit_sources: tuple[TrackedValue[float], ...]
    # TODO(NV-115): Whether a calculation takes the credits recorded so far or
    # projects every credit from the sentence start depends only on whether the
    # caller passes a history. Let each state choose instead. Nevada keeps a credit
    # record, so it should never project credits backwards in time, while Arizona's
    # worksheets project credits on jail credit time and the time served so far.
    if recorded_credits is None:
        served_days, accrual = _days_served_projecting_every_credit(
            original_days=original_days.value,
            jail_credit_days=jail_credit.value,
            credit_rate=credit_rate,
            rate_per_unit=rate_per_unit,
            start_date=start_date,
            regime=engine.regime,
        )
        uncapped_credits_formula = (
            f"{rate_description}, earned on {jail_credit.value} days of jail credit "
            f"and {accrual}"
        )
        credit_sources = (original_days, tracked_rate, jail_credit)
    else:
        recorded_through_date = recorded_credits.through_date
        days_served_to_date = max(0, (recorded_through_date - start_date).days + 1)
        days_to_cover = (
            original_days.value
            - jail_credit.value
            - recorded_credits.credit_days.value
            - days_served_to_date
        )
        # TODO(NV-104): Ensure that there's never a gap for any credit between
        # when we stop projecting the credit and when it's actually posted --
        # otherwise someone's date might ping-pong around.
        projection_start_date = max(
            start_date, recorded_through_date + timedelta(days=1)
        )
        if days_to_cover <= 0:
            served_days = max(0, days_to_cover + days_served_to_date)
        else:
            served_days = days_served_to_date + _days_served_projecting_from(
                days_to_cover=days_to_cover,
                credit_rate=credit_rate,
                rate_per_unit=rate_per_unit,
                credits_carried=recorded_credits.credits_carried,
                start_date=projection_start_date,
                regime=engine.regime,
            )
        uncapped_credits_formula = (
            f"{recorded_credits.credit_days.value} recorded days through "
            f"{recorded_through_date}, then {rate_description}, earned "
            f"{_accrual_description(credit_rate.unit, projection_start_date)}"
        )
        credit_sources = (
            original_days,
            tracked_rate,
            jail_credit,
            recorded_credits.credit_days,
        )
    # Jail credit can be longer than the term, when someone arrives with more
    # jail credit than days to serve and is released right away. The term then
    # needs no projected credits, rather than negative ones. Projected credits are
    # never negative, so only recorded credits that add days to the term can take
    # the total below 0.
    min_credit_days = (
        0 if recorded_credits is None else min(0, recorded_credits.credit_days.value)
    )
    uncapped_credit_days = max(
        min_credit_days, original_days.value - jail_credit.value - served_days
    )
    uncapped_credits_formula = f"{uncapped_credits_formula} = {uncapped_credit_days}"
    credits_label = f"{sentence.sentence_id}.good_time_credits_{term_label}"

    credit_cap = engine.get_credit_cap(
        sentence=sentence, term=term, sentence_length_days=original_days
    )
    if credit_cap is None:
        good_time_credits = TrackedValue(
            value=uncapped_credit_days,
            label=credits_label,
            sources=credit_sources,
            formula=uncapped_credits_formula,
        )
    else:
        uncapped_credits = TrackedValue(
            value=uncapped_credit_days,
            label=f"{sentence.sentence_id}.uncapped_good_time_credits_{term_label}",
            sources=credit_sources,
            formula=uncapped_credits_formula,
        )
        max_credit_days = credit_cap.max_credit_days
        capped_credit_days = min(uncapped_credit_days, max_credit_days.value)
        good_time_credits = uncapped_credits.derive(
            new_value=capped_credit_days,
            label=credits_label,
            formula=(
                f"min({uncapped_credit_days}, {max_credit_days.value}) = "
                f"{capped_credit_days}"
            ),
            other_sources=[max_credit_days],
        )
    credit_days = good_time_credits.value
    adjusted = max(0, original_days.value - jail_credit.value - credit_days)
    return (
        original_days.derive(
            new_value=adjusted,
            label=f"{sentence.sentence_id}.adjusted_{term_label}_days",
            formula=(
                f"max(0, {original_days.value} - {jail_credit.value} - "
                f"{credit_days}) = {adjusted}"
            ),
            other_sources=[jail_credit, good_time_credits],
        ),
        good_time_credits,
    )


def _days_served_projecting_every_credit(
    *,
    original_days: int,
    jail_credit_days: int,
    credit_rate: ProjectedCreditRate,
    rate_per_unit: Fraction,
    start_date: date,
    regime: LawRegime,
) -> tuple[int, str]:
    """Returns how many days from start_date must be served to cover
    original_days when credit_rate projects every credit, jail credit time
    included, and how the credits accrue, for the calculation trace."""
    if credit_rate.unit is CreditRateUnit.DAY:
        return (
            _days_served_at_daily_rate(
                original_days=original_days,
                jail_credit_days=jail_credit_days,
                rate_per_day=rate_per_unit,
                rounding=credit_rate.rounding,
            ),
            _accrual_description(credit_rate.unit, start_date),
        )
    if credit_rate.unit is CreditRateUnit.MONTH:
        return (
            _days_served_at_monthly_rate(
                original_days=original_days,
                jail_credit_days=jail_credit_days,
                rate_per_month=rate_per_unit,
                start_date=start_date,
                regime=regime,
            ),
            _accrual_description(credit_rate.unit, start_date),
        )
    raise ValueError(f"Unexpected credit rate unit: [{credit_rate.unit}]")


def _days_served_projecting_from(
    *,
    days_to_cover: int,
    credit_rate: ProjectedCreditRate,
    rate_per_unit: Fraction,
    credits_carried: Fraction,
    start_date: date,
    regime: LawRegime,
) -> int:
    """Returns how many days from start_date must be served to cover
    days_to_cover when credit_rate projects credits only for those days, as when
    recorded credits cover the jail credit time and the days served so far.
    credits_carried is the part of a credit those recorded days earned but did
    not yet turn into a whole day, or below zero the credits they still owe."""
    if credit_rate.unit is CreditRateUnit.DAY:
        return _days_served_covering(
            days_to_cover=days_to_cover,
            rate_per_day=rate_per_unit,
            credits_carried=credits_carried,
        )
    if credit_rate.unit is CreditRateUnit.MONTH:
        return _days_served_while_earning_credits(
            days_to_cover=days_to_cover,
            start_date=start_date,
            rate=rate_per_unit,
            days_per_month=(
                None
                if regime.use_calendar_term_conversion
                else _to_fraction(regime.days_per_month)
            ),
        )
    raise ValueError(f"Unexpected credit rate unit: [{credit_rate.unit}]")


def _accrual_description(unit: CreditRateUnit, start_date: date) -> str:
    """Returns how credits at a rate of unit accrue from start_date, for the
    calculation trace, e.g. 'month by month from 2026-01-02'."""
    if unit is CreditRateUnit.DAY:
        return f"on every day served from {start_date}"
    if unit is CreditRateUnit.MONTH:
        return f"month by month from {start_date}"
    raise ValueError(f"Unexpected credit rate unit: [{unit}]")


def _days_served_at_daily_rate(
    *,
    original_days: int,
    jail_credit_days: int,
    rate_per_day: Fraction,
    rounding: CreditRounding,
) -> int:
    """Returns how many days must be served after the jail credit to cover
    original_days when every day served, jail credit included, earns
    rate_per_day days of credit: the days that cover the whole term, less the
    jail credit, and never fewer than zero."""
    served_with_jail_credit = _days_served_covering(
        days_to_cover=original_days,
        rate_per_day=rate_per_day,
        credits_carried=rounding.carried(Fraction(0)),
    )
    return max(0, served_with_jail_credit - jail_credit_days)


def _days_served_covering(
    *, days_to_cover: int, rate_per_day: Fraction, credits_carried: Fraction
) -> int:
    """Returns the fewest days that cover days_to_cover when every day served
    earns rate_per_day days of credit on top of credits_carried, the part of a
    credit already earned but not yet a whole day, or below zero the credits
    still owed: the first day on which the days served plus their whole
    credits reach days_to_cover. Credits owed are earned back before any
    counts, and never add days, so days_to_cover days always cover. At one
    credit per six days with nothing carried, a 100 day term takes 86 days."""
    if days_to_cover <= 0:
        return 0
    low, high = 0, days_to_cover
    while low < high:
        mid = (low + high) // 2
        credit_days = max(0, math.floor(credits_carried + mid * rate_per_day))
        if mid + credit_days >= days_to_cover:
            high = mid
        else:
            low = mid + 1
    return low


def _days_served_at_monthly_rate(
    *,
    original_days: int,
    jail_credit_days: int,
    rate_per_month: Fraction,
    start_date: date,
    regime: LawRegime,
) -> int:
    """Returns how many days from start_date must be served to cover
    original_days when each month served earns rate_per_month days of credit.
    The jail credit earns credit at the regime's days_per_month and comes off
    first with its credits."""
    # TODO(NV-61): Without an earned credit history, jail credit time still earns
    # credit at days_per_month. This is the only use of days_per_month under
    # calendar term conversion, so it goes away once every calculation has the
    # credits NDOC recorded.
    # TODO(NV-115): Technically NV should ALWAYS have a credit record and this branch
    # is never hit, but that will be fixed when we refactor so that a regime configures
    # whether it takes a credit record or not.
    jail_credit_credit_days = math.ceil(
        Fraction(jail_credit_days)
        / _to_fraction(regime.days_per_month)
        * rate_per_month
    )
    return _days_served_while_earning_credits(
        days_to_cover=original_days - jail_credit_days - jail_credit_credit_days,
        start_date=start_date,
        rate=rate_per_month,
        days_per_month=(
            None
            if regime.use_calendar_term_conversion
            else _to_fraction(regime.days_per_month)
        ),
    )


def _days_served_while_earning_credits(
    *,
    days_to_cover: int,
    start_date: date,
    rate: Fraction,
    days_per_month: Fraction | None,
) -> int:
    """Returns how many days starting at start_date must be served so that the
    total number of days served plus the projected credit (from serving those
    days) equals days_to_cover.

    With days_per_month, every month has that many days and earns rate days of
    credit. With None, months are calendar months, counted as in
    _days_served_through_calendar_months.

    Args:
        days_to_cover: Days of the term left after jail credit and its credits.
        start_date: The first day served.
        rate: Credit days earned per full month served.
        days_per_month: Days in every month, or None to count calendar months from
            start_date.
    """
    if days_to_cover <= 0:
        return 0
    if days_per_month is None:
        return _days_served_through_calendar_months(
            days_to_cover=days_to_cover, start_date=start_date, rate=rate
        )
    remaining = Fraction(days_to_cover)
    served_days = Fraction(0)
    while True:
        if remaining <= days_per_month + rate:
            return math.ceil(served_days + remaining / (1 + rate / days_per_month))
        remaining -= days_per_month + rate
        served_days += days_per_month


def _days_served_through_calendar_months(
    *, days_to_cover: int, start_date: date, rate: Fraction
) -> int:
    """Returns how many days starting at start_date must be served so that the
    total number of days served plus the projected credit (from serving those
    days) equals days_to_cover -- specifically for the case where credits accrue
    per whole calendar months,.

    Serving starts in a partial month unless start_date is the 1st, runs through
    whole calendar months, and ends in a partial month unless it ends on the last
    day of one. A whole month earns rate days of credit. A partial month earns
    rate times the share of the month served, rounded up to a whole day. The
    last month ends on the first day where the days served and the credit earned
    cover what is left.

    Args:
        days_to_cover: Days of the term left after jail credit and its credits.
        start_date: The first day served.
        rate: Credit days earned per whole month served.
    """
    remaining = Fraction(days_to_cover)
    served_days = 0
    first_served_day = start_date
    while True:
        days_in_month = calendar.monthrange(
            first_served_day.year, first_served_day.month
        )[1]
        days_available = days_in_month - first_served_day.day + 1
        days_and_credit_available = days_available + _month_credit(
            rate=rate, days_served=days_available, days_in_month=days_in_month
        )
        if remaining <= days_and_credit_available:
            return served_days + _days_to_cover_in_month(
                remaining=remaining,
                rate=rate,
                days_available=days_available,
                days_in_month=days_in_month,
            )
        remaining -= days_and_credit_available
        served_days += days_available
        first_served_day = date(
            first_served_day.year, first_served_day.month, 1
        ) + relativedelta(months=1)


def _days_to_cover_in_month(
    *, remaining: Fraction, rate: Fraction, days_available: int, days_in_month: int
) -> int:
    """Returns the fewest days of a month that cover 'remaining', accounting for the
    credits those days earn. days_available is the number of days until the end of the
    mont - equal to days_in_month if the start date is the first of the month.
    This should only be called when the 'remaining' days to cover is less than the
    available days to serve; it will raise otherwise.
    """
    for days_served in range(1, days_available + 1):
        credit = _month_credit(
            rate=rate, days_served=days_served, days_in_month=days_in_month
        )
        if days_served + credit >= remaining:
            return days_served
    raise ValueError(
        f"Serving all [{days_available}] available days of a [{days_in_month}]-day "
        f"month does not cover [{remaining}] days."
    )


def _month_credit(*, rate: Fraction, days_served: int, days_in_month: int) -> Fraction:
    """Returns the credit earned by serving days_served days of a month that has
    days_in_month days: equal to 'rate' for the whole month, otherwise the prorated
    credit rounded up to a whole day."""
    if days_served == days_in_month:
        return rate
    return Fraction(math.ceil(rate * days_served / days_in_month))


def _to_fraction(value: float) -> Fraction:
    """Returns value as an exact fraction of the decimal it prints as, so a
    multiplier of 0.65, a rate of 20.0, or a month of 30.44 days is used
    exactly rather than as its binary approximation."""
    return Fraction(repr(value))
