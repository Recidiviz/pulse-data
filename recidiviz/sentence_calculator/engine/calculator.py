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
"""Calculates the controlling sentences and projected dates for a person's
sentences under a law regime.
"""

from collections.abc import Sequence
from datetime import date, timedelta

import attr
from dateutil.relativedelta import relativedelta

from recidiviz.sentence_calculator.calendars.state_holiday_calendar import (
    StateHolidayCalendar,
)
from recidiviz.sentence_calculator.engine.date_formulas import (
    DateCalculationContext,
    evaluate_date_formulas,
)
from recidiviz.sentence_calculator.engine.durations import evaluate_durations
from recidiviz.sentence_calculator.engine.release_day_shift import shift_release_date
from recidiviz.sentence_calculator.engine.rule_engine import RuleEngine
from recidiviz.sentence_calculator.engine.sentence_adjustments import (
    term_to_days_by_table,
)
from recidiviz.sentence_calculator.engine.sentence_graph import SentenceGraph
from recidiviz.sentence_calculator.models.inputs import (
    NO_END_DATE_SENTENCE_TYPES_BY_SEVERITY,
    EarnedCredit,
    Person,
    Sentence,
    SentenceCalculationInput,
    SentenceStatus,
    SentenceType,
    Term,
)
from recidiviz.sentence_calculator.models.outputs import (
    SentenceCalculationResult,
    SentenceTermCalculation,
    TrackedLongestSentencePath,
    TrackedProjectedDates,
    UnappliedEarnedCredit,
)
from recidiviz.sentence_calculator.models.rules import (
    MONTHS_PER_YEAR,
    UNADJUSTED_MAX_DAYS_BY_TABLE_VALUE,
    LawRegime,
    ReleaseDayShiftDirection,
)
from recidiviz.sentence_calculator.models.state_inputs import person_class
from recidiviz.sentence_calculator.models.tracked import TrackedValue, tracked_sum
from recidiviz.sentence_calculator.rules.loader import load_law_regime
from recidiviz.utils.types import assert_type


def calculate_sentences(
    calculation_input: SentenceCalculationInput,
    *,
    release_day_calendar: StateHolidayCalendar | None,
) -> SentenceCalculationResult:
    """Returns the controlling sentences and projected dates for the input's
    sentences. Each sentence is adjusted under the regime it names, or the
    input's regime when it names none; the projected dates come from the
    input's regime.

    Args:
        calculation_input: The sentences, the person, and the records to
            calculate from.
        release_day_calendar: The state's holiday calendar, on which each
            release date the regime moves off a weekend or holiday is moved.
            None leaves every date where the formulas put it, as the hand
            worksheets do, and sets no release days.
    """
    # TODO(NV-40): Cache loaded regimes. This re-reads and re-parses each regime's
    # YAML on every calculation, which dominates the cost for most people.
    engines_by_regime_id = {
        regime_id: RuleEngine(
            load_law_regime(
                state_code=calculation_input.state_code, regime_name=regime_id
            )
        )
        for regime_id in calculation_input.law_regime_ids
    }
    engine = engines_by_regime_id[calculation_input.law_regime_id]

    def engine_for(sentence: Sentence) -> RuleEngine:
        return engines_by_regime_id[calculation_input.law_regime_id_for(sentence)]

    sentences = _sentences_to_calculate(
        sentences=calculation_input.sentences,
        last_synced_date=calculation_input.last_synced_date,
    )
    for sentence in sentences:
        engine_for(sentence).check_sentence_fields([sentence])
    _check_person_class(calculation_input)
    engine.check_person_fields(calculation_input.person)
    earned_credit_history = calculation_input.earned_credit_history
    graph = SentenceGraph(
        sentences, last_synced_date=calculation_input.last_synced_date
    )
    most_severe_no_end_date_sentence_type = _most_severe_no_end_date_sentence_type(
        sentences
    )
    longest_path = graph.longest_path(
        engine_for=engine_for,
        last_synced_date=calculation_input.last_synced_date,
        discipline_records=calculation_input.discipline_records,
        earned_credit_history=earned_credit_history,
    )
    projected_dates = (
        _calculate_projected_dates(
            engine=engine,
            release_day_calendar=release_day_calendar,
            sentences=sentences,
            person=calculation_input.person,
            longest_path=longest_path,
            most_severe_no_end_date_sentence_type=most_severe_no_end_date_sentence_type,
        )
        if longest_path is not None
        else None
    )
    return SentenceCalculationResult(
        input=calculation_input,
        most_severe_no_end_date_sentence_type=most_severe_no_end_date_sentence_type,
        graph=graph.display_graph,
        longest_path=longest_path,
        projected_dates=projected_dates,
        unapplied_earned_credits=(
            []
            if earned_credit_history is None
            else _unapplied_earned_credits(
                engines=list(engines_by_regime_id.values()),
                earned_credits=earned_credit_history.credits,
                longest_path=longest_path,
            )
        ),
    )


def _sentences_to_calculate(
    *, sentences: Sequence[Sentence], last_synced_date: date
) -> list[Sentence]:
    """Returns every sentence except the vacated ones, which the calculator leaves
    out. A sentence consecutive to a vacated sentence becomes a root sentence, so
    it starts on its own start date, and its own jail credit is dropped. Raises a
    ValueError when such a sentence has no start date on or before
    last_synced_date."""
    vacated_sentence_ids = {
        sentence.sentence_id for sentence in sentences if sentence.is_vacated
    }
    sentences_to_calculate = []
    for sentence in sentences:
        if sentence.is_vacated:
            continue
        if sentence.parent_sentence_id in vacated_sentence_ids:
            # A start date after last_synced_date is the state's projection, which
            # assumes the vacated sentence ran.
            # TODO(NV-169): Once the state says when such a sentence starts,
            # consider starting it on the vacated sentence's actual end date
            # instead of raising.
            if sentence.start_date is None or sentence.start_date > last_synced_date:
                raise ValueError(
                    f"Sentence [{sentence.sentence_id}] is consecutive to sentence "
                    f"[{sentence.parent_sentence_id}], which was vacated, and has no "
                    f"start date of its own on or before last_synced_date "
                    f"[{last_synced_date}], so it can't be calculated. A later start "
                    f"date is a projection that assumes the vacated sentence ran. Add "
                    f"the day the person started serving the sentence."
                )
            # TODO(NV-81): Warn on this sentence: "This sentence was listed as
            # consecutive to overturned sentence #N, that consecutive link was
            # ignored and this was treated as a root sentence."
            # The calculator ignores a consecutive sentence's own jail credit,
            # since the state posts it as an earned credit instead (CS_JC in
            # Nevada). Dropping it here keeps it from counting twice once the
            # sentence is a root.
            # TODO(NV-73): Keep the sentence's own jail credit, with a warning,
            # when the earned credit history has no CS_JC credit for it.
            sentence = attr.evolve(
                sentence, parent_sentence_id=None, initial_time_served=Term()
            )
        sentences_to_calculate.append(sentence)
    return sentences_to_calculate


def _check_person_class(calculation_input: SentenceCalculationInput) -> None:
    """Raises ValueError unless the input's person is the state's registered
    Person subclass. Conditions read the person's fields by name, so a person of
    another class could carry fields the regime never declared."""
    expected_class = person_class(calculation_input.state_code)
    if isinstance(calculation_input.person, expected_class):
        return
    raise ValueError(
        f"The person for [{calculation_input.state_code.value}] must be a "
        f"[{expected_class.__name__}], found "
        f"[{type(calculation_input.person).__name__}]. Build it with "
        f"person_class(state_code) from "
        f"recidiviz.sentence_calculator.models.state_inputs."
    )


def _unapplied_earned_credits(
    *,
    engines: Sequence[RuleEngine],
    earned_credits: Sequence[EarnedCredit],
    longest_path: TrackedLongestSentencePath | None,
) -> list[UnappliedEarnedCredit]:
    """Returns the credits in earned_credits that reduced none of the sentences in
    longest_path, in the order given, each with the reason it reduced none.

    Args:
        engines: The rule engines of every regime the calculation read.
        earned_credits: The credits the person has earned.
        longest_path: The controlling path, whose sentences the credits reduced.
    """
    applied_credit_ids: set[str] = set()
    if longest_path is not None:
        for term_calculation in longest_path.sentence_terms.values():
            applied_credits = term_calculation.adjustment.earned_credits
            if applied_credits is not None:
                applied_credit_ids |= applied_credits.credit_ids
    return [
        UnappliedEarnedCredit(
            credit_id=credit.credit_id,
            reason=_unapplied_earned_credit_reason(engines=engines, credit=credit),
        )
        for credit in earned_credits
        if credit.credit_id not in applied_credit_ids
    ]


def _unapplied_earned_credit_reason(
    *, engines: Sequence[RuleEngine], credit: EarnedCredit
) -> str:
    """Returns why credit reduced none of the calculation's sentences."""
    credit_type = credit.credit_type.value
    if not any(credit.credit_type in engine.covered_credit_types for engine in engines):
        # TODO(NV-82): A regime's earned_credits rules act as an allowlist of
        # the credit types it accepts, and credits of other types are skipped.
        # Let a regime instead deny particular types, or accept every type.
        # Whether a credit outside of a regime's allowlist should be warned for
        # should also be configurable; SB 413 for instance will NOT want these
        # credits included, but other regimes likely will.
        regime_names = [engine.regime.name for engine in engines]
        if len(regime_names) == 1:
            return (
                f"Law regime [{regime_names[0]}] has no earned_credits rule for "
                f"[{credit_type}] credits."
            )
        return (
            f"None of the law regimes {regime_names} has an earned_credits rule "
            f"for [{credit_type}] credits."
        )
    return (
        f"No sentence matched. Under a rule that applies to specified terms, a "
        f"{credit_type} credit reduces only the terms it names. Under a rule that "
        f"applies to active sentences, it reduces a sentence only if its date range "
        f"overlaps the time from the sentence's RETRO date until it ends."
    )


def _most_severe_no_end_date_sentence_type(
    sentences: Sequence[Sentence],
) -> SentenceType | None:
    """Returns the most severe of DEATH, LWO, and LIFE among sentences' types, or
    None if no sentence has one of those types."""
    sentence_types = {sentence.sentence_type for sentence in sentences}
    return next(
        (t for t in NO_END_DATE_SENTENCE_TYPES_BY_SEVERITY if t in sentence_types),
        None,
    )


def _calculate_projected_dates(
    *,
    engine: RuleEngine,
    release_day_calendar: StateHolidayCalendar | None,
    sentences: Sequence[Sentence],
    person: Person,
    longest_path: TrackedLongestSentencePath,
    most_severe_no_end_date_sentence_type: SentenceType | None,
) -> TrackedProjectedDates:
    """Returns the regime's projected dates, evaluated against values summed over
    the controlling path's sentences, the person's facts, and the latest PED
    across all sentences.

    A LIFE sentence never ends, so with one the values summed from max terms are
    left undefined. An LWO or DEATH sentence also has no parole, so with one the
    values summed from min terms are left undefined too, and the dates that need
    any of them are left out (see evaluate_date_formulas).

    Only an aggregate sentence has a BPED, so the aggregate values come from the
    aggregate whose min term ends last, preferring active ones, not from the
    controlling path. They're
    left undefined when no aggregate starts, or when any sentence has no min
    term, such as Nevada's life without parole (a LIFE sentence with an empty min
    term)."""
    has_max_terms = most_severe_no_end_date_sentence_type is None
    has_min_terms = most_severe_no_end_date_sentence_type in (None, SentenceType.LIFE)
    has_every_min_term = all(sentence.min_term != Term() for sentence in sentences)
    latest_aggregate_min_term = (
        _latest_aggregate_min_term(sentences=sentences, longest_path=longest_path)
        if has_min_terms and has_every_min_term
        else None
    )
    sentences_by_id = {s.sentence_id: s for s in sentences}
    path_sentences = [
        sentences_by_id[sentence_id] for sentence_id in longest_path.path_sentence_ids
    ]
    path_terms = [
        longest_path.sentence_terms[sentence_id]
        for sentence_id in longest_path.path_sentence_ids
    ]
    path_adjustments = [term.adjustment for term in path_terms]

    # TODO(NV-9): Summing each controlling sentence's full term overcounts when
    # they overlap. adjusted_max_days counts the path's span instead, and
    # jail_credit_days takes only the first path sentence's jail credit; the
    # other sums below still need the same fix.
    earliest_start_date = path_terms[0].start_date
    unadjusted_max_days = (
        tracked_sum(
            [a.original_max_days for a in path_adjustments], "unadjusted_max_days"
        )
        if has_max_terms
        else None
    )
    adjusted_max_days = (
        assert_type(longest_path.total_days, TrackedValue) if has_max_terms else None
    )
    # Only root sentences carry jail credit. That credit should be applied only
    # once, to the first sentence in the path.
    # TODO(NV-99): Right now, we get the earliest sentence BEFORE applying any jail
    # credit. It's possible we should use RETRO instead of SBD to pick the earliest
    # sentence when there are multiple different jail credits.
    first_jail_credit = path_adjustments[0].jail_credit
    jail_credit_days = first_jail_credit.derive(
        new_value=first_jail_credit.value,
        label="jail_credit_days",
        formula=first_jail_credit.label,
    )
    good_time_days = (
        tracked_sum(
            [a.max_term_reduction_days for a in path_adjustments], "good_time_days"
        )
        if has_max_terms
        else None
    )
    # The terms count from the RETRO date, so their whole years do too.
    # TODO(NV-99): This uses only the first path sentence's RETRO date, which is
    # right for one consecutive chain. A path that picks up a later chain whose
    # root has its own jail credit needs that chain's RETRO date too.
    retro_date = path_adjustments[0].retro_date
    unadjusted_max_term = _unadjusted_max_term(path_sentences)
    durations = evaluate_durations(
        regime=engine.regime, unadjusted_max_term=unadjusted_max_term
    )
    context = DateCalculationContext(
        earliest_start_date=earliest_start_date,
        unadjusted_min_days=(
            tracked_sum(
                [a.original_min_days for a in path_adjustments], "unadjusted_min_days"
            )
            if has_min_terms
            else None
        ),
        unadjusted_max_days=unadjusted_max_days,
        unadjusted_max_years=(
            _whole_years(
                days=unadjusted_max_days,
                retro_date=retro_date,
                regime=engine.regime,
                label="unadjusted_max_years",
            )
            if unadjusted_max_days is not None
            else None
        ),
        unadjusted_max_days_by_table=(
            _unadjusted_max_days_by_table(
                term=unadjusted_max_term, regime=engine.regime
            )
            if has_max_terms
            else None
        ),
        adjusted_min_days=(
            tracked_sum(
                [a.adjusted_min_days for a in path_adjustments], "adjusted_min_days"
            )
            if has_min_terms
            else None
        ),
        adjusted_max_days=adjusted_max_days,
        jail_credit_days=jail_credit_days,
        good_time_days=good_time_days,
        # max_ped is None only when a sentence has no PED or never starts, which takes a
        # LIFE, LWO, or DEATH sentence. Without one, None would be a bug, so check it.
        max_ped=(
            assert_type(longest_path.max_ped, TrackedValue)
            if has_max_terms
            else longest_path.max_ped
        ),
        aggregate_with_latest_ped_start_date=(
            latest_aggregate_min_term.start_date if latest_aggregate_min_term else None
        ),
        aggregate_unadjusted_min_days=(
            latest_aggregate_min_term.adjustment.original_min_days
            if latest_aggregate_min_term
            else None
        ),
        person=person,
        durations=durations,
        sentences=path_sentences,
    )
    dates = evaluate_date_formulas(regime=engine.regime, context=context)
    release_dates, release_dates_not_set = _set_release_dates(
        regime=engine.regime, dates=dates, calendar=release_day_calendar
    )
    return TrackedProjectedDates(
        earliest_start_date=earliest_start_date,
        dates=dates,
        release_dates=release_dates,
        release_dates_not_set=release_dates_not_set,
        durations=durations,
    )


def _unadjusted_max_term(path_sentences: Sequence[Sentence]) -> TrackedValue[Term]:
    """Returns the controlling path's max terms as imposed, added up by years,
    months, and days with whole years carried out of the months. Days stay
    days, since a month has no fixed length. For one sentence this is its max
    term. Like the day sums above, overlap between the terms is not taken off
    (NV-9)."""
    term_inputs = [
        TrackedValue.input(sentence.max_term, f"{sentence.sentence_id}.max_term")
        for sentence in path_sentences
    ]
    total_months = sum(
        t.value.years * MONTHS_PER_YEAR + t.value.months for t in term_inputs
    )
    years, months = divmod(total_months, MONTHS_PER_YEAR)
    return TrackedValue(
        value=Term(
            years=years, months=months, days=sum(t.value.days for t in term_inputs)
        ),
        label="unadjusted_max_term",
        sources=tuple(term_inputs),
        rule_name=None,
        formula=" + ".join(t.label for t in term_inputs),
    )


def _latest_aggregate_min_term(
    *, sentences: Sequence[Sentence], longest_path: TrackedLongestSentencePath
) -> SentenceTermCalculation | None:
    """Returns the term calculation of the aggregate sentence whose original min
    term ends last, among the started aggregates that are active, or among all
    the started aggregates when none is active. Returns None if none starts."""
    # TODO(NV-159): Decide which aggregate's BPED a person with more than one gets.
    started_aggregates = [
        sentence
        for sentence in sentences
        if sentence.is_aggregate and sentence.sentence_id in longest_path.sentence_terms
    ]
    active_aggregates = [
        sentence
        for sentence in started_aggregates
        if sentence.status is SentenceStatus.ACTIVE
    ]
    return max(
        (
            longest_path.sentence_terms[sentence.sentence_id]
            for sentence in active_aggregates or started_aggregates
        ),
        key=lambda term: term.start_date.value
        + timedelta(days=term.adjustment.original_min_days.value),
        default=None,
    )


def _set_release_dates(
    *,
    regime: LawRegime,
    dates: dict[str, TrackedValue[date]],
    calendar: StateHolidayCalendar | None,
) -> tuple[dict[str, TrackedValue[date]], dict[str, str]]:
    """Returns the day each release is set on, and why any moved date has none.
    A release day is a date from dates moved off a weekend or holiday the way the
    rule that computed it says, on calendar. A date whose move needs a day in a
    year calendar does not cover is left out of the first dict and explained in
    the second. Both are empty without a calendar."""
    release_dates: dict[str, TrackedValue[date]] = {}
    release_dates_not_set: dict[str, str] = {}
    if calendar is None:
        return release_dates, release_dates_not_set
    for date_name, projected_date in dates.items():
        direction = regime.release_day_shift(
            date_name=date_name, rule_name=assert_type(projected_date.rule_name, str)
        )
        if direction is ReleaseDayShiftDirection.NONE:
            continue
        release_date = shift_release_date(
            release_date=projected_date, direction=direction, calendar=calendar
        )
        if release_date is None:
            release_dates_not_set[date_name] = (
                f"The holiday calendar for [{calendar.state_code.value}] covers "
                f"[{calendar.first_year}] through [{calendar.last_year}], and moving "
                f"{projected_date.value} to the "
                f"{direction.value.lower().replace('_', ' ')} needs a day outside it."
            )
            continue
        release_dates[date_name] = release_date
    return release_dates, release_dates_not_set


def _unadjusted_max_days_by_table(
    *, term: TrackedValue[Term], regime: LawRegime
) -> TrackedValue[int] | None:
    """Returns term counted by the regime's months_to_days table, as a state's
    day-count chart counts a term, or None when the regime has no table."""
    if regime.months_to_days is None:
        return None
    return term.derive(
        new_value=term_to_days_by_table(
            term=term.value, months_to_days=regime.months_to_days
        ),
        label=UNADJUSTED_MAX_DAYS_BY_TABLE_VALUE,
        formula=f"{term.label} by the months_to_days table",
    )


def _whole_years(
    *,
    days: TrackedValue[int],
    retro_date: TrackedValue[date],
    regime: LawRegime,
    label: str,
) -> TrackedValue[int]:
    """Returns the whole years in days, counted however the regime converts terms to
    days. With calendar term conversion, that's calendar years from retro_date,
    the date the terms start counting from, so 1095 days from 2024-01-01 is 2
    years because 2024 is a leap year. Otherwise every year is
    regime.days_per_year days."""
    # TODO(NV-47): Even if this is just for display, it seems like it shouldn't be an
    # int? Surely we could / should round to one decimal place?
    # Alternatively we may not need whole years at all, and can rip this out.
    if regime.use_calendar_term_conversion:
        end_date = retro_date.value + timedelta(days=days.value)
        return TrackedValue(
            value=relativedelta(end_date, retro_date.value).years,
            label=label,
            sources=(days, retro_date),
            formula=(
                f"whole calendar years from {retro_date.label} to "
                f"{retro_date.label} + {days.label}"
            ),
        )
    return TrackedValue(
        value=int(days.value // regime.days_per_year),
        label=label,
        sources=(days,),
        formula=f"{days.label} // {regime.days_per_year}",
    )
