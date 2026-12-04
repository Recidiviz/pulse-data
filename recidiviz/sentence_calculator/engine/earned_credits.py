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
"""Selects the recorded credits that reduce a sentence's terms.

For example, take a nonviolent sentence S1 that starts on 2024-01-01 with a max
term of 365 days to cover, under a regime whose STAT and WORK credits apply to
active sentences and whose MR_SV_EC credits apply to specified terms, and these
credits:

    credit_id  type      days  date range                specified_terms
    C1         STAT      20    2024-02-01 to 2024-02-29
    C2         WORK      10    2024-02-01 to 2024-02-29  S2 max_term
    C3         MR_SV_EC  60    2023-06-01 to 2023-06-30  S1 max_term
    C4         MR_SV_EC  15    2024-03-01 to 2024-03-31
    C5         STAT      20    2024-12-01 to 2024-12-31

C1 and C2 reduce S1 because it was active during February 2024. Their rule checks
only the date range, so the term C2 names doesn't matter. C3 reduces only the max
term it names, though its date range ended before S1 started, since its rule checks
only the terms. C4 names no terms, so it reduces nothing, though S1 was active
during its date range. C5 does not reduce S1, which C1 through C3 shorten to end on
2024-10-01, before C5's date range starts. S1's max term takes 90 days of recorded
credit.
"""

from datetime import date, timedelta

from recidiviz.sentence_calculator.engine.rule_engine import RuleEngine
from recidiviz.sentence_calculator.models.inputs import (
    EarnedCredit,
    EarnedCreditHistory,
    Sentence,
    TermType,
)
from recidiviz.sentence_calculator.models.outputs import AppliedEarnedCredits
from recidiviz.sentence_calculator.models.rules import EarnedCreditTermSelectionStrategy
from recidiviz.sentence_calculator.models.tracked import TrackedValue, tracked_sum


class IneligibleSpecifiedTermError(ValueError):
    """Raised when an earned credit names a term that its earned_credits rule
    doesn't let it reduce. These errors come from the input, not the calculation,
    so callers can report them back to whoever supplied the credits."""


def select_earned_credits(
    *,
    sentence: Sentence,
    start_date: TrackedValue[date],
    retro_date: TrackedValue[date],
    max_term_days_to_cover: TrackedValue[int],
    earned_credit_history: EarnedCreditHistory,
    engine: RuleEngine,
) -> AppliedEarnedCredits:
    """Returns the credits in earned_credit_history that reduce the sentence, along
    with the days they take off each term.

    A credit whose rule applies to specified terms reduces those terms and only
    those terms. The date range associated with the credit is disregarded. A credit
    whose rule applies to active sentences reduces the sentence if and only if its
    date range overlaps the time from the RETRO date until the sentence ends (the day
    before its actual_end_date_exclusive, populated if the sentence is paroled or
    discharged). Any terms specified with the credit grant are disregarded.

    When the sentence ends depends on which credits are applied, a credit may be
    applied based on whether a sentence overlaps with its date range: the order in
    which credits are applied can matter. This method processes credits ordered by
    the start date of their date range and compares against the sentence's end date
    as adjusted by the previous credit.

    A credit reduces only the terms its rule's applies_to_terms lets it reduce.

    Args:
        sentence: The sentence the credits reduce.
        start_date: The date the sentence starts.
        retro_date: The date the sentence's jail credit starts counting from.
        max_term_days_to_cover: The days of the max term left to serve before any
            recorded credit, after jail credit and any reduction the regime
            applies on its own.
        earned_credit_history: The credits the person has earned.
        engine: Rule engine for the regime that governs the sentence.

    Raises:
        IneligibleSpecifiedTermError: If a credit under a rule that applies to
            specified terms names a term of sentence that the rule's
            applies_to_terms doesn't let it reduce.
    """
    # The credits that explicitly list the given term -- i.e., the credit
    # data from the state has this term in the list of terms it applies to.
    specified_credits: list[tuple[EarnedCredit, frozenset[TermType]]] = []
    # The credits with a date range that overlap with this term.
    active_credits: list[
        tuple[EarnedCredit, tuple[date, date], frozenset[TermType]]
    ] = []
    for credit in earned_credit_history.credits:
        reduction = engine.get_earned_credit_reduction(sentence=sentence, credit=credit)
        if reduction is None:
            continue
        term_selection_strategy = reduction.term_selection_strategy
        if term_selection_strategy is EarnedCreditTermSelectionStrategy.SPECIFIED_TERMS:
            named_terms = frozenset(
                target.term
                for target in credit.specified_terms
                if target.sentence_id == sentence.sentence_id
            )
            ineligible_terms = named_terms - reduction.reduced_terms
            if ineligible_terms:
                raise IneligibleSpecifiedTermError(
                    f"Earned credit [{credit.credit_id}] of type "
                    f"[{credit.credit_type.value}] names the terms "
                    f"{sorted(term.value for term in ineligible_terms)} of sentence "
                    f"[{sentence.sentence_id}], but earned_credits rule "
                    f"[{reduction.rule_name}] doesn't let it reduce them: "
                    f"{reduction.reason}. Correct the credit's specified terms, or "
                    f"the rule's applies_to_terms if the rule is wrong."
                )
            specified_credits.append((credit, named_terms))
            continue
        if (
            term_selection_strategy
            is EarnedCreditTermSelectionStrategy.ACTIVE_SENTENCES
        ):
            date_range = _credit_date_range(credit, rule_name=reduction.rule_name)
            active_credits.append((credit, date_range, reduction.reduced_terms))
            continue
        raise ValueError(
            f"Unexpected term_selection_strategy [{term_selection_strategy}]"
        )

    # Specified credits don't depend on when the sentence ends, so should always be
    # applied.
    accepted_credits = [(credit, terms) for credit, terms in specified_credits if terms]
    max_term_credit_days = sum(
        credit.days for credit, terms in accepted_credits if TermType.MAX_TERM in terms
    )
    # Credits applied by date range are applied in order, sorted by the start date of
    # their date range, to the terms they overlap with.
    # There could be edge cases here where credits aren't yet posted but are no longer
    # projected -- for instance, a state could post work credits for the previous month
    # by the fifth of the following months, and we don't want someone's dates to
    # ping-pong between the time we stop projecting those credits and the date they're
    # actually posted. This isn't a problem with any of our states right now, but
    # we might add some extra handling here if it becomes called for.
    actual_end_date_exclusive = sentence.actual_end_date_exclusive_after(
        start_date.value
    )
    for credit, date_range, terms in sorted(
        active_credits, key=lambda item: (item[1], item[0].credit_id)
    ):
        last_day_served = start_date.value + timedelta(
            days=max_term_days_to_cover.value - max_term_credit_days - 1
        )
        if actual_end_date_exclusive is not None:
            last_day_served = min(
                last_day_served, actual_end_date_exclusive - timedelta(days=1)
            )
        first_day, last_day = date_range
        # TODO(NV-98): A credit that overlaps the sentence at all reduces it by its
        # full days, so when a parent ends partway through a credit's date range,
        # the parent and its consecutive child each take the whole credit. Scale the
        # credit by how much of its date range the sentence was active. The overlap
        # is also checked before the credit comes off, so the parent keeps a credit
        # even when applying it ends the parent before the date range starts.
        overlaps_sentence = (
            first_day <= last_day_served and last_day >= retro_date.value
        )
        if not terms or not overlaps_sentence:
            continue
        accepted_credits.append((credit, terms))
        if TermType.MAX_TERM in terms:
            max_term_credit_days += credit.days

    return AppliedEarnedCredits(
        days_by_term={
            term: _term_credit_days(
                sentence_id=sentence.sentence_id,
                term=term,
                accepted_credits=accepted_credits,
            )
            for term in TermType
        },
        credit_ids=frozenset(credit.credit_id for credit, _ in accepted_credits),
    )


def _credit_date_range(credit: EarnedCredit, *, rule_name: str) -> tuple[date, date]:
    """Returns the first and last days of credit's date range, both inclusive. Raises
    if the credit has no date range, since its rule applies to the sentences active
    during the credit's date range."""
    if credit.date_range_start_date is None or credit.date_range_end_date is None:
        raise ValueError(
            f"Earned credit [{credit.credit_id}] of type "
            f"[{credit.credit_type.value}] has date_range_start_date "
            f"[{credit.date_range_start_date}] and date_range_end_date "
            f"[{credit.date_range_end_date}], but earned_credits rule [{rule_name}] "
            f"applies to active sentences, so it reduces the sentences active "
            f"during a credit's date range. Give the credit both dates of its date "
            f"range."
        )
    return credit.date_range_start_date, credit.date_range_end_date


def _term_credit_days(
    *,
    sentence_id: str,
    term: TermType,
    accepted_credits: list[tuple[EarnedCredit, frozenset[TermType]]],
) -> TrackedValue[int]:
    """Returns the days of recorded credit that come off `term`. Negative when the
    credits add days to the term."""
    return tracked_sum(
        [
            TrackedValue.input(credit.days, f"{credit.credit_id}.days")
            for credit, terms in accepted_credits
            if term in terms
        ],
        f"{sentence_id}.earned_credit_days_{term.value}",
    )
