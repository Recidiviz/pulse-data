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
"""Output data models for sentence calculator."""

from datetime import date, timedelta

import attr

from recidiviz.common import attr_validators
from recidiviz.sentence_calculator.models.inputs import (
    SentenceCalculationInput,
    SentenceType,
    Term,
    TermType,
)
from recidiviz.sentence_calculator.models.rules import (
    CreditRateUnit,
    CreditRounding,
    EarnedCreditTermSelectionStrategy,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue
from recidiviz.utils.types import assert_type


@attr.define(frozen=True, kw_only=True)
class GraphEdge:
    """An edge in the sentence DAG."""

    source: str = attr.ib(validator=attr_validators.is_non_empty_str)
    target: str = attr.ib(validator=attr_validators.is_non_empty_str)


@attr.define(frozen=True, kw_only=True)
class DisplayGraph:
    """DAG structure showing sentence relationships.

    This is used for visualizing the sentence graph in the UI."""

    nodes: list[str] = attr.ib(validator=attr_validators.is_list_of(str))
    edges: list[GraphEdge] = attr.ib(validator=attr_validators.is_list_of(GraphEdge))


# ==============================================================================
# TRACKED OUTPUT MODELS (with derivation trees)
# ==============================================================================


@attr.define(frozen=True, kw_only=True)
class TermMultiplier:
    """The flat reduction a regime's term_multipliers apply to a sentence's terms."""

    multiplier: TrackedValue[float] = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    """Fraction of each reduced term left after the reduction, e.g. 0.65."""

    reduced_terms: frozenset[TermType] = attr.ib(
        validator=attr_validators.is_frozenset_of(TermType)
    )
    """The terms the reduction comes off. Empty when the regime has no
    term_multipliers rule for the sentence, or when the matching rule's
    applies_to reaches none of the sentence's terms."""


@attr.define(frozen=True, kw_only=True)
class ProjectedCreditRate:
    """The credits a regime's credit_rates award a sentence."""

    rate: TrackedValue[float] = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    """Credit days earned after serving the specified number of units - e.g. if
    per_unit is 6 and unit is DAY, this would be the number of credits earned per
    6 days served."""

    per_unit: int = attr.ib(validator=attr_validators.is_positive_int)
    """The denominator in a credit rate: the number of 'units' (days, months)
    that must be served before earning the credits. E.g. if the unit is days and
    the rate is "1 credit per 6 days", per_unit would be 6."""

    unit: CreditRateUnit = attr.ib(validator=attr.validators.in_(CreditRateUnit))
    """The unit of served time, DAY or MONTH, that is used for the credit rate,
    e.g. '20 credits per MONTH'."""

    rounding: CreditRounding = attr.ib(validator=attr.validators.in_(CreditRounding))
    """How a fraction of a credit day rounds when credits are counted by the
    day served."""

    reduced_terms: frozenset[TermType] = attr.ib(
        validator=attr_validators.is_frozenset_of(TermType)
    )
    """The terms the credits come off. Empty when the regime has no credit_rates
    rule for the sentence."""


@attr.define(frozen=True, kw_only=True)
class EarningDelay:
    """A regime rule that holds a sentence's credits back until a date, with no
    sanction behind it."""

    rule_name: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The earning_delays rule that applies."""

    earning_start_date: TrackedValue[date] = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    """The first day the sentence earns credits."""


@attr.define(frozen=True, kw_only=True)
class CreditCap:
    """The ceiling a regime places on the credits a sentence can earn.

    A cap names the terms it applies to.
    """

    max_credit_days: TrackedValue[int] = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    """The most credit days the regime allows on the affected terms."""

    binds: frozenset[TermType] = attr.ib(
        validator=attr_validators.is_frozenset_of(TermType)
    )
    """The terms whose credits the ceiling limits. Credits against any other term
    are uncapped."""


@attr.define(frozen=True, kw_only=True)
class EarnedCreditReduction:
    """How a regime's earned_credits rules treat one type of credit on one
    sentence."""

    rule_name: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Name of the earned_credits rule that applies."""

    term_selection_strategy: EarnedCreditTermSelectionStrategy = attr.ib(
        validator=attr.validators.in_(EarnedCreditTermSelectionStrategy)
    )
    """Which sentences the rule says the credit reduces."""

    reduced_terms: frozenset[TermType] = attr.ib(
        validator=attr_validators.is_frozenset_of(TermType)
    )
    """The terms of this sentence the credit can come off. Empty when the rule's
    applies_to_terms reaches none of the sentence's terms."""

    reason: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Why the rule applies and which terms it reaches, e.g. "stat_and_work_credits
    matches offense_group=VIOLENCE; reduces max_term because applies_to_terms lists
    max_term with no conditions"."""


@attr.define(frozen=True, kw_only=True)
class AppliedEarnedCredits:
    """The recorded credits that reduce one sentence's terms."""

    days_by_term: dict[TermType, "TrackedValue[int]"] = attr.ib(
        validator=attr_validators.is_dict_of(TermType, TrackedValue)
    )
    """Days of recorded credit that come off each term, keyed by term. Negative for
    a term when the credits add days to it, e.g. for a forfeiture or adjusting for
    an assumed credit that ended up not being earned."""

    credit_ids: frozenset[str] = attr.ib(validator=attr_validators.is_frozenset_of(str))
    """IDs of the credits that reduce at least one of the sentence's terms."""

    def days_for_term(self, term: TermType) -> "TrackedValue[int]":
        """Returns the days of recorded credit that come off term. Raises if term
        isn't in days_by_term."""
        if term not in self.days_by_term:
            raise ValueError(
                f"No recorded credit days for term [{term.value}]. Expected one of "
                f"{sorted(listed.value for listed in self.days_by_term)}."
            )
        return self.days_by_term[term]


@attr.define(frozen=True, kw_only=True)
class TrackedSentenceAdjustment:
    """Sentence adjustment with full derivation trees."""

    sentence_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    # MIN date (time to parole eligibility) in days, as ordered by the court
    original_min_days: "TrackedValue[int]" = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    # MAX date (time to release) in days, as ordered by the court
    original_max_days: "TrackedValue[int]" = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    # MIN date (time to parole eligibility) in days, adjusted for earned or projected
    # credit, jail time, or other adjustments.
    adjusted_min_days: "TrackedValue[int]" = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    # MAX date (time to release) in days, adjusted for earned or projected credit, jail
    # time, or other adjustments.
    adjusted_max_days: "TrackedValue[int]" = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    # Days the regime's reduction took off the max term. They count in full even when
    # jail credit covers the rest of the term, and are 0 when the reduction doesn't
    # reach the max term.
    max_term_reduction_days: "TrackedValue[int]" = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    # The regime's flat reduction (e.g. a .65 multiplier for the 35% off in SB413) and
    # the terms it comes off, or None if the regime earns credits instead.
    term_multiplier: "TermMultiplier | None" = attr.ib(
        validator=attr_validators.is_opt(TermMultiplier)
    )
    # The good time credits the regime awards and the terms they come off, or None if
    # the regime uses a flat term multiplier instead.
    credit_rate: "ProjectedCreditRate | None" = attr.ib(
        validator=attr_validators.is_opt(ProjectedCreditRate)
    )
    # Jail credit to apply to root sentences (those consecutive to no other sentences)
    jail_credit: "TrackedValue[int]" = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    # The RETRO date, the start date minus jail credit. With calendar term conversion,
    # the min and max terms count from this date.
    retro_date: "TrackedValue[date]" = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    # The recorded credits that reduce this sentence, or None if the calculation had
    # no earned credit history and projected every credit.
    earned_credits: "AppliedEarnedCredits | None" = attr.ib(
        validator=attr_validators.is_opt(AppliedEarnedCredits)
    )

    def __attrs_post_init__(self) -> None:
        if (self.term_multiplier is None) == (self.credit_rate is None):
            raise ValueError(
                f"Sentence adjustment [{self.sentence_id}] must have exactly one of "
                f"a term multiplier or a credit rate. Found term_multiplier "
                f"[{self.term_multiplier}] and credit_rate [{self.credit_rate}]."
            )

    @property
    def reduced_terms(self) -> frozenset[TermType]:
        """The terms the regime's reduction (its term multiplier or good time
        credits) came off. Only jail credit comes off the others."""
        if self.term_multiplier is not None:
            return self.term_multiplier.reduced_terms
        return assert_type(self.credit_rate, ProjectedCreditRate).reduced_terms


@attr.define(frozen=True, kw_only=True)
class SentenceTermCalculation:
    """The result of computing a single sentence's term: when it starts, how the
    regime adjusts it, its length in days, the date it ends, and the date it
    reaches its (not yet overlap-adjusted) parole eligibility."""

    start_date: TrackedValue[date] = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    """Date the sentence starts: its own start date if it has one, or else the day
    after its parent ends."""

    adjustment: TrackedSentenceAdjustment = attr.ib(
        validator=attr.validators.instance_of(TrackedSentenceAdjustment)
    )
    """The sentence's original and regime-adjusted min and max terms."""

    sentence_ped: TrackedValue[date] | None = attr.ib(
        validator=attr_validators.is_opt(TrackedValue)
    )
    """Date the sentence becomes eligible to go before the parole board: its start
    date plus its adjusted min term. None if the sentence is never parole eligible,
    as with an LWO or DEATH sentence."""

    has_end_date: bool = attr.ib(validator=attr_validators.is_bool)
    """Whether the sentence has a projected end. False for a LIFE, LWO, or DEATH
    sentence."""

    actual_end_date_exclusive: TrackedValue[date] | None = attr.ib(
        validator=attr_validators.is_opt(TrackedValue)
    )
    """The day after the last day the person served the sentence, or None if they
    haven't stopped serving it. When set, it decides end_date in place of the
    projected end, even for a LIFE, LWO, or DEATH sentence."""

    def __attrs_post_init__(self) -> None:
        if (
            self.actual_end_date_exclusive is not None
            and self.actual_end_date_exclusive.value <= self.start_date.value
        ):
            # TODO(NV-5): Log errors rather than throwing.
            raise ValueError(
                f"Sentence [{self.adjustment.sentence_id}] has actual end date "
                f"(exclusive) [{self.actual_end_date_exclusive.value}], which is on or "
                f"before its start date [{self.start_date.value}]. Correct its actual "
                f"end date. For a consecutive sentence with no start date of its "
                f"own, the start date is the day after its parent ends, so the parent "
                f"may be missing an actual end date."
            )

    @property
    def total_days(self) -> TrackedValue[int]:
        """The sentence's regime-adjusted max term, in days."""
        return self.adjustment.adjusted_max_days

    @property
    def end_date(self) -> TrackedValue[date] | None:
        """Last day served on the sentence (inclusive), or None if the sentence has
        no end date. A consecutive sentence starts the day after.

        If the person has stopped serving the sentence, this is the day before
        actual_end_date_exclusive. Otherwise it's the projected end. The start date
        is the first day served, so a term of n days ends n - 1 days after the
        start. A LIFE, LWO, or DEATH sentence has no projected end, so it has no end
        date until the person stops serving it.
        """
        if self.actual_end_date_exclusive is not None:
            # TODO(NV-132): A sentence that paroled to its consecutive sentence ends
            # here, so it stops being active and can't stay controlling. If the
            # consecutive sentence ends before this one would have expired, the
            # projected expiration date lands on the consecutive sentence's end,
            # before this sentence expires. Nevada may instead want this sentence to
            # stay active until it expires, but the input doesn't say whether an
            # actual end was a parole or an expiration.
            return self.actual_end_date_exclusive.derive(
                new_value=self.actual_end_date_exclusive.value - timedelta(days=1),
                label=f"{self.adjustment.sentence_id}.end_date",
                formula=f"{self.actual_end_date_exclusive.label} - 1 day",
            )
        if not self.has_end_date:
            return None
        # TODO(NV-49): An adjusted term can be 0 days, when jail credit covers the
        # whole term or a term multiplier truncates a 1 day term to 0. The - 1 then
        # puts end_date the day before start_date, so a Nevada sentence can end the day
        # before it begins. Revisit once we better understand how this case should
        # be handled for different start dates.
        return self.start_date.derive(
            new_value=self.start_date.value + timedelta(days=self.total_days.value - 1),
            label=f"{self.adjustment.sentence_id}.end_date",
            formula=f"{self.start_date.label} + {self.total_days.label} - 1 day",
            other_sources=[self.total_days],
        )


@attr.define(frozen=True, kw_only=True)
class TrackedLongestSentencePath:
    """Aggregated result with derivation."""

    # Sentence IDs representing the path of 'controlling' sentences
    path_sentence_ids: list[str] = attr.ib(validator=attr_validators.is_list_of(str))
    # Total days to be served for this sentence. Tracked value shows how many days each
    # sentence adds to the total.
    # None if the last controlling sentence is a LIFE, LWO, or DEATH sentence, which
    # has no end date.
    # TODO(NV-9): Validate that we actually need this value to be tracked.
    total_days: "TrackedValue[int] | None" = attr.ib(
        validator=attr_validators.is_opt(TrackedValue)
    )
    # Latest date any sentence becomes eligible to go before the parole board. Tracked
    # value shows derivation from the sentence's MIN and start date (derived from
    # earlier sentences in the chain if it's not a root sentence). None if any
    # sentence has no parole eligibility date or never starts, since the person's
    # last parole eligibility date is then unknown.
    max_ped: "TrackedValue[date] | None" = attr.ib(
        validator=attr_validators.is_opt(TrackedValue)
    )
    # Latest date any currently active sentence becomes eligible to go before the
    # parole board, or None until the sentence graph computes it.
    # TODO(NV-9): Compute this in SentenceGraph.longest_path alongside max_ped, since
    # the graph knows which sentences are active.
    # TODO(NV-46): Check with Nevada whether min_ped should ever be in the past.
    min_ped: "TrackedValue[date] | None" = attr.ib(
        validator=attr_validators.is_opt(TrackedValue)
    )
    # The term calculation for every sentence that starts, keyed by sentence ID.
    sentence_terms: dict[str, SentenceTermCalculation] = attr.ib(
        validator=attr_validators.is_dict_of(str, SentenceTermCalculation)
    )
    # IDs of the sentences that never start because they have no start date of their
    # own and run consecutive, directly or through other such sentences, to a LIFE,
    # LWO, or DEATH sentence the person is still serving. They have no term
    # calculation. In input order.
    unstarted_sentence_ids: list[str] = attr.ib(
        validator=attr_validators.is_list_of(str)
    )


@attr.define(frozen=True, kw_only=True)
class TrackedProjectedDates:
    """The projected dates a regime's projected_dates rules computed, with their
    derivations."""

    earliest_start_date: TrackedValue[date] = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    """Date the first sentence on the controlling path starts."""

    dates: dict[str, TrackedValue[date]] = attr.ib(
        validator=attr_validators.is_dict_of(str, TrackedValue)
    )
    """Each computed date keyed by its name, e.g.
    parole_eligibility_date. A date whose rules' conditions didn't hold is absent,
    and so is one that needs a value a LIFE, LWO, or DEATH sentence leaves
    undefined, such as the adjusted max term."""

    release_dates: dict[str, TrackedValue[date]] = attr.ib(
        validator=attr_validators.is_dict_of(str, TrackedValue)
    )
    """The day each release is set on: the date from dates moved off a weekend
    or holiday the way its rule's release_day_shift says, keyed like dates.
    Only the dates whose rules move them appear; one already on a workday is
    the same value as in dates."""

    release_dates_not_set: dict[str, str] = attr.ib(
        validator=attr_validators.is_dict_of(str, str)
    )
    """Why a date whose rule moves it has no entry in release_dates, keyed like
    dates: its move needs a day in a year the holiday calendar does not cover.
    Empty without a calendar, when no release day is set at all."""

    durations: dict[str, TrackedValue[Term]] = attr.ib(
        validator=attr_validators.is_dict_of(str, TrackedValue)
    )
    """Each projected duration the regime's projected_durations rules computed,
    keyed by its name, e.g. community_supervision_term."""


@attr.define(frozen=True, kw_only=True)
class UnappliedEarnedCredit:
    """An earned credit that reduced none of the calculation's sentences."""

    credit_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The ID of the credit."""

    reason: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Why the credit reduced no sentence."""


@attr.define(frozen=True, kw_only=True)
class SentenceCalculationResult:
    """The result of calculating dates for a set of sentences."""

    input: SentenceCalculationInput = attr.ib(
        validator=attr.validators.instance_of(SentenceCalculationInput)
    )
    """The input the result was calculated from, including any vacated sentences
    the calculator left out."""

    most_severe_no_end_date_sentence_type: SentenceType | None = attr.ib(
        validator=attr.validators.optional(attr.validators.in_(SentenceType))
    )
    """The most severe of DEATH, LWO, or LIFE among the sentences, or None if every
    sentence has an end date. When it is set, the projected dates leave out the
    ones that need a value this sentence type leaves undefined."""

    graph: DisplayGraph = attr.ib(validator=attr.validators.instance_of(DisplayGraph))
    """The sentence graph, for display."""

    longest_path: TrackedLongestSentencePath | None = attr.ib(
        validator=attr_validators.is_opt(TrackedLongestSentencePath)
    )
    """The controlling sentences and the term calculation for every sentence that
    starts, or None if there are no sentences."""

    projected_dates: TrackedProjectedDates | None = attr.ib(
        validator=attr_validators.is_opt(TrackedProjectedDates)
    )
    """The regime's projected dates, or None when there is no path. With a LIFE,
    LWO, or DEATH sentence, the dates that need an end date (or, for LWO and
    DEATH, a min term) are left out."""

    unapplied_earned_credits: list[UnappliedEarnedCredit] = attr.ib(
        validator=attr_validators.is_list_of(UnappliedEarnedCredit)
    )
    """The credits in the input's earned credit history that reduced no sentence.
    Empty when there is no history, or when no dates were calculated."""

    @property
    def sentence_adjustments(self) -> list[TrackedSentenceAdjustment]:
        """Returns the adjustment for every sentence that starts, in input order."""
        if self.longest_path is None:
            return []
        sentence_terms = self.longest_path.sentence_terms
        return [
            sentence_terms[sentence.sentence_id].adjustment
            for sentence in self.input.sentences
            if sentence.sentence_id in sentence_terms
        ]
