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
"""Graph-owning class for sentence DAG construction and traversal."""
from collections.abc import Callable, Sequence
from datetime import date, timedelta

import attr
import networkx as nx

from recidiviz.common import attr_validators
from recidiviz.sentence_calculator.engine.rule_engine import RuleEngine
from recidiviz.sentence_calculator.engine.sentence_adjustments import (
    calculate_sentence_adjustment,
)
from recidiviz.sentence_calculator.models.inputs import (
    NO_TERMS_SENTENCE_TYPES,
    DisciplineRecords,
    EarnedCreditHistory,
    Sentence,
    SentenceType,
    Term,
)
from recidiviz.sentence_calculator.models.outputs import (
    DisplayGraph,
    GraphEdge,
    SentenceTermCalculation,
    TrackedLongestSentencePath,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NvSentenceWithSortableEndDate,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue
from recidiviz.utils.types import assert_type


class SentenceGraph:
    """Owns the graph representing a collection of sentences and logic to find
    the longest path.

    There should be one instance of this class per calculation. We use
    NetworkX in order not to re-implement core graph algorithms, but it's not
    really load-bearing with the current implementation.

    We use the NetworkX graph for all calculations and create the DisplayGraph
    from it for the UI.

    TODO(NV-9): This class has become uncompromisingly Nevada-specific. In a coming
    refactor, I'll break this into a state-specific implementation.
    """

    def __init__(
        self, sentences: Sequence[Sentence], *, last_synced_date: date
    ) -> None:
        """
        Args:
            sentences: The sentences to calculate, each consecutive to at most one
                other sentence.
            last_synced_date: The day the inputs are current through. A
                consecutive sentence's own start date counts only if it's on or
                before this day.
        """
        self._sentences_by_id = {s.sentence_id: s for s in sentences}
        self._start_dates_by_id = {
            s.sentence_id: _start_date_for_traversal(
                s, last_synced_date=last_synced_date
            )
            for s in sentences
        }

        # TODO(NV-9) Possible to remove NetworkX now -- in the Claude-written version
        # it did some heavy lifting, but now I only use it to find cycles and get the
        # starting nodes
        graph: nx.DiGraph = nx.DiGraph()
        edges = []
        for sentence in sentences:
            # TODO(NV-9): This class is probably not the right place for this kind of
            # general validation. Move it elsewhere when there is an 'elsewhere' to do
            # validation.
            _check_terms_match_sentence_type(sentence)
            graph.add_node(sentence.sentence_id)
            if sentence.parent_sentence_id:
                graph.add_edge(sentence.parent_sentence_id, sentence.sentence_id)
                edges.append(
                    GraphEdge(
                        source=sentence.parent_sentence_id, target=sentence.sentence_id
                    )
                )
        if not nx.is_directed_acyclic_graph(graph):
            # Cycle detected - the sentence graph is invalid and requires user
            # intervention.
            # TODO(NV-4): Ensure that errors are surfaced in the UI.
            # Would be great to also specify which sentences form the cycle, or show
            # the cycle visualization (in which case the display graph should be set).
            raise ValueError("Input graph contains cycles, check for errors.")
        self._graph = graph
        self._display_graph = DisplayGraph(nodes=list(graph), edges=edges)

    @property
    def display_graph(self) -> DisplayGraph:
        return self._display_graph

    def _start_date(self, sentence: Sentence) -> date | None:
        """Returns the start date the traversal starts the sentence on, or None if
        the sentence starts the day after its parent ends."""
        return self._start_dates_by_id[sentence.sentence_id]

    def longest_path(
        self,
        *,
        engine_for: Callable[[Sentence], RuleEngine],
        last_synced_date: date,
        discipline_records: DisciplineRecords,
        earned_credit_history: EarnedCreditHistory | None,
    ) -> TrackedLongestSentencePath | None:
        """Compute the path of controlling sentences from earliest start date to latest
        end date.

        TODO(NV-9): Doesn't handle in-progess sentences yet (e.g. someone is mid-way
        through the chain)

        Assumptions:
         - No sentence can have multiple parents (i.e. be consecutive to two sentences).
           TODO(NV-10) this assumption is never checked in the code. This needs input
            validation when we hook up the route.

        Each individual connected component in the sentence graph represents a chain
        of sentences consecutive to one another. Disconnected components represent
        concurrent sequences. However, it is not sufficient to find the longest chain,
        because chains can have different start dates.

        This algorithm is based on Nevada's process for selecting sentnces. Nevada
        chooses a sequence of "controlling" sentences, where the first controlling
        sentence is the longest one starting at the earliest start date found in the
        graph. As soon as another sentence begins, it becomes the controlling sentence
        if it ends later than the previous controlling sentence. The previous
        controlling sentence does NOT need to have completed. This new sentence
        could be on any sentence chain -- so it's entirely possible to have each
        controlling sentence run concurrently to the others, because they have
        different start dates.

        This algorithm uses a breadth-first traversal that keeps a pointer to each
        chain (adding a new pointer each time the graph branches). These chains
        progress so each current pointer points to a sentence active at the "current"
        sentence date, with that date moving forward as we choose each controlling
        sentence.

        A consecutive sentence the person has started serving starts on its own
        start_date, even if its parent is still active then. (This can happen when a
        person paroles off the parent sentence.) A start_date after the
        graph's last_synced_date is a projection, so the traversal ignores it. A
        consecutive sentence with no start_date on or before last_synced_date starts the
        day after its parent ends.

        If no sentence is active between one sentence ending and the next sentence
        with its own start date starting, the traversal skips that gap. No sentence
        is active during it, so no credit dated within it reduces any sentence. The
        path's total days still run from its first start date through its last end
        date, gaps included, and the total's formula names each gap. We do this
        because there are real gaps in the ingested sentence data.

        A sentence the person has stopped serving, by parole or expiration, ends the
        day before its actual_end_date_exclusive, not on its projected end date.
        Then, its status (in the data sent from the state) changes from 'active' to
        'paroled' or 'discharged', even if it's a LIFE, LWO, or DEATH sentence, and a
        consecutive sentence with no start date of its own starts on that date. An
        actual end on or before the sentence's start date is ignored. This lets us
        respect historical start dates even if there's a gap between a recorded end
        date and the next sentence's start date.

        A LIFE, LWO, or DEATH sentence the person is still serving has no end date.
        Once one becomes controlling, it stays controlling unless a later sentence
        with no end date outranks it. Sentences with no end date rank the same way
        as sentences that end on the same date: by sentence type (DEATH, then LWO,
        then LIFE), then by the state's severity_rank, then by lower sentence ID. So
        a later LIFE sentence takes control from an earlier LIFE sentence if its
        offense is more severe, or if the offenses rank the same and its sentence ID
        is lower. A sentence consecutive to a sentence with no end date never
        starts unless it has its own start date on or before last_synced_date, and
        neither do its own consecutive sentences that have no such start date. The
        traversal still follows every other chain until its sentences end, so
        their sentences get term calculations.

        Each sentence's terms are adjusted by its regime's rules (a term multiplier
        or projected good time credits, plus jail credit) before its end date and
        PED are computed. Calendar-based term conversion counts from the date the
        sentence starts, which for a consecutive sentence with no start date of its
        own depends on when its parent ends.

        A sentence's earned credits come off its terms as it is adjusted, so a
        consecutive sentence starts the day after its parent ends with the parent's
        credits applied. It never receives a credit under a rule that applies to
        active sentences if the credit's date range ended before it started, though
        a credit under a rule that applies to specified terms reduces the terms it
        names whatever its date range.

        Args:
            engine_for: Returns the rule engine for the regime that governs a
                sentence.
            last_synced_date: The day credits held so far are counted through.
            discipline_records: The sanctions and forfeitures the state recorded.
            earned_credit_history: The credits the person has earned, or None if
                there is no record of them.

        Returns:
            The IDs of the controlling sentences in the order they became controlling,
                the tracked days from the first one's start date through the last
                one's end date (None if the last one has no end date), the tracked
                latest PED across all sentences (None if any sentence has no PED or
                never starts), the term calculation for every sentence that starts,
                and the IDs of the sentences that never start. None if the graph is
                empty.

        Raises:
            ValueError: If the graph contains cycles.
        """
        if not self._graph.nodes():
            return None

        # Keyed by sentence ID
        sentence_term_calculations: dict[str, SentenceTermCalculation] = {}

        # TODO(NV-9) Ensure jail time is added only to the correct sentences.
        # TODO(NV-17): Handle the case where there's sentences from two JOCs and
        # they have different amounts of jail time.
        def get_start_date(sentence: Sentence) -> TrackedValue[date]:
            """Returns the sentence's own start date if the traversal uses it, or
            else the day after its parent sentence ends."""
            if (start_date := self._start_date(sentence)) is not None:
                return TrackedValue.input(
                    start_date, f"{sentence.sentence_id}.start_date"
                )
            parent = self._sentences_by_id[
                assert_type(sentence.parent_sentence_id, str)
            ]
            # The traversal only starts a consecutive sentence once its parent ends.
            # The end date here is guaranteed not to be None, or we wouldn't have
            # hit this code branch.
            parent_end_date = assert_type(
                get_sentence_term_calculation(parent).end_date, TrackedValue
            )
            return parent_end_date.derive(
                new_value=parent_end_date.value + timedelta(days=1),
                label=f"{sentence.sentence_id}.start_date",
                formula=f"{parent_end_date.label} + 1 day",
            )

        def calculate_sentence_term(sentence: Sentence) -> SentenceTermCalculation:
            # TODO(NV-9) This logic doesn't account yet for the mandatory parole min -
            # not positive it needs to, given the 40% requirement, but should check.
            start_date = get_start_date(sentence)
            actual_end_date_exclusive = sentence.actual_end_date_exclusive_after(
                start_date.value
            )
            adjustment = calculate_sentence_adjustment(
                sentence=sentence,
                start_date=start_date,
                engine=engine_for(sentence),
                last_synced_date=last_synced_date,
                discipline_records=discipline_records,
                earned_credit_history=earned_credit_history,
            )
            min_term_days = adjustment.adjusted_min_days
            return SentenceTermCalculation(
                start_date=start_date,
                adjustment=adjustment,
                sentence_ped=(
                    start_date.derive(
                        new_value=start_date.value + timedelta(min_term_days.value - 1),
                        label=f"{sentence.sentence_id}.ped",
                        formula=f"{start_date.label} + {min_term_days.label} - 1 day",
                        other_sources=[min_term_days],
                    )
                    if sentence.is_parole_eligible
                    else None
                ),
                has_end_date=sentence.has_end_date,
                actual_end_date_exclusive=(
                    TrackedValue.input(
                        actual_end_date_exclusive,
                        f"{sentence.sentence_id}.actual_end_date_exclusive",
                    )
                    if actual_end_date_exclusive is not None
                    else None
                ),
            )

        def get_sentence_term_calculation(
            sentence: Sentence,
        ) -> SentenceTermCalculation:
            """Populates the sentence ID to term calculation dict.

            Returns the term calculation -- either by retrieving it from the dict or
            calculating and adding it to the dict.
            """
            sid = sentence.sentence_id
            if sid in sentence_term_calculations:
                return sentence_term_calculations[sid]

            term_calculation = calculate_sentence_term(sentence)
            sentence_term_calculations[sid] = term_calculation
            return term_calculation

        def mark_sentence_active(sentence: Sentence) -> None:
            end_date = get_sentence_term_calculation(sentence).end_date
            active_sentences.append(
                NvSentenceWithSortableEndDate.from_sentence(
                    sentence, end_date.value if end_date else None
                )
            )

        # Get the starting nodes of each component in the graph
        # Assumption: no node has multiple parents.
        # (If multiple parents, it would be possible for two of these 'root nodes' to
        # have the same child)
        root_nodes = [node for node, degree in self._graph.in_degree() if degree == 0]

        for sentence_id in root_nodes:
            try:
                sentence = self._sentences_by_id[sentence_id]
            except KeyError as e:
                # TODO(NV-5): Log errors rather than throwing.
                raise ValueError(
                    f"Could not find a sentence associated with sentence ID [{sentence_id}]"
                ) from e
            if not self._start_date(sentence):
                # TODO(NV-5): Log errors rather than throwing.
                raise ValueError(
                    f"No start date for root / Level 1 sentence [{sentence.sentence_id}]"
                )

        # Every root sentence has its own start date, and so does every consecutive
        # sentence the person has started serving. Each starts on that date rather
        # than when its parent ends.
        sentences_with_start_dates = [
            s for s in self._sentences_by_id.values() if self._start_date(s) is not None
        ]
        earliest_start_date = min(
            assert_type(self._start_date(s), date) for s in sentences_with_start_dates
        )

        # The most common case is that all level 1 / root sentences have the same start date.
        # We must start with a sentence with the earliest possibles start date: but if multiple
        # sentences start on that date, we should pick the one with the latest end.

        # It is possible that some sentence chains start later than others, and a
        # consecutive sentence the person has started serving may start before its
        # parent ends. We won't consider these sentences until the "current" date
        # reaches their start date.
        # In theory active_sentences could be a heap, but it makes the code less
        # readable and the practical cost of all the sorting is very low: though
        # there may be many sentences in a graph, there are unlikely to be many
        # consecutive sentences running at once.
        # TODO(NV-9): The expiry check below always compares the controlling
        # sentence to itself. This will resolve naturally when this implementation
        # is made NV-specific, at which point this note can be removed.
        active_sentences: list[NvSentenceWithSortableEndDate] = []
        # TODO(NV-9): This is slightly cleaner as not a tuple, but just sort by end
        # date in the lambda
        later_starting_sentences: list[tuple[Sentence, date]] = []
        for sentence in sentences_with_start_dates:
            # Known non-null from check above
            start = assert_type(self._start_date(sentence), date)
            if start == earliest_start_date:
                mark_sentence_active(sentence)
            else:
                later_starting_sentences.append((sentence, start))

        # The sort order enables us to pop sentences off the end as the "current" date
        # moves forward
        later_starting_sentences.sort(key=lambda s: s[1], reverse=True)

        controlling_sentences: list[NvSentenceWithSortableEndDate] = []
        active_sentences.sort(reverse=True)
        # The sentence that most recently stopped being active, so a gap can name the
        # sentence it follows.
        # TODO(NV-135): This might not be that useful if the most recently expired
        # sentence was on a different chain from the sentence that starts after the
        # gap; it may be better to list the parent that ended significantly before its
        # child started.
        last_expired_sentence: NvSentenceWithSortableEndDate | None = None
        gaps: list[_SentenceGap] = []
        # Set if every active sentence has no end date and no chain starts later, so no
        # other sentence will ever start or end -- it's an early return for the case
        # when a LIFE/LWO/DEATH sentence prevents consecutive sentences from starting.
        is_traversal_done = False
        while not is_traversal_done:
            if not active_sentences:
                if not later_starting_sentences:
                    break
                # No sentence is active until the next sentence with its own start
                # date starts. The traversal skips that gap, so no sentence is active
                # during it and no credit dated within it reduces any sentence.
                # TODO(NV-135): Find out why these gaps happen and how Nevada counts
                # the time in them.
                next_start_date = later_starting_sentences[-1][1]
                while (
                    later_starting_sentences
                    and later_starting_sentences[-1][1] == next_start_date
                ):
                    mark_sentence_active(later_starting_sentences.pop()[0])
                active_sentences.sort(reverse=True)
                previous_sentence = assert_type(
                    last_expired_sentence, NvSentenceWithSortableEndDate
                )
                gaps.append(
                    _SentenceGap(
                        previous_sentence_id=previous_sentence.sentence.sentence_id,
                        previous_end_date=assert_type(previous_sentence.end_date, date),
                        next_sentence_id=active_sentences[0].sentence.sentence_id,
                        next_start_date=next_start_date,
                    )
                )
            # The next controlling sentence is the active sentence that ends latest.
            # It stays active until the "current" date passes its end date.
            controlling_sentence = active_sentences[0]
            controlling_sentences.append(controlling_sentence)

            # Note that old controlling sentences stay in the active list until their end
            # date -- the expiring sentence pop below handles every sentence hitting its
            # expiry date.
            while (
                active_sentences
                # Checks if we need a new controlling sentence
                and active_sentences[0] <= controlling_sentence
            ):
                # Check if any of the later sentence chains have "started" yet
                # It's possible for a chain to have a start date between the current
                # date and the next sentence end date; this check ensures that such a
                # sentence can become controlling if it should.
                # A consecutive sentence starts the day after its parent ends. None
                # sorts last, so if the soonest-ending active sentence has no end
                # date, none of them do.
                soonest_end_date = active_sentences[-1].end_date
                # The next event is whichever comes first: a later chain starting, or
                # the soonest-expiring active sentence's successor(s) starting. When a
                # later chain starts on the same date a sentence's successor does,
                # the two are simultaneous and must be checked together -- otherwise
                # the later chain gets compared only to the expiring sentence's own
                # end date, before its successor (which may reach further) exists.
                event_date = (
                    soonest_end_date + timedelta(days=1)
                    if soonest_end_date is not None
                    else None
                )
                if later_starting_sentences and (
                    event_date is None
                    # These dates aren't consecutive to anything, so we don't add a day
                    or later_starting_sentences[-1][1] < event_date
                ):
                    event_date = later_starting_sentences[-1][1]
                if event_date is None:
                    is_traversal_done = True
                    break

                newly_active_sentences: list[Sentence] = []
                while (
                    active_sentences
                    and (expiring_end_date := active_sentences[-1].end_date) is not None
                    and expiring_end_date < event_date
                ):
                    expiring_sentence = active_sentences.pop()
                    last_expired_sentence = expiring_sentence
                    for successor_id in self._graph.successors(
                        expiring_sentence.sentence.sentence_id
                    ):
                        successor = self._sentences_by_id[successor_id]
                        # A successor with its own start date is already scheduled
                        # to start on that date.
                        if self._start_date(successor) is None:
                            newly_active_sentences.append(successor)
                while (
                    later_starting_sentences
                    and later_starting_sentences[-1][1] == event_date
                ):
                    newly_active_sentences.append(later_starting_sentences.pop()[0])

                for sentence in newly_active_sentences:
                    mark_sentence_active(sentence)
                active_sentences.sort(reverse=True)

        path_end_date = get_sentence_term_calculation(
            controlling_sentences[-1].sentence
        ).end_date
        total_days = (
            _path_total_days(
                start_date=get_sentence_term_calculation(
                    controlling_sentences[0].sentence
                ).start_date,
                end_date=path_end_date,
                gaps=gaps,
            )
            if path_end_date is not None
            else None
        )

        # Every sentence the traversal never activated has no start date of its own
        # on or before last_synced_date and runs consecutive to a sentence with no end
        # date.
        unstarted_sentence_ids = [
            sentence_id
            for sentence_id in self._sentences_by_id
            if sentence_id not in sentence_term_calculations
        ]

        sentence_peds = [
            term.sentence_ped for term in sentence_term_calculations.values()
        ]
        # The "all ped is not None" check covers the case when there's any LWO or DEATH
        # sentence in the graph. The unstarted_sentence_ids check covers the case where
        # there's a sentence subsequent to a LIFE sentence. We can't assume that LIFE
        # sentence will get parole, so the sentences after it can't have a start date -
        # but every one of those sentences DOES (or at least may) have a PED.
        # TODO(NV-121): Determine what the ideal behavior is for calculating a max PED
        # for someone who has a LIFE sentence with at least one sentence consecutive
        # to it, and no LWO or DEATH sentences.
        # TODO(NV-9): This returns the correct dates but the incorrect justification.
        # In the event of a tie, we should return the more severe sentence.
        max_ped = (
            max(
                (assert_type(ped, TrackedValue) for ped in sentence_peds),
                key=lambda ped: ped.value,
            )
            if not unstarted_sentence_ids
            and all(ped is not None for ped in sentence_peds)
            else None
        )

        return TrackedLongestSentencePath(
            path_sentence_ids=[s.sentence.sentence_id for s in controlling_sentences],
            total_days=total_days,
            max_ped=max_ped,
            min_ped=None,
            sentence_terms=sentence_term_calculations,
            unstarted_sentence_ids=unstarted_sentence_ids,
        )


def _check_terms_match_sentence_type(sentence: Sentence) -> None:
    """Raises a ValueError if sentence's terms don't fit its type. An LWO or DEATH
    sentence may have no terms, a LIFE sentence may have no max term, and a
    sentence with an end date needs a max term. An empty min term on a LIFE
    sentence means life without parole. A term of zero years, months, and days
    counts as empty."""
    if sentence.sentence_type in NO_TERMS_SENTENCE_TYPES:
        if sentence.min_term != Term() or sentence.max_term != Term():
            # TODO(NV-5): Log errors rather than throwing.
            raise ValueError(
                f"Sentence [{sentence.sentence_id}] is a "
                f"[{assert_type(sentence.sentence_type, SentenceType).value}] "
                f"sentence, which has no terms, but has min term "
                f"[{sentence.min_term}] and max term [{sentence.max_term}]. Remove "
                f"the terms or correct the sentence type."
            )
        return
    if sentence.sentence_type is SentenceType.LIFE:
        if sentence.max_term != Term():
            # TODO(NV-5): Log errors rather than throwing.
            raise ValueError(
                f"Sentence [{sentence.sentence_id}] is a [LIFE] sentence, which has "
                f"no max term, but has max term [{sentence.max_term}]. Remove the "
                f"max term or correct the sentence type."
            )
        return
    if sentence.max_term == Term():
        # TODO(NV-5): Log errors rather than throwing.
        raise ValueError(
            f"Sentence [{sentence.sentence_id}] has an empty max term. Add its max "
            f"term, or set its sentence type to LIFE, LWO, or DEATH if it has no end."
        )


def _start_date_for_traversal(
    sentence: Sentence, *, last_synced_date: date
) -> date | None:
    """Returns the date the traversal starts the sentence on, or None if it starts
    the day after its parent ends. A root sentence starts on its start_date. A
    consecutive sentence starts on its start_date only if that's on or before
    last_synced_date, since NDOC records projected start dates for some consecutive
    sentences the person hasn't started serving."""
    if sentence.parent_sentence_id is None:
        return sentence.start_date
    # TODO(NV-150): Warn when a consecutive sentence's start_date is after
    # last_synced_date, since the traversal ignores it.
    if sentence.start_date is None or sentence.start_date > last_synced_date:
        return None
    # TODO(NV-150): Warn when a consecutive sentence's start_date is before its parent
    # starts. The sentence then runs entirely before its parent, and the path
    # reports a gap between them.
    return sentence.start_date


@attr.define(frozen=True, kw_only=True)
class _SentenceGap:
    """A stretch of days when no sentence is active, between one sentence ending and
    the next sentence with its own start date starting."""

    previous_sentence_id: str = attr.ib(validator=attr_validators.is_str)
    """The sentence that ended last before the gap."""

    previous_end_date: date = attr.ib(validator=attr_validators.is_date)
    """The last day of previous_sentence_id, inclusive."""

    next_sentence_id: str = attr.ib(validator=attr_validators.is_str)
    """The controlling sentence once the gap ends."""

    next_start_date: date = attr.ib(validator=attr_validators.is_date)
    """The day the gap ends and next_sentence_id is active."""

    @property
    def days(self) -> int:
        return (self.next_start_date - self.previous_end_date).days - 1

    @property
    def description(self) -> str:
        """Returns a description of the gap for a derivation's formula."""
        return (
            f"includes a {self.days}-day gap with no active sentence, after "
            f"{self.previous_sentence_id} ended on {self.previous_end_date.isoformat()} "
            f"and before {self.next_sentence_id} started on "
            f"{self.next_start_date.isoformat()}"
        )


def _path_total_days(
    *,
    start_date: TrackedValue[date],
    end_date: TrackedValue[date],
    gaps: list[_SentenceGap],
) -> TrackedValue[int]:
    """Returns the days from the first controlling sentence's start_date through
    the last controlling sentence's end_date, inclusive. Those days include any gaps
    when no sentence was active, and the formula names each gap.

    Controlling sentences can overlap, so this is not the sum of their terms. For
    example, if S1 runs 1000 days from 2025-01-01 and S2, on another chain, runs
    1000 days from 2025-06-01, S2 becomes controlling on 2025-06-01 and the path
    runs 1151 days, through S2's end on 2028-02-25. A new controlling sentence
    always ends later than the one before it, so the last one ends last.
    """
    return end_date.derive(
        new_value=(end_date.value - start_date.value).days + 1,
        label="path_total_days",
        formula="; ".join(
            [f"{end_date.label} - {start_date.label} + 1 day"]
            + [gap.description for gap in gaps]
        ),
        other_sources=[start_date],
    )
