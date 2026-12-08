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
"""Tests for SentenceGraph."""

import unittest
from collections.abc import Callable
from datetime import date

from recidiviz.sentence_calculator.engine.rule_engine import RuleEngine
from recidiviz.sentence_calculator.engine.sentence_graph import SentenceGraph
from recidiviz.sentence_calculator.models.inputs import (
    CreditTarget,
    DisciplineRecords,
    EarnedCredit,
    EarnedCreditHistory,
    Sentence,
    SentenceStatus,
    SentenceType,
    Term,
    TermType,
)
from recidiviz.sentence_calculator.models.outputs import SentenceTermCalculation
from recidiviz.sentence_calculator.models.rules import (
    EarnedCreditRule,
    EarnedCreditTermSelectionStrategy,
    LawRegime,
    ReductionTarget,
    TermMultiplierRule,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_az import (
    ArizonaOffenseCategory,
    ArizonaOffenseGroup,
    ArizonaSentence,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaCreditType,
    NevadaOffenseCategory,
    NevadaOffenseGroup,
    NevadaSentence,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue
from recidiviz.utils.types import assert_type

# The day each test's inputs are current through. It's after every consecutive
# sentence's start date except in tests of start dates after it.
_LAST_SYNCED_DATE = date(2026, 6, 30)

_NO_DISCIPLINE = DisciplineRecords(earning_stops=[], forfeitures=[])

# A regime with no reductions and flat 365/30 conversion, so each sentence's adjusted
# terms are its original terms less any jail credit. Tests of the traversal itself use it so
# term lengths can be read directly off the inputs.


def _engine_for_every_sentence(engine: RuleEngine) -> Callable[[Sentence], RuleEngine]:
    """Returns an engine lookup that governs every sentence with engine."""
    return lambda _: engine


_NO_ADJUSTMENT_ENGINE = RuleEngine(
    LawRegime(
        name="NO_ADJUSTMENT",
        description="Regime that leaves every term unchanged",
        effective_date=date(2020, 1, 1),
        use_calendar_term_conversion=False,
        days_per_month=30.0,
        days_per_year=365.0,
        months_to_days=None,
        term_multipliers=[],
        credit_rates=[],
        credit_caps=[],
        earned_credits=[],
        earning_stops=None,
        projected_durations={},
        earning_delays=[],
        projected_dates={},
    )
)
_CALENDAR_NO_ADJUSTMENT_ENGINE = RuleEngine(
    LawRegime(
        name="CALENDAR_NO_ADJUSTMENT",
        description="Regime that counts terms by calendar and leaves them unchanged",
        effective_date=date(2020, 1, 1),
        use_calendar_term_conversion=True,
        days_per_month=30.0,
        days_per_year=365.0,
        months_to_days=None,
        term_multipliers=[],
        credit_rates=[],
        credit_caps=[],
        earned_credits=[],
        earning_stops=None,
        projected_durations={},
        earning_delays=[],
        projected_dates={},
    )
)


def _sentence(
    sentence_id: str,
    *,
    parent_sentence_id: str | None = None,
    start_date: date | None = None,
    min_term: Term = Term(),
    max_term: Term = Term(),
    initial_time_served: Term = Term(),
    offense_category: NevadaOffenseCategory = NevadaOffenseCategory.CATEGORY_C,
    offense_group: NevadaOffenseGroup = NevadaOffenseGroup.OTHER,
    sentence_type: SentenceType = SentenceType.OTHER,
    actual_end_date_exclusive: date | None = None,
) -> Sentence:
    """Returns a Nevada sentence with the given fields.

    SentenceGraph compares active sentences with NvSentenceWithSortableEndDate,
    whose tie-breaks read the sentence's type and severity_rank. Most tests don't
    care which Nevada category and group that comes from, so they default to a
    mid-severity category and a non-severe group, and to a sentence that ends.
    """
    # Pylint known false positive
    return NevadaSentence(  # pylint: disable=abstract-class-instantiated
        sentence_id=sentence_id,
        offense_id=9999,
        status=SentenceStatus.ACTIVE,
        min_term=min_term,
        max_term=max_term,
        initial_time_served=initial_time_served,
        offense_category=offense_category,
        offense_group=offense_group,
        sentence_type=sentence_type,
        parent_sentence_id=parent_sentence_id,
        start_date=start_date,
        actual_end_date_exclusive=actual_end_date_exclusive,
    )


class TestSentenceGraphConstruction(unittest.TestCase):
    """Tests for SentenceGraph's graph-building and display_graph."""

    def test_display_graph_matches_graph_structure(self) -> None:
        graph = SentenceGraph(
            [
                _sentence("S1", max_term=Term(days=100)),
                _sentence("S2", parent_sentence_id="S1", max_term=Term(days=100)),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        display_graph = graph.display_graph

        self.assertEqual(set(display_graph.nodes), {"S1", "S2"})
        self.assertEqual(len(display_graph.edges), 1)
        self.assertEqual(display_graph.edges[0].source, "S1")
        self.assertEqual(display_graph.edges[0].target, "S2")

    def test_cycle_surfaces_error(self) -> None:
        with self.assertRaisesRegex(
            ValueError, r"^Input graph contains cycles, check for errors\.$"
        ):
            SentenceGraph(
                [
                    _sentence("S1", parent_sentence_id="S2", max_term=Term(days=100)),
                    _sentence("S2", parent_sentence_id="S1", max_term=Term(days=100)),
                ],
                last_synced_date=_LAST_SYNCED_DATE,
            )

    def test_sentence_with_end_date_and_empty_max_term_surfaces_error(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Sentence \[S1\] has an empty max term\. Add its max term, or set its "
            r"sentence type to LIFE, LWO, or DEATH if it has no end\.$",
        ):
            SentenceGraph(
                [_sentence("S1", start_date=date(2024, 1, 1), max_term=Term())],
                last_synced_date=_LAST_SYNCED_DATE,
            )

    def test_lwo_sentence_with_a_term_surfaces_error(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Sentence \[S1\] is a \[LWO\] sentence, which has no terms, but has min "
            r"term \[Term\(years=0, months=0, days=0\)\] and max term "
            r"\[Term\(years=50, months=0, days=0\)\]\. Remove the terms or correct "
            r"the sentence type\.$",
        ):
            SentenceGraph(
                [
                    _sentence(
                        "S1",
                        start_date=date(2024, 1, 1),
                        max_term=Term(years=50),
                        sentence_type=SentenceType.LWO,
                    )
                ],
                last_synced_date=_LAST_SYNCED_DATE,
            )

    def test_death_sentence_with_a_term_surfaces_error(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Sentence \[S1\] is a \[DEATH\] sentence, which has no terms, but has "
            r"min term \[Term\(years=20, months=0, days=0\)\] and max term "
            r"\[Term\(years=0, months=0, days=0\)\]\. Remove the terms or correct "
            r"the sentence type\.$",
        ):
            SentenceGraph(
                [
                    _sentence(
                        "S1",
                        start_date=date(2024, 1, 1),
                        min_term=Term(years=20),
                        sentence_type=SentenceType.DEATH,
                    )
                ],
                last_synced_date=_LAST_SYNCED_DATE,
            )

    def test_life_sentence_with_a_max_term_surfaces_error(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Sentence \[S1\] is a \[LIFE\] sentence, which has no max term, but has "
            r"max term \[Term\(years=50, months=0, days=0\)\]\. Remove the max term "
            r"or correct the sentence type\.$",
        ):
            SentenceGraph(
                [
                    _sentence(
                        "S1",
                        start_date=date(2024, 1, 1),
                        min_term=Term(years=20),
                        max_term=Term(years=50),
                        sentence_type=SentenceType.LIFE,
                    )
                ],
                last_synced_date=_LAST_SYNCED_DATE,
            )

    def test_sentence_with_end_date_and_zero_max_term_surfaces_error(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Sentence \[S1\] has an empty max term\. Add its max term, or set its "
            r"sentence type to LIFE, LWO, or DEATH if it has no end\.$",
        ):
            SentenceGraph(
                [
                    _sentence(
                        "S1",
                        start_date=date(2024, 1, 1),
                        max_term=Term(years=0, months=0, days=0),
                    )
                ],
                last_synced_date=_LAST_SYNCED_DATE,
            )

    def test_zero_terms_count_as_empty_on_no_end_date_sentences(self) -> None:
        zero_term = Term(years=0, months=0, days=0)
        SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=zero_term,
                    max_term=zero_term,
                    sentence_type=SentenceType.LWO,
                ),
                _sentence(
                    "S2",
                    start_date=date(2024, 1, 1),
                    min_term=zero_term,
                    max_term=zero_term,
                    sentence_type=SentenceType.DEATH,
                ),
                _sentence(
                    "S3",
                    start_date=date(2024, 1, 1),
                    min_term=Term(years=20),
                    max_term=zero_term,
                    sentence_type=SentenceType.LIFE,
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )


class TestSentenceGraphLongestPath(unittest.TestCase):
    """Tests for SentenceGraph.longest_path(earned_credit_history=None)."""

    def test_empty_graph_returns_none(self) -> None:
        graph = SentenceGraph([], last_synced_date=_LAST_SYNCED_DATE)

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        self.assertIsNone(result)

    def test_single_sentence_returns_its_own_term_length(self) -> None:
        graph = SentenceGraph(
            [_sentence("S1", start_date=date(2024, 1, 1), max_term=Term(days=100))],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(result.path_sentence_ids, ["S1"])
        self.assertEqual(assert_type(result.total_days, TrackedValue).value, 100)

    def test_single_arizona_sentence_returns_its_own_term_length(self) -> None:
        """The graph compares the controlling sentence to itself through its
        severity_rank, so a sentence from any state must get through."""
        sentence = ArizonaSentence(  # pylint: disable=abstract-class-instantiated
            sentence_id="S1",
            offense_id=9999,
            status=SentenceStatus.ACTIVE,
            min_term=Term(days=100),
            max_term=Term(days=100),
            start_date=date(2024, 1, 1),
            offense_category=ArizonaOffenseCategory.CLASS_4,
            offense_group=ArizonaOffenseGroup.OTHER,
            offense_date=date(2023, 6, 1),
            date_sentenced=date(2024, 1, 1),
            statute="13-1802",
            subsection=None,
            is_flat=False,
            is_community_supervision_imposed=True,
            is_prison_a_condition_of_probation=False,
        )
        graph = SentenceGraph([sentence], last_synced_date=_LAST_SYNCED_DATE)

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(result.path_sentence_ids, ["S1"])
        self.assertEqual(assert_type(result.total_days, TrackedValue).value, 100)

    def test_path_goes_from_earliest_to_latest_not_just_longest(
        self,
    ) -> None:
        """S1, S2, and S3 are concurrently sentences.

        S1 starts first and is 1 year long. S2 starts in the middle of S1 and
        is the longest of the three at 7 years. S3 starts before S2 ends and
        ends after S2.

        This handles the case where the longest chain (here just S2) is not the
        chain with the earliest start or the latest end.
        """
        graph = SentenceGraph(
            [
                _sentence("S1", start_date=date(2024, 1, 1), max_term=Term(years=1)),
                _sentence("S2", start_date=date(2024, 7, 1), max_term=Term(years=7)),
                _sentence("S3", start_date=date(2030, 7, 1), max_term=Term(years=3)),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(result.path_sentence_ids, ["S1", "S2", "S3"])

    def test_root_sentence_without_start_date_surfaces_error(self) -> None:
        """S1 and S2 run concurrently. S2 has a start date. S1 does not.

        longest_path needs a start date for every root sentence. A root
        sentence without one is not silently skipped.
        """
        graph = SentenceGraph(
            [
                _sentence("S1", max_term=Term(days=100)),
                _sentence("S2", start_date=date(2024, 1, 1), max_term=Term(days=100)),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        with self.assertRaisesRegex(
            ValueError, r"^No start date for root / Level 1 sentence \[S1\]$"
        ):
            graph.longest_path(
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=_NO_DISCIPLINE,
                engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
                earned_credit_history=None,
            )

    def test_concurrent_chains_pick_the_active_sentence_not_one_per_index(
        self,
    ) -> None:
        """Two sentence chains run at the same time. Each chain is a set of
        consecutive sentences.

        Chain 1 has four sentences, in this order:
        a) 5 years
        b) 1 year
        c) 1 year
        d) 5 years

        Chain 2 has two sentences, in this order:
        a) 3 years
        b) 5 years
        Both chains start on the same date.

        The resulting path is C1a, C2b, C1d. It skips C1b and C1c in chain 1.
        It also skips C2a in chain 2.

        The algorithm does not pick one sentence per position across the two
        chains. It tracks which sentence is active on a given date. At each
        step, it picks whichever active sentence ends last.
        """
        c1a = _sentence("C1a", start_date=date(2024, 1, 1), max_term=Term(years=5))
        c1b = _sentence(
            "C1b",
            parent_sentence_id="C1a",
            max_term=Term(years=1),
        )
        c1c = _sentence(
            "C1c",
            parent_sentence_id="C1b",
            max_term=Term(years=1),
        )
        c1d = _sentence(
            "C1d",
            parent_sentence_id="C1c",
            max_term=Term(years=5),
        )

        c2a = _sentence("C2a", start_date=date(2024, 1, 1), max_term=Term(years=3))
        c2b = _sentence(
            "C2b",
            parent_sentence_id="C2a",
            max_term=Term(years=5),
        )

        graph = SentenceGraph(
            [c1a, c1b, c1c, c1d, c2a, c2b], last_synced_date=_LAST_SYNCED_DATE
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(result.path_sentence_ids, ["C1a", "C2b", "C1d"])
        # C1d ends 5 + 1 + 1 + 5 = 12 years after the chains start. C2b overlaps
        # C1a and C1d, so the path is not 5 + 5 + 5 years.
        self.assertEqual(assert_type(result.total_days, TrackedValue).value, 4380)

    def test_shorter_chain_sentence_becomes_controlling_before_its_chain_ends(
        self,
    ) -> None:
        """Two sentence chains run concurrently, each with two sentences.

        Chain 1: C1a (2 years), then C1b (3 years).
        Chain 2: C2a (1 year), then C2b (2 years).
        Both chains start on the same date.

        C2a is shorter than C1a, so C2b starts while C1a is still running. C2b's end
        date is later than C1a's, so C2b becomes controlling the moment it starts,
        before C1a ends.

        The resulting path is C1a, C2b, C1b.
        """
        c1a = _sentence("C1a", start_date=date(2024, 1, 1), max_term=Term(years=2))
        c1b = _sentence(
            "C1b",
            parent_sentence_id="C1a",
            max_term=Term(years=3),
        )

        c2a = _sentence("C2a", start_date=date(2024, 1, 1), max_term=Term(years=1))
        c2b = _sentence(
            "C2b",
            parent_sentence_id="C2a",
            max_term=Term(years=2),
        )

        graph = SentenceGraph([c1a, c1b, c2a, c2b], last_synced_date=_LAST_SYNCED_DATE)

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(result.path_sentence_ids, ["C1a", "C2b", "C1b"])

    def test_chains_starting_later_become_active(self) -> None:
        """A sentence on a separate, later-starting chain can still become
        controlling as soon as it starts.

        Chain 1
         - C1a (1 year)
         - C1b (3 years)
         - C1c (2 years)

        Chain 2: C2a (5 years), starting two years after C1a's start date.

        C2a becomes active in the middle of C1b, even though no sentence in
        its chain is active at the time C1a starts.

        The resulting path is C1a, C1b, C2a.
        """
        c1a = _sentence("C1a", start_date=date(2024, 1, 1), max_term=Term(years=1))
        c1b = _sentence(
            "C1b",
            parent_sentence_id="C1a",
            max_term=Term(years=3),
        )
        c1c = _sentence(
            "C1c",
            parent_sentence_id="C1b",
            max_term=Term(years=2),
        )

        c2a = _sentence("C2a", start_date=date(2026, 1, 1), max_term=Term(years=5))

        graph = SentenceGraph([c1a, c1b, c1c, c2a], last_synced_date=_LAST_SYNCED_DATE)

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(result.path_sentence_ids, ["C1a", "C1b", "C2a"])

    def test_later_chain_becomes_controlling_on_its_own_start_date(self) -> None:
        """C1a (1 year) is the only sentence active on the earliest start date.
        C2a, on a separate chain, starts halfway through C1a. C1b is
        consecutive to C1a.

        C2a ends later than C1a, so C2a becomes controlling as soon as it starts.
        C1b starts on in the middle C2a and ends later than C2a, so C1b takes over
        from C2a.

        C2a must become controlling on its own start date, not only when C1a
        ends. Waiting until C1a ends would mean C2a and C1b become active at
        the same time, and C2a would be skipped because C1b ends later.

        The resulting path is C1a, C2a, C1b.
        """
        c1a = _sentence("C1a", start_date=date(2024, 1, 1), max_term=Term(years=1))
        c1b = _sentence(
            "C1b",
            parent_sentence_id="C1a",
            max_term=Term(years=5),
        )

        c2a = _sentence("C2a", start_date=date(2024, 7, 1), max_term=Term(years=3))

        graph = SentenceGraph([c1a, c1b, c2a], last_synced_date=_LAST_SYNCED_DATE)

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(result.path_sentence_ids, ["C1a", "C2a", "C1b"])

    def test_overlapping_controlling_sentences_count_only_the_days_past_the_last(
        self,
    ) -> None:
        """S1 runs 1000 days from 2025-01-01, through 2027-09-27. S2, on a separate
        chain, runs 1000 days from 2025-06-01, through 2028-02-25, so it becomes
        controlling when it starts. The path runs from S1's start through S2's
        end, 1151 days, not 1000 + 1000."""
        s1 = _sentence("S1", start_date=date(2025, 1, 1), max_term=Term(days=1000))
        s2 = _sentence("S2", start_date=date(2025, 6, 1), max_term=Term(days=1000))

        result = SentenceGraph(
            [s1, s2], last_synced_date=_LAST_SYNCED_DATE
        ).longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1", "S2"], result.path_sentence_ids)
        self.assertEqual(1151, assert_type(result.total_days, TrackedValue).value)
        self.assertEqual(
            "S2.end_date - S1.start_date + 1 day",
            assert_type(result.total_days, TrackedValue).formula,
        )
        self.assertEqual(
            [("S2.end_date", date(2028, 2, 25)), ("S1.start_date", date(2025, 1, 1))],
            [
                (source.label, source.value)
                for source in assert_type(result.total_days, TrackedValue).sources
            ],
        )

    def test_each_later_chain_becomes_controlling_when_it_starts(self) -> None:
        """Two separate chains both start partway through C1a, at different
        times. Each one takes over as it starts.

        C1a (one year) is the only sentence active on the earliest start date.
        C2a starts midway through C1a and runs two years.
        C3a starts midway through both other chains and runs five years.

        The resulting path is C1a, C2a, C3a.

        This test might catch regressions in handling multiple chains starting before
        any sentence ends.
        """
        c1a = _sentence("C1a", start_date=date(2024, 1, 1), max_term=Term(years=1))

        c2a = _sentence("C2a", start_date=date(2024, 4, 1), max_term=Term(years=2))

        c3a = _sentence("C3a", start_date=date(2024, 7, 1), max_term=Term(years=5))

        graph = SentenceGraph([c1a, c2a, c3a], last_synced_date=_LAST_SYNCED_DATE)

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(result.path_sentence_ids, ["C1a", "C2a", "C3a"])

    def test_branch_only_credits_the_longer_sibling(self) -> None:
        """C1a branches into two consecutive sentences, C1b and C1c.

        C1b (2 years) and C1c (5 years) start at the same time, so neither
        precedes the other. Only C1c will be a controlling sentence.

        The result must not depend on which order the sentences are passed to
        SentenceGraph, since C1b and C1c start simultaneously either way.
        """
        c1a = _sentence("C1a", start_date=date(2024, 1, 1), max_term=Term(years=1))
        c1b = _sentence(
            "C1b",
            parent_sentence_id="C1a",
            max_term=Term(years=2),
        )
        c1c = _sentence(
            "C1c",
            parent_sentence_id="C1a",
            max_term=Term(years=5),
        )

        shorter_sibling_first = SentenceGraph(
            [c1a, c1b, c1c], last_synced_date=_LAST_SYNCED_DATE
        ).longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )
        longer_sibling_first = SentenceGraph(
            [c1a, c1c, c1b], last_synced_date=_LAST_SYNCED_DATE
        ).longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert shorter_sibling_first is not None
        assert longer_sibling_first is not None
        self.assertEqual(shorter_sibling_first.path_sentence_ids, ["C1a", "C1c"])
        self.assertEqual(longer_sibling_first.path_sentence_ids, ["C1a", "C1c"])

    def test_sentences_in_the_middle_of_different_chains_can_start_together(
        self,
    ) -> None:
        """Two chains start at the same time. C1a and C2a are the same length,
        so they also end at the same time, which means their successors, C1b
        and C2b, also start together.
        This test checks that sentences with the same start date in the middle
        of ongoing chains are correctly evaluated.

        Chain 1:
         - C1a (1 year)
         - C1b (3 years)
         - C1c (2 years)

        Chain 2:
         - C2a (1 year)
         - C2b (4 years)

        C1a and C2a have the same end date, so C1b and C2b tie to start first. (C1a is
        controlling because it has a lower sentence id.) C2b ends later than C1b, so it
        becomes the next controlling sentence. Once C1b ends, C1c starts and ends later
        than C2b, so it takes over.

        The resulting path is C1a, C2b, C1c.
        """
        # C1a and C2a tie on end date, category, and group, so the lower
        # sentence ID breaks the tie.
        c1a = _sentence(
            "C1a",
            start_date=date(2024, 1, 1),
            max_term=Term(years=1),
            offense_category=NevadaOffenseCategory.CATEGORY_C,
            offense_group=NevadaOffenseGroup.OTHER,
        )
        c1b = _sentence(
            "C1b",
            parent_sentence_id="C1a",
            max_term=Term(years=3),
        )
        c1c = _sentence(
            "C1c",
            parent_sentence_id="C1b",
            max_term=Term(years=2),
        )

        c2a = _sentence(
            "C2a",
            start_date=date(2024, 1, 1),
            max_term=Term(years=1),
            offense_category=NevadaOffenseCategory.CATEGORY_C,
            offense_group=NevadaOffenseGroup.OTHER,
        )
        c2b = _sentence(
            "C2b",
            parent_sentence_id="C2a",
            max_term=Term(years=4),
        )

        graph = SentenceGraph(
            [c1a, c1b, c1c, c2a, c2b], last_synced_date=_LAST_SYNCED_DATE
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(result.path_sentence_ids, ["C1a", "C2b", "C1c"])

    def test_a_later_chain_is_compared_to_a_sibling_starting_at_the_same_time(
        self,
    ) -> None:
        """This test verifies that if a later-starting chain starts at the same time
        a consecutive sentence on another chain does, the correct controlling sentence
        is chosen.

        Chain 1: C1a (1 year), starting when C2b does.

        Chain 2:
         - C2a (2 years)
         - C2b (3 years)

        C1a and C2b both start the day after C2a ends (though only C2b is consecutive
        to it).
        C2b ends later than C1a, so C1a should never control.

        The resulting path should be C2a, C2b.
        """
        c2a = _sentence("C2a", start_date=date(2025, 1, 1), max_term=Term(years=2))
        c2b = _sentence(
            "C2b",
            parent_sentence_id="C2a",
            max_term=Term(years=3),
        )

        c1a = _sentence("C1a", start_date=date(2027, 1, 1), max_term=Term(years=1))

        graph = SentenceGraph([c2a, c2b, c1a], last_synced_date=_LAST_SYNCED_DATE)

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(result.path_sentence_ids, ["C2a", "C2b"])

    def test_sentences_ending_a_day_apart_are_not_treated_as_simultaneous(
        self,
    ) -> None:
        """Two chains start at the same time. C2a is one day longer than C1a,
        so they end on different days and must not be treated as ending at
        the same moment.

        Chain 1:
         - C1a (365 days)
         - C1b (3 years)

        Chain 2:
         - C2a (366 days)
         - C2b (5 years)

        C2a starts as the controlling sentence, since it's a day longer than
        C1a. When C1a ends, C1b starts while C2a is still active, and C1b
        ends after C2a does, so C1b takes over before C2a even ends. Only
        once C1b ends and C2a's successor C2b starts does C2b, which reaches
        further still, take over from C1b.

        The resulting path is C2a, C1b, C2b.
        """
        c1a = _sentence("C1a", start_date=date(2024, 1, 1), max_term=Term(days=365))
        c1b = _sentence(
            "C1b",
            parent_sentence_id="C1a",
            max_term=Term(years=3),
        )

        c2a = _sentence("C2a", start_date=date(2024, 1, 1), max_term=Term(days=366))
        c2b = _sentence(
            "C2b",
            parent_sentence_id="C2a",
            max_term=Term(years=5),
        )

        graph = SentenceGraph([c1a, c1b, c2a, c2b], last_synced_date=_LAST_SYNCED_DATE)

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(result.path_sentence_ids, ["C2a", "C1b", "C2b"])

    def test_later_chain_sharing_start_date_with_sentence_in_chain_and_chain_controls(
        self,
    ) -> None:
        """This test targets potential regressions around handling sentence starts.
        The start date of a consecutive sentence is the end of its preceding sentence
        plus one day, but new chains start ON their sentence begin date. We need to
        consider new active sentences when either a new chain starts or any sentence
        expires: but in only the latter case should the "date of change" be extended
        by one day.

        Chain 1:
         - C1a (short)
         - C1b (long), consecutive to C1a

        Chain 2:
         - C2a (medium), starting the same day C1b does

        C1b and C2a both start the day after C1a ends. C1b ends later, so C2a
        should never control.

        The resulting path should be C1a, C1b.
        """
        c1a = _sentence("C1a", start_date=date(2024, 1, 1), max_term=Term(days=100))
        c1b = _sentence(
            "C1b",
            parent_sentence_id="C1a",
            max_term=Term(days=300),
        )

        c2a = _sentence("C2a", start_date=date(2024, 4, 10), max_term=Term(days=150))

        graph = SentenceGraph([c1a, c1b, c2a], last_synced_date=_LAST_SYNCED_DATE)

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(result.path_sentence_ids, ["C1a", "C1b"])

    def test_more_severe_sentence_ending_on_same_date_becomes_controlling(
        self,
    ) -> None:
        """Two chains start at the same time and end on the same date.

        Chain 1: C1a (5 years, category C)
        Chain 2:
         - C2a (2 years)
         - C2b (3 years, category A)

        C1a controls at first because it ends later than C2a. When C2a ends, C2b starts
        and ends on the same date as C1a. C2b is more severe than C1a, so C2b becomes
        the controlling sentence.

        The resulting path is C1a, C2b.
        """
        c1a = _sentence(
            "C1a",
            start_date=date(2024, 1, 1),
            max_term=Term(years=5),
            offense_category=NevadaOffenseCategory.CATEGORY_C,
            offense_group=NevadaOffenseGroup.OTHER,
        )

        c2a = _sentence("C2a", start_date=date(2024, 1, 1), max_term=Term(years=2))
        c2b = _sentence(
            "C2b",
            parent_sentence_id="C2a",
            max_term=Term(years=3),
            offense_category=NevadaOffenseCategory.CATEGORY_A,
            offense_group=NevadaOffenseGroup.OTHER,
        )

        graph = SentenceGraph([c1a, c2a, c2b], last_synced_date=_LAST_SYNCED_DATE)

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(result.path_sentence_ids, ["C1a", "C2b"])

    def test_consecutive_start_date_derives_from_parent_end_date(self) -> None:
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=50),
                    max_term=Term(days=100),
                ),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    min_term=Term(days=20),
                    max_term=Term(days=40),
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(
            {
                "label": "S2.start_date",
                "value": "2024-04-10",
                "formula": "S1.end_date + 1 day",
                "derived_from": [
                    {
                        "label": "S1.end_date",
                        "value": "2024-04-09",
                        "formula": "S1.start_date + S1.adjusted_max_days - 1 day",
                        "derived_from": [
                            {"label": "S1.start_date", "value": "2024-01-01"},
                            {
                                "label": "S1.adjusted_max_days",
                                "value": 100,
                                "formula": (
                                    "max(0, 100 - 0) = 100 "
                                    "(S1.term_multiplier not applied)"
                                ),
                                "derived_from": [
                                    {
                                        "label": "S1.original_max_days",
                                        "value": 100,
                                        "formula": (
                                            "0y × 365.0 + 0m × 30.0 + 100d = 100 days"
                                        ),
                                        "derived_from": [
                                            {
                                                "label": "S1.original_max_days.years",
                                                "value": 0,
                                            },
                                            {
                                                "label": "S1.original_max_days.months",
                                                "value": 0,
                                            },
                                            {
                                                "label": "S1.original_max_days.days",
                                                "value": 100,
                                            },
                                        ],
                                    },
                                    {
                                        "label": "S1.term_multiplier",
                                        "value": 1.0,
                                        "formula": (
                                            "No term_multipliers rule; default 1.0"
                                        ),
                                    },
                                    {
                                        "label": "S1.jail_credit",
                                        "value": 0,
                                        "formula": (
                                            "0y × 365.0 + 0m × 30.0 + 0d = 0 days"
                                        ),
                                        "derived_from": [
                                            {
                                                "label": "S1.jail_credit.years",
                                                "value": 0,
                                            },
                                            {
                                                "label": "S1.jail_credit.months",
                                                "value": 0,
                                            },
                                            {
                                                "label": "S1.jail_credit.days",
                                                "value": 0,
                                            },
                                        ],
                                    },
                                ],
                            },
                        ],
                    },
                ],
            },
            result.sentence_terms["S2"].start_date.to_derivation_tree(),
        )

    def test_consecutive_sentence_terms_count_from_traced_start_date(self) -> None:
        """With calendar conversion, a consecutive sentence's terms count from the
        start date traced through its parent's term, so the term derivations show
        where that start date came from."""
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(months=2),
                    max_term=Term(months=4),
                ),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    min_term=Term(months=1),
                    max_term=Term(months=3),
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_CALENDAR_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        s2_terms = result.sentence_terms["S2"]
        # S2's original max term is derived from its years, months, days, and the
        # RETRO date it counts from, which is derived from its start date and jail
        # credit.
        [_, _, _, s2_retro_date] = s2_terms.adjustment.original_max_days.sources
        [s2_retro_start_date, _] = s2_retro_date.sources
        self.assertEqual(s2_terms.start_date, s2_retro_start_date)
        self.assertEqual("S1.end_date + 1 day", s2_retro_start_date.formula)

    def test_max_ped_for_single_sentence_is_start_date_plus_min_term(self) -> None:
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=40),
                    max_term=Term(days=100),
                )
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(
            assert_type(result.max_ped, TrackedValue).to_derivation_tree(),
            {
                "label": "S1.ped",
                "value": "2024-02-09",
                "formula": "S1.start_date + S1.adjusted_min_days - 1 day",
                "derived_from": [
                    {"label": "S1.start_date", "value": "2024-01-01"},
                    {
                        "label": "S1.adjusted_min_days",
                        "value": 40,
                        "formula": (
                            "max(0, 40 - 0) = 40 (S1.term_multiplier not applied)"
                        ),
                        "derived_from": [
                            {
                                "label": "S1.original_min_days",
                                "value": 40,
                                "formula": "0y × 365.0 + 0m × 30.0 + 40d = 40 days",
                                "derived_from": [
                                    {"label": "S1.original_min_days.years", "value": 0},
                                    {
                                        "label": "S1.original_min_days.months",
                                        "value": 0,
                                    },
                                    {"label": "S1.original_min_days.days", "value": 40},
                                ],
                            },
                            {
                                "label": "S1.term_multiplier",
                                "value": 1.0,
                                "formula": ("No term_multipliers rule; default 1.0"),
                            },
                            {
                                "label": "S1.jail_credit",
                                "value": 0,
                                "formula": "0y × 365.0 + 0m × 30.0 + 0d = 0 days",
                                "derived_from": [
                                    {"label": "S1.jail_credit.years", "value": 0},
                                    {"label": "S1.jail_credit.months", "value": 0},
                                    {"label": "S1.jail_credit.days", "value": 0},
                                ],
                            },
                        ],
                    },
                ],
            },
        )

    def test_max_ped_can_be_from_sentence_never_controlling_max(self) -> None:
        """Same chains as test_chains_starting_later_become_active, with min
        terms added.

        Chain 1
         - C1a (1 year)
         - C1b (3 years)
         - C1c (2 years)

        Chain 2: C2a (5 years), starting two years after C1a's start date.

        C2a becomes active in the middle of C1b, even though no sentence in its chain
        is active at the time C1a starts.
        The controlling sentences are C1a, C1b, then C2a.

        C1c never controls the MAX, but it has the latest PED, so max_ped is C1c's
        start date plus its min term.
        """
        c1a = _sentence(
            "C1a",
            start_date=date(2024, 1, 1),
            min_term=Term(days=100),
            max_term=Term(years=1),
        )
        c1b = _sentence(
            "C1b",
            parent_sentence_id="C1a",
            min_term=Term(days=200),
            max_term=Term(years=3),
        )
        c1c = _sentence(
            "C1c",
            parent_sentence_id="C1b",
            min_term=Term(days=400),
            max_term=Term(years=2),
        )

        c2a = _sentence(
            "C2a",
            start_date=date(2026, 1, 1),
            min_term=Term(days=1000),
            max_term=Term(years=5),
        )

        graph = SentenceGraph([c1a, c1b, c1c, c2a], last_synced_date=_LAST_SYNCED_DATE)

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(result.path_sentence_ids, ["C1a", "C1b", "C2a"])
        # The full shape of a PED's derivation tree is checked in
        # test_max_ped_for_single_sentence_is_start_date_plus_min_term.
        self.assertEqual("C1c.ped", assert_type(result.max_ped, TrackedValue).label)
        self.assertEqual(
            date(2029, 2, 2), assert_type(result.max_ped, TrackedValue).value
        )
        # The full shape of a consecutive sentence's start date derivation tree is
        # checked in test_consecutive_start_date_derives_from_parent_end_date.
        self.assertEqual(
            "C1c.start_date", result.sentence_terms["C1c"].start_date.label
        )
        # C1b starts 2024-12-31, the day after C1a ends, and runs 1095 days, through
        # 2027-12-30.
        self.assertEqual(
            date(2027, 12, 31), result.sentence_terms["C1c"].start_date.value
        )

    def test_max_ped_from_only_sentence_on_late_starting_chain(self) -> None:
        """Chain 1: C1a (3 years), starting 2024-01-01.

        Chain 2: C2a (1 year), starting a year after C1a. C2a is the only sentence on
        its chain.

        C2a ends before C1a, so C1a controls the MAX the whole time. C2a has the
        latest PED, so max_ped is C2a's start date plus its min term.
        """
        c1a = _sentence(
            "C1a",
            start_date=date(2024, 1, 1),
            min_term=Term(days=100),
            max_term=Term(years=3),
        )
        c2a = _sentence(
            "C2a",
            start_date=date(2025, 1, 1),
            min_term=Term(days=500),
            max_term=Term(years=1),
        )

        graph = SentenceGraph([c1a, c2a], last_synced_date=_LAST_SYNCED_DATE)

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(result.path_sentence_ids, ["C1a"])
        self.assertEqual("C2a.ped", assert_type(result.max_ped, TrackedValue).label)
        # The last day of C2a's 500 day min term, counting its start date as day one.
        self.assertEqual(
            date(2026, 5, 15), assert_type(result.max_ped, TrackedValue).value
        )


class TestSentenceGraphNoEndDateSentences(unittest.TestCase):
    """Tests for SentenceGraph.longest_path() with LIFE, LWO, and DEATH sentences."""

    def test_life_sentence_has_ped_but_no_end_date(self) -> None:
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=100),
                    sentence_type=SentenceType.LIFE,
                )
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1"], result.path_sentence_ids)
        self.assertIsNone(result.total_days)
        self.assertIsNone(result.sentence_terms["S1"].end_date)
        assert result.max_ped is not None
        self.assertEqual("S1.ped", result.max_ped.label)
        self.assertEqual(date(2024, 4, 9), result.max_ped.value)
        self.assertEqual([], result.unstarted_sentence_ids)

    def test_life_sentence_without_min_term_has_no_ped(self) -> None:
        """Nevada records life without parole as a LIFE sentence with no min
        term."""
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(),
                    sentence_type=SentenceType.LIFE,
                )
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1"], result.path_sentence_ids)
        self.assertIsNone(result.sentence_terms["S1"].sentence_ped)
        self.assertIsNone(result.max_ped)

    def test_sentences_consecutive_to_life_sentence_have_no_projected_start_date(
        self,
    ) -> None:
        """S2 runs consecutive to the LIFE sentence S1, and S3 to S2. S1 never
        ends, so neither S2 nor S3 starts, and the last PED is unknown."""
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=100),
                    sentence_type=SentenceType.LIFE,
                ),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    min_term=Term(days=50),
                    max_term=Term(days=100),
                ),
                _sentence(
                    "S3",
                    parent_sentence_id="S2",
                    min_term=Term(days=50),
                    max_term=Term(days=100),
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1"], result.path_sentence_ids)
        self.assertEqual(["S1"], list(result.sentence_terms))
        self.assertEqual(["S2", "S3"], result.unstarted_sentence_ids)
        self.assertIsNone(result.total_days)
        self.assertIsNone(result.max_ped)

    def test_concurrent_chain_runs_to_its_end_beside_life_sentence(self) -> None:
        """C1 and its consecutive sentence C2 run concurrently with the LIFE
        sentence S1. S1 controls throughout, but C2 still starts the day after C1
        ends, and its PED is later than S1's."""
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=100),
                    sentence_type=SentenceType.LIFE,
                ),
                _sentence(
                    "C1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=50),
                    max_term=Term(days=100),
                ),
                _sentence(
                    "C2",
                    parent_sentence_id="C1",
                    min_term=Term(days=50),
                    max_term=Term(days=100),
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1"], result.path_sentence_ids)
        self.assertEqual({"S1", "C1", "C2"}, set(result.sentence_terms))
        self.assertEqual([], result.unstarted_sentence_ids)
        self.assertEqual(
            date(2024, 4, 10), result.sentence_terms["C2"].start_date.value
        )
        c2_end_date = result.sentence_terms["C2"].end_date
        assert c2_end_date is not None
        self.assertEqual(date(2024, 7, 18), c2_end_date.value)
        self.assertIsNone(result.total_days)
        assert result.max_ped is not None
        self.assertEqual("C2.ped", result.max_ped.label)
        self.assertEqual(date(2024, 5, 29), result.max_ped.value)

    def test_unstarted_sentence_leaves_no_max_ped_beside_concurrent_chain(
        self,
    ) -> None:
        """As in the test above, C1 and C2 run concurrently with the LIFE sentence
        S1, and every sentence that starts has a PED. S2 runs consecutive to S1, so
        it never starts and its PED is unknown, which leaves no max PED even though
        C2's PED is known and later than S1's."""
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=100),
                    sentence_type=SentenceType.LIFE,
                ),
                _sentence(
                    "C1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=50),
                    max_term=Term(days=100),
                ),
                _sentence(
                    "C2",
                    parent_sentence_id="C1",
                    min_term=Term(days=50),
                    max_term=Term(days=100),
                ),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    min_term=Term(days=50),
                    max_term=Term(days=100),
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1"], result.path_sentence_ids)
        self.assertEqual({"S1", "C1", "C2"}, set(result.sentence_terms))
        self.assertEqual(["S2"], result.unstarted_sentence_ids)
        self.assertEqual(
            date(2024, 4, 9),
            assert_type(result.sentence_terms["S1"].sentence_ped, TrackedValue).value,
        )
        self.assertEqual(
            date(2024, 5, 29),
            assert_type(result.sentence_terms["C2"].sentence_ped, TrackedValue).value,
        )
        self.assertIsNone(result.total_days)
        self.assertIsNone(result.max_ped)

    def test_lwo_sentence_ending_a_chain_leaves_no_max_ped(self) -> None:
        """S2, an LWO sentence, runs consecutive to S1 and nothing runs beside
        them. S2 starts the day after S1 ends, so no sentence is unstarted, but S2
        has no PED, which leaves no max PED."""
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=50),
                    max_term=Term(days=100),
                ),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    sentence_type=SentenceType.LWO,
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1", "S2"], result.path_sentence_ids)
        self.assertEqual([], result.unstarted_sentence_ids)
        self.assertEqual(
            date(2024, 4, 10), result.sentence_terms["S2"].start_date.value
        )
        self.assertIsNone(result.sentence_terms["S2"].end_date)
        self.assertEqual(
            date(2024, 2, 19),
            assert_type(result.sentence_terms["S1"].sentence_ped, TrackedValue).value,
        )
        self.assertIsNone(result.sentence_terms["S2"].sentence_ped)
        self.assertIsNone(result.total_days)
        self.assertIsNone(result.max_ped)

    def test_later_chain_starting_during_life_sentence_does_not_control(
        self,
    ) -> None:
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=100),
                    sentence_type=SentenceType.LIFE,
                ),
                _sentence(
                    "S2",
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=50),
                    max_term=Term(days=100),
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1"], result.path_sentence_ids)
        self.assertEqual(date(2025, 1, 1), result.sentence_terms["S2"].start_date.value)
        assert result.max_ped is not None
        self.assertEqual("S2.ped", result.max_ped.label)

    def test_later_death_sentence_takes_control_from_life_sentence(self) -> None:
        """Neither sentence ends, so the more severe type controls once it
        starts."""
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=100),
                    sentence_type=SentenceType.LIFE,
                ),
                _sentence(
                    "S2",
                    start_date=date(2025, 1, 1),
                    sentence_type=SentenceType.DEATH,
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1", "S2"], result.path_sentence_ids)
        self.assertIsNone(result.sentence_terms["S2"].sentence_ped)
        self.assertIsNone(result.total_days)
        self.assertIsNone(result.max_ped)

    def test_later_life_sentence_does_not_take_control_from_lwo_sentence(
        self,
    ) -> None:
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    sentence_type=SentenceType.LWO,
                ),
                _sentence(
                    "S2",
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=100),
                    sentence_type=SentenceType.LIFE,
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1"], result.path_sentence_ids)
        self.assertEqual({"S1", "S2"}, set(result.sentence_terms))
        self.assertIsNone(result.max_ped)


class TestSentenceGraphActualEndDates(unittest.TestCase):
    """Tests for how SentenceGraph.longest_path uses the actual end dates of
    sentences the person has stopped serving."""

    def test_consecutive_sentence_starts_on_parents_actual_end_date(self) -> None:
        """S1 is projected to end on 2024-04-09, but the person stopped serving it
        on 2024-02-29, so S2 starts on 2024-03-01."""
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=50),
                    max_term=Term(days=100),
                    actual_end_date_exclusive=date(2024, 3, 1),
                ),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    min_term=Term(days=20),
                    max_term=Term(days=50),
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(
            {
                "label": "S2.start_date",
                "value": "2024-03-01",
                "formula": "S1.end_date + 1 day",
                "derived_from": [
                    {
                        "label": "S1.end_date",
                        "value": "2024-02-29",
                        "formula": "S1.actual_end_date_exclusive - 1 day",
                        "derived_from": [
                            {
                                "label": "S1.actual_end_date_exclusive",
                                "value": "2024-03-01",
                            }
                        ],
                    }
                ],
            },
            result.sentence_terms["S2"].start_date.to_derivation_tree(),
        )
        self.assertEqual(["S1", "S2"], result.path_sentence_ids)
        # 2024-01-01 through S2's end on 2024-04-19.
        self.assertEqual(110, assert_type(result.total_days, TrackedValue).value)

    def test_sentence_stops_controlling_on_its_actual_end_date(self) -> None:
        """C1 is projected to end after S1, but the person stopped serving C1 on
        2024-01-31, before S1 ends on 2024-02-29, so S1 controls."""
        graph = SentenceGraph(
            [
                _sentence(
                    "C1",
                    start_date=date(2024, 1, 1),
                    max_term=Term(days=100),
                    actual_end_date_exclusive=date(2024, 2, 1),
                ),
                _sentence("S1", start_date=date(2024, 1, 1), max_term=Term(days=60)),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1"], result.path_sentence_ids)
        self.assertEqual(60, assert_type(result.total_days, TrackedValue).value)

    def test_life_sentence_with_actual_end_date_starts_its_consecutive_sentence(
        self,
    ) -> None:
        """The person stopped serving the LIFE sentence S1 on 2024-05-31, so S2
        starts the next day and becomes controlling."""
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=100),
                    sentence_type=SentenceType.LIFE,
                    actual_end_date_exclusive=date(2024, 6, 1),
                ),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    min_term=Term(days=50),
                    max_term=Term(days=100),
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1", "S2"], result.path_sentence_ids)
        self.assertEqual([], result.unstarted_sentence_ids)
        self.assertEqual(date(2024, 6, 1), result.sentence_terms["S2"].start_date.value)
        # 2024-01-01 through S2's end on 2024-09-08.
        self.assertEqual(252, assert_type(result.total_days, TrackedValue).value)
        # S2's PED, 2024-06-01 + 50 days - 1 day, is later than S1's.
        self.assertEqual(
            date(2024, 7, 20), assert_type(result.max_ped, TrackedValue).value
        )

    def test_actual_end_date_on_start_date_is_ignored(self) -> None:
        """S1's actual end is its start date, so S1 runs to its projected end on
        2024-04-09."""
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    max_term=Term(days=100),
                    actual_end_date_exclusive=date(2024, 1, 1),
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertIsNone(result.sentence_terms["S1"].actual_end_date_exclusive)
        self.assertEqual(
            date(2024, 4, 9),
            assert_type(result.sentence_terms["S1"].end_date, TrackedValue).value,
        )
        self.assertEqual(100, assert_type(result.total_days, TrackedValue).value)

    def test_actual_end_date_before_computed_start_is_ignored(self) -> None:
        """S1 has no actual end date, so S2 starts after S1's projected end on
        2024-04-09. S2's actual end is before that, so S2 runs to its projected
        end on 2024-05-29."""
        graph = SentenceGraph(
            [
                _sentence("S1", start_date=date(2024, 1, 1), max_term=Term(days=100)),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    max_term=Term(days=50),
                    actual_end_date_exclusive=date(2024, 3, 1),
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(
            date(2024, 4, 10), result.sentence_terms["S2"].start_date.value
        )
        self.assertEqual(
            date(2024, 5, 29),
            assert_type(result.sentence_terms["S2"].end_date, TrackedValue).value,
        )


class TestSentenceGraphStartedConsecutiveSentences(unittest.TestCase):
    """Tests for how SentenceGraph.longest_path starts consecutive sentences that
    have their own start dates because the person has started serving them, and
    sentences whose start dates are after last_synced_date."""

    def test_started_consecutive_sentence_starts_on_its_own_start_date(
        self,
    ) -> None:
        """S1 is projected to end on 2024-04-09, but the person started serving S2
        on 2024-03-01, while still serving S1."""
        graph = SentenceGraph(
            [
                _sentence("S1", start_date=date(2024, 1, 1), max_term=Term(days=100)),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    start_date=date(2024, 3, 1),
                    max_term=Term(days=100),
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(
            {"label": "S2.start_date", "value": "2024-03-01"},
            result.sentence_terms["S2"].start_date.to_derivation_tree(),
        )
        self.assertEqual(["S1", "S2"], result.path_sentence_ids)
        # 2024-01-01 through S2's end on 2024-06-08.
        self.assertEqual(160, assert_type(result.total_days, TrackedValue).value)

    def test_sentence_consecutive_to_a_started_sentence_starts_after_it_ends(
        self,
    ) -> None:
        """S2 started on its own start date and ends on 2024-06-08, so S3, which has
        no start date of its own, starts the next day."""
        graph = SentenceGraph(
            [
                _sentence("S1", start_date=date(2024, 1, 1), max_term=Term(days=100)),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    start_date=date(2024, 3, 1),
                    max_term=Term(days=100),
                ),
                _sentence("S3", parent_sentence_id="S2", max_term=Term(days=100)),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(
            date(2024, 6, 8),
            assert_type(result.sentence_terms["S2"].end_date, TrackedValue).value,
        )
        self.assertEqual(date(2024, 6, 9), result.sentence_terms["S3"].start_date.value)
        self.assertEqual(["S1", "S2", "S3"], result.path_sentence_ids)

    def test_started_sentence_consecutive_to_a_life_sentence_starts(self) -> None:
        """The person is still serving the LIFE sentence S1, so it has no end date,
        but they started serving S2 on 2024-06-01."""
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=100),
                    sentence_type=SentenceType.LIFE,
                ),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    start_date=date(2024, 6, 1),
                    max_term=Term(days=100),
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1"], result.path_sentence_ids)
        self.assertEqual([], result.unstarted_sentence_ids)
        self.assertEqual(date(2024, 6, 1), result.sentence_terms["S2"].start_date.value)

    def test_traversal_skips_the_gap_before_a_started_consecutive_sentence(
        self,
    ) -> None:
        """S1 ends on 2024-04-09 and the person started serving S2 on 2024-06-01, so
        no sentence is active from 2024-04-10 through 2024-05-31."""
        graph = SentenceGraph(
            [
                _sentence("S1", start_date=date(2024, 1, 1), max_term=Term(days=100)),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    start_date=date(2024, 6, 1),
                    max_term=Term(days=100),
                ),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1", "S2"], result.path_sentence_ids)
        total_days = assert_type(result.total_days, TrackedValue)
        # 2024-01-01 through S2's end on 2024-09-08, including the gap.
        self.assertEqual(252, total_days.value)
        self.assertEqual(
            "S2.end_date - S1.start_date + 1 day; includes a 52-day gap with no active "
            "sentence, after S1 ended on 2024-04-09 and before S2 started on "
            "2024-06-01",
            total_days.formula,
        )

    def test_traversal_skips_the_gap_before_a_later_root_sentence(self) -> None:
        """The person stopped serving C1 on 2024-02-29 and started serving C2, on
        another chain, on 2024-03-10."""
        graph = SentenceGraph(
            [
                _sentence(
                    "C1",
                    start_date=date(2024, 1, 1),
                    max_term=Term(days=100),
                    actual_end_date_exclusive=date(2024, 3, 1),
                ),
                _sentence("C2", start_date=date(2024, 3, 10), max_term=Term(days=100)),
            ],
            last_synced_date=_LAST_SYNCED_DATE,
        )

        result = graph.longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["C1", "C2"], result.path_sentence_ids)
        total_days = assert_type(result.total_days, TrackedValue)
        # 2024-01-01 through C2's end on 2024-06-17, including the gap.
        self.assertEqual(169, total_days.value)
        self.assertEqual(
            "C2.end_date - C1.start_date + 1 day; includes a 9-day gap with no active "
            "sentence, after C1 ended on 2024-02-29 and before C2 started on "
            "2024-03-10",
            total_days.formula,
        )

    def test_consecutive_start_date_after_last_synced_date_is_ignored(self) -> None:
        """S2's start date of 2024-03-01 is after last_synced_date, so it's a
        projection, and S2 starts the day after S1 ends on 2024-04-09."""
        graph = SentenceGraph(
            [
                _sentence("S1", start_date=date(2024, 1, 1), max_term=Term(days=100)),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    start_date=date(2024, 3, 1),
                    max_term=Term(days=100),
                ),
            ],
            last_synced_date=date(2024, 2, 29),
        )

        result = graph.longest_path(
            last_synced_date=date(2024, 2, 29),
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        s2_start_date = result.sentence_terms["S2"].start_date
        self.assertEqual(date(2024, 4, 10), s2_start_date.value)
        self.assertEqual("S1.end_date + 1 day", s2_start_date.formula)
        self.assertEqual(["S1", "S2"], result.path_sentence_ids)
        # 2024-01-01 through S2's end on 2024-07-18.
        self.assertEqual(200, assert_type(result.total_days, TrackedValue).value)

    def test_consecutive_start_date_on_last_synced_date_counts(self) -> None:
        graph = SentenceGraph(
            [
                _sentence("S1", start_date=date(2024, 1, 1), max_term=Term(days=100)),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    start_date=date(2024, 3, 1),
                    max_term=Term(days=100),
                ),
            ],
            last_synced_date=date(2024, 3, 1),
        )

        result = graph.longest_path(
            last_synced_date=date(2024, 3, 1),
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(
            {"label": "S2.start_date", "value": "2024-03-01"},
            result.sentence_terms["S2"].start_date.to_derivation_tree(),
        )
        self.assertEqual(["S1", "S2"], result.path_sentence_ids)
        # 2024-01-01 through S2's end on 2024-06-08.
        self.assertEqual(160, assert_type(result.total_days, TrackedValue).value)

    def test_sentence_with_future_start_date_after_a_life_sentence_never_starts(
        self,
    ) -> None:
        """The person is still serving the LIFE sentence S1, so it has no end date,
        and S2's start date of 2024-06-01 is after last_synced_date."""
        graph = SentenceGraph(
            [
                _sentence(
                    "S1",
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=100),
                    sentence_type=SentenceType.LIFE,
                ),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    start_date=date(2024, 6, 1),
                    max_term=Term(days=100),
                ),
            ],
            last_synced_date=date(2024, 5, 31),
        )

        result = graph.longest_path(
            last_synced_date=date(2024, 5, 31),
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1"], result.path_sentence_ids)
        self.assertEqual(["S2"], result.unstarted_sentence_ids)
        self.assertEqual(["S1"], list(result.sentence_terms))

    def test_root_sentence_with_start_date_after_last_synced_date_starts_on_it(
        self,
    ) -> None:
        graph = SentenceGraph(
            [_sentence("S1", start_date=date(2024, 6, 1), max_term=Term(days=100))],
            last_synced_date=date(2024, 5, 31),
        )

        result = graph.longest_path(
            last_synced_date=date(2024, 5, 31),
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(
            {"label": "S1.start_date", "value": "2024-06-01"},
            result.sentence_terms["S1"].start_date.to_derivation_tree(),
        )
        self.assertEqual(["S1"], result.path_sentence_ids)


class TestSentenceGraphAdjustments(unittest.TestCase):
    """Tests that SentenceGraph.longest_path uses the regime's adjusted terms."""

    def test_consecutive_sentence_starts_after_parent_adjusted_end(self) -> None:
        engine = RuleEngine(
            LawRegime(
                name="HALF_TERMS",
                description="Regime that halves every term",
                effective_date=date(2020, 1, 1),
                use_calendar_term_conversion=False,
                days_per_month=30.0,
                days_per_year=365.0,
                months_to_days=None,
                term_multipliers=[
                    TermMultiplierRule(
                        name="half_term_reduction",
                        description="50% reduction on both terms",
                        when=None,
                        multiplier=0.5,
                        applies_to=[
                            ReductionTarget(term=TermType.MAX_TERM, when=None),
                            ReductionTarget(term=TermType.MIN_TERM, when=None),
                        ],
                        statute=None,
                    )
                ],
                credit_rates=[],
                credit_caps=[],
                earned_credits=[],
                earning_stops=None,
                projected_durations={},
                earning_delays=[],
                projected_dates={},
            )
        )
        s1 = _sentence(
            "S1",
            start_date=date(2024, 1, 1),
            min_term=Term(days=100),
            max_term=Term(days=200),
        )
        s2 = _sentence(
            "S2",
            parent_sentence_id="S1",
            min_term=Term(days=60),
            max_term=Term(days=80),
        )

        result = SentenceGraph(
            [s1, s2], last_synced_date=_LAST_SYNCED_DATE
        ).longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(engine),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1", "S2"], result.path_sentence_ids)
        # 100 + 40 adjusted days.
        self.assertEqual(140, assert_type(result.total_days, TrackedValue).value)
        # S1 runs 100 adjusted days, 2024-01-01 through 2024-04-09.
        self.assertEqual(
            date(2024, 4, 9),
            assert_type(result.sentence_terms["S1"].end_date, TrackedValue).value,
        )
        self.assertEqual(
            date(2024, 4, 10), result.sentence_terms["S2"].start_date.value
        )
        # The last day of S2's 30 adjusted min days, counting its start date as day one.
        self.assertEqual(
            date(2024, 5, 9), assert_type(result.max_ped, TrackedValue).value
        )

    def test_root_jail_credit_moves_consecutive_sentence_start_date(self) -> None:
        s1 = _sentence(
            "S1",
            start_date=date(2024, 1, 1),
            min_term=Term(days=50),
            max_term=Term(days=100),
            initial_time_served=Term(days=30),
        )
        s2 = _sentence(
            "S2",
            parent_sentence_id="S1",
            min_term=Term(days=20),
            max_term=Term(days=40),
        )

        result = SentenceGraph(
            [s1, s2], last_synced_date=_LAST_SYNCED_DATE
        ).longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1", "S2"], result.path_sentence_ids)
        # S1's 100 day max term less 30 days of jail credit, plus S2's full 40 days.
        self.assertEqual(110, assert_type(result.total_days, TrackedValue).value)
        # S1 runs 70 days, 2024-01-01 through 2024-03-10.
        self.assertEqual(
            date(2024, 3, 11), result.sentence_terms["S2"].start_date.value
        )

    def test_consecutive_sentence_jail_credit_is_ignored(self) -> None:
        """NDOC posts a consecutive sentence's jail credit as a CS_JC earned credit,
        so the jail credit on S2 itself doesn't count."""
        s1 = _sentence(
            "S1",
            start_date=date(2024, 1, 1),
            min_term=Term(days=50),
            max_term=Term(days=100),
        )
        s2 = _sentence(
            "S2",
            parent_sentence_id="S1",
            min_term=Term(days=20),
            max_term=Term(days=40),
            initial_time_served=Term(days=30),
        )

        result = SentenceGraph(
            [s1, s2], last_synced_date=_LAST_SYNCED_DATE
        ).longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(_NO_ADJUSTMENT_ENGINE),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(["S1", "S2"], result.path_sentence_ids)
        # S1's 100 day max term plus S2's full 40 days.
        self.assertEqual(140, assert_type(result.total_days, TrackedValue).value)
        s2_adjustment = result.sentence_terms["S2"].adjustment
        self.assertEqual(0, s2_adjustment.jail_credit.value)
        self.assertEqual(40, s2_adjustment.adjusted_max_days.value)
        # S2 starts the day after S1's 100 days, and counts from its own start.
        self.assertEqual(date(2024, 4, 10), s2_adjustment.retro_date.value)

    def test_calendar_conversion_counts_from_inherited_start_date(self) -> None:
        engine = RuleEngine(
            LawRegime(
                name="CALENDAR",
                description="Regime that converts terms using the calendar",
                effective_date=date(2020, 1, 1),
                use_calendar_term_conversion=True,
                days_per_month=30.0,
                days_per_year=365.0,
                months_to_days=None,
                term_multipliers=[],
                credit_rates=[],
                credit_caps=[],
                earned_credits=[],
                earning_stops=None,
                projected_durations={},
                earning_delays=[],
                projected_dates={},
            )
        )
        s1 = _sentence(
            "S1",
            start_date=date(2024, 1, 1),
            min_term=Term(days=31),
            max_term=Term(days=31),
        )
        s2 = _sentence(
            "S2",
            parent_sentence_id="S1",
            min_term=Term(months=1),
            max_term=Term(months=1),
        )

        result = SentenceGraph(
            [s1, s2], last_synced_date=_LAST_SYNCED_DATE
        ).longest_path(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            engine_for=_engine_for_every_sentence(engine),
            earned_credit_history=None,
        )

        assert result is not None
        self.assertEqual(date(2024, 2, 1), result.sentence_terms["S2"].start_date.value)
        # One month from 2024-02-01 is 29 days, since 2024 is a leap year.
        self.assertEqual(29, result.sentence_terms["S2"].total_days.value)


_ALL_TERMS = [
    ReductionTarget(term=TermType.MAX_TERM, when=None),
    ReductionTarget(term=TermType.MIN_TERM, when=None),
]
# A regime with no reductions and flat conversion that takes earned credits off both
# terms: STAT credits reach active sentences, and MR_SV_EC credits the terms they name.
_EARNED_CREDIT_ENGINE = RuleEngine(
    LawRegime(
        name="EARNED_CREDITS",
        description="Regime that only applies earned credits",
        effective_date=date(2020, 1, 1),
        use_calendar_term_conversion=False,
        days_per_month=30.0,
        days_per_year=365.0,
        months_to_days=None,
        term_multipliers=[],
        credit_rates=[],
        credit_caps=[],
        earned_credits=[
            EarnedCreditRule(
                name="stat_credits",
                description="STAT credits reduce sentences active in their date ranges",
                when=None,
                credit_types=frozenset({NevadaCreditType.STAT}),
                term_selection_strategy=EarnedCreditTermSelectionStrategy.ACTIVE_SENTENCES,
                applies_to_terms=_ALL_TERMS,
                statute=None,
            ),
            EarnedCreditRule(
                name="merit_credits",
                description="MR_SV_EC credits reduce the terms they name",
                when=None,
                credit_types=frozenset({NevadaCreditType.MR_SV_EC}),
                term_selection_strategy=EarnedCreditTermSelectionStrategy.SPECIFIED_TERMS,
                applies_to_terms=_ALL_TERMS,
                statute=None,
            ),
        ],
        earning_stops=None,
        projected_dates={},
        projected_durations={},
        earning_delays=[],
    )
)


def _credit(
    credit_id: str,
    credit_type: NevadaCreditType,
    days: int,
    date_range_start_date: date,
    date_range_end_date: date,
    *,
    specified_terms: frozenset[CreditTarget] = frozenset(),
) -> EarnedCredit:
    return EarnedCredit(
        credit_id=credit_id,
        credit_type=credit_type,
        days=days,
        granted_date=date_range_end_date,
        credit_type_description="Test credit",
        note="",
        posted_by="test_user_1",
        date_range_start_date=date_range_start_date,
        date_range_end_date=date_range_end_date,
        specified_terms=specified_terms,
    )


def _earned_credit_terms(
    sentences: list[Sentence], earned_credits: list[EarnedCredit]
) -> dict[str, SentenceTermCalculation]:
    """Returns the term calculation for each sentence under a regime that only
    applies earned_credits."""
    longest_path = SentenceGraph(
        sentences, last_synced_date=_LAST_SYNCED_DATE
    ).longest_path(
        last_synced_date=_LAST_SYNCED_DATE,
        discipline_records=_NO_DISCIPLINE,
        engine_for=_engine_for_every_sentence(_EARNED_CREDIT_ENGINE),
        earned_credit_history=EarnedCreditHistory(
            current_date=_LAST_SYNCED_DATE, credits=earned_credits
        ),
    )
    if longest_path is None:
        raise ValueError("Expected a longest path")
    return longest_path.sentence_terms


def _applied_credit_ids(term_calculation: SentenceTermCalculation) -> frozenset[str]:
    if term_calculation.adjustment.earned_credits is None:
        raise ValueError("Expected the calculation to have an earned credit history")
    return term_calculation.adjustment.earned_credits.credit_ids


class TestSentenceGraphEarnedCredits(unittest.TestCase):
    """Tests that SentenceGraph applies earned credits to the sentences that were
    active during their date ranges, or to the terms they name."""

    def test_credit_during_the_parent_shortens_it_and_moves_the_childs_start(
        self,
    ) -> None:
        terms = _earned_credit_terms(
            [
                _sentence(
                    "S1",
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=100),
                    max_term=Term(days=365),
                ),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    min_term=Term(days=50),
                    max_term=Term(days=200),
                ),
            ],
            [
                _credit(
                    "C1", NevadaCreditType.STAT, 30, date(2025, 2, 1), date(2025, 2, 28)
                )
            ],
        )

        self.assertEqual(335, terms["S1"].total_days.value)
        self.assertEqual(frozenset({"C1"}), _applied_credit_ids(terms["S1"]))
        # S1's last day is 2025-01-01 + 335 days - 1, so S2 starts the day after.
        self.assertEqual(
            date(2025, 12, 1), assert_type(terms["S1"].end_date, TrackedValue).value
        )
        self.assertEqual(date(2025, 12, 2), terms["S2"].start_date.value)
        # The credit's date range ended before S2 started, so it does not reach S2.
        self.assertEqual(200, terms["S2"].total_days.value)
        self.assertEqual(frozenset(), _applied_credit_ids(terms["S2"]))

    def test_credit_dated_after_the_actual_end_reduces_no_sentence(self) -> None:
        """The person stopped serving S1 on 2025-02-28, before its projected end, and
        started serving S2 on 2025-06-01. C1's date range falls in the gap between
        them."""
        terms = _earned_credit_terms(
            [
                _sentence(
                    "S1",
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=100),
                    max_term=Term(days=365),
                    actual_end_date_exclusive=date(2025, 3, 1),
                ),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    start_date=date(2025, 6, 1),
                    min_term=Term(days=50),
                    max_term=Term(days=200),
                ),
            ],
            [
                _credit(
                    "C1", NevadaCreditType.STAT, 30, date(2025, 4, 1), date(2025, 4, 30)
                )
            ],
        )

        self.assertEqual(frozenset(), _applied_credit_ids(terms["S1"]))
        self.assertEqual(frozenset(), _applied_credit_ids(terms["S2"]))

    def test_credit_during_the_child_reduces_only_the_child(self) -> None:
        terms = _earned_credit_terms(
            [
                _sentence(
                    "S1",
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=100),
                    max_term=Term(days=365),
                ),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    min_term=Term(days=50),
                    max_term=Term(days=200),
                ),
            ],
            [
                _credit(
                    "C1", NevadaCreditType.STAT, 20, date(2026, 1, 1), date(2026, 1, 31)
                )
            ],
        )

        self.assertEqual(365, terms["S1"].total_days.value)
        self.assertEqual(date(2026, 1, 1), terms["S2"].start_date.value)
        self.assertEqual(180, terms["S2"].total_days.value)
        self.assertEqual(30, terms["S2"].adjustment.adjusted_min_days.value)
        self.assertEqual(frozenset({"C1"}), _applied_credit_ids(terms["S2"]))

    def test_credit_reduces_every_concurrent_sentence(self) -> None:
        terms = _earned_credit_terms(
            [
                _sentence(
                    "S1",
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=100),
                    max_term=Term(days=365),
                ),
                _sentence(
                    "S2",
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=50),
                    max_term=Term(days=200),
                ),
            ],
            [
                _credit(
                    "C1", NevadaCreditType.STAT, 30, date(2025, 3, 1), date(2025, 3, 31)
                )
            ],
        )

        self.assertEqual(335, terms["S1"].total_days.value)
        self.assertEqual(170, terms["S2"].total_days.value)

    def test_credit_after_a_concurrent_sentence_ends_misses_it(self) -> None:
        terms = _earned_credit_terms(
            [
                _sentence(
                    "S1",
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=100),
                    max_term=Term(days=365),
                ),
                _sentence(
                    "S2",
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=50),
                    max_term=Term(days=200),
                ),
            ],
            # S2 ends on 2025-07-19, 200 days after its start.
            [
                _credit(
                    "C1", NevadaCreditType.STAT, 30, date(2025, 8, 1), date(2025, 8, 31)
                )
            ],
        )

        self.assertEqual(335, terms["S1"].total_days.value)
        self.assertEqual(200, terms["S2"].total_days.value)

    def test_merit_credit_reduces_the_child_it_names_before_it_starts(self) -> None:
        terms = _earned_credit_terms(
            [
                _sentence(
                    "S1",
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=100),
                    max_term=Term(days=365),
                ),
                _sentence(
                    "S2",
                    parent_sentence_id="S1",
                    min_term=Term(days=50),
                    max_term=Term(days=200),
                ),
            ],
            [
                _credit(
                    "M1",
                    NevadaCreditType.MR_SV_EC,
                    60,
                    date(2025, 3, 1),
                    date(2025, 3, 31),
                    specified_terms=frozenset(
                        {CreditTarget(sentence_id="S2", term=TermType.MAX_TERM)}
                    ),
                )
            ],
        )

        self.assertEqual(365, terms["S1"].total_days.value)
        self.assertEqual(140, terms["S2"].total_days.value)
        # The credit names only S2's max term.
        self.assertEqual(50, terms["S2"].adjustment.adjusted_min_days.value)
        self.assertEqual(date(2026, 1, 1), terms["S2"].start_date.value)

    def test_credit_during_jail_credit_time_counts(self) -> None:
        # The 30 days of jail credit put the RETRO date at 2024-12-02.
        terms = _earned_credit_terms(
            [
                _sentence(
                    "S1",
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=100),
                    max_term=Term(days=365),
                    initial_time_served=Term(days=30),
                )
            ],
            [
                _credit(
                    "C1",
                    NevadaCreditType.STAT,
                    10,
                    date(2024, 11, 1),
                    date(2024, 12, 1),
                ),
                _credit(
                    "C2",
                    NevadaCreditType.STAT,
                    10,
                    date(2024, 12, 2),
                    date(2024, 12, 31),
                ),
            ],
        )

        # 365 - 30 days of jail credit - the 10 days of C2. C1's date range ended
        # the day before RETRO.
        self.assertEqual(325, terms["S1"].total_days.value)
        self.assertEqual(frozenset({"C2"}), _applied_credit_ids(terms["S1"]))


if __name__ == "__main__":
    unittest.main()
