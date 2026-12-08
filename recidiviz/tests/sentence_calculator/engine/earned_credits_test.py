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
"""Tests for recidiviz/sentence_calculator/engine/earned_credits.py."""

import unittest
from datetime import date

from recidiviz.sentence_calculator.engine.earned_credits import (
    IneligibleSpecifiedTermError,
    select_earned_credits,
)
from recidiviz.sentence_calculator.engine.rule_engine import RuleEngine
from recidiviz.sentence_calculator.models.conditions import (
    ConditionOperator,
    FieldCondition,
)
from recidiviz.sentence_calculator.models.inputs import (
    CreditTarget,
    EarnedCredit,
    EarnedCreditHistory,
    Sentence,
    SentenceStatus,
    Term,
    TermType,
)
from recidiviz.sentence_calculator.models.outputs import AppliedEarnedCredits
from recidiviz.sentence_calculator.models.rules import (
    EarnedCreditRule,
    EarnedCreditTermSelectionStrategy,
    LawRegime,
    ReductionTarget,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaCreditType,
    NevadaOffenseCategory,
    NevadaOffenseGroup,
    NevadaSentence,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue

_START_DATE = date(2024, 1, 1)
_CURRENT_DATE = date(2024, 12, 31)
# Selection ignores the date the state granted a credit.
_GRANTED_DATE = date(2025, 1, 15)
_FEBRUARY_2024 = (date(2024, 2, 1), date(2024, 2, 29))
_MARCH_2024 = (date(2024, 3, 1), date(2024, 3, 31))


def _sentence(sentence_id: str, offense_group: NevadaOffenseGroup) -> Sentence:
    return NevadaSentence(  # pylint: disable=abstract-class-instantiated
        sentence_id=sentence_id,
        offense_id=9999,
        status=SentenceStatus.ACTIVE,
        min_term=Term(years=1),
        max_term=Term(years=3),
        offense_category=NevadaOffenseCategory.CATEGORY_C,
        offense_group=offense_group,
    )


_NONVIOLENT_SENTENCE = _sentence("S1", NevadaOffenseGroup.OTHER)
_VIOLENT_SENTENCE = _sentence("S1", NevadaOffenseGroup.VIOLENCE)

_IS_NOT_VIOLENT = FieldCondition(
    field="offense_group",
    operator=ConditionOperator.NOT_EQUALS,
    value=NevadaOffenseGroup.VIOLENCE,
)
_ENGINE = RuleEngine(
    LawRegime(
        name="TEST_REGIME",
        description="Test regime",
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
                name="stat_and_work_credits",
                description="Reduce active sentences, the min term if nonviolent",
                when=None,
                credit_types=frozenset({NevadaCreditType.STAT, NevadaCreditType.WORK}),
                term_selection_strategy=EarnedCreditTermSelectionStrategy.ACTIVE_SENTENCES,
                applies_to_terms=[
                    ReductionTarget(term=TermType.MAX_TERM, when=None),
                    ReductionTarget(term=TermType.MIN_TERM, when=_IS_NOT_VIOLENT),
                ],
                statute=None,
            ),
            EarnedCreditRule(
                name="merit_credits",
                description="Reduce the terms they name, the min term if nonviolent",
                when=None,
                credit_types=frozenset({NevadaCreditType.MR_SV_EC}),
                term_selection_strategy=EarnedCreditTermSelectionStrategy.SPECIFIED_TERMS,
                applies_to_terms=[
                    ReductionTarget(term=TermType.MAX_TERM, when=None),
                    ReductionTarget(term=TermType.MIN_TERM, when=_IS_NOT_VIOLENT),
                ],
                statute=None,
            ),
        ],
        projected_dates={},
        earning_stops=None,
        projected_durations={},
        earning_delays=[],
    )
)


def _credit(
    credit_id: str,
    credit_type: NevadaCreditType,
    days: int,
    date_range: tuple[date, date] | None,
    *,
    specified_terms: frozenset[CreditTarget] = frozenset(),
) -> EarnedCredit:
    return EarnedCredit(
        credit_id=credit_id,
        credit_type=credit_type,
        days=days,
        granted_date=_GRANTED_DATE,
        credit_type_description="Test credit",
        note="",
        posted_by="test_user_1",
        date_range_start_date=date_range[0] if date_range else None,
        date_range_end_date=date_range[1] if date_range else None,
        specified_terms=specified_terms,
    )


def _select(
    earned_credits: list[EarnedCredit],
    *,
    sentence: Sentence = _NONVIOLENT_SENTENCE,
    retro_date: date = _START_DATE,
    max_term_days_to_cover: int = 365,
) -> AppliedEarnedCredits:
    return select_earned_credits(
        sentence=sentence,
        start_date=TrackedValue.input(_START_DATE, "S1.start_date"),
        retro_date=TrackedValue.input(retro_date, "S1.retro_date"),
        max_term_days_to_cover=TrackedValue.input(
            max_term_days_to_cover, "S1.max_days_to_cover"
        ),
        earned_credit_history=EarnedCreditHistory(
            current_date=_CURRENT_DATE, credits=earned_credits
        ),
        engine=_ENGINE,
    )


def _named(*targets: tuple[str, TermType]) -> frozenset[CreditTarget]:
    return frozenset(
        CreditTarget(sentence_id=sentence_id, term=term)
        for sentence_id, term in targets
    )


class TestActiveSentenceCredits(unittest.TestCase):
    """Tests for credits whose rule applies to the sentences active during the
    credit's date range."""

    def test_no_credits_reduce_nothing(self) -> None:
        applied = _select([])

        self.assertEqual(0, applied.days_for_term(TermType.MIN_TERM).value)
        self.assertEqual(0, applied.days_for_term(TermType.MAX_TERM).value)
        self.assertEqual(frozenset(), applied.credit_ids)

    def test_credit_during_the_sentence_reduces_both_terms(self) -> None:
        applied = _select(
            [
                _credit("C1", NevadaCreditType.STAT, 20, _FEBRUARY_2024),
                _credit("C2", NevadaCreditType.WORK, 10, _FEBRUARY_2024),
            ]
        )

        self.assertEqual(30, applied.days_for_term(TermType.MIN_TERM).value)
        self.assertEqual(30, applied.days_for_term(TermType.MAX_TERM).value)
        self.assertEqual(frozenset({"C1", "C2"}), applied.credit_ids)

    def test_rule_decides_which_terms_a_credit_reduces(self) -> None:
        applied = _select(
            [_credit("C1", NevadaCreditType.STAT, 20, _FEBRUARY_2024)],
            sentence=_VIOLENT_SENTENCE,
        )

        self.assertEqual(0, applied.days_for_term(TermType.MIN_TERM).value)
        self.assertEqual(20, applied.days_for_term(TermType.MAX_TERM).value)

    def test_credit_whose_date_range_ends_before_the_retro_date_is_left_out(
        self,
    ) -> None:
        applied = _select(
            [
                _credit(
                    "C1",
                    NevadaCreditType.STAT,
                    20,
                    (date(2023, 11, 1), date(2023, 11, 30)),
                )
            ],
            retro_date=date(2023, 12, 1),
        )

        self.assertEqual(0, applied.days_for_term(TermType.MAX_TERM).value)
        self.assertEqual(frozenset(), applied.credit_ids)

    def test_credit_whose_date_range_ends_on_the_retro_date_counts(self) -> None:
        applied = _select(
            [
                _credit(
                    "C1",
                    NevadaCreditType.STAT,
                    20,
                    (date(2023, 11, 2), date(2023, 12, 1)),
                )
            ],
            retro_date=date(2023, 12, 1),
        )

        self.assertEqual(20, applied.days_for_term(TermType.MAX_TERM).value)

    def test_credit_whose_date_range_starts_after_the_sentence_ends_is_left_out(
        self,
    ) -> None:
        # With no credits the last day served is 2024-12-30, 365 days from the start.
        applied = _select(
            [
                _credit(
                    "C1",
                    NevadaCreditType.STAT,
                    20,
                    (date(2024, 12, 31), date(2025, 1, 30)),
                )
            ]
        )

        self.assertEqual(0, applied.days_for_term(TermType.MAX_TERM).value)
        self.assertEqual(frozenset(), applied.credit_ids)

    def test_credit_whose_date_range_starts_on_the_last_day_served_counts(
        self,
    ) -> None:
        applied = _select(
            [
                _credit(
                    "C1",
                    NevadaCreditType.STAT,
                    20,
                    (date(2024, 12, 30), date(2025, 1, 29)),
                )
            ]
        )

        self.assertEqual(20, applied.days_for_term(TermType.MAX_TERM).value)

    def test_credits_shorten_the_sentence_for_the_credits_after_them(self) -> None:
        # C1 moves the last day served from 2024-12-30 to 2024-10-01, so C2's
        # November date range comes after the sentence ends, though it would not
        # without C1.
        applied = _select(
            [
                _credit(
                    "C2",
                    NevadaCreditType.WORK,
                    10,
                    (date(2024, 11, 1), date(2024, 11, 30)),
                ),
                _credit("C1", NevadaCreditType.STAT, 90, _FEBRUARY_2024),
            ],
            max_term_days_to_cover=365,
        )

        self.assertEqual(90, applied.days_for_term(TermType.MAX_TERM).value)
        self.assertEqual(frozenset({"C1"}), applied.credit_ids)

    def test_credits_with_the_same_date_range_are_ordered_by_id(self) -> None:
        # A 365 day credit ends the sentence before its own date range starts, so a
        # credit with the same date range counts only if it comes first.
        long_credit_first = _select(
            [
                _credit("A", NevadaCreditType.STAT, 365, _FEBRUARY_2024),
                _credit("B", NevadaCreditType.WORK, 10, _FEBRUARY_2024),
            ]
        )
        short_credit_first = _select(
            [
                _credit("A", NevadaCreditType.WORK, 10, _FEBRUARY_2024),
                _credit("B", NevadaCreditType.STAT, 365, _FEBRUARY_2024),
            ]
        )

        self.assertEqual(frozenset({"A"}), long_credit_first.credit_ids)
        self.assertEqual(frozenset({"A", "B"}), short_credit_first.credit_ids)

    def test_negative_credit_cancels_an_earlier_credit(self) -> None:
        applied = _select(
            [
                _credit("C1", NevadaCreditType.WORK, 10, _FEBRUARY_2024),
                _credit("C2", NevadaCreditType.WORK, -10, _MARCH_2024),
            ]
        )

        self.assertEqual(0, applied.days_for_term(TermType.MAX_TERM).value)
        self.assertEqual(frozenset({"C1", "C2"}), applied.credit_ids)

    def test_credits_that_total_less_than_zero_add_to_the_term(self) -> None:
        applied = _select([_credit("C1", NevadaCreditType.WORK, -10, _FEBRUARY_2024)])

        self.assertEqual(-10, applied.days_for_term(TermType.MAX_TERM).value)
        self.assertEqual(frozenset({"C1"}), applied.credit_ids)

    def test_credit_reduces_the_sentence_whatever_terms_it_names(self) -> None:
        # The rule checks only the date range, so the terms each credit names, on S1
        # or on another sentence, don't matter.
        applied = _select(
            [
                _credit(
                    "C1",
                    NevadaCreditType.STAT,
                    20,
                    _FEBRUARY_2024,
                    specified_terms=_named(("S1", TermType.MAX_TERM)),
                ),
                _credit(
                    "C2",
                    NevadaCreditType.STAT,
                    5,
                    _FEBRUARY_2024,
                    specified_terms=_named(("S2", TermType.MAX_TERM)),
                ),
            ]
        )

        self.assertEqual(25, applied.days_for_term(TermType.MIN_TERM).value)
        self.assertEqual(25, applied.days_for_term(TermType.MAX_TERM).value)
        self.assertEqual(frozenset({"C1", "C2"}), applied.credit_ids)

    def test_credit_naming_the_sentence_outside_its_date_range_is_left_out(
        self,
    ) -> None:
        applied = _select(
            [
                _credit(
                    "C1",
                    NevadaCreditType.STAT,
                    20,
                    (date(2025, 2, 1), date(2025, 2, 28)),
                    specified_terms=_named(("S1", TermType.MAX_TERM)),
                )
            ]
        )

        self.assertEqual(0, applied.days_for_term(TermType.MAX_TERM).value)
        self.assertEqual(frozenset(), applied.credit_ids)

    def test_credit_with_no_date_range_fails(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Earned credit \[C1\] of type \[STAT\] has date_range_start_date \[None\] "
            r"and date_range_end_date \[None\], but earned_credits rule "
            r"\[stat_and_work_credits\] applies to active sentences, so it reduces "
            r"the sentences active during a credit's date range\. Give the credit "
            r"both dates of its date range\.$",
        ):
            _select([_credit("C1", NevadaCreditType.STAT, 20, None)])

    def test_derivation_names_each_credit(self) -> None:
        applied = _select(
            [
                _credit("C1", NevadaCreditType.STAT, 20, _FEBRUARY_2024),
                _credit("C2", NevadaCreditType.WORK, 10, _MARCH_2024),
            ]
        )

        self.assertEqual(
            {
                "label": "S1.earned_credit_days_max_term",
                "value": 30,
                "formula": "C1.days + C2.days",
                "derived_from": [
                    {"label": "C1.days", "value": 20},
                    {"label": "C2.days", "value": 10},
                ],
            },
            applied.days_for_term(TermType.MAX_TERM).to_derivation_tree(),
        )

    def test_derivation_shows_credits_that_add_to_the_term(self) -> None:
        applied = _select(
            [
                _credit("C1", NevadaCreditType.WORK, 10, _FEBRUARY_2024),
                _credit("C2", NevadaCreditType.WORK, -25, _MARCH_2024),
            ]
        )

        self.assertEqual(
            {
                "label": "S1.earned_credit_days_max_term",
                "value": -15,
                "formula": "C1.days + C2.days",
                "derived_from": [
                    {"label": "C1.days", "value": 10},
                    {"label": "C2.days", "value": -25},
                ],
            },
            applied.days_for_term(TermType.MAX_TERM).to_derivation_tree(),
        )


class TestSpecifiedTermCredits(unittest.TestCase):
    """Tests for credits whose rule applies to the terms the credit names."""

    def test_credit_reduces_the_terms_it_names_whatever_its_date_range(self) -> None:
        for date_range in [
            None,
            (date(2023, 6, 1), date(2023, 6, 30)),
            (date(2025, 1, 1), date(2025, 1, 31)),
        ]:
            with self.subTest(date_range=date_range):
                applied = _select(
                    [
                        _credit(
                            "C1",
                            NevadaCreditType.MR_SV_EC,
                            60,
                            date_range,
                            specified_terms=_named(("S1", TermType.MAX_TERM)),
                        )
                    ]
                )

                self.assertEqual(60, applied.days_for_term(TermType.MAX_TERM).value)
                self.assertEqual(0, applied.days_for_term(TermType.MIN_TERM).value)

    def test_credit_reduces_each_term_it_names(self) -> None:
        applied = _select(
            [
                _credit(
                    "C1",
                    NevadaCreditType.MR_SV_EC,
                    60,
                    None,
                    specified_terms=_named(
                        ("S1", TermType.MIN_TERM), ("S1", TermType.MAX_TERM)
                    ),
                )
            ]
        )

        self.assertEqual(60, applied.days_for_term(TermType.MIN_TERM).value)
        self.assertEqual(60, applied.days_for_term(TermType.MAX_TERM).value)

    def test_credit_naming_no_terms_reduces_nothing_during_its_date_range(
        self,
    ) -> None:
        # The rule checks only the terms, so S1 being active during the credit's
        # date range doesn't matter.
        applied = _select(
            [_credit("C1", NevadaCreditType.MR_SV_EC, 60, _FEBRUARY_2024)]
        )

        self.assertEqual(0, applied.days_for_term(TermType.MIN_TERM).value)
        self.assertEqual(0, applied.days_for_term(TermType.MAX_TERM).value)
        self.assertEqual(frozenset(), applied.credit_ids)

    def test_credit_naming_no_terms_and_no_date_range_reduces_nothing(self) -> None:
        applied = _select([_credit("C1", NevadaCreditType.MR_SV_EC, 60, None)])

        self.assertEqual(0, applied.days_for_term(TermType.MAX_TERM).value)
        self.assertEqual(frozenset(), applied.credit_ids)

    def test_credit_naming_another_sentence_reduces_nothing(self) -> None:
        # The credit's date range overlaps S1, but the rule checks only the terms.
        applied = _select(
            [
                _credit(
                    "C1",
                    NevadaCreditType.MR_SV_EC,
                    60,
                    _FEBRUARY_2024,
                    specified_terms=_named(("S2", TermType.MAX_TERM)),
                )
            ]
        )

        self.assertEqual(0, applied.days_for_term(TermType.MAX_TERM).value)
        self.assertEqual(frozenset(), applied.credit_ids)

    def test_credit_naming_a_term_its_rule_does_not_reduce_fails(self) -> None:
        # The rule reduces the min term only for nonviolent offenses.
        with self.assertRaisesRegex(
            IneligibleSpecifiedTermError,
            r"^Earned credit \[C1\] of type \[MR_SV_EC\] names the terms "
            r"\['min_term'\] of sentence \[S1\], but earned_credits rule "
            r"\[merit_credits\] doesn't let it reduce them: merit_credits applies to "
            r"every sentence; doesn't reduce min_term because applies_to_terms "
            r"min_term doesn't match offense_group=VIOLENCE; reduces max_term "
            r"because applies_to_terms lists max_term with no conditions\. Correct "
            r"the credit's specified terms, or the rule's applies_to_terms if the "
            r"rule is wrong\.$",
        ):
            _select(
                [
                    _credit(
                        "C1",
                        NevadaCreditType.MR_SV_EC,
                        60,
                        None,
                        specified_terms=_named(
                            ("S1", TermType.MIN_TERM), ("S1", TermType.MAX_TERM)
                        ),
                    )
                ],
                sentence=_VIOLENT_SENTENCE,
            )

    def test_credit_naming_an_eligible_term_of_a_violent_sentence_counts(
        self,
    ) -> None:
        applied = _select(
            [
                _credit(
                    "C1",
                    NevadaCreditType.MR_SV_EC,
                    60,
                    None,
                    specified_terms=_named(("S1", TermType.MAX_TERM)),
                )
            ],
            sentence=_VIOLENT_SENTENCE,
        )

        self.assertEqual(0, applied.days_for_term(TermType.MIN_TERM).value)
        self.assertEqual(60, applied.days_for_term(TermType.MAX_TERM).value)

    def test_credit_shortens_the_sentence_for_the_active_credits(self) -> None:
        # The merit credit moves the last day served from 2024-12-30 to 2024-10-31,
        # so the stat credit's November date range comes too late.
        applied = _select(
            [
                _credit(
                    "C1",
                    NevadaCreditType.MR_SV_EC,
                    60,
                    None,
                    specified_terms=_named(("S1", TermType.MAX_TERM)),
                ),
                _credit(
                    "C2",
                    NevadaCreditType.STAT,
                    20,
                    (date(2024, 11, 1), date(2024, 11, 30)),
                ),
            ],
            max_term_days_to_cover=365,
        )

        self.assertEqual(60, applied.days_for_term(TermType.MAX_TERM).value)
        self.assertEqual(frozenset({"C1"}), applied.credit_ids)
