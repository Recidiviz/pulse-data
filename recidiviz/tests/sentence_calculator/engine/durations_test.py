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
"""Tests for recidiviz/sentence_calculator/engine/durations.py."""

import unittest
from datetime import date

from recidiviz.sentence_calculator.engine.durations import (
    TermDivision,
    divide_term,
    evaluate_durations,
)
from recidiviz.sentence_calculator.models.inputs import Term
from recidiviz.sentence_calculator.models.rules import (
    DurationRule,
    DurationTermSource,
    LawRegime,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue
from recidiviz.utils.types import assert_type

# The Time Comp Handbook's days in 1 through 12 months.
_MONTHS_TO_DAYS = [30, 60, 91, 121, 152, 182, 213, 243, 273, 304, 334, 365]
_DURATION_NAME = "community_supervision_term"


def _rule(
    *,
    whole_months: bool,
    round_up_at_days: int | None,
    minimum_months: int | None,
) -> DurationRule:
    return DurationRule(
        name="one_seventh",
        description="One seventh of the term",
        of=DurationTermSource.UNADJUSTED_MAX_TERM,
        divisor=7,
        whole_months=whole_months,
        round_up_at_days=round_up_at_days,
        minimum_months=minimum_months,
        statute=None,
    )


def _regime(rule: DurationRule) -> LawRegime:
    return LawRegime(
        name="TEST_REGIME",
        description="Test regime",
        effective_date=date(2020, 1, 1),
        use_calendar_term_conversion=True,
        days_per_month=30.0,
        days_per_year=365.0,
        months_to_days=_MONTHS_TO_DAYS,
        term_multipliers=[],
        credit_rates=[],
        credit_caps=[],
        earned_credits=[],
        earning_stops=None,
        earning_delays=[],
        projected_dates={},
        projected_durations={_DURATION_NAME: rule},
    )


def _duration(rule: DurationRule, term: Term) -> TrackedValue[Term]:
    return evaluate_durations(
        regime=_regime(rule),
        unadjusted_max_term=TrackedValue.input(term, "unadjusted_max_term"),
    )[_DURATION_NAME]


class TestDivideTerm(unittest.TestCase):
    """Tests for divide_term."""

    def test_divides_months_then_leftover_days_from_the_table(self) -> None:
        """One year is 12 months: one month with 5 left, which the table makes
        152 days, and 152 ÷ 7 is 21 with 5 left, which rounds up."""
        division = divide_term(
            term=Term(years=1), divisor=7, months_to_days=_MONTHS_TO_DAYS
        )

        self.assertEqual(
            TermDivision(
                months=1,
                days=22,
                formula=(
                    "12m ÷ 7 = 1m with 5m left; 5m + 0d = 152d; "
                    "152d ÷ 7 = 22d rounded half up"
                ),
            ),
            division,
        )

    def test_rounds_the_day_remainder_half_up(self) -> None:
        for term, expected_days in [
            # 20 ÷ 7 is 2 with 6 left, more than half of 7.
            (Term(days=20), 3),
            # 17 ÷ 7 is 2 with 3 left, less than half.
            (Term(days=17), 2),
            # 91 ÷ 7 is exactly 13.
            (Term(months=3), 13),
        ]:
            with self.subTest(term=term):
                self.assertEqual(
                    expected_days,
                    divide_term(
                        term=term, divisor=7, months_to_days=_MONTHS_TO_DAYS
                    ).days,
                )

    def test_adds_the_terms_own_days_to_the_leftover(self) -> None:
        """Three years and 10 days: 36 months ÷ 7 is 5 with 1 left, 30 days
        from the table plus 10 is 40, and 40 ÷ 7 is 5 with 5 left."""
        division = divide_term(
            term=Term(years=3, days=10), divisor=7, months_to_days=_MONTHS_TO_DAYS
        )

        self.assertEqual((5, 6), (division.months, division.days))


class TestEvaluateDurations(unittest.TestCase):
    """Tests for evaluate_durations and each rounding a rule can declare."""

    def test_keeps_the_days(self) -> None:
        """Fifteen years and three months is 183 months: 26 months with 1 left,
        30 days ÷ 7 is 4 with 2 left, so two years, two months, and four days."""
        duration = _duration(
            _rule(whole_months=False, round_up_at_days=None, minimum_months=None),
            Term(years=15, months=3),
        )

        self.assertEqual(Term(years=2, months=2, days=4), duration.value)
        self.assertEqual(_DURATION_NAME, duration.label)
        self.assertEqual("one_seventh", duration.rule_name)
        self.assertEqual(
            "183m ÷ 7 = 26m with 1m left; 1m + 0d = 30d; 30d ÷ 7 = 4d rounded "
            "half up; days kept",
            duration.formula,
        )
        self.assertEqual(
            ["unadjusted_max_term"], [source.label for source in duration.sources]
        )

    def test_drops_the_days_for_whole_months(self) -> None:
        duration = _duration(
            _rule(whole_months=True, round_up_at_days=None, minimum_months=None),
            Term(years=3),
        )

        self.assertEqual(Term(months=5), duration.value)
        self.assertIn("4d dropped", assert_type(duration.formula, str))

    def test_rounds_up_to_a_month_at_the_threshold(self) -> None:
        """Eighteen months ÷ 7 is 2 with 4 left: 121 days ÷ 7 is 17, at or past
        16, so the two months become three. Three years leaves only 4 days."""
        rule = _rule(whole_months=True, round_up_at_days=16, minimum_months=None)

        rounded_up = _duration(rule, Term(years=1, months=6))
        dropped = _duration(rule, Term(years=3))

        self.assertEqual(Term(months=3), rounded_up.value)
        self.assertIn(
            "17d rounds up to a month at 16d", assert_type(rounded_up.formula, str)
        )
        self.assertEqual(Term(months=5), dropped.value)

    def test_raises_to_the_minimum_months(self) -> None:
        """Six months ÷ 7 is no whole month and 26 days, which are dropped, so
        the minimum of one month applies."""
        duration = _duration(
            _rule(whole_months=True, round_up_at_days=None, minimum_months=1),
            Term(months=6),
        )

        self.assertEqual(Term(months=1), duration.value)
        self.assertIn(
            "26d dropped, raised to the minimum of 1m",
            assert_type(duration.formula, str),
        )

    def test_carries_whole_years_out_of_the_months(self) -> None:
        duration = _duration(
            _rule(whole_months=True, round_up_at_days=None, minimum_months=1),
            Term(years=20),
        )

        self.assertEqual(Term(years=2, months=10), duration.value)
