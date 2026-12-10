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
"""Tests for recidiviz/sentence_calculator/engine/sentence_adjustments.py."""

import unittest
from datetime import date, timedelta

import attr

from recidiviz.sentence_calculator.engine.rule_engine import RuleEngine
from recidiviz.sentence_calculator.engine.sentence_adjustments import (
    _jail_credit_to_days,
    _term_to_days,
    calculate_sentence_adjustment,
)
from recidiviz.sentence_calculator.models.conditions import (
    ConditionOperator,
    FieldCondition,
)
from recidiviz.sentence_calculator.models.inputs import (
    CreditForfeiture,
    DisciplineRecords,
    EarnedCredit,
    EarnedCreditHistory,
    EarningStop,
    SentenceStatus,
    Term,
    TermType,
)
from recidiviz.sentence_calculator.models.outputs import (
    AppliedEarnedCredits,
    TrackedSentenceAdjustment,
)
from recidiviz.sentence_calculator.models.rules import (
    CreditCapRule,
    CreditRateRule,
    CreditRateUnit,
    CreditRounding,
    EarnedCreditRule,
    EarnedCreditTermSelectionStrategy,
    EarningDelayRule,
    EarningStopsRule,
    LawRegime,
    ReductionTarget,
    TermMultiplierRule,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_az import (
    ArizonaEarningStopKind,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaCreditType,
    NevadaOffenseCategory,
    NevadaOffenseGroup,
    NevadaSentence,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue
from recidiviz.utils.types import assert_type

_LAST_SYNCED_DATE = date(2024, 1, 1)
_NO_DISCIPLINE = DisciplineRecords(earning_stops=[], forfeitures=[])

_START_DATE = date(2025, 1, 1)
_S1_START_DATE = TrackedValue.input(_START_DATE, "S1.start_date")
_S2_START_DATE = TrackedValue.input(_START_DATE, "S2.start_date")
_S3_START_DATE = TrackedValue.input(_START_DATE, "S3.start_date")

# The two sentences differ only in offense_group, the field the min term's
# reduction condition checks.
_VIOLENT_SENTENCE = NevadaSentence(  # pylint: disable=abstract-class-instantiated
    sentence_id="S1",
    offense_id=9999,
    status=SentenceStatus.ACTIVE,
    min_term=Term(years=2),
    max_term=Term(years=5),
    initial_time_served=Term(days=30),
    offense_category=NevadaOffenseCategory.CATEGORY_C,
    offense_group=NevadaOffenseGroup.VIOLENCE,
)
_NONVIOLENT_SENTENCE = NevadaSentence(  # pylint: disable=abstract-class-instantiated
    sentence_id="S2",
    offense_id=9999,
    status=SentenceStatus.ACTIVE,
    min_term=Term(years=2),
    max_term=Term(years=5),
    initial_time_served=Term(days=30),
    offense_category=NevadaOffenseCategory.CATEGORY_C,
    offense_group=NevadaOffenseGroup.OTHER,
)

# Every max term, and the min term unless the offense is violent.
_MAX_TERM_AND_NONVIOLENT_MIN_TERM = [
    ReductionTarget(term=TermType.MAX_TERM, when=None),
    ReductionTarget(
        term=TermType.MIN_TERM,
        when=FieldCondition(
            field="offense_group",
            operator=ConditionOperator.NOT_EQUALS,
            value=NevadaOffenseGroup.VIOLENCE,
        ),
    ),
]
_STANDARD_TERM_REDUCTION = TermMultiplierRule(
    name="standard_term_reduction",
    description=(
        "35% reduction of every offense's max term, and of its min term unless "
        "it is violent"
    ),
    when=None,
    multiplier=0.65,
    applies_to=_MAX_TERM_AND_NONVIOLENT_MIN_TERM,
    statute=None,
)
_STAT_TIME = CreditRateRule(
    name="stat_time",
    description=(
        "Stat time off every offense's max term, and off its min term unless it "
        "is violent"
    ),
    when=None,
    rate=20.0,
    per_unit=1,
    unit=CreditRateUnit.MONTH,
    rounding=CreditRounding.DOWN,
    applies_to=_MAX_TERM_AND_NONVIOLENT_MIN_TERM,
    statute=None,
)
_ONE_FOR_SIX = CreditRateRule(
    name="one_for_six",
    description="One day of credit for every six days served, off both terms",
    when=None,
    rate=1.0,
    per_unit=6,
    unit=CreditRateUnit.DAY,
    rounding=CreditRounding.DOWN,
    applies_to=[
        ReductionTarget(term=TermType.MAX_TERM, when=None),
        ReductionTarget(term=TermType.MIN_TERM, when=None),
    ],
    statute=None,
)
_MIN_TERM_CREDIT_CAP = CreditCapRule(
    name="min_term_credit_cap",
    description="Credits against the min term are capped",
    when=None,
    max_credit_days="sentence_length_days * 0.1",
    binds=frozenset({TermType.MIN_TERM}),
    statute=None,
)


def _regime(
    *,
    term_multipliers: list[TermMultiplierRule],
    credit_rates: list[CreditRateRule],
    credit_caps: list[CreditCapRule],
    use_calendar_term_conversion: bool,
    months_to_days: list[int] | None = None,
    earned_credits: list[EarnedCreditRule] | None = None,
    earning_stops: EarningStopsRule | None = None,
    earning_delays: list[EarningDelayRule] | None = None,
) -> LawRegime:
    return LawRegime(
        name="TEST_REGIME",
        description="Test regime",
        effective_date=date(2020, 1, 1),
        use_calendar_term_conversion=use_calendar_term_conversion,
        days_per_month=30.0,
        days_per_year=365.0,
        months_to_days=months_to_days,
        term_multipliers=term_multipliers,
        credit_rates=credit_rates,
        credit_caps=credit_caps,
        earned_credits=earned_credits or [],
        earning_stops=earning_stops,
        projected_durations={},
        earning_delays=earning_delays or [],
        projected_dates={},
    )


class TestTermToDays(unittest.TestCase):
    """Tests for _term_to_days and _jail_credit_to_days."""

    def test_flat_conversion(self) -> None:
        regime = _regime(
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            use_calendar_term_conversion=False,
        )

        days = _term_to_days(
            term=Term(years=1, months=2, days=3),
            label="S1.original_max_days",
            start_date=TrackedValue.input(date(2024, 1, 1), "S1.retro_date"),
            regime=regime,
        )

        self.assertEqual(428, days.value)
        self.assertEqual("1y × 365.0 + 2m × 30.0 + 3d = 428 days", days.formula)

    def test_flat_conversion_reads_the_months_table(self) -> None:
        regime = _regime(
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            use_calendar_term_conversion=False,
            months_to_days=[30, 60, 91, 121, 152, 182, 213, 243, 273, 304, 334, 365],
        )

        days = _term_to_days(
            term=Term(years=1, months=7, days=3),
            label="S1.original_max_days",
            start_date=TrackedValue.input(date(2024, 1, 1), "S1.retro_date"),
            regime=regime,
        )

        # 7 months is 213 days in the table, not the 210 of 7 × 30.
        self.assertEqual(581, days.value)
        self.assertEqual("1y × 365.0 + 7m by table (213) + 3d = 581 days", days.formula)

    def test_flat_conversion_counts_months_past_twelve_as_years(self) -> None:
        regime = _regime(
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            use_calendar_term_conversion=False,
            months_to_days=[30, 60, 91, 121, 152, 182, 213, 243, 273, 304, 334, 365],
        )

        days = _term_to_days(
            term=Term(months=18),
            label="S1.original_max_days",
            start_date=TrackedValue.input(date(2024, 1, 1), "S1.retro_date"),
            regime=regime,
        )

        self.assertEqual(365 + 182, days.value)

    def test_calendar_conversion_counts_leap_day(self) -> None:
        regime = _regime(
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            use_calendar_term_conversion=True,
        )

        days = _term_to_days(
            term=Term(years=1),
            label="S1.original_max_days",
            start_date=TrackedValue.input(date(2024, 1, 1), "S1.retro_date"),
            regime=regime,
        )

        # Flat conversion would give 365.
        self.assertEqual(366, days.value)
        self.assertEqual("2024-01-01 + 1y 0m 0d = 2025-01-01 (366 days)", days.formula)

    def test_calendar_conversion_depends_on_start_date(self) -> None:
        regime = _regime(
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            use_calendar_term_conversion=True,
        )

        self.assertEqual(
            29,
            _term_to_days(
                term=Term(months=1),
                label="S1.original_max_days",
                start_date=TrackedValue.input(date(2024, 2, 1), "S1.retro_date"),
                regime=regime,
            ).value,
        )
        self.assertEqual(
            31,
            _term_to_days(
                term=Term(months=1),
                label="S1.original_max_days",
                start_date=TrackedValue.input(date(2024, 3, 1), "S1.retro_date"),
                regime=regime,
            ).value,
        )

    def test_calendar_conversion_adds_days_then_months_then_years(self) -> None:
        regime = _regime(
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            use_calendar_term_conversion=True,
        )

        # (start date, term, expected days). The expected days are OSM's, which a
        # single relativedelta(years=, months=, days=) would miss by a day.
        cases = [
            # Jan 30 + 2 days = Feb 1, + 1 month = Mar 1.
            (date(2020, 1, 30), Term(months=1, days=2), 31),
            # Jan 29 + 1 month = Feb 28 (clamped), + 1 year = Feb 28, 2024.
            (date(2023, 1, 29), Term(years=1, months=1), 395),
            # Result is 2026-03-02.
            (date(2021, 8, 30), Term(years=4, months=6, days=3), 1645),
        ]
        for start, term, expected_days in cases:
            with self.subTest(start=start, term=term):
                days = _term_to_days(
                    term=term,
                    label="S1.original_max_days",
                    start_date=TrackedValue.input(start, "S1.retro_date"),
                    regime=regime,
                )
                self.assertEqual(expected_days, days.value)

    def test_calendar_conversion_clamps_leap_day_plus_whole_years(self) -> None:
        regime = _regime(
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            use_calendar_term_conversion=True,
        )

        days = _term_to_days(
            term=Term(years=1),
            label="S1.original_max_days",
            start_date=TrackedValue.input(date(2024, 2, 29), "S1.retro_date"),
            regime=regime,
        )

        # 2024-02-29 + 1 year clamps to 2025-02-28.
        self.assertEqual(365, days.value)

    def test_calendar_jail_credit_subtracts_days_then_months_then_years(
        self,
    ) -> None:
        regime = _regime(
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            use_calendar_term_conversion=True,
        )

        jail_credit = _jail_credit_to_days(
            term=Term(months=1, days=2),
            label="S1.jail_credit",
            start_date=TrackedValue.input(date(2024, 3, 31), "S1.start_date"),
            regime=regime,
        )

        # Mar 31 - 2 days = Mar 29, - 1 month = Feb 29. A single relativedelta
        # would clamp Mar 31 - 1 month to Feb 29 first, then subtract 2 days to
        # reach Feb 27 (33 days).
        self.assertEqual(31, jail_credit.value)
        self.assertEqual(
            "2024-03-31 - 0y 1m 2d = 2024-02-29 (31 days)", jail_credit.formula
        )

    def test_calendar_jail_credit_counts_back_from_start_date(self) -> None:
        regime = _regime(
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            use_calendar_term_conversion=True,
        )

        jail_credit = _jail_credit_to_days(
            term=Term(months=1),
            label="S1.jail_credit",
            start_date=TrackedValue.input(date(2024, 3, 1), "S1.start_date"),
            regime=regime,
        )

        # The month before 2024-03-01 is February 2024, which has 29 days. Counting
        # forward from 2024-03-01 would give 31.
        self.assertEqual(
            {
                "label": "S1.jail_credit",
                "value": 29,
                "formula": "2024-03-01 - 0y 1m 0d = 2024-02-01 (29 days)",
                "derived_from": [
                    {"label": "S1.jail_credit.years", "value": 0},
                    {"label": "S1.jail_credit.months", "value": 1},
                    {"label": "S1.jail_credit.days", "value": 0},
                    {"label": "S1.start_date", "value": "2024-03-01"},
                ],
            },
            jail_credit.to_derivation_tree(),
        )


class TestCalendarTermConversion(unittest.TestCase):
    """Tests for calculate_sentence_adjustment under a regime with calendar term
    conversion."""

    def test_terms_count_from_retro_date(self) -> None:
        engine = RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=[],
                credit_caps=[],
                use_calendar_term_conversion=True,
            )
        )
        sentence = NevadaSentence(  # pylint: disable=abstract-class-instantiated
            sentence_id="S1",
            min_term=Term(years=1),
            max_term=Term(years=3),
            initial_time_served=Term(days=30),
            offense_category=NevadaOffenseCategory.CATEGORY_C,
            offense_group=NevadaOffenseGroup.OTHER,
            offense_id=9999,
            status=SentenceStatus.ACTIVE,
        )

        adjustment = calculate_sentence_adjustment(
            sentence=sentence,
            start_date=TrackedValue.input(date(2024, 3, 15), "S1.start_date"),
            engine=engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        # The terms count from the RETRO date, 2024-02-14, so both span February
        # 29, 2024. Counted from the 2024-03-15 start date they would be 365 and
        # 1095 days.
        self.assertEqual(
            {
                "label": "S1.original_min_days",
                "value": 366,
                "formula": "2024-02-14 + 1y 0m 0d = 2025-02-14 (366 days)",
                "derived_from": [
                    {"label": "S1.original_min_days.years", "value": 1},
                    {"label": "S1.original_min_days.months", "value": 0},
                    {"label": "S1.original_min_days.days", "value": 0},
                    {
                        "label": "S1.retro_date",
                        "value": "2024-02-14",
                        "formula": "2024-03-15 - 30 days = 2024-02-14",
                        "derived_from": [
                            {"label": "S1.start_date", "value": "2024-03-15"},
                            {
                                "label": "S1.jail_credit",
                                "value": 30,
                                "formula": (
                                    "2024-03-15 - 0y 0m 30d = 2024-02-14 (30 days)"
                                ),
                                "derived_from": [
                                    {"label": "S1.jail_credit.years", "value": 0},
                                    {"label": "S1.jail_credit.months", "value": 0},
                                    {"label": "S1.jail_credit.days", "value": 30},
                                    {"label": "S1.start_date", "value": "2024-03-15"},
                                ],
                            },
                        ],
                    },
                ],
            },
            adjustment.original_min_days.to_derivation_tree(),
        )
        self.assertEqual(1096, adjustment.original_max_days.value)
        self.assertEqual(date(2024, 2, 14), adjustment.retro_date.value)
        # 366 - 30 and 1096 - 30
        self.assertEqual(336, adjustment.adjusted_min_days.value)
        self.assertEqual(1066, adjustment.adjusted_max_days.value)


class TestTermMultiplierAdjustment(unittest.TestCase):
    """Tests for calculate_sentence_adjustment under a regime with
    term_multipliers."""

    def setUp(self) -> None:
        self.engine = RuleEngine(
            _regime(
                term_multipliers=[_STANDARD_TERM_REDUCTION],
                credit_rates=[],
                credit_caps=[],
                use_calendar_term_conversion=False,
            )
        )

    def test_reduction_applies_to_both_terms(self) -> None:
        adjustment = calculate_sentence_adjustment(
            sentence=_NONVIOLENT_SENTENCE,
            start_date=_S2_START_DATE,
            engine=self.engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        self.assertEqual(730, adjustment.original_min_days.value)
        self.assertEqual(1825, adjustment.original_max_days.value)
        # int(730 * 0.65) - 30
        self.assertEqual(444, adjustment.adjusted_min_days.value)
        # int(1825 * 0.65) - 30
        self.assertEqual(1156, adjustment.adjusted_max_days.value)
        # 1825 - int(1825 * 0.65)
        self.assertEqual(639, adjustment.max_term_reduction_days.value)
        assert adjustment.term_multiplier is not None
        self.assertEqual(0.65, adjustment.term_multiplier.multiplier.value)
        self.assertEqual(30, adjustment.jail_credit.value)
        self.assertEqual(
            frozenset({TermType.MIN_TERM, TermType.MAX_TERM}),
            adjustment.reduced_terms,
        )

    def test_unmet_min_term_condition_reduces_max_term_only(self) -> None:
        adjustment = calculate_sentence_adjustment(
            sentence=_VIOLENT_SENTENCE,
            start_date=_S1_START_DATE,
            engine=self.engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        # 730 - 30, with no reduction
        self.assertEqual(700, adjustment.adjusted_min_days.value)
        self.assertEqual(1156, adjustment.adjusted_max_days.value)
        self.assertEqual(frozenset({TermType.MAX_TERM}), adjustment.reduced_terms)

    def test_adjusted_min_derivation_tree(self) -> None:
        adjustment = calculate_sentence_adjustment(
            sentence=_VIOLENT_SENTENCE,
            start_date=_S1_START_DATE,
            engine=self.engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        self.assertEqual(
            {
                "label": "S1.adjusted_min_days",
                "value": 700,
                "formula": "max(0, 730 - 30) = 700 (S1.term_multiplier not applied)",
                "derived_from": [
                    {
                        "label": "S1.original_min_days",
                        "value": 730,
                        "formula": "2y × 365.0 + 0m × 30.0 + 0d = 730 days",
                        "derived_from": [
                            {"label": "S1.original_min_days.years", "value": 2},
                            {"label": "S1.original_min_days.months", "value": 0},
                            {"label": "S1.original_min_days.days", "value": 0},
                        ],
                    },
                    {
                        "label": "S1.term_multiplier",
                        "value": 0.65,
                        "formula": (
                            "multiplier=0.65 because standard_term_reduction "
                            "applies to every sentence; doesn't reduce min_term "
                            "because applies_to min_term doesn't match "
                            "offense_group=VIOLENCE; reduces max_term because "
                            "applies_to lists max_term with no conditions"
                        ),
                        "rule": "standard_term_reduction",
                    },
                    {
                        "label": "S1.jail_credit",
                        "value": 30,
                        "formula": "0y × 365.0 + 0m × 30.0 + 30d = 30 days",
                        "derived_from": [
                            {"label": "S1.jail_credit.years", "value": 0},
                            {"label": "S1.jail_credit.months", "value": 0},
                            {"label": "S1.jail_credit.days", "value": 30},
                        ],
                    },
                ],
            },
            adjustment.adjusted_min_days.to_derivation_tree(),
        )

    def test_reduced_min_derivation_tree(self) -> None:
        adjustment = calculate_sentence_adjustment(
            sentence=_NONVIOLENT_SENTENCE,
            start_date=_S2_START_DATE,
            engine=self.engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        self.assertEqual(
            {
                "label": "S2.adjusted_min_days",
                "value": 444,
                "formula": "max(0, int(730 × 0.65) - 30) = 444",
                "derived_from": [
                    {
                        "label": "S2.original_min_days",
                        "value": 730,
                        "formula": "2y × 365.0 + 0m × 30.0 + 0d = 730 days",
                        "derived_from": [
                            {"label": "S2.original_min_days.years", "value": 2},
                            {"label": "S2.original_min_days.months", "value": 0},
                            {"label": "S2.original_min_days.days", "value": 0},
                        ],
                    },
                    {
                        "label": "S2.term_multiplier",
                        "value": 0.65,
                        "formula": (
                            "multiplier=0.65 because standard_term_reduction "
                            "applies to every sentence; reduces min_term because "
                            "applies_to min_term matches offense_group=OTHER; "
                            "reduces max_term because applies_to lists max_term "
                            "with no conditions"
                        ),
                        "rule": "standard_term_reduction",
                    },
                    {
                        "label": "S2.jail_credit",
                        "value": 30,
                        "formula": "0y × 365.0 + 0m × 30.0 + 30d = 30 days",
                        "derived_from": [
                            {"label": "S2.jail_credit.years", "value": 0},
                            {"label": "S2.jail_credit.months", "value": 0},
                            {"label": "S2.jail_credit.days", "value": 30},
                        ],
                    },
                ],
            },
            adjustment.adjusted_min_days.to_derivation_tree(),
        )

    def test_multiplier_is_applied_exactly(self) -> None:
        engine = RuleEngine(
            _regime(
                term_multipliers=[
                    TermMultiplierRule(
                        name="thirty_percent_reduction",
                        description="30% reduction of every offense's terms",
                        when=None,
                        multiplier=0.7,
                        applies_to=[
                            ReductionTarget(term=TermType.MIN_TERM, when=None),
                            ReductionTarget(term=TermType.MAX_TERM, when=None),
                        ],
                        statute=None,
                    )
                ],
                credit_rates=[],
                credit_caps=[],
                use_calendar_term_conversion=False,
            )
        )
        sentence = NevadaSentence(  # pylint: disable=abstract-class-instantiated
            sentence_id="S3",
            min_term=Term(days=90),
            max_term=Term(days=170),
            initial_time_served=Term(),
            offense_category=NevadaOffenseCategory.CATEGORY_C,
            offense_group=NevadaOffenseGroup.OTHER,
            offense_id=9999,
            status=SentenceStatus.ACTIVE,
        )

        adjustment = calculate_sentence_adjustment(
            sentence=sentence,
            start_date=_S3_START_DATE,
            engine=engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        # 90 × 0.7 and 170 × 0.7 are exactly 63 and 119. Multiplying the floats
        # gives 62.99999999999999 and 118.99999999999999, which truncate to 62
        # and 118.
        self.assertEqual(63, adjustment.adjusted_min_days.value)
        self.assertEqual(119, adjustment.adjusted_max_days.value)

    def test_jail_credit_cannot_make_term_negative(self) -> None:
        sentence = NevadaSentence(  # pylint: disable=abstract-class-instantiated
            sentence_id="S3",
            offense_id=9999,
            status=SentenceStatus.ACTIVE,
            min_term=Term(days=10),
            max_term=Term(days=20),
            initial_time_served=Term(days=30),
            offense_category=NevadaOffenseCategory.CATEGORY_C,
            offense_group=NevadaOffenseGroup.OTHER,
        )

        adjustment = calculate_sentence_adjustment(
            sentence=sentence,
            start_date=_S3_START_DATE,
            engine=self.engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        self.assertEqual(0, adjustment.adjusted_min_days.value)
        self.assertEqual(0, adjustment.adjusted_max_days.value)
        # 20 - int(20 * 0.65), counted in full though jail credit covers the term
        self.assertEqual(7, adjustment.max_term_reduction_days.value)


class TestCreditRateAdjustment(unittest.TestCase):
    """Tests for calculate_sentence_adjustment under a regime with credit_rates."""

    def test_credits_apply_to_both_terms(self) -> None:
        engine = RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=[_STAT_TIME],
                credit_caps=[],
                use_calendar_term_conversion=False,
            )
        )

        adjustment = calculate_sentence_adjustment(
            sentence=_NONVIOLENT_SENTENCE,
            start_date=_S2_START_DATE,
            engine=engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        # The jail credit earns int(30 / 30 * 20) = 20 days, leaving 730 - 30 - 20
        # = 680 days to cover. 13 months of 30 days cover 13 * 50 = 650 of them,
        # and the last 30 take ceil(30 / (1 + 20 / 30)) = 18 days: 390 + 18.
        self.assertEqual(408, adjustment.adjusted_min_days.value)
        # 1825 - 30 - 20 = 1775 days to cover. 35 months cover 1750, and the last
        # 25 take ceil(25 / (1 + 20 / 30)) = 15 days: 1050 + 15.
        self.assertEqual(1065, adjustment.adjusted_max_days.value)
        # 1825 - 30 - 1065
        self.assertEqual(730, adjustment.max_term_reduction_days.value)
        self.assertIsNone(adjustment.term_multiplier)
        self.assertEqual(
            frozenset({TermType.MIN_TERM, TermType.MAX_TERM}),
            adjustment.reduced_terms,
        )

    def test_unmet_min_term_condition_earns_credits_against_max_term_only(
        self,
    ) -> None:
        engine = RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=[_STAT_TIME],
                credit_caps=[],
                use_calendar_term_conversion=False,
            )
        )

        adjustment = calculate_sentence_adjustment(
            sentence=_VIOLENT_SENTENCE,
            start_date=_S1_START_DATE,
            engine=engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        self.assertEqual(700, adjustment.adjusted_min_days.value)
        self.assertEqual(1065, adjustment.adjusted_max_days.value)
        self.assertEqual(frozenset({TermType.MAX_TERM}), adjustment.reduced_terms)

    def test_unreduced_min_term_derivation_keeps_credit_rate(self) -> None:
        engine = RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=[_STAT_TIME],
                credit_caps=[],
                use_calendar_term_conversion=False,
            )
        )

        adjustment = calculate_sentence_adjustment(
            sentence=_VIOLENT_SENTENCE,
            start_date=_S1_START_DATE,
            engine=engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        self.assertEqual(
            {
                "label": "S1.adjusted_min_days",
                "value": 700,
                "formula": "max(0, 730 - 30) = 700 (S1.credit_rate not applied)",
                "derived_from": [
                    {
                        "label": "S1.original_min_days",
                        "value": 730,
                        "formula": "2y × 365.0 + 0m × 30.0 + 0d = 730 days",
                        "derived_from": [
                            {"label": "S1.original_min_days.years", "value": 2},
                            {"label": "S1.original_min_days.months", "value": 0},
                            {"label": "S1.original_min_days.days", "value": 0},
                        ],
                    },
                    {
                        "label": "S1.credit_rate",
                        "value": 20.0,
                        "formula": (
                            "rate=20.0 days per month served because stat_time applies to "
                            "every sentence; doesn't reduce min_term because "
                            "applies_to min_term doesn't match "
                            "offense_group=VIOLENCE; reduces max_term because "
                            "applies_to lists max_term with no conditions"
                        ),
                        "rule": "stat_time",
                    },
                    {
                        "label": "S1.jail_credit",
                        "value": 30,
                        "formula": "0y × 365.0 + 0m × 30.0 + 30d = 30 days",
                        "derived_from": [
                            {"label": "S1.jail_credit.years", "value": 0},
                            {"label": "S1.jail_credit.months", "value": 0},
                            {"label": "S1.jail_credit.days", "value": 30},
                        ],
                    },
                ],
            },
            adjustment.adjusted_min_days.to_derivation_tree(),
        )

    def test_cap_binds_min_term_only(self) -> None:
        engine = RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=[_STAT_TIME],
                credit_caps=[_MIN_TERM_CREDIT_CAP],
                use_calendar_term_conversion=False,
            )
        )

        adjustment = calculate_sentence_adjustment(
            sentence=_NONVIOLENT_SENTENCE,
            start_date=_S2_START_DATE,
            engine=engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        # Credits capped at int(730 * 0.1) = 73, so 730 - 30 - 73.
        self.assertEqual(627, adjustment.adjusted_min_days.value)
        # The cap doesn't bind the max term, so this matches the uncapped case.
        self.assertEqual(1065, adjustment.adjusted_max_days.value)

    def test_cap_above_uncapped_credits_has_no_effect(self) -> None:
        engine = RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=[_STAT_TIME],
                credit_caps=[
                    CreditCapRule(
                        name="min_term_credit_cap",
                        description="Credits against the min term are capped",
                        when=None,
                        max_credit_days="sentence_length_days * 0.9",
                        binds=frozenset({TermType.MIN_TERM}),
                        statute=None,
                    )
                ],
                use_calendar_term_conversion=False,
            )
        )

        adjustment = calculate_sentence_adjustment(
            sentence=_NONVIOLENT_SENTENCE,
            start_date=_S2_START_DATE,
            engine=engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        # The 730 - 30 - 408 = 292 days of credits fall below the int(730 * 0.9) =
        # 657 day cap, so the min term matches the uncapped case.
        self.assertEqual(408, adjustment.adjusted_min_days.value)
        self.assertEqual(1065, adjustment.adjusted_max_days.value)

    def test_capped_min_term_derivation_tree(self) -> None:
        engine = RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=[_STAT_TIME],
                credit_caps=[_MIN_TERM_CREDIT_CAP],
                use_calendar_term_conversion=False,
            )
        )

        adjustment = calculate_sentence_adjustment(
            sentence=_NONVIOLENT_SENTENCE,
            start_date=_S2_START_DATE,
            engine=engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        original_min_days = {
            "label": "S2.original_min_days",
            "value": 730,
            "formula": "2y × 365.0 + 0m × 30.0 + 0d = 730 days",
            "derived_from": [
                {"label": "S2.original_min_days.years", "value": 2},
                {"label": "S2.original_min_days.months", "value": 0},
                {"label": "S2.original_min_days.days", "value": 0},
            ],
        }
        jail_credit = {
            "label": "S2.jail_credit",
            "value": 30,
            "formula": "0y × 365.0 + 0m × 30.0 + 30d = 30 days",
            "derived_from": [
                {"label": "S2.jail_credit.years", "value": 0},
                {"label": "S2.jail_credit.months", "value": 0},
                {"label": "S2.jail_credit.days", "value": 30},
            ],
        }
        original_min_days_shown_above = {
            "label": "S2.original_min_days",
            "value": 730,
            "shown_above": True,
        }
        jail_credit_shown_above = {
            "label": "S2.jail_credit",
            "value": 30,
            "shown_above": True,
        }
        self.assertEqual(
            {
                "label": "S2.adjusted_min_days",
                "value": 627,
                "formula": "max(0, 730 - 30 - 73) = 627",
                "derived_from": [
                    original_min_days,
                    jail_credit,
                    {
                        "label": "S2.good_time_credits_min",
                        "value": 73,
                        "formula": "min(292, 73) = 73",
                        "derived_from": [
                            {
                                "label": "S2.uncapped_good_time_credits_min",
                                "value": 292,
                                "formula": (
                                    "20.0 days per month served, earned on 30 days of jail credit and "
                                    "month by month from 2025-01-01 = 292"
                                ),
                                "derived_from": [
                                    original_min_days_shown_above,
                                    {
                                        "label": "S2.credit_rate",
                                        "value": 20.0,
                                        "formula": (
                                            "rate=20.0 days per month served because stat_time "
                                            "applies to every sentence; reduces "
                                            "min_term because applies_to min_term "
                                            "matches offense_group=OTHER; reduces "
                                            "max_term because applies_to lists "
                                            "max_term with no conditions"
                                        ),
                                        "rule": "stat_time",
                                    },
                                    jail_credit_shown_above,
                                ],
                            },
                            {
                                "label": "S2.credit_cap_min_term",
                                "value": 73,
                                "formula": "sentence_length_days * 0.1",
                                "rule": "min_term_credit_cap",
                                "derived_from": [original_min_days_shown_above],
                            },
                        ],
                    },
                ],
            },
            adjustment.adjusted_min_days.to_derivation_tree(),
        )

    def test_credits_accrue_by_calendar_month(self) -> None:
        sentence = NevadaSentence(  # pylint: disable=abstract-class-instantiated
            sentence_id="S3",
            offense_id=9999,
            status=SentenceStatus.ACTIVE,
            min_term=Term(days=99),
            max_term=Term(days=99),
            initial_time_served=Term(),
            offense_category=NevadaOffenseCategory.CATEGORY_C,
            offense_group=NevadaOffenseGroup.OTHER,
        )
        calendar_engine = RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=[_STAT_TIME],
                credit_caps=[],
                use_calendar_term_conversion=True,
            )
        )
        flat_engine = RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=[_STAT_TIME],
                credit_caps=[],
                use_calendar_term_conversion=False,
            )
        )

        calendar_adjustment = calculate_sentence_adjustment(
            sentence=sentence,
            start_date=TrackedValue.input(date(2023, 2, 1), "S3.start_date"),
            engine=calendar_engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )
        flat_adjustment = calculate_sentence_adjustment(
            sentence=sentence,
            start_date=TrackedValue.input(date(2023, 2, 1), "S3.start_date"),
            engine=flat_engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        # February 2023 (28 days) covers 48 of the 99 days, and March (31 days)
        # covers the remaining 51 exactly: 28 + 31.
        self.assertEqual(59, calendar_adjustment.adjusted_max_days.value)
        # The first 30-day month covers 50, and the last 49 take
        # ceil(49 / (1 + 20 / 30)) = 30 days: 30 + 30.
        self.assertEqual(60, flat_adjustment.adjusted_max_days.value)

    def test_jail_credit_longer_than_term_earns_no_credits(self) -> None:
        """Someone can arrive with more jail credit than days to serve and be
        released right away. Their terms take no credits, rather than
        negative ones."""
        sentence = NevadaSentence(  # pylint: disable=abstract-class-instantiated
            sentence_id="S4",
            offense_id=9999,
            status=SentenceStatus.ACTIVE,
            min_term=Term(days=10),
            max_term=Term(days=20),
            initial_time_served=Term(days=30),
            offense_category=NevadaOffenseCategory.CATEGORY_C,
            offense_group=NevadaOffenseGroup.OTHER,
        )
        engine = RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=[_STAT_TIME],
                credit_caps=[],
                use_calendar_term_conversion=False,
            )
        )

        adjustment = calculate_sentence_adjustment(
            sentence=sentence,
            start_date=TrackedValue.input(_START_DATE, "S4.start_date"),
            engine=engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        self.assertEqual(
            {
                "label": "S4.adjusted_max_days",
                "value": 0,
                "formula": "max(0, 20 - 30 - 0) = 0",
                "derived_from": [
                    {
                        "label": "S4.original_max_days",
                        "value": 20,
                        "formula": "0y × 365.0 + 0m × 30.0 + 20d = 20 days",
                        "derived_from": [
                            {"label": "S4.original_max_days.years", "value": 0},
                            {"label": "S4.original_max_days.months", "value": 0},
                            {"label": "S4.original_max_days.days", "value": 20},
                        ],
                    },
                    {
                        "label": "S4.jail_credit",
                        "value": 30,
                        "formula": "0y × 365.0 + 0m × 30.0 + 30d = 30 days",
                        "derived_from": [
                            {"label": "S4.jail_credit.years", "value": 0},
                            {"label": "S4.jail_credit.months", "value": 0},
                            {"label": "S4.jail_credit.days", "value": 30},
                        ],
                    },
                    {
                        "label": "S4.good_time_credits_max",
                        "value": 0,
                        "formula": (
                            "20.0 days per month served, earned on 30 days of jail credit and month "
                            "by month from 2025-01-01 = 0"
                        ),
                        "derived_from": [
                            {
                                "label": "S4.original_max_days",
                                "value": 20,
                                "shown_above": True,
                            },
                            {
                                "label": "S4.credit_rate",
                                "value": 20.0,
                                "formula": (
                                    "rate=20.0 days per month served because stat_time "
                                    "applies to every sentence; reduces min_term "
                                    "because applies_to min_term matches "
                                    "offense_group=OTHER; reduces max_term because "
                                    "applies_to lists max_term with no conditions"
                                ),
                                "rule": "stat_time",
                            },
                            {
                                "label": "S4.jail_credit",
                                "value": 30,
                                "shown_above": True,
                            },
                        ],
                    },
                ],
            },
            adjustment.adjusted_max_days.to_derivation_tree(),
        )
        self.assertEqual(0, adjustment.adjusted_min_days.value)
        self.assertEqual(0, adjustment.max_term_reduction_days.value)


class TestDailyCreditRateAdjustment(unittest.TestCase):
    """Tests for calculate_sentence_adjustment under a regime whose credit_rates
    accrue by the day served."""

    def _daily_engine(self, credit_rate: CreditRateRule = _ONE_FOR_SIX) -> RuleEngine:
        return RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=[credit_rate],
                credit_caps=[],
                use_calendar_term_conversion=True,
            )
        )

    def test_half_of_a_credit_rounds_up_when_the_rate_says_so(self) -> None:
        sentence = NevadaSentence(  # pylint: disable=abstract-class-instantiated
            sentence_id="S5",
            offense_id=9999,
            min_term=Term(years=3),
            max_term=Term(years=3),
            initial_time_served=Term(days=35),
            offense_category=NevadaOffenseCategory.CATEGORY_C,
            offense_group=NevadaOffenseGroup.OTHER,
            status=SentenceStatus.ACTIVE,
        )

        adjustment = calculate_sentence_adjustment(
            sentence=sentence,
            start_date=TrackedValue.input(date(2019, 7, 13), "S1.start_date"),
            engine=self._daily_engine(
                attr.evolve(_ONE_FOR_SIX, rounding=CreditRounding.HALF_UP)
            ),
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        # The 1096 day term earns 1096 / 7 = 156.57 credits, 157 with the half
        # rounded up, so 939 days are served, 35 of them as jail credit.
        self.assertEqual(904, adjustment.adjusted_max_days.value)
        self.assertEqual(157, adjustment.max_term_reduction_days.value)

    def test_credits_accrue_on_every_day_served(self) -> None:
        # A three year term with 35 days of jail credit, as a TIS C worksheet
        # exercise lays it out.
        sentence = NevadaSentence(  # pylint: disable=abstract-class-instantiated
            sentence_id="S5",
            offense_id=9999,
            status=SentenceStatus.ACTIVE,
            min_term=Term(years=3),
            max_term=Term(years=3),
            initial_time_served=Term(days=35),
            offense_category=NevadaOffenseCategory.CATEGORY_C,
            offense_group=NevadaOffenseGroup.OTHER,
        )

        adjustment = calculate_sentence_adjustment(
            sentence=sentence,
            start_date=TrackedValue.input(date(2019, 7, 13), "S1.start_date"),
            engine=self._daily_engine(),
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        # The term counts from the RETRO date, 2019-06-08, and spans the 2020
        # leap day: 1096 days. The jail credit earns 35 / 6 days of credit,
        # leaving 1096 - 35 - 35 / 6 = 1055 + 1/6 days to cover at 7/6 of a day
        # per day served: ceil(904.43) = 905 days.
        self.assertEqual(1096, adjustment.original_max_days.value)
        self.assertEqual(905, adjustment.adjusted_max_days.value)
        self.assertEqual(905, adjustment.adjusted_min_days.value)
        # 1096 - 35 - 905
        self.assertEqual(156, adjustment.max_term_reduction_days.value)
        self.assertEqual(
            "1.0 days per 6 days served, earned on 35 days of jail credit and on every day "
            "served from 2019-07-13 = 156",
            adjustment.max_term_reduction_days.formula,
        )
        self.assertEqual(
            frozenset({TermType.MIN_TERM, TermType.MAX_TERM}),
            adjustment.reduced_terms,
        )

    def test_no_jail_credit_serves_six_sevenths_rounded_up(self) -> None:
        sentence = NevadaSentence(  # pylint: disable=abstract-class-instantiated
            sentence_id="S6",
            offense_id=9999,
            status=SentenceStatus.ACTIVE,
            min_term=Term(days=100),
            max_term=Term(days=100),
            offense_category=NevadaOffenseCategory.CATEGORY_C,
            offense_group=NevadaOffenseGroup.OTHER,
        )

        adjustment = calculate_sentence_adjustment(
            sentence=sentence,
            start_date=TrackedValue.input(_START_DATE, "S1.start_date"),
            engine=self._daily_engine(),
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        # 100 / (7/6) = 85.71, so the term is complete on the 86th day served.
        self.assertEqual(86, adjustment.adjusted_max_days.value)
        self.assertEqual(14, adjustment.max_term_reduction_days.value)

    def test_jail_credit_longer_than_term_earns_no_credits(self) -> None:
        sentence = NevadaSentence(  # pylint: disable=abstract-class-instantiated
            sentence_id="S7",
            offense_id=9999,
            status=SentenceStatus.ACTIVE,
            min_term=Term(days=10),
            max_term=Term(days=20),
            initial_time_served=Term(days=30),
            offense_category=NevadaOffenseCategory.CATEGORY_C,
            offense_group=NevadaOffenseGroup.OTHER,
        )

        adjustment = calculate_sentence_adjustment(
            sentence=sentence,
            start_date=TrackedValue.input(_START_DATE, "S1.start_date"),
            engine=self._daily_engine(),
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        self.assertEqual(0, adjustment.adjusted_max_days.value)
        self.assertEqual(0, adjustment.max_term_reduction_days.value)

    def test_zero_rate_subtracts_only_jail_credit(self) -> None:
        engine = RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=[
                    CreditRateRule(
                        name="flat_time",
                        description="No credits",
                        when=None,
                        rate=0.0,
                        per_unit=1,
                        unit=CreditRateUnit.DAY,
                        rounding=CreditRounding.DOWN,
                        applies_to=[
                            ReductionTarget(term=TermType.MAX_TERM, when=None),
                            ReductionTarget(term=TermType.MIN_TERM, when=None),
                        ],
                        statute=None,
                    )
                ],
                credit_caps=[],
                use_calendar_term_conversion=False,
            )
        )

        adjustment = calculate_sentence_adjustment(
            sentence=_NONVIOLENT_SENTENCE,
            start_date=TrackedValue.input(_START_DATE, "S1.start_date"),
            engine=engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        # 1825 - 30 days of jail credit, and no credits.
        self.assertEqual(1795, adjustment.adjusted_max_days.value)
        self.assertEqual(0, adjustment.max_term_reduction_days.value)


class TestReductionOffMinTermOnly(unittest.TestCase):
    """Tests for calculate_sentence_adjustment under reductions whose applies_to
    doesn't list the max term."""

    def test_term_multiplier_skips_unlisted_max_term(self) -> None:
        engine = RuleEngine(
            _regime(
                term_multipliers=[
                    TermMultiplierRule(
                        name="min_term_reduction",
                        description="35% reduction of every offense's min term",
                        when=None,
                        multiplier=0.65,
                        applies_to=[ReductionTarget(term=TermType.MIN_TERM, when=None)],
                        statute=None,
                    )
                ],
                credit_rates=[],
                credit_caps=[],
                use_calendar_term_conversion=False,
            )
        )

        adjustment = calculate_sentence_adjustment(
            sentence=_NONVIOLENT_SENTENCE,
            start_date=_S2_START_DATE,
            engine=engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        # int(730 * 0.65) - 30
        self.assertEqual(444, adjustment.adjusted_min_days.value)
        # 1825 - 30, with no reduction
        self.assertEqual(1795, adjustment.adjusted_max_days.value)
        self.assertEqual(0, adjustment.max_term_reduction_days.value)
        self.assertEqual(frozenset({TermType.MIN_TERM}), adjustment.reduced_terms)


class TestReductionReachingNoTerms(unittest.TestCase):
    """Tests for calculate_sentence_adjustment under a term multiplier that
    matches the sentence but whose applies_to reaches neither of its terms."""

    def test_matching_rule_that_reaches_no_terms_subtracts_only_jail_credit(
        self,
    ) -> None:
        engine = RuleEngine(
            _regime(
                term_multipliers=[
                    TermMultiplierRule(
                        name="nonviolent_max_term_reduction",
                        description="35% reduction of nonviolent offenses' max terms",
                        when=None,
                        multiplier=0.65,
                        applies_to=[
                            ReductionTarget(
                                term=TermType.MAX_TERM,
                                when=FieldCondition(
                                    field="offense_group",
                                    operator=ConditionOperator.NOT_EQUALS,
                                    value=NevadaOffenseGroup.VIOLENCE,
                                ),
                            )
                        ],
                        statute=None,
                    )
                ],
                credit_rates=[],
                credit_caps=[],
                use_calendar_term_conversion=False,
            )
        )

        adjustment = calculate_sentence_adjustment(
            sentence=_VIOLENT_SENTENCE,
            start_date=_S1_START_DATE,
            engine=engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        # The rule matched, so its multiplier is reported, but it reduced no terms.
        assert adjustment.term_multiplier is not None
        self.assertEqual(0.65, adjustment.term_multiplier.multiplier.value)
        self.assertEqual(frozenset(), adjustment.reduced_terms)
        # 730 - 30 and 1825 - 30, with no reduction
        self.assertEqual(700, adjustment.adjusted_min_days.value)
        self.assertEqual(1795, adjustment.adjusted_max_days.value)

    def test_credit_rate_skips_unlisted_max_term(self) -> None:
        engine = RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=[
                    CreditRateRule(
                        name="min_term_stat_time",
                        description="Stat time off every offense's min term",
                        when=None,
                        rate=20.0,
                        per_unit=1,
                        unit=CreditRateUnit.MONTH,
                        rounding=CreditRounding.DOWN,
                        applies_to=[ReductionTarget(term=TermType.MIN_TERM, when=None)],
                        statute=None,
                    )
                ],
                credit_caps=[],
                use_calendar_term_conversion=False,
            )
        )

        adjustment = calculate_sentence_adjustment(
            sentence=_NONVIOLENT_SENTENCE,
            start_date=_S2_START_DATE,
            engine=engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        # 1825 - 30, with no credits
        self.assertEqual(1795, adjustment.adjusted_max_days.value)
        self.assertEqual(0, adjustment.max_term_reduction_days.value)


class TestNoReduction(unittest.TestCase):
    """Tests for calculate_sentence_adjustment under a regime with neither
    term_multipliers nor credit_rates."""

    def test_regime_without_reduction_subtracts_only_jail_credit(self) -> None:
        engine = RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=[],
                credit_caps=[],
                use_calendar_term_conversion=False,
            )
        )

        adjustment = calculate_sentence_adjustment(
            sentence=_NONVIOLENT_SENTENCE,
            start_date=_S2_START_DATE,
            engine=engine,
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            earned_credit_history=None,
        )

        assert adjustment.term_multiplier is not None
        self.assertEqual(1.0, adjustment.term_multiplier.multiplier.value)
        self.assertEqual(frozenset(), adjustment.reduced_terms)
        # Only the 30 days of jail credit come off each term.
        self.assertEqual(700, adjustment.adjusted_min_days.value)
        self.assertEqual(1795, adjustment.adjusted_max_days.value)


def _calendar_adjusted_max_days(*, start_date: date, term_days: int) -> int:
    """Returns the adjusted max term days of a sentence with a max term of
    term_days, under a calendar regime that earns 20 days of credit a month."""
    sentence = NevadaSentence(  # pylint: disable=abstract-class-instantiated
        sentence_id="S1",
        offense_id=9999,
        status=SentenceStatus.ACTIVE,
        min_term=Term(days=term_days),
        max_term=Term(days=term_days),
        initial_time_served=Term(),
        offense_category=NevadaOffenseCategory.CATEGORY_C,
        offense_group=NevadaOffenseGroup.OTHER,
    )
    engine = RuleEngine(
        _regime(
            term_multipliers=[],
            credit_rates=[_STAT_TIME],
            credit_caps=[],
            use_calendar_term_conversion=True,
        )
    )
    return calculate_sentence_adjustment(
        sentence=sentence,
        start_date=TrackedValue.input(start_date, "S1.start_date"),
        engine=engine,
        last_synced_date=_LAST_SYNCED_DATE,
        discipline_records=_NO_DISCIPLINE,
        earned_credit_history=None,
    ).adjusted_max_days.value


class TestCalendarMonthCreditAccrual(unittest.TestCase):
    """Tests for how credits accrue by calendar month: a partial first month, whole
    calendar months, then a partial last month. A partial month earns the credit
    prorated by the days served in it, rounded up."""

    def test_start_on_first_of_month_has_no_partial_first_month(self) -> None:
        # February's 28 days earn the whole 20 days of credit and cover 48, so a
        # 48-day term ends on the last day of February.
        self.assertEqual(
            28, _calendar_adjusted_max_days(start_date=date(2025, 2, 1), term_days=48)
        )

    def test_term_ending_in_the_partial_first_month(self) -> None:
        # March 20 through 31 is 12 possible days to serve in March. Serving 9 of them
        # earns ceil(20 * 9 / 31) = 6 days of credit, covering 15. Serving 8 earns 6
        # and covers only 14.
        self.assertEqual(
            9, _calendar_adjusted_max_days(start_date=date(2025, 3, 20), term_days=15)
        )

    def test_partial_first_month_then_whole_and_partial_months(self) -> None:
        # March 20-31 serves 12 days and earns ceil(20 * 12 / 31) = 8 credit,
        # covering 20. April's 30 days cover 50 and May's 31 cover 51, leaving 9 for
        # June. Serving 5 June days earns ceil(20 * 5 / 30) = 4 credit and covers 9,
        # while 4 days cover only 7. 12 + 30 + 31 + 5 = 78.
        self.assertEqual(
            78,
            _calendar_adjusted_max_days(start_date=date(2025, 3, 20), term_days=130),
        )

    def test_start_on_the_31st_does_not_shorten_later_months(self) -> None:
        # January 31 serves 1 day and earns ceil(20 / 31) = 1 credit, covering 2.
        # February covers 48, March 51 and April 50, leaving 49 for May, which takes
        # 30 days (29 days cover only 48). Every month is a calendar month, so none
        # starts on the 28th. 1 + 28 + 31 + 30 + 30 = 120.
        self.assertEqual(
            120,
            _calendar_adjusted_max_days(start_date=date(2025, 1, 31), term_days=200),
        )

    def test_start_on_the_31st_with_term_ending_in_march(self) -> None:
        # January 31 covers 2, February 48, leaving 49 for March, which takes 30
        # days. 1 + 28 + 30 = 59.
        self.assertEqual(
            59, _calendar_adjusted_max_days(start_date=date(2025, 1, 31), term_days=99)
        )

    def test_start_on_leap_day(self) -> None:
        # February 29, 2024 serves 1 day of 29 and earns 1 credit, covering 2. March
        # takes 23 days to cover the other 38. 1 + 23 = 24.
        self.assertEqual(
            24, _calendar_adjusted_max_days(start_date=date(2024, 2, 29), term_days=40)
        )


_STAT_CREDITS = EarnedCreditRule(
    name="stat_credits",
    description="Stat and work credits reduce active sentences, the min term too",
    when=None,
    credit_types=frozenset({NevadaCreditType.STAT, NevadaCreditType.WORK}),
    term_selection_strategy=EarnedCreditTermSelectionStrategy.ACTIVE_SENTENCES,
    applies_to_terms=[
        ReductionTarget(term=TermType.MAX_TERM, when=None),
        ReductionTarget(term=TermType.MIN_TERM, when=None),
    ],
    statute=None,
)
_RECORDED_CREDIT_START_DATE = date(2025, 1, 1)


def _recorded_credit_sentence(
    *, min_term: Term, max_term: Term, jail_credit: Term = Term()
) -> NevadaSentence:
    return NevadaSentence(  # pylint: disable=abstract-class-instantiated
        sentence_id="S1",
        offense_id=9999,
        status=SentenceStatus.ACTIVE,
        min_term=min_term,
        max_term=max_term,
        initial_time_served=jail_credit,
        offense_category=NevadaOffenseCategory.CATEGORY_C,
        offense_group=NevadaOffenseGroup.OTHER,
    )


def _stat_credit(
    credit_id: str, days: int, date_range_start_date: date, date_range_end_date: date
) -> EarnedCredit:
    return EarnedCredit(
        credit_id=credit_id,
        credit_type=NevadaCreditType.STAT,
        days=days,
        granted_date=date_range_end_date,
        credit_type_description="Test credit",
        note="",
        posted_by="test_user_1",
        date_range_start_date=date_range_start_date,
        date_range_end_date=date_range_end_date,
    )


def _history(current_date: date, *earned: EarnedCredit) -> EarnedCreditHistory:
    return EarnedCreditHistory(current_date=current_date, credits=list(earned))


def _recorded_credit_adjustment(
    sentence: NevadaSentence,
    history: EarnedCreditHistory | None,
    *,
    credit_rates: list[CreditRateRule] | None = None,
    credit_caps: list[CreditCapRule] | None = None,
    term_multipliers: list[TermMultiplierRule] | None = None,
) -> TrackedSentenceAdjustment:
    """Returns sentence's adjustment under a regime with the stat credit rate
    unless credit_rates or term_multipliers say otherwise."""
    if term_multipliers:
        rates: list[CreditRateRule] = []
    elif credit_rates is None:
        rates = [_STAT_TIME]
    else:
        rates = credit_rates
    engine = RuleEngine(
        _regime(
            term_multipliers=term_multipliers or [],
            credit_rates=rates,
            credit_caps=credit_caps or [],
            use_calendar_term_conversion=False,
            earned_credits=[_STAT_CREDITS],
        )
    )
    return calculate_sentence_adjustment(
        sentence=sentence,
        start_date=TrackedValue.input(_RECORDED_CREDIT_START_DATE, "S1.start_date"),
        engine=engine,
        last_synced_date=(
            _RECORDED_CREDIT_START_DATE if history is None else history.current_date
        ),
        discipline_records=_NO_DISCIPLINE,
        earned_credit_history=history,
    )


class TestRecordedCreditsUnderCreditRates(unittest.TestCase):
    """Tests for calculate_sentence_adjustment with an earned credit history under a
    regime with credit_rates, which uses days_per_month = 30."""

    def test_recorded_credits_replace_projection_until_the_current_date(self) -> None:
        sentence = _recorded_credit_sentence(
            min_term=Term(years=2), max_term=Term(years=5)
        )
        # 366 days are served through 2026-01-01, and a 240 day credit was granted.
        history = _history(
            date(2026, 1, 1),
            _stat_credit("C1", 240, date(2025, 6, 1), date(2025, 6, 30)),
        )

        adjustment = _recorded_credit_adjustment(sentence, history)

        # Max: 1825 - 240 - 366 = 1219 days to cover from 2026-01-02. 24 months of
        # 30 days cover 1200, and the last 19 take ceil(19 / (1 + 20 / 30)) = 12
        # days: 720 + 12 = 732 days, so 366 + 732 = 1098 days are served in all.
        self.assertEqual(1098, adjustment.adjusted_max_days.value)
        # Min: 730 - 240 - 366 = 124. 2 months cover 100, and the last 24 take
        # ceil(24 / (1 + 20 / 30)) = 15 days: 60 + 15 = 75, so 366 + 75 = 441.
        self.assertEqual(441, adjustment.adjusted_min_days.value)
        applied = assert_type(adjustment.earned_credits, AppliedEarnedCredits)
        self.assertEqual(frozenset({"C1"}), applied.credit_ids)

    def test_credit_record_rejects_a_rate_that_rounds_half_up(self) -> None:
        """A credit record carries whole credits only, so a rate that rounds
        half up has no fraction to carry past the record's current date and
        is rejected rather than projecting a day late."""
        sentence = _recorded_credit_sentence(
            min_term=Term(years=2), max_term=Term(years=5)
        )
        history = _history(
            date(2026, 1, 1),
            _stat_credit("C1", 60, _RECORDED_CREDIT_START_DATE, date(2026, 1, 1)),
        )

        with self.assertRaisesRegex(
            ValueError,
            r"credit rate \[1.0 days per 6 days served\] that rounds \[HALF_UP\]",
        ):
            _recorded_credit_adjustment(
                sentence,
                history,
                credit_rates=[
                    attr.evolve(_ONE_FOR_SIX, rounding=CreditRounding.HALF_UP)
                ],
            )

    def test_derivation_names_the_recorded_credits(self) -> None:
        sentence = _recorded_credit_sentence(
            min_term=Term(years=2), max_term=Term(years=5)
        )
        history = _history(
            date(2026, 1, 1),
            _stat_credit("C1", 240, date(2025, 6, 1), date(2025, 6, 30)),
        )

        adjustment = _recorded_credit_adjustment(sentence, history)

        self.assertEqual(
            "240 recorded days through 2026-01-01, then 20.0 days per month served, "
            "earned month by month from 2026-01-02 = 727",
            adjustment.max_term_reduction_days.formula,
        )
        recorded_days = [
            source
            for source in adjustment.max_term_reduction_days.sources
            if source.label == "S1.earned_credit_days_max_term"
        ]
        self.assertEqual(1, len(recorded_days))
        self.assertEqual(
            ["C1.days"], [source.label for source in recorded_days[0].sources]
        )

    def test_credits_that_match_the_projection_give_the_projected_dates(self) -> None:
        sentence = _recorded_credit_sentence(
            min_term=Term(years=2), max_term=Term(years=5)
        )
        # 12 months of 30 days are served through 2025-12-26, each earning 20 days.
        months = [
            _stat_credit(
                f"C{month:02}",
                20,
                _RECORDED_CREDIT_START_DATE + timedelta(days=30 * (month - 1)),
                _RECORDED_CREDIT_START_DATE + timedelta(days=30 * month - 1),
            )
            for month in range(1, 13)
        ]
        history = _history(date(2025, 12, 26), *months)

        recorded = _recorded_credit_adjustment(sentence, history)
        projected = _recorded_credit_adjustment(sentence, None)

        self.assertEqual(1095, projected.adjusted_max_days.value)
        self.assertEqual(
            projected.adjusted_max_days.value, recorded.adjusted_max_days.value
        )
        self.assertEqual(
            projected.adjusted_min_days.value, recorded.adjusted_min_days.value
        )

    def test_history_before_the_start_date_projects_from_the_start(self) -> None:
        sentence = _recorded_credit_sentence(
            min_term=Term(years=2), max_term=Term(years=5)
        )

        recorded = _recorded_credit_adjustment(sentence, _history(date(2024, 12, 31)))
        projected = _recorded_credit_adjustment(sentence, None)

        self.assertEqual(
            projected.adjusted_max_days.value, recorded.adjusted_max_days.value
        )

    def test_sentence_finished_before_the_current_date(self) -> None:
        sentence = _recorded_credit_sentence(
            min_term=Term(days=50), max_term=Term(days=100)
        )
        history = _history(
            date(2025, 12, 31),
            _stat_credit("C1", 40, date(2025, 1, 1), date(2025, 1, 31)),
            _stat_credit("C2", 20, date(2025, 2, 1), date(2025, 2, 28)),
        )

        adjustment = _recorded_credit_adjustment(sentence, history)

        # 100 - 60 days of credit. The 50 day min term is covered by the credits.
        self.assertEqual(40, adjustment.adjusted_max_days.value)
        self.assertEqual(0, adjustment.adjusted_min_days.value)
        self.assertEqual(60, adjustment.max_term_reduction_days.value)

    def test_recorded_credits_that_total_less_than_zero_lengthen_the_terms(
        self,
    ) -> None:
        sentence = _recorded_credit_sentence(
            min_term=Term(days=50), max_term=Term(days=100)
        )
        history = _history(
            date(2025, 12, 31),
            _stat_credit("C1", 10, date(2025, 1, 1), date(2025, 1, 31)),
            _stat_credit("C2", -40, date(2025, 2, 1), date(2025, 2, 28)),
        )

        adjustment = _recorded_credit_adjustment(sentence, history)

        # The credits total -30 days, so each term gets 30 days longer.
        self.assertEqual(130, adjustment.adjusted_max_days.value)
        self.assertEqual(80, adjustment.adjusted_min_days.value)
        self.assertEqual(-30, adjustment.max_term_reduction_days.value)

    def test_jail_credit_time_earns_only_the_recorded_credits(self) -> None:
        sentence = _recorded_credit_sentence(
            min_term=Term(years=2),
            max_term=Term(years=5),
            jail_credit=Term(days=30),
        )
        current_date = date(2024, 12, 31)

        projected = _recorded_credit_adjustment(sentence, None)
        recorded_like_the_projection = _recorded_credit_adjustment(
            sentence,
            _history(
                current_date,
                _stat_credit("C1", 20, date(2024, 12, 2), date(2024, 12, 31)),
            ),
        )
        nothing_recorded = _recorded_credit_adjustment(sentence, _history(current_date))

        # The projection credits int(30 / 30 * 20) = 20 days on the jail credit.
        self.assertEqual(1065, projected.adjusted_max_days.value)
        self.assertEqual(1065, recorded_like_the_projection.adjusted_max_days.value)
        # With none recorded there are 1825 - 30 = 1795 days to cover. 35 months
        # cover 1750, and the last 45 take ceil(45 / (1 + 20 / 30)) = 27 days.
        self.assertEqual(1077, nothing_recorded.adjusted_max_days.value)

    def test_cap_limits_recorded_and_projected_credits_together(self) -> None:
        sentence = _recorded_credit_sentence(
            min_term=Term(years=2), max_term=Term(years=5)
        )
        history = _history(
            date(2026, 1, 1),
            _stat_credit("C1", 240, date(2025, 6, 1), date(2025, 6, 30)),
        )

        adjustment = _recorded_credit_adjustment(
            sentence, history, credit_caps=[_MIN_TERM_CREDIT_CAP]
        )

        # The cap is int(730 * 0.1) = 73 days against 289 recorded and projected.
        self.assertEqual(657, adjustment.adjusted_min_days.value)
        self.assertEqual(1098, adjustment.adjusted_max_days.value)

    def test_recorded_credits_reduce_a_term_the_credit_rate_does_not(self) -> None:
        max_term_only = CreditRateRule(
            name="max_term_only",
            description="Stat time off the max term only",
            when=None,
            rate=20.0,
            per_unit=1,
            unit=CreditRateUnit.MONTH,
            rounding=CreditRounding.DOWN,
            applies_to=[ReductionTarget(term=TermType.MAX_TERM, when=None)],
            statute=None,
        )
        sentence = _recorded_credit_sentence(
            min_term=Term(years=2), max_term=Term(years=5)
        )
        history = _history(
            date(2026, 1, 1),
            _stat_credit("C1", 20, date(2025, 6, 1), date(2025, 6, 30)),
        )

        adjustment = _recorded_credit_adjustment(
            sentence, history, credit_rates=[max_term_only]
        )

        self.assertEqual(710, adjustment.adjusted_min_days.value)

    def test_daily_rate_projects_from_the_day_after_the_current_date(self) -> None:
        sentence = _recorded_credit_sentence(
            min_term=Term(days=50), max_term=Term(days=100)
        )
        # 30 days are served through 2025-01-30, and 10 days of credit recorded.
        history = _history(
            date(2025, 1, 30),
            _stat_credit("C1", 10, date(2025, 1, 1), date(2025, 1, 30)),
        )

        adjustment = _recorded_credit_adjustment(
            sentence, history, credit_rates=[_ONE_FOR_SIX]
        )

        # Max: 100 - 10 - 30 = 60 days to cover from 2025-01-31 at 7/6 days per
        # day served, so ceil(60 / (7/6)) = 52 more: 30 + 52 = 82 days served.
        self.assertEqual(82, adjustment.adjusted_max_days.value)
        # Min: 50 - 10 - 30 = 10, so ceil(10 / (7/6)) = 9 more: 30 + 9 = 39.
        self.assertEqual(39, adjustment.adjusted_min_days.value)
        self.assertEqual(
            "10 recorded days through 2025-01-30, then 1.0 days per 6 days served, "
            "earned on every day served from 2025-01-31 = 18",
            adjustment.max_term_reduction_days.formula,
        )


class TestRecordedCreditsUnderTermMultiplier(unittest.TestCase):
    """Tests for calculate_sentence_adjustment with an earned credit history under a
    regime with term_multipliers."""

    def test_recorded_credits_come_off_after_the_multiplier(self) -> None:
        sentence = _recorded_credit_sentence(
            min_term=Term(years=2), max_term=Term(years=5)
        )
        history = _history(
            date(2026, 1, 1),
            _stat_credit("C1", 60, date(2025, 6, 1), date(2025, 6, 30)),
        )

        adjustment = _recorded_credit_adjustment(
            sentence, history, term_multipliers=[_STANDARD_TERM_REDUCTION]
        )

        # Max: int(1825 * 0.65) = 1186, less 60. Min: int(730 * 0.65) = 474, less 60.
        self.assertEqual(1126, adjustment.adjusted_max_days.value)
        self.assertEqual(414, adjustment.adjusted_min_days.value)
        # 1825 - 1186 from the multiplier, and 60 recorded.
        self.assertEqual(699, adjustment.max_term_reduction_days.value)

    def test_recorded_credits_that_total_less_than_zero_lengthen_the_terms(
        self,
    ) -> None:
        sentence = _recorded_credit_sentence(
            min_term=Term(years=2), max_term=Term(years=5)
        )
        history = _history(
            date(2026, 1, 1),
            _stat_credit("C1", 20, date(2025, 6, 1), date(2025, 6, 30)),
            _stat_credit("C2", -80, date(2025, 7, 1), date(2025, 7, 31)),
        )

        adjustment = _recorded_credit_adjustment(
            sentence, history, term_multipliers=[_STANDARD_TERM_REDUCTION]
        )

        # Max: int(1825 * 0.65) = 1186, plus 60. Min: int(730 * 0.65) = 474, plus 60.
        self.assertEqual(1246, adjustment.adjusted_max_days.value)
        self.assertEqual(534, adjustment.adjusted_min_days.value)
        # 1825 - 1186 from the multiplier, less the 60 the credits add.
        self.assertEqual(579, adjustment.max_term_reduction_days.value)

    def test_history_without_credits_leaves_the_multiplied_terms(self) -> None:
        sentence = _recorded_credit_sentence(
            min_term=Term(years=2), max_term=Term(years=5)
        )

        adjustment = _recorded_credit_adjustment(
            sentence,
            _history(date(2026, 1, 1)),
            term_multipliers=[_STANDARD_TERM_REDUCTION],
        )

        self.assertEqual(1186, adjustment.adjusted_max_days.value)
        self.assertEqual(639, adjustment.max_term_reduction_days.value)


_PAROLE_CLASS_III_STOPS = EarningStopsRule(
    kinds=frozenset({ArizonaEarningStopKind.PAROLE_CLASS_III})
)


def _stop(start_date: date, days: int) -> EarningStop:
    return EarningStop(
        sentence_id="S2",
        kind=ArizonaEarningStopKind.PAROLE_CLASS_III,
        start_date=start_date,
        days=days,
        is_concurrent=False,
        source_id=f"DHC-{start_date}",
    )


class TestLedgerCreditsUnderCreditRates(unittest.TestCase):
    """Tests for a regime with earning_stops, whose credit ledger stands in for
    the recorded credits: the ledger runs from the RETRO date through the as-of
    date, its balance comes off the term, and the rate projects the rest.

    _NONVIOLENT_SENTENCE has a 5 year (1825 day) max term, a 2 year (730 day)
    min term, and 30 days of jail credit, so its RETRO date is 2024-12-02.
    """

    def _adjust(
        self,
        *,
        last_synced_date: date,
        stops: list[EarningStop],
        forfeitures: list[CreditForfeiture],
        credit_caps: list[CreditCapRule] | None = None,
        credit_rates: list[CreditRateRule] | None = None,
        earning_delays: list[EarningDelayRule] | None = None,
    ) -> TrackedSentenceAdjustment:
        engine = RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=credit_rates or [_ONE_FOR_SIX],
                credit_caps=credit_caps or [],
                use_calendar_term_conversion=False,
                earning_stops=_PAROLE_CLASS_III_STOPS,
                earning_delays=earning_delays,
            )
        )
        return calculate_sentence_adjustment(
            sentence=_NONVIOLENT_SENTENCE,
            start_date=_S2_START_DATE,
            engine=engine,
            last_synced_date=last_synced_date,
            discipline_records=DisciplineRecords(
                earning_stops=stops, forfeitures=forfeitures
            ),
            earned_credit_history=None,
        )

    def test_a_mandatory_forfeiture_s_shortfall_adds_to_the_days_to_serve(
        self,
    ) -> None:
        """Nine days from the RETRO date, 1 credit is held. An ordinary 10 day
        forfeiture takes that credit and drops the rest: 395 earning days earn
        65 credits, 64 held, 1366 days left to serve, 1171 of them. A mandatory
        one takes all 10, so 55 are held and 1375 days are left: 1178 to serve,
        seven more, since the extra days earn a credit of their own."""

        def adjusted_days(is_mandatory: bool) -> int:
            return self._adjust(
                last_synced_date=date(2026, 1, 1),
                stops=[],
                forfeitures=[
                    CreditForfeiture(
                        sentence_id="S2",
                        date=date(2024, 12, 10),
                        days=10,
                        is_mandatory=is_mandatory,
                        source_id="FF-1",
                    )
                ],
            ).adjusted_max_days.value

        self.assertEqual(365 + 1171, adjusted_days(False))
        self.assertEqual(365 + 1178, adjusted_days(True))

    def test_a_shortfall_on_a_flat_sentence_never_adds_days_to_the_term(
        self,
    ) -> None:
        """A flat sentence earns nothing, so a mandatory forfeiture's shortfall
        is never earned back. The person still serves the full term and no
        more: 1825 days less the 30 of jail credit."""
        adjustment = self._adjust(
            last_synced_date=date(2025, 1, 1),
            stops=[],
            forfeitures=[
                CreditForfeiture(
                    sentence_id="S2",
                    date=date(2024, 12, 10),
                    days=5,
                    is_mandatory=True,
                    source_id="FF-1",
                )
            ],
            credit_rates=[attr.evolve(_ONE_FOR_SIX, rate=0.0)],
        )

        self.assertEqual(1825 - 30, adjustment.adjusted_max_days.value)
        self.assertEqual(0, adjustment.max_term_reduction_days.value)

    def test_an_open_shortfall_comes_out_of_the_credits_earned_after_the_ledger(
        self,
    ) -> None:
        """Counted six weeks after a mandatory 10 on 1 held, the ledger still
        owes 2. The projection earns those back first, so the days to serve
        match the count made after the credits filled the shortfall."""

        def adjusted_days(last_synced_date: date) -> int:
            return self._adjust(
                last_synced_date=last_synced_date,
                stops=[],
                forfeitures=[
                    CreditForfeiture(
                        sentence_id="S2",
                        date=date(2024, 12, 10),
                        days=10,
                        is_mandatory=True,
                        source_id="FF-1",
                    )
                ],
            ).adjusted_max_days.value

        self.assertEqual(
            adjusted_days(date(2026, 1, 1)), adjusted_days(date(2025, 1, 15))
        )

    def test_balance_comes_off_the_term_and_the_rate_projects_the_rest(self) -> None:
        """A year in, with a 30 day stop and a 10 day forfeiture: the 395 days
        from the RETRO date less the stop are 365 earning days, 60 credits less
        10 forfeited. Of the 1825 day term, 30 jail days, 365 days served, and
        50 credits are covered, leaving 1380 days to serve at seven for six:
        1183 days and 197 credits."""
        adjustment = self._adjust(
            last_synced_date=date(2026, 1, 1),
            stops=[_stop(date(2025, 6, 1), 30)],
            forfeitures=[
                CreditForfeiture(
                    sentence_id="S2",
                    date=date(2025, 9, 1),
                    days=10,
                    is_mandatory=False,
                    source_id="FF-1",
                )
            ],
        )

        self.assertEqual(365 + 1183, adjustment.adjusted_max_days.value)
        self.assertEqual(50 + 197, adjustment.max_term_reduction_days.value)
        self.assertIn(
            "50 recorded days through 2025-12-31",
            assert_type(adjustment.max_term_reduction_days.formula, str),
        )
        self.assertIn(
            "S2.credit_balance_days",
            [s.label for s in adjustment.max_term_reduction_days.sources],
        )
        self.assertIsNone(adjustment.earned_credits)

    def test_a_ledger_with_no_discipline_matches_the_full_projection(self) -> None:
        """On every as-of date in the first year the ledger ends the term on the
        same day as the projection. The ledger drops the fraction of a credit
        held on the as-of date, which for other terms can land the end a day
        later than the projection: a 100 day term with no jail credit, counted
        three days in, serves 87 days to the projection's 86."""
        from_the_start = self._adjust(
            last_synced_date=_START_DATE, stops=[], forfeitures=[]
        )
        self.assertEqual(1535, from_the_start.adjusted_max_days.value)

        for days_in in (1, 31, 100, 200, 300, 365):
            last_synced_date = _START_DATE + timedelta(days=days_in)
            with self.subTest(last_synced_date=last_synced_date):
                with_ledger = self._adjust(
                    last_synced_date=last_synced_date, stops=[], forfeitures=[]
                )
                self.assertEqual(1535, with_ledger.adjusted_max_days.value)

    def test_a_last_synced_date_past_the_release_day_leaves_the_term_where_it_ended(
        self,
    ) -> None:
        """The term ends 1535 days after the start. Counting through a later
        as-of date must not keep earning past that day and pull the end in."""
        for days_in in (1535, 1536, 2000, 3650):
            last_synced_date = _START_DATE + timedelta(days=days_in)
            with self.subTest(last_synced_date=last_synced_date):
                adjustment = self._adjust(
                    last_synced_date=last_synced_date, stops=[], forfeitures=[]
                )
                self.assertEqual(1535, adjustment.adjusted_max_days.value)

    def test_a_stop_still_running_on_the_last_synced_date_delays_projection(
        self,
    ) -> None:
        """A 60 day stop from 2025-12-15 runs to 2026-02-13. The 378 days before
        it hold 63 credits, the stop's days are served with none, and the rate
        projects from the day earning resumes: 408 days served since the start,
        1324 to cover, served in 1135 days."""
        adjustment = self._adjust(
            last_synced_date=date(2026, 1, 1),
            stops=[_stop(date(2025, 12, 15), 60)],
            forfeitures=[],
        )

        self.assertEqual(408 + 1135, adjustment.adjusted_max_days.value)
        self.assertIn(
            "63 recorded days through 2026-02-12",
            assert_type(adjustment.max_term_reduction_days.formula, str),
        )

    def test_the_cap_applies_once_to_held_and_projected_credits(self) -> None:
        """The min term's cap is 73 days. Held credits and projected credits
        together would be 90, so the cap takes 17 off the total."""
        adjustment = self._adjust(
            last_synced_date=date(2026, 1, 1),
            stops=[_stop(date(2025, 6, 1), 30)],
            forfeitures=[
                CreditForfeiture(
                    sentence_id="S2",
                    date=date(2025, 9, 1),
                    days=10,
                    is_mandatory=False,
                    source_id="FF-1",
                )
            ],
            credit_caps=[_MIN_TERM_CREDIT_CAP],
        )

        self.assertEqual(730 - 30 - 73, adjustment.adjusted_min_days.value)

    def test_no_ledger_until_the_sentence_starts(self) -> None:
        adjustment = self._adjust(
            last_synced_date=date(2024, 12, 31), stops=[], forfeitures=[]
        )

        self.assertEqual(1535, adjustment.adjusted_max_days.value)
        self.assertNotIn(
            "recorded days",
            assert_type(adjustment.max_term_reduction_days.formula, str),
        )

    def test_an_earning_delay_holds_credits_back_before_the_first_stop(self) -> None:
        """Earning starts 60 days after the sentence, on 2025-03-02, so the
        ledger's first period is empty. From then to the 30 day stop on
        2025-06-01 are 91 earning days, and from 2025-07-01 to the as-of date
        184 more: 275 days, 45 credits and five sixths of the next carried.
        1385 days are left to cover; the carried fraction turns the 1,187th
        day's credit whole, a day sooner than a fresh count would."""
        adjustment = self._adjust(
            last_synced_date=date(2026, 1, 1),
            stops=[_stop(date(2025, 6, 1), 30)],
            forfeitures=[],
            earning_delays=[
                EarningDelayRule(
                    name="sixty_day_wait",
                    description="Credits start sixty days into the sentence",
                    when=None,
                    earning_starts="sentence_start_date + 60",
                    statute=None,
                )
            ],
        )

        self.assertEqual(365 + 1187, adjustment.adjusted_max_days.value)
        self.assertIn(
            "45 recorded days through 2025-12-31",
            assert_type(adjustment.max_term_reduction_days.formula, str),
        )

    def test_records_under_a_regime_without_earning_stops_are_rejected(self) -> None:
        engine = RuleEngine(
            _regime(
                term_multipliers=[],
                credit_rates=[_ONE_FOR_SIX],
                credit_caps=[],
                use_calendar_term_conversion=False,
            )
        )

        with self.assertRaisesRegex(
            ValueError,
            r"^Sentence \[S2\] has earning stops or forfeitures recorded, but regime "
            r"\[TEST_REGIME\] declares no earning_stops block",
        ):
            calculate_sentence_adjustment(
                sentence=_NONVIOLENT_SENTENCE,
                start_date=_S2_START_DATE,
                engine=engine,
                last_synced_date=date(2026, 1, 1),
                discipline_records=DisciplineRecords(
                    earning_stops=[_stop(date(2025, 6, 1), 30)], forfeitures=[]
                ),
                earned_credit_history=None,
            )

    def test_ledger_with_a_monthly_rate_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError, r"a credit ledger is only counted for a rate per DAY"
        ):
            self._adjust(
                last_synced_date=date(2026, 1, 1),
                stops=[],
                forfeitures=[],
                credit_rates=[_STAT_TIME],
            )


if __name__ == "__main__":
    unittest.main()
