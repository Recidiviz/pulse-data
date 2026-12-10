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
"""Tests for recidiviz/sentence_calculator/engine/calculator.py, under Nevada's
SB_413 regime."""

import unittest
from datetime import date, timedelta
from unittest import mock

import attr
from dateutil.relativedelta import relativedelta

from recidiviz.common.constants.states import StateCode
from recidiviz.sentence_calculator.calendars.state_holiday_calendar import (
    load_state_holiday_calendar,
)
from recidiviz.sentence_calculator.engine import calculator
from recidiviz.sentence_calculator.engine.calculator import calculate_sentences
from recidiviz.sentence_calculator.models.inputs import (
    CreditTarget,
    DisciplineRecords,
    EarnedCredit,
    EarnedCreditHistory,
    EarningStop,
    SentenceCalculationInput,
    SentenceStatus,
    SentenceType,
    Term,
    TermType,
)
from recidiviz.sentence_calculator.models.outputs import (
    SentenceCalculationResult,
    TrackedProjectedDates,
    UnappliedEarnedCredit,
)
from recidiviz.sentence_calculator.models.rules import (
    DateFormulaRule,
    LawRegime,
    ReleaseDayShiftDirection,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_az import (
    ArizonaEarningStopKind,
    ArizonaPerson,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaCreditType,
    NevadaOffenseCategory,
    NevadaOffenseGroup,
    NevadaPerson,
    NevadaSentence,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue
from recidiviz.sentence_calculator.rules.loader import load_law_regime
from recidiviz.tests.sentence_calculator.us_az.golden_case import arizona_sentence
from recidiviz.utils.types import assert_type

_LAST_SYNCED_DATE = date(2024, 1, 1)
_NO_DISCIPLINE = DisciplineRecords(earning_stops=[], forfeitures=[])

_SB_413 = "SB_413"
_PRE_413 = "PRE_413"


class TestCalculateSentences(unittest.TestCase):
    """Tests for calculate_sentences with sentences that all have end dates."""

    def test_single_sentence_standard_reduction(self) -> None:
        calculation_input = SentenceCalculationInput(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            sentences=[
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S1",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=1000),
                    max_term=Term(days=2000),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                )
            ],
        )

        result = calculate_sentences(calculation_input, release_day_calendar=None)

        self.assertIsNone(result.most_severe_no_end_date_sentence_type)
        assert result.longest_path is not None
        self.assertEqual(["S1"], result.longest_path.path_sentence_ids)
        [adjustment] = result.sentence_adjustments
        # int(1000 * 0.65) and int(2000 * 0.65)
        self.assertEqual(650, adjustment.adjusted_min_days.value)
        self.assertEqual(1300, adjustment.adjusted_max_days.value)
        self.assertEqual(
            frozenset({TermType.MIN_TERM, TermType.MAX_TERM}),
            adjustment.reduced_terms,
        )
        assert result.projected_dates is not None
        self.assertEqual(
            {
                # 2025-01-01 + 650 days - 1
                "parole_eligibility_date": date(2026, 10, 12),
                # 2025-01-01 + 1300 days - 1
                "projected_expiration_date": date(2028, 7, 23),
                # projected_expiration_date - 12 months, since the unadjusted max
                # term is at least three years.
                "mandatory_parole_release_date": date(2027, 7, 23),
            },
            {
                name: tracked.value
                for name, tracked in result.projected_dates.dates.items()
            },
        )

    def test_category_a_sentence_reduces_max_term_only(self) -> None:
        calculation_input = SentenceCalculationInput(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            sentences=[
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S1",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=1000),
                    max_term=Term(days=2000),
                    offense_category=NevadaOffenseCategory.CATEGORY_A,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                )
            ],
        )

        [adjustment] = calculate_sentences(
            calculation_input, release_day_calendar=None
        ).sentence_adjustments

        self.assertEqual(1000, adjustment.adjusted_min_days.value)
        self.assertEqual(1300, adjustment.adjusted_max_days.value)
        self.assertEqual(frozenset({TermType.MAX_TERM}), adjustment.reduced_terms)

    def test_jail_credit_comes_off_both_terms(self) -> None:
        calculation_input = SentenceCalculationInput(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            sentences=[
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S1",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=1000),
                    max_term=Term(days=2000),
                    initial_time_served=Term(days=100),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                )
            ],
        )

        [adjustment] = calculate_sentences(
            calculation_input, release_day_calendar=None
        ).sentence_adjustments

        self.assertEqual(550, adjustment.adjusted_min_days.value)
        self.assertEqual(1200, adjustment.adjusted_max_days.value)

    def test_consecutive_chain_sums_adjusted_terms(self) -> None:
        calculation_input = SentenceCalculationInput(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            sentences=[
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S1",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=400),
                    max_term=Term(days=1000),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                ),
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S2",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    parent_sentence_id="S1",
                    min_term=Term(days=200),
                    max_term=Term(days=500),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                ),
            ],
        )

        result = calculate_sentences(calculation_input, release_day_calendar=None)

        assert result.longest_path is not None
        self.assertEqual(["S1", "S2"], result.longest_path.path_sentence_ids)
        # 650 + 325
        self.assertEqual(
            975, assert_type(result.longest_path.total_days, TrackedValue).value
        )
        assert result.projected_dates is not None
        # S1 starts 2025-01-01, so the path's adjusted max of 975 days ends on
        # 2027-09-02.
        self.assertEqual(
            date(2027, 9, 2),
            result.projected_dates.dates["projected_expiration_date"].value,
        )

    def test_consecutive_start_date_after_last_synced_date_is_ignored(self) -> None:
        """S2's start date of 2026-06-01 is after the input's last_synced_date, so S2
        starts the day after S1 ends, as if it had no start date."""
        calculation_input = SentenceCalculationInput(
            state_code=StateCode.US_NV,
            last_synced_date=date(2026, 5, 31),
            discipline_records=_NO_DISCIPLINE,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            sentences=[
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S1",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=400),
                    max_term=Term(days=1000),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                ),
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S2",
                    offense_id=9999,
                    status=SentenceStatus.PENDING,
                    parent_sentence_id="S1",
                    start_date=date(2026, 6, 1),
                    min_term=Term(days=200),
                    max_term=Term(days=500),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                ),
            ],
        )

        result = calculate_sentences(calculation_input, release_day_calendar=None)

        assert result.longest_path is not None
        # S1's adjusted max of 650 days ends on 2026-10-12.
        self.assertEqual(
            date(2026, 10, 13),
            result.longest_path.sentence_terms["S2"].start_date.value,
        )
        self.assertEqual(["S1", "S2"], result.longest_path.path_sentence_ids)
        # 650 + 325
        self.assertEqual(
            975, assert_type(result.longest_path.total_days, TrackedValue).value
        )

    def test_overlapping_controlling_sentences_expire_with_the_last_one(self) -> None:
        calculation_input = SentenceCalculationInput(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            sentences=[
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S1",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=400),
                    max_term=Term(days=1000),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                ),
                # A separate chain that starts five months later.
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S2",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 6, 1),
                    min_term=Term(days=400),
                    max_term=Term(days=1000),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                ),
            ],
        )

        result = calculate_sentences(calculation_input, release_day_calendar=None)

        assert result.longest_path is not None
        self.assertEqual(["S1", "S2"], result.longest_path.path_sentence_ids)
        # Each max term is 650 days. S1 ends 2026-10-12 and S2 ends 2027-03-12, so
        # the path runs 801 days from 2025-01-01, not 650 + 650.
        self.assertEqual(
            801, assert_type(result.longest_path.total_days, TrackedValue).value
        )
        assert result.projected_dates is not None
        self.assertEqual(
            date(2027, 3, 12),
            result.projected_dates.dates["projected_expiration_date"].value,
        )

    def test_good_time_days_counts_the_reduction_jail_credit_covers(self) -> None:
        """Jail credit covers all of the reduced max term, so the 128 days the
        reduction took off it still count as good time."""
        calculation_input = SentenceCalculationInput(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            sentences=[
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S1",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=100),
                    max_term=Term(days=365),
                    initial_time_served=Term(days=300),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                )
            ],
        )

        with mock.patch.object(
            calculator,
            "evaluate_date_formulas",
            wraps=calculator.evaluate_date_formulas,
        ) as mock_evaluate_date_formulas:
            calculate_sentences(calculation_input, release_day_calendar=None)

        context = mock_evaluate_date_formulas.call_args.kwargs["context"]
        # max(0, int(365 * 0.65) - 300)
        self.assertEqual(0, context.adjusted_max_days.value)
        # 365 - int(365 * 0.65)
        self.assertEqual(128, context.good_time_days.value)

    def test_jail_credit_days_comes_from_the_first_path_sentence(self) -> None:
        calculation_input = SentenceCalculationInput(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            sentences=[
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S1",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=400),
                    max_term=Term(days=1000),
                    initial_time_served=Term(days=100),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                ),
                # A separate chain that starts five months later, with its own
                # jail credit.
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S2",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 6, 1),
                    min_term=Term(days=400),
                    max_term=Term(days=1000),
                    initial_time_served=Term(days=200),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                ),
            ],
        )

        with mock.patch.object(
            calculator,
            "evaluate_date_formulas",
            wraps=calculator.evaluate_date_formulas,
        ) as mock_evaluate_date_formulas:
            result = calculate_sentences(calculation_input, release_day_calendar=None)

        assert result.longest_path is not None
        # S1 ends 650 - 100 days in, on 2026-07-04, and S2 ends 650 - 200 days
        # in, on 2026-08-24, so S2 becomes controlling.
        self.assertEqual(["S1", "S2"], result.longest_path.path_sentence_ids)
        context = mock_evaluate_date_formulas.call_args.kwargs["context"]
        # S1's 100 days, not 100 + 200.
        self.assertEqual(100, context.jail_credit_days.value)

    def test_concurrent_sentences_longer_one_controls(self) -> None:
        calculation_input = SentenceCalculationInput(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            sentences=[
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S1",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=400),
                    max_term=Term(days=1000),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                ),
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S2",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=400),
                    max_term=Term(days=2000),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                ),
            ],
        )

        result = calculate_sentences(calculation_input, release_day_calendar=None)

        assert result.longest_path is not None
        self.assertEqual(["S2"], result.longest_path.path_sentence_ids)
        self.assertEqual(
            1300, assert_type(result.longest_path.total_days, TrackedValue).value
        )

    def test_parole_eligibility_date_can_come_from_sentence_that_never_controls(
        self,
    ) -> None:
        """S2's reduced max term ends later, so S2 controls, but S1's min term
        isn't reduced because S1 is a category A felony. S1 has the later PED."""
        calculation_input = SentenceCalculationInput(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            sentences=[
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S1",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=1000),
                    max_term=Term(days=2000),
                    offense_category=NevadaOffenseCategory.CATEGORY_A,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                ),
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S2",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=400),
                    max_term=Term(days=2200),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                ),
            ],
        )

        result = calculate_sentences(calculation_input, release_day_calendar=None)

        assert result.longest_path is not None
        self.assertEqual(["S2"], result.longest_path.path_sentence_ids)
        assert result.projected_dates is not None
        self.assertEqual(
            {
                # S1's PED, 2025-01-01 + its unreduced 1000 day min term - 1. S2's
                # PED, 2025-01-01 + 260 days - 1, is earlier.
                "parole_eligibility_date": date(2027, 9, 27),
                # 2025-01-01 + S2's adjusted 1430 day max term - 1
                "projected_expiration_date": date(2028, 11, 30),
                "mandatory_parole_release_date": date(2027, 11, 30),
            },
            {
                name: tracked.value
                for name, tracked in result.projected_dates.dates.items()
            },
        )
        self.assertEqual(
            (result.longest_path.max_ped,),
            result.projected_dates.dates["parole_eligibility_date"].sources,
        )

    def test_bped_counts_only_the_aggregate(self) -> None:
        """S2, outside the aggregate S1, has the longer min term, but only the
        aggregate's min term counts toward the BPED."""
        result = calculate_sentences(
            SentenceCalculationInput(
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=_NO_DISCIPLINE,
                state_code=StateCode.US_NV,
                law_regime_id=_SB_413,
                person=NevadaPerson(),
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S1",
                        offense_id=9999,
                        start_date=date(2025, 1, 1),
                        min_term=Term(days=400),
                        max_term=Term(days=1000),
                        offense_category=NevadaOffenseCategory.CATEGORY_C,
                        offense_group=NevadaOffenseGroup.OTHER,
                        status=SentenceStatus.ACTIVE,
                        sentence_type=SentenceType.OTHER,
                        is_aggregate=True,
                    ),
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S2",
                        offense_id=9999,
                        start_date=date(2025, 1, 1),
                        min_term=Term(days=1000),
                        max_term=Term(days=2000),
                        offense_category=NevadaOffenseCategory.CATEGORY_C,
                        offense_group=NevadaOffenseGroup.OTHER,
                        status=SentenceStatus.ACTIVE,
                        sentence_type=SentenceType.OTHER,
                        is_aggregate=False,
                    ),
                ],
            ),
            release_day_calendar=None,
        )

        assert result.projected_dates is not None
        self.assertEqual(
            # 2025-01-01 + S1's unadjusted 400 day min term - 1
            date(2026, 2, 4),
            result.projected_dates.dates["base_parole_eligibility_date"].value,
        )

    def test_bped_comes_from_the_aggregate_whose_min_term_ends_last(self) -> None:
        result = calculate_sentences(
            SentenceCalculationInput(
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=_NO_DISCIPLINE,
                state_code=StateCode.US_NV,
                law_regime_id=_SB_413,
                person=NevadaPerson(),
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S1",
                        offense_id=9999,
                        start_date=date(2025, 1, 1),
                        min_term=Term(days=400),
                        max_term=Term(days=1000),
                        offense_category=NevadaOffenseCategory.CATEGORY_C,
                        offense_group=NevadaOffenseGroup.OTHER,
                        status=SentenceStatus.ACTIVE,
                        sentence_type=SentenceType.OTHER,
                        is_aggregate=True,
                    ),
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S2",
                        offense_id=9999,
                        start_date=date(2025, 1, 1),
                        min_term=Term(days=1000),
                        max_term=Term(days=2000),
                        offense_category=NevadaOffenseCategory.CATEGORY_C,
                        offense_group=NevadaOffenseGroup.OTHER,
                        status=SentenceStatus.ACTIVE,
                        sentence_type=SentenceType.OTHER,
                        is_aggregate=True,
                    ),
                ],
            ),
            release_day_calendar=None,
        )

        assert result.projected_dates is not None
        self.assertEqual(
            # 2025-01-01 + S2's unadjusted 1000 day min term - 1
            date(2027, 9, 27),
            result.projected_dates.dates["base_parole_eligibility_date"].value,
        )

    def test_bped_prefers_an_active_aggregate(self) -> None:
        """S2's min term ends later, but S2 has been discharged, so the active S1
        sets the BPED."""
        result = calculate_sentences(
            SentenceCalculationInput(
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=_NO_DISCIPLINE,
                state_code=StateCode.US_NV,
                law_regime_id=_SB_413,
                person=NevadaPerson(),
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S1",
                        offense_id=9999,
                        start_date=date(2025, 1, 1),
                        min_term=Term(days=400),
                        max_term=Term(days=1000),
                        offense_category=NevadaOffenseCategory.CATEGORY_C,
                        offense_group=NevadaOffenseGroup.OTHER,
                        status=SentenceStatus.ACTIVE,
                        sentence_type=SentenceType.OTHER,
                        is_aggregate=True,
                    ),
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S2",
                        offense_id=9999,
                        start_date=date(2025, 1, 1),
                        min_term=Term(days=1000),
                        max_term=Term(days=2000),
                        offense_category=NevadaOffenseCategory.CATEGORY_C,
                        offense_group=NevadaOffenseGroup.OTHER,
                        status=SentenceStatus.DISCHARGED,
                        sentence_type=SentenceType.OTHER,
                        is_aggregate=True,
                    ),
                ],
            ),
            release_day_calendar=None,
        )

        assert result.projected_dates is not None
        self.assertEqual(
            # 2025-01-01 + S1's unadjusted 400 day min term - 1
            date(2026, 2, 4),
            result.projected_dates.dates["base_parole_eligibility_date"].value,
        )

    def test_bped_comes_from_the_latest_aggregate_when_none_is_active(self) -> None:
        result = calculate_sentences(
            SentenceCalculationInput(
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=_NO_DISCIPLINE,
                state_code=StateCode.US_NV,
                law_regime_id=_SB_413,
                person=NevadaPerson(),
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S1",
                        offense_id=9999,
                        start_date=date(2025, 1, 1),
                        min_term=Term(days=400),
                        max_term=Term(days=1000),
                        offense_category=NevadaOffenseCategory.CATEGORY_C,
                        offense_group=NevadaOffenseGroup.OTHER,
                        status=SentenceStatus.DISCHARGED,
                        sentence_type=SentenceType.OTHER,
                        is_aggregate=True,
                    ),
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S2",
                        offense_id=9999,
                        start_date=date(2025, 1, 1),
                        min_term=Term(days=1000),
                        max_term=Term(days=2000),
                        offense_category=NevadaOffenseCategory.CATEGORY_C,
                        offense_group=NevadaOffenseGroup.OTHER,
                        status=SentenceStatus.DISCHARGED,
                        sentence_type=SentenceType.OTHER,
                        is_aggregate=True,
                    ),
                ],
            ),
            release_day_calendar=None,
        )

        assert result.projected_dates is not None
        self.assertEqual(
            # 2025-01-01 + S2's unadjusted 1000 day min term - 1
            date(2027, 9, 27),
            result.projected_dates.dates["base_parole_eligibility_date"].value,
        )

    def test_mandatory_parole_release_left_out_for_short_max_term(self) -> None:
        calculation_input = SentenceCalculationInput(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            sentences=[
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S1",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=400),
                    # A day short of the 3 years the mandatory parole release
                    # rule needs.
                    max_term=Term(days=1094),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                )
            ],
        )

        projected_dates = calculate_sentences(
            calculation_input, release_day_calendar=None
        ).projected_dates

        assert projected_dates is not None
        self.assertEqual(
            [
                "parole_eligibility_date",
                "projected_expiration_date",
            ],
            list(projected_dates.dates),
        )

    def test_mandatory_parole_release_counts_calendar_years(self) -> None:
        """From 2024-01-01, a max term of 2 years and 364 days is 1095 days
        because 2024 is a leap year. That's as many days as 3 years from
        2025-01-01, but it's still short of 3 years."""
        calculation_input = SentenceCalculationInput(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            sentences=[
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S1",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2024, 1, 1),
                    min_term=Term(days=400),
                    max_term=Term(years=2, days=364),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                )
            ],
        )

        projected_dates = calculate_sentences(
            calculation_input, release_day_calendar=None
        ).projected_dates

        assert projected_dates is not None
        self.assertEqual(
            [
                "parole_eligibility_date",
                "projected_expiration_date",
            ],
            list(projected_dates.dates),
        )

    def test_mandatory_parole_release_counts_years_from_retro_date(self) -> None:
        """100 days of jail credit puts the RETRO date at 2024-01-01, so the max
        term of 2 years and 364 days is 1095 days, as in
        test_mandatory_parole_release_counts_calendar_years. Counted from the
        2024-04-10 start date instead, 1095 days would be exactly 3 years."""
        calculation_input = SentenceCalculationInput(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            sentences=[
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S1",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2024, 4, 10),
                    min_term=Term(days=400),
                    max_term=Term(years=2, days=364),
                    initial_time_served=Term(days=100),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                )
            ],
        )

        projected_dates = calculate_sentences(
            calculation_input, release_day_calendar=None
        ).projected_dates

        assert projected_dates is not None
        self.assertEqual(
            [
                "parole_eligibility_date",
                "projected_expiration_date",
            ],
            list(projected_dates.dates),
        )

    def test_no_sentences(self) -> None:
        result = calculate_sentences(
            SentenceCalculationInput(
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=_NO_DISCIPLINE,
                state_code=StateCode.US_NV,
                law_regime_id=_SB_413,
                sentences=[],
                person=NevadaPerson(),
            ),
            release_day_calendar=None,
        )

        self.assertIsNone(result.most_severe_no_end_date_sentence_type)
        self.assertIsNone(result.longest_path)
        self.assertIsNone(result.projected_dates)
        self.assertEqual([], result.sentence_adjustments)

    def test_unknown_regime(self) -> None:
        with self.assertRaisesRegex(
            ValueError, r"^No law regime \[SB_999\] defined for state \[US_NV\]\."
        ):
            calculate_sentences(
                SentenceCalculationInput(
                    last_synced_date=_LAST_SYNCED_DATE,
                    discipline_records=_NO_DISCIPLINE,
                    state_code=StateCode.US_NV,
                    law_regime_id="SB_999",
                    sentences=[],
                    person=NevadaPerson(),
                ),
                release_day_calendar=None,
            )


class TestCalculateVacatedSentences(unittest.TestCase):
    """Tests for calculate_sentences with vacated sentences."""

    def test_vacated_sentence_is_left_out(self) -> None:
        """S2 would set both dates if it weren't vacated."""
        calculation_input = SentenceCalculationInput(
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            sentences=[
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S1",
                    offense_id=9999,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=400),
                    max_term=Term(days=1000),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                    is_vacated=False,
                    status=SentenceStatus.ACTIVE,
                ),
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S2",
                    offense_id=9999,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=1000),
                    max_term=Term(days=2000),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                    sentence_type=SentenceType.OTHER,
                    is_vacated=True,
                    status=SentenceStatus.DISCHARGED,
                ),
            ],
        )

        result = calculate_sentences(calculation_input, release_day_calendar=None)

        assert result.longest_path is not None
        self.assertEqual(["S1"], result.longest_path.path_sentence_ids)
        self.assertEqual(["S1"], list(result.longest_path.sentence_terms))
        assert result.projected_dates is not None
        self.assertEqual(
            {
                # 2025-01-01 + S1's adjusted 260 day min term - 1
                "parole_eligibility_date": date(2025, 9, 17),
                # 2025-01-01 + S1's adjusted 650 day max term - 1
                "projected_expiration_date": date(2026, 10, 12),
            },
            {
                name: tracked.value
                for name, tracked in result.projected_dates.dates.items()
            },
        )
        self.assertEqual(calculation_input, result.input)

    def test_vacated_sentence_with_an_empty_max_term_is_left_out(self) -> None:
        result = calculate_sentences(
            SentenceCalculationInput(
                state_code=StateCode.US_NV,
                law_regime_id=_SB_413,
                person=NevadaPerson(),
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=_NO_DISCIPLINE,
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S1",
                        offense_id=9999,
                        start_date=date(2025, 1, 1),
                        min_term=Term(),
                        max_term=Term(),
                        offense_category=NevadaOffenseCategory.CATEGORY_C,
                        offense_group=NevadaOffenseGroup.OTHER,
                        sentence_type=SentenceType.OTHER,
                        is_vacated=True,
                        status=SentenceStatus.DISCHARGED,
                    ),
                ],
            ),
            release_day_calendar=None,
        )

        self.assertIsNone(result.longest_path)
        self.assertIsNone(result.projected_dates)

    def test_sentence_consecutive_to_vacated_sentence_starts_on_its_own(
        self,
    ) -> None:
        """S2 is consecutive to S1, which was vacated, so S2 is calculated as a root
        sentence from its own start date."""
        result = calculate_sentences(
            SentenceCalculationInput(
                state_code=StateCode.US_NV,
                law_regime_id=_SB_413,
                person=NevadaPerson(),
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=_NO_DISCIPLINE,
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S1",
                        offense_id=9999,
                        start_date=date(2020, 1, 1),
                        min_term=Term(days=400),
                        max_term=Term(days=1000),
                        offense_category=NevadaOffenseCategory.CATEGORY_C,
                        offense_group=NevadaOffenseGroup.OTHER,
                        sentence_type=SentenceType.OTHER,
                        is_vacated=True,
                        status=SentenceStatus.DISCHARGED,
                    ),
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S2",
                        offense_id=9999,
                        start_date=date(2023, 1, 1),
                        parent_sentence_id="S1",
                        min_term=Term(days=400),
                        max_term=Term(days=1000),
                        offense_category=NevadaOffenseCategory.CATEGORY_C,
                        offense_group=NevadaOffenseGroup.OTHER,
                        sentence_type=SentenceType.OTHER,
                        is_vacated=False,
                        status=SentenceStatus.ACTIVE,
                    ),
                ],
            ),
            release_day_calendar=None,
        )

        assert result.longest_path is not None
        self.assertEqual(["S2"], result.longest_path.path_sentence_ids)
        self.assertEqual(
            date(2023, 1, 1),
            result.longest_path.sentence_terms["S2"].start_date.value,
        )

    def test_sentence_consecutive_to_vacated_sentence_without_start_date_raises(
        self,
    ) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Sentence \[S2\] is consecutive to sentence \[S1\], which was vacated, "
            r"and has no start date of its own on or before last_synced_date "
            r"\[2024-01-01\], so it can't be calculated\. A later start date is a "
            r"projection that assumes the vacated sentence ran\. Add the day the person "
            r"started serving the sentence\.$",
        ):
            calculate_sentences(
                SentenceCalculationInput(
                    state_code=StateCode.US_NV,
                    law_regime_id=_SB_413,
                    person=NevadaPerson(),
                    last_synced_date=_LAST_SYNCED_DATE,
                    discipline_records=_NO_DISCIPLINE,
                    sentences=[
                        NevadaSentence(  # pylint: disable=abstract-class-instantiated
                            sentence_id="S1",
                            offense_id=9999,
                            start_date=date(2020, 1, 1),
                            min_term=Term(days=400),
                            max_term=Term(days=1000),
                            offense_category=NevadaOffenseCategory.CATEGORY_C,
                            offense_group=NevadaOffenseGroup.OTHER,
                            sentence_type=SentenceType.OTHER,
                            is_vacated=True,
                            status=SentenceStatus.DISCHARGED,
                        ),
                        NevadaSentence(  # pylint: disable=abstract-class-instantiated
                            sentence_id="S2",
                            offense_id=9999,
                            parent_sentence_id="S1",
                            min_term=Term(days=400),
                            max_term=Term(days=1000),
                            offense_category=NevadaOffenseCategory.CATEGORY_C,
                            offense_group=NevadaOffenseGroup.OTHER,
                            sentence_type=SentenceType.OTHER,
                            is_vacated=False,
                            status=SentenceStatus.ACTIVE,
                        ),
                    ],
                ),
                release_day_calendar=None,
            )

    def test_sentence_consecutive_to_vacated_sentence_with_projected_start_raises(
        self,
    ) -> None:
        """S2's start date is after last_synced_date, so it's a projection that
        assumes vacated S1 ran."""
        with self.assertRaisesRegex(
            ValueError,
            r"^Sentence \[S2\] is consecutive to sentence \[S1\], which was vacated, "
            r"and has no start date of its own on or before last_synced_date "
            r"\[2024-01-01\]",
        ):
            calculate_sentences(
                SentenceCalculationInput(
                    state_code=StateCode.US_NV,
                    law_regime_id=_SB_413,
                    person=NevadaPerson(),
                    last_synced_date=_LAST_SYNCED_DATE,
                    discipline_records=_NO_DISCIPLINE,
                    sentences=[
                        NevadaSentence(  # pylint: disable=abstract-class-instantiated
                            sentence_id="S1",
                            offense_id=9999,
                            start_date=date(2020, 1, 1),
                            min_term=Term(days=400),
                            max_term=Term(days=1000),
                            offense_category=NevadaOffenseCategory.CATEGORY_C,
                            offense_group=NevadaOffenseGroup.OTHER,
                            sentence_type=SentenceType.OTHER,
                            is_vacated=True,
                            status=SentenceStatus.DISCHARGED,
                        ),
                        NevadaSentence(  # pylint: disable=abstract-class-instantiated
                            sentence_id="S2",
                            offense_id=9999,
                            start_date=_LAST_SYNCED_DATE + timedelta(days=1),
                            parent_sentence_id="S1",
                            min_term=Term(days=400),
                            max_term=Term(days=1000),
                            offense_category=NevadaOffenseCategory.CATEGORY_C,
                            offense_group=NevadaOffenseGroup.OTHER,
                            sentence_type=SentenceType.OTHER,
                            is_vacated=False,
                            status=SentenceStatus.PENDING,
                        ),
                    ],
                ),
                release_day_calendar=None,
            )

    def test_sentence_consecutive_to_vacated_sentence_drops_its_jail_credit(
        self,
    ) -> None:
        """S2's 100 days of jail credit are also posted as a CS_JC credit, so they
        come off its terms once, not twice, after S2 becomes a root sentence."""
        last_synced_date = date(2026, 1, 1)
        result = calculate_sentences(
            SentenceCalculationInput(
                state_code=StateCode.US_NV,
                law_regime_id=_SB_413,
                person=NevadaPerson(),
                last_synced_date=last_synced_date,
                discipline_records=_NO_DISCIPLINE,
                earned_credit_history=EarnedCreditHistory(
                    current_date=last_synced_date,
                    credits=[
                        EarnedCredit(
                            credit_id="C1",
                            credit_type=NevadaCreditType.CS_JC,
                            days=100,
                            granted_date=date(2025, 1, 1),
                            credit_type_description="Test credit",
                            note="",
                            posted_by="test_user_1",
                            date_range_start_date=None,
                            date_range_end_date=None,
                            specified_terms=frozenset(
                                {
                                    CreditTarget(
                                        sentence_id="S2", term=TermType.MIN_TERM
                                    ),
                                    CreditTarget(
                                        sentence_id="S2", term=TermType.MAX_TERM
                                    ),
                                }
                            ),
                        )
                    ],
                ),
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S1",
                        offense_id=9999,
                        start_date=date(2020, 1, 1),
                        min_term=Term(days=400),
                        max_term=Term(days=1000),
                        offense_category=NevadaOffenseCategory.CATEGORY_C,
                        offense_group=NevadaOffenseGroup.OTHER,
                        sentence_type=SentenceType.OTHER,
                        is_vacated=True,
                        status=SentenceStatus.DISCHARGED,
                    ),
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S2",
                        offense_id=9999,
                        start_date=date(2025, 1, 1),
                        parent_sentence_id="S1",
                        min_term=Term(days=400),
                        max_term=Term(days=1000),
                        initial_time_served=Term(days=100),
                        offense_category=NevadaOffenseCategory.CATEGORY_C,
                        offense_group=NevadaOffenseGroup.OTHER,
                        sentence_type=SentenceType.OTHER,
                        is_vacated=False,
                        status=SentenceStatus.ACTIVE,
                    ),
                ],
            ),
            release_day_calendar=None,
        )

        [adjustment] = result.sentence_adjustments
        # The 35% multiplier leaves 260 and 650 days, and the CS_JC credit's 100
        # days come off each.
        self.assertEqual(160, adjustment.adjusted_min_days.value)
        self.assertEqual(550, adjustment.adjusted_max_days.value)


def _nevada_sentence(
    sentence_id: str,
    *,
    law_regime_id: str | None,
    parent_sentence_id: str | None = None,
    is_aggregate: bool = False,
) -> NevadaSentence:
    return NevadaSentence(  # pylint: disable=abstract-class-instantiated
        sentence_id=sentence_id,
        offense_id=9999,
        start_date=None if parent_sentence_id else date(2025, 1, 1),
        parent_sentence_id=parent_sentence_id,
        law_regime_id=law_regime_id,
        is_aggregate=is_aggregate,
        min_term=Term(days=1000),
        max_term=Term(days=2000),
        offense_category=NevadaOffenseCategory.CATEGORY_C,
        offense_group=NevadaOffenseGroup.OTHER,
        sentence_type=SentenceType.OTHER,
        status=SentenceStatus.ACTIVE,
    )


class TestLawRegimePerSentence(unittest.TestCase):
    """Tests for calculate_sentences with sentences under different regimes."""

    def test_each_sentence_is_adjusted_under_its_own_regime(self) -> None:
        calculation_input = SentenceCalculationInput(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            sentences=[
                _nevada_sentence("S1", law_regime_id=None, is_aggregate=True),
                _nevada_sentence("S2", law_regime_id=_PRE_413, parent_sentence_id="S1"),
            ],
        )

        result = calculate_sentences(calculation_input, release_day_calendar=None)

        adjustments = {a.sentence_id: a for a in result.sentence_adjustments}
        # S1 names no regime, so SB 413's multiplier reduces it: int(2000 * 0.65).
        self.assertIsNotNone(adjustments["S1"].term_multiplier)
        self.assertIsNone(adjustments["S1"].credit_rate)
        self.assertEqual(1300, adjustments["S1"].adjusted_max_days.value)
        # S2 names pre-413, whose monthly credits reduce it instead.
        self.assertIsNone(adjustments["S2"].term_multiplier)
        self.assertIsNotNone(adjustments["S2"].credit_rate)
        self.assertNotEqual(1300, adjustments["S2"].adjusted_max_days.value)
        # The projected dates are the input regime's: SB 413 gives the aggregate
        # S1 a base PED, and pre-413 has none.
        assert result.projected_dates is not None
        self.assertIn("base_parole_eligibility_date", result.projected_dates.dates)

    def test_unknown_sentence_regime_raises(self) -> None:
        with self.assertRaisesRegex(
            ValueError, r"^No law regime \[SB_999\] defined for state \[US_NV\]\."
        ):
            calculate_sentences(
                SentenceCalculationInput(
                    last_synced_date=_LAST_SYNCED_DATE,
                    discipline_records=_NO_DISCIPLINE,
                    state_code=StateCode.US_NV,
                    law_regime_id=_SB_413,
                    person=NevadaPerson(),
                    sentences=[_nevada_sentence("S1", law_regime_id="SB_999")],
                ),
                release_day_calendar=None,
            )

    def test_credit_no_regime_covers_names_every_regime(self) -> None:
        fiscal_credit = EarnedCredit(
            credit_id="F1",
            credit_type=NevadaCreditType.FISCAL,
            days=10,
            granted_date=date(2025, 3, 31),
            credit_type_description="Test credit",
            note="",
            posted_by="test_user_1",
            date_range_start_date=date(2025, 3, 1),
            date_range_end_date=date(2025, 3, 31),
        )
        calculation_input = SentenceCalculationInput(
            last_synced_date=date(2026, 1, 1),
            discipline_records=_NO_DISCIPLINE,
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=NevadaPerson(),
            sentences=[
                _nevada_sentence("S1", law_regime_id=None),
                _nevada_sentence("S2", law_regime_id=_PRE_413, parent_sentence_id="S1"),
            ],
            earned_credit_history=EarnedCreditHistory(
                current_date=date(2026, 1, 1), credits=[fiscal_credit]
            ),
        )

        result = calculate_sentences(calculation_input, release_day_calendar=None)

        self.assertEqual(
            [
                UnappliedEarnedCredit(
                    credit_id="F1",
                    reason=(
                        "None of the law regimes ['PRE_413', 'SB_413'] has an "
                        "earned_credits rule for [FISCAL] credits."
                    ),
                )
            ],
            result.unapplied_earned_credits,
        )


class TestCalculateNoEndDateSentences(unittest.TestCase):
    """Tests for calculate_sentences with DEATH, LWO, and LIFE sentences."""

    def test_death_sentence_gets_no_dates(self) -> None:
        result = calculate_sentences(
            SentenceCalculationInput(
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=_NO_DISCIPLINE,
                state_code=StateCode.US_NV,
                law_regime_id=_SB_413,
                person=NevadaPerson(),
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S1",
                        offense_id=9999,
                        status=SentenceStatus.ACTIVE,
                        start_date=date(2025, 1, 1),
                        min_term=Term(),
                        max_term=Term(),
                        offense_category=NevadaOffenseCategory.CATEGORY_A,
                        offense_group=NevadaOffenseGroup.VIOLENCE,
                        sentence_type=SentenceType.DEATH,
                    )
                ],
            ),
            release_day_calendar=None,
        )

        self.assertEqual(
            SentenceType.DEATH, result.most_severe_no_end_date_sentence_type
        )
        assert result.longest_path is not None
        self.assertEqual(["S1"], result.longest_path.path_sentence_ids)
        self.assertIsNone(result.longest_path.max_ped)
        # A DEATH sentence has no min term, max term, or PED, so every SB 413
        # date needs a value it leaves undefined.
        assert result.projected_dates is not None
        self.assertEqual({}, result.projected_dates.dates)

    def test_lwo_outranks_life(self) -> None:
        result = calculate_sentences(
            SentenceCalculationInput(
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=_NO_DISCIPLINE,
                state_code=StateCode.US_NV,
                law_regime_id=_SB_413,
                person=NevadaPerson(),
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S1",
                        offense_id=9999,
                        status=SentenceStatus.ACTIVE,
                        start_date=date(2025, 1, 1),
                        min_term=Term(years=20),
                        max_term=Term(),
                        offense_category=NevadaOffenseCategory.CATEGORY_A,
                        offense_group=NevadaOffenseGroup.VIOLENCE,
                        sentence_type=SentenceType.LIFE,
                    ),
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S2",
                        offense_id=9999,
                        status=SentenceStatus.ACTIVE,
                        start_date=date(2025, 1, 1),
                        min_term=Term(),
                        max_term=Term(),
                        offense_category=NevadaOffenseCategory.CATEGORY_A,
                        offense_group=NevadaOffenseGroup.VIOLENCE,
                        sentence_type=SentenceType.LWO,
                    ),
                ],
            ),
            release_day_calendar=None,
        )

        self.assertEqual(SentenceType.LWO, result.most_severe_no_end_date_sentence_type)
        assert result.longest_path is not None
        # Neither sentence ends, so the more severe LWO sentence controls.
        self.assertEqual(["S2"], result.longest_path.path_sentence_ids)

    def test_life_sentence_gets_only_the_dates_without_an_end_date(self) -> None:
        result = calculate_sentences(
            SentenceCalculationInput(
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=_NO_DISCIPLINE,
                state_code=StateCode.US_NV,
                law_regime_id=_SB_413,
                person=NevadaPerson(),
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S1",
                        offense_id=9999,
                        status=SentenceStatus.ACTIVE,
                        start_date=date(2025, 1, 1),
                        min_term=Term(years=20),
                        max_term=Term(),
                        offense_category=NevadaOffenseCategory.CATEGORY_A,
                        offense_group=NevadaOffenseGroup.VIOLENCE,
                        sentence_type=SentenceType.LIFE,
                    )
                ],
            ),
            release_day_calendar=None,
        )

        self.assertEqual(
            SentenceType.LIFE, result.most_severe_no_end_date_sentence_type
        )
        assert result.longest_path is not None
        self.assertEqual(["S1"], result.longest_path.path_sentence_ids)
        # The PEXD needs the adjusted max term, and the MPR's condition needs the
        # max term's years, which a LIFE sentence leaves undefined. The PED needs
        # only the min term, and S1 isn't an aggregate, so it has no BPED.
        assert result.projected_dates is not None
        self.assertEqual(
            {
                "parole_eligibility_date": date(2044, 12, 31),
            },
            {
                name: tracked.value
                for name, tracked in result.projected_dates.dates.items()
            },
        )

    def test_life_sentence_without_min_term_gets_no_dates(self) -> None:
        """A LIFE sentence with an empty min term is life without parole in Nevada, so
        it has no PED, and no BPED."""
        result = calculate_sentences(
            SentenceCalculationInput(
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=_NO_DISCIPLINE,
                state_code=StateCode.US_NV,
                law_regime_id=_SB_413,
                person=NevadaPerson(),
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S1",
                        offense_id=9999,
                        start_date=date(2025, 1, 1),
                        min_term=Term(),
                        max_term=Term(),
                        offense_category=NevadaOffenseCategory.CATEGORY_A,
                        offense_group=NevadaOffenseGroup.VIOLENCE,
                        status=SentenceStatus.ACTIVE,
                        sentence_type=SentenceType.LIFE,
                    ),
                ],
            ),
            release_day_calendar=None,
        )

        assert result.projected_dates is not None
        self.assertEqual(
            {},
            {
                name: tracked.value
                for name, tracked in result.projected_dates.dates.items()
            },
        )

    def test_life_sentence_next_to_one_without_min_term_gets_no_bped(self) -> None:
        """S2 is life without parole, so the person never becomes eligible for
        parole, though S1 is an aggregate with a min term."""
        result = calculate_sentences(
            SentenceCalculationInput(
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=_NO_DISCIPLINE,
                state_code=StateCode.US_NV,
                law_regime_id=_SB_413,
                person=NevadaPerson(),
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S1",
                        offense_id=9999,
                        start_date=date(2025, 1, 1),
                        min_term=Term(years=20),
                        max_term=Term(),
                        offense_category=NevadaOffenseCategory.CATEGORY_A,
                        offense_group=NevadaOffenseGroup.VIOLENCE,
                        status=SentenceStatus.ACTIVE,
                        sentence_type=SentenceType.LIFE,
                        is_aggregate=True,
                    ),
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S2",
                        offense_id=9999,
                        start_date=date(2025, 1, 1),
                        min_term=Term(),
                        max_term=Term(),
                        offense_category=NevadaOffenseCategory.CATEGORY_A,
                        offense_group=NevadaOffenseGroup.VIOLENCE,
                        status=SentenceStatus.ACTIVE,
                        sentence_type=SentenceType.LIFE,
                    ),
                ],
            ),
            release_day_calendar=None,
        )

        assert result.projected_dates is not None
        self.assertEqual(
            {},
            {
                name: tracked.value
                for name, tracked in result.projected_dates.dates.items()
            },
        )

    def test_life_aggregate_with_consecutive_sentence_keeps_its_bped(self) -> None:
        """S2 never starts, so there's no PED, but every sentence has a min term, so
        the aggregate S1 keeps its BPED."""
        result = calculate_sentences(
            SentenceCalculationInput(
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=_NO_DISCIPLINE,
                state_code=StateCode.US_NV,
                law_regime_id=_SB_413,
                person=NevadaPerson(),
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S1",
                        offense_id=9999,
                        start_date=date(2025, 1, 1),
                        min_term=Term(years=20),
                        max_term=Term(),
                        offense_category=NevadaOffenseCategory.CATEGORY_A,
                        offense_group=NevadaOffenseGroup.VIOLENCE,
                        status=SentenceStatus.ACTIVE,
                        sentence_type=SentenceType.LIFE,
                        is_aggregate=True,
                    ),
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S2",
                        offense_id=9999,
                        parent_sentence_id="S1",
                        min_term=Term(years=2),
                        max_term=Term(years=5),
                        offense_category=NevadaOffenseCategory.CATEGORY_C,
                        offense_group=NevadaOffenseGroup.OTHER,
                        status=SentenceStatus.PENDING,
                        sentence_type=SentenceType.OTHER,
                    ),
                ],
            ),
            release_day_calendar=None,
        )

        assert result.projected_dates is not None
        self.assertEqual(
            {"base_parole_eligibility_date": date(2044, 12, 31)},
            {
                name: tracked.value
                for name, tracked in result.projected_dates.dates.items()
            },
        )

    def test_sentence_consecutive_to_life_sentence_has_no_adjustment(self) -> None:
        """S2 never starts, so the result reports only S1's adjustment."""
        result = calculate_sentences(
            SentenceCalculationInput(
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=_NO_DISCIPLINE,
                state_code=StateCode.US_NV,
                law_regime_id=_SB_413,
                person=NevadaPerson(),
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S1",
                        offense_id=9999,
                        status=SentenceStatus.ACTIVE,
                        start_date=date(2025, 1, 1),
                        min_term=Term(years=20),
                        max_term=Term(),
                        offense_category=NevadaOffenseCategory.CATEGORY_A,
                        offense_group=NevadaOffenseGroup.VIOLENCE,
                        sentence_type=SentenceType.LIFE,
                    ),
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="S2",
                        offense_id=9999,
                        status=SentenceStatus.ACTIVE,
                        parent_sentence_id="S1",
                        min_term=Term(years=2),
                        max_term=Term(years=5),
                        offense_category=NevadaOffenseCategory.CATEGORY_C,
                        offense_group=NevadaOffenseGroup.OTHER,
                        sentence_type=SentenceType.OTHER,
                    ),
                ],
            ),
            release_day_calendar=None,
        )

        assert result.longest_path is not None
        self.assertEqual(["S2"], result.longest_path.unstarted_sentence_ids)
        self.assertEqual(
            ["S1"],
            [adjustment.sentence_id for adjustment in result.sentence_adjustments],
        )

    def test_person_built_for_another_state_is_rejected(self) -> None:
        """Conditions read the person's fields by name, so only the state's own
        Person subclass may be passed, whatever fields it happens to carry."""
        calculation_input = SentenceCalculationInput(
            last_synced_date=_LAST_SYNCED_DATE,
            discipline_records=_NO_DISCIPLINE,
            state_code=StateCode.US_NV,
            law_regime_id=_SB_413,
            person=ArizonaPerson(is_temporary_release_eligible=True),
            sentences=[
                NevadaSentence(  # pylint: disable=abstract-class-instantiated
                    sentence_id="S1",
                    offense_id=9999,
                    status=SentenceStatus.ACTIVE,
                    start_date=date(2025, 1, 1),
                    min_term=Term(days=1000),
                    max_term=Term(days=2000),
                    offense_category=NevadaOffenseCategory.CATEGORY_C,
                    offense_group=NevadaOffenseGroup.OTHER,
                )
            ],
        )

        with self.assertRaisesRegex(
            ValueError,
            r"The person for \[US_NV\] must be a \[NevadaPerson\], found "
            r"\[ArizonaPerson\]",
        ):
            calculate_sentences(calculation_input, release_day_calendar=None)


def _earned_credit_input(
    history: EarnedCreditHistory | None,
) -> SentenceCalculationInput:
    return SentenceCalculationInput(
        last_synced_date=_LAST_SYNCED_DATE if history is None else history.current_date,
        discipline_records=_NO_DISCIPLINE,
        state_code=StateCode.US_NV,
        law_regime_id=_SB_413,
        person=NevadaPerson(),
        sentences=[
            NevadaSentence(  # pylint: disable=abstract-class-instantiated
                sentence_id="S1",
                offense_id=9999,
                status=SentenceStatus.ACTIVE,
                start_date=date(2025, 1, 1),
                min_term=Term(days=1000),
                max_term=Term(days=2000),
                offense_category=NevadaOffenseCategory.CATEGORY_C,
                offense_group=NevadaOffenseGroup.OTHER,
                sentence_type=SentenceType.OTHER,
            )
        ],
        earned_credit_history=history,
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


def _consecutive_sentence_jail_credit(credit_id: str, days: int) -> EarnedCredit:
    return EarnedCredit(
        credit_id=credit_id,
        credit_type=NevadaCreditType.CS_JC,
        days=days,
        granted_date=date(2025, 1, 1),
        credit_type_description="Test credit",
        note="",
        posted_by="test_user_1",
        date_range_start_date=None,
        date_range_end_date=None,
        specified_terms=frozenset(
            {
                CreditTarget(sentence_id="S1", term=TermType.MIN_TERM),
                CreditTarget(sentence_id="S1", term=TermType.MAX_TERM),
            }
        ),
    )


class TestCalculateSentencesWithEarnedCredits(unittest.TestCase):
    """Tests for calculate_sentences with an earned credit history."""

    def test_recorded_credits_move_the_projected_dates(self) -> None:
        history = EarnedCreditHistory(
            current_date=date(2026, 1, 1),
            credits=[_consecutive_sentence_jail_credit("C1", 100)],
        )

        result = calculate_sentences(
            _earned_credit_input(history), release_day_calendar=None
        )

        [adjustment] = result.sentence_adjustments
        # The 35% multiplier leaves 650 and 1300 days, and the credit's 100 days
        # come off each.
        self.assertEqual(550, adjustment.adjusted_min_days.value)
        self.assertEqual(1200, adjustment.adjusted_max_days.value)
        assert result.projected_dates is not None
        self.assertEqual(
            {
                # 2025-01-01 + 550 days - 1
                "parole_eligibility_date": date(2026, 7, 4),
                # 2025-01-01 + 1200 days - 1
                "projected_expiration_date": date(2028, 4, 14),
                "mandatory_parole_release_date": date(2027, 4, 14),
            },
            {
                name: tracked.value
                for name, tracked in result.projected_dates.dates.items()
            },
        )
        self.assertEqual([], result.unapplied_earned_credits)

    def test_calculation_without_a_history_applies_no_credits(self) -> None:
        result = calculate_sentences(
            _earned_credit_input(None), release_day_calendar=None
        )

        [adjustment] = result.sentence_adjustments
        self.assertIsNone(adjustment.earned_credits)
        self.assertEqual(1300, adjustment.adjusted_max_days.value)
        self.assertEqual([], result.unapplied_earned_credits)

    def test_credits_that_reduce_no_sentence_are_reported(self) -> None:
        history = EarnedCreditHistory(
            current_date=date(2026, 1, 1),
            credits=[
                _consecutive_sentence_jail_credit("C1", 100),
                # SB 413 has no earned_credits rule for stat credits.
                _stat_credit("C2", 20, date(2025, 3, 1), date(2025, 3, 31)),
                # Merit credits' rule checks only the terms a credit names, and
                # this one names none, so it reduces nothing even though the
                # sentence was active during its date range.
                EarnedCredit(
                    credit_id="M1",
                    credit_type=NevadaCreditType.MR_SV_EC,
                    days=60,
                    granted_date=date(2025, 3, 31),
                    credit_type_description="Test credit",
                    note="",
                    posted_by="test_user_1",
                    date_range_start_date=date(2025, 3, 1),
                    date_range_end_date=date(2025, 3, 31),
                ),
            ],
        )

        result = calculate_sentences(
            _earned_credit_input(history), release_day_calendar=None
        )

        self.assertEqual(
            [
                UnappliedEarnedCredit(
                    credit_id="C2",
                    reason=(
                        "Law regime [SB_413] has no earned_credits rule for [STAT] "
                        "credits."
                    ),
                ),
                UnappliedEarnedCredit(
                    credit_id="M1",
                    reason=(
                        "No sentence matched. Under a rule that applies to specified "
                        "terms, a MR_SV_EC credit reduces only the terms it names. "
                        "Under a rule that applies to active sentences, it reduces a "
                        "sentence only if its date range overlaps the time from the "
                        "sentence's RETRO date until it ends."
                    ),
                ),
            ],
            result.unapplied_earned_credits,
        )
        [adjustment] = result.sentence_adjustments
        self.assertEqual(1200, adjustment.adjusted_max_days.value)

    def test_merit_credit_reduces_the_term_it_names(self) -> None:
        history = EarnedCreditHistory(
            current_date=date(2026, 1, 1),
            credits=[
                EarnedCredit(
                    credit_id="M1",
                    credit_type=NevadaCreditType.MR_SV_EC,
                    days=60,
                    granted_date=date(2025, 3, 1),
                    credit_type_description="Test credit",
                    note="",
                    posted_by="test_user_1",
                    date_range_start_date=None,
                    date_range_end_date=None,
                    specified_terms=frozenset(
                        {CreditTarget(sentence_id="S1", term=TermType.MAX_TERM)}
                    ),
                )
            ],
        )

        result = calculate_sentences(
            _earned_credit_input(history), release_day_calendar=None
        )

        [adjustment] = result.sentence_adjustments
        self.assertEqual(650, adjustment.adjusted_min_days.value)
        self.assertEqual(1240, adjustment.adjusted_max_days.value)
        self.assertEqual([], result.unapplied_earned_credits)

    def test_credit_type_the_regime_has_no_rule_for_is_reported(self) -> None:
        regime_without_earned_credit_rules = LawRegime(
            name="NO_EARNED_CREDIT_RULES",
            description="Regime that has no earned_credits rules",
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
        history = EarnedCreditHistory(
            current_date=date(2026, 1, 1),
            credits=[_stat_credit("C1", 100, date(2025, 3, 1), date(2025, 3, 31))],
        )

        with mock.patch.object(
            calculator,
            "load_law_regime",
            return_value=regime_without_earned_credit_rules,
        ):
            result = calculate_sentences(
                _earned_credit_input(history), release_day_calendar=None
            )

        self.assertEqual(
            [
                UnappliedEarnedCredit(
                    credit_id="C1",
                    reason=(
                        "Law regime [NO_EARNED_CREDIT_RULES] has no earned_credits "
                        "rule for [STAT] credits."
                    ),
                )
            ],
            result.unapplied_earned_credits,
        )

    def test_credit_naming_an_unknown_sentence_raises(self) -> None:
        history = EarnedCreditHistory(
            current_date=date(2026, 1, 1),
            credits=[
                EarnedCredit(
                    credit_id="M1",
                    credit_type=NevadaCreditType.MR_SV_EC,
                    days=60,
                    granted_date=date(2025, 3, 1),
                    credit_type_description="Test credit",
                    note="",
                    posted_by="test_user_1",
                    date_range_start_date=None,
                    date_range_end_date=None,
                    specified_terms=frozenset(
                        {CreditTarget(sentence_id="S9", term=TermType.MAX_TERM)}
                    ),
                )
            ],
        )

        with self.assertRaisesRegex(
            ValueError,
            r"^Earned credit \[M1\] is specified to reduce terms of sentences "
            r"\['S9'\], which are not among the calculation's sentences \['S1'\]\.",
        ):
            _earned_credit_input(history)


class TestDisciplineRecordsReachTheDates(unittest.TestCase):
    """The records on the input reach the regime's projected dates: a sentence's
    credit ledger comes off its term, so a stop that cost credits moves the
    earned release credit date later."""

    def _result(self, stops: list[EarningStop]) -> SentenceCalculationResult:
        return calculate_sentences(
            SentenceCalculationInput(
                state_code=StateCode.US_AZ,
                law_regime_id="TIS_C",
                person=ArizonaPerson(is_temporary_release_eligible=False),
                last_synced_date=date(2026, 1, 1),
                discipline_records=DisciplineRecords(
                    earning_stops=stops, forfeitures=[]
                ),
                sentences=[
                    arizona_sentence(
                        sentence_id="S1",
                        date_sentenced=date(2025, 1, 1),
                        jail_credit_days=0,
                        term=Term(years=5),
                        is_community_supervision_imposed=True,
                    )
                ],
            ),
            release_day_calendar=None,
        )

    def test_a_last_synced_date_past_the_release_day_holds_a_chain_s_dates(
        self,
    ) -> None:
        """A two year sentence with a three year sentence consecutive to it.
        Counting through a date years past the first sentence's release must
        give the same dates as counting from the start."""

        def result(last_synced_date: date) -> SentenceCalculationResult:
            first = arizona_sentence(
                sentence_id="S1",
                date_sentenced=date(2020, 1, 6),
                jail_credit_days=0,
                term=Term(years=2),
                is_community_supervision_imposed=True,
            )
            second = attr.evolve(
                arizona_sentence(
                    sentence_id="S2",
                    date_sentenced=date(2020, 1, 6),
                    jail_credit_days=0,
                    term=Term(years=3),
                    is_community_supervision_imposed=True,
                ),
                parent_sentence_id="S1",
                start_date=None,
            )
            return calculate_sentences(
                SentenceCalculationInput(
                    state_code=StateCode.US_AZ,
                    law_regime_id="TIS_C",
                    person=ArizonaPerson(is_temporary_release_eligible=False),
                    last_synced_date=last_synced_date,
                    discipline_records=DisciplineRecords(
                        earning_stops=[], forfeitures=[]
                    ),
                    sentences=[first, second],
                ),
                release_day_calendar=None,
            )

        from_the_start = result(date(2020, 1, 6))
        assert from_the_start.projected_dates is not None
        for last_synced_date in (date(2023, 1, 1), date(2026, 12, 1)):
            with self.subTest(last_synced_date=last_synced_date):
                later = result(last_synced_date)
                assert later.projected_dates is not None
                self.assertEqual(
                    {
                        k: v.value
                        for k, v in from_the_start.projected_dates.dates.items()
                    },
                    {k: v.value for k, v in later.projected_dates.dates.items()},
                )

    def test_a_stop_moves_the_earned_release_credit_date_later(self) -> None:
        """A year in, 365 earning days hold 61 credits, the half rounded up. A
        30 day stop leaves 335 earning days and 56 credits, five fewer. Over
        the whole sentence the stop costs four days, not five: without it
        1,565 earning days earn 260.83 credits, 261 rounded, and with it 1,539
        earning days earn 256.5, 257 rounded, so the half rounded up gives one
        of the five days back."""
        without_stop = self._result(stops=[])
        with_stop = self._result(
            stops=[
                EarningStop(
                    sentence_id="S1",
                    kind=ArizonaEarningStopKind.PAROLE_CLASS_III,
                    start_date=date(2025, 6, 1),
                    days=30,
                    is_concurrent=False,
                    source_id="DHC-1",
                )
            ]
        )

        [without_adjustment] = without_stop.sentence_adjustments
        [with_adjustment] = with_stop.sentence_adjustments
        self.assertEqual(
            4,
            with_adjustment.adjusted_max_days.value
            - without_adjustment.adjusted_max_days.value,
        )
        assert without_stop.projected_dates is not None
        assert with_stop.projected_dates is not None
        date_name = "earned_release_credit_date_without_temporary_release"
        self.assertEqual(
            timedelta(days=4),
            with_stop.projected_dates.dates[date_name].value
            - without_stop.projected_dates.dates[date_name].value,
        )


class TestNewCodeReleaseNames(unittest.TestCase):
    """The early New Code regime releases a person 180 days before the earned
    sentence expiration date under one of two names, by the offense date."""

    def _dates(self, offense_date: date) -> dict[str, date]:
        result = calculate_sentences(
            SentenceCalculationInput(
                state_code=StateCode.US_AZ,
                law_regime_id="NEW_CODE_A_B",
                person=ArizonaPerson(is_temporary_release_eligible=False),
                last_synced_date=date(1990, 1, 1),
                discipline_records=_NO_DISCIPLINE,
                sentences=[
                    arizona_sentence(
                        sentence_id="S1",
                        date_sentenced=date(1990, 1, 1),
                        offense_date=offense_date,
                        jail_credit_days=0,
                        term=Term(years=10),
                        is_community_supervision_imposed=False,
                    )
                ],
            ),
            release_day_calendar=None,
        )
        assert result.projected_dates is not None
        return {name: d.value for name, d in result.projected_dates.dates.items()}

    def test_an_offense_through_1985_08_07_gets_mandatory_release(self) -> None:
        dates = self._dates(date(1985, 8, 7))

        self.assertIn("mandatory_release_date", dates)
        self.assertNotIn("provisional_release_date", dates)
        self.assertEqual(
            dates["mandatory_release_date"] + timedelta(days=180),
            dates["earned_sentence_expiration_date"],
        )

    def test_an_offense_from_1985_08_08_gets_provisional_release(self) -> None:
        dates = self._dates(date(1985, 8, 8))

        self.assertIn("provisional_release_date", dates)
        self.assertNotIn("mandatory_release_date", dates)
        self.assertEqual(
            dates["provisional_release_date"] + timedelta(days=180),
            dates["earned_sentence_expiration_date"],
        )

    def test_both_names_land_on_the_same_day(self) -> None:
        self.assertEqual(
            self._dates(date(1985, 8, 7))["mandatory_release_date"],
            self._dates(date(1985, 8, 8))["provisional_release_date"],
        )

    def test_a_chain_across_the_boundary_gets_both_names(self) -> None:
        """A sentence condition holds when any sentence on the path meets it,
        so a chain whose offense dates straddle 1985-08-08 gets both names on
        the same day, and the ESED follows the mandatory release rule, which
        is listed first. This pins today's behavior until a condition can name
        the release by the final sentence in the chain."""
        root = arizona_sentence(
            sentence_id="S1",
            date_sentenced=date(1990, 1, 1),
            offense_date=date(1985, 7, 1),
            jail_credit_days=0,
            term=Term(years=2),
            is_community_supervision_imposed=False,
        )
        consecutive = attr.evolve(
            arizona_sentence(
                sentence_id="S2",
                date_sentenced=date(1990, 1, 1),
                offense_date=date(1986, 1, 1),
                jail_credit_days=0,
                term=Term(years=2),
                is_community_supervision_imposed=False,
            ),
            parent_sentence_id="S1",
            start_date=None,
        )
        result = calculate_sentences(
            SentenceCalculationInput(
                state_code=StateCode.US_AZ,
                law_regime_id="NEW_CODE_A_B",
                person=ArizonaPerson(is_temporary_release_eligible=False),
                last_synced_date=date(1990, 1, 1),
                discipline_records=_NO_DISCIPLINE,
                sentences=[root, consecutive],
            ),
            release_day_calendar=None,
        )
        assert result.projected_dates is not None
        dates = {name: d.value for name, d in result.projected_dates.dates.items()}

        self.assertEqual(
            dates["mandatory_release_date"], dates["provisional_release_date"]
        )
        self.assertEqual(
            dates["mandatory_release_date"] + timedelta(days=180),
            dates["earned_sentence_expiration_date"],
        )
        self.assertEqual(
            "earned_sentence_expiration_date_after_mandatory_release",
            result.projected_dates.dates["earned_sentence_expiration_date"].rule_name,
        )


class TestReleaseDays(unittest.TestCase):
    """The dates a regime moves off weekends and holidays come back as release
    days beside the dates the formulas computed, when the caller passes the
    state's holiday calendar."""

    def _result(
        self,
        *,
        jail_credit_days: int,
        with_calendar: bool,
        is_temporary_release_eligible: bool = True,
        term_years: int = 4,
    ) -> SentenceCalculationResult:
        return calculate_sentences(
            SentenceCalculationInput(
                state_code=StateCode.US_AZ,
                law_regime_id="TIS_C",
                person=ArizonaPerson(
                    is_temporary_release_eligible=is_temporary_release_eligible
                ),
                last_synced_date=date(2025, 1, 6),
                discipline_records=_NO_DISCIPLINE,
                sentences=[
                    arizona_sentence(
                        sentence_id="S1",
                        date_sentenced=date(2025, 1, 6),
                        jail_credit_days=jail_credit_days,
                        term=Term(years=term_years),
                        is_community_supervision_imposed=True,
                    )
                ],
            ),
            release_day_calendar=(
                load_state_holiday_calendar(StateCode.US_AZ) if with_calendar else None
            ),
        )

    def test_sunday_releases_move_forward_for_a_person_on_temporary_release(
        self,
    ) -> None:
        """With no jail credit the temporary release date lands on a Sunday.
        The release and the community supervision begin date move forward to
        Monday. The ERCD computed without temporary release falls on a Sunday
        too, but this person leaves on the temporary release date, so neither
        it nor the ERCD after temporary release is a release day."""
        result = self._result(jail_credit_days=0, with_calendar=True)

        assert result.projected_dates is not None
        dates = result.projected_dates.dates
        release_dates = result.projected_dates.release_dates
        self.assertEqual(date(2028, 3, 26), dates["temporary_release_date"].value)
        self.assertEqual(
            date(2028, 6, 11),
            dates["earned_release_credit_date_without_temporary_release"].value,
        )
        self.assertEqual(
            {"temporary_release_date", "community_supervision_begin_date"},
            set(release_dates),
        )
        self.assertEqual(
            date(2028, 3, 27), release_dates["temporary_release_date"].value
        )
        self.assertEqual(
            date(2028, 3, 27), release_dates["community_supervision_begin_date"].value
        )
        self.assertIn(
            "2028-03-26 (Sunday)",
            assert_type(release_dates["temporary_release_date"].formula, str),
        )
        self.assertEqual({}, result.projected_dates.release_dates_not_set)

    def test_sunday_credit_date_moves_back_for_a_person_who_serves_in_prison(
        self,
    ) -> None:
        """Without temporary release the ERCD is the release from prison, so it
        moves back to Friday."""
        result = self._result(
            jail_credit_days=0, with_calendar=True, is_temporary_release_eligible=False
        )

        assert result.projected_dates is not None
        dates = result.projected_dates.dates
        release_dates = result.projected_dates.release_dates
        self.assertNotIn("temporary_release_date", dates)
        self.assertEqual(date(2028, 6, 11), dates["earned_release_credit_date"].value)
        self.assertEqual({"earned_release_credit_date"}, set(release_dates))
        self.assertEqual(
            date(2028, 6, 9), release_dates["earned_release_credit_date"].value
        )

    def test_a_release_already_on_a_workday_keeps_its_date(self) -> None:
        """Two days of jail credit put every release on a Friday."""
        result = self._result(jail_credit_days=2, with_calendar=True)

        assert result.projected_dates is not None
        for date_name, release_date in result.projected_dates.release_dates.items():
            self.assertEqual(
                result.projected_dates.dates[date_name].value, release_date.value
            )

    def test_a_release_outside_the_calendar_years_sets_no_release_day(self) -> None:
        """A ten year term releases in 2033, past the calendar's last year. The
        dates still come back; only the release days are left unset, each with
        the reason, so one far-off date does not take down the calculation."""
        result = self._result(jail_credit_days=1, with_calendar=True, term_years=10)

        assert result.projected_dates is not None
        self.assertIn("temporary_release_date", result.projected_dates.dates)
        self.assertEqual({}, result.projected_dates.release_dates)
        self.assertEqual(
            {"temporary_release_date", "community_supervision_begin_date"},
            set(result.projected_dates.release_dates_not_set),
        )
        self.assertIn(
            "covers [2024] through [2030]",
            result.projected_dates.release_dates_not_set["temporary_release_date"],
        )

    def test_without_a_calendar_no_release_day_is_set(self) -> None:
        result = self._result(jail_credit_days=1, with_calendar=False)

        assert result.projected_dates is not None
        self.assertEqual({}, result.projected_dates.release_dates)
        self.assertEqual({}, result.projected_dates.release_dates_not_set)


class TestProjectedDurations(unittest.TestCase):
    """A regime's projected durations come back beside the dates, and a date
    formula can add one to a date."""

    def _result(
        self, *, is_community_supervision_imposed: bool
    ) -> SentenceCalculationResult:
        return calculate_sentences(
            SentenceCalculationInput(
                state_code=StateCode.US_AZ,
                law_regime_id="TIS_C",
                person=ArizonaPerson(is_temporary_release_eligible=True),
                last_synced_date=date(2025, 1, 6),
                discipline_records=_NO_DISCIPLINE,
                sentences=[
                    arizona_sentence(
                        sentence_id="S1",
                        date_sentenced=date(2025, 1, 6),
                        jail_credit_days=0,
                        term=Term(years=3),
                        is_community_supervision_imposed=is_community_supervision_imposed,
                    )
                ],
            ),
            release_day_calendar=None,
        )

    def test_community_supervision_ends_a_term_after_the_credit_date(self) -> None:
        """A three year term is 36 months, one seventh of which is five whole
        months under TIS C."""
        result = self._result(is_community_supervision_imposed=True)

        assert result.projected_dates is not None
        term = result.projected_dates.durations["community_supervision_term"]
        dates = result.projected_dates.dates
        self.assertEqual(Term(months=5), term.value)
        self.assertIn("36m ÷ 7 = 5m", assert_type(term.formula, str))
        self.assertEqual(
            dates["earned_release_credit_date"].value + relativedelta(months=5),
            dates["community_supervision_end_date"].value,
        )

    def test_waived_community_supervision_has_a_term_but_no_end_date(self) -> None:
        result = self._result(is_community_supervision_imposed=False)

        assert result.projected_dates is not None
        self.assertIn("community_supervision_term", result.projected_dates.durations)
        self.assertNotIn("community_supervision_end_date", result.projected_dates.dates)


class TestMaxDaysByTable(unittest.TestCase):
    """A regime with a months_to_days table gives its projected dates the max
    term counted by that table."""

    def _result(
        self,
        *,
        regime: LawRegime,
        term: Term = Term(years=1),
        sentence_type: SentenceType | None = None,
    ) -> SentenceCalculationResult:
        with mock.patch.object(calculator, "load_law_regime", return_value=regime):
            return calculate_sentences(
                SentenceCalculationInput(
                    state_code=StateCode.US_AZ,
                    law_regime_id=regime.name,
                    person=ArizonaPerson(is_temporary_release_eligible=True),
                    last_synced_date=date(2024, 1, 1),
                    discipline_records=_NO_DISCIPLINE,
                    sentences=[
                        arizona_sentence(
                            sentence_id="S1",
                            date_sentenced=date(2024, 1, 1),
                            jail_credit_days=0,
                            term=term,
                            sentence_type=sentence_type,
                            is_community_supervision_imposed=True,
                        )
                    ],
                ),
                release_day_calendar=None,
            )

    def _regime_with_chart_expiration_date(self) -> LawRegime:
        tis_c = load_law_regime(state_code=StateCode.US_AZ, regime_name="TIS_C")
        return attr.evolve(
            tis_c,
            projected_dates={
                **tis_c.projected_dates,
                "chart_expiration_date": [
                    DateFormulaRule(
                        name="chart_expiration_date",
                        description="The max term as the chart counts it",
                        when=None,
                        formula="sentence_begin_date + unadjusted_max_days_by_table",
                        floor=None,
                        release_day_shift=ReleaseDayShiftDirection.NONE,
                        statute=None,
                    )
                ],
            },
        )

    def test_table_counts_a_year_as_365_days(self) -> None:
        """The chart counts a year as 365 days, where the calendar from
        2024-01-01, a leap year, counts 366."""
        regime = self._regime_with_chart_expiration_date()

        dates = assert_type(
            self._result(regime=regime).projected_dates, TrackedProjectedDates
        ).dates

        self.assertEqual(date(2025, 1, 1), dates["sentence_expiration_date"].value)
        self.assertEqual(date(2024, 12, 31), dates["chart_expiration_date"].value)
        self.assertEqual(
            "unadjusted_max_term by the months_to_days table",
            dates["chart_expiration_date"].to_derivation_tree()["derived_from"][1][
                "formula"
            ],
        )

    def test_life_sentence_leaves_the_table_count_undefined(self) -> None:
        """A LIFE sentence has no max term, so the chart count is undefined, as
        the max days are, and a date that reads it is left out rather than
        counted from an empty term."""
        regime = self._regime_with_chart_expiration_date()

        dates = assert_type(
            self._result(
                regime=regime, term=Term(), sentence_type=SentenceType.LIFE
            ).projected_dates,
            TrackedProjectedDates,
        ).dates

        self.assertNotIn("chart_expiration_date", dates)
        self.assertNotIn("sentence_expiration_date", dates)


if __name__ == "__main__":
    unittest.main()
