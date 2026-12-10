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
"""Tests for the input models in recidiviz/sentence_calculator/models/inputs.py."""

import unittest
from datetime import date

from recidiviz.common.constants.states import StateCode
from recidiviz.sentence_calculator.models.inputs import (
    CreditForfeiture,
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
    parse_credit_type,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_az import (
    ArizonaEarningStopKind,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaCreditType,
    NevadaOffenseCategory,
    NevadaOffenseGroup,
    NevadaPerson,
    NevadaSentence,
)


def _credit(
    credit_id: str = "C1",
    *,
    days: int = 20,
    granted_date: date = date(2024, 2, 1),
    posted_by: str = "test_user_1",
    date_range_start_date: date | None = date(2024, 1, 1),
    date_range_end_date: date | None = date(2024, 1, 31),
) -> EarnedCredit:
    return EarnedCredit(
        credit_id=credit_id,
        credit_type=NevadaCreditType.STAT,
        days=days,
        granted_date=granted_date,
        credit_type_description="Statutory Good Time",
        note="",
        posted_by=posted_by,
        date_range_start_date=date_range_start_date,
        date_range_end_date=date_range_end_date,
    )


class TestEarnedCredit(unittest.TestCase):
    """Tests for EarnedCredit."""

    def test_specified_terms_default_to_empty(self) -> None:
        self.assertEqual(frozenset(), _credit().specified_terms)

    def test_credit_can_name_the_terms_it_reduces(self) -> None:
        targets = frozenset(
            {
                CreditTarget(sentence_id="S1", term=TermType.MIN_TERM),
                CreditTarget(sentence_id="S1", term=TermType.MAX_TERM),
            }
        )
        credit = EarnedCredit(
            credit_id="C3",
            credit_type=NevadaCreditType.MR_SV_EC,
            days=60,
            granted_date=date(2024, 3, 15),
            credit_type_description="Meritorious Credit",
            note="For maintaining a 4.0 GPA when earning AA",
            posted_by="test_user_2",
            date_range_start_date=None,
            date_range_end_date=None,
            specified_terms=targets,
        )
        self.assertEqual(targets, credit.specified_terms)
        self.assertIsNone(credit.date_range_start_date)
        self.assertIsNone(credit.date_range_end_date)

    def test_negative_days_are_allowed(self) -> None:
        self.assertEqual(-10, _credit(days=-10).days)

    def test_zero_days_are_allowed(self) -> None:
        self.assertEqual(0, _credit(days=0).days)

    def test_empty_credit_id_raises(self) -> None:
        with self.assertRaises(ValueError):
            _credit("")

    def test_credit_type_must_be_a_credit_type(self) -> None:
        with self.assertRaises(TypeError):
            EarnedCredit(
                credit_id="C1",
                credit_type="STAT",  # type: ignore[arg-type]
                days=20,
                granted_date=date(2024, 2, 1),
                credit_type_description="Statutory Good Time",
                note="",
                posted_by="test_user_1",
                date_range_start_date=date(2024, 1, 1),
                date_range_end_date=date(2024, 1, 31),
            )

    def test_empty_posted_by_raises(self) -> None:
        with self.assertRaises(ValueError):
            _credit(posted_by="")

    def test_single_day_date_range_is_allowed(self) -> None:
        credit = _credit(
            date_range_start_date=date(2024, 1, 15),
            date_range_end_date=date(2024, 1, 15),
        )
        self.assertEqual(date(2024, 1, 15), credit.date_range_end_date)

    def test_date_range_end_before_start_raises(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Earned credit \[C1\] has a date range that ends on \[2024-01-01\], "
            r"before it starts on \[2024-01-31\]\.$",
        ):
            _credit(
                date_range_start_date=date(2024, 1, 31),
                date_range_end_date=date(2024, 1, 1),
            )

    def test_credit_target_requires_a_term_type(self) -> None:
        with self.assertRaises(ValueError):
            CreditTarget(sentence_id="S1", term="min_term")  # type: ignore[arg-type]


class TestEarnedCreditHistory(unittest.TestCase):
    """Tests for EarnedCreditHistory."""

    def test_credits_granted_through_the_current_date_are_accepted(self) -> None:
        history = EarnedCreditHistory(
            current_date=date(2024, 3, 1),
            credits=[
                _credit("C1", granted_date=date(2024, 2, 1)),
                _credit("C2", granted_date=date(2024, 3, 1)),
            ],
        )
        self.assertEqual(["C1", "C2"], [c.credit_id for c in history.credits])

    def test_history_with_no_credits_is_allowed(self) -> None:
        history = EarnedCreditHistory(current_date=date(2024, 3, 1), credits=[])
        self.assertEqual([], list(history.credits))

    def test_duplicate_credit_ids_raise(self) -> None:
        with self.assertRaisesRegex(
            ValueError, r"must be unique, but \['C1'\] appear more than once"
        ):
            EarnedCreditHistory(
                current_date=date(2024, 3, 1), credits=[_credit("C1"), _credit("C1")]
            )

    def test_credit_granted_after_the_current_date_is_accepted(self) -> None:
        history = EarnedCreditHistory(
            current_date=date(2024, 3, 1),
            credits=[
                _credit("C1", granted_date=date(2024, 3, 1)),
                _credit("C2", granted_date=date(2024, 3, 2)),
            ],
        )
        self.assertEqual(["C1", "C2"], [c.credit_id for c in history.credits])


class TestDisciplineRecords(unittest.TestCase):
    """Tests for DisciplineRecords."""

    def test_records_with_nothing_recorded_are_allowed(self) -> None:
        records = DisciplineRecords(earning_stops=[], forfeitures=[])
        self.assertEqual([], records.earning_stops_for("S1"))
        self.assertEqual([], records.forfeitures_for("S1"))

    def test_stops_and_forfeitures_are_taken_per_sentence(self) -> None:
        s1_stop = EarningStop(
            sentence_id="S1",
            kind=ArizonaEarningStopKind.PAROLE_CLASS_III,
            start_date=date(2024, 2, 1),
            days=30,
            is_concurrent=False,
            source_id="DHC-1",
        )
        s2_stop = EarningStop(
            sentence_id="S2",
            kind=ArizonaEarningStopKind.PAROLE_CLASS_III,
            start_date=date(2024, 5, 1),
            days=30,
            is_concurrent=False,
            source_id="DHC-2",
        )
        s1_forfeiture = CreditForfeiture(
            sentence_id="S1",
            date=date(2024, 4, 1),
            days=10,
            is_mandatory=False,
            source_id="FF-1",
        )
        records = DisciplineRecords(
            earning_stops=[s2_stop, s1_stop], forfeitures=[s1_forfeiture]
        )

        self.assertEqual([s1_stop], records.earning_stops_for("S1"))
        self.assertEqual([s2_stop], records.earning_stops_for("S2"))
        self.assertEqual([s1_forfeiture], records.forfeitures_for("S1"))
        self.assertEqual([], records.forfeitures_for("S2"))


def _sentence(sentence_id: str, law_regime_id: str | None) -> NevadaSentence:
    return NevadaSentence(  # pylint: disable=abstract-class-instantiated
        sentence_id=sentence_id,
        offense_id=9999,
        start_date=date(2025, 1, 1),
        law_regime_id=law_regime_id,
        min_term=Term(days=100),
        max_term=Term(days=200),
        offense_category=NevadaOffenseCategory.CATEGORY_C,
        offense_group=NevadaOffenseGroup.OTHER,
        sentence_type=SentenceType.OTHER,
        status=SentenceStatus.ACTIVE,
    )


class TestSentenceCalculationInput(unittest.TestCase):
    """Tests for SentenceCalculationInput's regime lookups."""

    def _input(self, *sentences: NevadaSentence) -> SentenceCalculationInput:
        return SentenceCalculationInput(
            state_code=StateCode.US_NV,
            law_regime_id="SB_413",
            person=NevadaPerson(),
            last_synced_date=date(2025, 1, 1),
            discipline_records=DisciplineRecords(earning_stops=[], forfeitures=[]),
            sentences=list(sentences),
        )

    def test_regime_ids_are_the_inputs_and_each_sentences_sorted_once(self) -> None:
        calculation_input = self._input(
            _sentence("S1", None),
            _sentence("S2", "PRE_413"),
            _sentence("S3", "PRE_413"),
            _sentence("S4", "SB_413"),
        )
        self.assertEqual(["PRE_413", "SB_413"], calculation_input.law_regime_ids)

    def test_regime_ids_with_no_sentences_is_the_inputs(self) -> None:
        self.assertEqual(["SB_413"], self._input().law_regime_ids)

    def test_sentence_without_a_regime_takes_the_inputs(self) -> None:
        sentence = _sentence("S1", None)
        self.assertEqual("SB_413", self._input(sentence).law_regime_id_for(sentence))

    def test_sentence_with_a_regime_keeps_it(self) -> None:
        sentence = _sentence("S1", "PRE_413")
        self.assertEqual("PRE_413", self._input(sentence).law_regime_id_for(sentence))


class TestParseCreditType(unittest.TestCase):
    """Tests for parse_credit_type."""

    def test_returns_the_named_member(self) -> None:
        self.assertIs(
            NevadaCreditType.MR_SV_EC,
            parse_credit_type(
                credit_type_class=NevadaCreditType, credit_type_code="MR_SV_EC"
            ),
        )

    def test_unknown_name_lists_the_valid_names(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"Unknown credit type \[stat\] for NevadaCreditType. Expected one of "
            r"\['WORK', 'STAT', 'FISCAL', 'FLAT', 'CS_JC', 'WORK_ADJUST', "
            r"'FLAT_ADJUST', 'MR_SV_EC'\]",
        ):
            parse_credit_type(
                credit_type_class=NevadaCreditType, credit_type_code="stat"
            )
