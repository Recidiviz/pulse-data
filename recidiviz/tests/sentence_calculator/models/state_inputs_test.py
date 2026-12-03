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
"""Tests for the state registry in
recidiviz/sentence_calculator/models/state_inputs/__init__.py."""

import unittest
from datetime import date

from recidiviz.common.constants.states import StateCode
from recidiviz.sentence_calculator.models.inputs import (
    CreditTarget,
    EarnedCredit,
    SentenceStatus,
    Term,
    TermType,
)
from recidiviz.sentence_calculator.models.state_inputs import (
    create_earned_credit,
    create_sentence,
    credit_type_class,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_az import (
    ArizonaCreditType,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaCreditType,
    NevadaOffenseCategory,
    NevadaOffenseGroup,
    NevadaSentence,
)
from recidiviz.utils.types import assert_type


class TestCreditTypeClass(unittest.TestCase):
    """Tests for credit_type_class."""

    def test_each_state_has_its_own_credit_types(self) -> None:
        self.assertIs(NevadaCreditType, credit_type_class(StateCode.US_NV))
        self.assertIs(ArizonaCreditType, credit_type_class(StateCode.US_AZ))

    def test_unregistered_state_raises(self) -> None:
        with self.assertRaisesRegex(ValueError, r"Unsupported state code"):
            credit_type_class(StateCode.US_XX)


class TestCreateSentence(unittest.TestCase):
    """Tests for create_sentence."""

    def test_builds_the_states_sentence_with_its_actual_end(self) -> None:
        self.assertEqual(
            NevadaSentence(  # pylint: disable=abstract-class-instantiated
                sentence_id="S1",
                min_term=Term(years=1),
                max_term=Term(years=3),
                start_date=date(2020, 1, 1),
                actual_end_date_exclusive=date(2022, 6, 1),
                offense_category=NevadaOffenseCategory.CATEGORY_B,
                offense_group=NevadaOffenseGroup.PROPERTY,
                offense_id=1234,
                status=SentenceStatus.DISCHARGED,
            ),
            create_sentence(
                state_code=StateCode.US_NV,
                sentence_id="S1",
                min_term=Term(years=1),
                max_term=Term(years=3),
                raw_offense_category="B",
                raw_offense_group="PROPERTY",
                offense_id=1234,
                status=SentenceStatus.DISCHARGED,
                start_date=date(2020, 1, 1),
                actual_end_date_exclusive=date(2022, 6, 1),
            ),
        )


class TestCreateEarnedCredit(unittest.TestCase):
    """Tests for create_earned_credit."""

    def test_parses_the_credit_type_code_into_the_states_enum(self) -> None:
        credit = assert_type(
            create_earned_credit(
                state_code=StateCode.US_NV,
                credit_id="C1",
                credit_type_code="WORK",
                days=10,
                granted_date=date(2024, 2, 1),
                credit_type_description="Work Credit",
                note="Kitchen crew",
                posted_by="test_user_1",
                date_range_start_date=date(2024, 1, 1),
                date_range_end_date=date(2024, 1, 31),
            ),
            EarnedCredit,
        )
        self.assertIs(NevadaCreditType.WORK, credit.credit_type)
        self.assertEqual("Work Credit", credit.credit_type_description)
        self.assertEqual("Kitchen crew", credit.note)
        self.assertEqual("test_user_1", credit.posted_by)
        self.assertEqual(date(2024, 1, 1), credit.date_range_start_date)
        self.assertEqual(date(2024, 1, 31), credit.date_range_end_date)
        self.assertEqual(frozenset(), credit.specified_terms)

    def test_passes_specified_terms_through(self) -> None:
        targets = frozenset({CreditTarget(sentence_id="S1", term=TermType.MAX_TERM)})
        credit = assert_type(
            create_earned_credit(
                state_code=StateCode.US_NV,
                credit_id="C3",
                credit_type_code="MR_SV_EC",
                days=60,
                granted_date=date(2024, 3, 15),
                credit_type_description="Meritorious Credit",
                note="",
                posted_by="test_user_1",
                date_range_start_date=None,
                date_range_end_date=None,
                specified_terms=targets,
            ),
            EarnedCredit,
        )
        self.assertEqual(targets, credit.specified_terms)

    def test_unknown_credit_type_is_skipped(self) -> None:
        self.assertIsNone(
            create_earned_credit(
                state_code=StateCode.US_NV,
                credit_id="C1",
                credit_type_code="BONUS",
                days=5,
                granted_date=date(2024, 2, 1),
                credit_type_description="Statutory Good Time",
                note="",
                posted_by="test_user_1",
                date_range_start_date=None,
                date_range_end_date=None,
            )
        )

    def test_state_without_credit_types_raises(self) -> None:
        with self.assertRaisesRegex(ValueError, r"ArizonaCreditType has no members"):
            create_earned_credit(
                state_code=StateCode.US_AZ,
                credit_id="C1",
                credit_type_code="STAT",
                days=20,
                granted_date=date(2024, 2, 1),
                credit_type_description="Statutory Good Time",
                note="",
                posted_by="test_user_1",
                date_range_start_date=None,
                date_range_end_date=None,
            )
