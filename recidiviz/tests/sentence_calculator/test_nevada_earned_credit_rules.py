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
"""Tests for the earned_credits rules in the Nevada law regimes under
recidiviz/sentence_calculator/rules/us_nv."""

import unittest
from datetime import date

from recidiviz.common.constants.states import StateCode
from recidiviz.sentence_calculator.engine.rule_engine import RuleEngine
from recidiviz.sentence_calculator.models.inputs import (
    EarnedCredit,
    Sentence,
    SentenceStatus,
    Term,
    TermType,
)
from recidiviz.sentence_calculator.models.rules import EarnedCreditTermSelectionStrategy
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaCreditType,
    NevadaOffenseCategory,
    NevadaOffenseGroup,
    NevadaSentence,
)
from recidiviz.sentence_calculator.rules.loader import (
    list_law_regime_names,
    load_law_regime,
)

# A felony DUI offense id from the NRS 484C carve-out list.
_DUI_OFFENSE_ID = 1577
_NON_DUI_OFFENSE_ID = 9999


def _sentence(
    *,
    offense_category: NevadaOffenseCategory = NevadaOffenseCategory.CATEGORY_C,
    offense_group: NevadaOffenseGroup = NevadaOffenseGroup.OTHER,
    offense_id: int = _NON_DUI_OFFENSE_ID,
) -> Sentence:
    return NevadaSentence(  # pylint: disable=abstract-class-instantiated
        sentence_id="S1",
        offense_id=offense_id,
        status=SentenceStatus.ACTIVE,
        min_term=Term(years=2),
        max_term=Term(years=5),
        offense_category=offense_category,
        offense_group=offense_group,
    )


def _credit(credit_type: NevadaCreditType) -> EarnedCredit:
    return EarnedCredit(
        credit_id=f"C-{credit_type.value}",
        credit_type=credit_type,
        days=20,
        granted_date=date(2024, 2, 1),
        credit_type_description="Test credit",
        note="",
        posted_by="test_user_1",
        date_range_start_date=None,
        date_range_end_date=None,
    )


def _reduced_terms(
    engine: RuleEngine, sentence: Sentence, credit_type: NevadaCreditType
) -> frozenset[TermType]:
    reduction = engine.get_earned_credit_reduction(
        sentence=sentence, credit=_credit(credit_type)
    )
    if reduction is None:
        raise ValueError(f"No earned credit rule covers [{credit_type}]")
    return reduction.reduced_terms


# The credit types each regime's earned_credits rules cover. Credits of any other
# type reduce nothing.
_COVERED_CREDIT_TYPES: dict[str, list[NevadaCreditType]] = {
    "PRE_413": [
        NevadaCreditType.STAT,
        NevadaCreditType.WORK,
        NevadaCreditType.MR_SV_EC,
    ],
    "SB_413": [
        NevadaCreditType.MR_SV_EC,
        NevadaCreditType.CS_JC,
    ],
}

# Each ground that withholds credits from the min term, as (name, sentence).
_CARVED_OUT_SENTENCES = [
    (
        "category_a",
        _sentence(offense_category=NevadaOffenseCategory.CATEGORY_A),
    ),
    (
        "category_b",
        _sentence(offense_category=NevadaOffenseCategory.CATEGORY_B),
    ),
    ("violence", _sentence(offense_group=NevadaOffenseGroup.VIOLENCE)),
    ("sex_offense", _sentence(offense_group=NevadaOffenseGroup.SEX)),
    ("felony_dui", _sentence(offense_id=_DUI_OFFENSE_ID)),
]


class TestNevadaEarnedCreditRules(unittest.TestCase):
    """Tests for the earned_credits rules in every Nevada law regime."""

    def test_each_regime_covers_its_credit_types(self) -> None:
        regime_names = list_law_regime_names(StateCode.US_NV)
        self.assertEqual(sorted(_COVERED_CREDIT_TYPES), regime_names)
        for regime_name in regime_names:
            engine = RuleEngine(
                load_law_regime(state_code=StateCode.US_NV, regime_name=regime_name)
            )
            with self.subTest(regime=regime_name):
                self.assertEqual(
                    frozenset(_COVERED_CREDIT_TYPES[regime_name]),
                    engine.covered_credit_types,
                )

    def test_other_credit_types_reduce_nothing(self) -> None:
        for regime_name, covered_types in _COVERED_CREDIT_TYPES.items():
            engine = RuleEngine(
                load_law_regime(state_code=StateCode.US_NV, regime_name=regime_name)
            )
            for credit_type in NevadaCreditType:
                if credit_type in covered_types:
                    continue
                with self.subTest(regime=regime_name, credit_type=credit_type):
                    self.assertIsNone(
                        engine.get_earned_credit_reduction(
                            sentence=_sentence(), credit=_credit(credit_type)
                        )
                    )

    def test_stat_and_work_credits_reach_active_sentences(self) -> None:
        for regime_name, covered_types in _COVERED_CREDIT_TYPES.items():
            engine = RuleEngine(
                load_law_regime(state_code=StateCode.US_NV, regime_name=regime_name)
            )
            for credit_type in [NevadaCreditType.STAT, NevadaCreditType.WORK]:
                if credit_type not in covered_types:
                    continue
                with self.subTest(regime=regime_name, credit_type=credit_type):
                    reduction = engine.get_earned_credit_reduction(
                        sentence=_sentence(), credit=_credit(credit_type)
                    )
                    if reduction is None:
                        self.fail("Expected a rule to cover the credit")
                    self.assertEqual(
                        EarnedCreditTermSelectionStrategy.ACTIVE_SENTENCES,
                        reduction.term_selection_strategy,
                    )

    def test_merit_credits_reach_only_specified_terms(self) -> None:
        for regime_name in ["PRE_413", "SB_413"]:
            engine = RuleEngine(
                load_law_regime(state_code=StateCode.US_NV, regime_name=regime_name)
            )
            with self.subTest(regime=regime_name):
                reduction = engine.get_earned_credit_reduction(
                    sentence=_sentence(), credit=_credit(NevadaCreditType.MR_SV_EC)
                )
                if reduction is None:
                    self.fail("Expected a rule to cover the credit")
                self.assertEqual(
                    EarnedCreditTermSelectionStrategy.SPECIFIED_TERMS,
                    reduction.term_selection_strategy,
                )

    def test_credits_reduce_both_terms_outside_the_carve_outs(self) -> None:
        for regime_name, covered_types in _COVERED_CREDIT_TYPES.items():
            engine = RuleEngine(
                load_law_regime(state_code=StateCode.US_NV, regime_name=regime_name)
            )
            for credit_type in covered_types:
                with self.subTest(regime=regime_name, credit_type=credit_type):
                    self.assertEqual(
                        frozenset({TermType.MIN_TERM, TermType.MAX_TERM}),
                        _reduced_terms(engine, _sentence(), credit_type),
                    )

    def test_carve_outs_keep_every_credit_type_off_the_min_term(self) -> None:
        for regime_name, covered_types in _COVERED_CREDIT_TYPES.items():
            engine = RuleEngine(
                load_law_regime(state_code=StateCode.US_NV, regime_name=regime_name)
            )
            for name, sentence in _CARVED_OUT_SENTENCES:
                for credit_type in covered_types:
                    # Jail credit on a consecutive sentence is flat time, so it
                    # reaches the min term even here. See the test below.
                    if credit_type is NevadaCreditType.CS_JC:
                        continue
                    with self.subTest(
                        regime=regime_name, carve_out=name, credit_type=credit_type
                    ):
                        self.assertEqual(
                            frozenset({TermType.MAX_TERM}),
                            _reduced_terms(engine, sentence, credit_type),
                        )

    def test_consecutive_sentence_jail_credits_reduce_both_terms_of_every_sentence(
        self,
    ) -> None:
        engine = RuleEngine(
            load_law_regime(state_code=StateCode.US_NV, regime_name="SB_413")
        )
        for name, sentence in [("not_carved_out", _sentence()), *_CARVED_OUT_SENTENCES]:
            with self.subTest(sentence=name):
                reduction = engine.get_earned_credit_reduction(
                    sentence=sentence, credit=_credit(NevadaCreditType.CS_JC)
                )
                if reduction is None:
                    self.fail("Expected a rule to cover the credit")
                self.assertEqual(
                    EarnedCreditTermSelectionStrategy.SPECIFIED_TERMS,
                    reduction.term_selection_strategy,
                )
                self.assertEqual(
                    frozenset({TermType.MIN_TERM, TermType.MAX_TERM}),
                    reduction.reduced_terms,
                )
