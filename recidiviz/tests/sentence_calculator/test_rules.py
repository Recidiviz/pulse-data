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
"""Tests for recidiviz/sentence_calculator/models/rules.py."""

import json
import os
import tempfile
import types
import typing
import unittest
from datetime import date
from fractions import Fraction
from typing import Any

import attr
from jsonschema.exceptions import ValidationError

from recidiviz.common import attr_validators
from recidiviz.sentence_calculator.models.conditions import (
    AllOf,
    AnyOf,
    ConditionOperator,
    DateReference,
    FieldCondition,
)
from recidiviz.sentence_calculator.models.inputs import Person, TermType
from recidiviz.sentence_calculator.models.rules import (
    LAW_REGIME_SCHEMA_PATH,
    CreditCapRule,
    CreditRateRule,
    CreditRateUnit,
    CreditRounding,
    DateFloor,
    DateFormulaRule,
    DurationRule,
    DurationTermSource,
    EarnedCreditRule,
    EarnedCreditTermSelectionStrategy,
    EarningDelayRule,
    EarningStopsRule,
    LawRegime,
    ProjectedDateCondition,
    ReductionTarget,
    ReleaseDayShiftDirection,
    TermMultiplierRule,
    expression_variable_names,
    parse_state_conditions,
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
from recidiviz.tests.ingest import fixtures


@attr.define(frozen=True, kw_only=True)
class _PersonNamedLikeAValue(Person):
    """A person with a field named like a calculation value."""

    jail_credit_days: int = attr.ib(validator=attr_validators.is_int)


_CATEGORY_E = FieldCondition(
    field="offense_category",
    operator=ConditionOperator.EQUALS,
    value=NevadaOffenseCategory.CATEGORY_E,
)


@attr.define(frozen=True, kw_only=True)
class _SentenceWithOffenseDate(NevadaSentence):
    """A sentence with an offense date, for conditions that compare dates."""

    offense_date: date = attr.ib(validator=attr.validators.instance_of(date))


_MAX_AND_MIN_TERMS = [
    ReductionTarget(term=TermType.MAX_TERM, when=None),
    ReductionTarget(term=TermType.MIN_TERM, when=None),
]


def _law_regime(
    *,
    term_multipliers: list[TermMultiplierRule],
    credit_rates: list[CreditRateRule],
    credit_caps: list[CreditCapRule],
    projected_dates: dict[str, list[DateFormulaRule]],
) -> LawRegime:
    return LawRegime(
        name="TEST_REGIME",
        description="Test regime",
        effective_date=date(2020, 1, 1),
        use_calendar_term_conversion=False,
        days_per_month=30.0,
        days_per_year=365.0,
        months_to_days=None,
        term_multipliers=term_multipliers,
        credit_rates=credit_rates,
        credit_caps=credit_caps,
        earned_credits=[],
        earning_stops=None,
        projected_durations={},
        earning_delays=[],
        projected_dates=projected_dates,
    )


def _date_rule(*, name: str, formula: str, floor: DateFloor | None) -> DateFormulaRule:
    return DateFormulaRule(
        name=name,
        description=f"Computes {name}",
        when=None,
        formula=formula,
        floor=floor,
        release_day_shift=ReleaseDayShiftDirection.NONE,
        statute=None,
    )


class TestLawRegimeFromYaml(unittest.TestCase):
    """Tests for LawRegime.from_yaml."""

    def test_parse_regime(self) -> None:
        shared_conditions = parse_state_conditions(
            fixtures.as_filepath("us_xx_rules/conditions.yaml"),
            sentence_class=NevadaSentence,
        )

        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime.yaml"),
            sentence_class=NevadaSentence,
            person_class=NevadaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions=shared_conditions,
        )

        self.assertEqual(
            LawRegime(
                name="US_XX_LAW_REGIME",
                description=(
                    "Test regime that exercises every term multiplier regime section."
                ),
                effective_date=date(2020, 1, 1),
                use_calendar_term_conversion=True,
                days_per_month=30.44,
                # Not set in the file, so it gets the default.
                days_per_year=365.0,
                months_to_days=None,
                term_multipliers=[
                    TermMultiplierRule(
                        name="other_offense_term_reduction",
                        description="50% reduction for other offenses outside category A",
                        when=AllOf(
                            conditions=[
                                FieldCondition(
                                    field="offense_group",
                                    operator=ConditionOperator.EQUALS,
                                    value=NevadaOffenseGroup.OTHER,
                                ),
                                FieldCondition(
                                    field="offense_category",
                                    operator=ConditionOperator.NOT_IN,
                                    value=[NevadaOffenseCategory.CATEGORY_A],
                                ),
                            ]
                        ),
                        multiplier=0.5,
                        applies_to=[
                            ReductionTarget(term=TermType.MAX_TERM, when=None),
                            ReductionTarget(term=TermType.MIN_TERM, when=None),
                        ],
                        statute="Test Statute 1(a)",
                    ),
                    TermMultiplierRule(
                        name="standard_term_reduction",
                        description=(
                            "35% reduction of every other offense's max term, and of "
                            "its min term outside these offenses"
                        ),
                        when=None,
                        multiplier=0.65,
                        applies_to=[
                            ReductionTarget(term=TermType.MAX_TERM, when=None),
                            ReductionTarget(
                                term=TermType.MIN_TERM,
                                # The named conditions are filled in where they
                                # are used.
                                when=AllOf(
                                    conditions=[
                                        FieldCondition(
                                            field="offense_group",
                                            operator=ConditionOperator.NOT_IN,
                                            value=[
                                                NevadaOffenseGroup.VIOLENCE,
                                                NevadaOffenseGroup.SEX,
                                            ],
                                        ),
                                        FieldCondition(
                                            field="offense_id",
                                            operator=ConditionOperator.NOT_IN,
                                            value=[1001, 1002],
                                        ),
                                    ]
                                ),
                            ),
                        ],
                        statute="Test Statute 2",
                    ),
                ],
                credit_rates=[],
                credit_caps=[],
                earned_credits=[],
                earning_stops=None,
                projected_durations={},
                earning_delays=[],
                projected_dates={
                    "parole_eligibility_date": [
                        DateFormulaRule(
                            name="parole_eligibility_date",
                            description="Eligible once the adjusted min term is served",
                            when=None,
                            formula="earliest_start_date + adjusted_min_days",
                            floor=None,
                            release_day_shift=ReleaseDayShiftDirection.NONE,
                            statute=None,
                        )
                    ],
                    "release_date": [
                        DateFormulaRule(
                            name="release_date",
                            description=(
                                "Release once the adjusted max term is served, for max "
                                "terms over three years"
                            ),
                            when=ProjectedDateCondition(
                                values_condition=FieldCondition(
                                    field="unadjusted_max_days",
                                    operator=ConditionOperator.GREATER_THAN,
                                    value=1094,
                                ),
                                sentence_condition=None,
                            ),
                            formula="earliest_start_date + adjusted_max_days",
                            floor=None,
                            release_day_shift=ReleaseDayShiftDirection.NONE,
                            statute="Test Statute 3",
                        )
                    ],
                },
            ),
            regime,
        )

    def test_parse_credit_regime(self) -> None:
        shared_conditions = parse_state_conditions(
            fixtures.as_filepath("us_xx_rules/conditions.yaml"),
            sentence_class=NevadaSentence,
        )

        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_credits.yaml"),
            sentence_class=NevadaSentence,
            person_class=NevadaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions=shared_conditions,
        )

        self.assertEqual(
            LawRegime(
                name="US_XX_LAW_REGIME_CREDITS",
                description="Test regime that exercises every credit regime section.",
                effective_date=date(2020, 1, 1),
                use_calendar_term_conversion=True,
                days_per_month=30.44,
                # Not set in the file, so it gets the default.
                days_per_year=365.0,
                months_to_days=None,
                term_multipliers=[],
                credit_rates=[
                    CreditRateRule(
                        name="enhanced_credit_rate",
                        description="Enhanced credits for qualified offenders outside category A",
                        when=AllOf(
                            conditions=[
                                FieldCondition(
                                    field="qualified_for_enhanced_good_time",
                                    operator=ConditionOperator.EQUALS,
                                    value=True,
                                ),
                                FieldCondition(
                                    field="offense_category",
                                    operator=ConditionOperator.NOT_IN,
                                    value=[NevadaOffenseCategory.CATEGORY_A],
                                ),
                            ]
                        ),
                        rate=30.0,
                        per_unit=1,
                        unit=CreditRateUnit.MONTH,
                        rounding=CreditRounding.DOWN,
                        applies_to=[
                            ReductionTarget(term=TermType.MAX_TERM, when=None),
                            ReductionTarget(term=TermType.MIN_TERM, when=None),
                        ],
                        statute="Test Statute 1(a)",
                    ),
                    CreditRateRule(
                        name="default_credit_rate",
                        description=(
                            "Credits for every other offender, off the max term, and "
                            "off the min term outside these offenses"
                        ),
                        when=None,
                        rate=20.0,
                        per_unit=1,
                        unit=CreditRateUnit.MONTH,
                        rounding=CreditRounding.DOWN,
                        applies_to=[
                            ReductionTarget(term=TermType.MAX_TERM, when=None),
                            ReductionTarget(
                                term=TermType.MIN_TERM,
                                # The named conditions are filled in where they
                                # are used.
                                when=AllOf(
                                    conditions=[
                                        FieldCondition(
                                            field="offense_group",
                                            operator=ConditionOperator.NOT_IN,
                                            value=[
                                                NevadaOffenseGroup.VIOLENCE,
                                                NevadaOffenseGroup.SEX,
                                            ],
                                        ),
                                        FieldCondition(
                                            field="offense_id",
                                            operator=ConditionOperator.NOT_IN,
                                            value=[1001, 1002],
                                        ),
                                    ]
                                ),
                            ),
                        ],
                        statute="Test Statute 2",
                    ),
                ],
                credit_caps=[
                    CreditCapRule(
                        name="credit_cap",
                        description="Credits against the min term are capped at half the term",
                        when=None,
                        max_credit_days="sentence_length_days * 0.5",
                        binds=frozenset({TermType.MIN_TERM}),
                        statute=None,
                    )
                ],
                earned_credits=[],
                earning_stops=None,
                projected_durations={},
                earning_delays=[],
                projected_dates={
                    "parole_eligibility_date": [
                        DateFormulaRule(
                            name="parole_eligibility_date",
                            description="Eligible once the adjusted min term is served",
                            when=None,
                            formula="earliest_start_date + adjusted_min_days",
                            floor=None,
                            release_day_shift=ReleaseDayShiftDirection.NONE,
                            statute=None,
                        )
                    ],
                    "release_date": [
                        DateFormulaRule(
                            name="early_release_date",
                            description="Early release for long category B sentences",
                            when=ProjectedDateCondition(
                                values_condition=FieldCondition(
                                    field="unadjusted_max_days",
                                    operator=ConditionOperator.GREATER_THAN,
                                    value=1094,
                                ),
                                sentence_condition=FieldCondition(
                                    field="offense_category",
                                    operator=ConditionOperator.EQUALS,
                                    value=NevadaOffenseCategory.CATEGORY_B,
                                ),
                            ),
                            formula="earliest_start_date + adjusted_max_days - 30",
                            floor=DateFloor(
                                date="parole_eligibility_date",
                                when=ProjectedDateCondition(
                                    values_condition=FieldCondition(
                                        field="adjusted_min_days",
                                        operator=ConditionOperator.LESS_THAN,
                                        value=365,
                                    ),
                                    sentence_condition=None,
                                ),
                            ),
                            release_day_shift=ReleaseDayShiftDirection.NONE,
                            statute=None,
                        ),
                        DateFormulaRule(
                            name="release_date",
                            description="Release once the adjusted max term is served",
                            when=None,
                            formula="earliest_start_date + adjusted_max_days",
                            floor=None,
                            release_day_shift=ReleaseDayShiftDirection.NONE,
                            statute=None,
                        ),
                    ],
                },
            ),
            regime,
        )

    def test_parse_term_multiplier_regime(self) -> None:
        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_term_multipliers.yaml"),
            sentence_class=NevadaSentence,
            person_class=NevadaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions={},
        )

        self.assertEqual(
            [
                TermMultiplierRule(
                    name="category_e_term_reduction",
                    description="50% reduction for category E offenses",
                    when=_CATEGORY_E,
                    multiplier=0.5,
                    applies_to=[
                        ReductionTarget(term=TermType.MAX_TERM, when=None),
                        ReductionTarget(term=TermType.MIN_TERM, when=None),
                    ],
                    statute=None,
                ),
                TermMultiplierRule(
                    name="standard_term_reduction",
                    description="35% reduction for every other offense",
                    when=None,
                    multiplier=0.65,
                    applies_to=[
                        ReductionTarget(term=TermType.MAX_TERM, when=None),
                        ReductionTarget(term=TermType.MIN_TERM, when=None),
                    ],
                    statute=None,
                ),
            ],
            regime.term_multipliers,
        )
        self.assertEqual([], regime.credit_rates)
        self.assertEqual({}, regime.projected_dates)
        # The file sets none of these, so they get their defaults.
        self.assertFalse(regime.use_calendar_term_conversion)
        self.assertEqual(30.0, regime.days_per_month)
        self.assertEqual(365.0, regime.days_per_year)

    def test_parse_daily_credit_regime(self) -> None:
        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_daily_credits.yaml"),
            sentence_class=NevadaSentence,
            person_class=NevadaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions={},
        )

        self.assertEqual(
            [
                CreditRateRule(
                    name="one_for_six",
                    description="One day of credit for every six days served",
                    when=None,
                    rate=1.0,
                    per_unit=6,
                    unit=CreditRateUnit.DAY,
                    rounding=CreditRounding.DOWN,
                    applies_to=[
                        ReductionTarget(term=TermType.MAX_TERM, when=None),
                        ReductionTarget(term=TermType.MIN_TERM, when=None),
                    ],
                    statute="Test Statute 3",
                )
            ],
            regime.credit_rates,
        )
        self.assertEqual(
            "1.0 days per 6 days served", regime.credit_rates[0].rate_description
        )

    def test_parse_projected_date_condition_on_person_field(self) -> None:
        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_person_field.yaml"),
            sentence_class=NevadaSentence,
            person_class=ArizonaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions={},
        )

        self.assertEqual(
            ProjectedDateCondition(
                values_condition=FieldCondition(
                    field="is_temporary_release_eligible",
                    operator=ConditionOperator.EQUALS,
                    value=True,
                ),
                sentence_condition=None,
            ),
            regime.projected_dates["temporary_release_date"][0].when,
        )

    def test_parse_projected_date_condition_on_missing_person_field(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Invalid conditions in projected date \[temporary_release_date\] "
            r"entry \[temporary_release_date\]\. They use the field "
            r"\[is_temporary_release_eligible\], which conditions here can't "
            r"compare\. Fields they can compare: \['adjusted_max_days', ",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_person_field.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_with_person_field_named_like_a_value(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Fields \['jail_credit_days'\] of \[_PersonNamedLikeAValue\] are "
            r"named like calculation values\. Rename them\.$",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_daily_credits.yaml"),
                sentence_class=NevadaSentence,
                person_class=_PersonNamedLikeAValue,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_credit_rounding(self) -> None:
        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_credit_rounding.yaml"),
            sentence_class=NevadaSentence,
            person_class=NevadaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions={},
        )

        self.assertEqual(CreditRounding.HALF_UP, regime.credit_rates[0].rounding)

    def test_parse_unknown_credit_rounding_fails_schema(self) -> None:
        with self.assertRaisesRegex(
            ValidationError, r"^'NEAREST' is not one of \['DOWN', 'HALF_UP'\]"
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_unknown_credit_rounding.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_half_up_rounding_on_a_monthly_rate_fails(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"Credit rate \[twenty_per_month\] rounds HALF_UP, which only a rate "
            r"per DAY supports; its rate is per \[MONTH\]\.",
        ):
            CreditRateRule(
                name="twenty_per_month",
                description="Twenty days of credit per month served",
                when=None,
                rate=20.0,
                per_unit=1,
                unit=CreditRateUnit.MONTH,
                rounding=CreditRounding.HALF_UP,
                applies_to=[ReductionTarget(term=TermType.MAX_TERM, when=None)],
                statute=None,
            )

    def test_credit_rounding_applies_to_a_fraction(self) -> None:
        self.assertEqual(3, CreditRounding.DOWN.apply(Fraction(23, 6)))
        self.assertEqual(3, CreditRounding.HALF_UP.apply(Fraction(20, 6)))
        self.assertEqual(4, CreditRounding.HALF_UP.apply(Fraction(21, 6)))

    def test_parse_unknown_credit_unit_fails_schema(self) -> None:
        with self.assertRaisesRegex(
            ValidationError, r"^'WEEK' is not one of \['DAY', 'MONTH'\]"
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_unknown_credit_unit.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_months_to_days_table(self) -> None:
        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_months_to_days.yaml"),
            sentence_class=NevadaSentence,
            person_class=NevadaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions={},
        )

        self.assertEqual(
            [30, 60, 91, 121, 152, 182, 213, 243, 273, 304, 334, 365],
            regime.months_to_days,
        )

    def test_parse_release_day_shift(self) -> None:
        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_release_day_shift.yaml"),
            sentence_class=NevadaSentence,
            person_class=NevadaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions={},
        )

        self.assertIs(
            ReleaseDayShiftDirection.NEXT_WORKDAY,
            regime.release_day_shift(
                date_name="release_date", rule_name="release_date"
            ),
        )
        self.assertIs(
            ReleaseDayShiftDirection.NONE,
            regime.release_day_shift(
                date_name="expiration_date", rule_name="expiration_date"
            ),
        )

    def test_parse_release_day_shift_per_rule(self) -> None:
        """Each rule for a date declares its own direction, so the date moves
        the way the rule that computed it says."""
        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_release_day_shift_per_rule.yaml"),
            sentence_class=NevadaSentence,
            person_class=NevadaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions={},
        )

        self.assertIs(
            ReleaseDayShiftDirection.PREVIOUS_WORKDAY,
            regime.release_day_shift(date_name="release_date", rule_name="early"),
        )
        self.assertIs(
            ReleaseDayShiftDirection.NEXT_WORKDAY,
            regime.release_day_shift(date_name="release_date", rule_name="standard"),
        )
        with self.assertRaisesRegex(
            ValueError,
            r"^Regime \[US_XX_LAW_REGIME_RELEASE_DAY_SHIFT_PER_RULE\] has no rule "
            r"\[late\] for projected date \[release_date\]\.$",
        ):
            regime.release_day_shift(date_name="release_date", rule_name="late")

    def test_parse_unknown_release_day_shift_fails_schema(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"'release_day_shift': 'PREVIOUS_FRIDAY'.* is not valid under any of "
            r"the given schemas",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_release_day_shift_unknown.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_earning_stops(self) -> None:
        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_earning_stops.yaml"),
            sentence_class=NevadaSentence,
            person_class=NevadaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions={},
        )

        self.assertEqual(
            EarningStopsRule(
                kinds=frozenset({ArizonaEarningStopKind.PAROLE_CLASS_III})
            ),
            regime.earning_stops,
        )

    def test_parse_earning_delays(self) -> None:
        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_earning_delays.yaml"),
            credit_type_class=NevadaCreditType,
            sentence_class=NevadaSentence,
            person_class=NevadaPerson,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions={},
        )

        self.assertEqual(
            [
                EarningDelayRule(
                    name="quarter_minimum",
                    description=(
                        "Credits start once a quarter of the time to parole is served"
                    ),
                    when=FieldCondition(
                        field="offense_category",
                        operator=ConditionOperator.IN,
                        value=[NevadaOffenseCategory.CATEGORY_A],
                    ),
                    earning_starts="sentence_start_date + sentence_length_days / 2 / 4",
                    statute="Test Statute 4",
                )
            ],
            regime.earning_delays,
        )
        self.assertEqual(["offense_category"], regime.sentence_condition_field_names)

    def test_parse_unknown_stop_kind_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^earning_stops names kind \[LOCKDOWN\], but the state's kinds are "
            r"\['PAROLE_CLASS_III'\]\.$",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_unknown_stop_kind.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_short_months_to_days_table_fails_schema(self) -> None:
        with self.assertRaisesRegex(ValidationError, r"is too short"):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_short_months_to_days.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_earned_credits(self) -> None:
        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_earned_credits.yaml"),
            sentence_class=NevadaSentence,
            person_class=NevadaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions={},
        )

        self.assertEqual(
            [
                EarnedCreditRule(
                    name="timed_credits",
                    description=(
                        "Stat and work credits reduce every sentence that was "
                        "active during the credit's date range, applied to "
                        "whichever terms are eligible for that credit"
                    ),
                    when=None,
                    credit_types=frozenset(
                        {NevadaCreditType.STAT, NevadaCreditType.WORK}
                    ),
                    term_selection_strategy=EarnedCreditTermSelectionStrategy.ACTIVE_SENTENCES,
                    applies_to_terms=[
                        ReductionTarget(term=TermType.MAX_TERM, when=None),
                        ReductionTarget(
                            term=TermType.MIN_TERM,
                            when=FieldCondition(
                                field="offense_group",
                                operator=ConditionOperator.NOT_IN,
                                value=[
                                    NevadaOffenseGroup.VIOLENCE,
                                    NevadaOffenseGroup.SEX,
                                ],
                            ),
                        ),
                    ],
                    statute="Test Statute 3",
                ),
                EarnedCreditRule(
                    name="attached_credits",
                    description=(
                        "Merit credits reduce only the terms they are attached to"
                    ),
                    when=FieldCondition(
                        field="offense_category",
                        operator=ConditionOperator.NOT_IN,
                        value=[NevadaOffenseCategory.CATEGORY_A],
                    ),
                    credit_types=frozenset({NevadaCreditType.MR_SV_EC}),
                    term_selection_strategy=EarnedCreditTermSelectionStrategy.SPECIFIED_TERMS,
                    applies_to_terms=[
                        ReductionTarget(term=TermType.MAX_TERM, when=None)
                    ],
                    statute=None,
                ),
            ],
            regime.earned_credits,
        )

    def test_earned_credit_conditions_count_as_sentence_fields(self) -> None:
        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_earned_credits.yaml"),
            sentence_class=NevadaSentence,
            person_class=NevadaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions={},
        )

        self.assertEqual(
            ["offense_category", "offense_group"], regime.sentence_condition_field_names
        )

    def test_parse_earned_credits_unknown_credit_type_fails(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"Unknown credit type \[BONUS\] for NevadaCreditType. Expected one of "
            r"\['WORK', 'STAT', 'FISCAL', 'FLAT', 'CS_JC', 'WORK_ADJUST', "
            r"'FLAT_ADJUST', 'MR_SV_EC'\]",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath(
                    "us_xx_law_regime_earned_credits_unknown_type.yaml"
                ),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_earned_credits_unknown_term_selection_strategy_fails_schema(
        self,
    ) -> None:
        with self.assertRaisesRegex(ValidationError, r"^'everyone' is not one of"):
            LawRegime.from_yaml(
                fixtures.as_filepath(
                    "us_xx_law_regime_earned_credits_unknown_term_selection_strategy.yaml"
                ),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_earned_credits_missing_term_selection_strategy_fails_schema(
        self,
    ) -> None:
        with self.assertRaisesRegex(
            ValidationError, r"^'term_selection_strategy' is a required property"
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath(
                    "us_xx_law_regime_earned_credits_missing_term_selection_strategy.yaml"
                ),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_earned_credits_duplicate_rule_name_fails(self) -> None:
        with self.assertRaisesRegex(
            ValueError, r"duplicate rule names: \['timed_credits'\]"
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath(
                    "us_xx_law_regime_earned_credits_duplicate_name.yaml"
                ),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_earned_credit_rule_with_no_credit_types_fails(self) -> None:
        with self.assertRaisesRegex(
            ValueError, r"Earned credit rule \[merit\] covers no credit types"
        ):
            EarnedCreditRule(
                name="merit",
                description="Merit credits",
                when=None,
                credit_types=frozenset(),
                term_selection_strategy=EarnedCreditTermSelectionStrategy.SPECIFIED_TERMS,
                applies_to_terms=[ReductionTarget(term=TermType.MAX_TERM, when=None)],
                statute=None,
            )

    def test_earned_credit_rule_listing_a_term_twice_fails(self) -> None:
        with self.assertRaisesRegex(
            ValueError, r"lists the terms \['max_term'\] more than once"
        ):
            EarnedCreditRule(
                name="merit",
                description="Merit credits",
                when=None,
                credit_types=frozenset({NevadaCreditType.MR_SV_EC}),
                term_selection_strategy=EarnedCreditTermSelectionStrategy.SPECIFIED_TERMS,
                applies_to_terms=[
                    ReductionTarget(term=TermType.MAX_TERM, when=None),
                    ReductionTarget(term=TermType.MAX_TERM, when=None),
                ],
                statute=None,
            )

    def test_parse_rule_missing_name_fails_schema(self) -> None:
        with self.assertRaisesRegex(ValidationError, r"^'name' is a required property"):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_rule_missing_name.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_listed_projected_date_rule_missing_name_fails_schema(
        self,
    ) -> None:
        # The schema allows either a single rule or a list of named rules, so
        # jsonschema reports that release_date matches neither.
        with self.assertRaisesRegex(
            ValidationError,
            r"^\[\{'name': 'long_release_date', .*\{'description': 'Release once "
            r"the adjusted min term is served', 'formula': 'start_date \+ "
            r"adjusted_min_days'\}\] is not valid under any of the given schemas",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath(
                    "us_xx_law_regime_projected_date_rule_missing_name.yaml"
                ),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_rule_missing_applies_to_fails_schema(self) -> None:
        with self.assertRaisesRegex(
            ValidationError, r"^'applies_to' is a required property"
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_rule_missing_applies_to.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_regime_with_both_reductions(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[US_XX_LAW_REGIME_BOTH_REDUCTIONS\] has both "
            r"term_multipliers and "
            r"credit_rates\. A regime shortens sentences one way; remove one\.$",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_both_reductions.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_misspelled_condition_value(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Invalid conditions in term_multipliers entry \[violent_term_reduction\]\. "
            r"The condition on field \[offense_group\] has value \['VIOLENT'\], which "
            r"the field can't take\. Values it can take: \['VIOLENCE', 'SEX', "
            r"'PROPERTY', 'DRUG', 'OTHER', 'UNKNOWN'\]\.$",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_unknown_condition_value.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_applies_to_with_unknown_value_fails_schema(self) -> None:
        with self.assertRaisesRegex(
            ValidationError, r"^'sometimes' is not valid under any of the given schemas"
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_applies_to_unknown_value.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_misspelled_condition_value_in_applies_to(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Invalid conditions in term_multipliers entry \[standard_term_reduction\] "
            r"applies_to \[min_term\]\. The condition on field \[offense_group\] has "
            r"value \['VIOLENT'\], which the field can't take\. Values it can take: "
            r"\['VIOLENCE', 'SEX', 'PROPERTY', 'DRUG', 'OTHER', 'UNKNOWN'\]\.$",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath(
                    "us_xx_law_regime_applies_to_unknown_condition_value.yaml"
                ),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_projected_date_condition_on_sentence_field(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Invalid conditions in projected date \[parole_eligibility_date\] "
            r"entry \[parole_eligibility_date\]\. "
            r"They use the field \[offense_group\], which conditions here can't "
            r"compare\.",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath(
                    "us_xx_law_regime_projected_date_sentence_field.yaml"
                ),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_projected_date_named_condition(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Invalid conditions in projected date \[parole_eligibility_date\] "
            r"entry \[parole_eligibility_date\]\. "
            r"They refer to the named condition \[violent_or_sex\], but named "
            r"conditions can only be used in conditions on sentence fields\.$",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath(
                    "us_xx_law_regime_projected_date_named_condition.yaml"
                ),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_when_mapping_with_repeated_key(self) -> None:
        # Pre-commit rejects YAML files with repeated keys, so this file can't be
        # a checked-in fixture.
        regime_yaml = """
description: Test regime whose when mapping names two conditions under one key.
effective_date: "2020-01-01"
conditions:
  violent:
    offense_group: VIOLENCE
  category_a:
    offense_category: A
term_multipliers:
  - name: violent_category_a_term_reduction
    description: 15% reduction for violent category A offenses
    when:
      condition: violent
      condition: category_a
    multiplier: 0.85
  - name: standard_term_reduction
    description: 35% reduction for every other offense
    multiplier: 0.65
"""
        with tempfile.TemporaryDirectory() as temp_dir:
            yaml_path = os.path.join(temp_dir, "test_regime.yaml")
            with open(yaml_path, "w", encoding="utf-8") as yaml_file:
                yaml_file.write(regime_yaml)

            with self.assertRaisesRegex(
                ValueError,
                r"^The YAML file \[.*test_regime\.yaml\] repeats the key "
                r"\[condition\] in one mapping, at line 14\. Only the last value "
                r"for the key would be kept\. Remove one of them\.$",
            ):
                LawRegime.from_yaml(
                    yaml_path,
                    sentence_class=NevadaSentence,
                    person_class=NevadaPerson,
                    credit_type_class=NevadaCreditType,
                    earning_stop_kind_class=ArizonaEarningStopKind,
                    shared_conditions={},
                )

    def test_parse_merge_key(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^The YAML file \[.*us_xx_law_regime_merge_key\.yaml\] uses the alias "
            r"\[\*category_e_term_reduction\] at line 14, which law regime files "
            r"don't support\. Write out the value in full\. To share a condition "
            r"between rules, define it as a named condition and refer to it with "
            r"condition: <name>\.$",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_merge_key.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_alias(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^The YAML file \[.*us_xx_law_regime_alias\.yaml\] uses the alias "
            r"\[\*long_sentence\] at line 12, which law regime files don't "
            r"support\.",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_alias.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_condition_redefining_shared_condition(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^The conditions \['not_violent_or_sex'\] are already defined in the "
            r"state's shared conditions\. Rename them or use the shared "
            r"definitions\.$",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={"not_violent_or_sex": _CATEGORY_E},
            )

    def test_parse_whole_numbers_as_floats(self) -> None:
        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_whole_numbers.yaml"),
            sentence_class=NevadaSentence,
            person_class=NevadaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions={},
        )

        self.assertEqual(30.0, regime.days_per_month)
        self.assertEqual(365.0, regime.days_per_year)
        self.assertEqual(1.0, regime.term_multipliers[0].multiplier)

    def test_parse_unquoted_dates(self) -> None:
        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_unquoted_dates.yaml"),
            sentence_class=_SentenceWithOffenseDate,
            person_class=NevadaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions={},
        )

        self.assertEqual(date(2020, 1, 1), regime.effective_date)
        self.assertEqual(
            [
                FieldCondition(
                    field="offense_date",
                    operator=ConditionOperator.BEFORE,
                    value=date(2019, 1, 1),
                ),
                FieldCondition(
                    field="offense_date",
                    operator=ConditionOperator.BETWEEN_INCLUSIVE,
                    value=[date(2019, 1, 1), date(2019, 12, 31)],
                ),
                None,
            ],
            [rule.when for rule in regime.term_multipliers],
        )

    def test_parse_date_with_time_fails_schema(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"^datetime\.datetime\(2020, 1, 1, 10, 0\) is not of type 'string'",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_date_with_time.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_state_conditions_with_unquoted_date(self) -> None:
        self.assertEqual(
            {
                "offense_after_2018": FieldCondition(
                    field="offense_date",
                    operator=ConditionOperator.AFTER,
                    value=date(2018, 12, 31),
                )
            },
            parse_state_conditions(
                fixtures.as_filepath("us_xx_conditions_unquoted_dates.yaml"),
                sentence_class=_SentenceWithOffenseDate,
            ),
        )

    def test_parse_condition_on_start_date(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Invalid conditions in term_multipliers entry "
            r"\[early_start_term_reduction\]\. They use the field \[start_date\]\. "
            r"Start dates are sentence-specific and change over time\. They "
            r"shouldn't be used in rules\. Instead, compare against the offense date "
            r"or the court sentencing date\.$",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_start_date_condition.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_schema_operators_match_python_enum(self) -> None:
        with open(LAW_REGIME_SCHEMA_PATH, encoding="utf-8") as f:
            schema = json.load(f)

        self.assertEqual(
            {e.value for e in ConditionOperator},
            set(schema["$defs"]["field_matcher"]["oneOf"][2]["properties"]),
        )

    def test_schema_terms_match_python_enum(self) -> None:
        with open(LAW_REGIME_SCHEMA_PATH, encoding="utf-8") as f:
            schema = json.load(f)

        self.assertEqual(
            [e.value for e in TermType],
            list(schema["$defs"]["applies_to"]["properties"]),
        )

    def test_schema_credit_cap_terms_match_python_enum(self) -> None:
        with open(LAW_REGIME_SCHEMA_PATH, encoding="utf-8") as f:
            schema = json.load(f)

        self.assertEqual(
            [e.value for e in TermType],
            schema["$defs"]["credit_cap"]["properties"]["binds"]["items"]["enum"],
        )

    def test_schema_credit_rate_units_match_python_enum(self) -> None:
        with open(LAW_REGIME_SCHEMA_PATH, encoding="utf-8") as f:
            schema = json.load(f)

        self.assertEqual(
            [e.value for e in CreditRateUnit],
            schema["$defs"]["credit_rate"]["properties"]["unit"]["enum"],
        )

    def test_parse_projected_date_condition_comparing_dates(self) -> None:
        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_date_condition.yaml"),
            sentence_class=NevadaSentence,
            person_class=NevadaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions={},
        )

        self.assertEqual(
            ProjectedDateCondition(
                values_condition=FieldCondition(
                    field="max_ped",
                    operator=ConditionOperator.BEFORE,
                    value=DateReference(name="expiration_date", days_offset=-365),
                ),
                sentence_condition=None,
            ),
            regime.projected_dates["release_date"][0].when,
        )
        self.assertEqual([], regime.person_condition_field_names)
        self.assertEqual(
            ["expiration_date", "release_date"],
            regime.projected_date_evaluation_order,
        )

    def test_parse_projected_date_condition_comparing_an_unknown_date(
        self,
    ) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Invalid conditions in projected date \[release_date\] entry "
            r"\[early_release\]\. The condition on field \[max_ped\] compares against "
            r"\[parole_date\], which is not a date conditions here can compare "
            r"against\. Dates they can compare against: "
            r"\['aggregate_with_latest_ped_start_date', 'expiration_date', 'max_ped', "
            r"'release_date'\]\.$",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_date_condition_unknown.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_malformed_date_comparison_fails_schema(self) -> None:
        with self.assertRaisesRegex(
            ValidationError,
            r"'before': 'expiration_date minus 365'.* is not valid under any of "
            r"the given schemas",
        ):
            LawRegime.from_yaml(
                fixtures.as_filepath("us_xx_law_regime_date_condition_malformed.yaml"),
                sentence_class=NevadaSentence,
                person_class=NevadaPerson,
                credit_type_class=NevadaCreditType,
                earning_stop_kind_class=ArizonaEarningStopKind,
                shared_conditions={},
            )

    def test_parse_projected_duration(self) -> None:
        regime = LawRegime.from_yaml(
            fixtures.as_filepath("us_xx_law_regime_durations.yaml"),
            sentence_class=NevadaSentence,
            person_class=NevadaPerson,
            credit_type_class=NevadaCreditType,
            earning_stop_kind_class=ArizonaEarningStopKind,
            shared_conditions={},
        )

        self.assertEqual(
            {
                "community_supervision_term": DurationRule(
                    name="community_supervision_term",
                    description=(
                        "One seventh of the term in whole months, rounded up at 16 days"
                    ),
                    of=DurationTermSource.UNADJUSTED_MAX_TERM,
                    divisor=7,
                    whole_months=True,
                    round_up_at_days=16,
                    minimum_months=1,
                    statute="Test statute",
                )
            },
            regime.projected_durations,
        )
        self.assertIn("community_supervision_term", regime.all_rule_names)
        self.assertEqual(
            "expiration_date + community_supervision_term",
            regime.projected_dates["community_supervision_end_date"][0].formula,
        )


class TestLawRegimeValidation(unittest.TestCase):
    """Tests for the cross-field validation in LawRegime.__attrs_post_init__."""

    def test_unconditional_rule_before_others(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has rule \[standard_term_reduction\] in "
            r"term_multipliers with no when conditions, so the rules after it never "
            r"apply\. Move it to the end of term_multipliers\.$",
        ):
            _law_regime(
                term_multipliers=[
                    TermMultiplierRule(
                        name="standard_term_reduction",
                        description="35% reduction for every other offense",
                        when=None,
                        multiplier=0.65,
                        applies_to=_MAX_AND_MIN_TERMS,
                        statute=None,
                    ),
                    TermMultiplierRule(
                        name="category_e_term_reduction",
                        description="50% reduction for category E offenses",
                        when=_CATEGORY_E,
                        multiplier=0.5,
                        applies_to=_MAX_AND_MIN_TERMS,
                        statute=None,
                    ),
                ],
                credit_rates=[],
                credit_caps=[],
                projected_dates={},
            )

    def test_term_multipliers_without_unconditional_last_rule(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has when conditions on "
            r"\[category_e_term_reduction\], the last rule in term_multipliers, so "
            r"sentences that match no rule get no reduction\. Add a last rule "
            r"without when conditions for every other sentence\.$",
        ):
            _law_regime(
                term_multipliers=[
                    TermMultiplierRule(
                        name="category_e_term_reduction",
                        description="50% reduction for category E offenses",
                        when=_CATEGORY_E,
                        multiplier=0.5,
                        applies_to=_MAX_AND_MIN_TERMS,
                        statute=None,
                    )
                ],
                credit_rates=[],
                credit_caps=[],
                projected_dates={},
            )

    def test_credit_rates_without_unconditional_last_rule(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has when conditions on "
            r"\[category_e_credit_rate\], the last rule in credit_rates, so "
            r"sentences that match no rule get no reduction\. Add a last rule "
            r"without when conditions for every other sentence\.$",
        ):
            _law_regime(
                term_multipliers=[],
                credit_rates=[
                    CreditRateRule(
                        name="category_e_credit_rate",
                        description="Credits for category E offenses",
                        when=_CATEGORY_E,
                        rate=20.0,
                        per_unit=1,
                        unit=CreditRateUnit.MONTH,
                        rounding=CreditRounding.DOWN,
                        applies_to=[
                            ReductionTarget(term=TermType.MAX_TERM, when=None),
                            ReductionTarget(term=TermType.MIN_TERM, when=None),
                        ],
                        statute=None,
                    )
                ],
                credit_caps=[],
                projected_dates={},
            )

    def test_credit_caps_without_credit_rates(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has credit_caps but no credit_rates, so "
            r"there are no credits to cap\. Add credit_rates or remove "
            r"credit_caps\.$",
        ):
            _law_regime(
                term_multipliers=[],
                credit_rates=[],
                credit_caps=[
                    CreditCapRule(
                        name="credit_cap",
                        description="Credits against the min term are capped at half the term",
                        when=None,
                        max_credit_days="sentence_length_days * 0.5",
                        binds=frozenset({TermType.MIN_TERM}),
                        statute=None,
                    )
                ],
                projected_dates={},
            )

    def test_credit_caps_without_unconditional_last_rule(self) -> None:
        # Unlike term_multipliers and credit_rates, credit_caps can leave
        # sentences that match no rule uncapped, so this regime loads.
        _law_regime(
            term_multipliers=[],
            credit_rates=[
                CreditRateRule(
                    name="stat_time",
                    description="Stat time for every offense",
                    when=None,
                    rate=20.0,
                    per_unit=1,
                    unit=CreditRateUnit.MONTH,
                    rounding=CreditRounding.DOWN,
                    applies_to=_MAX_AND_MIN_TERMS,
                    statute=None,
                )
            ],
            credit_caps=[
                CreditCapRule(
                    name="category_e_credit_cap",
                    description="Credits against the min term are capped for category E",
                    when=_CATEGORY_E,
                    max_credit_days="sentence_length_days * 0.5",
                    binds=frozenset({TermType.MIN_TERM}),
                    statute=None,
                )
            ],
            projected_dates={},
        )

    def test_unconditional_credit_cap_before_others(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has rule \[credit_cap\] in credit_caps "
            r"with no when conditions, so the rules after it never apply\. Move it "
            r"to the end of credit_caps\.$",
        ):
            _law_regime(
                term_multipliers=[],
                credit_rates=[
                    CreditRateRule(
                        name="stat_time",
                        description="Stat time for every offense",
                        when=None,
                        rate=20.0,
                        per_unit=1,
                        unit=CreditRateUnit.MONTH,
                        rounding=CreditRounding.DOWN,
                        applies_to=_MAX_AND_MIN_TERMS,
                        statute=None,
                    )
                ],
                credit_caps=[
                    CreditCapRule(
                        name="credit_cap",
                        description="Credits against the min term are capped at half the term",
                        when=None,
                        max_credit_days="sentence_length_days * 0.5",
                        binds=frozenset({TermType.MIN_TERM}),
                        statute=None,
                    ),
                    CreditCapRule(
                        name="category_e_credit_cap",
                        description="Credits against the min term are capped for category E",
                        when=_CATEGORY_E,
                        max_credit_days="sentence_length_days * 0.25",
                        binds=frozenset({TermType.MIN_TERM}),
                        statute=None,
                    ),
                ],
                projected_dates={},
            )

    def test_term_multiplier_with_repeated_term(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Term multiplier \[standard_term_reduction\] lists the terms "
            r"\['min_term'\] more than once in applies_to\. List each term once, "
            r"and combine its conditions with any_of or all_of\.$",
        ):
            TermMultiplierRule(
                name="standard_term_reduction",
                description="35% reduction for every offense",
                when=None,
                multiplier=0.65,
                applies_to=[
                    ReductionTarget(term=TermType.MAX_TERM, when=None),
                    ReductionTarget(term=TermType.MIN_TERM, when=_CATEGORY_E),
                    ReductionTarget(term=TermType.MIN_TERM, when=None),
                ],
                statute=None,
            )

    def test_credit_rate_with_repeated_term(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Credit rate \[stat_time\] lists the terms \['max_term'\] more than "
            r"once in applies_to\. List each term once, and combine its conditions "
            r"with any_of or all_of\.$",
        ):
            CreditRateRule(
                name="stat_time",
                description="Stat time for every offense",
                when=None,
                rate=20.0,
                per_unit=1,
                unit=CreditRateUnit.MONTH,
                rounding=CreditRounding.DOWN,
                applies_to=[
                    ReductionTarget(term=TermType.MAX_TERM, when=None),
                    ReductionTarget(term=TermType.MAX_TERM, when=_CATEGORY_E),
                ],
                statute=None,
            )

    def test_duplicate_rule_names(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has duplicate rule names: "
            r"\['parole_eligibility_date'\]\.$",
        ):
            _law_regime(
                term_multipliers=[
                    TermMultiplierRule(
                        name="parole_eligibility_date",
                        description="Eligible once the adjusted min term is served",
                        when=None,
                        multiplier=0.65,
                        applies_to=_MAX_AND_MIN_TERMS,
                        statute=None,
                    )
                ],
                credit_rates=[],
                credit_caps=[],
                projected_dates={
                    "parole_eligibility_date": [
                        _date_rule(
                            name="parole_eligibility_date",
                            formula="earliest_start_date + adjusted_min_days",
                            floor=None,
                        )
                    ]
                },
            )

    def test_formula_with_unknown_name(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Rule \[parole_eligibility_date\] uses \['adjusted_minimum_days'\] in "
            r"its formula, which are neither calculation values, projected dates, "
            r"nor projected durations\. Available names: \['adjusted_max_days', ",
        ):
            _law_regime(
                term_multipliers=[],
                credit_rates=[],
                credit_caps=[],
                projected_dates={
                    "parole_eligibility_date": [
                        _date_rule(
                            name="parole_eligibility_date",
                            formula="earliest_start_date + adjusted_minimum_days",
                            floor=None,
                        )
                    ]
                },
            )

    def test_formula_with_duration_function(self) -> None:
        regime = _law_regime(
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            projected_dates={
                "mandatory_parole_release_date": [
                    _date_rule(
                        name="mandatory_parole_release_date",
                        formula="projected_expiration_date - months(12)",
                        floor=None,
                    )
                ],
                "projected_expiration_date": [
                    _date_rule(
                        name="projected_expiration_date",
                        formula="earliest_start_date + adjusted_max_days",
                        floor=None,
                    )
                ],
            },
        )

        self.assertEqual(
            ["projected_expiration_date", "mandatory_parole_release_date"],
            regime.projected_date_evaluation_order,
        )

    def test_malformed_formula(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Expression \[earliest_start_date \+\] in rule "
            r"\[parole_eligibility_date\] is not valid syntax\.$",
        ):
            _law_regime(
                term_multipliers=[],
                credit_rates=[],
                credit_caps=[],
                projected_dates={
                    "parole_eligibility_date": [
                        _date_rule(
                            name="parole_eligibility_date",
                            formula="earliest_start_date +",
                            floor=None,
                        )
                    ]
                },
            )

    def test_formula_with_unsupported_syntax(self) -> None:
        # start_date.year is the unsupported syntax that raises
        with self.assertRaisesRegex(
            ValueError,
            r"^Expression \[earliest_start_date\.year \+ adjusted_min_days\] in rule "
            r"\[parole_eligibility_date\] uses unsupported syntax \[Attribute\]\. "
            r"Expressions can use numbers, variable names, parentheses, unary minus, "
            r"the operators \+, -, \*, /, and //, the duration functions years\(n\) and "
            r"months\(n\), and the functions floor\(x\), "
            r"ceil\(x\), round\(x\), max\(a, b\), and min\(a, b\)\.$",
        ):
            _law_regime(
                term_multipliers=[],
                credit_rates=[],
                credit_caps=[],
                projected_dates={
                    "parole_eligibility_date": [
                        _date_rule(
                            name="parole_eligibility_date",
                            formula="earliest_start_date.year + adjusted_min_days",
                            floor=None,
                        )
                    ]
                },
            )

    def test_floor_on_own_date(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Rule \[release_date\] has a floor on its own date \[release_date\]\. "
            r"A floor must be a different date\.$",
        ):
            _law_regime(
                term_multipliers=[],
                credit_rates=[],
                credit_caps=[],
                projected_dates={
                    "release_date": [
                        _date_rule(
                            name="release_date",
                            formula="earliest_start_date + adjusted_max_days",
                            floor=DateFloor(date="release_date", when=None),
                        )
                    ]
                },
            )

    def test_floor_on_value_that_is_not_a_date(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Rule \[release_date\] has a floor on \[adjusted_min_days\], which is "
            r"not a date\. Available dates: "
            r"\['aggregate_with_latest_ped_start_date', 'earliest_start_date', "
            r"'max_ped', 'release_date'\]\.$",
        ):
            _law_regime(
                term_multipliers=[],
                credit_rates=[],
                credit_caps=[],
                projected_dates={
                    "release_date": [
                        _date_rule(
                            name="release_date",
                            formula="earliest_start_date + adjusted_max_days",
                            floor=DateFloor(date="adjusted_min_days", when=None),
                        )
                    ]
                },
            )

    def test_formula_on_own_date(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has projected dates that depend on each "
            r"other in a cycle, where each date's formula, floor, or conditions use "
            r"the next: \[release_date -> release_date\]\. Change the formulas, "
            r"floors, or conditions so no date depends on itself\.$",
        ):
            _law_regime(
                term_multipliers=[],
                credit_rates=[],
                credit_caps=[],
                projected_dates={
                    "release_date": [
                        _date_rule(
                            name="release_date",
                            formula="release_date + 1",
                            floor=None,
                        )
                    ]
                },
            )

    def test_condition_on_own_date(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has projected dates that depend on each "
            r"other in a cycle, where each date's formula, floor, or conditions use "
            r"the next: \[release_date -> release_date\]\. Change the formulas, "
            r"floors, or conditions so no date depends on itself\.$",
        ):
            _law_regime(
                term_multipliers=[],
                credit_rates=[],
                credit_caps=[],
                projected_dates={
                    "release_date": [
                        DateFormulaRule(
                            name="release_date",
                            description="Release once the adjusted max term is served",
                            when=ProjectedDateCondition(
                                values_condition=FieldCondition(
                                    field="max_ped",
                                    operator=ConditionOperator.BEFORE,
                                    value=DateReference(
                                        name="release_date", days_offset=0
                                    ),
                                ),
                                sentence_condition=None,
                            ),
                            formula="earliest_start_date + adjusted_max_days",
                            floor=None,
                            release_day_shift=ReleaseDayShiftDirection.NONE,
                            statute=None,
                        )
                    ]
                },
            )

    def test_formulas_in_a_cycle(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has projected dates that depend on each "
            r"other in a cycle, where each date's formula, floor, or conditions use "
            r"the next: \[release_date -> parole_eligibility_date -> release_date\]\. "
            r"Change the formulas, floors, or conditions so no date depends on "
            r"itself\.$",
        ):
            _law_regime(
                term_multipliers=[],
                credit_rates=[],
                credit_caps=[],
                projected_dates={
                    "release_date": [
                        _date_rule(
                            name="release_date",
                            formula="parole_eligibility_date + 365",
                            floor=None,
                        )
                    ],
                    "parole_eligibility_date": [
                        _date_rule(
                            name="parole_eligibility_date",
                            formula="release_date - 365",
                            floor=None,
                        )
                    ],
                },
            )

    def test_floor_in_a_cycle(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has projected dates that depend on each "
            r"other in a cycle, where each date's formula, floor, or conditions use "
            r"the next: \[release_date -> parole_eligibility_date -> release_date\]\. "
            r"Change the formulas, floors, or conditions so no date depends on "
            r"itself\.$",
        ):
            _law_regime(
                term_multipliers=[],
                credit_rates=[],
                credit_caps=[],
                projected_dates={
                    "release_date": [
                        _date_rule(
                            name="release_date",
                            formula="parole_eligibility_date + 365",
                            floor=None,
                        )
                    ],
                    "parole_eligibility_date": [
                        _date_rule(
                            name="parole_eligibility_date",
                            formula="earliest_start_date + adjusted_min_days",
                            floor=DateFloor(date="release_date", when=None),
                        )
                    ],
                },
            )

    def test_projected_date_named_like_calculation_value(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has a projected date named "
            r"\[earliest_start_date\], "
            r"which is already the name of a calculation value\. Rename the "
            r"projected date\.$",
        ):
            _law_regime(
                term_multipliers=[],
                credit_rates=[],
                credit_caps=[],
                projected_dates={
                    "earliest_start_date": [
                        _date_rule(
                            name="earliest_start_date",
                            formula="earliest_start_date + 1",
                            floor=None,
                        )
                    ]
                },
            )


def _condition_slot_paths(attrs_class: type, *, path: str) -> set[str]:
    """Returns the path to every attribute reachable from attrs_class that can
    hold a Condition, e.g. "term_multipliers[].applies_to[].when". [] marks a
    step into a list's elements or a dict's values."""
    field_types = typing.get_type_hints(attrs_class)
    return {
        slot_path
        for field in attr.fields(attrs_class)
        for slot_path in _condition_slot_paths_in_type(
            field_types[field.name],
            path=f"{path}.{field.name}" if path else field.name,
        )
    }


def _condition_slot_paths_in_type(field_type: Any, *, path: str) -> set[str]:
    """Returns the paths to the Condition slots in a value of field_type found at
    path."""
    origin = typing.get_origin(field_type)
    if origin in (types.UnionType, typing.Union):
        return {
            slot_path
            for member_type in typing.get_args(field_type)
            for slot_path in _condition_slot_paths_in_type(member_type, path=path)
        }
    if origin in (list, dict, frozenset):
        return _condition_slot_paths_in_type(
            typing.get_args(field_type)[-1], path=f"{path}[]"
        )
    if field_type in (FieldCondition, AllOf, AnyOf):
        return {path}
    if attr.has(field_type):
        return _condition_slot_paths(field_type, path=path)
    return set()


class TestPersonConditionFieldNames(unittest.TestCase):
    """Tests for LawRegime.person_condition_field_names."""

    def test_projected_date_rule_and_floor_conditions(self) -> None:
        """Person fields from a rule's when and its floor's when are listed;
        calculation values and sentence fields are not."""
        regime = _law_regime(
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            projected_dates={
                "expiration_date": [
                    _date_rule(
                        name="expiration_date",
                        formula="earliest_start_date + adjusted_max_days",
                        floor=None,
                    )
                ],
                "release_date": [
                    DateFormulaRule(
                        name="release_date",
                        description="Release 90 days early for an eligible person",
                        when=ProjectedDateCondition(
                            values_condition=AllOf(
                                conditions=[
                                    FieldCondition(
                                        field="unadjusted_max_years",
                                        operator=ConditionOperator.GREATER_THAN_OR_EQUAL,
                                        value=3,
                                    ),
                                    FieldCondition(
                                        field="is_temporary_release_eligible",
                                        operator=ConditionOperator.EQUALS,
                                        value=True,
                                    ),
                                ]
                            ),
                            sentence_condition=FieldCondition(
                                field="offense_group",
                                operator=ConditionOperator.EQUALS,
                                value=NevadaOffenseGroup.VIOLENCE,
                            ),
                        ),
                        formula="expiration_date - 90",
                        floor=DateFloor(
                            date="expiration_date",
                            when=ProjectedDateCondition(
                                values_condition=FieldCondition(
                                    field="has_immigration_detainer",
                                    operator=ConditionOperator.EQUALS,
                                    value=True,
                                ),
                                sentence_condition=None,
                            ),
                        ),
                        release_day_shift=ReleaseDayShiftDirection.NONE,
                        statute=None,
                    )
                ],
            },
        )

        self.assertEqual(
            ["has_immigration_detainer", "is_temporary_release_eligible"],
            regime.person_condition_field_names,
        )
        self.assertEqual(["offense_group"], regime.sentence_condition_field_names)

    def test_compared_projected_dates_are_left_out(self) -> None:
        regime = _law_regime(
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            projected_dates={
                "expiration_date": [
                    _date_rule(
                        name="expiration_date",
                        formula="earliest_start_date + adjusted_max_days",
                        floor=None,
                    )
                ],
                "release_date": [
                    DateFormulaRule(
                        name="release_date",
                        description="Release 90 days early for an eligible person "
                        "whose parole eligibility comes a year before expiration",
                        when=ProjectedDateCondition(
                            values_condition=AllOf(
                                conditions=[
                                    FieldCondition(
                                        field="max_ped",
                                        operator=ConditionOperator.BEFORE,
                                        value=DateReference(
                                            name="expiration_date", days_offset=-365
                                        ),
                                    ),
                                    FieldCondition(
                                        field="is_temporary_release_eligible",
                                        operator=ConditionOperator.EQUALS,
                                        value=True,
                                    ),
                                ]
                            ),
                            sentence_condition=None,
                        ),
                        formula="expiration_date - 90",
                        floor=None,
                        release_day_shift=ReleaseDayShiftDirection.NONE,
                        statute=None,
                    )
                ],
            },
        )

        self.assertEqual(
            ["is_temporary_release_eligible"], regime.person_condition_field_names
        )


class TestSentenceConditionFieldNames(unittest.TestCase):
    """Tests for LawRegime.sentence_condition_field_names."""

    def test_term_multiplier_and_projected_date_conditions(self) -> None:
        regime = _law_regime(
            term_multipliers=[
                TermMultiplierRule(
                    name="violent_term_reduction",
                    description="15% reduction of violent offenses' terms",
                    when=FieldCondition(
                        field="offense_group",
                        operator=ConditionOperator.EQUALS,
                        value=NevadaOffenseGroup.VIOLENCE,
                    ),
                    multiplier=0.85,
                    applies_to=[
                        ReductionTarget(term=TermType.MAX_TERM, when=None),
                        ReductionTarget(
                            term=TermType.MIN_TERM,
                            when=FieldCondition(
                                field="offense_category",
                                operator=ConditionOperator.NOT_IN,
                                value=[NevadaOffenseCategory.CATEGORY_A],
                            ),
                        ),
                    ],
                    statute=None,
                ),
                TermMultiplierRule(
                    name="standard_term_reduction",
                    description="35% reduction of every other offense's terms",
                    when=None,
                    multiplier=0.65,
                    applies_to=_MAX_AND_MIN_TERMS,
                    statute=None,
                ),
            ],
            credit_rates=[],
            credit_caps=[],
            projected_dates={
                "parole_eligibility_date": [
                    DateFormulaRule(
                        name="parole_eligibility_date",
                        description="Eligible once the min term is served",
                        when=ProjectedDateCondition(
                            values_condition=None,
                            sentence_condition=FieldCondition(
                                field="offense_id",
                                operator=ConditionOperator.NOT_IN,
                                value=[1576],
                            ),
                        ),
                        formula="earliest_start_date + adjusted_min_days",
                        floor=DateFloor(
                            date="earliest_start_date",
                            when=ProjectedDateCondition(
                                values_condition=None,
                                sentence_condition=FieldCondition(
                                    field="qualified_for_enhanced_good_time",
                                    operator=ConditionOperator.EQUALS,
                                    value=True,
                                ),
                            ),
                        ),
                        release_day_shift=ReleaseDayShiftDirection.NONE,
                        statute=None,
                    )
                ]
            },
        )

        self.assertEqual(
            [
                "offense_category",
                "offense_group",
                "offense_id",
                "qualified_for_enhanced_good_time",
            ],
            regime.sentence_condition_field_names,
        )

    def test_credit_rate_and_cap_conditions(self) -> None:
        regime = _law_regime(
            term_multipliers=[],
            credit_rates=[
                CreditRateRule(
                    name="work_time",
                    description="Work time off both terms of a nonviolent offense",
                    when=FieldCondition(
                        field="qualified_for_enhanced_good_time",
                        operator=ConditionOperator.EQUALS,
                        value=True,
                    ),
                    rate=30.0,
                    per_unit=1,
                    unit=CreditRateUnit.MONTH,
                    rounding=CreditRounding.DOWN,
                    applies_to=[
                        ReductionTarget(term=TermType.MAX_TERM, when=None),
                        ReductionTarget(
                            term=TermType.MIN_TERM,
                            when=FieldCondition(
                                field="offense_group",
                                operator=ConditionOperator.NOT_EQUALS,
                                value=NevadaOffenseGroup.VIOLENCE,
                            ),
                        ),
                    ],
                    statute=None,
                ),
                CreditRateRule(
                    name="stat_time",
                    description="Stat time off both terms of every other offense",
                    when=None,
                    rate=20.0,
                    per_unit=1,
                    unit=CreditRateUnit.MONTH,
                    rounding=CreditRounding.DOWN,
                    applies_to=_MAX_AND_MIN_TERMS,
                    statute=None,
                ),
            ],
            credit_caps=[
                CreditCapRule(
                    name="category_e_credit_cap",
                    description="Credits on a Category E min term are capped",
                    when=_CATEGORY_E,
                    max_credit_days="sentence_length_days * 0.5",
                    binds=frozenset({TermType.MIN_TERM}),
                    statute=None,
                )
            ],
            projected_dates={},
        )

        self.assertEqual(
            [
                "offense_category",
                "offense_group",
                "qualified_for_enhanced_good_time",
            ],
            regime.sentence_condition_field_names,
        )

    def test_every_condition_slot_is_known(self) -> None:
        """Exists to fail when someone adds a rule type or a condition slot to
        LawRegime, so that they also make sentence_condition_field_names read it.
        A slot that property misses lets a sentence with no value for the field
        get past check_sentence_fields and fail with a 500 instead of a 400.

        To fix a failure, add the new slot to sentence_condition_field_names, cover
        it in one of the tests above, then add its path here."""
        self.assertEqual(
            {
                "term_multipliers[].when",
                "term_multipliers[].applies_to[].when",
                "credit_rates[].when",
                "earning_delays[].when",
                "credit_rates[].applies_to[].when",
                "credit_caps[].when",
                "earned_credits[].when",
                "earned_credits[].applies_to_terms[].when",
                # A projected date condition's values_condition reads calculation
                # values, not sentence fields, so sentence_condition_field_names
                # leaves the two values_condition paths out.
                "projected_dates[][].when.values_condition",
                "projected_dates[][].when.sentence_condition",
                "projected_dates[][].floor.when.values_condition",
                "projected_dates[][].floor.when.sentence_condition",
            },
            _condition_slot_paths(LawRegime, path=""),
        )

    def test_regime_without_conditions(self) -> None:
        regime = _law_regime(
            term_multipliers=[
                TermMultiplierRule(
                    name="standard_term_reduction",
                    description="35% reduction of every offense's terms",
                    when=None,
                    multiplier=0.65,
                    applies_to=_MAX_AND_MIN_TERMS,
                    statute=None,
                )
            ],
            credit_rates=[],
            credit_caps=[],
            projected_dates={},
        )

        self.assertEqual([], regime.sentence_condition_field_names)


class TestProjectedDateEvaluationOrder(unittest.TestCase):
    """Tests for LawRegime.projected_date_evaluation_order."""

    def test_dates_come_after_the_dates_they_use(self) -> None:
        regime = _law_regime(
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            projected_dates={
                "mandatory_release_date": [
                    _date_rule(
                        name="mandatory_release_date",
                        formula="release_date - 365",
                        floor=None,
                    )
                ],
                "release_date": [
                    _date_rule(
                        name="release_date",
                        formula="earliest_start_date + adjusted_max_days",
                        floor=DateFloor(date="parole_eligibility_date", when=None),
                    )
                ],
                "parole_eligibility_date": [
                    _date_rule(
                        name="parole_eligibility_date",
                        formula="earliest_start_date + adjusted_min_days",
                        floor=None,
                    )
                ],
            },
        )

        self.assertEqual(
            ["parole_eligibility_date", "release_date", "mandatory_release_date"],
            regime.projected_date_evaluation_order,
        )

    def test_dates_come_after_the_dates_their_conditions_compare(self) -> None:
        regime = _law_regime(
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            projected_dates={
                "release_date": [
                    DateFormulaRule(
                        name="release_date",
                        description="Release 90 days early when parole eligibility "
                        "comes a year before expiration",
                        when=ProjectedDateCondition(
                            values_condition=FieldCondition(
                                field="max_ped",
                                operator=ConditionOperator.BEFORE,
                                value=DateReference(
                                    name="expiration_date", days_offset=-365
                                ),
                            ),
                            sentence_condition=None,
                        ),
                        formula="earliest_start_date + adjusted_max_days - 90",
                        floor=None,
                        release_day_shift=ReleaseDayShiftDirection.NONE,
                        statute=None,
                    )
                ],
                "expiration_date": [
                    _date_rule(
                        name="expiration_date",
                        formula="earliest_start_date + unadjusted_max_days",
                        floor=None,
                    )
                ],
            },
        )

        self.assertEqual(
            ["expiration_date", "release_date"],
            regime.projected_date_evaluation_order,
        )


class TestProjectedDurations(unittest.TestCase):
    """Tests for the validation of a regime's projected durations."""

    _TABLE = [30, 60, 91, 121, 152, 182, 213, 243, 273, 304, 334, 365]

    def _rule(
        self, *, whole_months: bool, round_up_at_days: int | None
    ) -> DurationRule:
        return DurationRule(
            name="one_seventh",
            description="One seventh of the term",
            of=DurationTermSource.UNADJUSTED_MAX_TERM,
            divisor=7,
            whole_months=whole_months,
            round_up_at_days=round_up_at_days,
            minimum_months=None,
            statute=None,
        )

    def _regime(
        self,
        *,
        months_to_days: list[int] | None,
        projected_durations: dict[str, DurationRule],
        projected_dates: dict[str, list[DateFormulaRule]],
    ) -> LawRegime:
        return LawRegime(
            name="TEST_REGIME",
            description="Test regime",
            effective_date=date(2020, 1, 1),
            use_calendar_term_conversion=True,
            days_per_month=30.0,
            days_per_year=365.0,
            months_to_days=months_to_days,
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            earned_credits=[],
            earning_stops=None,
            earning_delays=[],
            projected_dates=projected_dates,
            projected_durations=projected_durations,
        )

    def test_whole_month_keys_without_whole_months_are_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Duration rule \[one_seventh\] sets \['round_up_at_days'\], which only "
            r"apply to a duration kept in whole months, but keeps the days\. Set "
            r"whole_months or remove them\.$",
        ):
            self._rule(whole_months=False, round_up_at_days=16)

    def test_duration_without_a_months_table_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has projected durations, which turn the "
            r"leftover months of a divided term into days by the months_to_days "
            r"table, but no table\. Add months_to_days\.$",
        ):
            self._regime(
                months_to_days=None,
                projected_durations={
                    "community_supervision_term": self._rule(
                        whole_months=True, round_up_at_days=None
                    )
                },
                projected_dates={},
            )

    def test_table_with_calendar_conversion_is_allowed_for_a_duration(self) -> None:
        regime = self._regime(
            months_to_days=self._TABLE,
            projected_durations={
                "community_supervision_term": self._rule(
                    whole_months=True, round_up_at_days=None
                )
            },
            projected_dates={},
        )

        self.assertEqual(self._TABLE, regime.months_to_days)

    def test_duration_named_like_a_date_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has a projected duration named "
            r"\[release_date\], which is already the name of a calculation value or "
            r"a projected date\. Rename the projected duration\.$",
        ):
            self._regime(
                months_to_days=self._TABLE,
                projected_durations={
                    "release_date": self._rule(whole_months=True, round_up_at_days=None)
                },
                projected_dates={
                    "release_date": [
                        _date_rule(
                            name="release_date",
                            formula="earliest_start_date + adjusted_max_days",
                            floor=None,
                        )
                    ]
                },
            )


class TestRuleValidation(unittest.TestCase):
    """Tests for the validation on individual rules."""

    def test_cap_that_binds_no_terms(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Credit cap \[credit_cap\] binds no terms\. List one or more of "
            r"\['min_term', 'max_term'\] in binds\.$",
        ):
            CreditCapRule(
                name="credit_cap",
                description="Credits against the min term are capped at half the term",
                when=None,
                max_credit_days="sentence_length_days * 0.5",
                binds=frozenset(),
                statute=None,
            )

    def test_cap_with_unknown_variable(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Credit cap \[credit_cap\] uses \['term_days'\] in max_credit_days, "
            r"but it can only use \[sentence_length_days\]\.$",
        ):
            CreditCapRule(
                name="credit_cap",
                description="Credits against the min term are capped at half the term",
                when=None,
                max_credit_days="term_days * 0.5",
                binds=frozenset({TermType.MIN_TERM}),
                statute=None,
            )

    def test_cap_with_unsupported_syntax(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Expression \[abs\(sentence_length_days\)\] in rule "
            r"\[credit_cap\] calls \[abs\], but the only functions are "
            r"\['years', 'months', 'floor', 'ceil', 'round', 'max', 'min'\]\.$",
        ):
            CreditCapRule(
                name="credit_cap",
                description="Credits against the min term are capped at a year",
                when=None,
                max_credit_days="abs(sentence_length_days)",
                binds=frozenset({TermType.MIN_TERM}),
                statute=None,
            )


class TestExpressionVariableNames(unittest.TestCase):
    """Tests for expression_variable_names."""

    def test_supported_syntax(self) -> None:
        self.assertEqual(
            {"adjusted_max_days", "jail_credit_days"},
            expression_variable_names(
                expression="-(adjusted_max_days - jail_credit_days) * 0.58 / 2 // 1",
                rule_name="test_rule",
            ),
        )

    def test_duration_function(self) -> None:
        self.assertEqual(
            {"projected_expiration_date"},
            expression_variable_names(
                expression="projected_expiration_date - months(12)",
                rule_name="test_rule",
            ),
        )

    def test_duration_function_with_variable_argument(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Expression \[earliest_start_date \+ years\(unadjusted_max_years\)\] "
            r"in rule \[test_rule\] calls \[years\(unadjusted_max_years\)\], "
            r"but years\(\) takes one whole number, e\.g\. years\(12\)\.$",
        ):
            expression_variable_names(
                expression="earliest_start_date + years(unadjusted_max_years)",
                rule_name="test_rule",
            )

    def test_attribute(self) -> None:
        # start_date.year is the unsupported syntax that raises
        with self.assertRaisesRegex(
            ValueError,
            r"^Expression \[earliest_start_date\.year \+ 1\] in rule \[test_rule\] "
            r"uses unsupported syntax \[Attribute\]\. "
            r"Expressions can use numbers, variable names, parentheses, unary minus, "
            r"the operators \+, -, \*, /, and //, the duration functions years\(n\) and "
            r"months\(n\), and the functions floor\(x\), "
            r"ceil\(x\), round\(x\), max\(a, b\), and min\(a, b\)\.$",
        ):
            expression_variable_names(
                expression="earliest_start_date.year + 1", rule_name="test_rule"
            )

    def test_unsupported_operator(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Expression \[adjusted_max_days \*\* 2\] in rule \[test_rule\] uses "
            r"unsupported syntax \[Pow\]\. "
            r"Expressions can use numbers, variable names, parentheses, unary minus, "
            r"the operators \+, -, \*, /, and //, the duration functions years\(n\) and "
            r"months\(n\), and the functions floor\(x\), "
            r"ceil\(x\), round\(x\), max\(a, b\), and min\(a, b\)\.$",
        ):
            expression_variable_names(
                expression="adjusted_max_days ** 2", rule_name="test_rule"
            )

    def test_comparison(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Expression \[adjusted_max_days > 1094\] in rule \[test_rule\] uses "
            r"unsupported syntax \[Compare\]\. "
            r"Expressions can use numbers, variable names, parentheses, unary minus, "
            r"the operators \+, -, \*, /, and //, the duration functions years\(n\) and "
            r"months\(n\), and the functions floor\(x\), "
            r"ceil\(x\), round\(x\), max\(a, b\), and min\(a, b\)\.$",
        ):
            expression_variable_names(
                expression="adjusted_max_days > 1094", rule_name="test_rule"
            )

    def test_string_constant(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Expression \['2020-01-01'\] in rule \[test_rule\] has constant "
            r"\['2020-01-01'\]; only numeric constants are supported\.$",
        ):
            expression_variable_names(expression="'2020-01-01'", rule_name="test_rule")

    def test_boolean_constant(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Expression \[adjusted_max_days \* True\] in rule \[test_rule\] has "
            r"constant \[True\]; only numeric constants are supported\.$",
        ):
            expression_variable_names(
                expression="adjusted_max_days * True", rule_name="test_rule"
            )

    def test_infinite_constant(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Expression \[adjusted_max_days \* 1e999\] in rule \[test_rule\] has "
            r"constant \[inf\], but expressions only support finite numbers\.$",
        ):
            expression_variable_names(
                expression="adjusted_max_days * 1e999", rule_name="test_rule"
            )

    def test_huge_integer_constant(self) -> None:
        # An integer too large to convert to a float is a valid constant and must
        # not raise OverflowError at load.
        self.assertEqual(
            {"adjusted_max_days"},
            expression_variable_names(
                expression=f"adjusted_max_days * {'9' * 400}", rule_name="test_rule"
            ),
        )


# A projected date that counts the max term by the regime's months_to_days
# table, as a state's day-count chart does.
_CHART_DATE_RULE = DateFormulaRule(
    name="chart_date",
    description="The max term by the chart",
    when=None,
    formula="earliest_start_date + round(unadjusted_max_days_by_table * 0.85)",
    floor=None,
    release_day_shift=ReleaseDayShiftDirection.NONE,
    statute=None,
)


class TestMonthsToDays(unittest.TestCase):
    """Tests for a regime's months_to_days table."""

    _TABLE = [30, 60, 91, 121, 152, 182, 213, 243, 273, 304, 334, 365]

    def _regime(
        self, *, months_to_days: list[int] | None, use_calendar_term_conversion: bool
    ) -> LawRegime:
        return LawRegime(
            name="TEST_REGIME",
            description="Test regime",
            effective_date=date(2020, 1, 1),
            use_calendar_term_conversion=use_calendar_term_conversion,
            days_per_month=30.0,
            days_per_year=365.0,
            months_to_days=months_to_days,
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            earned_credits=[],
            earning_stops=None,
            projected_durations={},
            earning_delays=[],
            projected_dates={},
        )

    def test_earning_stops_without_credit_rates_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has earning_stops but no credit_rates, so "
            r"there are no credits to stop\. Add credit_rates or remove "
            r"earning_stops\.$",
        ):
            attr.evolve(
                self._regime(months_to_days=None, use_calendar_term_conversion=True),
                earning_stops=EarningStopsRule(
                    kinds=frozenset({ArizonaEarningStopKind.PAROLE_CLASS_III})
                ),
            )

    def test_earning_delays_without_credit_rates_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has earning_delays but no credit_rates, "
            r"so there are no credits to delay\. Add credit_rates or remove "
            r"earning_delays\.$",
        ):
            attr.evolve(
                self._regime(months_to_days=None, use_calendar_term_conversion=True),
                earning_delays=[
                    EarningDelayRule(
                        name="quarter_minimum",
                        description="Credits start after a wait",
                        when=None,
                        earning_starts="sentence_start_date + sentence_length_days / 8",
                        statute=None,
                    )
                ],
            )

    def test_earning_delay_with_unknown_variable_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Earning delay \[quarter_minimum\] uses \['jail_credit_days'\] in "
            r"earning_starts, but it can only use \[sentence_start_date\] and "
            r"\[sentence_length_days\]\.$",
        ):
            EarningDelayRule(
                name="quarter_minimum",
                description="Credits start after a wait",
                when=None,
                earning_starts="sentence_start_date + jail_credit_days",
                statute=None,
            )

    def test_earning_stops_with_no_kinds_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^earning_stops lists no kinds of stops\. List one or more in its kinds "
            r"field in the YAML\.$",
        ):
            EarningStopsRule(kinds=frozenset())

    def test_table_with_flat_conversion(self) -> None:
        regime = self._regime(
            months_to_days=self._TABLE, use_calendar_term_conversion=False
        )
        self.assertEqual(self._TABLE, regime.months_to_days)

    def test_table_with_calendar_conversion_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has a months_to_days table, but "
            r"use_calendar_term_conversion is on, so terms convert by the calendar, "
            r"and no projected duration or date reads the table, so it is never "
            r"read\. Remove one of them\.$",
        ):
            self._regime(months_to_days=self._TABLE, use_calendar_term_conversion=True)

    def test_table_with_calendar_conversion_read_by_a_date(self) -> None:
        """A projected date that counts the max term by the table keeps the
        table beside calendar conversion, as a projected duration does."""
        regime = attr.evolve(
            self._regime(
                months_to_days=self._TABLE, use_calendar_term_conversion=False
            ),
            use_calendar_term_conversion=True,
            projected_dates={"chart_date": [_CHART_DATE_RULE]},
        )
        self.assertEqual(self._TABLE, regime.months_to_days)

    def test_date_reading_the_table_without_one_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has a projected date that reads "
            r"\[unadjusted_max_days_by_table\], which counts the max term by the "
            r"months_to_days table, but no table\. Add months_to_days\.$",
        ):
            attr.evolve(
                self._regime(months_to_days=None, use_calendar_term_conversion=True),
                projected_dates={"chart_date": [_CHART_DATE_RULE]},
            )

    def test_table_with_eleven_entries_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Law regime \[TEST_REGIME\] has months_to_days \[30, 60, 91, 121, 152, "
            r"182, 213, 243, 273, 304, 334\], but the table must give the days in 1 "
            r"through 12 months, each more than the last\.$",
        ):
            self._regime(
                months_to_days=self._TABLE[:11], use_calendar_term_conversion=False
            )

    def test_table_that_does_not_increase_is_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, r"each more than the last\.$"):
            self._regime(
                months_to_days=[*self._TABLE[:6], 182, *self._TABLE[7:]],
                use_calendar_term_conversion=False,
            )


class TestExpressionFunctionCalls(unittest.TestCase):
    """Tests for how expression_variable_names checks function calls."""

    def test_function_arguments_are_variables(self) -> None:
        self.assertEqual(
            {"adjusted_min_days", "jail_credit_days"},
            expression_variable_names(
                expression="max(adjusted_min_days, jail_credit_days) + ceil(1 / 2)",
                rule_name="test_rule",
            ),
        )

    def test_wrong_number_of_arguments(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Expression \[min\(adjusted_min_days\)\] in rule \[test_rule\] calls "
            r"\[min\(adjusted_min_days\)\], but min\(\) takes 2 arguments, "
            r"e\.g\. min\(a, b\)\.$",
        ):
            expression_variable_names(
                expression="min(adjusted_min_days)", rule_name="test_rule"
            )

    def test_keyword_argument(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Expression \[floor\(x=1\)\] in rule \[test_rule\] calls "
            r"\[floor\(x=1\)\], but floor\(\) takes 1 argument, e\.g\. floor\(x\)\.$",
        ):
            expression_variable_names(expression="floor(x=1)", rule_name="test_rule")


if __name__ == "__main__":
    unittest.main()
