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
"""Tests for recidiviz/sentence_calculator/engine/date_formulas.py."""

import unittest
from datetime import date, timedelta
from unittest import mock

import attr

from recidiviz.common import attr_validators
from recidiviz.sentence_calculator.engine.date_formulas import (
    DateCalculationContext,
    evaluate_date_formulas,
)
from recidiviz.sentence_calculator.models.conditions import (
    AllOf,
    ConditionOperator,
    DateReference,
    FieldCondition,
)
from recidiviz.sentence_calculator.models.inputs import (
    Person,
    Sentence,
    SentenceStatus,
    Term,
)
from recidiviz.sentence_calculator.models.rules import (
    DateFloor,
    DateFormulaRule,
    DurationRule,
    DurationTermSource,
    LawRegime,
    ProjectedDateCondition,
    ReleaseDayShiftDirection,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaOffenseCategory,
    NevadaOffenseGroup,
    NevadaSentence,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue

_VIOLENT_SENTENCE = NevadaSentence(  # pylint: disable=abstract-class-instantiated
    sentence_id="S1",
    offense_id=9999,
    status=SentenceStatus.ACTIVE,
    min_term=Term(years=1),
    max_term=Term(years=2),
    offense_category=NevadaOffenseCategory.CATEGORY_C,
    offense_group=NevadaOffenseGroup.VIOLENCE,
)

_NON_VIOLENT_SENTENCE = attr.evolve(
    _VIOLENT_SENTENCE, offense_group=NevadaOffenseGroup.PROPERTY
)

_EARLIEST_START_DATE = TrackedValue.input(date(2025, 1, 1), "earliest_start_date")
_ADJUSTED_MIN_DAYS = TrackedValue.input(474, "adjusted_min_days")
_ADJUSTED_MAX_DAYS = TrackedValue.input(1186, "adjusted_max_days")


@attr.define(frozen=True, kw_only=True)
class _PersonWithEligibility(Person):
    """A person with one flag, for conditions that compare the person's fields."""

    is_release_eligible: bool = attr.ib(validator=attr_validators.is_bool)


_INELIGIBLE_PERSON = _PersonWithEligibility(is_release_eligible=False)


def _context(
    *,
    unadjusted_max_days: int,
    unadjusted_max_years: int,
    sentences: list[Sentence],
    person: Person = _INELIGIBLE_PERSON,
    unadjusted_max_days_by_table: int | None = None,
) -> DateCalculationContext:
    return DateCalculationContext(
        earliest_start_date=_EARLIEST_START_DATE,
        unadjusted_min_days=TrackedValue.input(730, "unadjusted_min_days"),
        unadjusted_max_days=TrackedValue.input(
            unadjusted_max_days, "unadjusted_max_days"
        ),
        unadjusted_max_years=TrackedValue.input(
            unadjusted_max_years, "unadjusted_max_years"
        ),
        unadjusted_max_days_by_table=(
            None
            if unadjusted_max_days_by_table is None
            else TrackedValue.input(
                unadjusted_max_days_by_table, "unadjusted_max_days_by_table"
            )
        ),
        adjusted_min_days=_ADJUSTED_MIN_DAYS,
        adjusted_max_days=_ADJUSTED_MAX_DAYS,
        jail_credit_days=TrackedValue.input(0, "jail_credit_days"),
        good_time_days=TrackedValue.input(639, "good_time_days"),
        max_ped=TrackedValue.input(date(2026, 4, 19), "max_ped"),
        aggregate_with_latest_ped_start_date=None,
        aggregate_unadjusted_min_days=None,
        person=person,
        durations={},
        sentences=sentences,
    )


def _date_rule(
    *,
    name: str,
    when: ProjectedDateCondition | None,
    formula: str,
    floor: DateFloor | None,
) -> DateFormulaRule:
    return DateFormulaRule(
        name=name,
        description=f"Computes {name}",
        when=when,
        formula=formula,
        floor=floor,
        release_day_shift=ReleaseDayShiftDirection.NONE,
        statute=None,
    )


def _regime(projected_dates: dict[str, list[DateFormulaRule]]) -> LawRegime:
    return LawRegime(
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
        earned_credits=[],
        earning_stops=None,
        projected_durations={},
        earning_delays=[],
        projected_dates=projected_dates,
    )


_PROJECTED_EXPIRATION_DATE_RULES = [
    _date_rule(
        name="projected_expiration_date",
        when=None,
        formula="earliest_start_date + adjusted_max_days",
        floor=None,
    )
]
# Applies only to an original max term of 3 years or more.
_MANDATORY_PAROLE_RELEASE_DATE_RULES = [
    _date_rule(
        name="mandatory_parole_release_date",
        when=ProjectedDateCondition(
            values_condition=FieldCondition(
                field="unadjusted_max_years",
                operator=ConditionOperator.GREATER_THAN_OR_EQUAL,
                value=3,
            ),
            sentence_condition=None,
        ),
        formula="projected_expiration_date - months(12)",
        floor=None,
    )
]


# Applies only to a person eligible for release.
_RELEASE_DATE_RULES = [
    _date_rule(
        name="release_date",
        when=ProjectedDateCondition(
            values_condition=FieldCondition(
                field="is_release_eligible",
                operator=ConditionOperator.EQUALS,
                value=True,
            ),
            sentence_condition=None,
        ),
        formula="projected_expiration_date - 90",
        floor=None,
    )
]


class TestEvaluateDateFormulas(unittest.TestCase):
    """Tests for evaluate_date_formulas."""

    def test_date_conditioned_on_the_person_follows_the_flag(self) -> None:
        regime = _regime(
            {
                "projected_expiration_date": _PROJECTED_EXPIRATION_DATE_RULES,
                "release_date": _RELEASE_DATE_RULES,
            }
        )

        eligible_dates = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1094,
                unadjusted_max_years=2,
                sentences=[_VIOLENT_SENTENCE],
                person=_PersonWithEligibility(is_release_eligible=True),
            ),
        )
        ineligible_dates = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1094,
                unadjusted_max_years=2,
                sentences=[_VIOLENT_SENTENCE],
                person=_INELIGIBLE_PERSON,
            ),
        )

        self.assertEqual(date(2028, 1, 2), eligible_dates["release_date"].value)
        self.assertEqual(["projected_expiration_date"], list(ineligible_dates))

    def test_formula_using_another_date_is_evaluated_after_it(self) -> None:
        # Listed before the date it depends on.
        regime = _regime(
            {
                "mandatory_parole_release_date": _MANDATORY_PAROLE_RELEASE_DATE_RULES,
                "projected_expiration_date": _PROJECTED_EXPIRATION_DATE_RULES,
            }
        )

        dates = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1826,
                unadjusted_max_years=5,
                sentences=[_VIOLENT_SENTENCE],
            ),
        )

        projected_expiration_date = TrackedValue(
            value=date(2028, 4, 1),
            label="projected_expiration_date",
            sources=(_EARLIEST_START_DATE, _ADJUSTED_MAX_DAYS),
            rule_name="projected_expiration_date",
            formula="earliest_start_date + adjusted_max_days",
        )
        self.assertEqual(
            {
                "projected_expiration_date": projected_expiration_date,
                "mandatory_parole_release_date": TrackedValue(
                    value=date(2027, 4, 1),
                    label="mandatory_parole_release_date",
                    sources=(projected_expiration_date,),
                    rule_name="mandatory_parole_release_date",
                    formula="projected_expiration_date - months(12)",
                ),
            },
            dates,
        )

    def test_date_whose_conditions_fail_is_left_out(self) -> None:
        regime = _regime(
            {
                "projected_expiration_date": _PROJECTED_EXPIRATION_DATE_RULES,
                "mandatory_parole_release_date": _MANDATORY_PAROLE_RELEASE_DATE_RULES,
            }
        )

        dates = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1094,
                unadjusted_max_years=2,
                sentences=[_VIOLENT_SENTENCE],
            ),
        )

        self.assertEqual(["projected_expiration_date"], list(dates))

    def test_formula_using_a_left_out_date_raises(self) -> None:
        regime = _regime(
            {
                "projected_expiration_date": _PROJECTED_EXPIRATION_DATE_RULES,
                "mandatory_parole_release_date": _MANDATORY_PAROLE_RELEASE_DATE_RULES,
                "parole_review_date": [
                    _date_rule(
                        name="parole_review_date",
                        when=None,
                        formula="mandatory_parole_release_date - 30",
                        floor=None,
                    )
                ],
            }
        )

        with self.assertRaisesRegex(
            ValueError,
            r"^Projected date \[parole_review_date\] uses "
            r"\['mandatory_parole_release_date'\] in its formula, but those dates "
            r"were left out because none of their rules' conditions hold for this "
            r"calculation\. Give \[parole_review_date\] conditions that hold only "
            r"when theirs do, or stop using them in its formula\.$",
        ):
            evaluate_date_formulas(
                regime=regime,
                context=_context(
                    unadjusted_max_days=1094,
                    unadjusted_max_years=2,
                    sentences=[_VIOLENT_SENTENCE],
                ),
            )

    def test_date_using_a_left_out_date_with_the_same_conditions_is_left_out(
        self,
    ) -> None:
        regime = _regime(
            {
                "projected_expiration_date": _PROJECTED_EXPIRATION_DATE_RULES,
                "mandatory_parole_release_date": _MANDATORY_PAROLE_RELEASE_DATE_RULES,
                "parole_review_date": [
                    _date_rule(
                        name="parole_review_date",
                        when=ProjectedDateCondition(
                            values_condition=FieldCondition(
                                field="unadjusted_max_years",
                                operator=ConditionOperator.GREATER_THAN_OR_EQUAL,
                                value=3,
                            ),
                            sentence_condition=None,
                        ),
                        formula="mandatory_parole_release_date - 30",
                        floor=None,
                    )
                ],
            }
        )

        dates = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1094,
                unadjusted_max_years=2,
                sentences=[_VIOLENT_SENTENCE],
            ),
        )

        self.assertEqual(["projected_expiration_date"], list(dates))

    def test_dates_needing_an_undefined_value_are_left_out(self) -> None:
        # The context has no max-term values, as with a LIFE sentence. The PEXD
        # needs adjusted_max_days, and the parole review date needs the PEXD, so
        # both are left out without raising. The PED needs only max_ped.
        max_ped = TrackedValue.input(date(2026, 4, 19), "max_ped")
        regime = _regime(
            {
                "projected_expiration_date": _PROJECTED_EXPIRATION_DATE_RULES,
                "parole_review_date": [
                    _date_rule(
                        name="parole_review_date",
                        when=None,
                        formula="projected_expiration_date - 30",
                        floor=None,
                    )
                ],
                "parole_eligibility_date": [
                    _date_rule(
                        name="parole_eligibility_date",
                        when=None,
                        formula="max_ped",
                        floor=None,
                    )
                ],
            }
        )

        dates = evaluate_date_formulas(
            regime=regime,
            context=DateCalculationContext(
                earliest_start_date=_EARLIEST_START_DATE,
                unadjusted_min_days=TrackedValue.input(730, "unadjusted_min_days"),
                unadjusted_max_days=None,
                unadjusted_max_years=None,
                adjusted_min_days=_ADJUSTED_MIN_DAYS,
                adjusted_max_days=None,
                jail_credit_days=TrackedValue.input(0, "jail_credit_days"),
                good_time_days=None,
                max_ped=max_ped,
                aggregate_with_latest_ped_start_date=None,
                aggregate_unadjusted_min_days=None,
                person=_INELIGIBLE_PERSON,
                sentences=[_VIOLENT_SENTENCE],
                durations={},
                unadjusted_max_days_by_table=None,
            ),
        )

        self.assertEqual(
            {
                "parole_eligibility_date": TrackedValue(
                    value=date(2026, 4, 19),
                    label="parole_eligibility_date",
                    sources=(max_ped,),
                    rule_name="parole_eligibility_date",
                    formula="max_ped",
                ),
            },
            dates,
        )

    def test_error_checking_conditions_names_the_date(self) -> None:
        """No calculation value can be missing today, so is_met is patched to
        raise the error a missing value would."""
        regime = _regime(
            {
                "projected_expiration_date": _PROJECTED_EXPIRATION_DATE_RULES,
                "mandatory_parole_release_date": _MANDATORY_PAROLE_RELEASE_DATE_RULES,
            }
        )

        with mock.patch.object(
            FieldCondition,
            "is_met",
            side_effect=ValueError(
                "Condition compares field [unadjusted_max_years] with operator "
                "[greater_than_or_equal], but the field has no value."
            ),
        ), self.assertRaisesRegex(
            ValueError,
            r"^Could not check the conditions in projected date "
            r"\[mandatory_parole_release_date\] entry "
            r"\[mandatory_parole_release_date\] against the calculation's values: "
            r"Condition compares field \[unadjusted_max_years\] with operator "
            r"\[greater_than_or_equal\], but the field has no value\.$",
        ):
            evaluate_date_formulas(
                regime=regime,
                context=_context(
                    unadjusted_max_days=1826,
                    unadjusted_max_years=5,
                    sentences=[_VIOLENT_SENTENCE],
                ),
            )

    def test_later_rule_applies_when_earlier_conditions_fail(self) -> None:
        regime = _regime(
            {
                "release_date": [
                    _date_rule(
                        name="nonviolent_release_date",
                        when=ProjectedDateCondition(
                            values_condition=None,
                            sentence_condition=FieldCondition(
                                field="offense_group",
                                operator=ConditionOperator.EQUALS,
                                value=NevadaOffenseGroup.OTHER,
                            ),
                        ),
                        formula="earliest_start_date + adjusted_min_days",
                        floor=None,
                    ),
                    _date_rule(
                        name="default_release_date",
                        when=None,
                        formula="earliest_start_date + adjusted_max_days",
                        floor=None,
                    ),
                ]
            }
        )

        # The context's only sentence is violent, so the nonviolent rule fails.
        release_date = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1825,
                unadjusted_max_years=4,
                sentences=[_VIOLENT_SENTENCE],
            ),
        )["release_date"]

        self.assertEqual("default_release_date", release_date.rule_name)
        self.assertEqual(date(2028, 4, 1), release_date.value)

    def test_floor_raises_earlier_date(self) -> None:
        regime = _regime(
            {
                "probable_release_date": [
                    _date_rule(
                        name="probable_release_date",
                        when=None,
                        formula="earliest_start_date + 100",
                        floor=DateFloor(date="parole_eligibility_date", when=None),
                    )
                ],
                "parole_eligibility_date": [
                    _date_rule(
                        name="parole_eligibility_date",
                        when=None,
                        formula="earliest_start_date + adjusted_min_days",
                        floor=None,
                    )
                ],
            }
        )

        dates = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1825,
                unadjusted_max_years=4,
                sentences=[_VIOLENT_SENTENCE],
            ),
        )

        parole_eligibility_date = TrackedValue(
            value=date(2026, 4, 20),
            label="parole_eligibility_date",
            sources=(_EARLIEST_START_DATE, _ADJUSTED_MIN_DAYS),
            rule_name="parole_eligibility_date",
            formula="earliest_start_date + adjusted_min_days",
        )
        self.assertEqual(
            {
                "parole_eligibility_date": parole_eligibility_date,
                # earliest_start_date + 474 days, rather than
                # earliest_start_date + 100 days.
                "probable_release_date": TrackedValue(
                    value=date(2026, 4, 20),
                    label="probable_release_date",
                    sources=(
                        TrackedValue(
                            value=date(2025, 4, 11),
                            label="probable_release_date.before_floor",
                            sources=(_EARLIEST_START_DATE,),
                            rule_name="probable_release_date",
                            formula="earliest_start_date + 100",
                        ),
                        parole_eligibility_date,
                    ),
                    rule_name="probable_release_date",
                    formula="max(earliest_start_date + 100, parole_eligibility_date)",
                ),
            },
            dates,
        )

    def test_floor_whose_conditions_fail_has_no_effect(self) -> None:
        regime = _regime(
            {
                "probable_release_date": [
                    _date_rule(
                        name="probable_release_date",
                        when=None,
                        formula="earliest_start_date + 100",
                        floor=DateFloor(
                            date="parole_eligibility_date",
                            when=ProjectedDateCondition(
                                values_condition=FieldCondition(
                                    field="unadjusted_max_days",
                                    operator=ConditionOperator.GREATER_THAN,
                                    value=1825,
                                ),
                                sentence_condition=None,
                            ),
                        ),
                    )
                ],
                "parole_eligibility_date": [
                    _date_rule(
                        name="parole_eligibility_date",
                        when=None,
                        formula="earliest_start_date + adjusted_min_days",
                        floor=None,
                    )
                ],
            }
        )

        probable_release_date = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1825,
                unadjusted_max_years=4,
                sentences=[_VIOLENT_SENTENCE],
            ),
        )["probable_release_date"]

        self.assertEqual(date(2025, 4, 11), probable_release_date.value)

    def test_date_name_inside_another_name_is_not_a_dependency(self) -> None:
        """base_parole_eligibility_date contains parole_eligibility_date as a
        substring, but referencing one must not make the other a dependency."""
        regime = _regime(
            {
                "parole_eligibility_date": [
                    _date_rule(
                        name="parole_eligibility_date",
                        when=None,
                        formula="base_parole_eligibility_date + 10",
                        floor=None,
                    )
                ],
                "base_parole_eligibility_date": [
                    _date_rule(
                        name="base_parole_eligibility_date",
                        when=None,
                        formula="earliest_start_date + adjusted_min_days",
                        floor=None,
                    )
                ],
            }
        )

        dates = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1826,
                unadjusted_max_years=5,
                sentences=[_VIOLENT_SENTENCE],
            ),
        )

        self.assertEqual(date(2026, 4, 20), dates["base_parole_eligibility_date"].value)
        self.assertEqual(date(2026, 4, 30), dates["parole_eligibility_date"].value)

    def test_floor_below_formula_date_stays_in_derivation(self) -> None:
        regime = _regime(
            {
                "probable_release_date": [
                    _date_rule(
                        name="probable_release_date",
                        when=None,
                        formula="earliest_start_date + adjusted_min_days",
                        floor=DateFloor(date="parole_eligibility_date", when=None),
                    )
                ],
                "parole_eligibility_date": [
                    _date_rule(
                        name="parole_eligibility_date",
                        when=None,
                        formula="earliest_start_date + 100",
                        floor=None,
                    )
                ],
            }
        )

        probable_release_date = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1825,
                unadjusted_max_years=4,
                sentences=[_VIOLENT_SENTENCE],
            ),
        )["probable_release_date"]

        # earliest_start_date + 474 days is already after
        # earliest_start_date + 100 days, so the date doesn't move, but the floor
        # stays a source of it.
        self.assertEqual(
            TrackedValue(
                value=date(2026, 4, 20),
                label="probable_release_date",
                sources=(
                    TrackedValue(
                        value=date(2026, 4, 20),
                        label="probable_release_date.before_floor",
                        sources=(_EARLIEST_START_DATE, _ADJUSTED_MIN_DAYS),
                        rule_name="probable_release_date",
                        formula="earliest_start_date + adjusted_min_days",
                    ),
                    TrackedValue(
                        value=date(2025, 4, 11),
                        label="parole_eligibility_date",
                        sources=(_EARLIEST_START_DATE,),
                        rule_name="parole_eligibility_date",
                        formula="earliest_start_date + 100",
                    ),
                ),
                rule_name="probable_release_date",
                formula=(
                    "max(earliest_start_date + adjusted_min_days, "
                    "parole_eligibility_date)"
                ),
            ),
            probable_release_date,
        )

    def test_floor_on_left_out_date_raises(self) -> None:
        regime = _regime(
            {
                "projected_expiration_date": _PROJECTED_EXPIRATION_DATE_RULES,
                "mandatory_parole_release_date": _MANDATORY_PAROLE_RELEASE_DATE_RULES,
                "probable_release_date": [
                    _date_rule(
                        name="probable_release_date",
                        when=None,
                        formula="earliest_start_date + 100",
                        floor=DateFloor(
                            date="mandatory_parole_release_date", when=None
                        ),
                    )
                ],
            }
        )

        # An unadjusted max of 2 years leaves out mandatory_parole_release_date.
        with self.assertRaisesRegex(
            ValueError,
            r"^Projected date \[probable_release_date\] has a floor on "
            r"\[mandatory_parole_release_date\] in rule \[probable_release_date\], "
            r"but \[mandatory_parole_release_date\] was left out because none of "
            r"its rules' conditions hold for this calculation\. Give the floor "
            r"conditions that hold only when \[mandatory_parole_release_date\]'s "
            r"do, or remove the floor\.$",
        ):
            evaluate_date_formulas(
                regime=regime,
                context=_context(
                    unadjusted_max_days=1094,
                    unadjusted_max_years=2,
                    sentences=[_VIOLENT_SENTENCE],
                ),
            )

    def test_floor_with_sentence_condition_applies_when_a_sentence_meets_it(
        self,
    ) -> None:
        regime = _regime(
            {
                "probable_release_date": [
                    _date_rule(
                        name="probable_release_date",
                        when=None,
                        formula="earliest_start_date + 100",
                        floor=DateFloor(
                            date="parole_eligibility_date",
                            when=ProjectedDateCondition(
                                values_condition=None,
                                sentence_condition=FieldCondition(
                                    field="offense_group",
                                    operator=ConditionOperator.EQUALS,
                                    value=NevadaOffenseGroup.VIOLENCE,
                                ),
                            ),
                        ),
                    )
                ],
                "parole_eligibility_date": [
                    _date_rule(
                        name="parole_eligibility_date",
                        when=None,
                        formula="earliest_start_date + adjusted_min_days",
                        floor=None,
                    )
                ],
            }
        )

        probable_release_date = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1825,
                unadjusted_max_years=4,
                sentences=[_VIOLENT_SENTENCE],
            ),
        )["probable_release_date"]

        # The path's violent sentence meets the floor's condition, so the date
        # moves up from earliest_start_date + 100 days to
        # earliest_start_date + 474 days.
        self.assertEqual(date(2026, 4, 20), probable_release_date.value)

    def test_formula_counts_the_max_term_by_table(self) -> None:
        """unadjusted_max_days_by_table is the term as a day-count chart counts
        it, which can differ from the calendar days by a few days."""
        regime = attr.evolve(
            _regime({}),
            months_to_days=[30, 60, 91, 121, 152, 182, 213, 243, 273, 304, 334, 365],
            projected_dates={
                "chart_date": [
                    _date_rule(
                        name="chart_date",
                        when=None,
                        formula="earliest_start_date + unadjusted_max_days_by_table",
                        floor=None,
                    )
                ]
            },
        )

        chart_date = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1096,
                unadjusted_max_years=3,
                unadjusted_max_days_by_table=1095,
                sentences=[_VIOLENT_SENTENCE],
            ),
        )["chart_date"]

        self.assertEqual(
            _EARLIEST_START_DATE.value + timedelta(days=1095), chart_date.value
        )

    def test_max_term_by_table_is_absent_without_a_table(self) -> None:
        """A context without the value leaves it out of the formula variables,
        so a formula that reads it names it as undefined."""
        context = _context(
            unadjusted_max_days=1096, unadjusted_max_years=3, sentences=[]
        )

        self.assertNotIn("unadjusted_max_days_by_table", context.formula_variables())
        self.assertNotIn("unadjusted_max_days_by_table", context.condition_values())

    def test_max_term_by_table_undefined_is_an_undefined_name(self) -> None:
        """A None count, as a sentence with no end date leaves it, is undefined
        by name, so a rule that reads it is skipped, and it never reaches the
        formula variables."""
        context = _context(
            unadjusted_max_days=1825, unadjusted_max_years=4, sentences=[]
        )

        self.assertIn("unadjusted_max_days_by_table", context.undefined_value_names())
        self.assertNotIn("unadjusted_max_days_by_table", context.formula_variables())

    def test_sentence_condition_is_checked_before_a_left_out_date(self) -> None:
        """A rule whose sentence condition no sentence meets is passed over
        before its value conditions read a date that was left out."""
        regime = _regime(
            {
                "projected_expiration_date": _PROJECTED_EXPIRATION_DATE_RULES,
                "mandatory_parole_release_date": _MANDATORY_PAROLE_RELEASE_DATE_RULES,
                "release_date": [
                    _date_rule(
                        name="violent_release_date",
                        when=ProjectedDateCondition(
                            values_condition=FieldCondition(
                                field="max_ped",
                                operator=ConditionOperator.EQUALS,
                                value=DateReference(
                                    name="mandatory_parole_release_date",
                                    days_offset=0,
                                ),
                            ),
                            sentence_condition=FieldCondition(
                                field="offense_group",
                                operator=ConditionOperator.EQUALS,
                                value=NevadaOffenseGroup.VIOLENCE,
                            ),
                        ),
                        formula="projected_expiration_date - 90",
                        floor=None,
                    ),
                    _date_rule(
                        name="default_release_date",
                        when=None,
                        formula="projected_expiration_date",
                        floor=None,
                    ),
                ],
            }
        )

        release_date = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1094,
                unadjusted_max_years=2,
                sentences=[_NON_VIOLENT_SENTENCE],
            ),
        )["release_date"]

        self.assertEqual("default_release_date", release_date.rule_name)

    def test_rule_needs_both_value_and_sentence_conditions(self) -> None:
        regime = _regime(
            {
                "release_date": [
                    _date_rule(
                        name="long_violent_release_date",
                        when=ProjectedDateCondition(
                            values_condition=FieldCondition(
                                field="unadjusted_max_days",
                                operator=ConditionOperator.GREATER_THAN,
                                value=1825,
                            ),
                            sentence_condition=FieldCondition(
                                field="offense_group",
                                operator=ConditionOperator.EQUALS,
                                value=NevadaOffenseGroup.VIOLENCE,
                            ),
                        ),
                        formula="earliest_start_date + adjusted_min_days",
                        floor=None,
                    ),
                    _date_rule(
                        name="default_release_date",
                        when=None,
                        formula="earliest_start_date + adjusted_max_days",
                        floor=None,
                    ),
                ]
            }
        )

        # The path's sentence is violent, but unadjusted_max_days isn't over
        # 1825, so the first rule doesn't apply.
        release_date = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1825,
                unadjusted_max_years=4,
                sentences=[_VIOLENT_SENTENCE],
            ),
        )["release_date"]

        self.assertEqual("default_release_date", release_date.rule_name)

    def test_sentence_conditions_must_hold_for_the_same_sentence(self) -> None:
        """S1 is violent but not category A, and S2 is category A but not violent,
        so no single sentence satisfies both conditions."""
        category_a = NevadaSentence(  # pylint: disable=abstract-class-instantiated
            sentence_id="S2",
            offense_id=9999,
            status=SentenceStatus.ACTIVE,
            min_term=Term(years=1),
            max_term=Term(years=2),
            offense_category=NevadaOffenseCategory.CATEGORY_A,
            offense_group=NevadaOffenseGroup.OTHER,
        )
        regime = _regime(
            {
                "release_date": [
                    _date_rule(
                        name="violent_category_a_release_date",
                        when=ProjectedDateCondition(
                            values_condition=None,
                            sentence_condition=AllOf(
                                conditions=[
                                    FieldCondition(
                                        field="offense_category",
                                        operator=ConditionOperator.EQUALS,
                                        value=NevadaOffenseCategory.CATEGORY_A,
                                    ),
                                    FieldCondition(
                                        field="offense_group",
                                        operator=ConditionOperator.EQUALS,
                                        value=NevadaOffenseGroup.VIOLENCE,
                                    ),
                                ]
                            ),
                        ),
                        formula="earliest_start_date + adjusted_min_days",
                        floor=None,
                    ),
                    _date_rule(
                        name="default_release_date",
                        when=None,
                        formula="earliest_start_date + adjusted_max_days",
                        floor=None,
                    ),
                ]
            }
        )

        release_date = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1825,
                unadjusted_max_years=4,
                sentences=[_VIOLENT_SENTENCE, category_a],
            ),
        )["release_date"]

        self.assertEqual("default_release_date", release_date.rule_name)

    def test_condition_comparing_two_dates_picks_the_rule(self) -> None:
        """The expiration date is 2028-04-01 and max_ped is 2026-04-19, which is
        before the expiration date less 700 days but not less 720."""

        def regime_with_offset(days_before_expiration: int) -> LawRegime:
            # release_date is listed before the date its condition compares.
            return _regime(
                {
                    "release_date": [
                        _date_rule(
                            name="early_release",
                            when=ProjectedDateCondition(
                                values_condition=FieldCondition(
                                    field="max_ped",
                                    operator=ConditionOperator.BEFORE,
                                    value=DateReference(
                                        name="projected_expiration_date",
                                        days_offset=-days_before_expiration,
                                    ),
                                ),
                                sentence_condition=None,
                            ),
                            formula="projected_expiration_date - 90",
                            floor=None,
                        ),
                        _date_rule(
                            name="release_at_expiration",
                            when=None,
                            formula="projected_expiration_date",
                            floor=None,
                        ),
                    ],
                    "projected_expiration_date": _PROJECTED_EXPIRATION_DATE_RULES,
                }
            )

        context = _context(
            unadjusted_max_days=1094,
            unadjusted_max_years=2,
            sentences=[_VIOLENT_SENTENCE],
        )

        early = evaluate_date_formulas(regime=regime_with_offset(700), context=context)
        at_expiration = evaluate_date_formulas(
            regime=regime_with_offset(720), context=context
        )

        self.assertEqual(date(2028, 1, 2), early["release_date"].value)
        self.assertEqual(date(2028, 4, 1), at_expiration["release_date"].value)

    def test_condition_on_a_computed_date(self) -> None:
        regime = _regime(
            {
                "projected_expiration_date": _PROJECTED_EXPIRATION_DATE_RULES,
                "release_date": [
                    _date_rule(
                        name="release_date",
                        when=ProjectedDateCondition(
                            values_condition=FieldCondition(
                                field="projected_expiration_date",
                                operator=ConditionOperator.AFTER,
                                value=date(2028, 3, 31),
                            ),
                            sentence_condition=None,
                        ),
                        formula="projected_expiration_date - 90",
                        floor=None,
                    )
                ],
            }
        )

        dates = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1094,
                unadjusted_max_years=2,
                sentences=[_VIOLENT_SENTENCE],
            ),
        )

        self.assertEqual(date(2028, 1, 2), dates["release_date"].value)

    def test_floor_condition_comparing_dates(self) -> None:
        """The floor on mandatory parole release (2027-04-01) applies because
        max_ped is before the expiration date less 700 days."""
        regime = _regime(
            {
                "projected_expiration_date": _PROJECTED_EXPIRATION_DATE_RULES,
                "mandatory_parole_release_date": _MANDATORY_PAROLE_RELEASE_DATE_RULES,
                "release_date": [
                    _date_rule(
                        name="release_date",
                        when=None,
                        formula="projected_expiration_date - 500",
                        floor=DateFloor(
                            date="mandatory_parole_release_date",
                            when=ProjectedDateCondition(
                                values_condition=FieldCondition(
                                    field="max_ped",
                                    operator=ConditionOperator.BEFORE,
                                    value=DateReference(
                                        name="projected_expiration_date",
                                        days_offset=-700,
                                    ),
                                ),
                                sentence_condition=None,
                            ),
                        ),
                    )
                ],
            }
        )

        dates = evaluate_date_formulas(
            regime=regime,
            context=_context(
                unadjusted_max_days=1826,
                unadjusted_max_years=5,
                sentences=[_VIOLENT_SENTENCE],
            ),
        )

        self.assertEqual(date(2027, 4, 1), dates["release_date"].value)

    def test_condition_comparing_a_left_out_date_raises(self) -> None:
        regime = _regime(
            {
                "projected_expiration_date": _PROJECTED_EXPIRATION_DATE_RULES,
                "mandatory_parole_release_date": _MANDATORY_PAROLE_RELEASE_DATE_RULES,
                "release_date": [
                    _date_rule(
                        name="release_date",
                        when=ProjectedDateCondition(
                            values_condition=FieldCondition(
                                field="max_ped",
                                operator=ConditionOperator.BEFORE,
                                value=DateReference(
                                    name="mandatory_parole_release_date",
                                    days_offset=0,
                                ),
                            ),
                            sentence_condition=None,
                        ),
                        formula="projected_expiration_date - 90",
                        floor=None,
                    )
                ],
            }
        )

        with self.assertRaisesRegex(
            ValueError,
            r"^The conditions in projected date \[release_date\] entry "
            r"\[release_date\] compare \['mandatory_parole_release_date'\], but "
            r"those dates were left out because none of their rules' conditions hold "
            r"for this calculation\. A condition can only compare a date that every "
            r"calculation its sentence condition admits produces; give those dates "
            r"a rule that always applies, give this rule a sentence condition that "
            r"holds only when theirs do, or stop comparing them\.$",
        ):
            evaluate_date_formulas(
                regime=regime,
                context=_context(
                    unadjusted_max_days=1094,
                    unadjusted_max_years=2,
                    sentences=[_VIOLENT_SENTENCE],
                ),
            )

    def test_formula_adds_a_duration_to_a_date(self) -> None:
        regime = LawRegime(
            name="TEST_REGIME",
            description="Test regime",
            effective_date=date(2020, 1, 1),
            use_calendar_term_conversion=False,
            days_per_month=30.0,
            days_per_year=365.0,
            months_to_days=[30, 60, 91, 121, 152, 182, 213, 243, 273, 304, 334, 365],
            term_multipliers=[],
            credit_rates=[],
            credit_caps=[],
            earned_credits=[],
            earning_stops=None,
            earning_delays=[],
            projected_dates={
                "projected_expiration_date": _PROJECTED_EXPIRATION_DATE_RULES,
                "community_supervision_end_date": [
                    _date_rule(
                        name="community_supervision_end_date",
                        when=None,
                        formula="projected_expiration_date + community_supervision_term",
                        floor=None,
                    )
                ],
            },
            projected_durations={
                "community_supervision_term": DurationRule(
                    name="community_supervision_term",
                    description="One seventh of the term",
                    of=DurationTermSource.UNADJUSTED_MAX_TERM,
                    divisor=7,
                    whole_months=False,
                    round_up_at_days=None,
                    minimum_months=None,
                    statute=None,
                )
            },
        )
        context = attr.evolve(
            _context(
                unadjusted_max_days=1094,
                unadjusted_max_years=2,
                sentences=[_VIOLENT_SENTENCE],
            ),
            durations={
                "community_supervision_term": TrackedValue.input(
                    Term(months=5, days=4), "community_supervision_term"
                )
            },
        )

        dates = evaluate_date_formulas(regime=regime, context=context)

        self.assertEqual(
            date(2028, 9, 5), dates["community_supervision_end_date"].value
        )
        self.assertNotIn("community_supervision_term", context.condition_values())


if __name__ == "__main__":
    unittest.main()


@attr.define(frozen=True, kw_only=True)
class _PersonShadowingAFormulaVariable(Person):
    """A person whose field is named like a computed value, which the regime
    loader rejects for a registered Person subclass."""

    unadjusted_max_years: int = attr.ib(validator=attr_validators.is_int)


class TestDateCalculationContext(unittest.TestCase):
    """Tests for DateCalculationContext."""

    def test_computed_values_win_over_a_person_field_of_the_same_name(
        self,
    ) -> None:
        context = _context(
            unadjusted_max_days=1095,
            unadjusted_max_years=3,
            sentences=[_VIOLENT_SENTENCE],
            person=_PersonShadowingAFormulaVariable(unadjusted_max_years=99),
        )

        self.assertEqual(3, context.condition_values()["unadjusted_max_years"])
