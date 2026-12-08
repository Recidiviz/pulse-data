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
"""Computes the projected dates a law regime's projected_dates rules define.

Each regime defines some projected dates, like expiration date (release), first
parole eligibility, or mandatory parole release. This class evaluates the
formula to produce a calendar date for each projected date type that applies.

A formula may reference the values on DateCalculationContext, the regime's
projected durations, and any other projected date; dates are evaluated so that
every date is computed before the formulas and floors that use it. A formula or floor that uses a date whose
conditions don't hold raises, since that date has no value for the calculation.
A rule's conditions may also compare the fields of the person on the context,
which formulas can't use, and the projected dates computed before it, by name.

A LIFE, LWO, or DEATH sentence leaves some of the context's values undefined,
such as adjusted_max_days for a sentence that never ends. A date whose rule
needs an undefined value is left out, and so is every date that uses it.
"""

from datetime import date

import attr

from recidiviz.common import attr_validators
from recidiviz.sentence_calculator.engine.expression import evaluate_date_expression
from recidiviz.sentence_calculator.engine.rule_engine import sentence_meets_condition
from recidiviz.sentence_calculator.models.conditions import (
    EARLIEST_START_DATE_VALUE,
    Condition,
    condition_field_names,
)
from recidiviz.sentence_calculator.models.inputs import Person, Sentence, Term
from recidiviz.sentence_calculator.models.rules import (
    UNADJUSTED_MAX_DAYS_BY_TABLE_VALUE,
    DateFormulaRule,
    LawRegime,
    ProjectedDateCondition,
    expression_variable_names,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue
from recidiviz.utils.types import assert_type


@attr.define(frozen=True, kw_only=True)
class DateCalculationContext:
    """The values projected date rules can reference, aggregated over the
    sentences on the controlling path, the person, and the path's sentences
    themselves. Every attribute except person and sentences is a value that
    formulas and conditions use by the attribute's name, with the name and type
    PROJECTED_DATE_VALUE_TYPES gives it, which regimes are checked against when
    they load. person's fields are values conditions compare by field name.
    sentences is what each rule's sentence_condition is checked against."""

    earliest_start_date: TrackedValue[date] = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    """Date the first sentence on the controlling path starts."""

    unadjusted_min_days: TrackedValue[int] | None = attr.ib(
        validator=attr_validators.is_opt(TrackedValue)
    )
    """Sum of the original min terms on the controlling path, minus any overlap.
    None when an LWO or DEATH sentence, which has no parole, is present."""

    unadjusted_max_days: TrackedValue[int] | None = attr.ib(
        validator=attr_validators.is_opt(TrackedValue)
    )
    """Sum of the original max terms on the controlling path, minus any overlap.
    None when a LIFE, LWO, or DEATH sentence, which never ends, is present."""

    unadjusted_max_years: TrackedValue[int] | None = attr.ib(
        validator=attr_validators.is_opt(TrackedValue)
    )
    """Whole years in unadjusted_max_days, counted the way the regime converts
    terms to days. With calendar conversion they count from the RETRO date, where
    the terms start counting. None when unadjusted_max_days is."""

    unadjusted_max_days_by_table: TrackedValue[int] | None = attr.ib(
        validator=attr_validators.is_opt(TrackedValue)
    )
    """The controlling path's max terms counted by the regime's months_to_days
    table, as a state's day-count chart counts a term. None when the regime has
    no table, which the loader keeps any rule from reading, and when
    unadjusted_max_days is, so a rule that reads it is skipped for a sentence
    with no end date."""

    adjusted_min_days: TrackedValue[int] | None = attr.ib(
        validator=attr_validators.is_opt(TrackedValue)
    )
    """Sum of the adjusted min terms on the controlling path, minus any overlap.
    None when an LWO or DEATH sentence is present."""

    adjusted_max_days: TrackedValue[int] | None = attr.ib(
        validator=attr_validators.is_opt(TrackedValue)
    )
    """Sum of the adjusted max terms on the controlling path, minus any overlap.
    None when a LIFE, LWO, or DEATH sentence is present."""

    jail_credit_days: TrackedValue[int] = attr.ib(
        validator=attr.validators.instance_of(TrackedValue)
    )
    """Sum of the jail credit on the controlling path."""

    good_time_days: TrackedValue[int] | None = attr.ib(
        validator=attr_validators.is_opt(TrackedValue)
    )
    """Days the regime's reduction took off the controlling path's max terms. None
    when a LIFE, LWO, or DEATH sentence is present."""

    max_ped: TrackedValue[date] | None = attr.ib(
        validator=attr_validators.is_opt(TrackedValue)
    )
    """Latest date any sentence, controlling or not, becomes eligible to go before
    the parole board. Unlike the values above, it isn't limited to the controlling
    path, since a sentence that never controls the max can have the latest PED.
    None when a sentence has no PED, as an LWO or DEATH sentence doesn't."""

    aggregate_with_latest_ped_start_date: TrackedValue[date] | None = attr.ib(
        validator=attr_validators.is_opt(TrackedValue)
    )
    """Start of the aggregate sentence whose original min term ends last, among
    the started aggregates that are active, or among all the started aggregates
    when none is active. Unlike the values above, it isn't limited to the
    controlling path. None when no aggregate starts, or when any sentence has no
    min term or no parole."""

    aggregate_unadjusted_min_days: TrackedValue[int] | None = attr.ib(
        validator=attr_validators.is_opt(TrackedValue)
    )
    """Original min term of the aggregate that aggregate_with_latest_ped_start_date
    is the start of. None when aggregate_with_latest_ped_start_date is."""

    person: Person = attr.ib(
        validator=attr.validators.instance_of(Person)  # type: ignore[type-abstract]
    )
    """The facts about the person, whose fields conditions compare by field
    name."""

    durations: dict[str, TrackedValue[Term]] = attr.ib(
        validator=attr_validators.is_dict_of(str, TrackedValue)
    )
    """The regime's projected durations keyed by name, which formulas add to
    dates. Conditions cannot compare them."""

    sentences: list[Sentence] = attr.ib(
        validator=attr_validators.is_list_of(Sentence)  # type: ignore[type-abstract]
    )
    """The sentences on the controlling path, which each rule's sentence_condition
    is checked against."""

    def _all_formula_variables(
        self,
    ) -> dict[str, TrackedValue[int | float | date | Term] | None]:
        values: dict[str, TrackedValue[int | float | date | Term] | None] = {
            EARLIEST_START_DATE_VALUE: self.earliest_start_date,
            "unadjusted_min_days": self.unadjusted_min_days,
            "unadjusted_max_days": self.unadjusted_max_days,
            "unadjusted_max_years": self.unadjusted_max_years,
            "adjusted_min_days": self.adjusted_min_days,
            "adjusted_max_days": self.adjusted_max_days,
            "jail_credit_days": self.jail_credit_days,
            "good_time_days": self.good_time_days,
            "max_ped": self.max_ped,
            "aggregate_with_latest_ped_start_date": self.aggregate_with_latest_ped_start_date,
            "aggregate_unadjusted_min_days": self.aggregate_unadjusted_min_days,
            UNADJUSTED_MAX_DAYS_BY_TABLE_VALUE: self.unadjusted_max_days_by_table,
            **self.durations,
        }
        return values

    def formula_variables(self) -> dict[str, TrackedValue[int | float | date | Term]]:
        """Returns the aggregated values and the durations keyed by the names
        formulas use, leaving out the values the calculation's sentences leave
        undefined and unadjusted_max_days_by_table when the regime has no
        months_to_days table."""
        return {
            name: value
            for name, value in self._all_formula_variables().items()
            if value is not None
        }

    def undefined_value_names(self) -> set[str]:
        """Returns the names of the values the calculation's sentences leave
        undefined, such as adjusted_max_days when a sentence never ends."""
        return {
            name
            for name, value in self._all_formula_variables().items()
            if value is None
        }

    def condition_values(self) -> dict[str, int | float | bool | date]:
        """Returns the raw aggregated values and the person's fields keyed by the
        names conditions use. Durations are left out, since conditions cannot
        compare them. The regime loader rejects a person field named like a
        formula variable, and the computed values are merged last so a person
        field can never replace one even if that check is bypassed."""
        return {
            **attr.asdict(self.person, recurse=False),
            **{
                name: v.value
                for name, v in self.formula_variables().items()
                if not isinstance(v.value, Term)
            },
        }


def _projected_date_conditions_hold(
    *,
    location: str,
    condition: Condition,
    condition_values: dict[str, int | float | bool | date],
) -> bool:
    """Returns whether 'condition', a condition on calculation values, holds for
    condition_values. An error checking condition is raised again with the location
    where the condition appears (e.g. projected date [parole_eligibility_date] entry
    [parole_eligibility_date]), in its message."""
    try:
        return condition.is_met(condition_values.__getitem__)
    except ValueError as e:
        raise ValueError(
            f"Could not check the conditions in {location} against the "
            f"calculation's values: {e}"
        ) from e


def evaluate_date_formulas(
    *, regime: LawRegime, context: DateCalculationContext
) -> dict[str, TrackedValue[date]]:
    """Returns each of the regime's projected dates. A date is left out when
    none of its rules' conditions hold. If a date uses an omitted date in its
    formula (or floor, when the floor's conditions hold), this raises.

    Each date is computed with the first rule whose conditions hold. If a rule
    has a sentence_condition, at least one sentence on the controlling path
    must meet it, and its conditions on calculation values (e.g.
    unadjusted_max_days) must all hold. The sentence condition is checked
    first, so a rule it rules out never reads the values.

    A date is also left out, without raising, when it needs a value the
    calculation's sentences leave undefined (see DateCalculationContext), or a
    date left out for that reason. It needs the value when the value is in its
    matching rule's formula or floor, or in the conditions of that rule or of an
    earlier rule, since which rule matches then can't be known.
    """
    rules_by_date = regime.projected_dates
    variables = context.formula_variables()
    calculated_dates: dict[str, TrackedValue[date]] = {}
    skipped_date_names: set[str] = set()
    undefined_names = context.undefined_value_names()
    for date_name in regime.projected_date_evaluation_order:
        matching_rule: DateFormulaRule | None = None
        needs_undefined_value = False
        for rule in rules_by_date[date_name]:
            if _condition_value_names(rule.when) & undefined_names:
                needs_undefined_value = True
                break
            if _condition_holds(
                rule.when,
                context=context,
                calculated_dates=calculated_dates,
                skipped_date_names=skipped_date_names,
                location=_rule_location(date_name=date_name, rule=rule),
            ):
                matching_rule = rule
                break
        if matching_rule is not None and (
            _formula_and_floor_value_names(matching_rule) & undefined_names
        ):
            needs_undefined_value = True
        if needs_undefined_value:
            undefined_names.add(date_name)
            continue
        if matching_rule is None:
            skipped_date_names.add(date_name)
            continue
        used_skipped_date_names = skipped_date_names & expression_variable_names(
            expression=matching_rule.formula, rule_name=matching_rule.name
        )
        if used_skipped_date_names:
            raise ValueError(
                f"Projected date [{date_name}] uses {sorted(used_skipped_date_names)} "
                f"in its formula, but those dates were left out because none of "
                f"their rules' conditions hold for this calculation. Give "
                f"[{date_name}] conditions that hold only when theirs do, or stop "
                f"using them in its formula."
            )
        tracked_date = _evaluate_rule(
            date_name=date_name,
            rule=matching_rule,
            context=context,
            variables=variables,
            calculated_dates=calculated_dates,
            skipped_date_names=skipped_date_names,
        )
        calculated_dates[date_name] = tracked_date
        variables[date_name] = tracked_date
    return calculated_dates


def _condition_value_names(condition: ProjectedDateCondition | None) -> set[str]:
    """Returns the names of the calculation values and person fields condition's
    values_condition compares."""
    if condition is None or condition.values_condition is None:
        return set()
    return set(condition_field_names(condition.values_condition))


def _formula_and_floor_value_names(rule: DateFormulaRule) -> set[str]:
    """Returns the names of the values and projected dates rule's formula and
    floor use, including the names its floor's conditions compare."""
    names = expression_variable_names(expression=rule.formula, rule_name=rule.name)
    if rule.floor is not None:
        names |= {rule.floor.date} | _condition_value_names(rule.floor.when)
    return names


def _rule_location(*, date_name: str, rule: DateFormulaRule) -> str:
    """Returns where the rule appears in its regime. Used for error messages."""
    return f"projected date [{date_name}] entry [{rule.name}]"


def _condition_holds(
    condition: ProjectedDateCondition | None,
    *,
    context: DateCalculationContext,
    calculated_dates: dict[str, TrackedValue[date]],
    skipped_date_names: set[str],
    location: str,
) -> bool:
    """Returns whether the condition holds for the calculation, which it always does
    when 'condition' is None. The sentence condition is checked first, and only
    when it holds are the conditions on values read. A condition on values can
    compare the projected dates computed so far, and raises if it compares one
    that was left out.

    Args:
        condition: The condition to check, or None.
        context: The calculation's values, person, and controlling path sentences.
        calculated_dates: The projected dates computed so far, keyed by name.
        skipped_date_names: Projected dates left out of this calculation because
            none of their rules' conditions held.
        location: Where the condition appears, for error messages.
    """
    if condition is None:
        return True
    if condition.sentence_condition is not None and not any(
        sentence_meets_condition(
            condition.sentence_condition, sentence, location=location
        )
        for sentence in context.sentences
    ):
        return False
    if condition.values_condition is None:
        return True
    compared_skipped_date_names = skipped_date_names & set(
        condition_field_names(condition.values_condition)
    )
    if compared_skipped_date_names:
        raise ValueError(
            f"The conditions in {location} compare "
            f"{sorted(compared_skipped_date_names)}, but those dates were left "
            f"out because none of their rules' conditions hold for this "
            f"calculation. A condition can only compare a date that every "
            f"calculation its sentence condition admits produces; give those "
            f"dates a rule that always applies, give this rule a sentence "
            f"condition that holds only when theirs do, or stop comparing them."
        )
    condition_values: dict[str, int | float | bool | date] = {
        **context.condition_values(),
        **{name: tracked.value for name, tracked in calculated_dates.items()},
    }
    return _projected_date_conditions_hold(
        location=location,
        condition=condition.values_condition,
        condition_values=condition_values,
    )


def _evaluate_rule(
    *,
    date_name: str,
    rule: DateFormulaRule,
    context: DateCalculationContext,
    variables: dict[str, TrackedValue[int | float | date | Term]],
    calculated_dates: dict[str, TrackedValue[date]],
    skipped_date_names: set[str],
) -> TrackedValue[date]:
    """Returns the date 'rule' computes for date_name. This is the date given
    by its formula unless it has a valid floor condition. In that case, this
    returns the later of the floored date and the date from the formula.

    A floor that applies is always a source of the result, even when the
    formula's date is already later, so the derivation tree shows that the floor
    was checked. The formula's date is then labeled <date_name>.before_floor.

    Args:
        date_name: The projected date rule computes, which labels the result.
        rule: The rule that matched for date_name.
        context: The calculation's values and controlling path sentences.
        variables: The values and already computed projected dates the formula
            and floor can use.
        calculated_dates: The already computed projected dates, keyed by name,
            which the floor's conditions can compare.
        skipped_date_names: Projected dates left out of this calculation because
            none of their rules' conditions held.
    """
    floor = rule.floor
    location = _rule_location(date_name=date_name, rule=rule)
    if floor is None or not _condition_holds(
        floor.when,
        context=context,
        calculated_dates=calculated_dates,
        skipped_date_names=skipped_date_names,
        location=f"the floor of {location}",
    ):
        return evaluate_date_expression(
            expression=rule.formula,
            variables=variables,
            label=date_name,
            rule_name=rule.name,
        )
    if floor.date in skipped_date_names:
        raise ValueError(
            f"Projected date [{date_name}] has a floor on [{floor.date}] in rule "
            f"[{rule.name}], but [{floor.date}] was left out because none of its "
            f"rules' conditions hold for this calculation. Give the floor "
            f"conditions that hold only when [{floor.date}]'s do, or remove the "
            f"floor."
        )
    formula_date = evaluate_date_expression(
        expression=rule.formula,
        variables=variables,
        label=f"{date_name}.before_floor",
        rule_name=rule.name,
    )
    floor_date = variables[floor.date]
    later_date = max(formula_date.value, assert_type(floor_date.value, date))
    return TrackedValue(
        value=later_date,
        label=date_name,
        sources=(formula_date, floor_date),
        rule_name=rule.name,
        formula=f"max({rule.formula}, {floor.date})",
    )
