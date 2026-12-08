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
"""Models for a law regime: the rules the sentence calculator applies to
sentences governed by one sentencing law.

A regime is defined in a YAML file under recidiviz/sentence_calculator/rules/
and takes its name from the file's name, uppercased. For example,
rules/us_nv/sb_413.yaml might hold:

    description: Nevada Senate Bill 413
    effective_date: "2027-07-01"
    use_calendar_term_conversion: true
    term_multipliers:
      - name: standard_term_reduction
        description: >-
          35% reduction of every max term, and of the min term outside A and B
          felonies
        multiplier: 0.65
        applies_to:
          max_term: always
          min_term:
            when:
              offense_category: { not_in: [A, B] }
    projected_dates:
      parole_eligibility_date:
        description: Eligible once the reduced minimum term is served
        formula: earliest_start_date + adjusted_min_days

...which parses into a LawRegime named SB_413 with one TermMultiplierRule, which
reduces every sentence's max term and reduces the min term of sentences outside
categories A and B, and one DateFormulaRule named parole_eligibility_date.

Each list of rules is checked in order, and the first rule whose 'when' conditions
hold applies. A rule without 'when' conditions applies to every sentence, so it
must come last. A projected date with a single rule can give that rule directly
instead of as a list, and the rule takes the date's name.
"""

import ast
import datetime
import math
import operator
import os
from collections.abc import Callable, Mapping
from enum import Enum
from fractions import Fraction
from graphlib import CycleError, TopologicalSorter
from pathlib import Path
from typing import Any

import attr
import yaml

from recidiviz.common import attr_validators
from recidiviz.sentence_calculator import rules as rules_package
from recidiviz.sentence_calculator.models.conditions import (
    EARLIEST_START_DATE_VALUE,
    Condition,
    ConditionParser,
    condition_field_names,
    is_opt_condition,
    parse_named_conditions,
    person_condition_field_types,
    sentence_condition_field_types,
    sentence_nullable_field_names,
)
from recidiviz.sentence_calculator.models.inputs import (
    CreditType,
    EarningStopKind,
    Person,
    Sentence,
    TermType,
    parse_credit_type,
)
from recidiviz.utils.yaml_dict import YAMLDict
from recidiviz.utils.yaml_dict_validator import validate_yaml_matches_schema

_SCHEMA_DIR = os.path.join(os.path.dirname(rules_package.__file__), "schema")
LAW_REGIME_SCHEMA_PATH = os.path.join(_SCHEMA_DIR, "law_regime_schema.json")
STATE_CONDITIONS_SCHEMA_PATH = os.path.join(_SCHEMA_DIR, "state_conditions_schema.json")

# These defaults are slightly less than the true averages.
DEFAULT_DAYS_PER_MONTH = 30.0
DEFAULT_DAYS_PER_YEAR = 365.0

# The variable a credit cap's max_credit_days expression uses to refer to the
# length of the term being capped, and an earning delay's earning_starts
# expression uses for the length of the sentence's max term.
SENTENCE_LENGTH_DAYS_VARIABLE = "sentence_length_days"

# The variable an earning delay's earning_starts expression uses to refer to
# the date the sentence starts.
SENTENCE_START_DATE_VARIABLE = "sentence_start_date"

# The calculation value that counts the controlling path's max terms by the
# regime's months_to_days table. Only a regime with a table has it.
UNADJUSTED_MAX_DAYS_BY_TABLE_VALUE = "unadjusted_max_days_by_table"

# The values a projected date's formula can use, which its conditions can also
# compare, except for EARLIEST_START_DATE_VALUE. A formula can also use any other
# projected date, and conditions can also compare the fields of the state's
# Person; see values_condition_field_types.
PROJECTED_DATE_VALUE_TYPES: dict[str, type] = {
    # Date the first sentence on the controlling path starts.
    EARLIEST_START_DATE_VALUE: datetime.date,
    # Sums over the controlling path of each sentence's original and adjusted terms.
    "unadjusted_min_days": int,
    "unadjusted_max_days": int,
    "adjusted_min_days": int,
    "adjusted_max_days": int,
    # Whole years in unadjusted_max_days, for statutes that set thresholds in
    # years. With calendar term conversion these are calendar years counted from
    # the RETRO date (earliest_start_date minus the first path sentence's jail
    # credit), where the terms themselves start counting, so a term that spans a
    # leap day isn't a year short.
    "unadjusted_max_years": int,
    # unadjusted_max_days counted as a state's day-count chart counts a term, by
    # the regime's months_to_days table: each whole year is the table's 12-month
    # entry, the leftover months their entry, plus the term's days. Only a regime
    # with a table has it; a formula or condition that reads it fails to load
    # without one.
    UNADJUSTED_MAX_DAYS_BY_TABLE_VALUE: int,
    # Sum of the jail credit on the controlling path.
    "jail_credit_days": int,
    # Days the regime's reduction took off the controlling path's max terms.
    "good_time_days": int,
    # Latest date any sentence, controlling or not, becomes eligible to go before
    # the parole board.
    "max_ped": datetime.date,
    # The start and original min term of the aggregate sentence whose min term
    # ends last, preferring active aggregates, for the BPED, which only an
    # aggregate gets.
    "aggregate_with_latest_ped_start_date": datetime.date,
    "aggregate_unadjusted_min_days": int,
}


def values_condition_field_types(
    person_class: type[Person], *, projected_date_names: frozenset[str]
) -> dict[str, type]:
    """Returns the type of each value a projected date's conditions can compare,
    keyed by name: the calculation values in PROJECTED_DATE_VALUE_TYPES, the
    regime's projected dates, and the fields of person_class. A field of
    person_class named like a calculation value or a projected date raises,
    since a condition could not tell the two apart.

    Args:
        person_class: The Person subclass whose fields conditions can compare.
        projected_date_names: The names of the regime's projected dates.
    """
    person_field_types = person_condition_field_types(person_class)
    clashing_names = sorted(set(person_field_types) & set(PROJECTED_DATE_VALUE_TYPES))
    if clashing_names:
        raise ValueError(
            f"Fields {clashing_names} of [{person_class.__name__}] are named like "
            f"calculation values. Rename them."
        )
    clashing_date_names = sorted(set(person_field_types) & projected_date_names)
    if clashing_date_names:
        raise ValueError(
            f"Fields {clashing_date_names} of [{person_class.__name__}] are named "
            f"like the regime's projected dates. Rename them."
        )
    return {
        **{name: datetime.date for name in projected_date_names},
        **PROJECTED_DATE_VALUE_TYPES,
        **person_field_types,
    }


# The functions a rule expression can call to write a calendar duration, e.g.
# projected_expiration_date - months(12). Each takes a whole number, and a date
# plus or minus one moves by that many calendar years or months.
EXPRESSION_DURATION_FUNCTIONS = ("years", "months")


@attr.define(frozen=True, kw_only=True)
class ExpressionFunction:
    """A function a rule expression can call on numbers, e.g. ceil(x)."""

    argument_count: int = attr.ib(validator=attr_validators.is_positive_int)
    """How many arguments the function takes."""

    apply: Callable[..., int | Fraction] = attr.ib(
        validator=attr.validators.is_callable()
    )
    """Computes the function's value from its arguments, which are exact
    fractions."""


# The functions a rule expression can call on numbers, keyed by name. Each
# argument is itself an expression, e.g. ceil(unadjusted_max_days / 7) or
# max(adjusted_min_days, 365).
EXPRESSION_NUMERIC_FUNCTIONS: dict[str, ExpressionFunction] = {
    "floor": ExpressionFunction(argument_count=1, apply=math.floor),
    "ceil": ExpressionFunction(argument_count=1, apply=math.ceil),
    # Halves round to the even neighbor, as Excel's VBA Round does, so
    # round(2.5) is 2 and round(3.5) is 4.
    "round": ExpressionFunction(argument_count=1, apply=round),
    "max": ExpressionFunction(argument_count=2, apply=max),
    "min": ExpressionFunction(argument_count=2, apply=min),
}

# Every function a rule expression can call, with how many arguments each takes.
EXPRESSION_FUNCTION_ARGUMENT_COUNTS: dict[str, int] = {
    **{name: 1 for name in EXPRESSION_DURATION_FUNCTIONS},
    **{name: f.argument_count for name, f in EXPRESSION_NUMERIC_FUNCTIONS.items()},
}

# How the unsupported-syntax error describes what an expression can contain.
EXPRESSION_SYNTAX_DESCRIPTION = (
    "Expressions can use numbers, variable names, parentheses, unary minus, "
    "the operators +, -, *, /, and //, the duration functions years(n) and "
    "months(n), and the functions floor(x), ceil(x), round(x), max(a, b), and "
    "min(a, b)."
)

MONTHS_PER_YEAR = 12

# The applies_to value for a term that a reduction comes off for every sentence
# the rule applies to.
APPLIES_TO_ALWAYS = "always"

# The field that maps each term a term multiplier or credit rate comes off to the
# conditions for it to come off that term.
REDUCTION_APPLIES_TO_FIELD = "applies_to"

# The field that maps each term an earned credit comes off to the conditions for
# it to come off that term.
EARNED_CREDIT_APPLIES_TO_TERMS_FIELD = "applies_to_terms"

# The key in a projected date's 'when' mapping that holds conditions on sentence
# fields, which some sentence on the controlling path must meet.
SENTENCE_CONDITION_KEY = "sentence_condition_key"


class _NoAliasSafeLoader(yaml.SafeLoader):
    """Loader that raises on aliases (*name), including aliases merged in with
    <<. An alias makes its anchor's value one object shared between every place
    that uses it, and parsing a rule pops keys from that object, so every later
    use would find it empty. An empty when mapping parses as no conditions, so
    the rule would silently apply to every sentence.

    The alias check hooks composition, which only the pure-Python loader runs
    in Python, so this subclasses yaml.SafeLoader rather than the C-backed
    loader YAMLDict uses. The repeated-key check needs no hook here: YAMLDict
    runs it for every loader."""

    def compose_node(self, parent: yaml.Node | None, index: int) -> yaml.Node | None:
        if self.check_event(yaml.AliasEvent):
            event = self.peek_event()
            mark = event.start_mark
            raise ValueError(
                f"The YAML file [{mark.name}] uses the alias [*{event.anchor}] at "
                f"line {mark.line + 1}, which law regime files don't support. Write "
                f"out the value in full. To share a condition between rules, "
                f"define it as a named condition and refer to it with "
                f"condition: <name>."
            )
        return super().compose_node(parent, index)


def yaml_dict_from_path_with_unique_keys(yaml_path: str | Path) -> YAMLDict:
    """Returns the top-level mapping of the YAML file at yaml_path, raising if
    any mapping in the file repeats a key or the file uses an alias."""
    with open(yaml_path, encoding="utf-8") as yaml_file:
        return YAMLDict.from_io(yaml_file, loader_type=_NoAliasSafeLoader)


def _with_dates_as_iso_strings(value: Any) -> Any:
    """Returns value with each date in it, at any depth, replaced by its ISO
    string. Dates with a time of day are left as they are."""
    if isinstance(value, dict):
        return {key: _with_dates_as_iso_strings(v) for key, v in value.items()}
    if isinstance(value, list):
        return [_with_dates_as_iso_strings(v) for v in value]
    if isinstance(value, datetime.date) and not isinstance(value, datetime.datetime):
        return value.isoformat()
    return value


def _validate_against_schema(yaml_dict: YAMLDict, json_schema_path: str) -> None:
    """Raises if yaml_dict doesn't match the JSON schema at json_schema_path.

    YAML parses an unquoted date like 2027-07-01 into a date, but JSON schemas
    can only describe strings, so dates are checked as their ISO strings. A
    quoted and an unquoted date pass the same checks, and a date with a time of
    day fails the schema's string type."""
    validate_yaml_matches_schema(
        YAMLDict(_with_dates_as_iso_strings(yaml_dict.get())), json_schema_path
    )


def _pop_date(yaml_dict: YAMLDict, field: str) -> datetime.date:
    """Returns the 'date at' field, which YAML parses into a date when it is
    unquoted and leaves as an ISO string when it is quoted."""
    value = yaml_dict.pop(field, object)
    if isinstance(value, datetime.date) and not isinstance(value, datetime.datetime):
        return value
    if isinstance(value, str):
        try:
            return datetime.date.fromisoformat(value)
        except ValueError as e:
            raise ValueError(
                f"The field [{field}] must be an ISO date, e.g. 2027-07-01. Found "
                f"[{value}]."
            ) from e
    raise ValueError(f"The field [{field}] must be a date. Found [{value!r}].")


def _pop_optional_number(yaml_dict: YAMLDict, field: str) -> float | None:
    """Returns the 'number at' field as a float, or None if it is absent. YAML
    parses a whole number like 20 as an int, which is as valid as 20.0 here."""
    value = yaml_dict.pop_optional(field, object)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"The field [{field}] must be a number. Found [{value!r}].")
    return float(value)


def _pop_number(yaml_dict: YAMLDict, field: str) -> float:
    """Returns the 'number at' field as a float, raising if it is absent."""
    value = _pop_optional_number(yaml_dict, field)
    if value is None:
        raise ValueError(f"Missing required number [{field}].")
    return value


def _pop_when(
    yaml_dict: YAMLDict, *, parser: ConditionParser, location: str
) -> Condition | None:
    """Returns the condition in the rule's when mapping, or None if the rule has
    no when or it is empty, meaning the rule applies to every sentence. location
    names the rule in error messages."""
    when_dict = yaml_dict.pop_dict_optional("when")
    return parser.parse(when_dict, location=location) if when_dict else None


def _check_no_unexpected_keys(yaml_dict: YAMLDict, *, location: str) -> None:
    """Raises if any keys remain in yaml_dict after parsing popped every key it
    expects, which catches misspelled or unsupported fields. location names the
    rule or file yaml_dict came from in the error message."""
    if yaml_dict:
        raise ValueError(
            f"Found unexpected keys in {location}: {repr(yaml_dict.get())}"
        )


# The binary operators rule expressions can use, keyed by their syntax node type,
# with the function the engine applies to two numbers for each.
EXPRESSION_BINARY_OPERATORS: dict[type[ast.operator], Callable[[Any, Any], Any]] = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
    ast.FloorDiv: operator.floordiv,
}

# Every syntax node type a rule expression can contain besides duration calls,
# which duration_call_parts checks: numeric constants, variable names, unary
# minus, and the operators above. Parentheses only group, so they add no nodes.
_EXPRESSION_NODE_TYPES: tuple[type[ast.AST], ...] = (
    ast.Expression,
    ast.Constant,
    ast.Name,
    ast.Load,
    ast.UnaryOp,
    ast.USub,
    ast.BinOp,
    *EXPRESSION_BINARY_OPERATORS,
)


def duration_call_parts(
    call: ast.Call, *, expression: str, rule_name: str
) -> tuple[str, int]:
    """Takes a parsed function call. If `call` wasn't a duration function, it raises,
    otherwise it returns the function name and the whole number given to the duration
    call, e.g. ("months", 12) for months(12)."""
    if not (
        isinstance(call.func, ast.Name)
        and call.func.id in EXPRESSION_DURATION_FUNCTIONS
    ):
        raise _unknown_function_error(call, expression=expression, rule_name=rule_name)
    unit = call.func.id
    count = (
        call.args[0].value
        if len(call.args) == 1 and isinstance(call.args[0], ast.Constant)
        else None
    )
    if call.keywords or isinstance(count, bool) or not isinstance(count, int):
        raise ValueError(
            f"Expression [{expression}] in rule [{rule_name}] calls "
            f"[{ast.unparse(call)}], but {unit}() takes one whole number, e.g. "
            f"{unit}(12)."
        )
    return unit, count


def _unknown_function_error(
    call: ast.Call, *, expression: str, rule_name: str
) -> ValueError:
    """Returns the error for a call to a function the engine doesn't evaluate."""
    # TODO(NV-9): _expression_error in engine/expression.py builds this same
    # "Expression [...] in rule [...]" prefix for the engine's errors. We might
    # want to extract it somewhere this module can import and generalize it.
    return ValueError(
        f"Expression [{expression}] in rule [{rule_name}] calls "
        f"[{ast.unparse(call.func)}], but the only functions are "
        f"{list(EXPRESSION_FUNCTION_ARGUMENT_COUNTS)}."
    )


def expression_call_name(call: ast.Call, *, expression: str, rule_name: str) -> str:
    """Takes a parsed function call and returns the name of the function it
    calls, raising if that is not a function the engine evaluates or if the call
    has the wrong number of arguments. A duration function's one argument must
    be a whole number; every other function's arguments are expressions."""
    if not (
        isinstance(call.func, ast.Name)
        and call.func.id in EXPRESSION_FUNCTION_ARGUMENT_COUNTS
    ):
        raise _unknown_function_error(call, expression=expression, rule_name=rule_name)
    name = call.func.id
    if name in EXPRESSION_DURATION_FUNCTIONS:
        duration_call_parts(call, expression=expression, rule_name=rule_name)
        return name
    argument_count = EXPRESSION_FUNCTION_ARGUMENT_COUNTS[name]
    if call.keywords or len(call.args) != argument_count:
        example_arguments = ", ".join(("x",) if argument_count == 1 else ("a", "b"))
        raise ValueError(
            f"Expression [{expression}] in rule [{rule_name}] calls "
            f"[{ast.unparse(call)}], but {name}() takes {argument_count} "
            f"argument{'' if argument_count == 1 else 's'}, e.g. {name}({example_arguments})."
        )
    return name


def _parse_expression(*, expression: str, rule_name: str) -> ast.Expression:
    """Returns expression parsed, raising if it is not valid syntax."""
    try:
        return ast.parse(expression, mode="eval")
    except SyntaxError as e:
        raise ValueError(
            f"Expression [{expression}] in rule [{rule_name}] is not valid syntax."
        ) from e


def expression_variable_names(*, expression: str, rule_name: str) -> set[str]:
    """Returns the names of the variables expression uses, raising if it is not
    valid syntax or uses syntax the engine can't evaluate. A function name, such
    as 'months' in months(12), isn't a variable."""
    tree = _parse_expression(expression=expression, rule_name=rule_name)
    function_name_nodes = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            expression_call_name(node, expression=expression, rule_name=rule_name)
            function_name_nodes.add(node.func)
            continue
        if not isinstance(node, _EXPRESSION_NODE_TYPES):
            raise ValueError(
                f"Expression [{expression}] in rule [{rule_name}] uses unsupported "
                f"syntax [{type(node).__name__}]. {EXPRESSION_SYNTAX_DESCRIPTION}"
            )
        if not isinstance(node, ast.Constant):
            continue
        constant = node.value
        if isinstance(constant, bool) or not isinstance(constant, (int, float)):
            raise ValueError(
                f"Expression [{expression}] in rule [{rule_name}] has constant "
                f"[{constant!r}]; only numeric constants are supported."
            )
        # Only floats can be infinite or NaN. math.isfinite converts an int to a
        # float, which raises OverflowError for an integer too large to convert.
        if isinstance(constant, float) and not math.isfinite(constant):
            raise ValueError(
                f"Expression [{expression}] in rule [{rule_name}] has constant "
                f"[{constant!r}], but expressions only support finite numbers."
            )
    return {
        node.id
        for node in ast.walk(tree)
        if isinstance(node, ast.Name) and node not in function_name_nodes
    }


# The TermType values, as error messages list them, e.g. ['min_term', 'max_term'].
_TERM_TYPE_VALUES = [term.value for term in TermType]


class CreditRateUnit(Enum):
    """The unit of served time a credit_rates rate is earned over."""

    DAY = "DAY"
    """Credits accrue on every day served, at rate / per_unit days of credit per
    day, rounded as the rule's rounding says, so a term is complete on the
    first day the days served plus their credits reach it."""

    MONTH = "MONTH"
    """Credits accrue month by month: every whole month served earns rate /
    per_unit days of credit, and a partial month earns a prorated share."""


class CreditRounding(Enum):
    """How a fraction of a credit day rounds when credits are counted from the
    days served."""

    DOWN = "DOWN"
    """The fraction is dropped: 23 days served at one credit per six days is 3
    credits."""

    HALF_UP = "HALF_UP"
    """A fraction of half or more rounds up to the next day: 21 days served at
    one credit per six days is 4 credits, and 20 days is 3."""

    @property
    def offset(self) -> Fraction:
        """Returns what is added to a credit count before the fraction is
        dropped: nothing for DOWN, a half for HALF_UP."""
        if self is CreditRounding.DOWN:
            return Fraction(0)
        if self is CreditRounding.HALF_UP:
            return Fraction(1, 2)
        raise ValueError(f"Unexpected credit rounding: [{self}]")

    def apply(self, credit_days: Fraction) -> int:
        """Returns credit_days rounded to whole days as this rounding says."""
        return math.floor(credit_days + self.offset)

    def carried(self, credit_days: Fraction) -> Fraction:
        """Returns the part of credit_days that apply() does not yet count as
        a whole day, the rounding's offset included, so that apply(credit_days
        + more) - apply(credit_days) equals floor(carried(credit_days) +
        more)."""
        with_offset = credit_days + self.offset
        return with_offset - math.floor(with_offset)

    @property
    def description(self) -> str:
        """Returns the rounding in words for calculation traces."""
        if self is CreditRounding.DOWN:
            return "fraction dropped"
        if self is CreditRounding.HALF_UP:
            return "half rounded up"
        raise ValueError(f"Unexpected credit rounding: [{self}]")


def credit_rate_description(*, rate: float, per_unit: int, unit: CreditRateUnit) -> str:
    """Returns the rate in words for calculation traces, e.g. '20.0 days per
    month served' or '1.0 days per 6 days served'."""
    unit_word = unit.value.lower()
    if per_unit == 1:
        return f"{rate} days per {unit_word} served"
    return f"{rate} days per {per_unit} {unit_word}s served"


@attr.define(frozen=True, kw_only=True)
class ReductionTarget:
    """A term that a reduction comes off, and the sentences it comes off for."""

    term: TermType = attr.ib(validator=attr.validators.in_(TermType))
    """The term the reduction comes off."""

    when: Condition | None = attr.ib(validator=is_opt_condition)
    """Conditions a sentence must meet for the reduction to come off this term,
    or None if it comes off this term for every sentence the rule applies to."""


def _pop_applies_to(
    yaml_dict: YAMLDict,
    *,
    field_name: str,
    parser: ConditionParser,
    rule_location: str,
) -> list[ReductionTarget]:
    """Returns the ReductionTargets in a rule's field_name mapping, which maps each
    term the reduction comes off to always, or to the when conditions a sentence
    must meet for the reduction to come off it, e.g.

        applies_to:
          max_term: always
          min_term:
            when:
              offense_category: { not_in: [A, B] }

    Args:
        yaml_dict: The rule, which holds the mapping.
        field_name: The field that holds the mapping, REDUCTION_APPLIES_TO_FIELD or
            EARNED_CREDIT_APPLIES_TO_TERMS_FIELD.
        parser: Parses conditions on sentence fields.
        rule_location: Where the rule appears, e.g. term_multipliers entry
            [standard_term_reduction], for error messages.
    """
    applies_to_dict = yaml_dict.pop_dict(field_name)
    targets = []
    for term_name in applies_to_dict.keys():
        term = TermType(term_name)
        location = f"{rule_location} {field_name} [{term.value}]"
        if applies_to_dict.peek_type(term_name) is str:
            value = applies_to_dict.pop(term_name, str)
            if value != APPLIES_TO_ALWAYS:
                raise ValueError(
                    f"The value of {location} is [{value}]. Write "
                    f"[{APPLIES_TO_ALWAYS}], or a mapping with when conditions."
                )
            targets.append(ReductionTarget(term=term, when=None))
            continue
        target_dict = applies_to_dict.pop_dict(term_name)
        targets.append(
            ReductionTarget(
                term=term,
                when=parser.parse(target_dict.pop_dict("when"), location=location),
            )
        )
        _check_no_unexpected_keys(target_dict, location=location)
    return targets


def _check_applies_to_lists_each_term_once(
    *, rule_label: str, field_name: str, applies_to: list[ReductionTarget]
) -> None:
    """Raises if applies_to lists a term more than once.

    Args:
        rule_label: Names the rule in the error, e.g. Term multiplier
            [standard_term_reduction].
        field_name: The field applies_to came from, REDUCTION_APPLIES_TO_FIELD or
            EARNED_CREDIT_APPLIES_TO_TERMS_FIELD, for the error.
        applies_to: The terms the rule's reduction comes off.
    """
    terms = [target.term.value for target in applies_to]
    duplicate_terms = sorted({term for term in terms if terms.count(term) > 1})
    if duplicate_terms:
        raise ValueError(
            f"{rule_label} lists the terms {duplicate_terms} more than once in "
            f"{field_name}. List each term once, and combine its conditions with "
            f"any_of or all_of."
        )


@attr.define(frozen=True, kw_only=True)
class TermMultiplierRule:
    """A flat reduction applied to a sentence's terms at sentencing."""

    name: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Identifier for the rule, unique within its regime."""

    description: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Plain-language explanation of what the rule does and why."""

    when: Condition | None = attr.ib(validator=is_opt_condition)
    """Conditions a sentence must meet for the rule to apply, or None if it
    applies to every sentence."""

    multiplier: float = attr.ib(validator=attr_validators.is_float_between_zero_and_one)
    """The fraction of each term left after the reduction, e.g. 0.65 for a 35%
    reduction."""

    applies_to: list[ReductionTarget] = attr.ib(
        validator=[
            attr_validators.is_non_empty_list,
            attr_validators.is_list_of(ReductionTarget),
        ]
    )
    """The terms the reduction comes off. The reduction never comes off a term
    that isn't listed."""

    statute: str | None = attr.ib(validator=attr_validators.is_opt_str)
    """Citation for the law the rule encodes, if any."""

    def __attrs_post_init__(self) -> None:
        _check_applies_to_lists_each_term_once(
            rule_label=f"Term multiplier [{self.name}]",
            field_name=REDUCTION_APPLIES_TO_FIELD,
            applies_to=self.applies_to,
        )

    @classmethod
    def from_yaml_dict(
        cls, yaml_dict: YAMLDict, *, parser: ConditionParser
    ) -> "TermMultiplierRule":
        """Returns the TermMultiplierRule defined by one term_multipliers entry."""
        name = yaml_dict.pop("name", str)
        location = f"term_multipliers entry [{name}]"
        rule = TermMultiplierRule(
            name=name,
            description=yaml_dict.pop("description", str),
            when=_pop_when(yaml_dict, parser=parser, location=location),
            multiplier=_pop_number(yaml_dict, "multiplier"),
            applies_to=_pop_applies_to(
                yaml_dict,
                field_name=REDUCTION_APPLIES_TO_FIELD,
                parser=parser,
                rule_location=location,
            ),
            statute=yaml_dict.pop_optional("statute", str),
        )
        _check_no_unexpected_keys(yaml_dict, location=location)
        return rule


@attr.define(frozen=True, kw_only=True)
class CreditRateRule:
    """Sentence-reducing credits a sentence earns for the time it serves."""

    name: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Identifier for the rule, unique within its regime."""

    description: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Plain-language explanation of what the rule does and why."""

    when: Condition | None = attr.ib(validator=is_opt_condition)
    """Conditions a sentence must meet for the rule to apply, or None if it
    applies to every sentence."""

    rate: float = attr.ib(validator=attr_validators.is_non_negative_float)
    """Credit days earned after serving the specified number of units - e.g. if
    per_unit is 6 and unit is DAY, this would be the number of credits earned per
    6 days served."""

    per_unit: int = attr.ib(validator=attr_validators.is_positive_int)
    """The denominator in a credit rate: the number of 'units' (days, months)
    that must be served before earning the credits. E.g. if the unit is days and
    the rate is "1 credit per 6 days", per_unit would be 6."""

    unit: CreditRateUnit = attr.ib(validator=attr.validators.in_(CreditRateUnit))
    """The unit of served time, DAY or MONTH, that is used for the credit rate,
    e.g. '20 credits per MONTH'."""

    rounding: CreditRounding = attr.ib(validator=attr.validators.in_(CreditRounding))
    """How a fraction of a credit day rounds when credits are counted by the
    day served. A rate per MONTH takes DOWN; its partial months prorate on
    their own."""

    applies_to: list[ReductionTarget] = attr.ib(
        validator=[
            attr_validators.is_non_empty_list,
            attr_validators.is_list_of(ReductionTarget),
        ]
    )
    """The terms the credits come off. The credits never come off a term that
    isn't listed."""

    statute: str | None = attr.ib(validator=attr_validators.is_opt_str)
    """Citation for the law the rule encodes, if any."""

    def __attrs_post_init__(self) -> None:
        _check_applies_to_lists_each_term_once(
            rule_label=f"Credit rate [{self.name}]",
            field_name=REDUCTION_APPLIES_TO_FIELD,
            applies_to=self.applies_to,
        )
        if (
            self.rounding is CreditRounding.HALF_UP
            and self.unit is not CreditRateUnit.DAY
        ):
            raise ValueError(
                f"Credit rate [{self.name}] rounds HALF_UP, which only a rate per "
                f"DAY supports; its rate is per [{self.unit.value}]."
            )

    @property
    def rate_description(self) -> str:
        """Returns the rate in words for calculation traces, e.g. '20.0 days per
        month served'."""
        return credit_rate_description(
            rate=self.rate, per_unit=self.per_unit, unit=self.unit
        )

    @classmethod
    def from_yaml_dict(
        cls, yaml_dict: YAMLDict, *, parser: ConditionParser
    ) -> "CreditRateRule":
        """Returns the CreditRateRule defined by one credit_rates entry."""
        name = yaml_dict.pop("name", str)
        location = f"credit_rates entry [{name}]"
        rule = CreditRateRule(
            name=name,
            description=yaml_dict.pop("description", str),
            when=_pop_when(yaml_dict, parser=parser, location=location),
            rate=_pop_number(yaml_dict, "rate"),
            per_unit=yaml_dict.pop("per_unit", int),
            unit=CreditRateUnit(yaml_dict.pop("unit", str)),
            rounding=CreditRounding(
                yaml_dict.pop_optional("rounding", str) or CreditRounding.DOWN.value
            ),
            applies_to=_pop_applies_to(
                yaml_dict,
                field_name=REDUCTION_APPLIES_TO_FIELD,
                parser=parser,
                rule_location=location,
            ),
            statute=yaml_dict.pop_optional("statute", str),
        )
        _check_no_unexpected_keys(yaml_dict, location=location)
        return rule


@attr.define(frozen=True, kw_only=True)
class EarningStopsRule:
    """Which sanctions stop a sentence's release credits under a regime. A
    regime without this block accepts no earning stops at all."""

    kinds: frozenset[EarningStopKind] = attr.ib(
        validator=attr_validators.is_frozenset_of(EarningStopKind)
    )
    """The kinds of sanction that stop earning. A stop of any other kind is
    rejected."""

    def __attrs_post_init__(self) -> None:
        if not self.kinds:
            raise ValueError(
                "earning_stops lists no kinds of stops. List one or more in its "
                "kinds field in the YAML."
            )

    @classmethod
    def from_yaml_dict(
        cls, yaml_dict: YAMLDict, *, kind_class: type[EarningStopKind]
    ) -> "EarningStopsRule":
        """Returns the EarningStopsRule defined by a regime's earning_stops, with
        each kind parsed as the state's kind_class."""
        kinds = set()
        for kind in yaml_dict.pop_list("kinds", str):
            try:
                kinds.add(kind_class(kind))
            except ValueError as e:
                raise ValueError(
                    f"earning_stops names kind [{kind}], but the state's kinds are "
                    f"{[k.value for k in kind_class]}."
                ) from e
        rule = EarningStopsRule(kinds=frozenset(kinds))
        _check_no_unexpected_keys(yaml_dict, location="earning_stops")
        return rule


@attr.define(frozen=True, kw_only=True)
class EarningDelayRule:
    """A rule that holds a sentence's credits back until a date computed from
    the sentence itself, with no sanction behind it."""

    name: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Identifier for the rule, unique within its regime."""

    description: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Plain-language explanation of what the rule does and why."""

    when: Condition | None = attr.ib(validator=is_opt_condition)
    """Conditions a sentence must meet for the rule to apply, or None if it
    applies to every sentence."""

    earning_starts: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """A date expression over sentence_start_date and sentence_length_days
    giving the first day the sentence earns, e.g.
    "sentence_start_date + sentence_length_days / 2 / 4"."""

    statute: str | None = attr.ib(validator=attr_validators.is_opt_str)
    """Citation for the law the rule encodes, if any."""

    def __attrs_post_init__(self) -> None:
        unknown_names = expression_variable_names(
            expression=self.earning_starts, rule_name=self.name
        ) - {SENTENCE_START_DATE_VARIABLE, SENTENCE_LENGTH_DAYS_VARIABLE}
        if unknown_names:
            raise ValueError(
                f"Earning delay [{self.name}] uses {sorted(unknown_names)} in "
                f"earning_starts, but it can only use "
                f"[{SENTENCE_START_DATE_VARIABLE}] and "
                f"[{SENTENCE_LENGTH_DAYS_VARIABLE}]."
            )

    @classmethod
    def from_yaml_dict(
        cls, yaml_dict: YAMLDict, *, parser: ConditionParser
    ) -> "EarningDelayRule":
        """Returns the EarningDelayRule defined by one earning_delays entry."""
        name = yaml_dict.pop("name", str)
        location = f"earning_delays entry [{name}]"
        rule = EarningDelayRule(
            name=name,
            description=yaml_dict.pop("description", str),
            when=_pop_when(yaml_dict, parser=parser, location=location),
            earning_starts=yaml_dict.pop("earning_starts", str),
            statute=yaml_dict.pop_optional("statute", str),
        )
        _check_no_unexpected_keys(yaml_dict, location=location)
        return rule


@attr.define(frozen=True, kw_only=True)
class CreditCapRule:
    """A ceiling on the credits a sentence can earn against its terms."""

    name: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Identifier for the rule, unique within its regime."""

    description: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Plain-language explanation of what the rule does and why."""

    when: Condition | None = attr.ib(validator=is_opt_condition)
    """Conditions a sentence must meet for the rule to apply, or None if it
    applies to every sentence."""

    max_credit_days: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """An arithmetic expression over sentence_length_days, the length of the term
    being capped, e.g. "sentence_length_days * 0.58"."""

    binds: frozenset[TermType] = attr.ib(
        validator=attr_validators.is_frozenset_of(TermType)
    )
    """The terms whose credits the cap limits. Credits against any other term
    are uncapped."""

    statute: str | None = attr.ib(validator=attr_validators.is_opt_str)
    """Citation for the law the rule encodes, if any."""

    def __attrs_post_init__(self) -> None:
        if not self.binds:
            raise ValueError(
                f"Credit cap [{self.name}] binds no terms. List one or more of "
                f"{_TERM_TYPE_VALUES} in binds."
            )
        unknown_names = expression_variable_names(
            expression=self.max_credit_days, rule_name=self.name
        ) - {SENTENCE_LENGTH_DAYS_VARIABLE}
        if unknown_names:
            raise ValueError(
                f"Credit cap [{self.name}] uses {sorted(unknown_names)} in "
                f"max_credit_days, but it can only use "
                f"[{SENTENCE_LENGTH_DAYS_VARIABLE}]."
            )

    @classmethod
    def from_yaml_dict(
        cls, yaml_dict: YAMLDict, *, parser: ConditionParser
    ) -> "CreditCapRule":
        """Returns the CreditCapRule defined by one credit_caps entry."""
        name = yaml_dict.pop("name", str)
        location = f"credit_caps entry [{name}]"
        rule = CreditCapRule(
            name=name,
            description=yaml_dict.pop("description", str),
            when=_pop_when(yaml_dict, parser=parser, location=location),
            max_credit_days=yaml_dict.pop("max_credit_days", str),
            binds=frozenset(
                TermType(term) for term in yaml_dict.pop_list("binds", str)
            ),
            statute=yaml_dict.pop_optional("statute", str),
        )
        _check_no_unexpected_keys(yaml_dict, location=location)
        return rule


class EarnedCreditTermSelectionStrategy(Enum):
    """How the calculator selects the terms an earned credit reduces. Each strategy
    says which of the credit's fields (its specified terms or its date range) the
    calculator checks to find applicable terms."""

    ACTIVE_SENTENCES = "active_sentences"
    """A credit applies to every sentence that was active during the time range
    associated with the credit. Sentences that only overlap part of the time will
    have the credit scaled -- so a sentence starting on the 15th of a month would
    only get half of a credit that was associated with that whole month. This is
    typically used for credits that recur regularly, like statutory good time or
    work time.
    Using this reduction strategy, any specified terms are ignored, and only
    terms overlapping with the credit's date range (which also meet any additional
    criteria) will be reduced."""

    SPECIFIED_TERMS = "specified_terms"
    """The specific terms the state attached the credit to (e.g. "the min term of
    sentence S3"). Using this reduction strategy, ONLY terms listed in the
    specified terms will be reduced. If a term is specified explicitly but is not
    eligible because it doesn't meet the criteria (e.g. the min term of a
    sentence not eligible for credits of the min), an error will be thrown.
    Typically terms are specified explicitly for merit credits, like completing a
    program, and not for recurring grants like statutory good time.
    A credit having specified terms may also have a time range associated with it --
    this just says that the calculator should check the terms list, not the date
    range."""


@attr.define(frozen=True, kw_only=True)
class EarnedCreditRule:
    """Says which sentences and terms credits of certain types reduce."""

    name: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Identifier for the rule, unique within its regime."""

    description: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Plain-language explanation of what the rule does and why."""

    when: Condition | None = attr.ib(validator=is_opt_condition)
    """Conditions a sentence must meet for the rule to apply, or None if it
    applies to every sentence."""

    credit_types: frozenset[CreditType] = attr.ib(
        validator=attr_validators.is_frozenset_of(CreditType)
    )
    """The types of credit the rule covers. The first rule that covers a credit's
    type and whose conditions a sentence meets decides how the credit reduces
    that sentence."""

    term_selection_strategy: EarnedCreditTermSelectionStrategy = attr.ib(
        validator=attr.validators.in_(EarnedCreditTermSelectionStrategy)
    )
    """How to determine which terms the credit will reduce. For instance, it might
    only reduce terms explicitly specified in a list, or it might reduce all
    credit-eligible terms that overlap with the credit's date range."""

    applies_to_terms: list[ReductionTarget] = attr.ib(
        validator=[
            attr_validators.is_non_empty_list,
            attr_validators.is_list_of(ReductionTarget),
        ]
    )
    """Conditions determining which terms can be reduced. For instance, a credit might
    always reduce the max term of a sentence it's applied to, but only reduce the min
    for non-violent offenses. These conditions typically correspond to statutory
    constraints."""

    statute: str | None = attr.ib(validator=attr_validators.is_opt_str)
    """Citation for the law the rule encodes, if any."""

    def __attrs_post_init__(self) -> None:
        if not self.credit_types:
            raise ValueError(
                f"Earned credit rule [{self.name}] covers no credit types. List "
                f"one or more in credit_types."
            )
        _check_applies_to_lists_each_term_once(
            rule_label=f"Earned credit rule [{self.name}]",
            field_name=EARNED_CREDIT_APPLIES_TO_TERMS_FIELD,
            applies_to=self.applies_to_terms,
        )

    @classmethod
    def from_yaml_dict(
        cls,
        yaml_dict: YAMLDict,
        *,
        parser: ConditionParser,
        credit_type_class: type[CreditType],
    ) -> "EarnedCreditRule":
        """Returns the EarnedCreditRule defined by one earned_credits entry.

        Args:
            yaml_dict: The entry.
            parser: Parses conditions on sentences.
            credit_type_class: The enum of the credit types the regime's state
                uses, which the entry's credit_types must name.
        """
        name = yaml_dict.pop("name", str)
        location = f"earned_credits entry [{name}]"
        rule = EarnedCreditRule(
            name=name,
            description=yaml_dict.pop("description", str),
            when=_pop_when(yaml_dict, parser=parser, location=location),
            credit_types=frozenset(
                parse_credit_type(
                    credit_type_class=credit_type_class, credit_type_code=raw_name
                )
                for raw_name in yaml_dict.pop_list("credit_types", str)
            ),
            term_selection_strategy=EarnedCreditTermSelectionStrategy(
                yaml_dict.pop("term_selection_strategy", str)
            ),
            applies_to_terms=_pop_applies_to(
                yaml_dict,
                field_name=EARNED_CREDIT_APPLIES_TO_TERMS_FIELD,
                parser=parser,
                rule_location=location,
            ),
            statute=yaml_dict.pop_optional("statute", str),
        )
        _check_no_unexpected_keys(yaml_dict, location=location)
        return rule


@attr.define(frozen=True, kw_only=True)
class ProjectedDateCondition:
    """Conditions on a calculation that a projected date's rule or floor needs to
    apply. If both a values and sentence condition are set, both must hold."""

    values_condition: Condition | None = attr.ib(validator=is_opt_condition)
    """Conditions on the values in PROJECTED_DATE_VALUE_TYPES and the fields of
    the state's Person, or None."""

    sentence_condition: Condition | None = attr.ib(validator=is_opt_condition)
    """Conditions on sentence fields that some single sentence on the controlling
    path must meet, or None."""

    def __attrs_post_init__(self) -> None:
        if self.values_condition is None and self.sentence_condition is None:
            raise ValueError("A ProjectedDateCondition must set at least one part.")

    @classmethod
    def from_yaml_dict(
        cls,
        when_dict: YAMLDict,
        *,
        values_parser: ConditionParser,
        sentence_parser: ConditionParser,
        location: str,
    ) -> "ProjectedDateCondition":
        """Returns the ProjectedDateCondition a projected date's when mapping
        defines.

        Args:
            when_dict: The when mapping.
            values_parser: Parses the conditions on calculation values.
            sentence_parser: Parses the conditions under SENTENCE_CONDITION_KEY.
            location: Where the when mapping appears, for error messages.
        """
        sentence_dict = when_dict.pop_dict_optional(SENTENCE_CONDITION_KEY)
        return ProjectedDateCondition(
            values_condition=(
                values_parser.parse(when_dict, location=location) if when_dict else None
            ),
            sentence_condition=(
                sentence_parser.parse(sentence_dict, location=location)
                if sentence_dict is not None
                else None
            ),
        )


def _pop_projected_date_when(
    yaml_dict: YAMLDict,
    *,
    values_parser: ConditionParser,
    sentence_parser: ConditionParser,
    location: str,
) -> ProjectedDateCondition | None:
    """Returns the ProjectedDateCondition in a projected date rule's or floor's
    when mapping, or None if it has no when or it is empty, meaning it always
    applies.

    Args:
        yaml_dict: The rule or floor.
        values_parser: Parses the conditions on calculation values.
        sentence_parser: Parses the conditions under SENTENCE_CONDITION_KEY.
        location: Where the rule or floor appears, for error messages.
    """
    when_dict = yaml_dict.pop_dict_optional("when")
    if not when_dict:
        return None
    return ProjectedDateCondition.from_yaml_dict(
        when_dict,
        values_parser=values_parser,
        sentence_parser=sentence_parser,
        location=location,
    )


@attr.define(frozen=True, kw_only=True)
class DateFloor:
    """A lower bound on a projected date: when the floor's conditions hold, the
    computed date is moved up to the floor date if it falls earlier."""

    date: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The date to use as the floor, e.g. parole_eligibility_date."""

    when: ProjectedDateCondition | None = attr.ib(
        validator=attr_validators.is_opt(ProjectedDateCondition)
    )
    """Conditions that must hold for the floor to apply, or None if it always
    applies."""


class ReleaseDayShiftDirection(Enum):
    """Which way a release date moves off a weekend or holiday."""

    NEXT_WORKDAY = "NEXT_WORKDAY"
    """Forward to the first workday on or after the date."""

    PREVIOUS_WORKDAY = "PREVIOUS_WORKDAY"
    """Back to the last workday on or before the date."""

    NONE = "NONE"
    """The date is never moved."""


@attr.define(frozen=True, kw_only=True)
class DateFormulaRule:
    """A formula that computes one projected date (e.g. a parole eligibility
    date) from the calculation's values and other projected dates."""

    name: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Identifier for the rule, unique within its regime."""

    description: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Plain-language explanation of what the rule does and why."""

    when: ProjectedDateCondition | None = attr.ib(
        validator=attr_validators.is_opt(ProjectedDateCondition)
    )
    """Conditions that must hold for the rule to apply, or None if it always
    applies."""

    formula: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The expression that computes the date, e.g.
    "earliest_start_date + adjusted_min_days"."""

    floor: DateFloor | None = attr.ib(validator=attr_validators.is_opt(DateFloor))
    """A date the result may not fall before, or None."""

    release_day_shift: ReleaseDayShiftDirection = attr.ib(
        validator=attr.validators.in_(ReleaseDayShiftDirection)
    )
    """Which way the date moves when it falls on a weekend or holiday, as a
    release set on that day would. NONE for a date that is not a release day
    or that the state leaves where it falls."""

    statute: str | None = attr.ib(validator=attr_validators.is_opt_str)
    """Citation for the law the rule encodes, if any."""

    @property
    def condition_value_names(self) -> frozenset[str]:
        """Returns the names of the values the rule's conditions and its floor's
        conditions read, including the dates they compare against by name.
        Conditions on sentence fields are left out."""
        conditions = [
            self.when,
            self.floor.when if self.floor is not None else None,
        ]
        return frozenset(
            name
            for condition in conditions
            if condition is not None and condition.values_condition is not None
            for name in condition_field_names(condition.values_condition)
        )

    @classmethod
    def from_yaml_dict(
        cls,
        yaml_dict: YAMLDict,
        *,
        date_name: str,
        values_parser: ConditionParser,
        sentence_parser: ConditionParser,
    ) -> "DateFormulaRule":
        """Returns the DateFormulaRule for a projected date.
        A rule without a name, which a date with a single rule may leave out,
        takes the date's name.

        Args:
            yaml_dict: The rule.
            date_name: The projected date the rule computes.
            values_parser: Parses conditions on calculation values.
            sentence_parser: Parses conditions on sentence fields.
        """
        name = yaml_dict.pop_optional("name", str) or date_name
        location = f"projected date [{date_name}] entry [{name}]"
        floor_dict = yaml_dict.pop_dict_optional("floor")
        floor = None
        if floor_dict is not None:
            floor_location = f"the floor of {location}"
            floor = DateFloor(
                date=floor_dict.pop("date", str),
                when=_pop_projected_date_when(
                    floor_dict,
                    values_parser=values_parser,
                    sentence_parser=sentence_parser,
                    location=floor_location,
                ),
            )
            _check_no_unexpected_keys(floor_dict, location=floor_location)
        rule = DateFormulaRule(
            name=name,
            description=yaml_dict.pop("description", str),
            when=_pop_projected_date_when(
                yaml_dict,
                values_parser=values_parser,
                sentence_parser=sentence_parser,
                location=location,
            ),
            formula=yaml_dict.pop("formula", str),
            floor=floor,
            release_day_shift=ReleaseDayShiftDirection(
                yaml_dict.pop_optional("release_day_shift", str)
                or ReleaseDayShiftDirection.NONE.value
            ),
            statute=yaml_dict.pop_optional("statute", str),
        )
        _check_no_unexpected_keys(yaml_dict, location=location)
        return rule


def _names_read_by_date_rules(date_rules: list[DateFormulaRule]) -> set[str]:
    """Returns every name the rules' formulas, floors, and conditions read:
    calculation values, projected dates, and projected durations alike."""
    names: set[str] = set()
    for rule in date_rules:
        names |= expression_variable_names(expression=rule.formula, rule_name=rule.name)
        if rule.floor is not None:
            names.add(rule.floor.date)
        names |= rule.condition_value_names
    return names


def _check_rule_order(
    *,
    regime_name: str,
    section: str,
    rules: (
        list[TermMultiplierRule]
        | list[CreditRateRule]
        | list[CreditCapRule]
        | list[EarningDelayRule]
        | list[DateFormulaRule]
    ),
    requires_unconditional_last_rule: bool,
) -> None:
    """Raises if a rule without conditions, which applies to everything, comes
    before other rules in section, or if requires_unconditional_last_rule and the
    last rule has conditions."""
    for rule in rules[:-1]:
        if rule.when is None:
            raise ValueError(
                f"Law regime [{regime_name}] has rule [{rule.name}] in {section} "
                f"with no when conditions, so the rules after it never apply. Move "
                f"it to the end of {section}."
            )
    if requires_unconditional_last_rule and rules and rules[-1].when is not None:
        raise ValueError(
            f"Law regime [{regime_name}] has when conditions on [{rules[-1].name}], "
            f"the last rule in {section}, so sentences that match no rule get no "
            f"reduction. Add a last rule without when conditions for every other "
            f"sentence."
        )


class DurationTermSource(Enum):
    """The term a projected duration is a fraction of."""

    UNADJUSTED_MAX_TERM = "unadjusted_max_term"
    """The controlling path's max terms as the court imposed them, before any
    reduction, added up by years, months, and days."""


@attr.define(frozen=True, kw_only=True)
class DurationRule:
    """A rule that computes one projected duration, e.g. a community supervision
    term, as a fraction of a term. The term is divided the way a hand worksheet
    divides years, months, and days, and the result is rounded the way the rule
    says."""

    name: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Identifier for the rule, unique within its regime."""

    description: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Plain-language explanation of what the rule does and why."""

    of: DurationTermSource = attr.ib(validator=attr.validators.in_(DurationTermSource))
    """The term the duration is a fraction of."""

    divisor: int = attr.ib(validator=attr_validators.is_positive_int)
    """What the term is divided by, e.g. 7 for one seventh."""

    whole_months: bool = attr.ib(validator=attr_validators.is_bool)
    """Whether the duration is kept in whole months, with the days of the
    division dropped or rounded up to a month, rather than in years, months,
    and days."""

    round_up_at_days: int | None = attr.ib(
        validator=attr_validators.is_opt_positive_int
    )
    """With whole_months, the days of the division at which the duration rounds
    up to the next month, or None to always drop them."""

    minimum_months: int | None = attr.ib(validator=attr_validators.is_opt_positive_int)
    """With whole_months, the fewest months the duration can be, or None for no
    minimum."""

    statute: str | None = attr.ib(validator=attr_validators.is_opt_str)
    """Citation for the law the rule encodes, if any."""

    def __attrs_post_init__(self) -> None:
        if self.whole_months:
            return
        whole_month_keys = [
            key
            for key, value in (
                ("round_up_at_days", self.round_up_at_days),
                ("minimum_months", self.minimum_months),
            )
            if value is not None
        ]
        if whole_month_keys:
            raise ValueError(
                f"Duration rule [{self.name}] sets {whole_month_keys}, which only "
                f"apply to a duration kept in whole months, but keeps the days. Set "
                f"whole_months or remove them."
            )

    @classmethod
    def from_yaml_dict(
        cls, yaml_dict: YAMLDict, *, duration_name: str
    ) -> "DurationRule":
        """Returns the DurationRule for a projected duration. A rule without a
        name takes the duration's name.

        Args:
            yaml_dict: The rule.
            duration_name: The projected duration the rule computes.
        """
        name = yaml_dict.pop_optional("name", str) or duration_name
        location = f"projected duration [{duration_name}] entry [{name}]"
        rule = DurationRule(
            name=name,
            description=yaml_dict.pop("description", str),
            of=DurationTermSource(yaml_dict.pop("of", str)),
            divisor=yaml_dict.pop("divisor", int),
            whole_months=yaml_dict.pop("whole_months", bool),
            round_up_at_days=yaml_dict.pop_optional("round_up_at_days", int),
            minimum_months=yaml_dict.pop_optional("minimum_months", int),
            statute=yaml_dict.pop_optional("statute", str),
        )
        _check_no_unexpected_keys(yaml_dict, location=location)
        return rule


@attr.define(frozen=True, kw_only=True)
class LawRegime:
    """A collection of rules for a specific law regime.

    A regime shortens sentences with term_multipliers or credit_rates, not both,
    or doesn't shorten them at all.
    """

    name: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Identifier for the regime, e.g. SB_413: the name of its YAML file without
    the extension, uppercased."""

    description: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Human-readable explanation of the regime."""

    effective_date: datetime.date = attr.ib(validator=attr_validators.is_date)
    """Date the law this regime encodes took effect."""

    use_calendar_term_conversion: bool = attr.ib(validator=attr_validators.is_bool)
    """Whether to use the real calendar, counting from the sentence's start date,
    rather than the flat days_per_year and days_per_month below. It decides how a
    term converts to days, so a one year term starting 2024-01-01 is 366 days,
    and how credits on time served accrue, by calendar month."""

    days_per_month: float = attr.ib(validator=attr_validators.is_positive_float)
    """Days in a month. Credits on jail credit time always accrue once per this
    many days. Flat term conversion and credits on time served also use it, but
    only when use_calendar_term_conversion is off."""

    days_per_year: float = attr.ib(validator=attr_validators.is_positive_float)
    """Days in a year for flat term conversion. Unused when
    use_calendar_term_conversion is on."""

    months_to_days: list[int] | None = attr.ib(
        validator=attr.validators.optional(attr_validators.is_list_of(int))
    )
    """The days in 1 through 12 months, in order, for flat term conversion by a
    state whose fixed table is not a multiple of days_per_month. Months past 12
    count as whole years of the 12-month entry. None to convert months as
    months × days_per_month. A projected duration also reads it, to turn the
    leftover months of a divided term into days, as does a projected date
    that uses UNADJUSTED_MAX_DAYS_BY_TABLE_VALUE. With
    use_calendar_term_conversion on, it is allowed only when one of those
    reads it."""

    term_multipliers: list[TermMultiplierRule] = attr.ib(
        validator=attr_validators.is_list_of(TermMultiplierRule)
    )
    """Flat reductions applied at sentencing. The first rule whose conditions a
    sentence meets applies."""

    credit_rates: list[CreditRateRule] = attr.ib(
        validator=attr_validators.is_list_of(CreditRateRule)
    )
    """Credits earned per month served. The first rule whose conditions a
    sentence meets applies."""

    # TODO(NV-54): Apply the most conservative cap that applies to a sentence or
    # group of sentences, rather than the first match, once a regime has more
    # than one cap.
    credit_caps: list[CreditCapRule] = attr.ib(
        validator=attr_validators.is_list_of(CreditCapRule)
    )
    """Ceilings on the credits from credit_rates. The first rule whose conditions
    a sentence meets applies, and a sentence that meets none is uncapped."""

    earned_credits: list[EarnedCreditRule] = attr.ib(
        validator=attr_validators.is_list_of(EarnedCreditRule)
    )
    """Rules for the credits the state has recorded. For each sentence and credit,
    the first rule that covers the credit's type and whose conditions the sentence
    meets decides whether and how the credit reduces the sentence."""
    earning_stops: EarningStopsRule | None = attr.ib(
        validator=attr.validators.optional(
            attr.validators.instance_of(EarningStopsRule)
        )
    )
    """The sanctions that stop the credits from credit_rates for a number of
    days, or None for a regime that accepts no earning stops."""

    earning_delays: list[EarningDelayRule] = attr.ib(
        validator=attr_validators.is_list_of(EarningDelayRule)
    )
    """Rules that hold a sentence's credits back until a date computed from the
    sentence. The first rule whose conditions a sentence meets applies, and a
    sentence that meets none earns from its start."""

    projected_dates: dict[str, list[DateFormulaRule]] = attr.ib(
        validator=attr_validators.is_dict_where_each(
            key_validator=attr_validators.is_str,
            value_validator=attr_validators.is_non_empty_list_of(DateFormulaRule),
        )
    )
    """The rules for each projected date, keyed by the date's name, e.g.
    parole_eligibility_date. The first rule whose conditions hold computes the
    date, and a date with no matching rule is left out of the calculation."""

    projected_durations: dict[str, DurationRule] = attr.ib(
        validator=attr_validators.is_dict_where_each(
            key_validator=attr_validators.is_str,
            value_validator=attr.validators.instance_of(DurationRule),
        )
    )
    """The rule for each projected duration, keyed by the duration's name, e.g.
    community_supervision_term. A date formula adds a duration to a date by
    name."""

    @property
    def all_rule_names(self) -> list[str]:
        """Returns the names of every rule in the regime."""
        return [
            *(rule.name for rule in self.term_multipliers),
            *(rule.name for rule in self.credit_rates),
            *(rule.name for rule in self.credit_caps),
            *(rule.name for rule in self.earned_credits),
            *(rule.name for rule in self.earning_delays),
            *(rule.name for rules in self.projected_dates.values() for rule in rules),
            *(rule.name for rule in self.projected_durations.values()),
        ]

    @property
    def _projected_date_conditions(self) -> list[ProjectedDateCondition]:
        """Returns the conditions on every projected date rule and floor."""
        date_rules = [rule for rules in self.projected_dates.values() for rule in rules]
        date_conditions = [
            *(rule.when for rule in date_rules),
            *(rule.floor.when for rule in date_rules if rule.floor is not None),
        ]
        return [condition for condition in date_conditions if condition is not None]

    @property
    def sentence_condition_field_names(self) -> list[str]:
        """Returns the names of the sentence fields the regime's conditions read,
        sorted, e.g. ["offense_category", "offense_group", "offense_id"]."""
        conditions: list[Condition | None] = [
            *(rule.when for rule in self.term_multipliers),
            *(rule.when for rule in self.credit_rates),
            *(rule.when for rule in self.credit_caps),
            *(rule.when for rule in self.earned_credits),
            *(rule.when for rule in self.earning_delays),
            *(
                target.when
                for rule in self.term_multipliers
                for target in rule.applies_to
            ),
            *(target.when for rule in self.credit_rates for target in rule.applies_to),
            *(
                target.when
                for rule in self.earned_credits
                for target in rule.applies_to_terms
            ),
            *(
                date_condition.sentence_condition
                for date_condition in self._projected_date_conditions
            ),
        ]
        return sorted(
            {
                field
                for condition in conditions
                if condition is not None
                for field in condition_field_names(condition)
            }
        )

    @property
    def _projected_date_value_names(self) -> set[str]:
        """Returns every name the projected dates' formulas, floors, and
        conditions read."""
        return set().union(
            *(
                _names_read_by_date_rules(date_rules)
                for date_rules in self.projected_dates.values()
            )
        )

    @property
    def person_condition_field_names(self) -> list[str]:
        """Returns the names of the person fields the regime's projected date
        conditions read, sorted, e.g. ["is_temporary_release_eligible"]. The
        calculation values and projected dates those conditions can also
        compare are left out."""
        return sorted(
            {
                field
                for date_condition in self._projected_date_conditions
                if date_condition.values_condition is not None
                for field in condition_field_names(date_condition.values_condition)
                if field not in PROJECTED_DATE_VALUE_TYPES
                and field not in self.projected_dates
            }
        )

    @property
    def projected_date_evaluation_order(self) -> list[str]:
        """Returns the names of the projected dates ordered so that every date
        comes after the dates its formulas, floors, and conditions use, raising
        if the dates depend on each other in a cycle."""
        dependencies = {
            date_name: _names_read_by_date_rules(date_rules) & set(self.projected_dates)
            for date_name, date_rules in self.projected_dates.items()
        }
        try:
            return list(TopologicalSorter(dependencies).static_order())
        except CycleError as e:
            # CycleError lists each date before the date that uses it.
            cycle = list(reversed(e.args[1]))
            raise ValueError(
                f"Law regime [{self.name}] has projected dates that depend on each "
                f"other in a cycle, where each date's formula, floor, or conditions "
                f"use the next: [{' -> '.join(cycle)}]. Change the formulas, "
                f"floors, or conditions so no date depends on itself."
            ) from e

    def _check_months_to_days(self) -> None:
        """Raises if the months_to_days table is malformed, would go unused, or
        is missing while a projected duration or date reads it."""
        is_read_by_a_date = (
            UNADJUSTED_MAX_DAYS_BY_TABLE_VALUE in self._projected_date_value_names
        )
        if self.months_to_days is None:
            if self.projected_durations:
                raise ValueError(
                    f"Law regime [{self.name}] has projected durations, which turn "
                    f"the leftover months of a divided term into days by the "
                    f"months_to_days table, but no table. Add months_to_days."
                )
            if is_read_by_a_date:
                raise ValueError(
                    f"Law regime [{self.name}] has a projected date that reads "
                    f"[{UNADJUSTED_MAX_DAYS_BY_TABLE_VALUE}], which counts the max "
                    f"term by the months_to_days table, but no table. Add "
                    f"months_to_days."
                )
            return
        if len(self.months_to_days) != MONTHS_PER_YEAR or any(
            days <= previous_days
            for previous_days, days in zip(
                [0, *self.months_to_days], self.months_to_days
            )
        ):
            raise ValueError(
                f"Law regime [{self.name}] has months_to_days {self.months_to_days}, "
                f"but the table must give the days in 1 through {MONTHS_PER_YEAR} "
                f"months, each more than the last."
            )
        if (
            self.use_calendar_term_conversion
            and not self.projected_durations
            and not is_read_by_a_date
        ):
            raise ValueError(
                f"Law regime [{self.name}] has a months_to_days table, but "
                f"use_calendar_term_conversion is on, so terms convert by the "
                f"calendar, and no projected duration or date reads the table, so "
                f"it is never read. Remove one of them."
            )

    def release_day_shift(
        self, *, date_name: str, rule_name: str
    ) -> ReleaseDayShiftDirection:
        """Returns which way the rule named rule_name for the projected date
        date_name moves the date off a weekend or holiday. Each rule declares
        its own direction, so a date that is a release under one rule and a
        status change under another moves only when the release rule computed
        it."""
        for rule in self.projected_dates[date_name]:
            if rule.name == rule_name:
                return rule.release_day_shift
        raise ValueError(
            f"Regime [{self.name}] has no rule [{rule_name}] for projected date "
            f"[{date_name}]."
        )

    def __attrs_post_init__(self) -> None:
        self._check_months_to_days()
        if self.term_multipliers and self.credit_rates:
            raise ValueError(
                f"Law regime [{self.name}] has both term_multipliers and "
                f"credit_rates. A regime shortens sentences one way; remove one."
            )
        if self.credit_caps and not self.credit_rates:
            raise ValueError(
                f"Law regime [{self.name}] has credit_caps but no credit_rates, so "
                f"there are no credits to cap. Add credit_rates or remove "
                f"credit_caps."
            )
        if self.earning_stops is not None and not self.credit_rates:
            raise ValueError(
                f"Law regime [{self.name}] has earning_stops but no credit_rates, "
                f"so there are no credits to stop. Add credit_rates or remove "
                f"earning_stops."
            )
        if self.earning_delays and not self.credit_rates:
            raise ValueError(
                f"Law regime [{self.name}] has earning_delays but no credit_rates, "
                f"so there are no credits to delay. Add credit_rates or remove "
                f"earning_delays."
            )
        _check_rule_order(
            regime_name=self.name,
            section="term_multipliers",
            rules=self.term_multipliers,
            requires_unconditional_last_rule=True,
        )
        _check_rule_order(
            regime_name=self.name,
            section="credit_rates",
            rules=self.credit_rates,
            requires_unconditional_last_rule=True,
        )
        _check_rule_order(
            regime_name=self.name,
            section="credit_caps",
            rules=self.credit_caps,
            requires_unconditional_last_rule=False,
        )
        _check_rule_order(
            regime_name=self.name,
            section="earning_delays",
            rules=self.earning_delays,
            requires_unconditional_last_rule=False,
        )
        for date_name, date_rules in self.projected_dates.items():
            self._check_projected_date(date_name=date_name, date_rules=date_rules)
        for duration_name in self.projected_durations:
            self._check_projected_duration(duration_name)
        # Raises if the projected dates depend on each other in a cycle.
        _ = self.projected_date_evaluation_order
        rule_names = self.all_rule_names
        duplicate_names = sorted({n for n in rule_names if rule_names.count(n) > 1})
        if duplicate_names:
            raise ValueError(
                f"Law regime [{self.name}] has duplicate rule names: "
                f"{duplicate_names}."
            )

    def _check_projected_date(
        self, *, date_name: str, date_rules: list[DateFormulaRule]
    ) -> None:
        """Raises if date_name's rules are out of order or use a formula or floor
        that refers to something other than a calculation value or projected
        date."""
        if date_name in PROJECTED_DATE_VALUE_TYPES:
            raise ValueError(
                f"Law regime [{self.name}] has a projected date named "
                f"[{date_name}], which is already the name of a calculation value. "
                f"Rename the projected date."
            )
        _check_rule_order(
            regime_name=self.name,
            section=f"projected date [{date_name}]",
            rules=date_rules,
            requires_unconditional_last_rule=False,
        )
        available_names = {
            *PROJECTED_DATE_VALUE_TYPES,
            *self.projected_dates,
            *self.projected_durations,
        }
        available_dates = {
            *self.projected_dates,
            *(
                name
                for name, value_type in PROJECTED_DATE_VALUE_TYPES.items()
                if value_type is datetime.date
            ),
        }
        for rule in date_rules:
            unknown_names = (
                expression_variable_names(expression=rule.formula, rule_name=rule.name)
                - available_names
            )
            if unknown_names:
                raise ValueError(
                    f"Rule [{rule.name}] uses {sorted(unknown_names)} in its formula, "
                    f"which are neither calculation values, projected dates, nor "
                    f"projected durations. "
                    f"Available names: {sorted(available_names)}."
                )
            if rule.floor is None:
                continue
            if rule.floor.date == date_name:
                raise ValueError(
                    f"Rule [{rule.name}] has a floor on its own date [{date_name}]. "
                    f"A floor must be a different date."
                )
            if rule.floor.date not in available_dates:
                raise ValueError(
                    f"Rule [{rule.name}] has a floor on [{rule.floor.date}], which "
                    f"is not a date. Available dates: {sorted(available_dates)}."
                )

    def _check_projected_duration(self, duration_name: str) -> None:
        """Raises if duration_name is already the name of a calculation value or
        a projected date, which a formula could not tell it apart from."""
        if (
            duration_name in PROJECTED_DATE_VALUE_TYPES
            or duration_name in self.projected_dates
        ):
            raise ValueError(
                f"Law regime [{self.name}] has a projected duration named "
                f"[{duration_name}], which is already the name of a calculation "
                f"value or a projected date. Rename the projected duration."
            )

    @staticmethod
    def name_for_yaml_path(yaml_path: str | Path) -> str:
        """Returns the name of the regime defined in the YAML file at yaml_path,
        e.g. SB_413 for .../us_nv/sb_413.yaml."""
        return Path(yaml_path).stem.upper()

    @classmethod
    def from_yaml(
        cls,
        yaml_path: str | Path,
        *,
        sentence_class: type[Sentence],
        person_class: type[Person],
        credit_type_class: type[CreditType],
        earning_stop_kind_class: type[EarningStopKind],
        shared_conditions: Mapping[str, Condition],
    ) -> "LawRegime":
        """Returns the LawRegime defined in the YAML file at yaml_path, after
        checking the file against the regime JSON schema.

        Args:
            yaml_path: Path of the regime's YAML file, whose name gives the
                regime its name.
            sentence_class: The Sentence subclass for the regime's state, whose
                fields conditions on sentences can compare.
            person_class: The Person subclass for the regime's state, whose
                fields a projected date's conditions can compare.
            credit_type_class: The enum of the regime's state's earned credit
                types, which the earned_credits rules name.
            earning_stop_kind_class: The EarningStopKind subclass for the
                regime's state, whose members earning_stops can name.
            shared_conditions: The state's named conditions, which the regime's
                conditions can refer to.
        """
        yaml_dict = yaml_dict_from_path_with_unique_keys(yaml_path)
        _validate_against_schema(yaml_dict, LAW_REGIME_SCHEMA_PATH)

        sentence_field_types = sentence_condition_field_types(sentence_class)
        sentence_nullable_fields = sentence_nullable_field_names(sentence_class)
        sentence_parser = ConditionParser(
            field_types=sentence_field_types,
            nullable_field_names=sentence_nullable_fields,
            named_conditions=parse_named_conditions(
                yaml_dict.pop_dict_optional("conditions") or YAMLDict({}),
                field_types=sentence_field_types,
                nullable_field_names=sentence_nullable_fields,
                inherited_conditions=shared_conditions,
            ),
            date_reference_names=frozenset(),
        )
        projected_dates_dict = yaml_dict.pop_dict_optional(
            "projected_dates"
        ) or YAMLDict({})
        values_field_types = values_condition_field_types(
            person_class, projected_date_names=frozenset(projected_dates_dict.keys())
        )
        values_parser = ConditionParser(
            field_types=values_field_types,
            nullable_field_names=frozenset(),
            named_conditions=None,
            date_reference_names=frozenset(
                name
                for name, field_type in values_field_types.items()
                if field_type is datetime.date
            ),
        )
        days_per_month = _pop_optional_number(yaml_dict, "days_per_month")
        days_per_year = _pop_optional_number(yaml_dict, "days_per_year")
        regime = LawRegime(
            name=cls.name_for_yaml_path(yaml_path),
            description=yaml_dict.pop("description", str),
            effective_date=_pop_date(yaml_dict, "effective_date"),
            use_calendar_term_conversion=yaml_dict.pop_optional(
                "use_calendar_term_conversion", bool
            )
            or False,
            days_per_month=days_per_month or DEFAULT_DAYS_PER_MONTH,
            days_per_year=days_per_year or DEFAULT_DAYS_PER_YEAR,
            months_to_days=yaml_dict.pop_list_optional("months_to_days", int),
            term_multipliers=[
                TermMultiplierRule.from_yaml_dict(rule_dict, parser=sentence_parser)
                for rule_dict in yaml_dict.pop_dicts_optional("term_multipliers") or []
            ],
            credit_rates=[
                CreditRateRule.from_yaml_dict(rule_dict, parser=sentence_parser)
                for rule_dict in yaml_dict.pop_dicts_optional("credit_rates") or []
            ],
            credit_caps=[
                CreditCapRule.from_yaml_dict(rule_dict, parser=sentence_parser)
                for rule_dict in yaml_dict.pop_dicts_optional("credit_caps") or []
            ],
            earned_credits=[
                EarnedCreditRule.from_yaml_dict(
                    rule_dict,
                    parser=sentence_parser,
                    credit_type_class=credit_type_class,
                )
                for rule_dict in yaml_dict.pop_dicts_optional("earned_credits") or []
            ],
            earning_stops=(
                EarningStopsRule.from_yaml_dict(
                    earning_stops_dict, kind_class=earning_stop_kind_class
                )
                if (earning_stops_dict := yaml_dict.pop_dict_optional("earning_stops"))
                is not None
                else None
            ),
            earning_delays=[
                EarningDelayRule.from_yaml_dict(rule_dict, parser=sentence_parser)
                for rule_dict in yaml_dict.pop_dicts_optional("earning_delays") or []
            ],
            projected_dates=_parse_projected_dates(
                projected_dates_dict,
                values_parser=values_parser,
                sentence_parser=sentence_parser,
            ),
            projected_durations=_parse_projected_durations(
                yaml_dict.pop_dict_optional("projected_durations") or YAMLDict({})
            ),
        )
        _check_no_unexpected_keys(yaml_dict, location=f"law regime file [{yaml_path}]")
        return regime


def _parse_projected_dates(
    projected_dates_dict: YAMLDict,
    *,
    values_parser: ConditionParser,
    sentence_parser: ConditionParser,
) -> dict[str, list[DateFormulaRule]]:
    """Returns the rules for each projected date in a regime's projected_dates,
    each of which is a list of rules or a single rule."""
    projected_dates: dict[str, list[DateFormulaRule]] = {}
    for date_name in projected_dates_dict.keys():
        if projected_dates_dict.peek_type(date_name) is dict:
            projected_dates[date_name] = [
                DateFormulaRule.from_yaml_dict(
                    projected_dates_dict.pop_dict(date_name),
                    date_name=date_name,
                    values_parser=values_parser,
                    sentence_parser=sentence_parser,
                )
            ]
            continue
        projected_dates[date_name] = [
            DateFormulaRule.from_yaml_dict(
                rule_dict,
                date_name=date_name,
                values_parser=values_parser,
                sentence_parser=sentence_parser,
            )
            for rule_dict in projected_dates_dict.pop_dicts(date_name)
        ]
    return projected_dates


def _parse_projected_durations(
    projected_durations_dict: YAMLDict,
) -> dict[str, DurationRule]:
    """Returns the rule for each projected duration in a regime's
    projected_durations, keyed by the duration's name."""
    return {
        duration_name: DurationRule.from_yaml_dict(
            projected_durations_dict.pop_dict(duration_name),
            duration_name=duration_name,
        )
        for duration_name in projected_durations_dict.keys()
    }


def parse_state_conditions(
    yaml_path: str | Path, *, sentence_class: type[Sentence]
) -> dict[str, Condition]:
    """Returns the named conditions in a state's shared conditions file, which
    every regime for the state can refer to, keyed by name. The file maps each
    name to a condition, e.g.

        felony_dui:
          offense_id: [1576, 1577]

    Args:
        yaml_path: Path of the state's conditions file.
        sentence_class: The Sentence subclass for the state, whose fields the
            conditions can compare.
    """
    yaml_dict = yaml_dict_from_path_with_unique_keys(yaml_path)
    _validate_against_schema(yaml_dict, STATE_CONDITIONS_SCHEMA_PATH)
    return parse_named_conditions(
        yaml_dict,
        field_types=sentence_condition_field_types(sentence_class),
        nullable_field_names=sentence_nullable_field_names(sentence_class),
        inherited_conditions={},
    )
