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
"""TrackedValue models for sentence calculator.

TrackedValue provides full data lineage tracking for all calculated values.
Every computed value knows exactly which inputs and rules produced it,
enabling "show your work" derivation trees for each output.
"""

from datetime import date
from typing import Any, Generic, TypeVar

import attr

from recidiviz.common import attr_validators
from recidiviz.sentence_calculator.models.inputs import Term

# T_co is covariant so that a TrackedValue[int] is usable wherever a
# TrackedValue[int | date] is expected.
T_co = TypeVar("T_co", covariant=True)

# Covariant variables cannot be used as parameters. This is the
# equivalent of the above type for parameters. The split here should be
# opaque to consumers, it's just a hack to appease the type system.
ValueT = TypeVar("ValueT")


def _is_allowed_tracked_value(
    instance: Any, attribute: attr.Attribute, value: Any
) -> None:
    """Validates the `value` field of a TrackedValue.

    T_co is erased at runtime, so this can't check against the type parameter
    itself. Instead it checks against the concrete types every TrackedValue in
    this domain actually holds: a count of days, a multiplier, a date, or a
    term -- the types tracked_sum etc do arithmetic on and to_derivation_tree
    knows how to serialize.
    """
    if isinstance(value, (date, Term)):
        return
    # bool is a subclass of int, so it has to be rejected explicitly.
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must be an "
            f"int, float, date, or Term. Found value [{value!r}] of type "
            f"[{type(value)}]."
        )


@attr.define(frozen=True, kw_only=True)
class TrackedValue(Generic[T_co]):
    """A value with full derivation history.

    TrackedValue wraps any value and tracks its complete provenance back to
    original inputs. This enables automatic derivation trees without manual
    trace logging.

    Attributes:
        value: The current computed value
        label: Human-readable name (e.g., "S1.adjusted_min_days")
        sources: Parent TrackedValues this was derived from
        rule_name: Name of rule that produced this value (if any)
        formula: Human-readable formula showing the calculation
    """

    value: T_co = attr.ib(validator=_is_allowed_tracked_value)
    label: str = attr.ib(validator=attr_validators.is_non_empty_str)
    sources: tuple["TrackedValue[Any]", ...] = attr.ib(factory=tuple)
    rule_name: str | None = attr.ib(default=None, validator=attr_validators.is_opt_str)
    formula: str | None = attr.ib(default=None, validator=attr_validators.is_opt_str)

    @sources.validator
    def _check_sources(
        self, attribute: attr.Attribute, value: tuple["TrackedValue[Any]", ...]
    ) -> None:
        # TrackedValue can't be named directly in a validator built while the
        # class itself is still being defined, so this defers the lookup of
        # the class name to call time via is_tuple_of's closure instead.
        attr_validators.is_tuple_of(TrackedValue)(self, attribute, value)

    @staticmethod
    def input(value: ValueT, label: str) -> "TrackedValue[ValueT]":
        """Create a TrackedValue from user input (leaf node).

        Args:
            value: The input value
            label: Human-readable label for this input

        Returns:
            TrackedValue with no sources (leaf node in derivation tree)
        """
        return TrackedValue(
            value=value,
            label=label,
            sources=tuple(),
            rule_name=None,
            formula=None,
        )

    def derive(
        self,
        new_value: ValueT,
        label: str,
        formula: str,
        other_sources: list["TrackedValue[Any]"] | None = None,
        rule_name: str | None = None,
    ) -> "TrackedValue[ValueT]":
        """Derive a new TrackedValue from this one.

        Args:
            new_value: The computed value
            label: Human-readable label for the new value
            formula: Human-readable formula showing the calculation
            other_sources: Additional TrackedValues that contributed to this derivation
            rule_name: Name of the rule that produced this value

        Returns:
            New TrackedValue with this value (and other_sources) as sources
        """
        all_sources = [self]
        if other_sources:
            all_sources.extend(other_sources)

        return TrackedValue(
            value=new_value,
            label=label,
            sources=tuple(all_sources),
            rule_name=rule_name,
            formula=formula,
        )

    def to_derivation_tree(self) -> dict[str, Any]:
        """Returns this value and its sources as a nested dict for JSON and the UI,
        expanding each derived value only the first time it appears.

        For example, with calendar term conversion a sentence's jail credit feeds
        both its RETRO date and its adjusted max term, so the adjusted max term
        serializes as (formulas and some sources abridged):

            {"label": "S1.adjusted_max_days", "value": 335, "formula": ...,
             "derived_from": [
                {"label": "S1.original_max_days", "value": 365, "formula": ...,
                 "derived_from": [
                    ...,
                    {"label": "S1.retro_date", "value": "2024-01-01",
                     "formula": ...,
                     "derived_from": [
                        {"label": "S1.start_date", "value": "2024-01-31"},
                        {"label": "S1.jail_credit", "value": 30,
                         "formula": ..., "derived_from": [...]}]}]},
                {"label": "S1.term_multiplier", "value": 1.0, "formula": ...},
                {"label": "S1.jail_credit", "value": 30, "shown_above": True}]}

        A repeated value keeps its label and value but drops its formula, rule,
        and sources. Expanding every appearance would multiply a consecutive
        sentence's tree by the number of times its parent's term reaches the
        parent's start date, once per sentence in the chain. Leaves repeat in
        full, since they have nothing to expand.
        """
        expanded_value_ids: set[int] = set()

        def serialize_value(value: Any) -> Any:
            if isinstance(value, date):
                return str(value)
            if isinstance(value, Term):
                return f"{value.years}y {value.months}m {value.days}d"
            return value

        def to_tree(tracked: TrackedValue[Any]) -> dict[str, Any]:
            result: dict[str, Any] = {
                "label": tracked.label,
                "value": serialize_value(tracked.value),
            }
            # Compares by identity because attrs hashes a TrackedValue by
            # recursing through all of its sources.
            if tracked.sources and id(tracked) in expanded_value_ids:
                result["shown_above"] = True
                return result
            if tracked.formula:
                result["formula"] = tracked.formula
            if tracked.rule_name:
                result["rule"] = tracked.rule_name
            if not tracked.sources:
                return result

            expanded_value_ids.add(id(tracked))
            result["derived_from"] = [to_tree(source) for source in tracked.sources]
            return result

        return to_tree(self)


def tracked_sum(values: list[TrackedValue[int]], label: str) -> TrackedValue[int]:
    """Sum a list of TrackedValues.

    Args:
        values: List of TrackedValues to sum
        label: Label for the resulting sum

    Returns:
        TrackedValue containing the sum with all input values as sources
    """
    if not values:
        return TrackedValue.input(0, label)

    total = sum(v.value for v in values)
    value_labels = [v.label for v in values]
    formula = " + ".join(value_labels)

    return TrackedValue(
        value=total,
        label=label,
        sources=tuple(values),
        rule_name=None,
        formula=formula,
    )
