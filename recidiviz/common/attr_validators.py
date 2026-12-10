# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2020 Recidiviz, Inc.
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
"""Contains helper aliases and functions for various attrs validators that can be passed to the `validator=` arg of
any attr field. For example:

@attr.s
class MyClass:
  name: Optional[str] = attr.ib(validator=is_opt(str))
  is_valid: bool = attr.ib(validator=is_bool)
"""

import datetime
import enum
import re
from collections.abc import Sequence
from typing import Any, Callable, Optional, Type

import attr
import pytz

from recidiviz.utils import string_formatting

# The signature of an attrs field validator, as attrs invokes it:
# (instance, attribute, value) -> None, raising on an invalid value.
AttrValidator = Callable[[Any, attr.Attribute, Any], None]


class DateBelowLowerBoundError(ValueError):
    """Raised when a date value is below the minimum allowed date."""


class DateAboveUpperBoundError(ValueError):
    """Raised when a date value is above the maximum allowed date."""


class IsOptionalValidator:
    def __init__(self, expected_cls_type: Type) -> None:
        self._expected_cls_type = expected_cls_type

    def __call__(self, instance: Any, attribute: attr.Attribute, value: Any) -> None:
        return attr.validators.optional(
            attr.validators.instance_of(self._expected_cls_type)
        )(instance, attribute, value)

    def __repr__(self) -> str:
        # attr's own validators (instance_of, optional, ...) define __repr__ so
        # validation errors and comparisons print readably; two is_opt(X)
        # instances for the same X also get equal reprs this way.
        return f"is_opt({self._expected_cls_type.__name__})"


def is_opt(cls_type: Type) -> Callable:
    """Returns an attrs validator that checks if the value is an instance of |cls_type|
    or None."""
    return IsOptionalValidator(cls_type)


class IsSubclassOfValidator:
    """Validates that the value of an attr field is a type (class) that is a
    subclass of the configured `expected_superclass` (the superclass itself is
    allowed, mirroring issubclass() semantics).
    """

    def __init__(self, expected_superclass: Type) -> None:
        self._expected_superclass = expected_superclass

    def __call__(self, instance: Any, attribute: attr.Attribute, value: Any) -> None:
        if not (
            isinstance(value, type) and issubclass(value, self._expected_superclass)
        ):
            raise ValueError(
                f"Found value for field [{attribute.name}] on class "
                f"[{type(instance)}] which is not a subclass of "
                f"[{self._expected_superclass.__name__}]: [{value!r}]."
            )


def is_subclass_of(expected_superclass: Type) -> IsSubclassOfValidator:
    """Returns an attrs validator that checks the value is a subclass of
    |expected_superclass| (a class, not an instance)."""
    return IsSubclassOfValidator(expected_superclass)


class IsStrValueOfEnumValidator:
    """Validates that the value of an attr field is the string value of a
    member of the configured enum class. For str-typed fields that carry an
    enum value across a serialization boundary (e.g. flex-template pipeline
    parameters, which must be strings)."""

    def __init__(self, enum_cls: type[enum.Enum]) -> None:
        non_str_values = [m.value for m in enum_cls if not isinstance(m.value, str)]
        if non_str_values:
            raise ValueError(
                f"Enum [{enum_cls.__name__}] has non-string member values "
                f"{non_str_values}; is_str_value_of_enum only supports enums "
                f"with string values."
            )
        self._enum_cls = enum_cls

    def __call__(self, instance: Any, attribute: attr.Attribute, value: Any) -> None:
        valid_values = [member.value for member in self._enum_cls]
        if value not in valid_values:
            raise ValueError(
                f"Field [{attribute.name}] on class [{type(instance).__name__}] "
                f"must be the string value of a [{self._enum_cls.__name__}] "
                f"member {valid_values}, found: [{value!r}]."
            )


def is_str_value_of_enum(enum_cls: type[enum.Enum]) -> IsStrValueOfEnumValidator:
    """Returns an attrs validator that checks the value is the string value of
    a member of |enum_cls|."""
    return IsStrValueOfEnumValidator(enum_cls)


def is_opt_str_value_of_enum(enum_cls: type[enum.Enum]) -> Callable:
    """Returns an attrs validator that checks the value is None or the string
    value of a member of |enum_cls|."""
    return attr.validators.optional(IsStrValueOfEnumValidator(enum_cls))


def is_non_empty_str(_instance: Any, _attribute: attr.Attribute, value: str) -> None:
    if not isinstance(value, str):
        raise ValueError(f"Expected value type str, found {type(value)}.")
    if not value:
        raise ValueError("String value should not be empty.")


def is_snake_case(_instance: Any, attribute: attr.Attribute, value: str) -> None:
    """Validates that the value is a non-empty snake_case string: a lowercase
    letter followed by any number of lowercase letters, digits, and
    underscores.
    """
    if not isinstance(value, str):
        raise ValueError(f"Expected value type str, found {type(value)}.")
    if not string_formatting.is_snake_case(value):
        raise ValueError(
            f"Field [{attribute.name}] must be snake_case (matching "
            f"[{string_formatting.SNAKE_CASE_REGEX.pattern}]), received: [{value}]"
        )


_UPPER_SNAKE_CASE_REGEX = re.compile(r"^[A-Z][A-Z0-9_]*$")


def is_upper_snake_case(_instance: Any, attribute: attr.Attribute, value: str) -> None:
    """Validates that the value is a non-empty UPPER_SNAKE_CASE string: an
    uppercase letter followed by any number of uppercase letters, digits, and
    underscores.
    """
    if not isinstance(value, str):
        raise ValueError(f"Expected value type str, found {type(value)}.")
    if not _UPPER_SNAKE_CASE_REGEX.fullmatch(value):
        raise ValueError(
            f"Field [{attribute.name}] must be UPPER_SNAKE_CASE (matching "
            f"[{_UPPER_SNAKE_CASE_REGEX.pattern}]), received: [{value}]"
        )


def is_none(_instance: Any, attribute: attr.Attribute, value: Any) -> None:
    """Validator that enforces a field is always None. Useful for fields that
    exist only to satisfy a structural convention (e.g. an enum's _raw_text
    companion) but should never carry a value at runtime."""
    if value is not None:
        raise ValueError(f"Expected {attribute.name} to always be None, got {value!r}")


def is_opt_utc_timezone_aware_datetime(
    _instance: Any, _attribute: attr.Attribute, value: Optional[datetime.datetime]
) -> None:
    if value is not None:
        is_utc_timezone_aware_datetime(_instance, _attribute, value)


def is_utc_timezone_aware_datetime(
    _instance: Any, _attribute: attr.Attribute, value: datetime.datetime
) -> None:
    if not isinstance(value, datetime.datetime):
        raise ValueError(f"Expected datetime, found {type(value)}")
    if value.tzinfo is None:
        raise ValueError("Expected timezone value to not be empty")
    if value.tzinfo not in (pytz.UTC, datetime.timezone.utc):
        raise ValueError(f"Expected timezone value to be UTC, found: {value.tzinfo}")


# TODO(#38836): Deprecate in favor of is_reasonable_past_date
def is_not_future_date(
    _instance: Any, _attribute: attr.Attribute, value: datetime.date
) -> None:
    today = datetime.date.today()
    if value > today:
        raise ValueError(
            f"Datetime with {value} has a date in the future. Today is {today}"
        )


# TODO(#38836): Deprecate in favor of is_opt_reasonable_past_date
def is_opt_not_future_date(
    _instance: Any, _attribute: attr.Attribute, value: Optional[datetime.date]
) -> None:
    if value is not None:
        is_not_future_date(_instance, _attribute, value)


# TODO(#38836): Deprecate in favor of is_reasonable_past_datetime
def is_not_future_datetime(
    _instance: Any, _attribute: attr.Attribute, value: datetime.datetime
) -> None:
    """Checks that the given value is a datetime that is not in the future.

    The check matches the value's timezone if it exists. Otherwise we check
    against a non-timezone aware UTC now.
    """
    if value.tzinfo:
        now = datetime.datetime.now(tz=value.tzinfo)
    else:
        now = datetime.datetime.now(tz=pytz.UTC).replace(tzinfo=None)

    if value > now:
        raise ValueError(
            f"Datetime field with value {value} is in the future. It is now {now}"
        )


# TODO(#38836): Deprecate in favor of is_opt_reasonable_past_datetime
def is_opt_not_future_datetime(
    _instance: Any, _attribute: attr.Attribute, value: Optional[datetime.datetime]
) -> None:
    if value is not None:
        is_not_future_datetime(_instance, _attribute, value)


def is_reasonable_date(
    min_allowed_date_inclusive: datetime.date, max_allowed_date_exclusive: datetime.date
) -> Callable:
    """Validator for a non-optional date field that enforces that the date is within a
    reasonable set of bounds.

    Args:
        min_allowed_date_inclusive: The minimum allowed date for this field, inclusive.
        max_allowed_date_exclusive: The maximum allowed date for this field, exclusive.
    """
    return IsReasonableDateValidator(
        min_allowed_date_inclusive=min_allowed_date_inclusive,
        max_allowed_date_exclusive=max_allowed_date_exclusive,
        allow_nulls=False,
    )


def is_opt_reasonable_date(
    min_allowed_date_inclusive: datetime.date, max_allowed_date_exclusive: datetime.date
) -> Callable:
    """Validator for an optional date field that enforces that the date is within a
    reasonable set of bounds, if it is nonnull.

    Args:
        min_allowed_date_inclusive: The minimum allowed date for this field, inclusive.
        max_allowed_date_exclusive: The maximum allowed date for this field, exclusive.
    """
    return IsReasonableDateValidator(
        min_allowed_date_inclusive=min_allowed_date_inclusive,
        max_allowed_date_exclusive=max_allowed_date_exclusive,
        allow_nulls=True,
    )


def is_opt_reasonable_datetime(
    min_allowed_datetime_inclusive: datetime.datetime,
    max_allowed_datetime_exclusive: datetime.datetime,
) -> Callable:
    """Validator for an optional datetime field that enforces that the datetime is within a
    reasonable set of bounds, if it is nonnull.

    Args:
        min_allowed_date_inclusive: The minimum allowed date for this field, inclusive.
        max_allowed_date_exclusive: The maximum allowed date for this field, exclusive.
    """
    return IsReasonableDatetimeValidator(
        min_allowed_datetime_inclusive=min_allowed_datetime_inclusive,
        max_allowed_datetime_exclusive=max_allowed_datetime_exclusive,
        allow_nulls=True,
    )


# TODO(#38869): Extend to allow dates to be some fixed window in the future, perhaps
#  naming this is_reasonable_past_or_soon_date?
def is_reasonable_past_date(min_allowed_date_inclusive: datetime.date) -> Callable:
    """Validator for a non-optional date field that enforces that the date falls after
    a reasonable lower bound and on/before the current date (in UTC time).

    Args:
        min_allowed_date_inclusive: The minimum allowed date for this field, inclusive.
    """
    return IsReasonablePastDateValidator(
        min_allowed_date_inclusive=min_allowed_date_inclusive,
        allow_nulls=False,
    )


# TODO(#38869): Extend to allow dates to be some fixed window in the future, perhaps
#  naming this is_opt_reasonable_past_or_soon_date?
def is_opt_reasonable_past_date(min_allowed_date_inclusive: datetime.date) -> Callable:
    """Validator for a date field that enforces that the date falls after a reasonable
    lower bound and on/before the current date (in UTC time), if it is nonnull.

    Args:
        min_allowed_date_inclusive: The minimum allowed date for this field, inclusive.
    """
    return IsReasonablePastDateValidator(
        min_allowed_date_inclusive=min_allowed_date_inclusive,
        allow_nulls=True,
    )


# TODO(#38869): Extend to allow dates to be some fixed window in the future, perhaps
#  naming this is_reasonable_past_or_soon_datetime?
def is_reasonable_past_datetime(
    min_allowed_datetime_inclusive: datetime.datetime,
) -> Callable:
    """Validator for a non-optional datetime field that enforces that the date falls
    after a reasonable lower bound and on/before the current datetime (in UTC time if a
    datetime with a timezone is not provided, otherwise in the provided timezone).

    Args:
        min_allowed_datetime_inclusive: The minimum allowed date for this field,
            inclusive.
    """
    return IsReasonablePastDatetimeValidator(
        min_allowed_datetime_inclusive=min_allowed_datetime_inclusive,
        allow_nulls=False,
    )


# TODO(#38869): Extend to allow dates to be some fixed window in the future, perhaps
#  naming this is_opt_reasonable_past_or_soon_datetime?
def is_opt_reasonable_past_datetime(
    min_allowed_datetime_inclusive: datetime.datetime,
) -> Callable:
    """Validator for a datetime field that enforces that the date falls after a
    reasonable lower bound and on/before the current datetime (in UTC time if a
    datetime with a timezone is not provided, otherwise in the provided timezone), if
    it is nonnull.

    Args:
        min_allowed_datetime_inclusive: The minimum allowed date for this field,
            inclusive.
    """
    return IsReasonablePastDatetimeValidator(
        min_allowed_datetime_inclusive=min_allowed_datetime_inclusive,
        allow_nulls=True,
    )


# TODO(#55651): Delete once all usages have been migrated to is_opt_valid_email
def is_opt_valid_email_legacy(
    _instance: Any, _attribute: attr.Attribute, value: str
) -> None:
    if value is not None:
        is_valid_email_legacy(_instance, _attribute, value)


# TODO(#55651): Delete once all usages have been migrated to is_valid_email
def is_valid_email_legacy(
    _instance: Any, _attribute: attr.Attribute, value: str
) -> None:
    """
    Checks if the given value is a valid email based on certain conditions
    Raises an error if an email fails to meet a requirement otherwise returns None
    """
    invalid_characters = re.compile(r"[(),:;<>[\]\\]")
    suspicious_usernames = ["x", "unknown", "none", "noname", "nobody"]
    whitespace_pattern = re.compile(r"\s")
    if "@" not in value:
        raise ValueError(
            f"Incorrect format:Email field with {value} missing '@' symbol"
        )
    if value.count("@") != 1:
        raise ValueError(
            f"Incorrect format:Email field with {value} has more than one '@' symbol"
        )
    if re.search(whitespace_pattern, value):
        raise ValueError(
            f"Incorrect format:Email field with {value} contains whitespace"
        )

    local_part, _ = value.split("@")  # only does this when value.count('@') is 1
    if not local_part:
        raise ValueError(
            f"Incorrect format:Email field with {value} has no text before '@' symbol"
        )
    matches = re.findall(invalid_characters, value)

    if matches:  # If email contains invalid character
        invalid_chars = ",".join(matches)
        raise ValueError(
            f"Incorrect format: Email field with {value} contains invalid character {invalid_chars}"
        )

    if local_part.lower() in suspicious_usernames:
        raise ValueError(f"Email has a suspicious username {local_part}")


def is_opt_valid_phone_number(
    _instance: Any, _attribute: attr.Attribute, value: str
) -> None:
    if value is not None:
        is_valid_phone_number(_instance, _attribute, value)


def is_valid_phone_number(
    _instance: Any, _attribute: attr.Attribute, string_value: str
) -> None:
    """
    Validates phone number matches NANP (North American Number Plan) format, i.e.
    it is a valid US/Canada phone number:
    - 10 digits, or 11 digits with leading 1
    - Area code (NXX): N=2-9, X=0-8, X=0-9, cannot end in 11
    - Exchange code (NXX): N=2-9, cannot end in 11
    """
    digits = string_value

    # Handle 11-digit numbers (must have leading 1)
    if len(digits) == 11:
        if digits[0] != "1":
            raise ValueError(
                f"Incorrect format: Phone number field with {string_value} is not valid"
            )
        digits = digits[1:]
    elif len(digits) != 10:
        raise ValueError(
            f"Incorrect format: Phone number field with {string_value} is not valid"
        )

    # Area code (indices 0-2) cannot end in "11"
    if digits[1:3] == "11":
        raise ValueError(
            f"Incorrect format: Phone number field with {string_value} has invalid area code"
        )

    # Exchange code (indices 3-5) cannot end in "11"
    if digits[4:6] == "11":
        raise ValueError(
            f"Incorrect format: Phone number field with {string_value} has invalid exchange code"
        )


INVALID_EMAIL_CHARACTERS = re.compile(r"[(),:;<>[\]\\]")
WHITESPACE_PATTERN = re.compile(r"\s")


def is_opt_valid_email(_instance: Any, _attribute: attr.Attribute, value: str) -> None:
    if value is not None:
        is_valid_email(_instance, _attribute, value)


def is_valid_email(instance: Any, attribute: attr.Attribute, value: str) -> None:
    """
    Checks if the given value is a valid email based on certain conditions
    Raises an error if an email fails to meet a requirement otherwise returns None
    """
    error_message_prefix = (
        f"Incorrectly formatted [{attribute.name}] value [{value}] on "
        f"[{type(instance).__name__}]:"
    )

    if "@" not in value:
        raise ValueError(f"{error_message_prefix} missing '@' symbol")
    if value.count("@") != 1:
        raise ValueError(f"{error_message_prefix}: more than one '@' symbol")
    if re.search(WHITESPACE_PATTERN, value):
        raise ValueError(f"{error_message_prefix}: contains whitespace")

    local_part, domain = value.split("@")  # only does this when value.count('@') is 1
    if not local_part:
        raise ValueError(f"{error_message_prefix}: has no text before '@' symbol")

    if not domain:
        raise ValueError(f"{error_message_prefix}: has no text after '@' symbol")

    if "." not in domain:
        raise ValueError(f"{error_message_prefix}: has no '.' in domain")

    if domain.startswith("."):
        raise ValueError(f"{error_message_prefix}: domain starts with '.'")
    if domain.endswith("."):
        raise ValueError(f"{error_message_prefix}: domain ends with '.'")

    matches = re.findall(INVALID_EMAIL_CHARACTERS, value)

    if matches:  # If email contains invalid character
        invalid_chars = ",".join(matches)
        raise ValueError(
            f"Incorrect format: Email field with {value} contains invalid character {invalid_chars}"
        )

    suspicious_usernames = ["x", "unknown", "none", "noname", "nobody", "test"]
    if local_part.lower() in suspicious_usernames:
        raise ValueError(
            f"{error_message_prefix}: has a suspicious username {local_part}"
        )


# A single character permitted in a name part: a Unicode letter (via [^\W\d_],
# which is \w minus digits and underscore), hyphen, apostrophe, period, or
# whitespace.
NAME_PART_CHAR_PATTERN = re.compile(r"[^\W\d_]|[\-'.\s]")

# A whole name part: any number of permitted characters.
_WHOLE_NAME_PART_PATTERN = re.compile(rf"(?:{NAME_PART_CHAR_PATTERN.pattern})*")


def is_opt_valid_name_part(
    instance: Any, attribute: attr.Attribute, value: str | None
) -> None:
    if value is not None:
        is_valid_name_part(instance, attribute, value)


def is_valid_name_part(instance: Any, attribute: attr.Attribute, value: str) -> None:
    """Validates that |value| is a string suitable for a person-name part (e.g.
    given name, surname, middle name).

    Accepts Unicode letters, hyphens, apostrophes, periods, and whitespace.
    Rejects digits and other special characters (parentheses, commas, slashes,
    asterisks, quotes, etc.) and other content that indicates the field is
    being used for something other than a name part.

    Use is_opt_valid_name_suffix or is_valid_name_suffix for fields like
    name_suffix that legitimately contain digits (e.g. "3rd", "2nd", "2").
    """
    if not isinstance(value, str):
        raise TypeError(
            f"Expected str for [{attribute.name}] on [{type(instance).__name__}], "
            f"found [{type(value).__name__}]."
        )
    if not _WHOLE_NAME_PART_PATTERN.fullmatch(value):
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must contain "
            f"only letters, hyphens, apostrophes, periods, and whitespace. "
            f"Found value [{value}]."
        )


# Max length for a name suffix. (Real suffixes (Jr/Sr/III/MD and combinations
# like "Jr., MD") fit comfortably under 10 characters.)
MAX_NAME_SUFFIX_LENGTH = 10

# A single character permitted in a name suffix: a Unicode letter or digit (via
# [^\W_], which is \w minus underscore), period, comma, hyphen, or whitespace.
# Digits are permitted here but not in a name part, so "3RD" and "2" survive.
NAME_SUFFIX_CHAR_PATTERN = re.compile(r"[^\W_]|[.,\-\s]")

# A whole name suffix: any number of permitted characters.
_WHOLE_NAME_SUFFIX_PATTERN = re.compile(rf"(?:{NAME_SUFFIX_CHAR_PATTERN.pattern})*")


def is_opt_valid_name_suffix(
    instance: Any, attribute: attr.Attribute, value: str | None
) -> None:
    if value is not None:
        is_valid_name_suffix(instance, attribute, value)


def is_valid_name_suffix(instance: Any, attribute: attr.Attribute, value: str) -> None:
    """Validates that |value| is plausibly a person-name suffix.

    Accepts short strings of letters, digits, periods, commas, hyphens, and
    whitespace so "Jr", "Jr.", "III", "iii", "3rd", "2", "MD", "Sr., Esq." all
    pass. Rejects long values, special characters (parens, quotes, apostrophes),
    and other content that indicates the suffix field is being used for
    something other than a suffix.
    """
    if not isinstance(value, str):
        raise TypeError(
            f"Expected str for [{attribute.name}] on [{type(instance).__name__}], "
            f"found [{type(value).__name__}]."
        )
    if len(value) > MAX_NAME_SUFFIX_LENGTH:
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must be no "
            f"more than {MAX_NAME_SUFFIX_LENGTH} characters. Found [{value}] "
            f"({len(value)} chars)."
        )
    if not _WHOLE_NAME_SUFFIX_PATTERN.fullmatch(value):
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must contain "
            f"only letters, digits, periods, commas, hyphens, and whitespace. "
            f"Found value [{value}]."
        )


# String field validators
is_str = attr.validators.instance_of(str)
is_opt_str = is_opt(str)
is_opt_non_empty_str = attr.validators.optional(is_non_empty_str)


def is_ascii_digit_str(instance: Any, attribute: attr.Attribute, value: str) -> None:
    """Validator that ensures the field value is a non-empty string of ASCII digits.

    The error message leaves the value out, since fields like this often hold
    identifiers.
    """
    if not isinstance(value, str) or not (value.isascii() and value.isdigit()):
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must be a "
            f"non-empty string of ASCII digits."
        )


# Int field validators
is_int = attr.validators.instance_of(int)
is_opt_int = is_opt(int)

# Float field validators
is_float = attr.validators.instance_of(float)
is_opt_float = is_opt(float)


def is_positive_int(instance: Any, attribute: attr.Attribute, value: int) -> None:
    """Validator that ensures the field value is a positive integer."""
    # First validate that it's an integer
    is_int(instance, attribute, value)

    if value < 1:
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must be a "
            f"positive integer. Found value [{value}]"
        )


def is_non_negative_int(instance: Any, attribute: attr.Attribute, value: int) -> None:
    """Validator that ensures the field value is a non-negative integer (zero
    allowed).
    """
    # First validate that it's an integer
    is_int(instance, attribute, value)

    if value < 0:
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must be a "
            f"non-negative integer. Found value [{value}]"
        )


def is_opt_non_negative_int(
    instance: Any, attribute: attr.Attribute, value: int | None
) -> None:
    """Validator that ensures the field value is a non-negative integer or None."""
    if value is None:
        return

    is_non_negative_int(instance, attribute, value)


def is_opt_positive_int(
    instance: Any, attribute: attr.Attribute, value: int | None
) -> None:
    """Validator that ensures the field value is a positive integer or None."""
    # First validate that it's an optional integer
    is_opt_int(instance, attribute, value)
    if value is None:
        return

    if value < 1:
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must be a "
            f"positive integer. Found value [{value}]"
        )


def is_int_strict(instance: Any, attribute: attr.Attribute, value: int) -> None:
    """Validator that ensures the field's value is an integer (not a value like boolean
    that can be implicitly cast to an integer).
    """
    # bool is a subclass of int in Python, so isinstance(True, int) is True — reject
    # bools explicitly.
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must be an "
            f"int. Found value [{value!r}] of type [{type(value)}]."
        )


def is_numerical_strict(instance: Any, attribute: attr.Attribute, value: float) -> None:
    """Validator that ensures the field's value is a numerical value (not a value like
    boolean that can be implicitly cast to a numerical value).
    """
    # bool is a subclass of int in Python, so isinstance(True, (int, float)) is True —
    # reject bools explicitly.
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must be an "
            f"int or float. Found value [{value!r}] of type [{type(value)}]."
        )


def is_opt_numerical_strict(
    instance: Any, attribute: attr.Attribute, value: float | None
) -> None:
    """Validator that ensures the field's value is None or a numerical value (not a
    value like boolean that can be implicitly cast to a numerical value)."""
    if value is None:
        return
    is_numerical_strict(instance, attribute, value)


def is_positive_float(instance: Any, attribute: attr.Attribute, value: float) -> None:
    """Validator that ensures the field value is a positive number."""
    is_numerical_strict(instance, attribute, value)

    if value <= 0:
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must be a "
            f"positive number. Found value [{value}]"
        )


def is_non_negative_float(
    instance: Any, attribute: attr.Attribute, value: float
) -> None:
    """Validator that ensures the field value is a non-negative number (zero
    allowed).
    """
    is_numerical_strict(instance, attribute, value)

    if value < 0:
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must be a "
            f"non-negative number. Found value [{value}]"
        )


def is_float_between_zero_and_one(
    instance: Any, attribute: attr.Attribute, value: float
) -> None:
    """Validator that ensures the field value is a number in [0, 1] — both bounds
    inclusive. Use for proportions like ratios, rates, and accuracy thresholds.
    """
    is_numerical_strict(instance, attribute, value)

    if not 0 <= value <= 1:
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must be "
            f"between 0 and 1, inclusive. Found value [{value}]"
        )


# Date field validators
def is_date(instance: Any, attribute: attr.Attribute, value: Any) -> None:
    """Validates that a field is a `date`, but NOT a `datetime` object."""
    if isinstance(value, datetime.datetime):
        raise TypeError(
            f"Found datetime value [{value}] on field [{attribute.name}] on class "
            f"[{type(instance).__name__}]. Expected the value to be a date, not a "
            f"datetime."
        )

    attr.validators.instance_of(datetime.date)(instance, attribute, value)


def is_opt_date(instance: Any, attribute: attr.Attribute, value: Any) -> None:
    """Validates that a field is a `date`, but NOT a `datetime` object. Allows None
    values.
    """
    if value is None:
        return

    is_date(instance, attribute, value)


def is_str_iso_formatted_date(
    _instance: Any, attribute: attr.Attribute, value: str
) -> None:
    # First validate that the value is a string
    try:
        is_str(_instance, attribute, value)
    except TypeError as e:
        raise TypeError(
            f"Field [{attribute.name}] must be a string in ISO-format. Found [{value}], which is [{type(value)}]."
        ) from e

    # Validate that that string is an ISO-formatted date
    try:
        datetime.date.fromisoformat(value)
    except ValueError as e:
        raise ValueError(
            f"Field [{attribute.name}] given a value [{value}] which does not appear to be in ISO format."
        ) from e


# Datetime field validators
is_datetime = attr.validators.instance_of(datetime.datetime)
is_opt_datetime = is_opt(datetime.datetime)


def is_naive_datetime(instance: Any, attribute: attr.Attribute, value: Any) -> None:
    """Validator that ensures the field value is a datetime with no tzinfo."""
    if not isinstance(value, datetime.datetime) or value.tzinfo is not None:
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must be a "
            f"datetime with no time zone. Found type [{type(value)}]."
        )


# Boolean field validators
is_bool = attr.validators.instance_of(bool)
is_opt_bool = is_opt(bool)

# List field validators
is_list = attr.validators.instance_of(list)
is_opt_list = is_opt(list)


class _IsContainerOfValidator:
    """Validates that the value of an attr field is an instance of the
    configured `container_type` and that each element of that value is an
    instance of the configured `item_expected_type`.
    """

    def __init__(self, container_type: Type, item_expected_type: Type) -> None:
        self._container_type = container_type
        self._container_type_name = container_type.__name__
        self._item_expected_type = item_expected_type

    def __call__(self, instance: Any, attribute: attr.Attribute, value: Any) -> None:
        if not isinstance(value, self._container_type):
            raise ValueError(
                f"Found value for {self._container_type_name} type field "
                f"[{attribute.name}] on class [{type(instance)}] which has "
                f"non-{self._container_type_name} type [{type(value)}]."
            )
        for item in value:
            if not isinstance(item, self._item_expected_type):
                raise ValueError(
                    f"Found item in {self._container_type_name} type field "
                    f"[{attribute.name}] on class [{type(instance)}] which is "
                    f"not the expected type [{self._item_expected_type}]: "
                    f"{type(item)}"
                )


class IsListOfValidator(_IsContainerOfValidator):
    def __init__(self, item_expected_type: Type) -> None:
        super().__init__(list, item_expected_type)


def is_list_of(list_item_expected_type: Type) -> IsListOfValidator:
    return IsListOfValidator(list_item_expected_type)


class IsSequenceOfValidator(_IsContainerOfValidator):
    def __init__(self, item_expected_type: Type) -> None:
        super().__init__(Sequence, item_expected_type)


def is_sequence_of(sequence_item_expected_type: Type) -> IsSequenceOfValidator:
    """Returns an attrs validator for a field typed as collections.abc.Sequence
    rather than list, e.g. when a subtype's covariance requires the field to
    accept Sequence[Subtype] where Sequence[Supertype] is expected."""
    return IsSequenceOfValidator(sequence_item_expected_type)


def is_non_empty_list(instance: Any, attribute: attr.Attribute, value: list) -> None:
    is_list(instance, attribute, value)

    if not value:
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must be a "
            f"non-empty list. Found value [{value}]"
        )


def is_list_without_duplicates(
    instance: Any, attribute: attr.Attribute, value: list
) -> None:
    is_list(instance, attribute, value)

    if duplicates := {item for item in value if value.count(item) > 1}:
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must not list "
            f"the same item more than once. Found duplicates {sorted(duplicates)}"
        )


def is_non_empty_list_of(list_item_expected_type: Type) -> AttrValidator:
    """Returns a validator that checks the value is a non-empty list whose every element
    is an instance of |list_item_expected_type|."""
    element_validator = is_list_of(list_item_expected_type)

    def _validate(instance: Any, attribute: attr.Attribute, value: Any) -> None:
        is_non_empty_list(instance, attribute, value)
        element_validator(instance, attribute, value)

    return _validate


def is_list_where_each(
    member_validator: AttrValidator | Sequence[AttrValidator],
) -> AttrValidator:
    """Returns a validator that checks the value is a list and applies
    |member_validator| to each element. Use this to compose a list validator with
    a per-element constraint that goes beyond type, e.g.
    `is_list_where_each(is_non_empty_str)`. |member_validator| may be a single
    validator or a sequence of them, in which case all are applied to each
    element.
    """
    return attr.validators.deep_iterable(
        member_validator=member_validator, iterable_validator=is_list
    )


# Validates that a field is a list whose every element is a non-empty string.
is_list_of_non_empty_str = is_list_where_each(is_non_empty_str)


# Dict field validators
is_dict = attr.validators.instance_of(dict)
is_opt_dict = is_opt(dict)


class IsDictOfValidator:
    """Validates that the value of an attr field is a dict whose keys are each
    an instance of the configured `key_expected_type` and whose values are each
    an instance of the configured `value_expected_type`. Either expected type
    may be a tuple of types, mirroring isinstance() semantics (e.g. abstract
    base classes and subclasses are allowed).
    """

    def __init__(
        self,
        key_expected_type: Type | tuple[Type, ...],
        value_expected_type: Type | tuple[Type, ...],
    ) -> None:
        self._key_expected_type = key_expected_type
        self._value_expected_type = value_expected_type

    def __call__(self, instance: Any, attribute: attr.Attribute, value: Any) -> None:
        if not isinstance(value, dict):
            raise ValueError(
                f"Found value for dict type field [{attribute.name}] on class "
                f"[{type(instance)}] which has non-dict type [{type(value)}]."
            )
        for key, dict_value in value.items():
            if not isinstance(key, self._key_expected_type):
                raise ValueError(
                    f"Found key in dict type field [{attribute.name}] on class "
                    f"[{type(instance)}] which is not the expected type "
                    f"[{self._key_expected_type}]: {type(key)}"
                )
            if not isinstance(dict_value, self._value_expected_type):
                raise ValueError(
                    f"Found value for key [{key}] in dict type field "
                    f"[{attribute.name}] on class [{type(instance)}] which is "
                    f"not the expected type [{self._value_expected_type}]: "
                    f"{type(dict_value)}"
                )


def is_dict_of(
    key_expected_type: Type | tuple[Type, ...],
    value_expected_type: Type | tuple[Type, ...],
) -> IsDictOfValidator:
    return IsDictOfValidator(key_expected_type, value_expected_type)


def is_dict_where_each(
    *,
    key_validator: AttrValidator | Sequence[AttrValidator],
    value_validator: AttrValidator | Sequence[AttrValidator],
) -> AttrValidator:
    """Returns a validator that checks the value is a dict and applies
    |key_validator| to each key and |value_validator| to each value. Use this to
    compose a dict validator with per-key/value constraints that go beyond type,
    e.g. `is_dict_where_each(key_validator=is_str, value_validator=is_non_empty_str)`.
    Either validator may be a single validator or a sequence of them, in which
    case all are applied.
    """
    return attr.validators.deep_mapping(
        key_validator=key_validator,
        value_validator=value_validator,
        mapping_validator=is_dict,
    )


# Tuple field validators
is_tuple = attr.validators.instance_of(tuple)
is_opt_tuple = is_opt(tuple)


class IsTupleOfValidator(_IsContainerOfValidator):
    def __init__(self, item_expected_type: Type) -> None:
        super().__init__(tuple, item_expected_type)


def is_tuple_of(tuple_item_expected_type: Type) -> IsTupleOfValidator:
    return IsTupleOfValidator(tuple_item_expected_type)


def is_non_empty_tuple(instance: Any, attribute: attr.Attribute, value: tuple) -> None:
    is_tuple(instance, attribute, value)

    if not value:
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must be a "
            f"non-empty tuple. Found value [{value}]"
        )


# Set field validators
is_set = attr.validators.instance_of(set)
is_opt_set = is_opt(set)


class IsSetOfValidator:
    def __init__(self, set_item_expected_type: Type) -> None:
        self._set_item_expected_type = set_item_expected_type

    def __call__(self, instance: Any, attribute: attr.Attribute, value: Any) -> None:
        if not isinstance(value, set):
            raise ValueError(
                f"Found value for set type field [{attribute.name}] on class "
                f"[{type(instance)}] which has non-set type [{type(value)}]."
            )
        for item in value:
            if not isinstance(item, self._set_item_expected_type):
                raise ValueError(
                    f"Found item in set type field [{attribute.name}] on class "
                    f"[{type(instance)}] which is not the expected type "
                    f"[{self._set_item_expected_type}]: {type(item)}"
                )


def is_set_of(set_item_expected_type: Type) -> IsSetOfValidator:
    return IsSetOfValidator(set_item_expected_type)


def is_non_empty_set(instance: Any, attribute: attr.Attribute, value: set) -> None:
    is_set(instance, attribute, value)

    if not value:
        raise ValueError(
            f"Field [{attribute.name}] on [{type(instance).__name__}] must be a "
            f"non-empty set. Found value [{value}]"
        )


def is_non_empty_set_of(set_item_expected_type: Type) -> AttrValidator:
    """Returns a validator that checks the value is a non-empty set whose every element
    is an instance of |set_item_expected_type|."""
    element_validator = is_set_of(set_item_expected_type)

    def _validate(instance: Any, attribute: attr.Attribute, value: Any) -> None:
        is_non_empty_set(instance, attribute, value)
        element_validator(instance, attribute, value)

    return _validate


def is_opt_non_empty_set_of(set_item_expected_type: Type) -> AttrValidator:
    """Returns a validator that checks the value is None or a non-empty set whose every
    element is an instance of |set_item_expected_type|."""
    return attr.validators.optional(is_non_empty_set_of(set_item_expected_type))


# Frozenset field validators
class IsFrozensetOfValidator(_IsContainerOfValidator):
    def __init__(self, item_expected_type: Type) -> None:
        super().__init__(frozenset, item_expected_type)


def is_frozenset_of(frozenset_item_expected_type: Type) -> IsFrozensetOfValidator:
    return IsFrozensetOfValidator(frozenset_item_expected_type)


def _assert_value_falls_in_bounds(
    instance: Any,
    attribute: attr.Attribute,
    value: datetime.date | datetime.datetime,
    min_allowed_date_inclusive: datetime.date | datetime.datetime,
    max_allowed_date_exclusive: datetime.date | datetime.datetime,
) -> None:
    if value < min_allowed_date_inclusive:
        raise DateBelowLowerBoundError(
            f"Found [{attribute.name}] value on class [{type(instance).__name__}] with "
            f"value [{value.isoformat()}] which is less than "
            f"[{min_allowed_date_inclusive.isoformat()}], the (inclusive) min allowed "
            f"date."
        )

    if value >= max_allowed_date_exclusive:
        raise DateAboveUpperBoundError(
            f"Found [{attribute.name}] value on class [{type(instance).__name__}] with "
            f"value [{value.isoformat()}] which is greater than or equal to "
            f"[{max_allowed_date_exclusive.isoformat()}], the (exclusive) max allowed "
            f"date."
        )


class IsNotSetAlongWithValidator:
    def __init__(self, other_attribute: str) -> None:
        self._other_attribute = other_attribute

    def __call__(self, instance: Any, attribute: attr.Attribute, value: Any) -> None:
        if value and getattr(instance, self._other_attribute):
            raise TypeError(
                f"{attribute.name} and {self._other_attribute} cannot both be set on class [{type(instance).__name__}]"
            )


def is_not_set_along_with(other_attribute: str) -> IsNotSetAlongWithValidator:
    return IsNotSetAlongWithValidator(other_attribute)


class IsReasonableDateValidator:
    """Validator class for checking if a date field is within a reasonable set of
    bounds.
    """

    def __init__(
        self,
        min_allowed_date_inclusive: datetime.date,
        max_allowed_date_exclusive: datetime.date,
        allow_nulls: bool,
    ) -> None:
        self.min_allowed_date_inclusive = min_allowed_date_inclusive
        self.max_allowed_date_exclusive = max_allowed_date_exclusive
        self.allow_nulls = allow_nulls

    def __call__(self, instance: Any, attribute: attr.Attribute, value: Any) -> None:
        if value is None and self.allow_nulls:
            return

        if isinstance(value, datetime.datetime):
            raise TypeError(
                f"Found datetime value [{value}] on field [{attribute.name}] on class "
                f"[{type(instance).__name__}]. Expected the value to be a date, not a "
                f"datetime."
            )

        if not isinstance(value, datetime.date):
            raise TypeError(
                f"Found [{attribute.name}] value on class [{type(instance).__name__}] "
                f"with unexpected type [{type(value).__name__}]: {value}"
            )

        _assert_value_falls_in_bounds(
            instance,
            attribute,
            value,
            min_allowed_date_inclusive=self.min_allowed_date_inclusive,
            max_allowed_date_exclusive=self.max_allowed_date_exclusive,
        )


class IsReasonablePastDateValidator:
    """Validator class for checking if a date field is within a reasonable set of
    bounds strictly in the past (no future dates).
    """

    def __init__(
        self, min_allowed_date_inclusive: datetime.date, allow_nulls: bool
    ) -> None:
        self.min_allowed_date_inclusive = min_allowed_date_inclusive
        self.allow_nulls = allow_nulls

    def __call__(self, instance: Any, attribute: attr.Attribute, value: Any) -> None:
        if value is None and self.allow_nulls:
            return

        if isinstance(value, datetime.datetime):
            raise TypeError(
                f"Found datetime value [{value}] on field [{attribute.name}] on class "
                f"[{type(instance).__name__}]. Expected the value to be a date, not a "
                f"datetime."
            )

        if not isinstance(value, datetime.date):
            raise TypeError(
                f"Found [{attribute.name}] value on class [{type(instance).__name__}] "
                f"with unexpected type [{type(value).__name__}]: {value}"
            )

        tomorrow = datetime.datetime.now(tz=pytz.UTC).date() + datetime.timedelta(
            days=1
        )

        _assert_value_falls_in_bounds(
            instance,
            attribute,
            value,
            min_allowed_date_inclusive=self.min_allowed_date_inclusive,
            max_allowed_date_exclusive=tomorrow,
        )


class IsReasonableDatetimeValidator:
    """Validator class for checking if a datetime field is within a reasonable set of
    bounds.
    """

    def __init__(
        self,
        min_allowed_datetime_inclusive: datetime.datetime,
        max_allowed_datetime_exclusive: datetime.datetime,
        allow_nulls: bool,
    ) -> None:
        self.min_allowed_datetime_inclusive = min_allowed_datetime_inclusive
        self.max_allowed_datetime_exclusive = max_allowed_datetime_exclusive
        self.allow_nulls = allow_nulls

    def __call__(self, instance: Any, attribute: attr.Attribute, value: Any) -> None:
        if value is None and self.allow_nulls:
            return

        if not isinstance(value, datetime.datetime):
            raise TypeError(
                f"Found [{attribute.name}] value on class [{type(instance).__name__}] "
                f"with unexpected type [{type(value).__name__}]: {value}"
            )

        _assert_value_falls_in_bounds(
            instance,
            attribute,
            value,
            min_allowed_date_inclusive=self.min_allowed_datetime_inclusive,
            max_allowed_date_exclusive=self.max_allowed_datetime_exclusive,
        )


class IsReasonablePastDatetimeValidator:
    """Validator class for checking if a datetime field is within a reasonable set of
    bounds strictly in the past (no future dates).
    """

    def __init__(
        self, min_allowed_datetime_inclusive: datetime.datetime, allow_nulls: bool
    ) -> None:
        self.min_allowed_datetime_inclusive = min_allowed_datetime_inclusive
        self.allow_nulls = allow_nulls

    def __call__(self, instance: Any, attribute: attr.Attribute, value: Any) -> None:
        if value is None and self.allow_nulls:
            return

        if not isinstance(value, datetime.datetime):
            raise TypeError(
                f"Found [{attribute.name}] value on class [{type(instance).__name__}] "
                f"with unexpected type [{type(value).__name__}]: {value}"
            )

        if value.tzinfo:
            now = datetime.datetime.now(tz=value.tzinfo)
        else:
            now = datetime.datetime.now(tz=pytz.UTC).replace(tzinfo=None)

        _assert_value_falls_in_bounds(
            instance,
            attribute,
            value,
            min_allowed_date_inclusive=self.min_allowed_datetime_inclusive,
            max_allowed_date_exclusive=now,
        )
