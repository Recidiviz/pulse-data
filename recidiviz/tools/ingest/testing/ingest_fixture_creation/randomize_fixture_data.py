# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2025 Recidiviz, Inc.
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
"""This module has functionality to randomize fixture data."""

import re
from datetime import datetime, timedelta
from enum import Enum
from typing import Any

import pandas as pd
from faker import Faker
from faker.providers import BaseProvider

from recidiviz.ingest.direct.raw_data.raw_file_configs import (
    DirectIngestRawFileConfig,
    RawTableColumnFieldType,
    RawTableColumnInfo,
)


# TODO(#40727) Use RawTableColumnFieldType name values, when they exist
class NameType(Enum):
    """Enum for the different types of names."""

    FIRST_NAME = "first_name"
    LAST_NAME = "last_name"
    FULL_NAME = "name"


KNOWN_BIRTHDATE_SUBSTRINGS = {
    "birth",
    "brth",
    "dob",
}

KNOWN_NAME_SUBSTRINGS = {
    NameType.FIRST_NAME: {
        "frst_nm",
        "frstnm",
        "firstnm",
        "first_name",
        "firstname",
        "fname",
        "mname",
        "middle_name",
        "middle",
        "name",
    },
    NameType.LAST_NAME: {
        "last_nm",
        "lst_nm",
        "lstnm",
        "last_name",
        "lastname",
        "lname",
    },
    NameType.FULL_NAME: {
        "full_name",
        "fullnm",
    },
}


# sql_parser statements start with the function name, e.g.:
# SAFE.DATE_PARSE('format string', text arg). The format string is the first
# argument, so this grabs the first quoted token. The text arg may contain
# other function calls with later matches; if the first match is not the
# format, parsing fails and we raise once no parser works.
_SQL_PARSER_FORMAT_REGEX = re.compile(r"\(\s*'([^']*)'")


class RecidivizFixtureFaker(Faker):
    """
    A version of Faker to randomize fixture data.

    The public methods set a random seed according to the input value, so that the same
    input value will always produce the same random output. This allows randomization
    of PII that is consistent across runs, but different randomization for different data.
    """

    class StringWithSameCharPatternProvider(BaseProvider):
        """Custom provider to retain special characters and string format in randomized strings."""

        def random_char(self, char: str) -> str:
            if char.isdigit():
                return str(self.random_digit())
            if char.islower():
                return self.random_lowercase_letter()
            if char.isupper():
                return self.random_uppercase_letter()
            return char

        def patterned_string(self, input_to_randomize: str) -> str:
            return "".join(self.random_char(char) for char in input_to_randomize)

    def __init__(self) -> None:
        super().__init__(locale=["en-US"])
        self.add_provider(self.StringWithSameCharPatternProvider)

    def randomize_string(
        self, value: str, null_values_to_skip: list[str] | None
    ) -> str:
        if not value:
            return ""
        if null_values_to_skip and value in null_values_to_skip:
            return value
        self.seed_instance(value)
        return self.patterned_string(value)

    def randomize_name(
        self, value: str, name_type: NameType, null_values_to_skip: list[str] | None
    ) -> str:
        """Returns a random first name, last name, or full name based on the input value."""
        if not value:
            return ""
        if null_values_to_skip and value in null_values_to_skip:
            return value
        self.seed_instance(value)
        match name_type:
            case NameType.FIRST_NAME:
                return self.first_name()
            case NameType.LAST_NAME:
                return self.last_name()
            case NameType.FULL_NAME:
                return self.name()
        raise ValueError("Unknown name type: {name_type}. Please use a valid NameType.")

    def _shuffle_date(self, dt_value: datetime) -> datetime:
        self.seed_instance(dt_value.isoformat())
        return dt_value + timedelta(days=self.random_int(-365, 365))

    def randomize_date(
        self, value: str, dt_format: str, null_values_to_skip: list[str] | None
    ) -> str:
        """Moves the given date by a random number of days and returns the new
        date as a string in the given strptime format."""
        if not value:
            return ""
        if null_values_to_skip and value in null_values_to_skip:
            return value
        return self._shuffle_date(datetime.strptime(value, dt_format)).strftime(
            dt_format
        )

    def randomize_birthdate(
        self, value: str, sql_parsers: list[str], null_values_to_skip: list[str] | None
    ) -> str:
        """Moves the given date by a random number of days and returns the new date as a string in the original format."""
        for statement in sql_parsers:
            datetime_match = _SQL_PARSER_FORMAT_REGEX.search(statement)
            if not datetime_match:
                raise ValueError(
                    f"Could not find a date format string in the SQL parser '{statement}'."
                )
            try:
                return self.randomize_date(
                    value, datetime_match.group(1), null_values_to_skip
                )
            except ValueError:
                continue
        raise ValueError(
            f"Could not parse the date string '{value}' with any of the provided formats: {sql_parsers}"
        )


# TODO(#40727) Create name RawTableColumnFieldType values for names
def _randomize_string_column(
    df: pd.DataFrame,
    col: RawTableColumnInfo,
    faker: RecidivizFixtureFaker,
    null_values: list[str] | None,
) -> pd.Series:
    """Randomizes the values in a string column based on the column name."""
    # TODO(#40727) No longer do this when name types are well defined in configs
    for name_type in NameType:
        if any(sub in col.name.lower() for sub in KNOWN_NAME_SUBSTRINGS[name_type]):
            return df[col.name].apply(
                faker.randomize_name,
                name_type=name_type,
                null_values_to_skip=null_values,
            )
    return df[col.name].apply(faker.randomize_string, null_values_to_skip=null_values)


# TODO(#40717) Update when BIRTHDATE exists
def _randomize_datetime_column(
    df: pd.DataFrame,
    col: RawTableColumnInfo,
    faker: RecidivizFixtureFaker,
    null_values: list[str] | None,
) -> pd.Series:
    """Randomizes the values in a datetime column based on the column name."""
    if any(sub in col.name.lower() for sub in KNOWN_BIRTHDATE_SUBSTRINGS):
        if not col.datetime_sql_parsers:
            raise ValueError(
                "No SQL parsers provided to parse the datetime format. "
                f"Please add datetime_sql_parsers to {col.name}."
            )
        return df[col.name].apply(
            faker.randomize_birthdate,
            sql_parsers=col.datetime_sql_parsers,
            null_values_to_skip=null_values,
        )
    raise ValueError(
        "Birthdates are currently the only datetime values we allow as PII. "
        f"Column {col.name} was not identified as a birthdate."
        "Please update KNOWN_BIRTHDATE_SUBSTRINGS or remove is_pii from the column."
    )


def randomize_fixture_data(
    df: pd.DataFrame,
    config: DirectIngestRawFileConfig,
) -> pd.DataFrame:
    """Randomizes PII in the given fixture data.

    We currently only randomize birthdates, names, and string values marked as PII.
    We set a seed unique to the file tag to ensure that the same randomization is applied
    across runs, but different randomization is applied to different files.

    Args:
        df: The DataFrame containing the fixture data.
        config: The configuration for the raw file.
        seed: The integer hash of the file tag.

    Returns:
        A DataFrame with randomized values.
    """
    faker = RecidivizFixtureFaker()
    for col in config.current_pii_columns:
        if col.field_type == RawTableColumnFieldType.DATETIME:
            df[col.name] = _randomize_datetime_column(df, col, faker, col.null_values)
        elif col.field_type == RawTableColumnFieldType.STRING:
            df[col.name] = _randomize_string_column(df, col, faker, col.null_values)
        elif col.field_type in (
            # TODO(#39681) Encrypt IDs instead to match raw fixture configs
            RawTableColumnFieldType.PERSON_EXTERNAL_ID,
            RawTableColumnFieldType.STAFF_EXTERNAL_ID,
        ):
            df[col.name] = df[col.name].apply(
                faker.randomize_string, null_values_to_skip=col.null_values
            )
        else:
            raise ValueError(
                f"Field type {col.field_type} is not supported for randomization."
            )
    return df


class ExportColumnRandomizationKind(Enum):
    """How a column of an identity service export table is randomized."""

    # Randomized character-by-character, preserving case/digit pattern. Seeded
    # by the value itself, so the same value randomizes identically everywhere
    # it appears - including in raw data fixtures generated for the same view -
    # which keeps cross-table joins intact.
    PATTERNED_STRING = "PATTERNED_STRING"

    # An integer randomized the way PATTERNED_STRING randomizes its digits.
    PATTERNED_INTEGER = "PATTERNED_INTEGER"

    FIRST_NAME = "FIRST_NAME"

    LAST_NAME = "LAST_NAME"

    # A REPEATED column holding an array of given-name-like values per cell;
    # each element is randomized the way FIRST_NAME randomizes a scalar. The
    # fixture writer serializes the array into the fixture CSV's JSON-array
    # cell form.
    FIRST_NAME_ARRAY = "FIRST_NAME_ARRAY"

    # An ISO-format (%Y-%m-%d) date shifted by a random number of days.
    DATE = "DATE"

    # Carries no PII and is left unchanged.
    NOT_PII = "NOT_PII"


# Every column of each identity service export table and how to randomize it.
# A unit test checks this spec against the export table schemas, so adding a
# column to the export forces an explicit PII classification here.
# recidiviz_id is randomized (consistently across tables, since randomization
# is seeded by the value) so public fixtures cannot be linked back to identity
# service records; merged_into holds a recidiviz_id and is randomized the same
# way. Enum-valued and bookkeeping columns (use, source_type, canonical,
# ...) carry no PII and are left as is.
EXPORT_TABLE_COLUMN_RANDOMIZATION_KINDS: dict[
    str, dict[str, ExportColumnRandomizationKind]
] = {
    "identities": {
        "recidiviz_id": ExportColumnRandomizationKind.PATTERNED_STRING,
        "created_utc": ExportColumnRandomizationKind.NOT_PII,
        "last_updated_utc": ExportColumnRandomizationKind.NOT_PII,
        "person_type": ExportColumnRandomizationKind.NOT_PII,
        "status": ExportColumnRandomizationKind.NOT_PII,
        "merged_into": ExportColumnRandomizationKind.PATTERNED_STRING,
        "legacy_person_id": ExportColumnRandomizationKind.PATTERNED_INTEGER,
        "legacy_staff_id": ExportColumnRandomizationKind.PATTERNED_INTEGER,
    },
    "external_ids": {
        "external_id": ExportColumnRandomizationKind.PATTERNED_STRING,
        "id_type": ExportColumnRandomizationKind.NOT_PII,
        "recidiviz_id": ExportColumnRandomizationKind.PATTERNED_STRING,
        "is_active": ExportColumnRandomizationKind.NOT_PII,
        "is_current_display_id_for_type": ExportColumnRandomizationKind.NOT_PII,
        "is_stable_id_for_type": ExportColumnRandomizationKind.NOT_PII,
    },
    "names": {
        "id": ExportColumnRandomizationKind.NOT_PII,
        "recidiviz_id": ExportColumnRandomizationKind.PATTERNED_STRING,
        "surname": ExportColumnRandomizationKind.LAST_NAME,
        "given_name": ExportColumnRandomizationKind.FIRST_NAME,
        "middle_names": ExportColumnRandomizationKind.FIRST_NAME_ARRAY,
        "name_suffix": ExportColumnRandomizationKind.PATTERNED_STRING,
        "use": ExportColumnRandomizationKind.NOT_PII,
        "source_type": ExportColumnRandomizationKind.NOT_PII,
        "source_product_app": ExportColumnRandomizationKind.NOT_PII,
        "last_updated_utc": ExportColumnRandomizationKind.NOT_PII,
    },
    "dates_of_birth": {
        "id": ExportColumnRandomizationKind.NOT_PII,
        "recidiviz_id": ExportColumnRandomizationKind.PATTERNED_STRING,
        "date": ExportColumnRandomizationKind.DATE,
        "canonical": ExportColumnRandomizationKind.NOT_PII,
        "canonical_locked": ExportColumnRandomizationKind.NOT_PII,
        "source_type": ExportColumnRandomizationKind.NOT_PII,
        "source_product_app": ExportColumnRandomizationKind.NOT_PII,
        "last_updated_utc": ExportColumnRandomizationKind.NOT_PII,
    },
    "genders": {
        "id": ExportColumnRandomizationKind.NOT_PII,
        "recidiviz_id": ExportColumnRandomizationKind.PATTERNED_STRING,
        "gender": ExportColumnRandomizationKind.NOT_PII,
        "canonical": ExportColumnRandomizationKind.NOT_PII,
        "canonical_locked": ExportColumnRandomizationKind.NOT_PII,
        "source_type": ExportColumnRandomizationKind.NOT_PII,
        "source_product_app": ExportColumnRandomizationKind.NOT_PII,
        "last_updated_utc": ExportColumnRandomizationKind.NOT_PII,
    },
    "races": {
        "id": ExportColumnRandomizationKind.NOT_PII,
        "recidiviz_id": ExportColumnRandomizationKind.PATTERNED_STRING,
        "race": ExportColumnRandomizationKind.NOT_PII,
        "source_type": ExportColumnRandomizationKind.NOT_PII,
        "source_product_app": ExportColumnRandomizationKind.NOT_PII,
        "last_updated_utc": ExportColumnRandomizationKind.NOT_PII,
    },
    "sexes": {
        "id": ExportColumnRandomizationKind.NOT_PII,
        "recidiviz_id": ExportColumnRandomizationKind.PATTERNED_STRING,
        "sex": ExportColumnRandomizationKind.NOT_PII,
        "canonical": ExportColumnRandomizationKind.NOT_PII,
        "canonical_locked": ExportColumnRandomizationKind.NOT_PII,
        "source_type": ExportColumnRandomizationKind.NOT_PII,
        "source_product_app": ExportColumnRandomizationKind.NOT_PII,
        "last_updated_utc": ExportColumnRandomizationKind.NOT_PII,
    },
    "ethnicities": {
        "id": ExportColumnRandomizationKind.NOT_PII,
        "recidiviz_id": ExportColumnRandomizationKind.PATTERNED_STRING,
        "ethnicity": ExportColumnRandomizationKind.NOT_PII,
        "canonical": ExportColumnRandomizationKind.NOT_PII,
        "canonical_locked": ExportColumnRandomizationKind.NOT_PII,
        "source_type": ExportColumnRandomizationKind.NOT_PII,
        "source_product_app": ExportColumnRandomizationKind.NOT_PII,
        "last_updated_utc": ExportColumnRandomizationKind.NOT_PII,
    },
    "phone_numbers": {
        "id": ExportColumnRandomizationKind.NOT_PII,
        "recidiviz_id": ExportColumnRandomizationKind.PATTERNED_STRING,
        "number": ExportColumnRandomizationKind.PATTERNED_STRING,
        "type": ExportColumnRandomizationKind.NOT_PII,
        "preferred": ExportColumnRandomizationKind.NOT_PII,
        "source_type": ExportColumnRandomizationKind.NOT_PII,
        "source_product_app": ExportColumnRandomizationKind.NOT_PII,
        "last_updated_utc": ExportColumnRandomizationKind.NOT_PII,
    },
    "emails": {
        "id": ExportColumnRandomizationKind.NOT_PII,
        "recidiviz_id": ExportColumnRandomizationKind.PATTERNED_STRING,
        "address": ExportColumnRandomizationKind.PATTERNED_STRING,
        "address_hash": ExportColumnRandomizationKind.PATTERNED_STRING,
        "preferred": ExportColumnRandomizationKind.NOT_PII,
        "source_type": ExportColumnRandomizationKind.NOT_PII,
        "source_product_app": ExportColumnRandomizationKind.NOT_PII,
        "last_updated_utc": ExportColumnRandomizationKind.NOT_PII,
    },
}

# ISO format used by the export's DATE columns.
_EXPORT_DATE_FORMAT = "%Y-%m-%d"


def randomize_export_table_fixture_data(
    df: pd.DataFrame, export_table_id: str
) -> pd.DataFrame:
    """Randomizes PII in fixture data pulled from the identity service export
    table |export_table_id|, per EXPORT_TABLE_COLUMN_RANDOMIZATION_KINDS.
    Randomization is seeded by each value, so the same value randomizes
    identically across tables and runs.
    """
    if export_table_id not in EXPORT_TABLE_COLUMN_RANDOMIZATION_KINDS:
        raise ValueError(
            f"Export table [{export_table_id}] has no column randomization kinds "
            f"defined. Add it to EXPORT_TABLE_COLUMN_RANDOMIZATION_KINDS."
        )
    column_kinds = EXPORT_TABLE_COLUMN_RANDOMIZATION_KINDS[export_table_id]
    # The data is pulled with SELECT *, so the columns must match the spec
    # exactly; a mismatch means the spec has drifted from the table schema.
    if set(df.columns) != set(column_kinds):
        raise ValueError(
            f"Columns pulled for export table [{export_table_id}] do not match "
            f"EXPORT_TABLE_COLUMN_RANDOMIZATION_KINDS. Missing from the data: "
            f"{sorted(set(column_kinds) - set(df.columns))}. Missing from the "
            f"spec: {sorted(set(df.columns) - set(column_kinds))}."
        )
    faker = RecidivizFixtureFaker()

    def randomize_value(value: Any, kind: ExportColumnRandomizationKind) -> Any:
        if kind is ExportColumnRandomizationKind.FIRST_NAME_ARRAY:
            # An array column's cell is a collection, never a scalar NULL (BQ
            # returns an empty array), so the null check below does not apply.
            return [
                faker.randomize_name(
                    str(element), NameType.FIRST_NAME, null_values_to_skip=None
                )
                for element in value
            ]
        if value is None or pd.isna(value):
            return value
        if kind is ExportColumnRandomizationKind.PATTERNED_STRING:
            return faker.randomize_string(str(value), null_values_to_skip=None)
        if kind is ExportColumnRandomizationKind.PATTERNED_INTEGER:
            return int(
                faker.randomize_string(str(int(value)), null_values_to_skip=None)
            )
        if kind is ExportColumnRandomizationKind.FIRST_NAME:
            return faker.randomize_name(
                str(value), NameType.FIRST_NAME, null_values_to_skip=None
            )
        if kind is ExportColumnRandomizationKind.LAST_NAME:
            return faker.randomize_name(
                str(value), NameType.LAST_NAME, null_values_to_skip=None
            )
        if kind is ExportColumnRandomizationKind.DATE:
            return faker.randomize_date(
                str(value), _EXPORT_DATE_FORMAT, null_values_to_skip=None
            )
        raise ValueError(f"Unexpected randomization kind [{kind}]")

    for column_name, kind in column_kinds.items():
        if kind is ExportColumnRandomizationKind.NOT_PII:
            continue
        df[column_name] = df[column_name].apply(randomize_value, kind=kind)
    return df
