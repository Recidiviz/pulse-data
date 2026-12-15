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
"""Tests randomize_fixture_data.py."""

from unittest.mock import MagicMock

import pandas as pd
import pytest

from recidiviz.common.constants.states import StateCode
from recidiviz.common.constants.tenants import Tenant
from recidiviz.ingest.direct.raw_data.raw_file_configs import (
    DirectIngestRawFileConfig,
    RawTableColumnFieldType,
    RawTableColumnInfo,
)
from recidiviz.source_tables.identity_service_export_source_tables import (
    build_identity_service_export_source_table_collection_for_tenant,
)
from recidiviz.tools.ingest.testing.ingest_fixture_creation.randomize_fixture_data import (
    EXPORT_TABLE_COLUMN_RANDOMIZATION_KINDS,
    ExportColumnRandomizationKind,
    NameType,
    RecidivizFixtureFaker,
    randomize_export_table_fixture_data,
    randomize_fixture_data,
)

FAKER = RecidivizFixtureFaker()


def test_randomize_string() -> None:
    """Tests that the randomize_string function returns a string of the same length."""
    pure_text = [
        ("Doppler Nick", "Rqybish Bgct"),
        ("Recidiviz", "Cfrbqtvlb"),
        ("Test-123-XyZ", "Zifr-082-HtT"),
        ("example@@concat", "mygwgjp@@xaihhj"),
        ("null", "null"),
        ("dont", "dont"),
    ]
    # Run each one twice to ensure that the randomization is consistent
    for value, expected in pure_text + pure_text:
        randomized_value = FAKER.randomize_string(
            value, null_values_to_skip=["null", "dont"]
        )
        assert len(randomized_value) == len(value)
        assert randomized_value == expected

    # Almost any full numeric will likely be a real seen value, so
    # we don't show expected values here. We just test it is different
    # and in the expected format
    digits = ["12345", "19665", "123", "970"]
    for value in digits + digits:
        randomized_value = FAKER.randomize_string(value, null_values_to_skip=None)
        assert len(randomized_value) == len(value)
        assert randomized_value != value
        assert randomized_value.isdigit()


def test_randomize_name() -> None:
    """Tests that the randomize_name function returns a name of the same length."""
    pairs = [
        # Intentionally prefixing Test to not leak any real name randomization here.
        (("Test Doppler Nick", "Edward Stevens"), NameType.FULL_NAME),
        (("Test Tallant", "Drake"), NameType.LAST_NAME),
        (("Test Dominik", "Karen"), NameType.FIRST_NAME),
        (("Test Szoboszlai", "Hodges"), NameType.LAST_NAME),
        (("Test Mohamed Salah", "John Villanueva"), NameType.FULL_NAME),
    ]
    # Run each one twice to ensure that the randomization is consistent
    for (value, expected), name_type in pairs + pairs:
        randomized_value = FAKER.randomize_name(
            value, name_type, null_values_to_skip=["null"]
        )
        assert randomized_value == expected


def test_randomize_birthdate() -> None:
    """Tests that the randomize_birthdate function returns a date of the same format."""
    # Using dates from 1221 and 1495, which we won't see in our real data
    # Note that the dates are the same, even if the format is different!
    pairs = [
        (("1221-01-01", ["DATE_PARSE('%Y-%m-%d', {col_name})"]), "1220-12-19"),
        (("1221/01/01", ["DATE_PARSE('%Y/%m/%d', {col_name})"]), "1220/12/19"),
        (("1221.01.01", ["DATE_PARSE('%Y.%m.%d', {col_name})"]), "1220.12.19"),
        (
            ("1221-01-01 00:00:00", ["DATE_PARSE('%Y-%m-%d %H:%M:%S', {col_name})"]),
            "1220-12-19 00:00:00",
        ),
        (
            (
                "1221-01-01 00:00:00.000000",
                ["DATE_PARSE('%Y-%m-%d %H:%M:%S.%f', {col_name})"],
            ),
            "1220-12-19 00:00:00.000000",
        ),
        (("1495-04-30", ["DATE_PARSE('%Y-%m-%d', {col_name})"]), "1496-04-02"),
        (("1495/04/30", ["DATE_PARSE('%Y/%m/%d', {col_name})"]), "1496/04/02"),
        (("1495.04.30", ["DATE_PARSE('%Y.%m.%d', {col_name})"]), "1496.04.02"),
        (("1900.01.01", ["DATE_PARSE('%Y.%m.%d', {col_name})"]), "1900.01.01"),
    ]
    # Run each one twice to ensure that the randomization is consistent
    for (value, parsers), expected in pairs + pairs:
        randomized_value = FAKER.randomize_birthdate(
            value, parsers, null_values_to_skip=["1900.01.01"]
        )
        assert randomized_value == expected

    assert (
        FAKER.randomize_birthdate(
            "", ["DATE_PARSE('%Y-%m-%d', {col_name})"], null_values_to_skip=None
        )
        == ""
    )

    with pytest.raises(
        ValueError,
        match="Could not parse the date string '1495-04-30' with any of the provided formats",
    ):
        FAKER.randomize_birthdate(
            "1495-04-30",
            [
                "DATE_PARSE('%Y/%m/%d', {col_name})",
            ],
            null_values_to_skip=None,
        )


def test_randomize_fixture_data() -> None:
    """
    Tests that the randomize_fixture_data function returns a DataFrame with the same shape and columns.

    Input data
    ----------
            name   birthdate  important  numbers
    0   GP Janet  1478-01-01       holy        1
    1   GP Chidi  1480-02-02       moly        2
    2  GP Elanor  1482-03-03  forkballs        3
    3  GP Tahani  1486-05-05     batman        4
    4   GP Jason  1486-05-05        wow        5

    Turns into this
    ----------------
           name   birthdate  important  numbers
    0     Randy  1477-07-28       OFNW        1
    1  Lawrence  1480-01-19       GULS        2
    2   Shannon  1483-02-25  NGKKWBLJV        3
    3    Curtis  1486-05-20     WVVQVQ        4
    4   Jeffrey  1486-05-20        WEC        5
    """
    data = {
        # Intentionally prefixing GP to not leak any real name randomization here.
        "name": ["GP Janet", "GP Chidi", "GP Elanor", "GP Tahani", "GP Jason"],
        # Intentionally using really old dates to not leak any real date randomization here.
        "birthdate": [
            "1478-01-01",
            "1480-02-02",
            "1482-03-03",
            "1486-05-05",
            "1486-05-05",
        ],
        "important": ["holy", "moly", "forkballs", "batman", "wow"],
        "numbers": [1, 2, 3, 4, 5],
    }

    df = pd.DataFrame(data)

    config = MagicMock(DirectIngestRawFileConfig)
    config.file_tag = "test"
    config.current_pii_columns = [
        RawTableColumnInfo(
            state_code=StateCode.US_XX,
            file_tag="test",
            name="name",
            description="name",
            field_type=RawTableColumnFieldType.STRING,
            is_pii=True,
        ),
        RawTableColumnInfo(
            state_code=StateCode.US_XX,
            file_tag="test",
            name="birthdate",
            description="birthdate",
            field_type=RawTableColumnFieldType.DATETIME,
            datetime_sql_parsers=[
                "SAFE.PARSE_DATETIME('%Y-%m-%d', {col_name})",
            ],
            is_pii=True,
        ),
        RawTableColumnInfo(
            state_code=StateCode.US_XX,
            file_tag="test",
            description="important",
            name="important",
            field_type=RawTableColumnFieldType.STRING,
            is_pii=True,
        ),
    ]

    df = randomize_fixture_data(df, config)
    assert df.name.to_list() == ["Randy", "Lawrence", "Shannon", "Curtis", "Jeffrey"]
    assert df.birthdate.to_list() == [
        "1477-07-28",
        "1480-01-19",
        "1483-02-25",
        "1486-05-20",
        "1486-05-20",
    ]
    assert df.important.to_list() == ["yiti", "timh", "ieebwfgpo", "epknej", "nos"]
    assert df.numbers.to_list() == [1, 2, 3, 4, 5]


def test_randomize_export_table_fixture_data() -> None:
    """Tests that export table randomization changes exactly the PII columns,
    deterministically, and leaves bookkeeping columns alone."""
    # Intentionally prefixing GP / using very old dates so this test does not
    # leak any real value's randomization.
    df = pd.DataFrame(
        {
            "id": [1, 2],
            "recidiviz_id": ["GP-1111", "GP-2222"],
            "surname": ["GP Shellstrop", "GP Mendoza"],
            "given_name": ["GP Elanor", "GP Jason"],
            "middle_names": [[], ["GP Peleaz", "GP Tahani"]],
            "name_suffix": [None, "JR"],
            "use": ["OFFICIAL", "ALIAS"],
            "source_type": ["STATE_DATA_SYSTEM", "STATE_DATA_SYSTEM"],
            "source_product_app": [None, None],
            "last_updated_utc": ["2026-01-01 00:00:00", "2026-01-01 00:00:00"],
        }
    )
    results = [
        randomize_export_table_fixture_data(df.copy(), "names") for _ in range(2)
    ]
    # Randomization is deterministic across runs.
    pd.testing.assert_frame_equal(results[0], results[1])
    result = results[0]
    assert result.to_dict("list") == {
        "id": [1, 2],
        "recidiviz_id": ["EX-5229", "XO-1555"],
        "surname": ["Knight", "Andrade"],
        "given_name": ["Shannon", "Jeffrey"],
        "middle_names": [[], ["Marcus", "Curtis"]],
        "name_suffix": [None, "TW"],
        "use": ["OFFICIAL", "ALIAS"],
        "source_type": ["STATE_DATA_SYSTEM", "STATE_DATA_SYSTEM"],
        "source_product_app": [None, None],
        "last_updated_utc": ["2026-01-01 00:00:00", "2026-01-01 00:00:00"],
    }

    # recidiviz_id randomizes identically in every table, keeping joins intact.
    dob_df = pd.DataFrame(
        {
            "id": [7],
            "recidiviz_id": ["GP-1111"],
            "date": ["1482-03-03"],
            "canonical": [True],
            "canonical_locked": [False],
            "source_type": ["STATE_DATA_SYSTEM"],
            "source_product_app": [None],
            "last_updated_utc": ["2026-01-01 00:00:00"],
        }
    )
    dob_result = randomize_export_table_fixture_data(dob_df, "dates_of_birth")
    assert dob_result["recidiviz_id"][0] == result["recidiviz_id"][0] == "EX-5229"
    assert dob_result["date"][0] == "1483-02-25"


def test_randomize_export_table_fixture_data_unknown_table_raises() -> None:
    with pytest.raises(
        ValueError,
        match=r"Export table \[not_a_table\] has no column randomization kinds defined",
    ):
        randomize_export_table_fixture_data(pd.DataFrame(), "not_a_table")


def test_randomize_export_table_fixture_data_column_mismatch_raises() -> None:
    """A frame whose columns have drifted from the spec must fail loudly rather
    than silently skipping randomization for the drifted columns."""
    with pytest.raises(
        ValueError,
        match=r"Columns pulled for export table \[emails\] do not match",
    ):
        randomize_export_table_fixture_data(
            pd.DataFrame({"recidiviz_id": ["GP-1111"]}), "emails"
        )


def test_every_export_table_column_has_a_randomization_kind() -> None:
    """Every column of every export table must be classified in
    EXPORT_TABLE_COLUMN_RANDOMIZATION_KINDS, so a column added to the export
    cannot flow into a committed fixture unrandomized."""
    collection = build_identity_service_export_source_table_collection_for_tenant(
        Tenant.US_XX
    )
    schema_columns_by_table_id = {
        address.table_id: {field.name for field in config.schema_fields}
        for address, config in collection.source_tables_by_address.items()
    }
    assert set(EXPORT_TABLE_COLUMN_RANDOMIZATION_KINDS) == set(
        schema_columns_by_table_id
    ), (
        "EXPORT_TABLE_COLUMN_RANDOMIZATION_KINDS must have exactly one entry "
        "per identity service export table."
    )
    for table_id, schema_columns in schema_columns_by_table_id.items():
        spec_columns = set(EXPORT_TABLE_COLUMN_RANDOMIZATION_KINDS[table_id])
        assert spec_columns == schema_columns, (
            f"EXPORT_TABLE_COLUMN_RANDOMIZATION_KINDS must classify exactly the "
            f"columns of export table [{table_id}]. Missing from the spec: "
            f"{sorted(schema_columns - spec_columns)}. Not in the schema: "
            f"{sorted(spec_columns - schema_columns)}."
        )


# Randomization kinds that operate on a whole array cell rather than a scalar.
_ARRAY_RANDOMIZATION_KINDS = {ExportColumnRandomizationKind.FIRST_NAME_ARRAY}


def test_repeated_columns_use_array_randomization_kinds() -> None:
    """A REPEATED export column holds an array per cell. A scalar randomization
    kind (including NOT_PII, which skips the column entirely) would stringify
    the array on the way into the fixture CSV, and the written fixture would
    fail to seed; array columns must use an array-aware kind, and scalar
    columns must not."""
    collection = build_identity_service_export_source_table_collection_for_tenant(
        Tenant.US_XX
    )
    for address, config in collection.source_tables_by_address.items():
        for field in config.schema_fields:
            kind = EXPORT_TABLE_COLUMN_RANDOMIZATION_KINDS[address.table_id][field.name]
            if field.mode == "REPEATED":
                assert kind in _ARRAY_RANDOMIZATION_KINDS, (
                    f"REPEATED column [{field.name}] of export table "
                    f"[{address.table_id}] must use an array-aware "
                    f"randomization kind, found [{kind}]."
                )
            else:
                assert kind not in _ARRAY_RANDOMIZATION_KINDS, (
                    f"Scalar column [{field.name}] of export table "
                    f"[{address.table_id}] must not use the array randomization "
                    f"kind [{kind}]."
                )
