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
"""Tests for IdentityServiceExportTableFixture."""
import os
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd

from recidiviz.common.constants.tenants import Tenant
from recidiviz.tests.ingest.direct.identity_service_export_table_fixture import (
    IdentityServiceExportTableFixture,
)

_NAMES_CSV_HEADER = (
    "id,recidiviz_id,surname,given_name,middle_names,name_suffix,use,"
    "source_type,source_product_app,last_updated_utc\n"
)
_DATES_OF_BIRTH_CSV_HEADER = (
    "id,recidiviz_id,date,canonical,canonical_locked,source_type,"
    "source_product_app,last_updated_utc\n"
)


def _cause(exception: BaseException) -> BaseException:
    """Returns |exception|'s cause, failing the test if it has none."""
    assert exception.__cause__ is not None
    return exception.__cause__


class IdentityServiceExportTableFixtureTest(unittest.TestCase):
    """Tests for IdentityServiceExportTableFixture."""

    def setUp(self) -> None:
        # enterContext closes the directory at cleanup, which pylint doesn't model.
        temp_dir = self.enterContext(
            tempfile.TemporaryDirectory()  # pylint: disable=consider-using-with
        )
        self.fixture_path = os.path.join(temp_dir, "identities.csv")
        self.enterContext(
            patch(
                "recidiviz.tests.ingest.direct.identity_service_export_table_fixture."
                "fixture_path_for_identity_service_export_table",
                return_value=self.fixture_path,
            )
        )
        self.fixture = IdentityServiceExportTableFixture(Tenant.US_XX, "identities")

    def _write_fixture(self, contents: str) -> None:
        with open(self.fixture_path, "w", encoding="utf-8") as f:
            f.write(contents)

    def _full_names_dataframe(self) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "id": [1, 2],
                "recidiviz_id": [
                    "11111111-1111-1111-1111-111111111111",
                    "22222222-2222-2222-2222-222222222222",
                ],
                "surname": ["AAA", "BBB"],
                "given_name": ["CCC", "DDD"],
                "middle_names": [["EEE", "FFF"], []],
                "name_suffix": ["JR", "SR"],
                "use": ["OFFICIAL", "ALIAS"],
                "source_type": ["IMPORT", "IMPORT"],
                "source_product_app": ["APP_A", "APP_B"],
                "last_updated_utc": [
                    "2026-01-01T00:00:00",
                    "2026-01-02T00:00:00",
                ],
            }
        )

    def test_unknown_export_table_id(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Found no identity service export table with id \[not_a_table\]\. "
            r"Valid tables: \[dates_of_birth, emails, ethnicities, external_ids, "
            r"genders, identities, names, phone_numbers, races, sexes\]\.$",
        ):
            IdentityServiceExportTableFixture(Tenant.US_XX, "not_a_table")

    def test_fixture_with_column_not_in_schema(self) -> None:
        self._write_fixture(
            "recidiviz_id,bogus_column\n11111111-1111-1111-1111-111111111111,oops\n"
        )
        with self.assertRaisesRegex(
            ValueError,
            r"^Found extra columns \[\['bogus_column'\]\] for fixture \[.*\] that "
            r"are not columns of export table \[identities\]\.$",
        ):
            self.fixture.read_fixture_file_into_dataframe("basic")

    def test_fixture_with_tenant_column_rejected(self) -> None:
        """Per-tenant export tables carry no tenant column, so a fixture that
        still has one from the shared-dataset era fails loudly."""
        self._write_fixture(
            "recidiviz_id,tenant\n11111111-1111-1111-1111-111111111111,US_XX\n"
        )
        with self.assertRaisesRegex(
            ValueError,
            r"^Found extra columns \[\['tenant'\]\] for fixture \[.*\] that "
            r"are not columns of export table \[identities\]\.$",
        ):
            self.fixture.read_fixture_file_into_dataframe("basic")

    def test_fixture_missing_schema_columns(self) -> None:
        self._write_fixture("recidiviz_id\n11111111-1111-1111-1111-111111111111\n")
        with self.assertRaisesRegex(
            ValueError,
            r"^Fixture \[.*\] is missing columns \[.*\] of export table "
            r"\[identities\]\.$",
        ):
            self.fixture.read_fixture_file_into_dataframe("basic")

    def test_missing_fixture_file_error_names_table_and_test(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Failed to load fixture for export table \[identities\] for test "
            r"\[basic\]$",
        ):
            self.fixture.read_fixture_file_into_dataframe("basic")

    def test_repeated_string_column_round_trips(self) -> None:
        """middle_names on the names table is a REPEATED STRING column, whose
        cells hold arrays. Writing a dataframe of array values and seeding from
        the resulting fixture must yield real lists, not stringified arrays."""
        names_fixture = IdentityServiceExportTableFixture(Tenant.US_XX, "names")
        names_fixture.write_dataframe_into_fixture_file(
            self._full_names_dataframe(), "basic"
        )
        seeded_table = names_fixture.to_seeded_table(
            test_identifier="basic", dataset_id="some_dataset"
        )
        self.assertEqual(
            [
                {
                    "id": 1,
                    "recidiviz_id": "11111111-1111-1111-1111-111111111111",
                    "surname": "AAA",
                    "given_name": "CCC",
                    "middle_names": ["EEE", "FFF"],
                    "name_suffix": "JR",
                    "use": "OFFICIAL",
                    "source_type": "IMPORT",
                    "source_product_app": "APP_A",
                    "last_updated_utc": "2026-01-01T00:00:00",
                },
                {
                    "id": 2,
                    "recidiviz_id": "22222222-2222-2222-2222-222222222222",
                    "surname": "BBB",
                    "given_name": "DDD",
                    "middle_names": [],
                    "name_suffix": "SR",
                    "use": "ALIAS",
                    "source_type": "IMPORT",
                    "source_product_app": "APP_B",
                    "last_updated_utc": "2026-01-02T00:00:00",
                },
            ],
            seeded_table.rows,
        )

    def test_write_dataframe_does_not_modify_input(self) -> None:
        names_fixture = IdentityServiceExportTableFixture(Tenant.US_XX, "names")
        df = self._full_names_dataframe()
        names_fixture.write_dataframe_into_fixture_file(df, "basic")
        self.assertEqual([["EEE", "FFF"], []], list(df["middle_names"]))

    def test_repeated_string_cell_that_is_not_json(self) -> None:
        self._write_fixture(
            _NAMES_CSV_HEADER
            + "1,11111111-1111-1111-1111-111111111111,AAA,CCC,EEE,JR,OFFICIAL,"
            "IMPORT,APP_A,2026-01-01T00:00:00\n"
        )
        names_fixture = IdentityServiceExportTableFixture(Tenant.US_XX, "names")
        with self.assertRaisesRegex(
            ValueError,
            r"^Cannot seed fixture for export table \[names\] for test "
            r"\[basic\]\.$",
        ) as ctx:
            names_fixture.to_seeded_table(
                test_identifier="basic", dataset_id="some_dataset"
            )
        cell_error = _cause(ctx.exception)
        self.assertRegex(
            str(cell_error),
            r"^Fixture cell \[EEE\] in column \[middle_names\] does not parse "
            r"as the column's BigQuery type\.$",
        )
        self.assertRegex(
            str(_cause(cell_error)),
            r"^REPEATED STRING fixture cell \[EEE\] is not valid JSON\. Write "
            r'array cells as JSON arrays of strings, e\.g\. \["ANN", "MARIE"\] '
            r"or \[\] for an empty array\.$",
        )

    def test_repeated_string_cell_that_is_json_but_not_a_string_array(self) -> None:
        self._write_fixture(
            _NAMES_CSV_HEADER
            + '1,11111111-1111-1111-1111-111111111111,AAA,CCC,"[1, 2]",JR,'
            "OFFICIAL,IMPORT,APP_A,2026-01-01T00:00:00\n"
        )
        names_fixture = IdentityServiceExportTableFixture(Tenant.US_XX, "names")
        with self.assertRaisesRegex(
            ValueError,
            r"^Cannot seed fixture for export table \[names\] for test "
            r"\[basic\]\.$",
        ) as ctx:
            names_fixture.to_seeded_table(
                test_identifier="basic", dataset_id="some_dataset"
            )
        self.assertRegex(
            str(_cause(_cause(ctx.exception))),
            r"^REPEATED STRING fixture cell \[\[1, 2\]\] is not a JSON array of "
            r"strings\.$",
        )

    def test_date_cell_that_is_not_an_iso_date(self) -> None:
        self._write_fixture(
            _DATES_OF_BIRTH_CSV_HEADER
            + "1,11111111-1111-1111-1111-111111111111,01/02/2020,true,false,"
            "IMPORT,APP_A,2026-01-01T00:00:00\n"
        )
        dob_fixture = IdentityServiceExportTableFixture(Tenant.US_XX, "dates_of_birth")
        with self.assertRaisesRegex(
            ValueError,
            r"^Cannot seed fixture for export table \[dates_of_birth\] for test "
            r"\[basic\]\.$",
        ) as ctx:
            dob_fixture.to_seeded_table(
                test_identifier="basic", dataset_id="some_dataset"
            )
        self.assertRegex(
            str(_cause(_cause(ctx.exception))),
            r"^DATE fixture cell \[01/02/2020\] is not an ISO date "
            r"\(YYYY-MM-DD\)\.$",
        )

    def test_boolean_cell_that_is_not_true_or_false(self) -> None:
        self._write_fixture(
            _DATES_OF_BIRTH_CSV_HEADER
            + "1,11111111-1111-1111-1111-111111111111,2020-01-02,yes,false,"
            "IMPORT,APP_A,2026-01-01T00:00:00\n"
        )
        dob_fixture = IdentityServiceExportTableFixture(Tenant.US_XX, "dates_of_birth")
        with self.assertRaisesRegex(
            ValueError,
            r"^Cannot seed fixture for export table \[dates_of_birth\] for test "
            r"\[basic\]\.$",
        ) as ctx:
            dob_fixture.to_seeded_table(
                test_identifier="basic", dataset_id="some_dataset"
            )
        self.assertRegex(
            str(_cause(_cause(ctx.exception))),
            r"^BOOLEAN fixture cell \[yes\] must be true or false\.$",
        )
