#  Recidiviz - a data platform for criminal justice reform
#  Copyright (C) 2022 Recidiviz, Inc.
#
#  This program is free software: you can redistribute it and/or modify
#  it under the terms of the GNU General Public License as published by
#  the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  This program is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU General Public License for more details.
#
#  You should have received a copy of the GNU General Public License
#  along with this program.  If not, see <https://www.gnu.org/licenses/>.
#  =============================================================================
"""Tests for the Workflows ETL delegates."""
from typing import Sequence
from unittest import TestCase

from recidiviz.big_query.big_query_view_column import BigQueryViewColumn
from recidiviz.calculator.query.state.views.workflows.column_pii_category import (
    ColumnPiiCategory,
)
from recidiviz.calculator.query.state.views.workflows.workflows_view_column import (
    String,
)
from recidiviz.cloud_storage.gcsfs_path import GcsfsFilePath
from recidiviz.common.constants.states import StateCode
from recidiviz.utils.metadata import local_project_id_override
from recidiviz.workflows.etl.workflows_etl_delegate import WorkflowsETLDelegate

SEED = "A123456"
FILENAME = "export_filename.json"


class TestETLDelegate(WorkflowsETLDelegate):
    async def run_etl(self) -> None:
        pass

    @classmethod
    def supports_file(cls, state_code: StateCode, filename: str) -> bool:
        return True


class TestETLDelegateWithPseudonymizedFields(TestETLDelegate):
    STATIC_PSEUDONYMIZED_FIELDS = {
        "person_name": {
            "given_names": "first_name",
            "middle_names": "first_name",
            "surname": "last_name",
        },
        "address": "address",
        "current_physical_residence_address_unstructured": "address",
        "current_physical_residence_address_structured": {
            "address_line_1": "street_address",
            "address_line_2": "secondary_address",
            "address_city": "city",
            "address_zip": "zipcode",
        },
        "phone_number": "phone_number",
        "email_address": "email",
    }


class TestETLDelegateWithDisplayIdPseudonymizedField(TestETLDelegate):
    STATIC_PSEUDONYMIZED_FIELDS = {
        "display_id": "uuid4",
        "display_person_external_id": "uuid4",
    }


class TestWorkflowsETLDelegate(TestCase):
    """Tests for the Workflows ETL delegate."""

    def test_get_filepath_uses_project_id(self) -> None:
        """Tests that get_filepath() incorporates the current project ID."""
        with local_project_id_override("test-project"):
            delegate = TestETLDelegate(StateCode.US_XX, FILENAME)
            self.assertEqual(
                GcsfsFilePath(
                    bucket_name="test-project-practices-etl-data",
                    blob_name="US_XX/export_filename.json",
                ),
                delegate.get_filepath(),
            )


class TestPseudonymizedFields(TestCase):
    """Tests for WorkflowsETLDelegate.pseudonymized_fields."""

    def test_returns_none_without_static_pseudonymized_fields(self) -> None:
        delegate = TestETLDelegate(StateCode.US_XX, FILENAME)
        self.assertIsNone(delegate.pseudonymized_fields)

    def test_returns_static_fields_with_missing_metadata(self) -> None:
        class TestETLDelegateWithStaticMetadata(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {
                "display_id": "uuid4",
            }

        delegate = TestETLDelegateWithStaticMetadata(StateCode.US_XX, FILENAME)
        self.assertEqual(
            {"display_id": "uuid4"},
            delegate.pseudonymized_fields,
        )

    def test_returns_static_fields_with_no_pii_metadata(self) -> None:
        class TestETLDelegateWithNonPiiSchemaMetadata(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {"display_id": "uuid4"}

            def metadata_schema(self) -> Sequence[BigQueryViewColumn]:
                return [
                    String(
                        name="custody_level",
                        description="Custody level",
                        mode="NULLABLE",
                        pii_category=ColumnPiiCategory.NOT_PII,
                    ),
                ]

        delegate = TestETLDelegateWithNonPiiSchemaMetadata(StateCode.US_XX, FILENAME)
        self.assertEqual({"display_id": "uuid4"}, delegate.pseudonymized_fields)

    def test_metadata_pii_columns_added_to_static_fields(self) -> None:
        class TestETLDelegateWithStaticAndSchemaMetadata(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {
                "display_id": "uuid4",
            }

            def metadata_schema(self) -> Sequence[BigQueryViewColumn]:
                return [
                    String(
                        name="state_id",
                        description="State ID",
                        mode="NULLABLE",
                        pii_category=ColumnPiiCategory.EXTERNAL_ID,
                    ),
                ]

        delegate = TestETLDelegateWithStaticAndSchemaMetadata(StateCode.US_XX, FILENAME)
        self.assertEqual(
            {
                "display_id": "uuid4",
                "metadata": {"state_id": "uuid4"},
            },
            delegate.pseudonymized_fields,
        )


class TestPseudonymizeRecord(TestCase):
    """Tests for WorkflowsETLDelegate.pseudonymize_record."""

    def test_returns_none_without_pseudonymized_fields(self) -> None:
        delegate = TestETLDelegate(StateCode.US_XX, FILENAME)
        record = {
            "person_external_id": "A123456",
            "state_code": "US_XX",
            "email_address": "jane.realperson@testdomain.com",
        }
        self.assertIsNone(delegate.pseudonymize_record(record, seed=SEED))

    def test_replaces_only_configured_fields(self) -> None:
        delegate = TestETLDelegateWithPseudonymizedFields(StateCode.US_XX, FILENAME)
        record = {
            "person_external_id": "A123456",
            "state_code": "US_XX",
            "person_name": {
                "given_names": "Jane",
                "surname": "Realperson",
                "name_suffix": "Jr",
            },
            "address": "123 Real St. Real City, XX",
            "current_physical_residence_address_unstructured": "123 Real St. Real City, XX",
            "current_physical_residence_address_structured": {
                "address_line_1": "123 Real St.",
                "address_line_2": "Apt. 1",
                "address_city": "Real City",
                "address_zip": "00000",
            },
            "phone_number": "1234567890",
            "email_address": "jane.realperson@testdomain.com",
        }
        self.assertEqual(
            {
                "person_external_id": "A123456",
                "state_code": "US_XX",
                "person_name": {
                    "given_names": "Sandra",
                    "surname": "Hall",
                    "name_suffix": "Jr",
                },
                "address": "1830 Williamson Union\nJefferyshire, IA 25024",
                "current_physical_residence_address_unstructured": "835 Jonathan Stravenue Suite 098\nJuantown, MI 79020",
                "current_physical_residence_address_structured": {
                    "address_line_1": "23373 Jones Drive Apt. 545",
                    "address_line_2": "Apt. 673",
                    "address_city": "East Kristyville",
                    "address_zip": "01662",
                },
                "phone_number": "390.602.2218x2934",
                "email_address": "luis76@example.com",
            },
            delegate.pseudonymize_record(record, seed=SEED),
        )

    def test_does_not_mutate_input_record(self) -> None:
        delegate = TestETLDelegateWithPseudonymizedFields(StateCode.US_XX, FILENAME)
        record = {
            "email_address": "jane.realperson@testdomain.com",
            "person_name": {"given_names": "Jane", "surname": "Realperson"},
        }
        delegate.pseudonymize_record(record, seed=SEED)
        self.assertEqual(
            {
                "email_address": "jane.realperson@testdomain.com",
                "person_name": {"given_names": "Jane", "surname": "Realperson"},
            },
            record,
        )

    def test_no_change_to_record_when_pseudonymized_field_missing_from_record(
        self,
    ) -> None:
        class TestETLDelegateWithEmailPseudonymizedField(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {"email_address": "email"}

        delegate = TestETLDelegateWithEmailPseudonymizedField(StateCode.US_XX, FILENAME)
        result = delegate.pseudonymize_record(record={"state_code": "US_XX"}, seed=SEED)
        self.assertEqual({"state_code": "US_XX"}, result)

    def test_returns_none_when_nested_field_is_not_a_dict(self) -> None:
        class TestETLDelegateWithAddressPseudonymizedField(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {"address": {"address_city": "city"}}

        delegate = TestETLDelegateWithAddressPseudonymizedField(
            StateCode.US_XX, FILENAME
        )
        with self.assertLogs(level="INFO") as logs:
            self.assertIsNone(
                delegate.pseudonymize_record(
                    record={
                        "pseudonymized_id": "p_4f2a9c",
                        "address": "123 Real St",
                    },
                    seed=SEED,
                )
            )
        self.assertEqual(
            [
                "INFO:root:Failed to create the pseudonymized record for "
                "pseudonymized ID: p_4f2a9c. Expected a dict or a json object "
                "string but received a <class 'str'>."
            ],
            logs.output,
        )

    def test_returns_none_when_nested_field_is_not_a_str(self) -> None:
        class TestETLDelegateWithAddressPseudonymizedField(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {"address": "address"}

        delegate = TestETLDelegateWithAddressPseudonymizedField(
            StateCode.US_XX, FILENAME
        )
        with self.assertLogs(level="INFO") as logs:
            self.assertIsNone(
                delegate.pseudonymize_record(
                    record={
                        "pseudonymized_id": "p_4f2a9c",
                        "address": {"address_city": "RealCity"},
                    },
                    seed=SEED,
                )
            )
        self.assertEqual(
            [
                "INFO:root:Failed to create the pseudonymized record. Expected a "
                "string, integer, or double value for field: address. Did not expect "
                "a dictionary. Pseudonymized ID: p_4f2a9c."
            ],
            logs.output,
        )

    def test_returns_none_when_doubly_nested_field_does_not_match(self) -> None:
        class TestETLDelegateWithDoublyNestedPseudonymizedField(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {
                "metadata": {"address": {"address_city": "city"}}
            }

        delegate = TestETLDelegateWithDoublyNestedPseudonymizedField(
            StateCode.US_XX, FILENAME
        )
        with self.assertLogs(level="INFO") as logs:
            self.assertIsNone(
                delegate.pseudonymize_record(
                    record={
                        "pseudonymized_id": "p_4f2a9c",
                        "metadata": '{"address": "123 Real St"}',
                    },
                    seed=SEED,
                )
            )
        self.assertEqual(
            [
                "INFO:root:Failed to create the pseudonymized record for "
                "pseudonymized ID: p_4f2a9c. Expected a dict or a json object "
                "string but received a <class 'str'>."
            ],
            logs.output,
        )

    def test_replaces_fields_in_each_list_element(self) -> None:
        class TestETLDelegateWithListPseudonymizedField(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {
                "metadata": {"case_notes": [{"note_body": "word"}]}
            }

        delegate = TestETLDelegateWithListPseudonymizedField(StateCode.US_XX, FILENAME)
        record = {
            "metadata": '{"case_notes": ['
            '{"note_title": "Housing", "note_body": "Jane moved."}, '
            '{"note_title": "Employment", "note_body": "Jane got a job."}]}'
        }
        self.assertEqual(
            {
                "metadata": '{"case_notes": ['
                '{"note_title": "Housing", "note_body": "will"}, '
                '{"note_title": "Employment", "note_body": "economy"}]}'
            },
            delegate.pseudonymize_record(record, seed=SEED),
        )

    def test_replaces_fields_in_each_list_multiple_element(self) -> None:
        class TestETLDelegateWithListPseudonymizedField(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {
                "metadata": {
                    "case_notes": [{"note_body": "word", "note_title": "word"}]
                }
            }

        delegate = TestETLDelegateWithListPseudonymizedField(StateCode.US_XX, FILENAME)
        record = {
            "metadata": '{"case_notes": ['
            '{"note_title": "Housing", "note_body": "Jane moved."}, '
            '{"note_title": "Employment", "note_body": "Jane got a job."}]}'
        }
        self.assertEqual(
            {
                "metadata": '{"case_notes": ['
                '{"note_title": "economy", "note_body": "will"}, '
                '{"note_title": "agency", "note_body": "early"}]}'
            },
            delegate.pseudonymize_record(record, seed=SEED),
        )

    def test_replaces_fields_nested_in_json_string(self) -> None:
        delegate = TestETLDelegateWithPseudonymizedFields(StateCode.US_XX, FILENAME)
        record = {
            "person_external_id": "A123456",
            "person_name": '{"given_names": "Jane", "surname": "Realperson", '
            '"name_suffix": "Jr"}',
        }
        self.assertEqual(
            {
                "person_external_id": "A123456",
                "person_name": '{"given_names": "Sandra", "surname": "Hall", '
                '"name_suffix": "Jr"}',
            },
            delegate.pseudonymize_record(record, seed=SEED),
        )

    def test_replaces_fields_in_each_element_of_json_array_string(self) -> None:
        class TestETLDelegateWithListPseudonymizedField(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {"sentences": [{"sentence_id": "word"}]}

        delegate = TestETLDelegateWithListPseudonymizedField(StateCode.US_XX, FILENAME)
        record = {
            "sentences": '[{"sentence_id": "S-1042", "sentence_length_days": 365}, '
            '{"sentence_id": "S-2210", "sentence_length_days": 90}]'
        }
        self.assertEqual(
            {
                "sentences": '[{"sentence_id": "will", "sentence_length_days": 365}, '
                '{"sentence_id": "economy", "sentence_length_days": 90}]'
            },
            delegate.pseudonymize_record(record, seed=SEED),
        )

    def test_replaces_fields_in_each_json_string_element_of_list(self) -> None:
        class TestETLDelegateWithListPseudonymizedField(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {"tasks": [{"note": "word"}]}

        delegate = TestETLDelegateWithListPseudonymizedField(StateCode.US_XX, FILENAME)
        record = {
            "tasks": [
                '{"type": "contact", "note": "Jane moved."}',
                '{"type": "home_visit", "note": "Jane got a job."}',
            ]
        }
        self.assertEqual(
            {
                "tasks": [
                    '{"type": "contact", "note": "will"}',
                    '{"type": "home_visit", "note": "economy"}',
                ]
            },
            delegate.pseudonymize_record(record, seed=SEED),
        )

    def test_returns_none_when_list_field_json_string_is_not_an_array(self) -> None:
        class TestETLDelegateWithListPseudonymizedField(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {"sentences": [{"sentence_id": "word"}]}

        delegate = TestETLDelegateWithListPseudonymizedField(StateCode.US_XX, FILENAME)
        with self.assertLogs(level="INFO") as logs:
            self.assertIsNone(
                delegate.pseudonymize_record(
                    record={
                        "pseudonymized_id": "p_4f2a9c",
                        "sentences": '{"sentence_id": "S-1042"}',
                    },
                    seed=SEED,
                )
            )
        self.assertEqual(
            [
                "INFO:root:Failed to create the pseudonymized record. Expected a list "
                "or json array string for field: sentences. Pseudonymized ID: "
                "p_4f2a9c."
            ],
            logs.output,
        )

    def test_returns_none_when_list_field_is_not_a_list_of_dicts(self) -> None:
        class TestETLDelegateWithListPseudonymizedField(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {"case_notes": [{"note_body": "paragraph"}]}

        delegate = TestETLDelegateWithListPseudonymizedField(StateCode.US_XX, FILENAME)
        with self.assertLogs(level="INFO") as logs:
            self.assertIsNone(
                delegate.pseudonymize_record(
                    record={
                        "pseudonymized_id": "p_4f2a9c",
                        "case_notes": ["Jane moved."],
                    },
                    seed=SEED,
                )
            )
        self.assertEqual(
            [
                "INFO:root:Failed to create the pseudonymized record for "
                "pseudonymized ID: p_4f2a9c. Expected a dict or a json object "
                "string but received a <class 'str'>.",
            ],
            logs.output,
        )

    def test_returns_none_when_list_config_element_is_not_a_dict(self) -> None:
        class TestETLDelegateWithBadListPseudonymizedField(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {"case_notes": ["paragraph"]}

        delegate = TestETLDelegateWithBadListPseudonymizedField(
            StateCode.US_XX, FILENAME
        )
        with self.assertLogs(level="INFO") as logs:
            self.assertIsNone(
                delegate.pseudonymize_record(
                    record={
                        "pseudonymized_id": "p_4f2a9c",
                        "case_notes": [{"note_body": "Jane moved."}],
                    },
                    seed=SEED,
                )
            )
        self.assertEqual(
            [
                "INFO:root:Failed to create a pseudonymized record. Expected a "
                "single-dict list in pseudonymized field config for field "
                "[case_notes], found [['paragraph']]. Pseudonymized ID: p_4f2a9c."
            ],
            logs.output,
        )

    def test_returns_none_when_list_config_has_multiple_dicts(self) -> None:
        class TestETLDelegateWithBadListPseudonymizedField(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {
                "case_notes": [{"note_body": "paragraph"}, {"note_title": "word"}]
            }

        delegate = TestETLDelegateWithBadListPseudonymizedField(
            StateCode.US_XX, FILENAME
        )
        with self.assertLogs(level="INFO") as logs:
            self.assertIsNone(
                delegate.pseudonymize_record(
                    record={
                        "pseudonymized_id": "p_4f2a9c",
                        "case_notes": [{"note_body": "Jane moved."}],
                    },
                    seed=SEED,
                )
            )
        self.assertEqual(
            [
                "INFO:root:Failed to create a pseudonymized record. Expected a "
                "single-dict list in pseudonymized field config for field "
                "[case_notes], found [[{'note_body': 'paragraph'}, {'note_title': "
                "'word'}]]. Pseudonymized ID: p_4f2a9c."
            ],
            logs.output,
        )

    def test_returns_none_on_unexpected_config_type(self) -> None:
        class TestETLDelegateWithBadPseudonymizedField(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {"phone_number": 123}

        delegate = TestETLDelegateWithBadPseudonymizedField(StateCode.US_XX, FILENAME)
        with self.assertLogs(level="INFO") as logs:
            self.assertIsNone(
                delegate.pseudonymize_record(
                    record={
                        "pseudonymized_id": "p_4f2a9c",
                        "phone_number": "1234567890",
                    },
                    seed=SEED,
                )
            )
        self.assertEqual(
            [
                "INFO:root:Failed to create a pseudonymized record. Unexpected "
                "pseudonymized field type [<class 'int'>] for field [phone_number]. "
                "Pseudonymized ID: p_4f2a9c."
            ],
            logs.output,
        )

    def test_failure_log_shows_none_for_missing_row_ids(self) -> None:
        class TestETLDelegateWithAddressPseudonymizedField(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {"address": {"address_city": "city"}}

        delegate = TestETLDelegateWithAddressPseudonymizedField(
            StateCode.US_XX, FILENAME
        )
        with self.assertLogs(level="INFO") as logs:
            self.assertIsNone(
                delegate.pseudonymize_record(
                    record={"address": "123 Real St"}, seed=SEED
                )
            )
        self.assertEqual(
            [
                "INFO:root:Failed to create the pseudonymized record for "
                "pseudonymized ID: None. Expected a dict or a json object "
                "string but received a <class 'str'>.",
            ],
            logs.output,
        )

    def test_replaces_display_id_with_pseudo_id(self) -> None:
        delegate = TestETLDelegateWithDisplayIdPseudonymizedField(
            StateCode.US_XX, FILENAME
        )
        record = {
            "display_id": "A123456",
            "pseudonymized_id": "d123",
            "state_code": "US_XX",
        }
        self.assertEqual(
            {
                "display_id": "d123",
                "pseudonymized_id": "d123",
                "state_code": "US_XX",
            },
            delegate.pseudonymize_record(record, seed=SEED),
        )

    def test_replaces_display_person_external_id_with_pseudo_id(self) -> None:
        delegate = TestETLDelegateWithDisplayIdPseudonymizedField(
            StateCode.US_XX, FILENAME
        )
        record = {
            "display_id": "A123456",
            "display_person_external_id": "A123456",
            "pseudonymized_id": "d123",
            "state_code": "US_XX",
        }
        self.assertEqual(
            {
                "display_id": "d123",
                "display_person_external_id": "d123",
                "pseudonymized_id": "d123",
                "state_code": "US_XX",
            },
            delegate.pseudonymize_record(record, seed=SEED),
        )

    def test_replaces_display_id_with_fake_value_without_pseudo_id(
        self,
    ) -> None:
        delegate = TestETLDelegateWithDisplayIdPseudonymizedField(
            StateCode.US_XX, FILENAME
        )
        record = {"display_id": "A123456", "state_code": "US_XX"}
        self.assertEqual(
            {
                "display_id": "05edf9a3-3b82-46f8-bce0-c636ebf6758a",
                "state_code": "US_XX",
            },
            delegate.pseudonymize_record(record, seed=SEED),
        )

    def test_replaces_display_id_with_fake_value_when_pseudo_id_is_null(
        self,
    ) -> None:
        delegate = TestETLDelegateWithDisplayIdPseudonymizedField(
            StateCode.US_XX, FILENAME
        )
        record = {
            "display_id": "A123456",
            "pseudonymized_id": None,
            "state_code": "US_XX",
        }
        self.assertEqual(
            {
                "display_id": "05edf9a3-3b82-46f8-bce0-c636ebf6758a",
                "pseudonymized_id": None,
                "state_code": "US_XX",
            },
            delegate.pseudonymize_record(record, seed=SEED),
        )

    def test_raises_on_unknown_provider(self) -> None:
        class TestETLDelegateWithIncorrectPseudonymizedField(TestETLDelegate):
            STATIC_PSEUDONYMIZED_FIELDS = {"person_name": "person.first_name"}

        delegate = TestETLDelegateWithIncorrectPseudonymizedField(
            StateCode.US_XX, FILENAME
        )
        with self.assertRaisesRegex(
            AttributeError,
            r"^'Generator' object has no attribute 'person\.first_name'$",
        ):
            delegate.pseudonymize_record(  # pylint: disable=protected-access
                record={"person_name": "Jane"},
                seed=SEED,
            )
