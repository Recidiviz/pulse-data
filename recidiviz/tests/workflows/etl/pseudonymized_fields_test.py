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
"""Tests for build_pseudonymized_fields_for_schema"""
from unittest import TestCase

from faker import Faker

from recidiviz.big_query import big_query_view_column
from recidiviz.calculator.query.state.views.workflows.column_pii_category import (
    ColumnPiiCategory,
)
from recidiviz.calculator.query.state.views.workflows.workflows_view_column import (
    Date,
    Integer,
    Json,
    Record,
    String,
)
from recidiviz.workflows.etl.pseudonymized_fields import (
    MAP_PII_CATEGORY_TO_FAKER_PROVIDER,
    build_pseudonymized_fields_for_schema,
    faker_provider_for_pii_category,
)


class FakerProviderForPiiCategoryTest(TestCase):
    """Tests to ensure all ColumnPiiCategory map to a real Faker provider."""

    def test_not_pii_has_no_faker_provider(self) -> None:
        self.assertIsNone(faker_provider_for_pii_category(ColumnPiiCategory.NOT_PII))

    def test_every_pii_category_maps_to_an_existing_faker_provider(self) -> None:
        faker = Faker()
        for pii_category in ColumnPiiCategory:
            if pii_category is ColumnPiiCategory.NOT_PII:
                continue
            faker_provider = MAP_PII_CATEGORY_TO_FAKER_PROVIDER[pii_category]
            self.assertIsNotNone(faker_provider)
            self.assertTrue(callable(getattr(faker, str(faker_provider), None)))


class BuildPseudonymizedFieldsForSchemaTest(TestCase):
    """Tests for build_pseudonymized_fields_for_schema"""

    def test_scalar_pii_columns_map_to_faker_providers(self) -> None:
        schema = [
            Integer(
                name="person_id",
                description="Person ID",
                mode="REQUIRED",
                pii_category=ColumnPiiCategory.NOT_PII,
            ),
            String(
                name="state_id",
                description="State ID",
                mode="NULLABLE",
                pii_category=ColumnPiiCategory.EXTERNAL_ID,
            ),
            Date(
                name="birthdate",
                description="Date of birth",
                mode="NULLABLE",
                pii_category=ColumnPiiCategory.DATE_OF_BIRTH,
            ),
        ]
        self.assertEqual(
            {"state_id": "uuid4", "birthdate": "date_of_birth"},
            build_pseudonymized_fields_for_schema(schema),
        )

    def test_nested_record_maps_to_nested_dict(self) -> None:
        schema = [
            Record(
                name="latest_assessment",
                description="Latest assessment",
                mode="NULLABLE",
                fields=[
                    String(
                        name="assessment_notes",
                        description="Assessor's notes",
                        mode="NULLABLE",
                        pii_category=ColumnPiiCategory.FREE_TEXT,
                    ),
                    Integer(
                        name="score",
                        description="Assessment score",
                        mode="NULLABLE",
                        pii_category=ColumnPiiCategory.NOT_PII,
                    ),
                ],
            ),
        ]
        self.assertEqual(
            {"latest_assessment": {"assessment_notes": "paragraph"}},
            build_pseudonymized_fields_for_schema(schema),
        )

    def test_repeated_record_maps_to_list_holding_nested_dict(self) -> None:
        schema = [
            Record(
                name="case_notes",
                description="Case notes",
                mode="REPEATED",
                fields=[
                    String(
                        name="note_title",
                        description="Note title",
                        mode="NULLABLE",
                        pii_category=ColumnPiiCategory.NOT_PII,
                    ),
                    String(
                        name="note_body",
                        description="Note body",
                        mode="NULLABLE",
                        pii_category=ColumnPiiCategory.FREE_TEXT,
                    ),
                ],
            ),
        ]
        self.assertEqual(
            {"case_notes": [{"note_body": "paragraph"}]},
            build_pseudonymized_fields_for_schema(schema),
        )

    def test_record_with_no_pii_subfields_is_omitted(self) -> None:
        schema = [
            Record(
                name="assessment",
                description="Latest assessment",
                mode="NULLABLE",
                fields=[
                    Integer(
                        name="score",
                        description="Assessment score",
                        mode="NULLABLE",
                        pii_category=ColumnPiiCategory.NOT_PII,
                    ),
                ],
            ),
        ]
        self.assertEqual({}, build_pseudonymized_fields_for_schema(schema))

    def test_json_maps_to_nested_dict(self) -> None:
        schema = [
            Json(
                name="person_details",
                description="Details about the person",
                mode="NULLABLE",
                fields=[
                    Date(
                        name="birthdate",
                        description="Date of birth",
                        mode="NULLABLE",
                        pii_category=ColumnPiiCategory.DATE_OF_BIRTH,
                    ),
                    String(
                        name="gender",
                        description="Gender",
                        mode="NULLABLE",
                        pii_category=ColumnPiiCategory.NOT_PII,
                    ),
                ],
            ),
        ]
        self.assertEqual(
            {"person_details": {"birthdate": "date_of_birth"}},
            build_pseudonymized_fields_for_schema(schema),
        )

    def test_repeated_json_maps_to_list_holding_nested_dict(self) -> None:
        schema = [
            Json(
                name="tasks",
                description="Upcoming supervision tasks",
                mode="REPEATED",
                fields=[
                    String(
                        name="type",
                        description="Task type",
                        mode="NULLABLE",
                        pii_category=ColumnPiiCategory.NOT_PII,
                    ),
                    String(
                        name="note",
                        description="Staff note about the task",
                        mode="NULLABLE",
                        pii_category=ColumnPiiCategory.FREE_TEXT,
                    ),
                ],
            ),
        ]
        self.assertEqual(
            {"tasks": [{"note": "paragraph"}]},
            build_pseudonymized_fields_for_schema(schema),
        )

    def test_json_nested_in_json_maps_to_nested_dict(self) -> None:
        schema = [
            Json(
                name="person_details",
                description="Details about the person",
                mode="NULLABLE",
                fields=[
                    Json(
                        name="assessor",
                        description="Assessor who last met with the person",
                        mode="NULLABLE",
                        fields=[
                            String(
                                name="assessor_id",
                                description="Assessor ID",
                                mode="NULLABLE",
                                pii_category=ColumnPiiCategory.EXTERNAL_ID,
                            ),
                        ],
                    ),
                ],
            ),
        ]
        self.assertEqual(
            {"person_details": {"assessor": {"assessor_id": "uuid4"}}},
            build_pseudonymized_fields_for_schema(schema),
        )

    def test_json_with_no_pii_fields_is_omitted(self) -> None:
        schema = [
            Json(
                name="current_sentences",
                description="Current sentences",
                mode="NULLABLE",
                fields=[
                    Integer(
                        name="sentence_length_days",
                        description="Sentence length in days",
                        mode="NULLABLE",
                        pii_category=ColumnPiiCategory.NOT_PII,
                    ),
                ],
            ),
        ]
        self.assertEqual({}, build_pseudonymized_fields_for_schema(schema))

    def test_json_with_no_fields_is_omitted(self) -> None:
        schema = [
            Record(
                name="person_details",
                description="Details about the person",
                mode="NULLABLE",
                fields=[
                    String(
                        name="birthday",
                        description="Birthday of the person",
                        mode="NULLABLE",
                        pii_category=ColumnPiiCategory.DATE_OF_BIRTH,
                    ),
                    Json(
                        name="assessor",
                        description="Assessor who last met with the person",
                        mode="NULLABLE",
                        fields=[],
                    ),
                ],
            ),
        ]
        self.assertEqual(
            {"person_details": {"birthday": "date_of_birth"}},
            build_pseudonymized_fields_for_schema(schema),
        )

    def test_plain_column_is_omitted(self) -> None:
        schema = [
            big_query_view_column.String(
                name="assessor", description="Assessor name", mode="NULLABLE"
            ),
            String(
                name="state_id",
                description="State ID",
                mode="NULLABLE",
                pii_category=ColumnPiiCategory.EXTERNAL_ID,
            ),
        ]
        self.assertEqual(
            {"state_id": "uuid4"},
            build_pseudonymized_fields_for_schema(schema),
        )

    def test_plain_record_is_omitted(self) -> None:
        schema = [
            big_query_view_column.Record(
                name="case_notes",
                description="Case notes",
                mode="REPEATED",
                fields=[
                    String(
                        name="note_body",
                        description="Note body",
                        mode="NULLABLE",
                        pii_category=ColumnPiiCategory.FREE_TEXT,
                    ),
                ],
            ),
        ]
        self.assertEqual({}, build_pseudonymized_fields_for_schema(schema))

    def test_repeated_scalar_column_with_pii_is_logged_and_omitted(self) -> None:
        schema = [
            String(
                name="prior_state_ids",
                description="Prior state IDs",
                mode="REPEATED",
                pii_category=ColumnPiiCategory.EXTERNAL_ID,
            ),
        ]
        with self.assertLogs(level="INFO") as logs:
            self.assertEqual({}, build_pseudonymized_fields_for_schema(schema))
        self.assertEqual(
            [
                "INFO:root:Unexpected field type: <class "
                "'recidiviz.calculator.query.state.views.workflows.workflows_view_column.String'> "
                "marked as PII for column path: prior_state_ids. Cannot mark a "
                "repeated field as PII since the entire object cannot be masked with "
                "fake data. Create a record instead and mark each PII sub field."
            ],
            logs.output,
        )
