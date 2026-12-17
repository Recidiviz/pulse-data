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
"""Builds the pseudonymized fields spec that WorkflowsETLDelegate uses to correctly
mask all PII fields."""
import logging
from typing import Any, Sequence

from recidiviz.big_query.big_query_view_column import BigQueryViewColumn
from recidiviz.calculator.query.state.views.workflows.column_pii_category import (
    ColumnPiiCategory,
)
from recidiviz.calculator.query.state.views.workflows.workflows_view_column import (
    Json,
    Record,
    WorkflowsViewColumn,
)

MAP_PII_CATEGORY_TO_FAKER_PROVIDER: dict[ColumnPiiCategory, str | None] = {
    ColumnPiiCategory.NOT_PII: None,
    ColumnPiiCategory.EXTERNAL_ID: "uuid4",
    ColumnPiiCategory.DATE_OF_BIRTH: "date_of_birth",
    ColumnPiiCategory.FREE_TEXT: "paragraph",
}


def faker_provider_for_pii_category(pii_category: ColumnPiiCategory) -> str | None:
    """Returns the name of the Faker provider that generates a replacement value for
    a column of the given category, or None if the column keeps its real value."""
    if pii_category in MAP_PII_CATEGORY_TO_FAKER_PROVIDER:
        return MAP_PII_CATEGORY_TO_FAKER_PROVIDER[pii_category]
    return None


def build_pseudonymized_fields_for_schema(
    schema: Sequence[BigQueryViewColumn],
) -> dict[str, Any]:
    """Returns a pseudonymized fields spec covering every column in schema that holds
    PII. Columns classified as NOT_PII are left out.

    For example, a schema with these columns (types abridged):

        assessor_id         STRING                             EXTERNAL_ID
        assessment_score    INTEGER                            NOT_PII
        case_notes          REPEATED RECORD
            note_title      STRING                             NOT_PII
            note_body       STRING                             FREE_TEXT
        person_details      JSON
            birthdate       DATE                               DATE_OF_BIRTH
        sentences           JSON
            sentence_id     REPEATED STRING                    EXTERNAL_ID

    would return:

        {
            "assessor_id": "uuid4",
            "case_notes": [{"note_body": "paragraph"}],
            "person_details": {"birthdate": "date_of_birth"},
            "sentences": [{"sentence_id": "uuid4"}],
        }
    """
    return _build_pseudonymized_fields(
        columns=schema,
        parent_column_path="",
    )


def _build_pseudonymized_fields(
    columns: Sequence[BigQueryViewColumn],
    parent_column_path: str,
) -> dict[str, Any]:
    """Returns the pseudonymized fields spec for columns"""
    pseudonymized_fields: dict[str, Any] = {}
    for column in columns:
        column_path = f"{parent_column_path}{column.name}"

        if isinstance(column, (Json, Record)):
            subfield_spec = _build_pseudonymized_fields(
                columns=column.fields,
                parent_column_path=f"{column_path}.",
            )
            if not subfield_spec:
                continue
            pseudonymized_fields[column.name] = (
                [subfield_spec] if column.mode == "REPEATED" else subfield_spec
            )
            continue

        if not isinstance(column, WorkflowsViewColumn):
            # TODO(COS-155): Add a log statement once all states have migrated to
            # WorkflowsViewColumn since this is unexpected. For now we can just skip
            # otherwise there would be a bunch of unnessary log statements.
            continue

        faker_provider = faker_provider_for_pii_category(column.pii_category)
        if faker_provider is None:
            continue

        if isinstance(column, Json) or column.mode == "REPEATED":
            logging.info(
                "Unexpected field type: %s marked as PII for column path: %s. Cannot "
                "mark a repeated field as PII since the entire object cannot be masked "
                "with fake data. Create a record instead and mark each PII sub field.",
                type(column),
                column_path,
            )
            continue

        pseudonymized_fields[column.name] = faker_provider

    return pseudonymized_fields
