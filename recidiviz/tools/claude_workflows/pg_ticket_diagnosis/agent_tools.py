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
"""The tools the PG ticket diagnosis agent can call: their schemas in TOOLS, and
the handlers build_tool_handlers returns for them."""
from typing import Any, Callable

from recidiviz.common.constants.states import StateCode
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.bigquery_tools import (
    get_table_schema,
    run_bq_query,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_context import (
    DiagnosisContext,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_identifier_resolution import (
    look_up_ids_by_name,
    look_up_person_ids,
    look_up_staff_ids,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.repo_tools import (
    read_repo_file,
    search_codebase,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.runtime_config import (
    RuntimeConfig,
)


def build_tool_handlers(
    config: RuntimeConfig,
    state_code: StateCode,
    ctx: DiagnosisContext,
) -> dict[str, Callable[[dict[str, Any]], str]]:
    """Build the tool-name → handler dict, closing over runtime config and context."""
    return {
        "run_bq_query": lambda args: run_bq_query(args["sql"], ctx),
        "get_table_schema": lambda args: get_table_schema(
            args["dataset"], args["table"], ctx
        ),
        "look_up_person_ids": lambda args: look_up_person_ids(
            args["external_ids"], state_code, config.bq_project, ctx
        ),
        "look_up_staff_ids": lambda args: look_up_staff_ids(
            args["staff_identifiers"], state_code, config.bq_project, ctx
        ),
        "look_up_ids_by_name": lambda args: look_up_ids_by_name(
            args["names"], state_code, config.bq_project, ctx
        ),
        "search_codebase": lambda args: search_codebase(
            args["query"], config.repo_path, args.get("path")
        ),
        "read_repo_file": lambda args: read_repo_file(args["path"], config.repo_path),
    }


TOOLS = [
    {
        "name": "run_bq_query",
        "description": "Run a SQL query against BigQuery and return results as a table.",
        "input_schema": {
            "type": "object",
            "properties": {
                "sql": {
                    "type": "string",
                    "description": "Standard SQL query to execute.",
                }
            },
            "required": ["sql"],
        },
    },
    {
        "name": "get_table_schema",
        "description": "Get column names and types for a BigQuery table. Use this before querying an unfamiliar table to avoid column name errors.",
        "input_schema": {
            "type": "object",
            "properties": {
                "dataset": {
                    "type": "string",
                    "description": "Full dataset path (e.g. 'recidiviz-staging.task_eligibility_spans_us_tx').",
                },
                "table": {
                    "type": "string",
                    "description": "Table name without dataset prefix (e.g. 'us_tx_early_release_to_supervision_request_materialized').",
                },
            },
            "required": ["dataset", "table"],
        },
    },
    {
        "name": "look_up_person_ids",
        "description": "Look up internal person_ids from external IDs (e.g. SID numbers, TDCJ numbers) in this ticket's state. Use this for client IDs in the PII that the script didn't already resolve.",
        "input_schema": {
            "type": "object",
            "properties": {
                "external_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "List of external IDs from the PII doc, exactly as written there (e.g. ['00EXAMPLE1', 'EXAMPLE-0002']). Leading zeros do not need to match how the ID is stored.",
                },
            },
            "required": ["external_ids"],
        },
    },
    {
        "name": "look_up_staff_ids",
        "description": "Look up internal staff_ids from staff emails or state-issued staff IDs in this ticket's state. Use this for staff the script didn't already resolve, when the ticket is about a staff member (an officer, supervisor, or other user) rather than a client.",
        "input_schema": {
            "type": "object",
            "properties": {
                "staff_identifiers": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Staff emails or staff external IDs from the PII doc, exactly as written there (e.g. ['officer@example.gov', 'EMP-0001']). Emails match ignoring case.",
                },
            },
            "required": ["staff_identifiers"],
        },
    },
    {
        "name": "look_up_ids_by_name",
        "description": "Look up clients and staff in this ticket's state by name, for a PII doc that names people without any ID or email. Returns, per name, how many people have it and their person_id or staff_id. Use this instead of matching names in run_bq_query, and never put a name into SQL.",
        "input_schema": {
            "type": "object",
            "properties": {
                "names": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "given_names": {
                                "type": "string",
                                "description": "First name as the PII doc writes it (e.g. 'Jane').",
                            },
                            "surname": {
                                "type": "string",
                                "description": "Last name as the PII doc writes it (e.g. 'Doe').",
                            },
                        },
                        "required": ["given_names", "surname"],
                    },
                    "description": "Names from the PII doc. Each matches on surname and first given name, ignoring case.",
                },
            },
            "required": ["names"],
        },
    },
    {
        "name": "search_codebase",
        "description": "Search the local pulse-data repo checkout using grep. Returns matching file paths with line numbers and context. Use this to find task/opportunity names, view definitions, and code references.",
        "input_schema": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Search keywords (e.g. 'face_to_face_contact', 'complete_discharge').",
                },
                "path": {
                    "type": "string",
                    "description": "Optional directory to scope the search (e.g. 'recidiviz/task_eligibility/eligibility_spans/us_ix').",
                },
            },
            "required": ["query"],
        },
    },
    {
        "name": "read_repo_file",
        "description": "Read a file from the local pulse-data repo checkout. Use this to read record view definitions, criteria views, or other source code to understand filtering logic.",
        "input_schema": {
            "type": "object",
            "properties": {
                "path": {
                    "type": "string",
                    "description": "File path relative to repo root (e.g. 'recidiviz/calculator/query/state/views/workflows/firestore/us_ix_complete_discharge_early_from_supervision_request_record.py').",
                }
            },
            "required": ["path"],
        },
    },
]
