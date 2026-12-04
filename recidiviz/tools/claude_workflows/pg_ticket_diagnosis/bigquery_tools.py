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
"""Runs BigQuery queries for the PG ticket diagnosis bot and its agent tools, and
formats their rows for the agent."""
import logging
from itertools import islice

from google.cloud import bigquery

from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_context import (
    DiagnosisContext,
)

logger = logging.getLogger(__name__)


def query_rows(
    sql: str,
    ctx: DiagnosisContext,
    limit: int = 51,
    job_config: bigquery.QueryJobConfig | None = None,
) -> list[bigquery.table.Row]:
    """Run a BQ query and return up to `limit` rows. Raises on any BQ error.

    Args:
        sql: The query to run.
        ctx: Per-run context supplying the BigQuery client.
        limit: Maximum number of rows to pull off the result iterator.
        job_config: Job config carrying query parameters, for callers that bind
            values rather than interpolating them into the SQL.
    """
    job = ctx.get_bq_client().query(sql, job_config=job_config)
    return list(islice(job.result(), limit))


def format_rows_as_table(rows: list[bigquery.table.Row]) -> str:
    """Format BQ rows as a pipe-delimited table, truncating at 50 rows."""
    if not rows:
        return "Query returned no rows."
    headers = list(rows[0].keys())
    lines = [" | ".join(headers)]
    lines += [" | ".join(str(r[h]) for h in headers) for r in rows[:50]]
    if len(rows) > 50:
        lines.append(
            "\n... truncated: showing first 50 rows. Add a LIMIT or WHERE clause to narrow results."
        )
    return "\n".join(lines)


def get_table_schema(dataset: str, table: str, ctx: DiagnosisContext) -> str:
    """Returns the column names and types of dataset.table, or an error message."""
    try:
        sql = f"""SELECT column_name, data_type
FROM `{dataset}.INFORMATION_SCHEMA.COLUMNS`
WHERE table_name = '{table}'
ORDER BY ordinal_position"""
        rows = query_rows(sql, ctx, limit=10_000)
        if not rows:
            return f"Table '{table}' not found in dataset '{dataset}'."
        return "\n".join(f"{r['column_name']} ({r['data_type']})" for r in rows)
    except Exception as e:
        logger.exception("Schema lookup failed")
        return f"Schema error: {e}"


def run_bq_query(sql: str, ctx: DiagnosisContext) -> str:
    """Returns the rows sql produces as a table, or an error message."""
    try:
        return format_rows_as_table(query_rows(sql, ctx))
    except Exception as e:
        logger.exception("BigQuery query failed")
        return f"BigQuery error: {e}"
