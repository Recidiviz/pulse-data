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
"""Per-run mutable state for a PG ticket diagnosis: the BigQuery client, the PII
to scrub, and how far the run got in resolving the ticket's PII."""
from google.cloud import bigquery

from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_scrubbing import (
    KnownPiiRedactor,
)


class DiagnosisContext:
    """Per-run mutable state for a PG ticket diagnosis: the BigQuery client, the
    PII to scrub, and how far the run got in resolving the ticket's PII.

    Created once in main() and threaded through tool handlers so that
    separate runs (e.g. in tests) don't share state.
    """

    def __init__(self) -> None:
        self._bq_client: bigquery.Client | None = None
        self.redactor = KnownPiiRedactor()
        # Whether fetch_pii_for_issue ever returned usable PII text.
        self.pii_fetched: bool = False
        # Whether look_up_person_ids ever resolved a person, or look_up_staff_ids
        # a staff member. main() refuses to post a diagnosis without one of
        # these; see the guard in main().
        self.person_ids_resolved: bool = False
        self.staff_ids_resolved: bool = False

    def get_bq_client(self) -> bigquery.Client:
        if self._bq_client is None:
            self._bq_client = bigquery.Client()
        return self._bq_client
