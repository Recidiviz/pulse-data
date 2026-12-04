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
"""Resolves the emails, IDs, and names in a PG ticket's PII docs to the clients and
staff they identify in normalized_state."""
import logging
import re
from dataclasses import dataclass

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.case_triage.edovo.external_id_matching import (
    PERSON_EXTERNAL_ID_ADDRESS,
    strip_leading_zeros,
    zero_stripped,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.issue_tracking.linear.linear_issue import LinearIssue
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.bigquery_tools import (
    format_rows_as_table,
    query_rows,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_context import (
    DiagnosisContext,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_failure import (
    PersonIDLookupError,
    StaffIDLookupError,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_scrubbing import (
    EMAIL_REGEX,
)
from recidiviz.utils.string_formatting import fix_indent

logger = logging.getLogger(__name__)

# A token in a PII doc that may be a client or staff external ID: 5 to 20
# letters, digits, and hyphens, at least one of them a digit, and not part of an
# email or a longer token. A period may follow the token only when it ends a
# sentence, not when it joins another word. Shorter tokens are mostly years and
# counts, which could match an unrelated person's ID.
_ID_LIKE_TOKEN_REGEX = re.compile(
    r"(?<![\w@.-])(?=[A-Za-z0-9-]*\d)[A-Za-z0-9-]{5,20}(?![\w@-])(?!\.\w)"
)
_ISO_DATE_REGEX = re.compile(r"^\d{4}-\d{2}-\d{2}$")
# A piece of a hyphenated ID-like token that is looked up on its own too, since
# reporters attach IDs to words ("Smith-123456"): 5 to 20 letters and digits,
# at least one of them a digit.
_ID_LIKE_PIECE_REGEX = re.compile(r"^(?=[A-Za-z0-9]*\d)[A-Za-z0-9]{5,20}$")
# A Linear issue ID ("OBT-12345"). PII docs mention them, and the ticket's own
# can't always be resolved, so one is never split: "12345" can be some
# unrelated client's ID.
_LINEAR_ISSUE_ID_REGEX = re.compile(rf"^{LinearIssue.issue_regex()}$")

STATE_PERSON_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_person"
)
STATE_STAFF_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_staff"
)
STATE_STAFF_EXTERNAL_ID_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_staff_external_id"
)


def _query_person_external_id_rows(
    *,
    external_ids: list[str],
    state_code: str,
    bq_project: str,
    ctx: DiagnosisContext,
    ignore_leading_zeros: bool,
) -> list[bigquery.table.Row]:
    """Returns state_person_external_id rows for the given IDs within one state.

    With ignore_leading_zeros, both sides of the comparison are zero-stripped, so
    "123456" matches a stored "00123456". Without it the comparison is exact.
    """
    if ignore_leading_zeros:
        match_values = sorted({strip_leading_zeros(eid) for eid in external_ids})
        match_column = zero_stripped("external_id")
    else:
        match_values = sorted(set(external_ids))
        match_column = "external_id"

    sql = fix_indent(
        f"""
        SELECT person_id, external_id, id_type, state_code
        FROM `{bq_project}.{PERSON_EXTERNAL_ID_ADDRESS.to_str()}`
        WHERE state_code = @state_code
            AND {match_column} IN UNNEST(@match_values)
        ORDER BY person_id, id_type, external_id
        """,
        indent_level=0,
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("state_code", "STRING", state_code),
            bigquery.ArrayQueryParameter("match_values", "STRING", match_values),
        ]
    )
    return query_rows(sql, ctx, job_config=job_config)


def _find_person_rows(
    *,
    external_ids: list[str],
    state_code: StateCode,
    bq_project: str,
    ctx: DiagnosisContext,
) -> list[bigquery.table.Row]:
    """Returns state_person_external_id rows matching external_ids exactly, or,
    only when none match exactly, matching them with leading zeros ignored."""
    rows = _query_person_external_id_rows(
        external_ids=external_ids,
        state_code=state_code.value,
        bq_project=bq_project,
        ctx=ctx,
        ignore_leading_zeros=False,
    )
    if rows:
        return rows
    return _query_person_external_id_rows(
        external_ids=external_ids,
        state_code=state_code.value,
        bq_project=bq_project,
        ctx=ctx,
        ignore_leading_zeros=True,
    )


def look_up_person_ids(
    external_ids: list[str],
    state_code: StateCode,
    bq_project: str,
    ctx: DiagnosisContext,
) -> str:
    """Returns a table of person_ids for the given external IDs.

    Matches exactly first, and only when that finds nobody retries ignoring
    leading zeros. The retry exists because we store most states' IDs zero-padded
    while a reporter writes the number as it appears on their screen, so a US_TN
    doc number written "123456" has to reach the stored "00123456" and returns:

        person_id | external_id | id_type   | state_code
        487200000000000001 | 00123456 | US_TN_DOC | US_TN

    The exact pass has to come first, because zero-stripping is not safe to apply
    everywhere: US_MI issues both US_MI_DOC (padded to 7) and US_MI_DOC_ID
    (unpadded), whose values collide once zeros are stripped. Stripping up front
    turns 74.7% of otherwise unambiguous US_MI lookups into multi-candidate ones.

    Every row matching any of the given IDs comes back, so one ID can still
    produce several rows -- one per id_type it is registered under. The caller
    picks between them.

    Raises PersonIDLookupError when neither pass matches, which aborts the agent
    loop: a diagnosis that never reached the reported client is worse than none.

    Args:
        external_ids: IDs read out of the ticket's PII doc, in whatever form the
            reporter wrote them.
        state_code: State to search, as returned by determine_state_code.
        bq_project: GCP project holding normalized_state.
        ctx: Per-run context, used for the BigQuery client and to record every ID
            seen so the redaction sweep can find it later.
    """
    ctx.redactor.register_external_ids(external_ids)
    cleaned_external_ids = sorted({eid.strip() for eid in external_ids if eid.strip()})
    if not cleaned_external_ids:
        raise PersonIDLookupError(
            f"No usable external IDs to look up in state [{state_code.value}]: the PII "
            f"doc yielded [{len(external_ids)}] value(s), all of them blank."
        )

    try:
        rows = _find_person_rows(
            external_ids=cleaned_external_ids,
            state_code=state_code,
            bq_project=bq_project,
            ctx=ctx,
        )
    except Exception as e:
        logger.exception("BigQuery query failed")
        return f"BigQuery error: {e}"
    if not rows:
        # The IDs themselves stay out of the message: it is surfaced verbatim in
        # a public GitHub comment, and the count is what a reader can act on.
        raise PersonIDLookupError(
            f"No person IDs found in state [{state_code.value}] for the "
            f"[{len(cleaned_external_ids)}] external ID(s) read from the PII "
            f"doc, with or without leading zeros."
        )
    ctx.redactor.register_external_ids([str(r["external_id"]) for r in rows])
    ctx.person_ids_resolved = True
    return format_rows_as_table(rows)


def _query_staff_rows(
    *,
    staff_identifiers: list[str],
    state_code: str,
    bq_project: str,
    ctx: DiagnosisContext,
) -> list[bigquery.table.Row]:
    """Returns one state_staff row per staff member in state_code whose email
    (ignoring case) or staff external ID matches any of staff_identifiers.
    """
    sql = fix_indent(
        f"""
        SELECT staff_id, state_code
        FROM `{bq_project}.{STATE_STAFF_ADDRESS.to_str()}`
        WHERE state_code = @state_code
            AND (
                LOWER(email) IN UNNEST(@lowercased_identifiers)
                OR staff_id IN (
                    SELECT staff_id
                    FROM `{bq_project}.{STATE_STAFF_EXTERNAL_ID_ADDRESS.to_str()}`
                    WHERE state_code = @state_code
                        AND external_id IN UNNEST(@identifiers)
                )
            )
        ORDER BY staff_id
        """,
        indent_level=0,
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("state_code", "STRING", state_code),
            bigquery.ArrayQueryParameter(
                "lowercased_identifiers",
                "STRING",
                sorted({i.lower() for i in staff_identifiers}),
            ),
            bigquery.ArrayQueryParameter(
                "identifiers", "STRING", sorted(set(staff_identifiers))
            ),
        ]
    )
    return query_rows(sql, ctx, job_config=job_config)


def look_up_staff_ids(
    staff_identifiers: list[str],
    state_code: StateCode,
    bq_project: str,
    ctx: DiagnosisContext,
) -> str:
    """Returns a table of staff_ids for the given staff emails or external IDs.

    A ticket about a staff member rather than a client, such as an officer who
    shouldn't appear in the Last Login module, has no client ID to resolve.
    Resolving the staff member here satisfies the guard in main() the same way
    look_up_person_ids does for a client. For example, given
    ["Officer.Example@michigan.gov", "EMP0042"] in US_MI it returns:

        staff_id | state_code
        261400000000000123 | US_MI
        261400000000000456 | US_MI

    Raises StaffIDLookupError when nothing matches, which aborts the agent loop.

    Args:
        staff_identifiers: Staff emails or state-issued staff IDs read out of the
            ticket's PII doc, as the reporter wrote them.
        state_code: State to search, as returned by determine_state_code.
        bq_project: GCP project holding normalized_state.
        ctx: Per-run context, used for the BigQuery client and to record every
            identifier seen so the redaction sweep can find it later.
    """
    cleaned_identifiers = sorted({i.strip() for i in staff_identifiers if i.strip()})
    ctx.redactor.register_external_ids(cleaned_identifiers)
    if not cleaned_identifiers:
        raise StaffIDLookupError(
            f"No usable staff identifiers to look up in state [{state_code.value}]: "
            f"the PII doc yielded [{len(staff_identifiers)}] value(s), all of them "
            f"blank."
        )

    try:
        rows = _query_staff_rows(
            staff_identifiers=cleaned_identifiers,
            state_code=state_code.value,
            bq_project=bq_project,
            ctx=ctx,
        )
    except Exception as e:
        logger.exception("BigQuery query failed")
        return f"BigQuery error: {e}"
    if not rows:
        # Surfaced verbatim in a public GitHub comment, so it omits the identifiers.
        raise StaffIDLookupError(
            f"No staff found in state [{state_code.value}] for the "
            f"[{len(cleaned_identifiers)}] staff email(s) or ID(s) read from the "
            f"PII doc."
        )
    ctx.staff_ids_resolved = True
    return format_rows_as_table(rows)


def extract_id_like_values(*, pii_text: str, ticket_identifiers: set[str]) -> set[str]:
    """Returns every ID-like token in pii_text, plus each ID-like piece of a
    hyphenated one, skipping ISO dates and the ticket's own identifiers.

    For example, "TDCJ 01234567; Doe-123456; seen 2026-10-19" returns
    {"01234567", "Doe-123456", "123456"}. A Linear issue ID such as "OBT-12345"
    is never split, so it never yields "12345".
    """
    values: set[str] = set()
    for token in _ID_LIKE_TOKEN_REGEX.findall(pii_text):
        if _ISO_DATE_REGEX.match(token) or token in ticket_identifiers:
            continue
        values.add(token)
        if "-" in token and not _LINEAR_ISSUE_ID_REGEX.match(token):
            values.update(
                piece for piece in token.split("-") if _ID_LIKE_PIECE_REGEX.match(piece)
            )
    return values


@dataclass(frozen=True)
class ResolvedPiiIdentifiers:
    """The clients and staff matched by the emails and ID-like values in a
    ticket's PII docs."""

    # Number of distinct emails read from the PII docs.
    email_count: int
    # Number of distinct ID-like values read from the PII docs, hyphen pieces
    # included.
    id_like_value_count: int
    # One row per matched client external ID, from _find_person_rows.
    person_rows: list[bigquery.table.Row]
    # One row per matched staff member, from _query_staff_rows.
    staff_rows: list[bigquery.table.Row]

    @property
    def person_ids(self) -> set[int]:
        return {int(r["person_id"]) for r in self.person_rows}

    @property
    def staff_ids(self) -> set[int]:
        return {int(r["staff_id"]) for r in self.staff_rows}

    def to_prompt_section(self) -> str:
        """Returns the matches as a section for the agent's first message.

        For example, a doc reading "Supervisor: jdoe@example.gov, staff ID
        EMP00042" gives a section like:

            ## Identifiers resolved from the PII doc
            ...
            Staff:
            staff_id | state_code
            261400000000000123 | US_MI
        """
        no_match = "None of them matched."
        return "\n".join(
            [
                "## Identifiers resolved from the PII doc",
                "",
                f"Before you started, the script looked up the [{self.email_count}] "
                f"email(s) and [{self.id_like_value_count}] ID-like value(s) in the "
                "PII doc as clients and as staff.",
                "",
                "Clients:",
                (
                    format_rows_as_table(self.person_rows)
                    if self.person_rows
                    else no_match
                ),
                "",
                "Staff:",
                format_rows_as_table(self.staff_rows) if self.staff_rows else no_match,
            ]
        )


def pre_resolve_pii_identifiers(
    *,
    pii_text: str,
    ticket_identifiers: set[str],
    state_code: StateCode,
    bq_project: str,
    ctx: DiagnosisContext,
) -> ResolvedPiiIdentifiers:
    """Returns the clients and staff that the emails and ID-like values in the
    PII docs match, looked up before the agent starts.

    Doing this in code means every run starts from the same resolved people, and
    a match satisfies the guard in main() however the agent reads the doc.
    Values that match nobody are left for the agent, which can still call the
    lookup tools on anything this missed.

    Args:
        pii_text: The PII docs' text, as fetch_pii_for_issue returns it.
        ticket_identifiers: The ticket's own GitHub issue number and Linear ID,
            which head its entry in the legacy shared PII doc. They are skipped,
            so they are neither looked up nor scrubbed from the comment.
        state_code: State to search, as returned by determine_state_code.
        bq_project: GCP project holding normalized_state.
        ctx: Per-run context, used for the BigQuery client and to record every
            value looked up so the redaction sweep can find it later.
    """
    emails = sorted(set(EMAIL_REGEX.findall(pii_text)))
    id_tokens = sorted(
        extract_id_like_values(pii_text=pii_text, ticket_identifiers=ticket_identifiers)
    )
    ctx.redactor.register_emails(emails)
    ctx.redactor.register_external_ids(id_tokens)

    person_rows = (
        _find_person_rows(
            external_ids=id_tokens,
            state_code=state_code,
            bq_project=bq_project,
            ctx=ctx,
        )
        if id_tokens
        else []
    )
    staff_identifiers = emails + id_tokens
    staff_rows = (
        _query_staff_rows(
            staff_identifiers=staff_identifiers,
            state_code=state_code.value,
            bq_project=bq_project,
            ctx=ctx,
        )
        if staff_identifiers
        else []
    )
    if person_rows:
        ctx.redactor.register_external_ids([str(r["external_id"]) for r in person_rows])
        ctx.person_ids_resolved = True
    if staff_rows:
        ctx.staff_ids_resolved = True
    logger.info(
        "Pre-resolved %d client row(s) and %d staff row(s) from %d email(s) and "
        "%d ID-like value(s) in the PII doc",
        len(person_rows),
        len(staff_rows),
        len(emails),
        len(id_tokens),
    )

    return ResolvedPiiIdentifiers(
        email_count=len(emails),
        id_like_value_count=len(id_tokens),
        person_rows=person_rows,
        staff_rows=staff_rows,
    )


def _query_name_match_rows(
    *,
    names: list[tuple[str, str]],
    state_code: str,
    bq_project: str,
    ctx: DiagnosisContext,
) -> list[bigquery.table.Row]:
    """Returns, for each name in names that matches anyone in state_code, the
    number of clients and staff it matches and up to 5 of them.

    A name matches when the surname is equal and the first given name is equal,
    both ignoring case, so ("Jane", "Doe") matches a stored "Jane Marie Doe".
    """
    sql = fix_indent(
        f"""
        WITH wanted_names AS (
            SELECT
                name_index,
                LOWER(TRIM(given_name)) AS given_name,
                LOWER(TRIM(surname)) AS surname
            FROM UNNEST(@given_names) AS given_name WITH OFFSET name_index
            JOIN UNNEST(@surnames) AS surname WITH OFFSET surname_index
                ON name_index = surname_index
        ),
        people AS (
            SELECT 'client' AS kind, person_id AS id, full_name
            FROM `{bq_project}.{STATE_PERSON_ADDRESS.to_str()}`
            WHERE state_code = @state_code
            UNION ALL
            SELECT 'staff' AS kind, staff_id AS id, full_name
            FROM `{bq_project}.{STATE_STAFF_ADDRESS.to_str()}`
            WHERE state_code = @state_code
        )
        SELECT
            w.name_index,
            COUNT(*) AS n_matches,
            ARRAY_TO_STRING(
                ARRAY_AGG(
                    CONCAT(p.kind, ':', CAST(p.id AS STRING)) ORDER BY p.kind, p.id
                    LIMIT 5
                ),
                ', '
            ) AS candidates
        FROM wanted_names w
        JOIN people p
            ON LOWER(JSON_VALUE(p.full_name, '$.surname')) = w.surname
            -- SAFE_OFFSET absorbs only a stored name with no given names, which
            -- then matches nothing.
            AND SPLIT(LOWER(JSON_VALUE(p.full_name, '$.given_names')), ' ')[
                SAFE_OFFSET(0)
            ] = SPLIT(w.given_name, ' ')[OFFSET(0)]
        GROUP BY w.name_index
        """,
        indent_level=0,
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("state_code", "STRING", state_code),
            bigquery.ArrayQueryParameter(
                "given_names", "STRING", [given for given, _ in names]
            ),
            bigquery.ArrayQueryParameter(
                "surnames", "STRING", [surname for _, surname in names]
            ),
        ]
    )
    return query_rows(sql, ctx, job_config=job_config)


def look_up_ids_by_name(
    names: list[dict[str, str]],
    state_code: StateCode,
    bq_project: str,
    ctx: DiagnosisContext,
) -> str:
    """Returns, for each name, how many clients and staff in state_code have it,
    and their person_id or staff_id.

    For a PII doc that names people without any ID or email. A name that matches
    exactly one person satisfies the guard in main() like an ID lookup does; a
    name shared by several people does not, since picking one would be a guess.
    For example, given [{"given_names": "Jane", "surname": "Doe"},
    {"given_names": "Sam", "surname": "Lee"}] it returns:

        name_index | n_matches | candidates
        0 | 1 | staff:261400000000000123
        1 | 3 | client:487200000000000001, client:487200000000000002, staff:261400000000000456

    Args:
        names: Names read out of the ticket's PII doc, each a dict with
            "given_names" and "surname".
        state_code: State to search, as returned by determine_state_code.
        bq_project: GCP project holding normalized_state.
        ctx: Per-run context, used for the BigQuery client and to record every
            name seen so the redaction sweep can find it later.
    """
    name_pairs = [
        (name["given_names"].strip(), name["surname"].strip())
        for name in names
        if name["given_names"].strip() and name["surname"].strip()
    ]
    for given, surname in name_pairs:
        ctx.redactor.register_names([given, surname])
    if not name_pairs:
        return "No names to look up: every name needs both given_names and surname."

    try:
        rows = _query_name_match_rows(
            names=name_pairs,
            state_code=state_code.value,
            bq_project=bq_project,
            ctx=ctx,
        )
    except Exception as e:
        logger.exception("BigQuery query failed")
        return f"BigQuery error: {e}"

    rows_by_index = {r["name_index"]: r for r in rows}
    lines = ["name_index | n_matches | candidates"]
    for index in range(len(name_pairs)):
        if index not in rows_by_index:
            lines.append(f"{index} | 0 |")
            continue
        row = rows_by_index[index]
        lines.append(f"{index} | {row['n_matches']} | {row['candidates']}")
        if row["n_matches"] != 1:
            continue
        if row["candidates"].startswith("staff:"):
            ctx.staff_ids_resolved = True
        else:
            ctx.person_ids_resolved = True
    return "\n".join(lines)
