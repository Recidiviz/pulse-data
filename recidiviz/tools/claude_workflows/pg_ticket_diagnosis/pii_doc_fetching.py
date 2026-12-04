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
"""Reads a PG ticket from GitHub and the PII its reporter wrote in the ticket's own
private PII doc and in the legacy shared go/github-pii doc."""
import logging
import time
from dataclasses import dataclass
from datetime import date

import google.auth
import google.auth.transport.requests
import requests
from google.auth import impersonated_credentials

from recidiviz.github.github_client import github_helperbot_client
from recidiviz.github.github_issue import GithubIssue
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_context import (
    DiagnosisContext,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_failure import (
    PIIFetchError,
    PIINotFoundError,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_doc_parser_utils import (
    extract_pii_doc_id,
    find_issue_section,
    parse_doc,
    section_has_content,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.runtime_config import (
    AGENT_TIMEZONE,
)

logger = logging.getLogger(__name__)

# The legacy shared doc, used for tickets filed before every ticket got its own
# private PII doc. New tickets link theirs from a banner in the issue body.
# TODO(OBT-44025): drop this and the whole shared-doc fallback once every ticket
# we might still diagnose has its own PII doc.
GITHUB_PII_DOC_ID = "1hYq--Xw6D5Lu96pSFVGeNu9AuxMNtB5F4ltI2VE9FZs"

# The per-ticket doc is created a few seconds after the issue itself and the
# banner linking it is added afterwards, so the `issues.opened` webhook payload
# never carries the link. Re-read the live body a few times before concluding a
# ticket has no per-ticket doc.
PII_DOC_LOOKUP_ATTEMPTS = 3
PII_DOC_LOOKUP_DELAY_SECONDS = 10

# Headers labelling each source in the text handed to the agent, so it can tell
# where a given ID came from and report on a partial fetch sensibly.
TICKET_PII_DOC_LABEL = "=== From this ticket's own private PII doc ==="
# TODO(OBT-44025): remove with the shared doc.
SHARED_PII_DOC_LABEL = "=== From the shared go/github-pii doc (legacy) ==="


def _fetch_doc(*, doc_id: str, sa_email: str) -> dict:
    """Returns the Docs API JSON for `doc_id`. Raises PIIFetchError on failure."""
    try:
        scopes = ["https://www.googleapis.com/auth/documents.readonly"]
        credentials, _ = google.auth.default()
        # Compute engine credentials (Cloud Build) need impersonation to get scoped tokens.
        credentials = impersonated_credentials.Credentials(
            source_credentials=credentials,
            target_principal=sa_email,
            target_scopes=scopes,
        )
        credentials.refresh(google.auth.transport.requests.Request())
        url = f"https://docs.googleapis.com/v1/documents/{doc_id}"
        resp = requests.get(
            url,
            headers={"Authorization": f"Bearer {credentials.token}"},
            timeout=30,
        )
        doc = resp.json()
        if "error" in doc:
            raise PIIFetchError(
                f"Google Docs API error for doc [{doc_id}]: "
                f"{doc['error'].get('message', 'unknown')}"
            )
        return doc
    except PIIFetchError:  # pylint: disable=try-except-raise
        # Re-raise so it isn't swallowed and re-wrapped by the broader except.
        raise
    except Exception as e:
        logger.exception("Failed to fetch PII doc [%s]", doc_id)
        raise PIIFetchError(f"Error fetching PII doc [{doc_id}]: {e}") from e


@dataclass(frozen=True)
class FetchedIssueContent:
    """What the agent needs from a ticket, read live from GitHub."""

    title: str
    body: str
    # None for a ticket filed before every ticket got its own PII doc; its PII
    # lives in the shared go/github-pii doc instead.
    pii_doc_id: str | None
    # Date the ticket was filed, in US/Eastern. The reporter saw the problem on
    # or before this date.
    filed_date: date


def fetch_issue_content(issue: GithubIssue) -> FetchedIssueContent:
    """Returns the issue's title, body, filing date, and the ID of its private
    PII doc.

    The body is read from GitHub rather than carried through the Cloud Build
    webhook. A substitution value caps at 4000 characters and base64 inflates by
    a third, so a body over roughly 3000 characters failed the build before any
    step ran. Reading it here also means an edited ticket is diagnosed from its
    current text.

    Retries a few times, because the per-ticket PII doc is created -- and the
    banner linking it prepended -- a few seconds after the issue itself, so the
    agent can start before the automation finishes.

    Raises whatever the GitHub client raises. There is no local copy to fall back
    to, and a run that cannot reach GitHub cannot post its diagnosis either.
    """
    # PyGithub returns None for a title or body GitHub holds as empty.
    title = ""
    body = ""
    filed_date = date.min
    for attempt in range(1, PII_DOC_LOOKUP_ATTEMPTS + 1):
        live_issue = (
            github_helperbot_client().get_repo(issue.repo).get_issue(issue.number)
        )
        title = live_issue.title or ""
        body = live_issue.body or ""
        filed_date = live_issue.created_at.astimezone(AGENT_TIMEZONE).date()
        if doc_id := extract_pii_doc_id(body):
            logger.info("Resolved per-ticket PII doc %s for %s", doc_id, issue)
            return FetchedIssueContent(
                title=title, body=body, pii_doc_id=doc_id, filed_date=filed_date
            )
        if attempt < PII_DOC_LOOKUP_ATTEMPTS:
            logger.info(
                "No PII doc link in %s yet (attempt %d/%d); waiting %ds",
                issue,
                attempt,
                PII_DOC_LOOKUP_ATTEMPTS,
                PII_DOC_LOOKUP_DELAY_SECONDS,
            )
            time.sleep(PII_DOC_LOOKUP_DELAY_SECONDS)

    logger.info("No per-ticket PII doc for %s; falling back to go/github-pii", issue)
    return FetchedIssueContent(
        title=title, body=body, pii_doc_id=None, filed_date=filed_date
    )


def fetch_pii_for_issue(
    *,
    issue_number: str,
    linear_id: str | None,
    pii_doc_id: str | None,
    sa_email: str,
    ctx: DiagnosisContext,
) -> str:
    """Fetch every scrap of PII we hold for the given issue.

    Reads BOTH the ticket's own private PII doc (when one is linked from its
    body) and the legacy shared go/github-pii section, and returns whatever it
    found, labelled. Reading both matters during the transition: reporters still
    write into the shared doc out of habit, so a ticket can have an untouched
    per-ticket doc and a perfectly good entry in the shared one. Picking one
    source would silently drop the other.

    Raises only when neither source produced anything.

    TODO(OBT-44025): once the shared doc goes, this collapses into
    _fetch_ticket_pii_doc and pii_doc_id stops being optional. That cleanup is
    blocked on reporters no longer filing PII in the shared doc — deleting this
    while they still do would drop PII on the floor.
    """
    parts: list[str] = []
    fetch_errors: list[str] = []

    # Both reads are best-effort: one source failing must not hide the other.
    if pii_doc_id:
        try:
            if text := _fetch_ticket_pii_doc(doc_id=pii_doc_id, sa_email=sa_email):
                ctx.redactor.register_pii_doc_text(text)
                parts.append(f"{TICKET_PII_DOC_LABEL}\n{text}")
        except PIIFetchError as e:
            logger.warning("Could not read the per-ticket PII doc: %s", e)
            fetch_errors.append(str(e))

    try:
        if section := _fetch_shared_pii_doc_section(
            issue_number=issue_number, linear_id=linear_id, sa_email=sa_email
        ):
            ctx.redactor.register_pii_doc_text(section)
            parts.append(f"{SHARED_PII_DOC_LABEL}\n{section}")
    except PIIFetchError as e:
        logger.warning("Could not read the shared PII doc: %s", e)
        fetch_errors.append(str(e))

    if not parts:
        if fetch_errors:
            raise PIIFetchError("; ".join(fetch_errors))
        linear_detail = f" (Linear {linear_id})" if linear_id else ""
        raise PIINotFoundError(
            f"No PII found for issue {issue_number}{linear_detail} in either the "
            f"ticket's own PII doc or the shared go/github-pii doc."
        )

    logger.info("Fetched PII from %d source(s) for issue %s", len(parts), issue_number)
    ctx.pii_fetched = True
    return "\n\n".join(parts)


def _fetch_ticket_pii_doc(*, doc_id: str, sa_email: str) -> str:
    """Returns the full text of a ticket's own private PII doc.

    Returns the doc verbatim rather than trying to locate the client IDs within
    it: the agent is better at reading a free-form doc than any parser we'd write,
    and matching on the doc's template would break silently whenever that
    template — which lives outside this repo — was reworded. Whether the run
    actually got usable PII is enforced in main(), which refuses to post a
    diagnosis unless a person_id was resolved.
    """
    doc = _fetch_doc(doc_id=doc_id, sa_email=sa_email)
    return "\n".join(parse_doc(doc))


def _fetch_shared_pii_doc_section(
    *, issue_number: str, linear_id: str | None, sa_email: str
) -> str:
    """Returns this issue's section of the legacy shared go/github-pii doc.

    Returns "" when the doc has no section for this issue, or when the section it
    has is just a header with nothing under it — both are misses the caller
    treats as "this source had nothing", not as failures.

    TODO(OBT-44025): remove — the per-ticket doc replaces this.
    """
    doc = _fetch_doc(doc_id=GITHUB_PII_DOC_ID, sa_email=sa_email)
    identifiers = [issue_number] + ([linear_id] if linear_id else [])
    section = find_issue_section(parse_doc(doc), identifiers)
    if not section or not section_has_content(section):
        return ""
    return "\n".join(section)
