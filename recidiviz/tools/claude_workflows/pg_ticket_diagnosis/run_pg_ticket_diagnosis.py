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
"""Standalone script for diagnosing PG bug tickets using a Claude agentic loop.

Intended to run as a Cloud Build step. Reads issue metadata from environment
variables, runs the agent, and posts the diagnosis to GitHub. Claude runs on
Vertex AI in the GCP project the build runs in, using the build service
account's credentials.

Features:
- Reads the ticket's PII from the private Google Doc linked in its body, falling
  back to the shared go/github-pii doc for tickets filed before per-ticket docs
  existed (TODO(OBT-44025): drop that fallback). Refuses to post a diagnosis if
  it never resolved that PII to a client or staff member.
- Conditionally loads diagnosis prompts based on product area labels
  (workflows, tasks, insights, classification). Falls back to all of them if
  none specified.
- Deduplication: skips issues that already have a successful diagnosis comment
  (override with FORCE_RERUN=1). A retrigger after a failed run diagnoses again
  and replaces the failure notice with the new result.
- Token usage logging per iteration and in the GitHub comment footer.

To test end-to-end, fire the Cloud Build webhook trigger directly:

    SECRET=$(gcloud secrets versions access latest \\
      --secret=github_pg_diagnosis_webhook --project=recidiviz-staging)
    PROJECT_NUMBER=$(gcloud projects describe recidiviz-staging \\
      --format='value(projectNumber)')
    NUMBER=<issue number>
    jq -n \\
      --arg issue_number "$NUMBER" \\
      --arg issue_repo "Recidiviz/pulse-data" \\
      --arg repo_branch "main" \\
      --arg product_areas "workflows" \\
      --arg state_code "US_ID" \\
      --arg force_rerun "1" \\
      '{ISSUE_NUMBER: $issue_number, ISSUE_REPO: $issue_repo, REPO_BRANCH: $repo_branch, PRODUCT_AREAS: $product_areas, STATE_CODE: $state_code, FORCE_RERUN: $force_rerun}' \\
      | curl -X POST -H "Content-Type: application/json" --data @- \\
        "https://cloudbuild.googleapis.com/v1/projects/${PROJECT_NUMBER}/locations/us-west1/triggers/pg-diagnosis:webhook?key=<API_KEY>&secret=${SECRET}"

The API key portion of the URL is shown on the trigger's detail page in the
Cloud Build console. _PRODUCT_AREAS is a comma-separated list of product
areas (workflows, tasks, insights, classification); leave empty for all. _STATE_CODE is the
state the ticket is about, normally derived from its `Region:` label by the
GitHub Action; leave empty to have a model read it off the ticket. Requires GCP
setup via Terraform-applied pg-diagnosis.tf, plus secret values from
setup_gcp.sh.

Alternatively, fire the `workflow_dispatch` event on
.github/workflows/pg-diagnosis.yml from the GitHub Actions UI — that wraps
the same webhook call.
"""
import json
import logging
import os
import re
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime
from itertools import islice
from typing import Any, Callable
from zoneinfo import ZoneInfo

import anthropic
import google.auth
import google.auth.transport.requests
import requests
from google.auth import impersonated_credentials
from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.case_triage.edovo.external_id_matching import (
    PERSON_EXTERNAL_ID_ADDRESS,
    strip_leading_zeros,
    zero_stripped,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.github.github_client import (
    GITHUB_ISSUE_OR_COMMENT_BODY_MAX_LENGTH,
    RECIDIVIZ_DATA_REPO,
    github_helperbot_client,
    helperbot_issue_comment_bodies_with_prefix,
    upsert_helperbot_comment,
)
from recidiviz.github.github_issue import GithubIssue
from recidiviz.issue_tracking.linear.linear_client import linear_client_from_secret
from recidiviz.issue_tracking.linear.linear_issue import LinearIssue
from recidiviz.tools.claude_workflows.claude_agent import (
    AgentConfig,
    AgentFailure,
    AgentResult,
    ClaudeClient,
    run_agent_loop,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_doc_parser_utils import (
    IMAGE_PLACEHOLDER,
    extract_pii_doc_id,
    find_issue_section,
    parse_doc,
    section_has_content,
)
from recidiviz.utils.string_formatting import fix_indent, truncate_string_if_necessary

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

MAX_AGENT_ITERATIONS = 40
# Vertex AI model IDs. Dated snapshots take an "@" before the date.
MODEL = "claude-opus-5-5"
SCRUB_MODEL = "claude-haiku-5-5"
STATE_CODE_MODEL = "claude-haiku-5-5"
# The "us" multi-region keeps inference in US regions; "global" can route
# requests outside the US.
VERTEX_REGION = "us"
AGENT_TIMEZONE = ZoneInfo("US/Eastern")

# Marker used to replace redacted PII in posted comments. Both the deterministic
# external-ID scrub and the Haiku scrub system prompt reference this so the
# output is consistent.
PII_REDACTION_MARKER = "[REDACTED PII]"

# Asks reviewers to grade the TLDR in a fixed format that the accuracy
# tracking parses.
TLDR_REVIEW_FOOTER = (
    "\n\n**Was the TLDR right?** Reply on this ticket with one of:\n"
    "- `TLDR-REVIEW: correct`\n"
    "- `TLDR-REVIEW: partly correct | Real cause: <one line>`\n"
    "- `TLDR-REVIEW: wrong | Real cause: <one line>`"
)

# A capitalized word in a PII doc, taken as a possible name. Apostrophes and
# hyphens split words, so "O'Brien-Lee" yields "Brien" and "Lee".
_CAPITALIZED_WORD_REGEX = re.compile(r"\b[A-Z][A-Za-z]+\b")
_EMAIL_REGEX = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
_EMAIL_LOCAL_PART_PIECE_REGEX = re.compile(r"[A-Za-z]{2,}")
_WORD_REGEX = re.compile(r"[A-Za-z]+")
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
# Names at least this long are also scrubbed with one letter attached on either
# side, the shape of an email-style handle such as "jdoe" or "doej". Shorter
# names would catch too many ordinary words that way ("lee" in "flee").
_MIN_NAME_LENGTH_FOR_HANDLE_MATCH = 4

STATE_PERSON_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_person"
)
STATE_STAFF_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_staff"
)
STATE_STAFF_EXTERNAL_ID_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_staff_external_id"
)
LOCATION_METADATA_ADDRESS = BigQueryAddress(
    dataset_id="reference_views", table_id="location_metadata_materialized"
)

# States whose data we are never permitted to query.
FORBIDDEN_STATE_CODES = (StateCode.US_ME, StateCode.US_CA)

# TODO(#10703): Remove this alias once US_IX is merged back into US_ID.
# Tickets are labeled `Region: US_ID`, but all Idaho code and data live under
# US_IX. The inverse mapping (data -> display) lives in
# recidiviz/common/person_state_specific_data.py.
_TICKET_TO_DATA_STATE_CODE: dict[StateCode, StateCode] = {
    StateCode.US_ID: StateCode.US_IX
}


@dataclass(frozen=True)
class RuntimeConfig:
    """Bundles every environment variable read by this script.

    Loaded once at the top of main(); all downstream functions take the
    relevant fields as parameters rather than reading os.environ directly.
    """

    gcp_project: str
    bq_project: str
    repo_path: str
    build_id: str
    sa_email: str
    prompts_dir: str
    # State from the ticket's Region label. None for manual runs and for tickets
    # labeled with more than one state; determine_state_code then asks a model
    # to read the state off the ticket.
    labeled_state_code: StateCode | None


def default_prompts_dir(repo_path: str) -> str:
    """Returns the directory holding the skill markdown the system prompt is
    built from, in the checkout at repo_path."""
    return os.path.join(repo_path, ".claude/skills/investigate-pg-ticket")


def _load_runtime_config() -> RuntimeConfig:
    """Read every env var the script depends on, in one place."""
    gcp_project = get_env("GCP_PROJECT_ID")
    bq_project = os.environ.get("BQ_PROJECT", "recidiviz-staging")
    repo_path = os.environ.get("REPO_PATH", ".")
    build_id = get_env("BUILD_ID")
    sa_email = os.environ.get(
        "SA_EMAIL",
        f"diagnosis-for-pg-ticket@{gcp_project}.iam.gserviceaccount.com",
    )
    prompts_dir = os.environ.get("PROMPTS_DIR", default_prompts_dir(repo_path))
    raw_state_code = os.environ.get("STATE_CODE", "").strip()
    labeled_state_code = StateCode.get(raw_state_code) if raw_state_code else None
    if raw_state_code and labeled_state_code is None:
        # A mistyped label shouldn't kill a run that used to work; degrade to
        # reading the state off the ticket.
        logger.warning("Ignoring unparseable STATE_CODE=[%s]", raw_state_code)
    return RuntimeConfig(
        gcp_project=gcp_project,
        bq_project=bq_project,
        repo_path=repo_path,
        build_id=build_id,
        sa_email=sa_email,
        prompts_dir=prompts_dir,
        labeled_state_code=labeled_state_code,
    )


# ── helpers ──────────────────────────────────────────────────────────────────


class DiagnosisContext:
    """Per-run mutable state: BQ client, the PII to scrub, and PII progress.

    Created once in main() and threaded through tool handlers so that
    separate runs (e.g. in tests) don't share state.
    """

    def __init__(self) -> None:
        self._bq_client: bigquery.Client | None = None
        self.known_external_ids: set[str] = set()
        # Possible names read from the PII docs, scrubbed ignoring case unless
        # they also appear in public_words.
        self.pii_doc_names: set[str] = set()
        # Lowercased words from text that is already public or ours (the ticket
        # title and body, the agent's prompt), which are never scrubbed as names.
        self.public_words: set[str] = set()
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

    def register_external_ids(self, ids: list[str]) -> None:
        self.known_external_ids.update(s for s in ids if s and s.strip())

    def register_emails(self, emails: list[str]) -> None:
        """Registers each email and its whole local part for exact-string
        redaction, and the alphabetic pieces of the local part as names, since
        the agent may search on any of them. For example, jtesterson2@example.gov
        registers the email and jtesterson2 as external IDs and jtesterson as a
        name.
        """
        for email in emails:
            local_part = email.split("@", 1)[0]
            self.register_external_ids([email, local_part])
            self.pii_doc_names.update(_EMAIL_LOCAL_PART_PIECE_REGEX.findall(local_part))

    def register_pii_doc_text(self, text: str) -> None:
        """Registers the names and emails in a PII doc's text for redaction.

        Every capitalized word counts as a possible name, as do the alphabetic
        pieces of each email's local part, since the agent may search on them
        (LIKE '%jdoe%'). For example, "Officer: Jane Testerson
        (jtesterson@example.gov)" registers Officer, Jane, Testerson, and
        jtesterson as names, and the email and jtesterson as external IDs.
        Office and other location names the reporter wrote are registered too,
        and are kept only once register_public_text has seen the state's
        location names.
        """
        text = text.replace(IMAGE_PLACEHOLDER, " ")
        self.register_emails(_EMAIL_REGEX.findall(text))
        self.pii_doc_names.update(_CAPITALIZED_WORD_REGEX.findall(text))

    def register_public_text(self, text: str) -> None:
        """Registers every word in text as public, so it is never scrubbed as a name."""
        self.public_words.update(w.lower() for w in _WORD_REGEX.findall(text))

    def scrub_known_pii(self, text: str) -> str:
        """Hard-replaces every external ID and email seen during this run, and
        every name read from a PII doc, ignoring case, with the redaction marker."""
        for eid in sorted(self.known_external_ids, key=len, reverse=True):
            # Ignoring case, since a table can store an email in different case
            # than the PII doc wrote it.
            text = re.sub(
                rf"\b{re.escape(eid)}\b", PII_REDACTION_MARKER, text, flags=re.I
            )
        names = {n for n in self.pii_doc_names if n.lower() not in self.public_words}
        for name in sorted(names, key=len, reverse=True):
            # Underscores don't end a name, so a SQL alias like found_jane is
            # caught too.
            handle_letter = (
                "[A-Za-z]?" if len(name) >= _MIN_NAME_LENGTH_FOR_HANDLE_MATCH else ""
            )
            text = re.sub(
                rf"(?<![A-Za-z0-9]){handle_letter}{re.escape(name)}{handle_letter}"
                rf"(?![A-Za-z0-9])",
                PII_REDACTION_MARKER,
                text,
                flags=re.I,
            )
        return text


def get_env(name: str) -> str:
    """Read a required environment variable."""
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


DIAGNOSIS_MARKER = "<!-- pg-diagnosis-agent -->"
FOLLOW_UP_MARKER = "<!-- pg-diagnosis-followup -->"

# Every failure notice opens with this text, right after DIAGNOSIS_MARKER.
FAILED_DIAGNOSIS_PREFIX = "⚠️ Automated diagnosis"


def issue_has_successful_diagnosis(issue: GithubIssue) -> bool:
    """Returns True iff the issue has a diagnosis comment that is not a failure
    notice, so a retrigger after a failed run diagnoses the ticket again.
    """
    return any(
        not body.removeprefix(DIAGNOSIS_MARKER)
        .lstrip()
        .startswith(FAILED_DIAGNOSIS_PREFIX)
        for body in helperbot_issue_comment_bodies_with_prefix(
            issue_number=issue.number, prefix=DIAGNOSIS_MARKER, repo=issue.repo
        )
    )


def resolve_linear_id_for_issue(issue: GithubIssue) -> str | None:
    """Return the Linear identifier synced to the GitHub issue, or None.

    Tickets now originate in Linear and sync to GitHub; PII in go/github-pii is
    keyed by the Linear identifier for those tickets, so we resolve it via
    Linear's native sync-attachment API to look up the right section. The
    LinearClient is built from the Linear API key in Secret Manager (shared
    linear_client_from_secret factory).

    Best-effort: any failure — missing/invalid Linear credentials or a Linear
    API error — degrades to None (logged) rather than aborting the diagnosis.
    The go/github-pii lookup still succeeds by GitHub number for pre-Linear
    tickets, so a Linear outage must not block those.

    TODO(OBT-44025): remove this function and the linear_id threading through
    run_agent/_build_tool_handlers with the shared-doc fallback — keying that doc
    is the only thing the identifier is used for.
    """
    try:
        issue_group = (
            linear_client_from_secret().get_equivalent_issue_group_for_github_issue(
                issue
            )
        )
        return issue_group.linear_issue.issue_identifier if issue_group else None
    except Exception:
        logger.warning(
            "Linear lookup failed for %s; proceeding with GitHub number only",
            issue,
            exc_info=True,
        )
        return None


def _post_marked_comment(
    issue: GithubIssue,
    body: str,
    marker: str = DIAGNOSIS_MARKER,
) -> None:
    """Upsert a comment whose body is prefixed with the given marker."""
    upsert_helperbot_comment(
        issue_number=issue.number,
        body=f"{marker}\n{body}",
        prefix=marker,
        repo=issue.repo,
    )


# ── PII doc lookup ───────────────────────────────────────────────────────────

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


class DiagnosisFailure(AgentFailure):
    """Signals a hard failure that should abort the agent and post a distinct message.

    Subclasses provide the user-facing headline and guidance; the exception's
    own str() (i.e. the message passed to the constructor) is the technical
    detail shown under **Detail:** in the posted comment.
    """

    HEADLINE = ""
    GUIDANCE = ""

    def user_message(self) -> str:
        return (
            f"{FAILED_DIAGNOSIS_PREFIX} could not complete — {self.HEADLINE}\n\n"
            f"**Detail:** {self}\n\n"
            f"{self.GUIDANCE}"
        )


class PIIFetchError(DiagnosisFailure):
    """Raised when PII doc lookup fails due to auth or API errors."""

    HEADLINE = (
        "**failed to fetch the PII document**. The agent never got as far as "
        "reading any PII for this issue."
    )
    GUIDANCE = (
        "Likely causes: the diagnosis service account is not shared on the PII "
        "docs Drive folder (it needs at least Viewer — Drive ACLs are not "
        "managed by our Terraform, so a moved folder breaks this silently), the "
        "service account is missing Google Docs API access, the document was "
        "moved/deleted, or the Docs API returned a transient error. Investigate "
        "the service account permissions and re-run."
    )


class PIINotFoundError(DiagnosisFailure):
    """Raised when the legacy shared PII doc has no entry for the given issue.

    TODO(OBT-44025): remove with the shared-doc fallback — a ticket with its own
    PII doc can only fail with PIIFetchError.
    """

    HEADLINE = (
        "the PII document was **fetched successfully**, but it has **no entry "
        "for this issue**."
    )
    GUIDANCE = (
        "This ticket has no private PII doc linked in its body, so the agent "
        "fell back to the shared go/github-pii doc and found nothing there "
        "either. Newly filed tickets should get their own PII doc "
        "automatically — if the banner is missing from the top of this ticket, "
        "that automation didn't run. Otherwise, add an entry for this issue to "
        "go/github-pii (including external IDs) and re-run the diagnosis."
    )


class PIIUnusableError(DiagnosisFailure):
    """Raised after the loop when the agent never resolved PII to a client or
    staff member.

    This is the single enforcement point for "did we actually get PII?". The
    per-tool failures above only fire when a tool is actually called, so they
    can't catch an agent that reads a doc, finds nothing it can use, and presses
    on to write a pipeline-level diagnosis anyway. A speculative diagnosis reads
    as an answer, which is worse than saying we're blocked.
    """

    HEADLINE = (
        "the agent **never resolved this ticket's PII to a person**, so any "
        "diagnosis it produced would not be about the reported client or staff "
        "member."
    )
    GUIDANCE = (
        "Please open the PII doc linked at the top of this ticket and make sure "
        "the affected client's state-issued ID(s) are written there as text — "
        "screenshots can't be read. For a ticket about a staff member rather "
        "than a client, write their email or state-issued staff ID instead. "
        "Then re-run the diagnosis."
    )


class PersonIDLookupError(DiagnosisFailure):
    """Raised when external IDs from PII don't match any person in BQ."""

    HEADLINE = (
        "the PII was **fetched successfully**, but the external IDs it contained "
        "**could not be resolved to person IDs in BigQuery**."
    )
    GUIDANCE = (
        "Leading zeros are matched loosely, so a padding mismatch is not the "
        "cause. Possible causes:\n"
        "- The IDs in the PII doc linked at the top of this ticket (or, for a "
        "ticket filed before per-ticket docs existed, in go/github-pii) were "
        "mistyped, or belong to a different state than the ticket is labelled "
        "for.\n"
        "- The client has not reached `normalized_state` yet — check whether "
        "ingest has run for this state since they were added.\n"
        "- The state is row-restricted (listed in "
        "`recidiviz/big_query/config/restricted_access_state_groups.yaml`) and "
        "the diagnosis service account is not in its row-access-policy group. "
        "Add the state to `pg_diagnosis_data_access_states` in "
        "`recidiviz/tools/deploy/terraform/pg-diagnosis.tf` and deploy. Other "
        "states' rows come through the default state-data group, which the "
        "service account is already in."
    )


class StaffIDLookupError(DiagnosisFailure):
    """Raised when staff emails or external IDs from PII don't match any staff in BQ."""

    HEADLINE = (
        "the PII was **fetched successfully**, but the staff emails or IDs it "
        "contained **could not be resolved to staff IDs in BigQuery**."
    )
    GUIDANCE = (
        "Possible causes:\n"
        "- The staff email or ID in the PII doc linked at the top of this ticket "
        "was mistyped, or belongs to a different state than the ticket is "
        "labelled for.\n"
        "- The state does not send us this staff member's email, so only their "
        "state-issued staff ID will match. Add it to the PII doc and re-run."
    )


class StateCodeUndeterminedError(DiagnosisFailure):
    """Raised before the agent starts when we can't tell which state a ticket is for."""

    HEADLINE = "**could not tell which state this ticket is about**."
    GUIDANCE = (
        "Add a single `Region: US_XX` label to this ticket (or put the state "
        "code in its title) and re-run the diagnosis."
    )


class ForbiddenStateError(DiagnosisFailure):
    """Raised before the agent starts when a ticket is for a state we never query."""

    HEADLINE = "**we don't query this state's data**."
    GUIDANCE = "A human needs to investigate this one."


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
                ctx.register_pii_doc_text(text)
                parts.append(f"{TICKET_PII_DOC_LABEL}\n{text}")
        except PIIFetchError as e:
            logger.warning("Could not read the per-ticket PII doc: %s", e)
            fetch_errors.append(str(e))

    try:
        if section := _fetch_shared_pii_doc_section(
            issue_number=issue_number, linear_id=linear_id, sa_email=sa_email
        ):
            ctx.register_pii_doc_text(section)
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


# ── tool implementations ────────────────────────────────────────────────────


def _query_rows(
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


def fetch_location_names_text(
    *, state_code: StateCode, bq_project: str, ctx: DiagnosisContext
) -> str:
    """Returns every location name and location metadata value for state_code,
    joined into one string, so the names scrub keeps office and district names.

    For example, in US_MI it returns text like:

        WAYNE/DETROIT GREENFIELD/PROBATION {"supervision_district_name":"REGION 10 - CENTRAL", ...} ...
    """
    sql = fix_indent(
        f"""
        SELECT STRING_AGG(
            CONCAT(location_name, ' ', IFNULL(TO_JSON_STRING(location_metadata), '')),
            ' '
        ) AS location_names_text
        FROM `{bq_project}.{LOCATION_METADATA_ADDRESS.to_str()}`
        WHERE state_code = @state_code
        """,
        indent_level=0,
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("state_code", "STRING", state_code.value)
        ]
    )
    rows = _query_rows(sql, ctx, job_config=job_config)
    return rows[0]["location_names_text"] or ""


def _format_rows_as_table(rows: list[bigquery.table.Row]) -> str:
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
    try:
        sql = f"""SELECT column_name, data_type
FROM `{dataset}.INFORMATION_SCHEMA.COLUMNS`
WHERE table_name = '{table}'
ORDER BY ordinal_position"""
        rows = _query_rows(sql, ctx, limit=10_000)
        if not rows:
            return f"Table '{table}' not found in dataset '{dataset}'."
        return "\n".join(f"{r['column_name']} ({r['data_type']})" for r in rows)
    except Exception as e:
        logger.exception("Schema lookup failed")
        return f"Schema error: {e}"


def run_bq_query(sql: str, ctx: DiagnosisContext) -> str:
    try:
        return _format_rows_as_table(_query_rows(sql, ctx))
    except Exception as e:
        logger.exception("BigQuery query failed")
        return f"BigQuery error: {e}"


def _resolve_within_repo(
    user_path: str | None, repo_path: str
) -> tuple[str, str] | None:
    """Resolve a tool-supplied path against the repo root, keeping it inside.

    The tool `path` argument is attacker-controllable via prompt injection in
    the GitHub issue body, so we canonicalize both the repo root and the
    candidate path and reject anything that escapes the root (e.g. "../..").
    Returns (resolved_absolute_path, resolved_repo_root) on success, or None
    if the candidate escapes the repo. Passing None resolves to the repo root.
    """
    repo = os.path.realpath(repo_path)
    if user_path is None:
        return repo, repo
    candidate = os.path.realpath(os.path.join(repo, user_path))
    if candidate != repo and not candidate.startswith(repo + os.sep):
        return None
    return candidate, repo


def search_codebase(query: str, repo_path: str, path: str | None = None) -> str:
    """Search the local repo checkout using grep."""
    try:
        resolved = _resolve_within_repo(path, repo_path)
        if resolved is None:
            return f"Invalid path: {path} (must stay within the repo)"
        search_dir, repo = resolved
        result = subprocess.run(  # nosec B603, B607 - invoking system grep with controlled args
            [
                "grep",
                "-r",
                "-n",
                "-I",
                "-H",
                "--include=*.py",
                "--include=*.sql",
                "--include=*.yaml",
                "--include=*.md",
                query,
                search_dir,
            ],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        if not result.stdout.strip():
            return "No results found."
        by_file: dict[str, list[str]] = {}
        for line in result.stdout.splitlines():
            filepath, _, rest = line.partition(":")
            if not rest:
                continue
            if filepath not in by_file and len(by_file) >= 20:
                break
            by_file.setdefault(filepath, []).append(rest)
        sections = []
        for filepath, matches in by_file.items():
            rel = os.path.relpath(filepath, repo)
            sections.append(f"\n### {rel}")
            sections.extend(f"  {m}" for m in matches[:5])
        return "\n".join(sections)
    except Exception as e:
        logger.exception("Codebase search failed")
        return f"Search error: {e}"


_MAX_REPO_FILE_BYTES = 50_000


def read_repo_file(path: str, repo_path: str) -> str:
    """Read a file from the local repo checkout, truncating to 50KB."""
    try:
        resolved = _resolve_within_repo(path, repo_path)
        if resolved is None:
            return f"Invalid path: {path} (must stay within the repo)"
        filepath, _ = resolved
        with open(filepath, encoding="utf-8") as f:
            content = f.read(_MAX_REPO_FILE_BYTES + 1)
        if len(content) > _MAX_REPO_FILE_BYTES:
            return (
                content[:_MAX_REPO_FILE_BYTES] + "\n\n... truncated (file exceeds 50KB)"
            )
        return content
    except FileNotFoundError:
        return f"File not found: {path}"
    except IsADirectoryError:
        return f"Path is a directory, not a file: {path}"
    except Exception as e:
        logger.exception("File read failed")
        return f"Read error: {e}"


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
    return _query_rows(sql, ctx, job_config=job_config)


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
    ctx.register_external_ids(external_ids)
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
    ctx.register_external_ids([str(r["external_id"]) for r in rows])
    ctx.person_ids_resolved = True
    return _format_rows_as_table(rows)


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
    return _query_rows(sql, ctx, job_config=job_config)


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
    ctx.register_external_ids(cleaned_identifiers)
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
    return _format_rows_as_table(rows)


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
                    _format_rows_as_table(self.person_rows)
                    if self.person_rows
                    else no_match
                ),
                "",
                "Staff:",
                _format_rows_as_table(self.staff_rows) if self.staff_rows else no_match,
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
    emails = sorted(set(_EMAIL_REGEX.findall(pii_text)))
    id_tokens = sorted(
        extract_id_like_values(pii_text=pii_text, ticket_identifiers=ticket_identifiers)
    )
    ctx.register_emails(emails)
    ctx.register_external_ids(id_tokens)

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
        ctx.register_external_ids([str(r["external_id"]) for r in person_rows])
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
    return _query_rows(sql, ctx, job_config=job_config)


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
        ctx.pii_doc_names.update(_WORD_REGEX.findall(f"{given} {surname}"))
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


def _build_tool_handlers(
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


# ── state code ───────────────────────────────────────────────────────────────


_REPORTED_STATE_CODE_KEY = "state_code"

_STATE_CODE_RESPONSE_SCHEMA = {
    "type": "object",
    "properties": {
        _REPORTED_STATE_CODE_KEY: {
            "anyOf": [
                {"type": "string", "enum": [s.value for s in StateCode]},
                {"type": "null"},
            ],
            "description": (
                "The state's US_XX code, or null if the ticket doesn't name "
                "exactly one state."
            ),
        },
    },
    "required": [_REPORTED_STATE_CODE_KEY],
    "additionalProperties": False,
}


def _infer_state_code_from_ticket(
    *, issue_title: str, issue_body: str, client: ClaudeClient
) -> StateCode:
    """Returns the state a model reads off the ticket's title and body.

    Raises StateCodeUndeterminedError when the ticket names no state or more
    than one, or when the model returns no answer.
    """
    response = client.messages.create(
        model=STATE_CODE_MODEL,
        max_tokens=1_000,
        system=(
            "You identify which US state a Product Growth bug ticket is about. "
            "Reporters usually put the state code in brackets in the title, "
            "like [US_ID], or fill in a 'State(s)' field in the body; they "
            "sometimes write the state's name instead. Report null if the "
            "ticket names no state or more than one; never guess."
        ),
        output_config={
            "effort": "low",
            "format": {"type": "json_schema", "schema": _STATE_CODE_RESPONSE_SCHEMA},
        },
        messages=[
            {
                "role": "user",
                "content": (
                    f"**Issue title:** {issue_title}\n\n**Issue body:**\n{issue_body}"
                ),
            }
        ],
    )
    if response.stop_reason != "end_turn":
        raise StateCodeUndeterminedError(
            f"The state-code model stopped with [{response.stop_reason}] "
            f"before answering."
        )
    response_text = next(
        block.text for block in response.content if block.type == "text"
    )
    reported_state_code = json.loads(response_text)[_REPORTED_STATE_CODE_KEY]
    if reported_state_code is None:
        raise StateCodeUndeterminedError(
            "The ticket has no single Region label, and its title and body "
            "don't name exactly one state."
        )
    state_code = StateCode(reported_state_code)
    logger.info("Model read state [%s] off the ticket", state_code.value)
    return state_code


def determine_state_code(
    *,
    labeled_state_code: StateCode | None,
    issue_title: str,
    issue_body: str,
    client: ClaudeClient,
) -> StateCode:
    """Returns the state whose data the agent should query for this ticket.

    Uses the ticket's Region label when there is one, and otherwise asks a model
    to read the state off the title and body. Idaho tickets come back as US_IX,
    where all Idaho code and data live.

    Raises StateCodeUndeterminedError when no single state can be found, and
    ForbiddenStateError for a state whose data we never query.
    """
    ticket_state_code = (
        labeled_state_code
        if labeled_state_code is not None
        else _infer_state_code_from_ticket(
            issue_title=issue_title,
            issue_body=issue_body,
            client=client,
        )
    )
    if ticket_state_code in FORBIDDEN_STATE_CODES:
        raise ForbiddenStateError(f"This ticket is for {ticket_state_code.value}.")
    return _TICKET_TO_DATA_STATE_CODE.get(ticket_state_code, ticket_state_code)


# ── agentic loop ─────────────────────────────────────────────────────────────


def build_system_prompt(
    config: RuntimeConfig, state_code: StateCode, product_areas: list[str]
) -> str:
    """Returns the agent's system prompt, assembled from the skill markdown and
    the sections for product_areas (every area when product_areas is empty)."""

    def _load_prompt(name: str) -> str:
        path = os.path.join(config.prompts_dir, name)
        with open(path, encoding="utf-8") as f:
            return f.read()

    # TODO(#70351): Switch BQ_PROJECT to recidiviz-123 after getting prod SA permissions
    bq_project = config.bq_project

    def _replace_project(text: str) -> str:
        return text.replace("recidiviz-123", bq_project)

    extract_key_details = _replace_project(_load_prompt("extract-key-details.md"))
    present_results = _replace_project(_load_prompt("present-diagnosis-results.md"))

    all_areas = {
        "workflows": ("Workflows", "diagnose-workflows.md"),
        "tasks": ("Tasks", "diagnose-tasks.md"),
        "insights": (
            "Insights / Supervision Homepage (SHP)",
            "diagnose-insights.md",
        ),
        "classification": ("Classification", "diagnose-classification.md"),
    }
    areas_to_load = product_areas if product_areas else list(all_areas.keys())
    diagnosis_sections = []
    for area in areas_to_load:
        if area in all_areas:
            label, filename = all_areas[area]
            diagnosis_sections.append(
                f"**For {label}:**\n\n{_replace_project(_load_prompt(filename))}"
            )
    diagnosis_step = "\n\n".join(diagnosis_sections)
    logger.info("Product areas for diagnosis: %s", areas_to_load)

    today = datetime.now(AGENT_TIMEZONE).date().isoformat()

    return f"""You are an AI agent that performs initial diagnosis of incoming Product Growth bug tickets.
You are running unattended in a Cloud Build job. Never ask the user to do anything.

Today's date is {today} (US/Eastern). Use this when interpreting recency or
describing when events occurred. Never call any date "today" unless it equals
this date — the most recent row in a table is not necessarily today.

## Tools

1. run_bq_query — Run SQL queries against BigQuery.
2. get_table_schema — Get column names and types for a BQ table.
3. look_up_person_ids — Convert client external IDs from PII to internal person_ids via BigQuery.
4. look_up_staff_ids — Convert staff emails or staff IDs from PII to internal staff_ids via BigQuery.
5. look_up_ids_by_name — Find the person_id or staff_id for a name in the PII.
6. search_codebase — Grep the local pulse-data repo checkout. Returns file paths and matching lines.
7. read_repo_file — Read a file from the local repo checkout by path.

## Codebase conventions

- States are abbreviated as US_XX (e.g. US_TX = Texas, US_ME = Maine).
- US_ID and US_IX share the same codebase. Always use US_IX when searching code or querying BQ datasets.
- For deeper context, use read_repo_file to read the relevant CLAUDE.md files:
  - `recidiviz/big_query/CLAUDE.md` — BQ view architecture, dataset naming, materialization
  - `recidiviz/task_eligibility/CLAUDE.md` — task eligibility spans, criteria, helper functions
  - `recidiviz/ingest/CLAUDE.md` — data ingestion pipeline
  - `recidiviz/calculator/query/state/views/classification/CLAUDE.md` — classification policies, score components, assessment events

## This ticket's state

**This ticket's data lives under {state_code.value}.** A separate step already
determined that from the ticket's labels, title, and body, so do NOT infer a
different state. Use `{state_code.value}` for every BQ query, dataset name, and
codebase search, and skip the "Determine the state code" part of Step 2.

## When the problem happened

The first message gives the date the ticket was filed. The reporter saw the
problem on or before that date, so a cause you propose must already have been
true then. Tables show today's data, so check the data as of the filing date
(span and session views carry start and end dates). If the data changed after
the filing date, say so, and don't present a change that came later as the
cause of what the reporter saw.

## Investigation Steps

### Step 1: Read the PII

The first message already holds the ticket's PII, read from every doc we hold
for it (its own private PII doc and the legacy shared go/github-pii doc),
labelled by source. **Read every section before concluding there are no
identifiers**: reporters are mid-migration between the two docs, so an ID is
often in only one of them.

Below the PII, "Identifiers resolved from the PII doc" lists the clients and
staff the script already found by looking up every email and ID-like value in
it. Start from those. You only need the lookup tools for identifiers it missed.

### Step 2: Extract key details from the ticket

{extract_key_details}

If you're not confident which task/opportunity is the right match, pick the best candidate and proceed.

### Step 3: Look up anyone the script didn't resolve

If the resolved identifiers already cover the people the ticket is about, skip
to Step 4. Otherwise, use the look_up_person_ids tool with the external IDs from the PII doc. It searches
{state_code.value} and returns person_id, external_id, id_type, and state_code for each match.

Pass the IDs exactly as the PII doc writes them. The tool ignores leading zeros on
both sides, so do not pad, strip, or otherwise reformat an ID and retry it — a miss
means the ID is wrong or the person is absent, not that the padding was off.

In some cases, two `person_id` values may be associated with the same
`(state_code, external_id)` pair (different `id_type`s). If this happens,
disambiguate by querying `{bq_project}.normalized_state.state_person` for the
candidate `person_id`s and matching `full_name` against the name in the PII
doc entry — then use the matched `person_id` for subsequent queries.

**Tickets about a staff member, not a client.** Some tickets are about an
officer, supervisor, or other user (e.g. someone who shouldn't appear in a
module, or a user with the wrong role), and their PII doc names only staff.
For those, call look_up_staff_ids with the staff emails or staff IDs from the
PII doc instead, and investigate using the returned `staff_id`s. If the doc
names both a client and staff, look up both.

**PII docs that only give names.** When the doc names people without any ID or
email, call look_up_ids_by_name with those names. A name that matches exactly
one person gives you their person_id or staff_id; a name several people share
is ambiguous, so say so rather than picking one. Never match names yourself
with run_bq_query, and never put a name into SQL.

### Step 4: Investigate and diagnose

Follow the applicable diagnosis path depending on the product area.

{diagnosis_step}

If the issue is not relevant to any of these product areas, do not try to
fit it into one of the above buckets. Instead, write a diagnosis that
explains we don't have specific instructions for this product area and
recommends that a human investigate manually.

### Step 5: Present diagnosis results

{present_results}

## Important Notes

- **NEVER include PII in your final response.** No names, no external IDs (SIDs, TDCJ numbers, SSNs),
  no email addresses. The PII in the first message is for your investigation only — strip it before responding.
  Use ONLY internal person_ids and staff_ids (large numeric IDs from our database). These are NOT PII.
- **Do NOT SELECT external_id (or aliased names like SID_Number, TDCJ_Number) in any query whose
  output you will echo back in the diagnosis.** Project only person_id when identifying individuals.
  If you need the external_id to join on, do the join in a subquery / CTE and project person_id out
  of the outer SELECT.
- **Names, emails, and IDs all count as identifiers.** Resolve whatever the PII holds, with
  the resolved identifiers from the first message and the lookup tools. STOP only if nothing
  in the PII resolves to a client or staff member (e.g. the doc holds only screenshots, or
  every name is ambiguous): then say plainly that a human needs to add an ID or email to the
  PII doc. Do NOT substitute a pipeline-level or state-wide diagnosis — an answer about the
  state's data in general reads as an answer about this ticket's people, which is worse than
  reporting that you were blocked.
- Follow the output format in "Present diagnosis results" exactly.
- Only include queries you actually ran and got results for. Never guess SQL syntax.
- Always use `{bq_project}` as the GCP project in all SQL queries.
- Always run get_table_schema before querying an unfamiliar table.
- Never access data from Maine (US_ME) or California (US_CA)."""


def build_ticket_text(
    *,
    issue: GithubIssue,
    state_code: StateCode,
    issue_title: str,
    issue_body: str,
    issue_filed_date: date,
) -> str:
    """Returns the ticket as the agent's first message opens with it."""
    return (
        f"**Issue #{issue.number}**\n\n"
        f"**State:** {state_code.value}\n\n"
        f"**Filed:** {issue_filed_date.isoformat()} (US/Eastern)\n\n"
        f"**Issue title:** {issue_title}\n\n"
        f"**Issue body:**\n{issue_body}"
    )


def read_and_resolve_pii(
    *,
    issue: GithubIssue,
    public_texts: list[str],
    linear_id: str | None,
    pii_doc_id: str | None,
    state_code: StateCode,
    bq_project: str,
    sa_email: str,
    ctx: DiagnosisContext,
) -> tuple[str, ResolvedPiiIdentifiers]:
    """Returns the ticket's PII text and the people it resolves to, after
    registering what the names scrub must keep.

    Raises DiagnosisFailure when the ticket's PII can't be read.

    Args:
        issue: The ticket being diagnosed.
        public_texts: Text that is already public or ours, such as the system
            prompt and the ticket text, whose words the names scrub keeps.
        linear_id: The ticket's Linear ID, or None when it can't be resolved.
        pii_doc_id: The ticket's own PII doc, or None for a ticket that only has
            an entry in the shared go/github-pii doc.
        state_code: State to search, as returned by determine_state_code.
        bq_project: GCP project holding normalized_state.
        sa_email: Service account that can read the PII docs.
        ctx: Per-run context that records the PII for the scrub.
    """
    for text in public_texts:
        ctx.register_public_text(text)
    # The PII docs head each entry with the ticket's identifiers.
    ctx.register_public_text(f"GitHub Linear {linear_id or ''}")
    ctx.register_public_text(
        fetch_location_names_text(state_code=state_code, bq_project=bq_project, ctx=ctx)
    )
    pii_text = fetch_pii_for_issue(
        issue_number=str(issue.number),
        linear_id=linear_id,
        pii_doc_id=pii_doc_id,
        sa_email=sa_email,
        ctx=ctx,
    )
    resolved_identifiers = pre_resolve_pii_identifiers(
        pii_text=pii_text,
        ticket_identifiers={str(issue.number), *([linear_id] if linear_id else [])},
        state_code=state_code,
        bq_project=bq_project,
        ctx=ctx,
    )
    return pii_text, resolved_identifiers


def run_agent(
    *,
    issue: GithubIssue,
    issue_title: str,
    issue_body: str,
    issue_filed_date: date,
    product_areas: list[str],
    config: RuntimeConfig,
    state_code: StateCode,
    client: ClaudeClient,
    ctx: DiagnosisContext,
    linear_id: str | None,
    pii_doc_id: str | None,
) -> AgentResult:
    """Reads and resolves the ticket's PII, runs the diagnosis agentic loop, and
    returns its result.

    Returns the whole AgentResult, not just the text, so main() can tell an
    already-reported failure, such as a missing PII doc, apart from a run that
    finished normally.
    """
    system_prompt = build_system_prompt(config, state_code, product_areas)
    ticket_text = build_ticket_text(
        issue=issue,
        state_code=state_code,
        issue_title=issue_title,
        issue_body=issue_body,
        issue_filed_date=issue_filed_date,
    )
    try:
        pii_text, resolved_identifiers = read_and_resolve_pii(
            issue=issue,
            public_texts=[system_prompt, ticket_text],
            linear_id=linear_id,
            pii_doc_id=pii_doc_id,
            state_code=state_code,
            bq_project=config.bq_project,
            sa_email=config.sa_email,
            ctx=ctx,
        )
    except DiagnosisFailure as e:
        logger.warning("Not diagnosing %s: %s", issue, e)
        return AgentResult(text=e.user_message(), failed=True)
    user_message = (
        f"{ticket_text}\n\n"
        f"## PII (private; never repeat it in your response)\n\n{pii_text}\n\n"
        f"{resolved_identifiers.to_prompt_section()}"
    )
    return run_agent_loop(
        client=client,
        system_prompt=system_prompt,
        user_message=user_message,
        tools=TOOLS,
        tool_handlers=_build_tool_handlers(config, state_code, ctx),
        config=AgentConfig(model=MODEL, max_iterations=MAX_AGENT_ITERATIONS),
        summary_instruction=(
            "You've reached the maximum number of investigation steps. "
            "Please write your diagnosis NOW using the 'Present diagnosis results' "
            "format, based on everything you've found so far. Include all SQL "
            "evidence you collected. Remember: NO PII in the output."
        ),
        failure_types=(DiagnosisFailure,),
    )


# ── main ─────────────────────────────────────────────────────────────────────


def scrub_pii_from_comment(text: str, client: ClaudeClient) -> str:
    """Run a Haiku pass over the draft comment to redact names and external IDs.

    Runs as a separate Claude call (independent of the main agent loop) so
    this acts as a final guardrail before the comment is posted publicly.
    person_ids (internal Recidiviz numeric IDs, typically 18-19 digits) and
    officer/user email addresses are preserved; client names and state-issued
    external IDs are replaced with the redaction marker. Raises on API failure
    — the caller should let the exception propagate rather than post an
    un-scrubbed comment.
    """
    system = (
        "You are a PII scrubber. You will be given a draft comment about to be "
        "posted on a public GitHub issue. Redact personally identifying "
        "information before it is posted.\n\n"
        "Rules:\n"
        f"- Replace any person NAME (first, last, or combinations) with "
        f"{PII_REDACTION_MARKER}.\n"
        f"- Replace any EXTERNAL ID — state-issued client identifiers like TDCJ "
        f"numbers, SIDs, DOC numbers, CDCR numbers, typically short (6-10 digit) "
        f"numbers shown as a client identifier — with {PII_REDACTION_MARKER}.\n"
        "- DO NOT modify person_ids: internal Recidiviz numeric IDs, typically "
        "18-19 digits long. Preserve them exactly.\n"
        "- DO NOT modify officer / user email addresses (e.g. @tdcj.texas.gov, "
        "@michigan.gov). These are staff/agency contacts, not client PII; keep "
        "them intact.\n"
        "- DO NOT modify URLs, UUIDs, timestamps, SQL keywords, markdown, table "
        "structure, or any other non-PII content.\n"
        "- Output ONLY the scrubbed text — no commentary, no preamble, no "
        "trailing notes."
    )
    response = client.messages.create(
        model=SCRUB_MODEL,
        max_tokens=16_000,
        system=system,
        messages=[{"role": "user", "content": text}],
    )
    logger.info(
        "Scrub pass tokens: input=%d, output=%d",
        response.usage.input_tokens,
        response.usage.output_tokens,
    )
    for block in response.content:
        if block.type == "text":
            return block.text
    raise RuntimeError(
        "PII scrub pass returned no text blocks; refusing to post un-scrubbed comment."
    )


def _build_logs_footer(gcp_project: str, build_id: str) -> str:
    """Build a Markdown footer linking to the current Cloud Build run's logs."""
    logs_url = (
        f"https://console.cloud.google.com/cloud-build/builds/{build_id}"
        f"?project={gcp_project}"
    )
    return f"\n\nSee [Cloud Build logs]({logs_url}) for details."


def main() -> None:
    """Entry point: read config from env, run the agent, and post the diagnosis."""
    config = _load_runtime_config()

    issue = GithubIssue(
        repo=os.environ.get("ISSUE_REPO", RECIDIVIZ_DATA_REPO),
        number=int(get_env("ISSUE_NUMBER")),
    )

    raw_areas = os.environ.get("PRODUCT_AREAS", "")
    product_areas = [a.strip().lower() for a in raw_areas.split(",") if a.strip()]

    force_rerun = os.environ.get("FORCE_RERUN", "").lower() in ("1", "true", "yes")
    logs_footer = _build_logs_footer(config.gcp_project, config.build_id)

    if not force_rerun and issue_has_successful_diagnosis(issue):
        logger.info(
            "Successful diagnosis already exists for %s, skipping (set FORCE_RERUN=1 to override)",
            issue,
        )
        # upsert is idempotent (edits in place; no duplicate notification),
        # so we don't need a separate "is the follow-up already there?" check.
        follow_up = (
            "A diagnosis comment already exists on this ticket, so the automated "
            "agent won't re-run.\n\n"
            "If you'd like to continue the investigation, run "
            f"`/investigate-pg-ticket {issue.number}` in your local Claude Code "
            "terminal to pick up from where the agent left off."
        )
        _post_marked_comment(
            issue,
            follow_up + logs_footer,
            marker=FOLLOW_UP_MARKER,
        )
        logger.info("Posted/updated follow-up notice for %s", issue)
        return

    issue_content = fetch_issue_content(issue)

    # Needed to key the shared doc, which is read even when the ticket has its
    # own PII doc — see fetch_pii_for_issue.
    linear_id = resolve_linear_id_for_issue(issue)
    logger.info("Linear ID for %s: %s", issue, linear_id)

    client = anthropic.AnthropicVertex(
        project_id=config.gcp_project, region=VERTEX_REGION
    )
    ctx = DiagnosisContext()
    try:
        try:
            state_code = determine_state_code(
                labeled_state_code=config.labeled_state_code,
                issue_title=issue_content.title,
                issue_body=issue_content.body,
                client=client,
            )
        except DiagnosisFailure as e:
            logger.warning("Not diagnosing %s: %s", issue, e)
            _post_marked_comment(issue, e.user_message() + logs_footer)
            return

        logger.info("Starting diagnosis for %s", issue)
        result = run_agent(
            issue=issue,
            issue_title=issue_content.title,
            issue_body=issue_content.body,
            issue_filed_date=issue_content.filed_date,
            product_areas=product_areas,
            config=config,
            state_code=state_code,
            client=client,
            ctx=ctx,
            linear_id=linear_id,
            pii_doc_id=issue_content.pii_doc_id,
        )
        # A run that finished normally but never resolved the ticket's PII to a
        # client or staff member didn't diagnose the reported problem, whatever
        # it wrote — post the blocker instead of the speculation. `failed` runs
        # already carry a more specific message (e.g. which doc was empty), so
        # leave those be.
        if not result.failed and not (
            ctx.person_ids_resolved or ctx.staff_ids_resolved
        ):
            logger.warning(
                "Discarding diagnosis for %s: neither person nor staff IDs were "
                "resolved (pii_fetched=%s)",
                issue,
                ctx.pii_fetched,
            )
            detail = (
                "The agent read PII for this ticket but never resolved it to a "
                "client or staff member in BigQuery."
                if ctx.pii_fetched
                else "The agent never successfully read any PII for this ticket."
            )
            _post_marked_comment(
                issue, PIIUnusableError(detail).user_message() + logs_footer
            )
            return

        comment = f"{result.text}{result.footer()}"
        logger.info("Scrubbing PII from comment before posting...")
        scrubbed = scrub_pii_from_comment(comment, client)
        scrubbed = ctx.scrub_known_pii(scrubbed)
        # Truncate the diagnosis (not the footers) so the review prompt and the
        # Cloud Build logs link always survive the 65k-char comment cap.
        diagnosis_budget = (
            GITHUB_ISSUE_OR_COMMENT_BODY_MAX_LENGTH
            - len(DIAGNOSIS_MARKER)
            - 1  # newline after the marker
            - len(TLDR_REVIEW_FOOTER)
            - len(logs_footer)
            - 200  # safety margin for any decoration we add later
        )
        scrubbed = truncate_string_if_necessary(scrubbed, max_length=diagnosis_budget)
        _post_marked_comment(issue, scrubbed + TLDR_REVIEW_FOOTER + logs_footer)
        logger.info("Posted diagnosis for %s", issue)
    except Exception as e:
        logger.exception("Failed to process %s", issue)
        # Surface the error type and message so a failure isn't a contentless
        # "it failed." Scrub any external IDs and PII doc names seen this run;
        # person_ids are not PII. Most failures here are infra (model/API/auth errors) with no PII.
        detail = ctx.scrub_known_pii(f"{type(e).__name__}: {e}")
        try:
            _post_marked_comment(
                issue,
                f"{FAILED_DIAGNOSIS_PREFIX} failed.\n\n**Detail:** {detail}"
                + logs_footer,
            )
        except Exception:
            logger.exception("Failed to post failure comment for %s", issue)
        sys.exit(1)


if __name__ == "__main__":
    main()
