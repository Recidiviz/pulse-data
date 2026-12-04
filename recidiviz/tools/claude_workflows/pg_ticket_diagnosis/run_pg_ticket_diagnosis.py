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
import logging
import os
import sys
from datetime import date

import anthropic
from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.common.constants.states import StateCode
from recidiviz.github.github_client import (
    GITHUB_ISSUE_OR_COMMENT_BODY_MAX_LENGTH,
    RECIDIVIZ_DATA_REPO,
    helperbot_issue_comment_bodies_with_prefix,
    upsert_helperbot_comment,
)
from recidiviz.github.github_issue import GithubIssue
from recidiviz.issue_tracking.linear.linear_client import linear_client_from_secret
from recidiviz.tools.claude_workflows.claude_agent import (
    AgentConfig,
    AgentResult,
    ClaudeClient,
    run_agent_loop,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.agent_tools import (
    TOOLS,
    build_tool_handlers,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.bigquery_tools import (
    query_rows,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_context import (
    DiagnosisContext,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_failure import (
    FAILED_DIAGNOSIS_PREFIX,
    DiagnosisFailure,
    PIIUnusableError,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_doc_fetching import (
    fetch_issue_content,
    fetch_pii_for_issue,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_identifier_resolution import (
    ResolvedPiiIdentifiers,
    pre_resolve_pii_identifiers,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_scrubbing import (
    scrub_pii_from_comment,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.runtime_config import (
    RuntimeConfig,
    get_env,
    load_runtime_config,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.state_code_determination import (
    determine_state_code,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.system_prompt import (
    build_system_prompt,
)
from recidiviz.utils.string_formatting import fix_indent, truncate_string_if_necessary

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

MAX_AGENT_ITERATIONS = 40
# Vertex AI model IDs. Dated snapshots take an "@" before the date.
MODEL = "claude-opus-5-5"
# The "us" multi-region keeps inference in US regions; "global" can route
# requests outside the US.
VERTEX_REGION = "us"

LOCATION_METADATA_ADDRESS = BigQueryAddress(
    dataset_id="reference_views", table_id="location_metadata_materialized"
)

DIAGNOSIS_MARKER = "<!-- pg-diagnosis-agent -->"
FOLLOW_UP_MARKER = "<!-- pg-diagnosis-followup -->"

# Asks reviewers to grade the TLDR in a fixed format that the accuracy
# tracking parses.
TLDR_REVIEW_FOOTER = (
    "\n\n**Was the TLDR right?** Reply on this ticket with one of:\n"
    "- `TLDR-REVIEW: correct`\n"
    "- `TLDR-REVIEW: partly correct | Real cause: <one line>`\n"
    "- `TLDR-REVIEW: wrong | Real cause: <one line>`"
)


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
    run_agent/build_tool_handlers with the shared-doc fallback — keying that doc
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
    rows = query_rows(sql, ctx, job_config=job_config)
    return rows[0]["location_names_text"] or ""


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
        ctx.redactor.register_public_text(text)
    # The PII docs head each entry with the ticket's identifiers.
    ctx.redactor.register_public_text(f"GitHub Linear {linear_id or ''}")
    ctx.redactor.register_public_text(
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
        tool_handlers=build_tool_handlers(config, state_code, ctx),
        config=AgentConfig(model=MODEL, max_iterations=MAX_AGENT_ITERATIONS),
        summary_instruction=(
            "You've reached the maximum number of investigation steps. "
            "Please write your diagnosis NOW using the 'Present diagnosis results' "
            "format, based on everything you've found so far. Include all SQL "
            "evidence you collected. Remember: NO PII in the output."
        ),
        failure_types=(DiagnosisFailure,),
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
    config = load_runtime_config()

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
        scrubbed = ctx.redactor.scrub_known_pii(scrubbed)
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
        detail = ctx.redactor.scrub_known_pii(f"{type(e).__name__}: {e}")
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
