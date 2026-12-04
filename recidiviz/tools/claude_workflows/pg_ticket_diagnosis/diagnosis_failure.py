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
"""Hard failures that abort a PG ticket diagnosis and post a distinct message on
the ticket."""
from recidiviz.tools.claude_workflows.claude_agent import AgentFailure

# Every failure notice opens with this text, right after DIAGNOSIS_MARKER.
FAILED_DIAGNOSIS_PREFIX = "⚠️ Automated diagnosis"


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
