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
"""Redacts PII from the comment the PG ticket diagnosis bot posts.

KnownPiiRedactor replaces the exact IDs, emails, and names read during a run,
and scrub_pii_from_comment asks a model to redact any PII left after that."""
import logging
import re

from recidiviz.tools.claude_workflows.claude_agent import ClaudeClient
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_doc_parser_utils import (
    IMAGE_PLACEHOLDER,
)

logger = logging.getLogger(__name__)

SCRUB_MODEL = "claude-haiku-5-5"

# Marker used to replace redacted PII in posted comments. Both the deterministic
# external-ID scrub and the Haiku scrub system prompt reference this so the
# output is consistent.
PII_REDACTION_MARKER = "[REDACTED PII]"

# A capitalized word in a PII doc, taken as a possible name. Apostrophes and
# hyphens split words, so "O'Brien-Lee" yields "Brien" and "Lee".
_CAPITALIZED_WORD_REGEX = re.compile(r"\b[A-Z][A-Za-z]+\b")
EMAIL_REGEX = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
_EMAIL_LOCAL_PART_PIECE_REGEX = re.compile(r"[A-Za-z]{2,}")
_WORD_REGEX = re.compile(r"[A-Za-z]+")
# Names at least this long are also scrubbed with one letter attached on either
# side, the shape of an email-style handle such as "jdoe" or "doej". Shorter
# names would catch too many ordinary words that way ("lee" in "flee").
_MIN_NAME_LENGTH_FOR_HANDLE_MATCH = 4


class KnownPiiRedactor:
    """Collects the external IDs, emails, and names seen during a diagnosis run,
    and replaces them with the redaction marker in text about to be posted.

    For example, after register_pii_doc_text("Officer: Jane Testerson
    (jtesterson@example.gov)") and register_public_text("Officer count is
    off"), scrub_known_pii("Testerson matched on 'jtesterson%'") returns
    "[REDACTED PII] matched on '[REDACTED PII]%'".
    """

    def __init__(self) -> None:
        self.known_external_ids: set[str] = set()
        # Possible names read from the PII docs, scrubbed ignoring case unless
        # they also appear in public_words.
        self.pii_doc_names: set[str] = set()
        # Lowercased words from text that is already public or ours (the ticket
        # title and body, the agent's prompt), which are never scrubbed as names.
        self.public_words: set[str] = set()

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

    def register_names(self, names: list[str]) -> None:
        """Registers the words of each name for redaction, ignoring case."""
        for name in names:
            self.pii_doc_names.update(_WORD_REGEX.findall(name))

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
        self.register_emails(EMAIL_REGEX.findall(text))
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
