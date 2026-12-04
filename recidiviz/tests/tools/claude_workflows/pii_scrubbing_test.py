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
"""Tests for pg_ticket_diagnosis/pii_scrubbing.py."""
import unittest

from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_doc_parser_utils import (
    IMAGE_PLACEHOLDER,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_scrubbing import (
    PII_REDACTION_MARKER,
    KnownPiiRedactor,
)


class TestScrubKnownPii(unittest.TestCase):
    """Tests for KnownPiiRedactor.scrub_known_pii, the deterministic redaction
    applied after the model scrub and before anything is posted."""

    MARKER = PII_REDACTION_MARKER

    def setUp(self) -> None:
        self.redactor = KnownPiiRedactor()

    def test_names_are_scrubbed_ignoring_case(self) -> None:
        self.redactor.register_pii_doc_text("Supervisor missing: Jane Testerson")
        self.redactor.register_public_text("The supervisor count is off")

        self.assertEqual(
            f"WHERE LOWER(full_name) LIKE '%{self.MARKER}%' AND "
            f"LOWER(full_name) LIKE '%{self.MARKER}%' AS {self.MARKER}_matches",
            self.redactor.scrub_known_pii(
                "WHERE LOWER(full_name) LIKE '%testerson%' AND "
                "LOWER(full_name) LIKE '%jane%' AS JANE_matches"
            ),
        )

    def test_emails_are_scrubbed_ignoring_case(self) -> None:
        # state_staff can store an email in different case than the PII doc
        # wrote it, and the agent copies it from the query result.
        self.redactor.register_pii_doc_text("Reporter: Jane.Testerson@Example.gov")

        self.assertEqual(
            f"email = '{self.MARKER}'",
            self.redactor.scrub_known_pii("email = 'jane.testerson@example.gov'"),
        )

    def test_public_words_are_kept(self) -> None:
        self.redactor.register_pii_doc_text("Supervisor missing: Jane Testerson")
        self.redactor.register_public_text("The supervisor count is off")

        self.assertEqual(
            f"The supervisor {self.MARKER} is missing.",
            self.redactor.scrub_known_pii("The supervisor Testerson is missing."),
        )

    def test_emails_and_their_local_parts_are_scrubbed(self) -> None:
        self.redactor.register_pii_doc_text("Reported by jtesterson2@example.gov")

        self.assertEqual(
            f"Email {self.MARKER}; matched on '{self.MARKER}%'.",
            self.redactor.scrub_known_pii(
                "Email jtesterson2@example.gov; matched on 'jtesterson%'."
            ),
        )

    def test_an_email_handle_with_a_digit_is_scrubbed(self) -> None:
        self.redactor.register_pii_doc_text("Reported by jtesterson2@example.gov")

        self.assertEqual(
            f"handle {self.MARKER} not in state_staff",
            self.redactor.scrub_known_pii("handle jtesterson2 not in state_staff"),
        )

    def test_the_image_placeholder_is_not_a_name(self) -> None:
        self.redactor.register_pii_doc_text(f"Screenshot: {IMAGE_PLACEHOLDER}")

        self.assertEqual(
            "The IMAGE could not be read.",
            self.redactor.scrub_known_pii("The IMAGE could not be read."),
        )

    def test_a_handle_built_from_a_name_is_scrubbed(self) -> None:
        self.redactor.register_pii_doc_text("Missing supervisor: Jane Testerson")

        self.assertEqual(
            f"LIKE '{self.MARKER}%' OR LIKE '{self.MARKER}%'",
            self.redactor.scrub_known_pii("LIKE 'testersonj%' OR LIKE 'jtesterson%'"),
        )

    def test_short_names_need_a_whole_word_match(self) -> None:
        self.redactor.register_pii_doc_text("Officer: Bo Lee")

        self.assertEqual(
            f"{self.MARKER} {self.MARKER} may flee; Bob is fine.",
            self.redactor.scrub_known_pii("Bo Lee may flee; Bob is fine."),
        )

    def test_the_class_docstring_example(self) -> None:
        self.redactor.register_pii_doc_text(
            "Officer: Jane Testerson (jtesterson@example.gov)"
        )
        self.redactor.register_public_text("Officer count is off")

        self.assertEqual(
            f"{self.MARKER} matched on '{self.MARKER}%'",
            self.redactor.scrub_known_pii("Testerson matched on 'jtesterson%'"),
        )
