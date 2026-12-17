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
"""Tests for us_co_eomis_text_formatting."""
from unittest import TestCase

from recidiviz.case_triage.workflows.writeback.us_co_eomis_text_formatting import (
    format_plain_text,
    format_rich_text,
)


class TestFormatRichText(TestCase):
    """Tests for format_rich_text."""

    def test_escapes_transliterates_and_keeps_blank_lines(self) -> None:
        self.assertEqual(
            "<p>Paid 50% + fees &amp; fines &lt;on time&gt;.</p><p><br></p>"
            "<p>Cafe - next visit in two weeks.</p>",
            format_rich_text(
                "Paid 50% + fees & fines <on time>.\n\n"
                "Café – next visit in two weeks."
            ),
        )

    def test_drops_leading_and_trailing_blank_lines(self) -> None:
        self.assertEqual(
            "<p>Reviewed curfew.</p><p><br></p><p><br></p><p>Reviewed travel.</p>",
            format_rich_text("\n  \nReviewed curfew.\n\n \r\nReviewed travel.\n\n"),
        )

    def test_straightens_quotes_and_marks_untransliterable_characters(
        self,
    ) -> None:
        self.assertEqual(
            '<p>He said "I\'ll be there" - and was ?</p>',
            format_rich_text("He said “I’ll be there” — and was 👍"),
        )

    def test_unicode_paragraph_separator_starts_a_new_paragraph(self) -> None:
        self.assertEqual(
            "<p>Report weekly.</p><p>Bring pay stubs.</p>",
            format_rich_text("Report weekly.\N{PARAGRAPH SEPARATOR}Bring pay stubs."),
        )


class TestFormatPlainText(TestCase):
    """Tests for format_plain_text."""

    def test_transliterates_without_escaping(self) -> None:
        self.assertEqual(
            'Cafe Rene - O\'Brien & Sons "Diner"',
            format_plain_text("Café René – O’Brien & Sons “Diner”"),
        )

    def test_removes_angle_brackets(self) -> None:
        self.assertEqual(
            "Sons Main St AB Under 5 miles 2 stops",
            format_plain_text("Sons <Main St> A<B Under <5 miles > 2 stops"),
        )

    def test_collapses_whitespace_and_line_breaks_to_single_spaces(self) -> None:
        self.assertEqual(
            "Front desk, second floor",
            format_plain_text("  Front desk,\r\n  second\tfloor\n"),
        )

    def test_marks_untransliterable_characters(self) -> None:
        self.assertEqual("Diner ?", format_plain_text("Diner 🍳"))
