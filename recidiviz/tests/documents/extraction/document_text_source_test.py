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
"""Tests for document_text_source.py."""
from unittest import TestCase

from recidiviz.documents.extraction.document_text_source import (
    InMemoryDocumentTextSource,
)


class InMemoryDocumentTextSourceTest(TestCase):
    """Tests for InMemoryDocumentTextSource"""

    def test_fetch_document_text_returns_held_text(self) -> None:
        source = InMemoryDocumentTextSource(
            document_contents_id="abc123",
            document_text="Client reports still working at Home Depot.",
        )

        self.assertEqual(
            "Client reports still working at Home Depot.",
            source.fetch_document_text(),
        )
