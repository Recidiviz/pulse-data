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
"""The document-text interface the extraction request builder consumes: an id
plus a way to fetch the document's text.
"""
from typing import Protocol

import attr

from recidiviz.common import attr_validators


class DocumentTextSource(Protocol):
    """A document the extraction request builder can assemble a request for.
    Implemented by `GCSDocumentTextSource` (the pipeline path) and by
    `InMemoryDocumentTextSource` for any document already read into memory.
    """

    @property
    def document_contents_id(self) -> str:
        """Identifier of the document, carried onto the extraction request so the
        request's result can be matched back to the document.
        """

    def fetch_document_text(self) -> str:
        """Returns the document's full text.

        Raises `LLMDocumentExtractionRequestError` when the text cannot be fetched.
        """


@attr.define(frozen=True, kw_only=True)
class InMemoryDocumentTextSource:
    """A DocumentTextSource that already holds the document's text."""

    document_contents_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Identifier of the document, carried onto the extraction request."""

    document_text: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The document's full text."""

    def fetch_document_text(self) -> str:
        """Returns the document text this instance holds."""
        return self.document_text
