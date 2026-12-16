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
"""Shared request data model and author line for contact note writebacks."""
import re
from datetime import datetime
from typing import Annotated

from pydantic import StringConstraints

from recidiviz.case_triage.workflows.writeback.base import WritebackRequestData
from recidiviz.workflows.types import WorkflowsSystemType

AUTHOR_LINE_PREFIX = "\n\nEntered via Recidiviz"
# Characters reserved at the end of each note for the author line, e.g.
# "\n\nEntered via Recidiviz by J. Smith".
AUTHOR_LINE_MAX_LENGTH = 100

# Allows UUIDs and the other URL-safe IDs callers use, since the status route takes
# the key as a path segment.
IDEMPOTENCY_KEY_PATTERN = r"^[A-Za-z0-9_-]{1,128}$"
IDEMPOTENCY_KEY_REGEX = re.compile(IDEMPOTENCY_KEY_PATTERN)

_NAME_WORD_START_REGEX = re.compile(r"\b\w")
_MC_PREFIX_REGEX = re.compile(r"\bMc(\w)")


class ContactNoteRequestData(WritebackRequestData):
    """Common fields shared across all state contact note writebacks.

    State-specific subclasses extend this with a ``state_code`` Literal field
    (used as the discriminator) and additional fields for the note content.
    """

    state_code: str
    person_external_id: str
    person_external_id_type: str
    staff_id: str
    staff_id_type: str
    contact_note_date_time: datetime

    # The system the person is in, which decides which executor writes the note
    # and whether the caller needs supervision or facilities access.
    system_type: WorkflowsSystemType = WorkflowsSystemType.SUPERVISION

    # A key, such as the Meetings app's meeting ID, that the caller can use to poll
    # the write's status. The route rejects a second write with the same key while
    # the first is in progress or after it succeeds.
    idempotency_key: Annotated[
        str | None, StringConstraints(pattern=IDEMPOTENCY_KEY_PATTERN)
    ] = None


def name_in_title_case(name: str) -> str:
    """Returns name with each word capitalized when name is all capitals or all
    lowercase, e.g. "MCDONALD-O'BRIEN" becomes "McDonald-O'Brien". Returns a
    mixed-case name unchanged, since its casing may be deliberate, as in "DeLuca".
    Many states store staff names in all capitals."""
    if name not in (name.upper(), name.lower()):
        return name
    capitalized = _NAME_WORD_START_REGEX.sub(
        lambda match: match.group().upper(), name.lower()
    )
    return _MC_PREFIX_REGEX.sub(
        lambda match: f"Mc{match.group(1).upper()}", capitalized
    )


def author_line(*, given_names: str, surname: str) -> str:
    """Returns the line appended to each note to credit the officer who asked for
    it, e.g. "\n\nEntered via Recidiviz by J. Smith". Without a surname the line
    names no one. Without a given name, the line uses only the officer's surname."""
    if not surname.strip():
        return AUTHOR_LINE_PREFIX
    first_initial = given_names.strip()[:1].upper()
    officer_surname = name_in_title_case(surname.strip())
    officer = (
        f"{first_initial}. {officer_surname}" if first_initial else officer_surname
    )
    return f"{AUTHOR_LINE_PREFIX} by {officer}"
