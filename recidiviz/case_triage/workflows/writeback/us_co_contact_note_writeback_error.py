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
"""The error a US_CO contact note writeback raises, with the step it failed at and
a category saying what kind of failure it was.

For example, a save that eOMIS answers with its session-lost page raises an error
whose message is:

    US_CO contact note writeback failed at step [SAVE_CONTACT] with category
    [UNKNOWN_OUTCOME]
"""
from enum import Enum


class UsCoContactNoteFailureCategory(Enum):
    """What kind of failure stopped a US_CO contact note writeback."""

    VALIDATION = "VALIDATION"
    """The request can't be written as given."""

    EOMIS_UNAVAILABLE = "EOMIS_UNAVAILABLE"
    """eOMIS was down, under maintenance, slow or dropped the session before the
    save was sent. Nothing was written."""

    EOMIS_LOGIN_REFUSED = "EOMIS_LOGIN_REFUSED"
    """eOMIS refused the service account's login. Never retried, to avoid a
    lockout."""

    UNKNOWN_OUTCOME = "UNKNOWN_OUTCOME"
    """Something went wrong after the save was sent, so eOMIS may or may not hold
    the contact. Someone must check eOMIS before resubmitting."""

    UNEXPECTED_PAGE = "UNEXPECTED_PAGE"
    """eOMIS answered with a page this client can't read, before the save was
    sent. Nothing was written."""


class UsCoContactNoteStep(Enum):
    """The step of a US_CO contact note writeback that failed."""

    LOGIN = "LOGIN"
    SELECT_OFFENDER = "SELECT_OFFENDER"
    OPEN_CONTACT_LISTING = "OPEN_CONTACT_LISTING"
    PREPARE_TO_ADD = "PREPARE_TO_ADD"
    CHOOSE_CONTACT_LOCATION = "CHOOSE_CONTACT_LOCATION"
    ADD_CONTACT_CODES = "ADD_CONTACT_CODES"
    SAVE_CONTACT = "SAVE_CONTACT"
    CHECK_SAVED_CONTACT = "CHECK_SAVED_CONTACT"


class UsCoContactNoteWritebackError(RuntimeError):
    """Raised when a US_CO contact note writeback fails. The message names only the
    step and category, never note text, IDs, names, page content or credentials,
    because handle_writeback logs it."""

    def __init__(
        self,
        *,
        step: UsCoContactNoteStep,
        category: UsCoContactNoteFailureCategory,
    ) -> None:
        """Builds the error.

        Args:
            step: The step that failed.
            category: What kind of failure it was.
        """
        super().__init__(
            f"US_CO contact note writeback failed at step [{step.value}] with "
            f"category [{category.value}]"
        )
        self.step = step
        self.category = category
