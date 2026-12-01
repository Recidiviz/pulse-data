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
"""The insert_contact_note request body type, and the states it accepts."""
from typing import Annotated, Union, get_args

from pydantic import Discriminator

from recidiviz.case_triage.workflows.writeback.us_az_contact_note import (
    UsAzContactNoteRequestData,
)
from recidiviz.case_triage.workflows.writeback.us_co_contact_note import (
    UsCoContactNoteRequestData,
)
from recidiviz.case_triage.workflows.writeback.us_tn_contact_note import (
    UsTnContactNoteRequestData,
)
from recidiviz.common.constants.states import StateCode

# Each state with a contact note writeback executor has one member here. The
# insert_contact_note route parses its body with this type and accepts requests
# for these states only.
ContactNoteRequest = Annotated[
    Union[
        UsAzContactNoteRequestData,
        UsCoContactNoteRequestData,
        UsTnContactNoteRequestData,
    ],
    Discriminator("state_code"),
]


def _get_contact_note_writeback_state_codes() -> frozenset[StateCode]:
    """Returns the state code of each ContactNoteRequest member, read from its
    state_code Literal annotation."""
    request_types = get_args(get_args(ContactNoteRequest)[0])
    return frozenset(
        StateCode(get_args(request_type.model_fields["state_code"].annotation)[0])
        for request_type in request_types
    )


CONTACT_NOTE_WRITEBACK_STATE_CODES = _get_contact_note_writeback_state_codes()
