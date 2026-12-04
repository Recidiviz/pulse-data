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
"""Determines which state's data the PG ticket diagnosis agent queries for a
ticket."""
import json
import logging

from recidiviz.common.constants.states import StateCode
from recidiviz.tools.claude_workflows.claude_agent import ClaudeClient
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_failure import (
    ForbiddenStateError,
    StateCodeUndeterminedError,
)

logger = logging.getLogger(__name__)

STATE_CODE_MODEL = "claude-haiku-5-5"

# States whose data we are never permitted to query.
FORBIDDEN_STATE_CODES = (StateCode.US_ME, StateCode.US_CA)

# TODO(#10703): Remove this alias once US_IX is merged back into US_ID.
# Tickets are labeled `Region: US_ID`, but all Idaho code and data live under
# US_IX. The inverse mapping (data -> display) lives in
# recidiviz/common/person_state_specific_data.py.
_TICKET_TO_DATA_STATE_CODE: dict[StateCode, StateCode] = {
    StateCode.US_ID: StateCode.US_IX
}

_REPORTED_STATE_CODE_KEY = "state_code"

_STATE_CODE_RESPONSE_SCHEMA = {
    "type": "object",
    "properties": {
        _REPORTED_STATE_CODE_KEY: {
            "anyOf": [
                {"type": "string", "enum": [s.value for s in StateCode]},
                {"type": "null"},
            ],
            "description": (
                "The state's US_XX code, or null if the ticket doesn't name "
                "exactly one state."
            ),
        },
    },
    "required": [_REPORTED_STATE_CODE_KEY],
    "additionalProperties": False,
}


def _infer_state_code_from_ticket(
    *, issue_title: str, issue_body: str, client: ClaudeClient
) -> StateCode:
    """Returns the state a model reads off the ticket's title and body.

    Raises StateCodeUndeterminedError when the ticket names no state or more
    than one, or when the model returns no answer.
    """
    response = client.messages.create(
        model=STATE_CODE_MODEL,
        max_tokens=1_000,
        system=(
            "You identify which US state a Product Growth bug ticket is about. "
            "Reporters usually put the state code in brackets in the title, "
            "like [US_ID], or fill in a 'State(s)' field in the body; they "
            "sometimes write the state's name instead. Report null if the "
            "ticket names no state or more than one; never guess."
        ),
        output_config={
            "effort": "low",
            "format": {"type": "json_schema", "schema": _STATE_CODE_RESPONSE_SCHEMA},
        },
        messages=[
            {
                "role": "user",
                "content": (
                    f"**Issue title:** {issue_title}\n\n**Issue body:**\n{issue_body}"
                ),
            }
        ],
    )
    if response.stop_reason != "end_turn":
        raise StateCodeUndeterminedError(
            f"The state-code model stopped with [{response.stop_reason}] "
            f"before answering."
        )
    response_text = next(
        block.text for block in response.content if block.type == "text"
    )
    reported_state_code = json.loads(response_text)[_REPORTED_STATE_CODE_KEY]
    if reported_state_code is None:
        raise StateCodeUndeterminedError(
            "The ticket has no single Region label, and its title and body "
            "don't name exactly one state."
        )
    state_code = StateCode(reported_state_code)
    logger.info("Model read state [%s] off the ticket", state_code.value)
    return state_code


def determine_state_code(
    *,
    labeled_state_code: StateCode | None,
    issue_title: str,
    issue_body: str,
    client: ClaudeClient,
) -> StateCode:
    """Returns the state whose data the agent should query for this ticket.

    Uses the ticket's Region label when there is one, and otherwise asks a model
    to read the state off the title and body. Idaho tickets come back as US_IX,
    where all Idaho code and data live.

    Raises StateCodeUndeterminedError when no single state can be found, and
    ForbiddenStateError for a state whose data we never query.
    """
    ticket_state_code = (
        labeled_state_code
        if labeled_state_code is not None
        else _infer_state_code_from_ticket(
            issue_title=issue_title,
            issue_body=issue_body,
            client=client,
        )
    )
    if ticket_state_code in FORBIDDEN_STATE_CODES:
        raise ForbiddenStateError(f"This ticket is for {ticket_state_code.value}.")
    return _TICKET_TO_DATA_STATE_CODE.get(ticket_state_code, ticket_state_code)
