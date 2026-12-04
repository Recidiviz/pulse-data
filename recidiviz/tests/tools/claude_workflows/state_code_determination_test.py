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
"""Tests for pg_ticket_diagnosis/state_code_determination.py."""
import json
import unittest
from unittest import mock

from recidiviz.common.constants.states import StateCode
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_failure import (
    ForbiddenStateError,
    StateCodeUndeterminedError,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.state_code_determination import (
    determine_state_code,
)

_ISSUE_BODY = "#### What is the issue?\n\nThe task never cleared."


def mock_client_reporting(
    reported_state_code: str | None, *, stop_reason: str = "end_turn"
) -> mock.MagicMock:
    """Returns a Claude client stub whose model reports reported_state_code."""
    text_block = mock.MagicMock(
        type="text", text=json.dumps({"state_code": reported_state_code})
    )
    mock_client = mock.MagicMock()
    mock_client.messages.create.return_value = mock.MagicMock(
        content=[text_block], stop_reason=stop_reason
    )
    return mock_client


class TestDetermineStateCode(unittest.TestCase):
    """Tests determine_state_code, which settles the ticket's state before the agent runs."""

    def _determine(
        self,
        labeled_state_code: StateCode | None,
        mock_client: mock.MagicMock,
    ) -> StateCode:
        return determine_state_code(
            labeled_state_code=labeled_state_code,
            issue_title="[US_PO] Client missing from caseload",
            issue_body=_ISSUE_BODY,
            client=mock_client,
        )

    def test_region_label_wins_without_asking_the_model(self) -> None:
        # On issue #99565 the title read [US_PO] (the officer's role typed into
        # the state bracket), but the Region label had the right state.
        mock_client = mock_client_reporting("US_TX")
        self.assertEqual(StateCode.US_TX, self._determine(StateCode.US_TX, mock_client))
        mock_client.messages.create.assert_not_called()

    def test_idaho_label_maps_to_us_ix(self) -> None:
        self.assertEqual(
            StateCode.US_IX,
            self._determine(StateCode.US_ID, mock_client_reporting(None)),
        )

    def test_forbidden_label_raises(self) -> None:
        with self.assertRaisesRegex(ForbiddenStateError, "US_ME"):
            self._determine(StateCode.US_ME, mock_client_reporting(None))

    def test_asks_the_model_when_there_is_no_label(self) -> None:
        mock_client = mock_client_reporting("US_TX")
        self.assertEqual(StateCode.US_TX, self._determine(None, mock_client))
        mock_client.messages.create.assert_called_once()

    def test_idaho_model_answer_maps_to_us_ix(self) -> None:
        self.assertEqual(
            StateCode.US_IX, self._determine(None, mock_client_reporting("US_ID"))
        )

    def test_forbidden_model_answer_raises(self) -> None:
        with self.assertRaisesRegex(ForbiddenStateError, "US_CA"):
            self._determine(None, mock_client_reporting("US_CA"))

    def test_model_finding_no_state_raises(self) -> None:
        with self.assertRaises(StateCodeUndeterminedError):
            self._determine(None, mock_client_reporting(None))

    def test_model_stopping_before_answering_raises(self) -> None:
        with self.assertRaisesRegex(StateCodeUndeterminedError, r"\[max_tokens\]"):
            self._determine(None, mock_client_reporting(None, stop_reason="max_tokens"))
