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
"""Tests for the US_CO Supervision Contact code enums."""
from unittest import TestCase

from recidiviz.case_triage.workflows.writeback.us_co_contact_codes import (
    UsCoEmploymentStatus,
)


class TestUsCoEmploymentStatus(TestCase):
    """Tests for UsCoEmploymentStatus."""

    def test_labels_match_the_screen_option_text(self) -> None:
        """The Supervision Contact screen's Employment Status options, as captured
        in training on 2026-11-16."""
        self.assertEqual(
            {
                "A": "Full Time Employment (> 30 hrs/wk)",
                "E": "Part Time Employment (<= 30 hrs/wk)",
                "H": "Homemaker",
                "J": "Attending School/GED Classes",
                "M": "Receiving Other Regular Income (disability, retirement)",
                "Q": "Receiving Need-Based Income(unemployment,OAP,Child Support)",
                "U": "Unemployed - Not Seeking",
                "V": "Unemployed - Seeking",
                "Z": "Unknown",
            },
            {status.value: status.label for status in UsCoEmploymentStatus},
        )
