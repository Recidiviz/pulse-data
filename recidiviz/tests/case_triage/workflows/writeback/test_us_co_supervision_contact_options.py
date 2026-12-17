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
"""Tests for the US_CO Supervision Contact option enums."""
from unittest import TestCase

from recidiviz.case_triage.workflows.writeback.us_co_supervision_contact_options import (
    UsCoContactCode,
    UsCoEmploymentStatus,
    UsCoEmploymentVerificationType,
    UsCoEquipmentStatus,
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


class TestUsCoContactCode(TestCase):
    """Tests for UsCoContactCode."""

    def test_labels_match_the_screen_option_text(self) -> None:
        self.assertEqual(
            {
                "035": "035-DIRECTIVE/LAWFUL ORDER",
                "043": "043-EMPLOYMENT VERIFICATION",
                "008": "008-EQUIPMENT",
                "301": "301-MOTIVATIONAL INTERVIEW",
                "101": "101-VERBAL REVIEW OF RULES",
            },
            {code.value: code.label for code in UsCoContactCode},
        )


class TestUsCoEmploymentVerificationType(TestCase):
    """Tests for UsCoEmploymentVerificationType."""

    def test_labels_match_the_screen_option_text(self) -> None:
        self.assertEqual(
            {
                "1": "CFTF at Job Site",
                "2": "CPC with Employer",
                "3": "OFTF at Job Site",
                "4": "Pay Check Stub",
                "5": "Still Unemployed",
                "6": "Other",
            },
            {
                verification_type.value: verification_type.label
                for verification_type in UsCoEmploymentVerificationType
            },
        )


class TestUsCoEquipmentStatus(TestCase):
    """Tests for UsCoEquipmentStatus."""

    def test_labels_match_the_screen_option_text(self) -> None:
        self.assertEqual(
            {
                "001": "Box Bad",
                "002": "Equipment Check - All Good",
                "003": "Equipment Pickup",
                "004": "GPS Pack Bad",
                "005": "Strap Bad",
            },
            {status.value: status.label for status in UsCoEquipmentStatus},
        )
