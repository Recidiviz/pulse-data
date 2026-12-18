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
"""Tests for UsCoContactCodeSubextension."""
import datetime
from unittest import TestCase

from recidiviz.case_triage.workflows.writeback.us_co_contact_code_subextension import (
    UsCoContactCodeField,
    UsCoContactCodeFieldKind,
    UsCoContactCodeSubextension,
    added_codes_by_slot,
    code_field_name,
    code_select_field_name,
    empty_code_select_field_name,
)
from recidiviz.case_triage.workflows.writeback.us_co_supervision_contact_options import (
    UsCoContactCode,
    UsCoEmploymentVerificationType,
    UsCoEquipmentStatus,
)


class TestContactCodeFieldNames(TestCase):
    """Tests for the contact code field name helpers."""

    def test_empty_code_select_field_name(self) -> None:
        self.assertEqual(
            "SCRNEXTN_SUBPARENT_004_contactCodes", empty_code_select_field_name(4)
        )

    def test_code_select_field_name(self) -> None:
        self.assertEqual(
            "SCRNEXTN_SUBPARENT_000_contactCodes_043",
            code_select_field_name(
                slot=0, code=UsCoContactCode.EMPLOYMENT_VERIFICATION
            ),
        )

    def test_code_field_name(self) -> None:
        self.assertEqual(
            "SCRNEXTN_SUBEXTN_012_contactCodes_008_revisionNumber",
            code_field_name(
                slot=12, code=UsCoContactCode.EQUIPMENT, field="revisionNumber"
            ),
        )

    def test_added_codes_by_slot_skips_display_copies_and_empty_slots(self) -> None:
        self.assertEqual(
            {0: "043", 1: "008"},
            added_codes_by_slot(
                [
                    "SCRNEXTN_SUBPARENT_000_contactCodes_043ReadOnly",
                    "SCRNEXTN_SUBPARENT_000_contactCodes_043",
                    "SCRNEXTN_SUBEXTN_000_contactCodes_043_verificationType",
                    "SCRNEXTN_SUBPARENT_001_contactCodes_008",
                    "SCRNEXTN_SUBPARENT_002_contactCodes",
                    "contactType",
                ]
            ),
        )

    def test_slot_past_three_digits_is_refused(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Expected a contact code slot from 0 to \[999\], found \[1000\]$",
        ):
            empty_code_select_field_name(1000)

    def test_negative_slot_is_refused(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Expected a contact code slot from 0 to \[999\], found \[-1\]$",
        ):
            empty_code_select_field_name(-1)


class TestUsCoContactCodeSubextensionBuilders(TestCase):
    """Tests for the UsCoContactCodeSubextension classmethod named for each code."""

    def test_employment_verification(self) -> None:
        self.assertEqual(
            UsCoContactCodeSubextension(
                code=UsCoContactCode.EMPLOYMENT_VERIFICATION,
                fields=[
                    UsCoContactCodeField(
                        name="verificationType",
                        kind=UsCoContactCodeFieldKind.SELECT,
                        value="6",
                    ),
                    UsCoContactCodeField(
                        name="employerName",
                        kind=UsCoContactCodeFieldKind.TEXT,
                        value="Cafe Rene & Sons",
                    ),
                ],
            ),
            UsCoContactCodeSubextension.employment_verification(
                verification_type=UsCoEmploymentVerificationType.OTHER,
                employer_name=" Café René\n& Sons ",
            ),
        )

    def test_employment_verification_left_blank(self) -> None:
        self.assertEqual(
            UsCoContactCodeSubextension(
                code=UsCoContactCode.EMPLOYMENT_VERIFICATION,
                fields=[
                    UsCoContactCodeField(
                        name="verificationType",
                        kind=UsCoContactCodeFieldKind.SELECT,
                        value="",
                    ),
                    UsCoContactCodeField(
                        name="employerName",
                        kind=UsCoContactCodeFieldKind.TEXT,
                        value="",
                    ),
                ],
            ),
            UsCoContactCodeSubextension.employment_verification(
                verification_type=None, employer_name=None
            ),
        )

    def test_motivational_interview(self) -> None:
        self.assertEqual(
            UsCoContactCodeSubextension(
                code=UsCoContactCode.MOTIVATIONAL_INTERVIEW,
                fields=[
                    UsCoContactCodeField(
                        name="interviewNotes_301",
                        kind=UsCoContactCodeFieldKind.RICH_TEXT,
                        value="<p>Discussed goals &amp; work.</p><p><br></p>"
                        "<p>Next: housing.</p>",
                    ),
                ],
            ),
            UsCoContactCodeSubextension.motivational_interview(
                interview_notes="Discussed goals & work.\n\nNext: housing.\n"
            ),
        )

    def test_verbal_review_of_rules_left_blank(self) -> None:
        self.assertEqual(
            UsCoContactCodeSubextension(
                code=UsCoContactCode.VERBAL_REVIEW_OF_RULES,
                fields=[
                    UsCoContactCodeField(
                        name="briefSummary_101",
                        kind=UsCoContactCodeFieldKind.RICH_TEXT,
                        value="",
                    ),
                ],
            ),
            UsCoContactCodeSubextension.verbal_review_of_rules(brief_summary=None),
        )

    def test_whitespace_only_rich_text_is_left_blank(self) -> None:
        self.assertEqual(
            UsCoContactCodeSubextension(
                code=UsCoContactCode.MOTIVATIONAL_INTERVIEW,
                fields=[
                    UsCoContactCodeField(
                        name="interviewNotes_301",
                        kind=UsCoContactCodeFieldKind.RICH_TEXT,
                        value="",
                    ),
                ],
            ),
            UsCoContactCodeSubextension.motivational_interview(
                interview_notes=" \n\t\N{PARAGRAPH SEPARATOR}\n "
            ),
        )

    def test_directive_lawful_order(self) -> None:
        self.assertEqual(
            UsCoContactCodeSubextension(
                code=UsCoContactCode.DIRECTIVE_LAWFUL_ORDER,
                fields=[
                    UsCoContactCodeField(
                        name="dateServed_035",
                        kind=UsCoContactCodeFieldKind.DATE,
                        value="01/05/2026",
                    ),
                    UsCoContactCodeField(
                        name="reason_035",
                        kind=UsCoContactCodeFieldKind.RICH_TEXT,
                        value="<p>Report to the office &lt;weekly&gt;.</p>",
                    ),
                ],
            ),
            UsCoContactCodeSubextension.directive_lawful_order(
                date_served=datetime.date(2026, 1, 5),
                reason=" Report to the office <weekly>. ",
            ),
        )

    def test_equipment(self) -> None:
        self.assertEqual(
            UsCoContactCodeSubextension(
                code=UsCoContactCode.EQUIPMENT,
                fields=[
                    UsCoContactCodeField(
                        name="status_008",
                        kind=UsCoContactCodeFieldKind.SELECT,
                        value="003",
                    ),
                    UsCoContactCodeField(
                        name="location_008",
                        kind=UsCoContactCodeFieldKind.TEXT,
                        value="Front desk - Pueblo",
                    ),
                ],
            ),
            UsCoContactCodeSubextension.equipment(
                status=UsCoEquipmentStatus.EQUIPMENT_PICKUP,
                location="Front desk – Pueblo",
            ),
        )


class TestUsCoContactCodeSubextensionValues(TestCase):
    """Tests for the field values UsCoContactCodeSubextension gives for a slot."""

    def test_select_and_text_at_slot_0(self) -> None:
        fields = UsCoContactCodeSubextension(
            code=UsCoContactCode.EQUIPMENT,
            fields=[
                UsCoContactCodeField(
                    name="status_008", kind=UsCoContactCodeFieldKind.SELECT, value="002"
                ),
                UsCoContactCodeField(
                    name="location_008",
                    kind=UsCoContactCodeFieldKind.TEXT,
                    value="Office",
                ),
            ],
        )
        self.assertEqual(
            {
                "SCRNEXTN_SUBEXTN_000_contactCodes_008_status_008": "002",
                "SCRNEXTN_SUBEXTN_000_contactCodes_008_location_008": "Office",
            },
            fields.form_values(0),
        )
        self.assertEqual(
            {"SCRNEXTN_SUBEXTN_000_contactCodes_008_status_008": "002"},
            fields.select_values(0),
        )
        self.assertEqual(
            {
                "SCRNEXTN_SUBEXTN_000_contactCodes_008_status_008": "002",
                "SCRNEXTN_SUBEXTN_000_contactCodes_008_location_008": "Office",
            },
            fields.detail_input_values(0),
        )
        self.assertEqual({}, fields.detail_textarea_values(0))

    def test_blank_select_is_posted_empty_but_not_checked(self) -> None:
        fields = UsCoContactCodeSubextension(
            code=UsCoContactCode.EMPLOYMENT_VERIFICATION,
            fields=[
                UsCoContactCodeField(
                    name="verificationType",
                    kind=UsCoContactCodeFieldKind.SELECT,
                    value="",
                ),
            ],
        )
        self.assertEqual(
            {"SCRNEXTN_SUBEXTN_003_contactCodes_043_verificationType": ""},
            fields.form_values(3),
        )
        self.assertEqual({}, fields.select_values(3))

    def test_date_and_rich_text_at_slot_3(self) -> None:
        fields = UsCoContactCodeSubextension(
            code=UsCoContactCode.DIRECTIVE_LAWFUL_ORDER,
            fields=[
                UsCoContactCodeField(
                    name="dateServed_035",
                    kind=UsCoContactCodeFieldKind.DATE,
                    value="12/10/2026",
                ),
                UsCoContactCodeField(
                    name="reason_035",
                    kind=UsCoContactCodeFieldKind.RICH_TEXT,
                    value="<p>Report weekly.</p>",
                ),
            ],
        )
        self.assertEqual(
            {
                "SCRNEXTN_SUBEXTN_003_contactCodes_035_dateServed_035": "12/10/2026",
                "SCRNEXTN_SUBEXTN_003_contactCodes_035_dateServed_035DATE": (
                    "12/10/2026"
                ),
                "SCRNEXTN_SUBEXTN_003_contactCodes_035_reason_035": (
                    "<p>Report weekly.</p>"
                ),
            },
            fields.form_values(3),
        )
        self.assertEqual({}, fields.select_values(3))
        self.assertEqual(
            {"SCRNEXTN_SUBEXTN_003_contactCodes_035_dateServed_035": "12/10/2026"},
            fields.detail_input_values(3),
        )
        self.assertEqual(
            {
                "SCRNEXTN_SUBEXTN_003_contactCodes_035_reason_035": "<p>Report weekly.</p>"
            },
            fields.detail_textarea_values(3),
        )

    def test_blank_rich_text_reads_back_as_none(self) -> None:
        self.assertEqual(
            {"SCRNEXTN_SUBEXTN_002_contactCodes_101_briefSummary_101": "None"},
            UsCoContactCodeSubextension.verbal_review_of_rules(
                brief_summary=None
            ).detail_textarea_values(2),
        )

    def test_empty_rich_text_is_posted_empty_and_reads_back_as_none(self) -> None:
        fields = UsCoContactCodeSubextension.verbal_review_of_rules(brief_summary="")
        self.assertEqual(
            {"SCRNEXTN_SUBEXTN_002_contactCodes_101_briefSummary_101": ""},
            fields.form_values(2),
        )
        self.assertEqual(
            {"SCRNEXTN_SUBEXTN_002_contactCodes_101_briefSummary_101": "None"},
            fields.detail_textarea_values(2),
        )

    def test_text_longer_than_the_input_allows_is_refused(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Contact code field \[location_008\] has \[51\] characters; eOMIS "
            r"allows at most \[50\]\.$",
        ):
            UsCoContactCodeSubextension.equipment(
                status=UsCoEquipmentStatus.BOX_BAD, location="B" * 51
            )

    def test_repeated_field_is_refused(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Contact code \[008\] has fields \['status_008'\] more than once$",
        ):
            UsCoContactCodeSubextension(
                code=UsCoContactCode.EQUIPMENT,
                fields=[
                    UsCoContactCodeField(
                        name="status_008",
                        kind=UsCoContactCodeFieldKind.SELECT,
                        value="002",
                    ),
                    UsCoContactCodeField(
                        name="status_008",
                        kind=UsCoContactCodeFieldKind.SELECT,
                        value="003",
                    ),
                ],
            )
