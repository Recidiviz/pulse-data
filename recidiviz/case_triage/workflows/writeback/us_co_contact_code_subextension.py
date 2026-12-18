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
"""One eOMIS contact code, such as 008 Equipment, that Recidiviz adds to a
Colorado Supervision Contact (PPSS034B), with the values it fills in for the
code's own fields. eOMIS calls those fields the code's subextension.

eOMIS numbers the codes on a contact by slot, from 000, and names each code's
fields after its slot and code. For example, UsCoContactCodeSubextension.equipment
with status EQUIPMENT_CHECK_ALL_GOOD and location "Office", added in slot 001,
posts:

    SCRNEXTN_SUBEXTN_001_contactCodes_008_status_008=002
    SCRNEXTN_SUBEXTN_001_contactCodes_008_location_008=Office

alongside a hidden SCRNEXTN_SUBEXTN_001_contactCodes_008_revisionNumber that
eOMIS fills in, and the slot's code select, which eOMIS renames to
SCRNEXTN_SUBPARENT_001_contactCodes_008 once the code is added.
"""
import datetime
import re
from collections.abc import Iterable
from enum import Enum

import attr

from recidiviz.case_triage.workflows.writeback.us_co_eomis_text_formatting import (
    format_plain_text,
    format_rich_text,
)
from recidiviz.case_triage.workflows.writeback.us_co_supervision_contact_options import (
    UsCoContactCode,
    UsCoEmploymentVerificationType,
    UsCoEquipmentStatus,
)
from recidiviz.common import attr_validators

# The maxlength eOMIS sets on the Employer Name and Location text inputs.
EOMIS_CODE_TEXT_INPUT_MAX_LENGTH = 50
# eOMIS writes the slot in field names as three digits, such as the 001 in
# SCRNEXTN_SUBEXTN_001_contactCodes, so 999 is the highest slot a name can hold.
_MAX_SLOT = 999

_CODE_SELECT_FIELD_PREFIX = "SCRNEXTN_SUBPARENT"
_CODE_FIELD_PREFIX = "SCRNEXTN_SUBEXTN"
CONTACT_CODES_FIELD = "contactCodes"
# A code's field names as eOMIS's training form posts them. eOMIS ends some of
# them with the code (status_008) and leaves others bare (employerName), so each
# constant spells the name out in full.
REVISION_NUMBER_FIELD = "revisionNumber"
_VERIFICATION_TYPE_FIELD = "verificationType"
_EMPLOYER_NAME_FIELD = "employerName"
_INTERVIEW_NOTES_FIELD = "interviewNotes_301"
_BRIEF_SUMMARY_FIELD = "briefSummary_101"
_DATE_SERVED_FIELD = "dateServed_035"
_REASON_FIELD = "reason_035"
_STATUS_FIELD = "status_008"
_LOCATION_FIELD = "location_008"

# The suffix of the hidden copy of a date field that the add form's date picker
# reads, such as dateServed_035DATE. The detail page doesn't have it.
_DATE_PICKER_FIELD_SUFFIX = "DATE"
_DATE_FORMAT = "%m/%d/%Y"

# What the detail page's textarea holds for a rich-text field saved blank, as
# eOMIS training shows it. Text Recidiviz posts is always wrapped in <p>, so it
# can't be mistaken for this.
DETAIL_BLANK_RICH_TEXT = "None"

# The select of a slot that holds a code, such as
# SCRNEXTN_SUBPARENT_001_contactCodes_008. The anchors leave out the detail page's
# display copy, SCRNEXTN_SUBPARENT_001_contactCodes_008ReadOnly.
_ADDED_CODE_SELECT_RE = re.compile(
    rf"^{_CODE_SELECT_FIELD_PREFIX}_(\d{{3}})_{CONTACT_CODES_FIELD}_(\d{{3}})$"
)
# Any slot's code select, whether or not it holds a code.
_ANY_CODE_SELECT_RE = re.compile(
    rf"^{_CODE_SELECT_FIELD_PREFIX}_\d{{3}}_{CONTACT_CODES_FIELD}(?:_\d{{3}})?$"
)
# Code fields whose values are eOMIS codes or revision numbers. Every other code
# field holds text an officer wrote.
_CODE_FIELD_SAFE_TO_PRINT_RE = re.compile(
    rf"^{_CODE_FIELD_PREFIX}_\d{{3}}_{CONTACT_CODES_FIELD}_\d{{3}}_"
    rf"(?:{REVISION_NUMBER_FIELD}|{_VERIFICATION_TYPE_FIELD}|{_STATUS_FIELD})$"
)


def empty_code_select_field_name(slot: int) -> str:
    """Returns the name of the add form's code select for a slot that holds no
    code yet, such as SCRNEXTN_SUBPARENT_001_contactCodes."""
    return f"{_CODE_SELECT_FIELD_PREFIX}_{_slot_str(slot)}_{CONTACT_CODES_FIELD}"


def code_select_field_name(*, slot: int, code: UsCoContactCode) -> str:
    """Returns the name of the code select for a slot that holds code, such as
    SCRNEXTN_SUBPARENT_001_contactCodes_008."""
    return f"{empty_code_select_field_name(slot)}_{code.value}"


def code_field_name(*, slot: int, code: UsCoContactCode, field: str) -> str:
    """Returns the full name of one of code's fields in slot, such as
    SCRNEXTN_SUBEXTN_001_contactCodes_008_status_008 for field status_008."""
    return (
        f"{_CODE_FIELD_PREFIX}_{_slot_str(slot)}_{CONTACT_CODES_FIELD}_"
        f"{code.value}_{field}"
    )


def added_codes_by_slot(field_names: Iterable[str]) -> dict[int, str]:
    """Returns the code each slot holds, read from the names of the slots' code
    selects among field_names. For example, field names
    SCRNEXTN_SUBPARENT_000_contactCodes_043,
    SCRNEXTN_SUBPARENT_000_contactCodes_043ReadOnly and
    SCRNEXTN_SUBPARENT_001_contactCodes_008 give {0: "043", 1: "008"}."""
    codes_by_slot: dict[int, str] = {}
    for field_name in field_names:
        if match := _ADDED_CODE_SELECT_RE.match(field_name):
            codes_by_slot[int(match.group(1))] = match.group(2)
    return codes_by_slot


def is_contact_code_field_safe_to_print(field_name: str) -> bool:
    """Returns whether field_name is a contact code field whose value is an eOMIS
    code or revision number, never text an officer wrote: a code select, a
    revisionNumber, Verification Type (043) or Status (008)."""
    return bool(
        _ANY_CODE_SELECT_RE.match(field_name)
        or _CODE_FIELD_SAFE_TO_PRINT_RE.match(field_name)
    )


def _slot_str(slot: int) -> str:
    """Returns slot as eOMIS writes it in field names, three digits."""
    if not 0 <= slot <= _MAX_SLOT:
        raise ValueError(
            f"Expected a contact code slot from 0 to [{_MAX_SLOT}], found [{slot}]"
        )
    return f"{slot:03d}"


def _plain_text_or_blank(text: str | None) -> str:
    """Returns text formatted by format_plain_text, or an empty string if text is
    None."""
    return "" if text is None else format_plain_text(text)


def _rich_text_or_blank(text: str | None) -> str:
    """Returns text formatted by format_rich_text, or an empty string if text is
    None or only whitespace, since format_rich_text would turn blank text into a
    blank paragraph."""
    return "" if text is None or not text.strip() else format_rich_text(text)


class UsCoContactCodeFieldKind(Enum):
    """The kinds of field a contact code has, which decide how the add form posts
    the field and how the detail page shows it."""

    SELECT = "SELECT"
    """A select, posted as the chosen option's value. The detail page shows it as
    an input."""

    TEXT = "TEXT"
    """A plain-text input of at most EOMIS_CODE_TEXT_INPUT_MAX_LENGTH characters."""

    DATE = "DATE"
    """An MM/DD/YYYY input. The add form also posts it in a hidden copy for the
    date picker, which the detail page doesn't have."""

    RICH_TEXT = "RICH_TEXT"
    """A rich-text textarea. The detail page shows it as a textarea too, holding
    DETAIL_BLANK_RICH_TEXT when the field was saved blank."""


@attr.define(frozen=True, kw_only=True)
class UsCoContactCodeField:
    """One field of a contact code, with the value Recidiviz posts for it."""

    name: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The field's name after the slot and code, such as status_008."""

    kind: UsCoContactCodeFieldKind = attr.ib(
        validator=attr.validators.in_(UsCoContactCodeFieldKind)
    )
    """How the add form posts the field and the detail page shows it."""

    value: str = attr.ib(validator=attr_validators.is_str)
    """The value as posted, or an empty string to leave an optional field blank."""

    def __attrs_post_init__(self) -> None:
        if (
            self.kind is UsCoContactCodeFieldKind.TEXT
            and len(self.value) > EOMIS_CODE_TEXT_INPUT_MAX_LENGTH
        ):
            raise ValueError(
                f"Contact code field [{self.name}] has [{len(self.value)}] "
                f"characters; eOMIS allows at most "
                f"[{EOMIS_CODE_TEXT_INPUT_MAX_LENGTH}]."
            )


@attr.define(frozen=True, kw_only=True)
class UsCoContactCodeSubextension:
    """One eOMIS contact code, such as 008 Equipment, that Recidiviz adds to a
    Colorado Supervision Contact (PPSS034B), with the values it fills in for the
    code's own fields. eOMIS calls those fields the code's subextension.

    Build one with the classmethod named for the code, such as equipment, rather
    than the constructor. The classmethod formats the text the way eOMIS stores
    it."""

    code: UsCoContactCode = attr.ib(validator=attr.validators.in_(UsCoContactCode))
    """The contact code these fields belong to."""

    fields: list[UsCoContactCodeField] = attr.ib(
        validator=attr_validators.is_non_empty_list_of(UsCoContactCodeField)
    )
    """The code's fields, in the order the add form posts them."""

    def __attrs_post_init__(self) -> None:
        names = [field.name for field in self.fields]
        repeated = sorted({name for name in names if names.count(name) > 1})
        if repeated:
            raise ValueError(
                f"Contact code [{self.code.value}] has fields {repeated} more than "
                f"once"
            )

    @classmethod
    def employment_verification(
        cls,
        *,
        verification_type: UsCoEmploymentVerificationType | None,
        employer_name: str | None,
    ) -> "UsCoContactCodeSubextension":
        """Returns the fields of code 043 (Employment Verification). None leaves a
        field blank."""
        return cls(
            code=UsCoContactCode.EMPLOYMENT_VERIFICATION,
            fields=[
                UsCoContactCodeField(
                    name=_VERIFICATION_TYPE_FIELD,
                    kind=UsCoContactCodeFieldKind.SELECT,
                    value=verification_type.value if verification_type else "",
                ),
                UsCoContactCodeField(
                    name=_EMPLOYER_NAME_FIELD,
                    kind=UsCoContactCodeFieldKind.TEXT,
                    value=_plain_text_or_blank(employer_name),
                ),
            ],
        )

    @classmethod
    def motivational_interview(
        cls, *, interview_notes: str | None
    ) -> "UsCoContactCodeSubextension":
        """Returns the fields of code 301 (Motivational Interview). None or
        blank text leaves Interview Notes blank."""
        return cls(
            code=UsCoContactCode.MOTIVATIONAL_INTERVIEW,
            fields=[
                UsCoContactCodeField(
                    name=_INTERVIEW_NOTES_FIELD,
                    kind=UsCoContactCodeFieldKind.RICH_TEXT,
                    value=_rich_text_or_blank(interview_notes),
                ),
            ],
        )

    @classmethod
    def verbal_review_of_rules(
        cls, *, brief_summary: str | None
    ) -> "UsCoContactCodeSubextension":
        """Returns the fields of code 101 (Verbal Review of Rules). None or
        blank text leaves Brief Summary blank."""
        return cls(
            code=UsCoContactCode.VERBAL_REVIEW_OF_RULES,
            fields=[
                UsCoContactCodeField(
                    name=_BRIEF_SUMMARY_FIELD,
                    kind=UsCoContactCodeFieldKind.RICH_TEXT,
                    value=_rich_text_or_blank(brief_summary),
                ),
            ],
        )

    @classmethod
    def directive_lawful_order(
        cls, *, date_served: datetime.date, reason: str | None
    ) -> "UsCoContactCodeSubextension":
        """Returns the fields of code 035 (Directive/Lawful Order). eOMIS requires
        Date Served; None or blank text leaves Reason blank."""
        return cls(
            code=UsCoContactCode.DIRECTIVE_LAWFUL_ORDER,
            fields=[
                UsCoContactCodeField(
                    name=_DATE_SERVED_FIELD,
                    kind=UsCoContactCodeFieldKind.DATE,
                    value=date_served.strftime(_DATE_FORMAT),
                ),
                UsCoContactCodeField(
                    name=_REASON_FIELD,
                    kind=UsCoContactCodeFieldKind.RICH_TEXT,
                    value=_rich_text_or_blank(reason),
                ),
            ],
        )

    @classmethod
    def equipment(
        cls, *, status: UsCoEquipmentStatus, location: str | None
    ) -> "UsCoContactCodeSubextension":
        """Returns the fields of code 008 (Equipment). eOMIS requires Status; None
        leaves Location blank."""
        return cls(
            code=UsCoContactCode.EQUIPMENT,
            fields=[
                UsCoContactCodeField(
                    name=_STATUS_FIELD,
                    kind=UsCoContactCodeFieldKind.SELECT,
                    value=status.value,
                ),
                UsCoContactCodeField(
                    name=_LOCATION_FIELD,
                    kind=UsCoContactCodeFieldKind.TEXT,
                    value=_plain_text_or_blank(location),
                ),
            ],
        )

    def form_values(self, slot: int) -> dict[str, str]:
        """Returns the add form fields this code sets in slot, as posted, with
        blank optional fields posted empty."""
        values: dict[str, str] = {}
        for field in self.fields:
            values[self._field_name(slot, field.name)] = field.value
            if field.kind is UsCoContactCodeFieldKind.DATE:
                picker_name = field.name + _DATE_PICKER_FIELD_SUFFIX
                values[self._field_name(slot, picker_name)] = field.value
        return values

    def select_values(self, slot: int) -> dict[str, str]:
        """Returns the selects this code sets in slot, mapped to the option value
        posted. Blank optional selects are left out."""
        return {
            self._field_name(slot, field.name): field.value
            for field in self.fields
            if field.kind is UsCoContactCodeFieldKind.SELECT and field.value
        }

    def detail_input_values(self, slot: int) -> dict[str, str]:
        """Returns the inputs the contact's detail page holds for this code in
        slot, mapped to the values saved."""
        return {
            self._field_name(slot, field.name): field.value
            for field in self.fields
            if field.kind is not UsCoContactCodeFieldKind.RICH_TEXT
        }

    def detail_textarea_values(self, slot: int) -> dict[str, str]:
        """Returns the textareas the contact's detail page holds for this code in
        slot, mapped to the rich text saved, or DETAIL_BLANK_RICH_TEXT for a field
        left blank."""
        return {
            self._field_name(slot, field.name): field.value or DETAIL_BLANK_RICH_TEXT
            for field in self.fields
            if field.kind is UsCoContactCodeFieldKind.RICH_TEXT
        }

    def _field_name(self, slot: int, field_name: str) -> str:
        return code_field_name(slot=slot, code=self.code, field=field_name)
