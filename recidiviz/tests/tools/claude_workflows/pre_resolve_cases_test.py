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
"""Runs the PG diagnosis bot's PII steps, which run before the agent, on the
synthetic tickets in pre_resolve_cases.yaml.

Each case copies the structure of a past ticket: how its PII doc and ticket
body are laid out, how the reporter wrote each ID and email, and how those
values are stored in normalized_state. The names, emails, and numbers are made
up. The PII docs are replaced by fakes that answer from the case, and the case's
people and staff are loaded into the BigQuery emulator, so pre-resolve runs its
real SQL.

For each case it checks that pre-resolve finds exactly the expected clients and
staff, that the names scrub removes every identifier and name of theirs that
the PII doc contains, and that the scrub keeps the location names the PII doc
contains.
"""
import datetime
import os
import re
import unittest
from unittest import mock

import attr

import recidiviz
from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_utils import schema_field_for_type
from recidiviz.case_triage.edovo.external_id_matching import (
    PERSON_EXTERNAL_ID_ADDRESS,
    strip_leading_zeros,
)
from recidiviz.common import attr_validators
from recidiviz.common.constants.states import StateCode
from recidiviz.github.github_issue import GithubIssue
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis import (
    pii_doc_fetching,
    pii_identifier_resolution,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis import (
    run_pg_ticket_diagnosis as bot,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.diagnosis_context import (
    DiagnosisContext,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_identifier_resolution import (
    ResolvedPiiIdentifiers,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.pii_scrubbing import (
    PII_REDACTION_MARKER,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.runtime_config import (
    RuntimeConfig,
    default_prompts_dir,
)
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.system_prompt import (
    build_system_prompt,
)
from recidiviz.utils.yaml_dict import YAMLDict

_MODULE = bot.__name__
_CASES_PATH = os.path.join(os.path.dirname(__file__), "pre_resolve_cases.yaml")
_REPO_PATH = os.path.dirname(os.path.dirname(recidiviz.__file__))

_NAME_PIECE_REGEX = re.compile(r"[A-Za-z]{2,}")
_LOCATION_WORD_REGEX = re.compile(r"[A-Za-z]{4,}")


@attr.define(frozen=True, kw_only=True)
class FakePerson:
    """A client as normalized_state stores them."""

    person_id: int = attr.ib(validator=attr_validators.is_int)
    full_name: str = attr.ib(validator=attr_validators.is_str)
    # (external_id, id_type) pairs.
    external_ids: list[tuple[str, str]] = attr.ib(
        validator=attr_validators.is_list_of(tuple)
    )

    @classmethod
    def from_yaml_dict(cls, person_dict: YAMLDict) -> "FakePerson":
        return cls(
            person_id=person_dict.pop("person_id", int),
            full_name=person_dict.pop("full_name", str),
            external_ids=[
                (e.pop("external_id", str), e.pop("id_type", str))
                for e in person_dict.pop_dicts("external_ids")
            ],
        )


@attr.define(frozen=True, kw_only=True)
class FakeStaff:
    """A staff member as normalized_state stores them."""

    staff_id: int = attr.ib(validator=attr_validators.is_int)
    full_name: str = attr.ib(validator=attr_validators.is_str)
    email: str | None = attr.ib(validator=attr_validators.is_opt_str)
    external_ids: list[str] = attr.ib(validator=attr_validators.is_list_of(str))

    @classmethod
    def from_yaml_dict(cls, staff_dict: YAMLDict) -> "FakeStaff":
        return cls(
            staff_id=staff_dict.pop("staff_id", int),
            full_name=staff_dict.pop("full_name", str),
            email=staff_dict.pop_optional("email", str),
            external_ids=staff_dict.pop_list("external_ids", str),
        )


@attr.define(frozen=True, kw_only=True)
class PreResolveCase:
    """A synthetic ticket, its PII docs, the people BigQuery holds for it, and
    the people pre-resolve should find."""

    issue_number: int = attr.ib(validator=attr_validators.is_positive_int)
    state_code: StateCode = attr.ib(validator=attr.validators.instance_of(StateCode))
    # The kind of ticket the case covers, such as "staff_only". No two cases
    # share one.
    case_type: str = attr.ib(validator=attr_validators.is_non_empty_str)
    linear_id: str | None = attr.ib(validator=attr_validators.is_opt_str)
    ticket_title: str = attr.ib(validator=attr_validators.is_str)
    ticket_body: str = attr.ib(validator=attr_validators.is_str)
    # Empty when the ticket has no doc of that kind.
    ticket_pii_doc_text: str = attr.ib(validator=attr_validators.is_str)
    shared_pii_doc_text: str = attr.ib(validator=attr_validators.is_str)
    # The state's location name words that the ticket or its PII docs contain.
    location_words: list[str] = attr.ib(validator=attr_validators.is_list_of(str))
    # Made-up stand-ins for the past ticket's name pieces that were also words
    # in the bot's prompt or the state's location names, which the scrub keeps.
    extra_public_words: list[str] = attr.ib(validator=attr_validators.is_list_of(str))
    # Everyone the fake BigQuery holds, including unrelated people whose IDs
    # equal a value in the PII doc that pre-resolve must skip.
    people: list[FakePerson] = attr.ib(validator=attr_validators.is_list_of(FakePerson))
    staff: list[FakeStaff] = attr.ib(validator=attr_validators.is_list_of(FakeStaff))
    expected_person_ids: set[int] = attr.ib(validator=attr_validators.is_set_of(int))
    expected_staff_ids: set[int] = attr.ib(validator=attr_validators.is_set_of(int))

    @classmethod
    def from_yaml_dict(cls, case_dict: YAMLDict) -> "PreResolveCase":
        """Returns the case read from one entry of pre_resolve_cases.yaml."""
        issue_number = case_dict.pop("issue_number", int)
        # Free text for the reader of the YAML file.
        case_dict.pop("note", str)
        case = cls(
            issue_number=issue_number,
            state_code=StateCode(case_dict.pop("state_code", str)),
            case_type=case_dict.pop("type", str),
            linear_id=case_dict.pop_optional("linear_id", str),
            ticket_title=case_dict.pop("ticket_title", str),
            ticket_body=case_dict.pop("ticket_body", str),
            ticket_pii_doc_text=case_dict.pop_optional("ticket_pii_doc_text", str)
            or "",
            shared_pii_doc_text=case_dict.pop_optional("shared_pii_doc_text", str)
            or "",
            location_words=case_dict.pop_list("location_words", str),
            extra_public_words=case_dict.pop_list_optional("extra_public_words", str)
            or [],
            people=[
                FakePerson.from_yaml_dict(d)
                for d in case_dict.pop_dicts_optional("people") or []
            ],
            staff=[
                FakeStaff.from_yaml_dict(d)
                for d in case_dict.pop_dicts_optional("staff") or []
            ],
            expected_person_ids=set(case_dict.pop_list("expected_person_ids", int)),
            expected_staff_ids=set(case_dict.pop_list("expected_staff_ids", int)),
        )
        if case_dict:
            raise ValueError(
                f"Found unexpected keys for issue [{issue_number}] in {_CASES_PATH}: "
                f"{repr(case_dict.get())}"
            )
        return case

    @property
    def expected_people(self) -> list[FakePerson]:
        return [p for p in self.people if p.person_id in self.expected_person_ids]

    @property
    def expected_staff(self) -> list[FakeStaff]:
        return [s for s in self.staff if s.staff_id in self.expected_staff_ids]

    @property
    def identifiers(self) -> set[str]:
        """Every external ID and email BigQuery holds for the people pre-resolve
        should find."""
        values = {eid for p in self.expected_people for eid, _ in p.external_ids}
        for s in self.expected_staff:
            values.update(s.external_ids)
            if s.email:
                values.add(s.email)
        return values

    @property
    def name_pieces(self) -> set[str]:
        """Every name piece of the people pre-resolve should find."""
        return {
            piece
            for full_name in [p.full_name for p in self.expected_people]
            + [s.full_name for s in self.expected_staff]
            for piece in _NAME_PIECE_REGEX.findall(full_name)
        }


def load_cases() -> list[PreResolveCase]:
    cases_yaml = YAMLDict.from_path(_CASES_PATH)
    cases = [PreResolveCase.from_yaml_dict(d) for d in cases_yaml.pop_dicts("cases")]
    if cases_yaml:
        raise ValueError(
            f"Found unexpected top-level keys in {_CASES_PATH}: "
            f"{repr(cases_yaml.get())}"
        )
    return cases


def _appears_as_word(value: str, text: str) -> bool:
    return bool(
        re.search(
            rf"(?<![A-Za-z0-9]){re.escape(value)}(?![A-Za-z0-9])", text, flags=re.I
        )
    )


class PreResolveCasesTest(BigQueryEmulatorTestCase):
    """Runs the bot's PII steps on every case in pre_resolve_cases.yaml."""

    def setUp(self) -> None:
        super().setUp()
        self.create_mock_table(
            address=PERSON_EXTERNAL_ID_ADDRESS,
            schema=[
                schema_field_for_type("state_code", str),
                schema_field_for_type("person_id", int),
                schema_field_for_type("external_id", str),
                schema_field_for_type("id_type", str),
            ],
        )
        self.create_mock_table(
            address=pii_identifier_resolution.STATE_STAFF_ADDRESS,
            schema=[
                schema_field_for_type("state_code", str),
                schema_field_for_type("staff_id", int),
                schema_field_for_type("email", str),
            ],
        )
        self.create_mock_table(
            address=pii_identifier_resolution.STATE_STAFF_EXTERNAL_ID_ADDRESS,
            schema=[
                schema_field_for_type("state_code", str),
                schema_field_for_type("staff_id", int),
                schema_field_for_type("external_id", str),
            ],
        )

    def _load_rows_replacing_existing(
        self, address: BigQueryAddress, rows: list[dict[str, str | int | None]]
    ) -> None:
        self.bq_client.delete_from_table_async(address).result()
        if rows:
            self.load_rows_into_table(address, rows)

    def _load_case_into_emulator(self, case: PreResolveCase) -> None:
        """Replaces the emulator's normalized_state rows with the case's people
        and staff."""
        state_code = case.state_code.value
        self._load_rows_replacing_existing(
            PERSON_EXTERNAL_ID_ADDRESS,
            [
                {
                    "state_code": state_code,
                    "person_id": p.person_id,
                    "external_id": external_id,
                    "id_type": id_type,
                }
                for p in case.people
                for external_id, id_type in p.external_ids
            ],
        )
        self._load_rows_replacing_existing(
            pii_identifier_resolution.STATE_STAFF_ADDRESS,
            [
                {"state_code": state_code, "staff_id": s.staff_id, "email": s.email}
                for s in case.staff
            ],
        )
        self._load_rows_replacing_existing(
            pii_identifier_resolution.STATE_STAFF_EXTERNAL_ID_ADDRESS,
            [
                {
                    "state_code": state_code,
                    "staff_id": s.staff_id,
                    "external_id": external_id,
                }
                for s in case.staff
                for external_id in s.external_ids
            ],
        )

    def _run_pii_steps(
        self, case: PreResolveCase
    ) -> tuple[str, ResolvedPiiIdentifiers, DiagnosisContext]:
        """Returns the PII text, the people pre-resolve found, and the run's
        context, from running the bot's PII steps on the case."""
        self._load_case_into_emulator(case)
        issue = GithubIssue(repo="Recidiviz/pulse-data", number=case.issue_number)
        config = RuntimeConfig(
            gcp_project=self.project_id,
            bq_project=self.project_id,
            repo_path=_REPO_PATH,
            build_id="pre_resolve_cases_test",
            sa_email="test@example.com",
            prompts_dir=default_prompts_dir(_REPO_PATH),
            labeled_state_code=case.state_code,
        )
        ctx = DiagnosisContext()
        with mock.patch.object(
            ctx, "get_bq_client", return_value=self.bq_client.client
        ), mock.patch(
            f"{pii_doc_fetching.__name__}._fetch_ticket_pii_doc",
            return_value=case.ticket_pii_doc_text,
        ), mock.patch(
            f"{pii_doc_fetching.__name__}._fetch_shared_pii_doc_section",
            return_value=case.shared_pii_doc_text,
        ), mock.patch(
            f"{_MODULE}.fetch_location_names_text",
            return_value=" ".join(case.location_words),
        ):
            pii_text, resolved = bot.read_and_resolve_pii(
                issue=issue,
                # An empty product area list loads every area's prompt, which
                # keeps at least the words any real run would keep.
                public_texts=[
                    build_system_prompt(config, case.state_code, []),
                    bot.build_ticket_text(
                        issue=issue,
                        state_code=case.state_code,
                        issue_title=case.ticket_title,
                        issue_body=case.ticket_body,
                        issue_filed_date=datetime.date(2026, 10, 19),
                    ),
                    " ".join(case.extra_public_words),
                ],
                linear_id=case.linear_id,
                pii_doc_id="fake-pii-doc-id" if case.ticket_pii_doc_text else None,
                state_code=case.state_code,
                bq_project=self.project_id,
                sa_email=config.sa_email,
                ctx=ctx,
            )
        return pii_text, resolved, ctx

    @staticmethod
    def _pii_forms_in_doc(
        case: PreResolveCase, pii_text: str, ctx: DiagnosisContext
    ) -> set[str]:
        """Returns the people's identifiers and name pieces that the PII doc
        contains, each name piece capitalized, in upper case, and inside a SQL
        alias, the forms the agent writes names in. A name piece that is also a
        public word is left out, since the scrub keeps those on purpose."""
        forms = {
            identifier
            for identifier in case.identifiers
            if any(
                _appears_as_word(v, pii_text)
                for v in (identifier, strip_leading_zeros(identifier))
                if len(v) >= 3
            )
        }
        for piece in case.name_pieces:
            if piece.lower() in ctx.redactor.public_words or not _appears_as_word(
                piece, pii_text
            ):
                continue
            forms.update({piece.title(), piece.upper(), f"found_{piece.lower()}"})
        return forms

    def test_cases_load(self) -> None:
        cases = load_cases()
        self.assertTrue(cases)
        issue_numbers = [c.issue_number for c in cases]
        self.assertEqual(len(issue_numbers), len(set(issue_numbers)))

    def test_each_type_has_one_case(self) -> None:
        case_types = [c.case_type for c in load_cases()]
        duplicates = {t for t in case_types if case_types.count(t) > 1}
        self.assertEqual(set(), duplicates)

    def test_pre_resolve_finds_exactly_the_expected_people(self) -> None:
        for case in load_cases():
            with self.subTest(issue_number=case.issue_number):
                _, resolved, _ = self._run_pii_steps(case)
                self.assertEqual(case.expected_person_ids, resolved.person_ids)
                self.assertEqual(case.expected_staff_ids, resolved.staff_ids)

    def test_scrub_removes_every_identifier_and_name_in_the_doc(self) -> None:
        for case in load_cases():
            with self.subTest(issue_number=case.issue_number):
                pii_text, _, ctx = self._run_pii_steps(case)
                leaked = {
                    form
                    for form in self._pii_forms_in_doc(case, pii_text, ctx)
                    if PII_REDACTION_MARKER not in ctx.redactor.scrub_known_pii(form)
                }
                self.assertEqual(set(), leaked)

    def test_scrub_keeps_location_names_in_the_doc(self) -> None:
        for case in load_cases():
            with self.subTest(issue_number=case.issue_number):
                pii_text, _, ctx = self._run_pii_steps(case)
                over_redacted = {
                    word
                    for word in _LOCATION_WORD_REGEX.findall(
                        " ".join(case.location_words)
                    )
                    if _appears_as_word(word, pii_text)
                    and ctx.redactor.scrub_known_pii(word) != word
                }
                self.assertEqual(set(), over_redacted)


if __name__ == "__main__":
    unittest.main()
