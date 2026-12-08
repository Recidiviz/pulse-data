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
"""Tests for ArizonaSentence and ArizonaPerson and their registration as
Arizona's input classes."""

import unittest
from datetime import date

from recidiviz.common.constants.states import StateCode
from recidiviz.sentence_calculator.models.conditions import (
    person_condition_field_types,
    sentence_condition_field_types,
)
from recidiviz.sentence_calculator.models.inputs import (
    SentenceStatus,
    SentenceType,
    Term,
)
from recidiviz.sentence_calculator.models.state_inputs import (
    person_class,
    sentence_class,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_az import (
    ArizonaOffenseCategory,
    ArizonaOffenseGroup,
    ArizonaPerson,
    ArizonaSentence,
)


class TestArizonaSentence(unittest.TestCase):
    """Tests for ArizonaSentence."""

    def test_construct_sentence_with_every_field(self) -> None:
        sentence = ArizonaSentence(  # pylint: disable=abstract-class-instantiated
            sentence_id="CR2019-001234-001",
            offense_id=9999,
            status=SentenceStatus.ACTIVE,
            min_term=Term(years=5),
            max_term=Term(years=5),
            start_date=date(2020, 3, 12),
            initial_time_served=Term(days=47),
            offense_category=ArizonaOffenseCategory.CLASS_3,
            offense_group=ArizonaOffenseGroup.OTHER,
            offense_date=date(2019, 8, 2),
            date_sentenced=date(2020, 3, 12),
            statute="13-1802",
            subsection=None,
            is_flat=False,
            is_community_supervision_imposed=True,
            is_prison_a_condition_of_probation=False,
        )

        self.assertEqual(ArizonaOffenseCategory.CLASS_3, sentence.offense_category)
        self.assertEqual(ArizonaOffenseGroup.OTHER, sentence.offense_group)
        self.assertEqual(date(2019, 8, 2), sentence.offense_date)
        self.assertEqual("13-1802", sentence.statute)
        self.assertIsNone(sentence.sentence_type)
        self.assertIsNone(sentence.parent_sentence_id)

    def test_fields_conditions_can_compare(self) -> None:
        """The regime files' when conditions can only compare these fields, so
        a field dropped from this list silently stops being usable in a rule."""
        self.assertEqual(
            {
                "sentence_id": str,
                "offense_id": int,
                "status": SentenceStatus,
                "sentence_type": SentenceType,
                "start_date": date,
                "parent_sentence_id": str,
                "actual_end_date_exclusive": date,
                "is_vacated": bool,
                "is_aggregate": bool,
                "law_regime_id": str,
                "offense_category": ArizonaOffenseCategory,
                "offense_group": ArizonaOffenseGroup,
                "offense_date": date,
                "date_sentenced": date,
                "statute": str,
                "subsection": str,
                "is_flat": bool,
                "is_community_supervision_imposed": bool,
                "is_prison_a_condition_of_probation": bool,
            },
            sentence_condition_field_types(ArizonaSentence),
        )


class TestArizonaPerson(unittest.TestCase):
    """Tests for ArizonaPerson and its registration as Arizona's person class."""

    def test_registered_as_arizona_person_class(self) -> None:
        self.assertIs(ArizonaPerson, person_class(StateCode.US_AZ))

    def test_fields_conditions_can_compare(self) -> None:
        """The regime files' when conditions can compare these fields of the
        person, so a field dropped from this list silently stops being usable
        in a rule."""
        self.assertEqual(
            {"is_temporary_release_eligible": bool},
            person_condition_field_types(ArizonaPerson),
        )


class TestArizonaSentenceRegistration(unittest.TestCase):
    """Tests that US_AZ dispatches to ArizonaSentence."""

    def test_sentence_class_for_arizona(self) -> None:
        self.assertIs(ArizonaSentence, sentence_class(StateCode.US_AZ))


if __name__ == "__main__":
    unittest.main()
