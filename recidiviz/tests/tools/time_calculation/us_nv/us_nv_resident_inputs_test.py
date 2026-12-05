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
"""Tests for UsNvResidentInputs."""
import datetime
import unittest

from recidiviz.common.constants.state.state_sentence import StateSentenceStatus
from recidiviz.common.constants.states import StateCode
from recidiviz.sentence_calculator.models.inputs import (
    DisciplineRecords,
    SentenceCalculationInput,
    SentenceStatus,
    SentenceType,
    Term,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaOffenseCategory,
    NevadaOffenseGroup,
    NevadaPerson,
    NevadaSentence,
)
from recidiviz.tools.time_calculation.us_nv.us_nv_resident_inputs import (
    UsNvResidentInputs,
    UsNvSentenceInputRow,
)

_LAST_SYNCED_DATE = datetime.date(2026, 11, 30)


class UsNvResidentInputsTest(unittest.TestCase):
    """Tests for UsNvResidentInputs."""

    def test_every_sentence_gets_its_start_date_and_actual_end(self) -> None:
        # Sentence 11 was paroled to sentence 12 on 2025-03-01.
        resident = UsNvResidentInputs(
            person_id=1,
            pseudonymized_id="pseudo-1",
            ndoc_id="1001",
            given_names="TEST",
            surname="PERSON",
            booking_number="501",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=11,
                    sentence_external_id="9011",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=datetime.date(2024, 1, 10),
                    actual_end_date_exclusive=datetime.date(2025, 3, 1),
                    parent_sentence_ids=[],
                    jail_credit_days=30,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=3, months=0, days=0),
                    offense_code="50402",
                    offense_date=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=12,
                    sentence_external_id="9012",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=datetime.date(2025, 3, 1),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[11],
                    jail_credit_days=0,
                    min_term=Term(years=0, months=6, days=0),
                    max_term=Term(years=2, months=0, days=0),
                    offense_code="50403",
                    offense_date=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                ),
            ],
        )

        self.assertEqual(
            SentenceCalculationInput(
                state_code=StateCode.US_NV,
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="11",
                        status=SentenceStatus.ACTIVE,
                        min_term=Term(years=1, months=0, days=0),
                        max_term=Term(years=3, months=0, days=0),
                        sentence_type=SentenceType.OTHER,
                        start_date=datetime.date(2024, 1, 10),
                        actual_end_date_exclusive=datetime.date(2025, 3, 1),
                        parent_sentence_id=None,
                        initial_time_served=Term(years=0, months=0, days=30),
                        offense_category=NevadaOffenseCategory.UNKNOWN,
                        offense_group=NevadaOffenseGroup.UNKNOWN,
                        offense_id=0,
                        qualified_for_enhanced_good_time=False,
                    ),
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="12",
                        status=SentenceStatus.ACTIVE,
                        min_term=Term(years=0, months=6, days=0),
                        max_term=Term(years=2, months=0, days=0),
                        sentence_type=SentenceType.OTHER,
                        start_date=datetime.date(2025, 3, 1),
                        parent_sentence_id="11",
                        initial_time_served=Term(years=0, months=0, days=0),
                        offense_category=NevadaOffenseCategory.UNKNOWN,
                        offense_group=NevadaOffenseGroup.UNKNOWN,
                        offense_id=0,
                        qualified_for_enhanced_good_time=False,
                    ),
                ],
                law_regime_id="SB_413",
                person=NevadaPerson(),
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=DisciplineRecords(earning_stops=[], forfeitures=[]),
                earned_credit_history=None,
            ),
            resident.build_calculation_input(last_synced_date=_LAST_SYNCED_DATE),
        )

    def test_vacated_sentence_is_marked_vacated(self) -> None:
        resident = UsNvResidentInputs(
            person_id=1,
            pseudonymized_id="pseudo-1",
            ndoc_id="1001",
            given_names="TEST",
            surname="PERSON",
            booking_number="501",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=13,
                    sentence_external_id="9013",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=datetime.date(2024, 1, 10),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=3, months=0, days=0),
                    offense_code="50402",
                    offense_date=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=14,
                    sentence_external_id="9014",
                    status=StateSentenceStatus.VACATED,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=datetime.date(2024, 1, 10),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=3, months=0, days=0),
                    offense_code="50402",
                    offense_date=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                ),
            ],
        )

        self.assertEqual(
            SentenceCalculationInput(
                state_code=StateCode.US_NV,
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="13",
                        status=SentenceStatus.ACTIVE,
                        min_term=Term(years=1, months=0, days=0),
                        max_term=Term(years=3, months=0, days=0),
                        sentence_type=SentenceType.OTHER,
                        start_date=datetime.date(2024, 1, 10),
                        parent_sentence_id=None,
                        initial_time_served=Term(years=0, months=0, days=0),
                        is_vacated=False,
                        offense_category=NevadaOffenseCategory.UNKNOWN,
                        offense_group=NevadaOffenseGroup.UNKNOWN,
                        offense_id=0,
                        qualified_for_enhanced_good_time=False,
                    ),
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="14",
                        status=SentenceStatus.DISCHARGED,
                        min_term=Term(years=1, months=0, days=0),
                        max_term=Term(years=3, months=0, days=0),
                        sentence_type=SentenceType.OTHER,
                        start_date=datetime.date(2024, 1, 10),
                        parent_sentence_id=None,
                        initial_time_served=Term(years=0, months=0, days=0),
                        is_vacated=True,
                        offense_category=NevadaOffenseCategory.UNKNOWN,
                        offense_group=NevadaOffenseGroup.UNKNOWN,
                        offense_id=0,
                        qualified_for_enhanced_good_time=False,
                    ),
                ],
                law_regime_id="SB_413",
                person=NevadaPerson(),
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=DisciplineRecords(earning_stops=[], forfeitures=[]),
                earned_credit_history=None,
            ),
            resident.build_calculation_input(last_synced_date=_LAST_SYNCED_DATE),
        )

    def test_aggregate_replaces_the_sentences_inside_it(self) -> None:
        # Sentences 21 and 22 are inside aggregate 20. Sentence 23 is consecutive
        # to 22, so it becomes consecutive to 20.
        resident = UsNvResidentInputs(
            person_id=2,
            pseudonymized_id="pseudo-2",
            ndoc_id="1002",
            given_names="TEST",
            surname="PERSON",
            booking_number="502",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=20,
                    sentence_external_id="9020",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2023, 6, 1),
                    start_date_before_jail_credit=datetime.date(2023, 6, 1),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=2, months=0, days=0),
                    max_term=Term(years=5, months=0, days=0),
                    offense_code=None,
                    offense_date=None,
                    is_aggregate=True,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=21,
                    sentence_external_id="9021",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2023, 6, 1),
                    start_date_before_jail_credit=datetime.date(2023, 6, 1),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=2, months=0, days=0),
                    offense_code="50402",
                    offense_date=None,
                    is_aggregate=False,
                    aggregate_sentence_id=20,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=22,
                    sentence_external_id="9022",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2023, 6, 1),
                    start_date_before_jail_credit=None,
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[21],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=3, months=0, days=0),
                    offense_code="50403",
                    offense_date=None,
                    is_aggregate=False,
                    aggregate_sentence_id=20,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=23,
                    sentence_external_id="9023",
                    status=StateSentenceStatus.IMPOSED_PENDING_SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 2, 1),
                    start_date_before_jail_credit=None,
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[22],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=2, months=0, days=0),
                    offense_code="50404",
                    offense_date=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                ),
            ],
        )

        self.assertEqual(
            SentenceCalculationInput(
                state_code=StateCode.US_NV,
                sentences=[
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="20",
                        is_aggregate=True,
                        status=SentenceStatus.ACTIVE,
                        min_term=Term(years=2, months=0, days=0),
                        max_term=Term(years=5, months=0, days=0),
                        sentence_type=SentenceType.OTHER,
                        start_date=datetime.date(2023, 6, 1),
                        parent_sentence_id=None,
                        initial_time_served=Term(years=0, months=0, days=0),
                        offense_category=NevadaOffenseCategory.UNKNOWN,
                        offense_group=NevadaOffenseGroup.UNKNOWN,
                        offense_id=0,
                        qualified_for_enhanced_good_time=False,
                    ),
                    NevadaSentence(  # pylint: disable=abstract-class-instantiated
                        sentence_id="23",
                        status=SentenceStatus.PENDING,
                        min_term=Term(years=1, months=0, days=0),
                        max_term=Term(years=2, months=0, days=0),
                        sentence_type=SentenceType.OTHER,
                        start_date=None,
                        parent_sentence_id="20",
                        initial_time_served=Term(years=0, months=0, days=0),
                        offense_category=NevadaOffenseCategory.UNKNOWN,
                        offense_group=NevadaOffenseGroup.UNKNOWN,
                        offense_id=0,
                        qualified_for_enhanced_good_time=False,
                    ),
                ],
                law_regime_id="SB_413",
                person=NevadaPerson(),
                last_synced_date=_LAST_SYNCED_DATE,
                discipline_records=DisciplineRecords(earning_stops=[], forfeitures=[]),
                earned_credit_history=None,
            ),
            resident.build_calculation_input(last_synced_date=_LAST_SYNCED_DATE),
        )

    def test_sentence_with_two_parents_raises(self) -> None:
        resident = UsNvResidentInputs(
            person_id=3,
            pseudonymized_id="pseudo-3",
            ndoc_id="1003",
            given_names="TEST",
            surname="PERSON",
            booking_number="503",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=31,
                    sentence_external_id="9031",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 3, 1),
                    start_date_before_jail_credit=datetime.date(2024, 3, 1),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=2, months=0, days=0),
                    offense_code="50402",
                    offense_date=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=32,
                    sentence_external_id="9032",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 3, 1),
                    start_date_before_jail_credit=datetime.date(2024, 3, 1),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=2, months=0, days=0),
                    offense_code="50403",
                    offense_date=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=33,
                    sentence_external_id="9033",
                    status=StateSentenceStatus.IMPOSED_PENDING_SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 3, 1),
                    start_date_before_jail_credit=None,
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[31, 32],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=2, months=0, days=0),
                    offense_code="50404",
                    offense_date=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                ),
            ],
        )

        with self.assertRaisesRegex(
            ValueError,
            r"^Sentence \[33\] is consecutive to more than one sentence "
            r"\(\[31\], \[32\]\), but the calculator takes one parent\.$",
        ):
            resident.build_calculation_input(last_synced_date=_LAST_SYNCED_DATE)

    def test_sentence_without_sentence_type_raises(self) -> None:
        resident = UsNvResidentInputs(
            person_id=4,
            pseudonymized_id="pseudo-4",
            ndoc_id="1004",
            given_names="TEST",
            surname="PERSON",
            booking_number="504",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=41,
                    sentence_external_id=None,
                    status=StateSentenceStatus.SERVING,
                    sentence_type=None,
                    imposed_date=None,
                    start_date_before_jail_credit=datetime.date(2024, 3, 1),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=2, months=0, days=0),
                    offense_code="50402",
                    offense_date=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                ),
            ],
        )

        with self.assertRaisesRegex(
            ValueError,
            r"^Sentence \[41\] has no sentence type, so its dates can't be "
            r"calculated\.$",
        ):
            resident.build_calculation_input(last_synced_date=_LAST_SYNCED_DATE)

    def test_every_sentence_status_gets_a_calculator_status(self) -> None:
        expected_calculator_statuses = {
            StateSentenceStatus.AMENDED: SentenceStatus.ACTIVE,
            StateSentenceStatus.COMMUTED: SentenceStatus.ACTIVE,
            StateSentenceStatus.SANCTIONED: SentenceStatus.ACTIVE,
            StateSentenceStatus.SERVING: SentenceStatus.ACTIVE,
            StateSentenceStatus.IMPOSED_PENDING_SERVING: SentenceStatus.PENDING,
            StateSentenceStatus.COMPLETED: SentenceStatus.DISCHARGED,
            StateSentenceStatus.DEATH: SentenceStatus.DISCHARGED,
            StateSentenceStatus.EXECUTION: SentenceStatus.DISCHARGED,
            StateSentenceStatus.PARDONED: SentenceStatus.DISCHARGED,
            StateSentenceStatus.REVOKED: SentenceStatus.DISCHARGED,
            StateSentenceStatus.VACATED: SentenceStatus.DISCHARGED,
            StateSentenceStatus.EXTERNAL_UNKNOWN: SentenceStatus.UNKNOWN,
            StateSentenceStatus.INTERNAL_UNKNOWN: SentenceStatus.UNKNOWN,
            StateSentenceStatus.NON_CREDIT_SERVING: SentenceStatus.UNKNOWN,
            StateSentenceStatus.PENDING: SentenceStatus.UNKNOWN,
            StateSentenceStatus.PRESENT_WITHOUT_INFO: SentenceStatus.UNKNOWN,
            StateSentenceStatus.SUSPENDED: SentenceStatus.UNKNOWN,
        }
        # A status added to StateSentenceStatus fails here until it's mapped,
        # since the mapping raises on a status it doesn't know.
        self.assertEqual(set(StateSentenceStatus), set(expected_calculator_statuses))

        for status, expected_calculator_status in expected_calculator_statuses.items():
            resident = UsNvResidentInputs(
                person_id=5,
                pseudonymized_id="pseudo-5",
                ndoc_id="1005",
                given_names="TEST",
                surname="PERSON",
                booking_number="505",
                sentence_rows=[
                    UsNvSentenceInputRow(
                        sentence_id=51,
                        sentence_external_id="9051",
                        status=status,
                        sentence_type=SentenceType.OTHER,
                        imposed_date=datetime.date(2024, 1, 5),
                        start_date_before_jail_credit=datetime.date(2024, 1, 10),
                        actual_end_date_exclusive=None,
                        parent_sentence_ids=[],
                        jail_credit_days=0,
                        min_term=Term(years=1, months=0, days=0),
                        max_term=Term(years=2, months=0, days=0),
                        offense_code="50402",
                        offense_date=None,
                        is_aggregate=False,
                        aggregate_sentence_id=None,
                        osm_retro_date=None,
                        osm_parole_eligibility_date=None,
                        osm_projected_expiration_date=None,
                    ),
                ],
            )

            self.assertEqual(
                expected_calculator_status,
                resident.build_calculation_input(last_synced_date=_LAST_SYNCED_DATE)
                .sentences[0]
                .status,
                status,
            )
