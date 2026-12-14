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
"""Tests for read_us_nv_resident_inputs."""
import datetime
import unittest
from typing import Any
from unittest.mock import MagicMock

from recidiviz.common.constants.state.state_sentence import StateSentenceStatus
from recidiviz.sentence_calculator.models.inputs import SentenceType, Term
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaOffenseCategory,
)
from recidiviz.tools.time_calculation.us_nv.read_us_nv_resident_inputs import (
    build_us_nv_resident_inputs,
    read_us_nv_resident_inputs,
    sentence_inputs_materialized_date,
)
from recidiviz.tools.time_calculation.us_nv.us_nv_resident_inputs import (
    UsNvResidentInputs,
    UsNvSentenceInputRow,
)


class BuildUsNvResidentInputsTest(unittest.TestCase):
    """Tests for build_us_nv_resident_inputs."""

    def test_rows_group_into_one_resident_per_person(self) -> None:
        query_rows = [
            {
                "person_id": 1,
                "ndoc_id": "1001",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-1",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "501",
                "sentence_id": 12,
                "sentence_external_id": "9012",
                "status": "IMPOSED_PENDING_SERVING",
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": None,
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [11],
                "initial_time_served_days": None,
                "min_term_years": None,
                "min_term_months": None,
                "min_term_days": None,
                "max_term_years": 2,
                "max_term_months": None,
                "max_term_days": None,
                "statute": "50403",
                "is_aggregate": False,
                "aggregate_sentence_id": None,
                "offense_date": datetime.date(2024, 3, 2),
                "offense_category": "UNKNOWN",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": datetime.date(2024, 1, 22),
                "osm_parole_eligibility_date": datetime.date(2025, 7, 9),
                "osm_projected_expiration_date": datetime.date(2026, 1, 9),
                "osm_mandatory_parole_release_date": datetime.date(2025, 11, 9),
                "osm_bottom_parole_eligibility_date": datetime.date(2025, 3, 9),
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
            {
                "person_id": 1,
                "ndoc_id": "1001",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-1",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "501",
                "sentence_id": 11,
                "sentence_external_id": "9011",
                "status": "SERVING",
                "sentence_type": "LIFE",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 30,
                "min_term_years": 10,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": None,
                "max_term_months": None,
                "max_term_days": None,
                "statute": None,
                "is_aggregate": False,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "A",
                "offense_groups": ["SEX", "VIOLENCE"],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
        ]

        self.assertEqual(
            [
                UsNvResidentInputs(
                    person_id=1,
                    pseudonymized_id="pseudo-1",
                    ndoc_id="1001",
                    given_names="TEST",
                    surname="PERSON",
                    booking_number="501",
                    # Sorted by sentence_id.
                    sentence_rows=[
                        UsNvSentenceInputRow(
                            sentence_id=11,
                            sentence_external_id="9011",
                            status=StateSentenceStatus.SERVING,
                            sentence_type=SentenceType.LIFE,
                            imposed_date=datetime.date(2024, 1, 5),
                            start_date_before_jail_credit=datetime.date(2024, 1, 10),
                            actual_end_date_exclusive=None,
                            parent_sentence_ids=[],
                            jail_credit_days=30,
                            min_term=Term(years=10, months=0, days=0),
                            max_term=Term(years=0, months=0, days=0),
                            offense_code=None,
                            offense_date=None,
                            offense_category=NevadaOffenseCategory.CATEGORY_A,
                            offense_groups=["SEX", "VIOLENCE"],
                            offense_description=None,
                            is_aggregate=False,
                            aggregate_sentence_id=None,
                            osm_retro_date=None,
                            osm_parole_eligibility_date=None,
                            osm_projected_expiration_date=None,
                            osm_mandatory_parole_release_date=None,
                            osm_bottom_parole_eligibility_date=None,
                            case_number="TEST-CASE-1",
                            offender_case_id="900001",
                        ),
                        UsNvSentenceInputRow(
                            sentence_id=12,
                            sentence_external_id="9012",
                            status=StateSentenceStatus.IMPOSED_PENDING_SERVING,
                            sentence_type=SentenceType.OTHER,
                            imposed_date=datetime.date(2024, 1, 5),
                            start_date_before_jail_credit=None,
                            actual_end_date_exclusive=None,
                            parent_sentence_ids=[11],
                            jail_credit_days=0,
                            min_term=Term(years=0, months=0, days=0),
                            max_term=Term(years=2, months=0, days=0),
                            offense_code="50403",
                            offense_date=datetime.date(2024, 3, 2),
                            offense_category=NevadaOffenseCategory.UNKNOWN,
                            offense_groups=[],
                            offense_description=None,
                            is_aggregate=False,
                            aggregate_sentence_id=None,
                            osm_retro_date=datetime.date(2024, 1, 22),
                            osm_parole_eligibility_date=datetime.date(2025, 7, 9),
                            osm_projected_expiration_date=datetime.date(2026, 1, 9),
                            osm_mandatory_parole_release_date=datetime.date(
                                2025, 11, 9
                            ),
                            osm_bottom_parole_eligibility_date=datetime.date(
                                2025, 3, 9
                            ),
                            case_number="TEST-CASE-1",
                            offender_case_id="900001",
                        ),
                    ],
                )
            ],
            build_us_nv_resident_inputs(query_rows),
        )

    def test_offense_description_is_read_into_the_sentence_row(self) -> None:
        query_rows = [
            {
                "person_id": 1,
                "ndoc_id": "1001",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-1",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "501",
                "sentence_id": 11,
                "sentence_external_id": "9011",
                "status": "SERVING",
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": "50402",
                "is_aggregate": False,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "UNKNOWN",
                "offense_groups": [],
                "offense_description": "BURGLARY OF A BUSINESS",
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
            {
                "person_id": 1,
                "ndoc_id": "1001",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-1",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "501",
                "sentence_id": 12,
                "sentence_external_id": "9012",
                "status": "SERVING",
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": "50402",
                "is_aggregate": False,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "UNKNOWN",
                "offense_groups": [],
                # The sentence has no charge with its external ID.
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
        ]

        self.assertEqual(
            [
                UsNvResidentInputs(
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
                            actual_end_date_exclusive=None,
                            parent_sentence_ids=[],
                            jail_credit_days=0,
                            min_term=Term(years=1, months=0, days=0),
                            max_term=Term(years=2, months=0, days=0),
                            offense_code="50402",
                            offense_date=None,
                            offense_category=NevadaOffenseCategory.UNKNOWN,
                            offense_groups=[],
                            offense_description="BURGLARY OF A BUSINESS",
                            is_aggregate=False,
                            aggregate_sentence_id=None,
                            osm_retro_date=None,
                            osm_parole_eligibility_date=None,
                            osm_projected_expiration_date=None,
                            osm_mandatory_parole_release_date=None,
                            osm_bottom_parole_eligibility_date=None,
                            case_number="TEST-CASE-1",
                            offender_case_id="900001",
                        ),
                        UsNvSentenceInputRow(
                            sentence_id=12,
                            sentence_external_id="9012",
                            status=StateSentenceStatus.SERVING,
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
                            offense_category=NevadaOffenseCategory.UNKNOWN,
                            offense_groups=[],
                            offense_description=None,
                            is_aggregate=False,
                            aggregate_sentence_id=None,
                            osm_retro_date=None,
                            osm_parole_eligibility_date=None,
                            osm_projected_expiration_date=None,
                            osm_mandatory_parole_release_date=None,
                            osm_bottom_parole_eligibility_date=None,
                            case_number="TEST-CASE-1",
                            offender_case_id="900001",
                        ),
                    ],
                )
            ],
            build_us_nv_resident_inputs(query_rows),
        )

    def test_resident_with_different_booking_numbers_is_left_out(self) -> None:
        query_rows = [
            {
                "person_id": 1,
                "ndoc_id": "1001",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-1",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "501",
                "sentence_id": 11,
                "sentence_external_id": "9011",
                "status": "SERVING",
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": "50402",
                "is_aggregate": False,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "UNKNOWN",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
            {
                "person_id": 1,
                "ndoc_id": "1001",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-1",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "502",
                "sentence_id": 12,
                "sentence_external_id": "9012",
                "status": "SERVING",
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": "50402",
                "is_aggregate": False,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "UNKNOWN",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
        ]

        with self.assertLogs(level="WARNING") as logs:
            self.assertEqual([], build_us_nv_resident_inputs(query_rows))
        self.assertEqual(
            [
                "WARNING:root:Left out 1 of 1 residents, whose rows can't make a "
                "resident page:\n  Person [1] has 2 different "
                "values of [booking_number]. Expected one, since every sentence in "
                "the sentence inputs view is from the person's current stay in "
                "custody."
            ],
            logs.output,
        )

    def test_resident_without_display_id_is_kept_with_warning(self) -> None:
        def serving_life_sentence_row(
            *, person_id: int, ndoc_id: str, has_display_id: bool
        ) -> dict[str, Any]:
            return {
                "person_id": person_id,
                "ndoc_id": ndoc_id,
                "has_display_id": has_display_id,
                "pseudonymized_id": f"pseudo-{person_id}",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": f"50{person_id}",
                "sentence_id": person_id * 10,
                "sentence_external_id": f"90{person_id}",
                "status": "SERVING",
                "sentence_type": "LIFE",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 30,
                "min_term_years": 10,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": None,
                "max_term_months": None,
                "max_term_days": None,
                "statute": None,
                "is_aggregate": False,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "A",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            }

        query_rows = [
            serving_life_sentence_row(
                person_id=1, ndoc_id="1001", has_display_id=False
            ),
            serving_life_sentence_row(person_id=2, ndoc_id="1002", has_display_id=True),
        ]

        with self.assertLogs(level="WARNING") as logs:
            residents = build_us_nv_resident_inputs(query_rows)
        self.assertEqual(
            [(1, "1001"), (2, "1002")],
            [(resident.person_id, resident.ndoc_id) for resident in residents],
        )
        self.assertEqual(
            [
                "WARNING:root:1 of 2 residents have no US_NV_OFFENDERIDDISPLAY, so "
                "their NDOC ID is their US_NV_OFFENDERID. If this is most residents, "
                "run the US_NV ingest pipeline. person_ids: [1]"
            ],
            logs.output,
        )

    def test_resident_without_ndoc_id_is_left_out(self) -> None:
        query_rows: list[dict[str, Any]] = [
            {
                "person_id": 1,
                "ndoc_id": None,
                "has_display_id": None,
                "pseudonymized_id": None,
                "given_names": None,
                "surname": None,
                "booking_number": "501",
                "sentence_id": 11,
                "sentence_external_id": "9011",
                "status": "SERVING",
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": "50402",
                "is_aggregate": False,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "UNKNOWN",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
        ]

        with self.assertLogs(level="WARNING") as logs:
            self.assertEqual([], build_us_nv_resident_inputs(query_rows))
        self.assertEqual(
            [
                "WARNING:root:Left out 1 of 1 residents, whose rows can't make a "
                "resident page:\n  Person [1] has no "
                "US_NV_OFFENDERID in normalized_state.state_person_external_id."
            ],
            logs.output,
        )

    def test_null_status_leaves_out_only_that_resident(self) -> None:
        # Person 2's null sentence type and imposed date pass through, since the
        # calculation and the page handle them. Person 1's null status
        # can't, since the page shows every sentence's status.
        query_rows: list[dict[str, Any]] = [
            {
                "person_id": 1,
                "ndoc_id": "1001",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-1",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "501",
                "sentence_id": 11,
                "sentence_external_id": "9011",
                "status": None,
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": "50402",
                "is_aggregate": False,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "UNKNOWN",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
            {
                "person_id": 2,
                "ndoc_id": "1002",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-2",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "502",
                "sentence_id": 21,
                "sentence_external_id": None,
                "status": "SERVING",
                "sentence_type": None,
                "imposed_date": None,
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": "50402",
                "is_aggregate": False,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "UNKNOWN",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
        ]

        with self.assertLogs(level="WARNING") as logs:
            residents = build_us_nv_resident_inputs(query_rows)
        self.assertEqual(
            [
                UsNvResidentInputs(
                    person_id=2,
                    pseudonymized_id="pseudo-2",
                    ndoc_id="1002",
                    given_names="TEST",
                    surname="PERSON",
                    booking_number="502",
                    sentence_rows=[
                        UsNvSentenceInputRow(
                            sentence_id=21,
                            sentence_external_id=None,
                            status=StateSentenceStatus.SERVING,
                            sentence_type=None,
                            imposed_date=None,
                            start_date_before_jail_credit=datetime.date(2024, 1, 10),
                            actual_end_date_exclusive=None,
                            parent_sentence_ids=[],
                            jail_credit_days=0,
                            min_term=Term(years=1, months=0, days=0),
                            max_term=Term(years=2, months=0, days=0),
                            offense_code="50402",
                            offense_date=None,
                            offense_category=NevadaOffenseCategory.UNKNOWN,
                            offense_groups=[],
                            offense_description=None,
                            is_aggregate=False,
                            aggregate_sentence_id=None,
                            osm_retro_date=None,
                            osm_parole_eligibility_date=None,
                            osm_projected_expiration_date=None,
                            osm_mandatory_parole_release_date=None,
                            osm_bottom_parole_eligibility_date=None,
                            case_number="TEST-CASE-1",
                            offender_case_id="900001",
                        ),
                    ],
                )
            ],
            residents,
        )
        self.assertEqual(
            [
                "WARNING:root:Left out 1 of 2 residents, whose rows can't make a "
                "resident page:\n  Person [1] has a sentence row "
                "with no [status]."
            ],
            logs.output,
        )

    def test_resident_with_unknown_status_is_left_out(self) -> None:
        query_rows: list[dict[str, Any]] = [
            {
                "person_id": 1,
                "ndoc_id": "1001",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-1",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "501",
                "sentence_id": 11,
                "sentence_external_id": "9011",
                "status": "NOT_A_STATUS",
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": "50402",
                "is_aggregate": False,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "UNKNOWN",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
        ]

        with self.assertLogs(level="WARNING") as logs:
            self.assertEqual([], build_us_nv_resident_inputs(query_rows))
        self.assertEqual(
            [
                "WARNING:root:Left out 1 of 1 residents, whose rows can't make a "
                "resident page:\n  Person [1] has a row for "
                "sentence [11] that can't be read: 'NOT_A_STATUS' is not a valid "
                "StateSentenceStatus"
            ],
            logs.output,
        )

    def test_offense_category_f_is_read_as_unknown(self) -> None:
        query_rows: list[dict[str, Any]] = [
            {
                "person_id": 1,
                "ndoc_id": "1001",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-1",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "501",
                "sentence_id": 11,
                "sentence_external_id": "9011",
                "status": "SERVING",
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": "50402",
                "is_aggregate": False,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "F",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
        ]

        residents = build_us_nv_resident_inputs(query_rows)

        self.assertEqual(
            [[NevadaOffenseCategory.UNKNOWN]],
            [[row.offense_category for row in r.sentence_rows] for r in residents],
        )

    def test_unrecognized_offense_category_is_read_as_unknown(self) -> None:
        query_rows: list[dict[str, Any]] = [
            {
                "person_id": 1,
                "ndoc_id": "1001",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-1",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "501",
                "sentence_id": 11,
                "sentence_external_id": "9011",
                "status": "SERVING",
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": "50402",
                "is_aggregate": False,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "G",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
        ]

        residents = build_us_nv_resident_inputs(query_rows)

        self.assertEqual(
            [[NevadaOffenseCategory.UNKNOWN]],
            [[row.offense_category for row in r.sentence_rows] for r in residents],
        )

    def test_resident_with_empty_booking_number_is_left_out(self) -> None:
        query_rows: list[dict[str, Any]] = [
            {
                "person_id": 1,
                "ndoc_id": "1001",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-1",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "",
                "sentence_id": 11,
                "sentence_external_id": "9011",
                "status": "SERVING",
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": "50402",
                "is_aggregate": False,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "UNKNOWN",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
        ]

        with self.assertLogs(level="WARNING") as logs:
            self.assertEqual([], build_us_nv_resident_inputs(query_rows))
        self.assertEqual(
            [
                "WARNING:root:Left out 1 of 1 residents, whose rows can't make a "
                "resident page:\n  Person [1] has a resident "
                "field that fails validation with a [ValueError]."
            ],
            logs.output,
        )

    def test_resident_with_aggregate_inside_aggregate_is_left_out(self) -> None:
        # Aggregate 20 is inside aggregate 30.
        query_rows: list[dict[str, Any]] = [
            {
                "person_id": 1,
                "ndoc_id": "1001",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-1",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "501",
                "sentence_id": 20,
                "sentence_external_id": "9020",
                "status": "SERVING",
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": None,
                "is_aggregate": True,
                "aggregate_sentence_id": 30,
                "offense_date": None,
                "offense_category": "UNKNOWN",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
            {
                "person_id": 1,
                "ndoc_id": "1001",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-1",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "501",
                "sentence_id": 30,
                "sentence_external_id": "9030",
                "status": "SERVING",
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": None,
                "is_aggregate": True,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "UNKNOWN",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
        ]

        with self.assertLogs(level="WARNING") as logs:
            self.assertEqual([], build_us_nv_resident_inputs(query_rows))
        self.assertEqual(
            [
                "WARNING:root:Left out 1 of 1 residents, whose rows can't make a "
                "resident page:\n  Person [1] has aggregate [20] "
                "inside another aggregate [30]."
            ],
            logs.output,
        )

    def test_resident_with_one_sentence_aggregate_is_left_out(self) -> None:
        # Sentence 21 is the only sentence inside aggregate 20.
        query_rows: list[dict[str, Any]] = [
            {
                "person_id": 1,
                "ndoc_id": "1001",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-1",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "501",
                "sentence_id": 20,
                "sentence_external_id": "9020",
                "status": "SERVING",
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": None,
                "is_aggregate": True,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "UNKNOWN",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
            {
                "person_id": 1,
                "ndoc_id": "1001",
                "has_display_id": True,
                "pseudonymized_id": "pseudo-1",
                "given_names": "TEST",
                "surname": "PERSON",
                "booking_number": "501",
                "sentence_id": 21,
                "sentence_external_id": "9021",
                "status": "INTERNAL_UNKNOWN",
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": "50402",
                "is_aggregate": False,
                "aggregate_sentence_id": 20,
                "offense_date": None,
                "offense_category": "UNKNOWN",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
        ]

        with self.assertLogs(level="WARNING") as logs:
            self.assertEqual([], build_us_nv_resident_inputs(query_rows))
        self.assertEqual(
            [
                "WARNING:root:Left out 1 of 1 residents, whose rows can't make a "
                "resident page:\n  Person [1] has aggregate [20] "
                "with 1 sentences inside it. Expected at least 2."
            ],
            logs.output,
        )


class ReadUsNvResidentInputsTest(unittest.TestCase):
    """Tests for read_us_nv_resident_inputs."""

    def test_every_resident_left_out_raises(self) -> None:
        # With no resident_record_salt row, the person info join is empty, so
        # every resident has no NDOC ID.
        bq_client = MagicMock()
        bq_client.project_id = "test-project"
        bq_client.run_query_async.return_value = [
            {
                "person_id": 1,
                "ndoc_id": None,
                "has_display_id": None,
                "pseudonymized_id": None,
                "given_names": None,
                "surname": None,
                "booking_number": "501",
                "sentence_id": 11,
                "sentence_external_id": "9011",
                "status": "SERVING",
                "sentence_type": "OTHER",
                "imposed_date": datetime.date(2024, 1, 5),
                "start_date_before_jail_credit": datetime.date(2024, 1, 10),
                "serving_end_date_exclusive": None,
                "parent_sentence_ids": [],
                "initial_time_served_days": 0,
                "min_term_years": 1,
                "min_term_months": 0,
                "min_term_days": 0,
                "max_term_years": 2,
                "max_term_months": 0,
                "max_term_days": 0,
                "statute": "50402",
                "is_aggregate": False,
                "aggregate_sentence_id": None,
                "offense_date": None,
                "offense_category": "UNKNOWN",
                "offense_groups": [],
                "offense_description": None,
                "osm_retro_date": None,
                "osm_parole_eligibility_date": None,
                "osm_projected_expiration_date": None,
                "osm_mandatory_parole_release_date": None,
                "osm_bottom_parole_eligibility_date": None,
                "case_number": "TEST-CASE-1",
                "offender_case_id": "900001",
            },
        ]

        with self.assertLogs(level="WARNING"), self.assertRaisesRegex(
            ValueError,
            r"^The query returned \[1\] sentence rows, but every resident was left "
            r"out\. Read the warning above for why\. If every resident has no "
            r"US_NV_OFFENDERID or more than one pseudonymized_id, check that "
            r"test-project\.static_reference_tables\.workflows_keys has exactly "
            r"one row with key resident_record_salt\.$",
        ):
            read_us_nv_resident_inputs(bq_client=bq_client, sandbox_dataset_prefix=None)


class SentenceInputsMaterializedDateTest(unittest.TestCase):
    """Tests for sentence_inputs_materialized_date."""

    def test_evening_rebuild_in_nevada_keeps_nevada_date(self) -> None:
        # 5:57 pm in Nevada on December 4 is already December 5 in UTC.
        bq_client = MagicMock()
        bq_client.get_table.return_value.modified = datetime.datetime(
            2026, 12, 5, 1, 57, tzinfo=datetime.timezone.utc
        )

        self.assertEqual(
            datetime.date(2026, 12, 4),
            sentence_inputs_materialized_date(
                bq_client=bq_client, sandbox_dataset_prefix=None
            ),
        )
