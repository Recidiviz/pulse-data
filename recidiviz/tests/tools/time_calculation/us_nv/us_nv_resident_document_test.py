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
"""Tests for us_nv_resident_document."""
import datetime
import json
import unittest

import attr

from recidiviz.common.constants.state.state_sentence import StateSentenceStatus
from recidiviz.sentence_calculator.engine.calculator import calculate_sentences
from recidiviz.sentence_calculator.models.inputs import SentenceType, Term
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaOffenseCategory,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue
from recidiviz.tools.time_calculation.us_nv.us_nv_resident_document import (
    build_calculated_us_nv_resident_document,
    build_calculation_error_us_nv_resident_document,
    build_derivation_node,
)
from recidiviz.tools.time_calculation.us_nv.us_nv_resident_inputs import (
    UsNvResidentInputs,
    UsNvSentenceInputRow,
)

_CALCULATED_DATE = datetime.date(2026, 12, 1)


_LAST_SYNCED_DATE = datetime.date(2026, 11, 30)


class BuildUsNvResidentDocumentTest(unittest.TestCase):
    """Tests for build_calculated_us_nv_resident_document and
    build_calculation_error_us_nv_resident_document."""

    def test_lwo_resident_has_no_sb_413_dates(self) -> None:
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
                    sentence_type=SentenceType.LWO,
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=datetime.date(2024, 1, 10),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=0, months=0, days=0),
                    max_term=Term(years=0, months=0, days=0),
                    offense_code="50402",
                    offense_date=datetime.date(2019, 4, 30),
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
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=3, months=0, days=0),
                    offense_code="50403",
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
                ),
            ],
        )

        document = build_calculated_us_nv_resident_document(
            resident=resident,
            result=calculate_sentences(
                resident.build_calculation_input(last_synced_date=_LAST_SYNCED_DATE),
                release_day_calendar=None,
            ),
            calculated_date=_CALCULATED_DATE,
        )

        self.assertEqual(
            {
                "pseudonymizedId": "pseudo-1",
                "fullName": {"givenNames": "TEST", "surname": "PERSON"},
                "ndocId": "1001",
                "bookingNumber": "501",
                "imprisonmentStatus": None,
                "custodyLevel": None,
                "facilityName": None,
                "safekeepingAgency": None,
                "isServingUnderSb413": False,
                "calculationStatus": "CALCULATED",
                "calculationErrors": [],
                # The LWO sentence rules out every date under both laws.
                "preSb413Dates": {
                    "bottomParoleEligibilityDate": {
                        "date": None,
                        "isNotApplicable": True,
                        "derivation": None,
                    },
                    "paroleEligibilityDate": {
                        "date": None,
                        "isNotApplicable": True,
                        "derivation": None,
                    },
                    "mandatoryParoleReleaseDate": {
                        "date": None,
                        "isNotApplicable": True,
                        "derivation": None,
                    },
                    "maxDischargeDate": {
                        "date": None,
                        "isNotApplicable": True,
                        "derivation": None,
                    },
                },
                "sb413CalculatedDate": "2026-12-01",
                "sb413Dates": {
                    "bottomParoleEligibilityDate": {
                        "date": None,
                        "isNotApplicable": True,
                        "derivation": None,
                    },
                    "paroleEligibilityDate": {
                        "date": None,
                        "isNotApplicable": True,
                        "derivation": None,
                    },
                    "mandatoryParoleReleaseDate": {
                        "date": None,
                        "isNotApplicable": True,
                        "derivation": None,
                    },
                    "maxDischargeDate": {
                        "date": None,
                        "isNotApplicable": True,
                        "derivation": None,
                    },
                },
                "sentences": [
                    {
                        "sequenceNumber": 1,
                        "offenseDescription": None,
                        "offenseCode": "50402",
                        "statute": None,
                        "caseNumber": None,
                        "minTerm": {"years": 0, "months": 0, "days": 0},
                        "maxTerm": {"years": 0, "months": 0, "days": 0},
                        "sentenceType": "LWO",
                        "beginDate": "2024-01-10",
                        "sentencedDate": "2024-01-05",
                        "jailCreditDays": 0,
                        "consecutiveToSequenceNumbers": [],
                        "isMinTermEligible": True,
                        "status": "ACTIVE",
                        "isControllingPed": True,
                        "isControllingPexd": True,
                        "felonyCategory": None,
                        "offenseGroup": None,
                        "offenseDate": "2019-04-30",
                        "enhancements": [],
                    },
                    # Never starts, since the LWO sentence before it never ends.
                    {
                        "sequenceNumber": 2,
                        "offenseDescription": None,
                        "offenseCode": "50403",
                        "statute": None,
                        "caseNumber": None,
                        "minTerm": {"years": 1, "months": 0, "days": 0},
                        "maxTerm": {"years": 3, "months": 0, "days": 0},
                        "sentenceType": "OTHER",
                        "beginDate": None,
                        "sentencedDate": "2024-01-05",
                        "jailCreditDays": 0,
                        "consecutiveToSequenceNumbers": [1],
                        "isMinTermEligible": False,
                        "status": "PENDING",
                        "isControllingPed": False,
                        "isControllingPexd": False,
                        "felonyCategory": None,
                        "offenseGroup": None,
                        "offenseDate": None,
                        "enhancements": [],
                    },
                ],
                "aggregates": [],
            },
            document,
        )

    def test_life_resident_gets_only_a_parole_eligibility_date(self) -> None:
        resident = UsNvResidentInputs(
            person_id=6,
            pseudonymized_id="pseudo-6",
            ndoc_id="1006",
            given_names="TEST",
            surname="PERSON",
            booking_number="506",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=61,
                    sentence_external_id="9061",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.LIFE,
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=datetime.date(2024, 1, 10),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=10, months=0, days=0),
                    max_term=Term(years=0, months=0, days=0),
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
                ),
            ],
        )

        document = build_calculated_us_nv_resident_document(
            resident=resident,
            result=calculate_sentences(
                resident.build_calculation_input(last_synced_date=_LAST_SYNCED_DATE),
                release_day_calendar=None,
            ),
            calculated_date=_CALCULATED_DATE,
        )

        self.assertEqual("CALCULATED", document["calculationStatus"])
        # A LIFE sentence never ends, so it has no PEXD or MPR, and it isn't an
        # aggregate, so it has no BPED. It goes to the calculator as category
        # UNKNOWN, so SB 413's reduction comes off the PED, though a LIFE sentence
        # is category A.
        self.assertEqual(
            {
                "bottomParoleEligibilityDate": None,
                "paroleEligibilityDate": "2030-07-10",
                "mandatoryParoleReleaseDate": None,
                "maxDischargeDate": None,
            },
            {field: dates["date"] for field, dates in document["sb413Dates"].items()},
        )
        self.assertEqual(
            {
                "bottomParoleEligibilityDate": False,
                "paroleEligibilityDate": False,
                "mandatoryParoleReleaseDate": True,
                "maxDischargeDate": True,
            },
            {
                field: dates["isNotApplicable"]
                for field, dates in document["sb413Dates"].items()
            },
        )

    def test_life_resident_with_no_min_term_has_no_parole_dates(self) -> None:
        """Nevada records life without parole as a LIFE sentence with no min term,
        so it rules out the PED and BPED under both laws, as an LWO sentence
        does."""
        resident = UsNvResidentInputs(
            person_id=7,
            pseudonymized_id="pseudo-7",
            ndoc_id="1007",
            given_names="TEST",
            surname="PERSON",
            booking_number="507",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=71,
                    sentence_external_id="9071",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.LIFE,
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=datetime.date(2024, 1, 10),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=0, months=0, days=0),
                    max_term=Term(years=0, months=0, days=0),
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
                ),
            ],
        )

        document = build_calculated_us_nv_resident_document(
            resident=resident,
            result=calculate_sentences(
                resident.build_calculation_input(last_synced_date=_LAST_SYNCED_DATE),
                release_day_calendar=None,
            ),
            calculated_date=_CALCULATED_DATE,
        )

        not_applicable = {"date": None, "isNotApplicable": True, "derivation": None}
        self.assertEqual(
            {
                "bottomParoleEligibilityDate": not_applicable,
                "paroleEligibilityDate": not_applicable,
                "mandatoryParoleReleaseDate": not_applicable,
                "maxDischargeDate": not_applicable,
            },
            document["sb413Dates"],
        )
        self.assertEqual(
            {
                "bottomParoleEligibilityDate": not_applicable,
                "paroleEligibilityDate": not_applicable,
                "mandatoryParoleReleaseDate": not_applicable,
                "maxDischargeDate": not_applicable,
            },
            document["preSb413Dates"],
        )

    def test_calculation_error_names_sentences_by_number(self) -> None:
        # Sentences 21 and 22 are inside aggregate 20, sentence 23 is
        # consecutive to the aggregate, and sentence 24 is consecutive to 21.
        # 21 and 22 have NDOC's aggregated status, so they show the aggregate's.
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
                    max_term=Term(years=0, months=0, days=0),
                    offense_code=None,
                    offense_date=None,
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description=None,
                    is_aggregate=True,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                    osm_mandatory_parole_release_date=None,
                    osm_bottom_parole_eligibility_date=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=21,
                    sentence_external_id="9021",
                    status=StateSentenceStatus.INTERNAL_UNKNOWN,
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
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description=None,
                    is_aggregate=False,
                    aggregate_sentence_id=20,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                    osm_mandatory_parole_release_date=None,
                    osm_bottom_parole_eligibility_date=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=22,
                    sentence_external_id="9022",
                    status=StateSentenceStatus.INTERNAL_UNKNOWN,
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
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description=None,
                    is_aggregate=False,
                    aggregate_sentence_id=20,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                    osm_mandatory_parole_release_date=None,
                    osm_bottom_parole_eligibility_date=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=23,
                    sentence_external_id="9023",
                    status=StateSentenceStatus.COMPLETED,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2022, 2, 1),
                    start_date_before_jail_credit=None,
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[20],
                    jail_credit_days=5,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=2, months=0, days=0),
                    offense_code="50404",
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
                ),
                UsNvSentenceInputRow(
                    sentence_id=24,
                    sentence_external_id="9024",
                    status=StateSentenceStatus.IMPOSED_PENDING_SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2023, 7, 1),
                    start_date_before_jail_credit=None,
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[21],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=2, months=0, days=0),
                    offense_code="50405",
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
                ),
            ],
        )

        document = build_calculation_error_us_nv_resident_document(
            resident=resident,
            calculation_error=ValueError(
                "Sentence [20] has an empty max term, so sentence [23] never starts."
            ),
        )

        self.assertEqual(
            {
                "pseudonymizedId": "pseudo-2",
                "fullName": {"givenNames": "TEST", "surname": "PERSON"},
                "ndocId": "1002",
                "bookingNumber": "502",
                "imprisonmentStatus": None,
                "custodyLevel": None,
                "facilityName": None,
                "safekeepingAgency": None,
                "isServingUnderSb413": False,
                "calculationStatus": "CALCULATION_ERROR",
                "calculationErrors": [
                    "Sentence (#2 + #3) has an empty max term, so sentence #1 "
                    "never starts."
                ],
                "preSb413Dates": None,
                "sb413CalculatedDate": None,
                "sb413Dates": None,
                "sentences": [
                    # Numbered 1, since it was imposed first.
                    {
                        "sequenceNumber": 1,
                        "offenseDescription": None,
                        "offenseCode": "50404",
                        "statute": None,
                        "caseNumber": None,
                        "minTerm": {"years": 1, "months": 0, "days": 0},
                        "maxTerm": {"years": 2, "months": 0, "days": 0},
                        "sentenceType": "OTHER",
                        "beginDate": None,
                        "sentencedDate": "2022-02-01",
                        "jailCreditDays": 5,
                        # Points at both sentences in the aggregate.
                        "consecutiveToSequenceNumbers": [2, 3],
                        "isMinTermEligible": False,
                        "status": "DISCHARGED",
                        "isControllingPed": False,
                        "isControllingPexd": False,
                        "felonyCategory": None,
                        "offenseGroup": None,
                        "offenseDate": None,
                        "enhancements": [],
                    },
                    {
                        "sequenceNumber": 2,
                        "offenseDescription": None,
                        "offenseCode": "50402",
                        "statute": None,
                        "caseNumber": None,
                        "minTerm": {"years": 1, "months": 0, "days": 0},
                        "maxTerm": {"years": 2, "months": 0, "days": 0},
                        "sentenceType": "OTHER",
                        "beginDate": "2023-06-01",
                        "sentencedDate": "2023-06-01",
                        "jailCreditDays": 0,
                        "consecutiveToSequenceNumbers": [],
                        "isMinTermEligible": False,
                        "status": "ACTIVE",
                        "isControllingPed": False,
                        "isControllingPexd": False,
                        "felonyCategory": None,
                        "offenseGroup": None,
                        "offenseDate": None,
                        "enhancements": [],
                    },
                    {
                        "sequenceNumber": 3,
                        "offenseDescription": None,
                        "offenseCode": "50403",
                        "statute": None,
                        "caseNumber": None,
                        "minTerm": {"years": 1, "months": 0, "days": 0},
                        "maxTerm": {"years": 3, "months": 0, "days": 0},
                        "sentenceType": "OTHER",
                        "beginDate": None,
                        "sentencedDate": "2023-06-01",
                        "jailCreditDays": 0,
                        "consecutiveToSequenceNumbers": [2],
                        "isMinTermEligible": False,
                        "status": "ACTIVE",
                        "isControllingPed": False,
                        "isControllingPexd": False,
                        "felonyCategory": None,
                        "offenseGroup": None,
                        "offenseDate": None,
                        "enhancements": [],
                    },
                    {
                        "sequenceNumber": 4,
                        "offenseDescription": None,
                        "offenseCode": "50405",
                        "statute": None,
                        "caseNumber": None,
                        "minTerm": {"years": 1, "months": 0, "days": 0},
                        "maxTerm": {"years": 2, "months": 0, "days": 0},
                        "sentenceType": "OTHER",
                        "beginDate": None,
                        "sentencedDate": "2023-07-01",
                        "jailCreditDays": 0,
                        # Its parent, #2, is inside the aggregate, so it follows
                        # the whole aggregate.
                        "consecutiveToSequenceNumbers": [2, 3],
                        "isMinTermEligible": False,
                        "status": "PENDING",
                        "isControllingPed": False,
                        "isControllingPexd": False,
                        "felonyCategory": None,
                        "offenseGroup": None,
                        "offenseDate": None,
                        "enhancements": [],
                    },
                ],
                "aggregates": [
                    {
                        "sequenceNumbers": [2, 3],
                        "status": "ACTIVE",
                        "isControllingPed": False,
                        "isControllingPexd": False,
                        "countyOfConviction": None,
                        "convictionDate": None,
                        "sentencingDate": "2023-06-01",
                        "retroDate": None,
                        "paroleEligibilityDate": None,
                        "maxDischargeDate": None,
                        "currentLawCredits": None,
                        "sb413Credits": None,
                    }
                ],
            },
            document,
        )

    def test_sentences_inside_aggregate_show_their_own_offense_descriptions(
        self,
    ) -> None:
        # Sentences 31 and 32 are inside aggregate 30, whose description is NDOC's
        # placeholder.
        resident = UsNvResidentInputs(
            person_id=3,
            pseudonymized_id="pseudo-3",
            ndoc_id="1003",
            given_names="TEST",
            surname="PERSON",
            booking_number="503",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=30,
                    sentence_external_id="9030",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2023, 6, 1),
                    start_date_before_jail_credit=datetime.date(2023, 6, 1),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=2, months=0, days=0),
                    max_term=Term(years=4, months=0, days=0),
                    offense_code=None,
                    offense_date=None,
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description="AGGREGATE",
                    is_aggregate=True,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                    osm_mandatory_parole_release_date=None,
                    osm_bottom_parole_eligibility_date=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=31,
                    sentence_external_id="9031",
                    status=StateSentenceStatus.INTERNAL_UNKNOWN,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2023, 6, 1),
                    start_date_before_jail_credit=None,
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
                    aggregate_sentence_id=30,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                    osm_mandatory_parole_release_date=None,
                    osm_bottom_parole_eligibility_date=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=32,
                    sentence_external_id="9032",
                    status=StateSentenceStatus.INTERNAL_UNKNOWN,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2023, 6, 1),
                    start_date_before_jail_credit=None,
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=2, months=0, days=0),
                    offense_code="50402",
                    offense_date=None,
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description="POSSESSION OF STOLEN PROPERTY",
                    is_aggregate=False,
                    aggregate_sentence_id=30,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                    osm_mandatory_parole_release_date=None,
                    osm_bottom_parole_eligibility_date=None,
                ),
            ],
        )

        document = build_calculation_error_us_nv_resident_document(
            resident=resident,
            calculation_error=ValueError("Sentence [30] can't be calculated."),
        )

        self.assertEqual(
            {
                "pseudonymizedId": "pseudo-3",
                "fullName": {"givenNames": "TEST", "surname": "PERSON"},
                "ndocId": "1003",
                "bookingNumber": "503",
                "imprisonmentStatus": None,
                "custodyLevel": None,
                "facilityName": None,
                "safekeepingAgency": None,
                "isServingUnderSb413": False,
                "calculationStatus": "CALCULATION_ERROR",
                "calculationErrors": ["Sentence (#1 + #2) can't be calculated."],
                "preSb413Dates": None,
                "sb413CalculatedDate": None,
                "sb413Dates": None,
                "sentences": [
                    {
                        "sequenceNumber": 1,
                        "offenseDescription": "BURGLARY OF A BUSINESS",
                        "offenseCode": "50402",
                        "statute": None,
                        "caseNumber": None,
                        "minTerm": {"years": 1, "months": 0, "days": 0},
                        "maxTerm": {"years": 2, "months": 0, "days": 0},
                        "sentenceType": "OTHER",
                        "beginDate": None,
                        "sentencedDate": "2023-06-01",
                        "jailCreditDays": 0,
                        "consecutiveToSequenceNumbers": [],
                        "isMinTermEligible": False,
                        "status": "ACTIVE",
                        "isControllingPed": False,
                        "isControllingPexd": False,
                        "felonyCategory": None,
                        "offenseGroup": None,
                        "offenseDate": None,
                        "enhancements": [],
                    },
                    {
                        "sequenceNumber": 2,
                        "offenseDescription": "POSSESSION OF STOLEN PROPERTY",
                        "offenseCode": "50402",
                        "statute": None,
                        "caseNumber": None,
                        "minTerm": {"years": 1, "months": 0, "days": 0},
                        "maxTerm": {"years": 2, "months": 0, "days": 0},
                        "sentenceType": "OTHER",
                        "beginDate": None,
                        "sentencedDate": "2023-06-01",
                        "jailCreditDays": 0,
                        "consecutiveToSequenceNumbers": [],
                        "isMinTermEligible": False,
                        "status": "ACTIVE",
                        "isControllingPed": False,
                        "isControllingPexd": False,
                        "felonyCategory": None,
                        "offenseGroup": None,
                        "offenseDate": None,
                        "enhancements": [],
                    },
                ],
                # The aggregate's placeholder description isn't on the page.
                "aggregates": [
                    {
                        "sequenceNumbers": [1, 2],
                        "status": "ACTIVE",
                        "isControllingPed": False,
                        "isControllingPexd": False,
                        "countyOfConviction": None,
                        "convictionDate": None,
                        "sentencingDate": "2023-06-01",
                        "retroDate": None,
                        "paroleEligibilityDate": None,
                        "maxDischargeDate": None,
                        "currentLawCredits": None,
                        "sb413Credits": None,
                    }
                ],
            },
            document,
        )

    def test_calculated_resident_gets_its_sb_413_dates(self) -> None:
        resident = UsNvResidentInputs(
            person_id=3,
            pseudonymized_id="pseudo-3",
            ndoc_id="1003",
            given_names="TEST",
            surname="PERSON",
            booking_number="503",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=98765,
                    sentence_external_id="9031",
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
                ),
            ],
        )

        document = build_calculated_us_nv_resident_document(
            resident=resident,
            result=calculate_sentences(
                resident.build_calculation_input(last_synced_date=_LAST_SYNCED_DATE),
                release_day_calendar=None,
            ),
            calculated_date=_CALCULATED_DATE,
        )

        self.assertEqual("CALCULATED", document["calculationStatus"])
        self.assertEqual(
            {
                # Only an aggregate gets a BPED.
                "bottomParoleEligibilityDate": None,
                "paroleEligibilityDate": "2024-09-02",
                "mandatoryParoleReleaseDate": "2024-12-21",
                "maxDischargeDate": "2025-12-21",
            },
            {field: dates["date"] for field, dates in document["sb413Dates"].items()},
        )
        self.assertFalse(
            any(dates["isNotApplicable"] for dates in document["sb413Dates"].values())
        )
        # The derivation trees are the calculator's and too large to spell out.
        # They should name the sentence by its number, never its sentence ID.
        derivations = json.dumps(
            [dates["derivation"] for dates in document["sb413Dates"].values()]
        )
        self.assertIn('"#1.adjusted_min_days"', derivations)
        self.assertNotIn("98765", derivations)
        self.assertEqual(
            [
                {
                    "sequenceNumber": 1,
                    "offenseDescription": None,
                    "offenseCode": "50402",
                    "statute": None,
                    "caseNumber": None,
                    "minTerm": {"years": 1, "months": 0, "days": 0},
                    "maxTerm": {"years": 3, "months": 0, "days": 0},
                    "sentenceType": "OTHER",
                    "beginDate": "2024-01-10",
                    "sentencedDate": "2024-01-05",
                    "jailCreditDays": 0,
                    "consecutiveToSequenceNumbers": [],
                    "isMinTermEligible": True,
                    "status": "ACTIVE",
                    "isControllingPed": True,
                    "isControllingPexd": True,
                    "felonyCategory": None,
                    "offenseGroup": None,
                    "offenseDate": None,
                    "enhancements": [],
                }
            ],
            document["sentences"],
        )

    def test_parent_missing_from_rows_is_left_out(self) -> None:
        # Sentence 52's parent, 7777, isn't in the resident's rows. Sentence 51
        # has no imposed date, so it's numbered last.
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
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=None,
                    start_date_before_jail_credit=datetime.date(2024, 1, 10),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=2, months=0, days=0),
                    offense_code="50402",
                    offense_date=None,
                    offense_category=NevadaOffenseCategory.CATEGORY_B,
                    offense_groups=["DRUG", "VIOLENCE"],
                    offense_description=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=None,
                    osm_projected_expiration_date=None,
                    osm_mandatory_parole_release_date=None,
                    osm_bottom_parole_eligibility_date=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=52,
                    sentence_external_id="9052",
                    status=StateSentenceStatus.IMPOSED_PENDING_SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=None,
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[7777],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=2, months=0, days=0),
                    offense_code="50403",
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
                ),
            ],
        )

        document = build_calculation_error_us_nv_resident_document(
            resident=resident,
            calculation_error=ValueError(
                "Could not find a sentence associated with sentence ID [7777]"
            ),
        )

        self.assertEqual(
            {
                "pseudonymizedId": "pseudo-5",
                "fullName": {"givenNames": "TEST", "surname": "PERSON"},
                "ndocId": "1005",
                "bookingNumber": "505",
                "imprisonmentStatus": None,
                "custodyLevel": None,
                "facilityName": None,
                "safekeepingAgency": None,
                "isServingUnderSb413": False,
                "calculationStatus": "CALCULATION_ERROR",
                "calculationErrors": [
                    "Could not find a sentence associated with sentence ID [7777]"
                ],
                "preSb413Dates": None,
                "sb413CalculatedDate": None,
                "sb413Dates": None,
                "sentences": [
                    {
                        "sequenceNumber": 1,
                        "offenseDescription": None,
                        "offenseCode": "50403",
                        "statute": None,
                        "caseNumber": None,
                        "minTerm": {"years": 1, "months": 0, "days": 0},
                        "maxTerm": {"years": 2, "months": 0, "days": 0},
                        "sentenceType": "OTHER",
                        "beginDate": None,
                        "sentencedDate": "2024-01-05",
                        "jailCreditDays": 0,
                        "consecutiveToSequenceNumbers": [],
                        "isMinTermEligible": False,
                        "status": "PENDING",
                        "isControllingPed": False,
                        "isControllingPexd": False,
                        "felonyCategory": None,
                        "offenseGroup": None,
                        "offenseDate": None,
                        "enhancements": [],
                    },
                    {
                        "sequenceNumber": 2,
                        "offenseDescription": None,
                        "offenseCode": "50402",
                        "statute": None,
                        "caseNumber": None,
                        "minTerm": {"years": 1, "months": 0, "days": 0},
                        "maxTerm": {"years": 2, "months": 0, "days": 0},
                        "sentenceType": "OTHER",
                        "beginDate": "2024-01-10",
                        "sentencedDate": None,
                        "jailCreditDays": 0,
                        "consecutiveToSequenceNumbers": [],
                        "isMinTermEligible": False,
                        "status": "ACTIVE",
                        "isControllingPed": False,
                        "isControllingPexd": False,
                        "felonyCategory": "B",
                        "offenseGroup": "DRUG, VIOLENCE",
                        "offenseDate": None,
                        "enhancements": [],
                    },
                ],
                "aggregates": [],
            },
            document,
        )

    def test_aggregate_gets_osm_dates_and_sb_413_credits(self) -> None:
        # Aggregate 40 combines sentences 41 and 42, and counts its 1 and 3 year
        # terms from its RETRO date, 2024-01-22. Both terms span 2024-02-29.
        def row(
            *, sentence_id: int, is_aggregate: bool, osm_date: datetime.date
        ) -> UsNvSentenceInputRow:
            return UsNvSentenceInputRow(
                sentence_id=sentence_id,
                sentence_external_id=f"90{sentence_id}",
                status=(
                    StateSentenceStatus.SERVING
                    if is_aggregate
                    else StateSentenceStatus.INTERNAL_UNKNOWN
                ),
                sentence_type=SentenceType.OTHER,
                imposed_date=datetime.date(2024, 1, sentence_id - 35),
                start_date_before_jail_credit=datetime.date(2024, 2, 1),
                actual_end_date_exclusive=None,
                parent_sentence_ids=[],
                jail_credit_days=10,
                min_term=Term(years=1, months=0, days=0),
                max_term=Term(years=3, months=0, days=0),
                offense_code=None if is_aggregate else f"504{sentence_id}",
                offense_date=None,
                offense_category=NevadaOffenseCategory.UNKNOWN,
                offense_groups=[],
                offense_description=None,
                is_aggregate=is_aggregate,
                aggregate_sentence_id=None if is_aggregate else 40,
                osm_retro_date=datetime.date(2024, 1, 22),
                osm_parole_eligibility_date=osm_date,
                osm_projected_expiration_date=osm_date,
                osm_mandatory_parole_release_date=None,
                osm_bottom_parole_eligibility_date=None,
            )

        resident = UsNvResidentInputs(
            person_id=4,
            pseudonymized_id="pseudo-4",
            ndoc_id="1004",
            given_names="TEST",
            surname="PERSON",
            booking_number="504",
            sentence_rows=[
                row(
                    sentence_id=40,
                    is_aggregate=True,
                    osm_date=datetime.date(2025, 3, 1),
                ),
                row(
                    sentence_id=41,
                    is_aggregate=False,
                    osm_date=datetime.date(2040, 1, 1),
                ),
                row(
                    sentence_id=42,
                    is_aggregate=False,
                    osm_date=datetime.date(2040, 1, 1),
                ),
            ],
        )

        document = build_calculated_us_nv_resident_document(
            resident=resident,
            result=calculate_sentences(
                resident.build_calculation_input(last_synced_date=_LAST_SYNCED_DATE),
                release_day_calendar=None,
            ),
            calculated_date=_CALCULATED_DATE,
        )

        self.assertEqual(
            [
                {
                    "sequenceNumbers": [1, 2],
                    "status": "ACTIVE",
                    "isControllingPed": True,
                    "isControllingPexd": True,
                    "countyOfConviction": None,
                    "convictionDate": None,
                    "sentencingDate": "2024-01-05",
                    "retroDate": "2024-01-22",
                    "paroleEligibilityDate": "2025-03-01",
                    "maxDischargeDate": "2025-03-01",
                    "currentLawCredits": None,
                    # 366 min term days less int(366 × 0.65) = 237, and 1,096 max
                    # term days less int(1,096 × 0.65) = 712. Jail credit doesn't
                    # count.
                    "sb413Credits": {
                        "offMaxTermPercent": 35.0,
                        "offMaxTermDays": 384,
                        "offMinTermDays": 129,
                    },
                }
            ],
            document["aggregates"],
        )

    def test_osm_dates_are_the_latest_of_unfinished_sentences(self) -> None:
        # Aggregate 30 combines sentences 31 and 32, and sentence 33 runs
        # concurrently. Sentences 31, 32, and the completed sentence 34 have later
        # dates, which don't count. Sentence 33 has the latest MPR, while the
        # aggregate has the latest PED and the only BPED.
        resident = UsNvResidentInputs(
            person_id=3,
            pseudonymized_id="pseudo-3",
            ndoc_id="1003",
            given_names="TEST",
            surname="PERSON",
            booking_number="503",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=30,
                    sentence_external_id="9030",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=datetime.date(2024, 2, 1),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=3, months=0, days=0),
                    offense_code=None,
                    offense_date=None,
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description=None,
                    is_aggregate=True,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=datetime.date(2030, 1, 1),
                    osm_projected_expiration_date=datetime.date(2035, 1, 1),
                    osm_mandatory_parole_release_date=datetime.date(2033, 1, 1),
                    osm_bottom_parole_eligibility_date=datetime.date(2028, 1, 1),
                ),
                UsNvSentenceInputRow(
                    sentence_id=31,
                    sentence_external_id="9031",
                    status=StateSentenceStatus.INTERNAL_UNKNOWN,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 6),
                    start_date_before_jail_credit=datetime.date(2024, 2, 1),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=3, months=0, days=0),
                    offense_code="50431",
                    offense_date=None,
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description=None,
                    is_aggregate=False,
                    aggregate_sentence_id=30,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=datetime.date(2040, 1, 1),
                    osm_projected_expiration_date=datetime.date(2040, 1, 1),
                    osm_mandatory_parole_release_date=datetime.date(2039, 1, 1),
                    osm_bottom_parole_eligibility_date=datetime.date(2038, 1, 1),
                ),
                UsNvSentenceInputRow(
                    sentence_id=32,
                    sentence_external_id="9032",
                    status=StateSentenceStatus.INTERNAL_UNKNOWN,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 7),
                    start_date_before_jail_credit=datetime.date(2024, 2, 1),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=3, months=0, days=0),
                    offense_code="50432",
                    offense_date=None,
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description=None,
                    is_aggregate=False,
                    aggregate_sentence_id=30,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=datetime.date(2040, 1, 1),
                    osm_projected_expiration_date=datetime.date(2040, 1, 1),
                    osm_mandatory_parole_release_date=datetime.date(2039, 1, 1),
                    osm_bottom_parole_eligibility_date=datetime.date(2038, 1, 1),
                ),
                UsNvSentenceInputRow(
                    sentence_id=33,
                    sentence_external_id="9033",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 8),
                    start_date_before_jail_credit=datetime.date(2024, 2, 1),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=3, months=0, days=0),
                    offense_code="50433",
                    offense_date=None,
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=datetime.date(2029, 6, 1),
                    osm_projected_expiration_date=datetime.date(2036, 1, 1),
                    osm_mandatory_parole_release_date=datetime.date(2034, 6, 1),
                    osm_bottom_parole_eligibility_date=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=34,
                    sentence_external_id="9034",
                    status=StateSentenceStatus.COMPLETED,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 9),
                    start_date_before_jail_credit=datetime.date(2024, 2, 1),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=3, months=0, days=0),
                    offense_code="50434",
                    offense_date=None,
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=datetime.date(2041, 1, 1),
                    osm_projected_expiration_date=datetime.date(2041, 1, 1),
                    osm_mandatory_parole_release_date=datetime.date(2040, 6, 1),
                    osm_bottom_parole_eligibility_date=datetime.date(2039, 1, 1),
                ),
            ],
        )

        document = build_calculation_error_us_nv_resident_document(
            resident=resident, calculation_error=ValueError("Sentence [33] is bad.")
        )

        self.assertEqual(
            {
                "bottomParoleEligibilityDate": {
                    "date": "2028-01-01",
                    "isNotApplicable": False,
                    "derivation": None,
                },
                "paroleEligibilityDate": {
                    "date": "2030-01-01",
                    "isNotApplicable": False,
                    "derivation": None,
                },
                "mandatoryParoleReleaseDate": {
                    "date": "2034-06-01",
                    "isNotApplicable": False,
                    "derivation": None,
                },
                "maxDischargeDate": {
                    "date": "2036-01-01",
                    "isNotApplicable": False,
                    "derivation": None,
                },
            },
            document["preSb413Dates"],
        )

    def test_osm_dates_a_no_end_sentence_rules_out_are_not_applicable(
        self,
    ) -> None:
        # Each resident also serves a concurrent sentence that has OSM dates,
        # which don't count where the no end sentence rules the date out.
        life_resident = UsNvResidentInputs(
            person_id=4,
            pseudonymized_id="pseudo-4",
            ndoc_id="1004",
            given_names="TEST",
            surname="PERSON",
            booking_number="504",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=40,
                    sentence_external_id="9040",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.LIFE,
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=datetime.date(2024, 2, 1),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=10, months=0, days=0),
                    max_term=Term(years=0, months=0, days=0),
                    offense_code="50440",
                    offense_date=None,
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=datetime.date(2034, 2, 1),
                    osm_projected_expiration_date=None,
                    osm_mandatory_parole_release_date=None,
                    osm_bottom_parole_eligibility_date=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=41,
                    sentence_external_id="9041",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=datetime.date(2024, 2, 1),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=10, months=0, days=0),
                    max_term=Term(years=12, months=0, days=0),
                    offense_code="50441",
                    offense_date=None,
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=datetime.date(2034, 1, 1),
                    osm_projected_expiration_date=datetime.date(2036, 1, 1),
                    osm_mandatory_parole_release_date=datetime.date(2035, 1, 1),
                    # A simplified fixture. In NDOC's data only aggregates have a
                    # BPED, but this plain sentence has one so the test can check
                    # when the BPED is not applicable.
                    osm_bottom_parole_eligibility_date=datetime.date(2033, 1, 1),
                ),
            ],
        )
        lwo_resident = attr.evolve(
            life_resident,
            sentence_rows=[
                attr.evolve(
                    life_resident.sentence_rows[0], sentence_type=SentenceType.LWO
                ),
                life_resident.sentence_rows[1],
            ],
        )

        self.assertEqual(
            [
                {
                    "bottomParoleEligibilityDate": ("2033-01-01", False),
                    "paroleEligibilityDate": ("2034-02-01", False),
                    "mandatoryParoleReleaseDate": (None, True),
                    "maxDischargeDate": (None, True),
                },
                {
                    "bottomParoleEligibilityDate": (None, True),
                    "paroleEligibilityDate": (None, True),
                    "mandatoryParoleReleaseDate": (None, True),
                    "maxDischargeDate": (None, True),
                },
            ],
            [
                {
                    field: (dates["date"], dates["isNotApplicable"])
                    for field, dates in build_calculation_error_us_nv_resident_document(
                        resident=resident, calculation_error=ValueError("Bad.")
                    )["preSb413Dates"].items()
                }
                for resident in [life_resident, lwo_resident]
            ],
        )

    def test_every_sentence_status_gets_a_page_status(self) -> None:
        expected_page_statuses = {
            StateSentenceStatus.AMENDED: "ACTIVE",
            StateSentenceStatus.COMMUTED: "ACTIVE",
            StateSentenceStatus.SANCTIONED: "ACTIVE",
            StateSentenceStatus.SERVING: "ACTIVE",
            StateSentenceStatus.IMPOSED_PENDING_SERVING: "PENDING",
            StateSentenceStatus.COMPLETED: "DISCHARGED",
            StateSentenceStatus.DEATH: "DISCHARGED",
            StateSentenceStatus.EXECUTION: "DISCHARGED",
            StateSentenceStatus.PARDONED: "DISCHARGED",
            StateSentenceStatus.REVOKED: "DISCHARGED",
            StateSentenceStatus.VACATED: "OVERTURNED",
            StateSentenceStatus.EXTERNAL_UNKNOWN: "UNKNOWN",
            StateSentenceStatus.INTERNAL_UNKNOWN: "UNKNOWN",
            StateSentenceStatus.NON_CREDIT_SERVING: "UNKNOWN",
            StateSentenceStatus.PENDING: "UNKNOWN",
            StateSentenceStatus.PRESENT_WITHOUT_INFO: "UNKNOWN",
            StateSentenceStatus.SUSPENDED: "UNKNOWN",
        }
        self.assertEqual(set(StateSentenceStatus), set(expected_page_statuses))

        for status, expected_page_status in expected_page_statuses.items():
            resident = UsNvResidentInputs(
                person_id=6,
                pseudonymized_id="pseudo-6",
                ndoc_id="1006",
                given_names="TEST",
                surname="PERSON",
                booking_number="506",
                sentence_rows=[
                    UsNvSentenceInputRow(
                        sentence_id=61,
                        sentence_external_id="9061",
                        status=status,
                        sentence_type=SentenceType.OTHER,
                        imposed_date=datetime.date(2024, 1, 5),
                        start_date_before_jail_credit=None,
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
                    ),
                ],
            )

            document = build_calculation_error_us_nv_resident_document(
                resident=resident, calculation_error=ValueError("Test error")
            )

            self.assertEqual(
                expected_page_status, document["sentences"][0]["status"], status
            )

    def test_sentence_type_reaches_the_page(self) -> None:
        sentence_types: list[SentenceType | None] = [*SentenceType, None]
        for sentence_type in sentence_types:
            resident = UsNvResidentInputs(
                person_id=7,
                pseudonymized_id="pseudo-7",
                ndoc_id="1007",
                given_names="TEST",
                surname="PERSON",
                booking_number="507",
                sentence_rows=[
                    UsNvSentenceInputRow(
                        sentence_id=71,
                        sentence_external_id="9071",
                        status=StateSentenceStatus.SERVING,
                        sentence_type=sentence_type,
                        imposed_date=datetime.date(2024, 1, 5),
                        start_date_before_jail_credit=None,
                        actual_end_date_exclusive=None,
                        parent_sentence_ids=[],
                        jail_credit_days=0,
                        min_term=Term(years=0, months=0, days=0),
                        max_term=Term(years=0, months=0, days=0),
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
                    ),
                ],
            )

            document = build_calculation_error_us_nv_resident_document(
                resident=resident, calculation_error=ValueError("Test error")
            )

            self.assertEqual(
                sentence_type.value if sentence_type else None,
                document["sentences"][0]["sentenceType"],
                sentence_type,
            )

    def test_sentence_shows_its_imposed_date_as_its_sentenced_date(self) -> None:
        for imposed_date, expected in [
            (datetime.date(2021, 3, 9), "2021-03-09"),
            (None, None),
        ]:
            resident = UsNvResidentInputs(
                person_id=7,
                pseudonymized_id="pseudo-7",
                ndoc_id="1007",
                given_names="TEST",
                surname="PERSON",
                booking_number="507",
                sentence_rows=[
                    UsNvSentenceInputRow(
                        sentence_id=71,
                        sentence_external_id="9071",
                        status=StateSentenceStatus.SERVING,
                        sentence_type=SentenceType.OTHER,
                        imposed_date=imposed_date,
                        start_date_before_jail_credit=datetime.date(2021, 4, 1),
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
                    ),
                ],
            )

            document = build_calculation_error_us_nv_resident_document(
                resident=resident, calculation_error=ValueError("Test error")
            )

            self.assertEqual(
                expected, document["sentences"][0]["sentencedDate"], imposed_date
            )

    def test_aggregate_with_no_imposed_date_has_no_sentencing_date(self) -> None:
        # Aggregate 80 has no imposed date, though its sentences 81 and 82 have one.
        def row(*, sentence_id: int, is_aggregate: bool) -> UsNvSentenceInputRow:
            return UsNvSentenceInputRow(
                sentence_id=sentence_id,
                sentence_external_id=f"90{sentence_id}",
                status=StateSentenceStatus.SERVING,
                sentence_type=SentenceType.OTHER,
                imposed_date=None if is_aggregate else datetime.date(2022, 5, 3),
                start_date_before_jail_credit=datetime.date(2022, 6, 1),
                actual_end_date_exclusive=None,
                parent_sentence_ids=[],
                jail_credit_days=0,
                min_term=Term(years=1, months=0, days=0),
                max_term=Term(years=2, months=0, days=0),
                offense_code=None if is_aggregate else f"504{sentence_id}",
                offense_date=None,
                offense_category=NevadaOffenseCategory.UNKNOWN,
                offense_groups=[],
                offense_description=None,
                is_aggregate=is_aggregate,
                aggregate_sentence_id=None if is_aggregate else 80,
                osm_retro_date=None,
                osm_parole_eligibility_date=None,
                osm_projected_expiration_date=None,
                osm_mandatory_parole_release_date=None,
                osm_bottom_parole_eligibility_date=None,
            )

        resident = UsNvResidentInputs(
            person_id=8,
            pseudonymized_id="pseudo-8",
            ndoc_id="1008",
            given_names="TEST",
            surname="PERSON",
            booking_number="508",
            sentence_rows=[
                row(sentence_id=80, is_aggregate=True),
                row(sentence_id=81, is_aggregate=False),
                row(sentence_id=82, is_aggregate=False),
            ],
        )

        document = build_calculation_error_us_nv_resident_document(
            resident=resident, calculation_error=ValueError("Test error")
        )

        self.assertEqual([1, 2], document["aggregates"][0]["sequenceNumbers"])
        self.assertIsNone(document["aggregates"][0]["sentencingDate"])
        self.assertEqual("2022-05-03", document["sentences"][0]["sentencedDate"])


class BuildDerivationNodeTest(unittest.TestCase):
    """Tests for build_derivation_node."""

    def test_sentence_ids_become_sentence_numbers(self) -> None:
        start_date = TrackedValue.input(datetime.date(2024, 1, 10), "11.start_date")
        ped = TrackedValue(
            value=datetime.date(2024, 9, 2),
            label="11.ped",
            sources=(
                start_date,
                TrackedValue(
                    value=237,
                    label="11.adjusted_min_days",
                    sources=(start_date,),
                    rule_name="standard_term_reduction",
                    formula="int(366 × 0.65) = 237",
                ),
            ),
            formula="11.start_date + 11.adjusted_min_days - 1 day",
        )

        self.assertEqual(
            {
                "label": "#3.ped",
                "value": "2024-09-02",
                "formula": "#3.start_date + #3.adjusted_min_days - 1 day",
                "rule": None,
                "derivedFrom": [
                    {
                        "label": "#3.start_date",
                        "value": "2024-01-10",
                        "formula": None,
                        "rule": None,
                        "derivedFrom": [],
                    },
                    {
                        "label": "#3.adjusted_min_days",
                        "value": 237,
                        "formula": "int(366 × 0.65) = 237",
                        "rule": "standard_term_reduction",
                        "derivedFrom": [
                            {
                                "label": "#3.start_date",
                                "value": "2024-01-10",
                                "formula": None,
                                "rule": None,
                                "derivedFrom": [],
                            }
                        ],
                    },
                ],
            },
            build_derivation_node(ped.to_derivation_tree(), display_names={"11": "#3"}),
        )
