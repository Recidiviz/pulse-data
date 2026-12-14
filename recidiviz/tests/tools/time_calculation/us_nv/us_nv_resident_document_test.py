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
from recidiviz.sentence_calculator.models.outputs import (
    TrackedLongestSentencePath,
    TrackedProjectedDates,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaOffenseCategory,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue
from recidiviz.tools.time_calculation.us_nv.us_nv_resident_document import (
    _sb_413_sentence_dates,
    build_calculated_us_nv_resident_document,
    build_calculation_error_us_nv_resident_document,
    build_derivation_node,
)
from recidiviz.tools.time_calculation.us_nv.us_nv_resident_inputs import (
    UsNvResidentInputs,
    UsNvSentenceInputRow,
)
from recidiviz.utils.types import assert_type

_CALCULATED_DATE = datetime.date(2026, 12, 1)


_LAST_SYNCED_DATE = datetime.date(2026, 11, 30)

# Pass as a date to _sentence_dates for a date the page marks not applicable.
_NOT_APPLICABLE = "NOT_APPLICABLE"


def _sentence_date(date: str | None) -> dict[str, str | bool | None]:
    """Returns date, an ISO date, None, or _NOT_APPLICABLE, as the residents
    file writes one of a sentence's dates."""
    if date == _NOT_APPLICABLE:
        return {"date": None, "isNotApplicable": True, "derivation": None}
    return {"date": date, "isNotApplicable": False, "derivation": None}


def _sentence_dates(
    *, ped: str | None, pexd: str | None
) -> dict[str, dict[str, str | bool | None]]:
    """Returns the PED and PEXD of a sentence or aggregate under one law, as the
    residents file writes them. Each is an ISO date, None, or _NOT_APPLICABLE."""
    return {
        "paroleEligibilityDate": _sentence_date(ped),
        "maxDischargeDate": _sentence_date(pexd),
    }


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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
                ),
            ],
        )

        # The calculator returns no SB 413 dates, so none is dropped.
        with self.assertNoLogs(level="WARNING"):
            document = build_calculated_us_nv_resident_document(
                resident=resident,
                result=calculate_sentences(
                    resident.build_calculation_input(
                        last_synced_date=_LAST_SYNCED_DATE
                    ),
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
                        "offenderCaseId": None,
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
                        # The LWO sentence rules out both dates under both laws.
                        "preSb413Dates": _sentence_dates(
                            ped=_NOT_APPLICABLE, pexd=_NOT_APPLICABLE
                        ),
                        "sb413Dates": _sentence_dates(
                            ped=_NOT_APPLICABLE, pexd=_NOT_APPLICABLE
                        ),
                    },
                    # Never starts, since the LWO sentence before it never ends.
                    {
                        "sequenceNumber": 2,
                        "offenseDescription": None,
                        "offenseCode": "50403",
                        "statute": None,
                        "caseNumber": None,
                        "offenderCaseId": None,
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
                        # OSM has no dates for it. It never starts, so it
                        # can't have SB 413 dates.
                        "preSb413Dates": _sentence_dates(ped=None, pexd=None),
                        "sb413Dates": _sentence_dates(
                            ped=_NOT_APPLICABLE, pexd=_NOT_APPLICABLE
                        ),
                    },
                ],
                "aggregates": [],
            },
            document,
        )

    def test_bped_the_sentences_rule_out_is_dropped_with_a_warning(self) -> None:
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
                    case_number=None,
                    offender_case_id=None,
                ),
            ],
        )
        result = calculate_sentences(
            resident.build_calculation_input(last_synced_date=_LAST_SYNCED_DATE),
            release_day_calendar=None,
        )
        # An LWO sentence rules out a BPED, but the calculator returns one.
        result_with_bped = attr.evolve(
            result,
            projected_dates=attr.evolve(
                assert_type(result.projected_dates, TrackedProjectedDates),
                dates={
                    "base_parole_eligibility_date": TrackedValue.input(
                        datetime.date(2030, 1, 10), "base_parole_eligibility_date"
                    ),
                },
            ),
        )

        with self.assertLogs(level="WARNING") as logs:
            document = build_calculated_us_nv_resident_document(
                resident=resident,
                result=result_with_bped,
                calculated_date=_CALCULATED_DATE,
            )

        self.assertEqual(
            [
                "WARNING:root:Person [1] has an SB 413 [bottomParoleEligibilityDate] "
                "although their sentences mean they can't have one. Dropping the "
                "date."
            ],
            logs.output,
        )
        self.assertEqual("CALCULATED", document["calculationStatus"])
        self.assertEqual(
            {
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
            document["sb413Dates"],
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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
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
                        "offenderCaseId": None,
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
                        # The sentence is finished, so it has no dates of its own.
                        "preSb413Dates": None,
                        "sb413Dates": None,
                    },
                    {
                        "sequenceNumber": 2,
                        "offenseDescription": None,
                        "offenseCode": "50402",
                        "statute": None,
                        "caseNumber": None,
                        "offenderCaseId": None,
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
                        "preSb413Dates": None,
                        "sb413Dates": None,
                    },
                    {
                        "sequenceNumber": 3,
                        "offenseDescription": None,
                        "offenseCode": "50403",
                        "statute": None,
                        "caseNumber": None,
                        "offenderCaseId": None,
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
                        "preSb413Dates": None,
                        "sb413Dates": None,
                    },
                    {
                        "sequenceNumber": 4,
                        "offenseDescription": None,
                        "offenseCode": "50405",
                        "statute": None,
                        "caseNumber": None,
                        "offenderCaseId": None,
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
                        "preSb413Dates": _sentence_dates(ped=None, pexd=None),
                        "sb413Dates": None,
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
                        "preSb413Dates": _sentence_dates(ped=None, pexd=None),
                        "sb413Dates": None,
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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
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
                        "offenderCaseId": None,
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
                        "preSb413Dates": None,
                        "sb413Dates": None,
                    },
                    {
                        "sequenceNumber": 2,
                        "offenseDescription": "POSSESSION OF STOLEN PROPERTY",
                        "offenseCode": "50402",
                        "statute": None,
                        "caseNumber": None,
                        "offenderCaseId": None,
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
                        "preSb413Dates": None,
                        "sb413Dates": None,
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
                        "preSb413Dates": _sentence_dates(ped=None, pexd=None),
                        "sb413Dates": None,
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
                    case_number=None,
                    offender_case_id=None,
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
                    "offenderCaseId": None,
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
                    "preSb413Dates": _sentence_dates(ped=None, pexd=None),
                    # The resident's dates, since this is their only sentence.
                    "sb413Dates": _sentence_dates(ped="2024-09-02", pexd="2025-12-21"),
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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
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
                        "offenderCaseId": None,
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
                        "preSb413Dates": _sentence_dates(ped=None, pexd=None),
                        "sb413Dates": None,
                    },
                    {
                        "sequenceNumber": 2,
                        "offenseDescription": None,
                        "offenseCode": "50402",
                        "statute": None,
                        "caseNumber": None,
                        "offenderCaseId": None,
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
                        "preSb413Dates": _sentence_dates(ped=None, pexd=None),
                        "sb413Dates": None,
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
                case_number=None,
                offender_case_id=None,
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
                    "preSb413Dates": _sentence_dates(
                        ped="2025-03-01", pexd="2025-03-01"
                    ),
                    # Its adjusted terms of 237 - 10 = 227 and 712 - 10 = 702
                    # days, counted from 2024-02-01.
                    "sb413Dates": _sentence_dates(ped="2024-09-14", pexd="2026-01-02"),
                }
            ],
            document["aggregates"],
        )
        # The sentences inside the aggregate get no dates of their own under
        # either law, though OSM dates them, since the page shows only the
        # aggregate's.
        self.assertEqual(
            [None, None],
            [sentence["preSb413Dates"] for sentence in document["sentences"]],
        )
        self.assertEqual(
            [None, None],
            [sentence["sb413Dates"] for sentence in document["sentences"]],
        )

    def test_each_sentence_gets_its_own_dates_under_both_laws(self) -> None:
        # Sentence 72 runs consecutive to sentence 71, so it starts the day after
        # sentence 71's SB 413 PEXD, 2025-12-21.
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
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=datetime.date(2024, 1, 10),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=3, months=0, days=0),
                    offense_code="50471",
                    offense_date=None,
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=datetime.date(2024, 11, 1),
                    osm_projected_expiration_date=datetime.date(2026, 6, 1),
                    osm_mandatory_parole_release_date=None,
                    osm_bottom_parole_eligibility_date=None,
                    case_number=None,
                    offender_case_id=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=72,
                    sentence_external_id="9072",
                    status=StateSentenceStatus.IMPOSED_PENDING_SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 6),
                    start_date_before_jail_credit=None,
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[71],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=2, months=0, days=0),
                    offense_code="50472",
                    offense_date=None,
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=datetime.date(2027, 1, 1),
                    osm_projected_expiration_date=datetime.date(2028, 1, 1),
                    osm_mandatory_parole_release_date=None,
                    osm_bottom_parole_eligibility_date=None,
                    case_number=None,
                    offender_case_id=None,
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
                _sentence_dates(ped="2024-11-01", pexd="2026-06-01"),
                _sentence_dates(ped="2027-01-01", pexd="2028-01-01"),
            ],
            [sentence["preSb413Dates"] for sentence in document["sentences"]],
        )
        # Sentence 71 has 237 of its 366 min term days and 712 of its 1,096 max
        # term days left after SB 413's reduction, counted from 2024-01-10.
        # Sentence 72 has 237 of 365 and 474 of 730, counted from 2025-12-22.
        self.assertEqual(
            [
                _sentence_dates(ped="2024-09-02", pexd="2025-12-21"),
                _sentence_dates(ped="2026-08-15", pexd="2027-04-09"),
            ],
            [sentence["sb413Dates"] for sentence in document["sentences"]],
        )

    def test_finished_sentence_has_no_dates_of_its_own(self) -> None:
        # The person stopped serving sentence 81 on 2025-06-30, so sentence 82
        # starts 2025-07-01.
        resident = UsNvResidentInputs(
            person_id=8,
            pseudonymized_id="pseudo-8",
            ndoc_id="1008",
            given_names="TEST",
            surname="PERSON",
            booking_number="508",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=81,
                    sentence_external_id="9081",
                    status=StateSentenceStatus.COMPLETED,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=datetime.date(2024, 1, 10),
                    actual_end_date_exclusive=datetime.date(2025, 7, 1),
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=3, months=0, days=0),
                    offense_code="50481",
                    offense_date=None,
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=datetime.date(2024, 11, 1),
                    osm_projected_expiration_date=datetime.date(2025, 6, 30),
                    osm_mandatory_parole_release_date=None,
                    osm_bottom_parole_eligibility_date=None,
                    case_number=None,
                    offender_case_id=None,
                ),
                UsNvSentenceInputRow(
                    sentence_id=82,
                    sentence_external_id="9082",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 6),
                    start_date_before_jail_credit=None,
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[81],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=2, months=0, days=0),
                    offense_code="50482",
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
                    case_number=None,
                    offender_case_id=None,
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
            [None, None],
            [
                document["sentences"][0]["preSb413Dates"],
                document["sentences"][0]["sb413Dates"],
            ],
        )
        self.assertEqual(
            _sentence_dates(ped="2026-02-22", pexd="2026-10-17"),
            document["sentences"][1]["sb413Dates"],
        )

    def test_finished_aggregate_and_its_sentences_have_no_dates_of_their_own(
        self,
    ) -> None:
        def row(*, sentence_id: int, is_aggregate: bool) -> UsNvSentenceInputRow:
            return UsNvSentenceInputRow(
                sentence_id=sentence_id,
                sentence_external_id=f"90{sentence_id}",
                status=(
                    StateSentenceStatus.COMPLETED
                    if is_aggregate
                    else StateSentenceStatus.INTERNAL_UNKNOWN
                ),
                sentence_type=SentenceType.OTHER,
                imposed_date=datetime.date(2022, 1, sentence_id - 85),
                start_date_before_jail_credit=datetime.date(2022, 2, 1),
                actual_end_date_exclusive=datetime.date(2023, 6, 1),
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
                aggregate_sentence_id=None if is_aggregate else 90,
                osm_retro_date=datetime.date(2022, 1, 20),
                osm_parole_eligibility_date=datetime.date(2022, 12, 1),
                osm_projected_expiration_date=datetime.date(2023, 5, 31),
                osm_mandatory_parole_release_date=None,
                osm_bottom_parole_eligibility_date=None,
                case_number=None,
                offender_case_id=None,
            )

        resident = UsNvResidentInputs(
            person_id=9,
            pseudonymized_id="pseudo-9",
            ndoc_id="1009",
            given_names="TEST",
            surname="PERSON",
            booking_number="509",
            sentence_rows=[
                row(sentence_id=90, is_aggregate=True),
                row(sentence_id=91, is_aggregate=False),
                row(sentence_id=92, is_aggregate=False),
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
                ("DISCHARGED", None, None),
                ("DISCHARGED", None, None),
                ("DISCHARGED", None, None),
            ],
            [
                (sentence["status"], sentence["preSb413Dates"], sentence["sb413Dates"])
                for sentence in document["aggregates"] + document["sentences"]
            ],
        )

    def test_pending_sentence_ndoc_ended_has_no_sb_413_pexd(self) -> None:
        # NDOC records an end for a few pending sentences. The calculator ends the
        # term on that day, which isn't a projection.
        resident = UsNvResidentInputs(
            person_id=10,
            pseudonymized_id="pseudo-10",
            ndoc_id="1010",
            given_names="TEST",
            surname="PERSON",
            booking_number="510",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=101,
                    sentence_external_id="9101",
                    status=StateSentenceStatus.IMPOSED_PENDING_SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=datetime.date(2024, 1, 10),
                    actual_end_date_exclusive=datetime.date(2025, 7, 1),
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=3, months=0, days=0),
                    offense_code="50501",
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
                    case_number=None,
                    offender_case_id=None,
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
            _sentence_dates(ped="2024-09-02", pexd=None),
            document["sentences"][0]["sb413Dates"],
        )

    def test_sentence_date_its_type_rules_out_is_dropped_with_a_warning(self) -> None:
        # The calculator projects an end for a sentence with a max term, which a
        # LIFE sentence never has, so pairing that term calculation with a LIFE
        # row gives a PEXD the row's type rules out.
        row = UsNvSentenceInputRow(
            sentence_id=111,
            sentence_external_id="9111",
            status=StateSentenceStatus.SERVING,
            sentence_type=SentenceType.OTHER,
            imposed_date=datetime.date(2024, 1, 5),
            start_date_before_jail_credit=datetime.date(2024, 1, 10),
            actual_end_date_exclusive=None,
            parent_sentence_ids=[],
            jail_credit_days=0,
            min_term=Term(years=1, months=0, days=0),
            max_term=Term(years=3, months=0, days=0),
            offense_code="50501",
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
            case_number=None,
            offender_case_id=None,
        )
        resident = UsNvResidentInputs(
            person_id=11,
            pseudonymized_id="pseudo-11",
            ndoc_id="1011",
            given_names="TEST",
            surname="PERSON",
            booking_number="511",
            sentence_rows=[row],
        )
        longest_path = calculate_sentences(
            resident.build_calculation_input(last_synced_date=_LAST_SYNCED_DATE),
            release_day_calendar=None,
        ).longest_path
        assert longest_path is not None
        term_calculation = longest_path.sentence_terms["111"]
        assert term_calculation.sentence_ped is not None

        with self.assertLogs(level="WARNING") as logs:
            dates = _sb_413_sentence_dates(
                row=attr.evolve(row, sentence_type=SentenceType.LIFE, max_term=Term()),
                term_calculation=term_calculation,
            )

        self.assertEqual(
            [
                "WARNING:root:Sentence [111] has an SB 413 [PEXD] although its "
                "sentence type [LIFE] means it can't have one. Dropping the date."
            ],
            logs.output,
        )
        self.assertEqual(
            {
                "paroleEligibilityDate": {
                    "date": term_calculation.sentence_ped.value.isoformat(),
                    "isNotApplicable": False,
                    "derivation": None,
                },
                "maxDischargeDate": {
                    "date": None,
                    "isNotApplicable": True,
                    "derivation": None,
                },
            },
            dates,
        )

    def test_started_sentence_with_no_term_calculation_raises(self) -> None:
        resident = UsNvResidentInputs(
            person_id=12,
            pseudonymized_id="pseudo-12",
            ndoc_id="1012",
            given_names="TEST",
            surname="PERSON",
            booking_number="512",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=121,
                    sentence_external_id="9121",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=datetime.date(2024, 1, 10),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=1, months=0, days=0),
                    max_term=Term(years=3, months=0, days=0),
                    offense_code="50501",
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
                    case_number=None,
                    offender_case_id=None,
                ),
            ],
        )
        result = calculate_sentences(
            resident.build_calculation_input(last_synced_date=_LAST_SYNCED_DATE),
            release_day_calendar=None,
        )
        # The sentence starts, so the calculator gives it a term calculation.
        # Leaving that out stands in for a bug that loses it.
        result_with_no_term = attr.evolve(
            result,
            longest_path=attr.evolve(
                assert_type(result.longest_path, TrackedLongestSentencePath),
                sentence_terms={},
            ),
        )

        with self.assertRaisesRegex(
            ValueError,
            r"^Sentence \[121\] has no SB 413 term calculation although it "
            r"starts\.$",
        ):
            build_calculated_us_nv_resident_document(
                resident=resident,
                result=result_with_no_term,
                calculated_date=_CALCULATED_DATE,
            )

    def test_life_sentence_gets_a_ped_but_no_pexd(self) -> None:
        # OSM's PEXD for the LIFE sentence is left out, since a LIFE sentence never
        # ends.
        resident = UsNvResidentInputs(
            person_id=9,
            pseudonymized_id="pseudo-9",
            ndoc_id="1009",
            given_names="TEST",
            surname="PERSON",
            booking_number="509",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=91,
                    sentence_external_id="9091",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.LIFE,
                    imposed_date=datetime.date(2024, 1, 5),
                    start_date_before_jail_credit=datetime.date(2024, 1, 10),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
                    jail_credit_days=0,
                    min_term=Term(years=10, months=0, days=0),
                    max_term=Term(years=0, months=0, days=0),
                    offense_code="50491",
                    offense_date=None,
                    offense_category=NevadaOffenseCategory.UNKNOWN,
                    offense_groups=[],
                    offense_description=None,
                    is_aggregate=False,
                    aggregate_sentence_id=None,
                    osm_retro_date=None,
                    osm_parole_eligibility_date=datetime.date(2033, 1, 1),
                    osm_projected_expiration_date=datetime.date(2099, 1, 1),
                    osm_mandatory_parole_release_date=None,
                    osm_bottom_parole_eligibility_date=None,
                    case_number=None,
                    offender_case_id=None,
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
            _sentence_dates(ped="2033-01-01", pexd=_NOT_APPLICABLE),
            document["sentences"][0]["preSb413Dates"],
        )
        # SB 413 leaves 2,374 of the 3,653 min term days, counted from 2024-01-10.
        self.assertEqual(
            _sentence_dates(ped="2030-07-10", pexd=_NOT_APPLICABLE),
            document["sentences"][0]["sb413Dates"],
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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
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
                    case_number=None,
                    offender_case_id=None,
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
                        case_number=None,
                        offender_case_id=None,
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
                        case_number=None,
                        offender_case_id=None,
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
                        case_number=None,
                        offender_case_id=None,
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
                case_number=None,
                offender_case_id=None,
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

    def test_each_sentence_gets_its_case_number_and_id_and_an_aggregate_gets_neither(
        self,
    ) -> None:
        # Case 900001, TEST-CASE-1, has an active sentence, 81, and a discharged
        # one, 82. Case 900002, TEST-CASE-2, has sentences 83 and 84, which are
        # inside aggregate 90, whose own case number and ID, AG_TEST_1 and 900009,
        # are neither of theirs. Sentence 85 has a case ID but no case number, and
        # sentence 86 has neither.
        def row(
            *,
            sentence_id: int,
            case_number: str | None,
            offender_case_id: str | None,
            status: StateSentenceStatus = StateSentenceStatus.SERVING,
            is_aggregate: bool = False,
            aggregate_sentence_id: int | None = None,
        ) -> UsNvSentenceInputRow:
            return UsNvSentenceInputRow(
                sentence_id=sentence_id,
                sentence_external_id=f"90{sentence_id}",
                case_number=case_number,
                offender_case_id=offender_case_id,
                status=status,
                sentence_type=SentenceType.OTHER,
                imposed_date=datetime.date(2022, 5, sentence_id - 80),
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
                aggregate_sentence_id=aggregate_sentence_id,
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
                row(
                    sentence_id=81, case_number="TEST-CASE-1", offender_case_id="900001"
                ),
                row(
                    sentence_id=82,
                    case_number="TEST-CASE-1",
                    offender_case_id="900001",
                    status=StateSentenceStatus.COMPLETED,
                ),
                row(
                    sentence_id=83,
                    case_number="TEST-CASE-2",
                    offender_case_id="900002",
                    aggregate_sentence_id=90,
                ),
                row(
                    sentence_id=84,
                    case_number="TEST-CASE-2",
                    offender_case_id="900002",
                    aggregate_sentence_id=90,
                ),
                row(sentence_id=85, case_number=None, offender_case_id="900003"),
                row(sentence_id=86, case_number=None, offender_case_id=None),
                row(
                    sentence_id=90,
                    case_number="AG_TEST_1",
                    offender_case_id="900009",
                    is_aggregate=True,
                ),
            ],
        )

        document = build_calculation_error_us_nv_resident_document(
            resident=resident, calculation_error=ValueError("Test error")
        )

        self.assertEqual(
            [
                (1, "TEST-CASE-1", "900001", "ACTIVE"),
                (2, "TEST-CASE-1", "900001", "DISCHARGED"),
                (3, "TEST-CASE-2", "900002", "ACTIVE"),
                (4, "TEST-CASE-2", "900002", "ACTIVE"),
                (5, None, "900003", "ACTIVE"),
                (6, None, None, "ACTIVE"),
            ],
            [
                (
                    s["sequenceNumber"],
                    s["caseNumber"],
                    s["offenderCaseId"],
                    s["status"],
                )
                for s in document["sentences"]
            ],
        )
        self.assertEqual([3, 4], document["aggregates"][0]["sequenceNumbers"])
        self.assertNotIn("caseNumber", document["aggregates"][0])
        self.assertNotIn("offenderCaseId", document["aggregates"][0])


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
