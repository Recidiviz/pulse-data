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
"""Tests for write_residents."""
import datetime
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from recidiviz.common.constants.state.state_sentence import StateSentenceStatus
from recidiviz.sentence_calculator.models.inputs import SentenceType, Term
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaOffenseCategory,
)
from recidiviz.tools.time_calculation.us_nv.us_nv_resident_inputs import (
    UsNvResidentInputs,
    UsNvSentenceInputRow,
)
from recidiviz.tools.time_calculation.us_nv.write_residents import (
    _git_checkout_containing,
    build_us_nv_residents_file,
)


def _sentence_dates(
    *, ped: str | None, pexd: str | None
) -> dict[str, dict[str, str | bool | None]]:
    """Returns the PED and PEXD of a sentence under one law."""
    return {
        "paroleEligibilityDate": {
            "date": ped,
            "isNotApplicable": False,
            "derivation": None,
        },
        "maxDischargeDate": {
            "date": pexd,
            "isNotApplicable": False,
            "derivation": None,
        },
    }


class BuildUsNvResidentsFileTest(unittest.TestCase):
    """Tests for build_us_nv_residents_file."""

    def test_resident_whose_input_fails_gets_an_error_document(self) -> None:
        # Sentence 13 is consecutive to two sentences, which the calculator
        # can't take.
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
                UsNvSentenceInputRow(
                    sentence_id=12,
                    sentence_external_id="9012",
                    status=StateSentenceStatus.SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 6),
                    start_date_before_jail_credit=datetime.date(2024, 1, 10),
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[],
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
                UsNvSentenceInputRow(
                    sentence_id=13,
                    sentence_external_id="9013",
                    status=StateSentenceStatus.IMPOSED_PENDING_SERVING,
                    sentence_type=SentenceType.OTHER,
                    imposed_date=datetime.date(2024, 1, 7),
                    start_date_before_jail_credit=None,
                    actual_end_date_exclusive=None,
                    parent_sentence_ids=[11, 12],
                    jail_credit_days=0,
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
            ],
        )

        self.assertEqual(
            {
                "lastSyncedDate": "2026-11-25",
                "residents": [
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
                        "calculationStatus": "CALCULATION_ERROR",
                        "calculationErrors": [
                            "Sentence #3 is consecutive to more than one sentence "
                            "(#1, #2), but the calculator takes one parent."
                        ],
                        "preSb413Dates": None,
                        "sb413CalculatedDate": None,
                        "sb413Dates": None,
                        "sentences": [
                            {
                                "sequenceNumber": 1,
                                "offenseDescription": None,
                                "offenseCode": "50402",
                                "statute": None,
                                "caseNumber": None,
                                "offenderCaseId": None,
                                "minTerm": {"years": 1, "months": 0, "days": 0},
                                "maxTerm": {"years": 2, "months": 0, "days": 0},
                                "sentenceType": "OTHER",
                                "beginDate": "2024-01-10",
                                "sentencedDate": "2024-01-05",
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
                                "preSb413Dates": _sentence_dates(ped=None, pexd=None),
                                "sb413Dates": None,
                            },
                            {
                                "sequenceNumber": 2,
                                "offenseDescription": None,
                                "offenseCode": "50403",
                                "statute": None,
                                "caseNumber": None,
                                "offenderCaseId": None,
                                "minTerm": {"years": 1, "months": 0, "days": 0},
                                "maxTerm": {"years": 2, "months": 0, "days": 0},
                                "sentenceType": "OTHER",
                                "beginDate": "2024-01-10",
                                "sentencedDate": "2024-01-06",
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
                                "preSb413Dates": _sentence_dates(ped=None, pexd=None),
                                "sb413Dates": None,
                            },
                            {
                                "sequenceNumber": 3,
                                "offenseDescription": None,
                                "offenseCode": "50404",
                                "statute": None,
                                "caseNumber": None,
                                "offenderCaseId": None,
                                "minTerm": {"years": 1, "months": 0, "days": 0},
                                "maxTerm": {"years": 2, "months": 0, "days": 0},
                                "sentenceType": "OTHER",
                                "beginDate": None,
                                "sentencedDate": "2024-01-07",
                                "jailCreditDays": 0,
                                # Both of its parents, though its dates
                                # can't be calculated.
                                "consecutiveToSequenceNumbers": [1, 2],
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
                        "aggregates": [],
                    }
                ],
            },
            build_us_nv_residents_file(
                residents=[resident],
                last_synced_date=datetime.date(2026, 11, 25),
                calculated_date=datetime.date(2026, 12, 1),
            ),
        )

    def test_resident_whose_document_fails_gets_an_error_document(self) -> None:
        resident = UsNvResidentInputs(
            person_id=2,
            pseudonymized_id="pseudo-2",
            ndoc_id="1002",
            given_names="TEST",
            surname="PERSON",
            booking_number="502",
            sentence_rows=[
                UsNvSentenceInputRow(
                    sentence_id=21,
                    sentence_external_id="9021",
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
                    case_number=None,
                    offender_case_id=None,
                ),
            ],
        )

        with patch(
            "recidiviz.tools.time_calculation.us_nv.write_residents."
            "build_calculated_us_nv_resident_document",
            side_effect=ValueError("The page can't show this result."),
        ):
            residents_file = build_us_nv_residents_file(
                residents=[resident],
                last_synced_date=datetime.date(2026, 11, 25),
                calculated_date=datetime.date(2026, 12, 1),
            )

        [document] = residents_file["residents"]
        self.assertEqual("CALCULATION_ERROR", document["calculationStatus"])
        self.assertEqual(
            ["The page can't show this result."], document["calculationErrors"]
        )


class GitCheckoutContainingTest(unittest.TestCase):
    """Tests for _git_checkout_containing."""

    def setUp(self) -> None:
        self.directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.directory)
        self.mock_run = self.enterContext(
            patch(
                "recidiviz.tools.time_calculation.us_nv.write_residents.subprocess.run"
            )
        )

    def test_directory_outside_every_checkout_returns_none(self) -> None:
        self.mock_run.return_value = subprocess.CompletedProcess(
            args=[],
            returncode=128,
            stdout="",
            stderr="fatal: not a git repository (or any of the parent "
            "directories): .git\n",
        )

        self.assertIsNone(_git_checkout_containing(f"{self.directory}/residents.json"))

    def test_other_git_error_raises(self) -> None:
        self.mock_run.return_value = subprocess.CompletedProcess(
            args=[],
            returncode=128,
            stdout="",
            stderr="fatal: detected dubious ownership in repository\n",
        )

        with self.assertRaisesRegex(
            ValueError,
            r"^Couldn't tell whether output directory \[.+\] is inside a git "
            r"checkout\. git rev-parse exited with \[128\]: \[fatal: detected "
            r"dubious ownership in repository\]\. Fix the git error, or write the "
            r"file to a directory outside every checkout\.$",
        ):
            _git_checkout_containing(f"{self.directory}/residents.json")
