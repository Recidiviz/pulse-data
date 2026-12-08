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
"""Builds US_AZ UCCI_ORAS_assessments raw file rows, one per ORAS Community
Supervision Tool (CST) assessment, from assessment details returned by the University of
Cincinnati Corrections Institute (UCCI) Risk Assessment API. It first parses each API
response into a UcciCstAssessment, then formats that assessment as a row.

For example, a CST assessment completed 2026-10-23T17:00:36Z and overridden from
Low/Moderate to Moderate becomes this row (columns abridged):

    assessment_id,assessment_status,ADC_Number,completed_at,Total,risk_level,override_risk_level,EDUCATION_EMPLOYMENT_AND_FINANCIAL_SITUATION_TOTAL,Currently_Employed_School
    1042,Complete,0123456,2026-10-23 10:00:36,17,Low/Moderate,Moderate,3,1 NOT EMPLOYED OR EMPLOYED PART-TIME
"""
import datetime
import logging
import re
from typing import Any
from zoneinfo import ZoneInfo

from recidiviz.ingest.direct.regions.us_az.ucci.ucci_api_client import UcciApiClient
from recidiviz.ingest.direct.regions.us_az.ucci.ucci_cst_assessment import (
    UcciCstAnswer,
    UcciCstAssessment,
)

UCCI_ORAS_ASSESSMENTS_FILE_TAG = "UCCI_ORAS_assessments"
CST_INSTRUMENT_ID = 11
ADC_NUMBER_EXTERNAL_ID_TYPE = "ADCRR IDNO"

ARIZONA_TZ = ZoneInfo("America/Phoenix")
RAW_FILE_DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S"

ASSESSMENT_ID_COLUMN = "assessment_id"
ASSESSMENT_STATUS_COLUMN = "assessment_status"
ADC_NUMBER_COLUMN = "ADC_Number"
GENDER_COLUMN = "Gender"
CREATED_AT_COLUMN = "created_at"
COMPLETED_AT_COLUMN = "completed_at"
UPDATED_AT_COLUMN = "updated_at"
TOTAL_COLUMN = "Total"
RISK_LEVEL_COLUMN = "risk_level"
OVERRIDE_RISK_LEVEL_COLUMN = "override_risk_level"
SECTION_TOTAL_COLUMN_SUFFIX = "_TOTAL"

ASSESSMENT_LEVEL_COLUMNS = {
    ASSESSMENT_ID_COLUMN,
    ASSESSMENT_STATUS_COLUMN,
    ADC_NUMBER_COLUMN,
    GENDER_COLUMN,
    CREATED_AT_COLUMN,
    COMPLETED_AT_COLUMN,
    UPDATED_AT_COLUMN,
    TOTAL_COLUMN,
    RISK_LEVEL_COLUMN,
    OVERRIDE_RISK_LEVEL_COLUMN,
}

# UCCI section names whose normalized form differs from the raw file's column name.
SECTION_COLUMN_BY_UCCI_SECTION_NAME = {
    "Education, Employment and Financial Situations": (
        "EDUCATION_EMPLOYMENT_AND_FINANCIAL_SITUATION_TOTAL"
    ),
    "Substance Abuse": "SUBSTANCE_USE_TOTAL",
}

_NON_ALPHANUMERIC_REGEX = re.compile(r"[^A-Za-z0-9]+")


def _normalize_name(name: str) -> str:
    return _NON_ALPHANUMERIC_REGEX.sub("_", name).strip("_").upper()


class UcciCstAssessmentRowBuilder:
    """Builds UCCI_ORAS_assessments raw file rows from UCCI assessment details."""

    def __init__(self, *, column_names: list[str]) -> None:
        self.column_names = column_names
        section_total_columns = [
            c
            for c in column_names
            if c not in ASSESSMENT_LEVEL_COLUMNS
            and c.endswith(SECTION_TOTAL_COLUMN_SUFFIX)
        ]
        question_columns = [
            c
            for c in column_names
            if c not in ASSESSMENT_LEVEL_COLUMNS and c not in section_total_columns
        ]
        self._section_column_by_normalized_name = {
            _normalize_name(c.removesuffix(SECTION_TOTAL_COLUMN_SUFFIX)): c
            for c in section_total_columns
        } | {
            _normalize_name(ucci_name): column
            for ucci_name, column in SECTION_COLUMN_BY_UCCI_SECTION_NAME.items()
        }
        self._question_column_by_normalized_text = {
            _normalize_name(c): c for c in question_columns
        }

    @staticmethod
    def is_cst_assessment(assessment_json: dict[str, Any]) -> bool:
        """Returns whether the assessment used the ORAS Community Supervision Tool."""
        return assessment_json["instrument"]["id"] == CST_INSTRUMENT_ID

    def parse_assessment(self, assessment_json: dict[str, Any]) -> UcciCstAssessment:
        """Returns the UcciCstAssessment for one CST assessment.

        The assessment_json argument is the data.assessment object from UCCI's
        /assessment/:id endpoint. The result leaves out the person's name and social
        security number, which UCCI also returns.
        """
        assessment_id = assessment_json["id"]
        if not self.is_cst_assessment(assessment_json):
            raise ValueError(
                f"Assessment [{assessment_id}] used instrument "
                f"[{assessment_json['instrument']['id']}], expected the CST "
                f"instrument [{CST_INSTRUMENT_ID}]."
            )
        section_scores, answers = self._parse_sections(assessment_json)
        # UCCI leaves riskLevel out until the assessment is scored, and leaves
        # overrideRiskLevel out unless the assessor overrode the level.
        return UcciCstAssessment(
            assessment_id=assessment_id,
            status=assessment_json["status"]["name"],
            adc_number=self._parse_adc_number(assessment_json),
            gender=(assessment_json["offender"]["gender"] or {}).get("name") or None,
            created_at=self._parse_utc_datetime(assessment_json["created_at"]),
            completed_at=(
                self._parse_utc_datetime(assessment_json["completed_at"])
                if assessment_json["completed_at"] is not None
                else None
            ),
            updated_at=self._parse_utc_datetime(assessment_json["updated_at"]),
            total_score=assessment_json["score"],
            risk_level=(assessment_json.get("riskLevel") or {}).get("name") or None,
            override_risk_level=(
                (assessment_json.get("overrideRiskLevel") or {}).get("name") or None
            ),
            section_scores=section_scores,
            answers=answers,
        )

    def build_row(self, assessment: UcciCstAssessment) -> dict[str, str]:
        """Returns the raw file row for one assessment, keyed by column name, with
        datetimes in Arizona time and every column the assessment has no value for
        left empty."""
        row = {c: "" for c in self.column_names}
        row[ASSESSMENT_ID_COLUMN] = str(assessment.assessment_id)
        row[ASSESSMENT_STATUS_COLUMN] = assessment.status
        row[ADC_NUMBER_COLUMN] = assessment.adc_number or ""
        row[GENDER_COLUMN] = assessment.gender or ""
        row[CREATED_AT_COLUMN] = self._to_arizona_datetime_str(assessment.created_at)
        row[COMPLETED_AT_COLUMN] = (
            self._to_arizona_datetime_str(assessment.completed_at)
            if assessment.completed_at is not None
            else ""
        )
        row[UPDATED_AT_COLUMN] = self._to_arizona_datetime_str(assessment.updated_at)
        row[TOTAL_COLUMN] = self._str_or_empty(assessment.total_score)
        row[RISK_LEVEL_COLUMN] = assessment.risk_level or ""
        row[OVERRIDE_RISK_LEVEL_COLUMN] = assessment.override_risk_level or ""
        for column, score in assessment.section_scores.items():
            row[column] = self._str_or_empty(score)
        for column, answer in assessment.answers.items():
            # Matches the format of the same column in ORAS_results_sheet, for
            # example "1 NOT EMPLOYED OR EMPLOYED PART-TIME".
            row[column] = (
                f"{self._str_or_empty(answer.score)} {answer.text.upper()}"
            ).strip()
        return row

    def _parse_sections(
        self, assessment_json: dict[str, Any]
    ) -> tuple[dict[str, int | None], dict[str, UcciCstAnswer]]:
        """Returns the section scores and question answers for one assessment, each
        keyed by the raw file column that holds it. Raises if a section or question
        matches no column."""
        instrument = assessment_json["instrument"]
        section_name_by_id = {s["id"]: s["name"] for s in instrument["sections"]}
        # Responses on in-progress assessments do not carry their question, so the
        # question text comes from the instrument, keyed by the id of the question's
        # place in its section.
        question_text_by_section_question_id = {
            q["_pivot_id"]: q["text"]
            for s in instrument["sections"]
            for q in s["questions"]
        }
        answer_text_by_answer_id = {
            answer["id"]: answer["text"]
            for s in instrument["sections"]
            for q in s["questions"]
            for answer in q["responses"]
        }

        section_scores: dict[str, int | None] = {}
        answers: dict[str, UcciCstAnswer] = {}
        for section in assessment_json["sections"]:
            section_name = section_name_by_id[section["instrument_section_id"]]
            section_column = self._section_column_by_normalized_name.get(
                _normalize_name(section_name)
            )
            if section_column is None:
                raise ValueError(
                    f"Assessment [{assessment_json['id']}] has section "
                    f"[{section_name}], which matches no column in raw file "
                    f"[{UCCI_ORAS_ASSESSMENTS_FILE_TAG}]. If UCCI renamed the section, "
                    f"add it to SECTION_COLUMN_BY_UCCI_SECTION_NAME."
                )
            section_scores[section_column] = section["score"]

            for response in section["responses"]:
                answer_json = response["response"]
                # UCCI sends an unanswered question either as a null response or as
                # a response whose fields, including id, score, and text, are all
                # null. In-progress assessments use both forms.
                if answer_json is None:
                    continue
                section_question_id = response["instrument_section_question_id"]
                if answer_json["id"] is None:
                    if answer_json["score"] is not None or answer_json["text"]:
                        raise ValueError(
                            f"Assessment [{assessment_json['id']}] has a response to "
                            f"section question [{section_question_id}] with no answer "
                            f"id but a score or text, so its answer cannot be looked "
                            f"up in the instrument. Ask UCCI what this response means."
                        )
                    continue
                question_text = question_text_by_section_question_id[
                    section_question_id
                ]
                question_column = self._question_column_by_normalized_text.get(
                    _normalize_name(question_text)
                )
                if question_column is None:
                    raise ValueError(
                        f"Assessment [{assessment_json['id']}] has question "
                        f"[{question_text}], which matches no column in raw file "
                        f"[{UCCI_ORAS_ASSESSMENTS_FILE_TAG}]. Add a column for it to "
                        f"recidiviz/ingest/direct/regions/us_az/raw_data/"
                        f"us_az_{UCCI_ORAS_ASSESSMENTS_FILE_TAG}.yaml."
                    )
                answers[question_column] = UcciCstAnswer(
                    score=answer_json["score"],
                    # Responses on in-progress assessments have no text, so the text
                    # comes from the instrument.
                    text=answer_json["text"]
                    or answer_text_by_answer_id[answer_json["id"]],
                )
        return section_scores, answers

    @staticmethod
    def _parse_adc_number(assessment_json: dict[str, Any]) -> str | None:
        adc_numbers = {
            str(external_id["external_id"])
            for external_id in assessment_json["offender"]["externalIds"]
            if external_id["type"]["name"] == ADC_NUMBER_EXTERNAL_ID_TYPE
        }
        if len(adc_numbers) > 1:
            raise ValueError(
                f"Assessment [{assessment_json['id']}] has [{len(adc_numbers)}] "
                f"distinct [{ADC_NUMBER_EXTERNAL_ID_TYPE}] external ids, expected at "
                f"most one. Ask UCCI or ADCRR which one is correct."
            )
        return next(iter(adc_numbers), None)

    @staticmethod
    def _parse_utc_datetime(iso_utc: str) -> datetime.datetime:
        return datetime.datetime.fromisoformat(iso_utc).astimezone(datetime.UTC)

    @staticmethod
    def _to_arizona_datetime_str(dt: datetime.datetime) -> str:
        return dt.astimezone(ARIZONA_TZ).strftime(RAW_FILE_DATETIME_FORMAT)

    @staticmethod
    def _str_or_empty(value: int | None) -> str:
        return "" if value is None else str(value)


def build_cst_assessment_rows(
    *, client: UcciApiClient, row_builder: UcciCstAssessmentRowBuilder
) -> tuple[list[dict[str, str]], list[int]]:
    """Returns a raw file row for every CST assessment in UCCI that parses, and the
    ids of the CST assessments that did not. Logs the error for each assessment that
    did not parse, so that one malformed assessment does not hold back the rest."""
    # The day after today in Arizona, so the listing includes assessments created
    # today whether or not UCCI treats the interval's end date as inclusive.
    end_date = datetime.datetime.now(tz=ARIZONA_TZ).date() + datetime.timedelta(days=1)
    assessment_ids = client.list_assessment_ids(end_date=end_date)
    logging.info("Found [%s] assessments in UCCI", len(assessment_ids))

    rows = []
    failed_assessment_ids = []
    for assessment_id in assessment_ids:
        assessment_json = client.get_assessment(assessment_id)
        if not row_builder.is_cst_assessment(assessment_json):
            continue
        try:
            rows.append(
                row_builder.build_row(row_builder.parse_assessment(assessment_json))
            )
        # parse_assessment raises ValueError for content it cannot map to the raw
        # file, and a payload shaped differently from what it expects raises
        # KeyError or TypeError. Errors from the API calls themselves still fail
        # the whole export.
        except (KeyError, TypeError, ValueError):
            logging.exception(
                "Could not build a row for assessment [%s]", assessment_id
            )
            failed_assessment_ids.append(assessment_id)
    logging.info("Built rows for [%s] CST assessments", len(rows))
    return rows, failed_assessment_ids
