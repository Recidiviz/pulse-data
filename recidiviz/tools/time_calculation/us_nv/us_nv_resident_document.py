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
"""Builds the document the Time Calculation module's Nevada resident page shows
for one resident, shaped like usNvResidentDetailSchema in recidiviz-dashboards
(libs/@modules/TimeCalculation/router/src/us_nv/residents.schema.ts).

For example, a resident serving one sentence of 1 to 3 years gets a document like
this (some fields abridged, derivations shortened):

    {
      "pseudonymizedId": "a1B2c3D4e5F6g7H8",
      "fullName": {"givenNames": "TEST", "surname": "PERSON"},
      "ndocId": "1001",
      "bookingNumber": "501",
      "calculationStatus": "CALCULATED",
      "calculationErrors": [],
      "sb413CalculatedDate": "2026-12-01",
      "sb413Dates": {
        "paroleEligibilityDate": {
          "date": "2024-08-14",
          "isNotApplicable": false,
          "derivation": {"label": "#1.ped", "value": "2024-08-14", ...}
        },
        ...
      },
      "sentences": [
        {"sequenceNumber": 1, "offenseCode": "50402", "beginDate": "2024-01-10",
         "minTerm": {"years": 1, "months": 0, "days": 0}, "status": "ACTIVE",
         "isControllingPexd": true, ...}
      ],
      "aggregates": []
    }

Sentences are numbered 1, 2, ... in the order they were imposed, and the
calculator's labels, formulas, and errors name each sentence by that number
(#1) rather than by Recidiviz's sentence ID.
"""

import datetime
import logging
import re
from collections.abc import Iterable
from enum import Enum
from fractions import Fraction
from typing import Any

from recidiviz.common.constants.state.state_sentence import StateSentenceStatus
from recidiviz.sentence_calculator.models.inputs import SentenceType, Term, TermType
from recidiviz.sentence_calculator.models.outputs import (
    SentenceCalculationResult,
    SentenceTermCalculation,
    TermMultiplier,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaOffenseCategory,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue
from recidiviz.tools.time_calculation.us_nv.us_nv_resident_inputs import (
    UsNvResidentInputs,
    UsNvSentenceInputRow,
)
from recidiviz.utils.types import assert_type


class UsNvCalculationStatus(Enum):
    """Whether the resident's SB 413 dates were calculated. Matches
    calculationStatusSchema in residents.schema.ts."""

    CALCULATED = "CALCULATED"
    CALCULATION_ERROR = "CALCULATION_ERROR"


# The resident page's names for the four projected dates of a sentencing regime.
_BOTTOM_PAROLE_ELIGIBILITY_DATE_FIELD = "bottomParoleEligibilityDate"
_PAROLE_ELIGIBILITY_DATE_FIELD = "paroleEligibilityDate"
_MANDATORY_PAROLE_RELEASE_DATE_FIELD = "mandatoryParoleReleaseDate"
_MAX_DISCHARGE_DATE_FIELD = "maxDischargeDate"

# The resident page's name for each SB 413 projected date, keyed by the name the
# law regime's projected_dates gives it in rules/us_nv/sb_413.yaml.
_SB_413_DATE_FIELDS_BY_REGIME_DATE_NAME = {
    "base_parole_eligibility_date": _BOTTOM_PAROLE_ELIGIBILITY_DATE_FIELD,
    "parole_eligibility_date": _PAROLE_ELIGIBILITY_DATE_FIELD,
    "mandatory_parole_release_date": _MANDATORY_PAROLE_RELEASE_DATE_FIELD,
    "projected_expiration_date": _MAX_DISCHARGE_DATE_FIELD,
}

# Sentence types with no end, so a resident serving one has no PEXD or MPR.
_NO_END_DATE_SENTENCE_TYPES = {
    SentenceType.LIFE,
    SentenceType.LWO,
    SentenceType.DEATH,
}
# Sentence types with no parole, so a resident serving one has no PED or BPED.
# Nevada also records life without parole as a LIFE sentence with no min term.
_NO_PAROLE_SENTENCE_TYPES = {SentenceType.LWO, SentenceType.DEATH}
_END_DATE_FIELDS = {_MANDATORY_PAROLE_RELEASE_DATE_FIELD, _MAX_DISCHARGE_DATE_FIELD}
_PAROLE_ELIGIBILITY_DATE_FIELDS = {
    _BOTTOM_PAROLE_ELIGIBILITY_DATE_FIELD,
    _PAROLE_ELIGIBILITY_DATE_FIELD,
}
# The dates the page shows for each sentence and aggregate under both laws, with
# the abbreviation the page's error messages use for each.
_SENTENCE_DATE_ABBREVIATIONS_BY_FIELD = {
    _PAROLE_ELIGIBILITY_DATE_FIELD: "PED",
    _MAX_DISCHARGE_DATE_FIELD: "PEXD",
}

# Statuses that say a sentence is neither being served, imposed and waiting to
# start, nor finished. The page shows these sentences under an unknown status.
_UNKNOWN_PAGE_STATUSES = {
    StateSentenceStatus.EXTERNAL_UNKNOWN,
    StateSentenceStatus.INTERNAL_UNKNOWN,
    StateSentenceStatus.NON_CREDIT_SERVING,
    StateSentenceStatus.PENDING,
    StateSentenceStatus.PRESENT_WITHOUT_INFO,
    StateSentenceStatus.SUSPENDED,
}

# A sentence ID at the start of a calculator label or inside a formula, as in
# "11.adjusted_min_days".
_LABEL_SENTENCE_ID_REGEX = re.compile(r"\b(\d+)(?=\.[a-z_])")
# A bracketed sentence ID in a calculator error, as in "Sentence [11] has ...".
_ERROR_SENTENCE_ID_REGEX = re.compile(r"\[(\d+)\]")


def build_calculated_us_nv_resident_document(
    *,
    resident: UsNvResidentInputs,
    result: SentenceCalculationResult,
    calculated_date: datetime.date,
) -> dict[str, Any]:
    """Returns the resident page document for a resident whose SB 413 dates the
    calculator calculated on calculated_date.

    A date the calculator doesn't return is null, and marked not applicable when
    the resident's sentences rule it out. For example, a LIFE sentence never
    ends, so it rules out the PEXD and MPR, but one with a min term still has a
    PED.
    """
    display_names = _sentence_display_names(resident)
    longest_path = result.longest_path
    if longest_path is None:
        raise ValueError(
            f"Person [{resident.person_id}] has sentences, but the calculator "
            f"returned no longest path through them."
        )

    tracked_dates_by_field: dict[str, TrackedValue[datetime.date]] = {}
    if result.projected_dates:
        tracked_dates_by_field = {
            field: result.projected_dates.dates[regime_date_name]
            for regime_date_name, field in _SB_413_DATE_FIELDS_BY_REGIME_DATE_NAME.items()
            if regime_date_name in result.projected_dates.dates
        }

    not_applicable_fields = _not_applicable_fields(
        no_end_date_sentence_types=(
            {result.most_severe_no_end_date_sentence_type}
            if result.most_severe_no_end_date_sentence_type
            else set()
        ),
        has_sentence_without_parole=any(
            not sentence.is_parole_eligible
            for sentence in result.input.sentences
            if not sentence.is_vacated
        ),
        # A sentence after a LIFE, LWO, or DEATH sentence never starts, so it
        # never becomes eligible for parole.
        has_unstarted_sentence=bool(longest_path.unstarted_sentence_ids),
    )
    sb_413_dates: dict[str, Any] = {}
    for field in _SB_413_DATE_FIELDS_BY_REGIME_DATE_NAME.values():
        if field in not_applicable_fields:
            if field in tracked_dates_by_field:
                # TODO(NV-159): The calculator sometimes returns a date the
                # resident's sentences rule out, so far only a BPED. Drop it so the
                # resident still gets their other dates. Remove once the calculator
                # stops returning a BPED the resident's sentences rule out.
                logging.warning(
                    "Person [%s] has an SB 413 [%s] although their sentences "
                    "mean they can't have one. Dropping the date.",
                    resident.person_id,
                    field,
                )
            sb_413_dates[field] = _projected_date(
                date=None,
                is_not_applicable=True,
                derivation=None,
            )
            continue
        if field not in tracked_dates_by_field:
            sb_413_dates[field] = _projected_date(
                date=None,
                is_not_applicable=False,
                derivation=None,
            )
            continue
        sb_413_dates[field] = _projected_date(
            date=tracked_dates_by_field[field].value,
            is_not_applicable=False,
            derivation=build_derivation_node(
                tracked_dates_by_field[field].to_derivation_tree(),
                display_names=display_names,
            ),
        )
    return _build_document(
        resident=resident,
        calculation_status=UsNvCalculationStatus.CALCULATED,
        calculation_errors=[],
        sb_413_calculated_date=calculated_date,
        sb_413_dates=sb_413_dates,
        sentence_terms=longest_path.sentence_terms,
        path_sentence_ids=longest_path.path_sentence_ids,
        unstarted_sentence_ids=longest_path.unstarted_sentence_ids,
    )


def build_calculation_error_us_nv_resident_document(
    *, resident: UsNvResidentInputs, calculation_error: ValueError
) -> dict[str, Any]:
    """Returns the resident page document for a resident whose SB 413 dates
    couldn't be calculated, with the error worded for the page."""
    display_names = _sentence_display_names(resident)
    calculation_error_text = _ERROR_SENTENCE_ID_REGEX.sub(
        lambda match: display_names.get(match.group(1), match.group(0)),
        str(calculation_error),
    )
    return _build_document(
        resident=resident,
        calculation_status=UsNvCalculationStatus.CALCULATION_ERROR,
        calculation_errors=[calculation_error_text],
        sb_413_calculated_date=None,
        sb_413_dates=None,
        sentence_terms={},
        path_sentence_ids=[],
        unstarted_sentence_ids=[],
    )


def _build_document(
    *,
    resident: UsNvResidentInputs,
    calculation_status: UsNvCalculationStatus,
    calculation_errors: list[str],
    sb_413_calculated_date: datetime.date | None,
    sb_413_dates: dict[str, Any] | None,
    sentence_terms: dict[str, SentenceTermCalculation],
    path_sentence_ids: list[str],
    unstarted_sentence_ids: list[str],
) -> dict[str, Any]:
    """Returns the resident page document. sb_413_calculated_date is None,
    and sentence_terms, path_sentence_ids, and unstarted_sentence_ids are
    empty, when the calculation failed."""
    sequence_numbers = _sequence_numbers_by_sentence_id(resident)
    rows_by_sentence_id = {r.sentence_id: r for r in resident.sentence_rows}
    # TODO(NV-142): Read the sentences controlling the next-up PED and PEXD from
    # the calculator once it returns them, and remove
    # _last_serving_path_sentence_id.
    controlling_pexd_sentence_id = _last_serving_path_sentence_id(
        rows_by_sentence_id=rows_by_sentence_id, path_sentence_ids=path_sentence_ids
    )
    # The sentence controlling the PED can differ from the one controlling the
    # PEXD, but until the calculator returns it, the page marks the same one.
    controlling_ped_sentence_id = controlling_pexd_sentence_id

    def controlling_flags(sentence_id: int) -> dict[str, bool]:
        return {
            "isControllingPed": sentence_id == controlling_ped_sentence_id,
            "isControllingPexd": sentence_id == controlling_pexd_sentence_id,
        }

    aggregate_ids = {r.sentence_id for r in resident.sentence_rows if r.is_aggregate}

    def sb_413_dates_of(row: UsNvSentenceInputRow) -> dict[str, Any] | None:
        """Returns the SB 413 PED and PEXD of the row (an aggregate or a sentence
        not part of an aggregate), or None when the calculation failed.

        Both dates of a sentence that never starts, since it runs consecutive to
        a LIFE, LWO, or DEATH sentence, are marked not applicable.

        Raises a ValueError when a sentence that does start has no term
        calculation. Only a vacated sentence should have none, and the page
        shows a vacated sentence as overturned with no dates, so this never
        sees one."""
        if calculation_status is not UsNvCalculationStatus.CALCULATED:
            return None
        sentence_id = str(row.sentence_id)
        if sentence_id in unstarted_sentence_ids:
            return {
                field: _projected_date(
                    date=None, is_not_applicable=True, derivation=None
                )
                for field in _SENTENCE_DATE_ABBREVIATIONS_BY_FIELD
            }
        if sentence_id not in sentence_terms:
            raise ValueError(
                f"Sentence [{sentence_id}] has no SB 413 term calculation although "
                f"it starts."
            )
        return _sb_413_sentence_dates(
            row=row, term_calculation=sentence_terms[sentence_id]
        )

    def sentence_dates_of(
        row: UsNvSentenceInputRow, *, is_calculated_alone: bool
    ) -> dict[str, dict[str, Any] | None]:
        """Returns the dates of row (a sentence or an aggregate) under both
        laws. Both are null unless the person is serving the row or has yet to
        start it, so every date is projected rather than the day the person
        stopped serving it. Both are also null for a sentence inside an
        aggregate, since the page shows only the aggregate's dates and the
        calculator calculates the aggregate as one sentence."""
        # TODO(NV-226): Decide whether SUSPENDED and INTERNAL_UNKNOWN sentences get
        # their own PED and PEXD. The resident's current law dates count them, but
        # these per-sentence dates don't.
        if not is_calculated_alone or row.status not in {
            StateSentenceStatus.SERVING,
            StateSentenceStatus.IMPOSED_PENDING_SERVING,
        }:
            return {"preSb413Dates": None, "sb413Dates": None}
        return {
            "preSb413Dates": _pre_sb_413_sentence_dates(row),
            "sb413Dates": sb_413_dates_of(row),
        }

    def consecutive_to_sequence_numbers(row: UsNvSentenceInputRow) -> list[int]:
        """Returns the numbers of the sentences row is consecutive to: a parent
        sentence's number, or every number in a parent aggregate. A parent
        inside an aggregate stands for the whole aggregate, as it does in the
        calculator's input, unless row is inside the same aggregate. A parent
        missing from the resident's rows, such as one from an earlier stay in
        custody, has nothing on the page to point at, so it's left out."""
        parent_sequence_numbers: set[int] = set()
        for parent_id in row.parent_sentence_ids:
            if parent_id not in rows_by_sentence_id:
                continue
            parent_aggregate_id = rows_by_sentence_id[parent_id].aggregate_sentence_id
            shown_parent_id = (
                parent_aggregate_id
                if parent_aggregate_id is not None
                and parent_aggregate_id != row.aggregate_sentence_id
                else parent_id
            )
            if shown_parent_id in aggregate_ids:
                parent_sequence_numbers.update(
                    _aggregated_sequence_numbers(
                        resident, shown_parent_id, sequence_numbers
                    )
                )
            else:
                parent_sequence_numbers.add(sequence_numbers[shown_parent_id])
        return sorted(parent_sequence_numbers)

    sentences: list[dict[str, Any]] = []
    for row in sorted(
        (r for r in resident.sentence_rows if not r.is_aggregate),
        key=lambda r: sequence_numbers[r.sentence_id],
    ):
        # A sentence inside an aggregate is calculated as part of the aggregate,
        # and the aggregate carries the controlling flags.
        is_calculated_alone = row.aggregate_sentence_id is None
        # The calculator calculates no dates for the terms of a sentence that never
        # starts, such as one after a LIFE sentence, or for any sentence when the
        # calculation failed.
        term_calculation = sentence_terms.get(
            str(row.sentence_id if is_calculated_alone else row.aggregate_sentence_id)
        )
        # TODO(NV-141): Use the begin date the calculator returns for every
        # sentence, and remove this fallback to NDOC's start date.
        begin_date = (
            term_calculation.start_date.value
            if term_calculation and is_calculated_alone
            else row.start_date_before_jail_credit
        )
        sentences.append(
            {
                "sequenceNumber": sequence_numbers[row.sentence_id],
                # Kept in NDOC's uppercase, so the page decides how to format it.
                "offenseDescription": row.offense_description,
                "offenseCode": row.offense_code,
                # TODO(OBT-58275): Fill in the statute once we get it. No NV raw
                # table has a sentence's NRS statute.
                "statute": None,
                # The page groups sentences into one card per case by the case ID,
                # which it never shows, and titles each card with the case number.
                "caseNumber": row.case_number,
                "offenderCaseId": row.offender_case_id,
                "minTerm": _term_dict(row.min_term),
                "maxTerm": _term_dict(row.max_term),
                # The page shows a LIFE, LWO, or DEATH sentence's empty terms as
                # its type. A sentence with no type makes _build_sentence raise,
                # so the type is null only on a calculation error's page.
                "sentenceType": row.sentence_type.value if row.sentence_type else None,
                "beginDate": begin_date.isoformat() if begin_date else None,
                # UsNvSentenceInputRow.imposed_date says where this date comes from.
                "sentencedDate": (
                    row.imposed_date.isoformat() if row.imposed_date else None
                ),
                "jailCreditDays": row.jail_credit_days,
                "consecutiveToSequenceNumbers": consecutive_to_sequence_numbers(row),
                "isMinTermEligible": bool(
                    term_calculation
                    and TermType.MIN_TERM in term_calculation.adjustment.reduced_terms
                ),
                "status": _sentence_status(
                    row.status
                    if is_calculated_alone
                    else _aggregate_row(
                        resident=resident,
                        rows_by_sentence_id=rows_by_sentence_id,
                        row=row,
                    ).status
                ),
                **(
                    controlling_flags(row.sentence_id)
                    if is_calculated_alone
                    else {
                        "isControllingPed": False,
                        "isControllingPexd": False,
                    }
                ),
                "felonyCategory": (
                    None
                    if row.offense_category is NevadaOffenseCategory.UNKNOWN
                    else row.offense_category.value
                ),
                # The page shows one offense group, so a sentence in more than one
                # lists them all, as in "SEX, VIOLENCE".
                "offenseGroup": ", ".join(row.offense_groups) or None,
                "offenseDate": (
                    row.offense_date.isoformat() if row.offense_date else None
                ),
                "enhancements": [],
                **sentence_dates_of(row, is_calculated_alone=is_calculated_alone),
            }
        )

    aggregates = [
        {
            "sequenceNumbers": sorted(
                _aggregated_sequence_numbers(
                    resident, row.sentence_id, sequence_numbers
                )
            ),
            "status": _sentence_status(row.status),
            **controlling_flags(row.sentence_id),
            # No caseNumber or offenderCaseId: an aggregate's own case number and
            # case ID aren't those of any sentence inside it, so the page places
            # the aggregate by the case of its first sentence.
            # The sentence inputs view doesn't have these yet.
            "countyOfConviction": None,
            "convictionDate": None,
            # The aggregate's own sentenced date, if it has one.
            "sentencingDate": (
                row.imposed_date.isoformat() if row.imposed_date else None
            ),
            "retroDate": (
                row.osm_retro_date.isoformat() if row.osm_retro_date else None
            ),
            # TODO(NV-218): Remove paroleEligibilityDate and maxDischargeDate once
            # the page's aggregate schema drops them. The page reads the
            # aggregate's preSb413Dates instead.
            "paroleEligibilityDate": (
                row.osm_parole_eligibility_date.isoformat()
                if row.osm_parole_eligibility_date
                else None
            ),
            "maxDischargeDate": (
                row.osm_projected_expiration_date.isoformat()
                if row.osm_projected_expiration_date
                else None
            ),
            # Earned credits aren't in the sentence inputs view yet.
            "currentLawCredits": None,
            "sb413Credits": _sb_413_credits(sentence_terms.get(str(row.sentence_id))),
            **sentence_dates_of(row, is_calculated_alone=True),
        }
        for row in resident.sentence_rows
        if row.is_aggregate
    ]

    return {
        "pseudonymizedId": resident.pseudonymized_id,
        "fullName": {"givenNames": resident.given_names, "surname": resident.surname},
        "ndocId": resident.ndoc_id,
        "bookingNumber": resident.booking_number,
        # TODO(NV-125): Fill in the imprisonment status once its categories are
        # defined.
        "imprisonmentStatus": None,
        # TODO(NV-80): Fill in the custody level and facility once they're ingested.
        "custodyLevel": None,
        "facilityName": None,
        # TODO(NV-125): Fill in the agency a safekeeper is held for once the
        # imprisonment status says who is a safekeeper.
        "safekeepingAgency": None,
        # TODO(NV-126): Set from the resident's regime election once elections
        # are recorded. Until then nobody serves under SB 413.
        "isServingUnderSb413": False,
        "calculationStatus": calculation_status.value,
        "calculationErrors": calculation_errors,
        "preSb413Dates": _pre_sb_413_dates(resident),
        "sb413CalculatedDate": (
            sb_413_calculated_date.isoformat() if sb_413_calculated_date else None
        ),
        "sb413Dates": sb_413_dates,
        "sentences": sentences,
        "aggregates": aggregates,
    }


def _sb_413_credits(
    term_calculation: SentenceTermCalculation | None,
) -> dict[str, Any] | None:
    """Returns how much SB 413's reduction takes off a sentence's terms, or None
    when the calculator calculated no terms for it, as for a sentence after a
    LIFE sentence or any sentence when the calculation failed.

    The days off each term don't count jail credit. offMinTermDays repeats the
    calculator's own arithmetic in _apply_term_multiplier, since the calculator
    returns only the days off the max term.
    """
    if term_calculation is None:
        return None
    adjustment = term_calculation.adjustment
    term_multiplier = assert_type(adjustment.term_multiplier, TermMultiplier)
    # Fraction(repr(...)) keeps 0.65 exact, so 1 - 0.65 is 0.35, not 0.35000000000000003.
    multiplier = Fraction(repr(term_multiplier.multiplier.value))
    original_min_days = adjustment.original_min_days.value
    return {
        "offMaxTermPercent": (
            float((1 - multiplier) * 100)
            if TermType.MAX_TERM in term_multiplier.reduced_terms
            else 0
        ),
        "offMaxTermDays": adjustment.max_term_reduction_days.value,
        "offMinTermDays": (
            original_min_days - int(original_min_days * multiplier)
            if TermType.MIN_TERM in term_multiplier.reduced_terms
            else 0
        ),
    }


def _pre_sb_413_dates(resident: UsNvResidentInputs) -> dict[str, Any] | None:
    """Returns the resident's current law dates from NDOC's OSM system, shaped
    like the page's regime dates, or None when OSM has no BPED, PED, MPR, or PEXD
    for any of the resident's sentences and every date could apply.

    The PED is the latest PED of any sentence, as SB 413's PED is the latest date
    any sentence becomes eligible for parole, so the page compares the same date
    under both laws. The BPED is the latest BPED, the MPR is the latest MPR, and
    the max discharge date is the latest PEXD. For sentences served one after
    another, the latest MPR is that of the last sentence, the parole to the
    street. A finished sentence's dates don't count, and neither do those of a
    sentence inside an aggregate, since NDOC calculates the aggregate's dates in
    its place.

    A date the resident's LIFE, LWO, or DEATH sentence rules out is marked not
    applicable, and OSM's value for it, which comes from another sentence, is
    left out.
    """
    rows = [
        r
        for r in resident.calculated_sentence_rows
        if not r.status.is_terminating_status
    ]
    not_applicable_fields = _not_applicable_fields(
        no_end_date_sentence_types={
            r.sentence_type
            for r in rows
            if r.sentence_type in _NO_END_DATE_SENTENCE_TYPES
        },
        has_sentence_without_parole=any(_has_no_parole(r) for r in rows),
        # OSM gives a sentence after a LIFE sentence its own dates, so it doesn't
        # rule out a PED.
        has_unstarted_sentence=False,
    )
    osm_dates_by_field = {
        _BOTTOM_PAROLE_ELIGIBILITY_DATE_FIELD: _latest_date(
            r.osm_bottom_parole_eligibility_date for r in rows
        ),
        _PAROLE_ELIGIBILITY_DATE_FIELD: _latest_date(
            r.osm_parole_eligibility_date for r in rows
        ),
        _MANDATORY_PAROLE_RELEASE_DATE_FIELD: _latest_date(
            r.osm_mandatory_parole_release_date for r in rows
        ),
        _MAX_DISCHARGE_DATE_FIELD: _latest_date(
            r.osm_projected_expiration_date for r in rows
        ),
    }
    if not any(osm_dates_by_field.values()) and not not_applicable_fields:
        return None
    return {
        field: _projected_date(
            date=None if field in not_applicable_fields else date,
            is_not_applicable=field in not_applicable_fields,
            derivation=None,
        )
        for field, date in osm_dates_by_field.items()
    }


def _latest_date(dates: Iterable[datetime.date | None]) -> datetime.date | None:
    """Returns the latest of dates, skipping None, or None when dates has no date."""
    return max((date for date in dates if date), default=None)


def _pre_sb_413_sentence_dates(row: UsNvSentenceInputRow) -> dict[str, Any]:
    """Returns the PED and PEXD NDOC's OSM system calculated for the row (an
    aggregate or a sentence not part of an aggregate) under current law. A date
    the row's sentence type rules out is marked not applicable, and OSM's value
    for it is left out, as in _pre_sb_413_dates.
    """
    osm_dates_by_field = {
        _PAROLE_ELIGIBILITY_DATE_FIELD: row.osm_parole_eligibility_date,
        _MAX_DISCHARGE_DATE_FIELD: row.osm_projected_expiration_date,
    }
    not_applicable_fields = _sentence_not_applicable_fields(row)
    return {
        field: _projected_date(
            date=None if field in not_applicable_fields else date,
            is_not_applicable=field in not_applicable_fields,
            derivation=None,
        )
        for field, date in osm_dates_by_field.items()
    }


def _sb_413_sentence_dates(
    *,
    row: UsNvSentenceInputRow,
    term_calculation: SentenceTermCalculation,
) -> dict[str, Any]:
    """Returns the PED and PEXD the calculator calculated for the row (an
    aggregate or a sentence not part of an aggregate) under SB 413, from the
    row's term calculation.

    The PED is the sentence's own PED, before the calculator adjusts it for
    overlapping sentences. The PEXD is the last day of the sentence's projected
    term. It's null when NDOC records the day the person stopped serving the
    sentence, as it does for a few pending sentences, since the calculator then
    ends the term on that day rather than projecting it.

    A date the row's sentence type rules out is marked not applicable.

    The dates have no derivation. The page doesn't show one, and a consecutive
    sentence's derivation repeats those of every sentence before it, so it would
    make the residents file several times larger.

    When the calculator returns a date that the row's sentence type rules out,
    this logs a warning and drops the date, as
    build_calculated_us_nv_resident_document does for a resident's dates.
    """
    tracked_dates_by_field: dict[str, TrackedValue[datetime.date] | None] = {
        _PAROLE_ELIGIBILITY_DATE_FIELD: term_calculation.sentence_ped,
        # TODO(NV-208): Show a warning on the resident page when NDOC records the
        # day the person stopped serving a pending sentence, which leaves the
        # sentence's SB 413 PEXD blank.
        _MAX_DISCHARGE_DATE_FIELD: (
            term_calculation.end_date
            if term_calculation.actual_end_date_exclusive is None
            else None
        ),
    }
    not_applicable_fields = _sentence_not_applicable_fields(row)
    sb_413_dates: dict[str, Any] = {}
    for field, tracked_date in tracked_dates_by_field.items():
        if field in not_applicable_fields:
            if tracked_date is not None:
                logging.warning(
                    "Sentence [%s] has an SB 413 [%s] although its sentence type "
                    "[%s] means it can't have one. Dropping the date.",
                    row.sentence_id,
                    _SENTENCE_DATE_ABBREVIATIONS_BY_FIELD[field],
                    assert_type(row.sentence_type, SentenceType).value,
                )
            sb_413_dates[field] = _projected_date(
                date=None, is_not_applicable=True, derivation=None
            )
            continue
        if tracked_date is None:
            sb_413_dates[field] = _projected_date(
                date=None, is_not_applicable=False, derivation=None
            )
            continue
        sb_413_dates[field] = _projected_date(
            date=tracked_date.value, is_not_applicable=False, derivation=None
        )
    return sb_413_dates


def _sentence_not_applicable_fields(row: UsNvSentenceInputRow) -> set[str]:
    """Returns the page's date fields that the row's own sentence type rules out."""
    return _not_applicable_fields(
        no_end_date_sentence_types=(
            {row.sentence_type}
            if row.sentence_type in _NO_END_DATE_SENTENCE_TYPES
            else set()
        ),
        has_sentence_without_parole=_has_no_parole(row),
        has_unstarted_sentence=False,
    )


def _has_no_parole(row: UsNvSentenceInputRow) -> bool:
    """Returns whether row's sentence is never eligible for parole: an LWO or
    DEATH sentence, or a LIFE sentence with no min term, which is how Nevada
    records life without parole.

    The calculator's Sentence.is_parole_eligible applies the same rule, so a
    change to one belongs in the other. This one reads the input row because
    the current law dates are built even when the calculator input can't be.
    """
    return row.sentence_type in _NO_PAROLE_SENTENCE_TYPES or (
        row.sentence_type is SentenceType.LIFE and row.min_term == Term()
    )


def _not_applicable_fields(
    *,
    no_end_date_sentence_types: set[SentenceType],
    has_sentence_without_parole: bool,
    has_unstarted_sentence: bool,
) -> set[str]:
    """Returns the page's date fields that can't exist for a resident serving
    sentences of no_end_date_sentence_types. A LIFE, LWO, or DEATH sentence rules
    out the PEXD and MPR, but a LIFE sentence with a min term still has a PED. A
    sentence with no parole (LWO, DEATH, or a LIFE sentence with no min term), or
    a sentence that never starts, also rules out the PED and BPED.
    """
    fields: set[str] = set()
    if no_end_date_sentence_types:
        fields |= _END_DATE_FIELDS
    if has_sentence_without_parole or has_unstarted_sentence:
        fields |= _PAROLE_ELIGIBILITY_DATE_FIELDS
    return fields


def _projected_date(
    *,
    date: datetime.date | None,
    is_not_applicable: bool,
    derivation: dict[str, Any] | None,
) -> dict[str, Any]:
    """Returns a projected date the way the page's trackedDateSchema shapes it."""
    return {
        "date": date.isoformat() if date else None,
        "isNotApplicable": is_not_applicable,
        "derivation": derivation,
    }


def _sequence_numbers_by_sentence_id(resident: UsNvResidentInputs) -> dict[int, int]:
    """Returns the number the page shows for each sentence that isn't an
    aggregate, counting from 1 in the order the sentences were imposed."""
    sentence_rows = sorted(
        (r for r in resident.sentence_rows if not r.is_aggregate),
        # A sentence with no imposed date goes last.
        key=lambda r: (
            r.imposed_date is None,
            r.imposed_date or datetime.date.min,
            r.sentence_id,
        ),
    )
    return {row.sentence_id: i for i, row in enumerate(sentence_rows, start=1)}


def _aggregated_sequence_numbers(
    resident: UsNvResidentInputs,
    aggregate_sentence_id: int,
    sequence_numbers: dict[int, int],
) -> list[int]:
    """Returns the sequence numbers of the sentences inside the aggregate. Raises
    if there are fewer than two, since an aggregate combines sentences."""
    aggregated = [
        sequence_numbers[r.sentence_id]
        for r in resident.sentence_rows
        if r.aggregate_sentence_id == aggregate_sentence_id
    ]
    if len(aggregated) < 2:
        raise ValueError(
            f"Aggregate sentence [{aggregate_sentence_id}] for person "
            f"[{resident.person_id}] has {len(aggregated)} sentences inside it. "
            f"Expected at least 2."
        )
    return aggregated


def _sentence_display_names(resident: UsNvResidentInputs) -> dict[str, str]:
    """Returns how the page names each sentence the calculator saw, keyed by its
    sentence ID: #3 for a sentence, and (#3 + #4) for an aggregate of sentences 3
    and 4. The parentheses keep an aggregate's name from reading as addition in a
    formula."""
    sequence_numbers = _sequence_numbers_by_sentence_id(resident)
    return {
        str(row.sentence_id): (
            "("
            + " + ".join(
                f"#{n}"
                for n in sorted(
                    _aggregated_sequence_numbers(
                        resident, row.sentence_id, sequence_numbers
                    )
                )
            )
            + ")"
            if row.is_aggregate
            else f"#{sequence_numbers[row.sentence_id]}"
        )
        for row in resident.sentence_rows
    }


def _last_serving_path_sentence_id(
    *,
    rows_by_sentence_id: dict[int, UsNvSentenceInputRow],
    path_sentence_ids: list[str],
) -> int | None:
    """Returns the last sentence or aggregate on the calculator's longest path
    that is being served today, or None when no sentence on the path is being
    served."""
    serving_path_ids = [
        int(sentence_id)
        for sentence_id in path_sentence_ids
        if rows_by_sentence_id[int(sentence_id)].status.is_considered_serving_status
    ]
    return serving_path_ids[-1] if serving_path_ids else None


def build_derivation_node(
    tree: dict[str, Any], *, display_names: dict[str, str]
) -> dict[str, Any]:
    """Returns a TrackedValue.to_derivation_tree dict as the page's DerivationNode,
    with sentence IDs in labels and formulas replaced by sentence numbers.

    A value the tree already expanded higher up keeps only its label and value,
    so it gets no formula and no sources here either.
    """

    def with_display_names(text: str) -> str:
        return _LABEL_SENTENCE_ID_REGEX.sub(
            lambda match: display_names.get(match.group(1), match.group(0)), text
        )

    formula = tree.get("formula")
    return {
        "label": with_display_names(tree["label"]),
        "value": tree["value"],
        "formula": with_display_names(formula) if formula else None,
        "rule": tree.get("rule"),
        "derivedFrom": [
            build_derivation_node(source, display_names=display_names)
            for source in tree.get("derived_from", [])
        ],
    }


def _aggregate_row(
    *,
    resident: UsNvResidentInputs,
    rows_by_sentence_id: dict[int, UsNvSentenceInputRow],
    row: UsNvSentenceInputRow,
) -> UsNvSentenceInputRow:
    """Returns the row of the aggregate that row is inside.

    The page shows a sentence inside an aggregate with the aggregate's status.
    NDOC gives most such sentences the status AG, which normalization maps to
    INTERNAL_UNKNOWN, since NDOC serves the aggregate in their place.
    """
    aggregate_sentence_id = assert_type(row.aggregate_sentence_id, int)
    if aggregate_sentence_id not in rows_by_sentence_id:
        raise ValueError(
            f"Sentence [{row.sentence_id}] for person [{resident.person_id}] is "
            f"inside aggregate [{aggregate_sentence_id}], which isn't in the "
            f"person's rows."
        )
    return rows_by_sentence_id[aggregate_sentence_id]


def _sentence_status(status: StateSentenceStatus) -> str:
    """Returns the status the page shows for a sentence with this status."""
    if status.is_considered_serving_status:
        return "ACTIVE"
    if status is StateSentenceStatus.IMPOSED_PENDING_SERVING:
        return "PENDING"
    if status is StateSentenceStatus.VACATED:
        return "OVERTURNED"
    if status.is_terminating_status:
        return "DISCHARGED"
    if status in _UNKNOWN_PAGE_STATUSES:
        return "UNKNOWN"
    raise ValueError(f"Unexpected sentence status [{status}]")


def _term_dict(term: Term) -> dict[str, int]:
    return {"years": term.years, "months": term.months, "days": term.days}
