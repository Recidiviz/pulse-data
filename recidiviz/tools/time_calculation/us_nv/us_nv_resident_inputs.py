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
"""One Nevada resident's identifying fields and sentence rows, and the calculator
input built from them."""
import datetime

import attr

from recidiviz.common import attr_validators
from recidiviz.common.constants.state.state_sentence import StateSentenceStatus
from recidiviz.common.constants.states import StateCode
from recidiviz.sentence_calculator.models.inputs import (
    DisciplineRecords,
    Sentence,
    SentenceCalculationInput,
    SentenceStatus,
    SentenceType,
    Term,
)
from recidiviz.sentence_calculator.models.state_inputs import create_sentence
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaOffenseCategory,
    NevadaOffenseGroup,
    NevadaPerson,
)

US_NV_LAW_REGIME_ID = "SB_413"

# TODO(OBT-58169): Read each sentence's offense ID, NDOC's offenses.OFFENSESID, once
# ingest and the sentence inputs view carry it. Until then the calculator can't
# tell a felony DUI by its offense ID, though every felony DUI is category A or B,
# which the category already rules out of SB 413's min term reduction.
_UNKNOWN_OFFENSE_ID = 0

# The groups the calculator gets for a sentence in more than one, most severe
# first. SB 413's rules only ask whether a sentence is in VIOLENCE or SEX, so a
# sentence in either gets that group, which gives the rules the same answer as all
# its groups would.
_CALCULATOR_OFFENSE_GROUPS_IN_ORDER = [
    NevadaOffenseGroup.SEX,
    NevadaOffenseGroup.VIOLENCE,
    NevadaOffenseGroup.DRUG,
    NevadaOffenseGroup.PROPERTY,
    NevadaOffenseGroup.OTHER,
]


# Statuses that don't say whether a sentence is pending, being served, paroled, or
# finished. In Nevada these are mostly sentences NDOC marks as aggregated (AG) whose
# aggregate isn't in our data, and a few suspended sentences.
# TODO(NV-156): Decide how the calculator treats these once it reads status.
_UNKNOWN_CALCULATOR_STATUSES = {
    StateSentenceStatus.EXTERNAL_UNKNOWN,
    StateSentenceStatus.INTERNAL_UNKNOWN,
    StateSentenceStatus.NON_CREDIT_SERVING,
    StateSentenceStatus.PENDING,
    StateSentenceStatus.PRESENT_WITHOUT_INFO,
    StateSentenceStatus.SUSPENDED,
}


@attr.define(frozen=True, kw_only=True)
class UsNvSentenceInputRow:
    """One row of the sentence inputs view: a sentence or aggregate group of
    sentences (NV treats aggregates like new individual sentences and ignores the
    constituent sentences)."""

    sentence_id: int = attr.ib(validator=attr_validators.is_int)
    """Recidiviz's ID for the sentence."""

    sentence_external_id: str | None = attr.ib(validator=attr_validators.is_opt_str)
    """NDOC's ID for the sentence. Nothing reads it yet, so a null one is kept."""

    case_number: str | None = attr.ib(validator=attr_validators.is_opt_str)
    """The case number NDOC records for the sentence's case, such as a court case
    number. The page shows it as the case's title. An aggregate has a case number of
    its own, which isn't that of any sentence inside it. Null when ingest has no case
    number for the sentence."""

    offender_case_id: str | None = attr.ib(validator=attr_validators.is_opt_str)
    """NDOC's internal ID for the sentence's case, OFFSENTENCES.OFFENDERCASESID. The
    page groups sentences into cases by it and never shows it. An aggregate has a
    case ID of its own, which isn't that of any sentence inside it. Null when NDOC
    records none."""

    status: StateSentenceStatus = attr.ib(
        validator=attr.validators.in_(StateSentenceStatus)
    )
    """The sentence's status now, from the sentence inputs view's status column."""

    sentence_type: SentenceType | None = attr.ib(
        validator=attr.validators.optional(attr.validators.in_(SentenceType))
    )
    """Null when the view has none, which build_calculation_input raises on."""

    imposed_date: datetime.date | None = attr.ib(validator=attr_validators.is_opt_date)
    """The date the sentence was imposed. The page shows it as the sentence's
    sentenced date, and _sequence_numbers_by_sentence_id numbers the sentences in
    its order, with undated ones last. It's NDOC's sentence date, unless that's
    missing or in the future. Then it's the earliest sentence date in the same
    case, or else the booking's admission date. Null when the view has none."""

    start_date_before_jail_credit: datetime.date | None = attr.ib(
        validator=attr_validators.is_opt_date
    )
    """NDOC's service begin date. Null until the person starts serving the
    sentence. NDOC records a projected date for some consecutive sentences, which
    can be after the day the sentence data was last synced."""

    actual_end_date_exclusive: datetime.date | None = attr.ib(
        validator=attr_validators.is_opt_date
    )
    """The day after the person stopped serving the sentence, by parole or
    expiration. Null while it's still being served or if it never was."""

    parent_sentence_ids: list[int] = attr.ib(validator=attr_validators.is_list_of(int))
    """The sentences this one is consecutive to."""

    jail_credit_days: int = attr.ib(validator=attr_validators.is_non_negative_int)
    """Days of jail credit, the time served before sentencing that counts toward
    the sentence. Zero when the view has none."""

    min_term: Term = attr.ib(validator=attr.validators.instance_of(Term))
    """All zeros when the view has no min term."""

    max_term: Term = attr.ib(validator=attr.validators.instance_of(Term))
    """All zeros when the view has no max term."""

    offense_code: str | None = attr.ib(validator=attr_validators.is_opt_str)
    """The view's statute column, NDOC's offense code in its SMART NOC format, such
    as D01216A00NV. Null for an aggregate, which has one offense per sentence it
    combines."""

    offense_date: datetime.date | None = attr.ib(validator=attr_validators.is_opt_date)
    """The date of the sentence's offense. Null when the view has none."""

    offense_category: NevadaOffenseCategory = attr.ib(
        validator=attr.validators.in_(NevadaOffenseCategory)
    )
    """NDOC's felony category, A to E, where A is the most severe. UNKNOWN when NDOC
    records none. An aggregate has the category NDOC records on the aggregate
    itself."""

    offense_groups: list[str] = attr.ib(validator=attr_validators.is_list_of(str))
    """NDOC's offense groups, such as VIOLENCE or DUI, each listed once. Empty when
    NDOC records none. An aggregate has the groups NDOC records on the aggregate
    itself."""

    offense_description: str | None = attr.ib(validator=attr_validators.is_opt_str)
    """NDOC's uppercase description of the offense, such as POSSESSION OF
    CONTROLLED SUBSTANCE, from the description of the sentence's own charge. Null
    when the sentence has no charge with the sentence's external ID. An
    aggregate's is NDOC's placeholder AGGREGATE, as is that of a sentence NDOC
    gives the aggregate offense code but no list of sentences it combines."""

    is_aggregate: bool = attr.ib(validator=attr_validators.is_bool)
    """Whether the row is an aggregate that combines other sentences rather than
    one sentence."""

    aggregate_sentence_id: int | None = attr.ib(validator=attr_validators.is_opt_int)
    """The aggregate this sentence is inside, or null when it isn't in one."""

    osm_retro_date: datetime.date | None = attr.ib(
        validator=attr_validators.is_opt_date
    )
    """The RETRO date in NDOC's OSM system, the date the sentence's terms count
    from. Null when OSM has none."""

    osm_parole_eligibility_date: datetime.date | None = attr.ib(
        validator=attr_validators.is_opt_date
    )
    """The parole eligibility date (PED) NDOC's OSM system calculated under current
    law. Null when OSM has none, as for a LIFE without parole sentence."""

    osm_projected_expiration_date: datetime.date | None = attr.ib(
        validator=attr_validators.is_opt_date
    )
    """The projected expiration date (PEXD) OSM calculated under current law, which
    assumes the resident keeps earning every credit they can. Null when OSM has
    none."""

    osm_mandatory_parole_release_date: datetime.date | None = attr.ib(
        validator=attr_validators.is_opt_date
    )
    """The mandatory parole release date (MPR) OSM calculated under current law,
    the date NDOC must release the resident to parole from this sentence if the
    parole board hasn't done so earlier. Null when OSM has none, or when OSM's MPR
    is after the sentence's PEXD or CEXD, which ingest treats as out of date."""

    osm_bottom_parole_eligibility_date: datetime.date | None = attr.ib(
        validator=attr_validators.is_opt_date
    )
    """The bottom parole eligibility date (BPED) OSM calculated under current law.
    OSM counts it from an aggregate's RETRO date and the share of the aggregate's
    min term that must be served first. Null when OSM has none; in NDOC's data
    only aggregates have one."""


@attr.define(frozen=True, kw_only=True)
class UsNvResidentInputs:
    """One Nevada resident's identifying fields and the rows of every sentence in
    their current stay in custody."""

    person_id: int = attr.ib(validator=attr_validators.is_int)
    """Recidiviz's ID for the resident."""

    pseudonymized_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Stable pseudonymous ID. The resident's page URL uses this ID."""

    ndoc_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """NDOC's ID for the resident, their US_NV_OFFENDERIDDISPLAY, which NDOC staff
    see and use."""

    given_names: str = attr.ib(validator=attr_validators.is_str)
    """The resident's given names. Empty when the person record has none."""

    surname: str = attr.ib(validator=attr_validators.is_str)
    """The resident's surname. Empty when the person record has none."""

    booking_number: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """NDOC's ID for the current stay in custody."""

    sentence_rows: list[UsNvSentenceInputRow] = attr.ib(
        validator=[
            attr_validators.is_non_empty_list,
            attr_validators.is_list_of(UsNvSentenceInputRow),
        ]
    )
    """One row per sentence and aggregate in the stay, including the sentences
    inside each aggregate."""

    @property
    def calculated_sentence_rows(self) -> list[UsNvSentenceInputRow]:
        """Returns the rows the calculator gets: every row except the sentences
        inside an aggregate, since NDOC serves an aggregate as one sentence."""
        return [r for r in self.sentence_rows if r.aggregate_sentence_id is None]

    def build_calculation_input(
        self, *, last_synced_date: datetime.date
    ) -> SentenceCalculationInput:
        """Returns the SB 413 calculator input for the resident's calculated
        sentence rows, as of last_synced_date, the day the sentence data was last
        synced.

        Every sentence gets its own start date and actual end date. The
        calculator starts a consecutive sentence on its own start date only if
        that's on or before last_synced_date, and otherwise the day after its
        parent ends.

        A sentence consecutive to a sentence inside an aggregate is made
        consecutive to the aggregate instead, since the calculator never sees
        the sentence inside it.

        Raises a ValueError when a sentence has no sentence type, or is
        consecutive to more than one sentence, since a calculator sentence has
        one parent.
        """
        # TODO(NV-139): Confirm with NDOC that a sentence consecutive to a sentence
        # inside an aggregate should be consecutive to the aggregate.
        aggregate_id_by_sentence_id = {
            r.sentence_id: r.aggregate_sentence_id
            for r in self.sentence_rows
            if r.aggregate_sentence_id is not None
        }
        return SentenceCalculationInput(
            state_code=StateCode.US_NV,
            sentences=[
                self._build_sentence(
                    row=row, aggregate_id_by_sentence_id=aggregate_id_by_sentence_id
                )
                for row in self.calculated_sentence_rows
            ],
            law_regime_id=US_NV_LAW_REGIME_ID,
            person=NevadaPerson(),
            last_synced_date=last_synced_date,
            # Nevada's sanctions and forfeitures aren't read yet, like its earned
            # credits.
            discipline_records=DisciplineRecords(earning_stops=[], forfeitures=[]),
            earned_credit_history=None,
        )

    @staticmethod
    def _build_sentence(
        *,
        row: UsNvSentenceInputRow,
        aggregate_id_by_sentence_id: dict[int, int],
    ) -> Sentence:
        """Returns the calculator's sentence for row, made consecutive to the
        aggregate in place of any parent inside one, using
        aggregate_id_by_sentence_id."""
        if row.sentence_type is None:
            raise ValueError(
                f"Sentence [{row.sentence_id}] has no sentence type, so its dates "
                f"can't be calculated."
            )
        parent_ids = sorted(
            {aggregate_id_by_sentence_id.get(p, p) for p in row.parent_sentence_ids}
        )
        if len(parent_ids) > 1:
            raise ValueError(
                f"Sentence [{row.sentence_id}] is consecutive to more than one "
                f"sentence ({', '.join(f'[{p}]' for p in parent_ids)}), but the "
                f"calculator takes one parent."
            )
        parent_sentence_id = str(parent_ids[0]) if parent_ids else None
        return create_sentence(
            state_code=StateCode.US_NV,
            sentence_id=str(row.sentence_id),
            min_term=row.min_term,
            max_term=row.max_term,
            sentence_type=row.sentence_type,
            start_date=row.start_date_before_jail_credit,
            actual_end_date_exclusive=row.actual_end_date_exclusive,
            parent_sentence_id=parent_sentence_id,
            initial_time_served=Term(years=0, months=0, days=row.jail_credit_days),
            status=_calculator_sentence_status(row.status),
            is_vacated=row.status is StateSentenceStatus.VACATED,
            is_aggregate=row.is_aggregate,
            # TODO(NV-170): SB 413's rules give an UNKNOWN category or group the min
            # term reduction, so a sentence that is really category A or B, or
            # violent or sexual, gets a PED that's too early. Count the residents
            # this affects once ingest has fresh categories and groups, and decide
            # how to handle them.
            raw_offense_category=row.offense_category.value,
            raw_offense_group=_calculator_offense_group(row.offense_groups).value,
            offense_id=_UNKNOWN_OFFENSE_ID,
        )


def _calculator_sentence_status(status: StateSentenceStatus) -> SentenceStatus:
    """Returns the calculator's status for a sentence with this status. Nothing in
    StateSentenceStatus means paroled, so no sentence gets PAROLED."""
    if status.is_considered_serving_status:
        return SentenceStatus.ACTIVE
    if status is StateSentenceStatus.IMPOSED_PENDING_SERVING:
        return SentenceStatus.PENDING
    if status.is_terminating_status:
        return SentenceStatus.DISCHARGED
    if status in _UNKNOWN_CALCULATOR_STATUSES:
        return SentenceStatus.UNKNOWN
    raise ValueError(f"Unexpected sentence status [{status}]")


def _calculator_offense_group(offense_groups: list[str]) -> NevadaOffenseGroup:
    """Returns the most severe offense group attached to the sentence. UNKNOWN when
    offense_groups has none of _CALCULATOR_OFFENSE_GROUPS_IN_ORDER, as for a
    sentence with no group or only DUI, which the calculator has no group for."""
    # TODO(OBT-58169): Pass every group once the calculator takes a list of them
    # (#113674).
    for offense_group in _CALCULATOR_OFFENSE_GROUPS_IN_ORDER:
        if offense_group.value in offense_groups:
            return offense_group
    return NevadaOffenseGroup.UNKNOWN
