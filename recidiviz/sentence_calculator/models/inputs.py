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
"""Input data models for sentence calculator."""

import abc
from abc import ABCMeta
from collections import Counter
from collections.abc import Sequence
from datetime import date
from enum import Enum, EnumMeta

import attr

from recidiviz.common import attr_validators
from recidiviz.common.constants.states import StateCode
from recidiviz.common.recidiviz_attr_validators import is_state_code


@attr.define(frozen=True, kw_only=True)
class Term:
    """A sentence term expressed in years, months, and days.

    Used for min_term and max_term fields in Sentence. The conversion to days
    is either directly computed from the calendar or handled by the calculator
    engine using the formula:
        total_days = (years * days_per_year) + (months * days_per_month) + days
    where days_per_year and days_per_month are configured for the calculation
    regime. Whether to use flat days-per-month/year or calendar days is also
    configured per regime.
    """

    years: int = attr.ib(default=0, validator=attr_validators.is_non_negative_int)
    months: int = attr.ib(default=0, validator=attr_validators.is_non_negative_int)
    days: int = attr.ib(default=0, validator=attr_validators.is_non_negative_int)


class _ABCEnumMeta(ABCMeta, EnumMeta):
    """Metaclass combining ABCMeta and EnumMeta.

    `enum.Enum` uses `EnumMeta`, and `abc.ABC` uses `ABCMeta`; a class can't
    inherit from bases with unrelated metaclasses, so OffenseCategory and
    OffenseGroup below use this combined metaclass to be both at once.
    """


class OffenseCategory(Enum, metaclass=_ABCEnumMeta):
    """Abstract base for state-specific offense category enums.

    Defines no members itself. Each state supplies its own concrete category
    values.
    """


class OffenseGroup(Enum, metaclass=_ABCEnumMeta):
    """Abstract base for state-specific offense group enums.

    Defines no members itself. Each state supplies its own concrete group
    values.
    """


class CreditType(Enum, metaclass=_ABCEnumMeta):
    """Abstract base for state-specific earned credit type enums.

    Defines no members itself. Each state supplies its own concrete credit
    types.
    """


class EarningStopKind(Enum, metaclass=_ABCEnumMeta):
    """Abstract base for state-specific enums of the sanctions during which a
    sentence earns no release credits.

    Defines no members itself. Each state supplies its own concrete kinds, and
    a regime's earning_stops block names the ones it accepts.
    """


@attr.define(frozen=True, kw_only=True)
class EarningStop:
    """A sanction that stops a sentence's release credits for a number of days,
    counted as real calendar days from the day it takes effect. A regime whose
    sentences start earning late says so in its own rules; that is not a
    stop."""

    sentence_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The sentence whose earning stops. A sanction that stops more than one
    sentence is one record per sentence."""

    kind: EarningStopKind = attr.ib(
        validator=attr.validators.instance_of(EarningStopKind)
    )
    """What kind of sanction this is, as the state's EarningStopKind subclass."""

    start_date: date = attr.ib(validator=attr_validators.is_date)
    """The day earning stops: the hearing date the sanction was imposed on."""

    days: int = attr.ib(validator=attr_validators.is_positive_int)
    """How many days earning stops for. Days later rescinded are not counted."""

    is_concurrent: bool = attr.ib(validator=attr_validators.is_bool)
    """Whether the state marks the sanction concurrent, so it starts on its
    own start date even while an earlier sanction is still running, and the
    days the two share count once. Otherwise a sanction that starts while an
    earlier one is running waits and serves its days after it."""

    source_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Identifier of the record the sanction came from, for the trace."""


@attr.define(frozen=True, kw_only=True)
class CreditForfeiture:
    """Release credits a sentence loses because of a violation."""

    sentence_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The sentence the credits come off. A forfeiture comes off one sentence
    only."""

    date: date = attr.ib(validator=attr_validators.is_date)
    """The day of the violation, which bounds the credits the forfeiture can
    take."""

    days: int = attr.ib(validator=attr_validators.is_positive_int)
    """How many credit days are forfeited. Days later restored are not
    counted."""

    is_mandatory: bool = attr.ib(validator=attr_validators.is_bool)
    """Whether the statute sets the days, as it does the five days for a
    positive drug test. A mandatory forfeiture takes its full days: what the
    credits held on the day of the violation cannot cover carries forward
    against later credits. Any other forfeiture takes at most the credits
    held that day."""

    source_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Identifier of the record the forfeiture came from, for the trace."""


class SentenceType(Enum):
    """Type of sentence.

    Currently this only captures the 'exceptional' types."""

    DEATH = "DEATH"
    LWO = "LWO"  # Life without possibility of parole
    LIFE = "LIFE"
    OTHER = "OTHER"  # A sentence with an end date


# The sentence types that have no end date, ordered most to least severe.
NO_END_DATE_SENTENCE_TYPES_BY_SEVERITY = [
    SentenceType.DEATH,
    SentenceType.LWO,
    SentenceType.LIFE,
]

# The sentence types that have neither a min term nor a max term, so they're never
# parole eligible.
NO_TERMS_SENTENCE_TYPES = frozenset({SentenceType.LWO, SentenceType.DEATH})


class SentenceStatus(Enum):
    """Where a sentence stands as of the calculation."""

    PENDING = "PENDING"  # Imposed, but not yet being served
    ACTIVE = "ACTIVE"  # Currently being served
    PAROLED = "PAROLED"  # The person was released to parole on this sentence
    DISCHARGED = "DISCHARGED"  # Complete, with nothing left to serve
    # The state's status doesn't say which of the above the sentence is in, such
    # as a suspended sentence. Nothing in the calculator reads status yet.
    # TODO(NV-156): Decide how UNKNOWN behaves wherever the calculator starts
    # reading status, such as picking active sentences (NV-142).
    UNKNOWN = "UNKNOWN"


class TermType(Enum):
    """A sentence term that a reduction can come off. The values match the
    Sentence fields that hold the terms."""

    MIN_TERM = "min_term"
    MAX_TERM = "max_term"


@attr.define(frozen=True, kw_only=True)
class Sentence(abc.ABC):
    """A single sentence node in a sentence calculation DAG.

    This represents one sentence with its term lengths, offense characteristics,
    and relationship to other consecutive sentences via parent_sentence_id.

    Sentence terms can be specified using the Term structure (years/months/days)
    via min_term and max_term fields. These can be omitted as needed, e.g. a
    life without parole sentence might not have a min term, and neither would a
    sentence in a state without the concept of parole.

    Fields below are common to every state's sentences and are defined
    directly on this class. Fields whose concrete type varies by state (e.g.
    offense_category, offense_group) are left abstract here and must be
    supplied by a state-specific subclass, since only that subclass knows
    which concrete enum type applies. Use create_sentence from
    recidiviz.sentence_calculator.models.state_inputs to build the right
    subclass for a given state code.
    """

    sentence_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Identifier that uniquely identifies this sentence within a calculation."""

    offense_id: int = attr.ib(validator=attr_validators.is_int)
    """A code that uniquely identifies the offense this sentence is tied to. For
    Nevada, this is the NOC (Nevada Offense Code)."""

    # TODO(NV-138): Raise when a sentence that isn't PAROLED or DISCHARGED has an
    # actual_end_date_exclusive, once the sentence calculator input view stops
    # setting one when a sentence goes from SERVING back to IMPOSED_PENDING_SERVING.
    status: SentenceStatus = attr.ib(validator=attr.validators.in_(SentenceStatus))
    """Whether the sentence is pending, active, paroled, or discharged."""

    min_term: Term = attr.ib(validator=attr.validators.instance_of(Term))
    """Time until eligible to go before the parole board."""

    max_term: Term = attr.ib(validator=attr.validators.instance_of(Term))
    """Time until the sentence is complete."""

    sentence_type: SentenceType | None = attr.ib(
        default=None,
        validator=attr.validators.optional(attr.validators.in_(SentenceType)),
    )
    """Exceptional sentence type (e.g. life, life without parole, death), if any."""

    start_date: date | None = attr.ib(
        default=None, validator=attr_validators.is_opt_date
    )
    """Date this sentence begins. Every root sentence has one. A consecutive sentence
    has one if the person has started serving it, and may have a projected one
    after the input's last_synced_date, which the calculator ignores. Without a
    start date on or before last_synced_date, a consecutive sentence starts the day
    after its parent ends."""

    parent_sentence_id: str | None = attr.ib(
        default=None, validator=attr_validators.is_opt_str
    )
    """ID of the sentence this sentence runs consecutive to. None if it's a root sentence."""

    actual_end_date_exclusive: date | None = attr.ib(
        default=None, validator=attr_validators.is_opt_date
    )
    """The day after the last day the person served this sentence, if they have
    stopped serving it, whether through parole or expiration. None if they're still
    serving it or haven't started it."""
    law_regime_id: str | None = attr.ib(
        default=None, validator=attr_validators.is_opt_non_empty_str
    )
    """Name of the law regime this sentence is calculated under, or None for
    the calculation's regime. A person can hold sentences from different eras,
    each under its own regime."""

    initial_time_served: Term = attr.ib(
        factory=Term, validator=attr.validators.instance_of(Term)
    )
    """Credit for time already served prior to this sentence (jail time).
    Converted to days using the regime's conversion settings (fixed or
    calendar-based). (The factory ensures this instance isn't reused.)"""

    is_vacated: bool = attr.ib(default=False, validator=attr_validators.is_bool)
    """Whether a court vacated the sentence, for example by overturning it. The
    calculator leaves a vacated sentence out, and a sentence consecutive to it
    becomes a root sentence. A sentence calculated at sentencing is never
    vacated."""

    is_aggregate: bool = attr.ib(default=False, validator=attr_validators.is_bool)
    """Whether the state combined other sentences into this one and serves it in
    their place, as Nevada does with an aggregate sentence. The calculator gets
    the aggregate, not the sentences inside it. Only an aggregate gets a BPED."""

    @property
    def has_end_date(self) -> bool:
        """Whether the sentence ends on a date the calculator can project. A LIFE,
        LWO, or DEATH sentence has no end date, so its max term is never read and a
        sentence consecutive to it never starts."""
        return self.sentence_type not in NO_END_DATE_SENTENCE_TYPES_BY_SEVERITY

    def actual_end_date_exclusive_after(self, start_date: date) -> date | None:
        """Returns actual_end_date_exclusive, or None if the sentence has none or it's
        on or before start_date. The sentence calculator input view sets an actual
        end when a sentence goes from SERVING back to IMPOSED_PENDING_SERVING, and
        that end can fall before the sentence's start date, so such ends are
        ignored and the sentence runs to its projected end."""
        # TODO(NV-138): Raise on an actual end on or before the start date again
        # once the input view stops setting one for sentences that go back to
        # IMPOSED_PENDING_SERVING.
        if (
            self.actual_end_date_exclusive is None
            or self.actual_end_date_exclusive <= start_date
        ):
            return None
        return self.actual_end_date_exclusive

    @property
    def is_parole_eligible(self) -> bool:
        """Whether the sentence has a parole eligibility date. LWO and DEATH
        sentences don't, and neither does a LIFE sentence with no min term (which
        is what defines an LWO sentence in NV, but might be different elsewhere)."""
        if self.sentence_type in NO_TERMS_SENTENCE_TYPES:
            return False
        if self.sentence_type is SentenceType.LIFE:
            return self.min_term != Term()
        return True

    @property
    @abc.abstractmethod
    def offense_category(self) -> OffenseCategory:
        """Severity category of the offense underlying this sentence."""

    @property
    @abc.abstractmethod
    def offense_group(self) -> OffenseGroup:
        """Offense type grouping (e.g. violence, sex) for this sentence."""

    @abc.abstractmethod
    def severity_rank(self) -> tuple[int, ...]:
        """Returns a sort key for the sentence's severity, where a lower key is
        more severe. The sentence graph breaks a tie between sentences that end
        on the same date in favor of the more severe one, and only the state's
        subclass knows how its categories and groups rank."""


@attr.define(frozen=True, kw_only=True)
class Person(abc.ABC):
    """Facts about the person whose sentences are calculated that no single
    sentence carries, such as whether the person is eligible for a release
    program. A projected date's when conditions compare them by field name.

    Defines no fields itself. Each state subclasses it with the facts its
    regimes read, the way it subclasses Sentence. Every field must have a type
    conditions can compare and must never be None, since a regime's conditions
    read it on every calculation. Use person_class from
    recidiviz.sentence_calculator.models.state_inputs to find the subclass for
    a state code.
    """


def parse_credit_type(
    *, credit_type_class: type[CreditType], credit_type_code: str
) -> CreditType:
    """Returns the member of credit_type_class with the given credit code. Raises a
    ValueError that lists the valid names if there is no such member."""
    if not credit_type_class.__members__:
        raise ValueError(
            f"{credit_type_class.__name__} has no members, so [{credit_type_code}] "
            f"is not a credit type. Add the state's credit types to "
            f"{credit_type_class.__name__}."
        )
    try:
        return credit_type_class(credit_type_code)
    except ValueError as e:
        raise ValueError(
            f"Unknown credit type [{credit_type_code}] for "
            f"{credit_type_class.__name__}. Expected one of "
            f"{[credit_type.value for credit_type in credit_type_class]}."
        ) from e


@attr.define(frozen=True, kw_only=True)
class CreditTarget:
    """A term of one sentence that an earned credit is specified to reduce."""

    sentence_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """ID of the sentence whose term the credit reduces."""

    term: TermType = attr.ib(validator=attr.validators.in_(TermType))
    """The term of that sentence the credit reduces."""


@attr.define(frozen=True, kw_only=True)
class EarnedCredit:
    """A credit a person earned and the state recorded. It shortens the terms of
    the sentences it reaches, as the law regime's earned credit rules decide."""

    credit_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Identifier that uniquely identifies this credit within a calculation."""

    credit_type: CreditType = attr.ib(validator=attr.validators.instance_of(CreditType))
    """The kind of credit, drawn from the state's own credit types."""

    days: int = attr.ib(validator=attr_validators.is_int_strict)
    """Days the credit takes off the terms it reaches. Negative for a credit that
    adds days to those terms, such as a work credit later reversed. Can be 0."""

    granted_date: date = attr.ib(validator=attr_validators.is_date)
    """Date the state granted the credit."""

    credit_type_description: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The state's description of the credit type, such as "Statutory Good Time"."""

    note: str = attr.ib(validator=attr_validators.is_str)
    """The note posted with the credit, such as "For maintaining a 4.0 GPA when
    earning AA". Empty when the poster left no note."""

    posted_by: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The user who posted the credit."""

    date_range_start_date: date | None = attr.ib(validator=attr_validators.is_opt_date)
    """First day of the date range the credit applies to. None for a credit that
    applies to something other than a date range, such as one term of one
    sentence."""

    date_range_end_date: date | None = attr.ib(validator=attr_validators.is_opt_date)
    """Last day of the date range the credit applies to, inclusive. None for a
    credit that applies to something other than a date range, such as one term of
    one sentence."""

    specified_terms: frozenset[CreditTarget] = attr.ib(
        factory=frozenset, validator=attr_validators.is_frozenset_of(CreditTarget)
    )
    """The terms the state attached the credit to. Empty for a credit that is not
    tied to particular terms."""

    def __attrs_post_init__(self) -> None:
        # TODO(NV-81): Surface a 0-day credit as a warning. The calculator still
        # applies it, so anyone auditing the calculation can see which credit
        # had 0 days.
        if (
            self.date_range_start_date is not None
            and self.date_range_end_date is not None
            and self.date_range_end_date < self.date_range_start_date
        ):
            raise ValueError(
                f"Earned credit [{self.credit_id}] has a date range that ends on "
                f"[{self.date_range_end_date}], before it starts on "
                f"[{self.date_range_start_date}]."
            )


@attr.define(frozen=True, kw_only=True)
class EarnedCreditHistory:
    """The credits the state has recorded for a person so far."""

    current_date: date = attr.ib(validator=attr_validators.is_date)
    """The day the credit records are current through, which must equal the
    calculation input's last_synced_date. The calculator projects credits only
    for time after this date."""

    # TODO(NV-85): Check with the Nevada team whether projected credits such as
    # WORK and STAT can show up with a granted_date after current_date. If they
    # can, a regime with a credit rate counts those days twice, once as recorded
    # and once as projected.
    credits: Sequence[EarnedCredit] = attr.ib(
        validator=attr_validators.is_sequence_of(EarnedCredit)
    )
    """Every credit the state has recorded, in any order. A credit can have a
    granted_date after current_date."""

    def __attrs_post_init__(self) -> None:
        credit_id_counts = Counter(credit.credit_id for credit in self.credits)
        duplicate_credit_ids = sorted(
            credit_id for credit_id, count in credit_id_counts.items() if count > 1
        )
        if duplicate_credit_ids:
            raise ValueError(
                f"Earned credit IDs must be unique, but {duplicate_credit_ids} "
                f"appear more than once."
            )


@attr.define(frozen=True, kw_only=True)
class DisciplineRecords:
    """The discipline outcomes the state recorded against a person's sentences
    that change their release credits: the sanctions that stopped earning and
    the credits taken away. A state that records neither passes empty lists."""

    earning_stops: Sequence[EarningStop] = attr.ib(
        validator=attr_validators.is_sequence_of(EarningStop)
    )
    """Every sanction that stopped a sentence's earning, in any order."""

    forfeitures: Sequence[CreditForfeiture] = attr.ib(
        validator=attr_validators.is_sequence_of(CreditForfeiture)
    )
    """Every credit forfeiture the state recorded, in any order."""

    def earning_stops_for(self, sentence_id: str) -> list[EarningStop]:
        """Returns the earning stops recorded against sentence_id."""
        return [stop for stop in self.earning_stops if stop.sentence_id == sentence_id]

    def forfeitures_for(self, sentence_id: str) -> list[CreditForfeiture]:
        """Returns the forfeitures recorded against sentence_id."""
        return [f for f in self.forfeitures if f.sentence_id == sentence_id]


@attr.define(frozen=True, kw_only=True)
class SentenceCalculationInput:
    """Used by the calculator to determine the path through the sentence graph
    that defines the end date.
    """

    state_code: StateCode = attr.ib(validator=is_state_code)
    # Must be a Sequence because list[ArbitraryStateSentence] isn't a
    # subtype of list[Sentence]
    sentences: Sequence[Sentence] = attr.ib(
        validator=attr_validators.is_sequence_of(Sentence)
    )
    law_regime_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Name of the law regime the calculation runs under. It governs every
    sentence that names no regime of its own, and the projected dates."""

    person: Person = attr.ib(
        validator=attr.validators.instance_of(Person)  # type: ignore[type-abstract]
    )
    """The facts about the person the regime's conditions read, as the
    state's Person subclass."""

    # TODO(NV-151): Derive EarnedCreditHistory.current_date from last_synced_date,
    # so callers set the day the inputs are current through once instead of in
    # two places that have to match.
    last_synced_date: date = attr.ib(validator=attr_validators.is_date)
    """The day the inputs are current through, such as the day the state's
    sentence data was last synced, or the sentencing date for a calculation at
    sentencing. Credits held through this day come from the records below;
    credits after it are projected. A consecutive sentence's own start date
    counts only if it's on or before this day."""

    discipline_records: DisciplineRecords = attr.ib(
        validator=attr.validators.instance_of(DisciplineRecords)
    )
    """The sanctions and forfeitures the state recorded against the sentences."""

    earned_credit_history: EarnedCreditHistory | None = attr.ib(
        default=None, validator=attr_validators.is_opt(EarnedCreditHistory)
    )
    """The credits the person has earned, or None if there is no record of them, as
    when sentences are calculated at sentencing. Without a history the calculator
    projects every credit from the start of each sentence."""

    def __attrs_post_init__(self) -> None:
        if self.earned_credit_history is None:
            return
        if self.earned_credit_history.current_date != self.last_synced_date:
            raise ValueError(
                f"The earned credit history is current through "
                f"[{self.earned_credit_history.current_date}], but the inputs are "
                f"current through last_synced_date [{self.last_synced_date}]. Count "
                f"both through the same day."
            )
        sentence_ids = {sentence.sentence_id for sentence in self.sentences}
        for credit in self.earned_credit_history.credits:
            unknown_sentence_ids = sorted(
                {
                    target.sentence_id
                    for target in credit.specified_terms
                    if target.sentence_id not in sentence_ids
                }
            )
            # TODO(NV-82): This should be a warning, not an error.
            if unknown_sentence_ids:
                raise ValueError(
                    f"Earned credit [{credit.credit_id}] is specified to reduce "
                    f"terms of sentences {unknown_sentence_ids}, which are not "
                    f"among the calculation's sentences {sorted(sentence_ids)}. "
                    f"Fix the sentence IDs in the credit's specified terms."
                )

    @property
    def law_regime_ids(self) -> list[str]:
        """Returns the names of every regime the calculation reads, sorted: its
        own and each one a sentence names."""
        return sorted(
            {self.law_regime_id}
            | {
                sentence.law_regime_id
                for sentence in self.sentences
                if sentence.law_regime_id is not None
            }
        )

    def law_regime_id_for(self, sentence: Sentence) -> str:
        """Returns the name of the regime sentence is calculated under: its own
        when it names one, otherwise the calculation's."""
        if sentence.law_regime_id is None:
            return self.law_regime_id
        return sentence.law_regime_id
