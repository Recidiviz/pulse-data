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
"""Tests for recidiviz/sentence_calculator/engine/ledger.py."""

import unittest
from datetime import date

import attr

from recidiviz.sentence_calculator.engine.ledger import (
    AppliedForfeiture,
    EarningPeriod,
    credit_ledger,
)
from recidiviz.sentence_calculator.models.inputs import (
    CreditForfeiture,
    EarningStop,
    TermType,
)
from recidiviz.sentence_calculator.models.outputs import EarningDelay
from recidiviz.sentence_calculator.models.rules import (
    CreditRateRule,
    CreditRateUnit,
    CreditRounding,
    EarningStopsRule,
    ReductionTarget,
)
from recidiviz.sentence_calculator.models.state_inputs.inputs_az import (
    ArizonaEarningStopKind,
)
from recidiviz.sentence_calculator.models.tracked import TrackedValue

_ONE_FOR_SIX = CreditRateRule(
    name="one_for_six",
    description="One day of credit for every six days served",
    when=None,
    rate=1,
    per_unit=6,
    unit=CreditRateUnit.DAY,
    rounding=CreditRounding.DOWN,
    applies_to=[ReductionTarget(term=TermType.MAX_TERM, when=None)],
    statute=None,
)

_PAROLE_CLASS_III_ACCEPTED = EarningStopsRule(
    kinds=frozenset({ArizonaEarningStopKind.PAROLE_CLASS_III})
)

# Longer than any case below serves, so the term never ends the ledger.
_TERM_DAYS = 36500


def _stop(
    source_id: str, start_date: date, days: int = 30, is_concurrent: bool = False
) -> EarningStop:
    return EarningStop(
        sentence_id="S1",
        kind=ArizonaEarningStopKind.PAROLE_CLASS_III,
        start_date=start_date,
        days=days,
        is_concurrent=is_concurrent,
        source_id=source_id,
    )


def _delay(rule_name: str, earning_start_date: date) -> EarningDelay:
    return EarningDelay(
        rule_name=rule_name,
        earning_start_date=TrackedValue.input(
            earning_start_date, "S1.earning_start_date"
        ),
    )


def _forfeiture(
    source_id: str, on: date, days: int, is_mandatory: bool = False
) -> CreditForfeiture:
    return CreditForfeiture(
        sentence_id="S1",
        date=on,
        days=days,
        is_mandatory=is_mandatory,
        source_id=source_id,
    )


class TestCreditLedger(unittest.TestCase):
    """Tests for credit_ledger."""

    def test_no_stops_or_forfeitures(self) -> None:
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 3, 1),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[],
            forfeitures=[],
            earning_stops_rule=None,
        )

        # 60 days served earn 10 credits.
        self.assertEqual(10, ledger.balance_days.value)
        self.assertEqual(
            [
                EarningPeriod(
                    start_date=date(2024, 1, 1), end_date_exclusive=date(2024, 3, 1)
                )
            ],
            ledger.earning_periods,
        )
        self.assertEqual(date(2024, 1, 1), ledger.last_earning_start_date)
        self.assertEqual([], ledger.forfeitures)
        self.assertEqual("S1.credit_balance_days", ledger.balance_days.label)
        self.assertEqual("10 earned - 0 forfeited = 10", ledger.balance_days.formula)

    def test_earning_ends_on_the_day_the_term_is_covered(self) -> None:
        """A 7 day term: on the sixth day served, 6 days plus the 1 credit they
        earned cover it, so the ledger ends there whatever the as-of date."""
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 3, 1),
            term_days=7,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[],
            forfeitures=[],
            earning_stops_rule=None,
        )

        self.assertEqual(date(2024, 1, 7), ledger.end_date_exclusive)
        self.assertEqual(
            [
                EarningPeriod(
                    start_date=date(2024, 1, 1), end_date_exclusive=date(2024, 1, 7)
                )
            ],
            ledger.earning_periods,
        )
        self.assertEqual(1, ledger.balance_days.value)

    def test_balance_is_capped_at_the_days_the_term_still_needed(self) -> None:
        """A 13 day term: 11 days and 1 credit fall short, and the twelfth day
        brings a second credit, so served plus held overshoot the term by one.
        The balance keeps only the credit the term needed."""
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 3, 1),
            term_days=13,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[],
            forfeitures=[],
            earning_stops_rule=None,
        )

        self.assertEqual(date(2024, 1, 13), ledger.end_date_exclusive)
        self.assertEqual(1, ledger.balance_days.value)
        self.assertEqual(
            "2 earned - 0 forfeited = 2, capped at the 1 days left of the term on "
            "2024-01-12",
            ledger.balance_days.formula,
        )

    def test_a_forfeiture_before_the_term_is_covered_pushes_the_cover_day_out(
        self,
    ) -> None:
        """A 14 day term is covered on the twelfth day with 2 credits. Forfeiting
        one of them on the tenth day leaves 1 held, so the term is not covered
        until the thirteenth day."""
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 3, 1),
            term_days=14,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[],
            forfeitures=[_forfeiture("FF-1", date(2024, 1, 10), 1)],
            earning_stops_rule=None,
        )

        self.assertEqual(date(2024, 1, 14), ledger.end_date_exclusive)
        self.assertEqual(1, ledger.balance_days.value)

    def test_a_mandatory_forfeiture_carries_its_shortfall_forward(self) -> None:
        """Twelve days in, 2 credits are held. A mandatory forfeiture of 5 takes
        both and carries 3 against the credits earned after it, so 60 days
        earn 10 credits and hold 5. An ordinary forfeiture of 5 would take the
        2 held and drop the rest, leaving 8."""

        def balance(is_mandatory: bool, last_synced_date: date) -> int:
            return credit_ledger(
                sentence_id="S1",
                start_date=date(2024, 1, 1),
                last_synced_date=last_synced_date,
                term_days=_TERM_DAYS,
                credit_rate=_ONE_FOR_SIX,
                earning_delay=None,
                earning_stops=[],
                forfeitures=[_forfeiture("FF-1", date(2024, 1, 12), 5, is_mandatory)],
                earning_stops_rule=None,
            ).balance_days.value

        self.assertEqual(5, balance(True, date(2024, 3, 1)))
        self.assertEqual(8, balance(False, date(2024, 3, 1)))
        # Two days after the violation the shortfall is still owed.
        self.assertEqual(-3, balance(True, date(2024, 1, 14)))
        self.assertEqual(0, balance(False, date(2024, 1, 14)))

    def test_a_mandatory_shortfall_leaves_nothing_for_the_next_forfeiture(
        self,
    ) -> None:
        """After the mandatory forfeiture above, a 5 day forfeiture on day 18,
        when 3 credits are earned and 3 are still owed, finds no credits to
        take."""
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 3, 1),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[],
            forfeitures=[
                _forfeiture("FF-1", date(2024, 1, 12), 5, is_mandatory=True),
                _forfeiture("FF-2", date(2024, 1, 18), 5),
            ],
            earning_stops_rule=None,
        )

        [mandatory, ordinary] = ledger.forfeitures
        self.assertEqual(
            (2, 5, 3),
            (mandatory.credits_on_date, mandatory.days_taken, mandatory.days_carried),
        )
        self.assertEqual(
            (0, 0, 0),
            (ordinary.credits_on_date, ordinary.days_taken, ordinary.days_carried),
        )
        self.assertEqual(5, ledger.balance_days.value)
        tree = ledger.balance_days.to_derivation_tree()
        _, forfeited = tree["derived_from"]
        self.assertEqual(
            "5 forfeited on 2024-01-12, mandatory, 2 credits held that day; 3 "
            "carried against later credits = 5",
            forfeited["derived_from"][0]["formula"],
        )

    def test_a_shortfall_never_holds_the_term_past_the_days_served(self) -> None:
        """A flat 100 day term earns nothing, so a mandatory forfeiture of 5 on
        the tenth day can never be earned back. The days served cover the term
        on the hundredth day all the same, and the shortfall is dropped."""
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 6, 1),
            term_days=100,
            credit_rate=attr.evolve(_ONE_FOR_SIX, rate=0.0),
            earning_delay=None,
            earning_stops=[],
            forfeitures=[_forfeiture("FF-1", date(2024, 1, 10), 5, is_mandatory=True)],
            earning_stops_rule=None,
        )

        self.assertEqual(date(2024, 4, 10), ledger.end_date_exclusive)
        self.assertEqual(0, ledger.balance_days.value)
        self.assertEqual(
            "0 earned - 5 forfeited = -5, the 5 still owed dropped since the days "
            "served covered the term on 2024-04-09",
            ledger.balance_days.formula,
        )

    def test_ordinary_forfeitures_take_the_credits_held_before_a_mandatory_one(
        self,
    ) -> None:
        """On 2024-01-20, 3 credits are held. An ordinary forfeiture of 2 and a
        mandatory one of 5 on that day take 7 in all whichever record comes
        first: the ordinary one takes 2 of the 3 held, the mandatory one its
        full 5 with 4 carried."""
        for ordinary_id, mandatory_id in (("A", "B"), ("B", "A")):
            with self.subTest(ordinary_id=ordinary_id, mandatory_id=mandatory_id):
                ledger = credit_ledger(
                    sentence_id="S1",
                    start_date=date(2024, 1, 1),
                    last_synced_date=date(2024, 1, 21),
                    term_days=_TERM_DAYS,
                    credit_rate=_ONE_FOR_SIX,
                    earning_delay=None,
                    earning_stops=[],
                    forfeitures=[
                        _forfeiture(mandatory_id, date(2024, 1, 20), 5, True),
                        _forfeiture(ordinary_id, date(2024, 1, 20), 2),
                    ],
                    earning_stops_rule=None,
                )

                [ordinary, mandatory] = ledger.forfeitures
                self.assertEqual(ordinary_id, ordinary.forfeiture.source_id)
                self.assertEqual(
                    (3, 2, 0),
                    (
                        ordinary.credits_on_date,
                        ordinary.days_taken,
                        ordinary.days_carried,
                    ),
                )
                self.assertEqual(
                    (1, 5, 4),
                    (
                        mandatory.credits_on_date,
                        mandatory.days_taken,
                        mandatory.days_carried,
                    ),
                )
                self.assertEqual(3 - 7, ledger.balance_days.value)

    def test_the_last_synced_date_ends_the_ledger_before_the_term_is_covered(
        self,
    ) -> None:
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 1, 4),
            term_days=7,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[],
            forfeitures=[],
            earning_stops_rule=None,
        )

        self.assertEqual(date(2024, 1, 4), ledger.end_date_exclusive)
        self.assertEqual(0, ledger.balance_days.value)

    def test_fraction_of_a_credit_is_dropped(self) -> None:
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 1, 12),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[],
            forfeitures=[],
            earning_stops_rule=None,
        )

        # 11 days served is 1.83 credits.
        self.assertEqual(1, ledger.balance_days.value)

    def test_half_of_a_credit_rounds_up_when_the_rate_says_so(self) -> None:
        def balance(last_synced_date: date) -> int:
            return credit_ledger(
                sentence_id="S1",
                start_date=date(2024, 1, 1),
                last_synced_date=last_synced_date,
                term_days=_TERM_DAYS,
                credit_rate=attr.evolve(_ONE_FOR_SIX, rounding=CreditRounding.HALF_UP),
                earning_delay=None,
                earning_stops=[],
                forfeitures=[],
                earning_stops_rule=None,
            ).balance_days.value

        # 20 days served is 3.33 credits; 21 days is 3.5, which rounds up.
        self.assertEqual(3, balance(date(2024, 1, 21)))
        self.assertEqual(4, balance(date(2024, 1, 22)))

    def test_discipline_calculation_one(self) -> None:
        """Lesson 11's Discipline Calculation 1: a sentence begun 2015-05-06, two
        30-day Parole Class III sanctions at hearings on 2016-05-27 and
        2016-08-01, and 15 days forfeited. The answer key counts the earning
        periods in worksheet months, 1 year 1 month 26 days, and gets 1 month 24
        days of credit. In real days the periods are 387 and 36 days, 423 in
        all, which earn 70 credits and leave a balance of 55."""
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2015, 5, 6),
            last_synced_date=date(2016, 8, 31),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[
                _stop("DSC-2", date(2016, 8, 1)),
                _stop("DSC-1", date(2016, 5, 27)),
            ],
            forfeitures=[_forfeiture("DSC-3", on=date(2016, 8, 1), days=15)],
            earning_stops_rule=_PAROLE_CLASS_III_ACCEPTED,
        )

        self.assertEqual(
            [
                EarningPeriod(
                    start_date=date(2015, 5, 6), end_date_exclusive=date(2016, 5, 27)
                ),
                EarningPeriod(
                    start_date=date(2016, 6, 26), end_date_exclusive=date(2016, 8, 1)
                ),
                EarningPeriod(
                    start_date=date(2016, 8, 31), end_date_exclusive=date(2016, 8, 31)
                ),
            ],
            ledger.earning_periods,
        )
        self.assertEqual([387, 36, 0], [p.days for p in ledger.earning_periods])
        self.assertEqual(date(2016, 8, 31), ledger.last_earning_start_date)
        self.assertEqual(
            [
                AppliedForfeiture(
                    forfeiture=_forfeiture("DSC-3", on=date(2016, 8, 1), days=15),
                    credits_on_date=70,
                    days_taken=15,
                )
            ],
            ledger.forfeitures,
        )
        self.assertEqual(55, ledger.balance_days.value)
        self.assertEqual("55", str(ledger.balance_days.value))
        self.assertEqual("70 earned - 15 forfeited = 55", ledger.balance_days.formula)

    def test_trace_names_each_period_stop_and_forfeiture(self) -> None:
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 4, 1),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[_stop("DSC-1", date(2024, 2, 1), days=10)],
            forfeitures=[_forfeiture("DSC-2", on=date(2024, 3, 1), days=3)],
            earning_stops_rule=_PAROLE_CLASS_III_ACCEPTED,
        )

        tree = ledger.balance_days.to_derivation_tree()
        earned, forfeited = tree["derived_from"]
        self.assertEqual("S1.credits_earned", earned["label"])
        self.assertEqual("one_for_six", earned["rule"])
        self.assertEqual(
            "81 days × 1 days per 6 days served, fraction dropped = 13",
            earned["formula"],
        )
        self.assertEqual(
            [
                "2024-01-01 to 2024-02-01 = 31 days, ended by PAROLE_CLASS_III "
                "[DSC-1] for 10 days",
                "2024-02-11 to 2024-04-01 = 50 days",
            ],
            [p["formula"] for p in earned["derived_from"][0]["derived_from"]],
        )
        self.assertEqual("S1.credits_forfeited", forfeited["label"])
        self.assertEqual(
            "min(3 forfeited on 2024-03-01, 8 credits held that day) = 3",
            forfeited["derived_from"][0]["formula"],
        )

    def test_overlapping_stops_stack_end_to_end(self) -> None:
        """A second sanction heard while the first is still running swallows
        its earning period whole, and its days run after the first's."""
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 6, 1),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[
                _stop("DSC-1", date(2024, 2, 1), days=30),
                _stop("DSC-2", date(2024, 2, 15), days=30),
            ],
            forfeitures=[],
            earning_stops_rule=_PAROLE_CLASS_III_ACCEPTED,
        )

        self.assertEqual(
            [
                EarningPeriod(
                    start_date=date(2024, 1, 1), end_date_exclusive=date(2024, 2, 1)
                ),
                EarningPeriod(
                    start_date=date(2024, 3, 2), end_date_exclusive=date(2024, 3, 2)
                ),
                EarningPeriod(
                    start_date=date(2024, 4, 1), end_date_exclusive=date(2024, 6, 1)
                ),
            ],
            ledger.earning_periods,
        )
        self.assertEqual(date(2024, 4, 1), ledger.last_earning_start_date)

    def test_a_concurrent_stop_overlaps_the_running_one(self) -> None:
        """A second sanction marked concurrent starts on its own hearing date
        while the first is still running. The 14 days they share count once:
        earning stops from 2024-02-01 through 2024-03-15, 44 days rather than
        the 60 the two would take end to end."""
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 6, 1),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[
                _stop("DSC-1", date(2024, 2, 1), days=30),
                _stop("DSC-2", date(2024, 2, 15), days=30, is_concurrent=True),
            ],
            forfeitures=[],
            earning_stops_rule=_PAROLE_CLASS_III_ACCEPTED,
        )

        self.assertEqual(
            [
                EarningPeriod(
                    start_date=date(2024, 1, 1), end_date_exclusive=date(2024, 2, 1)
                ),
                EarningPeriod(
                    start_date=date(2024, 3, 2), end_date_exclusive=date(2024, 3, 2)
                ),
                EarningPeriod(
                    start_date=date(2024, 3, 16), end_date_exclusive=date(2024, 6, 1)
                ),
            ],
            ledger.earning_periods,
        )
        self.assertEqual(date(2024, 3, 16), ledger.last_earning_start_date)
        # 31 + 77 earning days.
        self.assertEqual(18, ledger.balance_days.value)

    def test_a_concurrent_stop_inside_a_running_one_adds_no_days(self) -> None:
        """A concurrent sanction that ends before the running one does changes
        nothing: its days all fall inside the first's."""
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 6, 1),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[
                _stop("DSC-1", date(2024, 2, 1), days=30),
                _stop("DSC-2", date(2024, 2, 5), days=10, is_concurrent=True),
            ],
            forfeitures=[],
            earning_stops_rule=_PAROLE_CLASS_III_ACCEPTED,
        )

        self.assertEqual(date(2024, 3, 2), ledger.last_earning_start_date)
        self.assertEqual(
            EarningPeriod(
                start_date=date(2024, 3, 2), end_date_exclusive=date(2024, 6, 1)
            ),
            ledger.earning_periods[-1],
        )

    def test_a_concurrent_stop_heard_the_same_day_overlaps_the_plain_one(self) -> None:
        """Two sanctions heard the same day, one plain and one concurrent, stop
        earning for the longer of the two, not the sum. The concurrent one runs
        beside the plain one whichever source id sorts first."""
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 6, 1),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[
                _stop("DSC-1", date(2024, 2, 1), days=30),
                _stop("DSC-0", date(2024, 2, 1), days=30, is_concurrent=True),
            ],
            forfeitures=[],
            earning_stops_rule=_PAROLE_CLASS_III_ACCEPTED,
        )

        self.assertEqual(
            [
                EarningPeriod(
                    start_date=date(2024, 1, 1), end_date_exclusive=date(2024, 2, 1)
                ),
                EarningPeriod(
                    start_date=date(2024, 3, 2), end_date_exclusive=date(2024, 3, 2)
                ),
                EarningPeriod(
                    start_date=date(2024, 3, 2), end_date_exclusive=date(2024, 6, 1)
                ),
            ],
            ledger.earning_periods,
        )
        self.assertEqual(date(2024, 3, 2), ledger.last_earning_start_date)

    def test_stop_still_running_leaves_an_empty_last_period(self) -> None:
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 2, 10),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[_stop("DSC-1", date(2024, 2, 1), days=30)],
            forfeitures=[],
            earning_stops_rule=_PAROLE_CLASS_III_ACCEPTED,
        )

        self.assertEqual(0, ledger.earning_periods[-1].days)
        self.assertEqual(date(2024, 3, 2), ledger.last_earning_start_date)
        self.assertEqual(5, ledger.balance_days.value)

    def test_stop_on_the_last_synced_date_is_applied(self) -> None:
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 2, 1),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[_stop("DSC-1", date(2024, 2, 1), days=30)],
            forfeitures=[],
            earning_stops_rule=_PAROLE_CLASS_III_ACCEPTED,
        )

        self.assertEqual(31, ledger.earning_periods[0].days)
        self.assertEqual(0, ledger.earning_periods[-1].days)
        self.assertEqual(date(2024, 3, 2), ledger.last_earning_start_date)
        self.assertEqual(5, ledger.balance_days.value)

    def test_forfeiture_on_last_synced_date_takes_from_credits_through_the_day_before(
        self,
    ) -> None:
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 2, 1),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[],
            forfeitures=[_forfeiture("DSC-1", on=date(2024, 2, 1), days=3)],
            earning_stops_rule=None,
        )

        self.assertEqual(5, ledger.forfeitures[0].credits_on_date)
        self.assertEqual(3, ledger.forfeitures[0].days_taken)
        self.assertEqual(2, ledger.balance_days.value)

    def test_forfeiture_is_capped_at_the_credits_held_that_day(self) -> None:
        """A 15-day forfeiture on a day with 10 credits takes 10; the credits
        earned afterwards are untouched, and the balance never goes below zero."""
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 7, 1),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[],
            forfeitures=[_forfeiture("DSC-1", on=date(2024, 3, 1), days=15)],
            earning_stops_rule=None,
        )

        self.assertEqual(
            [
                AppliedForfeiture(
                    forfeiture=_forfeiture("DSC-1", on=date(2024, 3, 1), days=15),
                    credits_on_date=10,
                    days_taken=10,
                )
            ],
            ledger.forfeitures,
        )
        # 182 days served earn 30 credits.
        self.assertEqual(20, ledger.balance_days.value)

    def test_second_forfeiture_sees_the_balance_after_the_first(self) -> None:
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 7, 1),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[],
            forfeitures=[
                _forfeiture("DSC-2", on=date(2024, 3, 11), days=20),
                _forfeiture("DSC-1", on=date(2024, 3, 1), days=8),
            ],
            earning_stops_rule=None,
        )

        # 61 days through the first violation earn 10 credits; 71 days through
        # the second earn 11, less the 8 already taken.
        self.assertEqual(
            [(10, 8), (3, 3)],
            [(f.credits_on_date, f.days_taken) for f in ledger.forfeitures],
        )
        self.assertEqual(19, ledger.balance_days.value)

        # The second forfeiture's trace shows the first one capping it.
        forfeited = ledger.balance_days.to_derivation_tree()["derived_from"][1]
        second = forfeited["derived_from"][1]
        self.assertEqual("S1.forfeiture.DSC-2", second["label"])
        self.assertEqual(
            "min(20 forfeited on 2024-03-11, 11 credits earned by then - 8 already "
            "forfeited = 3 held that day) = 3",
            second["formula"],
        )
        self.assertEqual(
            ["S1.credits_earned", "S1.forfeiture.DSC-1"],
            [source["label"] for source in second["derived_from"]],
        )

    def test_forfeiture_before_any_credits_takes_nothing(self) -> None:
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 2, 1),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=None,
            earning_stops=[],
            forfeitures=[_forfeiture("DSC-1", on=date(2024, 1, 3), days=5)],
            earning_stops_rule=None,
        )

        self.assertEqual(0, ledger.forfeitures[0].days_taken)
        self.assertEqual(5, ledger.balance_days.value)

    def test_delay_holds_credits_until_its_date(self) -> None:
        """A 12-year term at half starting 2017-04-01 waits a quarter of the six
        years to parole, 547 days, so it earns from 2018-09-30."""
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2017, 4, 1),
            last_synced_date=date(2019, 4, 1),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=_delay("quarter_minimum", date(2018, 9, 30)),
            earning_stops=[],
            forfeitures=[],
            earning_stops_rule=None,
        )

        self.assertEqual(
            [
                EarningPeriod(
                    start_date=date(2017, 4, 1), end_date_exclusive=date(2017, 4, 1)
                ),
                EarningPeriod(
                    start_date=date(2018, 9, 30), end_date_exclusive=date(2019, 4, 1)
                ),
            ],
            ledger.earning_periods,
        )
        self.assertEqual(date(2018, 9, 30), ledger.last_earning_start_date)
        # 183 days earn 30 credits.
        self.assertEqual(30, ledger.balance_days.value)
        earned = ledger.balance_days.to_derivation_tree()["derived_from"][0]
        self.assertEqual(
            "2017-04-01 to 2017-04-01 = 0 days, ended by earning delay "
            "[quarter_minimum] until 2018-09-30",
            earned["derived_from"][0]["derived_from"][0]["formula"],
        )

    def test_stop_during_a_delay_serves_its_days_after_it(self) -> None:
        ledger = credit_ledger(
            sentence_id="S1",
            start_date=date(2024, 1, 1),
            last_synced_date=date(2024, 6, 1),
            term_days=_TERM_DAYS,
            credit_rate=_ONE_FOR_SIX,
            earning_delay=_delay("quarter_minimum", date(2024, 3, 1)),
            earning_stops=[_stop("DSC-1", date(2024, 2, 1), days=10)],
            forfeitures=[],
            earning_stops_rule=_PAROLE_CLASS_III_ACCEPTED,
        )

        self.assertEqual(
            [
                EarningPeriod(
                    start_date=date(2024, 1, 1), end_date_exclusive=date(2024, 1, 1)
                ),
                EarningPeriod(
                    start_date=date(2024, 3, 1), end_date_exclusive=date(2024, 3, 1)
                ),
                EarningPeriod(
                    start_date=date(2024, 3, 11), end_date_exclusive=date(2024, 6, 1)
                ),
            ],
            ledger.earning_periods,
        )
        self.assertEqual(date(2024, 3, 11), ledger.last_earning_start_date)

    def test_delay_before_the_start_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Earning delay \[quarter_minimum\] starts sentence \[S1\] earning on "
            r"\[2023-12-31\], before the sentence starts on \[2024-01-01\]\.$",
        ):
            credit_ledger(
                sentence_id="S1",
                start_date=date(2024, 1, 1),
                last_synced_date=date(2024, 6, 1),
                term_days=_TERM_DAYS,
                credit_rate=_ONE_FOR_SIX,
                earning_delay=_delay("quarter_minimum", date(2023, 12, 31)),
                earning_stops=[],
                forfeitures=[],
                earning_stops_rule=None,
            )

    def test_stop_without_a_regime_block_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Sentence \[S1\] has earning stop \[DSC-1\], but its regime declares "
            r"no earning_stops, so it accepts none\. Add an earning_stops block to "
            r"the regime's YAML file\.$",
        ):
            credit_ledger(
                sentence_id="S1",
                start_date=date(2024, 1, 1),
                last_synced_date=date(2024, 6, 1),
                term_days=_TERM_DAYS,
                credit_rate=_ONE_FOR_SIX,
                earning_delay=None,
                earning_stops=[_stop("DSC-1", date(2024, 2, 1))],
                forfeitures=[],
                earning_stops_rule=None,
            )

    def test_stop_of_another_sentence_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Earning stop \[DSC-1\] belongs to sentence \[S1\], not \[S2\]\.$",
        ):
            credit_ledger(
                sentence_id="S2",
                start_date=date(2024, 1, 1),
                last_synced_date=date(2024, 6, 1),
                term_days=_TERM_DAYS,
                credit_rate=_ONE_FOR_SIX,
                earning_delay=None,
                earning_stops=[_stop("DSC-1", date(2024, 2, 1))],
                forfeitures=[],
                earning_stops_rule=_PAROLE_CLASS_III_ACCEPTED,
            )

    def test_stop_after_the_last_synced_date_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Earning stop \[DSC-1\] on sentence \[S1\] starts \[2024-07-01\], "
            r"after the date credits are counted through \[2024-06-01\]\.$",
        ):
            credit_ledger(
                sentence_id="S1",
                start_date=date(2024, 1, 1),
                last_synced_date=date(2024, 6, 1),
                term_days=_TERM_DAYS,
                credit_rate=_ONE_FOR_SIX,
                earning_delay=None,
                earning_stops=[_stop("DSC-1", date(2024, 7, 1))],
                forfeitures=[],
                earning_stops_rule=_PAROLE_CLASS_III_ACCEPTED,
            )

    def test_stop_before_the_start_date_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Earning stop \[DSC-1\] on sentence \[S1\] starts \[2023-12-31\], "
            r"before the sentence's start date \[2024-01-01\]\.",
        ):
            credit_ledger(
                sentence_id="S1",
                start_date=date(2024, 1, 1),
                last_synced_date=date(2024, 6, 1),
                term_days=_TERM_DAYS,
                credit_rate=_ONE_FOR_SIX,
                earning_delay=None,
                earning_stops=[_stop("DSC-1", date(2023, 12, 31))],
                forfeitures=[],
                earning_stops_rule=_PAROLE_CLASS_III_ACCEPTED,
            )

    def test_forfeiture_outside_the_sentence_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Forfeiture \[DSC-1\] on sentence \[S1\] is dated \[2023-12-31\], "
            r"outside the sentence's earning from \[2024-01-01\] through "
            r"\[2024-06-01\]\.$",
        ):
            credit_ledger(
                sentence_id="S1",
                start_date=date(2024, 1, 1),
                last_synced_date=date(2024, 6, 1),
                term_days=_TERM_DAYS,
                credit_rate=_ONE_FOR_SIX,
                earning_delay=None,
                earning_stops=[],
                forfeitures=[_forfeiture("DSC-1", on=date(2023, 12, 31), days=5)],
                earning_stops_rule=None,
            )

    def test_monthly_rate_is_rejected(self) -> None:
        monthly = CreditRateRule(
            name="twenty_per_month",
            description="20 days of credit per month served",
            when=None,
            rate=20,
            per_unit=1,
            unit=CreditRateUnit.MONTH,
            rounding=CreditRounding.DOWN,
            applies_to=[ReductionTarget(term=TermType.MAX_TERM, when=None)],
            statute=None,
        )
        with self.assertRaisesRegex(
            ValueError,
            r"^Sentence \[S1\] earns credits per MONTH, but a credit ledger is only "
            r"counted for a rate per DAY\.$",
        ):
            credit_ledger(
                sentence_id="S1",
                start_date=date(2024, 1, 1),
                last_synced_date=date(2024, 6, 1),
                term_days=_TERM_DAYS,
                credit_rate=monthly,
                earning_delay=None,
                earning_stops=[],
                forfeitures=[],
                earning_stops_rule=None,
            )

    def test_last_synced_date_before_start_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Sentence \[S1\] cannot count credits through \[2023-12-01\], which is "
            r"before its start date \[2024-01-01\]\.$",
        ):
            credit_ledger(
                sentence_id="S1",
                start_date=date(2024, 1, 1),
                last_synced_date=date(2023, 12, 1),
                term_days=_TERM_DAYS,
                credit_rate=_ONE_FOR_SIX,
                earning_delay=None,
                earning_stops=[],
                forfeitures=[],
                earning_stops_rule=None,
            )


if __name__ == "__main__":
    unittest.main()
