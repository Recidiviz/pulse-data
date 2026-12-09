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
"""Tests for the US_IX_COMPLETED_TFAC_AND_CBISUA_BEFORE_INCARCERATION criterion view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.calculator.query.state.views.reference.us_ix_core_program import (
    UsIxCoreProgram,
)
from recidiviz.calculator.query.state.views.sessions.compartment_level_1_super_sessions import (
    COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER,
)
from recidiviz.task_eligibility.criteria.state_specific.us_ix.completed_tfac_and_cbisua_before_incarceration import (
    VIEW_BUILDER,
)
from recidiviz.task_eligibility.utils.us_ix_program_query_fragments import (
    us_ix_completed_program_completion_event_view_builder,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)
from recidiviz.tests.task_eligibility.task_eligibility_big_query_emulator_utils import (
    load_data_for_task_completion_event_view,
)


class CompletedTfacAndCbisuaBeforeIncarcerationTest(BigQueryEmulatorTestCase):
    """Tests for the US_IX_COMPLETED_TFAC_AND_CBISUA_BEFORE_INCARCERATION criterion
    view"""

    def setUp(self) -> None:
        super().setUp()
        self.create_mock_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("start_date", "DATE"),
                bigquery.SchemaField("end_date_exclusive", "DATE"),
                bigquery.SchemaField("compartment_level_1", "STRING"),
            ],
        )

    def _load_incarcerations(
        self, incarcerations: list[tuple[date, date | None]]
    ) -> None:
        """Loads person 1's incarcerations, each given as (start_date,
        end_date_exclusive)."""
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": start_date,
                    "end_date_exclusive": end_date_exclusive,
                    "compartment_level_1": "INCARCERATION",
                }
                for start_date, end_date_exclusive in incarcerations
            ],
        )

    def _load_completions(
        self, *, tfac_dates: list[date], cbisua_dates: list[date]
    ) -> None:
        for program, completion_dates in [
            (UsIxCoreProgram.TFAC, tfac_dates),
            (UsIxCoreProgram.CBISUA, cbisua_dates),
        ]:
            load_data_for_task_completion_event_view(
                emulator=self,
                completion_event_view_builder=(
                    us_ix_completed_program_completion_event_view_builder(program)
                ),
                task_completion_data=[
                    {
                        "state_code": "US_IX",
                        "person_id": 1,
                        "completion_event_date": completion_date,
                    }
                    for completion_date in completion_dates
                ],
            )

    def _run_criterion_query_test(self, expected_result: list[dict]) -> None:
        self.run_query_test(
            f"""
            SELECT * EXCEPT (reason), TO_JSON_STRING(reason) AS reason
            FROM ({VIEW_BUILDER.build().view_query})
            ORDER BY start_date
            """,
            expected_result=expected_result,
        )

    @staticmethod
    def _expected_row(
        *,
        start_date: date,
        end_date: date | None,
        meets_criteria: bool,
        tfac_completion_date: str | None,
        cbisua_completion_date: str | None,
    ) -> dict:
        tfac_json = (
            "null" if tfac_completion_date is None else f'"{tfac_completion_date}"'
        )
        cbisua_json = (
            "null" if cbisua_completion_date is None else f'"{cbisua_completion_date}"'
        )
        return {
            "state_code": "US_IX",
            "person_id": 1,
            "start_date": start_date,
            "end_date": end_date,
            "meets_criteria": meets_criteria,
            "reason": (
                f'{{"tfac_completion_date":{tfac_json},'
                f'"cbisua_completion_date":{cbisua_json}}}'
            ),
            "reason_v2": {
                "tfac_completion_date": tfac_completion_date,
                "cbisua_completion_date": cbisua_completion_date,
            },
        }

    def test_both_completed_before_incarceration_meets_criterion(self) -> None:
        """The reasons show the latest completion of each before the incarceration."""
        self._load_incarcerations([(date(2025, 1, 10), None)])
        self._load_completions(
            tfac_dates=[date(2016, 4, 2), date(2019, 3, 8)],
            cbisua_dates=[date(2020, 1, 22)],
        )
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    start_date=date(2025, 1, 10),
                    end_date=None,
                    meets_criteria=True,
                    tfac_completion_date="2019-03-08",
                    cbisua_completion_date="2020-01-22",
                ),
            ]
        )

    def test_only_tfac_completed_before_does_not_meet_criterion(self) -> None:
        self._load_incarcerations([(date(2025, 1, 10), None)])
        self._load_completions(tfac_dates=[date(2019, 3, 8)], cbisua_dates=[])
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    start_date=date(2025, 1, 10),
                    end_date=None,
                    meets_criteria=False,
                    tfac_completion_date="2019-03-08",
                    cbisua_completion_date=None,
                ),
            ]
        )

    def test_completion_on_or_after_admission_does_not_count(self) -> None:
        """CBISUA completed on the admission day is part of this incarceration, not
        an earlier one."""
        self._load_incarcerations([(date(2025, 1, 10), None)])
        self._load_completions(
            tfac_dates=[date(2019, 3, 8)],
            cbisua_dates=[date(2025, 1, 10), date(2025, 6, 2)],
        )
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    start_date=date(2025, 1, 10),
                    end_date=None,
                    meets_criteria=False,
                    tfac_completion_date="2019-03-08",
                    cbisua_completion_date=None,
                ),
            ]
        )

    def test_each_incarceration_is_judged_separately(self) -> None:
        """Both programs were completed during the first incarceration, so only the
        second one meets the criterion."""
        self._load_incarcerations(
            [(date(2018, 1, 5), date(2020, 2, 1)), (date(2025, 1, 10), None)]
        )
        self._load_completions(
            tfac_dates=[date(2019, 3, 8)], cbisua_dates=[date(2019, 11, 20)]
        )
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    start_date=date(2018, 1, 5),
                    end_date=date(2020, 2, 1),
                    meets_criteria=False,
                    tfac_completion_date=None,
                    cbisua_completion_date=None,
                ),
                self._expected_row(
                    start_date=date(2025, 1, 10),
                    end_date=None,
                    meets_criteria=True,
                    tfac_completion_date="2019-03-08",
                    cbisua_completion_date="2019-11-20",
                ),
            ]
        )
