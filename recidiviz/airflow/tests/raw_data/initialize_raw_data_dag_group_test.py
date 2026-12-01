# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2024 Recidiviz, Inc.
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
"""Tests for initialize_raw_data_dag_group.py"""
import unittest
from datetime import datetime
from unittest.mock import patch

from airflow.models.dag import dag
from airflow.operators.empty import EmptyOperator
from airflow.utils.state import DagRunState
from sqlalchemy.orm import Session

from recidiviz.airflow.dags.monitoring.dag_registry import get_raw_data_import_dag_id
from recidiviz.airflow.dags.raw_data.initialize_raw_data_dag_group import (
    initialize_raw_data_dag_group,
)
from recidiviz.airflow.tests.test_utils import AirflowIntegrationTest

# Need a disable pointless statement because Python views the chaining operator ('>>') as a "pointless" statement
# pylint: disable=W0104 pointless-statement

# Need a disable expression-not-assigned because the chaining ('>>') doesn't need expressions to be assigned
# pylint: disable=W0106 expression-not-assigned


# _DAG_GROUP_PACKAGE = initialize_raw_data_dag_group.__name__
_PROJECT_ID = "recidiviz-testing"
_TEST_DAG_ID = get_raw_data_import_dag_id(_PROJECT_ID)
_VERIFY_PARAMETERS_TASK_ID = "initialize_dag.verify_parameters"
_RECORD_PLATFORM_VERSION_TASK_ID = "initialize_dag.record_dag_run_metadata"
_WAIT_TO_CONTINUE_OR_CANCEL_TASK_ID = "initialize_dag.wait_to_continue_or_cancel"
_HANDLE_QUEUEING_RESULT_TASK_ID = "initialize_dag.handle_queueing_result"
_DOWNSTREAM_TASK_ID = "downstream_task"


@dag(
    dag_id=_TEST_DAG_ID,
    start_date=datetime(2020, 2, 1),
    schedule=None,
    catchup=False,
)
def _create_test_initialize_raw_data_import_dag() -> None:
    initialize_raw_data_dag_group() >> EmptyOperator(task_id=_DOWNSTREAM_TASK_ID)


class TestInitializeCalculationDagGroup(unittest.TestCase):
    """
    Tests for the initialize_calculation_dag_group.py task group.
    """

    def test_verify_parameters_upstream_of_handle_params_check(
        self,
    ) -> None:
        test_dag = _create_test_initialize_raw_data_import_dag()
        verify_parameters_task = test_dag.get_task("initialize_dag.verify_parameters")
        handle_params_check = test_dag.get_task("initialize_dag.handle_params_check")

        self.assertEqual(
            handle_params_check.upstream_task_ids,
            {verify_parameters_task.task_id},
        )

    def test_handle_params_check_upstream_of_record_dag_run_metadata(
        self,
    ) -> None:
        test_dag = _create_test_initialize_raw_data_import_dag()
        handle_params_check = test_dag.get_task("initialize_dag.handle_params_check")
        record_dag_run_metadata = test_dag.get_task(
            "initialize_dag.record_dag_run_metadata"
        )

        self.assertEqual(
            handle_params_check.downstream_task_ids,
            {record_dag_run_metadata.task_id},
        )
        self.assertEqual(
            record_dag_run_metadata.upstream_task_ids,
            {handle_params_check.task_id},
        )

    def test_record_dag_run_metadata_upstream_of_wait_to_continue_or_cancel(
        self,
    ) -> None:
        test_dag = _create_test_initialize_raw_data_import_dag()
        record_dag_run_metadata = test_dag.get_task(
            "initialize_dag.record_dag_run_metadata"
        )
        wait_to_continue_or_cancel = test_dag.get_task(
            "initialize_dag.wait_to_continue_or_cancel"
        )

        self.assertEqual(
            record_dag_run_metadata.downstream_task_ids,
            {wait_to_continue_or_cancel.task_id},
        )
        self.assertEqual(
            wait_to_continue_or_cancel.upstream_task_ids,
            {record_dag_run_metadata.task_id},
        )

    def test_wait_to_continue_or_cancel_upstream_of_handle_queueing_result(
        self,
    ) -> None:
        test_dag = _create_test_initialize_raw_data_import_dag()
        handle_queueing_result = test_dag.get_task(
            "initialize_dag.handle_queueing_result"
        )
        wait_to_continue_or_cancel = test_dag.get_task(
            "initialize_dag.wait_to_continue_or_cancel"
        )

        self.assertEqual(
            wait_to_continue_or_cancel.downstream_task_ids,
            {handle_queueing_result.task_id},
        )
        self.assertEqual(
            handle_queueing_result.upstream_task_ids,
            {wait_to_continue_or_cancel.task_id},
        )


@patch(
    "os.environ",
    {
        "GCP_PROJECT": _PROJECT_ID,
    },
)
class TestInitializeRawDataDagGroupIntegration(AirflowIntegrationTest):
    """Integration tests for the initialize_dag task group in
    initialize_raw_data_dag_group.py
    """

    def test_successfully_initializes_dag(self) -> None:
        test_dag = _create_test_initialize_raw_data_import_dag()
        with Session(bind=self.engine) as session:
            result = self.run_dag_test(
                test_dag,
                session,
                run_conf={
                    "ingest_instance": "PRIMARY",
                },
            )
            self.assertEqual(DagRunState.SUCCESS, result.dag_run_state)

    def test_initializes_dag_secondary_no_state_code(
        self,
    ) -> None:
        test_dag = _create_test_initialize_raw_data_import_dag()
        with Session(bind=self.engine) as session:
            result = self.run_dag_test(
                test_dag,
                session,
                run_conf={
                    "ingest_instance": "SECONDARY",
                },
                expected_failure_task_id_regexes=[_VERIFY_PARAMETERS_TASK_ID],
                expected_skipped_task_id_regexes=[
                    _RECORD_PLATFORM_VERSION_TASK_ID,
                    _WAIT_TO_CONTINUE_OR_CANCEL_TASK_ID,
                    _HANDLE_QUEUEING_RESULT_TASK_ID,
                    _DOWNSTREAM_TASK_ID,
                ],
            )
            self.assertEqual(DagRunState.SUCCESS, result.dag_run_state)
            self.assertEqual(
                result.failure_messages[_VERIFY_PARAMETERS_TASK_ID],
                "Must supply [tenant_filter] with a SECONDARY run",
            )

    def test_successfully_initializes_dag_secondary(self) -> None:
        test_dag = _create_test_initialize_raw_data_import_dag()
        with Session(bind=self.engine) as session:
            result = self.run_dag_test(
                dag=test_dag,
                session=session,
                run_conf={
                    "ingest_instance": "SECONDARY",
                    "tenant_filter": "US_XX",
                },
            )
            self.assertEqual(DagRunState.SUCCESS, result.dag_run_state)

    def test_successfully_initializes_dag_secondary_legacy_state_code_filter(
        self,
    ) -> None:
        # TODO(OBT-57474): Delete this test when the legacy key is removed.
        test_dag = _create_test_initialize_raw_data_import_dag()
        with Session(bind=self.engine) as session:
            result = self.run_dag_test(
                dag=test_dag,
                session=session,
                run_conf={
                    "ingest_instance": "SECONDARY",
                    "state_code_filter": "US_XX",
                },
            )
            self.assertEqual(DagRunState.SUCCESS, result.dag_run_state)

    def test_both_filter_keys_fails(self) -> None:
        test_dag = _create_test_initialize_raw_data_import_dag()
        with Session(bind=self.engine) as session:
            result = self.run_dag_test(
                dag=test_dag,
                session=session,
                run_conf={
                    "ingest_instance": "PRIMARY",
                    "tenant_filter": "US_XX",
                    "state_code_filter": "US_XX",
                },
                expected_failure_task_id_regexes=[_VERIFY_PARAMETERS_TASK_ID],
                expected_skipped_task_id_regexes=[
                    _RECORD_PLATFORM_VERSION_TASK_ID,
                    _WAIT_TO_CONTINUE_OR_CANCEL_TASK_ID,
                    _HANDLE_QUEUEING_RESULT_TASK_ID,
                    _DOWNSTREAM_TASK_ID,
                ],
            )
            self.assertEqual(DagRunState.SUCCESS, result.dag_run_state)
            self.assertEqual(
                result.failure_messages[_VERIFY_PARAMETERS_TASK_ID],
                "Can only supply one of [tenant_filter] and [state_code_filter], "
                "found both [US_XX] and [US_XX]",
            )

    def test_successfully_initializes_dag_primary(self) -> None:
        test_dag = _create_test_initialize_raw_data_import_dag()
        with Session(bind=self.engine) as session:
            result = self.run_dag_test(
                dag=test_dag,
                session=session,
                run_conf={
                    "ingest_instance": "PRIMARY",
                    "tenant_filter": "US_XX",
                },
            )
            self.assertEqual(DagRunState.SUCCESS, result.dag_run_state)

    def test_invalid_ingest_instance_filter(self) -> None:
        test_dag = _create_test_initialize_raw_data_import_dag()
        with Session(bind=self.engine) as session:
            result = self.run_dag_test(
                dag=test_dag,
                session=session,
                run_conf={
                    "tenant_filter": "US_XX",
                    "ingest_instance": "PRIMARY_ASDF",
                },
                expected_failure_task_id_regexes=[_VERIFY_PARAMETERS_TASK_ID],
                expected_skipped_task_id_regexes=[
                    _RECORD_PLATFORM_VERSION_TASK_ID,
                    _WAIT_TO_CONTINUE_OR_CANCEL_TASK_ID,
                    _HANDLE_QUEUEING_RESULT_TASK_ID,
                    _DOWNSTREAM_TASK_ID,
                ],
            )

            self.assertEqual(DagRunState.SUCCESS, result.dag_run_state)
            self.assertIn(
                "'PRIMARY_ASDF' is not a valid",
                result.failure_messages[_VERIFY_PARAMETERS_TASK_ID],
            )

    def test_invalid_tenant_filter(self) -> None:
        test_dag = _create_test_initialize_raw_data_import_dag()
        with Session(bind=self.engine) as session:
            result = self.run_dag_test(
                dag=test_dag,
                session=session,
                run_conf={
                    "tenant_filter": "US_ASDF",
                    "ingest_instance": "PRIMARY",
                },
                expected_failure_task_id_regexes=[_VERIFY_PARAMETERS_TASK_ID],
                expected_skipped_task_id_regexes=[
                    _RECORD_PLATFORM_VERSION_TASK_ID,
                    _WAIT_TO_CONTINUE_OR_CANCEL_TASK_ID,
                    _HANDLE_QUEUEING_RESULT_TASK_ID,
                    _DOWNSTREAM_TASK_ID,
                ],
            )

            self.assertEqual(DagRunState.SUCCESS, result.dag_run_state)
            self.assertIn(
                "'US_ASDF' is not a valid",
                result.failure_messages[_VERIFY_PARAMETERS_TASK_ID],
            )

    def test_unknown_parameters(self) -> None:
        test_dag = _create_test_initialize_raw_data_import_dag()
        with Session(bind=self.engine) as session:
            result = self.run_dag_test(
                dag=test_dag,
                session=session,
                run_conf={"unknown_key": "value"},
                expected_failure_task_id_regexes=[_VERIFY_PARAMETERS_TASK_ID],
                expected_skipped_task_id_regexes=[
                    _RECORD_PLATFORM_VERSION_TASK_ID,
                    _WAIT_TO_CONTINUE_OR_CANCEL_TASK_ID,
                    _HANDLE_QUEUEING_RESULT_TASK_ID,
                    _DOWNSTREAM_TASK_ID,
                ],
            )

            self.assertEqual(DagRunState.SUCCESS, result.dag_run_state)
            self.assertEqual(
                result.failure_messages[_VERIFY_PARAMETERS_TASK_ID],
                "Unknown configuration parameters supplied: {'unknown_key'}",
            )
