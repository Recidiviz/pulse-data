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
"""Unit tests for the identity ingest DAG."""
from unittest.mock import MagicMock, patch

from airflow import DAG

from recidiviz.airflow.dags.identity_ingest.call_identity_service_trigger_import import (
    CALL_IDENTITY_SERVICE_TRIGGER_IMPORT_TASK_ID,
)
from recidiviz.airflow.dags.utils.branch_utils import BRANCH_START_TASK_NAME
from recidiviz.airflow.dags.utils.branching_by_key import select_tenant_parameter_branch
from recidiviz.airflow.dags.utils.config_utils import TENANT_FILTER
from recidiviz.airflow.dags.utils.constants import (
    DATAFLOW_OPERATOR_TASK_ID,
    UPDATE_BIG_QUERY_TABLE_SCHEMATA_TASK_ID,
    VALIDATE_SOURCE_TABLE_DATASETS_TASK_ID,
)
from recidiviz.airflow.tests.test_utils import AirflowIntegrationTest
from recidiviz.airflow.tests.utils.dag_helper_functions import (
    fake_operator_constructor,
    fake_operator_with_return_value,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.common.constants.tenants import Tenant
from recidiviz.pipelines.ingest.activity.pipeline_utils import (
    DEFAULT_PIPELINE_REGIONS_BY_STATE_CODE,
)

_PROJECT_ID = "recidiviz-testing"
_DAG_ID = f"{_PROJECT_ID}_identity_ingest_dag"
_TENANTS = [StateCode.US_XX.value, StateCode.US_YY.value]


@patch(
    "os.environ",
    {
        "GCP_PROJECT": _PROJECT_ID,
    },
)
class TestIdentityIngestDag(AirflowIntegrationTest):
    """Tests the identity ingest DAG structure and per-tenant branching.

    The DAG reuses `create_single_ingest_pipeline_group` (the same task group the
    activity DAG uses), passing `IdentityIngestDataflowPipelineTaskGroupDelegate`
    as the delegate. So each per-tenant branch should have the same task shape as
    a per-state branch of the activity DAG: launchable-views short-circuit, raw
    data freshness watermark check, raw data flashing check, the Dataflow
    pipeline itself, and the writes back to `direct_ingest_dataflow_*` tagged as
    IDENTITY.
    """

    def setUp(self) -> None:
        super().setUp()
        self.launched_tenants_patcher = patch(
            "recidiviz.airflow.dags.identity_ingest_dag."
            "get_direct_ingest_tenants_launched_in_env",
            MagicMock(return_value=[Tenant.US_XX, Tenant.US_YY]),
        )
        self.launched_tenants_patcher.start()

        self.ingest_regions_patcher = patch.dict(
            DEFAULT_PIPELINE_REGIONS_BY_STATE_CODE,
            values={StateCode.US_XX: "us-east1", StateCode.US_YY: "us-east4"},
        )
        self.ingest_regions_patcher.start()

        self.cloud_sql_operator_patcher = patch(
            "recidiviz.airflow.dags.calculation.dataflow."
            "single_ingest_pipeline_group.CloudSqlQueryOperator",
            side_effect=fake_operator_with_return_value({}),
        )
        self.cloud_sql_operator_patcher.start()

        self.kubernetes_pod_operator_patcher = patch(
            "recidiviz.airflow.dags.calculation.dataflow."
            "single_ingest_pipeline_group.build_kubernetes_pod_task",
            side_effect=fake_operator_constructor,
        )
        self.kubernetes_pod_operator_patcher.start()

        self.source_table_tasks_operator_patcher = patch(
            "recidiviz.airflow.dags.utils.source_table_tasks.build_kubernetes_pod_task",
            side_effect=fake_operator_constructor,
        )
        self.source_table_tasks_operator_patcher.start()

        self.dataflow_operator_patcher = patch(
            "recidiviz.airflow.dags.utils.dataflow_pipeline_group."
            "RecidivizDataflowFlexTemplateOperator",
            side_effect=fake_operator_constructor,
        )
        self.dataflow_operator_patcher.start()

    def tearDown(self) -> None:
        self.launched_tenants_patcher.stop()
        self.ingest_regions_patcher.stop()
        self.cloud_sql_operator_patcher.stop()
        self.kubernetes_pod_operator_patcher.stop()
        self.source_table_tasks_operator_patcher.stop()
        self.dataflow_operator_patcher.stop()
        super().tearDown()

    def _build_dag(self) -> DAG:
        # Import inside the test so module-level execution happens after setUp
        # patches are active.
        # pylint: disable=import-outside-toplevel
        from recidiviz.airflow.dags.identity_ingest_dag import (
            create_identity_ingest_dag,
        )

        return create_identity_ingest_dag()

    def test_dag_id(self) -> None:
        self.assertEqual(_DAG_ID, self._build_dag().dag_id)

    def test_initialize_dag_gates_schema_update(self) -> None:
        """The initialize group (parameter check, run-metadata snapshot, run
        queueing) runs before the schema update task: the schema update uses
        RecidivizKubernetesPodOperator, which fails unless the version and image
        that record_dag_run_metadata snapshots to XCom are already present."""
        dag = self._build_dag()
        self.assertIn("initialize_dag.verify_parameters", dag.task_ids)
        self.assertIn("initialize_dag.record_dag_run_metadata", dag.task_ids)
        self.assertIn("initialize_dag.wait_to_continue_or_cancel", dag.task_ids)
        initialize_group = dag.task_group_dict["initialize_dag"]
        self.assertIn(
            UPDATE_BIG_QUERY_TABLE_SCHEMATA_TASK_ID,
            initialize_group.downstream_task_ids,
        )

    def test_per_tenant_branches_created(self) -> None:
        """Each launched tenant gets a branch under the top-level
        identity_ingest_pipelines group."""
        task_groups = self._build_dag().task_group.get_task_group_dict()
        for tenant in _TENANTS:
            self.assertIn(
                f"identity_ingest_pipelines.{tenant}",
                task_groups,
                f"No branch found for [{tenant}].",
            )

    def test_schema_update_gates_tenant_branches(self) -> None:
        """The DAG updates its source table schemas before any tenant branch runs,
        so the pipelines never read raw data or write pipeline output against a
        stale schema. The task derives its own update group from the DAG id, so no
        arguments are passed."""
        dag = self._build_dag()
        self.assertIn(UPDATE_BIG_QUERY_TABLE_SCHEMATA_TASK_ID, dag.task_ids)
        schema_update_task = dag.get_task(UPDATE_BIG_QUERY_TABLE_SCHEMATA_TASK_ID)
        self.assertIn(
            f"identity_ingest_pipelines.{BRANCH_START_TASK_NAME}",
            schema_update_task.downstream_task_ids,
        )

    def test_source_table_validation_is_non_blocking_side_branch(self) -> None:
        """Validation runs after the schema update (so the group's tables exist) but is
        a leaf: nothing downstream depends on it, so a validation failure surfaces the
        run as failed without blocking the tenant pipelines."""
        dag = self._build_dag()
        self.assertIn(VALIDATE_SOURCE_TABLE_DATASETS_TASK_ID, dag.task_ids)
        validate_task = dag.get_task(VALIDATE_SOURCE_TABLE_DATASETS_TASK_ID)
        self.assertEqual(
            {UPDATE_BIG_QUERY_TABLE_SCHEMATA_TASK_ID},
            validate_task.upstream_task_ids,
        )
        self.assertEqual(set(), validate_task.downstream_task_ids)

    def test_each_branch_has_max_update_datetimes_task(self) -> None:
        """Each per-tenant branch reads raw data upper bound dates from operations
        DB before launching the Dataflow pipeline."""
        dag = self._build_dag()
        for tenant in _TENANTS:
            task_id = (
                f"identity_ingest_pipelines.{tenant}.ingest."
                f"initialize_ingest_pipeline.get_max_update_datetimes"
            )
            self.assertIn(task_id, dag.task_ids)

    def test_each_branch_has_watermark_freshness_check(self) -> None:
        """Each per-tenant branch reads the previous run's watermarks and verifies
        current raw data is at least as new — guarding against data freshness
        regressions across runs."""
        dag = self._build_dag()
        for tenant in _TENANTS:
            branch_prefix = (
                f"identity_ingest_pipelines.{tenant}.ingest.initialize_ingest_pipeline"
            )
            self.assertIn(f"{branch_prefix}.get_watermarks", dag.task_ids)
            self.assertIn(f"{branch_prefix}.check_for_valid_watermarks", dag.task_ids)

    def test_each_branch_gates_pipeline_on_flashing_check(self) -> None:
        """Each per-tenant branch verifies raw data flashing is not in progress
        before launching the Dataflow pipeline, since identity ingest reads the
        same raw data tables and would produce wrong output mid-flash."""
        dag = self._build_dag()
        for tenant in _TENANTS:
            flashing_task_id = (
                f"identity_ingest_pipelines.{tenant}.ingest."
                f"initialize_ingest_pipeline.verify_raw_data_flashing_not_in_progress"
            )
            self.assertIn(flashing_task_id, dag.task_ids)

    def test_each_branch_writes_back_job_and_watermarks(self) -> None:
        """Each per-tenant branch writes back to direct_ingest_dataflow_job and
        direct_ingest_dataflow_raw_table_upper_bounds after the pipeline runs,
        so the next run's freshness check has a baseline to compare against."""
        dag = self._build_dag()
        for tenant in _TENANTS:
            branch_prefix = f"identity_ingest_pipelines.{tenant}.ingest"
            self.assertIn(f"{branch_prefix}.write_ingest_job_completion", dag.task_ids)
            self.assertIn(f"{branch_prefix}.write_upper_bounds", dag.task_ids)

    def test_tenant_filter_selects_only_that_tenant(self) -> None:
        """Passing tenant_filter in the DAG run conf restricts execution to that
        tenant's branch; absent the filter, all branches run."""
        filtered_dag_run = MagicMock()
        filtered_dag_run.conf = {TENANT_FILTER: StateCode.US_XX.value}
        self.assertEqual(
            [StateCode.US_XX.value],
            select_tenant_parameter_branch(filtered_dag_run),
        )

        unfiltered_dag_run = MagicMock()
        unfiltered_dag_run.conf = {}
        self.assertIsNone(select_tenant_parameter_branch(unfiltered_dag_run))

    def test_each_branch_triggers_identity_service_import_after_bq_write(self) -> None:
        """Each per-tenant branch ends by notifying the Identity Service via
        POST /trigger_import, and that notification only runs after every task in the
        ingest group has completed, including the Dataflow pipeline that writes the
        clustering results to BigQuery."""
        dag = self._build_dag()
        for tenant in _TENANTS:
            task_id = (
                f"identity_ingest_pipelines.{tenant}."
                f"{CALL_IDENTITY_SERVICE_TRIGGER_IMPORT_TASK_ID}"
            )
            self.assertIn(task_id, dag.task_ids)
            trigger_task = dag.get_task(task_id)
            self.assertIn(
                f"identity_ingest_pipelines.{tenant}.ingest.write_upper_bounds",
                trigger_task.upstream_task_ids,
            )
            flat_upstream_ids = trigger_task.get_flat_relative_ids(upstream=True)
            dataflow_upstream_ids = [
                upstream_id
                for upstream_id in flat_upstream_ids
                if upstream_id.endswith(f".{DATAFLOW_OPERATOR_TASK_ID}")
            ]
            self.assertTrue(
                dataflow_upstream_ids,
                f"Expected the Dataflow run_pipeline task to be upstream of "
                f"[{task_id}].",
            )

    def test_each_branch_launches_dataflow_pipeline(self) -> None:
        """Each per-tenant branch contains the Dataflow operator that runs the
        identity ingest pipeline."""
        dag = self._build_dag()
        for tenant in _TENANTS:
            branch_prefix = f"identity_ingest_pipelines.{tenant}.ingest"
            run_pipeline_task_ids = [
                task_id
                for task_id in dag.task_ids
                if task_id.startswith(branch_prefix)
                and task_id.endswith(f".{DATAFLOW_OPERATOR_TASK_ID}")
            ]
            self.assertEqual(
                len(run_pipeline_task_ids),
                1,
                f"Expected exactly one Dataflow run_pipeline task under "
                f"[{branch_prefix}], found {run_pipeline_task_ids}.",
            )
