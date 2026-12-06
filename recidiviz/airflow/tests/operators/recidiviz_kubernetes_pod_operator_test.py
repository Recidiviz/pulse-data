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
"""Tests for RecidivizKubernetesPodOperator label helpers."""

import datetime
import os
import unittest
from typing import Any
from unittest.mock import MagicMock, patch

from airflow.models.dag import DAG
from airflow.models.mappedoperator import MappedOperator
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.serialization.serialized_objects import SerializedDAG
from kubernetes.client import models as k8s

from recidiviz.airflow.dags.operators import recidiviz_kubernetes_pod_operator
from recidiviz.airflow.dags.operators.recidiviz_kubernetes_pod_operator import (
    RECIDIVIZ_LABEL_PREFIX,
    RecidivizKubernetesPodOperator,
    build_kubernetes_pod_task,
    build_mapped_kubernetes_pod_task,
    get_kubernetes_pod_kwargs,
    labels_from_arguments,
)
from recidiviz.airflow.tests.test_utils import (
    AirflowIntegrationTest,
    load_entrypoint_args_fixture,
)
from recidiviz.utils.environment import GCP_PROJECT
from recidiviz.utils.types import assert_type


class TestLabelsFromArguments(unittest.TestCase):
    """Tests for labels_from_arguments."""

    entrypoint_args_fixture: Any

    @classmethod
    def setUpClass(cls) -> None:
        cls.entrypoint_args_fixture = load_entrypoint_args_fixture()

    def test_allowlisted_args_become_labels(self) -> None:
        self.assertEqual(
            {
                "recidiviz.org/entrypoint": "MetricViewExportEntrypoint",
                "recidiviz.org/export_job_name": "LANTERN",
                "recidiviz.org/state_code": "US_PA",
            },
            labels_from_arguments(
                [
                    "--entrypoint=MetricViewExportEntrypoint",
                    "--export_job_name=LANTERN",
                    "--state_code=US_PA",
                ]
            ),
        )

    def test_serialized_and_unknown_args_excluded(self) -> None:
        # A realistic raw-data normalization argv: the entrypoint and state are
        # allowlisted, but the serialized chunk payload must never become a label.
        self.assertEqual(
            {
                "recidiviz.org/entrypoint": "RawDataChunkNormalizationEntrypoint",
                "recidiviz.org/state_code": "US_MI",
            },
            labels_from_arguments(
                [
                    "run",
                    "--entrypoint=RawDataChunkNormalizationEntrypoint",
                    "--state_code=US_MI",
                    "--file_chunks=path/one.csv###path/two.csv###path/three.csv",
                ]
            ),
        )

    def test_requires_normalization_files_excluded(self) -> None:
        labels = labels_from_arguments(
            [
                "--entrypoint=RawDataFileChunkingEntrypoint",
                "--state_code=US_TN",
                "--requires_normalization_files=a.csv###b.csv",
            ]
        )
        self.assertNotIn("recidiviz.org/requires_normalization_files", labels)
        self.assertNotIn("recidiviz.org/file_chunks", labels)
        self.assertEqual(
            {
                "recidiviz.org/entrypoint": "RawDataFileChunkingEntrypoint",
                "recidiviz.org/state_code": "US_TN",
            },
            labels,
        )

    def test_non_flag_args_ignored(self) -> None:
        self.assertEqual(
            {},
            labels_from_arguments(["run", "--no-sync", "python", "-m", "some.module"]),
        )

    def test_real_values_pass_through_sanitizer_unchanged(self) -> None:
        # Our allowlisted values (entrypoint class names, state codes) are
        # already valid, short label values, so make_safe_label_value is a no-op.
        self.assertEqual(
            {
                "recidiviz.org/entrypoint": "RawDataChunkNormalizationEntrypoint",
                "recidiviz.org/state_code": "US_MI",
            },
            labels_from_arguments(
                [
                    "--entrypoint=RawDataChunkNormalizationEntrypoint",
                    "--state_code=US_MI",
                ]
            ),
        )

    def test_over_long_value_is_truncated_to_valid_label(self) -> None:
        # Defers to Airflow's make_safe_label_value, which keeps values <= 63
        # chars (truncating + hashing past the limit). We don't expect this for
        # real values; just confirm we never emit an invalid label.
        labels = labels_from_arguments(["--entrypoint=" + "A" * 100])
        value = labels["recidiviz.org/entrypoint"]
        self.assertLessEqual(len(value), 63)
        self.assertTrue(value.startswith("A"))

    def test_empty_value_is_dropped(self) -> None:
        self.assertEqual({}, labels_from_arguments(["--state_code="]))

    def test_all_fixture_entrypoints_get_entrypoint_label(self) -> None:
        # Every known entrypoint usage carries an --entrypoint arg, so each must
        # produce the entrypoint label.
        for name, argv in self.entrypoint_args_fixture.items():
            with self.subTest(entrypoint_usage=name):
                labels = labels_from_arguments(argv)
                self.assertIn(f"{RECIDIVIZ_LABEL_PREFIX}entrypoint", labels)


@patch(
    "recidiviz.airflow.dags.operators.recidiviz_kubernetes_pod_operator.get_project_id",
    return_value=None,
)
class TestBuildPodRequestObjLabels(unittest.TestCase):
    """Tests that identity labels are applied to the built pod object.

    These guard the regression where labels assigned to self.labels in execute()
    did not land on dynamically-mapped pods. Applying them in
    build_pod_request_obj (where KubernetesPodOperator applies its own
    dag_id/task_id/map_index labels) fixes that, so we assert against the pod the
    operator actually builds — not just labels_from_arguments in isolation.
    """

    def _build_pod_labels(self, arguments: list[str]) -> dict[str, str]:
        operator = RecidivizKubernetesPodOperator(
            task_id="raw_data_chunk_normalization",
            arguments=arguments,
        )
        # Stand in for the pod KubernetesPodOperator builds, including the
        # task-identifying labels it always stamps on (which we have confirmed do
        # reach mapped pods); our override must merge the entrypoint labels on top.
        base_pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(
                name="recidiviz-kubernetes-pod",
                labels={"dag_id": "raw_data_import_dag", "map_index": "3"},
            ),
            status=k8s.V1PodStatus(
                phase="RUNNING",
                start_time=None,
            ),
        )
        with patch.object(
            RecidivizKubernetesPodOperator.__bases__[0],
            "build_pod_request_obj",
            return_value=base_pod,
        ):
            pod = operator.build_pod_request_obj()
        labels = pod.metadata.labels
        assert labels is not None
        return labels

    def test_entrypoint_and_state_labels_applied_to_pod(self, _: Any) -> None:
        labels = self._build_pod_labels(
            [
                "run",
                "--entrypoint=RawDataChunkNormalizationEntrypoint",
                "--state_code=US_MI",
                "--file_chunks=path/one.csv###path/two.csv",
            ]
        )
        self.assertEqual(
            "RawDataChunkNormalizationEntrypoint",
            labels["recidiviz.org/entrypoint"],
        )
        self.assertEqual("US_MI", labels["recidiviz.org/state_code"])

    def test_pod_identifying_labels_preserved(self, _: Any) -> None:
        # Merging the entrypoint labels must not clobber the labels
        # KubernetesPodOperator already applied to the pod.
        labels = self._build_pod_labels(
            ["--entrypoint=RawDataChunkNormalizationEntrypoint"]
        )
        self.assertEqual("raw_data_import_dag", labels["dag_id"])
        self.assertEqual("3", labels["map_index"])
        self.assertIn("recidiviz.org/entrypoint", labels)

    def test_dry_run_forwarded_to_kubernetes_pod_operator(self, _: Any) -> None:
        """KubernetesPodOperator.dry_run() calls build_pod_request_obj(dry_run=True),
        so our override must accept the keyword and pass it through."""
        operator = RecidivizKubernetesPodOperator(
            task_id="raw_data_chunk_normalization",
            arguments=["--entrypoint=RawDataChunkNormalizationEntrypoint"],
        )
        base_pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name="recidiviz-kubernetes-pod", labels={})
        )
        with patch.object(
            RecidivizKubernetesPodOperator.__bases__[0],
            "build_pod_request_obj",
            return_value=base_pod,
        ) as mock_build_pod_request_obj:
            operator.build_pod_request_obj(dry_run=True)
        mock_build_pod_request_obj.assert_called_once_with(None, dry_run=True)


class TestPodTaskExecutionTimeoutSerialization(AirflowIntegrationTest):
    """Regression tests: get_kubernetes_pod_kwargs must OMIT execution_timeout
    when unset, never pass an explicit None.

    An explicit None is serialized as null whenever the environment sets
    core.default_task_execution_timeout (Composer sets 86400), because None then
    differs from the operator's import-time default. Airflow's
    _deserialize_timedelta(None) raises TypeError on that null, which makes
    every DAG containing a pod task fail to load from its serialized form and
    breaks `airflow dags trigger` (staging outage of 2026-07-22).

    That crash can't be simulated in-process (the config default binds at
    airflow import time, and unit-test config leaves it unset, so None equals
    the default and is dropped) — the deterministic guard is asserting the
    kwarg is omitted at the source.
    """

    def test_execution_timeout_omitted_from_kwargs_when_unset(self) -> None:
        self.assertNotIn("execution_timeout", get_kubernetes_pod_kwargs(task_id="t"))

    def test_execution_timeout_present_in_kwargs_when_set(self) -> None:
        kwargs = get_kubernetes_pod_kwargs(
            task_id="t", execution_timeout=datetime.timedelta(minutes=30)
        )
        self.assertEqual(datetime.timedelta(minutes=30), kwargs["execution_timeout"])

    def _round_trip_dag(self, **task_kwargs: Any) -> DAG:
        with DAG(
            dag_id="serialization_test_dag",
            start_date=datetime.datetime(2026, 1, 1),
            schedule=None,
        ) as dag:
            build_mapped_kubernetes_pod_task(
                task_id="mapped_task",
                expand_arguments=[["run", "--entrypoint=Foo"]],
                **task_kwargs,
            )
            build_kubernetes_pod_task(
                task_id="plain_task",
                arguments=["run", "--entrypoint=Foo"],
            )
        return SerializedDAG.from_dict(SerializedDAG.to_dict(dag))

    def test_round_trip_without_execution_timeout(self) -> None:
        dag = self._round_trip_dag()
        mapped_task = assert_type(dag.get_task("mapped_task"), MappedOperator)
        self.assertNotIn("execution_timeout", mapped_task.partial_kwargs)

    def test_round_trip_with_execution_timeout(self) -> None:
        dag = self._round_trip_dag(execution_timeout=datetime.timedelta(minutes=30))
        task = assert_type(dag.get_task("mapped_task"), MappedOperator)
        self.assertEqual(
            datetime.timedelta(minutes=30), task.partial_kwargs["execution_timeout"]
        )


class TestPodProjectIdVariable(unittest.TestCase):
    """Every pod gets GCP_PROJECT so the entrypoint can pin its project id."""

    def test_pod_env_carries_the_project(self) -> None:
        with patch.dict(os.environ, {"GCP_PROJECT": "recidiviz-testing"}):
            operator = RecidivizKubernetesPodOperator(
                task_id="raw_data_chunk_normalization", arguments=["run"]
            )
        env = {
            var.name: var.value
            for var in operator.env_vars
            if isinstance(var, k8s.V1EnvVar)
        }
        self.assertEqual("recidiviz-testing", env[GCP_PROJECT])


@patch.object(recidiviz_kubernetes_pod_operator, "resolve_metadata_task_id")
@patch.object(KubernetesPodOperator, "execute")
@patch.dict(os.environ, {"GCP_PROJECT": "recidiviz-testing"})
class TestPodCluster(unittest.TestCase):
    """Tests which cluster, namespace, and identity a pod is launched with."""

    def _execute(self) -> RecidivizKubernetesPodOperator:
        operator = RecidivizKubernetesPodOperator(
            task_id="raw_data_chunk_normalization",
            arguments=["run", "--entrypoint=RawDataChunkNormalizationEntrypoint"],
        )
        task_instance = MagicMock()
        task_instance.xcom_pull.return_value = "v1.2.3"
        task_instance.map_index = -1
        operator.execute(
            {  # type: ignore[arg-type]
                "ti": task_instance,
                "dag": MagicMock(),
                "run_id": "manual__2026-01-01",
            }
        )
        return operator

    def test_entrypoint_on_composer_cluster(self, _: Any, __: Any) -> None:
        with patch.object(
            recidiviz_kubernetes_pod_operator,
            "runs_on_airflow_workloads_cluster",
            return_value=False,
        ), patch.object(
            KubernetesPodOperator, "hook", new="composer-hook"
        ), patch.object(
            recidiviz_kubernetes_pod_operator,
            "get_airflow_workloads_kubernetes_hook",
        ) as mock_get_airflow_workloads_hook:
            operator = self._execute()
            hook = operator.hook

        self.assertEqual("composer-hook", hook)
        mock_get_airflow_workloads_hook.assert_not_called()
        self.assertEqual("composer-user-workloads", operator.namespace)
        self.assertIsNone(operator.service_account_name)
        self.assertEqual({"recidiviz-pod-node": "true"}, operator.node_selector)
        self.assertEqual(
            [
                k8s.V1Toleration(
                    key="recidiviz-pod-node",
                    operator="Equal",
                    value="true",
                    effect="NoSchedule",
                )
            ],
            operator.tolerations,
        )
        self.assertIn(
            k8s.V1EnvVar(name="NAMESPACE", value="composer-user-workloads"),
            operator.env_vars,
        )

    def test_entrypoint_on_airflow_workloads_cluster(self, _: Any, __: Any) -> None:
        with patch.object(
            recidiviz_kubernetes_pod_operator,
            "runs_on_airflow_workloads_cluster",
            return_value=True,
        ) as mock_runs_on_airflow_workloads_cluster, patch.object(
            recidiviz_kubernetes_pod_operator,
            "get_airflow_workloads_kubernetes_hook",
            return_value="airflow-workloads-hook",
        ):
            operator = self._execute()
            hook = operator.hook

        mock_runs_on_airflow_workloads_cluster.assert_called_with(
            "RawDataChunkNormalizationEntrypoint"
        )
        self.assertEqual("airflow-workloads-hook", hook)
        self.assertEqual("airflow-workloads", operator.namespace)
        self.assertEqual("airflow-workloads", operator.service_account_name)
        self.assertEqual(
            {"recidiviz.org/airflow-workloads": "true"}, operator.node_selector
        )
        self.assertEqual(
            [
                k8s.V1Toleration(
                    key="recidiviz.org/airflow-workloads",
                    operator="Equal",
                    value="true",
                    effect="NoSchedule",
                )
            ],
            operator.tolerations,
        )
        self.assertIn(
            k8s.V1EnvVar(name="NAMESPACE", value="airflow-workloads"),
            operator.env_vars,
        )
