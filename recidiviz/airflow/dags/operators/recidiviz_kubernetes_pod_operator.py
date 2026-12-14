# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2020 Recidiviz, Inc.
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
"""
A factory function for building KubernetesPodOperators that run our appengine image
"""
# Need a disable pointless statement because Python views the chaining operator ('>>') as a "pointless" statement
# pylint: disable=W0104 pointless-statement
import datetime
import os
from functools import cached_property
from typing import Any, Dict, List, Optional, TypedDict

import jinja2
import yaml
from airflow.models import Connection, MappedOperator
from airflow.providers.cncf.kubernetes.hooks.kubernetes import PodOperatorHookProtocol
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.cncf.kubernetes.pod_generator import make_safe_label_value
from airflow.utils.context import Context
from airflow.utils.trigger_rule import TriggerRule
from kubernetes.client import models as k8s
from more_itertools import one

from recidiviz.airflow.dags.operators.cloud_sql_proxy_sidecar import (
    configure_cloud_sql_proxy_for_pod,
)
from recidiviz.airflow.dags.utils.airflow_workloads_cluster import (
    AIRFLOW_WORKLOADS_NAMESPACE,
    AIRFLOW_WORKLOADS_NODE_SELECTOR,
    AIRFLOW_WORKLOADS_SERVICE_ACCOUNT_NAME,
    AIRFLOW_WORKLOADS_TOLERATIONS,
    get_airflow_workloads_kubernetes_hook,
    runs_on_airflow_workloads_cluster,
)
from recidiviz.airflow.dags.utils.cloud_sql import cloud_sql_conn_id_for_schema_type
from recidiviz.airflow.dags.utils.dag_run_metadata import (
    APP_ENGINE_IMAGE_XCOM_KEY,
    PLATFORM_VERSION_XCOM_KEY,
    resolve_metadata_task_id,
)
from recidiviz.airflow.dags.utils.environment import (
    COMPOSER_ENVIRONMENT,
    DATA_PLATFORM_VERSION,
    get_composer_environment,
    get_project_id,
)
from recidiviz.persistence.database.schema_type import SchemaType
from recidiviz.utils.environment import (
    DAG_ID,
    GCP_PROJECT,
    MAP_INDEX,
    RECIDIVIZ_ENV,
    RUN_ID,
    TASK_ID,
    get_environment_for_project,
)
from recidiviz.utils.types import assert_type

COMPOSER_USER_WORKLOADS = "composer-user-workloads"

ENTRYPOINT_ARGUMENT_PREFIX = "--entrypoint="

RESOURCES_YAML_PATH = os.path.join(
    os.path.dirname(__file__),
    "recidiviz_kubernetes_resources.yaml",
)

ENTRYPOINT_ARGUMENTS = [
    "run",
    # Use --no-sync because dependencies are already installed in the Docker image
    "--no-sync",
    "python",
    "-m",
    "recidiviz.entrypoints.entrypoint_executor",
]

# Used for workload separation
# https://cloud.google.com/kubernetes-engine/docs/how-to/workload-separation#separate-workloads-autopilot
RECIDIVIZ_POD_ANNOTATION = "recidiviz-pod-node"

# Prefix (a DNS-subdomain) for the pod labels we attach to identify the Airflow
# task an entrypoint pod is running. Surfacing these as pod labels lets the
# Kubernetes container CPU/memory metrics be filtered by semantic identity in
# Cloud Monitoring (e.g. metadata.user_labels."recidiviz.org/entrypoint").
RECIDIVIZ_LABEL_PREFIX = "recidiviz.org/"

# Allowlist of entrypoint argument flags (passed as `--<key>=<value>`) that we
# surface as pod labels. Deliberately an allowlist: high-cardinality or
# serialized args (e.g. `--file_chunks`, `--requires_normalization_files`,
# `--upload_batches`) must never become labels. Scoped to the facets that the
# fully-qualified `task_id` label can't provide cleanly (it is truncated and
# hashed once over 63 chars): the entrypoint, the state, and the export job.
METRIC_LABEL_ARGUMENT_KEYS = frozenset(
    {
        "entrypoint",
        "state_code",
        "export_job_name",
    }
)


def labels_from_arguments(argv: List[str]) -> Dict[str, str]:
    """Returns the allowlisted `--<key>=<value>` entrypoint arguments as pod
    labels, namespaced under `recidiviz.org/` and run through Airflow's
    `make_safe_label_value` (the same sanitizer used for the labels
    KubernetesPodOperator adds automatically). Args outside
    METRIC_LABEL_ARGUMENT_KEYS, and those whose value is empty after
    sanitization, are dropped.
    """
    labels: Dict[str, str] = {}
    for arg in argv:
        if not arg.startswith("--") or "=" not in arg:
            continue
        key, _, raw_value = arg[len("--") :].partition("=")
        if key not in METRIC_LABEL_ARGUMENT_KEYS:
            continue
        value = make_safe_label_value(raw_value)
        if not value:
            continue
        labels[f"{RECIDIVIZ_LABEL_PREFIX}{key}"] = value
    return labels


def entrypoint_class_name_from_arguments(argv: List[str]) -> str:
    """Returns the entrypoint class name passed in argv as --entrypoint=<name>."""
    entrypoint_class_name = one(
        arg[len(ENTRYPOINT_ARGUMENT_PREFIX) :]
        for arg in argv
        if arg.startswith(ENTRYPOINT_ARGUMENT_PREFIX)
    )
    if not entrypoint_class_name:
        raise ValueError(
            f"Found an empty {ENTRYPOINT_ARGUMENT_PREFIX} argument in [{argv}]"
        )
    return entrypoint_class_name


class WorkloadSeparationSpec(TypedDict):
    """V1PodSpec fields that pin a pod to the recidiviz-only node pool."""

    tolerations: List[k8s.V1Toleration]
    node_selector: Dict[str, str]


USER_WORKLOAD_SEPARATION_SPEC: WorkloadSeparationSpec = {
    # In order to prevent preemption of Cloud Composer's internal pods, configure our tasks to run on
    # separate node(s) that will only schedule pods with the `recidiviz-pod-node: true` annotation
    # https://cloud.google.com/kubernetes-engine/docs/how-to/workload-separation#separate-workloads-autopilot
    "tolerations": [
        k8s.V1Toleration(
            key=RECIDIVIZ_POD_ANNOTATION,
            operator="Equal",
            value="true",
            effect="NoSchedule",
        )
    ],
    "node_selector": {RECIDIVIZ_POD_ANNOTATION: "true"},
}


class KubernetesEntrypointResourceAllocator:
    """Class for allocating resources to our entrypoint tasks"""

    resources_config: Dict

    def __init__(self) -> None:
        with open(RESOURCES_YAML_PATH, "r", encoding="utf-8") as f:
            self.resources_config = yaml.safe_load(f)

    def get_resources(self, entrypoint_class_name: str) -> k8s.V1ResourceRequirements:
        """Returns the default resources configured for |entrypoint_class_name|,
        ignoring any arg-specific overrides. Use this when only the entrypoint is
        known (e.g. pre-provisioning capacity); use get_resources_for_args when the
        full argument list is available so overrides can be applied.
        """
        if entrypoint_class_name not in self.resources_config:
            raise ValueError(
                f"Entrypoint [{entrypoint_class_name}] must have a "
                f"recidiviz_kubernetes_resources.yaml entry"
            )

        return k8s.V1ResourceRequirements(
            **self.resources_config[entrypoint_class_name]["default_resources"]
        )

    def get_resources_for_args(self, argv: List[str]) -> k8s.V1ResourceRequirements:
        """Returns the resources for the entrypoint named in |argv|, applying any
        arg-specific overrides on top of the entrypoint's default resources.
        Prioritization is based on list order; the last config is returned for args
        that match multiple overrides.
        """
        entrypoint_class_name = entrypoint_class_name_from_arguments(argv)

        resources = self.get_resources(entrypoint_class_name)
        config = self.resources_config[entrypoint_class_name]
        for overrides in config.get("overrides", []):
            if all(arg in argv for arg in overrides.get("args", [])):
                resources = k8s.V1ResourceRequirements(**overrides["resources"])

        return resources


class RecidivizKubernetesPodOperator(KubernetesPodOperator):
    """KubernetesPodOperator that runs a Recidiviz entrypoint.

    The pod runs on the airflow-workloads cluster unless
    runs_on_airflow_workloads_cluster() is False for its entrypoint, in which
    case it runs in the Composer environment's own cluster.
    """

    def __init__(
        self, cloud_sql_connections: Optional[List[SchemaType]] = None, **kwargs: Any
    ) -> None:
        env_vars = kwargs.pop("env_vars", [])
        project_id = get_project_id()
        recidiviz_env_value = (
            get_environment_for_project(project_id).value
            # TODO(#22516): Remove testing clause
            if project_id and project_id != "recidiviz-testing"
            else ""
        )
        super().__init__(
            namespace=COMPOSER_USER_WORKLOADS,
            # Do not delete pods after running, its handled `recidiviz.airflow.dags.monitoring.cleanup_exited_pods`
            on_finish_action="keep_pod",
            # Set at execution time in execute() from XCom to pin to the
            # version snapshotted at the start of the DAG run.
            image=None,
            image_pull_policy="Always",
            # This config is provided by Cloud Composer
            config_file="/home/airflow/composer_kube_config",
            # Allow up to 12 minutes for the pod to start. Normally, pods will start within 10 seconds, however,
            # there may be times when it is not possible for Kubernetes to adequately fulfill a pod's resource
            # requirements. In this case, a new compute engine VM is started and the pod will not run until the node
            # fully starts. Anecdotally this happens in about 10 minutes.
            startup_timeout_seconds=12 * 60,
            env_vars=[
                # The entrypoint pins its project id to this; on Composer 3 the
                # pod's metadata server names Google's tenant project instead.
                k8s.V1EnvVar(name=GCP_PROJECT, value=project_id),
                # TODO(census-instrumentation/opencensus-python#796)
                k8s.V1EnvVar(
                    name=COMPOSER_ENVIRONMENT, value=get_composer_environment()
                ),
                k8s.V1EnvVar(
                    name=RECIDIVIZ_ENV,
                    value=recidiviz_env_value,
                ),
                *env_vars,
            ],
            **USER_WORKLOAD_SEPARATION_SPEC,
            **kwargs,
        )

        self.cloud_sql_connections = cloud_sql_connections or []

    def render_template_fields(
        self,
        context: Context,
        jinja_env: Optional[jinja2.Environment] = None,
    ) -> None:
        super().render_template_fields(context=context, jinja_env=jinja_env)

        # Strip arguments whose Jinja template rendered None
        self.arguments: List[str] = [
            argument for argument in self.arguments if argument
        ]

    def _runs_on_airflow_workloads_cluster(self) -> bool:
        return runs_on_airflow_workloads_cluster(
            entrypoint_class_name_from_arguments(self.arguments)
        )

    @cached_property
    def hook(self) -> PodOperatorHookProtocol:
        if self._runs_on_airflow_workloads_cluster():
            return get_airflow_workloads_kubernetes_hook()
        return super().hook

    def _get_ti_metadata(self, context: Context) -> List[k8s.V1EnvVar]:
        ti = context["ti"]
        return [
            k8s.V1EnvVar(name=DAG_ID, value=ti.dag_id),
            k8s.V1EnvVar(name=TASK_ID, value=ti.task_id),
            k8s.V1EnvVar(name=RUN_ID, value=context["run_id"]),
            k8s.V1EnvVar(name=MAP_INDEX, value=str(ti.map_index)),
        ]

    def execute(self, context: Context) -> Any:
        """Called after templated arguments have been rendered."""
        ti = context["ti"]

        # Read the image and version snapshotted at the start of this DAG run
        # by the record_dag_run_metadata task. This pins all K8s pods in a run
        # to the same version, even if a deploy happens mid-run.
        metadata_task_id = resolve_metadata_task_id(context["dag"])
        image = ti.xcom_pull(task_ids=metadata_task_id, key=APP_ENGINE_IMAGE_XCOM_KEY)
        if image is None:
            raise ValueError(
                f"No [{APP_ENGINE_IMAGE_XCOM_KEY}] XCom value found for task "
                f"[{metadata_task_id}]"
            )
        self.image = image

        platform_version = ti.xcom_pull(
            task_ids=metadata_task_id, key=PLATFORM_VERSION_XCOM_KEY
        )
        if platform_version is None:
            raise ValueError(
                f"No [{PLATFORM_VERSION_XCOM_KEY}] XCom value found for task "
                f"[{metadata_task_id}]"
            )
        env_vars = assert_type(self.env_vars, list)
        env_vars.append(
            k8s.V1EnvVar(name=DATA_PLATFORM_VERSION, value=platform_version)
        )

        if self._runs_on_airflow_workloads_cluster():
            self.namespace = AIRFLOW_WORKLOADS_NAMESPACE
            self.service_account_name = AIRFLOW_WORKLOADS_SERVICE_ACCOUNT_NAME
            self.tolerations = AIRFLOW_WORKLOADS_TOLERATIONS
            self.node_selector = AIRFLOW_WORKLOADS_NODE_SELECTOR
        env_vars.append(k8s.V1EnvVar(name="NAMESPACE", value=self.namespace))

        # Assign resources based on the entrypoint that we are running
        self.container_resources = (
            KubernetesEntrypointResourceAllocator().get_resources_for_args(
                self.arguments
            )
        )
        # Make task instance metadata accessible from the pod
        env_vars.extend(self._get_ti_metadata(context))

        return super().execute(context)

    def build_pod_request_obj(
        self, context: Optional[Context] = None, *, dry_run: bool = False
    ) -> k8s.V1Pod:
        """Surface the entrypoint identity as pod labels so the container's
        CPU/memory metrics can be filtered by entrypoint, state, etc. in Cloud
        Monitoring (e.g. metadata.user_labels."recidiviz.org/entrypoint").

        These are applied to the built pod here rather than to self.labels in
        execute() because for dynamically-mapped tasks (e.g. the raw-data
        file-chunking and chunk-normalization pods) labels assigned to
        self.labels in execute() do not end up on the pod, whereas labels
        applied inside build_pod_request_obj — like KubernetesPodOperator's own
        dag_id/task_id/map_index labels — reliably do. Mutating the built pod's
        metadata directly guarantees the labels are present for both mapped and
        non-mapped tasks.
        """
        pod = super().build_pod_request_obj(context, dry_run=dry_run)

        pod.metadata.labels = {
            **(pod.metadata.labels or {}),
            **labels_from_arguments(self.arguments),
        }

        if self.cloud_sql_connections:
            connection_strings = []
            for schema_type in self.cloud_sql_connections:
                connection = Connection.get_connection_from_secrets(
                    cloud_sql_conn_id_for_schema_type(schema_type)
                )

                connection_strings.append(
                    ":".join(
                        [
                            connection.extra_dejson[key]
                            for key in ("project_id", "location", "instance")
                        ]
                    )
                )

            pod = configure_cloud_sql_proxy_for_pod(
                pod,
                app_container_name=self.base_container_name,
                connection_strings=connection_strings,
            )

        return pod


def build_kubernetes_pod_task(
    task_id: str,
    arguments: List[str],
    container_name: Optional[str] = None,
    trigger_rule: Optional[TriggerRule] = TriggerRule.ALL_SUCCESS,
    retries: int = 0,
    cloud_sql_connections: Optional[List[SchemaType]] = None,
) -> RecidivizKubernetesPodOperator:
    """
    Builds an operator that launches a container using the appengine image in the user workloads Kubernetes namespace.
    This is useful for running arbitrary code in the Recidiviz uv environment rather than the Airflow environment.
    It also allows for dedicated resource allocation to a task, ensuring better isolation and performance for
    resource-intensive operations.

    KubernetesPodOperator supports pushing to xcom, but it's unreliable for large outputs, so we don't provide the option for RecidivizKubernetesPodOperator pods.
    If you need to use the output of the task in downstream tasks, use kubernetes_pod_operator_task_with_output task group.

    For information regarding the KuberenetesPodOperator:
    https://airflow.apache.org/docs/apache-airflow-providers-cncf-kubernetes/stable/operators.html

    task_id: Name of the airflow task
    arguments: List of commands to pass to recidiviz.entrypoints.entrypoint_executor
    container_name: Container name used to group Kubernetes pod metrics
    trigger_rule: TriggerRule for the task
    retries: Number of retries for the task
    cloud_sql_connections: List of SchemaType objects specifying which Cloud SQL DBs to connect to
    """

    return RecidivizKubernetesPodOperator(
        arguments=[
            *ENTRYPOINT_ARGUMENTS,
            *arguments,
        ],
        **get_kubernetes_pod_kwargs(
            task_id,
            container_name,
            trigger_rule,
            retries,
            cloud_sql_connections,
        ),
    )


def build_mapped_kubernetes_pod_task(
    task_id: str,
    expand_arguments: List[List[str]],
    container_name: Optional[str] = None,
    trigger_rule: Optional[TriggerRule] = TriggerRule.ALL_SUCCESS,
    retries: int = 0,
    cloud_sql_connections: Optional[List[SchemaType]] = None,
    max_active_tis_per_dag: int | None = None,
    execution_timeout: Optional[datetime.timedelta] = None,
) -> MappedOperator:
    """Builds a MappedOperator that launches len(expand_arguments) RecidivizKubernetesPodOperator pods.
    This is useful for running a dynamic number of tasks in parallel.

    KubernetesPodOperator supports pushing to xcom, but it's unreliable for large outputs, so we don't provide the option for RecidivizKubernetesPodOperator pods.
    If you need to use the output of the tasks in downstream tasks, use kubernetes_pod_operator_mapped_task_with_output task group.

    task_id: Name of the airflow task
    expand_arguments: List where each entry contains a list of commands to pass to recidiviz.entrypoints.entrypoint_executor
    container_name: Container name used to group Kubernetes pod metrics
    trigger_rule: TriggerRule for the task
    retries: Number of retries for the task
    cloud_sql_connections: List of SchemaType objects specifying which Cloud SQL DBs to connect to
    """
    return RecidivizKubernetesPodOperator.partial(
        **get_kubernetes_pod_kwargs(
            task_id=task_id,
            container_name=container_name,
            trigger_rule=trigger_rule,
            retries=retries,
            cloud_sql_connections=cloud_sql_connections,
            max_active_tis_per_dag=max_active_tis_per_dag,
            execution_timeout=execution_timeout,
        )
    ).expand(arguments=expand_arguments)


def get_kubernetes_pod_kwargs(
    task_id: str,
    container_name: Optional[str] = None,
    trigger_rule: Optional[TriggerRule] = TriggerRule.ALL_SUCCESS,
    retries: int = 0,
    cloud_sql_connections: Optional[List[SchemaType]] = None,
    max_active_tis_per_dag: int | None = None,
    execution_timeout: Optional[datetime.timedelta] = None,
) -> Dict[str, Any]:
    container_name = container_name or task_id
    kwargs: Dict[str, Any] = {
        "task_id": task_id,
        "name": task_id,
        "cmds": ["uv"],
        "env_vars": [
            # TODO(census-instrumentation/opencensus-python#796)
            k8s.V1EnvVar(name="CONTAINER_NAME", value=container_name)
        ],
        "trigger_rule": trigger_rule,
        "retries": retries,
        "cloud_sql_connections": cloud_sql_connections,
        "max_active_tis_per_dag": max_active_tis_per_dag,
    }
    # Only include execution_timeout when set: these kwargs are passed to
    # MappedOperator.partial(), which serializes partial_kwargs verbatim, and an
    # explicit null execution_timeout crashes Airflow's DAG deserialization
    # (_deserialize_timedelta(None)) for every DAG containing the operator.
    if execution_timeout is not None:
        kwargs["execution_timeout"] = execution_timeout
    return kwargs
