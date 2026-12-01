# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2023 Recidiviz, Inc.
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
Logic for state and ingest instance specific dataflow pipelines.
"""
import logging
from typing import Dict, Protocol, Tuple

from airflow.decorators import task
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.utils.task_group import TaskGroup

from recidiviz.airflow.dags.calculation.ingest.add_ingest_job_completion_sql_query_generator import (
    AddIngestJobCompletionSqlQueryGenerator,
)
from recidiviz.airflow.dags.calculation.ingest.get_max_update_datetime_sql_query_generator import (
    GetMaxUpdateDateTimeSqlQueryGenerator,
)
from recidiviz.airflow.dags.calculation.ingest.get_watermark_sql_query_generator import (
    GetWatermarkSqlQueryGenerator,
)
from recidiviz.airflow.dags.calculation.ingest.set_watermark_sql_query_generator import (
    SetWatermarkSqlQueryGenerator,
)
from recidiviz.airflow.dags.operators.cloud_sql_query_operator import (
    CloudSqlQueryOperator,
)
from recidiviz.airflow.dags.operators.recidiviz_kubernetes_pod_operator import (
    build_kubernetes_pod_task,
)
from recidiviz.airflow.dags.utils.cloud_sql import cloud_sql_conn_id_for_schema_type
from recidiviz.airflow.dags.utils.constants import CHECK_FOR_VALID_WATERMARKS_TASK_ID
from recidiviz.airflow.dags.utils.dataflow_pipeline_group import (
    DataflowPipelineTaskGroupDelegate,
    build_dataflow_pipeline_task_group,
)
from recidiviz.common.constants.tenants import Tenant
from recidiviz.ingest.direct import direct_ingest_regions
from recidiviz.ingest.direct.raw_data.watermark_utils import (
    get_problematic_watermark_tags,
)
from recidiviz.ingest.direct.types.ingest_pipeline_type import IngestPipelineType
from recidiviz.persistence.database.schema_type import SchemaType
from recidiviz.utils import metadata


class IngestPipelineDelegateClass(Protocol):
    """Constructor signature shared by the activity and identity ingest delegates."""

    def __call__(
        self,
        *,
        tenant: Tenant,
        max_update_datetimes_operator: CloudSqlQueryOperator,
    ) -> DataflowPipelineTaskGroupDelegate:
        ...


# Need a disable pointless statement because Python views the chaining operator ('>>')
# as a "pointless" statement
# pylint: disable=W0104 pointless-statement

# Need a "disable expression-not-assigned" because the chaining ('>>') doesn't need expressions to be assigned
# pylint: disable=W0106 expression-not-assigned


def _has_launchable_ingest_views(
    tenant: Tenant, pipeline_type: IngestPipelineType
) -> bool:
    region = direct_ingest_regions.get_direct_ingest_region(
        region_code=tenant.to_region_code()
    )
    return region.has_launchable_ingest_views_for_pipeline(
        pipeline_type=pipeline_type, project_id=metadata.project_id()
    )


@task.short_circuit(ignore_downstream_trigger_rules=False)
# allows skipping of downstream tasks until trigger rule prevents it (like ALL_DONE)
# TODO(OBT-57476): Rename to check_tenant_has_launchable_ingest_views. The rename
#  changes the Airflow task ID, so do it in its own change.
def check_region_has_launchable_ingest_views(
    tenant: Tenant, pipeline_type: IngestPipelineType
) -> bool:
    """Returns True if the tenant has launchable views for this pipeline type,
    otherwise short circuits."""
    if not _has_launchable_ingest_views(tenant, pipeline_type):
        logging.info(
            "No launchable %s ingest views found for [%s]. Returning False",
            pipeline_type.value,
            tenant.value,
        )
        return False

    logging.info(
        "Tenant [%s] has launchable %s ingest views, therefore the ingest pipeline is eligible to run. Returning True",
        tenant.value,
        pipeline_type.value,
    )
    return True


@task(
    task_id=CHECK_FOR_VALID_WATERMARKS_TASK_ID,
)
def _check_for_valid_watermarks_task(
    watermarks: Dict[str, str], max_update_datetimes: Dict[str, str]
) -> bool:
    return check_for_valid_watermarks(
        watermarks=watermarks, max_update_datetimes=max_update_datetimes
    )


def check_for_valid_watermarks(
    watermarks: Dict[str, str], max_update_datetimes: Dict[str, str]
) -> bool:
    """Checks that the data currently in our raw data tables is just as new or newer
    than the data was the last time we ran this ingest pipeline.
    """

    missing_tags, stale_tags = get_problematic_watermark_tags(
        watermarks, max_update_datetimes
    )

    if missing_tags:
        watermark_datetimes_by_missing_tag = {
            missing_tag: watermarks[missing_tag] for missing_tag in missing_tags
        }
        raise ValueError(
            f"Found critical raw data tables that either do not exist or are empty: "
            f"{missing_tags}.\nWe cannot run the ingest pipeline "
            f"until data has been added to this table that has an update_datetime "
            f"greater than or equal to the high watermark for each of these files: "
            f"{watermark_datetimes_by_missing_tag}. YOU SHOULD GENERALLY NOT CLEAR ROWS FROM THE "
            f"direct_ingest_dataflow_raw_table_upper_bounds TABLE TO RESOLVE THIS "
            f"ERROR UNLESS THE TABLES IN QUESTION ARE NOW DEFINITELY UNUSED."
        )

    if stale_tags:
        errors = "\n".join(
            f"  * [{tag}] Current max update_datetime: "
            f"{max_update_datetimes[tag]}. Last ingest pipeline run "
            f"update_datetime: {watermarks[tag]}."
            for tag in stale_tags
        )
        raise ValueError(
            f"Found critical raw data tables with older data than the last time the "
            f"ingest pipeline was run:\n{errors}\nYOU SHOULD "
            f"ONLY CLEAR ROWS FROM direct_ingest_dataflow_raw_table_upper_bounds TO "
            f"RESOLVE THIS ERROR IF YOU'RE ABSOLUTELY CERTAIN THE OLDER VERSION OF THE "
            f"DATA IN THESE TABLES IS ACTUALLY MORE CURRENT / CORRECT."
        )

    return True


def _verify_raw_data_flashing_not_in_progress(
    tenant: Tenant,
) -> KubernetesPodOperator:
    return build_kubernetes_pod_task(
        task_id="verify_raw_data_flashing_not_in_progress",
        container_name="verify_raw_data_flashing_not_in_progress",
        arguments=[
            "--entrypoint=IngestCheckRawDataFlashingEntrypoint",
            f"--state_code={tenant.value}",
        ],
        cloud_sql_connections=[SchemaType.OPERATIONS],
        # Retry once so a transient Cloud SQL Auth Proxy connection blip doesn't
        # fail the whole state's ingest pipeline for the day (PagerDuty
        # incident #30822).
        retries=1,
    )


def _initialize_ingest_pipeline(
    tenant: Tenant,
    pipeline_type: IngestPipelineType,
    operations_cloud_sql_conn_id: str,
) -> Tuple[TaskGroup, CloudSqlQueryOperator]:
    """
    Initializes the dataflow pipeline by getting the max update datetimes and watermarks
    and checking if the tenant has launchable views. Returns the task group and
    the get_max_update_datetimes task for use in downstream tasks.
    """

    with TaskGroup("initialize_ingest_pipeline") as initialize_ingest_pipeline:
        check_ingest_pipeline_should_run_in_dag = (
            check_region_has_launchable_ingest_views(tenant, pipeline_type)
        )

        get_max_update_datetimes = CloudSqlQueryOperator(
            task_id="get_max_update_datetimes",
            cloud_sql_conn_id=operations_cloud_sql_conn_id,
            query_generator=GetMaxUpdateDateTimeSqlQueryGenerator(
                region_code=tenant.value
            ),
        )

        get_watermarks = CloudSqlQueryOperator(
            task_id="get_watermarks",
            cloud_sql_conn_id=operations_cloud_sql_conn_id,
            query_generator=GetWatermarkSqlQueryGenerator(
                region_code=tenant.value,
                pipeline_type=pipeline_type,
            ),
        )

        check_for_valid_watermarks_task = _check_for_valid_watermarks_task(
            watermarks=get_watermarks.output,  # type: ignore[arg-type]
            max_update_datetimes=get_max_update_datetimes.output,  # type: ignore[arg-type]
        )

        # TODO(#40154): add gated check for raw data resource locks

        (
            check_ingest_pipeline_should_run_in_dag
            >> [get_max_update_datetimes, get_watermarks]
            >> check_for_valid_watermarks_task
            >> _verify_raw_data_flashing_not_in_progress(tenant)
        )

    return initialize_ingest_pipeline, get_max_update_datetimes


def create_single_ingest_pipeline_group(
    *,
    tenant: Tenant,
    pipeline_type: IngestPipelineType,
    delegate_class: IngestPipelineDelegateClass,
) -> TaskGroup:
    """
    Creates a group that runs ingest logic for the given tenant, using
    |delegate_class| (constructed with |tenant| and the run's
    max-update-datetimes operator) to build the Dataflow pipeline subtask.
    """

    operations_cloud_sql_conn_id = cloud_sql_conn_id_for_schema_type(
        SchemaType.OPERATIONS
    )

    with TaskGroup("ingest") as dataflow:
        (
            initialize_ingest_pipeline,
            get_max_update_datetimes,
        ) = _initialize_ingest_pipeline(
            tenant, pipeline_type, operations_cloud_sql_conn_id
        )

        dataflow_pipeline_group, run_pipeline = build_dataflow_pipeline_task_group(
            delegate=delegate_class(
                tenant=tenant,
                max_update_datetimes_operator=get_max_update_datetimes,
            )
        )

        write_upper_bounds = CloudSqlQueryOperator(
            task_id="write_upper_bounds",
            cloud_sql_conn_id=operations_cloud_sql_conn_id,
            query_generator=SetWatermarkSqlQueryGenerator(
                region_code=tenant.value,
                pipeline_type=pipeline_type,
                get_max_update_datetime_task_id=get_max_update_datetimes.task_id,
                run_pipeline_task_id=run_pipeline.task_id,
            ),
        )

        write_ingest_job_completion = CloudSqlQueryOperator(
            task_id="write_ingest_job_completion",
            cloud_sql_conn_id=operations_cloud_sql_conn_id,
            query_generator=AddIngestJobCompletionSqlQueryGenerator(
                region_code=tenant.value,
                pipeline_type=pipeline_type,
                run_pipeline_task_id=run_pipeline.task_id,
            ),
        )

        (
            initialize_ingest_pipeline
            >> dataflow_pipeline_group
            >> write_ingest_job_completion
            >> write_upper_bounds
        )

    return dataflow
