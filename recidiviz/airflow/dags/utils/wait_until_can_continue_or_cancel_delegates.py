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
"""Shared implementations of WaitUntilCanContinueOrCancelDelegate"""
from typing import List

from airflow.models import DagRun
from airflow.serialization.pydantic.dag_run import DagRunPydantic

from recidiviz.airflow.dags.operators.wait_until_can_continue_or_cancel_sensor_async import (
    WaitUntilCanContinueOrCancelDelegate,
)
from recidiviz.airflow.dags.utils.config_utils import (
    get_ingest_instance,
    get_tenant_filter,
    get_tenant_filter_with_state_code_fallback,
)


class TenantSpecificNonBlockingDagWaitUntilCanContinueOrCancelDelegate(
    WaitUntilCanContinueOrCancelDelegate
):
    """Delegate for the WaitUntilCanContinueOrCancelSensorAsync that determines if a
    dag run can continue or should be canceled for DAGs that have tenant_filter (or
    the legacy state_code_filter key) and ingest_instance as parameters and want
    tenant-specific runs to be non-blocking for tenant-agnostic runs.

    n.b. this delegate should only be used for DAGs that are not worried about a
    tenant-specific and tenant-agnostic running concurrently.
    """

    def this_dag_run_can_continue(
        self, dag_run: DagRun | DagRunPydantic, all_active_dag_runs: List[DagRun]
    ) -> bool:
        """Returns True if this dag run can continue. If |dag_run| is a
        tenant-agnostic DagRun, it will continue iff it is the first DagRun in the queue
        of matching tenant-agnostic DagRuns with the same ingest_instances. If
        |dag_run| is a tenant-specific DagRun, it will continue iff it is the first DagRun
        in the queue of tenant-agnostic and matching tenant-specific DagRuns with the same
        ingest_instance.
        """
        ingest_instance = get_ingest_instance(dag_run)
        if not ingest_instance:
            raise ValueError("[ingest_instance] must be set in dag_run configuration")

        tenant_filter = get_tenant_filter_with_state_code_fallback(dag_run)
        is_tenant_agnostic_dag = not bool(tenant_filter)

        if is_tenant_agnostic_dag:
            tenant_agnostic_dag_runs = self._filter_to_tenant_agnostic_dag_runs(
                all_active_dag_runs, ingest_instance=ingest_instance
            )
            return tenant_agnostic_dag_runs[0].run_id == dag_run.run_id

        tenant_agnostic_and_matching_tenant_specific_dag_runs = (
            self._filter_to_tenant_agnostic_or_matching_tenant_specific_dag_runs(
                all_active_dag_runs,
                ingest_instance=ingest_instance,
                tenant_filter=tenant_filter,
            )
        )

        # if this is a tenant specific DAG run, we will only continue if it the first in
        # the queue of tenant agnostic and matching tenant specific DAG runs
        return (
            tenant_agnostic_and_matching_tenant_specific_dag_runs[0].run_id
            == dag_run.run_id
        )

    def this_dag_run_should_be_canceled(
        self, dag_run: DagRun | DagRunPydantic, all_active_dag_runs: List[DagRun]
    ) -> bool:
        """Returns True if this dag run should be canceled. If |dag_run| is a
        tenant-agnostic DagRun, it will cancel iff it is not the first or last DagRun
        in the queue of matching tenant-agnostic DagRuns with the same ingest_instances. If
        |dag_run| is a tenant-specific DagRun, it will cancel iff it is not the first or
        last DagRun in the queue of tenant-agnostic and matching tenant-specific DagRuns
        with the same ingest_instance.
        """

        ingest_instance = get_ingest_instance(dag_run)
        if not ingest_instance:
            raise ValueError("[ingest_instance] must be set in dag_run configuration")

        tenant_filter = get_tenant_filter_with_state_code_fallback(dag_run)
        is_tenant_agnostic_dag = not bool(tenant_filter)

        # if this is a tenant agnostic DAG run, we will only cancel if it is not the
        # first or last tenant agnostic DAG in the queue w/ a matching ingest_instance
        if is_tenant_agnostic_dag:
            tenant_agnostic_dag_runs = self._filter_to_tenant_agnostic_dag_runs(
                all_active_dag_runs, ingest_instance=ingest_instance
            )

            return dag_run.run_id not in {
                tenant_agnostic_dag_runs[0].run_id,
                tenant_agnostic_dag_runs[-1].run_id,
            }

        tenant_agnostic_and_matching_tenant_specific_dag_runs = (
            self._filter_to_tenant_agnostic_or_matching_tenant_specific_dag_runs(
                all_active_dag_runs,
                ingest_instance=ingest_instance,
                tenant_filter=tenant_filter,
            )
        )

        # if this is a tenant specific DAG run, we will only cancel if it is not the
        # first or last DAG in the queue of tenant agnostic and matching tenant specific
        # DAG runs
        return dag_run.run_id not in {
            tenant_agnostic_and_matching_tenant_specific_dag_runs[0].run_id,
            tenant_agnostic_and_matching_tenant_specific_dag_runs[-1].run_id,
        }

    @staticmethod
    def _filter_to_tenant_agnostic_dag_runs(
        dag_runs: List[DagRun],
        ingest_instance: str,
    ) -> List[DagRun]:
        return [
            dag_run
            for dag_run in dag_runs
            if (
                dag_run.conf["ingest_instance"].upper() == ingest_instance.upper()
                and not get_tenant_filter_with_state_code_fallback(dag_run)
            )
        ]

    @staticmethod
    def _filter_to_tenant_agnostic_or_matching_tenant_specific_dag_runs(
        dag_runs: List[DagRun],
        ingest_instance: str,
        tenant_filter: str | None,
    ) -> List[DagRun]:
        return [
            dag_run
            for dag_run in dag_runs
            if (
                _dag_run_matches_instance(dag_run, ingest_instance)
                and not get_tenant_filter_with_state_code_fallback(dag_run)
            )
            or (
                _dag_run_matches_instance(dag_run, ingest_instance)
                and get_tenant_filter_with_state_code_fallback(dag_run) == tenant_filter
            )
        ]


def _dag_run_matches_instance(dag_run: DagRun, ingest_instance: str) -> bool:
    """Helper for determining if a |dag_run| has |ingest_instance| in it's run
    configuration.
    """
    return dag_run.conf["ingest_instance"].upper() == ingest_instance.upper()


class NoConcurrentDagsWaitUntilCanContinueOrCancelDelegate(
    WaitUntilCanContinueOrCancelDelegate
):
    """Delegate for the WaitUntilCanContinueOrCancelSensorAsync that determines if a
    dag run can continue or should be canceled for DAGs that should only ever have one
    instance of that DAG running at once.
    """

    def this_dag_run_can_continue(
        self, dag_run: DagRun | DagRunPydantic, all_active_dag_runs: List[DagRun]
    ) -> bool:
        """Returns True if this dag run can continue. Will continue if it is the first
        dag run in the queue.
        """
        return all_active_dag_runs[0].run_id == dag_run.run_id

    def this_dag_run_should_be_canceled(
        self, dag_run: DagRun | DagRunPydantic, all_active_dag_runs: List[DagRun]
    ) -> bool:
        """Returns True if this dag run should be canceled. Will cancel if it is a
        is not the first or last dag run in the queue.
        """
        return dag_run.run_id not in {
            all_active_dag_runs[0].run_id,
            all_active_dag_runs[-1].run_id,
        }


class TenantAwareNoConcurrentDagsWaitUntilCanContinueOrCancelDelegate(
    WaitUntilCanContinueOrCancelDelegate
):
    """Delegate for the WaitUntilCanContinueOrCancelSensorAsync for DAGs that run one
    dag run at a time but whose runs are partitioned by tenant_filter, where each
    tenant's run does distinct, non-redundant work.

    Only one run executes at a time, like
    NoConcurrentDagsWaitUntilCanContinueOrCancelDelegate: a queued run waits for the
    active run to finish regardless of tenant. The two differ in which queued runs get
    canceled. NoConcurrentDags cancels every queued run but the newest, which is correct
    only when queued runs are interchangeable. Here a run is superseded only by a newer
    run for the same tenant_filter, so a burst of distinct-tenant runs all execute
    (serialized) rather than all but the newest being dropped.

    A run with no tenant_filter runs every tenant and forms its own partition: it never
    cancels per-tenant runs, and it is superseded only by a newer no-filter run.
    """

    def this_dag_run_can_continue(
        self, dag_run: DagRun | DagRunPydantic, all_active_dag_runs: List[DagRun]
    ) -> bool:
        """Returns True if this dag run can continue, i.e. it is the oldest active run.
        One run executes at a time across all tenants.
        """
        return all_active_dag_runs[0].run_id == dag_run.run_id

    def this_dag_run_should_be_canceled(
        self, dag_run: DagRun | DagRunPydantic, all_active_dag_runs: List[DagRun]
    ) -> bool:
        """Returns True if this dag run should be canceled, i.e. it is not the run
        admitted to execute and a newer run for the same tenant_filter has queued behind
        it. Runs for other tenants never cancel it.
        """
        if all_active_dag_runs[0].run_id == dag_run.run_id:
            # The run this_dag_run_can_continue admits. The sensor checks cancelation
            # before continuation, so the admitted run must never be canceled, or a lone
            # queued run would cancel itself.
            return False
        this_run_tenant_filter = get_tenant_filter(dag_run)
        same_tenant_dag_runs = [
            active_dag_run
            for active_dag_run in all_active_dag_runs
            if get_tenant_filter(active_dag_run) == this_run_tenant_filter
        ]
        return same_tenant_dag_runs[-1].run_id != dag_run.run_id
