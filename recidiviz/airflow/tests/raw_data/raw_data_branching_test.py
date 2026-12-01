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
"""Unit tests for raw data branch creation"""
import unittest
from typing import Callable, Union
from unittest.mock import MagicMock, patch

from airflow.models import BaseOperator
from airflow.utils.task_group import TaskGroup

from recidiviz.airflow.dags.raw_data.raw_data_branching import (
    create_raw_data_branch_map,
    get_raw_data_branch_filter,
    get_raw_data_import_branch_key,
)
from recidiviz.common.constants.tenants import Tenant
from recidiviz.ingest.direct.types.direct_ingest_instance import DirectIngestInstance


@patch(
    "recidiviz.airflow.dags.raw_data.raw_data_branching.get_direct_ingest_tenants_launched_in_env",
    MagicMock(return_value=[Tenant.US_XX, Tenant.US_YY]),
)
def test_create_raw_data_branch_map() -> None:
    mock_pipeline_function: Callable[
        [Tenant, DirectIngestInstance], Union[BaseOperator, TaskGroup]
    ] = MagicMock()  # type: ignore

    result = create_raw_data_branch_map(mock_pipeline_function)

    assert len(result) == 4
    assert (
        get_raw_data_import_branch_key(Tenant.US_XX, DirectIngestInstance.PRIMARY)
        in result
    )
    assert (
        get_raw_data_import_branch_key(Tenant.US_XX, DirectIngestInstance.SECONDARY)
        in result
    )
    assert (
        get_raw_data_import_branch_key(Tenant.US_YY, DirectIngestInstance.PRIMARY)
        in result
    )
    assert (
        get_raw_data_import_branch_key(Tenant.US_YY, DirectIngestInstance.SECONDARY)
        in result
    )


class RawDataBranchFilterTest(unittest.TestCase):
    """Tests the for raw data branch filters."""

    def setUp(self) -> None:
        self.ingest_tenants_patcher = patch(
            "recidiviz.airflow.dags.raw_data.raw_data_branching.get_direct_ingest_tenants_launched_in_env",
            MagicMock(return_value=[Tenant.US_XX, Tenant.US_YY]),
        )
        self.ingest_tenants_patcher.start()
        self.get_ingest_instance = patch(
            "recidiviz.airflow.dags.raw_data.raw_data_branching.get_ingest_instance",
            return_value=None,
        )
        self.get_ingest_instance_mock = self.get_ingest_instance.start()
        self.get_tenant_filter = patch(
            "recidiviz.airflow.dags.raw_data.raw_data_branching.get_tenant_filter_with_state_code_fallback",
            return_value=None,
        )
        self.get_tenant_filter_mock = self.get_tenant_filter.start()

    def tearDown(self) -> None:
        self.ingest_tenants_patcher.stop()
        self.get_tenant_filter.stop()
        self.get_ingest_instance.stop()

    def test_get_raw_data_branch_filter_no_params(self) -> None:
        result = get_raw_data_branch_filter(MagicMock())
        assert result is None

    def test_get_raw_data_branch_filter_ingest_instance(self) -> None:
        self.get_ingest_instance_mock.return_value = DirectIngestInstance.PRIMARY.value
        result = get_raw_data_branch_filter(MagicMock())
        assert result is not None
        assert len(result) == 2
        assert (
            get_raw_data_import_branch_key(Tenant.US_XX, DirectIngestInstance.PRIMARY)
            in result
        )
        assert (
            get_raw_data_import_branch_key(Tenant.US_YY, DirectIngestInstance.PRIMARY)
            in result
        )

    def test_get_raw_data_branch_filter_ingest_instance_and_tenant(self) -> None:
        self.get_tenant_filter_mock.return_value = Tenant.US_XX.value
        self.get_ingest_instance_mock.return_value = (
            DirectIngestInstance.SECONDARY.value
        )
        result = get_raw_data_branch_filter(MagicMock())
        assert result is not None
        assert len(result) == 1
        assert (
            get_raw_data_import_branch_key(Tenant.US_XX, DirectIngestInstance.SECONDARY)
            in result
        )

    def test_get_raw_data_branch_filter_tenant_only(self) -> None:
        self.get_tenant_filter_mock.return_value = Tenant.US_XX.value
        with self.assertRaisesRegex(
            ValueError, r"Cannot build branch filter with only a tenant"
        ):
            _ = get_raw_data_branch_filter(MagicMock())
