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
"""Tests for run_sandbox_ingest_pipeline.py."""
import unittest
from unittest.mock import MagicMock, patch

from recidiviz.pipelines.ingest.activity.pipeline_parameters import (
    IngestPipelineParameters,
)
from recidiviz.tools.ingest.development.run_sandbox_ingest_pipeline import (
    run_sandbox_ingest_pipeline,
)
from recidiviz.tools.utils.run_sandbox_dataflow_pipeline_utils import (
    LaunchedDataflowJob,
)

_MODULE = run_sandbox_ingest_pipeline.__module__
_JOB = LaunchedDataflowJob(
    job_id="2026-12-02_00_00_00-1234", job_name="us-xx-ingest", region="us-east1"
)
_RAW_DATA_UPPER_BOUND_DATES_JSON = '{"TEST_RAW_DATA":"2020-01-01T00:00:00.000000"}'


class RunSandboxIngestPipelineTest(unittest.TestCase):
    """Tests for run_sandbox_ingest_pipeline."""

    def setUp(self) -> None:
        self.prompt_patcher = patch(f"{_MODULE}.prompt_for_confirmation")
        self.mock_prompt = self.prompt_patcher.start()
        self.create_sandbox_patcher = patch(
            f"{_MODULE}.create_or_update_dataflow_sandbox"
        )
        self.mock_create_sandbox = self.create_sandbox_patcher.start()
        self.run_pipeline_patcher = patch(
            f"{_MODULE}.run_sandbox_dataflow_pipeline", return_value=_JOB
        )
        self.mock_run_pipeline: MagicMock = self.run_pipeline_patcher.start()

    def tearDown(self) -> None:
        self.prompt_patcher.stop()
        self.create_sandbox_patcher.stop()
        self.run_pipeline_patcher.stop()

    def test_prompts_before_launch(self) -> None:
        params = IngestPipelineParameters(
            project="recidiviz-456",
            state_code="US_XX",
            pipeline="test_pipeline_name",
            region="us-east1",
            output_sandbox_prefix="my_prefix",
            raw_data_upper_bound_dates_json=_RAW_DATA_UPPER_BOUND_DATES_JSON,
        )

        job = run_sandbox_ingest_pipeline(
            params, skip_build=True, prompt_before_launch=True
        )

        self.assertEqual(1, self.mock_prompt.call_count)
        self.assertEqual(_JOB, job)

    def test_prompts_twice_with_limited_views(self) -> None:
        params = IngestPipelineParameters(
            project="recidiviz-456",
            state_code="US_XX",
            pipeline="test_pipeline_name",
            region="us-east1",
            output_sandbox_prefix="my_prefix",
            raw_data_upper_bound_dates_json=_RAW_DATA_UPPER_BOUND_DATES_JSON,
            ingest_views_to_run="person staff",
            pre_normalization_only=False,
        )

        run_sandbox_ingest_pipeline(params, skip_build=True, prompt_before_launch=True)

        self.assertEqual(2, self.mock_prompt.call_count)

    def test_no_prompts_when_unattended(self) -> None:
        params = IngestPipelineParameters(
            project="recidiviz-456",
            state_code="US_XX",
            pipeline="test_pipeline_name",
            region="us-east1",
            output_sandbox_prefix="my_prefix",
            raw_data_upper_bound_dates_json=_RAW_DATA_UPPER_BOUND_DATES_JSON,
            ingest_views_to_run="person staff",
            pre_normalization_only=False,
        )

        with self.assertLogs(level="INFO") as logs:
            job = run_sandbox_ingest_pipeline(
                params, skip_build=True, prompt_before_launch=False
            )

        self.mock_prompt.assert_not_called()
        self.assertIn(
            "Launching sandbox pipeline with parameters", "\n".join(logs.output)
        )
        self.mock_create_sandbox.assert_called_once()
        self.assertEqual(_JOB, job)

    def test_returns_none_when_launch_refused(self) -> None:
        self.mock_run_pipeline.return_value = None
        params = IngestPipelineParameters(
            project="recidiviz-456",
            state_code="US_XX",
            pipeline="test_pipeline_name",
            region="us-east1",
            output_sandbox_prefix="my_prefix",
            raw_data_upper_bound_dates_json=_RAW_DATA_UPPER_BOUND_DATES_JSON,
        )

        job = run_sandbox_ingest_pipeline(
            params, skip_build=True, prompt_before_launch=False
        )

        self.assertIsNone(job)
