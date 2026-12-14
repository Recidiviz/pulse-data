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
"""Script that creates sandbox datasets (as appropriate) and launches a sandbox
activity ingest pipeline for the given state.

Usage:
    python -m recidiviz.tools.ingest.development.run_sandbox_ingest_pipeline \
        --project PROJECT_ID \
        --state_code US_XX \
        --output_sandbox_prefix output_sandbox_prefix \
        [--raw_data_source_instance INSTANCE] \
        [--skip_build True/False] \
        [--unattended]

Examples:
    python -m recidiviz.tools.ingest.development.run_sandbox_ingest_pipeline \
        --project recidiviz-staging \
        --state_code US_XX \
        --output_sandbox_prefix my_prefix

    python -m recidiviz.tools.ingest.development.run_sandbox_ingest_pipeline \
        --project recidiviz-staging \
        --state_code US_CA \
        --output_sandbox_prefix my_prefix \
        --raw_data_source_instance SECONDARY \
        --ingest_view_results_only True \
        --pre_normalization_only True \
        --skip_build True \
        --ingest_views_to_run "person staff" \
        --service_account_email something@recidiviz-staging.iam.gserviceaccount.com
"""
import json
import logging
import sys

from tabulate import tabulate

from recidiviz.common.constants.states import StateCode
from recidiviz.ingest.direct.regions.direct_ingest_region_utils import (
    get_existing_direct_ingest_states,
)
from recidiviz.ingest.direct.types.ingest_pipeline_type import IngestPipelineType
from recidiviz.pipelines.ingest.activity.pipeline_parameters import (
    IngestPipelineParameters,
)
from recidiviz.tools.calculator.create_or_update_dataflow_sandbox import (
    create_or_update_dataflow_sandbox,
)
from recidiviz.tools.ingest.development.sandbox_pipeline_utils import (
    build_extra_pipeline_parameter_args,
    common_sandbox_argument_parser,
)
from recidiviz.tools.utils.run_sandbox_dataflow_pipeline_utils import (
    LaunchedDataflowJob,
    run_sandbox_dataflow_pipeline,
)
from recidiviz.tools.utils.script_helpers import (
    prompt_for_confirmation,
    requires_google_adc,
)
from recidiviz.utils.metadata import local_project_id_override


def run_sandbox_ingest_pipeline(
    params: IngestPipelineParameters, *, skip_build: bool, prompt_before_launch: bool
) -> LaunchedDataflowJob | None:
    """Creates appropriate sandbox datasets, then launches the sandbox pipeline with
    the given parameters and returns the job Dataflow created for it, or None when
    Dataflow refuses the launch.

    Args:
        params: Parameters of the pipeline to launch.
        skip_build: Whether to launch with the last pushed Docker image instead of
            building a new one.
        prompt_before_launch: Whether to ask for confirmation before launching. When
            False, logs any warning and the parameters instead.
    """
    output_sandbox_prefix = params.output_sandbox_prefix
    if not output_sandbox_prefix:
        raise ValueError("Must specify an --output_sandbox_prefix")

    upper_bounds = json.loads(
        params.raw_data_upper_bound_dates_json,
    )
    logging.info(
        "Using raw data watermarks from latest run:\n%s",
        tabulate(
            [(tbl, upper_bounds[tbl]) for tbl in sorted(upper_bounds)],
            headers=["Table", "Raw Data Watermark"],
        ),
    )

    if params.ingest_views_to_run and not params.pre_normalization_only:
        warning = (
            f"⚠️This pipeline will run entity normalization against a limited set of "
            f"ingest views: {params.ingest_views_to_run}. Normalization may crash or "
            f"produce unpredictable results if this set of views was not selected "
            f"carefully. For example, you cannot normalize entities that reference "
            f"staff external_id values without also ingesting the view(s) that produce "
            f"StateStaff. It's generally advised that you pair the "
            f"--ingest_views_to_run argument with --pre_normalization_only."
        )
        if prompt_before_launch:
            prompt_for_confirmation(f"{warning} Are you sure you want to proceed?")
        else:
            logging.warning(warning)

    output_datasets = [
        params.ingest_view_results_output,
        params.pre_normalization_output,
    ]
    if not params.pre_normalization_only:
        output_datasets.append(params.normalized_output)

    params_table = tabulate(
        [
            ("Job Name", params.job_name),
            ("State Code", params.state_code),
            ("Project", params.project),
            ("Output Datasets", output_datasets),
        ],
        headers=["Parameter", "Value"],
        tablefmt="rounded_grid",
    )
    if prompt_before_launch:
        prompt_for_confirmation(
            "\n\nCreating Sandbox Pipeline With Parameters:\n"
            + params_table
            + "\nWould you like to continue?"
        )
    else:
        logging.info("Launching sandbox pipeline with parameters:\n%s", params_table)

    create_or_update_dataflow_sandbox(
        sandbox_dataset_prefix=output_sandbox_prefix,
        pipelines=[IngestPipelineType.ACTIVITY.pipeline_name],
        recreate=True,
        state_code_filter=StateCode(params.state_code),
    )

    return run_sandbox_dataflow_pipeline(params, skip_build)


@requires_google_adc
def main() -> None:
    """Creates sandbox datasets (as appropriate) and launches a sandbox activity
    ingest pipeline as specified by the script args.
    """
    parser = common_sandbox_argument_parser()
    parser.add_argument(
        "--state_code",
        help="The state code that the export should occur for",
        type=StateCode,
        choices=get_existing_direct_ingest_states(),
        required=True,
    )
    parser.add_argument(
        "--unattended",
        action="store_true",
        help="Launch the pipeline without asking for confirmation first.",
    )
    known_args, remaining_args = parser.parse_known_args()
    # Re-add the args the wrapper's argparse consumed above so the pipeline's
    # own argparse (invoked by `parse_from_args` below) can see them too.
    remaining_args += [
        "--state_code",
        known_args.state_code.value,
        *build_extra_pipeline_parameter_args(
            project=known_args.project,
            state_code=known_args.state_code,
            raw_data_source_instance=known_args.raw_data_source_instance,
            ingest_pipeline_type=IngestPipelineType.ACTIVITY,
        ),
    ]

    params = IngestPipelineParameters.parse_from_args(
        remaining_args, sandbox_pipeline=True
    )
    if params.state_code != known_args.state_code.value:
        raise ValueError(
            f"Generated params state_code [{params.state_code}] does not match the "
            f"input state_code [{known_args.state_code.value}]."
        )
    if params.raw_data_source_instance != known_args.raw_data_source_instance.value:
        raise ValueError(
            f"Generated params raw_data_source_instance "
            f"[{params.raw_data_source_instance}] does not match the input "
            f"raw_data_source_instance [{known_args.raw_data_source_instance.value}]."
        )

    with local_project_id_override(params.project):
        job = run_sandbox_ingest_pipeline(
            params,
            skip_build=known_args.skip_build,
            prompt_before_launch=not known_args.unattended,
        )
    if job is None:
        sys.exit(
            f"Dataflow refused to launch sandbox pipeline [{params.job_name}]. See "
            f"the launch response printed above."
        )


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    main()
