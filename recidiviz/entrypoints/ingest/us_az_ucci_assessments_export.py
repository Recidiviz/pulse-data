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
"""Entrypoint that pulls every ORAS Community Supervision Tool (CST) assessment from the
University of Cincinnati Corrections Institute (UCCI) Risk Assessment API and uploads
them to GCS as one US_AZ UCCI_ORAS_assessments raw data file, one row per assessment.

Runs as the us-az-export-ucci-assessments-to-gcs Cloud Run job in the
recidiviz-ingest-us-az project, started daily by Cloud Scheduler. The file goes to that
project's raw files bucket, named with the job's start time as its update_datetime, and
the bucket replicates to the US_AZ ingest buckets in staging and production.

Usage:
    python -m recidiviz.entrypoints.ingest.us_az_ucci_assessments_export \
        [--destination-bucket raw-files-bucket] [--dry-run True]

With --dry-run True, the job calls the API and builds every row, but does not upload
anything.

If some CST assessments cannot be turned into rows, the job uploads the rows it built
and then fails, naming those assessments, so the failure alerts without holding back the
rest of the file. Because the file is a full snapshot, those assessments are missing
from it until the error is fixed. If no assessment can be turned into a row, the job
fails without uploading, so an empty snapshot never replaces the previous one.

To run it locally, put the UCCI client id and client secret in
recidiviz/local/gsm/us_az_ucci_client_id and recidiviz/local/gsm/us_az_ucci_client_secret
(gitignored) and set IS_DEV=true, so that get_secret reads them from there instead of
Secret Manager.
"""
import argparse
import csv
import datetime
import logging

from recidiviz.cloud_storage.gcs_file_system import GCSFileSystem
from recidiviz.cloud_storage.gcsfs_factory import GcsfsFactory
from recidiviz.cloud_storage.gcsfs_path import GcsfsBucketPath, GcsfsFilePath
from recidiviz.common.constants.states import StateCode
from recidiviz.entrypoints.entrypoint_interface import EntrypointInterface
from recidiviz.ingest.direct.gcs.direct_ingest_gcs_file_system import (
    to_normalized_unprocessed_raw_file_name,
)
from recidiviz.ingest.direct.raw_data.raw_file_configs import (
    DirectIngestRawFileConfig,
    DirectIngestRegionRawFileConfig,
)
from recidiviz.ingest.direct.regions.us_az.ucci.ucci_api_client import UcciApiClient
from recidiviz.ingest.direct.regions.us_az.ucci.ucci_cst_assessment_row_builder import (
    UCCI_ORAS_ASSESSMENTS_FILE_TAG,
    UcciCstAssessmentRowBuilder,
    build_cst_assessment_rows,
)
from recidiviz.utils.params import str_to_bool

US_AZ_INGEST_PROJECT_ID = "recidiviz-ingest-us-az"
# The isolated-direct-ingest-bucket-with-replication Terraform component names this
# bucket after the project.
US_AZ_RAW_FILES_BUCKET = "recidiviz-ingest-us-az-raw-files"


def upload_rows_to_gcs(
    *,
    fs: GCSFileSystem,
    rows: list[dict[str, str]],
    raw_file_config: DirectIngestRawFileConfig,
    destination_bucket: GcsfsBucketPath,
    update_datetime: datetime.datetime,
) -> GcsfsFilePath:
    """Writes rows as a raw data file in destination_bucket, in the encoding,
    separator, line terminator, and quoting that raw_file_config says the file uses.
    Returns the file's path."""
    destination_path = GcsfsFilePath.from_directory_and_file_name(
        destination_bucket,
        to_normalized_unprocessed_raw_file_name(
            file_name=raw_file_config.file_tag, dt=update_datetime
        ),
    )
    with fs.open(
        destination_path,
        mode="w",
        encoding=raw_file_config.encoding,
        verifiable=False,
    ) as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[c.name for c in raw_file_config.current_columns],
            delimiter=raw_file_config.separator,
            lineterminator=raw_file_config.line_terminator,
            quoting=raw_file_config.quoting_mode,
        )
        writer.writeheader()
        writer.writerows(rows)
    return destination_path


class UsAzUcciAssessmentsExport(EntrypointInterface):
    """Entrypoint that pulls every ORAS CST assessment from the UCCI Risk Assessment
    API and uploads them to GCS as one US_AZ UCCI_ORAS_assessments raw data file."""

    @staticmethod
    def get_parser() -> argparse.ArgumentParser:
        parser = argparse.ArgumentParser(
            description="Export UCCI ORAS CST assessments to GCS"
        )
        parser.add_argument(
            "--destination-bucket",
            type=str,
            default=US_AZ_RAW_FILES_BUCKET,
            help="GCS bucket to upload the raw file to.",
        )
        parser.add_argument(
            "--dry-run",
            default=True,
            type=str_to_bool,
            help="Calls the API and builds the rows, but does not upload them.",
        )
        return parser

    @staticmethod
    def run_entrypoint(*, args: argparse.Namespace) -> None:
        """Builds a row for every CST assessment in UCCI and, unless args.dry_run is
        set, uploads them to args.destination_bucket."""
        update_datetime = datetime.datetime.now(tz=datetime.UTC)
        raw_file_config = DirectIngestRegionRawFileConfig(
            region_code=StateCode.US_AZ.value
        ).raw_file_configs[UCCI_ORAS_ASSESSMENTS_FILE_TAG]
        column_names = [c.name for c in raw_file_config.current_columns]
        rows, failed_assessment_ids = build_cst_assessment_rows(
            client=UcciApiClient.from_secrets(project_id=US_AZ_INGEST_PROJECT_ID),
            row_builder=UcciCstAssessmentRowBuilder(column_names=column_names),
        )
        if failed_assessment_ids and not rows:
            raise ValueError(
                f"Could not build a row for any of the [{len(failed_assessment_ids)}] "
                f"CST assessments in UCCI, so nothing was uploaded. See the error "
                f"logged for each assessment in this execution's logs."
            )
        if args.dry_run:
            logging.info("Skipping upload of [%s] rows", len(rows))
        else:
            destination_path = upload_rows_to_gcs(
                fs=GcsfsFactory.build(),
                rows=rows,
                raw_file_config=raw_file_config,
                destination_bucket=GcsfsBucketPath(args.destination_bucket),
                update_datetime=update_datetime,
            )
            logging.info(
                "Uploaded [%s] rows to [%s]", len(rows), destination_path.uri()
            )
        if failed_assessment_ids:
            raise ValueError(
                f"Could not build rows for CST assessments {failed_assessment_ids}, "
                f"so the uploaded file leaves them out. See the error logged for each "
                f"assessment in this execution's logs."
            )


if __name__ == "__main__":
    entrypoint_args = UsAzUcciAssessmentsExport.get_parser().parse_args()
    log_prefix = "[DRY RUN] " if entrypoint_args.dry_run else ""
    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)s - %(levelname)s - {log_prefix}%(message)s",
    )
    UsAzUcciAssessmentsExport.run_entrypoint(args=entrypoint_args)
