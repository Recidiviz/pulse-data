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
"""Calculates every Nevada resident's SB 413 dates and writes the file the Time
Calculation module serves the Nevada resident pages from.

The file holds one document per resident, shaped like usNvResidentDetailSchema
in recidiviz-dashboards (see us_nv_resident_document.py), for example (residents
abridged):

    {
      "lastSyncedDate": "2026-11-25",
      "residents": [
        {"pseudonymizedId": "a1B2c3D4e5F6g7H8", "ndocId": "1001",
         "calculationStatus": "CALCULATED", ...},
        {"pseudonymizedId": "i9J0k1L2m3N4o5P6", "ndocId": "1002",
         "calculationStatus": "CALCULATION_ERROR", ...}
      ]
    }

lastSyncedDate is the date the sentence inputs view was last materialized, not
the date the script ran. Each calculated resident's sb413CalculatedDate is the
date the script ran.

The file holds Nevada residents' names and NDOC IDs, so the script creates it
readable only by you. Write it outside every git checkout, upload it as the Time Calculation module's runbook in
recidiviz-dashboards describes, and delete any local copies afterwards with
iShredder per our security policy, found at go/local-pii-deletion.

Example usage:

    uv run python -m recidiviz.tools.time_calculation.us_nv.write_residents \
        --project-id recidiviz-staging \
        --output-path ~/us_nv_residents.json

Pass --sandbox-dataset-prefix to read the sentence inputs view from a sandbox.
"""
import argparse
import collections
import datetime
import json
import logging
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

from recidiviz.big_query.big_query_client import BigQueryClientImpl
from recidiviz.sentence_calculator.engine.calculator import calculate_sentences
from recidiviz.tools.eomis.private_output import write_private
from recidiviz.tools.time_calculation.us_nv.read_us_nv_resident_inputs import (
    US_NV_TIME_ZONE,
    read_us_nv_resident_inputs,
    sentence_inputs_materialized_date,
)
from recidiviz.tools.time_calculation.us_nv.us_nv_resident_document import (
    build_calculated_us_nv_resident_document,
    build_calculation_error_us_nv_resident_document,
)
from recidiviz.tools.time_calculation.us_nv.us_nv_resident_inputs import (
    UsNvResidentInputs,
)
from recidiviz.utils.environment import GCP_PROJECT_PRODUCTION, GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

# Part of the error git rev-parse prints for a directory outside every checkout.
_NOT_A_GIT_CHECKOUT_ERROR = "not a git repository"


def build_us_nv_residents_file(
    *,
    residents: list[UsNvResidentInputs],
    last_synced_date: datetime.date,
    calculated_date: datetime.date,
) -> dict[str, Any]:
    """Returns the residents file's contents: last_synced_date, the day the
    sentence data was last synced, and each resident's page document,
    calculated under SB 413 on calculated_date as of last_synced_date."""
    return {
        "lastSyncedDate": last_synced_date.isoformat(),
        "residents": [
            _build_document(
                resident=resident,
                last_synced_date=last_synced_date,
                calculated_date=calculated_date,
            )
            for resident in residents
        ],
    }


def _build_document(
    *,
    resident: UsNvResidentInputs,
    last_synced_date: datetime.date,
    calculated_date: datetime.date,
) -> dict[str, Any]:
    try:
        result = calculate_sentences(
            resident.build_calculation_input(last_synced_date=last_synced_date),
            release_day_calendar=None,
        )
        return build_calculated_us_nv_resident_document(
            resident=resident, result=result, calculated_date=calculated_date
        )
    except ValueError as e:
        # The calculator and build_calculation_input raise a ValueError for
        # sentence data they can't calculate from, such as a sentence with no
        # max term. The document builder raises one for data the page can't show,
        # such as a calculator result with no longest path through the sentences.
        # Either way, the resident's page shows the error instead of dates, and
        # the run goes on.
        return build_calculation_error_us_nv_resident_document(
            resident=resident, calculation_error=e
        )


def _parse_arguments(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", maxsplit=1)[0])
    parser.add_argument(
        "--project-id",
        choices=[GCP_PROJECT_STAGING, GCP_PROJECT_PRODUCTION],
        required=True,
        help="The project to read the sentence inputs and person tables from.",
    )
    parser.add_argument(
        "--output-path",
        required=True,
        help="Where to write the residents file. Must be outside every git checkout.",
    )
    parser.add_argument(
        "--sandbox-dataset-prefix",
        help="Read the sentence inputs view from the sandbox with this prefix. The "
        "person tables are still read from --project-id.",
    )
    return parser.parse_args(argv)


def _git_checkout_containing(path: str) -> str | None:
    """Returns the root of the git checkout containing path's directory, after
    following symlinks, or None when it isn't in one.

    Raises a ValueError when git fails for any other reason, such as refusing a
    checkout another user owns, so a git error never lets the file be written
    inside a checkout.
    """
    directory = os.path.dirname(os.path.realpath(os.path.expanduser(path)))
    if not os.path.isdir(directory):
        raise ValueError(f"Output directory [{directory}] does not exist.")
    # The command is fixed and runs without a shell; directory is one argument.
    completed = subprocess.run(  # nosec B603, B607
        ["git", "-C", directory, "rev-parse", "--show-toplevel"],
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode == 0:
        return completed.stdout.strip()
    if _NOT_A_GIT_CHECKOUT_ERROR in completed.stderr:
        return None
    raise ValueError(
        f"Couldn't tell whether output directory [{directory}] is inside a git "
        f"checkout. git rev-parse exited with [{completed.returncode}]: "
        f"[{completed.stderr.strip()}]. Fix the git error, or write the file to "
        f"a directory outside every checkout."
    )


def main(argv: list[str]) -> None:
    """Writes the residents file and logs counts by calculation status. Logs no
    resident's details, since they would end up in terminal history."""
    args = _parse_arguments(argv)
    output_path = os.path.abspath(os.path.expanduser(args.output_path))
    if checkout := _git_checkout_containing(output_path):
        sys.exit(
            f"Output path [{output_path}] is inside the git checkout [{checkout}]. "
            f"The file holds Nevada residents' names and IDs, so write it outside "
            f"every checkout."
        )

    with local_project_id_override(args.project_id):
        bq_client = BigQueryClientImpl(project_id=args.project_id)
        # Read before the query, so a view rematerialized in between makes
        # lastSyncedDate older than the data rather than newer.
        # TODO(NV-163): Confirm the day the view was rematerialized is close enough
        # to how fresh NDOC's data is, or read a date that tracks NDOC's exports.
        last_synced_date = sentence_inputs_materialized_date(
            bq_client=bq_client, sandbox_dataset_prefix=args.sandbox_dataset_prefix
        )
        residents = read_us_nv_resident_inputs(
            bq_client=bq_client, sandbox_dataset_prefix=args.sandbox_dataset_prefix
        )
    logging.info("Calculating dates for %s residents.", len(residents))
    residents_file = build_us_nv_residents_file(
        residents=residents,
        last_synced_date=last_synced_date,
        calculated_date=datetime.datetime.now(US_NV_TIME_ZONE).date(),
    )

    write_private(
        Path(output_path),
        json.dumps(residents_file, separators=(",", ":")),
        what="the Nevada residents file",
        next_step="Delete local copies with iShredder per go/local-pii-deletion.",
    )

    status_counts = collections.Counter(
        document["calculationStatus"] for document in residents_file["residents"]
    )
    logging.info(
        "Wrote %s residents with sentence data last synced on %s to [%s]: %s.",
        len(residents_file["residents"]),
        residents_file["lastSyncedDate"],
        output_path,
        ", ".join(f"{n} {status}" for status, n in sorted(status_counts.items())),
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    main(sys.argv[1:])
