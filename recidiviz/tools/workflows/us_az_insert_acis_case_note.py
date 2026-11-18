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
"""Runs the US_AZ case note writeback against ACIS Training from a laptop, without
the case triage backend. It uses UsAzContactNoteWritebackExecutor, so the note,
the author line, and every ACIS request match what the backend sends.

By default this is a dry run: it logs in, finds the person, opens the Add Case Note
page, fills in the form, and logs out without clicking Save, so nothing is written.
Pass --save to save the note. The ACIS and portal credentials come from Secret
Manager in --project_id.

Example usage:
    uv run python -m recidiviz.tools.workflows.us_az_insert_acis_case_note \\
        --adc_number 1234567 \\
        --contact_codes "Face to Face" Residence \\
        --note_type "Field Visit" \\
        --note_body "Test note from Recidiviz." \\
        --author_given_names Jane \\
        --author_surname Smith
"""
import argparse
import datetime
import logging

from recidiviz.case_triage.workflows.writeback.us_az_contact_note import (
    UsAzCaseNoteType,
    UsAzContactCode,
    UsAzContactNoteRequestData,
    UsAzContactNoteWritebackExecutor,
)
from recidiviz.utils.metadata import local_project_id_override

# The executor never reads staff_id. The request model requires one, and in the
# backend it holds the caller's AZ staff ID.
_TOOL_STAFF_ID = "RECIDIVIZ_LOCAL_TOOL"


def _parse_arguments() -> argparse.Namespace:
    """Returns the parsed command-line arguments."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--project_id",
        choices=["recidiviz-staging", "recidiviz-123"],
        default="recidiviz-staging",
        help="Project whose Secret Manager holds the ACIS and portal credentials.",
    )
    parser.add_argument(
        "--adc_number",
        required=True,
        help="ADC number of a person who exists in ACIS Training.",
    )
    parser.add_argument(
        "--contact_codes",
        nargs="+",
        required=True,
        choices=[code.value for code in UsAzContactCode],
        help="Contact code labels as ACIS shows them.",
    )
    parser.add_argument(
        "--note_type",
        required=True,
        choices=[note_type.value for note_type in UsAzCaseNoteType],
        help="Note type label as ACIS shows it.",
    )
    parser.add_argument("--note_body", required=True)
    parser.add_argument(
        "--author_given_names",
        default="",
        help="Given names for the author line. Leave out for an unnamed line.",
    )
    parser.add_argument(
        "--author_surname",
        default="",
        help="Surname for the author line. Leave out for an unnamed line.",
    )
    parser.add_argument(
        "--save",
        action="store_true",
        help="Save the note in ACIS Training. Without this, nothing is written.",
    )
    return parser.parse_args()


def main() -> None:
    """Checks or saves one case note in ACIS Training, as the arguments direct."""
    args = _parse_arguments()
    request = UsAzContactNoteRequestData(
        person_external_id=args.adc_number,
        person_external_id_type="US_AZ_ADC_NUMBER",
        staff_id=_TOOL_STAFF_ID,
        staff_id_type="US_AZ_PERSON_ID",
        contact_note_date_time=datetime.datetime.now(),
        contact_codes=[UsAzContactCode(code) for code in args.contact_codes],
        note_type=UsAzCaseNoteType(args.note_type),
        note_body=args.note_body,
    ).with_author_name(
        is_recidiviz_user=False,
        given_names=args.author_given_names,
        surname=args.author_surname,
    )
    executor = UsAzContactNoteWritebackExecutor(request)

    with local_project_id_override(args.project_id):
        if args.save:
            executor.execute()
            logging.info("Saved the case note in ACIS Training.")
            return
        executor.check()
        logging.info(
            "Dry run passed: ACIS Training accepted every step up to Save, and "
            "nothing was written. Pass --save to save the note."
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
