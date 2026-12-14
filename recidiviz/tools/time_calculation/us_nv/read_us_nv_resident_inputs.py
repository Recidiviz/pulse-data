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
"""Reads every Nevada resident's identifying fields and sentence rows from
BigQuery.

For example, a resident with two sentences, one consecutive to the other, comes
back from the query as two rows (some columns abridged):

    person_id,ndoc_id,surname,booking_number,sentence_id,parent_sentence_ids
    123,45678,DOE,9012,501,[]
    123,45678,DOE,9012,502,[501]

and build_us_nv_resident_inputs turns them into one UsNvResidentInputs with two
sentence rows.
"""
import collections
import datetime
import logging
from typing import Any
from zoneinfo import ZoneInfo

from recidiviz.big_query.address_overrides import BigQueryAddressOverrides
from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_client import BigQueryClient
from recidiviz.calculator.query.bq_utils import get_pseudonymized_id_query_str
from recidiviz.calculator.query.state.views.sentence_calculator_inputs.sentence_inputs import (
    SENTENCE_INPUTS_VIEW_BUILDER,
)
from recidiviz.common.constants.state.external_id_types import (
    US_NV_OFFENDERID,
    US_NV_OFFENDERIDDISPLAY,
)
from recidiviz.common.constants.state.state_sentence import StateSentenceStatus
from recidiviz.sentence_calculator.models.inputs import SentenceType, Term
from recidiviz.sentence_calculator.models.state_inputs.inputs_nv import (
    NevadaOffenseCategory,
)
from recidiviz.tools.time_calculation.us_nv.us_nv_resident_inputs import (
    UsNvResidentInputs,
    UsNvSentenceInputRow,
)
from recidiviz.utils.string_formatting import fix_indent

# Nevada's time zone. The residents file's dates are days in this zone, not UTC or the
# local clock of whoever runs the script, because an evening in Nevada is already the
# next day in UTC.
US_NV_TIME_ZONE = ZoneInfo("America/Los_Angeles")

SENTENCE_INPUTS_ADDRESS = SENTENCE_INPUTS_VIEW_BUILDER.table_for_query

_PERSON_ID_COLUMN = "person_id"
_NDOC_ID_COLUMN = "ndoc_id"
_HAS_DISPLAY_ID_COLUMN = "has_display_id"
_PSEUDONYMIZED_ID_COLUMN = "pseudonymized_id"
_GIVEN_NAMES_COLUMN = "given_names"
_SURNAME_COLUMN = "surname"
_BOOKING_NUMBER_COLUMN = "booking_number"
_SENTENCE_ID_COLUMN = "sentence_id"
_STATUS_COLUMN = "status"
_IS_AGGREGATE_COLUMN = "is_aggregate"
_AGGREGATE_SENTENCE_ID_COLUMN = "aggregate_sentence_id"
_OFFENSE_CATEGORY_COLUMN = "offense_category"
_OFFENSE_GROUPS_COLUMN = "offense_groups"
_OFFENSE_DESCRIPTION_COLUMN = "offense_description"
_OSM_RETRO_DATE_COLUMN = "osm_retro_date"
_OSM_PAROLE_ELIGIBILITY_DATE_COLUMN = "osm_parole_eligibility_date"
_OSM_PROJECTED_EXPIRATION_DATE_COLUMN = "osm_projected_expiration_date"
_OSM_MANDATORY_PAROLE_RELEASE_DATE_COLUMN = "osm_mandatory_parole_release_date"
_OSM_BOTTOM_PAROLE_ELIGIBILITY_DATE_COLUMN = "osm_bottom_parole_eligibility_date"
_CASE_NUMBER_COLUMN = "case_number"
_OFFENDER_CASE_ID_COLUMN = "offender_case_id"


def sentence_inputs_address(*, sandbox_dataset_prefix: str | None) -> BigQueryAddress:
    """Returns the address of the sentence inputs view, in the sandbox with
    sandbox_dataset_prefix when one is given."""
    if sandbox_dataset_prefix is None:
        return SENTENCE_INPUTS_ADDRESS
    return BigQueryAddress(
        dataset_id=BigQueryAddressOverrides.format_sandbox_dataset(
            sandbox_dataset_prefix, SENTENCE_INPUTS_ADDRESS.dataset_id
        ),
        table_id=SENTENCE_INPUTS_ADDRESS.table_id,
    )


def us_nv_resident_inputs_query(
    *, project_id: str, sandbox_dataset_prefix: str | None
) -> str:
    """Returns a query with one row per Nevada sentence in the sentence inputs
    view, alongside its resident's identifying fields.

    Only the sentence inputs view is read from the sandbox, since a sandbox
    usually holds just the views being changed. The person, sentence length,
    and charge tables are read from project_id itself.

    The resident's NDOC ID is their US_NV_OFFENDERIDDISPLAY, the ID NDOC
    staff see and use. A person without one, for example because the ingest
    pipeline has not run since US_NV_OFFENDERIDDISPLAY was added, gets their
    US_NV_OFFENDERID instead, and has_display_id is FALSE. The pseudonymized ID is built the way
    workflows_views.resident_record builds it, from the person's
    US_NV_OFFENDERID, which never changes for a person.

    OSM's PED, PEXD, and MPR for a sentence come from its latest row in
    normalized_state.state_sentence_length, which holds the dates NDOC's
    system calculated most recently. Its RETRO date, BPED, case number, and case
    ID come from the sentence inputs view's state_specific_inputs.
    StateSentenceLength has no field for the BPED.

    A sentence's offense description is the description of its own charge in
    sentence_sessions.sentences_and_charges_materialized, which ingest takes
    from NDOC's offenses.LONGDESCRIPTION.
    """
    inputs_address = sentence_inputs_address(
        sandbox_dataset_prefix=sandbox_dataset_prefix
    ).to_project_specific_address(project_id)
    pseudonymized_id = get_pseudonymized_id_query_str(
        "person.state_code || external_id.external_id || salt.value"
    )
    query = f"""
SELECT
    inputs.person_id AS {_PERSON_ID_COLUMN},
    person_info.{_NDOC_ID_COLUMN},
    person_info.{_HAS_DISPLAY_ID_COLUMN},
    person_info.{_PSEUDONYMIZED_ID_COLUMN},
    person_info.{_GIVEN_NAMES_COLUMN},
    person_info.{_SURNAME_COLUMN},
    inputs.sentence_cycle_external_id AS {_BOOKING_NUMBER_COLUMN},
    inputs.{_SENTENCE_ID_COLUMN},
    inputs.sentence_external_id,
    JSON_VALUE(
        inputs.state_specific_inputs, '$.case_number'
    ) AS {_CASE_NUMBER_COLUMN},
    JSON_VALUE(
        inputs.state_specific_inputs, '$.offender_case_id'
    ) AS {_OFFENDER_CASE_ID_COLUMN},
    inputs.{_STATUS_COLUMN},
    inputs.sentence_type,
    inputs.imposed_date,
    inputs.start_date_before_jail_credit,
    inputs.serving_end_date_exclusive,
    inputs.parent_sentence_ids,
    inputs.initial_time_served_days,
    inputs.min_term_years,
    inputs.min_term_months,
    inputs.min_term_days,
    inputs.max_term_years,
    inputs.max_term_months,
    inputs.max_term_days,
    inputs.statute,
    inputs.offense_date,
    IFNULL(
        JSON_VALUE(inputs.state_specific_inputs, '$.is_aggregate') = 'true', FALSE
    ) AS {_IS_AGGREGATE_COLUMN},
    CAST(
        JSON_VALUE(inputs.state_specific_inputs, '$.aggregate_sentence_id') AS INT64
    ) AS {_AGGREGATE_SENTENCE_ID_COLUMN},
    JSON_VALUE(
        inputs.state_specific_inputs, '$.offense_category'
    ) AS {_OFFENSE_CATEGORY_COLUMN},
    JSON_VALUE_ARRAY(
        inputs.state_specific_inputs, '$.offense_groups'
    ) AS {_OFFENSE_GROUPS_COLUMN},
    own_charge.{_OFFENSE_DESCRIPTION_COLUMN},
    CAST(
        JSON_VALUE(inputs.state_specific_inputs, '$.retro_date') AS DATE
    ) AS {_OSM_RETRO_DATE_COLUMN},
    osm_dates.{_OSM_PAROLE_ELIGIBILITY_DATE_COLUMN},
    osm_dates.{_OSM_PROJECTED_EXPIRATION_DATE_COLUMN},
    osm_dates.{_OSM_MANDATORY_PAROLE_RELEASE_DATE_COLUMN},
    CAST(
        JSON_VALUE(inputs.state_specific_inputs, '$.bottom_parole_eligibility_date')
            AS DATE
    ) AS {_OSM_BOTTOM_PAROLE_ELIGIBILITY_DATE_COLUMN},
FROM {inputs_address.format_address_for_query()} inputs
LEFT JOIN (
    SELECT
        person.person_id,
        IF(
            display_external_id.person_id IS NULL,
            external_id.external_id,
            display_external_id.external_id
        ) AS {_NDOC_ID_COLUMN},
        display_external_id.person_id IS NOT NULL AS {_HAS_DISPLAY_ID_COLUMN},
{fix_indent(pseudonymized_id, indent_level=8)} AS {_PSEUDONYMIZED_ID_COLUMN},
        JSON_VALUE(person.full_name, '$.given_names') AS {_GIVEN_NAMES_COLUMN},
        JSON_VALUE(person.full_name, '$.surname') AS {_SURNAME_COLUMN},
    FROM `{project_id}.normalized_state.state_person` person
    JOIN `{project_id}.normalized_state.state_person_external_id` external_id
        ON external_id.state_code = person.state_code
        AND external_id.person_id = person.person_id
        AND external_id.id_type = '{US_NV_OFFENDERID}'
    LEFT JOIN `{project_id}.normalized_state.state_person_external_id`
        display_external_id
        ON display_external_id.state_code = person.state_code
        AND display_external_id.person_id = person.person_id
        AND display_external_id.id_type = '{US_NV_OFFENDERIDDISPLAY}'
    JOIN `{project_id}.static_reference_tables.workflows_keys` salt
        ON salt.key = 'resident_record_salt'
    WHERE person.state_code = 'US_NV'
) person_info
USING (person_id)
LEFT JOIN (
    SELECT
        sentence_id,
        parole_eligibility_date_external AS {_OSM_PAROLE_ELIGIBILITY_DATE_COLUMN},
        projected_completion_date_min_external
            AS {_OSM_PROJECTED_EXPIRATION_DATE_COLUMN},
        projected_parole_release_date_external
            AS {_OSM_MANDATORY_PAROLE_RELEASE_DATE_COLUMN},
    FROM `{project_id}.normalized_state.state_sentence_length`
    WHERE state_code = 'US_NV'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY sentence_id ORDER BY length_update_datetime DESC
    ) = 1
) osm_dates
USING (sentence_id)
LEFT JOIN (
    SELECT
        sentence_id,
        description AS {_OFFENSE_DESCRIPTION_COLUMN},
    FROM `{project_id}.sentence_sessions.sentences_and_charges_materialized`
    -- The view has a row per sentence and charge. NDOC exports one charge with
    -- each sentence, under the sentence's external ID, and normalization also
    -- links an aggregate to the charges of the sentences it combines. This keeps
    -- the one row for the sentence's own charge.
    WHERE state_code = 'US_NV'
        AND charge_external_id = sentence_external_id
) own_charge
USING (sentence_id)
WHERE inputs.state_code = 'US_NV'
"""
    return fix_indent(query, indent_level=0)


def read_us_nv_resident_inputs(
    *, bq_client: BigQueryClient, sandbox_dataset_prefix: str | None
) -> list[UsNvResidentInputs]:
    """Returns every Nevada resident in the sentence inputs view with their
    sentence rows, ordered by person_id.

    Raises a ValueError when the query returns rows but every resident is left
    out, since that comes from a problem with the whole query rather than with
    each resident's rows.
    """
    query_job = bq_client.run_query_async(
        query_str=us_nv_resident_inputs_query(
            project_id=bq_client.project_id,
            sandbox_dataset_prefix=sandbox_dataset_prefix,
        ),
        use_query_cache=False,
    )
    query_rows = [dict(row.items()) for row in query_job]
    residents = build_us_nv_resident_inputs(query_rows)
    if query_rows and not residents:
        raise ValueError(
            f"The query returned [{len(query_rows)}] sentence rows, but every "
            f"resident was left out. Read the warning above for why. If every "
            f"resident has no {US_NV_OFFENDERID} or more than one "
            f"pseudonymized_id, "
            f"check that {bq_client.project_id}.static_reference_tables."
            f"workflows_keys has exactly one row with key resident_record_salt."
        )
    return residents


def sentence_inputs_materialized_date(
    *, bq_client: BigQueryClient, sandbox_dataset_prefix: str | None
) -> datetime.date:
    """Returns the date, in Nevada's time zone, the sentence inputs view was last
    materialized, which is the date of the sentence data the residents' dates come
    from."""
    table = bq_client.get_table(
        sentence_inputs_address(sandbox_dataset_prefix=sandbox_dataset_prefix)
    )
    if table.modified is None:
        raise ValueError(
            f"Table [{table.full_table_id}] has no last modified time. Check that "
            f"the view is materialized."
        )
    return table.modified.astimezone(US_NV_TIME_ZONE).date()


class UnreadableResidentError(ValueError):
    """Raised when a resident's rows can't make a resident page."""


def build_us_nv_resident_inputs(
    query_rows: list[dict[str, Any]],
) -> list[UsNvResidentInputs]:
    """Returns one UsNvResidentInputs per person in query_rows, the rows of
    us_nv_resident_inputs_query, ordered by person_id.

    Leaves out each resident whose rows can't make a resident page: rows missing
    a value the page needs, a value that doesn't parse or fails validation, rows
    that disagree on a resident field, two rows for the same sentence, or an
    aggregate the page can't show. One resident's bad rows don't stop the others.
    A single warning counts the residents left out and gives each one's person_id
    and reason. Another warning gives the person_id of each resident whose NDOC ID
    is their US_NV_OFFENDERID because they have no US_NV_OFFENDERIDDISPLAY.
    """
    rows_by_person_id: dict[int, list[dict[str, Any]]] = {}
    for row in query_rows:
        rows_by_person_id.setdefault(row[_PERSON_ID_COLUMN], []).append(row)
    person_ids_without_display_id = [
        person_id
        for person_id, rows in sorted(rows_by_person_id.items())
        if rows[0][_HAS_DISPLAY_ID_COLUMN] is False
    ]
    if person_ids_without_display_id:
        logging.warning(
            "%d of %d residents have no %s, so their NDOC ID is their %s. If this "
            "is most residents, run the US_NV ingest pipeline. person_ids: %s",
            len(person_ids_without_display_id),
            len(rows_by_person_id),
            US_NV_OFFENDERIDDISPLAY,
            US_NV_OFFENDERID,
            person_ids_without_display_id,
        )
    residents = []
    left_out_errors = []
    for person_id, rows in sorted(rows_by_person_id.items()):
        try:
            residents.append(_build_resident(person_id=person_id, rows=rows))
        except UnreadableResidentError as e:
            left_out_errors.append(e)
    if left_out_errors:
        logging.warning(
            "Left out %d of %d residents, whose rows can't make a resident page:\n%s",
            len(left_out_errors),
            len(rows_by_person_id),
            "\n".join(f"  {e}" for e in left_out_errors),
        )
    return residents


def _build_resident(
    *, person_id: int, rows: list[dict[str, Any]]
) -> UsNvResidentInputs:
    """Returns the resident built from their rows. Raises an
    UnreadableResidentError when the rows can't make a resident page."""
    resident_columns = [
        _NDOC_ID_COLUMN,
        _PSEUDONYMIZED_ID_COLUMN,
        _GIVEN_NAMES_COLUMN,
        _SURNAME_COLUMN,
        _BOOKING_NUMBER_COLUMN,
    ]
    resident_values = {
        column: {row[column] for row in rows} for column in resident_columns
    }
    for column, values in resident_values.items():
        if len(values) > 1:
            raise UnreadableResidentError(
                f"Person [{person_id}] has {len(values)} different values of "
                f"[{column}]. Expected one, since every sentence in the sentence "
                f"inputs view is from the person's current stay in custody."
            )
    if None in resident_values[_NDOC_ID_COLUMN]:
        raise UnreadableResidentError(
            f"Person [{person_id}] has no {US_NV_OFFENDERID} in "
            f"normalized_state.state_person_external_id."
        )
    # The page shows every sentence's status and the booking number, and
    # identifies each sentence by its ID.
    for column in [_BOOKING_NUMBER_COLUMN, _SENTENCE_ID_COLUMN, _STATUS_COLUMN]:
        if any(row[column] is None for row in rows):
            raise UnreadableResidentError(
                f"Person [{person_id}] has a sentence row with no [{column}]."
            )
    sentence_ids = [row[_SENTENCE_ID_COLUMN] for row in rows]
    if len(set(sentence_ids)) < len(sentence_ids):
        raise UnreadableResidentError(
            f"Person [{person_id}] has more than one row for the same sentence."
        )
    _raise_if_aggregates_unreadable(person_id=person_id, rows=rows)
    sentence_rows = []
    for row in rows:
        try:
            sentence_rows.append(_build_sentence_row(row))
        except (ValueError, TypeError) as e:
            # A string that isn't a member of its enum, such as an unknown
            # status, or a value the row's validators reject, such as negative
            # jail credit.
            raise UnreadableResidentError(
                f"Person [{person_id}] has a row for sentence "
                f"[{row[_SENTENCE_ID_COLUMN]}] that can't be read: {e}"
            ) from e
    try:
        return UsNvResidentInputs(
            person_id=person_id,
            ndoc_id=rows[0][_NDOC_ID_COLUMN],
            pseudonymized_id=rows[0][_PSEUDONYMIZED_ID_COLUMN],
            given_names=rows[0][_GIVEN_NAMES_COLUMN] or "",
            surname=rows[0][_SURNAME_COLUMN] or "",
            booking_number=rows[0][_BOOKING_NUMBER_COLUMN],
            sentence_rows=sorted(sentence_rows, key=lambda r: r.sentence_id),
        )
    except (ValueError, TypeError) as e:
        # A resident field the validators reject, such as an empty booking
        # number. The message leaves out the error's text, which can hold the
        # resident's name or NDOC ID.
        raise UnreadableResidentError(
            f"Person [{person_id}] has a resident field that fails validation "
            f"with a [{type(e).__name__}]."
        ) from e


def _raise_if_aggregates_unreadable(
    *, person_id: int, rows: list[dict[str, Any]]
) -> None:
    """Raises an UnreadableResidentError when the page can't show one of the
    resident's aggregates. The page names an aggregate by the numbers of the
    sentences inside it, as in (#2 + #3), so every aggregate needs a row and at
    least two sentences inside it, and none can be inside another aggregate."""
    aggregate_ids = {
        row[_SENTENCE_ID_COLUMN] for row in rows if row[_IS_AGGREGATE_COLUMN]
    }
    for row in rows:
        aggregate_id = row[_AGGREGATE_SENTENCE_ID_COLUMN]
        if aggregate_id is None:
            continue
        if row[_IS_AGGREGATE_COLUMN]:
            raise UnreadableResidentError(
                f"Person [{person_id}] has aggregate [{row[_SENTENCE_ID_COLUMN]}] "
                f"inside another aggregate [{aggregate_id}]."
            )
        if aggregate_id not in aggregate_ids:
            raise UnreadableResidentError(
                f"Person [{person_id}] has sentence [{row[_SENTENCE_ID_COLUMN]}] "
                f"inside aggregate [{aggregate_id}], which has no row."
            )
    sentence_counts_by_aggregate_id = collections.Counter(
        row[_AGGREGATE_SENTENCE_ID_COLUMN] for row in rows
    )
    for aggregate_id in sorted(aggregate_ids):
        if sentence_counts_by_aggregate_id[aggregate_id] < 2:
            raise UnreadableResidentError(
                f"Person [{person_id}] has aggregate [{aggregate_id}] with "
                f"{sentence_counts_by_aggregate_id[aggregate_id]} sentences inside "
                f"it. Expected at least 2."
            )


def _offense_category(value: str) -> NevadaOffenseCategory:
    """Returns the offense category for the view's offense_category value, or
    UNKNOWN for a value NevadaOffenseCategory has no member for, so the resident
    stays in the file."""
    try:
        return NevadaOffenseCategory(value)
    except ValueError:
        # A category NevadaOffenseCategory has no member for, such as NDOC's
        # category F.
        # TODO(NV-136): Read category F as what NDOC says it means.
        return NevadaOffenseCategory.UNKNOWN


def _build_sentence_row(row: dict[str, Any]) -> UsNvSentenceInputRow:
    """Returns the sentence input row for one row of the query. Raises a
    ValueError or TypeError for a value the row can't hold."""
    return UsNvSentenceInputRow(
        sentence_id=row[_SENTENCE_ID_COLUMN],
        sentence_external_id=row["sentence_external_id"],
        case_number=row[_CASE_NUMBER_COLUMN],
        offender_case_id=row[_OFFENDER_CASE_ID_COLUMN],
        status=StateSentenceStatus(row[_STATUS_COLUMN]),
        sentence_type=(
            SentenceType(row["sentence_type"]) if row["sentence_type"] else None
        ),
        imposed_date=row["imposed_date"],
        start_date_before_jail_credit=row["start_date_before_jail_credit"],
        actual_end_date_exclusive=row["serving_end_date_exclusive"],
        parent_sentence_ids=list(row["parent_sentence_ids"]),
        jail_credit_days=row["initial_time_served_days"] or 0,
        # The view leaves a term's parts null when NDOC has no term, which the
        # calculator takes as a term of zero.
        min_term=Term(
            years=row["min_term_years"] or 0,
            months=row["min_term_months"] or 0,
            days=row["min_term_days"] or 0,
        ),
        max_term=Term(
            years=row["max_term_years"] or 0,
            months=row["max_term_months"] or 0,
            days=row["max_term_days"] or 0,
        ),
        offense_code=row["statute"],
        offense_date=row["offense_date"],
        offense_category=_offense_category(row[_OFFENSE_CATEGORY_COLUMN]),
        offense_groups=list(row[_OFFENSE_GROUPS_COLUMN]),
        offense_description=row[_OFFENSE_DESCRIPTION_COLUMN],
        is_aggregate=row[_IS_AGGREGATE_COLUMN],
        aggregate_sentence_id=row[_AGGREGATE_SENTENCE_ID_COLUMN],
        osm_retro_date=row[_OSM_RETRO_DATE_COLUMN],
        osm_parole_eligibility_date=row[_OSM_PAROLE_ELIGIBILITY_DATE_COLUMN],
        osm_projected_expiration_date=row[_OSM_PROJECTED_EXPIRATION_DATE_COLUMN],
        osm_mandatory_parole_release_date=row[
            _OSM_MANDATORY_PAROLE_RELEASE_DATE_COLUMN
        ],
        osm_bottom_parole_eligibility_date=row[
            _OSM_BOTTOM_PAROLE_ELIGIBILITY_DATE_COLUMN
        ],
    )
