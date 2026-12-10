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
# ============================================================================
"""Define the ORM schema objects that map directly to the database, for Public Pathways related entities.
"""
from typing import Any, Dict

from sqlalchemy import BigInteger, Column, Date, Index, Integer, String
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeMeta, declarative_base

from recidiviz.persistence.database.database_entity import DatabaseEntity
from recidiviz.persistence.database.schema.shared_pathways.schema_helpers import (
    build_covered_indexes,
)

PublicPathwaysBase: DeclarativeMeta = declarative_base(
    cls=DatabaseEntity, name="PublicPathwaysBase"
)

# Key to pass to __table_args__["info"] to keep the table up-to-date with alembic migrations.
RUN_MIGRATIONS = "run_migrations"


class MetricMetadata(PublicPathwaysBase):
    """Table storing metadata about our metrics."""

    __tablename__ = "metric_metadata"
    # Other tables are deleted/recreated at import time, but this table needs to be kept up to date
    # via alembic migrations.
    __table_args__ = {"info": {RUN_MIGRATIONS: True}}

    metric = Column(String, primary_key=True, nullable=False)
    last_updated = Column(Date, nullable=False)
    facility_id_name_map = Column(JSONB, nullable=True)
    gender_id_name_map = Column(JSONB, nullable=True)
    race_id_name_map = Column(JSONB, nullable=True)
    dynamic_filter_options = Column(JSONB, nullable=True)

    def to_json(self) -> Dict[str, Any]:
        json_dict = {}
        if self.metric:
            json_dict["metric"] = self.metric
        if self.last_updated:
            json_dict["lastUpdated"] = self.last_updated.isoformat()
        if self.facility_id_name_map:
            json_dict["facilityIdNameMap"] = self.facility_id_name_map
        if self.gender_id_name_map:
            json_dict["genderIdNameMap"] = self.gender_id_name_map
        if self.race_id_name_map:
            json_dict["raceIdNameMap"] = self.race_id_name_map
        if self.dynamic_filter_options:
            json_dict["dynamicFilterOptions"] = self.dynamic_filter_options
        return json_dict


class PublicPrisonPopulationOverTime(PublicPathwaysBase):
    """ETL data imported from
    `recidiviz.calculator.query.state.views.dashboard.public_pathways.event_level.prison_population_over_time`
    """

    __tablename__ = "prison_population_over_time"
    # Adds covered index for time series view
    __table_args__ = (
        Index(
            "prison_population_over_time_pk",
            "person_id",
            "date_in_population",
            "age_group",
            "facility",
            "gender",
            "sex",
            "race",
            "ethnicity",
            "religion",
            "marital_status",
            "months_at_facility",
            "sentence_length_min",
            "sentence_length_max",
            "charge_county_code",
            "offense_type",
            "charge_description",
            "admission_reason",
            unique=True,
        ),
        Index(
            "prison_population_over_time_time_series",
            "date_in_population",
            postgresql_include=[
                "person_id",
                "age_group",
                "gender",
                "sex",
                "facility",
                "race",
                "ethnicity",
                "religion",
                "marital_status",
                "months_at_facility",
                "sentence_length_min",
                "sentence_length_max",
                "charge_county_code",
                "offense_type",
                "charge_description",
                "admission_reason",
            ],
        ),
        # Allows fast execution of select min(date_in_population)
        Index(
            "prison_population_over_time_watermark",
            "time_period",
            "date_in_population",
        ),
    )

    state_code = Column(String, primary_key=True, nullable=False)
    # Date in population
    date_in_population = Column(Date, primary_key=True, nullable=False)
    # Bin of when the person was in population (see recidiviz.calculator.query.bq_utils.get_binned_time_period_months)
    time_period = Column(String, primary_key=True, nullable=False)
    # Person ID for the session. BigInt has faster sorting/grouping than String
    person_id = Column(BigInteger, primary_key=True, nullable=False)
    # Current age group of the person (see recidiviz.calculator.query.bq_utils.add_age_groups)
    age_group = Column(String, primary_key=True, nullable=True)
    # Facility the person resides
    facility = Column(String, primary_key=True, nullable=True)
    # Gender of the person
    gender = Column(String, primary_key=True, nullable=True)
    # Sex of the person
    sex = Column(String, primary_key=True, nullable=True)
    # prioritized_race of the person
    race = Column(String, primary_key=True, nullable=True)
    # Ethnicity of the person
    ethnicity = Column(String, primary_key=True, nullable=True)
    # Religion of the person
    religion = Column(String, primary_key=True, nullable=True)
    # Marital status of the person
    marital_status = Column(String, primary_key=True, nullable=True)
    # Binned months at facility for the person
    months_at_facility = Column(String, primary_key=True, nullable=True)
    # Min sentence length
    sentence_length_min = Column(String, primary_key=True, nullable=True)
    # Max sentence length
    sentence_length_max = Column(String, primary_key=True, nullable=True)
    # Charge county code where the person was sentenced
    charge_county_code = Column(String, primary_key=True, nullable=True)
    # Offense type of the person
    offense_type = Column(String, primary_key=True, nullable=True)
    # Charge description of the person
    charge_description = Column(String, nullable=True)
    # Admission reason
    admission_reason = Column(String, primary_key=True, nullable=True)


class PublicPrisonPopulationByDimension(PublicPathwaysBase):
    """ETL data imported from
    `recidiviz.calculator.query.state.views.dashboard.public_pathways.event_level.prison_population_by_dimension`
    """

    __tablename__ = "prison_population_by_dimension"

    # Adds covered indexes for groupable columns and includes other columns that may be used in the same query
    __table_args__ = (
        Index(
            "prison_population_by_dimension_pk",
            "person_id",
            "age_group",
            "facility",
            "gender",
            "sex",
            "race",
            "ethnicity",
            "religion",
            "marital_status",
            "months_at_facility",
            "sentence_length_min",
            "sentence_length_max",
            "charge_county_code",
            "offense_type",
            "charge_description",
            "admission_reason",
            unique=True,
        ),
        *build_covered_indexes(
            index_base_name="prison_population_by_dimension",
            dimensions=[
                "age_group",
                "facility",
                "gender",
                "sex",
                "race",
                "ethnicity",
                "religion",
                "marital_status",
                "months_at_facility",
                "sentence_length_min",
                "sentence_length_max",
                "charge_county_code",
                "offense_type",
                "charge_description",
                "admission_reason",
            ],
            includes=["person_id"],
        ),
    )

    state_code = Column(String, primary_key=True, nullable=False)

    # Person ID for the session. BigInt has faster sorting/grouping than String
    person_id = Column(BigInteger, primary_key=True, nullable=False)
    # Current age group of the person (see recidiviz.calculator.query.bq_utils.add_age_groups)
    age_group = Column(String, primary_key=True, nullable=False)
    # Facility the person is in
    facility = Column(String, primary_key=True, nullable=False)
    # Gender of the person
    gender = Column(String, primary_key=True, nullable=False)
    # Sex of the person
    sex = Column(String, primary_key=True, nullable=False)
    # prioritized_race of the person
    race = Column(String, primary_key=True, nullable=False)
    # Ethnicity of the person
    ethnicity = Column(String, primary_key=True, nullable=False)
    # Religion of the person
    religion = Column(String, primary_key=True, nullable=False)
    # Marital status of the person
    marital_status = Column(String, primary_key=True, nullable=False)
    # Binned months at facility for the person
    months_at_facility = Column(String, primary_key=True, nullable=False)
    # Min sentence length
    sentence_length_min = Column(String, primary_key=True, nullable=False)
    # Max sentence length
    sentence_length_max = Column(String, primary_key=True, nullable=False)
    # Charge county code where the person was sentenced
    charge_county_code = Column(String, primary_key=True, nullable=False)
    # Offense type of the person
    offense_type = Column(String, primary_key=True, nullable=False)
    # Charge description of the person
    charge_description = Column(String, nullable=False)
    # Admission reason
    admission_reason = Column(String, primary_key=True, nullable=False)


class PublicPrisonAdmissionsAndReleases(PublicPathwaysBase):
    """ETL data imported from
    `recidiviz.calculator.query.state.views.public_pathways.event_level.prison_admissions_and_releases`

    Each row is one admission or release event. Two events can match on every descriptive column,
    so the primary key is state_code plus an id that the BQ view assigns.
    """

    __tablename__ = "prison_admissions_and_releases"
    __table_args__ = (Index("prison_admissions_and_releases_state_code", "state_code"),)

    # Row number within the state, assigned by the BQ view. This ID column is arbitrary, but
    # needs to be handled in the view rather than with autoincrement, since the Cloud SQL
    # CSV import user has no permission on the sequence that autoincrement creates.
    id = Column(BigInteger, primary_key=True, nullable=False, autoincrement=False)
    # State code
    state_code = Column(String, primary_key=True, nullable=False)
    # Whether the event is an admission or a release
    movement_category = Column(String, nullable=False)
    # Date of the admission or release movement
    movement_date = Column(Date, nullable=False)
    # Calendar year of movement_date
    calendar_year = Column(Integer, nullable=False)
    # Calendar month of movement_date, from 1 (January) to 12 (December)
    calendar_month = Column(Integer, nullable=False)
    # Binned time period between movement_date and the current date
    time_period = Column(String, nullable=False)
    # Custody type of the person being admitted/released
    custody_type = Column(String, nullable=False)
    # Movement type
    movement_type = Column(String, nullable=True)
    # Release to community supervision indicator
    release_to_community_supervision_indicator = Column(String, nullable=True)
