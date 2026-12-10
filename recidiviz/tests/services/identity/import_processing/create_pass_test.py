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
"""Tests for the Identity Service import's create pass."""
import datetime
import uuid
from unittest import TestCase

import pytest
from freezegun import freeze_time
from more_itertools import one

from recidiviz.common import demographics
from recidiviz.common.constants.identity import (
    IdentifierType,
    IdentityStatus,
    NameUse,
    PersonType,
    PhoneType,
)
from recidiviz.common.constants.tenants import Tenant
from recidiviz.persistence.database.schema.identity import schema
from recidiviz.persistence.database.session_factory import SessionFactory
from recidiviz.persistence.entity.identity.identity_cluster_entities import (
    IdentityCluster,
    IdentityClusterAlias,
    IdentityClusterEmail,
    IdentityClusterEthnicity,
    IdentityClusterExternalId,
    IdentityClusterGender,
    IdentityClusterName,
    IdentityClusterPhoneNumber,
    IdentityClusterRace,
    IdentityClusterSex,
)
from recidiviz.services.identity import types
from recidiviz.services.identity.import_processing.bq_snapshot_reader import (
    ClusterSnapshot,
)
from recidiviz.services.identity.import_processing.create_pass import (
    build_identity_rows,
)
from recidiviz.services.identity.querier import IdentityServiceQuerier
from recidiviz.tests.services.identity.test_utils import (
    IdentityDatabaseTestCase,
    make_sourced_attribute,
)
from recidiviz.utils.user_hash import normalized_email_hash

_TENANT = Tenant.US_OZ
_ID_TYPE = IdentifierType.US_OZ_LOTR_ID
_NOW = datetime.datetime(2026, 9, 2, 12, 0, 0, tzinfo=datetime.timezone.utc)


def _snapshot_for(cluster: IdentityCluster) -> ClusterSnapshot:
    return ClusterSnapshot(
        cluster=cluster,
        stored_cluster_hash=cluster.cluster_hash,
    )


def _email_rows_in(rows: list[schema.IdentityBase]) -> list[schema.Email]:
    return [row for row in rows if isinstance(row, schema.Email)]


class BuildIdentityRowsContestedEmailTest(TestCase):
    """Tests for build_identity_rows' contested-email invariant, which needs
    no database: the create pass holds a conflicting cluster before calling
    it, so a contested email reaching this function is a bug and raises."""

    def _snapshot_with_email(
        self, *, external_id: str, address: str = "shared@fake.com"
    ) -> ClusterSnapshot:
        return _snapshot_for(
            IdentityCluster(
                tenant=_TENANT,
                person_type=PersonType.JII,
                external_ids=(
                    IdentityClusterExternalId(
                        tenant=_TENANT, external_id=external_id, id_type=_ID_TYPE.value
                    ),
                ),
                emails=(IdentityClusterEmail(tenant=_TENANT, address=address),),
            )
        )

    def test_email_already_committed_raises(self) -> None:
        snapshot = self._snapshot_with_email(external_id="A1")
        committed = {normalized_email_hash("shared@fake.com"): uuid.uuid4()}

        with self.assertRaisesRegex(
            ValueError,
            rf"^Cluster \[{snapshot.cluster.identity_cluster_id}\] carries an "
            rf"email another identity owns\. The create pass should have held "
            rf"this cluster instead of creating it; this is a bug in the "
            rf"cluster_has_contested_email check or its callers\.$",
        ):
            build_identity_rows(
                snapshot=snapshot,
                now=_NOW,
                existing_email_owners=committed,
                email_owners_to_be_added={},
            )

    def test_two_addresses_normalizing_to_one_hash_create_one_row(self) -> None:
        """The pipeline dedupes a cluster's emails on a looser rule than
        normalized_email_hash, so a cluster can carry two raw addresses that
        hash identically. The identity is created with one email row; its own
        duplicate is not a conflict."""
        snapshot = _snapshot_for(
            IdentityCluster(
                tenant=_TENANT,
                person_type=PersonType.JII,
                external_ids=(
                    IdentityClusterExternalId(
                        tenant=_TENANT, external_id="A1", id_type=_ID_TYPE.value
                    ),
                ),
                emails=(
                    IdentityClusterEmail(tenant=_TENANT, address="shared@fake.com"),
                    IdentityClusterEmail(tenant=_TENANT, address="SHARED@Fake.com"),
                ),
            )
        )

        rows = build_identity_rows(
            snapshot=snapshot,
            now=_NOW,
            existing_email_owners={},
            email_owners_to_be_added={},
        )

        email_rows = _email_rows_in(rows)
        self.assertEqual(1, len(email_rows))
        self.assertEqual("shared@fake.com", email_rows[0].address)

    def test_email_staged_earlier_in_transaction_raises(self) -> None:
        first = self._snapshot_with_email(external_id="A1")
        second = self._snapshot_with_email(external_id="B2")
        committed: dict[str, uuid.UUID] = {}
        staged: dict[str, uuid.UUID] = {}

        first_rows = build_identity_rows(
            snapshot=first,
            now=_NOW,
            existing_email_owners=committed,
            email_owners_to_be_added=staged,
        )
        with self.assertRaisesRegex(
            ValueError,
            rf"^Cluster \[{second.cluster.identity_cluster_id}\] carries an "
            rf"email another identity owns\. The create pass should have held "
            rf"this cluster instead of creating it; this is a bug in the "
            rf"cluster_has_contested_email check or its callers\.$",
        ):
            build_identity_rows(
                snapshot=second,
                now=_NOW,
                existing_email_owners=committed,
                email_owners_to_be_added=staged,
            )

        self.assertEqual(1, len(_email_rows_in(first_rows)))
        # The first cluster's email hash is staged for the rest of the
        # transaction, mapped to the first identity's recidiviz_id; the literal
        # is normalized_email_hash("shared@fake.com").
        first_identity = one(
            row for row in first_rows if isinstance(row, schema.Identity)
        )
        self.assertEqual(
            {
                "1H4+9uzAJodib5XgFW2La+HgK3PeQtU8CVUl4ziIlJs=": first_identity.recidiviz_id
            },
            staged,
        )


class BuildIdentityRowsFlagResolutionTest(TestCase):
    """Tests that build_identity_rows resolves the display/stable id flags at
    build time, which needs no database."""

    def test_multiple_ids_of_type_without_strategy_fail_at_build_time(self) -> None:
        """A multi-id cluster for a (tenant, id_type) with no selection
        strategy must fail while building rows, so the import isolates the bad
        cluster instead of persisting arbitrary flags."""
        cluster = IdentityCluster(
            tenant=_TENANT,
            person_type=PersonType.JII,
            external_ids=(
                IdentityClusterExternalId(
                    tenant=_TENANT, external_id="A1", id_type=_ID_TYPE.value
                ),
                IdentityClusterExternalId(
                    tenant=_TENANT, external_id="B2", id_type=_ID_TYPE.value
                ),
            ),
        )

        with self.assertRaisesRegex(
            ValueError,
            r"^No shared display/stable selection strategy for tenant \[US_OZ\] "
            r"and id_type \[US_OZ_LOTR_ID\]",
        ):
            build_identity_rows(
                snapshot=_snapshot_for(cluster),
                now=_NOW,
                existing_email_owners={},
                email_owners_to_be_added={},
            )


@pytest.mark.uses_db
class BuildIdentityRowsMappingTest(IdentityDatabaseTestCase):
    """Tests that build_identity_rows' output persists into a queryable identity."""

    def setUp(self) -> None:
        super().setUp()
        self.querier = IdentityServiceQuerier()

    def _persist(self, snapshot: ClusterSnapshot) -> None:
        with SessionFactory.using_database(self.database_key) as session:
            session.add_all(
                build_identity_rows(
                    snapshot=snapshot,
                    now=_NOW,
                    existing_email_owners={},
                    email_owners_to_be_added={},
                )
            )

    def _get_created_identity(self, external_id: str) -> types.Identity:
        identity = self.querier.get_by_external_id(external_id, _ID_TYPE)
        if identity is None:
            self.fail(f"No identity was created for external id [{external_id}]")
        return identity

    @freeze_time(_NOW)
    def test_rich_cluster_maps_to_full_identity(self) -> None:
        cluster = IdentityCluster(
            tenant=_TENANT,
            person_type=PersonType.JII,
            birthdate=datetime.date(1990, 9, 22),
            external_ids=(
                IdentityClusterExternalId(
                    tenant=_TENANT, external_id="A123", id_type=_ID_TYPE.value
                ),
            ),
            name=IdentityClusterName(
                tenant=_TENANT,
                given_name="Frodo",
                preferred_name="Fro",
                surname="Baggins",
                middle_name="Drogo",
                name_suffix="Jr.",
            ),
            gender=IdentityClusterGender(
                tenant=_TENANT, gender=demographics.Gender.MALE
            ),
            sex=IdentityClusterSex(tenant=_TENANT, sex=demographics.Sex.MALE),
            races=(
                IdentityClusterRace(tenant=_TENANT, race=demographics.Race.WHITE),
                IdentityClusterRace(tenant=_TENANT, race=demographics.Race.ASIAN),
            ),
            ethnicity=IdentityClusterEthnicity(
                tenant=_TENANT, ethnicity=demographics.Ethnicity.NOT_HISPANIC
            ),
            phone_numbers=(
                IdentityClusterPhoneNumber(
                    tenant=_TENANT,
                    number="5551234567",
                    phone_type=PhoneType.CELL,
                    preferred=True,
                ),
            ),
            emails=(
                IdentityClusterEmail(
                    tenant=_TENANT, address="frodo@fake.com", preferred=True
                ),
            ),
            aliases=(
                IdentityClusterAlias(
                    tenant=_TENANT,
                    given_name="Mr",
                    surname="Underhill",
                    name_use=NameUse.ALIAS,
                ),
            ),
        )

        self._persist(_snapshot_for(cluster))

        identity = self._get_created_identity("A123")
        self.assertEqual(
            types.Identity(
                recidiviz_id=identity.recidiviz_id,
                created_utc=_NOW,
                last_updated_utc=_NOW,
                tenant=_TENANT,
                person_type=PersonType.JII,
                status=IdentityStatus.ACTIVE,
                merged_into=None,
                last_cluster_hash=cluster.cluster_hash,
                skip_demographic_guard=False,
                external_ids=[
                    types.ExternalId(
                        external_id="A123",
                        id_type=_ID_TYPE,
                        is_active=True,
                        # The cluster's only id of this type is trivially both
                        # the display and the stable id.
                        is_current_display_id_for_type=True,
                        is_stable_id_for_type=True,
                    )
                ],
                attributes=types.IdentityAttributes(
                    names=[
                        make_sourced_attribute(
                            types.Name(
                                given_name="Frodo",
                                surname="Baggins",
                                middle_names=["Drogo"],
                                name_suffix="Jr.",
                                use=NameUse.OFFICIAL,
                            ),
                            last_updated_utc=_NOW,
                        ),
                        make_sourced_attribute(
                            types.Name(
                                given_name="Fro",
                                surname="Baggins",
                                middle_names=[],
                                name_suffix=None,
                                use=NameUse.PREFERRED,
                            ),
                            last_updated_utc=_NOW,
                        ),
                        make_sourced_attribute(
                            types.Name(
                                given_name="Mr",
                                surname="Underhill",
                                middle_names=[],
                                name_suffix=None,
                                use=NameUse.ALIAS,
                            ),
                            last_updated_utc=_NOW,
                        ),
                    ],
                    dates_of_birth=[
                        make_sourced_attribute(
                            types.DateOfBirth(
                                date=datetime.date(1990, 9, 22),
                                canonical=True,
                                canonical_locked=False,
                            ),
                            last_updated_utc=_NOW,
                        )
                    ],
                    genders=[
                        make_sourced_attribute(
                            types.Gender(
                                gender=demographics.Gender.MALE,
                                canonical=True,
                                canonical_locked=False,
                            ),
                            last_updated_utc=_NOW,
                        )
                    ],
                    races=[
                        make_sourced_attribute(
                            types.Race(race=demographics.Race.WHITE),
                            last_updated_utc=_NOW,
                        ),
                        make_sourced_attribute(
                            types.Race(race=demographics.Race.ASIAN),
                            last_updated_utc=_NOW,
                        ),
                    ],
                    sexes=[
                        make_sourced_attribute(
                            types.Sex(
                                sex=demographics.Sex.MALE,
                                canonical=True,
                                canonical_locked=False,
                            ),
                            last_updated_utc=_NOW,
                        )
                    ],
                    ethnicities=[
                        make_sourced_attribute(
                            types.Ethnicity(
                                ethnicity=demographics.Ethnicity.NOT_HISPANIC,
                                canonical=True,
                                canonical_locked=False,
                            ),
                            last_updated_utc=_NOW,
                        )
                    ],
                    phone_numbers=[
                        make_sourced_attribute(
                            types.PhoneNumber(
                                number="5551234567",
                                type=PhoneType.CELL,
                                preferred=True,
                            ),
                            last_updated_utc=_NOW,
                        )
                    ],
                    emails=[
                        make_sourced_attribute(
                            types.Email(
                                address="frodo@fake.com",
                                address_hash="bP+aE9fr5aEDYU9byX+Dcerca+uB2+Y3tUTygk8DInY=",
                                preferred=True,
                            ),
                            last_updated_utc=_NOW,
                        )
                    ],
                ),
            ),
            identity,
        )

    @freeze_time(_NOW)
    def test_multiple_ids_of_type_split_display_and_stable_flags(self) -> None:
        """US_OZ identity person ids select alphabetically, so of P001 and
        P002 the higher P002 becomes the display id and the lower P001 the
        stable id."""
        multi_id_type = IdentifierType.US_OZ_IDENTITY_PERSON_ID
        cluster = IdentityCluster(
            tenant=_TENANT,
            person_type=PersonType.JII,
            external_ids=(
                IdentityClusterExternalId(
                    tenant=_TENANT, external_id="P001", id_type=multi_id_type.value
                ),
                IdentityClusterExternalId(
                    tenant=_TENANT, external_id="P002", id_type=multi_id_type.value
                ),
            ),
        )

        self._persist(_snapshot_for(cluster))

        identity = self.querier.get_by_external_id("P001", multi_id_type)
        if identity is None:
            self.fail("No identity was created for external id [P001]")
        self.assertEqual(
            [
                types.ExternalId(
                    external_id="P001",
                    id_type=multi_id_type,
                    is_active=True,
                    is_current_display_id_for_type=False,
                    is_stable_id_for_type=True,
                ),
                types.ExternalId(
                    external_id="P002",
                    id_type=multi_id_type,
                    is_active=True,
                    is_current_display_id_for_type=True,
                    is_stable_id_for_type=False,
                ),
            ],
            sorted(identity.external_ids, key=lambda e: e.external_id),
        )

    @freeze_time(_NOW)
    def test_cluster_with_only_external_ids_creates_bare_identity(self) -> None:
        cluster = IdentityCluster(
            tenant=_TENANT,
            person_type=PersonType.STAFF,
            external_ids=(
                IdentityClusterExternalId(
                    tenant=_TENANT, external_id="S9", id_type=_ID_TYPE.value
                ),
            ),
        )

        self._persist(_snapshot_for(cluster))

        identity = self._get_created_identity("S9")
        self.assertEqual(
            types.Identity(
                recidiviz_id=identity.recidiviz_id,
                created_utc=_NOW,
                last_updated_utc=_NOW,
                tenant=_TENANT,
                person_type=PersonType.STAFF,
                status=IdentityStatus.ACTIVE,
                merged_into=None,
                last_cluster_hash=cluster.cluster_hash,
                skip_demographic_guard=False,
                external_ids=[
                    types.ExternalId(
                        external_id="S9",
                        id_type=_ID_TYPE,
                        is_active=True,
                        # The cluster's only id of this type is trivially both
                        # the display and the stable id.
                        is_current_display_id_for_type=True,
                        is_stable_id_for_type=True,
                    )
                ],
                attributes=types.IdentityAttributes(
                    names=[],
                    dates_of_birth=[],
                    genders=[],
                    races=[],
                    sexes=[],
                    ethnicities=[],
                    phone_numbers=[],
                    emails=[],
                ),
            ),
            identity,
        )
