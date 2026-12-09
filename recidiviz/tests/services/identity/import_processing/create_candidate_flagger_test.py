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
"""Tests for the import's create candidate flagger. flag_create_candidates is
called directly with hand-built held snapshots against a seeded database; the
create pass that detects conflicts and routes held clusters here is covered in
import_processor_test.py."""
import datetime
import unittest
import uuid

import pytest
from more_itertools import one

from recidiviz.common.constants.identity import (
    CandidateStatus,
    IdentifierType,
    IdentityStatus,
    PersonType,
)
from recidiviz.common.constants.tenants import Tenant
from recidiviz.persistence.database.schema.identity import schema
from recidiviz.persistence.database.session_factory import SessionFactory
from recidiviz.persistence.entity.identity.identity_cluster_entities import (
    IdentityCluster,
    IdentityClusterEmail,
    IdentityClusterExternalId,
    IdentityClusterName,
)
from recidiviz.services.identity.import_processing.bq_snapshot_reader import (
    ClusterSnapshot,
)
from recidiviz.services.identity.import_processing.create_candidate_flagger import (
    IdentityInConflict,
    cluster_has_contested_email,
    flag_create_candidates,
)
from recidiviz.tests.services.identity.test_utils import (
    IdentityDatabaseTestCase,
    insert_create_candidate,
    insert_email,
    insert_external_id,
    insert_identity,
    insert_name,
)
from recidiviz.utils.user_hash import normalized_email_hash

_ID_TYPE = IdentifierType.US_OZ_LOTR_ID
_SHARED_ADDRESS = "shared@fake.com"
_SHARED_ADDRESS_HASH = normalized_email_hash(_SHARED_ADDRESS)
_SECOND_ADDRESS = "second@fake.com"
_SECOND_ADDRESS_HASH = normalized_email_hash(_SECOND_ADDRESS)
_RUN_1_TIME = datetime.datetime(2026, 9, 10, 12, 0, tzinfo=datetime.timezone.utc)
_RUN_2_TIME = datetime.datetime(2026, 9, 11, 12, 0, tzinfo=datetime.timezone.utc)


def _held_snapshot(
    *, external_ids: list[str], emails: list[str] | None = None
) -> ClusterSnapshot:
    """Builds a ClusterSnapshot for a cluster whose creation was held; its
    emails default to the shared address the tests seed an owner for."""
    cluster = IdentityCluster(
        tenant=Tenant.US_OZ,
        person_type=PersonType.JII,
        external_ids=tuple(
            IdentityClusterExternalId(
                tenant=Tenant.US_OZ, external_id=external_id, id_type=_ID_TYPE.value
            )
            for external_id in external_ids
        ),
        name=IdentityClusterName(tenant=Tenant.US_OZ, given_name="Ada", surname="Held"),
        emails=tuple(
            IdentityClusterEmail(tenant=Tenant.US_OZ, address=address)
            for address in (emails if emails is not None else [_SHARED_ADDRESS])
        ),
    )
    return ClusterSnapshot(cluster=cluster, stored_cluster_hash=cluster.cluster_hash)


class ClusterHasContestedEmailTest(unittest.TestCase):
    """Tests for cluster_has_contested_email, the create pass's hold decision."""

    def test_false_when_no_address_is_taken(self) -> None:
        self.assertFalse(
            cluster_has_contested_email(
                _held_snapshot(external_ids=["B2"]).cluster,
                existing_email_owners={},
                email_owners_to_be_added={},
            )
        )

    def test_true_for_a_committed_owner(self) -> None:
        self.assertTrue(
            cluster_has_contested_email(
                _held_snapshot(external_ids=["B2"]).cluster,
                existing_email_owners={_SHARED_ADDRESS_HASH: uuid.uuid4()},
                email_owners_to_be_added={},
            )
        )

    def test_true_for_a_staged_owner(self) -> None:
        self.assertTrue(
            cluster_has_contested_email(
                _held_snapshot(external_ids=["B2"]).cluster,
                existing_email_owners={},
                email_owners_to_be_added={_SHARED_ADDRESS_HASH: uuid.uuid4()},
            )
        )

    def test_normalization_matches_differently_cased_addresses(self) -> None:
        self.assertTrue(
            cluster_has_contested_email(
                _held_snapshot(external_ids=["B2"], emails=["SHARED@Fake.com"]).cluster,
                existing_email_owners={_SHARED_ADDRESS_HASH: uuid.uuid4()},
                email_owners_to_be_added={},
            )
        )


@pytest.mark.uses_db
class FlagCreateCandidatesTest(IdentityDatabaseTestCase):
    """Tests for flag_create_candidates: one PENDING create_candidates row per
    held cluster whose conflict exists in committed state, created or
    refreshed, with resolved candidates suppressing identical re-detections."""

    def setUp(self) -> None:
        super().setUp()
        self.owner_id = uuid.uuid4()
        insert_identity(recidiviz_id=self.owner_id)
        insert_name(recidiviz_id=self.owner_id, given_name="Grace", surname="Owner")
        insert_external_id(
            recidiviz_id=self.owner_id, external_id="A1", id_type=_ID_TYPE
        )
        insert_email(recidiviz_id=self.owner_id, address_hash=_SHARED_ADDRESS_HASH)

    def _flag(
        self, *held_snapshots: ClusterSnapshot, detected_at: datetime.datetime
    ) -> None:
        """Calls flag_create_candidates the way one import run does: a single
        session, the US_OZ tenant, and the run's start time."""
        with SessionFactory.using_database(self.database_key) as session:
            flag_create_candidates(
                session=session,
                tenant=Tenant.US_OZ,
                detected_at=detected_at,
                identities_in_conflict=[
                    IdentityInConflict(snapshot=snapshot) for snapshot in held_snapshots
                ],
            )

    def _candidate_rows(self) -> list[dict[str, object]]:
        """Returns every create candidate's fields as a plain dict, ordered by
        insertion, so rows outlive the read session."""
        with SessionFactory.using_database(self.database_key) as session:
            candidates = session.query(schema.CreateCandidate).order_by(
                schema.CreateCandidate.id
            )
            return [
                {
                    "cluster_id": candidate.cluster_id,
                    "tenant": candidate.tenant,
                    "status": candidate.status,
                    "detected_at_utc": candidate.detected_at_utc,
                    "cluster_external_ids": candidate.cluster_external_ids,
                    "review_context": candidate.review_context,
                }
                for candidate in candidates
            ]

    def _resolve_the_only_candidate(self) -> None:
        with SessionFactory.using_database(self.database_key) as session:
            candidate = one(session.query(schema.CreateCandidate).all())
            candidate.status = CandidateStatus.RESOLVED
            candidate.status_updated_at_utc = _RUN_1_TIME

    def _move_shared_address_to(self, new_owner_id: uuid.UUID) -> None:
        """Reassigns the shared address from its current owner to the given
        identity, as a later import's update pass could."""
        with SessionFactory.using_database(self.database_key) as session:
            session.query(schema.Email).filter(
                schema.Email.address_hash == _SHARED_ADDRESS_HASH
            ).delete(synchronize_session=False)
        insert_email(recidiviz_id=new_owner_id, address_hash=_SHARED_ADDRESS_HASH)

    def test_uncreated_cluster_files_a_pending_candidate_with_review_evidence(
        self,
    ) -> None:
        held_snapshot = _held_snapshot(external_ids=["B2"])

        self._flag(held_snapshot, detected_at=_RUN_1_TIME)

        candidate = one(self._candidate_rows())
        self.assertEqual(
            {
                "cluster_id": held_snapshot.cluster.identity_cluster_id,
                "tenant": Tenant.US_OZ,
                "status": CandidateStatus.PENDING,
                "detected_at_utc": _RUN_1_TIME,
                "cluster_external_ids": [
                    {"id_type": _ID_TYPE.value, "external_id": "B2"}
                ],
                "review_context": {
                    "contested_addresses": [
                        {
                            "address_hash": _SHARED_ADDRESS_HASH,
                            "owning_identity_recidiviz_id": str(self.owner_id),
                            "owning_identity_official_name": {
                                "given_name": "Grace",
                                "surname": "Owner",
                            },
                            "owning_identity_external_ids": [
                                {"id_type": _ID_TYPE.value, "external_id": "A1"}
                            ],
                        }
                    ],
                    "uncreated_cluster_name": {"given_name": "Ada", "surname": "Held"},
                },
            },
            candidate,
        )

    def test_cluster_with_two_contested_emails_files_one_candidate(self) -> None:
        second_owner_id = uuid.uuid4()
        insert_identity(recidiviz_id=second_owner_id)
        insert_email(recidiviz_id=second_owner_id, address_hash=_SECOND_ADDRESS_HASH)

        self._flag(
            _held_snapshot(
                external_ids=["B2"], emails=[_SHARED_ADDRESS, _SECOND_ADDRESS]
            ),
            detected_at=_RUN_1_TIME,
        )

        candidate = one(self._candidate_rows())
        self.assertEqual(
            {
                "contested_addresses": [
                    {
                        "address_hash": _SHARED_ADDRESS_HASH,
                        "owning_identity_recidiviz_id": str(self.owner_id),
                        "owning_identity_official_name": {
                            "given_name": "Grace",
                            "surname": "Owner",
                        },
                        "owning_identity_external_ids": [
                            {"id_type": _ID_TYPE.value, "external_id": "A1"}
                        ],
                    },
                    {
                        "address_hash": _SECOND_ADDRESS_HASH,
                        "owning_identity_recidiviz_id": str(second_owner_id),
                        "owning_identity_official_name": None,
                        "owning_identity_external_ids": [],
                    },
                ],
                "uncreated_cluster_name": {"given_name": "Ada", "surname": "Held"},
            },
            candidate["review_context"],
        )

    def test_owner_with_no_name_or_external_ids_still_gets_a_candidate(self) -> None:
        """An identity can hold an address while having no official name and
        no external ids (one a product app created from an email alone); the
        candidate files with empty evidence rather than crashing."""
        email_only_owner_id = uuid.uuid4()
        insert_identity(recidiviz_id=email_only_owner_id)
        insert_email(
            recidiviz_id=email_only_owner_id, address_hash=_SECOND_ADDRESS_HASH
        )

        self._flag(
            _held_snapshot(external_ids=["B2"], emails=[_SECOND_ADDRESS]),
            detected_at=_RUN_1_TIME,
        )

        candidate = one(self._candidate_rows())
        self.assertEqual(
            {
                "contested_addresses": [
                    {
                        "address_hash": _SECOND_ADDRESS_HASH,
                        "owning_identity_recidiviz_id": str(email_only_owner_id),
                        "owning_identity_official_name": None,
                        "owning_identity_external_ids": [],
                    }
                ],
                "uncreated_cluster_name": {"given_name": "Ada", "surname": "Held"},
            },
            candidate["review_context"],
        )

    def test_two_uncreated_clusters_each_file_their_own_candidate(self) -> None:
        self._flag(
            _held_snapshot(external_ids=["B2"]),
            _held_snapshot(external_ids=["C3"]),
            detected_at=_RUN_1_TIME,
        )

        first_candidate, second_candidate = self._candidate_rows()
        self.assertEqual(
            [{"id_type": _ID_TYPE.value, "external_id": "B2"}],
            first_candidate["cluster_external_ids"],
        )
        self.assertEqual(
            [{"id_type": _ID_TYPE.value, "external_id": "C3"}],
            second_candidate["cluster_external_ids"],
        )

    def test_re_detection_refreshes_the_pending_candidate(self) -> None:
        held_snapshot = _held_snapshot(external_ids=["B2"])
        self._flag(held_snapshot, detected_at=_RUN_1_TIME)

        self._flag(held_snapshot, detected_at=_RUN_2_TIME)

        candidate = one(self._candidate_rows())
        self.assertEqual(CandidateStatus.PENDING, candidate["status"])
        self.assertEqual(_RUN_2_TIME, candidate["detected_at_utc"])

    def test_cluster_that_gained_an_id_still_refreshes_the_candidate(self) -> None:
        """The cluster_id hash changes when the cluster gains an external id,
        so re-detection matches on overlapping external ids rather than on the
        hash; the stored cluster snapshot is overwritten with this run's."""
        self._flag(_held_snapshot(external_ids=["B2"]), detected_at=_RUN_1_TIME)
        grown_snapshot = _held_snapshot(external_ids=["B2", "B3"])

        self._flag(grown_snapshot, detected_at=_RUN_2_TIME)

        candidate = one(self._candidate_rows())
        self.assertEqual(_RUN_2_TIME, candidate["detected_at_utc"])
        self.assertEqual(
            grown_snapshot.cluster.identity_cluster_id, candidate["cluster_id"]
        )
        self.assertEqual(
            [
                {"id_type": _ID_TYPE.value, "external_id": "B2"},
                {"id_type": _ID_TYPE.value, "external_id": "B3"},
            ],
            candidate["cluster_external_ids"],
        )

    def test_re_detection_with_a_different_owner_refreshes_not_duplicates(
        self,
    ) -> None:
        """The contested address can change owners between runs. The refresh
        must still match the stored row (which tracks the held cluster) and
        overwrite its conflicts; filing a second row for the same cluster
        would violate the one-PENDING-row-per-cluster_id unique index."""
        held_snapshot = _held_snapshot(external_ids=["B2"])
        self._flag(held_snapshot, detected_at=_RUN_1_TIME)
        new_owner_id = uuid.uuid4()
        insert_identity(recidiviz_id=new_owner_id)
        self._move_shared_address_to(new_owner_id)

        self._flag(held_snapshot, detected_at=_RUN_2_TIME)

        candidate = one(self._candidate_rows())
        self.assertEqual(CandidateStatus.PENDING, candidate["status"])
        self.assertEqual(_RUN_2_TIME, candidate["detected_at_utc"])
        self.assertEqual(
            {
                "contested_addresses": [
                    {
                        "address_hash": _SHARED_ADDRESS_HASH,
                        "owning_identity_recidiviz_id": str(new_owner_id),
                        "owning_identity_official_name": None,
                        "owning_identity_external_ids": [],
                    }
                ],
                "uncreated_cluster_name": {"given_name": "Ada", "surname": "Held"},
            },
            candidate["review_context"],
        )

    def test_resolved_candidate_with_an_identical_conflict_suppresses(self) -> None:
        held_snapshot = _held_snapshot(external_ids=["B2"])
        self._flag(held_snapshot, detected_at=_RUN_1_TIME)
        self._resolve_the_only_candidate()

        self._flag(held_snapshot, detected_at=_RUN_2_TIME)

        candidate = one(self._candidate_rows())
        self.assertEqual(CandidateStatus.RESOLVED, candidate["status"])
        self.assertEqual(_RUN_1_TIME, candidate["detected_at_utc"])

    def test_changed_conflict_after_resolution_files_a_fresh_candidate(
        self,
    ) -> None:
        """A resolved candidate only answers the exact question it posed; a
        cluster that since gained an external id changes the conflict, so it
        is flagged anew."""
        self._flag(_held_snapshot(external_ids=["B2"]), detected_at=_RUN_1_TIME)
        self._resolve_the_only_candidate()

        self._flag(_held_snapshot(external_ids=["B2", "B3"]), detected_at=_RUN_2_TIME)

        resolved_candidate, fresh_candidate = self._candidate_rows()
        self.assertEqual(CandidateStatus.RESOLVED, resolved_candidate["status"])
        self.assertEqual(CandidateStatus.PENDING, fresh_candidate["status"])
        self.assertEqual(_RUN_2_TIME, fresh_candidate["detected_at_utc"])

    def test_cluster_with_no_committed_conflict_is_not_flagged(self) -> None:
        """A hold can come from a transaction that rolled back, taking the
        would-be owner with it; no committed identity owns the address, so
        there is nothing to review."""
        self._flag(
            _held_snapshot(external_ids=["B2"], emails=["unowned@fake.com"]),
            detected_at=_RUN_1_TIME,
        )

        self.assertEqual([], self._candidate_rows())

    def test_only_surviving_conflicts_are_recorded(self) -> None:
        """A cluster held over two addresses files a candidate carrying only
        the conflict that exists in committed state (the other would-be owner
        rolled back), rather than being dropped wholesale."""
        self._flag(
            _held_snapshot(
                external_ids=["B2"], emails=[_SHARED_ADDRESS, "unowned@fake.com"]
            ),
            detected_at=_RUN_1_TIME,
        )

        candidate = one(self._candidate_rows())
        self.assertEqual(
            {
                "contested_addresses": [
                    {
                        "address_hash": _SHARED_ADDRESS_HASH,
                        "owning_identity_recidiviz_id": str(self.owner_id),
                        "owning_identity_official_name": {
                            "given_name": "Grace",
                            "surname": "Owner",
                        },
                        "owning_identity_external_ids": [
                            {"id_type": _ID_TYPE.value, "external_id": "A1"}
                        ],
                    }
                ],
                "uncreated_cluster_name": {"given_name": "Ada", "surname": "Held"},
            },
            candidate["review_context"],
        )

    def test_another_tenants_owner_is_not_a_conflict(self) -> None:
        """The conflict recomputation is scoped to the tenant: an identity in
        another tenant owning the same address hash must not produce a
        candidate (or leak into review evidence)."""
        other_tenant_owner_id = uuid.uuid4()
        insert_identity(recidiviz_id=other_tenant_owner_id, tenant=Tenant.US_XX)
        insert_email(
            recidiviz_id=other_tenant_owner_id, address_hash=_SECOND_ADDRESS_HASH
        )

        self._flag(
            _held_snapshot(external_ids=["B2"], emails=[_SECOND_ADDRESS]),
            detected_at=_RUN_1_TIME,
        )

        self.assertEqual([], self._candidate_rows())

    def test_retired_owner_is_not_a_conflict(self) -> None:
        surviving_id = uuid.uuid4()
        insert_identity(recidiviz_id=surviving_id)
        retired_owner_id = uuid.uuid4()
        insert_identity(
            recidiviz_id=retired_owner_id,
            status=IdentityStatus.RETIRED,
            merged_into=surviving_id,
        )
        insert_email(recidiviz_id=retired_owner_id, address_hash=_SECOND_ADDRESS_HASH)

        self._flag(
            _held_snapshot(external_ids=["B2"], emails=[_SECOND_ADDRESS]),
            detected_at=_RUN_1_TIME,
        )

        self.assertEqual([], self._candidate_rows())

    def test_two_addresses_normalizing_to_one_hash_are_contested_once(self) -> None:
        self._flag(
            _held_snapshot(
                external_ids=["B2"], emails=[_SHARED_ADDRESS, "SHARED@Fake.com"]
            ),
            detected_at=_RUN_1_TIME,
        )

        candidate = one(self._candidate_rows())
        self.assertEqual(
            {
                "contested_addresses": [
                    {
                        "address_hash": _SHARED_ADDRESS_HASH,
                        "owning_identity_recidiviz_id": str(self.owner_id),
                        "owning_identity_official_name": {
                            "given_name": "Grace",
                            "surname": "Owner",
                        },
                        "owning_identity_external_ids": [
                            {"id_type": _ID_TYPE.value, "external_id": "A1"}
                        ],
                    }
                ],
                "uncreated_cluster_name": {"given_name": "Ada", "surname": "Held"},
            },
            candidate["review_context"],
        )

    def test_cluster_created_after_all_is_not_flagged(self) -> None:
        """A hold can come from a transaction that later rolled back, and the
        create pass's per-cluster redo can then create the cluster. A cluster
        whose ids an identity now holds has nothing to review, even though
        the identity created from it now owns its email."""
        created_after_all_id = uuid.uuid4()
        insert_identity(recidiviz_id=created_after_all_id)
        insert_external_id(
            recidiviz_id=created_after_all_id, external_id="B2", id_type=_ID_TYPE
        )
        insert_email(
            recidiviz_id=created_after_all_id, address_hash=_SECOND_ADDRESS_HASH
        )

        with self.assertLogs(level="WARNING"):
            self._flag(
                _held_snapshot(external_ids=["B2"], emails=[_SECOND_ADDRESS]),
                detected_at=_RUN_1_TIME,
            )

        self.assertEqual([], self._candidate_rows())

    def test_refresh_prefers_the_candidate_with_the_same_cluster_id(self) -> None:
        """Two PENDING candidates can both overlap one cluster when their two
        clusters have since merged into it. The refresh must pick the one
        whose cluster_id already equals the merged cluster's; refreshing the
        other would write a duplicate cluster_id and trip the
        one-PENDING-row-per-cluster_id unique index."""
        merged_snapshot = _held_snapshot(external_ids=["B2", "B3"])
        # Inserted first, so a naive first-overlap scan would pick it.
        insert_create_candidate(
            cluster_id="other-cluster",
            detected_at_utc=_RUN_1_TIME,
            cluster_external_ids=[{"id_type": _ID_TYPE.value, "external_id": "B3"}],
        )
        insert_create_candidate(
            cluster_id=merged_snapshot.cluster.identity_cluster_id,
            detected_at_utc=_RUN_1_TIME,
            cluster_external_ids=[
                {"id_type": _ID_TYPE.value, "external_id": "B2"},
                {"id_type": _ID_TYPE.value, "external_id": "B3"},
            ],
        )

        self._flag(merged_snapshot, detected_at=_RUN_2_TIME)

        overlap_candidate, exact_candidate = self._candidate_rows()
        self.assertEqual(_RUN_1_TIME, overlap_candidate["detected_at_utc"])
        self.assertEqual(_RUN_2_TIME, exact_candidate["detected_at_utc"])
        self.assertEqual(
            merged_snapshot.cluster.identity_cluster_id,
            exact_candidate["cluster_id"],
        )

    def test_retired_identitys_external_id_does_not_mark_cluster_created(
        self,
    ) -> None:
        surviving_id = uuid.uuid4()
        insert_identity(recidiviz_id=surviving_id)
        retired_id = uuid.uuid4()
        insert_identity(
            recidiviz_id=retired_id,
            status=IdentityStatus.RETIRED,
            merged_into=surviving_id,
        )
        insert_external_id(recidiviz_id=retired_id, external_id="B2", id_type=_ID_TYPE)

        self._flag(_held_snapshot(external_ids=["B2"]), detected_at=_RUN_1_TIME)

        candidate = one(self._candidate_rows())
        self.assertEqual(CandidateStatus.PENDING, candidate["status"])

    def test_inactive_external_id_does_not_mark_cluster_created(self) -> None:
        inactive_holder_id = uuid.uuid4()
        insert_identity(recidiviz_id=inactive_holder_id)
        insert_external_id(
            recidiviz_id=inactive_holder_id,
            external_id="B2",
            id_type=_ID_TYPE,
            is_active=False,
        )

        self._flag(_held_snapshot(external_ids=["B2"]), detected_at=_RUN_1_TIME)

        candidate = one(self._candidate_rows())
        self.assertEqual(CandidateStatus.PENDING, candidate["status"])

    def test_duplicate_snapshots_file_one_candidate(self) -> None:
        """The create pass's per-cluster redo of a failed transaction re-holds
        a still-conflicting cluster, so the held list can carry the same
        cluster twice; the flagger dedupes and files one candidate."""
        held_snapshot = _held_snapshot(external_ids=["B2"])

        self._flag(held_snapshot, held_snapshot, detected_at=_RUN_1_TIME)

        candidate = one(self._candidate_rows())
        self.assertEqual(CandidateStatus.PENDING, candidate["status"])
