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
"""Create-candidate flagging pass of the Identity Service import: records each
cluster that could not be created due to an email conflict as a create
candidate for human review.

This module also defines cluster_has_contested_email, the predicate the
create pass uses to hold a cluster in the first place.

This pass runs after the create pass has fully finished, so every transaction
it cares about has committed or rolled back by the time it reads. The recorded
conflicts therefore answer "why can this cluster not be created now", which is
the question a reviewer needs.

TODO(OBT-52611): Make this pass use the IdentityServiceQuerier rather than read
and write the schema directly.
"""
import datetime
import logging
import uuid

import attr
from sqlalchemy.orm import Session

from recidiviz.common import attr_validators
from recidiviz.common.constants.identity import CandidateStatus, IdentityStatus, NameUse
from recidiviz.common.constants.tenants import Tenant
from recidiviz.persistence.database.schema.identity import schema
from recidiviz.persistence.entity.identity.identity_cluster_entities import (
    IdentityCluster,
)
from recidiviz.services.identity.import_processing.bq_snapshot_reader import (
    ClusterSnapshot,
)
from recidiviz.services.identity.import_processing.split_candidate_flagger import (
    active_external_ids_by_recidiviz_id,
)
from recidiviz.utils.user_hash import normalized_email_hash


@attr.define(frozen=True, kw_only=True)
class IdentityInConflict:
    """A would-be identity the create pass did not create because its cluster
    carries an email another identity owns.
    """

    snapshot: ClusterSnapshot = attr.ib(
        validator=attr.validators.instance_of(ClusterSnapshot)
    )
    """The cluster the identity would have been created from."""


@attr.define(frozen=True, kw_only=True)
class ContestedAddress:
    """An email address a cluster shares with an existing identity, per
    committed database state at flag time."""

    address_hash: str = attr.ib(validator=attr_validators.is_str)
    """The normalized hash of the contested address."""

    owning_identity_recidiviz_id: uuid.UUID = attr.ib(
        validator=attr.validators.instance_of(uuid.UUID)
    )
    """The identity that owns the address."""


@attr.define(frozen=True, kw_only=True)
class _Conflict:
    """The conflict associated with a cluster that could not be created due
    to contested emails. Serves as the key for matching candidates across
    runs.
    """

    contested_addresses: frozenset[ContestedAddress] = attr.ib(
        validator=attr.validators.deep_iterable(
            member_validator=attr.validators.instance_of(ContestedAddress),
            iterable_validator=attr.validators.instance_of(frozenset),
        )
    )
    """The contested email addresses."""

    cluster_external_ids: frozenset[tuple[str, str]] = attr.ib(
        validator=attr.validators.instance_of(frozenset)
    )
    """The cluster's external ids."""

    @classmethod
    def from_snapshot_and_contested_addresses(
        cls,
        *,
        snapshot: ClusterSnapshot,
        contested_addresses: tuple[ContestedAddress, ...],
    ) -> "_Conflict":
        """Returns the conflict for a cluster and contested addresses."""
        return cls(
            contested_addresses=frozenset(contested_addresses),
            cluster_external_ids=frozenset(
                (external_id.id_type, external_id.external_id)
                for external_id in snapshot.cluster.external_ids
            ),
        )

    @classmethod
    def from_candidate_row(cls, candidate: schema.CreateCandidate) -> "_Conflict":
        """Returns the conflict a create_candidates row recorded, read back
        from its review_context and cluster_external_ids JSONB.
        """
        return cls(
            contested_addresses=frozenset(
                ContestedAddress(
                    address_hash=contested["address_hash"],
                    owning_identity_recidiviz_id=uuid.UUID(
                        contested["owning_identity_recidiviz_id"]
                    ),
                )
                for contested in candidate.review_context["contested_addresses"]
            ),
            cluster_external_ids=frozenset(
                (external_id["id_type"], external_id["external_id"])
                for external_id in candidate.cluster_external_ids
            ),
        )


def cluster_has_contested_email(
    cluster: IdentityCluster,
    *,
    existing_email_owners: dict[str, uuid.UUID],
    email_owners_to_be_added: dict[str, uuid.UUID],
) -> bool:
    """Returns True if any of the cluster's emails hashes to an address another
    identity already owns."""
    return any(
        (address_hash := normalized_email_hash(email.address)) in existing_email_owners
        or address_hash in email_owners_to_be_added
        for email in cluster.emails
    )


def flag_create_candidates(
    *,
    session: Session,
    tenant: Tenant,
    detected_at: datetime.datetime,
    identities_in_conflict: list[IdentityInConflict],
) -> None:
    """Creates or refreshes one PENDING create_candidates row per entry in
    identities_in_conflict whose conflict still exists in committed state.

    Args:
        session: Session the candidate writes are staged on.
        tenant: The tenant the identities belong to.
        detected_at: The run's start time, written to detected_at_utc.
        identities_in_conflict: A list of clusters the create pass could not
            create due to an email conflict.
    """
    deduped_cluster_snapshots = list(
        {
            identity_in_conflict.snapshot.cluster.identity_cluster_id: (
                identity_in_conflict.snapshot
            )
            for identity_in_conflict in identities_in_conflict
        }.values()
    )
    external_ids_that_belong_to_existing_identities = (
        _external_ids_that_belong_to_existing_identities(
            session=session, tenant=tenant, snapshots=deduped_cluster_snapshots
        )
    )
    uncreated_cluster_snapshots = [
        snapshot
        for snapshot in deduped_cluster_snapshots
        if not _cluster_already_belongs_to_an_identity(
            snapshot=snapshot,
            external_ids_that_belong_to_existing_identities=external_ids_that_belong_to_existing_identities,
        )
    ]
    contested_addresses_by_cluster_id = _contested_addresses_by_cluster_id(
        session=session,
        tenant=tenant,
        uncreated_cluster_snapshots=uncreated_cluster_snapshots,
    )
    clusters_to_flag: list[tuple[ClusterSnapshot, tuple[ContestedAddress, ...]]] = []
    for snapshot in uncreated_cluster_snapshots:
        contested_addresses = contested_addresses_by_cluster_id[
            snapshot.cluster.identity_cluster_id
        ]
        if not contested_addresses:
            # The hold came from a transaction that later rolled back, or
            # the owner dropped the address later in the run; either way no
            # committed identity claims the cluster's addresses, so
            # there is no conflict to review. The next run creates the
            # cluster or re-holds it from committed truth.
            logging.info(
                "Not flagging cluster [%s]: no committed identity owns its "
                "addresses.",
                snapshot.cluster.identity_cluster_id,
            )
            continue
        clusters_to_flag.append((snapshot, contested_addresses))
    identity_official_names, identity_external_ids = _official_names_and_external_ids(
        session=session,
        contested_addresses=[
            contested
            for _, contested_addresses in clusters_to_flag
            for contested in contested_addresses
        ],
    )
    pending_candidates_by_conflict = _candidates_by_conflict(
        session=session, tenant=tenant, status=CandidateStatus.PENDING
    )
    resolved_conflicts = set(
        _candidates_by_conflict(
            session=session, tenant=tenant, status=CandidateStatus.RESOLVED
        )
    )
    created_count = 0
    refreshed_count = 0
    suppressed_count = 0
    for snapshot, contested_addresses in clusters_to_flag:
        conflict = _Conflict.from_snapshot_and_contested_addresses(
            snapshot=snapshot, contested_addresses=contested_addresses
        )
        if conflict in resolved_conflicts:
            # A reviewer already answered this exact question (same contested
            # addresses, same cluster external ids); re-flagging it would
            # reopen a settled review.
            suppressed_count += 1
            continue
        cluster_external_ids = _cluster_external_ids_json(snapshot.cluster)
        review_context = _review_context_json(
            snapshot=snapshot,
            contested_addresses=contested_addresses,
            owning_identity_official_names=identity_official_names,
            owning_identity_external_ids=identity_external_ids,
        )
        refreshable_conflict = _find_refreshable_pending_candidate(
            uncreated_cluster_id=snapshot.cluster.identity_cluster_id,
            uncreated_cluster_external_ids=conflict.cluster_external_ids,
            pending_candidates_by_conflict=pending_candidates_by_conflict,
        )
        if refreshable_conflict is not None:
            # An earlier run held this same cluster and no reviewer has
            # resolved it yet. Refreshing detected_at_utc marks the candidate
            # as still proposed this run, so the stale-candidate cleanup
            # (retire_stale_candidates) retires only candidates no current
            # cluster proposes. The stored cluster snapshot, conflicts, and
            # evidence are overwritten with this run's. Popping the candidate
            # keeps a second held cluster overlapping the same row (two
            # clusters split from one previously held cluster) from silently
            # overwriting this refresh; it files its own row instead.
            pending_candidate = pending_candidates_by_conflict.pop(refreshable_conflict)
            pending_candidate.detected_at_utc = detected_at
            pending_candidate.cluster_id = snapshot.cluster.identity_cluster_id
            pending_candidate.cluster_external_ids = cluster_external_ids
            pending_candidate.review_context = review_context
            refreshed_count += 1
            continue
        session.add(
            schema.CreateCandidate(
                cluster_id=snapshot.cluster.identity_cluster_id,
                tenant=tenant,
                cluster_external_ids=cluster_external_ids,
                review_context=review_context,
                detected_at_utc=detected_at,
                status=CandidateStatus.PENDING,
            )
        )
        created_count += 1
    logging.info(
        "Flagged [%s] create candidates for tenant [%s]: [%s] new, [%s] "
        "re-detected with detected_at_utc refreshed, [%s] suppressed by an "
        "identical resolved candidate.",
        created_count + refreshed_count,
        tenant.value,
        created_count,
        refreshed_count,
        suppressed_count,
    )


def _external_ids_that_belong_to_existing_identities(
    *, session: Session, tenant: Tenant, snapshots: list[ClusterSnapshot]
) -> frozenset[tuple[str, str]]:
    """Returns the external ids that existing identities actively hold whose
    values appear among the given clusters' external ids.

    The query filters on external_id values alone, so a returned pair's
    id_type can differ from the cluster's; callers intersect against the
    clusters' own (id_type, external_id) pairs.
    """
    external_ids = {
        external_id.external_id
        for snapshot in snapshots
        for external_id in snapshot.cluster.external_ids
    }
    if not external_ids:
        return frozenset()
    rows = (
        session.query(schema.ExternalId.id_type, schema.ExternalId.external_id)
        .join(
            schema.Identity,
            schema.Identity.recidiviz_id == schema.ExternalId.recidiviz_id,
        )
        .filter(
            schema.Identity.tenant == tenant,
            schema.Identity.status != IdentityStatus.RETIRED,
            schema.ExternalId.is_active.is_(True),
            schema.ExternalId.external_id.in_(external_ids),
        )
        .all()
    )
    return frozenset((id_type.value, external_id) for id_type, external_id in rows)


def _cluster_already_belongs_to_an_identity(
    *,
    snapshot: ClusterSnapshot,
    external_ids_that_belong_to_existing_identities: frozenset[tuple[str, str]],
) -> bool:
    """Returns True if any of a cluster's external ids belong to an existing
    identity.

    How can that be, when the create pass only collects clusters it did NOT
    create? When a batch of creates fails, the create pass redoes that batch's
    clusters one at a time, so a cluster it did not create initially could get
    created on the redo (the identity owning its email was part of the same
    batch and rolled back with it, so the redo sees no conflict).
    """
    claimed_ids = {
        (external_id.id_type, external_id.external_id)
        for external_id in snapshot.cluster.external_ids
    } & external_ids_that_belong_to_existing_identities
    if claimed_ids:
        # External id values are PII, so the log carries only a count; the
        # cluster id is enough to find them.
        logging.warning(
            "Not flagging cluster [%s]: [%s] of its external ids already "
            "belong to an identity.",
            snapshot.cluster.identity_cluster_id,
            len(claimed_ids),
        )
        return True
    return False


def _contested_addresses_by_cluster_id(
    *,
    session: Session,
    tenant: Tenant,
    uncreated_cluster_snapshots: list[ClusterSnapshot],
) -> dict[str, tuple[ContestedAddress, ...]]:
    """Returns, for each uncreated cluster, who in the database as it stands
    right now owns the cluster's email addresses.

    When this function is called the flagger has a list of clusters the create
    pass refused to create. But all the create pass recorded was that each
    cluster was held, not why. That was deliberate: the create pass's
    knowledge came partly from transactions that may have rolled back, so
    anything it wrote down could be stale. This function re-derives the why
    from committed state.

    Let's say we have a cluster for Grace Hopper with cluster id 123 and
    email grace@fake.com and some other cluster for Ada Lovelace with cluster
    id 456 and email ada@fake.com. This function queries the database for any
    identities that own either hash(grace@fake.com) or hash(ada@fake.com).
    Say the answer that comes back is hash(grace@...) -> some identity's
    recidiviz_id, and nothing for hash(ada@...). The function then produces
    {123: (ContestedAddress(hash(grace@...), that recidiviz_id),), 456: ()}.
    """
    hashes_by_cluster_id: dict[str, list[str]] = {}
    for snapshot in uncreated_cluster_snapshots:
        seen_hashes: set[str] = set()
        ordered_hashes: list[str] = []
        for email in snapshot.cluster.emails:
            address_hash = normalized_email_hash(email.address)
            if address_hash in seen_hashes:
                continue
            seen_hashes.add(address_hash)
            ordered_hashes.append(address_hash)
        hashes_by_cluster_id[snapshot.cluster.identity_cluster_id] = ordered_hashes
    all_hashes = {
        address_hash
        for ordered_hashes in hashes_by_cluster_id.values()
        for address_hash in ordered_hashes
    }
    if not all_hashes:
        return {cluster_id: () for cluster_id in hashes_by_cluster_id}
    rows = (
        session.query(schema.Email.address_hash, schema.Email.recidiviz_id)
        .join(
            schema.Identity,
            schema.Identity.recidiviz_id == schema.Email.recidiviz_id,
        )
        .filter(
            schema.Identity.tenant == tenant,
            schema.Identity.status != IdentityStatus.RETIRED,
            schema.Email.address_hash.in_(all_hashes),
        )
        # An address is expected to belong to at most one identity per
        # tenant. Ordering makes the choice deterministic if that is ever
        # violated: the last row per hash wins, so the highest recidiviz_id.
        .order_by(schema.Email.recidiviz_id)
        .all()
    )
    owners_by_hash = dict(rows)
    return {
        cluster_id: tuple(
            ContestedAddress(
                address_hash=address_hash,
                owning_identity_recidiviz_id=owners_by_hash[address_hash],
            )
            for address_hash in ordered_hashes
            if address_hash in owners_by_hash
        )
        for cluster_id, ordered_hashes in hashes_by_cluster_id.items()
    }


def _official_names_and_external_ids(
    *,
    session: Session,
    contested_addresses: list[ContestedAddress],
) -> tuple[
    dict[uuid.UUID, dict[str, str | None]], dict[uuid.UUID, set[tuple[str, str]]]
]:
    """Returns the official name and external ids of each identity that owns
    one of the given contested addresses, keyed by recidiviz_id.
    """
    owning_identity_recidiviz_ids = frozenset(
        contested.owning_identity_recidiviz_id for contested in contested_addresses
    )
    if not owning_identity_recidiviz_ids:
        return {}, {}
    identity_official_names = _official_names_by_recidiviz_id(
        session=session, recidiviz_ids=owning_identity_recidiviz_ids
    )
    identity_external_ids = active_external_ids_by_recidiviz_id(
        session=session, recidiviz_ids=owning_identity_recidiviz_ids
    )
    return identity_official_names, identity_external_ids


def _official_names_by_recidiviz_id(
    *, session: Session, recidiviz_ids: frozenset[uuid.UUID]
) -> dict[uuid.UUID, dict[str, str | None]]:
    """Returns a map that links the given Recidiviz IDs to the OFFICIAL names
    associated with them. An identity with several OFFICIAL names gets one,
    picked deterministically by the (surname, given_name) ordering.
    """
    if not recidiviz_ids:
        return {}
    rows = (
        session.query(
            schema.Name.recidiviz_id, schema.Name.given_name, schema.Name.surname
        )
        .filter(
            schema.Name.recidiviz_id.in_(recidiviz_ids),
            schema.Name.use == NameUse.OFFICIAL,
        )
        .order_by(schema.Name.surname, schema.Name.given_name)
        .all()
    )
    official_names_by_recidiviz_id: dict[uuid.UUID, dict[str, str | None]] = {}
    for recidiviz_id, given_name, surname in rows:
        if recidiviz_id in official_names_by_recidiviz_id:
            continue
        official_names_by_recidiviz_id[recidiviz_id] = {
            "given_name": given_name,
            "surname": surname,
        }
    return official_names_by_recidiviz_id


def _candidates_by_conflict(
    *, session: Session, tenant: Tenant, status: CandidateStatus
) -> dict[_Conflict, schema.CreateCandidate]:
    """Returns the tenant's create candidates with the given status, keyed by
    the conflict each row recorded.
    """
    candidates = (
        session.query(schema.CreateCandidate)
        .filter(
            schema.CreateCandidate.tenant == tenant,
            schema.CreateCandidate.status == status,
        )
        # Oldest first, so the overlap scan in
        # _find_refreshable_pending_candidate picks deterministically.
        .order_by(schema.CreateCandidate.id)
        .all()
    )
    return {
        _Conflict.from_candidate_row(candidate): candidate for candidate in candidates
    }


def _review_context_json(
    *,
    snapshot: ClusterSnapshot,
    contested_addresses: tuple[ContestedAddress, ...],
    owning_identity_official_names: dict[uuid.UUID, dict[str, str | None]],
    owning_identity_external_ids: dict[uuid.UUID, set[tuple[str, str]]],
) -> dict[str, object]:
    """Returns the JSONB review context to be stored when writing a
    CreateCandidate to the database.

    For a cluster with name Ada Lovelace whose one email already belongs to Ada
    Other (external id A1):
        {
            "contested_addresses": [
                {
                    "address_hash": "<hash of the shared address>",
                    "owning_identity_recidiviz_id": "<Ada Other's recidiviz_id>",
                    "owning_identity_official_name": {
                        "given_name": "Ada", "surname": "Other"
                    },
                    "owning_identity_external_ids": [
                        {"id_type": "<ID_TYPE>", "external_id": "A1"}
                    ],
                }
            ],
            "uncreated_cluster_name": {"given_name": "Ada", "surname": "Lovelace"},
        }
    """
    cluster_name = snapshot.cluster.name
    return {
        "contested_addresses": [
            {
                "address_hash": contested.address_hash,
                "owning_identity_recidiviz_id": str(
                    contested.owning_identity_recidiviz_id
                ),
                "owning_identity_official_name": owning_identity_official_names.get(
                    contested.owning_identity_recidiviz_id
                ),
                "owning_identity_external_ids": [
                    {"id_type": id_type, "external_id": external_id}
                    for id_type, external_id in sorted(
                        owning_identity_external_ids.get(
                            contested.owning_identity_recidiviz_id, set()
                        )
                    )
                ],
            }
            for contested in contested_addresses
        ],
        "uncreated_cluster_name": (
            {
                "given_name": cluster_name.given_name,
                "surname": cluster_name.surname,
            }
            if cluster_name is not None
            else None
        ),
    }


def _cluster_external_ids_json(cluster: IdentityCluster) -> list[dict[str, str]]:
    """Returns the JSONB list of a cluster's external ids."""
    return [
        {"id_type": external_id.id_type, "external_id": external_id.external_id}
        for external_id in cluster.external_ids
    ]


def _find_refreshable_pending_candidate(
    *,
    uncreated_cluster_id: str,
    uncreated_cluster_external_ids: frozenset[tuple[str, str]],
    pending_candidates_by_conflict: dict[_Conflict, schema.CreateCandidate],
) -> _Conflict | None:
    """Returns the conflict of the PENDING CreateCandidate for this cluster,
    if there is one, so the caller can update that row instead of inserting a
    second one about the same person.

    A candidate matches if its external ids overlap the cluster's. A
    candidate whose cluster_id equals this cluster's is preferred over an
    overlap match: when two old candidates both overlap (their clusters have
    since merged into this one), refreshing the other candidate would write
    this cluster_id into it and collide with the equal row on the
    one-PENDING-row-per-cluster_id unique index.
    """
    for candidate_conflict, candidate in pending_candidates_by_conflict.items():
        if candidate.cluster_id == uncreated_cluster_id:
            return candidate_conflict
    for candidate_conflict in pending_candidates_by_conflict:
        if candidate_conflict.cluster_external_ids & uncreated_cluster_external_ids:
            return candidate_conflict
    return None
