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
"""Identity Service import processor: loads a tenant's clustering results from
BigQuery into the service's Postgres state.

Cloud Tasks calls it through the internal processing endpoint after the enqueue
side (import_task_enqueuer) schedules the work.
"""
import datetime
import logging
import uuid
from collections import Counter, defaultdict
from collections.abc import Callable
from enum import Enum
from typing import TypeVar

import attr
from sqlalchemy import or_
from sqlalchemy.orm import Session

from recidiviz.common.constants.identity import IdentityStatus
from recidiviz.common.constants.tenants import Tenant
from recidiviz.persistence.database.schema.identity import schema
from recidiviz.persistence.database.schema_type import SchemaType
from recidiviz.persistence.database.session_factory import SessionFactory
from recidiviz.persistence.database.sqlalchemy_database_key import SQLAlchemyDatabaseKey
from recidiviz.services.identity.import_processing.bq_snapshot_reader import (
    ClusterSnapshot,
    read_cluster_snapshots,
)
from recidiviz.services.identity.import_processing.create_candidate_flagger import (
    IdentityInConflict,
    cluster_has_contested_email,
    flag_create_candidates,
)
from recidiviz.services.identity.import_processing.create_pass import (
    build_identity_rows,
)
from recidiviz.services.identity.import_processing.demographic_guard import (
    DemographicGuard,
)
from recidiviz.services.identity.import_processing.merge_candidate_flagger import (
    MergeToConsider,
    flag_merge_candidates,
)
from recidiviz.services.identity.import_processing.split_candidate_flagger import (
    BlockedSplit,
    SplitToConsider,
    active_external_ids_by_recidiviz_id,
    build_cluster_groups,
    flag_split_candidates,
)
from recidiviz.services.identity.import_processing.split_pass import (
    apply_identity_split,
    find_split_blockers,
)
from recidiviz.services.identity.import_processing.stale_candidate_cleanup_pass import (
    retire_stale_candidates,
)
from recidiviz.services.identity.import_processing.update_pass import (
    apply_identity_update,
)

_IDENTITY_DATABASE_KEY = SQLAlchemyDatabaseKey.for_schema(SchemaType.IDENTITY)

# The identities table's child tables, which reference identities.recidiviz_id
# without ON DELETE CASCADE and so must be cleared before their identities rows.
_IDENTITY_CHILD_TABLES = (
    schema.ExternalId,
    schema.Name,
    schema.DateOfBirth,
    schema.Gender,
    schema.Race,
    schema.Sex,
    schema.Ethnicity,
    schema.PhoneNumber,
    schema.Email,
    schema.MergeCandidateIdentity,
    schema.SplitCandidate,
)

# Number of clusters written per transaction. Committing in chunks rather than
# per cluster bounds the round trips to Postgres, which is what keeps a
# large-tenant import inside the Cloud Tasks dispatch deadline; a failed chunk
# falls back to one transaction per cluster so a single bad cluster is still
# isolated.
_IMPORT_CHUNK_SIZE = 500

# One pass's unit of per-cluster work handed to _apply_clusters_in_chunks: an
# IdentityToCreate for the create pass, an IdentityToUpdate for the update pass.
_ClusterItemT = TypeVar("_ClusterItemT")


class _ImportPass(Enum):
    """The import pass a chunk of per-cluster work belongs to, named in
    failure logs."""

    CREATE = "create"
    UPDATE = "update"


@attr.define(frozen=True, kw_only=True)
class IdentityToCreate:
    """An identity to be created."""

    snapshot: ClusterSnapshot = attr.ib(
        validator=attr.validators.instance_of(ClusterSnapshot)
    )
    """The cluster to create the identity from."""


@attr.define(frozen=True, kw_only=True)
class IdentityToUpdate:
    """An identity to be updated."""

    recidiviz_id: uuid.UUID = attr.ib(validator=attr.validators.instance_of(uuid.UUID))
    """The identity's recidiviz_id. A single id, never several:
    _plan_cluster_actions routes a cluster matching more than one identity to
    flag_merge_candidates instead."""

    snapshot: ClusterSnapshot = attr.ib(
        validator=attr.validators.instance_of(ClusterSnapshot)
    )
    """The cluster to update the identity from."""


def process_import(
    *,
    tenant: Tenant,
    snapshot_timestamp: datetime.datetime,
    should_clear_first: bool,
) -> None:
    """Loads the given tenant's clustering results into the service's state.

    Reads the tenant's cluster snapshots from BigQuery, brings identities whose
    clusters have changed up to date, and creates identities for new clusters.

    The update pass runs before the create pass so both draw on one
    email-ownership map. The map only grows within a run, so an address an
    update drops stays unavailable for the rest of the run. An update that had
    to exclude an address does not record its cluster as applied, so the next
    run retries the cluster against a freshly built map and picks the address
    up once it is free.

    Never creates an identity for a cluster carrying an email another identity
    already owns. Instead, records it as a PENDING create candidate for human
    review (see create_candidate_flagger.py).

    Does not merge identities when a cluster matches two or more identities.
    Instead, records a PENDING merge candidate for human review
    (see merge_candidate_flagger.py).

    An existing identity whose active external ids appear in two or more
    clusters may represent two actual people. Before planning (the
    _plan_cluster_actions step that decides what to do with each cluster),
    the run auto-splits each such identity when no human decision stands in
    the way (see split_pass.py), so planning sees the post-split state and
    applies each cluster to its own identity in the same run. When a human
    merge or human-edited attributes block the split, the run records a
    PENDING split candidate for review instead (see
    split_candidate_flagger.py) and planning skips the identity's clusters.

    Once every pass has run, the run retires the tenant's PENDING candidates
    that no cluster proposed this time, so the review queues hold only live
    proposals (see stale_candidate_cleanup_pass.py). A clear-first run skips
    this: it cleared the tenant's existing candidates up front, and the only
    candidates its passes file (create candidates) carry this run's
    detected_at_utc, so none can be stale.

    Args:
        tenant: The tenant whose clustering results to load.
        snapshot_timestamp: Last-modified time of the tenant's identity cluster
            dataset as the enqueuer saw it, logged so a run can be traced to
            the data it read.
        should_clear_first: When true, deletes the tenant's existing
            identities up front (see _clear_tenant_identities), so every
            cluster is new and the create pass alone rebuilds the tenant's
            identities.
            When false, brings matched identities up to date in place and
            creates identities only for clusters matching none.
    """
    logging.info(
        "Processing identity import for tenant [%s], cluster data last modified "
        "[%s], should_clear_first [%s].",
        tenant.value,
        snapshot_timestamp.isoformat(),
        should_clear_first,
    )
    run_started_at = datetime.datetime.now(tz=datetime.timezone.utc)
    snapshots = read_cluster_snapshots(tenant)
    if should_clear_first:
        _clear_tenant_identities(tenant)
        identities_to_create = [
            IdentityToCreate(snapshot=snapshot) for snapshot in snapshots
        ]
        identities_to_update: list[IdentityToUpdate] = []
        # The tenant was just cleared, so it has no pre-existing emails.
        existing_email_owners: dict[str, uuid.UUID] = {}
    else:
        splits_to_consider = _splits_to_consider(tenant=tenant, snapshots=snapshots)
        blocked_splits = _split_identities(
            splits_to_consider=splits_to_consider, now=run_started_at
        )
        if blocked_splits:
            with SessionFactory.using_database(_IDENTITY_DATABASE_KEY) as session:
                flag_split_candidates(
                    session=session,
                    tenant=tenant,
                    detected_at=run_started_at,
                    blocked_splits=blocked_splits,
                )
        (
            identities_to_create,
            identities_to_update,
            merges_to_consider,
        ) = _plan_cluster_actions(tenant=tenant, snapshots=snapshots)
        if merges_to_consider:
            with SessionFactory.using_database(_IDENTITY_DATABASE_KEY) as session:
                flag_merge_candidates(
                    session=session,
                    tenant=tenant,
                    detected_at=run_started_at,
                    merges_to_consider=merges_to_consider,
                )
        existing_email_owners = _existing_email_owners(tenant)
    _update_identities(
        tenant=tenant,
        identities_to_update=identities_to_update,
        existing_email_owners=existing_email_owners,
    )
    identities_in_conflict = _create_identities(
        tenant=tenant,
        identities_to_create=identities_to_create,
        existing_email_owners=existing_email_owners,
    )
    if identities_in_conflict:
        with SessionFactory.using_database(_IDENTITY_DATABASE_KEY) as session:
            flag_create_candidates(
                session=session,
                tenant=tenant,
                detected_at=run_started_at,
                identities_in_conflict=identities_in_conflict,
            )
    if not should_clear_first:
        # A clear-first run rebuilt the tenant from scratch, so there are no
        # candidates left over from a prior run to retire; every candidate it
        # files (only create candidates) carries this run's detected_at_utc.
        with SessionFactory.using_database(_IDENTITY_DATABASE_KEY) as session:
            retire_stale_candidates(
                session=session,
                tenant=tenant,
                run_started_at=run_started_at,
            )


def _splits_to_consider(
    *, tenant: Tenant, snapshots: list[ClusterSnapshot]
) -> list[SplitToConsider]:
    """Returns a SplitToConsider for each of the tenant's identities whose
    active external ids appear in two or more of the given clusters.

    Such an identity may represent two actual people whose records were
    conflated; _split_identities splits or flags each one. This reads its own
    id map rather than sharing _plan_cluster_actions', because the auto-split
    pass runs between this detection and planning, and planning must see
    post-split state.
    """
    identity_ids_by_external_id = _identity_ids_by_external_id(tenant)
    snapshots_by_matched_recidiviz_id: dict[
        uuid.UUID, list[ClusterSnapshot]
    ] = defaultdict(list)
    for snapshot in snapshots:
        for recidiviz_id in _matched_recidiviz_ids(
            snapshot=snapshot,
            identity_ids_by_external_id=identity_ids_by_external_id,
        ):
            snapshots_by_matched_recidiviz_id[recidiviz_id].append(snapshot)
    return [
        SplitToConsider(recidiviz_id=recidiviz_id, snapshots=tuple(matched_snapshots))
        for recidiviz_id, matched_snapshots in snapshots_by_matched_recidiviz_id.items()
        if len(matched_snapshots) >= 2
    ]


def _split_identities(
    *, splits_to_consider: list[SplitToConsider], now: datetime.datetime
) -> list[BlockedSplit]:
    """Auto-splits each fractured identity (one whose active external ids
    appear in two or more of the run's clusters) that no human decision
    blocks, returning the blocked splits for flagging.

    Each split runs in its own transaction, so one failing split neither
    sinks the pass nor leaves a partial split. A failed split's identity
    stays fractured, planning skips its clusters (see _plan_cluster_actions),
    and the next run retries it.
    """
    if not splits_to_consider:
        return []
    blocked_splits: list[BlockedSplit] = []
    split_count = 0
    for split_to_consider in splits_to_consider:
        try:
            with SessionFactory.using_database(_IDENTITY_DATABASE_KEY) as session:
                active_external_ids = active_external_ids_by_recidiviz_id(
                    session=session,
                    recidiviz_ids=frozenset([split_to_consider.recidiviz_id]),
                )[split_to_consider.recidiviz_id]
                cluster_groups = build_cluster_groups(
                    snapshots=split_to_consider.snapshots,
                    active_external_ids=active_external_ids,
                )
                blockers = find_split_blockers(
                    session=session,
                    recidiviz_id=split_to_consider.recidiviz_id,
                    cluster_groups=cluster_groups,
                )
                if blockers:
                    blocked_splits.append(
                        BlockedSplit(
                            split_to_consider=split_to_consider, blockers=blockers
                        )
                    )
                    continue
                identity = (
                    session.query(schema.Identity)
                    .filter(
                        schema.Identity.recidiviz_id == split_to_consider.recidiviz_id
                    )
                    .one()
                )
                apply_identity_split(
                    session=session,
                    identity=identity,
                    cluster_groups=cluster_groups,
                    now=now,
                )
                split_count += 1
        except Exception:
            logging.exception(
                "Auto-split failed for identity [%s]; planning will skip its "
                "clusters this run and the next run will retry.",
                split_to_consider.recidiviz_id,
            )
    logging.info(
        "Of [%s] identities whose external ids span multiple clusters: "
        "[%s] auto-split, [%s] blocked and flagged for review, [%s] failed.",
        len(splits_to_consider),
        split_count,
        len(blocked_splits),
        len(splits_to_consider) - split_count - len(blocked_splits),
    )
    return blocked_splits


def _plan_cluster_actions(
    *, tenant: Tenant, snapshots: list[ClusterSnapshot]
) -> tuple[list[IdentityToCreate], list[IdentityToUpdate], list[MergeToConsider]]:
    """Matches each ClusterSnapshot against the tenant's existing identities
    and returns the action each cluster implies, as the identities_to_create,
    identities_to_update, and merges_to_consider lists described below. The
    rules:

    - A cluster matches an identity when the cluster carries an external id the
      identity holds as active; only the tenant's non-RETIRED identities count
      (see _identity_ids_by_external_id).

    - If a cluster matches no identity, it describes a person the service has
      not seen; this function adds an IdentityToCreate for it to the
      identities_to_create list.

    - If a cluster matches exactly one identity, and no other cluster matches
      that identity, it carries the latest version of that identity's data;
      this function adds an IdentityToUpdate for it to the
      identities_to_update list. A cluster whose hash equals the identity's
      last_cluster_hash is dropped instead (see _drop_unchanged_clusters): the
      identity already applied that exact cluster in an earlier run, so it
      implies no action.

    - If a cluster matches two or more identities, it is possible that two
      identities in the service are actually one person. Merging is not
      automated yet (it is the hardest-to-reverse operation in the system), so
      this function adds an MergeToConsider for the cluster to
      the merges_to_consider list; process_import records each
      as a PENDING merge candidate for human review (see
      merge_candidate_flagger.py) and does not otherwise apply the cluster.

    - If a cluster matches exactly one identity, but another cluster also
      matches that identity, the identity's external ids appear in more than
      one cluster and it may represent two actual people. This function skips
      the cluster and leaves the identity untouched, since applying it would
      replace the identity's attributes with values built from only some of
      its external ids. A successful auto-split leaves every identity's
      active ids within at most one cluster before this planning runs, so
      this case is the safety net for identities whose auto-split was blocked
      (recorded as PENDING split candidates) or failed this run.
    """
    identity_ids_by_external_id = _identity_ids_by_external_id(tenant)
    identities_to_create: list[IdentityToCreate] = []
    single_match_updates: list[IdentityToUpdate] = []
    merges_to_consider: list[MergeToConsider] = []
    matched_cluster_counts: Counter[uuid.UUID] = Counter()
    for snapshot in snapshots:
        matched_recidiviz_ids = _matched_recidiviz_ids(
            snapshot=snapshot,
            identity_ids_by_external_id=identity_ids_by_external_id,
        )
        matched_cluster_counts.update(matched_recidiviz_ids)
        if not matched_recidiviz_ids:
            identities_to_create.append(IdentityToCreate(snapshot=snapshot))
        elif len(matched_recidiviz_ids) == 1:
            single_match_updates.append(
                IdentityToUpdate(
                    recidiviz_id=matched_recidiviz_ids.pop(), snapshot=snapshot
                )
            )
        else:
            merges_to_consider.append(
                MergeToConsider(
                    recidiviz_ids=frozenset(matched_recidiviz_ids), snapshot=snapshot
                )
            )
    unshared_updates = [
        identity_to_update
        for identity_to_update in single_match_updates
        if matched_cluster_counts[identity_to_update.recidiviz_id] == 1
    ]
    skipped_shared_identity_cluster_count = len(single_match_updates) - len(
        unshared_updates
    )
    identities_to_update = _drop_unchanged_clusters(
        tenant=tenant, updates=unshared_updates
    )
    skipped_unchanged_cluster_count = len(unshared_updates) - len(identities_to_update)
    logging.info(
        "Of [%s] clusters for tenant [%s]: [%s] new, [%s] updating one existing "
        "identity, [%s] unchanged since their last import (skipped), [%s] matching "
        "multiple existing identities (flagged for merge review), [%s] sharing a "
        "matched identity with another cluster (skipped).",
        len(snapshots),
        tenant.value,
        len(identities_to_create),
        len(identities_to_update),
        skipped_unchanged_cluster_count,
        len(merges_to_consider),
        skipped_shared_identity_cluster_count,
    )
    return identities_to_create, identities_to_update, merges_to_consider


def _matched_recidiviz_ids(
    *,
    snapshot: ClusterSnapshot,
    identity_ids_by_external_id: dict[tuple[str, str], uuid.UUID],
) -> set[uuid.UUID]:
    """Returns the recidiviz_ids of the identities holding, as active, any
    external id the given cluster carries."""
    return {
        identity_ids_by_external_id[key]
        for external_id in snapshot.cluster.external_ids
        if (key := (external_id.id_type, external_id.external_id))
        in identity_ids_by_external_id
    }


def _identity_ids_by_external_id(
    tenant: Tenant,
) -> dict[tuple[str, str], uuid.UUID]:
    """Returns the recidiviz_id of the identity holding each active external
    id, over the tenant's non-RETIRED identities, keyed by
    (id_type value, external_id).

    Only active external ids count; an inactive row is left behind by a split
    and no longer associates its identity with the id for lookups. The unique
    index on active ids guarantees each key maps to exactly one identity.
    Keys are raw id_type strings so a snapshot carrying an unrecognized
    id_type matches nothing here and instead fails in the create pass, which
    isolates the bad cluster rather than aborting the run.
    """
    with SessionFactory.using_database(_IDENTITY_DATABASE_KEY) as session:
        rows = (
            session.query(
                schema.ExternalId.id_type,
                schema.ExternalId.external_id,
                schema.ExternalId.recidiviz_id,
            )
            .join(
                schema.Identity,
                schema.Identity.recidiviz_id == schema.ExternalId.recidiviz_id,
            )
            .filter(
                schema.Identity.tenant == tenant,
                schema.Identity.status != IdentityStatus.RETIRED,
                schema.ExternalId.is_active.is_(True),
            )
            .all()
        )
    return {
        (id_type.value, external_id): recidiviz_id
        for id_type, external_id, recidiviz_id in rows
    }


def _drop_unchanged_clusters(
    *,
    tenant: Tenant,
    updates: list[IdentityToUpdate],
) -> list[IdentityToUpdate]:
    """Returns the updates whose cluster changed since the identity's last
    successful import, per its stored last_cluster_hash."""
    if not updates:
        return []
    with SessionFactory.using_database(_IDENTITY_DATABASE_KEY) as session:
        last_cluster_hash_by_identity_id = dict(
            session.query(
                schema.Identity.recidiviz_id, schema.Identity.last_cluster_hash
            ).filter(schema.Identity.tenant == tenant)
        )
    return [
        identity_to_update
        for identity_to_update in updates
        if last_cluster_hash_by_identity_id[identity_to_update.recidiviz_id]
        != identity_to_update.snapshot.stored_cluster_hash
    ]


def _existing_email_owners(tenant: Tenant) -> dict[str, uuid.UUID]:
    """Returns a map that links the hash of each email attached to the
    tenant's non-RETIRED identities to the recidiviz_id of the identity that
    owns it."""
    with SessionFactory.using_database(_IDENTITY_DATABASE_KEY) as session:
        rows = (
            session.query(schema.Email.address_hash, schema.Email.recidiviz_id)
            .join(
                schema.Identity,
                schema.Identity.recidiviz_id == schema.Email.recidiviz_id,
            )
            .filter(
                schema.Identity.tenant == tenant,
                schema.Identity.status != IdentityStatus.RETIRED,
            )
            .all()
        )
    return dict(rows)


def _update_identities(
    *,
    tenant: Tenant,
    identities_to_update: list[IdentityToUpdate],
    existing_email_owners: dict[str, uuid.UUID],
) -> None:
    """Brings each identity up to date with its cluster.

    Hands the updates to _apply_clusters_in_chunks, which commits them in
    chunks and retries a failed chunk one cluster at a time, so one bad
    cluster cannot block the rest.

    Args:
        tenant: The tenant the clusters belong to, named in failure logs.
        identities_to_update: The updates to apply. _plan_cluster_actions has
            already dropped clusters unchanged since their last import, so
            every entry here needs work.
        existing_email_owners: A map that links the hash of each email attached
            to the tenant's non-RETIRED identities to the recidiviz_id of
            the identity that owns it.
    """
    if not identities_to_update:
        return
    now = datetime.datetime.now(tz=datetime.timezone.utc)
    guard = DemographicGuard()

    def apply_update(
        session: Session,
        identity_to_update: IdentityToUpdate,
        existing_email_owners: dict[str, uuid.UUID],
        email_owners_to_be_added: dict[str, uuid.UUID],
    ) -> None:
        _update_identity_in_session(
            session=session,
            snapshot=identity_to_update.snapshot,
            recidiviz_id=identity_to_update.recidiviz_id,
            guard=guard,
            now=now,
            existing_email_owners=existing_email_owners,
            email_owners_to_be_added=email_owners_to_be_added,
        )

    _apply_clusters_in_chunks(
        tenant=tenant,
        import_pass=_ImportPass.UPDATE,
        items=identities_to_update,
        existing_email_owners=existing_email_owners,
        apply_item=apply_update,
        cluster_id_of=lambda identity_to_update: (
            identity_to_update.snapshot.cluster.identity_cluster_id
        ),
    )


def _update_identity_in_session(
    *,
    session: Session,
    snapshot: ClusterSnapshot,
    recidiviz_id: uuid.UUID,
    guard: DemographicGuard,
    now: datetime.datetime,
    existing_email_owners: dict[str, uuid.UUID],
    email_owners_to_be_added: dict[str, uuid.UUID],
) -> None:
    """Applies one cluster's update to its identity on the given session,
    unless the demographic guard blocks it.

    A block deliberately holds back the entire update, the additive external-id
    adds included, so a cluster is always applied whole or not at all.
    """
    identity = (
        session.query(schema.Identity)
        .filter(schema.Identity.recidiviz_id == recidiviz_id)
        .one()
    )
    if not guard.allows_update(identity=identity, cluster=snapshot.cluster):
        # TODO(OBT-37727): Create a PENDING update_attribute_candidates row
        # here instead of only logging.
        logging.info(
            "Demographic guard blocked the update for cluster [%s]; skipping.",
            snapshot.cluster.identity_cluster_id,
        )
        return
    apply_identity_update(
        session=session,
        identity=identity,
        snapshot=snapshot,
        now=now,
        existing_email_owners=existing_email_owners,
        email_owners_to_be_added=email_owners_to_be_added,
    )
    if identity.skip_demographic_guard:
        # Only apply_identity_split sets this flag, so an auto-split left this
        # identity expecting one corrective update to pass the guard. That
        # update just ran; clearing the flag keeps future updates guarded.
        identity.skip_demographic_guard = False


def _create_identities(
    *,
    tenant: Tenant,
    identities_to_create: list[IdentityToCreate],
    existing_email_owners: dict[str, uuid.UUID],
) -> list[IdentityInConflict]:
    """Creates one identity per cluster through _apply_clusters_in_chunks,
    which chunks the transactions and isolates failing clusters.

    Does not create an identity if the cluster carries an email another
    identity already owns, as the new identity might represent the same
    person. Instead, it returns it as an IdentityInConflict for
    flag_create_candidates to record, which recomputes the conflict from
    committed state.

    Args:
        tenant: The tenant the clusters belong to, named in failure logs.
        identities_to_create: The clusters to create identities from.
        existing_email_owners: A map that links the hash of each email attached
            to the tenant's non-RETIRED identities to the recidiviz_id of
            the identity that owns it.
    """
    now = datetime.datetime.now(tz=datetime.timezone.utc)
    identities_in_conflict: list[IdentityInConflict] = []

    def apply_creation(
        session: Session,
        identity_to_create: IdentityToCreate,
        existing_email_owners: dict[str, uuid.UUID],
        email_owners_to_be_added: dict[str, uuid.UUID],
    ) -> None:
        if cluster_has_contested_email(
            identity_to_create.snapshot.cluster,
            existing_email_owners=existing_email_owners,
            email_owners_to_be_added=email_owners_to_be_added,
        ):
            # This list lives outside the database transaction, so if the
            # transaction later rolls back the entry stays, and the
            # cluster-by-cluster retry can append the same cluster a second
            # time. flag_create_candidates dedupes and recomputes the
            # conflicts from committed state.
            identities_in_conflict.append(
                IdentityInConflict(snapshot=identity_to_create.snapshot)
            )
            return
        session.add_all(
            build_identity_rows(
                snapshot=identity_to_create.snapshot,
                now=now,
                existing_email_owners=existing_email_owners,
                email_owners_to_be_added=email_owners_to_be_added,
            )
        )

    _apply_clusters_in_chunks(
        tenant=tenant,
        import_pass=_ImportPass.CREATE,
        items=identities_to_create,
        existing_email_owners=existing_email_owners,
        apply_item=apply_creation,
        cluster_id_of=lambda identity_to_create: (
            identity_to_create.snapshot.cluster.identity_cluster_id
        ),
    )
    return identities_in_conflict


def _apply_clusters_in_chunks(
    *,
    tenant: Tenant,
    import_pass: _ImportPass,
    items: list[_ClusterItemT],
    existing_email_owners: dict[str, uuid.UUID],
    apply_item: Callable[
        [Session, _ClusterItemT, dict[str, uuid.UUID], dict[str, uuid.UUID]], None
    ],
    cluster_id_of: Callable[[_ClusterItemT], str],
) -> None:
    """Applies one pass's per-cluster items, _IMPORT_CHUNK_SIZE items per
    transaction. A chunk whose transaction fails is retried one item per
    transaction, so a single bad cluster is isolated and logged while the rest
    of the chunk still lands.

    Each committed transaction folds the email owners it staged into
    existing_email_owners so later transactions exclude them; a failed
    transaction rolls back and leaves the map untouched.

    Args:
        tenant: The tenant the clusters belong to, named in failure logs.
        import_pass: The import pass the items belong to, named in failure logs.
        items: The pass's per-cluster units of work.
        existing_email_owners: A map that links the hash of each email attached
            to the tenant's non-RETIRED identities to the recidiviz_id of
            the identity that owns it.
            Grows as transactions commit.
        apply_item: Stages one item's writes; called with the session, the
            item, existing_email_owners, and the transaction's staged email
            owner map.
        cluster_id_of: Returns the item's cluster id, named in failure logs.
    """
    for chunk_start in range(0, len(items), _IMPORT_CHUNK_SIZE):
        chunk = items[chunk_start : chunk_start + _IMPORT_CHUNK_SIZE]
        email_owners_to_be_added: dict[str, uuid.UUID] = {}
        try:
            with SessionFactory.using_database(_IDENTITY_DATABASE_KEY) as session:
                for item in chunk:
                    apply_item(
                        session, item, existing_email_owners, email_owners_to_be_added
                    )
        except Exception:
            logging.exception(
                "Failed to apply a chunk of [%s] clusters in the [%s] pass for "
                "tenant [%s] in one transaction; retrying the chunk one cluster "
                "at a time.",
                len(chunk),
                import_pass.value,
                tenant.value,
            )
            _apply_clusters_individually(
                tenant=tenant,
                import_pass=import_pass,
                chunk=chunk,
                existing_email_owners=existing_email_owners,
                apply_item=apply_item,
                cluster_id_of=cluster_id_of,
            )
            continue
        existing_email_owners |= email_owners_to_be_added


def _apply_clusters_individually(
    *,
    tenant: Tenant,
    import_pass: _ImportPass,
    chunk: list[_ClusterItemT],
    existing_email_owners: dict[str, uuid.UUID],
    apply_item: Callable[
        [Session, _ClusterItemT, dict[str, uuid.UUID], dict[str, uuid.UUID]], None
    ],
    cluster_id_of: Callable[[_ClusterItemT], str],
) -> None:
    """Applies each item in its own transaction, isolating a failing cluster."""
    for item in chunk:
        email_owners_to_be_added: dict[str, uuid.UUID] = {}
        try:
            with SessionFactory.using_database(_IDENTITY_DATABASE_KEY) as session:
                apply_item(
                    session, item, existing_email_owners, email_owners_to_be_added
                )
        except Exception:
            logging.exception(
                "Failed to apply cluster [%s] in the [%s] pass for tenant [%s]; "
                "continuing with the remaining clusters.",
                cluster_id_of(item),
                import_pass.value,
                tenant.value,
            )
            continue
        existing_email_owners |= email_owners_to_be_added


def _clear_tenant_identities(tenant: Tenant) -> None:
    """Deletes the tenant's identities, all of their child rows (including
    split candidates), the tenant's merge and create candidates, and its
    no-merge pairs.

    Runs when an import is processed with should_clear_first, so that the
    create pass alone rebuilds the tenant's identities from its clustering
    results; with the database empty, every cluster is new. A clear-first run
    regenerates the tenant's recidiviz_ids, so no caller may persist them
    across one. Merge candidates and no-merge pairs reference identity rows the
    clear deletes, so the clear deletes them too — including human-recorded
    no-merge pairs, one more reason clear-first is temporary. Create candidates
    name owning identities in their review_context, so they go for the
    same reason; the run's flagging pass re-files the conflicts that still exist.

    The update_attribute_candidates table is left untouched; it stays empty
    until the pass that writes it exists.
    """
    with SessionFactory.using_database(_IDENTITY_DATABASE_KEY) as session:
        tenant_identity_ids = (
            session.query(schema.Identity.recidiviz_id)
            .filter(schema.Identity.tenant == tenant)
            .scalar_subquery()
        )
        for child_table in _IDENTITY_CHILD_TABLES:
            session.query(child_table).filter(
                child_table.recidiviz_id.in_(tenant_identity_ids)
            ).delete(synchronize_session=False)
        # The child-table loop above already removed the candidates'
        # identity link rows, so the candidate rows themselves can go.
        session.query(schema.MergeCandidate).filter(
            schema.MergeCandidate.tenant == tenant
        ).delete(synchronize_session=False)
        session.query(schema.CreateCandidate).filter(
            schema.CreateCandidate.tenant == tenant
        ).delete(synchronize_session=False)
        session.query(schema.NoMerge).filter(
            or_(
                schema.NoMerge.recidiviz_id_a.in_(tenant_identity_ids),
                schema.NoMerge.recidiviz_id_b.in_(tenant_identity_ids),
            )
        ).delete(synchronize_session=False)
        deleted_identity_count = (
            session.query(schema.Identity)
            .filter(schema.Identity.tenant == tenant)
            .delete(synchronize_session=False)
        )
    logging.info(
        "Cleared [%s] existing identities for tenant [%s] before import.",
        deleted_identity_count,
        tenant.value,
    )
