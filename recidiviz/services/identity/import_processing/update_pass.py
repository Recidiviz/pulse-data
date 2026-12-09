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
"""Update pass of the Identity Service import: brings an existing identity up
to date with its cluster."""
import datetime
import logging
import uuid

from sqlalchemy.orm import Session

from recidiviz.common.constants.identity import SourceType
from recidiviz.persistence.database.schema.identity import schema
from recidiviz.persistence.entity.identity.identity_cluster_entities import (
    IdentityCluster,
    IdentityClusterEmail,
)
from recidiviz.services.identity.import_processing.bq_snapshot_reader import (
    ClusterSnapshot,
)
from recidiviz.services.identity.import_processing.external_id_flag_resolver import (
    resolve_display_and_stable_id_flags,
)
from recidiviz.services.identity.import_processing.identity_child_rows import (
    ATTRIBUTE_ROW_TYPES,
    build_attribute_rows,
    build_external_id_rows,
)
from recidiviz.utils.user_hash import normalized_email_hash

# The attribute tables whose rows carry canonical/canonical_locked flags, derived
# from the schema so a table that gains the flags is never missed here; missing
# one would let an update delete rows a human pinned.
_CANONICAL_LOCKABLE_TABLES = tuple(
    table for table in ATTRIBUTE_ROW_TYPES if hasattr(table, "canonical_locked")
)


# TODO(OBT-50382): This issues several queries per identity. If production-scale
# runs show it is a bottleneck, refactor to operate on a batch of identities and
# snapshots so the queries batch at the DB level, falling back to batches of size
# 1 when a batch fails.
def apply_identity_update(
    *,
    session: Session,
    identity: schema.Identity,
    snapshot: ClusterSnapshot,
    now: datetime.datetime,
    existing_email_owners: dict[str, uuid.UUID],
    email_owners_to_be_added: dict[str, uuid.UUID],
) -> None:
    """Brings an identity up to date with its matching cluster snapshot.

    Adds any external ids the identity lacks, never removing any, re-resolves
    the display/stable id flags over the identity's resulting external id set
    (a newly added id can displace the previous display or stable id of its
    type), replaces its EXTERNAL_DATA_SYSTEM attribute rows with the cluster's
    values (a row a human has pinned via canonical_locked survives untouched),
    and makes the identity's person_type match the cluster's, logging a
    warning when that changes it.

    Stages every change on the given session; the caller controls the
    transaction boundary. Writes the snapshot's stored cluster hash to
    last_cluster_hash so the next run skips the cluster if it is unchanged,
    unless an email had to be excluded: a partially applied cluster is not
    recorded as applied, so the next run retries it.

    Args:
        session: Session the identity is attached to and changes are staged on.
        identity: The identity to bring up to date.
        snapshot: The cluster whose values the identity should carry.
        now: Timestamp stamped on the identity and its new attribute rows.
        existing_email_owners: A map that links the hash of each email attached
            to the tenant's non-RETIRED identities to the recidiviz_id of
            the identity that owns it.
            Grows as transactions commit.
        email_owners_to_be_added: A map that links address hashes claimed in the
            current, not-yet-committed transaction to their owners'
            recidiviz_ids.
    """
    cluster = snapshot.cluster
    external_id_rows = _add_missing_external_ids(
        session=session, cluster=cluster, recidiviz_id=identity.recidiviz_id
    )
    # Resolution can move a flag between rows, and the partial unique indexes
    # on the flags are checked per row as writes land, in an order we don't
    # control, so the gaining row's TRUE can land while the losing row still
    # carries TRUE. Clear every flag and flush first so the resolver's flag
    # writes are the only TRUEs the indexes ever see in flight.
    for row in external_id_rows:
        row.is_current_display_id_for_type = False
        row.is_stable_id_for_type = False
    session.flush()
    resolve_display_and_stable_id_flags(
        tenant=cluster.tenant, external_id_rows=external_id_rows
    )
    excluded_contested_email = _replace_external_data_system_attributes(
        session=session,
        cluster=cluster,
        recidiviz_id=identity.recidiviz_id,
        now=now,
        existing_email_owners=existing_email_owners,
        email_owners_to_be_added=email_owners_to_be_added,
    )
    if identity.person_type is not cluster.person_type:
        # A flip means the tenant's ingest views reclassified the person; apply
        # it, but loudly, since products treat JII and staff differently.
        logging.warning(
            "Import is changing the person type of identity [%s] from [%s] to [%s].",
            identity.recidiviz_id,
            identity.person_type.value,
            cluster.person_type.value,
        )
        identity.person_type = cluster.person_type
    if excluded_contested_email:
        # The cluster was only partially applied, so do not record it as
        # applied: the next run then reprocesses it against a freshly built
        # ownership map, picking up a since-freed address or excluding (and
        # logging) a still-contested one again. Clearing the hash, rather
        # than leaving the previous run's, matters because cluster contents
        # can revert: a cluster that returns to exactly its previously
        # applied form would match the leftover hash and be skipped, even
        # though the identity still carries this run's partial result.
        identity.last_cluster_hash = None
        logging.info(
            "Not recording cluster [%s] as applied: an email was excluded, "
            "so the next run retries it.",
            cluster.identity_cluster_id,
        )
    else:
        identity.last_cluster_hash = snapshot.stored_cluster_hash
    identity.last_updated_utc = now


def _add_missing_external_ids(
    *, session: Session, cluster: IdentityCluster, recidiviz_id: uuid.UUID
) -> list[schema.ExternalId]:
    """Adds an active ExternalId row for each cluster external id the identity
    lacks. Returns the identity's resulting complete row list, the pre-existing
    rows (active and not) plus the rows just added, so the caller can resolve
    the display/stable id flags over the full set.

    External ids are additive: an id already on the identity, active or not, is
    left as is, and ids on the identity but absent from the cluster are never
    removed.
    """
    existing_rows = (
        session.query(schema.ExternalId)
        .filter(schema.ExternalId.recidiviz_id == recidiviz_id)
        .all()
    )
    existing_keys = {(row.id_type, row.external_id) for row in existing_rows}
    added_rows = [
        row
        for row in build_external_id_rows(cluster, recidiviz_id=recidiviz_id)
        if (row.id_type, row.external_id) not in existing_keys
    ]
    session.add_all(added_rows)
    return existing_rows + added_rows


def _replace_external_data_system_attributes(
    *,
    session: Session,
    cluster: IdentityCluster,
    recidiviz_id: uuid.UUID,
    now: datetime.datetime,
    existing_email_owners: dict[str, uuid.UUID],
    email_owners_to_be_added: dict[str, uuid.UUID],
) -> bool:
    """Replaces the identity's EXTERNAL_DATA_SYSTEM attribute rows with the
    cluster's values. Returns whether any of the cluster's emails was
    excluded because another identity owns it.

    A canonical_locked row is preserved and no replacement row of its type is
    written; the lock protects the human's selection in either direction, so a
    row pinned canonical=False also blocks the incoming value, leaving the
    identity with no canonical value of that type until someone unpins it.
    Only EXTERNAL_DATA_SYSTEM rows exist while import is the only writer; once
    other source types write locked rows, how a locked row of another source
    interacts with the incoming value is decided as part of cross-source
    canonical selection, which is deferred until PRODUCT_APP or ADMIN_OVERRIDE
    writers exist and there is more than one source to arbitrate between.
    """
    emails_to_add, excluded_contested_email = _split_off_contested_emails(
        cluster,
        recidiviz_id=recidiviz_id,
        existing_email_owners=existing_email_owners,
        email_owners_to_be_added=email_owners_to_be_added,
    )
    locked_tables = {
        table
        for table in _CANONICAL_LOCKABLE_TABLES
        if session.query(table)
        .filter(
            table.recidiviz_id == recidiviz_id,
            table.canonical_locked.is_(True),
        )
        .count()
    }
    for table in ATTRIBUTE_ROW_TYPES:
        delete_query = session.query(table).filter(
            table.recidiviz_id == recidiviz_id,
            table.source_type == SourceType.EXTERNAL_DATA_SYSTEM,
        )
        if table in _CANONICAL_LOCKABLE_TABLES:
            delete_query = delete_query.filter(table.canonical_locked.is_(False))
        delete_query.delete(synchronize_session=False)
    attribute_rows = build_attribute_rows(
        cluster,
        recidiviz_id=recidiviz_id,
        now=now,
        emails_to_add=emails_to_add,
        email_owners_to_be_added=email_owners_to_be_added,
    )
    session.add_all([row for row in attribute_rows if type(row) not in locked_tables])
    return excluded_contested_email


def _split_off_contested_emails(
    cluster: IdentityCluster,
    *,
    recidiviz_id: uuid.UUID,
    existing_email_owners: dict[str, uuid.UUID],
    email_owners_to_be_added: dict[str, uuid.UUID],
) -> tuple[tuple[IdentityClusterEmail, ...], bool]:
    """Returns the cluster emails this identity may take, plus whether any
    email was excluded because a different identity owns it.

    An address the identity itself owns is not contested; it keeps what it
    already has, under any source type. Excluding a contested address
    leaves this identity slightly incomplete, never duplicated, so it is only
    logged; the caller also declines to record the cluster as applied, so the
    next run retries it. TODO(OBT-57812): Revisit once durable address
    dispositions (pinning/suppression) exist for reviewers to record.
    """
    emails_to_add: list[IdentityClusterEmail] = []
    excluded_contested_email = False
    seen_hashes: set[str] = set()
    for email in cluster.emails:
        address_hash = normalized_email_hash(email.address)
        if address_hash in seen_hashes:
            continue
        seen_hashes.add(address_hash)
        if address_hash in existing_email_owners:
            owner = existing_email_owners[address_hash]
        elif address_hash in email_owners_to_be_added:
            owner = email_owners_to_be_added[address_hash]
        else:
            owner = None
        if owner is not None and owner != recidiviz_id:
            logging.warning(
                "Email on cluster [%s] already belongs to another identity in "
                "the tenant; excluding it from this identity.",
                cluster.identity_cluster_id,
            )
            excluded_contested_email = True
            continue
        emails_to_add.append(email)
    return tuple(emails_to_add), excluded_contested_email
