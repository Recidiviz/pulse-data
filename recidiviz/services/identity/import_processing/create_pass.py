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
"""Create pass of the Identity Service import: builds the rows for a new
identity from a cluster."""
import datetime
import uuid

from recidiviz.common.constants.identity import IdentityStatus
from recidiviz.persistence.database.schema.identity import schema
from recidiviz.services.identity.import_processing.bq_snapshot_reader import (
    ClusterSnapshot,
)
from recidiviz.services.identity.import_processing.create_candidate_flagger import (
    cluster_has_contested_email,
)
from recidiviz.services.identity.import_processing.external_id_flag_resolver import (
    resolve_display_and_stable_id_flags,
)
from recidiviz.services.identity.import_processing.identity_child_rows import (
    build_attribute_rows,
    build_external_id_rows,
)


def build_identity_rows(
    *,
    snapshot: ClusterSnapshot,
    now: datetime.datetime,
    existing_email_owners: dict[str, uuid.UUID],
    email_owners_to_be_added: dict[str, uuid.UUID],
) -> list[schema.IdentityBase]:
    """Builds the rows for a new identity from a cluster.

    An identity consists of one row in the identities table, plus one row for
    each value the cluster carries in the appropriate child table: an
    external_ids row per external id, a names row per name, an emails row per
    address, and so on. See identity_child_rows for the full mapping. The
    external id rows carry the display/stable id flags resolved over the
    cluster's ids (see external_id_flag_resolver).

    The identity stores the pipeline's cluster_hash as last_cluster_hash so
    the update pass skips the cluster on the next import if it is unchanged.

    TODO(OBT-50191): POST /identities creates identities through
    IdentityServiceQuerier.create_identity and the domain types instead of
    building ORM rows directly. Unify the two creation paths without giving up
    this pass's chunked commits and in-memory email dedupe.

    The caller adds the returned rows to a session and controls the transaction
    boundary.

    Args:
        snapshot: The cluster to build rows for, carrying the pipeline's hash.
        now: Timestamp stamped on the identity and its attribute rows.
        existing_email_owners: A map that links the hash of each email attached
            to the tenant's non-RETIRED identities to the recidiviz_id of
            the identity that owns it.
            Grows as transactions commit.
        email_owners_to_be_added: A map that links address hashes claimed in the
            current, not-yet-committed transaction to their owners'
            recidiviz_ids.
    """
    cluster = snapshot.cluster
    if cluster_has_contested_email(
        cluster,
        existing_email_owners=existing_email_owners,
        email_owners_to_be_added=email_owners_to_be_added,
    ):
        raise ValueError(
            f"Cluster [{cluster.identity_cluster_id}] carries an email "
            f"another identity owns. The create pass should have held this "
            f"cluster instead of creating it; this is a bug in the "
            f"cluster_has_contested_email check or its callers."
        )
    recidiviz_id = uuid.uuid4()
    rows: list[schema.IdentityBase] = [
        schema.Identity(
            recidiviz_id=recidiviz_id,
            created_utc=now,
            last_updated_utc=now,
            tenant=cluster.tenant,
            person_type=cluster.person_type,
            status=IdentityStatus.ACTIVE,
            merged_into=None,
            last_cluster_hash=snapshot.stored_cluster_hash,
        )
    ]
    external_id_rows = build_external_id_rows(cluster, recidiviz_id=recidiviz_id)
    resolve_display_and_stable_id_flags(
        tenant=cluster.tenant, external_id_rows=external_id_rows
    )
    rows.extend(external_id_rows)
    rows.extend(
        build_attribute_rows(
            cluster,
            recidiviz_id=recidiviz_id,
            now=now,
            emails_to_add=cluster.emails,
            email_owners_to_be_added=email_owners_to_be_added,
        )
    )
    return rows
