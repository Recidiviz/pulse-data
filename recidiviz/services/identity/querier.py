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
"""Data-access layer between the Identity Service Flask routes and the
Identity Postgres database. Methods return typed domain objects.
"""
import base64
import binascii
import datetime
import uuid
from collections import defaultdict
from typing import Protocol

from sqlalchemy import case, or_
from sqlalchemy.orm import Session

from recidiviz.common.constants.identity import (
    IdentifierType,
    IdentityStatus,
    ProductApp,
    SourceType,
)
from recidiviz.common.constants.tenants import Tenant
from recidiviz.persistence.database.database_entity import DatabaseEntity
from recidiviz.persistence.database.schema.identity import schema
from recidiviz.persistence.database.schema_type import SchemaType
from recidiviz.persistence.database.session_factory import SessionFactory
from recidiviz.persistence.database.sqlalchemy_database_key import SQLAlchemyDatabaseKey
from recidiviz.services.identity import types
from recidiviz.services.identity.exceptions import DuplicateIdentityException
from recidiviz.services.identity.resolution_helpers import resolve_surviving_ids
from recidiviz.utils.types import assert_type


def _to_external_id(row: schema.ExternalId) -> types.ExternalId:
    return types.ExternalId(
        external_id=row.external_id,
        id_type=row.id_type,
        is_active=row.is_active,
        is_current_display_id_for_type=row.is_current_display_id_for_type,
        is_stable_id_for_type=row.is_stable_id_for_type,
    )


class _SourcedRow(Protocol):
    """Structural type for the provenance columns shared by every sourced
    attribute schema row (Name, DateOfBirth, Gender, Race, Sex, Ethnicity,
    PhoneNumber, Email)."""

    source_type: SourceType
    source_product_app: ProductApp | None
    last_updated_utc: datetime.datetime


def _to_sourced_row(
    row: _SourcedRow, value: types.AttributeValue
) -> types.SourcedAttributeValue:
    """Wraps a leaf attribute value with the provenance columns shared by every
    sourced attribute row."""
    return types.SourcedAttributeValue(
        value=value,
        source_type=row.source_type,
        source_product_app=row.source_product_app,
        last_updated_utc=row.last_updated_utc,
    )


def _to_sourced_name(row: schema.Name) -> types.SourcedAttributeValue:
    return _to_sourced_row(
        row,
        types.Name(
            surname=row.surname,
            given_name=row.given_name,
            middle_names=list(row.middle_names),
            name_suffix=row.name_suffix,
            use=row.use,
        ),
    )


def _to_sourced_date_of_birth(row: schema.DateOfBirth) -> types.SourcedAttributeValue:
    return _to_sourced_row(
        row,
        types.DateOfBirth(
            date=row.date,
            canonical=row.canonical,
            canonical_locked=row.canonical_locked,
        ),
    )


def _to_sourced_gender(row: schema.Gender) -> types.SourcedAttributeValue:
    return _to_sourced_row(
        row,
        types.Gender(
            gender=row.gender,
            canonical=row.canonical,
            canonical_locked=row.canonical_locked,
        ),
    )


def _to_sourced_race(row: schema.Race) -> types.SourcedAttributeValue:
    return _to_sourced_row(row, types.Race(race=row.race))


def _to_sourced_sex(row: schema.Sex) -> types.SourcedAttributeValue:
    return _to_sourced_row(
        row,
        types.Sex(
            sex=row.sex,
            canonical=row.canonical,
            canonical_locked=row.canonical_locked,
        ),
    )


def _to_sourced_ethnicity(row: schema.Ethnicity) -> types.SourcedAttributeValue:
    return _to_sourced_row(
        row,
        types.Ethnicity(
            ethnicity=row.ethnicity,
            canonical=row.canonical,
            canonical_locked=row.canonical_locked,
        ),
    )


def _to_sourced_phone_number(row: schema.PhoneNumber) -> types.SourcedAttributeValue:
    return _to_sourced_row(
        row,
        types.PhoneNumber(
            number=row.number,
            type=row.type,
            preferred=row.preferred,
        ),
    )


def _to_sourced_email(row: schema.Email) -> types.SourcedAttributeValue:
    return _to_sourced_row(
        row,
        types.Email(
            address=row.address,
            address_hash=row.address_hash,
            preferred=row.preferred,
        ),
    )


def _to_identity(row: schema.Identity) -> types.Identity:
    """Builds a domain Identity from an ORM row, reading its eagerly-loaded
    child collections."""
    return types.Identity(
        recidiviz_id=row.recidiviz_id,
        tenant=row.tenant,
        person_type=row.person_type,
        status=row.status,
        merged_into=row.merged_into,
        last_cluster_hash=row.last_cluster_hash,
        skip_demographic_guard=row.skip_demographic_guard,
        created_utc=row.created_utc,
        last_updated_utc=row.last_updated_utc,
        external_ids=[_to_external_id(e) for e in row.external_ids],
        attributes=types.IdentityAttributes(
            names=[_to_sourced_name(n) for n in row.names],
            dates_of_birth=[_to_sourced_date_of_birth(d) for d in row.dates_of_birth],
            genders=[_to_sourced_gender(g) for g in row.genders],
            races=[_to_sourced_race(r) for r in row.races],
            sexes=[_to_sourced_sex(s) for s in row.sexes],
            ethnicities=[_to_sourced_ethnicity(e) for e in row.ethnicities],
            phone_numbers=[_to_sourced_phone_number(p) for p in row.phone_numbers],
            emails=[_to_sourced_email(e) for e in row.emails],
        ),
    )


def _to_identity_row(identity: types.Identity) -> schema.Identity:
    """Builds the ORM identities row for a domain Identity (children excluded)."""
    return schema.Identity(
        recidiviz_id=identity.recidiviz_id,
        created_utc=identity.created_utc,
        last_updated_utc=identity.last_updated_utc,
        tenant=identity.tenant,
        person_type=identity.person_type,
        status=identity.status,
        merged_into=identity.merged_into,
        last_cluster_hash=identity.last_cluster_hash,
        skip_demographic_guard=identity.skip_demographic_guard,
    )


def _sourced_row_kwargs(
    sourced: types.SourcedAttributeValue,
) -> dict[str, SourceType | ProductApp | None | datetime.datetime]:
    """Returns the provenance columns shared by every sourced attribute row, for
    splatting into a schema row constructor alongside its type-specific fields."""
    return {
        "source_type": sourced.source_type,
        "source_product_app": sourced.source_product_app,
        "last_updated_utc": sourced.last_updated_utc,
    }


def _to_child_rows(identity: types.Identity) -> list[DatabaseEntity]:
    """Builds the ORM rows for a domain Identity's external IDs and attributes."""
    rows: list[DatabaseEntity] = [
        schema.ExternalId(
            recidiviz_id=identity.recidiviz_id,
            external_id=external_id.external_id,
            id_type=external_id.id_type,
            is_active=external_id.is_active,
            is_current_display_id_for_type=external_id.is_current_display_id_for_type,
            is_stable_id_for_type=external_id.is_stable_id_for_type,
        )
        for external_id in identity.external_ids
    ]
    for sourced_name in identity.attributes.names:
        name = assert_type(sourced_name.value, types.Name)
        rows.append(
            schema.Name(
                recidiviz_id=identity.recidiviz_id,
                surname=name.surname,
                given_name=name.given_name,
                middle_names=list(name.middle_names),
                name_suffix=name.name_suffix,
                use=name.use,
                **_sourced_row_kwargs(sourced_name),
            )
        )
    for sourced_dob in identity.attributes.dates_of_birth:
        dob = assert_type(sourced_dob.value, types.DateOfBirth)
        rows.append(
            schema.DateOfBirth(
                recidiviz_id=identity.recidiviz_id,
                date=dob.date,
                canonical=dob.canonical,
                canonical_locked=dob.canonical_locked,
                **_sourced_row_kwargs(sourced_dob),
            )
        )
    for sourced_gender in identity.attributes.genders:
        gender = assert_type(sourced_gender.value, types.Gender)
        rows.append(
            schema.Gender(
                recidiviz_id=identity.recidiviz_id,
                gender=gender.gender,
                canonical=gender.canonical,
                canonical_locked=gender.canonical_locked,
                **_sourced_row_kwargs(sourced_gender),
            )
        )
    for sourced_race in identity.attributes.races:
        race = assert_type(sourced_race.value, types.Race)
        rows.append(
            schema.Race(
                recidiviz_id=identity.recidiviz_id,
                race=race.race,
                **_sourced_row_kwargs(sourced_race),
            )
        )
    for sourced_sex in identity.attributes.sexes:
        sex = assert_type(sourced_sex.value, types.Sex)
        rows.append(
            schema.Sex(
                recidiviz_id=identity.recidiviz_id,
                sex=sex.sex,
                canonical=sex.canonical,
                canonical_locked=sex.canonical_locked,
                **_sourced_row_kwargs(sourced_sex),
            )
        )
    for sourced_ethnicity in identity.attributes.ethnicities:
        ethnicity = assert_type(sourced_ethnicity.value, types.Ethnicity)
        rows.append(
            schema.Ethnicity(
                recidiviz_id=identity.recidiviz_id,
                ethnicity=ethnicity.ethnicity,
                canonical=ethnicity.canonical,
                canonical_locked=ethnicity.canonical_locked,
                **_sourced_row_kwargs(sourced_ethnicity),
            )
        )
    for sourced_phone in identity.attributes.phone_numbers:
        phone = assert_type(sourced_phone.value, types.PhoneNumber)
        rows.append(
            schema.PhoneNumber(
                recidiviz_id=identity.recidiviz_id,
                number=phone.number,
                type=phone.type,
                preferred=phone.preferred,
                **_sourced_row_kwargs(sourced_phone),
            )
        )
    for sourced_email in identity.attributes.emails:
        email = assert_type(sourced_email.value, types.Email)
        rows.append(
            schema.Email(
                recidiviz_id=identity.recidiviz_id,
                address=email.address,
                address_hash=email.address_hash,
                preferred=email.preferred,
                **_sourced_row_kwargs(sourced_email),
            )
        )
    return rows


def _to_attribute_conflict(row: schema.AttributeConflict) -> types.AttributeConflict:
    return types.AttributeConflict(
        attribute_type=row.attribute_type,
        retired_value=types.SourcedAttributeValue.from_dict(
            row.retired_value, attribute_type=row.attribute_type
        ),
        surviving_value=types.SourcedAttributeValue.from_dict(
            row.surviving_value, attribute_type=row.attribute_type
        ),
    )


def _to_merge_event(row: schema.MergeEvent) -> types.MergeEvent:
    return types.MergeEvent(
        surviving_id=row.surviving_id,
        retired_id=row.retired_id,
        trigger=row.trigger,
        requested_by=row.requested_by,
        timestamp_utc=row.timestamp_utc,
        conflicts=[_to_attribute_conflict(c) for c in row.conflicts],
    )


def _to_split_event(row: schema.SplitEvent) -> types.SplitEvent:
    # The moved external IDs and attributes are split across destinations by
    # new_recidiviz_id, so group them by destination before assembling.
    moved_external_ids: defaultdict[
        uuid.UUID, list[schema.SplitEventMovedExternalId]
    ] = defaultdict(list)
    for moved_external_id in row.moved_external_ids:
        moved_external_ids[moved_external_id.new_recidiviz_id].append(moved_external_id)

    moved_attributes: defaultdict[
        uuid.UUID, list[schema.SplitEventMovedAttribute]
    ] = defaultdict(list)
    for moved_attribute in row.moved_attributes:
        moved_attributes[moved_attribute.new_recidiviz_id].append(moved_attribute)

    return types.SplitEvent(
        original_id=row.original_id,
        trigger=row.trigger,
        requested_by=row.requested_by,
        timestamp_utc=row.timestamp_utc,
        destinations=[
            types.SplitDestination(
                new_recidiviz_id=new_identity.new_recidiviz_id,
                external_ids=[
                    types.ExternalId(
                        external_id=moved.external_id,
                        id_type=moved.id_type,
                        # The moved-external-id audit table records no is_active
                        # flag; a moved ID is active on its new identity.
                        is_active=True,
                        # The audit table records no display/stable flags
                        # either; the next import computes them.
                        is_current_display_id_for_type=None,
                        is_stable_id_for_type=None,
                    )
                    for moved in moved_external_ids[new_identity.new_recidiviz_id]
                ],
                attributes=[
                    types.SourcedAttributeValue.from_dict(
                        moved.attribute_value, attribute_type=moved.attribute_type
                    )
                    for moved in moved_attributes[new_identity.new_recidiviz_id]
                ],
            )
            for new_identity in row.new_identities
        ],
    )


def _resolve_surviving_identities(
    session: Session, recidiviz_ids: list[uuid.UUID]
) -> dict[uuid.UUID, types.Identity | None]:
    """Returns a mapping from each id in `recidiviz_ids` to its surviving ACTIVE
    Identity, or None if the id does not exist.
    Raises IdentityHistoryIntegrityException if a merged_into hop references a
    nonexistent record, or if a chain contains a cycle."""
    surviving_id_by_input = resolve_surviving_ids(session, recidiviz_ids)
    surviving_ids = set(filter(None, surviving_id_by_input.values()))
    surviving_rows = (
        session.query(schema.Identity)
        .filter(schema.Identity.recidiviz_id.in_(surviving_ids))
        .all()
        if surviving_ids
        else []
    )
    identity_by_id = {row.recidiviz_id: _to_identity(row) for row in surviving_rows}
    return {
        input_id: identity_by_id[surviving_id] if surviving_id is not None else None
        for input_id, surviving_id in surviving_id_by_input.items()
    }


# TODO(#18145): Replace _escape_like + ilike(escape="\\") with
#  icontains(value, autoescape=True) once we've upgraded to SQLAlchemy 2.
def _escape_like(value: str) -> str:
    """Escapes LIKE/ILIKE wildcard characters so a search substring is matched
    literally."""
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _encode_cursor(recidiviz_id: uuid.UUID) -> str:
    """Encodes the recidiviz_id of the last row on a search page as the opaque
    cursor returned to API callers."""
    return base64.urlsafe_b64encode(str(recidiviz_id).encode()).decode()


def _decode_cursor(cursor: str) -> uuid.UUID:
    """Decodes an opaque cursor produced by `_encode_cursor` back to the
    recidiviz_id of the last row on the previous page.

    Raises ValueError if `cursor` was not produced by `_encode_cursor`.
    """
    try:
        return uuid.UUID(base64.urlsafe_b64decode(cursor.encode()).decode())
    except (ValueError, TypeError, binascii.Error) as e:
        raise ValueError(f"Invalid search cursor [{cursor}]") from e


class IdentityServiceQuerier:
    """Implements Querier abstractions for the Identity Service data source."""

    @property
    def database_key(self) -> SQLAlchemyDatabaseKey:
        return SQLAlchemyDatabaseKey.for_schema(SchemaType.IDENTITY)

    def get_identity(
        self, recidiviz_id: uuid.UUID, *, resolve_retired: bool
    ) -> types.Identity | None:
        """Returns the identity for the given recidiviz_id, or None if not found.

        When `resolve_retired` is True and the given recidiviz_id has been retired
        (merged into another record), this follows the `merged_into` chain
        (possibly multiple hops) and returns the surviving Identity instead. When
        False, the record is returned as stored, even if it is RETIRED.

        Child attributes and external IDs are eagerly loaded via the `selectin`
        relationships on `schema.Identity`.
        """
        with SessionFactory.using_database(self.database_key) as session:
            if resolve_retired:
                return _resolve_surviving_identities(session, [recidiviz_id])[
                    recidiviz_id
                ]
            identity_row = (
                session.query(schema.Identity)
                .filter(schema.Identity.recidiviz_id == recidiviz_id)
                .one_or_none()
            )
            if identity_row is None:
                return None
            return _to_identity(identity_row)

    def get_identity_history(self, identity: types.Identity) -> types.IdentityHistory:
        """Returns the given identity paired with its merge and split audit history.

        The caller is responsible for resolving retired records first (e.g. via
        `get_identity(..., resolve_retired=True)`); this reads the audit events
        recorded against `identity.recidiviz_id`.
        """
        with SessionFactory.using_database(self.database_key) as session:
            merge_event_rows = (
                session.query(schema.MergeEvent)
                .filter(schema.MergeEvent.surviving_id == identity.recidiviz_id)
                .all()
            )
            split_event_rows = (
                session.query(schema.SplitEvent)
                .filter(schema.SplitEvent.original_id == identity.recidiviz_id)
                .all()
            )
            return types.IdentityHistory(
                identity=identity,
                merge_events=[_to_merge_event(row) for row in merge_event_rows],
                split_events=[_to_split_event(row) for row in split_event_rows],
            )

    def get_by_external_id(
        self, external_id: str, id_type: IdentifierType
    ) -> types.Identity | None:
        """Returns the active identity for the given external ID and ID type, or
        None if no active (external_id, id_type) pair exists.

        If the identity attached to the external ID is RETIRED, follows the
        merged_into chain and returns the surviving ACTIVE identity.
        """
        with SessionFactory.using_database(self.database_key) as session:
            row = (
                session.query(schema.ExternalId.recidiviz_id)
                .filter(
                    schema.ExternalId.external_id == external_id,
                    schema.ExternalId.id_type == id_type,
                    schema.ExternalId.is_active.is_(True),
                )
                .one_or_none()
            )
        if row is None:
            return None
        return self.get_identity(row.recidiviz_id, resolve_retired=True)

    def get_by_email_hash(
        self, email_hash: str, tenant: Tenant
    ) -> types.Identity | None:
        """Returns the active identity for the given email_hash and tenant, or None.

        Queries Email by address_hash joined to Identity by tenant. Orders ACTIVE
        identities first so that the common path (email on an active record) avoids
        the merged_into chain walk. If the owning identity is RETIRED, follows
        merged_into to the surviving ACTIVE record.
        """
        with SessionFactory.using_database(self.database_key) as session:
            row = (
                session.query(schema.Email.recidiviz_id, schema.Identity.status)
                .join(
                    schema.Identity,
                    schema.Email.recidiviz_id == schema.Identity.recidiviz_id,
                )
                .filter(
                    schema.Email.address_hash == email_hash,
                    schema.Identity.tenant == tenant,
                )
                .order_by(
                    case(
                        (schema.Identity.status == IdentityStatus.ACTIVE, 0),
                        else_=1,
                    ),
                    schema.Identity.recidiviz_id,
                )
                # address_hash is not DB-unique; ordering makes the result deterministic when hashes collide.
                .first()
            )
        if row is None:
            return None
        return self.get_identity(
            row.recidiviz_id,
            resolve_retired=row.status is not IdentityStatus.ACTIVE,
        )

    def search(self, request: types.IdentitySearchRequest) -> types.SearchResult:
        """Returns identities matching `request`'s filters, ANDed together.

        `request.retired_handling` controls how RETIRED identities are treated:

        - ACTIVE_ONLY (the default): only ACTIVE identities are returned;
          RETIRED matches are excluded entirely.
        - AS_STORED: matched RETIRED identities are returned as stored.
        - RESOLVE: a matched RETIRED identity is replaced by its surviving
          ACTIVE identity (following `merged_into`, possibly multiple hops),
          even if the survivor does not itself match the search filters.
          Results are deduplicated by recidiviz_id within the page, so a
          retired record and its survivor matching the same page collapse to
          one entry.

        Matches are ordered by recidiviz_id, starting after `request.cursor` if
        given. Returns at most `request.limit` results. `SearchResult.next_cursor`
        is the opaque cursor for the next page, continuing the underlying scan
        from the last matching row on this page (not from the
        deduplicated/resolved output), or None if no further matching rows exist.
        """
        cursor = _decode_cursor(request.cursor) if request.cursor is not None else None
        with SessionFactory.using_database(self.database_key) as session:
            query = session.query(schema.Identity)
            if request.retired_handling is types.RetiredHandlingMode.ACTIVE_ONLY:
                query = query.filter(schema.Identity.status == IdentityStatus.ACTIVE)
            if request.tenant is not None:
                query = query.filter(schema.Identity.tenant == request.tenant)
            if request.person_type is not None:
                query = query.filter(schema.Identity.person_type == request.person_type)
            if request.name is not None:
                pattern = f"%{_escape_like(request.name)}%"
                query = query.filter(
                    session.query(schema.Name.id)
                    .filter(
                        schema.Name.recidiviz_id == schema.Identity.recidiviz_id,
                        or_(
                            schema.Name.given_name.ilike(pattern, escape="\\"),
                            schema.Name.surname.ilike(pattern, escape="\\"),
                        ),
                    )
                    .exists()
                )
            if request.external_id is not None:
                query = query.filter(
                    session.query(schema.ExternalId.recidiviz_id)
                    .filter(
                        schema.ExternalId.recidiviz_id == schema.Identity.recidiviz_id,
                        schema.ExternalId.external_id == request.external_id,
                        schema.ExternalId.is_active.is_(True),
                    )
                    .exists()
                )
            if cursor is not None:
                query = query.filter(schema.Identity.recidiviz_id > cursor)

            rows = (
                query.order_by(schema.Identity.recidiviz_id)
                .limit(request.limit + 1)
                .all()
            )

            has_more = len(rows) > request.limit
            page_rows = rows[: request.limit]

            should_resolve = (
                request.retired_handling is types.RetiredHandlingMode.RESOLVE
            )
            retired_ids: list[uuid.UUID] = []
            if should_resolve:
                retired_ids = [
                    row.recidiviz_id
                    for row in page_rows
                    if row.status is IdentityStatus.RETIRED
                ]
            surviving_identity_by_retired_id = (
                _resolve_surviving_identities(session, retired_ids)
                if retired_ids
                else {}
            )

            results: list[types.Identity] = []
            seen_ids: set[uuid.UUID] = set()
            for row in page_rows:
                if should_resolve and row.status is IdentityStatus.RETIRED:
                    identity = surviving_identity_by_retired_id[row.recidiviz_id]
                else:
                    identity = _to_identity(row)
                if identity is None or identity.recidiviz_id in seen_ids:
                    continue
                seen_ids.add(identity.recidiviz_id)
                results.append(identity)

            next_cursor = (
                _encode_cursor(page_rows[-1].recidiviz_id)
                if has_more and page_rows
                else None
            )
            return types.SearchResult(results=results, next_cursor=next_cursor)

    def create_identity(self, identity: types.Identity) -> types.Identity:
        """Persists a brand-new identity and its child attributes, then returns
        the stored record re-read through the standard read path.

        Raises DuplicateIdentityException if any of the identity's emails
        already belongs to a non-RETIRED identity in the same tenant, or if any
        of its (external_id, id_type) pairs is already active on another
        identity. Nothing is persisted when either check fails.

        @TODO(OBT-50191): refactor this to be compatible with the constraints imposed by
        the import process (caller-controlled transaction boundaries, in-memory email
        dedupe, EXTERNAL_DATA_SYSTEM provenance)
        """
        with SessionFactory.using_database(self.database_key) as session:
            self._check_emails_not_in_use(session, identity)
            self._check_external_ids_not_in_use(session, identity)
            session.add(_to_identity_row(identity))
            for row in _to_child_rows(identity):
                session.add(row)
        created = self.get_identity(identity.recidiviz_id, resolve_retired=False)
        if created is None:
            raise ValueError(
                f"Failed to re-read created identity [{identity.recidiviz_id}]"
            )
        return created

    @staticmethod
    def _check_emails_not_in_use(session: Session, identity: types.Identity) -> None:
        """Raises DuplicateIdentityException if any email on `identity` already
        belongs to a non-RETIRED identity in the same tenant."""
        address_hashes = [
            assert_type(sourced.value, types.Email).address_hash
            for sourced in identity.attributes.emails
        ]
        if not address_hashes:
            return
        conflict = (
            session.query(schema.Email.address_hash)
            .join(
                schema.Identity,
                schema.Email.recidiviz_id == schema.Identity.recidiviz_id,
            )
            .filter(
                schema.Email.address_hash.in_(address_hashes),
                schema.Identity.tenant == identity.tenant,
                schema.Identity.status != IdentityStatus.RETIRED,
            )
            .first()
        )
        if conflict is not None:
            raise DuplicateIdentityException(
                f"An email with address_hash [{conflict.address_hash}] "
                "already exists"
            )

    @staticmethod
    def _check_external_ids_not_in_use(
        session: Session, identity: types.Identity
    ) -> None:
        """Raises DuplicateIdentityException if any (external_id, id_type) pair on
        `identity` is already active on another identity."""
        for external_id in identity.external_ids:
            conflict_exists = (
                session.query(schema.ExternalId)
                .filter(
                    schema.ExternalId.external_id == external_id.external_id,
                    schema.ExternalId.id_type == external_id.id_type,
                    schema.ExternalId.is_active.is_(True),
                )
                .first()
                is not None
            )
            if conflict_exists:
                raise DuplicateIdentityException(
                    f"An identifier of type [{external_id.id_type.value}] "
                    f"with value [{external_id.external_id}] already exists"
                )
