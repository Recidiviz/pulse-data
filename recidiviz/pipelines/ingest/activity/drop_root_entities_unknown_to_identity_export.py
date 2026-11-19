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
"""A PTransform that checks this run's ingested people and staff against the
identity export before primary keys are assigned, dropping rows for anyone the
export does not know and clearing kept entities' references to dropped staff."""
import functools
import logging
from copy import deepcopy
from typing import Iterator, cast

import apache_beam as beam
import attr
from apache_beam.metrics import Metrics

from recidiviz.common import attr_validators
from recidiviz.common.attr_utils import is_optional_type
from recidiviz.persistence.entity.activity.entities import StateStaff
from recidiviz.persistence.entity.base_entity import (
    Entity,
    HasMultipleExternalIdsEntity,
    RootEntity,
)
from recidiviz.persistence.entity.entities_module_context_factory import (
    entities_module_context_for_entity,
)
from recidiviz.persistence.entity.entity_utils import (
    STAFF_EXTERNAL_ID_FIELD_SUFFIX,
    EntityFieldType,
    staff_external_id_type_field_name,
)
from recidiviz.pipelines.ingest.activity.associate_with_primary_keys import (
    MERGED_ROOT_ENTITIES_WITH_DATES,
    PRIMARY_KEYS,
    JoinedRootEntitiesElement,
)
from recidiviz.pipelines.ingest.types import (
    ExternalIdKey,
    IngestViewName,
    UpperBoundDate,
)
from recidiviz.utils.types import assert_type

METRICS_NAMESPACE = "identity_export_reconciliation"
DROPPED_ROOT_ENTITY_ROWS_COUNTER_NAME = "dropped_root_entity_rows"
LOOKUP_ONLY_EXTERNAL_IDS_COUNTER_NAME = "lookup_only_external_ids"
CLEARED_STAFF_REFERENCES_COUNTER_NAME = "cleared_staff_references"

# Keys of the dict of PCollections this transform returns.
KEPT_JOINED_ROOT_ENTITIES = "kept_joined_root_entities"
DROPPED_ROOT_ENTITY_RECORDS = "dropped_root_entity_records"
CLEARED_STAFF_REFERENCE_RECORDS = "cleared_staff_reference_records"

_DROPPED_TAG = "dropped"
_CLEARED_TAG = "cleared"
_KEPT_TAG = "kept"


@attr.define(frozen=True, kw_only=True)
class DroppedRootEntityRecord:
    """Records one dropped fragment row. A fragment row is the entity tree one
    ingest view produced for one external ID at one upper-bound date; it is
    dropped when the identity export holds no primary key for that external ID,
    meaning the identity service rejected that person or staff member."""

    external_id: str = attr.ib(validator=attr_validators.is_str)
    """External ID of the dropped fragment."""

    id_type: str = attr.ib(validator=attr_validators.is_str)
    """ID type of the dropped fragment's external ID."""

    upper_bound_date: float = attr.ib(validator=attr_validators.is_float)
    """Upper-bound date (as a UTC timestamp) of the dropped fragment row."""

    ingest_view_name: str = attr.ib(validator=attr_validators.is_str)
    """Ingest view that produced the dropped fragment row."""

    root_entity_class_name: str = attr.ib(validator=attr_validators.is_str)
    """Class name of the dropped root entity (StatePerson or StateStaff)."""


@attr.define(frozen=True, kw_only=True)
class ClearedStaffReferenceRecord:
    """Records one reference to a dropped staff external ID cleared from a
    surviving root entity's tree, so normalization does not raise on a staff
    reference it cannot resolve."""

    staff_external_id: str = attr.ib(validator=attr_validators.is_str)
    """External ID of the dropped staff member the cleared reference pointed to."""

    staff_external_id_type: str = attr.ib(validator=attr_validators.is_str)
    """ID type of the dropped staff member's external ID."""

    referencing_external_id: str = attr.ib(validator=attr_validators.is_str)
    """External ID under which the surviving root entity's fragment was keyed."""

    referencing_id_type: str = attr.ib(validator=attr_validators.is_str)
    """ID type of the surviving fragment's external ID."""

    upper_bound_date: float = attr.ib(validator=attr_validators.is_float)
    """Upper-bound date (as a UTC timestamp) of the fragment row the reference
    was cleared from."""

    ingest_view_name: str = attr.ib(validator=attr_validators.is_str)
    """Ingest view that produced the fragment row the reference was cleared from."""

    entity_class_name: str = attr.ib(validator=attr_validators.is_str)
    """Class name of the entity that carried the cleared reference."""

    was_entity_pruned: bool = attr.ib(validator=attr_validators.is_bool)
    """Whether the whole referencing entity was pruned from its parent (True,
    for entities whose staff reference is required and non-nullable) or only the
    reference fields were nulled out (False)."""


class DropRootEntitiesUnknownToIdentityExport(beam.PTransform):
    """Splits merged root entities into (kept, dropped) by whether their
    external ID appears in the identity-export key lookup, and clears references
    to dropped staff from kept entities' trees. Dropped rows and cleared
    references are emitted on their own outputs; kept rows flow to key
    association.

    The input is the same dict of PCollections AssociateRootEntitiesWithPrimaryKeys
    accepts:
        {
            "primary_keys": beam.PCollection[Tuple[ExternalIdKey, PrimaryKey]],
            "merged_root_entities_with_dates": beam.PCollection[Tuple[ExternalIdKey, Tuple[UpperBoundDate, IngestViewName, RootEntity]]]
        }
    This transform performs the CoGroupByKey join itself so it can pull
    mismatched rows out before they reach the association; feed the kept output
    into AssociateJoinedRootEntitiesWithPrimaryKeys, which skips the join.

    The reconciliation is two-sided:
    - An ingested external ID the lookup doesn't know is dropped and recorded —
      the identity service rejected that person or staff member. Left in place,
      the missing primary key would crash AssociateRootEntitiesWithPrimaryKeys'
      one() assertion. When the dropped row is a StateStaff, references to that
      staff external ID are cleared from surviving trees, so normalization
      doesn't raise on staff references it can't resolve.
    - A lookup external ID with no ingested rows is counted and discarded, not
      recorded — expected and benign (e.g. an admin-added person not yet in the
      state's data files). Left in place, the resulting empty entity group
      would crash MergeRootEntitiesAcrossDates.
    """

    def expand(
        self, input_or_inputs: dict[str, beam.PCollection]
    ) -> dict[str, beam.PCollection]:
        split_results = (
            input_or_inputs
            | "CoGroup the PCollections by key" >> beam.CoGroupByKey()
            | "Split joined external IDs by export membership"
            >> beam.ParDo(_SplitJoinedExternalIdsByExportMembership()).with_outputs(
                _DROPPED_TAG, main=_KEPT_TAG
            )
        )
        dropped_root_entity_records: beam.PCollection[
            DroppedRootEntityRecord
        ] = split_results[_DROPPED_TAG]

        dropped_staff_external_id_keys: beam.PCollection[ExternalIdKey] = (
            dropped_root_entity_records
            | "Filter dropped rows to staff"
            >> beam.Filter(
                lambda record: record.root_entity_class_name == StateStaff.__name__
            )
            | "Map dropped staff rows to external ID keys"
            >> beam.Map(lambda record: (record.external_id, record.id_type))
            # Pylint misreads beam.Distinct's decorated signature as requiring
            # a pcoll argument.
            | "Dedupe dropped staff external ID keys"
            >> beam.Distinct()  # pylint: disable=no-value-for-parameter
        )

        clear_results = split_results[_KEPT_TAG] | (
            "Clear references to dropped staff"
            >> beam.ParDo(
                _ClearDroppedStaffReferences(),
                dropped_staff_external_id_keys=beam.pvalue.AsList(
                    dropped_staff_external_id_keys
                ),
            ).with_outputs(_CLEARED_TAG, main=_KEPT_TAG)
        )

        return {
            KEPT_JOINED_ROOT_ENTITIES: clear_results[_KEPT_TAG],
            DROPPED_ROOT_ENTITY_RECORDS: dropped_root_entity_records,
            CLEARED_STAFF_REFERENCE_RECORDS: clear_results[_CLEARED_TAG],
        }


# Beam otherwise infers this DoFn's output type as a union with TaggedOutput,
# which fails its runtime type check against downstream transforms' input hints.
@beam.typehints.with_input_types(beam.typehints.Any)
@beam.typehints.with_output_types(beam.typehints.Any)
class _SplitJoinedExternalIdsByExportMembership(beam.DoFn):
    """Routes each joined external-ID element to the kept output when both the
    lookup and this run's ingested rows know the ID, to the dropped output (as
    DroppedRootEntityRecords) when only the ingested rows know it, and to
    nowhere (counted, with per-bundle counts logged) when only the lookup
    knows it."""

    # DoFn declares process_batch abstract, but Beam does not require
    # subclasses to override it.
    # pylint: disable=abstract-method

    def __init__(self) -> None:
        super().__init__()
        self.dropped_rows_counter = Metrics.counter(
            METRICS_NAMESPACE, DROPPED_ROOT_ENTITY_ROWS_COUNTER_NAME
        )
        self.lookup_only_counter = Metrics.counter(
            METRICS_NAMESPACE, LOOKUP_ONLY_EXTERNAL_IDS_COUNTER_NAME
        )
        self._lookup_only_count_in_bundle = 0

    def start_bundle(self) -> None:
        self._lookup_only_count_in_bundle = 0

    def finish_bundle(self) -> None:
        if self._lookup_only_count_in_bundle:
            logging.info(
                "Discarded %d external IDs the identity export holds primary "
                "keys for but this run ingested no rows for.",
                self._lookup_only_count_in_bundle,
            )

    # pylint: disable=arguments-differ
    def process(
        self, element: JoinedRootEntitiesElement
    ) -> Iterator[JoinedRootEntitiesElement | beam.pvalue.TaggedOutput]:
        external_id_key, joined_values = element
        has_primary_key = bool(list(joined_values[PRIMARY_KEYS]))
        fragment_rows = cast(
            list[tuple[UpperBoundDate, IngestViewName, RootEntity]],
            list(joined_values[MERGED_ROOT_ENTITIES_WITH_DATES]),
        )

        if has_primary_key and fragment_rows:
            yield element
            return

        if not fragment_rows:
            self.lookup_only_counter.inc()
            self._lookup_only_count_in_bundle += 1
            return

        for upper_bound_date, ingest_view_name, root_entity in fragment_rows:
            if not isinstance(root_entity, HasMultipleExternalIdsEntity):
                raise ValueError(
                    f"Unexpected root entity type that does not have multiple "
                    f"external ids: [{type(root_entity)}]"
                )
            fragment_external_id_keys = sorted(
                (external_id.external_id, external_id.id_type)
                for external_id in root_entity.get_external_ids()
            )
            if len(fragment_external_id_keys) > 1:
                # TODO(OBT-51953): Remove this guard once mapping-shape
                # validation enforces the one-external-ID rule upstream, at
                # which point a multi-ID fragment can no longer reach this
                # transform.
                raise ValueError(
                    f"Cannot drop the root entity fragment keyed by external ID "
                    f"[{external_id_key}] from ingest view [{ingest_view_name}]: "
                    f"the fragment carries multiple external IDs "
                    f"[{fragment_external_id_keys}], so dropping it under one ID "
                    f"would silently half-drop it under the others. Identity "
                    f"mappings for tenants reading the identity export must emit "
                    f"exactly one external ID per root entity fragment."
                )
            self.dropped_rows_counter.inc()
            yield beam.pvalue.TaggedOutput(
                _DROPPED_TAG,
                DroppedRootEntityRecord(
                    external_id=external_id_key[0],
                    id_type=external_id_key[1],
                    upper_bound_date=upper_bound_date,
                    ingest_view_name=ingest_view_name,
                    root_entity_class_name=type(root_entity).__name__,
                ),
            )


# Beam otherwise infers this DoFn's output type as a union with TaggedOutput,
# which fails its runtime type check against downstream transforms' input hints.
@beam.typehints.with_input_types(
    beam.typehints.Any, dropped_staff_external_id_keys=beam.typehints.Any
)
@beam.typehints.with_output_types(beam.typehints.Any)
class _ClearDroppedStaffReferences(beam.DoFn):
    """Clears references to dropped staff external IDs from kept fragments'
    entity trees, emitting a ClearedStaffReferenceRecord per cleared reference.

    Nullable staff-reference fields (e.g. StateSupervisionPeriod's
    supervising_officer_staff_external_id) are nulled out along with their
    _type partner; entities whose staff reference is required and non-nullable
    (StatePersonStaffRelationshipPeriod, StateStaffSupervisorPeriod) are pruned
    from their parent entirely. A read-only scan finds the fragments that
    reference dropped staff; the rest pass through untouched, and only matching
    trees are deep-copied for clearing (Beam forbids mutating input elements)."""

    # DoFn declares process_batch abstract, but Beam does not require
    # subclasses to override it.
    # pylint: disable=abstract-method

    def __init__(self) -> None:
        super().__init__()
        self.cleared_references_counter = Metrics.counter(
            METRICS_NAMESPACE, CLEARED_STAFF_REFERENCES_COUNTER_NAME
        )

    # pylint: disable=arguments-differ
    def process(
        self,
        element: JoinedRootEntitiesElement,
        dropped_staff_external_id_keys: list[ExternalIdKey],
    ) -> Iterator[JoinedRootEntitiesElement | beam.pvalue.TaggedOutput]:
        dropped_staff_keys = set(dropped_staff_external_id_keys)
        if not dropped_staff_keys:
            yield element
            return

        external_id_key, joined_values = element
        cleared_fragment_rows: list[
            tuple[UpperBoundDate, IngestViewName, RootEntity]
        ] = []
        fragment_rows = cast(
            list[tuple[UpperBoundDate, IngestViewName, RootEntity]],
            list(joined_values[MERGED_ROOT_ENTITIES_WITH_DATES]),
        )
        for upper_bound_date, ingest_view_name, root_entity in fragment_rows:
            if not _tree_references_dropped_staff(
                assert_type(root_entity, Entity), dropped_staff_keys
            ):
                cleared_fragment_rows.append(
                    (upper_bound_date, ingest_view_name, root_entity)
                )
                continue
            cleared_root_entity = deepcopy(root_entity)
            cleared_references = _clear_references_in_tree(
                assert_type(cleared_root_entity, Entity), dropped_staff_keys
            )
            if not cleared_references:
                raise ValueError(
                    f"The read-only scan found references to dropped staff in "
                    f"the fragment keyed by external ID [{external_id_key}] "
                    f"from ingest view [{ingest_view_name}], but clearing found "
                    f"none; the two walks have diverged."
                )
            cleared_fragment_rows.append(
                (upper_bound_date, ingest_view_name, cleared_root_entity)
            )
            for staff_key, entity_class_name, was_entity_pruned in cleared_references:
                self.cleared_references_counter.inc()
                yield beam.pvalue.TaggedOutput(
                    _CLEARED_TAG,
                    ClearedStaffReferenceRecord(
                        staff_external_id=staff_key[0],
                        staff_external_id_type=staff_key[1],
                        referencing_external_id=external_id_key[0],
                        referencing_id_type=external_id_key[1],
                        upper_bound_date=upper_bound_date,
                        ingest_view_name=ingest_view_name,
                        entity_class_name=entity_class_name,
                        was_entity_pruned=was_entity_pruned,
                    ),
                )
        yield (
            external_id_key,
            {
                PRIMARY_KEYS: joined_values[PRIMARY_KEYS],
                MERGED_ROOT_ENTITIES_WITH_DATES: cleared_fragment_rows,
            },
        )


def _tree_references_dropped_staff(
    root_entity: Entity, dropped_staff_keys: set[ExternalIdKey]
) -> bool:
    """Returns whether any entity in the given root entity's tree references a
    dropped staff external ID key through a staff-reference field, required or
    nullable. A read-only check callers run before _clear_references_in_tree,
    so the many fragments with nothing to clear are never deep-copied."""
    entities_module_context = entities_module_context_for_entity(root_entity)
    field_index = entities_module_context.field_index()

    def _references_dropped_staff(entity: Entity) -> bool:
        for staff_reference_field_name in (
            *_required_staff_reference_fields(type(entity)),
            *_nullable_staff_reference_fields(type(entity)),
        ):
            referenced_staff_key = _staff_reference_field_value(
                entity, staff_reference_field_name
            )
            if referenced_staff_key in dropped_staff_keys:
                return True
        return any(
            _references_dropped_staff(child)
            for field_name in field_index.get_all_entity_fields(
                type(entity), EntityFieldType.FORWARD_EDGE
            )
            for child in entity.get_field_as_list(field_name)
        )

    return _references_dropped_staff(root_entity)


def _clear_references_in_tree(
    root_entity: Entity,
    dropped_staff_keys: set[ExternalIdKey],
) -> list[tuple[ExternalIdKey, str, bool]]:
    """Clears every reference to the given dropped staff external ID keys from
    the given root entity's tree, mutating it in place (callers pass a deep
    copy). Returns one (staff external ID key, referencing entity class name,
    was the entity pruned) tuple per cleared reference."""
    entities_module_context = entities_module_context_for_entity(root_entity)
    field_index = entities_module_context.field_index()

    def _clear_in_entity(entity: Entity) -> list[tuple[ExternalIdKey, str, bool]]:
        cleared: list[tuple[ExternalIdKey, str, bool]] = []
        for field_name in sorted(
            field_index.get_all_entity_fields(
                type(entity), EntityFieldType.FORWARD_EDGE
            )
        ):
            children = entity.get_field_as_list(field_name)
            kept_children = []
            for child in children:
                pruned_staff_key = _required_staff_reference_matching(
                    child, dropped_staff_keys
                )
                if pruned_staff_key is not None:
                    cleared.append((pruned_staff_key, type(child).__name__, True))
                    continue
                cleared.extend(_clear_in_entity(child))
                kept_children.append(child)
            if len(kept_children) != len(children):
                entity.set_field_from_list(field_name, kept_children)
        for staff_reference_field_name in _nullable_staff_reference_fields(
            type(entity)
        ):
            referenced_staff_key = _staff_reference_field_value(
                entity, staff_reference_field_name
            )
            if referenced_staff_key in dropped_staff_keys:
                setattr(entity, staff_reference_field_name, None)
                setattr(
                    entity,
                    staff_external_id_type_field_name(staff_reference_field_name),
                    None,
                )
                cleared.append((referenced_staff_key, type(entity).__name__, False))
        return cleared

    return _clear_in_entity(root_entity)


def _required_staff_reference_matching(
    entity: Entity, dropped_staff_keys: set[ExternalIdKey]
) -> ExternalIdKey | None:
    """Returns the dropped staff external ID key the given entity references
    through a required, non-nullable staff-reference field, or None if the
    entity has no such field or it references no dropped staff. A match means
    the entity cannot survive with the reference cleared and must be pruned."""
    for field_name in _required_staff_reference_fields(type(entity)):
        referenced_staff_key = _staff_reference_field_value(entity, field_name)
        if referenced_staff_key in dropped_staff_keys:
            return referenced_staff_key
    return None


def _staff_reference_field_value(
    entity: Entity, staff_reference_field_name: str
) -> ExternalIdKey | None:
    """Returns the (external_id, id_type) key the given entity's staff-reference
    field holds, or None when the field is unset."""
    staff_external_id = getattr(entity, staff_reference_field_name)
    if staff_external_id is None:
        return None
    return (
        staff_external_id,
        getattr(entity, staff_external_id_type_field_name(staff_reference_field_name)),
    )


# Cached because attr.fields scans are too slow to repeat once per visited
# entity in a Beam step. The type: ignore[arg-type] comments in the wrappers
# below work around functools.cache's stubs erasing parameters to Hashable,
# which type[Entity] fails because Entity is abstract.
@functools.cache
def _staff_reference_fields(
    entity_cls: type[Entity], *, want_required: bool
) -> tuple[str, ...]:
    """Returns the names of the given entity class's staff-reference fields
    (fields ending in staff_external_id) that are required (non-nullable) or
    nullable, per want_required."""
    return tuple(
        attribute.name
        for attribute in attr.fields(entity_cls)
        if attribute.name.endswith(STAFF_EXTERNAL_ID_FIELD_SUFFIX)
        and is_optional_type(attribute.type) != want_required
    )


def _required_staff_reference_fields(entity_cls: type[Entity]) -> tuple[str, ...]:
    """Returns the given entity class's required staff-reference field names."""
    return _staff_reference_fields(entity_cls, want_required=True)  # type: ignore[arg-type]


def _nullable_staff_reference_fields(entity_cls: type[Entity]) -> tuple[str, ...]:
    """Returns the given entity class's nullable staff-reference field names."""
    return _staff_reference_fields(entity_cls, want_required=False)  # type: ignore[arg-type]
