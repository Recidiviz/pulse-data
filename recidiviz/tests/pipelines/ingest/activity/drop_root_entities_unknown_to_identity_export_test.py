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
"""Tests the DropRootEntitiesUnknownToIdentityExport PTransform."""
import datetime
import unittest
from datetime import datetime as datetime_cls
from typing import Any, Dict, List, Tuple

import apache_beam as beam
import attr
from apache_beam.metrics.metric import MetricsFilter
from apache_beam.pipeline_test import assert_that, equal_to

from recidiviz.common.attr_utils import is_optional_type
from recidiviz.common.constants.state.state_person_staff_relationship_period import (
    StatePersonStaffRelationshipType,
)
from recidiviz.common.constants.state.state_system_type import StateSystemType
from recidiviz.common.constants.states import StateCode
from recidiviz.persistence.entity.activity import entities as activity_entities
from recidiviz.persistence.entity.activity.entities import (
    StatePerson,
    StatePersonExternalId,
    StatePersonStaffRelationshipPeriod,
    StateStaff,
    StateStaffExternalId,
    StateStaffSupervisorPeriod,
    StateSupervisionPeriod,
)
from recidiviz.persistence.entity.entity_utils import (
    STAFF_EXTERNAL_ID_FIELD_SUFFIX,
    get_all_entity_classes_in_module,
    staff_external_id_type_field_name,
)
from recidiviz.persistence.entity.generate_primary_key import (
    generate_primary_key_from_external_id_keys,
)
from recidiviz.pipelines.ingest.activity.associate_with_primary_keys import (
    MERGED_ROOT_ENTITIES_WITH_DATES,
    PRIMARY_KEYS,
    AssociateJoinedRootEntitiesWithPrimaryKeys,
)
from recidiviz.pipelines.ingest.activity.drop_root_entities_unknown_to_identity_export import (
    CLEARED_STAFF_REFERENCE_RECORDS,
    CLEARED_STAFF_REFERENCES_COUNTER_NAME,
    DROPPED_ROOT_ENTITY_RECORDS,
    DROPPED_ROOT_ENTITY_ROWS_COUNTER_NAME,
    FILTERED_EXPORT_EXTERNAL_IDS,
    KEPT_JOINED_ROOT_ENTITIES,
    LOOKUP_ONLY_EXTERNAL_IDS_COUNTER_NAME,
    METRICS_NAMESPACE,
    DropRootEntitiesUnknownToIdentityExport,
)
from recidiviz.pipelines.ingest.activity.identity_export_drop import (
    ClearedStaffReferenceRecord,
    DroppedRootEntityRecord,
    IdentityExportDropReason,
)
from recidiviz.tests.pipelines.beam_test_utils import create_test_pipeline

_STATE_CODE = StateCode.US_XX
_INGEST_VIEW_1 = "ingest_view_1"
_DATE_1 = datetime_cls(2020, 1, 1).timestamp()

_PERSON_ID_TYPE = "PERSON_TYPE"
_STAFF_ID_TYPE = "STAFF_TYPE"


class TestDropRootEntitiesUnknownToIdentityExport(unittest.TestCase):
    """Tests the DropRootEntitiesUnknownToIdentityExport PTransform."""

    def setUp(self) -> None:
        self.test_pipeline = create_test_pipeline()

    def _make_person(
        self, external_id: str, supervising_officer_external_id: str | None = None
    ) -> StatePerson:
        supervision_periods = []
        if supervising_officer_external_id is not None:
            supervision_periods.append(
                StateSupervisionPeriod(
                    state_code=_STATE_CODE.value,
                    external_id=f"SP-{external_id}",
                    start_date=datetime.date(2020, 1, 1),
                    supervising_officer_staff_external_id=supervising_officer_external_id,
                    supervising_officer_staff_external_id_type=_STAFF_ID_TYPE,
                )
            )
        return StatePerson(
            state_code=_STATE_CODE.value,
            external_ids=[
                StatePersonExternalId(
                    state_code=_STATE_CODE.value,
                    external_id=external_id,
                    id_type=_PERSON_ID_TYPE,
                )
            ],
            supervision_periods=supervision_periods,
        )

    def _make_staff(self, external_id: str) -> StateStaff:
        return StateStaff(
            state_code=_STATE_CODE.value,
            external_ids=[
                StateStaffExternalId(
                    state_code=_STATE_CODE.value,
                    external_id=external_id,
                    id_type=_STAFF_ID_TYPE,
                )
            ],
        )

    def _run_reconciliation(
        self,
        primary_keys: List[Tuple[Tuple[str, str], int]],
        filtered_export_external_ids: List[Tuple[str, str]],
        merged_rows: List[Tuple[Tuple[str, str], Tuple[float, str, Any]]],
    ) -> Dict[str, beam.PCollection]:
        primary_keys_pcoll = self.test_pipeline | "Create primary keys" >> beam.Create(
            primary_keys
        )
        filtered_export_external_ids_pcoll = (
            self.test_pipeline
            | "Create filtered export external IDs"
            >> beam.Create([(key, None) for key in filtered_export_external_ids])
        )
        merged_rows_pcoll = (
            self.test_pipeline
            | "Create merged root entities" >> beam.Create(merged_rows)
        )
        return {
            PRIMARY_KEYS: primary_keys_pcoll,
            FILTERED_EXPORT_EXTERNAL_IDS: filtered_export_external_ids_pcoll,
            MERGED_ROOT_ENTITIES_WITH_DATES: merged_rows_pcoll,
        } | DropRootEntitiesUnknownToIdentityExport()

    def _assert_counter_value(
        self, result: beam.runners.runner.PipelineResult, name: str, value: int
    ) -> None:
        counters = result.metrics().query(
            MetricsFilter().with_namespace(METRICS_NAMESPACE).with_name(name)
        )["counters"]
        self.assertEqual(value, sum(counter.committed for counter in counters))

    def test_all_external_ids_known_to_export_pass_through_unchanged(self) -> None:
        person_key = ("ID1", _PERSON_ID_TYPE)
        person = self._make_person("ID1")
        primary_key = generate_primary_key_from_external_id_keys(
            {person_key}, _STATE_CODE
        )

        outputs = self._run_reconciliation(
            primary_keys=[(person_key, primary_key)],
            filtered_export_external_ids=[],
            merged_rows=[(person_key, (_DATE_1, _INGEST_VIEW_1, person))],
        )
        associated = (
            outputs[KEPT_JOINED_ROOT_ENTITIES]
            | AssociateJoinedRootEntitiesWithPrimaryKeys()
        )

        assert_that(
            associated,
            equal_to([(primary_key, {(_DATE_1, _INGEST_VIEW_1): [person]})]),
            label="associated",
        )
        assert_that(outputs[DROPPED_ROOT_ENTITY_RECORDS], equal_to([]), label="dropped")
        assert_that(
            outputs[CLEARED_STAFF_REFERENCE_RECORDS], equal_to([]), label="cleared"
        )
        result = self.test_pipeline.run()
        self._assert_counter_value(result, DROPPED_ROOT_ENTITY_ROWS_COUNTER_NAME, 0)
        self._assert_counter_value(result, LOOKUP_ONLY_EXTERNAL_IDS_COUNTER_NAME, 0)
        self._assert_counter_value(result, CLEARED_STAFF_REFERENCES_COUNTER_NAME, 0)

    def test_person_missing_from_lookup_is_dropped_and_recorded(self) -> None:
        known_person_key = ("ID1", _PERSON_ID_TYPE)
        unknown_person_key = ("ID2", _PERSON_ID_TYPE)
        known_person = self._make_person("ID1")
        unknown_person = self._make_person("ID2")
        primary_key = generate_primary_key_from_external_id_keys(
            {known_person_key}, _STATE_CODE
        )

        outputs = self._run_reconciliation(
            primary_keys=[(known_person_key, primary_key)],
            filtered_export_external_ids=[],
            merged_rows=[
                (known_person_key, (_DATE_1, _INGEST_VIEW_1, known_person)),
                (unknown_person_key, (_DATE_1, _INGEST_VIEW_1, unknown_person)),
            ],
        )
        associated = (
            outputs[KEPT_JOINED_ROOT_ENTITIES]
            | AssociateJoinedRootEntitiesWithPrimaryKeys()
        )

        # The dropped row must not reach association: with no primary key for
        # ID2, association's one() assertion would crash the pipeline.
        assert_that(
            associated,
            equal_to([(primary_key, {(_DATE_1, _INGEST_VIEW_1): [known_person]})]),
            label="associated",
        )
        assert_that(
            outputs[DROPPED_ROOT_ENTITY_RECORDS],
            equal_to(
                [
                    DroppedRootEntityRecord(
                        external_id="ID2",
                        id_type=_PERSON_ID_TYPE,
                        upper_bound_date=_DATE_1,
                        ingest_view_name=_INGEST_VIEW_1,
                        root_entity_class_name="StatePerson",
                        drop_reason=IdentityExportDropReason.ABSENT_FROM_EXPORT,
                    )
                ]
            ),
            label="dropped",
        )
        result = self.test_pipeline.run()
        self._assert_counter_value(result, DROPPED_ROOT_ENTITY_ROWS_COUNTER_NAME, 1)

    def test_lookup_only_external_id_is_discarded_with_counter(self) -> None:
        person_key = ("ID1", _PERSON_ID_TYPE)
        lookup_only_key = ("ID9", _PERSON_ID_TYPE)
        person = self._make_person("ID1")
        primary_key = generate_primary_key_from_external_id_keys(
            {person_key}, _STATE_CODE
        )
        lookup_only_primary_key = generate_primary_key_from_external_id_keys(
            {lookup_only_key}, _STATE_CODE
        )

        outputs = self._run_reconciliation(
            primary_keys=[
                (person_key, primary_key),
                (lookup_only_key, lookup_only_primary_key),
            ],
            filtered_export_external_ids=[],
            merged_rows=[(person_key, (_DATE_1, _INGEST_VIEW_1, person))],
        )
        associated = (
            outputs[KEPT_JOINED_ROOT_ENTITIES]
            | AssociateJoinedRootEntitiesWithPrimaryKeys()
        )

        # The lookup-only key must not reach downstream steps: an empty entity
        # group would crash MergeRootEntitiesAcrossDates. It is discarded, not
        # recorded.
        assert_that(
            associated,
            equal_to([(primary_key, {(_DATE_1, _INGEST_VIEW_1): [person]})]),
            label="associated",
        )
        assert_that(outputs[DROPPED_ROOT_ENTITY_RECORDS], equal_to([]), label="dropped")
        result = self.test_pipeline.run()
        self._assert_counter_value(result, LOOKUP_ONLY_EXTERNAL_IDS_COUNTER_NAME, 1)

    def test_dropped_staff_reference_nulled_out_on_surviving_person(self) -> None:
        person_key = ("ID1", _PERSON_ID_TYPE)
        dropped_staff_key = ("STAFF1", _STAFF_ID_TYPE)
        person = self._make_person("ID1", supervising_officer_external_id="STAFF1")
        staff = self._make_staff("STAFF1")
        primary_key = generate_primary_key_from_external_id_keys(
            {person_key}, _STATE_CODE
        )

        outputs = self._run_reconciliation(
            primary_keys=[(person_key, primary_key)],
            # The export holds STAFF1, but the lookup has no primary key for it.
            filtered_export_external_ids=[dropped_staff_key],
            merged_rows=[
                (person_key, (_DATE_1, _INGEST_VIEW_1, person)),
                (dropped_staff_key, (_DATE_1, _INGEST_VIEW_1, staff)),
            ],
        )

        # After clearing, no surviving tree may still reference the dropped
        # staff external ID: normalization would raise on a staff reference it
        # can't resolve, and the error must point here instead.
        supervising_officer_references = outputs[
            KEPT_JOINED_ROOT_ENTITIES
        ] | "Extract supervising officer references" >> beam.Map(
            lambda element: (
                element[0],
                [
                    (
                        supervision_period.supervising_officer_staff_external_id,
                        supervision_period.supervising_officer_staff_external_id_type,
                    )
                    for _, _, root_entity in element[1][MERGED_ROOT_ENTITIES_WITH_DATES]
                    for supervision_period in root_entity.supervision_periods
                ],
            )
        )
        assert_that(
            supervising_officer_references,
            equal_to([(person_key, [(None, None)])]),
            label="references",
        )
        assert_that(
            outputs[CLEARED_STAFF_REFERENCE_RECORDS],
            equal_to(
                [
                    ClearedStaffReferenceRecord(
                        staff_external_id="STAFF1",
                        staff_external_id_type=_STAFF_ID_TYPE,
                        referencing_external_id="ID1",
                        referencing_id_type=_PERSON_ID_TYPE,
                        upper_bound_date=_DATE_1,
                        ingest_view_name=_INGEST_VIEW_1,
                        entity_class_name="StateSupervisionPeriod",
                        was_entity_pruned=False,
                        drop_reason=IdentityExportDropReason.IN_EXPORT_BUT_FILTERED,
                    )
                ]
            ),
            label="cleared",
        )
        result = self.test_pipeline.run()
        self._assert_counter_value(result, DROPPED_ROOT_ENTITY_ROWS_COUNTER_NAME, 1)
        self._assert_counter_value(result, CLEARED_STAFF_REFERENCES_COUNTER_NAME, 1)

    def test_dropped_staff_relationship_period_pruned_from_surviving_person(
        self,
    ) -> None:
        person_key = ("ID1", _PERSON_ID_TYPE)
        dropped_staff_key = ("STAFF1", _STAFF_ID_TYPE)
        person = self._make_person("ID1")
        person.staff_relationship_periods = [
            StatePersonStaffRelationshipPeriod(
                state_code=_STATE_CODE.value,
                system_type=StateSystemType.SUPERVISION,
                relationship_type=StatePersonStaffRelationshipType.SUPERVISING_OFFICER,
                relationship_start_date=datetime.date(2020, 1, 1),
                associated_staff_external_id="STAFF1",
                associated_staff_external_id_type=_STAFF_ID_TYPE,
            )
        ]
        staff = self._make_staff("STAFF1")
        primary_key = generate_primary_key_from_external_id_keys(
            {person_key}, _STATE_CODE
        )

        outputs = self._run_reconciliation(
            primary_keys=[(person_key, primary_key)],
            filtered_export_external_ids=[],
            merged_rows=[
                (person_key, (_DATE_1, _INGEST_VIEW_1, person)),
                (dropped_staff_key, (_DATE_1, _INGEST_VIEW_1, staff)),
            ],
        )

        relationship_period_counts = outputs[
            KEPT_JOINED_ROOT_ENTITIES
        ] | "Count staff relationship periods" >> beam.Map(
            lambda element: (
                element[0],
                [
                    len(root_entity.staff_relationship_periods)
                    for _, _, root_entity in element[1][MERGED_ROOT_ENTITIES_WITH_DATES]
                ],
            )
        )
        assert_that(
            relationship_period_counts,
            equal_to([(person_key, [0])]),
            label="counts",
        )
        assert_that(
            outputs[CLEARED_STAFF_REFERENCE_RECORDS],
            equal_to(
                [
                    ClearedStaffReferenceRecord(
                        staff_external_id="STAFF1",
                        staff_external_id_type=_STAFF_ID_TYPE,
                        referencing_external_id="ID1",
                        referencing_id_type=_PERSON_ID_TYPE,
                        upper_bound_date=_DATE_1,
                        ingest_view_name=_INGEST_VIEW_1,
                        entity_class_name="StatePersonStaffRelationshipPeriod",
                        was_entity_pruned=True,
                        drop_reason=IdentityExportDropReason.ABSENT_FROM_EXPORT,
                    )
                ]
            ),
            label="cleared",
        )
        self.test_pipeline.run()

    def test_dropped_supervisor_period_pruned_from_surviving_staff(self) -> None:
        kept_staff_key = ("STAFF1", _STAFF_ID_TYPE)
        dropped_staff_key = ("STAFF2", _STAFF_ID_TYPE)
        kept_staff = self._make_staff("STAFF1")
        kept_staff.supervisor_periods = [
            StateStaffSupervisorPeriod(
                state_code=_STATE_CODE.value,
                external_id="SUP-1",
                start_date=datetime.date(2020, 1, 1),
                supervisor_staff_external_id="STAFF2",
                supervisor_staff_external_id_type=_STAFF_ID_TYPE,
            )
        ]
        dropped_staff = self._make_staff("STAFF2")
        primary_key = generate_primary_key_from_external_id_keys(
            {kept_staff_key}, _STATE_CODE
        )

        outputs = self._run_reconciliation(
            primary_keys=[(kept_staff_key, primary_key)],
            filtered_export_external_ids=[],
            merged_rows=[
                (kept_staff_key, (_DATE_1, _INGEST_VIEW_1, kept_staff)),
                (dropped_staff_key, (_DATE_1, _INGEST_VIEW_1, dropped_staff)),
            ],
        )

        supervisor_period_counts = outputs[
            KEPT_JOINED_ROOT_ENTITIES
        ] | "Count supervisor periods" >> beam.Map(
            lambda element: (
                element[0],
                [
                    len(root_entity.supervisor_periods)
                    for _, _, root_entity in element[1][MERGED_ROOT_ENTITIES_WITH_DATES]
                ],
            )
        )
        assert_that(
            supervisor_period_counts,
            equal_to([(kept_staff_key, [0])]),
            label="counts",
        )
        assert_that(
            outputs[CLEARED_STAFF_REFERENCE_RECORDS],
            equal_to(
                [
                    ClearedStaffReferenceRecord(
                        staff_external_id="STAFF2",
                        staff_external_id_type=_STAFF_ID_TYPE,
                        referencing_external_id="STAFF1",
                        referencing_id_type=_STAFF_ID_TYPE,
                        upper_bound_date=_DATE_1,
                        ingest_view_name=_INGEST_VIEW_1,
                        entity_class_name="StateStaffSupervisorPeriod",
                        was_entity_pruned=True,
                        drop_reason=IdentityExportDropReason.ABSENT_FROM_EXPORT,
                    )
                ]
            ),
            label="cleared",
        )
        self.test_pipeline.run()

    def test_person_filtered_from_export_is_dropped_with_filtered_reason(
        self,
    ) -> None:
        filtered_person_key = ("ID2", _PERSON_ID_TYPE)
        filtered_person = self._make_person("ID2")

        outputs = self._run_reconciliation(
            primary_keys=[],
            filtered_export_external_ids=[filtered_person_key],
            merged_rows=[
                (filtered_person_key, (_DATE_1, _INGEST_VIEW_1, filtered_person)),
            ],
        )

        assert_that(outputs[KEPT_JOINED_ROOT_ENTITIES], equal_to([]), label="kept")
        assert_that(
            outputs[DROPPED_ROOT_ENTITY_RECORDS],
            equal_to(
                [
                    DroppedRootEntityRecord(
                        external_id="ID2",
                        id_type=_PERSON_ID_TYPE,
                        upper_bound_date=_DATE_1,
                        ingest_view_name=_INGEST_VIEW_1,
                        root_entity_class_name="StatePerson",
                        drop_reason=IdentityExportDropReason.IN_EXPORT_BUT_FILTERED,
                    )
                ]
            ),
            label="dropped",
        )
        self.test_pipeline.run()

    def test_filtered_only_external_id_is_discarded_without_counting(self) -> None:
        person_key = ("ID1", _PERSON_ID_TYPE)
        filtered_only_key = ("ID9", _PERSON_ID_TYPE)
        person = self._make_person("ID1")
        primary_key = generate_primary_key_from_external_id_keys(
            {person_key}, _STATE_CODE
        )

        outputs = self._run_reconciliation(
            primary_keys=[(person_key, primary_key)],
            filtered_export_external_ids=[filtered_only_key],
            merged_rows=[(person_key, (_DATE_1, _INGEST_VIEW_1, person))],
        )
        associated = (
            outputs[KEPT_JOINED_ROOT_ENTITIES]
            | AssociateJoinedRootEntitiesWithPrimaryKeys()
        )

        assert_that(
            associated,
            equal_to([(primary_key, {(_DATE_1, _INGEST_VIEW_1): [person]})]),
            label="associated",
        )
        assert_that(outputs[DROPPED_ROOT_ENTITY_RECORDS], equal_to([]), label="dropped")
        assert_that(
            outputs[CLEARED_STAFF_REFERENCE_RECORDS], equal_to([]), label="cleared"
        )
        result = self.test_pipeline.run()
        self._assert_counter_value(result, LOOKUP_ONLY_EXTERNAL_IDS_COUNTER_NAME, 0)

    def test_external_id_with_primary_key_and_filtered_entry_is_kept(self) -> None:
        """The export external IDs can include an ID the lookup has a primary key
        for, e.g. one active under one identity and inactive under another."""
        person_key = ("ID1", _PERSON_ID_TYPE)
        person = self._make_person("ID1")
        primary_key = generate_primary_key_from_external_id_keys(
            {person_key}, _STATE_CODE
        )

        outputs = self._run_reconciliation(
            primary_keys=[(person_key, primary_key)],
            filtered_export_external_ids=[person_key],
            merged_rows=[(person_key, (_DATE_1, _INGEST_VIEW_1, person))],
        )

        assert_that(
            outputs[KEPT_JOINED_ROOT_ENTITIES],
            equal_to(
                [
                    (
                        person_key,
                        {
                            PRIMARY_KEYS: [primary_key],
                            MERGED_ROOT_ENTITIES_WITH_DATES: [
                                (_DATE_1, _INGEST_VIEW_1, person)
                            ],
                        },
                    )
                ]
            ),
            label="kept",
        )
        assert_that(outputs[DROPPED_ROOT_ENTITY_RECORDS], equal_to([]), label="dropped")
        self.test_pipeline.run()

    def test_multi_external_id_fragment_slated_for_drop_raises(self) -> None:
        unknown_key_1 = ("ID1", _PERSON_ID_TYPE)
        unknown_key_2 = ("ID2", _PERSON_ID_TYPE)
        multi_id_person = StatePerson(
            state_code=_STATE_CODE.value,
            external_ids=[
                StatePersonExternalId(
                    state_code=_STATE_CODE.value,
                    external_id="ID1",
                    id_type=_PERSON_ID_TYPE,
                ),
                StatePersonExternalId(
                    state_code=_STATE_CODE.value,
                    external_id="ID2",
                    id_type=_PERSON_ID_TYPE,
                ),
            ],
        )

        _ = self._run_reconciliation(
            primary_keys=[],
            filtered_export_external_ids=[],
            merged_rows=[
                (unknown_key_1, (_DATE_1, _INGEST_VIEW_1, multi_id_person)),
                (unknown_key_2, (_DATE_1, _INGEST_VIEW_1, multi_id_person)),
            ],
        )

        with self.assertRaisesRegex(
            Exception, r"the fragment carries multiple external IDs"
        ):
            self.test_pipeline.run()


class TestStaffReferenceFieldShape(unittest.TestCase):
    """Tests the entity field-shape assumptions the staff-reference clearing
    relies on."""

    def test_every_staff_reference_field_has_a_type_partner(self) -> None:
        """The clearing code nulls a staff-reference field together with its
        _type partner via setattr; because these attrs classes are not slotted,
        a missing partner field would silently create a junk attribute instead
        of raising, so this test enforces that the partner exists and matches
        the reference field's nullability."""
        for entity_cls in get_all_entity_classes_in_module(activity_entities):
            fields_by_name = attr.fields_dict(entity_cls)
            for field_name, attribute in fields_by_name.items():
                if not field_name.endswith(STAFF_EXTERNAL_ID_FIELD_SUFFIX):
                    continue
                partner_field_name = staff_external_id_type_field_name(field_name)
                self.assertIn(
                    partner_field_name,
                    fields_by_name,
                    f"{entity_cls.__name__}.{field_name} has no "
                    f"{partner_field_name} partner field",
                )
                self.assertEqual(
                    is_optional_type(attribute.type),
                    is_optional_type(fields_by_name[partner_field_name].type),
                    f"{entity_cls.__name__}.{field_name} and "
                    f"{partner_field_name} differ in nullability",
                )
