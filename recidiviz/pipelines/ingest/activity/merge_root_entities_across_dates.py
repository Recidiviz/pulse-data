# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2023 Recidiviz, Inc.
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
"""A DoFn that merges entity trees together via entity matching."""
from typing import Dict, Iterable, Tuple

import apache_beam as beam

from recidiviz.common.constants.states import StateCode
from recidiviz.persistence.entity.activity import entities as state_entities
from recidiviz.persistence.entity.base_entity import RootEntity
from recidiviz.persistence.entity.entities_module_context_factory import (
    entities_module_context_for_module,
)
from recidiviz.persistence.entity.entity_utils import set_backedges
from recidiviz.persistence.entity.generate_primary_key import PrimaryKey
from recidiviz.persistence.entity_matching.root_entity_update_merger import (
    RootEntityUpdateMerger,
)
from recidiviz.pipelines.ingest.activity.generate_primary_keys import (
    generate_primary_keys_for_root_entity_tree,
)
from recidiviz.pipelines.ingest.types import IngestViewName, UpperBoundDate


class MergeRootEntitiesAcrossDates(beam.PTransform):
    """A PTransform that merges entity trees together via entity matching and then
    properly sets backedges and then primary keys."""

    def __init__(
        self,
        *,
        state_code: StateCode,
        # Names of ingest views that read identity service export tables. Views
        # in this set merge after raw-data-backed views with the same upper
        # bound date, so the identity service's values win ties.
        export_backed_ingest_view_names: set[str],
    ) -> None:
        super().__init__()
        self.state_code = state_code
        self.export_backed_ingest_view_names = export_backed_ingest_view_names
        self.entities_module_context = entities_module_context_for_module(
            state_entities
        )

    def expand(
        self,
        input_or_inputs: beam.PCollection[
            Tuple[
                PrimaryKey,
                Dict[Tuple[UpperBoundDate, IngestViewName], Iterable[RootEntity]],
            ]
        ],
    ) -> beam.PCollection[RootEntity]:
        return (
            input_or_inputs
            | "Merge all root entities together via entity matching"
            >> beam.Map(self._entity_match)
            | "Set backedges for all entities in root entity tree"
            >> beam.MapTuple(
                lambda primary_key, root_entity: (
                    primary_key,
                    set_backedges(root_entity, self.entities_module_context),
                )
            )
            | "Set primary keys for all entities in root entity tree"
            >> beam.MapTuple(
                lambda primary_key, root_entity: generate_primary_keys_for_root_entity_tree(
                    primary_key, root_entity, self.state_code
                )
            )
        )

    def _entity_match(
        self,
        element: Tuple[
            PrimaryKey,
            Dict[Tuple[UpperBoundDate, IngestViewName], Iterable[RootEntity]],
        ],
    ) -> Tuple[PrimaryKey, RootEntity]:
        """Merges all root entities together via entity matching, merging trees
        with later upper bound dates later so their values win. Among trees with
        the same date, views backed by the identity service export merge after
        raw-data-backed views, because the identity service is the authority for
        the identity data both kinds of view may produce. Remaining ties merge
        in alphabetical order by ingest view name, so the merge order is
        deterministic across pipeline runs."""
        root_entity_merger = RootEntityUpdateMerger()
        primary_key, root_entity_dictionary = element
        merged_root_entity = None
        sorted_keys = sorted(
            root_entity_dictionary.keys(),
            key=lambda date_and_view_name: (
                date_and_view_name[0],
                date_and_view_name[1] in self.export_backed_ingest_view_names,
                date_and_view_name[1],
            ),
        )
        for date_timestamp, ingest_view_name in sorted_keys:
            root_entities = list(
                root_entity_dictionary[(date_timestamp, ingest_view_name)]
            )
            for root_entity in root_entities:
                merged_root_entity = root_entity_merger.merge_root_entity_trees(
                    merged_root_entity, root_entity  # type: ignore
                )
        if merged_root_entity is None:
            raise ValueError(
                "Merged root entity should not be None, as there should always be at least one root entity."
            )
        return primary_key, merged_root_entity
