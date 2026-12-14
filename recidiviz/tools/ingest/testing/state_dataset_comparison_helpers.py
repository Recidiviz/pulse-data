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
"""Builds the SQL that compares two state datasets whose root entities have
different primary keys, by linking root entities through their external IDs.

One dataset is the reference and the other is the sandbox. For example, if the
reference has person 1 with IDs A and B, and the sandbox has person 11 with ID A
and person 12 with ID B, the links are:

  external_id,reference_person_id,sandbox_person_id
  A,1,11
  B,1,12
"""
from types import ModuleType
from typing import cast

import pandas as pd
from google.cloud.bigquery import DatasetReference

from recidiviz.big_query.big_query_address import (
    BigQueryAddress,
    ProjectSpecificBigQueryAddress,
)
from recidiviz.big_query.big_query_client import BigQueryClient
from recidiviz.common.attr_mixins import attribute_field_type_reference_for_class
from recidiviz.common.constants.states import StateCode
from recidiviz.persistence.database.schema_utils import is_association_table
from recidiviz.persistence.entity.activity.entities import (
    StatePerson,
    StatePersonExternalId,
    StateStaff,
    StateStaffExternalId,
)
from recidiviz.persistence.entity.activity.normalized_entities import (
    NormalizedStatePerson,
    NormalizedStateStaff,
)
from recidiviz.persistence.entity.base_entity import Entity, EnumEntity
from recidiviz.persistence.entity.entities_module_context_factory import (
    entities_module_context_for_module,
)
from recidiviz.persistence.entity.entity_field_index import EntityFieldType
from recidiviz.persistence.entity.entity_utils import (
    get_entities_by_association_table_id,
    get_entity_class_in_module_with_name,
    get_entity_class_in_module_with_table_id,
)
from recidiviz.persistence.entity.root_entity_utils import (
    get_root_entity_class_for_entity,
)
from recidiviz.source_tables.source_table_config import SourceTableConfig
from recidiviz.tools.utils.compare_tables_helper import CompareTablesResult
from recidiviz.utils.string import StrictStringFormatter

REFERENCE_SIDE = "reference"
SANDBOX_SIDE = "sandbox"

_ROOT_ENTITY_ID_LINKS_CLAUSE_TEMPLATE = """
links AS (
  SELECT
    state_code,
    external_id,
    id_type,
    reference.{root_entity_id_col} AS reference_{root_entity_id_col},
    sandbox.{root_entity_id_col} AS sandbox_{root_entity_id_col}
  FROM {reference_root_entity_external_id_table} reference
  FULL OUTER JOIN
  {sandbox_root_entity_external_id_table} sandbox
  USING (state_code, external_id, id_type)
  WHERE state_code = "{state_code_filter}"
)"""

_EXTERNAL_ID_LINKS_TEMPLATE = f"""
WITH {_ROOT_ENTITY_ID_LINKS_CLAUSE_TEMPLATE}
SELECT * FROM links
"""

_ONE_TO_ONE_PAIRS_SELECT = """
SELECT DISTINCT reference_{root_entity_id_col}, sandbox_{root_entity_id_col}
FROM links
WHERE sandbox_{root_entity_id_col} IS NOT NULL AND reference_{root_entity_id_col} IS NOT NULL
QUALIFY
  -- Pick sandbox root entity PKs with exactly one associated reference PK
  COUNT(DISTINCT reference_{root_entity_id_col}) OVER (PARTITION BY sandbox_{root_entity_id_col}) = 1 AND
  -- Pick reference root entity PKs with exactly one associated sandbox root entity PKs
  COUNT(DISTINCT sandbox_{root_entity_id_col}) OVER (PARTITION BY reference_{root_entity_id_col}) = 1
"""

ONE_TO_ONE_LINKS_TEMPLATE = f"""
WITH {_ROOT_ENTITY_ID_LINKS_CLAUSE_TEMPLATE}
{_ONE_TO_ONE_PAIRS_SELECT}
"""

_IDENTICAL_EXTERNAL_ID_SETS_LINKS_TEMPLATE = f"""
WITH {_ROOT_ENTITY_ID_LINKS_CLAUSE_TEMPLATE},
one_to_one_pairs AS (
{_ONE_TO_ONE_PAIRS_SELECT}
),
-- Root entities with an external ID that the other dataset does not have
reference_entities_with_unlinked_ids AS (
  SELECT DISTINCT reference_{{root_entity_id_col}}
  FROM links
  WHERE sandbox_{{root_entity_id_col}} IS NULL
),
sandbox_entities_with_unlinked_ids AS (
  SELECT DISTINCT sandbox_{{root_entity_id_col}}
  FROM links
  WHERE reference_{{root_entity_id_col}} IS NULL
)
SELECT reference_{{root_entity_id_col}}, sandbox_{{root_entity_id_col}}
FROM one_to_one_pairs
WHERE reference_{{root_entity_id_col}} NOT IN (
    SELECT reference_{{root_entity_id_col}} FROM reference_entities_with_unlinked_ids
  )
  AND sandbox_{{root_entity_id_col}} NOT IN (
    SELECT sandbox_{{root_entity_id_col}} FROM sandbox_entities_with_unlinked_ids
  )
"""

_MULTIPLE_DATASET_1_PEOPLE_FOR_DATASET_2_PERSON_TEMPLATE = """
WITH {root_entity_id_links_clause}
SELECT
  state_code, {dataset_2_name}_{{root_entity_id_col}},
  ARRAY_AGG(
    DISTINCT {dataset_1_name}_{{root_entity_id_col}}
  ) AS associated_{dataset_1_name}_{{root_entity_id_col}}s
FROM links
WHERE {dataset_2_name}_{{root_entity_id_col}} IS NOT NULL
  AND {dataset_1_name}_{{root_entity_id_col}} IS NOT NULL
GROUP BY state_code, {dataset_2_name}_{{root_entity_id_col}}
HAVING COUNT(DISTINCT {dataset_1_name}_{{root_entity_id_col}}) > 1
"""

_MULTIPLE_SANDBOX_PEOPLE_FOR_REFERENCE_PERSON_TEMPLATE = StrictStringFormatter().format(
    _MULTIPLE_DATASET_1_PEOPLE_FOR_DATASET_2_PERSON_TEMPLATE,
    root_entity_id_links_clause=_ROOT_ENTITY_ID_LINKS_CLAUSE_TEMPLATE,
    dataset_1_name=SANDBOX_SIDE,
    dataset_2_name=REFERENCE_SIDE,
)

_MULTIPLE_REFERENCE_PEOPLE_FOR_SANDBOX_PERSON_TEMPLATE = StrictStringFormatter().format(
    _MULTIPLE_DATASET_1_PEOPLE_FOR_DATASET_2_PERSON_TEMPLATE,
    root_entity_id_links_clause=_ROOT_ENTITY_ID_LINKS_CLAUSE_TEMPLATE,
    dataset_1_name=REFERENCE_SIDE,
    dataset_2_name=SANDBOX_SIDE,
)

_EXTERNAL_IDS_MISSING_FROM_DATASET = """
WITH {root_entity_id_links_clause}
SELECT *
FROM links
WHERE {dataset_name}_{{root_entity_id_col}} IS NULL
"""

_EXTERNAL_IDS_MISSING_FROM_REFERENCE = StrictStringFormatter().format(
    _EXTERNAL_IDS_MISSING_FROM_DATASET,
    root_entity_id_links_clause=_ROOT_ENTITY_ID_LINKS_CLAUSE_TEMPLATE,
    dataset_name=REFERENCE_SIDE,
)

_EXTERNAL_IDS_MISSING_FROM_SANDBOX = StrictStringFormatter().format(
    _EXTERNAL_IDS_MISSING_FROM_DATASET,
    root_entity_id_links_clause=_ROOT_ENTITY_ID_LINKS_CLAUSE_TEMPLATE,
    dataset_name=SANDBOX_SIDE,
)


def root_entity_external_ids_address(
    root_entity_cls: type[Entity],
    dataset: DatasetReference,
) -> ProjectSpecificBigQueryAddress:
    """Returns the address of the external ID table for the root entity class in
    the dataset."""
    if root_entity_cls in {StatePerson, NormalizedStatePerson}:
        table_id = StatePersonExternalId.get_table_id()
    elif root_entity_cls in {StateStaff, NormalizedStateStaff}:
        table_id = StateStaffExternalId.get_table_id()
    else:
        raise ValueError(f"Unexpected root entity: [{root_entity_cls}]")

    return ProjectSpecificBigQueryAddress(
        project_id=dataset.project,
        dataset_id=dataset.dataset_id,
        table_id=table_id,
    )


def _format_links_template(
    template: str,
    *,
    root_entity_cls: type[Entity],
    reference_dataset: DatasetReference,
    sandbox_dataset: DatasetReference,
    state_code: StateCode,
) -> str:
    return StrictStringFormatter().format(
        template,
        root_entity_id_col=root_entity_cls.get_primary_key_column_name(),
        reference_root_entity_external_id_table=root_entity_external_ids_address(
            root_entity_cls, reference_dataset
        ).format_address_for_query(),
        sandbox_root_entity_external_id_table=root_entity_external_ids_address(
            root_entity_cls, sandbox_dataset
        ).format_address_for_query(),
        state_code_filter=state_code.value,
    )


def build_external_id_links_query(
    *,
    root_entity_cls: type[Entity],
    reference_dataset: DatasetReference,
    sandbox_dataset: DatasetReference,
    state_code: StateCode,
) -> str:
    """Returns a query with one row per external ID in either dataset, with the
    primary key of the root entity that holds it in each dataset (NULL in a
    dataset without the ID)."""
    return _format_links_template(
        _EXTERNAL_ID_LINKS_TEMPLATE,
        root_entity_cls=root_entity_cls,
        reference_dataset=reference_dataset,
        sandbox_dataset=sandbox_dataset,
        state_code=state_code,
    )


def build_root_entity_id_mapping_query(
    *,
    root_entity_cls: type[Entity],
    reference_dataset: DatasetReference,
    sandbox_dataset: DatasetReference,
    state_code: StateCode,
    require_identical_external_id_sets: bool,
) -> str:
    """Returns a query with one row per pair of root entities, one from each
    dataset, that are each other's only counterpart through their external IDs.

    Args:
        root_entity_cls: Root entity class whose primary keys to pair.
        reference_dataset: Dataset whose keys go in the reference_{pk} column.
        sandbox_dataset: Dataset whose keys go in the sandbox_{pk} column.
        state_code: State whose rows to pair.
        require_identical_external_id_sets: Whether to leave out pairs where
            either entity has an external ID the other dataset does not have.
    """
    return _format_links_template(
        (
            _IDENTICAL_EXTERNAL_ID_SETS_LINKS_TEMPLATE
            if require_identical_external_id_sets
            else ONE_TO_ONE_LINKS_TEMPLATE
        ),
        root_entity_cls=root_entity_cls,
        reference_dataset=reference_dataset,
        sandbox_dataset=sandbox_dataset,
        state_code=state_code,
    )


def write_root_entity_link_error_tables(
    *,
    bq_client: BigQueryClient,
    root_entity_cls: type[Entity],
    reference_dataset: DatasetReference,
    sandbox_dataset: DatasetReference,
    state_code: StateCode,
    output_dataset_id: str,
) -> dict[ProjectSpecificBigQueryAddress, int]:
    """Writes one table per kind of mismatch between the two datasets' root
    entities, deletes the empty ones, and returns the row count of each table it
    keeps.

    Args:
        bq_client: Client used to write, count, and delete the tables.
        root_entity_cls: Root entity class to compare.
        reference_dataset: The reference state dataset.
        sandbox_dataset: The sandbox state dataset.
        state_code: State whose rows to compare.
        output_dataset_id: Dataset in bq_client's project to write the tables to.
    """
    root_entity_id_col = root_entity_cls.get_primary_key_column_name()
    output_table_id_to_template = {
        f"multiple_sandbox_{root_entity_id_col}_for_reference_{root_entity_id_col}": (
            _MULTIPLE_SANDBOX_PEOPLE_FOR_REFERENCE_PERSON_TEMPLATE
        ),
        f"multiple_reference_{root_entity_id_col}_for_sandbox_{root_entity_id_col}": (
            _MULTIPLE_REFERENCE_PEOPLE_FOR_SANDBOX_PERSON_TEMPLATE
        ),
        f"{root_entity_id_col}s_missing_from_reference": (
            _EXTERNAL_IDS_MISSING_FROM_REFERENCE
        ),
        f"{root_entity_id_col}s_missing_from_sandbox": (
            _EXTERNAL_IDS_MISSING_FROM_SANDBOX
        ),
    }

    jobs = [
        bq_client.create_table_from_query_async(
            address=BigQueryAddress(
                dataset_id=output_dataset_id, table_id=output_table_id
            ),
            query=_format_links_template(
                template,
                root_entity_cls=root_entity_cls,
                reference_dataset=reference_dataset,
                sandbox_dataset=sandbox_dataset,
                state_code=state_code,
            ),
            use_query_cache=False,
            overwrite=True,
        )
        for output_table_id, template in output_table_id_to_template.items()
    ]
    bq_client.wait_for_big_query_jobs(jobs)

    error_table_addresses = {}
    for table_id, row_count in bq_client.get_row_counts_for_tables(
        output_dataset_id
    ).items():
        if table_id not in output_table_id_to_template:
            continue
        table_address = ProjectSpecificBigQueryAddress(
            project_id=bq_client.project_id,
            dataset_id=output_dataset_id,
            table_id=table_id,
        )
        if row_count == 0:
            bq_client.delete_table(address=table_address.to_project_agnostic_address())
            continue
        error_table_addresses[table_address] = row_count
    return error_table_addresses


def root_entity_class_for_table(
    *, entities_module: ModuleType, table_id: str
) -> type[Entity]:
    """Returns the root entity class whose trees hold the rows of the table. For
    an association table, returns the root of its first associated entity."""
    if is_association_table(table_id):
        entity_cls, _ = get_entities_by_association_table_id(
            entities_module_context_for_module(entities_module), table_id
        )
    else:
        entity_cls = get_entity_class_in_module_with_table_id(entities_module, table_id)
    return cast(type[Entity], get_root_entity_class_for_entity(entity_cls))


def is_enum_entity_table(*, entities_module: ModuleType, table_id: str) -> bool:
    """Returns whether the table holds an EnumEntity class."""
    if is_association_table(table_id):
        return False
    return issubclass(
        get_entity_class_in_module_with_table_id(entities_module, table_id),
        EnumEntity,
    )


def is_comparable_table(*, entities_module: ModuleType, table_id: str) -> bool:
    """Returns whether the table's rows can be compared across datasets on their
    own, which is false for enum entity tables whose parent is not the root
    entity."""
    if not is_enum_entity_table(entities_module=entities_module, table_id=table_id):
        return True
    entity_cls = get_entity_class_in_module_with_table_id(entities_module, table_id)
    back_edge_fields = (
        entities_module_context_for_module(entities_module)
        .field_index()
        .get_all_entity_fields(entity_cls, EntityFieldType.BACK_EDGE)
    )
    root_back_edge_field = get_root_entity_class_for_entity(
        entity_cls
    ).back_edge_field_name()
    return not back_edge_fields - {root_back_edge_field}


def differences_key_columns(*, entities_module: ModuleType, table_id: str) -> list[str]:
    """Returns the columns that keep their values in a differences table built
    from the table's comparable rows, even where both sides agree."""
    if is_association_table(table_id):
        return []
    entity_cls = get_entity_class_in_module_with_table_id(entities_module, table_id)
    return ["external_id"] if entity_cls.has_field("external_id") else []


def build_comparable_rows_query(
    *,
    entities_module: ModuleType,
    source_table: SourceTableConfig,
    dataset: DatasetReference,
    side: str,
    root_entity_id_mapping: ProjectSpecificBigQueryAddress,
) -> str:
    """Returns a query over the table in the dataset that keeps the rows of mapped
    root entities, in a form that compares across datasets: each primary and
    foreign key is dropped, comparable_{pk} holds the reference dataset's root
    entity key, and each direct enum child table is folded into a
    {enum_table}_json column.

    For example, for state_person_race rows of sandbox person 11, which the
    mapping pairs with reference person 1:

      person_race_id,person_id,race
      1101,11,WHITE

    the query returns:

      comparable_person_id,race
      1,WHITE

    Args:
        entities_module: Module that defines the dataset's entity classes.
        source_table: Config of the table to query.
        dataset: Dataset that holds the table.
        side: Which side of the mapping the dataset is, REFERENCE_SIDE or
            SANDBOX_SIDE.
        root_entity_id_mapping: Table with reference_{pk} and sandbox_{pk}
            columns that pairs the root entities to keep.
    """
    table_id = source_table.address.table_id
    if is_association_table(table_id):
        return _comparable_association_rows_query(
            entities_module=entities_module,
            association_table_id=table_id,
            dataset=dataset,
            side=side,
            root_entity_id_mapping=root_entity_id_mapping,
        )

    entity_cls = get_entity_class_in_module_with_table_id(entities_module, table_id)
    source_table_columns = {f.name for f in source_table.schema_fields}
    entity_fields = attribute_field_type_reference_for_class(entity_cls).fields
    # The only source table columns that are not entity attributes are foreign
    # keys.
    foreign_key_columns = source_table_columns - entity_fields
    columns_to_exclude_str = ",".join(
        [entity_cls.get_primary_key_column_name(), *sorted(foreign_key_columns)]
    )
    filtered_rows_query = _mapped_entity_rows_query(
        entities_module=entities_module,
        entity_cls=entity_cls,
        dataset=dataset,
        side=side,
        root_entity_id_mapping=root_entity_id_mapping,
    )
    return f"""SELECT * EXCEPT ({columns_to_exclude_str})
FROM ({filtered_rows_query})"""


def _direct_enum_entity_child_classes(
    entities_module: ModuleType, entity_cls: type[Entity]
) -> set[type[EnumEntity]]:
    """Returns the EnumEntity classes that are direct children of entity_cls."""
    enum_classes = set()
    class_reference = attribute_field_type_reference_for_class(entity_cls)
    for field_name in class_reference.fields:
        attr_info = class_reference.get_field_info(field_name)
        if not attr_info.referenced_cls_name:
            continue
        referenced_cls = get_entity_class_in_module_with_name(
            entities_module, attr_info.referenced_cls_name
        )
        if issubclass(referenced_cls, EnumEntity):
            enum_classes.add(referenced_cls)
    return enum_classes


def _mapped_entity_rows_query(
    *,
    entities_module: ModuleType,
    entity_cls: type[Entity],
    dataset: DatasetReference,
    side: str,
    root_entity_id_mapping: ProjectSpecificBigQueryAddress,
) -> str:
    """Returns a query over the entity's table in the dataset that keeps the rows
    of mapped root entities, adds comparable_{pk}, and folds each direct enum
    child table into a {enum_table}_json column. Keeps every key column."""
    root_entity_cls = cast(
        type[Entity],
        get_root_entity_class_for_entity(
            get_entity_class_in_module_with_name(entities_module, entity_cls.__name__)
        ),
    )
    root_entity_id_col = root_entity_cls.get_primary_key_column_name()
    state_table = ProjectSpecificBigQueryAddress(
        project_id=dataset.project,
        dataset_id=dataset.dataset_id,
        table_id=entity_cls.get_table_id(),
    ).format_address_for_query()

    entity_id_col = entity_cls.get_primary_key_column_name()
    enum_entity_child_join_clauses = []
    for enum_entity_cls in _direct_enum_entity_child_classes(
        entities_module, entity_cls
    ):
        enum_table = ProjectSpecificBigQueryAddress(
            project_id=dataset.project,
            dataset_id=dataset.dataset_id,
            table_id=enum_entity_cls.get_table_id(),
        ).format_address_for_query()
        enum_field_name = enum_entity_cls.get_enum_field_name()
        raw_text_field_name = enum_entity_cls.get_raw_text_field_name()
        enum_entity_child_join_clauses.append(
            f"""LEFT OUTER JOIN (
    SELECT 
      {entity_id_col}, 
      TO_JSON_STRING(
        ARRAY_AGG(STRUCT({enum_field_name}, {raw_text_field_name})
        ORDER BY {enum_field_name}, {raw_text_field_name})
      ) AS {enum_entity_cls.get_table_id()}_json
    FROM {enum_table} 
    GROUP BY {entity_id_col}
  )
  USING ({entity_id_col})
"""
        )
    enum_entity_column_join_clauses_str = "".join(enum_entity_child_join_clauses)
    return f"""
  SELECT 
    * EXCEPT(
     sandbox_{root_entity_id_col},
     reference_{root_entity_id_col}
    ), 
    reference_{root_entity_id_col} AS comparable_{root_entity_id_col}
  FROM {state_table} t
  JOIN {root_entity_id_mapping.format_address_for_query()}
  ON t.{root_entity_id_col} = {side}_{root_entity_id_col}
  {enum_entity_column_join_clauses_str}
"""


def _comparable_association_rows_query(
    *,
    entities_module: ModuleType,
    association_table_id: str,
    dataset: DatasetReference,
    side: str,
    root_entity_id_mapping: ProjectSpecificBigQueryAddress,
) -> str:
    """Returns a query over the association table in the dataset that identifies
    each associated entity by its root entity's comparable key and its own
    external_id."""
    (
        associated_entity_1_cls,
        associated_entity_2_cls,
    ) = get_entities_by_association_table_id(
        entities_module_context_for_module(entities_module), association_table_id
    )
    root_entity_cls = cast(
        type[Entity], get_root_entity_class_for_entity(associated_entity_1_cls)
    )
    comparable_root_entity_id_col = (
        f"comparable_{root_entity_cls.get_primary_key_column_name()}"
    )
    association_table = ProjectSpecificBigQueryAddress(
        project_id=dataset.project,
        dataset_id=dataset.dataset_id,
        table_id=association_table_id,
    ).format_address_for_query()

    t1_name = associated_entity_1_cls.get_table_id()
    t1_clause = _mapped_entity_rows_query(
        entities_module=entities_module,
        entity_cls=associated_entity_1_cls,
        dataset=dataset,
        side=side,
        root_entity_id_mapping=root_entity_id_mapping,
    )
    t2_name = associated_entity_2_cls.get_table_id()
    t2_clause = _mapped_entity_rows_query(
        entities_module=entities_module,
        entity_cls=associated_entity_2_cls,
        dataset=dataset,
        side=side,
        root_entity_id_mapping=root_entity_id_mapping,
    )
    return f"""
SELECT
  {t1_name}.{comparable_root_entity_id_col} AS {t1_name}_{comparable_root_entity_id_col},
  {t2_name}.{comparable_root_entity_id_col} AS {t2_name}_{comparable_root_entity_id_col},
  {t1_name}.external_id AS {t1_name}_external_id,
  {t2_name}.external_id AS {t2_name}_external_id,
FROM
  {association_table} association
JOIN (
{t1_clause}
) {t1_name}
USING({associated_entity_1_cls.get_primary_key_column_name()})
JOIN (
{t2_clause}
) {t2_name}
USING({associated_entity_2_cls.get_primary_key_column_name()})
"""


def comparison_results_df(
    table_to_result: dict[str, CompareTablesResult]
) -> pd.DataFrame:
    """Returns one row of comparison statistics per table, with a leading table_id
    column. Leaves out tables with no rows in either dataset."""
    non_zero_rows_dfs = []
    for table, result in table_to_result.items():
        if result.count_original == 0 and result.count_new == 0:
            continue
        labeled_df = result.comparison_stats_df.copy()
        labeled_df.insert(0, "table_id", table)
        non_zero_rows_dfs.append(labeled_df)
    return pd.concat(non_zero_rows_dfs, axis=0, ignore_index=True)
