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
"""Manifest compiler delegate for the identity ingest pipeline."""

from enum import Enum
from typing import Type

import recidiviz.pipelines.ingest.identity
from recidiviz.common.constants.identity import NameUse, PersonType, PhoneType
from recidiviz.common.constants.tenants import Tenant
from recidiviz.common.demographics import Ethnicity, Gender, Race, Sex
from recidiviz.ingest.direct.direct_ingest_regions import DirectIngestRegion
from recidiviz.ingest.direct.ingest_mappings.custom_function_registry import (
    CustomFunctionRegistry,
)
from recidiviz.ingest.direct.ingest_mappings.ingest_view_manifest_compiler_delegate import (
    IngestViewManifestCompilerDelegate,
    yaml_mappings_filepath,
)
from recidiviz.ingest.direct.types.ingest_pipeline_type import IngestPipelineType
from recidiviz.persistence.entity.base_entity import Entity, EntityT
from recidiviz.persistence.entity.entity_deserialize import (
    DeserializableEntityFieldValue,
    EntityFactory,
)
from recidiviz.persistence.entity.entity_utils import (
    get_entity_class_in_module_with_name,
)
from recidiviz.persistence.entity.identity import (
    identity_fragment_entities as identity_fragment_entities_module,
)
from recidiviz.persistence.entity.identity import (
    identity_fragment_entity_factories as identity_fragment_entity_factories_module,
)


class IdentityIngestViewManifestCompilerDelegate(IngestViewManifestCompilerDelegate):
    """Manifest compiler delegate for building IdentityFragment entity trees
    from identity mapping YAMLs stored under `identity_mappings/` subdirectories.
    """

    def __init__(self, region: DirectIngestRegion) -> None:
        self.region = region
        # For state-code tenants the tenant's value is the upper-case region
        # code; future non-state tenants will require a different mechanism.
        self.tenant = Tenant(region.region_code.upper())
        self._entity_cls_cache: dict[str, Type[Entity]] = {}
        self._enum_cls_cache: dict[str, Type[Enum]] = {}

    def get_ingest_view_manifest_path(self, ingest_view_name: str) -> str:
        return yaml_mappings_filepath(
            region=self.region,
            ingest_view_name=ingest_view_name,
            ingest_pipeline_type=IngestPipelineType.IDENTITY,
        )

    def get_common_args(self) -> dict[str, DeserializableEntityFieldValue]:
        return {"tenant": self.tenant}

    def get_entity_factory_class(self, entity_cls_name: str) -> Type[EntityFactory]:
        factory_cls_name = f"{entity_cls_name}Factory"
        factory_cls = getattr(
            identity_fragment_entity_factories_module, factory_cls_name, None
        )
        if factory_cls is None:
            raise ValueError(
                f"No factory class [{factory_cls_name}] found in "
                f"identity.identity_fragment_entity_factories."
            )
        return factory_cls

    def get_entity_cls(self, entity_cls_name: str) -> Type[Entity]:
        if entity_cls_name in self._entity_cls_cache:
            return self._entity_cls_cache[entity_cls_name]
        entity_cls = get_entity_class_in_module_with_name(
            identity_fragment_entities_module, entity_cls_name
        )
        self._entity_cls_cache[entity_cls_name] = entity_cls
        return entity_cls

    def get_enum_cls(self, enum_cls_name: str) -> Type[Enum]:
        if not self._enum_cls_cache:
            self._hydrate_enum_cls_cache()
        if enum_cls_name not in self._enum_cls_cache:
            raise ValueError(f"Unexpected enum class name [{enum_cls_name}].")
        return self._enum_cls_cache[enum_cls_name]

    def _hydrate_enum_cls_cache(self) -> None:
        for enum_cls in (Ethnicity, Gender, NameUse, PersonType, PhoneType, Race, Sex):
            self._enum_cls_cache[enum_cls.__name__] = enum_cls

    def get_custom_function_registry(self) -> CustomFunctionRegistry:
        return CustomFunctionRegistry(
            custom_functions_root_module=recidiviz.pipelines.ingest.identity
        )

    def get_filter_if_all_null_fields(self, entity_cls: Type[EntityT]) -> list[str]:
        if issubclass(entity_cls, identity_fragment_entities_module.IdentityEmail):
            return ["address"]
        if issubclass(
            entity_cls, identity_fragment_entities_module.IdentityPhoneNumber
        ):
            return ["number"]
        if issubclass(entity_cls, identity_fragment_entities_module.IdentityAlias):
            return ["given_name", "middle_name", "surname", "name_suffix"]
        # A name whose parts all cleaned away carries no information; drop it
        # rather than emit an empty name entity.
        if issubclass(entity_cls, identity_fragment_entities_module.IdentityName):
            return [
                "given_name",
                "preferred_name",
                "middle_name",
                "surname",
                "name_suffix",
            ]
        # IdentityAttributes requires at least one attribute set (see its
        # __attrs_post_init__), so when every attribute filtered away the
        # object must be dropped, not built empty.
        if issubclass(entity_cls, identity_fragment_entities_module.IdentityAttributes):
            return [
                "name",
                "birthdate",
                "gender",
                "sex",
                "races",
                "ethnicity",
                "phone_numbers",
                "emails",
                "aliases",
            ]
        return []

    def is_json_field(self, entity_cls: Type[EntityT], field_name: str) -> bool:
        return False
