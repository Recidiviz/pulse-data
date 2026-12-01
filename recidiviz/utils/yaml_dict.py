# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2020 Recidiviz, Inc.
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
"""Functionality for working with objects parsed from YAML."""
import copy
from collections.abc import Hashable
from pathlib import Path
from typing import IO, Any, Dict, List, Optional, Type, TypeVar, Union

import yaml
from yaml.constructor import BaseConstructor

# During setup of the environment, the setup.py from the yaml project is
# designed such that it will automatically attempt to build and install
# LibYAML bindings. The LibYAML bindings give access to C-based parsers
# which are considerably faster than their pure Python counterparts.
# In the case of Docker images and CI pipelines, these bindings are available.
# However, they may not be available in a local developer's environment.
# Therefore, we first attempt to import the CSafeLoader, and, in case it is
# not available, fall back to the slower, though still fully functional
# Python SafeLoader.
# See https://pyyaml.org/wiki/PyYAMLDocumentation.
try:
    from yaml import CSafeLoader as SafeLoader
except ImportError:
    from yaml import SafeLoader  # type: ignore

# Represents a dictionary parsed from YAML, where values in the dictionary can only contain strings, numbers, or nested
# dictionaries, but not lists.
#
# Mypy's new type engine does not support recursive types yet, so for now this does not actually provide type safety.
YAMLDictValueType = Union[str, float, "YAMLDictType", List["YAMLDictValueType"], None]  # type: ignore
YAMLDictType = Dict[str, YAMLDictValueType]  # type: ignore

T = TypeVar("T")

# The tag the YAML parser gives a << merge key.
_MERGE_KEY_TAG = "tag:yaml.org,2002:merge"


def raise_on_repeated_mapping_keys(
    constructor: BaseConstructor, root_node: yaml.Node
) -> None:
    """Raises if any mapping in the node tree under root_node repeats a key.
    Without this check, the loader silently keeps only the last value for a
    repeated key, so the earlier value is lost. A mapping with more than one
    << merge key raises too: the loader would silently flatten both merges,
    keeping only one merge's value for any key the merged mappings share.

    Call this on the composed node tree before constructing it. Constructing a
    mapping that uses a << merge key rewrites the merged-in mapping nodes in
    place, after which a legitimate override would look like a repeated key."""
    visited_node_ids: set[int] = set()
    nodes_to_visit: list[yaml.Node] = [root_node]
    while nodes_to_visit:
        node = nodes_to_visit.pop()
        # An alias is the same node object as its anchor, so an anchored node
        # can be reached more than once.
        if id(node) in visited_node_ids:
            continue
        visited_node_ids.add(id(node))
        if isinstance(node, yaml.SequenceNode):
            nodes_to_visit.extend(node.value)
            continue
        if not isinstance(node, yaml.MappingNode):
            continue
        seen_keys: set[Hashable] = set()
        saw_merge_key = False
        for key_node, value_node in node.value:
            nodes_to_visit.append(value_node)
            if key_node.tag == _MERGE_KEY_TAG:
                # Keys merged in with a single << legitimately overlap with the
                # mapping's explicit keys, and explicit keys win. The merged-in
                # mappings are themselves nodes in the tree, so the walk checks
                # them separately.
                if saw_merge_key:
                    mark = key_node.start_mark
                    raise ValueError(
                        f"The YAML file [{mark.name}] repeats the << merge key "
                        f"in one mapping, at line {mark.line + 1}. For any key "
                        f"the merged mappings share, only one merge's value "
                        f"would be kept. Merge several mappings with a single "
                        f"directive instead: <<: [*first, *second]."
                    )
                saw_merge_key = True
                continue
            key = constructor.construct_object(key_node)
            if not isinstance(key, Hashable):
                # The loader raises its own unhashable-key error during
                # construction.
                continue
            if key in seen_keys:
                mark = key_node.start_mark
                raise ValueError(
                    f"The YAML file [{mark.name}] repeats the key [{key}] in one "
                    f"mapping, at line {mark.line + 1}. Only the last value for "
                    f"the key would be kept. Remove one of them."
                )
            seen_keys.add(key)


class YAMLDict:
    """Wraps a dict parsed from YAML and provides type safety when accessing items within the dict."""

    def __init__(self, raw_yaml: YAMLDictType):
        self.raw_yaml = raw_yaml

    @classmethod
    def from_path(cls, yaml_path: str | Path) -> "YAMLDict":
        """Returns a YAMLDict loaded from the file at yaml_path. Throws if the
        file does not hold a top-level mapping or any mapping in it repeats a
        key."""
        with open(yaml_path, encoding="utf-8") as yaml_file:
            return cls.from_io(yaml_file)

    @classmethod
    def from_io(
        cls,
        contents: IO,
        *,
        loader_type: type[SafeLoader] | type[yaml.SafeLoader] = SafeLoader,
    ) -> "YAMLDict":
        """Returns a YAMLDict loaded from the given stream. Throws if the
        stream does not hold a top-level mapping or any mapping in it repeats a
        key. Pass loader_type to load with a safe loader that adds further
        checks, like the sentence calculator's ban on aliases."""
        # This replicates yaml.load(contents, Loader=loader_type), with the
        # repeated-key check run on the composed node tree between parsing and
        # construction (construction rewrites merged-in mapping nodes in place,
        # so checking afterwards would misread a legitimate << override as a
        # repeated key). Invoking the loader directly also satisfies Bandit's
        # B506 check, which only recognizes a yaml.load call as safe when the
        # loader is literally named SafeLoader or CSafeLoader.
        loader = loader_type(contents)
        try:
            root_node = loader.get_single_node()
            if root_node is None:
                loaded_raw_yaml = None
            else:
                raise_on_repeated_mapping_keys(loader, root_node)
                loaded_raw_yaml = loader.construct_document(root_node)
        finally:
            loader.dispose()
        if not isinstance(loaded_raw_yaml, dict):
            # In-memory streams like io.StringIO carry no name attribute.
            source = getattr(contents, "name", "<stream>")
            raise ValueError(
                f"Expected YAML in [{source}] to contain a top-level dictionary, "
                f"but received: {type(loaded_raw_yaml)}."
            )
        return YAMLDict(loaded_raw_yaml)

    @classmethod
    def _assert_type(cls, field: str, value: Any, value_type: Type[T]) -> T:
        if value is None or not isinstance(value, value_type):
            raise ValueError(
                f"The field [{field}] must be of type [{value_type}]. Invalid "
                f"[{field}] value, expected type [{value_type}] but received: "
                f"{type(value)}"
            )
        return value

    def pop_optional(self, field: str, value_type: Type[T]) -> Optional[T]:
        """Returns the object at the given key |field| after popping it from the
        YAMLDict. Will return None if the field does not exist or if the value at that
        field is None. Throws if the value is nonnull and not the expected |value_type|.
        """
        value = self.raw_yaml.pop(field, None)
        if value is None:
            return None
        return self._assert_type(field, value, value_type)

    def pop(self, field: str, value_type: Type[T]) -> T:
        """Returns the object at the given key |field| after popping it from the
        YAMLDict. Throws if the value is nonnull and not the expected |value_type|, or
        if the field does not exist, or if the value at that field is None.
        """
        try:
            value = self.raw_yaml.pop(field)
        except KeyError as e:
            raise KeyError(
                f"Expected nonnull [{field}] in input: {self.raw_yaml}"
            ) from e
        return self._assert_type(field, value, value_type)

    def pop_dict(self, field: str) -> "YAMLDict":
        """Returns the dictionary at the given key |field| after popping it from the
        YAMLDict. Throws if the value is nonnull but the type is not a dictionary, or
        if the field does not exist, or if the value at that field is None.
        """
        return YAMLDict(self.pop(field, dict))

    def pop_dict_optional(self, field: str) -> Optional["YAMLDict"]:
        """Returns the dictionary at the given key |field| after popping it from the
        YAMLDict. Will return None if the field does not exist or if the value at that
        field is None. Throws if the value is nonnull but the type is not a dictionary.
        """
        raw_yaml = self.pop_optional(field, dict)
        if raw_yaml is None:
            return None
        return YAMLDict(raw_yaml)

    @classmethod
    def _transform_dicts(cls, field: str, raw_yamls: List) -> List["YAMLDict"]:
        dicts = []
        for raw_yaml in raw_yamls:
            raw_yaml = cls._assert_type(field, raw_yaml, dict)
            dicts.append(YAMLDict(raw_yaml))
        return dicts

    def pop_dicts(self, field: str) -> List["YAMLDict"]:
        """Returns the list of dictionaries at the given key |field| after popping it
        from the YAMLDict. Throws if the value is nonnull but the type is not a
        list, if any of the list values are not dictionaries, if the field does not
        exist, or if the value at that field is None.
        """
        return self._transform_dicts(field, self.pop(field, list))

    def pop_dicts_optional(self, field: str) -> Optional[List["YAMLDict"]]:
        """Returns the list of dictionaries at the given key |field| after popping it
        from the YAMLDict. Throws if the value is nonnull but the type is not a
        list or if any of the list values are not dictionaries. If the field does not
        exist, or if the value at that field is None, returns None.
        """
        raw_yamls = self.pop_optional(field, list)
        if raw_yamls is None:
            return None
        return self._transform_dicts(field, raw_yamls)

    def pop_list(self, field: str, list_values_type: Type[T]) -> List[T]:
        """Returns the list of dictionaries at the given key |field| after popping it
        from the YAMLDict. Throws if the value is nonnull but the type is not a
        list, if any of the list values are not the expected |list_values_type|, if the
        field does not exist, or if the value at that field is None.
        """
        raw_yamls = self.pop(field, list)
        return [
            self._assert_type(field, raw_val, list_values_type) for raw_val in raw_yamls
        ]

    def pop_list_optional(
        self, field: str, list_values_type: Type[T]
    ) -> Optional[List[T]]:
        """Returns the list of dictionaries at the given key |field| after popping it
        from the YAMLDict. Throws if the value is nonnull but the type is not a
        list or if any of the list values are not the expected |list_values_type|. If
        the field does not exist, or if the value at that field is None, returns None.
        """
        raw_yamls = self.pop_optional(field, list)
        if raw_yamls is None:
            return None
        return [
            self._assert_type(field, raw_val, list_values_type) for raw_val in raw_yamls
        ]

    def peek_optional(self, field: str, value_type: Type[T]) -> Optional[T]:
        """Returns the object at the given key |field| without popping it from the
        YAMLDict. Will return None if the field does not exist or if the value at that
        field is None. Throws if the value is nonnull and not the expected |value_type|.
        """
        value = self.raw_yaml.get(field)
        if value is None:
            return None
        return self._assert_type(field, value, value_type)

    def peek(self, field: str, value_type: Type[T]) -> T:
        """Returns the object at the given key |field| without popping it from the
        YAMLDict. Throws if the field does not exist or if the value at that field is
        None.
        """
        try:
            value = self.raw_yaml[field]
        except KeyError as e:
            raise KeyError(
                f"Expected nonnull [{field}] in input: {self.raw_yaml}"
            ) from e
        return self._assert_type(field, value, value_type)

    def peek_type(self, field: str) -> Type:
        """Returns the type of the object at |field|. Throws if no such field exists or
        if the value at |field| is None.
        """
        return type(self.peek(field, object))

    def __len__(self) -> int:
        return len(self.raw_yaml)

    def __eq__(self, other: Any) -> bool:
        if not isinstance(other, YAMLDict):
            return False

        return self.get() == other.get()

    def __repr__(self) -> str:
        return str(self.get())

    def get(self) -> YAMLDictType:
        """Returns the underlying raw dictionary representation of the YAML."""
        return self.raw_yaml

    def keys(self) -> List[str]:
        """Returns a list of keys in this YAMLDict."""
        return list(self.raw_yaml.keys())

    def copy(self) -> "YAMLDict":
        """Returns a deep copy of this YamlDict."""
        return YAMLDict(copy.deepcopy(self.raw_yaml))
