# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2021 Recidiviz, Inc.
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
"""Tests for YAMLDict."""
import io
import os
import tempfile
import unittest

from recidiviz.utils.yaml_dict import YAMLDict


class TestYAMLDictLoading(unittest.TestCase):
    """Tests for YAMLDict.from_path and YAMLDict.from_io."""

    def test_from_io_loads_mapping(self) -> None:
        yaml_dict = YAMLDict.from_io(io.StringIO("key: value\nother_key: 3\n"))
        self.assertEqual({"key": "value", "other_key": 3}, yaml_dict.get())

    def test_from_path_repeated_key_raises(self) -> None:
        # The repeated-key YAML is written to a temp directory rather than
        # checked in as a fixture because pre-commit hooks reject tracked YAML
        # files with repeated keys.
        contents = """name: config
name: other
"""
        with tempfile.TemporaryDirectory() as temp_dir:
            yaml_path = os.path.join(temp_dir, "repeated_key.yaml")
            with open(yaml_path, "w", encoding="utf-8") as yaml_file:
                yaml_file.write(contents)

            with self.assertRaisesRegex(
                ValueError,
                r"^The YAML file \[.*repeated_key\.yaml\] repeats the key \[name\] "
                r"in one mapping, at line 2\. Only the last value for the key "
                r"would be kept\. Remove one of them\.$",
            ):
                YAMLDict.from_path(yaml_path)

    def test_from_io_repeated_key_raises(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^The YAML file \[.*\] repeats the key \[key\] in one mapping, at "
            r"line 2\. Only the last value for the key would be kept\. Remove one "
            r"of them\.$",
        ):
            YAMLDict.from_io(io.StringIO("key: 1\nkey: 2\n"))

    def test_from_io_nested_repeated_key_raises(self) -> None:
        contents = """outer:
  inner: 1
  inner: 2
"""
        with self.assertRaisesRegex(
            ValueError,
            r"^The YAML file \[.*\] repeats the key \[inner\] in one mapping, at "
            r"line 3\. Only the last value for the key would be kept\. Remove one "
            r"of them\.$",
        ):
            YAMLDict.from_io(io.StringIO(contents))

    def test_from_io_aliases_and_merge_keys_still_load(self) -> None:
        contents = """defaults: &defaults
  a: 1
  b: 2
first:
  <<: *defaults
  b: 3
"""
        yaml_dict = YAMLDict.from_io(io.StringIO(contents))
        self.assertEqual(
            {"defaults": {"a": 1, "b": 2}, "first": {"a": 1, "b": 3}},
            yaml_dict.get(),
        )

    def test_from_io_chained_merge_with_override_loads(self) -> None:
        """Constructing a mapping that uses a << merge key rewrites the
        merged-in mapping nodes in place, so a check that runs during
        construction would misread mid's legitimate override of a as a
        repeated key when top merges mid in."""
        contents = """base: &base
  a: 1
mid: &mid
  <<: *base
  a: 2
top:
  <<: *mid
"""
        yaml_dict = YAMLDict.from_io(io.StringIO(contents))
        self.assertEqual(
            {"base": {"a": 1}, "mid": {"a": 2}, "top": {"a": 2}},
            yaml_dict.get(),
        )

    def test_from_io_repeated_merge_key_raises(self) -> None:
        """The loader silently flattens a mapping that lists << twice, keeping
        only one merge's value for any key both merged mappings carry."""
        contents = """first: &first
  a: 1
second: &second
  a: 2
combined:
  <<: *first
  <<: *second
"""
        with self.assertRaisesRegex(
            ValueError,
            r"^The YAML file \[.*\] repeats the << merge key in one mapping, at "
            r"line 7\. For any key the merged mappings share, only one merge's "
            r"value would be kept\. Merge several mappings with a single "
            r"directive instead: <<: \[\*first, \*second\]\.$",
        ):
            YAMLDict.from_io(io.StringIO(contents))

    def test_from_io_merge_sequence_with_overlapping_operands_loads(self) -> None:
        """A single << directive merging several mappings that share a key is
        defined YAML behavior: the operand earlier in the sequence wins."""
        contents = """first: &first
  a: 1
  b: 1
second: &second
  b: 2
  c: 2
combined:
  <<: [*first, *second]
"""
        yaml_dict = YAMLDict.from_io(io.StringIO(contents))
        self.assertEqual(
            {
                "first": {"a": 1, "b": 1},
                "second": {"b": 2, "c": 2},
                "combined": {"a": 1, "b": 1, "c": 2},
            },
            yaml_dict.get(),
        )

    def test_from_io_repeated_key_in_inline_merge_mapping_raises(self) -> None:
        """The loader flattens a merge operand at the node level without
        constructing it as its own mapping, so a key repeated inside the
        operand needs the walk to visit the operand node itself."""
        contents = """first:
  <<: { key: 1, key: 2 }
"""
        with self.assertRaisesRegex(
            ValueError,
            r"^The YAML file \[.*\] repeats the key \[key\] in one mapping, at "
            r"line 2\. Only the last value for the key would be kept\. Remove one "
            r"of them\.$",
        ):
            YAMLDict.from_io(io.StringIO(contents))

    def test_from_io_repeated_key_in_merge_mapping_list_raises(self) -> None:
        contents = """first:
  <<: [{ a: 1 }, { key: 1, key: 2 }]
"""
        with self.assertRaisesRegex(
            ValueError,
            r"^The YAML file \[.*\] repeats the key \[key\] in one mapping, at "
            r"line 2\. Only the last value for the key would be kept\. Remove one "
            r"of them\.$",
        ):
            YAMLDict.from_io(io.StringIO(contents))

    def test_from_io_top_level_list_raises(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Expected YAML in \[<stream>\] to contain a top-level dictionary, "
            r"but received: <class 'list'>\.$",
        ):
            YAMLDict.from_io(io.StringIO("- first\n- second\n"))

    def test_from_path_top_level_list_raises(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            yaml_path = os.path.join(temp_dir, "top_level_list.yaml")
            with open(yaml_path, "w", encoding="utf-8") as yaml_file:
                yaml_file.write("- first\n- second\n")

            with self.assertRaisesRegex(
                ValueError,
                r"^Expected YAML in \[.*top_level_list\.yaml\] to contain a "
                r"top-level dictionary, but received: <class 'list'>\.$",
            ):
                YAMLDict.from_path(yaml_path)


class TestYAMLDict(unittest.TestCase):
    """Tests for YAMLDict."""

    def test_pop_optionals_no_field(self) -> None:
        yaml_dict = YAMLDict(raw_yaml={"my_key": "my_value"})
        self.assertIsNone(yaml_dict.peek_optional("missing_key", str))
        self.assertIsNone(yaml_dict.pop_optional("missing_key", str))
        self.assertIsNone(yaml_dict.pop_dict_optional("missing_key"))
        self.assertIsNone(yaml_dict.pop_dicts_optional("missing_key"))
        self.assertIsNone(yaml_dict.pop_list_optional("missing_key", str))

    def test_pop_optional_none_value(self) -> None:
        yaml_dict = YAMLDict(raw_yaml={"my_key": None})
        self.assertIsNone(yaml_dict.peek_optional("my_key", str))
        self.assertIsNone(yaml_dict.pop_optional("my_key", str))
        self.assertIsNone(yaml_dict.pop_dict_optional("my_key"))
        self.assertIsNone(yaml_dict.pop_dicts_optional("my_key"))
        self.assertIsNone(yaml_dict.pop_list_optional("my_key", str))

    def test_optionals_wrong_type_raises(self) -> None:
        yaml_dict = YAMLDict(raw_yaml={"my_key": "my_str"})
        with self.assertRaisesRegex(
            ValueError, r"The field \[my_key\] must be of type \[<class 'int'>\]"
        ):
            _ = yaml_dict.peek_optional("my_key", int)

        yaml_dict = YAMLDict(raw_yaml={"my_key": "my_str"})
        with self.assertRaisesRegex(
            ValueError, r"The field \[my_key\] must be of type \[<class 'dict'>\]"
        ):
            _ = yaml_dict.pop_dict_optional("my_key")

        yaml_dict = YAMLDict(raw_yaml={"my_key": "my_str"})
        with self.assertRaisesRegex(
            ValueError, r"The field \[my_key\] must be of type \[<class 'list'>\]"
        ):
            _ = yaml_dict.pop_dicts_optional("my_key")

        yaml_dict = YAMLDict(raw_yaml={"my_key": "my_str"})
        with self.assertRaisesRegex(
            ValueError, r"The field \[my_key\] must be of type \[<class 'list'>\]"
        ):
            _ = yaml_dict.pop_list_optional("my_key", str)

    def test_peek_optional_does_not_consume(self) -> None:
        yaml_dict = YAMLDict(raw_yaml={"my_key": "my_str"})
        self.assertEqual("my_str", yaml_dict.peek_optional("my_key", str))
        self.assertEqual(1, len(yaml_dict))

    def test_pop_none_value_throws(self) -> None:
        key = "my_key"

        yaml_dict = YAMLDict(raw_yaml={key: None})
        with self.assertRaisesRegex(
            ValueError, r"The field \[my_key\] must be of type \[<class 'object'>\]"
        ):
            _ = yaml_dict.peek_type(key)

        yaml_dict = YAMLDict(raw_yaml={key: None})
        with self.assertRaisesRegex(
            ValueError, r"The field \[my_key\] must be of type \[<class 'str'>\]"
        ):
            _ = yaml_dict.peek(key, str)

        yaml_dict = YAMLDict(raw_yaml={key: None})
        with self.assertRaisesRegex(
            ValueError, r"The field \[my_key\] must be of type \[<class 'str'>\]"
        ):
            _ = yaml_dict.pop(key, str)

        yaml_dict = YAMLDict(raw_yaml={key: None})
        with self.assertRaisesRegex(
            ValueError, r"The field \[my_key\] must be of type \[<class 'dict'>\]"
        ):
            _ = yaml_dict.pop_dict(key)

        yaml_dict = YAMLDict(raw_yaml={key: None})
        with self.assertRaisesRegex(
            ValueError, r"The field \[my_key\] must be of type \[<class 'list'>\]"
        ):
            _ = yaml_dict.pop_dicts(key)

        yaml_dict = YAMLDict(raw_yaml={key: None})
        with self.assertRaisesRegex(
            ValueError, r"The field \[my_key\] must be of type \[<class 'list'>\]"
        ):
            _ = yaml_dict.pop_list(key, str)

    def test_pop_missing_key_throws(self) -> None:
        key = "my_key"
        error_regex = r"Expected nonnull \[my_key\] in input"

        yaml_dict = YAMLDict(raw_yaml={})
        with self.assertRaisesRegex(KeyError, error_regex):
            _ = yaml_dict.peek_type(key)

        yaml_dict = YAMLDict(raw_yaml={})
        with self.assertRaisesRegex(KeyError, error_regex):
            _ = yaml_dict.peek(key, str)

        yaml_dict = YAMLDict(raw_yaml={})
        with self.assertRaisesRegex(KeyError, error_regex):
            _ = yaml_dict.pop(key, str)

        yaml_dict = YAMLDict(raw_yaml={})
        with self.assertRaisesRegex(KeyError, error_regex):
            _ = yaml_dict.pop_dict(key)

        yaml_dict = YAMLDict(raw_yaml={})
        with self.assertRaisesRegex(KeyError, error_regex):
            _ = yaml_dict.pop_dicts(key)

        yaml_dict = YAMLDict(raw_yaml={})
        with self.assertRaisesRegex(KeyError, error_regex):
            _ = yaml_dict.pop_list(key, str)

    def test_pop(self) -> None:
        yaml_dict = YAMLDict(
            raw_yaml={
                "my_key": "my_str",
                "bad_type_str": 123,
            }
        )

        self.assertEqual(str, yaml_dict.peek_type("my_key"))
        self.assertEqual(int, yaml_dict.peek_type("bad_type_str"))
        self.assertEqual("my_str", yaml_dict.pop("my_key", str))
        with self.assertRaisesRegex(
            ValueError,
            r"Invalid \[bad_type_str\] value, expected type \[<class 'str'>\] but "
            r"received: ",
        ):
            _ = yaml_dict.pop("bad_type_str", str)
        self.assertEqual(0, len(yaml_dict))

    def test_pop_optional(self) -> None:
        yaml_dict = YAMLDict(
            raw_yaml={
                "my_key": "my_str",
                "bad_type_str": 123,
            }
        )

        self.assertEqual(str, yaml_dict.peek_type("my_key"))
        self.assertEqual(int, yaml_dict.peek_type("bad_type_str"))
        self.assertEqual("my_str", yaml_dict.pop_optional("my_key", str))
        with self.assertRaisesRegex(
            ValueError,
            r"Invalid \[bad_type_str\] value, expected type \[<class 'str'>\] but "
            r"received: ",
        ):
            _ = yaml_dict.pop_optional("bad_type_str", str)
        self.assertEqual(0, len(yaml_dict))

    def test_pop_dicts(self) -> None:
        yaml_dict = YAMLDict(
            raw_yaml={
                "empty_list": [],
                "my_key": [{"inner_key": "inner_value"}],
                "bad_types": ["my_str", {}],
            }
        )

        self.assertEqual(list, yaml_dict.peek_type("empty_list"))
        self.assertEqual(list, yaml_dict.peek_type("my_key"))
        self.assertEqual([], yaml_dict.pop_dicts("empty_list"))
        self.assertEqual(
            [YAMLDict({"inner_key": "inner_value"})], yaml_dict.pop_dicts("my_key")
        )
        with self.assertRaisesRegex(
            ValueError,
            r"Invalid \[bad_types\] value, expected type \[<class 'dict'>\] but "
            r"received: <class 'str'>",
        ):
            _ = yaml_dict.pop_dicts("bad_types")
        self.assertEqual(0, len(yaml_dict))

    def test_pop_dicts_optional(self) -> None:
        yaml_dict = YAMLDict(
            raw_yaml={
                "empty_list": [],
                "my_key": [{"inner_key": "inner_value"}],
                "bad_types": ["my_str", {}],
            }
        )

        self.assertEqual(list, yaml_dict.peek_type("empty_list"))
        self.assertEqual(list, yaml_dict.peek_type("my_key"))
        self.assertEqual([], yaml_dict.pop_dicts_optional("empty_list"))
        self.assertEqual(
            [YAMLDict({"inner_key": "inner_value"})],
            yaml_dict.pop_dicts_optional("my_key"),
        )

        with self.assertRaisesRegex(
            ValueError,
            r"Invalid \[bad_types\] value, expected type \[<class 'dict'>\] but "
            r"received: <class 'str'>",
        ):
            _ = yaml_dict.pop_dicts_optional("bad_types")
        self.assertEqual(0, len(yaml_dict))

    def test_pop_dict(self) -> None:
        yaml_dict = YAMLDict(
            raw_yaml={"empty_dict": {}, "my_key": {"inner_key": "inner_value"}}
        )

        self.assertEqual(dict, yaml_dict.peek_type("empty_dict"))
        self.assertEqual(dict, yaml_dict.peek_type("my_key"))
        self.assertEqual(YAMLDict({}), yaml_dict.pop_dict("empty_dict"))
        self.assertEqual(
            YAMLDict({"inner_key": "inner_value"}), yaml_dict.pop_dict("my_key")
        )
        self.assertEqual(0, len(yaml_dict))

    def test_pop_dict_optional(self) -> None:
        yaml_dict = YAMLDict(
            raw_yaml={"empty_dict": {}, "my_key": {"inner_key": "inner_value"}}
        )

        self.assertEqual(dict, yaml_dict.peek_type("empty_dict"))
        self.assertEqual(dict, yaml_dict.peek_type("my_key"))
        self.assertEqual(YAMLDict({}), yaml_dict.pop_dict_optional("empty_dict"))
        self.assertEqual(
            YAMLDict({"inner_key": "inner_value"}),
            yaml_dict.pop_dict_optional("my_key"),
        )
        self.assertEqual(0, len(yaml_dict))

    def test_pop_list(self) -> None:
        yaml_dict = YAMLDict(
            raw_yaml={
                "empty_list": [],
                "my_key": ["foo", "bar"],
                "list_bad_values": ["foo", 8],
            }
        )

        self.assertEqual([], yaml_dict.pop_list("empty_list", str))
        self.assertEqual(["foo", "bar"], yaml_dict.pop_list("my_key", str))

        with self.assertRaisesRegex(
            ValueError,
            r"Invalid \[list_bad_values\] value, expected type \[<class 'int'>\] "
            r"but received: <class 'str'>",
        ):
            _ = yaml_dict.pop_list("list_bad_values", int)
        self.assertEqual(0, len(yaml_dict))

    def test_pop_list_optional(self) -> None:
        yaml_dict = YAMLDict(
            raw_yaml={
                "empty_list": [],
                "my_key": ["foo", "bar"],
                "list_bad_values": ["foo", 8],
            }
        )

        self.assertEqual([], yaml_dict.pop_list_optional("empty_list", str))
        self.assertEqual(["foo", "bar"], yaml_dict.pop_list_optional("my_key", str))
        with self.assertRaisesRegex(
            ValueError,
            r"Invalid \[list_bad_values\] value, expected type \[<class 'int'>\] "
            r"but received: <class 'str'>",
        ):
            _ = yaml_dict.pop_list_optional("list_bad_values", int)
        self.assertEqual(0, len(yaml_dict))
