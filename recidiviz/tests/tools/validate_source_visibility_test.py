# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2024 Recidiviz, Inc.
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
"""Tests for validate source visibility tool."""


import os
import unittest
from unittest.mock import MagicMock, patch

from recidiviz.tests.tools import fixtures
from recidiviz.tools.file_dependencies import Callsite
from recidiviz.tools.validate_source_visibility import (
    DependencyAnalysisResult,
    InvalidSourceVisibilityError,
    get_invalid_dependencies_for_entrypoint,
    is_valid_module_dependency,
    make_module_matcher,
    validate_dependencies_for_entrypoint,
)

_SINGLE_PACKAGE_IMPORT_FILEPATH = os.path.join(
    os.path.dirname(fixtures.__file__), "single_package_import.py"
)


class ValidateSourceVisibilityTest(unittest.TestCase):
    """Tests for validate source visibility tool."""

    def test_validate_is_valid(self) -> None:
        validate_dependencies_for_entrypoint(
            "recidiviz.tests.tools.fixtures.example_dependency_entrypoint",
            valid_module_prefixes=make_module_matcher(
                {"recidiviz.common", "recidiviz.tests.tools", "recidiviz.utils"}
            ),
        )

    def test_validate_is_valid_from_init(self) -> None:
        validate_dependencies_for_entrypoint(
            "recidiviz.tests.tools.fixtures.a.b.d",
            valid_module_prefixes=make_module_matcher(
                {
                    "recidiviz.tests.tools.fixtures.a.b.i",  # imported from __init__
                }
            ),
        )

    def test_validate_is_invalid_only_from_entrypoint(self) -> None:
        with self.assertRaisesRegex(
            InvalidSourceVisibilityError,
            r"no allowed prefix covers[\s\S]*"
            r"recidiviz\.tests\.tools\.fixtures\.no_imports",
        ):
            validate_dependencies_for_entrypoint(
                "recidiviz.tests.tools.fixtures.single_import",
                valid_module_prefixes=make_module_matcher(set()),
            )

    def test_validate_is_valid_only_from_entrypoint(self) -> None:
        validate_dependencies_for_entrypoint(
            "recidiviz.tests.tools.fixtures.single_import",
            valid_module_prefixes=make_module_matcher(
                {"recidiviz.tests.tools.fixtures.no_imports"}
            ),
        )

    def test_validate_is_invalid(self) -> None:
        with self.assertRaisesRegex(
            InvalidSourceVisibilityError,
            r"^Entrypoint \[recidiviz\.tests\.tools\.fixtures\."
            r"example_dependency_entrypoint\] does not match the module prefixes and "
            r"packages it is allowed to depend on\.",
        ):
            validate_dependencies_for_entrypoint(
                "recidiviz.tests.tools.fixtures.example_dependency_entrypoint",
                valid_module_prefixes=make_module_matcher(
                    {
                        "recidiviz.common",
                        "recidiviz.tests.tools",
                        "recidiviz.utils.secrets",
                    }
                ),
            )

    def test_validate_unused_valid_module_prefix(self) -> None:
        with self.assertRaisesRegex(
            InvalidSourceVisibilityError,
            r"prefixes allowed for \[recidiviz\.tests\.tools\.fixtures\."
            r"single_import\] that nothing depends on[\s\S]*"
            r"recidiviz\.tests\.tools\.fixtures\.example_dependency_entrypoint",
        ):
            validate_dependencies_for_entrypoint(
                "recidiviz.tests.tools.fixtures.single_import",
                valid_module_prefixes=make_module_matcher(
                    {
                        "recidiviz.tests.tools.fixtures.no_imports",
                        "recidiviz.tests.tools.fixtures.example_dependency_entrypoint",
                    }
                ),
            )

    def test_disallowed_module_prefixes(self) -> None:
        """Test that disallowed module prefixes raise a ValueError."""
        with self.assertRaises(ValueError) as context:
            validate_dependencies_for_entrypoint(
                "recidiviz.tests.tools.fixtures.example_dependency_entrypoint",
                valid_module_prefixes=make_module_matcher(
                    {"recidiviz.common", "recidiviz.research"}
                ),
            )
        self.assertIn(
            "recidiviz.research is a disallowed module",
            str(context.exception),
        )

    def test_non_production_package_is_invalid(self) -> None:
        result = get_invalid_dependencies_for_entrypoint(
            "recidiviz.tests.tools.fixtures.single_package_import",
            valid_module_prefixes=make_module_matcher(
                {"recidiviz.tests.tools.fixtures"}
            ),
            is_test_entrypoint=False,
            production_packages=frozenset({"attrs"}),
            allowed_non_production_packages=frozenset(),
        )
        self.assertEqual(
            DependencyAnalysisResult(
                entrypoint_module="recidiviz.tests.tools.fixtures.single_package_import",
                invalid_modules={},
                unused_valid_module_prefixes=set(),
                invalid_non_production_packages={
                    "requests": [
                        (
                            "recidiviz.tests.tools.fixtures.single_package_import",
                            Callsite(
                                filepath=_SINGLE_PACKAGE_IMPORT_FILEPATH,
                                lineno=19,
                                col_offset=0,
                            ),
                        )
                    ]
                },
                unused_allowed_non_production_packages=set(),
            ),
            result,
        )
        self.assertEqual(
            "Entrypoint [recidiviz.tests.tools.fixtures.single_package_import] does "
            "not match the module prefixes and packages it is allowed to depend on."
            "\n\n"
            "Found [1] packages imported by "
            "[recidiviz.tests.tools.fixtures.single_package_import] that the "
            "project's production dependencies do not install, so the import fails "
            "anywhere that installs no extras, such as the deployed app image. "
            "Either remove the import or add the package to the production "
            "dependencies in pyproject.toml and run `uv lock`. If this entrypoint "
            "deploys to an environment that installs the package some other way, "
            "or the import can never run in production, add the package to "
            "allowed_non_production_packages instead:\n"
            "\trequests\n"
            "\t\trecidiviz.tests.tools.fixtures.single_package_import "
            f"({_SINGLE_PACKAGE_IMPORT_FILEPATH}:19:0)",
            result.format_error_message(),
        )

    def test_allowed_non_production_package_is_valid(self) -> None:
        result = get_invalid_dependencies_for_entrypoint(
            "recidiviz.tests.tools.fixtures.single_package_import",
            valid_module_prefixes=make_module_matcher(
                {"recidiviz.tests.tools.fixtures"}
            ),
            is_test_entrypoint=False,
            production_packages=frozenset({"attrs"}),
            allowed_non_production_packages=frozenset({"requests"}),
        )
        self.assertEqual(
            DependencyAnalysisResult(
                entrypoint_module="recidiviz.tests.tools.fixtures.single_package_import",
                invalid_modules={},
                unused_valid_module_prefixes=set(),
                invalid_non_production_packages={},
                unused_allowed_non_production_packages=set(),
            ),
            result,
        )

    def test_production_package_is_valid(self) -> None:
        result = get_invalid_dependencies_for_entrypoint(
            "recidiviz.tests.tools.fixtures.single_package_import",
            valid_module_prefixes=make_module_matcher(
                {"recidiviz.tests.tools.fixtures"}
            ),
            is_test_entrypoint=False,
            production_packages=frozenset({"attrs", "requests"}),
            allowed_non_production_packages=frozenset(),
        )
        self.assertEqual(
            DependencyAnalysisResult(
                entrypoint_module="recidiviz.tests.tools.fixtures.single_package_import",
                invalid_modules={},
                unused_valid_module_prefixes=set(),
                invalid_non_production_packages={},
                unused_allowed_non_production_packages=set(),
            ),
            result,
        )

    def test_unused_allowed_non_production_package_is_invalid(self) -> None:
        result = get_invalid_dependencies_for_entrypoint(
            "recidiviz.tests.tools.fixtures.single_package_import",
            valid_module_prefixes=make_module_matcher(
                {"recidiviz.tests.tools.fixtures"}
            ),
            is_test_entrypoint=False,
            production_packages=frozenset({"attrs"}),
            allowed_non_production_packages=frozenset({"requests", "pytest"}),
        )
        self.assertEqual(
            DependencyAnalysisResult(
                entrypoint_module="recidiviz.tests.tools.fixtures.single_package_import",
                invalid_modules={},
                unused_valid_module_prefixes=set(),
                invalid_non_production_packages={},
                unused_allowed_non_production_packages={"pytest"},
            ),
            result,
        )
        self.assertEqual(
            "Entrypoint [recidiviz.tests.tools.fixtures.single_package_import] does "
            "not match the module prefixes and packages it is allowed to depend on."
            "\n\n"
            "Found [1] packages allowed for "
            "[recidiviz.tests.tools.fixtures.single_package_import] that it either "
            "does not import or that the project's production dependencies install. "
            "Remove them from allowed_non_production_packages:\n"
            "\tpytest",
            result.format_error_message(),
        )

    def test_allowed_production_package_is_invalid(self) -> None:
        result = get_invalid_dependencies_for_entrypoint(
            "recidiviz.tests.tools.fixtures.single_package_import",
            valid_module_prefixes=make_module_matcher(
                {"recidiviz.tests.tools.fixtures"}
            ),
            is_test_entrypoint=False,
            production_packages=frozenset({"attrs", "requests"}),
            allowed_non_production_packages=frozenset({"requests"}),
        )
        self.assertEqual(
            DependencyAnalysisResult(
                entrypoint_module="recidiviz.tests.tools.fixtures.single_package_import",
                invalid_modules={},
                unused_valid_module_prefixes=set(),
                invalid_non_production_packages={},
                unused_allowed_non_production_packages={"requests"},
            ),
            result,
        )

    @patch(
        "recidiviz.tools.validate_source_visibility.installed_package_names_for_module",
        return_value=frozenset({"psycopg2", "psycopg2-binary"}),
    )
    def test_package_with_non_production_and_production_provider_is_valid(
        self, _mock_installed_package_names_for_module: MagicMock
    ) -> None:
        """A module that a production package also provides is importable in
        production, so it is valid even though production does not install one of
        its providers."""
        result = get_invalid_dependencies_for_entrypoint(
            "recidiviz.tests.tools.fixtures.single_package_import",
            valid_module_prefixes=make_module_matcher(
                {"recidiviz.tests.tools.fixtures"}
            ),
            is_test_entrypoint=False,
            production_packages=frozenset({"attrs", "psycopg2"}),
            allowed_non_production_packages=frozenset(),
        )
        self.assertEqual(
            DependencyAnalysisResult(
                entrypoint_module="recidiviz.tests.tools.fixtures.single_package_import",
                invalid_modules={},
                unused_valid_module_prefixes=set(),
                invalid_non_production_packages={},
                unused_allowed_non_production_packages=set(),
            ),
            result,
        )

    @patch(
        "recidiviz.tools.validate_source_visibility.installed_package_names_for_module",
        return_value=frozenset({"psycopg2", "psycopg2-binary"}),
    )
    def test_package_with_two_non_production_providers_is_invalid(
        self, _mock_installed_package_names_for_module: MagicMock
    ) -> None:
        result = get_invalid_dependencies_for_entrypoint(
            "recidiviz.tests.tools.fixtures.single_package_import",
            valid_module_prefixes=make_module_matcher(
                {"recidiviz.tests.tools.fixtures"}
            ),
            is_test_entrypoint=False,
            production_packages=frozenset({"attrs"}),
            allowed_non_production_packages=frozenset(),
        )
        self.assertEqual(
            DependencyAnalysisResult(
                entrypoint_module="recidiviz.tests.tools.fixtures.single_package_import",
                invalid_modules={},
                unused_valid_module_prefixes=set(),
                invalid_non_production_packages={
                    "psycopg2": [
                        (
                            "recidiviz.tests.tools.fixtures.single_package_import",
                            Callsite(
                                filepath=_SINGLE_PACKAGE_IMPORT_FILEPATH,
                                lineno=19,
                                col_offset=0,
                            ),
                        )
                    ],
                    "psycopg2-binary": [
                        (
                            "recidiviz.tests.tools.fixtures.single_package_import",
                            Callsite(
                                filepath=_SINGLE_PACKAGE_IMPORT_FILEPATH,
                                lineno=19,
                                col_offset=0,
                            ),
                        )
                    ],
                },
                unused_allowed_non_production_packages=set(),
            ),
            result,
        )

    def test_validate_production_entrypoint_importing_non_production_package(
        self,
    ) -> None:
        """Checks the real uv.lock, in which pytest is installed only for the dev
        extra."""
        with self.assertRaisesRegex(
            InvalidSourceVisibilityError,
            r"production dependencies do not install[\s\S]*\n\tpytest\n",
        ):
            validate_dependencies_for_entrypoint(
                "recidiviz.tests.tools.fixtures.single_non_production_package_import",
                valid_module_prefixes=make_module_matcher(
                    {"recidiviz.tests.tools.fixtures"}
                ),
            )

    def test_validate_test_entrypoint_importing_non_production_package(
        self,
    ) -> None:
        validate_dependencies_for_entrypoint(
            "recidiviz.tests.tools.fixtures.single_non_production_package_import",
            valid_module_prefixes=make_module_matcher(
                {"recidiviz.tests.tools.fixtures"}
            ),
            is_test_entrypoint=True,
        )

    def test_validate_test_entrypoint_with_allowed_non_production_packages(
        self,
    ) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Invalid configuration: test entrypoint "
            r"\[recidiviz\.tests\.tools\.fixtures\."
            r"single_non_production_package_import\] may import any package, so it "
            r"cannot set allowed_non_production_packages \['pytest'\]\.$",
        ):
            validate_dependencies_for_entrypoint(
                "recidiviz.tests.tools.fixtures.single_non_production_package_import",
                valid_module_prefixes=make_module_matcher(
                    {"recidiviz.tests.tools.fixtures"}
                ),
                is_test_entrypoint=True,
                allowed_non_production_packages={"pytest"},
            )

    def test_validate_allowed_non_production_package_not_canonical_name(
        self,
    ) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Invalid configuration: allowed_non_production_packages entry "
            r"\[apache_beam\] for "
            r"\[recidiviz\.tests\.tools\.fixtures\.single_package_import\] must be "
            r"the canonical package name \[apache-beam\], not an import name\.$",
        ):
            validate_dependencies_for_entrypoint(
                "recidiviz.tests.tools.fixtures.single_package_import",
                valid_module_prefixes=make_module_matcher(
                    {"recidiviz.tests.tools.fixtures"}
                ),
                allowed_non_production_packages={"apache_beam"},
            )

    # is_valid_module_dependency helper tests
    def test_is_valid_module_dependency_valid(self) -> None:
        prefixes = make_module_matcher(["recidiviz.report"])
        self.assertTrue(is_valid_module_dependency("recidiviz.report.foo", prefixes))
        self.assertTrue(is_valid_module_dependency("recidiviz.report", prefixes))
        self.assertTrue(is_valid_module_dependency("recidiviz", prefixes))

    def test_is_valid_module_dependency_invalid(self) -> None:
        prefixes = make_module_matcher(["recidiviz.report"])
        self.assertFalse(is_valid_module_dependency("recidiviz.pipelines", prefixes))

    def test_is_valid_module_dependency_invalid_but_prefix(self) -> None:
        prefixes = make_module_matcher(["recidiviz.report"])
        self.assertFalse(is_valid_module_dependency("recidiviz.repor", prefixes))
        self.assertFalse(is_valid_module_dependency("recidiviz.repor.foo", prefixes))
        self.assertFalse(is_valid_module_dependency("recidiviz.reporting", prefixes))
        self.assertFalse(
            is_valid_module_dependency("recidiviz.reporting.foo", prefixes)
        )

    def test_is_valid_module_dependency_research(self) -> None:
        prefixes = make_module_matcher(["recidiviz.report"])
        self.assertFalse(is_valid_module_dependency("recidiviz.research", prefixes))
        self.assertFalse(is_valid_module_dependency("recidiviz.research.foo", prefixes))
        self.assertFalse(
            is_valid_module_dependency("recidiviz.research.notebooks", prefixes)
        )
        self.assertFalse(
            is_valid_module_dependency("recidiviz.research.notebooks.foo", prefixes)
        )
