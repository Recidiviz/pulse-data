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
"""Verifies that code only depends on modules that are visible to it, and that
production code does not import packages that production does not install.

The per-entrypoint allowlists that use these helpers live in
recidiviz/tests/tools/validate_source_visibility_integration_test.py:

$ uv run pytest recidiviz/tests/tools/validate_source_visibility_integration_test.py

If you add a new dependency that causes this to fail, you should evaluate whether
this dependency (1) should exist at all and (2) if it should, whether it could be
cleaner. For example, if you need to access some constants related to persistence
from higher-level application code, consider pulling these constants out into a
shared module instead of importing persistence logic into this server.
"""
from typing import Dict, Iterable, List, Optional, Set, Tuple

import attr
import pygtrie
from packaging.utils import canonicalize_name

from recidiviz.tools.file_dependencies import Callsite, EntrypointDependencies
from recidiviz.tools.production_package_dependencies import (
    installed_package_names_for_module,
    production_package_names,
)


def make_module_matcher(modules: Iterable[str]) -> pygtrie.PrefixSet:
    return pygtrie.PrefixSet(
        iterable=modules, factory=pygtrie.StringTrie, separator="."
    )


def is_valid_module_dependency(
    module_name: str,
    valid_module_prefixes: pygtrie.PrefixSet,
) -> bool:
    # Checks if module or a prefix of this module is allowed
    if module_name in valid_module_prefixes:
        return True

    # Checks if a child of this module is allowed
    children = list(valid_module_prefixes.iter(prefix=module_name))
    return len(children) > 0


class InvalidSourceVisibilityError(ValueError):
    """Raised when an entrypoint's transitive dependencies do not match the set of
    module prefixes that entrypoint is allowed to depend on."""


@attr.s(frozen=True, kw_only=True)
class DependencyAnalysisResult:
    """The outcome of checking one entrypoint's transitive dependencies against the
    set of module prefixes it is allowed to depend on."""

    # The entrypoint module whose dependencies were analyzed.
    entrypoint_module: str = attr.ib()
    # Dependencies that no allowed prefix covers, each mapped to a sample call chain
    # showing how the entrypoint reaches it.
    invalid_modules: Dict[str, List[Tuple[str, Callsite]]] = attr.ib()
    # Allowed prefixes that no actual dependency relied on.
    unused_valid_module_prefixes: Set[str] = attr.ib()
    # Imported packages that the project's production dependencies do not install
    # and that the entrypoint is not allowed to use, each mapped to a sample call
    # chain showing how the entrypoint reaches it.
    invalid_non_production_packages: dict[str, list[tuple[str, Callsite]]] = attr.ib()
    # Packages the entrypoint is allowed to use that it does not import or that the
    # project's production dependencies install.
    unused_allowed_non_production_packages: set[str] = attr.ib()

    @property
    def is_valid(self) -> bool:
        return (
            not self.invalid_modules
            and not self.unused_valid_module_prefixes
            and not self.invalid_non_production_packages
            and not self.unused_allowed_non_production_packages
        )

    def format_error_message(self) -> str:
        """Returns a description of every way this entrypoint failed validation, along
        with how to fix each one."""
        if self.is_valid:
            raise ValueError(
                f"Entrypoint [{self.entrypoint_module}] passed validation - there is "
                f"no error to format."
            )

        sections = [
            f"Entrypoint [{self.entrypoint_module}] does not match the module "
            f"prefixes and packages it is allowed to depend on."
        ]

        if self.invalid_modules:
            lines = [
                f"Found [{len(self.invalid_modules)}] dependencies of "
                f"[{self.entrypoint_module}] that no allowed prefix covers. Either "
                f"remove the dependency or add a prefix covering it to "
                f"valid_module_prefixes:"
            ]
            for dependency, call_chain in sorted(self.invalid_modules.items()):
                lines.append(f"\t{dependency}")
                for caller, callsite in call_chain:
                    lines.append(
                        f"\t\t{caller} "
                        f"({callsite.filepath}:{callsite.lineno}:{callsite.col_offset})"
                    )
            sections.append("\n".join(lines))

        if self.unused_valid_module_prefixes:
            lines = [
                f"Found [{len(self.unused_valid_module_prefixes)}] prefixes allowed "
                f"for [{self.entrypoint_module}] that nothing depends on. Remove them "
                f"from valid_module_prefixes:"
            ]
            for dependency in sorted(self.unused_valid_module_prefixes):
                lines.append(f"\t{dependency}")
            sections.append("\n".join(lines))

        if self.invalid_non_production_packages:
            lines = [
                f"Found [{len(self.invalid_non_production_packages)}] packages "
                f"imported by [{self.entrypoint_module}] that the project's "
                f"production dependencies do not install, so the import fails "
                f"anywhere that installs no extras, such as the deployed app image. "
                f"Either remove the import or add the package to the production "
                f"dependencies in pyproject.toml and run `uv lock`. If this "
                f"entrypoint deploys to an environment that installs the package "
                f"some other way, or the import can never run in production, add "
                f"the package to allowed_non_production_packages instead:"
            ]
            for package, call_chain in sorted(
                self.invalid_non_production_packages.items()
            ):
                lines.append(f"\t{package}")
                for caller, callsite in call_chain:
                    lines.append(
                        f"\t\t{caller} "
                        f"({callsite.filepath}:{callsite.lineno}:{callsite.col_offset})"
                    )
            sections.append("\n".join(lines))

        if self.unused_allowed_non_production_packages:
            lines = [
                f"Found [{len(self.unused_allowed_non_production_packages)}] "
                f"packages allowed for [{self.entrypoint_module}] that it either "
                f"does not import or that the project's production dependencies "
                f"install. Remove them from allowed_non_production_packages:"
            ]
            for package in sorted(self.unused_allowed_non_production_packages):
                lines.append(f"\t{package}")
            sections.append("\n".join(lines))

        return "\n\n".join(sections)


def _imported_non_production_packages(
    dependencies: EntrypointDependencies, production_packages: frozenset[str]
) -> dict[str, list[tuple[str, Callsite]]]:
    """Returns the canonicalized name of every installed package that the given
    dependencies import and that is not one of the given production packages, each
    mapped to a sample call chain showing how the entrypoint reaches it."""
    imported_non_production_packages: dict[str, list[tuple[str, Callsite]]] = {}
    for package_module, callers in dependencies.package_modules.items():
        providing_packages = installed_package_names_for_module(package_module)
        # A module that no installed package provides is either in the standard
        # library or installed only in the entrypoint's own environment (as airflow
        # is for DAGs), so there is no package to check.
        if not providing_packages:
            continue
        # A module that a production package also provides is importable in
        # production.
        if not providing_packages.isdisjoint(production_packages):
            continue
        caller, callsites = next(iter(callers.items()))
        call_chain = [
            (caller, callsites[0])
        ] + dependencies.sample_call_chain_for_module(caller)
        for providing_package in providing_packages:
            imported_non_production_packages.setdefault(providing_package, call_chain)
    return imported_non_production_packages


def get_invalid_dependencies_for_entrypoint(
    entrypoint_module: str,
    valid_module_prefixes: pygtrie.PrefixSet,
    explicitly_invalid_package_dependencies: Optional[List[str]] = None,
    *,
    is_test_entrypoint: bool,
    production_packages: frozenset[str],
    allowed_non_production_packages: frozenset[str],
) -> DependencyAnalysisResult:
    """Gets the transitive dependencies for the entrypoint and checks their validity.

    Args:
        entrypoint_module: The module whose transitive dependencies to check.
        valid_module_prefixes: The recidiviz module prefixes the entrypoint may
            depend on.
        explicitly_invalid_package_dependencies: Import names of external packages
            the entrypoint must not import.
        is_test_entrypoint: Whether the entrypoint only ever runs where the dev
            extra is installed, in which case it may import any package.
        production_packages: Canonicalized names of the packages that the project's
            production dependencies install.
        allowed_non_production_packages: Canonicalized names of the packages outside
            production_packages that the entrypoint may import anyway.
    """
    dependencies = EntrypointDependencies().add_dependencies_for_entrypoint(
        entrypoint_module
    )

    valid_dependencies: Set[str] = set()
    invalid_dependencies: Dict[str, List[Tuple[str, Callsite]]] = {}

    for module_name, callers in dependencies.modules.items():
        if module_name == entrypoint_module or is_valid_module_dependency(
            module_name, valid_module_prefixes
        ):
            valid_dependencies.add(module_name)
            continue

        if not callers:
            raise ValueError(
                f"Found dependency module [{module_name}] of entrypoint "
                f"[{entrypoint_module}] with no callers. This should not be possible."
            )

        valid_callers = [
            c
            for c in callers
            if is_valid_module_dependency(c, valid_module_prefixes)
            or c == entrypoint_module
        ]

        if valid_callers:
            # If this module is directly imported by a module that is a valid
            # dependency, arbitrarily pick one of the of those parent modules and store
            # the full call chain for display later.
            caller = valid_callers[0]
            invalid_dependencies[module_name] = [
                (caller, callers[caller][0])
            ] + dependencies.sample_call_chain_for_module(caller)
        # Otherwise, this module is not called directly by any valid module. We assume
        # that one of its invalid parents in the call chain has a valid caller, so an
        # error will be collected via the block above.

    for package_name, callers in dependencies.packages.items():
        if (
            not explicitly_invalid_package_dependencies
            or package_name not in explicitly_invalid_package_dependencies
        ):
            valid_dependencies.add(package_name)
            continue

        if not callers:
            raise ValueError(
                f"Found dependency package [{package_name}] of entrypoint "
                f"[{entrypoint_module}] with no callers. This should not be possible."
            )

        valid_callers = [
            c for c in callers if is_valid_module_dependency(c, valid_module_prefixes)
        ]

        if valid_callers:
            # If this packages is directly imported by a module that is a valid
            # dependency, arbitrarily pick one of the of those parent modules and store
            # the full call chain for display later.
            caller = valid_callers[0]
            invalid_dependencies[package_name] = [
                (caller, callers[caller][0])
            ] + dependencies.sample_call_chain_for_module(caller)

    unused_valid = valid_module_prefixes - valid_dependencies

    imported_non_production_packages = (
        {}
        if is_test_entrypoint
        else _imported_non_production_packages(dependencies, production_packages)
    )

    return DependencyAnalysisResult(
        entrypoint_module=entrypoint_module,
        invalid_modules=invalid_dependencies,
        unused_valid_module_prefixes={"".join(entry) for entry in unused_valid},
        invalid_non_production_packages={
            package: call_chain
            for package, call_chain in imported_non_production_packages.items()
            if package not in allowed_non_production_packages
        },
        unused_allowed_non_production_packages=set(
            allowed_non_production_packages - imported_non_production_packages.keys()
        ),
    )


# Define a constant list of disallowed module prefixes
DISALLOWED_MODULE_PREFIXES = [
    "recidiviz.research",
    "recidiviz.NOT_FOR_PRODUCTION_USE",
]


def validate_dependencies_for_entrypoint(
    entrypoint_module: str,
    valid_module_prefixes: pygtrie.PrefixSet,
    explicitly_invalid_package_dependencies: Optional[List[str]] = None,
    *,
    is_test_entrypoint: bool = False,
    allowed_non_production_packages: set[str] | None = None,
) -> None:
    """Analyzes the transitive dependencies of the given entrypoint, raising an
    InvalidSourceVisibilityError describing every failure if they do not exactly match
    the set of modules and packages the entrypoint is allowed to depend on.

    Args:
        entrypoint_module: The module whose transitive dependencies to check.
        valid_module_prefixes: The recidiviz module prefixes the entrypoint may
            depend on.
        explicitly_invalid_package_dependencies: Import names of external packages
            the entrypoint must not import.
        is_test_entrypoint: Whether the entrypoint only ever runs where the dev extra
            is installed. A test entrypoint may import any package; every other
            entrypoint may only import packages that the project's production
            dependencies install.
        allowed_non_production_packages: Canonicalized names (e.g. apache-beam, not
            apache_beam) of packages outside the project's production dependencies
            that a production entrypoint may import anyway, because its deployment
            environment installs them some other way or because the import never
            runs in production.
    """
    if is_test_entrypoint and allowed_non_production_packages:
        raise ValueError(
            f"Invalid configuration: test entrypoint [{entrypoint_module}] may "
            f"import any package, so it cannot set allowed_non_production_packages "
            f"{sorted(allowed_non_production_packages)}."
        )
    for package in sorted(allowed_non_production_packages or ()):
        if package != canonicalize_name(package):
            raise ValueError(
                f"Invalid configuration: allowed_non_production_packages entry "
                f"[{package}] for [{entrypoint_module}] must be the canonical "
                f"package name [{canonicalize_name(package)}], not an import name."
            )

    # Check if any of the valid_module_prefixes match disallowed modules
    for disallowed_prefix in DISALLOWED_MODULE_PREFIXES:
        if any(
            str(prefix).startswith(disallowed_prefix)
            for prefix in valid_module_prefixes
        ):
            raise ValueError(
                f"Invalid configuration: {disallowed_prefix} is a disallowed module "
                f"and cannot be included in valid_module_prefixes for {entrypoint_module}."
            )

    dependency_result = get_invalid_dependencies_for_entrypoint(
        entrypoint_module,
        valid_module_prefixes=valid_module_prefixes,
        explicitly_invalid_package_dependencies=explicitly_invalid_package_dependencies,
        is_test_entrypoint=is_test_entrypoint,
        production_packages=production_package_names(),
        allowed_non_production_packages=frozenset(
            allowed_non_production_packages or ()
        ),
    )

    if not dependency_result.is_valid:
        raise InvalidSourceVisibilityError(dependency_result.format_error_message())
