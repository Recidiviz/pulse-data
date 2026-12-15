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
"""Helpers for finding the packages that the project's production dependencies
install, and for working out which installed package provides an imported module.

The deployed app image installs the project's dependencies without any extra, so an
import of a package outside that set fails there even though it succeeds locally and
in CI, where the dev extra is installed. validate_source_visibility.py uses these
helpers to reject such imports in production entrypoints.
"""
import functools
import subprocess
from collections import defaultdict
from importlib import metadata
from types import MappingProxyType
from typing import Mapping

from packaging.utils import canonicalize_name

from recidiviz.tools.pinned_dependency_utils import (
    parse_requirements_txt_lines,
    repo_root,
)

# Lists everything uv.lock resolves for the project's dependencies when no extra is
# requested. The deployed app image installs the same set with uv sync --frozen.
_UV_EXPORT_PRODUCTION_PACKAGES_COMMAND = [
    "uv",
    "export",
    "--frozen",
    "--no-hashes",
    "--no-emit-project",
    "--no-annotate",
    "--format",
    "requirements-txt",
]

_MODULE_FILE_SUFFIXES = (".py", ".so", ".pyd")
_NON_MODULE_DIRECTORY_SUFFIXES = (".dist-info", ".egg-info", ".data")
_PACKAGE_INIT_MODULE_NAME = "__init__"


@functools.cache
def production_package_names() -> frozenset[str]:
    """Returns the canonicalized names of the packages that the repo's uv.lock
    installs for the project's dependencies when no extra is requested, including
    transitive dependencies.

    Environment markers are ignored, so a production dependency that only installs on
    some platforms counts as a production dependency everywhere.
    """
    try:
        result = subprocess.run(  # nosec B603
            _UV_EXPORT_PRODUCTION_PACKAGES_COMMAND,
            cwd=repo_root(),
            check=True,
            capture_output=True,
            text=True,
        )
    except FileNotFoundError as e:
        raise ValueError(
            "Could not find uv on the PATH, which is needed to list the packages "
            "that production installs. Install it with `brew install uv` and rerun."
        ) from e
    except subprocess.CalledProcessError as e:
        raise ValueError(
            f"Command [{' '.join(_UV_EXPORT_PRODUCTION_PACKAGES_COMMAND)}] failed "
            f"in [{repo_root()}] with exit code [{e.returncode}]: "
            f"[{e.stderr.strip()}]"
        ) from e

    return frozenset(
        entry.canonical_name
        for entry in parse_requirements_txt_lines(result.stdout.splitlines())
    )


@functools.cache
def _installed_package_names_by_module() -> Mapping[str, frozenset[str]]:
    """Returns a map from every module installed in the current environment to the
    canonicalized names of the installed packages that provide it.

    A namespace package such as google maps to every package that installs files
    under it, while google.genai maps only to google-genai.
    """
    package_names_by_module: dict[str, set[str]] = defaultdict(set)
    for distribution in metadata.distributions():
        package_name = canonicalize_name(distribution.metadata["Name"])
        # The files attribute is None for a package installed without a RECORD file,
        # which leaves nothing to map.
        for file in distribution.files or []:
            if file.suffix not in _MODULE_FILE_SUFFIXES:
                continue
            directory_parts = file.parts[:-1]
            if ".." in directory_parts or any(
                part.endswith(_NON_MODULE_DIRECTORY_SUFFIXES)
                for part in directory_parts
            ):
                continue
            # An extension module has a multi-part suffix, as in
            # _speedups.cpython-311-darwin.so.
            module_parts = [*directory_parts, file.name.split(".")[0]]
            if module_parts[-1] == _PACKAGE_INIT_MODULE_NAME:
                module_parts.pop()
            for end_index in range(1, len(module_parts) + 1):
                package_names_by_module[".".join(module_parts[:end_index])].add(
                    package_name
                )
    return MappingProxyType(
        {
            module: frozenset(package_names)
            for module, package_names in package_names_by_module.items()
        }
    )


def installed_package_names_for_module(module_name: str) -> frozenset[str]:
    """Returns the canonicalized names of the installed packages that provide the
    given fully qualified module name, or an empty set if no installed package does
    (e.g. for a standard library module).

    The name may end in an attribute rather than a module, as in
    google.cloud.bigquery.Client; the lookup uses the longest prefix of the name that
    is a module.
    """
    package_names_by_module = _installed_package_names_by_module()
    module_parts = module_name.split(".")
    for end_index in range(len(module_parts), 0, -1):
        prefix = ".".join(module_parts[:end_index])
        if prefix in package_names_by_module:
            return package_names_by_module[prefix]
    return frozenset()
