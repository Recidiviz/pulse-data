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
"""Tests that every dockerignore file at the repo root excludes the Cloud Build
credential helper directory."""
import glob
import os
import unittest

from recidiviz.tools.pinned_dependency_utils import repo_root

# Cloud Build downloads docker-credential-gcr into /workspace/gcloud, which is also
# the image build context. Each dockerignore file must list this line so that a
# COPY of the build context never bakes the binary into an image.
_REQUIRED_LINE = "/gcloud/"


def _dockerignore_paths() -> list[str]:
    root = repo_root()
    # BuildKit reads Dockerfile.<name>.dockerignore instead of .dockerignore when
    # both exist, so each file needs the line on its own.
    return sorted(
        [os.path.join(root, ".dockerignore")]
        + glob.glob(os.path.join(root, "Dockerfile.*.dockerignore"))
    )


class TestDockerignoreExcludesGcloudDir(unittest.TestCase):
    """Fails when a dockerignore file is missing the /gcloud/ line, including a new
    Dockerfile.<name>.dockerignore file that omits it."""

    def test_dockerignore_files_found(self) -> None:
        paths = _dockerignore_paths()
        self.assertGreaterEqual(len(paths), 3, f"Found too few files: {paths}")
        for path in paths:
            self.assertTrue(os.path.exists(path), f"Missing file [{path}]")

    def test_all_dockerignore_files_exclude_gcloud_dir(self) -> None:
        for path in _dockerignore_paths():
            relative_path = os.path.relpath(path, repo_root())
            with self.subTest(path=relative_path):
                with open(path, encoding="utf-8") as f:
                    lines = [line.strip() for line in f]
                self.assertIn(
                    _REQUIRED_LINE,
                    lines,
                    f"[{relative_path}] must contain the line [{_REQUIRED_LINE}] so "
                    f"the docker-credential-gcr binary stays out of images.",
                )
