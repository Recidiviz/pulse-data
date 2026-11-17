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
"""Tests for the Cloud Composer version helpers."""
import os
import unittest
from unittest.mock import patch

from recidiviz.airflow.dags.utils.environment import (
    COMPOSER_VERSION,
    get_composer_major_version,
    is_composer_3,
)


class TestComposerVersion(unittest.TestCase):
    """Tests get_composer_major_version and is_composer_3."""

    def test_composer_2(self) -> None:
        with patch.dict(os.environ, {COMPOSER_VERSION: "2.17.15"}):
            self.assertEqual(2, get_composer_major_version())
            self.assertFalse(is_composer_3())

    def test_composer_3(self) -> None:
        with patch.dict(os.environ, {COMPOSER_VERSION: "3.1.4"}):
            self.assertEqual(3, get_composer_major_version())
            self.assertTrue(is_composer_3())

    def test_unset_outside_composer(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            self.assertIsNone(get_composer_major_version())
            self.assertFalse(is_composer_3())

    def test_non_numeric_value(self) -> None:
        with patch.dict(os.environ, {COMPOSER_VERSION: "composer-3-airflow-2.11.1"}):
            self.assertIsNone(get_composer_major_version())
            self.assertFalse(is_composer_3())
