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
"""Tests for pr_size_labels."""
import unittest

from recidiviz.tools.github.pr_size_labels import (
    PathKind,
    PrFile,
    PrSizeScore,
    classify_path,
    labels_to_sync,
    module_for_path,
    score_pr_files,
)


class ClassifyPathTest(unittest.TestCase):
    """Tests for classify_path."""

    def test_production_python_is_code(self) -> None:
        self.assertEqual(
            PathKind.CODE,
            classify_path("recidiviz/calculator/query/state/views/sessions/x.py"),
        )

    def test_non_python_outside_tests_is_code(self) -> None:
        self.assertEqual(PathKind.CODE, classify_path(".github/workflows/ci.yml"))

    def test_python_test_file_is_test(self) -> None:
        self.assertEqual(
            PathKind.TEST, classify_path("recidiviz/tests/ingest/direct/x_test.py")
        )

    def test_test_fixture_is_excluded(self) -> None:
        self.assertEqual(
            PathKind.EXCLUDED,
            classify_path("recidiviz/tests/ingest/direct/fixtures/us_xx/view.txt"),
        )

    def test_raw_data_config_is_module_only(self) -> None:
        self.assertEqual(
            PathKind.MODULE_ONLY,
            classify_path(
                "recidiviz/ingest/direct/regions/us_xx/raw_data/us_xx_sentences.yaml"
            ),
        )

    def test_python_under_raw_data_is_code(self) -> None:
        self.assertEqual(
            PathKind.CODE,
            classify_path("recidiviz/ingest/direct/raw_data/raw_file_configs.py"),
        )

    def test_python_test_under_raw_data_is_test(self) -> None:
        self.assertEqual(
            PathKind.TEST,
            classify_path(
                "recidiviz/tests/ingest/direct/raw_data/raw_file_configs_test.py"
            ),
        )

    def test_generated_docs_are_excluded(self) -> None:
        self.assertEqual(
            PathKind.EXCLUDED, classify_path("docs/ingest/us_xx/raw_data/sentences.md")
        )

    def test_lockfile_is_excluded(self) -> None:
        self.assertEqual(PathKind.EXCLUDED, classify_path("uv.lock"))

    def test_nested_lockfile_is_excluded(self) -> None:
        self.assertEqual(
            PathKind.EXCLUDED, classify_path("frontends/admin-panel/yarn.lock")
        )

    def test_notebook_is_excluded(self) -> None:
        self.assertEqual(
            PathKind.EXCLUDED,
            classify_path("recidiviz/research/notebooks/us_xx_analysis.ipynb"),
        )

    def test_notebook_export_script_is_excluded(self) -> None:
        self.assertEqual(
            PathKind.EXCLUDED,
            classify_path(
                "recidiviz/research/notebooks/nbautoexport-scripts/us_xx_analysis.py"
            ),
        )

    def test_csv_is_excluded(self) -> None:
        self.assertEqual(
            PathKind.EXCLUDED, classify_path("recidiviz/datasets/static_data/zips.csv")
        )

    def test_generated_lookml_is_excluded(self) -> None:
        self.assertEqual(
            PathKind.EXCLUDED,
            classify_path(
                "recidiviz/tools/looker/__generated__/views/metrics.view.lkml"
            ),
        )


class ModuleForPathTest(unittest.TestCase):
    """Tests for module_for_path."""

    def test_recidiviz_package(self) -> None:
        self.assertEqual(
            "recidiviz/ingest",
            module_for_path("recidiviz/ingest/direct/regions/us_xx/view.py"),
        )

    def test_test_maps_onto_tested_package(self) -> None:
        self.assertEqual(
            "recidiviz/ingest",
            module_for_path("recidiviz/tests/ingest/direct/regions/view_test.py"),
        )

    def test_file_directly_under_tests(self) -> None:
        self.assertEqual(
            "recidiviz/tests", module_for_path("recidiviz/tests/conftest.py")
        )

    def test_file_directly_under_recidiviz(self) -> None:
        self.assertEqual("recidiviz", module_for_path("recidiviz/__init__.py"))

    def test_top_level_directory(self) -> None:
        self.assertEqual(".github", module_for_path(".github/workflows/ci.yml"))

    def test_repo_root_file(self) -> None:
        self.assertEqual("(repo root)", module_for_path("setup.cfg"))


class ScorePrFilesTest(unittest.TestCase):
    """Tests for score_pr_files."""

    def test_code_counts_fully_and_tests_count_half(self) -> None:
        score = score_pr_files(
            [
                PrFile(path="recidiviz/ingest/direct/view.py", lines_changed=8),
                PrFile(
                    path="recidiviz/tests/ingest/direct/view_test.py", lines_changed=10
                ),
            ]
        )
        self.assertEqual(PrSizeScore(size=13, modules=["recidiviz/ingest"]), score)

    def test_raw_data_config_adds_module_but_no_size(self) -> None:
        score = score_pr_files(
            [
                PrFile(
                    path="recidiviz/ingest/direct/regions/us_xx/raw_data/us_xx_sentences.yaml",
                    lines_changed=300,
                ),
                PrFile(
                    path="docs/ingest/us_xx/raw_data/sentences.md", lines_changed=120
                ),
            ]
        )
        self.assertEqual(PrSizeScore(size=0, modules=["recidiviz/ingest"]), score)

    def test_only_excluded_files_touch_no_modules(self) -> None:
        score = score_pr_files(
            [
                PrFile(path="uv.lock", lines_changed=600),
                PrFile(path="docs/calculation/views/sessions/x.md", lines_changed=40),
            ]
        )
        self.assertEqual(PrSizeScore(size=0, modules=[]), score)

    def test_renamed_file_with_no_edits_adds_no_size(self) -> None:
        score = score_pr_files(
            [PrFile(path="recidiviz/big_query/moved_util.py", lines_changed=0)]
        )
        self.assertEqual(PrSizeScore(size=0, modules=["recidiviz/big_query"]), score)

    def test_modules_are_distinct_and_sorted(self) -> None:
        score = score_pr_files(
            [
                PrFile(path="recidiviz/tools/a.py", lines_changed=1),
                PrFile(path=".github/workflows/ci.yml", lines_changed=1),
                PrFile(path="recidiviz/tools/b.py", lines_changed=1),
            ]
        )
        self.assertEqual(
            PrSizeScore(size=3, modules=[".github", "recidiviz/tools"]), score
        )


class PrSizeScoreTest(unittest.TestCase):
    """Tests for the PrSizeScore bucket and label properties."""

    def test_size_buckets_at_boundaries(self) -> None:
        self.assertEqual("XS", PrSizeScore(size=9, modules=[]).size_bucket)
        self.assertEqual("S", PrSizeScore(size=10, modules=[]).size_bucket)
        self.assertEqual("S", PrSizeScore(size=49, modules=[]).size_bucket)
        self.assertEqual("M", PrSizeScore(size=50, modules=[]).size_bucket)
        self.assertEqual("M", PrSizeScore(size=249, modules=[]).size_bucket)
        self.assertEqual("L", PrSizeScore(size=250, modules=[]).size_bucket)
        self.assertEqual("L", PrSizeScore(size=999, modules=[]).size_bucket)
        self.assertEqual("XL", PrSizeScore(size=1000, modules=[]).size_bucket)

    def test_modules_buckets(self) -> None:
        self.assertEqual("0", PrSizeScore(size=0, modules=[]).modules_bucket)
        self.assertEqual(
            "1", PrSizeScore(size=0, modules=["recidiviz/a"]).modules_bucket
        )
        self.assertEqual(
            "2",
            PrSizeScore(size=0, modules=["recidiviz/a", "recidiviz/b"]).modules_bucket,
        )
        self.assertEqual(
            "3-4",
            PrSizeScore(
                size=0,
                modules=["recidiviz/a", "recidiviz/b", "recidiviz/c", "recidiviz/d"],
            ).modules_bucket,
        )
        self.assertEqual(
            "5+",
            PrSizeScore(
                size=0,
                modules=[
                    "recidiviz/a",
                    "recidiviz/b",
                    "recidiviz/c",
                    "recidiviz/d",
                    "recidiviz/e",
                ],
            ).modules_bucket,
        )

    def test_labels(self) -> None:
        score = PrSizeScore(size=13, modules=["recidiviz/ingest"])
        self.assertEqual("Size: S", score.size_label)
        self.assertEqual("Modules: 1", score.modules_label)


class LabelsToSyncTest(unittest.TestCase):
    """Tests for labels_to_sync."""

    def test_replaces_stale_labels(self) -> None:
        self.assertEqual(
            ({"Size: S"}, {"Size: M"}),
            labels_to_sync(
                current_labels={"Size: M", "Modules: 1"},
                desired_labels={"Size: S", "Modules: 1"},
            ),
        )

    def test_leaves_unrelated_labels_alone(self) -> None:
        self.assertEqual(
            ({"Size: XS", "Modules: 1"}, set()),
            labels_to_sync(
                current_labels={"Type: Bug", "Team: State Pod"},
                desired_labels={"Size: XS", "Modules: 1"},
            ),
        )

    def test_no_changes_when_up_to_date(self) -> None:
        self.assertEqual(
            (set(), set()),
            labels_to_sync(
                current_labels={"Type: Bug", "Size: XS", "Modules: 1"},
                desired_labels={"Size: XS", "Modules: 1"},
            ),
        )
