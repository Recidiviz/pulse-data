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
"""Labels a pull request with its size and the number of modules it touches.

For example, a PR that changes these files:

    recidiviz/ingest/direct/regions/us_xx/ingest_views/view_sentences.py   +6 -2
    recidiviz/tests/ingest/direct/regions/us_xx/view_sentences_test.py     +10 -0
    recidiviz/ingest/direct/regions/us_xx/raw_data/us_xx_sentences.yaml   +300 -0
    docs/ingest/us_xx/raw_data/sentences.md                                +120 -0

...gets a size of 13 (8 code lines plus half of 10 test lines; the raw data
config and generated docs add nothing) and touches 1 module, recidiviz/ingest,
so it is labeled "Size: S" and "Modules: 1".

Size buckets: XS under 10, S under 50, M under 250, L under 1000, XL 1000 or
more. Module buckets: 0, 1, 2, 3-4, 5+.

Usage (called by .github/workflows/pr-size-labels.yml):
  python -m recidiviz.tools.github.pr_size_labels --pr-number 12345 [--dry-run]

Requires a GitHub token in the GITHUB_TOKEN environment variable.
"""
import argparse
import enum
import logging
import os

import attr
from github import Github
from github.Auth import Token

from recidiviz.common import attr_validators
from recidiviz.github.github_constants import RECIDIVIZ_DATA_REPO

SIZE_LABEL_PREFIX = "Size: "
MODULES_LABEL_PREFIX = "Modules: "

# Upper bounds are exclusive; anything at or above the last bound is XL.
SIZE_BUCKET_UPPER_BOUNDS: list[tuple[int, str]] = [
    (10, "XS"),
    (50, "S"),
    (250, "M"),
    (1000, "L"),
]
LARGEST_SIZE_BUCKET = "XL"

# Upper bounds are inclusive; anything above the last bound is 5+.
MODULES_BUCKET_UPPER_BOUNDS: list[tuple[int, str]] = [
    (0, "0"),
    (1, "1"),
    (2, "2"),
    (4, "3-4"),
]
LARGEST_MODULES_BUCKET = "5+"

# Test code is usually quicker to review than the code it tests.
TEST_LINE_WEIGHT = 0.5

# The list-files endpoint returns at most this many files for a PR.
GITHUB_PR_FILES_LIMIT = 3000

RECIDIVIZ_PACKAGE_DIR = "recidiviz"
TESTS_PACKAGE_DIR = "tests"
REPO_ROOT_MODULE = "(repo root)"

LOCKFILE_NAMES = frozenset(
    {"uv.lock", "package-lock.json", "yarn.lock", "pnpm-lock.yaml", "Pipfile.lock"}
)
EXCLUDED_PATH_PREFIXES = ("docs/",)
EXCLUDED_PATH_SUFFIXES = (".ipynb", ".csv", ".lkml")
EXCLUDED_PATH_SEGMENTS = ("/generated/", "/__generated__/", "/nbautoexport-scripts/")
RAW_DATA_PATH_SEGMENT = "/raw_data/"
RAW_DATA_CONFIG_SUFFIX = ".yaml"
TESTS_PATH_PREFIX = f"{RECIDIVIZ_PACKAGE_DIR}/{TESTS_PACKAGE_DIR}/"


class PathKind(enum.Enum):
    """How a changed file counts toward a PR's size and modules."""

    CODE = "CODE"
    """Counts fully toward size and toward modules."""

    TEST = "TEST"
    """A Python test file; counts at TEST_LINE_WEIGHT toward size and toward modules."""

    MODULE_ONLY = "MODULE_ONLY"
    """A raw data config (a YAML file under a raw_data directory); adds no
    size, since a large config rarely means a large review, but still counts
    toward the module it lives in."""

    EXCLUDED = "EXCLUDED"
    """Generated files, lockfiles, notebooks, CSVs and test fixtures; ignored."""


@attr.define(frozen=True, kw_only=True)
class PrFile:
    """One file changed by a pull request, as returned by the GitHub API."""

    path: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The file's path after the change, which for a renamed file is its new path."""

    lines_changed: int = attr.ib(validator=attr_validators.is_non_negative_int)
    """Lines added plus lines deleted. For a renamed file this counts only the
    edits, so a file that was only moved changes 0 lines."""


@attr.define(frozen=True, kw_only=True)
class PrSizeScore:
    """A pull request's size and the modules it touches."""

    size: int = attr.ib(validator=attr_validators.is_non_negative_int)
    """Code lines changed plus TEST_LINE_WEIGHT times test lines changed,
    rounded to the nearest integer."""

    modules: list[str] = attr.ib(validator=attr_validators.is_list_of(str))
    """Sorted, distinct modules the PR touches, such as recidiviz/ingest."""

    @property
    def size_bucket(self) -> str:
        for upper_bound_exclusive, bucket in SIZE_BUCKET_UPPER_BOUNDS:
            if self.size < upper_bound_exclusive:
                return bucket
        return LARGEST_SIZE_BUCKET

    @property
    def modules_bucket(self) -> str:
        for upper_bound_inclusive, bucket in MODULES_BUCKET_UPPER_BOUNDS:
            if len(self.modules) <= upper_bound_inclusive:
                return bucket
        return LARGEST_MODULES_BUCKET

    @property
    def size_label(self) -> str:
        return f"{SIZE_LABEL_PREFIX}{self.size_bucket}"

    @property
    def modules_label(self) -> str:
        return f"{MODULES_LABEL_PREFIX}{self.modules_bucket}"


def classify_path(path: str) -> PathKind:
    """Returns how a changed file at path counts toward size and modules."""
    file_name = path.rsplit("/", 1)[-1]
    if (
        path.startswith(EXCLUDED_PATH_PREFIXES)
        or path.endswith(EXCLUDED_PATH_SUFFIXES)
        or file_name in LOCKFILE_NAMES
        or any(segment in path for segment in EXCLUDED_PATH_SEGMENTS)
    ):
        return PathKind.EXCLUDED
    if RAW_DATA_PATH_SEGMENT in path and path.endswith(RAW_DATA_CONFIG_SUFFIX):
        return PathKind.MODULE_ONLY
    if path.startswith(TESTS_PATH_PREFIX):
        return PathKind.TEST if path.endswith(".py") else PathKind.EXCLUDED
    return PathKind.CODE


def module_for_path(path: str) -> str:
    """Returns the module a path belongs to: recidiviz/<package>, with tests
    mapped onto the package they test, or the top-level directory for paths
    outside recidiviz/."""
    parts = path.split("/")
    if len(parts) == 1:
        return REPO_ROOT_MODULE
    if parts[0] != RECIDIVIZ_PACKAGE_DIR or len(parts) == 2:
        return parts[0]
    if parts[1] == TESTS_PACKAGE_DIR and len(parts) > 3:
        return f"{RECIDIVIZ_PACKAGE_DIR}/{parts[2]}"
    return f"{RECIDIVIZ_PACKAGE_DIR}/{parts[1]}"


def score_pr_files(files: list[PrFile]) -> PrSizeScore:
    """Returns the size and modules for a pull request that changes files."""
    code_lines = 0
    test_lines = 0
    modules: set[str] = set()
    for file in files:
        kind = classify_path(file.path)
        if kind is PathKind.EXCLUDED:
            continue
        modules.add(module_for_path(file.path))
        if kind is PathKind.CODE:
            code_lines += file.lines_changed
        elif kind is PathKind.TEST:
            test_lines += file.lines_changed
    return PrSizeScore(
        size=round(code_lines + TEST_LINE_WEIGHT * test_lines),
        modules=sorted(modules),
    )


def labels_to_sync(
    *, current_labels: set[str], desired_labels: set[str]
) -> tuple[set[str], set[str]]:
    """Returns (labels to add, labels to remove) so that the PR carries exactly
    desired_labels among the size and modules labels. Labels with other
    prefixes, like "Type: Bug", are never removed."""
    managed_prefixes = (SIZE_LABEL_PREFIX, MODULES_LABEL_PREFIX)
    current_managed = {
        label for label in current_labels if label.startswith(managed_prefixes)
    }
    return desired_labels - current_managed, current_managed - desired_labels


def main(*, repo: str, pr_number: int, is_dry_run: bool) -> None:
    """Scores the PR and replaces its size and modules labels."""
    github_client = Github(auth=Token(os.environ["GITHUB_TOKEN"]))
    pull_request = github_client.get_repo(repo).get_pull(pr_number)
    files = [
        PrFile(path=file.filename, lines_changed=file.additions + file.deletions)
        for file in pull_request.get_files()
    ]
    score = score_pr_files(files)
    desired_labels = {score.size_label, score.modules_label}
    if len(files) >= GITHUB_PR_FILES_LIMIT:
        # The API stops listing files at its limit, so the true size is unknown
        # but at least this large.
        logging.warning(
            "PR [%s] lists [%s] files, the GitHub API limit; labeling it XL.",
            pr_number,
            len(files),
        )
        desired_labels = {
            f"{SIZE_LABEL_PREFIX}{LARGEST_SIZE_BUCKET}",
            score.modules_label,
        }

    summary = (
        f"PR #{pr_number}: size {score.size} ({score.size_bucket}), "
        f"modules {score.modules_bucket}: "
        f"{', '.join(score.modules) or 'none'}"
    )
    print(summary)
    if step_summary_path := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(step_summary_path, "a", encoding="utf-8") as f:
            f.write(summary + "\n")

    to_add, to_remove = labels_to_sync(
        current_labels={label.name for label in pull_request.labels},
        desired_labels=desired_labels,
    )
    if not to_add and not to_remove:
        print("Labels are already up to date.")
        return
    print(f"Adding {sorted(to_add)}, removing {sorted(to_remove)}")
    if is_dry_run:
        return
    if to_add:
        pull_request.add_to_labels(*sorted(to_add))
    for label in sorted(to_remove):
        pull_request.remove_from_labels(label)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--pr-number", type=int, required=True)
    parser.add_argument("--repo", default=RECIDIVIZ_DATA_REPO)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the score and label changes without editing the PR.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parsed_args = _parse_args()
    main(
        repo=parsed_args.repo,
        pr_number=parsed_args.pr_number,
        is_dry_run=parsed_args.dry_run,
    )
