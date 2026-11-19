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
"""Tests for .github/scripts/dependency_bump_gate.py.

Each case in .github/scripts/dependency_bump_gate_cases.json describes a PR
and the decision the gate must make. The JavaScript gates in
recidiviz-dashboards and security-operations-automation run the same file.
"""
import importlib.util
import json
import unittest
from pathlib import Path
from types import ModuleType
from typing import Any, Dict

_SCRIPTS_DIR = Path(__file__).resolve().parents[3] / ".github" / "scripts"
_REPO = "Recidiviz/pulse-data"


def _load_gate() -> ModuleType:
    spec = importlib.util.spec_from_file_location(
        "dependency_bump_gate", _SCRIPTS_DIR / "dependency_bump_gate.py"
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


gate = _load_gate()


def _evaluate(case_input: Dict[str, Any]) -> Any:
    """Runs the gate on a case, after turning its input into the GitHub API
    shapes that evaluate takes."""
    dependencies = case_input.get("dependencies")
    event = gate.Event(
        repo=_REPO,
        head_sha=case_input["event_head_sha"],
        action=(case_input.get("event") or {}).get("action") or "",
        actor=(case_input.get("event") or {}).get("actor") or "",
        dependencies_json="" if dependencies is None else json.dumps(dependencies),
    )
    pr = {
        "user": {"login": case_input["author"]},
        "title": case_input["title"],
        "labels": [{"name": label} for label in case_input["labels"]],
        "state": case_input["state"],
        "draft": case_input["draft"],
        "head": {"sha": case_input["head_sha"], "repo": {"full_name": _REPO}},
    }
    commits = [
        {
            "sha": commit["sha"],
            "author": {"login": commit["author"]} if commit["author"] else None,
            "commit": {"verification": {"verified": commit["verified"]}},
        }
        for commit in case_input["commits"]
    ]
    return gate.evaluate(event, pr, commits, case_input["files"])


class DependencyBumpGateTest(unittest.TestCase):
    """Checks the gate's decision on every shared case."""

    def test_shared_cases(self) -> None:
        with open(
            _SCRIPTS_DIR / "dependency_bump_gate_cases.json", encoding="utf-8"
        ) as f:
            cases = json.load(f)["cases"]
        self.assertTrue(cases)
        for case in cases:
            with self.subTest(case["name"]):
                expected = case["expected"]
                if expected["approve"]:
                    _evaluate(case["input"])
                else:
                    with self.assertRaises(gate.Rejected) as raised:
                        _evaluate(case["input"])
                    self.assertTrue(
                        str(raised.exception).startswith(f"[{expected['reason']}] "),
                        str(raised.exception),
                    )
