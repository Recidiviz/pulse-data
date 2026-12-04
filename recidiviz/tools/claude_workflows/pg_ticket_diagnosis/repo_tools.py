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
"""Agent tools that search and read the pulse-data checkout the PG ticket
diagnosis bot runs in."""
import logging
import os
import subprocess

logger = logging.getLogger(__name__)


def _resolve_within_repo(
    user_path: str | None, repo_path: str
) -> tuple[str, str] | None:
    """Resolve a tool-supplied path against the repo root, keeping it inside.

    The tool `path` argument is attacker-controllable via prompt injection in
    the GitHub issue body, so we canonicalize both the repo root and the
    candidate path and reject anything that escapes the root (e.g. "../..").
    Returns (resolved_absolute_path, resolved_repo_root) on success, or None
    if the candidate escapes the repo. Passing None resolves to the repo root.
    """
    repo = os.path.realpath(repo_path)
    if user_path is None:
        return repo, repo
    candidate = os.path.realpath(os.path.join(repo, user_path))
    if candidate != repo and not candidate.startswith(repo + os.sep):
        return None
    return candidate, repo


def search_codebase(query: str, repo_path: str, path: str | None = None) -> str:
    """Search the local repo checkout using grep."""
    try:
        resolved = _resolve_within_repo(path, repo_path)
        if resolved is None:
            return f"Invalid path: {path} (must stay within the repo)"
        search_dir, repo = resolved
        result = subprocess.run(  # nosec B603, B607 - invoking system grep with controlled args
            [
                "grep",
                "-r",
                "-n",
                "-I",
                "-H",
                "--include=*.py",
                "--include=*.sql",
                "--include=*.yaml",
                "--include=*.md",
                query,
                search_dir,
            ],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        if not result.stdout.strip():
            return "No results found."
        by_file: dict[str, list[str]] = {}
        for line in result.stdout.splitlines():
            filepath, _, rest = line.partition(":")
            if not rest:
                continue
            if filepath not in by_file and len(by_file) >= 20:
                break
            by_file.setdefault(filepath, []).append(rest)
        sections = []
        for filepath, matches in by_file.items():
            rel = os.path.relpath(filepath, repo)
            sections.append(f"\n### {rel}")
            sections.extend(f"  {m}" for m in matches[:5])
        return "\n".join(sections)
    except Exception as e:
        logger.exception("Codebase search failed")
        return f"Search error: {e}"


_MAX_REPO_FILE_BYTES = 50_000


def read_repo_file(path: str, repo_path: str) -> str:
    """Read a file from the local repo checkout, truncating to 50KB."""
    try:
        resolved = _resolve_within_repo(path, repo_path)
        if resolved is None:
            return f"Invalid path: {path} (must stay within the repo)"
        filepath, _ = resolved
        with open(filepath, encoding="utf-8") as f:
            content = f.read(_MAX_REPO_FILE_BYTES + 1)
        if len(content) > _MAX_REPO_FILE_BYTES:
            return (
                content[:_MAX_REPO_FILE_BYTES] + "\n\n... truncated (file exceeds 50KB)"
            )
        return content
    except FileNotFoundError:
        return f"File not found: {path}"
    except IsADirectoryError:
        return f"Path is a directory, not a file: {path}"
    except Exception as e:
        logger.exception("File read failed")
        return f"Read error: {e}"
