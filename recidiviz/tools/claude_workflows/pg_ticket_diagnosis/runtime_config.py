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
"""Bundles every environment variable the PG ticket diagnosis bot reads."""
import logging
import os
from dataclasses import dataclass
from zoneinfo import ZoneInfo

from recidiviz.common.constants.states import StateCode

logger = logging.getLogger(__name__)

AGENT_TIMEZONE = ZoneInfo("US/Eastern")


def get_env(name: str) -> str:
    """Read a required environment variable."""
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


@dataclass(frozen=True)
class RuntimeConfig:
    """Bundles every environment variable read by this script.

    Loaded once at the top of main(); all downstream functions take the
    relevant fields as parameters rather than reading os.environ directly.
    """

    gcp_project: str
    bq_project: str
    repo_path: str
    build_id: str
    sa_email: str
    prompts_dir: str
    # State from the ticket's Region label. None for manual runs and for tickets
    # labeled with more than one state; determine_state_code then asks a model
    # to read the state off the ticket.
    labeled_state_code: StateCode | None


def default_prompts_dir(repo_path: str) -> str:
    """Returns the directory holding the skill markdown the system prompt is
    built from, in the checkout at repo_path."""
    return os.path.join(repo_path, ".claude/skills/investigate-pg-ticket")


def load_runtime_config() -> RuntimeConfig:
    """Read every env var the script depends on, in one place."""
    gcp_project = get_env("GCP_PROJECT_ID")
    bq_project = os.environ.get("BQ_PROJECT", "recidiviz-staging")
    repo_path = os.environ.get("REPO_PATH", ".")
    build_id = get_env("BUILD_ID")
    sa_email = os.environ.get(
        "SA_EMAIL",
        f"diagnosis-for-pg-ticket@{gcp_project}.iam.gserviceaccount.com",
    )
    prompts_dir = os.environ.get("PROMPTS_DIR", default_prompts_dir(repo_path))
    raw_state_code = os.environ.get("STATE_CODE", "").strip()
    labeled_state_code = StateCode.get(raw_state_code) if raw_state_code else None
    if raw_state_code and labeled_state_code is None:
        # A mistyped label shouldn't kill a run that used to work; degrade to
        # reading the state off the ticket.
        logger.warning("Ignoring unparseable STATE_CODE=[%s]", raw_state_code)
    return RuntimeConfig(
        gcp_project=gcp_project,
        bq_project=bq_project,
        repo_path=repo_path,
        build_id=build_id,
        sa_email=sa_email,
        prompts_dir=prompts_dir,
        labeled_state_code=labeled_state_code,
    )
