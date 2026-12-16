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
"""Reads and writes the status of writes to a state's system in that state's
Workflows Postgres database, keyed by the idempotency key the caller sent."""
import logging
from datetime import datetime, timedelta, timezone

import attr
from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import sessionmaker

from recidiviz.calculator.query.state.views.outliers.workflows_enabled_states import (
    get_workflows_enabled_states,
)
from recidiviz.case_triage.workflows.constants import ExternalSystemRequestStatus
from recidiviz.case_triage.workflows.writeback.base import WritebackStatusTracker
from recidiviz.common import attr_validators
from recidiviz.common.constants.states import StateCode
from recidiviz.persistence.database.database_managers.state_segmented_database_manager import (
    StateSegmentedDatabaseManager,
)
from recidiviz.persistence.database.schema.workflows.schema import WritebackRequest
from recidiviz.persistence.database.schema_type import SchemaType
from recidiviz.workflows.types import WorkflowsSystemType

# Longer than a write can run once it starts, since Cloud Run ends a case triage
# request after 5 minutes. A write still waiting in the queue can be reclaimed
# safely because begin_write lets only one delivery of a key start.
STALE_IN_PROGRESS_TIMEOUT = timedelta(minutes=15)


@attr.define(frozen=True, kw_only=True)
class WritebackRequestStatus:
    """The status of one write, as the status route returns it."""

    system_type: WorkflowsSystemType = attr.ib(
        validator=attr.validators.instance_of(WorkflowsSystemType)
    )
    """The system the write was sent under."""

    staff_id: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The staff ID the write was sent as."""

    status: ExternalSystemRequestStatus = attr.ib(
        validator=attr.validators.instance_of(ExternalSystemRequestStatus)
    )
    """Whether the write is in progress, succeeded or failed."""

    updated_at: datetime = attr.ib(validator=attr.validators.instance_of(datetime))
    """When the write was last claimed, started or finished."""


@attr.define(frozen=True, kw_only=True)
class WritebackRequestStore:
    """Reads and writes the status of writes to a state's system in that state's
    Workflows Postgres database, keyed by the idempotency key the caller sent."""

    state_code: StateCode = attr.ib(validator=attr.validators.instance_of(StateCode))
    """The state whose database holds the statuses."""

    database_manager: StateSegmentedDatabaseManager = attr.ib(
        factory=lambda: StateSegmentedDatabaseManager(
            get_workflows_enabled_states(), SchemaType.WORKFLOWS
        )
    )
    """Opens sessions on each Workflows-enabled state's database."""

    @property
    def database_session(self) -> sessionmaker:
        return self.database_manager.get_session(self.state_code)

    def start_write(
        self,
        *,
        idempotency_key: str,
        system_type: WorkflowsSystemType,
        staff_id: str,
    ) -> bool:
        """Claims idempotency_key for a new attempt and returns True, or returns
        False and changes nothing when the key is already in progress or succeeded,
        or when its row belongs to a different staff ID. The staff ID that sent a
        write may claim it again after it fails, or after it has gone
        STALE_IN_PROGRESS_TIMEOUT without being claimed, started or finished."""
        now = datetime.now(timezone.utc)
        statement = insert(WritebackRequest).values(
            idempotency_key=idempotency_key,
            state_code=self.state_code.value,
            system_type=system_type.value,
            staff_id=staff_id,
            status=ExternalSystemRequestStatus.IN_PROGRESS,
            started_at=None,
            created_at=now,
            updated_at=now,
        )
        statement = statement.on_conflict_do_update(
            index_elements=[WritebackRequest.idempotency_key],
            set_={
                "system_type": statement.excluded.system_type,
                "status": ExternalSystemRequestStatus.IN_PROGRESS,
                "started_at": None,
                "updated_at": now,
            },
            where=(
                (
                    (WritebackRequest.status == ExternalSystemRequestStatus.FAILURE)
                    | (
                        (
                            WritebackRequest.status
                            == ExternalSystemRequestStatus.IN_PROGRESS
                        )
                        & (
                            WritebackRequest.updated_at
                            < now - STALE_IN_PROGRESS_TIMEOUT
                        )
                    )
                )
                & (WritebackRequest.staff_id == statement.excluded.staff_id)
            ),
        ).returning(WritebackRequest.idempotency_key)

        with self.database_session() as session:
            started_key = session.execute(statement).scalar()
            session.commit()
        return started_key is not None

    def begin_write(self, idempotency_key: str) -> bool:
        """Marks the current attempt for idempotency_key as writing to the state's
        system and returns True, or returns False when the attempt already began
        or finished. Call it right before sending, and skip the send on False: a
        reclaimed key or a duplicate Cloud Tasks delivery can deliver the same
        key twice, and only the first delivery should write."""
        now = datetime.now(timezone.utc)
        with self.database_session() as session:
            result = session.execute(
                update(WritebackRequest)
                .where(
                    WritebackRequest.idempotency_key == idempotency_key,
                    WritebackRequest.status == ExternalSystemRequestStatus.IN_PROGRESS,
                    WritebackRequest.started_at.is_(None),
                )
                .values(started_at=now, updated_at=now)
            )
            session.commit()
        return result.rowcount == 1

    def finish_write(
        self, *, idempotency_key: str, status: ExternalSystemRequestStatus
    ) -> None:
        """Records that the write for idempotency_key succeeded or failed. Changes
        nothing if the write is no longer in progress, so a status that arrives
        late can't overwrite the final one."""
        if status is ExternalSystemRequestStatus.IN_PROGRESS:
            raise ValueError(f"Expected a final status for a write, found [{status}]")
        with self.database_session() as session:
            result = session.execute(
                update(WritebackRequest)
                .where(
                    WritebackRequest.idempotency_key == idempotency_key,
                    WritebackRequest.status == ExternalSystemRequestStatus.IN_PROGRESS,
                )
                .values(status=status, updated_at=datetime.now(timezone.utc))
            )
            session.commit()
        if result.rowcount == 0:
            logging.warning(
                "Did not record [%s] for a write that was not in progress",
                status.value,
            )

    def get_status(self, idempotency_key: str) -> WritebackRequestStatus | None:
        """Returns the status of the write for idempotency_key, or None if no write
        was sent with that key."""
        with self.database_session() as session:
            writeback_request = session.get(WritebackRequest, idempotency_key)
            if writeback_request is None:
                return None
            return WritebackRequestStatus(
                system_type=WorkflowsSystemType(writeback_request.system_type),
                staff_id=writeback_request.staff_id,
                status=writeback_request.status,
                updated_at=writeback_request.updated_at,
            )


class WritebackRequestStatusTracker(WritebackStatusTracker):
    """Records a write's final status in Postgres under its idempotency key, for
    the status route to read."""

    def __init__(self, *, store: WritebackRequestStore, idempotency_key: str) -> None:
        """
        Args:
            store: The store for the state the write goes to.
            idempotency_key: The key the caller sent with the write.
        """
        self.store = store
        self.idempotency_key = idempotency_key

    def set_status(self, status: ExternalSystemRequestStatus) -> None:
        # WritebackRequestStore.start_write already marked the write in progress
        # before it was sent or queued.
        if status is ExternalSystemRequestStatus.IN_PROGRESS:
            return
        self.store.finish_write(idempotency_key=self.idempotency_key, status=status)
