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
"""Tests for WritebackRequestStore"""
import datetime
from unittest import TestCase

import pytest
from freezegun import freeze_time

from recidiviz.calculator.query.state.views.outliers.workflows_enabled_states import (
    get_workflows_enabled_states,
)
from recidiviz.case_triage.workflows.constants import ExternalSystemRequestStatus
from recidiviz.case_triage.workflows.writeback.contact_note_request import (
    CONTACT_NOTE_WRITEBACK_STATE_CODES,
)
from recidiviz.case_triage.workflows.writeback.writeback_request_store import (
    WritebackRequestStatus,
    WritebackRequestStatusTracker,
    WritebackRequestStore,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.persistence.database.database_managers.state_segmented_database_manager import (
    StateSegmentedDatabaseManager,
)
from recidiviz.persistence.database.schema.workflows.schema import (
    WORKFLOWS_SYSTEM_TYPE_VALUES,
)
from recidiviz.persistence.database.schema_type import SchemaType
from recidiviz.persistence.database.sqlalchemy_database_key import SQLAlchemyDatabaseKey
from recidiviz.tools.postgres import local_persistence_helpers, local_postgres_helpers
from recidiviz.tools.postgres.local_postgres_helpers import OnDiskPostgresLaunchResult
from recidiviz.workflows.types import WorkflowsSystemType

MEETING_ID = "c3f1a9e2-7b4d-4e8a-9f21-0d6b5e3a8c47"


class TestWritebackRequestStates(TestCase):
    """Tests that every contact note writeback state has a Workflows database"""

    def test_contact_note_writeback_states_have_workflows_databases(self) -> None:
        missing_state_codes = {
            state_code.value for state_code in CONTACT_NOTE_WRITEBACK_STATE_CODES
        } - set(get_workflows_enabled_states())
        self.assertEqual(
            set(),
            missing_state_codes,
            "WritebackRequestStore keeps status in the Workflows Postgres "
            "database, so each contact note writeback state needs one. Add these "
            "states to recidiviz/tools/deploy/terraform/config/"
            "workflows_enabled_states.yaml.",
        )

    def test_system_type_column_matches_all_workflows_system_types(self) -> None:
        self.assertEqual(
            set(WORKFLOWS_SYSTEM_TYPE_VALUES),
            {system_type.value for system_type in WorkflowsSystemType},
        )


@pytest.mark.uses_db
class TestWritebackRequestStore(TestCase):
    """Tests for WritebackRequestStore"""

    postgres_launch_result: OnDiskPostgresLaunchResult

    @classmethod
    def setUpClass(cls) -> None:
        cls.postgres_launch_result = (
            local_postgres_helpers.start_on_disk_postgresql_database()
        )
        super().setUpClass()

    def setUp(self) -> None:
        self.database_key = SQLAlchemyDatabaseKey(SchemaType.WORKFLOWS, db_name="us_xx")
        local_persistence_helpers.use_on_disk_postgresql_database(
            self.postgres_launch_result, self.database_key
        )
        self.store = WritebackRequestStore(
            state_code=StateCode.US_XX,
            database_manager=StateSegmentedDatabaseManager(
                ["US_XX"], SchemaType.WORKFLOWS
            ),
        )
        super().setUp()

    def tearDown(self) -> None:
        local_persistence_helpers.teardown_on_disk_postgresql_database(
            self.database_key
        )
        super().tearDown()

    @classmethod
    def tearDownClass(cls) -> None:
        local_postgres_helpers.stop_and_clear_on_disk_postgresql_database(
            cls.postgres_launch_result
        )
        super().tearDownClass()

    @freeze_time("2026-12-09 15:00:00")
    def test_start_write_for_new_key_is_in_progress(self) -> None:
        self.assertTrue(
            self.store.start_write(
                idempotency_key=MEETING_ID,
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
            )
        )
        self.assertEqual(
            WritebackRequestStatus(
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
                status=ExternalSystemRequestStatus.IN_PROGRESS,
                updated_at=datetime.datetime(
                    2026, 12, 9, 15, 0, 0, tzinfo=datetime.timezone.utc
                ),
            ),
            self.store.get_status(MEETING_ID),
        )

    def test_start_write_for_in_progress_key_is_rejected(self) -> None:
        self.store.start_write(
            idempotency_key=MEETING_ID,
            system_type=WorkflowsSystemType.SUPERVISION,
            staff_id="456",
        )

        self.assertFalse(
            self.store.start_write(
                idempotency_key=MEETING_ID,
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
            )
        )

    @freeze_time("2026-12-09 15:00:00")
    def test_start_write_for_succeeded_key_is_rejected(self) -> None:
        self.store.start_write(
            idempotency_key=MEETING_ID,
            system_type=WorkflowsSystemType.SUPERVISION,
            staff_id="456",
        )
        self.store.finish_write(
            idempotency_key=MEETING_ID, status=ExternalSystemRequestStatus.SUCCESS
        )

        self.assertFalse(
            self.store.start_write(
                idempotency_key=MEETING_ID,
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
            )
        )
        self.assertEqual(
            WritebackRequestStatus(
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
                status=ExternalSystemRequestStatus.SUCCESS,
                updated_at=datetime.datetime(
                    2026, 12, 9, 15, 0, 0, tzinfo=datetime.timezone.utc
                ),
            ),
            self.store.get_status(MEETING_ID),
        )

    def test_start_write_for_failed_key_retries_for_same_staff(self) -> None:
        with freeze_time("2026-12-09 15:00:00"):
            self.store.start_write(
                idempotency_key=MEETING_ID,
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
            )
            self.store.finish_write(
                idempotency_key=MEETING_ID, status=ExternalSystemRequestStatus.FAILURE
            )

        with freeze_time("2026-12-09 15:05:00"):
            self.assertTrue(
                self.store.start_write(
                    idempotency_key=MEETING_ID,
                    system_type=WorkflowsSystemType.SUPERVISION,
                    staff_id="456",
                )
            )

        self.assertEqual(
            WritebackRequestStatus(
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
                status=ExternalSystemRequestStatus.IN_PROGRESS,
                updated_at=datetime.datetime(
                    2026, 12, 9, 15, 5, 0, tzinfo=datetime.timezone.utc
                ),
            ),
            self.store.get_status(MEETING_ID),
        )

    @freeze_time("2026-12-09 15:00:00")
    def test_start_write_for_failed_key_is_rejected_for_other_staff(self) -> None:
        self.store.start_write(
            idempotency_key=MEETING_ID,
            system_type=WorkflowsSystemType.SUPERVISION,
            staff_id="456",
        )
        self.store.finish_write(
            idempotency_key=MEETING_ID, status=ExternalSystemRequestStatus.FAILURE
        )

        self.assertFalse(
            self.store.start_write(
                idempotency_key=MEETING_ID,
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="789",
            )
        )
        self.assertEqual(
            WritebackRequestStatus(
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
                status=ExternalSystemRequestStatus.FAILURE,
                updated_at=datetime.datetime(
                    2026, 12, 9, 15, 0, 0, tzinfo=datetime.timezone.utc
                ),
            ),
            self.store.get_status(MEETING_ID),
        )

    def test_get_status_for_unknown_key_is_none(self) -> None:
        self.assertIsNone(self.store.get_status(MEETING_ID))

    def test_status_tracker_records_status(self) -> None:
        self.store.start_write(
            idempotency_key=MEETING_ID,
            system_type=WorkflowsSystemType.SUPERVISION,
            staff_id="456",
        )

        with freeze_time("2026-12-09 15:01:00"):
            WritebackRequestStatusTracker(
                store=self.store, idempotency_key=MEETING_ID
            ).set_status(ExternalSystemRequestStatus.SUCCESS)

        self.assertEqual(
            WritebackRequestStatus(
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
                status=ExternalSystemRequestStatus.SUCCESS,
                updated_at=datetime.datetime(
                    2026, 12, 9, 15, 1, 0, tzinfo=datetime.timezone.utc
                ),
            ),
            self.store.get_status(MEETING_ID),
        )

    def test_start_write_reclaims_stale_in_progress_key_for_same_staff(self) -> None:
        with freeze_time("2026-12-09 15:00:00"):
            self.store.start_write(
                idempotency_key=MEETING_ID,
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
            )

        with freeze_time("2026-12-09 15:16:00"):
            self.assertTrue(
                self.store.start_write(
                    idempotency_key=MEETING_ID,
                    system_type=WorkflowsSystemType.SUPERVISION,
                    staff_id="456",
                )
            )

        self.assertEqual(
            WritebackRequestStatus(
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
                status=ExternalSystemRequestStatus.IN_PROGRESS,
                updated_at=datetime.datetime(
                    2026, 12, 9, 15, 16, 0, tzinfo=datetime.timezone.utc
                ),
            ),
            self.store.get_status(MEETING_ID),
        )

    def test_start_write_rejects_recent_in_progress_key(self) -> None:
        with freeze_time("2026-12-09 15:00:00"):
            self.store.start_write(
                idempotency_key=MEETING_ID,
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
            )

        with freeze_time("2026-12-09 15:14:00"):
            self.assertFalse(
                self.store.start_write(
                    idempotency_key=MEETING_ID,
                    system_type=WorkflowsSystemType.SUPERVISION,
                    staff_id="456",
                )
            )

    def test_start_write_rejects_stale_in_progress_key_for_other_staff(self) -> None:
        with freeze_time("2026-12-09 15:00:00"):
            self.store.start_write(
                idempotency_key=MEETING_ID,
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
            )

        with freeze_time("2026-12-09 15:16:00"):
            self.assertFalse(
                self.store.start_write(
                    idempotency_key=MEETING_ID,
                    system_type=WorkflowsSystemType.SUPERVISION,
                    staff_id="789",
                )
            )

    @freeze_time("2026-12-09 15:00:00")
    def test_finish_write_does_not_overwrite_final_status(self) -> None:
        self.store.start_write(
            idempotency_key=MEETING_ID,
            system_type=WorkflowsSystemType.SUPERVISION,
            staff_id="456",
        )
        self.store.finish_write(
            idempotency_key=MEETING_ID, status=ExternalSystemRequestStatus.SUCCESS
        )

        with self.assertLogs(level="WARNING") as logs:
            self.store.finish_write(
                idempotency_key=MEETING_ID, status=ExternalSystemRequestStatus.FAILURE
            )

        self.assertEqual(
            [
                "WARNING:root:Did not record [FAILURE] for a write that was not in "
                "progress"
            ],
            logs.output,
        )
        self.assertEqual(
            WritebackRequestStatus(
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
                status=ExternalSystemRequestStatus.SUCCESS,
                updated_at=datetime.datetime(
                    2026, 12, 9, 15, 0, 0, tzinfo=datetime.timezone.utc
                ),
            ),
            self.store.get_status(MEETING_ID),
        )

    def test_finish_write_rejects_in_progress_status(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Expected a final status for a write, found "
            r"\[ExternalSystemRequestStatus.IN_PROGRESS\]$",
        ):
            self.store.finish_write(
                idempotency_key=MEETING_ID,
                status=ExternalSystemRequestStatus.IN_PROGRESS,
            )

    @freeze_time("2026-12-09 15:00:00")
    def test_status_tracker_ignores_in_progress_after_success(self) -> None:
        self.store.start_write(
            idempotency_key=MEETING_ID,
            system_type=WorkflowsSystemType.SUPERVISION,
            staff_id="456",
        )
        tracker = WritebackRequestStatusTracker(
            store=self.store, idempotency_key=MEETING_ID
        )
        tracker.set_status(ExternalSystemRequestStatus.SUCCESS)

        tracker.set_status(ExternalSystemRequestStatus.IN_PROGRESS)

        self.assertEqual(
            WritebackRequestStatus(
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
                status=ExternalSystemRequestStatus.SUCCESS,
                updated_at=datetime.datetime(
                    2026, 12, 9, 15, 0, 0, tzinfo=datetime.timezone.utc
                ),
            ),
            self.store.get_status(MEETING_ID),
        )

    def test_begin_write_begins_a_claimed_write_once(self) -> None:
        self.store.start_write(
            idempotency_key=MEETING_ID,
            system_type=WorkflowsSystemType.SUPERVISION,
            staff_id="456",
        )

        self.assertTrue(self.store.begin_write(MEETING_ID))
        self.assertFalse(self.store.begin_write(MEETING_ID))

    def test_begin_write_for_succeeded_key_is_rejected(self) -> None:
        self.store.start_write(
            idempotency_key=MEETING_ID,
            system_type=WorkflowsSystemType.SUPERVISION,
            staff_id="456",
        )
        self.store.begin_write(MEETING_ID)
        self.store.finish_write(
            idempotency_key=MEETING_ID, status=ExternalSystemRequestStatus.SUCCESS
        )

        self.assertFalse(self.store.begin_write(MEETING_ID))

    def test_begin_write_for_unknown_key_is_rejected(self) -> None:
        self.assertFalse(self.store.begin_write(MEETING_ID))

    def test_reclaimed_key_with_two_queued_deliveries_begins_only_once(self) -> None:
        """A note waits in the queue past the stale timeout, the officer sends it
        again, and both queued deliveries later run."""
        with freeze_time("2026-12-09 15:00:00"):
            self.store.start_write(
                idempotency_key=MEETING_ID,
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
            )

        with freeze_time("2026-12-09 15:16:00"):
            self.assertTrue(
                self.store.start_write(
                    idempotency_key=MEETING_ID,
                    system_type=WorkflowsSystemType.SUPERVISION,
                    staff_id="456",
                )
            )

        with freeze_time("2026-12-09 15:20:00"):
            self.assertTrue(self.store.begin_write(MEETING_ID))
            self.assertFalse(self.store.begin_write(MEETING_ID))

    def test_begin_write_restarts_the_stale_timeout(self) -> None:
        with freeze_time("2026-12-09 15:00:00"):
            self.store.start_write(
                idempotency_key=MEETING_ID,
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
            )
        with freeze_time("2026-12-09 15:14:00"):
            self.store.begin_write(MEETING_ID)

        with freeze_time("2026-12-09 15:16:00"):
            self.assertFalse(
                self.store.start_write(
                    idempotency_key=MEETING_ID,
                    system_type=WorkflowsSystemType.SUPERVISION,
                    staff_id="456",
                )
            )

    def test_reclaimed_key_after_a_started_write_can_begin_again(self) -> None:
        with freeze_time("2026-12-09 15:00:00"):
            self.store.start_write(
                idempotency_key=MEETING_ID,
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
            )
            self.store.begin_write(MEETING_ID)

        with freeze_time("2026-12-09 15:16:00"):
            self.store.start_write(
                idempotency_key=MEETING_ID,
                system_type=WorkflowsSystemType.SUPERVISION,
                staff_id="456",
            )

            self.assertTrue(self.store.begin_write(MEETING_ID))
