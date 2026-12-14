#  Recidiviz - a data platform for criminal justice reform
#  Copyright (C) 2022 Recidiviz, Inc.
#
#  This program is free software: you can redistribute it and/or modify
#  it under the terms of the GNU General Public License as published by
#  the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  This program is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU General Public License for more details.
#
#  You should have received a copy of the GNU General Public License
#  along with this program.  If not, see <https://www.gnu.org/licenses/>.
#  =============================================================================
"""Tests for the Workflows Firestore ETL Delegate."""
import io
from datetime import datetime, timezone
from typing import Any, Optional
from unittest import IsolatedAsyncioTestCase
from unittest.mock import MagicMock, call, patch

from freezegun import freeze_time
from google.api_core.exceptions import AlreadyExists
from google.cloud.firestore_admin_v1 import CreateIndexRequest

from recidiviz.common.constants.states import StateCode
from recidiviz.utils.metadata import local_project_id_override
from recidiviz.workflows.etl.workflows_etl_delegate import (
    WorkflowsETLDelegate,
    WorkflowsFirestoreETLDelegate,
)

FILENAME = "test_export.json"


class TestETLDelegate(WorkflowsFirestoreETLDelegate):
    @classmethod
    def supports_file(cls, state_code: StateCode, filename: str) -> bool:
        return True

    def __init__(self, state_code: StateCode, filename: str):
        super().__init__(state_code, filename)
        self.collection_name = "testCollection"

    def transform_row(self, row: dict[str, Any]) -> tuple[str | None, dict | None]:
        return row["id"], row["document"]


class TestETLDelegateWithPseudonymizedFields(TestETLDelegate):
    STATIC_PSEUDONYMIZED_FIELDS = {"document": {"name": "first_name"}}


class FakeFileStream:
    def __init__(self, total_values: int) -> None:
        self.total_values = total_values
        self.values_written = 0

    def readlines(self, _hint: int) -> Optional[list]:
        if self.values_written >= self.total_values:
            return None

        self.values_written += 1
        return [str(self.values_written)]


class FakeAsyncBatch:
    """
    Fake Firestore batch that records the documents set on it and, on commit,
    appends them to committed_batches.
    """

    def __init__(self, committed_batches: list[dict[str, dict]]) -> None:
        self._documents: dict[str, dict] = {}
        self._committed_batches = committed_batches

    def set(self, document_id: str, document: dict) -> None:
        self._documents[document_id] = document

    async def commit(self) -> None:
        self._committed_batches.append(self._documents)

    def __len__(self) -> int:
        return len(self._documents)


@freeze_time(datetime(2026, 1, 1, tzinfo=timezone.utc))
class WorkflowsFirestoreETLDelegateTest(IsolatedAsyncioTestCase):
    """Tests for WorkflowsFirestoreETLDelegate."""

    def setUp(self) -> None:
        self.committed_batches: list[dict[str, dict]] = []

        self.mock_firestore_client = self.enterContext(
            patch("recidiviz.workflows.etl.workflows_etl_delegate.FirestoreClientImpl")
        ).return_value
        self.mock_firestore_client.async_batch.side_effect = lambda: FakeAsyncBatch(
            self.committed_batches
        )
        # Return the document ID itself as the document reference so that committed
        # batches are keyed by document ID.
        self.mock_firestore_client.get_collection.return_value.document.side_effect = (
            lambda document_id: document_id
        )
        self.mock_firestore_client.index_exists_for_collection.return_value = True

        self.mock_get_file_stream = self.enterContext(
            patch.object(WorkflowsETLDelegate, "get_file_stream")
        )
        self.enterContext(local_project_id_override("test-project"))

        self.delegate = TestETLDelegate(StateCode.US_XX, FILENAME)

    async def test_run_etl_writes_transformed_documents(self) -> None:
        self.mock_get_file_stream.return_value = [
            io.StringIO(
                '{"id": "A1", "document": {"stateCode": "US_XX", "name": "Ann"}}\n'
                '{"id": "B2", "document": {"stateCode": "US_XX", "name": "Bea"}}\n'
            )
        ]

        await self.delegate.run_etl()

        self.assertEqual(
            [
                {
                    "us_xx_a1": {
                        "stateCode": "US_XX",
                        "name": "Ann",
                        "__loadedAt": datetime(2026, 1, 1, tzinfo=timezone.utc),
                    },
                    "us_xx_b2": {
                        "stateCode": "US_XX",
                        "name": "Bea",
                        "__loadedAt": datetime(2026, 1, 1, tzinfo=timezone.utc),
                    },
                }
            ],
            self.committed_batches,
        )
        self.assertEqual(2, self.delegate.total_records_written)

        # The index already exists, so it is checked but not created.
        self.assertEqual(
            [call("testCollection")],
            self.mock_firestore_client.index_exists_for_collection.call_args_list,
        )
        self.assertEqual([], self.mock_firestore_client.create_index.call_args_list)

        self.assertEqual(
            [
                call(
                    "testCollection",
                    "US_XX",
                    "__loadedAt",
                    datetime(2026, 1, 1, tzinfo=timezone.utc),
                )
            ],
            self.mock_firestore_client.delete_old_documents.call_args_list,
        )

    async def test_run_etl_sanitizes_document_ids(self) -> None:
        self.mock_get_file_stream.return_value = [
            io.StringIO(
                '{"id": "FUNKY ID//Slash!!!", "document": {"stateCode": "US_XX"}}\n'
            )
        ]

        await self.delegate.run_etl()

        self.assertEqual(
            [
                {
                    "us_xx_funky_id--slash": {
                        "stateCode": "US_XX",
                        "__loadedAt": datetime(2026, 1, 1, tzinfo=timezone.utc),
                    },
                }
            ],
            self.committed_batches,
        )

    async def test_run_etl_skips_rows_that_are_not_valid_json(self) -> None:
        self.mock_get_file_stream.return_value = [
            io.StringIO(
                '{"id": "A1", "document": {"stateCode": "US_XX"}}\nnot valid json\n'
            )
        ]

        with self.assertLogs(level="ERROR") as logs:
            await self.delegate.run_etl()

        self.assertEqual(
            [
                {
                    "us_xx_a1": {
                        "stateCode": "US_XX",
                        "__loadedAt": datetime(2026, 1, 1, tzinfo=timezone.utc),
                    },
                }
            ],
            self.committed_batches,
        )
        self.assertEqual(1, self.delegate.total_records_written)
        self.assertEqual(
            [
                "ERROR:root:Failed to parse row [not valid json\n] due to: Expecting "
                "value: line 1 column 1 (char 0)"
            ],
            logs.output,
        )

    async def test_run_etl_skips_rows_that_fail_to_transform(self) -> None:
        # The second row has no "id", so transform_row raises a KeyError.
        self.mock_get_file_stream.return_value = [
            io.StringIO(
                '{"id": "A1", "document": {"stateCode": "US_XX"}}\n'
                '{"document": {"stateCode": "US_XX"}}\n'
            )
        ]

        with self.assertLogs(level="ERROR") as logs:
            await self.delegate.run_etl()

        self.assertEqual(
            [
                {
                    "us_xx_a1": {
                        "stateCode": "US_XX",
                        "__loadedAt": datetime(2026, 1, 1, tzinfo=timezone.utc),
                    },
                }
            ],
            self.committed_batches,
        )
        self.assertEqual(1, self.delegate.total_records_written)
        self.assertEqual(
            [
                "ERROR:root:Transform row failed on [{'document': {'stateCode': "
                "'US_XX'}}] due to: 'id'"
            ],
            logs.output,
        )

    async def test_run_etl_skips_rows_without_id_or_document(self) -> None:
        self.mock_get_file_stream.return_value = [
            io.StringIO(
                '{"id": "A1", "document": {"stateCode": "US_XX"}}\n'
                '{"id": null, "document": {"stateCode": "US_XX"}}\n'
                '{"id": "C3", "document": null}\n'
            )
        ]

        await self.delegate.run_etl()

        self.assertEqual(
            [
                {
                    "us_xx_a1": {
                        "stateCode": "US_XX",
                        "__loadedAt": datetime(2026, 1, 1, tzinfo=timezone.utc),
                    },
                }
            ],
            self.committed_batches,
        )
        self.assertEqual(1, self.delegate.total_records_written)

    async def test_run_etl_skips_rows_without_state_code(self) -> None:
        """Documents without a stateCode are invisible to the prune and the composite
        index, so they would linger in Firestore forever if written."""
        self.mock_get_file_stream.return_value = [
            io.StringIO(
                '{"id": "A1", "document": {"stateCode": "US_XX"}}\n'
                '{"id": "B2", "document": {}}\n'
                '{"id": "C3", "document": {"stateCode": ""}}\n'
            )
        ]

        with self.assertLogs(level="ERROR") as logs:
            await self.delegate.run_etl()

        self.assertEqual(
            [
                {
                    "us_xx_a1": {
                        "stateCode": "US_XX",
                        "__loadedAt": datetime(2026, 1, 1, tzinfo=timezone.utc),
                    },
                }
            ],
            self.committed_batches,
        )
        self.assertEqual(1, self.delegate.total_records_written)
        self.assertEqual(
            [
                "ERROR:root:Skipping row [B2] in [test_export.json]: document has no "
                "[stateCode]",
                "ERROR:root:Skipping row [C3] in [test_export.json]: document has no "
                "[stateCode]",
            ],
            logs.output,
        )

    @patch(
        "recidiviz.workflows.etl.workflows_etl_delegate.MAX_FIRESTORE_RECORDS_PER_BATCH",
        2,
    )
    async def test_run_etl_splits_documents_into_batches(self) -> None:
        self.mock_get_file_stream.return_value = [
            io.StringIO(
                '{"id": "A1", "document": {"stateCode": "US_XX"}}\n'
                '{"id": "B2", "document": {"stateCode": "US_XX"}}\n'
                '{"id": "C3", "document": {"stateCode": "US_XX"}}\n'
            )
        ]

        await self.delegate.run_etl()

        self.assertEqual(
            [
                {
                    "us_xx_a1": {
                        "stateCode": "US_XX",
                        "__loadedAt": datetime(2026, 1, 1, tzinfo=timezone.utc),
                    },
                    "us_xx_b2": {
                        "stateCode": "US_XX",
                        "__loadedAt": datetime(2026, 1, 1, tzinfo=timezone.utc),
                    },
                },
                {
                    "us_xx_c3": {
                        "stateCode": "US_XX",
                        "__loadedAt": datetime(2026, 1, 1, tzinfo=timezone.utc),
                    },
                },
            ],
            self.committed_batches,
        )
        self.assertEqual(3, self.delegate.total_records_written)

    @patch("recidiviz.workflows.etl.workflows_etl_delegate.INPUT_CHUNK_SIZE", 1)
    async def test_run_etl_commits_each_input_chunk_separately(self) -> None:
        # With a 1-byte chunk size, each readlines call returns a single line.
        self.mock_get_file_stream.return_value = [
            io.StringIO(
                '{"id": "A1", "document": {"stateCode": "US_XX"}}\n'
                '{"id": "B2", "document": {"stateCode": "US_XX"}}\n'
            )
        ]

        await self.delegate.run_etl()

        self.assertEqual(
            [
                {
                    "us_xx_a1": {
                        "stateCode": "US_XX",
                        "__loadedAt": datetime(2026, 1, 1, tzinfo=timezone.utc),
                    },
                },
                {
                    "us_xx_b2": {
                        "stateCode": "US_XX",
                        "__loadedAt": datetime(2026, 1, 1, tzinfo=timezone.utc),
                    },
                },
            ],
            self.committed_batches,
        )
        self.assertEqual(2, self.delegate.total_records_written)

    async def test_run_etl_creates_index_if_missing(self) -> None:
        self.mock_firestore_client.index_exists_for_collection.return_value = False
        self.mock_get_file_stream.return_value = [
            io.StringIO('{"id": "A1", "document": {"stateCode": "US_XX"}}\n')
        ]

        await self.delegate.run_etl()

        self.assertEqual(
            [
                call(
                    "testCollection",
                    CreateIndexRequest(
                        index={
                            "name": "testCollection",
                            "query_scope": "COLLECTION",
                            "fields": [
                                {"field_path": "stateCode", "order": "ASCENDING"},
                                {"field_path": "__loadedAt", "order": "ASCENDING"},
                            ],
                        }
                    ),
                )
            ],
            self.mock_firestore_client.create_index.call_args_list,
        )

    async def test_run_etl_does_not_create_index_if_exists(self) -> None:
        self.mock_firestore_client.index_exists_for_collection.return_value = True
        self.mock_get_file_stream.return_value = [
            io.StringIO('{"id": "A1", "document": {"stateCode": "US_XX"}}\n')
        ]

        await self.delegate.run_etl()
        self.mock_firestore_client.create_index.assert_not_called()

        # Old documents are still pruned after the index creation fails.
        self.assertEqual(
            [
                call(
                    "testCollection",
                    "US_XX",
                    "__loadedAt",
                    datetime(2026, 1, 1, tzinfo=timezone.utc),
                )
            ],
            self.mock_firestore_client.delete_old_documents.call_args_list,
        )

    async def test_run_etl_does_not_create_index_on_exists_exception(self) -> None:
        self.mock_firestore_client.index_exists_for_collection.return_value = False
        self.mock_firestore_client.create_index.side_effect = AlreadyExists(
            "Index already exists."
        )
        self.mock_get_file_stream.return_value = [
            io.StringIO('{"id": "A1", "document": {"stateCode": "US_XX"}}\n')
        ]

        with self.assertLogs(level="INFO") as logs:
            await self.delegate.run_etl()

        self.assertIn(
            "INFO:root:Skip create composite index for collection testCollection. "
            "Index already exists.",
            logs.output,
        )
        # Old documents are still pruned after the index creation fails.
        self.assertEqual(
            [
                call(
                    "testCollection",
                    "US_XX",
                    "__loadedAt",
                    datetime(2026, 1, 1, tzinfo=timezone.utc),
                )
            ],
            self.mock_firestore_client.delete_old_documents.call_args_list,
        )

    async def test_run_etl_writes_pseudonymized_documents(self) -> None:
        def build_collection(collection_name: str) -> MagicMock:
            collection = MagicMock()
            # Prefix document references with the collection name so that committed
            # batches show which collection each document was written to.
            collection.document.side_effect = (
                lambda document_id: f"{collection_name}/{document_id}"
            )
            return collection

        self.mock_firestore_client.get_collection.side_effect = build_collection
        self.mock_get_file_stream.return_value = [
            io.StringIO(
                '{"id": "A1", "document": {"stateCode": "US_XX", "name": "Ann"}}\n'
            )
        ]
        delegate = TestETLDelegateWithPseudonymizedFields(StateCode.US_XX, FILENAME)

        await delegate.run_etl()

        self.assertEqual(
            [
                {
                    "testCollection/us_xx_a1": {
                        "stateCode": "US_XX",
                        "name": "Ann",
                        "__loadedAt": datetime(2026, 1, 1, tzinfo=timezone.utc),
                    },
                    "PSEUDONYMIZED_testCollection/us_xx_a1": {
                        "stateCode": "US_XX",
                        "name": "Alyssa",
                        "__loadedAt": datetime(2026, 1, 1, tzinfo=timezone.utc),
                    },
                }
            ],
            self.committed_batches,
        )
        self.assertEqual(2, delegate.total_records_written)

        self.assertEqual(
            [call("testCollection"), call("PSEUDONYMIZED_testCollection")],
            self.mock_firestore_client.index_exists_for_collection.call_args_list,
        )
        self.assertEqual(
            [
                call(
                    "testCollection",
                    "US_XX",
                    "__loadedAt",
                    datetime(2026, 1, 1, tzinfo=timezone.utc),
                ),
                call(
                    "PSEUDONYMIZED_testCollection",
                    "US_XX",
                    "__loadedAt",
                    datetime(2026, 1, 1, tzinfo=timezone.utc),
                ),
            ],
            self.mock_firestore_client.delete_old_documents.call_args_list,
        )
