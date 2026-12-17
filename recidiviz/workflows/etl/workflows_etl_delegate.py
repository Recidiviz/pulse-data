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
"""Abstract classes defining delegate interfaces for ETLing data into the
workflows' frontend database(s)."""
import abc
import copy
import json
import logging
import os
import re
from asyncio import TaskGroup
from datetime import date, datetime, timezone
from typing import IO, Any, Iterator, Optional, Sequence, Tuple

from faker import Faker
from google.api_core.exceptions import AlreadyExists
from google.cloud.firestore_admin_v1 import CreateIndexRequest, Index
from google.cloud.firestore_v1.async_batch import AsyncWriteBatch
from google.cloud.firestore_v1.collection import CollectionReference

from recidiviz.big_query.big_query_view_column import BigQueryViewColumn
from recidiviz.cloud_storage.gcsfs_factory import GcsfsFactory
from recidiviz.cloud_storage.gcsfs_path import GcsfsFilePath
from recidiviz.common.constants.states import StateCode
from recidiviz.firestore.firestore_client import FirestoreClientImpl
from recidiviz.metrics.export.export_config import WORKFLOWS_VIEWS_OUTPUT_DIRECTORY_URI
from recidiviz.utils import metadata
from recidiviz.utils.string import StrictStringFormatter
from recidiviz.workflows.etl.pseudonymized_fields import (
    build_pseudonymized_fields_for_schema,
)

# batches can be up to 500 documents but writes are more stable with smaller batches.
# effect on speed is not that significant for async ops anyway. 20 is a default elsewhere
# in the Firestore SDK (e.g. the BulkWriter, which we are not using here because it is too
# unstable in other ways)
MAX_FIRESTORE_RECORDS_PER_BATCH = 20
# to prevent memory overruns we don't want to stream in too much input all at once
INPUT_CHUNK_SIZE = 32 * 1024 * 1024  # 32 mb
# Key identifying the state a document belongs to. Every document we write must carry it:
# the composite index below and the prune in step 3 both filter on it, so a document
# missing it would never be cleaned up and would linger in Firestore indefinitely.
STATE_CODE_KEY = "stateCode"
# IDs that need to be replaced with the pseudonymized ID.
FIELDS_TO_REPLACE_WITH_PSEUDONYMIZE_ID = ["display_id", "display_person_external_id"]
# The name for the pseudonymized id field to replace PII IDs.
PSEUDONYMIZED_ID = "pseudonymized_id"
# The record field that holds the JSON output of the state's metadata view.
METADATA_FIELD = "metadata"


def _parse_if_json_string(
    value: Any,
    is_json_string: bool,
    pseudonymized_id: Any | None,
) -> dict[str, Any] | None:
    """Returns value parsed as JSON if it is a string and logs if the string is not a
    json string or array."""
    if not is_json_string:
        return value
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        logging.info(
            "Failed to create the pseudonymized record for pseudonymized ID: %s. "
            "Expected a dict or a json object string but received a %s.",
            pseudonymized_id,
            type(value),
        )
        return None


def _serialize_data(data: dict[str, Any], to_json: bool) -> dict[str, Any] | str:
    return json.dumps(data) if to_json else data


class WorkflowsETLDelegate(abc.ABC):
    """Abstract class containing the ETL logic for transforming and exporting Workflows records."""

    def __init__(self, state_code: StateCode, filename: str):
        self.state_code = state_code
        self._faker = Faker()
        self.filename = filename
        self.pseudonymized_fields = (
            self.combine_static_and_metadata_pseudonymized_fields()
        )

    STATIC_PSEUDONYMIZED_FIELDS: dict[str, Any] | None = None
    """
    The PII fields that every state's records share, as a map from each field to the
    Faker provider that generates its fake value (e.g. "first_name"). Omitted fields
    keep their real value even if they are nested under a field that has some PII (e.g.
    "name_suffix" stays the same). None means the delegate exports no pseudonymized
    copy.

    A nested dict pseudonymizes fields of a nested object, and a list holding a dict
    applies that dict to every element of a list field. For example, {"metadata": 
    {"case_notes": [{"note_body": "paragraph"}]}} replaces note_body in each element of
    metadata.case_notes.
    """

    collection_name: str = ""

    def metadata_schema(self) -> Sequence[BigQueryViewColumn]:
        """Returns the schema of the state's metadata view, whose PII columns
        pseudonymized_fields adds under the metadata field. Delegates for records
        without a metadata field return an empty list."""
        return []

    def combine_static_and_metadata_pseudonymized_fields(self) -> dict[str, Any] | None:
        """Returns the pseudonymized fields spec for this delegate's state, which is
        STATIC_PSEUDONYMIZED_FIELDS with the PII columns of metadata_schema added under
        the metadata field, or None if the delegate exports no pseudonymized copy."""
        if self.STATIC_PSEUDONYMIZED_FIELDS is None:
            return None
        metadata_pseudonymized_fields = build_pseudonymized_fields_for_schema(
            self.metadata_schema()
        )
        if not metadata_pseudonymized_fields:
            return self.STATIC_PSEUDONYMIZED_FIELDS
        return {
            **self.STATIC_PSEUDONYMIZED_FIELDS,
            METADATA_FIELD: metadata_pseudonymized_fields,
        }

    @abc.abstractmethod
    async def run_etl(self) -> None:
        """Runs the ETL logic for self.filename and self.state_code."""

    @classmethod
    @abc.abstractmethod
    def supports_file(cls, state_code: StateCode, filename: str) -> bool:
        """Returns if the class supports the given filename and state_code."""

    def get_filepath(self) -> GcsfsFilePath:
        return GcsfsFilePath.from_absolute_path(
            os.path.join(
                StrictStringFormatter().format(
                    WORKFLOWS_VIEWS_OUTPUT_DIRECTORY_URI,
                    project_id=metadata.project_id(),
                ),
                self.state_code.value.upper(),
                self.filename,
            )
        )

    def get_file_stream(self) -> Iterator[IO]:
        """Returns a stream of the contents of the file this delegate is watching for."""
        client = GcsfsFactory.build()

        filepath = self.get_filepath()

        if not client.is_file(filepath.abs_path()):
            raise FileNotFoundError(
                f"File {filepath.abs_path()} does not exist in GCS."
            )

        # GCSFileSystemImpl.open()'s write-mode branch catches BaseException
        # without a finally (deliberately, to always cancel the upload), which
        # makes pylint flag every caller of open() in any mode, including this
        # read-only one.
        # pylint: disable-next=contextmanager-generator-missing-cleanup
        with client.open(filepath) as f:
            yield f

    def pseudonymize_record(
        self, record: dict[str, Any], seed: str
    ) -> dict[str, Any] | None:
        if not self.pseudonymized_fields:
            return None

        self._faker.seed_instance(seed)
        raw_record = copy.deepcopy(record)

        result = self._pseudonymize_fields_on_record(
            raw_record=raw_record,
            pseudonymized_fields=self.pseudonymized_fields,
            pseudonymized_id=record.get(PSEUDONYMIZED_ID),
        )
        if isinstance(result, str):
            return None
        return result

    def _fake_value(
        self, field: str, faker_provider: str, pseudonymized_id: Any | None
    ) -> Any:
        """Returns the value that replaces field in a pseudonymized record. If the field
        is an ID, the fake value will be the pseudonymized ID, so the masked record can
        still be traced back for debugging; otherwise the fake value will come from the
        Faker provider."""
        if field in FIELDS_TO_REPLACE_WITH_PSEUDONYMIZE_ID and pseudonymized_id:
            return pseudonymized_id
        fake_value = getattr(self._faker, faker_provider)()
        # Providers such as date_of_birth return date objects, but exported records
        # hold dates as ISO strings and nested JSON fields must stay serializable.
        if isinstance(fake_value, date):
            return fake_value.isoformat()
        return fake_value

    def _pseudonymize_fields_on_record(
        self,
        raw_record: dict[str, Any] | str,
        pseudonymized_fields: dict[str, Any],
        pseudonymized_id: Any | None,
    ) -> dict[str, Any] | str | None:
        """
        Updates record in place with pseudonymized values for all fields in
        `pseudonymized_fields`. Returns None if `psuedonymized_fields` structure does
        not mirror `record`.
        """
        is_json_string = isinstance(raw_record, str)
        record = _parse_if_json_string(raw_record, is_json_string, pseudonymized_id)
        if record is None:
            return None

        for field, value in pseudonymized_fields.items():
            if field not in record or record[field] is None:
                continue

            nested_record = record[field]
            if isinstance(value, str):
                if isinstance(nested_record, dict):
                    logging.info(
                        "Failed to create the pseudonymized record. Expected a string, "
                        "integer, or double value for field: %s. Did not expect a "
                        "dictionary. Pseudonymized ID: %s.",
                        field,
                        pseudonymized_id,
                    )
                    return None
                record[field] = self._fake_value(
                    field=field,
                    faker_provider=value,
                    pseudonymized_id=record.get(PSEUDONYMIZED_ID),
                )
            elif isinstance(value, dict):
                pseudonymized_element = self._pseudonymize_fields_on_record(
                    raw_record=nested_record,
                    pseudonymized_fields=value,
                    pseudonymized_id=pseudonymized_id,
                )
                if pseudonymized_element is None:
                    return None
                record[field] = pseudonymized_element
            elif isinstance(value, list):
                if len(value) != 1 or not isinstance(value[0], dict):
                    logging.info(
                        "Failed to create a pseudonymized record. Expected a "
                        "single-dict list in pseudonymized field config for field "
                        "[%s], found [%s]. Pseudonymized ID: %s.",
                        field,
                        value,
                        pseudonymized_id,
                    )
                    return None
                # A JSON column that holds an array of objects can arrive as a list or a
                # JSON array string.
                list_is_json_string = isinstance(nested_record, str)
                parsed_record = _parse_if_json_string(
                    value=nested_record,
                    is_json_string=list_is_json_string,
                    pseudonymized_id=pseudonymized_id,
                )
                if not isinstance(parsed_record, list):
                    logging.info(
                        "Failed to create the pseudonymized record. Expected a list or "
                        "json array string for field: %s. Pseudonymized ID: %s.",
                        field,
                        pseudonymized_id,
                    )
                    return None
                pseudonymized_list = []
                for element in parsed_record:
                    pseudonymized_element = self._pseudonymize_fields_on_record(
                        raw_record=element,
                        pseudonymized_fields=value[0],
                        pseudonymized_id=pseudonymized_id,
                    )
                    if pseudonymized_element is None:
                        return None
                    pseudonymized_list.append(pseudonymized_element)
                record[field] = _serialize_data(pseudonymized_list, list_is_json_string)
            else:
                logging.info(
                    "Failed to create a pseudonymized record. Unexpected pseudonymized "
                    "field type [%s] for field [%s]. Pseudonymized ID: %s.",
                    type(value),
                    field,
                    pseudonymized_id,
                )
                return None
        return _serialize_data(record, is_json_string)


class WorkflowsFirestoreETLDelegate(WorkflowsETLDelegate):
    """Abstract class containing the ETL logic for exporting workflows views to Firestore.

    NOTE: If you are adding an ETL delegate for a *new* collection, you need to create a composite index on the
    `stateCode` and `__loadedAt` fields. This is required to run the ETL query that deletes old documents.

    See Managing Indexes in Firestore: https://firebase.google.com/docs/firestore/query-data/indexing
    """

    @abc.abstractmethod
    def transform_row(
        self, row: dict[str, Any]
    ) -> Tuple[Optional[str], Optional[dict]]:
        """Prepares a row of the exported file for Firestore ingestion.
        Returns a tuple of the document ID and the document contents."""

    @property
    def timestamp_key(self) -> str:
        """Name of the key this delegate will insert into each document to record when it was loaded."""
        return "__loadedAt"

    def filepath_url(self) -> str:
        return f"gs://{self.get_filepath().abs_path()}"

    def doc_id_for_row_id(self, row_id: str) -> str:
        doc_id = (
            f"{self.state_code.value}_{row_id}"
            # https://firebase.google.com/docs/firestore/quotas#collections_documents_and_fields
            # Document IDs cannot contain a forward slash
            .replace("/", "-")
            # Document IDs can contain spaces, but replacing them with underscores will look nicer
            # when browsing
            .replace(" ", "_")
            # Lowercase them for the same reason
            .lower()
        )
        # also replace any other special characters to look nicer when browsing
        doc_id = re.sub(r"[^a-z0-9_-]", "", doc_id)
        return doc_id

    total_records_written = 0

    async def _send_batch(self, batch: AsyncWriteBatch) -> None:
        await batch.commit()
        self.total_records_written += len(batch)

    async def run_etl(self) -> None:
        pseudonymized_collection_name = "PSEUDONYMIZED_" + self.collection_name
        logging.info(
            'Starting export of %s to the Firestore collection "%s".',
            self.filepath_url(),
            self.collection_name,
        )
        firestore_client = FirestoreClientImpl()
        firestore_collection = firestore_client.get_collection(self.collection_name)
        pseudonymized_firestore_collection = firestore_client.get_collection(
            pseudonymized_collection_name
        )
        has_pseudonymized_collection = False
        num_records_to_write = 0
        self.total_records_written = 0

        etl_timestamp = datetime.now(timezone.utc)

        # step 1: Load new documents
        for file_stream in self.get_file_stream():
            while rows := file_stream.readlines(INPUT_CHUNK_SIZE):
                # wait for all writes in this chunk to finish before starting the next one
                async with TaskGroup() as tg:
                    batch = firestore_client.async_batch()
                    for line in rows:
                        try:
                            line_data = json.loads(line)
                        except json.JSONDecodeError as e:
                            logging.error(
                                "Failed to parse row [%s] due to: %s", line, str(e)
                            )
                            continue

                        row_id = self._add_row_to_batch(
                            line_data,
                            etl_timestamp,
                            firestore_collection,
                            batch,
                        )

                        # If the row_id is None that means this row was not added to
                        # the firestore collection for some reason.
                        if not row_id:
                            continue

                        num_records_to_write += 1
                        pseudonymized_data = self.pseudonymize_record(
                            line_data, seed=self.doc_id_for_row_id(row_id)
                        )
                        if pseudonymized_data:
                            if self._add_row_to_batch(
                                pseudonymized_data,
                                etl_timestamp,
                                pseudonymized_firestore_collection,
                                batch,
                            ):
                                num_records_to_write += 1
                                has_pseudonymized_collection = True

                        if num_records_to_write >= MAX_FIRESTORE_RECORDS_PER_BATCH:
                            tg.create_task(self._send_batch(batch))
                            batch = firestore_client.async_batch()
                            num_records_to_write = 0

                    # send whatever's left over at the end of this chunk
                    tg.create_task(self._send_batch(batch))

                logging.info(
                    '%d total records written to Firestore collection "%s".',
                    self.total_records_written,
                    self.collection_name,
                )

        # step 2: Create composite indexes if they do not exist
        self._create_index_on_firestore(firestore_client, self.collection_name)
        if has_pseudonymized_collection:
            self._create_index_on_firestore(
                firestore_client, pseudonymized_collection_name
            )

        # step 3: Delete any pre-existing documents that we didn't just overwrite
        firestore_client.delete_old_documents(
            self.collection_name,
            self.state_code.value,
            self.timestamp_key,
            etl_timestamp,
        )
        if has_pseudonymized_collection:
            firestore_client.delete_old_documents(
                pseudonymized_collection_name,
                self.state_code.value,
                self.timestamp_key,
                etl_timestamp,
            )

    def _add_row_to_batch(
        self,
        row: dict[str, Any],
        etl_timestamp: datetime,
        firestore_collection: CollectionReference,
        batch: AsyncWriteBatch,
    ) -> str | None:
        """Transforms and adds the row to the given `batch` to add it to the given
        `firestore_collection`."""
        try:
            row_id, document_fields = self.transform_row(row)
        except Exception as e:
            logging.error(
                "Transform row failed on [%s] due to: %s",
                row,
                str(e),
            )
            return None

        if row_id is None or document_fields is None:
            return None

        if not document_fields.get(STATE_CODE_KEY):
            logging.error(
                "Skipping row [%s] in [%s]: document has no [%s]",
                row_id,
                self.filename,
                STATE_CODE_KEY,
            )
            return None

        document_id = self.doc_id_for_row_id(row_id)
        new_document = {
            **document_fields,
            self.timestamp_key: etl_timestamp,
        }
        batch.set(firestore_collection.document(document_id), new_document)
        return row_id

    def _create_index_on_firestore(
        self, firestore_client: FirestoreClientImpl, collection_name: str
    ) -> None:
        """Creates composite index for the given `collection_name` if the index doesn't
        already exist."""
        if not firestore_client.index_exists_for_collection(collection_name):
            try:
                create_index_request = CreateIndexRequest(
                    mapping={
                        "index": Index(
                            mapping={
                                "name": collection_name,
                                "query_scope": "COLLECTION",
                                "fields": [
                                    {
                                        "field_path": STATE_CODE_KEY,
                                        "order": "ASCENDING",
                                    },
                                    {"field_path": "__loadedAt", "order": "ASCENDING"},
                                ],
                            }
                        )
                    }
                )
                logging.info(
                    "Creating composite index for collection: %s", collection_name
                )
                operation = firestore_client.create_index(
                    collection_name, create_index_request
                )
                # Wait for index creation to complete
                operation.result()
            except AlreadyExists:
                # This race condition is unlikely to happen, but we want to protect from it just in case.
                logging.info(
                    "Skip create composite index for collection %s. Index already exists.",
                    collection_name,
                )


class WorkflowsSingleFileETLDelegate(WorkflowsFirestoreETLDelegate):
    """Abstract class containing the logic to set the collection_name and determine if a filename is supported."""

    EXPECTED_FILENAME: str | None

    @property
    @abc.abstractmethod
    def COLLECTION_NAME(self) -> str:
        """Firestore collection the delegate loads data into."""

    @classmethod
    def supports_file(cls, state_code: StateCode, filename: str) -> bool:
        if cls.EXPECTED_FILENAME:
            return filename == cls.EXPECTED_FILENAME
        return False

    def __init__(self, state_code: StateCode, filename: str):
        super().__init__(state_code, filename)
        self.collection_name = self.COLLECTION_NAME
