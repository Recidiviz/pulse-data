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
"""Runs one extractor's golden eval against a sandbox, for local prompt iteration.

Creates the sandbox-prefixed golden eval results table, runs the shared eval
runner against it, and prints a per-field and per-test-type accuracy summary. The
production golden eval dataset is deliberately out of reach here — writing to it is
the CI entry point's job.

Requires application default credentials with Google Sheets access:
    gcloud auth login --enable-gdrive-access --update-adc

Usage:
    python -m recidiviz.tools.documents.run_sandbox_golden_eval \\
        --project-id recidiviz-staging \\
        --sandbox-prefix my_prefix \\
        --collection CASE_NOTE_EMPLOYMENT_INFO \\
        --state-code US_CO

Add --persist-results to additionally land each document's raw, validated, and
audit rows in the sandbox extraction result tables, for debugging what the model
actually returned:
    python -m recidiviz.tools.documents.run_sandbox_golden_eval \\
        --project-id recidiviz-staging \\
        --sandbox-prefix my_prefix \\
        --collection CASE_NOTE_EMPLOYMENT_INFO \\
        --state-code US_CO \\
        --persist-results
"""
import argparse
import logging
import sys

import attr

from recidiviz.big_query.big_query_client import BigQueryClientImpl
from recidiviz.common.constants.states import StateCode
from recidiviz.common.git import get_normalized_git_username
from recidiviz.documents.extraction.eval.golden_eval_console_summary import (
    render_golden_eval_console_summary,
)
from recidiviz.documents.extraction.eval.golden_eval_entity_resolution_helpers import (
    entity_resolution_collection_for,
)
from recidiviz.documents.extraction.eval.golden_eval_results_table import (
    GoldenEvalResultsBQTable,
)
from recidiviz.documents.extraction.llm_extraction_view_graph_stage import (
    LLMExtractionViewGraphStage,
)
from recidiviz.documents.extraction.llm_extractor_config_collectors import (
    collect_entity_resolution_extractor_configs,
    get_first_order_llm_extractor_config,
)
from recidiviz.documents.extraction.models.llm_extractor_config import (
    LLMExtractorConfig,
)
from recidiviz.source_tables.document_store_source_table_collection import (
    collect_document_store_source_tables_for_configs,
)
from recidiviz.source_tables.extraction_results_source_table_collection import (
    collect_extraction_results_source_table_collections_for_config,
    collect_golden_eval_composite_documents_source_table_collection,
    collect_golden_eval_documents_source_table_collection,
    collect_golden_eval_pre_resolution_source_table_collection,
    collect_golden_eval_results_source_table_collection,
)
from recidiviz.source_tables.source_table_config import SourceTableCollection
from recidiviz.tools.documents.golden_eval_runner import GoldenEvalRunner
from recidiviz.tools.documents.sandbox_extraction_bq_helpers import (
    create_sandbox_tables,
)
from recidiviz.utils.environment import GCP_PROJECT_PRODUCTION, GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override

DEFAULT_TABLE_EXPIRATION_HOURS = 72
"""How long a sandbox eval run's tables live by default — long enough to compare a
run against yesterday's while iterating on a prompt, short enough that abandoned
sandboxes clean themselves up.
"""

_MS_PER_HOUR = 60 * 60 * 1000


def main(
    *,
    state_code: StateCode,
    collection_name: str,
    stage: LLMExtractionViewGraphStage,
    sandbox_prefix: str,
    persist_results: bool,
    table_expiration_hours: int,
) -> None:
    """Runs golden eval for |state_code|'s |collection_name| extractor at |stage|
    against a sandbox, and prints its accuracy summary.
    """
    config = get_first_order_llm_extractor_config(state_code, collection_name)
    if config.golden_eval is None:
        raise ValueError(
            f"Extractor [{config.extractor_id}] declares no golden_eval config, so it "
            f"cannot be golden eval'd."
        )
    is_entity_resolution = stage is LLMExtractionViewGraphStage.ENTITY_RESOLUTION
    er_configs = (
        [
            er_config
            for _, er_config in collect_entity_resolution_extractor_configs(
                first_order_configs=[config]
            )
        ]
        if is_entity_resolution
        else []
    )

    bq_client = BigQueryClientImpl()
    # The runner creates no tables, and streams its scored rows as soon as it has
    # them, so every table it could write to must exist before it runs.
    create_sandbox_tables(
        collections=golden_eval_source_table_collections(
            config=config, er_configs=er_configs, persist_results=persist_results
        ),
        sandbox_prefix=sandbox_prefix,
        table_expiration_ms=table_expiration_hours * _MS_PER_HOUR,
        bq_client=bq_client,
    )

    result = GoldenEvalRunner(
        sandbox_prefix=sandbox_prefix,
        requester=get_normalized_git_username(),
        persist_processed_results=persist_results,
    ).run_eval(config=config, stage=stage)

    print(
        render_golden_eval_console_summary(
            config=config,
            result=result,
            results_table_address=GoldenEvalResultsBQTable.address(
                collection_name=collection_name, sandbox_prefix=sandbox_prefix
            ),
        )
    )


def golden_eval_source_table_collections(
    *,
    config: LLMExtractorConfig,
    er_configs: list[LLMExtractorConfig],
    persist_results: bool,
) -> list[SourceTableCollection]:
    """Returns the unprefixed source table collections a golden eval run of
    first-order |config| writes sandbox copies of: its collection's golden eval
    results table always; |config|'s raw, validated, and audit result tables when
    the run is also persisting its processed results; and, when |er_configs| is
    non-empty,
    every table an entity-resolution run seeds or writes: the document store
    tables of |config|'s input collection and of each entity-resolution
    collection, each entity-resolution config's result tables, and the golden
    eval documents, __pre_resolution, and composite documents tables.
    """
    collections = [_golden_eval_results_source_table_collection(config)]
    if persist_results:
        collections.extend(
            collect_extraction_results_source_table_collections_for_config(config)
        )
    if not er_configs:
        return collections
    er_collections = [entity_resolution_collection_for(c) for c in er_configs]
    collections.extend(
        collect_document_store_source_tables_for_configs(
            [config.input_document_collection, *er_collections]
        )
    )
    for er_config in er_configs:
        collections.extend(
            collect_extraction_results_source_table_collections_for_config(er_config)
        )
    collections.append(
        collect_golden_eval_documents_source_table_collection(
            extractor_collection_names=[config.extractor_collection.name]
        )
    )
    collections.append(
        collect_golden_eval_pre_resolution_source_table_collection(
            first_order_config=config
        )
    )
    collections.append(
        collect_golden_eval_composite_documents_source_table_collection(
            er_collections=er_collections
        )
    )
    return collections


def _golden_eval_results_source_table_collection(
    config: LLMExtractorConfig,
) -> SourceTableCollection:
    """Returns the golden eval results source table collection holding only the
    table of |config|'s extractor collection.
    """
    collection = collect_golden_eval_results_source_table_collection()
    address = GoldenEvalResultsBQTable.address(
        collection_name=config.extractor_collection.name
    )
    return attr.evolve(
        collection,
        source_tables_by_address={
            address: collection.source_tables_by_address[address]
        },
    )


def parse_arguments(argv: list[str]) -> argparse.Namespace:
    """Parses the arguments needed to run a sandbox golden eval."""
    parser = argparse.ArgumentParser(
        description=(
            "Run one extractor's golden eval against a sandbox-prefixed dataset."
        )
    )
    parser.add_argument(
        "--project-id",
        dest="project_id",
        type=str,
        choices=[GCP_PROJECT_STAGING, GCP_PROJECT_PRODUCTION],
        required=True,
        help="The GCP project holding the eval sheet, the model, and the sandbox.",
    )
    parser.add_argument(
        "--sandbox-prefix",
        dest="sandbox_prefix",
        type=str,
        required=True,
        help="Prefix for the sandbox datasets this run writes to. Should be your "
        "github username or some personal unique identifier so it's easy for "
        "others to tell who created the dataset.",
    )
    parser.add_argument(
        "--collection",
        dest="collection",
        type=str,
        required=True,
        help="Name of the extractor collection to evaluate, e.g. "
        "CASE_NOTE_EMPLOYMENT_INFO.",
    )
    parser.add_argument(
        "--state-code",
        dest="state_code",
        type=StateCode,
        required=True,
        help="The state whose extractor for this collection is evaluated.",
    )
    parser.add_argument(
        "--persist-results",
        dest="persist_results",
        action="store_true",
        default=False,
        help="Also write each document's first-order raw, validated, and audit "
        "rows to the sandbox extraction result tables, keyed by the run's synthetic "
        "job id. A debugging aid only — these rows are never scored. "
        "Entity-resolution results are always written.",
    )
    parser.add_argument(
        "--table-expiration-hours",
        dest="table_expiration_hours",
        type=int,
        default=DEFAULT_TABLE_EXPIRATION_HOURS,
        help=f"How long the sandbox tables this run creates live (default: "
        f"{DEFAULT_TABLE_EXPIRATION_HOURS}).",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    args = parse_arguments(sys.argv[1:])

    with local_project_id_override(args.project_id):
        main(
            state_code=args.state_code,
            collection_name=args.collection,
            stage=LLMExtractionViewGraphStage.FIRST_ORDER,
            sandbox_prefix=args.sandbox_prefix,
            persist_results=args.persist_results,
            table_expiration_hours=args.table_expiration_hours,
        )
