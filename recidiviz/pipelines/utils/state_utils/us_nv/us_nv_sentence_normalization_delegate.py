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
"""Contains US_NV implementation of the StateSpecificSentenceNormalizationDelegate."""
import json

from recidiviz.ingest.direct.regions.us_nv.ingest_views.us_nv_sentence_query_fragments import (
    AGGREGATED_SENTENCE_IDS_SEPARATOR,
)
from recidiviz.persistence.entity.activity.entities import StateSentence
from recidiviz.pipelines.ingest.activity.normalization.normalization_managers.sentence_normalization_manager import (
    StateSpecificSentenceNormalizationDelegate,
)

# Key in the sentence_metadata of an NDOC aggregate sentence whose value lists the
# OFFSENTENCESID of each sentence that the aggregate combines, for example
# "1001,1002,1005". The us_nv_sentence ingest mapping writes this key.
AGGREGATED_SENTENCE_IDS_METADATA_KEY = "AGGREGATED_SENTENCE_IDS"


class UsNvSentenceNormalizationDelegate(StateSpecificSentenceNormalizationDelegate):
    """US_NV implementation of the StateSpecificSentenceNormalizationDelegate."""

    @property
    def allow_non_credit_serving(self) -> bool:
        """NV gives an explicit start date for each sentence, but we only see sentence
        statuses from the day we started to receive data. This creates a SERVING status
        at the start date, so a sentence's serving history starts when NDOC says it
        began instead of when it first appeared in an export. The start date is the
        retro date when the sentence has jail credit, and the service begin date (SBD)
        otherwise.
        """
        return True

    @property
    def correct_early_completed_statuses(self) -> bool:
        """NDOC can change a discharged sentence back to another status, for example
        to correct a data entry error. We change any non-final COMPLETED status to
        SERVING.
        """
        return True

    @property
    def correct_early_terminating_statuses(self) -> bool:
        """NDOC can change an overturned sentence back to another status. We change any
        non-final terminating status other than DEATH to SERVING. This only has an
        effect because correct_early_completed_statuses is also True.
        """
        return True

    def get_aggregated_sentence_external_ids(
        self, sentence: StateSentence
    ) -> list[str]:
        """NDOC combines a chain of sentences into an aggregate sentence, which has
        a placeholder offense such as 70000Aggregate. Returns the external IDs of the
        sentences that the given aggregate sentence combines, so that the aggregate
        also gets the charges of those sentences.
        """
        if not sentence.sentence_metadata:
            return []
        metadata = json.loads(sentence.sentence_metadata)
        # Only aggregate sentences have this key.
        aggregated_ids_str = metadata.get(AGGREGATED_SENTENCE_IDS_METADATA_KEY)
        if not aggregated_ids_str:
            return []
        return aggregated_ids_str.split(AGGREGATED_SENTENCE_IDS_SEPARATOR)
