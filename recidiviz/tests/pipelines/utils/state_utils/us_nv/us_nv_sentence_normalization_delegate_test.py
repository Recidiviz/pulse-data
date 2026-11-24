#  Recidiviz - a data platform for criminal justice reform
#  Copyright (C) 2026 Recidiviz, Inc.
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
"""Tests us_nv_sentence_normalization_delegate.py."""
import json
import unittest

from recidiviz.common.constants.state.state_sentence import (
    StateSentenceType,
    StateSentencingAuthority,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.persistence.entity.activity.entities import StateSentence
from recidiviz.pipelines.utils.state_utils.us_nv.us_nv_sentence_normalization_delegate import (
    UsNvSentenceNormalizationDelegate,
)

_STATE_CODE = StateCode.US_NV.value


class TestUsNvSentenceNormalizationDelegate(unittest.TestCase):
    """Tests functions in UsNvSentenceNormalizationDelegate."""

    def setUp(self) -> None:
        self.delegate = UsNvSentenceNormalizationDelegate()

    @staticmethod
    def _sentence(sentence_metadata: str | None) -> StateSentence:
        return StateSentence(
            state_code=_STATE_CODE,
            external_id="2001",
            sentence_type=StateSentenceType.STATE_PRISON,
            sentencing_authority=StateSentencingAuthority.STATE,
            sentence_metadata=sentence_metadata,
        )

    def test_get_aggregated_sentence_external_ids_for_aggregate(self) -> None:
        sentence = self._sentence(
            json.dumps(
                {"SENTENCE_LEVEL": "1.02", "AGGREGATED_SENTENCE_IDS": "1001,1002,1005"}
            )
        )
        self.assertEqual(
            ["1001", "1002", "1005"],
            self.delegate.get_aggregated_sentence_external_ids(sentence),
        )

    def test_get_aggregated_sentence_external_ids_for_other_sentences(self) -> None:
        for sentence_metadata in [
            None,
            json.dumps({"SENTENCE_LEVEL": "1.01"}),
            json.dumps({"SENTENCE_LEVEL": "1.01", "AGGREGATED_SENTENCE_IDS": ""}),
            json.dumps({"SENTENCE_LEVEL": "1.01", "AGGREGATED_SENTENCE_IDS": None}),
        ]:
            self.assertEqual(
                [],
                self.delegate.get_aggregated_sentence_external_ids(
                    self._sentence(sentence_metadata)
                ),
                msg=f"Unexpected result for metadata [{sentence_metadata}]",
            )

    # ~~ Add new tests here ~~
