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
"""Tests that the US_TN StrongR need-level metadata keys used in task eligibility
match the assessment_metadata keys written by the US_TN ingest mappings."""
import os
import unittest

from recidiviz.common.constants.state.state_assessment import StateAssessmentType
from recidiviz.ingest.direct.regions.us_tn import ingest_mappings
from recidiviz.task_eligibility.utils.us_tn_query_fragments import (
    STRONG_R2_ASSESSMENT_METADATA_KEYS,
    STRONG_R_ASSESSMENT_METADATA_KEYS,
    STRONGR_ASSESSMENT_METADATA_DICT,
)
from recidiviz.utils.yaml_dict import YAMLDict

_VANTAGE_POINT_ASSESSMENTS_MAPPING_FILE = "us_tn_VantagePointAssessments.yaml"
_VANTAGE_POINT_ASSESSMENTS_V2_MAPPING_FILE = (
    "us_tn_VantagePointAssessments_tomis_2.yaml"
)

# Other assessment_metadata keys, such as LOW_COMPLIANT_ELIGIBLE and
# ASSESSMENT_SUBTYPE, are not StrongR domains.
_NEED_LEVEL_KEY_SUFFIX = "_NEED_LEVEL"


def _need_level_metadata_keys(mapping_file_name: str) -> set[str]:
    """Returns the StrongR need-level keys that the given US_TN ingest mapping
    writes into StateAssessment.assessment_metadata."""
    mapping_path = os.path.join(
        os.path.dirname(ingest_mappings.__file__), mapping_file_name
    )
    manifest = YAMLDict.from_path(mapping_path)
    state_person = manifest.pop_dict("output").pop_dict("StatePerson")
    assessments = state_person.pop_dicts("assessments")
    if len(assessments) != 1:
        raise ValueError(
            f"Expected exactly one StateAssessment in [{mapping_file_name}], "
            f"found [{len(assessments)}]"
        )
    metadata_dict = (
        assessments[0]
        .pop_dict("StateAssessment")
        .pop_dict("assessment_metadata")
        .pop_dict("$normalized_values_json_dict")
    )
    return {key for key in metadata_dict.keys() if key.endswith(_NEED_LEVEL_KEY_SUFFIX)}


class UsTnStrongRAssessmentMetadataKeysTest(unittest.TestCase):
    """Tests that the StrongR metadata key constants in us_tn_query_fragments match
    the US_TN VantagePoint ingest mappings and each other."""

    def test_strong_r_keys_match_vantage_point_mapping(self) -> None:
        # The TOMIS 1.0 mapping writes need levels for both StrongR 1.0 and 2.0
        # assessments into the same metadata dict.
        self.assertSetEqual(
            set(STRONG_R_ASSESSMENT_METADATA_KEYS)
            | set(STRONG_R2_ASSESSMENT_METADATA_KEYS),
            _need_level_metadata_keys(_VANTAGE_POINT_ASSESSMENTS_MAPPING_FILE),
        )

    def test_strong_r2_keys_match_vantage_point_v2_mapping(self) -> None:
        self.assertSetEqual(
            set(STRONG_R2_ASSESSMENT_METADATA_KEYS),
            _need_level_metadata_keys(_VANTAGE_POINT_ASSESSMENTS_V2_MAPPING_FILE),
        )

    def test_metadata_key_lists_have_no_duplicates(self) -> None:
        self.assertEqual(
            len(STRONG_R_ASSESSMENT_METADATA_KEYS),
            len(set(STRONG_R_ASSESSMENT_METADATA_KEYS)),
        )
        self.assertEqual(
            len(STRONG_R2_ASSESSMENT_METADATA_KEYS),
            len(set(STRONG_R2_ASSESSMENT_METADATA_KEYS)),
        )
        self.assertSetEqual(
            set(),
            set(STRONG_R_ASSESSMENT_METADATA_KEYS)
            & set(STRONG_R2_ASSESSMENT_METADATA_KEYS),
        )

    def test_strongr_assessment_metadata_dict_keyed_by_assessment_type(self) -> None:
        # Queries compare these keys to the assessment_type column, so they must be
        # StateAssessmentType values.
        for domain, keys_by_assessment_type in STRONGR_ASSESSMENT_METADATA_DICT.items():
            with self.subTest(domain=domain):
                self.assertSetEqual(
                    {
                        StateAssessmentType.STRONG_R.value,
                        StateAssessmentType.STRONG_R2.value,
                    },
                    set(keys_by_assessment_type),
                )

    def test_strongr_assessment_metadata_dict_matches_key_lists(self) -> None:
        self.assertSetEqual(
            set(STRONG_R_ASSESSMENT_METADATA_KEYS),
            {
                keys_by_assessment_type[StateAssessmentType.STRONG_R.value]
                for keys_by_assessment_type in STRONGR_ASSESSMENT_METADATA_DICT.values()
            },
        )
        self.assertSetEqual(
            set(STRONG_R2_ASSESSMENT_METADATA_KEYS),
            {
                keys_by_assessment_type[StateAssessmentType.STRONG_R2.value]
                for keys_by_assessment_type in STRONGR_ASSESSMENT_METADATA_DICT.values()
            },
        )
