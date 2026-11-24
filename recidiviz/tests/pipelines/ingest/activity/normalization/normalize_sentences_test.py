# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2024 Recidiviz, Inc.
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
"""State agnostic testing of normalization of sentencing v2 entities."""
import copy
import datetime
import re
import unittest
from typing import List

import attrs

from recidiviz.common.constants.state.state_charge import StateChargeV2Status
from recidiviz.common.constants.state.state_sentence import (
    StateSentenceStatus,
    StateSentenceType,
    StateSentencingAuthority,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.common.date import as_datetime
from recidiviz.persistence.entity.activity import entities as state_entities
from recidiviz.persistence.entity.activity.entities import (
    StateChargeV2,
    StateSentence,
    StateSentenceGroup,
    StateSentenceGroupLength,
    StateSentenceLength,
    StateSentenceStatusSnapshot,
)
from recidiviz.persistence.entity.activity.normalized_entities import (
    NormalizedStateChargeV2,
    NormalizedStateSentence,
    NormalizedStateSentenceStatusSnapshot,
)
from recidiviz.persistence.entity.activity.state_entity_utils import (
    PARENT_SENTENCE_EXTERNAL_ID_SEPARATOR,
)
from recidiviz.persistence.entity.entities_module_context_factory import (
    entities_module_context_for_module,
)
from recidiviz.persistence.entity.entity_utils import set_backedges
from recidiviz.pipelines.ingest.activity.normalization.normalization_managers.sentence_normalization_manager import (
    StateSpecificSentenceNormalizationDelegate,
)
from recidiviz.pipelines.ingest.activity.normalization.sentencing.normalize_all_sentencing_entities import (
    get_normalized_sentence_groups,
    get_normalized_sentences_for_person,
    normalize_charge_v2,
)
from recidiviz.utils.types import assert_type


class FakeDelegateThatCorrectsImposedPendingServingStatuses(
    StateSpecificSentenceNormalizationDelegate
):
    @property
    def correct_imposed_pending_serving_statuses(self) -> bool:
        return True


class FakeDelegateThatCorrectsCompleted(StateSpecificSentenceNormalizationDelegate):
    @property
    def correct_early_completed_statuses(self) -> bool:
        return True


class FakeDelegateThatInfersImposedPendingServingFromImposedDate(
    StateSpecificSentenceNormalizationDelegate
):
    """Mimics TN behavior: both infer_imposed_pending_serving_from_imposed_date
    and allow_non_credit_serving are True."""

    @property
    def infer_imposed_pending_serving_from_imposed_date(self) -> bool:
        return True

    @property
    def allow_non_credit_serving(self) -> bool:
        return True

    @property
    def correct_early_completed_statuses(self) -> bool:
        return True


class FakeDelegateThatCorrectsTerminating(StateSpecificSentenceNormalizationDelegate):
    @property
    def correct_early_terminating_statuses(self) -> bool:
        return True


class FakeDelegateThatClosesAtPassedProjectedDate(
    StateSpecificSentenceNormalizationDelegate
):
    """Mimics the TN past-date hygiene behavior: returns True for all
    sentences so the framework injects a synthetic COMPLETED at the
    latest projected_completion_date_max_external when it's in the
    past."""

    @property
    def correct_early_completed_statuses(self) -> bool:
        return True

    def close_serving_period_at_passed_projected_date(
        self, sentence: StateSentence
    ) -> bool:
        return True


class FakeDelegateThatInfersProjectedDatesFromLengthDays(
    StateSpecificSentenceNormalizationDelegate
):
    @property
    def override_projected_completion_dates_using_sentence_length_days(self) -> bool:
        return True


class FakeDelegateWithAggregateSentences(StateSpecificSentenceNormalizationDelegate):
    def __init__(self, aggregated_ids_by_sentence_id: dict[str, list[str]]) -> None:
        super().__init__()
        self.aggregated_ids_by_sentence_id = aggregated_ids_by_sentence_id

    def get_aggregated_sentence_external_ids(
        self, sentence: StateSentence
    ) -> list[str]:
        return self.aggregated_ids_by_sentence_id.get(sentence.external_id, [])


class TestSentenceV2Normalization(unittest.TestCase):
    """Tests the normalization functionality for V2 sentencing entities."""

    def setUp(self) -> None:
        self.state_code = StateCode.US_XX
        self.state_code_value = "US_XX"
        self.start_date = datetime.date(2022, 1, 1)
        self.start_dt = as_datetime(self.start_date)
        self.delegate = StateSpecificSentenceNormalizationDelegate()

    def _get_normalized_sentences_for_person(
        self,
        person: state_entities.StatePerson,
        delegate: StateSpecificSentenceNormalizationDelegate,
    ) -> list[NormalizedStateSentence]:
        entities_module_context = entities_module_context_for_module(state_entities)
        person = assert_type(
            set_backedges(person, entities_module_context), state_entities.StatePerson
        )
        return get_normalized_sentences_for_person(person, delegate)

    def _new_charge(self, id_num: int) -> StateChargeV2:
        return StateChargeV2(
            state_code=self.state_code_value,
            external_id=f"charge-{id_num}",
            charge_v2_id=id_num,
            status=StateChargeV2Status.PRESENT_WITHOUT_INFO,
            description="Very Descriptive",
            is_violent=False,
        )

    def _new_sentence(self, id_num: int) -> StateSentence:
        return StateSentence(
            state_code=self.state_code_value,
            external_id=f"sentence-{id_num}",
            sentence_id=id_num,
            sentence_type=StateSentenceType.STATE_PRISON,
            sentencing_authority=StateSentencingAuthority.STATE,
            imposed_date=self.start_date,
        )

    def _new_sentence_group(self, id_num: int) -> StateSentenceGroup:
        return StateSentenceGroup(
            state_code=self.state_code_value,
            external_id=f"sentence-group-{id_num}",
            sentence_group_id=id_num,
        )

    def test_delegate_fails_init_w_invalid_configuration(self) -> None:
        class ShouldFailDelegate(StateSpecificSentenceNormalizationDelegate):
            @property
            def allow_non_credit_serving(self) -> bool:
                return True

            @property
            def correct_imposed_pending_serving_statuses(self) -> bool:
                return True

        with self.assertRaisesRegex(
            ValueError,
            "Both allow_non_credit_serving and correct_imposed_pending_serving_statuses return True. "
            r"We can only have one of these properties return True \(if a state is providing explicit serving start dates, "
            r"then we should be using them\). If this is too strict, please ping #platform-team",
        ):
            _ = ShouldFailDelegate()

    def test_normalized_charge_v2_has_external_fields(self) -> None:
        """Ensures we add 'exteral' fields to charges."""
        charge = self._new_charge(1)
        normalized_charge = normalize_charge_v2(charge)
        for field in attrs.fields(StateChargeV2):
            self.assertEqual(
                getattr(charge, field.name), getattr(normalized_charge, field.name)
            )
        for field in attrs.fields(NormalizedStateChargeV2):
            if field.name.endswith("_external") and "category" not in field.name:
                og_name = field.name.removesuffix("_external")
                self.assertEqual(
                    getattr(normalized_charge, field.name),
                    getattr(normalized_charge, og_name),
                )

    def test_get_normalized_sentences_one_to_one(self) -> None:
        """Tests normalization when there is one sentence to one charge."""
        charge = self._new_charge(1)
        sentence = self._new_sentence(1)
        sentence.charges = [charge]
        charge.sentences = [sentence]

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentences = self._get_normalized_sentences_for_person(
            person, self.delegate
        )
        normalized_sentence = normalized_sentences[0]
        assert len(normalized_sentence.charges) == 1
        normalized_charge = normalized_sentence.charges[0]
        assert normalized_sentence == normalized_charge.sentences[0]

    def test_get_normalized_sentences_one_to_many(self) -> None:
        """Tests normalization when there are many sentences to one charge."""
        sentence = self._new_sentence(1)
        charges = [
            self._new_charge(1),
            self._new_charge(2),
        ]
        sentence.charges = charges
        for charge in charges:
            charge.sentences = [sentence]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentences = self._get_normalized_sentences_for_person(
            person, self.delegate
        )
        assert len(normalized_sentences) == 1
        normalized_sentence = normalized_sentences[0]
        assert len(normalized_sentence.charges) == 2
        for normalized_charge in normalized_sentence.charges:
            assert normalized_sentence == normalized_charge.sentences[0]

    def test_get_normalized_sentences_many_to_one(self) -> None:
        """Tests normalization when there are many sentences to one charge."""
        charge = self._new_charge(1)
        sentences = [
            self._new_sentence(1),
            self._new_sentence(2),
        ]
        charge.sentences = sentences
        for sentence in sentences:
            sentence.charges = [charge]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=sentences,
        )
        normalized_sentences = self._get_normalized_sentences_for_person(
            person, self.delegate
        )
        for normalized_sentence in normalized_sentences:
            assert len(normalized_sentence.charges) == 1
            normalized_charge = normalized_sentence.charges[0]
            assert normalized_sentence in normalized_charge.sentences

    def test_get_normalized_sentences_many_to_many(self) -> None:
        """Tests normalization when there are many sentences to many charges."""
        charges: List[StateChargeV2] = [
            self._new_charge(0),
            self._new_charge(1),
        ]
        sentences: List[StateSentence] = [
            self._new_sentence(0),
            self._new_sentence(1),
            self._new_sentence(2),
        ]
        # Setup all sentences to be from first charge,
        for sentence in sentences:
            sentence.charges.append(charges[0])
            charges[0].sentences.append(sentence)
        # and the last sentence to be from both charges.
        sentences[2].charges.append(charges[1])
        charges[1].sentences.append(sentences[2])

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=sentences,
        )
        normalized_sentences = self._get_normalized_sentences_for_person(
            person, self.delegate
        )
        assert len(normalized_sentences) == 3

        # Check the first charge is related to all sentences
        for normalized_sentence in normalized_sentences:
            n_charges: List[NormalizedStateChargeV2] = sorted(
                normalized_sentence.charges,
                key=lambda c: c.charge_v2_id,
            )
            assert n_charges[0].charge_v2_id == 0
            assert normalized_sentence in n_charges[0].sentences

        # Check the last sentence is related to both charges
        last_sentence = sorted(
            normalized_sentences, key=lambda s: assert_type(s.sentence_id, int)
        )[-1]
        assert len(last_sentence.charges) == 2
        for charge in last_sentence.charges:
            assert last_sentence in charge.sentences

    def test_get_normalized_sentences_aggregate_gets_component_charges(self) -> None:
        """An aggregate sentence gets its own charges and the charges of the
        sentences it aggregates, and shares those charge entities with them."""
        components = [self._new_sentence(1), self._new_sentence(2)]
        aggregate = self._new_sentence(3)
        for sentence in [*components, aggregate]:
            charge = self._new_charge(assert_type(sentence.sentence_id, int))
            sentence.charges = [charge]
            charge.sentences = [sentence]
        # The second component also shares a charge with the first one.
        components[1].charges.append(components[0].charges[0])
        components[0].charges[0].sentences.append(components[1])
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[*components, aggregate],
        )
        delegate = FakeDelegateWithAggregateSentences(
            {"sentence-3": ["sentence-1", "sentence-2"]}
        )

        normalized_sentences = {
            s.external_id: s
            for s in self._get_normalized_sentences_for_person(person, delegate)
        }

        normalized_aggregate = normalized_sentences["sentence-3"]
        self.assertEqual(
            [3, 1, 2], [c.charge_v2_id for c in normalized_aggregate.charges]
        )
        self.assertEqual(
            [1], [c.charge_v2_id for c in normalized_sentences["sentence-1"].charges]
        )
        self.assertEqual(
            [2, 1],
            [c.charge_v2_id for c in normalized_sentences["sentence-2"].charges],
        )
        first_component_charge = normalized_sentences["sentence-1"].charges[0]
        self.assertIs(first_component_charge, normalized_aggregate.charges[1])
        self.assertIn(normalized_aggregate, first_component_charge.sentences)

    def test_get_normalized_sentences_aggregate_of_missing_sentence(self) -> None:
        aggregate = self._new_sentence(3)
        charge = self._new_charge(3)
        aggregate.charges = [charge]
        charge.sentences = [aggregate]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[aggregate],
        )
        delegate = FakeDelegateWithAggregateSentences({"sentence-3": ["sentence-1"]})

        with self.assertRaisesRegex(
            ValueError,
            r"aggregates the sentence with external ID \[sentence-1\], but the "
            r"person has no sentence with that external ID",
        ):
            self._get_normalized_sentences_for_person(person, delegate)

    def test_get_normalized_sentences_aggregate_of_itself(self) -> None:
        aggregate = self._new_sentence(3)
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[aggregate],
        )
        delegate = FakeDelegateWithAggregateSentences({"sentence-3": ["sentence-3"]})

        with self.assertRaisesRegex(
            ValueError, "lists itself as one of the sentences it aggregates"
        ):
            self._get_normalized_sentences_for_person(person, delegate)

    def test_get_normalized_sentences_length_term_units_pass_through(self) -> None:
        sentence = self._new_sentence(1)
        sentence.sentence_lengths = [
            StateSentenceLength(
                state_code=self.state_code_value,
                sentence_length_id=111,
                length_update_datetime=self.start_dt,
                sentence_length_days_min=912,
                min_term_years=2,
                min_term_months=6,
                min_term_days=0,
                max_term_years=5,
                max_term_months=0,
                max_term_days=0,
                sentence_length_metadata='{"key": "value"}',
                sentence=sentence,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, self.delegate
        )[0]
        length = normalized_sentence.sentence_lengths[0]
        assert length.min_term_years == 2
        assert length.min_term_months == 6
        assert length.min_term_days == 0
        assert length.max_term_years == 5
        assert length.max_term_months == 0
        assert length.max_term_days == 0
        assert length.sentence_length_metadata == '{"key": "value"}'

    def test_get_normalized_sentences_length_days_derived_from_term_units(self) -> None:
        sentence = self._new_sentence(1)
        sentence.sentence_lengths = [
            StateSentenceLength(
                state_code=self.state_code_value,
                sentence_length_id=111,
                length_update_datetime=self.start_dt,
                min_term_years=2,
                min_term_months=6,
                max_term_years=5,
                sentence=sentence,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, self.delegate
        )[0]
        length = normalized_sentence.sentence_lengths[0]
        # 2y 6m -> int(2 * 365.25) + 6 * 30; 5y -> int(5 * 365.25)
        assert length.sentence_length_days_min == 910
        assert length.sentence_length_days_max == 1826
        assert length.min_term_years == 2
        assert length.min_term_months == 6
        assert length.min_term_days is None

    def test_get_normalized_sentences_length_state_day_count_kept_over_term_units(
        self,
    ) -> None:
        sentence = self._new_sentence(1)
        sentence.sentence_lengths = [
            StateSentenceLength(
                state_code=self.state_code_value,
                sentence_length_id=111,
                length_update_datetime=self.start_dt,
                sentence_length_days_min=900,
                min_term_years=2,
                min_term_months=6,
                max_term_years=5,
                sentence=sentence,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, self.delegate
        )[0]
        length = normalized_sentence.sentence_lengths[0]
        assert length.sentence_length_days_min == 900
        assert length.sentence_length_days_max == 1826

    def test_get_normalized_sentences_length_reversed_terms_swapped_as_wholes(
        self,
    ) -> None:
        sentence = self._new_sentence(1)
        sentence.sentence_lengths = [
            StateSentenceLength(
                state_code=self.state_code_value,
                sentence_length_id=111,
                length_update_datetime=self.start_dt,
                min_term_years=5,
                max_term_years=2,
                max_term_months=6,
                sentence=sentence,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, self.delegate
        )[0]
        length = normalized_sentence.sentence_lengths[0]
        assert (
            length.min_term_years,
            length.min_term_months,
            length.min_term_days,
        ) == (2, 6, None)
        assert (
            length.max_term_years,
            length.max_term_months,
            length.max_term_days,
        ) == (5, None, None)
        assert length.sentence_length_days_min == 910
        assert length.sentence_length_days_max == 1826

    def test_get_normalized_sentences_length_reversed_day_columns_swapped_with_terms(
        self,
    ) -> None:
        sentence = self._new_sentence(1)
        sentence.sentence_lengths = [
            StateSentenceLength(
                state_code=self.state_code_value,
                sentence_length_id=111,
                length_update_datetime=self.start_dt,
                sentence_length_days_min=1826,
                sentence_length_days_max=910,
                min_term_years=5,
                max_term_years=2,
                max_term_months=6,
                sentence=sentence,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, self.delegate
        )[0]
        length = normalized_sentence.sentence_lengths[0]
        assert length.sentence_length_days_min == 910
        assert length.sentence_length_days_max == 1826
        assert (length.min_term_years, length.min_term_months) == (2, 6)
        assert (length.max_term_years, length.max_term_months) == (5, None)

    def test_get_normalized_sentences_length_empty_projected_fields(self) -> None:
        sentence = self._new_sentence(1)
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                sentence_status_snapshot_id=1,
                status=StateSentenceStatus.SERVING,
                status_update_datetime=self.start_dt,
                sentence=sentence,
            )
        ]
        sentence.sentence_lengths = [
            StateSentenceLength(
                state_code=self.state_code_value,
                sentence_length_id=111,
                length_update_datetime=self.start_dt,
                sentence_length_days_min=42,
                sentence=sentence,
            ),
            StateSentenceLength(
                state_code=self.state_code_value,
                sentence_length_id=222,
                length_update_datetime=self.start_dt + datetime.timedelta(days=10),
                sentence_length_days_min=49,
                sentence=sentence,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, self.delegate
        )[0]
        normalized_lengths = sorted(
            normalized_sentence.sentence_lengths, key=lambda s: s.partition_key
        )
        assert len(normalized_lengths) == 2
        first, second = normalized_lengths
        assert first.sequence_num == 1
        assert first.sentence_length_days_min == 42
        assert second.sequence_num == 2
        assert second.sentence_length_days_min == 49

        # Now test we can infer completion dates.
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatInfersProjectedDatesFromLengthDays()
        )[0]
        normalized_lengths = sorted(
            normalized_sentence.sentence_lengths, key=lambda s: s.partition_key
        )
        assert len(normalized_lengths) == 2
        first, second = normalized_lengths
        assert first.sequence_num == 1
        assert first.sentence_length_days_min == 42
        expected_min = self.start_date + datetime.timedelta(days=42)
        assert first.projected_completion_date_min_external == expected_min
        assert not first.projected_completion_date_max_external

        assert second.sequence_num == 2
        assert second.sentence_length_days_min == 49
        expected_max = self.start_date + datetime.timedelta(days=49)
        assert second.projected_completion_date_min_external == expected_max
        assert not second.projected_completion_date_max_external

    def test_get_normalized_sentences_length_inconsistent_projected_fields(
        self,
    ) -> None:
        sentence = self._new_sentence(1)
        sentence.sentence_lengths = [
            StateSentenceLength(
                state_code=self.state_code_value,
                sentence_length_id=111,
                length_update_datetime=self.start_dt,
                # These are intended to be backwards
                sentence_length_days_max=142,
                sentence_length_days_min=149,
                # These are intended to be backwards
                projected_completion_date_max_external=self.start_date
                + datetime.timedelta(days=142),
                projected_completion_date_min_external=self.start_date
                + datetime.timedelta(days=149),
            ),
            StateSentenceLength(
                state_code=self.state_code_value,
                sentence_length_id=222,
                length_update_datetime=self.start_dt + datetime.timedelta(days=10),
                # These are intended to not be backwards
                sentence_length_days_max=115,
                sentence_length_days_min=100,
                # These are intended to not be backwards
                projected_completion_date_max_external=self.start_date
                + datetime.timedelta(days=115),
                projected_completion_date_min_external=self.start_date
                + datetime.timedelta(days=100),
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, self.delegate
        )[0]
        normalized_lengths = sorted(
            normalized_sentence.sentence_lengths, key=lambda s: s.partition_key
        )
        assert len(normalized_lengths) == 2
        first, second = normalized_lengths
        assert first.sequence_num == 1
        assert first.sentence_length_days_min == 142
        assert (
            first.projected_completion_date_min_external
            == self.start_date + datetime.timedelta(days=142)
        )
        assert first.sentence_length_days_max == 149
        assert (
            first.projected_completion_date_max_external
            == self.start_date + datetime.timedelta(days=149)
        )
        assert second.sequence_num == 2
        assert second.sentence_length_days_min == 100
        assert (
            second.projected_completion_date_min_external
            == self.start_date + datetime.timedelta(days=100)
        )
        assert second.sentence_length_days_max == 115
        assert (
            second.projected_completion_date_max_external
            == self.start_date + datetime.timedelta(days=115)
        )

    def test_get_normalized_sentences_override_projected_dates_does_nothing_with_no_serving_status(
        self,
    ) -> None:
        """Calculating sentence length from initial serving means we must have a SERVING status."""
        sentence = self._new_sentence(1)
        sentence.sentence_lengths = [
            StateSentenceLength(
                state_code=self.state_code_value,
                sentence_length_id=111,
                length_update_datetime=self.start_dt,
                sentence_length_days_max=142,
                sentence_length_days_min=None,
                projected_completion_date_max_external=None,
                projected_completion_date_min_external=None,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, self.delegate
        )[0]
        length = normalized_sentence.sentence_lengths[0]
        assert length.sentence_length_days_max == 142
        assert not length.projected_completion_date_min_external
        assert not length.projected_completion_date_max_external

    def test_get_normalized_sentences_length_inconsistent_projected_fields_w_override(
        self,
    ) -> None:
        sentence = self._new_sentence(1)
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                sentence_status_snapshot_id=1,
                status=StateSentenceStatus.SERVING,
                status_update_datetime=self.start_dt,
                sentence=sentence,
            )
        ]
        sentence.sentence_lengths = [
            StateSentenceLength(
                state_code=self.state_code_value,
                sentence_length_id=111,
                length_update_datetime=self.start_dt,
                # These are intended to be backwards
                sentence_length_days_max=142,
                sentence_length_days_min=149,
                # One is missing, but these will be ignored
                projected_completion_date_max_external=None,
                projected_completion_date_min_external=self.start_date
                + datetime.timedelta(days=149),
            ),
            StateSentenceLength(
                state_code=self.state_code_value,
                sentence_length_id=222,
                length_update_datetime=self.start_dt + datetime.timedelta(days=10),
                # These are intended to not be backwards
                sentence_length_days_max=115,
                sentence_length_days_min=100,
                # These are intended to not be backwards
                projected_completion_date_max_external=self.start_date
                + datetime.timedelta(days=115),
                projected_completion_date_min_external=self.start_date
                + datetime.timedelta(days=100),
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatInfersProjectedDatesFromLengthDays()
        )[0]
        normalized_lengths = sorted(
            normalized_sentence.sentence_lengths, key=lambda s: s.partition_key
        )
        assert len(normalized_lengths) == 2
        first, second = normalized_lengths
        assert first.sequence_num == 1
        assert first.sentence_length_days_min == 142
        assert first.sentence_length_days_max == 149
        expected_proj_min = self.start_date + datetime.timedelta(days=142)
        expected_proj_max = self.start_date + datetime.timedelta(days=149)
        assert first.projected_completion_date_min_external == expected_proj_min
        assert first.projected_completion_date_max_external == expected_proj_max

        assert second.sequence_num == 2
        assert second.sentence_length_days_min == 100
        assert second.sentence_length_days_max == 115
        expected_proj_min = self.start_date + datetime.timedelta(days=100)
        expected_proj_max = self.start_date + datetime.timedelta(days=115)
        assert second.projected_completion_date_min_external == expected_proj_min
        assert second.projected_completion_date_max_external == expected_proj_max

    def test_get_normalized_sentence_groups_no_lengths(self) -> None:
        """Tests that all sentence group properties are persisted in normalization."""
        sentence_groups = [self._new_sentence_group(i) for i in range(5)]
        normalized_groups = get_normalized_sentence_groups(sentence_groups)
        for i in range(5):
            group = sentence_groups[i]
            normalized_group = normalized_groups[i]
            assert group.external_id == normalized_group.external_id
            assert group.sentence_group_id == normalized_group.sentence_group_id
            assert group.state_code == normalized_group.state_code

    def test_get_normalized_sentence_groups_length_empty_projected_fields(self) -> None:
        group = self._new_sentence_group(1)
        group.sentence_group_lengths = [
            StateSentenceGroupLength(
                state_code=self.state_code_value,
                sentence_group_length_id=111,
                group_update_datetime=self.start_dt,
                parole_eligibility_date_external=self.start_date
                + datetime.timedelta(days=100),
            ),
            StateSentenceGroupLength(
                state_code=self.state_code_value,
                sentence_group_length_id=222,
                group_update_datetime=self.start_dt + datetime.timedelta(days=10),
                parole_eligibility_date_external=self.start_date
                + datetime.timedelta(days=90),
            ),
        ]
        normalized_group = get_normalized_sentence_groups([group])[0]
        normalized_lengths = sorted(
            normalized_group.sentence_group_lengths, key=lambda s: s.partition_key
        )
        assert len(normalized_lengths) == 2
        first, second = normalized_lengths
        assert first.sequence_num == 1
        assert first.sentence_group_length_id == 111
        assert (
            first.parole_eligibility_date_external
            == self.start_date + datetime.timedelta(100)
        )
        assert second.sequence_num == 2
        assert second.sentence_group_length_id == 222
        assert (
            second.parole_eligibility_date_external
            == self.start_date + datetime.timedelta(90)
        )

    def test_get_normalized_sentence_groups_length_inconsistent_projected_fields(
        self,
    ) -> None:
        group = self._new_sentence_group(1)
        group.sentence_group_lengths = [
            StateSentenceGroupLength(
                state_code=self.state_code_value,
                sentence_group_length_id=111,
                group_update_datetime=self.start_dt,
                parole_eligibility_date_external=self.start_date
                + datetime.timedelta(days=100),
                # Intended to be more than the max value
                projected_full_term_release_date_min_external=self.start_date
                + datetime.timedelta(days=200),
                projected_full_term_release_date_max_external=self.start_date
                + datetime.timedelta(days=190),
            ),
            StateSentenceGroupLength(
                state_code=self.state_code_value,
                sentence_group_length_id=222,
                group_update_datetime=self.start_dt + datetime.timedelta(days=10),
                parole_eligibility_date_external=self.start_date
                + datetime.timedelta(days=90),
                # Intended to be less than the max value
                projected_full_term_release_date_min_external=self.start_date
                + datetime.timedelta(days=180),
                projected_full_term_release_date_max_external=self.start_date
                + datetime.timedelta(days=190),
            ),
        ]

        normalized_group = get_normalized_sentence_groups([group])[0]
        normalized_lengths = sorted(
            normalized_group.sentence_group_lengths, key=lambda s: s.partition_key
        )
        assert len(normalized_lengths) == 2
        first, second = normalized_lengths
        assert first.sequence_num == 1
        assert first.sentence_group_length_id == 111
        assert (
            first.parole_eligibility_date_external
            == self.start_date + datetime.timedelta(100)
        )
        assert (
            first.projected_full_term_release_date_min_external
            == self.start_date + datetime.timedelta(190)
        )
        assert (
            first.projected_full_term_release_date_max_external
            == self.start_date + datetime.timedelta(200)
        )
        assert second.sequence_num == 2
        assert second.sentence_group_length_id == 222
        assert (
            second.parole_eligibility_date_external
            == self.start_date + datetime.timedelta(90)
        )
        assert (
            second.projected_full_term_release_date_min_external
            == self.start_date + datetime.timedelta(180)
        )
        assert (
            second.projected_full_term_release_date_max_external
            == self.start_date + datetime.timedelta(190)
        )

    def test_normalize_sentences_serving_and_completed_status(self) -> None:
        sentence = self._new_sentence(1)
        second_dt = self.start_dt + datetime.timedelta(days=90)
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=1,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=second_dt,
                status=StateSentenceStatus.COMPLETED,
                sentence_status_snapshot_id=2,
            ),
        ]

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, self.delegate
        )[0]
        expected_normalized_status_snapshots = [
            NormalizedStateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status_end_datetime=second_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=9062572995916971789,
                sequence_num=1,
            ),
            NormalizedStateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=second_dt,
                status_end_datetime=None,
                status=StateSentenceStatus.COMPLETED,
                sentence_status_snapshot_id=9016435069908919358,
                sequence_num=2,
            ),
        ]
        for snapshot in normalized_sentence.sentence_status_snapshots:
            snapshot.sentence = None
        assert (
            normalized_sentence.sentence_status_snapshots
            == expected_normalized_status_snapshots
        )

    def test_normalize_sentences_only_serving_status(self) -> None:
        sentence = self._new_sentence(1)
        second_dt = self.start_dt + datetime.timedelta(days=90)
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=1,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=second_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=2,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, self.delegate
        )[0]
        expected_normalized_status_snapshots = [
            NormalizedStateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status_end_datetime=second_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=9062572995916971789,
                sequence_num=1,
            ),
            NormalizedStateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=second_dt,
                status_end_datetime=None,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=9016435069908919358,
                sequence_num=2,
            ),
        ]
        for snapshot in normalized_sentence.sentence_status_snapshots:
            snapshot.sentence = None
        assert (
            normalized_sentence.sentence_status_snapshots
            == expected_normalized_status_snapshots
        )

    def test_normalize_sentences_early_terminating_statuses(self) -> None:
        sentence = self._new_sentence(1)
        second_dt = self.start_dt + datetime.timedelta(days=90)
        third_dt = second_dt + datetime.timedelta(days=90)
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=1,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=second_dt,
                status=StateSentenceStatus.COMPLETED,
                sentence_status_snapshot_id=2,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=third_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=3,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatCorrectsCompleted()
        )[0]
        expected_normalized_status_snapshots = [
            NormalizedStateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status_end_datetime=second_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=9062572995916971789,
                sequence_num=1,
            ),
            NormalizedStateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=second_dt,
                status_end_datetime=third_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=9016435069908919358,
                sequence_num=2,
            ),
            NormalizedStateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=third_dt,
                status_end_datetime=None,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=9014489572768718354,
                sequence_num=3,
            ),
        ]
        for snapshot in normalized_sentence.sentence_status_snapshots:
            snapshot.sentence = None
        assert (
            normalized_sentence.sentence_status_snapshots
            == expected_normalized_status_snapshots
        )

        # Early non-DEATH terminating statuses should raise with default delegate
        sentence = self._new_sentence(1)
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=1,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=second_dt,
                status=StateSentenceStatus.VACATED,
                sentence_status_snapshot_id=2,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=third_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=3,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
            external_ids=[
                state_entities.StatePersonExternalId(
                    state_code=self.state_code_value,
                    external_id="person_external_id_1",
                    id_type="US_XX_ID_TYPE",
                )
            ],
        )
        with self.assertRaisesRegex(
            ValueError,
            re.escape("Found [VACATED] status that is not the final status."),
        ):
            _ = self._get_normalized_sentences_for_person(person, self.delegate)

        # Early non-DEATH terminating statuses should be corrected to SERVING
        # when delegate opts in via correct_early_terminating_statuses
        sentence = self._new_sentence(1)
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=1,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=second_dt,
                status=StateSentenceStatus.VACATED,
                sentence_status_snapshot_id=2,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=third_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=3,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
            external_ids=[
                state_entities.StatePersonExternalId(
                    state_code=self.state_code_value,
                    external_id="person_external_id_1",
                    id_type="US_XX_ID_TYPE",
                )
            ],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatCorrectsTerminating()
        )[0]
        for snapshot in normalized_sentence.sentence_status_snapshots:
            snapshot.sentence = None
        assert (
            normalized_sentence.sentence_status_snapshots[1].status
            == StateSentenceStatus.SERVING
        )

        # Early DEATH status should still raise an error
        sentence = self._new_sentence(1)
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=1,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=second_dt,
                status=StateSentenceStatus.DEATH,
                sentence_status_snapshot_id=2,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=third_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=3,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
            external_ids=[
                state_entities.StatePersonExternalId(
                    state_code=self.state_code_value,
                    external_id="person_external_id_1",
                    id_type="US_XX_ID_TYPE",
                )
            ],
        )
        with self.assertRaisesRegex(
            ValueError,
            re.escape("Found [DEATH] status that is not the final status."),
        ):
            _ = self._get_normalized_sentences_for_person(person, self.delegate)

    def test_normalize_sentences_statuses_on_same_day(self) -> None:
        """
        Inspired by US_MO, tests having multiple statuses on the same day
        with increasing but not contiguous sequence_num
        """
        sentence = self._new_sentence(1)
        second_dt = self.start_dt + datetime.timedelta(days=90)
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=1,
                sequence_num=4,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=datetime.datetime(2022, 1, 1, 14, 30),
                status=StateSentenceStatus.INTERNAL_UNKNOWN,
                sentence_status_snapshot_id=7,
                sequence_num=7,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=datetime.datetime(2022, 1, 1, 17, 30),
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=8,
                sequence_num=8,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=second_dt,
                status=StateSentenceStatus.COMPLETED,
                sentence_status_snapshot_id=11,
                sequence_num=11,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, self.delegate
        )[0]
        expected_normalized_status_snapshots = [
            NormalizedStateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status_end_datetime=datetime.datetime(2022, 1, 1, 14, 30),
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=9063267154884190927,
                sequence_num=1,
            ),
            NormalizedStateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=datetime.datetime(2022, 1, 1, 14, 30),
                status_end_datetime=datetime.datetime(2022, 1, 1, 17, 30),
                status=StateSentenceStatus.INTERNAL_UNKNOWN,
                sentence_status_snapshot_id=9030057592676408596,
                sequence_num=2,
            ),
            NormalizedStateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=datetime.datetime(2022, 1, 1, 17, 30),
                status_end_datetime=second_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=9042425316723517513,
                sequence_num=3,
            ),
            NormalizedStateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=second_dt,
                status_end_datetime=None,
                status=StateSentenceStatus.COMPLETED,
                sentence_status_snapshot_id=9012613784097560816,
                sequence_num=4,
            ),
        ]
        for snapshot in normalized_sentence.sentence_status_snapshots:
            snapshot.sentence = None
        assert (
            normalized_sentence.sentence_status_snapshots
            == expected_normalized_status_snapshots
        )

    def test_current_start_date_no_serving_data(self) -> None:
        """
        Tests that current_start_date is None when there are
        no serving statuses and no current_state_provided_start_date
        """
        # No current_state_provided_start_date
        sentence = self._new_sentence(1)
        the_future = self.start_dt + datetime.timedelta(days=300)
        # Our earliest ingested status is a COMPLETED one,
        # this is very common as many sentences have completed before
        # our data-sharing agreements with states ever begin.
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=the_future,
                status=StateSentenceStatus.COMPLETED,
                sentence_status_snapshot_id=1,
                sequence_num=1,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, self.delegate
        )[0]
        assert not normalized_sentence.current_start_date

        # Make sure we don't break the pipeline if snapshots have not been ingested yet
        sentence.sentence_status_snapshots = []
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, self.delegate
        )[0]
        assert not normalized_sentence.current_start_date

    def test_current_start_date_raises_no_serving_data(self) -> None:
        """
        Tests that we fail when current_state_provided_start_date is provided
        but there are no serving statuses.
        """
        sentence = self._new_sentence(1)
        sentence.current_state_provided_start_date = self.start_date
        the_future = self.start_dt + datetime.timedelta(days=300)
        # Our earliest ingested status is a COMPLETED one,
        # this is very common as many sentences have completed before
        # our data-sharing agreements with states ever begin.
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=the_future,
                status=StateSentenceStatus.COMPLETED,
                sentence_status_snapshot_id=1,
                sequence_num=1,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
            external_ids=[
                state_entities.StatePersonExternalId(
                    state_code=self.state_code_value,
                    external_id="person_external_id_1",
                    id_type="US_XX_ID_TYPE",
                )
            ],
        )
        with self.assertRaisesRegex(
            ValueError,
            re.escape(
                "Sentence has a current_state_provided_start_date that does not align "
                "with the NormalizedStateSentenceStatusSnapshot values. The earliest serving status date "
                "is None and the current_state_provided_start_date is 2022-01-01. "
                "Sentence: StateSentence(external_id='sentence-1', sentence_id=1). "
                "Person: StatePerson(person_id=None, external_ids=["
                "StatePersonExternalId(external_id='person_external_id_1', "
                "id_type='US_XX_ID_TYPE', person_external_id_id=None)])"
            ),
        ):
            self._get_normalized_sentences_for_person(person, self.delegate)

        # We break in this case as well. If snapshots have not been ingested yet we can comment out
        # current_state_provided_start_date of the ingest mapping until statuses are ready
        sentence.sentence_status_snapshots = []
        with self.assertRaisesRegex(
            ValueError,
            re.escape(
                "Sentence has a current_state_provided_start_date that does not align "
                "with the NormalizedStateSentenceStatusSnapshot values. The earliest serving status date "
                "is None and the current_state_provided_start_date is 2022-01-01. "
                "Sentence: StateSentence(external_id='sentence-1', sentence_id=1). "
                "Person: StatePerson(person_id=None, external_ids=["
                "StatePersonExternalId(external_id='person_external_id_1', "
                "id_type='US_XX_ID_TYPE', person_external_id_id=None)])"
            ),
        ):
            self._get_normalized_sentences_for_person(person, self.delegate)

    def test_current_start_date_aligned_serving_data(self) -> None:
        """
        Tests that current_start_date is set when there are
        both serving statuses and a provided current_state_provided_start_date
        """
        sentence = self._new_sentence(1)
        sentence.current_state_provided_start_date = self.start_date
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=1,
                sequence_num=1,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt + datetime.timedelta(days=45),
                status=StateSentenceStatus.AMENDED,
                sentence_status_snapshot_id=2,
                sequence_num=2,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, self.delegate
        )[0]
        assert normalized_sentence.current_start_date == self.start_date

    def test_current_start_date_fails_misaligned_serving_data(self) -> None:
        """
        Tests that we fail when our earliest serving statuse does not match the
        provided current_state_provided_start_date and the delegate doesn't correct it.
        """
        sentence = self._new_sentence(1)
        # For example: The provided start date now aligns with the second status.
        sentence.current_state_provided_start_date = (
            self.start_dt + datetime.timedelta(days=45)
        ).date()
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=1,
                sequence_num=1,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt + datetime.timedelta(days=45),
                status=StateSentenceStatus.AMENDED,
                sentence_status_snapshot_id=2,
                sequence_num=2,
            ),
        ]
        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
            external_ids=[
                state_entities.StatePersonExternalId(
                    state_code=self.state_code_value,
                    external_id="person_external_id_1",
                    id_type="US_XX_ID_TYPE",
                )
            ],
        )
        with self.assertRaisesRegex(
            ValueError,
            re.escape(
                "Sentence has a current_state_provided_start_date that does not align "
                "with the NormalizedStateSentenceStatusSnapshot values. The earliest serving status date "
                "is 2022-01-01 and the current_state_provided_start_date is 2022-02-15. "
                "Sentence: StateSentence(external_id='sentence-1', sentence_id=1). "
                "Person: StatePerson(person_id=None, external_ids=["
                "StatePersonExternalId(external_id='person_external_id_1', "
                "id_type='US_XX_ID_TYPE', person_external_id_id=None)])"
            ),
        ):
            self._get_normalized_sentences_for_person(person, self.delegate)

    def test_imposed_pending_serving_valid(self) -> None:
        parent_one_sentence = self._new_sentence(1)
        parent_two_sentence = self._new_sentence(2)
        child_sentence = self._new_sentence(3)
        child_sentence.parent_sentence_external_id_array = (
            PARENT_SENTENCE_EXTERNAL_ID_SEPARATOR.join(
                [parent_one_sentence.external_id, parent_two_sentence.external_id]
            )
        )

        parent_one_ends_on = self.start_dt + datetime.timedelta(days=90)
        parent_two_ends_on = self.start_dt + datetime.timedelta(days=180)

        parent_one_sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status=StateSentenceStatus.SERVING,
                sentence=parent_one_sentence,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status=StateSentenceStatus.COMPLETED,
                status_update_datetime=parent_one_ends_on,
                sentence=parent_one_sentence,
            ),
        ]
        parent_two_sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status=StateSentenceStatus.SERVING,
                sentence=parent_two_sentence,
            ),
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status=StateSentenceStatus.COMPLETED,
                status_update_datetime=parent_two_ends_on,
                sentence=parent_two_sentence,
            ),
        ]
        child_sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status=StateSentenceStatus.SERVING,
                sentence=child_sentence,
            ),
        ]

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[parent_one_sentence, parent_two_sentence, child_sentence],
        )
        normalized_sentences = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatCorrectsImposedPendingServingStatuses()
        )
        normalized_child_sentence = [
            s for s in normalized_sentences if s.external_id == "sentence-3"
        ][0]
        assert normalized_child_sentence.current_start_date == parent_two_ends_on.date()

        # Make a copy so that we can compare expected output
        normalized_copy = copy.copy(normalized_child_sentence)
        normalized_copy.sentence_status_snapshots = [
            NormalizedStateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status_end_datetime=parent_two_ends_on,
                status=StateSentenceStatus.IMPOSED_PENDING_SERVING,
                status_raw_text=None,
                sentence=normalized_copy,
                sentence_status_snapshot_id=9022466683579038142,
                sequence_num=1,
            ),
            NormalizedStateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=parent_two_ends_on,
                status_end_datetime=None,
                status=StateSentenceStatus.SERVING,
                status_raw_text="Created during normalization from parent sentences' final terminating statuses",
                sentence=normalized_copy,
                sentence_status_snapshot_id=9014303076568968154,
                sequence_num=2,
            ),
        ]
        assert (
            normalized_child_sentence.sentence_status_snapshots
            == normalized_copy.sentence_status_snapshots
        )

    def test_infer_imposed_pending_serving_no_start_date(self) -> None:
        """When current_state_provided_start_date is null, we create
        IMPOSED_PENDING_SERVING from imposed_date with no subsequent SERVING."""
        sentence = self._new_sentence(1)
        sentence.imposed_date = self.start_date
        # No current_state_provided_start_date, no status snapshots
        sentence.sentence_status_snapshots = []

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatInfersImposedPendingServingFromImposedDate()
        )[0]

        snapshots = normalized_sentence.sentence_status_snapshots
        assert len(snapshots) == 1
        assert snapshots[0].status == StateSentenceStatus.IMPOSED_PENDING_SERVING
        assert snapshots[0].status_update_datetime == self.start_dt
        assert snapshots[0].status_end_datetime is None
        assert (
            snapshots[0].status_raw_text
            == "Created during normalization from imposed_date"
        )

    def test_infer_imposed_pending_serving_with_start_date(self) -> None:
        """When imposed_date < current_state_provided_start_date, we get
        IMPOSED_PENDING_SERVING from imposed_date, then SERVING from start_date."""
        sentence = self._new_sentence(1)
        sentence.imposed_date = self.start_date
        effective_date = self.start_date + datetime.timedelta(days=60)
        sentence.current_state_provided_start_date = effective_date

        # No ingested status snapshots — normalization creates both
        sentence.sentence_status_snapshots = []

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatInfersImposedPendingServingFromImposedDate()
        )[0]

        snapshots = normalized_sentence.sentence_status_snapshots
        assert len(snapshots) == 2
        # First: IMPOSED_PENDING_SERVING from imposed_date to effective_date
        assert snapshots[0].status == StateSentenceStatus.IMPOSED_PENDING_SERVING
        assert snapshots[0].status_update_datetime == self.start_dt
        assert snapshots[0].status_end_datetime == as_datetime(effective_date)
        # Second: SERVING from effective_date
        assert snapshots[1].status == StateSentenceStatus.SERVING
        assert snapshots[1].status_update_datetime == as_datetime(effective_date)
        assert snapshots[1].status_end_datetime is None

    def test_infer_imposed_pending_serving_same_date_no_gap(self) -> None:
        """When imposed_date == current_state_provided_start_date, no
        IMPOSED_PENDING_SERVING is created (no gap)."""
        sentence = self._new_sentence(1)
        sentence.imposed_date = self.start_date
        sentence.current_state_provided_start_date = self.start_date
        sentence.sentence_status_snapshots = []

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatInfersImposedPendingServingFromImposedDate()
        )[0]

        snapshots = normalized_sentence.sentence_status_snapshots
        assert len(snapshots) == 1
        # Only SERVING, no IMPOSED_PENDING_SERVING
        assert snapshots[0].status == StateSentenceStatus.SERVING
        assert snapshots[0].status_update_datetime == self.start_dt

    def test_infer_imposed_pending_serving_with_completed(self) -> None:
        """When a sentence has a COMPLETED snapshot and no start_date,
        we get IMPOSED_PENDING_SERVING from imposed_date then COMPLETED."""
        sentence = self._new_sentence(1)
        sentence.imposed_date = self.start_date
        completed_dt = self.start_dt + datetime.timedelta(days=365)
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=completed_dt,
                status=StateSentenceStatus.COMPLETED,
                sentence_status_snapshot_id=1,
                sequence_num=1,
            ),
        ]

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatInfersImposedPendingServingFromImposedDate()
        )[0]

        snapshots = normalized_sentence.sentence_status_snapshots
        assert len(snapshots) == 2
        assert snapshots[0].status == StateSentenceStatus.IMPOSED_PENDING_SERVING
        assert snapshots[0].status_update_datetime == self.start_dt
        assert snapshots[0].status_end_datetime == completed_dt
        assert snapshots[1].status == StateSentenceStatus.COMPLETED
        assert snapshots[1].status_update_datetime == completed_dt
        assert snapshots[1].status_end_datetime is None

    def test_infer_imposed_pending_serving_with_start_date_and_completed(self) -> None:
        """Full lifecycle: imposed_date → IMPOSED_PENDING_SERVING →
        effective_date → SERVING → completed_date → COMPLETED."""
        sentence = self._new_sentence(1)
        sentence.imposed_date = self.start_date
        effective_date = self.start_date + datetime.timedelta(days=60)
        sentence.current_state_provided_start_date = effective_date
        completed_dt = self.start_dt + datetime.timedelta(days=365)
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=completed_dt,
                status=StateSentenceStatus.COMPLETED,
                sentence_status_snapshot_id=1,
                sequence_num=1,
            ),
        ]

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatInfersImposedPendingServingFromImposedDate()
        )[0]

        snapshots = normalized_sentence.sentence_status_snapshots
        assert len(snapshots) == 3
        assert snapshots[0].status == StateSentenceStatus.IMPOSED_PENDING_SERVING
        assert snapshots[0].status_update_datetime == self.start_dt
        assert snapshots[0].status_end_datetime == as_datetime(effective_date)
        assert snapshots[1].status == StateSentenceStatus.SERVING
        assert snapshots[1].status_update_datetime == as_datetime(effective_date)
        assert snapshots[1].status_end_datetime == completed_dt
        assert snapshots[2].status == StateSentenceStatus.COMPLETED
        assert snapshots[2].status_update_datetime == completed_dt
        assert snapshots[2].status_end_datetime is None

    def test_infer_imposed_pending_serving_skipped_when_completed_before_imposed(
        self,
    ) -> None:
        """When a sentence has a COMPLETED status at or before the imposed_date
        (bad data), we skip creating IMPOSED_PENDING_SERVING to avoid placing
        a non-terminating status after a terminating one."""
        sentence = self._new_sentence(1)
        completed_date = self.start_date - datetime.timedelta(days=30)
        completed_dt = as_datetime(completed_date)
        sentence.imposed_date = self.start_date
        # No start date
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=completed_dt,
                status=StateSentenceStatus.COMPLETED,
                sentence_status_snapshot_id=1,
                sequence_num=1,
            ),
        ]

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatInfersImposedPendingServingFromImposedDate()
        )[0]

        snapshots = normalized_sentence.sentence_status_snapshots
        # Only the original COMPLETED, no IMPOSED_PENDING_SERVING added
        assert len(snapshots) == 1
        assert snapshots[0].status == StateSentenceStatus.COMPLETED
        assert snapshots[0].status_update_datetime == completed_dt

    def test_infer_imposed_pending_serving_skipped_when_serving_before_imposed(
        self,
    ) -> None:
        """When a sentence is already SERVING at or before the imposed_date and
        has no start date, we skip creating IMPOSED_PENDING_SERVING so the queued
        status does not follow SERVING and stay open."""
        sentence = self._new_sentence(1)
        serving_dt = self.start_dt - datetime.timedelta(days=4)
        sentence.imposed_date = self.start_date
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=serving_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=1,
                sequence_num=1,
            ),
        ]

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatInfersImposedPendingServingFromImposedDate()
        )[0]

        snapshots = normalized_sentence.sentence_status_snapshots
        assert len(snapshots) == 1
        assert snapshots[0].status == StateSentenceStatus.SERVING
        assert snapshots[0].status_update_datetime == serving_dt
        assert snapshots[0].status_end_datetime is None

    def test_infer_imposed_pending_serving_skipped_when_serving_on_imposed_date(
        self,
    ) -> None:
        """When a sentence is SERVING from the imposed_date itself and has no start
        date, there is no gap to fill, so no IMPOSED_PENDING_SERVING is created."""
        sentence = self._new_sentence(1)
        sentence.imposed_date = self.start_date
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=self.start_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=1,
                sequence_num=1,
            ),
        ]

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatInfersImposedPendingServingFromImposedDate()
        )[0]

        snapshots = normalized_sentence.sentence_status_snapshots
        assert len(snapshots) == 1
        assert snapshots[0].status == StateSentenceStatus.SERVING
        assert snapshots[0].status_update_datetime == self.start_dt
        assert snapshots[0].status_end_datetime is None

    def test_infer_imposed_pending_serving_kept_when_serving_after_imposed(
        self,
    ) -> None:
        """When a sentence's ingested SERVING status comes after the imposed_date and
        it has no start date, we still create IMPOSED_PENDING_SERVING to cover the gap."""
        sentence = self._new_sentence(1)
        serving_dt = self.start_dt + datetime.timedelta(days=60)
        sentence.imposed_date = self.start_date
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=serving_dt,
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=1,
                sequence_num=1,
            ),
        ]

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatInfersImposedPendingServingFromImposedDate()
        )[0]

        snapshots = normalized_sentence.sentence_status_snapshots
        assert len(snapshots) == 2
        assert snapshots[0].status == StateSentenceStatus.IMPOSED_PENDING_SERVING
        assert snapshots[0].status_update_datetime == self.start_dt
        assert snapshots[0].status_end_datetime == serving_dt
        assert snapshots[1].status == StateSentenceStatus.SERVING
        assert snapshots[1].status_update_datetime == serving_dt
        assert snapshots[1].status_end_datetime is None

    def test_close_serving_period_injects_completed_when_projected_date_passed(
        self,
    ) -> None:
        """When the delegate enables past-date hygiene and the latest
        projected_completion_date_max_external is in the past, the
        framework injects a synthetic COMPLETED at the projected date."""
        sentence = self._new_sentence(1)
        sentence.imposed_date = datetime.date(2020, 1, 1)
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=as_datetime(datetime.date(2020, 1, 1)),
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=1,
                sequence_num=1,
            ),
        ]
        passed_projected_date = datetime.date(2023, 6, 24)
        sentence.sentence_lengths = [
            StateSentenceLength(
                state_code=self.state_code_value,
                length_update_datetime=as_datetime(datetime.date(2020, 1, 1)),
                projected_completion_date_max_external=passed_projected_date,
                sentence_length_id=1,
            ),
        ]

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatClosesAtPassedProjectedDate()
        )[0]

        snapshots = sorted(
            normalized_sentence.sentence_status_snapshots,
            key=lambda s: s.status_update_datetime,
        )
        assert len(snapshots) == 2
        assert snapshots[-1].status == StateSentenceStatus.COMPLETED
        assert snapshots[-1].status_update_datetime == as_datetime(
            passed_projected_date
        )

    def test_close_serving_period_skipped_when_existing_snapshot_after_projected(
        self,
    ) -> None:
        """If the latest existing status snapshot is dated AFTER the
        projected date (e.g., person still serving past their formal
        end), past-date hygiene must NOT inject a synthetic COMPLETED —
        otherwise it would land non-final and crash validation."""
        sentence = self._new_sentence(1)
        sentence.imposed_date = datetime.date(2020, 1, 1)
        # SERVING dated AFTER the projected date.
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=as_datetime(datetime.date(2024, 1, 1)),
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=1,
                sequence_num=1,
            ),
        ]
        sentence.sentence_lengths = [
            StateSentenceLength(
                state_code=self.state_code_value,
                length_update_datetime=as_datetime(datetime.date(2020, 1, 1)),
                projected_completion_date_max_external=datetime.date(2023, 6, 24),
                sentence_length_id=1,
            ),
        ]

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatClosesAtPassedProjectedDate()
        )[0]

        snapshots = normalized_sentence.sentence_status_snapshots
        # No injection — sentence stays open. Only the original SERVING
        # remains.
        assert len(snapshots) == 1
        assert snapshots[0].status == StateSentenceStatus.SERVING

    def test_close_serving_period_skipped_when_existing_snapshot_at_projected_date(
        self,
    ) -> None:
        """Tie-on-date case: if an existing snapshot's datetime equals
        the projected date, the gate's strict-`>` requirement skips
        injection. Without that, the synthetic could sort non-last on a
        tie-break by sequence_num and crash validation."""
        sentence = self._new_sentence(1)
        sentence.imposed_date = datetime.date(2020, 1, 1)
        passed_projected_date = datetime.date(2023, 6, 24)
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=as_datetime(passed_projected_date),
                status=StateSentenceStatus.SERVING,
                sentence_status_snapshot_id=1,
                sequence_num=1,
            ),
        ]
        sentence.sentence_lengths = [
            StateSentenceLength(
                state_code=self.state_code_value,
                length_update_datetime=as_datetime(datetime.date(2020, 1, 1)),
                projected_completion_date_max_external=passed_projected_date,
                sentence_length_id=1,
            ),
        ]

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatClosesAtPassedProjectedDate()
        )[0]

        snapshots = normalized_sentence.sentence_status_snapshots
        # No injection — gate requires close_dt strictly greater than
        # all existing datetimes.
        assert len(snapshots) == 1
        assert snapshots[0].status == StateSentenceStatus.SERVING

    def test_close_serving_period_skipped_when_terminating_status_exists(
        self,
    ) -> None:
        """If the sentence already has a terminating status, past-date
        hygiene must NOT inject — would create a multi-terminator
        sequence that fails validation."""
        sentence = self._new_sentence(1)
        sentence.imposed_date = datetime.date(2020, 1, 1)
        sentence.sentence_status_snapshots = [
            StateSentenceStatusSnapshot(
                state_code=self.state_code_value,
                status_update_datetime=as_datetime(datetime.date(2024, 1, 1)),
                status=StateSentenceStatus.COMPLETED,
                sentence_status_snapshot_id=1,
                sequence_num=1,
            ),
        ]
        sentence.sentence_lengths = [
            StateSentenceLength(
                state_code=self.state_code_value,
                length_update_datetime=as_datetime(datetime.date(2020, 1, 1)),
                projected_completion_date_max_external=datetime.date(2023, 6, 24),
                sentence_length_id=1,
            ),
        ]

        person = state_entities.StatePerson(
            state_code=self.state_code_value,
            sentences=[sentence],
        )
        normalized_sentence = self._get_normalized_sentences_for_person(
            person, FakeDelegateThatClosesAtPassedProjectedDate()
        )[0]

        snapshots = normalized_sentence.sentence_status_snapshots
        # No injection — already has a terminating status.
        assert len(snapshots) == 1
        assert snapshots[0].status == StateSentenceStatus.COMPLETED
