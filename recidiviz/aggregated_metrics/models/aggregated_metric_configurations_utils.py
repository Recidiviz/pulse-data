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
"""Helpers that build groups of related metrics for aggregated_metric_configurations."""
from recidiviz.aggregated_metrics.models.aggregated_metric import (
    EventCountMetric,
    EventValueMetric,
)
from recidiviz.observations.event_selector import EventSelector
from recidiviz.observations.event_type import EventType
from recidiviz.segment.product_type import ProductType


def build_product_csat_metrics(
    *,
    product_name: str,
    product_display_name: str,
    product_types: list[ProductType],
) -> tuple[EventCountMetric, EventValueMetric]:
    """Returns versions of CSAT_RESPONSES and AVG_CSAT_SCORE that only count responses
    attributed to one product.

    Args:
        product_name: The product's name in snake case, appended to each metric name.
        product_display_name: The product's name as shown in Looker, appended to each
            metric display name.
        product_types: The product_type values on INTERCOM_CSAT_RESPONSE events that
            count as responses about this product.
    """
    event_selector = EventSelector(
        event_type=EventType.INTERCOM_CSAT_RESPONSE,
        event_conditions_dict={
            "product_type": [product_type.value for product_type in product_types],
            "is_user_role_type_unknown": ["false"],
        },
    )
    csat_responses = EventCountMetric(
        name=f"csat_responses_{product_name}",
        display_name=f"CSAT Total Responses, {product_display_name}",
        description="Total number of Intercom CSAT responses submitted about "
        f"{product_display_name}, based on the page the user viewed just before "
        "answering",
        event_selector=event_selector,
    )
    avg_csat_score = EventValueMetric(
        name=f"avg_csat_score_{product_name}",
        display_name=f"Average CSAT Score, {product_display_name}",
        description="Average customer satisfaction score (1-5) across Intercom survey "
        f"responses about {product_display_name}, based on the page the user viewed "
        "just before answering",
        event_selector=event_selector,
        event_value_numeric="satisfaction_score",
        event_count_metric=csat_responses,
    )
    return csat_responses, avg_csat_score
