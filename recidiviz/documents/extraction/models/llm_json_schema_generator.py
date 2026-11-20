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
"""Generates the JSON Schema we hand the LLM API (with `strict: true`) from an
extractor collection's parsed `LLMRequestOutputSchema`.

This is a pure lowering pass over the typed output schema — no config is read
here. It composes the typed nodes in `json_schema_nodes` rather than nesting
dict literals. The shape it builds encodes several provider-specific decisions,
kept together here rather than spread across the model classes:

  - For a relevance-bearing schema, the relevance `anyOf` is placed on a
    `result` property rather than the root, because Vertex AI rejects `anyOf`
    alongside `type` on the same schema node. Its first branch is the short
    irrelevant output (`is_relevant` only), its second the full relevant output.
    A relevance-free schema (e.g. the all-STRUCTURAL entity-resolution
    clustering schema) has no `anyOf`: its output fields are the root object's
    properties directly.
  - An optional INFERRED scalar/enum field is itself an `anyOf` of a
    nonnull-value branch and a null branch, so it reports either a value or the
    reason it has none. A `required: true` field gets the nonnull branch alone:
    `required` means the field must carry a value, so there is no null branch
    for it to take.
  - Every declared property is named in its object's `required` list, so the
    model may not omit a field. A field with nothing to report says so — an
    optional INFERRED field on its null branch, an array as an empty array —
    rather than going absent, which no reader can tell apart from a value the
    model never looked for.
  - Within each INFERRED field the companion keys are emitted in a fixed,
    semantically meaningful order: `adversarial_interpretation` first (so the
    model weighs alternative readings before committing), then the
    `value` / `null_reason`, then `confidence_level`, then `citations`. This
    order must be preserved when serializing.
  - `citations` is required on both branches, but on the value branch it carries
    `minItems: 1` — a value extraction must cite its source — while on the null
    branch it may be empty (a quote is included only when one shows the absence).

STRUCTURAL fields are emitted as bare values (no companion metadata), and
ARRAY_OF_STRUCT fields as bare arrays whose item sub-fields recurse through the
same per-field lowering.
"""
from recidiviz.documents.extraction.models.json_schema_nodes import (
    AnyOfJSONSchema,
    ArrayJSONSchema,
    ConstBooleanJSONSchema,
    EnumJSONSchema,
    JSONScalarType,
    JSONSchemaDict,
    JSONSchemaNode,
    ObjectJSONSchema,
    ScalarJSONSchema,
)
from recidiviz.documents.extraction.models.llm_request_output_schema import (
    LLMRequestOutputSchema,
)
from recidiviz.documents.extraction.models.llm_request_output_schema_field import (
    ArrayOfIntegerLLMRequestOutputSchemaField,
    ArrayOfStructLLMRequestOutputSchemaField,
    ConfidenceLevel,
    DescribedEnum,
    EnumLLMRequestOutputSchemaField,
    LLMOutputFieldMode,
    LLMOutputFieldType,
    LLMRequestOutputSchemaField,
    NullReason,
    PrimitiveScalarLLMRequestOutputSchemaField,
    description_with_enum_value_guidance,
)
from recidiviz.documents.extraction.models.llm_request_output_schema_field_names import (
    ADVERSARIAL_INTERPRETATION_FIELD_NAME,
    CITATION_END_FIELD_NAME,
    CITATION_START_FIELD_NAME,
    CITATION_TEXT_FIELD_NAME,
    CITATIONS_FIELD_NAME,
    CONFIDENCE_LEVEL_FIELD_NAME,
    IS_RELEVANT_FIELD_NAME,
    NULL_REASON_FIELD_NAME,
    RESULT_KEY,
    VALUE_FIELD_NAME,
)

# Description emitted on the item schema of an ARRAY_OF_INTEGER field. The array
# node itself carries the field's own description; each element is a single
# integer.
INTEGER_ARRAY_ITEM_DESCRIPTION = "A single integer element of the array."


class LLMJsonSchemaGenerator:
    """Generates the JSON Schema dict sent to the LLM API from a parsed
    `LLMRequestOutputSchema`.
    """

    @classmethod
    def generate(cls, output_schema: LLMRequestOutputSchema) -> JSONSchemaDict:
        """Returns the JSON Schema dict for |output_schema|. A relevance-bearing
        schema is an object with a single `result` property holding the
        irrelevant/relevant `anyOf`; a relevance-free schema (e.g. the
        all-STRUCTURAL entity-resolution clustering schema) is a flat object whose
        properties are the user-defined fields directly.
        """
        is_relevant_field = output_schema.is_relevant_field
        if is_relevant_field is None:
            if output_schema.has_result_envelope:
                raise ValueError(
                    f"Output schema declares no [{IS_RELEVANT_FIELD_NAME}] field, so "
                    f"the schema generated here carries its fields at the document "
                    f"root, but [has_result_envelope] is True — every reader would "
                    f"look for them under a [{RESULT_KEY}] envelope that is never "
                    f"emitted."
                )

            return cls._output_fields_object_schema(
                output_schema, description=output_schema.result_level_description
            ).to_json_schema()

        if not output_schema.has_result_envelope:
            raise ValueError(
                f"Output schema declares an [{IS_RELEVANT_FIELD_NAME}] field, so the "
                f"schema generated here wraps its fields in a [{RESULT_KEY}] envelope, "
                f"but [has_result_envelope] is False — every reader would look for "
                f"them at the document root instead of inside that envelope."
            )

        return ObjectJSONSchema(
            description=output_schema.result_level_description,
            properties={
                RESULT_KEY: AnyOfJSONSchema(
                    branches=[
                        cls._irrelevant_document_schema(is_relevant_field),
                        cls._output_fields_object_schema(
                            output_schema,
                            description="Use when the document IS relevant.",
                        ),
                    ]
                )
            },
            required=[RESULT_KEY],
        ).to_json_schema()

    @classmethod
    def _irrelevant_document_schema(
        cls, is_relevant_field: PrimitiveScalarLLMRequestOutputSchemaField
    ) -> ObjectJSONSchema:
        """Returns the schema the model should emit for a document where
        is_relevant=False.
        """
        return ObjectJSONSchema(
            description="Use when the document is NOT relevant.",
            properties={
                is_relevant_field.name: cls._is_relevant_schema(
                    is_relevant_field, is_relevant_value=False
                )
            },
            required=[is_relevant_field.name],
        )

    @classmethod
    def _output_fields_object_schema(
        cls, output_schema: LLMRequestOutputSchema, *, description: str
    ) -> ObjectJSONSchema:
        """Returns the object holding the schema's output fields: the
        `is_relevant` field first (pinned to true via `const`) when the schema has
        one, then each user-defined field. Used both as the relevant branch of a
        relevance-bearing schema's `result` anyOf and as the root object of a
        relevance-free schema — a relevance-free schema is just this object with
        no `is_relevant` discriminator, promoted to root.
        """
        properties: dict[str, JSONSchemaNode] = {}

        is_relevant_field = output_schema.is_relevant_field
        if is_relevant_field is not None:
            properties[is_relevant_field.name] = cls._is_relevant_schema(
                is_relevant_field, is_relevant_value=True
            )

        for field in output_schema.user_defined_fields:
            properties[field.name] = cls._field_schema(field)

        return ObjectJSONSchema(
            description=description,
            properties=properties,
            required=list(properties),
        )

    @classmethod
    def _is_relevant_schema(
        cls,
        is_relevant_field: PrimitiveScalarLLMRequestOutputSchemaField,
        *,
        is_relevant_value: bool,
    ) -> ConstBooleanJSONSchema:
        """Returns the `is_relevant` node, pinned to |is_relevant_value| via
        `const` so the relevance value is fixed per branch.
        """
        return ConstBooleanJSONSchema(
            description=is_relevant_field.description,
            value=is_relevant_value,
        )

    @classmethod
    def _field_schema(cls, field: LLMRequestOutputSchemaField) -> JSONSchemaNode:
        """Returns the schema for a single field, dispatching on its type and mode."""
        if isinstance(field, ArrayOfStructLLMRequestOutputSchemaField):
            return cls._array_field_schema(field)

        if field.field_mode is LLMOutputFieldMode.INFERRED:
            if field.required:
                return cls._nonnull_value_inferred_field_schema(field)
            return AnyOfJSONSchema(
                branches=[
                    cls._nonnull_value_inferred_field_schema(field),
                    cls.null_inferred_field_branch_schema(),
                ]
            )
        if field.field_mode is LLMOutputFieldMode.STRUCTURAL:
            return cls._bare_field_value_schema(field)

        raise ValueError(
            f"Unexpected field type [{type(field)}] and mode [{field.field_mode}]."
        )

    @classmethod
    def _array_field_schema(
        cls, field: ArrayOfStructLLMRequestOutputSchemaField
    ) -> ArrayJSONSchema:
        """Returns the schema for an ARRAY_OF_STRUCT field, with properties that contain
        the schemas of each sub-field.
        """
        properties: dict[str, JSONSchemaNode] = {
            sub_field.name: cls._field_schema(sub_field) for sub_field in field.fields
        }
        return ArrayJSONSchema(
            description=field.description,
            items=ObjectJSONSchema(
                description="A single element of the array.",
                properties=properties,
                required=list(properties),
            ),
            min_items=field.min_items,
        )

    @classmethod
    def _nonnull_value_inferred_field_schema(
        cls, field: LLMRequestOutputSchemaField
    ) -> ObjectJSONSchema:
        """Returns the schema used for an INFERRED field when the inferred value is
        nonnull.
        """
        return cls.nonnull_inferred_field_branch_schema(
            value_node=cls._bare_field_value_schema(field)
        )

    @classmethod
    def nonnull_inferred_field_branch_schema(
        cls, *, value_node: JSONSchemaNode
    ) -> ObjectJSONSchema:
        """Returns the value-branch wrapper for an INFERRED field. |value_node| is
        the schema for the extracted value itself.
        """
        properties: dict[str, JSONSchemaNode] = {
            ADVERSARIAL_INTERPRETATION_FIELD_NAME: cls._adversarial_interpretation_schema(),
            VALUE_FIELD_NAME: value_node,
            CONFIDENCE_LEVEL_FIELD_NAME: cls._confidence_level_schema(),
            CITATIONS_FIELD_NAME: ArrayJSONSchema(
                description=(
                    "Exact quotes from the document supporting the extracted "
                    "value; at least one is required."
                ),
                items=cls._citation_item_schema(),
                min_items=1,
            ),
        }
        return ObjectJSONSchema(
            description="A value was extracted.",
            properties=properties,
            required=list(properties),
        )

    @classmethod
    def null_inferred_field_branch_schema(cls) -> ObjectJSONSchema:
        """Returns the null-branch wrapper for an INFERRED field (used when no value
        could be extracted).
        """
        properties: dict[str, JSONSchemaNode] = {
            ADVERSARIAL_INTERPRETATION_FIELD_NAME: cls._adversarial_interpretation_schema(),
            NULL_REASON_FIELD_NAME: cls._described_enum_schema(
                enum_cls=NullReason,
                description="Why no value could be extracted for this field.",
            ),
            CONFIDENCE_LEVEL_FIELD_NAME: cls._confidence_level_schema(),
            CITATIONS_FIELD_NAME: ArrayJSONSchema(
                description=(
                    "Exact quotes from the document supporting why no value "
                    "was extracted. Required, but may be empty — include a "
                    "quote only when one shows the absence (e.g. for "
                    "explicitly_unknown)."
                ),
                items=cls._citation_item_schema(),
            ),
        }
        return ObjectJSONSchema(
            description="No value could be extracted.",
            properties=properties,
            required=list(properties),
        )

    @classmethod
    def _bare_field_value_schema(
        cls, field: LLMRequestOutputSchemaField
    ) -> JSONSchemaNode:
        """Returns the schema for a field's bare value. Used as the property schema
        itself for a STRUCTURAL field, or the `value` property within an INFERRED
        field's nonnull value branch.
        """
        if isinstance(field, EnumLLMRequestOutputSchemaField):
            return EnumJSONSchema(
                description=field.description,
                values=field.value_names,
                nullable=field.nullable,
            )
        if isinstance(field, PrimitiveScalarLLMRequestOutputSchemaField):
            return ScalarJSONSchema(
                description=field.description,
                json_type=cls._json_scalar_type(field.field_type),
                nullable=field.nullable,
            )
        if isinstance(field, ArrayOfIntegerLLMRequestOutputSchemaField):
            return ArrayJSONSchema(
                description=field.description,
                items=ScalarJSONSchema(
                    description=INTEGER_ARRAY_ITEM_DESCRIPTION,
                    json_type=JSONScalarType.INTEGER,
                ),
                min_items=field.min_items,
            )
        raise ValueError(
            f"Cannot build a bare value schema for field [{field.name}] of type "
            f"[{field.field_type}]."
        )

    @staticmethod
    def _described_enum_schema(
        *, enum_cls: type[DescribedEnum], description: str
    ) -> EnumJSONSchema:
        """Returns an enum node whose allowed values come from |enum_cls|, with
        each value's meaning baked into the description.
        """
        return EnumJSONSchema.for_enum(
            enum_cls=enum_cls,
            description=description_with_enum_value_guidance(
                description=description, enum_cls=enum_cls
            ),
        )

    @staticmethod
    def _json_scalar_type(scalar_type: LLMOutputFieldType) -> JSONScalarType:
        """Returns the JSON Schema scalar type for a scalar output field type."""
        if scalar_type is LLMOutputFieldType.STRING:
            return JSONScalarType.STRING
        if scalar_type is LLMOutputFieldType.BOOLEAN:
            return JSONScalarType.BOOLEAN
        if scalar_type is LLMOutputFieldType.INTEGER:
            return JSONScalarType.INTEGER
        if scalar_type is LLMOutputFieldType.FLOAT:
            return JSONScalarType.NUMBER
        raise ValueError(f"Unexpected scalar field type: [{scalar_type}].")

    @classmethod
    def _confidence_level_schema(cls) -> EnumJSONSchema:
        """Returns the schema for the `confidence_level` property."""
        return cls._described_enum_schema(
            enum_cls=ConfidenceLevel,
            description=(
                "The evidence quality behind this field's value. Must be "
                '"speculative" whenever adversarial_interpretation is non-null, '
                'and must not be "speculative" when it is null.'
            ),
        )

    @staticmethod
    def _adversarial_interpretation_schema() -> ScalarJSONSchema:
        """Returns the schema for the nullable `adversarial_interpretation`
        property.
        """
        return ScalarJSONSchema(
            description=(
                "The strongest alternative reading of the source text — how one "
                "could reasonably arrive at a different value, or why a value "
                "might be present when none was extracted. Record one only when "
                "the doubt is serious enough to lower confidence_level to "
                '"speculative": if this is non-null, confidence_level MUST be '
                '"speculative". Null when no reasonable alternative exists, or '
                "when an alternative was considered and rejected. Not for noting "
                "that information is missing or for explaining a choice."
            ),
            json_type=JSONScalarType.STRING,
            nullable=True,
        )

    @staticmethod
    def _citation_item_schema() -> ObjectJSONSchema:
        """Returns the schema for a single citation object in a |citations| array."""
        return ObjectJSONSchema(
            description="A single quote locating supporting text within the document.",
            properties={
                CITATION_TEXT_FIELD_NAME: ScalarJSONSchema(
                    description=(
                        "The exact text from the document, copied word for word "
                        "as one continuous stretch. Never skip words with an "
                        "ellipsis (...); to cite text from two places, add a "
                        "separate citation for each."
                    ),
                    json_type=JSONScalarType.STRING,
                ),
                CITATION_START_FIELD_NAME: ScalarJSONSchema(
                    description="Character offset in the document where the quoted text begins.",
                    json_type=JSONScalarType.INTEGER,
                ),
                CITATION_END_FIELD_NAME: ScalarJSONSchema(
                    description="Character offset in the document where the quoted text ends.",
                    json_type=JSONScalarType.INTEGER,
                ),
            },
            required=[
                CITATION_TEXT_FIELD_NAME,
                CITATION_START_FIELD_NAME,
                CITATION_END_FIELD_NAME,
            ],
        )
