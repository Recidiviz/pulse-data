# pylint: skip-file
"""replace_tenant_index_with_tenant_recidiviz_id

Revision ID: a83b8c1322c0
Revises: f413ba4fbb70
Create Date: 2026-11-23 15:48:18.574429

"""
import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "a83b8c1322c0"
down_revision = "f413ba4fbb70"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Create the replacement index before dropping the old one so tenant
    # lookups never lack an index.
    op.create_index(
        "ix_identities_tenant_recidiviz_id",
        "identities",
        ["tenant", "recidiviz_id"],
        unique=False,
    )
    op.drop_index(op.f("ix_identities_tenant"), table_name="identities")


def downgrade() -> None:
    op.create_index(
        op.f("ix_identities_tenant"), "identities", ["tenant"], unique=False
    )
    op.drop_index("ix_identities_tenant_recidiviz_id", table_name="identities")
