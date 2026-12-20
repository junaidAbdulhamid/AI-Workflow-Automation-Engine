"""Store canvas positions separately from executable workflow definitions."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "2cf49bc812d1"
down_revision = "16aca271bd23"


def upgrade() -> None:
    op.add_column("workflows", sa.Column("layout", JSONB, nullable=True))


def downgrade() -> None:
    op.drop_column("workflows", "layout")
