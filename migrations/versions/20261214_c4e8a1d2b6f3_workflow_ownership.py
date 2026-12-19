"""workflow ownership: owner and shared columns

Module 2.2. Child workflow references are checked against the referencing
workflow's owner. Additive with server defaults: existing rows become
owner 'local', not shared, and the running API keeps working during the
upgrade.

Revision ID: c4e8a1d2b6f3
Revises: 7b1c2e9a4f05
Create Date: 2026-12-14 12:00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "c4e8a1d2b6f3"
down_revision: str | None = "7b1c2e9a4f05"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "workflows",
        sa.Column(
            "owner",
            sa.String(length=100),
            server_default=sa.text("'local'"),
            nullable=False,
        ),
    )
    op.add_column(
        "workflows",
        sa.Column(
            "shared",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
        ),
    )
    op.create_index("ix_workflows_owner", "workflows", ["owner"])


def downgrade() -> None:
    op.drop_index("ix_workflows_owner", table_name="workflows")
    op.drop_column("workflows", "shared")
    op.drop_column("workflows", "owner")
