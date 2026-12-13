"""failure recovery: operation ledger, activity checkpoints, saved reports

Module 2.1. Additive only: existing tables are untouched, so the API and
in-flight executions keep working during and after the upgrade.

Revision ID: 7b1c2e9a4f05
Revises: 3de7f3803ea9
Create Date: 2026-12-11 12:00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "7b1c2e9a4f05"
down_revision: str | None = "3de7f3803ea9"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "operation_ledger",
        sa.Column("operation_key", sa.String(length=512), nullable=False),
        sa.Column("operation_type", sa.String(length=100), nullable=False),
        sa.Column("request_hash", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("result", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("external_ref", sa.String(length=255), nullable=True),
        sa.Column("last_attempt", sa.Integer(), nullable=False),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'succeeded', 'failed', 'unknown', 'compensated')",
            name="ck_operation_ledger_status",
        ),
        sa.CheckConstraint("last_attempt >= 1", name="ck_operation_ledger_attempt"),
        sa.PrimaryKeyConstraint("operation_key"),
    )
    op.create_table(
        "activity_checkpoints",
        sa.Column("operation_key", sa.String(length=512), nullable=False),
        sa.Column("item_index", sa.Integer(), nullable=False),
        sa.Column("result", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("item_index >= 0", name="ck_activity_checkpoints_index"),
        sa.PrimaryKeyConstraint("operation_key", "item_index"),
    )
    op.create_table(
        "saved_reports",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("operation_key", sa.String(length=512), nullable=False),
        sa.Column("workflow_ref", sa.String(length=255), nullable=False),
        sa.Column("title", sa.String(length=200), nullable=False),
        sa.Column("body", sa.Text(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("operation_key"),
    )
    op.create_index(
        op.f("ix_saved_reports_workflow_ref"),
        "saved_reports",
        ["workflow_ref"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index(op.f("ix_saved_reports_workflow_ref"), table_name="saved_reports")
    op.drop_table("saved_reports")
    op.drop_table("activity_checkpoints")
    op.drop_table("operation_ledger")
