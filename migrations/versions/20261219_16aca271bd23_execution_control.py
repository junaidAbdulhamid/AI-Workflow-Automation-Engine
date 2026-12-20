"""Execution ownership and approval audit projections.

Revision ID: 16aca271bd23
Revises: c4e8a1d2b6f3
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "16aca271bd23"
down_revision = "c4e8a1d2b6f3"


def approval_key() -> list[sa.Column]:
    return [
        sa.Column(
            "execution_id",
            UUID(as_uuid=True),
            sa.ForeignKey("executions.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("workflow_id", sa.String(1024), primary_key=True),
        sa.Column("run_id", sa.String(64), primary_key=True),
        sa.Column("node_id", sa.String(63), primary_key=True),
    ]


def upgrade() -> None:
    op.add_column("executions", sa.Column("owner", sa.String(100)))
    op.create_index("ix_executions_owner", "executions", ["owner"])
    op.create_table(
        "approval_records",
        *approval_key(),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("content_version", sa.String(64), nullable=False),
        sa.Column("reviewer", sa.String(100)),
        sa.Column("opened_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("resolved_at", sa.DateTime(timezone=True)),
        sa.Column("data", JSONB, nullable=False),
    )
    op.create_index("ix_approval_records_status", "approval_records", ["status"])
    op.create_index("ix_approval_records_reviewer", "approval_records", ["reviewer"])
    op.create_table(
        "approval_audit_events",
        *approval_key(),
        sa.Column("revision", sa.Integer(), primary_key=True),
        sa.Column("data", JSONB, nullable=False),
    )

    op.create_table(
        "execution_budgets",
        sa.Column(
            "execution_id",
            UUID(as_uuid=True),
            sa.ForeignKey("executions.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("limits", JSONB, nullable=False),
        sa.Column("charged", JSONB, nullable=False),
        sa.Column("leases", JSONB, nullable=False),
        sa.Column("active_ms", sa.BigInteger(), nullable=False),
        sa.Column("active_since", sa.DateTime(timezone=True)),
        sa.Column("started_at", sa.DateTime(timezone=True)),
    )
    op.create_table(
        "budget_reservations",
        sa.Column(
            "execution_id",
            UUID(as_uuid=True),
            sa.ForeignKey("execution_budgets.execution_id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("reservation_id", sa.String(36), primary_key=True),
        sa.Column("reserved", JSONB, nullable=False),
        sa.Column("actual", JSONB),
    )


def downgrade() -> None:
    op.drop_table("budget_reservations")
    op.drop_table("execution_budgets")
    op.drop_table("approval_audit_events")
    op.drop_table("approval_records")
    op.drop_index("ix_executions_owner", table_name="executions")
    op.drop_column("executions", "owner")
