"""Recovery operations (lifecycle, fencing) and their backend event timeline."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "c7d2e4f1a9b3"
down_revision = "b63f1d97ac25"


def upgrade() -> None:
    op.create_table(
        "recovery_operations",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "execution_id",
            UUID(as_uuid=True),
            sa.ForeignKey("executions.id"),
            nullable=False,
        ),
        sa.Column("owner", sa.String(100), nullable=False),
        sa.Column("idempotency_key", sa.String(128), nullable=False),
        sa.Column("request_fingerprint", sa.String(64), nullable=False),
        sa.Column("plan_id", sa.String(64), nullable=False),
        sa.Column(
            "source_version",
            UUID(as_uuid=True),
            sa.ForeignKey("workflows.id"),
            nullable=False,
        ),
        sa.Column(
            "target_version",
            UUID(as_uuid=True),
            sa.ForeignKey("workflows.id"),
            nullable=False,
        ),
        sa.Column("source_generation", sa.Integer(), nullable=False),
        sa.Column("target_generation", sa.Integer(), nullable=False),
        sa.Column("state", sa.String(16), nullable=False),
        sa.Column("planned", JSONB(), nullable=False),
        sa.Column("decisions", JSONB()),
        sa.Column("target_snapshot", JSONB(), nullable=False),
        sa.Column("recovery_workflow_id", sa.String(1024), nullable=False),
        sa.Column("error", JSONB()),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("completed_at", sa.DateTime(timezone=True)),
        sa.UniqueConstraint(
            "execution_id", "idempotency_key", name="uq_recovery_idempotency"
        ),
        sa.CheckConstraint(
            "state IN ('REQUESTED','VALIDATING','PLANNING','INVALIDATING',"
            "'RECOMPUTING','VERIFYING','COMPLETED','FAILED','CANCELLED')",
            name="ck_recovery_state",
        ),
        sa.CheckConstraint(
            "target_generation = source_generation + 1",
            name="ck_recovery_generation_step",
        ),
    )
    op.create_index(
        "ix_recovery_operations_execution_id", "recovery_operations", ["execution_id"]
    )
    # Serializes concurrent transitions: one live operation per target generation.
    op.create_index(
        "uq_recovery_live_generation",
        "recovery_operations",
        ["execution_id", "target_generation"],
        unique=True,
        postgresql_where=sa.text("state NOT IN ('FAILED','CANCELLED')"),
    )
    op.create_table(
        "recovery_events",
        sa.Column(
            "operation_id",
            UUID(as_uuid=True),
            sa.ForeignKey("recovery_operations.id"),
            primary_key=True,
        ),
        sa.Column("seq", sa.Integer(), primary_key=True),
        sa.Column("kind", sa.String(40), nullable=False),
        sa.Column("node_id", sa.String(63)),
        sa.Column("detail", JSONB(), nullable=False),
        sa.Column(
            "recorded_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
    )


def downgrade() -> None:
    op.drop_table("recovery_events")
    op.drop_index("uq_recovery_live_generation", table_name="recovery_operations")
    op.drop_index(
        "ix_recovery_operations_execution_id", table_name="recovery_operations"
    )
    op.drop_table("recovery_operations")
