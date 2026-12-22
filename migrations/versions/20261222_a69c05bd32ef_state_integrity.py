"""Preserve immutable configuration versions and scope output artifacts to executions."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "a69c05bd32ef"
down_revision = "2cf49bc812d1"


def upgrade():
    op.add_column(
        "workflows",
        sa.Column(
            "parent_version_id", sa.Uuid, sa.ForeignKey("workflows.id"), nullable=True
        ),
    )
    # Legacy edits did not record a base version. Leave their parent unknown.
    op.create_table(
        "output_artifacts",
        sa.Column(
            "execution_id", sa.Uuid, sa.ForeignKey("executions.id"), primary_key=True
        ),
        sa.Column("content_hash", sa.String(64), primary_key=True),
        sa.Column("payload", JSONB, nullable=False),
    )
    op.create_table(
        "output_lineage",
        sa.Column("id", sa.Uuid, primary_key=True),
        sa.Column(
            "execution_id",
            sa.Uuid,
            sa.ForeignKey("executions.id"),
            nullable=False,
            index=True,
        ),
        sa.Column(
            "version_id",
            sa.Uuid,
            sa.ForeignKey("workflows.id"),
            nullable=False,
            index=True,
        ),
        sa.Column("workflow_path", sa.String(1024), nullable=False),
        sa.Column("run_id", sa.String(64), nullable=False),
        sa.Column("node_id", sa.String(63), nullable=False, index=True),
        sa.Column("generation", sa.Integer, nullable=False),
        sa.Column("attempt", sa.Integer, nullable=False),
        sa.Column("fingerprint", sa.String(64), nullable=False),
        sa.Column("output_hash", sa.String(64), nullable=False),
        sa.Column("details", JSONB, nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "completed_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.UniqueConstraint("run_id", "node_id", name="uq_agent_run_node"),
        sa.UniqueConstraint(
            "id", "execution_id", "workflow_path", "node_id", name="uq_lineage_scope"
        ),
        sa.ForeignKeyConstraint(
            ["execution_id", "output_hash"],
            ["output_artifacts.execution_id", "output_artifacts.content_hash"],
            deferrable=True,
            initially="DEFERRED",
        ),
    )
    op.create_table(
        "selected_outputs",
        sa.ForeignKeyConstraint(
            ["lineage_id", "execution_id", "workflow_path", "node_id"],
            [
                "output_lineage.id",
                "output_lineage.execution_id",
                "output_lineage.workflow_path",
                "output_lineage.node_id",
            ],
        ),
        sa.Column(
            "execution_id", sa.Uuid, sa.ForeignKey("executions.id"), primary_key=True
        ),
        sa.Column("workflow_path", sa.String(1024), primary_key=True),
        sa.Column("node_id", sa.String(63), primary_key=True),
        sa.Column(
            "lineage_id",
            sa.Uuid,
            sa.ForeignKey("output_lineage.id"),
            nullable=False,
            unique=True,
        ),
    )
    op.execute("""CREATE FUNCTION reject_integrity_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'immutable workflow integrity record'; END $$""")
    for table in ("output_lineage", "output_artifacts", "workflows"):
        op.execute(
            f"CREATE TRIGGER immutable_version BEFORE UPDATE OR DELETE ON {table} FOR EACH ROW EXECUTE FUNCTION reject_integrity_mutation()"
        )


def downgrade():
    op.execute("DROP TRIGGER immutable_version ON workflows")
    for table in ("selected_outputs", "output_lineage", "output_artifacts"):
        op.drop_table(table)
    op.execute("DROP FUNCTION reject_integrity_mutation()")
    op.drop_column("workflows", "parent_version_id", if_exists=True)
