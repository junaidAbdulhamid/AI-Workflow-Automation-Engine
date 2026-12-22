"""Track the generation of the selected root output set."""

import sqlalchemy as sa
from alembic import op

revision = "b63f1d97ac25"
down_revision = "a69c05bd32ef"


def upgrade() -> None:
    op.add_column(
        "executions",
        sa.Column(
            "selected_generation", sa.Integer(), server_default="0", nullable=False
        ),
    )
    op.create_check_constraint(
        "ck_execution_selected_generation",
        "executions",
        "selected_generation >= 0",
    )


def downgrade() -> None:
    op.drop_constraint("ck_execution_selected_generation", "executions", type_="check")
    op.drop_column("executions", "selected_generation")
