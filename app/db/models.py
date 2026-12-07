"""SQLAlchemy models.

Workflows are immutable versions: re-posting a name creates version n+1.
Executions record the request and a frozen snapshot of the resolved
definition. Execution *status* is not stored: Temporal is authoritative for
it. ``start_state`` only tracks whether our start request reached Temporal,
which is what reconciliation needs.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

START_PENDING = "pending"  # recorded; start not (yet) confirmed by Temporal
START_STARTED = "started"  # Temporal confirmed the workflow exists
START_FAILED = "failed"  # Temporal definitely did not start it


class Base(DeclarativeBase):
    pass


class TimestampMixin:
    # Fetch server-generated timestamps (now()) via RETURNING on INSERT/UPDATE,
    # so reading them after a commit never triggers a lazy load, which async
    # sessions cannot do implicitly.
    __mapper_args__ = {"eager_defaults": True}

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class WorkflowRecord(TimestampMixin, Base):
    __tablename__ = "workflows"
    __table_args__ = (
        UniqueConstraint("name", "version", name="uq_workflows_name_version"),
        CheckConstraint("version >= 1", name="ck_workflows_version_positive"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    name: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    definition: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)


class ExecutionRecord(TimestampMixin, Base):
    __tablename__ = "executions"
    __table_args__ = (
        UniqueConstraint(
            "workflow_id", "idempotency_key", name="uq_executions_idempotency"
        ),
        CheckConstraint(
            f"start_state IN ('{START_PENDING}', '{START_STARTED}', '{START_FAILED}')",
            name="ck_executions_start_state",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    workflow_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("workflows.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    workflow_version: Mapped[int] = mapped_column(Integer, nullable=False)
    definition_snapshot: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    temporal_workflow_id: Mapped[str] = mapped_column(
        String(255), nullable=False, unique=True
    )
    temporal_run_id: Mapped[str | None] = mapped_column(String(64))
    input: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    idempotency_key: Mapped[str | None] = mapped_column(String(255))
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    start_state: Mapped[str] = mapped_column(
        String(16), nullable=False, default=START_PENDING
    )
    start_error: Mapped[str | None] = mapped_column(Text)
