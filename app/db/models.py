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
from typing import Any, ClassVar

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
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
    __mapper_args__: ClassVar[dict[str, Any]] = {"eager_defaults": True}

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
    layout: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    # Module 2.2: who may reference this version as a child workflow (the
    # owner, or anyone if shared). Set from the X-Owner header; not real
    # authentication (the API has none yet).
    owner: Mapped[str] = mapped_column(
        String(100), nullable=False, server_default=text("'local'"), index=True
    )
    shared: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("false")
    )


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
    owner: Mapped[str | None] = mapped_column(String(100), index=True)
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


# ------------------------------------------------------- Module 2.1 tables
# Written by activities (the worker), never by the API.

OP_PENDING = "pending"  # intent recorded; outcome not yet known
OP_SUCCEEDED = "succeeded"
OP_FAILED = "failed"  # definitely not performed
OP_UNKNOWN = "unknown"  # may or may not have happened: manual intervention
OP_COMPENSATED = "compensated"  # undone (or pre-empted) by a compensation
OPERATION_STATUSES = (OP_PENDING, OP_SUCCEEDED, OP_FAILED, OP_UNKNOWN, OP_COMPENSATED)


class OperationRecord(TimestampMixin, Base):
    """Deduplication ledger: one row per operation identity.

    ``operation_key`` is stable across Temporal retries of the same activity
    (``<workflow id>/<activity id>``), so the primary key is what makes a
    retried side effect happen at most once in this database.
    """

    __tablename__ = "operation_ledger"
    __table_args__ = (
        CheckConstraint(
            "status IN (" + ", ".join(f"'{s}'" for s in OPERATION_STATUSES) + ")",
            name="ck_operation_ledger_status",
        ),
        CheckConstraint("last_attempt >= 1", name="ck_operation_ledger_attempt"),
    )

    operation_key: Mapped[str] = mapped_column(String(512), primary_key=True)
    operation_type: Mapped[str] = mapped_column(String(100), nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    result: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    external_ref: Mapped[str | None] = mapped_column(String(255))
    last_attempt: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    error: Mapped[str | None] = mapped_column(Text)


class ActivityCheckpoint(Base):
    """A persisted partial result of a long-running activity (one item)."""

    __tablename__ = "activity_checkpoints"
    __table_args__ = (
        CheckConstraint("item_index >= 0", name="ck_activity_checkpoints_index"),
    )

    operation_key: Mapped[str] = mapped_column(String(512), primary_key=True)
    item_index: Mapped[int] = mapped_column(Integer, primary_key=True)
    result: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class SavedReport(Base):
    """A domain write performed by ``records.save_report`` (Saga example).

    The unique ``operation_key`` is a second guard (besides the ledger) that a
    retried save can never create a duplicate row.
    """

    __tablename__ = "saved_reports"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    operation_key: Mapped[str] = mapped_column(String(512), nullable=False, unique=True)
    workflow_ref: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    title: Mapped[str] = mapped_column(String(200), nullable=False)
    body: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class ApprovalRecord(Base):
    """Latest searchable projection of a Temporal approval."""

    __tablename__ = "approval_records"

    execution_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("executions.id", ondelete="CASCADE"), primary_key=True
    )
    workflow_id: Mapped[str] = mapped_column(String(1024), primary_key=True)
    run_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    node_id: Mapped[str] = mapped_column(String(63), primary_key=True)
    status: Mapped[str] = mapped_column(String(16), index=True)
    content_version: Mapped[str] = mapped_column(String(64))
    reviewer: Mapped[str | None] = mapped_column(String(100), index=True)
    opened_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    revision: Mapped[int] = mapped_column(Integer)
    data: Mapped[dict[str, Any]] = mapped_column(JSONB)


class ApprovalAuditEvent(Base):
    """An immutable opening or resolution event."""

    __tablename__ = "approval_audit_events"

    execution_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("executions.id", ondelete="CASCADE"), primary_key=True
    )
    workflow_id: Mapped[str] = mapped_column(String(1024), primary_key=True)
    run_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    node_id: Mapped[str] = mapped_column(String(63), primary_key=True)
    revision: Mapped[int] = mapped_column(Integer, primary_key=True)
    data: Mapped[dict[str, Any]] = mapped_column(JSONB)


class ExecutionBudget(Base):
    __tablename__ = "execution_budgets"

    execution_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("executions.id", ondelete="CASCADE"), primary_key=True
    )
    limits: Mapped[dict[str, Any]] = mapped_column(JSONB)
    charged: Mapped[dict[str, Any]] = mapped_column(JSONB, default=dict)
    leases: Mapped[dict[str, Any]] = mapped_column(JSONB, default=dict)
    active_ms: Mapped[int] = mapped_column(BigInteger, default=0)
    active_since: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class BudgetReservation(Base):
    __tablename__ = "budget_reservations"

    execution_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("execution_budgets.execution_id", ondelete="CASCADE"),
        primary_key=True,
    )
    reservation_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    reserved: Mapped[dict[str, Any]] = mapped_column(JSONB)
    actual: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
