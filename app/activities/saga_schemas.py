"""Schemas for the Module 2.1 side-effect activities and compensations."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

from app.integrations.notify import valid_address
from app.tools.registry import no_control_chars

Text = Annotated[str, AfterValidator(no_control_chars)]


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


# ---------------------------------------------------------- compensation


class CompensationRequest(StrictModel):
    """What DynamicWorkflow sends a compensating activity (fixed contract).

    ``forward_outcome`` is ``completed`` when the forward step returned, and
    ``ambiguous`` when it failed or was cancelled in a way that may still have
    produced its side effect. The compensation must handle both, idempotently.

    The forward step's output is deliberately not included (it would be
    copied into history again). A compensation finds what to undo through the
    forward operation's ledger key: ``<workflow id>/<forward_step_id>``.
    """

    forward_step_id: str = Field(pattern=r"^[a-z][a-z0-9_-]{0,62}$")
    forward_activity: str = Field(min_length=1, max_length=100)
    forward_activity_type: str = Field(min_length=1, max_length=120)
    forward_outcome: Literal["completed", "ambiguous"]


CompensationAction = Literal[
    "undone",  # the side effect existed and was reversed
    "nothing_to_undo",  # the forward operation never took effect
    "corrected",  # irreversible effect: a correcting action was taken
]


class CompensationResult(StrictModel):
    action: CompensationAction
    forward_operation_key: str
    detail: str = ""


# ------------------------------------------------------------- records


class SaveReportInput(StrictModel):
    title: Text = Field(min_length=1, max_length=200)
    body: Text = Field(min_length=1, max_length=20_000)


class SaveReportOutput(StrictModel):
    record_id: str
    operation_key: str


# ------------------------------------------------------------- notify


def _address(value: str) -> str:
    if not valid_address(value):
        raise ValueError("must be a single plain e-mail address")
    return value


class SendEmailInput(StrictModel):
    to: Annotated[str, AfterValidator(_address)] = Field(max_length=254)
    subject: Text = Field(min_length=1, max_length=200)
    body: Text = Field(min_length=1, max_length=10_000)


class SendEmailOutput(StrictModel):
    message_id: str
    provider: str
    idempotency_key: str


# --------------------------------------------------------------- batch


class BatchDocument(StrictModel):
    id: str = Field(pattern=r"^[A-Za-z0-9_.-]{1,64}$")
    text: Text = Field(min_length=1, max_length=20_000)


class SummarizeBatchInput(StrictModel):
    documents: list[BatchDocument] = Field(min_length=1, max_length=20)
    max_words: int = Field(default=60, ge=20, le=200)

    @model_validator(mode="after")
    def _unique_ids(self) -> SummarizeBatchInput:
        ids = [d.id for d in self.documents]
        if len(ids) != len(set(ids)):
            raise ValueError("document ids must be unique")
        return self


class BatchItemSummary(StrictModel):
    id: str
    summary: str
    key_points: list[str] = Field(max_length=3)


class SummarizeBatchOutput(StrictModel):
    summaries: list[BatchItemSummary]
    total: int
    # Diagnostics: where this attempt started and how much it processed.
    resumed_from: int
    processed_this_attempt: int


class BatchProgress(BaseModel):
    """Heartbeat details of llm.summarize_batch (a resume hint)."""

    next_index: int = Field(ge=0)
    total: int = Field(ge=1)
