"""Named, versioned retry and timeout policies for registered activities.

A policy is immutable once published. Changing one means publishing
``<name>`` version n+1 and pointing activities at it. Executions are not
affected either way, because ``build_snapshot`` freezes the concrete values
(and the policy ID, for audit) into each step.

Timeouts (Temporal semantics)
-----------------------------
- ``start_to_close``: one attempt's maximum duration. It is retried.
- ``schedule_to_close``: the budget for *all* attempts, including backoff.
  When it expires the step fails, however many attempts remain.
- ``schedule_to_start``: how long a task may wait in the queue for a worker.
  It is **not** retried, so set it only where a late start is useless (it
  detects a missing worker pool rather than slow work).
- ``heartbeat``: the longest gap between heartbeats. It detects a dead
  worker long before ``start_to_close`` and is how cancellation is delivered.

A timeout ends the *attempt as Temporal sees it*. It does not stop work the
attempt had already handed to an external system, and an activity that does
not heartbeat keeps running until it notices on its own. See README,
"Timeouts and cancellation".
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

# Hard bounds enforced on every registered policy.
MAX_ATTEMPTS = 6  # no unlimited (0) retries anywhere
MAX_START_TO_CLOSE = timedelta(minutes=10)
MAX_SCHEDULE_TO_CLOSE = timedelta(minutes=30)
MAX_RETRY_INTERVAL = timedelta(minutes=2)


@dataclass(frozen=True)
class RetryPolicySpec:
    name: str
    version: int
    initial_interval: timedelta
    maximum_interval: timedelta
    maximum_attempts: int
    backoff_coefficient: float = 2.0

    @property
    def policy_id(self) -> str:
        return f"{self.name}@v{self.version}"

    def worst_case_backoff(self) -> timedelta:
        """Total sleep between attempts if every attempt fails."""
        total = timedelta()
        interval = self.initial_interval
        for _ in range(self.maximum_attempts - 1):
            total += min(interval, self.maximum_interval)
            interval = interval * self.backoff_coefficient
        return total


@dataclass(frozen=True)
class TimeoutPolicySpec:
    name: str
    version: int
    start_to_close: timedelta
    heartbeat: timedelta | None
    schedule_to_close: timedelta | None = None
    schedule_to_start: timedelta | None = None

    @property
    def policy_id(self) -> str:
        return f"{self.name}@v{self.version}"


def policy_problems(retry: RetryPolicySpec, timeouts: TimeoutPolicySpec) -> list[str]:
    """Invariants every registered (retry, timeout) pair must satisfy."""
    p: list[str] = []
    if not 1 <= retry.maximum_attempts <= MAX_ATTEMPTS:
        p.append(f"maximum_attempts must be 1-{MAX_ATTEMPTS} (bounded retries)")
    if retry.initial_interval <= timedelta(0):
        p.append("initial_interval must be positive")
    if retry.maximum_interval < retry.initial_interval:
        p.append("maximum_interval must be >= initial_interval")
    if retry.maximum_interval > MAX_RETRY_INTERVAL:
        p.append(f"maximum_interval must be <= {MAX_RETRY_INTERVAL}")
    if retry.backoff_coefficient < 1.0:
        p.append("backoff_coefficient must be >= 1")

    stc = timeouts.start_to_close
    if not timedelta(0) < stc <= MAX_START_TO_CLOSE:
        p.append(f"start_to_close must be in (0, {MAX_START_TO_CLOSE}]")
    if timeouts.heartbeat is not None and not timedelta(0) < timeouts.heartbeat < stc:
        p.append("heartbeat must be positive and shorter than start_to_close")
    s2c = timeouts.schedule_to_close
    if s2c is not None:
        if s2c < stc:
            p.append("schedule_to_close must be >= start_to_close")
        if s2c > MAX_SCHEDULE_TO_CLOSE:
            p.append(f"schedule_to_close must be <= {MAX_SCHEDULE_TO_CLOSE}")
        # More attempts than the budget can ever reach are misleading.
        if retry.maximum_attempts > 1 and s2c < stc + retry.initial_interval:
            p.append("schedule_to_close leaves no room for a single retry")
    s2s = timeouts.schedule_to_start
    if s2s is not None and s2s <= timedelta(0):
        p.append("schedule_to_start must be positive")
    return p


def _r(name: str, version: int, initial: float, maximum: float, attempts: int):
    return RetryPolicySpec(
        name=name,
        version=version,
        initial_interval=timedelta(seconds=initial),
        maximum_interval=timedelta(seconds=maximum),
        maximum_attempts=attempts,
    )


# ------------------------------------------------------------- retries
# v1 of the first five reproduce the Module 1.2/1.3 values exactly.
RETRY_STANDARD = _r("standard", 1, 1, 10, 3)
RETRY_PROVIDER = _r("provider", 1, 2, 30, 3)
RETRY_RAG = _r("rag", 1, 2, 20, 3)
RETRY_AGENT = _r("agent", 1, 5, 30, 2)  # each attempt re-runs the graph
RETRY_QUICK = _r("quick", 1, 1, 10, 2)
# Module 2.1
# Resumable from checkpoints, so a retry is cheap: allow more of them.
RETRY_RESUMABLE = _r("resumable", 1, 2, 30, 5)
# Own-database writes: transient DB hiccups are worth a few retries.
RETRY_DB_WRITE = _r("db-write", 1, 1, 15, 5)
# External side effects: every retry reconciles first, but keep it modest.
RETRY_SIDE_EFFECT = _r("side-effect", 1, 2, 30, 4)
# Compensations must try hard (they undo committed work), but stay bounded:
# a compensation that still fails is reported, never retried forever.
RETRY_COMPENSATION = _r("compensation", 1, 1, 30, 6)


def _t(
    name: str,
    version: int,
    stc: float,
    hb: float | None,
    s2c: float | None,
    s2s: float | None = None,
) -> TimeoutPolicySpec:
    return TimeoutPolicySpec(
        name=name,
        version=version,
        start_to_close=timedelta(seconds=stc),
        heartbeat=timedelta(seconds=hb) if hb else None,
        schedule_to_close=timedelta(seconds=s2c) if s2c else None,
        schedule_to_start=timedelta(seconds=s2s) if s2s else None,
    )


# ------------------------------------------------------------- timeouts
# schedule_to_close ~= attempts x start_to_close + worst-case backoff, rounded
# up: a hard ceiling on how long one step can hold the workflow.
TIMEOUT_SIM_RESEARCH = _t("simulated-research", 1, 30, 5, 120)
TIMEOUT_SIM_STEP = _t("simulated-step", 1, 15, 5, 60)
TIMEOUT_LLM = _t("llm", 1, 60, 10, 240)
TIMEOUT_LLM_REPORT = _t("llm-report", 1, 90, 10, 330)
TIMEOUT_AGENT = _t("agent", 1, 180, 15, 420)
TIMEOUT_RAG = _t("rag", 1, 45, 10, 180)
TIMEOUT_SEARCH = _t("search", 1, 20, 10, 90)
TIMEOUT_QUICK = _t("quick", 1, 10, None, 30)
# Short heartbeat: the SDK flushes recorded progress at most every 0.8 x
# heartbeat timeout (~5s here), and a dead worker is noticed within 6s.
TIMEOUT_BATCH = _t("batch", 1, 300, 6, 900)
TIMEOUT_DB_WRITE = _t("db-write", 1, 15, None, 90)
# schedule_to_start for notifications: a notice that waited minutes for a
# worker is stale. Failing the step (and compensating) beats sending it late.
TIMEOUT_NOTIFY = _t("notify", 1, 30, None, 150, s2s=120)
TIMEOUT_COMPENSATION = _t("compensation", 1, 30, None, 300)
