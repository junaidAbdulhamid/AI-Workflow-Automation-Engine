"""Runtime configuration for connecting to Temporal, read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class TemporalSettings:
    address: str = "localhost:7233"
    namespace: str = "default"
    task_queue: str = "research-task-queue"
    ui_url: str = "http://localhost:8233"

    @classmethod
    def from_env(cls) -> TemporalSettings:
        return cls(
            address=os.getenv("TEMPORAL_ADDRESS", cls.address),
            namespace=os.getenv("TEMPORAL_NAMESPACE", cls.namespace),
            task_queue=os.getenv("TEMPORAL_TASK_QUEUE", cls.task_queue),
            ui_url=os.getenv("TEMPORAL_UI_URL", cls.ui_url),
        )
