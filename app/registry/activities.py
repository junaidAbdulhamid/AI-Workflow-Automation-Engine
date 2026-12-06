"""Allowlisted activity registry for DynamicWorkflow.

Workflow definitions can only reference names listed here. Each name maps to
an already-imported, decorated Temporal activity plus its input/output schema
and execution limits; there is no dynamic import, so a definition can never
make the worker load or run arbitrary code.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import timedelta
from types import MappingProxyType

from pydantic import BaseModel

from app.activities.pipeline import (
    analyze_research_step,
    generate_report_step,
    research_company_step,
)
from app.activities.schemas import (
    CompanyProfile,
    CompanyReport,
    ResearchAnalysis,
    ResearchCompanyInput,
)


@dataclass(frozen=True)
class RegisteredActivity:
    name: str
    activity_type: str  # Temporal activity type name used by the worker
    function: Callable[[dict], Awaitable[dict]]
    input_model: type[BaseModel]
    output_model: type[BaseModel]
    description: str
    start_to_close: timedelta
    heartbeat: timedelta | None = timedelta(seconds=5)
    retry_initial_interval: timedelta = timedelta(seconds=1)
    retry_maximum_interval: timedelta = timedelta(seconds=10)
    retry_max_attempts: int = 3


_ACTIVITIES = (
    RegisteredActivity(
        name="research_company",
        activity_type="dynamic.research_company",
        function=research_company_step,
        input_model=ResearchCompanyInput,
        output_model=CompanyProfile,
        description="Look up a company profile (simulated).",
        start_to_close=timedelta(seconds=30),
    ),
    RegisteredActivity(
        name="analyze_research",
        activity_type="dynamic.analyze_research",
        function=analyze_research_step,
        input_model=CompanyProfile,
        output_model=ResearchAnalysis,
        description="Score a company profile and flag risks (simulated).",
        start_to_close=timedelta(seconds=15),
    ),
    RegisteredActivity(
        name="generate_report",
        activity_type="dynamic.generate_report",
        function=generate_report_step,
        input_model=ResearchAnalysis,
        output_model=CompanyReport,
        description="Write a report from an analysis (simulated).",
        start_to_close=timedelta(seconds=15),
    ),
)

ACTIVITY_REGISTRY: Mapping[str, RegisteredActivity] = MappingProxyType(
    {a.name: a for a in _ACTIVITIES}
)


def get_activity(name: str) -> RegisteredActivity | None:
    return ACTIVITY_REGISTRY.get(name)


def worker_activities() -> list[Callable]:
    """Activity functions the worker must register to serve DynamicWorkflow."""
    return [a.function for a in _ACTIVITIES]
