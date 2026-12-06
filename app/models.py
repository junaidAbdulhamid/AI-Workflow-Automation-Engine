"""Serializable data passed between client, workflow and activities.

Plain dataclasses are serialized to JSON by Temporal's default data converter and
are stored verbatim in the workflow's event history.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class ResearchInput:
    company_name: str


@dataclass
class CompanyResearch:
    company_name: str
    industry: str
    headquarters: str
    employees: int
    founded: int
    key_facts: list[str] = field(default_factory=list)
    source: str = "fixture"  # "fixture" or "synthetic"


@dataclass
class ResearchReport:
    company_name: str
    title: str
    summary: str
    body: str
