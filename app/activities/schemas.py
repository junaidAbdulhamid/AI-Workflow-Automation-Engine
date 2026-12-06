"""Input/output schemas for the registry-backed (dynamic) activities.

Each model is the contract between two adjacent steps: a step can follow
another only if its input model is the previous step's output model. Models
are strict (unknown fields rejected) and small, to keep event history lean.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from app.activities.research import MAX_COMPANY_NAME_LENGTH


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class ResearchCompanyInput(_StrictModel):
    company_name: str = Field(min_length=1, max_length=MAX_COMPANY_NAME_LENGTH)


class CompanyProfile(_StrictModel):
    company_name: str = Field(min_length=1, max_length=MAX_COMPANY_NAME_LENGTH)
    industry: str
    headquarters: str
    employees: int = Field(ge=0)
    founded: int
    key_facts: list[str] = Field(max_length=20)
    source: Literal["fixture", "synthetic"]


class ResearchAnalysis(_StrictModel):
    profile: CompanyProfile
    size_category: Literal["small", "mid-market", "enterprise"]
    score: int = Field(ge=0, le=100)
    highlights: list[str] = Field(max_length=10)
    risk_flags: list[str] = Field(max_length=10)


class CompanyReport(_StrictModel):
    company_name: str
    title: str
    summary: str
    body: str
    score: int = Field(ge=0, le=100)
