"""Deterministic responses for MockLLMProvider, one handler per task.

Handlers only rearrange the payload they are given (no randomness, no
clock), so mocked runs are reproducible and assertable.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

_SENTENCE = re.compile(r"(?<=[.!?])\s+")


def _sentences(text: str) -> list[str]:
    return [s.strip() for s in _SENTENCE.split(" ".join(text.split())) if s.strip()]


def _words(text: str, limit: int) -> str:
    words = text.split()
    return " ".join(words[:limit]) + ("…" if len(words) > limit else "")


def summarize(p: Mapping[str, Any]) -> dict[str, Any]:
    text = str(p["text"])
    sentences = _sentences(text) or [text]
    return {
        "summary": _words(" ".join(sentences[:3]), int(p.get("max_words", 120))),
        "key_points": [_words(s, 25) for s in sentences[:3]],
    }


def classify(p: Mapping[str, Any]) -> dict[str, Any]:
    text = str(p["text"]).lower()
    labels = list(p["labels"])
    matched = [label for label in labels if label.lower() in text]
    chosen = matched if p.get("multi_label") else matched[:1]
    if not chosen:
        chosen = [labels[0]]
    return {
        "labels": chosen,
        "confidence": 0.9 if matched else 0.4,
        "rationale": (
            "Label terms appear in the text."
            if matched
            else "No label term appears in the text; defaulted to the first label."
        ),
    }


def report(p: Mapping[str, Any]) -> dict[str, Any]:
    topic = p["topic"]
    sources = list(p.get("sources", []))
    findings = list(p.get("findings", [])) or ["No findings were provided."]
    cite = [f"[{s['id']}]" for s in sources]

    def marker(i: int) -> str:
        return f" {cite[i % len(cite)]}" if cite else ""

    sections = [
        {
            "heading": "Key findings",
            "body": "\n".join(f"- {f}{marker(i)}" for i, f in enumerate(findings[:6])),
        },
        {
            "heading": "Analysis",
            "body": (p.get("analysis") or f"Analysis of {topic} is limited.")
            + marker(0),
        },
    ]
    if p.get("rag_answer"):
        rag_ids = [s["id"] for s in sources if s.get("origin") == "rag"]
        suffix = f" [{rag_ids[0]}]" if rag_ids else ""
        sections.append(
            {"heading": "Internal knowledge", "body": p["rag_answer"] + suffix}
        )
    return {
        "title": f"Research report: {topic}",
        "executive_summary": _words(f"{topic}: {findings[0]}", 60) + marker(0),
        "sections": sections,
    }


def agent_plan(p: Mapping[str, Any]) -> dict[str, Any]:
    topic = p["topic"]
    queries = [f"{topic} overview"] + [f"{topic} {q}" for q in p.get("questions", [])]
    return {
        "queries": queries[: int(p.get("max_queries", 3))],
        "rationale": f"Start broad on {topic}, then cover each question.",
    }


def agent_analyze(p: Mapping[str, Any]) -> dict[str, Any]:
    evidence = list(p.get("evidence", []))
    findings = [
        f"{_words(e['snippet'] or e['title'], 30)} [{e['id']}]" for e in evidence[:6]
    ]
    return {
        "summary": f"{p['topic']}: {len(evidence)} source(s) reviewed.",
        "findings": findings,
        "analysis": (
            f"Evidence for {p['topic']} comes from "
            f"{len({e['origin'] for e in evidence})} kind(s) of source."
        ),
    }


def agent_evaluate(p: Mapping[str, Any]) -> dict[str, Any]:
    enough = int(p["evidence_count"]) >= int(p.get("min_sources", 3))
    return {
        "sufficient": enough,
        "missing_information": [] if enough else ["More independent sources"],
        "refined_query": None
        if enough
        else f"{p['topic']} independent sources round {int(p['round']) + 1}",
    }


HANDLERS = {
    "summarize": summarize,
    "classify": classify,
    "report": report,
    "agent.plan": agent_plan,
    "agent.analyze": agent_analyze,
    "agent.evaluate": agent_evaluate,
}
