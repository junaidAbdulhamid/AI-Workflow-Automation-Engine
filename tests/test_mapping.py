"""Unit tests: input-mapping resolver (runtime) and static mapping checks."""

from __future__ import annotations

import pytest

from app.activities.ai_schemas import GenerateReportInput, ResearchAgentOutput
from app.activities.schemas import (
    CompanyProfile,
    ResearchAnalysis,
    ResearchCompanyInput,
)
from app.registry.mapping_check import Shape, check_mapping
from app.workflows.mapping import (
    MappingResolutionError,
    MappingSyntaxError,
    parse_reference,
    resolve_mapping,
)

INITIAL = {"company": "Acme Corp", "tags": ["a", "b"], "n": 3}
OUTPUTS = {
    "research": {
        "findings": ["f1", "f2"],
        "analysis": "deep",
        "sources": [{"id": "W1", "title": "t"}],
        "nested": {"x": {"y": None}},
    }
}


def resolve(mapping):
    return resolve_mapping(mapping, initial=INITIAL, outputs=OUTPUTS)


# ------------------------------------------------------------------ resolver


def test_resolves_input_and_step_references():
    assert resolve(
        {
            "topic": "$input.company",
            "findings": "$steps.research.findings",
            "analysis": "$steps.research.analysis",
        }
    ) == {"topic": "Acme Corp", "findings": ["f1", "f2"], "analysis": "deep"}


def test_resolves_whole_objects_list_indexes_and_nested_nulls():
    assert resolve(
        {
            "all": "$input",
            "step": "$steps.research",
            "first": "$steps.research.sources.0.id",
            "tag": "$input.tags.1",
            "deep": "$steps.research.nested.x.y",
        }
    ) == {
        "all": INITIAL,
        "step": OUTPUTS["research"],
        "first": "W1",
        "tag": "b",
        "deep": None,
    }


def test_literals_pass_through_and_double_dollar_escapes():
    assert resolve(
        {
            "n": 5,
            "flag": False,
            "none": None,
            "price": "$$5",
            "text": "plain",
            "nested": {"ref": "$input.company"},  # nested strings never parsed
            "items": ["$input.company"],
        }
    ) == {
        "n": 5,
        "flag": False,
        "none": None,
        "price": "$5",
        "text": "plain",
        "nested": {"ref": "$input.company"},
        "items": ["$input.company"],
    }


@pytest.mark.parametrize(
    "ref, fragment",
    [
        ("$input.missing", "field 'missing' is missing"),
        ("$steps.later.findings", "step 'later' has not run"),
        ("$steps.research.findings.5", "index 5 out of range"),
        ("$steps.research.analysis.x", "is not an object"),
        ("$input.company.0", "is not a list"),
    ],
)
def test_missing_or_wrong_shaped_references_fail(ref, fragment):
    with pytest.raises(MappingResolutionError, match=fragment):
        resolve({"v": ref})


@pytest.mark.parametrize(
    "text",
    [
        "$env.HOME",
        "$input.__class__.__mro__",  # dunder is a valid field *name*; see below
        "$steps",
        "$steps.Bad",
        "$input.a b",
        "$input.a[0]",
        "$input.-1",
        "$input." + ".".join(["a"] * 9),
        "${__import__('os').system('id')}",
        "$input.a;b",
    ],
)
def test_no_expression_language(text):
    if text == "$input.__class__.__mro__":
        # Parsed as plain field names and looked up as dict keys only: it can
        # never reach Python attributes.
        with pytest.raises(MappingResolutionError, match="missing"):
            resolve({"v": text})
        return
    with pytest.raises(MappingSyntaxError):
        parse_reference(text)
    with pytest.raises(MappingResolutionError):
        resolve({"v": text})


def test_resolution_is_deterministic_and_does_not_alias_mapping():
    mapping = {"b": "$input.n", "a": "$input.company"}
    first = resolve(mapping)
    assert list(first) == ["a", "b"]  # sorted, identical on every replay
    assert resolve(mapping) == first
    assert mapping == {"b": "$input.n", "a": "$input.company"}


# ------------------------------------------------------------- static checks


def check(
    mapping,
    *,
    target=GenerateReportInput,
    prior=None,
    later=None,
    input_model=ResearchCompanyInput,
):
    issues = check_mapping(
        mapping,
        target_model=target,
        input_shape=Shape("object", model=input_model) if input_model else None,
        prior_outputs=prior if prior is not None else {"research": ResearchAgentOutput},
        later_steps=later or {"report"},
    )
    return [(i.field, i.code) for i in issues]


def test_valid_mapping_has_no_issues():
    assert (
        check(
            {
                "topic": "$input.company_name",
                "findings": "$steps.research.findings",
                "analysis": "$steps.research.analysis",
                "sources": "$steps.research.sources",
                "max_words": 300,
            }
        )
        == []
    )


def test_missing_required_and_unknown_fields():
    assert sorted(check({"findings": "$steps.research.findings", "bogus": 1})) == [
        ("bogus", "unknown_input_field"),
        ("topic", "missing_input_field"),
    ]


@pytest.mark.parametrize(
    "mapping, code",
    [
        ({"topic": "$steps.research.findings"}, "incompatible_type"),  # list->str
        ({"topic": "$steps.research.refinements"}, "incompatible_type"),  # int->str
        (
            {"topic": "$input.company_name", "findings": "$steps.research.analysis"},
            "incompatible_type",
        ),  # str -> list
        (
            {"topic": "$input.company_name", "sources": "$steps.research.queries"},
            "incompatible_type",
        ),  # list[str] -> list[SourceRef]
        ({"topic": "$input.company_name", "max_words": "many"}, "invalid_literal"),
        ({"topic": "$steps.research.nope"}, "invalid_path"),
        ({"topic": "$steps.ghost.summary"}, "unknown_step"),
        ({"topic": "$steps.report.title"}, "reference_not_executed"),
        ({"topic": "$foo.bar"}, "invalid_reference"),
    ],
)
def test_reference_problems_are_classified(mapping, code):
    codes = [c for f, c in check(mapping) if f in mapping]
    assert code in codes


def test_input_references_require_declared_inputs():
    assert ("topic", "undeclared_inputs") in check(
        {"topic": "$input.company_name"}, input_model=None
    )


def test_nullable_source_cannot_feed_required_target():
    # GenerateReportInput.rag_answer is optional (str | None); topic is not.
    issues = check(
        {"topic": "$steps.rag.rag_answer", "rag_answer": "$steps.rag.rag_answer"},
        prior={"rag": GenerateReportInput},
    )
    assert issues == [("topic", "incompatible_type")]


def test_whole_step_output_can_feed_a_nested_model_field():
    # profile <- the whole CompanyProfile output; other fields still required.
    assert sorted(
        check(
            {"profile": "$steps.research"},
            target=ResearchAnalysis,
            prior={"research": CompanyProfile},
        )
    ) == [
        ("highlights", "missing_input_field"),
        ("risk_flags", "missing_input_field"),
        ("score", "missing_input_field"),
        ("size_category", "missing_input_field"),
    ]
