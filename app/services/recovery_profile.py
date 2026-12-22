"""Allowlisted deployment inputs used when evaluating recovery eligibility."""

from app.integrations.settings import get_ai_settings
from app.registry.activities import get_activity


def runtime_profile(activity_name, version=None):
    registered = get_activity(activity_name, version)
    if registered is None:
        return {"available": False}
    settings = get_ai_settings()
    profile = {"available": True, "activity_type": registered.activity_type}
    uses_agent = activity_name.startswith("agent.")
    if uses_agent or activity_name.startswith("llm."):
        profile.update(
            llm_provider=settings.llm_provider,
            model=settings.llm_model,
            report_model=settings.llm_report_model,
            max_output_tokens=settings.llm_max_output_tokens,
        )
    if uses_agent:
        profile.update(
            max_iterations=settings.agent_max_refinements,
            max_tool_calls=settings.agent_max_tool_calls,
            recursion_limit=settings.agent_recursion_limit,
        )
    if uses_agent or activity_name.startswith("rag."):
        profile["rag_provider"] = settings.rag_provider
    if uses_agent or activity_name.startswith("tools.web_search"):
        profile["search_provider"] = settings.search_provider
        profile["max_search_results"] = settings.search_max_results
    # The current HTTP/search adapters do not expose immutable source revisions.
    profile["unversioned_external"] = (
        profile.get("rag_provider") == "http"
        or profile.get("search_provider") == "tavily"
    )
    profile["side_effects"] = registered.side_effects
    return profile
