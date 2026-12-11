"""Agents: prompts, structured-output schemas and LangGraph reasoning loops.

Pure logic with injected dependencies (LLM provider, tool executor). Nothing
here imports Temporal; activities wrap agents to make them durable units.
"""
