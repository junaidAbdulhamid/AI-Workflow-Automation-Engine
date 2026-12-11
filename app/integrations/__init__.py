"""Clients for external AI services: LLM provider, RAG service, web search.

Everything here performs I/O and is therefore only ever called from Temporal
activities (or from agent code running inside an activity), never from
workflow code. Credentials come from the worker's environment
(``AISettings``) and never travel in workflow payloads.
"""
