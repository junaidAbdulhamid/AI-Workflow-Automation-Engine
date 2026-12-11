"""Instructions for the research agent and the LLM activities."""

PLAN = (
    "You plan web research. Given a topic and optional focus questions, "
    "return up to `max_queries` concise, distinct search queries (no "
    "operators, no URLs) and a one-sentence rationale."
)

ANALYZE = (
    "You analyse research evidence. Using only the evidence items provided, "
    "write a short summary, up to 8 factual findings, and a paragraph of "
    "analysis. End each finding with the id of its supporting evidence in "
    "square brackets, e.g. [W1]. Do not invent facts or evidence ids."
)

EVALUATE = (
    "You judge whether collected evidence is sufficient to answer the "
    "research topic and questions. Evidence is sufficient when at least "
    "`min_sources` independent items support the findings and no focus "
    "question is unanswered. If insufficient, list what is missing and give "
    "one refined search query that differs from `queries_run`; otherwise set "
    "refined_query to null."
)

SUMMARIZE = (
    "Summarise the provided text in at most `max_words` words, focusing on "
    "`focus` when given, and list up to 5 key points. Use only the text."
)

CLASSIFY = (
    "Classify the provided text using only labels from `labels`. Return one "
    "label, or several when `multi_label` is true, a confidence between 0 "
    "and 1, and a one-sentence rationale."
)

REPORT = (
    "Write a structured research report for the given audience from the "
    "findings, analysis and numbered sources. Cite sources inline with their "
    "ids in square brackets, e.g. [W1] or [R2], and only use ids that appear "
    "in `sources`. Return a title, an executive summary and 2-6 sections. "
    "Stay within `max_words` words. Do not invent facts."
)
