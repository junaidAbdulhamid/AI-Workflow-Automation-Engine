"""Estimate and reserve usage before dispatching an LLM request."""

import json
from collections.abc import Mapping
from typing import Any, TypeVar

from pydantic import BaseModel

from app.activities.budget import ActivityBudget
from app.integrations.llm import DATA_NOTICE, LLMProvider, LLMResult
from app.observability.runtime import count

T = TypeVar("T", bound=BaseModel)


class BudgetedLLMProvider:
    def __init__(
        self, provider: LLMProvider, budget: ActivityBudget, output_limit: int
    ):
        self._provider = provider
        self._budget = budget
        self._output_limit = output_limit
        self.name = provider.name

    def _cost(self, input_tokens: int, output_tokens: int) -> int:
        if self.name == "mock":
            return 0
        rates = self._budget.limits
        return (
            input_tokens * rates["input_micros_per_1k_tokens"]
            + output_tokens * rates["output_micros_per_1k_tokens"]
            + 999
        ) // 1000

    async def generate(
        self,
        *,
        task: str,
        instructions: str,
        payload: Mapping[str, Any],
        schema: type[T],
        model: str | None = None,
    ) -> LLMResult[T]:
        # Byte-count estimate plus allowance for provider framing. The provider
        # sets the output-token cap. Billing and tokenizer details vary by model.
        input_estimate = (
            len(
                (
                    instructions
                    + DATA_NOTICE
                    + json.dumps(payload, ensure_ascii=False)
                    + json.dumps(schema.model_json_schema(), ensure_ascii=False)
                ).encode()
            )
            + 256
        )
        reserved = await self._budget.reserve(
            llm_tokens=input_estimate + self._output_limit,
            estimated_cost_micros=self._cost(input_estimate, self._output_limit),
        )
        count(
            "engine_llm_estimated_cost_reserved_micros",
            value=self._cost(input_estimate, self._output_limit),
        )
        result = await self._provider.generate(
            task=task,
            instructions=instructions,
            payload=payload,
            schema=schema,
            model=model,
        )
        if result.input_tokens or result.output_tokens:
            count(
                "engine_llm_estimated_cost_reported_micros",
                value=self._cost(result.input_tokens, result.output_tokens),
            )
            await self._budget.reconcile(
                reserved,
                llm_tokens=result.input_tokens + result.output_tokens,
                estimated_cost_micros=self._cost(
                    result.input_tokens, result.output_tokens
                ),
            )
        elif self.name == "mock":
            await self._budget.reconcile(
                reserved, llm_tokens=0, estimated_cost_micros=0
            )
        return result
