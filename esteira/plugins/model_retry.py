"""Plugin de retentativa para respostas vazias ou malformadas do modelo Gemini.

Endereça um comportamento conhecido de modelos menores/rápidos após chamadas de
ferramentas (tool calls), onde o modelo encerra o turno sem conteúdo útil ou com
`MALFORMED_RESPONSE`.
"""

from __future__ import annotations

import logging
from typing import Optional

from google.adk.agents.base_agent import BaseAgent
from google.adk.agents.callback_context import CallbackContext
from google.adk.models.llm_request import LlmRequest
from google.adk.models.llm_response import LlmResponse
from google.adk.plugins import BasePlugin
from google.genai import types

logger = logging.getLogger(__name__)

_RETRIABLE_LLM_ERRORS = frozenset({"MALFORMED_RESPONSE", "MALFORMED_FUNCTION_CALL"})
_MAX_RETRIES = 4

_NUDGE = types.Content(
    role="user",
    parts=[
        types.Part(
            text=(
                "Sua resposta anterior veio vazia ou malformada. "
                "Responda novamente seguindo exatamente o schema JSON solicitado."
            )
        )
    ],
)


def _is_empty_response(llm_response: LlmResponse) -> bool:
    if llm_response.partial:
        return False
    if llm_response.error_code:
        return False
    if llm_response.content and llm_response.content.parts:
        for part in llm_response.content.parts:
            if getattr(part, "thought", False):
                continue
            if (
                part.text
                or part.function_call
                or part.function_response
                or part.inline_data
                or part.executable_code
                or part.code_execution_result
            ):
                return False
    return True


class ModelRetryPlugin(BasePlugin):
    """Retenta chamadas LLM que devolvem resposta vazia ou malformada."""

    def __init__(self, name: str = "model_retry_plugin") -> None:
        super().__init__(name=name)
        self._pending_requests: dict[str, LlmRequest] = {}

    async def before_model_callback(
        self,
        *,
        callback_context: CallbackContext,
        llm_request: LlmRequest,
    ) -> Optional[LlmResponse]:
        self._pending_requests[callback_context.invocation_id] = llm_request
        return None

    async def after_model_callback(
        self,
        *,
        callback_context: CallbackContext,
        llm_response: LlmResponse,
    ) -> Optional[LlmResponse]:
        llm_request = self._pending_requests.pop(
            callback_context.invocation_id, None
        )
        code = getattr(llm_response.error_code, "name", llm_response.error_code)
        if (
            code not in _RETRIABLE_LLM_ERRORS
            and not _is_empty_response(llm_response)
        ) or llm_request is None:
            return None

        retry_request = llm_request.model_copy(deep=True)
        retry_request.contents = list(retry_request.contents or []) + [_NUDGE]
        llm = callback_context._invocation_context.agent.canonical_model  # type: ignore[attr-defined]

        for attempt in range(1, _MAX_RETRIES + 1):
            logger.warning(
                "Resposta LLM %s; retentativa %d/%d",
                code or "vazia",
                attempt,
                _MAX_RETRIES,
            )
            final_response: LlmResponse | None = None
            async for response in llm.generate_content_async(
                retry_request, stream=False
            ):
                final_response = response
            if (
                final_response is not None
                and not final_response.error_code
                and not _is_empty_response(final_response)
            ):
                return final_response

        return None

    async def after_agent_callback(
        self,
        *,
        agent: BaseAgent,
        callback_context: CallbackContext,
    ) -> Optional[types.Content]:
        self._pending_requests.pop(callback_context.invocation_id, None)
        return None
