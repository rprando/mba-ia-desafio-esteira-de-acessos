"""Plugin ADK de auditoria integrado à persistência SQLite.

Captura:
- chamadas de ferramentas MCP feitas pelo agente (`after_tool_callback`);
- conclusão do agente `leitor_pedido` (`after_agent_callback`), gravando a saída
  estruturada mesmo sem depender de callback de saída de nó (comportamento do
  ADK em que a saída de um Agent não chega ao plugin como saída de nó).
"""

from __future__ import annotations

from typing import Any, Optional

from google.adk.agents.base_agent import BaseAgent
from google.adk.agents.callback_context import CallbackContext
from google.adk.plugins import BasePlugin
from google.adk.tools.base_tool import BaseTool
from google.adk.tools.tool_context import ToolContext
from google.genai import types

from esteira.storage import storage


def _resumir_resultado_tool(result: Any) -> Any:
    if isinstance(result, dict):
        return result
    if hasattr(result, "model_dump"):
        return result.model_dump()
    return str(result)


class AuditoriaPlugin(BasePlugin):
    """Registra eventos de ferramentas e agentes na trilha de auditoria persistente."""

    def __init__(self, name: str = "auditoria_plugin") -> None:
        super().__init__(name=name)

    async def after_tool_callback(
        self,
        *,
        tool: BaseTool,
        tool_args: dict[str, Any],
        tool_context: ToolContext,
        result: dict,
    ) -> Optional[dict]:
        if tool.name == "set_model_response":
            return None
        pedido_id = tool_context.state.get("pedido_id")
        if pedido_id:
            await storage.registrar_trilha(
                pedido_id,
                "consulta_diretorio_mcp",
                {
                    "origem": "agente_leitor",
                    "ferramenta": tool.name,
                    "argumentos": tool_args,
                    "resultado": _resumir_resultado_tool(result),
                },
            )
        return None

    async def after_agent_callback(
        self,
        *,
        agent: BaseAgent,
        callback_context: CallbackContext,
    ) -> Optional[types.Content]:
        if agent.name != "leitor_pedido":
            return None
        pedido_id = callback_context.state.get("pedido_id")
        extraido = callback_context.state.get("pedido_extraido")
        if pedido_id and extraido is not None:
            payload = (
                extraido.model_dump()
                if hasattr(extraido, "model_dump")
                else extraido
            )
            await storage.registrar_trilha(
                pedido_id,
                "extracao_agente",
                {
                    "agente": agent.name,
                    "pedido_extraido": payload,
                },
            )
        return None
