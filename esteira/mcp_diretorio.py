"""Integração com o diretório da Nimbus exclusivamente via servidor MCP.

Fornece:
- `criar_toolset_diretorio()`: `McpToolset` do Google ADK para o agente leitor.
- `ClienteDiretorioMCP`: cliente MCP assíncrono (`streamable_http_client`) usado
  pelo nó determinístico de validação, garantindo que nenhuma leitura direta de
  arquivo local de diretório exista na solução e que toda consulta fique registrada
  em `var/diretorio-consultas.log`.
"""

from __future__ import annotations

import json
from typing import Any

from google.adk.tools.mcp_tool.mcp_session_manager import (
    StreamableHTTPServerParams,
)
from google.adk.tools.mcp_tool.mcp_toolset import McpToolset
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from esteira.config import NIMBUS_DIRETORIO_MCP_URL


def criar_toolset_diretorio(
    url: str = NIMBUS_DIRETORIO_MCP_URL,
) -> McpToolset:
    """Cria o McpToolset conectado ao servidor MCP do diretório da Nimbus."""
    return McpToolset(
        connection_params=StreamableHTTPServerParams(url=url),
        tool_filter=[
            "listar_times",
            "consultar_time",
            "listar_cargos",
            "consultar_colaborador",
        ],
    )


def _extrair_json_resultado(resultado: Any) -> dict[str, Any]:
    structured = getattr(resultado, "structuredContent", None)
    if isinstance(structured, dict):
        return structured
    for bloco in getattr(resultado, "content", []) or []:
        texto = getattr(bloco, "text", None)
        if texto:
            try:
                parsed = json.loads(texto)
                if isinstance(parsed, dict):
                    return parsed
            except json.JSONDecodeError:
                pass
    raise RuntimeError(f"Resposta MCP inesperada do diretório: {resultado!r}")


class ClienteDiretorioMCP:
    """Cliente MCP somente leitura para validação determinística no workflow."""

    def __init__(self, url: str = NIMBUS_DIRETORIO_MCP_URL) -> None:
        self.url = url

    async def _chamar_tool(
        self, nome: str, argumentos: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        async with streamable_http_client(self.url) as (read_stream, write_stream, _):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                resultado = await session.call_tool(nome, argumentos or {})
                return _extrair_json_resultado(resultado)

    async def listar_times(self) -> list[dict[str, Any]]:
        dados = await self._chamar_tool("listar_times")
        return list(dados.get("times", []))

    async def consultar_time(self, nome_ou_id: str) -> dict[str, Any]:
        return await self._chamar_tool(
            "consultar_time", {"nome_ou_id": nome_ou_id}
        )

    async def listar_cargos(self) -> dict[str, Any]:
        return await self._chamar_tool("listar_cargos")

    async def consultar_colaborador(self, nome_ou_email: str) -> dict[str, Any]:
        return await self._chamar_tool(
            "consultar_colaborador", {"nome_ou_email": nome_ou_email}
        )


diretorio_mcp = ClienteDiretorioMCP()
