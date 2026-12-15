"""Schemas Pydantic do contrato HTTP da API da esteira de acessos."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class AbrirPedidoRequest(BaseModel):
    texto: str = Field(
        min_length=1,
        description="Pedido de admissão ou desligamento em texto livre (português).",
    )


class ResponderPendenciaRequest(BaseModel):
    pendencia_id: str = Field(
        min_length=1,
        description="Identificador da pendência ativa retornada pela API.",
    )
    resposta: dict[str, Any] = Field(
        description=(
            "Payload da resposta: {'texto': '...'} para dado_faltante ou "
            "{'aprovado': true|false} para aprovacao."
        ),
    )


class AcessosResponse(BaseModel):
    criados: list[str] = Field(default_factory=list)
    revogados: list[str] = Field(default_factory=list)


class PedidoResponse(BaseModel):
    pedido_id: str
    situacao: Literal["aguardando_resposta", "concluido", "falhou"]
    pendencia: dict[str, Any] | None = None
    pedido: dict[str, Any] | None = None
    acessos: AcessosResponse = Field(default_factory=AcessosResponse)


class ItemTrilhaResponse(BaseModel):
    horario: str
    etapa: str
    detalhe: Any
