"""API FastAPI da esteira de acessos da Nimbus (http://localhost:8000)."""

from __future__ import annotations

from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI, HTTPException

from esteira.api.schemas import (
    AbrirPedidoRequest,
    ItemTrilhaResponse,
    PedidoResponse,
    ResponderPendenciaRequest,
)
from esteira.api.service import (
    EsteiraService,
    PedidoNaoEncontradoError,
    PendenciaConflitoError,
    RespostaInvalidaError,
)
from esteira.config import API_HOST, API_PORT


def criar_app(service: EsteiraService | None = None) -> FastAPI:
    instancia_service = service

    @asynccontextmanager
    async def lifespan(app_inst: FastAPI):
        nonlocal instancia_service
        if instancia_service is None:
            instancia_service = EsteiraService()
        app_inst.state.service = instancia_service
        yield
        await instancia_service.fechar()

    api = FastAPI(
        title="Esteira de Acessos da Nimbus",
        description=(
            "API para admissão e desligamento automatizados com Google ADK, "
            "diretório via MCP, política determinística e aprovação humana."
        ),
        lifespan=lifespan,
    )

    def _service() -> EsteiraService:
        nonlocal instancia_service
        if not hasattr(api.state, "service"):
            if instancia_service is None:
                instancia_service = EsteiraService()
            api.state.service = instancia_service
        return api.state.service

    @api.post("/pedidos", status_code=201, response_model=PedidoResponse)
    async def abrir_pedido(corpo: AbrirPedidoRequest) -> PedidoResponse:
        resultado = await _service().abrir_pedido(corpo.texto)
        return PedidoResponse.model_validate(resultado)

    @api.post(
        "/pedidos/{pedido_id}/respostas",
        status_code=200,
        response_model=PedidoResponse,
    )
    async def responder_pendencia(
        pedido_id: str,
        corpo: ResponderPendenciaRequest,
    ) -> PedidoResponse:
        try:
            resultado = await _service().responder_pendencia(
                pedido_id, corpo.pendencia_id, corpo.resposta
            )
        except PedidoNaoEncontradoError as erro:
            raise HTTPException(status_code=404, detail=str(erro)) from erro
        except PendenciaConflitoError as erro:
            raise HTTPException(status_code=409, detail=str(erro)) from erro
        except RespostaInvalidaError as erro:
            raise HTTPException(status_code=422, detail=str(erro)) from erro
        return PedidoResponse.model_validate(resultado)

    @api.get(
        "/pedidos/{pedido_id}",
        status_code=200,
        response_model=PedidoResponse,
    )
    async def consultar_pedido(pedido_id: str) -> PedidoResponse:
        try:
            resultado = await _service().consultar_pedido(pedido_id)
        except PedidoNaoEncontradoError as erro:
            raise HTTPException(status_code=404, detail=str(erro)) from erro
        return PedidoResponse.model_validate(resultado)

    @api.get(
        "/pedidos/{pedido_id}/trilha",
        status_code=200,
        response_model=list[ItemTrilhaResponse],
    )
    async def consultar_trilha(pedido_id: str) -> list[ItemTrilhaResponse]:
        try:
            trilha = await _service().consultar_trilha(pedido_id)
        except PedidoNaoEncontradoError as erro:
            raise HTTPException(status_code=404, detail=str(erro)) from erro
        return [ItemTrilhaResponse.model_validate(item) for item in trilha]

    return api


app = criar_app()


def main() -> None:
    print(f"Esteira de acessos da Nimbus em http://localhost:{API_PORT}")
    uvicorn.run("esteira.api.app:app", host=API_HOST, port=API_PORT)


if __name__ == "__main__":
    main()
