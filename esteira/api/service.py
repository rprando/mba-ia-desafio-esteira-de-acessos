"""Orquestração entre FastAPI, Google ADK (App, Runner, SqliteSessionService) e SQLite."""

from __future__ import annotations

import logging
import uuid
from pathlib import Path
from typing import Any

from google.adk import Runner, Workflow
from google.adk.apps import App
from google.adk.sessions import Session
from google.adk.sessions.sqlite_session_service import SqliteSessionService
from google.genai import types

from esteira.config import (
    ADK_SESSIONS_DB_PATH,
    APP_NAME,
    DATA_DIR,
    DEFAULT_USER_ID,
)
from esteira.plugins.auditoria import AuditoriaPlugin
from esteira.plugins.model_retry import ModelRetryPlugin
from esteira.storage import EsteiraStorage, storage as default_storage
from esteira.workflow.grafo import esteira_workflow

logger = logging.getLogger(__name__)

REQUEST_INPUT_NAME = "adk_request_input"


class PedidoNaoEncontradoError(LookupError):
    """Pedido não localizado no banco."""


class PendenciaConflitoError(RuntimeError):
    """Não existe pendência ativa com o identificador informado."""


class RespostaInvalidaError(ValueError):
    """Corpo da resposta incompatível com o tipo de pendência ativa."""


def _encontrar_interrupt_pendente(sessao: Session) -> tuple[str, str] | None:
    """Retorna `(interrupt_id, mensagem)` do `adk_request_input` ainda sem resposta."""
    pendentes: dict[str, str] = {}
    for event in sessao.events:
        if not event.content or not event.content.parts:
            continue
        for part in event.content.parts:
            fc = part.function_call
            if fc and fc.name == REQUEST_INPUT_NAME and fc.id:
                pendentes[fc.id] = str((fc.args or {}).get("message", ""))
            fr = part.function_response
            if fr and fr.name == REQUEST_INPUT_NAME and fr.id:
                pendentes.pop(fr.id, None)
    if not pendentes:
        return None
    interrupt_id, mensagem = list(pendentes.items())[-1]
    return interrupt_id, mensagem


class EsteiraService:
    """Driver da esteira que coordena Runner, persistência de sessão e retomada HITL."""

    def __init__(
        self,
        *,
        workflow: Workflow | None = None,
        sessions_db_path: Path | None = None,
        storage_inst: EsteiraStorage | None = None,
    ) -> None:
        self.storage = storage_inst or default_storage
        self.sessions_db_path = sessions_db_path or ADK_SESSIONS_DB_PATH
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        self.sessions_db_path.parent.mkdir(parents=True, exist_ok=True)
        self.storage.inicializar()

        self.session_service = SqliteSessionService(str(self.sessions_db_path))
        self.adk_app = App(
            root_agent=workflow or esteira_workflow,
            name=APP_NAME,
            plugins=[ModelRetryPlugin(), AuditoriaPlugin()],
        )
        self.runner = Runner(
            app=self.adk_app,
            session_service=self.session_service,
        )

    async def fechar(self) -> None:
        try:
            await self.runner.close()
        except Exception:
            logger.debug("Erro ao encerrar runner ADK", exc_info=True)

    async def _executar_e_sincronizar(
        self,
        pedido_id: str,
        conteudo: types.Content,
    ) -> dict[str, Any]:
        try:
            async for _ in self.runner.run_async(
                session_id=pedido_id,
                user_id=DEFAULT_USER_ID,
                new_message=conteudo,
            ):
                pass
        except Exception as erro:
            logger.exception("Falha ao processar pedido %s", pedido_id)
            await self.storage.atualizar_pedido(
                pedido_id,
                situacao="falhou",
                pendencia=None,
            )
            await self.storage.registrar_trilha(
                pedido_id,
                "pedido_falhou",
                {"erro": str(erro), "tipo_erro": type(erro).__name__},
            )
            pedido_erro = await self.storage.obter_pedido(pedido_id)
            assert pedido_erro is not None
            return pedido_erro

        sessao_pos = await self.session_service.get_session(
            app_name=self.runner.app_name,
            user_id=DEFAULT_USER_ID,
            session_id=pedido_id,
        )
        pendente = (
            _encontrar_interrupt_pendente(sessao_pos) if sessao_pos else None
        )

        if pendente is not None:
            interrupt_id, msg_interrupt = pendente
            pedido_db = await self.storage.obter_pedido(pedido_id)
            meta_state = (
                sessao_pos.state.get("pendencia_meta") if sessao_pos else None
            )
            meta_base: dict[str, Any] = {}
            if isinstance(meta_state, dict):
                meta_base = dict(meta_state)
            elif pedido_db and isinstance(pedido_db.get("pendencia"), dict):
                meta_base = dict(pedido_db["pendencia"])

            pendencia_final: dict[str, Any] = {
                "id": interrupt_id,
                "tipo": meta_base.get("tipo", "dado_faltante"),
                "mensagem": meta_base.get("mensagem") or msg_interrupt,
            }
            if pendencia_final["tipo"] == "aprovacao":
                if "gestor" in meta_base:
                    pendencia_final["gestor"] = meta_base["gestor"]
                if "acessos_sensiveis" in meta_base:
                    pendencia_final["acessos_sensiveis"] = meta_base[
                        "acessos_sensiveis"
                    ]

            await self.storage.atualizar_pedido(
                pedido_id,
                situacao="aguardando_resposta",
                pendencia=pendencia_final,
            )
        else:
            pedido_db = await self.storage.obter_pedido(pedido_id)
            if pedido_db and pedido_db["situacao"] == "aguardando_resposta":
                await self.storage.atualizar_pedido(
                    pedido_id,
                    situacao="falhou",
                    pendencia=None,
                )

        resultado = await self.storage.obter_pedido(pedido_id)
        assert resultado is not None
        return resultado

    async def abrir_pedido(self, texto: str) -> dict[str, Any]:
        pedido_id = str(uuid.uuid4())
        texto_limpo = texto.strip()
        await self.storage.criar_pedido(pedido_id, texto_limpo)
        await self.storage.registrar_trilha(
            pedido_id,
            "pedido_recebido",
            {"texto": texto_limpo},
        )

        await self.session_service.create_session(
            app_name=self.runner.app_name,
            user_id=DEFAULT_USER_ID,
            session_id=pedido_id,
            state={
                "pedido_id": pedido_id,
                "texto_original": texto_limpo,
                "historico_rh": f"Pedido inicial do RH: {texto_limpo}",
                "catalogo_mcp": "",
            },
        )

        conteudo = types.Content(
            role="user",
            parts=[types.Part.from_text(text=texto_limpo)],
        )
        return await self._executar_e_sincronizar(pedido_id, conteudo)

    async def responder_pendencia(
        self,
        pedido_id: str,
        pendencia_id: str,
        resposta: dict[str, Any],
    ) -> dict[str, Any]:
        pedido_atual = await self.storage.obter_pedido(pedido_id)
        if pedido_atual is None:
            raise PedidoNaoEncontradoError(
                f"Pedido {pedido_id} não encontrado."
            )

        pendencia_atual = pedido_atual.get("pendencia")
        sessao = await self.session_service.get_session(
            app_name=self.runner.app_name,
            user_id=DEFAULT_USER_ID,
            session_id=pedido_id,
        )
        interrupt = _encontrar_interrupt_pendente(sessao) if sessao else None

        if (
            pedido_atual["situacao"] != "aguardando_resposta"
            or not isinstance(pendencia_atual, dict)
            or pendencia_atual.get("id") != pendencia_id
            or interrupt is None
            or interrupt[0] != pendencia_id
        ):
            raise PendenciaConflitoError(
                f"Não existe pendência ativa com id '{pendencia_id}' no pedido {pedido_id}."
            )

        tipo_pendencia = pendencia_atual.get("tipo")
        if tipo_pendencia == "aprovacao":
            if "aprovado" not in resposta or not isinstance(
                resposta["aprovado"], bool
            ):
                raise RespostaInvalidaError(
                    "Pendência de aprovação exige {'aprovado': true|false}."
                )
            payload_resume: dict[str, Any] = {"aprovado": resposta["aprovado"]}
        else:
            if (
                "texto" not in resposta
                or not isinstance(resposta["texto"], str)
                or not resposta["texto"].strip()
            ):
                raise RespostaInvalidaError(
                    "Pendência de dado faltante exige {'texto': '...'}."
                )
            payload_resume = {"texto": resposta["texto"].strip()}

        conteudo_resume = types.Content(
            role="user",
            parts=[
                types.Part(
                    function_response=types.FunctionResponse(
                        id=pendencia_id,
                        name=REQUEST_INPUT_NAME,
                        response=payload_resume,
                    )
                )
            ],
        )
        return await self._executar_e_sincronizar(pedido_id, conteudo_resume)

    async def consultar_pedido(self, pedido_id: str) -> dict[str, Any]:
        pedido = await self.storage.obter_pedido(pedido_id)
        if pedido is None:
            raise PedidoNaoEncontradoError(
                f"Pedido {pedido_id} não encontrado."
            )
        return pedido

    async def consultar_trilha(self, pedido_id: str) -> list[dict[str, Any]]:
        trilha = await self.storage.obter_trilha(pedido_id)
        if trilha is None:
            raise PedidoNaoEncontradoError(
                f"Pedido {pedido_id} não encontrado."
            )
        return trilha
