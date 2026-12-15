"""Nós determinísticos do Workflow da esteira de acessos da Nimbus.

Separação de responsabilidades:
- Validação de time, cargo, nível e colaborador via cliente MCP do diretório.
- Cálculo de acessos 100% em código a partir de `dados/politica.json`.
- Provisionamento e revogação em 4 ramos paralelos com `RetryConfig` nativo do ADK
  e cliente HTTP assíncrono idempotente.
- Pausa humana (`RequestInput`) para dados faltantes/inválidos do RH e para
  aprovação do gestor nos acessos sensíveis.
"""

from __future__ import annotations

import json
from typing import Any

from google.adk import Context, Event
from google.adk.events import EventActions, RequestInput
from google.adk.workflow import RetryConfig, node

from esteira.dominio import (
    PedidoExtraido,
    PlanoAcessos,
    gerar_email_corporativo,
    normalizar_texto,
)
from esteira.mcp_diretorio import diretorio_mcp
from esteira.politica import calcular_plano_admissao, listar_universo_politica
from esteira.sistemas_client import (
    ErroTransitorioSistema,
    provisionar_chat,
    provisionar_email,
    provisionar_github,
    provisionar_nuvem,
    revogar_chat,
    revogar_email,
    revogar_github,
    revogar_nuvem,
)
from esteira.storage import storage

RETRY_SISTEMAS = RetryConfig(
    max_attempts=8,
    initial_delay=0.2,
    max_delay=1.5,
    backoff_factor=1.5,
    jitter=0.1,
    exceptions=[ErroTransitorioSistema],
)

_SINONIMOS_NIVEL = {
    "junior": "junior",
    "jr": "junior",
    "pleno": "pleno",
    "plena": "pleno",
    "pl": "pleno",
    "senior": "senior",
    "sr": "senior",
}

_SINONIMOS_CARGO = {
    "engenheira de software": "engenheiro-de-software",
    "engenheiro de software": "engenheiro-de-software",
    "engenheira-de-software": "engenheiro-de-software",
    "engenheiro-de-software": "engenheiro-de-software",
    "engenheira de dados": "engenheiro-de-dados",
    "engenheiro de dados": "engenheiro-de-dados",
    "engenheira-de-dados": "engenheiro-de-dados",
    "engenheiro-de-dados": "engenheiro-de-dados",
    "analista de produto": "analista-de-produto",
    "analista-de-produto": "analista-de-produto",
}


def _parse_pedido_extraido(
    node_input: Any, fallback_state: Any
) -> PedidoExtraido:
    for candidato in (node_input, fallback_state):
        if candidato is None:
            continue
        if isinstance(candidato, PedidoExtraido):
            return candidato
        if isinstance(candidato, dict):
            return PedidoExtraido.model_validate(candidato)
        if isinstance(candidato, str):
            texto = candidato.strip()
            if texto.startswith("```"):
                linhas = texto.splitlines()
                texto = "\n".join(
                    l for l in linhas if not l.strip().startswith("```")
                ).strip()
            try:
                return PedidoExtraido.model_validate_json(texto)
            except Exception:
                try:
                    return PedidoExtraido.model_validate(json.loads(texto))
                except Exception:
                    continue
    return PedidoExtraido()


def _resolver_cargo(
    valor: str | None, cargos_mcp: list[dict[str, Any]]
) -> str | None:
    if not valor or not valor.strip():
        return None
    norm = normalizar_texto(valor)
    ids_validos = {c["id"]: c["id"] for c in cargos_mcp}
    nomes_validos = {normalizar_texto(c["nome"]): c["id"] for c in cargos_mcp}
    if norm in ids_validos:
        return ids_validos[norm]
    if norm in nomes_validos:
        return nomes_validos[norm]
    candidato = _SINONIMOS_CARGO.get(norm)
    if candidato and candidato in ids_validos:
        return candidato
    return None


def _resolver_nivel(valor: str | None, niveis_mcp: list[str]) -> str | None:
    if not valor or not valor.strip():
        return None
    norm = normalizar_texto(valor)
    niveis_set = {normalizar_texto(n): n for n in niveis_mcp}
    if norm in niveis_set:
        return niveis_set[norm]
    candidato = _SINONIMOS_NIVEL.get(norm)
    if candidato and candidato in niveis_set:
        return niveis_set[candidato]
    return None


@node
async def preparar_contexto_node(ctx: Context):
    """Inicializa o histórico do RH e carrega o catálogo oficial via servidor MCP."""
    texto_original = ctx.state.get("texto_original", "")
    if not ctx.state.get("historico_rh"):
        ctx.state["historico_rh"] = f"Pedido inicial do RH: {texto_original}"

    # Consulta única via MCP para evitar múltiplas rodadas de tool-calling no LLM
    times = await diretorio_mcp.listar_times()
    dados_cargos = await diretorio_mcp.listar_cargos()
    times_fmt = ", ".join(f"{t['id']} ({t['nome']})" for t in times)
    cargos_fmt = ", ".join(
        f"{c['id']} ({c['nome']})" for c in dados_cargos.get("cargos", [])
    )
    niveis_fmt = ", ".join(dados_cargos.get("niveis", []))
    ctx.state["catalogo_mcp"] = (
        f"- Times válidos: {times_fmt}\n"
        f"- Cargos válidos: {cargos_fmt}\n"
        f"- Níveis válidos: {niveis_fmt}"
    )
    return Event(output=ctx.state["historico_rh"])


@node
async def validar_pedido_node(ctx: Context, node_input: Any = None):
    """Valida deterministicamente via servidor MCP os campos extraídos pelo agente.

    Se faltar algum dado ou se time, cargo, nível ou colaborador não existirem
    no diretório, direciona para `pedir_dados` sem provisionar nada.
    """
    pedido_id = ctx.state["pedido_id"]
    extraido = _parse_pedido_extraido(
        node_input, ctx.state.get("pedido_extraido")
    )

    # Normaliza espaços vazios para None
    pessoa_raw = (extraido.pessoa or "").strip() or None
    time_raw = (extraido.time or "").strip() or None
    cargo_raw = (extraido.cargo or "").strip() or None
    nivel_raw = (extraido.nivel or "").strip() or None

    if extraido.tipo not in ("admissao", "desligamento"):
        mensagem = (
            "Não ficou claro se o pedido é de admissão ou desligamento. "
            "Pode confirmar o tipo de solicitação?"
        )
        ctx.state["pendencia_mensagem"] = mensagem
        ctx.state["pendencia_motivo"] = "tipo_faltante"
        await storage.atualizar_pedido(
            pedido_id,
            pedido=extraido.model_dump(),
        )
        return Event(actions=EventActions(route="pedir_dados"))

    if extraido.tipo == "desligamento":
        if not pessoa_raw:
            mensagem = "Qual é o nome completo ou e-mail do colaborador que será desligado?"
            ctx.state["pendencia_mensagem"] = mensagem
            ctx.state["pendencia_motivo"] = "pessoa_faltante"
            await storage.atualizar_pedido(
                pedido_id,
                pedido={"tipo": "desligamento", "pessoa": None},
            )
            return Event(actions=EventActions(route="pedir_dados"))

        colaborador = await diretorio_mcp.consultar_colaborador(pessoa_raw)
        await storage.registrar_trilha(
            pedido_id,
            "validacao_mcp",
            {
                "ferramenta": "consultar_colaborador",
                "argumentos": {"nome_ou_email": pessoa_raw},
                "encontrado": colaborador.get("encontrado", False),
            },
        )
        if not colaborador.get("encontrado"):
            mensagem = (
                f"Não encontrei '{pessoa_raw}' no diretório da Nimbus. "
                "Informe o nome completo ou e-mail de um colaborador cadastrado."
            )
            ctx.state["pendencia_mensagem"] = mensagem
            ctx.state["pendencia_motivo"] = "colaborador_inexistente"
            await storage.atualizar_pedido(
                pedido_id,
                pedido={"tipo": "desligamento", "pessoa": pessoa_raw},
            )
            return Event(actions=EventActions(route="pedir_dados"))

        pedido_validado = {
            "tipo": "desligamento",
            "pessoa": colaborador["nome"],
            "time": colaborador.get("time"),
            "cargo": colaborador.get("cargo"),
            "nivel": colaborador.get("nivel"),
        }
        email_pessoa = colaborador["email"]
        ctx.state["pedido_validado"] = pedido_validado
        ctx.state["email_pessoa"] = email_pessoa

        await storage.atualizar_pedido(pedido_id, pedido=pedido_validado)
        await storage.registrar_trilha(
            pedido_id,
            "pedido_estruturado",
            {**pedido_validado, "email": email_pessoa},
        )
        return Event(actions=EventActions(route="desligamento"))

    # --- ADMISSÃO ---
    pendencias: list[str] = []
    motivos: list[str] = []

    email_pessoa: str | None = None
    if not pessoa_raw:
        pendencias.append("Qual é o nome completo da pessoa que está sendo admitida?")
        motivos.append("pessoa_faltante")
    else:
        try:
            email_pessoa = gerar_email_corporativo(pessoa_raw)
        except ValueError:
            pendencias.append(
                f"Informe o nome e sobrenome completos de '{pessoa_raw}' para gerar o e-mail corporativo."
            )
            motivos.append("pessoa_incompleta")

    # Valida time via MCP
    time_id: str | None = None
    gestor_info: dict[str, Any] | None = None
    times_disponiveis = await diretorio_mcp.listar_times()
    nomes_times = ", ".join(t["nome"] for t in times_disponiveis)

    if not time_raw:
        sujeito = pessoa_raw or "a pessoa"
        pendencias.append(
            f"Qual é o time de {sujeito}? Times disponíveis: {nomes_times}."
        )
        motivos.append("time_faltante")
    else:
        resp_time = await diretorio_mcp.consultar_time(time_raw)
        await storage.registrar_trilha(
            pedido_id,
            "validacao_mcp",
            {
                "ferramenta": "consultar_time",
                "argumentos": {"nome_ou_id": time_raw},
                "encontrado": resp_time.get("encontrado", False),
            },
        )
        if resp_time.get("encontrado"):
            time_id = resp_time["id"]
            gestor_info = resp_time["gestor"]
        else:
            pendencias.append(
                f"O time '{time_raw}' não existe no diretório da Nimbus. "
                f"Qual é o time correto? Times disponíveis: {nomes_times}."
            )
            motivos.append("time_inexistente")

    # Valida cargo e nível via MCP
    dados_cargos = await diretorio_mcp.listar_cargos()
    cargos_mcp = dados_cargos.get("cargos", [])
    niveis_mcp = dados_cargos.get("niveis", [])

    cargo_id = _resolver_cargo(cargo_raw, cargos_mcp)
    if not cargo_raw:
        nomes_cargos = ", ".join(c["nome"] for c in cargos_mcp)
        pendencias.append(
            f"Qual é o cargo? Cargos disponíveis: {nomes_cargos}."
        )
        motivos.append("cargo_faltante")
    elif cargo_id is None:
        nomes_cargos = ", ".join(c["nome"] for c in cargos_mcp)
        pendencias.append(
            f"O cargo '{cargo_raw}' não existe no diretório da Nimbus. "
            f"Cargos disponíveis: {nomes_cargos}."
        )
        motivos.append("cargo_inexistente")

    nivel_id = _resolver_nivel(nivel_raw, niveis_mcp)
    if not nivel_raw:
        pendencias.append(
            f"Qual é o nível? Níveis disponíveis: {', '.join(niveis_mcp)}."
        )
        motivos.append("nivel_faltante")
    elif nivel_id is None:
        pendencias.append(
            f"O nível '{nivel_raw}' não existe no diretório da Nimbus. "
            f"Níveis disponíveis: {', '.join(niveis_mcp)}."
        )
        motivos.append("nivel_inexistente")

    pedido_parcial = {
        "tipo": "admissao",
        "pessoa": pessoa_raw,
        "time": time_id,
        "cargo": cargo_id,
        "nivel": nivel_id,
    }
    await storage.atualizar_pedido(pedido_id, pedido=pedido_parcial)

    if pendencias:
        ctx.state["pendencia_mensagem"] = " ".join(pendencias)
        ctx.state["pendencia_motivo"] = ", ".join(motivos)
        return Event(actions=EventActions(route="pedir_dados"))

    ctx.state["pedido_validado"] = pedido_parcial
    ctx.state["email_pessoa"] = email_pessoa
    ctx.state["gestor"] = gestor_info

    await storage.registrar_trilha(
        pedido_id,
        "pedido_estruturado",
        {
            **pedido_parcial,
            "email": email_pessoa,
            "gestor": gestor_info,
        },
    )
    return Event(actions=EventActions(route="admissao"))


@node
async def aguardar_dados_rh_node(ctx: Context):
    """Pausa o workflow pedindo ao RH os dados faltantes ou corrigidos."""
    pedido_id = ctx.state["pedido_id"]
    mensagem = ctx.state["pendencia_mensagem"]
    motivo = ctx.state.get("pendencia_motivo", "dado_faltante")

    pendencia_meta = {
        "tipo": "dado_faltante",
        "mensagem": mensagem,
    }
    ctx.state["pendencia_meta"] = pendencia_meta
    await storage.atualizar_pedido(
        pedido_id,
        situacao="aguardando_resposta",
        pendencia=pendencia_meta,
    )
    await storage.registrar_trilha(
        pedido_id,
        "pergunta_rh",
        {"tipo": "dado_faltante", "motivo": motivo, "mensagem": mensagem},
    )

    return RequestInput(
        message=mensagem,
        response_schema={
            "type": "object",
            "properties": {"texto": {"type": "string"}},
            "required": ["texto"],
        },
    )


@node
async def incorporar_resposta_rh_node(ctx: Context, node_input: Any):
    """Incorpora a resposta textual do RH no histórico para nova leitura e validação."""
    pedido_id = ctx.state["pedido_id"]
    if isinstance(node_input, dict):
        texto = str(node_input.get("texto", "")).strip()
    else:
        texto = str(node_input or "").strip()

    historico = ctx.state.get("historico_rh", "")
    ctx.state["historico_rh"] = f"{historico}\nResposta do RH: {texto}"
    ctx.state["pendencia_meta"] = None

    await storage.atualizar_pedido(pedido_id, pendencia=None)
    await storage.registrar_trilha(
        pedido_id,
        "resposta_rh",
        {"texto": texto},
    )
    return Event(output=texto)


# --------------------------------------------------------------------------- #
# Garantia 1: Política determinística em código                               #
# --------------------------------------------------------------------------- #


@node
async def calcular_politica_node(ctx: Context):
    """Calcula acessos não sensíveis e sensíveis a partir de `dados/politica.json`."""
    pedido_id = ctx.state["pedido_id"]
    pedido = ctx.state["pedido_validado"]
    email_pessoa = ctx.state["email_pessoa"]

    nao_sensiveis, sensiveis = calcular_plano_admissao(
        time=pedido["time"],
        nivel=pedido["nivel"],
    )
    ctx.state["plano_nao_sensivel"] = nao_sensiveis.model_dump()
    ctx.state["plano_sensivel"] = sensiveis.model_dump()

    await storage.registrar_trilha(
        pedido_id,
        "politica_aplicada",
        {
            "time": pedido["time"],
            "nivel": pedido["nivel"],
            "email": email_pessoa,
            "nao_sensiveis": nao_sensiveis.listar_itens(email_pessoa),
            "sensiveis": sensiveis.listar_itens(email_pessoa),
        },
    )
    return Event(
        output={
            "nao_sensiveis": nao_sensiveis.model_dump(),
            "sensiveis": sensiveis.model_dump(),
        }
    )


# --------------------------------------------------------------------------- #
# Garantias 3 e 4: 4 ramos paralelos não-sensíveis com RetryConfig + idemp.   #
# --------------------------------------------------------------------------- #


@node(retry_config=RETRY_SISTEMAS)
async def prov_email_node(ctx: Context):
    pedido_id = ctx.state["pedido_id"]
    email_pessoa = ctx.state["email_pessoa"]
    plano = PlanoAcessos.model_validate(ctx.state["plano_nao_sensivel"])
    if not plano.email:
        return []
    criados = await provisionar_email(pedido_id, email_pessoa)
    await storage.registrar_acessos(pedido_id, criados=criados)
    return criados


@node(retry_config=RETRY_SISTEMAS)
async def prov_github_node(ctx: Context):
    pedido_id = ctx.state["pedido_id"]
    email_pessoa = ctx.state["email_pessoa"]
    plano = PlanoAcessos.model_validate(ctx.state["plano_nao_sensivel"])
    criados = await provisionar_github(
        pedido_id, email_pessoa, plano.times_github
    )
    await storage.registrar_acessos(pedido_id, criados=criados)
    return criados


@node(retry_config=RETRY_SISTEMAS)
async def prov_chat_node(ctx: Context):
    pedido_id = ctx.state["pedido_id"]
    email_pessoa = ctx.state["email_pessoa"]
    plano = PlanoAcessos.model_validate(ctx.state["plano_nao_sensivel"])
    criados = await provisionar_chat(pedido_id, email_pessoa, plano.canais)
    await storage.registrar_acessos(pedido_id, criados=criados)
    return criados


@node(retry_config=RETRY_SISTEMAS)
async def prov_nuvem_node(ctx: Context):
    pedido_id = ctx.state["pedido_id"]
    email_pessoa = ctx.state["email_pessoa"]
    plano = PlanoAcessos.model_validate(ctx.state["plano_nao_sensivel"])
    criados = await provisionar_nuvem(
        pedido_id, email_pessoa, plano.papeis_nuvem
    )
    await storage.registrar_acessos(pedido_id, criados=criados)
    return criados


# --------------------------------------------------------------------------- #
# Garantia 2: Portão de aprovação do gestor para acessos sensíveis            #
# --------------------------------------------------------------------------- #


@node
async def verificar_sensiveis_node(ctx: Context, node_input: Any = None):
    """Após os 4 ramos não-sensíveis terminarem, verifica se há acessos sensíveis."""
    plano_sensivel = PlanoAcessos.model_validate(ctx.state["plano_sensivel"])
    if plano_sensivel.vazio():
        return Event(actions=EventActions(route="sem_sensiveis"))
    return Event(actions=EventActions(route="com_sensiveis"))


@node
async def aguardar_aprovacao_gestor_node(ctx: Context):
    """Pausa o workflow aguardando aprovação do gestor para os acessos sensíveis."""
    pedido_id = ctx.state["pedido_id"]
    pedido = ctx.state["pedido_validado"]
    email_pessoa = ctx.state["email_pessoa"]
    gestor = ctx.state["gestor"]
    plano_sensivel = PlanoAcessos.model_validate(ctx.state["plano_sensivel"])
    acessos_sensiveis = plano_sensivel.listar_itens(email_pessoa)

    mensagem = (
        f"Os acessos sensíveis de {pedido['pessoa']} ({', '.join(acessos_sensiveis)}) "
        f"exigem aprovação de {gestor['nome']} ({gestor['email']})."
    )
    pendencia_meta = {
        "tipo": "aprovacao",
        "mensagem": mensagem,
        "gestor": gestor,
        "acessos_sensiveis": acessos_sensiveis,
    }
    ctx.state["pendencia_meta"] = pendencia_meta

    await storage.atualizar_pedido(
        pedido_id,
        situacao="aguardando_resposta",
        pendencia=pendencia_meta,
    )
    await storage.registrar_trilha(
        pedido_id,
        "aprovacao_solicitada",
        {
            "gestor": gestor,
            "acessos_sensiveis": acessos_sensiveis,
            "mensagem": mensagem,
        },
    )

    return RequestInput(
        message=mensagem,
        response_schema={
            "type": "object",
            "properties": {"aprovado": {"type": "boolean"}},
            "required": ["aprovado"],
        },
    )


@node
async def processar_decisao_gestor_node(ctx: Context, node_input: Any):
    """Registra a decisão do gestor e decide se provisiona os acessos sensíveis."""
    pedido_id = ctx.state["pedido_id"]
    gestor = ctx.state.get("gestor")
    email_pessoa = ctx.state["email_pessoa"]
    plano_sensivel = PlanoAcessos.model_validate(ctx.state["plano_sensivel"])
    acessos_sensiveis = plano_sensivel.listar_itens(email_pessoa)

    aprovado = (
        bool(node_input.get("aprovado", False))
        if isinstance(node_input, dict)
        else bool(node_input)
    )
    ctx.state["pendencia_meta"] = None
    ctx.state["aprovacao_gestor"] = aprovado

    await storage.atualizar_pedido(pedido_id, pendencia=None)
    await storage.registrar_trilha(
        pedido_id,
        "decisao_gestor",
        {
            "aprovado": aprovado,
            "gestor": gestor,
            "acessos_sensiveis": acessos_sensiveis,
        },
    )
    if aprovado:
        return Event(actions=EventActions(route="aprovado"))
    return Event(actions=EventActions(route="recusado"))


@node(retry_config=RETRY_SISTEMAS)
async def prov_email_sensivel_node(ctx: Context):
    pedido_id = ctx.state["pedido_id"]
    email_pessoa = ctx.state["email_pessoa"]
    plano = PlanoAcessos.model_validate(ctx.state["plano_sensivel"])
    if not plano.email:
        return []
    criados = await provisionar_email(pedido_id, email_pessoa)
    await storage.registrar_acessos(pedido_id, criados=criados)
    return criados


@node(retry_config=RETRY_SISTEMAS)
async def prov_github_sensivel_node(ctx: Context):
    pedido_id = ctx.state["pedido_id"]
    email_pessoa = ctx.state["email_pessoa"]
    plano = PlanoAcessos.model_validate(ctx.state["plano_sensivel"])
    criados = await provisionar_github(
        pedido_id, email_pessoa, plano.times_github
    )
    await storage.registrar_acessos(pedido_id, criados=criados)
    return criados


@node(retry_config=RETRY_SISTEMAS)
async def prov_chat_sensivel_node(ctx: Context):
    pedido_id = ctx.state["pedido_id"]
    email_pessoa = ctx.state["email_pessoa"]
    plano = PlanoAcessos.model_validate(ctx.state["plano_sensivel"])
    criados = await provisionar_chat(pedido_id, email_pessoa, plano.canais)
    await storage.registrar_acessos(pedido_id, criados=criados)
    return criados


@node(retry_config=RETRY_SISTEMAS)
async def prov_nuvem_sensivel_node(ctx: Context):
    pedido_id = ctx.state["pedido_id"]
    email_pessoa = ctx.state["email_pessoa"]
    plano = PlanoAcessos.model_validate(ctx.state["plano_sensivel"])
    criados = await provisionar_nuvem(
        pedido_id, email_pessoa, plano.papeis_nuvem
    )
    await storage.registrar_acessos(pedido_id, criados=criados)
    return criados


# --------------------------------------------------------------------------- #
# Garantia 5: Desligamento paralelo sem deixar sobras                         #
# --------------------------------------------------------------------------- #


@node
async def preparar_desligamento_node(ctx: Context):
    """Carrega todos os times e canais da política para varredura completa no desligamento."""
    pedido_id = ctx.state["pedido_id"]
    email_pessoa = ctx.state["email_pessoa"]
    todos_times, todos_canais = listar_universo_politica()
    ctx.state["universo_github"] = todos_times
    ctx.state["universo_canais"] = todos_canais

    await storage.registrar_trilha(
        pedido_id,
        "desligamento_planejado",
        {
            "email": email_pessoa,
            "times_github_verificados": todos_times,
            "canais_chat_verificados": todos_canais,
        },
    )
    return Event(
        output={
            "times_github": todos_times,
            "canais": todos_canais,
        }
    )


@node(retry_config=RETRY_SISTEMAS)
async def rev_email_node(ctx: Context):
    pedido_id = ctx.state["pedido_id"]
    email_pessoa = ctx.state["email_pessoa"]
    revogados = await revogar_email(pedido_id, email_pessoa)
    await storage.registrar_acessos(pedido_id, revogados=revogados)
    return revogados


@node(retry_config=RETRY_SISTEMAS)
async def rev_github_node(ctx: Context):
    pedido_id = ctx.state["pedido_id"]
    email_pessoa = ctx.state["email_pessoa"]
    todos_times = ctx.state["universo_github"]
    revogados = await revogar_github(pedido_id, email_pessoa, todos_times)
    await storage.registrar_acessos(pedido_id, revogados=revogados)
    return revogados


@node(retry_config=RETRY_SISTEMAS)
async def rev_chat_node(ctx: Context):
    pedido_id = ctx.state["pedido_id"]
    email_pessoa = ctx.state["email_pessoa"]
    todos_canais = ctx.state["universo_canais"]
    revogados = await revogar_chat(pedido_id, email_pessoa, todos_canais)
    await storage.registrar_acessos(pedido_id, revogados=revogados)
    return revogados


@node(retry_config=RETRY_SISTEMAS)
async def rev_nuvem_node(ctx: Context):
    pedido_id = ctx.state["pedido_id"]
    email_pessoa = ctx.state["email_pessoa"]
    revogados = await revogar_nuvem(pedido_id, email_pessoa)
    await storage.registrar_acessos(pedido_id, revogados=revogados)
    return revogados


# --------------------------------------------------------------------------- #
# Nó terminal                                                                 #
# --------------------------------------------------------------------------- #


@node
async def finalizar_pedido_node(ctx: Context, node_input: Any = None):
    """Encerra o pedido marcando situação `concluido` e registrando na trilha."""
    pedido_id = ctx.state["pedido_id"]
    ctx.state["pendencia_meta"] = None
    await storage.atualizar_pedido(
        pedido_id,
        situacao="concluido",
        pendencia=None,
    )
    estado_final = await storage.obter_pedido(pedido_id)
    await storage.registrar_trilha(
        pedido_id,
        "pedido_concluido",
        {
            "pedido": estado_final.get("pedido") if estado_final else None,
            "acessos": estado_final.get("acessos") if estado_final else None,
        },
    )
    return Event(message="Pedido concluído com sucesso.")
