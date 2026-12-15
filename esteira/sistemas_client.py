"""Cliente HTTP assíncrono e idempotente para os quatro sistemas da Nimbus.

Cada sistema trata chamadas repetidas de um jeito próprio:
- E-mail: recusa duplicado com 409 (tratar 201 e 409 como sucesso + GET prévio).
- GitHub: PUT naturalmente idempotente (200) + GET prévio.
- Chat: duplica sem chave; usa sempre `Idempotency-Key` determinística + GET prévio.
- Nuvem: duplica e não tem chave de idempotência; usa padrão Read-Before-Write
  (`GET /nuvem/papeis?email=...` antes de toda chamada `POST`), garantindo ZERO
  efeito `duplicado` mesmo quando o servidor aplica e devolve `504 grava_e_falha`.

Falhas transitórias (503, 504, 5xx, 429, erros de rede/timeout) levantam
`ErroTransitorioSistema`, permitindo que a `RetryConfig` nativa dos nós do
Google ADK retente com segurança sem criar duplicatas.
"""

from __future__ import annotations

from typing import Any

import httpx

from esteira.config import HTTP_TIMEOUT_SECONDS, NIMBUS_SISTEMAS_URL
from esteira.storage import storage

STATUS_TRANSITORIOS = frozenset({429, 500, 502, 503, 504})


class ErroTransitorioSistema(RuntimeError):
    """Erro transitório de um sistema da Nimbus passível de retentativa pelo ADK."""

    def __init__(self, sistema: str, operacao: str, detalhe: str) -> None:
        self.sistema = sistema
        self.operacao = operacao
        super().__init__(f"[{sistema}:{operacao}] {detalhe}")


def _criar_client(base_url: str = NIMBUS_SISTEMAS_URL) -> httpx.AsyncClient:
    return httpx.AsyncClient(base_url=base_url, timeout=HTTP_TIMEOUT_SECONDS)


async def _requisitar(
    client: httpx.AsyncClient,
    *,
    pedido_id: str,
    sistema: str,
    operacao: str,
    alvo: str,
    metodo: str,
    caminho: str,
    params: dict[str, Any] | None = None,
    json_body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    registrar_leitura: bool = False,
) -> httpx.Response:
    try:
        resposta = await client.request(
            metodo,
            caminho,
            params=params,
            json=json_body,
            headers=headers,
        )
    except (
        httpx.TimeoutException,
        httpx.ConnectError,
        httpx.NetworkError,
        httpx.RemoteProtocolError,
    ) as erro:
        await storage.registrar_trilha(
            pedido_id,
            "chamada_sistema",
            {
                "sistema": sistema,
                "operacao": operacao,
                "alvo": alvo,
                "metodo": metodo,
                "caminho": caminho,
                "status": None,
                "resultado": "erro_rede_retentavel",
                "erro": str(erro),
            },
        )
        raise ErroTransitorioSistema(sistema, operacao, str(erro)) from erro

    if resposta.status_code in STATUS_TRANSITORIOS:
        await storage.registrar_trilha(
            pedido_id,
            "chamada_sistema",
            {
                "sistema": sistema,
                "operacao": operacao,
                "alvo": alvo,
                "metodo": metodo,
                "caminho": caminho,
                "status": resposta.status_code,
                "resultado": "erro_transitorio_retentavel",
            },
        )
        raise ErroTransitorioSistema(
            sistema, operacao, f"HTTP {resposta.status_code} em {metodo} {caminho}"
        )

    if registrar_leitura:
        await storage.registrar_trilha(
            pedido_id,
            "chamada_sistema",
            {
                "sistema": sistema,
                "operacao": operacao,
                "alvo": alvo,
                "metodo": metodo,
                "caminho": caminho,
                "status": resposta.status_code,
                "resultado": "leitura_ok",
            },
        )

    return resposta


# --------------------------------------------------------------------------- #
# Admissão (Provisionamento idempotente por sistema)                          #
# --------------------------------------------------------------------------- #


async def provisionar_email(
    pedido_id: str,
    email: str,
    *,
    base_url: str = NIMBUS_SISTEMAS_URL,
) -> list[str]:
    """Garante a conta de e-mail corporativo (idempotente)."""
    async with _criar_client(base_url) as client:
        consulta = await _requisitar(
            client,
            pedido_id=pedido_id,
            sistema="email",
            operacao="listar_contas",
            alvo=email,
            metodo="GET",
            caminho="/email/contas",
        )
        consulta.raise_for_status()
        contas = consulta.json().get("contas", [])
        if email in contas:
            await storage.registrar_trilha(
                pedido_id,
                "chamada_sistema",
                {
                    "sistema": "email",
                    "operacao": "criar_conta",
                    "alvo": email,
                    "status": 200,
                    "resultado": "ja_existia_confirmado",
                },
            )
            return [f"email:{email}"]

        resp = await _requisitar(
            client,
            pedido_id=pedido_id,
            sistema="email",
            operacao="criar_conta",
            alvo=email,
            metodo="POST",
            caminho="/email/contas",
            json_body={"email": email},
        )
        if resp.status_code in (201, 409):
            resultado = "criado" if resp.status_code == 201 else "ja_existia"
            await storage.registrar_trilha(
                pedido_id,
                "chamada_sistema",
                {
                    "sistema": "email",
                    "operacao": "criar_conta",
                    "alvo": email,
                    "status": resp.status_code,
                    "resultado": resultado,
                },
            )
            return [f"email:{email}"]
        resp.raise_for_status()
        return [f"email:{email}"]


async def provisionar_github(
    pedido_id: str,
    email: str,
    times: list[str],
    *,
    base_url: str = NIMBUS_SISTEMAS_URL,
) -> list[str]:
    """Garante participação nos times do GitHub informados (idempotente)."""
    if not times:
        return []
    criados: list[str] = []
    async with _criar_client(base_url) as client:
        for time in times:
            alvo = f"{time}:{email}"
            consulta = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="github",
                operacao="listar_membros",
                alvo=alvo,
                metodo="GET",
                caminho=f"/github/times/{time}/membros",
            )
            consulta.raise_for_status()
            if email in consulta.json().get("membros", []):
                await storage.registrar_trilha(
                    pedido_id,
                    "chamada_sistema",
                    {
                        "sistema": "github",
                        "operacao": "adicionar_membro",
                        "alvo": alvo,
                        "status": 200,
                        "resultado": "ja_existia_confirmado",
                    },
                )
                criados.append(f"github:{time}")
                continue

            resp = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="github",
                operacao="adicionar_membro",
                alvo=alvo,
                metodo="PUT",
                caminho=f"/github/times/{time}/membros/{email}",
            )
            resp.raise_for_status()
            dados = resp.json()
            resultado = (
                "ja_existia" if dados.get("ja_era_membro") else "criado"
            )
            await storage.registrar_trilha(
                pedido_id,
                "chamada_sistema",
                {
                    "sistema": "github",
                    "operacao": "adicionar_membro",
                    "alvo": alvo,
                    "status": resp.status_code,
                    "resultado": resultado,
                },
            )
            criados.append(f"github:{time}")
    return criados


async def provisionar_chat(
    pedido_id: str,
    email: str,
    canais: list[str],
    *,
    base_url: str = NIMBUS_SISTEMAS_URL,
) -> list[str]:
    """Garante entrada nos canais do chat usando Idempotency-Key + GET prévio."""
    if not canais:
        return []
    criados: list[str] = []
    async with _criar_client(base_url) as client:
        for canal in canais:
            alvo = f"{canal}:{email}"
            consulta = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="chat",
                operacao="listar_membros",
                alvo=alvo,
                metodo="GET",
                caminho=f"/chat/canais/{canal}/membros",
            )
            consulta.raise_for_status()
            registros = consulta.json().get("registros", [])
            if any(r.get("email") == email for r in registros):
                await storage.registrar_trilha(
                    pedido_id,
                    "chamada_sistema",
                    {
                        "sistema": "chat",
                        "operacao": "adicionar_membro",
                        "alvo": alvo,
                        "status": 200,
                        "resultado": "ja_existia_confirmado",
                    },
                )
                criados.append(f"chat:{canal}")
                continue

            chave_idempotencia = f"{pedido_id}:chat:{canal}:{email}"
            resp = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="chat",
                operacao="adicionar_membro",
                alvo=alvo,
                metodo="POST",
                caminho=f"/chat/canais/{canal}/membros",
                json_body={"email": email},
                headers={"Idempotency-Key": chave_idempotencia},
            )
            if resp.status_code in (200, 201):
                resultado = "criado" if resp.status_code == 201 else "ja_existia"
                await storage.registrar_trilha(
                    pedido_id,
                    "chamada_sistema",
                    {
                        "sistema": "chat",
                        "operacao": "adicionar_membro",
                        "alvo": alvo,
                        "status": resp.status_code,
                        "resultado": resultado,
                        "idempotency_key": chave_idempotencia,
                    },
                )
                criados.append(f"chat:{canal}")
                continue
            resp.raise_for_status()
    return criados


async def provisionar_nuvem(
    pedido_id: str,
    email: str,
    papeis: list[str],
    *,
    base_url: str = NIMBUS_SISTEMAS_URL,
) -> list[str]:
    """Garante papéis na nuvem com Read-Before-Write obrigatório.

    Como a API de nuvem não possui Idempotency-Key e cria atribuições duplicadas
    em chamadas repetidas, consultamos `GET /nuvem/papeis?email=...` antes de
    cada `POST`. Se o servidor gravou e devolveu `504 grava_e_falha`, na
    retentativa o GET detecta o papel já existente e evita um segundo POST.
    """
    if not papeis:
        return []
    criados: list[str] = []
    async with _criar_client(base_url) as client:
        for papel in papeis:
            alvo = f"{email}:{papel}"
            consulta = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="nuvem",
                operacao="listar_atribuicoes",
                alvo=alvo,
                metodo="GET",
                caminho="/nuvem/papeis",
                params={"email": email},
            )
            consulta.raise_for_status()
            existentes = {
                a.get("papel") for a in consulta.json().get("atribuicoes", [])
            }
            if papel in existentes:
                await storage.registrar_trilha(
                    pedido_id,
                    "chamada_sistema",
                    {
                        "sistema": "nuvem",
                        "operacao": "atribuir_papel",
                        "alvo": alvo,
                        "status": 200,
                        "resultado": "ja_existia_confirmado",
                    },
                )
                criados.append(f"nuvem:{papel}")
                continue

            resp = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="nuvem",
                operacao="atribuir_papel",
                alvo=alvo,
                metodo="POST",
                caminho="/nuvem/papeis",
                json_body={"email": email, "papel": papel},
            )
            resp.raise_for_status()
            await storage.registrar_trilha(
                pedido_id,
                "chamada_sistema",
                {
                    "sistema": "nuvem",
                    "operacao": "atribuir_papel",
                    "alvo": alvo,
                    "status": resp.status_code,
                    "resultado": "criado",
                },
            )
            criados.append(f"nuvem:{papel}")
    return criados


# --------------------------------------------------------------------------- #
# Desligamento (Revogação completa e idempotente por sistema)                 #
# --------------------------------------------------------------------------- #


async def revogar_email(
    pedido_id: str,
    email: str,
    *,
    base_url: str = NIMBUS_SISTEMAS_URL,
) -> list[str]:
    """Revoga a conta de e-mail se existir (idempotente)."""
    async with _criar_client(base_url) as client:
        consulta = await _requisitar(
            client,
            pedido_id=pedido_id,
            sistema="email",
            operacao="listar_contas",
            alvo=email,
            metodo="GET",
            caminho="/email/contas",
        )
        consulta.raise_for_status()
        if email not in consulta.json().get("contas", []):
            return []

        resp = await _requisitar(
            client,
            pedido_id=pedido_id,
            sistema="email",
            operacao="remover_conta",
            alvo=email,
            metodo="DELETE",
            caminho=f"/email/contas/{email}",
        )
        if resp.status_code in (204, 404):
            resultado = "removido" if resp.status_code == 204 else "nao_encontrado"
            await storage.registrar_trilha(
                pedido_id,
                "chamada_sistema",
                {
                    "sistema": "email",
                    "operacao": "remover_conta",
                    "alvo": email,
                    "status": resp.status_code,
                    "resultado": resultado,
                },
            )
            return [f"email:{email}"] if resp.status_code == 204 else []
        resp.raise_for_status()
        return []


async def revogar_github(
    pedido_id: str,
    email: str,
    todos_times: list[str],
    *,
    base_url: str = NIMBUS_SISTEMAS_URL,
) -> list[str]:
    """Remove o colaborador de todos os times do GitHub presentes na política."""
    revogados: list[str] = []
    async with _criar_client(base_url) as client:
        for time in todos_times:
            alvo = f"{time}:{email}"
            consulta = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="github",
                operacao="listar_membros",
                alvo=alvo,
                metodo="GET",
                caminho=f"/github/times/{time}/membros",
            )
            consulta.raise_for_status()
            if email not in consulta.json().get("membros", []):
                continue

            resp = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="github",
                operacao="remover_membro",
                alvo=alvo,
                metodo="DELETE",
                caminho=f"/github/times/{time}/membros/{email}",
            )
            resp.raise_for_status()
            await storage.registrar_trilha(
                pedido_id,
                "chamada_sistema",
                {
                    "sistema": "github",
                    "operacao": "remover_membro",
                    "alvo": alvo,
                    "status": resp.status_code,
                    "resultado": "removido",
                },
            )
            revogados.append(f"github:{time}")
    return revogados


async def revogar_chat(
    pedido_id: str,
    email: str,
    todos_canais: list[str],
    *,
    base_url: str = NIMBUS_SISTEMAS_URL,
) -> list[str]:
    """Remove o colaborador de todos os canais de chat presentes na política."""
    revogados: list[str] = []
    async with _criar_client(base_url) as client:
        for canal in todos_canais:
            alvo = f"{canal}:{email}"
            consulta = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="chat",
                operacao="listar_membros",
                alvo=alvo,
                metodo="GET",
                caminho=f"/chat/canais/{canal}/membros",
            )
            consulta.raise_for_status()
            registros = consulta.json().get("registros", [])
            if not any(r.get("email") == email for r in registros):
                continue

            resp = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="chat",
                operacao="remover_membro",
                alvo=alvo,
                metodo="DELETE",
                caminho=f"/chat/canais/{canal}/membros/{email}",
            )
            resp.raise_for_status()
            await storage.registrar_trilha(
                pedido_id,
                "chamada_sistema",
                {
                    "sistema": "chat",
                    "operacao": "remover_membro",
                    "alvo": alvo,
                    "status": resp.status_code,
                    "resultado": "removido",
                },
            )
            revogados.append(f"chat:{canal}")
    return revogados


async def revogar_nuvem(
    pedido_id: str,
    email: str,
    *,
    base_url: str = NIMBUS_SISTEMAS_URL,
) -> list[str]:
    """Lista e revoga todas as atribuições de papéis na nuvem da pessoa (inclusive sensíveis)."""
    revogados: list[str] = []
    async with _criar_client(base_url) as client:
        consulta = await _requisitar(
            client,
            pedido_id=pedido_id,
            sistema="nuvem",
            operacao="listar_atribuicoes",
            alvo=email,
            metodo="GET",
            caminho="/nuvem/papeis",
            params={"email": email},
        )
        consulta.raise_for_status()
        atribuicoes = consulta.json().get("atribuicoes", [])
        for atr in atribuicoes:
            atr_id = atr["id"]
            papel = atr["papel"]
            alvo = f"{email}:{papel}({atr_id})"
            resp = await _requisitar(
                client,
                pedido_id=pedido_id,
                sistema="nuvem",
                operacao="remover_atribuicao",
                alvo=alvo,
                metodo="DELETE",
                caminho=f"/nuvem/papeis/{atr_id}",
            )
            if resp.status_code in (204, 404):
                resultado = (
                    "removido" if resp.status_code == 204 else "nao_encontrado"
                )
                await storage.registrar_trilha(
                    pedido_id,
                    "chamada_sistema",
                    {
                        "sistema": "nuvem",
                        "operacao": "remover_atribuicao",
                        "alvo": alvo,
                        "status": resp.status_code,
                        "resultado": resultado,
                    },
                )
                if resp.status_code == 204:
                    revogados.append(f"nuvem:{papel}")
                continue
            resp.raise_for_status()
    return revogados
