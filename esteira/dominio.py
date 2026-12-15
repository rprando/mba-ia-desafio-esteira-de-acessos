"""Modelos de domínio e funções determinísticas de normalização e e-mail."""

from __future__ import annotations

import re
import unicodedata
from typing import Literal

from pydantic import BaseModel, Field


def normalizar_texto(texto: str) -> str:
    """Remove acentos, espaços extras e converte para minúsculas."""
    decomposto = unicodedata.normalize("NFKD", texto.strip().casefold())
    return "".join(c for c in decomposto if not unicodedata.combining(c))


def _slug_nome(parte: str) -> str:
    normalizado = normalizar_texto(parte)
    return re.sub(r"[^a-z0-9]", "", normalizado)


def gerar_email_corporativo(nome_ou_email: str) -> str:
    """Gera o e-mail corporativo no padrão primeiro.ultimo@nimbus.dev.

    Se o valor já for um endereço @nimbus.dev válido, apenas normaliza para minúsculas.
    Levanta ValueError se não houver pelo menos primeiro nome e sobrenome.
    """
    valor = nome_ou_email.strip()
    if "@" in valor:
        local, _, dominio = valor.partition("@")
        if local and dominio.casefold() == "nimbus.dev":
            return f"{normalizar_texto(local)}@nimbus.dev"
        raise ValueError(f"E-mail inválido para a Nimbus: {nome_ou_email!r}")

    partes = [p for p in valor.split() if _slug_nome(p)]
    if len(partes) < 2:
        raise ValueError(
            "É necessário informar nome e sobrenome completos para gerar o e-mail corporativo."
        )
    primeiro = _slug_nome(partes[0])
    ultimo = _slug_nome(partes[-1])
    if not primeiro or not ultimo:
        raise ValueError(f"Nome inválido para gerar e-mail: {nome_ou_email!r}")
    return f"{primeiro}.{ultimo}@nimbus.dev"


class PedidoExtraido(BaseModel):
    """Estrutura produzida pelo agente leitor a partir do texto livre do RH."""

    tipo: Literal["admissao", "desligamento"] | None = Field(
        default=None,
        description="Tipo do pedido: 'admissao' ou 'desligamento', ou null se não identificável.",
    )
    pessoa: str | None = Field(
        default=None,
        description="Nome completo ou e-mail da pessoa citada pelo RH. Nunca inventar.",
    )
    time: str | None = Field(
        default=None,
        description="Time mencionado pelo RH (id oficial se existir no diretório, ou termo citado exatamente pelo RH se inexistente; null se não mencionado).",
    )
    cargo: str | None = Field(
        default=None,
        description="Cargo mencionado pelo RH (id oficial se existir no diretório, ou termo citado pelo RH se inexistente; null se não mencionado).",
    )
    nivel: str | None = Field(
        default=None,
        description="Nível mencionado pelo RH ('junior', 'pleno', 'senior', ou termo citado se inexistente; null se não mencionado).",
    )


class GestorInfo(BaseModel):
    """Gestor responsável pela aprovação de acessos sensíveis de um time."""

    id: str
    nome: str
    email: str


class PlanoAcessos(BaseModel):
    """Conjunto de acessos a provisionar nos quatro sistemas da Nimbus."""

    email: bool = False
    times_github: list[str] = Field(default_factory=list)
    canais: list[str] = Field(default_factory=list)
    papeis_nuvem: list[str] = Field(default_factory=list)

    def vazio(self) -> bool:
        return (
            not self.email
            and not self.times_github
            and not self.canais
            and not self.papeis_nuvem
        )

    def listar_itens(self, email_pessoa: str) -> list[str]:
        itens: list[str] = []
        if self.email:
            itens.append(f"email:{email_pessoa}")
        itens.extend(f"github:{t}" for t in self.times_github)
        itens.extend(f"chat:{c}" for c in self.canais)
        itens.extend(f"nuvem:{p}" for p in self.papeis_nuvem)
        return itens
