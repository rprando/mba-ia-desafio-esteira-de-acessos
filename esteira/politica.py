"""Motor determinístico da política de acessos da Nimbus.

Lê diretamente `dados/politica.json`, sem importar nada de `nimbus/` e sem
nenhuma interferência do modelo de linguagem.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from esteira.config import CAMINHO_POLITICA
from esteira.dominio import PlanoAcessos


def _sem_repetir(itens: list[str]) -> list[str]:
    return list(dict.fromkeys(itens))


def carregar_politica(caminho: Path = CAMINHO_POLITICA) -> dict[str, Any]:
    with caminho.open(encoding="utf-8") as arquivo:
        return json.load(arquivo)


def calcular_plano_admissao(
    time: str,
    nivel: str,
    caminho: Path = CAMINHO_POLITICA,
) -> tuple[PlanoAcessos, PlanoAcessos]:
    """Calcula os acessos de admissão somando `todos`, `por_time` e `por_nivel`.

    Devolve `(nao_sensiveis, sensiveis)` separando tudo o que estiver marcado
    no bloco `sensiveis` da política.
    """
    politica = carregar_politica(caminho)
    todos = politica.get("todos", {})
    do_time = politica.get("por_time", {}).get(time, {})
    do_nivel = politica.get("por_nivel", {}).get(nivel, {})
    camadas = (todos, do_time, do_nivel)

    email_total = any(bool(camada.get("email", False)) for camada in camadas)
    times_github = _sem_repetir(
        [t for c in camadas for t in c.get("times_github", [])]
    )
    canais = _sem_repetir([ch for c in camadas for ch in c.get("canais", [])])
    papeis_nuvem = _sem_repetir(
        [p for c in camadas for p in c.get("papeis_nuvem", [])]
    )

    sensiveis_cfg = politica.get("sensiveis", {})
    email_sensivel = bool(sensiveis_cfg.get("email", False)) and email_total
    gh_sensiveis_set = set(sensiveis_cfg.get("times_github", []))
    canais_sensiveis_set = set(sensiveis_cfg.get("canais", []))
    nuvem_sensiveis_set = set(sensiveis_cfg.get("papeis_nuvem", []))

    nao_sensiveis = PlanoAcessos(
        email=email_total and not email_sensivel,
        times_github=[t for t in times_github if t not in gh_sensiveis_set],
        canais=[c for c in canais if c not in canais_sensiveis_set],
        papeis_nuvem=[p for p in papeis_nuvem if p not in nuvem_sensiveis_set],
    )
    sensiveis = PlanoAcessos(
        email=email_sensivel,
        times_github=[t for t in times_github if t in gh_sensiveis_set],
        canais=[c for c in canais if c in canais_sensiveis_set],
        papeis_nuvem=[p for p in papeis_nuvem if p in nuvem_sensiveis_set],
    )
    return nao_sensiveis, sensiveis


def listar_universo_politica(
    caminho: Path = CAMINHO_POLITICA,
) -> tuple[list[str], list[str]]:
    """Lista todos os times do GitHub e canais de chat que aparecem na política.

    Usado no desligamento para garantir revogação completa sem deixar sobras.
    """
    politica = carregar_politica(caminho)
    blocos: list[dict[str, Any]] = [
        politica.get("todos", {}),
        *politica.get("por_time", {}).values(),
        *politica.get("por_nivel", {}).values(),
        politica.get("sensiveis", {}),
    ]
    times_github = _sem_repetir(
        [t for bloco in blocos for t in bloco.get("times_github", [])]
    )
    canais = _sem_repetir(
        [c for bloco in blocos for c in bloco.get("canais", [])]
    )
    return times_github, canais
