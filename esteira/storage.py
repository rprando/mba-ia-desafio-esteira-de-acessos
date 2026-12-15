"""Persistência SQLite para pedidos e trilha de auditoria.

Armazena tudo em `var/esteira.db` com WAL ativado para suportar leituras e
escritas concorrentes dos ramos paralelos do workflow e sobreviver a reinícios
da API.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from esteira.config import ESTEIRA_DB_PATH

_NAO_ALTERAR = object()


def agora_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class EsteiraStorage:
    def __init__(self, db_path: Path = ESTEIRA_DB_PATH) -> None:
        self.db_path = db_path
        self._lock = asyncio.Lock()
        self._inicializado = False

    def _conectar(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def inicializar(self) -> None:
        if self._inicializado and self.db_path.exists():
            return
        with self._conectar() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS pedidos (
                    pedido_id TEXT PRIMARY KEY,
                    texto_original TEXT NOT NULL,
                    situacao TEXT NOT NULL,
                    pendencia_json TEXT,
                    pedido_json TEXT,
                    acessos_json TEXT NOT NULL,
                    criado_em TEXT NOT NULL,
                    atualizado_em TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS trilha_auditoria (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    pedido_id TEXT NOT NULL,
                    horario TEXT NOT NULL,
                    etapa TEXT NOT NULL,
                    detalhe_json TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_trilha_pedido
                    ON trilha_auditoria (pedido_id, id);
                """
            )
        self._inicializado = True

    def criar_pedido_sync(self, pedido_id: str, texto_original: str) -> None:
        self.inicializar()
        agora = agora_iso()
        acessos_iniciais = json.dumps(
            {"criados": [], "revogados": []}, ensure_ascii=False
        )
        with self._conectar() as conn:
            conn.execute(
                """
                INSERT INTO pedidos (
                    pedido_id, texto_original, situacao,
                    pendencia_json, pedido_json, acessos_json,
                    criado_em, atualizado_em
                ) VALUES (?, ?, ?, NULL, NULL, ?, ?, ?)
                """,
                (
                    pedido_id,
                    texto_original,
                    "aguardando_resposta",
                    acessos_iniciais,
                    agora,
                    agora,
                ),
            )

    async def criar_pedido(self, pedido_id: str, texto_original: str) -> None:
        async with self._lock:
            self.criar_pedido_sync(pedido_id, texto_original)

    def atualizar_pedido_sync(
        self,
        pedido_id: str,
        *,
        situacao: Any = _NAO_ALTERAR,
        pendencia: Any = _NAO_ALTERAR,
        pedido: Any = _NAO_ALTERAR,
    ) -> None:
        self.inicializar()
        campos: list[str] = ["atualizado_em = ?"]
        valores: list[Any] = [agora_iso()]

        if situacao is not _NAO_ALTERAR:
            campos.append("situacao = ?")
            valores.append(situacao)
        if pendencia is not _NAO_ALTERAR:
            campos.append("pendencia_json = ?")
            valores.append(
                None
                if pendencia is None
                else json.dumps(pendencia, ensure_ascii=False)
            )
        if pedido is not _NAO_ALTERAR:
            campos.append("pedido_json = ?")
            valores.append(
                None
                if pedido is None
                else json.dumps(pedido, ensure_ascii=False)
            )

        valores.append(pedido_id)
        with self._conectar() as conn:
            conn.execute(
                f"UPDATE pedidos SET {', '.join(campos)} WHERE pedido_id = ?",
                valores,
            )

    async def atualizar_pedido(
        self,
        pedido_id: str,
        *,
        situacao: Any = _NAO_ALTERAR,
        pendencia: Any = _NAO_ALTERAR,
        pedido: Any = _NAO_ALTERAR,
    ) -> None:
        async with self._lock:
            self.atualizar_pedido_sync(
                pedido_id,
                situacao=situacao,
                pendencia=pendencia,
                pedido=pedido,
            )

    def registrar_acessos_sync(
        self,
        pedido_id: str,
        *,
        criados: list[str] | None = None,
        revogados: list[str] | None = None,
    ) -> None:
        self.inicializar()
        with self._conectar() as conn:
            row = conn.execute(
                "SELECT acessos_json FROM pedidos WHERE pedido_id = ?",
                (pedido_id,),
            ).fetchone()
            if row is None:
                return
            acessos = json.loads(row["acessos_json"])
            if criados:
                acessos["criados"] = list(
                    dict.fromkeys([*acessos.get("criados", []), *criados])
                )
            if revogados:
                acessos["revogados"] = list(
                    dict.fromkeys([*acessos.get("revogados", []), *revogados])
                )
            conn.execute(
                "UPDATE pedidos SET acessos_json = ?, atualizado_em = ? WHERE pedido_id = ?",
                (
                    json.dumps(acessos, ensure_ascii=False),
                    agora_iso(),
                    pedido_id,
                ),
            )

    async def registrar_acessos(
        self,
        pedido_id: str,
        *,
        criados: list[str] | None = None,
        revogados: list[str] | None = None,
    ) -> None:
        async with self._lock:
            self.registrar_acessos_sync(
                pedido_id, criados=criados, revogados=revogados
            )

    def registrar_trilha_sync(
        self, pedido_id: str, etapa: str, detalhe: Any
    ) -> None:
        self.inicializar()
        with self._conectar() as conn:
            conn.execute(
                """
                INSERT INTO trilha_auditoria (pedido_id, horario, etapa, detalhe_json)
                VALUES (?, ?, ?, ?)
                """,
                (
                    pedido_id,
                    agora_iso(),
                    etapa,
                    json.dumps(detalhe, ensure_ascii=False, default=str),
                ),
            )

    async def registrar_trilha(
        self, pedido_id: str, etapa: str, detalhe: Any
    ) -> None:
        async with self._lock:
            self.registrar_trilha_sync(pedido_id, etapa, detalhe)

    def obter_pedido_sync(self, pedido_id: str) -> dict[str, Any] | None:
        self.inicializar()
        with self._conectar() as conn:
            row = conn.execute(
                """
                SELECT pedido_id, situacao, pendencia_json, pedido_json, acessos_json
                FROM pedidos
                WHERE pedido_id = ?
                """,
                (pedido_id,),
            ).fetchone()
            if row is None:
                return None
            return {
                "pedido_id": row["pedido_id"],
                "situacao": row["situacao"],
                "pendencia": (
                    json.loads(row["pendencia_json"])
                    if row["pendencia_json"] is not None
                    else None
                ),
                "pedido": (
                    json.loads(row["pedido_json"])
                    if row["pedido_json"] is not None
                    else None
                ),
                "acessos": json.loads(row["acessos_json"]),
            }

    async def obter_pedido(self, pedido_id: str) -> dict[str, Any] | None:
        return self.obter_pedido_sync(pedido_id)

    def obter_trilha_sync(self, pedido_id: str) -> list[dict[str, Any]] | None:
        self.inicializar()
        with self._conectar() as conn:
            existe = conn.execute(
                "SELECT 1 FROM pedidos WHERE pedido_id = ?", (pedido_id,)
            ).fetchone()
            if existe is None:
                return None
            rows = conn.execute(
                """
                SELECT horario, etapa, detalhe_json
                FROM trilha_auditoria
                WHERE pedido_id = ?
                ORDER BY id ASC
                """,
                (pedido_id,),
            ).fetchall()
            return [
                {
                    "horario": r["horario"],
                    "etapa": r["etapa"],
                    "detalhe": json.loads(r["detalhe_json"]),
                }
                for r in rows
            ]

    async def obter_trilha(self, pedido_id: str) -> list[dict[str, Any]] | None:
        return self.obter_trilha_sync(pedido_id)


storage = EsteiraStorage()
