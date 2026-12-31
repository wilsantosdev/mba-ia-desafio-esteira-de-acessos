"""Persistência SQLite WAL dos pedidos e da trilha de auditoria."""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def agora_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class EsteiraRepository:
    """Repositório SQLite WAL para pedidos e trilha de auditoria persistida."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._lock = threading.Lock()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._inicializar()

    def _conectar(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _inicializar(self) -> None:
        with self._lock, self._conectar() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS pedidos (
                    pedido_id TEXT PRIMARY KEY,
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

                CREATE INDEX IF NOT EXISTS idx_trilha_pedido_id
                    ON trilha_auditoria (pedido_id, id);
                """
            )

    def criar_pedido(self, pedido_id: str) -> None:
        agora = agora_iso()
        acessos_inicial = json.dumps({"criados": [], "revogados": []}, ensure_ascii=False)
        with self._lock, self._conectar() as conn:
            conn.execute(
                """
                INSERT INTO pedidos (
                    pedido_id, situacao, pendencia_json, pedido_json,
                    acessos_json, criado_em, atualizado_em
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (pedido_id, "aguardando_resposta", None, None, acessos_inicial, agora, agora),
            )

    def atualizar_pedido(
        self,
        pedido_id: str,
        *,
        situacao: str,
        pendencia: dict[str, Any] | None,
        pedido: dict[str, Any] | None,
        acessos: dict[str, list[str]],
    ) -> None:
        agora = agora_iso()
        with self._lock, self._conectar() as conn:
            conn.execute(
                """
                UPDATE pedidos
                SET situacao = ?,
                    pendencia_json = ?,
                    pedido_json = ?,
                    acessos_json = ?,
                    atualizado_em = ?
                WHERE pedido_id = ?
                """,
                (
                    situacao,
                    json.dumps(pendencia, ensure_ascii=False) if pendencia is not None else None,
                    json.dumps(pedido, ensure_ascii=False) if pedido is not None else None,
                    json.dumps(acessos, ensure_ascii=False),
                    agora,
                    pedido_id,
                ),
            )

    def existe_pedido(self, pedido_id: str) -> bool:
        with self._lock, self._conectar() as conn:
            row = conn.execute(
                "SELECT 1 FROM pedidos WHERE pedido_id = ?", (pedido_id,)
            ).fetchone()
            return row is not None

    def obter_pedido(self, pedido_id: str) -> dict[str, Any] | None:
        with self._lock, self._conectar() as conn:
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
            "pendencia": json.loads(row["pendencia_json"]) if row["pendencia_json"] else None,
            "pedido": json.loads(row["pedido_json"]) if row["pedido_json"] else None,
            "acessos": json.loads(row["acessos_json"]),
        }

    def registrar_trilha(
        self,
        pedido_id: str,
        *,
        etapa: str,
        detalhe: dict[str, Any],
        horario: str | None = None,
    ) -> None:
        momento = horario or agora_iso()
        with self._lock, self._conectar() as conn:
            conn.execute(
                """
                INSERT INTO trilha_auditoria (pedido_id, horario, etapa, detalhe_json)
                VALUES (?, ?, ?, ?)
                """,
                (pedido_id, momento, etapa, json.dumps(detalhe, ensure_ascii=False, default=str)),
            )

    def obter_trilha(self, pedido_id: str) -> list[dict[str, Any]]:
        with self._lock, self._conectar() as conn:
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
                "horario": row["horario"],
                "etapa": row["etapa"],
                "detalhe": json.loads(row["detalhe_json"]),
            }
            for row in rows
        ]
