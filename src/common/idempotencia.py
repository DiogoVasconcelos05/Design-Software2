"""Tabela `processed_events` (ARCHITECTURE.md 2.4.2).

Regista os `event_id` já processados por um consumidor, **dentro da mesma transação SQLite** da
lógica de negócio. Como os `event_id` dos eventos de domínio são determinísticos (2.2), isto apanha
tanto as reentregas do RabbitMQ como as republicações do próprio produtor depois de uma falha (2.3).

Nenhuma função deste módulo faz `commit`: quem chama controla a transação.
"""

from __future__ import annotations

import sqlite3

ESQUEMA = """
CREATE TABLE IF NOT EXISTS processed_events (
    event_id      TEXT PRIMARY KEY,
    processado_em TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
)
"""


def criar_tabela(con: sqlite3.Connection) -> None:
    con.execute(ESQUEMA)


def ja_processado(con: sqlite3.Connection, event_id: str) -> bool:
    linha = con.execute("SELECT 1 FROM processed_events WHERE event_id = ?", (event_id,)).fetchone()
    return linha is not None


def marcar_processado(con: sqlite3.Connection, event_id: str) -> bool:
    """Regista o `event_id`. Devolve `True` se era novo, `False` se já lá estava."""
    cursor = con.execute(
        "INSERT OR IGNORE INTO processed_events (event_id) VALUES (?)", (event_id,)
    )
    return cursor.rowcount == 1
