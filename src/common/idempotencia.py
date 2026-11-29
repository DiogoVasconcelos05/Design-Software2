"""Tabela `processed_events` (ARCHITECTURE.md 2.4.2).

Regista os `event_id` já processados por um consumidor, **dentro da mesma transação SQLite** da
lógica de negócio. Como os `event_id` dos eventos de domínio são determinísticos (2.2), isto apanha
tanto as reentregas do RabbitMQ como as republicações do próprio produtor depois de uma falha (2.3).

`ja_processado` e `marcar_processado` não fazem `commit`: quem chama controla a transação.
`processar_uma_vez` é a exceção: serve os consumidores terminais, que só registam o `event_id`.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable

from .envelope import Envelope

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


def processar_uma_vez(
    con: sqlite3.Connection, envelope: Envelope, formatar: Callable[[Envelope], list[str]]
) -> list[str]:
    """Consumidores terminais (2.3): regista o `event_id` e faz `commit`; devolve as linhas a
    escrever na consola (vazia se o evento já tinha sido tratado). Quem chama escreve as linhas e
    só depois faz `basic_ack`. Se o processo falhar entre o `commit` e a escrita, perde-se uma
    linha em vez de se repetir (risco aceite em 2.3).
    """
    linhas = formatar(envelope)  # antes do registo: um erro aqui não deixa nada gravado
    try:
        novo = marcar_processado(con, envelope.event_id)
        con.commit()
    except BaseException:
        con.rollback()
        raise
    return linhas if novo else []
