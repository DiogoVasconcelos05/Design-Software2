"""Outbox transacional e drenagem (ARCHITECTURE.md 2.3).

Ordem seguida por um serviço que publica eventos derivados:

1. `processar_em_transacao(con, envelope, handler)` — numa única transação SQLite: verifica
   `processed_events`; chama `handler(con, envelope)` (lógica de negócio); grava os eventos
   devolvidos no `outbox` com `publicado = 0`; regista o `event_id` recebido; faz `commit`.
2. `drenar(con, publicar)` — publica todas as linhas pendentes, por ordem de inserção, e marca
   cada uma `publicado = 1` só depois de `publicar` voltar sem erro (com *publisher confirms*,
   isso quer dizer que o RabbitMQ confirmou). Corre **sempre**, também na reentrega de um
   duplicado e ao arrancar o serviço.
3. `basic_ack` da mensagem recebida (feito por `common.broker`).

Este módulo não importa `pika`: `publicar` é uma função `(routing_key, corpo) -> None`, por isso
os testes podem usar uma lista em memória e simular falhas.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable, Iterable

from . import idempotencia
from .envelope import Envelope, serializar

Handler = Callable[[sqlite3.Connection, Envelope], "list[Envelope] | None"]
Publicar = Callable[[str, bytes], None]

ESQUEMA = """
CREATE TABLE IF NOT EXISTS outbox (
    event_id    TEXT PRIMARY KEY,
    routing_key TEXT NOT NULL,
    payload     TEXT NOT NULL,
    publicado   INTEGER NOT NULL DEFAULT 0 CHECK (publicado IN (0, 1))
)
"""
ESQUEMA_INDICE = "CREATE INDEX IF NOT EXISTS outbox_pendentes ON outbox (publicado)"


def criar_tabelas(con: sqlite3.Connection) -> None:
    """Cria `outbox` e `processed_events`. Chamar no `db.py` de cada serviço que publica."""
    con.execute(ESQUEMA)
    con.execute(ESQUEMA_INDICE)
    idempotencia.criar_tabela(con)
    con.commit()


def adicionar(con: sqlite3.Connection, eventos: Iterable[Envelope]) -> int:
    """Insere eventos no outbox (sem `commit`). Devolve quantos eram novos.

    Um `event_id` que já lá esteja é ignorado: como os ids são determinísticos, é o mesmo facto.
    """
    novos = 0
    for evento in eventos:
        cursor = con.execute(
            "INSERT OR IGNORE INTO outbox (event_id, routing_key, payload, publicado) "
            "VALUES (?, ?, ?, 0)",
            (evento.event_id, evento.tipo, serializar(evento).decode("utf-8")),
        )
        novos += cursor.rowcount
    return novos


def processar_em_transacao(
    con: sqlite3.Connection, envelope: Envelope, handler: Handler
) -> bool:
    """Passo 1 de 2.3. Devolve `False` se o `event_id` já tinha sido processado (no-op).

    Qualquer exceção do `handler` faz `rollback` e é relançada: nada fica gravado e, sem `ack`,
    o RabbitMQ volta a entregar a mensagem. O `handler` nunca faz `commit` nem `rollback`.
    """
    if con.isolation_level is None:
        raise ValueError("a ligação SQLite não pode estar em autocommit (isolation_level=None)")
    try:
        if idempotencia.ja_processado(con, envelope.event_id):
            con.rollback()
            return False
        eventos = handler(con, envelope) or []
        adicionar(con, eventos)
        idempotencia.marcar_processado(con, envelope.event_id)
        con.commit()
        return True
    except BaseException:
        con.rollback()
        raise


def pendentes(con: sqlite3.Connection) -> list[tuple[str, str, str]]:
    """Linhas `(event_id, routing_key, payload)` ainda por publicar, por ordem de inserção."""
    return con.execute(
        "SELECT event_id, routing_key, payload FROM outbox WHERE publicado = 0 ORDER BY rowid"
    ).fetchall()


def drenar(con: sqlite3.Connection, publicar: Publicar) -> int:
    """Passo 2 de 2.3. Publica o que está pendente e devolve quantos eventos publicou.

    Se `publicar` falhar, a exceção sobe e as linhas seguintes ficam pendentes (a ordem mantém-se).
    """
    publicados = 0
    for event_id, routing_key, payload in pendentes(con):
        publicar(routing_key, payload.encode("utf-8"))
        con.execute("UPDATE outbox SET publicado = 1 WHERE event_id = ?", (event_id,))
        con.commit()
        publicados += 1
    return publicados
