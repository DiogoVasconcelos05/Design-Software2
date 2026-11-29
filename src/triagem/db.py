"""Esquema SQLite do `servico-triagem` (ARCHITECTURE.md 3.1, 3.5): vista local + decisões.

* `producao_vista` — `UNIQUE(telhado_id, periodo)`; guarda também as leituras atrasadas, porque a
  vista não publica resultados;
* `relatos` — `relato_id` como chave;
* `decisoes` — uma linha por anomalia, escrita na mesma transação do outbox;
* `outbox` e `processed_events` — de `src.common`.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from src.common import outbox

ESQUEMA = """
CREATE TABLE IF NOT EXISTS producao_vista (
    telhado_id  TEXT    NOT NULL,
    rua_id      TEXT    NOT NULL,
    periodo     INTEGER NOT NULL,
    potencia_kw REAL    NOT NULL,
    UNIQUE (telhado_id, periodo)
);
CREATE INDEX IF NOT EXISTS producao_vista_rua ON producao_vista (rua_id, periodo);

CREATE TABLE IF NOT EXISTS relatos (
    relato_id  TEXT    PRIMARY KEY,
    telhado_id TEXT    NOT NULL,
    membro_id  TEXT    NOT NULL,
    periodo    INTEGER NOT NULL,
    texto      TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS relatos_telhado ON relatos (telhado_id, periodo);

CREATE TABLE IF NOT EXISTS decisoes (
    anomalia_event_id  TEXT    PRIMARY KEY,
    telhado_id         TEXT    NOT NULL,
    periodo            INTEGER NOT NULL,
    modelo_nome        TEXT    NOT NULL,
    pedido             TEXT    NOT NULL,   -- JSON: mensagens de sistema e utilizador, como enviadas
    resposta_bruta     TEXT,
    http_status        INTEGER,
    tentativas         INTEGER NOT NULL,
    latencia_ms        INTEGER,
    valida             INTEGER NOT NULL CHECK (valida IN (0, 1)),
    motivo_invalidade  TEXT,
    causa_final        TEXT    NOT NULL CHECK (causa_final IN ('sombra', 'sujidade', 'avaria')),
    justificacao_final TEXT    NOT NULL,
    origem             TEXT    NOT NULL CHECK (origem IN ('ia', 'fallback')),
    regra_aplicada     INTEGER,
    decidido_em        TEXT    NOT NULL
);
"""


def criar_esquema(con: sqlite3.Connection) -> None:
    con.executescript(ESQUEMA)
    outbox.criar_tabelas(con)
    con.commit()


def abrir(caminho: str) -> sqlite3.Connection:
    if caminho != ":memory:":
        Path(caminho).parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(caminho)
    criar_esquema(con)
    return con
