"""Esquema SQLite do `servico-operacional` (ARCHITECTURE.md 1.4, 2.3, 2.4).

Tabelas próprias do serviço (nenhuma é partilhada com outro serviço):

* `consumo` / `producao` — leituras contadas, `UNIQUE(origem, periodo)` (2.4.1);
* `leituras_atrasadas_auditoria` — leituras recebidas depois do fecho, só para auditoria (2.4.3);
* `periodos_fechados` — segunda barreira contra recalcular um período (2.4.2, 2.4.3);
* `saldos` — o saldo registado de cada período (US1);
* `estado_excedente` — uma única linha (id = 1), gravada na mesma transação do saldo (1.4);
* `estado_telhado` — normal/anómalo por telhado, para a deteção por transição (2.4.5);
* `pedidos_intervencao` — `UNIQUE(telhado_id, periodo)`: a mesma anomalia nunca gera dois pedidos;
* `outbox` e `processed_events` — de `src.common` (2.3, 2.4.2).
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from src.common import outbox

from .excedente import ESTADO_INICIAL, SEM_PERIODO

ESQUEMA = f"""
CREATE TABLE IF NOT EXISTS consumo (
    casa_id     TEXT    NOT NULL,
    periodo     INTEGER NOT NULL,
    potencia_kw REAL    NOT NULL,
    event_id    TEXT    NOT NULL,
    UNIQUE (casa_id, periodo)
);

CREATE TABLE IF NOT EXISTS producao (
    telhado_id  TEXT    NOT NULL,
    rua_id      TEXT    NOT NULL,
    periodo     INTEGER NOT NULL,
    potencia_kw REAL    NOT NULL,
    event_id    TEXT    NOT NULL,
    UNIQUE (telhado_id, periodo)
);
CREATE INDEX IF NOT EXISTS producao_periodo ON producao (periodo);
CREATE INDEX IF NOT EXISTS consumo_periodo ON consumo (periodo);

CREATE TABLE IF NOT EXISTS leituras_atrasadas_auditoria (
    origem      TEXT    NOT NULL,
    tipo        TEXT    NOT NULL,
    periodo     INTEGER NOT NULL,
    potencia_kw REAL    NOT NULL,
    event_id    TEXT    NOT NULL,
    recebida_em TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
    UNIQUE (origem, periodo)
);

CREATE TABLE IF NOT EXISTS periodos_fechados (
    periodo INTEGER PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS saldos (
    periodo           INTEGER PRIMARY KEY,
    producao_total_kw REAL NOT NULL,
    consumo_total_kw  REAL NOT NULL,
    saldo_kw          REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS estado_excedente (
    id             INTEGER PRIMARY KEY CHECK (id = 1),
    estado         TEXT    NOT NULL CHECK (estado IN ('sem_excedente', 'com_excedente')),
    ultimo_periodo INTEGER NOT NULL
);
INSERT OR IGNORE INTO estado_excedente (id, estado, ultimo_periodo)
    VALUES (1, '{ESTADO_INICIAL}', {SEM_PERIODO});

CREATE TABLE IF NOT EXISTS estado_telhado (
    telhado_id    TEXT    PRIMARY KEY,
    anomalo       INTEGER NOT NULL CHECK (anomalo IN (0, 1)),
    desde_periodo INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS pedidos_intervencao (
    numero               INTEGER PRIMARY KEY AUTOINCREMENT,
    telhado_id           TEXT    NOT NULL,
    periodo              INTEGER NOT NULL,
    justificacao         TEXT    NOT NULL,
    origem_classificacao TEXT    NOT NULL,
    anomalia_event_id    TEXT    NOT NULL,
    criado_em            TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
    UNIQUE (telhado_id, periodo)
);
"""


def criar_esquema(con: sqlite3.Connection) -> None:
    con.executescript(ESQUEMA)
    outbox.criar_tabelas(con)  # outbox + processed_events; faz commit
    con.commit()


def abrir(caminho: str) -> sqlite3.Connection:
    """Abre (e cria, se preciso) a base de dados do serviço. `":memory:"` nos testes."""
    if caminho != ":memory:":
        Path(caminho).parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(caminho)
    criar_esquema(con)
    return con
