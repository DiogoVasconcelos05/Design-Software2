"""`consumidor-avisos`: consome `q.avisos` e avisa os membros quando um excedente começa ou acaba
(ARCHITECTURE.md 1.3, 1.4 "Outras saídas na consola", 2.3).

    python -m src.avisos.main

Consumidor terminal: regista o `event_id` em `processed_events`, faz `commit`, escreve na consola
e só depois o broker faz `basic_ack`. Um evento repetido não gera um segundo aviso.
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

from src.common import idempotencia
from src.common.consola import kw
from src.common.envelope import EXCEDENTE_INICIADO, EXCEDENTE_TERMINADO, Envelope, MensagemInvalida

FILA = "q.avisos"


def formatar(envelope: Envelope) -> list[str]:
    d = envelope.dados
    if envelope.tipo == EXCEDENTE_INICIADO:
        return [
            f"[AVISO] Começou um excedente no período {d.periodo} "
            f"(saldo {kw(d.saldo_kw, sinal=True)}). Bom momento para consumir."
        ]
    if envelope.tipo == EXCEDENTE_TERMINADO:
        return [f"[AVISO] O excedente terminou no período {d.periodo} (saldo {kw(d.saldo_kw, sinal=True)})."]
    raise MensagemInvalida(f"{FILA} não trata {envelope.tipo!r}")


def abrir(caminho: str) -> sqlite3.Connection:
    if caminho != ":memory:":
        Path(caminho).parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(caminho)
    idempotencia.criar_tabela(con)
    con.commit()
    return con


def processar(con: sqlite3.Connection, envelope: Envelope) -> list[str]:
    return idempotencia.processar_uma_vez(con, envelope, formatar)


def main() -> int:
    from src.common import broker
    from src.common.config import ConfigInvalida, carregar_config

    try:
        config = carregar_config("avisos")
    except ConfigInvalida as erro:
        print(f"[AVISO] erro no arranque: {erro}", file=sys.stderr, flush=True)
        return 1
    con = abrir(config.db_path)

    def tratar(envelope: Envelope, _contexto: broker.Contexto) -> None:
        for linha in processar(con, envelope):
            print(linha, flush=True)

    broker.correr_consumidor(config, FILA, tratar)
    return 0


if __name__ == "__main__":
    sys.exit(main())
