"""`consumidor-painel`: consome `q.painel` e mostra o estado público da cooperativa na consola
(ARCHITECTURE.md 1.3, 1.4 "Outras saídas na consola", 2.3).

    python -m src.painel.main

Uma linha por `saldo.calculado` e uma por cada mudança de excedente. Na linha do saldo,
`excedente: SIM` quando o saldo desse período é positivo (a definição do enunciado). Não se usa o
último `excedente.*` recebido porque, em cada período, o `saldo.calculado` chega antes do
`excedente.iniciado` / `excedente.terminado` desse mesmo período (ordem do outbox, 2.3).

Consumidor terminal: regista o `event_id`, faz `commit`, escreve na consola e só depois faz `ack`.
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

from src.common import idempotencia
from src.common.consola import kw
from src.common.envelope import (
    EXCEDENTE_INICIADO,
    EXCEDENTE_TERMINADO,
    SALDO_CALCULADO,
    Envelope,
    MensagemInvalida,
)

FILA = "q.painel"


def formatar(envelope: Envelope) -> list[str]:
    d = envelope.dados
    if envelope.tipo == SALDO_CALCULADO:
        return [
            f"[PAINEL] p{d.periodo} | produção {kw(d.producao_total_kw)} | consumo {kw(d.consumo_total_kw)} "
            f"| saldo {kw(d.saldo_kw, sinal=True)} | excedente: {'SIM' if d.saldo_kw > 0 else 'NÃO'}"
        ]
    if envelope.tipo == EXCEDENTE_INICIADO:
        return [f"[PAINEL] >>> EXCEDENTE INICIADO no período {d.periodo} <<<"]
    if envelope.tipo == EXCEDENTE_TERMINADO:
        return [f"[PAINEL] >>> EXCEDENTE TERMINADO no período {d.periodo} <<<"]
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
        config = carregar_config("painel")
    except ConfigInvalida as erro:
        print(f"[PAINEL] erro no arranque: {erro}", file=sys.stderr, flush=True)
        return 1
    con = abrir(config.db_path)

    def tratar(envelope: Envelope, _contexto: broker.Contexto) -> None:
        for linha in processar(con, envelope):
            print(linha, flush=True)

    broker.correr_consumidor(config, FILA, tratar)
    return 0


if __name__ == "__main__":
    sys.exit(main())
