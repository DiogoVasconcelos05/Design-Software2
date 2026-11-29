"""Simulador: lê um cenário e publica os eventos (ARCHITECTURE.md 1.3 e 1.5).

    python -m simulador.main simulador/cenarios/demo.json
    docker compose run --rm simulador simulador/cenarios/demo.json

Os eventos vêm de `gerar_eventos` (função pura); aqui só se publicam, sem esperas entre
períodos. No fim imprime os saldos esperados de cada período, para comparar com o painel.
"""

from __future__ import annotations

import argparse
import sys

from src.common.broker import abrir_publicador
from src.common.config import ConfigInvalida, carregar_config
from src.common.envelope import (
    CONSUMO_MEDIDO,
    PERIODO_ENCERRADO,
    PRODUCAO_MEDIDA,
    RELATO_RECEBIDO,
    Envelope,
    serializar,
)
from src.common.topologia import TopologiaInvalida, carregar_topologia

from .gateway import chave
from .gerador import CenarioInvalido, carregar_cenario, gerar_eventos, saldos_esperados


def _kw(valor: float, sinal: bool = False) -> str:
    """Formato dos valores na consola: 3 casas decimais; com sinal (+/−) para o saldo."""
    if not sinal:
        return f"{valor:.3f} kW"
    return f"{'+' if valor > 0 else '−' if valor < 0 else ''}{abs(valor):.3f} kW"


def _linha(evento: Envelope, contadas: set, fechados: set, leituras_periodo: list[int]) -> str | None:
    """Linha de consola para um evento publicado, ou `None` para leituras normais (são muitas)."""
    if evento.tipo in (PRODUCAO_MEDIDA, CONSUMO_MEDIDO):
        k = chave(evento)
        origem, periodo = k
        if periodo in fechados:
            reenvio = " (reenvio)" if k in contadas else ""
            contadas.add(k)
            return f"[SIMULADOR] leitura atrasada{reenvio}: {origem} p{periodo}, depois do fecho"
        if k in contadas:
            return f"[SIMULADOR] reenvio do gateway: {origem} p{periodo}"
        contadas.add(k)
        leituras_periodo[0] += 1
        return None
    if evento.tipo == RELATO_RECEBIDO:
        d = evento.dados
        return f"[SIMULADOR] relato: {d.telhado_id} p{d.periodo} ({d.membro_id}): {d.texto!r}"
    if evento.tipo == PERIODO_ENCERRADO:
        fechados.add(evento.dados.periodo)
        n, leituras_periodo[0] = leituras_periodo[0], 0
        return f"[SIMULADOR] p{evento.dados.periodo} encerrado ({n} leituras a tempo)"
    return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="simulador", description="Publica os eventos de um cenário.")
    parser.add_argument("cenario", help="ficheiro de cenário, ex.: simulador/cenarios/demo.json")
    args = parser.parse_args(argv)

    try:
        config = carregar_config(None)
        topologia = carregar_topologia(config.topologia_path)
        cenario = carregar_cenario(args.cenario)
        eventos = gerar_eventos(cenario, topologia)
    except (ConfigInvalida, TopologiaInvalida, CenarioInvalido) as erro:
        print(f"[SIMULADOR] erro: {erro}", file=sys.stderr, flush=True)
        return 2

    print(
        f"[SIMULADOR] cenário {cenario.nome!r}: {cenario.periodos} períodos, {len(eventos)} eventos",
        flush=True,
    )

    ligacao, publicador = abrir_publicador(config)
    contadas: set = set()
    fechados: set = set()
    leituras_periodo = [0]
    try:
        for evento in eventos:
            publicador.publicar(evento.tipo, serializar(evento))
            linha = _linha(evento, contadas, fechados, leituras_periodo)
            if linha:
                print(linha, flush=True)
    finally:
        if ligacao.is_open:
            ligacao.close()

    print(f"[SIMULADOR] {len(eventos)} eventos publicados. Saldos esperados:", flush=True)
    for s in saldos_esperados(eventos):
        print(
            f"[SIMULADOR] esperado p{s.periodo} | produção {_kw(s.producao_total_kw)} | "
            f"consumo {_kw(s.consumo_total_kw)} | saldo {_kw(s.saldo_kw, sinal=True)}",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
