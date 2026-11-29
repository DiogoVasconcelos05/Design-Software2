"""`servico-operacional`: consome `q.operacional` e encaminha cada mensagem pela routing key
(ARCHITECTURE.md 1.3, 2.1, 2.3).

    python -m src.operacional.main

Cada *handler* recebe `(ligacao_sqlite, envelope)` e devolve a lista de eventos a pôr no outbox
(1.5). Corre dentro de `outbox.processar_em_transacao`: uma única transação com a deduplicação, a
lógica de negócio, o outbox e `processed_events`. As linhas de consola são juntadas durante o
*handler* e só escritas depois do `commit`, para uma transação desfeita não deixar linhas falsas.

`ServicoOperacional` não importa `pika`: os testes e os evals usam-no diretamente, sem *broker*.
"""

from __future__ import annotations

import sqlite3
import sys
from collections.abc import Callable

from src.common import outbox
from src.common.envelope import (
    ANOMALIA_CLASSIFICADA,
    CONSUMO_MEDIDO,
    PERIODO_ENCERRADO,
    PRODUCAO_ANOMALA,
    PRODUCAO_MEDIDA,
    SALDO_CALCULADO,
    Envelope,
    MensagemInvalida,
    criar_envelope,
)
from src.common.topologia import Topologia

from . import acoes, detecao, excedente
from .saldo import calcular_saldo

PRODUTOR = "servico-operacional"
FILA = "q.operacional"


def _kw(valor: float, sinal: bool = False) -> str:
    if not sinal:
        return f"{valor:.3f} kW"
    return f"{'+' if valor > 0 else '−' if valor < 0 else ''}{abs(valor):.3f} kW"


class ServicoOperacional:
    def __init__(self, topologia: Topologia, producao_min_kw: float) -> None:
        self.topologia = topologia
        self.producao_min_kw = producao_min_kw
        self._linhas: list[str] = []
        self._handlers: dict[str, Callable[[sqlite3.Connection, Envelope], list[Envelope]]] = {
            CONSUMO_MEDIDO: self.tratar_leitura,
            PRODUCAO_MEDIDA: self.tratar_leitura,
            PERIODO_ENCERRADO: self.tratar_fecho,
            ANOMALIA_CLASSIFICADA: self.tratar_classificacao,
        }

    # --- ponto de entrada ---------------------------------------------------------------------

    def processar(self, con: sqlite3.Connection, envelope: Envelope) -> list[str]:
        """Passo 1 de 2.3 para uma mensagem. Devolve as linhas de consola a escrever (já depois do
        `commit`). Uma mensagem já processada (mesmo `event_id`) não faz nada e não escreve nada.
        """
        self._linhas = []
        processada = outbox.processar_em_transacao(con, envelope, self.tratar)
        linhas, self._linhas = self._linhas, []
        return linhas if processada else []

    def tratar(self, con: sqlite3.Connection, envelope: Envelope) -> list[Envelope]:
        """Dispatcher por routing key."""
        handler = self._handlers.get(envelope.tipo)
        if handler is None:
            raise MensagemInvalida(f"{FILA} não trata {envelope.tipo!r}")
        return handler(con, envelope)

    def _escrever(self, linha: str) -> None:
        self._linhas.append(linha)

    # --- telemetria (2.4.1, 2.4.3) ------------------------------------------------------------

    def tratar_leitura(self, con: sqlite3.Connection, envelope: Envelope) -> list[Envelope]:
        d = envelope.dados
        if envelope.tipo == PRODUCAO_MEDIDA:
            if not self.topologia.existe_telhado(d.telhado_id):
                raise MensagemInvalida(f"telhado desconhecido: {d.telhado_id}")
            if self.topologia.telhado(d.telhado_id).rua_id != d.rua_id:
                raise MensagemInvalida(f"{d.telhado_id} não pertence à rua {d.rua_id}")
            origem, tabela, coluna = d.telhado_id, "producao", "telhado_id"
        else:
            if not self.topologia.existe_casa(d.casa_id):
                raise MensagemInvalida(f"casa desconhecida: {d.casa_id}")
            origem, tabela, coluna = d.casa_id, "consumo", "casa_id"

        # (1) já existe para esta origem e período? → duplicado
        existe = con.execute(
            f"SELECT 1 FROM {tabela} WHERE {coluna} = ? AND periodo = ?", (origem, d.periodo)
        ).fetchone()
        if existe:
            self._escrever(f"[OPERACIONAL] duplicado ignorado: {origem} p{d.periodo}")
            return []

        # (2) o período já está fechado? → auditoria; nunca entra no saldo publicado
        fechado = con.execute(
            "SELECT 1 FROM periodos_fechados WHERE periodo = ?", (d.periodo,)
        ).fetchone()
        if fechado:
            cursor = con.execute(
                "INSERT OR IGNORE INTO leituras_atrasadas_auditoria "
                "(origem, tipo, periodo, potencia_kw, event_id) VALUES (?, ?, ?, ?, ?)",
                (origem, envelope.tipo, d.periodo, d.potencia_kw, envelope.event_id),
            )
            if cursor.rowcount == 1:
                self._escrever(f"[OPERACIONAL] leitura atrasada → auditoria: {origem} p{d.periodo}")
            else:
                self._escrever(f"[OPERACIONAL] duplicado ignorado: {origem} p{d.periodo}")
            return []

        # (3) caso contrário, é guardada
        if envelope.tipo == PRODUCAO_MEDIDA:
            con.execute(
                "INSERT INTO producao (telhado_id, rua_id, periodo, potencia_kw, event_id) "
                "VALUES (?, ?, ?, ?, ?)",
                (d.telhado_id, d.rua_id, d.periodo, d.potencia_kw, envelope.event_id),
            )
        else:
            con.execute(
                "INSERT INTO consumo (casa_id, periodo, potencia_kw, event_id) VALUES (?, ?, ?, ?)",
                (d.casa_id, d.periodo, d.potencia_kw, envelope.event_id),
            )
        return []

    # --- fecho do período: saldo, excedente, deteção ------------------------------------------

    def tratar_fecho(self, con: sqlite3.Connection, envelope: Envelope) -> list[Envelope]:
        n = envelope.dados.periodo
        causa = envelope.event_id

        # Segunda barreira (2.4.2): um período já fechado nunca volta a ser calculado.
        cursor = con.execute("INSERT OR IGNORE INTO periodos_fechados (periodo) VALUES (?)", (n,))
        if cursor.rowcount == 0:
            self._escrever(f"[OPERACIONAL] p{n} já estava fechado; ignorado")
            return []

        eventos: list[Envelope] = []

        # Saldo (1.4)
        producoes = [r[0] for r in con.execute("SELECT potencia_kw FROM producao WHERE periodo = ?", (n,))]
        consumos = [r[0] for r in con.execute("SELECT potencia_kw FROM consumo WHERE periodo = ?", (n,))]
        s = calcular_saldo(n, producoes, consumos)
        con.execute(
            "INSERT INTO saldos (periodo, producao_total_kw, consumo_total_kw, saldo_kw) VALUES (?, ?, ?, ?)",
            (n, s.producao_total_kw, s.consumo_total_kw, s.saldo_kw),
        )
        eventos.append(
            criar_envelope(
                SALDO_CALCULADO,
                {
                    "periodo": n,
                    "producao_total_kw": s.producao_total_kw,
                    "consumo_total_kw": s.consumo_total_kw,
                    "saldo_kw": s.saldo_kw,
                },
                PRODUTOR,
                causa,
            )
        )
        self._escrever(
            f"[OPERACIONAL] p{n} fechado: produção {_kw(s.producao_total_kw)}, "
            f"consumo {_kw(s.consumo_total_kw)}, saldo {_kw(s.saldo_kw, sinal=True)}"
        )

        # Máquina de estados do excedente (1.4), na mesma transação do saldo
        estado, ultimo = con.execute(
            "SELECT estado, ultimo_periodo FROM estado_excedente WHERE id = 1"
        ).fetchone()
        t = excedente.transicao(estado, ultimo, n, s.saldo_kw)
        if not t.avanca:
            # Fecho fora de ordem: saldo publicado, mas nem o excedente nem a deteção avançam.
            self._escrever(
                f"[OPERACIONAL] p{n} fechado fora de ordem (último p{ultimo}): "
                f"excedente e deteção não avançam"
            )
            return eventos
        con.execute(
            "UPDATE estado_excedente SET estado = ?, ultimo_periodo = ? WHERE id = 1",
            (t.novo_estado, n),
        )
        if t.evento:
            eventos.append(criar_envelope(t.evento, {"periodo": n, "saldo_kw": s.saldo_kw}, PRODUTOR, causa))

        # Deteção de anomalias (1.4, 2.4.5), só com as leituras de N recebidas antes do fecho
        eventos += self._detetar(con, n, causa)
        return eventos

    def _detetar(self, con: sqlite3.Connection, n: int, causa: str) -> list[Envelope]:
        leituras = dict(con.execute("SELECT telhado_id, potencia_kw FROM producao WHERE periodo = ?", (n,)))
        anteriores = {t: bool(a) for t, a in con.execute("SELECT telhado_id, anomalo FROM estado_telhado")}
        r = detecao.detetar(self.topologia, n, leituras, anteriores, self.producao_min_kw)

        for telhado_id, anomalo in r.estados.items():
            if anomalo != anteriores.get(telhado_id, False) or telhado_id not in anteriores:
                con.execute(
                    "INSERT INTO estado_telhado (telhado_id, anomalo, desde_periodo) VALUES (?, ?, ?) "
                    "ON CONFLICT (telhado_id) DO UPDATE SET anomalo = excluded.anomalo, "
                    "desde_periodo = excluded.desde_periodo",
                    (telhado_id, int(anomalo), n),
                )
        for telhado_id in r.recuperados:
            self._escrever(f"[OPERACIONAL] {telhado_id} voltou ao normal em p{n}")

        eventos = []
        for a in r.novas_anomalias:
            eventos.append(
                criar_envelope(
                    PRODUCAO_ANOMALA,
                    {
                        "telhado_id": a.telhado_id,
                        "rua_id": a.rua_id,
                        "membro_id": self.topologia.membro_de(a.telhado_id),
                        "periodo": n,
                        "producao_telhado_kw": a.producao_kw,
                        "producao_vizinhos": [
                            {"telhado_id": v, "potencia_kw": kw} for v, kw in a.vizinhos
                        ],
                        "media_vizinhos_kw": round(a.media_vizinhos_kw, 3),
                        "num_vizinhos": len(a.vizinhos),
                        "desvio_percentual": round(a.desvio_percentual, 2),
                    },
                    PRODUTOR,
                    causa,
                )
            )
            self._escrever(
                f"[OPERACIONAL] anomalia: {a.telhado_id} p{n} ({a.producao_kw:.2f} kW vs média "
                f"{a.media_vizinhos_kw:.2f} kW, −{a.desvio_percentual:.0f}%)"
            )
        return eventos

    # --- executor de ações (1.4 "Ações") ------------------------------------------------------

    def tratar_classificacao(self, con: sqlite3.Connection, envelope: Envelope) -> list[Envelope]:
        d = envelope.dados
        if not self.topologia.existe_telhado(d.telhado_id):
            raise MensagemInvalida(f"telhado desconhecido: {d.telhado_id}")
        acao = acoes.acao_para(d.causa)  # só a causa decide; a justificação não entra aqui

        if acao == "nenhuma":
            self._escrever(acoes.linha_sombra(d.telhado_id))
        elif acao == "avisar_membro":
            # O destinatário vem da topologia (o membro responsável), não do texto de ninguém.
            membro = self.topologia.membro_de(d.telhado_id)
            self._escrever(acoes.linha_aviso_membro(membro, d.telhado_id))
        else:  # registar_pedido
            cursor = con.execute(
                "INSERT OR IGNORE INTO pedidos_intervencao "
                "(telhado_id, periodo, justificacao, origem_classificacao, anomalia_event_id) "
                "VALUES (?, ?, ?, ?, ?)",
                (
                    d.telhado_id,
                    d.periodo,
                    d.justificacao,
                    d.origem_classificacao,
                    envelope.causation_id or f"{PRODUCAO_ANOMALA}:{d.telhado_id}:{d.periodo}",
                ),
            )
            if cursor.rowcount == 1:
                self._escrever(acoes.linha_pedido(cursor.lastrowid, d.telhado_id, d.periodo))
        return []


def main() -> int:
    from src.common import broker  # importado aqui: o resto do módulo não precisa de pika
    from src.common.config import ConfigInvalida, carregar_config
    from src.common.topologia import TopologiaInvalida, carregar_topologia

    from . import db

    try:
        config = carregar_config("operacional")
        topologia = carregar_topologia(config.topologia_path)
    except (ConfigInvalida, TopologiaInvalida) as erro:
        print(f"[OPERACIONAL] erro no arranque: {erro}", file=sys.stderr, flush=True)
        return 1

    con = db.abrir(config.db_path)
    servico = ServicoOperacional(topologia, config.producao_min_kw)

    def drenar(contexto: broker.Contexto) -> None:
        outbox.drenar(con, contexto.publicador)

    def tratar(envelope: Envelope, contexto: broker.Contexto) -> None:
        for linha in servico.processar(con, envelope):   # passo 1 (commit)
            print(linha, flush=True)
        drenar(contexto)                                  # passo 2; o ack (passo 3) é do broker

    broker.correr_consumidor(config, FILA, tratar, ao_ligar=drenar)
    return 0


if __name__ == "__main__":
    sys.exit(main())
