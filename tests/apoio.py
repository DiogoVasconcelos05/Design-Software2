"""Ajudas comuns aos testes: topologia, base de dados em memória e construção de envelopes.

Uma reentrega do RabbitMQ é o mesmo envelope processado duas vezes; um reenvio do gateway é um
segundo envelope com a mesma origem e o mesmo período, mas `event_id` novo (1.5, "Testes").
"""

from __future__ import annotations

from pathlib import Path

from src.common import outbox
from src.common.envelope import Envelope, analisar, criar_envelope
from src.common.topologia import carregar_topologia
from src.operacional import db
from src.operacional.main import ServicoOperacional

RAIZ = Path(__file__).resolve().parents[1]
TOPOLOGIA = carregar_topologia(RAIZ / "config" / "topologia.json")
TS = "2026-06-01T08:15:00Z"


def operacional(caminho: str = ":memory:", producao_min_kw: float = 0.1):
    con = db.abrir(caminho)
    return con, ServicoOperacional(TOPOLOGIA, producao_min_kw)


def producao(telhado_id: str, periodo: int, kw: float) -> Envelope:
    rua = TOPOLOGIA.telhado(telhado_id).rua_id
    return criar_envelope(
        "producao.medida",
        {"telhado_id": telhado_id, "rua_id": rua, "periodo": periodo, "potencia_kw": kw, "timestamp_medicao": TS},
        "simulador",
    )


def consumo(casa_id: str, periodo: int, kw: float) -> Envelope:
    return criar_envelope(
        "consumo.medido",
        {"casa_id": casa_id, "periodo": periodo, "potencia_kw": kw, "timestamp_medicao": TS},
        "simulador",
    )


def fecho(periodo: int) -> Envelope:
    return criar_envelope("periodo.encerrado", {"periodo": periodo, "inicio": TS}, "simulador")


def classificada(telhado_id: str, periodo: int, causa: str, justificacao: str = "teste",
                 origem: str = "ia") -> Envelope:
    return criar_envelope(
        "anomalia.classificada",
        {"telhado_id": telhado_id, "membro_id": TOPOLOGIA.membro_de(telhado_id), "periodo": periodo,
         "causa": causa, "justificacao": justificacao, "origem_classificacao": origem},
        "servico-triagem",
        f"producao.anomala:{telhado_id}:{periodo}",
    )


def eventos_outbox(con, tipo: str | None = None) -> list[Envelope]:
    """Todos os eventos postos no outbox (publicados ou não), por ordem de inserção."""
    linhas = con.execute("SELECT payload FROM outbox ORDER BY rowid").fetchall()
    eventos = [analisar(p) for (p,) in linhas]
    return [e for e in eventos if tipo is None or e.tipo == tipo]


def rua_r1(periodo: int, t1=3.0, t2=3.0, t3=3.0, t4=3.0) -> list[Envelope]:
    """Leituras de produção da rua R1 (T1–T4); `None` = sem leitura."""
    valores = {"T1": t1, "T2": t2, "T3": t3, "T4": t4}
    return [producao(t, periodo, kw) for t, kw in valores.items() if kw is not None]


def processar_todos(con, servico, envelopes) -> list[str]:
    linhas = []
    for e in envelopes:
        linhas += servico.processar(con, e)
    return linhas


def drenar_para_lista(con) -> list[tuple[str, bytes]]:
    publicados: list[tuple[str, bytes]] = []
    outbox.drenar(con, lambda rk, corpo: publicados.append((rk, corpo)))
    return publicados
