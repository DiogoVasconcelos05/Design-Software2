"""Exatamente 40% abaixo é anomalia; menos de 3 vizinhos ou média abaixo de PRODUCAO_MIN_KW não é
avaliado; a rua inteira em baixo não gera anomalia; `producao.anomala` só sai na transição (1.4, 2.4.5).
"""

from src.operacional.detecao import detetar
from tests.apoio import TOPOLOGIA, eventos_outbox, fecho, operacional, processar_todos, rua_r1


def _r1(t1=3.0, t2=3.0, t3=3.0, t4=3.0):
    return {t: kw for t, kw in {"T1": t1, "T2": t2, "T3": t3, "T4": t4}.items() if kw is not None}


def _anomalos(leituras, minimo=0.1, anteriores=None):
    r = detetar(TOPOLOGIA, 0, leituras, anteriores or {}, minimo)
    return {a.telhado_id for a in r.avaliacoes if a.anomalo}, {a.telhado_id for a in r.avaliacoes}


def test_exatamente_40_por_cento_abaixo_e_anomalia():
    assert _anomalos(_r1(t3=1.8))[0] == {"T3"}       # 1,8 = 0,6 × 3,0
    assert _anomalos(_r1(t3=1.801))[0] == set()


def test_desvio_e_media_calculados():
    r = detetar(TOPOLOGIA, 0, _r1(t1=3.0, t2=2.9, t4=3.1, t3=1.5), {}, 0.1)
    (a,) = [a for a in r.avaliacoes if a.telhado_id == "T3"]
    assert abs(a.media_vizinhos_kw - 3.0) < 1e-9 and abs(a.desvio_percentual - 50.0) < 1e-9
    assert a.vizinhos == (("T1", 3.0), ("T2", 2.9), ("T4", 3.1))


def test_menos_de_3_vizinhos_nao_e_avaliado():
    anomalos, avaliados = _anomalos(_r1(t3=0.5, t4=None))
    assert anomalos == set() and avaliados == set()    # cada telhado só tem 2 vizinhos com leitura


def test_telhado_sem_leitura_nao_e_avaliado_nem_conta_como_vizinho():
    r = detetar(TOPOLOGIA, 0, {**_r1(t3=None), "T5": 3.0}, {}, 0.1)
    assert {a.telhado_id for a in r.avaliacoes} == set()


def test_media_abaixo_do_minimo_nao_e_avaliado():
    anomalos, avaliados = _anomalos(_r1(t1=0.05, t2=0.05, t3=0.0, t4=0.05))
    assert anomalos == set() and avaliados == set()
    assert _anomalos(_r1(t1=0.05, t2=0.05, t3=0.0, t4=0.05), minimo=0.01)[0] == {"T3"}


def test_rua_inteira_em_baixo_nao_gera_anomalia():
    anomalos, avaliados = _anomalos(_r1(t1=0.9, t2=0.85, t3=0.88, t4=0.92))
    assert anomalos == set() and avaliados == {"T1", "T2", "T3", "T4"}


def _anomalias_publicadas(con):
    return [(e.dados.telhado_id, e.dados.periodo) for e in eventos_outbox(con, "producao.anomala")]


def test_producao_anomala_so_na_transicao():
    con, svc = operacional()
    sequencia = [
        rua_r1(0),                 # normal
        rua_r1(1, t3=1.5),         # normal → anómalo: publica
        rua_r1(2, t3=1.4),         # continua anómalo: nada
        rua_r1(3, t3=1.4, t4=None),  # não avaliado (2 vizinhos): mantém anómalo
        rua_r1(4, t3=1.3),         # continua anómalo: nada
        rua_r1(5),                 # anómalo → normal
        rua_r1(6, t3=1.0),         # nova queda: publica outra vez
    ]
    linhas = []
    for n, leituras in enumerate(sequencia):
        linhas += processar_todos(con, svc, [*leituras, fecho(n)])

    assert _anomalias_publicadas(con) == [("T3", 1), ("T3", 6)]
    assert "[OPERACIONAL] T3 voltou ao normal em p5" in linhas
    assert "[OPERACIONAL] anomalia: T3 p1 (1.50 kW vs média 3.00 kW, −50%)" in linhas


def test_conteudo_de_producao_anomala():
    con, svc = operacional()
    processar_todos(con, svc, [*rua_r1(6, t1=3.01, t2=2.97, t3=1.49, t4=2.99), fecho(6)])
    (e,) = eventos_outbox(con, "producao.anomala")
    d = e.dados
    assert e.event_id == "producao.anomala:T3:6" and e.causation_id == "periodo.encerrado:6"
    assert (d.telhado_id, d.rua_id, d.membro_id, d.periodo, d.producao_telhado_kw) == ("T3", "R1", "M3", 6, 1.49)
    assert [(v.telhado_id, v.potencia_kw) for v in d.producao_vizinhos] == [("T1", 3.01), ("T2", 2.97), ("T4", 2.99)]
    assert (d.media_vizinhos_kw, d.num_vizinhos, d.desvio_percentual) == (2.99, 3, 50.17)


def test_ordem_no_outbox_saldo_excedente_anomalia():
    con, svc = operacional()
    processar_todos(con, svc, [*rua_r1(0, t3=1.0), fecho(0)])
    assert [e.tipo for e in eventos_outbox(con)] == ["saldo.calculado", "excedente.iniciado", "producao.anomala"]
