"""Uma leitura depois do fecho vai para a auditoria e o saldo publicado não muda; um duplicado de
uma leitura já contada não vai para a auditoria (2.4.1, 2.4.3).
"""

from tests.apoio import consumo, eventos_outbox, fecho, operacional, processar_todos, producao


def _auditoria(con):
    return con.execute(
        "SELECT origem, periodo, potencia_kw FROM leituras_atrasadas_auditoria ORDER BY rowid"
    ).fetchall()


def test_leitura_atrasada_vai_para_auditoria_e_nao_muda_o_saldo():
    con, svc = operacional()
    processar_todos(con, svc, [producao("T1", 2, 3.0), consumo("C1", 2, 1.0), fecho(2)])
    publicado = eventos_outbox(con, "saldo.calculado")[0].dados

    linhas = svc.processar(con, consumo("C5", 2, 0.8))

    assert linhas == ["[OPERACIONAL] leitura atrasada → auditoria: C5 p2"]
    assert _auditoria(con) == [("C5", 2, 0.8)]
    assert con.execute("SELECT count(*) FROM consumo WHERE casa_id = 'C5'").fetchone()[0] == 0
    assert eventos_outbox(con, "saldo.calculado")[0].dados == publicado  # nenhum recálculo
    assert len(eventos_outbox(con, "saldo.calculado")) == 1
    assert con.execute("SELECT saldo_kw FROM saldos WHERE periodo = 2").fetchone()[0] == 2.0


def test_atrasada_nao_afeta_o_periodo_seguinte():
    con, svc = operacional()
    processar_todos(con, svc, [fecho(2), producao("T1", 2, 3.0), producao("T1", 3, 1.0), fecho(3)])
    (s3,) = [e.dados for e in eventos_outbox(con, "saldo.calculado") if e.dados.periodo == 3]
    assert s3.producao_total_kw == 1.0


def test_duplicado_de_leitura_ja_contada_nao_vai_para_auditoria():
    con, svc = operacional()
    processar_todos(con, svc, [producao("T2", 3, 2.5), fecho(3)])
    linhas = svc.processar(con, producao("T2", 3, 2.5))  # reenvio do gateway depois do fecho
    assert linhas == ["[OPERACIONAL] duplicado ignorado: T2 p3"]
    assert _auditoria(con) == []


def test_reenvio_de_leitura_atrasada_fica_uma_vez_na_auditoria():
    con, svc = operacional()
    processar_todos(con, svc, [fecho(2), consumo("C5", 2, 0.8)])
    assert svc.processar(con, consumo("C5", 2, 0.8)) == ["[OPERACIONAL] duplicado ignorado: C5 p2"]
    assert _auditoria(con) == [("C5", 2, 0.8)]


def test_periodo_sem_leituras_publica_saldo_zero():
    con, svc = operacional()
    svc.processar(con, fecho(0))
    s = eventos_outbox(con, "saldo.calculado")[0].dados
    assert (s.producao_total_kw, s.consumo_total_kw, s.saldo_kw) == (0.0, 0.0, 0.0)
