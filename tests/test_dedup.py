"""O mesmo valor (origem, período) conta uma vez, quer venha de um reenvio do gateway quer de uma
reentrega do RabbitMQ; um evento de domínio repetido (mesmo `event_id`) é ignorado (2.4.1, 2.4.2).
"""

from tests.apoio import (
    classificada,
    consumo,
    eventos_outbox,
    fecho,
    operacional,
    processar_todos,
    producao,
)


def _saldo(con, periodo):
    (saldo,) = [e for e in eventos_outbox(con, "saldo.calculado") if e.dados.periodo == periodo]
    return saldo.dados


def test_reenvio_do_gateway_conta_uma_vez():
    con, svc = operacional()
    leitura = producao("T2", 3, 2.5)
    reenvio = producao("T2", 3, 2.5)  # mesma origem e período, event_id novo
    assert leitura.event_id != reenvio.event_id

    processar_todos(con, svc, [leitura, consumo("C1", 3, 1.0)])
    linhas = svc.processar(con, reenvio)
    processar_todos(con, svc, [fecho(3)])

    assert linhas == ["[OPERACIONAL] duplicado ignorado: T2 p3"]
    assert con.execute("SELECT count(*) FROM producao WHERE telhado_id = 'T2'").fetchone()[0] == 1
    s = _saldo(con, 3)
    assert (s.producao_total_kw, s.consumo_total_kw, s.saldo_kw) == (2.5, 1.0, 1.5)


def test_reenvio_com_valor_diferente_mantem_o_primeiro():
    con, svc = operacional()
    processar_todos(con, svc, [consumo("C1", 0, 1.0), consumo("C1", 0, 9.0), fecho(0)])
    assert _saldo(con, 0).consumo_total_kw == 1.0


def test_reentrega_do_rabbitmq_conta_uma_vez():
    con, svc = operacional()
    leitura = consumo("C5", 2, 0.7)
    svc.processar(con, leitura)
    assert svc.processar(con, leitura) == []  # mesmo envelope: no-op, sem linhas
    processar_todos(con, svc, [fecho(2)])
    assert con.execute("SELECT count(*) FROM consumo").fetchone()[0] == 1
    assert _saldo(con, 2).consumo_total_kw == 0.7


def test_fecho_repetido_e_ignorado():
    con, svc = operacional()
    f = fecho(4)
    processar_todos(con, svc, [producao("T1", 4, 3.0), f])
    assert svc.processar(con, f) == []
    assert len(eventos_outbox(con, "saldo.calculado")) == 1
    assert con.execute("SELECT count(*) FROM saldos").fetchone()[0] == 1


def test_fecho_com_outro_event_id_tambem_nao_recalcula():
    """`periodos_fechados` é a segunda barreira, mesmo que o event_id não fosse determinístico."""
    con, svc = operacional()
    processar_todos(con, svc, [producao("T1", 4, 3.0), fecho(4)])
    outro = fecho(4).model_copy(update={"event_id": "outro-id"})
    assert svc.processar(con, outro) == ["[OPERACIONAL] p4 já estava fechado; ignorado"]
    assert len(eventos_outbox(con, "saldo.calculado")) == 1


def test_classificacao_repetida_gera_um_so_pedido():
    con, svc = operacional()
    c = classificada("T3", 6, "avaria")
    primeira = svc.processar(con, c)
    assert primeira == ["[PEDIDO DE INTERVENÇÃO #1] Telhado T3, período 6 — tratado pelos gestores."]
    assert svc.processar(con, c) == []
    # mesmo facto republicado com outro event_id: UNIQUE(telhado_id, periodo) impede o 2.º pedido
    assert svc.processar(con, c.model_copy(update={"event_id": "x"})) == []
    assert con.execute("SELECT count(*) FROM pedidos_intervencao").fetchone()[0] == 1
