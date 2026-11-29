"""Falha simulada entre o `commit` e a publicação: na reentrega, o evento pendente é publicado com o
mesmo `event_id`, e o consumidor descarta a segunda cópia (2.3).
"""

import sqlite3

import pytest

from src.common import idempotencia, outbox
from src.common.envelope import analisar
from tests.apoio import drenar_para_lista, fecho, operacional, processar_todos, producao


class BrokerEmBaixo(Exception):
    pass


def _falha(_rk, _corpo):
    raise BrokerEmBaixo()


def test_falha_entre_commit_e_publicacao():
    con, svc = operacional()
    f = fecho(3)
    processar_todos(con, svc, [producao("T1", 3, 2.0), f])   # passo 1: commit feito

    with pytest.raises(BrokerEmBaixo):                       # passo 2 falha; não há ack
        outbox.drenar(con, _falha)

    assert svc.processar(con, f) == []                       # reentrega: duplicado, não faz nada
    publicados = drenar_para_lista(con)                      # ... mas o pendente é publicado
    assert [analisar(c).event_id for _, c in publicados] == ["saldo.calculado:3", "excedente.iniciado:3"]
    assert drenar_para_lista(con) == []                      # nada fica pendente


def test_publicado_duas_vezes_e_descartado_pelo_consumidor():
    """Falha depois de publicar e antes de marcar `publicado = 1`: sai uma segunda cópia com o
    mesmo `event_id`, e um consumidor com `processed_events` só a trata uma vez."""
    con, svc = operacional()
    processar_todos(con, svc, [fecho(0)])

    entregues: list[bytes] = []

    def publica_e_falha(_rk, corpo):
        entregues.append(corpo)
        raise BrokerEmBaixo()                                # o confirm "perdeu-se"

    with pytest.raises(BrokerEmBaixo):
        outbox.drenar(con, publica_e_falha)
    entregues += [c for _, c in drenar_para_lista(con)]
    assert len(entregues) == 2

    consumidor = sqlite3.connect(":memory:")
    idempotencia.criar_tabela(consumidor)
    tratados = []
    for corpo in entregues:
        e = analisar(corpo)
        if idempotencia.marcar_processado(consumidor, e.event_id):
            tratados.append(e.event_id)
        consumidor.commit()
    assert tratados == ["saldo.calculado:0"]


def test_outbox_drenado_ao_arrancar(tmp_path):
    caminho = str(tmp_path / "operacional.db")
    con, svc = operacional(caminho)
    processar_todos(con, svc, [fecho(0)])
    con.close()                                              # o processo morre antes de publicar

    con, _ = operacional(caminho)                            # arranque: ao_ligar drena o outbox
    assert [analisar(c).event_id for _, c in drenar_para_lista(con)] == ["saldo.calculado:0"]


def test_handler_que_falha_nao_deixa_nada():
    con, svc = operacional()
    processar_todos(con, svc, [producao("T1", 3, 2.0)])

    def rebenta(*_):
        raise RuntimeError("bug")

    svc._handlers["periodo.encerrado"] = rebenta
    with pytest.raises(RuntimeError):
        svc.processar(con, fecho(3))
    assert con.execute("SELECT count(*) FROM outbox").fetchone()[0] == 0
    assert con.execute("SELECT count(*) FROM processed_events WHERE event_id LIKE 'periodo%'").fetchone()[0] == 0
