"""As quatro transições da tabela em 1.4; saldo 0 não é excedente; o estado sobrevive a um
reinício (é relido do SQLite); um fecho fora de ordem não muda o estado.
"""

import pytest

from src.operacional.excedente import COM_EXCEDENTE, SEM_EXCEDENTE, transicao
from tests.apoio import consumo, eventos_outbox, fecho, operacional, processar_todos, producao


@pytest.mark.parametrize(
    "estado, saldo, novo, evento",
    [
        (SEM_EXCEDENTE, 0.5, COM_EXCEDENTE, "excedente.iniciado"),
        (SEM_EXCEDENTE, -0.5, SEM_EXCEDENTE, None),
        (COM_EXCEDENTE, -0.5, SEM_EXCEDENTE, "excedente.terminado"),
        (COM_EXCEDENTE, 0.5, COM_EXCEDENTE, None),
        (SEM_EXCEDENTE, 0.0, SEM_EXCEDENTE, None),               # saldo 0 não é excedente
        (COM_EXCEDENTE, 0.0, SEM_EXCEDENTE, "excedente.terminado"),
    ],
)
def test_tabela_de_transicoes(estado, saldo, novo, evento):
    t = transicao(estado, ultimo_periodo=4, periodo=5, saldo_kw=saldo)
    assert (t.avanca, t.novo_estado, t.evento) == (True, novo, evento)


def test_periodo_anterior_nao_avanca():
    t = transicao(SEM_EXCEDENTE, ultimo_periodo=5, periodo=3, saldo_kw=9.0)
    assert (t.avanca, t.novo_estado, t.evento) == (False, SEM_EXCEDENTE, None)


def _periodo(n, saldo):
    """Leituras que dão o saldo pedido no período n, seguidas do fecho."""
    return [producao("T1", n, max(saldo, 0.0)), consumo("C1", n, max(-saldo, 0.0)), fecho(n)]


def _excedentes(con):
    return [(e.tipo, e.dados.periodo, e.dados.saldo_kw) for e in eventos_outbox(con)
            if e.tipo.startswith("excedente.")]


def test_inicio_e_fim_publicados_so_na_mudanca():
    con, svc = operacional()
    for n, saldo in enumerate([-1.0, 2.0, 3.0, 0.0, -2.0, 1.0]):
        processar_todos(con, svc, _periodo(n, saldo))
    assert _excedentes(con) == [
        ("excedente.iniciado", 1, 2.0),
        ("excedente.terminado", 3, 0.0),
        ("excedente.iniciado", 5, 1.0),
    ]
    e = [e for e in eventos_outbox(con) if e.tipo.startswith("excedente.")][0]
    assert e.event_id == "excedente.iniciado:1" and e.causation_id == "periodo.encerrado:1"


def test_estado_sobrevive_a_um_reinicio(tmp_path):
    caminho = str(tmp_path / "operacional.db")
    con, svc = operacional(caminho)
    processar_todos(con, svc, _periodo(0, 2.0))
    con.close()

    con, svc = operacional(caminho)  # novo processo: o estado é relido do SQLite
    assert con.execute("SELECT estado, ultimo_periodo FROM estado_excedente").fetchone() == (COM_EXCEDENTE, 0)
    processar_todos(con, svc, _periodo(1, 3.0) + _periodo(2, -1.0))
    assert _excedentes(con) == [("excedente.iniciado", 0, 2.0), ("excedente.terminado", 2, -1.0)]


def test_fecho_fora_de_ordem_publica_saldo_mas_nao_muda_o_estado():
    con, svc = operacional()
    processar_todos(con, svc, _periodo(5, -1.0))
    linhas = processar_todos(con, svc, _periodo(3, 4.0))
    assert [e.dados.periodo for e in eventos_outbox(con, "saldo.calculado")] == [5, 3]
    assert _excedentes(con) == []
    assert con.execute("SELECT estado, ultimo_periodo FROM estado_excedente").fetchone() == (SEM_EXCEDENTE, 5)
    assert any("fora de ordem" in linha for linha in linhas)
