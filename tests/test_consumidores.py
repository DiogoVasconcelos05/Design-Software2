"""Avisos e painel (F2): cada mudança de excedente é avisada e mostrada uma única vez, mesmo com
reentregas; o painel mostra cada saldo publicado (1.4 "Outras saídas na consola", 2.3).
"""

import pytest

from src.avisos import main as avisos
from src.common.envelope import MensagemInvalida, criar_envelope
from src.painel import main as painel


def _saldo(n, p, c, s):
    return criar_envelope("saldo.calculado", {"periodo": n, "producao_total_kw": p, "consumo_total_kw": c,
                                              "saldo_kw": s}, "servico-operacional", f"periodo.encerrado:{n}")


def _excedente(tipo, n, s):
    return criar_envelope(tipo, {"periodo": n, "saldo_kw": s}, "servico-operacional", f"periodo.encerrado:{n}")


def test_avisos():
    con = avisos.abrir(":memory:")
    assert avisos.processar(con, _excedente("excedente.iniciado", 12, 3.3)) == [
        "[AVISO] Começou um excedente no período 12 (saldo +3.300 kW). Bom momento para consumir."
    ]
    assert avisos.processar(con, _excedente("excedente.terminado", 15, -1.2)) == [
        "[AVISO] O excedente terminou no período 15 (saldo −1.200 kW)."
    ]
    assert avisos.processar(con, _excedente("excedente.terminado", 16, 0.0)) == [
        "[AVISO] O excedente terminou no período 16 (saldo 0.000 kW)."
    ]


def test_aviso_repetido_nao_sai_duas_vezes():
    con = avisos.abrir(":memory:")
    e = _excedente("excedente.iniciado", 12, 3.3)
    assert len(avisos.processar(con, e)) == 1
    assert avisos.processar(con, e) == []                                   # reentrega
    assert avisos.processar(con, _excedente("excedente.iniciado", 12, 3.3)) == []  # republicado


def test_painel():
    con = painel.abrir(":memory:")
    assert painel.processar(con, _saldo(12, 41.2, 37.9, 3.3)) == [
        "[PAINEL] p12 | produção 41.200 kW | consumo 37.900 kW | saldo +3.300 kW | excedente: SIM"
    ]
    assert painel.processar(con, _excedente("excedente.iniciado", 12, 3.3)) == [
        "[PAINEL] >>> EXCEDENTE INICIADO no período 12 <<<"
    ]
    assert painel.processar(con, _saldo(13, 10.0, 10.0, 0.0)) == [
        "[PAINEL] p13 | produção 10.000 kW | consumo 10.000 kW | saldo 0.000 kW | excedente: NÃO"
    ]
    assert painel.processar(con, _excedente("excedente.terminado", 13, 0.0)) == [
        "[PAINEL] >>> EXCEDENTE TERMINADO no período 13 <<<"
    ]
    assert painel.processar(con, _saldo(12, 41.2, 37.9, 3.3)) == []        # repetido


def test_tipo_errado_vai_para_a_dlq_sem_ficar_registado():
    con = painel.abrir(":memory:")
    relato = criar_envelope("relato.recebido", {"relato_id": "r", "telhado_id": "T3", "membro_id": "M3",
                                                "periodo": 0, "texto": "x", "timestamp_relato": "2026-06-01T08:00:00Z"},
                            "simulador")
    with pytest.raises(MensagemInvalida):
        painel.processar(con, relato)
    with pytest.raises(MensagemInvalida):
        avisos.processar(avisos.abrir(":memory:"), relato)
    assert con.execute("SELECT count(*) FROM processed_events").fetchone()[0] == 0


def test_estado_sobrevive_a_reinicio(tmp_path):
    caminho = str(tmp_path / "avisos.db")
    e = _excedente("excedente.iniciado", 2, 1.0)
    assert len(avisos.processar(avisos.abrir(caminho), e)) == 1
    assert avisos.processar(avisos.abrir(caminho), e) == []
