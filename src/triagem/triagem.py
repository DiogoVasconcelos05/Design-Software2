"""Triagem de uma anomalia (ARCHITECTURE.md 3): vista → prompt → modelo → validação/regra →
registo → outbox.

`classificar` corre dentro da transação do *handler* de `producao.anomala`: a linha em `decisoes`
e o `anomalia.classificada` no outbox são gravados juntos. A triagem só escolhe a causa; a ação é
derivada pelo `servico-operacional`.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone

from src.common.envelope import ANOMALIA_CLASSIFICADA, Envelope, criar_envelope
from src.common.topologia import Topologia

from . import prompt, regra, validacao, vista
from .modelo import Modelo, ModeloIndisponivel

PRODUTOR = "servico-triagem"


@dataclass(frozen=True)
class Decisao:
    causa: str
    justificacao: str
    origem: str                  # "ia" | "fallback"
    regra_aplicada: int | None
    motivo_invalidade: str | None
    latencia_ms: int | None


def classificar(
    con: sqlite3.Connection, topologia: Topologia, modelo: Modelo, anomalia: Envelope
) -> tuple[list[Envelope], Decisao]:
    a = anomalia.dados
    dados = vista.montar_dados(con, topologia, a)
    sistema, utilizador = prompt.construir_pedido(dados)

    resposta_bruta = http_status = latencia = None
    tentativas = 0
    try:
        r = modelo.completar(sistema, utilizador)
        resposta_bruta, http_status, latencia, tentativas = r.texto, r.http_status, r.latencia_ms, r.tentativas
        v = validacao.validar(r.texto)
        motivo = v.motivo
        resposta = v.resposta
    except ModeloIndisponivel as erro:
        motivo, resposta = erro.motivo, None
        http_status, latencia, tentativas = erro.http_status, erro.latencia_ms, erro.tentativas

    if resposta is not None:
        decisao = Decisao(resposta.causa, resposta.justificacao, "ia", None, None, latencia)
    else:
        rr = regra.aplicar_regra(dados)
        decisao = Decisao(rr.causa, rr.justificacao, "fallback", rr.regra, motivo, latencia)

    con.execute(
        "INSERT OR REPLACE INTO decisoes (anomalia_event_id, telhado_id, periodo, modelo_nome, pedido, "
        "resposta_bruta, http_status, tentativas, latencia_ms, valida, motivo_invalidade, causa_final, "
        "justificacao_final, origem, regra_aplicada, decidido_em) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            anomalia.event_id,
            a.telhado_id,
            a.periodo,
            modelo.nome,
            json.dumps(
                [{"role": "system", "content": sistema}, {"role": "user", "content": utilizador}],
                ensure_ascii=False,
            ),
            resposta_bruta,
            http_status,
            tentativas,
            latencia,
            int(decisao.origem == "ia"),
            decisao.motivo_invalidade,
            decisao.causa,
            decisao.justificacao,
            decisao.origem,
            decisao.regra_aplicada,
            datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        ),
    )

    evento = criar_envelope(
        ANOMALIA_CLASSIFICADA,
        {
            "telhado_id": a.telhado_id,
            "membro_id": a.membro_id,
            "periodo": a.periodo,
            "causa": decisao.causa,
            "justificacao": decisao.justificacao,
            "origem_classificacao": decisao.origem,
        },
        PRODUTOR,
        anomalia.event_id,
    )
    return [evento], decisao


def linha_consola(telhado_id: str, periodo: int, d: Decisao) -> str:
    if d.origem == "ia":
        detalhe = f"ia, {d.latencia_ms} ms" if d.latencia_ms is not None else "ia"
    else:
        detalhe = f"fallback, regra #{d.regra_aplicada}, {d.motivo_invalidade}"
    return f"[TRIAGEM] {telhado_id} p{periodo} → {d.causa} ({detalhe})"
