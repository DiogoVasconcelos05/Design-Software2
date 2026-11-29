"""Vista local da triagem (ARCHITECTURE.md 3.1): atualização a partir de `producao.medida` e
`relato.recebido`, e montagem dos dados enviados ao modelo para uma anomalia.

A triagem só lê esta vista, a topologia (configuração) e a fotografia que vem em
`producao.anomala`; não chama nenhum outro componente.
"""

from __future__ import annotations

import sqlite3
import unicodedata
from typing import Any

from src.common.envelope import ProducaoAnomala, ProducaoMedida, RelatoRecebido
from src.common.topologia import Topologia

PERIODOS_HISTORICO = 4        # a última hora: N−3 … N
PERIODOS_RELATOS = 8          # 2 h: N−7 … N
MAX_RELATOS = 5
MAX_CARACTERES_RELATO = 500


# --- atualização --------------------------------------------------------------------------------


def registar_producao(con: sqlite3.Connection, d: ProducaoMedida) -> bool:
    """`INSERT OR IGNORE`: um duplicado não muda nada. Devolve `True` se a leitura era nova."""
    cursor = con.execute(
        "INSERT OR IGNORE INTO producao_vista (telhado_id, rua_id, periodo, potencia_kw) VALUES (?, ?, ?, ?)",
        (d.telhado_id, d.rua_id, d.periodo, d.potencia_kw),
    )
    return cursor.rowcount == 1


def registar_relato(con: sqlite3.Connection, d: RelatoRecebido) -> bool:
    cursor = con.execute(
        "INSERT OR IGNORE INTO relatos (relato_id, telhado_id, membro_id, periodo, texto) VALUES (?, ?, ?, ?, ?)",
        (d.relato_id, d.telhado_id, d.membro_id, d.periodo, d.texto),
    )
    return cursor.rowcount == 1


# --- montagem dos dados (3.1) -------------------------------------------------------------------


def limpar_texto(texto: str) -> str:
    """Tira os caracteres de controlo (trocados por espaço) e corta a 500 caracteres."""
    limpo = "".join(" " if unicodedata.category(c) == "Cc" else c for c in texto)
    return " ".join(limpo.split())[:MAX_CARACTERES_RELATO]


def _ponto(periodo: int, producao: float | None, media: float | None) -> dict[str, Any]:
    razao = round(producao / media, 3) if producao is not None and media else None
    return {
        "periodo": periodo,
        "producao_kw": round(producao, 3) if producao is not None else None,
        "media_vizinhos_kw": round(media, 3) if media is not None else None,
        "razao": razao,
    }


def historico(con: sqlite3.Connection, topologia: Topologia, a: ProducaoAnomala) -> list[dict[str, Any]]:
    """N−3 … N. Para N usam-se os valores do evento; para os anteriores, a vista. Em cada período,
    a média é a dos vizinhos com leitura nesse período; sem leitura do telhado ou sem vizinhos, o
    valor fica a `null` (e a razão também)."""
    n = a.periodo
    vizinhos = set(topologia.vizinhos(a.telhado_id))
    inicio = max(0, n - PERIODOS_HISTORICO + 1)
    linhas = con.execute(
        "SELECT telhado_id, periodo, potencia_kw FROM producao_vista "
        "WHERE rua_id = ? AND periodo BETWEEN ? AND ?",
        (a.rua_id, inicio, n - 1),
    ).fetchall()

    pontos = []
    for k in range(inicio, n):
        proprio = [kw for t, p, kw in linhas if p == k and t == a.telhado_id]
        dos_vizinhos = [kw for t, p, kw in linhas if p == k and t in vizinhos]
        media = sum(dos_vizinhos) / len(dos_vizinhos) if dos_vizinhos else None
        pontos.append(_ponto(k, proprio[0] if proprio else None, media))
    pontos.append(_ponto(n, a.producao_telhado_kw, a.media_vizinhos_kw))
    return pontos


def relatos_recentes(con: sqlite3.Connection, telhado_id: str, membro_id: str, n: int) -> list[dict[str, Any]]:
    """Relatos do membro responsável sobre este telhado, de N−7 a N: no máximo os 5 mais recentes,
    devolvidos por ordem cronológica."""
    linhas = con.execute(
        "SELECT periodo, texto FROM relatos WHERE telhado_id = ? AND membro_id = ? AND periodo BETWEEN ? AND ? "
        "ORDER BY periodo DESC, rowid DESC LIMIT ?",
        (telhado_id, membro_id, max(0, n - PERIODOS_RELATOS + 1), n, MAX_RELATOS),
    ).fetchall()
    return [{"periodo": p, "texto": limpar_texto(t)} for p, t in reversed(linhas)]


def montar_dados(con: sqlite3.Connection, topologia: Topologia, a: ProducaoAnomala) -> dict[str, Any]:
    """Os dados da 3.1, enviados ao modelo e usados pela regra sem IA."""
    membro = topologia.membro_de(a.telhado_id)
    return {
        "telhado": {"telhado_id": a.telhado_id, "rua_id": a.rua_id, "periodo": a.periodo},
        "historico": historico(con, topologia, a),
        "vizinhos_agora": [{"telhado_id": v.telhado_id, "potencia_kw": v.potencia_kw} for v in a.producao_vizinhos],
        "relatos": relatos_recentes(con, a.telhado_id, membro, a.periodo),
    }
