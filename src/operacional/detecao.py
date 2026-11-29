"""Deteção de anomalias de produção (ARCHITECTURE.md 1.4 "Deteção" e 2.4.5). Função pura.

Para cada telhado T, com as leituras de N recebidas antes do fecho:
  1. T sem leitura em N → não é avaliado (e não conta como vizinho de ninguém);
  2. vizinhos = outros telhados da mesma rua com leitura em N; menos de 3 → não é avaliado;
  3. média dos vizinhos < PRODUCAO_MIN_KW → não é avaliado;
  4. anómalo ⇔ producao_T ≤ 0,6 × média; desvio = (média − producao_T) / média × 100.

Transições (2.4.5): só a passagem normal → anómalo gera `producao.anomala`; anómalo → normal
quando o telhado é avaliado e já não está 40% abaixo; um telhado não avaliado mantém o estado.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from src.common.topologia import Topologia

MIN_VIZINHOS = 3
LIMIAR = 0.6          # anómalo se producao ≤ 60% da média (40% ou mais abaixo)
_EPS = 1e-9           # "exatamente 40% abaixo" conta como anomalia, apesar dos erros de float


@dataclass(frozen=True)
class Avaliacao:
    telhado_id: str
    rua_id: str
    periodo: int
    producao_kw: float
    vizinhos: tuple[tuple[str, float], ...]   # (telhado_id, potencia_kw), pela ordem da topologia
    media_vizinhos_kw: float
    desvio_percentual: float
    anomalo: bool


@dataclass(frozen=True)
class ResultadoDetecao:
    avaliacoes: tuple[Avaliacao, ...]
    novas_anomalias: tuple[Avaliacao, ...]          # transições normal → anómalo (a publicar)
    recuperados: tuple[str, ...]                    # transições anómalo → normal
    estados: dict[str, bool]                        # estado de cada telhado avaliado, depois de N


def avaliar(
    topologia: Topologia,
    telhado_id: str,
    periodo: int,
    leituras: Mapping[str, float],
    producao_min_kw: float,
) -> Avaliacao | None:
    """Avalia um telhado em N, ou devolve `None` se não puder ser avaliado (passos 1–3)."""
    if telhado_id not in leituras:
        return None
    vizinhos = tuple((v, leituras[v]) for v in topologia.vizinhos(telhado_id) if v in leituras)
    if len(vizinhos) < MIN_VIZINHOS:
        return None
    media = sum(kw for _, kw in vizinhos) / len(vizinhos)
    if media < producao_min_kw:
        return None
    producao = leituras[telhado_id]
    return Avaliacao(
        telhado_id=telhado_id,
        rua_id=topologia.telhado(telhado_id).rua_id,
        periodo=periodo,
        producao_kw=producao,
        vizinhos=vizinhos,
        media_vizinhos_kw=media,
        desvio_percentual=(media - producao) / media * 100,
        anomalo=producao <= LIMIAR * media + _EPS,
    )


def detetar(
    topologia: Topologia,
    periodo: int,
    leituras: Mapping[str, float],
    estados_anteriores: Mapping[str, bool],
    producao_min_kw: float,
) -> ResultadoDetecao:
    """`leituras`: telhado_id → potência em N (só as recebidas antes do fecho).
    `estados_anteriores`: telhado_id → anómalo; um telhado ausente é normal.
    """
    avaliacoes: list[Avaliacao] = []
    novas: list[Avaliacao] = []
    recuperados: list[str] = []
    estados: dict[str, bool] = {}

    for telhado in topologia.telhados:
        a = avaliar(topologia, telhado.telhado_id, periodo, leituras, producao_min_kw)
        if a is None:
            continue
        avaliacoes.append(a)
        antes = estados_anteriores.get(a.telhado_id, False)
        estados[a.telhado_id] = a.anomalo
        if a.anomalo and not antes:
            novas.append(a)
        elif antes and not a.anomalo:
            recuperados.append(a.telhado_id)

    return ResultadoDetecao(tuple(avaliacoes), tuple(novas), tuple(recuperados), estados)
