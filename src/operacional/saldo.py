"""Saldo de um período (ARCHITECTURE.md 1.4, "Saldo"). Função pura.

`producao_total_kw` e `consumo_total_kw` são as somas das leituras do período já sem duplicados
nem atrasadas; uma origem sem leitura não entra. `saldo_kw = produção − consumo`, a 3 casas.
Um período sem leituras tem totais e saldo a 0.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass

CASAS_DECIMAIS = 3


@dataclass(frozen=True)
class Saldo:
    periodo: int
    producao_total_kw: float
    consumo_total_kw: float
    saldo_kw: float


def calcular_saldo(periodo: int, producoes_kw: Iterable[float], consumos_kw: Iterable[float]) -> Saldo:
    # fsum: a soma não depende da ordem em que as leituras vêm da base de dados.
    producao = math.fsum(producoes_kw)
    consumo = math.fsum(consumos_kw)
    return Saldo(
        periodo=periodo,
        producao_total_kw=round(producao, CASAS_DECIMAIS),
        consumo_total_kw=round(consumo, CASAS_DECIMAIS),
        saldo_kw=round(producao - consumo, CASAS_DECIMAIS) + 0.0,  # + 0.0 tira o "-0.0"
    )
