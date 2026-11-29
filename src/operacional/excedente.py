"""Máquina de estados do excedente (ARCHITECTURE.md 1.4). Função pura.

| Estado atual    | Condição em N | Novo estado     | Evento              |
| sem_excedente   | saldo > 0     | com_excedente   | excedente.iniciado  |
| sem_excedente   | saldo ≤ 0     | sem_excedente   | —                   |
| com_excedente   | saldo ≤ 0     | sem_excedente   | excedente.terminado |
| com_excedente   | saldo > 0     | com_excedente   | —                   |

O estado inicial é `sem_excedente`; saldo exatamente 0 não é excedente. A máquina só avança se
`N > ultimo_periodo`: um fecho fora de ordem não muda o estado.
"""

from __future__ import annotations

from dataclasses import dataclass

from src.common.envelope import EXCEDENTE_INICIADO, EXCEDENTE_TERMINADO

SEM_EXCEDENTE = "sem_excedente"
COM_EXCEDENTE = "com_excedente"
ESTADO_INICIAL = SEM_EXCEDENTE
SEM_PERIODO = -1  # `ultimo_periodo` antes do primeiro fecho


@dataclass(frozen=True)
class Transicao:
    avanca: bool            # False: período fora de ordem; estado e ultimo_periodo não mudam
    novo_estado: str
    evento: str | None      # EXCEDENTE_INICIADO, EXCEDENTE_TERMINADO ou None


def transicao(estado_atual: str, ultimo_periodo: int, periodo: int, saldo_kw: float) -> Transicao:
    if estado_atual not in (SEM_EXCEDENTE, COM_EXCEDENTE):
        raise ValueError(f"estado de excedente desconhecido: {estado_atual!r}")
    if periodo <= ultimo_periodo:
        return Transicao(avanca=False, novo_estado=estado_atual, evento=None)

    excedente = saldo_kw > 0
    if estado_atual == SEM_EXCEDENTE and excedente:
        return Transicao(True, COM_EXCEDENTE, EXCEDENTE_INICIADO)
    if estado_atual == COM_EXCEDENTE and not excedente:
        return Transicao(True, SEM_EXCEDENTE, EXCEDENTE_TERMINADO)
    return Transicao(True, estado_atual, None)
