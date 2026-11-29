"""Formato dos valores nas linhas de consola (ARCHITECTURE.md 1.4, "Outras saídas na consola").

Valores em kW com 3 casas decimais; o saldo leva sempre sinal: `+`, `−` (sinal de menos Unicode)
ou nenhum se for 0.
"""

from __future__ import annotations


def kw(valor: float, sinal: bool = False) -> str:
    if not sinal:
        return f"{valor:.3f} kW"
    marca = "+" if valor > 0 else "−" if valor < 0 else ""
    return f"{marca}{abs(valor):.3f} kW"
