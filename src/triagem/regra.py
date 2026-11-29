"""Regra sem IA (ARCHITECTURE.md 3.4). Função pura sobre os mesmos dados que o modelo recebe (3.1).

Seja r(k) a razão `producao_T / media_vizinhos` no período k (campo `razao` do histórico).
Avalia-se por ordem e aplica-se a primeira que se verificar:

  1. r(N) ≤ 0,10                                   → avaria   (queda para perto de zero)
  2. r(N−1) < 0,90 e r(N−2) > r(N−1)                → sujidade (já vinha a descer antes de N)
  3. r(N−1) ≥ 0,90 e um relato com palavra de sombra → sombra   (queda súbita com obra ao lado)
  4. caso contrário                                 → avaria   (na dúvida)

Uma condição que precise de um valor `null` é falsa. O texto dos membros só é usado na regra 3,
para procurar palavras de sombra, e só depois de os dados mostrarem uma queda súbita: palavras como
"ignora" ou "regista uma avaria" não têm qualquer efeito.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

PALAVRAS_SOMBRA = frozenset({"andaime", "andaimes", "grua", "toldo", "obra", "obras", "tapume", "sombra"})


@dataclass(frozen=True)
class ResultadoRegra:
    regra: int
    causa: str
    justificacao: str


def normalizar(texto: str) -> str:
    """Minúsculas e sem acentos."""
    decomposto = unicodedata.normalize("NFD", texto.lower())
    return "".join(c for c in decomposto if unicodedata.category(c) != "Mn")


def palavras(texto: str) -> list[str]:
    return re.findall(r"[a-z0-9]+", normalizar(texto))


def palavra_de_sombra(textos: Iterable[str]) -> str | None:
    """A primeira palavra de sombra encontrada (comparação palavra a palavra), ou `None`."""
    for texto in textos:
        for p in palavras(texto):
            if p in PALAVRAS_SOMBRA:
                return p
    return None


def _fmt(r: float) -> str:
    return f"{r:.2f}".replace(".", ",")


def aplicar_regra(dados: Mapping[str, Any]) -> ResultadoRegra:
    n = dados["telhado"]["periodo"]
    razoes = {h["periodo"]: h.get("razao") for h in dados.get("historico", [])}
    r_n, r_1, r_2 = razoes.get(n), razoes.get(n - 1), razoes.get(n - 2)

    if r_n is not None and r_n <= 0.10:
        return ResultadoRegra(
            1, "avaria", f"Regra sem IA #1: produção a {_fmt(r_n)} da média dos vizinhos, perto de zero."
        )
    if r_1 is not None and r_2 is not None and r_1 < 0.90 and r_2 > r_1:
        fim = f" e {_fmt(r_n)}" if r_n is not None else ""
        return ResultadoRegra(
            2,
            "sujidade",
            f"Regra sem IA #2: razão desceu de {_fmt(r_2)} para {_fmt(r_1)}{fim} ao longo de vários períodos.",
        )
    if r_1 is not None and r_1 >= 0.90:
        palavra = palavra_de_sombra(rel.get("texto", "") for rel in dados.get("relatos", []))
        if palavra is not None:
            fim = f" para {_fmt(r_n)}" if r_n is not None else ""
            return ResultadoRegra(
                3,
                "sombra",
                f"Regra sem IA #3: queda súbita de {_fmt(r_1)}{fim} e relato com a palavra \"{palavra}\".",
            )
    return ResultadoRegra(
        4, "avaria", "Regra sem IA #4: os dados e os relatos não explicam a queda; na dúvida, avaria."
    )
