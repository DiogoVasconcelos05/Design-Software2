"""Validação da resposta do modelo (ARCHITECTURE.md 3.3). Função pura.

A resposta é aceite só se, por esta ordem:
  1. chegou (quem chama trata `ModeloIndisponivel`);
  2. é JSON — a única limpeza é tirar uma cerca de código Markdown à volta; nada mais é "reparado";
  3. respeita `RespostaModelo` (`extra="forbid"`, tipos estritos, sem chaves repetidas): `causa` ∈
     {sombra, sujidade, avaria} e `justificacao` com 1 a 500 caracteres.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

NAO_JSON = "nao_json"
ESQUEMA = "esquema"

_CERCA = re.compile(r"\A\s*```[A-Za-z]*[ \t]*\r?\n(.*?)\r?\n?[ \t]*```\s*\Z", re.DOTALL)


class RespostaModelo(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    causa: Literal["sombra", "sujidade", "avaria"]
    justificacao: str = Field(min_length=1, max_length=500)


@dataclass(frozen=True)
class ResultadoValidacao:
    resposta: RespostaModelo | None
    motivo: str | None          # None quando é válida; NAO_JSON ou ESQUEMA caso contrário

    @property
    def valida(self) -> bool:
        return self.resposta is not None


def tirar_cerca(texto: str) -> str:
    """Tira uma cerca ```json … ``` (ou ``` … ```) à volta do texto todo; caso contrário, nada."""
    m = _CERCA.match(texto)
    return m.group(1) if m else texto


class ChaveRepetida(ValueError):
    pass


def _sem_chaves_repetidas(pares: list[tuple[str, object]]) -> dict[str, object]:
    """`{"causa": "sombra", …, "causa": "avaria"}` é ambíguo (o `json` ficaria com o último):
    rejeita-se como erro de esquema."""
    chaves = [k for k, _ in pares]
    if len(chaves) != len(set(chaves)):
        raise ChaveRepetida(f"chave repetida: {chaves}")
    return dict(pares)


def validar(texto: str | None) -> ResultadoValidacao:
    if texto is None:
        return ResultadoValidacao(None, NAO_JSON)
    try:
        bruto = json.loads(tirar_cerca(texto), object_pairs_hook=_sem_chaves_repetidas)
    except ChaveRepetida:
        return ResultadoValidacao(None, ESQUEMA)
    except (json.JSONDecodeError, ValueError, RecursionError):
        return ResultadoValidacao(None, NAO_JSON)
    try:
        return ResultadoValidacao(RespostaModelo.model_validate(bruto), None)
    except ValidationError:
        return ResultadoValidacao(None, ESQUEMA)
