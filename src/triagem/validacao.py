"""Validação da resposta do modelo (ARCHITECTURE.md 3.3). Função pura.

A resposta é aceite só se, por esta ordem:
  1. chegou (quem chama trata `ModeloIndisponivel`);
  2. é JSON — a única limpeza é tirar uma cerca de código Markdown à volta; nada mais é "reparado";
  3. respeita `RespostaModelo` (`extra="forbid"`, tipos estritos): `causa` ∈ {sombra, sujidade,
     avaria} e `justificacao` com 1 a 500 caracteres.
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


def validar(texto: str | None) -> ResultadoValidacao:
    if texto is None:
        return ResultadoValidacao(None, NAO_JSON)
    try:
        bruto = json.loads(tirar_cerca(texto))
    except (json.JSONDecodeError, ValueError):
        return ResultadoValidacao(None, NAO_JSON)
    try:
        return ResultadoValidacao(RespostaModelo.model_validate(bruto), None)
    except ValidationError:
        return ResultadoValidacao(None, ESQUEMA)
