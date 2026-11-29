"""Leitura e validação de `config/topologia.json` (ARCHITECTURE.md 1.4, "Topologia").

A topologia é configuração, não um componente. Cada serviço chama `carregar_topologia(caminho)`
ao arrancar e termina com erro se o ficheiro for inválido:

* identificadores únicos (ruas, telhados, casas);
* cada rua com pelo menos 4 telhados;
* todas as referências existentes e coerentes (rua ↔ telhado, prédio das casas).
"""

from __future__ import annotations

import json
from collections import Counter
from functools import cached_property
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

MIN_TELHADOS_POR_RUA = 4


class TopologiaInvalida(ValueError):
    """O ficheiro de topologia não existe, não é JSON ou não respeita as regras de 1.4."""


class _Modelo(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Rua(_Modelo):
    rua_id: str = Field(min_length=1)
    telhados: tuple[str, ...]


class Telhado(_Modelo):
    telhado_id: str = Field(min_length=1)
    rua_id: str = Field(min_length=1)
    predio_id: str = Field(min_length=1)
    membro_id: str = Field(min_length=1)


class Casa(_Modelo):
    casa_id: str = Field(min_length=1)
    predio_id: str = Field(min_length=1)
    membro_id: str = Field(min_length=1)


def _repetidos(ids: list[str]) -> list[str]:
    return sorted(i for i, n in Counter(ids).items() if n > 1)


class Topologia(_Modelo):
    ruas: tuple[Rua, ...]
    telhados: tuple[Telhado, ...]
    casas: tuple[Casa, ...]

    @model_validator(mode="after")
    def _validar(self) -> "Topologia":
        erros: list[str] = []

        for nome, ids in (
            ("rua_id", [r.rua_id for r in self.ruas]),
            ("telhado_id", [t.telhado_id for t in self.telhados]),
            ("casa_id", [c.casa_id for c in self.casas]),
        ):
            if repetidos := _repetidos(ids):
                erros.append(f"{nome} repetido: {', '.join(repetidos)}")

        ruas = {r.rua_id for r in self.ruas}
        telhados = {t.telhado_id: t for t in self.telhados}
        predios = {t.predio_id for t in self.telhados}

        listados: list[str] = []
        for rua in self.ruas:
            listados.extend(rua.telhados)
            if len(set(rua.telhados)) < MIN_TELHADOS_POR_RUA:
                erros.append(
                    f"rua {rua.rua_id} tem {len(set(rua.telhados))} telhado(s); "
                    f"mínimo {MIN_TELHADOS_POR_RUA}"
                )
            for telhado_id in rua.telhados:
                telhado = telhados.get(telhado_id)
                if telhado is None:
                    erros.append(f"rua {rua.rua_id} refere telhado inexistente {telhado_id}")
                elif telhado.rua_id != rua.rua_id:
                    erros.append(
                        f"telhado {telhado_id} está na rua {rua.rua_id} mas declara rua_id={telhado.rua_id}"
                    )
        if repetidos := _repetidos(listados):
            erros.append(f"telhado listado em mais de uma rua (ou repetido): {', '.join(repetidos)}")

        for telhado in self.telhados:
            if telhado.rua_id not in ruas:
                erros.append(f"telhado {telhado.telhado_id} refere rua inexistente {telhado.rua_id}")
            elif telhado.telhado_id not in listados:
                erros.append(
                    f"telhado {telhado.telhado_id} não aparece na lista da rua {telhado.rua_id}"
                )

        for casa in self.casas:
            if casa.predio_id not in predios:
                erros.append(f"casa {casa.casa_id} refere prédio inexistente {casa.predio_id}")

        if erros:
            raise ValueError("; ".join(erros))
        return self

    # --- consultas usadas pelos serviços ------------------------------------------------------

    @cached_property
    def _telhados_por_id(self) -> dict[str, Telhado]:
        return {t.telhado_id: t for t in self.telhados}

    @cached_property
    def _casas_por_id(self) -> dict[str, Casa]:
        return {c.casa_id: c for c in self.casas}

    @cached_property
    def _ruas_por_id(self) -> dict[str, Rua]:
        return {r.rua_id: r for r in self.ruas}

    def telhado(self, telhado_id: str) -> Telhado:
        """Lança `KeyError` se o telhado não existir."""
        return self._telhados_por_id[telhado_id]

    def casa(self, casa_id: str) -> Casa:
        return self._casas_por_id[casa_id]

    def existe_telhado(self, telhado_id: str) -> bool:
        return telhado_id in self._telhados_por_id

    def existe_casa(self, casa_id: str) -> bool:
        return casa_id in self._casas_por_id

    def telhados_da_rua(self, rua_id: str) -> tuple[str, ...]:
        return self._ruas_por_id[rua_id].telhados

    def vizinhos(self, telhado_id: str) -> tuple[str, ...]:
        """Os outros telhados da mesma rua (todos; quem tem leitura num período é decidido em 1.4)."""
        rua_id = self.telhado(telhado_id).rua_id
        return tuple(t for t in self.telhados_da_rua(rua_id) if t != telhado_id)

    def membro_de(self, telhado_id: str) -> str:
        """Membro responsável pelo telhado: destinatário do aviso de limpeza e autor dos relatos."""
        return self.telhado(telhado_id).membro_id


def analisar_topologia(conteudo: str | bytes | dict) -> Topologia:
    try:
        bruto = json.loads(conteudo) if isinstance(conteudo, (str, bytes)) else conteudo
        return Topologia.model_validate(bruto)
    except (json.JSONDecodeError, UnicodeDecodeError) as erro:
        raise TopologiaInvalida(f"topologia não é JSON válido: {erro}") from erro
    except ValidationError as erro:
        raise TopologiaInvalida(f"topologia inválida: {erro}") from erro


def carregar_topologia(caminho: str | Path) -> Topologia:
    caminho = Path(caminho)
    try:
        conteudo = caminho.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as erro:
        raise TopologiaInvalida(f"não foi possível ler {caminho}: {erro}") from erro
    return analisar_topologia(conteudo)
