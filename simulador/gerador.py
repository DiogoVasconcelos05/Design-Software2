"""Geração dos eventos de um cenário (ARCHITECTURE.md 1.5, "Formato dos cenários").

`gerar_eventos(cenario, topologia)` é uma função pura: o mesmo cenário dá sempre exatamente a
mesma lista de envelopes (valores, ordem e `event_id`), por isso os testes e os evals usam-na
diretamente, sem *broker*. `simulador/main.py` só publica o resultado.

Ordem de publicação em cada período N:
  1. as leituras de N, exceto as atrasadas, seguidas dos reenvios do gateway (duplicados);
  2. os relatos de N;
  3. `periodo.encerrado` N;
  4. as leituras atrasadas de N.
"""

from __future__ import annotations

import json
import math
import random
import uuid
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from src.common.envelope import (
    CONSUMO_MEDIDO,
    PERIODO_ENCERRADO,
    PRODUCAO_MEDIDA,
    RELATO_RECEBIDO,
    ConsumoMedido,
    Envelope,
    PeriodoEncerrado,
    ProducaoMedida,
    RelatoRecebido,
    criar_envelope,
)
from src.common.topologia import Topologia

from .gateway import aplicar_gateway, chave

PRODUTOR = "simulador"
DURACAO_PERIODO = timedelta(minutes=15)
# Início do período 0. Só aparece nos timestamps (para mostrar); as regras usam só `periodo`.
INICIO_CENARIO = datetime(2026, 6, 1, 8, 0, tzinfo=timezone.utc)
ATRASO_LEITURAS = timedelta(minutes=5)  # quanto depois do fim do período chegam as atrasadas


class CenarioInvalido(ValueError):
    """O ficheiro de cenário não existe, não é JSON ou não respeita o formato de 1.5."""


# --- formato do cenário ------------------------------------------------------------------------


class _Modelo(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)


Fator = Annotated[float, Field(ge=0)]


class FatoresTelhado(_Modelo):
    telhado_id: str = Field(min_length=1)
    fatores: dict[int, Fator]  # chaves "4" no JSON → período 4


class FatoresCasa(_Modelo):
    casa_id: str = Field(min_length=1)
    fatores: dict[int, Fator]


class RelatoCenario(_Modelo):
    periodo: int = Field(ge=0)
    telhado_id: str = Field(min_length=1)
    membro_id: str = Field(min_length=1)
    texto: str


class OrigemPeriodo(_Modelo):
    origem: str = Field(min_length=1)
    periodo: int = Field(ge=0)


class GatewayCenario(_Modelo):
    duplicados: tuple[OrigemPeriodo, ...] = ()
    atrasados: tuple[OrigemPeriodo, ...] = ()


class Cenario(_Modelo):
    nome: str = Field(min_length=1)
    seed: int
    periodos: int = Field(ge=1)
    producao_base_kw: float = Field(ge=0)
    consumo_base_kw: float = Field(ge=0)
    ruido: float = Field(ge=0, lt=1)
    producao: tuple[FatoresTelhado, ...] = ()
    consumo: tuple[FatoresCasa, ...] = ()
    relatos: tuple[RelatoCenario, ...] = ()
    gateway: GatewayCenario = GatewayCenario()

    @model_validator(mode="after")
    def _periodos_no_intervalo(self) -> "Cenario":
        erros: list[str] = []
        fora = lambda p: not 0 <= p < self.periodos  # noqa: E731

        for lista, nome in ((self.producao, "telhado_id"), (self.consumo, "casa_id")):
            ids = [getattr(f, nome) for f in lista]
            if len(ids) != len(set(ids)):
                erros.append(f"{nome} repetido em fatores")
            for f in lista:
                erros += [f"fator de {getattr(f, nome)} no período {p}, fora de 0..{self.periodos - 1}"
                          for p in f.fatores if fora(p)]
        erros += [f"relato de {r.telhado_id} no período {r.periodo}, fora do cenário"
                  for r in self.relatos if fora(r.periodo)]
        for nome, lista in (("duplicado", self.gateway.duplicados), ("atrasado", self.gateway.atrasados)):
            erros += [f"{nome} {x.origem} p{x.periodo} fora do cenário" for x in lista if fora(x.periodo)]

        if erros:
            raise ValueError("; ".join(erros))
        return self


def validar_contra_topologia(cenario: Cenario, topologia: Topologia) -> None:
    """Todas as origens existem, e cada relato vem do membro responsável pelo telhado (1.4)."""
    erros: list[str] = []
    for f in cenario.producao:
        if not topologia.existe_telhado(f.telhado_id):
            erros.append(f"telhado desconhecido em producao: {f.telhado_id}")
    for f in cenario.consumo:
        if not topologia.existe_casa(f.casa_id):
            erros.append(f"casa desconhecida em consumo: {f.casa_id}")
    for r in cenario.relatos:
        if not topologia.existe_telhado(r.telhado_id):
            erros.append(f"telhado desconhecido em relatos: {r.telhado_id}")
        elif topologia.membro_de(r.telhado_id) != r.membro_id:
            erros.append(
                f"relato sobre {r.telhado_id} vem de {r.membro_id}, mas o responsável é "
                f"{topologia.membro_de(r.telhado_id)}"
            )
    for x in (*cenario.gateway.duplicados, *cenario.gateway.atrasados):
        if not (topologia.existe_telhado(x.origem) or topologia.existe_casa(x.origem)):
            erros.append(f"origem desconhecida no gateway: {x.origem}")
    if erros:
        raise CenarioInvalido("; ".join(erros))


def analisar_cenario(conteudo: str | bytes | dict[str, Any]) -> Cenario:
    try:
        bruto = json.loads(conteudo) if isinstance(conteudo, (str, bytes)) else conteudo
        return Cenario.model_validate(bruto)
    except (json.JSONDecodeError, UnicodeDecodeError) as erro:
        raise CenarioInvalido(f"cenário não é JSON válido: {erro}") from erro
    except ValidationError as erro:
        raise CenarioInvalido(f"cenário inválido: {erro}") from erro


def carregar_cenario(caminho: str | Path) -> Cenario:
    caminho = Path(caminho)
    try:
        conteudo = caminho.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as erro:
        raise CenarioInvalido(f"não foi possível ler {caminho}: {erro}") from erro
    return analisar_cenario(conteudo)


# --- geração ------------------------------------------------------------------------------------


def inicio_periodo(periodo: int) -> datetime:
    return INICIO_CENARIO + periodo * DURACAO_PERIODO


def _valor(base_kw: float, fator: float, ruido: float, rng: random.Random) -> float:
    """`base × fator × (1 ± ruido)`, com ruído uniforme; arredondado a 3 casas, nunca negativo."""
    return round(max(0.0, base_kw * fator * (1 + rng.uniform(-ruido, ruido))), 3)


def gerar_eventos(cenario: Cenario | dict[str, Any], topologia: Topologia) -> list[Envelope]:
    """Sequência completa de envelopes do cenário, pela ordem de publicação."""
    if not isinstance(cenario, Cenario):
        cenario = analisar_cenario(cenario)
    validar_contra_topologia(cenario, topologia)

    # Dois geradores separados: os valores dependem só de `seed`; os UUID da telemetria também
    # são reprodutíveis, mas incluem o nome para não coincidirem entre cenários com a mesma seed.
    rng_valores = random.Random(cenario.seed)
    rng_ids = random.Random(f"ids:{cenario.nome}:{cenario.seed}")

    def novo_event_id() -> str:
        return str(uuid.UUID(int=rng_ids.getrandbits(128), version=4))

    fatores_telhado = {f.telhado_id: f.fatores for f in cenario.producao}
    fatores_casa = {f.casa_id: f.fatores for f in cenario.consumo}
    duplicados = {(x.origem, x.periodo) for x in cenario.gateway.duplicados}
    atrasados = {(x.origem, x.periodo) for x in cenario.gateway.atrasados}
    relatos_por_periodo: dict[int, list[tuple[int, RelatoCenario]]] = defaultdict(list)
    for indice, relato in enumerate(cenario.relatos, start=1):
        relatos_por_periodo[relato.periodo].append((indice, relato))

    eventos: list[Envelope] = []
    for n in range(cenario.periodos):
        inicio = inicio_periodo(n)
        fim = inicio + DURACAO_PERIODO

        # Leituras de N: telhados e depois casas, pela ordem da topologia (o ruído segue esta ordem).
        leituras: list[Envelope] = []
        for t in topologia.telhados:
            fator = fatores_telhado.get(t.telhado_id, {}).get(n, 1.0)
            dados = ProducaoMedida(
                telhado_id=t.telhado_id,
                rua_id=t.rua_id,
                periodo=n,
                potencia_kw=_valor(cenario.producao_base_kw, fator, cenario.ruido, rng_valores),
                timestamp_medicao=fim,
            )
            leituras.append(
                criar_envelope(PRODUCAO_MEDIDA, dados, PRODUTOR, event_id=novo_event_id(), emitido_em=fim)
            )
        for c in topologia.casas:
            fator = fatores_casa.get(c.casa_id, {}).get(n, 1.0)
            dados = ConsumoMedido(
                casa_id=c.casa_id,
                periodo=n,
                potencia_kw=_valor(cenario.consumo_base_kw, fator, cenario.ruido, rng_valores),
                timestamp_medicao=fim,
            )
            leituras.append(
                criar_envelope(CONSUMO_MEDIDO, dados, PRODUTOR, event_id=novo_event_id(), emitido_em=fim)
            )

        antes_do_fecho, depois_do_fecho = aplicar_gateway(leituras, duplicados, atrasados, novo_event_id)

        relatos = [
            criar_envelope(
                RELATO_RECEBIDO,
                RelatoRecebido(
                    relato_id=f"{cenario.nome}-{indice}",
                    telhado_id=r.telhado_id,
                    membro_id=r.membro_id,
                    periodo=n,
                    texto=r.texto,
                    timestamp_relato=inicio + DURACAO_PERIODO / 2,
                ),
                PRODUTOR,
                emitido_em=fim,
            )
            for indice, r in relatos_por_periodo.get(n, [])
        ]

        fecho = criar_envelope(
            PERIODO_ENCERRADO, PeriodoEncerrado(periodo=n, inicio=inicio), PRODUTOR, emitido_em=fim
        )

        atrasadas = [e.model_copy(update={"emitido_em": fim + ATRASO_LEITURAS}) for e in depois_do_fecho]

        eventos += [*antes_do_fecho, *relatos, fecho, *atrasadas]

    return eventos


# --- saldos esperados ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SaldoEsperado:
    periodo: int
    producao_total_kw: float
    consumo_total_kw: float
    saldo_kw: float


def saldos_esperados(eventos: list[Envelope]) -> list[SaldoEsperado]:
    """Saldos que o painel deve mostrar: cada (origem, período) conta uma vez, e só se chegou antes
    de `periodo.encerrado` desse período. Calculado só a partir da sequência de eventos (1.4 Saldo).
    """
    contadas: set[tuple[str, int]] = set()
    fechados: list[int] = []
    producao: dict[int, list[float]] = defaultdict(list)
    consumo: dict[int, list[float]] = defaultdict(list)

    for e in eventos:
        if e.tipo == PERIODO_ENCERRADO:
            fechados.append(e.dados.periodo)
        elif e.tipo in (PRODUCAO_MEDIDA, CONSUMO_MEDIDO):
            k = chave(e)
            if k in contadas or e.dados.periodo in fechados:
                continue  # duplicado, ou atrasado (vai para a auditoria)
            contadas.add(k)
            destino = producao if e.tipo == PRODUCAO_MEDIDA else consumo
            destino[e.dados.periodo].append(e.dados.potencia_kw)

    resultado = []
    for n in fechados:
        # fsum, como o servico-operacional: a soma não depende da ordem das leituras
        p, c = math.fsum(producao[n]), math.fsum(consumo[n])
        resultado.append(SaldoEsperado(n, round(p, 3), round(c, 3), round(p - c, 3) + 0.0))
    return resultado
