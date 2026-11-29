"""Modelos pydantic do envelope comum e dos `dados` de cada evento (ARCHITECTURE.md 2.2).

* `criar_envelope(...)` constrói um evento já com o `event_id` determinístico da tabela em 2.2
  (UUID novo só para a telemetria).
* `analisar(corpo)` transforma os bytes recebidos do RabbitMQ num `Envelope` validado, ou lança
  `MensagemInvalida` (JSON malformado, esquema ou `versao` inválidos → DLQ, 2.1).
* `serializar(envelope)` dá os bytes JSON UTF-8 a publicar.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Annotated, Any, Literal, Union

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, model_validator

VERSAO = 1

# Routing keys (= `tipo` do envelope).
CONSUMO_MEDIDO = "consumo.medido"
PRODUCAO_MEDIDA = "producao.medida"
RELATO_RECEBIDO = "relato.recebido"
PERIODO_ENCERRADO = "periodo.encerrado"
SALDO_CALCULADO = "saldo.calculado"
EXCEDENTE_INICIADO = "excedente.iniciado"
EXCEDENTE_TERMINADO = "excedente.terminado"
PRODUCAO_ANOMALA = "producao.anomala"
ANOMALIA_CLASSIFICADA = "anomalia.classificada"

TipoEvento = Literal[
    "consumo.medido",
    "producao.medida",
    "relato.recebido",
    "periodo.encerrado",
    "saldo.calculado",
    "excedente.iniciado",
    "excedente.terminado",
    "producao.anomala",
    "anomalia.classificada",
]

Causa = Literal["sombra", "sujidade", "avaria"]
OrigemClassificacao = Literal["ia", "fallback"]

Id = Annotated[str, Field(min_length=1)]
Periodo = Annotated[int, Field(ge=0)]
Potencia = Annotated[float, Field(ge=0)]


class MensagemInvalida(ValueError):
    """A mensagem nunca poderá ser processada: vai para a DLQ com `basic_nack(requeue=False)`."""


class _Dados(BaseModel):
    # allow_inf_nan=False: o json do Python aceita NaN/Infinity, que estragariam somas e médias.
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)


# --- dados de cada evento (coluna "Conteúdo" da tabela em 2.2) ---------------------------------


class ConsumoMedido(_Dados):
    casa_id: Id
    periodo: Periodo
    potencia_kw: Potencia
    timestamp_medicao: AwareDatetime


class ProducaoMedida(_Dados):
    telhado_id: Id
    rua_id: Id
    periodo: Periodo
    potencia_kw: Potencia
    timestamp_medicao: AwareDatetime


class RelatoRecebido(_Dados):
    relato_id: Id
    telhado_id: Id
    membro_id: Id
    periodo: Periodo
    texto: str
    timestamp_relato: AwareDatetime


class PeriodoEncerrado(_Dados):
    periodo: Periodo
    inicio: AwareDatetime


class SaldoCalculado(_Dados):
    periodo: Periodo
    producao_total_kw: Potencia
    consumo_total_kw: Potencia
    saldo_kw: float


class ExcedenteIniciado(_Dados):
    periodo: Periodo
    saldo_kw: float


class ExcedenteTerminado(_Dados):
    periodo: Periodo
    saldo_kw: float


class LeituraVizinho(_Dados):
    telhado_id: Id
    potencia_kw: Potencia


class ProducaoAnomala(_Dados):
    telhado_id: Id
    rua_id: Id
    membro_id: Id
    periodo: Periodo
    producao_telhado_kw: Potencia
    producao_vizinhos: tuple[LeituraVizinho, ...]
    media_vizinhos_kw: Potencia
    num_vizinhos: int = Field(ge=0)
    desvio_percentual: float

    @model_validator(mode="after")
    def _num_vizinhos_coerente(self) -> "ProducaoAnomala":
        if self.num_vizinhos != len(self.producao_vizinhos):
            raise ValueError("num_vizinhos tem de ser igual ao tamanho de producao_vizinhos")
        return self


class AnomaliaClassificada(_Dados):
    telhado_id: Id
    membro_id: Id
    periodo: Periodo
    causa: Causa
    justificacao: str = Field(min_length=1)
    origem_classificacao: OrigemClassificacao


DADOS_POR_TIPO: dict[str, type[_Dados]] = {
    CONSUMO_MEDIDO: ConsumoMedido,
    PRODUCAO_MEDIDA: ProducaoMedida,
    RELATO_RECEBIDO: RelatoRecebido,
    PERIODO_ENCERRADO: PeriodoEncerrado,
    SALDO_CALCULADO: SaldoCalculado,
    EXCEDENTE_INICIADO: ExcedenteIniciado,
    EXCEDENTE_TERMINADO: ExcedenteTerminado,
    PRODUCAO_ANOMALA: ProducaoAnomala,
    ANOMALIA_CLASSIFICADA: AnomaliaClassificada,
}

Dados = Union[
    ConsumoMedido,
    ProducaoMedida,
    RelatoRecebido,
    PeriodoEncerrado,
    SaldoCalculado,
    ExcedenteIniciado,
    ExcedenteTerminado,
    ProducaoAnomala,
    AnomaliaClassificada,
]


# --- envelope ----------------------------------------------------------------------------------


class Envelope(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: Id
    tipo: TipoEvento
    versao: Literal[1]
    produtor: str = Field(min_length=1)
    emitido_em: AwareDatetime
    causation_id: str | None
    dados: Dados

    @model_validator(mode="before")
    @classmethod
    def _dados_do_tipo(cls, valores: Any) -> Any:
        """Valida `dados` com o modelo que corresponde a `tipo` (e não com o 1.º da união que sirva)."""
        if isinstance(valores, dict):
            modelo = DADOS_POR_TIPO.get(valores.get("tipo"))  # tipo desconhecido: falha no Literal
            dados = valores.get("dados")
            if modelo is not None and not isinstance(dados, modelo):
                valores = {**valores, "dados": modelo.model_validate(dados)}
        return valores


# --- event_id determinísticos (tabela em 2.2) --------------------------------------------------


def event_id_para(tipo: str, dados: _Dados) -> str:
    """Devolve o `event_id` do facto. Telemetria → UUID novo (dedup é pela chave natural, 2.4.1)."""
    if tipo in (CONSUMO_MEDIDO, PRODUCAO_MEDIDA):
        return str(uuid.uuid4())
    if tipo == RELATO_RECEBIDO:
        return f"{tipo}:{dados.relato_id}"
    if tipo in (PERIODO_ENCERRADO, SALDO_CALCULADO, EXCEDENTE_INICIADO, EXCEDENTE_TERMINADO):
        return f"{tipo}:{dados.periodo}"
    if tipo in (PRODUCAO_ANOMALA, ANOMALIA_CLASSIFICADA):
        return f"{tipo}:{dados.telhado_id}:{dados.periodo}"
    raise ValueError(f"tipo de evento desconhecido: {tipo!r}")


def agora_utc() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


def criar_envelope(
    tipo: str,
    dados: _Dados | dict[str, Any],
    produtor: str,
    causation_id: str | None = None,
    *,
    event_id: str | None = None,
    emitido_em: datetime | None = None,
) -> Envelope:
    """Constrói um envelope válido.

    `event_id` só deve ser passado explicitamente quando se quer forçar um valor (ex.: testes que
    simulam um reenvio do gateway); caso contrário segue a tabela em 2.2.
    """
    modelo = DADOS_POR_TIPO.get(tipo)
    if modelo is None:
        raise ValueError(f"tipo de evento desconhecido: {tipo!r}")
    dados_validados = dados if isinstance(dados, modelo) else modelo.model_validate(dados)
    return Envelope(
        event_id=event_id or event_id_para(tipo, dados_validados),
        tipo=tipo,
        versao=VERSAO,
        produtor=produtor,
        emitido_em=emitido_em or agora_utc(),
        causation_id=causation_id,
        dados=dados_validados,
    )


# --- (de)serialização --------------------------------------------------------------------------


def para_dict(envelope: Envelope) -> dict[str, Any]:
    return envelope.model_dump(mode="json")


def serializar(envelope: Envelope) -> bytes:
    return json.dumps(para_dict(envelope), ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def analisar(corpo: bytes | str) -> Envelope:
    """Bytes recebidos → `Envelope`. Qualquer problema de formato lança `MensagemInvalida`."""
    try:
        bruto = json.loads(corpo)
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as erro:
        raise MensagemInvalida(f"JSON malformado: {erro}") from erro
    if not isinstance(bruto, dict):
        raise MensagemInvalida("o envelope tem de ser um objeto JSON")
    try:
        return Envelope.model_validate(bruto)
    except ValidationError as erro:
        raise MensagemInvalida(f"envelope inválido: {erro.error_count()} erro(s): {erro}") from erro
