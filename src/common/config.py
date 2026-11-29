"""Leitura das variáveis de ambiente (ARCHITECTURE.md 1.5, "Variáveis de ambiente").

Cada serviço chama `carregar_config("<serviço>")` uma vez, em `main.py`, e passa o
`Config` resultante a quem precisar. Nenhum outro módulo lê `os.environ`.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass


PROVIDERS = ("openai_compat", "falso")


class ConfigInvalida(ValueError):
    """Uma variável de ambiente tem um valor que não se consegue interpretar."""


@dataclass(frozen=True)
class Config:
    servico: str | None
    broker_host: str
    broker_port: int
    exchange: str
    db_path: str
    topologia_path: str
    producao_min_kw: float
    modelo_provider: str
    modelo_endpoint: str
    modelo_nome: str
    modelo_api_key: str | None
    modelo_temperatura: float
    modelo_timeout_s: float
    modelo_intervalo_min_s: float

    def __repr__(self) -> str:  # a chave da API nunca aparece em logs
        campos = ", ".join(
            f"{nome}={'***' if nome == 'modelo_api_key' and valor else valor!r}"
            for nome, valor in self.__dict__.items()
        )
        return f"Config({campos})"


def _texto(env: Mapping[str, str], nome: str, omissao: str) -> str:
    valor = env.get(nome)
    return omissao if valor is None or valor.strip() == "" else valor.strip()


def _inteiro(env: Mapping[str, str], nome: str, omissao: int) -> int:
    bruto = _texto(env, nome, str(omissao))
    try:
        return int(bruto)
    except ValueError as erro:
        raise ConfigInvalida(f"{nome} tem de ser um inteiro (recebido: {bruto!r})") from erro


def _decimal(env: Mapping[str, str], nome: str, omissao: float, minimo: float = 0.0) -> float:
    bruto = _texto(env, nome, str(omissao))
    try:
        valor = float(bruto)
    except ValueError as erro:
        raise ConfigInvalida(f"{nome} tem de ser um número (recebido: {bruto!r})") from erro
    if valor < minimo:
        raise ConfigInvalida(f"{nome} tem de ser ≥ {minimo} (recebido: {valor})")
    return valor


def carregar_config(servico: str | None = None, env: Mapping[str, str] | None = None) -> Config:
    """Lê a configuração do ambiente, com as omissões da tabela em 1.5.

    `servico` (ex.: "operacional") só serve para a omissão de `DB_PATH`
    (`/data/<serviço>.db`). O simulador passa `None` e não usa base de dados.
    """
    env = os.environ if env is None else env
    db_omissao = f"/data/{servico}.db" if servico else ""
    api_key = env.get("MODELO_API_KEY", "").strip() or None
    provider = _texto(env, "MODELO_PROVIDER", "openai_compat")
    if provider not in PROVIDERS:
        raise ConfigInvalida(f"MODELO_PROVIDER tem de ser um de {PROVIDERS} (recebido: {provider!r})")

    return Config(
        servico=servico,
        broker_host=_texto(env, "BROKER_HOST", "broker"),
        broker_port=_inteiro(env, "BROKER_PORT", 5672),
        exchange=_texto(env, "EXCHANGE", "bairro_solar.events"),
        db_path=_texto(env, "DB_PATH", db_omissao),
        topologia_path=_texto(env, "TOPOLOGIA_PATH", "config/topologia.json"),
        producao_min_kw=_decimal(env, "PRODUCAO_MIN_KW", 0.1),
        modelo_provider=provider,
        modelo_endpoint=_texto(
            env, "MODELO_ENDPOINT", "https://api.groq.com/openai/v1/chat/completions"
        ),
        modelo_nome=_texto(env, "MODELO_NOME", "openai/gpt-oss-120b"),
        modelo_api_key=api_key,
        modelo_temperatura=_decimal(env, "MODELO_TEMPERATURA", 0.0),
        modelo_timeout_s=_decimal(env, "MODELO_TIMEOUT_S", 20.0),
        modelo_intervalo_min_s=_decimal(env, "MODELO_INTERVALO_MIN_S", 5.0),
    )
