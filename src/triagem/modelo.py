"""Interface do modelo (ARCHITECTURE.md 3.6) e controlo de ritmo (2.4.4).

* `Modelo` — o resto do código só conhece isto: `completar(sistema, utilizador) -> RespostaBruta`.
* `ModeloOpenAICompat` — pedido *chat completions* a qualquer API compatível com OpenAI (Groq por
  omissão). Garante um intervalo mínimo entre chamadas; em HTTP 429 ou *timeout* tenta no máximo
  mais 2 vezes, com espera exponencial (ou `Retry-After`). Erro de rede (incluindo um endereço mal
  escrito), outro 4xx ou 5xx: desiste logo. Quando desiste, lança `ModeloIndisponivel(motivo, tentativas)`.
* `ModeloFalso` — guião fixo, sem rede; usado nos testes e nos evals por omissão.

A espera é feita por `dormir`, que no serviço é `connection.sleep` do pika, para não bloquear o
*heartbeat* AMQP. `httpx` só é importado quando se cria um `ModeloOpenAICompat` sem cliente.
"""

from __future__ import annotations

import json
import math
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

MAX_TENTATIVAS = 3            # a primeira + no máximo mais 2 (2.4.4)
RETRY_AFTER_MAX_S = 60.0      # um Retry-After absurdo não prende a anomalia indefinidamente

# motivos de ModeloIndisponivel (3.5, coluna motivo_invalidade)
TIMEOUT, REDE, HTTP_429, HTTP_4XX, HTTP_5XX = "timeout", "rede", "http_429", "http_4xx", "http_5xx"


@dataclass(frozen=True)
class RespostaBruta:
    texto: str | None       # conteúdo devolvido pelo modelo (None se o corpo não tinha conteúdo)
    http_status: int
    latencia_ms: int
    tentativas: int = 1


class ModeloIndisponivel(Exception):
    def __init__(self, motivo: str, tentativas: int, http_status: int | None = None,
                 latencia_ms: int | None = None) -> None:
        super().__init__(f"modelo indisponível: {motivo} ({tentativas} tentativa(s))")
        self.motivo = motivo
        self.tentativas = tentativas
        self.http_status = http_status
        self.latencia_ms = latencia_ms


class Modelo(Protocol):
    nome: str

    def completar(self, sistema: str, utilizador: str) -> RespostaBruta: ...


# --- modelo real --------------------------------------------------------------------------------


def _retry_after(cabecalhos: Mapping[str, str]) -> float | None:
    valor = cabecalhos.get("retry-after") or cabecalhos.get("Retry-After")
    if valor is None:
        return None
    try:
        segundos = float(valor)
    except ValueError:
        return None  # formato de data HTTP: usa-se a espera exponencial
    if not math.isfinite(segundos):
        return None
    return min(max(segundos, 0.0), RETRY_AFTER_MAX_S)


def _conteudo(corpo: Any) -> str | None:
    try:
        conteudo = corpo["choices"][0]["message"]["content"]
    except (KeyError, IndexError, TypeError):
        return None
    return conteudo if isinstance(conteudo, str) else None


class ModeloOpenAICompat:
    def __init__(
        self,
        endpoint: str,
        nome: str,
        api_key: str | None,
        temperatura: float = 0.0,
        timeout_s: float = 20.0,
        intervalo_min_s: float = 5.0,
        *,
        json_mode: bool = True,
        cliente: Any = None,
        dormir: Callable[[float], None] = time.sleep,
        relogio: Callable[[], float] = time.monotonic,
    ) -> None:
        self.endpoint = endpoint
        self.nome = nome
        self.api_key = api_key
        self.temperatura = temperatura
        self.timeout_s = timeout_s
        self.intervalo_min_s = intervalo_min_s
        self.json_mode = json_mode
        self.dormir = dormir          # o serviço troca por contexto.dormir (heartbeat AMQP)
        self.relogio = relogio
        self._ultima_chamada: float | None = None
        if cliente is None:
            import httpx

            cliente = httpx.Client()
        self.cliente = cliente

    def _esperar_intervalo(self) -> None:
        if self._ultima_chamada is None:
            return
        falta = self.intervalo_min_s - (self.relogio() - self._ultima_chamada)
        if falta > 0:
            self.dormir(falta)

    def _corpo(self, sistema: str, utilizador: str) -> dict[str, Any]:
        corpo: dict[str, Any] = {
            "model": self.nome,
            "temperature": self.temperatura,
            "messages": [{"role": "system", "content": sistema}, {"role": "user", "content": utilizador}],
        }
        if self.json_mode:
            corpo["response_format"] = {"type": "json_object"}
        return corpo

    def completar(self, sistema: str, utilizador: str) -> RespostaBruta:
        import httpx  # erros de transporte; o cliente injetado nos testes usa as mesmas exceções

        cabecalhos = {"Content-Type": "application/json"}
        if self.api_key:
            cabecalhos["Authorization"] = f"Bearer {self.api_key}"
        corpo = self._corpo(sistema, utilizador)

        for tentativa in range(1, MAX_TENTATIVAS + 1):
            self._esperar_intervalo()
            inicio = self.relogio()
            self._ultima_chamada = inicio
            espera: float | None = None
            try:
                resposta = self.cliente.post(self.endpoint, json=corpo, headers=cabecalhos, timeout=self.timeout_s)
            except httpx.TimeoutException:
                motivo, status = TIMEOUT, None
            except (httpx.HTTPError, httpx.InvalidURL):
                # Erro de transporte (DNS, ligação recusada, TLS, …) ou um MODELO_ENDPOINT mal escrito:
                # sem novas tentativas, a triagem usa logo a regra sem IA (F4).
                raise ModeloIndisponivel(REDE, tentativa) from None
            else:
                latencia = int((self.relogio() - inicio) * 1000)
                status = resposta.status_code
                if status == 200:
                    try:
                        texto = _conteudo(resposta.json())
                    except ValueError:
                        texto = None
                    return RespostaBruta(texto if texto is not None else resposta.text, 200, latencia, tentativa)
                if status == 429:
                    motivo, espera = HTTP_429, _retry_after(resposta.headers)
                elif 400 <= status < 500:
                    raise ModeloIndisponivel(HTTP_4XX, tentativa, status, latencia)
                else:
                    raise ModeloIndisponivel(HTTP_5XX, tentativa, status, latencia)

            if tentativa == MAX_TENTATIVAS:
                raise ModeloIndisponivel(motivo, tentativa, status)
            self.dormir(espera if espera is not None else 2.0 ** tentativa)  # 2 s, 4 s

        raise AssertionError("inalcançável")


# --- modelo falso -------------------------------------------------------------------------------


def _telhado_do_pedido(utilizador: str) -> str | None:
    try:
        return json.loads(utilizador.removeprefix("DADOS:").strip())["telhado"]["telhado_id"]
    except (ValueError, KeyError, TypeError):
        return None


class ModeloFalso:
    """Guião: uma lista (um comportamento por chamada, por ordem) ou um dicionário
    `telhado_id → comportamento`. Cada comportamento é `{"texto": "..."}` (devolvido tal e qual) ou
    `{"erro": "<motivo>"}` (lança `ModeloIndisponivel`). Guarda as chamadas recebidas em `chamadas`.

    `omissao` é o comportamento quando o guião não tem entrada para a chamada; sem `omissao`, isso
    é um erro do teste (`KeyError` / `IndexError`).
    """

    nome = "falso"

    def __init__(
        self,
        guiao: Sequence[Mapping[str, str]] | Mapping[str, Mapping[str, str]],
        omissao: Mapping[str, str] | None = None,
    ) -> None:
        self.guiao = guiao
        self.omissao = omissao
        self.chamadas: list[tuple[str, str]] = []

    def _comportamento(self, utilizador: str) -> Mapping[str, str]:
        if isinstance(self.guiao, Mapping):
            telhado = _telhado_do_pedido(utilizador)
            if telhado not in self.guiao:
                if self.omissao is not None:
                    return self.omissao
                raise KeyError(f"o guião do ModeloFalso não tem o telhado {telhado!r}")
            return self.guiao[telhado]
        indice = len(self.chamadas) - 1
        if indice >= len(self.guiao):
            if self.omissao is not None:
                return self.omissao
            raise IndexError("o guião do ModeloFalso acabou")
        return self.guiao[indice]

    def completar(self, sistema: str, utilizador: str) -> RespostaBruta:
        self.chamadas.append((sistema, utilizador))
        c = self._comportamento(utilizador)
        if "erro" in c:
            raise ModeloIndisponivel(c["erro"], MAX_TENTATIVAS if c["erro"] in (TIMEOUT, HTTP_429) else 1)
        return RespostaBruta(c["texto"], 200, 0, 1)
