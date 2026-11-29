"""Ligação ao RabbitMQ (ARCHITECTURE.md 2.1 e 2.3).

* `ligar(config)` — ligação com *retry* e *backoff* exponencial (o `broker` pode ainda estar a arrancar).
* `declarar_topologia(canal, exchange)` — exchange `topic` durável, DLX `bairro_solar.dlx`, fila
  `q.dlq` e as 4 filas duráveis com os seus *bindings*. Todos os processos (incluindo o simulador)
  declaram a topologia inteira, para que nenhuma mensagem se perca por uma fila ainda não existir.
* `Publicador` — canal com *publisher confirms*, mensagens persistentes (`delivery_mode=2`) e
  `mandatory=True`; `publicar` só volta quando o RabbitMQ confirmou.
* `correr_consumidor(...)` — `prefetch_count=1`, `ack` manual. Mensagens que nunca poderão ser
  processadas (JSON malformado, esquema/`versao` inválidos, `tipo` ≠ routing key) vão para a DLQ com
  `basic_nack(requeue=False)`; um *handler* pode também lançar `MensagemInvalida` para o mesmo
  efeito. Qualquer outro erro termina o processo **sem** `ack`: o Docker
  reinicia-o e o RabbitMQ volta a entregar a mensagem.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass

import pika
from pika.adapters.blocking_connection import BlockingChannel
from pika.exceptions import AMQPConnectionError, NackError, UnroutableError

from .config import Config
from .envelope import Envelope, MensagemInvalida, analisar


DLX = "bairro_solar.dlx"
DLQ = "q.dlq"
PREFETCH = 1

# Tabela em 2.1: fila (durável) → routing keys.
FILAS: dict[str, tuple[str, ...]] = {
    "q.operacional": (
        "consumo.medido",
        "producao.medida",
        "periodo.encerrado",
        "anomalia.classificada",
    ),
    "q.triagem": ("producao.medida", "relato.recebido", "producao.anomala"),
    "q.avisos": ("excedente.iniciado", "excedente.terminado"),
    "q.painel": ("saldo.calculado", "excedente.iniciado", "excedente.terminado"),
}


class ErroPublicacao(RuntimeError):
    """O RabbitMQ não confirmou a mensagem (nack) ou não havia fila para ela (unroutable)."""


# --- ligação ------------------------------------------------------------------------------------


def parametros(config: Config) -> pika.ConnectionParameters:
    return pika.ConnectionParameters(
        host=config.broker_host,
        port=config.broker_port,
        heartbeat=60,
        blocked_connection_timeout=300,
        connection_attempts=1,
    )


def ligar(
    config: Config,
    *,
    tentativas_max: int | None = None,
    espera_inicial_s: float = 1.0,
    espera_max_s: float = 30.0,
    dormir: Callable[[float], None] = time.sleep,
) -> pika.BlockingConnection:
    """Liga ao broker, tentando de novo com espera exponencial (1, 2, 4, … até `espera_max_s`).

    `tentativas_max=None` tenta para sempre (o comportamento dos serviços no Compose).
    """
    tentativa = 0
    espera = espera_inicial_s
    while True:
        tentativa += 1
        try:
            ligacao = pika.BlockingConnection(parametros(config))
            print(
                f"[BROKER] ligado a {config.broker_host}:{config.broker_port} "
                f"(tentativa {tentativa})",
                flush=True,
            )
            return ligacao
        except AMQPConnectionError as erro:
            if tentativas_max is not None and tentativa >= tentativas_max:
                raise
            print(
                f"[BROKER] broker indisponível ({erro.__class__.__name__}); "
                f"nova tentativa em {espera:.0f} s",
                flush=True,
            )
            dormir(espera)
            espera = min(espera * 2, espera_max_s)


def declarar_topologia(canal: BlockingChannel, exchange: str) -> None:
    canal.exchange_declare(exchange=exchange, exchange_type="topic", durable=True)
    canal.exchange_declare(exchange=DLX, exchange_type="fanout", durable=True)
    canal.queue_declare(queue=DLQ, durable=True)
    canal.queue_bind(queue=DLQ, exchange=DLX)
    for fila, routing_keys in FILAS.items():
        canal.queue_declare(
            queue=fila, durable=True, arguments={"x-dead-letter-exchange": DLX}
        )
        for routing_key in routing_keys:
            canal.queue_bind(queue=fila, exchange=exchange, routing_key=routing_key)


# --- publicação ---------------------------------------------------------------------------------


class Publicador:
    """Publica na exchange com *publisher confirms*. Usa um canal próprio."""

    def __init__(self, ligacao: pika.BlockingConnection, exchange: str) -> None:
        self.exchange = exchange
        self.canal = ligacao.channel()
        self.canal.confirm_delivery()

    def publicar(self, routing_key: str, corpo: bytes) -> None:
        """Só volta depois de o RabbitMQ confirmar; caso contrário lança `ErroPublicacao`."""
        try:
            self.canal.basic_publish(
                exchange=self.exchange,
                routing_key=routing_key,
                body=corpo,
                properties=pika.BasicProperties(
                    content_type="application/json",
                    content_encoding="utf-8",
                    delivery_mode=2,  # persistente (2.3)
                ),
                mandatory=True,
            )
        except (NackError, UnroutableError) as erro:
            raise ErroPublicacao(f"{routing_key}: {erro.__class__.__name__}") from erro

    def __call__(self, routing_key: str, corpo: bytes) -> None:
        """Permite passar o publicador diretamente a `outbox.drenar`."""
        self.publicar(routing_key, corpo)


# --- consumo ------------------------------------------------------------------------------------


@dataclass
class Contexto:
    """O que um *handler* de mensagens recebe além do envelope."""

    ligacao: pika.BlockingConnection
    publicador: Publicador

    def dormir(self, segundos: float) -> None:
        """Espera sem bloquear o *heartbeat* AMQP (`connection.sleep`, 2.4.4)."""
        if segundos > 0:
            self.ligacao.sleep(segundos)


TratarMensagem = Callable[[Envelope, Contexto], None]


def correr_consumidor(
    config: Config,
    fila: str,
    tratar: TratarMensagem,
    *,
    ao_ligar: Callable[[Contexto], None] | None = None,
) -> None:
    """Liga, declara a topologia e consome `fila` até o processo terminar.

    `tratar(envelope, contexto)` faz todo o trabalho do serviço (transação + drenagem do outbox,
    ou registo + consola nos consumidores terminais). Se voltar sem erro, é feito `basic_ack`.
    `ao_ligar(contexto)` corre uma vez depois de ligar (ex.: drenar o outbox no arranque, 2.3).
    """
    if fila not in FILAS:
        raise ValueError(f"fila desconhecida: {fila!r}")

    ligacao = ligar(config)
    canal = ligacao.channel()
    declarar_topologia(canal, config.exchange)
    canal.basic_qos(prefetch_count=PREFETCH)
    contexto = Contexto(ligacao=ligacao, publicador=Publicador(ligacao, config.exchange))

    if ao_ligar is not None:
        ao_ligar(contexto)

    def _ao_receber(ch: BlockingChannel, metodo, _propriedades, corpo: bytes) -> None:
        try:
            envelope = analisar(corpo)
            if envelope.tipo != metodo.routing_key:
                raise MensagemInvalida(
                    f"tipo {envelope.tipo!r} diferente da routing key {metodo.routing_key!r}"
                )
            # O handler também pode lançar MensagemInvalida (ex.: telhado que não existe na
            # topologia), desde que o faça antes do commit: a transação é desfeita e a mensagem,
            # que nunca poderá ser processada, vai para a DLQ em vez de reiniciar o serviço em ciclo.
            tratar(envelope, contexto)
        except MensagemInvalida as erro:
            print(f"[BROKER] mensagem rejeitada para a DLQ ({metodo.routing_key}): {erro}", flush=True)
            ch.basic_nack(delivery_tag=metodo.delivery_tag, requeue=False)
            return
        # Outro erro qualquer sobe: o processo termina sem ack e o RabbitMQ reentrega (2.1).
        ch.basic_ack(delivery_tag=metodo.delivery_tag)

    canal.basic_consume(queue=fila, on_message_callback=_ao_receber, auto_ack=False)
    print(f"[BROKER] a consumir {fila}", flush=True)
    try:
        canal.start_consuming()
    except KeyboardInterrupt:
        canal.stop_consuming()
    finally:
        try:
            if ligacao.is_open:
                ligacao.close()
        except Exception:  # noqa: BLE001 — a ligação já pode estar partida; o erro original é que conta
            pass


def abrir_publicador(config: Config) -> tuple[pika.BlockingConnection, Publicador]:
    """Para produtores sem fila própria (simulador): liga, declara a topologia e devolve o publicador."""
    ligacao = ligar(config)
    declarar_topologia(ligacao.channel(), config.exchange)
    return ligacao, Publicador(ligacao, config.exchange)
