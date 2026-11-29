"""`servico-triagem`: consome `q.triagem`, uma mensagem de cada vez (ARCHITECTURE.md 1.3, 2.1, 3).

    python -m src.triagem.main

* `producao.medida` / `relato.recebido` → atualizam a vista local (3.1);
* `producao.anomala` → triagem (vista → modelo → validação/regra → registo → outbox).

`ServicoTriagem` não importa `pika` nem `httpx`: os testes e os evals usam-no com o `ModeloFalso`.
A escolha do modelo (`MODELO_PROVIDER`) só é feita em `main()`.
"""

from __future__ import annotations

import sqlite3
import sys
from collections.abc import Callable

from src.common import outbox
from src.common.envelope import (
    PRODUCAO_ANOMALA,
    PRODUCAO_MEDIDA,
    RELATO_RECEBIDO,
    Envelope,
    MensagemInvalida,
)
from src.common.topologia import Topologia

from . import triagem, vista
from .modelo import Modelo

FILA = "q.triagem"


class ServicoTriagem:
    def __init__(self, topologia: Topologia, modelo: Modelo) -> None:
        self.topologia = topologia
        self.modelo = modelo
        self._linhas: list[str] = []
        self._handlers: dict[str, Callable[[sqlite3.Connection, Envelope], list[Envelope]]] = {
            PRODUCAO_MEDIDA: self.tratar_producao,
            RELATO_RECEBIDO: self.tratar_relato,
            PRODUCAO_ANOMALA: self.tratar_anomalia,
        }

    def processar(self, con: sqlite3.Connection, envelope: Envelope) -> list[str]:
        """Passo 1 de 2.3; devolve as linhas de consola a escrever depois do `commit`."""
        self._linhas = []
        processada = outbox.processar_em_transacao(con, envelope, self.tratar)
        linhas, self._linhas = self._linhas, []
        return linhas if processada else []

    def tratar(self, con: sqlite3.Connection, envelope: Envelope) -> list[Envelope]:
        handler = self._handlers.get(envelope.tipo)
        if handler is None:
            raise MensagemInvalida(f"{FILA} não trata {envelope.tipo!r}")
        return handler(con, envelope)

    def _telhado_conhecido(self, telhado_id: str, rua_id: str | None = None) -> None:
        if not self.topologia.existe_telhado(telhado_id):
            raise MensagemInvalida(f"telhado desconhecido: {telhado_id}")
        if rua_id is not None and self.topologia.telhado(telhado_id).rua_id != rua_id:
            raise MensagemInvalida(f"{telhado_id} não pertence à rua {rua_id}")

    def tratar_producao(self, con: sqlite3.Connection, envelope: Envelope) -> list[Envelope]:
        self._telhado_conhecido(envelope.dados.telhado_id, envelope.dados.rua_id)
        vista.registar_producao(con, envelope.dados)
        return []

    def tratar_relato(self, con: sqlite3.Connection, envelope: Envelope) -> list[Envelope]:
        self._telhado_conhecido(envelope.dados.telhado_id)
        vista.registar_relato(con, envelope.dados)
        return []

    def tratar_anomalia(self, con: sqlite3.Connection, envelope: Envelope) -> list[Envelope]:
        a = envelope.dados
        self._telhado_conhecido(a.telhado_id, a.rua_id)
        eventos, decisao = triagem.classificar(con, self.topologia, self.modelo, envelope)
        self._linhas.append(triagem.linha_consola(a.telhado_id, a.periodo, decisao))
        return eventos


def criar_modelo(config) -> Modelo:
    from .modelo import ModeloFalso, ModeloOpenAICompat

    if config.modelo_provider == "falso":
        # No serviço, o modelo falso não tem guião e "está em baixo": tudo vai para a regra sem IA.
        return ModeloFalso([], omissao={"erro": "rede"})
    if not config.modelo_api_key:
        print("[TRIAGEM] aviso: MODELO_API_KEY não definida; o fornecedor deve recusar os pedidos "
              "e a triagem usará a regra sem IA", flush=True)
    return ModeloOpenAICompat(
        endpoint=config.modelo_endpoint,
        nome=config.modelo_nome,
        api_key=config.modelo_api_key,
        temperatura=config.modelo_temperatura,
        timeout_s=config.modelo_timeout_s,
        intervalo_min_s=config.modelo_intervalo_min_s,
    )


def main() -> int:
    from src.common import broker
    from src.common.config import ConfigInvalida, carregar_config
    from src.common.topologia import TopologiaInvalida, carregar_topologia

    from . import db

    try:
        config = carregar_config("triagem")
        topologia = carregar_topologia(config.topologia_path)
    except (ConfigInvalida, TopologiaInvalida) as erro:
        print(f"[TRIAGEM] erro no arranque: {erro}", file=sys.stderr, flush=True)
        return 1

    con = db.abrir(config.db_path)
    modelo = criar_modelo(config)
    servico = ServicoTriagem(topologia, modelo)
    print(f"[TRIAGEM] modelo: {modelo.nome} ({config.modelo_provider})", flush=True)

    def ao_ligar(contexto: broker.Contexto) -> None:
        if hasattr(modelo, "dormir"):
            modelo.dormir = contexto.dormir     # esperas sem bloquear o heartbeat AMQP (2.4.4)
        outbox.drenar(con, contexto.publicador)

    def tratar(envelope: Envelope, contexto: broker.Contexto) -> None:
        for linha in servico.processar(con, envelope):
            print(linha, flush=True)
        outbox.drenar(con, contexto.publicador)

    broker.correr_consumidor(config, FILA, tratar, ao_ligar=ao_ligar)
    return 0


if __name__ == "__main__":
    sys.exit(main())
