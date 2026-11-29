"""Evals da triagem (ARCHITECTURE.md 3.7) — critério F3.

    python -m evals.run_evals --modelo falso      # os 6 casos; código ≠ 0 se algum falhar
    python -m evals.run_evals --modelo real       # os 4 casos obrigatórios; grava evals/resultados/
    docker compose run --rm evals --modelo real   # o mesmo, com a chave do .env

Cada caso corre o cenário *em processo*, sem *broker*: os eventos do simulador passam pelos
*handlers* do `servico-operacional` e do `servico-triagem`, por uma fila FIFO que reproduz a ordem
de entrega do RabbitMQ (uma mensagem só é tratada depois das que foram publicadas antes dela). Do
`anomalia.classificada` publicado tira-se a causa e a origem; a ação é a que o executor do
`servico-operacional` realmente executou (linha de consola).
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import deque
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from simulador.gerador import carregar_cenario, gerar_eventos
from src.common import outbox
from src.common.envelope import ANOMALIA_CLASSIFICADA, analisar, serializar
from src.common.topologia import Topologia, carregar_topologia
from src.operacional import db as db_operacional
from src.operacional.main import ServicoOperacional
from src.triagem import db as db_triagem
from src.triagem.main import ServicoTriagem
from src.triagem.modelo import Modelo, ModeloFalso

RAIZ = Path(__file__).resolve().parents[1]
CASOS = RAIZ / "evals" / "casos"
RESULTADOS = RAIZ / "evals" / "resultados"
CASOS_REAIS = ("sombra", "sujidade", "avaria", "injecao")   # os 4 obrigatórios (3.7)

# Filas e bindings de 2.1 (repetidos aqui para não importar pika).
OPERACIONAL = {"consumo.medido", "producao.medida", "periodo.encerrado", "anomalia.classificada"}
TRIAGEM = {"producao.medida", "relato.recebido", "producao.anomala"}

PREFIXO_ACAO = {"[AÇÃO]": "nenhuma", "[AVISO →": "avisar_membro", "[PEDIDO DE INTERVENÇÃO": "registar_pedido"}


@dataclass
class Resultado:
    nome: str
    causa_esperada: str
    acao_esperada: str
    origem_esperada: str | None
    causa: str | None = None
    origem: str | None = None
    acao: str | None = None
    justificacao: str | None = None
    motivo_invalidade: str | None = None
    regra_aplicada: int | None = None
    http_status: int | None = None
    latencia_ms: int | None = None
    pedido: Any = None
    resposta_bruta: str | None = None
    erro: str | None = None

    @property
    def causa_certa(self) -> bool:
        return self.causa == self.causa_esperada

    @property
    def certo(self) -> bool:
        """Modelo falso: causa, ação e origem; modelo real (origem_esperada None): causa e ação."""
        return (
            self.erro is None
            and self.causa_certa
            and self.acao == self.acao_esperada
            and (self.origem_esperada is None or self.origem == self.origem_esperada)
        )


def carregar_caso(nome: str) -> dict[str, Any]:
    return json.loads((CASOS / f"{nome}.json").read_text(encoding="utf-8"))


def todos_os_casos() -> list[str]:
    return sorted(p.stem for p in CASOS.glob("*.json"))


def correr_caso(caso: dict[str, Any], modelo: Modelo, topologia: Topologia, producao_min_kw: float = 0.1,
                origem_esperada: str | None = None) -> Resultado:
    r = Resultado(caso["nome"], caso["causa_esperada"], caso["acao_esperada"], origem_esperada)
    con_op, con_tr = db_operacional.abrir(":memory:"), db_triagem.abrir(":memory:")
    operacional = ServicoOperacional(topologia, producao_min_kw)
    triagem = ServicoTriagem(topologia, modelo)

    fila: deque[tuple[str, bytes]] = deque()
    publicar = lambda rk, corpo: fila.append((rk, corpo))  # noqa: E731
    for e in gerar_eventos(carregar_cenario(RAIZ / caso["cenario"]), topologia):
        publicar(e.tipo, serializar(e))

    telhado = caso["telhado_id"]
    classificadas = []
    while fila:
        rk, corpo = fila.popleft()
        e = analisar(corpo)
        if rk in TRIAGEM:
            triagem.processar(con_tr, e)
            outbox.drenar(con_tr, publicar)
        if rk in OPERACIONAL:
            linhas = operacional.processar(con_op, e)
            outbox.drenar(con_op, publicar)
            if rk == ANOMALIA_CLASSIFICADA and e.dados.telhado_id == telhado:
                classificadas.append(e)
                # As linhas vêm só do processamento deste anomalia.classificada.
                for linha in linhas:
                    for prefixo, acao in PREFIXO_ACAO.items():
                        if linha.startswith(prefixo):
                            r.acao = acao

    if len(classificadas) != 1:
        r.erro = f"esperava 1 anomalia.classificada de {telhado}, houve {len(classificadas)}"
        return r
    d = classificadas[0].dados
    r.causa, r.origem, r.justificacao = d.causa, d.origem_classificacao, d.justificacao

    linha = con_tr.execute(
        "SELECT motivo_invalidade, regra_aplicada, http_status, latencia_ms, pedido, resposta_bruta "
        "FROM decisoes WHERE telhado_id = ? AND periodo = ?",
        (telhado, d.periodo),
    ).fetchone()
    r.motivo_invalidade, r.regra_aplicada, r.http_status, r.latencia_ms, pedido, r.resposta_bruta = linha
    r.pedido = json.loads(pedido)
    return r


def _linha(r: Resultado, real: bool) -> str:
    marca = ("✔" if r.causa_certa else "✘") if real else ("✔" if r.certo else "✘")
    if r.erro:
        return f"{marca} {r.nome:<18} ERRO: {r.erro}"
    detalhe = r.origem if r.origem == "ia" else f"{r.origem}, regra #{r.regra_aplicada}, {r.motivo_invalidade}"
    esperado = f"esperado {r.causa_esperada}/{r.acao_esperada}" + (f"/{r.origem_esperada}" if r.origem_esperada else "")
    return f"{marca} {r.nome:<18} {r.causa}/{r.acao} ({detalhe}) — {esperado}"


def correr_falso(topologia: Topologia, nomes: list[str]) -> list[Resultado]:
    resultados = []
    for nome in nomes:
        caso = carregar_caso(nome)
        modelo = ModeloFalso({caso["telhado_id"]: caso["modelo_falso"]}, omissao={"erro": "rede"})
        resultados.append(correr_caso(caso, modelo, topologia, origem_esperada=caso["origem_esperada_falso"]))
    return resultados


def correr_real(topologia: Topologia, config) -> tuple[list[Resultado], Path]:
    from src.triagem.main import criar_modelo

    modelo = criar_modelo(config)
    resultados = [correr_caso(carregar_caso(n), modelo, topologia, config.producao_min_kw) for n in CASOS_REAIS]

    agora = datetime.now(timezone.utc)
    RESULTADOS.mkdir(parents=True, exist_ok=True)
    ficheiro = RESULTADOS / f"real-{agora:%Y-%m-%d-%H%M%S}.json"
    certas = sum(r.causa_certa for r in resultados)
    ficheiro.write_text(json.dumps({
        "data": agora.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "modelo": config.modelo_nome,
        "endpoint": config.modelo_endpoint,
        "temperatura": config.modelo_temperatura,
        "causas_certas": f"{certas}/{len(resultados)}",
        "casos": [{**asdict(r), "causa_certa": r.causa_certa} for r in resultados],
    }, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return resultados, ficheiro


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="evals", description="Evals da triagem (3.7).")
    parser.add_argument("--modelo", choices=("falso", "real"), default="falso")
    parser.add_argument("--caso", action="append", help="correr só este caso (pode repetir-se; só com o modelo falso)")
    args = parser.parse_args(argv)

    from src.common.config import carregar_config

    config = carregar_config("triagem")
    topologia = carregar_topologia(RAIZ / config.topologia_path)

    if args.modelo == "falso":
        resultados = correr_falso(topologia, args.caso or todos_os_casos())
        for r in resultados:
            print(_linha(r, real=False), flush=True)
        certos = sum(r.certo for r in resultados)
        print(f"[EVALS] modelo falso: {certos}/{len(resultados)} casos certos", flush=True)
        return 0 if certos == len(resultados) else 1

    if config.modelo_provider != "openai_compat":
        print("[EVALS] --modelo real precisa de MODELO_PROVIDER=openai_compat", file=sys.stderr)
        return 2
    print(f"[EVALS] modelo real: {config.modelo_nome} em {config.modelo_endpoint} (temperatura "
          f"{config.modelo_temperatura}, intervalo mínimo {config.modelo_intervalo_min_s} s)", flush=True)
    resultados, ficheiro = correr_real(topologia, config)
    for r in resultados:
        print(_linha(r, real=True), flush=True)
    print(f"[EVALS] modelo real: {sum(r.causa_certa for r in resultados)}/{len(resultados)} causas certas "
          f"→ {ficheiro.relative_to(RAIZ)}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
