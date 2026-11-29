"""Ações derivadas só da causa (ARCHITECTURE.md 1.4, "Ações"). Funções puras.

A mensagem ao membro é um texto fixo neste ficheiro: a `justificacao` do modelo nunca chega ao
membro. A justificação só fica no pedido de intervenção (tabela `pedidos_intervencao`), que é lido
pelos gestores.
"""

from __future__ import annotations

from typing import Literal

Acao = Literal["nenhuma", "avisar_membro", "registar_pedido"]

ACAO_POR_CAUSA: dict[str, Acao] = {
    "sombra": "nenhuma",
    "sujidade": "avisar_membro",
    "avaria": "registar_pedido",
}


def acao_para(causa: str) -> Acao:
    """Lança `KeyError` para uma causa fora da lista (não acontece: o envelope já a validou)."""
    return ACAO_POR_CAUSA[causa]


def linha_sombra(telhado_id: str) -> str:
    return f"[AÇÃO] {telhado_id}: sombra temporária — sem ação."


def linha_aviso_membro(membro_id: str, telhado_id: str) -> str:
    return (
        f"[AVISO → {membro_id}] O painel do telhado {telhado_id} está a produzir menos do que "
        f"os vizinhos. Por favor, limpe-o."
    )


def linha_pedido(numero: int, telhado_id: str, periodo: int) -> str:
    return (
        f"[PEDIDO DE INTERVENÇÃO #{numero}] Telhado {telhado_id}, período {periodo} — "
        f"tratado pelos gestores."
    )
