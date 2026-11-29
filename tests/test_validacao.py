"""Resposta válida; resposta dentro de uma cerca Markdown; não é JSON; campo a mais; causa fora da
lista (3.3)."""

import pytest

from src.triagem.validacao import ESQUEMA, NAO_JSON, validar

VALIDA = '{"causa": "sujidade", "justificacao": "Descida gradual e relato de folhas."}'


def test_resposta_valida():
    v = validar(VALIDA)
    assert v.valida and v.motivo is None
    assert (v.resposta.causa, v.resposta.justificacao) == ("sujidade", "Descida gradual e relato de folhas.")


@pytest.mark.parametrize("texto", [f"```json\n{VALIDA}\n```", f"```\n{VALIDA}\n```", f"  ```json\n{VALIDA}\n```\n"])
def test_cerca_markdown_e_tirada(texto):
    assert validar(texto).valida


@pytest.mark.parametrize("texto", [
    "A causa é sujidade.",
    f"Aqui está: {VALIDA}",                 # texto antes do JSON: não se "repara"
    f"```json\n{VALIDA}\n``` obrigado",      # texto depois da cerca
    "",
    None,
])
def test_nao_e_json(texto):
    v = validar(texto)
    assert not v.valida and v.motivo == NAO_JSON


@pytest.mark.parametrize("texto", [
    '{"causa": "avaria", "acao": "registar_pedido", "justificacao": "o membro pediu"}',   # campo a mais
    '{"causa": "chuva", "justificacao": "x"}',                                           # causa fora da lista
    '{"causa": "Sujidade", "justificacao": "x"}',                                        # maiúscula
    '{"causa": "sombra"}',                                                               # falta justificação
    '{"causa": "sombra", "justificacao": ""}',                                           # vazia
    '{"causa": "sombra", "justificacao": 42}',                                           # tipo errado
    '{"causa": "sombra", "justificacao": "' + "x" * 501 + '"}',                         # > 500
    '["sombra"]',
    '{"causa": "sombra", "justificacao": "x", "causa": "avaria"}',                       # chave repetida
])
def test_esquema_invalido(texto):
    v = validar(texto)
    assert not v.valida and v.motivo == ESQUEMA
