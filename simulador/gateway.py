"""Gateway de prédio: duplicados e atrasos (ARCHITECTURE.md 1.5, "Ordem de publicação").

Recebe as leituras de um período e divide-as em duas listas:

* **antes do fecho:** as leituras a tempo e, a seguir a todas elas, os reenvios (duplicados) das
  leituras a tempo — a mesma origem e o mesmo período, os mesmos valores, mas `event_id` novo,
  como acontece quando a rede volta e o gateway reenvia;
* **depois do fecho:** as leituras atrasadas. Se uma leitura atrasada também estiver nos
  duplicados, o reenvio vai logo a seguir a ela, também depois do fecho.

Função pura: não publica nada.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable

from src.common.envelope import CONSUMO_MEDIDO, Envelope

Chave = tuple[str, int]  # (origem, periodo)


def origem(leitura: Envelope) -> str:
    """`casa_id` de um `consumo.medido` ou `telhado_id` de um `producao.medida`."""
    if leitura.tipo == CONSUMO_MEDIDO:
        return leitura.dados.casa_id
    return leitura.dados.telhado_id


def chave(leitura: Envelope) -> Chave:
    return origem(leitura), leitura.dados.periodo


def reenvio(leitura: Envelope, novo_event_id: str) -> Envelope:
    """Cópia de uma leitura tal como o gateway a reenvia: mesmos dados, `event_id` novo."""
    return leitura.model_copy(update={"event_id": novo_event_id})


def aplicar_gateway(
    leituras: Iterable[Envelope],
    duplicados: set[Chave],
    atrasados: set[Chave],
    novo_event_id: Callable[[], str],
) -> tuple[list[Envelope], list[Envelope]]:
    """Devolve `(antes_do_fecho, depois_do_fecho)`, pela ordem em que devem ser publicadas."""
    a_tempo: list[Envelope] = []
    reenvios_a_tempo: list[Envelope] = []
    depois_do_fecho: list[Envelope] = []

    for leitura in leituras:
        k = chave(leitura)
        if k in atrasados:
            depois_do_fecho.append(leitura)
            if k in duplicados:
                depois_do_fecho.append(reenvio(leitura, novo_event_id()))
        else:
            a_tempo.append(leitura)
            if k in duplicados:
                reenvios_a_tempo.append(reenvio(leitura, novo_event_id()))

    return a_tempo + reenvios_a_tempo, depois_do_fecho
