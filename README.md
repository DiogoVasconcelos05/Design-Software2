# Design-Software2
https://github.com/DiogoVasconcelos05/Design-Software2

Membros do Grupo:

* Diogo Vasconcelos nº61809
* Rodrigo Santos nº61825

Bairro Solar (Trabalho Prático 2). A especificação está em [ARCHITECTURE.md](ARCHITECTURE.md).

## Ferramentas e modelos

* Para crítica da especificação foi usado o Gemini flash 3.6 e Claude Opus 5.5.
* O código foi gerado a partir do ARCHITECTURE.md com o Claude Opus 5.5.
* Modelo da triagem: `openai/gpt-oss-120b` no Groq (API compatível com OpenAI).

## Como correr

Precisa de Docker. Copiar `.env.example` para `.env` e pôr a chave do Groq (`MODELO_API_KEY`).

Cada cenário corre sobre volumes limpos:

```
docker compose down -v
docker compose up -d --build
docker compose run --rm simulador simulador/cenarios/demo.json
docker compose logs -f
```

Cenários: `demo`, `sombra`, `sujidade`, `avaria`, `injecao`, `modelo_em_baixo` (em `simulador/cenarios/`).
Consola do RabbitMQ: http://localhost:15672 (guest/guest).

Modelo em baixo (F4), em PowerShell:

```
docker compose down -v
$env:MODELO_ENDPOINT="http://modelo.invalid"; docker compose up -d --build
docker compose run --rm simulador simulador/cenarios/modelo_em_baixo.json
Remove-Item Env:MODELO_ENDPOINT
```

Em bash: `MODELO_ENDPOINT=http://modelo.invalid docker compose up -d --build`.

## Testes e evals

```
docker compose run --rm --no-deps servico-operacional pytest -q
docker compose run --rm evals                    # modelo falso, 6 casos
docker compose run --rm evals --modelo real      # modelo real, 4 casos → evals/resultados/
```
