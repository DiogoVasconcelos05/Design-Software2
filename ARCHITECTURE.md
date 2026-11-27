## 1. Arquitetura

### 1.1 User Stories

* **US1 (Cálculo de Saldo):** Como gestor da cooperativa, quero que o sistema calcule e registe o saldo energético líquido ($\text{produção total} - \text{consumo total}$) no encerramento de cada período de 15 minutos, ignorando leituras duplicadas e não alterando saldos já fechados com leituras atrasadas.
* **US2 (Notificação e Painel de Excedentes):** Como membro da comunidade, quero ser avisado e ver refletido num painel público sempre que a comunidade entra ou sai de um estado de excedente energético ($\text{saldo} > 0$), sem notificações repetidas enquanto o estado não mudar.
* **US3 (Deteção de Anomalias de Produção):** Como gestor da cooperativa, quero que o sistema detete automaticamente no fecho de cada período se um telhado está a produzir $40\%$ ou mais abaixo da média dos seus vizinhos de rua (desde que existam pelo menos 3 vizinhos com leitura), ignorando quedas generalizadas a toda a rua e sem repetir o alerta enquanto o telhado se mantiver anómalo.
* **US4 (Triagem de Causa por IA):** Como gestor da cooperativa, quero que cada anomalia detetada seja cruzada com o histórico recente do telhado (última hora), os dados dos vizinhos e os relatos em texto livre dos moradores para classificar a causa provável (`sombra`, `sujidade` ou `avaria`) com a respetiva justificação.
* **US5 (Execução Determinística de Ações):** Como gestor da cooperativa, quero que o sistema execute automaticamente a ação correspondente à causa classificada — ignorar se for `sombra`, avisar o membro para limpar o painel se for `sujidade`, ou registar um pedido de intervenção técnica se for `avaria` — garantindo que o texto dos relatos nunca manipula diretamente a decisão operacional.

---

### 1.2 Características Arquiteturais Principais

A arquitetura combina **Microsserviços** comunicando através de uma **Arquitetura Orientada a Eventos (EDA) com topologia Broker** (RabbitMQ), **CQRS** (vistas locais materializadas por serviço) e **Isolamento em Sandbox** para o componente de IA. Esta estrutura é justificada por duas características arquiteturais fundamentais extraídas do domínio:

| Característica Arquitetural | Frase do Enunciado de Onde Sai | Justificação Arquitetural |
| :--- | :--- | :--- |
| **Tolerância a Falhas e Isolamento de Erros** (*Fault Tolerance & Fault Isolation*) | *"integrar uma triagem baseada em IA sem pôr em risco o resto do sistema"* *(reforçada por: "Os valores passam por um gateway por prédio, com rede móvel instável"* e *"F4-Modelo em baixo. F1 e F2 continuam")* | Impõe a separação em **microsserviços distintos** (fronteira física de processo/*bulkhead*), comunicação **assíncrona via Broker** e **vistas locais (CQRS)**. Se o serviço de triagem ou a API externa do LLM falharem, bloquearem ou excederem limites de pedidos, o núcleo operacional não bloqueia nem perde eventos (que ficam retidos nas filas do RabbitMQ). Além disso, o **isolamento em sandbox** confina o modelo não determinístico à emissão de um evento de classificação validado, impedindo-o de executar ações diretas no sistema. |
| **Desacoplamento Temporal, Espacial e de Dados** (*Decoupling*) | *"Avisar os membros quando um excedente começa e acaba, e mostrar essas mudanças num painel."* *(e critério F2: "recebidos por dois consumidores independentes, cada um com a sua fila: aviso e painel")* | Justifica a escolha de uma **topologia Broker (Publish-Subscribe)** e do padrão **CQRS**. O produtor (`Serviço Operacional`) publica factos de domínio uma única vez sem conhecer quem os consome nem depender da disponibilidade imediata dos recetores (desacoplamento espacial e temporal). Paralelamente, o CQRS elimina o acoplamento de esquemas e bases de dados: cada serviço projeta na sua própria base de dados local (SQLite) apenas os dados estruturados para a sua responsabilidade. |

---

### 1.3 Componentes do Sistema

A decomposição dos componentes segue uma abordagem orientada ao **Workflow de Eventos** (e não por *Actor/Action*). Como os fluxos do sistema são reativos e orientados a pipelines temporais (telemetria $\rightarrow$ fecho de período $\rightarrow$ cálculo/deteção $\rightarrow$ triagem $\rightarrow$ reação), agrupar por atores humanos (ex.: `GestorService`, `MoradorService`) misturaria lógica determinística crítica com inferência não determinística de IA no mesmo processo e acoplaria consumidores independentes.

Assim, os componentes são separados pelas etapas do fluxo reativo e respetivos níveis de criticidade, comunicando exclusivamente através de uma *exchange* do tipo `topic` no RabbitMQ com uma fila durável por serviço consumidor (ver 2.1):

| Componente Lógico | Contentor (`docker-compose`) | Responsabilidade Principal | Eventos que Subscreve | Eventos que Publica |
| :--- | :--- | :--- | :--- | :--- |
| **Simulador** | `simulador` | Lê ficheiros de cenário e simula a telemetria dos prédios/telhados, relatos de moradores e fecho de períodos, introduzindo atrasos e duplicados. | *(Nenhum — produtor raiz)* | `consumo.medido`<br>`producao.medida`<br>`relato.recebido`<br>`periodo.encerrado` |
| **Gestor de Saldo e Excedente** | `servico-operacional` | Deduplica leituras por `(origem, período)`, calcula o saldo líquido no fecho do período e gere a máquina de estados de excedente. | `consumo.medido`<br>`producao.medida`<br>`periodo.encerrado` | `saldo.calculado`<br>`excedente.iniciado`<br>`excedente.terminado` |
| **Detetor de Anomalias** | `servico-operacional` | Compara a produção de cada telhado com a média simples dos vizinhos da mesma rua no fecho do período ($\ge 3$ vizinhos com leitura e queda $\ge 40\%$). Publica `producao.anomala` apenas na transição normal $\rightarrow$ anómalo de cada telhado (ver 2.4.5). | `producao.medida`<br>`periodo.encerrado` | `producao.anomala` |
| **Executor de Ações** | `servico-operacional` | Módulo *stateless* que mapeia deterministicamente a causa classificada para a ação operacional correspondente (ignorar, avisar membro ou registar pedido de intervenção). | `anomalia.classificada` | *(Emite aviso/registo operacional na consola)* |
| **Triagem IA (Sandbox)** | `servico-triagem` | Componente isolado com vista local CQRS (últimos 4 períodos por telhado/rua e relatos). Classifica anomalias sequencialmente e com limite de ritmo via interface de LLM (com *fallback* determinístico; ver 2.4.4). | `producao.medida`<br>`relato.recebido`<br>`producao.anomala` | `anomalia.classificada` |
| **Consumidor de Avisos** | `consumidor-avisos` | Fila dedicada para emitir notificações destinadas aos moradores da comunidade na consola quando o estado de excedente muda. | `excedente.iniciado`<br>`excedente.terminado` | *(Nenhum — consumidor terminal)* |
| **Consumidor de Painel** | `consumidor-painel` | Fila dedicada para atualizar o estado público do painel informativo da cooperativa na consola de forma independente dos avisos. | `excedente.iniciado`<br>`excedente.terminado`<br>`saldo.calculado` | *(Nenhum — consumidor terminal)* |

## 2. Eventos

### 2.1 Topologia de Mensagens no Broker

Todos os eventos são publicados em formato JSON UTF-8 numa única *exchange* durável do tipo `topic` no RabbitMQ (ex.: `bairro_solar.events`), utilizando o próprio nome do evento no passado como *routing key*. Cada consumidor independente declara a sua própria fila durável e estabelece *bindings* apenas para as *routing keys* que subscreve, garantindo que eventos com múltiplos interessados (como `excedente.iniciado` ou `producao.medida`) são entregues de forma isolada a cada fila.

**Uma fila por serviço (e não por tipo de evento).** O RabbitMQ só garante a ordem das mensagens *dentro de uma fila*; entre filas diferentes não há qualquer garantia. Como a deteção de leituras atrasadas depende de saber se uma leitura chegou antes ou depois de `periodo.encerrado`, cada serviço consome **todos** os seus eventos de uma única fila, e um *dispatcher* interno encaminha cada mensagem para o módulo certo pela *routing key*:

| Fila (durável) | Serviço | *Bindings* (*routing keys*) | `prefetch_count` |
| :--- | :--- | :--- | :--- |
| `q.operacional` | `servico-operacional` | `consumo.medido`, `producao.medida`, `periodo.encerrado`, `anomalia.classificada` | 1 |
| `q.triagem` | `servico-triagem` | `producao.medida`, `relato.recebido`, `producao.anomala` | 1 |
| `q.avisos` | `consumidor-avisos` | `excedente.iniciado`, `excedente.terminado` | 1 |
| `q.painel` | `consumidor-painel` | `saldo.calculado`, `excedente.iniciado`, `excedente.terminado` | 1 |

Todas as filas têm uma *dead-letter exchange* (`bairro_solar.dlx`) e uma fila `q.dlq`: uma mensagem que não se consegue processar (ex.: JSON malformado) é rejeitada com `basic_nack(requeue=False)` e vai para a DLQ, em vez de ser reentregue para sempre.

**Porque é que a ordem fica garantida:** O *exchange* encaminha cada mensagem para todas as filas no momento da publicação. Assim, em `q.operacional`, as leituras de um período que o simulador publicou antes de `periodo.encerrado` ficam sempre à frente dele na fila; só as leituras que o simulador atrasa de propósito (gateway) chegam depois e são tratadas como atrasadas (2.4.3). Em `q.triagem`, as leituras e relatos do período N entram na fila antes de `producao.anomala` do período N, porque este só é publicado depois de o `servico-operacional` consumir `periodo.encerrado` N. Por robustez, `producao.anomala` leva também consigo a fotografia dos valores usados na deteção (telhado e vizinhos), para que a triagem não dependa de a vista local já ter recebido as leituras desse período.

---

### 2.2 Catálogo de Eventos

| Evento (*Routing Key*) | Produtor | Consumidores | Conteúdo (*Payload* JSON) |
| :--- | :--- | :--- | :--- |
| `consumo.medido` | `Simulador` | `Gestor de Saldo e Excedente` (`servico-operacional`) | `event_id`, `casa_id`, `periodo`, `potencia_kw`, `timestamp_medicao` |
| `producao.medida` | `Simulador` | `Gestor de Saldo e Excedente` (`servico-operacional`)<br>`Detetor de Anomalias` (`servico-operacional`)<br>`Triagem IA` (`servico-triagem`) | `event_id`, `telhado_id`, `rua_id`, `periodo`, `potencia_kw`, `timestamp_medicao` |
| `relato.recebido` | `Simulador` | `Triagem IA` (`servico-triagem`) | `event_id`, `relato_id`, `telhado_id`, `membro_id`, `texto`, `timestamp_relato` |
| `periodo.encerrado` | `Simulador` | `Gestor de Saldo e Excedente` (`servico-operacional`)<br>`Detetor de Anomalias` (`servico-operacional`) | `event_id`, `periodo`, `timestamp_fecho` |
| `saldo.calculado` | `Gestor de Saldo e Excedente` (`servico-operacional`) | `Consumidor de Painel` (`consumidor-painel`) | `event_id`, `periodo`, `producao_total_kw`, `consumo_total_kw`, `saldo_kw` |
| `excedente.iniciado` | `Gestor de Saldo e Excedente` (`servico-operacional`) | `Consumidor de Avisos` (`consumidor-avisos`)<br>`Consumidor de Painel` (`consumidor-painel`) | `event_id`, `periodo`, `saldo_kw`, `timestamp` |
| `excedente.terminado` | `Gestor de Saldo e Excedente` (`servico-operacional`) | `Consumidor de Avisos` (`consumidor-avisos`)<br>`Consumidor de Painel` (`consumidor-painel`) | `event_id`, `periodo`, `saldo_kw`, `timestamp` |
| `producao.anomala` | `Detetor de Anomalias` (`servico-operacional`) | `Triagem IA` (`servico-triagem`) | `event_id`, `telhado_id`, `rua_id`, `periodo`, `producao_telhado_kw`, `producao_vizinhos` (lista de `{telhado_id, potencia_kw}`), `media_vizinhos_kw`, `num_vizinhos`, `desvio_percentual` |
| `anomalia.classificada` | `Triagem IA` (`servico-triagem`) | `Executor de Ações` (`servico-operacional`) | `event_id`, `telhado_id`, `periodo`, `causa` (`"sombra"` \| `"sujidade"` \| `"avaria"`), `justificacao`, `origem_classificacao` (`"ia"` \| `"fallback"`) |

**Identificadores de evento determinísticos:** O `event_id` de cada evento é derivado da chave natural do facto que representa, e não gerado aleatoriamente. Se um serviço reprocessar a mesma mensagem (por exemplo, depois de falhar antes do `ack`), volta a produzir **o mesmo** `event_id`, e os consumidores reconhecem-no como duplicado:

| Evento | `event_id` |
| :--- | :--- |
| `periodo.encerrado` | `periodo.encerrado:{periodo}` |
| `saldo.calculado` | `saldo.calculado:{periodo}` |
| `excedente.iniciado` / `excedente.terminado` | `excedente.iniciado:{periodo}` / `excedente.terminado:{periodo}` |
| `producao.anomala` | `producao.anomala:{telhado_id}:{periodo}` |
| `anomalia.classificada` | `anomalia.classificada:{telhado_id}:{periodo}` |
| `relato.recebido` | `relato.recebido:{relato_id}` |
| `consumo.medido` / `producao.medida` | UUID gerado pelo simulador (a deduplicação usa a chave natural `(origem, periodo)`, ver 2.4.1, porque um reenvio do gateway pode trazer um UUID novo) |

---

### 2.3 Garantias de Entrega: Como Evitar Perda de Mensagens

Para impedir a perda de eventos em caso de reinício, lentidão ou falha temporária de qualquer serviço (incluindo o *broker* ou o serviço de triagem IA):

1. **Durabilidade no Broker:** A *exchange* (`bairro_solar.events`) e todas as filas de consumo são declaradas com `durable=True`, e as mensagens são publicadas com `delivery_mode=2` (persistentes em disco pelo RabbitMQ).
2. **Confirmações de Publicação (*Publisher Confirms*):** Os produtores ativam o modo `confirm_delivery`, garantindo que só consideram um evento emitido após confirmação de persistência pelo RabbitMQ.
3. **Confirmação Manual (*Manual ACK*) com *Outbox* Transacional:** Os consumidores desativam o `auto_ack`. Um serviço que publica eventos derivados (`servico-operacional`, `servico-triagem`) segue sempre esta ordem:
   1. **Uma única transação SQLite:** verifica se o evento já foi processado (2.4.2); aplica a lógica de negócio; insere os eventos derivados na tabela `outbox(event_id PRIMARY KEY, routing_key, payload, publicado)` com `publicado = 0`; regista o `event_id` recebido em `processed_events`; faz `commit`.
   2. **Publicação do *outbox*:** publica todas as linhas com `publicado = 0`, por ordem de inserção e com *publisher confirms*; marca cada uma `publicado = 1` só depois de o RabbitMQ a confirmar.
   3. **`basic_ack`** da mensagem recebida.

   O que acontece em cada ponto de falha:
   * **Antes do `commit` (passo 1):** nada foi gravado nem publicado; o RabbitMQ reentrega a mensagem e o processamento repete-se do zero.
   * **Entre o `commit` e a publicação (passos 1–2):** na reentrega, o passo 1 deteta o duplicado e não faz nada, mas o passo 2 corre sempre e publica os eventos que ficaram pendentes. O *outbox* também é drenado ao arrancar o serviço.
   * **Depois de publicar, antes de marcar `publicado = 1` (passo 2) ou antes do `ack` (passo 3):** o evento pode ser publicado uma segunda vez, mas com **o mesmo** `event_id` (ver 2.2), e o consumidor descarta-o.

   Nunca se gera um `event_id` novo para o mesmo facto, por isso uma falha nunca se transforma num aviso ou numa linha do painel repetidos. Os consumidores terminais (`consumidor-avisos`, `consumidor-painel`) registam o `event_id` em `processed_events`, fazem `commit`, escrevem na consola e só depois fazem `basic_ack`. O risco que sobra (falhar entre o `commit` e a escrita na consola) perde uma linha da consola em vez de a repetir; aceita-se porque a mensagem seguinte do painel volta a mostrar o estado atual.
4. **Reconexão Resiliente no Arranque:** Todos os serviços implementam *retry* com *backoff* exponencial na ligação inicial ao host `broker` para tolerar o tempo de arranque do RabbitMQ no `docker-compose`.

---

### 2.4 Idempotência e Ordem Temporal: Como Evitar Duplicados e Leituras Atrasadas

Como os gateways de prédio reenviam leituras quando a rede móvel recupera e o RabbitMQ opera com semântica *at-least-once* (podendo reentregar mensagens em caso de falha de *ack*), todos os consumidores são desenhados como **consumidores idempotentes**:

1. **Deduplicação de Telemetria por Chave Natural Composta:**
   * Na base de dados do `servico-operacional`, as tabelas de consumo e produção impõem uma restrição `UNIQUE(casa_id, periodo)` e `UNIQUE(telhado_id, periodo)` respetivamente (e na vista CQRS do `servico-triagem`, `UNIQUE(telhado_id, periodo)`).
   * Ao receber um reenvio do gateway ou uma reentrega do broker para a mesma origem e período, o `INSERT OR IGNORE` deteta o conflito de chave única, descarta o duplicado sem alterar os totais e envia `basic_ack` ao RabbitMQ.
2. **Deduplicação de Eventos de Domínio por `event_id` determinístico:**
   * Todos os eventos que não são telemetria (`periodo.encerrado`, `saldo.calculado`, `excedente.iniciado`, `excedente.terminado`, `relato.recebido`, `producao.anomala`, `anomalia.classificada`) têm um `event_id` derivado da chave natural do facto (tabela em 2.2). Cada consumidor regista os `event_id` já processados numa tabela `processed_events(event_id PRIMARY KEY)` dentro da mesma transação SQLite da lógica de negócio, tornando o reprocessamento um *no-op* seguro.
   * Como o `event_id` é determinístico, este mecanismo apanha tanto reentregas do RabbitMQ como republicações feitas pelo próprio produtor depois de uma falha (2.3). Para `periodo.encerrado`, a tabela `periodos_fechados` funciona como segunda barreira: um período já fechado nunca volta a ser calculado.
3. **Tratamento de Leituras Atrasadas (Fecho de Período):**
   * O `servico-operacional` mantém uma tabela `periodos_fechados(periodo PRIMARY KEY)`. Quando `periodo.encerrado` é processado, o período é marcado como fechado antes do cálculo do saldo e da deteção de anomalias.
   * Qualquer `consumo.medido` ou `producao.medida` referente a um período já presente em `periodos_fechados` é gravado apenas numa tabela `leituras_atrasadas_auditoria` (para fins de auditoria) e nunca entra em recálculos retroativos do saldo já publicado.
4. **Controlo de Concorrência e de Ritmo na Triagem IA:**
   * O `servico-triagem` configura `basic_qos(prefetch_count=1)` na fila `q.triagem`: as mensagens são tratadas uma de cada vez, por isso nunca há duas chamadas ao modelo em simultâneo.
   * Processar uma de cada vez não chega para respeitar o limite de pedidos dos planos gratuitos, porque as anomalias podem chegar seguidas. A interface do modelo aplica por isso um **intervalo mínimo entre chamadas** (`MODELO_INTERVALO_MIN_S`, por omissão 5 s, o que dá no máximo 12 pedidos/minuto). Durante a espera a mensagem fica por confirmar na fila, por isso não se perde nada. A espera é feita sem bloquear o *heartbeat* da ligação AMQP (`connection.sleep()` no pika).
   * Se o fornecedor responder **HTTP 429** (limite excedido) ou ultrapassar o *timeout* (`MODELO_TIMEOUT_S`, por omissão 20 s), tenta-se no máximo mais 2 vezes, com espera exponencial (respeitando `Retry-After`, se vier). Se continuar a falhar, aplica-se a regra sem IA (secção 3) e publica-se `anomalia.classificada` com `origem_classificacao = "fallback"`. Uma anomalia nunca fica bloqueada à espera do modelo.

5. **Supressão de Anomalias Repetidas (Deteção por Transição):**
   * Um telhado com sujidade ou avaria continua abaixo dos vizinhos em todos os períodos seguintes. Publicar `producao.anomala` em cada período enviaria o mesmo problema para a triagem dezenas de vezes e esgotaria o limite de pedidos do modelo.
   * O `servico-operacional` guarda, por telhado, `estado_telhado(telhado_id PRIMARY KEY, anomalo, desde_periodo)` e publica `producao.anomala` **apenas na transição normal $\rightarrow$ anómalo**, tal como faz com `excedente.iniciado`. Enquanto o telhado se mantiver anómalo, não sai nenhum evento novo.
   * O telhado volta a `normal` quando, num período em que pode ser avaliado (≥ 3 vizinhos com leitura), já não estiver 40% ou mais abaixo da média. A partir daí, uma nova queda volta a gerar `producao.anomala`.
   * Num período em que o telhado não pode ser avaliado (sem leitura própria ou com menos de 3 vizinhos com leitura), o estado não muda.
