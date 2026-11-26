## 1. Arquitetura

### 1.1 User Stories

* **US1 (Cálculo de Saldo):** Como gestor da cooperativa, quero que o sistema calcule e registe o saldo energético líquido ($\text{produção total} - \text{consumo total}$) no encerramento de cada período de 15 minutos, ignorando leituras duplicadas e não alterando saldos já fechados com leituras atrasadas.
* **US2 (Notificação e Painel de Excedentes):** Como membro da comunidade, quero ser avisado e ver refletido num painel público sempre que a comunidade entra ou sai de um estado de excedente energético ($\text{saldo} > 0$), sem notificações repetidas enquanto o estado não mudar.
* **US3 (Deteção de Anomalias de Produção):** Como gestor da cooperativa, quero que o sistema detete automaticamente no fecho de cada período se um telhado está a produzir $40\%$ ou mais abaixo da média dos seus vizinhos de rua (desde que existam pelo menos 3 vizinhos com leitura), ignorando quedas generalizadas a toda a rua.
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

Assim, os componentes são separados pelas etapas do fluxo reativo e respetivos níveis de criticidade, comunicando exclusivamente através de uma *exchange* do tipo `topic` no RabbitMQ com filas duráveis independentes por consumidor:

| Componente Lógico | Contentor (`docker-compose`) | Responsabilidade Principal | Eventos que Subscreve | Eventos que Publica |
| :--- | :--- | :--- | :--- | :--- |
| **Simulador** | `simulador` | Lê ficheiros de cenário e simula a telemetria dos prédios/telhados, relatos de moradores e fecho de períodos, introduzindo atrasos e duplicados. | *(Nenhum — produtor raiz)* | `consumo.medido`<br>`producao.medida`<br>`relato.recebido`<br>`periodo.encerrado` |
| **Gestor de Saldo e Excedente** | `servico-operacional` | Deduplica leituras por `(origem, período)`, calcula o saldo líquido no fecho do período e gere a máquina de estados de excedente. | `consumo.medido`<br>`producao.medida`<br>`periodo.encerrado` | `saldo.calculado`<br>`excedente.iniciado`<br>`excedente.terminado` |
| **Detetor de Anomalias** | `servico-operacional` | Compara a produção de cada telhado com a média simples dos vizinhos da mesma rua no fecho do período ($\ge 3$ vizinhos com leitura e queda $\ge 40\%$). | `producao.medida`<br>`periodo.encerrado` | `producao.anomala` |
| **Executor de Ações** | `servico-operacional` | Módulo *stateless* que mapeia deterministicamente a causa classificada para a ação operacional correspondente (ignorar, avisar membro ou registar pedido de intervenção). | `anomalia.classificada` | *(Emite aviso/registo operacional na consola)* |
| **Triagem IA (Sandbox)** | `servico-triagem` | Componente isolado com vista local CQRS (últimos 4 períodos por telhado/rua e relatos). Classifica anomalias sequencialmente via interface de LLM (com *fallback* determinístico). | `producao.medida`<br>`relato.recebido`<br>`producao.anomala` | `anomalia.classificada` |
| **Consumidor de Avisos** | `consumidor-avisos` | Fila dedicada para emitir notificações destinadas aos moradores da comunidade na consola quando o estado de excedente muda. | `excedente.iniciado`<br>`excedente.terminado` | *(Nenhum — consumidor terminal)* |
| **Consumidor de Painel** | `consumidor-painel` | Fila dedicada para atualizar o estado público do painel informativo da cooperativa na consola de forma independente dos avisos. | `excedente.iniciado`<br>`excedente.terminado`<br>`saldo.calculado` | *(Nenhum — consumidor terminal)* |

## 2. Eventos

### 2.1 Topologia de Mensagens no Broker

Todos os eventos são publicados em formato JSON UTF-8 numa única *exchange* durável do tipo `topic` no RabbitMQ (ex.: `bairro_solar.events`), utilizando o próprio nome do evento no passado como *routing key*. Cada consumidor independente declara a sua própria fila durável e estabelece *bindings* apenas para as *routing keys* que subscreve, garantindo que eventos com múltiplos interessados (como `excedente.iniciado` ou `producao.medida`) são entregues de forma isolada a cada fila.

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
| `producao.anomala` | `Detetor de Anomalias` (`servico-operacional`) | `Triagem IA` (`servico-triagem`) | `event_id`, `telhado_id`, `rua_id`, `periodo`, `producao_telhado_kw`, `media_vizinhos_kw`, `num_vizinhos`, `desvio_percentual` |
| `anomalia.classificada` | `Triagem IA` (`servico-triagem`) | `Executor de Ações` (`servico-operacional`) | `event_id`, `telhado_id`, `periodo`, `causa` (`"sombra"` \| `"sujidade"` \| `"avaria"`), `justificacao`, `origem_classificacao` (`"ia"` \| `"fallback"`) |

---

### 2.3 Garantias de Entrega: Como Evitar Perda de Mensagens

Para impedir a perda de eventos em caso de reinício, lentidão ou falha temporária de qualquer serviço (incluindo o *broker* ou o serviço de triagem IA):

1. **Durabilidade no Broker:** A *exchange* (`bairro_solar.events`) e todas as filas de consumo são declaradas com `durable=True`, e as mensagens são publicadas com `delivery_mode=2` (persistentes em disco pelo RabbitMQ).
2. **Confirmações de Publicação (*Publisher Confirms*):** Os produtores ativam o modo `confirm_delivery`, garantindo que só consideram um evento emitido após confirmação de persistência pelo RabbitMQ.
3. **Confirmação Manual após Persistência Local (*Manual ACK*):** Os consumidores desativam o `auto_ack` e invocam `basic_ack` **apenas depois** de concluírem com sucesso a transação de escrita na sua base de dados SQLite local (ou publicação do evento derivado). Se um consumidor falhar antes do `commit`, o RabbitMQ mantém a mensagem na fila e reentrega-a automaticamente quando o consumidor recuperar.
4. **Reconexão Resiliente no Arranque:** Todos os serviços implementam *retry* com *backoff* exponencial na ligação inicial ao host `broker` para tolerar o tempo de arranque do RabbitMQ no `docker-compose`.

---

### 2.4 Idempotência e Ordem Temporal: Como Evitar Duplicados e Leituras Atrasadas

Como os gateways de prédio reenviam leituras quando a rede móvel recupera e o RabbitMQ opera com semântica *at-least-once* (podendo reentregar mensagens em caso de falha de *ack*), todos os consumidores são desenhados como **consumidores idempotentes**:

1. **Deduplicação de Telemetria por Chave Natural Composta:**
   * Na base de dados do `servico-operacional`, as tabelas de consumo e produção impõem uma restrição `UNIQUE(casa_id, periodo)` e `UNIQUE(telhado_id, periodo)` respetivamente (e na vista CQRS do `servico-triagem`, `UNIQUE(telhado_id, periodo)`).
   * Ao receber um reenvio do gateway ou uma reentrega do broker para a mesma origem e período, o `INSERT OR IGNORE` deteta o conflito de chave única, descarta o duplicado sem alterar os totais e envia `basic_ack` ao RabbitMQ.
2. **Deduplicação de Eventos de Domínio por `event_id`:**
   * Eventos não periódicos ou de transição (`relato.recebido`, `periodo.encerrado`, `producao.anomala`, `anomalia.classificada`, `excedente.iniciado`, `excedente.terminado`) incluem um identificador único (`event_id`). Cada consumidor regista os `event_id` já processados numa tabela `processed_events(event_id PRIMARY KEY)` dentro da mesma transação SQLite da lógica de negócio, tornando o reprocessamento um *no-op* seguro.
3. **Tratamento de Leituras Atrasadas (Fecho de Período):**
   * O `servico-operacional` mantém uma tabela `periodos_fechados(periodo PRIMARY KEY)`. Quando `periodo.encerrado` é processado, o período é marcado como fechado antes do cálculo do saldo e da deteção de anomalias.
   * Qualquer `consumo.medido` ou `producao.medida` referente a um período já presente em `periodos_fechados` é gravado apenas numa tabela `leituras_atrasadas_auditoria` (para fins de auditoria) e nunca entra em recálculos retroativos do saldo já publicado.
4. **Controlo de Concorrência na Triagem IA (`prefetch_count=1`):**
   * O `servico-triagem` configura `basic_qos(prefetch_count=1)` na sua fila de `producao.anomala`, garantindo que processa rigorosamente uma anomalia de cada vez de forma sequencial para respeitar os limites de taxa (*rate limits*) das APIs gratuitas de LLM.