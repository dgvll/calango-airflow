# Calango Investimentos — Airflow distribuído

Pipeline no **Apache Airflow 3.4** com **CeleryExecutor** que captura usuários, produtos e carrinhos (vendas) da API do marketplace adquirido pela Calango ([FakeStore API](https://fakestoreapi.com/docs)) e grava os dados no banco da empresa.

As três capturas rodam em paralelo, distribuídas entre os workers do Celery. A quantidade de workers evoluiu em três etapas: **3 workers fixos**, depois **workers dinâmicos** (5 → 2 sem derrubar nada) e, por fim, um **autoscaler** que mantém entre **1 e 5 workers** conforme a carga, sem perder nenhuma task.

---

## Arquitetura

```
┌───────────────────┐   tasks   ┌──────────────┐   tasks   ┌────────────────────┐  upsert  ┌──────────────┐
│ airflow-scheduler │──────────▶│    redis     │──────────▶│ airflow-worker × N │─────────▶│  calango-db  │
└─────────┬─────────┘           └──────────────┘           └──────────▲─────────┘          └──────────────┘
          │ estado                                                    │ cria / drena
┌─────────▼─────────┐        tasks queued + running        ┌──────────┴─────────┐
│     postgres      │─────────────────────────────────────▶│     autoscaler     │
│    (metadados)    │                                      └────────────────────┘
└───────────────────┘
```

O `airflow-apiserver` (UI, API REST e a Execution API que os workers usam para reportar o estado das tasks), o `airflow-dag-processor` e o `flower` completam o ambiente.

| Serviço (docker compose) | Perfil | Função |
|---|---|---|
| `postgres` | — | Banco de metadados do Airflow |
| `redis` | — | Broker do Celery: o scheduler publica as tasks e os workers consomem |
| `airflow-init` | — | Migra o banco de metadados, cria o usuário da UI e sai |
| `airflow-apiserver` | — | UI, API REST e Execution API usada pelos workers (http://localhost:8080) |
| `airflow-scheduler` | — | Agenda as runs e publica as tasks na fila |
| `airflow-dag-processor` | — | Lê e serializa os DAGs |
| `flower` | — | Monitor do Celery: workers, filas e tasks (http://localhost:5555) |
| `calango-db` | — | Banco da Calango com os dados capturados (`localhost:5433`) |
| `airflow-worker-1/2/3` | `fixos` | Etapa 1: três workers declarados um a um (`celery@worker-1` a `celery@worker-3`) |
| `airflow-worker` | `dinamicos` | Etapas 2 e 3: um serviço replicado com `--scale` |
| `autoscaler` | `autoscaling` | Etapa 3: cria e drena réplicas do `airflow-worker` conforme a carga |
| `airflow-cli` | `debug` | Testes e comandos avulsos |

O compose parte do arquivo oficial do Airflow 3.4.0 e foi enxugado para rodar com cerca de **4 GB** reservados ao Docker (ver [Decisões de projeto](#decisões-de-projeto)).

---

## O pipeline

```
                    ┌→ capturar_users    ─┐
  preparar_banco ───┼→ capturar_products ─┼──→ consolidar_cargas
                    └→ capturar_carts    ─┘
```

- **`preparar_banco`** cria os schemas e as tabelas (idempotente) e devolve o nome do schema.
- **`capturar_<entidade>`** busca a entidade na API, normaliza, simula o processamento (`tempo_processamento`, padrão 20 s), grava no banco com upsert e registra a captura em `controle.cargas` com o worker que a executou.
- **`consolidar_cargas`** junta os resumos das três capturas e registra o total no log.

| Tabela (`calango-db`) | Conteúdo |
|---|---|
| `marketplace.usuarios` | Usuários (o campo de senha da API é descartado) |
| `marketplace.produtos` | Produtos, com a avaliação em colunas |
| `marketplace.carrinhos` / `marketplace.carrinho_itens` | Vendas e os itens de cada uma |
| `controle.cargas` | Uma linha por captura: run, entidade, registros, **worker**, início e fim |

---

## Como cada requisito foi atendido

| Requisito | Implementação |
|---|---|
| Capturar `users`, `products` e `carts` | Uma task por entidade (`capturar_users`, `capturar_products`, `capturar_carts`), via `requests` em [`api.py`](dags/calango/api.py) |
| Paralelizar as capturas | As três tasks dependem só de `preparar_banco`: o CeleryExecutor entrega cada uma a um worker livre |
| Armazenar no banco | Postgres `calango-db`, schema `marketplace`, com `INSERT ... ON CONFLICT DO UPDATE` ([`banco.py`](dags/calango/banco.py)) |
| Airflow distribuído com CeleryExecutor e 3 workers fixos | Perfil `fixos`: `airflow-worker-1`, `-2` e `-3` (`make etapa1`) |
| Interromper e destruir os workers | `make etapa1-destruir` (`docker compose stop` + `rm` dos três) |
| Workers criados de forma dinâmica | Perfil `dinamicos`: um único serviço `airflow-worker` replicado com `--scale` |
| Subir com 5 workers | `make etapa2 WORKERS=5` |
| Reduzir para 2 sem derrubar os serviços | `make escalar WORKERS=2`: `--no-deps` só mexe nos workers; o warm shutdown termina as tasks em andamento |
| Capacidade acompanhando a demanda (1 a 5 workers) | Serviço `autoscaler` ([`autoscaler/`](autoscaler/)), ver [Escala automática](#escala-automática) |
| Ajuste sem perder trabalho | Só workers ociosos são removidos, sempre com warm shutdown e tolerância de 5 min |
| Simular o pico | `make pico RUNS=5 TEMPO=20`: 5 runs disparadas ao mesmo tempo pela API REST, 20 s por captura |
| TaskFlow API | `@dag` e `@task` de `airflow.sdk`; as dependências saem da passagem de valores entre as funções |
| XComs via `return`, só dados pequenos | `preparar_banco` devolve o schema; cada captura devolve um resumo (`entidade`, `registros`, `worker`, `duracao_s`); os dados vão direto para o banco |
| Agendamento | `schedule="0 6-23 * * *"`, `start_date=pendulum.datetime(2026, 11, 30, tz="America/Sao_Paulo")`, `catchup=False` |

---

## Escala automática

O `autoscaler` é um controlador que roda dentro do compose e segue a mesma ideia do **KEDA** no Helm chart oficial do Airflow para Kubernetes.

**Em que ele se baseia.** A cada 5 s ele lê no banco de metadados do Airflow quantas task instances estão na fila (`queued`) ou em execução (`running`). Esse número é a **carga**. Cada worker atende `worker_concurrency` tasks ao mesmo tempo (2 slots), então:

```
necessários = ceil(carga / slots por worker), limitado entre 1 e 5
```

**Quando aumenta.** Na hora: se a carga pede mais workers do que há, ele cria as réplicas que faltam no mesmo ciclo. A réplica nova é um clone de um worker em execução (mesma imagem, variáveis, volumes, rede e rótulos do compose), então aparece no `docker compose ps` e no Flower como as outras.

**Quando diminui.** Só depois de uma **janela de estabilização de 60 s** (a mesma ideia do HPA do Kubernetes): o alvo cai para o maior valor necessário observado nos últimos 60 s. Assim, um vale curto entre duas ondas de tasks não derruba workers que logo seriam necessários de novo.

**Sem perder trabalho.**

1. Só saem workers **ociosos**, sem nenhuma task `running` no hostname deles (o Airflow grava o hostname do worker em cada task instance).
2. A saída é um `docker stop`: o SIGTERM chega só ao processo do Celery (`DUMB_INIT_SETSID=0`), que faz o **warm shutdown**, ou seja, para de consumir a fila e termina o que estiver rodando.
3. O Docker espera até 5 min (`stop_grace_period`) antes de forçar o encerramento.
4. A drenagem roda em segundo plano, e os workers em drenagem contam para o máximo de 5.

Os parâmetros ficam no `.env`: `AUTOSCALER_MIN_WORKERS`, `AUTOSCALER_MAX_WORKERS`, `AUTOSCALER_INTERVALO_S` e `AUTOSCALER_ESTABILIZACAO_S`. Cada decisão aparece em `make logs-autoscaler`, e cada ciclo é gravado em `logs/autoscaler/metricas-<data>.csv`.

### Alternativas consideradas

| Alternativa | Por que não foi a escolhida |
|---|---|
| `celery worker --autoscale=max,min` | Escala só os processos *dentro* de um worker; a quantidade de workers (containers) continua fixa |
| KEDA ou HPA no Kubernetes | É o caminho para produção (o Helm chart oficial já traz o KEDA com essa mesma métrica), mas um cluster Kubernetes não cabe nos 4 GB da máquina de desenvolvimento |
| Escala agendada (mais workers das 20h às 23h) | Simples, mas não reage a picos fora do horário nem a dias atípicos como a Black Friday |
| Pool de containers parados (liga e desliga) | Mais simples de implementar, mas não cria nem destrói workers, e o teto fica preso ao tamanho do pool |
| Tamanho da fila no Redis como métrica | Não enxerga as tasks em execução, então a capacidade cairia no meio de um processamento longo |

---

## Estrutura do projeto

```
├── docker-compose.yaml            Airflow + Celery + bancos, com perfis por etapa
├── Dockerfile                     imagem apache/airflow:3.4.0 + requirements.txt
├── Makefile                       um comando por etapa (`make` lista todos)
├── .env.example                   UID do host, usuário da UI, concorrência e autoscaler
├── dags/
│   ├── calango_captura_fakestore.py   definição do DAG (só orquestra)
│   ├── .airflowignore             o pacote abaixo é importado, não parseado como DAG
│   └── calango/
│       ├── config.py              constantes (API, entidades, Connection, schemas)
│       ├── api.py                 cliente da API com tratamento de erros
│       ├── transformacoes.py      normalização (funções puras)
│       └── banco.py               DDL, upsert idempotente e controle de cargas
├── autoscaler/
│   ├── autoscaler.py              laço principal: lê a carga, decide e age
│   ├── politica.py                regra de escala (funções puras)
│   ├── carga.py                   leitura da carga no banco de metadados
│   ├── workers.py                 cria e drena réplicas pela API do Docker
│   └── metricas.py                CSV com as métricas de cada ciclo
├── scripts/
│   ├── disparar_execucoes.py      simula o pico (runs simultâneas pela API REST)
│   └── consultas_banco.sql        consultas do `make banco`
├── relatorio/
│   └── relatorio.pdf              relatório de execução com os prints de cada etapa
└── tests/                         DAG, normalização e política de escala
```

---

## Como executar

Pré-requisitos: Docker com Docker Compose v2 e cerca de **4 GB de memória** para o Docker. As portas 8080, 5555 e 5433 precisam estar livres.

```bash
make setup     # cria o .env com o seu UID
make build     # constrói a imagem do Airflow
```

UI do Airflow: http://localhost:8080 (usuário `airflow`, senha `airflow`). Flower: http://localhost:5555.

### Etapa 1: 3 workers fixos

```bash
make etapa1             # sobe o Airflow com worker-1, worker-2 e worker-3
make pico RUNS=1        # dispara uma run e acompanha até o fim
make etapa1-destruir    # para e remove os 3 workers
```

### Etapa 2: workers dinâmicos

```bash
make etapa2 WORKERS=5   # sobe os serviços com 5 réplicas do airflow-worker
make escalar WORKERS=2  # reduz para 2 sem derrubar os outros serviços
```

### Etapa 3: escala automática

```bash
make etapa3             # liga o autoscaler (de 1 a 5 workers)
make logs-autoscaler    # em outro terminal: acompanha as decisões
make pico               # 5 runs simultâneas com 20 s por captura
```

### Consultas e testes

```bash
make banco              # registros por tabela e capturas por worker
make status             # containers do projeto e uso de memória
make testes             # pytest no container airflow-cli
```

### Relatório

O relatório de execução está em [`relatorio/relatorio.pdf`](relatorio/relatorio.pdf). Ele traz os prints de cada etapa (terminal, Airflow e Flower) e o gráfico da capacidade acompanhando a demanda durante o pico, montado a partir das métricas do autoscaler.

### Derrubar o ambiente

```bash
make down               # derruba tudo e mantém os dados
make limpar             # derruba tudo e apaga os volumes dos bancos
```

---

## Decisões de projeto

- **Memória.** Cada worker roda com `worker_concurrency=2`, o que deixa a capacidade explícita (1 worker = 2 slots), e sem o servidor de logs nem a limpeza de bundles: os logs ficam na pasta `./logs` compartilhada e os DAGs vêm da pasta local. O triggerer ficou de fora porque o pipeline não usa tasks deferrable. Com isso, cada worker ocioso usa cerca de 300 MB, e o ambiente inteiro com 5 workers ocupados fica abaixo de 3 GB.
- **Idempotência.** Todas as tabelas de dados usam upsert pela chave primária: rodar de novo, ou várias runs ao mesmo tempo, atualiza em vez de duplicar. As linhas são gravadas em ordem de chave, para que transações simultâneas travem as linhas na mesma sequência.
- **Execuções simultâneas.** No pico, várias runs criam a estrutura ao mesmo tempo, e dois `CREATE ... IF NOT EXISTS` simultâneos podem colidir no catálogo do Postgres. Um `pg_advisory_xact_lock` serializa o DDL.
- **Rastreabilidade.** `controle.cargas` guarda em qual worker cada captura rodou, o que mostra a distribuição entre os workers (`make banco`).
- **XCom pequeno.** Só o nome do schema e os resumos das capturas trafegam entre as tasks; os dados vão direto da API para o banco.
- **Dados sensíveis.** A API devolve a senha dos usuários; esse campo é descartado na normalização.
