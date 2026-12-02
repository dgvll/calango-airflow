# Atalhos para cada etapa da atividade. `make` (ou `make ajuda`) lista os comandos.

COMPOSE := docker compose
PROJETO := calango-airflow
TODOS_OS_PERFIS := --profile fixos --profile dinamicos --profile autoscaling --profile debug
WORKERS ?= 5
RUNS ?= 5
TEMPO ?= 20

.DEFAULT_GOAL := ajuda
.PHONY: ajuda setup build etapa1 etapa1-destruir etapa2 escalar etapa3 logs-autoscaler pico status banco testes down limpar

ajuda: ## Lista os comandos disponíveis
	@grep -E '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  make %-18s %s\n", $$1, $$2}'

setup: ## Cria o .env (com o UID do seu usuário) e a pasta de logs
	@test -f .env || cp .env.example .env
	@sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$$(id -u)/" .env
	@mkdir -p logs
	@echo ".env pronto (AIRFLOW_UID=$$(id -u))"

build: ## Constrói a imagem do Airflow com as dependências do projeto
	$(COMPOSE) build airflow-init

etapa1: ## Etapa 1: sobe o Airflow com 3 workers fixos
	$(COMPOSE) --profile fixos up -d --wait

etapa1-destruir: ## Etapa 1: para e remove os 3 workers fixos
	$(COMPOSE) --profile fixos stop airflow-worker-1 airflow-worker-2 airflow-worker-3
	$(COMPOSE) --profile fixos rm -f airflow-worker-1 airflow-worker-2 airflow-worker-3

etapa2: ## Etapa 2: sobe os serviços com WORKERS workers dinâmicos (padrão 5)
	$(COMPOSE) --profile dinamicos up -d --wait --scale airflow-worker=$(WORKERS)

escalar: ## Etapa 2: muda para WORKERS workers sem derrubar os outros serviços
	$(COMPOSE) --profile dinamicos up -d --wait --no-deps --scale airflow-worker=$(WORKERS) airflow-worker

etapa3: ## Etapa 3: liga o autoscaler (de 1 a 5 workers conforme a carga)
	$(COMPOSE) --profile dinamicos --profile autoscaling up -d --no-deps autoscaler

logs-autoscaler: ## Acompanha as decisões do autoscaler (Ctrl+C para sair)
	$(COMPOSE) --profile autoscaling logs -f --no-log-prefix autoscaler

pico: ## Dispara RUNS execuções simultâneas do DAG, com TEMPO s por captura
	python3 scripts/disparar_execucoes.py --execucoes $(RUNS) --tempo $(TEMPO)

status: ## Containers do projeto e uso de memória
	@docker ps -a --filter label=com.docker.compose.project=$(PROJETO) --format 'table {{.Names}}\t{{.Status}}'
	@echo
	@docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}' \
		$$(docker ps -q --filter label=com.docker.compose.project=$(PROJETO))

banco: ## Consultas no banco da Calango (registros por tabela)
	$(COMPOSE) exec -T calango-db psql -U calango -d calango < scripts/consultas_banco.sql

testes: ## Roda os testes (pytest) no container airflow-cli
	$(COMPOSE) run --rm airflow-cli python -m pytest

down: ## Derruba todos os serviços (os dados ficam nos volumes)
	$(COMPOSE) $(TODOS_OS_PERFIS) down --remove-orphans

limpar: ## Derruba tudo e apaga os volumes (bancos zerados)
	$(COMPOSE) $(TODOS_OS_PERFIS) down -v --remove-orphans
