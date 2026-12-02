"""Constantes do pipeline, centralizadas para facilitar a manutenção."""

import os

TIMEZONE = "America/Sao_Paulo"

# API do marketplace (representada pela FakeStore API). Pode ser sobrescrita
# por variável de ambiente, por exemplo para apontar para um mock em testes.
API_URL = os.getenv("CALANGO_API_URL", "https://fakestoreapi.com").rstrip("/")
API_TIMEOUT_SEGUNDOS = 30

# Entidades capturadas: cada uma vira uma task própria, executada em paralelo.
ENTIDADES = ("users", "products", "carts")

# Segundos de processamento simulado em cada captura (param do DAG). Representa
# o trabalho pesado de uma captura real e permite simular picos de carga.
TEMPO_PROCESSAMENTO_PADRAO = 20

# Banco da Calango: Connection definida no docker-compose (AIRFLOW_CONN_CALANGO_DB).
POSTGRES_CONN_ID = "calango_db"
SCHEMA_DADOS = "marketplace"
SCHEMA_CONTROLE = "controle"
