"""Acesso ao banco da Calango (PostgreSQL) via PostgresHook."""

from datetime import datetime, timezone

from airflow.providers.postgres.hooks.postgres import PostgresHook

from calango.config import POSTGRES_CONN_ID, SCHEMA_DADOS

# Chave primária de cada tabela, usada no upsert (INSERT ... ON CONFLICT DO UPDATE).
CHAVES = {
    "usuarios": ["id"],
    "produtos": ["id"],
    "carrinhos": ["id"],
    "carrinho_itens": ["carrinho_id", "produto_id"],
}

DDL = """
CREATE SCHEMA IF NOT EXISTS {schema};

CREATE TABLE IF NOT EXISTS {schema}.usuarios (
    id            INTEGER        PRIMARY KEY,
    email         TEXT,
    username      TEXT,
    nome          TEXT,
    sobrenome     TEXT,
    telefone      TEXT,
    cidade        TEXT,
    rua           TEXT,
    numero        INTEGER,
    cep           TEXT,
    latitude      NUMERIC(9, 6),
    longitude     NUMERIC(9, 6),
    run_id        TEXT           NOT NULL,
    atualizado_em TIMESTAMPTZ    NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.produtos (
    id             INTEGER        PRIMARY KEY,
    titulo         TEXT           NOT NULL,
    preco          NUMERIC(10, 2) NOT NULL,
    descricao      TEXT,
    categoria      TEXT,
    imagem_url     TEXT,
    avaliacao_nota NUMERIC(3, 1),
    avaliacao_qtd  INTEGER,
    run_id         TEXT           NOT NULL,
    atualizado_em  TIMESTAMPTZ    NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.carrinhos (
    id            INTEGER        PRIMARY KEY,
    usuario_id    INTEGER,
    data_venda    TIMESTAMPTZ,
    run_id        TEXT           NOT NULL,
    atualizado_em TIMESTAMPTZ    NOT NULL
);

CREATE TABLE IF NOT EXISTS {schema}.carrinho_itens (
    carrinho_id   INTEGER        NOT NULL,
    produto_id    INTEGER        NOT NULL,
    quantidade    INTEGER        NOT NULL,
    run_id        TEXT           NOT NULL,
    atualizado_em TIMESTAMPTZ    NOT NULL,
    PRIMARY KEY (carrinho_id, produto_id)
);
"""


def _hook() -> PostgresHook:
    return PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)


def criar_estrutura(schema: str = SCHEMA_DADOS) -> str:
    """Cria o schema e as tabelas, se ainda não existirem (seguro rodar sempre)."""
    _hook().run(DDL.format(schema=schema))
    return schema


def gravar(tabelas: dict[str, list[dict]], run_id: str, schema: str = SCHEMA_DADOS) -> int:
    """Grava as linhas de cada tabela de forma idempotente e devolve o total.

    O INSERT ... ON CONFLICT DO UPDATE pela chave primária faz com que rodar
    de novo, ou várias runs ao mesmo tempo, atualize as linhas em vez de
    duplicá-las.
    """
    hook = _hook()
    agora = datetime.now(timezone.utc)
    total = 0
    for tabela, linhas in tabelas.items():
        if not linhas:
            continue
        colunas = list(linhas[0])
        registros = [(*(linha[coluna] for coluna in colunas), run_id, agora) for linha in linhas]
        hook.insert_rows(
            table=f"{schema}.{tabela}",
            rows=registros,
            target_fields=[*colunas, "run_id", "atualizado_em"],
            replace=True,
            replace_index=CHAVES[tabela],
        )
        total += len(registros)
    return total
