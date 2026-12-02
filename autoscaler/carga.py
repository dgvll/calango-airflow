"""Leitura da carga no banco de metadados do Airflow."""

from dataclasses import dataclass, field

import psycopg

CONSULTA_CARGA = """
SELECT count(*) FILTER (WHERE state = 'queued')  AS fila,
       count(*) FILTER (WHERE state = 'running') AS executando
FROM task_instance
WHERE state IN ('queued', 'running')
"""

# Hostname dos workers com alguma task em execução (o Airflow grava o
# hostname do worker na task instance quando ela começa a rodar).
CONSULTA_OCUPADOS = """
SELECT DISTINCT hostname
FROM task_instance
WHERE state = 'running' AND coalesce(hostname, '') <> ''
"""


@dataclass(frozen=True)
class Carga:
    fila: int
    executando: int
    ocupados: frozenset[str] = field(default_factory=frozenset)

    @property
    def total(self) -> int:
        return self.fila + self.executando


class LeitorCarga:
    """Consulta o banco de metadados com uma conexão reaproveitada entre leituras."""

    def __init__(self, url_sqlalchemy: str):
        # O Airflow usa o formato do SQLAlchemy (postgresql+psycopg://...).
        self.url = url_sqlalchemy.replace("+psycopg2", "").replace("+psycopg", "")
        self._conexao = None

    def ler(self) -> Carga:
        try:
            return self._ler()
        except psycopg.OperationalError:
            # Conexão caiu (ex.: Postgres reiniciou): reconecta e tenta mais uma vez.
            self._conexao = None
            return self._ler()

    def _ler(self) -> Carga:
        if self._conexao is None or self._conexao.closed:
            self._conexao = psycopg.connect(self.url, autocommit=True, connect_timeout=5)
        with self._conexao.cursor() as cursor:
            cursor.execute(CONSULTA_CARGA)
            fila, executando = cursor.fetchone()
            cursor.execute(CONSULTA_OCUPADOS)
            ocupados = frozenset(linha[0] for linha in cursor.fetchall())
        return Carga(fila=fila, executando=executando, ocupados=ocupados)
