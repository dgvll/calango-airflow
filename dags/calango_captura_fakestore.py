"""
### Captura do marketplace — Calango Investimentos

Captura usuários, produtos e carrinhos (vendas) da API do marketplace adquirido
pela Calango (representada pela FakeStore API) e grava os dados no banco da
empresa.

As três capturas rodam **em paralelo**: o CeleryExecutor entrega cada task a
um worker livre. Entre as tasks trafegam só resumos pequenos (XCom); os dados
vão direto da API para o banco.
"""

import logging
import socket
import time
from datetime import datetime, timedelta, timezone

import pendulum
from airflow.sdk import Param, dag, task

from calango import banco, transformacoes
from calango.api import buscar_entidade
from calango.config import ENTIDADES, TEMPO_PROCESSAMENTO_PADRAO, TIMEZONE

log = logging.getLogger(__name__)


@dag(
    dag_id="calango_captura_fakestore",
    description="Captura paralela de usuários, produtos e carrinhos do marketplace",
    # De hora em hora, das 06h às 23h no horário de Brasília.
    schedule="0 6-23 * * *",
    start_date=pendulum.datetime(2026, 11, 30, tz=TIMEZONE),
    catchup=False,
    default_args={
        "owner": "time-dados",
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
    },
    params={
        "tempo_processamento": Param(
            TEMPO_PROCESSAMENTO_PADRAO,
            type="integer",
            minimum=0,
            maximum=600,
            description="Segundos de processamento simulado em cada captura.",
        ),
    },
    tags=["calango", "marketplace", "celery"],
    doc_md=__doc__,
)
def calango_captura_fakestore():
    @task
    def preparar_banco() -> str:
        """Cria o schema e as tabelas de destino (idempotente) e devolve o schema."""
        return banco.criar_estrutura()

    @task(
        retries=3,
        retry_delay=timedelta(seconds=15),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=2),
    )
    def capturar(entidade: str, schema: str, params=None, ti=None, run_id=None) -> dict:
        """Busca uma entidade na API, normaliza e grava no banco.

        Registra a captura em controle.cargas (com o worker que a executou) e
        devolve só um resumo pequeno, que vira XCom automaticamente.
        """
        worker = socket.gethostname()
        inicio = datetime.now(timezone.utc)
        log.info("Capturando %s no worker %s", entidade, worker)

        registros = buscar_entidade(entidade)
        tabelas = transformacoes.normalizar(entidade, registros)

        segundos = int(params["tempo_processamento"])
        if segundos:
            log.info("Simulando %d s de processamento de %s", segundos, entidade)
            time.sleep(segundos)

        linhas = banco.gravar(tabelas, run_id, schema=schema)

        fim = datetime.now(timezone.utc)
        banco.registrar_carga(
            {
                "dag_id": ti.dag_id,
                "run_id": run_id,
                "task_id": ti.task_id,
                "tentativa": ti.try_number,
                "entidade": entidade,
                "registros": len(registros),
                "worker": worker,
                "inicio": inicio,
                "fim": fim,
            }
        )
        resumo = {
            "entidade": entidade,
            "registros": len(registros),
            "linhas_gravadas": linhas,
            "worker": worker,
            "duracao_s": round((fim - inicio).total_seconds(), 1),
        }
        log.info("Captura de %s concluída: %s", entidade, resumo)
        return resumo

    @task
    def consolidar_cargas(resumos: list[dict]) -> dict:
        """Fan-in: junta os resumos das capturas e registra no log."""
        for resumo in resumos:
            log.info(
                "%-9s %4d registros %4d linhas  worker=%s  %.1fs",
                resumo["entidade"],
                resumo["registros"],
                resumo["linhas_gravadas"],
                resumo["worker"],
                resumo["duracao_s"],
            )
        workers = sorted({resumo["worker"] for resumo in resumos})
        total = sum(resumo["registros"] for resumo in resumos)
        log.info("Total: %d registros, capturados por %d worker(s): %s", total, len(workers), workers)
        return {"registros": total, "workers": workers}

    # As dependências saem da passagem de valores entre as funções:
    # preparar_banco -> 3 capturas em paralelo -> consolidar_cargas.
    schema = preparar_banco()
    resumos = [
        capturar.override(task_id=f"capturar_{entidade}")(entidade=entidade, schema=schema)
        for entidade in ENTIDADES
    ]
    consolidar_cargas(resumos)


calango_captura_fakestore()
