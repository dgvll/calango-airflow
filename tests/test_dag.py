"""Testes de integridade do DAG: carrega sem erros e segue os requisitos."""

import pendulum
import pytest

from conftest import DAGS_DIR

try:
    from airflow.dag_processing.dagbag import DagBag
except ImportError:  # versões anteriores do Airflow
    from airflow.models.dagbag import DagBag

DAG_ID = "calango_captura_fakestore"
CAPTURAS = {"capturar_users", "capturar_products", "capturar_carts"}


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_DIR))


@pytest.fixture(scope="module")
def dag(dagbag):
    # Lê direto do que foi parseado, sem consultar o banco de metadados.
    return dagbag.dags[DAG_ID]


def test_dags_carregam_sem_erros(dagbag):
    assert dagbag.import_errors == {}
    assert DAG_ID in dagbag.dag_ids


def test_agendamento_ancorado_em_sao_paulo(dag):
    assert dag.timetable.expression == "0 6-23 * * *"
    assert str(dag.timetable.timezone) == "America/Sao_Paulo"
    assert dag.timezone.name == "America/Sao_Paulo"
    assert dag.start_date == pendulum.datetime(2026, 11, 30, tz="America/Sao_Paulo")
    assert dag.catchup is False


def test_tres_capturas_em_paralelo_entre_preparo_e_consolidacao(dag):
    assert dag.get_task("preparar_banco").downstream_task_ids == CAPTURAS
    for task_id in CAPTURAS:
        captura = dag.get_task(task_id)
        assert captura.upstream_task_ids == {"preparar_banco"}
        assert captura.downstream_task_ids == {"consolidar_cargas"}


def test_tempo_de_processamento_simulado_e_parametrizavel(dag):
    assert dag.params["tempo_processamento"] == 20


def test_capturas_resilientes_a_falhas_da_api(dag):
    for task_id in CAPTURAS:
        captura = dag.get_task(task_id)
        assert captura.retries >= 3
        assert captura.retry_exponential_backoff
