"""Cliente da API do marketplace (FakeStore API)."""

import logging

import requests

from calango.config import API_TIMEOUT_SEGUNDOS, API_URL, ENTIDADES

log = logging.getLogger(__name__)


class ErroApiMarketplace(Exception):
    """Falha ao obter dados da API do marketplace."""


def buscar_entidade(
    entidade: str, url_base: str = API_URL, timeout: int = API_TIMEOUT_SEGUNDOS
) -> list[dict]:
    """Busca todos os registros de uma entidade (users, products ou carts).

    Qualquer problema (rede, HTTP != 2xx, JSON inválido ou lista vazia) vira
    ErroApiMarketplace, para que a task falhe e o Airflow faça o retry.
    """
    if entidade not in ENTIDADES:
        raise ValueError(f"Entidade desconhecida: {entidade!r}. Use uma de {ENTIDADES}.")

    url = f"{url_base}/{entidade}"
    try:
        resposta = requests.get(
            url,
            timeout=timeout,
            headers={"Accept": "application/json", "User-Agent": "calango-airflow/1.0"},
        )
        resposta.raise_for_status()
        registros = resposta.json()
    except requests.RequestException as erro:
        log.error("Falha de comunicação com a API do marketplace (%s): %s", url, erro)
        raise ErroApiMarketplace(f"Erro ao chamar {url}: {erro}") from erro
    except ValueError as erro:
        log.error("A API do marketplace devolveu um JSON inválido (%s): %s", url, erro)
        raise ErroApiMarketplace(f"Resposta inválida de {url}") from erro

    if not isinstance(registros, list) or not registros:
        raise ErroApiMarketplace(f"A API {url} não devolveu nenhum registro")

    log.info("%d registros de %s recebidos da API", len(registros), entidade)
    return registros
