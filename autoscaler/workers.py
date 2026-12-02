"""Criação e remoção das réplicas de worker pela API do Docker."""

import socket

import docker

ROTULO_PROJETO = "com.docker.compose.project"
ROTULO_SERVICO = "com.docker.compose.service"
ROTULO_NUMERO = "com.docker.compose.container-number"


def numero(container) -> int:
    """Número da réplica no compose (o 3 de calango-airflow-airflow-worker-3)."""
    return int(container.labels.get(ROTULO_NUMERO, 0))


class Workers:
    """Réplicas do serviço de worker do docker compose."""

    def __init__(self, servico: str, tolerancia_parada_s: int, cliente=None):
        self.cliente = cliente or docker.from_env()
        self.servico = servico
        self.tolerancia_parada_s = tolerancia_parada_s
        # O autoscaler roda no mesmo projeto do compose: descobre o nome pelo
        # próprio container (o hostname de um container é o ID dele).
        eu = self.cliente.containers.get(socket.gethostname())
        self.projeto = eu.labels[ROTULO_PROJETO]

    def _filtro(self) -> dict:
        return {"label": [f"{ROTULO_PROJETO}={self.projeto}", f"{ROTULO_SERVICO}={self.servico}"]}

    def ativos(self) -> list:
        """Réplicas em execução, da mais antiga (menor número) para a mais nova."""
        return sorted(self.cliente.containers.list(filters=self._filtro()), key=numero)

    def criar(self) -> str:
        """Cria uma réplica nova copiando a configuração de uma réplica existente.

        Clonar um worker em execução garante a mesma imagem, variáveis, volumes,
        rede, healthcheck e tempo de parada; os rótulos do compose fazem a
        réplica nova aparecer no `docker compose ps` como as outras.
        """
        ativos = self.ativos()
        if not ativos:
            raise RuntimeError(
                "nenhum worker em execução para servir de modelo; "
                "suba o serviço com `docker compose --profile dinamicos up -d`"
            )
        modelo = self.cliente.api.inspect_container(ativos[0].id)
        proximo = self._proximo_numero()
        nome = f"{self.projeto}-{self.servico}-{proximo}"

        config = dict(modelo["Config"])
        # Sem hostname fixo: cada réplica usa o próprio ID (celery@<id> no Flower).
        config.pop("Hostname", None)
        config.pop("Domainname", None)
        config["Labels"] = {**config["Labels"], ROTULO_NUMERO: str(proximo)}
        config["HostConfig"] = modelo["HostConfig"]
        rede = modelo["HostConfig"]["NetworkMode"]
        config["NetworkingConfig"] = {"EndpointsConfig": {rede: {"Aliases": [self.servico, nome]}}}

        criado = self.cliente.api.create_container_from_config(config, name=nome)
        self.cliente.api.start(criado["Id"])
        return nome

    def remover(self, container) -> str:
        """Para (SIGTERM, com tolerância) e remove a réplica."""
        container.stop(timeout=self.tolerancia_parada_s)
        container.remove()
        return container.name

    def _proximo_numero(self) -> int:
        usados = {numero(c) for c in self.cliente.containers.list(all=True, filters=self._filtro())}
        candidato = 1
        while candidato in usados:
            candidato += 1
        return candidato
