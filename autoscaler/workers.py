"""Criação e remoção das réplicas de worker pela API do Docker."""

import logging
import socket
import threading
import time

import docker

log = logging.getLogger("autoscaler")

ROTULO_PROJETO = "com.docker.compose.project"
ROTULO_SERVICO = "com.docker.compose.service"
ROTULO_NUMERO = "com.docker.compose.container-number"


def numero(container) -> int:
    """Número da réplica no compose (o 3 de calango-airflow-airflow-worker-3)."""
    return int(container.labels.get(ROTULO_NUMERO, 0))


def hostname(container) -> str:
    """Hostname do container: é o que o Airflow grava nas tasks que ele executa."""
    return container.attrs["Config"]["Hostname"]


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
        self._drenando: set[str] = set()
        self._trava = threading.Lock()

    def _filtro(self) -> dict:
        return {"label": [f"{ROTULO_PROJETO}={self.projeto}", f"{ROTULO_SERVICO}={self.servico}"]}

    def ativos(self) -> list:
        """Réplicas em execução e fora de drenagem, da mais antiga para a mais nova."""
        with self._trava:
            drenando = set(self._drenando)
        containers = self.cliente.containers.list(filters=self._filtro())
        return sorted((c for c in containers if c.id not in drenando), key=numero)

    def drenando(self) -> int:
        """Quantas réplicas estão terminando as tasks antes de sair."""
        with self._trava:
            return len(self._drenando)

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

    def drenar(self, container) -> None:
        """Desliga a réplica sem perder trabalho, em segundo plano.

        O `docker stop` manda SIGTERM: o Celery faz o warm shutdown (para de
        consumir a fila e termina as tasks em andamento) e só então o container
        sai. A tolerância cobre tasks longas; o container é removido depois de
        parado. Rodar numa thread mantém o ciclo do autoscaler respondendo.
        """
        with self._trava:
            self._drenando.add(container.id)
        threading.Thread(target=self._parar_e_remover, args=(container,), daemon=True).start()

    def _parar_e_remover(self, container) -> None:
        inicio = time.monotonic()
        try:
            container.stop(timeout=self.tolerancia_parada_s)
            container.remove()
            log.info("%s drenado e removido em %.0f s", container.name, time.monotonic() - inicio)
        except docker.errors.APIError as erro:
            log.warning("não foi possível remover %s: %s", container.name, erro)
        finally:
            with self._trava:
                self._drenando.discard(container.id)

    def limpar_parados(self) -> list[str]:
        """Remove réplicas paradas, por exemplo de uma drenagem interrompida."""
        filtro = {**self._filtro(), "status": ["created", "exited", "dead"]}
        parados = self.cliente.containers.list(all=True, filters=filtro)
        for container in parados:
            container.remove()
        return [container.name for container in parados]

    def _proximo_numero(self) -> int:
        usados = {numero(c) for c in self.cliente.containers.list(all=True, filters=self._filtro())}
        candidato = 1
        while candidato in usados:
            candidato += 1
        return candidato
