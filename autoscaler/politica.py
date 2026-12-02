"""Política de escala dos workers (funções puras, fáceis de testar).

A carga é o número de task instances na fila (queued) ou em execução
(running) no Airflow, a mesma métrica que o KEDA usa no Helm chart oficial do
Airflow. Cada worker atende `slots_por_worker` tasks ao mesmo tempo
(o worker_concurrency do Celery).
"""

import math
from collections import deque
from dataclasses import dataclass


@dataclass(frozen=True)
class Limites:
    minimo: int = 1
    maximo: int = 5
    slots_por_worker: int = 2

    def __post_init__(self):
        if not 0 <= self.minimo <= self.maximo:
            raise ValueError(f"Limites inválidos: mínimo={self.minimo}, máximo={self.maximo}")
        if self.slots_por_worker < 1:
            raise ValueError("Cada worker precisa de pelo menos 1 slot")


def workers_necessarios(carga: int, limites: Limites) -> int:
    """Workers que dão conta da carga, respeitando o mínimo e o máximo."""
    necessarios = math.ceil(max(carga, 0) / limites.slots_por_worker)
    return min(max(necessarios, limites.minimo), limites.maximo)


class PoliticaEscala:
    """Decide o alvo de workers a cada leitura da carga.

    - Para subir, reage na hora: se a carga pede mais workers, o alvo sobe já.
    - Para descer, usa uma janela de estabilização (a mesma ideia do HPA do
      Kubernetes): o alvo só cai para o MAIOR valor necessário nos últimos
      `estabilizacao_s` segundos. Um vale curto entre duas ondas de tasks não
      derruba workers que logo seriam necessários de novo.
    """

    def __init__(self, limites: Limites, estabilizacao_s: float):
        self.limites = limites
        self.estabilizacao_s = estabilizacao_s
        self._historico: deque[tuple[float, int]] = deque()
        self._inicio: float | None = None

    def alvo(self, agora: float, carga: int, atuais: int) -> int:
        necessarios = workers_necessarios(carga, self.limites)
        if self._inicio is None:
            self._inicio = agora
        self._historico.append((agora, necessarios))
        while self._historico[0][0] < agora - self.estabilizacao_s:
            self._historico.popleft()

        if necessarios >= atuais:
            return necessarios
        if agora - self._inicio < self.estabilizacao_s:
            # Acabou de começar a observar: ainda não dá para afirmar que a carga caiu.
            return atuais
        return min(atuais, max(valor for _, valor in self._historico))
