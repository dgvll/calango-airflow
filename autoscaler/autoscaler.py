"""Autoscaler dos workers do Celery (Calango Investimentos).

A cada AUTOSCALER_INTERVALO_S segundos:
  1. lê no banco de metadados do Airflow quantas tasks estão na fila ou executando;
  2. calcula quantos workers dão conta: ceil(carga / slots por worker), entre o
     mínimo e o máximo definidos pela diretoria;
  3. cria réplicas do serviço airflow-worker na hora, ou remove depois que a
     carga ficou baixa durante a janela de estabilização.
"""

import logging
import os
import signal
import sys
import time

from carga import LeitorCarga
from politica import Limites, PoliticaEscala, workers_necessarios
from workers import Workers

log = logging.getLogger("autoscaler")

HEARTBEAT_S = 60  # sem mudanças, registra o estado no log uma vez por minuto


def _inteiro(nome: str, padrao: int) -> int:
    return int(os.getenv(nome, padrao))


class Autoscaler:
    def __init__(self):
        self.limites = Limites(
            minimo=_inteiro("AUTOSCALER_MIN_WORKERS", 1),
            maximo=_inteiro("AUTOSCALER_MAX_WORKERS", 5),
            slots_por_worker=_inteiro("AIRFLOW__CELERY__WORKER_CONCURRENCY", 2),
        )
        self.intervalo_s = _inteiro("AUTOSCALER_INTERVALO_S", 5)
        self.estabilizacao_s = _inteiro("AUTOSCALER_ESTABILIZACAO_S", 60)
        self.politica = PoliticaEscala(self.limites, self.estabilizacao_s)
        self.leitor = LeitorCarga(os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"])
        self.workers = Workers(
            servico=os.getenv("AUTOSCALER_SERVICO", "airflow-worker"),
            tolerancia_parada_s=_inteiro("AUTOSCALER_TOLERANCIA_PARADA_S", 300),
        )
        self.rodando = True
        self._ultimo_estado = None
        self._ultimo_log = 0.0

    def executar(self) -> None:
        signal.signal(signal.SIGTERM, self._parar)
        signal.signal(signal.SIGINT, self._parar)
        log.info(
            "autoscaler iniciado | projeto=%s mínimo=%d máximo=%d slots/worker=%d "
            "intervalo=%ds estabilização=%ds",
            self.workers.projeto,
            self.limites.minimo,
            self.limites.maximo,
            self.limites.slots_por_worker,
            self.intervalo_s,
            self.estabilizacao_s,
        )
        while self.rodando:
            try:
                self.ciclo()
            except Exception:
                log.exception("erro no ciclo do autoscaler; tentando de novo no próximo")
            time.sleep(self.intervalo_s)
        log.info("autoscaler encerrado")

    def _parar(self, *_):
        self.rodando = False

    def ciclo(self) -> None:
        agora = time.monotonic()
        carga = self.leitor.ler()
        ativos = self.workers.ativos()
        necessarios = workers_necessarios(carga.total, self.limites)
        alvo = self.politica.alvo(agora, carga.total, len(ativos))

        acao = ""
        if alvo > len(ativos):
            novos = [self.workers.criar() for _ in range(alvo - len(ativos))]
            acao = f"SOBE +{len(novos)}: {', '.join(novos)}"
        elif alvo < len(ativos):
            # Remove as réplicas mais novas primeiro.
            excedentes = ativos[alvo:][::-1]
            removidos = [self.workers.remover(container) for container in excedentes]
            acao = f"DESCE -{len(removidos)}: {', '.join(removidos)}"

        self._registrar(agora, carga, len(ativos), necessarios, alvo, acao)

    def _registrar(self, agora, carga, ativos, necessarios, alvo, acao) -> None:
        estado = (carga.fila, carga.executando, ativos, alvo)
        if acao or estado != self._ultimo_estado or agora - self._ultimo_log >= HEARTBEAT_S:
            log.info(
                "fila=%2d executando=%2d | workers=%d (%2d slots) | necessários=%d alvo=%d%s",
                carga.fila,
                carga.executando,
                ativos,
                ativos * self.limites.slots_por_worker,
                necessarios,
                alvo,
                f" | {acao}" if acao else "",
            )
            self._ultimo_estado = estado
            self._ultimo_log = agora


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )
    Autoscaler().executar()


if __name__ == "__main__":
    main()
