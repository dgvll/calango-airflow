"""Autoscaler dos workers do Celery (Calango Investimentos).

A cada AUTOSCALER_INTERVALO_S segundos:
  1. lê no banco de metadados do Airflow quantas tasks estão na fila ou executando;
  2. calcula quantos workers dão conta: ceil(carga / slots por worker), entre o
     mínimo e o máximo definidos pela diretoria;
  3. cria réplicas do serviço airflow-worker na hora, ou drena réplicas ociosas
     depois que a carga ficou baixa durante a janela de estabilização.

Nenhum trabalho se perde ao reduzir: só saem workers sem task em execução, e a
saída é um warm shutdown (o Celery termina o que estiver rodando antes de sair).
"""

import logging
import os
import signal
import sys
import time

from carga import LeitorCarga
from metricas import RegistroMetricas
from politica import Limites, PoliticaEscala, workers_necessarios
from workers import Workers, hostname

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
        self.metricas = RegistroMetricas(
            os.getenv("AUTOSCALER_PASTA_METRICAS", "/opt/airflow/logs/autoscaler")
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
        log.info("métricas de cada ciclo em logs/autoscaler/%s", self.metricas.arquivo.name)
        removidos = self.workers.limpar_parados()
        if removidos:
            log.info("réplicas paradas removidas: %s", ", ".join(removidos))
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
        drenando = self.workers.drenando()
        necessarios = workers_necessarios(carga.total, self.limites)
        alvo = self.politica.alvo(agora, carga.total, len(ativos))

        acao, observacao = "", ""
        if alvo > len(ativos):
            # Workers em drenagem ainda ocupam recursos: contam para o máximo.
            vagas = self.limites.maximo - len(ativos) - drenando
            novos = [self.workers.criar() for _ in range(min(alvo - len(ativos), vagas))]
            if novos:
                acao = f"SOBE +{len(novos)}: {', '.join(novos)}"
            if len(novos) < alvo - len(ativos):
                observacao = "aguardando drenagem para respeitar o máximo"
        elif alvo < len(ativos):
            # Só desliga workers ociosos, das réplicas mais novas para as mais antigas.
            ociosos = [c for c in reversed(ativos) if hostname(c) not in carga.ocupados]
            escolhidos = ociosos[: len(ativos) - alvo]
            for container in escolhidos:
                self.workers.drenar(container)
            if escolhidos:
                acao = f"DESCE -{len(escolhidos)}: drenando {', '.join(c.name for c in escolhidos)}"
            if len(escolhidos) < len(ativos) - alvo:
                observacao = "workers ocupados: aguardando terminarem as tasks"

        self._registrar(agora, carga, len(ativos), drenando, necessarios, alvo, acao, observacao)
        self.metricas.registrar(
            fila=carga.fila,
            executando=carga.executando,
            carga=carga.total,
            workers=len(ativos),
            drenando=drenando,
            necessarios=necessarios,
            alvo=alvo,
            acao=acao,
        )

    def _registrar(self, agora, carga, ativos, drenando, necessarios, alvo, acao, observacao) -> None:
        estado = (carga.fila, carga.executando, ativos, drenando, alvo, observacao)
        if acao or estado != self._ultimo_estado or agora - self._ultimo_log >= HEARTBEAT_S:
            log.info(
                "fila=%2d executando=%2d | workers=%d (%2d slots)%s | necessários=%d alvo=%d%s",
                carga.fila,
                carga.executando,
                ativos,
                ativos * self.limites.slots_por_worker,
                f" drenando={drenando}" if drenando else "",
                necessarios,
                alvo,
                "".join(f" | {texto}" for texto in (acao, observacao) if texto),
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
