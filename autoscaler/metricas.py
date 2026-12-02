"""Registro das métricas do autoscaler em CSV (um arquivo por execução)."""

import csv
from datetime import datetime
from pathlib import Path

CAMPOS = ["instante", "fila", "executando", "carga", "workers", "drenando", "necessarios", "alvo", "acao"]


class RegistroMetricas:
    """Grava uma linha por ciclo; o CSV alimenta o gráfico do relatório."""

    def __init__(self, pasta: str):
        destino = Path(pasta)
        destino.mkdir(parents=True, exist_ok=True)
        self.arquivo = destino / f"metricas-{datetime.now():%Y%m%d-%H%M%S}.csv"
        with self.arquivo.open("w", newline="") as saida:
            csv.writer(saida).writerow(CAMPOS)

    def registrar(self, **valores) -> None:
        linha = {"instante": datetime.now().isoformat(timespec="seconds"), **valores}
        with self.arquivo.open("a", newline="") as saida:
            csv.DictWriter(saida, fieldnames=CAMPOS).writerow(linha)
