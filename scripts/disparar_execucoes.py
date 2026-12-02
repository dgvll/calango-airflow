#!/usr/bin/env python3
"""Simula um pico de vendas: dispara várias execuções do DAG ao mesmo tempo.

Usa a API REST do Airflow 3 (v2) com token JWT e só a biblioteca padrão:

    python3 scripts/disparar_execucoes.py --execucoes 5 --tempo 20

Depois de disparar, acompanha as runs até o fim e mostra o estado de cada
task (use --sem-acompanhar para só disparar).
"""

import argparse
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from collections import Counter
from datetime import datetime

DAG_ID = "calango_captura_fakestore"
ESTADOS_FINAIS = {"success", "failed"}


def agora() -> str:
    return datetime.now().strftime("%H:%M:%S")


class ApiAirflow:
    """Cliente mínimo da API REST v2 do Airflow."""

    def __init__(self, url: str, usuario: str, senha: str):
        self.url = url.rstrip("/")
        self.token = None
        resposta = self._requisitar("POST", "/auth/token", {"username": usuario, "password": senha})
        self.token = resposta["access_token"]

    def _requisitar(self, metodo: str, caminho: str, corpo: dict | None = None):
        dados = json.dumps(corpo).encode() if corpo is not None else None
        requisicao = urllib.request.Request(self.url + caminho, data=dados, method=metodo)
        requisicao.add_header("Content-Type", "application/json")
        if self.token:
            requisicao.add_header("Authorization", f"Bearer {self.token}")
        try:
            with urllib.request.urlopen(requisicao, timeout=30) as resposta:
                conteudo = resposta.read()
        except urllib.error.HTTPError as erro:
            detalhe = erro.read().decode(errors="replace")[:300]
            raise RuntimeError(f"HTTP {erro.code} em {metodo} {caminho}: {detalhe}") from None
        except urllib.error.URLError as erro:
            raise RuntimeError(f"Airflow inacessível em {self.url}: {erro.reason}") from None
        return json.loads(conteudo) if conteudo else None

    def despausar(self, dag_id: str) -> None:
        self._requisitar("PATCH", f"/api/v2/dags/{dag_id}", {"is_paused": False})

    def disparar(self, dag_id: str, run_id: str, conf: dict) -> None:
        corpo = {"dag_run_id": run_id, "logical_date": None, "conf": conf, "note": "Pico simulado"}
        self._requisitar("POST", f"/api/v2/dags/{dag_id}/dagRuns", corpo)

    def run(self, dag_id: str, run_id: str) -> dict:
        return self._requisitar("GET", f"/api/v2/dags/{dag_id}/dagRuns/{run_id}")

    def tasks(self, dag_id: str, run_id: str) -> list[dict]:
        caminho = f"/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances"
        return self._requisitar("GET", caminho)["task_instances"]


def disparar_juntas(api: ApiAirflow, run_ids: list[str], conf: dict) -> list[str]:
    """Dispara todas as runs ao mesmo tempo (uma thread por run, largada única)."""
    largada = threading.Barrier(len(run_ids))
    erros = []

    def disparar(run_id: str) -> None:
        largada.wait()
        try:
            api.disparar(DAG_ID, run_id, conf)
            print(f"{agora()}  run disparada: {run_id}", flush=True)
        except RuntimeError as erro:
            erros.append(f"{run_id}: {erro}")

    threads = [threading.Thread(target=disparar, args=(run_id,)) for run_id in run_ids]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return erros


def acompanhar(api: ApiAirflow, run_ids: list[str], intervalo: float) -> bool:
    """Mostra o andamento até todas as runs terminarem. Devolve True se nenhuma falhou."""
    ultimo = None
    while True:
        estados = {run_id: api.run(DAG_ID, run_id)["state"] for run_id in run_ids}
        contagem = Counter(estados.values())
        resumo = "  ".join(f"{estado}={qtd}" for estado, qtd in sorted(contagem.items()))
        if resumo != ultimo:
            print(f"{agora()}  runs: {resumo}", flush=True)
            ultimo = resumo
        if set(estados.values()) <= ESTADOS_FINAIS:
            break
        time.sleep(intervalo)

    print()
    print(f"{'run_id':32} {'estado':8} {'duração':>8}  tasks")
    tasks_por_estado = Counter()
    for run_id in run_ids:
        run = api.run(DAG_ID, run_id)
        inicio = datetime.fromisoformat(run["start_date"])
        fim = datetime.fromisoformat(run["end_date"])
        estados_tasks = Counter(task["state"] for task in api.tasks(DAG_ID, run_id))
        tasks_por_estado.update(estados_tasks)
        detalhe = ", ".join(f"{estado}={qtd}" for estado, qtd in sorted(estados_tasks.items()))
        print(f"{run_id:32} {run['state']:8} {(fim - inicio).total_seconds():7.0f}s  {detalhe}")

    print()
    total = ", ".join(f"{estado}={qtd}" for estado, qtd in sorted(tasks_por_estado.items()))
    print(f"Tasks de todas as runs: {total}")
    return all(estado == "success" for estado in tasks_por_estado.elements())


def main() -> int:
    parser = argparse.ArgumentParser(description="Dispara execuções simultâneas do DAG.")
    parser.add_argument("--execucoes", type=int, default=5, help="quantas runs disparar (padrão 5)")
    parser.add_argument("--tempo", type=int, default=20, help="segundos de processamento por captura")
    parser.add_argument("--url", default=os.getenv("AIRFLOW_URL", "http://localhost:8080"))
    parser.add_argument("--usuario", default=os.getenv("AIRFLOW_USUARIO", "airflow"))
    parser.add_argument("--senha", default=os.getenv("AIRFLOW_SENHA", "airflow"))
    parser.add_argument("--intervalo", type=float, default=5, help="segundos entre as consultas")
    parser.add_argument("--sem-acompanhar", action="store_true", help="só dispara, não espera")
    args = parser.parse_args()

    try:
        api = ApiAirflow(args.url, args.usuario, args.senha)
        api.despausar(DAG_ID)
    except RuntimeError as erro:
        print(f"Erro: {erro}", file=sys.stderr)
        return 1

    prefixo = datetime.now().strftime("pico_%Y%m%dT%H%M%S")
    run_ids = [f"{prefixo}_{numero}" for numero in range(1, args.execucoes + 1)]
    print(f"{agora()}  disparando {len(run_ids)} runs de {DAG_ID} ao mesmo tempo "
          f"(tempo_processamento={args.tempo}s por captura)")
    erros = disparar_juntas(api, run_ids, {"tempo_processamento": args.tempo})
    for erro in erros:
        print(f"Erro ao disparar {erro}", file=sys.stderr)
    if erros or args.sem_acompanhar:
        return 1 if erros else 0

    print()
    return 0 if acompanhar(api, run_ids, args.intervalo) else 1


if __name__ == "__main__":
    sys.exit(main())
