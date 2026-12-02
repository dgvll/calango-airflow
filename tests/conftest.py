import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]

# Permite importar o pacote `calango` como o Airflow faz (pasta dags no sys.path)
# e os módulos do autoscaler, que rodam como scripts soltos no container dele.
DAGS_DIR = RAIZ / "dags"
AUTOSCALER_DIR = RAIZ / "autoscaler"
sys.path.insert(0, str(DAGS_DIR))
sys.path.insert(0, str(AUTOSCALER_DIR))
