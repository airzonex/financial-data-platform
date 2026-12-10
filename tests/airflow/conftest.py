import sys
from pathlib import Path

DAGS_DIR = Path(__file__).resolve().parents[2] / "airflow" / "dags"

sys.path.insert(0, str(DAGS_DIR))