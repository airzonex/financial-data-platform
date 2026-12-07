import importlib.util
from pathlib import Path
from typing import Protocol, cast

from airflow.sdk import DAG

DAG_FILE = (
    Path(__file__).resolve().parents[2]
    / 'airflow'
    / 'dags'
    / 'financial_data_ssh_dag.py'
)


class DagModule(Protocol):
    dag: DAG


def load_dag() -> DAG:
    spec = importlib.util.spec_from_file_location(
        DAG_FILE.stem,
        DAG_FILE,
    )

    if spec is None or spec.loader is None:
        raise ImportError(f"Could not load DAG from {DAG_FILE}")

    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    return cast(DagModule, module).dag