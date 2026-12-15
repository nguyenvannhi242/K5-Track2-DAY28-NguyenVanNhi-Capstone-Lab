"""Airflow DAG: Policy Documents JSON -> Bronze -> Silver -> Contract -> Embed -> Qdrant `docs`."""

from __future__ import annotations

import datetime
import json
import os
import urllib.error
import urllib.request

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8000")
PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]


def _call_step(step: str, run_id: str) -> dict:
    url = f"{PIPELINE_URL}/steps/{step}"
    payload = json.dumps({"airflow_run_id": run_id}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        headers={
            "Authorization": f"Bearer {PIPELINE_TOKEN}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=180) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 422:
            raise AirflowFailException(f"Docs contract violation (HTTP 422) at {step}: {body}") from exc
        raise RuntimeError(f"Step {step} failed with HTTP {exc.code}: {body}") from exc


def _run_docs_bronze(**context) -> bool:
    res = _call_step("docs_bronze", context["run_id"])
    print(f"[docs_bronze] result={res}")
    return bool(res.get("changed", False))


def _run_step(step: str, **context) -> dict:
    res = _call_step(step, context["run_id"])
    print(f"[{step}] result={res}")
    return res


with DAG(
    dag_id="documents_qdrant",
    description="Policy JSON -> Bronze -> Silver -> Contract -> Embed (LiteLLM) -> Qdrant docs",
    start_date=datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={
        "owner": "vin-day28",
        "retries": 2,
        "retry_delay": datetime.timedelta(seconds=20),
    },
    tags=["day28", "documents", "qdrant"],
) as dag:
    t_bronze = ShortCircuitOperator(
        task_id="docs_bronze",
        python_callable=_run_docs_bronze,
    )
    t_silver = PythonOperator(
        task_id="docs_silver",
        python_callable=_run_step,
        op_kwargs={"step": "docs_silver"},
    )
    t_contract = PythonOperator(
        task_id="docs_contract",
        python_callable=_run_step,
        op_kwargs={"step": "docs_contract"},
        retries=0,
    )
    t_embed = PythonOperator(
        task_id="docs_embed",
        python_callable=_run_step,
        op_kwargs={"step": "docs_embed"},
    )

    t_bronze >> t_silver >> t_contract >> t_embed
