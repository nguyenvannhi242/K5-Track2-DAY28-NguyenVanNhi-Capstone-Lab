"""Airflow DAG: CDC -> Bronze (ShortCircuit) -> Silver -> Contract (no retry 422) -> Gold -> Publish."""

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
        with urllib.request.urlopen(req, timeout=120) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 422:
            # Never retry on data contract violation (HTTP 422)
            raise AirflowFailException(f"Contract violation (HTTP 422) at step {step}: {body}") from exc
        raise RuntimeError(f"Step {step} failed with HTTP {exc.code}: {body}") from exc


def _run_bronze(**context) -> bool:
    res = _call_step("bronze", context["run_id"])
    print(f"[cdc_to_bronze] result={res}")
    return bool(res.get("changed", False))


def _run_step(step: str, **context) -> dict:
    res = _call_step(step, context["run_id"])
    print(f"[{step}] result={res}")
    return res


with DAG(
    dag_id="cdc_lakehouse",
    description="CDC -> Bronze -> Silver -> ODCS Contract -> Gold -> Publish",
    start_date=datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={
        "owner": "vin-day28",
        "retries": 2,
        "retry_delay": datetime.timedelta(seconds=15),
    },
    tags=["day28", "lakehouse", "cdc"],
) as dag:
    t_bronze = ShortCircuitOperator(
        task_id="cdc_to_bronze",
        python_callable=_run_bronze,
    )
    t_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=_run_step,
        op_kwargs={"step": "silver"},
    )
    t_contract = PythonOperator(
        task_id="contract_check",
        python_callable=_run_step,
        op_kwargs={"step": "contract"},
        retries=0,
    )
    t_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=_run_step,
        op_kwargs={"step": "gold"},
    )
    t_publish = PythonOperator(
        task_id="publish",
        python_callable=_run_step,
        op_kwargs={"step": "publish"},
    )

    t_bronze >> t_silver >> t_contract >> t_gold >> t_publish
