#!/usr/bin/env python3
"""Wait for all active services to become ready and idempotently provision buckets & LiteLLM virtual keys."""

from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load_env(path: Path) -> dict[str, str]:
    result: dict[str, str] = {}
    if not path.exists():
        return result
    for raw in path.read_text(encoding="utf-8").splitlines():
        s = raw.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        result[k.strip()] = v.strip()
    return result


def wait_http(name: str, url: str, headers: dict[str, str] | None = None, timeout: int = 180) -> None:
    deadline = time.time() + timeout
    last_err = ""
    while time.time() < deadline:
        try:
            req = urllib.request.Request(url, headers=headers or {})
            with urllib.request.urlopen(req, timeout=5) as resp:
                if 200 <= resp.status < 300:
                    print(f"[ready] {name} OK ({url})")
                    return
        except Exception as exc:
            last_err = str(exc)
        time.sleep(2)
    raise RuntimeError(f"[ready] Timeout waiting for {name} ({url}): {last_err}")


def wait_pg(timeout: int = 120) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        proc = subprocess.run(
            ["docker", "exec", "vin-day28-postgres", "pg_isready", "-U", "postgres", "-d", "capstone"],
            capture_output=True,
            text=True,
        )
        if proc.returncode == 0:
            print("[ready] postgres OK")
            return
        time.sleep(2)
    raise RuntimeError("[ready] Timeout waiting for postgres")


def ensure_minio_buckets(env: dict[str, str]) -> None:
    user = env.get("MINIO_ROOT_USER", "minioadmin")
    pwd = env["MINIO_ROOT_PASSWORD"]
    cmd = (
        f"mc alias set local http://127.0.0.1:9000 '{user}' '{pwd}' >/dev/null && "
        "mc mb --ignore-existing local/lake local/artifacts local/langfuse >/dev/null && "
        "mc ls local"
    )
    proc = subprocess.run(
        ["docker", "exec", "vin-day28-minio", "sh", "-c", cmd],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"[ready] Failed ensuring MinIO buckets: {proc.stderr}")
    print("[ready] MinIO buckets ensured: lake, artifacts, langfuse")


def ensure_litellm_virtual_keys(env: dict[str, str]) -> None:
    master_key = env["LITELLM_MASTER_KEY"]
    base = "http://127.0.0.1:28108"
    headers = {
        "Authorization": f"Bearer {master_key}",
        "Content-Type": "application/json",
    }
    specs = [
        ("agent-api", env["LITELLM_AGENT_KEY"], 1.0, ["llm", "embed"]),
        ("research-agent", env["LITELLM_RESEARCH_KEY"], 0.5, ["llm", "embed"]),
        ("pipeline", env["LITELLM_PIPELINE_KEY"], 0.2, ["embed"]),
        ("mcp-knowledge", env["LITELLM_KNOWLEDGE_KEY"], 0.2, ["embed"]),
    ]

    for alias, key_val, budget, models in specs:
        # Check if key already exists
        info_url = f"{base}/key/info?key={key_val}"
        exists = False
        try:
            req = urllib.request.Request(info_url, headers={"Authorization": f"Bearer {master_key}"})
            with urllib.request.urlopen(req, timeout=10) as resp:
                if resp.status == 200:
                    exists = True
        except urllib.error.HTTPError as e:
            if e.code not in (400, 404):
                raise
        if exists:
            print(f"[ready] LiteLLM virtual key '{alias}' already exists")
            continue

        payload = json.dumps(
            {
                "key": key_val,
                "key_alias": alias,
                "max_budget": budget,
                "models": models,
                "metadata": {"service": alias, "project": "vin-day28"},
            }
        ).encode("utf-8")
        req = urllib.request.Request(f"{base}/key/generate", data=payload, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                if 200 <= resp.status < 300:
                    print(f"[ready] LiteLLM virtual key '{alias}' created (budget=${budget})")
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", errors="ignore")
            if "already exists" in body.lower() or "duplicate" in body.lower():
                print(f"[ready] LiteLLM virtual key '{alias}' already exists")
            else:
                raise RuntimeError(f"Failed creating virtual key {alias}: {e.code} {body}")


def _airflow_auth_header(env: dict[str, str]) -> dict[str, str]:
    import base64
    user = env.get("AIRFLOW_ADMIN_USER", "admin")
    pwd = env["AIRFLOW_ADMIN_PASSWORD"]
    tok = base64.b64encode(f"{user}:{pwd}".encode("utf-8")).decode("ascii")
    return {"Authorization": f"Basic {tok}", "Content-Type": "application/json"}


def _trigger_and_wait_dag(dag_id: str, env: dict[str, str], timeout: int = 180) -> str:
    hdrs = _airflow_auth_header(env)
    # Unpause DAG first (idempotent)
    req_u = urllib.request.Request(
        f"http://127.0.0.1:28102/api/v1/dags/{dag_id}",
        data=json.dumps({"is_paused": False}).encode("utf-8"),
        headers=hdrs,
        method="PATCH",
    )
    try:
        with urllib.request.urlopen(req_u, timeout=15):
            pass
    except Exception:
        pass

    req_t = urllib.request.Request(
        f"http://127.0.0.1:28102/api/v1/dags/{dag_id}/dagRuns",
        data=json.dumps({}).encode("utf-8"),
        headers=hdrs,
        method="POST",
    )
    with urllib.request.urlopen(req_t, timeout=15) as resp:
        run_id = json.loads(resp.read().decode("utf-8"))["dag_run_id"]

    deadline = time.time() + timeout
    while time.time() < deadline:
        req_s = urllib.request.Request(
            f"http://127.0.0.1:28102/api/v1/dags/{dag_id}/dagRuns/{urllib.request.quote(run_id, safe='')}",
            headers=hdrs,
        )
        with urllib.request.urlopen(req_s, timeout=15) as resp:
            state = json.loads(resp.read().decode("utf-8")).get("state", "")
            if state in ("success", "failed"):
                return state
        time.sleep(3)
    raise RuntimeError(f"Timeout waiting for Airflow DAG {dag_id} run {run_id}")


def _bootstrap_lakehouse_if_empty(env: dict[str, str]) -> None:
    # Wait until both DAGs are parsed by Airflow scheduler
    hdrs = _airflow_auth_header(env)
    for dag_id in ("cdc_lakehouse", "documents_qdrant"):
        deadline = time.time() + 120
        while time.time() < deadline:
            try:
                req = urllib.request.Request(f"http://127.0.0.1:28102/api/v1/dags/{dag_id}", headers=hdrs)
                with urllib.request.urlopen(req, timeout=10) as resp:
                    if resp.status == 200:
                        break
            except Exception:
                pass
            time.sleep(3)
        else:
            raise RuntimeError(f"[ready] Airflow DAG {dag_id} not registered in time")

    # Check if Gold manifest exists; if not, trigger cdc_lakehouse
    p_hdrs = {"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"}
    need_cdc = False
    try:
        req = urllib.request.Request("http://127.0.0.1:28116/publication", headers=p_hdrs)
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status != 200:
                need_cdc = True
    except Exception:
        need_cdc = True

    if need_cdc:
        print("[ready] Triggering initial Airflow DAG cdc_lakehouse ...")
        st = _trigger_and_wait_dag("cdc_lakehouse", env)
        if st != "success":
            raise RuntimeError(f"[ready] Initial cdc_lakehouse DAG finished with state={st}")
        print("[ready] Initial Gold publication completed via Airflow.")
    else:
        print("[ready] Gold publication already exists.")

    # Check if Qdrant docs collection has points; if not, trigger documents_qdrant
    q_hdrs = {"api-key": env["QDRANT_API_KEY"]}
    need_docs = False
    try:
        req = urllib.request.Request("http://127.0.0.1:28107/collections/docs", headers=q_hdrs)
        with urllib.request.urlopen(req, timeout=10) as resp:
            pts = json.loads(resp.read().decode("utf-8")).get("result", {}).get("points_count", 0)
            if int(pts) == 0:
                need_docs = True
    except Exception:
        need_docs = True

    if need_docs:
        print("[ready] Triggering initial Airflow DAG documents_qdrant ...")
        st = _trigger_and_wait_dag("documents_qdrant", env)
        if st != "success":
            raise RuntimeError(f"[ready] Initial documents_qdrant DAG finished with state={st}")
        print("[ready] Initial Qdrant `docs` embeddings populated via Airflow.")
    else:
        print("[ready] Qdrant `docs` collection already populated.")


def running_containers() -> set[str]:
    proc = subprocess.run(
        ["docker", "ps", "--format", "{{.Names}}"],
        capture_output=True,
        text=True,
        check=True,
    )
    return {line.strip() for line in proc.stdout.splitlines() if line.strip()}


def main() -> int:
    env = load_env(ROOT / ".env")
    active = running_containers()

    if "vin-day28-postgres" in active:
        wait_pg()
        # Generate deterministic data and load into Postgres idempotently if scripts exist
        gen_script = ROOT / "data" / "generate_data.py"
        load_script = ROOT / "data" / "load_postgres.py"
        if gen_script.exists() and load_script.exists():
            subprocess.run([sys.executable, str(gen_script)], check=True)
            subprocess.run([sys.executable, str(load_script)], check=True)
    if "vin-day28-minio" in active:
        wait_http("minio", "http://127.0.0.1:28103/minio/health/live")
        ensure_minio_buckets(env)
    if "vin-day28-qdrant" in active:
        wait_http("qdrant", "http://127.0.0.1:28107/collections", headers={"api-key": env["QDRANT_API_KEY"]})
    if "vin-day28-litellm" in active:
        wait_http("litellm", "http://127.0.0.1:28108/health/liveliness", timeout=240)
        ensure_litellm_virtual_keys(env)
    if "vin-day28-connect" in active:
        wait_http("debezium-connect", "http://127.0.0.1:28115/connectors", timeout=180)
        # Wait for vin-postgres-cdc connector RUNNING
        deadline = time.time() + 120
        while time.time() < deadline:
            try:
                req = urllib.request.Request("http://127.0.0.1:28115/connectors/vin-postgres-cdc/status")
                with urllib.request.urlopen(req, timeout=5) as resp:
                    st = json.loads(resp.read().decode("utf-8"))
                    if st.get("connector", {}).get("state") == "RUNNING" and any(
                        t.get("state") == "RUNNING" for t in st.get("tasks", [])
                    ):
                        print("[ready] Debezium connector vin-postgres-cdc RUNNING")
                        break
            except Exception:
                pass
            time.sleep(2)
        else:
            raise RuntimeError("[ready] Timeout waiting for vin-postgres-cdc connector RUNNING")
    if "vin-day28-pipeline" in active:
        wait_http("pipeline", "http://127.0.0.1:28116/health", timeout=120)
    if "vin-day28-airflow" in active:
        wait_http("airflow", "http://127.0.0.1:28102/health", timeout=240)
        # Ensure initial Gold publication and Qdrant docs are populated on fresh start
        _bootstrap_lakehouse_if_empty(env)
    if "vin-day28-mcp-data" in active:
        wait_http("mcp-data", "http://127.0.0.1:28112/health")
    if "vin-day28-mcp-knowledge" in active:
        wait_http("mcp-knowledge", "http://127.0.0.1:28113/health")
    if "vin-day28-mcp-actions" in active:
        wait_http("mcp-actions", "http://127.0.0.1:28114/health")
    if "vin-day28-research-agent" in active:
        wait_http("research-agent", "http://127.0.0.1:28111/health")
    if "vin-day28-agent-api" in active:
        wait_http("agent-api", "http://127.0.0.1:28101/health")
    if "vin-day28-sandbox-runner" in active:
        chk = subprocess.run(["docker", "image", "inspect", "python:3.12-slim"], capture_output=True)
        if chk.returncode != 0:
            print("[ready] Pulling sandbox runtime image python:3.12-slim ...")
            subprocess.run(["docker", "pull", "python:3.12-slim"], check=True)
        print("[ready] sandbox image python:3.12-slim OK")
    if "vin-day28-prometheus" in active:
        wait_http("prometheus", "http://127.0.0.1:28106/-/ready")
    if "vin-day28-grafana" in active:
        wait_http("grafana", "http://127.0.0.1:28105/api/health")
    if "vin-day28-langfuse-web" in active:
        wait_http("langfuse-web", "http://127.0.0.1:28109/api/public/health", timeout=240)

    print("[ready] All active services are ready.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
