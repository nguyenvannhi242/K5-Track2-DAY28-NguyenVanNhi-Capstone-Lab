#!/usr/bin/env python3
"""Verify checkpoint requirements and write sanitized real evidence into evidence/."""

from __future__ import annotations

import datetime
import json
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EVIDENCE_DIR = ROOT / "evidence"


def load_env(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path.exists():
        return out
    for raw in path.read_text(encoding="utf-8").splitlines():
        s = raw.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        out[k.strip()] = v.strip()
    return out


def http_call(
    url: str,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    body: dict | None = None,
    timeout: int = 30,
) -> tuple[int, str]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    hdrs = dict(headers or {})
    if body is not None:
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def verify_cp1() -> None:
    env = load_env(ROOT / ".env")
    llm_env = load_env(ROOT / ".llm.env")
    lines: list[str] = [
        f"=== CP1 CORE VERIFICATION ({datetime.datetime.now().isoformat(timespec='seconds')}) ===",
        f"LLM_MODEL={llm_env.get('LLM_MODEL', 'unknown')}",
        "",
    ]

    # 1. Postgres pg_isready, wal_level, pgvector, databases, roles, publication
    pg_ready = subprocess.check_output(
        ["docker", "exec", "vin-day28-postgres", "pg_isready", "-U", "postgres", "-d", "capstone"],
        text=True,
    ).strip()
    lines.append(f"[1] pg_isready: {pg_ready}")

    pg_sql = subprocess.check_output(
        [
            "docker",
            "exec",
            "vin-day28-postgres",
            "psql",
            "-U",
            "postgres",
            "-d",
            "capstone",
            "-c",
            "SHOW wal_level;",
            "-c",
            "\\dx",
            "-c",
            "\\l",
            "-c",
            "SELECT pubname FROM pg_publication;",
        ],
        text=True,
    )
    assert "logical" in pg_sql, "wal_level is not logical"
    assert "vector" in pg_sql, "pgvector extension missing"
    assert "day28_publication" in pg_sql, "day28_publication missing"
    lines.append("[2] Postgres wal_level, extensions, DBs, publication:")
    lines.append(pg_sql.strip())

    # 2. MinIO buckets
    mc_ls = subprocess.check_output(
        ["docker", "exec", "vin-day28-minio", "mc", "ls", "local"],
        text=True,
    ).strip()
    for bucket in ("lake", "artifacts", "langfuse"):
        assert bucket in mc_ls, f"MinIO bucket {bucket} missing"
    lines.append("\n[3] MinIO buckets:")
    lines.append(mc_ls)

    # 3. Qdrant rejects missing api-key, accepts valid api-key
    st_no_key, _ = http_call("http://127.0.0.1:28107/collections")
    st_with_key, q_body = http_call(
        "http://127.0.0.1:28107/collections",
        headers={"api-key": env["QDRANT_API_KEY"]},
    )
    assert st_no_key in (401, 403), f"Expected Qdrant 401/403 without api-key, got {st_no_key}"
    assert st_with_key == 200, f"Expected Qdrant 200 with api-key, got {st_with_key}"
    lines.append(f"\n[4] Qdrant auth: no_key={st_no_key}, with_key={st_with_key}, body={q_body.strip()}")

    # 4. LiteLLM health, bad key 401, chat via alias llm, embedding via alias embed (384 dims), /metrics/
    st_live, live_body = http_call("http://127.0.0.1:28108/health/liveliness")
    assert st_live == 200, f"LiteLLM liveliness failed: {st_live}"

    st_bad, _ = http_call(
        "http://127.0.0.1:28108/v1/models",
        headers={"Authorization": "Bearer sk-invalid-key-0000"},
    )
    assert st_bad == 401, f"Expected 401 for bad LiteLLM key, got {st_bad}"
    lines.append(f"\n[5] LiteLLM health={st_live} ({live_body.strip()}), invalid_key={st_bad}")

    # Chat via virtual key (agent-api) using alias `llm`
    st_chat, chat_body = http_call(
        "http://127.0.0.1:28108/v1/chat/completions",
        method="POST",
        headers={"Authorization": f"Bearer {env['LITELLM_AGENT_KEY']}"},
        body={
            "model": "llm",
            "messages": [{"role": "user", "content": "Trả lời ngắn gọn: xin chào CP1"}],
            "max_tokens": 512,
        },
        timeout=60,
    )
    assert st_chat == 200, f"LiteLLM chat failed: {st_chat} {chat_body}"
    chat_json = json.loads(chat_body)
    chat_reply = (chat_json["choices"][0]["message"].get("content") or "").strip()
    assert chat_reply, f"Empty chat reply: {chat_json}"
    lines.append(f"[6] LiteLLM chat (alias=llm, agent virtual key): status={st_chat}, reply={chat_reply!r}, usage={chat_json.get('usage')}")

    # Embeddings via virtual key (pipeline) using alias `embed` -> 384 dims
    st_emb, emb_body = http_call(
        "http://127.0.0.1:28108/v1/embeddings",
        method="POST",
        headers={"Authorization": f"Bearer {env['LITELLM_PIPELINE_KEY']}"},
        body={"model": "embed", "input": ["Chính sách nâng hạn mức tín dụng cho khách hàng doanh nghiệp"]},
        timeout=30,
    )
    assert st_emb == 200, f"LiteLLM embeddings failed: {st_emb} {emb_body}"
    emb_json = json.loads(emb_body)
    vec = emb_json["data"][0]["embedding"]
    assert len(vec) == 384, f"Expected 384 dims, got {len(vec)}"
    lines.append(f"[7] LiteLLM embeddings (alias=embed): status={st_emb}, dims={len(vec)}, sample[:4]={vec[:4]}")

    # Check LiteLLM /metrics/ has litellm_*
    st_met, met_body = http_call("http://127.0.0.1:28108/metrics/")
    assert st_met == 200, f"LiteLLM /metrics/ failed: {st_met}"
    litellm_lines = [ln for ln in met_body.splitlines() if ln.startswith("litellm_")][:8]
    assert litellm_lines, "No litellm_* metrics found"
    lines.append(f"[8] LiteLLM /metrics/: status={st_met}, sample metrics ({len(litellm_lines)} shown):")
    lines.extend(f"    {ln}" for ln in litellm_lines)

    # Check virtual key info & spend (LiteLLM batches spend writes, poll up to 70s)
    ki_info = {}
    import time
    for _ in range(14):
        st_ki, ki_body = http_call(
            f"http://127.0.0.1:28108/key/info?key={env['LITELLM_AGENT_KEY']}",
            headers={"Authorization": f"Bearer {env['LITELLM_MASTER_KEY']}"},
        )
        assert st_ki == 200, f"LiteLLM /key/info failed: {st_ki}"
        ki_info = json.loads(ki_body).get("info", {})
        if float(ki_info.get("spend") or 0) > 0:
            break
        time.sleep(5)

    # Also inspect LiteLLM_SpendLogs row count in Postgres litellm DB (covers both llm & embed calls)
    spend_rows = subprocess.check_output(
        [
            "docker",
            "exec",
            "vin-day28-postgres",
            "psql",
            "-U",
            "postgres",
            "-d",
            "litellm",
            "-tAc",
            'SELECT model, COUNT(*), ROUND(COALESCE(SUM(spend),0)::numeric, 8) FROM "LiteLLM_SpendLogs" GROUP BY model ORDER BY model;',
        ],
        text=True,
    ).strip()

    lines.append(
        f"[9] LiteLLM virtual key 'agent-api': max_budget={ki_info.get('max_budget')}, "
        f"spend={ki_info.get('spend')}, models={ki_info.get('models')}"
    )
    lines.append(f"    SpendLogs in DB:\n{spend_rows or '(pending batch flush)'}")

    # Check vllm-embedding isolation (not reachable on internet, only models network)
    net_info = subprocess.check_output(
        ["docker", "inspect", "vin-day28-vllm-embedding", "--format", "{{json .NetworkSettings.Networks}}"],
        text=True,
    ).strip()
    nets = list(json.loads(net_info).keys())
    assert nets == ["vin-day28_models"], f"vllm-embedding should only be on internal models network, got {nets}"
    lines.append(f"[10] vllm-embedding network isolation: {nets} (internal=true)")

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    out_file = EVIDENCE_DIR / "cp1-core.txt"
    out_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"[verify] CP1 PASSED! Evidence saved to {out_file}")


def verify_cp2() -> None:
    import tempfile
    import time

    lines: list[str] = [
        f"=== CP2 DATA & CDC VERIFICATION ({datetime.datetime.now().isoformat(timespec='seconds')}) ===",
        "",
    ]

    # 1. Deterministic data generation: two runs -> identical combined SHA256
    with tempfile.TemporaryDirectory() as d1, tempfile.TemporaryDirectory() as d2:
        subprocess.run([sys.executable, str(ROOT / "data" / "generate_data.py"), "--out", d1], check=True)
        subprocess.run([sys.executable, str(ROOT / "data" / "generate_data.py"), "--out", d2], check=True)
        m1 = json.loads((Path(d1) / "manifest.json").read_text(encoding="utf-8"))
        m2 = json.loads((Path(d2) / "manifest.json").read_text(encoding="utf-8"))
        assert m1["checksums"] == m2["checksums"], "Non-deterministic data generator!"
        counts = m1["counts"]
        assert counts["accounts"] >= 200
        assert counts["orders"] >= 2000
        assert counts["credit_requests"] >= 300
        assert counts["documents"] >= 40
        lines.append(f"[1] Deterministic generator check PASSED (seed={m1['seed']}):")
        lines.append(f"    counts={counts}")
        lines.append(f"    combined_sha256={m1['checksums']['combined_sha256']}")

    # 2. Postgres row counts
    pg_counts = subprocess.check_output(
        [
            "docker",
            "exec",
            "vin-day28-postgres",
            "psql",
            "-U",
            "postgres",
            "-d",
            "capstone",
            "-tAc",
            "SELECT 'accounts='||COUNT(*) FROM crm.accounts "
            "UNION ALL SELECT 'orders='||COUNT(*) FROM erp.orders "
            "UNION ALL SELECT 'credit_requests='||COUNT(*) FROM erp.credit_requests;",
        ],
        text=True,
    ).strip()
    lines.append("\n[2] Postgres capstone counts:")
    lines.append(pg_counts)

    # 3. Debezium connector RUNNING
    st_code, st_body = http_call("http://127.0.0.1:28115/connectors/vin-postgres-cdc/status")
    assert st_code == 200, f"Debezium status HTTP {st_code}: {st_body}"
    st_json = json.loads(st_body)
    assert st_json["connector"]["state"] == "RUNNING", f"Connector not RUNNING: {st_json}"
    assert st_json["tasks"][0]["state"] == "RUNNING", f"Task not RUNNING: {st_json}"
    lines.append(f"\n[3] Debezium connector status: {st_body.strip()}")

    # 4. Kafka topics & snapshot offsets
    expected_topics = ["vin.crm.accounts", "vin.erp.orders", "vin.erp.credit_requests"]
    topics_out = ""
    offsets: dict[str, int] = {}
    for _ in range(25):
        topics_out = subprocess.check_output(
            [
                "docker",
                "exec",
                "vin-day28-kafka",
                "/opt/kafka/bin/kafka-topics.sh",
                "--bootstrap-server",
                "localhost:9092",
                "--list",
            ],
            text=True,
        )
        if all(t in topics_out.splitlines() for t in expected_topics):
            for t in expected_topics:
                off_out = subprocess.check_output(
                    [
                        "docker",
                        "exec",
                        "vin-day28-kafka",
                        "/opt/kafka/bin/kafka-get-offsets.sh",
                        "--bootstrap-server",
                        "localhost:9092",
                        "--topic",
                        t,
                        "--time",
                        "-1",
                    ],
                    text=True,
                ).strip()
                offsets[t] = sum(int(ln.split(":")[-1]) for ln in off_out.splitlines() if ln.strip())
            if (
                offsets.get("vin.crm.accounts", 0) >= 200
                and offsets.get("vin.erp.orders", 0) >= 2000
                and offsets.get("vin.erp.credit_requests", 0) >= 300
            ):
                break
        time.sleep(2)

    assert offsets.get("vin.crm.accounts", 0) >= 200, f"Insufficient accounts CDC events: {offsets}"
    assert offsets.get("vin.erp.orders", 0) >= 2000, f"Insufficient orders CDC events: {offsets}"
    assert offsets.get("vin.erp.credit_requests", 0) >= 300, f"Insufficient credit_requests CDC events: {offsets}"
    lines.append(f"\n[4] Kafka topics & snapshot message counts: {offsets}")

    # 5. Live CDC test: update credit_vnd on C-1001, verify event arrives, then restore
    before_off = offsets["vin.crm.accounts"]
    orig_credit = int(
        subprocess.check_output(
            [
                "docker",
                "exec",
                "vin-day28-postgres",
                "psql",
                "-U",
                "postgres",
                "-d",
                "capstone",
                "-tAc",
                "SELECT credit_vnd FROM crm.accounts WHERE id='C-1001';",
            ],
            text=True,
        ).strip()
    )
    delta = 1_000_000 if orig_credit < 400_000_000 else -1_000_000
    new_credit = orig_credit + delta
    subprocess.run(
        [
            "docker",
            "exec",
            "vin-day28-postgres",
            "psql",
            "-U",
            "postgres",
            "-d",
            "capstone",
            "-c",
            f"UPDATE crm.accounts SET credit_vnd = {new_credit}, updated_at = now() WHERE id = 'C-1001';",
        ],
        check=True,
        capture_output=True,
    )

    # Wait up to 15s for CDC update event
    after_off = before_off
    for _ in range(15):
        off_out = subprocess.check_output(
            [
                "docker",
                "exec",
                "vin-day28-kafka",
                "/opt/kafka/bin/kafka-get-offsets.sh",
                "--bootstrap-server",
                "localhost:9092",
                "--topic",
                "vin.crm.accounts",
                "--time",
                "-1",
            ],
            text=True,
        ).strip()
        after_off = sum(int(ln.split(":")[-1]) for ln in off_out.splitlines() if ln.strip())
        if after_off > before_off:
            break
        time.sleep(1)

    assert after_off > before_off, f"No CDC event captured after UPDATE (offset stayed {before_off})"
    # Read the captured event
    captured = subprocess.check_output(
        [
            "docker",
            "exec",
            "vin-day28-kafka",
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--topic",
            "vin.crm.accounts",
            "--partition",
            "0",
            "--offset",
            str(before_off),
            "--max-messages",
            "1",
            "--timeout-ms",
            "10000",
        ],
        text=True,
    ).strip()
    ev = json.loads(captured.splitlines()[0])
    assert ev.get("op") == "u" and ev.get("after", {}).get("id") == "C-1001", f"Unexpected CDC event: {ev}"
    assert int(ev["after"]["credit_vnd"]) == new_credit

    # Restore original credit_vnd
    subprocess.run(
        [
            "docker",
            "exec",
            "vin-day28-postgres",
            "psql",
            "-U",
            "postgres",
            "-d",
            "capstone",
            "-c",
            f"UPDATE crm.accounts SET credit_vnd = {orig_credit}, updated_at = now() WHERE id = 'C-1001';",
        ],
        check=True,
        capture_output=True,
    )
    lines.append(
        f"\n[5] Live CDC UPDATE verified: C-1001 credit_vnd {orig_credit} -> {new_credit} "
        f"(offset {before_off} -> {after_off}, op={ev['op']}); restored back to {orig_credit}."
    )
    lines.append(f"    Sample CDC payload: {json.dumps({'op': ev['op'], 'after': ev['after']}, ensure_ascii=False)}")

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    out_file = EVIDENCE_DIR / "cp2-cdc.txt"
    out_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"[verify] CP2 PASSED! Evidence saved to {out_file}")


def verify_cp3() -> None:
    import base64
    import time

    env = load_env(ROOT / ".env")
    p_hdrs = {"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"}
    q_hdrs = {"api-key": env["QDRANT_API_KEY"]}
    af_tok = base64.b64encode(f"{env.get('AIRFLOW_ADMIN_USER', 'admin')}:{env['AIRFLOW_ADMIN_PASSWORD']}".encode()).decode()
    af_hdrs = {"Authorization": f"Basic {af_tok}", "Content-Type": "application/json"}

    def pg_exec(sql: str) -> str:
        return subprocess.check_output(
            ["docker", "exec", "vin-day28-postgres", "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "capstone", "-tAc", sql],
            text=True,
        ).strip()

    def wait_no_active_runs(dag_id: str, timeout: int = 90) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            st, body = http_call(f"http://127.0.0.1:28102/api/v1/dags/{dag_id}/dagRuns?state=running&state=queued", headers=af_hdrs)
            if st == 200 and len(json.loads(body).get("dag_runs", [])) == 0:
                return
            time.sleep(2)

    def trigger_dag(dag_id: str, timeout: int = 120) -> tuple[str, str, dict[str, str]]:
        wait_no_active_runs(dag_id)
        st, body = http_call(f"http://127.0.0.1:28102/api/v1/dags/{dag_id}/dagRuns", method="POST", headers=af_hdrs, body={})
        assert st in (200, 201), f"Trigger {dag_id} failed: {st} {body}"
        run_id = json.loads(body)["dag_run_id"]
        enc_id = urllib.request.quote(run_id, safe="")
        deadline = time.time() + timeout
        state = ""
        while time.time() < deadline:
            st_r, body_r = http_call(f"http://127.0.0.1:28102/api/v1/dags/{dag_id}/dagRuns/{enc_id}", headers=af_hdrs)
            assert st_r == 200
            state = json.loads(body_r)["state"]
            if state in ("success", "failed"):
                break
            time.sleep(2)
        assert state in ("success", "failed"), f"DAG {dag_id} timed out (state={state})"
        st_ti, body_ti = http_call(
            f"http://127.0.0.1:28102/api/v1/dags/{dag_id}/dagRuns/{enc_id}/taskInstances",
            headers=af_hdrs,
        )
        assert st_ti == 200
        tasks = {t["task_id"]: t["state"] for t in json.loads(body_ti).get("task_instances", [])}
        return run_id, state, tasks

    lines: list[str] = [
        f"=== CP3 LAKEHOUSE + AIRFLOW + QDRANT VERIFICATION ({datetime.datetime.now().isoformat(timespec='seconds')}) ===",
        "",
    ]

    # Ensure initial publication exists
    st_pub, pub_body = http_call("http://127.0.0.1:28116/publication", headers=p_hdrs)
    assert st_pub == 200, f"Initial /publication failed: {st_pub} {pub_body}"
    pub0 = json.loads(pub_body)
    v0 = int(pub0["gold_version"])
    lines.append(f"[0] Initial Gold publication: v{v0}, rows={pub0['account_facts_rows']}, published_at={pub0['published_at']}")

    # TEST 1: Update source -> Gold version increments and GET /facts/<id> reflects new value
    orig_credit = int(pg_exec("SELECT credit_vnd FROM crm.accounts WHERE id='C-1002';"))
    seg_c1002 = pg_exec("SELECT segment FROM crm.accounts WHERE id='C-1002';")
    cap_c1002 = {"sme": 400_000_000, "mid": 2_000_000_000, "enterprise": 10_000_000_000}[seg_c1002]
    updated_credit = orig_credit + 2_000_000 if (orig_credit + 2_000_000) <= cap_c1002 else orig_credit - 2_000_000
    pg_exec(f"UPDATE crm.accounts SET credit_vnd={updated_credit}, updated_at=now() WHERE id='C-1002';")
    time.sleep(3)
    run1, state1, tasks1 = trigger_dag("cdc_lakehouse")
    assert state1 == "success", f"Test 1 DAG failed: {tasks1}"
    st_f1, f1_body = http_call("http://127.0.0.1:28116/facts/C-1002", headers=p_hdrs)
    assert st_f1 == 200
    f1 = json.loads(f1_body)
    v1 = int(f1["gold_version"])
    assert v1 > v0, f"Expected gold_version > {v0}, got {v1}"
    assert int(f1["credit_vnd"]) == updated_credit, f"Expected credit {updated_credit}, got {f1['credit_vnd']}"
    lines.append(
        f"[1] Source UPDATE -> Gold publish PASSED: C-1002 credit {orig_credit} -> {updated_credit}, "
        f"gold_version {v0} -> {v1}, tasks={tasks1}"
    )

    # Restore C-1002
    pg_exec(f"UPDATE crm.accounts SET credit_vnd={orig_credit}, updated_at=now() WHERE id='C-1002';")
    time.sleep(3)
    _, st_restore, _ = trigger_dag("cdc_lakehouse")
    assert st_restore == "success"
    v_before_bad = int(json.loads(http_call("http://127.0.0.1:28116/publication", headers=p_hdrs)[1])["gold_version"])

    # TEST 2: Exceed segment cap -> contract_check FAILED (422), silver_to_gold UPSTREAM_FAILED, Gold unchanged, quarantine exists -> fix -> recovers
    sme_row = pg_exec("SELECT id || '|' || credit_vnd FROM crm.accounts WHERE segment='sme' LIMIT 1;")
    sme_id, sme_orig = sme_row.split("|")
    pg_exec(f"UPDATE crm.accounts SET credit_vnd=950000000, updated_at=now() WHERE id='{sme_id}';")
    time.sleep(3)
    run2_bad, state2_bad, tasks2_bad = trigger_dag("cdc_lakehouse")
    assert state2_bad == "failed", f"Expected failed DAG on cap violation, got {state2_bad} {tasks2_bad}"
    assert tasks2_bad.get("contract_check") == "failed", f"Expected contract_check=failed, got {tasks2_bad}"
    assert tasks2_bad.get("silver_to_gold") == "upstream_failed", f"Expected silver_to_gold=upstream_failed, got {tasks2_bad}"
    v_during_bad = int(json.loads(http_call("http://127.0.0.1:28116/publication", headers=p_hdrs)[1])["gold_version"])
    assert v_during_bad == v_before_bad, f"Gold changed during contract failure! {v_before_bad} -> {v_during_bad}"
    quar_list = subprocess.check_output(
        ["docker", "exec", "vin-day28-minio", "mc", "ls", "local/lake/quarantine/"],
        text=True,
    ).strip()
    assert quar_list, "No quarantine file written on contract violation"

    # Fix back to valid credit_vnd -> recovers
    pg_exec(f"UPDATE crm.accounts SET credit_vnd={sme_orig}, updated_at=now() WHERE id='{sme_id}';")
    time.sleep(3)
    run2_fix, state2_fix, tasks2_fix = trigger_dag("cdc_lakehouse")
    assert state2_fix == "success", f"Expected recovery DAG success, got {state2_fix} {tasks2_fix}"
    v_after_fix = int(json.loads(http_call("http://127.0.0.1:28116/publication", headers=p_hdrs)[1])["gold_version"])
    assert v_after_fix > v_during_bad, f"Expected Gold version increment on recovery: {v_during_bad} -> {v_after_fix}"
    lines.append(
        f"[2] Contract block + Quarantine + Recovery PASSED: {sme_id} (sme) set to 950M -> "
        f"tasks={tasks2_bad}, Gold stayed v{v_during_bad}, quarantine files present; "
        f"restored {sme_orig} -> DAG success, Gold v{v_after_fix}"
    )

    # TEST 3: Delete customer -> disappears from Gold
    pg_exec(
        "INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd, updated_at) "
        "VALUES ('C-9999', 'Công ty TNHH Thử Nghiệm Xóa', 'Hà Nội', 'sme', 'active', 100000000, now()) "
        "ON CONFLICT (id) DO NOTHING;"
    )
    time.sleep(3)
    _, st_ins, _ = trigger_dag("cdc_lakehouse")
    assert st_ins == "success"
    st_c9999_in, _ = http_call("http://127.0.0.1:28116/facts/C-9999", headers=p_hdrs)
    assert st_c9999_in == 200, "Temp customer C-9999 did not appear in Gold"

    pg_exec("DELETE FROM crm.accounts WHERE id='C-9999';")
    time.sleep(3)
    _, st_del, _ = trigger_dag("cdc_lakehouse")
    assert st_del == "success"
    st_c9999_out, _ = http_call("http://127.0.0.1:28116/facts/C-9999", headers=p_hdrs)
    assert st_c9999_out == 404, f"Deleted customer C-9999 still in Gold: HTTP {st_c9999_out}"
    lines.append(f"[3] DELETE propagation PASSED: C-9999 inserted (GET /facts=200) -> deleted (GET /facts={st_c9999_out})")

    # TEST 4: Bronze replay twice -> row count unchanged
    t_before = json.loads(http_call("http://127.0.0.1:28116/tables", headers=p_hdrs)[1])["tables"]["bronze/cdc"]["rows"]
    r_b1 = json.loads(http_call("http://127.0.0.1:28116/steps/bronze", method="POST", headers=p_hdrs, body={"airflow_run_id": "replay-1"})[1])
    r_b2 = json.loads(http_call("http://127.0.0.1:28116/steps/bronze", method="POST", headers=p_hdrs, body={"airflow_run_id": "replay-2"})[1])
    t_after = json.loads(http_call("http://127.0.0.1:28116/tables", headers=p_hdrs)[1])["tables"]["bronze/cdc"]["rows"]
    assert r_b1["changed"] is False and r_b2["changed"] is False
    assert t_before == t_after, f"Bronze row count changed on replay: {t_before} -> {t_after}"
    lines.append(f"[4] Bronze idempotent replay PASSED: rows stayed {t_before} across 2 replays (changed=False)")

    # TEST 5: Semantic search on Qdrant `docs` -> "Ai được phê duyệt hạn mức tín dụng?"
    st_e, e_body = http_call(
        "http://127.0.0.1:28108/v1/embeddings",
        method="POST",
        headers={"Authorization": f"Bearer {env['LITELLM_KNOWLEDGE_KEY']}"},
        body={"model": "embed", "input": ["Ai được phê duyệt hạn mức tín dụng?"]},
    )
    assert st_e == 200, f"Embedding query failed: {st_e} {e_body}"
    q_vec = json.loads(e_body)["data"][0]["embedding"]
    st_q, q_body = http_call(
        "http://127.0.0.1:28107/collections/docs/points/search",
        method="POST",
        headers=q_hdrs,
        body={"vector": q_vec, "limit": 3, "with_payload": True},
    )
    assert st_q == 200, f"Qdrant search failed: {st_q} {q_body}"
    hits = json.loads(q_body)["result"]
    hit_summary = [(h["payload"]["doc_id"], round(h["score"], 4), h["payload"]["title"]) for h in hits]
    assert any(h["payload"]["category"] == "credit" for h in hits), f"Expected credit doc in top 3: {hit_summary}"
    lines.append(f"[5] Qdrant semantic search PASSED for 'Ai được phê duyệt hạn mức tín dụng?': top3={hit_summary}")

    # Check OpenLineage events present
    st_lin, lin_body = http_call("http://127.0.0.1:28116/lineage/events?limit=5", headers=p_hdrs)
    assert st_lin == 200
    lin = json.loads(lin_body)
    assert lin["count"] > 0
    lines.append(f"[6] OpenLineage events verified: latest_count={lin['count']}, published_gold_version={lin['gold_version']}")

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    out_file = EVIDENCE_DIR / "cp3-lakehouse.txt"
    out_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"[verify] CP3 PASSED! Evidence saved to {out_file}")


def _issue_hs256_jwt(secret: str, sub: str, role: str, ttl: int = 300) -> str:
    import base64
    import hashlib
    import hmac
    import time

    def b64u(data: bytes) -> str:
        return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")

    now = int(time.time())
    header = b64u(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    payload = b64u(
        json.dumps(
            {"iss": "vin-day28", "sub": sub, "role": role, "iat": now, "exp": now + ttl},
            separators=(",", ":"),
        ).encode()
    )
    sig = b64u(hmac.new(secret.encode("utf-8"), f"{header}.{payload}".encode("ascii"), hashlib.sha256).digest())
    return f"{header}.{payload}.{sig}"


def verify_cp4() -> None:
    import uuid

    env = load_env(ROOT / ".env")
    jwt_secret = env["JWT_SECRET"]
    viewer_jwt = _issue_hs256_jwt(jwt_secret, "viewer", "viewer")
    analyst_jwt = _issue_hs256_jwt(jwt_secret, "analyst", "analyst")

    def mcp_rpc(url: str, headers: dict[str, str], method: str, params: dict | None = None) -> tuple[int, dict]:
        hdrs = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            **headers,
        }
        st, body = http_call(
            url,
            method="POST",
            headers=hdrs,
            body={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}},
            timeout=60,
        )
        # Handle either plain JSON or SSE `data: {...}`
        parsed: dict = {}
        txt = body.strip()
        if txt.startswith("{"):
            parsed = json.loads(txt)
        else:
            for ln in txt.splitlines():
                if ln.startswith("data:"):
                    parsed = json.loads(ln[5:].strip())
        return st, parsed

    def extract_tool_json(rpc_resp: dict) -> tuple[bool, dict | str]:
        res = rpc_resp.get("result") or {}
        if "error" in rpc_resp:
            return True, str(rpc_resp["error"])
        is_err = bool(res.get("isError"))
        if isinstance(res.get("structuredContent"), dict) and not is_err:
            return False, res["structuredContent"]
        texts = [c.get("text", "") for c in res.get("content", []) if c.get("type") == "text"]
        joined = "\n".join(texts).strip()
        if is_err:
            return True, joined
        try:
            return False, json.loads(joined)
        except Exception:
            return False, joined

    lines: list[str] = [
        f"=== CP4 GATEWAY, MCP, A2A & RBAC VERIFICATION ({datetime.datetime.now().isoformat(timespec='seconds')}) ===",
        "",
    ]

    # 1. LiteLLM /mcp tools/list lists all 8 MCP tools
    litellm_mcp_hdrs = {
        "Authorization": f"Bearer {env['LITELLM_AGENT_KEY']}",
        "x-mcp-mcp_data-authorization": f"Bearer {analyst_jwt}",
        "x-mcp-mcp_knowledge-authorization": f"Bearer {analyst_jwt}",
        "x-mcp-mcp_actions-authorization": f"Bearer {analyst_jwt}",
    }
    st_list, list_resp = mcp_rpc("http://127.0.0.1:28108/mcp", litellm_mcp_hdrs, "tools/list")
    assert st_list == 200, f"LiteLLM /mcp tools/list HTTP {st_list}: {list_resp}"
    tool_names = sorted(t["name"] for t in (list_resp.get("result") or {}).get("tools", []))
    expected_short = [
        "describe_dataset",
        "read_crm",
        "read_erp",
        "query_gold",
        "get_lineage",
        "search_documents",
        "get_document",
        "create_credit_request",
    ]
    for short in expected_short:
        assert any(n == short or n.endswith(f"-{short}") for n in tool_names), f"Missing tool {short} in {tool_names}"
    lines.append(f"[1] LiteLLM /mcp tools/list PASSED ({len(tool_names)} tools): {tool_names}")

    # 2. Viewer calling read_erp -> denied BOTH directly on mcp-data AND via LiteLLM /mcp
    st_dir, dir_resp = mcp_rpc(
        "http://127.0.0.1:28112/mcp",
        {"Authorization": f"Bearer {viewer_jwt}"},
        "tools/call",
        {"name": "read_erp", "arguments": {"account_id": "C-1001", "kind": "orders"}},
    )
    err_dir, msg_dir = extract_tool_json(dir_resp)
    assert err_dir and "403" in str(msg_dir), f"Expected direct MCP 403 for viewer read_erp, got err={err_dir} {msg_dir}"

    erp_tool_on_litellm = next(n for n in tool_names if n == "read_erp" or n.endswith("-read_erp"))
    st_gw, gw_resp = mcp_rpc(
        "http://127.0.0.1:28108/mcp",
        {
            "Authorization": f"Bearer {env['LITELLM_AGENT_KEY']}",
            "x-mcp-mcp_data-authorization": f"Bearer {viewer_jwt}",
        },
        "tools/call",
        {"name": erp_tool_on_litellm, "arguments": {"account_id": "C-1001", "kind": "orders"}},
    )
    err_gw, msg_gw = extract_tool_json(gw_resp)
    assert err_gw and "403" in str(msg_gw), f"Expected LiteLLM /mcp 403 for viewer read_erp, got err={err_gw} {msg_gw}"
    lines.append(f"[2] 2-layer RBAC viewer->read_erp DENIED PASSED:\n    direct={msg_dir}\n    via_litellm={msg_gw}")

    # 3. Role-based Qdrant filtering in mcp-knowledge
    _, v_doc_resp = mcp_rpc(
        "http://127.0.0.1:28113/mcp",
        {"Authorization": f"Bearer {viewer_jwt}"},
        "tools/call",
        {"name": "get_document", "arguments": {"doc_id": "DOC-CREDIT-05"}},
    )
    err_vd, vd_data = extract_tool_json(v_doc_resp)
    assert not err_vd and isinstance(vd_data, dict) and vd_data.get("found") is False, f"Viewer saw analyst doc! {vd_data}"

    _, a_doc_resp = mcp_rpc(
        "http://127.0.0.1:28113/mcp",
        {"Authorization": f"Bearer {analyst_jwt}"},
        "tools/call",
        {"name": "get_document", "arguments": {"doc_id": "DOC-CREDIT-05"}},
    )
    err_ad, ad_data = extract_tool_json(a_doc_resp)
    assert not err_ad and isinstance(ad_data, dict) and ad_data.get("found") is True, f"Analyst could not see DOC-CREDIT-05! {ad_data}"
    lines.append(
        f"[3] Qdrant min_role filtering PASSED: DOC-CREDIT-05 (min_role=analyst) -> "
        f"viewer found={vd_data.get('found')}, analyst found={ad_data.get('found')}"
    )

    # 4. create_credit_request idempotency (2 calls same key -> 1 row) + viewer denied
    _, v_act_resp = mcp_rpc(
        "http://127.0.0.1:28114/mcp",
        {"Authorization": f"Bearer {viewer_jwt}"},
        "tools/call",
        {
            "name": "create_credit_request",
            "arguments": {
                "account_id": "C-1001",
                "requested_vnd": 100_000_000,
                "reason": "Viewer unauthorized test",
                "idempotency_key": f"cp4-viewer-{uuid.uuid4().hex[:12]}",
            },
        },
    )
    err_va, msg_va = extract_tool_json(v_act_resp)
    assert err_va and "403" in str(msg_va), f"Viewer was not blocked from create_credit_request: {msg_va}"

    ikey = f"cp4-idem-{uuid.uuid4().hex[:12]}"
    act_args = {
        "account_id": "C-1001",
        "requested_vnd": 150_000_000,
        "reason": "Kiểm thử idempotency CP4 cho khách hàng C-1001",
        "idempotency_key": ikey,
    }
    _, r1 = mcp_rpc(
        "http://127.0.0.1:28114/mcp",
        {"Authorization": f"Bearer {analyst_jwt}"},
        "tools/call",
        {"name": "create_credit_request", "arguments": act_args},
    )
    _, r2 = mcp_rpc(
        "http://127.0.0.1:28114/mcp",
        {"Authorization": f"Bearer {analyst_jwt}"},
        "tools/call",
        {"name": "create_credit_request", "arguments": act_args},
    )
    err1, d1 = extract_tool_json(r1)
    err2, d2 = extract_tool_json(r2)
    assert not err1 and not err2 and isinstance(d1, dict) and isinstance(d2, dict), f"create_credit_request failed: {d1} / {d2}"
    assert d1["created"] is True and d1["idempotent_replay"] is False
    assert d2["created"] is False and d2["idempotent_replay"] is True
    assert d1["request_id"] == d2["request_id"]
    row_cnt = int(
        subprocess.check_output(
            [
                "docker",
                "exec",
                "vin-day28-postgres",
                "psql",
                "-U",
                "postgres",
                "-d",
                "capstone",
                "-tAc",
                f"SELECT COUNT(*) FROM erp.credit_requests WHERE idempotency_key='{ikey}';",
            ],
            text=True,
        ).strip()
    )
    assert row_cnt == 1, f"Expected 1 row in erp.credit_requests, got {row_cnt}"
    # Cleanup CP4 test row
    subprocess.run(
        [
            "docker",
            "exec",
            "vin-day28-postgres",
            "psql",
            "-U",
            "postgres",
            "-d",
            "capstone",
            "-c",
            f"DELETE FROM erp.credit_requests WHERE idempotency_key='{ikey}';",
        ],
        check=True,
        capture_output=True,
    )
    lines.append(
        f"[4] MCP Actions idempotency & RBAC PASSED: viewer=403, call1={d1}, call2={d2}, pg_rows={row_cnt} (cleaned up)"
    )

    # 5. A2A Research Agent: public agent card, POST without token -> 401, POST with token -> completed + [DOC-...]
    st_card, card_body = http_call("http://127.0.0.1:28111/.well-known/agent-card.json")
    assert st_card == 200, f"Agent card failed: {st_card}"
    card = json.loads(card_body)
    assert card.get("name") and card.get("skills"), f"Incomplete agent card: {card}"

    st_noauth, _ = http_call(
        "http://127.0.0.1:28111/",
        method="POST",
        body={"jsonrpc": "2.0", "id": "1", "method": "message/send", "params": {"question": "Trần hạn mức?"}},
    )
    assert st_noauth == 401, f"Expected A2A 401 without token, got {st_noauth}"

    st_a2a, a2a_body = http_call(
        "http://127.0.0.1:28111/",
        method="POST",
        headers={"Authorization": f"Bearer {env['A2A_TOKEN']}"},
        body={
            "jsonrpc": "2.0",
            "id": "cp4-1",
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "parts": [{"kind": "text", "text": "Trần hạn mức tín dụng theo từng phân khúc khách hàng là bao nhiêu?"}],
                }
            },
        },
        timeout=60,
    )
    assert st_a2a == 200, f"A2A call failed: {st_a2a} {a2a_body}"
    a2a_res = json.loads(a2a_body)["result"]
    assert a2a_res["status"]["state"] == "completed", f"A2A task not completed: {a2a_res}"
    ans_art = next(a for a in a2a_res["artifacts"] if a["name"] == "answer")
    src_art = next(a for a in a2a_res["artifacts"] if a["name"] == "sources")
    ans_text = ans_art["parts"][0]["text"]
    sources = src_art["parts"][0]["data"]["sources"]
    assert "DOC-" in ans_text or len(sources) > 0
    lines.append(
        f"[5] A2A Research Agent PASSED: card=200 (public, skill={card['skills'][0]['id']}), "
        f"no_token={st_noauth}, with_token=completed, sources={sources}\n    answer={ans_text}"
    )

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    out_file = EVIDENCE_DIR / "cp4-gateway-mcp-a2a.txt"
    out_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"[verify] CP4 PASSED! Evidence saved to {out_file}")


def verify_cp5() -> None:
    out_file = EVIDENCE_DIR / "cp5-agent.txt"
    subprocess.run(
        [sys.executable, str(ROOT / "tests" / "run_acceptance.py"), "--no-langfuse", "--out", str(out_file)],
        check=True,
    )
    print(f"[verify] CP5 PASSED! Evidence saved to {out_file}")


def verify_cp6() -> None:
    import base64
    import time
    import uuid

    env = load_env(ROOT / ".env")
    lines: list[str] = [
        f"=== CP6 OBSERVABILITY VERIFICATION ({datetime.datetime.now().isoformat(timespec='seconds')}) ===",
        "",
    ]

    # 1. Prometheus 10/10 targets UP
    up_targets: list[str] = []
    down_targets: list[str] = []
    for _ in range(18):
        st, body = http_call("http://127.0.0.1:28106/api/v1/targets")
        if st == 200:
            active = json.loads(body)["data"]["activeTargets"]
            up_targets = sorted(t["labels"]["job"] for t in active if t["health"] == "up")
            down_targets = sorted(t["labels"]["job"] for t in active if t["health"] != "up")
            if len(up_targets) >= 10 and not down_targets:
                break
        time.sleep(3)
    assert len(up_targets) == 10 and not down_targets, f"Expected 10/10 targets UP; up={up_targets}, down={down_targets}"
    lines.append(f"[1] Prometheus targets PASSED ({len(up_targets)}/10 UP): {up_targets}")

    # 2. SLO rules loaded
    st_r, body_r = http_call("http://127.0.0.1:28106/api/v1/rules")
    assert st_r == 200
    groups = json.loads(body_r)["data"]["groups"]
    rule_names = sorted(r["name"] for g in groups for r in g.get("rules", []))
    for req_rule in ("AgentAvailabilityLow", "AgentLatencyHigh", "PipelineStalled", "PipelineErrors", "ScrapeDown"):
        assert req_rule in rule_names, f"Missing SLO alert rule {req_rule} in {rule_names}"
    lines.append(f"[2] Prometheus SLO rules loaded PASSED ({len(rule_names)} rules): {rule_names}")

    # 3. Alert transition test: stop pipeline -> ScrapeDown triggers -> restart pipeline -> clears
    subprocess.run(["docker", "stop", "vin-day28-pipeline"], check=True, capture_output=True)
    fired_state = ""
    try:
        for _ in range(25):
            st_a, body_a = http_call("http://127.0.0.1:28106/api/v1/alerts")
            if st_a == 200:
                alerts = json.loads(body_a)["data"]["alerts"]
                for a in alerts:
                    if a.get("labels", {}).get("alertname") == "ScrapeDown" and a.get("labels", {}).get("job") == "pipeline":
                        fired_state = a.get("state", "")
                        if fired_state in ("pending", "firing"):
                            break
            if fired_state == "firing":
                break
            time.sleep(3)
        assert fired_state in ("pending", "firing"), f"ScrapeDown did not trigger for stopped pipeline! state={fired_state!r}"
    finally:
        subprocess.run(["docker", "start", "vin-day28-pipeline"], check=True, capture_output=True)

    # Wait for ScrapeDown to clear and pipeline target to return UP
    cleared = False
    for _ in range(25):
        st_a, body_a = http_call("http://127.0.0.1:28106/api/v1/alerts")
        if st_a == 200:
            alerts = json.loads(body_a)["data"]["alerts"]
            still = [
                a for a in alerts
                if a.get("labels", {}).get("alertname") == "ScrapeDown" and a.get("labels", {}).get("job") == "pipeline"
            ]
            if not still:
                cleared = True
                break
        time.sleep(3)
    assert cleared, "ScrapeDown did not clear after restarting pipeline"
    lines.append(f"[3] Alert drill PASSED: stopped pipeline -> ScrapeDown={fired_state} -> started pipeline -> cleared=True")

    # 4. Grafana dashboard >= 12 panels + real data in Prometheus
    g_auth = base64.b64encode(f"{env.get('GRAFANA_ADMIN_USER', 'admin')}:{env['GRAFANA_ADMIN_PASSWORD']}".encode()).decode()
    g_hdrs = {"Authorization": f"Basic {g_auth}"}
    st_g, body_g = http_call("http://127.0.0.1:28105/api/dashboards/uid/vin-day28-overview", headers=g_hdrs)
    assert st_g == 200, f"Grafana dashboard not provisioned: {st_g} {body_g}"
    dash = json.loads(body_g)["dashboard"]
    panels = dash.get("panels", [])
    assert len(panels) >= 12, f"Expected >= 12 Grafana panels, got {len(panels)}"

    # Execute each panel's primary PromQL query against Prometheus to verify live series data
    panels_with_data = 0
    for p in panels:
        targets = p.get("targets") or []
        if not targets:
            continue
        expr = targets[0].get("expr", "")
        st_q, body_q = http_call(
            f"http://127.0.0.1:28106/api/v1/query?query={urllib.request.quote(expr, safe='')}"
        )
        if st_q == 200 and json.loads(body_q).get("data", {}).get("result"):
            panels_with_data += 1
    assert panels_with_data >= 12, f"Expected >= 12 Grafana panels with live data, got {panels_with_data}/{len(panels)}"
    lines.append(f"[4] Grafana dashboard PASSED: uid={dash['uid']}, total_panels={len(panels)}, panels_with_live_data={panels_with_data}")

    # 5. Langfuse trace verification (agent-chat with TOOL span + LiteLLM OTel trace)
    st_l, body_l = http_call(
        "http://127.0.0.1:28101/auth/login",
        method="POST",
        body={"username": "analyst", "password": env["ANALYST_PASSWORD"]},
    )
    assert st_l == 200
    tok = json.loads(body_l)["access_token"]
    tid = f"cp6trace-{uuid.uuid4().hex[:8]}"
    st_c, body_c = http_call(
        "http://127.0.0.1:28101/chat",
        method="POST",
        headers={"Authorization": f"Bearer {tok}"},
        body={"thread_id": tid, "message": "Cho tôi biết hạn mức tín dụng và vùng của khách hàng C-1001."},
        timeout=60,
    )
    assert st_c == 200, f"CP6 trace chat failed: {st_c} {body_c}"

    lf_auth = base64.b64encode(
        f"{env['LANGFUSE_INIT_PROJECT_PUBLIC_KEY']}:{env['LANGFUSE_INIT_PROJECT_SECRET_KEY']}".encode()
    ).decode()
    lf_hdrs = {"Authorization": f"Basic {lf_auth}"}
    session_id = f"analyst:{tid}"

    found_trace = None
    for _ in range(15):
        st_t, body_t = http_call(
            f"http://127.0.0.1:28109/api/public/traces?sessionId={urllib.request.quote(session_id, safe='')}&limit=5",
            headers=lf_hdrs,
        )
        if st_t == 200:
            data = json.loads(body_t).get("data") or []
            if data:
                found_trace = data[0]
                break
        time.sleep(2)
    assert found_trace is not None, f"No Langfuse trace found for sessionId={session_id}"

    # Inspect observations (spans) on the trace
    obs_names: list[str] = []
    for _ in range(10):
        st_o, body_o = http_call(
            f"http://127.0.0.1:28109/api/public/observations?traceId={found_trace['id']}&limit=20",
            headers=lf_hdrs,
        )
        if st_o == 200:
            obs_names = sorted(o.get("name", "") for o in (json.loads(body_o).get("data") or []))
            if any(n.startswith("TOOL:") for n in obs_names):
                break
        time.sleep(2)
    assert any(n.startswith("TOOL:") for n in obs_names), f"No TOOL:* span found on trace {found_trace['id']}: {obs_names}"

    # Check recent traces overall (including LiteLLM OTel traces)
    st_all, body_all = http_call("http://127.0.0.1:28109/api/public/traces?limit=15", headers=lf_hdrs)
    all_trace_names = sorted({t.get("name", "") for t in (json.loads(body_all).get("data") or [])}) if st_all == 200 else []
    lines.append(
        f"[5] Langfuse tracing PASSED: trace_id={found_trace['id']}, name={found_trace.get('name')}, "
        f"sessionId={session_id}, observations={obs_names}, recent_trace_names={all_trace_names}"
    )

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    out_file = EVIDENCE_DIR / "cp6-observability.txt"
    out_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"[verify] CP6 PASSED! Evidence saved to {out_file}")


def main() -> int:
    target = sys.argv[1].lower() if len(sys.argv) > 1 else "all"
    mapping = {
        "cp1": verify_cp1,
        "cp2": verify_cp2,
        "cp3": verify_cp3,
        "cp4": verify_cp4,
        "cp5": verify_cp5,
        "cp6": verify_cp6,
    }
    if target == "all":
        for name, fn in mapping.items():
            print(f"\n--- Running {name.upper()} verification ---")
            fn()
        return 0
    if target in mapping:
        mapping[target]()
        return 0
    print(f"Unknown checkpoint: {target} (expected cp1..cp6 or all)", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
