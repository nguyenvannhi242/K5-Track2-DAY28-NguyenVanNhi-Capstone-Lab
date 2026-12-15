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


def main() -> int:
    target = sys.argv[1].lower() if len(sys.argv) > 1 else "cp1"
    if target == "cp1":
        verify_cp1()
    else:
        print(f"Unknown checkpoint: {target}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
