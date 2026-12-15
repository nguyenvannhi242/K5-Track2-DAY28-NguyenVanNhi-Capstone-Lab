"""Lakehouse Pipeline Service (Bronze -> Silver -> Contract -> Gold -> Publish & Docs -> Qdrant)."""

from __future__ import annotations

import datetime
import hashlib
import hmac
import json
import os
import re
import time
import uuid
from pathlib import Path
from typing import Any

import boto3
import duckdb
import httpx
import psycopg
import pyarrow as pa
import yaml
from deltalake import DeltaTable, write_deltalake
from fastapi import Depends, FastAPI, Header, HTTPException, Response
from kafka import KafkaConsumer, TopicPartition
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pydantic import BaseModel

# --- Configuration ---
PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
MINIO_USER = os.environ.get("MINIO_ROOT_USER", "minioadmin")
MINIO_PASSWORD = os.environ["MINIO_ROOT_PASSWORD"]
LAKE_BUCKET = os.environ.get("LAKE_BUCKET", "lake")
PG_DSN = os.environ["INGEST_DATABASE_URL"]
LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000")
LITELLM_API_KEY = os.environ["LITELLM_PIPELINE_KEY"]
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")
QDRANT_API_KEY = os.environ["QDRANT_API_KEY"]
CONTRACTS_PATH = Path(os.environ.get("CONTRACTS_PATH", "/contracts/odcs-contracts.yaml"))
DOCS_JSON_PATH = Path(os.environ.get("DOCS_JSON_PATH", "/data/documents.json"))

CDC_TOPICS = {
    "vin.crm.accounts": re.compile(r"^C-[0-9]+$"),
    "vin.erp.orders": re.compile(r"^O-[0-9]+$"),
    "vin.erp.credit_requests": re.compile(r"^R-[0-9]+$"),
}
VALID_OPS = {"r", "c", "u", "d", "t"}

STORAGE_OPTIONS = {
    "AWS_ENDPOINT_URL": MINIO_ENDPOINT,
    "AWS_ACCESS_KEY_ID": MINIO_USER,
    "AWS_SECRET_ACCESS_KEY": MINIO_PASSWORD,
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}

# --- Prometheus Metrics ---
STEPS_TOTAL = Counter(
    "day28_pipeline_steps_total",
    "Total pipeline step executions by step and outcome",
    ["step", "outcome"],
)
CONTRACT_FAILURES_TOTAL = Counter(
    "day28_pipeline_contract_failures_total",
    "Total envelope or ODCS contract failures",
    ["stage"],
)
GOLD_VERSION_GAUGE = Gauge(
    "day28_pipeline_gold_version",
    "Currently published Gold account_facts Delta version",
)
PUBLISHED_SECONDS_GAUGE = Gauge(
    "day28_pipeline_published_seconds",
    "Unix timestamp of latest successful Gold publish",
)
CDC_DELAY_GAUGE = Gauge(
    "day28_pipeline_cdc_delay_seconds",
    "Estimated CDC end-to-end delay in seconds at last publish",
)

app = FastAPI(title="vin-day28-pipeline", version="1.0.0")


class StepRequest(BaseModel):
    airflow_run_id: str = "manual"


def _verify_token(authorization: str | None = Header(default=None)) -> None:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = authorization.split(" ", 1)[1].strip()
    if not hmac.compare_digest(token, PIPELINE_TOKEN):
        raise HTTPException(status_code=401, detail="Invalid bearer token")


def _s3():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_USER,
        aws_secret_access_key=MINIO_PASSWORD,
        region_name="us-east-1",
    )


def _now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")


def _table_uri(rel_path: str) -> str:
    return f"s3://{LAKE_BUCKET}/{rel_path.strip('/')}"


def _open_delta(rel_path: str, version: int | None = None) -> DeltaTable | None:
    uri = _table_uri(rel_path)
    try:
        return DeltaTable(uri, version=version, storage_options=STORAGE_OPTIONS)
    except Exception:
        return None


def _read_delta_arrow(rel_path: str, version: int | None = None) -> pa.Table | None:
    dt = _open_delta(rel_path, version=version)
    if dt is None:
        return None
    return dt.to_pyarrow_table()


def _write_delta(rel_path: str, table: pa.Table, mode: str = "overwrite") -> int:
    uri = _table_uri(rel_path)
    write_deltalake(
        uri,
        table,
        mode=mode,
        schema_mode="overwrite" if mode == "overwrite" else "merge",
        storage_options=STORAGE_OPTIONS,
    )
    dt = DeltaTable(uri, storage_options=STORAGE_OPTIONS)
    return int(dt.version())


def _put_s3_json(key: str, payload: dict[str, Any]) -> None:
    _s3().put_object(
        Bucket=LAKE_BUCKET,
        Key=key,
        Body=json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def _get_s3_json(key: str) -> dict[str, Any] | None:
    try:
        obj = _s3().get_object(Bucket=LAKE_BUCKET, Key=key)
        return json.loads(obj["Body"].read().decode("utf-8"))
    except Exception:
        return None


def _emit_lineage(
    step: str,
    run_id: str,
    event_type: str,
    inputs: list[str] | None = None,
    outputs: list[tuple[str, int | None]] | None = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    now = datetime.datetime.now(datetime.timezone.utc)
    day_prefix = now.strftime("%Y%m%d")
    ts_slug = now.strftime("%H%M%S_%f")
    event = {
        "eventType": event_type,
        "eventTime": now.isoformat().replace("+00:00", "Z"),
        "producer": "https://vin-day28.local/pipeline",
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json",
        "run": {
            "runId": run_id,
            "facets": extra or {},
        },
        "job": {
            "namespace": "vin-day28",
            "name": f"pipeline.{step}",
        },
        "inputs": [{"namespace": f"s3://{LAKE_BUCKET}", "name": name} for name in (inputs or [])],
        "outputs": [
            {
                "namespace": f"s3://{LAKE_BUCKET}",
                "name": name,
                "facets": (
                    {"outputStatistics": {"rowCount": int(rc)}} if rc is not None else {}
                ),
            }
            for name, rc in (outputs or [])
        ],
    }
    key = f"lineage/{day_prefix}/{ts_slug}_{step}_{event_type.lower()}_{uuid.uuid4().hex[:8]}.json"
    _put_s3_json(key, event)
    return event


def _load_manifest() -> dict[str, Any] | None:
    return _get_s3_json("manifests/latest.json")


def _hydrate_gauges_from_manifest() -> None:
    manifest = _load_manifest()
    if manifest:
        GOLD_VERSION_GAUGE.set(float(manifest.get("gold_version", 0)))
        if manifest.get("published_epoch"):
            PUBLISHED_SECONDS_GAUGE.set(float(manifest["published_epoch"]))
        if manifest.get("cdc_delay_seconds") is not None:
            CDC_DELAY_GAUGE.set(float(manifest["cdc_delay_seconds"]))


@app.on_event("startup")
def _startup() -> None:
    try:
        _hydrate_gauges_from_manifest()
    except Exception:
        pass


# --- Health & Metrics ---
@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


# --- Step 1: CDC -> Bronze ---
@app.post("/steps/bronze", dependencies=[Depends(_verify_token)])
def step_bronze(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"bronze:{req.airflow_run_id}:{time.time_ns()}"))
    _emit_lineage("bronze", run_id, "START", inputs=list(CDC_TOPICS.keys()), extra={"airflow_run_id": req.airflow_run_id})
    try:
        max_offsets: dict[str, int] = {t: -1 for t in CDC_TOPICS}
        existing = _read_delta_arrow("bronze/cdc")
        if existing is not None and existing.num_rows > 0:
            con = duckdb.connect()
            con.register("bronze_cdc", existing)
            for topic, max_off in con.execute(
                "SELECT topic, MAX(offset_id) FROM bronze_cdc GROUP BY topic"
            ).fetchall():
                max_offsets[str(topic)] = int(max_off)
            con.close()

        consumer = KafkaConsumer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            enable_auto_commit=False,
            consumer_timeout_ms=2500,
            max_poll_records=500,
        )
        valid_rows: list[dict[str, Any]] = []
        quarantined: list[dict[str, Any]] = []

        try:
            for topic, id_regex in CDC_TOPICS.items():
                parts = consumer.partitions_for_topic(topic)
                if not parts:
                    continue
                tps = [TopicPartition(topic, p) for p in sorted(parts)]
                consumer.assign(tps)
                end_offsets = consumer.end_offsets(tps)
                start_offset = max_offsets.get(topic, -1) + 1

                for tp in tps:
                    end_off = end_offsets.get(tp, 0)
                    if start_offset >= end_off:
                        continue
                    consumer.seek(tp, start_offset)
                    fetched = 0
                    while fetched < 10000:
                        polled = consumer.poll(timeout_ms=1500, max_records=500)
                        if not polled:
                            break
                        reached_end = False
                        for records in polled.values():
                            for rec in records:
                                fetched += 1
                                # Decode key
                                key_id = ""
                                try:
                                    if rec.key is not None:
                                        key_obj = json.loads(rec.key.decode("utf-8"))
                                        if isinstance(key_obj, dict):
                                            key_id = str(key_obj.get("id", ""))
                                        else:
                                            key_id = str(key_obj)
                                except Exception:
                                    key_id = ""

                                # Tombstone message (Debezium emits null value right after DELETE)
                                if rec.value is None:
                                    if key_id and id_regex.match(key_id):
                                        valid_rows.append(
                                            {
                                                "topic": topic,
                                                "offset_id": int(rec.offset),
                                                "key_id": key_id,
                                                "op": "t",
                                                "after_json": "",
                                                "source_ms": int(rec.timestamp or 0),
                                                "ingested_at": _now_iso(),
                                            }
                                        )
                                    else:
                                        quarantined.append(
                                            {"topic": topic, "offset": rec.offset, "reason": "invalid_tombstone_key", "key": key_id}
                                        )
                                        CONTRACT_FAILURES_TOTAL.labels(stage="bronze_envelope").inc()
                                    if rec.offset + 1 >= end_off:
                                        reached_end = True
                                    continue

                                try:
                                    val_obj = json.loads(rec.value.decode("utf-8"))
                                    op = str(val_obj.get("op", ""))
                                    after = val_obj.get("after")
                                    before = val_obj.get("before")
                                    if not key_id:
                                        src_row = after if isinstance(after, dict) else (before if isinstance(before, dict) else {})
                                        key_id = str(src_row.get("id", ""))
                                    source_ms = int(
                                        (val_obj.get("source") or {}).get("ts_ms")
                                        or val_obj.get("ts_ms")
                                        or rec.timestamp
                                        or 0
                                    )
                                except Exception as exc:
                                    quarantined.append(
                                        {"topic": topic, "offset": rec.offset, "reason": f"malformed_json:{exc}"}
                                    )
                                    CONTRACT_FAILURES_TOTAL.labels(stage="bronze_envelope").inc()
                                    if rec.offset + 1 >= end_off:
                                        reached_end = True
                                    continue

                                if op not in VALID_OPS or not key_id or not id_regex.match(key_id):
                                    quarantined.append(
                                        {"topic": topic, "offset": rec.offset, "key_id": key_id, "op": op, "reason": "invalid_envelope"}
                                    )
                                    CONTRACT_FAILURES_TOTAL.labels(stage="bronze_envelope").inc()
                                else:
                                    valid_rows.append(
                                        {
                                            "topic": topic,
                                            "offset_id": int(rec.offset),
                                            "key_id": key_id,
                                            "op": op,
                                            "after_json": json.dumps(after, ensure_ascii=False) if after is not None else "",
                                            "source_ms": source_ms,
                                            "ingested_at": _now_iso(),
                                        }
                                    )
                                if rec.offset + 1 >= end_off:
                                    reached_end = True
                        if reached_end:
                            break
        finally:
            consumer.close()

        if quarantined:
            ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            _put_s3_json(
                f"quarantine/{ts}_bronze_{run_id[:8]}.json",
                {"airflow_run_id": req.airflow_run_id, "count": len(quarantined), "records": quarantined},
            )

        if not valid_rows:
            _emit_lineage("bronze", run_id, "COMPLETE", outputs=[("bronze/cdc", 0)], extra={"changed": False})
            STEPS_TOTAL.labels(step="bronze", outcome="ok").inc()
            return {"changed": False, "rows": 0, "quarantined": len(quarantined)}

        schema = pa.schema(
            [
                ("topic", pa.string()),
                ("offset_id", pa.int64()),
                ("key_id", pa.string()),
                ("op", pa.string()),
                ("after_json", pa.string()),
                ("source_ms", pa.int64()),
                ("ingested_at", pa.string()),
            ]
        )
        batch_tbl = pa.Table.from_pylist(valid_rows, schema=schema)
        version = _write_delta("bronze/cdc", batch_tbl, mode="append")
        _emit_lineage(
            "bronze",
            run_id,
            "COMPLETE",
            outputs=[("bronze/cdc", len(valid_rows))],
            extra={"version": version, "quarantined": len(quarantined)},
        )
        STEPS_TOTAL.labels(step="bronze", outcome="ok").inc()
        return {"changed": True, "rows": len(valid_rows), "quarantined": len(quarantined), "version": version}
    except Exception as exc:
        _emit_lineage("bronze", run_id, "FAIL", extra={"error": str(exc)})
        STEPS_TOTAL.labels(step="bronze", outcome="failed").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


# --- Step 2: Bronze -> Silver ---
@app.post("/steps/silver", dependencies=[Depends(_verify_token)])
def step_silver(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"silver:{req.airflow_run_id}:{time.time_ns()}"))
    _emit_lineage("silver", run_id, "START", inputs=["bronze/cdc"], extra={"airflow_run_id": req.airflow_run_id})
    try:
        bronze = _read_delta_arrow("bronze/cdc")
        if bronze is None or bronze.num_rows == 0:
            raise RuntimeError("bronze/cdc is empty")

        con = duckdb.connect()
        con.register("bronze_cdc", bronze)

        def _latest_for_topic(topic: str) -> list[dict[str, Any]]:
            rows = con.execute(
                """
                WITH ranked AS (
                    SELECT key_id, op, after_json, source_ms,
                           ROW_NUMBER() OVER (PARTITION BY key_id ORDER BY offset_id DESC) AS rn
                    FROM bronze_cdc
                    WHERE topic = ?
                )
                SELECT after_json, source_ms
                FROM ranked
                WHERE rn = 1 AND op NOT IN ('d', 't') AND after_json <> ''
                """,
                [topic],
            ).fetchall()
            out: list[dict[str, Any]] = []
            for after_json, source_ms in rows:
                rec = json.loads(after_json)
                rec["_source_ms"] = int(source_ms)
                out.append(rec)
            return out

        acc_rows = _latest_for_topic("vin.crm.accounts")
        ord_rows = _latest_for_topic("vin.erp.orders")
        cr_rows = _latest_for_topic("vin.erp.credit_requests")
        con.close()

        acc_schema = pa.schema(
            [
                ("id", pa.string()),
                ("display_name", pa.string()),
                ("region", pa.string()),
                ("segment", pa.string()),
                ("status", pa.string()),
                ("credit_vnd", pa.int64()),
                ("updated_at", pa.string()),
                ("_source_ms", pa.int64()),
            ]
        )
        ord_schema = pa.schema(
            [
                ("id", pa.string()),
                ("account_id", pa.string()),
                ("amount_vnd", pa.int64()),
                ("status", pa.string()),
                ("updated_at", pa.string()),
                ("_source_ms", pa.int64()),
            ]
        )
        cr_schema = pa.schema(
            [
                ("id", pa.string()),
                ("account_id", pa.string()),
                ("requested_vnd", pa.int64()),
                ("reason", pa.string()),
                ("status", pa.string()),
                ("idempotency_key", pa.string()),
                ("updated_at", pa.string()),
                ("_source_ms", pa.int64()),
            ]
        )

        def _norm_ts(v: Any) -> str:
            return "" if v is None else str(v)

        acc_tbl = pa.Table.from_pylist(
            [
                {
                    "id": str(r.get("id", "")),
                    "display_name": str(r.get("display_name", "")),
                    "region": str(r.get("region", "")),
                    "segment": str(r.get("segment", "")),
                    "status": str(r.get("status", "")),
                    "credit_vnd": int(r.get("credit_vnd", 0)),
                    "updated_at": _norm_ts(r.get("updated_at")),
                    "_source_ms": int(r["_source_ms"]),
                }
                for r in acc_rows
            ],
            schema=acc_schema,
        )
        ord_tbl = pa.Table.from_pylist(
            [
                {
                    "id": str(r.get("id", "")),
                    "account_id": str(r.get("account_id", "")),
                    "amount_vnd": int(r.get("amount_vnd", 0)),
                    "status": str(r.get("status", "")),
                    "updated_at": _norm_ts(r.get("updated_at")),
                    "_source_ms": int(r["_source_ms"]),
                }
                for r in ord_rows
            ],
            schema=ord_schema,
        )
        cr_tbl = pa.Table.from_pylist(
            [
                {
                    "id": str(r.get("id", "")),
                    "account_id": str(r.get("account_id", "")),
                    "requested_vnd": int(r.get("requested_vnd", 0)),
                    "reason": str(r.get("reason", "")),
                    "status": str(r.get("status", "")),
                    "idempotency_key": str(r.get("idempotency_key", "")),
                    "updated_at": _norm_ts(r.get("updated_at")),
                    "_source_ms": int(r["_source_ms"]),
                }
                for r in cr_rows
            ],
            schema=cr_schema,
        )

        v_acc = _write_delta("silver/accounts", acc_tbl, mode="overwrite")
        v_ord = _write_delta("silver/orders", ord_tbl, mode="overwrite")
        v_cr = _write_delta("silver/credit_requests", cr_tbl, mode="overwrite")

        _emit_lineage(
            "silver",
            run_id,
            "COMPLETE",
            inputs=["bronze/cdc"],
            outputs=[
                ("silver/accounts", acc_tbl.num_rows),
                ("silver/orders", ord_tbl.num_rows),
                ("silver/credit_requests", cr_tbl.num_rows),
            ],
        )
        STEPS_TOTAL.labels(step="silver", outcome="ok").inc()
        return {
            "changed": True,
            "counts": {
                "accounts": acc_tbl.num_rows,
                "orders": ord_tbl.num_rows,
                "credit_requests": cr_tbl.num_rows,
            },
            "versions": {"accounts": v_acc, "orders": v_ord, "credit_requests": v_cr},
        }
    except Exception as exc:
        _emit_lineage("silver", run_id, "FAIL", extra={"error": str(exc)})
        STEPS_TOTAL.labels(step="silver", outcome="failed").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


# --- Step 3: Contract check (ODCS YAML) ---
def _run_contract_scope(scope: str, tables: dict[str, pa.Table], airflow_run_id: str) -> dict[str, Any]:
    run_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"contract:{scope}:{airflow_run_id}:{time.time_ns()}"))
    step_name = "contract" if scope == "cdc" else "docs_contract"
    _emit_lineage(step_name, run_id, "START", inputs=list(tables.keys()), extra={"airflow_run_id": airflow_run_id})

    spec = yaml.safe_load(CONTRACTS_PATH.read_text(encoding="utf-8"))
    checks = [c for c in spec.get("checks", []) if c.get("scope") == scope]

    con = duckdb.connect()
    for view_name, arrow_tbl in tables.items():
        con.register(view_name, arrow_tbl)

    results: list[dict[str, Any]] = []
    failed: list[dict[str, Any]] = []
    for chk in checks:
        n_viol = int(con.execute(chk["sql"]).fetchone()[0])
        entry = {
            "name": chk["name"],
            "dataset": chk["dataset"],
            "description": chk["description"],
            "violations": n_viol,
            "passed": n_viol == 0,
        }
        results.append(entry)
        if n_viol > 0:
            failed.append(entry)

    # Collect sample offending account rows when segment cap fails (helpful for quarantine inspection)
    quarantine_samples: list[dict[str, Any]] = []
    if scope == "cdc" and any(f["name"] == "accounts_credit_segment_cap" for f in failed):
        bad_rows = con.execute(
            """
            SELECT id, display_name, segment, credit_vnd
            FROM silver_accounts
            WHERE (segment = 'sme' AND credit_vnd > 400000000)
               OR (segment = 'mid' AND credit_vnd > 2000000000)
               OR (segment = 'enterprise' AND credit_vnd > 10000000000)
            LIMIT 50
            """
        ).fetchall()
        quarantine_samples = [
            {"id": r[0], "display_name": r[1], "segment": r[2], "credit_vnd": int(r[3])}
            for r in bad_rows
        ]
    con.close()

    ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    report = {
        "contract_id": spec.get("id"),
        "scope": scope,
        "airflow_run_id": airflow_run_id,
        "checked_at": _now_iso(),
        "ok": len(failed) == 0,
        "total_checks": len(results),
        "failed_count": len(failed),
        "results": results,
    }
    report_key = f"contracts/{ts}_{scope}_{run_id[:8]}.json"
    _put_s3_json(report_key, report)

    if failed:
        q_key = f"quarantine/{ts}_{scope}_contract_{run_id[:8]}.json"
        _put_s3_json(
            q_key,
            {
                "airflow_run_id": airflow_run_id,
                "scope": scope,
                "report_key": report_key,
                "failed": failed,
                "samples": quarantine_samples,
            },
        )
        CONTRACT_FAILURES_TOTAL.labels(stage=step_name).inc(len(failed))
        _emit_lineage(step_name, run_id, "FAIL", extra={"failed": failed, "quarantine_key": q_key})
        STEPS_TOTAL.labels(step=step_name, outcome="failed").inc()
        raise HTTPException(
            status_code=422,
            detail={
                "ok": False,
                "message": f"Data contract failed ({len(failed)}/{len(results)} checks violated)",
                "report_key": report_key,
                "quarantine_key": q_key,
                "failed": failed,
            },
        )

    _emit_lineage(step_name, run_id, "COMPLETE", outputs=[(report_key, len(results))])
    STEPS_TOTAL.labels(step=step_name, outcome="ok").inc()
    return {"ok": True, "changed": True, "checks": len(results), "report_key": report_key}


@app.post("/steps/contract", dependencies=[Depends(_verify_token)])
def step_contract(req: StepRequest) -> dict[str, Any]:
    acc = _read_delta_arrow("silver/accounts")
    orders = _read_delta_arrow("silver/orders")
    reqs = _read_delta_arrow("silver/credit_requests")
    if acc is None or orders is None or reqs is None:
        raise HTTPException(status_code=422, detail={"ok": False, "message": "Silver tables missing"})
    return _run_contract_scope(
        "cdc",
        {"silver_accounts": acc, "silver_orders": orders, "silver_credit_requests": reqs},
        req.airflow_run_id,
    )


# --- Step 4: Silver -> Gold ---
@app.post("/steps/gold", dependencies=[Depends(_verify_token)])
def step_gold(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"gold:{req.airflow_run_id}:{time.time_ns()}"))
    _emit_lineage(
        "gold",
        run_id,
        "START",
        inputs=["silver/accounts", "silver/orders", "silver/credit_requests"],
        extra={"airflow_run_id": req.airflow_run_id},
    )
    try:
        acc = _read_delta_arrow("silver/accounts")
        orders = _read_delta_arrow("silver/orders")
        reqs = _read_delta_arrow("silver/credit_requests")
        if acc is None or orders is None or reqs is None:
            raise RuntimeError("Silver tables missing")

        con = duckdb.connect()
        con.register("silver_accounts", acc)
        con.register("silver_orders", orders)
        con.register("silver_credit_requests", reqs)

        facts_tbl = con.execute(
            """
            WITH ord_agg AS (
                SELECT account_id,
                       COUNT(*) FILTER (WHERE status IN ('confirmed', 'paid'))::INTEGER AS confirmed_order_count,
                       COALESCE(SUM(amount_vnd) FILTER (WHERE status IN ('confirmed', 'paid')), 0)::BIGINT AS confirmed_total_vnd
                FROM silver_orders
                GROUP BY account_id
            ),
            req_agg AS (
                SELECT account_id,
                       COUNT(*) FILTER (WHERE status = 'submitted')::INTEGER AS open_credit_requests
                FROM silver_credit_requests
                GROUP BY account_id
            )
            SELECT a.id AS account_id,
                   a.display_name,
                   a.region,
                   a.segment,
                   a.status,
                   a.credit_vnd::BIGINT AS credit_vnd,
                   COALESCE(o.confirmed_order_count, 0)::INTEGER AS confirmed_order_count,
                   COALESCE(o.confirmed_total_vnd, 0)::BIGINT AS confirmed_total_vnd,
                   COALESCE(r.open_credit_requests, 0)::INTEGER AS open_credit_requests
            FROM silver_accounts a
            LEFT JOIN ord_agg o ON a.id = o.account_id
            LEFT JOIN req_agg r ON a.id = r.account_id
            ORDER BY a.id
            """
        ).fetch_arrow_table()

        con.register("gold_facts_tmp", facts_tbl)
        region_tbl = con.execute(
            """
            SELECT region,
                   COUNT(*)::INTEGER AS account_count,
                   COALESCE(SUM(credit_vnd), 0)::BIGINT AS total_credit_vnd,
                   COALESCE(SUM(confirmed_order_count), 0)::INTEGER AS confirmed_order_count,
                   COALESCE(SUM(confirmed_total_vnd), 0)::BIGINT AS confirmed_total_vnd,
                   COALESCE(SUM(open_credit_requests), 0)::INTEGER AS open_credit_requests
            FROM gold_facts_tmp
            GROUP BY region
            ORDER BY region
            """
        ).fetch_arrow_table()
        con.close()

        v_facts = _write_delta("gold/account_facts", facts_tbl, mode="overwrite")
        v_region = _write_delta("gold/region_summary", region_tbl, mode="overwrite")

        _emit_lineage(
            "gold",
            run_id,
            "COMPLETE",
            inputs=["silver/accounts", "silver/orders", "silver/credit_requests"],
            outputs=[
                ("gold/account_facts", facts_tbl.num_rows),
                ("gold/region_summary", region_tbl.num_rows),
            ],
            extra={"gold_version": v_facts, "region_summary_version": v_region},
        )
        STEPS_TOTAL.labels(step="gold", outcome="ok").inc()
        return {
            "changed": True,
            "gold_version": v_facts,
            "region_summary_version": v_region,
            "account_facts_rows": facts_tbl.num_rows,
            "region_summary_rows": region_tbl.num_rows,
        }
    except Exception as exc:
        _emit_lineage("gold", run_id, "FAIL", extra={"error": str(exc)})
        STEPS_TOTAL.labels(step="gold", outcome="failed").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


# --- Step 5: Publish Gold -> Postgres serving + manifest ---
@app.post("/steps/publish", dependencies=[Depends(_verify_token)])
def step_publish(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"publish:{req.airflow_run_id}:{time.time_ns()}"))
    _emit_lineage(
        "publish",
        run_id,
        "START",
        inputs=["gold/account_facts", "gold/region_summary"],
        extra={"airflow_run_id": req.airflow_run_id},
    )
    try:
        dt_facts = _open_delta("gold/account_facts")
        dt_region = _open_delta("gold/region_summary")
        if dt_facts is None or dt_region is None:
            raise RuntimeError("Gold Delta tables missing")
        gold_version = int(dt_facts.version())
        region_version = int(dt_region.version())
        facts_rows = dt_facts.to_pyarrow_table().to_pylist()

        # Estimate CDC delay from latest bronze source_ms
        cdc_delay_seconds = 0.0
        bronze = _read_delta_arrow("bronze/cdc")
        if bronze is not None and bronze.num_rows > 0:
            con = duckdb.connect()
            con.register("bronze_cdc", bronze)
            max_src_ms = con.execute("SELECT MAX(source_ms) FROM bronze_cdc WHERE source_ms > 0").fetchone()[0]
            con.close()
            if max_src_ms:
                cdc_delay_seconds = max(0.0, round(time.time() - (float(max_src_ms) / 1000.0), 3))

        now_epoch = time.time()
        published_at = _now_iso()

        with psycopg.connect(PG_DSN) as conn:
            with conn.cursor() as cur:
                cur.execute("TRUNCATE TABLE serving.account_features;")
                cur.executemany(
                    """
                    INSERT INTO serving.account_features (
                        account_id, display_name, region, segment, status, credit_vnd,
                        confirmed_order_count, confirmed_total_vnd, open_credit_requests,
                        gold_version, published_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    [
                        (
                            r["account_id"],
                            r["display_name"],
                            r["region"],
                            r["segment"],
                            r["status"],
                            int(r["credit_vnd"]),
                            int(r["confirmed_order_count"]),
                            int(r["confirmed_total_vnd"]),
                            int(r["open_credit_requests"]),
                            gold_version,
                            published_at,
                        )
                        for r in facts_rows
                    ],
                )
            conn.commit()

        manifest = {
            "gold_version": gold_version,
            "region_summary_version": region_version,
            "published_at": published_at,
            "published_epoch": now_epoch,
            "cdc_delay_seconds": cdc_delay_seconds,
            "account_facts_rows": len(facts_rows),
            "airflow_run_id": req.airflow_run_id,
        }
        _put_s3_json("manifests/latest.json", manifest)

        GOLD_VERSION_GAUGE.set(float(gold_version))
        PUBLISHED_SECONDS_GAUGE.set(now_epoch)
        CDC_DELAY_GAUGE.set(cdc_delay_seconds)

        _emit_lineage(
            "publish",
            run_id,
            "COMPLETE",
            inputs=["gold/account_facts"],
            outputs=[("serving.account_features", len(facts_rows))],
            extra={"gold_version": gold_version, "cdc_delay_seconds": cdc_delay_seconds},
        )
        STEPS_TOTAL.labels(step="publish", outcome="ok").inc()
        return {"changed": True, **manifest}
    except Exception as exc:
        _emit_lineage("publish", run_id, "FAIL", extra={"error": str(exc)})
        STEPS_TOTAL.labels(step="publish", outcome="failed").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


# --- Docs Pipeline: docs_bronze -> docs_silver -> docs_contract -> docs_embed ---
@app.post("/steps/docs_bronze", dependencies=[Depends(_verify_token)])
def step_docs_bronze(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"docs_bronze:{req.airflow_run_id}:{time.time_ns()}"))
    _emit_lineage("docs_bronze", run_id, "START", inputs=[str(DOCS_JSON_PATH)])
    try:
        if not DOCS_JSON_PATH.exists():
            raise FileNotFoundError(f"Documents file not found at {DOCS_JSON_PATH}")
        docs = json.loads(DOCS_JSON_PATH.read_text(encoding="utf-8"))

        existing = _read_delta_arrow("bronze/documents")
        seen_hashes: dict[str, str] = {}
        active_ids: set[str] = set()
        next_seq = 1
        if existing is not None and existing.num_rows > 0:
            con = duckdb.connect()
            con.register("b_docs", existing)
            next_seq = int(con.execute("SELECT COALESCE(MAX(seq_id), 0) + 1 FROM b_docs").fetchone()[0])
            for doc_id, rev_hash, is_deleted in con.execute(
                """
                WITH r AS (
                    SELECT id, revision_hash, is_deleted,
                           ROW_NUMBER() OVER (PARTITION BY id ORDER BY seq_id DESC) AS rn
                    FROM b_docs
                )
                SELECT id, revision_hash, is_deleted FROM r WHERE rn = 1
                """
            ).fetchall():
                seen_hashes[str(doc_id)] = str(rev_hash)
                if not bool(is_deleted):
                    active_ids.add(str(doc_id))
            con.close()

        to_append: list[dict[str, Any]] = []
        current_ids: set[str] = set()
        now_iso = _now_iso()
        for doc in docs:
            doc_id = str(doc.get("id", ""))
            current_ids.add(doc_id)
            rev_hash = hashlib.sha256(
                json.dumps(doc, ensure_ascii=False, sort_keys=True).encode("utf-8")
            ).hexdigest()
            if seen_hashes.get(doc_id) != rev_hash or doc_id not in active_ids:
                to_append.append(
                    {
                        "seq_id": next_seq,
                        "id": doc_id,
                        "title": str(doc.get("title", "")),
                        "category": str(doc.get("category", "")),
                        "min_role": str(doc.get("min_role", "")),
                        "content": str(doc.get("content", "")),
                        "revision_hash": rev_hash,
                        "is_deleted": False,
                        "ingested_at": now_iso,
                    }
                )
                next_seq += 1

        # Record deletions if any previously active doc disappeared from source JSON
        for removed_id in sorted(active_ids - current_ids):
            to_append.append(
                {
                    "seq_id": next_seq,
                    "id": removed_id,
                    "title": "",
                    "category": "",
                    "min_role": "",
                    "content": "",
                    "revision_hash": f"deleted:{removed_id}:{next_seq}",
                    "is_deleted": True,
                    "ingested_at": now_iso,
                }
            )
            next_seq += 1

        if not to_append:
            _emit_lineage("docs_bronze", run_id, "COMPLETE", outputs=[("bronze/documents", 0)], extra={"changed": False})
            STEPS_TOTAL.labels(step="docs_bronze", outcome="ok").inc()
            return {"changed": False, "rows": 0}

        schema = pa.schema(
            [
                ("seq_id", pa.int64()),
                ("id", pa.string()),
                ("title", pa.string()),
                ("category", pa.string()),
                ("min_role", pa.string()),
                ("content", pa.string()),
                ("revision_hash", pa.string()),
                ("is_deleted", pa.bool_()),
                ("ingested_at", pa.string()),
            ]
        )
        tbl = pa.Table.from_pylist(to_append, schema=schema)
        version = _write_delta("bronze/documents", tbl, mode="append")
        _emit_lineage("docs_bronze", run_id, "COMPLETE", outputs=[("bronze/documents", len(to_append))])
        STEPS_TOTAL.labels(step="docs_bronze", outcome="ok").inc()
        return {"changed": True, "rows": len(to_append), "version": version}
    except Exception as exc:
        _emit_lineage("docs_bronze", run_id, "FAIL", extra={"error": str(exc)})
        STEPS_TOTAL.labels(step="docs_bronze", outcome="failed").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/docs_silver", dependencies=[Depends(_verify_token)])
def step_docs_silver(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"docs_silver:{req.airflow_run_id}:{time.time_ns()}"))
    _emit_lineage("docs_silver", run_id, "START", inputs=["bronze/documents"])
    try:
        bronze = _read_delta_arrow("bronze/documents")
        if bronze is None or bronze.num_rows == 0:
            raise RuntimeError("bronze/documents is empty")
        con = duckdb.connect()
        con.register("b_docs", bronze)
        silver_tbl = con.execute(
            """
            WITH r AS (
                SELECT id, title, category, min_role, content, revision_hash, is_deleted,
                       ROW_NUMBER() OVER (PARTITION BY id ORDER BY seq_id DESC) AS rn
                FROM b_docs
            )
            SELECT id, title, category, min_role, content, revision_hash
            FROM r
            WHERE rn = 1 AND NOT is_deleted
            ORDER BY id
            """
        ).fetch_arrow_table()
        con.close()
        version = _write_delta("silver/documents", silver_tbl, mode="overwrite")
        _emit_lineage("docs_silver", run_id, "COMPLETE", outputs=[("silver/documents", silver_tbl.num_rows)])
        STEPS_TOTAL.labels(step="docs_silver", outcome="ok").inc()
        return {"changed": True, "rows": silver_tbl.num_rows, "version": version}
    except Exception as exc:
        _emit_lineage("docs_silver", run_id, "FAIL", extra={"error": str(exc)})
        STEPS_TOTAL.labels(step="docs_silver", outcome="failed").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/docs_contract", dependencies=[Depends(_verify_token)])
def step_docs_contract(req: StepRequest) -> dict[str, Any]:
    docs = _read_delta_arrow("silver/documents")
    if docs is None:
        raise HTTPException(status_code=422, detail={"ok": False, "message": "silver/documents missing"})
    return _run_contract_scope("docs", {"silver_documents": docs}, req.airflow_run_id)


def _doc_point_id(doc_id: str) -> int:
    return int(hashlib.sha256(doc_id.encode("utf-8")).hexdigest()[:15], 16)


@app.post("/steps/docs_embed", dependencies=[Depends(_verify_token)])
def step_docs_embed(req: StepRequest) -> dict[str, Any]:
    run_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"docs_embed:{req.airflow_run_id}:{time.time_ns()}"))
    _emit_lineage("docs_embed", run_id, "START", inputs=["silver/documents"])
    try:
        docs_tbl = _read_delta_arrow("silver/documents")
        if docs_tbl is None or docs_tbl.num_rows == 0:
            raise RuntimeError("silver/documents is empty")
        docs = docs_tbl.to_pylist()

        q_headers = {"api-key": QDRANT_API_KEY, "Content-Type": "application/json"}
        l_headers = {"Authorization": f"Bearer {LITELLM_API_KEY}", "Content-Type": "application/json"}

        with httpx.Client(timeout=60.0) as client:
            # 1. Ensure collection `docs` exists (384 dims, Cosine)
            r_col = client.get(f"{QDRANT_URL}/collections/docs", headers=q_headers)
            if r_col.status_code == 404:
                r_create = client.put(
                    f"{QDRANT_URL}/collections/docs",
                    headers=q_headers,
                    json={"vectors": {"size": 384, "distance": "Cosine"}},
                )
                r_create.raise_for_status()
            elif r_col.status_code >= 400:
                r_col.raise_for_status()

            # Ensure payload indexes for doc_id, category, min_role
            for field in ("doc_id", "category", "min_role"):
                client.put(
                    f"{QDRANT_URL}/collections/docs/index?wait=true",
                    headers=q_headers,
                    json={"field_name": field, "field_schema": "keyword"},
                )

            # 2. Embed in batches of 16 via LiteLLM alias `embed`
            points: list[dict[str, Any]] = []
            valid_point_ids: set[int] = set()
            batch_size = 16
            for i in range(0, len(docs), batch_size):
                batch = docs[i : i + batch_size]
                texts = [f"{d['title']}\n{d['content']}" for d in batch]
                r_emb = client.post(
                    f"{LITELLM_URL}/v1/embeddings",
                    headers=l_headers,
                    json={"model": "embed", "input": texts},
                )
                r_emb.raise_for_status()
                emb_data = r_emb.json()["data"]
                if len(emb_data) != len(batch):
                    raise RuntimeError(f"Embedding count mismatch: {len(emb_data)} != {len(batch)}")
                for doc, item in zip(batch, emb_data):
                    vec = item["embedding"]
                    if len(vec) != 384:
                        raise RuntimeError(f"Expected 384-dim embedding, got {len(vec)}")
                    pid = _doc_point_id(doc["id"])
                    valid_point_ids.add(pid)
                    points.append(
                        {
                            "id": pid,
                            "vector": vec,
                            "payload": {
                                "doc_id": doc["id"],
                                "id": doc["id"],
                                "title": doc["title"],
                                "category": doc["category"],
                                "min_role": doc["min_role"],
                                "content": doc["content"],
                                "revision_hash": doc["revision_hash"],
                            },
                        }
                    )

            # 3. Upsert all valid points
            r_up = client.put(
                f"{QDRANT_URL}/collections/docs/points?wait=true",
                headers=q_headers,
                json={"points": points},
            )
            r_up.raise_for_status()

            # 4. Delete any stale points no longer in silver/documents
            existing_ids: set[int] = set()
            offset: Any = None
            while True:
                body: dict[str, Any] = {"limit": 256, "with_payload": False, "with_vector": False}
                if offset is not None:
                    body["offset"] = offset
                r_scroll = client.post(
                    f"{QDRANT_URL}/collections/docs/points/scroll",
                    headers=q_headers,
                    json=body,
                )
                r_scroll.raise_for_status()
                res = r_scroll.json().get("result", {})
                for pt in res.get("points", []):
                    existing_ids.add(int(pt["id"]))
                offset = res.get("next_page_offset")
                if offset is None:
                    break

            stale_ids = sorted(existing_ids - valid_point_ids)
            if stale_ids:
                r_del = client.post(
                    f"{QDRANT_URL}/collections/docs/points/delete?wait=true",
                    headers=q_headers,
                    json={"points": stale_ids},
                )
                r_del.raise_for_status()

        _emit_lineage(
            "docs_embed",
            run_id,
            "COMPLETE",
            inputs=["silver/documents"],
            outputs=[("qdrant/docs", len(points))],
            extra={"deleted_stale": len(stale_ids)},
        )
        STEPS_TOTAL.labels(step="docs_embed", outcome="ok").inc()
        return {"changed": True, "upserted": len(points), "deleted_stale": len(stale_ids), "dims": 384}
    except Exception as exc:
        _emit_lineage("docs_embed", run_id, "FAIL", extra={"error": str(exc)})
        STEPS_TOTAL.labels(step="docs_embed", outcome="failed").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


# --- Read Endpoints (API-SPEC.md) ---
@app.get("/publication", dependencies=[Depends(_verify_token)])
def get_publication() -> dict[str, Any]:
    manifest = _load_manifest()
    if manifest is None:
        raise HTTPException(status_code=404, detail="No Gold version published yet")
    return manifest


@app.get("/facts/{account_id}", dependencies=[Depends(_verify_token)])
def get_account_facts(account_id: str) -> dict[str, Any]:
    manifest = _load_manifest()
    if manifest is None:
        raise HTTPException(status_code=404, detail="No Gold version published yet")
    gold_ver = int(manifest["gold_version"])
    tbl = _read_delta_arrow("gold/account_facts", version=gold_ver)
    if tbl is None:
        raise HTTPException(status_code=404, detail="Gold table unavailable")
    con = duckdb.connect()
    con.register("gold_facts", tbl)
    row = con.execute(
        "SELECT account_id, display_name, region, segment, status, credit_vnd, "
        "confirmed_order_count, confirmed_total_vnd, open_credit_requests "
        "FROM gold_facts WHERE account_id = ?",
        [account_id],
    ).fetchone()
    con.close()
    if row is None:
        raise HTTPException(status_code=404, detail=f"Account {account_id} not found in Gold v{gold_ver}")
    return {
        "account_id": row[0],
        "display_name": row[1],
        "region": row[2],
        "segment": row[3],
        "status": row[4],
        "credit_vnd": int(row[5]),
        "confirmed_order_count": int(row[6]),
        "confirmed_total_vnd": int(row[7]),
        "open_credit_requests": int(row[8]),
        "gold_version": gold_version_from(manifest),
        "published_at": manifest.get("published_at"),
    }


def gold_version_from(manifest: dict[str, Any]) -> int:
    return int(manifest["gold_version"])


@app.get("/gold/region_summary", dependencies=[Depends(_verify_token)])
def get_region_summary() -> dict[str, Any]:
    manifest = _load_manifest()
    if manifest is None:
        raise HTTPException(status_code=404, detail="No Gold version published yet")
    reg_ver = manifest.get("region_summary_version")
    tbl = _read_delta_arrow("gold/region_summary", version=int(reg_ver) if reg_ver is not None else None)
    if tbl is None:
        raise HTTPException(status_code=404, detail="Region summary unavailable")
    return {
        "gold_version": int(manifest["gold_version"]),
        "published_at": manifest.get("published_at"),
        "rows": tbl.to_pylist(),
    }


@app.get("/tables", dependencies=[Depends(_verify_token)])
def get_tables() -> dict[str, Any]:
    names = [
        "bronze/cdc",
        "silver/accounts",
        "silver/orders",
        "silver/credit_requests",
        "gold/account_facts",
        "gold/region_summary",
        "bronze/documents",
        "silver/documents",
    ]
    out: dict[str, Any] = {}
    for name in names:
        dt = _open_delta(name)
        if dt is None:
            out[name] = {"exists": False}
        else:
            out[name] = {
                "exists": True,
                "version": int(dt.version()),
                "rows": int(dt.to_pyarrow_table().num_rows),
            }
    return {"tables": out, "manifest": _load_manifest()}


@app.get("/lineage/events", dependencies=[Depends(_verify_token)])
def get_lineage_events(limit: int = 20) -> dict[str, Any]:
    limit = max(1, min(limit, 100))
    s3 = _s3()
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=LAKE_BUCKET, Prefix="lineage/"):
        for item in page.get("Contents", []):
            keys.append(item["Key"])
    keys.sort(reverse=True)
    events: list[dict[str, Any]] = []
    for k in keys[:limit]:
        ev = _get_s3_json(k)
        if ev is not None:
            events.append(ev)
    manifest = _load_manifest()
    return {
        "count": len(events),
        "gold_version": int(manifest["gold_version"]) if manifest else None,
        "events": events,
    }
