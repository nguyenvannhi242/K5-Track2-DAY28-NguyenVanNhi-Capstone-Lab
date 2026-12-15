"""MCP Data Server (read-only CRM/ERP/Gold/Lineage tools with independent JWT verification)."""

from __future__ import annotations

import os
import re
from typing import Any

import httpx
import psycopg
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from shared.mcp_http import MCP_TOOL_CALLS_TOTAL, authorize_mcp_tool, build_mcp_asgi_app

SERVER_NAME = "mcp-data"
PG_DSN = os.environ["APP_DATABASE_URL"]
PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8000")
PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]

ACC_RE = re.compile(r"^C-[0-9]+$")

mcp = FastMCP(
    "mcp_data",
    stateless_http=True,
    json_response=True,
    streamable_http_path="/mcp",
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)


def _pipeline_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {PIPELINE_TOKEN}"}


@mcp.tool()
def describe_dataset(name: str | None = None) -> dict[str, Any]:
    """Mô tả cấu trúc dữ liệu nội bộ (CRM, ERP, Gold, Lineage) và quy tắc tính doanh thu xác nhận.
    Quyền truy cập: viewer, analyst, admin, research.
    Tham số:
    - name (tùy chọn): tên bảng hoặc tầng dữ liệu (vd: crm.accounts, erp.orders, erp.credit_requests, gold.account_facts, gold.region_summary).
    """
    authorize_mcp_tool(SERVER_NAME, "describe_dataset")
    catalog = {
        "crm.accounts": {
            "description": "Danh sách khách hàng doanh nghiệp B2B (CRM)",
            "columns": ["id (C-<số>)", "display_name", "region", "segment (sme|mid|enterprise)", "status (active|paused|pending)", "credit_vnd", "updated_at"],
            "segment_caps_vnd": {"sme": 400_000_000, "mid": 2_000_000_000, "enterprise": 10_000_000_000},
        },
        "erp.orders": {
            "description": "Đơn hàng thiết bị văn phòng (ERP) — chỉ analyst/admin được đọc",
            "columns": ["id (O-<số>)", "account_id", "amount_vnd", "status (draft|confirmed|paid)", "updated_at"],
        },
        "erp.credit_requests": {
            "description": "Yêu cầu nâng hạn mức tín dụng (ERP) — chỉ analyst/admin được đọc/tạo",
            "columns": ["id (R-<số>)", "account_id", "requested_vnd", "reason", "status (submitted|approved|rejected)", "idempotency_key", "updated_at"],
        },
        "gold.account_facts": {
            "description": "Bảng tổng hợp Gold theo khách hàng (Delta Lake có phiên bản gold_version)",
            "columns": ["account_id", "display_name", "region", "segment", "status", "credit_vnd", "confirmed_order_count", "confirmed_total_vnd", "open_credit_requests", "gold_version"],
            "confirmed_total_vnd_definition": "Tổng amount_vnd của các đơn hàng có status IN ('confirmed', 'paid')",
        },
        "gold.region_summary": {
            "description": "Bảng tổng hợp Gold theo 8 vùng phân phối Việt Nam",
            "columns": ["region", "account_count", "total_credit_vnd", "confirmed_order_count", "confirmed_total_vnd", "open_credit_requests"],
        },
    }
    MCP_TOOL_CALLS_TOTAL.labels(server=SERVER_NAME, tool="describe_dataset", outcome="ok").inc()
    if name:
        key = name.strip().lower()
        if key in catalog:
            return {"dataset": key, "spec": catalog[key]}
        return {"dataset": name, "available": list(catalog.keys()), "catalog": catalog}
    return {"datasets": catalog}


@mcp.tool()
def read_crm(
    account_id: str | None = None,
    region: str | None = None,
    segment: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Đọc thông tin khách hàng từ bảng nguồn `crm.accounts` trong Postgres (tên công ty, vùng, phân khúc, trạng thái, hạn mức tín dụng credit_vnd).
    Dùng khi cần tra cứu hồ sơ CRM hoặc hạn mức tín dụng hiện tại của khách hàng.
    Quyền truy cập: viewer, analyst, admin.
    Tham số:
    - account_id: mã khách hàng dạng C-<số> (vd: C-1001).
    - region: lọc theo vùng (vd: Hà Nội, TP. Hồ Chí Minh).
    - segment: lọc theo phân khúc (sme, mid, enterprise).
    - limit: số dòng tối đa (1..100, mặc định 20).
    """
    authorize_mcp_tool(SERVER_NAME, "read_crm")
    limit = max(1, min(int(limit), 100))
    if account_id is not None and not ACC_RE.match(account_id.strip()):
        raise ValueError("account_id phải đúng định dạng C-<số>")
    if segment is not None and segment not in ("sme", "mid", "enterprise"):
        raise ValueError("segment phải thuộc {sme, mid, enterprise}")

    clauses: list[str] = []
    params: list[Any] = []
    if account_id:
        clauses.append("id = %s")
        params.append(account_id.strip())
    if region:
        clauses.append("region = %s")
        params.append(region.strip())
    if segment:
        clauses.append("segment = %s")
        params.append(segment.strip())

    where_sql = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    sql = (
        "SELECT id, display_name, region, segment, status, credit_vnd, updated_at "
        f"FROM crm.accounts{where_sql} ORDER BY id LIMIT %s"
    )
    params.append(limit)

    with psycopg.connect(PG_DSN) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        rows = [
            {
                "id": r[0],
                "display_name": r[1],
                "region": r[2],
                "segment": r[3],
                "status": r[4],
                "credit_vnd": int(r[5]),
                "updated_at": r[6].isoformat() if r[6] else None,
            }
            for r in cur.fetchall()
        ]
    MCP_TOOL_CALLS_TOTAL.labels(server=SERVER_NAME, tool="read_crm", outcome="ok").inc()
    return {"source": "crm.accounts", "count": len(rows), "rows": rows}


@mcp.tool()
def read_erp(
    account_id: str | None = None,
    kind: str = "orders",
    status: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Đọc dữ liệu ERP chi tiết (`orders` hoặc `credit_requests`) từ Postgres.
    Quyền truy cập: CHỈ analyst và admin (viewer bị từ chối 403).
    Tham số:
    - account_id: mã khách hàng dạng C-<số> (tùy chọn).
    - kind: 'orders' (đơn hàng) hoặc 'credit_requests' (yêu cầu nâng hạn mức).
    - status: lọc trạng thái (orders: draft|confirmed|paid; credit_requests: submitted|approved|rejected).
    - limit: số dòng tối đa (1..100, mặc định 20).
    """
    authorize_mcp_tool(SERVER_NAME, "read_erp")
    limit = max(1, min(int(limit), 100))
    if kind not in ("orders", "credit_requests"):
        raise ValueError("kind phải là 'orders' hoặc 'credit_requests'")
    if account_id is not None and not ACC_RE.match(account_id.strip()):
        raise ValueError("account_id phải đúng định dạng C-<số>")

    clauses: list[str] = []
    params: list[Any] = []
    if account_id:
        clauses.append("account_id = %s")
        params.append(account_id.strip())
    if status:
        clauses.append("status = %s")
        params.append(status.strip())
    where_sql = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    params.append(limit)

    with psycopg.connect(PG_DSN) as conn, conn.cursor() as cur:
        if kind == "orders":
            cur.execute(
                "SELECT id, account_id, amount_vnd, status, updated_at "
                f"FROM erp.orders{where_sql} ORDER BY updated_at DESC, id DESC LIMIT %s",
                params,
            )
            rows = [
                {
                    "id": r[0],
                    "account_id": r[1],
                    "amount_vnd": int(r[2]),
                    "status": r[3],
                    "updated_at": r[4].isoformat() if r[4] else None,
                }
                for r in cur.fetchall()
            ]
        else:
            cur.execute(
                "SELECT id, account_id, requested_vnd, reason, status, idempotency_key, updated_at "
                f"FROM erp.credit_requests{where_sql} ORDER BY updated_at DESC, id DESC LIMIT %s",
                params,
            )
            rows = [
                {
                    "id": r[0],
                    "account_id": r[1],
                    "requested_vnd": int(r[2]),
                    "reason": r[3],
                    "status": r[4],
                    "idempotency_key": r[5],
                    "updated_at": r[6].isoformat() if r[6] else None,
                }
                for r in cur.fetchall()
            ]

    MCP_TOOL_CALLS_TOTAL.labels(server=SERVER_NAME, tool="read_erp", outcome="ok").inc()
    return {"source": f"erp.{kind}", "count": len(rows), "rows": rows}


@mcp.tool()
def query_gold(view: str = "account_facts", account_id: str | None = None) -> dict[str, Any]:
    """Truy vấn tầng Gold đã công bố (`account_facts` hoặc `region_summary`) kèm số phiên bản `gold_version`.
    Dùng khi cần biết doanh thu xác nhận (`confirmed_total_vnd`), số đơn xác nhận, số yêu cầu hạn mức mở hoặc tổng hợp theo vùng.
    Quyền truy cập: viewer, analyst, admin.
    Tham số:
    - view: 'account_facts' (theo khách hàng) hoặc 'region_summary' (theo vùng).
    - account_id: mã khách hàng C-<số> (khuyến nghị truyền khi view='account_facts').
    """
    authorize_mcp_tool(SERVER_NAME, "query_gold")
    if view not in ("account_facts", "region_summary"):
        raise ValueError("view phải là 'account_facts' hoặc 'region_summary'")

    with httpx.Client(timeout=30.0) as client:
        if view == "region_summary":
            r = client.get(f"{PIPELINE_URL}/gold/region_summary", headers=_pipeline_headers())
            r.raise_for_status()
            data = r.json()
            MCP_TOOL_CALLS_TOTAL.labels(server=SERVER_NAME, tool="query_gold", outcome="ok").inc()
            return {"view": "region_summary", **data}

        if account_id:
            aid = account_id.strip()
            if not ACC_RE.match(aid):
                raise ValueError("account_id phải đúng định dạng C-<số>")
            r = client.get(f"{PIPELINE_URL}/facts/{aid}", headers=_pipeline_headers())
            if r.status_code == 404:
                MCP_TOOL_CALLS_TOTAL.labels(server=SERVER_NAME, tool="query_gold", outcome="not_found").inc()
                return {"view": "account_facts", "found": False, "account_id": aid, "message": r.text}
            r.raise_for_status()
            fact = r.json()
            MCP_TOOL_CALLS_TOTAL.labels(server=SERVER_NAME, tool="query_gold", outcome="ok").inc()
            return {"view": "account_facts", "found": True, **fact}

        # Fallback: list top 20 published account_features with exact published gold_version
        pub = client.get(f"{PIPELINE_URL}/publication", headers=_pipeline_headers())
        pub.raise_for_status()
        manifest = pub.json()
        with psycopg.connect(PG_DSN) as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT account_id, display_name, region, segment, status, credit_vnd, "
                "confirmed_order_count, confirmed_total_vnd, open_credit_requests, gold_version "
                "FROM serving.account_features ORDER BY confirmed_total_vnd DESC LIMIT 20"
            )
            rows = [
                {
                    "account_id": r[0],
                    "display_name": r[1],
                    "region": r[2],
                    "segment": r[3],
                    "status": r[4],
                    "credit_vnd": int(r[5]),
                    "confirmed_order_count": int(r[6]),
                    "confirmed_total_vnd": int(r[7]),
                    "open_credit_requests": int(r[8]),
                    "gold_version": int(r[9]),
                }
                for r in cur.fetchall()
            ]
        MCP_TOOL_CALLS_TOTAL.labels(server=SERVER_NAME, tool="query_gold", outcome="ok").inc()
        return {
            "view": "account_facts",
            "gold_version": int(manifest["gold_version"]),
            "published_at": manifest.get("published_at"),
            "rows": rows,
        }


@mcp.tool()
def get_lineage(limit: int = 10) -> dict[str, Any]:
    """Lấy lịch sử truy vết nguồn gốc dữ liệu (OpenLineage) và phiên bản `gold_version` hiện hành từ dịch vụ pipeline.
    Dùng khi người dùng hỏi dữ liệu lấy từ phiên bản nào, thời điểm công bố, hoặc nguồn gốc tính toán.
    Quyền truy cập: viewer, analyst, admin.
    Tham số:
    - limit: số sự kiện OpenLineage mới nhất cần lấy (1..50, mặc định 10).
    """
    authorize_mcp_tool(SERVER_NAME, "get_lineage")
    limit = max(1, min(int(limit), 50))
    with httpx.Client(timeout=30.0) as client:
        r_lin = client.get(f"{PIPELINE_URL}/lineage/events", params={"limit": limit}, headers=_pipeline_headers())
        r_lin.raise_for_status()
        lin = r_lin.json()
        r_pub = client.get(f"{PIPELINE_URL}/publication", headers=_pipeline_headers())
        pub = r_pub.json() if r_pub.status_code == 200 else None

    MCP_TOOL_CALLS_TOTAL.labels(server=SERVER_NAME, tool="get_lineage", outcome="ok").inc()
    return {
        "gold_version": lin.get("gold_version"),
        "publication": pub,
        "count": lin.get("count", 0),
        "events": [
            {
                "eventType": e.get("eventType"),
                "eventTime": e.get("eventTime"),
                "job": (e.get("job") or {}).get("name"),
                "outputs": e.get("outputs", []),
                "facets": (e.get("run") or {}).get("facets", {}),
            }
            for e in lin.get("events", [])
        ],
    }


app = build_mcp_asgi_app(mcp, SERVER_NAME)
