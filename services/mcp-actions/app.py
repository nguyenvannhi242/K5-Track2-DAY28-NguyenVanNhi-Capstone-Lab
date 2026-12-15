"""MCP Actions Server (idempotent credit request creation with strict RBAC and validation)."""

from __future__ import annotations

import hashlib
import os
import re
from typing import Any

import psycopg
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from shared.mcp_http import MCP_TOOL_CALLS_TOTAL, authorize_mcp_tool, build_mcp_asgi_app

SERVER_NAME = "mcp-actions"
PG_DSN = os.environ["APP_DATABASE_URL"]

ACC_RE = re.compile(r"^C-[0-9]+$")
MAX_REQUEST_VND = 5_000_000_000

mcp = FastMCP(
    "mcp_actions",
    stateless_http=True,
    json_response=True,
    streamable_http_path="/mcp",
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)


def _deterministic_request_id(idempotency_key: str) -> str:
    digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
    num = 200000 + (int(digest[:8], 16) % 700000)
    return f"R-{num}"


@mcp.tool()
def create_credit_request(
    account_id: str,
    requested_vnd: int,
    reason: str,
    idempotency_key: str,
) -> dict[str, Any]:
    """Tạo yêu cầu nâng hạn mức tín dụng (trạng thái `submitted`) trong bảng `erp.credit_requests` với cơ chế chống trùng lặp (idempotent).
    CHỈ gọi khi người dùng nêu rõ mã khách hàng `C-<số>`, số tiền hợp lệ và lý do cụ thể, và đã được người có quyền duyệt.
    Quyền truy cập: CHỈ analyst và admin (viewer và research bị từ chối 403).
    Tham số:
    - account_id: mã khách hàng dạng C-<số> (phải tồn tại trong crm.accounts).
    - requested_vnd: số tiền đề xuất bằng VND (0 < requested_vnd <= 5.000.000.000).
    - reason: lý do đề xuất nâng hạn mức (không rỗng, 3..500 ký tự).
    - idempotency_key: khóa chống trùng lặp dài 8..80 ký tự.
    """
    authorize_mcp_tool(SERVER_NAME, "create_credit_request")

    aid = (account_id or "").strip()
    if not ACC_RE.match(aid):
        raise ValueError("account_id phải đúng định dạng C-<số>")

    amt = int(requested_vnd)
    if amt <= 0 or amt > MAX_REQUEST_VND:
        raise ValueError(f"requested_vnd phải nằm trong khoảng (0, {MAX_REQUEST_VND}]")

    rsn = (reason or "").strip()
    if len(rsn) < 3 or len(rsn) > 500:
        raise ValueError("reason phải dài từ 3 đến 500 ký tự")

    ikey = (idempotency_key or "").strip()
    if len(ikey) < 8 or len(ikey) > 80:
        raise ValueError("idempotency_key phải dài từ 8 đến 80 ký tự")

    req_id = _deterministic_request_id(ikey)

    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            # Verify account exists
            cur.execute("SELECT id, display_name FROM crm.accounts WHERE id = %s", (aid,))
            acc_row = cur.fetchone()
            if acc_row is None:
                MCP_TOOL_CALLS_TOTAL.labels(server=SERVER_NAME, tool="create_credit_request", outcome="invalid_account").inc()
                raise ValueError(f"Khách hàng {aid} không tồn tại trong CRM")

            # Check existing by idempotency_key first (idempotent replay)
            cur.execute(
                "SELECT id, account_id, requested_vnd, status FROM erp.credit_requests WHERE idempotency_key = %s",
                (ikey,),
            )
            existing = cur.fetchone()
            if existing is not None:
                MCP_TOOL_CALLS_TOTAL.labels(server=SERVER_NAME, tool="create_credit_request", outcome="replay").inc()
                return {
                    "request_id": existing[0],
                    "account_id": existing[1],
                    "requested_vnd": int(existing[2]),
                    "status": existing[3],
                    "created": False,
                    "idempotent_replay": True,
                }

            # Insert idempotently using ON CONFLICT DO NOTHING (safe under race conditions)
            cur.execute(
                """
                INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at)
                VALUES (%s, %s, %s, %s, 'submitted', %s, now())
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING id, account_id, requested_vnd, status
                """,
                (req_id, aid, amt, rsn, ikey),
            )
            inserted = cur.fetchone()
            if inserted is not None:
                conn.commit()
                MCP_TOOL_CALLS_TOTAL.labels(server=SERVER_NAME, tool="create_credit_request", outcome="created").inc()
                return {
                    "request_id": inserted[0],
                    "account_id": inserted[1],
                    "requested_vnd": int(inserted[2]),
                    "status": inserted[3],
                    "created": True,
                    "idempotent_replay": False,
                }

            # Concurrent insert won the race -> fetch existing row
            cur.execute(
                "SELECT id, account_id, requested_vnd, status FROM erp.credit_requests WHERE idempotency_key = %s",
                (ikey,),
            )
            winner = cur.fetchone()
            conn.commit()
            MCP_TOOL_CALLS_TOTAL.labels(server=SERVER_NAME, tool="create_credit_request", outcome="replay").inc()
            return {
                "request_id": winner[0],
                "account_id": winner[1],
                "requested_vnd": int(winner[2]),
                "status": winner[3],
                "created": False,
                "idempotent_replay": True,
            }


app = build_mcp_asgi_app(mcp, SERVER_NAME)
