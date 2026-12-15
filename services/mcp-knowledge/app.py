"""MCP Knowledge Server (Qdrant role-filtered semantic search via LiteLLM alias `embed`)."""

from __future__ import annotations

import os
import re
from typing import Any

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from shared.jwt_auth import allowed_doc_roles
from shared.mcp_http import (
    CURRENT_TRACEPARENT,
    MCP_TOOL_CALLS_TOTAL,
    authorize_mcp_tool,
    build_mcp_asgi_app,
)

SERVER_NAME = "mcp-knowledge"
LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000")
LITELLM_API_KEY = os.environ["LITELLM_KNOWLEDGE_KEY"]
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")
QDRANT_API_KEY = os.environ["QDRANT_API_KEY"]

VALID_CATEGORIES = {"credit", "order", "data", "ops", "privacy", "agent", "vendor"}
DOC_ID_RE = re.compile(r"^DOC-[A-Z0-9]+-[0-9]+$")

mcp = FastMCP(
    "mcp_knowledge",
    stateless_http=True,
    json_response=True,
    streamable_http_path="/mcp",
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)


def _embed_query(text: str) -> list[float]:
    headers = {
        "Authorization": f"Bearer {LITELLM_API_KEY}",
        "Content-Type": "application/json",
    }
    tp = CURRENT_TRACEPARENT.get()
    if tp:
        headers["traceparent"] = tp

    with httpx.Client(timeout=30.0) as client:
        r = client.post(
            f"{LITELLM_URL}/v1/embeddings",
            headers=headers,
            json={"model": "embed", "input": [text]},
        )
        r.raise_for_status()
        vec = r.json()["data"][0]["embedding"]
        if len(vec) != 384:
            raise RuntimeError(f"Expected 384-dim embedding, got {len(vec)}")
        return vec


@mcp.tool()
def search_documents(
    query: str,
    top_k: int = 5,
    category: str | None = None,
) -> dict[str, Any]:
    """Tìm kiếm ngữ nghĩa trong kho tài liệu chính sách nội bộ (Qdrant `docs`) có lọc theo vai trò người dùng ngay trong truy vấn Qdrant.
    Dùng khi người dùng hỏi về chính sách tín dụng, điều kiện nâng hạn mức, trần phân khúc, quy trình duyệt, đơn hàng, dữ liệu hoặc nhà cung cấp.
    Quyền truy cập: viewer, analyst, admin, research.
    Tham số:
    - query: câu hỏi hoặc từ khóa tìm kiếm bằng tiếng Việt (không rỗng).
    - top_k: số lượng tài liệu trả về (1..10, mặc định 5).
    - category (tùy chọn): lọc danh mục (credit|order|data|ops|privacy|agent|vendor).
    """
    claims = authorize_mcp_tool(SERVER_NAME, "search_documents")
    q = (query or "").strip()
    if not q or len(q) > 2000:
        raise ValueError("query không được rỗng và tối đa 2000 ký tự")
    top_k = max(1, min(int(top_k), 10))
    if category is not None and category.strip():
        cat = category.strip().lower()
        if cat not in VALID_CATEGORIES:
            raise ValueError(f"category phải thuộc {sorted(VALID_CATEGORIES)}")
    else:
        cat = None

    permitted_roles = allowed_doc_roles(claims["role"])
    must_filters: list[dict[str, Any]] = [
        {"key": "min_role", "match": {"any": permitted_roles}},
    ]
    if cat:
        must_filters.append({"key": "category", "match": {"value": cat}})

    vec = _embed_query(q)
    with httpx.Client(timeout=30.0) as client:
        r = client.post(
            f"{QDRANT_URL}/collections/docs/points/search",
            headers={"api-key": QDRANT_API_KEY, "Content-Type": "application/json"},
            json={
                "vector": vec,
                "limit": top_k,
                "with_payload": True,
                "filter": {"must": must_filters},
            },
        )
        r.raise_for_status()
        hits = r.json().get("result", [])

    results = [
        {
            "doc_id": h["payload"]["doc_id"],
            "title": h["payload"]["title"],
            "category": h["payload"]["category"],
            "min_role": h["payload"]["min_role"],
            "score": round(float(h["score"]), 4),
            "content": h["payload"]["content"],
        }
        for h in hits
    ]
    MCP_TOOL_CALLS_TOTAL.labels(server=SERVER_NAME, tool="search_documents", outcome="ok").inc()
    return {
        "role": claims["role"],
        "allowed_min_roles": permitted_roles,
        "count": len(results),
        "documents": results,
    }


@mcp.tool()
def get_document(doc_id: str) -> dict[str, Any]:
    """Đọc toàn văn một tài liệu chính sách theo mã tài liệu `doc_id` (vd: DOC-CREDIT-01, DOC-VENDOR-07) có kiểm tra `min_role` trong Qdrant.
    Quyền truy cập: viewer, analyst, admin, research (chỉ xem được tài liệu có min_role <= vai trò).
    Tham số:
    - doc_id: mã tài liệu đúng định dạng DOC-<NHÓM>-<NN>.
    """
    claims = authorize_mcp_tool(SERVER_NAME, "get_document")
    did = (doc_id or "").strip().upper()
    if not DOC_ID_RE.match(did):
        raise ValueError("doc_id phải đúng định dạng DOC-<NHÓM>-<NN>")

    permitted_roles = allowed_doc_roles(claims["role"])
    with httpx.Client(timeout=30.0) as client:
        r = client.post(
            f"{QDRANT_URL}/collections/docs/points/scroll",
            headers={"api-key": QDRANT_API_KEY, "Content-Type": "application/json"},
            json={
                "limit": 1,
                "with_payload": True,
                "with_vector": False,
                "filter": {
                    "must": [
                        {"key": "doc_id", "match": {"value": did}},
                        {"key": "min_role", "match": {"any": permitted_roles}},
                    ]
                },
            },
        )
        r.raise_for_status()
        pts = r.json().get("result", {}).get("points", [])

    if not pts:
        MCP_TOOL_CALLS_TOTAL.labels(server=SERVER_NAME, tool="get_document", outcome="not_found").inc()
        return {
            "found": False,
            "doc_id": did,
            "message": f"Không tìm thấy tài liệu {did} hoặc vai trò '{claims['role']}' không có quyền xem.",
        }

    p = pts[0]["payload"]
    MCP_TOOL_CALLS_TOTAL.labels(server=SERVER_NAME, tool="get_document", outcome="ok").inc()
    return {
        "found": True,
        "doc_id": p["doc_id"],
        "title": p["title"],
        "category": p["category"],
        "min_role": p["min_role"],
        "content": p["content"],
    }


app = build_mcp_asgi_app(mcp, SERVER_NAME)
