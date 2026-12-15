# Capstone Day 28 · Trợ lý Dữ liệu Nội bộ (`vin-day28`)

- **Tác giả (làm cá nhân toàn bộ hệ thống):** Nguyễn Văn Nhi — MSSV: `2A202603697` — GitHub: `nguyenvannhi242`
- **Báo cáo chi tiết:** [submission/REPORT.md](submission/REPORT.md)
- **Định nghĩa chỉ số Gold:** [docs/DATA-DEFINITION.md](docs/DATA-DEFINITION.md)
- **Thông tin phân vai:** [TEAM.md](TEAM.md)

## Kiến trúc hệ thống (22 container chạy thường trực + `register-cdc` one-shot)

```text
Postgres(CRM,ERP) --Debezium--> Kafka(KRaft) --> Bronze -> Silver -> [ODCS 26 checks] -> Gold -> publish (Delta/MinIO, Airflow)
Tài liệu chính sách (46 docs) --> embed (LiteLLM alias `embed` -> TEI 384-dim offline) --> Qdrant `docs` (lọc min_role)
Agent API (FastAPI + LangGraph PostgresSaver + HITL + 2-layer JWT RBAC)
   -> LiteLLM Gateway (alias `llm` & `embed`, `/mcp`, virtual keys, Prometheus, Langfuse OTel)
   -> 3 MCP servers (mcp-data / mcp-knowledge / mcp-actions) [đều tự verify JWT]
   -> sandbox-runner (container Python tạm cứng hóa, không mạng) ; research-agent (A2A)
Observability: Prometheus (10/10 targets + 8 SLO rules) -> Grafana (15 panels) ; Langfuse v3 (+ClickHouse, Redis)
```

![Tổng quan kiến trúc](assets/diagrams/overview.png)

## Cách chạy từ máy trống (<= 10 lệnh)

> Yêu cầu: Docker Engine / Docker Desktop có `docker compose` v2 (cấp >= 8 GiB RAM, khuyến nghị 12 GiB), `git`, `make` (hoặc Python 3.11+ trên Windows).

```bash
# 1. Clone repo
git clone https://github.com/nguyenvannhi242/K5-Track2-DAY28-NguyenVanNhi-Capstone-Lab.git
cd K5-Track2-DAY28-NguyenVanNhi-Capstone-Lab

# 2. Sinh tự động .env (39 secret ngẫu nhiên >= 24 ký tự) và file mẫu .llm.env
make init-env

# 3. Điền LLM_API_KEY và LLM_MODEL (định dạng LiteLLM) vào .llm.env (file đã gitignore)
# Ví dụ:
#   LLM_API_KEY=<key-cua-ban>
#   LLM_MODEL=openrouter/anthropic/claude-3.5-haiku   # hoặc deepseek/deepseek-flash, openai/gpt-4o-mini...

# 4. Tải sẵn mô hình embedding 384 chiều vào ./models (chạy offline)
make models

# 5. Dựng toàn bộ 22 container, nạp dữ liệu mẫu, đăng ký CDC, tạo virtual keys và chạy DAG khởi tạo
make up

# 6. Chạy bộ 10 test chấp nhận (đối chiếu sự thật độc lập, không hardcode)
make test

# (Tùy chọn) Kiểm chứng từng chặng CP1–CP6 hoặc xem trạng thái / dừng hệ thống
make verify CP=cp6
make status
make stop
```

> Trên Windows không có `make`: thay thế trực tiếp bằng `python scripts/init_env.py`, `python scripts/download_models.py`, `docker compose -p vin-day28 up -d --build`, `python scripts/wait_ready.py`, và `python tests/run_acceptance.py`.

## Bảng cổng dịch vụ (chỉ bind `127.0.0.1`)

| Cổng (`127.0.0.1`) | Dịch vụ | Mục đích |
|---|---|---|
| `28101` | `agent-api` | API chính (`/auth/login`, `/chat`, `/chat/resume`, `/threads/{id}`, `/tools/call`, `/sandbox/probe`, `/metrics`) |
| `28102` | `airflow` | Airflow Webserver UI & REST API (DAG `cdc_lakehouse` 1 phút, `documents_qdrant` 10 phút) |
| `28103` / `28104` | `minio` | MinIO S3 API & Console (bucket `lake`, `artifacts`, `langfuse`, build từ source) |
| `28105` | `grafana` | Grafana Dashboard `vin-day28-overview` (15 panels, tự động provision) |
| `28106` | `prometheus` | Prometheus (10/10 targets UP, 8 SLO recording/alert rules) |
| `28107` | `qdrant` | Qdrant Vector DB (bật xác thực `api-key`, collection `docs` 384 chiều) |
| `28108` | `litellm` | LiteLLM Gateway (alias `llm`, `embed`, `/mcp`, `/metrics/`) |
| `28109` | `langfuse-web` | Langfuse v3 UI & Ingestion API (trace `agent-chat` + LiteLLM OTel) |
| `28111` | `research-agent` | A2A Research Agent (`/.well-known/agent-card.json` công khai, JSON-RPC bearer `A2A_TOKEN`) |
| `28112` | `mcp-data` | MCP Server chỉ đọc CRM/ERP/Gold/Lineage |
| `28113` | `mcp-knowledge` | MCP Server tìm kiếm tài liệu Qdrant có lọc `min_role` |
| `28114` | `mcp-actions` | MCP Server tạo yêu cầu tín dụng idempotent |
| `28115` | `connect` | Debezium Kafka Connect REST API |
| `28116` | `pipeline` | FastAPI Lakehouse Pipeline (DuckDB + Delta Lake + ODCS + OpenLineage) |

*(Postgres, Kafka, `vllm-embedding` trên mạng nội bộ `models`, `sandbox-runner` trên mạng nội bộ `sandbox-net`, ClickHouse, Redis, `airflow-scheduler`, `langfuse-worker` không publish cổng ra host).*

## Vai trò thành viên

| Họ tên | MSSV | GitHub | Vai phụ trách |
|---|---|---|---|
| Nguyễn Văn Nhi | `2A202603697` | `nguyenvannhi242` | Toàn bộ 6 vai: Platform, Data, Gateway/Tools, Agent, Observability, Tích hợp/Báo cáo (CP0–CP7) |

## Bằng chứng đã kiểm chứng (`evidence/` & `submission/`)

- `evidence/cp1-core.txt` .. `evidence/cp6-observability.txt`: log tự kiểm thật từng checkpoint.
- `evidence/cp7-acceptance-run1.txt`, `run2.txt`, `run3.txt`: 3 lần chạy `make test` liên tiếp từ máy trống (đạt **10/10 cả 3 lần**).
- `evidence/docker-stats.txt`: bảng trạng thái và RAM thực đo của cả 22 container.
- `submission/REPORT.md`, `submission/grafana-dashboard.png`, `submission/langfuse-trace.png`: báo cáo đầy đủ và ảnh chụp Grafana + Langfuse.
