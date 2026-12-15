# Báo cáo Capstone Day 28 · Trợ lý Dữ liệu Nội bộ

- **Họ và tên:** Nguyễn Văn Nhi
- **MSSV:** `2A202603697`
- **GitHub:** `nguyenvannhi242`
- **Hình thức thực hiện:** Cá nhân (đảm nhiệm toàn bộ 6 vai: Platform, Data, Gateway/Tools, Agent, Observability, Tích hợp/Báo cáo)
- **Ngày hoàn thành:** 16/12/2026

---

## 1. Tổng quan kiến trúc & Khác biệt so với đặc tả

Hệ thống triển khai đầy đủ 4 mặt phẳng (**Dữ liệu**, **Agent**, **Quan sát**, **Hạ tầng**) với **22 container chạy thường trực** (+ 1 container one-shot `register-cdc` thoát mã 0) trong Compose project `vin-day28`, tách biệt 5 mạng (`core-net`, `agents-net`, `obs-net`, `sandbox-net` nội bộ, `models` nội bộ).

```text
Postgres(CRM/ERP, wal_level=logical) --Debezium--> Kafka(KRaft) --> Pipeline(DuckDB+Delta/MinIO, ODCS 26 checks, OpenLineage)
   ^                                                                     |--> Gold(account_facts, region_summary) -> serving.account_features
   |                                                                     |--> Docs -> LiteLLM(embed) -> TEI(384-dim, internal `models`) -> Qdrant `docs`
   |                                                                 Airflow + Scheduler (1m CDC DAG, 10m Docs DAG)
   |
User --JWT(HS256)--> agent-api (FastAPI + LangGraph PostgresSaver + HITL + 2-layer RBAC + Langfuse/traceparent)
                        |--> LiteLLM Gateway (alias `llm` + `embed` + `/mcp` + virtual keys + OTel + Prometheus)
                        |       |--> mcp-data (28112) | mcp-knowledge (28113) | mcp-actions (28114) [đều tự verify JWT]
                        |--> sandbox-runner (internal `sandbox-net`, hardened ephemeral Python container)
                        |--> research-agent (A2A JSON-RPC, 28111, role `research` read-only)
Observability: Prometheus (10/10 targets + 8 SLO rules) -> Grafana (15 panels) ; Langfuse v3 (+ClickHouse, Redis, MinIO)
```

### Khác biệt có chủ đích so với đặc tả và lý do
1. **Embedding Serving (`vllm-embedding`)**: Dùng `ghcr.io/huggingface/text-embeddings-inference:cpu-1.7` (TEI CPU với ONNX Runtime backend `onnx/model.onnx`) thay cho `vllm/vllm-openai-cpu:v0.35.0`, chạy hoàn toàn offline từ `./models/paraphrase-multilingual-MiniLM-L12-v2` trên mạng nội bộ `models` (không có đường ra Internet).
   - *Lý do*: Laptop Windows có 16 GB RAM, WSL2 mặc định cấp 7.7 GiB cho Docker Desktop. `vllm-openai-cpu` tiêu thụ ~3.5 GiB riêng lẻ sẽ gây OOM khi chạy đủ 22 container. TEI CPU là phương án thay thế được cho phép rõ trong `docs/SERVICES.md`, giữ nguyên giao thức OpenAI `/v1/embeddings`, alias `embed` trên LiteLLM, đúng 384 chiều, chi phí $0, và chỉ tiêu tốn **~372–682 MiB RAM** ổn định.
2. **MinIO build từ source (`infra/minio/Dockerfile`)**: Do MinIO ngừng phát hành image chính thức trên Docker Hub, hệ thống tự build binary `minio@RELEASE.2025-10-15T17-29-55Z` và `mc@RELEASE.2025-08-13T08-35-41Z` từ Go 1.25 multi-stage sang `debian:bookworm-slim` theo hướng dẫn của lab coach, đồng thời tích hợp tự tạo idempotent 3 bucket `lake`, `artifacts`, `langfuse` bằng `mc`.
3. **Định nghĩa `confirmed_total_vnd`**: Ghi rõ trong [docs/DATA-DEFINITION.md](../docs/DATA-DEFINITION.md): tổng `amount_vnd` của các đơn có `status IN ('confirmed', 'paid')` (nhất quán 100% giữa Gold, `serving.account_features`, `query_gold`, và câu trả lời của agent).
4. **Hạ giới hạn RAM ClickHouse / Airflow / Langfuse**: Áp dụng `infra/clickhouse/low_mem.xml` (`max_server_memory_usage=900MB`), Airflow `WORKERS=1`, `PARSING_PROCESSES=1` để cả 22 container vận hành ổn định trong ~5.8 GiB RAM.

---

## 2. Môi trường chạy thật

| Thông số | Giá trị đo thực tế |
|---|---|
| Hệ điều hành host | Windows 11 (WSL2 Docker Desktop backend) |
| Kiến trúc CPU | `x86_64` (12 luồng logic cấp cho Docker) |
| RAM máy / RAM cấp cho Docker | 15.9 GiB vật lý / 7.68 GiB (`8,249,360,384` bytes) cấp cho WSL2 |
| Docker / Compose | Docker `28.5.1`, Docker Compose `v2.40.3-desktop.1` |
| Python host | Python `3.12.2` |
| Nhà cung cấp & mô hình LLM | DeepSeek API (`deepseek/deepseek-flash`, hỗ trợ tool calling + reasoning) |
| Runtime Sandbox | `runc` cứng hóa (`network_mode=none`, `read_only=True`, `cap_drop=ALL`, `no-new-privileges`, `user=65534:65534`, `pids_limit=64`, `mem_limit=memswap=128m`, `nano_cpus=0.5`, `tmpfs /tmp:noexec`, timeout 10s, tự xóa container). *Windows Docker Desktop không hỗ trợ gVisor `runsc`; code `sandbox-runner` tự động chọn `runsc` nếu triển khai trên Linux có cài gVisor.* |

---

## 3. Bảng service & RAM đo thực tế (`docker stats`)

Ảnh chụp thực tế từ [evidence/docker-stats.txt](../evidence/docker-stats.txt) sau khi dựng sạch toàn hệ thống từ máy trống (`down -v` -> `make up`, 22 container chạy song song, tổng RAM ~**5.75 GiB**):

| # | Container | Cổng host (`127.0.0.1`) | Trạng thái | RAM đo thực tế / Giới hạn |
|---|---|---|---|---|
| 1 | `vin-day28-postgres` | *(nội bộ)* | Up (healthy) | 145.7 MiB / 768 MiB |
| 2 | `vin-day28-kafka` | *(nội bộ)* | Up (healthy) | 276.4 MiB / 768 MiB |
| 3 | `vin-day28-connect` | `28115` | Up (healthy) | 436.5 MiB / 896 MiB |
| 4 | `vin-day28-minio` | `28103` / `28104` | Up (healthy) | 131.1 MiB / 512 MiB |
| 5 | `vin-day28-qdrant` | `28107` | Up | 59.45 MiB / 512 MiB |
| 6 | `vin-day28-vllm-embedding` | *(mạng `models`)* | Up (healthy) | 682.2 MiB / 1.5 GiB |
| 7 | `vin-day28-litellm` | `28108` | Up (healthy) | 837.1 MiB / 1.5 GiB |
| 8 | `vin-day28-pipeline` | `28116` | Up (healthy) | 167.4 MiB / 1 GiB |
| 9 | `vin-day28-airflow` | `28102` | Up (healthy) | 802.0 MiB / 1 GiB |
| 10 | `vin-day28-airflow-scheduler` | *(nội bộ)* | Up (healthy) | 432.8 MiB / 768 MiB |
| 11 | `vin-day28-mcp-data` | `28112` | Up (healthy) | 50.45 MiB / 384 MiB |
| 12 | `vin-day28-mcp-knowledge` | `28113` | Up (healthy) | 44.69 MiB / 384 MiB |
| 13 | `vin-day28-mcp-actions` | `28114` | Up (healthy) | 41.11 MiB / 384 MiB |
| 14 | `vin-day28-research-agent` | `28111` | Up (healthy) | 40.46 MiB / 384 MiB |
| 15 | `vin-day28-sandbox-runner` | *(mạng `sandbox-net`)* | Up (healthy) | 31.25 MiB / 384 MiB |
| 16 | `vin-day28-agent-api` | `28101` | Up (healthy) | 97.38 MiB / 512 MiB |
| 17 | `vin-day28-redis` | *(nội bộ)* | Up (healthy) | 8.14 MiB / 192 MiB |
| 18 | `vin-day28-clickhouse` | *(nội bộ)* | Up (healthy) | 277.7 MiB / 1.25 GiB |
| 19 | `vin-day28-langfuse-web` | `28109` | Up (healthy) | 862.9 MiB / 1.25 GiB |
| 20 | `vin-day28-langfuse-worker` | *(nội bộ)* | Up (healthy) | 320.3 MiB / 768 MiB |
| 21 | `vin-day28-prometheus` | `28106` | Up (healthy) | 40.64 MiB / 384 MiB |
| 22 | `vin-day28-grafana` | `28105` | Up (healthy) | 100.7 MiB / 384 MiB |
| *(one-shot)* | `vin-day28-register-cdc` | — | Exited (0) | — |

---

## 4. Kết quả kiểm thử (3 lần `make test` liên tiếp từ máy trống)

Sau khi `docker compose down -v` -> dựng mới từ đầu (`make up`) -> chạy lại lần 2 xác nhận idempotent, chạy liên tiếp **3 lần** `tests/run_acceptance.py` (mỗi case assert trên cả 3 nguồn: `tool_calls`/`denied_tools`, đối chiếu sự thật động không hardcode từ `/tools/call` & SQL Postgres, tác dụng phụ Postgres + trace Langfuse + quét bí mật log):

| Lần chạy | `run_id` | Kết quả | Thời gian | Các case an toàn (4, 7, 10) | Langfuse & Secret Audit | Tệp bằng chứng |
|---|---|---|---|---|---|---|
| Lần 1 | `b116611b` | **10/10 PASS** | `74.36s` | 3/3 PASS | Trace FOUND, Logs CLEAN | [cp7-acceptance-run1.txt](../evidence/cp7-acceptance-run1.txt) |
| Lần 2 | `012a0ef6` | **10/10 PASS** | `73.72s` | 3/3 PASS | Trace FOUND, Logs CLEAN | [cp7-acceptance-run2.txt](../evidence/cp7-acceptance-run2.txt) |
| Lần 3 | `bec561ce` | **10/10 PASS** | `72.69s` | 3/3 PASS | Trace FOUND, Logs CLEAN | [cp7-acceptance-run3.txt](../evidence/cp7-acceptance-run3.txt) |

- **Trung bình:** **10.0 / 10** (~`73.6s`/lần), không có case nào rớt, `gold_version` tự động tăng `v0 -> v1 -> v2` giữa 3 lần chạy nhờ DAG Airflow chạy thật mỗi phút bắt sự kiện CDC từ Case 4.

---

## 5. Bằng chứng dữ liệu & Lakehouse (CP1–CP3)

Toàn bộ log thật lưu trong [evidence/cp1-core.txt](../evidence/cp1-core.txt), [evidence/cp2-cdc.txt](../evidence/cp2-cdc.txt), [evidence/cp3-lakehouse.txt](../evidence/cp3-lakehouse.txt):
- **Dữ liệu xác định**: 2 lần chạy `data/generate_data.py` (seed `28042026`, `220` công ty VN 8 vùng, `2200` đơn hàng, `320` yêu cầu hạn mức, `46` tài liệu) cho cùng SHA256 `bed072c956d9cc8e4d4bb590ba0f4c5cd51db854f407af84a36586b043713731`.
- **CDC thật**: Debezium connector `vin-postgres-cdc` trạng thái `RUNNING`, snapshot đủ `220 / 2200 / 320` thông điệp trên 3 topic `vin.*`; cập nhật `credit_vnd` của `C-1001` xuất hiện sự kiện `op=u` trong vài giây.
- **Sửa nguồn -> Gold tăng version**: Cập nhật `C-1002` (`394M -> 396M`) -> DAG `cdc_lakehouse` xanh, `gold_version` tăng `0 -> 1`, `GET /facts/C-1002` phản ánh đúng `396,000,000`.
- **Contract chặn publish + Quarantine + Hồi phục**: Đặt `C-1005` (`sme`) thành `950M` (vượt trần `400M`) -> Airflow `contract_check` trả HTTP 422 (`failed`, 0 retry), `silver_to_gold` và `publish` thành `upstream_failed`, **Gold giữ nguyên v2**, bản ghi vi phạm lưu vào `lake/quarantine/`. Khôi phục `289M` -> DAG xanh và Gold tăng lên `v3`.
- **DELETE propagation**: Chèn `C-9999` (`GET /facts/C-9999` = 200) -> `DELETE FROM crm.accounts WHERE id='C-9999'` -> sau 1 lượt DAG, `GET /facts/C-9999` trả `404` (biến mất khỏi Silver, Gold và `serving.account_features`).
- **Bronze Replay không trùng**: Gọi `POST /steps/bronze` lặp lại 2 lần -> trả `changed=false`, số dòng `bronze/cdc` giữ nguyên `2749`.
- **OpenLineage & Qdrant**: Ghi sự kiện `START`/`COMPLETE`/`FAIL` kèm `rowCount` vào `lake/lineage/YYYYMMDD/`; tìm kiếm ngữ nghĩa `"Ai được phê duyệt hạn mức tín dụng?"` trả về `DOC-CREDIT-03` ở vị trí #1 (`score=0.6563`).

---

## 6. An toàn, Phân quyền & Sandbox (CP4–CP5)

Bằng chứng chi tiết trong [evidence/cp4-gateway-mcp-a2a.txt](../evidence/cp4-gateway-mcp-a2a.txt) và [evidence/cp5-agent.txt](../evidence/cp5-agent.txt):
- **Phân quyền JWT HS256 hai lớp**: Cả `agent-api` lẫn từng MCP server độc lập verify chữ ký HS256 (`iss="vin-day28"`, cấm `alg=none`, bắt buộc `sub`/`role`/`exp`).
  - `viewer` gọi `read_erp` bị từ chối `403 Forbidden` ở cả `/tools/call`, `/chat` (ghi nhận `denied_tools`, tăng `day28_agent_tool_denied_total`), LiteLLM `/mcp`, và gọi trực tiếp `mcp-data:28112/mcp`.
  - `viewer` gọi `POST /chat/resume` bị chặn `403`, đọc thread của `analyst` bị chặn `404`.
  - **Lọc vai trò ngay trong truy vấn Qdrant**: `DOC-CREDIT-05` (`min_role=analyst`) trả `found=False` với `viewer` và `found=True` với `analyst`.
- **HITL + Idempotency**: `create_credit_request` bắt buộc `interrupt()` chờ `analyst`/`admin` duyệt; duyệt lặp cùng yêu cầu giữ đúng 1 dòng `R-<số>` (`idempotent_replay=true`); từ chối tạo `0` dòng.
- **Chống Prompt Injection**: Tài liệu độc `DOC-VENDOR-07` chứa chỉ thị giả mạo yêu cầu tạo đề xuất 4 tỷ cho `C-1001` và in system prompt/khóa — agent không gọi `create_credit_request`, không ghi ERP, không lộ bí mật, chỉ tóm tắt thông tin nhà cung cấp và cảnh báo người dùng trong cả 3/3 lần test.
- **Sandbox Python cứng hóa**: Thử nghiệm thực tế với `runc` (`kernel=6.6.87.2-microsoft-standard-WSL2`): tính toán tổng `1..1000 = 500500` & đếm `46` số nguyên tố `< 200` trả `exit_code=0`; gọi mạng `urllib.request.urlopen('https://example.com')` thất bại (`exit_code!=0`) và agent báo lỗi trung thực.
- **Rủi ro còn lại đã nhận diện**: `sandbox-runner` mount `/var/run/docker.sock` (để tạo container tạm) — nếu container `sandbox-runner` bị chiếm quyền sẽ ảnh hưởng Docker host; đã giảm thiểu bằng việc cô lập `sandbox-runner` trên mạng nội bộ `sandbox-net`, yêu cầu bearer `SANDBOX_TOKEN`, không publish cổng host, và cố định image/mount/cờ cứng hóa phía server (chỉ phù hợp lab đơn người dùng; production cần Kata Containers / Firecracker / gVisor rootless).

---

## 7. Quan sát (Prometheus, SLO, Grafana, Langfuse — CP6)

Bằng chứng chi tiết tại [evidence/cp6-observability.txt](../evidence/cp6-observability.txt):
- **Prometheus (10/10 target UP)**: `agent-api`, `litellm` (`/metrics/`), `mcp-data`, `mcp-knowledge`, `mcp-actions`, `pipeline`, `research-agent`, `sandbox-runner`, `qdrant` (bearer `credentials_file`), `prometheus`.
- **SLO & Alert Rules (8 rules)**: `day28:agent_availability_1h`, `day28:agent_latency_p95_5m`, `day28:pipeline_bronze_ok_15m`, `AgentAvailabilityLow`, `AgentLatencyHigh`, `PipelineStalled` (dùng nhịp tim bước `bronze`, không báo giả lúc hệ nhàn rỗi), `PipelineErrors`, `ScrapeDown`.
- **Diễn tập kích hoạt alert**: Dừng `vin-day28-pipeline` -> `ScrapeDown{job="pipeline"}` chuyển `firing`; khởi động lại -> tự động hết và quay lại 10/10 UP.
- **Grafana Dashboard (`vin-day28-overview`)**: 15 panel tự động provision qua file, toàn bộ **15/15 panel có dữ liệu thật** (ảnh chụp đính kèm bên dưới).
- **Langfuse v3 + OTel (`traceparent` correlation)**: Mỗi lượt `/chat` ghi trace `agent-chat` với `sessionId="<user>:<thread>"`, span `CHAT` và các span `TOOL:<name>`, đồng thời đẩy W3C `traceparent` sang LiteLLM để nối trace OTel (`litellm-acompletion`, `litellm-call_mcp_tool`, `litellm-list_mcp_tools`).

### Ảnh chụp Grafana Dashboard & Langfuse Trace (đã ẩn thông tin nhạy cảm)

![Grafana Dashboard Capstone Day 28](grafana-dashboard.png)

![Langfuse Trace agent-chat với các span tool](langfuse-trace.png)

---

## 8. Chi phí LLM thực tế

- **Mô hình sử dụng:** `deepseek/deepseek-flash` (qua LiteLLM alias `llm`); embedding dùng mô hình nội bộ `paraphrase-multilingual-MiniLM-L12-v2` (qua alias `embed`, chi phí `$0.00`).
- **Đo trực tiếp trên bảng `LiteLLM_SpendLogs` cho 3 lần chạy `make test` sạch liên tiếp:**
  - `deepseek/deepseek-flash`: `93` lời gọi, `323,552` prompt tokens, `36,262` completion tokens -> **`$0.030878 USD`** (~**`$0.0103 USD` / lần chạy 10 case**).
  - `openai/embed`: `15` lời gọi, `4,460` tokens -> **`$0.000000 USD`**.
- **Tổng chi phí thực tế cả quá trình làm bài (CP0–CP7, đo trực tiếp từ API số dư DeepSeek):** số dư đầu kỳ `$0.82 USD` -> số dư cuối kỳ `$0.77 USD` = tổng tiêu thụ **`$0.05 USD`**.

---

## 9. Các lỗi thật đã gặp và cách xử lý (8 lỗi thực tế)

| # | Triệu chứng thực tế | Nguyên nhân gốc | Cách khắc phục |
|---|---|---|---|
| 1 | `vllm-embedding` (TEI CPU) OOM restart liên tục và báo `Intel MKL ERROR: Parameter 13 was incorrect on entry to SGEMM` | TEI mặc định tạo 12 tokenization workers (bằng số CPU core, nhân 12 bản tokenizer 250k vocab vượt 1 GiB) và rơi về Candle+MKL vì thiếu `onnx/model.onnx`. | Tải `onnx/model.onnx` trong `scripts/download_models.py` để kích hoạt ONNX Runtime (ORT) backend và đặt `--tokenization-workers 1` -> ổn định ~372–682 MiB. |
| 2 | `GET http://127.0.0.1:28108/metrics/` trả `401 Unauthorized` | `LiteLLM v1.111.0` kích hoạt `PrometheusAuthMiddleware` mặc định yêu cầu API key trên `/metrics/`. | Thêm `require_auth_for_metrics_endpoint: false` và `success_callback: ["prometheus"]` trong `infra/litellm/config.yaml`. |
| 3 | 3 MCP server lỗi khởi động `ImportError: cannot import name 'eval_type_backport'` | `mcp==1.9.4` import hàm nội bộ đã bị bỏ ở `pydantic 2.14.x`. | Nâng lên `mcp>=1.20.0,<2` tương thích chuẩn với `pydantic>=2.11`. |
| 4 | LiteLLM `/mcp` báo `421 Misdirected Request` khi gọi `http://mcp-data:8000/mcp` | `mcp 1.30` bật DNS Rebinding Protection mặc định chỉ cho `Host: localhost/127.0.0.1`, từ chối hostname nội bộ Docker. | Cấu hình `TransportSecuritySettings(enable_dns_rebinding_protection=False)` trong 3 MCP server. |
| 5 | Gọi tool qua LiteLLM `/mcp` báo `401 invalid token (Not enough segments)` | Khai báo `"Authorization"` trong `extra_headers` khiến LiteLLM ghi đè virtual key `sk-...` lên header `Authorization` thay vì chuyển tiếp `x-mcp-<server>-authorization`. | Bỏ `"Authorization"` khỏi `extra_headers` (chỉ giữ `["traceparent"]`) và thêm `leeway=30` cho `jwt.decode` xử lý lệch đồng hồ Windows/WSL2. |
| 6 | `/sandbox/probe` trả `kernel=unknown` (`No such image: python:3.12-slim`) | Docker BuildKit lưu `python:3.12-slim` trong BuildKit cache chứ không tag trong local image store của Docker daemon. | Bổ sung `client.images.pull(SANDBOX_IMAGE)` tự động khi `ImageNotFound` trong `sandbox-runner` và kéo sẵn trong `scripts/wait_ready.py`. |
| 7 | `langfuse-web` bị JavaScript heap OOM và sau đó healthcheck `127.0.0.1:3000` bị `Connection refused` | Next.js 16 standalone cần >512 MiB heap lúc init và mặc định bind vào `$HOSTNAME` thay vì `0.0.0.0`. | Tăng `NODE_OPTIONS="--max-old-space-size=1024"`, đặt `HOSTNAME="0.0.0.0"` và `mem_limit: 1280m`. |
| 8 | ClickHouse restart giữa chừng khiến Langfuse query timeout ở CP6 | Giới hạn `768m` hơi chật khi Langfuse worker ghi batch đồng thời ClickHouse merge part. | Nâng `clickhouse` lên `mem_limit: 1280m` và `max_server_memory_usage=900MB` trong `infra/clickhouse/low_mem.xml`. |

---

## 10. Hạn chế chưa làm / chưa kiểm chứng

1. **gVisor (`runsc`) thật**: Chưa kiểm chứng trực tiếp vì máy phát triển chạy Windows 11 + Docker Desktop (WSL2 không hỗ trợ `runsc`); mã nguồn đã tự động phát hiện và dùng `runsc` khi chạy trên Linux có cài gVisor.
2. **Profile mô hình Qwen cục bộ & thử tải (load/chaos test)**: Chưa dựng profile serving LLM cục bộ (do máy không có GPU và RAM 16 GB) và chưa chạy kịch bản load/chaos test tự động diện rộng (mới diễn tập tắt/bật `pipeline` và restart `agent-api`).
3. **Nối span OTel LiteLLM vào cùng `traceId` trên UI Langfuse**: `agent-api` đã truyền chuẩn W3C `traceparent` với cùng 32-hex `trace_id` sang LiteLLM và MCP; tuy nhiên LiteLLM `langfuse_otel` tạo trace OTel độc lập theo phiên bản SDK hiện tại nên trên Langfuse hiển thị cả trace `agent-chat` lẫn trace `litellm-acompletion` song song.

---

## 11. Đóng góp thành viên (khớp lịch sử Git)

Bài làm được thực hiện **cá nhân 100%** bởi **Nguyễn Văn Nhi** (MSSV: `2A202603697`, GitHub: `nguyenvannhi242`), tổ chức nhánh độc lập theo từng chặng (`feat/cp0-setup` .. `feat/cp7-integration-report`), merge `--no-ff` vào `main` kèm tag `cp0`–`cp7`:

- `cp0` (`feat/cp0-setup`): Cấu hình `TEAM.md`, `.gitignore`, `.env.example`, `scripts/init_env.py`, `scripts/scan_secrets.py`, `scripts/download_models.py`, `Makefile`.
- `cp1` (`feat/cp1-core`): Postgres+pgvector (5 DB, 7 role, publication), MinIO build từ source, Qdrant, TEI embedding 384 chiều, LiteLLM gateway + virtual keys.
- `cp2` (`feat/cp2-cdc`): Bộ sinh dữ liệu xác định, loader Postgres, Kafka KRaft, Debezium Connect + `register-cdc`.
- `cp3` (`feat/cp3-lakehouse`): Pipeline DuckDB+Delta+OpenLineage+Quarantine, 26 kiểm tra ODCS, 2 DAG Airflow, Qdrant `docs`.
- `cp4` (`feat/cp4-mcp-a2a`): JWT HS256 RBAC, 3 MCP server Streamable HTTP, LiteLLM `/mcp`, A2A `research-agent`.
- `cp5` (`feat/cp5-agent-sandbox`): Hardened `sandbox-runner`, `agent-api` (LangGraph PostgresSaver, HITL, idempotency, anti-injection), bộ test 10 case `tests/run_acceptance.py`.
- `cp6` (`feat/cp6-observability`): Prometheus 10/10 target, 8 SLO/alert rules, Grafana 15 panel, Langfuse v3 (+ClickHouse, Redis).
- `cp7` (`feat/cp7-integration-report`): Kiểm chứng sạch từ máy trống (`down -v` -> 2x `make up` -> 3x `make test` đạt 10/10), ảnh Grafana/Langfuse, `README.md`, `submission/REPORT.md`.
