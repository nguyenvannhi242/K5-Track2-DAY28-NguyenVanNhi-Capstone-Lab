# Định nghĩa chỉ số dữ liệu (Lakehouse Gold & Serving)

Tài liệu này chốt định nghĩa thống nhất giữa tầng **Gold** (`gold/account_facts`, `gold/region_summary`), bảng phục vụ **`serving.account_features`**, công cụ **`query_gold`** của `mcp-data`, và câu trả lời của **Agent**.

| Chỉ số | Công thức SQL trên Silver | Ghi chú |
|---|---|---|
| `confirmed_order_count` | `COUNT(*) FILTER (WHERE o.status IN ('confirmed', 'paid'))` | Đếm tất cả đơn hàng đã xác nhận hoặc đã thanh toán của khách hàng (không tính `draft`). |
| `confirmed_total_vnd` | `COALESCE(SUM(o.amount_vnd) FILTER (WHERE o.status IN ('confirmed', 'paid')), 0)` | Tổng giá trị (VND) các đơn hàng có trạng thái `confirmed` hoặc `paid`. |
| `open_credit_requests` | `COUNT(*) FILTER (WHERE r.status = 'submitted')` | Số yêu cầu nâng hạn mức đang ở trạng thái mở (`submitted`). |
| `gold_version` | Phiên bản Delta (`DeltaTable.version()`) của `gold/account_facts` tại thời điểm `publish` | Được ghi đồng bộ vào `serving.account_features.gold_version` và `manifests/latest.json`. |

## Quy tắc nhất quán
1. Mọi truy vấn đọc Gold (`GET /facts/{account_id}`, `GET /gold/region_summary`) đọc chính xác phiên bản `gold_version` đã công bố trong `manifests/latest.json`.
2. Nếu bước `contract` thất bại (HTTP 422), bước `gold` và `publish` không chạy -> `manifests/latest.json` và `serving.account_features` giữ nguyên phiên bản hợp lệ gần nhất.
3. Khách hàng bị xóa (`op = 'd'` trên `crm.accounts`) bị loại khỏi Silver, Gold và xóa khỏi `serving.account_features` trong cùng transaction `publish`.
