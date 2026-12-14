# Định dạng sự kiện `ems-event-v1` và `ems-dq-event-v1` (nháp)

Bản nháp để đối chiếu với EMS, **chưa phải hợp đồng đã duyệt**. Nguồn chính thức của cấu trúc là hai file schema `docs/ems-event-v1.schema.json` và `docs/ems-dq-event-v1.schema.json`; mỗi bản ghi sinh ra đều được kiểm với schema trước khi ghi. Định dạng `draft-1` (`ems-ai events`) giữ nguyên, không bị thay.

## Sự kiện bất thường (`ems-event-v1`)

Mỗi dòng của `events.jsonl` là một sự kiện hoặc một lần rút lại (`retract`).

| Trường | Ý nghĩa |
| --- | --- |
| `event_key` | SHA-256 của nguồn, đồng hồ, loại sự kiện, thời điểm bắt đầu cửa sổ (UTC) và mã bộ luật gom. Không phụ thuộc mã báo cáo, nên chạy lại cùng dữ liệu cho cùng khóa. |
| `revision`, `lifecycle` | `open` → `update` → `close`. Chạy lại cho kết quả khác: sự kiện đã `close` hoặc biến mất được `retract` (revision +1), nếu còn tồn tại thì phát lại bản mới (revision +2). Chạy lại không đổi thì không phát gì. |
| `status` | Luôn là `anomaly`. `data_quality` và `insufficient_data` không nằm ở đây. |
| `severity`, `score`, `score_definition` | `low`/`medium`/`high` theo ngưỡng trong cấu hình; điểm là độ lệch robust, không phải xác suất. |
| `event_type` | `baseline_deviation`, `flatline` (`threshold_*` và `counter_jump` có trong schema nhưng chuỗi này chưa phát). |
| `window_start`, `window_end`, `detected_at` | UTC, hậu tố `Z`. `detected_at` là thời điểm cuối dữ liệu đã xử lý, không phải giờ máy. |
| `time_basis` | Luôn `received_at`: payload gateway chưa có thời điểm đo. |
| `stream` | `source_id`, `meter_id`, `utility`, danh sách metric tham gia. |
| `evidence` | Detector, mã bộ luật, số phát hiện gộp, `peak` (metric, giá trị quan sát, trung vị baseline, đơn vị, hướng) và `context` (giờ địa phương UTC+7, tag T1–T8). **Chỉ file này được chứa giá trị đo**; log và báo cáo thì không. |
| `data_quality` | Độ phủ trung bình của các bucket dưới cửa sổ và cờ (backlog, dòng không tin cậy, bucket dở). |
| `model_version`, `ruleset_version`, `pipeline_version`, `input_ref`, `content_sha256` | Truy vết phiên bản mã, SHA-256 dữ liệu và cấu hình, và nội dung. |

Lần rút lại chỉ gồm khóa, revision, `retract`, luồng, `detected_at`, `time_basis`, `pipeline_version`.

## Sự kiện chất lượng dữ liệu (`ems-dq-event-v1`)

File `dq-events.jsonl` riêng, không lẫn với sự kiện bất thường và không tính vào báo nhầm. Mỗi dòng có `type` (`gap`, `backlog_replay`, `after_gap`, `duplicate_timestamp`, `counter_jump`, `low_coverage`, `rejected_frame`, `stale_words`), cửa sổ, số dòng bị ảnh hưởng và `dq_key`.

## Điểm lệch so với ví dụ trong spec của Analyst

- `input_ref` mô tả đầu vào CSV: `input_kind`, `input_sha256`, `config_sha256`, `rows_read` (ví dụ spec dùng `l0_snapshot_sha256`).
- `detected_at` xác định theo dữ liệu để đầu ra lặp lại được từng byte.
- `evidence.peak.unit` có thể là `null` khi metric không có đơn vị.

## Chưa có

Adapter gửi sang EMS, ACK, retry; khóa sự kiện và vòng đời do EMS chốt; ngữ nghĩa cửa sổ chính thức; thời điểm đo thay cho `received_at`.
