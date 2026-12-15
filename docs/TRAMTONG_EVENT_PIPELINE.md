# Chuỗi sự kiện trạm tổng (nháp, nhánh bot/ems-w6-p0-20261207)

Tài liệu ngắn cho người review. Mọi số trong `examples/tramtong-pipeline.json` là **đề xuất**, chưa được anh Sỹ hoặc kỹ sư vận hành chốt. Không số nào là ngưỡng vận hành.

## Chuỗi xử lý

| Bước | Module | Việc |
| --- | --- | --- |
| S2 làm sạch | `cleaning.py`, `pipeline_config.py` | Một nơi quyết định dòng nào được chấm điểm và vì sao không. Mã lý do thống nhất giữa đường CSV và đường L1. |
| S3 bucket | `tramtong_buckets.py` | Bucket UTC 15 phút (cấu hình), mean/min/max theo metric, delta kWh đã kiểm tra, trạng thái lưu được để chạy tăng dần. |
| S4 phát hiện | `bucket_detector.py` | Robust z-score (trung vị/MAD) của mean bucket so với 96 bucket hợp lệ trước đó, báo khi lệch ≥ 2 bucket liên tiếp, cộng `flatline`. Ngưỡng 3,5 / 6 / 10 trong cấu hình. |
| S5 gom | `tramtong_incidents.py` | Episode theo metric, incident theo đồng hồ, `event_key` ổn định, vòng đời `open/update/close/retract`. |
| S6 đầu ra | `tramtong_events.py`, `delivery_outbox.py` | `ems-event-v1` và `ems-dq-event-v1` (schema trong `docs/`), JSONL, hàng đợi outbox idempotent. |
| S7 báo nhầm | `tramtong_tags.py`, `fa_report.py` | Tag T1–T8, M1–M7, so sánh v0 với v1, nhập nhãn của người vận hành. |

`result_projection.py` và lệnh `ems-ai events` (định dạng `draft-1`) giữ nguyên.

## Lệnh

```sh
uv run ems-ai tramtong-events --csv <csv> --config examples/tramtong-pipeline.json \
  --max-rows <n> --max-events <n> --out-dir <thư mục mới> [--db <ledger>] \
  [--previous-events <events.jsonl> --max-previous-lines <n>]

uv run ems-ai tramtong-fa-report --csv <csv> --config examples/tramtong-pipeline.json \
  --max-rows <n> --out-dir <thư mục mới> --min-day-coverage-hours 16 [--with-v0] \
  [--reviews <nhãn.jsonl> --max-review-lines <n>]
```

Cả hai lệnh bắt buộc có giới hạn, không ghi đè file có sẵn, không in giá trị đo. File sự kiện là nơi duy nhất được phép chứa giá trị (`evidence.peak`).

Nhãn của người vận hành, mỗi dòng một JSON: `event_key`, `label` (`anomaly`/`normal`/`unresolved`), `reviewer_id`, `selection_basis`, và `reason_tag` (`load_change`, `regime_change`, `data_error`, `other`) khi `label` là `normal`. Người xem chưa được xác thực danh tính.

## Chạy test với dữ liệu thật

```sh
$env:EMS_DATA_DIR = "D:\OneDrive - DATGROUP\Projects\ems\data"   # chỉ đọc
uv run python -m unittest discover -s tests
```

Không có biến này, hai test cũ và hai test mới cần CSV thật sẽ bị bỏ qua kèm thông báo.

## Điểm cần anh Sỹ hoặc Research quyết

1. `detected_at` của sự kiện là thời điểm cuối dữ liệu đã xử lý, không phải giờ máy, để cùng đầu vào cho cùng byte đầu ra.
2. `episode_gap_seconds` và `incident_gap_seconds` đang là 7200 s (theo Research: gộp ≤ 8 bucket). Spec của Analyst nêu 300 s cho bucket 1 phút.
3. `counter_max_power_kw` = 80 kW (anh Sỹ chốt 15/12/2026, thay giá trị giữ chỗ 2000 kW) dùng để loại bước đếm kWh phi vật lý, tính trên thời gian kể từ lần bộ đếm đổi giá trị trước đó (tối thiểu bằng độ rộng bucket), không tính trên từng cặp lần đọc (`docs/EMS_DATA_CONTRACT_V1.md`, R8). Chưa ghi căn cứ (CT, định mức đồng hồ hay tải thực đo); cần ghi nguồn để người vận hành kiểm lại.
4. Nhãn T6 `phase_sum_skew` có ở khoảng 4 % dòng nên gần như mọi cửa sổ 15 phút đều dính. Báo cáo ghi cả tỷ lệ có và không tính T6.
5. `review-observation` hiện gắn với bucket của báo cáo engine, không dùng được cho incident trạm tổng. Báo cáo nhận file nhãn riêng ở trên.
6. Giờ địa phương UTC+7 vẫn là giả định (`docs/DECISIONS.md`, câu hỏi 8).
