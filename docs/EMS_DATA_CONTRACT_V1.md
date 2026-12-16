# Hợp đồng dữ liệu đầu vào v1 (nháp): gateway → Jetson

Tài liệu mô tả **đầu vào** của AI (gateway → Jetson). Định dạng **đầu ra** nằm ở [EMS_EVENT_V1.md](EMS_EVENT_V1.md). Đây là bản nháp, chưa được IoT hoặc EMS duyệt; những chỗ còn thiếu ở mục 6.

Nguồn: mục 2 của spec EMS Analyst (W6, 07/12/2026), đối chiếu với [MQTT_CONTRACT_DRAFT.md](MQTT_CONTRACT_DRAFT.md), [DECISIONS.md](DECISIONS.md), `elect_register_map.md`, `modbus_register_map_water_gas.md`, `src/ems_ai/tram_tong_map.py`, `src/ems_ai/water_gas_map.py`, `scripts/export_water_gas_csv.py` và báo cáo review snapshot 13/11 (`.agents/tasks/tram-tong-snapshot-20261113-1653-review.md`, thư mục `.agents/` không nằm trong git). Văn bản spec gốc nằm ở thư mục làm việc của EMS Analyst, không nằm trong repo. Số đo ghi ở đây là số đếm, tỷ lệ và tên metric; **không có giá trị đo thô**. Giờ trong tài liệu là UTC trừ khi ghi rõ.

## 1. Quy ước chung cho cả ba utility

| Mục | Hiện trạng | Bằng chứng |
| --- | --- | --- |
| Kênh | MQTT 3.1.1, QoS 0, một object JSON mỗi message, `retained=false`, `DUP=false` | review 13/11, mục a |
| Thời gian đo | **Payload không có timestamp đo.** L1 ghi `observed_at: null` và dùng `received_at` (UTC) | `MQTT_CONTRACT_DRAFT.md` |
| Bộ đệm broker | Phiên duy trì giữ khoảng 2,9 MB; khi kết nối lại broker giao bù dồn, `received_at` là lúc giao chứ không phải lúc đo | `MQTT_CONTRACT_DRAFT.md`, mục hành vi broker |
| Cấu trúc | Word thanh ghi 16-bit `aN`; một metric là 2 hoặc 4 word; full frame mỗi khoảng 30 phút, các message còn lại chỉ gửi word thay đổi | `tram_tong_map.py` |
| Nhãn chất lượng (trong CSV) | `delivery` (`live`/`backlog_suspected`), `trust` (`ok`/`after_gap`/`no_full_frame_yet`), `frame_type` (`full`/`delta`), `seconds_since_full_frame` | `scripts/export_tram_tong_csv.py` |
| Ngưỡng nhãn | `--gap-seconds` (thử 60), `--backlog-window-messages` (thử 100 cho Điện, 500 cho ba topic Nước/Khí). **Chưa chốt** | `DECISIONS.md` |

Quy tắc nhãn `delivery`: cửa sổ 10 giây neo ở bản ghi L0 đầu tiên; cửa sổ chứa nhiều hơn `--backlog-window-messages` bản ghi bị coi là broker giao bù. Nhãn `trust` ≠ `ok` kéo dài từ một lần nghi mất dữ liệu (bản tin trạng thái gateway, vào/ra đợt giao bù, khoảng trống dài hơn `--gap-seconds`, frame bị từ chối) đến full frame kế tiếp.

## 2. Điện: Trạm tổng (SELEC MFM384, `ADDR="1"`)

| Mục | Giá trị | Bằng chứng |
| --- | --- | --- |
| Nguồn | topic `…/DAT_COMMON_0000/F06265036767/r`, `ADDR` kiểu **chuỗi** `"1"` | `tram_tong_map.py` |
| Tần suất | Khoảng cách giữa hai bản tin live: p50 2,40 s, p90 4,15 s, p99 7,81 s. Khoảng 22 bản tin/phút, khoảng 27.489 bản ghi/ngày. Full frame: p50 30,38 phút | review 13/11, mục b, d |
| Mã hóa | float32 ABCD từ cặp `aN`, `aN+1`; 35 metric (70 khóa); dấu phẩy cuối ở frame delta được bỏ trước khi parse | `tram_tong_map.py`, `ledger_adapter.py` |
| Đơn vị | V, A, kW, kVAr, kVA, Hz, kWh, %, PF không thứ nguyên | `tram_tong_map.py` |
| Schema CSV | 40 cột = 5 cột ngữ cảnh + 35 metric | header CSV snapshot 13/11 |
| Độ phủ (snapshot 13/11) | 83,2 % số phút đã thu có dòng live `ok`; 100 khoảng trống dài hơn 60 s (14,6 % thời gian), dài nhất 5 giờ 52 phút 18 giây | review 13/11, mục b, c |
| Quy mô | 16,02 ngày, 440.351 bản ghi L0, 15 ngày VN đầy đủ | spec Analyst, mục 0 |

Metric dùng được cho phát hiện: điện áp 3 pha, tần số, dòng 3 pha và dòng trung bình, công suất P/Q/S theo pha và tổng, PF, kWh nhập/xuất.
Metric **không** dùng cho phát hiện (`frozen_register`): `daily_max_active_power_kw`, `daily_min_active_power_kw`, `peak_apparent_power_kva` không đổi suốt 16 ngày, kể cả qua 16 lần nửa đêm (review 13/11, mục f). Cấu hình pipeline từ chối chấm điểm các metric khai báo trong `cleaning.frozen_metrics`.

Đặc điểm dữ liệu đã review (số đếm):
- P tổng lệch tổng P ba pha quá 1 % ở 4,12 % số dòng (1 đến 3 bản tin mỗi lần, cả trong full frame).
- Bộ đếm kWh không bao giờ giảm nhưng nhảy 2 đến 80 bước tại 32 full frame sau mất kết nối.
- `trust=ok` không bảo đảm hai dòng liên tiếp liên tục: 52 cặp cách nhau hơn 60 s.

## 3. Nước: `PUMP001`, `ADDR=1`

| Metric | Khóa | Mã hóa | Ghi chú |
| --- | --- | --- | --- |
| `water_flow_rate_m3h` (m³/h) | `a3874`, `a3875` | float32 CDAB | khớp tài liệu IoT |
| `water_total_volume_m3` (m³) | `a2610`, `a2611` | float32 CDAB | Map IoT ghi sai kiểu (uint). Kiểm chéo tỷ lệ với tích phân lưu lượng là 1,000 trong 32 phút |

Tần suất khoảng 1 bản tin/giây cho mỗi `ADDR`; chu kỳ full frame đo được 30,00 phút. Dữ liệu thật: bốn lần thu ngày 30/10, 31/10, 02/11 và 04/11, mỗi lần 15 đến 40 phút. Mapper `src/ems_ai/water_gas_map.py` (16/12/2026) đưa Nước, LNG và CNG `ADDR=1` vào L1 của `decode-l1`; phát hiện bất thường cho Nước/Khí chưa làm. Spec chỉ nhận Trạm tổng `ADDR=1`; Nước đã thấy `ADDR` từ 1 đến 7.

## 4. Khí: LNG `GAS001` và CNG `GAS002`, `ADDR=1`

| Metric | Khóa | Mã hóa | Ghi chú |
| --- | --- | --- | --- |
| LNG lưu lượng thực, quy chuẩn | `a30000`/`a30001`, `a30002`/`a30003` | float32 ABCD | Giá trị gốc là **m³/s** và **Nm³/s**, nhân 3600 ra /giờ (tỷ lệ đo được 3600,04 và 3600,08) |
| LNG áp suất tuyệt đối | `a30024`, `a30025` | float32 ABCD | Giá trị gốc là **Pa**; bar(a) = Pa ÷ 100000 theo `modbus_register_map_water_gas.md` (dòng 58), exporter đã áp dụng. Còn chờ IoT xác nhận bằng văn bản cho payload thật |
| LNG tổng thể tích, tổng quy chuẩn | `a30028`–`a30031`, `a30032`–`a30035` | float64 ABCD | Word đầu chỉ có trong full frame |
| LNG nhiệt độ | `a30022` | không rõ | **Không có trong payload** |
| CNG lưu lượng thực, quy chuẩn | `a2013`/`a2014`, `a2009`/`a2010` | float32 CDAB | khớp |
| CNG tổng thể tích, tổng quy chuẩn | `a2610`/`a2611`, `a2810`/`a2811` | float32 CDAB | Map IoT sai kiểu; kiểm chéo tỷ lệ 1,000 |
| CNG áp suất tuyệt đối | `a32677`/`a32678` | float32 CDAB | bar(a) theo IoT; chưa kiểm chéo độc lập |
| CNG nhiệt độ | `a2017` | không rõ | **Không có trong payload** |

Dữ liệu thật: bốn lần thu ngắn cùng đợt với Nước. LNG có `ADDR` 1 đến 3, CNG có `ADDR` 1 đến 2; spec chỉ nhận `ADDR=1`. Exporter Nước/Khí dùng cùng luật nhãn mất dữ liệu như Điện (`--backlog-window-messages` bắt buộc, frame bị từ chối được đánh dấu mất dữ liệu).

## 5. Mã chất lượng của bước làm sạch

Mỗi dòng đọc nhận **một** trạng thái chất lượng và **một** mã lý do trước khi chấm điểm. Đường CSV và đường L1 dùng chung `src/ems_ai/cleaning.py` nên cùng một dòng cho cùng kết quả. Mã lý do cũng là kiểu của sự kiện `ems-dq-event-v1`.

| Quy tắc | Mã lý do | Điều kiện | Xử lý |
| --- | --- | --- | --- |
| R1 | `missing_value`, `non_finite` | Giá trị rỗng, hoặc không hữu hạn | `data_quality`, không chấm |
| R2 | `after_gap` | `trust` ≠ `ok`, hoặc word `stale`/`carried` sau mất dữ liệu | `estimated`, không chấm. (`stale_words` là mã dự phòng; đường L1 cũng báo `after_gap`) |
| R3 | `backlog_replay` | `delivery=backlog_suspected` | `estimated`, không chấm, không vào lịch sử baseline |
| R4 | `gap` | Khoảng trống giữa hai dòng dài hơn `gap_seconds` | Xóa lịch sử baseline; không tính delta bộ đếm qua khoảng trống |
| R5 | `pf_low_load` | Dòng trung bình dưới `pf_min_current_a` | PF thành `missing` |
| R6 | `duplicate_timestamp` | Timestamp trùng hoặc lùi so với dòng giữ cuối cùng | Giữ dòng đầu, bỏ và đếm các dòng sau, ở mọi runner |
| R7 | `rejected_frame` | Frame bị bộ ánh xạ từ chối, bản tin trạng thái gateway | Bỏ khỏi chấm điểm; word đang giữ thành `stale` đến full frame kế tiếp |
| R8 | `counter_jump` | Bộ đếm giảm, hoặc hai lần đọc cách nhau quá `gap_seconds`, hoặc bước tăng vượt `counter_max_power_kw` × thời gian (xem dưới bảng) | Delta năng lượng của bucket không hợp lệ |
| R9 | `phase_sum_skew` | P tổng lệch tổng P ba pha quá dung sai | Chỉ là **tag ngữ cảnh**, không loại dòng |
| R10 | `frozen_register` | Thanh ghi không đổi suốt nhiều ngày | Không được cấu hình làm đầu vào của detector |

Ngoài ra bucket có độ phủ dưới `min_bucket_coverage` mang mã `low_coverage` và không bao giờ vào detector. `counter_max_power_kw` = 80 kW trong hai file cấu hình mẫu là giá trị anh Sỹ chốt ngày 15/12/2026, thay cho giá trị giữ chỗ 2000 kW trước đó. Căn cứ (CT, công suất định mức đồng hồ hay tải thực đo) chưa được ghi lại.

Quy tắc trần của R8 (từ 15/12/2026): bộ đếm kWh nhảy theo nấc 0,1 kWh và giữ nguyên giá trị giữa hai nấc (đo trên CSV 16 ngày, cả nhập và xuất). Vì vậy bước tăng được so với `counter_max_power_kw` × **thời gian dài nhất** trong ba khoảng: giữa hai lần đọc, từ lần bộ đếm đổi giá trị trước đó, và độ rộng bucket (`bucket_seconds`). Không còn so trên từng cặp lần đọc, vì một nấc 0,1 kWh thấy sau vài giây sẽ bị đọc nhầm thành công suất vượt 80 kW. Quy tắc "hai lần đọc cách nhau quá `gap_seconds`" giữ nguyên.

Ba điểm cần biết khi đọc R8:
1. "Lần bộ đếm đổi giá trị trước đó" là lần đọc đầu tiên thấy giá trị mới, không phải thời điểm đổi thật. Lần đọc đầu tiên của một bộ đếm lấy chính nó làm mốc.
2. Do sàn `bucket_seconds`, trần của một bước là `counter_max_power_kw` × `bucket_seconds` (80 kW × 900 s = 20 kWh với bucket 15 phút; 1,33 kWh với bucket 60 giây), kể cả khi các bước đến liên tiếp. R8 vì thế bắt bước nhảy phi vật lý, **không** kiểm công suất duy trì: bộ đếm tăng 15 kWh mỗi 30 giây (khoảng 1800 kW) không bị cờ. Kiểm tổng delta của bucket so với `counter_max_power_kw` × `bucket_seconds` chưa làm; trên CSV 16 ngày tổng lớn nhất ở bucket 15 phút bằng 0,28 trần (số của EMS QA), nên cấu hình 15 phút sẽ không thêm cờ. Anh Sỹ quyết có thêm hay không.
3. Cờ `counter_jump` còn lại trên CSV 16 ngày (109) đều do quy tắc khoảng trống, kể cả khi trần đặt rất lớn. Một cờ nằm ở bucket liền sau khoảng trống: các dòng ngay sau khoảng trống mang `trust=after_gap` và không được tính, nên lần đọc hợp lệ đầu tiên (cách lần trước khoảng trống 461 giây) rơi sang bucket kế tiếp.

## 6. Chỗ còn thiếu của hợp đồng đầu vào

| # | Thiếu | Ảnh hưởng | Ai giải |
| --- | --- | --- | --- |
| G1 | Timestamp đo (payload không có) | Cửa sổ, dự báo và độ trễ phát hiện đều dùng `received_at`; sau mất kết nối thì lệch (giao bù) | IoT. Trong lúc chờ, mọi sự kiện ghi `time_basis=received_at` |
| G2 | Dữ liệu Nước/Khí đủ dài (mới khoảng 125 phút tổng cộng) | Không có baseline thống kê, không dự báo được | Anh Sỹ: thu ít nhất 7 ngày |
| G3 | ~~Mapper Nước/LNG/CNG trong `decode-l1`~~ Đã có `water_gas_map.py` (16/12/2026). Còn chờ IoT xác nhận mã hóa và đơn vị (word order, m³/s, Pa) bằng văn bản | L1 Nước/Khí có, nhưng encoding vẫn là phát hiện của PoC | Coder (xong phần mã), IoT (xác nhận) |
| G4 | Ngưỡng vận hành (điện áp, tần số, nhiệt độ) do kỹ sư vận hành duyệt | Ngưỡng hiện là giá trị giữ chỗ (`tramtong_anomaly.py`) | Anh Sỹ và bộ phận vận hành |
| G5 | Ngữ nghĩa cửa sổ sự kiện, vòng đời `open/update/close/retract`, khóa sự kiện xuyên báo cáo, đích nhận (API hay MQTT) | Đầu ra chưa thể gửi EMS | EMS |
| G6 | Chu kỳ full frame Nước/Khí chưa xác nhận (Nước đo được 30,00 phút, Khí suy ra) | Việc tính `trust` cho Nước/Khí | IoT |
| G7 | Nhãn của người vận hành cho sự kiện (L3) | Không tính được báo nhầm hay precision | Anh Sỹ chỉ định người xem |
| G8 | Nhiệt độ LNG/CNG không xuất hiện trong payload | Thiếu một biến cho khí | IoT |
| G9 | Lịch vận hành, ca, sự kiện biết trước (bảo trì, mất điện) | Không giải thích được bất thường theo chế độ vận hành (P âm khoảng 06 đến 15 giờ VN) | Anh Sỹ và bộ phận vận hành |
| G10 | Ngưỡng `gap` và `backlog` chưa chốt, đang nằm ở CLI export | Hai đường (CSV và L1) có thể ra nhãn khác nhau nếu khai báo khác nhau | Coder và Research |

## 7. Lệch tài liệu đã biết

- `MQTT_CONTRACT_DRAFT.md` từng ghi áp suất LNG "cần IoT xác nhận đơn vị" trong khi map IoT đã ghi Pa; đã thêm ghi chú ở commit `4f657fc`.
- Số bài kiểm thử trong `REQUIREMENTS_TRACEABILITY.md` được cập nhật theo lần chạy gần nhất.
