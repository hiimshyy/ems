# So sánh hai cấu hình trạm tổng trên snapshot 16 ngày

Mục đích: giúp anh Sỹ chọn cấu hình. **Chưa có nhãn của người vận hành**, nên bảng này chỉ cho thấy số lượng và hình dạng của phát hiện, không cho biết cấu hình nào báo đúng hơn. Mọi giá trị trong hai file cấu hình là đề xuất, không phải ngưỡng vận hành.

## Hai file cấu hình

| | `examples/tramtong-pipeline.json` (hiện tại, theo Research) | `examples/tramtong-pipeline-spec.json` (giá trị spec Analyst) |
| --- | --- | --- |
| Bucket | 900 s, mốc 375 dòng/bucket, phủ tối thiểu 0,5 | 60 s, mốc 25 dòng/bucket, phủ tối thiểu 0,2 (tức ≥ 5 dòng, `min_readings_per_bucket` của spec) |
| Gộp episode / incident | 7200 s / 7200 s | 300 s / 300 s |
| Lịch sử baseline, tối thiểu, ngắt khi mất | 96 / 24 / 2 bucket (24 h, 6 h, 30 phút) | 1440 / 360 / 30 bucket (cùng 24 h, 6 h, 30 phút) |
| Số bucket liên tiếp để báo | 2 (30 phút) | 30 (30 phút) |
| Giữ nguyên ở cả hai | ngưỡng 3,5 / 6 / 10, sàn thang, flatline 600 s, `counter_max_power_kw` 80 (anh Sỹ chốt 15/12/2026, thay giá trị giữ chỗ 2000), mức báo từ medium |

Spec chỉ nêu bucket 60 s, `min_readings_per_bucket` 5 và gộp 300 s. Các số bucket của baseline và số bucket liên tiếp không có trong spec; tôi quy đổi sang cùng khoảng thời gian thực với cấu hình hiện tại để so sánh chỉ khác độ phân giải và khoảng gộp. Nếu giữ nguyên 2 bucket liên tiếp (tức 2 phút) ở bucket 60 s thì ra 72 incident, 30 từ mức medium (khoảng 2/ngày); chạy riêng, cấu hình đó không được đưa vào repo.

## Kết quả (cùng CSV `tram-tong-20261113-1653.csv`, SHA-256 `0da7aa19…fc73`, 440.228 dòng)

| Chỉ số | Hiện tại (900 s) | Spec (60 s, gộp 300 s) |
| --- | --- | --- |
| Bucket | 1.390 | 19.787 |
| Phát hiện `anomaly` (theo bucket × metric) | 269 | 2.763 |
| Phát hiện `insufficient_data` | 49,1 % | 40,8 % |
| Phát hiện `data_quality` | 10,6 % | 3,2 % |
| Incident (tất cả / từ medium) | 15 / 12 | 26 / 10 |
| Mức độ incident (high / medium / low) | 3 / 9 / 3 | 1 / 9 / 16 |
| M1 incident đủ ngưỡng báo mỗi ngày VN: trung vị / p90 / max (số ngày đủ dữ liệu) | 1 / 2 / 2 (14 ngày) | 1 / 2 / 2 (15 ngày) |
| Độ dài cửa sổ incident đủ ngưỡng | 1,0 đến 6,5 giờ | 0,8 đến 4,6 giờ |
| M2 tỷ lệ gắn tag nhân tạo dữ liệu: có T6 / không T6 | 1,0 / 0,083 | 0,9 / 0,1 |
| Sự kiện DQ (tổng) | 531 | 1.044 |
| Thời gian chạy phần v1 | 21,6 s | 24,1 s |
| Thời gian chạy cả lệnh kèm v0 | 274,7 s | 256,7 s |

Chồng lấn theo thời gian giữa hai tập sự kiện đủ ngưỡng báo: 7 trong 12 sự kiện của cấu hình hiện tại trùng cửa sổ với ít nhất một sự kiện của cấu hình spec, và 7 trong 10 sự kiện spec trùng với cấu hình hiện tại.

Số v0 (50.312 phát hiện, 1.775 episode) giống nhau ở hai lần chạy. Trung vị episode/ngày của v0 là 101,5 và 102,0 vì hai cấu hình chọn tập ngày đủ dữ liệu khác nhau (14 và 15 ngày).

## Đọc kết quả

- Về số incident đủ ngưỡng báo mỗi ngày, hai cấu hình gần như giống nhau (10 đến 12 trong 16 ngày) và đều nằm dưới 10/ngày của mục tiêu D2. Điều này **không** chứng minh cấu hình nào bắt đúng sự cố.
- Cấu hình spec ra nhiều incident mức `low` hơn (16 so với 3) vì bucket 1 phút nhiễu hơn; những incident đó nằm dưới ngưỡng báo nên không vào file sự kiện.
- Bucket 60 s ghi nhiều sự kiện DQ `low_coverage` hơn (633 so với 148) trên số bucket nhiều gấp khoảng 14 lần; chưa tách nguyên nhân từng bucket.
- Cả hai cấu hình đều mất khoảng 41 đến 49 % khe phát hiện ở trạng thái `insufficient_data`, vì mỗi gap dài hơn 30 phút xóa baseline và cần 6 giờ để tích lại. Đây là hạn chế của dữ liệu có 100 khoảng trống, không phụ thuộc độ phân giải bucket.
- 7 trong 12 hoặc 7 trong 10 sự kiện trùng nhau cho thấy hai cấu hình thấy phần lớn cùng cụm, nhưng không trùng hoàn toàn. Cần anh Sỹ hoặc người vận hành xem các cụm không trùng để biết cấu hình nào đúng hơn.
- Dữ liệu tạo ra: `cmp_current` và `cmp_spec` (events, dq-events, fa_report, manifest) nằm ở thư mục làm việc của bot, ngoài repo.

## Cách chạy lại

```sh
uv run ems-ai baseline-run --csv <csv> --config examples/tramtong-pipeline.json \
  --max-rows 450000 --max-events 200000 --out-dir <thư mục mới> --min-day-coverage-hours 16 --with-v0
uv run ems-ai baseline-run --csv <csv> --config examples/tramtong-pipeline-spec.json \
  --max-rows 450000 --max-events 200000 --out-dir <thư mục khác> --min-day-coverage-hours 16 --with-v0
```
