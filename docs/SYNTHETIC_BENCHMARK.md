# Fixture và benchmark tổng hợp cho Jetson

## Đã xác nhận

AI cần chạy trên Jetson Orin Nano Super với dữ liệu Điện, Nước và Gas. Hiện chưa có payload gateway thực tế, quy mô meter/tín hiệu, SLA hoặc thiết bị Jetson trong workspace để đo. Bài thử trên Windows không chứng minh khả năng vận hành trên Jetson.

## Giả định của fixture PoC

Lệnh `generate-synthetic` nhân các luồng trong `examples/synthetic-config.json`, tạo bản tin theo **contract JSON dự thảo**, rồi ghi vào SQLite L0. Mọi nguồn có tiền tố `synthetic-`, meter nhận hậu tố `synthetic-N`, payload có `synthetic_benchmark: true`. Lệnh từ chối template không có đủ ba utility, nguồn không mang tiền tố đó, file đầu ra đã tồn tại, hoặc số bản ghi/byte vượt giới hạn. Giá trị 20–36 cho Electric, counter tăng tuyến tính cho Water và interval 5–7 cho Gas chỉ là mẫu tính toán; không diễn tả tải, đơn vị vận hành hay quy luật vật lý của nhà máy.

```sh
ems-ai generate-synthetic \
  --template examples/synthetic-config.json \
  --db benchmarks/synthetic-500-batch.sqlite \
  --config-out benchmarks/synthetic-500-batch-config.json \
  --start 2026-10-01T00:00:00Z --steps 500 --copies 1 \
  --max-records 1500 --max-total-payload-bytes 1048576

ems-ai benchmark \
  --db benchmarks/synthetic-500-batch.sqlite \
  --config benchmarks/synthetic-500-batch-config.json \
  --max-records 1500 --max-total-payload-bytes 1048576 --iterations 3
```

Fixture đặt `allowed_lateness_seconds: null` trong cấu hình xuất vì dữ liệu được tạo cho ngày quá khứ rồi mới nhập vào SQLite. Do đó nó **không thử độ trễ live**, tình huống đến muộn, mất mẫu, reset counter hay tính đúng của mapper gateway. Mỗi file đầu ra phải là đường dẫn mới; lệnh không ghi đè. `benchmark` chỉ đo giải mã và phân tích snapshot cố định, không đo MQTT, ghi L0, phát kết quả, tản nhiệt hoặc ảnh hưởng nguồn điện.

## Kết quả tham chiếu trên máy phát triển

Fixture 1.500 bản ghi, 434.670 byte payload, ba luồng; [JSON phép đo Windows](../benchmarks/dev-windows-500-benchmark.json) ghi ba lần phát lại khoảng 0,048–0,050 giây trên Windows AMD64/Python 3.12. Đây là **mốc kiểm tra hồi quy phần mềm**, không phải năng lực Jetson hay tốc độ của tải thật. Một phép đo riêng cùng tiến trình cho 1.500 bản ghi SQLite nhỏ cho thấy ghi từng bản mất khoảng 5,8 giây, ghi một transaction mất khoảng 0,01 giây trên máy này; thời gian sẽ khác theo ổ đĩa và cấu hình Jetson. Đường MQTT live vẫn ghi từng message trước ACK, nên tốc độ ghi theo lô **không** áp dụng trực tiếp cho throughput live. Phân tích và lưu 500 nhãn rule trong một transaction mất khoảng 0,10 giây ở phép thử cục bộ; con số này cũng chưa gồm MQTT hoặc phát kết quả ra EMS.

Bản wheel mới được chạy tách biệt trên **bản sao** SQLite fixture cũ; `inspect` sau khi tạo bảng đếm L0 báo đúng 1.500 bản ghi và 434.670 byte payload. Đây là kiểm tra nâng cấp và số đếm cho hạn mức `capture`, không đo dung lượng thực của file DB hoặc hiệu năng ghi trên Jetson.

`smoke-test` ngày 22/10/2026 trên Windows AMD64/Python 3.12.10 với template này (`steps=500`, `copies=1`, hai lần benchmark) trả `passed`: 1.500 L0, ba utility có `status=ok`, forecast Điện/Nước `ok`, condition Gas `stable`, 500 nhãn rule và checkpoint bỏ qua snapshot sau mở lại DB. Hai lần replay đo khoảng 0,042–0,044 giây trên máy này. Fixture được tạo trong thư mục tạm và đã xóa; các số chỉ chứng minh đường chạy cục bộ, không phải độ trễ EMS hoặc năng lực Jetson.

Ngày 22/10/2026, đánh giá dự báo luồng Water `counter_delta` từ báo cáo `1190f5884cdbbe351ad49452d6e214eda8b79d57743a19d5819a5b625a06ddec` với `steps_ahead=1`, `moving_window=3`, `seasonal_period=24`, `min_evaluated=24`, `max_points=1000`, `value_domain=nonnegative` tạo model card `3fddfb7030e541d4ff07bb9955e4a8e50c7ff64508957c598ad0523bd3882864`. Chuỗi có 499 bucket; cả năm baseline dùng cùng 451 mục tiêu đánh giá, không có dự báo âm trên các fold và ứng viên MAE thấp nhất là `seasonal_naive`. Card vẫn ghi `activation_status: not_deployed`. Dữ liệu tuyến tính tổng hợp này chỉ kiểm tra đường tính toán và lưu card; không chứng minh Seasonal Naive phù hợp với nhu cầu nước thực tế.

Thử `watch` có checkpoint trên cùng fixture 1.500 bản ghi đã lưu báo cáo `f7f5be4b0d7b1dedaa2694ed1822e5dd7aa03eb0d6358c4c3cb5c59701fcc1c2`, xếp bản chiếu vào outbox nội bộ, rồi khởi tạo lại SQLite adapter. Lần poll kế tiếp bỏ qua snapshot đã xử lý ở watermark 1.500. Bài thử chỉ xác nhận checkpoint và tính idempotent của replay; khi có dữ liệu mới, `watch` vẫn đọc lại toàn bộ L0 hữu hạn.

## Đề xuất phép đo trên Jetson

Chạy chính lệnh trên image JetPack, thiết bị lưu trữ và chế độ nguồn dự kiến dùng thực tế; ghi CPU, RAM đỉnh, nhiệt độ, thời gian benchmark và tăng trưởng SQLite. Sau đó thay fixture bằng bản xuất gateway thật, giữ cấu hình/decoder có phiên bản và đo riêng từng giai đoạn MQTT → L0 → L1/L2 → anomaly/forecast/condition → kết quả. Chỉ đối chiếu đạt/không đạt khi EMS/IoT cung cấp quy mô tải và SLA.
