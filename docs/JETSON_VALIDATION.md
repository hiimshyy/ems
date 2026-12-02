# Kế hoạch kiểm chứng PoC trên Jetson Orin Nano Super

Đây là **đề xuất thử nghiệm**, chưa phải tiêu chí nghiệm thu đã được EMS/IoT phê duyệt. Không gán sẵn tốc độ, độ trễ hay thời gian lưu khi chưa có tải thực và SLA.

## Đầu vào cần ghi trước khi chạy

- Model/module Jetson, phiên bản JetPack và image hệ điều hành; chế độ nguồn và giải pháp tản nhiệt sẽ dùng khi vận hành.
- Loại nơi lưu L0 (SD/NVMe), dung lượng có thể dùng, chính sách backup/retention và ai sở hữu lịch sử dài hạn.
- Broker, MQTT version/QoS, topic filter, xác thực/TLS, client ID, chính sách session/replay của gateway.
- Số meter và metric theo Điện/Nước/Gas; chu kỳ, kích thước payload, burst lớn nhất và độ trễ cho phép do EMS/IoT cung cấp.
- Hạn mức thử nghiệm cho byte mỗi message, số bản ghi L0 và tổng byte payload L0; so sánh riêng với dung lượng file SQLite và dự phòng đĩa thực tế.
- Bộ payload thật có các tình huống bình thường, mất mẫu, trùng, trễ, ngoài thứ tự, counter reset/rollover, thay đơn vị và dữ liệu chất lượng kém.

## Thử nghiệm chức năng

1. Ghi payload thật vào L0, đối chiếu bytes/topic/QoS/retained trước và sau lưu; ngắt nguồn hoặc tiến trình tại các điểm trước/sau ACK để kiểm tra khả năng replay và nguy cơ trùng.
2. Xác nhận mapper chuyển payload gateway sang contract nội bộ đúng loại phép đo, đơn vị, timestamp, ID và interval. Không tự suy diễn loại phép đo từ tên metric.
3. Kiểm tra L1: dữ liệu thiếu/không đủ độ phủ phải ra `data_quality` hoặc `insufficient_data`; counter giảm không được tự cộng tiêu thụ qua reset chưa biết; dữ liệu gửi lại y hệt không làm vô hiệu mẫu đầu tiên.
4. Chạy lại cùng snapshot L0 và cấu hình để xác nhận report ID ổn định. Thay rule/config/mapper để xác nhận báo cáo và nhãn mới, L0 không đổi. Đối chiếu bằng chứng, thời gian và phiên bản trong kết quả.
5. Với các chuỗi có lịch sử đủ dài, so sánh dự báo walk-forward của các baseline theo từng utility/metric/horizon; ghi số mẫu được đánh giá và bị bỏ qua do chất lượng dữ liệu. Không dùng nhãn rule làm ground truth để công bố độ chính xác anomaly.
6. Sau khi EMS chốt result contract, thử gửi kết quả, ACK, retry, idempotency và sự kiện cập nhật khi dữ liệu đến muộn hoặc relabel.

## Thử nghiệm tài nguyên và độ bền

Đo tốc độ MQTT vào, thời gian từ `observed_at`/`received_at` đến kết quả, thời gian ghi L0, độ trễ phân tích, RAM đỉnh, CPU, nhiệt độ, công suất và tăng trưởng dung lượng đĩa. Dùng lệnh `ems-ai benchmark` để đo phần giải mã + phân tích trên snapshot cố định và lưu JSON kết quả cùng cấu hình/phiên bản; đo riêng MQTT, lưu đĩa và phát kết quả vì lệnh này không bao gồm chúng. Chạy ở tải thường và burst, với lịch sử đủ dài cho forecast/condition; thử mất kết nối broker, mất mạng EMS, tiến trình khởi động lại và gần đầy đĩa. Với `capture`, thử message ở đúng và vượt `--max-payload-bytes`; xác minh trường hợp vượt ngắt kết nối, không ghi L0/ACK và không in payload. Callback chỉ kiểm tra sau khi thư viện MQTT đã nhận message vào RAM, nên phải đo RAM đỉnh riêng. Với `watch`, xác minh khởi động lại bỏ qua snapshot đã checkpoint, dữ liệu đến trong khi phân tích được xử lý ở poll sau và lỗi outbox không làm checkpoint tiến trước. Kiểm tra `analyze`/`watch` dừng có lỗi khi snapshot vượt giới hạn bản ghi hoặc tổng byte payload. Giới hạn byte đầu vào không tự nó bảo đảm RAM đỉnh vì giải mã và đặc trưng tạo thêm đối tượng; phải đo trên Jetson trước khi đặt giới hạn vận hành. Ghi riêng ảnh hưởng của chế độ nguồn và lưu trữ. Chỉ chốt ngưỡng đạt/không đạt sau khi EMS cung cấp SLA và IoT cung cấp quy mô tải.

Với `capture`, kiểm tra hạn mức tổng `--max-raw-records` và `--max-total-raw-payload-bytes` ở đúng ngưỡng và vượt một đơn vị, kể cả sau khởi động lại với SQLite cũ. `inspect` phải phản ánh đúng số bản ghi/byte; bản tin vượt hạn mức không được ACK. Kiểm tra đồng thời dung lượng file DB, WAL, báo cáo và outbox vì hạn mức payload không bao phủ các phần này.

Có thể dùng [fixture tổng hợp có thể lặp lại](SYNTHETIC_BENCHMARK.md) để kiểm tra cài đặt và lấy mốc phần mềm ban đầu, rồi thay bằng payload thật. Fixture tắt kiểm tra độ trễ nhận do dữ liệu được tạo cho quá khứ; nó không thay bài thử MQTT live hoặc tình huống chất lượng dữ liệu.

Lệnh `ems-ai smoke-test` tự tạo fixture ba utility ở thư mục tạm, chạy benchmark và phân tích, kiểm tra outbox/checkpoint sau mở lại SQLite, in JSON rồi xóa fixture tạm. Lệnh `ems-ai validate-device` trong [README](../README.md) bọc smoke test và lưu bằng chứng ở thư mục riêng. Chạy lệnh này **trên thiết bị Jetson đích**; sau đó vẫn phải chạy bài thử MQTT live, payload thực, nhiệt, mất nguồn/mạng và tải dài hạn. `passed` trên Windows hoặc máy khác không chứng minh Jetson đạt yêu cầu.

Để lưu bằng chứng có thể đối chiếu, dùng `ems-ai validate-device --output-parent /data/validation --start 2026-10-01T00:00:00Z --steps 500 --copies 1 --max-records 1500 --max-total-payload-bytes 1048576 --iterations 3`. Lệnh tạo thư mục con duy nhất, ghi `environment.json` (OS, Python, chế độ nguồn, RAM Linux và ổ đĩa nếu đọc được), `smoke.json` hoặc `error.json`. Nếu smoke test lỗi, lệnh trả mã lỗi và giữ chẩn đoán. [Script Bash ngoại tuyến](../scripts/jetson_offline_validate.sh) là lựa chọn bổ sung trong mã nguồn nhưng chưa được thực thi thử. Các tham số ví dụ là cấu hình kiểm tra chức năng tổng hợp, chưa phải ngưỡng nghiệm thu hoặc tải EMS được xác nhận. Cần kiểm tra tính nhạy cảm của metadata môi trường trước khi chia sẻ.

API `read_raw_page` cho phép thử đọc L0 theo watermark với giới hạn bản ghi/byte trên Jetson; cần đo thêm thời gian mở SQLite cũ và đọc trang khi L0 lớn. Chưa dùng API này để suy luận tăng dần, nên kết quả `watch` vẫn phụ thuộc toàn bộ lịch sử hữu hạn.

## Trạng thái hiện tại

Mã trong workspace đã qua 144 bài kiểm thử, gồm tích hợp L0 → báo cáo/L3 cho Điện, Nước và Gas bằng dữ liệu tổng hợp trên máy phát triển. Wheel Python `py3-none-any` đã được build lại ngoại tuyến bằng runtime có `setuptools`; fixture mặc định có trong wheel và `validate-device` chạy thành công từ wheel cài trong thư mục tách biệt trên Windows. Script Bash mới chỉ được soạn; môi trường Windows hiện tại chặn cả WSL lẫn Git Bash nên chưa kiểm tra thực thi. Đây chỉ là kiểm tra đóng gói và đường chạy ngoại tuyến, chưa chứng minh tương thích ARM64/JetPack. Đã biết địa chỉ broker, topic và MQTT 3.1.1. Người dùng cấp `NDCR2487`; broker trả `CONNACK 0` và SUBACK QoS 0 cho hai filter cụ thể, probe nhận tối đa năm message JSON cấu trúc thanh ghi từ `INVT_COMMON`. Ý nghĩa trường/mapping EMS vẫn chưa rõ. Không dùng lại `NDCR248` đang có thể hoạt động. Chưa có Jetson để chạy các bước trên. Docker image chưa được build/kiểm thử trong môi trường này. Kết quả thử nghiệm trên máy phát triển không thay thế phép đo trên Jetson.
