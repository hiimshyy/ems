# Bản xuất mẫu MQTT ngoại tuyến (dự thảo)

## Đã xác nhận

- Gateway thu thập Điện, Nước, Gas và chuyển dữ liệu qua MQTT; broker dùng MQTT 3.1.1.
- `NDCR2487` đã được cấp cho phát triển; broker chấp nhận CONNECT và hai SUBSCRIBE QoS 0. Probe thấy JSON object dạng thanh ghi ở nhánh `INVT_COMMON`; một payload trên topic điện `DAT_COMMON_0000/F06265036767/r` có trailing comma: strict JSON parse thất bại, parse sau khi bỏ dấu phẩy thành công. L0→L1 hiện ghi provenance và profile cấu trúc nhưng chưa tạo measurement. Ý nghĩa trường/đơn vị/encoding chưa rõ. Tài khoản trước đó bị ràng buộc với `NDCR248`; một client thứ hai dùng ID cũ có thể ngắt phiên đang chạy, vì vậy PoC không dùng ID đó để thăm dò broker.
- Probe chỉ in metadata cấu trúc, không lưu payload thực. Chưa có bản xuất mẫu được kỹ sư IoT giải thích, timestamp, đơn vị, ID meter và hợp đồng trả kết quả từ EMS.

## Giả định của công cụ nhập

File UTF-8 JSON Lines, **mỗi dòng là một MQTT PUBLISH đã được kỹ sư IoT xuất ra**:

```json
{"topic":"iwoclouddat/DAT/example","payload_b64":"eyJ2YWx1ZSI6MX0=","qos":1,"retained":false}
```

`payload_b64` mã hóa **bytes nguyên bản** của payload, nên không yêu cầu payload là JSON. `topic` là tên topic đã publish, không phải subscription filter; `qos` là 0, 1 hoặc 2; `retained` là boolean. Định dạng file hiện chưa có cờ vận chuyển MQTT `DUP`, nên L0 ghi `chưa biết` cho trường này khi nhập mẫu. Đây là **định dạng trao đổi đề xuất cho file xuất**, không phải schema đã xác nhận của gateway. File không chứa username, password hoặc client ID. Công cụ từ chối dòng thiếu/thừa trường, topic wildcard, base64 sai và file vượt giới hạn được khai báo. Nó kiểm tra hết file trước khi thêm bản ghi L0.

```sh
ems-ai import-sample --db /data/ems-ai.sqlite --file /data/mqtt-sample.jsonl \
  --max-records 10000 --max-export-bytes 52428800 \
  --max-total-payload-bytes 52428800

ems-ai profile --db /data/ems-ai.sqlite \
  --max-records 10000 --max-payload-bytes 1048576
```

Các số trong lệnh là giới hạn **minh họa để thử PoC**, chưa được đo hay phê duyệt cho Jetson. Cùng một file được nhập lại theo ID cố định nên không tạo trùng; hai dòng có payload giống nhau vẫn là hai message riêng. L0 ghi `received_at` tại **thời điểm nhập file**, không phải thời điểm gateway/broker nhận message. Vì vậy file này dùng để kiểm tra cấu trúc và viết mapper, không dùng để đánh giá độ trễ, dữ liệu đến muộn, tốc độ live hoặc điều kiện vận hành tại thời điểm gốc. Nếu cần các phép đánh giá đó, phải bổ sung timestamp nguồn/capture được IoT xác nhận.

## Đề xuất cho kỹ sư IoT

Xuất một tập mẫu có đủ topic Điện, Nước, Gas, các kiểu bản tin bình thường và lỗi nếu có. Giữ nguyên payload bytes, ghi rõ thời điểm bắt đầu/kết thúc thu, timezone của timestamp trong payload, và bản mô tả phép đo/đơn vị/ID nguồn. Chuyển file qua kênh nội bộ được phép vì payload có thể chứa thông tin vận hành; không gửi kèm thông tin đăng nhập. Sau khi xem mẫu thật, hai nhóm mới chốt mapper L0 → L1 và kiểm tra liệu wildcard topic rộng có kéo theo dữ liệu ngoài phạm vi AI hay không.
