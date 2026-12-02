# Kết quả AI cho EMS — bản chiếu nội bộ dự thảo

## Đã xác nhận từ yêu cầu

- AI trả kết quả phân tích cho EMS; cơ chế nhận kết quả chưa được chốt.
- Anomaly Detection phải có trạng thái, severity, score, event type, evidence, timestamp/cửa sổ và phiên bản rule/model.
- Forecasting cung cấp dự báo theo utility/metric/horizon được cấu hình.
- Condition Monitoring ở Q4 chỉ mô tả thay đổi **cấp hệ thống** và mức ưu tiên điều tra; không phải xác suất hỏng thiết bị hoặc Remaining Useful Life.

## Lựa chọn nội bộ của PoC, chưa được EMS phê duyệt

Lệnh `ems-ai events --db ... --id REPORT_ID` đọc một báo cáo đã lưu và chiếu thành JSON `projection_version: draft-1`, gồm `results`, `data_quality_events` và `raw_decode_errors`. Mỗi mục `results` có `kind` là `anomaly`, `forecast` hoặc `condition`, kèm `stream` (nguồn, đồng hồ, utility, metric, representation), đơn vị và phiên bản. Anomaly giữ đầy đủ các trường đã xác nhận. Forecast giữ trạng thái, lý do khi không khả dụng, tham số, thời điểm gốc, độ phân giải và các điểm dự báo. Condition giữ trạng thái, mức ưu tiên điều tra, score, event type, evidence và cửa sổ.

`result_id` là hash của phiên bản phép chiếu, `report_id` và vị trí mục trong báo cáo. Nó ổn định khi chiếu lại **cùng báo cáo**, nhưng có thể đổi khi re-label, backfill, cấu hình hoặc mã thay đổi. Đây chưa phải khóa idempotency xuyên phiên bản cho EMS. Dữ liệu chất lượng kém và lỗi giải mã được tách riêng; không chuyển chúng thành tình trạng tiêu thụ bình thường.

`report_id` là hash của nội dung báo cáo bất biến, gồm phiên bản định dạng báo cáo, phiên bản gói, cấu hình, nguồn đầu vào và hash các module giải mã/phân tích. Hash mã hiện có danh sách phạm vi tường minh trong trường `engine_code_hash_scope`; thay CLI, công cụ benchmark hoặc cách ghi SQLite mà không đổi ngữ nghĩa báo cáo sẽ không tự làm đổi hash đó. Thay phiên bản gói, mô hình/rule, cấu hình, dữ liệu hoặc định dạng báo cáo vẫn có thể tạo `report_id` mới. Khi nâng `report_schema_version`, báo cáo cũ và nhãn của nó được giữ nguyên; đây là một ranh giới phiên bản có chủ ý. EMS vẫn cần chốt khóa sự kiện và quy tắc cập nhật/rút lại xuyên các báo cáo.

Lệnh `events` chỉ **in JSON ra stdout**. Lệnh `queue-report --db ... --id REPORT_ID` có thể lưu nguyên bản chiếu `draft-1` vào **hàng đợi nội bộ** của SQLite; `pending-deliveries --db ... --max-records ... --max-total-body-bytes ...` chỉ in ID và metadata của các mục còn chờ. Hàng đợi dùng ID xác định từ `projection_version` và `report_id`, nên tạo lại cùng báo cáo là idempotent. Nếu mã chiếu thay nội dung nhưng vẫn giữ cùng `projection_version`, kho báo xung đột bất biến; cần nâng phiên bản phép chiếu có chủ ý.

API nội bộ `acknowledge_delivery(delivery_id, external_receipt)` chỉ để adapter tương lai lưu mã ACK **sau khi thực sự nhận và kiểm chứng ACK từ EMS**. Hiện chưa có adapter gửi hoặc kiểm chứng ACK, nên các mục sẽ tiếp tục ở trạng thái chờ. Nếu tiến trình gửi lỗi sau khi EMS đã nhận nhưng trước khi ghi ACK, lần thử lại có thể gửi trùng; EMS cần chốt khóa idempotency và lifecycle trước khi bật đường gửi. Không chạy nhiều worker gửi song song trên cùng hàng đợi cho đến khi có cơ chế claim/lease. Hàng đợi không tạo cảnh báo vận hành và không gắn thông tin đăng nhập hay địa chỉ broker vào kết quả.

`analyze` và `watch` có tùy chọn `--queue-results`: sau khi lưu báo cáo/nhãn, chúng xếp bản chiếu của báo cáo vào outbox và in `delivery_id` cùng cờ `delivery_inserted`. Chạy lại cùng snapshot, cấu hình và mã dùng lại báo cáo/delivery ID; lỗi xếp hàng làm lệnh dừng, và lần chạy lại có thể phục hồi nhờ ID ổn định. `watch` chỉ ghi checkpoint sau khi xếp outbox thành công. Báo cáo và toàn bộ nhãn rule được ghi trong một transaction; xếp hàng và checkpoint là các transaction kế tiếp, nên đây **chưa phải giao dịch nguyên tử xuyên suốt**. Không suy ra EMS đã nhận từ `delivery_inserted: true`.

## Cần EMS/IoT quyết định trước khi tích hợp

1. EMS nhận bằng API, MQTT topic hay hàng đợi nào; ai sở hữu xác thực, retry và ACK?
2. Chỉ gửi bất thường hay cả trạng thái `normal`, `data_quality`, `insufficient_data`? Cần nhịp gửi và cơ chế tránh lặp nào?
3. Khóa sự kiện và vòng đời `open/update/close/retract` khi dữ liệu đến muộn, rule đổi hoặc backfill ra sao?
4. Forecast `next hour`, `next 24h`, `next day` là chuỗi điểm hay tổng lượng; múi giờ/ngày lịch và đơn vị đầu ra là gì?
5. Mức chi tiết evidence và dữ liệu nhạy cảm nào EMS được phép nhận? Độ trễ, thời gian lưu và SLA là bao nhiêu?

Sau khi các mục này được chốt, cần phiên bản hợp đồng EMS riêng và adapter phát kết quả có kiểm thử ACK/idempotency. Không dùng `draft-1` làm API production.
