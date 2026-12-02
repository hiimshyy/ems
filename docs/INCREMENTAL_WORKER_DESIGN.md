# Thiết kế chuyển từ replay hữu hạn sang worker tăng dần

Tài liệu này mô tả bước tiếp theo của PoC, **chưa phải hợp đồng vận hành đã được EMS/IoT phê duyệt**. Không thể tuyên bố `watch` hiện tại xử lý tăng dần: mỗi khi L0 tăng, nó phân tích lại toàn bộ snapshot hữu hạn. Kiểm thử `test_late_arrival_creates_a_new_report_without_rewriting_prior_result` cho thấy dữ liệu đến muộn có thể thay đổi trạng thái một bucket và tạo báo cáo mới mà không sửa L0.

## Đã xác nhận và đã kiểm chứng trong mã

- Gateway chuyển dữ liệu Điện/Nước/Gas qua MQTT 3.1.1; AI không giao tiếp trực tiếp với meter/PLC. Schema payload, ID message ổn định, QoS và thời gian trễ tối đa chưa được xác nhận.
- L0 SQLite giữ bytes/topic/QoS/retained và cờ MQTT `DUP` bất biến. `DUP` không thay thế ID sự kiện ổn định; DB cũ/file ngoại tuyến ghi `chưa biết`. `read_raw_page` đọc trong watermark L0 đã chốt, có cursor `rowid` và giới hạn bản ghi/byte; payload đầu tiên vượt giới hạn làm lỗi thay vì bị bỏ qua.
- `watch` có checkpoint theo cấu hình/phiên bản, nhưng dùng replay toàn bộ L0. Báo cáo và nhãn có ID theo nội dung; kết quả cũ không bị ghi đè khi có dữ liệu đến muộn.
- Forecast, rolling baseline và condition phụ thuộc lịch sử theo thời gian sự kiện. Chỉ lưu cursor L0 sẽ không tái tạo được các kết quả này sau khởi động lại.
- `incremental_baseline.py` đã có bước cập nhật cho bucket L2 cuối cùng theo thứ tự thời gian, giữ tối đa `lookback` mẫu hợp lệ và khôi phục trạng thái JSON với fingerprint cấu hình. Test so kết quả với batch khi có gap, dữ liệu lỗi và bất thường. Nó từ chối bucket cũ để buộc replay. `storage.py` có `commit_worker_page` để ghi cursor, L1 sơ bộ, trạng thái từng luồng, tài liệu kết quả và outbox trong một giao dịch, kiểm tra payload/metadata trang khớp L0 và từ chối cursor cũ. `decode_worker.py` đã nối phân trang L0 → kiểm tra schema JSON dự thảo → L1 bất biến với cursor, kể cả bản tin lỗi. `read_worker_l1_page` đọc theo cursor/giới hạn byte, không vượt checkpoint và không âm thầm bỏ qua bản ghi L0 thiếu L1. `commit_worker_l1_page` đã kiểm thử đối chiếu trang L1 nguồn và ghi cursor, trạng thái, tài liệu, outbox của công đoạn sau trong một giao dịch; stale cursor, nguồn chưa commit, trang bị sửa và lỗi outbox đều không tiến cursor. **Chưa có worker nối L1 với L2 và ba năng lực suy luận**, cũng chưa xử lý forecast/condition tăng dần.
- Kiểm thử L1 cho cả ba utility xác nhận chuẩn hóa đơn vị theo registry và tạo phiên bản L1 mới khi cấu hình đổi, trong khi L0 và phiên bản L1 cũ giữ nguyên. Đây là kiểm thử bằng fixture tổng hợp, chưa xác nhận schema gateway.
- Khóa `decode-l1` chỉ gắn với contract, mã decoder và registry đơn vị. Thay ngưỡng anomaly, cấu hình forecast hoặc độ rộng bucket không tạo lại L1; thay hệ số đổi đơn vị thì có. Khóa của worker phân tích L2/L3 sau này phải bao gồm phiên bản L1 nguồn và cấu hình suy luận riêng để thay rule/model vẫn tái xử lý lịch sử cần thiết.
- `quality_worker.py` tiêu thụ L1 theo trang và lưu tín hiệu chất lượng theo thứ tự nhận: timestamp đi lùi so với cực đại đã thấy trong luồng và độ trễ vượt mức **nếu** cấu hình cung cấp. State cực đại, sự kiện riêng và cursor commit cùng nhau; thay mức trễ tạo phiên bản worker mới. Các tín hiệu này không phải nhãn anomaly hay kết luận bucket cuối cùng. Chưa giải quyết trùng/xung đột hoặc gap theo thời gian sự kiện.

`clean_measurements` trong batch giữ phép đo đến trước khi gặp trùng ID hoặc khóa tự nhiên; bản tin trùng/xung đột có thể đổi cờ chất lượng của phép đo đã nhận trước đó. Cờ `gap_before` lại được tính sau khi sắp xếp theo thời gian sự kiện, nên một phép đo backfill có thể thay đổi cờ của phép đo kế tiếp. Vì thế, worker L2 không thể chỉ nối thêm output theo cursor L1 rồi tuyên bố tương đương batch. Trước khi chốt kết quả, cần watermark theo thời gian sự kiện và chính sách sửa/thu hồi hoặc replay cho các bucket bị ảnh hưởng; các giá trị này đang chờ IoT/EMS xác nhận.

## Đề xuất thiết kế để kiểm chứng

1. Mỗi lần poll chốt watermark L0, đọc các trang `(cursor, watermark]` theo thứ tự nhận. Ghi nhận cả bản tin giải mã lỗi để cursor không mắc kẹt; không suy diễn schema từ tên topic.
2. Sau khi chốt mapper thực tế, lưu trạng thái có phiên bản cho từng `source_id/meter_id/utility/metric/kind`: khóa chống trùng, phép đo counter trước đó, bucket đang mở, đoạn lịch sử hợp lệ cho baseline/forecast và các cửa sổ condition. Trạng thái phải chứa đủ thông tin để khôi phục sau restart và bị giới hạn bộ nhớ theo cấu hình đo được trên Jetson.
3. Ghi **cùng một giao dịch**: trạng thái mới, cursor đã xử lý, báo cáo/nhãn và bản nháp outbox. Khi lỗi trước commit, trang được phát lại; khi commit xong, restart không bỏ sót kết quả. ID kết quả gửi EMS cần hợp đồng riêng và ACK từ EMS.
4. Chỉ chốt bucket theo timestamp sự kiện sau khi IoT/EMS xác nhận cadence, múi giờ, thời gian trễ cho phép và chính sách gửi lại. Với bản tin trễ sau khi chốt, tạo bản sửa đổi/sự kiện rút lại có liên kết đến kết quả trước, hoặc đánh dấu cần phát lại; không âm thầm bỏ qua hay sửa L0.
5. Tách lỗi dữ liệu, thiếu mẫu và chưa đủ lịch sử khỏi `normal`. Không phát cảnh báo/anomaly hoặc forecast từ bucket chưa đủ độ phủ theo ngưỡng được vận hành phê duyệt.

## Quyết định còn thiếu trước khi hiện thực worker

| Cần IoT/EMS xác nhận | Ảnh hưởng thiết kế |
| --- | --- |
| Payload thực, loại phép đo, đơn vị, timestamp, ID meter/message và quy tắc reset/rollover | Mapper, khóa chống trùng, trạng thái counter và khả năng replay đúng. |
| Cadence, trễ tối đa, khả năng backfill và retained/QoS | Watermark chốt bucket, dung lượng trạng thái, vòng đời sửa kết quả. Không có giới hạn trễ thì không thể khẳng định kết quả cũ là cuối cùng với bộ nhớ hữu hạn. |
| Số luồng, burst, thời gian lưu L0 và SLA | Hạn mức trang/DB/RAM, tần suất checkpoint và thử tải trên Jetson. |
| Giao thức nhận kết quả, ID sự kiện, ACK và quy tắc cập nhật/rút lại | Outbox, idempotency và cách EMS hiển thị bản sửa đổi. |

## Kiểm chứng trước khi thay `watch`

- So sánh kết quả worker với replay batch trên cùng snapshot cho ba utility, gồm trùng, ngoài thứ tự, counter reset, mất mẫu, khoảng vượt bucket và đổi đơn vị.
- Tiêm lỗi trước/sau commit, kiểm tra restart không mất trang và không tạo hai kết quả EMS cho cùng một phiên bản sự kiện.
- Bổ sung dữ liệu trễ sau khi bucket đã chốt, xác minh bản sửa đổi hoặc yêu cầu replay theo chính sách đã chọn.
- Đo RAM, CPU, độ trễ, tăng trưởng SQLite/WAL và thời gian khởi động lại trên Jetson với payload/tải thực; chỉ chốt hạn mức sau phép đo.
