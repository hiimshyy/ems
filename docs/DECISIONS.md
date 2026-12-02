# Trạng thái yêu cầu và quyết định thiết kế

Tài liệu này tách yêu cầu đã xác nhận khỏi lựa chọn triển khai của bản PoC. Các lựa chọn ở đây có thể thay đổi khi EMS và nhóm vận hành chốt data contract, giao thức và chỉ tiêu nghiệm thu.

## Yêu cầu đã xác nhận

- AI không giao tiếp trực tiếp với đồng hồ hoặc PLC. Theo thông tin mới nhất, gateway thu thập dữ liệu Điện/Nước/Gas và gửi tới Jetson qua MQTT; mục tiêu là trả kết quả phân tích về EMS.
- Người dùng đã cung cấp endpoint MQTT dạng TCP cổng 1883 và ba topic filter; wildcard `iwoclouddat/DAT/+/#` bao phủ hai filter cụ thể. Broker dùng MQTT 3.1.1; ID `NDCR2487` được cấp cho phát triển, broker trả `CONNACK 0` và SUBACK QoS 0. `INVT_COMMON` phát JSON object dạng thanh ghi; topic điện `DAT_COMMON_0000/F06265036767/r` có trailing comma ngoài string. L0→L1 chỉ làm sạch cú pháp cho đúng topic đã xác nhận, giữ nguyên L0 và ghi provenance; nhận diện frame thanh ghi nhưng từ chối ở stage mapping. Register map/đơn vị chưa rõ. Tài khoản trước đó bị ràng buộc với `NDCR248`. Thông tin đăng nhập không được lưu trong workspace. Xem [hợp đồng MQTT dự thảo](MQTT_CONTRACT_DRAFT.md).
- Kỹ sư IoT cung cấp register map Nước/Khí (`modbus_register_map_water_gas.md`): Nước `PUMP001`, Khí **LNG** `GAS001`, Khí **CNG** `GAS002`; `ADDR=1` là trạm tổng (số nguyên). Ưu tiên thu trạm tổng. Đối chiếu 55 phút payload thật (30–31/10) xác nhận tên khóa, nhưng sửa một số kiểu dữ liệu: tổng Nước, tổng CNG và áp suất CNG là float32 CDAB hai thanh ghi (`a2610`/`a2611`, `a2810`/`a2811`, `a32677`/`a32678`), không phải uint16; tổng LNG là float64 ABCD bốn thanh ghi; lưu lượng LNG có đơn vị gốc m³/s (tỷ lệ 3600 với mức tăng tổng). Nhiệt độ LNG/CNG không có trong payload. Chi tiết và bằng chứng ở [hợp đồng MQTT dự thảo](MQTT_CONTRACT_DRAFT.md).
- Client ID: Jetson dùng `NDCR2487`; máy phát triển dùng `NDCR2488`. Không dùng `NDCR248` hoặc `tanwsl`.
- Người dùng cung cấp register map Trạm Tổng Điện SELEC MFM384 (Nhóm 3 – Đo lường) và xác nhận Trạm Tổng là topic `DAT_COMMON_0000/F06265036767/r` với `ADDR == "1"`. Chỉ thu thập các khóa MQTT có trong bảng đó; float32 Big-Endian (ABCD) từ cặp `aN`/`aN+1`. Xem [hợp đồng MQTT dự thảo](MQTT_CONTRACT_DRAFT.md).
- Dữ liệu gồm Điện, Nước và Gas. Lịch sử hiện ngắn, chủ yếu từ đồng hồ tổng.
- Q4/2026 ưu tiên phát hiện bất thường; dự báo dùng Last Value, Moving Average, Seasonal Naive, ETS/Holt-Winters làm mô hình cơ sở.
- Giám sát tình trạng Q4 ở cấp hệ thống; không dự đoán chính xác hỏng hóc thiết bị hoặc Remaining Useful Life.
- L0 bất biến, L1 làm sạch/chuẩn hóa, L2 chỉ số và đặc trưng, L3 nhãn có thể gán lại mà không sửa L0.
- Kết quả bất thường gồm trạng thái, mức nghiêm trọng, điểm, loại sự kiện, bằng chứng, thời gian/cửa sổ và phiên bản mô hình hoặc rule.

## Giả định triển khai PoC, chưa phải yêu cầu đã chốt

- Python chuẩn trên Arm64 được dùng cho lõi phân tích nhằm giảm phụ thuộc khi triển khai trên Jetson. MQTT là giao thức đầu vào đã xác nhận; lựa chọn topic filter, QoS, schema payload và cách trả kết quả chưa được quyết định.
- Adapter capture PoC hiện chỉ triển khai MQTT 3.1.1 với phiên duy trì (`clean_session=False`); phiên bản giao thức đã khớp xác nhận mới, còn chính sách session/QoS chưa được chốt. Protocol, QoS, TLS, giới hạn byte mỗi payload, số bản ghi và tổng byte payload L0 phải được chỉ rõ khi chạy CLI. Vượt hạn mức làm ngắt kết nối mà không ghi L0/ACK; các giá trị là tham số thử nghiệm, không phải thông số gateway đã xác nhận.
- L0 của AI là payload MQTT và metadata topic/QoS nguyên trạng Jetson nhận từ gateway; mức chuẩn hóa do gateway thực hiện hiện chưa rõ. L1 tiếp tục kiểm tra và chuẩn hóa cho phân tích.
- Mọi timestamp ở ranh giới AI dùng UTC có múi giờ. Múi giờ địa phương chỉ phục vụ cách diễn giải lịch vận hành.
- Sơ đồ gốc đặt EMS Backend trước AI Adapter, còn luồng gateway → MQTT → Jetson mới được xác nhận. Vị trí bước chuẩn hóa và nơi lưu lịch sử chính chưa được xác định. Broker chấp nhận CONNECT MQTT 3.1.1 và SUBSCRIBE QoS 0 cho hai filter với `NDCR2487`; cần IoT giải thích register map để chuyển payload sang metric EMS. Không dùng lại `NDCR248` khi có thể đang có phiên hoạt động.
- Người dùng xác nhận gateway gửi full frame khi khởi động và mỗi khoảng 30 phút, còn lại chỉ gửi word thay đổi. Điện đánh dấu full frame bằng `isTotal: 1` (chu kỳ đo được khoảng 30,4 phút); Nước/Khí không có `isTotal`, full frame nhận diện qua các khóa số không tiền tố (chu kỳ đo được 30,00 phút ở Nước). PoC ghép full frame với delta và đánh dấu từng giá trị `in_message`/`carried`/`stale`/`missing_word`. Payload không có timestamp đo; L1 ghi `observed_at: null` và dùng `received_at`.
- Broker giữ hàng đợi khoảng 2,9 MB cho mỗi phiên duy trì khi client mất kết nối và giao bù khi kết nối lại; phần vượt mức mất hẳn, và `received_at` của bản tin giao bù là lúc giao. Sau khi mất dữ liệu, ghép word đang giữ có thể cho giá trị sai đến full frame kế tiếp. Mapper Trạm Tổng Điện đánh dấu `stale` sau bản tin trạng thái gateway và sau mọi frame bị từ chối trên topic Trạm Tổng, trừ `register_address_not_mapped` (frame đọc được nhưng không gửi cho `ADDR="1"`), vì word của frame bị từ chối không vào cache. Exporter CSV Điện còn dùng biên đợt giao bù (cửa sổ 10 giây có nhiều hơn `--backlog-window-messages` bản ghi L0) và khoảng trống vượt `--gap-seconds`; hai ngưỡng này bắt buộc khai báo khi chạy, giá trị thử 100 và 60 chưa phải ngưỡng đã chốt. Exporter CSV Nước/Khí dùng cùng các dấu hiệu cho từng trạm: frame bị từ chối trên topic của trạm (trừ frame gửi cho `ADDR` khác), biên đợt giao bù và khoảng trống. Vì mọi bản ghi L0 trong cửa sổ đều được đếm, ngưỡng giao bù phụ thuộc các topic mà capture đăng ký: giá trị thử 100 dành cho capture chỉ thu topic Điện (khoảng 4 bản ghi mỗi cửa sổ), 500 cho capture ba topic Nước/Khí (khoảng 110). `decode-l1` chưa dùng biên giao bù và khoảng trống (cần chốt ngưỡng và nơi khai báo); mapper Nước/Khí chưa có.
- Ngưỡng kỹ thuật, chu kỳ lấy mẫu, số đồng hồ, thời gian lưu dữ liệu, SLA và điều kiện vận hành chưa được cung cấp; không có giá trị mặc định mang ý nghĩa kỹ thuật.
- Nhãn sinh từ rule là nhãn sơ bộ. Chỉ nhãn được kiểm chứng độc lập mới dùng để đánh giá độ chính xác thực tế.
- JSON `events` phiên bản `draft-1` là phép chiếu nội bộ từ báo cáo, chưa phải data contract đầu ra được EMS phê duyệt; xem [bản dự thảo](RESULT_CONTRACT_DRAFT.md).
- Card lớp `models` từ [so sánh baseline dự báo](FORECAST_EVALUATION.md) là kết quả đánh giá PoC; miền giá trị `signed|nonnegative` phải khai báo khi đánh giá và ứng viên dự báo ngoài miền bị loại khỏi lựa chọn. `best_mae_model` không đồng nghĩa mô hình đã huấn luyện đầy đủ hoặc được triển khai.
- [File mẫu MQTT ngoại tuyến](OFFLINE_SAMPLE_FORMAT.md) là định dạng trao đổi **đề xuất**, để kiểm tra payload mà không dùng client ID đang bị ràng buộc. Thời gian nhận khi nhập file không đại diện thời gian MQTT live.
- [Đánh giá nhãn bởi người vận hành](OPERATOR_REVIEW_DRAFT.md) hiện là tài liệu L3 bất biến trỏ đến nhãn rule; tập đánh giá để làm dataset phải chọn tường minh. `reviewer_id` do CLI khai báo, chưa được EMS xác thực hoặc phê duyệt.
- [Review theo bucket](OPERATOR_REVIEW_DRAFT.md) là tài liệu L3 bất biến trỏ tới quan sát trong một báo cáo mà không cần nhãn rule, để có thể đánh giá baseline trên mẫu được chọn. `selection_basis` do người nhập khai báo; PoC chưa chứng minh tính độc lập hoặc đại diện của mẫu.
- `engine_code_hash` trong báo cáo chỉ bao phủ các module giải mã/phân tích; `report_schema_version` đại diện thay đổi định dạng. CLI, benchmark và transaction SQLite không tự đổi hash phân tích, nhưng `report_id` vẫn là ID hiện vật có phiên bản, không phải khóa sự kiện xuyên phiên bản cho EMS.

## Đề xuất cần được đo và chốt

- Chạy adapter, kiểm tra dữ liệu, tính đặc trưng và suy luận trên Jetson; huấn luyện/backtest có thể chạy ngoài thiết bị, rồi phát hành mô hình có phiên bản xuống Jetson.
- Chọn lưu trữ NVMe nếu phải ghi bộ đệm và log thường xuyên. Giữ lịch sử dài hạn ở EMS hoặc kho dữ liệu được quyết định riêng; chưa mặc định Jetson giữ toàn bộ lịch sử.
- Đánh giá theo từng utility, metric, meter và horizon. Với anomaly, đo số cảnh báo sai trên mỗi đồng hồ/ngày, độ trễ phát hiện và kết quả xác minh của người vận hành. Với forecasting, so sánh walk-forward cùng các baseline.
- Tách trạng thái chất lượng dữ liệu/thiếu dữ liệu khỏi bất thường vận hành; kết quả có thể là `insufficient_data` thay vì ép về `normal`.
- Yêu cầu khai báo `min_bucket_coverage` cho từng luồng trong cấu hình triển khai thử; phần mềm không tự chọn ngưỡng. Dự báo cho phép khai báo miền `signed` hoặc `nonnegative`; giá trị âm ở luồng `nonnegative` được gắn `out_of_domain`, không tự cắt về 0.
- Kiểm thử tải trên chế độ nguồn dự định dùng lâu dài, đo RAM, CPU, nhiệt độ, throughput và độ trễ; thông số TOPS không thay thế phép đo này.

## Những quyết định còn mở

1. IoT cần xác nhận phần lệch giữa register map Nước/Khí và payload thật: kiểu float32 CDAB của các counter tổng và áp suất CNG, đơn vị m³/s của lưu lượng LNG, đơn vị Pa của áp suất LNG, vị trí khóa nhiệt độ LNG/CNG, cách nhận diện và chu kỳ full frame Nước/Khí, danh sách `ADDR` thật, và hạn mức hàng đợi broker. Với Điện: trailing comma có phải quy luật gateway không, ý nghĩa bản tin trạng thái gateway gửi khi kết nối lại, và giả thuyết về full frame khi kết nối lại: gateway gửi full frame ngay nếu full frame định kỳ đã đến hạn trong lúc mất kết nối, nếu chưa thì giữ chu kỳ cũ (trong 16 ngày, có full frame trong 10 giây ở 58/60 lần khi full frame gần nhất đã cũ ít nhất 31 phút, và 1/62 lần khi nó mới hơn 30,5 phút).
2. Số meter/tín hiệu, chu kỳ lấy mẫu, độ trễ yêu cầu, định nghĩa cửa sổ thời gian và thời gian lưu trữ?
3. Danh mục metric, đơn vị, ý nghĩa instant/interval/counter, reset/rollover và mapping meter–system?
4. Ngưỡng/rule kỹ thuật do ai cung cấp và phê duyệt? Cách tính severity, event lifecycle và xác minh sự kiện?
5. `next 24h` và `next day` là chuỗi điểm hay tổng lượng tiêu thụ? Horizon cho Nước/Gas?
6. Jetson chỉ suy luận hay bắt buộc huấn luyện, lưu lịch sử và vận hành độc lập khi mất mạng?
7. Ai sở hữu broker và bước chuẩn hóa khi gateway gửi thẳng MQTT tới Jetson, trong khi kiến trúc gốc đi qua EMS Backend? Kết quả AI cần được EMS nhận/ACK theo hợp đồng nào?
8. Độ phủ tối thiểu mỗi bucket và miền giá trị hợp lệ theo từng metric là bao nhiêu? Dự báo `next day` theo ngày lịch ở múi giờ nào?

## Nguồn phần cứng

- [Thông số Jetson Orin Nano Super](https://www.nvidia.com/en-us/autonomous-machines/embedded-systems/jetson-orin/nano-super-developer-kit/)
- [JetPack hiện hành](https://developer.nvidia.com/embedded/jetpack/downloads)
- [NVIDIA Jetson FAQ: developer kit và production module](https://developer.nvidia.com/embedded/faq)
