# Phản biện kiến trúc EMS AI trên Jetson Orin Nano Super

Tài liệu này đánh giá phạm vi Q4/2026 theo đặc tả người dùng cung cấp và thông tin mới: gateway thu thập Điện/Nước/Gas, gửi tới Jetson bằng MQTT. Đây là đánh giá thiết kế, không phải kết quả thử tải hay xác nhận rằng gateway đã tuân theo data contract dự thảo.

## Yêu cầu đã xác nhận

- AI chỉ nhận dữ liệu từ hệ EMS/gateway, không giao tiếp trực tiếp với meter hoặc PLC. Ba năng lực Q4 là phát hiện bất thường, dự báo và **System Condition Monitoring**. Không tuyên bố dự báo lỗi thiết bị hay Remaining Useful Life.
- Dữ liệu hiện chủ yếu thời gian thực, lịch sử ngắn và cấp đồng hồ tổng. L0 bất biến; L1 kiểm tra/chuẩn hóa; L2 chỉ số/đặc trưng; L3 nhãn tách khỏi L0.
- Kết quả phát hiện bất thường cần trạng thái, mức nghiêm trọng, điểm số, loại sự kiện, bằng chứng, thời gian/cửa sổ và phiên bản rule/mô hình. Rule kỹ thuật ban đầu có thể sinh nhãn tự động.
- Gateway gửi dữ liệu ba utility tới Jetson qua MQTT 3.1.1. Endpoint TCP cổng 1883 và ba topic filter đã được cung cấp; một wildcard bao phủ hai filter cụ thể. ID `NDCR2487` đã được cấp cho phát triển; broker trả `CONNACK 0` và chấp nhận hai filter cụ thể ở QoS 0. Năm message `INVT_COMMON` là JSON object với khóa dạng thanh ghi (`aN`, `ADDR`, `type`, `sign`); ý nghĩa, đơn vị và mapping sang catalog EMS chưa rõ. Người dùng xác nhận topic `DAT_COMMON_0000/F06265036767/r` là nguồn metric điện. Probe nhận một payload 406 byte mà strict parser từ chối nhưng parser chẩn đoán đọc được sau khi bỏ dấu phẩy cuối; điều này khớp với mẫu MQTT Explorer người dùng gửi. Ý nghĩa trường/đơn vị vẫn cần register map. Cơ chế trả kết quả về EMS chưa được xác nhận.

## Phản biện và hệ quả thiết kế

| Điểm cần xem lại | Hệ quả nếu giữ nguyên cách hiểu hiện tại | Đề xuất có thể kiểm chứng |
| --- | --- | --- |
| Sơ đồ gốc đặt EMS Backend trước AI Adapter, nhưng luồng mới là gateway → MQTT → Jetson | Không rõ ai chuẩn hóa, làm chủ broker và giữ lịch sử chính. Hai đường dữ liệu có thể khác nhau. | Chốt sơ đồ luồng thực tế với IoT/EMS; Jetson chỉ subscribe và trả analytics, không nhận nhiệm vụ thu meter. |
| “RAW” có thể bị hiểu là giá trị vật lý gốc từ meter | Jetson chỉ thấy bytes MQTT của gateway; gateway có thể đã đổi đơn vị/tổng hợp. Không thể tái tạo tín hiệu gốc chưa từng nhận. | Định nghĩa L0 tại AI là payload + metadata nhận được; báo cáo lỗi tham chiếu ID/hash L0 thay vì nhân bản payload. Xác nhận L0 toàn hệ thống nằm ở đâu. |
| Một giá trị số không đủ mô tả ý nghĩa phép đo | Công suất tức thời, tổng tiêu thụ trong khoảng và counter tích lũy cần thuật toán khác nhau. Trộn lẫn gây sai đơn vị hoặc đếm đôi. | Mỗi metric cần `kind`, đơn vị, timestamp, khoảng đo nếu có, quy tắc reset/rollover và ID ổn định. Xem [data contract dự thảo](MQTT_CONTRACT_DRAFT.md). |
| Nhãn tự sinh từ threshold/rule bị xem là ground truth | Huấn luyện và đánh giá mô hình trên chính rule đã sinh nhãn chỉ chứng minh khả năng lặp lại rule; không chứng minh phát hiện bất thường thực tế. | Ghi provenance và phiên bản nhãn; tách nhãn rule khỏi xác minh của vận hành/sự kiện bảo trì. Đánh giá cảnh báo sai và trường hợp bỏ sót bằng dữ liệu được kiểm chứng độc lập. |
| Một bucket ít mẫu vẫn có thể cho ra mean/tổng | Một mẫu trong giờ hoặc một khoảng đo ngắn có thể tạo cảnh báo/dự báo giả. | Khai báo chu kỳ và mức phủ tối thiểu theo luồng; bucket thiếu phủ phải có trạng thái chất lượng dữ liệu và được loại khỏi suy luận, đồng thời vẫn giữ giá trị để điều tra. |
| `next hour`, `next 24h`, `next day` chưa có ngữ nghĩa đồng nhất | `next 24h` có thể là 24 điểm hoặc một tổng; `next day` có thể là ngày lịch địa phương. Sai ngữ nghĩa khiến API trả đúng số nhưng sai nhu cầu. | Chốt resolution, horizon, đơn vị đầu ra, múi giờ và quy tắc tổng hợp cho từng utility. Trước mắt đánh giá baseline trên horizon được khai báo cụ thể. |
| Đồng hồ tổng không định vị được hỏng hóc thiết bị | Thay đổi phụ tải có thể do ca sản xuất, sản lượng, mùa hoặc vận hành hợp lệ. | Chỉ báo thay đổi tình trạng **cấp hệ thống** và mức ưu tiên điều tra; khi có telemetry thiết bị + log bảo trì mới mở rộng sang PdM thiết bị. |
| “Chạy trên Jetson” dễ bị đồng nhất với “cần GPU” | Baseline/rule hiện nhẹ; nút thắt có thể là lưu dữ liệu, độ trễ MQTT, RAM, độ ổn định, nguồn và quản lý phiên bản hơn là TOPS. | Chạy CPU trước, đo tải thực rồi mới chọn tăng tốc. Huấn luyện/backtest dài hạn có thể làm ngoài Jetson nếu kiến trúc EMS cho phép. |
| ACK MQTT bị hiểu là kết quả AI đã tới EMS | ACK chỉ chứng minh adapter nhận/lưu; phân tích và phân phối kết quả là các bước khác. Redelivery vẫn có thể xảy ra. | Chốt ID sự kiện ổn định, chính sách replay/idempotency, checkpoint, cơ chế trả kết quả và ACK của EMS; không tuyên bố exactly-once khi chưa có hợp đồng này. |

## Đánh giá phần cứng Jetson

[NVIDIA công bố](https://www.nvidia.com/en-us/autonomous-machines/embedded-systems/jetson-orin/nano-super-developer-kit/) Developer Kit có 8 GB LPDDR5, CPU Arm 6 lõi, hỗ trợ NVMe ngoài và dải công suất 7–25 W. Những thông số đó không đủ để suy ra số meter, tốc độ MQTT hoặc độ trễ chấp nhận được cho EMS. Bản PoC dùng thuật toán CPU; cần đo trên thiết bị thật với số luồng, chu kỳ, kích thước payload, độ dài lịch sử, chế độ nguồn và lưu trữ dự định dùng.

[NVIDIA phân biệt Developer Kit và production module](https://developer.nvidia.com/embedded/faq): kit là nền tảng phát triển/thử nghiệm, không dành cho triển khai sản xuất. Phiên bản JetPack cần chọn theo module và hệ điều hành thực tế rồi kiểm thử container trên đúng image đó; [trang phát hành JetPack](https://developer.nvidia.com/embedded/jetpack/downloads) là nguồn kiểm tra tương thích tại thời điểm triển khai.

## Trình tự đề xuất cho Q4

1. Chốt data contract MQTT và trách nhiệm của gateway/EMS/Jetson; lấy payload đại diện Điện, Nước, Gas, gồm trường hợp mất mẫu, gửi lại, counter reset và dữ liệu trễ.
2. Thu L0 và kiểm tra L1 trước khi phát cảnh báo. Chốt metric, unit, cadence, mức phủ, ngưỡng/rule và lịch vận hành với kỹ sư vận hành; ghi phiên bản và khả năng replay.
3. Triển khai anomaly trước: phân biệt bất thường vận hành với `data_quality`/`insufficient_data`; xác minh cảnh báo cùng người vận hành. Chỉ sau đó mới thêm baseline thống kê và đo cảnh báo sai.
4. Dự báo với Last Value, Moving Average, Seasonal Naive, ETS/Holt-Winters; so sánh walk-forward theo từng luồng/horizon. Nếu lịch sử không đủ một chu kỳ mùa, trả `insufficient_data` thay vì tuyên bố mô hình mùa vụ đã học được.
5. Condition Monitoring báo thay đổi kéo dài ở cấp hệ thống với kỳ tham chiếu được chấp nhận. Không suy diễn thành xác suất hỏng thiết bị. Hoàn thiện hợp đồng kết quả/ACK và chạy thử tải trên Jetson trước nghiệm thu.

## Trạng thái bản PoC trong thư mục này

Đã có MQTT 3.1.1 capture nhiều filter không chồng lặp lưu L0, parser theo schema **dự thảo**, pipeline L1/L2, rule/baseline anomaly, các baseline dự báo, condition monitoring, adapter tạo dataset từ nhãn rule đã lưu, báo cáo có provenance và [phép chiếu kết quả nội bộ](RESULT_CONTRACT_DRAFT.md). `capture` và `watch` là hai tiến trình riêng; `watch` lưu checkpoint snapshot bền vững, chạy lại batch khi L0 tăng và dừng nếu vượt giới hạn bản ghi/byte, tránh bỏ âm thầm lịch sử. Checkpoint này không thay thế trạng thái mô hình theo từng luồng. Chưa có mapper cho payload thực, worker streaming lâu dài có checkpoint theo từng luồng, giao thức xuất kết quả sang EMS, chính sách lưu trữ dài hạn, kiểm thử broker/container trên Jetson hoặc benchmark tải thật. [README](../README.md) nêu cách chạy và [quyết định còn mở](DECISIONS.md) liệt kê đầu vào cần chốt.
