# EMS AI Engine — PoC cho Jetson Orin Nano Super

Lõi phân tích chuỗi thời gian cho Điện, Nước và Gas. Theo thông tin đã xác nhận, gateway thu thập dữ liệu và gửi tới Jetson qua MQTT; AI không đọc trực tiếp đồng hồ hay PLC. Bản PoC hiện có luồng **thu và lưu payload MQTT → kiểm tra schema L1 theo trang hoặc phân tích batch thủ công/định kỳ → lưu kết quả trong SQLite**. Vòng phân tích định kỳ vẫn dùng lịch sử hữu hạn; chưa có worker suy luận streaming lâu dài hoặc cơ chế phát kết quả về EMS.

## Trạng thái yêu cầu

**Đã xác nhận:** Q4/2026 ưu tiên phát hiện bất thường, sau đó là dự báo bằng các baseline đơn giản và giám sát tình trạng **cấp hệ thống**. Dữ liệu hiện chủ yếu ở đồng hồ tổng, lịch sử ngắn, chưa đủ lịch sử hỏng hóc để huấn luyện dự báo lỗi thiết bị hoặc Remaining Useful Life. L0 giữ nguyên dữ liệu nhận được; L1 kiểm tra/chuẩn hóa; L2 tính chỉ số/đặc trưng; L3 giữ nhãn tách khỏi L0.

**Giả định của PoC:** payload mà lệnh `analyze` hiểu là **một measurement envelope JSON cho mỗi MQTT message** theo [data contract dự thảo](docs/MQTT_CONTRACT_DRAFT.md). L0→L1 hiện chỉ chuẩn hóa trailing comma cho đúng topic điện đã xác nhận và nhận diện cấu trúc register chưa ánh xạ (chỉ lưu tên/kiểu trường trong L1). Nó không biến thanh ghi thành kW/kWh. Cấu hình JSON nêu đích danh từng luồng đo, đơn vị, chu kỳ, ngưỡng và horizon. SQLite là kho cục bộ PoC. Những điều này chưa phải giao diện tích hợp được IoT/EMS phê duyệt.

**Đề xuất cần xác minh:** chốt payload/topic thực tế, ánh xạ metric và đơn vị, ngưỡng từ kỹ sư vận hành, hợp đồng trả kết quả về EMS, thời gian lưu dữ liệu và SLA. Sau đó đo throughput, bộ nhớ, CPU, nhiệt độ và độ trễ trên Jetson với tải và chế độ nguồn thực tế. Xem [bảng quyết định và câu hỏi còn mở](docs/DECISIONS.md).

[Bản phản biện kiến trúc](docs/ARCHITECTURE_REVIEW.md) phân tích sự khác nhau giữa sơ đồ EMS Backend → AI ban đầu và luồng MQTT mới, ý nghĩa L0 trên Jetson, giới hạn nhãn tự động, và các điều kiện trước nghiệm thu Q4.

[Thiết kế chuyển sang worker tăng dần](docs/INCREMENTAL_WORKER_DESIGN.md) nêu trạng thái cần lưu, tác động của dữ liệu đến muộn và những quyết định IoT/EMS phải chốt trước khi thay vòng replay hữu hạn.

[Bảng đối chiếu mục tiêu–bằng chứng](docs/REQUIREMENTS_TRACEABILITY.md) chỉ rõ phần nào đã được kiểm thử ở PoC, phần nào còn thiếu dữ liệu hoặc xác nhận từ EMS/IoT/Jetson.

## Thành phần hiện có

- `contract.py`, `pipeline.py`: kiểm tra phép đo, chuẩn hóa đơn vị/thời gian, xử lý trùng, trễ, mất mẫu, counter reset và resampling. L1 từ chối JSON có tên trường trùng lặp nhưng giữ bytes gốc ở L0. Bucket dưới mức phủ tối thiểu được cấu hình sẽ không được xem là mẫu hợp lệ cho phát hiện bất thường/dự báo.
- `anomaly.py`: rule ngưỡng và độ lệch trung vị/MAD; điểm bất thường không phải xác suất hỏng hóc.
- `incremental_baseline.py`: trạng thái rolling baseline có lịch sử hữu hạn cho bucket L2 đã chốt, có thể serialize/khôi phục và từ chối bucket cũ cần replay. Kết quả trên chuỗi theo thứ tự đã được so với batch; chưa được nối vào `watch`.
- `forecast.py`: Last Value, Moving Average, Seasonal Naive, ETS/Holt và Holt-Winters cộng mùa vụ; đánh giá walk-forward.
- `features.py`, `dataset.py`, `dataset_adapter.py`: đặc trưng chỉ dùng dữ liệu trước thời điểm dự đoán, nhãn có nguồn/phiên bản, chia train/test theo thời gian; adapter đọc nhãn rule đã lưu và lấp các bucket trống với giới hạn số điểm. Ánh xạ một nhãn tại timestamp thành khoảng `[timestamp, timestamp + bucket_width)` là giả định PoC, chờ EMS chốt ngữ nghĩa cửa sổ sự kiện.
- `condition.py`: thay đổi và xu hướng kéo dài ở **cấp hệ thống** theo kỳ tham chiếu được cấu hình.
- `storage.py`, `mqtt_adapter.py`: lưu nguyên bytes MQTT cùng topic/QoS/retained và cờ vận chuyển MQTT `DUP` vào L0 SQLite trước khi ACK QoS 1/2. Cờ `DUP` của DB cũ/file ngoại tuyến là `chưa biết`; `true` chỉ gợi ý broker gửi lại, không phải ID phép đo để tự gộp. Thống kê số bản ghi/byte và payload lớn nhất được cập nhật khi ghi; API `read_raw_page` đọc trong watermark đã chốt theo cursor `rowid`, giới hạn số bản ghi và byte payload. API `commit_worker_page` lưu cursor, L1 sơ bộ, trạng thái theo luồng, tài liệu và outbox trong một giao dịch có đối chiếu toàn bộ bản ghi L0. API `read_worker_l1_page` đọc L1 trong cursor đã commit, giới hạn số bản ghi/byte và báo lỗi nếu có hàng L0 chưa được giải mã. API `commit_worker_l1_page` cho công đoạn kế tiếp đối chiếu trang L1 nguồn và lưu cursor/trạng thái/kết quả/outbox nguyên tử; chưa có công đoạn suy luận sử dụng API này.
- `decode_worker.py`: đọc L0 theo trang và ghi L1 **chỉ qua bước giải mã/schema** cùng cursor; bản tin lạ/bị từ chối có mã lỗi để kiểm tra lại, không sao chép payload. Chưa xử lý trùng, trễ, counter, bucket hoặc suy luận AI; mapper hiện theo contract JSON dự thảo, riêng bốn topic frame thanh ghi (Điện `F06265036767`, Nước `PUMP001`, LNG `GAS001`, CNG `GAS002`, `ADDR` trạm tổng) đi qua `tram_tong_map.py` và `water_gas_map.py`.
- `quality_worker.py`: đọc L1 theo trang, giữ timestamp lớn nhất đã thấy theo từng luồng và lưu riêng các tín hiệu `out_of_order` hoặc `late` khi cấu hình có mức trễ cho phép. Trạng thái, sự kiện và cursor được ghi nguyên tử. Đây là tín hiệu Data Quality theo thứ tự nhận, không phải anomaly hay quyết định chốt bucket; trùng/xung đột và sửa kết quả cũ còn cần chính sách riêng.
- `schema_profile.py`: thống kê cấu trúc payload L0 theo topic với giới hạn bản ghi/kích thước; không in giá trị trường, phục vụ đối chiếu schema gateway trước khi viết mapper.
- `sample_import.py`: nhập file mẫu MQTT JSONL ngoại tuyến có giới hạn vào L0, giữ nguyên payload bytes và nhập lại cùng file không tạo trùng.
- `watch_job.py`: kiểm tra L0 định kỳ và chạy lại phân tích khi có bản ghi mới; checkpoint SQLite theo cấu hình/phiên bản giúp tránh xử lý lại snapshot đã hoàn tất sau khởi động lại. Đây là vòng chạy PoC có giới hạn, chưa phải worker streaming lâu dài.
- `benchmark.py`: phát lại cùng một snapshot L0 nhiều lần để đo thời gian tường, CPU và RAM tiến trình trên Linux; không ghi báo cáo/nhãn mới.
- `synthetic_load.py`: tạo fixture Điện/Nước/Gas có giới hạn, đánh dấu rõ dữ liệu tổng hợp để chạy benchmark lặp lại trên Jetson; đường nhập ngoại tuyến dùng một transaction SQLite.
- `result_projection.py`: chiếu báo cáo nội bộ sang JSON kết quả `draft-1` cho anomaly, forecast và condition để đối chiếu với EMS; chưa phát ra hệ thống ngoài.
- `delivery_outbox.py`, `storage.py`: chuẩn bị bản chiếu kết quả trong hàng đợi SQLite có ID ổn định và dấu vết ACK nội bộ; chưa có adapter gửi hoặc kiểm chứng ACK từ EMS.
- `cleaning.py`, `tramtong_buckets.py`, `bucket_detector.py`, `tramtong_incidents.py`, `tramtong_events.py`, `tramtong_tags.py`, `fa_report.py`, `baseline_run.py`: chuỗi sự kiện **trạm tổng điện** (làm sạch dùng chung, bucket, robust z-score, gộp incident, `ems-event-v1`, báo cáo báo nhầm, một lệnh `baseline-run`). Xem [chuỗi sự kiện trạm tổng](docs/TRAMTONG_EVENT_PIPELINE.md). Đây là bản nháp chưa được EMS duyệt; ngưỡng là đề xuất.
- `forecast_evaluation.py`: so sánh năm baseline dự báo trên cùng các fold walk-forward, lưu model card đánh giá có phiên bản vào lớp `models`; không tự triển khai ứng viên.
- `operator_review.py`: ghi đánh giá của người vận hành vào L3 dưới dạng tài liệu bất biến trỏ đến nhãn rule, và nạp một tập đánh giá được chọn tường minh vào dataset; danh tính người đánh giá hiện do CLI khai báo, chưa được EMS xác thực.
- `anomaly_evaluation.py`: đếm TP/FP/FN/TN và độ phủ trên tập đánh giá được chọn, phân nhóm theo báo cáo/rule/luồng; các tỷ lệ chỉ có ý nghĩa trong tập được xem xét.
- `batch_job.py`, `report_store.py`: đọc lại một snapshot L0 có giới hạn, phân tích và lưu báo cáo cùng nhãn rule trong một transaction. Báo cáo ghi snapshot cấu hình, phiên bản mapper, phiên bản định dạng và hash các module giải mã/phân tích; sửa CLI hoặc cách ghi SQLite không tự đổi hash phân tích. Thay cấu hình/rule hoặc phiên bản gói vẫn có thể tạo báo cáo mới.

Việc lưu trước ACK giảm nguy cơ mất message khi xử lý, nhưng **chưa bảo đảm exactly-once**: MQTT có thể gửi lại và hiện chưa có ID sự kiện ổn định do gateway xác nhận. L0 có thể chứa bản tin trùng; cờ `DUP` được giữ để điều tra chứ không quyết định bỏ bản tin. Tách trạng thái dữ liệu lỗi/thiếu khỏi bất thường vận hành; nhãn tự sinh từ rule chỉ là nhãn sơ bộ.

Với phép đo JSON bị L1 từ chối, báo cáo chỉ giữ `raw_event_id`, hash payload, thời điểm nhận và mã lỗi để truy vết về L0; nó không sao chép nguyên payload vào tài liệu kết quả. Bản tin không giải mã được cũng được ghi bằng ID L0 và mã lỗi. Đây là định dạng báo cáo **nội bộ** của PoC, chưa phải hợp đồng trả kết quả cho EMS.

## Cài đặt và thử trên máy phát triển

Yêu cầu Python 3.10 trở lên. Lõi phân tích dùng thư viện chuẩn; `capture` cần extra `paho-mqtt`. Môi trường phát triển được quản lý bằng [uv](https://docs.astral.sh/uv/): `.python-version` ghim Python 3.10 (cùng phiên bản với JetPack 6 và Dockerfile), `uv.lock` ghim phiên bản phụ thuộc.

```sh
uv sync --extra mqtt
uv run python -m unittest discover -s tests -v
uv run ems-ai --help
```

Các lệnh `ems-ai ...` và `python scripts/...` trong tài liệu này chạy trên máy phát triển bằng cách thêm tiền tố `uv run`.

Một số bài kiểm thử cần CSV đo thật nằm ngoài git. Đặt `EMS_DATA_DIR` trỏ tới thư mục chứa chúng (chỉ đọc) để chạy; nếu không, các bài đó bị bỏ qua kèm thông báo nêu tên biến. Trạng thái ngày 07/12/2026: 286 bài, 4 bài bỏ qua khi không có `EMS_DATA_DIR`.

`examples/synthetic-config.json` là **ví dụ tổng hợp để thử phần mềm**, gồm ba utility. Tất cả tên meter, metric, đơn vị, chu kỳ, mức phủ bucket tối thiểu, ngưỡng, horizon và ngày tham chiếu trong đó chỉ là giá trị minh họa; **không dùng để vận hành nhà máy**. Cấu hình thực phải được đối chiếu với payload gateway và xác nhận bởi IoT/EMS cùng kỹ sư vận hành. Bộ nạp cấu hình từ chối trường lạ, khóa JSON trùng, luồng thiếu metric/đơn vị hoặc tham số bắt buộc.

Mỗi cấu hình dự báo phải khai báo miền giá trị `signed` hoặc `nonnegative`. Nếu mô hình cộng xu hướng cho ra giá trị âm trên luồng `nonnegative`, báo cáo gắn trạng thái `out_of_domain` và giữ giá trị gốc để điều tra; không tự sửa dự báo thành 0.

## Thu dữ liệu và chạy phân tích

Người dùng đã cấp client ID `NDCR2487` cho phát triển. Broker đã chấp nhận CONNECT MQTT 3.1.1 và SUBSCRIBE QoS 0 cho hai filter cụ thể. Probe nhận 5 object JSON từ `INVT_COMMON`. Theo người dùng, topic `iwoclouddat/DAT/DAT_COMMON_0000/F06265036767/r` chứa metric điện. Một payload trực tiếp bị strict JSON parser từ chối nhưng parse được thành object sau khi chỉ bỏ dấu phẩy cuối trong bộ nhớ; điều này khớp với mẫu MQTT Explorer. Probe không lưu hoặc sửa raw payload. Cấu trúc gồm `type`, `ADDR`, `sign` và trường `aN`; danh sách metric Điện đang chờ bảng register map. Probe giới hạn đã đọc 5 payload Nước và 5 payload Gas: JSON hợp lệ, khớp một phần các khóa register IoT cung cấp; các khóa gas thể tích/áp suất/nhiệt độ chưa xuất hiện trong mẫu ngắn. Giá trị đo không được in/lưu, và giá trị `ADDR` chưa được xác minh. Xem [hợp đồng MQTT dự thảo](docs/MQTT_CONTRACT_DRAFT.md). Có thể nhờ kỹ sư IoT xuất file theo [định dạng mẫu ngoại tuyến dự thảo](docs/OFFLINE_SAMPLE_FORMAT.md), rồi dùng `ems-ai import-sample` và `profile`. Việc nhập file không đụng tới phiên MQTT đang chạy. Thời gian nhận trong L0 lúc đó là **thời điểm nhập**, nên chỉ dùng mẫu ngoại tuyến để kiểm tra schema/mapper; tín hiệu `late` của `quality-l1` trên dữ liệu nhập như vậy phản ánh thời điểm nhập, không chứng minh độ trễ gateway hay dữ liệu đến muộn trong vận hành.

Các lệnh dưới đây minh họa shell trên Jetson/Linux. `NDCR2487` là ID dev đã được cấp; thay broker, topic và đường dẫn bằng giá trị triển khai, đồng thời xác nhận QoS và quyền đọc với IoT. `capture` chạy liên tục; dừng bằng Ctrl+C. Trước khi có decoder được xác nhận cho payload gateway, chỉ có thể kiểm thử `analyze` bằng dữ liệu tổng hợp theo contract dự thảo.

```sh
ems-ai capture --db /data/ems-ai.sqlite --host BROKER_HOST --port 1883 \
  --topic 'FILTER_A_FROM_IOT' --topic 'FILTER_B_FROM_IOT' \
  --client-id NDCR2487 \
  --protocol 3.1.1 --qos 1 --max-payload-bytes 1048576 \
  --max-raw-records 10000 --max-total-raw-payload-bytes 52428800 --no-tls

ems-ai inspect --db /data/ems-ai.sqlite

python scripts/export_l0_csv.py --db /data/ems-ai.sqlite \
  --output /data/ems-l0-snapshot.csv

ems-ai profile --db /data/ems-ai.sqlite \
  --max-records 10000 --max-payload-bytes 1048576

ems-ai decode-l1 --db /data/ems-ai.sqlite \
  --config examples/synthetic-config.json \
  --max-page-records 500 --max-page-payload-bytes 1048576 \
  --max-total-body-bytes 1048576 --max-pages 10

ems-ai quality-l1 --db /data/ems-ai.sqlite \
  --config examples/synthetic-config.json \
  --max-page-records 500 --max-page-body-bytes 1048576 \
  --max-output-records 1500 --max-total-output-bytes 1048576 --max-pages 10

ems-ai analyze --db /data/ems-ai.sqlite \
  --config examples/synthetic-config.json \
  --max-records 10000 --max-total-payload-bytes 52428800 --queue-results

ems-ai watch --db /data/ems-ai.sqlite \
  --config examples/synthetic-config.json \
  --max-records 10000 --max-total-payload-bytes 52428800 --poll-seconds 10 \
  --queue-results

ems-ai report --db /data/ems-ai.sqlite --id REPORT_ID_FROM_ANALYZE

ems-ai events --db /data/ems-ai.sqlite --id REPORT_ID_FROM_ANALYZE

ems-ai queue-report --db /data/ems-ai.sqlite --id REPORT_ID_FROM_ANALYZE
ems-ai pending-deliveries --db /data/ems-ai.sqlite \
  --max-records 100 --max-total-body-bytes 52428800

ems-ai benchmark --db /data/ems-ai.sqlite \
  --config examples/synthetic-config.json \
  --max-records 10000 --max-total-payload-bytes 52428800 --iterations 3
```

`capture` yêu cầu ba hạn mức do người triển khai chọn: byte **mỗi message**, số bản ghi L0 và tổng byte payload L0. Hạn mức tổng được kiểm tra trong giao dịch SQLite trước khi ghi; message vượt mức làm adapter ngắt kết nối mà không lưu L0 hoặc ACK QoS 1/2. `inspect` in số bản ghi và tổng byte payload hiện có để theo dõi. Những hạn mức này không giới hạn dung lượng file SQLite (metadata, chỉ mục, báo cáo, nhãn, outbox) hoặc RAM đỉnh: thư viện MQTT nhận message vào RAM trước khi callback kiểm tra. Các mức trong ví dụ chỉ để thử PoC, chưa được IoT/EMS xác nhận. Cần chính sách lưu trữ/thu hồi dài hạn trước khi vận hành liên tục; bản PoC dừng rõ ràng khi đầy hạn mức L0.

`scripts/export_l0_csv.py` xuất snapshot L0 đến một watermark cố định. CSV giữ nguyên payload UTF-8 trong một cột; payload không phải UTF-8 được ghi Base64 và có cột chỉ rõ encoding. Đây là bản xuất dữ liệu thô, chưa có cột metric đã giải mã.

`decode-l1` xử lý tối đa số trang được chỉ định mỗi lần gọi và ghi mỗi phép đo đã qua kiểm tra schema hoặc mã lỗi tương ứng vào bảng `worker_l1` bất biến. Cursor chỉ tiến cùng giao dịch ghi L1; lần chạy sau tiếp tục từ đó. Khóa phiên bản L1 phụ thuộc contract/decoder và registry đơn vị; đổi ngưỡng anomaly, forecast hoặc độ rộng bucket không buộc giải mã lại L0, còn đổi cách chuẩn hóa đơn vị tạo phiên bản L1 mới. Output JSON chỉ nêu số lượng và cursor, nhưng bảng L1 chứa giá trị đo nên phải bảo vệ DB như dữ liệu EMS. Bước này **chưa** làm Data Quality xuyên bản ghi hay thay thế `analyze`/`watch`. Riêng Trạm Tổng Điện (`F06265036767`, `ADDR="1"`), `decode-l1` giải mã 35 metric SELEC MFM384 theo register map người dùng cung cấp, chỉ thu thập khóa có trong bảng. Sau bản tin trạng thái gateway (gateway kết nối lại) hoặc một frame bị từ chối trên topic này (trừ `register_address_not_mapped`, frame không gửi cho `ADDR="1"`), mọi word đang giữ bị đánh dấu `stale` cho tới khi được gửi lại hoặc có full frame kế tiếp; xem [hợp đồng MQTT dự thảo](docs/MQTT_CONTRACT_DRAFT.md). Cấu hình ví dụ là dữ liệu tổng hợp; cần mapper payload thật trước khi dùng cho gateway.

`quality-l1` xử lý phần L1 đã commit, in số bản tin được nhận/từ chối cùng số tín hiệu đi lùi thời gian/quá trễ; JSON cũng nêu cursor L1 nguồn và watermark L0 để thấy dữ liệu còn chờ giải mã. Sự kiện chất lượng được lưu trong `worker_quality_events`, tách khỏi L3 anomaly. `allowed_lateness_seconds: null` nghĩa là **không** đánh dấu quá trễ; giá trị trong cấu hình tổng hợp chỉ dùng để thử. Bước này chưa nhận diện đầy đủ trùng/xung đột, `gap_before`, counter reset hay sửa kết quả đã phát. Các giới hạn trang/output trong ví dụ là mức thử PoC, không phải định mức Jetson.

`inspect` chỉ in số bản ghi và tổng byte payload L0, không in nội dung. `profile` thống kê số bản tin, QoS, retained, cờ MQTT `DUP` (kể cả `chưa biết`), loại JSON và tên/kiểu trường cấp cao nhất theo topic; nó **không in giá trị trường**, nhưng tên topic và tên trường vẫn có thể nhạy cảm khi chia sẻ báo cáo. Payload quá giới hạn chỉ được đếm, không giải mã. `analyze` chốt một snapshot L0 rồi kiểm tra **cả số bản ghi lẫn tổng byte payload ngay trong SQLite** trước khi nạp dữ liệu vào RAM Jetson. `watch` chạy trong tiến trình riêng cạnh `capture`, chốt snapshot L0 và phân tích lại toàn bộ snapshot hữu hạn khi có dữ liệu mới. Checkpoint lưu trong SQLite theo cấu hình, phiên bản mã và chế độ xếp kết quả; sau khởi động lại nó bỏ qua snapshot đã hoàn tất. Checkpoint chỉ tiến sau khi báo cáo, nhãn và mục outbox được yêu cầu đã lưu; nếu lỗi giữa chừng, lần chạy sau phát lại an toàn theo ID. Đây **chưa phải xử lý tăng dần theo từng luồng**: mỗi snapshot mới vẫn đọc lại toàn bộ L0. `watch` **dừng với lỗi khi L0 vượt một trong hai giới hạn**, không bỏ qua bản ghi cũ để tiếp tục. Các mức 10.000 bản ghi, 1 MiB mỗi payload cho `profile`, 50 MiB tổng payload cho `analyze`/`watch` và 10 giây kiểm tra trong ví dụ chỉ là mức bảo vệ bộ nhớ để thử PoC, không phải kích thước tải hoặc chính sách EMS đã xác nhận. Byte payload không bằng RAM đỉnh sau giải mã; cần đo thực tế trên Jetson. Khi dữ liệu tích lũy dài hạn, cần worker streaming có trạng thái theo từng luồng sau khi chốt schema gateway và chính sách lịch sử. `analyze`/`watch` in `report_id`, số raw/decoded/rejected, lỗi giải mã, số nhãn rule và trạng thái từng luồng. `report` in tài liệu JSON đã lưu theo ID đó; đây là báo cáo nội bộ PoC, **chưa phải API/result contract EMS**. Nếu payload gateway không khớp contract dự thảo, bytes vẫn ở L0 và được ghi nhận là lỗi giải mã hoặc dữ liệu bị từ chối. Cần viết mapper hoặc sửa schema sau khi nhận mẫu thật từ kỹ sư IoT.

`benchmark` đọc lại **cùng một snapshot L0** cho mọi lần đo, không tạo tài liệu `results`/`labels`. JSON đầu ra ghi phiên bản/hash mã, hash cấu hình và ID đầu vào, số bản ghi/byte, thời gian tường và CPU từng lần. Trên Linux (gồm Jetson), nó đọc `VmRSS` và `VmHWM` từ `/proc/self/status`; `VmHWM` là đỉnh **cả vòng đời tiến trình**, không phải đỉnh riêng của từng lần chạy. Trên hệ khác, hai số RAM có thể là `null`. Phép đo này chỉ bao gồm giải mã và phân tích, không gồm MQTT, phát kết quả về EMS hoặc tải sản xuất; cần đo riêng các phần đó trên Jetson bằng payload thật.

[Hướng dẫn tạo tải tổng hợp và phép đo tham chiếu](docs/SYNTHETIC_BENCHMARK.md) cung cấp fixture có thể chạy lại, cùng giới hạn diễn giải kết quả Windows. Fixture được đánh dấu `synthetic_benchmark`; không dùng để chọn ngưỡng kỹ thuật hoặc công bố năng lực Jetson.

`events` tạo [bản chiếu kết quả dự thảo](docs/RESULT_CONTRACT_DRAFT.md) từ một báo cáo đã lưu. Nó giữ các trường anomaly được yêu cầu và biểu diễn forecast/condition riêng, nhưng chỉ in JSON; giao thức xuất, vòng đời sự kiện và ACK của EMS vẫn chưa được chốt.

`--queue-results` là tùy chọn của `analyze`/`watch` để xếp bản chiếu sau khi lưu báo cáo và nhãn; `queue-report` cho phép xếp một báo cáo đã có. `pending-deliveries` in metadata các mục đang chờ, không in payload. Chưa có tiến trình gửi tới EMS và chưa có ACK thực, nên không coi mục đã xếp hàng là đã được EMS tiếp nhận. Báo cáo cùng các nhãn rule được ghi trong một transaction; xếp hàng là transaction kế tiếp và có thể chạy lại an toàn theo ID. Các giới hạn trong ví dụ là mức thử PoC, cần đo trước khi dùng trên Jetson.

`evaluate-forecast` nhận ID báo cáo, định danh đầy đủ của một luồng cùng `--steps-ahead`, `--moving-window`, `--seasonal-period`, `--min-evaluated`, `--max-points` và `--value-domain signed|nonnegative`; `model --id MODEL_DOC_ID` đọc [model card đánh giá dự báo](docs/FORECAST_EVALUATION.md). Chỉ chọn ứng viên MAE tốt nhất trong số mô hình không tạo dự báo ngoài miền trên các fold; card luôn có `activation_status: not_deployed`.

`review-label` ghi một [đánh giá nhãn rule dự thảo](docs/OPERATOR_REVIEW_DRAFT.md) mà không sửa L0 hoặc nhãn tự sinh. `evaluate-anomaly` so sánh nhãn rule với các review ID được chọn và báo cả số mẫu/độ phủ. Tập nhãn dùng cho đánh giá/huấn luyện phải chọn cụ thể; kết luận xung đột bị từ chối. CLI chưa xác thực danh tính người đánh giá, nên đây chưa phải quy trình phê duyệt vận hành.

`review-observation` cho phép đánh giá một bucket trong báo cáo **không cần nhãn rule**; `evaluate-baseline` đối chiếu baseline thống kê với các review bucket đã chọn, báo riêng trường hợp mô hình không đủ dữ liệu. Cần khai báo lý do chọn mẫu để người đọc đánh giá nguy cơ thiên lệch. Xem [quy trình L3 dự thảo](docs/OPERATOR_REVIEW_DRAFT.md); tỷ lệ trên tập review chưa phải độ chính xác thực địa.

Phải chọn tường minh protocol, QoS và `--tls` hoặc `--no-tls`. Có thể lặp `--topic` cho các filter **không chồng lặp**; hai filter cụ thể trong [ảnh/topic đã cung cấp](docs/MQTT_CONTRACT_DRAFT.md) đều nằm trong wildcard rộng thứ ba, nên không đăng ký cả ba. Broker dùng **MQTT 3.1.1**, phù hợp với adapter PoC. Dòng `--no-tls` chỉ minh họa mạng thử nghiệm tin cậy; nếu broker dùng TLS, thay bằng `--tls --ca-certs /path/to/ca.pem`. Với tài khoản, thêm `--username USER --password-env MQTT_PASSWORD_ENV` và đặt mật khẩu trong biến môi trường tương ứng. Không đưa mật khẩu trực tiếp trên dòng lệnh. `NDCR2487` đã được broker chấp nhận ở bước CONNECT và SUBSCRIBE QoS 0 cho hai filter cụ thể; probe đọc metadata của tối đa năm bản tin, không lưu payload. [Probe](scripts/mqtt_connect_probe.py) hỏi mật khẩu qua prompt. Có thể lặp lại phép thử: `python scripts/mqtt_connect_probe.py --host 58.84.1.51 --port 1883 --client-id NDCR2487 --username iwoclouddat --topic 'iwoclouddat/DAT/INVT_COMMON_0000/#' --topic 'iwoclouddat/DAT/DAT_COMMON_0000/#' --listen-seconds 15 --max-messages 5`. `NDCR248` là ID cũ có thể đang hoạt động, không dùng để thử. Topic/filter và mức QoS trong ví dụ là tham số thử nghiệm, chưa phải giá trị khuyến nghị cho hệ thống.

## Chuỗi sự kiện trạm tổng điện

Chuỗi này đi từ CSV snapshot của Trạm Tổng (đường L1 dùng cùng bước làm sạch) đến sự kiện và báo cáo báo nhầm. Mọi tham số nằm trong file cấu hình bắt buộc (`examples/tramtong-pipeline.json` bucket 15 phút theo Research; `examples/tramtong-pipeline-spec.json` bucket 60 s, gộp 300 s theo spec). Các giá trị là đề xuất, chưa được anh Sỹ hay kỹ sư vận hành chốt; [so sánh hai cấu hình](docs/TRAMTONG_CONFIG_COMPARISON.md) trên snapshot 16 ngày.

```sh
ems-ai baseline-run --csv tram-tong.csv --config examples/tramtong-pipeline.json \
  --max-rows 450000 --max-events 200000 --out-dir out/run1 --min-day-coverage-hours 16 --with-v0
```

Lệnh ghi `events.jsonl` (`ems-event-v1`, có thể chứa giá trị đo trong `evidence.peak`), `dq-events.jsonl`, `fa_report.json`/`.md` (chỉ số đếm, không giá trị đo) và `manifest.json` (commit, SHA-256 dữ liệu và cấu hình, lệnh, SHA-256 đầu ra, thời gian, RAM đỉnh trên Linux hoặc `null`). Giới hạn bắt buộc, không ghi đè, cùng đầu vào/cấu hình/commit cho cùng byte đầu ra. `tramtong-events` và `tramtong-fa-report` chạy riêng từng phần. Schema nháp nằm ở `docs/ems-event-v1.schema.json` và `docs/ems-dq-event-v1.schema.json`; [mô tả định dạng đầu ra](docs/EMS_EVENT_V1.md); [hợp đồng dữ liệu đầu vào](docs/EMS_DATA_CONTRACT_V1.md). Hàng đợi outbox có thể nhận sự kiện (`--db` ở `tramtong-events`) nhưng chưa có tiến trình gửi và chưa có ACK từ EMS.

Chưa có nhãn của người vận hành, nên chưa có số liệu về độ chính xác hay báo nhầm thực địa.

## Container và giới hạn triển khai

Dockerfile dùng Python 3.10 trên CPU, không yêu cầu CUDA cho các baseline hiện tại. Có thể thử `docker build -t ems-ai:dev .` trên môi trường có Docker. Khi chạy, gắn volume có quyền ghi vào `/data`; tài khoản không phải root trong container cần quyền ghi lên bind mount. Ví dụ:

```sh
docker run --rm -v /path/to/writable-data:/data ems-ai:dev \
  inspect --db /data/ems-ai.sqlite
```

Sau khi cài gói hoặc build image **trên đúng Jetson/Image đích**, có thể chạy kiểm tra ngoại tuyến trong một thư mục ghi được:

```sh
ems-ai validate-device --output-parent /data/validation --start 2026-10-01T00:00:00Z \
  --steps 500 --copies 1 --max-records 1500 \
  --max-total-payload-bytes 1048576 --iterations 3
```

Lệnh dùng template tổng hợp được đóng trong gói; có thể thay bằng `--template PATH` cho fixture tùy chỉnh. Nó tạo thư mục con duy nhất, lưu `environment.json` và `smoke.json` (hoặc `error.json` nếu lỗi). Smoke test chạy ba utility qua phân tích, outbox và checkpoint sau mở lại DB, đồng thời trả benchmark. Kết quả `passed` chỉ xác nhận đường chạy **ngoại tuyến trên tải tổng hợp** ở môi trường vừa chạy; chưa thử MQTT, payload thực, phát kết quả EMS, nguồn/nhiệt hoặc SLA. Kiểm tra hostname và metadata thiết bị trước khi chia sẻ. Các giới hạn trong ví dụ là tham số thử PoC.

Script [jetson_offline_validate.sh](scripts/jetson_offline_validate.sh) là cách thay thế trong mã nguồn, chưa được thực thi thử do môi trường Windows chặn Bash/WSL. Sau khi cài wheel trên Jetson, có thể chép script từ repository và chạy:

```sh
bash scripts/jetson_offline_validate.sh /data/validation python3
```

Tham số thứ nhất là thư mục ghi được; tham số thứ hai có thể là đường dẫn Python trong virtual environment đã cài `ems-ai-engine`. Script tạo `environment.txt`, `smoke.json`, `smoke.stderr` trong thư mục con mới và không kết nối broker. Xem xét hostname, thông tin hệ điều hành và mount trong `environment.txt` trước khi chia sẻ. Đây là bài kiểm tra ngoại tuyến; [kế hoạch kiểm chứng Jetson](docs/JETSON_VALIDATION.md) còn yêu cầu phép đo tải thật và MQTT.

Bản này đã qua unit test và một bài kiểm thử tích hợp L0 → giải mã → L1/L2 → anomaly/forecast cho cả ba utility → condition cấp hệ thống → L3/báo cáo bằng dữ liệu **tổng hợp** trên máy phát triển. Wheel Python thuần đã build ngoại tuyến và CLI chạy từ bản cài tách biệt trên Windows. **Chưa build/chạy container, benchmark hoặc kiểm thử broker/payload thật trên Jetson**. Vòng `watch` PoC có checkpoint cho replay snapshot, nhưng chưa có worker streaming có trạng thái theo từng luồng để vận hành không giới hạn, giám sát tiến trình, phát kết quả về EMS, cơ chế replay lỗi tự động, chính sách lưu trữ dài hạn hoặc quản trị vòng đời model production. Theo [NVIDIA Jetson FAQ](https://developer.nvidia.com/embedded/faq), Developer Kit dành cho phát triển/PoC; nếu triển khai sản xuất cần đánh giá module và carrier phù hợp.

[Hướng dẫn chạy service thu thập trên Jetson](docs/JETSON_CAPTURE_SERVICE.md) triển khai riêng `capture` bằng systemd (`deploy/jetson/`), chưa gồm giải mã hay phân tích.

[Kế hoạch kiểm chứng trên Jetson](docs/JETSON_VALIDATION.md) liệt kê dữ liệu cần thu, bài kiểm tra chức năng và các chỉ số tài nguyên để đo trước khi nghiệm thu.
