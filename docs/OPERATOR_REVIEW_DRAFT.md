# Đánh giá nhãn rule bởi người vận hành — dự thảo PoC

## Đã xác nhận

Đặc tả L3 yêu cầu tách nhãn tự động, nhãn do rule, nhãn được người vận hành xác minh và nhãn sự kiện/bảo trì khỏi L0. Dữ liệu L0 không được sửa khi thay đổi nhãn. Chưa có giao diện xác thực người vận hành hoặc hợp đồng sự kiện từ EMS.

## Cách bản PoC đang hoạt động

Một nhãn tự động do rule sinh ra là **sơ bộ**. Có thể ghi thêm một tài liệu L3 bất biến trỏ đến nhãn đó:

```sh
ems-ai review-label --db /data/ems-ai.sqlite \
  --review-id TICKET_OR_REVIEW_ID --source-label-id RULE_LABEL_DOC_ID \
  --reviewer-id OPERATOR_ID --value normal --reason 'startup test'
```

`--value` nhận `normal`, `anomaly` hoặc `unresolved`. Cùng `review-id` và nội dung nhập lại không tạo trùng; muốn sửa đánh giá thì dùng ID mới để giữ lịch sử. Lệnh chỉ chấp nhận nhãn rule có báo cáo nguồn trong kho. Nó không sửa nhãn rule hoặc L0.

API `load_review_set(ledger, review_ids, max_reviews=...)` yêu cầu chọn **danh sách ID đánh giá cụ thể**. API trả `VersionedLabel` với một version chung dựa trên danh sách đã chọn để đưa vào `build_labeled_dataset`. `unresolved` được lưu nhưng không thành target. Hai đánh giá cùng một nhãn nguồn, hoặc các nhãn có khoảng thời gian chồng nhau trên cùng luồng, làm tập đánh giá bị từ chối. Không áp dụng quy tắc “đánh giá mới nhất thắng” khi chưa có chính sách được EMS phê duyệt.

Có thể đối chiếu nhãn rule với một tập đánh giá đã chọn:

```sh
ems-ai evaluate-anomaly --db /data/ems-ai.sqlite \
  --review-id operator-review-v1:TICKET_1 \
  --review-id operator-review-v1:TICKET_2 \
  --max-reviews 1000 --max-eligible-labels 100000
```

Đầu ra đếm TP/FP/FN/TN theo báo cáo, rule và luồng đo chính xác; `unresolved` được đếm riêng. `eligible_rule_labels` là số bucket có nhãn nhị phân của **các nhóm được chọn** trong báo cáo nguồn, còn `review_coverage` và `resolved_coverage` cho biết phần đã được xem xét. Precision, recall và false-positive rate có hậu tố `on_reviewed`: chúng **chỉ mô tả mẫu được chọn**, không ước lượng chất lượng toàn nhà máy nếu người vận hành ưu tiên xem cảnh báo đáng ngờ. Mẫu chỉ gồm cảnh báo bất thường thường không có mẫu normal để đo FN/TN. Mẫu số bằng 0 cho giá trị `null`. Các giới hạn trong lệnh chỉ là ví dụ bảo vệ PoC, chưa phải cấu hình vận hành Jetson.

Thời gian tạo đánh giá lấy từ kho dữ liệu lúc ghi, không nhận thời gian người dùng tự khai báo. Vì vậy đánh giá lập sau mốc train/test không thể bị sử dụng làm nhãn train trong backtest mặc định. Khoảng nhãn lấy theo độ rộng bucket của báo cáo nguồn; đây vẫn là cách diễn giải tạm thời của PoC, chờ EMS xác nhận ngữ nghĩa cửa sổ sự kiện.

## Review bucket không phụ thuộc nhãn rule

Để đánh giá baseline thống kê trên cả nơi rule **không** gắn nhãn, `review-observation` trỏ trực tiếp tới một bucket có thật trong báo cáo đã lưu. Timestamp là **cuối bucket** theo UTC. Người nhập phải ghi `selection-basis` (vì sao chọn bucket) và `reason` (căn cứ kết luận); đây là lời khai, phần mềm chưa xác minh cách chọn mẫu hoặc danh tính.

```sh
ems-ai review-observation --db /data/ems-ai.sqlite \
  --review-id CASE_1 --report-id REPORT_ID \
  --source-id SOURCE --meter-id METER --utility water \
  --metric flow --representation instant --timestamp 2026-10-20T07:00:00Z \
  --reviewer-id OPERATOR_ID --value anomaly \
  --selection-basis 'systematic sample' --reason 'operator investigation'

ems-ai evaluate-baseline --db /data/ems-ai.sqlite \
  --review-id operator-observation-review-v1:CASE_1 \
  --max-reviews 1000 --max-eligible-observations 100000
```

Review `normal`/`anomaly` chỉ được ghi cho bucket có chất lượng `valid`; bucket chất lượng khác chỉ có thể `unresolved`. `load_observation_review_set` chuyển các review được chọn tường minh thành nhãn L3 bất biến cho dataset; review trùng hoặc chồng khoảng trên cùng luồng bị từ chối. `evaluate-baseline` so sánh với baseline detection của **chính báo cáo nguồn**, đếm riêng trường hợp baseline `insufficient_data`/`data_quality` là `abstained_reviews`, rồi tính TP/FP/FN/TN trên các review có dự báo nhị phân. Đầu ra nêu số bucket hợp lệ, độ phủ review và độ phủ có thể chấm điểm. Mọi tỷ lệ chỉ mô tả **mẫu đã chọn**; `selection-basis` không chứng minh lấy mẫu ngẫu nhiên, reviewer chưa được xác thực và review có thể chịu ảnh hưởng bởi việc đã thấy kết quả mô hình. Không dùng các tỷ lệ này để công bố độ chính xác toàn hệ thống khi chưa có quy trình lấy mẫu và xác minh độc lập.

Kết quả đánh giá ghi `review_set_version`, ID báo cáo theo từng nhóm, `model_version` và hash mã đánh giá để chạy lại cùng tập review/mã. Nó chỉ được in ra, chưa là model card đã phát hành hoặc bằng chứng nghiệm thu.

## Giả định và giới hạn

- `reviewer-id` do người chạy CLI khai báo, **chưa được xác thực danh tính**. Bản ghi này là lời khai có nguồn gốc, chưa đủ làm bằng chứng phê duyệt chính thức trong sản xuất. EMS cần cung cấp danh tính, quyền hạn và audit trail khi tích hợp.
- Review theo bucket có thể ghi nhận nơi rule không gắn nhãn, nhưng chưa có giao diện chọn mẫu mù/ngẫu nhiên hoặc hợp đồng sự kiện bảo trì độc lập. Độ phủ và kết quả đánh giá phải đọc cùng quy trình lấy mẫu đã khai báo.
- Lý do đánh giá lưu trong SQLite cục bộ; không nhập thông tin nhạy cảm không cần thiết. AI không gửi thông báo và không triển khai giao diện người vận hành.
