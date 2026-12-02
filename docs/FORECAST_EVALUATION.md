# So sánh baseline dự báo — phạm vi PoC

## Đã xác nhận từ đặc tả

- Dự báo Điện/Nước/Gas bắt đầu với Last Value, Moving Average, Seasonal Naive và ETS/Holt-Winters.
- Lịch sử còn ngắn; chưa ưu tiên LSTM/Transformer.
- Horizon, độ phân giải và ý nghĩa `next day` theo ngày lịch chưa được chốt cho từng luồng.

## Lựa chọn triển khai PoC

`ems-ai evaluate-forecast` đọc **một báo cáo đã lưu** và chọn chính xác một luồng theo nguồn/đồng hồ/utility/metric/representation. Nó dựng lại chuỗi bucket đều; bucket thiếu, trễ, ước lượng hoặc không hợp lệ không được dùng làm mẫu tốt. Các mô hình được so sánh bằng walk-forward trên cùng thời điểm gốc và cùng số mẫu khởi động. Người chạy khai báo số bước dự báo, cửa sổ trung bình, chu kỳ mùa, số mục tiêu đánh giá tối thiểu, giới hạn điểm dữ liệu và `--value-domain signed|nonnegative`. Giá trị này phải khớp kế hoạch dự báo trong báo cáo nguồn nếu kế hoạch có khai báo miền. Báo cáo có quan sát hợp lệ âm bị từ chối khi chọn `nonnegative`; không tự cắt giá trị âm về 0.

Kết quả được lưu bất biến ở lớp `models` như **model card đánh giá** (`forecast-baselines-v3`): ID báo cáo nguồn, stream, tham số, số mục tiêu đã đánh giá/bỏ qua, số dự báo ngoài miền của từng ứng viên, MAE, WAPE, hash mã đánh giá và `activation_status: not_deployed`. Nếu **cả năm** baseline có đủ số mục tiêu, `best_mae_model` là ứng viên có MAE thấp nhất trong số ứng viên **không có dự báo ngoài miền**; khi hòa điểm dùng thứ tự baseline cố định. Nếu thiếu số mục tiêu, trạng thái là `insufficient_data`; nếu đủ nhưng không có ứng viên hợp lệ, là `no_in_domain_candidate`. Cả hai trạng thái đều không chọn ứng viên. Chạy lại cùng đầu vào/mã không tạo thêm card. Hash đánh giá bao phủ mã baseline và mã tạo card; hash phân tích trong báo cáo nguồn là dấu vết riêng.

Đây là so sánh baseline, **không phải huấn luyện có giám sát**, tối ưu siêu tham số hay triển khai mô hình. Hệ số ETS/Holt-Winters vẫn là giá trị cấu hình mặc định trong thư viện. Việc chọn MAE đã xét miền âm/không âm theo khai báo, nhưng chưa xét lịch sản xuất, chi phí sai số hoặc tính đại diện của dữ liệu. `best_mae_model` chỉ là đề xuất thử nghiệm để kỹ sư vận hành xem xét.

## Cần chốt trước nghiệm thu

1. Với mỗi utility/metric, xác định độ phân giải, horizon và dự báo chuỗi điểm hay tổng lượng; múi giờ của `next day`.
2. Quy định lịch sử tối thiểu, số fold kiểm thử, metric ưu tiên (MAE/WAPE hoặc khác), cách xử lý ngày lễ/ca sản xuất và chất lượng dữ liệu.
3. Chốt miền giá trị hợp lệ cho từng metric, cùng chính sách chấp nhận tần suất đầu ra phi vật lý; PoC hiện loại ứng viên nếu có bất kỳ dự báo ngoài miền nào trên các fold đánh giá.
4. Xác nhận quy trình phê duyệt, phát hành, rollback và theo dõi sai số sau triển khai.

Không dùng card PoC để tuyên bố độ chính xác dự báo thực tế khi chưa có payload và lịch sử đại diện.
