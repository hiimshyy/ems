# Chạy service thu thập dữ liệu (capture) trên Jetson Orin

Tài liệu này chỉ triển khai **một** service: `ems-ai capture` cho Trạm Tổng Điện (`iwoclouddat/DAT/DAT_COMMON_0000/F06265036767/r`), ghi nguyên payload MQTT vào L0 SQLite. Không chạy giải mã, phân tích hay gửi kết quả về EMS. Các file đi kèm:

- `deploy/jetson/ems-ai-capture.service`: unit systemd.
- `deploy/jetson/capture.env.example`: mẫu cấu hình; file thật nằm ở `/etc/ems-ai/capture.env` và chứa mật khẩu.
- `dist/jetson-capture/`: wheel `ems_ai_engine-0.1.0-py3-none-any.whl` (build bằng `uv build --wheel --out-dir dist/jetson-capture`) và `paho_mqtt-2.1.0-py3-none-any.whl`. Cả hai là Python thuần, cài được trên Arm64, không cần Internet.

Môi trường Python được tạo và quản lý bằng [uv](https://docs.astral.sh/uv/). Unit file và các lệnh dưới đây **chưa được chạy thử trên Jetson**; máy phát triển là Windows. Trên Windows đã kiểm tra: `uv venv` + `uv pip install --no-index --find-links dist/jetson-capture` cài được gói, `ems-ai capture --help` chạy.

## Điều kiện trước khi bật

- Jetson dùng JetPack 6 (Ubuntu 22.04, Python 3.10) hoặc Python ≥ 3.10 khác.
- Jetson truy cập được `58.84.1.51:1883`.
- **Không chạy `capture` ở nơi khác với cùng client ID `NDCR2487`** (kể cả máy Windows). Hai phiên cùng ID sẽ đá nhau khỏi broker. Không dùng `NDCR248` hoặc `tanwsl`.
- Nên đặt `/var/lib/ems-ai` trên NVMe nếu có; ghi liên tục lên thẻ SD làm thẻ mòn nhanh.

## Bố trí thư mục trên Jetson

| Đường dẫn                    | Nội dung                                                                                | Quyền                           |
| -------------------------------- | ---------------------------------------------------------------------------------------- | -------------------------------- |
| `/edge-jetson/ai_core/wheels/` | Hai file wheel                                                                           | root, chỉ đọc với user khác |
| `/edge-jetson/ai_core/deploy/` | `ems-ai-capture.service`, `capture.env.example` (bản gốc để tham khảo)          | root                             |
| `/edge-jetson/ai_core/.venv/`  | Môi trường Python do uv tạo; service chạy `/edge-jetson/ai_core/.venv/bin/ems-ai` | root, chỉ đọc với user khác |
| `/etc/ems-ai/capture.env`      | Cấu hình thật, **chứa mật khẩu**                                             | root, 0600                       |
| `/var/lib/ems-ai/`             | DB L0 `ems-l0-capture.sqlite`; systemd tạo bằng `StateDirectory`                   | `emsai`, 0750                  |

Mật khẩu và dữ liệu đo không nằm trong `/edge-jetson/ai_core`, nên có thể chép hoặc thay thư mục này khi cập nhật mà không đụng tới dữ liệu đã thu.

## Cài đặt

1. Trên Jetson, tạo thư mục đích và tạm cho user SSH quyền ghi để chép file:

   ```sh
   sudo mkdir -p /edge-jetson/ai_core/wheels /edge-jetson/ai_core/deploy
   sudo chown -R "$USER" /edge-jetson/ai_core
   ```

   Trên máy phát triển (PowerShell tại thư mục `ems`, thay `user@<ip-jetson>`):

   ```powershell
   scp dist/jetson-capture/*.whl user@<ip-jetson>:/edge-jetson/ai_core/wheels/
   scp deploy/jetson/ems-ai-capture.service deploy/jetson/capture.env.example `
       user@<ip-jetson>:/edge-jetson/ai_core/deploy/
   ```

   Sau đó trả quyền sở hữu về root để user `emsai` không sửa được mã mà service chạy:

   ```sh
   sudo chown -R root:root /edge-jetson/ai_core
   sudo chmod -R go-w /edge-jetson/ai_core
   ls -l /edge-jetson/ai_core/wheels /edge-jetson/ai_core/deploy
   ```
2. Trên Jetson, cài uv cho toàn hệ thống vào `/usr/local/bin` (không sửa shell profile, không tự cập nhật):

   ```sh
   curl -LsSf https://astral.sh/uv/install.sh | sudo env UV_UNMANAGED_INSTALL=/usr/local/bin sh
   uv --version
   ```

   Nếu Jetson không có Internet: trên máy khác tải `uv-aarch64-unknown-linux-gnu.tar.gz` từ [GitHub releases của uv](https://github.com/astral-sh/uv/releases), chép sang Jetson, giải nén và `sudo install -m 755 uv /usr/local/bin/`.
3. Tạo user hệ thống và môi trường Python bằng uv:

   ```sh
   sudo useradd --system --home-dir /var/lib/ems-ai --shell /usr/sbin/nologin emsai
   sudo uv venv /edge-jetson/ai_core/.venv --python /usr/bin/python3 --no-python-downloads
   sudo uv pip install --python /edge-jetson/ai_core/.venv/bin/python \
       --no-index --find-links /edge-jetson/ai_core/wheels \
       --link-mode copy --compile-bytecode "ems-ai-engine[mqtt]"
   /edge-jetson/ai_core/.venv/bin/ems-ai capture --help | head -n 2
   ```

   - Venv dùng Python hệ thống của JetPack (cần ≥ 3.10) và `--no-python-downloads` để uv không tự tải Python vào `/root`, nơi user `emsai` không đọc được.
   - `--link-mode copy` chép file vào venv thay vì hard-link từ cache `/root/.cache/uv`, nên xóa cache uv không ảnh hưởng service.
   - `--compile-bytecode` biên dịch `.pyc` lúc cài, vì service chạy với `ProtectSystem=strict` không ghi được vào `/edge-jetson`.
   - Nếu muốn Python do uv quản lý (ví dụ Python hệ thống < 3.10), đặt nó cạnh venv: `sudo env UV_PYTHON_INSTALL_DIR=/edge-jetson/ai_core/python uv venv /edge-jetson/ai_core/.venv --python 3.10` (cần Internet).
   - Cập nhật phiên bản mới: chép wheel mới vào `/edge-jetson/ai_core/wheels/` (xóa wheel cũ cùng tên gói), chạy lại lệnh `uv pip install ... --reinstall-package ems-ai-engine`, rồi `sudo systemctl restart ems-ai-capture`.
4. Tạo file cấu hình chứa mật khẩu (chỉ root đọc được):

   ```sh
   sudo install -d -m 700 /etc/ems-ai
   sudo install -m 600 -o root -g root /edge-jetson/ai_core/deploy/capture.env.example /etc/ems-ai/capture.env
   sudo nano /etc/ems-ai/capture.env   # thay MQTT_PASSWORD=SET_ON_DEVICE bằng mật khẩu thật
   ```
5. Cài và bật service:

   ```sh
   sudo install -m 644 /edge-jetson/ai_core/deploy/ems-ai-capture.service /etc/systemd/system/
   sudo systemctl daemon-reload
   sudo systemctl enable --now ems-ai-capture
   ```

## Kiểm tra service đang thu

```sh
systemctl status ems-ai-capture
journalctl -u ems-ai-capture -f          # capture không in gì khi chạy tốt; lỗi hiện ở đây
sudo -u emsai /edge-jetson/ai_core/.venv/bin/ems-ai inspect --db /var/lib/ems-ai/ems-l0-capture.sqlite
```

Chạy `inspect` hai lần cách nhau một phút: khi gateway đang gửi, `raw_records` tăng khoảng 20–25. Theo snapshot 13/11/2026, khoảng cách trung vị giữa hai bản tin là 2,4 giây (25 bản tin/phút) và trung bình khoảng 22 bản tin/phút. Nếu không tăng, có thể gateway đang mất kết nối (khoảng 14,6% thời gian trong 16 ngày đầu, có lần gần 6 giờ), chưa chắc service lỗi; xem `journalctl`. `inspect` chỉ in số lượng, không in nội dung.

## Hành vi khi có sự cố

| Tình huống                                                           | Hành vi                                                                                                                                        |
| ---------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| Mất mạng khi đang chạy                                             | Thư viện MQTT tự kết nối lại. Bản tin QoS 0 trong khoảng mất mạng bị mất, không phát hiện được từ payload.                   |
| Jetson khởi động / mạng chưa sẵn sàng                           | Kết nối đầu thất bại → tiến trình thoát lỗi → systemd chạy lại sau 30 giây.                                                      |
| Sai mật khẩu, broker từ chối, payload > 64 KiB, chạm hạn mức L0 | Tiến trình thoát lỗi, systemd thử lại. Quá 5 lần trong 15 phút thì service dừng hẳn ở trạng thái `failed`; xem `journalctl`. |
| `systemctl stop` / tắt máy                                         | Tiến trình dừng ngay. Mỗi bản tin được ghi trong một transaction SQLite nên không có bản ghi dở dang.                             |

Sau khi Jetson hoặc service khởi động lại, phải chờ full frame kế tiếp của gateway (tối đa 30 phút) mới có đủ 35 giá trị khi giải mã; L0 vẫn lưu mọi delta trong lúc đó.

## Hạn mức và dung lượng

`capture.env.example` đặt `MAX_RAW_RECORDS=1200000` và `MAX_TOTAL_RAW_PAYLOAD_BYTES=734003200` (700 MiB). Đây là giá trị thử PoC, chưa được IoT/EMS xác nhận. Ước tính ban đầu giả định khoảng 39.000 bản tin/ngày và 550 byte mỗi bản tin, tức đủ khoảng 30 ngày; tốc độ thực tế thấp hơn:

- Snapshot 13/11/2026 (16,02 ngày từ 28/10 16:26) có trung bình **27.489 bản ghi/ngày**, tính cả lúc gateway mất kết nối, và 533 byte mỗi bản tin. Đến lúc đó đã dùng 36,70% hạn mức bản ghi và 31,99% hạn mức byte.
- Hạn mức bản ghi chạm trước, vào khoảng **11/12/2026**, tức khoảng 44 ngày sau khi bắt đầu thu. Nếu sau 13/11 ngày nào cũng đông như ngày đông nhất đã thấy (06/11: 31.749 bản ghi), hạn mức chạm khoảng 07/12/2026. Hạn mức byte chạm khoảng 17/12/2026.
- File SQLite lớn khoảng 1,5 lần tổng payload vì có metadata và chỉ mục, tức khoảng 0,96 GB khi chạm hạn mức bản ghi nếu tăng tuyến tính; cần đo trên thiết bị.

PoC chưa có cơ chế xóa dữ liệu cũ. Khi chạm hạn mức, service dừng hẳn; muốn thu tiếp thì dừng service, chuyển file DB đi nơi khác (hoặc đổi `EMS_DB` sang file mới) rồi bật lại.

## Lấy dữ liệu về để xem

Không chép trực tiếp file đang được ghi. Tạo bản sao nhất quán bằng SQLite backup API vào `/edge-jetson/ai_core/data/` (thư mục chỉ user SSH đọc được, vì bản sao chứa giá trị đo):

```sh
sudo install -d -m 700 -o "$USER" -g "$USER" /edge-jetson/ai_core/data
SNAP=/edge-jetson/ai_core/data/ems-l0-capture-$(date +%Y%m%d-%H%M).sqlite
sudo /edge-jetson/ai_core/.venv/bin/python -c "
import sqlite3, sys
src = sqlite3.connect('file:/var/lib/ems-ai/ems-l0-capture.sqlite?mode=ro', uri=True)
dst = sqlite3.connect(sys.argv[1])
src.backup(dst)
print('integrity:', dst.execute('PRAGMA integrity_check').fetchone()[0])
print('rows, first, last:', dst.execute('SELECT COUNT(*), MIN(received_at), MAX(received_at) FROM raw_events').fetchone())
dst.close(); src.close()
" "$SNAP"
sudo chown "$USER:$USER" "$SNAP" && chmod 600 "$SNAP"
ls -lh /edge-jetson/ai_core/data/
```

Khi cập nhật phần mềm trong `/edge-jetson/ai_core`, không xóa thư mục `data/`. DB service đang ghi vẫn ở `/var/lib/ems-ai/`.

Trên máy phát triển (PowerShell), kéo bản sao về rồi xuất CSV như các lần trước:

```powershell
scp edge@<ip-jetson>:/edge-jetson/ai_core/data/ems-l0-capture-YYYYMMDD-HHMM.sqlite "D:\OneDrive - DATGROUP\Projects\ems\data\"
uv run python scripts/export_tram_tong_csv.py --db data/ems-l0-capture-YYYYMMDD-HHMM.sqlite `
  --output data/tram-tong.csv --rows all --gap-seconds 60 --backlog-window-messages 100 `
  --max-records 1200000 --max-total-payload-bytes 734003200
```

CSV có hai cột nhãn:

- `delivery=backlog_suspected` khi cửa sổ 10 giây chứa dòng đó có **nhiều hơn** `--backlog-window-messages` bản ghi L0 (số bản ghi > ngưỡng). Đó là bản tin broker giao bù, `timestamp` là lúc giao chứ không phải lúc đo. Cửa sổ tính liên tiếp từ bản ghi L0 đầu tiên, và mọi bản ghi L0 đều được đếm, bất kể topic, nên ngưỡng phụ thuộc các topic mà capture đăng ký. Tham số này bắt buộc và không có giá trị mặc định. 100 là giá trị thử cho service hiện chỉ thu topic Điện, chưa phải ngưỡng đã chốt: đợt giao bù lúc khởi động có 2.700 / 2.562 / 663 bản ghi trong ba cửa sổ, còn cửa sổ live dày nhất trong 16 ngày có 13 (đợt dồn 13 bản tin lúc 28/10 18:47:00–18:47:05, giờ VN); các cửa sổ live khác có tối đa 11.
- `trust=after_gap` từ dấu hiệu mất dữ liệu đến full frame kế tiếp, vì giá trị ghép từ word cũ có thể sai. `--gap-seconds` là khoảng trống giữa hai bản tin Trạm Tổng được coi là có thể mất dữ liệu; 60 giây là giá trị thử, chưa phải ngưỡng đã chốt.

Lọc `delivery=live` và `trust=ok` trước khi phân tích theo thời gian. Hai dòng `trust=ok` liên tiếp **chưa chắc liên tục**: khi gateway kết nối lại, full frame thường đến ngay sau bản tin trạng thái và xóa cờ, nên dòng đầu tiên sau outage vẫn `ok`. Snapshot 13/11 có 52 cặp dòng live ok liên tiếp cách nhau hơn 60 giây, dài nhất 5h52m21s. Phép tính sai phân hay tích phân phải tự cắt chuỗi khi khoảng cách `timestamp` quá lớn. Các dấu hiệu mất dữ liệu được mô tả trong [hợp đồng MQTT dự thảo](MQTT_CONTRACT_DRAFT.md).

## Bảo mật

- Mật khẩu chỉ nằm trong `/etc/ems-ai/capture.env` (root, 0600). systemd đọc file này trước khi chạy tiến trình dưới user `emsai`; mật khẩu không xuất hiện trên dòng lệnh tiến trình.
- MQTT đang chạy không mã hóa (`--no-tls`) theo cấu hình broker hiện tại; chỉ chấp nhận trên mạng thử nghiệm tin cậy.
- DB L0 chứa giá trị đo thật; bảo vệ như dữ liệu EMS.
