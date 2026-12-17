# Data contract MQTT — dự thảo để đối chiếu với kỹ sư IoT

## Đã xác nhận

Gateway thu thập dữ liệu Điện, Nước và Gas rồi gửi tới Jetson bằng MQTT. Người dùng đã cung cấp broker dạng `tcp://` trên cổng `1883` và ba topic filter:

```text
iwoclouddat/DAT/INVT_COMMON_0000/#
iwoclouddat/DAT/DAT_COMMON_0000/#
iwoclouddat/DAT/+/#
```

Filter thứ ba bao phủ hai filter cụ thể ở trên; không đăng ký cả ba cùng lúc để tránh nhận trùng. Chưa rõ cần thu toàn bộ nhánh `DAT` hay chỉ hai nguồn cụ thể. Theo xác nhận của người dùng, broker dùng **MQTT 3.1.1**. Tài khoản đã cung cấp trước đây bị ràng buộc với client ID `NDCR248`; người dùng nay cấp `NDCR2487` để phát triển. Broker đã xác thực ID mới và trả SUBACK QoS 0 cho cả hai filter cụ thể. Có payload thật từ `INVT_COMMON` và topic Điện cụ thể; format register/đơn vị vẫn chưa được giải thích. `tcp://` ở đây là kết nối không TLS; không lưu thông tin đăng nhập trong mã nguồn hoặc tài liệu. AI không giao tiếp trực tiếp với đồng hồ/PLC.

Thử kết nối trước đây bằng một client ID ngẫu nhiên đã tới broker nhưng bị từ chối ở bước CONNACK với lý do `Bad user name or password`. Với `NDCR2487`, broker trả **CONNACK mã 0 (Accepted)** cho MQTT 3.1.1 và **SUBACK cấp QoS 0 cho cả hai filter cụ thể**. Probe dùng `clean_session=true`, dừng sau tối đa 5 bản tin hoặc 15 giây và chỉ in topic, kích thước cùng kiểu/tên trường; payload và mật khẩu không được lưu/in. Đã nhận 5 bản tin từ `INVT_COMMON` và 5 bản tin từ topic Điện cụ thể. **Không thử `NDCR248` trên broker đang hoạt động**: kết nối thứ hai dùng cùng client ID có thể chiếm phiên hiện hữu.

### Quan sát payload sơ bộ

Probe ban đầu nhận JSON object từ `INVT_COMMON`. Người dùng xác nhận topic `iwoclouddat/DAT/DAT_COMMON_0000/F06265036767/r` dùng để đọc metric Điện. Subscribe trực tiếp topic này được SUBACK QoS 0. Một lượt nhận 5 message (420–613 bytes) bị strict JSON parser từ chối. Sau mẫu MQTT Explorer người dùng cung cấp có dấu phẩy cuối, probe đọc trực tiếp thêm một payload (406 bytes): strict parser từ chối, nhưng sau khi bỏ dấu phẩy ngay trước dấu đóng trong bộ nhớ thì parse thành JSON object với `type`, `ADDR`, `sign` dạng chuỗi và khóa `aN` dạng số nguyên. Điều này xác nhận ít nhất payload đó có trailing comma trên wire; không phải bằng chứng payload nhị phân. Raw payload không được lưu hoặc thay đổi. Cần register map/decoder giải thích `aN`, `type`, `ADDR`, `sign`, kiểu dữ liệu, hệ số scale, signedness, byte order, ID meter, timestamp và chu kỳ publish trước khi ánh xạ thành measurement. Các payload trước đó chưa được kiểm tra riêng bằng phép làm sạch này.

### Mẫu hiển thị do người dùng cung cấp

Mẫu cho thấy metadata chuỗi (`type`, `ADDR`, `sign`) và nhiều trường số nguyên đánh chỉ số thưa (`a2`, `a3`, …, `a161`). Các giá trị `aN` trong mẫu nằm trong miền số nguyên không dấu 16-bit, nên có thể là word thanh ghi; đây chỉ là suy luận từ miền giá trị, chưa phải encoding đã xác nhận. Không suy diễn mỗi `aN` là một metric hay cách ghép cặp thanh ghi IEEE-754 nếu thiếu register map. Mẫu được giữ ở hội thoại; chưa thêm các giá trị thiết bị vào repo.

### Nước, Khí LNG và Khí CNG — register map IoT đối chiếu với payload thật (trạm tổng `ADDR=1`)

Nguồn: register map do kỹ sư IoT cung cấp (`modbus_register_map_water_gas.md` ở thư mục gốc workspace). Theo tài liệu đó, khí có hai hệ: **LNG** trên `GAS001` và **CNG** trên `GAS002`; trường `ADDR` phân biệt trạm tổng (`1`) với trạm nhánh (`2`, `3`…). Tài liệu IoT ghi client ID `tanwsl`; PoC **không** dùng ID này.

Bằng chứng đối chiếu (chỉ đọc cấu trúc và thống kê tổng hợp, không ghi giá trị đo vào tài liệu):

- `data/ems-l0-live.sqlite`: 18 phút ngày 22/10, `PUMP001` và `GAS001`.
- `data/ems-l0-water-gas-20261030.sqlite`: 14,7 phút ngày 30/10, cả ba topic, client ID `NDCR2488`.
- `data/ems-l0-water-gas-20261031-40m.sqlite`: 40 phút ngày 31/10, cả ba topic, client ID `NDCR2488`. Khoảng 2 phút đầu là hàng đợi broker giao bù (xem mục hành vi broker bên dưới); mọi phép kiểm chéo chỉ dùng phần dữ liệu trực tiếp sau đó.

Phương pháp kiểm chéo counter: mức tăng của tổng thể tích trong khoảng thu trực tiếp được so với tích phân lưu lượng tức thời theo `received_at` trong cùng khoảng. Tỷ lệ 1,000 nghĩa là cách giải mã và đơn vị khớp nhau.

**Nước tổng — `iwoclouddat/DAT/DAT_COMMON_0000/PUMP001/r`**

| Metric | Khóa MQTT | Tài liệu IoT | Kết quả trên payload thật |
| --- | --- | --- | --- |
| `water_flow_rate_m3h` (m³/h) | `a3874` (word thấp), `a3875` (word cao) | float32 CDAB | ✅ Khớp. Chuỗi liền mạch; ABCD cho giá trị rác |
| `water_total_volume_m3` (m³) | `a2610` (word thấp), `a2611` (word cao) | uint32/uint16, chỉ nêu `a2610` | ❌ Tài liệu sai kiểu. Là **float32 CDAB** hai thanh ghi. Mức tăng / tích phân lưu lượng = **1,000** trong 32 phút. `a2611` chỉ có trong full frame |

**Khí LNG tổng — `iwoclouddat/DAT/DAT_COMMON_0000/GAS001/r`**

| Metric | Khóa MQTT | Tài liệu IoT | Kết quả trên payload thật |
| --- | --- | --- | --- |
| `lng_actual_flow_rate` | `a30000`, `a30001` | float32 ABCD, m³/h | ✅ ABCD đúng. ⚠️ Đơn vị gốc là **m³/s**: mức tăng tổng / tích phân giá trị gốc = **3600,04** trong 38 phút (và 3603 trong 1,85 phút ngày 30/10). Muốn ra m³/h phải nhân 3600 |
| `lng_normal_flow_rate` | `a30002`, `a30003` | float32 ABCD, Nm³/h | ✅ ABCD đúng. ⚠️ Cũng là **Nm³/s**, tỷ lệ **3600,08** |
| `lng_temperature_c` | `a30022` | float32/int16 | ❌ Không xuất hiện (cả `a30022` lẫn `a30023`), kể cả trong full frame |
| `lng_absolute_pressure` | `a30024`, `a30025` | float32/uint16, bar(a) | ⚠️ ABCD cho chuỗi liền mạch nhưng độ lớn bậc 10⁵, khớp với **Pa** gần áp suất khí quyển hơn là bar(a). Register map của IoT (`modbus_register_map_water_gas.md`, dòng 58) đã ghi giá trị gốc là **Pa** và bar(a) = Pa ÷ 100000; `scripts/export_water_gas_csv.py` đã áp dụng hệ số này. Còn chờ IoT xác nhận bằng văn bản cho payload thật |
| `lng_total_volume_m3` | `a30028`–`a30031` | uint32/float32 | ✅ Là **float64 ABCD** bốn thanh ghi. `a30028` chỉ có trong full frame |
| `lng_total_normal_volume_nm3` | `a30032`–`a30035` | uint32/float32 | ✅ **float64 ABCD** bốn thanh ghi. `a30032` chỉ có trong full frame |

Khóa `a30040`–`a30043` xuất hiện trong full frame LNG nhưng không có trong tài liệu IoT; không thu thập.

**Khí CNG tổng — `iwoclouddat/DAT/DAT_COMMON_0000/GAS002/r`**

| Metric | Khóa MQTT | Tài liệu IoT | Kết quả trên payload thật |
| --- | --- | --- | --- |
| `cng_actual_flow_rate_m3h` | `a2013` (thấp), `a2014` (cao) | float32, không ghi thứ tự word | ✅ **CDAB**. ABCD cho giá trị rác |
| `cng_normal_flow_rate_nm3h` | `a2009` (thấp), `a2010` (cao) | float32 | ✅ **CDAB** |
| `cng_temperature_c` | `a2017` | int16 chia 10 | ❌ Không xuất hiện, kể cả trong full frame |
| `cng_total_volume_m3` | `a2610` (thấp), `a2611` (cao) | uint32/uint16 | ❌ Tài liệu sai kiểu. Là **float32 CDAB**; tỷ lệ với tích phân lưu lượng thực = **1,000** trong 29 phút |
| `cng_total_normal_volume_nm3` | `a2810` (thấp), `a2811` (cao) | uint32/uint16 | ❌ Là **float32 CDAB**; tỷ lệ với tích phân lưu lượng quy đổi = **1,000** |
| `cng_absolute_pressure_bar` | `a32677` (thấp), `a32678` (cao) | uint16 chia 1000 | ❌ Chia 1000 cho chuỗi nhảy loạn. Là **float32 CDAB** hai thanh ghi, chuỗi ổn định. Khóa đúng là `a32677` (không phải `a2677`); đơn vị bar(a) theo tài liệu, chưa kiểm chéo độc lập |

Full frame CNG còn có `a2612`, `a2613`, `a2812`, `a2813` (ghép float32 cho 0); không có trong tài liệu, không thu thập.

**Đặc điểm payload chung của Nước/Khí**

- JSON hợp lệ (không có trailing comma như topic Điện). Metadata: `ADDR` là **số nguyên** (Điện là chuỗi `"1"`), `SN` là chuỗi. Không có timestamp đo.
- Mỗi `ADDR` gửi khoảng 1 bản tin mỗi giây; mỗi bản tin chỉ chứa word đã thay đổi, giống topic Điện.
- **Full frame không có `isTotal`.** Nhận diện được nhờ các khóa số không tiền tố `a` (khoảng 29 khóa ở Nước, 23 ở LNG, 50 ở CNG); word ít thay đổi (`a2611`, `a2811`, `a30028`, `a30032`…) chỉ xuất hiện trong khung này. Full frame được gửi cho mọi `ADDR` gần như cùng lúc.
- Chu kỳ full frame: Nước quan sát hai khung trực tiếp cách nhau đúng **30,00 phút**. Khí chỉ thấy một khung trực tiếp mỗi lần thu, nhưng khoảng cách giữa full frame LNG ngày 30/10 và ngày 31/10 bằng đúng 41 chu kỳ 30 phút, nên nhiều khả năng cũng là 30 phút.
- Topic Nước thực tế có `ADDR` 1, 2, 3, 4, 5, 6, 7 (tài liệu IoT nêu nhánh 2–3); các `ADDR` 2, 5, 7 gửi khóa `a8`, `a9` không có trong tài liệu. Topic LNG có `ADDR` 1–3, CNG có `ADDR` 1–2.
- Tải đo được trên cả ba topic (mọi `ADDR`): khoảng 11 bản tin/giây.

Bảng đối chiếu ở dạng CSV để trao đổi với IoT: `docs/iot-register-review-water-gas.csv` (không chứa giá trị đo). Dữ liệu trạm tổng đã giải mã theo các kết luận trên được xuất bằng `scripts/export_water_gas_csv.py`: một file mỗi trạm, một dòng cho mỗi bản tin `ADDR=1`, với cột `delivery`/`trust` theo cùng quy tắc như CSV Trạm Tổng Điện (mục mapping Trạm Tổng Điện bên dưới).

- **`delivery`:** dòng là `backlog_suspected` khi cửa sổ 10 giây của nó có **nhiều hơn** `--backlog-window-messages` bản ghi L0 (số bản ghi > ngưỡng), ở bất kỳ vị trí nào trong file; ngược lại là `live`. Ngưỡng bắt buộc khai báo, không có giá trị mặc định. Trước đây exporter chỉ đánh dấu đợt giao bù ở đầu file, so với 3 lần trung vị số bản tin mỗi cửa sổ của cả snapshot.
- **`trust=after_gap`** từ dấu hiệu mất dữ liệu đến full frame kế tiếp, tính riêng cho từng trạm. Dấu hiệu: vào hoặc ra khỏi một đợt giao bù, khoảng trống lớn hơn `--gap-seconds` giữa hai dòng live, và frame bị từ chối trên topic của trạm, trừ frame gửi cho `ADDR` khác. Frame bị từ chối gồm payload không đọc được (có thể là frame `ADDR=1`) và frame `ADDR=1` có word không hợp lệ (bị bỏ cả frame); word của các frame này không vào cache. Frame đọc được của `ADDR` khác, hoặc không có `ADDR`, không mang word nào của trạm tổng nên không phải dấu hiệu. Trong bốn DB Nước/Khí (30/10, 31/10, 02/11, 04/11) không có frame bị từ chối hay thiếu `ADDR` trên ba topic này: mọi frame đều là JSON object có `ADDR` số nguyên.
- **Ngưỡng phụ thuộc các topic mà capture đăng ký**, vì mọi bản ghi L0 trong cửa sổ đều được đếm, bất kể topic hay `ADDR`. Với ba topic Nước/Khí, cửa sổ trung vị có 110 bản ghi và cửa sổ live dày nhất có 111, ở cả bốn DB. Đợt giao bù lúc khởi động ngày 31/10, 02/11 và 04/11 đều dài 12 cửa sổ; cửa sổ nhỏ nhất trong mỗi đợt có 2.050 / 2.090 / 1.674 bản ghi, lớn nhất 3.185 / 2.748 / 2.592. DB 30/10 không có đợt giao bù. Capture chỉ thu topic Điện có khoảng 4 bản ghi mỗi cửa sổ, nên hai loại capture không dùng chung một ngưỡng. 500 là giá trị thử cho capture ba topic Nước/Khí, chưa phải ngưỡng đã chốt: gấp 4,5 lần cửa sổ live dày nhất và nhỏ hơn 3,3 lần so với cửa sổ nhỏ nhất trong đợt giao bù.
- **Kết quả với `--gap-seconds 60 --backlog-window-messages 500`:** nhãn `delivery`/`trust` của cả 12 file trùng với CSV hiện có trong `data/`, vì mỗi DB chỉ có một đợt giao bù, nằm ở đầu file, và không có frame bị từ chối. Khoảng cách dài nhất giữa hai dòng live liên tiếp là 1,36 giây, nên mọi `--gap-seconds` từ 1,4 giây trở lên cho cùng nhãn.

**Mapper trong codebase (từ 16/12/2026):** `src/ems_ai/water_gas_map.py` (`water_gas_main_station_v1`) đưa trạm tổng `ADDR=1` của ba topic này vào `decode-l1` bằng cùng thuật toán snapshot như `tram_tong_map.py` (cache word theo topic, full frame làm mốc neo, dấu hiệu mất dữ liệu, nhãn `in_message`/`carried`/`stale`/`missing_word`), nên L1 của Nước/Khí đi qua `tram_tong_l1_adapter` và bước làm sạch như Điện. Khác với Điện:
  - `ADDR` là số nguyên `1`. `ADDR` khác (kể cả chuỗi `"1"`) bị từ chối `register_address_not_mapped` và không tính là dấu hiệu mất dữ liệu.
  - Không có `isTotal`: full frame là frame có từ 10 khóa số thuần (`FULL_FRAME_MIN_PLAIN_KEYS`, cùng ngưỡng thử của `export_water_gas_csv.py`).
  - Thứ tự word theo từng metric: float32 CDAB cho Nước và CNG, float32 ABCD cho lưu lượng và áp suất LNG, float64 ABCD (4 word) cho tổng thể tích LNG.
  - Đổi đơn vị ngay ở L1: lưu lượng LNG nhân 3600 (m³/s, Nm³/s → m³/h, Nm³/h), áp suất LNG chia 100000 (Pa → bar(a)). Mục tham số trong L1 giữ `source_unit` cho các metric này.
  - Tên metric theo tài liệu IoT (`lng_actual_flow_rate_m3h`, `lng_normal_flow_rate_nm3h`...), khác tên cột của `export_water_gas_csv.py` (`lng_actual_flow_m3h`, `lng_normal_flow_nm3h`).
  - Không map nhiệt độ LNG/CNG (không có trong payload) và các khóa không có trong tài liệu IoT (`a30040`–`a30043`, `a2612`, `a2613`, `a2812`, `a2813`, `a8`, `a9`); chỉ đếm vào `ignored_key_count`.
  - Mapper chỉ lo L1. Chưa có phát hiện bất thường, baseline hay dự báo cho Nước/Khí; `watch`/`analyze` chưa dùng L1 này.

  **Tổng thể tích có thể lệch giữa hai full frame (quan sát, chưa xác nhận nguyên nhân).** Trên bốn DB thật có 19 bước nhảy từ 1.000 đơn vị trở lên giữa hai frame `ADDR=1` liên tiếp cách nhau 0,9–1,8 giây, không có dấu hiệu mất dữ liệu: 9 bước ở frame delta mà word cao vẫn là word đang giữ (nhãn `carried`), 9 bước ở full frame (word cao cập nhật), 1 bước ở delta có đủ hai word. Giả thuyết: word cao của các tổng thể tích hiếm khi nằm trong frame delta (`a2611` có trong 2 trên 15.017 frame delta Nước và trong 0 frame delta CNG ở bốn DB), nên khi word thấp tràn qua một nấc thì giá trị sai một lũy thừa của 2 cho đến full frame kế tiếp (cùng hiện tượng như đoạn "Ghép word" ở trên, nhưng xảy ra không cần mất dữ liệu). Giả thuyết này chỉ giải thích một phần (theo kiểm tra của EMS QA): cả 9 bước ở full frame và 4 trong 9 bước ở delta (CNG ×3, Nước ×1) khớp việc word cao được cập nhật; 5 bước ở delta của LNG (float64, 4 word) **chưa được giải thích**. Mapper không phát hiện được vì không có dấu hiệu nào trong payload. Việc dùng tổng thể tích (consumption từ counter) cần chặn hiện tượng này; chưa làm, cần IoT xác nhận.

  Đối chiếu trên bốn DB thật (30/10, 31/10, 02/11, 04/11) với CSV của `export_water_gas_csv.py`: 45.078 dòng `ADDR=1` của ba trạm, loại frame và trạng thái `no_full_frame_yet` trùng 100 %, 160.696 giá trị so sánh, 0 giá trị lệch (dung sai tương đối 1e-6), 93.364 giá trị float32 không đổi đơn vị trùng từng ký tự. Đối chiếu này không kiểm các nhãn `delivery`/`trust` do backlog hoặc khoảng trống (exporter tính, `decode-l1` không), cũng không thay cho xác nhận của IoT về mã hóa và đơn vị. `decode-l1` đổi khóa worker (`draft-l1-page-v6`), nên ledger đã có sẽ được giải mã lại từ đầu. Service trên Jetson hiện chỉ thu topic Điện.

### Hành vi broker và gateway quan sát được

- **Hàng đợi phiên duy trì có giới hạn khoảng 2,9 MB.** Capture dùng `clean_session=False`, nên broker giữ bản tin QoS 0 cho client ID khi client ngắt kết nối và giao bù khi kết nối lại. Hai lần kết nối lại đều nhận khoảng 2,9 MB payload giao dồn: Jetson `NDCR2487` 5.913 bản tin / 2.939.497 byte (chỉ topic Điện, khoảng 3 giờ 46 phút dữ liệu); Windows `NDCR2488` 31.163 bản tin / 2.917.433 byte (ba topic Nước/Khí, khoảng 47 phút dữ liệu). Với topic Điện, phần giao bù phủ gần trọn khoảng 3 giờ 45 phút chưa thu trước đó (sai số vài phút), nên không có phần nào bị bỏ để biết broker giữ phần nào khi hàng đợi đầy; vì kích thước gần hạn mức, cũng không loại trừ được việc hàng đợi vừa đầy đúng lúc cuối. Với Nước/Khí ngày 31/10, khoảng dữ liệu bị mất nằm ngay sau phần giao bù (xem ý dưới), phù hợp với việc broker giữ phần cũ hơn và bỏ bản tin đến sau khi đầy; điều này chưa được kiểm chứng thêm. Dữ liệu vượt hạn mức mất hẳn. Chưa có xác nhận chính thức từ phía vận hành broker.
- **`received_at` của bản tin giao bù là thời điểm giao, không phải thời điểm đo.** Phần giao bù đến dồn trong vài chục giây đến khoảng 2 phút.
- **Ghép word sau khi mất dữ liệu cho giá trị sai.** Sau phần giao bù ngày 31/10 có khoảng thời gian bị mất; word cao của tổng Nước và tổng CNG đã đổi trong khoảng đó nhưng bản tin chứa thay đổi không bao giờ đến. Ghép word thấp mới với word cao cũ cho giá trị sai đúng một lũy thừa của 2 (bước nhảy 8.192 và 2.048 đơn vị) cho đến full frame kế tiếp. Mapper phải coi mọi word đang giữ là không tin cậy sau dấu hiệu mất dữ liệu (kết nối lại, giao bù, khoảng trống lớn) cho đến full frame kế tiếp. Với Trạm Tổng Điện, `tram_tong_map.py` làm điều này từ `tram_tong_mfm384_measurement_v3` (xem mục mapping bên dưới); `water_gas_map.py` giữ cùng cơ chế cho Nước/LNG/CNG, nhưng `decode-l1` hiện chỉ đánh dấu mất dữ liệu khi một frame bị từ chối (`mark_rejected_frame`); giao bù (backlog) và khoảng trống lớn **chưa** được đánh dấu ở L1, cả với Điện. Giao bù chỉ được loại khỏi chấm điểm khi gắn `delivery` bằng `annotate_delivery` (R3); khoảng trống chỉ xóa lịch sử baseline (R4) và không đánh dấu word đang giữ. Vì vậy L1 Nước/Khí sau giao bù hay khoảng trống có thể mang word thấp mới ghép word cao cũ mà vẫn nhãn `carried`, cho đến full frame kế tiếp.
- **Bản tin trạng thái gateway.** Trên topic Điện, mỗi khi gateway kết nối lại broker có một bản tin không có `ADDR`, gồm các khóa `CLIENT_ID`, `DNS`, `FWVer`, `TAC`, `TYPE`, `UPDATE_OK_FLAG`, `softVersion`. Snapshot 16 ngày (28/10 16:26 → 13/11 16:53, giờ VN) có 122 bản tin như vậy, không bản tin nào nằm trong đợt giao bù. Cả 122 bản tin có cùng giá trị ở mọi khóa (so bằng hash), nên nội dung không phân biệt được các lần kết nối lại.
  - **Mất kết nối:** có 100 khoảng trống trên 60 giây giữa hai bản tin live (tổng 56h08m, 14,6% thời gian), 83 khoảng trên 5 phút, 37 khoảng trên 30 phút, dài nhất 5h52m18s (05/11 02:51:38 → 08:43:56). Cả 83 khoảng trên 5 phút đều kết thúc bằng bản tin trạng thái. Ngoài đợt giao bù lúc khởi động, không có đợt giao bù nào đi sau khoảng trống, nên L0 không cho thấy Jetson kết nối lại: mất kết nối nằm phía gateway (`journalctl` trên Jetson có thể xác nhận). Dữ liệu trong các khoảng mất không có trong L0.
  - **Full frame sau khi kết nối lại** phụ thuộc tuổi của full frame gần nhất: full frame đến trong 10 giây ở 58/60 lần khi full frame gần nhất đã cũ ít nhất 31 phút, nhưng chỉ ở 1/62 lần khi nó mới hơn 30,5 phút. Khi không có full frame ngay, full frame kế tiếp đến theo chu kỳ cũ. **Giả thuyết cần IoT xác nhận:** khi kết nối lại, gateway gửi full frame đã đến hạn trong lúc mất kết nối; nếu chưa đến hạn thì giữ chu kỳ cũ.
  - `decode-l1` ghi các bản tin này với mã `gateway_status_frame` (bị từ chối như phép đo) và coi chúng là dấu hiệu mất dữ liệu.
- **Client ID:** Jetson dùng `NDCR2487`; máy phát triển dùng `NDCR2488` (người dùng cấp ngày 30/10). Hai ID có hàng đợi phiên riêng; không chạy hai tiến trình cùng một ID.

### Lịch sử: kết quả đọc payload live giới hạn (22/10)

Mục này và mục kế tiếp ghi lại lượt kiểm tra đầu tiên trước khi có register map IoT; kết luận mới nhất nằm ở hai mục phía trên.

Theo yêu cầu người dùng, probe dùng client ID `NDCR2487`, MQTT 3.1.1, clean session và QoS 0; mỗi lượt nghe tối đa 15 giây và 5 message. Kết nối và SUBSCRIBE được broker chấp nhận cho cả hai topic. Probe chỉ in kích thước, tên khóa và kiểu JSON; không in giá trị đo hoặc lưu payload.

- **Nước `PUMP001`:** nhận 5 message JSON hợp lệ. Trong các schema nhận được, `a3874` xuất hiện cùng `a2610` trong một message; các message khác có `a9`, `a2009`, `a2010`, `a3875` và `a2610`. `ADDR` là số nguyên, `SN` là chuỗi. Khóa lưu lượng và tổng thể tích do IoT nêu đã xuất hiện, nhưng probe không in giá trị nên chưa xác minh `ADDR` thực tế có bằng 1 hay chưa.
- **Gas `GAS001`:** nhận 5 message JSON hợp lệ. `a30000` xuất hiện; `a30002` cũng xuất hiện trong một message. Các schema đã đọc còn có `a30001`, `a30003`, `a30025`, `a30030`, `a30031`, `a30034`, `a30035`, cùng `ADDR` kiểu số nguyên và `SN` kiểu chuỗi. Trong 5 message này chưa thấy các khóa IoT nêu `a30028`, `a30032`, `a30024`, `a30022`.

Như vậy payload live **khớp một phần** với register keys IoT cung cấp: hai khóa nước và hai khóa lưu lượng gas đã thấy; bốn khóa thể tích/áp suất/nhiệt độ gas chưa thấy trong mẫu giới hạn. Việc không thấy trong 5 message không chứng minh khóa không tồn tại — có thể các trường chỉ xuất hiện theo chu kỳ hoặc khi có cập nhật. Tất cả khóa đo quan sát được có kiểu JSON `int`, nhưng đây chưa phải giá trị engineering đã scale. Cần nghe dài hơn hoặc lấy payload đại diện từ IoT để xác minh các khóa còn thiếu, giá trị `ADDR`, `SN` với quy tắc định danh phù hợp, cùng scale/encoding và chu kỳ.

### Snapshot L0 lưu tại workspace

Sau lượt probe ngắn, một phiên `capture` đã subscribe riêng ba topic Điện/Nước/Gas với QoS 0 và lưu đến giới hạn 10.000 message hoặc 50 MiB payload. Phiên dừng khi đạt giới hạn bản ghi; ledger có **10.000 message, 1.009.656 byte payload**. Phân bố theo topic: Điện 406, Nước 6.396, Gas 3.198. Tất cả đều có cờ MQTT `DUP=false`, `retained=false`, QoS 0. Tệp SQLite là `data/ems-l0-live.sqlite`; CSV snapshot là `data/ems-l0-snapshot-20261022.csv`, có 10.000 dòng dữ liệu và watermark L0 10.000. CSV giữ payload thô, chưa có các metric đã giải mã.

Profile của toàn snapshot thấy các khóa Nước `a3874` và `a2610`. Gas có `a30000`, `a30002`, `a30024`; cũng có `a30029` và `a30033`, trong khi **không thấy đúng tên khóa** `a30028`, `a30032`, `a30022`. Không suy ra các khóa liền kề là cùng metric hoặc phần thứ hai của số nhiều word nếu IoT chưa xác nhận. Topic Điện có 406 message bị profile JSON nghiêm ngặt xếp `invalid_json`; payload vẫn được giữ nguyên trong L0, phù hợp với mẫu điện có trailing comma. Nước/Gas đều là JSON object hợp lệ. Profile chỉ thống kê tên và kiểu khóa; không đọc giá trị đo.

### Xử lý cú pháp hiện tại và khoảng trống còn lại

`ledger_adapter.py` thử JSON nghiêm ngặt trước; riêng topic `iwoclouddat/DAT/DAT_COMMON_0000/F06265036767/r`, nếu thất bại, nó bỏ trailing comma ngoài string trong bộ nhớ rồi thử lại. L0 vẫn giữ nguyên bytes. L1 ghi `normalization: trailing_commas_removed`. Đường `analyze`/`watch` vẫn từ chối frame thanh ghi ở stage `gateway_mapping`; chưa có giá trị nào đi vào anomaly/forecast.

### Mapping Trạm Tổng Điện (SELEC MFM384, Nhóm 3 – Đo lường)

Người dùng xác nhận Trạm Tổng là topic `iwoclouddat/DAT/DAT_COMMON_0000/F06265036767/r` với `ADDR == "1"` (chuỗi). `decode-l1` dùng `tram_tong_map.py` (`tram_tong_mfm384_measurement_v4`):

- Chỉ thu thập 35 metric (70 khóa `aN`) có trong bảng register map Nhóm 3 người dùng cung cấp. Mỗi metric là cặp `aN` (word cao) + `aN+1` (word thấp), float32 IEEE 754 Big-Endian (ABCD). Các khóa khác (`a6`–`a15`, `a60`–`a63`, `a150`–`a155`, khóa không tiền tố `"2"`–`"41"`, `isTotal`, `type`, `sign`) bị bỏ qua, chỉ đếm số lượng. Bảng cấu hình CT/PT (Nhóm 4) không được thu thập vì trùng tên khóa với Nhóm 3.
- `ADDR` khác `"1"` hoặc word ngoài `0..65535` bị từ chối (`register_address_not_mapped`, `invalid_register_word`); bản tin trạng thái gateway bị từ chối với mã `gateway_status_frame`. L0 giữ nguyên.
- **Người dùng xác nhận:** gateway gửi full frame khi khởi động và định kỳ, các lượt còn lại chỉ gửi word thay đổi. Full frame có `isTotal: 1` và đủ 70/70 khóa đã mô tả; chu kỳ đo được qua đêm 28–29/10 là khoảng **30,4 phút** (30,27–30,51), tính lại từ full frame gateway gửi khi kết nối lại (không phải lần kết nối lại nào cũng có, xem mục hành vi broker). Worker giữ word gần nhất của từng khóa trong `worker_states`, commit cùng cursor; full frame làm mốc neo. Mỗi metric ghi `words`: `in_message`, `carried` (lấy từ bản tin trước, đã được gửi lại kể từ mốc và kể từ dấu hiệu mất dữ liệu gần nhất), `stale` (word giữ từ trước mốc hoặc trước dấu hiệu mất dữ liệu gần nhất và chưa được gửi lại) hoặc `missing_word` (chưa từng thấy đủ hai word → `value: null`). Snapshot ghi `complete`/`incomplete`/`no_full_frame_yet`, tuổi mốc và cờ `full_frame_overdue` (hiện so với đúng 30 phút nên bật ở cuối mọi chu kỳ; cần chốt ngưỡng). Giá trị không hữu hạn được gắn `non_finite_float`.
- **Dấu hiệu mất dữ liệu.** Bản tin trạng thái gateway (từ `v3`) và frame bị từ chối trên topic Trạm Tổng (từ `v4`) làm mọi word đang giữ thành `stale` cho đến khi word được gửi lại; snapshot ghi `suspected_loss` (lý do, thời điểm), cờ này chỉ xóa ở full frame kế tiếp. Lý do là mã từ chối của frame, ví dụ `gateway_status_frame` hay `payload_not_json_object`.
  - **Frame bị từ chối nào được tính:** mọi mã từ chối trên topic Trạm Tổng, trừ `register_address_not_mapped`. Payload không đọc được (`payload_not_utf8`, `payload_not_json_object`, `payload_duplicate_json_key`, `payload_excessive_nesting`) có thể là frame của `ADDR="1"`: trong 16 ngày, mọi frame đọc được trên topic này đều là `ADDR="1"` hoặc bản tin trạng thái. Frame `ADDR="1"` có `isTotal` hay word không hợp lệ (`invalid_full_frame_marker`, `invalid_register_word`) bị bỏ cả frame. Trong cả hai trường hợp, word frame đó mang không vào cache, nên giá trị ghép sau đó có thể đã cũ mà vẫn trông như `ok`.
  - **Vì sao trừ `register_address_not_mapped`:** frame này đọc được nhưng không gửi cho `ADDR="1"` (thiếu `ADDR` hoặc `ADDR` khác), nên không mang word nào của đồng hồ này. Nếu tính nó là mất dữ liệu, mỗi bản tin của một đồng hồ khác trên cùng topic (nếu sau này có) sẽ làm giá trị Trạm Tổng mất `ok` cho đến full frame kế tiếp.
  - Ví dụ thật: rowid 215069 (06/11/2026 01:48:41 giờ VN, `payload_not_json_object`). Lần này bản tin trạng thái đến 37 giây sau và đã đánh dấu mất dữ liệu, nên quy tắc mới không đổi nhãn nào.
  - `decode-l1` chưa dùng khoảng trống thời gian hay đợt giao bù làm dấu hiệu: hai dấu hiệu này cần ngưỡng do người vận hành khai báo, và nơi khai báo (CLI hay cấu hình) ảnh hưởng cả khóa worker của `quality-l1`, nên cần chốt trước.
- **CSV Trạm Tổng.** `scripts/export_tram_tong_csv.py` xuất CSV rộng với cột `delivery` (`backlog_suspected`/`live`), `trust` (`ok`/`after_gap`/`no_full_frame_yet`), `frame_type` và `seconds_since_full_frame`.
  - **`delivery`:** dòng là `backlog_suspected` khi cửa sổ 10 giây của nó có **nhiều hơn** `--backlog-window-messages` bản ghi L0 (số bản ghi > ngưỡng). Cửa sổ tính liên tiếp từ bản ghi L0 đầu tiên, và mọi bản ghi L0 trong cửa sổ đều được đếm, bất kể topic, nên ngưỡng phụ thuộc các topic mà capture đăng ký (xem mục Nước/Khí ở trên). Ngưỡng bắt buộc khai báo, không có giá trị mặc định, và áp dụng ở mọi vị trí trong file vì capture dài có thể kết nối lại nhiều lần.
  - **Vì sao ngưỡng cố định:** trước đây ngưỡng là 3 lần trung vị số bản tin mỗi cửa sổ của cả snapshot (exporter Nước/Khí nay cũng dùng ngưỡng cố định, xem mục Nước/Khí ở trên). Khi DB lớn lên, trung vị giảm từ 5 xuống 4 và ngưỡng từ > 15 xuống > 12, nên đợt dồn 13 bản tin live lúc 28/10 18:47:00–18:47:05 (trước đó chỉ trống 7 giây) đổi từ `live` sang `backlog_suspected` giữa hai lần xuất cùng dữ liệu. Với ngưỡng cố định, nhãn của một dòng chỉ phụ thuộc cửa sổ của nó. 100 là giá trị thử người dùng chấp nhận cho ví dụ và kiểm tra với capture chỉ thu topic Điện, chưa phải ngưỡng đã chốt: đợt giao bù lúc khởi động có 2.700 / 2.562 / 663 bản ghi trong ba cửa sổ, còn cửa sổ live dày nhất trong 16 ngày là đợt dồn 13 bản tin lúc 18:47 nói trên; các cửa sổ live khác có tối đa 11.
  - **`trust`:** ngoài bản tin trạng thái gateway và frame bị từ chối (ý trên), exporter còn dùng biên của đợt giao bù và khoảng trống lớn hơn `--gap-seconds` bắt buộc khai báo (60 giây là giá trị thử).
  - **Kết quả với `--gap-seconds 60 --backlog-window-messages 100`:** `data/tram-tong-20261113-1653.csv` (snapshot 13/11, `--rows all`) có 440.228 dòng. Có 5.925 dòng `backlog_suspected`, tất cả thuộc đợt giao bù lúc khởi động. `trust`: 427.740 dòng `ok`, 12.404 `after_gap`, 84 `no_full_frame_yet`. Dấu hiệu mất dữ liệu: 122 bản tin trạng thái, 100 khoảng trống, 1 biên giao bù, 1 frame bị từ chối. So với lần xuất bằng quy tắc trung vị, chỉ 13 dòng lúc 28/10 18:47:00–18:47:05 đổi `delivery` sang `live`; `trust` và mọi giá trị giữ nguyên. Xuất lại file đêm 28–29/10 (`--rows anchored`) cho kết quả trùng từng byte với `data/tram-tong-20261028-29-overnight-trust.csv`: 5.841 dòng `backlog_suspected` và 4 cửa sổ `after_gap` theo giờ VN, 16:26–16:46, 18:40–18:48, 04:36–04:53 và 06:13–06:24 (tổng 1.362 dòng). Trong các cửa sổ này counter điện năng không có bước nhảy bất thường.
- Payload không có timestamp: L1 ghi `observed_at: null` và `received_at` của L0. `quality-l1` bỏ qua các frame này (`register_frames_skipped`).
- Kiểm tra trên bản sao hai DB snapshot (116 và 406 message, tất cả `ADDR="1"`): 100% được nhận; mọi giá trị điện áp, dòng, PF, tần số, THD nằm trong miền vật lý hợp lý. Trong DB live, các khóa điện năng/demand/peak (`a58`, `a64`, `a66`, `a72`, `a74`, `a102`–`a107`) chưa từng có đủ hai word.

## Schema **đề xuất** cho một phép đo

Pipeline PoC hiện hiểu một JSON object trên mỗi MQTT message. Ví dụ dưới đây chỉ minh họa cấu trúc; tên metric và đơn vị **chưa được phê duyệt**:

```json
{
  "schema_version": "1.0",
  "measurement_id": "gw1-meter7-20261021T090000-1",
  "source_id": "gateway-1",
  "meter_id": "meter-7",
  "utility": "electric",
  "metric": "active_power",
  "kind": "instant",
  "value": 125.4,
  "unit": "kW",
  "observed_at": "2026-10-21T09:00:00+07:00"
}
```

`kind` dự kiến là `instant` (giá trị tại một thời điểm), `interval` (tổng lượng trong khoảng) hoặc `counter` (bộ đếm tích lũy). Với `interval`, thêm `interval_start` dạng ISO 8601 có múi giờ và sớm hơn `observed_at`. `observed_at` là thời điểm đo hoặc kết thúc khoảng đo, khác với thời điểm Jetson nhận MQTT. L0 luôn giữ nguyên payload và topic; L1 mới kiểm tra và đổi timestamp sang UTC.

| Trường đề xuất | Lý do cần đối chiếu |
| --- | --- |
| `measurement_id`, `source_id`, `meter_id` | Nhận diện nguồn, xử lý trùng và truy vết dữ liệu đến muộn. |
| `utility`, `metric`, `kind` | Chọn phép xử lý đúng cho Điện/Nước/Gas và phân biệt công suất, lưu lượng, tổng lượng, counter. |
| `value`, `unit` | Kiểm tra đơn vị và chuẩn hóa trước khi tính toán. |
| `observed_at`, `interval_start` | Sắp xếp theo thời gian sự kiện, tính delta/tổng lượng và phát hiện dữ liệu trễ. |
| `schema_version` | Cho phép thay đổi payload có kiểm soát. |

## Chính sách kiểm tra của PoC, chờ đối chiếu payload thật

L1 từ chối JSON có tên trường trùng lặp ở bất kỳ cấp object nào vì các bộ giải mã có thể chọn giá trị khác nhau. L0 vẫn giữ nguyên bytes để đối chiếu và viết lại mapper khi cần; decoder ghi mã `payload_duplicate_json_key`, còn `profile` đếm bản tin đó là `invalid_json`. JSON lồng quá sâu được ghi nhận là `payload_excessive_nesting` thay vì làm dừng replay; L0 vẫn giữ nguyên. Đây là lựa chọn bảo vệ tính xác định và độ bền của PoC, **không phải quy tắc gateway đã được IoT xác nhận**.

## Cần kỹ sư IoT/EMS xác nhận

1. Chọn các topic cụ thể hay wildcard rộng? QoS, retained message, TLS/VPN và quyền subscribe của `NDCR2487` là gì?
2. Nước/Khí: sửa register map theo kết quả đối chiếu — tổng Nước `a2610`/`a2611`, tổng CNG `a2610`/`a2611` và `a2810`/`a2811`, áp suất CNG `a32677`/`a32678` đều là float32 CDAB hai thanh ghi, không phải uint16. Xác nhận lưu lượng LNG `a30000`/`a30002` có đơn vị gốc m³/s và Nm³/s, và áp suất LNG `a30024`/`a30025` có đơn vị Pa. Nhiệt độ LNG `a30022` và CNG `a2017` không có trong payload: gateway có đọc không, hay nằm ở khóa khác (ví dụ các khóa số không tiền tố trong full frame)?
3. Nước/Khí: full frame được nhận diện bằng gì (không có `isTotal`) và chu kỳ có đúng 30 phút không? Ý nghĩa các khóa số không tiền tố trong full frame, `SN`, khóa `a8`/`a9` của các `ADDR` nhánh Nước, và danh sách `ADDR` thật (Nước thấy 1–7). Hàng đợi phiên của broker có giới hạn khoảng 2,9 MB không, có tăng được không?
4. Danh mục meter, metric và ý nghĩa từng giá trị: tức thời, tổng trong khoảng hay counter? Counter reset/rollover thế nào?
5. Timestamp có múi giờ không? Thời điểm đo hay thời điểm gateway gửi? Chu kỳ dự kiến và cách gateway phát lại dữ liệu sau mất mạng?
6. Có ID sự kiện ổn định để chống trùng khi MQTT gửi lại? Counter reset/rollover, thay đồng hồ và thay đơn vị được báo thế nào?
7. Gateway có cờ dữ liệu ước lượng, lỗi cảm biến hoặc dữ liệu mất mẫu không? Có dữ liệu lịch sản xuất/ca vận hành để giải thích tải không?
8. EMS muốn nhận kết quả AI qua topic MQTT, API hay cơ chế khác? Cần định dạng sự kiện, xác nhận nhận kết quả và xử lý cập nhật khi backfill thế nào?

Khi có payload thật, cần viết mapper từ định dạng gateway sang schema nội bộ này hoặc sửa schema nếu nó không phù hợp. Không nên ép gateway đổi payload chỉ để khớp PoC.

PoC có lệnh `ems-ai profile` để thống kê cấu trúc các payload đã lưu ở L0 mà không in giá trị trường. Kết quả chỉ cho biết kiểu JSON và tên/kiểu trường cấp cao nhất; không đủ để xác nhận ý nghĩa metric, đơn vị, timestamp hay liệu một message chứa nhiều phép đo. Tên topic/tên trường vẫn cần xem xét trước khi chia sẻ ra ngoài.
