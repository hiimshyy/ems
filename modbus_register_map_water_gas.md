# 📘 Modbus RTU & MQTT Register Mapping - DAT / INVT Water & Gas (LNG/CNG) Management System

This document defines the Modbus RTU register map and corresponding MQTT payload keys for the industrial Water, LNG Gas, and CNG Gas monitoring systems managed via DAT IoT Gateways. The system caches data from smart flowmeters, pressure transmitters, and temperature sensors across main and branch stations (multi-slave architecture), publishing periodic snapshots via MQTT protocol.

## ⚙️ System Configuration & Network Topology

| Parameter                           | Value / Description                                                                                   |
| ----------------------------------- | ----------------------------------------------------------------------------------------------------- |
| **MQTT Protocol**             | `mqtt://58.84.1.51:1883` (tcp)                                                                      |
| **Client ID**                 | `tanwsl`                                                                                            |
| **Username**                  | `iwoclouddat`                                                                                       |
| **Baudrate (RS485)**          | 9600 bps / 19200 bps                                                                                  |
| **Data Frame (RS485)**        | 8 data bits, 1 stop bit, No parity (8N1)                                                              |
| **Gateway Trạm Nước**      | Device ID `PUMP001` (Topic: `iwoclouddat/DAT/DAT_COMMON_0000/PUMP001/r`)                          |
| **Gateway Gas LNG**           | Device ID `GAS001` (Topic: `iwoclouddat/DAT/DAT_COMMON_0000/GAS001/r`)                            |
| **Gateway Gas CNG**           | Device ID `GAS002` (Topic: `iwoclouddat/DAT/DAT_COMMON_0000/GAS002/r`)                            |
| **Phân biệt Trạm / Slave** | Trường `"ADDR"` trong payload JSON: `ADDR=1` là Trạm Tổng, `ADDR=2, 3...` là Trạm Nhánh |

---

## 📑 Register Map

### 💧 7.3. Trang Nước (Water Supply & Distribution System)

> **Topic**: `iwoclouddat/DAT/DAT_COMMON_0000/PUMP001/r`
> **Topology**: Gồm 1 trạm chính (Slave 1) và 2 trạm nhánh (Slave 2 – 3, hoặc mở rộng theo ADDR).
> **Data Format**: Lưu lượng tức thời dạng 32-bit Float (IEEE 754, Little-Endian Word / CDAB), Tổng thể tích dạng 32-bit Integer / Float.

#### 🔹 Trạm Nước Tổng (Slave 1: Main Station - `"ADDR": 1`)

| Modbus Address   | Hex Offset         | MQTT Key             | Parameter Name            | Unit  | Description                                 | Data Type               | Raw MQTT Words   | Real Sample Value      | Access    |
| ---------------- | ------------------ | -------------------- | ------------------------- | ----- | ------------------------------------------- | ----------------------- | ---------------- | ---------------------- | --------- |
| `33875–33876` | `0x0F22–0x0F23` | `a3874, a3875`     | `water_flow_rate_m3h`   | m³/h | Lưu lượng nước tức thời trạm tổng  | `float32`             | `50123, 17415` | **545.90 m³/h** | Read Only |
| `32611–32612` | `0x0A32–0x0A33` | `a2610`, `a2611` | `water_total_volume_m3` | m³   | Tổng thể tích nước tiêu thụ lũy kế | `uint32` / `uint16` | `63297`        | **63,297 m³**   | Read Only |

#### 🔹 Trạm Nước Nhánh (Slave 2 – 3: Branch Stations - `"ADDR": 2, 3...`)

| Modbus Address   | Hex Offset         | MQTT Key             | Parameter Name                   | Unit  | Description                                 | Data Type               | Raw MQTT Words                            | Real Sample Value                | Access    |
| ---------------- | ------------------ | -------------------- | -------------------------------- | ----- | ------------------------------------------- | ----------------------- | ----------------------------------------- | -------------------------------- | --------- |
| `32010–32011` | `0x07D9–0x07DA` | `a2009, a2010`     | `branch_water_flow_rate_m3h`   | m³/h | Lưu lượng nước tức thời trạm nhánh | `float32`             | `65100, 17312`                          | **323.20 m³/h**           | Read Only |
| `32611–32612` | `0x0A32–0x0A33` | `a2610`, `a2611` | `branch_water_total_volume_m3` | m³   | Tổng thể tích nước nhánh tiêu thụ   | `uint32` / `uint16` | `7847` (Nhánh 1), `54154` (Nhánh 2) | **7,847 m³ / 54,154 m³** | Read Only |

---

### ❄️ 7.4. Trang Khí Gas LNG (Liquefied Natural Gas System)

> **Topic**: `iwoclouddat/DAT/DAT_COMMON_0000/GAS001/r`
> **Topology**: Gồm 1 trạm khí gas LNG chính (Slave 1) và 2 trạm nhánh (Slave 2 và Slave 3).
> **Standard Base**: Lưu lượng thực tế (Operating conditions - m³/h) và Lưu lượng chuẩn quy đổi (Normal conditions - Nm³/h: 0°C, 1.01325 bar).

#### 🔹 Trạm Gas LNG Tổng (Slave 1 - `"ADDR": 1`) & Trạm Nhánh (Slave 2 – 3 - `"ADDR": 2, 3`)

| Modbus Address   | Hex Offset         | MQTT Key               | Parameter Name                  | Unit   | Description                                            | Data Type                | Raw MQTT Words          | Real Sample Value       | Access    |
| ---------------- | ------------------ | ---------------------- | ------------------------------- | ------ | ------------------------------------------------------ | ------------------------ | ----------------------- | ----------------------- | --------- |
| `30001–30002` | `0x7530–0x7531` | `a30000, a30001`     | `lng_actual_flow_rate_m3h`    | m³/s → m³/h  | Lưu lượng thực tế (ABCD). Payload thật: đơn vị gốc **m³/s**, nhân 3600 ra m³/h | `float32` (ABCD)      | `15555, 31330`        | **×3600 ra m³/h** | Read Only |
| `30003–30004` | `0x7532–0x7533` | `a30002, a30003`     | `lng_normal_flow_rate_nm3h`   | Nm³/s → Nm³/h | Lưu lượng quy đổi (ABCD). Payload thật: đơn vị gốc **Nm³/s**, nhân 3600 | `float32` (ABCD)      | `15564, 11747`        | **×3600 ra Nm³/h** | Read Only |
| `30023–30024` | `0x7546–0x7547` | `a30022`, `a30023` | `lng_temperature_c`           | °C    | ⚠️ **Tạm tắt ở gateway** — chưa thu ở đợt này, sẽ bật nếu cần | `float32` / `int16`  | — (tạm tắt)    | **N/A**      | Read Only |
| `30025–30026` | `0x7548–0x7549` | `a30024, a30025`     | `lng_absolute_pressure_bar`   | bar(a) | Áp suất tuyệt đối (ABCD). ⚠️ Raw ghép ra **Pa**, chia 100000 ra bar(a) | `float32` (ABCD) | `18379, 8729`         | **bar(a) = Pa ÷ 100000** | Read Only |
| `30029–30032` | `0x754C–0x754F` | `a30028–a30031`     | `lng_total_volume_m3`         | m³    | Tổng thể tích thực tế lũy kế — **4 thanh ghi** | `float64` (ABCD) | `49587, 36455, 19295` | **Lũy kế m³**  | Read Only |
| `30033–30036` | `0x7550–0x7553` | `a30032–a30035`     | `lng_total_normal_volume_nm3` | Nm³   | Tổng thể tích quy đổi lũy kế — **4 thanh ghi** | `float64` (ABCD) | `6955, 28639`         | **Lũy kế Nm³** | Read Only |

---

### 🔥 7.5. Trang Khí Gas CNG (Compressed Natural Gas System)

> **Topic**: `iwoclouddat/DAT/DAT_COMMON_0000/GAS002/r`
> **Topology**: Gồm 1 trạm khí gas CNG chính (Slave 1) và các trạm nhánh (Slave 2 – 3).
> **Hardware**: Đồng hồ đo dòng khí CNG truyền thông Modbus RTU về Gateway DAT.

#### 🔹 Trạm Gas CNG Tổng (Slave 1 - `"ADDR": 1`) & Trạm Nhánh (Slave 2 – 3 - `"ADDR": 2, 3`)

| Modbus Address   | Hex Offset         | MQTT Key               | Parameter Name                  | Unit   | Description                                       | Data Type               | Raw MQTT Words                     | Real Sample Value                | Access    |
| ---------------- | ------------------ | ---------------------- | ------------------------------- | ------ | ------------------------------------------------- | ----------------------- | ---------------------------------- | -------------------------------- | --------- |
| `32014–32015` | `0x07DD–0x07DE` | `a2013, a2014`       | `cng_actual_flow_rate_m3h`    | m³/h  | Lưu lượng thực tế dòng CNG (Operating Flow) | `float32` (CDAB)     | `9491, 17178`                    | **154.60 m³/h**           | Read Only |
| `32010–32011` | `0x07D9–0x07DA` | `a2009, a2010`       | `cng_normal_flow_rate_nm3h`   | Nm³/h | Lưu lượng quy đổi tiêu chuẩn (Normal Flow) | `float32` (CDAB)     | `2187, 17457`                    | **710.30 Nm³/h**          | Read Only |
| `32018`        | `0x07E1`         | `a2017`, `a2018`   | `cng_temperature_c`           | °C    | ⚠️ **Tạm tắt ở gateway** — chưa thu ở đợt này, sẽ bật nếu cần | `float32` / `int16`  | — (tạm tắt)  | **N/A** | Read Only |
| `32611–32612` | `0x0A32–0x0A33` | `a2610`, `a2611`   | `cng_total_volume_m3`         | m³    | Tổng thể tích thực tế lũy kế (2 thanh ghi) | `float32` (CDAB)    | `19016`                          | **19,016 m³**             | Read Only |
| `32811–32812` | `0x0AFA–0x0AFB` | `a2810`, `a2811`   | `cng_total_normal_volume_nm3` | Nm³   | Tổng thể tích quy đổi lũy kế (2 thanh ghi) | `float32` (CDAB)    | `62284`                          | **62,284 Nm³**            | Read Only |
| `32678-32679`  | `0x7FA5–0x7FA6`  | `a32677`, `a32678` | `cng_absolute_pressure_bar`   | bar(a) | Áp suất tuyệt đối bồn/đường ống CNG (2 thanh ghi) | `float32` (CDAB)   | `63003, …`                      | **theo float32 CDAB**     | Read Only |

---

## 📝 Notes & Data Type Specifications

- **Cơ chế Phân định Trạm qua MQTT (Slave Addressing)**:

  - Trong giao thức Modbus RTU vật lý, nhiều thiết bị (Slave) mắc song song trên cùng đường dây truyền thông RS485.
  - Gateway IoT DAT khi đọc Modbus sẽ tự động đóng gói số hiệu Slave vào trường `"ADDR"` của JSON:

    - `"ADDR": 1` tương ứng với **Trạm Tổng (Main Station / Slave 1)**.
    - `"ADDR": 2, 3...` tương ứng với **Trạm Nhánh (Branch Stations / Slave 2, Slave 3)**.
  - Nhờ cơ chế này, cùng một mã topic (ví dụ: `.../PUMP001/r` hoặc `.../GAS001/r`), hệ thống thu thập chỉ cần phân loại theo `payload["ADDR"]` là tách biệt được chính xác từng trạm.
- **Quy ước đơn vị Đo Lưu lượng Khí Gas**:

  - **$m^3/h$ (Actual / Operating Flow)**: Thể tích khí đo được tại điều kiện nhiệt độ và áp suất làm việc thực tế của đường ống.
  - **$Nm^3/h$ (Normal Flow Rate)**: Thể tích khí đã được tính toán quy đổi về điều kiện chuẩn quốc tế ($0^\circ C$ và $1.01325\text{ bar}$) để tính toán thanh toán thương mại và định mức năng lượng chính xác.
- **Cấu trúc Word Order Float32**:

  - Đối với lưu lượng nước `a3874, a3875` và `a2009, a2010`: Định dạng chuẩn **Little-Endian Word (CDAB)** (Word thấp trước, Word cao sau).
  - Đối với lưu lượng gas LNG `a30000, a30001`: Định dạng chuẩn **Big-Endian Float (ABCD)** hoặc Float32 IEEE 754.
